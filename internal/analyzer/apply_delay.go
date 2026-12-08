// Package analyzer ranks replica apply delay from MySQL 8 commit timestamps.
package analyzer

import (
	"bytes"
	"strings"
	"time"

	"binlogviz/internal/model"
)

// applyDelayTracker keeps one signed delay per counted transaction and a
// bounded ranking. The delays are the p95 input; delayValues keeps them in
// bounded memory and spills the rest to disk.
type applyDelayTracker struct {
	values       delayValues
	maxUs        int64
	maxImmediate time.Time
	has          bool
	top          *topN[delayCand]
}

// delayCand is a ranked delay whose GTID stays compact, so a transaction the
// heap rejects never formats one.
type delayCand struct {
	txn model.ApplyDelayTxn
	sid string
	gno int64
}

func (c delayCand) gtidText() string {
	if c.txn.GTID == "" && c.sid != "" {
		return model.GTIDText(c.sid, c.gno)
	}
	return c.txn.GTID
}

func (c delayCand) materialize() model.ApplyDelayTxn {
	c.txn.GTID = c.gtidText()
	return c.txn
}

// gtidBytes is the GTID for an ordering comparison: the text, or the pair
// formatted into the caller's stack buffer.
func (c delayCand) gtidBytes(buf []byte) (formatted []byte, text string) {
	if c.txn.GTID != "" {
		return nil, c.txn.GTID
	}
	return model.AppendGTID(buf[:0], c.sid, c.gno), ""
}

func (t *applyDelayTracker) add(txn model.Transaction, sid string, gno int64, limit int) {
	if t == nil || txn.TotalRows <= 0 {
		return
	}
	delay, ok := txn.CommitDelay()
	if !ok {
		return
	}
	delayUs := delay.Microseconds()
	immediate := model.UnixMicroTime(txn.ImmediateCommitUs)
	t.values.add(delayUs)
	if !t.has || delayUs > t.maxUs || (delayUs == t.maxUs && immediate.Before(t.maxImmediate)) {
		t.has = true
		t.maxUs = delayUs
		t.maxImmediate = immediate
	}
	if t.top == nil {
		t.top = newTopN(limit, applyDelayBetter)
	}
	cand := delayCand{sid: sid, gno: gno, txn: model.ApplyDelayTxn{
		GTID:            txn.GTID,
		TxnStartPath:    txn.TxnStartPath,
		TxnStartPos:     txn.TxnStartPos,
		OriginalCommit:  model.UnixMicroTime(txn.OriginalCommitUs),
		ImmediateCommit: immediate,
		Delay:           delay,
	}}
	if !t.top.accepts(cand) {
		return
	}
	cand.txn.Tables = cloneDelayTables(txn.Tables)
	t.top.add(cand)
}

func (t *applyDelayTracker) snapshot() *model.ApplyDelay {
	if t.values.n == 0 {
		return nil
	}
	p95, err := t.values.p95()
	if err != nil {
		return nil
	}
	origin := model.ApplyDelaySource
	if t.values.nonZero {
		origin = model.ApplyDelayReplica
	}
	out := &model.ApplyDelay{
		Origin:     origin,
		Max:        time.Duration(t.maxUs) * time.Microsecond,
		P95:        time.Duration(p95) * time.Microsecond,
		PeakMinute: t.maxImmediate.UTC().Truncate(time.Minute),
	}
	if origin == model.ApplyDelayReplica {
		ranked := t.top.sorted()
		out.Transactions = make([]model.ApplyDelayTxn, len(ranked))
		for i, cand := range ranked {
			out.Transactions[i] = cand.materialize()
		}
	}
	return out
}

// err reports a failure to read spilled delays back; snapshot then has no
// apply-delay section, and the analyzer fails instead of printing it.
func (t *applyDelayTracker) err() error { return t.values.err }

func (t *applyDelayTracker) close() { t.values.close() }

// percentile95 is the nearest-rank 95th percentile: the 1-based rank
// ceil(0.95*n), which is an observed delay. Integer arithmetic avoids a
// float landing just off an exact boundary.
func percentile95(sorted []int64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[nearestRank95(len(sorted))-1]
}

func applyDelayBetter(left, right delayCand) bool {
	if left.txn.Delay != right.txn.Delay {
		return left.txn.Delay > right.txn.Delay
	}
	if !left.txn.ImmediateCommit.Equal(right.txn.ImmediateCommit) {
		return left.txn.ImmediateCommit.Before(right.txn.ImmediateCommit)
	}
	if cmp := compareDelayGTID(left, right); cmp != 0 {
		return cmp < 0
	}
	if left.txn.TxnStartPos != right.txn.TxnStartPos {
		return left.txn.TxnStartPos < right.txn.TxnStartPos
	}
	return left.txn.TxnStartPath < right.txn.TxnStartPath
}

func compareDelayGTID(left, right delayCand) int {
	var leftBuf, rightBuf [64]byte
	leftBytes, leftText := left.gtidBytes(leftBuf[:])
	rightBytes, rightText := right.gtidBytes(rightBuf[:])
	switch {
	case leftText != "" && rightText != "":
		return strings.Compare(leftText, rightText)
	case leftText != "":
		return compareStringBytes(leftText, rightBytes)
	case rightText != "":
		return -compareStringBytes(rightText, leftBytes)
	default:
		return bytes.Compare(leftBytes, rightBytes)
	}
}

func cloneDelayTables(src map[string]int) map[string]int {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]int, len(src))
	for name, rows := range src {
		if name == "" || rows == 0 {
			continue
		}
		dst[name] = rows
	}
	if len(dst) == 0 {
		return nil
	}
	return dst
}
