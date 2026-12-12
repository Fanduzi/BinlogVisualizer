// Package flashback tracks source XA transaction outcomes so rolled-back XA
// branches are discarded and unresolved prepares are refused rather than
// emitting undo SQL for uncommitted work.
package flashback

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"binlogviz/internal/model"
)

type xaStatus uint8

const (
	xaOpen xaStatus = iota + 1
	xaPrepared
	xaCommitted
	xaRolledBack
)

type xaBranch struct {
	id      int64
	xid     string
	rawXID  string
	status  xaStatus
	hasRows bool
	table   string
	txnKeys []string
}

type xaTracker struct {
	nextID         int64
	branches       map[int64]*xaBranch
	activeByXID    map[string]int64
	txnToBranch    map[string]int64
	pendingStartID int64
	order          []int64
	// openTxn tracks the single currently open non-XA transaction so a late
	// XA_END/XA_PREPARE (as on MariaDB, where XA START is embedded in the GTID
	// event) retroactively binds already-staged rows and keys to the XA branch.
	openTxnKey       string
	openTxnTable     string
	openTxnNewKeys   []uint64
	openTxnNewTables []tableKey
}

func (a *Planner) ensureXA() *xaTracker {
	if a.xa == nil {
		a.xa = &xaTracker{
			branches:    map[int64]*xaBranch{},
			activeByXID: map[string]int64{},
			txnToBranch: map[string]int64{},
		}
	}
	return a.xa
}

func (t *xaTracker) startBranch(canon, raw, txnKey string) int64 {
	t.nextID++
	id := t.nextID
	br := &xaBranch{id: id, xid: canon, rawXID: raw, status: xaOpen}
	t.branches[id] = br
	t.order = append(t.order, id)
	if canon != "" {
		t.activeByXID[canon] = id
	}
	t.bindTxn(id, txnKey)
	return id
}

func (t *xaTracker) bindTxn(id int64, txnKey string) {
	if id == 0 || txnKey == "" {
		return
	}
	if prev, ok := t.txnToBranch[txnKey]; ok && prev == id {
		return
	}
	t.txnToBranch[txnKey] = id
	if br := t.branches[id]; br != nil {
		br.txnKeys = append(br.txnKeys, txnKey)
	}
}

func (a *Planner) observeXA(ev model.NormalizedEvent, txnKey string) {
	if a == nil {
		return
	}
	if a.xa != nil && a.xa.pendingStartID != 0 {
		switch ev.EventType {
		case "GTID", "BEGIN", "XA_START", "XA_COMMIT", "XA_ROLLBACK", "DDL":
			a.xa.pendingStartID = 0
		default:
			if txnKey != "" {
				a.xa.bindTxn(a.xa.pendingStartID, txnKey)
			}
		}
	}
	switch ev.EventType {
	case "XA_START":
		t := a.ensureXA()
		canon := canonicalXAXID(ev.XAXID)
		id := t.startBranch(canon, strings.TrimSpace(ev.XAXID), txnKey)
		if txnKey == "" {
			t.pendingStartID = id
		} else {
			t.pendingStartID = 0
		}
	case "XA_END":
		t := a.ensureXA()
		canon := canonicalXAXID(ev.XAXID)
		id := t.resolveBranch(canon, txnKey)
		if id == 0 && canon != "" {
			id = t.startBranch(canon, strings.TrimSpace(ev.XAXID), txnKey)
		} else {
			t.bindTxn(id, txnKey)
		}
		a.promoteOpenTxnToXA(txnKey, id)
	case "XA_PREPARE":
		t := a.ensureXA()
		canon := canonicalXAXID(ev.XAXID)
		id := t.resolveBranch(canon, txnKey)
		if id == 0 && (canon != "" || txnKey != "") {
			id = t.startBranch(canon, strings.TrimSpace(ev.XAXID), txnKey)
		} else {
			t.bindTxn(id, txnKey)
		}
		a.promoteOpenTxnToXA(txnKey, id)
		if br := t.branches[id]; br != nil {
			if ev.XAOnePhase {
				br.status = xaCommitted
				delete(t.activeByXID, br.xid)
			} else if br.status == xaOpen {
				br.status = xaPrepared
			}
		}
		t.pendingStartID = 0
	case "XA_COMMIT":
		if a.xa == nil {
			return
		}
		canon := canonicalXAXID(ev.XAXID)
		id := a.xa.resolveBranch(canon, txnKey)
		if br := a.xa.branches[id]; br != nil {
			br.status = xaCommitted
		}
		if canon != "" {
			delete(a.xa.activeByXID, canon)
		}
		a.xa.pendingStartID = 0
	case "XA_ROLLBACK":
		if a.xa == nil {
			return
		}
		canon := canonicalXAXID(ev.XAXID)
		id := a.xa.resolveBranch(canon, txnKey)
		if br := a.xa.branches[id]; br != nil {
			br.status = xaRolledBack
			a.discardRolledBackXA(br)
		}
		if canon != "" {
			delete(a.xa.activeByXID, canon)
		}
		a.xa.pendingStartID = 0
	case "XID", "COMMIT", "ROLLBACK", "BEGIN", "GTID", "DDL":
		if a.xa != nil {
			a.xa.pendingStartID = 0
		}
	}
}

func (a *Planner) noteXA(ev model.NormalizedEvent) {
	if a == nil {
		return
	}
	switch ev.EventType {
	case "XA_START":
		t := a.ensureXA()
		canon := canonicalXAXID(ev.XAXID)
		if id := t.resolveBranch(canon, ev.TxnKey); id != 0 {
			t.bindTxn(id, ev.TxnKey)
			if t.pendingStartID == id && ev.TxnKey != "" {
				t.pendingStartID = 0
			}
			return
		}
		t.startBranch(canon, strings.TrimSpace(ev.XAXID), ev.TxnKey)
	case "XA_END", "XA_PREPARE", "XA_COMMIT", "XA_ROLLBACK":
		a.observeXA(ev, ev.TxnKey)
	}
}

func (t *xaTracker) resolveBranch(canon, txnKey string) int64 {
	if t == nil {
		return 0
	}
	if txnKey != "" {
		if id := t.txnToBranch[txnKey]; id != 0 {
			return id
		}
	}
	if canon != "" {
		if id := t.activeByXID[canon]; id != 0 {
			return id
		}
	}
	return 0
}

func (a *Planner) xaBranchForTxn(txnKey string) int64 {
	if a == nil || a.xa == nil || txnKey == "" {
		return 0
	}
	return a.xa.txnToBranch[txnKey]
}

func (a *Planner) noteXARows(xaID int64, table string) {
	if a == nil || a.xa == nil || xaID == 0 {
		return
	}
	if br := a.xa.branches[xaID]; br != nil {
		br.hasRows = true
		if br.table == "" {
			br.table = table
		}
	}
}

func (a *Planner) noteOpenNonXATxn(txnKey, table string) {
	if a == nil || txnKey == "" {
		return
	}
	t := a.ensureXA()
	if t.openTxnKey != txnKey {
		t.openTxnKey = txnKey
		t.openTxnTable = table
		t.openTxnNewKeys = t.openTxnNewKeys[:0]
		t.openTxnNewTables = t.openTxnNewTables[:0]
		return
	}
	if t.openTxnTable == "" {
		t.openTxnTable = table
	}
}

func (a *Planner) trackOpenTxnNewKey(txnKey string, k uint64) {
	if a == nil || txnKey == "" {
		return
	}
	t := a.ensureXA()
	if t.openTxnKey != txnKey {
		t.openTxnKey = txnKey
		t.openTxnTable = ""
		t.openTxnNewKeys = t.openTxnNewKeys[:0]
		t.openTxnNewTables = t.openTxnNewTables[:0]
	}
	t.openTxnNewKeys = append(t.openTxnNewKeys, k)
}

func (a *Planner) trackOpenTxnNewTable(txnKey string, tk tableKey) {
	if a == nil || txnKey == "" {
		return
	}
	t := a.ensureXA()
	if t.openTxnKey != txnKey {
		t.openTxnKey = txnKey
		t.openTxnTable = ""
		t.openTxnNewKeys = t.openTxnNewKeys[:0]
		t.openTxnNewTables = t.openTxnNewTables[:0]
	}
	t.openTxnNewTables = append(t.openTxnNewTables, tk)
}

func (a *Planner) promoteOpenTxnToXA(txnKey string, xaID int64) {
	if a == nil || a.xa == nil || txnKey == "" || xaID == 0 || a.xa.openTxnKey != txnKey {
		return
	}
	if a.xa.openTxnTable != "" {
		a.noteXARows(xaID, a.xa.openTxnTable)
	}
	if a.flashCur != nil && a.flashCur.key == txnKey && a.flashCur.xaID == 0 {
		a.flashCur.xaID = xaID
	}
	for _, k := range a.xa.openTxnNewKeys {
		if a.flashXAKeys == nil {
			a.flashXAKeys = map[int64]map[uint64]struct{}{}
		}
		if a.flashXAKeys[xaID] == nil {
			a.flashXAKeys[xaID] = map[uint64]struct{}{}
		}
		a.flashXAKeys[xaID][k] = struct{}{}
		a.flashKeys[k] = (a.flashKeys[k] &^ keyOwnerNonXA) | keyOwnerXA
	}
	for _, tk := range a.xa.openTxnNewTables {
		if a.flashXATables == nil {
			a.flashXATables = map[int64]map[tableKey]struct{}{}
		}
		if a.flashXATables[xaID] == nil {
			a.flashXATables[xaID] = map[tableKey]struct{}{}
		}
		a.flashXATables[xaID][tk] = struct{}{}
		a.flashSelectedTables[tk] = (a.flashSelectedTables[tk] &^ keyOwnerNonXA) | keyOwnerXA
	}
	a.xa.openTxnKey = ""
	a.xa.openTxnTable = ""
	a.xa.openTxnNewKeys = a.xa.openTxnNewKeys[:0]
	a.xa.openTxnNewTables = a.xa.openTxnNewTables[:0]
}

func (a *Planner) isGroupXARolledBack(g *flashGroup) bool {
	if g == nil {
		return false
	}
	if a.isXARolledBack(g.xaID) {
		return true
	}
	if g.xaID == 0 && g.key != "" {
		return a.isXARolledBack(a.xaBranchForTxn(g.key))
	}
	return false
}

func (a *Planner) isXARolledBack(xaID int64) bool {
	if a == nil || a.xa == nil || xaID == 0 {
		return false
	}
	br := a.xa.branches[xaID]
	return br != nil && br.status == xaRolledBack
}

func (a *Planner) discardRolledBackXA(br *xaBranch) {
	if a == nil || br == nil {
		return
	}
	a.discardXAConflicts(br.id, br.txnKeys)
	for _, key := range br.txnKeys {
		delete(a.flashSplit, key)
	}
}

// checkXAOutcomes refuses selected XA work whose commit outcome cannot be
// established in the scanned binlog (for example an unresolved XA PREPARE at
// EOF). Committed branches stay and rolled-back branches are skipped.
func (a *Planner) checkXAOutcomes() error {
	if a == nil || a.xa == nil {
		return nil
	}
	for _, id := range a.xa.order {
		br := a.xa.branches[id]
		if br == nil || !br.hasRows {
			continue
		}
		if br.status == xaCommitted || br.status == xaRolledBack {
			continue
		}
		xid := br.rawXID
		if xid == "" {
			xid = br.xid
		}
		if xid == "" {
			xid = "(unknown xid)"
		}
		table := br.table
		if table == "" {
			table = "selected range"
		}
		return refuse("xa_unresolved", table, fmt.Errorf("flashback refused: XA transaction %s on %s has no matching XA COMMIT or XA ROLLBACK in the scanned binlog", xid, table))
	}
	return nil
}

// canonicalXAXID normalizes MySQL/MariaDB XID syntax ('x', X'78',X”,1,
// 'x','b',2 ONE PHASE, etc.) into the canonical X'<gtrid>',X'<bqual>',<fmt>
// form so QueryEvent XIDs and XA_PREPARE_LOG_EVENT XIDs match reliably.
func canonicalXAXID(raw string) string {
	s := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(raw), ";"))
	if s == "" {
		return ""
	}
	gtrid, rest, ok := parseXIDPart(s)
	if !ok {
		return strings.ToLower(s)
	}
	var bqual []byte
	formatID := int64(1)
	rest = strings.TrimSpace(rest)
	if strings.HasPrefix(rest, ",") {
		var ok2 bool
		bqual, rest, ok2 = parseXIDPart(strings.TrimSpace(rest[1:]))
		if !ok2 {
			return strings.ToLower(s)
		}
		rest = strings.TrimSpace(rest)
		if strings.HasPrefix(rest, ",") {
			numPart := strings.TrimSpace(rest[1:])
			fields := strings.Fields(numPart)
			if len(fields) == 0 {
				return strings.ToLower(s)
			}
			v, err := strconv.ParseInt(fields[0], 10, 64)
			if err != nil {
				return strings.ToLower(s)
			}
			formatID = v
		}
	}
	return fmt.Sprintf("X'%x',X'%x',%d", gtrid, bqual, formatID)
}

func parseXIDPart(s string) ([]byte, string, bool) {
	if s == "" {
		return nil, "", false
	}
	if (s[0] == 'X' || s[0] == 'x') && len(s) >= 3 && s[1] == '\'' {
		end := strings.IndexByte(s[2:], '\'')
		if end < 0 {
			return nil, "", false
		}
		rawHex := s[2 : 2+end]
		if len(rawHex)%2 == 1 {
			rawHex = "0" + rawHex
		}
		decoded, err := hex.DecodeString(rawHex)
		if err != nil {
			return nil, "", false
		}
		return decoded, s[3+end:], true
	}
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		end := 2
		for end < len(s) && isHexByte(s[end]) {
			end++
		}
		rawHex := s[2:end]
		if len(rawHex)%2 == 1 {
			rawHex = "0" + rawHex
		}
		decoded, err := hex.DecodeString(rawHex)
		if err != nil {
			return nil, "", false
		}
		return decoded, s[end:], true
	}
	if s[0] != '\'' {
		return nil, "", false
	}
	var out []byte
	for i := 1; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			out = append(out, s[i])
			continue
		}
		if s[i] == '\'' {
			if i+1 < len(s) && s[i+1] == '\'' {
				out = append(out, '\'')
				i++
				continue
			}
			return out, s[i+1:], true
		}
		out = append(out, s[i])
	}
	return nil, "", false
}

func isHexByte(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}
