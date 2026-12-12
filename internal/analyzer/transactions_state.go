// Package analyzer accumulates and finalizes in-flight transactions.
package analyzer

import (
	"strconv"
	"time"

	"binlogviz/internal/model"
)

type inFlightTxn struct {
	serverProvenance
	singles                    txnSingles
	serverComplete             bool
	txnKey                     string
	seq                        uint64
	xaXID                      string
	gtid                       string
	gtidSID                    string
	gtidGNO                    int64
	threadID                   uint32
	xid                        string
	xidUint                    uint64
	actorUser                  string
	actorHost                  string
	startedByGTID              bool
	isExplicit                 bool // true if started with BEGIN, false if implicit
	hasStartBoundary           bool
	hasEndBoundary             bool
	suspendedAtXAEnd           bool
	hadBeforeWindow            bool
	hadAfterWindow             bool
	startTime                  time.Time
	endTime                    time.Time
	fullBinlogBytes            int64
	fullBinlogPathStart        string
	fullBinlogPathEnd          string
	fullPositionStart          int64
	fullPositionEnd            int64
	totalRows                  int
	eventCount                 int
	binlogBytes                int64
	binlogPathStart            string
	binlogPathEnd              string
	positionStart              int64
	positionEnd                int64
	windowFileSpan             repeatedFileSpan
	fullFileSpan               repeatedFileSpan
	tables                     map[tableIdentity]int
	operations                 map[string]int
	rowOperation               string
	querySQL                   string // Bounded SQL from ROWS_QUERY event
	rawSQL                     []byte // Mapped SQL while its file stays mapped
	queryTruncated             bool
	queryOriginalBytes         int // Original SQL byte count before truncation
	retainedQuerySQL           string
	retainedQueryRaw           []byte
	retainedQueryTruncated     bool
	retainedQueryOriginalBytes int
	// stmtSeq increments on every ROWS_QUERY event so identical statements
	// arriving under separate events still count as separate occurrences.
	// emittedStmtSeq marks which occurrence the last stmts entry holds.
	stmtSeq              uint64
	emittedStmtSeq       uint64
	stmts                []model.RetainedStatement
	stmtSources          []stmtSource
	unclassifiedPrefix   string
	sawIgnoredQuery      bool
	sawSavepointRollback bool
	rowImages            []model.RowImage
	rowImagesOmitted     int
	originalCommitUs     uint64
	immediateCommitUs    uint64
	txnStartPath         string
	txnStartPos          int64
}

func (b *TransactionBuilder) startTransaction(isExplicit bool, ev *model.NormalizedEvent) {
	// Preserve recycled maps across groups that only use the inline slots.
	if b.tableScratch != nil {
		b.spareTables, b.tableScratch = b.tableScratch, nil
	}
	if b.operationScratch != nil {
		b.spareOperations, b.operationScratch = b.operationScratch, nil
	}
	p := serverProvenance{ev.ServerID, ev.ServerVersion, ev.ServerFlavor}
	if b.lastServer != p {
		b.lastServer, b.lastServerComplete = p, p.complete()
	}
	b.txnCounter++
	b.scratch = inFlightTxn{seq: b.txnCounter, isExplicit: isExplicit, serverProvenance: b.lastServer, serverComplete: b.lastServerComplete}
	b.current = &b.scratch
	if b.groupKeys {
		b.current.key()
	}
}

func (b *TransactionBuilder) accumulateInTxnEvent(ev *model.NormalizedEvent, relation windowRelation) {
	if b.current == nil {
		return
	}
	b.observeEvent(ev, relation)
}

func (b *TransactionBuilder) accumulateRowEvent(ev *model.NormalizedEvent, relation windowRelation) {
	// If no transaction in flight, start an implicit one
	if b.current == nil {
		b.startTransaction(false, ev)
	}
	b.observeEvent(ev, relation)
	if relation != insideWindow {
		return
	}

	b.current.totalRows += ev.RowCount
	b.current.eventCount++
	b.current.retainedQuerySQL = b.current.querySQL
	b.current.retainedQueryRaw = b.current.rawSQL
	b.current.retainedQueryTruncated = b.current.queryTruncated
	b.current.retainedQueryOriginalBytes = b.current.queryOriginalBytes

	b.recordStatementOccurrence(ev)

	// Track table: "schema.table"
	if ev.Schema != "" && ev.Table != "" {
		b.current.singles.table.add(&b.current.tables, &b.spareTables, newTableIdentity(ev.Schema, ev.Table), ev.RowCount)
	}

	// Track operation
	operation := ev.Operation
	if b.current.rowOperation != "" {
		operation = b.current.rowOperation
	}
	if operation != "" {
		b.current.singles.op.add(&b.current.operations, &b.spareOperations, operation, ev.RowCount)
	}
	b.appendRowImages(ev)
}

// appendRowImages keeps at most MaxRowImagesPerTxn cell images on the open
// transaction: one capped slice per in-flight transaction. Evicting to a side
// store would only matter for --top-transactions 0 on a huge file.
func (b *TransactionBuilder) appendRowImages(ev *model.NormalizedEvent) {
	if b.current == nil || (len(ev.RowImages) == 0 && ev.RowImagesOmitted == 0) {
		return
	}
	room := model.MaxRowImagesPerTxn - len(b.current.rowImages)
	if room < 0 {
		room = 0
	}
	take := len(ev.RowImages)
	if take > room {
		take = room
	}
	if take > 0 {
		b.current.rowImages = append(b.current.rowImages, ev.RowImages[:take]...)
	}
	b.current.rowImagesOmitted += ev.RowImagesOmitted + len(ev.RowImages) - take
}

func (b *TransactionBuilder) finalizeTransaction() {
	if b.current == nil {
		return
	}
	openExplicit := b.current.isExplicit && !b.current.hasEndBoundary && b.current.xaXID == ""

	if start, end, ok := b.current.windowFileSpan.shared(); ok {
		b.current.positionStart = start
		b.current.positionEnd = end
	}
	var openDML *model.OpenDMLGroup
	if openExplicit && b.current.totalRows > 0 {
		b.current.singles.table.promote(&b.current.tables, &b.spareTables)
		group := openDMLGroupFrom(b.current)
		openDML = &group
	}
	if !b.streaming {
		if openExplicit {
			b.openExplicitGroups++
		}
		if openDML != nil {
			b.openDML = append(b.openDML, *openDML)
		}
	}
	if start, end, ok := b.current.fullFileSpan.shared(); ok {
		b.current.fullPositionStart = start
		b.current.fullPositionEnd = end
		b.current.fullBinlogBytes = end - start
	}

	binlogBytes := b.current.binlogBytes
	if b.current.binlogPathStart != "" &&
		b.current.binlogPathStart == b.current.binlogPathEnd &&
		b.current.positionEnd > b.current.positionStart {
		binlogBytes = b.current.positionEnd - b.current.positionStart
	}

	txn := model.Transaction{
		TxnKey:            b.current.txnKey,
		XAXID:             b.current.xaXID,
		ServerID:          b.current.serverID,
		ServerVersion:     b.current.serverVersion,
		ServerFlavor:      b.current.serverFlavor,
		GTID:              b.current.gtid,
		OriginalCommitUs:  b.current.originalCommitUs,
		ImmediateCommitUs: b.current.immediateCommitUs,
		TxnStartPath:      txnStartPath(b.current),
		TxnStartPos:       txnStartPos(b.current),
		ThreadID:          b.current.threadID,
		XID:               b.current.xid,
		ActorUser:         b.current.actorUser,
		ActorHost:         b.current.actorHost,
		StartTime:         b.current.startTime,
		EndTime:           b.current.endTime,
		Duration:          b.current.endTime.Sub(b.current.startTime),
		TotalRows:         b.current.totalRows,
		EventCount:        b.current.eventCount,
		BinlogBytes:       binlogBytes,
		BinlogPathStart:   b.current.binlogPathStart,
		BinlogPathEnd:     b.current.binlogPathEnd,
		PositionStart:     b.current.positionStart,
		PositionEnd:       b.current.positionEnd,
		Completeness:      b.current.completeness(),
		RowImages:         b.current.rowImages,
		RowImagesOmitted:  b.current.rowImagesOmitted,
	}
	if b.streaming {
		// The report drains these slots alongside the pending transaction details.
		b.pendingSingles = append(b.pendingSingles[:len(b.pending)], b.current.singles)
	} else {
		b.current.singles.table.promote(&b.current.tables, &b.spareTables)
		b.current.singles.op.promote(&b.current.operations, &b.spareOperations)
	}
	b.finishTransaction(txn, openExplicit, openDML)
	b.current = nil
}

func txnKey(seq uint64) string {
	return "txn-" + strconv.FormatUint(seq, 10)
}

// key is the group's transaction key. It is formatted on first use, so a
// stream without selectors or sinks only pays for the groups a report keeps.
func (t *inFlightTxn) key() string {
	if t.txnKey == "" {
		t.txnKey = txnKey(t.seq)
	}
	return t.txnKey
}

func (b *TransactionBuilder) updateBinlogCoverage(ev *model.NormalizedEvent) {
	if b.current == nil {
		return
	}
	b.current.binlogBytes += ev.BinlogBytes

	if b.current.binlogPathStart == "" && ev.BinlogPath != "" {
		b.current.binlogPathStart = ev.BinlogPath
	}
	if b.current.positionStart == 0 && ev.PositionStart != 0 {
		b.current.positionStart = ev.PositionStart
	}
	if ev.BinlogPath != "" {
		b.current.binlogPathEnd = ev.BinlogPath
	}
	if ev.PositionEnd != 0 {
		b.current.positionEnd = ev.PositionEnd
	}
	b.current.windowFileSpan.note(ev.PositionStart, ev.PositionEnd)
}

func (b *TransactionBuilder) observeEvent(ev *model.NormalizedEvent, relation windowRelation) {
	if b.current == nil {
		return
	}
	b.lastEventTxnSeq = b.current.seq
	switch relation {
	case beforeWindow:
		b.current.hadBeforeWindow = true
	case afterWindow:
		b.current.hadAfterWindow = true
	case outsideBoth:
		b.current.hadBeforeWindow = true
		b.current.hadAfterWindow = true
	case insideWindow:
		// MySQL writes the GTID event first and stamps it at commit, same as the XID.
		// BEGIN and row events keep their statement start, so the wall span is earliest to latest.
		if !ev.Timestamp.IsZero() {
			if b.current.startTime.IsZero() || ev.Timestamp.Before(b.current.startTime) {
				b.current.startTime = ev.Timestamp
			}
			if ev.Timestamp.After(b.current.endTime) {
				b.current.endTime = ev.Timestamp
			}
		}
		b.updateBinlogCoverage(ev)
	}
	b.current.fullBinlogBytes += ev.BinlogBytes
	if b.current.fullBinlogPathStart == "" && ev.BinlogPath != "" {
		b.current.fullBinlogPathStart = ev.BinlogPath
	}
	if b.current.fullPositionStart == 0 && ev.PositionStart != 0 {
		b.current.fullPositionStart = ev.PositionStart
	}
	if ev.BinlogPath != "" {
		b.current.fullBinlogPathEnd = ev.BinlogPath
	}
	if ev.PositionEnd != 0 {
		b.current.fullPositionEnd = ev.PositionEnd
	}
	b.current.fullFileSpan.note(ev.PositionStart, ev.PositionEnd)
}

func (t *inFlightTxn) completeness() model.TransactionCompleteness {
	if !t.hasStartBoundary || !t.hasEndBoundary {
		return model.TransactionUnknown
	}
	switch {
	case t.hadBeforeWindow && t.hadAfterWindow:
		return model.TransactionPartialBoth
	case t.hadBeforeWindow:
		return model.TransactionPartialStart
	case t.hadAfterWindow:
		return model.TransactionPartialEnd
	default:
		return model.TransactionComplete
	}
}
