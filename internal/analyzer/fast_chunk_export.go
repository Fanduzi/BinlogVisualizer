package analyzer

import (
	"math/bits"
	"time"

	"binlogviz/internal/model"
)

var fusedOperations = [...]string{"INSERT", "UPDATE", "DELETE"}

// ExportAnalyzer converts chunk-local state to the existing ordered merge
// format. All retained strings are owned before the mapping is closed.
func (f *FastChunk) ExportAnalyzer() (*Analyzer, error) {
	a := f.a
	a.eventCount = f.events.count
	if f.events.count > 0 {
		a.startTime = time.Unix(int64(f.events.startTS), 0)
		a.endTime = time.Unix(int64(f.events.endTS), 0)
	}
	counted := f.events
	if f.workloadOnly {
		counted = f.workloadEvents
	}
	if counted.count > 0 {
		a.reportAgg.startTime = time.Unix(int64(counted.startTS), 0)
		a.reportAgg.endTime = time.Unix(int64(counted.endTS), 0)
	}
	a.reportAgg.totalEvents = counted.count
	a.txnBuilder.txnCounter = f.seq
	f.exportTables()
	f.exportMinutes()
	f.exportActivityFinal()
	f.exportHot()
	f.exportThreads()
	f.exportPatterns()
	return a, a.activity.Err()
}

// Close releases any spill state when a chunk is replayed.
func (f *FastChunk) Close() { f.a.Close() }

// EffectivePositions reports the retained in-window file span this chunk
// analyzed, zero when it retained no event.
func (a *Analyzer) EffectivePositions() (start, stop int64) {
	if a.selection.EffectiveStartPosition == nil {
		return 0, 0
	}
	return *a.selection.EffectiveStartPosition, *a.selection.EffectiveStopPosition
}

func (f *FastChunk) exportTables() {
	for _, t := range f.tables {
		if t.events == 0 {
			continue
		}
		f.a.tableAgg.tables[t.id] = &tableStats{
			schema: t.id.schema, table: t.id.table, totalRows: t.rows, eventCount: t.events,
			insertRows: t.opRows[0], updateRows: t.opRows[1], deleteRows: t.opRows[2], updateEvents: t.updateEvents,
			noPKInsert: t.noPKRows[0], noPKUpdate: t.noPKRows[1], noPKDelete: t.noPKRows[2],
			binlogBytes: t.bytes, lastChangedAt: time.Unix(int64(t.lastTS), 0), keyStatus: t.keyStatus, txnCount: t.txns,
		}
	}
}

func (f *FastChunk) exportMinutes() {
	buckets := make([]minuteBucket, len(f.minutes))
	operations := make([]operationMinuteStats, len(f.minutes))
	for i, m := range f.minutes {
		minute := time.Unix(m.minute*60, 0)
		operations[i] = operationMinuteStats{insertEvents: m.opEvents[0], updateEvents: m.opEvents[1], deleteEvents: m.opEvents[2]}
		f.a.reportAgg.operationCounts[minute] = &operations[i]
		if m.events != 0 {
			buckets[i] = minuteBucket{minute: minute, totalRows: m.rows, eventCount: m.events, binlogBytes: m.bytes, txnCount: m.txns}
			f.a.minuteAgg.buckets[minute] = &buckets[i]
		}
	}
}

func (f *FastChunk) exportActivity() {
	s := f.a.activity
	for _, cell := range f.cells {
		id := s.idOf(f.tables[cell.id].id)
		if dst := s.touchNanos(cell.minute*int64(time.Minute), id); dst != nil {
			addAct(dst, cell)
		}
	}
}

func (f *FastChunk) exportActivityFinal() {
	s := f.a.activity
	if s.n != 0 {
		f.exportActivity()
		return
	}
	for i := range f.cells {
		cell := &f.cells[i]
		cell.minute *= int64(time.Minute)
		cell.id = s.idOf(f.tables[cell.id].id)
	}
	// Activity is already unique by (minute, table). Build its lookup index
	// only if an ordered merge will add more cells to this store.
	s.cells, s.n, s.index = f.cells, len(f.cells), nil
}

func (f *FastChunk) finishStatements(r *ReportAggregator) {
	for i, s := range f.stmts {
		key := f.fp.mappedSQL(s.sql)
		g := r.fingerprintGroup(key, 1)
		if g == nil {
			continue
		}
		g.statements++
		g.rows += s.rows
		if g.sample == "" {
			g.sample = (stmtSource{raw: s.sql}).summary()
		}
		end := len(f.stmtTables)
		if i+1 < len(f.stmts) {
			end = f.stmts[i+1].start
		}
		for _, entry := range f.stmtTables[s.start:end] {
			g.tables[f.tables[entry.id].name] += entry.rows
		}
	}
}

func (t *fusedTxn) fileStart() int64 {
	if t.wrapperStart != 0 {
		return t.wrapperStart
	}
	return t.startPos
}

func (f *FastChunk) transaction() model.Transaction {
	t := &f.cur
	start, end := time.Unix(int64(t.startTS), 0), time.Unix(int64(t.endTS), 0)
	txn := model.Transaction{
		ServerID: t.serverID, ServerVersion: f.server.serverVersion, ServerFlavor: f.server.serverFlavor,
		OriginalCommitUs: t.original, ImmediateCommitUs: t.immediate,
		TxnStartPath: f.path, TxnStartPos: t.startPos, ThreadID: t.threadID,
		StartTime: start, EndTime: end, Duration: end.Sub(start), TotalRows: t.rows, EventCount: t.events,
		BinlogBytes: t.bytes, BinlogPathStart: f.path, BinlogPathEnd: f.path, PositionStart: t.fileStart(), PositionEnd: t.endPos,
		Completeness: model.TransactionUnknown, Tables: f.txnTables(),
	}
	details := txnDetails{seq: f.seq, gtidSID: f.sid(t.sid), gtidGNO: t.gno, xidUint: t.xid, rawSQL: f.retainedQuery}
	if f.maria {
		txn.GTID = f.mariaGTID(t.sid, t.gno)
		details.gtidSID, details.gtidGNO = "", 0
	}
	if t.startBoundary {
		txn.Completeness = model.TransactionComplete
		if t.fileStart() > 0 && t.endPos > t.fileStart() {
			details.replay = model.TransactionReplaySpan{
				BinlogPathStart: f.path, BinlogPathEnd: f.path, PositionStart: t.fileStart(), PositionEnd: t.endPos, BinlogBytes: t.bytes,
			}
		}
	}
	txn = details.materialize(txn, txn.Tables)
	txn.Operations = f.txnOperations()
	return txn
}

func (f *FastChunk) txnTables() map[string]int {
	t := &f.cur
	if t.tableCount == 0 {
		return nil
	}
	out := make(map[string]int, t.tableCount)
	for _, entry := range t.tables[:min(t.tableCount, len(t.tables))] {
		out[f.tables[entry.id].name] = entry.rows
	}
	for id, rows := range f.extraTables {
		out[f.tables[id].name] = rows
	}
	return out
}

func (f *FastChunk) txnOperations() map[string]int {
	ops := make(map[string]int, bits.OnesCount8(f.cur.opMask))
	for i, name := range fusedOperations {
		if f.cur.opMask&(1<<i) != 0 {
			ops[name] = f.cur.opRows[i]
		}
	}
	return ops
}

// A single table and operation have four possible batch shapes. Larger shapes
// share the standard report identity and ranking code.
type densePattern struct {
	stats         *model.PatternStats
	floor         topNFloor
	ids           [2]uint16
	width, opMask uint8
	tables        [2]int
	ops           [3]int
}

type densePatternKey struct {
	ids                  [2]uint16
	width, opMask, shape uint8
}

func (f *FastChunk) addPattern() (*model.PatternStats, *densePattern) {
	t := &f.cur
	if t.tableCount > 2 {
		txn := model.Transaction{Tables: f.txnTables(), Operations: f.txnOperations(), TotalRows: t.rows, EventCount: t.events}
		return f.a.reportAgg.consumePattern(txn, &txnDetails{rawSQL: f.retainedQuery}), nil
	}
	shape := uint8(rowsPerEventShape(t.rows, t.events))
	key := densePatternKey{width: uint8(t.tableCount), opMask: t.opMask, shape: shape}
	ordered := t.tables
	if t.tableCount == 2 && ordered[1].id < ordered[0].id {
		ordered[0], ordered[1] = ordered[1], ordered[0]
	}
	key.ids[0], key.ids[1] = ordered[0].id, ordered[1].id
	p := f.patternSlot(key)
	if p.stats == nil {
		p.stats = f.a.reportAgg.patternFor(model.Transaction{Tables: f.txnTables(), Operations: f.txnOperations(), TotalRows: t.rows, EventCount: t.events})
		p.ids, p.width, p.opMask = key.ids, key.width, key.opMask
	}
	p.stats.TotalRows += t.rows
	p.stats.TxnCount++
	p.stats.EventCount += t.events
	for i := range key.width {
		p.tables[i] += ordered[i].rows
	}
	for i := range fusedOperations {
		p.ops[i] += t.opRows[i]
	}
	if p.stats.SampleQuerySummary == "" && len(f.retainedQuery) != 0 {
		p.stats.SampleQuerySummary = (stmtSource{raw: f.retainedQuery}).summary()
	}
	return p.stats, p
}

func (f *FastChunk) patternSlot(key densePatternKey) *densePattern {
	if key.width == 1 && bits.OnesCount8(key.opMask) == 1 {
		idx := ((int(key.ids[0])<<2)|bits.TrailingZeros8(key.opMask))*4 + int(key.shape)
		for len(f.patterns) <= idx {
			f.patterns = append(f.patterns, densePattern{})
		}
		return &f.patterns[idx]
	}
	if f.otherPatterns == nil {
		f.otherPatterns = make(map[densePatternKey]*densePattern)
	}
	p := f.otherPatterns[key]
	if p == nil {
		p = &densePattern{}
		f.otherPatterns[key] = p
	}
	return p
}

func (f *FastChunk) exportPatterns() {
	for i := range f.patterns {
		f.exportPattern(&f.patterns[i])
	}
	for _, p := range f.otherPatterns {
		f.exportPattern(p)
	}
}

func (f *FastChunk) exportPattern(p *densePattern) {
	if p.stats == nil {
		return
	}
	for i := range p.width {
		p.stats.Tables[f.tables[p.ids[i]].name] += p.tables[i]
	}
	for i, op := range fusedOperations {
		// Zero-row events still carry an operation key in the standard report.
		if p.opMask&(1<<i) != 0 {
			p.stats.Operations[op] += p.ops[i]
		}
	}
}

func (f *FastChunk) retainRanked(p *model.PatternStats, dense *densePattern, large bool) {
	r := f.a.reportAgg
	txn := f.transaction()
	rank := txnRank{txn: txn, seq: f.seq}
	if !large && !r.acceptsTransaction(rank, p.PatternKey) {
		return
	}
	r.recordRanked(rank, p.PatternKey)
	f.floors = r.rankFloors()
	if dense != nil {
		reps := r.patternRepTxns[p.PatternKey]
		if reps.full() {
			dense.floor = rankFloor(reps.items[0].v)
		}
	}
	if large {
		r.recordLargeTransactionAlerts(txn)
	}
}

func (f *FastChunk) addThread() {
	t := &f.cur
	if t.threadID == 0 {
		return
	}
	idx := f.lastThread
	if idx < 0 || f.threads[idx].threadID != t.threadID || f.threads[idx].serverID != t.serverID {
		idx = f.threadIndex(t.serverID, t.threadID)
		f.lastThread = idx
	}
	thread := &f.threads[idx]
	thread.rows += t.rows
	thread.events += t.events
	thread.txns++
	thread.bytes += t.bytes
	for _, entry := range t.tables[:min(t.tableCount, len(t.tables))] {
		f.addThreadSchema(idx, entry)
	}
	for id, rows := range f.extraTables {
		f.addThreadSchema(idx, tableCount{id, rows})
	}
}

const denseThreadLimit = 32

func (f *FastChunk) threadIndex(server, thread uint32) int {
	key := sessionKey{serverID: server, threadID: thread}
	if f.threadIDs != nil {
		if idx, ok := f.threadIDs[key]; ok {
			return idx
		}
	} else {
		for i, t := range f.threads {
			if t.threadID == thread && t.serverID == server {
				return i
			}
		}
		if len(f.threads) == denseThreadLimit {
			f.threadIDs = make(map[sessionKey]int, len(f.threads)+1)
			for i, t := range f.threads {
				f.threadIDs[sessionKey{serverID: t.serverID, threadID: t.threadID}] = i
			}
		}
	}
	idx := len(f.threads)
	if f.threadIDs != nil {
		f.threadIDs[key] = idx
	}
	f.threads = append(f.threads, denseThread{threadID: thread, serverID: server})
	return idx
}

func (f *FastChunk) addThreadSchema(idx int, entry tableCount) {
	key := threadTable{thread: idx, tableID: entry.id}
	if f.threadCells != nil {
		if i, ok := f.threadCells[key]; ok {
			f.threadSchemas[i].rows += entry.rows
			return
		}
	} else {
		for i := range f.threadSchemas {
			s := &f.threadSchemas[i]
			if s.threadTable == key {
				s.rows += entry.rows
				return
			}
		}
		if len(f.threadSchemas) == denseThreadLimit {
			f.threadCells = make(map[threadTable]int, len(f.threadSchemas)+1)
			for i, s := range f.threadSchemas {
				f.threadCells[s.threadTable] = i
			}
		}
	}
	if f.threadCells != nil {
		f.threadCells[key] = len(f.threadSchemas)
	}
	f.threadSchemas = append(f.threadSchemas, threadSchema{threadTable: key, rows: entry.rows})
}

func (f *FastChunk) exportThreads() {
	if len(f.threads) == 0 {
		return
	}
	byKey := make(map[sessionKey]*threadAccum, len(f.threads))
	workers := make([]threadAccum, len(f.threads))
	for i, t := range f.threads {
		workers[i] = threadAccum{serverID: t.serverID, threadID: t.threadID, rows: t.rows, events: t.events, txns: t.txns, bytes: t.bytes}
		byKey[sessionKey{serverID: t.serverID, threadID: t.threadID}] = &workers[i]
	}
	for _, entry := range f.threadSchemas {
		if schema := f.tables[entry.tableID].threadSchema; schema != "" {
			thread := &workers[entry.thread]
			if thread.schemas == nil {
				thread.schemas = make(map[string]int)
			}
			thread.schemas[schema] += entry.rows
		}
	}
	f.a.reportAgg.threads.byKey = byKey
}

type delayRankFloor struct {
	delayUs     int64
	immediateNS int64
	set         bool
}

func (f *FastChunk) addDelay() {
	t := &f.cur
	if t.original == 0 || t.immediate == 0 {
		return
	}
	r := f.a.reportAgg
	tracker := &r.applyDelay
	duration := time.Duration(int64(t.immediate)-int64(t.original)) * time.Microsecond
	delay := duration.Microseconds()
	immediateNS := int64(t.immediate) * int64(time.Microsecond)
	tracker.values.add(delay)
	if !tracker.has || delay > tracker.maxUs || (delay == tracker.maxUs && immediateNS < tracker.maxImmediate.UnixNano()) {
		tracker.has, tracker.maxUs = true, delay
		tracker.maxImmediate = model.UnixMicroTime(t.immediate)
	}
	floor := f.delayFloor
	if floor.set && (delay < floor.delayUs || (delay == floor.delayUs && immediateNS > floor.immediateNS)) {
		return
	}
	f.rankDelay(tracker, duration, r.opts.TopTransactions)
}

func (f *FastChunk) rankDelay(tracker *applyDelayTracker, duration time.Duration, limit int) {
	t := &f.cur
	if tracker.top == nil {
		tracker.top = newTopN(limit, applyDelayBetter)
	}
	cand := delayCand{sid: f.sid(t.sid), gno: t.gno, txn: model.ApplyDelayTxn{
		TxnStartPath: f.path, TxnStartPos: t.startPos,
		OriginalCommit: model.UnixMicroTime(t.original), ImmediateCommit: model.UnixMicroTime(t.immediate), Delay: duration,
	}}
	if !tracker.top.accepts(cand) {
		return
	}
	cand.txn.Tables = f.txnTables()
	for name, rows := range cand.txn.Tables {
		if rows == 0 {
			delete(cand.txn.Tables, name)
		}
	}
	if len(cand.txn.Tables) == 0 {
		cand.txn.Tables = nil
	}
	tracker.top.add(cand)
	if tracker.top.full() {
		root := tracker.top.items[0].v.txn
		f.delayFloor = delayRankFloor{delayUs: root.Delay.Microseconds(), immediateNS: root.ImmediateCommit.UnixNano(), set: true}
	}
}
