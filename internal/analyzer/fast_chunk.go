package analyzer

import (
	"math"
	"slices"
	"time"

	"binlogviz/internal/binlog"
	"binlogviz/internal/model"
)

// FastChunk accumulates one mapped chunk for the ordered analyzer merge.
// Table IDs and transaction state are local to the worker that owns it.
type FastChunk struct {
	path         string
	a            *Analyzer
	server       serverProvenance
	selection    binlog.FusedChunkSelection
	workloadOnly bool
	group        *fusedGroupSelection
	maria        bool
	mariaFile    bool

	tableIDs        map[tableIdentity]uint16
	tables          []denseTable
	minutes         []denseMinute
	minutePages     [maxDenseMinutes / minutePageSize]uint16
	minuteIndex     [][minutePageSize]uint32
	overflowMinutes map[int64]uint32
	baseMin         int64
	lastMinute      uint32

	cells     []actRec
	cellIndex []uint32
	lastCell  uint32

	seq                  uint64
	cur                  fusedTxn
	extraTables          map[uint16]int
	sids                 []string
	sidIdx               uint16
	query, retainedQuery []byte
	stmts                []denseStatement
	stmtTables           []tableCount
	fp                   fingerprintMemo

	threads       []denseThread
	threadIDs     map[sessionKey]int
	lastThread    int
	threadSchemas []threadSchema
	threadCells   map[threadTable]int
	patterns      []densePattern
	otherPatterns map[densePatternKey]*densePattern
	floors        topNFloors
	delayFloor    delayRankFloor
	hot           denseHot

	events, workloadEvents eventSpan
	replay                 bool
	startEdge, stopEdge    bool
	trackPositions         bool
	effStart, effStop      int64
}

type eventSpan struct {
	count          int
	startTS, endTS uint32
}

func (s *eventSpan) add(ts uint32) {
	if s.count == 0 {
		s.startTS, s.endTS = ts, ts
	} else {
		s.startTS, s.endTS = min(s.startTS, ts), max(s.endTS, ts)
	}
	s.count++
}

type denseTable struct {
	id                               tableIdentity
	name, threadSchema, keyStatus    string
	rows, events, updateEvents, txns int
	opRows, noPKRows                 [3]int
	bytes                            int64
	lastTxn                          uint64
	lastTS                           uint32
	allowed, ranked                  bool
	gap                              string
}

type denseMinute struct {
	minute, bytes      int64
	rows, events, txns int
	opEvents           [3]int
	lastTxn            uint64
}

// The current transaction contains only scalars. Variable-width state lives
// in worker scratch and is reused when a group closes.
type fusedTxn struct {
	startPos, endPos, bytes, wrapperStart int64
	startTS, endTS                        uint32
	serverID, threadID                    uint32
	gno                                   int64
	original, immediate, xid              uint64
	sid                                   uint16
	rows, events, tableCount              int
	tables                                [2]tableCount
	opRows                                [3]int
	opMask                                uint8
	open, startBoundary, pendingStatement bool
}

type tableCount struct {
	id   uint16
	rows int
}

type denseStatement struct {
	sql         []byte
	start, rows int
}

type denseThread struct {
	serverID, threadID uint32
	rows, events, txns int
	bytes              int64
}

type threadTable struct {
	thread  int
	tableID uint16
}

type threadSchema struct {
	threadTable
	rows int
}

// NewFastChunk creates a worker for standard analyze options.
func NewFastChunk(opts Options, binlogPath string) *FastChunk {
	a := New(opts)
	selection := binlog.FusedChunkSelection{End: math.MaxUint32}
	if opts.Start != nil {
		selection.Start = min(opts.Start.Unix(), math.MaxUint32+1)
		// Event timestamps are integral seconds, so round the inclusive start up.
		if opts.Start.Nanosecond() != 0 {
			selection.Start++
		}
	}
	if opts.End != nil {
		selection.End = opts.End.Unix()
	}
	if opts.StartPosition != nil {
		selection.StartPosition = *opts.StartPosition
	}
	if opts.StopPosition != nil {
		selection.StopPosition = *opts.StopPosition
	}
	for i, operation := range fusedOperations {
		if a.filter.AllowOperation(operation) {
			selection.OpMask |= 1 << i
		}
	}
	f := &FastChunk{
		path: binlogPath, a: a, tableIDs: make(map[tableIdentity]uint16), lastThread: -1,
		selection: selection, workloadOnly: opts.HasObjectFilters() || opts.HasDMLFilter(),
		trackPositions: opts.HasPositionSelectors(),
	}
	if opts.HasGTIDSelectors() || opts.HasThreadIDSelector() {
		f.group = &fusedGroupSelection{selector: opts.GTIDSelector, thread: opts.HasThreadIDSelector(), matched: !opts.HasGTIDSelectors()}
		f.selection.Group = true
	}
	return f
}

// Selection returns the precomputed time and DML selectors for the scanner.
func (f *FastChunk) Selection() binlog.FusedChunkSelection { return f.selection }

// RegisterTable assigns one dense ID and filter decision per table identity.
// Each row event still carries its own metadata verdict.
func (f *FastChunk) RegisterTable(schema, table string) (uint16, bool) {
	key := newTableIdentity(schema, table)
	if id, ok := f.tableIDs[key]; ok {
		return id, f.tables[id].allowed
	}
	if len(f.tables) == math.MaxUint16 {
		return math.MaxUint16, false
	}
	id := uint16(len(f.tables))
	entry := denseTable{id: key, allowed: f.a.filter.Allow(schema, table)}
	if entry.allowed {
		entry.name = key.String()
		entry.threadSchema = schemaOfTableKey(entry.name)
	}
	f.tableIDs[key] = id
	f.tables = append(f.tables, entry)
	return id, entry.allowed
}

// SetServer records the provenance of the next in-window event.
func (f *FastChunk) SetServer(id uint32, version, flavor string) {
	f.server = serverProvenance{id, version, flavor}
	if !f.workloadOnly && f.group == nil {
		f.a.reportAgg.consumeProvenance(id, version, flavor)
	}
}

// SkipTransactions preserves serial sequence numbers across out-of-window groups.
func (f *FastChunk) SkipTransactions(count uint64) { f.seq += count }

// OnGTID opens a group named by an untagged MySQL GTID.
func (f *FastChunk) OnGTID(ts uint32, start, end, size int64, sid string, gno int64, original, immediate uint64) {
	f.startGTID(ts, start, end, size, original, immediate)
	if f.group != nil {
		f.group.matched = f.group.selector.matchMySQL(sid, uint64(gno))
		f.retainOpeningGTID(ts)
		if !f.group.matched {
			return
		}
	}
	f.cur.sid, f.cur.gno = f.internSID(sid), gno
}

func (f *FastChunk) internSID(sid string) uint16 {
	if f.sidIdx == 0 || f.sids[f.sidIdx-1] != sid {
		idx := slices.Index(f.sids, sid)
		if idx == -1 {
			if len(f.sids) == math.MaxUint16 {
				f.replay = true
				return 0
			}
			idx = len(f.sids)
			f.sids = append(f.sids, sid)
		}
		f.sidIdx = uint16(idx + 1)
	}
	return f.sidIdx
}

// OnAnonymousGTID opens a group without a printable GTID.
func (f *FastChunk) OnAnonymousGTID(ts uint32, start, end, size int64, original, immediate uint64) {
	f.startGTID(ts, start, end, size, original, immediate)
	if f.group != nil {
		f.retainOpeningGTID(ts)
	}
}

func (f *FastChunk) startGTID(ts uint32, start, end, size int64, original, immediate uint64) {
	if f.group == nil {
		f.countEvent(ts)
	}
	f.start(ts, start, end, size)
	f.cur.startBoundary = true
	f.cur.original, f.cur.immediate = original, immediate
}

// OnBegin opens an explicit group or extends the preceding GTID group.
func (f *FastChunk) OnBegin(ts uint32, start, end, size int64, threadID uint32) {
	f.start(ts, start, end, size)
	f.cur.startBoundary, f.cur.threadID = true, threadID
	if f.group == nil || f.retainGroupEvent(ts) {
		f.countEvent(ts)
	}
}

// OnCommit closes the open group.
func (f *FastChunk) OnCommit(ts uint32, start, end, size int64, threadID uint32) {
	if f.cur.open && f.cur.threadID == 0 {
		f.cur.threadID = threadID
	}
	if f.group == nil || f.retainGroupEvent(ts) {
		f.countEvent(ts)
		if !f.cur.open {
			f.observeEffectiveSpan(start, end)
		}
	}
	if f.cur.open {
		f.observe(ts, start, end, size)
		f.commit()
	}
}

// OnXID closes the open group with its storage-engine transaction ID.
func (f *FastChunk) OnXID(ts uint32, start, end, size int64, xid uint64) {
	if f.group == nil || f.retainGroupEvent(ts) {
		f.countEvent(ts)
		if !f.cur.open {
			f.observeEffectiveSpan(start, end)
		}
	}
	if f.cur.open {
		f.cur.xid = xid
		f.observe(ts, start, end, size)
		f.commit()
	}
}

// OnRowsQuery supplies the SQL for the next statement occurrence.
func (f *FastChunk) OnRowsQuery(ts uint32, start, end, size int64, sql []byte) {
	f.start(ts, start, end, size)
	if couldBeDDLBytes(sql) {
		f.replay = true
	}
	if f.group != nil && !f.retainGroupEvent(ts) {
		return
	}
	f.countEvent(ts)
	f.query, f.cur.pendingStatement = sql, true
}

// OnTableMap counts the mapping event in the summary and in any open group.
func (f *FastChunk) OnTableMap(ts uint32, start, end, size int64, _ uint16) {
	if f.group == nil || f.retainGroupEvent(ts) {
		f.countEvent(ts)
		if !f.cur.open {
			f.observeEffectiveSpan(start, end)
		}
	}
	if f.cur.open {
		f.observe(ts, start, end, size)
	}
}

// OnSkippedRows clears the pending SQL context after an in-window row rejection.
func (f *FastChunk) OnSkippedRows() {
	f.query, f.cur.pendingStatement = nil, false
}

// OnRows counts a row event and attributes its keys and statement context.
func (f *FastChunk) OnRows(ts uint32, start, end, size int64, id uint16, op uint8, rows int, status, prefix string, signed bool, ints []uint64, strs []string, fromSchema bool) {
	if f.group != nil && !f.retainGroupEvent(ts) {
		if f.cur.open {
			f.observe(ts, start, end, size)
		} else {
			f.replay = true
		}
		return
	}
	f.countEvent(ts)
	if f.workloadOnly {
		f.workloadEvents.add(ts)
		f.a.reportAgg.consumeProvenance(f.server.serverID, f.server.serverVersion, f.server.serverFlavor)
	}
	f.start(ts, start, end, size)
	t := &f.cur
	t.rows += rows
	t.events++
	t.opRows[op] += rows
	t.opMask |= 1 << op
	table, minute := &f.tables[id], f.minute(int64(ts)/60)
	minute.opEvents[op]++
	named := table.id.schema != "" && table.id.table != ""
	if named {
		f.addTxnTable(id, rows)
		f.addTable(table, ts, op, rows, size, status)
		if rows > 0 {
			minute.addRows(f.seq, rows, size)
		}
		f.addActivity(minute.minute, id, op, rows, size)
		if op != 0 {
			f.observeHot(id, ts, status, prefix, signed, ints, strs, fromSchema)
		}
	}
	f.recordStatement(id, rows, named)
}

// NeedsReplay reports whether the exact analyzer must finish this chunk.
func (f *FastChunk) NeedsReplay() bool { return f.replay || f.cur.open }

// OnPositionWindow records the --start-position/--stop-position edges this
// chunk read, so the merge can validate them once all chunks are merged.
func (f *FastChunk) OnPositionWindow(start, stop bool) {
	f.startEdge, f.stopEdge = start, stop
}

// PositionEdges reports the position window edges this chunk observed.
func (f *FastChunk) PositionEdges() (start, stop bool) { return f.startEdge, f.stopEdge }

// EffectivePositions reports the retained in-window file span, zero when the
// chunk retained no event.
func (f *FastChunk) EffectivePositions() (start, stop int64) { return f.effStart, f.effStop }

// observeEffectiveSpan records the span of the events this chunk retains, the
// ones the serial analyzer lists as the effective selection.
func (f *FastChunk) observeEffectiveSpan(start, end int64) {
	if !f.trackPositions || start <= 0 || end <= start {
		return
	}
	if f.effStart == 0 || start < f.effStart {
		f.effStart = start
	}
	f.effStop = max(f.effStop, end)
}

func (f *FastChunk) countEvent(ts uint32) {
	if f.events.count == 0 {
		f.baseMin = int64(ts) / 60
	}
	f.events.add(ts)
}

func (f *FastChunk) start(ts uint32, start, end, size int64) {
	if !f.cur.open {
		f.seq++
		f.cur = fusedTxn{open: true, startTS: ts, endTS: ts, serverID: f.server.serverID}
	}
	f.observe(ts, start, end, size)
}

func (f *FastChunk) observe(ts uint32, start, end, size int64) {
	t := &f.cur
	// A repeated wrapper span owns the report's file coverage. Preserve
	// startPos separately as the opening GTID's position.
	if t.endPos == end && start > 0 && end > start {
		if size == 0 {
			t.wrapperStart = start
		} else {
			f.replay = true
		}
	}
	t.bytes += size
	if t.startPos == 0 {
		t.startPos = start
	}
	if end != 0 {
		t.endPos = end
	}
	t.startTS, t.endTS = min(t.startTS, ts), max(t.endTS, ts)
	if t.serverID == 0 {
		t.serverID = f.server.serverID
	}
}

func (f *FastChunk) addTxnTable(id uint16, rows int) {
	t := &f.cur
	for i := range min(t.tableCount, len(t.tables)) {
		if t.tables[i].id == id {
			t.tables[i].rows += rows
			return
		}
	}
	if t.tableCount < len(t.tables) {
		t.tables[t.tableCount] = tableCount{id, rows}
	} else {
		if f.extraTables == nil {
			f.extraTables = make(map[uint16]int)
		}
		if _, found := f.extraTables[id]; found {
			f.extraTables[id] += rows
			return
		}
		f.extraTables[id] = rows
	}
	t.tableCount++
}

func (f *FastChunk) addTable(t *denseTable, ts uint32, op uint8, rows int, size int64, status string) {
	t.rows += rows
	t.opRows[op] += rows
	t.events++
	t.bytes += size
	t.lastTS = max(t.lastTS, ts)
	if op == 1 {
		t.updateEvents++
	}
	if t.lastTxn != f.seq {
		t.lastTxn = f.seq
		t.txns++
	}
	if status == "" {
		status = model.KeyStatusUnknown
	}
	if t.keyStatus != status {
		t.keyStatus = mergeKeyStatus(t.keyStatus, status)
	}
	if status == model.KeyStatusNoPK {
		t.noPKRows[op] += rows
	}
}

const (
	maxDenseMinutes = 8192
	minutePageSize  = 64
)

func (f *FastChunk) minute(at int64) *denseMinute {
	if idx := f.lastMinute; idx != 0 && f.minutes[idx-1].minute == at {
		return &f.minutes[idx-1]
	}
	idx := f.minuteSlot(at)
	f.lastMinute = idx
	return &f.minutes[idx-1]
}

func (f *FastChunk) minuteSlot(at int64) uint32 {
	delta := at - f.baseMin
	if delta >= 0 && delta < maxDenseMinutes {
		// Leave spans without any events unallocated even when they fall inside
		// the direct-index window.
		page := &f.minutePages[delta/minutePageSize]
		if *page == 0 {
			f.minuteIndex = append(f.minuteIndex, [minutePageSize]uint32{})
			*page = uint16(len(f.minuteIndex))
		}
		slot := &f.minuteIndex[*page-1][delta%minutePageSize]
		if *slot == 0 {
			f.minutes = append(f.minutes, denseMinute{minute: at})
			*slot = uint32(len(f.minutes))
		}
		return *slot
	}
	idx := f.overflowMinutes[at]
	if idx == 0 {
		if f.overflowMinutes == nil {
			f.overflowMinutes = make(map[int64]uint32)
		}
		f.minutes = append(f.minutes, denseMinute{minute: at})
		idx = uint32(len(f.minutes))
		f.overflowMinutes[at] = idx
	}
	return idx
}

func (m *denseMinute) addRows(seq uint64, rows int, size int64) {
	m.rows += rows
	m.events++
	m.bytes += size
	if m.lastTxn != seq {
		m.lastTxn = seq
		m.txns++
	}
}

func (f *FastChunk) addActivity(minute int64, id uint16, op uint8, rows int, size int64) {
	if f.lastCell == 0 || f.cells[f.lastCell-1].minute != minute || f.cells[f.lastCell-1].id != uint32(id) {
		f.lastCell = f.activityCell(minute, uint32(id))
	}
	cell := &f.cells[f.lastCell-1]
	cell.events++
	cell.bytes += uint64(size)
	cell.rows += uint64(rows)
	cell.tableRows += uint64(rows)
	switch op {
	case 0:
		cell.insertRows += uint64(rows)
	case 1:
		cell.updateRows += uint64(rows)
	case 2:
		cell.deleteRows += uint64(rows)
	}
}

func (f *FastChunk) activityCell(minute int64, id uint32) uint32 {
	if len(f.cellIndex) == 0 {
		f.cellIndex = make([]uint32, 32)
	}
	slot := f.activitySlot(minute, id)
	if found := f.cellIndex[slot]; found != 0 {
		return found
	}
	if len(f.cells) >= max(1, activityInlineLimit) {
		f.exportActivity()
		f.cells = f.cells[:0]
		clear(f.cellIndex)
		slot = f.activitySlot(minute, id)
	} else if len(f.cells)*2 >= len(f.cellIndex) {
		f.cellIndex = make([]uint32, len(f.cellIndex)*2)
		for i, cell := range f.cells {
			f.cellIndex[f.activitySlot(cell.minute, cell.id)] = uint32(i + 1)
		}
		slot = f.activitySlot(minute, id)
	}
	f.cells = append(f.cells, actRec{minute: minute, id: id})
	f.cellIndex[slot] = uint32(len(f.cells))
	return uint32(len(f.cells))
}

func (f *FastChunk) activitySlot(minute int64, id uint32) uint64 {
	mask := uint64(len(f.cellIndex) - 1)
	for at := mixDenseKey(uint64(minute)<<16|uint64(id)) & mask; ; at = (at + 1) & mask {
		idx := f.cellIndex[at]
		if idx == 0 || (f.cells[idx-1].minute == minute && f.cells[idx-1].id == id) {
			return at
		}
	}
}

func mixDenseKey(v uint64) uint64 {
	v = (v ^ (v >> 30)) * 0xbf58476d1ce4e5b9
	v = (v ^ (v >> 27)) * 0x94d049bb133111eb
	return v ^ (v >> 31)
}

func (f *FastChunk) recordStatement(id uint16, rows int, named bool) {
	f.retainedQuery = f.query
	if f.query == nil {
		return
	}
	if f.cur.pendingStatement {
		f.stmts = append(f.stmts, denseStatement{sql: f.query, start: len(f.stmtTables)})
		f.cur.pendingStatement = false
	}
	s := &f.stmts[len(f.stmts)-1]
	s.rows += rows
	if !named {
		return
	}
	for i := s.start; i < len(f.stmtTables); i++ {
		if f.stmtTables[i].id == id {
			f.stmtTables[i].rows += rows
			return
		}
	}
	f.stmtTables = append(f.stmtTables, tableCount{id, rows})
}

func (f *FastChunk) sid(sid uint16) string {
	if sid == 0 {
		return ""
	}
	return f.sids[sid-1]
}

func (f *FastChunk) commit() {
	if f.trackPositions && (f.group == nil || f.group.retained) {
		f.observeEffectiveSpan(f.cur.startPos, f.cur.endPos)
	}
	if f.group != nil {
		f.finishGroup()
	}
	if f.cur.rows > 0 {
		f.finishTxn()
	}
	f.maria = false
	f.cur = fusedTxn{}
	f.query, f.retainedQuery = nil, nil
	clear(f.stmts)
	f.stmts, f.stmtTables = f.stmts[:0], f.stmtTables[:0]
	clear(f.extraTables)
}

func (f *FastChunk) finishTxn() {
	t := &f.cur
	if t.endPos > t.fileStart() {
		t.bytes = t.endPos - t.fileStart()
	}
	r := f.a.reportAgg
	if f.workloadOnly {
		r.consumeProvenance(t.serverID, f.server.serverVersion, f.server.serverFlavor)
	}
	r.totalTransactions++
	r.totalRows += t.rows
	if f.retainedQuery != nil {
		r.sqlContextAvailable = true
		if len(f.retainedQuery) > model.MaxStoredSQLBytes {
			r.warnings++
		}
	}
	f.finishStatements(r)
	f.addThread()
	f.addDelay()
	if !t.startBoundary {
		r.consumeIncomplete(f.transaction(), f.seq)
		return
	}
	dur := time.Duration(t.endTS-t.startTS) * time.Second
	r.durations.add(dur)
	r.txnSize.addValues(t.rows, t.bytes)
	pattern, dense := f.addPattern()
	large := (r.opts.LargeTxnRows > 0 && t.rows > r.opts.LargeTxnRows) || (r.opts.LargeTxnDuration > 0 && dur > r.opts.LargeTxnDuration)
	if !large && dense != nil && dense.floor.rejects(int64(t.rows), t.bytes) && f.floors.rejectsValues(t.rows, t.tableCount, t.bytes, dur) {
		return
	}
	f.retainRanked(pattern, dense, large)
}
