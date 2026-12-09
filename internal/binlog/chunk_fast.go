package binlog

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

// FusedChunkSink receives one transaction-closed chunk. Row operation codes
// 0, 1 and 2 mean INSERT, UPDATE and DELETE. Key slices are reused after the
// call. SQL bytes remain valid until the mapping is closed.
type FusedChunkSink interface {
	Selection() FusedChunkSelection
	RegisterTable(schema, table string) (id uint16, allowed bool)
	SkipTransactions(count uint64)
	// OnPositionWindow reports which requested window edges this chunk read.
	OnPositionWindow(start, stop bool)
	SetServer(serverID uint32, version, flavor string)
	OnGTID(ts uint32, start, end, size int64, sid string, gno int64, original, immediate uint64)
	OnMariaDBGTID(ts uint32, start, end, size int64, domain, server uint32, sequence uint64, inside bool)
	OnAnonymousGTID(ts uint32, start, end, size int64, original, immediate uint64)
	OnBegin(ts uint32, start, end, size int64, threadID uint32)
	OnCommit(ts uint32, start, end, size int64, threadID uint32)
	OnXID(ts uint32, start, end, size int64, xid uint64)
	OnRowsQuery(ts uint32, start, end, size int64, sql []byte)
	OnTableMap(ts uint32, start, end, size int64, id uint16)
	ObserveGTIDFlavor(flavor string)
	KeepRowKeys() bool
	OnSkippedRows()
	OnRows(ts uint32, start, end, size int64, id uint16, op uint8, count int, status, prefix string, signed bool, ints []uint64, strs []string, fromSchema bool)
}

// FusedChunkSelection holds inclusive Unix-second bounds, the half-open
// [StartPosition, StopPosition) window and allowed row operations. A zero
// position is unset; exact boundaries are never below 4.
// Group enables transaction-group selection in the sink.
type FusedChunkSelection struct {
	Start, End                  int64
	StartPosition, StopPosition int64
	OpMask                      uint8
	Group                       bool
}

const (
	fusedClosed = iota
	fusedGTID
	fusedOpen
	fusedBegin
)

type fusedTable struct {
	body       []byte
	plan       *tableScanPlan
	event      *replication.TableMapEvent
	status     string
	generation uint64
	dense      uint16
	allowed    bool
}

type fusedChunk struct {
	mf                  *MappedFile
	sink                FusedChunkSink
	schema              FlashSchemaResolver
	parser              *replication.BinlogParser
	checksum            int64
	frameTimeEnd        int64
	flavor              string
	server              uint32
	serverSet           bool
	selection           FusedChunkSelection
	inside              bool
	groupInside         bool
	skippedTxns         uint64
	state               uint8
	generation          uint64
	lastID              uint64
	last                *fusedTable
	tables              map[uint64]*fusedTable
	schemaKeys          map[string]definitionKey
	lastSID             [16]byte
	sidText             string
	sids                map[[16]byte]string
	row                 rowScanResult
	payload             *fusedPayload
	startEdge, stopEdge bool
}

// ScanMappedChunkFused walks mapped binlog frames and verifies their CRCs.
// The sink belongs to this attempt and must be discarded if ok is false.
// The exact reader then replays the chunk and reports its usual errors.
func ScanMappedChunkFused(mf *MappedFile, chunk FileChunk, schema FlashSchemaResolver, sink FusedChunkSink) (rawEvents int, obs FormatObserver, ok bool, err error) {
	if chunk.Start < binlogMagicSize || chunk.End > int64(len(mf.data)) || chunk.End < chunk.Start {
		return 0, obs, false, nil
	}
	f := fusedChunk{
		mf: mf, sink: sink, schema: schema, flavor: serverFlavor(mf.fde.ServerVersion), selection: sink.Selection(),
		tables: make(map[uint64]*fusedTable), generation: 1, row: rowScanResult{internKeys: true},
	}
	if mf.fde.ChecksumAlgorithm == replication.BINLOG_CHECKSUM_ALG_CRC32 {
		f.checksum = replication.BinlogChecksumLength
	}
	if !chunk.IsFirst && !f.prime(chunk) {
		return 0, obs, false, nil
	}
	rawEvents, ok = f.scan(chunk, &obs)
	if !ok {
		return 0, FormatObserver{}, false, nil
	}
	if f.selection.Group {
		metadata := obs.UnmappedEvents
		if chunk.IsFirst && rawEvents != 0 {
			metadata++ // The format description is mapped but does not normalize.
		}
		if rawEvents > metadata {
			sink.ObserveGTIDFlavor(f.flavor)
		}
	}
	return rawEvents, obs, true, nil
}

func (f *fusedChunk) prime(chunk FileChunk) bool {
	for _, pos := range chunk.TableMapOffsets {
		if pos < binlogMagicSize || pos >= chunk.Start {
			return false
		}
		frame, body := f.frame(pos, chunk.Start)
		if frame == nil || replication.EventType(frame[4]) != replication.TABLE_MAP_EVENT || f.tableMap(frame, body) == nil {
			return false
		}
	}
	return true
}

func (f *fusedChunk) frame(pos, end int64) (frame, body []byte) {
	if end-pos < replication.EventHeaderSize {
		return nil, nil
	}
	header := f.mf.data[pos : pos+replication.EventHeaderSize]
	size := int64(binary.LittleEndian.Uint32(header[9:13]))
	if size < replication.EventHeaderSize+f.checksum || size > end-pos {
		return nil, nil
	}
	frame = f.mf.data[pos : pos+size : pos+size]
	if f.checksum != 0 && !crc32Matches(frame, replication.EventType(header[4])) {
		return nil, nil
	}
	return frame, frame[replication.EventHeaderSize : size-f.checksum]
}

func (f *fusedChunk) scan(chunk FileChunk, obs *FormatObserver) (int, bool) {
	cursor := chunk.Start
	f.frameTimeEnd = f.selection.End
	positionWindow := f.selection.StartPosition != 0 || f.selection.StopPosition != 0
	rawEvents := 0
	for pos := chunk.Start; pos < chunk.End; {
		frame, body := f.frame(pos, chunk.End)
		if frame == nil {
			return 0, false
		}
		size := int64(len(frame))
		end := int64(binary.LittleEndian.Uint32(frame[13:17]))
		if end == 0 {
			end = cursor + size
		}
		start := max(0, end-size)
		if positionWindow {
			// Let the exact reader handle overlapping or invalid log positions.
			if start < cursor {
				return 0, false
			}
			f.observeWindowEdges(start, end)
			// A negative end excludes every event timestamp, including a
			// payload's inner events, without another check in event.
			f.frameTimeEnd = f.selection.End
			if start < f.selection.StartPosition || (f.selection.StopPosition != 0 && start >= f.selection.StopPosition) {
				f.frameTimeEnd = -1
			}
		}
		kind := replication.EventType(frame[4])
		if kind == replication.TRANSACTION_PAYLOAD_EVENT {
			innerEvents, ok := f.scanPayload(body, start, end, obs)
			if !ok {
				return 0, false
			}
			rawEvents += innerEvents
		} else {
			if !f.event(kind, frame, body, pos, start, end, end-start, obs) {
				return 0, false
			}
			rawEvents++
		}
		pos, cursor = pos+size, end
	}
	if f.skippedTxns != 0 {
		f.sink.SkipTransactions(f.skippedTxns)
	}
	if rawEvents != 0 {
		obs.ServerVersion = f.mf.fde.ServerVersion
	}
	if positionWindow {
		f.sink.OnPositionWindow(f.startEdge, f.stopEdge)
	}
	return rawEvents, f.state == fusedClosed && (!chunk.IsLast || chunk.End == int64(len(f.mf.data)))
}

// event applies one frame at its file span. Payload inner events pass the
// wrapper span and carry its byte count only on the first event.
func (f *fusedChunk) event(kind replication.EventType, frame, body []byte, pos, start, end, size int64, obs *FormatObserver) bool {
	switch kind {
	case replication.FORMAT_DESCRIPTION_EVENT:
		return pos == binlogMagicSize
	case replication.PREVIOUS_GTIDS_EVENT:
		obs.UnmappedEvents++
		return checkPreviousGTIDs(body) == nil
	case replication.STOP_EVENT, replication.HEARTBEAT_EVENT:
		obs.UnmappedEvents++
		return true
	case replication.ROTATE_EVENT:
		obs.UnmappedEvents++
		clear(f.tables)
		f.last = nil
		return f.state == fusedClosed && len(body) >= 8
	}

	ts := binary.LittleEndian.Uint32(frame[:4])
	f.inside = int64(ts) >= f.selection.Start && int64(ts) <= f.frameTimeEnd
	if f.inside {
		if f.skippedTxns != 0 {
			f.sink.SkipTransactions(f.skippedTxns)
			f.skippedTxns = 0
		}
		if id := binary.LittleEndian.Uint32(frame[5:9]); !f.serverSet || id != f.server {
			f.server, f.serverSet = id, true
			f.sink.SetServer(id, f.mf.fde.ServerVersion, f.flavor)
		}
	}
	switch kind {
	case replication.GTID_EVENT, replication.ANONYMOUS_GTID_EVENT:
		return f.gtid(kind, body, ts, start, end, size)
	case replication.QUERY_EVENT:
		return f.query(body, ts, start, end, size)
	case replication.XID_EVENT:
		if len(body) < 8 || !f.closeGroup() {
			return false
		}
		if f.inside {
			f.sink.OnXID(ts, start, end, size, binary.LittleEndian.Uint64(body[:8]))
		}
	case replication.ROWS_QUERY_EVENT:
		if len(body) == 0 || hasLoadDataPrefixBytes(body[1:]) || !f.observeGroup(fusedOpen) {
			return false
		}
		if f.inside {
			f.sink.OnRowsQuery(ts, start, end, size, body[1:])
		}
	case replication.TABLE_MAP_EVENT:
		table := f.tableMap(frame, body)
		if table == nil || (f.state != fusedClosed && f.inside != f.groupInside) {
			return false
		}
		if f.inside {
			f.sink.OnTableMap(ts, start, end, size, table.dense)
		}
	case replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2,
		replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2,
		replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		if !f.rows(kind, body, ts, start, end, size) {
			return false
		}
		obs.RowImageEvents++
	default:
		return f.selection.Group && f.mariaEvent(kind, frame, body, ts, start, end, size, obs)
	}
	return true
}

// observeWindowEdges records the window edges the exact reader's boundary
// validator checks: any frame edge equal to the requested one.
func (f *fusedChunk) observeWindowEdges(start, end int64) {
	s := f.selection
	f.startEdge = f.startEdge || (s.StartPosition != 0 && (start == s.StartPosition || end == s.StartPosition))
	f.stopEdge = f.stopEdge || (s.StopPosition != 0 && (start == s.StopPosition || end == s.StopPosition))
}

// Mixed groups need the exact transaction builder's partial-window coverage.
func (f *fusedChunk) observeGroup(next uint8) bool {
	if f.state == fusedClosed {
		if f.selection.Group && !f.inside && next == fusedOpen {
			return false
		}
		f.groupInside = f.inside
		if !f.inside {
			f.skippedTxns++
		}
		f.state = next
	}
	return f.inside == f.groupInside
}

func (f *fusedChunk) closeGroup() bool {
	if f.state != fusedClosed && f.inside != f.groupInside {
		return false
	}
	f.state = fusedClosed
	return true
}

func (f *fusedChunk) gtid(kind replication.EventType, body []byte, ts uint32, start, end, size int64) bool {
	const at = 1 + replication.SidLength
	if len(body) < at+8 || f.state != fusedClosed {
		return false
	}
	original, immediate, ok := readGTIDTimestamps(body[at+8:])
	if !ok || !f.observeGroup(fusedGTID) {
		return false
	}
	if kind == replication.ANONYMOUS_GTID_EVENT {
		if f.inside {
			f.sink.OnAnonymousGTID(ts, start, end, size, original, immediate)
		}
		return true
	}
	gno := int64(binary.LittleEndian.Uint64(body[at : at+8]))
	if gno <= 0 || gno == math.MaxInt64 || (f.selection.Group && f.flavor != "mysql") {
		return false
	}
	if !f.inside {
		return true
	}
	sid := [16]byte(body[1:at])
	if f.sidText == "" || f.lastSID != sid {
		name, ok := f.sids[sid]
		if !ok {
			if f.sids == nil {
				f.sids = make(map[[16]byte]string)
			}
			name = formatSID(sid)
			f.sids[sid] = name
		}
		f.lastSID, f.sidText = sid, name
	}
	f.sink.OnGTID(ts, start, end, size, f.sidText, gno, original, immediate)
	return true
}

func (f *fusedChunk) query(body []byte, ts uint32, start, end, size int64) bool {
	statusEnd, schemaEnd, ok := queryOffsets(body)
	if !ok {
		return false
	}
	user, host, _ := queryEventActor(body[13:statusEnd])
	if user != "" || host != "" {
		return false
	}
	thread := binary.LittleEndian.Uint32(body[:4])
	switch string(body[schemaEnd+1:]) {
	case "BEGIN":
		if f.state == fusedOpen || !f.observeGroup(fusedBegin) {
			return false
		}
		f.state = fusedOpen
		if f.inside {
			f.sink.OnBegin(ts, start, end, size, thread)
		}
	case "COMMIT":
		if !f.closeGroup() {
			return false
		}
		if f.inside {
			f.sink.OnCommit(ts, start, end, size, thread)
		}
	default:
		return false
	}
	return true
}

func (f *fusedChunk) lookup(id uint64) *fusedTable {
	if f.last == nil || id != f.lastID {
		f.last, f.lastID = f.tables[id], id
	}
	return f.last
}

func (f *fusedChunk) tableMap(frame, body []byte) *fusedTable {
	head := f.mf.fde.EventTypeHeaderLengths
	if len(head) < int(replication.TABLE_MAP_EVENT) {
		return nil
	}
	width := eventTableIDSize(head, replication.TABLE_MAP_EVENT)
	if len(body) < width {
		return nil
	}
	id := mysql.FixedLengthInt(body[:width])
	table := f.lookup(id)
	if table == nil || !bytes.Equal(table.body, body) {
		if f.payload != nil && f.parser == f.payload.parser {
			p := f.payload
			if (table == nil && len(f.tables) >= maxPayloadTableMaps) || len(frame) > payloadStageLimit-p.tableBytes {
				return nil
			}
			p.tableBytes += len(frame)
			// The payload stream reuses the buffer behind this frame.
			frame = bytes.Clone(frame)
			body = frame[replication.EventHeaderSize:]
		}
		table = f.decodeTable(frame, body)
		if table == nil || !table.plan.supported {
			return nil
		}
		table.dense, table.allowed = f.sink.RegisterTable(string(table.event.Schema), string(table.event.Table))
		if table.dense == math.MaxUint16 {
			return nil
		}
		f.tables[id], f.last = table, table
	}
	table.generation = f.generation
	return table
}

func (f *fusedChunk) decodeTable(frame, body []byte) (table *fusedTable) {
	// go-mysql can panic on a malformed optional metadata field. Only this
	// wire decoder is guarded, so a sink panic still surfaces as a bug.
	defer func() {
		if recover() != nil {
			table = nil
		}
	}()
	if f.parser == nil {
		f.parser = replication.NewBinlogParser()
		format, _ := f.frame(binlogMagicSize, int64(len(f.mf.data)))
		if _, err := f.parser.Parse(format); err != nil {
			return nil
		}
	}
	ev, err := f.parser.Parse(frame)
	if err != nil {
		return nil
	}
	m := ev.Event.(*replication.TableMapEvent)
	name := cachedFromTable(m)
	return &fusedTable{body: body, event: m, status: name.keyStatus, plan: newTableScanPlan(m, name.pk)}
}

func (f *fusedChunk) rows(kind replication.EventType, body []byte, ts uint32, start, end, size int64) bool {
	postHeader := f.mf.fde.EventTypeHeaderLengths
	if int(kind) > len(postHeader) {
		return false
	}
	width := eventTableIDSize(postHeader, kind)
	update := kind == replication.UPDATE_ROWS_EVENTv1 || kind == replication.UPDATE_ROWS_EVENTv2
	write := kind == replication.WRITE_ROWS_EVENTv1 || kind == replication.WRITE_ROWS_EVENTv2
	v2 := kind >= replication.WRITE_ROWS_EVENTv2 && kind <= replication.DELETE_ROWS_EVENTv2
	header, ok := parseRowScanHeader(body, width, v2, update)
	const knownFlags = replication.STMT_END_F | replication.NO_FOREIGN_KEY_CHECKS_F | replication.RELAXED_UNIQUE_CHECKS_F | replication.COMPLETE_ROWS_F | replication.USE_SQL_FOREIGN_KEY_F
	if !ok || header.flags&^knownFlags != 0 {
		return false
	}
	table := f.lookup(header.id)
	if table == nil || table.generation != f.generation || header.count != table.event.ColumnCount {
		return false
	}
	op := uint8(0)
	if update {
		op = 1
	} else if !write {
		op = 2
	}
	selected := f.inside && table.allowed && f.selection.OpMask&(1<<op) != 0
	key := scanKey{index: -1}
	if selected && !write && (!f.selection.Group || f.sink.KeepRowKeys()) {
		key = f.rowsKey(table)
		if key.fallback {
			return false
		}
	}
	// The keyless scan still checks malformed images, including binary JSON.
	r := &f.row
	r.RowCount, r.FastPKs.Prefix = 0, ""
	r.FastPKs.Values, r.RowKeys = r.FastPKs.Values[:0], r.RowKeys[:0]
	if !scanRowImagesInto(header, table.plan, key, update, r) {
		return false
	}
	if header.flags&replication.RowsEventStmtEndFlag != 0 {
		f.generation++
	}
	if f.inside && !selected {
		f.sink.OnSkippedRows()
		return true
	}
	if !f.observeGroup(fusedOpen) {
		return false
	}
	if selected {
		f.sink.OnRows(ts, start, end, size, table.dense, op, r.RowCount, table.status, r.FastPKs.Prefix, r.FastPKs.Signed, r.FastPKs.Values, r.RowKeys, key.fromSchema)
	}
	return true
}

func (f *fusedChunk) rowsKey(table *fusedTable) scanKey {
	plan := table.plan
	if !plan.keyReady {
		m := table.event
		row := replication.RowsEvent{Table: m, TableID: m.TableID, ColumnCount: m.ColumnCount}
		if f.schema != nil && f.schemaKeys == nil {
			f.schemaKeys = make(map[string]definitionKey)
		}
		meta, fromSchema := definitionKeyFor(f.schema, f.schemaKeys, &row, nil)
		plan.key, plan.keyReady = compileScanKey(m, plan.columns, meta, fromSchema), true
	}
	return plan.key
}
