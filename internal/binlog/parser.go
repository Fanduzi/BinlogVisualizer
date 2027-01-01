// Package binlog extracts raw events and parse progress from local MySQL binlog files.
package binlog

import (
	"encoding/binary"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

// parser implements Parser using go-mysql-org/go-mysql/replication.
type parser struct {
	captureRows   bool
	captureFlash  bool
	captureRedo   bool
	flashSchema   FlashSchemaResolver
	nativeAnalyze bool
	reuseEvents   bool
	rowFilter     RowFilter
}

// RowFilterParser is implemented by parsers that can omit cells of unselected tables.
type RowFilterParser interface {
	SetRowFilter(RowFilter)
}

// SetRowFilter configures which tables need full row capture.
func (p *parser) SetRowFilter(filter RowFilter) {
	p.rowFilter = filter
}

type cachedTableName struct {
	schema    string
	table     string
	keyStatus string
	pk        pkMeta
	unsigned  map[int]bool
	event     *replication.TableMapEvent
}

func cachedFromTable(table *replication.TableMapEvent) cachedTableName {
	unsigned := unsignedMap(table)
	return cachedTableName{
		schema:    string(table.Schema),
		table:     string(table.Table),
		keyStatus: tableKeyStatus(table),
		pk:        pkMetaWithSignedness(table, unsigned),
		unsigned:  unsigned,
		event:     table,
	}
}

// CorruptEventError reports an event whose bytes cannot be trusted: its
// CRC32 checksum does not match, or the decoder panicked on it. Offset is the
// file offset where the event starts.
type CorruptEventError struct {
	Path   string
	Offset int64
	Cause  string
}

func (e *CorruptEventError) Error() string {
	return fmt.Sprintf("%s: corrupt event at offset %d: %s", e.Path, e.Offset, e.Cause)
}

// NewParser creates a new binlog parser.
func NewParser() Parser {
	return &parser{nativeAnalyze: true}
}

// SetEventReuse keeps one event struct on the reader. The consumer must handle
// each event before the next one arrives.
func (p *parser) SetEventReuse(on bool) {
	if p == nil {
		return
	}
	p.reuseEvents = on
}

// SetCaptureRowImages keeps bounded cell values on ROW events.
// Off by default so analyze does not retain row images.
func (p *parser) SetCaptureRowImages(on bool) {
	if p == nil {
		return
	}
	p.captureRows = on
}

// SetFlashSchemaResolver supplies a table definition for undo capture when the
// binlog carries no column names (ADR 0030).
func (p *parser) SetFlashSchemaResolver(r FlashSchemaResolver) {
	if p == nil {
		return
	}
	p.flashSchema = r
}

// SetCaptureFlashback keeps exact cell literals on ROW events for undo SQL.
// Off by default so analyze does not retain them.
func (p *parser) SetCaptureFlashback(on bool) {
	if p == nil {
		return
	}
	p.captureFlash = on
}

// SetCaptureRedo keeps raw cell images on ROW events for forward SQL.
// Off by default so analyze does not retain them.
func (p *parser) SetCaptureRedo(on bool) {
	if p == nil {
		return
	}
	p.captureRedo = on
}

// ParseFiles reads binlog files and calls handler for each event.
func (p *parser) ParseFiles(paths []string, handler func(RawEvent) error) error {
	return p.ParseFilesWithProgress(paths, nil, handler)
}

// ParseFilesFromOffset reads binlog files starting from the given byte offset.
// Note: TableMapEvents before the offset are lost, so RowsEvents may have empty schema/table fields.
// For timestamp-only probes this is harmless; for full event parsing, start from offset 0.
func (p *parser) ParseFilesFromOffset(paths []string, offset int64, handler func(RawEvent) error) error {
	return p.parseFiles(paths, offset, nil, handler)
}

// ParseFilesWithProgress reads binlog files and optionally reports file-relative offsets.
func (p *parser) ParseFilesWithProgress(paths []string, onProgress func(ParseProgress), handler func(RawEvent) error) error {
	return p.parseFiles(paths, 0, onProgress, handler)
}

func (p *parser) parseFiles(paths []string, startOffset int64, onProgress func(ParseProgress), handler func(RawEvent) error) error {
	bp, fault := p.newEventParser()
	if startOffset < 0 {
		startOffset = 0
	}
	// Each parallel parse worker owns its cache of definition keys.
	var schemaKeys map[string]definitionKey
	if p.flashSchema != nil {
		schemaKeys = make(map[string]definitionKey)
	}

	var sids map[[16]byte]string
	var filter *rowCaptureFilter
	if p.captureRows || p.captureFlash || p.captureRedo {
		if p.rowFilter.Active() {
			filter = &rowCaptureFilter{RowFilter: p.rowFilter, flashback: p.captureFlash, schemaResolver: p.flashSchema != nil}
		}
	} else if p.nativeAnalyze {
		sids = make(map[[16]byte]string)
	}
	for index, path := range paths {
		err := p.decodeFile(path, startOffset, startOffset != 0, "", progressForFile(path, index, onProgress), schemaKeys, sids, false, func(raw *RawEvent) error {
			return handler(*raw)
		}, func(consumed *int64, inHandler *bool, onEvent replication.OnEventFunc, fast *fastAnalyze) error {
			if filter != nil {
				r := &eventReader{bp: bp, path: path, consumed: consumed, fault: fault, rowFilter: filter}
				return guardFileDecode(path, consumed, inHandler, func() error { return r.readFile(startOffset, onEvent) })
			}
			return parseFileGuarded(bp, path, startOffset, consumed, inHandler, fault, onEvent, fast)
		}, filter)
		if err != nil {
			return err
		}
	}
	return nil
}

// MappedAnalysisSchema identifies the native analyze parser and its resolver.
func MappedAnalysisSchema(input Parser) (FlashSchemaResolver, bool) {
	p, ok := input.(*parser)
	if !ok || !p.nativeAnalyze || p.captureRows || p.captureFlash || p.captureRedo {
		return nil, false
	}
	return p.flashSchema, true
}

// newEventParser builds the go-mysql parser one file read uses: UTC timestamp
// strings, and a bounded rows decoder that reports corruption through fault.
func (p *parser) newEventParser() (*replication.BinlogParser, *rowsFault) {
	bp := replication.NewBinlogParser()
	// TIMESTAMP is a UTC instant. With parseTime off, go-mysql prints it via time.Unix,
	// whose location is time.Local, so the string followed the process zone. DATETIME
	// is a zone-less wall clock and does not use this location.
	bp.SetTimestampStringLocation(time.UTC)
	decodeRows := func(re *replication.RowsEvent, data []byte) error { return re.Decode(data) }
	if p.captureFlash || p.captureRedo {
		// This decoder still decodes, and keeps the JSON bytes go-mysql would
		// otherwise turn into text. Analyze uses plain Decode.
		decodeRows = decodeRowsKeepJSON
	}
	// Event bytes are checked before go-mysql decodes them (readEvents);
	// the rows decoder also refuses a width that would allocate past the
	// table map or loop without consuming bytes.
	fault := &rowsFault{}
	bp.SetRowsEventDecodeFunc(boundedRowsDecode(decodeRows, fault))
	return bp, fault
}

func progressForFile(path string, index int, progress func(ParseProgress)) func(int64) {
	if progress == nil {
		return nil
	}
	var size, last int64
	if info, err := os.Stat(path); err == nil {
		size = info.Size()
	}
	return func(offset int64) {
		if offset < 0 {
			if size > 0 {
				progress(ParseProgress{Path: path, Index: index, Offset: size})
			}
			return
		}
		last = maxInt64(last, clampProgressOffset(offset, size))
		progress(ParseProgress{Path: path, Index: index, Offset: last})
	}
}

// decodeFile shares event conversion between the serial reader and mapped chunks.
func (p *parser) decodeFile(path string, start int64, seek bool, serverVersion string, progress func(int64), schemaKeys map[string]definitionKey, sids map[[16]byte]string, mapped bool, handler func(*RawEvent) error, read func(*int64, *bool, replication.OnEventFunc, *fastAnalyze) error, filters ...*rowCaptureFilter) error {
	tableNames := make(map[uint64]cachedTableName)
	flavor := serverFlavor(serverVersion)
	cursor := max(start, binlogMagicSize)
	// LogPos can run ahead of the file after a fixture is edited.
	consumed := cursor
	// inHandler is true while a downstream consumer runs. A panic there is
	// a bug in BinlogViz and keeps panicking; any other panic comes from
	// decoding the event bytes and means the event is corrupt.
	inHandler := false
	// emittedAny is true once a payload has handed on its first inner event.
	emittedAny := false
	consume := func(raw *RawEvent) error {
		inHandler = true
		err := handler(raw)
		inHandler = false
		return err
	}
	stamp := func(header replication.EventHeader, raw *RawEvent) {
		if seek && start > binlogMagicSize {
			cursor = consumed
		}
		consumed += int64(header.EventSize)
		raw.BinlogPath, raw.ServerVersion, raw.ServerFlavor = path, serverVersion, flavor
		raw.Timestamp, raw.ServerID = time.Unix(int64(header.Timestamp), 0), header.ServerID
		raw.flashSchema, raw.schemaKeys = p.flashSchema, schemaKeys
		raw.PositionStart, raw.PositionEnd, raw.BinlogBytes, cursor = deriveEventPositionRange(&header, cursor)
		raw.Position = uint32(raw.PositionEnd)
		if progress != nil {
			progress(raw.PositionEnd)
		}
	}
	consumeScanned := func(header replication.EventHeader, raw *RawEvent) error {
		stamp(header, raw)
		return consume(raw)
	}
	if len(filters) != 0 && filters[0] != nil {
		filters[0].emit = consumeScanned
	}
	var fast *fastAnalyze
	if sids != nil {
		fast = &fastAnalyze{schema: p.flashSchema, schemaKeys: schemaKeys, tableNames: tableNames, sids: sids, reuse: p.reuseEvents, mapped: mapped}
		if fast.reuse {
			fast.emitPtr = consumeScanned
		} else {
			fast.emit = func(header replication.EventHeader, raw RawEvent) error {
				return consumeScanned(header, &raw)
			}
		}
	}
	if err := read(&consumed, &inHandler, func(ev *replication.BinlogEvent) error {
		raw := RawEvent{EventType: canonicalEventType(ev.Header.EventType)}
		stamp(*ev.Header, &raw)

		if payload, ok := ev.Event.(*streamedPayload); ok {
			emitted, err := streamTransactionPayload(payload, path, serverVersion, tableNames, p.flashSchema, schemaKeys, p.captureRows, p.captureFlash, p.captureRedo, func(inner RawEvent) error {
				inner.PositionStart, inner.PositionEnd, inner.Position = raw.PositionStart, raw.PositionEnd, uint32(raw.PositionEnd)
				inner.BinlogBytes = 0
				if !emittedAny {
					inner.BinlogBytes = raw.BinlogBytes
				}
				emittedAny = true
				if inner.ServerVersion != "" {
					serverVersion, flavor = inner.ServerVersion, inner.ServerFlavor
				}
				return consume(&inner)
			})
			emittedAny = false
			if err != nil {
				if cause, ok := err.(corruptCause); ok {
					return &CorruptEventError{Path: path, Offset: raw.PositionStart, Cause: string(cause)}
				}
				return err
			}
			if emitted > 0 {
				return nil
			}
		}
		if inners, ok := expandTransactionPayload(ev, path, serverVersion, tableNames, p.flashSchema, schemaKeys, p.captureRows, p.captureFlash, p.captureRedo); ok {
			assignPayloadWrapperFileSpan(inners, raw.PositionStart, raw.PositionEnd, raw.BinlogBytes)
			for i := range inners {
				if inners[i].ServerVersion != "" {
					serverVersion, flavor = inners[i].ServerVersion, inners[i].ServerFlavor
				}
				if err := consume(&inners[i]); err != nil {
					return err
				}
			}
			return nil
		}

		applyBinlogEventMetadata(&raw, ev.Header.EventType, ev.Event, tableNames, p.captureRows, p.captureFlash, p.captureRedo)
		if raw.ServerVersion != "" {
			serverVersion, flavor = raw.ServerVersion, raw.ServerFlavor
		}

		return consume(&raw)
	}, fast); err != nil {
		return err
	}
	if start == 0 {
		if err := unreadBinlogTail(path, consumed); err != nil {
			return err
		}
	}
	if progress != nil {
		progress(-1)
	}
	return nil
}

// parseFileGuarded runs readEvents and turns a decoder panic into a
// CorruptEventError at the offset of the event being read. consumed is the
// running byte count; during a decode it is where that event starts.
func parseFileGuarded(bp *replication.BinlogParser, path string, offset int64, consumed *int64, inHandler *bool, fault *rowsFault, onEvent replication.OnEventFunc, fast ...*fastAnalyze) error {
	return guardFileDecode(path, consumed, inHandler, func() error {
		return readEvents(bp, path, offset, consumed, fault, onEvent, fast...)
	})
}

func guardFileDecode(path string, consumed *int64, inHandler *bool, read func() error) (err error) {
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		if *inHandler {
			panic(r)
		}
		// The panic text is Go runtime detail, not a fact about the file.
		err = &CorruptEventError{Path: path, Offset: *consumed, Cause: "event decoder failed on malformed event bytes"}
	}()
	return read()
}

// unreadBinlogTail reports a short read the upstream parser treats as a clean EOF.
// go-mysql returns success when the next event header is only partly present.
func unreadBinlogTail(path string, consumed int64) error {
	info, err := os.Stat(path)
	if err != nil || consumed < 0 || info.Size() <= consumed {
		return nil
	}
	if compressed, _ := IsCompressedFile(path); compressed {
		return nil
	}
	return fmt.Errorf("%s: %d unread bytes after position %d", path, info.Size()-consumed, consumed)
}

func rawEventFromHeader(header *replication.EventHeader, path, serverVersion string) RawEvent {
	raw := RawEvent{
		BinlogPath:    path,
		ServerVersion: serverVersion,
		ServerFlavor:  serverFlavor(serverVersion),
	}
	if header == nil {
		return raw
	}
	raw.Timestamp = time.Unix(int64(header.Timestamp), 0)
	raw.EventType = canonicalEventType(header.EventType)
	raw.ServerID = header.ServerID
	return raw
}

func applyBinlogEventMetadata(raw *RawEvent, et replication.EventType, event any, tableNames map[uint64]cachedTableName, captureRows ...bool) {
	capture := len(captureRows) > 0 && captureRows[0]
	flash := len(captureRows) > 1 && captureRows[1]
	redo := len(captureRows) > 2 && captureRows[2]
	switch e := event.(type) {
	case *replication.QueryEvent:
		raw.Query = stripLeadingSQLComments(string(e.Query))
		raw.Schema = string(e.Schema)
		raw.ThreadID = e.SlaveProxyID
		raw.ActorUser, raw.ActorHost, raw.SQLMode = queryEventActor(e.StatusVars)
	case *replication.GTIDEvent:
		setCommitTimestamps(raw, e.OriginalCommitTimestamp, e.ImmediateCommitTimestamp)
		if et == replication.ANONYMOUS_GTID_EVENT {
			raw.GTID = ""
			return
		}
		if set, err := e.GTIDNext(); err == nil {
			raw.GTID = set.String()
		}
	case *replication.GtidTaggedLogEvent:
		setCommitTimestamps(raw, e.OriginalCommitTimestamp, e.ImmediateCommitTimestamp)
		if set, err := e.GTIDNext(); err == nil {
			raw.GTID = set.String()
		}
	case *replication.MariadbGTIDEvent:
		raw.GTID = e.GTID.String()
	case *replication.GenericEvent:
		if et == replication.XA_PREPARE_LOG_EVENT {
			raw.XAXID, raw.XAOnePhase = mariaDBXAPrepareXID(e.Data)
		}
	case *replication.XIDEvent:
		if e.XID != 0 {
			raw.XID = strconv.FormatUint(e.XID, 10)
		}
	case *replication.RowsQueryEvent:
		raw.QuerySQL = string(e.Query)
	case *replication.MariadbAnnotateRowsEvent:
		raw.QuerySQL = string(e.Query)
	case *replication.TableMapEvent:
		// A raw-body hit in the reader reuses the decoded event's identity.
		name := tableNames[e.TableID]
		if name.event != e {
			name = cachedFromTable(e)
			if tableNames != nil {
				tableNames[e.TableID] = name
			}
		}
		raw.Schema, raw.Table, raw.KeyStatus = name.schema, name.table, name.keyStatus
	case *replication.RowsEvent:
		name := applyRowsEventTableName(raw, e, tableNames)
		raw.KeyStatus = name.keyStatus
		if raw.KeyStatus == "" {
			raw.KeyStatus = rowsKeyStatus(e, tableNames)
		}
		raw.RowCount = logicalRowCount(et, len(e.Rows))
		if capture {
			raw.RowImages, raw.RowImagesOmitted = captureRowImages(e, raw.EventType, raw.Schema, raw.Table, raw.flashSchema, name.unsigned)
		}
		if flash {
			raw.FlashRows = captureFlashbackRows(e, raw.EventType, raw.Schema, raw.Table, raw.flashSchema)
		}
		if redo {
			raw.RedoRows = captureRedoRows(e, raw.EventType, raw.Schema, raw.Table)
		}
		if raw.EventType == kindUpdateRows || raw.EventType == kindDeleteRows {
			raw.RowKeys, raw.RowKeysFromSchema = rowKeys(raw.flashSchema, raw.schemaKeys, e, raw.EventType, tableNames)
		}
	case *replication.FormatDescriptionEvent:
		clear(tableNames)
		raw.ServerVersion = e.ServerVersion
		raw.ServerFlavor = serverFlavor(e.ServerVersion)
	}
}

// setCommitTimestamps keeps a GTID pair only when both microseconds are present.
// A zero on either side is an absent timestamp, not a delay of zero.
func setCommitTimestamps(raw *RawEvent, original, immediate uint64) {
	if raw == nil || original == 0 || immediate == 0 {
		return
	}
	raw.OriginalCommitTimestamp = original
	raw.ImmediateCommitTimestamp = immediate
}

func mariaDBXAPrepareXID(data []byte) (string, bool) {
	const headerSize = 13 // one-phase byte, format ID, gtrid length, bqual length
	if len(data) < headerSize {
		return "", false
	}
	onePhase := data[0] != 0
	formatID := int32(binary.LittleEndian.Uint32(data[1:5]))
	gtridLen := uint64(binary.LittleEndian.Uint32(data[5:9]))
	bqualLen := uint64(binary.LittleEndian.Uint32(data[9:13]))
	payloadLen := gtridLen + bqualLen
	if payloadLen > uint64(len(data)-headerSize) {
		return "", false
	}
	gtridEnd := headerSize + int(gtridLen)
	payloadEnd := headerSize + int(payloadLen)
	return fmt.Sprintf("X'%x',X'%x',%d", data[headerSize:gtridEnd], data[gtridEnd:payloadEnd], formatID), onePhase
}

func serverFlavor(version string) string {
	if version == "" {
		return ""
	}
	if strings.Contains(strings.ToLower(version), "mariadb") {
		return "mariadb"
	}
	return "mysql"
}

func queryEventActor(statusVars []byte) (string, string, uint64) {
	var sqlMode uint64
	for pos := 0; pos < len(statusVars); {
		code := statusVars[pos]
		pos++
		switch code {
		case 0:
			pos += 4
		case 1: // Q_SQL_MODE_CODE, 8 little-endian bytes. ANSI_QUOTES is bit 4.
			if pos+8 > len(statusVars) {
				return "", "", 0
			}
			sqlMode = binary.LittleEndian.Uint64(statusVars[pos : pos+8])
			pos += 8
		case 2:
			pos = skipLengthEncodedStatusString(statusVars, pos, true)
		case 3:
			pos += 4
		case 4:
			pos += 6
		case 5, 6:
			pos = skipLengthEncodedStatusString(statusVars, pos, false)
		case 7, 8:
			pos += 2
		case 9:
			pos += 8
		case 10:
			pos += 4
		case 11:
			user, next, ok := readLengthEncodedStatusString(statusVars, pos)
			if !ok {
				return "", "", sqlMode
			}
			host, _, ok := readLengthEncodedStatusString(statusVars, next)
			if !ok {
				return "", "", sqlMode
			}
			return user, host, sqlMode
		default:
			return "", "", sqlMode
		}
		if pos < 0 || pos > len(statusVars) {
			return "", "", sqlMode
		}
	}
	return "", "", sqlMode
}

func skipLengthEncodedStatusString(data []byte, pos int, trailingNUL bool) int {
	_, next, ok := readLengthEncodedStatusString(data, pos)
	if !ok {
		return len(data) + 1
	}
	if trailingNUL {
		next++
	}
	return next
}

func readLengthEncodedStatusString(data []byte, pos int) (string, int, bool) {
	if pos < 0 || pos >= len(data) {
		return "", pos, false
	}
	length := int(data[pos])
	pos++
	if length > len(data)-pos {
		return "", pos, false
	}
	return string(data[pos : pos+length]), pos + length, true
}

// logicalRowCount converts raw row-image counts into DBA-facing logical rows.
// UPDATE events store before/after images as consecutive rows.
func logicalRowCount(et replication.EventType, imageCount int) int {
	switch et {
	case replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2,
		replication.PARTIAL_UPDATE_ROWS_EVENT, replication.MARIADB_UPDATE_ROWS_COMPRESSED_EVENT_V1:
		return imageCount / 2
	default:
		return imageCount
	}
}

// expandTransactionPayload returns inner RawEvents when a transaction payload
// decoded successfully. The wrapper is not a canonical kind and is omitted.
// Inner file positions always use the wrapper's file-relative range; inner
// LogPos is the uncompressed stream and is not a binlog offset.
func expandTransactionPayload(ev *replication.BinlogEvent, path, serverVersion string, tableNames map[uint64]cachedTableName, schema FlashSchemaResolver, schemaKeys map[string]definitionKey, captureRows ...bool) ([]RawEvent, bool) {
	capture := len(captureRows) > 0 && captureRows[0]
	flash := len(captureRows) > 1 && captureRows[1]
	redo := len(captureRows) > 2 && captureRows[2]
	if ev == nil {
		return nil, false
	}
	payload, ok := ev.Event.(*replication.TransactionPayloadEvent)
	if !ok || len(payload.Events) == 0 {
		return nil, false
	}
	wrapperStart, wrapperEnd, wrapperBytes, _ := deriveEventPositionRange(ev.Header, 0)
	out := make([]RawEvent, 0, len(payload.Events))
	for _, inner := range payload.Events {
		if inner == nil || inner.Header == nil {
			continue
		}
		out = append(out, payloadInnerRaw(inner, path, serverVersion, tableNames, schema, schemaKeys, capture, flash, redo, true))
	}
	assignPayloadWrapperFileSpan(out, wrapperStart, wrapperEnd, wrapperBytes)
	return out, len(out) > 0
}

// streamTransactionPayload hands each inner event of a checked payload to
// emit as a RawEvent built as expandTransactionPayload builds it, one at a
// time, and returns how many it handed on. emit sets the file span. Every
// inner RawEvent carries serverVersion as of the payload's start, as the
// expanded slice did. A corruptCause comes back unwrapped.
func streamTransactionPayload(payload *streamedPayload, path, serverVersion string, tableNames map[uint64]cachedTableName, schema FlashSchemaResolver, schemaKeys map[string]definitionKey, capture, flash, redo bool, emit func(RawEvent) error) (int, error) {
	emitted := 0
	err := payload.each(func(inner *replication.BinlogEvent) error {
		if inner == nil || inner.Header == nil {
			return nil
		}
		emitted++
		return emit(payloadInnerRaw(inner, path, serverVersion, tableNames, schema, schemaKeys, capture, flash, redo, false))
	})
	return emitted, err
}

// payloadInnerRaw builds the RawEvent of one decoded payload inner event.
// rewriteLocalTimestamps is true only for pre-decoded payloads whose inner
// timestamps came from go-mysql's local-zone parser; walkPayload decodes in UTC.
func payloadInnerRaw(inner *replication.BinlogEvent, path, serverVersion string, tableNames map[uint64]cachedTableName, schema FlashSchemaResolver, schemaKeys map[string]definitionKey, capture, flash, redo, rewriteLocalTimestamps bool) RawEvent {
	raw := rawEventFromHeader(inner.Header, path, serverVersion)
	raw.flashSchema = schema
	raw.schemaKeys = schemaKeys
	if flash || redo {
		keepPayloadJSON(inner)
	}
	if rewriteLocalTimestamps {
		normalizePayloadTimestampCells(inner.Event, payloadTimestampLocation)
	}
	applyBinlogEventMetadata(&raw, inner.Header.EventType, inner.Event, tableNames, capture, flash, redo)
	return raw
}

// payloadTimestampLocation is the zone go-mysql used when it printed payload
// TIMESTAMP strings. It is the process zone. Tests replace the pointer.
var payloadTimestampLocation = time.Local

// normalizePayloadTimestampCells rewrites TIMESTAMP strings printed in loc into the
// UTC wall clock. DATETIME strings are left alone. A zero date does not parse and stays.
func normalizePayloadTimestampCells(event any, loc *time.Location) {
	rows, ok := event.(*replication.RowsEvent)
	if !ok || rows == nil || rows.Table == nil || loc == nil {
		return
	}
	for _, row := range rows.Rows {
		for i, value := range row {
			if i >= len(rows.Table.ColumnType) {
				break
			}
			switch rows.Table.ColumnType[i] {
			case mysql.MYSQL_TYPE_TIMESTAMP, mysql.MYSQL_TYPE_TIMESTAMP2:
				text, ok := value.(string)
				if !ok {
					continue
				}
				if utc, ok := timestampWallToUTC(text, loc); ok {
					row[i] = utc
				}
			}
		}
	}
}

func timestampWallToUTC(raw string, loc *time.Location) (string, bool) {
	layout := "2006-01-02 15:04:05"
	if dot := strings.IndexByte(raw, '.'); dot >= 0 {
		frac := len(raw) - dot - 1
		if frac < 1 || frac > 6 || dot != len(layout) {
			return "", false
		}
		layout += "." + strings.Repeat("0", frac)
	} else if len(raw) != len(layout) {
		return "", false
	}
	parsed, err := time.ParseInLocation(layout, raw, loc)
	if err != nil {
		return "", false
	}
	return parsed.UTC().Format(layout), true
}

// assignPayloadWrapperFileSpan stamps every expanded inner with the wrapper's
// file-relative [start, end) and charges BinlogBytes once.
func assignPayloadWrapperFileSpan(inners []RawEvent, start, end, size int64) {
	for i := range inners {
		inners[i].PositionStart = start
		inners[i].PositionEnd = end
		inners[i].BinlogBytes = 0
		inners[i].Position = uint32(end)
	}
	if len(inners) > 0 {
		inners[0].BinlogBytes = size
	}
}

func pkMetaForRows(event *replication.RowsEvent, tableNames map[uint64]cachedTableName) pkMeta {
	if event == nil {
		return pkMeta{}
	}
	if event.Table != nil {
		if name, ok := tableNames[event.Table.TableID]; ok && name.event == event.Table {
			return name.pk
		}
		return pkMetaFrom(event.Table)
	}
	return tableNames[event.TableID].pk
}

func applyRowsEventTableName(raw *RawEvent, event *replication.RowsEvent, tableNames map[uint64]cachedTableName) cachedTableName {
	tableID := event.TableID
	if tableID == 0 && event.Table != nil {
		tableID = event.Table.TableID
	}
	name, ok := tableNames[tableID]
	if event.Table != nil && name.event != event.Table {
		name = cachedFromTable(event.Table)
		if tableNames != nil {
			tableNames[tableID] = name
		}
	} else if !ok {
		return cachedTableName{}
	}

	raw.Schema, raw.Table = name.schema, name.table
	return name
}

// binlogMagicSize is the 4-byte BINLOG magic at the start of every file.
const binlogMagicSize = 4

// deriveEventPositionRange returns file-relative [start, end) and byte length.
// MariaDB 11.4+ leaves LogPos=0 on many events (BEGIN, TABLE_MAP, WriteRows);
// only XID typically has a real LogPos. When LogPos is 0 we reconstruct from
// the running cursor so large transactions are not recorded as a 31-byte XID.
func deriveEventPositionRange(header *replication.EventHeader, cursor int64) (start, end, size, next int64) {
	if header == nil {
		return 0, 0, 0, cursor
	}

	eventSize := int64(header.EventSize)
	if header.LogPos > 0 {
		end = int64(header.LogPos)
		start = end - eventSize
		if start < 0 {
			start = 0
		}
		if end < start {
			end = start
		}
		return start, end, end - start, end
	}

	// LogPos=0: reconstruct from the running file cursor (MariaDB 11.4+).
	if cursor <= 0 {
		cursor = binlogMagicSize
	}
	if eventSize <= 0 {
		return cursor, cursor, 0, cursor
	}
	start = cursor
	end = cursor + eventSize
	return start, end, eventSize, end
}

func clampProgressOffset(offset, fileSize int64) int64 {
	if offset < 0 {
		return 0
	}
	if fileSize > 0 && offset > fileSize {
		return fileSize
	}
	return offset
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
