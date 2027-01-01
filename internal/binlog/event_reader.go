// Package binlog reads binlog events as raw bytes and checks them before any decode.
package binlog

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

// binlogFlagsOffset is where the 2-byte flags field sits in the event header.
const binlogFlagsOffset = 17

// eventSizeOffset is where the 4-byte event size sits in the event header.
const eventSizeOffset = 9

// ErrNoFormatDescription reports a local binlog file that carries no initial
// Format Description Event after the 4-byte magic.
var ErrNoFormatDescription = errors.New("missing initial format description")

// corruptCause is a bounds failure found in event bytes whose CRC32 matched
// (or that carry none). The read loop turns it into a CorruptEventError.
type corruptCause string

func (c corruptCause) Error() string { return string(c) }

// missingTableMap is go-mysql's error for rows events before any table map;
// ParseReader skips those events, and so does readEvents.
const missingTableMap = "invalid table id, no corresponding table map event"

// readEvents replaces BinlogParser.ParseFile. It reads each event's bytes
// itself, bounded by the bytes left in the file, verifies the CRC32 footer
// declared by the Format Description (with LOG_EVENT_BINLOG_IN_USE_F masked),
// checks length fields that can drive allocation before decoding. consumed
// is where the event being read starts.
func readEvents(bp *replication.BinlogParser, path string, offset int64, consumed *int64, fault *rowsFault, onEvent replication.OnEventFunc, fast ...*fastAnalyze) error {
	r := &eventReader{bp: bp, path: path, consumed: consumed, fault: fault}
	if r.fault == nil {
		r.fault = &rowsFault{}
	}
	if len(fast) != 0 {
		r.fast = fast[0]
	}
	return r.readFile(offset, onEvent)
}

func (r *eventReader) readFile(offset int64, onEvent replication.OnEventFunc) error {
	f, err := os.Open(r.path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	head, cleanup, err := r.openFile(f, info)
	if err != nil {
		return err
	}
	defer cleanup()
	if isEncryptedBinlogMagic(head) {
		return &EncryptedBinlogError{Path: r.path}
	}
	if !bytes.Equal(head, replication.BinLogFileHeader) {
		return fmt.Errorf("%s is not a valid binlog file, head 4 bytes must fe'bin' ", r.path)
	}
	if offset > binlogMagicSize {
		// The Format Description is always read first, as go-mysql does.
		*r.consumed = binlogMagicSize
		n, err := r.next(binlogMagicSize, onEvent)
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		if r.compressed {
			skip := offset - (binlogMagicSize + n)
			if skip < 0 {
				return fmt.Errorf("%s: cannot seek backward to offset %d in compressed binlog", r.path, offset)
			}
			if skip > 0 {
				if _, err := io.CopyN(io.Discard, r.reader, skip); err != nil {
					if err == io.EOF {
						return nil
					}
					return err
				}
			}
		} else if r.reader != nil {
			if _, err := f.Seek(offset, io.SeekStart); err != nil {
				return err
			}
			r.reader.Reset(f)
		}
		*r.consumed = offset
	} else {
		n, err := r.readInitialFormatDescription(onEvent)
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		offset = binlogMagicSize + n
	}
	return r.readFrom(offset, onEvent)
}

func (r *eventReader) readInitialFormatDescription(onEvent replication.OnEventFunc) (int64, error) {
	var header []byte
	if r.mapped != nil {
		left := r.size - binlogMagicSize
		if left == 0 {
			return 0, fmt.Errorf("%s: %w", r.path, ErrNoFormatDescription)
		}
		if left < replication.EventHeaderSize {
			return 0, nil
		}
		header = r.mapped[binlogMagicSize : binlogMagicSize+replication.EventHeaderSize]
	} else {
		if r.size >= 0 {
			left := r.size - binlogMagicSize
			if left == 0 {
				return 0, fmt.Errorf("%s: %w", r.path, ErrNoFormatDescription)
			}
			if left < replication.EventHeaderSize {
				return 0, nil
			}
		}
		var err error
		header, err = r.reader.Peek(replication.EventHeaderSize)
		if err != nil {
			if r.size < 0 && err == io.EOF {
				return 0, fmt.Errorf("%s: %w", r.path, ErrNoFormatDescription)
			}
			return 0, err
		}
	}
	if replication.EventType(header[4]) != replication.FORMAT_DESCRIPTION_EVENT {
		return 0, fmt.Errorf("%s: %w", r.path, ErrNoFormatDescription)
	}
	n, err := r.next(binlogMagicSize, onEvent)
	if err != nil {
		return 0, err
	}
	if n == 0 || r.fde == nil {
		return 0, fmt.Errorf("%s: %w", r.path, ErrNoFormatDescription)
	}
	return n, nil
}

func (r *eventReader) readFrom(pos int64, onEvent replication.OnEventFunc) error {
	for {
		n, err := r.next(pos, onEvent)
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		pos += n
	}
}

// streamReaders keeps the buffered fallback's 4 MiB allocation between files.
var streamReaders = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, 4<<20) }}

type eventReader struct {
	bp          *replication.BinlogParser
	reader      *bufio.Reader
	mapped      []byte
	compressed  bool
	header      [replication.EventHeaderSize]byte
	size        int64
	path        string
	consumed    *int64
	fault       *rowsFault
	alg         replication.BinlogChecksum
	fde         []byte
	tableIDSize int
	tableMaps   map[uint64]cachedTableMap
	activeMaps  *map[uint64]*replication.TableMapEvent
	fast        *fastAnalyze
	rowFilter   *rowCaptureFilter
	frameBuf    []byte
	postHeader  []byte
}

type cachedTableMap struct {
	rawBody        []byte
	event          *replication.TableMapEvent
	name           cachedTableName
	plan           *tableScanPlan
	rowFilterMatch bool
}

// next reads, checks and dispatches the event at pos. It returns the event
// size, or 0 at a clean end (fewer than a header's bytes left, which the
// caller's unread-tail check reports).
func (r *eventReader) next(pos int64, onEvent replication.OnEventFunc) (int64, error) {
	left := r.size - pos
	if r.size >= 0 && left < replication.EventHeaderSize {
		return 0, nil
	}
	header := r.header[:]
	if r.mapped != nil {
		header = r.mapped[pos : pos+replication.EventHeaderSize]
	} else if _, err := io.ReadFull(r.reader, header); err != nil {
		if r.size < 0 && err == io.EOF {
			return 0, nil
		}
		if r.size >= 0 && err == io.ErrUnexpectedEOF {
			err = io.EOF
		}
		return 0, err
	}
	eventSize := int64(binary.LittleEndian.Uint32(header[eventSizeOffset:]))
	if eventSize < replication.EventHeaderSize {
		return 0, fmt.Errorf("invalid event header, event size is %d, too small", eventSize)
	}
	if r.size >= 0 && eventSize > left {
		// Never allocate more than the file still holds.
		return 0, fmt.Errorf("get event err %v, need %d but got %d", io.EOF, eventSize-replication.EventHeaderSize, left-replication.EventHeaderSize)
	}
	if r.mapped != nil {
		return r.dispatch(r.mapped[pos:pos+eventSize:pos+eventSize], onEvent)
	}
	raw, err := r.readBufferedFrame(eventSize)
	if err != nil {
		return 0, err
	}
	return r.dispatch(raw, onEvent)
}

func (r *eventReader) readBufferedFrame(eventSize int64) ([]byte, error) {
	if r.size < 0 {
		// Grow with the bytes received before trusting the stream's size field.
		need := eventSize - replication.EventHeaderSize
		raw := bytes.NewBuffer(bytes.Clone(r.header[:]))
		got, err := io.CopyN(raw, r.reader, need)
		if err != nil {
			if err == io.EOF {
				return nil, fmt.Errorf("get event err %w, need %d but got %d", err, need, got)
			}
			return nil, err
		}
		return slices.Clip(raw.Bytes()), nil
	}
	// Decoded events and captured row data can keep slices into this frame.
	// The native analyze path consumes each frame before the next read, so
	// it reuses one buffer and clones only the frames it keeps.
	var raw []byte
	if r.fast == nil {
		raw = make([]byte, eventSize)
	} else {
		if int64(cap(r.frameBuf)) < eventSize {
			r.frameBuf = make([]byte, eventSize)
		}
		raw = r.frameBuf[:eventSize:eventSize]
	}
	copy(raw, r.header[:])
	if _, err := io.ReadFull(r.reader, raw[replication.EventHeaderSize:]); err != nil {
		if err == io.ErrUnexpectedEOF {
			err = io.EOF
		}
		return nil, err
	}
	return raw, nil
}

// dispatch checks and decodes one whole event frame — the part of next that
// does not care where the bytes came from. remote.go feeds it network frames;
// next feeds it file bytes. It returns the frame's size.
func (r *eventReader) dispatch(raw []byte, onEvent replication.OnEventFunc) (int64, error) {
	eventSize := int64(len(raw))
	corrupt := func(cause string) error {
		return &CorruptEventError{Path: r.path, Offset: *r.consumed, Cause: cause}
	}
	eventType := replication.EventType(raw[4])
	var fde *replication.FormatDescriptionEvent
	if eventType == replication.FORMAT_DESCRIPTION_EVENT {
		if r.reader == nil || r.fast != nil {
			raw = slices.Clip(bytes.Clone(raw))
		}
		fde = &replication.FormatDescriptionEvent{}
		if err := fde.Decode(raw[replication.EventHeaderSize:]); err != nil {
			return 0, corrupt("format description: " + err.Error())
		}
		r.alg = fde.ChecksumAlgorithm
	}
	body := raw[replication.EventHeaderSize:]
	if r.alg == replication.BINLOG_CHECKSUM_ALG_CRC32 {
		if !crc32Matches(raw, eventType) {
			return 0, corrupt("CRC32 checksum mismatch")
		}
		body = body[:len(body)-replication.BinlogChecksumLength]
	}
	if err := checkEventBounds(eventType, body); err != nil {
		return 0, corrupt(err.Error())
	}
	switch eventType {
	case replication.FORMAT_DESCRIPTION_EVENT:
		r.fde = raw
		r.resetTableMaps(fde)
	case replication.ROTATE_EVENT:
		clear(r.tableMaps)
	case replication.TRANSACTION_PAYLOAD_EVENT:
		// Checked here as a bounded stream; go-mysql would decompress the
		// frame with no limit and keep every inner event. The consumer
		// walks the inner events through payload.each.
		if r.mapped != nil {
			// The replay closure can retain the compressed bytes.
			raw = slices.Clip(bytes.Clone(raw))
			body = raw[replication.EventHeaderSize : replication.EventHeaderSize+len(body)]
		}
		payload, err := decodePayload(body, r.fde, r.fast == nil)
		if err != nil {
			return 0, corrupt(err.Error())
		}
		if payload != nil {
			header := &replication.EventHeader{}
			if err := header.Decode(raw); err != nil {
				return 0, corrupt("event header: " + err.Error())
			}
			if err := onEvent(&replication.BinlogEvent{RawData: raw, Header: header, Event: payload}); err != nil {
				return 0, err
			}
			return eventSize, nil
		}
	}
	if r.fast != nil {
		if handled, err := r.dispatchFast(eventType, raw, body); handled {
			if cause, ok := err.(corruptCause); ok {
				return 0, corrupt(string(cause))
			}
			return eventSize, err
		}
	} else if r.rowFilter != nil {
		if handled, err := r.dispatchFilteredRows(eventType, raw, body); handled {
			return eventSize, err
		}
	}
	r.fault.err = nil
	var ev *replication.BinlogEvent
	var err error
	// go-mysql can retain frame bytes in decoded events and errors, including
	// cell strings and blobs that redo keeps after readEvents returns.
	if r.mapped != nil && eventType != replication.FORMAT_DESCRIPTION_EVENT && eventType != replication.TRANSACTION_PAYLOAD_EVENT {
		raw = slices.Clip(bytes.Clone(raw))
		body = raw[replication.EventHeaderSize : replication.EventHeaderSize+len(body)]
	}
	if eventType == replication.TABLE_MAP_EVENT && r.tableIDSize > 0 && len(body) >= r.tableIDSize {
		ev, err = r.parseTableMap(raw, body)
	} else {
		ev, err = r.bp.Parse(raw)
	}
	if err != nil {
		// go-mysql flattens decoder errors into text, so the rows check
		// reports through fault instead.
		if r.fault.err != nil {
			return 0, corrupt(r.fault.err.Error())
		}
		if decodeErr, ok := err.(*replication.EventError); ok && strings.HasSuffix(decodeErr.Err, missingTableMap) {
			*r.consumed += eventSize
			return eventSize, nil
		}
		return 0, err
	}
	if err := onEvent(ev); err != nil {
		return 0, err
	}
	return eventSize, nil
}

// dispatchFilteredRows only takes excluded rows whose wire layout the native
// scanner can validate. Other frames continue through the exact decoder.
func (r *eventReader) dispatchFilteredRows(eventType replication.EventType, frame, body []byte) (bool, error) {
	switch eventType {
	case replication.WRITE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv1,
		replication.WRITE_ROWS_EVENTv2, replication.UPDATE_ROWS_EVENTv2, replication.DELETE_ROWS_EVENTv2:
	default:
		return false, nil
	}
	if int(eventType) > len(r.postHeader) {
		return false, nil
	}
	idSize := eventTableIDSize(r.postHeader, eventType)
	if len(body) < idSize {
		return false, nil
	}
	id := mysql.FixedLengthInt(body[:idSize])
	cached := r.tableMaps[id]
	if cached.rowFilterMatch || cached.plan == nil || !cached.plan.supported || (*r.activeMaps)[id] != cached.event {
		return false, nil
	}
	update := eventType == replication.UPDATE_ROWS_EVENTv1 || eventType == replication.UPDATE_ROWS_EVENTv2
	v2 := eventType == replication.WRITE_ROWS_EVENTv2 || eventType == replication.UPDATE_ROWS_EVENTv2 || eventType == replication.DELETE_ROWS_EVENTv2
	header, ok := parseRowScanHeader(body, idSize, v2, update)
	const knownFlags = replication.STMT_END_F | replication.NO_FOREIGN_KEY_CHECKS_F | replication.RELAXED_UNIQUE_CHECKS_F | replication.COMPLETE_ROWS_F | replication.USE_SQL_FOREIGN_KEY_F
	if !ok || header.flags&^knownFlags != 0 || header.count != cached.event.ColumnCount {
		return false, nil
	}
	var raw RawEvent
	if !scanRowImages(&raw, header, cached.plan, scanKey{index: -1}, update) {
		return false, nil
	}
	var eventHeader replication.EventHeader
	if err := eventHeader.Decode(frame); err != nil {
		return true, err
	}
	if header.flags&replication.RowsEventStmtEndFlag != 0 {
		clear(*r.activeMaps)
	}
	raw.EventType = canonicalEventType(eventType)
	raw.Schema, raw.Table, raw.KeyStatus = cached.name.schema, cached.name.table, cached.name.keyStatus
	return true, r.rowFilter.emit(eventHeader, &raw)
}

func (r *eventReader) resetTableMaps(fde *replication.FormatDescriptionEvent) {
	// go-mysql v1.14 has no setter for a decoded table map. Keep the address
	// of the typed field because go-mysql replaces the map at statement end.
	field := reflect.ValueOf(r.bp).Elem().FieldByName("tables")
	r.activeMaps = reflect.NewAt(field.Type(), field.Addr().UnsafePointer()).Interface().(*map[uint64]*replication.TableMapEvent)
	clear(*r.activeMaps)
	r.tableMaps = make(map[uint64]cachedTableMap)
	r.tableIDSize = 0
	r.postHeader = fde.EventTypeHeaderLengths
	if len(r.postHeader) >= int(replication.TABLE_MAP_EVENT) {
		r.tableIDSize = eventTableIDSize(r.postHeader, replication.TABLE_MAP_EVENT)
	}
}

func eventTableIDSize(postHeader []byte, kind replication.EventType) int {
	if postHeader[kind-1] == 6 {
		return 4
	}
	return 6
}

func (r *eventReader) parseTableMap(raw, body []byte) (*replication.BinlogEvent, error) {
	id, cached, hit := r.lookupTableMap(body)
	if hit {
		header := &replication.EventHeader{}
		if err := header.Decode(raw); err != nil {
			return nil, err
		}
		(*r.activeMaps)[id] = cached.event
		return &replication.BinlogEvent{RawData: raw, Header: header, Event: cached.event}, nil
	}
	if r.mapped == nil && (r.reader == nil || r.fast != nil) {
		// Remote and fast buffered sources may reuse the frame while the table map is live.
		raw = slices.Clip(bytes.Clone(raw))
		body = raw[replication.EventHeaderSize : replication.EventHeaderSize+len(body)]
	}
	ev, err := r.bp.Parse(raw)
	if err != nil {
		return nil, err
	}
	if table, ok := ev.Event.(*replication.TableMapEvent); ok {
		cached := cachedTableMap{rawBody: body, event: table}
		if r.fast != nil {
			cached.name = cachedFromTable(table)
			cached.plan = newTableScanPlan(table, cached.name.pk)
			r.fast.tableNames[id] = cached.name
		} else if r.rowFilter != nil {
			cached.name = cachedFromTable(table)
			cached.rowFilterMatch = r.rowFilter.Matches(cached.name.schema, cached.name.table)
			cached.plan = r.rowFilter.scanPlan(cached)
		}
		r.tableMaps[id] = cached
	}
	return ev, nil
}

// crc32Matches checks the CRC32 footer of raw. MySQL sets
// LOG_EVENT_BINLOG_IN_USE_F in the Format Description of an open binlog after
// the checksum is written and clears it on close, so the flag is masked
// before the check, as MySQL's own reader does. go-mysql v1.14 does not mask it.
func crc32Matches(raw []byte, eventType replication.EventType) bool {
	if len(raw) < replication.EventHeaderSize+replication.BinlogChecksumLength {
		return false
	}
	n := len(raw) - replication.BinlogChecksumLength
	want := binary.LittleEndian.Uint32(raw[n:])
	if eventType == replication.FORMAT_DESCRIPTION_EVENT && raw[binlogFlagsOffset]&byte(replication.LOG_EVENT_BINLOG_IN_USE_F) != 0 {
		masked := append([]byte(nil), raw[:n]...)
		masked[binlogFlagsOffset] &^= byte(replication.LOG_EVENT_BINLOG_IN_USE_F)
		return crc32.ChecksumIEEE(masked) == want
	}
	return crc32.ChecksumIEEE(raw[:n]) == want
}

// checkEventBounds rejects count fields that go-mysql would allocate from
// before it reads the bytes they describe. body excludes the header and the
// checksum footer.
func checkEventBounds(eventType replication.EventType, body []byte) error {
	switch eventType {
	case replication.PREVIOUS_GTIDS_EVENT:
		return checkPreviousGTIDs(body)
	case replication.MARIADB_GTID_LIST_EVENT:
		if len(body) < 4 {
			return corruptCause("GTID list event is too short")
		}
		count := uint64(binary.LittleEndian.Uint32(body) & (1<<28 - 1))
		if count > uint64(len(body)-4)/16 {
			return corruptCause("GTID list count exceeds the event size")
		}
	}
	return nil
}

// checkPreviousGTIDs walks n_sids and each interval count against the bytes
// the event holds. Every SID consumes at least 24 bytes, so the walk is
// bounded by the event size.
func checkPreviousGTIDs(body []byte) error {
	tooBig := corruptCause("Previous_GTIDs counts exceed the event size")
	if len(body) < 8 {
		return tooBig
	}
	tagged := body[7] == 1
	var sids uint64
	if tagged {
		var masked [8]byte
		copy(masked[:], body[1:7])
		sids = binary.LittleEndian.Uint64(masked[:])
	} else {
		sids = binary.LittleEndian.Uint64(body)
	}
	pos := 8
	if sids > uint64(len(body)-pos)/24 {
		return tooBig
	}
	for i := uint64(0); i < sids; i++ {
		if len(body)-pos < 16 {
			return tooBig
		}
		pos += 16
		if tagged {
			if len(body)-pos < 1 {
				return tooBig
			}
			tagLen := int(body[pos]) / 2
			pos++
			if len(body)-pos < tagLen {
				return tooBig
			}
			pos += tagLen
		}
		if len(body)-pos < 8 {
			return tooBig
		}
		intervals := binary.LittleEndian.Uint64(body[pos:])
		pos += 8
		if intervals > uint64(len(body)-pos)/16 {
			return tooBig
		}
		pos += int(intervals) * 16
	}
	return nil
}

// boundedRowsDecode wraps a rows decoder. The rows event header declares its
// own column count; go-mysql allocates a row of that width and loops over the
// row images until the event ends. A width that differs from the table map,
// or column bitmaps with no column set (each row image would consume no
// bytes, so the loop never ends), is corrupt.
func boundedRowsDecode(next func(*replication.RowsEvent, []byte) error, fault *rowsFault) func(*replication.RowsEvent, []byte) error {
	return func(re *replication.RowsEvent, data []byte) error {
		if err := checkRowsBounds(re, data); err != nil {
			if _, ok := err.(corruptCause); ok {
				fault.err = err
			}
			return err
		}
		return next(re, data)
	}
}

// rowsFault carries a rows bounds failure from the decoder hook back to the
// read loop.
type rowsFault struct{ err error }

func checkRowsBounds(re *replication.RowsEvent, data []byte) error {
	pos, err := re.DecodeHeader(data)
	if err != nil {
		return err
	}
	if re.Table != nil && re.ColumnCount != re.Table.ColumnCount {
		return corruptCause(fmt.Sprintf("rows event has %d columns but its table map has %d", re.ColumnCount, re.Table.ColumnCount))
	}
	if pos < len(data) && setBits(re.ColumnBitmap1, re.ColumnCount) == 0 && setBits(re.ColumnBitmap2, re.ColumnCount) == 0 {
		return corruptCause("rows event names no columns")
	}
	return checkRowsJSON(re, data)
}

func setBits(bitmap []byte, columns uint64) int {
	n := 0
	for i, b := range bitmap {
		if uint64(i)*8 >= columns {
			break
		}
		if rest := columns - uint64(i)*8; rest < 8 {
			b &= byte(1<<rest - 1)
		}
		n += bits.OnesCount8(b)
	}
	return n
}
