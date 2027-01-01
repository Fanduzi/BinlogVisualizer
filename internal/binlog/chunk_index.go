package binlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

// MappedFile owns the read-only bytes and initial format of a local binlog.
type MappedFile struct {
	path  string
	data  []byte
	file  *os.File
	unmap func() error
	fde   *replication.FormatDescriptionEvent
}

// OpenMappedFile returns a validated mapping, or (nil, nil) when mmap is unavailable.
func OpenMappedFile(path string) (*MappedFile, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err = f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	data, unmap, ok := mapBinlog(f, info)
	if !ok {
		_ = f.Close()
		return nil, nil
	}
	mf := &MappedFile{path: path, data: data, file: f, unmap: unmap}
	if err := mf.readFormat(); err != nil {
		_ = mf.Close()
		if errors.Is(err, errMappedArchive) {
			return nil, nil
		}
		return nil, err
	}
	return mf, nil
}

func (mf *MappedFile) readFormat() error {
	if detectArchiveMagic(mf.data) != archiveNone {
		return errMappedArchive
	}
	if len(mf.data) < binlogMagicSize {
		return io.ErrUnexpectedEOF
	}
	if isEncryptedBinlogMagic(mf.data) {
		return &EncryptedBinlogError{Path: mf.path}
	}
	if !bytes.Equal(mf.data[:binlogMagicSize], replication.BinLogFileHeader) {
		return fmt.Errorf("%s is not a valid binlog file, head 4 bytes must fe'bin' ", mf.path)
	}
	if len(mf.data) <= binlogMagicSize+4 || replication.EventType(mf.data[binlogMagicSize+4]) != replication.FORMAT_DESCRIPTION_EVENT {
		return fmt.Errorf("%s: missing initial format description", mf.path)
	}
	pos, inHandler := int64(binlogMagicSize), false
	r := &eventReader{bp: replication.NewBinlogParser(), mapped: mf.data, size: int64(len(mf.data)), path: mf.path, consumed: &pos, fault: &rowsFault{}}
	err := guardFileDecode(mf.path, &pos, &inHandler, func() error {
		_, err := r.next(pos, func(ev *replication.BinlogEvent) error {
			mf.fde = ev.Event.(*replication.FormatDescriptionEvent)
			return nil
		})
		return err
	})
	if err == nil && mf.fde == nil {
		err = io.ErrUnexpectedEOF
	}
	return err
}

// Path is the file this mapping was opened from.
func (mf *MappedFile) Path() string { return mf.path }

// Close unmaps the bytes and closes the file after all chunk reads finish.
func (mf *MappedFile) Close() error {
	err := errors.Join(mf.unmap(), mf.file.Close())
	mf.data = nil
	return err
}

// FileChunk describes a contiguous range of event bytes and the table maps
// still in effect at Start. Only the first chunk emits the format description.
type FileChunk struct {
	Start, End      int64
	IsFirst, IsLast bool
	TableMapOffsets []int64
}

// IndexMappedChunks aims for targetChunks chunks and cuts only where the
// next chunk can start with no in-flight transaction.
func IndexMappedChunks(mf *MappedFile, targetChunks int, minChunkBytes int64) []FileChunk {
	var chunks []FileChunk
	StreamMappedChunks(mf, targetChunks, minChunkBytes, func(chunk FileChunk) {
		chunks = append(chunks, chunk)
	})
	return chunks
}

// StreamMappedChunks emits each transaction-closed range as soon as its end
// is known, in file order.
func StreamMappedChunks(mf *MappedFile, targetChunks int, minChunkBytes int64, emit func(FileChunk)) {
	end := int64(len(mf.data))
	chunk := FileChunk{Start: binlogMagicSize, End: end, IsFirst: true, IsLast: true}
	if targetChunks <= 1 || end < minChunkBytes*2 {
		emit(chunk)
		return
	}
	s := chunkBoundary{postHeader: mf.fde.EventTypeHeaderLengths}
	stride := max(minChunkBytes, end/int64(targetChunks))
	checksum := int64(0)
	if mf.fde.ChecksumAlgorithm == replication.BINLOG_CHECKSUM_ALG_CRC32 {
		checksum = replication.BinlogChecksumLength
	}
	count := 0
	cut := func(pos int64) {
		if pos-chunk.Start >= stride && end-pos >= minChunkBytes && pos < end {
			chunk.End, chunk.IsLast = pos, false
			emit(chunk)
			count++
			chunk = FileChunk{Start: pos, End: end, IsLast: true, TableMapOffsets: s.snapshot()}
		}
	}
	pos, cursor := int64(binlogMagicSize), int64(binlogMagicSize)
	for pos+replication.EventHeaderSize <= end && count < targetChunks-1 {
		header := mf.data[pos : pos+replication.EventHeaderSize]
		size := int64(binary.LittleEndian.Uint32(header[eventSizeOffset:]))
		if size < replication.EventHeaderSize+checksum || size > end-pos {
			break // Keep the bad frame and the unread tail in the final chunk.
		}
		kind := replication.EventType(header[4])
		if kind == replication.FORMAT_DESCRIPTION_EVENT && pos != binlogMagicSize {
			break // The remaining serial range can change its format mid-file.
		}
		if !s.inTxn && s.xaDepth == 0 && cursor == pos && isChunkGTID(kind) {
			cut(pos)
		}
		body := mf.data[pos+replication.EventHeaderSize : pos+size-checksum]
		closed, skipped := s.observe(kind, pos, body)
		pos += size
		if !skipped {
			if logPos := binary.LittleEndian.Uint32(header[13:]); logPos != 0 {
				cursor = int64(logPos)
			} else {
				cursor += size
			}
		}
		if closed && s.xaDepth == 0 && cursor == pos && count < targetChunks-1 {
			cut(pos)
		}
	}
	emit(chunk)
}

type chunkBoundary struct {
	postHeader     []byte
	tableID        uint64
	tableMapOffset int64
	otherTableMaps map[uint64]int64
	inTxn          bool
	explicit       bool
	seenGTID       bool
	xaDepth        int
}

func (s *chunkBoundary) snapshot() []int64 {
	if s.tableMapOffset == 0 {
		return nil
	}
	offsets := make([]int64, 1, 1+len(s.otherTableMaps))
	offsets[0] = s.tableMapOffset
	for _, offset := range s.otherTableMaps {
		offsets = append(offsets, offset)
	}
	slices.Sort(offsets)
	return offsets
}

func (s *chunkBoundary) noteTableMap(id uint64, pos int64) {
	if s.tableMapOffset == 0 || s.tableID == id {
		s.tableID, s.tableMapOffset = id, pos
		return
	}
	if s.otherTableMaps == nil {
		s.otherTableMaps = make(map[uint64]int64)
	}
	s.otherTableMaps[id] = pos
}

func isChunkGTID(kind replication.EventType) bool {
	switch kind {
	case replication.GTID_EVENT, replication.ANONYMOUS_GTID_EVENT, replication.MARIADB_GTID_EVENT, replication.GTID_TAGGED_LOG_EVENT:
		return true
	}
	return false
}

func (s *chunkBoundary) observe(kind replication.EventType, pos int64, body []byte) (closed, skipped bool) {
	switch kind {
	case replication.XID_EVENT, replication.TRANSACTION_PAYLOAD_EVENT:
		// A payload closes its binlog group and has private table maps.
		// The cut still requires xaDepth == 0 for any XA spanning outer events.
		s.closeTxn()
		return true, false
	case replication.QUERY_EVENT:
		return s.query(body), false
	case replication.TABLE_MAP_EVENT:
		if len(s.postHeader) >= int(kind) {
			width := eventTableIDSize(s.postHeader, kind)
			if len(body) >= width {
				s.noteTableMap(mysql.FixedLengthInt(body[:width]), pos)
			}
		}
	case replication.XA_PREPARE_LOG_EVENT:
		s.closeTxn()
	case replication.ROWS_QUERY_EVENT, replication.MARIADB_ANNOTATE_ROWS_EVENT:
		s.inTxn = true
	case replication.GTID_EVENT, replication.ANONYMOUS_GTID_EVENT, replication.MARIADB_GTID_EVENT, replication.GTID_TAGGED_LOG_EVENT:
		s.inTxn, s.seenGTID = true, true
	case replication.WRITE_ROWS_EVENTv0, replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2,
		replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2,
		replication.DELETE_ROWS_EVENTv0, replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2,
		replication.PARTIAL_UPDATE_ROWS_EVENT, replication.MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1,
		replication.MARIADB_UPDATE_ROWS_COMPRESSED_EVENT_V1, replication.MARIADB_DELETE_ROWS_COMPRESSED_EVENT_V1:
		return false, s.row(kind, body)
	}
	return false, false
}

func (s *chunkBoundary) row(kind replication.EventType, body []byte) bool {
	if len(s.postHeader) < int(kind) {
		return false // The decoder owns full validation and error reporting.
	}
	width := eventTableIDSize(s.postHeader, kind)
	if len(body) < width+2 {
		return false
	}
	id := mysql.FixedLengthInt(body[:width])
	if s.tableMapOffset == 0 || (id != s.tableID && s.otherTableMaps[id] == 0) {
		return true
	}
	s.inTxn = true
	if binary.LittleEndian.Uint16(body[width:])&replication.RowsEventStmtEndFlag != 0 {
		s.tableMapOffset = 0
		clear(s.otherTableMaps)
	}
	return false
}

func (s *chunkBoundary) query(body []byte) bool {
	_, schemaEnd, ok := queryOffsets(body)
	if !ok {
		return false
	}
	switch string(body[schemaEnd+1:]) {
	case "BEGIN":
		s.inTxn, s.explicit = true, true
		return false
	case "COMMIT", "ROLLBACK":
		s.closeTxn()
		return true
	}
	query := strings.TrimSpace(stripLeadingSQLComments(string(body[schemaEnd+1:])))
	if xa, _, ok := parseXAQuery(query); ok {
		switch xa {
		case "XA_START":
			s.inTxn, s.explicit = true, true
			s.xaDepth++
		case "XA_COMMIT", "XA_ROLLBACK":
			s.closeTxn()
			s.xaDepth = max(0, s.xaDepth-1)
		case "XA_PREPARE":
			s.closeTxn()
		}
		return false
	}
	switch {
	case strings.EqualFold(query, "BEGIN"):
		s.inTxn, s.explicit = true, true
	case strings.EqualFold(query, "COMMIT"), isPlainRollback(query):
		s.closeTxn()
		return true
	case s.seenGTID && !s.explicit && (hasQueryDDLPrefix(query) || hasIndependentAdminQueryPrefix(query)):
		s.closeTxn()
	case hasLoadDataPrefix(query):
		s.inTxn = true
	}
	return false
}

func (s *chunkBoundary) closeTxn() {
	s.inTxn, s.explicit, s.seenGTID = false, false, false
}

// ParseMappedChunkPtr reads one chunk with a worker-local reader, table maps and
// schema and SID caches. The handler must finish with the event before it
// returns: the worker shares one event and one row-key scratch.
func ParseMappedChunkPtr(mf *MappedFile, chunk FileChunk, schema FlashSchemaResolver, handler func(*RawEvent) error) error {
	p := &parser{nativeAnalyze: true, flashSchema: schema, reuseEvents: true}
	bp, fault := p.newEventParser()
	format := ""
	if !chunk.IsFirst {
		format = mf.fde.ServerVersion
	}
	var schemaKeys map[string]definitionKey
	if schema != nil {
		schemaKeys = make(map[string]definitionKey)
	}
	return p.decodeFile(mf.path, chunk.Start, false, format, nil, schemaKeys, make(map[[16]byte]string), true, handler,
		func(consumed *int64, inHandler *bool, onEvent replication.OnEventFunc, fast *fastAnalyze) error {
			r := &eventReader{bp: bp, mapped: mf.data, size: chunk.End, path: mf.path, consumed: consumed, fault: fault, fast: fast}
			return guardFileDecode(mf.path, consumed, inHandler, func() error {
				if err := primeChunk(r, chunk); err != nil {
					return err
				}
				if err := r.readFrom(chunk.Start, onEvent); err != nil {
					return err
				}
				if chunk.IsLast && *consumed < int64(len(mf.data)) {
					return unreadBinlogTail(mf.path, *consumed)
				}
				return nil
			})
		})
}

func primeChunk(r *eventReader, chunk FileChunk) error {
	if chunk.IsFirst {
		return nil
	}
	discard := func(*replication.BinlogEvent) error { return nil }
	*r.consumed = binlogMagicSize
	if _, err := r.next(binlogMagicSize, discard); err != nil {
		return err
	}
	for _, offset := range chunk.TableMapOffsets {
		*r.consumed = offset
		if _, err := r.next(offset, discard); err != nil {
			return err
		}
	}
	*r.consumed = chunk.Start
	return nil
}
