package binlog

import (
	"bytes"
	"encoding/binary"
	"io"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/klauspost/compress/zstd"

	"binlogviz/internal/model"
)

type fusedPayload struct {
	parser     *replication.BinlogParser
	tables     map[uint64]*fusedTable
	generation uint64
	tableBytes int
	input      bytes.Reader
	stream     payloadStream
	scratch    [4096]byte
}

// scanPayload uses the chunk's disposable sink. Any failure discards the
// entire chunk and lets the exact reader report the error at the wrapper.
func (f *fusedChunk) scanPayload(body []byte, start, end int64, obs *FormatObserver) (int, bool) {
	ev, limit, hasDeclared, err := parsePayloadHeader(body)
	if err != nil || ev == nil || f.state == fusedOpen {
		return 0, false
	}
	// Refresh the cache between payloads before it reaches its byte budget.
	if f.payload == nil || f.payload.tableBytes >= payloadStageLimit/2 {
		f.payload = f.newPayload()
		if f.payload == nil {
			return 0, false
		}
	}
	p := f.payload
	decoder := payloadDecoders.Get().(*zstd.Decoder)
	defer func() {
		if decoder.Reset(nil) == nil {
			payloadDecoders.Put(decoder)
		}
		p.input.Reset(nil)
		p.stream.r = nil
	}()
	p.input.Reset(ev.Payload)
	if err := decoder.Reset(&p.input); err != nil {
		return 0, false
	}
	p.stream = payloadStream{r: decoder, left: limit}

	parser, tables, last, lastID, generation := f.parser, f.tables, f.last, f.lastID, f.generation
	// Use a generation above all previous inner events. Cached maps remain
	// inactive until this payload supplies its own TABLE_MAP for the id.
	f.parser, f.tables, f.last, f.lastID, f.generation = p.parser, p.tables, nil, 0, p.generation+1
	count, ok := f.walkPayload(start, end, obs)
	p.generation = f.generation
	f.parser, f.tables, f.last, f.lastID, f.generation = parser, tables, last, lastID, generation
	return count, ok && (!hasDeclared || p.stream.left == 0)
}

func (f *fusedChunk) walkPayload(start, end int64, obs *FormatObserver) (int, bool) {
	p := f.payload
	closed := false
	for count := 0; ; count++ {
		header := p.scratch[:replication.EventHeaderSize]
		_, err := io.ReadFull(&p.stream, header)
		if err == io.EOF {
			return count, closed
		}
		if err != nil || closed {
			return 0, false
		}
		size := uint64(binary.LittleEndian.Uint32(header[eventSizeOffset:]))
		if size < replication.EventHeaderSize || size-replication.EventHeaderSize > p.stream.left {
			return 0, false
		}
		raw := p.readFrame(header, int(size))
		if raw == nil {
			return 0, false
		}
		kind := replication.EventType(raw[4])
		body := raw[replication.EventHeaderSize:]
		if !payloadInnerKind(kind) {
			return 0, false
		}
		if kind == replication.ROWS_QUERY_EVENT {
			if len(body) <= 1 || len(body)-1 > model.MaxStoredSQLBytes {
				return 0, false
			}
			body = bytes.Clone(body) // The sink may retain the SQL beyond this frame.
		}
		fileBytes := int64(0)
		if count == 0 {
			fileBytes = end - start
		}
		if !f.event(kind, raw, body, 0, start, end, fileBytes, obs) {
			return 0, false
		}
		closed = f.state == fusedClosed && (kind == replication.XID_EVENT || kind == replication.QUERY_EVENT)
	}
}

func (p *fusedPayload) readFrame(header []byte, size int) []byte {
	if size > len(p.scratch) {
		raw, err := readGrowing(&p.stream, header, size)
		if err != nil {
			return nil
		}
		return raw
	}
	raw := p.scratch[:size:size]
	if _, err := io.ReadFull(&p.stream, raw[len(header):]); err != nil {
		return nil
	}
	return raw
}

func (f *fusedChunk) newPayload() *fusedPayload {
	// Inner table maps use the file's format description but have no CRC32.
	format, _ := f.frame(binlogMagicSize, int64(len(f.mf.data)))
	if format == nil {
		return nil
	}
	off := bytes.Clone(format)
	if f.checksum != 0 {
		off[len(off)-5] = byte(replication.BINLOG_CHECKSUM_ALG_OFF)
	}
	parser := replication.NewBinlogParser()
	if _, err := parser.Parse(off); err != nil {
		return nil
	}
	return &fusedPayload{parser: parser, tables: make(map[uint64]*fusedTable)}
}

func payloadInnerKind(kind replication.EventType) bool {
	switch kind {
	case replication.QUERY_EVENT, replication.XID_EVENT, replication.ROWS_QUERY_EVENT, replication.TABLE_MAP_EVENT,
		replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2,
		replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2,
		replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		return true
	}
	return false
}
