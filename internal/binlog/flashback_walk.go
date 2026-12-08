// Package binlog copies JSON documents out of a row image before go-mysql replaces them with text.
package binlog

import (
	"encoding/binary"
	"reflect"
	"sync"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

// jsonCell is the binary JSON document for one column of one row image.
// ok is false when the column is not JSON, the value is NULL, or the bytes were not captured.
type jsonCell struct {
	ok  bool
	doc []byte
	// diff is the raw partial-update cell (Json_diff_vector) of a JSON column
	// whose partial bit is set; the bounds check validates it.
	diff []byte
}

// flashJSON keeps binary JSON documents for the RowsEvent currently being decoded.
// go-mysql replaces those bytes with text before the event is returned.
var flashJSON sync.Map

func rememberFlashJSON(ev *replication.RowsEvent, docs [][]jsonCell) {
	if ev == nil || docs == nil {
		return
	}
	flashJSON.Store(ev, docs)
}

func recallFlashJSON(ev *replication.RowsEvent) [][]jsonCell {
	if ev == nil {
		return nil
	}
	v, ok := flashJSON.LoadAndDelete(ev)
	if !ok {
		return nil
	}
	docs, _ := v.([][]jsonCell)
	return docs
}

// keepPayloadJSON stores binary JSON for one transaction-payload inner row event.
// go-mysql decodes those inners with a parser that does not copy the outer
// rows hook, so the documents would already be text. The original row images
// stay as that parser decoded them.
func keepPayloadJSON(ev *replication.BinlogEvent) {
	re, ok := ev.Event.(*replication.RowsEvent)
	if !ok || len(ev.RawData) <= replication.EventHeaderSize {
		return
	}
	body := ev.RawData[replication.EventHeaderSize:]
	clone := *re
	if err := clone.Decode(body); err != nil {
		return
	}
	if docs, ok := extractFlashJSON(&clone, body); ok {
		rememberFlashJSON(re, docs)
	}
}

// decodeRowsKeepJSON is the flashback rows decoder. It decodes normally, then
// keeps each JSON column's binary document for exact undo SQL.
func decodeRowsKeepJSON(re *replication.RowsEvent, data []byte) error {
	if err := re.Decode(data); err != nil {
		return err
	}
	if docs, ok := extractFlashJSON(re, data); ok {
		rememberFlashJSON(re, docs)
	}
	return nil
}

type rowsDecodeMeta struct {
	tableIDSize int
	version     int
	needBitmap2 bool
	compressed  bool
	partial     bool
}

func rowsDecodeMetaOf(re *replication.RowsEvent) (rowsDecodeMeta, bool) {
	if re == nil {
		return rowsDecodeMeta{}, false
	}
	v := reflect.ValueOf(re).Elem()
	tableID := v.FieldByName("tableIDSize")
	version := v.FieldByName("Version")
	need2 := v.FieldByName("needBitmap2")
	compressed := v.FieldByName("compressed")
	eventType := v.FieldByName("eventType")
	if !tableID.IsValid() || !version.IsValid() || !need2.IsValid() || !compressed.IsValid() || !eventType.IsValid() {
		return rowsDecodeMeta{}, false
	}
	meta := rowsDecodeMeta{
		tableIDSize: int(tableID.Int()),
		version:     int(version.Int()),
		needBitmap2: need2.Bool(),
		compressed:  compressed.Bool(),
		partial:     replication.EventType(eventType.Uint()) == replication.PARTIAL_UPDATE_ROWS_EVENT,
	}
	if meta.tableIDSize != 4 && meta.tableIDSize != 6 {
		return rowsDecodeMeta{}, false
	}
	return meta, true
}

// extractFlashJSON walks the raw row images and copies JSON documents.
// ok is false when the walk cannot be trusted; callers then refuse JSON instead of guessing.
func extractFlashJSON(re *replication.RowsEvent, data []byte) ([][]jsonCell, bool) {
	if re == nil || re.Table == nil || len(re.Rows) == 0 {
		return nil, false
	}
	meta, ok := rowsDecodeMetaOf(re)
	if !ok || meta.compressed {
		return nil, false
	}
	pos, ok := rowsImageStart(data, re, meta)
	if !ok {
		return nil, false
	}
	docs := make([][]jsonCell, len(re.Rows))
	for r := range re.Rows {
		bitmap := re.ColumnBitmap1
		partial := false
		if meta.needBitmap2 && r%2 == 1 {
			bitmap = re.ColumnBitmap2
			partial = meta.partial
		}
		n, cells, ok := walkRowImage(data[pos:], re, bitmap, partial)
		if !ok {
			return nil, false
		}
		docs[r] = cells
		pos += n
	}
	if pos != len(data) {
		return nil, false
	}
	return docs, true
}

func rowsImageStart(data []byte, re *replication.RowsEvent, meta rowsDecodeMeta) (int, bool) {
	pos := meta.tableIDSize + 2
	if meta.version == 2 {
		if pos+2 > len(data) {
			return 0, false
		}
		dataLen := int(binary.LittleEndian.Uint16(data[pos:]))
		pos += 2
		if dataLen < 2 || pos+(dataLen-2) > len(data) {
			return 0, false
		}
		pos += dataLen - 2
	}
	_, _, n := mysql.LengthEncodedInt(data[pos:])
	if n <= 0 || pos+n > len(data) {
		return 0, false
	}
	pos += n
	bits := int(re.ColumnCount+7) / 8
	if pos+bits > len(data) {
		return 0, false
	}
	pos += bits
	if meta.needBitmap2 {
		if pos+bits > len(data) {
			return 0, false
		}
		pos += bits
	}
	return pos, true
}

func walkRowImage(data []byte, re *replication.RowsEvent, bitmap []byte, partial bool) (int, []jsonCell, bool) {
	if re.Table == nil || int(re.ColumnCount) != len(re.Table.ColumnType) {
		return 0, nil, false
	}
	pos := 0
	var partialBitmap []byte
	if partial {
		opt, _, n := mysql.LengthEncodedInt(data[pos:])
		if n <= 0 || pos+n > len(data) {
			return 0, nil, false
		}
		pos += n
		if opt&uint64(replication.EnumBinlogRowValueOptionsPartialJsonUpdates) != 0 {
			byteCount := int(re.Table.JsonColumnCount()+7) / 8
			if pos+byteCount > len(data) {
				return 0, nil, false
			}
			partialBitmap = data[pos : pos+byteCount]
			pos += byteCount
		}
	}
	present := 0
	for i := 0; i < int(re.ColumnCount); i++ {
		if bitSet(bitmap, i) {
			present++
		}
	}
	nullLen := (present + 7) / 8
	if pos+nullLen > len(data) {
		return 0, nil, false
	}
	nullBitmap := data[pos : pos+nullLen]
	pos += nullLen
	cells := make([]jsonCell, re.ColumnCount)
	nullIdx := 0
	partialIdx := 0
	for i := 0; i < int(re.ColumnCount); i++ {
		isPartial := false
		if partialBitmap != nil && re.Table.ColumnType[i] == mysql.MYSQL_TYPE_JSON {
			isPartial = bitSet(partialBitmap, partialIdx)
			partialIdx++
		}
		if !bitSet(bitmap, i) {
			continue
		}
		if bitSet(nullBitmap, nullIdx) {
			nullIdx++
			continue
		}
		nullIdx++
		if re.Table.ColumnType[i] == mysql.MYSQL_TYPE_JSON && !isPartial {
			meta := 0
			if i < len(re.Table.ColumnMeta) {
				meta = int(re.Table.ColumnMeta[i])
			}
			if meta <= 0 || pos+meta > len(data) {
				return 0, nil, false
			}
			length := int(mysql.FixedLengthInt(data[pos : pos+meta]))
			pos += meta
			if length < 0 || pos+length > len(data) {
				return 0, nil, false
			}
			cells[i] = jsonCell{ok: true, doc: append([]byte(nil), data[pos:pos+length]...)}
			pos += length
			continue
		}
		n, ok := cellSize(data[pos:], re.Table.ColumnType[i], columnMeta(re.Table, i))
		if !ok {
			return 0, nil, false
		}
		if isPartial {
			m := int(columnMeta(re.Table, i))
			cells[i].diff = data[pos+m : pos+n]
		}
		pos += n
	}
	return pos, cells, true
}

func columnMeta(table *replication.TableMapEvent, i int) uint16 {
	if table == nil || i < 0 || i >= len(table.ColumnMeta) {
		return 0
	}
	return table.ColumnMeta[i]
}

func bitSet(bitmap []byte, i int) bool {
	if i < 0 || i>>3 >= len(bitmap) {
		return false
	}
	return bitmap[i>>3]&(1<<uint(i&7)) != 0
}

func cellSize(data []byte, tp byte, meta uint16) (int, bool) {
	column, ok := cellWire(tp, meta)
	if !ok {
		return 0, false
	}
	return column.size(data)
}

func decimalBinarySize(precision, scale int) int {
	integral := precision - scale
	uncompIntegral := integral / 9
	uncompFractional := scale / 9
	compIntegral := integral - uncompIntegral*9
	compFractional := scale - uncompFractional*9
	return uncompIntegral*4 + jsonDecimalSizes[compIntegral] + uncompFractional*4 + jsonDecimalSizes[compFractional]
}
