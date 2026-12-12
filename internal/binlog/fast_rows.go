package binlog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strconv"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"binlogviz/internal/model"
)

type tableScanPlan struct {
	columns      []wireColumn
	fixedRowSize int
	allFixed     bool
	hasJSON      bool
	hasDecimal   bool
	supported    bool
	keyReady     bool
	key          scanKey
}

type scanKey struct {
	index      int
	prefix     string
	unsigned   *bool
	parts      []scanKeyPart
	partAt     []int // Wire column to 1-based position in primary-key order.
	fromSchema bool
	fallback   bool
}

type scanKeyPart struct {
	index      int
	prefix     string
	unsigned   *bool
	textPrefix int
}

func newTableScanPlan(table *replication.TableMapEvent, pk pkMeta) *tableScanPlan {
	plan := &tableScanPlan{
		columns: make([]wireColumn, len(table.ColumnType)), allFixed: true, supported: true,
		keyReady: len(pk.indexes) > 0,
	}
	for i, typ := range table.ColumnType {
		meta := columnMeta(table, i)
		wire, ok := cellWire(typ, meta)
		plan.supported = plan.supported && ok && !wire.tier2
		plan.columns[i] = wire
		plan.allFixed = plan.allFixed && wire.prefix == 0
		plan.hasJSON = plan.hasJSON || wire.json
		plan.hasDecimal = plan.hasDecimal || wire.decimal != 0
		plan.fixedRowSize += wire.fixed
	}
	plan.key = compileScanKey(table, plan.columns, pk, false)
	return plan
}

func compileScanKey(table *replication.TableMapEvent, columns []wireColumn, pk pkMeta, fromSchema bool) scanKey {
	key := scanKey{index: -1, fromSchema: fromSchema}
	for i, index := range pk.indexes {
		if index < 0 || index >= len(columns) {
			return scanKey{fallback: true}
		}
		typ := flashRealType(table, index)
		if pk.types[i] != 0 && pk.types[i] != typ {
			return scanKey{fallback: true}
		}
		column := columns[index]
		integer := integerBits(typ) != 0
		if !integer && !column.text {
			return scanKey{fallback: true}
		}
		prefix := pk.names[i] + "="
		if len(pk.indexes) == 1 && integer {
			key.index, key.prefix, key.unsigned = index, prefix, pk.sign[i]
			return key
		}
		if i == 0 {
			key.parts = make([]scanKeyPart, len(pk.indexes))
			key.partAt = make([]int, len(columns))
		}
		if key.partAt[index] != 0 {
			return scanKey{fallback: true}
		}
		key.parts[i] = scanKeyPart{index: index, prefix: prefix, unsigned: pk.sign[i], textPrefix: column.prefix}
		key.partAt[index] = i + 1
	}
	return key
}

// Schema resolution records definition use, so defer it until an event asks
// for a key, as the decoded rows path does.
func (f *fastAnalyze) rowsKey(cached cachedTableMap) scanKey {
	plan := cached.plan
	if !plan.keyReady {
		table := cached.event
		row := replication.RowsEvent{Table: table, TableID: table.TableID, ColumnCount: table.ColumnCount}
		key, fromSchema := definitionKeyFor(f.schema, f.schemaKeys, &row, f.tableNames)
		plan.key = compileScanKey(table, plan.columns, key, fromSchema)
		plan.keyReady = true
	}
	return plan.key
}

type wireColumn struct {
	fixed   int
	prefix  int
	decimal uint16
	json    bool
	text    bool
	tier2   bool
}

// cellWire is shared with the flashback and partial-update JSON walker.
func cellWire(typ byte, meta uint16) (wireColumn, bool) {
	length := int(meta)
	if typ == mysql.MYSQL_TYPE_STRING && meta >= 256 {
		hi, lo := byte(meta>>8), byte(meta)
		length, typ = int(lo), hi
		if hi&0x30 != 0x30 {
			length |= int((hi&0x30)^0x30) << 4
			typ = hi | 0x30
		}
	}
	switch typ {
	case mysql.MYSQL_TYPE_NULL:
		return wireColumn{}, true
	case mysql.MYSQL_TYPE_TINY, mysql.MYSQL_TYPE_YEAR:
		return wireColumn{fixed: 1}, true
	case mysql.MYSQL_TYPE_SHORT:
		return wireColumn{fixed: 2}, true
	case mysql.MYSQL_TYPE_INT24, mysql.MYSQL_TYPE_TIME, mysql.MYSQL_TYPE_DATE:
		return wireColumn{fixed: 3}, true
	case mysql.MYSQL_TYPE_NEWDATE:
		return wireColumn{fixed: 3, tier2: true}, true
	case mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_FLOAT, mysql.MYSQL_TYPE_TIMESTAMP:
		return wireColumn{fixed: 4}, true
	case mysql.MYSQL_TYPE_LONGLONG, mysql.MYSQL_TYPE_DOUBLE, mysql.MYSQL_TYPE_DATETIME:
		return wireColumn{fixed: 8}, true
	case mysql.MYSQL_TYPE_TIMESTAMP2:
		return wireColumn{fixed: 4 + int((meta+1)/2), tier2: meta > 6}, true
	case mysql.MYSQL_TYPE_DATETIME2:
		return wireColumn{fixed: 5 + int((meta+1)/2), tier2: meta > 6}, true
	case mysql.MYSQL_TYPE_TIME2:
		return wireColumn{fixed: 3 + int((meta+1)/2), tier2: meta > 6}, true
	case mysql.MYSQL_TYPE_NEWDECIMAL:
		precision, scale := int(meta>>8), int(byte(meta))
		if precision < 1 || scale > precision {
			return wireColumn{}, false
		}
		return wireColumn{fixed: decimalBinarySize(precision, scale), decimal: meta}, true
	case mysql.MYSQL_TYPE_BIT:
		n := (int(meta>>8)*8 + int(byte(meta)) + 7) / 8
		return wireColumn{fixed: n, tier2: n > 8}, n > 0
	case mysql.MYSQL_TYPE_ENUM:
		n := int(byte(meta))
		return wireColumn{fixed: n}, n == 1 || n == 2
	case mysql.MYSQL_TYPE_SET:
		n := int(byte(meta))
		return wireColumn{fixed: n, tier2: n > 8}, n > 0
	case mysql.MYSQL_TYPE_BLOB, mysql.MYSQL_TYPE_GEOMETRY, mysql.MYSQL_TYPE_VECTOR:
		return wireColumn{prefix: int(meta)}, meta > 0 && meta <= 4
	case mysql.MYSQL_TYPE_JSON:
		return wireColumn{prefix: int(meta), json: true, tier2: meta > 4}, meta > 0
	case mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_VAR_STRING:
		length = int(meta)
		fallthrough
	case mysql.MYSQL_TYPE_STRING:
		if length < 256 {
			return wireColumn{prefix: 1, text: true}, true
		}
		return wireColumn{prefix: 2, text: true}, true
	default:
		return wireColumn{}, false
	}
}

func (c wireColumn) size(data []byte) (int, bool) {
	if c.prefix == 0 {
		return c.fixed, c.fixed <= len(data)
	}
	if c.prefix > len(data) {
		return 0, false
	}
	n := mysql.FixedLengthInt(data[:c.prefix])
	if n > uint64(len(data)-c.prefix) {
		return 0, false
	}
	return c.prefix + int(n), true
}

// boundedLengthInt matches go-mysql's interpretation of length-encoded ints.
func boundedLengthInt(data []byte) (uint64, int, bool) {
	if len(data) == 0 {
		return 0, 0, false
	}
	width := 1
	switch data[0] {
	case 0xfc:
		width = 3
	case 0xfd:
		width = 4
	case 0xfe:
		width = 9
	}
	if len(data) < width {
		return 0, 0, false
	}
	n, _, _ := mysql.LengthEncodedInt(data)
	return n, width, true
}

type rowScanHeader struct {
	id     uint64
	flags  uint16
	count  uint64
	before []byte
	after  []byte
	images []byte
}

func parseRowScanHeader(body []byte, idSize int, v2, update bool) (rowScanHeader, bool) {
	var header rowScanHeader
	pos := idSize + 2
	if len(body) < pos {
		return header, false
	}
	header.id = mysql.FixedLengthInt(body[:idSize])
	header.flags = binary.LittleEndian.Uint16(body[idSize:])
	if v2 {
		if len(body)-pos < 2 {
			return header, false
		}
		extra := int(binary.LittleEndian.Uint16(body[pos:]))
		if extra < 2 || extra > len(body)-pos || !validRowsExtra(body[pos+2:pos+extra], update) {
			return header, false
		}
		pos += extra
	}
	count, width, ok := boundedLengthInt(body[pos:])
	if !ok || count > uint64(len(body)-pos-width)*8 {
		return header, false
	}
	header.count = count
	pos += width
	n := int((count + 7) / 8)
	header.before = body[pos : pos+n]
	pos += n
	if update {
		if n > len(body)-pos {
			return header, false
		}
		header.after = body[pos : pos+n]
		pos += n
	}
	header.images = body[pos:]
	return header, true
}

func validRowsExtra(extra []byte, update bool) bool {
	if len(extra) == 0 {
		return true
	}
	switch extra[0] {
	case replication.ENUM_EXTRA_ROW_INFO_TYPECODE_NDB:
		return len(extra) >= 3 && extra[1] >= 2 && int(extra[1])+1 <= len(extra)
	case replication.ENUM_EXTRA_ROW_INFO_TYPECODE_PARTITION:
		return len(extra) >= 5 || (!update && len(extra) >= 3)
	default:
		return false
	}
}

func (r *eventReader) fastRows(eventType replication.EventType, body []byte, raw *RawEvent) (bool, error) {
	postHeader := r.postHeader
	if int(eventType) > len(postHeader) {
		return false, nil
	}
	idSize := 6
	if postHeader[eventType-1] == 6 {
		idSize = 4
	}
	update := eventType == replication.UPDATE_ROWS_EVENTv1 || eventType == replication.UPDATE_ROWS_EVENTv2
	write := eventType == replication.WRITE_ROWS_EVENTv1 || eventType == replication.WRITE_ROWS_EVENTv2
	v2 := eventType == replication.WRITE_ROWS_EVENTv2 || eventType == replication.UPDATE_ROWS_EVENTv2 || eventType == replication.DELETE_ROWS_EVENTv2
	header, ok := parseRowScanHeader(body, idSize, v2, update)
	const knownFlags = replication.STMT_END_F | replication.NO_FOREIGN_KEY_CHECKS_F | replication.RELAXED_UNIQUE_CHECKS_F | replication.COMPLETE_ROWS_F | replication.USE_SQL_FOREIGN_KEY_F
	if !ok || header.flags&^knownFlags != 0 {
		return false, nil
	}
	active, ok := (*r.activeMaps)[header.id]
	if !ok {
		return true, nil // missingTableMap skips without emitting.
	}
	cached, ok := r.tableMaps[header.id]
	if !ok || cached.event != active || !cached.plan.supported {
		return false, nil
	}
	if header.count != active.ColumnCount {
		return true, corruptCause(fmt.Sprintf("rows event has %d columns but its table map has %d", header.count, active.ColumnCount))
	}
	key := scanKey{index: -1}
	if !write {
		key = r.fast.rowsKey(cached)
		if key.fallback {
			return false, nil
		}
	}
	raw.Schema, raw.Table, raw.KeyStatus = cached.name.schema, cached.name.table, cached.name.keyStatus
	if !scanRowImages(raw, header, cached.plan, key, update) {
		return false, nil
	}
	if header.flags&replication.RowsEventStmtEndFlag != 0 {
		clear(*r.activeMaps)
	}
	raw.EventType = canonicalEventType(eventType)
	return true, nil
}

// scanRowImages keeps the evidence a RawEvent carries; the fused scanner uses
// scanRowImagesInto and keeps no event.
func scanRowImages(raw *RawEvent, header rowScanHeader, plan *tableScanPlan, key scanKey, update bool) bool {
	result := rowScanResult{RowKeysFromSchema: key.fromSchema}
	if !scanRowImagesInto(header, plan, key, update, &result) {
		return false
	}
	raw.RowCount = result.RowCount
	raw.RowKeysFromSchema = result.RowKeysFromSchema
	raw.FastPKs = result.FastPKs
	raw.RowKeys = result.RowKeys
	return true
}

// rowScanResult is the row evidence one event carries, in the form the fused
// sink consumes and in the form RawEvent keeps.
type rowScanResult struct {
	FastPKs           model.IntegerRowKeys
	RowKeys           []string
	RowCount          int
	RowKeysFromSchema bool
	internKeys        bool
	textKeys          map[string]string
}

func (r *rowScanResult) internKey(key []byte) string {
	if text, ok := r.textKeys[string(key)]; ok {
		return text
	}
	text := string(key)
	if len(r.textKeys) < 8192 {
		if r.textKeys == nil {
			r.textKeys = make(map[string]string)
		}
		r.textKeys[text] = text
	}
	return text
}

func scanRowImagesInto(header rowScanHeader, plan *tableScanPlan, key scanKey, update bool, raw *rowScanResult) bool {
	beforeBits, afterBits := setBits(header.before, header.count), setBits(header.after, header.count)
	data := header.images
	if key.index < 0 && len(key.parts) == 0 && !update && plan.allFixed && !plan.hasDecimal && beforeBits == len(plan.columns) {
		if count, ok := countFixedRows(data, (beforeBits+7)/8, plan.fixedRowSize); ok {
			raw.RowCount = count
			return true
		}
	}
	if key.prefix != "" && len(data) > 0 {
		raw.FastPKs.Prefix = key.prefix
		raw.FastPKs.Signed = key.unsigned != nil && !*key.unsigned
	}
	var scratch [4][]byte
	var keyBuf [128]byte
	var parts [][]byte
	if len(key.parts) != 0 && hasKeyParts(header.before, key.parts) {
		if len(key.parts) <= len(scratch) {
			parts = scratch[:len(key.parts)]
		} else {
			parts = make([][]byte, len(key.parts))
		}
	}
	for len(data) > 0 {
		n, pk, present := scanRowImage(data, header.before, beforeBits, plan, key, parts)
		if n <= 0 {
			return false
		}
		data = data[n:]
		if update {
			// A zero-width after-image consumes zero bytes in go-mysql; the
			// before-image already advanced the event in that case.
			n, _, _ = scanRowImage(data, header.after, afterBits, plan, scanKey{index: -1}, nil)
			if n < 0 {
				return false
			}
			data = data[n:]
		}
		if present {
			raw.FastPKs.Values = append(raw.FastPKs.Values, pk)
		}
		if len(key.parts) != 0 {
			text := ""
			if len(parts) != 0 {
				key := formatScannedKey(keyBuf[:0], key.parts, parts)
				if raw.internKeys {
					text = raw.internKey(key)
				} else {
					text = string(key)
				}
			}
			raw.RowKeys = append(raw.RowKeys, text)
		}
		raw.RowCount++
	}
	return true
}

// formatScannedKey appends one composite key to dst so a fused sink can
// reuse its scratch without keeping a string per row.
func formatScannedKey(dst []byte, key []scanKeyPart, parts [][]byte) []byte {
	for i, part := range key {
		if i > 0 {
			dst = append(dst, ", "...)
		}
		dst = append(dst, part.prefix...)
		data := parts[i]
		switch {
		case data == nil:
			dst = append(dst, "NULL"...)
		case part.textPrefix > 0:
			dst = appendPKTextBytes(dst, data[part.textPrefix:])
		default:
			dst = appendScannedInteger(dst, data, part.unsigned)
		}
	}
	return dst
}

func appendPKTextBytes(dst, raw []byte) []byte {
	if needsPKQuote(raw) {
		return strconv.AppendQuote(dst, string(raw))
	}
	return append(dst, raw...)
}

func needsPKQuote(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	if len(bytes.TrimSpace(raw)) != len(raw) {
		return true
	}
	return bytes.ContainsAny(raw, ",=\"")
}

func countFixedRows(data []byte, nullLen, rowSize int) (int, bool) {
	stride := nullLen + rowSize
	if stride == 0 || len(data)%stride != 0 {
		return 0, false
	}
	for pos := 0; pos < len(data); pos += stride {
		for _, b := range data[pos : pos+nullLen] {
			if b != 0 {
				return 0, false
			}
		}
	}
	return len(data) / stride, true
}

func hasKeyParts(bitmap []byte, parts []scanKeyPart) bool {
	for _, part := range parts {
		if bitmap[part.index>>3]&(1<<uint(part.index&7)) == 0 {
			return false
		}
	}
	return true
}

func appendScannedInteger(text, data []byte, unsigned *bool) []byte {
	v := mysql.FixedLengthInt(data)
	if data[len(data)-1]&0x80 == 0 || (unsigned != nil && *unsigned) {
		return strconv.AppendUint(text, v, 10)
	}
	text = strconv.AppendInt(text, signedWireInteger(v, len(data)), 10)
	if unsigned == nil {
		text = append(text, " ("...)
		text = strconv.AppendUint(text, v, 10)
		text = append(text, ')')
	}
	return text
}

func scanRowImage(data, bitmap []byte, present int, plan *tableScanPlan, key scanKey, parts [][]byte) (int, uint64, bool) {
	pos := (present + 7) / 8
	if pos > len(data) {
		return -1, 0, false
	}
	nulls := data[:pos]
	var pk uint64
	keyPresent := false
	nullIndex := 0
	for i, column := range plan.columns {
		if bitmap[i>>3]&(1<<uint(i&7)) == 0 {
			continue
		}
		isNull := nulls[nullIndex>>3]&(1<<uint(nullIndex&7)) != 0
		nullIndex++
		part := 0
		if len(parts) != 0 {
			part = key.partAt[i]
		}
		if isNull {
			if i == key.index {
				return -1, 0, false // The legacy key renders a present SQL NULL as col=NULL.
			}
			if part != 0 {
				parts[part-1] = nil
			}
			continue
		}
		n, ok := column.size(data[pos:])
		if !ok || (column.decimal != 0 && !decimalWireFits(data[pos:pos+n], column.decimal)) {
			return -1, 0, false
		}
		if plan.hasJSON && column.json {
			var needsDecode bool
			if err := validateJSONBinary(data[pos+column.prefix:pos+n], &needsDecode); err != nil || needsDecode {
				return -1, 0, false
			}
		}
		if i == key.index {
			pk, ok = scanIntegerKey(data[pos:pos+n], key.unsigned)
			if !ok {
				return -1, 0, false
			}
			keyPresent = true
		}
		if part != 0 {
			parts[part-1] = data[pos : pos+n]
		}
		pos += n
	}
	return pos, pk, keyPresent
}

func scanIntegerKey(data []byte, unsigned *bool) (uint64, bool) {
	v := mysql.FixedLengthInt(data)
	negative := data[len(data)-1]&0x80 != 0
	if !negative || (unsigned != nil && *unsigned) {
		return v, true
	}
	if unsigned == nil {
		return 0, false // The legacy formatter prints both readings.
	}
	return uint64(signedWireInteger(v, len(data))), true
}

func signedWireInteger(v uint64, width int) int64 {
	shift := 64 - uint(width)*8
	return int64(v<<shift) >> shift
}

// The decimal decoder formats each full word into a nine-digit buffer. An
// oversized later word needs the legacy decoder's error path.
func decimalWireFits(data []byte, meta uint16) bool {
	integral, fraction := int(meta>>8)-int(byte(meta)), int(byte(meta))
	pos := jsonDecimalSizes[integral%9]
	mask := uint32(0)
	if data[0]&0x80 == 0 {
		mask = ^uint32(0)
	}
	for range integral/9 + fraction/9 {
		word := binary.BigEndian.Uint32(data[pos:]) ^ mask
		if pos == 0 {
			word ^= 1 << 31
		}
		if word > 999_999_999 {
			return false
		}
		pos += 4
	}
	return true
}
