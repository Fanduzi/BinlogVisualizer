// Package binlog formats exact SQL literals from an already-decoded rows event.
package binlog

import (
	"encoding/hex"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/shopspring/decimal"

	"binlogviz/internal/model"
	"binlogviz/internal/mysqlexpr"
)

// mysqlCollationBinary is the collation id for the binary charset.
const mysqlCollationBinary uint64 = 63

func captureFlashbackRows(ev *replication.RowsEvent, kind, schema, table string, resolver FlashSchemaResolver) []model.FlashRow {
	docs := recallFlashJSON(ev)
	base := model.FlashRow{Schema: schema, Table: table, Op: operationFromKind(kind)}
	if ev == nil || ev.Table == nil || len(ev.Rows) == 0 {
		base.ProblemKind = model.FlashProblemCapture
		return []model.FlashRow{base}
	}
	width := int(ev.ColumnCount)
	if width == 0 {
		width = len(ev.Rows[0])
	}
	labels, names := columnLabels(ev.Table, width)
	// ADR 0030: when the table map carries no names, a definition supplied by
	// --schema-file names the columns and carries the facts MINIMAL lacks. A
	// FULL table map is never overridden by a definition.
	var defCols []mysqlexpr.SchemaCol
	var defPK []int
	fromDef := false
	if names != model.RowNamesFull || !flashNamesComplete(ev.Table, width) {
		defCols, defPK, fromDef = resolveFlashColumns(resolver, schema, table)
		if !fromDef {
			base.ProblemKind = model.FlashProblemNames
			return []model.FlashRow{base}
		}
		if len(defCols) != width {
			base.ProblemKind = model.FlashProblemSchema
			base.ProblemFileCols = len(defCols)
			base.ProblemRowCols = width
			return []model.FlashRow{base}
		}
		labels = flashLabelsFromCols(defCols)
	}
	meta := pkMetaFrom(ev.Table)
	if len(ev.Table.PrimaryKey) > 0 && len(meta.indexes) == 0 {
		base.ProblemKind = model.FlashProblemType
		base.ProblemColumn = "PRIMARY KEY"
		base.ProblemType = "PRIMARY KEY"
		return []model.FlashRow{base}
	}
	noPK := len(meta.indexes) == 0
	update := base.Op == "UPDATE"
	logical := len(ev.Rows)
	if update {
		logical = len(ev.Rows) / 2
	}
	if logical == 0 {
		base.ProblemKind = model.FlashProblemCapture
		return []model.FlashRow{base}
	}
	unsigned := unsignedMap(ev.Table)
	enums := ev.Table.EnumStrValueMap()
	sets := ev.Table.SetStrValueMap()
	collation := ev.Table.CollationMap()
	renderLiterals := func(cols []model.FlashCol, values []any, cells []jsonCell) ([]string, *model.FlashRow) {
		if fromDef {
			return flashLiteralsFromCols(cols, labels, values, cells, schema, table)
		}
		return flashLiterals(ev.Table, labels, values, cells, unsigned, enums, sets, collation, schema, table)
	}
	renderSingle := makeSingleFlashRenderer(fromDef, ev.Table, unsigned, enums, sets, collation)
	out := make([]model.FlashRow, 0, logical)
	for i := 0; i < logical; i++ {
		row := base
		row.Columns = labels
		row.Cols = flashColumnMeta(ev.Table, width)
		if fromDef {
			mergeFlashColumns(row.Cols, defCols)
			row.NoPK = len(defPK) == 0
			row.PK = append([]int(nil), defPK...)
			row.PKFromSchema = len(defPK) > 0
		} else {
			row.NoPK = noPK
			row.PK = append([]int(nil), meta.indexes...)
		}
		var beforeRow, afterRow []any
		var beforeSkips, afterSkips []int
		beforeIndex, afterIndex := -1, -1
		switch {
		case update:
			beforeIndex, afterIndex = i*2, i*2+1
			beforeRow = ev.Rows[beforeIndex]
			afterRow = ev.Rows[afterIndex]
			beforeSkips = skipsAt(ev.SkippedColumns, beforeIndex)
			afterSkips = skipsAt(ev.SkippedColumns, afterIndex)
		case row.Op == "DELETE":
			beforeIndex = i
			beforeRow = ev.Rows[beforeIndex]
			beforeSkips = skipsAt(ev.SkippedColumns, beforeIndex)
		default:
			afterIndex = i
			afterRow = ev.Rows[afterIndex]
			afterSkips = skipsAt(ev.SkippedColumns, afterIndex)
		}
		if len(beforeSkips) > 0 || len(afterSkips) > 0 {
			row.ProblemKind = model.FlashProblemImage
			populatePartialPK(&row, width, beforeRow, afterRow, beforeSkips, afterSkips, docs, beforeIndex, afterIndex, renderSingle)
			out = append(out, row)
			continue
		}
		var problem *model.FlashRow
		if beforeRow != nil {
			row.Before, problem = renderLiterals(row.Cols, beforeRow, jsonCellsAt(docs, beforeIndex))
		}
		if problem == nil && afterRow != nil {
			row.After, problem = renderLiterals(row.Cols, afterRow, jsonCellsAt(docs, afterIndex))
		}
		if problem != nil {
			return append(out, *problem)
		}
		row.NonStrict = imageHasEnumZero(ev.Table, row.Before) || imageHasEnumZero(ev.Table, row.After)
		row.ZeroDate = imageHasZeroDate(ev.Table, row.Before) || imageHasZeroDate(ev.Table, row.After)
		out = append(out, row)
	}
	return out
}

func makeSingleFlashRenderer(
	fromDef bool,
	table *replication.TableMapEvent,
	unsigned map[int]bool,
	enums, sets map[int][]string,
	collation map[int]uint64,
) func([]model.FlashCol, int, any, jsonCell) (string, bool) {
	return func(cols []model.FlashCol, colIdx int, value any, cell jsonCell) (string, bool) {
		if fromDef {
			var meta model.FlashCol
			if colIdx < len(cols) {
				meta = cols[colIdx]
			}
			var doc []byte
			if cell.ok {
				doc = cell.doc
			}
			lit, problem := EmitLiteral(meta, value, doc)
			return lit, problem == "" && lit != ""
		}
		lit, problem := flashLiteral(table, colIdx, value, cell, unsigned, enums, sets, collation)
		return lit, problem == "" && lit != ""
	}
}

func populatePartialPK(
	row *model.FlashRow,
	width int,
	beforeRow, afterRow []any,
	beforeSkips, afterSkips []int,
	docs [][]jsonCell,
	beforeIndex, afterIndex int,
	renderSingle func([]model.FlashCol, int, any, jsonCell) (string, bool),
) {
	if row.NoPK || len(row.PK) == 0 {
		return
	}
	bSkip := skipSet(beforeSkips)
	aSkip := skipSet(afterSkips)
	bCells := jsonCellsAt(docs, beforeIndex)
	aCells := jsonCellsAt(docs, afterIndex)
	cellAt := func(cells []jsonCell, idx int) jsonCell {
		if idx >= 0 && idx < len(cells) {
			return cells[idx]
		}
		return jsonCell{}
	}
	renderKey := func(values []any, skips map[int]struct{}, cells []jsonCell) ([]string, bool) {
		img := make([]string, width)
		for _, idx := range row.PK {
			if idx < 0 || idx >= width || idx >= len(values) {
				return nil, false
			}
			if _, skipped := skips[idx]; skipped {
				return nil, false
			}
			lit, ok := renderSingle(row.Cols, idx, values[idx], cellAt(cells, idx))
			if !ok {
				return nil, false
			}
			img[idx] = lit
		}
		return img, true
	}
	if beforeRow != nil {
		if img, ok := renderKey(beforeRow, bSkip, bCells); ok {
			row.Before = img
		}
	}
	if afterRow == nil {
		return
	}
	if row.Op == "UPDATE" && row.Before != nil {
		img := make([]string, width)
		for _, idx := range row.PK {
			if idx < 0 || idx >= width {
				return
			}
			if _, skipped := aSkip[idx]; skipped {
				img[idx] = row.Before[idx]
				continue
			}
			if idx >= len(afterRow) {
				return
			}
			lit, ok := renderSingle(row.Cols, idx, afterRow[idx], cellAt(aCells, idx))
			if !ok {
				return
			}
			img[idx] = lit
		}
		row.After = img
		return
	}
	if img, ok := renderKey(afterRow, aSkip, aCells); ok {
		row.After = img
	}
}

func imageHasEnumZero(table *replication.TableMapEvent, image []string) bool {
	for i, lit := range image {
		if lit == "0" && flashRealType(table, i) == mysql.MYSQL_TYPE_ENUM {
			return true
		}
	}
	return false
}

// imageHasZeroDate reports a DATE, DATETIME or TIMESTAMP literal whose month
// or day is zero. Such a value was stored by a session without NO_ZERO_DATE or
// NO_ZERO_IN_DATE, and strict mode rejects it on apply.
func imageHasZeroDate(table *replication.TableMapEvent, image []string) bool {
	for i, lit := range image {
		switch flashRealType(table, i) {
		case mysql.MYSQL_TYPE_NEWDATE,
			mysql.MYSQL_TYPE_DATETIME, mysql.MYSQL_TYPE_DATETIME2,
			mysql.MYSQL_TYPE_TIMESTAMP, mysql.MYSQL_TYPE_TIMESTAMP2:
			if zeroDateLiteral(lit) {
				return true
			}
		}
	}
	return false
}

// zeroDateLiteral reads a quoted 'YYYY-MM-DD...' literal and reports a zero
// month or day. Any other shape is not a zero date.
func zeroDateLiteral(lit string) bool {
	if len(lit) < 12 || lit[0] != '\'' || lit[5] != '-' || lit[8] != '-' {
		return false
	}
	return lit[6:8] == "00" || lit[9:11] == "00"
}

func flashColumnMeta(table *replication.TableMapEvent, width int) []model.FlashCol {
	if table == nil || width <= 0 {
		return nil
	}
	unsigned := unsignedMap(table)
	enums := table.EnumStrValueMap()
	sets := table.SetStrValueMap()
	coll := table.CollationMap()
	enumColl := table.EnumSetCollationMap()
	out := make([]model.FlashCol, width)
	for i := 0; i < width; i++ {
		typ := flashRealType(table, i)
		var meta uint16
		if i < len(table.ColumnMeta) {
			meta = table.ColumnMeta[i]
		}
		charset := flashCharset(coll, enumColl, i)
		col := model.FlashCol{
			Base:    flashBaseName(typ, meta, charset),
			Typ:     typ,
			Meta:    meta,
			Charset: charset,
			Binary:  charset == "binary",
		}
		if unsigned != nil {
			if bit, ok := unsigned[i]; ok {
				col.HasSign = true
				col.Unsigned = bit
			}
		}
		if members := enums[i]; len(members) > 0 {
			col.Members = append([]string(nil), members...)
		} else if members := sets[i]; len(members) > 0 {
			col.Members = append([]string(nil), members...)
		}
		switch typ {
		case mysql.MYSQL_TYPE_NEWDECIMAL:
			col.HasPrec = true
			col.Prec = int(meta >> 8)
			col.Scale = int(meta & 0xFF)
		case mysql.MYSQL_TYPE_TIME2, mysql.MYSQL_TYPE_DATETIME2, mysql.MYSQL_TYPE_TIMESTAMP2:
			col.HasFSP = true
			col.FSP = int(meta)
		}
		out[i] = col
	}
	return out
}

func flashCharset(coll, enumColl map[int]uint64, i int) string {
	if id, ok := coll[i]; ok {
		if name, known := charsetOfCollation(id); known {
			return name
		}
	}
	if id, ok := enumColl[i]; ok {
		if name, known := charsetOfCollation(id); known {
			return name
		}
	}
	return ""
}

func flashBaseName(typ byte, meta uint16, charset string) string {
	switch typ {
	case mysql.MYSQL_TYPE_TINY:
		return "tinyint"
	case mysql.MYSQL_TYPE_SHORT:
		return "smallint"
	case mysql.MYSQL_TYPE_INT24:
		return "mediumint"
	case mysql.MYSQL_TYPE_LONG:
		return "int"
	case mysql.MYSQL_TYPE_LONGLONG:
		return "bigint"
	case mysql.MYSQL_TYPE_NEWDECIMAL:
		return "decimal"
	case mysql.MYSQL_TYPE_FLOAT:
		return "float"
	case mysql.MYSQL_TYPE_DOUBLE:
		return "double"
	case mysql.MYSQL_TYPE_BIT:
		return "bit"
	case mysql.MYSQL_TYPE_YEAR:
		return "year"
	case mysql.MYSQL_TYPE_DATE, mysql.MYSQL_TYPE_NEWDATE:
		return "date"
	case mysql.MYSQL_TYPE_TIME, mysql.MYSQL_TYPE_TIME2:
		return "time"
	case mysql.MYSQL_TYPE_DATETIME, mysql.MYSQL_TYPE_DATETIME2:
		return "datetime"
	case mysql.MYSQL_TYPE_TIMESTAMP, mysql.MYSQL_TYPE_TIMESTAMP2:
		return "timestamp"
	case mysql.MYSQL_TYPE_JSON:
		return "json"
	case mysql.MYSQL_TYPE_ENUM:
		return "enum"
	case mysql.MYSQL_TYPE_SET:
		return "set"
	case mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_VAR_STRING:
		if charset == "" {
			return ""
		}
		if charset == "binary" {
			return "varbinary"
		}
		return "varchar"
	case mysql.MYSQL_TYPE_STRING:
		if charset == "" {
			return ""
		}
		if charset == "binary" {
			return "binary"
		}
		return "char"
	case mysql.MYSQL_TYPE_BLOB:
		return blobBaseName(meta, charset)
	case mysql.MYSQL_TYPE_GEOMETRY:
		return "geometry"
	case mysql.MYSQL_TYPE_VECTOR:
		return "vector"
	default:
		return ""
	}
}

func blobBaseName(meta uint16, charset string) string {
	if charset == "" {
		return ""
	}
	prefix := ""
	switch meta {
	case 1:
		prefix = "tiny"
	case 2:
		prefix = ""
	case 3:
		prefix = "medium"
	case 4:
		prefix = "long"
	default:
		return ""
	}
	if charset == "binary" {
		if prefix == "" {
			return "blob"
		}
		return prefix + "blob"
	}
	if prefix == "" {
		return "text"
	}
	return prefix + "text"
}

func flashNamesComplete(table *replication.TableMapEvent, width int) bool {
	if table == nil || width == 0 {
		return false
	}
	names := table.ColumnNameString()
	if len(names) != width {
		return false
	}
	for _, name := range names {
		if name == "" {
			return false
		}
	}
	return true
}

func jsonCellsAt(docs [][]jsonCell, index int) []jsonCell {
	if index < 0 || index >= len(docs) {
		return nil
	}
	return docs[index]
}

func flashLiterals(table *replication.TableMapEvent, labels []string, values []any, cells []jsonCell, unsigned map[int]bool, enums, sets map[int][]string, collation map[int]uint64, schema, tableName string) ([]string, *model.FlashRow) {
	lits := make([]string, len(labels))
	for i := range labels {
		var value any
		if i < len(values) {
			value = values[i]
		}
		var cell jsonCell
		if i < len(cells) {
			cell = cells[i]
		}
		lit, typeProblem := flashLiteral(table, i, value, cell, unsigned, enums, sets, collation)
		if typeProblem != "" {
			return nil, &model.FlashRow{
				Schema:        schema,
				Table:         tableName,
				Columns:       labels,
				ProblemKind:   model.FlashProblemType,
				ProblemColumn: labels[i],
				ProblemType:   typeProblem,
			}
		}
		lits[i] = lit
	}
	return lits, nil
}

// flashLiteral resolves this column's TABLE_MAP facts into emitCol and
// delegates to the shared emitLiteral dispatch. The redo emitter resolves
// the same descriptor from schema-merged facts instead (ADR 0022).
func flashLiteral(table *replication.TableMapEvent, col int, value any, cell jsonCell, unsigned map[int]bool, enums, sets map[int][]string, collation map[int]uint64) (string, string) {
	if value == nil {
		return "NULL", ""
	}
	ec := emitCol{typ: flashRealType(table, col), meta: columnMeta(table, col)}
	if unsigned != nil {
		if bit, ok := unsigned[col]; ok {
			ec.hasSign = true
			ec.unsigned = bit
		}
	}
	switch ec.typ {
	case mysql.MYSQL_TYPE_ENUM:
		ec.members = enums[col]
	case mysql.MYSQL_TYPE_SET:
		ec.members = sets[col]
	case mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_VAR_STRING, mysql.MYSQL_TYPE_STRING, mysql.MYSQL_TYPE_BLOB:
		ec.charset, ec.collErr = flashCollation(collation, col)
	}
	return emitLiteral(ec, value, cell)
}

// flashCollation resolves one character column's collation id to a charset
// name, or the problem text emitLiteral reports. Collation 63 is the binary
// charset, which pads BINARY(n) hex literals.
func flashCollation(collation map[int]uint64, col int) (charset, collErr string) {
	id, ok := collation[col]
	if !ok || id == 0 {
		return "", "collation is unavailable"
	}
	if id == mysqlCollationBinary {
		return "binary", ""
	}
	name, known := charsetOfCollation(id)
	if !known {
		return "", "charset for collation " + strconv.FormatUint(id, 10) + " is unknown"
	}
	return name, ""
}

func flashRealType(table *replication.TableMapEvent, i int) byte {
	if table == nil || i < 0 || i >= len(table.ColumnType) {
		return mysql.MYSQL_TYPE_NULL
	}
	typ := table.ColumnType[i]
	switch typ {
	case mysql.MYSQL_TYPE_STRING:
		if i < len(table.ColumnMeta) {
			rtyp := byte(table.ColumnMeta[i] >> 8)
			if rtyp == mysql.MYSQL_TYPE_ENUM || rtyp == mysql.MYSQL_TYPE_SET {
				return rtyp
			}
		}
	case mysql.MYSQL_TYPE_DATE:
		return mysql.MYSQL_TYPE_NEWDATE
	}
	return typ
}

func sqlInteger(value any, typ byte, unsigned bool) (string, bool) {
	signed, wide, ok := integerReadings(value, typ)
	if !ok {
		return "", false
	}
	if unsigned {
		return wide, true
	}
	return signed, true
}

func sqlDecimal(value any) (string, bool) {
	var text string
	switch typed := value.(type) {
	case string:
		text = typed
	case decimal.Decimal:
		text = typed.String()
	default:
		return "", false
	}
	if !decimalLiteral(text) {
		return "", false
	}
	return text, true
}

func decimalLiteral(text string) bool {
	if text == "" {
		return false
	}
	i := 0
	if text[0] == '-' {
		i++
		if i >= len(text) {
			return false
		}
	}
	dot := false
	digits := 0
	for ; i < len(text); i++ {
		switch text[i] {
		case '.':
			if dot {
				return false
			}
			dot = true
		default:
			if text[i] < '0' || text[i] > '9' {
				return false
			}
			digits++
		}
	}
	return digits > 0
}

func sqlJSON(value any, cell jsonCell) (string, bool) {
	if cell.ok {
		return sqlJSONBinary(cell.doc)
	}
	// A []byte here is a binary document supplied by a test or a caller that
	// already sliced the row image. Text from go-mysql is not exact.
	raw, ok := value.([]byte)
	if !ok {
		return "", false
	}
	return sqlJSONBinary(raw)
}

// sqlEnum writes the 1-based member index (0 is the empty member).
// A quoted member name is the column charset, which is not utf8mb4 under SET NAMES utf8mb4.
func sqlEnum(value any, members []string) (string, bool) {
	idx, ok := int64Value(value)
	if !ok || idx < 0 || idx > int64(len(members)) {
		return "", false
	}
	return strconv.FormatInt(idx, 10), true
}

// sqlSet writes the member bitmask. Bit 0 is the first member.
func sqlSet(value any, members []string) (string, bool) {
	bits, ok := uint64Value(value)
	if !ok || len(members) > 64 {
		return "", false
	}
	if len(members) < 64 && bits>>uint(len(members)) != 0 {
		return "", false
	}
	return strconv.FormatUint(bits, 10), true
}

func int64Value(value any) (int64, bool) {
	switch typed := value.(type) {
	case int:
		return int64(typed), true
	case int8:
		return int64(typed), true
	case int16:
		return int64(typed), true
	case int32:
		return int64(typed), true
	case int64:
		return typed, true
	default:
		return 0, false
	}
}

func uint64Value(value any) (uint64, bool) {
	switch typed := value.(type) {
	case int64:
		return uint64(typed), true
	case int32:
		return uint64(uint32(typed)), true
	case int:
		return uint64(typed), true
	case uint64:
		return typed, true
	default:
		return 0, false
	}
}

func sqlTemporal(value any) (string, bool) {
	text, ok := value.(string)
	if !ok || text == "" || !utf8.ValidString(text) {
		return "", false
	}
	return quoteSQLString(text), true
}

func characterBytes(value any) ([]byte, bool) {
	switch typed := value.(type) {
	case []byte:
		return typed, true
	case string:
		return []byte(typed), true
	default:
		return nil, false
	}
}

func charsetHexLiteral(charset string, value []byte) string {
	if len(value) == 0 {
		return "_" + charset + " X''"
	}
	return "_" + charset + " 0x" + strings.ToUpper(hex.EncodeToString(value))
}

// padBinary restores the 0x00 bytes MySQL strips from BINARY(n) before the
// binlog. VARBINARY and BLOB stay as logged. A value already at n bytes, or
// longer, is left alone.
func padBinary(typ byte, meta uint16, raw []byte) []byte {
	if typ != mysql.MYSQL_TYPE_STRING {
		return raw
	}
	n := binaryStringWidth(meta)
	if n <= len(raw) {
		return raw
	}
	padded := make([]byte, n)
	copy(padded, raw)
	return padded
}

// binaryStringWidth is the STRING metadata length cellSize uses.
func binaryStringWidth(meta uint16) int {
	if meta < 256 {
		return int(meta)
	}
	b0 := uint8(meta >> 8)
	b1 := uint8(meta & 0xFF)
	if b0&0x30 != 0x30 {
		return int(uint16(b1) | (uint16((b0&0x30)^0x30) << 4))
	}
	return int(meta & 0xFF)
}

func hexLiteral(value []byte) string {
	if len(value) == 0 {
		return "X''"
	}
	return "X'" + strings.ToUpper(hex.EncodeToString(value)) + "'"
}

func quoteSQLString(value string) string {
	var b strings.Builder
	b.Grow(len(value) + 2)
	b.WriteByte('\'')
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case 0:
			b.WriteString(`\0`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\\':
			b.WriteString(`\\`)
		case '\'':
			b.WriteString(`\'`)
		case 0x1a:
			b.WriteString(`\Z`)
		default:
			b.WriteByte(value[i])
		}
	}
	b.WriteByte('\'')
	return b.String()
}

func typeName(typ byte) string {
	switch typ {
	case mysql.MYSQL_TYPE_TINY:
		return "TINYINT"
	case mysql.MYSQL_TYPE_SHORT:
		return "SMALLINT"
	case mysql.MYSQL_TYPE_INT24:
		return "MEDIUMINT"
	case mysql.MYSQL_TYPE_LONG:
		return "INT"
	case mysql.MYSQL_TYPE_LONGLONG:
		return "BIGINT"
	case mysql.MYSQL_TYPE_NEWDECIMAL:
		return "DECIMAL"
	case mysql.MYSQL_TYPE_FLOAT:
		return "FLOAT"
	case mysql.MYSQL_TYPE_DOUBLE:
		return "DOUBLE"
	case mysql.MYSQL_TYPE_BIT:
		return "BIT"
	case mysql.MYSQL_TYPE_YEAR:
		return "YEAR"
	case mysql.MYSQL_TYPE_DATE, mysql.MYSQL_TYPE_NEWDATE:
		return "DATE"
	case mysql.MYSQL_TYPE_TIME, mysql.MYSQL_TYPE_TIME2:
		return "TIME"
	case mysql.MYSQL_TYPE_DATETIME, mysql.MYSQL_TYPE_DATETIME2:
		return "DATETIME"
	case mysql.MYSQL_TYPE_TIMESTAMP, mysql.MYSQL_TYPE_TIMESTAMP2:
		return "TIMESTAMP"
	case mysql.MYSQL_TYPE_JSON:
		return "JSON"
	case mysql.MYSQL_TYPE_ENUM:
		return "ENUM"
	case mysql.MYSQL_TYPE_SET:
		return "SET"
	case mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_VAR_STRING:
		return "VARCHAR"
	case mysql.MYSQL_TYPE_STRING:
		return "CHAR"
	case mysql.MYSQL_TYPE_BLOB:
		return "BLOB"
	case mysql.MYSQL_TYPE_GEOMETRY:
		return "GEOMETRY"
	case mysql.MYSQL_TYPE_VECTOR:
		return "VECTOR"
	default:
		return "type " + strconv.Itoa(int(typ))
	}
}
