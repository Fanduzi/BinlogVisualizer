package binlog

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/klauspost/compress/zstd"

	"binlogviz/internal/model"
)

func TestCaptureFlashbackDeleteInsertAndUnsigned(t *testing.T) {
	table := flashTable(t, []byte{mysql.MYSQL_TYPE_LONGLONG, mysql.MYSQL_TYPE_VARCHAR}, [][]byte{[]byte("id"), []byte("note")}, []uint64{0}, 0x80, 255)
	deleted := captureFlashbackRows(&replication.RowsEvent{
		ColumnCount: 2,
		Table:       table,
		Rows:        [][]any{{int64(-1), `it's "bad" \ 雪`}},
	}, kindDeleteRows, "shop", "wide", nil)
	if len(deleted) != 1 || deleted[0].ProblemKind != "" {
		t.Fatalf("delete image: %+v", deleted)
	}
	if deleted[0].Before[0] != "18446744073709551615" || deleted[0].Before[1] != `'it\'s "bad" \\ 雪'` {
		t.Fatalf("delete literals: %#v", deleted[0].Before)
	}
	if len(deleted[0].PK) != 1 || deleted[0].PK[0] != 0 || deleted[0].NoPK {
		t.Fatalf("pk: %+v", deleted[0].PK)
	}

	signed := flashTable(t, []byte{mysql.MYSQL_TYPE_LONGLONG, mysql.MYSQL_TYPE_VARCHAR}, [][]byte{[]byte("id"), []byte("note")}, []uint64{0}, 0x00, 255)
	inserted := captureFlashbackRows(&replication.RowsEvent{
		ColumnCount: 2,
		Table:       signed,
		Rows:        [][]any{{int64(-9223372036854775808), "x"}},
	}, kindWriteRows, "shop", "wide", nil)
	if inserted[0].ProblemKind != "" || inserted[0].After[0] != "-9223372036854775808" {
		t.Fatalf("signed min: %+v", inserted[0])
	}
}

func TestCaptureFlashbackRefusesNamesImageAndFloat(t *testing.T) {
	unnamed := &replication.TableMapEvent{
		ColumnCount: 1,
		ColumnType:  []byte{mysql.MYSQL_TYPE_LONG},
	}
	rows := captureFlashbackRows(&replication.RowsEvent{
		ColumnCount: 1,
		Table:       unnamed,
		Rows:        [][]any{{int32(1)}},
	}, kindWriteRows, "shop", "orders", nil)
	if len(rows) != 1 || rows[0].ProblemKind != model.FlashProblemNames {
		t.Fatalf("names: %+v", rows)
	}

	table := flashTable(t, []byte{mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_VARCHAR}, [][]byte{[]byte("id"), []byte("note")}, []uint64{0}, 0x00, 255)
	partial := captureFlashbackRows(&replication.RowsEvent{
		ColumnCount:    2,
		Table:          table,
		Rows:           [][]any{{int32(1), "a"}, {int32(1), "b"}},
		SkippedColumns: [][]int{nil, {1}},
	}, kindUpdateRows, "shop", "orders", nil)
	if partial[0].ProblemKind != model.FlashProblemImage {
		t.Fatalf("image: %+v", partial)
	}

	floated := flashTable(t, []byte{mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_FLOAT}, [][]byte{[]byte("id"), []byte("ratio")}, []uint64{0}, 0x00, 255)
	bad := captureFlashbackRows(&replication.RowsEvent{
		ColumnCount: 2,
		Table:       floated,
		Rows:        [][]any{{int32(1), float32(1.5)}},
	}, kindWriteRows, "shop", "orders", nil)
	if bad[0].ProblemKind != model.FlashProblemType || bad[0].ProblemColumn != "ratio" || bad[0].ProblemType != "FLOAT" {
		t.Fatalf("float: %+v", bad[0])
	}
}

func TestCaptureFlashbackEnumSetBlobAndNoPK(t *testing.T) {
	table := &replication.TableMapEvent{
		ColumnCount:      4,
		ColumnType:       []byte{mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_ENUM, mysql.MYSQL_TYPE_SET, mysql.MYSQL_TYPE_BLOB},
		ColumnName:       [][]byte{[]byte("id"), []byte("color"), []byte("flags"), []byte("raw")},
		PrimaryKey:       []uint64{0},
		EnumStrValue:     [][][]byte{{[]byte("red"), []byte("blue")}},
		SetStrValue:      [][][]byte{{[]byte("a"), []byte("b"), []byte("c")}},
		SignednessBitmap: []byte{0x00},
		DefaultCharset:   []uint64{63},
	}
	rows := captureFlashbackRows(&replication.RowsEvent{
		ColumnCount: 4,
		Table:       table,
		Rows:        [][]any{{int32(7), int64(2), int64(5), []byte{0xde, 0xad, 0xff}}},
	}, kindDeleteRows, "shop", "wide", nil)
	if rows[0].ProblemKind != "" {
		t.Fatalf("problem: %+v", rows[0])
	}
	if rows[0].NoPK {
		t.Fatal("id is a primary key")
	}
	got := rows[0].Before
	if got[1] != "2" || got[2] != "5" || got[3] != "X'DEADFF'" {
		t.Fatalf("literals: %#v", got)
	}

	heap := flashTable(t, []byte{mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_VARCHAR}, [][]byte{[]byte("id"), []byte("note")}, nil, 0x00, 255)
	heapRows := captureFlashbackRows(&replication.RowsEvent{
		ColumnCount: 2,
		Table:       heap,
		Rows:        [][]any{{nil, nil}},
	}, kindWriteRows, "shop", "heap", nil)
	if !heapRows[0].NoPK || heapRows[0].After[0] != "NULL" || heapRows[0].After[1] != "NULL" {
		t.Fatalf("heap: %+v", heapRows[0])
	}
}

func TestSQLJSONExactAndRefused(t *testing.T) {
	cases := []struct {
		hex  string
		want string
	}{
		{"0001000c000b0001000501006e", "JSON_OBJECT('n', 1)"},
		{"0001000c000b0001000601006e", "JSON_OBJECT('n', CAST(1 AS UNSIGNED))"},
		{"00010012000b0001000f0c0064f60403028963", "JSON_OBJECT('d', 9.99)"},
		{"00010015000b0001000f0c0064f6070b028000000963", "JSON_OBJECT('d', CAST('9.99' AS DECIMAL(11,2)))"},
		{"00010014000b0001000b0c00640000000000000080", "JSON_OBJECT('d', -0.0E0)"},
		{"00010014000b0001000b0c00640000000000002440", "JSON_OBJECT('d', 1e+01)"},
		{"00010016000b0001000f0c00740c0820a107053144a519", "JSON_OBJECT('t', CAST('2020-01-02 03:04:05.500000' AS DATETIME(6)))"},
		{"0400", "CAST('null' AS JSON)"},
		{"050100", "CAST(1 AS JSON)"},
		{"0b0000000000000080", "CAST(-0.0E0 AS JSON)"},
	}
	for _, tc := range cases {
		doc, err := hex.DecodeString(tc.hex)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := sqlJSONBinary(doc)
		if !ok || got != tc.want {
			t.Fatalf("%s: ok=%v got %s", tc.hex, ok, got)
		}
	}

	if _, ok := sqlJSONBinary([]byte{0x07, 0x01, 0x00, 0x00, 0x00}); ok {
		t.Fatal("non-canonical int width was accepted")
	}
	nan := make([]byte, 9)
	nan[0] = jsonDouble
	binary.LittleEndian.PutUint64(nan[1:], math.Float64bits(math.NaN()))
	if _, ok := sqlJSONBinary(nan); ok {
		t.Fatal("NaN was accepted")
	}
	if _, ok := sqlJSONBinary([]byte{jsonOpaque, 0x07, 0x01, 0x00}); ok {
		t.Fatal("opaque timestamp was accepted")
	}
	if _, ok := sqlJSON("{}", jsonCell{}); ok {
		t.Fatal("text JSON was accepted")
	}
	table := &replication.TableMapEvent{ColumnType: []byte{mysql.MYSQL_TYPE_JSON}}
	if _, problem := flashLiteral(table, 0, &replication.JsonDiff{}, jsonCell{}, nil, nil, nil, nil); problem != "partial JSON" {
		t.Fatalf("partial: %q", problem)
	}
}

func TestSQLCharacterCharsets(t *testing.T) {
	lit, problem := testCharacter(mysql.MYSQL_TYPE_VARCHAR, 0, []byte{0xE9}, map[int]uint64{0: 8}, 0)
	if problem != "" || lit != "_latin1 0xE9" {
		t.Fatalf("latin1 e9: %s %s", lit, problem)
	}
	lit, problem = testCharacter(mysql.MYSQL_TYPE_VARCHAR, 0, []byte{0xC3, 0xA9}, map[int]uint64{0: 8}, 0)
	if problem != "" || lit != "_latin1 0xC3A9" {
		t.Fatalf("latin1 c3a9: %s %s", lit, problem)
	}
	lit, problem = testCharacter(mysql.MYSQL_TYPE_VARCHAR, 0, []byte{0x00, 0x41, 0x00, 0x42}, map[int]uint64{0: 54}, 0)
	if problem != "" || lit != "_utf16 0x00410042" {
		t.Fatalf("utf16: %s %s", lit, problem)
	}
	lit, problem = testCharacter(mysql.MYSQL_TYPE_VARCHAR, 0, []byte{}, map[int]uint64{0: 8}, 0)
	if problem != "" || lit != "_latin1 X''" {
		t.Fatalf("empty: %s %s", lit, problem)
	}
	lit, problem = testCharacter(mysql.MYSQL_TYPE_VARCHAR, 0, []byte("雪"), map[int]uint64{0: 255}, 0)
	if problem != "" || lit != "'雪'" {
		t.Fatalf("utf8mb4: %s %s", lit, problem)
	}
	lit, problem = testCharacter(mysql.MYSQL_TYPE_BLOB, 0, []byte{0xE9}, map[int]uint64{0: 63}, 0)
	if problem != "" || lit != "X'E9'" {
		t.Fatalf("binary: %s %s", lit, problem)
	}
	_, problem = testCharacter(mysql.MYSQL_TYPE_VARCHAR, 0, []byte{0x61}, map[int]uint64{0: 99999}, 0)
	if !strings.Contains(problem, "charset for collation 99999 is unknown") {
		t.Fatalf("unknown: %s", problem)
	}
	_, problem = testCharacter(mysql.MYSQL_TYPE_VARCHAR, 0, []byte{0xE9}, map[int]uint64{0: 255}, 0)
	if problem != "VARCHAR" {
		t.Fatalf("invalid utf8: %s", problem)
	}
}

func TestBinaryColumnPadsToWidth(t *testing.T) {
	meta16 := uint16(mysql.MYSQL_TYPE_STRING)<<8 | 16
	meta4 := uint16(mysql.MYSQL_TYPE_STRING)<<8 | 4
	table := &replication.TableMapEvent{
		ColumnType: []byte{mysql.MYSQL_TYPE_STRING, mysql.MYSQL_TYPE_STRING, mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_BLOB},
		ColumnMeta: []uint16{meta16, meta4, 4, 1},
	}
	coll := map[int]uint64{0: mysqlCollationBinary, 1: mysqlCollationBinary, 2: mysqlCollationBinary, 3: mysqlCollationBinary}
	check := func(col int, value []byte, want string) {
		t.Helper()
		lit, problem := flashLiteral(table, col, value, jsonCell{}, nil, nil, nil, coll)
		if problem != "" || lit != want {
			t.Fatalf("col %d %q: got %s (%s), want %s", col, value, lit, problem, want)
		}
	}
	check(0, []byte("k1"), "X'6B310000000000000000000000000000'")
	check(0, []byte{0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}, "X'AABBCCDDEEFF00112233445566778800'")
	check(0, bytes.Repeat([]byte{0x11}, 16), "X'11111111111111111111111111111111'")
	check(0, bytes.Repeat([]byte{0x22}, 17), "X'"+strings.Repeat("22", 17)+"'")
	check(1, []byte{}, "X'00000000'")
	check(2, []byte("k1"), "X'6B31'")
	check(3, []byte{0x61}, "X'61'")
}

func TestFlashbackFixtureJSONAndCharsetsRoundTripLiterals(t *testing.T) {
	parser := NewParser()
	parser.(FlashbackParser).SetCaptureFlashback(true)
	var literals []string
	var problems []model.FlashRow
	err := parser.ParseFiles([]string{"testdata/mysql-8.0.46-flashback-full.binlog"}, func(ev RawEvent) error {
		for _, row := range ev.FlashRows {
			if row.ProblemKind != "" {
				problems = append(problems, row)
				continue
			}
			literals = append(literals, row.Before...)
			literals = append(literals, row.After...)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 0 {
		t.Fatalf("problems: %+v", problems)
	}
	joined := strings.Join(literals, "\n")
	for _, want := range []string{
		"JSON_OBJECT('n', 1, 'ok', true, 'sku', 'Z')",
		"JSON_OBJECT('sku', 'B')",
		"JSON_ARRAY(1, 2)",
		"JSON_OBJECT('n', 10)",
		`JSON_OBJECT('s', 'a\\b')`,
		`'it\'s "bad" \\ 雪'`,
		"X'DEADBEEFFF00'",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing %s\n%s", want, joined)
		}
	}
}

func TestSQLEnumSetUsesIndexNotCharsetText(t *testing.T) {
	got, ok := sqlEnum(int64(2), []string{"plain", "caf\xe9", "\xc3\xa9"})
	if !ok || got != "2" {
		t.Fatalf("latin1 enum: %q ok=%v", got, ok)
	}
	got, ok = sqlEnum(int64(2), []string{"ok", "\xd6\xd0\xce\xc4"})
	if !ok || got != "2" {
		t.Fatalf("gbk enum: %q ok=%v", got, ok)
	}
	got, ok = sqlEnum(int64(0), []string{"red", "blue"})
	if !ok || got != "0" {
		t.Fatalf("empty enum: %q ok=%v", got, ok)
	}
	if _, ok = sqlEnum(int64(3), []string{"red", "blue"}); ok {
		t.Fatal("enum index past the member list was accepted")
	}
	got, ok = sqlSet(int64(3), []string{"x", "th\xe9"})
	if !ok || got != "3" {
		t.Fatalf("latin1 set: %q ok=%v", got, ok)
	}
	got, ok = sqlSet(int64(0), []string{"x", "y"})
	if !ok || got != "0" {
		t.Fatalf("empty set: %q ok=%v", got, ok)
	}
	if _, ok = sqlSet(int64(4), []string{"x", "y"}); ok {
		t.Fatal("set bit past the member list was accepted")
	}
}

func TestFlashbackCompressedJSONKeepsBinaryDocument(t *testing.T) {
	path := compressFixturePayload(t, "testdata/mysql-8.0.46-flashback-full.binlog")
	parser := NewParser()
	parser.(FlashbackParser).SetCaptureFlashback(true)
	var literals []string
	var problems []model.FlashRow
	err := parser.ParseFiles([]string{path}, func(ev RawEvent) error {
		for _, row := range ev.FlashRows {
			if row.ProblemKind != "" {
				problems = append(problems, row)
				continue
			}
			literals = append(literals, row.Before...)
			literals = append(literals, row.After...)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 0 {
		t.Fatalf("problems: %+v", problems)
	}
	joined := strings.Join(literals, "\n")
	for _, want := range []string{
		"JSON_OBJECT('n', 1, 'ok', true, 'sku', 'Z')",
		"JSON_OBJECT('sku', 'B')",
		"JSON_ARRAY(1, 2)",
		"JSON_OBJECT('n', 10)",
		`JSON_OBJECT('s', 'a\\b')`,
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing %s\n%s", want, joined)
		}
	}
}

// compressFixturePayload wraps every event after the format description in one
// zstd Transaction_payload, the way binlog_transaction_compression=ON does.
// Inner events drop the outer CRC32; the payload event carries one checksum.
func compressFixturePayload(t *testing.T, src string) string {
	t.Helper()
	gp := replication.NewBinlogParser()
	var raws [][]byte
	if err := gp.ParseFile(src, 0, func(ev *replication.BinlogEvent) error {
		raws = append(raws, append([]byte(nil), ev.RawData...))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(raws) < 2 || raws[0][4] != byte(replication.FORMAT_DESCRIPTION_EVENT) {
		t.Fatalf("fixture events: %d", len(raws))
	}
	var plain []byte
	for _, raw := range raws[1:] {
		if len(raw) <= replication.EventHeaderSize+replication.BinlogChecksumLength {
			t.Fatalf("short event %d", len(raw))
		}
		body := append([]byte(nil), raw[:len(raw)-replication.BinlogChecksumLength]...)
		binary.LittleEndian.PutUint32(body[9:13], uint32(len(body)))
		plain = append(plain, body...)
	}
	zw, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	compressed := zw.EncodeAll(plain, nil)
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	payload := []byte{2, 1, 0}
	payload = appendOTW(payload, 3, uint64(len(plain)))
	payload = appendOTW(payload, 1, uint64(len(compressed)))
	payload = append(payload, 0)
	payload = append(payload, compressed...)

	header := make([]byte, replication.EventHeaderSize)
	header[4] = byte(replication.TRANSACTION_PAYLOAD_EVENT)
	eventSize := replication.EventHeaderSize + len(payload) + replication.BinlogChecksumLength
	binary.LittleEndian.PutUint32(header[9:13], uint32(eventSize))
	binary.LittleEndian.PutUint32(header[13:17], uint32(4+len(raws[0])+eventSize))
	event := append(header, payload...)
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], crc32.ChecksumIEEE(event))
	event = append(event, crc[:]...)

	out := append(append([]byte{}, replication.BinLogFileHeader...), raws[0]...)
	out = append(out, event...)
	path := filepath.Join(t.TempDir(), "compressed-json.binlog")
	if err := os.WriteFile(path, out, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// appendOTW appends one payload header field the way MySQL writes it: the
// value is net_store_length encoded and the length byte counts those bytes.
func appendOTW(dst []byte, field byte, n uint64) []byte {
	var enc []byte
	switch {
	case n < 251:
		enc = []byte{byte(n)}
	case n < 1<<16:
		enc = []byte{0xfc, byte(n), byte(n >> 8)}
	case n < 1<<24:
		enc = []byte{0xfd, byte(n), byte(n >> 8), byte(n >> 16)}
	default:
		enc = make([]byte, 9)
		enc[0] = 0xfe
		binary.LittleEndian.PutUint64(enc[1:], n)
	}
	dst = append(dst, field, byte(len(enc)))
	return append(dst, enc...)
}

func TestCaptureEnumIndexZeroMarksNonStrict(t *testing.T) {
	table := &replication.TableMapEvent{
		ColumnCount:      2,
		ColumnType:       []byte{mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_STRING},
		ColumnMeta:       []uint16{0, uint16(mysql.MYSQL_TYPE_ENUM) << 8},
		ColumnName:       [][]byte{[]byte("id"), []byte("e")},
		EnumStrValue:     [][][]byte{{[]byte("red"), []byte("blue")}},
		PrimaryKey:       []uint64{0},
		SignednessBitmap: []byte{0x00},
	}
	zero := captureFlashbackRows(&replication.RowsEvent{
		ColumnCount: 2,
		Table:       table,
		Rows:        [][]any{{int32(1), int64(0)}},
	}, kindDeleteRows, "shop", "ezero", nil)
	if len(zero) != 1 || zero[0].ProblemKind != "" || !zero[0].NonStrict || zero[0].Before[1] != "0" {
		t.Fatalf("enum 0: %+v before %#v", zero, zero[0].Before)
	}
	if len(zero[0].Cols) != 2 || zero[0].Cols[1].Base != "enum" || len(zero[0].Cols[1].Members) != 2 {
		t.Fatalf("enum meta: %+v", zero[0].Cols)
	}
	member := captureFlashbackRows(&replication.RowsEvent{
		ColumnCount: 2,
		Table:       table,
		Rows:        [][]any{{int32(2), int64(1)}},
	}, kindDeleteRows, "shop", "ezero", nil)
	if len(member) != 1 || member[0].NonStrict || member[0].Before[1] != "1" {
		t.Fatalf("enum 1: %+v before %#v", member, member[0].Before)
	}
}

func flashTable(t *testing.T, types []byte, names [][]byte, pk []uint64, sign byte, collation uint64) *replication.TableMapEvent {
	t.Helper()
	return &replication.TableMapEvent{
		ColumnCount:      uint64(len(types)),
		ColumnType:       types,
		ColumnName:       names,
		PrimaryKey:       pk,
		SignednessBitmap: []byte{sign},
		DefaultCharset:   []uint64{collation},
	}
}

func TestCaptureZeroDateMarksRow(t *testing.T) {
	table := &replication.TableMapEvent{
		ColumnCount:      3,
		ColumnType:       []byte{mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_DATE, mysql.MYSQL_TYPE_DATETIME2},
		ColumnMeta:       []uint16{0, 0, 0},
		ColumnName:       [][]byte{[]byte("id"), []byte("d"), []byte("dt")},
		PrimaryKey:       []uint64{0},
		SignednessBitmap: []byte{0x00},
	}
	cases := []struct {
		d, dt string
		zero  bool
	}{
		{"0000-00-00", "2026-01-01 00:00:00", true},
		{"2026-01-01", "2026-00-00 00:00:00", true},
		{"2026-05-00", "2026-01-01 00:00:00", true},
		{"0000-01-01", "2026-01-01 00:00:00", false},
		{"2026-01-01", "2026-01-01 00:00:00", false},
	}
	for _, c := range cases {
		rows := captureFlashbackRows(&replication.RowsEvent{
			ColumnCount: 3,
			Table:       table,
			Rows:        [][]any{{int32(1), c.d, c.dt}},
		}, kindDeleteRows, "shop", "zd", nil)
		if len(rows) != 1 || rows[0].ProblemKind != "" || rows[0].ZeroDate != c.zero {
			t.Fatalf("%s %s: %+v", c.d, c.dt, rows)
		}
	}
	if zeroDateLiteral("'00'") || zeroDateLiteral("NULL") || zeroDateLiteral("0") {
		t.Fatal("short literal read as a zero date")
	}
}

func TestCapturePartialImageExtractsPrimaryKeyForConflicts(t *testing.T) {
	table := flashTable(t,
		[]byte{mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_LONG},
		[][]byte{[]byte("a"), []byte("b"), []byte("n")},
		[]uint64{0, 1},
		0x00,
		45,
	)
	rows := captureFlashbackRows(&replication.RowsEvent{
		ColumnCount:    3,
		Table:          table,
		Rows:           [][]any{{int32(1), int32(10), nil}, {nil, int32(20), int32(99)}},
		SkippedColumns: [][]int{{2}, {0}},
	}, kindUpdateRows, "s", "t", nil)
	if len(rows) != 1 || rows[0].ProblemKind != model.FlashProblemImage {
		t.Fatalf("partial row: %+v", rows)
	}
	if len(rows[0].Before) != 3 || rows[0].Before[0] != "1" || rows[0].Before[1] != "10" {
		t.Fatalf("before PK not extracted: %#v", rows[0].Before)
	}
	if len(rows[0].After) != 3 || rows[0].After[0] != "1" || rows[0].After[1] != "20" {
		t.Fatalf("after PK did not merge unchanged PK column: %#v", rows[0].After)
	}
}

// testCharacter renders one character or blob column through emitLiteral;
// the collation table drives it by collation id.
func testCharacter(typ byte, col int, value any, collation map[int]uint64, meta uint16) (string, string) {
	ec := emitCol{typ: typ, meta: meta}
	ec.charset, ec.collErr = flashCollation(collation, col)
	return emitLiteral(ec, value, jsonCell{})
}
