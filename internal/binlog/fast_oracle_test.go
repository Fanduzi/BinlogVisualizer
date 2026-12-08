package binlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"binlogviz/internal/model"
	"binlogviz/internal/schemacatalog"
)

func TestFastOracleFixtureEvents(t *testing.T) {
	paths, err := filepath.Glob("testdata/*.binlog")
	if err != nil || len(paths) == 0 {
		t.Fatalf("fixtures: %v (%d files)", err, len(paths))
	}
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			bad := filepath.Base(path) == "payload_inner_bad_query.binlog" || filepath.Base(path) == "payload_inner_panic.binlog"
			assertOracleEvents(t, path, "", bad)
		})
	}
	t.Run("minimal-with-definition", func(t *testing.T) {
		assertOracleEvents(t, "testdata/mysql-8.0.46-hot-rows-minimal.binlog", `
			CREATE TABLE Shop.Counters (label VARCHAR(32), id INT UNSIGNED PRIMARY KEY, n INT);
			CREATE TABLE shop.inventory (sku VARCHAR(16), wh INT, qty INT, PRIMARY KEY (sku, wh));`, false)
	})
}

func TestFastOracleCompactKeys(t *testing.T) {
	for _, schema := range []string{"", "CREATE TABLE shop.counters (label VARCHAR(32), id INT UNSIGNED PRIMARY KEY, n INT);"} {
		p := NewParser()
		path := "testdata/mysql-8.0.46-hot-rows-full.binlog"
		if schema != "" {
			catalog := schemacatalog.New("")
			catalog.LoadFile(schema)
			p.(FlashSchemaParser).SetFlashSchemaResolver(catalog)
			path = "testdata/mysql-8.0.46-hot-rows-minimal.binlog"
		}
		n := 0
		err := p.ParseFiles([]string{path}, func(raw RawEvent) error {
			if raw.FastPKs.Prefix == "" {
				return nil
			}
			if raw.Table != "counters" || raw.FastPKs.Prefix != "id=" || raw.RowKeysFromSchema != (schema != "") || len(raw.RowKeys) != 0 {
				t.Fatalf("incorrect compact key: %+v", raw)
			}
			n += len(raw.FastPKs.Values)
			return nil
		})
		if err != nil || n != 10 {
			t.Fatalf("%s: %d compact touches, want 10 (error %v)", path, n, err)
		}
	}
}

func TestHotRowsUseNativeScan(t *testing.T) {
	bp := replication.NewBinlogParser()
	bp.SetRowsEventDecodeFunc(func(*replication.RowsEvent, []byte) error {
		t.Error("hot-rows fixture reached the go-mysql rows decoder")
		return errors.New("unexpected rows fallback")
	})
	const path = "testdata/mysql-8.0.46-hot-rows-full.binlog"
	consumed := int64(binlogMagicSize)
	native := 0
	fast := &fastAnalyze{tableNames: make(map[uint64]cachedTableName), sids: make(map[[16]byte]string)}
	fast.emit = func(header replication.EventHeader, raw RawEvent) error {
		consumed += int64(header.EventSize)
		switch raw.EventType {
		case kindWriteRows, kindUpdateRows, kindDeleteRows:
			native++
		}
		return nil
	}
	err := readEvents(bp, path, 0, &consumed, nil, func(ev *replication.BinlogEvent) error {
		consumed += int64(ev.Header.EventSize)
		return nil
	}, fast)
	if err != nil || native != 30 {
		t.Fatalf("scanned %d native row events, want 30: %v", native, err)
	}
}

func TestFastScannedTextKeysMatchLegacyFormatting(t *testing.T) {
	table := &replication.TableMapEvent{
		ColumnType: []byte{mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_SHORT, mysql.MYSQL_TYPE_STRING, mysql.MYSQL_TYPE_VAR_STRING},
		ColumnMeta: []uint16{16, 0, 0xee2c, 16}, // STRING metadata encodes a 300-byte maximum.
	}
	meta := pkMeta{indexes: []int{2, 0, 1, 3}, names: []string{"c", "a", "b", "d"}, sign: make([]*bool, 4), types: []byte{mysql.MYSQL_TYPE_STRING, mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_SHORT, mysql.MYSQL_TYPE_VAR_STRING}}
	plan := newTableScanPlan(table, meta)
	long := strings.Repeat("x", model.MaxRowValueBytes-1) + "€z"
	quoted := " a,=\""
	images := append([]byte{0, byte(len(quoted))}, quoted...)
	images = binary.LittleEndian.AppendUint16(images, math.MaxUint16)
	images = binary.LittleEndian.AppendUint16(images, uint16(len(long)))
	images = append(images, long...)
	images = append(images, 0, 0x0d, 4, 0) // Empty d, then an image with NULL text parts.
	for _, tc := range []struct {
		name   string
		header rowScanHeader
		rows   [][]any
		skips  []int
	}{
		{"all-columns", rowScanHeader{count: 4, before: []byte{15}, images: images}, [][]any{{quoted, int16(-1), long, ""}, {nil, int16(4), nil, nil}}, nil},
		{"missing-column", rowScanHeader{count: 4, before: []byte{2}, after: []byte{2}, images: []byte{0, 4, 0, 0, 5, 0}}, [][]any{{nil, int16(4), nil, nil}}, []int{0, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var raw RawEvent
			if plan.key.fallback || !scanRowImages(&raw, tc.header, plan, plan.key, tc.header.after != nil) {
				t.Fatal("key fell back to go-mysql")
			}
			want := make([]string, len(tc.rows))
			for i, row := range tc.rows {
				want[i] = formatPrimaryKey(row, tc.skips, meta)
			}
			if !slices.Equal(raw.RowKeys, want) || raw.FastPKs.Prefix != "" {
				t.Fatalf("keys %q, want %q", raw.RowKeys, want)
			}
		})
	}
}

func TestFastIntegerKeyWidths(t *testing.T) {
	signed, unsigned := false, true
	for _, width := range []int{1, 2, 3, 4, 8} {
		data := make([]byte, width)
		for i := range data {
			data[i] = 0xff
		}
		if n, ok := scanIntegerKey(data, &signed); !ok || n != math.MaxUint64 {
			t.Fatalf("signed %d bytes: %d, %t", width, n, ok)
		}
		if n, ok := scanIntegerKey(data, &unsigned); !ok || n != uint64(1)<<(8*width)-1 {
			t.Fatalf("unsigned %d bytes: %d, %t", width, n, ok)
		}
		if _, ok := scanIntegerKey(data, nil); ok {
			t.Fatalf("unknown signedness at %d bytes must keep both readings", width)
		}
	}
}

func TestFastWriteJSONScanAllocatesNothing(t *testing.T) {
	plan := &tableScanPlan{columns: []wireColumn{{fixed: 1}, {prefix: 1, json: true}}, hasJSON: true}
	header := rowScanHeader{count: 2, before: []byte{3}, images: []byte{
		0, 1, 2, replication.JSONB_LITERAL, replication.JSONB_TRUE_LITERAL,
		2, 2, // second image's JSON cell is NULL
	}}
	allocs := testing.AllocsPerRun(50, func() {
		var raw RawEvent
		if !scanRowImages(&raw, header, plan, scanKey{index: -1}, false) || raw.RowCount != 2 {
			t.Fatalf("rows: %+v", raw)
		}
	})
	if allocs != 0 {
		t.Fatalf("got %.1f allocations per scan", allocs)
	}
}

func assertOracleEvents(t *testing.T, path, schema string, wantError bool) {
	t.Helper()
	legacy, wantErr := collectOracleEvents(t, NewLegacyParserForTest(), path, schema)
	fast, gotErr := collectOracleEvents(t, NewParser(), path, schema)
	if (wantErr != nil) != wantError || oracleError(gotErr) != oracleError(wantErr) {
		t.Fatalf("fast: %v; legacy: %v", gotErr, wantErr)
	}
	if len(fast) != len(legacy) {
		t.Fatalf("fast emitted %d events, legacy emitted %d", len(fast), len(legacy))
	}
	for i, want := range legacy {
		if !reflect.DeepEqual(fast[i], want) {
			t.Fatalf("event %d at %d\nfast:   %+v\nlegacy: %+v", i, want.PositionStart, fast[i], want)
		}
	}
}

func collectOracleEvents(t *testing.T, p Parser, path, schema string) ([]RawEvent, error) {
	t.Helper()
	if schema != "" {
		catalog := schemacatalog.New("")
		catalog.LoadFile(schema)
		p.(FlashSchemaParser).SetFlashSchemaResolver(catalog)
	}
	var events []RawEvent
	err := p.ParseFiles([]string{path}, func(raw RawEvent) error {
		raw.flashSchema, raw.schemaKeys = nil, nil
		keys := slices.DeleteFunc(raw.RowKeys, func(s string) bool { return s == "" })
		for _, v := range raw.FastPKs.Values {
			var number string
			if raw.FastPKs.Signed {
				number = strconv.FormatInt(int64(v), 10)
			} else {
				number = strconv.FormatUint(v, 10)
			}
			keys = append(keys, raw.FastPKs.Prefix+number)
		}
		raw.RowKeys = slices.Clip(keys)
		if len(raw.RowKeys) == 0 {
			raw.RowKeys = nil
		}
		raw.FastPKs.Prefix, raw.FastPKs.Values, raw.FastPKs.Signed = "", nil, false
		// The two decoders may carry an untagged GTID in either form; compare the text.
		if raw.GTIDSID != "" {
			if want := model.GTIDText(raw.GTIDSID, raw.GTIDGNO); raw.GTID != "" && raw.GTID != want {
				t.Fatalf("compact GTID %q disagrees with text %q", want, raw.GTID)
			} else {
				raw.GTID = want
			}
			raw.GTIDSID, raw.GTIDGNO = "", 0
		}
		events = append(events, raw)
		return nil
	})
	return events, err
}

func oracleError(err error) string {
	var corrupt *CorruptEventError
	var upstream *replication.EventError
	switch {
	case err == nil:
		return ""
	case errors.As(err, &corrupt):
		return fmt.Sprintf("%T at %d: %s", corrupt, corrupt.Offset, corrupt.Cause)
	case errors.As(err, &upstream):
		return fmt.Sprintf("%T at %d", upstream, int64(upstream.Header.LogPos)-int64(upstream.Header.EventSize))
	default:
		return fmt.Sprintf("%T: %s", err, err)
	}
}

func TestFastOracleHostileRows(t *testing.T) {
	for _, offset := range []int{148, 149, 150, 1029, 1034, 1035} {
		for _, mask := range []byte{1, 0xff} {
			for _, fixCRC := range []bool{false, true} {
				t.Run(fmt.Sprintf("offset=%d/mask=%x/fixCRC=%t", offset, mask, fixCRC), func(t *testing.T) {
					assertOracleEvents(t, flipAt(t, offset, mask, fixCRC), "", true)
				})
			}
		}
	}
	t.Run("JSON-self-reference", func(t *testing.T) {
		path := rewriteEvent(t, hostileFixture, 493, func(b []byte) { clear(b[660:664]) })
		assertOracleEvents(t, path, "", true)
	})
	t.Run("truncated-row", func(t *testing.T) {
		const at = 1656
		const fixture = "testdata/mysql-8.0.46-dml-full.binlog"
		data, err := os.ReadFile(fixture)
		if err != nil {
			t.Fatal(err)
		}
		size := int(binary.LittleEndian.Uint32(data[at+eventSizeOffset:]))
		body := data[at+replication.EventHeaderSize : at+size-5]
		assertOracleEvents(t, oracleFrame(t, fixture, at, body), "", true)
	})
}

func TestFastOracleHostilePayloads(t *testing.T) {
	for _, declared := range []uint16{0x100, 0xffff} {
		t.Run(fmt.Sprintf("declared=%d", declared), func(t *testing.T) {
			path := rewriteEvent(t, "testdata/mysql80_transaction_payload.binlog", 509, func(b []byte) {
				const field = 509 + 19 + 5
				b[field] = 0xfc
				binary.LittleEndian.PutUint16(b[field+1:], declared)
			})
			assertOracleEvents(t, path, "", true)
		})
	}
	fields := [][]byte{{0xfb}, {0xff}, {0xfe, 1, 0, 0}, {0xfc, 1}, {0xfd, 1, 0, 0, 0}, make([]byte, 10), nineByteSize(maxPayloadUncompressed + 1), nineByteSize(2 << 30)}
	for _, field := range fields {
		t.Run(fmt.Sprintf("field=%x", field), func(t *testing.T) {
			body := otwPayloadBody(t, field, []byte("x"))
			assertOracleEvents(t, oracleFrame(t, "testdata/mysql80_transaction_payload.binlog", 509, body), "", true)
		})
	}
	for _, n := range []int{1_000, payloadStageLimit/27 + 1} {
		t.Run(fmt.Sprintf("bad-last-event-after-%d", n), func(t *testing.T) {
			frame := append(xidEvents(n), make([]byte, 27)...)
			assertOracleEvents(t, payloadFile(t, frame), "", true)
		})
	}
	t.Run("bomb-and-past-declared-size", func(t *testing.T) {
		const expanded = 128 << 20
		body := otwPayloadBody(t, nineByteSize(expanded), make([]byte, expanded))
		for _, declared := range []uint64{expanded, maxPayloadUncompressed, maxPayloadUncompressed - 1, 1 << 24} {
			copy(body[5:], nineByteSize(declared))
			assertOracleEvents(t, oracleFrame(t, "testdata/mysql80_transaction_payload.binlog", 509, body), "", true)
		}
	})
	t.Run("missing-inner-table-map", func(t *testing.T) {
		const fixture = "testdata/mysql80_transaction_payload.binlog"
		const at, size = 509, 216
		data, err := os.ReadFile(fixture)
		if err != nil {
			t.Fatal(err)
		}
		fdeEnd := binlogMagicSize + int(binary.LittleEndian.Uint32(data[binlogMagicSize+eventSizeOffset:]))
		payload, err := decodePayload(data[at+replication.EventHeaderSize:at+size-4], data[binlogMagicSize:fdeEnd])
		if err != nil {
			t.Fatal(err)
		}
		var frame []byte
		if err := payload.each(func(inner *replication.BinlogEvent) error {
			if inner.Header.EventType != replication.TABLE_MAP_EVENT {
				frame = append(frame, inner.RawData...)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		assertOracleEvents(t, payloadFile(t, frame), "", true)
	})
}

// oracleFrame replaces the event at offset and ends the file there so both
// parsers must report a decoding failure at that same event start.
func oracleFrame(t *testing.T, fixture string, offset int, body []byte) string {
	t.Helper()
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	data = append(data[:offset+replication.EventHeaderSize], body...)
	data = append(data, 0, 0, 0, 0)
	binary.LittleEndian.PutUint32(data[offset+eventSizeOffset:], uint32(len(data)-offset))
	binary.LittleEndian.PutUint32(data[offset+13:], uint32(len(data)))
	binary.LittleEndian.PutUint32(data[len(data)-4:], crc32.ChecksumIEEE(data[offset:len(data)-4]))
	path := filepath.Join(t.TempDir(), "oracle.binlog")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
