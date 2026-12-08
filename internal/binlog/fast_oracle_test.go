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
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"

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
	legacy, wantErr := collectOracleEvents(NewLegacyParserForTest(), path, schema)
	fast, gotErr := collectOracleEvents(NewParser(), path, schema)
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

func collectOracleEvents(p Parser, path, schema string) ([]RawEvent, error) {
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
