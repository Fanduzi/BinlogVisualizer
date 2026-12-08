package binlog

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"
)

func TestPredicateMatching(t *testing.T) {
	for _, tc := range []struct {
		name          string
		filter        RowFilter
		schema, table string
		want          bool
	}{
		{"no filters", RowFilter{}, "shop", "orders", true},
		{"bare table", RowFilter{IncludeTables: []string{"orders"}}, "other", "orders", true},
		{"bare table case", RowFilter{IncludeTables: []string{"Orders"}}, "shop", "orders", false},
		{"qualified table", RowFilter{IncludeTables: []string{" `shop` . `orders` "}}, "shop", "orders", true},
		{"qualified schema case", RowFilter{IncludeTables: []string{"Shop.orders"}}, "shop", "orders", false},
		{"dotted bare table", RowFilter{IncludeTables: []string{" `a.b.c` "}}, "shop", "a.b.c", true},
		{"empty qualifier", RowFilter{IncludeTables: []string{".orders"}}, "shop", ".orders", true},
		{"empty selectors", RowFilter{IncludeTables: []string{"", " `` "}}, "shop", "orders", true},
		{"schema case", RowFilter{IncludeSchemas: []string{"Shop"}}, "shop", "orders", false},
		{"schema literal", RowFilter{IncludeSchemas: []string{"`shop`"}}, "shop", "orders", false},
		{"schema exclude wins", RowFilter{ExcludeSchemas: []string{"shop"}, IncludeTables: []string{"orders"}}, "shop", "orders", false},
		{"table exclude wins", RowFilter{ExcludeTables: []string{"shop.orders"}, IncludeTables: []string{"orders"}}, "shop", "orders", false},
		{"table exclude case", RowFilter{ExcludeTables: []string{"Orders"}}, "shop", "orders", true},
		{"schema and table", RowFilter{IncludeSchemas: []string{"shop"}, IncludeTables: []string{"orders"}}, "shop", "users", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.filter.Matches(tc.schema, tc.table); got != tc.want {
				t.Fatalf("Matches(%q, %q) = %t, want %t", tc.schema, tc.table, got, tc.want)
			}
			if active := tc.filter.Active(); active != (tc.name != "no filters") {
				t.Fatalf("Active() = %t", active)
			}
		})
	}
}

func TestPredicateEmitsExactEventsWithoutExcludedCells(t *testing.T) {
	const path = "testdata/mysql-8.4.11-wide-full.binlog"
	p := &parser{captureRows: true, captureFlash: true, captureRedo: true}
	var want, got []RawEvent
	if err := p.ParseFiles([]string{path}, func(raw RawEvent) error {
		want = append(want, raw)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	p.SetRowFilter(RowFilter{IncludeTables: []string{"shop.heap"}})
	if err := p.ParseFiles([]string{path}, func(raw RawEvent) error {
		got = append(got, raw)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("pushdown emitted %d events, want %d", len(got), len(want))
	}
	skipped := map[string]bool{}
	for i, raw := range want {
		if raw.Table == "wide" && raw.RowCount > 0 {
			skipped[raw.EventType] = true
			raw.RowImages, raw.FlashRows, raw.RedoRows, raw.RowKeys = nil, nil, nil, nil
			raw.RowImagesOmitted = 0
		}
		if !reflect.DeepEqual(got[i], raw) {
			t.Fatalf("event %d (%s %s) differs\npushdown: %+v\nexpected: %+v", i, raw.EventType, raw.Table, got[i], raw)
		}
	}
	if len(skipped) != 3 {
		t.Fatalf("want excluded INSERT, UPDATE and DELETE, saw %v", skipped)
	}
}

func TestPredicateExcludedRowsBypassDecoder(t *testing.T) {
	const path = "testdata/mysql-8.4.11-wide-full.binlog"
	bp := replication.NewBinlogParser()
	decoded, scanned := 0, 0
	bp.SetRowsEventDecodeFunc(func(re *replication.RowsEvent, body []byte) error {
		if _, err := re.DecodeHeader(body); err != nil {
			return err
		}
		if string(re.Table.Table) != "heap" {
			t.Fatalf("excluded table %q reached the row decoder", re.Table.Table)
		}
		decoded++
		return re.Decode(body)
	})
	consumed := int64(binlogMagicSize)
	filter := &rowCaptureFilter{RowFilter: RowFilter{IncludeTables: []string{"heap"}}}
	filter.emit = func(header replication.EventHeader, raw *RawEvent) error {
		consumed += int64(header.EventSize)
		scanned += raw.RowCount
		return nil
	}
	r := &eventReader{bp: bp, path: path, consumed: &consumed, fault: &rowsFault{}, rowFilter: filter}
	if err := r.readFile(0, func(event *replication.BinlogEvent) error {
		consumed += int64(event.Header.EventSize)
		return nil
	}); err != nil || decoded != 1 || scanned != 3 {
		t.Fatalf("decoded %d and scanned %d, want 1 and 3: %v", decoded, scanned, err)
	}
}

func TestPredicateStatementEndExpiresTableMap(t *testing.T) {
	data, err := os.ReadFile("testdata/mysql-8.4.11-wide-full.binlog")
	if err != nil {
		t.Fatal(err)
	}
	// Repeat the first UPDATE after its STMT_END_F without a fresh TABLE_MAP.
	const start, end = 923, 1141
	data = append(data[:end], data[start:end]...)
	frame := data[end:]
	binary.LittleEndian.PutUint32(frame[13:], uint32(len(data)))
	footer := len(frame) - replication.BinlogChecksumLength
	binary.LittleEndian.PutUint32(frame[footer:], crc32.ChecksumIEEE(frame[:footer]))
	path := filepath.Join(t.TempDir(), "duplicate-row.binlog")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	p := &parser{captureFlash: true}
	p.SetRowFilter(RowFilter{IncludeTables: []string{"heap"}})
	updates := 0
	if err := p.ParseFiles([]string{path}, func(raw RawEvent) error {
		if raw.EventType == kindUpdateRows {
			updates++
		}
		return nil
	}); err != nil || updates != 1 {
		t.Fatalf("emitted %d updates, want only the update with an active table map: %v", updates, err)
	}
}

func TestPredicateStillRejectsCorruptExcludedRows(t *testing.T) {
	invalidJSON := rewriteEvent(t, hostileFixture, 493, func(data []byte) {
		for i := 660; i < 664; i++ {
			data[i] = 0xff
		}
	})
	for _, tc := range []struct {
		path, cause string
	}{
		{flipAt(t, 660, 1, false), "CRC32 checksum mismatch"},
		{invalidJSON, "JSON value:"},
	} {
		p := &parser{captureFlash: true}
		parse := func() error {
			return p.ParseFiles([]string{tc.path}, func(raw RawEvent) error {
				if raw.PositionStart >= 493 {
					t.Fatalf("emitted corrupt row or following event: %+v", raw)
				}
				return nil
			})
		}
		want := parse()
		p.SetRowFilter(RowFilter{IncludeTables: []string{"other_table"}})
		got := parse()
		var corrupt *CorruptEventError
		if !errors.As(got, &corrupt) || corrupt.Offset != 493 || !strings.Contains(corrupt.Cause, tc.cause) || !reflect.DeepEqual(got, want) {
			t.Fatalf("pushdown error %v, legacy %v, want identical %s at 493", got, want, tc.cause)
		}
	}
}

func TestPredicateKeepsCompressedPayloadDecoding(t *testing.T) {
	const path = "testdata/mysql80_transaction_payload.binlog"
	p := &parser{captureRedo: true}
	p.SetRowFilter(RowFilter{IncludeTables: []string{"other_table"}})
	rows := 0
	err := p.ParseFiles([]string{path}, func(raw RawEvent) error {
		if raw.RowCount > 0 {
			if len(raw.RedoRows) != raw.RowCount {
				t.Fatalf("payload row capture: %+v", raw)
			}
			rows += raw.RowCount
		}
		return nil
	})
	if err != nil || rows == 0 {
		t.Fatalf("payload rows: %d, error %v", rows, err)
	}
}
