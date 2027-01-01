// Package binlog verifies transaction-payload expand and related physical-kind mapping.
package binlog

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/klauspost/compress/zstd"
)

func TestExpandTransactionPayloadUsesWrapperSpanNotUncompressedLogPos(t *testing.T) {
	raws, ok := expandTransactionPayload(decodedPayloadWrapper(), "mysql-bin.000001", "8.0.36", map[uint64]cachedTableName{}, nil, nil)
	if !ok {
		t.Fatal("expected successful expand")
	}
	const wrapperStart, wrapperEnd, wrapperBytes int64 = 220, 400, 180
	var payloadBytes int64
	for i, raw := range raws {
		if raw.PositionStart != wrapperStart || raw.PositionEnd != wrapperEnd {
			t.Fatalf("inner[%d] span [%d,%d), want wrapper [%d,%d) not uncompressed LogPos", i, raw.PositionStart, raw.PositionEnd, wrapperStart, wrapperEnd)
		}
		payloadBytes += raw.BinlogBytes
	}
	if payloadBytes != wrapperBytes {
		t.Fatalf("expanded BinlogBytes sum=%d, want wrapper size %d once", payloadBytes, wrapperBytes)
	}
}

func TestExpandTransactionPayloadEmitsInnerKindsNotWrapper(t *testing.T) {
	raws, ok := expandTransactionPayload(decodedPayloadWrapper(), "mysql-bin.000001", "8.0.36", map[uint64]cachedTableName{}, nil, nil)
	if !ok {
		t.Fatal("expected successful expand")
	}
	want := []string{kindQuery, kindTableMap, kindWriteRows, kindUpdateRows, kindDeleteRows, kindXID}
	if len(raws) != len(want) {
		t.Fatalf("expanded events=%d, want %d kinds %v", len(raws), len(want), eventTypes(raws))
	}
	for i, kind := range want {
		if raws[i].EventType != kind {
			t.Fatalf("inner[%d] kind=%q, want %q (got %v)", i, raws[i].EventType, kind, eventTypes(raws))
		}
		if raws[i].BinlogPath != "mysql-bin.000001" {
			t.Fatalf("inner[%d] path=%q, want wrapper path", i, raws[i].BinlogPath)
		}
	}
}

func TestExpandTransactionPayloadInnerRowsNormalizeAsUnwrapped(t *testing.T) {
	raws, ok := expandTransactionPayload(decodedPayloadWrapper(), "mysql-bin.000001", "8.0.36", map[uint64]cachedTableName{}, nil, nil)
	if !ok {
		t.Fatal("expected successful expand")
	}
	inserts, updates, deletes := countNormalizedRowOps(t, raws)
	if inserts != 1 || updates != 1 || deletes != 1 {
		t.Fatalf("inner operations INSERT/UPDATE/DELETE=%d/%d/%d, want 1/1/1", inserts, updates, deletes)
	}
}

func TestSuccessfulPayloadExpandDoesNotIncrementUnmappedEvents(t *testing.T) {
	raws, ok := expandTransactionPayload(decodedPayloadWrapper(), "mysql-bin.000001", "8.0.36", nil, nil, nil)
	if !ok {
		t.Fatal("expected successful expand")
	}
	var observer FormatObserver
	for _, raw := range raws {
		observer.Observe(raw)
	}
	if observer.UnmappedEvents != 0 {
		t.Fatalf("UnmappedEvents=%d after successful expand, want 0", observer.UnmappedEvents)
	}
	if observer.RowImageEvents != 3 {
		t.Fatalf("RowImageEvents=%d, want 3 inner ROW images", observer.RowImageEvents)
	}
}

func TestFailedPayloadExpandLeavesWrapperUnmapped(t *testing.T) {
	ev := &replication.BinlogEvent{
		Header: &replication.EventHeader{EventType: replication.TRANSACTION_PAYLOAD_EVENT, EventSize: 40, LogPos: 120},
		Event:  &replication.TransactionPayloadEvent{},
	}
	raws, ok := expandTransactionPayload(ev, "mysql-bin.000001", "8.0.36", nil, nil, nil)
	if ok {
		t.Fatalf("empty payload must not count as a successful expand, got %v", eventTypes(raws))
	}
	raw := rawEventFromHeader(ev.Header, "mysql-bin.000001", "8.0.36")
	var observer FormatObserver
	observer.Observe(raw)
	if raw.EventType != "" {
		t.Fatalf("failed expand wrapper kind=%q, want empty unmapped", raw.EventType)
	}
	if observer.UnmappedEvents != 1 {
		t.Fatalf("UnmappedEvents=%d after failed expand, want 1", observer.UnmappedEvents)
	}
}

func TestParseFilesExpandsMySQL80CompressedTransactionPayload(t *testing.T) {
	fixture := filepath.Join("testdata", "mysql80_transaction_payload.binlog")
	var raws []RawEvent
	var observer FormatObserver
	if err := NewParser().ParseFiles([]string{fixture}, func(raw RawEvent) error {
		observer.Observe(raw)
		raws = append(raws, raw)
		return nil
	}); err != nil {
		t.Fatalf("ParseFiles: %v", err)
	}

	kinds := map[string]int{}
	for _, raw := range raws {
		kinds[raw.EventType]++
	}
	inserts, updates, deletes := countNormalizedRowOps(t, raws)
	if kinds[kindWriteRows] < 1 || kinds[kindUpdateRows] < 1 || kinds[kindDeleteRows] < 1 {
		t.Fatalf("ParseFiles missing expanded ROW images: %v", kinds)
	}
	if inserts != 1 || updates != 1 || deletes != 1 {
		t.Fatalf("inner operations INSERT/UPDATE/DELETE=%d/%d/%d, want 1/1/1", inserts, updates, deletes)
	}
	if kinds[""] != 2 {
		t.Fatalf("unmapped kinds=%d (%v), want Previous GTIDs and Rotate only so the wrapper did not leak", kinds[""], kinds)
	}
	if observer.UnmappedEvents != 2 {
		t.Fatalf("UnmappedEvents=%d, want 2 after successful expand", observer.UnmappedEvents)
	}
	if observer.RowImageEvents != 3 {
		t.Fatalf("RowImageEvents=%d, want 3 inner ROW images", observer.RowImageEvents)
	}
}

// On-disk TRANSACTION_PAYLOAD header in testdata/mysql80_transaction_payload.binlog
// (LogPos 725, EventSize 216), not expanded inner LogPos.
const (
	mysql80CompressedPayloadWrapperStart = 509
	mysql80CompressedPayloadWrapperEnd   = 725
	mysql80CompressedPayloadWrapperBytes = 216
)

func TestParseFilesCompressedPayloadInnersUseWrapperFileSpanOnce(t *testing.T) {
	fixture := filepath.Join("testdata", "mysql80_transaction_payload.binlog")
	start, end, size := compressedPayloadWrapperHeaderSpan(t, fixture)
	if start != mysql80CompressedPayloadWrapperStart || end != mysql80CompressedPayloadWrapperEnd || size != mysql80CompressedPayloadWrapperBytes {
		t.Fatalf("fixture wrapper header [%d,%d) bytes=%d, want [%d,%d) bytes=%d", start, end, size, mysql80CompressedPayloadWrapperStart, mysql80CompressedPayloadWrapperEnd, mysql80CompressedPayloadWrapperBytes)
	}
	var raws []RawEvent
	if err := NewParser().ParseFiles([]string{fixture}, func(raw RawEvent) error {
		raws = append(raws, raw)
		return nil
	}); err != nil {
		t.Fatalf("ParseFiles: %v", err)
	}

	var payload []RawEvent
	var payloadBytes int64
	for _, raw := range raws {
		if raw.EventType == kindGTID || raw.EventType == kindFormatDescription || raw.EventType == "" {
			continue
		}
		if raw.PositionStart == mysql80CompressedPayloadWrapperStart && raw.PositionEnd == mysql80CompressedPayloadWrapperEnd {
			payload = append(payload, raw)
			payloadBytes += raw.BinlogBytes
		}
	}
	if len(payload) < 4 {
		t.Fatalf("expanded payload events=%d, want BEGIN plus ROW images plus XID on the wrapper span", len(payload))
	}
	inserts, updates, deletes := countNormalizedRowOps(t, payload)
	if inserts != 1 || updates != 1 || deletes != 1 {
		t.Fatalf("inner operations INSERT/UPDATE/DELETE=%d/%d/%d, want 1/1/1", inserts, updates, deletes)
	}
	if payloadBytes != mysql80CompressedPayloadWrapperBytes {
		t.Fatalf("expanded payload BinlogBytes sum=%d, want wrapper size %d once (not %d times %d inners)", payloadBytes, mysql80CompressedPayloadWrapperBytes, mysql80CompressedPayloadWrapperBytes, len(payload))
	}
	for i, raw := range payload {
		if raw.PositionStart != mysql80CompressedPayloadWrapperStart || raw.PositionEnd != mysql80CompressedPayloadWrapperEnd {
			t.Fatalf("inner[%d] span [%d,%d), want wrapper [%d,%d)", i, raw.PositionStart, raw.PositionEnd, mysql80CompressedPayloadWrapperStart, mysql80CompressedPayloadWrapperEnd)
		}
		if raw.BinlogBytes != 0 && raw.BinlogBytes != mysql80CompressedPayloadWrapperBytes {
			t.Fatalf("inner[%d] BinlogBytes=%d, want 0 or wrapper size %d", i, raw.BinlogBytes, mysql80CompressedPayloadWrapperBytes)
		}
	}
}

func compressedPayloadWrapperHeaderSpan(t *testing.T, path string) (start, end, size int64) {
	t.Helper()
	bp := replication.NewBinlogParser()
	var found bool
	if err := bp.ParseFile(path, 0, func(ev *replication.BinlogEvent) error {
		if ev == nil || ev.Header == nil || ev.Header.EventType != replication.TRANSACTION_PAYLOAD_EVENT {
			return nil
		}
		end = int64(ev.Header.LogPos)
		size = int64(ev.Header.EventSize)
		start = end - size
		found = true
		return nil
	}); err != nil {
		t.Fatalf("read wrapper header: %v", err)
	}
	if !found {
		t.Fatal("fixture missing TRANSACTION_PAYLOAD_EVENT header")
	}
	return start, end, size
}

func TestExpandTransactionPayloadTimestampsAreUTC(t *testing.T) {
	prev := payloadTimestampLocation
	t.Cleanup(func() { payloadTimestampLocation = prev })
	newYork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	const layout = "2006-01-02 15:04:05.000000"
	utc := time.Date(2026, 10, 6, 14, 5, 1, 500000000, time.UTC)
	cases := []struct {
		name string
		loc  *time.Location
	}{
		{name: "shanghai", loc: time.FixedZone("UTC+8", 8*3600)},
		{name: "new york", loc: newYork},
		{name: "utc", loc: time.UTC},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payloadTimestampLocation = tc.loc
			localTS := utc.In(tc.loc).Format(layout)
			raws, ok := expandTransactionPayload(timestampPayload(localTS), "mysql-bin.000001", "8.0.36", nil, nil, nil, true)
			if !ok || len(raws) != 1 || len(raws[0].RowImages) != 2 {
				t.Fatalf("expand = %d events, ok=%v", len(raws), ok)
			}
			first := raws[0].RowImages[0]
			if first.After[0].Text != "2026-10-06 14:05:01.123456" {
				t.Fatalf("DATETIME = %q", first.After[0].Text)
			}
			if first.After[1].Text != utc.Format(layout) {
				t.Fatalf("TIMESTAMP %q in %s stayed %q", localTS, tc.loc, first.After[1].Text)
			}
			if raws[0].RowImages[1].After[1].Text != "0000-00-00 00:00:00.000000" {
				t.Fatalf("zero TIMESTAMP = %q", raws[0].RowImages[1].After[1].Text)
			}
		})
	}
}

func timestampPayload(localTS string) *replication.BinlogEvent {
	table := &replication.TableMapEvent{
		TableID:     7,
		Schema:      []byte("shop"),
		Table:       []byte("orders"),
		ColumnCount: 2,
		ColumnName:  [][]byte{[]byte("created_at"), []byte("updated_at")},
		ColumnType:  []byte{mysql.MYSQL_TYPE_DATETIME2, mysql.MYSQL_TYPE_TIMESTAMP2},
	}
	return &replication.BinlogEvent{
		Header: &replication.EventHeader{
			Timestamp: 1,
			EventType: replication.TRANSACTION_PAYLOAD_EVENT,
			EventSize: 100,
			LogPos:    200,
		},
		Event: &replication.TransactionPayloadEvent{
			Events: []*replication.BinlogEvent{{
				Header: &replication.EventHeader{EventType: replication.WRITE_ROWS_EVENTv2, Timestamp: 1, EventSize: 40, LogPos: 80},
				Event: &replication.RowsEvent{
					TableID:     7,
					Table:       table,
					ColumnCount: 2,
					Rows: [][]any{
						{"2026-10-06 14:05:01.123456", localTS},
						{"2026-10-06 14:00:01.000000", "0000-00-00 00:00:00.000000"},
					},
				},
			}},
		},
	}
}

func decodedPayloadWrapper() *replication.BinlogEvent {
	return &replication.BinlogEvent{
		Header: &replication.EventHeader{
			Timestamp: 1,
			EventType: replication.TRANSACTION_PAYLOAD_EVENT,
			ServerID:  1,
			EventSize: 180,
			LogPos:    400,
		},
		Event: &replication.TransactionPayloadEvent{
			Events: []*replication.BinlogEvent{
				{
					Header: &replication.EventHeader{EventType: replication.QUERY_EVENT, EventSize: 40, LogPos: 80},
					Event:  &replication.QueryEvent{Query: []byte("BEGIN")},
				},
				{
					Header: &replication.EventHeader{EventType: replication.TABLE_MAP_EVENT, EventSize: 30, LogPos: 110},
					Event:  &replication.TableMapEvent{TableID: 42, Schema: []byte("shop"), Table: []byte("orders")},
				},
				{
					Header: &replication.EventHeader{EventType: replication.WRITE_ROWS_EVENTv2, EventSize: 40, LogPos: 150},
					Event:  &replication.RowsEvent{TableID: 42, Rows: [][]any{{1, "alice"}}},
				},
				{
					Header: &replication.EventHeader{EventType: replication.UPDATE_ROWS_EVENTv2, EventSize: 50, LogPos: 200},
					Event:  &replication.RowsEvent{TableID: 42, Rows: [][]any{{1, "alice"}, {1, "alice_updated"}}},
				},
				{
					Header: &replication.EventHeader{EventType: replication.DELETE_ROWS_EVENTv2, EventSize: 40, LogPos: 240},
					Event:  &replication.RowsEvent{TableID: 42, Rows: [][]any{{1, "alice_updated"}}},
				},
				{
					Header: &replication.EventHeader{EventType: replication.XID_EVENT, EventSize: 20, LogPos: 260},
					Event:  &replication.XIDEvent{XID: 9},
				},
			},
		},
	}
}

func eventTypes(raws []RawEvent) []string {
	kinds := make([]string, len(raws))
	for i, raw := range raws {
		kinds[i] = raw.EventType
	}
	return kinds
}

func countNormalizedRowOps(t *testing.T, raws []RawEvent) (inserts, updates, deletes int) {
	t.Helper()
	for _, raw := range raws {
		ev, err := testNormalizeRawEvent(raw)
		if err != nil {
			t.Fatalf("normalize %s: %v", raw.EventType, err)
		}
		if ev == nil {
			continue
		}
		switch ev.Operation {
		case "INSERT":
			inserts += ev.RowCount
		case "UPDATE":
			updates += ev.RowCount
		case "DELETE":
			deletes += ev.RowCount
		}
	}
	return inserts, updates, deletes
}

func TestCompressedPayloadTimestampDSTFallback(t *testing.T) {
	path := buildDSTPayloadBinlog(t)
	for _, tz := range []string{"UTC", "America/New_York"} {
		t.Run(tz, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestCompressedPayloadTimestampDSTFallbackChild$")
			cmd.Env = append(os.Environ(),
				"BINLOGVIZ_DST_CHILD_PATH="+path,
				"TZ="+tz,
			)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("TZ=%s failed: %v\n%s", tz, err, out)
			}
		})
	}
}

func TestCompressedPayloadTimestampDSTFallbackChild(t *testing.T) {
	path := os.Getenv("BINLOGVIZ_DST_CHILD_PATH")
	if path == "" {
		t.Skip("helper invoked by TestCompressedPayloadTimestampDSTFallback")
	}
	p := NewParser()
	p.(RowImageParser).SetCaptureRowImages(true)
	var timestamps []string
	if err := p.ParseFiles([]string{path}, func(raw RawEvent) error {
		for _, img := range raw.RowImages {
			if len(img.After) >= 2 {
				timestamps = append(timestamps, img.After[1].Text)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ParseFiles: %v", err)
	}
	want := []string{"2026-11-01 05:30:00", "2026-11-01 06:30:00"}
	if len(timestamps) != len(want) || timestamps[0] != want[0] || timestamps[1] != want[1] {
		t.Fatalf("TZ=%s timestamps = %v, want %v", os.Getenv("TZ"), timestamps, want)
	}
}

func buildDSTPayloadBinlog(t *testing.T) string {
	t.Helper()
	src := filepath.Join("testdata", "mysql80_transaction_payload.binlog")
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	fdeLen := int(binary.LittleEndian.Uint32(data[4+eventSizeOffset:]))
	fde := append([]byte(nil), data[4:4+fdeLen]...)

	// Build TABLE_MAP_EVENT: (INT, TIMESTAMP2(0)) with table_id=100.
	tmBody := make([]byte, 0, 64)
	tmBody = append(tmBody, 100, 0, 0, 0, 0, 0) // 6-byte table_id
	tmBody = append(tmBody, 0, 0)               // flags
	tmBody = append(tmBody, byte(len("shop")))
	tmBody = append(tmBody, "shop"...)
	tmBody = append(tmBody, 0)
	tmBody = append(tmBody, byte(len("dst_events")))
	tmBody = append(tmBody, "dst_events"...)
	tmBody = append(tmBody, 0)
	tmBody = append(tmBody, 2) // column count
	tmBody = append(tmBody, mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_TIMESTAMP2)
	tmBody = append(tmBody, 1, 0) // metadata length=1, fsp=0
	tmBody = append(tmBody, 0x00) // null bitmap
	tmFrame := makeUnchecksummedEvent(1793514600, replication.TABLE_MAP_EVENT, tmBody)

	// Build WRITE_ROWS_EVENTv2 with two distinct UTC instants that share
	// wall clock 2026-11-01 01:30:00 in America/New_York:
	// 2026-11-01 05:30:00Z (EDT) and 2026-11-01 06:30:00Z (EST).
	t1 := uint32(time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC).Unix())
	t2 := uint32(time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC).Unix())
	wrBody := make([]byte, 0, 64)
	wrBody = append(wrBody, 100, 0, 0, 0, 0, 0) // table_id
	wrBody = append(wrBody, 1, 0)               // STMT_END_F
	wrBody = append(wrBody, 2, 0)               // extra_data_length=2
	wrBody = append(wrBody, 2)                  // column count
	wrBody = append(wrBody, 0x03)               // present bitmap
	wrBody = append(wrBody, 0x00)               // row 1 null bitmap
	wrBody = binary.LittleEndian.AppendUint32(wrBody, 1)
	wrBody = binary.BigEndian.AppendUint32(wrBody, t1)
	wrBody = append(wrBody, 0x00) // row 2 null bitmap
	wrBody = binary.LittleEndian.AppendUint32(wrBody, 2)
	wrBody = binary.BigEndian.AppendUint32(wrBody, t2)
	wrFrame := makeUnchecksummedEvent(t2, replication.WRITE_ROWS_EVENTv2, wrBody)

	plain := append(tmFrame, wrFrame...)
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
	binary.LittleEndian.PutUint32(header[0:4], t2)
	header[4] = byte(replication.TRANSACTION_PAYLOAD_EVENT)
	binary.LittleEndian.PutUint32(header[5:9], 1)
	eventSize := replication.EventHeaderSize + len(payload) + replication.BinlogChecksumLength
	binary.LittleEndian.PutUint32(header[9:13], uint32(eventSize))
	binary.LittleEndian.PutUint32(header[13:17], uint32(4+len(fde)+eventSize))
	event := append(header, payload...)
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], crc32.ChecksumIEEE(event))
	event = append(event, crc[:]...)

	out := append(append([]byte{}, replication.BinLogFileHeader...), fde...)
	out = append(out, event...)
	path := filepath.Join(t.TempDir(), "dst-payload.binlog")
	if err := os.WriteFile(path, out, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func makeUnchecksummedEvent(ts uint32, kind replication.EventType, body []byte) []byte {
	header := make([]byte, replication.EventHeaderSize)
	binary.LittleEndian.PutUint32(header[0:4], ts)
	header[4] = byte(kind)
	binary.LittleEndian.PutUint32(header[5:9], 1)
	binary.LittleEndian.PutUint32(header[9:13], uint32(replication.EventHeaderSize+len(body)))
	return append(header, body...)
}
