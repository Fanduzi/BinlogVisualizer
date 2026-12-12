package analyzer

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/model"
)

func TestHotRowCountsDistinctTransactionsAndSkipsUnknownKeys(t *testing.T) {
	agg := newHotRowAggregator(8)
	base := time.Date(2026, 10, 6, 14, 0, 1, 0, time.UTC)
	touch := func(op, key, txn string, at time.Time, gtid string, pos int64) {
		agg.Consume(evPtr(model.NormalizedEvent{
			Timestamp:    at,
			Schema:       "shop",
			Table:        "counters",
			Operation:    op,
			KeyStatus:    model.KeyStatusHasPK,
			RowKeys:      []string{key},
			TxnKey:       txn,
			TxnGTID:      gtid,
			TxnStartPath: "mysql-bin.000001",
			TxnStartPos:  pos,
		}))
	}
	touch("UPDATE", "id=7", "t1", base, "sid:1", 100)
	touch("UPDATE", "id=7", "t1", base, "sid:1", 100)
	touch("UPDATE", "id=7", "t2", base.Add(time.Second), "sid:2", 200)
	touch("INSERT", "id=4", "t3", base.Add(2*time.Second), "sid:3", 300)
	touch("DELETE", "id=9", "t4", base.Add(3*time.Second), "sid:4", 400)
	agg.Consume(evPtr(model.NormalizedEvent{
		Schema: "shop", Table: "heap", Operation: "UPDATE",
		KeyStatus: model.KeyStatusNoPK, RowKeys: []string{"id=1"}, RowCount: 12,
	}))
	agg.Consume(evPtr(model.NormalizedEvent{
		Schema: "shop", Table: "orders", Operation: "UPDATE",
		KeyStatus: model.KeyStatusUnknown, RowKeys: []string{"@1=1"},
	}))

	report := agg.Snapshot()
	if len(report.Rows) != 2 || report.Rows[0].PrimaryKey != "id=7" || report.Rows[0].Touches != 3 || report.Rows[0].Transactions != 2 {
		t.Fatalf("ranking=%+v", report.Rows)
	}
	if report.Rows[0].FirstGTID != "sid:1" || report.Rows[0].FirstPos != 100 || report.Rows[0].LastGTID != "sid:2" || report.Rows[0].LastPos != 200 {
		t.Fatalf("span=%+v", report.Rows[0])
	}
	if report.Rows[0].FirstTime != base || report.Rows[0].LastTime != base.Add(time.Second) {
		t.Fatalf("times=%s %s", report.Rows[0].FirstTime, report.Rows[0].LastTime)
	}
	if report.Rows[1].PrimaryKey != "id=9" || report.Rows[1].Touches != 1 {
		t.Fatalf("delete=%+v", report.Rows[1])
	}
	if len(report.Unavailable) != 1 || report.Unavailable[0].Table != "orders" || report.Unavailable[0].Reason != model.HotRowReasonMetadata {
		t.Fatalf("gaps=%+v", report.Unavailable)
	}
	for _, row := range report.Rows {
		if row.Table == "heap" || row.PrimaryKey == "@1=1" || row.PrimaryKey == "id=4" {
			t.Fatalf("ranked a non-key or insert: %+v", row)
		}
	}
}

func TestHotRowTrackLimitStaysBounded(t *testing.T) {
	const limit = 2
	agg := newHotRowAggregator(limit)
	base := time.Date(2026, 10, 6, 14, 0, 0, 0, time.UTC)
	for i := 0; i < 10; i++ {
		agg.Consume(evPtr(hotEvent("id=7", fmt.Sprintf("hot-%d", i), base.Add(time.Duration(i)*time.Second), int64(1000+i))))
	}
	for i := 0; i < 3; i++ {
		agg.Consume(evPtr(hotEvent(fmt.Sprintf("id=%d", 100+i), fmt.Sprintf("cold-%d", i), base, int64(2000+i))))
	}
	report := agg.Snapshot()
	if !report.Overflow || report.TrackLimit != limit || len(report.Rows) != limit {
		t.Fatalf("bound=%+v rows=%d", report.Overflow, len(report.Rows))
	}
	if report.Rows[0].PrimaryKey != "id=7" || report.Rows[0].Touches != 10 || report.Rows[0].Approximate || report.Rows[0].Transactions != 10 {
		t.Fatalf("exact hot row=%+v", report.Rows[0])
	}
	foundApprox := false
	for _, row := range report.Rows {
		if row.Approximate {
			foundApprox = true
		}
	}
	if !foundApprox {
		t.Fatal("expected the replaced key to be marked approximate")
	}
}

func TestFastHotRowsMatchLegacyAcrossEvictions(t *testing.T) {
	fast, legacy := newHotRowAggregator(3), newHotRowAggregator(3)
	at := time.Unix(300, 0)
	steps := []struct {
		text, prefix string
		value        uint64
		missing      bool
		signed       bool
		schema       bool
	}{
		{text: "", prefix: "id=", missing: true, schema: true},
		{text: "id=2", prefix: "id=", value: 2, schema: true},
		{text: "id=10", prefix: "id=", value: 10},
		{text: "id=-1", prefix: "id=", value: ^uint64(0), signed: true},
		{text: "id=18446744073709551615", prefix: "id=", value: ^uint64(0)},
		{text: "id=2"},
		{text: "id=2", prefix: "id=", value: 2, signed: true},
		{text: "id=NULL"},
		{text: "id=02"},
		{text: "id=1=2", prefix: "id=1=", value: 2},
	}
	for i, step := range steps {
		ev := hotEvent(step.text, fmt.Sprint(i), at, int64(i))
		ev.RowKeysFromSchema = step.schema
		if step.schema {
			ev.KeyStatus = model.KeyStatusUnknown
		}
		legacy.Consume(&ev)
		if step.prefix != "" {
			ev.RowKeys = nil
			ev.FastPKs = model.IntegerRowKeys{Prefix: step.prefix, Signed: step.signed}
			if !step.missing {
				ev.FastPKs.Values = []uint64{step.value}
			}
		}
		fast.Consume(&ev)
		if got, want := fast.Snapshot(), legacy.Snapshot(); !reflect.DeepEqual(got, want) {
			t.Fatalf("step %d %q\ncompact: %+v\nlegacy: %+v", i, step.text, got, want)
		}
	}
}

func TestFastHotRowsUseTextOrderForTies(t *testing.T) {
	agg := newHotRowAggregator(2)
	for _, value := range []uint64{2, 10, 3} {
		ev := hotEvent("", "txn", time.Time{}, int64(value))
		ev.RowKeys = nil
		ev.FastPKs = model.IntegerRowKeys{Prefix: "id=", Values: []uint64{value}}
		agg.Consume(&ev)
	}
	rows := agg.Snapshot().Rows
	if len(rows) != 2 || rows[0].PrimaryKey != "id=3" || !rows[0].Approximate || rows[1].PrimaryKey != "id=2" {
		t.Fatalf("lexical tie must evict id=10 before id=2: %+v", rows)
	}
}

func hotEvent(pk, txn string, at time.Time, pos int64) model.NormalizedEvent {
	return model.NormalizedEvent{
		Timestamp:    at,
		Schema:       "shop",
		Table:        "counters",
		Operation:    "UPDATE",
		KeyStatus:    model.KeyStatusHasPK,
		RowKeys:      []string{pk},
		TxnKey:       txn,
		TxnGTID:      txn,
		TxnStartPath: "mysql-bin.000001",
		TxnStartPos:  pos,
	}
}

func TestHotRowPreservesDistinctLongKeysAndTruncatesOnSnapshot(t *testing.T) {
	prefix := strings.Repeat("a", model.MaxRowValueBytes)
	agg := newHotRowAggregator(HotRowTrackLimit)
	base := time.Date(2026, 10, 6, 14, 0, 1, 0, time.UTC)

	k1 := "wh=1, sku=" + prefix + "b"
	k2 := "wh=1, sku=" + prefix + "d"
	ev1 := hotEvent(k1, "txn-1", base, 100)
	ev2 := hotEvent(k2, "txn-1", base.Add(time.Second), 200)
	agg.Consume(&ev1)
	agg.Consume(&ev2)

	report := agg.Snapshot()
	if len(report.Rows) != 2 {
		t.Fatalf("long keys collapsed into %d row(s): %+v", len(report.Rows), report.Rows)
	}
	wantDisplay := "wh=1, sku=" + prefix + model.TruncationMarker(model.MaxRowValueBytes, model.MaxRowValueBytes+1)
	for i, row := range report.Rows {
		if row.Touches != 1 || row.Transactions != 1 {
			t.Fatalf("row[%d] touches=%d txns=%d, want 1/1", i, row.Touches, row.Transactions)
		}
		if row.PrimaryKey != wantDisplay {
			t.Fatalf("row[%d] PrimaryKey = %q, want %q", i, row.PrimaryKey, wantDisplay)
		}
	}

	// Composite (long text, integer) key where hotTextKey splits the trailing integer
	// and a >64-byte BLOB key must also truncate cleanly on Snapshot.
	agg2 := newHotRowAggregator(HotRowTrackLimit)
	comp := hotEvent("sku="+prefix+"x, wh=7", "txn-2", base, 300)
	blobHex := strings.Repeat("ab", model.MaxRowValueBytes+2)
	blobEv := hotEvent(fmt.Sprintf("id=0x%s (%d bytes)", blobHex, model.MaxRowValueBytes+2), "txn-2", base, 400)
	agg2.Consume(&comp)
	agg2.Consume(&blobEv)
	rows2 := agg2.Snapshot().Rows
	if len(rows2) != 2 {
		t.Fatalf("got %d rows, want 2", len(rows2))
	}
	wantBlob := "id=0x" + strings.Repeat("ab", model.MaxRowValueBytes) + model.TruncationMarker(model.MaxRowValueBytes, model.MaxRowValueBytes+2)
	wantComp := "sku=" + prefix + model.TruncationMarker(model.MaxRowValueBytes, model.MaxRowValueBytes+1) + ", wh=7"
	gotSet := map[string]bool{rows2[0].PrimaryKey: true, rows2[1].PrimaryKey: true}
	if !gotSet[wantBlob] || !gotSet[wantComp] {
		t.Fatalf("display keys = %q, %q; want %q and %q", rows2[0].PrimaryKey, rows2[1].PrimaryKey, wantBlob, wantComp)
	}
}

func TestHotRowBlobPrimaryKeyDisplayBounds(t *testing.T) {
	base := time.Date(2026, 10, 6, 14, 1, 0, 0, time.UTC)

	// A 32-byte BINARY(32) key (77 formatted chars) has n <= 64 bytes and must
	// remain intact without falling through to 64-char string truncation.
	shaHex := strings.Repeat("ab", 32)
	sha32 := fmt.Sprintf("digest=0x%s (32 bytes)", shaHex)

	// Two 80-byte VARBINARY keys sharing their first 64 bytes must stay distinct
	// during aggregation and render identically to formatPKText(formatBlob(raw)).
	blobPrefix := strings.Repeat("cd", model.MaxRowValueBytes)
	blob80A := fmt.Sprintf("payload=0x%s%s (80 bytes)", blobPrefix, strings.Repeat("01", 16))
	blob80B := fmt.Sprintf("payload=0x%s%s (80 bytes)", blobPrefix, strings.Repeat("02", 16))
	wantBlob80 := "payload=" + formatHotRowPKToken("0x"+blobPrefix+model.TruncationMarker(model.MaxRowValueBytes, 80))

	// Composite PK combining a 32-byte blob, an 80-byte blob, and an integer.
	compPK := fmt.Sprintf("%s, %s, wh=7", sha32, blob80A)
	wantCompPK := fmt.Sprintf("%s, %s, wh=7", sha32, wantBlob80)

	agg := newHotRowAggregator(HotRowTrackLimit)
	for i, pk := range []string{sha32, blob80A, blob80B, compPK} {
		ev := hotEvent(pk, fmt.Sprintf("txn-%d", i+1), base.Add(time.Duration(i)*time.Second), int64(100*(i+1)))
		agg.Consume(&ev)
	}

	rows := agg.Snapshot().Rows
	if len(rows) != 4 {
		t.Fatalf("got %d rows, want 4 distinct blob keys: %+v", len(rows), rows)
	}
	counts := map[string]int{}
	for _, row := range rows {
		if row.Touches != 1 || row.Transactions != 1 {
			t.Fatalf("row %q touches=%d txns=%d, want 1/1", row.PrimaryKey, row.Touches, row.Transactions)
		}
		counts[row.PrimaryKey]++
	}
	if counts[sha32] != 1 {
		t.Fatalf("32-byte blob key was altered or missing: got counts=%+v, want %q", counts, sha32)
	}
	if counts[wantBlob80] != 2 {
		t.Fatalf("80-byte blob keys did not stay distinct or formatted wrong: got counts=%+v, want 2x %q", counts, wantBlob80)
	}
	if counts[wantCompPK] != 1 {
		t.Fatalf("composite blob key formatted wrong: got counts=%+v, want %q", counts, wantCompPK)
	}
	// Exact boundary n == 64 bytes stays intact without string truncation, and
	// formatHotRowPKToken quotes any value containing delimiters or edge spaces.
	blob64 := fmt.Sprintf("digest=0x%s (%d bytes)", strings.Repeat("ef", model.MaxRowValueBytes), model.MaxRowValueBytes)
	if got := boundHotRowPK(blob64); got != blob64 {
		t.Fatalf("64-byte blob key was altered: got %q, want %q", got, blob64)
	}
	if got := formatHotRowPKToken("0xab, cd"); got != `"0xab, cd"` {
		t.Fatalf("formatHotRowPKToken comma value = %q, want quoted", got)
	}
}
