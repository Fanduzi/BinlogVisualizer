package analyzer

import "testing"

func TestFastChunkSkippedRowsClearPendingSQL(t *testing.T) {
	opts := DefaultOptions()
	opts.IncludeTables = []string{"shop.kept"}
	f := NewFastChunk(opts, "mysql-bin.000001")
	t.Cleanup(f.Close)
	kept, allowed := f.RegisterTable("shop", "kept")
	if !allowed {
		t.Fatal("selected table was rejected")
	}
	if _, allowed := f.RegisterTable("shop", "skipped"); allowed {
		t.Fatal("unselected table was accepted")
	}
	f.OnBegin(1, 4, 40, 36, 5)
	f.OnRowsQuery(2, 40, 80, 40, []byte("UPDATE shop.skipped SET n = 10"))
	f.OnTableMap(2, 80, 120, 40, kept)
	f.OnSkippedRows()
	f.OnRows(3, 150, 190, 40, kept, 1, 2, "", "", false, nil, nil, false)
	f.OnCommit(4, 190, 220, 30, 5)
	a, err := f.ExportAnalyzer()
	if err != nil {
		t.Fatal(err)
	}
	result, err := a.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Transactions) != 1 {
		t.Fatalf("got %d transactions", len(result.Transactions))
	}
	txn := result.Transactions[0]
	if txn.QueryContext != nil || len(result.StatementFingerprints) != 0 {
		t.Fatalf("rejected row SQL carried over: context=%+v fingerprints=%+v", txn.QueryContext, result.StatementFingerprints)
	}
	if result.Summary.TotalEvents != 1 || result.Summary.StartTime.Unix() != 3 || result.Summary.EndTime.Unix() != 3 ||
		txn.PositionStart != 4 || txn.PositionEnd != 220 || txn.BinlogBytes != 216 || txn.TotalRows != 2 {
		t.Fatalf("incorrect filtered coverage: summary=%+v transaction=%+v", result.Summary, txn)
	}
}

func TestDenseHotRowsKeepsBoundedSpaceSaving(t *testing.T) {
	f := NewFastChunk(DefaultOptions(), "mysql-bin.000001")
	t.Cleanup(f.Close)
	id, _ := f.RegisterTable("shop", "counters")
	for range 3 {
		f.addHotInts(id, "id=", false, []uint64{7}, denseHotStamp{seq: 1, ts: 1, pos: 4}, false)
	}
	for i := range HotRowTrackLimit {
		f.addHotInts(id, "id=", false, []uint64{uint64(1000 + i)}, denseHotStamp{seq: uint64(i + 2), ts: 1, pos: 4}, false)
	}
	f.exportHot()
	report := f.a.hotRows.Snapshot()
	if !report.Overflow || len(report.Rows) != HotRowTrackLimit {
		t.Fatalf("overflow=%v rows=%d, want a bounded full table", report.Overflow, len(report.Rows))
	}
	hot := report.Rows[0]
	if hot.PrimaryKey != "id=7" || hot.Touches != 3 || hot.Approximate || hot.Transactions != 1 {
		t.Fatalf("kept key changed: %+v", hot)
	}
	var approximate int
	for _, row := range report.Rows {
		if row.Approximate {
			approximate++
		}
	}
	if approximate != 1 {
		t.Fatalf("%d approximate rows, want the single replaced key", approximate)
	}
}
