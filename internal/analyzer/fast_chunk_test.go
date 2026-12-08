package analyzer

import (
	"testing"

	"binlogviz/internal/model"
)

func TestDenseHotRowsKeepsBoundedSpaceSaving(t *testing.T) {
	f := NewFastChunk(DefaultOptions(), "mysql-bin.000001")
	t.Cleanup(f.Close)
	id := f.RegisterTable("shop", "counters", model.KeyStatusHasPK)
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
