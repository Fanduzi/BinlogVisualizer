// Package analyzer tests the --thread-id transaction-group selector (ADR 0027).
package analyzer

import (
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"binlogviz/internal/flashback"
	"binlogviz/internal/model"
	"binlogviz/internal/mysqlexpr"
	"binlogviz/internal/redo"
)

func TestParseThreadIDs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []string
		want   []uint32
		err    string
	}{
		{name: "empty", values: nil, want: nil},
		{name: "single", values: []string{"7"}, want: []uint32{7}},
		{name: "comma separated", values: []string{"11,3,7"}, want: []uint32{3, 7, 11}},
		{name: "repeated flags and whitespace", values: []string{" 11 ", "3"}, want: []uint32{3, 11}},
		{name: "deduplicated and sorted", values: []string{"11", "3,11"}, want: []uint32{3, 11}},
		{name: "max uint32", values: []string{"4294967295"}, want: []uint32{4294967295}},
		{name: "zero is the unattributed marker", values: []string{"0"}, err: "invalid --thread-id"},
		{name: "non numeric", values: []string{"abc"}, err: "invalid --thread-id"},
		{name: "negative", values: []string{"-1"}, err: "invalid --thread-id"},
		{name: "overflow", values: []string{"4294967296"}, err: "invalid --thread-id"},
		{name: "blank tokens only", values: []string{" , "}, err: "invalid --thread-id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseThreadIDs(tc.values)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("err = %v, want %q", err, tc.err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseThreadIDs: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("got %v, want %v", got, tc.want)
				}
			}
		})
	}
}

// threadTxn is a complete GTID-opened transaction group; tid rides on the
// BEGIN query exactly where the parser places SlaveProxyID.
func threadTxn(base time.Time, gtid string, tid uint32, rows int) []model.NormalizedEvent {
	return []model.NormalizedEvent{
		{Timestamp: base, EventType: "GTID", GTID: gtid, ServerFlavor: "mysql"},
		{Timestamp: base.Add(time.Second), EventType: "BEGIN", ThreadID: tid, ServerFlavor: "mysql"},
		{Timestamp: base.Add(2 * time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: rows, ServerFlavor: "mysql"},
		{Timestamp: base.Add(3 * time.Second), EventType: "XID", ServerFlavor: "mysql"},
	}
}

func TestAnalyzerThreadIDSelectorFiltersCompleteGroups(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 10, 0, 0, 0, time.UTC)
	events := append(threadTxn(base, sid+":1", 7, 1), threadTxn(base.Add(4*time.Second), sid+":2", 9, 2)...)
	opts := DefaultOptions()
	opts.ThreadIDs = []uint32{7}
	result, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatal(err)
	}
	if result.Summary.TotalTransactions != 1 || result.Summary.TotalRows != 1 || len(result.Transactions) != 1 || result.Transactions[0].ThreadID != 7 {
		t.Fatalf("selected result = %+v, transactions=%+v", result.Summary, result.Transactions)
	}
	// The whole group counts, including the GTID event that arrived before
	// the thread id was known — selection keeps a group whole or not at all.
	if result.Summary.TotalEvents != 4 {
		t.Fatalf("TotalEvents = %d, want 4 (GTID + BEGIN + ROWS + XID of the kept group)", result.Summary.TotalEvents)
	}
	if result.Selection == nil || len(result.Selection.ThreadIDs) != 1 || result.Selection.ThreadIDs[0] != 7 {
		t.Fatalf("selection evidence = %+v", result.Selection)
	}
}

func TestAnalyzerThreadIDSelectorDropsUnattributedGroups(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 10, 30, 0, 0, time.UTC)
	// Group 1 never carries a thread id (a binlog without SlaveProxyID, or
	// server-internal writes); --thread-id must not match it.
	events := append(threadTxn(base, sid+":1", 0, 3), threadTxn(base.Add(4*time.Second), sid+":2", 9, 2)...)
	opts := DefaultOptions()
	opts.ThreadIDs = []uint32{9}
	result, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatal(err)
	}
	if result.Summary.TotalTransactions != 1 || result.Summary.TotalRows != 2 || len(result.Transactions) != 1 || result.Transactions[0].ThreadID != 9 {
		t.Fatalf("unattributed group leaked or attributed group dropped: summary=%+v transactions=%+v", result.Summary, result.Transactions)
	}
}

func TestAnalyzerThreadIDAndGTIDSelectorsIntersect(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 11, 0, 0, 0, time.UTC)
	events := append(threadTxn(base, sid+":1", 7, 1), threadTxn(base.Add(4*time.Second), sid+":2", 9, 2)...)
	selector, err := ParseGTIDSelector([]string{sid + ":1"}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Same GTID and same thread are both required: gtid1 belongs to thread 7,
	// so asking for thread 9 keeps nothing even though the GTID matches.
	opts := DefaultOptions()
	opts.GTIDSelector = selector
	opts.ThreadIDs = []uint32{9}
	out, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatal(err)
	}
	if out.Summary.TotalTransactions != 0 || out.Summary.TotalRows != 0 {
		t.Fatalf("GTID-matched but thread-unmatched group was kept: %+v", out.Summary)
	}

	opts.ThreadIDs = []uint32{7}
	out, err = New(opts).Analyze(events)
	if err != nil {
		t.Fatal(err)
	}
	if out.Summary.TotalTransactions != 1 || out.Summary.TotalRows != 1 || len(out.Transactions) != 1 || out.Transactions[0].GTID != sid+":1" || out.Transactions[0].ThreadID != 7 {
		t.Fatalf("intersected result = %+v transactions=%+v", out.Summary, out.Transactions)
	}
}

func TestAnalyzerThreadIDSelectorKeepsAttributedDDLGroup(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 11, 30, 0, 0, time.UTC)
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "GTID", GTID: sid + ":5", ServerFlavor: "mysql"},
		{Timestamp: base.Add(time.Second), EventType: "DDL", ThreadID: 7, Schema: "shop", Table: "orders", QuerySQL: "ALTER TABLE shop.orders ADD COLUMN status TINYINT", ServerFlavor: "mysql"},
	}
	events = append(events, threadTxn(base.Add(2*time.Second), sid+":6", 9, 2)...)

	opts := DefaultOptions()
	opts.ThreadIDs = []uint32{7}
	result, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Diagnostics.DDLEvents) != 1 || result.Summary.TotalRows != 0 {
		t.Fatalf("DDL group not kept or rows leaked: ddl=%+v summary=%+v", result.Diagnostics.DDLEvents, result.Summary)
	}

	opts.ThreadIDs = []uint32{9}
	result, err = New(opts).Analyze(events)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Diagnostics.DDLEvents) != 0 || result.Summary.TotalRows != 2 {
		t.Fatalf("DDL group kept or rows dropped: ddl=%+v summary=%+v", result.Diagnostics.DDLEvents, result.Summary)
	}
}

func TestAnalyzerThreadIDSelectorStagesFlashbackOnlyForSelectedGroups(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	row := func(value string) []model.FlashRow {
		return []model.FlashRow{{
			Schema: "shop", Table: "orders", Op: "INSERT",
			Columns: []string{"id"}, Cols: []model.FlashCol{{Base: "int"}},
			After: []string{value}, PK: []int{0},
		}}
	}
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "GTID", GTID: sid + ":1", ServerFlavor: "mysql"},
		{Timestamp: base.Add(time.Second), EventType: "BEGIN", ThreadID: 7, ServerFlavor: "mysql"},
		{Timestamp: base.Add(2 * time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 1, FlashRows: row("1"), ServerFlavor: "mysql"},
		{Timestamp: base.Add(3 * time.Second), EventType: "XID", ServerFlavor: "mysql"},
		{Timestamp: base.Add(4 * time.Second), EventType: "GTID", GTID: sid + ":2", ServerFlavor: "mysql"},
		{Timestamp: base.Add(5 * time.Second), EventType: "BEGIN", ThreadID: 9, ServerFlavor: "mysql"},
		{Timestamp: base.Add(6 * time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 1, FlashRows: row("9"), ServerFlavor: "mysql"},
		{Timestamp: base.Add(7 * time.Second), EventType: "XID", ServerFlavor: "mysql"},
	}
	planner := flashback.New(flashback.Options{})
	t.Cleanup(planner.Close)
	a := New(Options{EventSink: planner, ThreadIDs: []uint32{7}})
	if _, err := a.Analyze(events); err != nil {
		t.Fatal(err)
	}
	sql, err := planner.SQL()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sql, "DELETE FROM `shop`.`orders`") || !strings.Contains(sql, "`id` <=> 1") {
		t.Fatalf("missing undo for the selected group:\n%s", sql)
	}
	if strings.Contains(sql, "`<=> 9") {
		t.Fatalf("unselected thread's row staged into the script:\n%s", sql)
	}
}

func TestAnalyzerThreadIDSelectorStagesRedoOnlyForSelectedGroups(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 12, 30, 0, 0, time.UTC)
	row := func(value int64) []model.RedoRow {
		return []model.RedoRow{{
			Schema: "shop", Table: "orders", Op: "INSERT",
			Columns: []string{"id"}, Names: model.RowNamesFull,
			Cols:  []model.FlashCol{{Typ: mysql.MYSQL_TYPE_LONG, HasSign: true, Base: "int"}},
			After: []any{value}, PK: []int{0},
		}}
	}
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "GTID", GTID: sid + ":1", ServerFlavor: "mysql"},
		{Timestamp: base.Add(time.Second), EventType: "BEGIN", ThreadID: 7, ServerFlavor: "mysql"},
		{Timestamp: base.Add(2 * time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 1, RedoRows: row(1), ServerFlavor: "mysql"},
		{Timestamp: base.Add(3 * time.Second), EventType: "XID", ServerFlavor: "mysql"},
		{Timestamp: base.Add(4 * time.Second), EventType: "GTID", GTID: sid + ":2", ServerFlavor: "mysql"},
		{Timestamp: base.Add(5 * time.Second), EventType: "BEGIN", ThreadID: 9, ServerFlavor: "mysql"},
		{Timestamp: base.Add(6 * time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 1, RedoRows: row(9), ServerFlavor: "mysql"},
		{Timestamp: base.Add(7 * time.Second), EventType: "XID", ServerFlavor: "mysql"},
	}
	planner := redo.New(redo.Options{})
	t.Cleanup(planner.Close)
	a := New(Options{EventSink: planner, ThreadIDs: []uint32{7}})
	if _, err := a.Analyze(events); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	if _, err := planner.WriteTo(&sb); err != nil {
		t.Fatal(err)
	}
	sql := sb.String()
	if !strings.Contains(sql, "INSERT INTO `shop`.`orders`") {
		t.Fatalf("missing redo for the selected group:\n%s", sql)
	}
	if strings.Contains(sql, "VALUES (9)") || strings.Contains(sql, "SELECT 9") {
		t.Fatalf("unselected thread's row staged into the script:\n%s", sql)
	}
}

// --where composes inside a selected group: the thread filter picks the
// group, the row predicate still decides which of its rows are staged.
func TestAnalyzerThreadIDComposesWithRowWhere(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 13, 0, 0, 0, time.UTC)
	row := func(value string) []model.FlashRow {
		return []model.FlashRow{{
			Schema: "shop", Table: "orders", Op: "INSERT",
			Columns: []string{"id"}, Cols: []model.FlashCol{{Base: "int"}},
			After: []string{value}, PK: []int{0},
		}}
	}
	where, err := mysqlexpr.CompileWhere("id = 2")
	if err != nil {
		t.Fatal(err)
	}
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "GTID", GTID: sid + ":1", ServerFlavor: "mysql"},
		{Timestamp: base.Add(time.Second), EventType: "BEGIN", ThreadID: 7, ServerFlavor: "mysql"},
		{Timestamp: base.Add(2 * time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 1, FlashRows: row("1"), ServerFlavor: "mysql"},
		{Timestamp: base.Add(3 * time.Second), EventType: "XID", ServerFlavor: "mysql"},
		{Timestamp: base.Add(4 * time.Second), EventType: "GTID", GTID: sid + ":2", ServerFlavor: "mysql"},
		{Timestamp: base.Add(5 * time.Second), EventType: "BEGIN", ThreadID: 9, ServerFlavor: "mysql"},
		{Timestamp: base.Add(6 * time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 1, FlashRows: row("2"), ServerFlavor: "mysql"},
		{Timestamp: base.Add(7 * time.Second), EventType: "XID", ServerFlavor: "mysql"},
	}
	planner := flashback.New(flashback.Options{Where: where})
	t.Cleanup(planner.Close)
	a := New(Options{EventSink: planner, ThreadIDs: []uint32{7}})
	if _, err := a.Analyze(events); err != nil {
		t.Fatal(err)
	}
	sql, err := planner.SQL()
	if err != nil {
		t.Fatal(err)
	}
	// Thread 7's row is id=1, which --where drops; thread 9's id=2 row would
	// satisfy --where but its group is not selected. Nothing stages.
	if strings.Contains(sql, "DELETE FROM") || strings.Contains(sql, "orders") {
		t.Fatalf("where-unmatched or thread-unmatched row staged:\n%s", sql)
	}
}

func TestAnalyzerThreadIDSelectorFailsOnLateAttributionDisagreement(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	// ROWS precedes every thread id, so the group is decided undecidable;
	// the BEGIN that follows still merges thread id 7 into the same group.
	// No valid producer emits rows before attribution — the drain must fail
	// rather than silently mis-select.
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "GTID", GTID: sid + ":1", ServerFlavor: "mysql"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 1, ServerFlavor: "mysql"},
		{Timestamp: base.Add(2 * time.Second), EventType: "BEGIN", ThreadID: 7, ServerFlavor: "mysql"},
		{Timestamp: base.Add(3 * time.Second), EventType: "XID", ServerFlavor: "mysql"},
	}
	opts := DefaultOptions()
	opts.ThreadIDs = []uint32{7}
	if _, err := New(opts).Analyze(events); err == nil || !strings.Contains(err.Error(), "cannot apply --thread-id") {
		t.Fatalf("err = %v, want thread-id disagreement failure", err)
	}
}

func TestAnalyzerThreadIDStopPositionBetweenGTIDAndBegin(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 13, 30, 0, 0, time.UTC)
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "GTID", GTID: sid + ":1", PositionStart: 197, PositionEnd: 276, ServerFlavor: "mysql"},
		{Timestamp: base, EventType: "BEGIN", ThreadID: 10, PositionStart: 276, PositionEnd: 350, ServerFlavor: "mysql"},
		{Timestamp: base, EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 1, PositionStart: 350, PositionEnd: 420, ServerFlavor: "mysql"},
		{Timestamp: base, EventType: "XID", PositionStart: 420, PositionEnd: 492, ServerFlavor: "mysql"},
		// Second group's GTID sits inside [492,571), while BEGIN starts at 571.
		{Timestamp: base.Add(time.Second), EventType: "GTID", GTID: sid + ":2", PositionStart: 492, PositionEnd: 571, ServerFlavor: "mysql"},
		{Timestamp: base.Add(time.Second), EventType: "BEGIN", ThreadID: 10, PositionStart: 571, PositionEnd: 650, ServerFlavor: "mysql"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 1, PositionStart: 650, PositionEnd: 720, ServerFlavor: "mysql"},
		{Timestamp: base.Add(time.Second), EventType: "XID", PositionStart: 720, PositionEnd: 790, ServerFlavor: "mysql"},
	}

	stop := int64(571)
	sel, err := ParseGTIDSelector([]string{sid + ":1-2"}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Matching thread resolves the held GTID, flushes only in-window events,
	// and updates GTID retention before matched-set accounting.
	opts := DefaultOptions()
	opts.StopPosition = &stop
	opts.ThreadIDs = []uint32{10}
	opts.GTIDSelector = sel
	got, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatalf("matching thread failed: %v", err)
	}
	if got.Summary.TotalTransactions != 1 || got.Summary.TotalRows != 1 || got.Summary.TotalEvents != 5 {
		t.Fatalf("summary = %+v, want 1 txn, 1 row, 5 events (txn-1 + held GTID)", got.Summary)
	}
	if got.Selection == nil || got.Selection.MatchedTransactions == nil || *got.Selection.MatchedTransactions != 2 {
		t.Fatalf("matched transactions = %+v, want 2", got.Selection)
	}
	if got.Selection.EffectiveStopPosition == nil || *got.Selection.EffectiveStopPosition != 571 {
		t.Fatalf("effective stop = %+v, want 571", got.Selection.EffectiveStopPosition)
	}

	// Non-matching thread drops the held GTID without raising a drift error and
	// does not count the excluded group in matched GTIDs.
	opts.ThreadIDs = []uint32{99}
	empty, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatalf("non-matching thread failed: %v", err)
	}
	if empty.Summary.TotalEvents != 0 || empty.Summary.TotalTransactions != 0 {
		t.Fatalf("non-matching summary = %+v, want zero", empty.Summary)
	}
	if empty.Selection == nil || empty.Selection.MatchedTransactions == nil || *empty.Selection.MatchedTransactions != 0 {
		t.Fatalf("non-matching matched transactions = %+v, want 0", empty.Selection)
	}
}

func TestAnalyzerThreadIDExcludesOpenGroupDiagnosticsAndAlerts(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 14, 0, 0, 0, time.UTC)
	events := append(threadTxn(base, sid+":1", 10, 1),
		// Unclosed explicit BEGIN+DML group from excluded thread 12 at EOF.
		model.NormalizedEvent{Timestamp: base.Add(5 * time.Second), EventType: "GTID", GTID: sid + ":2", ServerFlavor: "mysql", BinlogPath: "bin.000001", PositionStart: 100, PositionEnd: 150},
		model.NormalizedEvent{Timestamp: base.Add(6 * time.Second), EventType: "BEGIN", ThreadID: 12, ServerFlavor: "mysql", BinlogPath: "bin.000001", PositionStart: 150, PositionEnd: 200},
		model.NormalizedEvent{Timestamp: base.Add(7 * time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 2, ServerFlavor: "mysql", BinlogPath: "bin.000001", PositionStart: 200, PositionEnd: 300},
	)

	opts := DefaultOptions()
	opts.ThreadIDs = []uint32{10}
	excluded, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatalf("excluded thread analyze: %v", err)
	}
	if excluded.Diagnostics.OpenExplicitGroups != 0 || len(excluded.Diagnostics.OpenDMLGroups) != 0 {
		t.Fatalf("excluded thread leaked open groups: count=%d dml=%+v", excluded.Diagnostics.OpenExplicitGroups, excluded.Diagnostics.OpenDMLGroups)
	}
	for _, alert := range excluded.Alerts {
		if alert.Type == "open_dml_group" {
			t.Fatalf("excluded thread leaked open_dml_group alert: %+v", alert)
		}
	}
	for _, finding := range excluded.Diagnostics.Findings {
		if finding.Kind == "open_dml_group" {
			t.Fatalf("excluded thread leaked open_dml_group finding: %+v", finding)
		}
	}

	// Selecting thread 12 keeps its open-group count, evidence, alert, and finding.
	opts.ThreadIDs = []uint32{12}
	included, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatalf("included thread analyze: %v", err)
	}
	if included.Diagnostics.OpenExplicitGroups != 1 || len(included.Diagnostics.OpenDMLGroups) != 1 {
		t.Fatalf("included thread missing open groups: count=%d dml=%+v", included.Diagnostics.OpenExplicitGroups, included.Diagnostics.OpenDMLGroups)
	}
	hasAlert := false
	for _, alert := range included.Alerts {
		if alert.Type == "open_dml_group" {
			hasAlert = true
		}
	}
	if !hasAlert {
		t.Fatalf("included thread missing open_dml_group alert: %+v", included.Alerts)
	}
}
