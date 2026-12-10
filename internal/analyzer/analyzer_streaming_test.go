// Package analyzer validates streaming analysis, filtering, and report drilldown semantics.
package analyzer

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"binlogviz/internal/model"
)

func TestAnalyzerStreamingMatchesAnalyze(t *testing.T) {
	base := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	opts := Options{
		DetectSpikes: true,
		SpikeWindow:  3,
		SpikeFactor:  3,
		SpikeMinRows: 5,
	}
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "BEGIN", TxnKey: "t1"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS_QUERY", TxnKey: "t1", QuerySQL: "UPDATE orders SET status='done' WHERE id IN (1,2,3)"},
		{Timestamp: base.Add(2 * time.Second), EventType: "ROWS", TxnKey: "t1", Schema: "shop", Table: "orders", Operation: "UPDATE", RowCount: 7},
		{Timestamp: base.Add(3 * time.Second), EventType: "XID", TxnKey: "t1"},
		{Timestamp: base.Add(time.Minute), EventType: "BEGIN", TxnKey: "t2"},
		{Timestamp: base.Add(time.Minute + time.Second), EventType: "ROWS", TxnKey: "t2", Schema: "shop", Table: "users", Operation: "INSERT", RowCount: 3},
		{Timestamp: base.Add(time.Minute + 2*time.Second), EventType: "XID", TxnKey: "t2"},
		{Timestamp: base.Add(2 * time.Minute), EventType: "ROWS", TxnKey: "t3", Schema: "shop", Table: "orders", Operation: "DELETE", RowCount: 20},
	}

	sliceAnalyzer := New(opts)
	want, err := sliceAnalyzer.Analyze(events)
	if err != nil {
		t.Fatalf("Analyze returned error: %v", err)
	}

	streamingAnalyzer := New(opts)
	for _, ev := range events {
		if err := streamingAnalyzer.Consume(ev); err != nil {
			t.Fatalf("Consume returned error: %v", err)
		}
	}
	got, err := streamingAnalyzer.Finalize()
	if err != nil {
		t.Fatalf("Finalize returned error: %v", err)
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("streaming result mismatch\nwant: %#v\ngot: %#v", want, got)
	}
}

func TestAnalyzerStreamingHandlesEmptyInput(t *testing.T) {
	a := New(Options{})

	result, err := a.Finalize()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Summary.TotalTransactions != 0 {
		t.Fatalf("expected 0 transactions, got %d", result.Summary.TotalTransactions)
	}
	if result.Summary.TotalRows != 0 {
		t.Fatalf("expected 0 total rows, got %d", result.Summary.TotalRows)
	}
	if result.Summary.TotalEvents != 0 {
		t.Fatalf("expected 0 total events, got %d", result.Summary.TotalEvents)
	}
	if len(result.Tables) != 0 || len(result.Transactions) != 0 || len(result.Minutes) != 0 || len(result.Alerts) != 0 {
		t.Fatalf("expected empty aggregates, got %#v", result)
	}
}

func TestAnalyzerStreamingTracksMultipleTransactions(t *testing.T) {
	a := New(Options{})
	base := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "BEGIN", TxnKey: "t1"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", TxnKey: "t1", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 5},
		{Timestamp: base.Add(2 * time.Second), EventType: "XID", TxnKey: "t1"},
		{Timestamp: base.Add(3 * time.Second), EventType: "BEGIN", TxnKey: "t2"},
		{Timestamp: base.Add(4 * time.Second), EventType: "ROWS", TxnKey: "t2", Schema: "shop", Table: "users", Operation: "INSERT", RowCount: 3},
		{Timestamp: base.Add(5 * time.Second), EventType: "XID", TxnKey: "t2"},
	}

	for _, ev := range events {
		if err := a.Consume(ev); err != nil {
			t.Fatalf("Consume returned error: %v", err)
		}
	}
	result, err := a.Finalize()
	if err != nil {
		t.Fatalf("Finalize returned error: %v", err)
	}

	if result.Summary.TotalTransactions != 2 {
		t.Fatalf("expected 2 transactions, got %d", result.Summary.TotalTransactions)
	}
	if result.Summary.TotalRows != 8 {
		t.Fatalf("expected 8 total rows, got %d", result.Summary.TotalRows)
	}
}

func TestFinalizeIncludesPatternsDerivedFromTransactions(t *testing.T) {
	a := New(Options{})
	base := time.Date(2026, 4, 9, 10, 0, 0, 0, time.UTC)
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "BEGIN", TxnKey: "t1"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", TxnKey: "t1", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 4},
		{Timestamp: base.Add(2 * time.Second), EventType: "COMMIT", TxnKey: "t1"},
	}
	for _, ev := range events {
		if err := a.Consume(ev); err != nil {
			t.Fatalf("consume: %v", err)
		}
	}

	result, err := a.Finalize()
	if err != nil {
		t.Fatalf("finalize: %v", err)
	}
	if len(result.Patterns) != 1 {
		t.Fatalf("expected 1 pattern, got %d", len(result.Patterns))
	}
}

func TestAnalyzerStreamingFiltersTimeWindow(t *testing.T) {
	start := time.Date(2026, 3, 9, 10, 0, 30, 0, time.UTC)
	end := time.Date(2026, 3, 9, 10, 1, 30, 0, time.UTC)
	a := New(Options{Start: &start, End: &end})
	base := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "BEGIN", TxnKey: "t1"},
		{Timestamp: base.Add(15 * time.Second), EventType: "ROWS", TxnKey: "t1", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 5},
		{Timestamp: base.Add(45 * time.Second), EventType: "ROWS", TxnKey: "t1", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 3},
		{Timestamp: base.Add(90 * time.Second), EventType: "XID", TxnKey: "t1"},
		{Timestamp: base.Add(2 * time.Minute), EventType: "ROWS", TxnKey: "t2", Schema: "shop", Table: "users", Operation: "INSERT", RowCount: 9},
	}

	for _, ev := range events {
		if err := a.Consume(ev); err != nil {
			t.Fatalf("Consume returned error: %v", err)
		}
	}
	result, err := a.Finalize()
	if err != nil {
		t.Fatalf("Finalize returned error: %v", err)
	}

	if result.Summary.TotalRows != 3 {
		t.Fatalf("expected 3 total rows inside window, got %d", result.Summary.TotalRows)
	}
	if result.Summary.TotalEvents != 2 {
		t.Fatalf("expected 2 events inside window, got %d", result.Summary.TotalEvents)
	}
	if len(result.Transactions) != 1 {
		t.Fatalf("expected 1 transaction, got %d", len(result.Transactions))
	}
	if result.Transactions[0].TotalRows != 3 {
		t.Fatalf("expected transaction rows 3, got %d", result.Transactions[0].TotalRows)
	}
}

func TestAnalyzerStreamingMatchesAnalyzeWithCrossFileTransaction(t *testing.T) {
	base := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	opts := Options{TopTransactions: 5}
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "BEGIN", TxnKey: "cross-1", BinlogPath: "mysql-bin.000044"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS_QUERY", TxnKey: "cross-1", QuerySQL: "UPDATE orders SET status='done' WHERE id IN (1,2,3)", BinlogPath: "mysql-bin.000044"},
		{Timestamp: base.Add(2 * time.Second), EventType: "ROWS", TxnKey: "cross-1", Schema: "shop", Table: "orders", Operation: "UPDATE", RowCount: 7, BinlogPath: "mysql-bin.000044"},
		{Timestamp: base.Add(3 * time.Second), EventType: "ROWS", TxnKey: "cross-1", Schema: "shop", Table: "orders", Operation: "UPDATE", RowCount: 9, BinlogPath: "mysql-bin.000045"},
		{Timestamp: base.Add(4 * time.Second), EventType: "XID", TxnKey: "cross-1", BinlogPath: "mysql-bin.000045"},
		{Timestamp: base.Add(time.Minute), EventType: "BEGIN", TxnKey: "local-2", BinlogPath: "mysql-bin.000045"},
		{Timestamp: base.Add(time.Minute + time.Second), EventType: "ROWS", TxnKey: "local-2", Schema: "shop", Table: "users", Operation: "INSERT", RowCount: 3, BinlogPath: "mysql-bin.000045"},
		{Timestamp: base.Add(time.Minute + 2*time.Second), EventType: "XID", TxnKey: "local-2", BinlogPath: "mysql-bin.000045"},
	}

	sliceAnalyzer := New(opts)
	want, err := sliceAnalyzer.Analyze(events)
	if err != nil {
		t.Fatalf("Analyze returned error: %v", err)
	}

	streamingAnalyzer := New(opts)
	for _, ev := range events {
		if err := streamingAnalyzer.Consume(ev); err != nil {
			t.Fatalf("Consume returned error: %v", err)
		}
	}
	got, err := streamingAnalyzer.Finalize()
	if err != nil {
		t.Fatalf("Finalize returned error: %v", err)
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("cross-file streaming result mismatch\nwant: %#v\ngot: %#v", want, got)
	}
	if got.Summary.TotalTransactions != 2 {
		t.Fatalf("expected 2 transactions, got %d", got.Summary.TotalTransactions)
	}
	if got.Summary.TotalRows != 19 {
		t.Fatalf("expected 19 total rows, got %d", got.Summary.TotalRows)
	}
	var crossFileTxn *model.Transaction
	for i := range got.Transactions {
		if got.Transactions[i].TotalRows == 16 && got.Transactions[i].BinlogPathStart == "mysql-bin.000044" && got.Transactions[i].BinlogPathEnd == "mysql-bin.000045" {
			crossFileTxn = &got.Transactions[i]
			break
		}
	}
	if crossFileTxn == nil {
		t.Fatalf("expected cross-file txn to stay intact, got %#v", got.Transactions)
	}
}

func TestAnalyzerStreamingPreservesStateOnTransactionBuilderError(t *testing.T) {
	a := New(Options{})
	base := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)

	validEvents := []model.NormalizedEvent{
		{Timestamp: base, EventType: "BEGIN", TxnKey: "t1"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", TxnKey: "t1", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 5},
		{Timestamp: base.Add(2 * time.Second), EventType: "XID", TxnKey: "t1"},
		{Timestamp: base.Add(3 * time.Second), EventType: "BEGIN", TxnKey: "t2"},
		{Timestamp: base.Add(4 * time.Second), EventType: "ROWS", TxnKey: "t2", Schema: "shop", Table: "users", Operation: "INSERT", RowCount: 3},
	}
	for _, ev := range validEvents {
		if err := a.Consume(ev); err != nil {
			t.Fatalf("Consume returned error: %v", err)
		}
	}

	err := a.Consume(model.NormalizedEvent{
		Timestamp: base.Add(5 * time.Second),
		EventType: "BEGIN",
		TxnKey:    "t3",
	})
	if err == nil {
		t.Fatal("expected boundary error, got nil")
	}

	result, finalizeErr := a.Finalize()
	if finalizeErr == nil {
		t.Fatal("expected Finalize to return the stored error")
	}
	if result != nil {
		t.Fatalf("expected nil result after error, got %#v", result)
	}

	err = a.Consume(model.NormalizedEvent{
		Timestamp: base.Add(6 * time.Second),
		EventType: "ROWS",
		TxnKey:    "t3",
		Schema:    "shop",
		Table:     "products",
		Operation: "INSERT",
		RowCount:  10,
	})
	if err == nil {
		t.Fatal("expected analyzer to remain failed after error")
	}

	expected := New(Options{})
	for _, ev := range validEvents {
		if consumeErr := expected.Consume(ev); consumeErr != nil {
			t.Fatalf("expected analyzer setup failed: %v", consumeErr)
		}
	}
	want, err := expected.Finalize()
	if err != nil {
		t.Fatalf("expected Finalize to succeed: %v", err)
	}
	if want.Summary.TotalTransactions != 2 {
		t.Fatalf("expected reference total transactions 2, got %d", want.Summary.TotalTransactions)
	}
	if want.Summary.TotalRows != 8 {
		t.Fatalf("expected reference total rows 8, got %d", want.Summary.TotalRows)
	}
}

func TestAnalyzerAnalyzeRecoversAfterPreviousError(t *testing.T) {
	a := New(Options{})
	base := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)

	broken := []model.NormalizedEvent{
		{Timestamp: base, EventType: "BEGIN", TxnKey: "t1"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", TxnKey: "t1", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 5},
		{Timestamp: base.Add(2 * time.Second), EventType: "BEGIN", TxnKey: "t2"},
	}
	if _, err := a.Analyze(broken); err == nil {
		t.Fatal("expected boundary error from broken input")
	}

	healthy := []model.NormalizedEvent{
		{Timestamp: base.Add(3 * time.Second), EventType: "BEGIN", TxnKey: "t3"},
		{Timestamp: base.Add(4 * time.Second), EventType: "ROWS", TxnKey: "t3", Schema: "shop", Table: "users", Operation: "INSERT", RowCount: 4},
		{Timestamp: base.Add(5 * time.Second), EventType: "XID", TxnKey: "t3"},
	}
	result, err := a.Analyze(healthy)
	if err != nil {
		t.Fatalf("expected Analyze to recover on reuse, got error: %v", err)
	}
	if result.Summary.TotalTransactions != 1 {
		t.Fatalf("expected 1 transaction after recovery, got %d", result.Summary.TotalTransactions)
	}
	if result.Summary.TotalRows != 4 {
		t.Fatalf("expected 4 rows after recovery, got %d", result.Summary.TotalRows)
	}
}

func TestAnalyzerStreamingReportPreservesOperationTimeseries(t *testing.T) {
	opts := DefaultOptions()
	a := New(opts)
	base := time.Date(2026, 4, 19, 10, 0, 0, 0, time.UTC)

	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "BEGIN", TxnKey: "t1"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", TxnKey: "t1", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 5},
		{Timestamp: base.Add(2 * time.Second), EventType: "XID", TxnKey: "t1"},
		{Timestamp: base.Add(time.Minute), EventType: "BEGIN", TxnKey: "t2"},
		{Timestamp: base.Add(time.Minute + time.Second), EventType: "ROWS", TxnKey: "t2", Schema: "shop", Table: "orders", Operation: "UPDATE", RowCount: 3},
		{Timestamp: base.Add(time.Minute + 2*time.Second), EventType: "ROWS", TxnKey: "t2", Schema: "shop", Table: "orders", Operation: "DELETE", RowCount: 1},
		{Timestamp: base.Add(time.Minute + 3*time.Second), EventType: "XID", TxnKey: "t2"},
	}
	for _, ev := range events {
		if err := a.Consume(ev); err != nil {
			t.Fatalf("Consume: %v", err)
		}
	}
	result, err := a.Finalize()
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}

	if len(result.Timeseries.InsertEventSeries) == 0 || result.Timeseries.InsertEventSeries[0].Value != 1 {
		t.Fatalf("expected insert-event series with point=1 in first minute, got %v", result.Timeseries.InsertEventSeries)
	}
	if len(result.Timeseries.UpdateEventSeries) < 2 || result.Timeseries.UpdateEventSeries[1].Value != 1 {
		t.Fatalf("expected update-event series with point=1 in second minute, got %v", result.Timeseries.UpdateEventSeries)
	}
	if len(result.Timeseries.DeleteEventSeries) < 2 || result.Timeseries.DeleteEventSeries[1].Value != 1 {
		t.Fatalf("expected delete-event series with point=1 in second minute, got %v", result.Timeseries.DeleteEventSeries)
	}
}

func TestAnalyzerStreamingReportOperationTimeseriesRespectsFilters(t *testing.T) {
	opts := DefaultOptions()
	opts.IncludeSchemas = []string{"shop"}
	a := New(opts)
	base := time.Date(2026, 4, 19, 10, 0, 0, 0, time.UTC)

	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "BEGIN", TxnKey: "t1", BinlogBytes: 1},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", TxnKey: "t1", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 5, BinlogBytes: 10},
		{Timestamp: base.Add(2 * time.Second), EventType: "ROWS", TxnKey: "t1", Schema: "audit", Table: "noise", Operation: "UPDATE", RowCount: 99, BinlogBytes: 20},
		{Timestamp: base.Add(3 * time.Second), EventType: "XID", TxnKey: "t1", BinlogBytes: 4},
	}
	for _, ev := range events {
		if err := a.Consume(ev); err != nil {
			t.Fatalf("Consume: %v", err)
		}
	}
	result, err := a.Finalize()
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}

	if len(result.Timeseries.InsertEventSeries) == 0 || result.Timeseries.InsertEventSeries[0].Value != 1 {
		t.Fatalf("expected one included insert event, got %v", result.Timeseries.InsertEventSeries)
	}
	if len(result.Timeseries.UpdateEventSeries) == 0 || result.Timeseries.UpdateEventSeries[0].Value != 0 {
		t.Fatalf("expected filtered update event to be excluded, got %v", result.Timeseries.UpdateEventSeries)
	}
	if result.Summary.TotalEvents != 1 {
		t.Fatalf("summary total events = %d, want 1 filtered workload event", result.Summary.TotalEvents)
	}
	if result.Diagnostics.CountedEventBytes != 10 {
		t.Fatalf("counted event bytes = %d, want 10 for the included row event", result.Diagnostics.CountedEventBytes)
	}
}

func TestAnalyzerDMLFilterCountsOnlyKeptWorkload(t *testing.T) {
	opts := DefaultOptions()
	opts.IncludeDML = []string{"DELETE"}
	a := New(opts)
	base := time.Date(2026, 4, 19, 10, 0, 0, 0, time.UTC)
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "BEGIN", BinlogBytes: 1},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 40, BinlogBytes: 100},
		{Timestamp: base.Add(2 * time.Second), EventType: "XID", BinlogBytes: 4},
		{Timestamp: base.Add(3 * time.Second), EventType: "BEGIN", BinlogBytes: 1},
		{Timestamp: base.Add(4 * time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "DELETE", RowCount: 2, BinlogBytes: 10},
		{Timestamp: base.Add(5 * time.Second), EventType: "XID", BinlogBytes: 4},
	}
	for _, ev := range events {
		if err := a.Consume(ev); err != nil {
			t.Fatalf("Consume: %v", err)
		}
	}
	result, err := a.Finalize()
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if result.Summary.TotalRows != 2 || result.Summary.TotalTransactions != 1 || result.Summary.TotalEvents != 1 {
		t.Fatalf("summary rows=%d txns=%d events=%d", result.Summary.TotalRows, result.Summary.TotalTransactions, result.Summary.TotalEvents)
	}
	if result.Diagnostics.CountedEventBytes != 10 {
		t.Fatalf("counted bytes=%d, want the delete image only", result.Diagnostics.CountedEventBytes)
	}
	if len(result.Scope.IncludeDML) != 1 || result.Scope.IncludeDML[0] != "DELETE" {
		t.Fatalf("scope dml=%v", result.Scope.IncludeDML)
	}
}

func TestAnalyzerObjectFiltersShareFilteredWorkload(t *testing.T) {
	base := time.Date(2026, 4, 19, 10, 0, 0, 0, time.UTC)
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "DDL", Schema: "dogfood", Table: "audit_log", QuerySQL: "ALTER TABLE dogfood.audit_log ADD COLUMN note TEXT"},
		{Timestamp: base.Add(time.Second), EventType: "DDL", Schema: "dogfood", Table: "payments", QuerySQL: "DROP TABLE dogfood.payments"},
		{Timestamp: base.Add(2 * time.Second), EventType: "BEGIN"},
		{Timestamp: base.Add(3 * time.Second), EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 8},
		{Timestamp: base.Add(4 * time.Second), EventType: "XID"},
		{Timestamp: base.Add(5 * time.Second), EventType: "BEGIN"},
		{Timestamp: base.Add(5500 * time.Millisecond), EventType: "ROWS_QUERY", Operation: "LOAD_DATA", QuerySQL: "LOAD DATA INTO TABLE dogfood.payments"},
		{Timestamp: base.Add(6 * time.Second), EventType: "ROWS", Schema: "dogfood", Table: "payments", Operation: "DELETE", RowCount: 7},
		{Timestamp: base.Add(7 * time.Second), EventType: "ROWS", Schema: "dogfood", Table: "audit_log", Operation: "INSERT", RowCount: 2000},
		{Timestamp: base.Add(8 * time.Second), EventType: "XID"},
	}

	opts := DefaultOptions()
	opts.IncludeSchemas = []string{"dogfood"}
	opts.IncludeTables = []string{"audit_log"}
	opts.ExcludeTables = []string{"payments"}
	result, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatalf("filtered analyze: %v", err)
	}

	if result.Summary.TotalTransactions != 1 || result.Summary.TotalRows != 2000 || result.Summary.TotalEvents != 2 {
		t.Fatalf("filtered summary = %+v, want one transaction, 2000 rows, 2 workload events", result.Summary)
	}
	if len(result.Tables) != 1 || result.Tables[0].Schema != "dogfood" || result.Tables[0].Table != "audit_log" || result.Tables[0].TotalRows != 2000 {
		t.Fatalf("filtered tables = %+v, want only dogfood.audit_log with 2000 rows", result.Tables)
	}
	if len(result.Transactions) != 1 || result.Transactions[0].TotalRows != 2000 {
		t.Fatalf("filtered transactions = %+v, want only the included transaction", result.Transactions)
	}
	if got := result.Transactions[0].Tables; len(got) != 1 || got["dogfood.audit_log"] != 2000 {
		t.Fatalf("filtered transaction tables = %+v, want only dogfood.audit_log", got)
	}
	if got := result.Transactions[0].Operations; got["INSERT"] != 2000 || got["LOAD_DATA"] != 0 {
		t.Fatalf("filtered transaction operations = %+v, want excluded LOAD_DATA intent removed", got)
	}
	if result.Transactions[0].QuerySummary != "" || result.Transactions[0].QueryContext != nil {
		t.Fatalf("filtered transaction query evidence = %+v, want excluded-row SQL removed", result.Transactions[0])
	}
	assertFilteredWorkloadDiagnostics(t, result)

	unfiltered, err := New(DefaultOptions()).Analyze(events)
	if err != nil {
		t.Fatalf("unfiltered analyze: %v", err)
	}
	if unfiltered.Summary.TotalTransactions != 2 || unfiltered.Summary.TotalRows != 2015 {
		t.Fatalf("unfiltered summary = %+v, want the original two transactions and 2015 rows", unfiltered.Summary)
	}
}

func TestAnalyzerIncludeTableAcceptsSchemaQualifiedName(t *testing.T) {
	base := time.Date(2026, 9, 2, 16, 0, 0, 0, time.UTC)
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "BEGIN"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", Schema: "dogfood", Table: "orders", Operation: "INSERT", RowCount: 4},
		{Timestamp: base.Add(2 * time.Second), EventType: "XID"},
		{Timestamp: base.Add(3 * time.Second), EventType: "BEGIN"},
		{Timestamp: base.Add(4 * time.Second), EventType: "ROWS", Schema: "other", Table: "orders", Operation: "INSERT", RowCount: 2},
		{Timestamp: base.Add(5 * time.Second), EventType: "XID"},
	}

	opts := DefaultOptions()
	opts.IncludeTables = []string{"dogfood.orders"}
	result, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatalf("qualified include-table analyze: %v", err)
	}
	if result.Summary.TotalTransactions != 1 || result.Summary.TotalRows != 4 {
		t.Fatalf("qualified include-table summary = %+v, want dogfood.orders only", result.Summary)
	}
	if len(result.Tables) != 1 || result.Tables[0].Schema != "dogfood" || result.Tables[0].Table != "orders" {
		t.Fatalf("qualified include-table tables = %+v, want only dogfood.orders", result.Tables)
	}
}

func TestAnalyzerObjectFiltersKeepExcludedDDLAsGTIDBoundary(t *testing.T) {
	base := time.Date(2026, 8, 30, 10, 0, 0, 0, time.UTC)
	opts := DefaultOptions()
	opts.IncludeSchemas = []string{"shop"}
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "GTID", ServerFlavor: "mariadb", GTID: "0-7-10"},
		{Timestamp: base.Add(time.Second), EventType: "DDL", ServerFlavor: "mariadb", GTID: "0-7-10", Schema: "admin", QuerySQL: "CREATE DATABASE admin"},
		{Timestamp: base.Add(2 * time.Second), EventType: "GTID", ServerFlavor: "mariadb", GTID: "0-7-11"},
		{Timestamp: base.Add(3 * time.Second), EventType: "BEGIN", ServerFlavor: "mariadb", GTID: "0-7-11"},
		{Timestamp: base.Add(4 * time.Second), EventType: "ROWS", ServerFlavor: "mariadb", GTID: "0-7-11", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 1},
		{Timestamp: base.Add(5 * time.Second), EventType: "XID", ServerFlavor: "mariadb", GTID: "0-7-11"},
	}

	result, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatalf("filtered analyze: %v", err)
	}
	if result.Summary.TotalTransactions != 1 || result.Summary.TotalRows != 1 || len(result.Diagnostics.DDLEvents) != 0 {
		t.Fatalf("filtered result retained excluded DDL workload: %+v", result)
	}
}

func TestAnalyzerObjectFiltersDeriveRowsQueryDDLIdentity(t *testing.T) {
	base := time.Date(2026, 4, 19, 10, 0, 0, 0, time.UTC)
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "ROWS_QUERY", QuerySQL: "DROP TABLE dogfood.payments"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS_QUERY", QuerySQL: "ALTER TABLE dogfood.audit_log ADD COLUMN note TEXT"},
		{Timestamp: base.Add(2 * time.Second), EventType: "ROWS", Schema: "dogfood", Table: "audit_log", Operation: "INSERT", RowCount: 3},
	}
	opts := DefaultOptions()
	opts.IncludeSchemas = []string{"dogfood"}
	opts.ExcludeTables = []string{"payments"}

	result, err := New(opts).Analyze(events)
	if err != nil {
		t.Fatalf("filtered analyze: %v", err)
	}
	if len(result.Diagnostics.DDLEvents) != 1 || result.Diagnostics.DDLEvents[0].Table != "audit_log" {
		t.Fatalf("filtered ROWS_QUERY DDL diagnostics = %+v, want only dogfood.audit_log", result.Diagnostics.DDLEvents)
	}
	if len(result.Tables) != 1 || result.Tables[0].Table != "audit_log" || result.Tables[0].DDLCount != 1 {
		t.Fatalf("filtered ROWS_QUERY DDL tables = %+v, want only audit_log with one DDL", result.Tables)
	}
}

func TestAnalyzerStreamingReportKeepsAlertReferencedEvidence(t *testing.T) {
	opts := DefaultOptions()
	opts.LargeTxnRows = 5
	a := New(opts)
	base := time.Date(2026, 4, 19, 10, 0, 0, 0, time.UTC)

	events := []model.NormalizedEvent{
		// small txn: won't trigger large alert
		{Timestamp: base, EventType: "BEGIN", TxnKey: "t1"},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", TxnKey: "t1", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 2},
		{Timestamp: base.Add(2 * time.Second), EventType: "XID", TxnKey: "t1"},
		// big txn: triggers large alert
		{Timestamp: base.Add(time.Minute), EventType: "BEGIN", TxnKey: "t2"},
		{Timestamp: base.Add(time.Minute + time.Second), EventType: "ROWS", TxnKey: "t2", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 100},
		{Timestamp: base.Add(time.Minute + 2*time.Second), EventType: "XID", TxnKey: "t2"},
	}
	for _, ev := range events {
		if err := a.Consume(ev); err != nil {
			t.Fatalf("Consume: %v", err)
		}
	}
	result, err := a.Finalize()
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}

	// txn-2 has 100 rows and should trigger a large_transaction alert
	var bigAlertFound bool
	var bigAlertTxnKey string
	for _, alert := range result.Alerts {
		if alert.Type == "large_transaction" && alert.TxnKey == "txn-2" {
			bigAlertFound = true
			bigAlertTxnKey = alert.TxnKey
		}
	}
	if !bigAlertFound {
		t.Fatalf("expected large_transaction alert for txn-2, got %v", result.Alerts)
	}

	var bigFindingHasEvidence bool
	for _, f := range result.Diagnostics.Findings {
		if f.TxnKey == bigAlertTxnKey && len(f.EvidenceRefs) > 0 {
			bigFindingHasEvidence = true
		}
	}
	if !bigFindingHasEvidence {
		t.Fatalf("expected evidence for %q in findings, got %v", bigAlertTxnKey, result.Diagnostics.Findings)
	}
}

func TestAnalyzerStreamingReportPatternDrilldownsBoundedDeterministic(t *testing.T) {
	opts := DefaultOptions()
	opts.LargeTxnRows = 2
	a := New(opts)
	base := time.Date(2026, 4, 19, 10, 0, 0, 0, time.UTC)

	// Build enough transactions to exercise pattern drilldown selection.
	for i := 0; i < 10; i++ {
		txnKey := fmt.Sprintf("txn-%d", i)
		events := []model.NormalizedEvent{
			{Timestamp: base.Add(time.Duration(i) * time.Minute), EventType: "BEGIN", TxnKey: txnKey},
			{Timestamp: base.Add(time.Duration(i)*time.Minute + time.Second), EventType: "ROWS", TxnKey: txnKey, Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 50 + i},
			{Timestamp: base.Add(time.Duration(i)*time.Minute + 2*time.Second), EventType: "XID", TxnKey: txnKey},
		}
		for _, ev := range events {
			if err := a.Consume(ev); err != nil {
				t.Fatalf("Consume: %v", err)
			}
		}
	}

	result, err := a.Finalize()
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}

	if len(result.PatternDrilldowns) > 2 {
		t.Fatalf("pattern drilldowns = %d, want <= 2", len(result.PatternDrilldowns))
	}
	for _, d := range result.PatternDrilldowns {
		if len(d.RepresentativeTransactions) > 2 {
			t.Fatalf("representative txns = %d, want <= 2", len(d.RepresentativeTransactions))
		}
	}
}
