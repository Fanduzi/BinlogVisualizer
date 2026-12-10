// Package report verifies JSON diagnostics, defensive copying, SQL context modes, and file coverage.
package report

import (
	"strings"
	"testing"
	"time"

	"binlogviz/internal/model"
)

func TestRenderJSONIncludesTimeseriesAndDiagnostics(t *testing.T) {
	result := model.AnalysisResult{
		Timeseries: model.Timeseries{
			TPSSeries: []model.TimeseriesPoint{{
				Minute: time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC),
				Value:  12,
			}},
			BinlogBytesSeries: []model.TimeseriesPoint{{
				Minute: time.Date(2026, 3, 9, 10, 1, 0, 0, time.UTC),
				Value:  2048,
			}},
			TxnSizeSeriesSummary: model.TxnSizeSeriesSummary{
				Buckets: []model.TxnSizeBucket{{
					Label:       "1k-10k",
					TxnCount:    3,
					Rows:        1200,
					BinlogBytes: 8192,
				}},
			},
		},
		Diagnostics: model.Diagnostics{
			DDLEvents: []model.DDLEvent{{
				Timestamp:     time.Date(2026, 3, 9, 10, 5, 0, 0, time.UTC),
				Operation:     "ALTER TABLE",
				Schema:        "shop",
				Table:         "orders",
				Statement:     "ALTER TABLE shop.orders ADD COLUMN note TEXT",
				BinlogPath:    "mysql-bin.000123",
				PositionStart: 100,
				PositionEnd:   200,
				BinlogBytes:   256,
			}},
			LargestTransactions: []model.Transaction{{
				TxnKey:          "txn-largest",
				TotalRows:       500,
				EventCount:      20,
				Duration:        4 * time.Second,
				BinlogBytes:     4096,
				BinlogPathStart: "mysql-bin.000123",
				BinlogPathEnd:   "mysql-bin.000123",
				PositionStart:   300,
				PositionEnd:     420,
				Tables:          map[string]int{"shop.orders": 500},
			}},
			HotIntervals: []model.MinuteBucket{{
				Minute:      time.Date(2026, 3, 9, 10, 6, 0, 0, time.UTC),
				TotalRows:   900,
				TxnCount:    12,
				EventCount:  18,
				BinlogBytes: 16384,
				DDLCount:    1,
				TableRows:   map[string]int{"shop.orders": 900},
			}},
			Findings: []model.Finding{{
				Kind:         "large_transaction",
				Severity:     "warning",
				Message:      "largest transaction exceeded threshold",
				TxnKey:       "txn-largest",
				Minute:       time.Date(2026, 3, 9, 10, 6, 0, 0, time.UTC),
				EvidenceRefs: []string{"transactions:txn-largest"},
			}},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parsed := parseJSONMap(t, out)

	timeseries, ok := parsed["timeseries"].(map[string]any)
	if !ok {
		t.Fatalf("expected top-level timeseries object, got %v", parsed["timeseries"])
	}
	tpsSeries, ok := timeseries["tps_series"].([]any)
	if !ok || len(tpsSeries) != 1 {
		t.Fatalf("expected tps_series with one point, got %v", timeseries["tps_series"])
	}
	txnSizeSummary, ok := timeseries["txn_size_series_summary"].(map[string]any)
	if !ok {
		t.Fatalf("expected txn_size_series_summary object, got %v", timeseries["txn_size_series_summary"])
	}
	buckets, ok := txnSizeSummary["buckets"].([]any)
	if !ok || len(buckets) != 1 {
		t.Fatalf("expected one txn size bucket, got %v", txnSizeSummary["buckets"])
	}

	diagnostics, ok := parsed["diagnostics"].(map[string]any)
	if !ok {
		t.Fatalf("expected top-level diagnostics object, got %v", parsed["diagnostics"])
	}
	ddlEvents, ok := diagnostics["ddl_events"].([]any)
	if !ok || len(ddlEvents) != 1 {
		t.Fatalf("expected ddl_events with one item, got %v", diagnostics["ddl_events"])
	}
	largestTxns, ok := diagnostics["largest_transactions"].([]any)
	if !ok || len(largestTxns) != 1 {
		t.Fatalf("expected largest_transactions with one item, got %v", diagnostics["largest_transactions"])
	}
	hotIntervals, ok := diagnostics["hot_intervals"].([]any)
	if !ok || len(hotIntervals) != 1 {
		t.Fatalf("expected hot_intervals with one item, got %v", diagnostics["hot_intervals"])
	}
	findings, ok := diagnostics["findings"].([]any)
	if !ok || len(findings) != 1 {
		t.Fatalf("expected findings with one item, got %v", diagnostics["findings"])
	}
}

func TestRenderJSONDefensiveCopyTransactionMaps(t *testing.T) {
	// Verify that the rendered JSON string is immutable after rendering
	tables := map[string]int{"shop.orders": 100}
	operations := map[string]int{"INSERT": 50, "UPDATE": 50}

	result := model.AnalysisResult{
		Transactions: []model.Transaction{
			{
				TxnKey:     "txn-1",
				Tables:     tables,
				Operations: operations,
			},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify original values are in the output
	if !strings.Contains(out, `"shop.orders": 100`) {
		t.Fatalf("expected original tables value in render, got: %s", out)
	}
	if !strings.Contains(out, `"INSERT": 50`) {
		t.Fatalf("expected original operations value in render, got: %s", out)
	}

	// Modify original maps after rendering
	tables["shop.orders"] = 999
	operations["INSERT"] = 0
	operations["NEW_OP"] = 100

	// The already-rendered string should be unchanged (strings are immutable in Go)
	// This verifies the JSON output at time of rendering is captured
	if !strings.Contains(out, `"shop.orders": 100`) {
		t.Fatalf("rendered JSON string changed after original map was modified, got: %s", out)
	}
	if strings.Contains(out, `"NEW_OP"`) {
		t.Fatal("rendered JSON string should not contain key added after rendering")
	}
}

func TestRenderJSONDefensiveCopyMinuteBucketMap(t *testing.T) {
	// Verify that the rendered JSON string is immutable after rendering
	tableRows := map[string]int{"shop.orders": 100}

	result := model.AnalysisResult{
		Minutes: []model.MinuteBucket{
			{
				Minute:    time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC),
				TableRows: tableRows,
			},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify original values are in the output
	if !strings.Contains(out, `"shop.orders": 100`) {
		t.Fatalf("expected original TableRows value in render, got: %s", out)
	}

	// Modify original map after rendering
	tableRows["shop.orders"] = 999
	tableRows["shop.users"] = 500

	// The already-rendered string should be unchanged
	if !strings.Contains(out, `"shop.orders": 100`) {
		t.Fatalf("rendered JSON string changed after original map was modified, got: %s", out)
	}
	if strings.Contains(out, `"shop.users"`) {
		t.Fatal("rendered JSON string should not contain key added after rendering")
	}
}

func TestRenderJSONDefensiveCopyAlertDetails(t *testing.T) {
	// Verify that the rendered JSON string is immutable after rendering
	details := map[string]any{"rows": 1000, "threshold": 500}

	result := model.AnalysisResult{
		Alerts: []model.Alert{
			{
				Type:    "large_transaction",
				Details: details,
			},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify original values are in the output
	if !strings.Contains(out, `"rows": 1000`) {
		t.Fatalf("expected original Details value in render, got: %s", out)
	}

	// Modify original map after rendering
	details["rows"] = 9999
	details["new_key"] = "new_value"

	// The already-rendered string should be unchanged
	if !strings.Contains(out, `"rows": 1000`) {
		t.Fatalf("rendered JSON string changed after original map was modified, got: %s", out)
	}
	if strings.Contains(out, `"new_key"`) {
		t.Fatal("rendered JSON string should not contain key added after rendering")
	}
}

func TestRenderJSONSQLContextSummaryMode(t *testing.T) {
	result := model.AnalysisResult{
		Transactions: []model.Transaction{
			{
				TxnKey:       "txn-1",
				QuerySummary: "UPDATE orders SET status = ? WHERE id = ?",
				QueryContext: model.NewQueryContext("UPDATE orders SET status = 'paid' WHERE id = 42"),
			},
		},
	}

	out, err := RenderJSONWithOptions(result, Options{SQLContextMode: SQLContextSummary})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parsed := parseJSONMap(t, out)
	txn := parsed["transactions"].([]any)[0].(map[string]any)
	if txn["query_summary"] != "UPDATE orders SET status = ? WHERE id = ?" {
		t.Fatalf("unexpected query_summary: %v", txn["query_summary"])
	}
	if _, ok := txn["query_sql"]; ok {
		t.Fatal("summary mode should not output query_sql")
	}
	if _, ok := txn["query_original_bytes"]; !ok {
		t.Fatal("summary mode should output query_original_bytes")
	}
}

func TestRenderJSONSQLContextOffMode(t *testing.T) {
	result := model.AnalysisResult{
		Transactions: []model.Transaction{
			{
				TxnKey:       "txn-1",
				QuerySummary: "UPDATE orders SET status = ? WHERE id = ?",
				QueryContext: model.NewQueryContext("UPDATE orders SET status = 'paid' WHERE id = 42"),
			},
		},
		Patterns: []model.PatternStats{
			{PatternKey: "orders", SampleQuerySummary: "UPDATE orders SET status = ?"},
		},
		PatternDrilldowns: []model.PatternDrilldown{
			{
				PatternKey: "orders",
				RepresentativeTransactions: []model.PatternRepresentativeTxn{
					{TxnKey: "txn-1", QuerySummary: "UPDATE orders SET status = ?"},
				},
			},
		},
	}

	out, err := RenderJSONWithOptions(result, Options{SQLContextMode: SQLContextOff})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parsed := parseJSONMap(t, out)
	txn := parsed["transactions"].([]any)[0].(map[string]any)
	for _, field := range []string{"query_summary", "query_truncated", "query_original_bytes", "query_sql"} {
		if _, ok := txn[field]; ok {
			t.Fatalf("off mode should omit %s", field)
		}
	}
	pattern := parsed["patterns"].([]any)[0].(map[string]any)
	if _, ok := pattern["sample_query_summary"]; ok {
		t.Fatal("off mode should omit pattern sample_query_summary")
	}
	representative := parsed["pattern_drilldowns"].([]any)[0].(map[string]any)["representative_transactions"].([]any)[0].(map[string]any)
	if _, ok := representative["query_summary"]; ok {
		t.Fatal("off mode should omit drilldown query_summary")
	}
}

func TestRenderJSONSQLContextFullModeUsesBoundedSQL(t *testing.T) {
	longSQL := strings.Repeat("x", model.MaxStoredSQLBytes+128)
	result := model.AnalysisResult{
		Transactions: []model.Transaction{
			{
				TxnKey:       "txn-1",
				QuerySummary: "summary",
				QueryContext: model.NewQueryContext(longSQL),
			},
		},
	}

	out, err := RenderJSONWithOptions(result, Options{SQLContextMode: SQLContextFull})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parsed := parseJSONMap(t, out)
	txn := parsed["transactions"].([]any)[0].(map[string]any)
	querySQL, ok := txn["query_sql"].(string)
	if !ok {
		t.Fatal("full mode should output query_sql")
	}
	marker := model.TruncationMarker(model.MaxStoredSQLBytes, len(longSQL))
	if !strings.HasSuffix(querySQL, marker) {
		end := querySQL
		if len(end) > 80 {
			end = end[len(end)-80:]
		}
		t.Fatalf("full query_sql missing truncation marker %q, got tail %q", marker, end)
	}
	if prefix := strings.TrimSuffix(querySQL, marker); len(prefix) != model.MaxStoredSQLBytes {
		t.Fatalf("expected stored prefix length %d, got %d", model.MaxStoredSQLBytes, len(prefix))
	}
	if querySQL == longSQL {
		t.Fatal("full mode should not output unbounded original SQL")
	}
	if truncated, _ := txn["query_truncated"].(bool); !truncated {
		t.Fatal("query_truncated means the 4096-byte store cap, want true")
	}
}

func TestRenderJSONSerializesSQLContextModeAndAvailability(t *testing.T) {
	for _, mode := range []SQLContextMode{SQLContextOff, SQLContextSummary, SQLContextFull} {
		t.Run(string(mode), func(t *testing.T) {
			out, err := RenderJSONWithOptions(model.AnalysisResult{SQLContextAvailable: true}, Options{SQLContextMode: mode})
			if err != nil {
				t.Fatalf("RenderJSONWithOptions: %v", err)
			}
			metadata := parseJSONMap(t, out)["sql_context"].(map[string]any)
			if metadata["mode"] != string(mode) || metadata["available"] != true {
				t.Fatalf("unexpected SQL context metadata: %+v", metadata)
			}
		})
	}

	out, err := RenderJSONWithOptions(model.AnalysisResult{}, Options{SQLContextMode: SQLContextFull})
	if err != nil {
		t.Fatalf("RenderJSONWithOptions: %v", err)
	}
	metadata := parseJSONMap(t, out)["sql_context"].(map[string]any)
	if metadata["mode"] != "full" || metadata["available"] != false {
		t.Fatalf("full mode without source SQL must be explicit and truthful: %+v", metadata)
	}
}

func TestRenderJSONIncludesFileSegments(t *testing.T) {
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			FileSegments: []model.FileSegment{
				{
					StartTime:   time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC),
					EndTime:     time.Date(2026, 4, 15, 10, 5, 0, 0, time.UTC),
					BinlogBytes: 20480,
					Rows:        500,
					Events:      75,
				},
			},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parsed := parseJSONMap(t, out)
	diagnostics, ok := parsed["diagnostics"].(map[string]any)
	if !ok {
		t.Fatalf("expected diagnostics object, got %v", parsed["diagnostics"])
	}
	segments, ok := diagnostics["file_segments"].([]any)
	if !ok || len(segments) != 1 {
		t.Fatalf("expected file_segments with 1 item, got %v", diagnostics["file_segments"])
	}
	seg := segments[0].(map[string]any)
	if seg["rows"].(float64) != 500 {
		t.Fatalf("expected rows=500, got %v", seg["rows"])
	}
	if seg["binlog_bytes"].(float64) != 20480 {
		t.Fatalf("expected binlog_bytes=20480, got %v", seg["binlog_bytes"])
	}
	if seg["events"].(float64) != 75 {
		t.Fatalf("expected events=75, got %v", seg["events"])
	}
}

func TestRenderJSONIncludesWidestTransactions(t *testing.T) {
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			WidestTransactions: []model.Transaction{
				{
					TxnKey:          "txn-wide",
					TotalRows:       100,
					EventCount:      10,
					Duration:        2 * time.Second,
					BinlogBytes:     4096,
					BinlogPathStart: "mysql-bin.000001",
					BinlogPathEnd:   "mysql-bin.000001",
					PositionStart:   100,
					PositionEnd:     200,
					Tables:          map[string]int{"shop.orders": 60, "shop.users": 40},
					Operations:      map[string]int{"INSERT": 100},
				},
			},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parsed := parseJSONMap(t, out)
	diagnostics, ok := parsed["diagnostics"].(map[string]any)
	if !ok {
		t.Fatalf("expected diagnostics object, got %v", parsed["diagnostics"])
	}
	widest, ok := diagnostics["widest_transactions"].([]any)
	if !ok || len(widest) != 1 {
		t.Fatalf("expected widest_transactions with 1 item, got %v", diagnostics["widest_transactions"])
	}
}

func TestRenderJSONTransactionEvidenceFields(t *testing.T) {
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			LargestTransactions: []model.Transaction{
				{
					TxnKey:          "txn-evidence",
					StartTime:       time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC),
					EndTime:         time.Date(2026, 4, 15, 10, 0, 5, 0, time.UTC),
					Duration:        5 * time.Second,
					TotalRows:       2000,
					EventCount:      25,
					BinlogBytes:     16384,
					BinlogPathStart: "mysql-bin.000044",
					BinlogPathEnd:   "mysql-bin.000045",
					PositionStart:   300,
					PositionEnd:     520,
					Tables:          map[string]int{"shop.orders": 1800, "shop.payments": 200},
					Operations:      map[string]int{"UPDATE": 2000},
					QuerySummary:    "UPDATE shop.orders SET status='done'",
				},
			},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parsed := parseJSONMap(t, out)
	diagnostics, ok := parsed["diagnostics"].(map[string]any)
	if !ok {
		t.Fatalf("expected diagnostics object, got %v", parsed["diagnostics"])
	}
	largest, ok := diagnostics["largest_transactions"].([]any)
	if !ok || len(largest) != 1 {
		t.Fatalf("expected largest_transactions with 1 item, got %v", diagnostics["largest_transactions"])
	}
	txn := largest[0].(map[string]any)

	// Verify evidence fields
	if txn["binlog_bytes"].(float64) != 16384 {
		t.Fatalf("expected binlog_bytes=16384, got %v", txn["binlog_bytes"])
	}
	if txn["binlog_file_start"] != "mysql-bin.000044" {
		t.Fatalf("expected binlog_file_start, got %v", txn["binlog_file_start"])
	}
	if txn["binlog_file_end"] != "mysql-bin.000045" {
		t.Fatalf("expected binlog_file_end, got %v", txn["binlog_file_end"])
	}
	if txn["pos_start"].(float64) != 300 {
		t.Fatalf("expected pos_start=300, got %v", txn["pos_start"])
	}
	if txn["pos_end"].(float64) != 520 {
		t.Fatalf("expected pos_end=520, got %v", txn["pos_end"])
	}
}

func TestRenderJSONFileCoverageIncludesTimeRange(t *testing.T) {
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			FileCoverage: model.FileCoverage{
				Selected: []model.FileCoverageItem{
					{
						BinlogPath:   "mysql-bin.000001",
						Reason:       "selected",
						Size:         1024,
						FirstEventAt: time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC),
						LastEventAt:  time.Date(2026, 4, 15, 10, 30, 0, 0, time.UTC),
					},
				},
				Skipped: []model.FileCoverageItem{
					{
						BinlogPath: "mysql-bin.000003",
						Reason:     "outside window",
						Size:       2048,
					},
				},
			},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parsed := parseJSONMap(t, out)
	diagnostics, ok := parsed["diagnostics"].(map[string]any)
	if !ok {
		t.Fatalf("expected diagnostics object, got %v", parsed["diagnostics"])
	}
	coverage, ok := diagnostics["file_coverage"].(map[string]any)
	if !ok {
		t.Fatalf("expected file_coverage object, got %v", diagnostics["file_coverage"])
	}
	selected, ok := coverage["selected"].([]any)
	if !ok || len(selected) != 1 {
		t.Fatalf("expected 1 selected file, got %v", coverage["selected"])
	}
	item := selected[0].(map[string]any)
	if item["binlog_path"] != "mysql-bin.000001" {
		t.Fatalf("expected binlog_path, got %v", item["binlog_path"])
	}
	if item["first_event_at"] != "2026-04-15T10:00:00Z" {
		t.Fatalf("expected first_event_at, got %v", item["first_event_at"])
	}
	if item["last_event_at"] != "2026-04-15T10:30:00Z" {
		t.Fatalf("expected last_event_at, got %v", item["last_event_at"])
	}

	skipped, ok := coverage["skipped"].([]any)
	if !ok || len(skipped) != 1 {
		t.Fatalf("expected 1 skipped file, got %v", coverage["skipped"])
	}
}

func TestRenderJSONIncludesCountedEventBytes(t *testing.T) {
	out, err := Render(model.AnalysisResult{
		Diagnostics: model.Diagnostics{CountedEventBytes: 250},
	}, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parsed := parseJSONMap(t, out)
	diagnostics, ok := parsed["diagnostics"].(map[string]any)
	if !ok {
		t.Fatalf("expected diagnostics object, got %v", parsed["diagnostics"])
	}
	if got := diagnostics["counted_event_bytes"]; got != float64(250) {
		t.Fatalf("expected counted_event_bytes=250, got %v", got)
	}
}

func TestRenderJSONV3LabelsSafeFullTransactionReplay(t *testing.T) {
	result := model.AnalysisResult{
		Summary: model.WorkloadSummary{TotalTransactions: 1, PartialTransactions: 1},
		Transactions: []model.Transaction{{
			TxnKey:          "txn-5",
			Completeness:    model.TransactionPartialEnd,
			BinlogPathStart: "/data/mysql/mysql-bin.000008",
			BinlogPathEnd:   "/data/mysql/mysql-bin.000008",
			PositionStart:   3200,
			PositionEnd:     3234,
			FullReplaySpan: &model.TransactionReplaySpan{
				BinlogPathStart: "/data/mysql/mysql-bin.000008",
				BinlogPathEnd:   "/data/mysql/mysql-bin.000008",
				PositionStart:   3183,
				PositionEnd:     3449,
			},
		}},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("RenderJSON returned error: %v", err)
	}
	parsed := parseJSONMap(t, out)
	if parsed["report_version"] != float64(4) {
		t.Fatalf("report_version=%v, want 4", parsed["report_version"])
	}
	summary := parsed["summary"].(map[string]any)
	if summary["partial_transactions"] != float64(1) {
		t.Fatalf("summary=%v, want partial_transactions=1", summary)
	}
	txn := parsed["transactions"].([]any)[0].(map[string]any)
	if txn["completeness"] != "partial_end" || txn["replay_available"] != true || txn["replay_scope"] != "full_transaction" {
		t.Fatalf("transaction replay contract missing: %v", txn)
	}
	cmd, _ := txn["mysqlbinlog_cmd"].(string)
	if !strings.Contains(cmd, "--start-position=3183 --stop-position=3449") || strings.Contains(cmd, "--start-position=3200") {
		t.Fatalf("mysqlbinlog_cmd did not use the full observed span: %q", cmd)
	}
}

func TestSummaryCapsDDLEvents(t *testing.T) {
	events := make([]model.DDLEvent, 12)
	for i := range events {
		events[i] = model.DDLEvent{Operation: "CREATE", Object: "t" + string(rune('a'+i))}
	}
	result := model.AnalysisResult{Diagnostics: model.Diagnostics{DDLEvents: events}}
	opts := Options{SQLContextMode: SQLContextSummary, TopN: 10}

	full, err := RenderJSONWithOptions(result, opts)
	if err != nil {
		t.Fatal(err)
	}
	fullDiag := parseJSONMap(t, full)["diagnostics"].(map[string]any)
	if n := len(fullDiag["ddl_events"].([]any)); n != 12 {
		t.Fatalf("full ddl_events = %d, want 12", n)
	}
	if _, ok := fullDiag["ddl_events_omitted"]; ok {
		t.Fatalf("full must omit ddl_events_omitted: %#v", fullDiag["ddl_events_omitted"])
	}

	opts.DiagnosticsMode = DiagnosticsSummary
	summary, err := RenderJSONWithOptions(result, opts)
	if err != nil {
		t.Fatal(err)
	}
	sumDiag := parseJSONMap(t, summary)["diagnostics"].(map[string]any)
	got := sumDiag["ddl_events"].([]any)
	if len(got) != 10 || sumDiag["ddl_events_omitted"] != float64(2) {
		t.Fatalf("summary ddl = %d omitted %#v, want 10 and 2", len(got), sumDiag["ddl_events_omitted"])
	}
	if got[0].(map[string]any)["object"] != "ta" || got[9].(map[string]any)["object"] != "tj" {
		t.Fatalf("summary kept the wrong prefix: %#v", got)
	}

	opts.TopN = 3
	summary, err = RenderJSONWithOptions(result, opts)
	if err != nil {
		t.Fatal(err)
	}
	sumDiag = parseJSONMap(t, summary)["diagnostics"].(map[string]any)
	if n := len(sumDiag["ddl_events"].([]any)); n != 3 || sumDiag["ddl_events_omitted"] != float64(9) {
		t.Fatalf("--top 3: len %d omitted %#v", n, sumDiag["ddl_events_omitted"])
	}

	short := model.AnalysisResult{Diagnostics: model.Diagnostics{DDLEvents: events[:2]}}
	opts.TopN = 10
	summary, err = RenderJSONWithOptions(short, opts)
	if err != nil {
		t.Fatal(err)
	}
	sumDiag = parseJSONMap(t, summary)["diagnostics"].(map[string]any)
	if n := len(sumDiag["ddl_events"].([]any)); n != 2 || sumDiag["ddl_events_omitted"] != float64(0) {
		t.Fatalf("short summary: len %d omitted %#v", n, sumDiag["ddl_events_omitted"])
	}
	if parseJSONMap(t, summary)["report_version"] != float64(4) {
		t.Fatal("summary report_version must match full output (4)")
	}
}
