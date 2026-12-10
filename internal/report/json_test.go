// Package report verifies JSON rendering schema stability and core fields.
package report

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/model"
)

func parseJSONMap(t *testing.T, out string) map[string]any {
	t.Helper()
	var parsed map[string]any
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	return parsed
}

func TestRenderJSONIncludesSnapshotWhenMetadataPresent(t *testing.T) {
	result := model.AnalysisResult{
		Snapshot: &model.Snapshot{
			Name:             "incident-window-2026-03-09",
			Label:            "current",
			CreatedAt:        time.Date(2026, 3, 9, 10, 15, 0, 0, time.UTC),
			BinlogvizVersion: "v1.2.3",
			InputMode:        "discovery",
			Input: model.SnapshotInput{
				Files:   []string{"mysql-bin.000123"},
				FromDir: "/var/lib/mysql",
				Prefix:  "mysql-bin.",
			},
			Window: model.SnapshotWindow{
				StartTime: time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC),
				EndTime:   time.Date(2026, 3, 9, 10, 30, 0, 0, time.UTC),
			},
			Filters: model.SnapshotFilters{
				IncludeSchemas: []string{"shop"},
				ExcludeTables:  []string{"shop.temp_*"},
			},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parsed := parseJSONMap(t, out)
	snapshot, ok := parsed["snapshot"].(map[string]any)
	if !ok {
		t.Fatalf("expected 'snapshot' object, got %v", parsed["snapshot"])
	}

	if _, ok := snapshot["metadata"]; ok {
		t.Fatalf("did not expect nested metadata wrapper, got %v", snapshot["metadata"])
	}

	expectedFields := []string{"name", "label", "created_at", "binlogviz_version", "input_mode", "input", "window", "filters"}
	for _, field := range expectedFields {
		if _, ok := snapshot[field]; !ok {
			t.Fatalf("expected snapshot field %q", field)
		}
	}
	if snapshot["name"] != "incident-window-2026-03-09" {
		t.Fatalf("expected snapshot name to be rendered, got %v", snapshot["name"])
	}
	if snapshot["label"] != "current" {
		t.Fatalf("expected snapshot label to be rendered, got %v", snapshot["label"])
	}
	if snapshot["created_at"] != "2026-03-09T10:15:00Z" {
		t.Fatalf("expected created_at to be rendered, got %v", snapshot["created_at"])
	}

	input, ok := snapshot["input"].(map[string]any)
	if !ok {
		t.Fatalf("expected input object, got %v", snapshot["input"])
	}
	files, ok := input["files"].([]any)
	if !ok || len(files) != 1 || files[0] != "mysql-bin.000123" {
		t.Fatalf("expected input.files to contain one file, got %v", input["files"])
	}

	window, ok := snapshot["window"].(map[string]any)
	if !ok {
		t.Fatalf("expected window object, got %v", snapshot["window"])
	}
	if window["start_time"] != "2026-03-09T10:00:00Z" {
		t.Fatalf("expected window.start_time to be rendered, got %v", window["start_time"])
	}

	filters, ok := snapshot["filters"].(map[string]any)
	if !ok {
		t.Fatalf("expected filters object, got %v", snapshot["filters"])
	}
	includeSchemas, ok := filters["include_schema"].([]any)
	if !ok || len(includeSchemas) != 1 || includeSchemas[0] != "shop" {
		t.Fatalf("expected filters.include_schema to contain shop, got %v", filters["include_schema"])
	}
}

func TestRenderJSONOmitsSnapshotWhenMetadataAbsent(t *testing.T) {
	result := model.AnalysisResult{}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parsed := parseJSONMap(t, out)
	if _, ok := parsed["snapshot"]; ok {
		t.Fatalf("expected snapshot to be omitted, got %v", parsed["snapshot"])
	}
}

func TestRenderJSONProducesValidObject(t *testing.T) {
	result := model.AnalysisResult{
		Summary: model.WorkloadSummary{
			TotalTransactions: 10,
			TotalRows:         1000,
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(out) == 0 || out[0] != '{' {
		t.Fatalf("expected JSON object, got: %s", out)
	}
}

func TestRenderJSONIncludesReportVersion(t *testing.T) {
	out, err := Render(model.AnalysisResult{}, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, `"report_version": 4`) {
		t.Fatalf("expected report_version in JSON, got: %s", out)
	}
}

func TestRenderJSONV3PreservesProvenanceIndependentlyOfSQLContext(t *testing.T) {
	result := model.AnalysisResult{
		Provenance: model.ReportProvenance{
			ServerIDs:      []uint32{7, 9},
			ServerVersions: []string{"11.8.3-MariaDB-log", "8.4.6"},
			ServerFlavors:  []string{"mariadb", "mysql"},
			MixedProducers: true,
		},
		Transactions: []model.Transaction{
			{
				TxnKey:        "txn-51",
				ServerID:      7,
				ServerVersion: "11.8.3-MariaDB-log",
				ServerFlavor:  "mariadb",
				GTID:          "0-7-1848",
				ThreadID:      1875,
				XID:           "3928",
				ActorUser:     "alice",
				ActorHost:     "db.local",
				QuerySummary:  "LOAD DATA INFILE '/tmp/orders.csv' INTO TABLE shop.orders",
				QueryContext:  model.NewQueryContext("LOAD DATA INFILE '/tmp/orders.csv' INTO TABLE shop.orders"),
			},
		},
	}

	out, err := RenderJSONWithOptions(result, Options{SQLContextMode: SQLContextOff})
	if err != nil {
		t.Fatalf("RenderJSONWithOptions: %v", err)
	}
	parsed := parseJSONMap(t, out)
	provenance := parsed["provenance"].(map[string]any)
	if provenance["mixed_producers"] != true || !reflect.DeepEqual(provenance["server_ids"], []any{float64(7), float64(9)}) {
		t.Fatalf("unexpected report provenance: %+v", provenance)
	}
	txn := parsed["transactions"].([]any)[0].(map[string]any)
	if txn["server_id"] != float64(7) || txn["gtid"] != "0-7-1848" || txn["thread_id"] != float64(1875) || txn["xid"] != "3928" {
		t.Fatalf("unexpected transaction provenance: %+v", txn)
	}
	if !reflect.DeepEqual(txn["actor"], map[string]any{"user": "alice", "host": "db.local"}) {
		t.Fatalf("unexpected actor evidence: %+v", txn["actor"])
	}
	for _, field := range []string{"query_summary", "query_sql", "query_truncated", "query_original_bytes"} {
		if _, ok := txn[field]; ok {
			t.Fatalf("off mode should omit %s without hiding provenance", field)
		}
	}
}

func TestRenderJSONV3OmitsUnknownIdentity(t *testing.T) {
	out, err := Render(model.AnalysisResult{Transactions: []model.Transaction{{TxnKey: "txn-unknown"}}}, Options{}, "json")
	if err != nil {
		t.Fatalf("RenderJSON: %v", err)
	}
	parsed := parseJSONMap(t, out)
	if _, ok := parsed["provenance"]; ok {
		t.Fatal("unknown report provenance must be omitted")
	}
	txn := parsed["transactions"].([]any)[0].(map[string]any)
	for _, field := range []string{"server_id", "server_version", "server_flavor", "gtid", "thread_id", "xid", "actor"} {
		if _, ok := txn[field]; ok {
			t.Fatalf("unknown identity field %s must be omitted", field)
		}
	}
}

func TestRenderJSONIncludesPatternsTopLevelField(t *testing.T) {
	out, err := Render(model.AnalysisResult{
		Patterns: []model.PatternStats{
			{
				PatternKey:          "tables=shop.orders|ops=INSERT|shape=small",
				Label:               "shop.orders / INSERT / small batch",
				TotalRows:           12,
				TxnCount:            3,
				EventCount:          6,
				ShareOfRows:         0.6,
				ShareOfTransactions: 0.5,
				AvgRowsPerTxn:       4,
				Tables:              map[string]int{"shop.orders": 12},
				Operations:          map[string]int{"INSERT": 12},
			},
		},
	}, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, `"patterns": [`) {
		t.Fatalf("expected patterns top-level array, got: %s", out)
	}
}

func TestRenderJSONPatternsUsesEmptyArrayWhenAbsent(t *testing.T) {
	out, err := Render(model.AnalysisResult{}, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, `"patterns": []`) {
		t.Fatalf("expected empty patterns array, got: %s", out)
	}
}

func TestRenderJSONIncludesSummary(t *testing.T) {
	result := model.AnalysisResult{
		Summary: model.WorkloadSummary{
			TotalTransactions: 5,
			TotalRows:         500,
			TotalEvents:       25,
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}

	summary, ok := parsed["summary"].(map[string]any)
	if !ok {
		t.Fatal("expected 'summary' object")
	}
	if summary["total_transactions"].(float64) != 5 {
		t.Fatalf("expected total_transactions=5, got %v", summary["total_transactions"])
	}
}

func TestRenderJSONIncludesTables(t *testing.T) {
	result := model.AnalysisResult{
		Tables: []model.TableStats{
			{Schema: "shop", Table: "orders", TotalRows: 100},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}

	tables, ok := parsed["tables"].([]any)
	if !ok || len(tables) != 1 {
		t.Fatalf("expected 'tables' array with 1 element, got %v", parsed["tables"])
	}
}

func TestRenderJSONPreservesAllTablesWithDisplayLimits(t *testing.T) {
	result := model.AnalysisResult{
		Tables: []model.TableStats{
			{Schema: "shop", Table: "orders", TotalRows: 4},
			{Schema: "shop", Table: "payments", TotalRows: 2},
		},
	}

	out, err := RenderJSONWithOptions(result, Options{TopN: 1, TopTables: 1, TopTablesSet: true})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	tables := parseJSONMap(t, out)["tables"].([]any)
	if len(tables) != 2 {
		t.Fatalf("expected JSON to retain all tables, got %d", len(tables))
	}
}

func TestRenderJSONExposesUpdateEventsAndRows(t *testing.T) {
	result := model.AnalysisResult{
		Tables: []model.TableStats{{
			Schema:       "testdb",
			Table:        "users",
			TotalRows:    4,
			InsertRows:   2,
			UpdateRows:   1,
			UpdateEvents: 1,
			DeleteRows:   1,
		}},
		Diagnostics: model.Diagnostics{
			InputFormatGuess:      "STATEMENT",
			IgnoredQueryDMLEvents: 5,
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	parsed := parseJSONMap(t, out)
	tables := parsed["tables"].([]any)
	table := tables[0].(map[string]any)
	if table["update_rows"].(float64) != 1 {
		t.Fatalf("update_rows=%v, want 1", table["update_rows"])
	}
	if table["update_events"].(float64) != 1 {
		t.Fatalf("update_events=%v, want 1", table["update_events"])
	}
	diagnostics := parsed["diagnostics"].(map[string]any)
	if diagnostics["input_format_guess"] != "STATEMENT" {
		t.Fatalf("input_format_guess=%v", diagnostics["input_format_guess"])
	}
	if diagnostics["ignored_query_dml_events"].(float64) != 5 {
		t.Fatalf("ignored_query_dml_events=%v", diagnostics["ignored_query_dml_events"])
	}
	if _, ok := diagnostics["ignored_query_events"]; ok {
		t.Fatalf("ignored_query_events must be omitted when zero, got %v", diagnostics["ignored_query_events"])
	}
}

func TestRenderJSONIncludesOptionalOpenExplicitGroupCount(t *testing.T) {
	out, err := Render(model.AnalysisResult{
		Diagnostics: model.Diagnostics{OpenExplicitGroups: 1},
	}, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	diagnostics := parseJSONMap(t, out)["diagnostics"].(map[string]any)
	if diagnostics["open_explicit_groups"].(float64) != 1 {
		t.Fatalf("open_explicit_groups=%v, want 1", diagnostics["open_explicit_groups"])
	}
}

func TestRenderJSONIncludesOpenDMLAndDurationBuckets(t *testing.T) {
	start := time.Date(2026, 10, 2, 1, 0, 0, 0, time.UTC)
	out, err := Render(model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			DDLEvents: []model.DDLEvent{{
				Timestamp:     start,
				Operation:     "DROP TABLE",
				Schema:        "shop",
				Table:         "orders",
				Statement:     "DROP TABLE shop.orders",
				BinlogPath:    "mysql-bin.000001",
				PositionStart: 10,
				PositionEnd:   40,
			}},
			OpenDMLGroups: []model.OpenDMLGroup{{
				TxnKey:          "txn-open",
				GTID:            "gtid:1",
				StartTime:       start,
				EndTime:         start.Add(45 * time.Second),
				Duration:        45 * time.Second,
				TotalRows:       4,
				Tables:          map[string]int{"shop.orders": 4},
				BinlogPathStart: "mysql-bin.000001",
				PositionStart:   40,
				PositionEnd:     90,
			}},
			DurationBuckets: []model.DurationBucket{{Label: ">=30s", TxnCount: 1}},
			LargestByteTransactions: []model.Transaction{{
				TxnKey: "txn-bytes", BinlogBytes: 2048, TotalRows: 1, Duration: time.Second,
			}},
		},
	}, Options{}, "json")
	if err != nil {
		t.Fatalf("RenderJSON: %v", err)
	}
	diagnostics := parseJSONMap(t, out)["diagnostics"].(map[string]any)
	ddl := diagnostics["ddl_events"].([]any)
	if len(ddl) != 1 || ddl[0].(map[string]any)["operation"] != "DROP TABLE" {
		t.Fatalf("ddl_events = %#v", diagnostics["ddl_events"])
	}
	groups := diagnostics["open_dml_groups"].([]any)
	group := groups[0].(map[string]any)
	if group["txn_key"] != "txn-open" || group["total_rows"].(float64) != 4 || group["duration"] != "45s" {
		t.Fatalf("open_dml_groups = %#v", groups)
	}
	if group["note"] != model.OpenDMLNote {
		t.Fatalf("note = %v", group["note"])
	}
	buckets := diagnostics["duration_buckets"].([]any)
	if buckets[0].(map[string]any)["label"] != ">=30s" {
		t.Fatalf("duration_buckets = %#v", buckets)
	}
	bytes := diagnostics["largest_byte_transactions"].([]any)
	if bytes[0].(map[string]any)["txn_key"] != "txn-bytes" {
		t.Fatalf("largest_byte_transactions = %#v", bytes)
	}
}

func TestRenderJSONOmitsEmptyDBAEvidence(t *testing.T) {
	out, err := Render(model.AnalysisResult{}, Options{}, "json")
	if err != nil {
		t.Fatalf("RenderJSON: %v", err)
	}
	diagnostics := parseJSONMap(t, out)["diagnostics"].(map[string]any)
	for _, key := range []string{"open_dml_groups", "duration_buckets", "largest_byte_transactions"} {
		if _, ok := diagnostics[key]; ok {
			t.Fatalf("%s must be omitted when empty", key)
		}
	}
	if _, ok := diagnostics["ddl_events"]; !ok {
		t.Fatal("ddl_events stays the DDL timeline field")
	}
}

func TestRenderJSONOmitsOpenExplicitGroupsWhenZero(t *testing.T) {
	out, err := Render(model.AnalysisResult{}, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	diagnostics := parseJSONMap(t, out)["diagnostics"].(map[string]any)
	if _, ok := diagnostics["open_explicit_groups"]; ok {
		t.Fatalf("open_explicit_groups must be omitted when zero, got %v", diagnostics["open_explicit_groups"])
	}
}

func TestRenderJSONIncludesOptionalIgnoredQueryCount(t *testing.T) {
	out, err := Render(model.AnalysisResult{
		Diagnostics: model.Diagnostics{IgnoredQueryEvents: 3},
	}, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	diagnostics := parseJSONMap(t, out)["diagnostics"].(map[string]any)
	if diagnostics["ignored_query_events"].(float64) != 3 {
		t.Fatalf("ignored_query_events=%v, want 3", diagnostics["ignored_query_events"])
	}
	if diagnostics["ignored_query_dml_events"].(float64) != 0 {
		t.Fatalf("ignored_query_dml_events=%v, want 0", diagnostics["ignored_query_dml_events"])
	}
}

func TestRenderJSONIncludesTransactions(t *testing.T) {
	result := model.AnalysisResult{
		Transactions: []model.Transaction{
			{TxnKey: "txn-1", TotalRows: 50, Duration: 5 * time.Second},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}

	txn, ok := parsed["transactions"].([]any)
	if !ok || len(txn) != 1 {
		t.Fatalf("expected 'transactions' array with 1 element")
	}
}

func TestRenderJSONReportsTransactionListCounts(t *testing.T) {
	result := model.AnalysisResult{
		Summary: model.WorkloadSummary{TotalTransactions: 12},
		Transactions: []model.Transaction{
			{TxnKey: "txn-1"},
			{TxnKey: "txn-2"},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	parsed := parseJSONMap(t, out)
	if parsed["transactions_listed"] != float64(2) {
		t.Fatalf("transactions_listed = %v, want 2", parsed["transactions_listed"])
	}
	if parsed["transactions_omitted"] != float64(10) {
		t.Fatalf("transactions_omitted = %v, want 10", parsed["transactions_omitted"])
	}
}
func TestRenderJSONIncludesXAIdentifier(t *testing.T) {
	result := model.AnalysisResult{
		Transactions: []model.Transaction{{
			TxnKey: "txn-1",
			XAXID:  "X'6276742d3537',X'',1",
		}},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	txn := parsed["transactions"].([]any)[0].(map[string]any)
	if txn["xa_xid"] != "X'6276742d3537',X'',1" {
		t.Fatalf("xa_xid=%v, want preserved MariaDB XA identifier", txn["xa_xid"])
	}
}

func TestRenderJSONIncludesMinutes(t *testing.T) {
	result := model.AnalysisResult{
		Minutes: []model.MinuteBucket{
			{Minute: time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC), TotalRows: 100},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(out, "minutes") {
		t.Fatal("expected 'minutes' field in JSON")
	}
}

func TestRenderJSONIncludesAlerts(t *testing.T) {
	result := model.AnalysisResult{
		Alerts: []model.Alert{
			{Type: "large_transaction", Severity: "warning", Message: "test alert"},
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}

	alerts, ok := parsed["alerts"].([]any)
	if !ok || len(alerts) != 1 {
		t.Fatalf("expected 'alerts' array with 1 element")
	}
}

func TestRenderJSONHandlesEmptyResult(t *testing.T) {
	result := model.AnalysisResult{}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}

	// All sections should be present
	expectedFields := []string{"summary", "tables", "transactions", "minutes", "alerts"}
	for _, field := range expectedFields {
		if _, ok := parsed[field]; !ok {
			t.Fatalf("expected field %q in JSON", field)
		}
	}
}

func TestRenderJSONFieldNamesAreStable(t *testing.T) {
	// Verify field names are snake_case and script-friendly
	result := model.AnalysisResult{
		Summary: model.WorkloadSummary{
			TotalTransactions: 1,
			TotalRows:         100,
			TotalEvents:       10,
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Check for expected snake_case field names
	expectedFields := []string{
		"total_transactions",
		"total_rows",
		"total_events",
	}
	for _, field := range expectedFields {
		if !strings.Contains(out, field) {
			t.Fatalf("expected snake_case field %q in JSON", field)
		}
	}
}

func TestRenderJSONTimeFormat(t *testing.T) {
	// Verify times are in ISO 8601 format
	startTime := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	result := model.AnalysisResult{
		Summary: model.WorkloadSummary{
			StartTime: startTime,
		},
	}

	out, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Should contain ISO 8601 format
	if !strings.Contains(out, "2026-03-09T10:00:00") {
		t.Fatalf("expected ISO 8601 time format, got: %s", out)
	}
}
