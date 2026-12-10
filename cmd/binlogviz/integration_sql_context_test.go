// Package binlogviz validates analyze text and JSON SQL context presentation modes.
package binlogviz

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/detailstore"
	"binlogviz/internal/model"
	"binlogviz/internal/report"
)

func TestRunAnalysisTextSQLContextModes(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	result := &model.AnalysisResult{
		SQLContextAvailable: true,
		Transactions: []model.Transaction{
			{
				TxnKey:       "txn-1",
				TotalRows:    3,
				EventCount:   1,
				Duration:     time.Second,
				QuerySummary: "UPDATE users SET name = ? WHERE id = ?",
				QueryContext: model.NewQueryContext("UPDATE users SET name = 'alice' WHERE id = 7"),
			},
		},
	}
	tests := []struct {
		name string
		mode report.SQLContextMode
	}{
		{name: "summary", mode: report.SQLContextSummary},
		{name: "off", mode: report.SQLContextOff},
		{name: "full", mode: report.SQLContextFull},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := captureStdoutRun(t, func() error {
				return runAnalysisStreamingWithSnapshotDeps([]string{"dummy.binlog"}, analyzer.Options{}, report.Options{SQLContextMode: tt.mode}, "text", &mockParser{}, binlog.NormalizeRawEvent, func(opts analyzer.Options, store *detailstore.DuckDBStore) commandAnalyzer {
					return &fakeStreamingAnalyzer{finalResult: result}
				}, createDuckDBTempStore, "", nil, model.FileCoverage{}, "", "", outputDestination{}, nil, sqlOutput{})
			})

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !strings.Contains(out, "=== Summary ===") {
				t.Fatalf("expected diagnostic summary output, got: %s", out)
			}
			switch tt.mode {
			case report.SQLContextOff:
				if strings.Contains(out, "Query:") || strings.Contains(out, "UPDATE users") {
					t.Fatalf("off mode should omit query text, got: %s", out)
				}
			case report.SQLContextSummary:
				if !strings.Contains(out, "Query: UPDATE users SET name = ? WHERE id = ?") {
					t.Fatalf("summary mode should show the bounded query on the default text report, got: %s", out)
				}
				if strings.Contains(out, "name = 'alice'") {
					t.Fatalf("summary mode should not print full SQL, got: %s", out)
				}
			case report.SQLContextFull:
				if !strings.Contains(out, "Query: UPDATE users SET name = 'alice' WHERE id = 7") {
					t.Fatalf("full mode should show stored SQL on the default text report, got: %s", out)
				}
			}
		})
	}
}

func TestRunAnalysisJSONSQLContextModes(t *testing.T) {
	result := &model.AnalysisResult{
		SQLContextAvailable: true,
		Transactions: []model.Transaction{
			{
				TxnKey:       "txn-1",
				TotalRows:    3,
				EventCount:   1,
				Duration:     time.Second,
				QuerySummary: "UPDATE users SET name = ? WHERE id = ?",
				QueryContext: model.NewQueryContext("UPDATE users SET name = 'alice' WHERE id = 7"),
			},
		},
	}
	tests := []struct {
		name         string
		mode         report.SQLContextMode
		wantFields   []string
		omitFields   []string
		wantQuerySQL string
	}{
		{name: "summary", mode: report.SQLContextSummary, wantFields: []string{"query_summary", "query_truncated", "query_original_bytes"}, omitFields: []string{"query_sql"}},
		{name: "off", mode: report.SQLContextOff, omitFields: []string{"query_summary", "query_truncated", "query_original_bytes", "query_sql"}},
		{name: "full", mode: report.SQLContextFull, wantFields: []string{"query_summary", "query_truncated", "query_original_bytes", "query_sql"}, wantQuerySQL: "UPDATE users SET name = 'alice' WHERE id = 7"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stdout, err := captureStdoutRun(t, func() error {
				return runAnalysisStreamingWithSnapshotDeps([]string{"dummy.binlog"}, analyzer.Options{}, report.Options{SQLContextMode: tt.mode}, "json", &mockParser{}, binlog.NormalizeRawEvent, func(opts analyzer.Options, store *detailstore.DuckDBStore) commandAnalyzer {
					return &fakeStreamingAnalyzer{finalResult: result}
				}, createDuckDBTempStore, "", nil, model.FileCoverage{}, "", "", outputDestination{}, nil, sqlOutput{})
			})

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			var parsed map[string]any
			if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
				t.Fatalf("invalid JSON output: %v", err)
			}
			metadata := parsed["sql_context"].(map[string]any)
			if metadata["mode"] != string(tt.mode) || metadata["available"] != true {
				t.Fatalf("unexpected SQL context metadata: %+v", metadata)
			}
			txn := parsed["transactions"].([]any)[0].(map[string]any)
			for _, field := range tt.wantFields {
				if _, ok := txn[field]; !ok {
					t.Fatalf("expected field %q in output", field)
				}
			}
			for _, field := range tt.omitFields {
				if _, ok := txn[field]; ok {
					t.Fatalf("expected field %q to be omitted", field)
				}
			}
			if tt.wantQuerySQL != "" && txn["query_sql"] != tt.wantQuerySQL {
				t.Fatalf("unexpected query_sql: %v", txn["query_sql"])
			}
		})
	}
}

func TestRunAnalysisJSONReportsWarningsForTruncatedQueryContext(t *testing.T) {
	longSQL := "UPDATE users SET bio = '" + strings.Repeat("x", model.MaxStoredSQLBytes+256) + "' WHERE id = 7"

	mock := &mockParser{
		events: []binlog.RawEvent{
			{Timestamp: time.Date(2026, 3, 17, 10, 0, 0, 0, time.UTC), EventType: "QUERY", Query: "BEGIN"},
			{Timestamp: time.Date(2026, 3, 17, 10, 0, 1, 0, time.UTC), EventType: "ROWS_QUERY", QuerySQL: longSQL},
			{Timestamp: time.Date(2026, 3, 17, 10, 0, 2, 0, time.UTC), EventType: "UPDATE_ROWS", Schema: "shop", Table: "users", RowCount: 2},
			{Timestamp: time.Date(2026, 3, 17, 10, 0, 3, 0, time.UTC), EventType: "XID"},
		},
	}

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return testAnalysis{parser: mock}.run([]string{"dummy.binlog"}, analyzer.DefaultOptions(), "json")
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.TrimSpace(stderr) == "" {
		t.Fatal("expected progress/finalizing output on stderr")
	}

	var parsed struct {
		Warnings int `json:"warnings"`
	}
	if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
		t.Fatalf("decode analyze json: %v\n%s", err, stdout)
	}
	if parsed.Warnings != 1 {
		t.Fatalf("expected warnings=1 for truncated query context, got %d", parsed.Warnings)
	}
}
