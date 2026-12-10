// Package binlogviz validates analyze detail-store options and DuckDB temp-store lifecycle.
package binlogviz

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/detailstore"
)

func TestCreateDuckDBTempStoreCreatesAndCleansFiles(t *testing.T) {
	root := t.TempDir()

	store, cleanup, path, err := createDuckDBTempStore(root)
	if err != nil {
		if errors.Is(err, detailstore.ErrDuckDBRequiresCGO) {
			t.Skip(err.Error())
		}
		t.Fatalf("createDuckDBTempStore returned error: %v", err)
	}
	if store == nil {
		t.Fatal("expected non-nil store")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("expected DuckDB file at %s: %v", path, err)
	}
	if _, err := os.Stat(path + ".querysql.jsonl"); !os.IsNotExist(err) {
		t.Fatalf("expected no SQL context sidecar file, got err=%v", err)
	}

	if err := cleanup(); err != nil {
		t.Fatalf("cleanup returned error: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected DuckDB file to be removed, got err=%v", err)
	}
}

func TestRunAnalysisWithParserCleansDuckDBTempStoreOnFailure(t *testing.T) {
	root := t.TempDir()
	var createdPath string
	opts := analyzer.DefaultOptions()
	opts.DetailStoreMode = analyzer.DetailStoreDuckDB

	err := testAnalysis{parser: &mockParser{
		events: []binlog.RawEvent{
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 0, 0, time.UTC), EventType: "QUERY", Query: "BEGIN"},
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 1, 0, time.UTC), EventType: "WRITE_ROWS", Schema: "shop", Table: "orders", RowCount: 5},
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 2, 0, time.UTC), EventType: "QUERY", Query: "BEGIN"},
		},
	}, tempRoot: root, onStoreCreated: func(path string) {
		createdPath = path
	}}.run([]string{"dummy.binlog"}, opts, "text")
	if err != nil && (errors.Is(err, detailstore.ErrDuckDBRequiresCGO) || strings.Contains(err.Error(), "requires cgo")) {
		t.Skip(err.Error())
	}
	if err == nil {
		t.Fatal("expected analysis error")
	}
	if createdPath == "" {
		t.Fatal("expected created DuckDB path to be captured")
	}
	if _, statErr := os.Stat(createdPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected cleanup to remove DuckDB path on failure, got err=%v", statErr)
	}
}

func TestAnalyzeAcceptsDetailStoreFlag(t *testing.T) {
	cmd := newAnalyzeCommand()
	flags := cmd.Flags()
	if flags.Lookup("detail-store") == nil {
		t.Fatal("expected --detail-store flag")
	}
}

func TestBuildAnalyzerOptionsMapsDetailStoreMode(t *testing.T) {
	cliOpts := &analyzeOptions{detailStore: "duckdb"}
	got := buildAnalyzerOptions(cliOpts, time.Time{}, time.Time{})
	if got.DetailStoreMode != analyzer.DetailStoreDuckDB {
		t.Fatalf("DetailStoreMode = %q, want %q", got.DetailStoreMode, analyzer.DetailStoreDuckDB)
	}
}

func TestBuildAnalyzerOptionsDefaultsToNoDetailStore(t *testing.T) {
	cliOpts := &analyzeOptions{}
	got := buildAnalyzerOptions(cliOpts, time.Time{}, time.Time{})
	if got.DetailStoreMode != analyzer.DetailStoreNone {
		t.Fatalf("DetailStoreMode = %q, want %q", got.DetailStoreMode, analyzer.DetailStoreNone)
	}
}

func TestValidateAnalyzeOptionsRejectsInvalidDetailStore(t *testing.T) {
	err := validateAnalyzeOptions(&analyzeOptions{detailStore: "invalid"})
	if err == nil {
		t.Fatal("expected error for invalid detail-store mode")
	}
	if !strings.Contains(err.Error(), "invalid --detail-store") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRunAnalysisDetailStoreNoneDoesNotCreateDuckDBTempStore(t *testing.T) {
	opts := analyzer.DefaultOptions()
	var createdPath string
	mock := &mockParser{
		events: []binlog.RawEvent{
			{Timestamp: time.Date(2026, 4, 19, 10, 0, 0, 0, time.UTC), EventType: "QUERY", Query: "BEGIN"},
			{Timestamp: time.Date(2026, 4, 19, 10, 0, 1, 0, time.UTC), EventType: "WRITE_ROWS", Schema: "shop", Table: "orders", RowCount: 1},
			{Timestamp: time.Date(2026, 4, 19, 10, 0, 2, 0, time.UTC), EventType: "XID"},
		},
	}

	stdout, _, err := captureStdoutStderrRun(t, func() error {
		return testAnalysis{parser: mock, tempRoot: t.TempDir(), onStoreCreated: func(path string) {
			createdPath = path
		}}.run([]string{"dummy.binlog"}, opts, "json")
	})
	if err != nil {
		t.Fatalf("runAnalysisWithParserAndTempDir returned error: %v", err)
	}
	if createdPath != "" {
		t.Fatalf("detail-store=none created DuckDB temp store at %s", createdPath)
	}
	if !json.Valid([]byte(stdout)) {
		t.Fatalf("stdout must be valid json, got %s", stdout)
	}
}

func TestRunAnalysisDetailStoreDuckDBCreatesTempStore(t *testing.T) {
	opts := analyzer.DefaultOptions()
	opts.DetailStoreMode = analyzer.DetailStoreDuckDB
	var createdPath string
	mock := &mockParser{
		events: []binlog.RawEvent{
			{Timestamp: time.Date(2026, 4, 19, 10, 0, 0, 0, time.UTC), EventType: "QUERY", Query: "BEGIN"},
			{Timestamp: time.Date(2026, 4, 19, 10, 0, 1, 0, time.UTC), EventType: "WRITE_ROWS", Schema: "shop", Table: "orders", RowCount: 1},
			{Timestamp: time.Date(2026, 4, 19, 10, 0, 2, 0, time.UTC), EventType: "XID"},
		},
	}

	_, _, err := captureStdoutStderrRun(t, func() error {
		return testAnalysis{parser: mock, tempRoot: t.TempDir(), onStoreCreated: func(path string) {
			createdPath = path
		}}.run([]string{"dummy.binlog"}, opts, "json")
	})
	if err != nil {
		if errors.Is(err, detailstore.ErrDuckDBRequiresCGO) || strings.Contains(err.Error(), "requires cgo") {
			t.Skip(err.Error())
		}
		t.Fatalf("runAnalysisWithParserAndTempDir returned error: %v", err)
	}
	if createdPath == "" {
		t.Fatal("detail-store=duckdb did not create DuckDB temp store")
	}
}
