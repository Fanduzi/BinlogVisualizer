// Package binlogviz validates the deprecated --detail-store transition flag contract.
package binlogviz

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"binlogviz/internal/clierr"
)

func TestAnalyzeAcceptsDetailStoreFlag(t *testing.T) {
	cmd := newAnalyzeCommand()
	flag := cmd.Flags().Lookup("detail-store")
	if flag == nil {
		t.Fatal("expected --detail-store flag")
	}
	if flag.DefValue != "none" {
		t.Fatalf("default --detail-store = %q, want %q", flag.DefValue, "none")
	}
}

func TestValidateAnalyzeOptionsAcceptsDetailStoreNone(t *testing.T) {
	if err := validateAnalyzeOptions(&analyzeOptions{detailStore: "none"}); err != nil {
		t.Fatalf("validateAnalyzeOptions(none) returned error: %v", err)
	}
}

func TestValidateAnalyzeOptionsRejectsRemovedDetailStoreDuckDB(t *testing.T) {
	for _, value := range []string{"duckdb", "DuckDB", " duckdb "} {
		t.Run(value, func(t *testing.T) {
			err := validateAnalyzeOptions(&analyzeOptions{detailStore: value})
			if err == nil {
				t.Fatalf("expected error for --detail-store %q", value)
			}
			if kind, _ := ErrorKind(err); kind != clierr.KindUsage {
				t.Fatalf("error kind = %q, want %q (%v)", kind, clierr.KindUsage, err)
			}
			msg := err.Error()
			if !strings.Contains(msg, "--detail-store duckdb has been removed") || !strings.Contains(msg, "--detail-store none") {
				t.Fatalf("expected actionable migration message, got: %v", err)
			}
		})
	}
}

func TestValidateAnalyzeOptionsRejectsInvalidDetailStore(t *testing.T) {
	for _, value := range []string{"", "invalid", "sqlite"} {
		t.Run(value, func(t *testing.T) {
			err := validateAnalyzeOptions(&analyzeOptions{detailStore: value})
			if err == nil {
				t.Fatalf("expected error for --detail-store %q", value)
			}
			if kind, _ := ErrorKind(err); kind != clierr.KindUsage {
				t.Fatalf("error kind = %q, want %q (%v)", kind, clierr.KindUsage, err)
			}
			if !strings.Contains(err.Error(), "invalid --detail-store") {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestAnalyzeCLIDetailStoreNoneAndDuckDBBehavior(t *testing.T) {
	fixture := filepath.Join("testdata", "minimal.binlog")

	stdout, _, err := captureStdoutStderrRun(t, func() error {
		cmd := NewRootCommand()
		cmd.SetArgs([]string{"analyze", fixture, "--detail-store", "none", "--format", "json"})
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("analyze --detail-store none failed: %v", err)
	}
	if !json.Valid([]byte(stdout)) {
		t.Fatalf("stdout must be valid json, got %s", stdout)
	}

	_, _, err = captureStdoutStderrRun(t, func() error {
		cmd := NewRootCommand()
		cmd.SetArgs([]string{"analyze", fixture, "--detail-store", "duckdb", "--format", "json"})
		return cmd.Execute()
	})
	if err == nil {
		t.Fatal("expected analyze --detail-store duckdb to fail")
	}
	if code := ExitCode(err); code != 3 {
		t.Fatalf("exit code = %d, want 3 (err=%v)", code, err)
	}
	if !strings.Contains(err.Error(), "--detail-store duckdb has been removed") {
		t.Fatalf("unexpected error message: %v", err)
	}
}
