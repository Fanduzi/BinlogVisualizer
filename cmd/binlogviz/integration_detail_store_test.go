// Package binlogviz verifies that the removed pre-1.0 --detail-store flag is no longer accepted.
package binlogviz

import (
	"path/filepath"
	"strings"
	"testing"

	"binlogviz/internal/clierr"
)

func TestAnalyzeDoesNotRegisterDetailStoreFlag(t *testing.T) {
	cmd := newAnalyzeCommand()
	if flag := cmd.Flags().Lookup("detail-store"); flag != nil {
		t.Fatalf("expected --detail-store flag to be removed, still registered with default %q", flag.DefValue)
	}
}

func TestAnalyzeCLIRejectsRemovedDetailStoreFlag(t *testing.T) {
	fixture := filepath.Join("testdata", "minimal.binlog")

	for _, value := range []string{"none", "duckdb"} {
		t.Run(value, func(t *testing.T) {
			stdout, _, err := captureStdoutStderrRun(t, func() error {
				cmd := NewRootCommand()
				cmd.SetArgs([]string{"analyze", fixture, "--detail-store", value, "--format", "json"})
				return cmd.Execute()
			})
			if err == nil {
				t.Fatalf("expected analyze --detail-store %s to fail", value)
			}
			if stdout != "" {
				t.Fatalf("expected empty stdout on unknown flag, got %q", stdout)
			}
			if code := ExitCode(err); code != 3 {
				t.Fatalf("exit code = %d, want 3 (err=%v)", code, err)
			}
			if kind, _ := ErrorKind(err); kind != clierr.KindUsage {
				t.Fatalf("error kind = %q, want %q (err=%v)", kind, clierr.KindUsage, err)
			}
			if !strings.Contains(err.Error(), "unknown flag: --detail-store") {
				t.Fatalf("unexpected error message: %v", err)
			}
		})
	}
}
