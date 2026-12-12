package binlogviz

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlogviz/internal/clierr"
	"binlogviz/internal/i18n"
	snapshotpkg "binlogviz/internal/snapshot"
)

func TestNewRootCommand(t *testing.T) {
	cmd := NewRootCommand()
	if cmd.Use != "binlogviz" {
		t.Fatalf("unexpected root use: %s", cmd.Use)
	}
	got, _, _ := cmd.Find([]string{"snapshot"})
	if got == nil || got.Use != "snapshot" {
		t.Fatalf("expected snapshot subcommand to be registered, got %#v", got)
	}
	for _, subcommand := range []string{"save", "list", "show"} {
		found, _, err := cmd.Find([]string{"snapshot", subcommand})
		if err != nil {
			t.Fatalf("find snapshot %s: %v", subcommand, err)
		}
		if found == nil || found.Name() != subcommand {
			t.Fatalf("expected snapshot %s subcommand to be registered, got %#v", subcommand, found)
		}
	}
}

func TestNewRootCommandRegistersWorkflow(t *testing.T) {
	cmd := NewRootCommand()
	found, _, err := cmd.Find([]string{"workflow", "run"})
	if err != nil {
		t.Fatalf("find workflow run: %v", err)
	}
	if found == nil || found.Name() != "run" {
		t.Fatalf("expected workflow run subcommand, got %#v", found)
	}
}

func TestNewRootCommandRegistersWorkflowResume(t *testing.T) {
	cmd := NewRootCommand()
	found, _, err := cmd.Find([]string{"workflow", "resume"})
	if err != nil {
		t.Fatalf("find workflow resume: %v", err)
	}
	if found == nil || found.Name() != "resume" {
		t.Fatalf("expected workflow resume subcommand, got %#v", found)
	}
}

func TestNewRootCommandRegistersWorkflowValidate(t *testing.T) {
	cmd := NewRootCommand()
	found, _, err := cmd.Find([]string{"workflow", "validate"})
	if err != nil {
		t.Fatalf("find workflow validate: %v", err)
	}
	if found == nil || found.Name() != "validate" {
		t.Fatalf("expected workflow validate subcommand, got %#v", found)
	}
}

func TestNewRootCommandRegistersWorkflowDescribe(t *testing.T) {
	cmd := NewRootCommand()
	found, _, err := cmd.Find([]string{"workflow", "describe"})
	if err != nil {
		t.Fatalf("find workflow describe: %v", err)
	}
	if found == nil || found.Name() != "describe" {
		t.Fatalf("expected workflow describe subcommand, got %#v", found)
	}
}

func TestNewRootCommandRegistersWorkflowStatus(t *testing.T) {
	cmd := NewRootCommand()
	found, _, err := cmd.Find([]string{"workflow", "status"})
	if err != nil {
		t.Fatalf("find workflow status: %v", err)
	}
	if found == nil || found.Name() != "status" {
		t.Fatalf("expected workflow status subcommand, got %#v", found)
	}
}

func TestNewRootCommandRegistersWorkflowClean(t *testing.T) {
	cmd := NewRootCommand()
	found, _, err := cmd.Find([]string{"workflow", "clean"})
	if err != nil {
		t.Fatalf("find workflow clean: %v", err)
	}
	if found == nil || found.Name() != "clean" {
		t.Fatalf("expected workflow clean subcommand, got %#v", found)
	}
}

type failingWriter struct{ err error }

func (f failingWriter) Write([]byte) (int, error) {
	return 0, f.err
}

func TestStdoutWriteFailuresReturnKindOutput(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	boom := errors.New("write /dev/stdout: bad file descriptor")

	snapDir := t.TempDir()
	reportJSON := `{
  "report_version": 2,
  "summary": {"total_transactions": 1, "total_rows": 1, "total_events": 1, "start_time": "2026-04-09T10:00:00Z", "end_time": "2026-04-09T10:01:00Z", "duration": "1m0s"},
  "workload": {"tables": [], "operations": {}},
  "tables": [],
  "transactions": [],
  "patterns": [],
  "timeseries": {"tps_series": [], "rows_series": [], "events_series": [], "insert_event_series": [], "update_event_series": [], "delete_event_series": [], "ddl_event_series": [], "binlog_bytes_series": [], "txn_size_series_summary": {"buckets": []}},
  "diagnostics": {"file_coverage": {"selected": [], "skipped": []}, "ddl_events": [], "largest_transactions": [], "longest_transactions": [], "widest_transactions": [], "hot_intervals": [], "findings": []},
  "alerts": [],
  "warnings": 0,
  "snapshot": {"name": "s1", "label": "s1", "created_at": "2026-04-09T10:01:00Z", "binlogviz_version": "dev", "input_mode": "files", "input": {"files": [], "from_dir": "", "prefix": ""}, "window": {"start_time": "2026-04-09T10:00:00Z", "end_time": "2026-04-09T10:01:00Z"}, "filters": {"include_schema": [], "exclude_schema": [], "include_table": [], "exclude_table": []}}
}`
	if _, err := snapshotpkg.SaveJSON(snapDir, "s1", []byte(reportJSON)); err != nil {
		t.Fatal(err)
	}

	planPath := filepath.Join(t.TempDir(), "plan.yaml")
	planYAML := `version: 1
workflow:
  name: output-err-test
  output_dir: ./out
defaults:
  input:
    from_dir: /tmp
    prefix: mysql-bin.
windows:
  - name: week1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`
	if err := os.WriteFile(planPath, []byte(planYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	cleanDir := setupWorkflowCleanCommandFixture(t)
	exportZip := filepath.Join(t.TempDir(), "wf.zip")

	cases := []struct {
		name string
		args []string
	}{
		{"schema list", []string{"schema"}},
		{"schema version", []string{"schema", "version"}},
		{"snapshot list json", []string{"snapshot", "list", "--snapshot-dir", snapDir, "--format", "json"}},
		{"snapshot list text", []string{"snapshot", "list", "--snapshot-dir", snapDir, "--format", "text"}},
		{"snapshot show json", []string{"snapshot", "show", "s1", "--snapshot-dir", snapDir, "--format", "json"}},
		{"snapshot show text", []string{"snapshot", "show", "s1", "--snapshot-dir", snapDir, "--format", "text"}},
		{"workflow validate json", []string{"workflow", "validate", planPath, "--format", "json"}},
		{"workflow validate text", []string{"workflow", "validate", planPath, "--format", "text"}},
		{"workflow describe json", []string{"workflow", "describe", planPath, "--format", "json"}},
		{"workflow describe text", []string{"workflow", "describe", planPath, "--format", "text"}},
		{"workflow status json", []string{"workflow", "status", cleanDir, "--format", "json"}},
		{"workflow status text", []string{"workflow", "status", cleanDir, "--format", "text"}},
		{"workflow clean json", []string{"workflow", "clean", cleanDir, "--format", "json"}},
		{"workflow clean text", []string{"workflow", "clean", cleanDir, "--format", "text"}},
		{"workflow export json", []string{"workflow", "export", cleanDir, "--output", exportZip, "--format", "json"}},
		{"workflow export text", []string{"workflow", "export", cleanDir, "--output", exportZip, "--format", "text"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := NewRootCommand()
			cmd.SetOut(failingWriter{err: boom})
			cmd.SetErr(failingWriter{err: boom})
			cmd.SetArgs(tc.args)
			err := cmd.Execute()
			if err == nil {
				t.Fatalf("%v: expected output error, got nil", tc.args)
			}
			kind, _ := clierr.Of(err)
			if kind != clierr.KindOutput || clierr.Code(kind) != 8 {
				t.Fatalf("%v: got kind=%s code=%d (%v), want output (8)", tc.args, kind, clierr.Code(kind), err)
			}
		})
	}
}

func TestLangFlagAppliesBeforeCobraArgsValidation(t *testing.T) {
	t.Setenv("LANG", "C")
	t.Setenv("LC_ALL", "C")
	t.Cleanup(func() {
		langFlag = ""
		_ = i18n.Init("en")
	})

	t.Run("zh-CN localizes remote socket conflict in Args", func(t *testing.T) {
		_ = i18n.Init("en")
		cmd := NewRootCommand()
		cmd.SetArgs([]string{"--lang", "zh-CN", "analyze", "--socket=example.sock", "--host=localhost"})
		err := cmd.Execute()
		if err == nil {
			t.Fatal("expected usage error")
		}
		kind, _ := clierr.Of(err)
		if kind != clierr.KindUsage {
			t.Fatalf("kind = %s, want usage (%v)", kind, err)
		}
		if !strings.Contains(err.Error(), "不能与") {
			t.Fatalf("expected localized zh-CN error message, got %q", err.Error())
		}
	})

	t.Run("unknown lang falls back to English with stable usage kind", func(t *testing.T) {
		_ = i18n.Init("zh-CN")
		cmd := NewRootCommand()
		cmd.SetArgs([]string{"--lang", "xx-INVALID", "analyze", "--socket=example.sock", "--host=localhost"})
		err := cmd.Execute()
		if err == nil {
			t.Fatal("expected usage error")
		}
		kind, _ := clierr.Of(err)
		if kind != clierr.KindUsage {
			t.Fatalf("kind = %s, want usage (%v)", kind, err)
		}
		if strings.Contains(err.Error(), "不能与") {
			t.Fatalf("expected English fallback message, got %q", err.Error())
		}
	})
}
