// Package binlogviz validates analyze snapshot, compare, and trend end-to-end flows.
package binlogviz

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
	snapshotpkg "binlogviz/internal/snapshot"
)

func TestAnalyzeCommandJSONSnapshotFlowPersistsReportAndPrintsSavePath(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	fixture := mustFixturePath(t, "minimal.binlog")
	snapshotDir := t.TempDir()
	snapshotName := "incident_window"

	cmd := NewRootCommand()
	cmd.SetArgs([]string{
		"analyze",
		fixture,
		"--format", "json",
		"--snapshot-name", snapshotName,
		"--snapshot-dir", snapshotDir,
		"--workload-id", "orders-production",
		"--start", "2026-03-15T14:00:00Z",
		"--end", "2026-03-15T15:00:00Z",
		"--include-schema", "testdb",
	})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !json.Valid([]byte(stdout)) {
		t.Fatalf("stdout must be valid json, got: %s", stdout)
	}

	savedPath := filepath.Join(snapshotDir, snapshotName+".json")
	savedBytes, err := os.ReadFile(savedPath)
	if err != nil {
		t.Fatalf("read saved snapshot: %v", err)
	}
	if strings.TrimSpace(string(savedBytes)) != strings.TrimSpace(stdout) {
		t.Fatalf("saved snapshot content must match stdout\nsaved=%s\nstdout=%s", savedBytes, stdout)
	}
	if !strings.Contains(stderr, savedPath) {
		t.Fatalf("stderr must contain saved snapshot path %q, got: %s", savedPath, stderr)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
		t.Fatalf("unmarshal stdout json: %v", err)
	}
	if parsed["workload_id"] != "orders-production" {
		t.Fatalf("expected top-level workload_id, got %v", parsed["workload_id"])
	}
	scope, ok := parsed["scope"].(map[string]any)
	if !ok {
		t.Fatalf("expected top-level scope object, got %v", parsed["scope"])
	}
	scopeSchemas, ok := scope["include_schema"].([]any)
	if !ok || len(scopeSchemas) != 1 || scopeSchemas[0] != "testdb" {
		t.Fatalf("expected scope.include_schema to contain testdb, got %v", scope["include_schema"])
	}
	snapshot, ok := parsed["snapshot"].(map[string]any)
	if !ok {
		t.Fatalf("expected snapshot metadata object, got %v", parsed["snapshot"])
	}
	if snapshot["name"] != snapshotName {
		t.Fatalf("expected snapshot.name %q, got %v", snapshotName, snapshot["name"])
	}
	if snapshot["label"] != snapshotName {
		t.Fatalf("expected snapshot.label %q, got %v", snapshotName, snapshot["label"])
	}
	if snapshot["input_mode"] != "files" {
		t.Fatalf("expected snapshot.input_mode files, got %v", snapshot["input_mode"])
	}
	if !strings.Contains(stderr, `Saved snapshot "incident_window" to `) {
		t.Fatalf("stderr must contain save message, got: %s", stderr)
	}
	input, ok := snapshot["input"].(map[string]any)
	if !ok {
		t.Fatalf("expected snapshot.input object, got %v", snapshot["input"])
	}
	files, ok := input["files"].([]any)
	if !ok || len(files) != 1 || files[0] != fixture {
		t.Fatalf("expected snapshot.input.files to contain fixture path, got %v", input["files"])
	}
	window, ok := snapshot["window"].(map[string]any)
	if !ok {
		t.Fatalf("expected snapshot.window object, got %v", snapshot["window"])
	}
	if window["start_time"] != "2026-03-15T14:00:00Z" || window["end_time"] != "2026-03-15T15:00:00Z" {
		t.Fatalf("unexpected snapshot.window payload: %v", window)
	}
	filters, ok := snapshot["filters"].(map[string]any)
	if !ok {
		t.Fatalf("expected snapshot.filters object, got %v", snapshot["filters"])
	}
	includeSchemas, ok := filters["include_schema"].([]any)
	if !ok || len(includeSchemas) != 1 || includeSchemas[0] != "testdb" {
		t.Fatalf("expected snapshot.filters.include_schema to contain testdb, got %v", filters["include_schema"])
	}
}

func TestSnapshotImportOldAnalyzeJSONAndCompareByName(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	reportDir := t.TempDir()
	snapshotDir := t.TempDir()
	baselinePath := filepath.Join(reportDir, "baseline.json")
	currentPath := filepath.Join(reportDir, "current.json")
	if err := os.WriteFile(baselinePath, []byte(minimalAnalyzeReportJSONForIntegration(1200, 1)), 0o644); err != nil {
		t.Fatalf("write baseline report: %v", err)
	}
	if err := os.WriteFile(currentPath, []byte(minimalAnalyzeReportJSONForIntegration(2400, 2)), 0o644); err != nil {
		t.Fatalf("write current report: %v", err)
	}

	saveBaseline := NewRootCommand()
	saveBaseline.SetArgs([]string{"snapshot", "save", baselinePath, "--name", "baseline", "--snapshot-dir", snapshotDir})
	saveBaseline.SilenceUsage = true
	saveBaseline.SilenceErrors = true
	if err := saveBaseline.Execute(); err != nil {
		t.Fatalf("save baseline snapshot: %v", err)
	}

	saveCurrent := NewRootCommand()
	saveCurrent.SetArgs([]string{"snapshot", "save", currentPath, "--name", "current", "--snapshot-dir", snapshotDir})
	saveCurrent.SilenceUsage = true
	saveCurrent.SilenceErrors = true
	if err := saveCurrent.Execute(); err != nil {
		t.Fatalf("save current snapshot: %v", err)
	}

	compareCmd := NewRootCommand()
	compareCmd.SetArgs([]string{
		"compare",
		"--current-snapshot", "current",
		"--baseline-snapshot", "baseline",
		"--snapshot-dir", snapshotDir,
		"--format", "text",
	})
	compareCmd.SilenceUsage = true
	compareCmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return compareCmd.Execute()
	})
	if err != nil {
		t.Fatalf("compare imported snapshots: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	for _, token := range []string{
		"Current Label: current",
		"Baseline Label: baseline",
		"Current Input Mode: imported",
		"Baseline Input Mode: imported",
	} {
		if !strings.Contains(stdout, token) {
			t.Fatalf("expected compare output to contain %q, got %q", token, stdout)
		}
	}
}

func TestSnapshotCommandsUseDefaultHomeSnapshotDir(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	home := t.TempDir()
	t.Setenv("HOME", home)
	reportPath := filepath.Join(t.TempDir(), "import.json")
	if err := os.WriteFile(reportPath, []byte(minimalAnalyzeReportJSONForIntegration(2400, 1)), 0o644); err != nil {
		t.Fatalf("write import report: %v", err)
	}

	saveCmd := NewRootCommand()
	saveCmd.SetArgs([]string{"snapshot", "save", reportPath, "--name", "default_home_snapshot"})
	saveCmd.SilenceUsage = true
	saveCmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return saveCmd.Execute()
	})
	if err != nil {
		t.Fatalf("save default-home snapshot: %v", err)
	}
	if strings.TrimSpace(stdout) != "" {
		t.Fatalf("expected empty stdout, got %q", stdout)
	}

	expectedDir := filepath.Join(home, ".binlogviz", "snapshots")
	expectedPath := filepath.Join(expectedDir, "default_home_snapshot.json")
	if _, err := os.Stat(expectedPath); err != nil {
		t.Fatalf("expected snapshot at default path %q: %v", expectedPath, err)
	}
	if !strings.Contains(stderr, expectedPath) {
		t.Fatalf("expected stderr to contain default snapshot path %q, got %q", expectedPath, stderr)
	}

	listCmd := NewRootCommand()
	listCmd.SetArgs([]string{"snapshot", "list", "--format", "json"})
	listCmd.SilenceUsage = true
	listCmd.SilenceErrors = true

	listStdout, _, err := captureStdoutStderrRun(t, func() error {
		return listCmd.Execute()
	})
	if err != nil {
		t.Fatalf("list default-home snapshots: %v", err)
	}

	var decoded struct {
		SnapshotDir string `json:"snapshot_dir"`
		Snapshots   []struct {
			Name string `json:"name"`
		} `json:"snapshots"`
	}
	if err := json.Unmarshal([]byte(listStdout), &decoded); err != nil {
		t.Fatalf("decode list json: %v\n%s", err, listStdout)
	}
	if decoded.SnapshotDir != expectedDir {
		t.Fatalf("unexpected default snapshot dir: got %q want %q", decoded.SnapshotDir, expectedDir)
	}
	if len(decoded.Snapshots) != 1 || decoded.Snapshots[0].Name != "default_home_snapshot" {
		t.Fatalf("unexpected default-home snapshots: %+v", decoded.Snapshots)
	}
}

func forceEnglishRuntimeOutput(t *testing.T) {
	t.Helper()

	t.Setenv("LANG", "en_US.UTF-8")
	t.Setenv("LC_ALL", "en_US.UTF-8")
	if err := i18n.Init("en"); err != nil {
		t.Fatalf("init english i18n: %v", err)
	}
	t.Cleanup(func() { _ = i18n.Init("en") })
}

func minimalAnalyzeReportJSONForIntegration(totalRows, warnings int) string {
	return `{
  "summary": {
    "total_transactions": 120,
    "total_rows": ` + strconv.Itoa(totalRows) + `,
    "total_events": 3000,
    "start_time": "2026-03-20T10:00:00Z",
    "end_time": "2026-03-20T10:30:00Z",
    "duration": "30m0s"
  },
  "tables": [
    {
      "schema": "shop",
      "table": "orders",
      "total_rows": ` + strconv.Itoa(totalRows) + `,
      "insert_rows": 700,
      "update_rows": 400,
      "delete_rows": 100,
      "txn_count": 80
    }
  ],
  "alerts": [],
  "warnings": ` + strconv.Itoa(warnings) + `
}`
}

func TestAnalyzeToCompareWorkflowWithGeneratedReports(t *testing.T) {
	fixture := mustFixturePath(t, "minimal.binlog")
	tempDir := t.TempDir()
	currentPath := filepath.Join(tempDir, "current.json")
	baselinePath := filepath.Join(tempDir, "baseline.json")

	runAnalyze := func(args ...string) string {
		t.Helper()

		cmd := NewRootCommand()
		cmd.SetArgs(append([]string{"analyze"}, args...))
		cmd.SilenceUsage = true
		cmd.SilenceErrors = true

		stdout, _, err := captureStdoutStderrRun(t, func() error {
			return cmd.Execute()
		})
		if err != nil {
			t.Fatalf("analyze failed for args %v: %v", args, err)
		}
		if !json.Valid([]byte(stdout)) {
			t.Fatalf("analyze stdout must be valid json for args %v, got: %s", args, stdout)
		}
		return stdout
	}

	currentJSON := runAnalyze(fixture, fixture, "--format", "json")
	if err := os.WriteFile(currentPath, []byte(currentJSON), 0o644); err != nil {
		t.Fatalf("write current report: %v", err)
	}

	baselineJSON := runAnalyze(fixture, "--format", "json")
	if err := os.WriteFile(baselinePath, []byte(baselineJSON), 0o644); err != nil {
		t.Fatalf("write baseline report: %v", err)
	}

	runCompare := func(format string) string {
		t.Helper()

		cmd := NewRootCommand()
		cmd.SetArgs([]string{"compare", currentPath, baselinePath, "--format", format})
		cmd.SilenceUsage = true
		cmd.SilenceErrors = true
		output := &bytes.Buffer{}
		cmd.SetOut(output)
		cmd.SetErr(io.Discard)

		if err := cmd.Execute(); err != nil {
			t.Fatalf("compare failed for format %s: %v", format, err)
		}
		return output.String()
	}

	textOut := runCompare("text")
	if !strings.Contains(textOut, "Compare Summary") {
		t.Fatalf("expected text compare output to contain Compare Summary, got: %s", textOut)
	}

	jsonOut := runCompare("json")
	var decoded map[string]any
	if err := json.Unmarshal([]byte(jsonOut), &decoded); err != nil {
		t.Fatalf("expected compare json output to be valid json: %v", err)
	}
	if _, ok := decoded["summary"]; !ok {
		t.Fatalf("expected compare json output to contain summary, got: %v", decoded)
	}
	if _, ok := decoded["table_changes"]; !ok {
		t.Fatalf("expected compare json output to contain table_changes, got: %v", decoded)
	}

	htmlOut := runCompare("html")
	for _, token := range []string{"<html", "compare-summary-chart", "echarts.init(document.getElementById('compare-summary-chart'))"} {
		if !strings.Contains(htmlOut, token) {
			t.Fatalf("expected compare html output to contain %q, got: %s", token, htmlOut)
		}
	}
}

func TestRunAnalysisJSONWarningsPersistThroughSnapshotRoundTrip(t *testing.T) {
	longSQL := "UPDATE users SET bio = '" + strings.Repeat("x", model.MaxStoredSQLBytes+256) + "' WHERE id = 7"

	mock := &mockParser{
		events: []binlog.RawEvent{
			{Timestamp: time.Date(2026, 3, 17, 10, 0, 0, 0, time.UTC), EventType: "QUERY", Query: "BEGIN"},
			{Timestamp: time.Date(2026, 3, 17, 10, 0, 1, 0, time.UTC), EventType: "ROWS_QUERY", QuerySQL: longSQL},
			{Timestamp: time.Date(2026, 3, 17, 10, 0, 2, 0, time.UTC), EventType: "UPDATE_ROWS", Schema: "shop", Table: "users", RowCount: 2},
			{Timestamp: time.Date(2026, 3, 17, 10, 0, 3, 0, time.UTC), EventType: "XID"},
		},
	}

	snapshotDir := t.TempDir()
	snapshotName := "warning_snapshot"
	opts := &analyzeOptions{snapshotName: snapshotName}
	snapshotMeta := buildSnapshotMetadata([]string{"dummy.binlog"}, opts, time.Time{}, time.Time{}, false)

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return testAnalysis{parser: mock, snapshotMeta: snapshotMeta, snapshotName: snapshotName, snapshotDir: snapshotDir}.run([]string{"dummy.binlog"}, analyzer.DefaultOptions(), "json")
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !json.Valid([]byte(stdout)) {
		t.Fatalf("stdout must remain valid json, got: %s", stdout)
	}
	if !strings.Contains(stderr, "Finalizing analysis") {
		t.Fatalf("expected finalizing status on stderr, got: %s", stderr)
	}
	if !strings.Contains(stderr, `Saved snapshot "warning_snapshot" to `) {
		t.Fatalf("expected snapshot save message on stderr, got: %s", stderr)
	}

	requireWarningsPersistInSavedSnapshot(t, snapshotDir, snapshotName, stdout)
}

func requireWarningsPersistInSavedSnapshot(t *testing.T, snapshotDir, snapshotName, stdout string) {
	t.Helper()

	var rendered struct {
		Warnings int `json:"warnings"`
	}
	if err := json.Unmarshal([]byte(stdout), &rendered); err != nil {
		t.Fatalf("decode rendered json: %v", err)
	}

	desc, err := snapshotpkg.DescribeSnapshot(snapshotDir, snapshotName)
	if err != nil {
		t.Fatalf("DescribeSnapshot returned error: %v", err)
	}
	if desc.Warnings != rendered.Warnings {
		t.Fatalf("expected snapshot warnings %d to match rendered warnings %d", desc.Warnings, rendered.Warnings)
	}
}

func TestAnalyzeGeneratedSnapshotsWorkWithTrendWithoutExplicitWindow(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	fixture := mustFixturePath(t, "minimal.binlog")
	snapshotDir := t.TempDir()

	firstAnalyze := NewRootCommand()
	firstAnalyze.SetArgs([]string{
		"analyze",
		fixture,
		"--format", "json",
		"--snapshot-name", "fixture_single",
		"--snapshot-dir", snapshotDir,
	})
	firstAnalyze.SilenceUsage = true
	firstAnalyze.SilenceErrors = true
	if _, _, err := captureStdoutStderrRun(t, func() error { return firstAnalyze.Execute() }); err != nil {
		t.Fatalf("save single-fixture snapshot: %v", err)
	}

	secondAnalyze := NewRootCommand()
	secondAnalyze.SetArgs([]string{
		"analyze",
		fixture,
		fixture,
		"--format", "json",
		"--snapshot-name", "fixture_double",
		"--snapshot-dir", snapshotDir,
	})
	secondAnalyze.SilenceUsage = true
	secondAnalyze.SilenceErrors = true
	if _, _, err := captureStdoutStderrRun(t, func() error { return secondAnalyze.Execute() }); err != nil {
		t.Fatalf("save double-fixture snapshot: %v", err)
	}

	trendCmd := NewRootCommand()
	trendCmd.SetArgs([]string{
		"trend",
		"fixture_single",
		"fixture_double",
		"--snapshot-dir", snapshotDir,
		"--format", "json",
	})
	trendCmd.SilenceUsage = true
	trendCmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return trendCmd.Execute()
	})
	if err != nil {
		t.Fatalf("trend analyze-generated snapshots: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	var decoded struct {
		Points []struct {
			Snapshot struct {
				Name string `json:"name"`
			} `json:"snapshot"`
		} `json:"points"`
	}
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
		t.Fatalf("decode trend json: %v\n%s", err, stdout)
	}
	if len(decoded.Points) != 2 {
		t.Fatalf("expected 2 trend points, got %d", len(decoded.Points))
	}
}
