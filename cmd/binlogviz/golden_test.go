// Package binlogviz verifies stable snapshot, compare, and trend golden outputs.
package binlogviz

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var (
	timestampPattern     = regexp.MustCompile(`"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z"`)
	manifestErrorPattern = regexp.MustCompile(`"error": "discover binlog files: .*"`)
	planSHA256Pattern    = regexp.MustCompile(`"plan_sha256": "[0-9a-f]+"`)
	runIDPattern         = regexp.MustCompile(`"run_id": "[^"]+"`)
	trashIDPattern       = regexp.MustCompile(`/\.trash/\d{8}T\d{6}Z-[0-9a-f]{8}`)
	resolvedFilesPattern = regexp.MustCompile(`(?s)"resolved_input_files": \[.*?\]`)
)

func TestSnapshotShowJSONGoldenMinimalWorkflow(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "incident_window.json"), []byte(minimalSnapshotReportJSON("incident_window", "current", 2400, 2)), 0o644); err != nil {
		t.Fatalf("write snapshot fixture: %v", err)
	}

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"snapshot", "show", "incident_window", "--snapshot-dir", dir, "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	output := &bytes.Buffer{}
	cmd.SetOut(output)
	cmd.SetErr(io.Discard)

	if err := cmd.Execute(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := mustReadGolden(t, "snapshot-show-minimal.golden.json")
	got := normalizeGoldenOutput(output.String(), dir)
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("snapshot show golden mismatch\n%s", diff)
	}
}

func TestCompareJSONGoldenLegacySnapshotWorkflow(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	dir := t.TempDir()

	current, err := os.ReadFile(filepath.Join("..", "..", "internal", "compare", "testdata", "current.json"))
	if err != nil {
		t.Fatalf("read current compare fixture: %v", err)
	}
	baseline, err := os.ReadFile(filepath.Join("..", "..", "internal", "compare", "testdata", "baseline.json"))
	if err != nil {
		t.Fatalf("read baseline compare fixture: %v", err)
	}

	writeSnapshotFixture(t, dir, "current-snap", legacyAnalyzeReportJSON(t, current))
	writeSnapshotFixture(t, dir, "baseline-snap", legacyAnalyzeReportJSON(t, baseline))

	cmd := NewRootCommand()
	cmd.SetArgs([]string{
		"compare",
		"--current-snapshot", "current-snap",
		"--baseline-snapshot", "baseline-snap",
		"--snapshot-dir", dir,
		"--format", "json",
	})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	output := &bytes.Buffer{}
	cmd.SetOut(output)
	cmd.SetErr(io.Discard)

	if err := cmd.Execute(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := mustReadGolden(t, "compare-legacy-snapshots.golden.json")
	got := normalizeGoldenOutput(output.String(), dir)
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("compare golden mismatch\n%s", diff)
	}
}

func legacyAnalyzeReportJSON(t *testing.T, data []byte) string {
	t.Helper()
	var report map[string]any
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatalf("decode report fixture: %v", err)
	}
	delete(report, "report_version")
	delete(report, "workload_id")
	delete(report, "scope")
	delete(report, "provenance")
	if summary, ok := report["summary"].(map[string]any); ok {
		delete(summary, "partial_transactions")
		delete(summary, "unknown_transactions")
	}
	legacy, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatalf("encode legacy report fixture: %v", err)
	}
	return string(legacy)
}

func TestCompareJSONGoldenPatternSnapshotWorkflow(t *testing.T) {
	dir := t.TempDir()

	current, err := os.ReadFile(filepath.Join("..", "..", "internal", "compare", "testdata", "current_patterns.json"))
	if err != nil {
		t.Fatalf("read current compare fixture: %v", err)
	}
	baseline, err := os.ReadFile(filepath.Join("..", "..", "internal", "compare", "testdata", "baseline_patterns.json"))
	if err != nil {
		t.Fatalf("read baseline compare fixture: %v", err)
	}

	writeSnapshotFixture(t, dir, "current-patterns", string(current))
	writeSnapshotFixture(t, dir, "baseline-patterns", string(baseline))

	cmd := NewRootCommand()
	cmd.SetArgs([]string{
		"compare",
		"--current-snapshot", "current-patterns",
		"--baseline-snapshot", "baseline-patterns",
		"--snapshot-dir", dir,
		"--format", "json",
	})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	output := &bytes.Buffer{}
	cmd.SetOut(output)
	cmd.SetErr(io.Discard)

	if err := cmd.Execute(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := mustReadGolden(t, "compare-patterns-snapshots.golden.json")
	got := normalizeGoldenOutput(output.String(), dir)
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("compare pattern golden mismatch\n%s", diff)
	}
}

func TestCompareKeyFindingsGoldenText(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	cmd := NewRootCommand()
	cmd.SetArgs([]string{
		"compare",
		filepath.Join("..", "..", "internal", "compare", "testdata", "current_patterns.json"),
		filepath.Join("..", "..", "internal", "compare", "testdata", "baseline_patterns.json"),
		"--format", "text",
	})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("compare key findings text: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	want := mustReadGolden(t, "compare-key-findings.golden.txt")
	if diff := diffGolden(want, stdout); diff != "" {
		t.Fatalf("compare key findings text golden mismatch\n%s", diff)
	}
}

func TestCompareKeyFindingsGoldenJSON(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	cmd := NewRootCommand()
	cmd.SetArgs([]string{
		"compare",
		filepath.Join("..", "..", "internal", "compare", "testdata", "current_patterns.json"),
		filepath.Join("..", "..", "internal", "compare", "testdata", "baseline_patterns.json"),
		"--format", "json",
	})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("compare key findings json: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	want := mustReadGolden(t, "compare-key-findings.golden.json")
	if diff := diffGolden(want, stdout); diff != "" {
		t.Fatalf("compare key findings json golden mismatch\n%s", diff)
	}
}

func TestTrendJSONGoldenMinimalWorkflow(t *testing.T) {
	dir := t.TempDir()
	writeSnapshotFixture(t, dir, "later", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name:      "later",
		Label:     "Later",
		StartTime: "2026-03-21T10:00:00Z",
		EndTime:   "2026-03-21T10:30:00Z",
		Rows:      3000,
		Txns:      150,
		Events:    3600,
		Inserts:   1600,
		Updates:   900,
		Deletes:   500,
		Alerts:    3,
		Patterns: []trendPatternFixture{
			{
				PatternKey:         "orders.payments|UPDATE|medium",
				Label:              "payments.update_status",
				TotalRows:          1300,
				TxnCount:           18,
				EventCount:         90,
				ShareOfRows:        0.4333333333,
				ShareOfTxns:        0.12,
				AvgRowsPerTxn:      72.2,
				Tables:             map[string]int{"orders.payments": 1300},
				Operations:         map[string]int{"UPDATE": 1300},
				SampleQuerySummary: "update payments set status = ?",
			},
		},
	}))
	writeSnapshotFixture(t, dir, "earlier", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name:      "earlier",
		Label:     "Earlier",
		StartTime: "2026-03-19T10:00:00Z",
		EndTime:   "2026-03-19T10:30:00Z",
		Rows:      1000,
		Txns:      50,
		Events:    1200,
		Inserts:   500,
		Updates:   350,
		Deletes:   150,
		Alerts:    0,
		Patterns: []trendPatternFixture{
			{
				PatternKey:         "orders.payments|UPDATE|medium",
				Label:              "payments.update_status",
				TotalRows:          600,
				TxnCount:           9,
				EventCount:         45,
				ShareOfRows:        0.6,
				ShareOfTxns:        0.18,
				AvgRowsPerTxn:      66.7,
				Tables:             map[string]int{"orders.payments": 600},
				Operations:         map[string]int{"UPDATE": 600},
				SampleQuerySummary: "update payments set status = ?",
			},
		},
	}))
	writeSnapshotFixture(t, dir, "middle", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name:      "middle",
		Label:     "Middle",
		StartTime: "2026-03-20T10:00:00Z",
		EndTime:   "2026-03-20T10:30:00Z",
		Rows:      1800,
		Txns:      90,
		Events:    2200,
		Inserts:   900,
		Updates:   600,
		Deletes:   300,
		Alerts:    1,
		Patterns: []trendPatternFixture{
			{
				PatternKey:         "orders.payments|UPDATE|medium",
				Label:              "payments.update_status",
				TotalRows:          1000,
				TxnCount:           13,
				EventCount:         65,
				ShareOfRows:        0.5555555556,
				ShareOfTxns:        0.1444444444,
				AvgRowsPerTxn:      76.9,
				Tables:             map[string]int{"orders.payments": 1000},
				Operations:         map[string]int{"UPDATE": 1000},
				SampleQuerySummary: "update payments set status = ?",
			},
		},
	}))

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"trend", "earlier", "middle", "later", "--snapshot-dir", dir, "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	output := &bytes.Buffer{}
	cmd.SetOut(output)
	cmd.SetErr(io.Discard)

	if err := cmd.Execute(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := mustReadGolden(t, "trend-minimal.golden.json")
	got := normalizeGoldenOutput(output.String(), dir)
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("trend golden mismatch\n%s", diff)
	}
}

func TestTrendKeyFindingsGoldenText(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	dir := t.TempDir()
	writeSnapshotFixture(t, dir, "later", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name: "later", Label: "Later",
		StartTime: "2026-03-21T10:00:00Z", EndTime: "2026-03-21T10:30:00Z",
		Rows: 3000, Txns: 150, Events: 3600, Inserts: 1600, Updates: 900, Deletes: 500, Alerts: 3,
		Patterns: []trendPatternFixture{
			{PatternKey: "orders.payments|UPDATE|medium", Label: "payments.update_status",
				TotalRows: 1300, ShareOfRows: 0.4333333333, ShareOfTxns: 0.12, AvgRowsPerTxn: 72.2,
				Tables: map[string]int{"orders.payments": 1300}, Operations: map[string]int{"UPDATE": 1300},
				SampleQuerySummary: "update payments set status = ?"},
		},
	}))
	writeSnapshotFixture(t, dir, "earlier", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name: "earlier", Label: "Earlier",
		StartTime: "2026-03-19T10:00:00Z", EndTime: "2026-03-19T10:30:00Z",
		Rows: 1000, Txns: 50, Events: 1200, Inserts: 500, Updates: 350, Deletes: 150, Alerts: 0,
		Patterns: []trendPatternFixture{
			{PatternKey: "orders.payments|UPDATE|medium", Label: "payments.update_status",
				TotalRows: 600, ShareOfRows: 0.6, ShareOfTxns: 0.18, AvgRowsPerTxn: 66.7,
				Tables: map[string]int{"orders.payments": 600}, Operations: map[string]int{"UPDATE": 600},
				SampleQuerySummary: "update payments set status = ?"},
		},
	}))
	writeSnapshotFixture(t, dir, "middle", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name: "middle", Label: "Middle",
		StartTime: "2026-03-20T10:00:00Z", EndTime: "2026-03-20T10:30:00Z",
		Rows: 1800, Txns: 90, Events: 2200, Inserts: 900, Updates: 600, Deletes: 300, Alerts: 1,
		Patterns: []trendPatternFixture{
			{PatternKey: "orders.payments|UPDATE|medium", Label: "payments.update_status",
				TotalRows: 1000, ShareOfRows: 0.5555555556, ShareOfTxns: 0.1444444444, AvgRowsPerTxn: 76.9,
				Tables: map[string]int{"orders.payments": 1000}, Operations: map[string]int{"UPDATE": 1000},
				SampleQuerySummary: "update payments set status = ?"},
		},
	}))

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"trend", "earlier", "middle", "later", "--snapshot-dir", dir, "--format", "text"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("trend key findings text: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	got := normalizeGoldenOutput(stdout, dir)
	want := mustReadGolden(t, "trend-summary.golden.txt")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("trend summary text golden mismatch\n%s", diff)
	}
}

func TestTrendKeyFindingsGoldenJSON(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	dir := t.TempDir()
	writeSnapshotFixture(t, dir, "later", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name: "later", Label: "Later",
		StartTime: "2026-03-21T10:00:00Z", EndTime: "2026-03-21T10:30:00Z",
		Rows: 3000, Txns: 150, Events: 3600, Inserts: 1600, Updates: 900, Deletes: 500, Alerts: 3,
		Patterns: []trendPatternFixture{
			{PatternKey: "orders.payments|UPDATE|medium", Label: "payments.update_status",
				TotalRows: 1300, ShareOfRows: 0.4333333333, ShareOfTxns: 0.12, AvgRowsPerTxn: 72.2,
				Tables: map[string]int{"orders.payments": 1300}, Operations: map[string]int{"UPDATE": 1300},
				SampleQuerySummary: "update payments set status = ?"},
		},
	}))
	writeSnapshotFixture(t, dir, "earlier", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name: "earlier", Label: "Earlier",
		StartTime: "2026-03-19T10:00:00Z", EndTime: "2026-03-19T10:30:00Z",
		Rows: 1000, Txns: 50, Events: 1200, Inserts: 500, Updates: 350, Deletes: 150, Alerts: 0,
		Patterns: []trendPatternFixture{
			{PatternKey: "orders.payments|UPDATE|medium", Label: "payments.update_status",
				TotalRows: 600, ShareOfRows: 0.6, ShareOfTxns: 0.18, AvgRowsPerTxn: 66.7,
				Tables: map[string]int{"orders.payments": 600}, Operations: map[string]int{"UPDATE": 600},
				SampleQuerySummary: "update payments set status = ?"},
		},
	}))
	writeSnapshotFixture(t, dir, "middle", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name: "middle", Label: "Middle",
		StartTime: "2026-03-20T10:00:00Z", EndTime: "2026-03-20T10:30:00Z",
		Rows: 1800, Txns: 90, Events: 2200, Inserts: 900, Updates: 600, Deletes: 300, Alerts: 1,
		Patterns: []trendPatternFixture{
			{PatternKey: "orders.payments|UPDATE|medium", Label: "payments.update_status",
				TotalRows: 1000, ShareOfRows: 0.5555555556, ShareOfTxns: 0.1444444444, AvgRowsPerTxn: 76.9,
				Tables: map[string]int{"orders.payments": 1000}, Operations: map[string]int{"UPDATE": 1000},
				SampleQuerySummary: "update payments set status = ?"},
		},
	}))

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"trend", "earlier", "middle", "later", "--snapshot-dir", dir, "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("trend key findings json: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	got := normalizeGoldenOutput(stdout, dir)
	want := mustReadGolden(t, "trend-summary.golden.json")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("trend summary json golden mismatch\n%s", diff)
	}
}

func TestTrendJSONGoldenLegacyFallbackWorkflow(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	dir := t.TempDir()
	writeSnapshotFixture(t, dir, "legacy-alpha", trendSnapshotFixtureJSONWithWindowOverride(trendSnapshotFixture{
		Legacy:    true,
		Name:      "legacy-alpha",
		Label:     "Legacy Alpha",
		StartTime: "2026-03-20T10:00:00Z",
		EndTime:   "2026-03-20T10:30:00Z",
		Rows:      2400,
		Txns:      120,
		Events:    3000,
		Inserts:   1200,
		Updates:   800,
		Deletes:   400,
		Alerts:    2,
	}, "", ""))
	writeSnapshotFixture(t, dir, "legacy-beta", trendSnapshotFixtureJSONWithWindowOverride(trendSnapshotFixture{
		Legacy:    true,
		Name:      "legacy-beta",
		Label:     "Legacy Beta",
		StartTime: "2026-03-21T10:00:00Z",
		EndTime:   "2026-03-21T10:30:00Z",
		Rows:      3200,
		Txns:      160,
		Events:    3800,
		Inserts:   1800,
		Updates:   1000,
		Deletes:   400,
		Alerts:    3,
	}, "", ""))

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"trend", "legacy-alpha", "legacy-beta", "--snapshot-dir", dir, "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	output := &bytes.Buffer{}
	cmd.SetOut(output)
	cmd.SetErr(io.Discard)

	if err := cmd.Execute(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := mustReadGolden(t, "trend-legacy-fallback.golden.json")
	got := normalizeGoldenOutput(output.String(), dir)
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("legacy trend golden mismatch\n%s", diff)
	}
}

func mustReadGolden(t *testing.T, name string) string {
	t.Helper()

	path := filepath.Join("testdata", "golden", name)
	lastGoldenPath = path
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s: %v", path, err)
	}
	return string(data)
}

// lastGoldenPath is the golden file mustReadGolden read last; with
// UPDATE_GOLDEN=1, diffGolden rewrites it with the new output.
var lastGoldenPath string

func diffGolden(want, got string) string {
	if os.Getenv("UPDATE_GOLDEN") == "1" && lastGoldenPath != "" && strings.TrimSpace(want) != strings.TrimSpace(got) {
		_ = os.WriteFile(lastGoldenPath, []byte(strings.TrimRight(got, "\n")+"\n"), 0o644)
		return ""
	}
	if strings.TrimSpace(want) == strings.TrimSpace(got) {
		return ""
	}
	return "expected:\n" + strings.TrimSpace(want) + "\n\ngot:\n" + strings.TrimSpace(got)
}

func normalizeGoldenOutput(out, snapshotDir string) string {
	return strings.ReplaceAll(out, snapshotDir, "<snapshot-dir>")
}
