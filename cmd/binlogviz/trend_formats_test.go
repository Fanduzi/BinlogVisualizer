// Package binlogviz verifies trend command JSON, pattern-mode, and HTML output.
package binlogviz

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"
)

func TestTrendCommandJSONOutputIncludesPatternTrends(t *testing.T) {
	forceEnglishRuntimeOutput(t)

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
	cmd.SetArgs([]string{"trend", "later", "earlier", "middle", "--snapshot-dir", dir, "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	var decoded struct {
		PatternTrends []struct {
			PatternKey        string `json:"pattern_key"`
			RowsSeries        []any  `json:"rows_series"`
			ShareOfRowsSeries []any  `json:"share_of_rows_series"`
		} `json:"pattern_trends"`
	}
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
		t.Fatalf("decode trend json: %v\n%s", err, stdout)
	}
	if len(decoded.PatternTrends) != 1 {
		t.Fatalf("expected 1 pattern trend, got %d", len(decoded.PatternTrends))
	}
	if decoded.PatternTrends[0].PatternKey != "orders.payments|UPDATE|medium" {
		t.Fatalf("expected pattern key to round-trip, got %+v", decoded.PatternTrends[0])
	}
	if len(decoded.PatternTrends[0].RowsSeries) != 3 || len(decoded.PatternTrends[0].ShareOfRowsSeries) != 3 {
		t.Fatalf("expected rows/share series for each snapshot, got %+v", decoded.PatternTrends[0])
	}
}

func TestTrendCommandPatternModeIncludesBaselineContext(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	dir := t.TempDir()
	writeSnapshotFixture(t, dir, "incident_alpha", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name:      "incident_alpha",
		Label:     "Incident Alpha",
		StartTime: "2026-03-20T10:00:00Z",
		EndTime:   "2026-03-20T10:30:00Z",
		Rows:      2400,
		Txns:      120,
		Events:    3000,
		Inserts:   1200,
		Updates:   800,
		Deletes:   400,
		Alerts:    2,
	}))
	writeSnapshotFixture(t, dir, "incident_beta", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name:      "incident_beta",
		Label:     "Incident Beta",
		StartTime: "2026-03-21T10:00:00Z",
		EndTime:   "2026-03-21T10:30:00Z",
		Rows:      3200,
		Txns:      160,
		Events:    3800,
		Inserts:   1800,
		Updates:   1000,
		Deletes:   400,
		Alerts:    3,
	}))
	writeSnapshotFixture(t, dir, "baseline_weekly", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name:      "baseline_weekly",
		Label:     "Baseline Weekly",
		StartTime: "2026-03-10T10:00:00Z",
		EndTime:   "2026-03-10T10:30:00Z",
		Rows:      1800,
		Txns:      100,
		Events:    2100,
		Inserts:   900,
		Updates:   700,
		Deletes:   200,
		Alerts:    1,
	}))
	writeSnapshotFixture(t, dir, "candidate_ignore", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name:      "candidate_ignore",
		Label:     "Candidate Ignore",
		StartTime: "2026-03-22T10:00:00Z",
		EndTime:   "2026-03-22T10:30:00Z",
		Rows:      999,
		Txns:      30,
		Events:    1100,
		Inserts:   600,
		Updates:   200,
		Deletes:   199,
		Alerts:    0,
	}))

	cmd := NewRootCommand()
	cmd.SetArgs([]string{
		"trend",
		"--from-snapshots", "incident_*",
		"--baseline-snapshot", "baseline_weekly",
		"--snapshot-dir", dir,
		"--format", "text",
	})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	for _, token := range []string{
		"Trend Summary",
		"Key Findings",
		"Baseline Weekly (baseline_weekly)",
		"incident_alpha",
		"incident_beta",
	} {
		if !strings.Contains(stdout, token) {
			t.Fatalf("expected text output to contain %q, got %q", token, stdout)
		}
	}
	if strings.Contains(stdout, "candidate_ignore") {
		t.Fatalf("expected pattern mode to exclude non-matching snapshot, got %q", stdout)
	}
}

func TestTrendCommandHTMLOutputContainsTrendCharts(t *testing.T) {
	dir := t.TempDir()
	writeSnapshotFixture(t, dir, "alpha", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name:      "alpha",
		Label:     "Alpha",
		StartTime: "2026-03-20T10:00:00Z",
		EndTime:   "2026-03-20T10:30:00Z",
		Rows:      2400,
		Txns:      120,
		Events:    3000,
		Inserts:   1200,
		Updates:   800,
		Deletes:   400,
		Alerts:    2,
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
	writeSnapshotFixture(t, dir, "beta", trendSnapshotFixtureJSON(trendSnapshotFixture{
		Name:      "beta",
		Label:     "Beta",
		StartTime: "2026-03-21T10:00:00Z",
		EndTime:   "2026-03-21T10:30:00Z",
		Rows:      3200,
		Txns:      160,
		Events:    3800,
		Inserts:   1800,
		Updates:   1000,
		Deletes:   400,
		Alerts:    3,
		Patterns: []trendPatternFixture{
			{
				PatternKey:         "orders.payments|UPDATE|medium",
				Label:              "payments.update_status",
				TotalRows:          1300,
				TxnCount:           18,
				EventCount:         90,
				ShareOfRows:        0.40625,
				ShareOfTxns:        0.1125,
				AvgRowsPerTxn:      72.2,
				Tables:             map[string]int{"orders.payments": 1300},
				Operations:         map[string]int{"UPDATE": 1300},
				SampleQuerySummary: "update payments set status = ?",
			},
		},
	}))

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"--lang", "en", "trend", "alpha", "beta", "--snapshot-dir", dir, "--format", "html"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	output := &bytes.Buffer{}
	cmd.SetOut(output)
	cmd.SetErr(io.Discard)

	err := cmd.Execute()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, token := range []string{"<html", `id="trend-overall-chart"`, `id="trend-ops-chart"`, `id="trend-tables-chart"`, `Pattern Trends`, `id="trend-pattern-chart"`, `data-pattern-view="share"`, `data-pattern-view="rows"`} {
		if !strings.Contains(output.String(), token) {
			t.Fatalf("expected html output to contain %q, got %q", token, output.String())
		}
	}
}
