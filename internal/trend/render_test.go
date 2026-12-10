// Package trend verifies text and JSON trend rendering behavior.
package trend

import (
	"encoding/json"
	"strings"
	"testing"

	comparepkg "binlogviz/internal/compare"
)

func TestRenderTextIncludesSectionsAndBaseline(t *testing.T) {
	result, err := BuildResult(BuildOptions{
		InputMode:   "explicit",
		SnapshotDir: "/tmp/snapshots",
		Points: []BuildInput{
			{Path: "/tmp/a.json", Report: testInputReport("a", "Alpha", "2026-03-20T10:00:00Z", 1000, 50, 1200, 500, 350, 150, 1)},
			{Path: "/tmp/b.json", Report: testInputReport("b", "Beta", "2026-03-21T10:00:00Z", 2000, 90, 2400, 1200, 800, 400, 2)},
		},
		Baseline: &BuildInput{
			Path:   "/tmp/baseline.json",
			Report: testInputReport("baseline", "Baseline", "2026-03-19T10:00:00Z", 800, 40, 1000, 400, 300, 100, 0),
		},
	})
	if err != nil {
		t.Fatalf("build result: %v", err)
	}

	text, err := RenderTextIn(result, nil)
	if err != nil {
		t.Fatalf("render text: %v", err)
	}
	for _, token := range []string{"Trend Summary", "Baseline Snapshot: Baseline (baseline)", "Ordered Points", "Top Table Movement"} {
		if !strings.Contains(text, token) {
			t.Fatalf("expected text output to contain %q, got %q", token, text)
		}
	}
}

func TestRenderTextIncludesPatternTrends(t *testing.T) {
	result := mustBuildPatternTrendResult(t)

	text, err := RenderTextIn(result, nil)
	if err != nil {
		t.Fatalf("render text: %v", err)
	}
	for _, token := range []string{
		"Top Pattern Trends",
		"payments.update_status (orders.payments|UPDATE|medium)",
		"share=60.0% -> 43.3% (-16.7%)",
		"rows=600 -> 1300 (+700)",
	} {
		if !strings.Contains(text, token) {
			t.Fatalf("expected text output to contain %q, got %q", token, text)
		}
	}
}

func TestRenderTextShowsNoneForLegacyPatternTrends(t *testing.T) {
	result, err := BuildResult(BuildOptions{
		InputMode:   "explicit",
		SnapshotDir: "/tmp/snapshots",
		Points: []BuildInput{
			{
				Path:   "/tmp/snapshots/legacy-a.json",
				Report: testInputReport("legacy-a", "Legacy A", "2026-03-19T10:00:00Z", 1000, 50, 1200, 500, 350, 150, 0),
			},
			{
				Path:   "/tmp/snapshots/legacy-b.json",
				Report: testInputReport("legacy-b", "Legacy B", "2026-03-20T10:00:00Z", 1600, 80, 1800, 700, 500, 200, 1),
			},
		},
	})
	if err != nil {
		t.Fatalf("build result: %v", err)
	}

	text, err := RenderTextIn(result, nil)
	if err != nil {
		t.Fatalf("render text: %v", err)
	}
	if !strings.Contains(text, "Top Pattern Trends") {
		t.Fatalf("expected pattern trend section, got %q", text)
	}
	parts := strings.Split(text, "\nTop Pattern Trends\n")
	if len(parts) != 2 {
		t.Fatalf("expected dedicated pattern trend section, got %q", text)
	}
	patternSection := parts[1]
	if !strings.HasPrefix(patternSection, "- none\n") {
		t.Fatalf("expected empty pattern trend fallback at section start, got %q", patternSection)
	}
}

func TestRenderJSONTrendSummaryShape(t *testing.T) {
	// trend_summary is always present, evidence_refs omitted when empty
	result := Result{
		TrendSummary: []TrendFinding{
			{Kind: "rising_pattern", Title: "Rising", Summary: "rose", Evidence: map[string]any{"pattern_key": "p0"}},
			{
				Kind: "table_trend", Title: "Table", Summary: "grew",
				Evidence:     map[string]any{"table": "s.t"},
				EvidenceRefs: []EvidenceRef{{Section: "table_trends", Key: "s.t", Label: "s.t", Anchor: "table-0"}},
			},
		},
		PatternTrends: []PatternTrend{{PatternKey: "p0", Label: "p0"}},
		TableTrends:   []TableTrend{{Schema: "s", Table: "t", DeltaRows: 100}},
		Points:        []Point{{Snapshot: SnapshotMeta{Name: "w1"}}},
	}

	raw, err := RenderJSON(result)
	if err != nil {
		t.Fatalf("render json: %v", err)
	}

	// Top-level trend_summary must be present
	if !strings.Contains(raw, `"trend_summary"`) {
		t.Fatalf("expected trend_summary in JSON output")
	}

	// Parse to verify evidence_refs behavior
	var payload struct {
		TrendSummary []map[string]any `json:"trend_summary"`
	}
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(payload.TrendSummary) != 2 {
		t.Fatalf("expected 2 findings, got %d", len(payload.TrendSummary))
	}

	// rising_pattern: no evidence_refs → omitempty
	if _, ok := payload.TrendSummary[0]["evidence_refs"]; ok {
		t.Fatalf("expected evidence_refs omitted for finding without refs, got %v", payload.TrendSummary[0]["evidence_refs"])
	}

	// table_trend: has evidence_refs → must be present
	if _, ok := payload.TrendSummary[1]["evidence_refs"]; !ok {
		t.Fatalf("expected evidence_refs present for finding with refs")
	}
}

func TestRenderJSONIncludesPatternTrendSeries(t *testing.T) {
	result := mustBuildPatternTrendResult(t)

	raw, err := RenderJSON(result)
	if err != nil {
		t.Fatalf("render json: %v", err)
	}

	var payload map[string]any
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("unmarshal json: %v", err)
	}

	patternTrends, ok := payload["pattern_trends"].([]any)
	if !ok {
		t.Fatalf("expected top-level pattern_trends array, got %#v", payload["pattern_trends"])
	}
	if len(patternTrends) != 1 {
		t.Fatalf("expected 1 pattern trend, got %#v", patternTrends)
	}

	trend, ok := patternTrends[0].(map[string]any)
	if !ok {
		t.Fatalf("expected pattern trend object, got %#v", patternTrends[0])
	}
	if _, ok := trend["rows_series"].([]any); !ok {
		t.Fatalf("expected rows_series array, got %#v", trend["rows_series"])
	}
	if _, ok := trend["share_of_rows_series"].([]any); !ok {
		t.Fatalf("expected share_of_rows_series array, got %#v", trend["share_of_rows_series"])
	}
}

func mustBuildPatternTrendResult(t *testing.T) Result {
	t.Helper()

	result, err := BuildResult(BuildOptions{
		InputMode:   "explicit",
		SnapshotDir: "/tmp/snapshots",
		Points: []BuildInput{
			{
				Path: "/tmp/snapshots/earlier.json",
				Report: testInputReportWithPatterns(
					"earlier",
					"Earlier",
					"2026-03-19T10:00:00Z",
					1000,
					50,
					1200,
					500,
					350,
					150,
					0,
					[]comparepkg.InputPattern{{
						PatternKey:  "orders.payments|UPDATE|medium",
						Label:       "payments.update_status",
						TotalRows:   600,
						TxnCount:    9,
						EventCount:  45,
						ShareOfRows: 0.999,
						ShareOfTxns: 0.1,
						Tables: map[string]int{
							"orders.payments": 600,
						},
						Operations: map[string]int{
							"UPDATE": 600,
						},
						AvgRowsPerTxn:      66.7,
						SampleQuerySummary: "update payments set status = ?",
					}},
				),
			},
			{
				Path: "/tmp/snapshots/later.json",
				Report: testInputReportWithPatterns(
					"later",
					"Later",
					"2026-03-21T10:00:00Z",
					3000,
					150,
					3600,
					1600,
					900,
					500,
					3,
					[]comparepkg.InputPattern{{
						PatternKey:  "orders.payments|UPDATE|medium",
						Label:       "payments.update_status",
						TotalRows:   1300,
						TxnCount:    18,
						EventCount:  90,
						ShareOfRows: 0.4333333333,
						ShareOfTxns: 0.12,
						Tables: map[string]int{
							"orders.payments": 1300,
						},
						Operations: map[string]int{
							"UPDATE": 1300,
						},
						AvgRowsPerTxn:      72.2,
						SampleQuerySummary: "update payments set status = ?",
					}},
				),
			},
		},
	})
	if err != nil {
		t.Fatalf("build result: %v", err)
	}

	return result
}

func minimalTrendResult() Result {
	return Result{
		InputMode: "explicit",
		Points: []Point{
			{
				Snapshot: SnapshotMeta{Name: "s1", Window: InputSnapshotWindow{StartTime: "2026-01-01T00:00:00Z"}},
				Summary:  PointSummary{TotalRows: 100, TotalTransactions: 10, TotalEvents: 120},
			},
			{
				Snapshot: SnapshotMeta{Name: "s2", Window: InputSnapshotWindow{StartTime: "2026-01-02T00:00:00Z"}},
				Summary:  PointSummary{TotalRows: 200, TotalTransactions: 20, TotalEvents: 240},
			},
		},
		Insights: Insights{
			FirstSnapshot: "s1",
			LastSnapshot:  "s2",
			RowsDelta:     100,
			TxnsDelta:     10,
			EventsDelta:   120,
		},
	}
}

func TestRenderJSONIncludesTrendPatternDrilldowns(t *testing.T) {
	result := minimalTrendResult()
	result.PatternDrilldowns = []PatternDrilldown{{
		PatternKey:  "p1",
		Label:       "P1",
		WhySelected: "dominant share movement across the series",
		StartShare:  0.10,
		EndShare:    0.55,
		ShareDelta:  0.45,
		StartRows:   100,
		EndRows:     550,
		RowsDelta:   450,
		SignalFlags: TrendDrilldownSignals{DominantShareShift: true},
		KeyPoints:   []TrendKeyPoint{{Label: "direction", Summary: "rising across series"}},
	}}

	out, err := RenderJSON(result)
	if err != nil {
		t.Fatalf("render json: %v", err)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	drilldowns, ok := parsed["pattern_drilldowns"].([]any)
	if !ok {
		t.Fatal("pattern_drilldowns missing or not array")
	}
	if len(drilldowns) != 1 {
		t.Fatalf("expected 1 drilldown, got %d", len(drilldowns))
	}
	dd := drilldowns[0].(map[string]any)
	if dd["pattern_key"] != "p1" {
		t.Errorf("expected pattern_key p1, got %v", dd["pattern_key"])
	}
	if dd["why_selected"] != "dominant share movement across the series" {
		t.Errorf("unexpected why_selected: %v", dd["why_selected"])
	}
}

func TestRenderTextNoDrilldownWhenTrendDrilldownsEmpty(t *testing.T) {
	result := minimalTrendResult()
	result.PatternDrilldowns = []PatternDrilldown{}

	out, err := RenderTextIn(result, nil)
	if err != nil {
		t.Fatalf("render text: %v", err)
	}
	if strings.Contains(out, "drilldown:") {
		t.Error("expected no drilldown output when PatternDrilldowns is empty")
	}
}

func TestRenderTextTrendDrilldownBeneathSelectedPattern(t *testing.T) {
	result := minimalTrendResult()
	result.PatternTrends = []PatternTrend{{
		PatternKey:       "bulk-insert",
		Label:            "Bulk Insert",
		FirstRows:        100,
		LastRows:         500,
		DeltaRows:        400,
		FirstShareOfRows: 0.10,
		LastShareOfRows:  0.55,
		DeltaShareOfRows: 0.45,
		RowsSeries: []PatternTrendRowsPoint{
			{SnapshotName: "s1", Rows: 100},
			{SnapshotName: "s2", Rows: 500},
		},
		ShareOfRowsSeries: []PatternTrendSharePoint{
			{SnapshotName: "s1", ShareOfRows: 0.10},
			{SnapshotName: "s2", ShareOfRows: 0.55},
		},
	}}
	result.PatternDrilldowns = []PatternDrilldown{{
		PatternKey:  "bulk-insert",
		Label:       "Bulk Insert",
		WhySelected: "dominant share movement across the series",
		KeyPoints:   []TrendKeyPoint{{Label: "direction", Summary: "rising across series: share 0.10 -> 0.55"}},
	}}

	out, err := RenderTextIn(result, nil)
	if err != nil {
		t.Fatalf("render text: %v", err)
	}

	if !strings.Contains(out, "drilldown:") {
		t.Error("expected drilldown output beneath pattern trend")
	}
	if !strings.Contains(out, "why: dominant share movement across the series") {
		t.Error("expected why_selected text in drilldown")
	}
	if !strings.Contains(out, "direction: rising across series: share 0.10 -> 0.55") {
		t.Error("expected key point text in drilldown")
	}
}
