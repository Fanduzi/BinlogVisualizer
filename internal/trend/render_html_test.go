// Package trend verifies HTML trend rendering, chart anchors, and XSS escaping.
package trend

import (
	"fmt"
	"strings"
	"testing"

	comparepkg "binlogviz/internal/compare"
)

func TestRenderHTMLIncludesTrendChartAnchors(t *testing.T) {
	result, err := BuildResult(BuildOptions{
		InputMode:   "explicit",
		SnapshotDir: "/tmp/snapshots",
		Points: []BuildInput{
			{Path: "/tmp/a.json", Report: testInputReport("a", "Alpha", "2026-03-20T10:00:00Z", 1000, 50, 1200, 500, 350, 150, 1)},
			{Path: "/tmp/b.json", Report: testInputReport("b", "Beta", "2026-03-21T10:00:00Z", 2000, 90, 2400, 1200, 800, 400, 2)},
		},
	})
	if err != nil {
		t.Fatalf("build result: %v", err)
	}

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}
	for _, token := range []string{`id="trend-overall-chart"`, `id="trend-ops-chart"`, `id="trend-tables-chart"`} {
		if !strings.Contains(html, token) {
			t.Fatalf("expected html output to contain %q, got %q", token, html)
		}
	}
}

func TestRenderHTMLIncludesTxnReplayEvidence(t *testing.T) {
	replayAvailable := true
	makeReport := func(name, start string) InputReport {
		r := testInputReport(name, name, start, 1000, 50, 1200, 500, 350, 150, 0)
		r.Diagnostics.LargestTransactions = []comparepkg.InputTransaction{{
			TxnKey:          "txn-" + name,
			TotalRows:       2000,
			EventCount:      8,
			BinlogFileStart: "minimal.binlog",
			BinlogFileEnd:   "minimal.binlog",
			PosStart:        962,
			PosEnd:          1186,
			Completeness:    "complete",
			ReplayAvailable: &replayAvailable,
			ReplayScope:     "full_transaction",
			MysqlbinlogCmd:  "mysqlbinlog --base64-output=DECODE-ROWS -v --start-position=962 --stop-position=1186 /tmp/minimal.binlog",
		}}
		return r
	}

	result, err := BuildResult(BuildOptions{
		InputMode: "explicit",
		Points: []BuildInput{
			{Path: "/tmp/a.json", Report: makeReport("a", "2026-03-19T10:00:00Z")},
			{Path: "/tmp/b.json", Report: makeReport("b", "2026-03-20T10:00:00Z")},
		},
	})
	if err != nil {
		t.Fatalf("build result: %v", err)
	}

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}
	for _, token := range []string{
		"minimal.binlog:962-1186",
		"mysqlbinlog --base64-output=DECODE-ROWS -v --start-position=962 --stop-position=1186 /tmp/minimal.binlog",
		`data-copy="mysqlbinlog --base64-output=DECODE-ROWS -v --start-position=962 --stop-position=1186 /tmp/minimal.binlog"`,
	} {
		if !strings.Contains(html, token) {
			t.Fatalf("expected trend transaction replay evidence %q", token)
		}
	}
}

func TestRenderHTMLIncludesPatternTrendsSectionAndToggle(t *testing.T) {
	result := mustBuildPatternTrendResult(t)

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}
	for _, token := range []string{
		"Pattern Trends",
		`id="trend-pattern-chart"`,
		`data-pattern-view="share"`,
		`data-pattern-view="rows"`,
		`aria-pressed="true">Share of Rows</button>`,
		`aria-pressed="false">Rows</button>`,
	} {
		if !strings.Contains(html, token) {
			t.Fatalf("expected html output to contain %q, got %q", token, html)
		}
	}
	if !strings.Contains(html, "Default view shows share of rows") {
		t.Fatalf("expected html output to explain default view, got %q", html)
	}
}

func TestRenderHTMLPatternTrendLegendSitsBelowChart(t *testing.T) {
	result := mustBuildPatternTrendResult(t)

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}

	for _, token := range []string{
		".pattern-chart { width: 100%; height: 420px; min-height: 420px; }",
		"legend: { type: 'scroll', bottom: 0, textStyle: { color: text } }",
		"grid: { left: 50, right: 24, top: 24, bottom: 72 }",
	} {
		if !strings.Contains(html, token) {
			t.Fatalf("expected pattern trend layout token %q, got %q", token, html)
		}
	}
}

func TestRenderHTMLEmptyPatternTrendsSectionShowsEmptyState(t *testing.T) {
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

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}
	if !strings.Contains(html, "Pattern Trends") {
		t.Fatalf("expected pattern trend section, got %q", html)
	}
	if !strings.Contains(html, "No pattern trends available for the selected snapshots.") {
		t.Fatalf("expected empty state, got %q", html)
	}
	if strings.Contains(html, `id="trend-pattern-chart"`) {
		t.Fatalf("expected no chart container for empty pattern trends, got %q", html)
	}
}

func TestRenderHTMLContainsAllTrendEvidenceRefAnchors(t *testing.T) {
	result := Result{
		TrendSummary: []TrendFinding{
			{Kind: "rising_pattern", Title: "Rising", Summary: "pattern rose", EvidenceRefs: []EvidenceRef{{Section: "pattern_trends", Key: "p0", Label: "p0", Anchor: "pattern-0"}}},
			{Kind: "table_trend", Title: "Table", Summary: "table grew", EvidenceRefs: []EvidenceRef{{Section: "table_trends", Key: "shop.orders", Label: "shop.orders", Anchor: "table-0"}}},
			{Kind: "spike_outlier", Title: "Spike", Summary: "week3 spiked", EvidenceRefs: []EvidenceRef{{Section: "ordered_points", Key: "week3", Label: "week3", Anchor: "point-2"}}},
		},
		PatternTrends: []PatternTrend{{PatternKey: "p0", Label: "p0"}},
		TableTrends:   []TableTrend{{Schema: "shop", Table: "orders", DeltaRows: 1000}},
		Points: []Point{
			{Snapshot: SnapshotMeta{Name: "week1"}},
			{Snapshot: SnapshotMeta{Name: "week2"}},
			{Snapshot: SnapshotMeta{Name: "week3"}},
		},
	}

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("RenderHTML returned error: %v", err)
	}
	for _, anchor := range []string{"pattern-0", "table-0", "point-2"} {
		if !strings.Contains(html, `id="`+anchor+`"`) {
			t.Fatalf("html missing anchor %q", anchor)
		}
	}
}

func TestRenderHTMLTrendFindingsEscapeMaliciousContent(t *testing.T) {
	result := Result{
		TrendSummary: []TrendFinding{{
			Kind:    "rising_pattern",
			Title:   `<img src=x onerror=alert(1)>`,
			Summary: `<script>alert(1)</script>`,
			EvidenceRefs: []EvidenceRef{{
				Section: "pattern_trends",
				Key:     "evil",
				Label:   `<img src=x onerror=alert(1)>`,
				Anchor:  "pattern-0",
			}},
		}},
		PatternTrends: []PatternTrend{{PatternKey: "evil", Label: `<img src=x onerror=alert(1)>`}},
	}

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("RenderHTML returned error: %v", err)
	}
	if strings.Contains(html, "trendFindingsEl.innerHTML") {
		t.Fatalf("findings renderer should not use innerHTML")
	}
	if !strings.Contains(html, "textContent") {
		t.Fatalf("findings renderer should use textContent")
	}
	if strings.Contains(html, `<script>alert(1)</script>`) {
		t.Fatalf("html contains raw script tag from finding summary")
	}
	if strings.Contains(html, `<img src=x onerror=alert(1)>`) {
		t.Fatalf("html contains raw img injection from finding title or label")
	}
}

func TestRenderHTMLContainsEvidenceRefAnchors(t *testing.T) {
	result := mustBuildPatternTrendResult(t)

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}

	// Collect all evidence ref anchors from the result
	for _, finding := range result.TrendSummary {
		for _, ref := range finding.EvidenceRefs {
			anchor := `id="` + ref.Anchor + `"`
			if !strings.Contains(html, anchor) {
				t.Fatalf("evidence ref anchor %q not found in HTML output for finding %q", ref.Anchor, finding.Kind)
			}
		}
	}

	// Also verify section-level anchors exist
	for _, id := range []string{`id="section-pattern-trends"`, `id="section-table-trends"`, `id="section-ordered-points"`} {
		if !strings.Contains(html, id) {
			t.Fatalf("expected html output to contain %q", id)
		}
	}
}

func TestRenderHTMLAnchorsAreUniqueAcrossManyItems(t *testing.T) {
	// Build a result with 7 patterns to verify items beyond index 5 get unique anchors.
	reportWith7Patterns := func(name, label, start string, rows, txns, events, inserts, updates, deletes, alerts int) InputReport {
		patterns := make([]comparepkg.InputPattern, 7)
		for i := range patterns {
			key := fmt.Sprintf("pat%02d", i)
			patterns[i] = comparepkg.InputPattern{
				PatternKey:  key,
				Label:       key,
				TotalRows:   rows/7 + i*10,
				TxnCount:    txns / 7,
				EventCount:  events / 7,
				ShareOfRows: 1.0 / 7,
				ShareOfTxns: 1.0 / 7,
				Tables:      map[string]int{key: rows/7 + i*10},
				Operations:  map[string]int{"UPDATE": rows/7 + i*10},
			}
		}
		return testInputReportWithPatterns(name, label, start, rows, txns, events, inserts, updates, deletes, alerts, patterns)
	}

	result, err := BuildResult(BuildOptions{
		InputMode:   "explicit",
		SnapshotDir: "/tmp/snapshots",
		Points: []BuildInput{
			{Path: "/tmp/a.json", Report: reportWith7Patterns("a", "A", "2026-03-19T10:00:00Z", 700, 70, 840, 350, 250, 100, 0)},
			{Path: "/tmp/b.json", Report: reportWith7Patterns("b", "B", "2026-03-21T10:00:00Z", 1400, 140, 1680, 700, 500, 200, 1)},
		},
	})
	if err != nil {
		t.Fatalf("build result: %v", err)
	}

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}

	// Verify all 7 pattern anchors exist and are unique
	for i := 0; i < 7; i++ {
		anchor := fmt.Sprintf(`id="pattern-%d"`, i)
		if !strings.Contains(html, anchor) {
			t.Fatalf("expected html to contain %q for pattern index %d", anchor, i)
		}
	}

	// Verify point anchors exist for each snapshot
	for i := 0; i < len(result.Points); i++ {
		anchor := fmt.Sprintf(`id="point-%d"`, i)
		if !strings.Contains(html, anchor) {
			t.Fatalf("expected html to contain %q for point index %d", anchor, i)
		}
	}
}

func TestRenderHTMLUsesDOMAPINotInnerHTMLForFindings(t *testing.T) {
	result := mustBuildPatternTrendResult(t)

	// Inject a hostile summary into a finding to verify it cannot execute
	for i := range result.TrendSummary {
		result.TrendSummary[i].Summary = `growth<script>alert("xss")</script>`
		result.TrendSummary[i].EvidenceRefs = []EvidenceRef{{
			Section: "pattern_trends",
			Key:     `evil<img src=x onerror=alert(1)>`,
			Label:   `evil<img src=x onerror=alert(1)>`,
			Anchor:  "pattern-0",
		}}
	}

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}

	for _, forbidden := range []string{
		`<script>alert("xss")</script>`,
		`<img src=x onerror=alert(1)>`,
		`trendFindingsEl.innerHTML`,
	} {
		if strings.Contains(html, forbidden) {
			t.Fatalf("expected hostile content to be escaped / no innerHTML usage, found %q", forbidden)
		}
	}

	if !strings.Contains(html, "document.createElement") {
		t.Fatalf("expected findings JS to use document.createElement")
	}
	if !strings.Contains(html, ".textContent") {
		t.Fatalf("expected findings JS to use textContent")
	}
}

func TestRenderHTMLIncludesRecommendationSection(t *testing.T) {
	result := mustBuildPatternTrendResult(t)

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}

	for _, token := range []string{
		`id="trend-recommendations"`,
		"Recommended Next Checks",
		`id="trend-recommendations-list"`,
		"window.trendRecommendations",
	} {
		if !strings.Contains(html, token) {
			t.Fatalf("expected html output to contain %q", token)
		}
	}
}

func TestRenderHTMLUsesDOMAPINotInnerHTMLForRecommendations(t *testing.T) {
	result := Result{
		Recommendations: []Recommendation{{
			Kind:      "track_rising_pattern",
			Priority:  "high",
			Title:     `<img src=x onerror=alert(1)>`,
			Summary:   `<script>alert("xss")</script>`,
			Rationale: "test",
			EvidenceRefs: []EvidenceRef{{
				Section: "pattern_trends",
				Key:     `evil<img src=x onerror=alert(1)>`,
				Label:   `evil<img src=x onerror=alert(1)>`,
				Anchor:  "pattern-0",
			}},
		}},
		PatternTrends: []PatternTrend{{PatternKey: "evil", Label: "evil"}},
	}

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}

	for _, forbidden := range []string{
		`trendRecEl.innerHTML`,
		`<script>alert("xss")</script>`,
		`<img src=x onerror=alert(1)>`,
	} {
		if strings.Contains(html, forbidden) {
			t.Fatalf("expected no innerHTML usage and no raw hostile content, found %q", forbidden)
		}
	}
}

func TestRenderHTMLTrendDrilldownForSelectedPatterns(t *testing.T) {
	result := minimalTrendResult()
	result.PatternTrends = []PatternTrend{{
		PatternKey:        "p1",
		Label:             "P1",
		FirstShareOfRows:  0.10,
		LastShareOfRows:   0.55,
		DeltaShareOfRows:  0.45,
		FirstRows:         100,
		LastRows:          550,
		DeltaRows:         450,
		RowsSeries:        []PatternTrendRowsPoint{{SnapshotName: "s1", Rows: 100}, {SnapshotName: "s2", Rows: 550}},
		ShareOfRowsSeries: []PatternTrendSharePoint{{SnapshotName: "s1", ShareOfRows: 0.10}, {SnapshotName: "s2", ShareOfRows: 0.55}},
	}}
	result.PatternDrilldowns = []PatternDrilldown{{
		PatternKey:  "p1",
		Label:       "P1",
		WhySelected: "dominant share movement across the series",
		KeyPoints:   []TrendKeyPoint{{Label: "direction", Summary: "rising across series"}},
	}}

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}

	if !strings.Contains(html, `id="trend-pattern-drilldowns"`) {
		t.Error("expected trend-pattern-drilldowns container")
	}
	if !strings.Contains(html, `title.className = 'drilldown-label'`) {
		t.Error("expected drilldown label rendering hook in HTML")
	}
	if !strings.Contains(html, "P1") {
		t.Error("expected drilldown label text in HTML")
	}
	if !strings.Contains(html, "dominant share movement across the series") {
		t.Error("expected drilldown why_selected text in HTML")
	}
	if !strings.Contains(html, "direction") || !strings.Contains(html, "rising across series") {
		t.Error("expected key point label and summary in HTML")
	}
}

func TestRenderHTMLTrendDrilldownAlwaysPresent(t *testing.T) {
	result := minimalTrendResult()
	result.PatternDrilldowns = []PatternDrilldown{}

	html, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}

	if !strings.Contains(html, `id="trend-pattern-drilldowns"`) {
		t.Error("trend-pattern-drilldowns container should always be present")
	}
}
