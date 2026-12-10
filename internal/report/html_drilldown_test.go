// Package report verifies analyze HTML pattern drilldown and evidence card rendering.
package report

import (
	"strings"
	"testing"
	"time"

	"binlogviz/internal/model"
)

func productHTMLFixture() model.AnalysisResult {
	result := productTextFixture()
	start := time.Date(2026, 4, 17, 9, 0, 0, 0, time.UTC)

	result.PatternDrilldowns = []model.PatternDrilldown{{
		PatternKey:    "shop.orders|UPDATE|medium",
		Label:         "shop.orders / UPDATE / medium batch",
		WhySelected:   "dominant updater during the incident window",
		ShareOfRows:   0.90,
		ShareOfTxns:   0.80,
		AvgRowsPerTxn: 90,
		SignalFlags:   model.PatternSignalFlags{Dominance: true},
		BusiestMinutes: []model.PatternPeakMinute{
			{Minute: start.Add(time.Minute), TotalRows: 9000, TxnCount: 100},
		},
	}}
	result.Diagnostics.FileCoverage = model.FileCoverage{
		Selected: []model.FileCoverageItem{{
			BinlogPath:   "mysql-bin.000044",
			Reason:       "selected: overlaps requested time window",
			Size:         1073746389,
			FirstEventAt: start,
			LastEventAt:  start.Add(10 * time.Minute),
		}},
		Skipped: []model.FileCoverageItem{{
			BinlogPath: "mysql-bin.000045",
			Reason:     "skipped: mtime coarse filter",
			Size:       1073747711,
		}},
	}
	result.Diagnostics.FileSegments = []model.FileSegment{{
		StartTime:   start,
		EndTime:     start.Add(5 * time.Minute),
		BinlogBytes: 20480,
		Rows:        500,
		Events:      75,
	}}
	result.Diagnostics.LargestTransactions = []model.Transaction{{
		TxnKey:          "txn-largest",
		TotalRows:       12000,
		Duration:        20 * time.Second,
		BinlogBytes:     20480,
		EventCount:      80,
		Tables:          map[string]int{"shop.orders": 11000, "shop.order_items": 1000},
		QuerySummary:    "UPDATE shop.orders SET status = 'paid' WHERE id BETWEEN ? AND ?",
		BinlogPathStart: "mysql-bin.000044",
		PositionStart:   12345,
		PositionEnd:     23456,
	}}
	result.Diagnostics.LongestTransactions = []model.Transaction{{
		TxnKey:          "txn-longest",
		TotalRows:       8000,
		Duration:        48 * time.Second,
		BinlogBytes:     18432,
		EventCount:      60,
		Tables:          map[string]int{"shop.orders": 5000, "shop.users": 3000},
		QuerySummary:    "UPDATE shop.users SET state = 'locked' WHERE tenant_id = ?",
		BinlogPathStart: "mysql-bin.000044",
		PositionStart:   34567,
		PositionEnd:     45678,
	}}
	result.Diagnostics.WidestTransactions = []model.Transaction{{
		TxnKey:          "txn-widest",
		TotalRows:       6000,
		Duration:        12 * time.Second,
		BinlogBytes:     12288,
		EventCount:      45,
		Tables:          map[string]int{"shop.orders": 2000, "shop.order_items": 1500, "shop.users": 1200, "shop.payments": 900, "shop.audit_logs": 400},
		QuerySummary:    "UPDATE multiple shop tables in one logical settlement txn",
		BinlogPathStart: "mysql-bin.000044",
		PositionStart:   56789,
		PositionEnd:     67890,
	}}
	result.Transactions = []model.Transaction{
		result.Diagnostics.LargestTransactions[0],
		result.Diagnostics.LongestTransactions[0],
		result.Diagnostics.WidestTransactions[0],
	}
	return result
}

func TestHTMLPatternDrilldown_SelectedPatternsGetCard(t *testing.T) {
	result := model.AnalysisResult{
		Summary: model.WorkloadSummary{TotalTransactions: 1, TotalRows: 100},
		PatternDrilldowns: []model.PatternDrilldown{
			{
				PatternKey:    "p1",
				Label:         "big insert batch",
				WhySelected:   "high signal: dominant",
				ShareOfRows:   0.80,
				ShareOfTxns:   0.70,
				AvgRowsPerTxn: 500,
				SignalFlags:   model.PatternSignalFlags{Dominance: true},
				BusiestMinutes: []model.PatternPeakMinute{
					{Minute: time.Date(2026, 4, 12, 10, 0, 0, 0, time.UTC), TotalRows: 30000, TxnCount: 60},
				},
			},
		},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "drilldown") {
		t.Fatal("expected drilldown card in HTML output")
	}
	if !strings.Contains(out, "high signal: dominant") {
		t.Fatal("expected why_selected text in HTML output")
	}
}

func TestHTMLPatternDrilldown_IncludesMetricHelp(t *testing.T) {
	result := model.AnalysisResult{
		PatternDrilldowns: []model.PatternDrilldown{
			{
				PatternKey:  "p1",
				WhySelected: "dominant",
				ShareOfRows: 0.80,
				ShareOfTxns: 0.70,
			},
		},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Should include inline help for share metrics
	if !strings.Contains(out, "share of rows") {
		t.Fatal("expected share of rows help text in HTML")
	}
}

func TestHTMLPatternDrilldown_NoUnboundedList(t *testing.T) {
	result := model.AnalysisResult{
		PatternDrilldowns: []model.PatternDrilldown{
			{
				PatternKey:  "p1",
				WhySelected: "dominant",
				BusiestMinutes: []model.PatternPeakMinute{
					{Minute: time.Date(2026, 4, 12, 10, 0, 0, 0, time.UTC), TotalRows: 30000},
					{Minute: time.Date(2026, 4, 12, 10, 1, 0, 0, time.UTC), TotalRows: 15000},
					{Minute: time.Date(2026, 4, 12, 10, 2, 0, 0, time.UTC), TotalRows: 5000},
				},
			},
		},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Count rendered minute divs — 1 from CSS definition + at most 2 rendered = max 3
	// Subtract 1 for the CSS class definition
	renderedCount := strings.Count(out, "drilldown-minute") - 1 // -1 for CSS definition
	if renderedCount > 2 {
		t.Fatalf("expected at most 2 rendered drilldown minutes in HTML, got %d", renderedCount)
	}
}

func TestHTMLPatternDrilldown_NotRenderedWhenEmpty(t *testing.T) {
	result := model.AnalysisResult{
		Summary: model.WorkloadSummary{TotalTransactions: 1},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// The section header "Pattern Drilldowns" should not appear when empty
	if strings.Contains(out, "Pattern Drilldowns") {
		t.Fatal("expected no Pattern Drilldowns section when PatternDrilldowns is empty")
	}
}

func TestRenderHTMLUsesExpandedResponsiveChartLayout(t *testing.T) {
	out, err := Render(model.AnalysisResult{}, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{
		"chart-panel chart-panel-wide",
		"grid-template-columns: repeat(2, minmax(0, 1fr));",
		".chart-box { width: 100%; height: 320px; }",
	} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected responsive chart layout token %q in HTML output", token)
		}
	}
}

func TestRenderHTMLTopTablesChartHidesLegend(t *testing.T) {
	out, err := Render(model.AnalysisResult{}, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "legend: { show: false }") {
		t.Fatal("expected top tables chart legend to be disabled")
	}
}

func TestRenderHTMLTopTablesExposeInlineActivityPanel(t *testing.T) {
	result := model.AnalysisResult{
		Tables: []model.TableStats{{
			Schema: "shop",
			Table:  "orders",
			Activity: []model.TableActivityPoint{
				{
					Minute:      time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC),
					Rows:        5,
					InsertRows:  3,
					UpdateRows:  2,
					EventCount:  2,
					BinlogBytes: 200,
				},
				{
					Minute:      time.Date(2026, time.April, 15, 10, 1, 0, 0, time.UTC),
					Rows:        1,
					DeleteRows:  1,
					EventCount:  1,
					BinlogBytes: 50,
				},
			},
		}},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{
		`data-table-key="shop.orders"`,
		`table-detail-panel`,
		`chart-table-activity-73686f702e6f7264657273`,
		`chart-table-ops-73686f702e6f7264657273`,
		`window.tableActivitySeries =`,
	} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected inline top-table drilldown token %q in HTML output", token)
		}
	}

	// Verify Y-axis labels are present in drill-down charts.
	for _, label := range []string{
		`name: 'Rows\/min'`,
		`left: 58, right: 16`,
	} {
		if !strings.Contains(out, label) {
			t.Fatalf("expected drill-down chart Y-axis config %q in HTML output", label)
		}
	}
}

func TestRenderHTMLFileCoverageSection(t *testing.T) {
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			FileCoverage: model.FileCoverage{
				Selected: []model.FileCoverageItem{
					{
						BinlogPath:   "mysql-bin.000001",
						Reason:       "selected",
						Size:         1024000,
						FirstEventAt: time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC),
						LastEventAt:  time.Date(2026, 4, 15, 10, 30, 0, 0, time.UTC),
					},
				},
				Skipped: []model.FileCoverageItem{
					{
						BinlogPath: "mysql-bin.000003",
						Reason:     "outside window",
						Size:       2048,
					},
				},
			},
		},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{
		`id="file-coverage"`,
		"mysql-bin.000001",
		"mysql-bin.000003",
		"outside window",
	} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected file coverage token %q in HTML output", token)
		}
	}
}

func TestRenderHTMLDistinguishesInputFileSizeFromCountedEventBytes(t *testing.T) {
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			FileCoverage: model.FileCoverage{
				Selected: []model.FileCoverageItem{
					{BinlogPath: "mysql-bin.000001", Size: 1000},
					{BinlogPath: "mysql-bin.000002", Size: 2000},
				},
			},
			CountedEventBytes: 250,
		},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, want := range []string{
		"Input File Size",
		"2.9 KB",
		"Counted Event Bytes",
		"250 B",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected HTML output to contain %q, got:\n%s", want, out)
		}
	}
	if strings.Index(out, "Input File Size") > strings.Index(out, `id="section-findings"`) {
		t.Fatal("expected input file size near the executive summary")
	}
}

func TestRenderHTMLShowsUnavailableWhenSelectedFileSizeIsMissing(t *testing.T) {
	out, err := Render(model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			FileCoverage: model.FileCoverage{
				Selected: []model.FileCoverageItem{{BinlogPath: "legacy.binlog"}},
			},
		},
	}, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "Input File Size") || !strings.Contains(out, "N/A") {
		t.Fatalf("expected missing file size to be unavailable, got:\n%s", out)
	}
	if idx := strings.Index(out, "legacy.binlog"); idx >= 0 {
		row := out[idx:]
		if end := strings.Index(row, "</tr>"); end >= 0 {
			row = row[:end]
		}
		if strings.Contains(row, "0 B") {
			t.Fatalf("missing file size must not render as zero in the coverage row, got:\n%s", row)
		}
	}
}

func TestRenderHTMLHidesFileCoverageSectionWhenEmpty(t *testing.T) {
	out, err := Render(model.AnalysisResult{}, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, token := range []string{`id="analyzed-files"`, `id="file-coverage"`} {
		if strings.Contains(out, token) {
			t.Fatalf("expected no file coverage section token %q when coverage is empty", token)
		}
	}
}

func TestRenderHTMLBinlogThroughputSection(t *testing.T) {
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			FileSegments: []model.FileSegment{
				{
					StartTime:   time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC),
					EndTime:     time.Date(2026, 4, 15, 10, 5, 0, 0, time.UTC),
					BinlogBytes: 20480,
					Rows:        500,
					Events:      75,
				},
				{
					StartTime:   time.Date(2026, 4, 15, 10, 5, 0, 0, time.UTC),
					EndTime:     time.Date(2026, 4, 15, 10, 10, 0, 0, time.UTC),
					BinlogBytes: 40960,
					Rows:        1000,
					Events:      150,
				},
			},
		},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{
		`id="binlog-throughput"`,
		"chart-throughput",
	} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected binlog throughput token %q in HTML output", token)
		}
	}
}

func TestRenderHTMLTransactionEvidenceCards(t *testing.T) {
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			LargestTransactions: []model.Transaction{{
				TxnKey:          "txn-evidence",
				StartTime:       time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC),
				EndTime:         time.Date(2026, 4, 15, 10, 0, 5, 0, time.UTC),
				Duration:        5 * time.Second,
				TotalRows:       2000,
				EventCount:      25,
				BinlogBytes:     16384,
				BinlogPathStart: "mysql-bin.000044",
				BinlogPathEnd:   "mysql-bin.000045",
				PositionStart:   300,
				PositionEnd:     520,
				Tables:          map[string]int{"shop.orders": 1800, "shop.payments": 200},
				Operations:      map[string]int{"UPDATE": 2000},
				QuerySummary:    "UPDATE shop.orders SET status='done'",
			}},
			LongestTransactions: []model.Transaction{{
				TxnKey:          "txn-long",
				Duration:        35 * time.Second,
				TotalRows:       50,
				EventCount:      5,
				BinlogBytes:     512,
				BinlogPathStart: "mysql-bin.000010",
				BinlogPathEnd:   "mysql-bin.000010",
				PositionStart:   100,
				PositionEnd:     200,
				Tables:          map[string]int{"shop.accounts": 50},
			}},
			WidestTransactions: []model.Transaction{{
				TxnKey:    "txn-wide",
				TotalRows: 100,
				Duration:  2 * time.Second,
				Tables:    map[string]int{"shop.orders": 60, "shop.users": 40},
			}},
		},
	}
	result.Transactions = append([]model.Transaction{},
		result.Diagnostics.LargestTransactions[0],
		result.Diagnostics.LongestTransactions[0],
		result.Diagnostics.WidestTransactions[0],
	)

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{
		`id="transaction-evidence"`,
		"mysql-bin.000044:300-mysql-bin.000045:520",
		"txn-evidence", // largest
		"txn-long",     // longest
		"txn-wide",     // widest
	} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected transaction evidence token %q in HTML output", token)
		}
	}
}

func transactionEvidenceSection(t *testing.T, out string) string {
	t.Helper()
	start := strings.Index(out, `id="transaction-evidence"`)
	if start < 0 {
		t.Fatal("expected transaction evidence section")
	}
	section := out[start:]
	if end := strings.Index(section, `id="ddl-timeline"`); end >= 0 {
		section = section[:end]
	}
	return section
}

func TestRenderHTMLTransactionEvidenceDeduplicatesUniformChampion(t *testing.T) {
	txn := model.Transaction{
		TxnKey:      "txn-uniform",
		TotalRows:   100,
		EventCount:  10,
		Duration:    5 * time.Second,
		BinlogBytes: 2048,
		Tables:      map[string]int{"shop.orders": 100},
	}
	result := model.AnalysisResult{
		Transactions: []model.Transaction{
			txn,
			{TxnKey: "txn-runner-up", TotalRows: 90, Duration: 4 * time.Second},
		},
		Diagnostics: model.Diagnostics{
			LargestTransactions: []model.Transaction{txn},
			LongestTransactions: []model.Transaction{txn},
			WidestTransactions:  []model.Transaction{txn},
		},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	evidence := transactionEvidenceSection(t, out)
	if got := strings.Count(evidence, `data-transaction-key="txn-uniform"`); got != 1 {
		t.Fatalf("expected one uniform winner card, got %d", got)
	}
	for _, token := range []string{"Largest Transaction by Rows", "Longest Transaction by Duration", "Widest Transaction by Touched Tables"} {
		if !strings.Contains(evidence, token) {
			t.Fatalf("expected uniform winner annotation %q", token)
		}
	}
	lookupStart := strings.Index(out, `id="transaction-lookup"`)
	if lookupStart < 0 {
		t.Fatal("expected bounded transaction lookup section")
	}
	lookupEnd := strings.Index(out[lookupStart:], `id="transaction-evidence"`)
	if lookupEnd < 0 {
		t.Fatal("expected transaction evidence section after lookup")
	}
	lookup := out[lookupStart : lookupStart+lookupEnd]
	if !strings.Contains(lookup, `data-transaction-key="txn-runner-up"`) {
		t.Fatal("expected bounded ranked list to expose the additional transaction")
	}
}

func TestRenderHTMLTransactionEvidenceIsSearchable(t *testing.T) {
	result := model.AnalysisResult{
		Transactions: []model.Transaction{{
			TxnKey:    "txn-5",
			TotalRows: 100,
		}},
		Diagnostics: model.Diagnostics{
			LargestTransactions: []model.Transaction{{
				TxnKey:    "txn-6",
				TotalRows: 100,
			}},
		},
	}
	result.Transactions = append(result.Transactions, result.Diagnostics.LargestTransactions[0])

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, token := range []string{
		`id="transaction-filter-input"`,
		`id="transaction-lookup"`,
		`data-transaction-key="txn-5"`,
		`data-transaction-key="txn-6"`,
		"transactionFilterInput.addEventListener",
		"key.indexOf(query) !== -1",
	} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected searchable transaction token %q", token)
		}
	}
}
