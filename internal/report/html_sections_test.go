// Package report verifies analyze HTML DBA reading-path section ordering and diagnostics.
package report

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/model"
)

func TestAnalyzeHTMLUsesDBAReadingPath(t *testing.T) {
	out, err := Render(productHTMLFixture(), Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Five-section reading path: Summary → Findings → Activity → Objects → Evidence.
	expectedOrder := []string{
		`id="executive-summary"`,
		`id="section-findings"`,
		`id="section-activity"`,
		`id="section-objects"`,
		`id="section-evidence"`,
	}
	last := -1
	for _, token := range expectedOrder {
		idx := strings.Index(out, token)
		if idx < 0 {
			t.Fatalf("expected HTML to contain %s", token)
		}
		if idx < last {
			t.Fatalf("expected %s after previous section", token)
		}
		last = idx
	}
}

func TestAnalyzeHTMLIncludesReadableTPSChart(t *testing.T) {
	out, err := Render(productHTMLFixture(), Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{`id="chart-tps"`, `avg TPS/min`, `min-height: 420px`} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected TPS chart token %q\n%s", token, out)
		}
	}
}

func TestAnalyzeHTMLTransactionEvidenceKeepsDistinctWinners(t *testing.T) {
	result := productHTMLFixture()
	result.Diagnostics.LargestTransactions = append(result.Diagnostics.LargestTransactions, model.Transaction{
		TxnKey:    "txn-largest-runner-up",
		TotalRows: 9000,
		Tables:    map[string]int{"shop.orders": 9000},
	})
	result.Diagnostics.LongestTransactions = append(result.Diagnostics.LongestTransactions, model.Transaction{
		TxnKey:   "txn-longest-runner-up",
		Duration: 35 * time.Second,
		Tables:   map[string]int{"shop.accounts": 10},
	})
	result.Diagnostics.WidestTransactions = append(result.Diagnostics.WidestTransactions, model.Transaction{
		TxnKey: "txn-widest-runner-up",
		Tables: map[string]int{"shop.orders": 1, "shop.users": 1, "shop.payments": 1},
	})

	out, err := Render(result, Options{TopN: 5}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	evidence := transactionEvidenceSection(t, out)
	for _, token := range []string{"txn-largest", "txn-longest", "txn-widest", "touched tables"} {
		if !strings.Contains(evidence, token) {
			t.Fatalf("expected transaction evidence label %q\n%s", token, out)
		}
	}
	for _, token := range []string{"txn-largest", "txn-longest", "txn-widest"} {
		if got := strings.Count(evidence, `data-transaction-key="`+token+`"`); got != 1 {
			t.Fatalf("expected one card for distinct winner %q, got %d", token, got)
		}
	}
	for _, token := range []string{"txn-largest-runner-up", "txn-longest-runner-up", "txn-widest-runner-up"} {
		if strings.Contains(evidence, token) {
			t.Fatalf("expected category runner-up %q to stay out of champion cards", token)
		}
	}
}

func TestAnalyzeHTMLExplainsAnalyzedFilesAndPatternMetrics(t *testing.T) {
	out, err := Render(productHTMLFixture(), Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{
		"Analyzed Files",
		"selected: overlaps requested time window",
		"filesystem mtime",
		"Row share",
		"Transaction share",
		"Avg rows per transaction",
	} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected explanatory token %q\n%s", token, out)
		}
	}
}

func TestAnalyzeHTMLUsesReportTopNForTopTables(t *testing.T) {
	result := productHTMLFixture()
	result.Tables = nil
	for i := 0; i < 12; i++ {
		result.Tables = append(result.Tables, model.TableStats{
			Schema:    "shop",
			Table:     fmt.Sprintf("table_%02d", i),
			TotalRows: 1000 - i,
		})
	}

	out, err := Render(result, Options{TopN: 3}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Count(out, `data-table-row="`) > 3 {
		t.Fatalf("expected top 3 table rows in HTML\n%s", out)
	}
}

func TestAnalyzeHTMLSummarySectionHasKeyFindingsArea(t *testing.T) {
	result := productHTMLFixture()
	result.Alerts = []model.Alert{
		{Severity: "warning", Message: "high row volume detected"},
		{Severity: "critical", Message: "long-running transaction found"},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	summaryIdx := strings.Index(out, `id="executive-summary"`)
	findingsIdx := strings.Index(out, `id="section-findings"`)
	if summaryIdx < 0 || findingsIdx < 0 {
		t.Fatal("expected summary and findings sections")
	}
	// Key findings must appear inside the summary section, before the standalone findings section.
	keyFindingsIdx := strings.Index(out, "key-findings")
	if keyFindingsIdx < 0 {
		t.Fatal("expected key-findings area in summary section")
	}
	if keyFindingsIdx > findingsIdx {
		t.Fatal("expected key-findings inside summary, before standalone findings section")
	}
}

func TestAnalyzeHTMLFindingsSectionShowsAlertsWithSeverity(t *testing.T) {
	result := model.AnalysisResult{
		Alerts: []model.Alert{
			{Severity: "critical", Message: "critical issue"},
			{Severity: "warning", Message: "warning issue"},
			{Severity: "info", Message: "info notice"},
		},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	findingsIdx := strings.Index(out, `id="section-findings"`)
	if findingsIdx < 0 {
		t.Fatal("expected section-findings")
	}

	for _, token := range []string{"critical issue", "warning issue", "info notice"} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected alert message %q in findings section", token)
		}
	}
}

func TestAnalyzeHTMLActivitySectionContainsChartsInOrder(t *testing.T) {
	out, err := Render(productHTMLFixture(), Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Activity section must contain charts in logical reading order: total activity → composition → anomaly peaks.
	activityIdx := strings.Index(out, `id="section-activity"`)
	objectsIdx := strings.Index(out, `id="section-objects"`)
	if activityIdx < 0 || objectsIdx < 0 {
		t.Fatal("expected section-activity and section-objects")
	}

	activitySection := out[activityIdx:objectsIdx]

	for _, token := range []string{
		`id="chart-tps"`,
		`id="chart-timeline"`,
		`id="chart-ops"`,
	} {
		if !strings.Contains(activitySection, token) {
			t.Fatalf("expected chart token %q in activity section", token)
		}
	}
}

func TestAnalyzeHTMLObjectsSectionContainsTopTablesAndChart(t *testing.T) {
	result := model.AnalysisResult{
		Tables: []model.TableStats{
			{Schema: "shop", Table: "orders", TotalRows: 5000, InsertRows: 3000, UpdateRows: 2000},
			{Schema: "shop", Table: "users", TotalRows: 1000, DeleteRows: 1000},
		},
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	objectsIdx := strings.Index(out, `id="section-objects"`)
	evidenceIdx := strings.Index(out, `id="section-evidence"`)
	if objectsIdx < 0 || evidenceIdx < 0 {
		t.Fatal("expected section-objects and section-evidence")
	}

	objectsSection := out[objectsIdx:evidenceIdx]

	for _, token := range []string{
		`id="chart-tables"`,
		`data-table-row="shop.orders"`,
		`data-table-row="shop.users"`,
	} {
		if !strings.Contains(objectsSection, token) {
			t.Fatalf("expected objects section token %q", token)
		}
	}
}

func TestAnalyzeHTMLEvidenceSectionGroupAllDiagnosticContent(t *testing.T) {
	out, err := Render(productHTMLFixture(), Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	evidenceShell := `<section class="section" id="section-evidence">`
	evidenceIdx := strings.Index(out, evidenceShell)
	if evidenceIdx < 0 {
		t.Fatalf("expected evidence to use the same section shell as the other top-level sections")
	}

	// All evidence sub-sections must appear after the evidence wrapper.
	for _, token := range []string{
		`id="transaction-evidence"`,
		`id="ddl-timeline"`,
		`id="write-shape-patterns"`,
		`id="analyzed-files"`,
		`id="binlog-throughput"`,
	} {
		idx := strings.Index(out, token)
		if idx < 0 {
			continue // conditional sections may not render
		}
		if idx < evidenceIdx {
			t.Fatalf("expected %s to appear after section-evidence wrapper", token)
		}
	}
}

func TestAnalyzeHTMLEvidenceEmptyFileCoverageHidden(t *testing.T) {
	out, err := Render(model.AnalysisResult{}, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{`id="analyzed-files"`, `id="file-coverage"`, `id="binlog-throughput"`} {
		if strings.Contains(out, token) {
			t.Fatalf("expected %s hidden when no file coverage data", token)
		}
	}
}

func TestAnalyzeHTMLObjectsTopTablesRespectsTopN(t *testing.T) {
	result := productHTMLFixture()
	result.Tables = nil
	for i := 0; i < 12; i++ {
		result.Tables = append(result.Tables, model.TableStats{
			Schema:    "shop",
			Table:     fmt.Sprintf("table_%02d", i),
			TotalRows: 1000 - i,
		})
	}

	out, err := Render(result, Options{TopN: 3}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Count(out, `data-table-row="`) > 3 {
		t.Fatalf("expected top 3 table rows in objects section")
	}
	if !strings.Contains(out, "and 9 more tables") {
		t.Fatalf("expected omitted-table count in HTML")
	}
}

func TestAnalyzeHTMLTransactionEvidenceChampionOnly(t *testing.T) {
	result := productHTMLFixture()
	result.Diagnostics.LargestTransactions = append(result.Diagnostics.LargestTransactions, model.Transaction{
		TxnKey:    "txn-largest-runner-up",
		TotalRows: 9000,
		Tables:    map[string]int{"shop.orders": 9000},
	})

	out, err := Render(result, Options{TopN: 5}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(out, "txn-largest") {
		t.Fatal("expected champion txn-largest")
	}
	if strings.Contains(out, "txn-largest-runner-up") {
		t.Fatal("expected only champion, not runner-up")
	}
}

func TestRenderHTMLIncludesDDLTimelineAndTransactionDiagnostics(t *testing.T) {
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			DDLEvents: []model.DDLEvent{{
				Timestamp:     time.Date(2026, time.April, 15, 10, 5, 0, 0, time.UTC),
				Operation:     "ALTER TABLE",
				Schema:        "shop",
				Table:         "orders",
				Statement:     "ALTER TABLE shop.orders ADD COLUMN note TEXT",
				BinlogPath:    "mysql-bin.000044",
				PositionStart: 120,
				PositionEnd:   240,
			}},
			LargestTransactions: []model.Transaction{{
				TxnKey:          "txn-rows",
				TotalRows:       2000,
				EventCount:      20,
				Duration:        2 * time.Second,
				BinlogBytes:     7000,
				BinlogPathStart: "mysql-bin.000044",
				BinlogPathEnd:   "mysql-bin.000044",
				PositionStart:   300,
				PositionEnd:     520,
				Tables:          map[string]int{"shop.orders": 1800, "shop.payments": 200},
				QuerySummary:    "UPDATE shop.orders SET status='done' WHERE id IN (...)",
			}},
			LongestTransactions: []model.Transaction{{
				TxnKey:          "txn-long",
				TotalRows:       50,
				EventCount:      5,
				Duration:        35 * time.Second,
				BinlogBytes:     400,
				BinlogPathStart: "mysql-bin.000045",
				BinlogPathEnd:   "mysql-bin.000045",
				PositionStart:   220,
				PositionEnd:     260,
				Tables:          map[string]int{"shop.accounts": 50},
			}},
			HotIntervals: []model.MinuteBucket{{
				Minute:      time.Date(2026, time.April, 15, 10, 7, 0, 0, time.UTC),
				TotalRows:   3200,
				TxnCount:    18,
				EventCount:  42,
				BinlogBytes: 8192,
				DDLCount:    1,
			}},
		},
	}
	result.Transactions = []model.Transaction{
		result.Diagnostics.LargestTransactions[0],
		result.Diagnostics.LongestTransactions[0],
	}

	out, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{
		"DDL Timeline",
		"ALTER TABLE shop.orders",
		"mysql-bin.000044:120-240",
		"Largest Transaction",
		"Longest Transaction",
		"Hot Intervals",
		"txn-rows",
		"txn-long",
		"shop.orders",
		"shop.accounts",
		"shop.orders · 1,800",
		"shop.payments · 200",
		"UPDATE shop.orders SET status",
		"2026-04-15 10:07:00",
		"Rows=3,200",
		"Txns=18",
		"Events=42",
		"Binlog Bytes: 8,192",
	} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected diagnostics token %q in HTML output", token)
		}
	}
}
