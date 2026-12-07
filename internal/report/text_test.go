// Package report verifies incident-brief text rendering and opt-in detail sections.
package report

import (
	"strings"
	"testing"
	"time"

	"binlogviz/internal/model"
)

func sampleTransactionWithQueryContext() model.Transaction {
	return model.Transaction{
		TxnKey:       "txn-1",
		TotalRows:    100,
		EventCount:   2,
		Duration:     5 * time.Second,
		QuerySummary: "UPDATE orders SET status = ? WHERE id = ?",
		QueryContext: model.NewQueryContext("UPDATE orders SET status = 'paid' WHERE id = 42"),
	}
}

func TestRenderTextTopFindingsComeFromAlertsNotHotIntervals(t *testing.T) {
	result := productTextFixture()
	result.Alerts = nil
	result.Diagnostics.Findings = nil
	result.Diagnostics.HotIntervals = []model.MinuteBucket{{
		Minute:    time.Date(2026, 3, 15, 14, 10, 0, 0, time.UTC),
		TotalRows: 5,
		TxnCount:  4,
	}}
	result.Diagnostics.LongestTransactions = []model.Transaction{{
		TxnKey:    "txn-tiny",
		TotalRows: 2,
		Duration:  0,
		Tables:    map[string]int{"testdb.users": 2},
	}}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Contains(out, "[critical] Write spike") {
		t.Fatalf("text findings synthesized a critical spike from a 5-row hot interval:\n%s", out)
	}
	if strings.Contains(out, "[warning] Longest transaction") {
		t.Fatalf("text findings synthesized a warning from a 0s/2-row transaction:\n%s", out)
	}
	if !strings.Contains(out, "No high-signal findings detected.") {
		t.Fatalf("expected empty alerts/findings to render no findings:\n%s", out)
	}
}

func TestRenderTextCleanReportOmitsFirstSuspiciousPosition(t *testing.T) {
	forceEnglishReportLocale(t)
	result := productTextFixture()
	result.Alerts = nil
	result.Diagnostics.Findings = nil

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Contains(out, "First suspicious position") {
		t.Fatalf("clean report must not label transaction evidence as suspicious:\n%s", out)
	}
	if !strings.Contains(out, "txn-largest") || !strings.Contains(out, "Largest") {
		t.Fatalf("clean report must retain normal largest transaction evidence:\n%s", out)
	}
}

func TestRenderTextUsesTransactionBackedFindingLocation(t *testing.T) {
	forceEnglishReportLocale(t)
	result := productTextFixture()
	result.Alerts = nil
	result.Diagnostics.Findings = []model.Finding{{
		Kind:   "large_transaction",
		TxnKey: "txn-largest",
	}}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "First suspicious position: mysql-bin.000044:210") {
		t.Fatalf("expected suspicious position from the finding's transaction:\n%s", out)
	}
}

func TestRenderTextUsesTransactionBackedAlertLocation(t *testing.T) {
	forceEnglishReportLocale(t)
	result := productTextFixture()
	result.Diagnostics.Findings = nil
	result.Alerts = []model.Alert{{
		Type:   "large_transaction",
		TxnKey: "txn-largest",
	}}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "First suspicious position: mysql-bin.000044:210") {
		t.Fatalf("expected suspicious position from the alert's transaction:\n%s", out)
	}
}

func TestRenderTextTopFindingsUseSameAlertsAsJSON(t *testing.T) {
	result := productTextFixture()
	result.Diagnostics.Findings = []model.Finding{{
		Kind:     "spike",
		Severity: "warning",
		Message:  "Write spike detected",
	}}
	result.Alerts = []model.Alert{{
		Type:     "spike",
		Severity: "warning",
		Message:  "Write spike detected",
	}}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "[warning] Write spike detected") {
		t.Fatalf("expected text findings to use the JSON alert/finding message:\n%s", out)
	}
	if strings.Contains(out, "[critical] Write spike") {
		t.Fatalf("text findings should not invent a critical severity:\n%s", out)
	}
}

func TestRenderTextIncidentBriefPutsTablesAndTxnsBeforeFindings(t *testing.T) {
	result := productTextFixture()
	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	tables := strings.Index(out, "=== Top Tables ===")
	txns := strings.Index(out, "=== Top Transactions ===")
	findings := strings.Index(out, "=== Top Findings ===")
	if tables < 0 || txns < 0 || findings < 0 {
		t.Fatalf("missing incident-brief sections\n%s", out)
	}
	if tables >= txns || txns >= findings {
		t.Fatalf("expected tables then txns then findings, got tables=%d txns=%d findings=%d\n%s", tables, txns, findings, out)
	}
	if !strings.Contains(out, "ROW images / logical rows") {
		t.Fatalf("expected ROW/logical-row capability line in summary\n%s", out)
	}
}

func TestRenderTextDefaultIsConciseDiagnosticSummary(t *testing.T) {
	result := productTextFixture()

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{"Summary", "Top Findings", "Activity", "Top Tables", "Top Transactions", "Next Actions"} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected default text report to contain %q\n%s", token, out)
		}
	}
	for _, hidden := range []string{"Minute Activity", "Top Patterns", "2026-04-17 09:01: 9000 rows", "Write Shape Patterns"} {
		if strings.Contains(out, hidden) {
			t.Fatalf("default text report should hide %q\n%s", hidden, out)
		}
	}
}

func TestRenderTextDistinguishesInputFileSizeFromCountedEventBytes(t *testing.T) {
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

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, want := range []string{
		"Input File Size: 2.9KB",
		"Counted Event Bytes: 250B",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected text output to contain %q, got:\n%s", want, out)
		}
	}
}

func TestRenderTextShowsUnavailableWhenSelectedFileSizeIsMissing(t *testing.T) {
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{
			FileCoverage: model.FileCoverage{
				Selected: []model.FileCoverageItem{{BinlogPath: "legacy.binlog"}},
			},
			CountedEventBytes: 250,
		},
	}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "Input File Size: N/A") {
		t.Fatalf("expected missing file size to be unavailable, got:\n%s", out)
	}
	if strings.Contains(out, "Input File Size: 0B") {
		t.Fatalf("missing file size must not render as zero, got:\n%s", out)
	}
}

func TestRenderTextTopTablesUsesAlignedTableAndTopLimit(t *testing.T) {
	result := productTextFixture()
	result.Tables = []model.TableStats{
		{Schema: "epct", Table: "enter_dealer_contract_base_quarter", TotalRows: 2744948, TxnCount: 1486, EventCount: 128304},
		{Schema: "shop", Table: "users", TotalRows: 1000, TxnCount: 20, EventCount: 80},
	}
	out, err := Render(result, Options{TopN: 1}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(out, "#  Table") || !strings.Contains(out, "Affected Rows") || !strings.Contains(out, "Row Share") {
		t.Fatalf("expected explicit top tables header\n%s", out)
	}
	if !strings.Contains(out, "DML shares are of affected rows; DDL share is of binlog events.") {
		t.Fatalf("expected top tables metric explanation\n%s", out)
	}
	if !strings.Contains(out, "epct.enter_dealer_contract_base_quarter") {
		t.Fatalf("expected top table\n%s", out)
	}
	if strings.Contains(out, "shop.users") {
		t.Fatalf("expected top limit to hide second table\n%s", out)
	}

	var header, row string
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "  #  Table") {
			header = line
		}
		if strings.Contains(line, "epct.enter_dealer_contract_base_quarter") {
			row = line
		}
	}
	if header == "" || row == "" {
		t.Fatalf("expected top tables header and row\n%s", out)
	}
	if got, want := strings.Index(row, "2744948")+len("2744948"), strings.Index(header, "Affected Rows")+len("Affected Rows"); got != want {
		t.Fatalf("affected rows column is misaligned: row ends at %d, header ends at %d\n%s", got, want, out)
	}
}

func TestRenderTextTopTablesOperationBreakdown(t *testing.T) {
	result := productTextFixture()
	result.Tables = []model.TableStats{
		{
			Schema: "shop", Table: "orders",
			TotalRows: 1000, InsertRows: 600, UpdateRows: 300, DeleteRows: 100,
			TxnCount: 50, EventCount: 200, DDLCount: 2,
		},
	}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, want := range []string{
		"INSERT", "UPDATE", "DELETE", "DDL Events",
		"600 (60.0%)", "300 (30.0%)", "100 (10.0%)", "2 (1.0%)",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected text to contain %q\n%s", want, out)
		}
	}
}

func TestRenderTextTopTablesInsertOnly(t *testing.T) {
	result := productTextFixture()
	result.Tables = []model.TableStats{
		{
			Schema: "shop", Table: "orders",
			TotalRows: 5000, InsertRows: 5000, UpdateRows: 0, DeleteRows: 0,
			TxnCount: 100, EventCount: 100, DDLCount: 0,
		},
	}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(out, "5000 (100.0%)") {
		t.Fatalf("expected INSERT 100%%\n%s", out)
	}
	if !strings.Contains(out, "0 (0.0%)") {
		t.Fatalf("expected zero operations to show 0%%\n%s", out)
	}
}

func TestRenderTextTopTablesUpdateOnly(t *testing.T) {
	result := productTextFixture()
	result.Tables = []model.TableStats{
		{
			Schema: "shop", Table: "orders",
			TotalRows: 3000, InsertRows: 0, UpdateRows: 3000, DeleteRows: 0,
			TxnCount: 50, EventCount: 150, DDLCount: 0,
		},
	}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(out, "3000 (100.0%)") {
		t.Fatalf("expected UPDATE 100%%\n%s", out)
	}
	if !strings.Contains(out, "0 (0.0%)") {
		t.Fatalf("expected zero INSERT/DELETE to show 0%%\n%s", out)
	}
}

func TestRenderTextTopTablesDeleteOnly(t *testing.T) {
	result := productTextFixture()
	result.Tables = []model.TableStats{
		{
			Schema: "shop", Table: "orders",
			TotalRows: 2000, InsertRows: 0, UpdateRows: 0, DeleteRows: 2000,
			TxnCount: 30, EventCount: 100, DDLCount: 0,
		},
	}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(out, "2000 (100.0%)") {
		t.Fatalf("expected DELETE 100%%\n%s", out)
	}
	if !strings.Contains(out, "0 (0.0%)") {
		t.Fatalf("expected zero INSERT/UPDATE to show 0%%\n%s", out)
	}
}

func TestRenderTextTopTablesDDLZeroDenominator(t *testing.T) {
	result := productTextFixture()
	result.Tables = []model.TableStats{
		{
			Schema: "shop", Table: "orders",
			TotalRows: 100, InsertRows: 100, UpdateRows: 0, DeleteRows: 0,
			TxnCount: 1, EventCount: 0, DDLCount: 0,
		},
	}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(out, "0 (\u2014)") {
		t.Fatalf("expected em dash for zero event denominator\n%s", out)
	}
}

func TestRenderTextTopTablesDDLZeroAffectedRows(t *testing.T) {
	result := productTextFixture()
	result.Tables = []model.TableStats{
		{
			Schema: "shop", Table: "orders",
			TotalRows: 0, InsertRows: 0, UpdateRows: 0, DeleteRows: 0,
			TxnCount: 1, EventCount: 50, DDLCount: 5,
		},
	}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(out, "0 (\u2014)") {
		t.Fatalf("expected em dash for zero affected rows denominator\n%s", out)
	}
	if !strings.Contains(out, "5 (10.0%)") {
		t.Fatalf("expected DDL percentage when EventCount > 0\n%s", out)
	}
}

func TestRenderTextTopTablesDDLOnly(t *testing.T) {
	result := productTextFixture()
	result.Tables = []model.TableStats{
		{
			Schema: "shop", Table: "orders",
			TotalRows: 0, InsertRows: 0, UpdateRows: 0, DeleteRows: 0,
			TxnCount: 1, EventCount: 10, DDLCount: 10,
		},
	}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(out, "10 (100.0%)") {
		t.Fatalf("expected DDL 100%%\n%s", out)
	}
}

func TestRenderTextTopTablesFootnote(t *testing.T) {
	result := productTextFixture()
	result.Tables = []model.TableStats{
		{Schema: "shop", Table: "orders", TotalRows: 100, InsertRows: 100, TxnCount: 1, EventCount: 10},
	}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(out, "DML shares are of affected rows") {
		t.Fatalf("expected footnote about DML denominator\n%s", out)
	}
	if !strings.Contains(out, "DDL share is of binlog events") {
		t.Fatalf("expected footnote about DDL denominator\n%s", out)
	}
}

func TestRenderTextTopTablesReportsOmittedTables(t *testing.T) {
	result := productTextFixture()
	result.Summary.TotalRows = 6
	result.Tables = []model.TableStats{
		{Schema: "shop", Table: "orders", TotalRows: 4, InsertRows: 4, EventCount: 1},
		{Schema: "shop", Table: "payments", TotalRows: 2, InsertRows: 2, EventCount: 1},
	}

	out, err := Render(result, Options{TopN: 1}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "shop.orders") || strings.Contains(out, "shop.payments") {
		t.Fatalf("expected only the top table to be displayed\n%s", out)
	}
	if !strings.Contains(out, "66.7%") {
		t.Fatalf("expected row share to use all table rows as the denominator\n%s", out)
	}
	if !strings.Contains(out, "… and 1 more tables") {
		t.Fatalf("expected omitted-table count\n%s", out)
	}
}

func TestRenderTextTopTablesSupportsExplicitUnlimitedLimit(t *testing.T) {
	result := productTextFixture()
	result.Tables = []model.TableStats{
		{Schema: "shop", Table: "orders", TotalRows: 4},
		{Schema: "shop", Table: "payments", TotalRows: 2},
	}

	out, err := Render(result, Options{TopN: 1, TopTablesSet: true}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "shop.orders") || !strings.Contains(out, "shop.payments") {
		t.Fatalf("expected explicit unlimited table output\n%s", out)
	}
	if strings.Contains(out, "more tables") {
		t.Fatalf("did not expect omitted-table count for unlimited output\n%s", out)
	}
}

func TestRenderTextKeyTransactionsAreTheListedSet(t *testing.T) {
	result := productTextFixture()
	listed := []model.Transaction{
		{TxnKey: "txn-largest-a", TotalRows: 5000, Duration: 5 * time.Second, Tables: map[string]int{"shop.orders": 5000}},
		{TxnKey: "txn-long-a", TotalRows: 20, Duration: 45 * time.Second, Tables: map[string]int{"shop.accounts": 20}},
		{TxnKey: "txn-wide-a", TotalRows: 120, Duration: 8 * time.Second, Tables: map[string]int{"shop.orders": 1, "shop.users": 1, "shop.payments": 1, "shop.audit_logs": 1}},
		{TxnKey: "txn-listed", TotalRows: 10, Duration: 1 * time.Second, Tables: map[string]int{"shop.audit": 10}},
	}
	result.Transactions = listed
	result.Diagnostics.LargestTransactions = []model.Transaction{
		listed[0],
		{TxnKey: "txn-largest-b", TotalRows: 4000, Duration: 4 * time.Second, Tables: map[string]int{"shop.users": 4000}},
	}
	result.Diagnostics.LongestTransactions = []model.Transaction{
		listed[1],
		{TxnKey: "txn-long-b", TotalRows: 18, Duration: 30 * time.Second, Tables: map[string]int{"shop.settlements": 18}},
	}
	result.Diagnostics.WidestTransactions = []model.Transaction{
		listed[2],
		{TxnKey: "txn-wide-b", TotalRows: 100, Duration: 7 * time.Second, Tables: map[string]int{"shop.orders": 1, "shop.users": 1, "shop.shipments": 1}},
	}

	out, err := Render(result, Options{TopN: 1}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{"txn-largest-a", "txn-long-a", "txn-wide-a", "txn-listed", "Transaction: txn-listed"} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected key transaction token %q\n%s", token, out)
		}
	}
	for _, token := range []string{"txn-largest-b", "txn-long-b", "txn-wide-b"} {
		if strings.Contains(out, token) {
			t.Fatalf("diagnostic-only transaction %q is not a key transaction\n%s", token, out)
		}
	}
}

func TestRenderTextShowsListedTransactionsNotTheFourthChampion(t *testing.T) {
	result := productTextFixture()
	listed := []model.Transaction{
		{TxnKey: "txn-largest-a", TotalRows: 5000, BinlogBytes: 4096, Tables: map[string]int{"shop.orders": 5000}},
		{TxnKey: "txn-largest-b", TotalRows: 4000, Tables: map[string]int{"shop.users": 4000}},
		{TxnKey: "txn-largest-c", TotalRows: 3000, Tables: map[string]int{"shop.payments": 3000}},
	}
	result.Transactions = listed
	result.Diagnostics.LargestTransactions = append(append([]model.Transaction{}, listed...), model.Transaction{
		TxnKey: "txn-largest-d", TotalRows: 2000, Tables: map[string]int{"shop.audit": 2000},
	})

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, token := range []string{"txn-largest-a", "txn-largest-b", "txn-largest-c", "table=shop.orders", "Largest txn: 4.0KB"} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected token %q\n%s", token, out)
		}
	}
	if strings.Contains(out, "txn-largest-d") {
		t.Fatalf("expected a diagnostic-only transaction to stay out of the key section\n%s", out)
	}
}

func TestRenderTextActivitySectionIncludesMiniSeries(t *testing.T) {
	result := productTextFixture()

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{"TPS", "Rows/min", "▁"} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected activity token %q\n%s", token, out)
		}
	}
}

func TestRenderTextSubsecondTPSIsNAWhileRowsPerMinuteStayNumeric(t *testing.T) {
	start := time.Date(2026, 4, 17, 9, 0, 0, 0, time.UTC)
	result := productTextFixture()
	result.Summary.Duration = 0
	result.Summary.TotalTransactions = 4
	result.Timeseries.TPSSeries = []model.TimeseriesPoint{{Minute: start, Value: 4.0 / 60.0}}
	result.Timeseries.RowsSeries = []model.TimeseriesPoint{{Minute: start, Value: 4}}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	tpsLine := activityLineContaining(out, "TPS:")
	if !strings.Contains(tpsLine, "N/A (sub-second)") {
		t.Fatalf("sub-second span with transactions must print N/A TPS, got %q", tpsLine)
	}
	if strings.Contains(tpsLine, "0.0") || strings.Contains(tpsLine, "0.1") {
		t.Fatalf("sub-second TPS line still shows TxnCount/60 %q", tpsLine)
	}

	rowsLine := activityLineContaining(out, "Rows/min:")
	if !strings.Contains(rowsLine, "4.0 at") {
		t.Fatalf("Rows/min must still show the minute row count, got %q", rowsLine)
	}
	if strings.Contains(rowsLine, "N/A (sub-second)") {
		t.Fatalf("Rows/min must not inherit the TPS N/A label, got %q", rowsLine)
	}
}

func TestRenderTextDurationAtLeastOneSecondKeepsNumericTPSPeak(t *testing.T) {
	result := productTextFixture()

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	tpsLine := activityLineContaining(out, "TPS:")
	if strings.Contains(tpsLine, "N/A (sub-second)") {
		t.Fatalf("duration ≥ 1s must keep numeric TPS peak, got %q", tpsLine)
	}
	if !strings.Contains(tpsLine, "22.5 at") {
		t.Fatalf("expected fixture peak 22.5, got %q", tpsLine)
	}
}

func activityLineContaining(out, token string) string {
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, token) {
			return line
		}
	}
	return ""
}

func TestRenderTextDetailsCanShowMinuteAndPatternSections(t *testing.T) {
	result := productTextFixture()
	result.Patterns = []model.PatternStats{{
		PatternKey:    "shop.orders|UPDATE|medium",
		Label:         "shop.orders / UPDATE / medium batch",
		TotalRows:     9000,
		TxnCount:      100,
		AvgRowsPerTxn: 90,
	}}

	out, err := Render(result, Options{Details: true}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, token := range []string{"Minute Details", "Write Shape Patterns", "shop.orders / UPDATE / medium batch"} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected detail output to contain %q\n%s", token, out)
		}
	}
}

func TestRenderTextDefaultDoesNotRenderPatternDrilldowns(t *testing.T) {
	result := productTextFixture()
	result.Patterns = []model.PatternStats{{
		PatternKey:    "shop.orders|UPDATE|medium",
		Label:         "shop.orders / UPDATE / medium batch",
		TotalRows:     9000,
		TxnCount:      100,
		AvgRowsPerTxn: 90,
	}}
	result.PatternDrilldowns = []model.PatternDrilldown{{
		PatternKey:  "shop.orders|UPDATE|medium",
		Label:       "shop.orders / UPDATE / medium batch",
		WhySelected: "high row share",
	}}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Contains(out, "high row share") || strings.Contains(out, "drilldown:") {
		t.Fatalf("default text path rendered pattern drilldown\n%s", out)
	}
}

func TestRenderTextAndHTMLShareTopNDefault(t *testing.T) {
	if normalizeOptions(Options{}).TopN != DefaultTopN {
		t.Fatalf("default options top N drifted from product default")
	}
}

func productTextFixture() model.AnalysisResult {
	start := time.Date(2026, 4, 17, 9, 0, 0, 0, time.UTC)
	largest := model.Transaction{
		TxnKey:          "txn-largest",
		TotalRows:       5000,
		Duration:        6 * time.Second,
		BinlogPathStart: "mysql-bin.000044",
		PositionStart:   210,
		PositionEnd:     420,
		Tables:          map[string]int{"shop.orders": 5000},
	}
	longest := model.Transaction{
		TxnKey:          "txn-long",
		TotalRows:       500,
		Duration:        45 * time.Second,
		BinlogPathStart: "mysql-bin.000044",
		PositionStart:   100,
		PositionEnd:     200,
	}
	widest := model.Transaction{
		TxnKey:          "txn-wide",
		TotalRows:       600,
		Duration:        8 * time.Second,
		Tables:          map[string]int{"shop.orders": 200, "shop.users": 200, "shop.payments": 200},
		BinlogPathStart: "mysql-bin.000045",
		PositionStart:   500,
		PositionEnd:     700,
	}
	return model.AnalysisResult{
		Transactions: []model.Transaction{largest, longest, widest},
		Summary: model.WorkloadSummary{
			TotalTransactions: 120,
			TotalRows:         10000,
			TotalEvents:       500,
			StartTime:         start,
			EndTime:           start.Add(10 * time.Minute),
			Duration:          10 * time.Minute,
		},
		Timeseries: model.Timeseries{
			TPSSeries:  []model.TimeseriesPoint{{Minute: start.Add(time.Minute), Value: 22.5}},
			RowsSeries: []model.TimeseriesPoint{{Minute: start.Add(time.Minute), Value: 9000}},
		},
		Tables: []model.TableStats{
			{Schema: "shop", Table: "orders", TotalRows: 9000, TxnCount: 100, EventCount: 300},
			{Schema: "shop", Table: "users", TotalRows: 1000, TxnCount: 20, EventCount: 80},
		},
		Minutes: []model.MinuteBucket{
			{Minute: start, TotalRows: 1000, TxnCount: 10},
			{Minute: start.Add(time.Minute), TotalRows: 9000, TxnCount: 100},
		},
		Diagnostics: model.Diagnostics{
			HotIntervals: []model.MinuteBucket{{Minute: start.Add(time.Minute), TotalRows: 9000, TxnCount: 100}},
			DDLEvents: []model.DDLEvent{{
				Timestamp: start.Add(2 * time.Minute),
				Operation: "ALTER",
				Schema:    "shop",
				Table:     "orders",
				Statement: "ALTER TABLE shop.orders ADD COLUMN marker INT",
			}},
			LongestTransactions: []model.Transaction{longest},
			LargestTransactions: []model.Transaction{largest},
			WidestTransactions:  []model.Transaction{widest},
		},
	}
}

func TestDownsampleSeriesReturnsOriginalWhenUnderMax(t *testing.T) {
	points := []model.TimeseriesPoint{
		{Minute: time.Now(), Value: 1},
		{Minute: time.Now().Add(time.Minute), Value: 2},
		{Minute: time.Now().Add(2 * time.Minute), Value: 3},
	}
	result := downsampleSeries(points, 10)
	if len(result) != 3 {
		t.Fatalf("expected 3 points, got %d", len(result))
	}
}

func TestDownsampleSeriesAveragesBuckets(t *testing.T) {
	points := make([]model.TimeseriesPoint, 100)
	base := time.Date(2026, 4, 20, 0, 0, 0, 0, time.UTC)
	for i := range points {
		points[i] = model.TimeseriesPoint{
			Minute: base.Add(time.Duration(i) * time.Minute),
			Value:  float64(i),
		}
	}
	result := downsampleSeries(points, 5)
	if len(result) != 5 {
		t.Fatalf("expected 5 points, got %d", len(result))
	}
	// First bucket averages indices 0-19: avg = 9.5
	if result[0].Value < 9.0 || result[0].Value > 10.0 {
		t.Fatalf("expected first bucket avg ~9.5, got %.1f", result[0].Value)
	}
}

func TestDownsampleSeriesPreservesFirstBucketMinute(t *testing.T) {
	points := make([]model.TimeseriesPoint, 100)
	base := time.Date(2026, 4, 20, 0, 0, 0, 0, time.UTC)
	for i := range points {
		points[i] = model.TimeseriesPoint{
			Minute: base.Add(time.Duration(i) * time.Minute),
			Value:  float64(i),
		}
	}
	result := downsampleSeries(points, 5)
	if !result[0].Minute.Equal(base) {
		t.Fatalf("expected first bucket minute %s, got %s", base, result[0].Minute)
	}
}

func TestRenderTextAndHTMLShowIncompleteTransactionSummary(t *testing.T) {
	forceEnglishReportLocale(t)
	result := model.AnalysisResult{
		Summary: model.WorkloadSummary{
			TotalTransactions:   3,
			PartialTransactions: 2,
			UnknownTransactions: 1,
		},
		Alerts: []model.Alert{{
			Type: "partial_transaction", Severity: "warning", Message: "Transaction txn-5 has partial_end evidence",
		}},
	}

	textOut, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("RenderText returned error: %v", err)
	}
	htmlOut, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatalf("RenderHTML returned error: %v", err)
	}
	for name, out := range map[string]string{"text": textOut, "html": htmlOut} {
		if !strings.Contains(out, "Partial Transactions") || !strings.Contains(out, "Unknown Transactions") {
			t.Fatalf("%s output dropped completeness summary:\n%s", name, out)
		}
		if !strings.Contains(out, "partial_end") {
			t.Fatalf("%s output dropped partial evidence:\n%s", name, out)
		}
	}
}

func TestRenderTextShowsDDLTimelineAndOpenDML(t *testing.T) {
	forceEnglishReportLocale(t)
	start := time.Date(2026, 10, 2, 1, 2, 3, 0, time.UTC)
	result := productTextFixture()
	result.Diagnostics.DDLEvents = []model.DDLEvent{{
		Timestamp:     start,
		Operation:     "ALTER TABLE",
		Schema:        "shop",
		Table:         "orders",
		Statement:     "ALTER TABLE shop.orders ADD COLUMN marker INT",
		BinlogPath:    "mysql-bin.000044",
		PositionStart: 100,
		PositionEnd:   180,
	}}
	result.Diagnostics.OpenDMLGroups = []model.OpenDMLGroup{{
		TxnKey:          "txn-open",
		Duration:        45 * time.Second,
		TotalRows:       4,
		Tables:          map[string]int{"shop.orders": 4},
		BinlogPathStart: "mysql-bin.000044",
		BinlogPathEnd:   "mysql-bin.000044",
		PositionStart:   200,
		PositionEnd:     420,
	}}
	result.Diagnostics.DurationBuckets = []model.DurationBucket{
		{Label: "1s-10s", TxnCount: 2},
		{Label: ">=30s", TxnCount: 1},
	}
	longest := []model.Transaction{
		{TxnKey: "txn-long-a", Duration: 45 * time.Second, TotalRows: 1, BinlogPathStart: "mysql-bin.000044", PositionStart: 10, PositionEnd: 20},
		{TxnKey: "txn-long-b", Duration: 31 * time.Second, TotalRows: 2, BinlogPathStart: "mysql-bin.000044", PositionStart: 20, PositionEnd: 30},
		{TxnKey: "txn-long-c", Duration: 12 * time.Second, TotalRows: 3, BinlogPathStart: "mysql-bin.000044", PositionStart: 30, PositionEnd: 40},
		{TxnKey: "txn-long-d", Duration: time.Second, TotalRows: 4, BinlogPathStart: "mysql-bin.000044", PositionStart: 40, PositionEnd: 50},
	}
	result.Transactions = longest[:3]
	result.Diagnostics.LongestTransactions = longest
	result.Diagnostics.LargestByteTransactions = []model.Transaction{
		{TxnKey: "txn-bytes", BinlogBytes: 8192, TotalRows: 1},
	}
	result.Tables[0].BinlogBytes = 4096
	result.Diagnostics.FileCoverage.Selected = []model.FileCoverageItem{
		{BinlogPath: "mysql-bin.000001", Size: 1000, FirstEventAt: start, LastEventAt: start.Add(10 * time.Minute)},
		{BinlogPath: "mysql-bin.000002", Size: 2000, FirstEventAt: start.Add(10 * time.Minute), LastEventAt: start.Add(20 * time.Minute)},
	}

	out, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatalf("RenderText: %v", err)
	}
	for _, want := range []string{
		"DDL occurrence timeline (not MDL or lock-wait duration)",
		"ALTER TABLE",
		"shop.orders",
		"mysql-bin.000044:100-180",
		"ALTER TABLE shop.orders ADD COLUMN marker INT",
		"Open Uncommitted DML",
		"not lock-contention proof",
		"txn-open dur=45.0s rows=4 tables=shop.orders file=mysql-bin.000044:200-420",
		"Committed duration: 1s-10s=2 >=30s=1",
		"txn-long-a",
		"txn-long-c",
		"Top txn bytes: txn-bytes 8.0KB",
		"Top table bytes: shop.orders 4.0KB",
		"Selected files:",
		"mysql-bin.000001",
		"2 files, 2.9KB over 20m0s",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q\n%s", want, out)
		}
	}
	if strings.Contains(out, "txn-long-d") {
		t.Fatalf("fourth longest transaction should stay off the default text\n%s", out)
	}
}

func TestHumanReportsPrintPresentIdentityOnly(t *testing.T) {
	present := model.Transaction{
		TxnKey:       "txn-1",
		ServerID:     7,
		ThreadID:     1875,
		GTID:         "0-7-1848",
		XID:          "3928",
		XAXID:        "batch-57",
		ActorUser:    "alice",
		ActorHost:    "db.local",
		TotalRows:    2,
		Completeness: model.TransactionComplete,
		Tables:       map[string]int{"shop.orders": 2},
	}
	result := model.AnalysisResult{
		Transactions: []model.Transaction{present},
		Diagnostics: model.Diagnostics{
			LargestTransactions: []model.Transaction{present},
			LongestTransactions: []model.Transaction{present},
			WidestTransactions:  []model.Transaction{present},
		},
	}
	want := "server_id=7 thread_id=1875 gtid=0-7-1848 xid=3928 xa_xid=batch-57 user@host=alice@db.local"
	for _, render := range []struct {
		name string
		fn   func(model.AnalysisResult) (string, error)
	}{
		{name: "text", fn: func(result model.AnalysisResult) (string, error) { return Render(result, Options{}, "text") }},
		{name: "markdown", fn: func(result model.AnalysisResult) (string, error) { return Render(result, Options{}, "markdown") }},
		{name: "html", fn: func(result model.AnalysisResult) (string, error) { return Render(result, Options{}, "html") }},
	} {
		out, err := render.fn(result)
		if err != nil {
			t.Fatalf("%s: %v", render.name, err)
		}
		if !strings.Contains(out, want) {
			t.Fatalf("%s missing identity %q", render.name, want)
		}
	}

	absent := model.Transaction{TxnKey: "txn-empty", TotalRows: 1, Completeness: model.TransactionComplete}
	empty := model.AnalysisResult{
		Transactions: []model.Transaction{absent},
		Diagnostics: model.Diagnostics{
			LargestTransactions: []model.Transaction{absent},
			LongestTransactions: []model.Transaction{absent},
			WidestTransactions:  []model.Transaction{absent},
		},
	}
	for _, render := range []struct {
		name string
		fn   func(model.AnalysisResult) (string, error)
	}{
		{name: "text", fn: func(result model.AnalysisResult) (string, error) { return Render(result, Options{}, "text") }},
		{name: "markdown", fn: func(result model.AnalysisResult) (string, error) { return Render(result, Options{}, "markdown") }},
		{name: "html", fn: func(result model.AnalysisResult) (string, error) { return Render(result, Options{}, "html") }},
	} {
		out, err := render.fn(empty)
		if err != nil {
			t.Fatalf("%s empty: %v", render.name, err)
		}
		if !strings.Contains(out, "txn-empty") {
			t.Fatalf("%s did not render the empty-identity transaction", render.name)
		}
		for _, token := range []string{"server_id=", "thread_id=", "gtid=", "xid=", "user@host"} {
			if strings.Contains(out, token) {
				t.Fatalf("%s invented %q", render.name, token)
			}
		}
	}
}
