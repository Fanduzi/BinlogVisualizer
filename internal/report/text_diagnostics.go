package report

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
)

func renderDiagnosticSummary(buf *strings.Builder, result model.AnalysisResult, opts Options, byteLeaders []model.Transaction) {
	topN := opts.TopN
	summary := result.Summary
	buf.WriteString("=== " + i18n.T("report.text.summary") + " ===\n")
	fmt.Fprintf(buf, "  %s: %s - %s\n", i18n.T("report.label.timeRange"), opts.formatTime(summary.StartTime), opts.formatTime(summary.EndTime))
	fmt.Fprintf(buf, "  %s: %s\n", i18n.T("report.label.timestamps"), opts.timestampBasis())
	fmt.Fprintf(buf, "  %s: %s\n", i18n.T("report.label.format"), i18n.T("report.text.rowImageSummary"))
	if label := dmlFilterLabel(result.Scope); label != "" {
		fmt.Fprintf(buf, "  %s: %s\n", i18n.T("report.label.dmlFilter"), label)
	}
	if line := primaryKeyView(result.Tables, opts.DefinitionKeys).summaryLine; line != "" {
		buf.WriteString("  " + line + "\n")
	}
	if rowValuesSuppressed(opts) {
		buf.WriteString("  " + i18n.T("report.text.rowValuesSuppressed") + "\n")
	} else if showRowValues(opts) {
		if note := columnNamesNote(result); note != "" {
			buf.WriteString("  " + note + "\n")
		}
	}
	fmt.Fprintf(buf, "  %s: %d\n", i18n.T("report.label.totalTransactions"), summary.TotalTransactions)
	fmt.Fprintf(buf, "  %s: %d\n", i18n.T("report.label.partialTransactions"), summary.PartialTransactions)
	fmt.Fprintf(buf, "  %s: %d\n", i18n.T("report.label.unknownTransactions"), summary.UnknownTransactions)
	fmt.Fprintf(buf, "  %s: %d\n", i18n.T("report.label.totalRows"), summary.TotalRows)
	fmt.Fprintf(buf, "  %s: %d\n", i18n.T("report.label.totalEvents"), summary.TotalEvents)
	fmt.Fprintf(buf, "  %s: %s\n", i18n.T("report.html.analyze.ddlTimeline"), formatDDLTimelineSummary(result.Diagnostics.DDLEvents))
	inputFileSize := i18n.T("time.notAvailable")
	if bytes, ok := selectedInputFileBytes(result.Diagnostics.FileCoverage); ok {
		inputFileSize = formatByteSize(bytes)
	}
	fmt.Fprintf(buf, "  %s: %s\n", i18n.T("report.label.inputFileSize"), inputFileSize)
	fmt.Fprintf(buf, "  %s: %s\n", i18n.T("report.label.countedEventBytes"), formatByteSize(countedEventBytes(result)))
	if bytes := largestTxnBytes(result); bytes > 0 {
		fmt.Fprintf(buf, "  %s: %s\n", i18n.T("report.label.largestTxnBytes"), formatByteSize(bytes))
	}
	renderByteContributors(buf, result, byteLeaders, topN)
	renderSelectedFileLines(buf, result.Diagnostics.FileCoverage, opts)
	buf.WriteString("\n")
}

func largestTxnBytes(result model.AnalysisResult) int64 {
	for _, txn := range result.Diagnostics.LargestByteTransactions {
		if txn.BinlogBytes > 0 {
			return txn.BinlogBytes
		}
	}
	var maxBytes int64
	for _, txn := range result.Diagnostics.LargestTransactions {
		if txn.BinlogBytes > maxBytes {
			maxBytes = txn.BinlogBytes
		}
	}
	return maxBytes
}

func renderByteContributors(buf *strings.Builder, result model.AnalysisResult, leaders []model.Transaction, topN int) {
	limit := minInt(3, topN)
	var txnParts []string
	for _, txn := range leaders {
		txnParts = append(txnParts, txn.TxnKey+" "+formatByteSize(txn.BinlogBytes))
	}
	if len(txnParts) > 0 {
		fmt.Fprintf(buf, "  %s: %s\n", i18n.T("report.text.topTxnBytes"), strings.Join(txnParts, ", "))
	}
	var tableParts []string
	for _, table := range topTablesByBytes(result.Tables, limit) {
		if table.BinlogBytes <= 0 {
			break
		}
		tableParts = append(tableParts, fmt.Sprintf("%s.%s %s", table.Schema, table.Table, formatByteSize(table.BinlogBytes)))
	}
	if len(tableParts) > 0 {
		fmt.Fprintf(buf, "  %s: %s\n", i18n.T("report.text.topTableBytes"), strings.Join(tableParts, ", "))
	}
}

func topTablesByBytes(tables []model.TableStats, limit int) []model.TableStats {
	ranked := make([]model.TableStats, 0, len(tables))
	for _, table := range tables {
		if table.BinlogBytes > 0 {
			ranked = append(ranked, table)
		}
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].BinlogBytes != ranked[j].BinlogBytes {
			return ranked[i].BinlogBytes > ranked[j].BinlogBytes
		}
		left := ranked[i].Schema + "." + ranked[i].Table
		right := ranked[j].Schema + "." + ranked[j].Table
		return left < right
	})
	if limit > 0 && len(ranked) > limit {
		ranked = ranked[:limit]
	}
	return ranked
}

func renderSelectedFileLines(buf *strings.Builder, coverage model.FileCoverage, opts Options) {
	if len(coverage.Selected) < 2 {
		return
	}
	buf.WriteString("  " + i18n.T("report.text.selectedFiles") + ":\n")
	var earliest, latest time.Time
	var total int64
	timed := 0
	for _, item := range coverage.Selected {
		size := i18n.T("time.notAvailable")
		if item.Size > 0 {
			size = formatByteSize(item.Size)
			total += item.Size
		}
		name := item.BinlogPath
		if name == "" {
			name = i18n.T("time.notAvailable")
		}
		fmt.Fprintf(buf, "    %s  %s  %s\n", name, size, formatFileSpan(item, opts))
		if !item.FirstEventAt.IsZero() && !item.LastEventAt.IsZero() {
			timed++
			if earliest.IsZero() || item.FirstEventAt.Before(earliest) {
				earliest = item.FirstEventAt
			}
			if item.LastEventAt.After(latest) {
				latest = item.LastEventAt
			}
		}
	}
	if timed == len(coverage.Selected) && total > 0 && !latest.Before(earliest) {
		buf.WriteString("  " + i18n.Tf("report.text.fileGrowthHint", map[string]any{
			"Files":    len(coverage.Selected),
			"Bytes":    formatByteSize(total),
			"Duration": formatDuration(latest.Sub(earliest)),
		}) + "\n")
	}
}

func formatFileSpan(item model.FileCoverageItem, opts Options) string {
	if item.FirstEventAt.IsZero() && item.LastEventAt.IsZero() {
		return i18n.T("time.notAvailable")
	}
	return opts.formatTime(item.FirstEventAt) + " - " + opts.formatTime(item.LastEventAt)
}

func renderTopFindings(buf *strings.Builder, result model.AnalysisResult, opts Options) {
	buf.WriteString("=== " + i18n.T("report.text.topFindings") + " ===\n")

	lines := collectTopFindingLines(result, opts.TopN)
	if len(lines) == 0 {
		buf.WriteString("  " + i18n.T("report.text.noFindings") + "\n\n")
		return
	}
	for _, line := range lines {
		buf.WriteString(line + "\n")
	}
	buf.WriteString("\n")
}

// collectTopFindingLines uses the same alerts/findings contract as JSON.
// Hot intervals, longest transactions, and DDL timelines are evidence, not extra findings.
func collectTopFindingLines(result model.AnalysisResult, topN int) []string {
	if topN <= 0 {
		return nil
	}
	lines := make([]string, 0, topN)
	for _, finding := range result.Diagnostics.Findings {
		lines = append(lines, fmt.Sprintf("  [%s] %s", finding.Severity, finding.Message))
		if len(lines) >= topN {
			return lines
		}
	}
	if len(lines) > 0 {
		return lines
	}
	for _, alert := range result.Alerts {
		lines = append(lines, fmt.Sprintf("  [%s] %s", alert.Severity, alert.Message))
		if len(lines) >= topN {
			break
		}
	}
	return lines
}

func renderNextActions(buf *strings.Builder, result model.AnalysisResult) {
	buf.WriteString("=== " + i18n.T("report.text.nextActions") + " ===\n")
	if shouldSuggestOpenHTML(result) {
		buf.WriteString("  " + i18n.T("report.text.openHTML") + "\n")
	}
	if location := firstSuspiciousLocation(result); location != "" {
		fmt.Fprintf(buf, "  %s: %s\n", i18n.T("report.text.firstSuspiciousPosition"), location)
	}
	buf.WriteString("\n")
}

func shouldSuggestOpenHTML(result model.AnalysisResult) bool {
	// Zero row images with ignored Query-DML is not a successful ROW analysis.
	if result.Diagnostics.IgnoredQueryDMLEvents > 0 && result.Summary.TotalRows == 0 {
		return false
	}
	return true
}

func firstSuspiciousLocation(result model.AnalysisResult) string {
	for _, finding := range result.Diagnostics.Findings {
		if location := suspiciousTransactionLocation(result, finding.TxnKey); location != "" {
			return location
		}
	}
	for _, alert := range result.Alerts {
		if location := suspiciousTransactionLocation(result, alert.TxnKey); location != "" {
			return location
		}
	}
	return ""
}

func suspiciousTransactionLocation(result model.AnalysisResult, txnKey string) string {
	if txnKey == "" {
		return ""
	}
	for _, txns := range [][]model.Transaction{
		result.Transactions,
		result.Diagnostics.LargestTransactions,
		result.Diagnostics.LongestTransactions,
		result.Diagnostics.WidestTransactions,
	} {
		for _, txn := range txns {
			if txn.TxnKey == txnKey {
				return formatSuspiciousLocation(txn)
			}
		}
	}
	return ""
}

func formatSuspiciousLocation(txn model.Transaction) string {
	if txn.BinlogPathStart == "" && txn.PositionStart == 0 && txn.PositionEnd == 0 {
		return i18n.T("time.notAvailable")
	}
	return formatBinlogLocationWithEnd(txn.BinlogPathStart, txn.PositionStart, txn.BinlogPathEnd, txn.PositionEnd)
}

func renderDDLTimeline(buf *strings.Builder, events []model.DDLEvent, limit int, mode SQLContextMode, serverVersion string, opts Options) {
	if len(events) == 0 {
		return
	}
	buf.WriteString("=== " + i18n.T("report.html.analyze.ddlTimeline") + " ===\n")
	buf.WriteString("  " + i18n.T("report.text.ddlOccurrenceNote") + "\n")
	shown := events
	extra := 0
	if limit > 0 && len(events) > limit {
		shown = events[:limit]
		extra = len(events) - limit
	}
	for _, event := range shown {
		location := formatBinlogLocation(event.BinlogPath, event.PositionStart, event.PositionEnd)
		if location == "" {
			location = i18n.T("time.notAvailable")
		}
		fmt.Fprintf(buf, "  %s  %s  %s  %s\n",
			opts.formatTime(event.Timestamp), event.Operation, ddlObjectName(event), location)
		writeDDLStopLines(buf, event, serverVersion, "    ")
		if stmt := ddlStatementForMode(event, mode); stmt != "" {
			buf.WriteString("    " + stmt + "\n")
		}
	}
	if extra > 0 {
		buf.WriteString("  " + i18n.Tf("report.text.omittedDDL", map[string]any{"Count": extra}) + "\n")
	}
	buf.WriteString("\n")
}

func writeDDLStopLines(buf *strings.Builder, event model.DDLEvent, serverVersion, indent string) {
	view := ddlTimelineViewFor(event, serverVersion)
	if view.Identity != "" {
		buf.WriteString(indent + view.Identity + "\n")
	}
	if view.TxnStart != "" {
		buf.WriteString(indent + i18n.T("report.text.ddlTxnStart") + " " + view.TxnStart + "\n")
	}
	if view.Explain != "" {
		buf.WriteString(indent + view.Explain + "\n")
	}
	if view.Mysqlbinlog != "" {
		buf.WriteString(indent + view.Mysqlbinlog + "\n")
	}
	if view.StopGTID != "" {
		buf.WriteString(indent + "BinlogServer stop_gtid=" + view.StopGTID + "\n")
	}
}

func ddlObjectName(event model.DDLEvent) string {
	object := strings.Trim(strings.TrimSpace(event.Schema+"."+event.Table), ".")
	if object == "" {
		object = strings.TrimSpace(event.Object)
	}
	if object == "" {
		return i18n.T("time.notAvailable")
	}
	return object
}

func ddlStatementForMode(event model.DDLEvent, mode SQLContextMode) string {
	statement := strings.TrimSpace(event.Statement)
	switch mode {
	case SQLContextOff:
		return ""
	case SQLContextFull:
		return model.DisplayStoredSQL(statement, event.StatementTruncated, event.StatementOriginalBytes)
	default:
		original := event.StatementOriginalBytes
		if original <= 0 {
			original = len(statement)
		}
		return model.FormatQuerySummary(statement, original)
	}
}

// with the same file span, timestamp, and statement text.
type ddlStmtKey struct {
	path       string
	start, end int64
	ts         int64
	stmt       string
}

func ddlStatementCount(events []model.DDLEvent) int {
	if len(events) == 0 {
		return 0
	}
	// An empty statement cannot be tied to its neighbors. Hand-built rows
	// and older reports then stay one count per row.
	seen := make(map[ddlStmtKey]struct{}, len(events))
	n := 0
	for _, ev := range events {
		if ev.Statement == "" {
			n++
			continue
		}
		key := ddlStmtKey{
			path:  ev.BinlogPath,
			start: ev.PositionStart,
			end:   ev.PositionEnd,
			ts:    ev.Timestamp.UTC().UnixNano(),
			stmt:  ev.Statement,
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		n++
	}
	return n
}

// ddlTargetPhrase is empty when each statement names one object. Otherwise
// it is "4 targets in 2 statements", in the report language.
func ddlTargetPhrase(events []model.DDLEvent) string {
	targets := len(events)
	statements := ddlStatementCount(events)
	if targets == 0 || targets == statements {
		return ""
	}
	targetWord := "report.word.target.other"
	statementWord := "report.word.statement.other"
	if targets == 1 {
		targetWord = "report.word.target.one"
	}
	if statements == 1 {
		statementWord = "report.word.statement.one"
	}
	return i18n.Tf("report.text.ddlTargetsInStatements", map[string]any{
		"Targets":       targets,
		"Statements":    statements,
		"TargetWord":    i18n.T(targetWord),
		"StatementWord": i18n.T(statementWord),
	})
}

func formatDDLTimelineSummary(events []model.DDLEvent) string {
	if len(events) == 0 {
		return "0"
	}
	seen := make(map[string]struct{}, len(events))
	ops := make([]string, 0, len(events))
	for _, event := range events {
		op := strings.TrimSpace(event.Operation)
		if op == "" {
			continue
		}
		if _, ok := seen[op]; ok {
			continue
		}
		seen[op] = struct{}{}
		ops = append(ops, op)
	}
	phrase := ddlTargetPhrase(events)
	if phrase != "" {
		if len(ops) == 0 {
			return phrase
		}
		return phrase + " (" + strings.Join(ops, ", ") + ")"
	}
	if len(ops) == 0 {
		return fmt.Sprintf("%d", len(events))
	}
	return fmt.Sprintf("%d (%s)", len(events), strings.Join(ops, ", "))
}
