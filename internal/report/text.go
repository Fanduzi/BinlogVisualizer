// Package report renders human-readable text reports from complete analysis results.
package report

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"binlogviz/internal/displaytz"
	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
	"binlogviz/internal/report/view"
)

func renderText(result model.AnalysisResult, opts Options, built view.View) (string, error) {
	var buf strings.Builder

	renderDiagnosticSummary(&buf, result, opts, built.Text.ByteLeaders)
	renderDDLTimeline(&buf, result.Diagnostics.DDLEvents, opts.TopN, opts.SQLContextMode, result.Diagnostics.ServerVersion, opts)
	renderOpenDML(&buf, result.Diagnostics.OpenDMLGroups)
	renderTopTablesTable(&buf, result.Tables, opts.TopTables)
	renderNoPrimaryKey(&buf, result.Tables, opts.DefinitionKeys)
	renderTopThreads(&buf, result.Threads, result.ThreadsRankedBy, opts.TopThreads)
	renderTopTransactions(&buf, result, opts, built)
	renderHotRows(&buf, result.HotRows, opts)
	renderTopFindings(&buf, result, opts)
	renderActivitySection(&buf, result, opts)
	renderBusiestMinutes(&buf, result.Diagnostics.HotIntervals, opts.TopN, opts)
	renderApplyDelay(&buf, result.Diagnostics.ApplyDelay, opts.TopN, opts)
	renderNextActions(&buf, result)

	if opts.ShowMinutes {
		renderMinuteDetails(&buf, result.Minutes, result.MinuteTables, opts.TopN, opts)
	}
	if opts.ShowPatterns {
		renderWriteShapePatterns(&buf, result.Patterns, result.PatternDrilldowns, opts.TopN, opts.SQLContextMode, opts)
	}
	if opts.ShowFingerprints {
		renderStatementFingerprints(&buf, result, opts)
	}

	return buf.String(), nil
}

func renderTopTransactions(buf *strings.Builder, result model.AnalysisResult, opts Options, built view.View) {
	buf.WriteString("=== " + i18n.T("report.text.topTransactions") + " ===\n")
	mode := opts.SQLContextMode
	lines := make([]string, 0, len(built.Key)*3+2)
	largest := indexTxnKeys(built.Text.Largest)
	longest := indexTxnKeys(built.Text.Longest)
	widest := indexTxnKeys(built.Text.Widest)
	serverVersion := result.Diagnostics.ServerVersion
	for _, txn := range built.Key {
		// One block per transaction, even when it wins several rankings: the
		// replay command and the row images belong to the transaction, not to
		// the ranking that surfaced it.
		ranks := make([]string, 0, 3)
		if txn.TxnKey != "" && largest[txn.TxnKey] {
			ranks = append(ranks, i18n.T("report.text.rankLargest"))
		}
		if txn.TxnKey != "" && longest[txn.TxnKey] {
			ranks = append(ranks, i18n.T("report.text.rankLongest"))
		}
		if txn.TxnKey != "" && widest[txn.TxnKey] {
			ranks = append(ranks, i18n.T("report.text.rankWidest"))
		}
		label := i18n.T("report.text.listedTransaction")
		if len(ranks) > 0 {
			label = i18n.Tf("report.text.rankedTransaction", map[string]any{"Ranks": strings.Join(ranks, "/")})
		}
		line := fmt.Sprintf("  %s: %s rows=%d tables=%d", label, txn.TxnKey, txn.TotalRows, len(txn.Tables))
		if isLongest := txn.TxnKey != "" && longest[txn.TxnKey]; isLongest || txn.Duration > 0 {
			line += " dur=" + formatDuration(txn.Duration)
		}
		line += " file=" + formatTxnEvidenceLocation(txn)
		if table := dominantTableName(txn.Tables); table != "" {
			line += " table=" + table
		}
		if txn.BinlogBytes > 0 {
			line += " bytes=" + formatByteSize(txn.BinlogBytes)
		}
		appendTxnBlock(&lines, appendTxnIdentity(line, txn), txn, mode, serverVersion, opts)
	}
	if line := formatCommittedDurationLine(result.Diagnostics.DurationBuckets); line != "" {
		lines = append(lines, "  "+line)
	}
	if len(lines) == 0 {
		buf.WriteString("  " + i18n.T("report.placeholder.noTransactions") + "\n\n")
		return
	}
	for _, line := range lines {
		buf.WriteString(line + "\n")
	}
	buf.WriteString("\n")
}

func indexTxnKeys(txns []model.Transaction) map[string]bool {
	out := make(map[string]bool, len(txns))
	for _, txn := range txns {
		if txn.TxnKey != "" {
			out[txn.TxnKey] = true
		}
	}
	return out
}

func appendTxnBlock(lines *[]string, line string, txn model.Transaction, mode SQLContextMode, serverVersion string, opts Options) {
	*lines = append(*lines, line)
	appendTextQueryLine(lines, txn, mode)
	appendReplayLine(lines, txn, serverVersion)
	appendRowImageLines(lines, txn, opts)
}

func transactionTextQuery(txn model.Transaction, mode SQLContextMode) string {
	switch mode {
	case SQLContextOff:
		return ""
	case SQLContextFull:
		if txn.QueryContext != nil && strings.TrimSpace(txn.QueryContext.SQL) != "" {
			sql := model.DisplayStoredSQL(txn.QueryContext.SQL, txn.QueryContext.Truncated, txn.QueryContext.OriginalBytes)
			return strings.Join(strings.Fields(sql), " ")
		}
		return strings.Join(strings.Fields(txn.QuerySummary), " ")
	case SQLContextSummary:
		fallthrough
	default:
		return strings.Join(strings.Fields(txn.QuerySummary), " ")
	}
}

func appendReplayLine(lines *[]string, txn model.Transaction, serverVersion string) {
	if cmd := mysqlbinlogCmd(txn, serverVersion); cmd != "" {
		*lines = append(*lines, "    "+i18n.T("report.label.fullTransactionReplay")+": "+cmd)
		return
	}
	if note := stdinReplayNote(txn); note != "" {
		*lines = append(*lines, "    "+note)
	}
}

func appendTextQueryLine(lines *[]string, txn model.Transaction, mode SQLContextMode) bool {
	query := transactionTextQuery(txn, mode)
	if query == "" {
		return false
	}
	*lines = append(*lines, "    "+i18n.T("report.label.query")+": "+query)
	return true
}

func renderOpenDML(buf *strings.Builder, groups []model.OpenDMLGroup) {
	if len(groups) == 0 {
		return
	}
	buf.WriteString("=== " + i18n.T("report.text.openUncommittedDML") + " ===\n")
	buf.WriteString("  " + i18n.T("report.text.openDMLNote") + "\n")
	for _, group := range groups {
		tables := joinedSortedTables(group.Tables)
		if tables == "" {
			tables = "-"
		}
		location := formatBinlogLocationWithEnd(group.BinlogPathStart, group.PositionStart, group.BinlogPathEnd, group.PositionEnd)
		if location == "" {
			location = i18n.T("time.notAvailable")
		}
		fmt.Fprintf(buf, "  %s dur=%s rows=%d tables=%s file=%s\n",
			group.TxnKey, formatDuration(group.Duration), group.TotalRows, tables, location)
	}
	buf.WriteString("\n")
}

func formatCommittedDurationLine(buckets []model.DurationBucket) string {
	if len(buckets) == 0 {
		return ""
	}
	parts := make([]string, len(buckets))
	for i, bucket := range buckets {
		parts[i] = fmt.Sprintf("%s=%d", bucket.Label, bucket.TxnCount)
	}
	return i18n.T("report.text.committedDuration") + ": " + strings.Join(parts, " ")
}

func joinedSortedTables(tables map[string]int) string {
	if len(tables) == 0 {
		return ""
	}
	names := make([]string, 0, len(tables))
	for name := range tables {
		names = append(names, name)
	}
	sort.Strings(names)
	return strings.Join(names, ",")
}

// ddlStmtKey is one statement. A multi-table DROP is several timeline rows

func dominantTableName(tables map[string]int) string {
	best := ""
	bestRows := -1
	for name, rows := range tables {
		if rows > bestRows || (rows == bestRows && (best == "" || name < best)) {
			best = name
			bestRows = rows
		}
	}
	return best
}

func appendTxnIdentity(line string, txn model.Transaction) string {
	id := formatTxnIdentity(txn)
	if id == "" {
		return line
	}
	return line + " " + id
}

// formatTxnIdentity lists producer and session fields the transaction actually carries.
// Zero and empty values stay omitted so a missing binlog field is not printed as data.
func formatTxnIdentity(txn model.Transaction) string {
	parts := make([]string, 0, 6)
	if txn.ServerID != 0 {
		parts = append(parts, fmt.Sprintf("server_id=%d", txn.ServerID))
	}
	if txn.ThreadID != 0 {
		parts = append(parts, fmt.Sprintf("thread_id=%d", txn.ThreadID))
	}
	if txn.GTID != "" {
		parts = append(parts, "gtid="+txn.GTID)
	}
	if txn.XID != "" {
		parts = append(parts, "xid="+txn.XID)
	}
	if txn.XAXID != "" {
		parts = append(parts, "xa_xid="+txn.XAXID)
	}
	if userHost := formatUserHost(txn.ActorUser, txn.ActorHost); userHost != "" {
		parts = append(parts, "user@host="+userHost)
	}
	return strings.Join(parts, " ")
}

func formatUserHost(user, host string) string {
	switch {
	case user != "" && host != "":
		return user + "@" + host
	case user != "":
		return user
	default:
		return host
	}
}

func formatByteSize(n int64) string {
	const kb = 1024
	switch {
	case n < kb:
		return fmt.Sprintf("%dB", n)
	case n < kb*kb:
		return fmt.Sprintf("%.1fKB", float64(n)/float64(kb))
	default:
		return fmt.Sprintf("%.1fMB", float64(n)/float64(kb*kb))
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (o Options) formatTime(t time.Time) string {
	return o.formatTimeWithLayout(t, "2006-01-02 15:04:05")
}

func (o Options) formatTimeWithLayout(t time.Time, layout string) string {
	if t.IsZero() {
		return i18n.T("time.notAvailable")
	}
	return displaytz.Wall(t, layout, o.Display)
}

// timestampBasis is the Timestamps line. Nil and UTC keep the localized
// "UTC (binlog)" text. Any other zone prints the IANA name; each timestamp
// carries that instant's numeric offset.
func (o Options) timestampBasis() string {
	if o.Display == nil || o.Display == time.UTC {
		return i18n.T("report.value.binlogUTC")
	}
	return o.Display.String()
}

func formatDuration(d time.Duration) string {
	if d == 0 {
		return "0s"
	}
	if d < time.Second {
		return fmt.Sprintf("%dms", d.Milliseconds())
	}
	if d < time.Minute {
		return fmt.Sprintf("%.1fs", d.Seconds())
	}
	return d.String()
}

// fmtOpCellText formats an operation count with inline percentage for text reports.
