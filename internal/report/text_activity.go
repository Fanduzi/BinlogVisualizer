package report

import (
	"fmt"
	"strings"
	"time"

	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
)

func renderActivitySection(buf *strings.Builder, result model.AnalysisResult, opts Options) {
	buf.WriteString("=== " + i18n.T("report.text.activity") + " ===\n")
	tpsSpark := formatSparkline(result.Timeseries.TPSSeries)
	rowsSpark := formatSparkline(result.Timeseries.RowsSeries)
	resolution := formatSparklineResolution(len(result.Timeseries.TPSSeries))
	fmt.Fprintf(buf, "  %-8s %s  %s  %s\n", i18n.T("report.text.tpsShort")+":", tpsSpark, formatTPSPeak(result.Summary, result.Timeseries.TPSSeries, opts), resolution)
	fmt.Fprintf(buf, "  %-8s %s  %s\n", i18n.T("report.text.rowsPerMinuteShort")+":", rowsSpark, formatPeakSeries(result.Timeseries.RowsSeries, opts))
	buf.WriteString("\n")
}

func formatSparklineResolution(pointCount int) string {
	if pointCount <= 50 {
		return ""
	}
	minPerBin := (pointCount + 49) / 50
	return fmt.Sprintf("(%d min/bar)", minPerBin)
}

func formatTPSPeak(summary model.WorkloadSummary, points []model.TimeseriesPoint, opts Options) string {
	if summary.Duration < time.Second && summary.TotalTransactions >= 1 {
		return i18n.T("report.text.tpsSubSecond")
	}
	return formatPeakSeries(points, opts)
}

func formatPeakSeries(points []model.TimeseriesPoint, opts Options) string {
	if len(points) == 0 {
		return i18n.T("time.notAvailable")
	}
	peak := points[0]
	for _, point := range points[1:] {
		if point.Value > peak.Value || (point.Value == peak.Value && point.Minute.Before(peak.Minute)) {
			peak = point
		}
	}
	return fmt.Sprintf("%.1f at %s", peak.Value, opts.formatTimeWithLayout(peak.Minute, "2006-01-02 15:04"))
}

func formatSparkline(points []model.TimeseriesPoint) string {
	if len(points) == 0 {
		return i18n.T("time.notAvailable")
	}
	const maxBins = 50
	downsampled := downsampleSeries(points, maxBins)
	const blocks = "▁▂▃▄▅▆▇█"
	minVal := downsampled[0].Value
	maxVal := downsampled[0].Value
	for _, point := range downsampled[1:] {
		if point.Value < minVal {
			minVal = point.Value
		}
		if point.Value > maxVal {
			maxVal = point.Value
		}
	}
	if maxVal <= minVal {
		return strings.Repeat("▁", len(downsampled))
	}
	var b strings.Builder
	for _, point := range downsampled {
		ratio := (point.Value - minVal) / (maxVal - minVal)
		index := int(ratio * 7)
		if index < 0 {
			index = 0
		}
		if index > 7 {
			index = 7
		}
		b.WriteRune([]rune(blocks)[index])
	}
	return b.String()
}

// downsampleSeries reduces the number of data points to maxBins by averaging adjacent points.
func downsampleSeries(points []model.TimeseriesPoint, maxBins int) []model.TimeseriesPoint {
	if len(points) <= maxBins || maxBins <= 0 {
		return points
	}

	result := make([]model.TimeseriesPoint, maxBins)

	for i := 0; i < maxBins; i++ {
		start := i * len(points) / maxBins
		end := (i + 1) * len(points) / maxBins

		var sum float64
		for _, p := range points[start:end] {
			sum += p.Value
		}
		result[i] = model.TimeseriesPoint{
			Minute: points[start].Minute,
			Value:  sum / float64(end-start),
		}
	}
	return result
}

func renderMinuteDetails(buf *strings.Builder, minutes []model.MinuteBucket, src model.MinuteTableSource, topN int, opts Options) {
	buf.WriteString("=== " + i18n.T("report.text.minuteDetails") + " ===\n")
	if len(minutes) == 0 {
		buf.WriteString("  " + i18n.T("report.placeholder.noMinuteActivity") + "\n\n")
		return
	}
	for i, minute := range minutes {
		if i >= topN {
			break
		}
		line := i18n.Tf("report.format.minuteActivity", map[string]any{
			"Minute":    opts.formatTimeWithLayout(minute.Minute, "2006-01-02 15:04"),
			"TotalRows": minute.TotalRows,
			"TxnCount":  minute.TxnCount,
		})
		if tables := formatDrivingTables(minuteRows(src, minute), topN); tables != "" {
			line += "  " + tables
		}
		buf.WriteString("  " + line + "\n")
	}
	buf.WriteString("\n")
}

func renderWriteShapePatterns(buf *strings.Builder, patterns []model.PatternStats, drilldowns []model.PatternDrilldown, topN int, mode SQLContextMode, opts Options) {
	buf.WriteString("=== " + i18n.T("report.text.writeShapePatterns") + " ===\n")
	if len(patterns) == 0 {
		buf.WriteString("  " + i18n.T("report.placeholder.noPatterns") + "\n\n")
		return
	}

	ddMap := make(map[string]model.PatternDrilldown, len(drilldowns))
	for _, drilldown := range drilldowns {
		ddMap[drilldown.PatternKey] = drilldown
	}

	limit := minInt(topN, len(patterns))
	for i := 0; i < limit; i++ {
		pattern := patterns[i]
		fmt.Fprintf(buf, "  %s: rows=%d txns=%d avg_rows_per_txn=%.1f\n",
			pattern.Label, pattern.TotalRows, pattern.TxnCount, pattern.AvgRowsPerTxn)
		if mode != SQLContextOff && strings.TrimSpace(pattern.SampleQuerySummary) != "" {
			fmt.Fprintf(buf, "    %s: %s\n", i18n.T("report.label.query"), pattern.SampleQuerySummary)
		}
		if drilldown, ok := ddMap[pattern.PatternKey]; ok {
			renderDrilldownBlock(buf, drilldown, opts)
		}
	}
	buf.WriteString("\n")
}

func renderDrilldownBlock(buf *strings.Builder, dd model.PatternDrilldown, opts Options) {
	buf.WriteString("    drilldown:\n")
	fmt.Fprintf(buf, "      why: %s\n", dd.WhySelected)

	for i, minute := range dd.BusiestMinutes {
		if i >= 2 {
			break
		}
		fmt.Fprintf(buf, "      workload minute: %s rows=%d txns=%d\n",
			opts.formatTimeWithLayout(minute.Minute, "2006-01-02 15:04"), minute.TotalRows, minute.TxnCount)
	}

	for i, txn := range dd.RepresentativeTransactions {
		if i >= 2 {
			break
		}
		line := fmt.Sprintf("workload txn: %s rows=%d", txn.TxnKey, txn.TotalRows)
		if txn.Duration > 0 {
			line += fmt.Sprintf(" dur=%s", formatDuration(txn.Duration))
		}
		buf.WriteString("      " + line + "\n")
	}
}

type tableRow struct {
	name   string
	total  string
	insert string
	update string
	delete string
	ddl    string
	txns   string
	events string
	share  string
}

func renderNoPrimaryKey(buf *strings.Builder, tables []model.TableStats, def DefinitionKeys) {
	view := primaryKeyView(tables, def)
	if len(view.risks) == 0 {
		return
	}
	buf.WriteString("=== " + i18n.T("report.text.noPrimaryKey") + " ===\n")
	buf.WriteString("  " + i18n.T("report.text.noPrimaryKeyLead") + "\n")
	hdrName := i18n.T("report.text.colTable")
	nameWidth := displayWidth(hdrName)
	for _, row := range view.risks {
		if w := displayWidth(row.name()); w > nameWidth {
			nameWidth = w
		}
	}
	fmt.Fprintf(buf, "  %s %s %s %s\n", padRight("#", 2), padRight(hdrName, nameWidth), padLeft("UPDATE", 6), padLeft("DELETE", 6))
	for i, row := range view.risks {
		fmt.Fprintf(buf, "  %s %s %s %s\n", padRight(fmt.Sprintf("%d", i+1), 2), padRight(row.name(), nameWidth), padLeft(fmt.Sprintf("%d", row.update), 6), padLeft(fmt.Sprintf("%d", row.delete), 6))
	}
	if len(view.insertOnly) > 0 {
		buf.WriteString("  " + i18n.Tf("report.text.noPrimaryKeyInsertOnly", map[string]any{
			"Tables": formatInsertOnlyTables(view.insertOnly),
		}) + "\n")
	}
	if view.note != "" {
		buf.WriteString("  " + view.note + "\n")
	}
	buf.WriteString("\n")
}

func renderTopTablesTable(buf *strings.Builder, tables []model.TableStats, topN int) {
	buf.WriteString("=== " + i18n.T("report.text.topTables") + " ===\n")
	if len(tables) == 0 {
		buf.WriteString("  " + i18n.T("report.text.noTableActivity") + "\n\n")
		return
	}

	displayedTables, omittedTables := limitTablesForDisplay(tables, topN)
	totalRows := 0
	for _, table := range tables {
		totalRows += table.TotalRows
	}

	rows := make([]tableRow, len(displayedTables))
	hdrName := i18n.T("report.text.colTable")
	hdrTotal := i18n.T("report.text.colAffectedRows")
	hdrDDL := i18n.T("report.text.colDDLEvents")
	hdrTxns := i18n.T("report.text.colTransactions")
	hdrEvents := i18n.T("report.text.colBinlogEvents")
	hdrShare := i18n.T("report.text.colRowShare")
	nameWidth := displayWidth(hdrName)
	for i, table := range displayedTables {
		name := table.Schema + "." + table.Table
		share := 0.0
		if totalRows > 0 {
			share = float64(table.TotalRows) * 100 / float64(totalRows)
		}
		rows[i] = tableRow{
			name:   name,
			total:  fmt.Sprintf("%d", table.TotalRows),
			insert: fmtOpCellText(table.InsertRows, table.TotalRows),
			update: fmtOpCellText(table.UpdateRows, table.TotalRows),
			delete: fmtOpCellText(table.DeleteRows, table.TotalRows),
			ddl:    fmtOpCellText(table.DDLCount, table.EventCount),
			txns:   fmt.Sprintf("%d", table.TxnCount),
			events: fmt.Sprintf("%d", table.EventCount),
			share:  fmt.Sprintf("%.1f%%", share),
		}
		if w := displayWidth(name); w > nameWidth {
			nameWidth = w
		}
	}

	totalWidth := maxInt(displayWidth(hdrTotal), maxWidth(rows, func(r tableRow) string { return r.total }))
	insertWidth := maxInt(displayWidth("INSERT"), maxWidth(rows, func(r tableRow) string { return r.insert }))
	updateWidth := maxInt(displayWidth("UPDATE"), maxWidth(rows, func(r tableRow) string { return r.update }))
	deleteWidth := maxInt(displayWidth("DELETE"), maxWidth(rows, func(r tableRow) string { return r.delete }))
	ddlWidth := maxInt(displayWidth(hdrDDL), maxWidth(rows, func(r tableRow) string { return r.ddl }))
	txnsWidth := maxInt(displayWidth(hdrTxns), maxWidth(rows, func(r tableRow) string { return r.txns }))
	eventsWidth := maxInt(displayWidth(hdrEvents), maxWidth(rows, func(r tableRow) string { return r.events }))
	shareWidth := maxInt(displayWidth(hdrShare), maxWidth(rows, func(r tableRow) string { return r.share }))

	fmt.Fprintf(buf, "  %s %s %s %s %s %s %s %s %s %s\n",
		padRight("#", 2), padRight(hdrName, nameWidth),
		padLeft(hdrTotal, totalWidth),
		padLeft("INSERT", insertWidth), padLeft("UPDATE", updateWidth), padLeft("DELETE", deleteWidth),
		padLeft(hdrDDL, ddlWidth), padLeft(hdrTxns, txnsWidth),
		padLeft(hdrEvents, eventsWidth), padLeft(hdrShare, shareWidth))
	for i, row := range rows {
		fmt.Fprintf(buf, "  %s %s %s %s %s %s %s %s %s %s\n",
			padRight(fmt.Sprintf("%d", i+1), 2), padRight(row.name, nameWidth),
			padLeft(row.total, totalWidth),
			padLeft(row.insert, insertWidth), padLeft(row.update, updateWidth), padLeft(row.delete, deleteWidth),
			padLeft(row.ddl, ddlWidth), padLeft(row.txns, txnsWidth),
			padLeft(row.events, eventsWidth), padLeft(row.share, shareWidth))
	}
	if omittedTables > 0 {
		buf.WriteString("  " + omittedTablesLabel(omittedTables) + "\n")
	}
	buf.WriteString("  " + i18n.T("report.text.topTablesFootnote") + "\n")
	buf.WriteString("\n")
}

func maxWidth(rows []tableRow, extract func(tableRow) string) int {
	max := 0
	for _, row := range rows {
		if w := displayWidth(extract(row)); w > max {
			max = w
		}
	}
	return max
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// Returns "0 (—)" when denominator is 0, "count (pct%)" otherwise.
func fmtOpCellText(count int, denominator int) string {
	if denominator == 0 {
		return fmt.Sprintf("%d (\u2014)", count)
	}
	pct := float64(count) * 100 / float64(denominator)
	return fmt.Sprintf("%d (%.1f%%)", count, pct)
}

func renderTopThreads(buf *strings.Builder, threads []model.ThreadStats, rankedBy string, limit int) {
	buf.WriteString("=== " + threadSectionTitle(rankedBy) + " ===\n")
	if len(threads) == 0 {
		buf.WriteString("  " + i18n.T("report.text.noThreads") + "\n\n")
		return
	}
	shown, omitted := limitThreads(threads, limit)
	cols := threadColumnsOf(shown)
	rows := make([]threadTextRow, len(shown))
	for i, thread := range shown {
		rows[i] = threadTextRow{
			rank:   fmt.Sprintf("%d", i+1),
			thread: formatOptionalID(thread.ThreadID),
			server: formatOptionalID(thread.ServerID),
			actor:  formatUserHost(thread.ActorUser, thread.ActorHost),
			schema: formatThreadSchemas(thread),
			rows:   fmt.Sprintf("%d", thread.TotalRows),
			events: fmt.Sprintf("%d", thread.EventCount),
			bytes:  formatByteSize(thread.BinlogBytes),
			txns:   fmt.Sprintf("%d", thread.TxnCount),
			share:  fmt.Sprintf("%.1f%%", thread.Share*100),
		}
	}
	writeThreadTable(buf, cols, rows)
	if omitted > 0 {
		buf.WriteString("  " + omittedThreadsLabel(omitted) + "\n")
	}
	buf.WriteString("\n")
}

func threadSectionTitle(rankedBy string) string {
	key := "report.text.topThreadsByRows"
	switch rankedBy {
	case model.ThreadRankEvents:
		key = "report.text.topThreadsByEvents"
	case model.ThreadRankBytes:
		key = "report.text.topThreadsByBytes"
	case model.ThreadRankTransactions:
		key = "report.text.topThreadsByTransactions"
	}
	return i18n.T(key)
}

type threadColumnSet struct {
	thread bool
	server bool
	actor  bool
	schema bool
	rows   bool
	events bool
	bytes  bool
	txns   bool
}

func threadColumnsOf(threads []model.ThreadStats) threadColumnSet {
	var cols threadColumnSet
	for _, thread := range threads {
		if thread.ThreadID != 0 {
			cols.thread = true
		}
		if thread.ServerID != 0 {
			cols.server = true
		}
		if formatUserHost(thread.ActorUser, thread.ActorHost) != "" {
			cols.actor = true
		}
		if formatThreadSchemas(thread) != "" {
			cols.schema = true
		}
		if thread.TotalRows > 0 {
			cols.rows = true
		}
		if thread.EventCount > 0 {
			cols.events = true
		}
		if thread.BinlogBytes > 0 {
			cols.bytes = true
		}
		if thread.TxnCount > 0 {
			cols.txns = true
		}
	}
	return cols
}

type threadTextRow struct {
	rank   string
	thread string
	server string
	actor  string
	schema string
	rows   string
	events string
	bytes  string
	txns   string
	share  string
}

func writeThreadTable(buf *strings.Builder, cols threadColumnSet, rows []threadTextRow) {
	type col struct {
		show  bool
		title string
		width int
		value func(threadTextRow) string
	}
	columns := []col{
		{true, "#", 0, func(r threadTextRow) string { return r.rank }},
		{cols.thread, "thread_id", 0, func(r threadTextRow) string { return r.thread }},
		{cols.server, "server_id", 0, func(r threadTextRow) string { return r.server }},
		{cols.actor, "user@host", 0, func(r threadTextRow) string { return r.actor }},
		{cols.schema, "schema", 0, func(r threadTextRow) string { return r.schema }},
		{cols.rows, i18n.T("report.text.colRows"), 0, func(r threadTextRow) string { return r.rows }},
		{cols.events, i18n.T("report.text.colEvents"), 0, func(r threadTextRow) string { return r.events }},
		{cols.bytes, i18n.T("report.text.colBytes"), 0, func(r threadTextRow) string { return r.bytes }},
		{cols.txns, i18n.T("report.text.colTxns"), 0, func(r threadTextRow) string { return r.txns }},
		{true, i18n.T("report.text.colShare"), 0, func(r threadTextRow) string { return r.share }},
	}
	for i := range columns {
		if !columns[i].show {
			continue
		}
		columns[i].width = displayWidth(columns[i].title)
		for _, row := range rows {
			if w := displayWidth(columns[i].value(row)); w > columns[i].width {
				columns[i].width = w
			}
		}
	}
	var header strings.Builder
	header.WriteString(" ")
	for _, column := range columns {
		if !column.show {
			continue
		}
		header.WriteString(" " + padRight(column.title, column.width))
	}
	buf.WriteString(strings.TrimRight(header.String(), " ") + "\n")
	for _, row := range rows {
		var line strings.Builder
		line.WriteString(" ")
		for _, column := range columns {
			if !column.show {
				continue
			}
			line.WriteString(" " + padRight(column.value(row), column.width))
		}
		buf.WriteString(strings.TrimRight(line.String(), " ") + "\n")
	}
}

func formatOptionalID(id uint32) string {
	if id == 0 {
		return "-"
	}
	return fmt.Sprintf("%d", id)
}

func formatThreadSchemas(thread model.ThreadStats) string {
	if len(thread.Schemas) == 0 {
		return thread.Schema
	}
	if len(thread.Schemas) <= 3 {
		return strings.Join(thread.Schemas, ",")
	}
	return fmt.Sprintf("%s +%d", thread.Schemas[0], len(thread.Schemas)-1)
}
