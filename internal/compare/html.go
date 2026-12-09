// Package compare renders self-contained HTML compare reports.
package compare

import (
	"binlogviz/internal/clierr"
	"bytes"
	"encoding/json"
	"fmt"
	"html/template"
	"strings"
	"time"

	"binlogviz/internal/displaytz"
	"binlogviz/internal/i18n"
	"binlogviz/internal/report"
)

type htmlCompareData struct {
	Result                CompareResult
	Guarded               bool
	GuardTitle            string
	GuardSummary          string
	ReasonCodesLabel      string
	GeneratedAt           string
	EChartsJS             template.JS
	SummaryPairsJSON      template.JS
	TopTablesJSON         template.JS
	PatternChangesJSON    template.JS
	PatternDrilldownsJSON template.JS
	OpsMixJSON            template.JS
	AlertCountsJSON       template.JS
	KeyFindingsJSON       template.JS
	RecommendationsJSON   template.JS
	DDLChangesJSON        template.JS
	TxnDiagnosticsJSON    template.JS
	HotIntervalsJSON      template.JS
	EventMixDeltaJSON     template.JS
}

type htmlMetricDatum struct {
	Name     string `json:"name"`
	Baseline int    `json:"baseline"`
	Current  int    `json:"current"`
	Delta    int    `json:"delta"`
}

type htmlAlertDatum struct {
	Name  string `json:"name"`
	Value int    `json:"value"`
}

func RenderHTMLIn(result CompareResult, loc *time.Location) (string, error) {
	echartsJS, err := report.ReadEmbeddedECharts()
	if err != nil {
		return "", err
	}

	tmpl, err := report.NewHTMLTemplate("compare", compareHTMLTemplate, template.FuncMap{
		"formatDelta":         formatHTMLDelta,
		"formatPercent":       formatHTMLPercent,
		"formatBytes":         formatCompareFileSize,
		"formatOptionalBytes": formatOptionalCompareFileSize,
		"snapshotWindow": func(snapshot *InputSnapshot) string {
			return formatSnapshotWindowIn(snapshot, loc)
		},
		"snapshotInputMode":     formatSnapshotInputMode,
		"snapshotSource":        formatSnapshotSource,
		"snapshotFilters":       formatSnapshotFilters,
		"compareLabel":          localizedCompareLabel,
		"compareSource":         localizedCompareSource,
		"comparabilityEvidence": FormatComparabilityEvidence,
		"displayStored": func(value string) string {
			return displaytz.Stored(value, loc)
		},
	})
	if err != nil {
		return "", err
	}

	data := htmlCompareData{
		Result:                result,
		Guarded:               hasComparabilityGuard(result.Comparability),
		GuardTitle:            ComparabilityGuardTitle(),
		GuardSummary:          ComparabilityGuardSummary(result.Comparability.Verdict),
		ReasonCodesLabel:      ComparabilityReasonCodesLabel(),
		GeneratedAt:           displaytz.Wall(time.Now(), "2006-01-02 15:04:05", loc),
		EChartsJS:             template.JS(echartsJS), //nolint:gosec // embedded ECharts bundle from static/echarts.min.js, not user input
		SummaryPairsJSON:      mustHTMLJSON(buildSummaryPairs(result)),
		TopTablesJSON:         mustHTMLJSON(buildTopTableSeries(result.TableChanges)),
		PatternChangesJSON:    mustHTMLJSON(buildPatternSeries(result.PatternChanges)),
		PatternDrilldownsJSON: mustHTMLJSON(result.PatternDrilldowns),
		OpsMixJSON:            mustHTMLJSON(buildOperationSeries(result.OperationMix)),
		AlertCountsJSON:       mustHTMLJSON(buildAlertCounts(result.AlertChanges)),
		KeyFindingsJSON:       mustHTMLJSON(result.KeyFindings),
		RecommendationsJSON:   mustHTMLJSON(result.Recommendations),
		DDLChangesJSON:        mustHTMLJSON(buildDDLChangeData(result.DiagnosticsDelta)),
		TxnDiagnosticsJSON:    mustHTMLJSON(buildTxnDiagnosticData(result.DiagnosticsDelta)),
		HotIntervalsJSON:      mustHTMLJSON(buildHotIntervalData(result.DiagnosticsDelta, loc)),
		EventMixDeltaJSON:     mustHTMLJSON(result.DiagnosticsDelta.EventMixDelta),
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", clierr.Errorf(clierr.KindError, "render compare html template: %w", err)
	}
	return buf.String(), nil
}

func mustHTMLJSON(v any) template.JS {
	data, err := json.Marshal(v)
	if err != nil {
		return template.JS("[]") //nolint:gosec // constant empty JSON array
	}
	return template.JS(data) //nolint:gosec // json.Marshal escapes <, > and &, so it cannot close the script tag
}

func buildSummaryPairs(result CompareResult) []htmlMetricDatum {
	return []htmlMetricDatum{
		{
			Name:     i18n.T("report.html.common.rows"),
			Baseline: result.Summary.BaselineTotalRows,
			Current:  result.Summary.CurrentTotalRows,
			Delta:    result.Summary.TotalRowsDelta,
		},
		{
			Name:     i18n.T("report.html.common.transactions"),
			Baseline: result.Summary.BaselineTotalTransactions,
			Current:  result.Summary.CurrentTotalTransactions,
			Delta:    result.Summary.TotalTransactionsDelta,
		},
		{
			Name:     i18n.T("report.html.compare.warnings"),
			Baseline: result.Summary.BaselineWarnings,
			Current:  result.Summary.CurrentWarnings,
			Delta:    result.Summary.CurrentWarnings - result.Summary.BaselineWarnings,
		},
	}
}

func buildTopTableSeries(changes []TableChange) []htmlMetricDatum {
	series := make([]htmlMetricDatum, 0, len(changes))
	for _, change := range changes {
		series = append(series, htmlMetricDatum{
			Name:     change.Schema + "." + change.Table,
			Baseline: change.BaselineRows,
			Current:  change.CurrentRows,
			Delta:    change.DeltaRows,
		})
	}
	return series
}

func buildOperationSeries(changes []OperationDelta) []htmlMetricDatum {
	series := make([]htmlMetricDatum, 0, len(changes))
	for _, change := range changes {
		series = append(series, htmlMetricDatum{
			Name:     change.Operation,
			Baseline: change.Baseline,
			Current:  change.Current,
			Delta:    change.Delta,
		})
	}
	return series
}

func buildPatternSeries(changes []PatternChange) []htmlMetricDatum {
	series := make([]htmlMetricDatum, 0, len(changes))
	for _, change := range changes {
		name := change.Label
		if name == "" {
			name = change.PatternKey
		}
		series = append(series, htmlMetricDatum{
			Name:     name,
			Baseline: change.BaselineRows,
			Current:  change.CurrentRows,
			Delta:    change.DeltaRows,
		})
	}
	return series
}

func buildAlertCounts(changes AlertDelta) []htmlAlertDatum {
	return []htmlAlertDatum{
		{Name: i18n.T("report.html.compare.addedAlerts"), Value: len(changes.Added)},
		{Name: i18n.T("report.html.compare.removedAlerts"), Value: len(changes.Removed)},
	}
}

func formatHTMLDelta(v int) string {
	return fmt.Sprintf("%+d", v)
}

func formatHTMLPercent(current, baseline int, v *float64) string {
	return formatDeltaPercent(current, baseline, v)
}

type htmlDDLChangeData struct {
	BaselineCount int            `json:"baseline_count"`
	CurrentCount  int            `json:"current_count"`
	Delta         int            `json:"delta"`
	Added         []htmlDDLEvent `json:"added"`
	Removed       []htmlDDLEvent `json:"removed"`
}

type htmlDDLEvent struct {
	Timestamp string `json:"timestamp"`
	Schema    string `json:"schema"`
	Table     string `json:"table"`
	Operation string `json:"operation"`
	Statement string `json:"statement"`
}

type htmlTxnDiagnosticData struct {
	LargestTxn htmlTxnCompare      `json:"largest_txn"`
	LongestTxn htmlDurationCompare `json:"longest_txn"`
}

type htmlTxnCompare struct {
	BaselineRows    int                  `json:"baseline_rows"`
	BaselineKey     string               `json:"baseline_key"`
	CurrentRows     int                  `json:"current_rows"`
	CurrentKey      string               `json:"current_key"`
	DeltaRows       int                  `json:"delta_rows"`
	CurrentEvidence *TransactionEvidence `json:"current_evidence,omitempty"`
}

type htmlDurationCompare struct {
	// Use the Go duration grammar for the chart, including fractional units.
	BaselineDuration string               `json:"baseline_duration"`
	BaselineSeconds  float64              `json:"baseline_seconds"`
	BaselineKey      string               `json:"baseline_key"`
	CurrentDuration  string               `json:"current_duration"`
	CurrentSeconds   float64              `json:"current_seconds"`
	CurrentKey       string               `json:"current_key"`
	CurrentEvidence  *TransactionEvidence `json:"current_evidence,omitempty"`
}

func durationSeconds(value string) float64 {
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0
	}
	return d.Seconds()
}

type htmlHotIntervalData struct {
	BaselineCount int                   `json:"baseline_count"`
	CurrentCount  int                   `json:"current_count"`
	BaselineTop   int                   `json:"baseline_top_rows"`
	CurrentTop    int                   `json:"current_top_rows"`
	DeltaTop      int                   `json:"delta_top_rows"`
	TopItems      []htmlHotIntervalItem `json:"top_items"`
}

type htmlHotIntervalItem struct {
	Minute    string `json:"minute"`
	Source    string `json:"source"`
	TotalRows int    `json:"total_rows"`
	TxnCount  int    `json:"txn_count"`
}

func buildDDLChangeData(delta DiagnosticsDelta) htmlDDLChangeData {
	added := make([]htmlDDLEvent, 0, len(delta.DDLChanges.Added))
	for _, evt := range delta.DDLChanges.Added {
		added = append(added, htmlDDLEvent(evt))
	}
	removed := make([]htmlDDLEvent, 0, len(delta.DDLChanges.Removed))
	for _, evt := range delta.DDLChanges.Removed {
		removed = append(removed, htmlDDLEvent(evt))
	}
	return htmlDDLChangeData{
		BaselineCount: delta.DDLChanges.BaselineCount,
		CurrentCount:  delta.DDLChanges.CurrentCount,
		Delta:         delta.DDLChanges.Delta,
		Added:         added,
		Removed:       removed,
	}
}

func buildTxnDiagnosticData(delta DiagnosticsDelta) htmlTxnDiagnosticData {
	return htmlTxnDiagnosticData{
		LargestTxn: htmlTxnCompare{
			BaselineRows:    delta.TxnDiagnostics.LargestTxnDelta.BaselineRows,
			BaselineKey:     delta.TxnDiagnostics.LargestTxnDelta.BaselineKey,
			CurrentRows:     delta.TxnDiagnostics.LargestTxnDelta.CurrentRows,
			CurrentKey:      delta.TxnDiagnostics.LargestTxnDelta.CurrentKey,
			DeltaRows:       delta.TxnDiagnostics.LargestTxnDelta.DeltaRows,
			CurrentEvidence: delta.TxnDiagnostics.LargestTxnDelta.CurrentEvidence,
		},
		LongestTxn: htmlDurationCompare{
			BaselineDuration: delta.TxnDiagnostics.LongestTxnDelta.BaselineDuration,
			BaselineSeconds:  durationSeconds(delta.TxnDiagnostics.LongestTxnDelta.BaselineDuration),
			BaselineKey:      delta.TxnDiagnostics.LongestTxnDelta.BaselineKey,
			CurrentDuration:  delta.TxnDiagnostics.LongestTxnDelta.CurrentDuration,
			CurrentSeconds:   durationSeconds(delta.TxnDiagnostics.LongestTxnDelta.CurrentDuration),
			CurrentKey:       delta.TxnDiagnostics.LongestTxnDelta.CurrentKey,
			CurrentEvidence:  delta.TxnDiagnostics.LongestTxnDelta.CurrentEvidence,
		},
	}
}

func buildHotIntervalData(delta DiagnosticsDelta, loc *time.Location) htmlHotIntervalData {
	items := make([]htmlHotIntervalItem, 0, len(delta.HotIntervalDelta.TopItems))
	for _, item := range delta.HotIntervalDelta.TopItems {
		items = append(items, htmlHotIntervalItem{
			Minute:    displaytz.Stored(item.Minute, loc),
			Source:    localizedCompareSource(item.Source),
			TotalRows: item.TotalRows,
			TxnCount:  item.TxnCount,
		})
	}
	return htmlHotIntervalData{
		BaselineCount: delta.HotIntervalDelta.BaselineCount,
		CurrentCount:  delta.HotIntervalDelta.CurrentCount,
		BaselineTop:   delta.HotIntervalDelta.BaselineTopRows,
		CurrentTop:    delta.HotIntervalDelta.CurrentTopRows,
		DeltaTop:      delta.HotIntervalDelta.DeltaTopRows,
		TopItems:      items,
	}
}

func localizedCompareLabel(label string) string {
	switch strings.ToLower(strings.TrimSpace(label)) {
	case "current":
		return i18n.T("report.html.compare.current")
	case "baseline":
		return i18n.T("report.html.compare.baseline")
	default:
		return label
	}
}

func localizedCompareSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "current":
		return i18n.T("report.html.compare.sourceCurrent")
	case "baseline":
		return i18n.T("report.html.compare.sourceBaseline")
	default:
		return source
	}
}

func formatCompareFileSize(bytes int64) string {
	const (
		KB = 1024
		MB = KB * 1024
		GB = MB * 1024
	)
	switch {
	case bytes >= GB:
		return fmt.Sprintf("%.1f GB", float64(bytes)/float64(GB))
	case bytes >= MB:
		return fmt.Sprintf("%.1f MB", float64(bytes)/float64(MB))
	case bytes >= KB:
		return fmt.Sprintf("%.1f KB", float64(bytes)/float64(KB))
	default:
		return fmt.Sprintf("%d B", bytes)
	}
}

func formatOptionalCompareFileSize(bytes *int64) string {
	if bytes == nil {
		return i18n.T("report.html.common.notAvailable")
	}
	return formatCompareFileSize(*bytes)
}
