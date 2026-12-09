// Package trend renders self-contained HTML trend reports.
package trend

import (
	"binlogviz/internal/clierr"
	"bytes"
	"encoding/json"
	"html/template"
	"strings"
	"time"

	comparepkg "binlogviz/internal/compare"
	"binlogviz/internal/displaytz"
	"binlogviz/internal/i18n"
	"binlogviz/internal/report"
)

type htmlData struct {
	Result                Result
	Guarded               bool
	GuardTitle            string
	GuardSummary          string
	ReasonCodesLabel      string
	GeneratedAt           string
	EChartsJS             template.JS
	LabelsJSON            template.JS
	RowsJSON              template.JS
	TxnsJSON              template.JS
	EventsJSON            template.JS
	InsertJSON            template.JS
	UpdateJSON            template.JS
	DeleteJSON            template.JS
	TableSeriesJSON       template.JS
	PatternSeriesJSON     template.JS
	PatternDrilldownsJSON template.JS
	TrendSummaryJSON      template.JS
	RecommendationsJSON   template.JS
	TPSSeriesJSON         template.JS
	DDLSeriesJSON         template.JS
	TxnSeriesJSON         template.JS
	TxnEvidence           []htmlTxnEvidence
	EventMixSeriesJSON    template.JS
	HotIntervalJSON       template.JS
}

type htmlTableSeries struct {
	Name   string `json:"name"`
	Type   string `json:"type"`
	Smooth bool   `json:"smooth"`
	Data   []int  `json:"data"`
}

type htmlPatternTrendSeries struct {
	Key         string    `json:"key"`
	Label       string    `json:"label"`
	Rows        []int     `json:"rows"`
	ShareOfRows []float64 `json:"share_of_rows"`
	SampleQuery string    `json:"sample_query,omitempty"`
}

func RenderHTMLIn(result Result, loc *time.Location) (string, error) {
	echartsJS, err := report.ReadEmbeddedECharts()
	if err != nil {
		return "", err
	}
	tmpl, err := report.NewHTMLTemplate("trend", trendHTMLTemplate, template.FuncMap{
		"comparabilityEvidence": comparepkg.FormatComparabilityEvidence,
		"displayStored": func(value string) string {
			return displaytz.Stored(value, loc)
		},
	})
	if err != nil {
		return "", err
	}

	data := htmlData{
		Result:                result,
		Guarded:               hasTrendComparabilityGuard(result.Comparability),
		GuardTitle:            comparepkg.ComparabilityGuardTitle(),
		GuardSummary:          comparepkg.ComparabilityGuardSummary(result.Comparability.Verdict),
		ReasonCodesLabel:      comparepkg.ComparabilityReasonCodesLabel(),
		GeneratedAt:           displaytz.Wall(time.Now(), "2006-01-02 15:04:05", loc),
		EChartsJS:             template.JS(echartsJS), //nolint:gosec // embedded ECharts bundle from static/echarts.min.js, not user input
		LabelsJSON:            mustHTMLJSON(buildLabels(result.Points)),
		RowsJSON:              mustHTMLJSON(buildMetricSeries(result.Points, func(point Point) int { return point.Summary.TotalRows })),
		TxnsJSON:              mustHTMLJSON(buildMetricSeries(result.Points, func(point Point) int { return point.Summary.TotalTransactions })),
		EventsJSON:            mustHTMLJSON(buildMetricSeries(result.Points, func(point Point) int { return point.Summary.TotalEvents })),
		InsertJSON:            mustHTMLJSON(buildMetricSeries(result.Points, func(point Point) int { return point.Operations.Inserts })),
		UpdateJSON:            mustHTMLJSON(buildMetricSeries(result.Points, func(point Point) int { return point.Operations.Updates })),
		DeleteJSON:            mustHTMLJSON(buildMetricSeries(result.Points, func(point Point) int { return point.Operations.Deletes })),
		TableSeriesJSON:       mustHTMLJSON(buildTableSeries(result.TableTrends)),
		PatternSeriesJSON:     mustHTMLJSON(buildPatternSeries(result.PatternTrends)),
		PatternDrilldownsJSON: mustHTMLJSON(result.PatternDrilldowns),
		TrendSummaryJSON:      mustHTMLJSON(result.TrendSummary),
		RecommendationsJSON:   mustHTMLJSON(result.Recommendations),
		TPSSeriesJSON:         mustHTMLJSON(result.DiagnosticsTrends.TPSTrends),
		DDLSeriesJSON:         mustHTMLJSON(result.DiagnosticsTrends.DDLTrends),
		TxnSeriesJSON:         mustHTMLJSON(buildTxnTrendData(result.DiagnosticsTrends)),
		TxnEvidence:           buildTxnEvidence(result.DiagnosticsTrends),
		EventMixSeriesJSON:    mustHTMLJSON(result.DiagnosticsTrends.EventMixTrends.Snapshots),
		HotIntervalJSON:       mustHTMLJSON(result.DiagnosticsTrends.HotIntervalSummary),
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", clierr.Errorf(clierr.KindError, "render trend html template: %w", err)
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

func buildLabels(points []Point) []string {
	labels := make([]string, 0, len(points))
	for _, point := range points {
		labels = append(labels, point.Snapshot.Name)
	}
	return labels
}

func buildMetricSeries(points []Point, getter func(Point) int) []int {
	values := make([]int, 0, len(points))
	for _, point := range points {
		values = append(values, getter(point))
	}
	return values
}

func buildTableSeries(trends []TableTrend) []htmlTableSeries {
	limit := len(trends)
	if limit > 5 {
		limit = 5
	}
	result := make([]htmlTableSeries, 0, limit)
	for _, trend := range trends[:limit] {
		data := make([]int, 0, len(trend.Series))
		for _, point := range trend.Series {
			data = append(data, point.Rows)
		}
		result = append(result, htmlTableSeries{
			Name:   trend.Schema + "." + trend.Table,
			Type:   "line",
			Smooth: true,
			Data:   data,
		})
	}
	return result
}

func buildPatternSeries(trends []PatternTrend) []htmlPatternTrendSeries {
	limit := len(trends)
	if limit > 5 {
		limit = 5
	}
	result := make([]htmlPatternTrendSeries, 0, limit)
	for _, trend := range trends[:limit] {
		rows := make([]int, 0, len(trend.RowsSeries))
		for _, point := range trend.RowsSeries {
			rows = append(rows, point.Rows)
		}
		shares := make([]float64, 0, len(trend.ShareOfRowsSeries))
		for _, point := range trend.ShareOfRowsSeries {
			shares = append(shares, point.ShareOfRows)
		}
		result = append(result, htmlPatternTrendSeries{
			Key:         trend.PatternKey,
			Label:       patternTrendDisplayLabel(trend),
			Rows:        rows,
			ShareOfRows: shares,
			SampleQuery: trend.SampleQuerySummary,
		})
	}
	return result
}

func patternTrendDisplayLabel(trend PatternTrend) string {
	key := strings.TrimSpace(trend.PatternKey)
	label := strings.TrimSpace(trend.Label)
	switch {
	case key != "" && label != "" && key != label:
		return label + " (" + key + ")"
	case label != "":
		return label
	case key != "":
		return key
	default:
		return i18n.T("report.html.trend.patternFallback")
	}
}

type htmlTxnTrendPoint struct {
	SnapshotName string  `json:"snapshot_name"`
	SizeValue    float64 `json:"size_value"`
	DurValue     float64 `json:"dur_value"`
}

type htmlTxnEvidence struct {
	SnapshotName string
	Metric       string
	Evidence     *TransactionEvidence
}

func buildTxnTrendData(dt DiagnosticsTrends) []htmlTxnTrendPoint {
	result := make([]htmlTxnTrendPoint, 0, len(dt.TxnSizeTrends))
	for i, point := range dt.TxnSizeTrends {
		durValue := 0.0
		if i < len(dt.TxnDurationTrends) {
			durValue = dt.TxnDurationTrends[i].Value
		}
		result = append(result, htmlTxnTrendPoint{
			SnapshotName: point.SnapshotName,
			SizeValue:    point.Value,
			DurValue:     durValue,
		})
	}
	return result
}

func buildTxnEvidence(dt DiagnosticsTrends) []htmlTxnEvidence {
	limit := len(dt.TxnSizeTrends)
	if len(dt.TxnDurationTrends) > limit {
		limit = len(dt.TxnDurationTrends)
	}
	result := make([]htmlTxnEvidence, 0, limit*2)
	for i := 0; i < limit; i++ {
		if i < len(dt.TxnSizeTrends) && dt.TxnSizeTrends[i].Evidence != nil {
			result = append(result, htmlTxnEvidence{
				SnapshotName: dt.TxnSizeTrends[i].SnapshotName,
				Metric:       i18n.T("report.html.trend.chartLargestTxnRows"),
				Evidence:     dt.TxnSizeTrends[i].Evidence,
			})
		}
		if i < len(dt.TxnDurationTrends) && dt.TxnDurationTrends[i].Evidence != nil {
			result = append(result, htmlTxnEvidence{
				SnapshotName: dt.TxnDurationTrends[i].SnapshotName,
				Metric:       i18n.T("report.html.trend.chartLongestTxnSec"),
				Evidence:     dt.TxnDurationTrends[i].Evidence,
			})
		}
	}
	return result
}
