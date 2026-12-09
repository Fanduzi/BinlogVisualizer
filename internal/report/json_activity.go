package report

import (
	"path/filepath"

	"binlogviz/internal/model"
)

type jsonTimeseries struct {
	TPSSeries            []jsonTimeseriesPoint    `json:"tps_series"`
	RowsSeries           []jsonTimeseriesPoint    `json:"rows_series"`
	EventsSeries         []jsonTimeseriesPoint    `json:"events_series"`
	InsertEventSeries    []jsonTimeseriesPoint    `json:"insert_event_series"`
	UpdateEventSeries    []jsonTimeseriesPoint    `json:"update_event_series"`
	DeleteEventSeries    []jsonTimeseriesPoint    `json:"delete_event_series"`
	DDLEventSeries       []jsonTimeseriesPoint    `json:"ddl_event_series"`
	BinlogBytesSeries    []jsonTimeseriesPoint    `json:"binlog_bytes_series"`
	TxnSizeSeriesSummary jsonTxnSizeSeriesSummary `json:"txn_size_series_summary"`
}

type jsonTimeseriesPoint struct {
	Minute string  `json:"minute"`
	Value  float64 `json:"value"`
}

type jsonTxnSizeSeriesSummary struct {
	Buckets []jsonTxnSizeBucket `json:"buckets"`
}

type jsonTxnSizeBucket struct {
	Label       string `json:"label"`
	TxnCount    int    `json:"txn_count"`
	Rows        int    `json:"rows"`
	BinlogBytes int64  `json:"binlog_bytes"`
}

type jsonTableStats struct {
	Schema       string `json:"schema"`
	Table        string `json:"table"`
	TotalRows    int    `json:"total_rows"`
	InsertRows   int    `json:"insert_rows"`
	UpdateRows   int    `json:"update_rows"`
	UpdateEvents int    `json:"update_events"`
	DeleteRows   int    `json:"delete_rows"`
	TxnCount     int    `json:"txn_count"`
	KeyStatus    string `json:"key_status,omitempty"`
	// KeySource names the definition that answered the key when the binlog
	// could not (ADR 0031).
	KeySource string `json:"key_source,omitempty"`
}

type jsonThreadStats struct {
	ThreadID     uint32     `json:"thread_id,omitempty"`
	ServerID     uint32     `json:"server_id,omitempty"`
	Actor        *jsonActor `json:"actor,omitempty"`
	Schema       string     `json:"schema,omitempty"`
	Schemas      []string   `json:"schemas,omitempty"`
	Rows         int        `json:"rows"`
	Events       int        `json:"events"`
	Transactions int        `json:"transactions"`
	BinlogBytes  int64      `json:"binlog_bytes,omitempty"`
	Share        float64    `json:"share"`
	ShareOfRows  float64    `json:"share_of_rows"`
}

type jsonHotRow struct {
	Schema       string `json:"schema"`
	Table        string `json:"table"`
	PrimaryKey   string `json:"primary_key,omitempty"`
	KeyHidden    bool   `json:"key_hidden,omitempty"`
	Touches      int    `json:"touches"`
	Transactions int    `json:"transactions"`
	FirstTime    string `json:"first_time,omitempty"`
	LastTime     string `json:"last_time,omitempty"`
	FirstGTID    string `json:"first_gtid,omitempty"`
	FirstFile    string `json:"first_file,omitempty"`
	FirstPos     int64  `json:"first_pos,omitempty"`
	LastGTID     string `json:"last_gtid,omitempty"`
	LastFile     string `json:"last_file,omitempty"`
	LastPos      int64  `json:"last_pos,omitempty"`
	Approximate  bool   `json:"approximate,omitempty"`
	// KeySource is schema_file when this key came from --schema-file (ADR 0032).
	KeySource string `json:"key_source,omitempty"`
}

type jsonHotRowGap struct {
	Schema  string `json:"schema"`
	Table   string `json:"table"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

type jsonPatternStats struct {
	PatternKey          string         `json:"pattern_key"`
	Label               string         `json:"label"`
	TotalRows           int            `json:"total_rows"`
	TxnCount            int            `json:"txn_count"`
	EventCount          int            `json:"event_count"`
	ShareOfRows         float64        `json:"share_of_rows"`
	ShareOfTransactions float64        `json:"share_of_txns"`
	AvgRowsPerTxn       float64        `json:"avg_rows_per_txn"`
	Tables              map[string]int `json:"tables"`
	Operations          map[string]int `json:"operations"`
	SampleQuerySummary  string         `json:"sample_query_summary,omitempty"`
}

type jsonMinuteBucket struct {
	Minute    string         `json:"minute"`
	TotalRows int            `json:"total_rows"`
	TxnCount  int            `json:"txn_count"`
	TableRows map[string]int `json:"table_rows,omitempty"`
}

type jsonPatternDrilldown struct {
	PatternKey                 string                  `json:"pattern_key"`
	Label                      string                  `json:"label"`
	WhySelected                string                  `json:"why_selected"`
	ShareOfRows                float64                 `json:"share_of_rows"`
	ShareOfTxns                float64                 `json:"share_of_txns"`
	AvgRowsPerTxn              float64                 `json:"avg_rows_per_txn"`
	SignalFlags                jsonPatternSignalFlags  `json:"signal_flags"`
	BusiestMinutes             []jsonPeakMinute        `json:"busiest_minutes"`
	RepresentativeTransactions []jsonRepresentativeTxn `json:"representative_transactions"`
}

type jsonPatternSignalFlags struct {
	Dominance bool `json:"dominance"`
	Anomaly   bool `json:"anomaly"`
}

type jsonPeakMinute struct {
	Minute    string `json:"minute"`
	TotalRows int    `json:"total_rows"`
	TxnCount  int    `json:"txn_count"`
}

type jsonRepresentativeTxn struct {
	TxnKey       string `json:"txn_key"`
	TotalRows    int    `json:"total_rows"`
	Duration     string `json:"duration"`
	QuerySummary string `json:"query_summary,omitempty"`
}

func convertTimeseries(ts model.Timeseries, opts Options) jsonTimeseries {
	return jsonTimeseries{
		TPSSeries:            convertTimeseriesPoints(ts.TPSSeries, opts),
		RowsSeries:           convertTimeseriesPoints(ts.RowsSeries, opts),
		EventsSeries:         convertTimeseriesPoints(ts.EventsSeries, opts),
		InsertEventSeries:    convertTimeseriesPoints(ts.InsertEventSeries, opts),
		UpdateEventSeries:    convertTimeseriesPoints(ts.UpdateEventSeries, opts),
		DeleteEventSeries:    convertTimeseriesPoints(ts.DeleteEventSeries, opts),
		DDLEventSeries:       convertTimeseriesPoints(ts.DDLEventSeries, opts),
		BinlogBytesSeries:    convertTimeseriesPoints(ts.BinlogBytesSeries, opts),
		TxnSizeSeriesSummary: convertTxnSizeSeriesSummary(ts.TxnSizeSeriesSummary),
	}
}

func convertTimeseriesPoints(points []model.TimeseriesPoint, opts Options) []jsonTimeseriesPoint {
	if points == nil {
		return []jsonTimeseriesPoint{}
	}
	result := make([]jsonTimeseriesPoint, len(points))
	for i, point := range points {
		result[i] = jsonTimeseriesPoint{
			Minute: opts.formatJSONTime(point.Minute),
			Value:  point.Value,
		}
	}
	return result
}

func convertTxnSizeSeriesSummary(summary model.TxnSizeSeriesSummary) jsonTxnSizeSeriesSummary {
	return jsonTxnSizeSeriesSummary{
		Buckets: convertTxnSizeBuckets(summary.Buckets),
	}
}

func convertTxnSizeBuckets(buckets []model.TxnSizeBucket) []jsonTxnSizeBucket {
	if buckets == nil {
		return []jsonTxnSizeBucket{}
	}
	result := make([]jsonTxnSizeBucket, len(buckets))
	for i, bucket := range buckets {
		result[i] = jsonTxnSizeBucket{
			Label:       bucket.Label,
			TxnCount:    bucket.TxnCount,
			Rows:        bucket.Rows,
			BinlogBytes: bucket.BinlogBytes,
		}
	}
	return result
}

// tableKeySource reports where this table's key answer came from, when the
// binlog could not answer.
func tableKeySource(table model.TableStats, def DefinitionKeys) string {
	if def == nil || tableKeyStatus(table) != model.KeyStatusUnknown {
		return ""
	}
	if cols, covered := def(table.Schema, table.Table); covered && len(cols) > 0 {
		return "schema_file"
	}
	return ""
}

func convertTables(tables []model.TableStats, def DefinitionKeys) []jsonTableStats {
	if tables == nil {
		return []jsonTableStats{}
	}
	result := make([]jsonTableStats, len(tables))
	for i, t := range tables {
		result[i] = jsonTableStats{
			Schema:       t.Schema,
			Table:        t.Table,
			TotalRows:    t.TotalRows,
			InsertRows:   t.InsertRows,
			UpdateRows:   t.UpdateRows,
			UpdateEvents: t.UpdateEvents,
			DeleteRows:   t.DeleteRows,
			TxnCount:     t.TxnCount,
			KeyStatus:    tableKeyStatus(t),
			KeySource:    tableKeySource(t, def),
		}
	}
	return result
}

func hotRowsNote(report model.HotRowReport) string {
	if !report.Overflow {
		return ""
	}
	return hotRowOverflowLine(report.TrackLimit)
}

func convertHotRows(rows []model.HotRow, opts Options) []jsonHotRow {
	if len(rows) == 0 {
		return []jsonHotRow{}
	}
	hidden := hotRowKeysHidden(opts)
	out := make([]jsonHotRow, len(rows))
	for i, row := range rows {
		item := jsonHotRow{
			Schema:       row.Schema,
			Table:        row.Table,
			Touches:      row.Touches,
			Transactions: row.Transactions,
			FirstTime:    opts.formatJSONTime(row.FirstTime),
			LastTime:     opts.formatJSONTime(row.LastTime),
			FirstGTID:    row.FirstGTID,
			FirstFile:    hotRowFile(row.FirstFile),
			FirstPos:     row.FirstPos,
			LastGTID:     row.LastGTID,
			LastFile:     hotRowFile(row.LastFile),
			LastPos:      row.LastPos,
			Approximate:  row.Approximate,
			KeySource:    row.KeySource,
		}
		if hidden {
			item.KeyHidden = true
		} else {
			item.PrimaryKey = row.PrimaryKey
		}
		out[i] = item
	}
	return out
}

func hotRowFile(path string) string {
	if path == "" {
		return ""
	}
	return filepath.Base(path)
}

func convertHotRowGaps(gaps []model.HotRowGap) []jsonHotRowGap {
	if len(gaps) == 0 {
		return nil
	}
	out := make([]jsonHotRowGap, len(gaps))
	for i, gap := range gaps {
		out[i] = jsonHotRowGap{
			Schema:  gap.Schema,
			Table:   gap.Table,
			Reason:  gap.Reason,
			Message: hotRowUnavailableLine(gap),
		}
	}
	return out
}

func convertThreads(threads []model.ThreadStats) []jsonThreadStats {
	if len(threads) == 0 {
		return []jsonThreadStats{}
	}
	out := make([]jsonThreadStats, len(threads))
	for i, thread := range threads {
		item := jsonThreadStats{
			ThreadID:     thread.ThreadID,
			ServerID:     thread.ServerID,
			Schema:       thread.Schema,
			Rows:         thread.TotalRows,
			Events:       thread.EventCount,
			Transactions: thread.TxnCount,
			BinlogBytes:  thread.BinlogBytes,
			Share:        thread.Share,
			ShareOfRows:  thread.ShareOfRows,
		}
		if thread.ActorUser != "" || thread.ActorHost != "" {
			item.Actor = &jsonActor{User: thread.ActorUser, Host: thread.ActorHost}
		}
		if len(thread.Schemas) > 1 {
			item.Schemas = append([]string(nil), thread.Schemas...)
		}
		out[i] = item
	}
	return out
}

func convertPatterns(patterns []model.PatternStats, mode SQLContextMode) []jsonPatternStats {
	if patterns == nil {
		return []jsonPatternStats{}
	}
	result := make([]jsonPatternStats, len(patterns))
	for i, p := range patterns {
		result[i] = jsonPatternStats{
			PatternKey:          p.PatternKey,
			Label:               p.Label,
			TotalRows:           p.TotalRows,
			TxnCount:            p.TxnCount,
			EventCount:          p.EventCount,
			ShareOfRows:         p.ShareOfRows,
			ShareOfTransactions: p.ShareOfTransactions,
			AvgRowsPerTxn:       p.AvgRowsPerTxn,
			Tables:              copyStringIntMap(p.Tables),
			Operations:          copyStringIntMap(p.Operations),
		}
		if mode != SQLContextOff {
			result[i].SampleQuerySummary = p.SampleQuerySummary
		}
	}
	return result
}

func convertMinutes(minutes []model.MinuteBucket, opts Options) []jsonMinuteBucket {
	if minutes == nil {
		return []jsonMinuteBucket{}
	}
	result := make([]jsonMinuteBucket, len(minutes))
	for i, m := range minutes {
		result[i] = jsonMinuteBucket{
			Minute:    opts.formatJSONTime(m.Minute),
			TotalRows: m.TotalRows,
			TxnCount:  m.TxnCount,
			TableRows: copyStringIntMap(m.TableRows),
		}
	}
	return result
}

func convertDrilldowns(drilldowns []model.PatternDrilldown, mode SQLContextMode, opts Options) []jsonPatternDrilldown {
	if drilldowns == nil {
		return []jsonPatternDrilldown{}
	}
	result := make([]jsonPatternDrilldown, len(drilldowns))
	for i, d := range drilldowns {
		result[i] = jsonPatternDrilldown{
			PatternKey:    d.PatternKey,
			Label:         d.Label,
			WhySelected:   d.WhySelected,
			ShareOfRows:   d.ShareOfRows,
			ShareOfTxns:   d.ShareOfTxns,
			AvgRowsPerTxn: d.AvgRowsPerTxn,
			SignalFlags: jsonPatternSignalFlags{
				Dominance: d.SignalFlags.Dominance,
				Anomaly:   d.SignalFlags.Anomaly,
			},
			BusiestMinutes:             convertPeakMinutes(d.BusiestMinutes, opts),
			RepresentativeTransactions: convertRepresentativeTxns(d.RepresentativeTransactions, mode),
		}
		// Enforce hard caps at render boundary as a safety net
		if len(result[i].BusiestMinutes) > 2 {
			result[i].BusiestMinutes = result[i].BusiestMinutes[:2]
		}
		if len(result[i].RepresentativeTransactions) > 2 {
			result[i].RepresentativeTransactions = result[i].RepresentativeTransactions[:2]
		}
	}
	return result
}

func convertPeakMinutes(minutes []model.PatternPeakMinute, opts Options) []jsonPeakMinute {
	if minutes == nil {
		return []jsonPeakMinute{}
	}
	result := make([]jsonPeakMinute, len(minutes))
	for i, m := range minutes {
		result[i] = jsonPeakMinute{
			Minute:    opts.formatJSONTime(m.Minute),
			TotalRows: m.TotalRows,
			TxnCount:  m.TxnCount,
		}
	}
	return result
}

func convertRepresentativeTxns(txns []model.PatternRepresentativeTxn, mode SQLContextMode) []jsonRepresentativeTxn {
	if txns == nil {
		return []jsonRepresentativeTxn{}
	}
	result := make([]jsonRepresentativeTxn, len(txns))
	for i, t := range txns {
		result[i] = jsonRepresentativeTxn{TxnKey: t.TxnKey, TotalRows: t.TotalRows, Duration: t.Duration.String()}
		if mode != SQLContextOff {
			result[i].QuerySummary = t.QuerySummary
		}
	}
	return result
}
