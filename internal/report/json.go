// Package report renders JSON reports from bounded analysis results.
package report

import (
	"encoding/json"
	"io"
	"time"

	"binlogviz/internal/displaytz"
	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
	"binlogviz/internal/report/view"
)

const currentReportVersion = 4

// jsonAnalysisResult is the JSON-serializable representation of AnalysisResult.
// Field names use snake_case for script-friendly output.
type jsonAnalysisResult struct {
	ReportVersion    int                  `json:"report_version"`
	WorkloadID       string               `json:"workload_id,omitempty"`
	Scope            *jsonSnapshotFilters `json:"scope,omitempty"`
	Provenance       *jsonProvenance      `json:"provenance,omitempty"`
	Selection        *jsonSelection       `json:"selection,omitempty"`
	SQLContext       jsonSQLContext       `json:"sql_context"`
	Summary          jsonSummary          `json:"summary"`
	Timeseries       jsonTimeseries       `json:"timeseries"`
	DiagnosticsMode  DiagnosticsMode      `json:"diagnostics_mode,omitempty"`
	Diagnostics      *jsonDiagnostics     `json:"diagnostics,omitempty"`
	Tables           []jsonTableStats     `json:"tables"`
	Threads          []jsonThreadStats    `json:"threads"`
	ThreadsListed    int                  `json:"threads_listed"`
	ThreadsOmitted   int                  `json:"threads_omitted"`
	ThreadsRankedBy  string               `json:"threads_ranked_by,omitempty"`
	HotRows          []jsonHotRow         `json:"hot_rows"`
	HotRowsListed    int                  `json:"hot_rows_listed"`
	HotRowsOmitted   int                  `json:"hot_rows_omitted"`
	HotRowTrackLimit int                  `json:"hot_row_track_limit,omitempty"`
	HotRowsOverflow  bool                 `json:"hot_rows_overflow,omitempty"`
	HotRowsNote      string               `json:"hot_rows_note,omitempty"`
	// HotRowsKeySource names where the ranked keys came from when it was not
	// the binlog metadata (ADR 0032).
	HotRowsKeySource    string             `json:"hot_rows_key_source,omitempty"`
	HotRowUnavailable   []jsonHotRowGap    `json:"hot_row_unavailable,omitempty"`
	Transactions        []jsonTransaction  `json:"transactions"`
	TransactionsListed  int                `json:"transactions_listed"`
	TransactionsOmitted int                `json:"transactions_omitted"`
	Patterns            []jsonPatternStats `json:"patterns"`
	// StatementFingerprints is the workload-level normalized statement ranking
	// (ADR 0026). Empty when the binlog carried no retained Rows_query text —
	// sql_context.available explains that. Omitted counts groups beyond
	// --top-fingerprints; Overflow counts statement occurrences dropped when
	// the tracker's group map hit its cap.
	StatementFingerprints         []jsonFingerprint      `json:"statement_fingerprints"`
	StatementFingerprintsListed   int                    `json:"statement_fingerprints_listed"`
	StatementFingerprintsOmitted  int                    `json:"statement_fingerprints_omitted"`
	StatementFingerprintsOverflow int                    `json:"statement_fingerprints_overflow,omitempty"`
	Minutes                       []jsonMinuteBucket     `json:"minutes"`
	Alerts                        []jsonAlert            `json:"alerts"`
	Warnings                      int                    `json:"warnings"`
	PatternDrilldowns             []jsonPatternDrilldown `json:"pattern_drilldowns"`
	Snapshot                      *jsonSnapshot          `json:"snapshot,omitempty"`
	ColumnNamesNote               string                 `json:"column_names_note,omitempty"`
	RowValuesNote                 string                 `json:"row_values_note,omitempty"`
	PrimaryKeyNote                string                 `json:"primary_key_note,omitempty"`
	ReplicaApplyDelay             *jsonApplyDelay        `json:"replica_apply_delay,omitempty"`
}

type jsonSelection struct {
	RequestedStartPosition *int64   `json:"requested_start_position,omitempty"`
	RequestedStopPosition  *int64   `json:"requested_stop_position,omitempty"`
	EffectiveStartPosition *int64   `json:"effective_start_position,omitempty"`
	EffectiveStopPosition  *int64   `json:"effective_stop_position,omitempty"`
	IncludeGTIDs           []string `json:"include_gtids,omitempty"`
	ExcludeGTIDs           []string `json:"exclude_gtids,omitempty"`
	ResolvedGTIDFlavor     string   `json:"resolved_gtid_flavor,omitempty"`
	MatchedGTIDSet         []string `json:"matched_gtid_set,omitempty"`
	MatchedTransactions    *int     `json:"matched_transactions,omitempty"`
	ThreadIDs              []uint32 `json:"thread_ids,omitempty"`
}

type jsonSQLContext struct {
	Mode      SQLContextMode `json:"mode"`
	Available bool           `json:"available"`
}

type jsonProvenance struct {
	ServerIDs      []uint32 `json:"server_ids,omitempty"`
	ServerVersions []string `json:"server_versions,omitempty"`
	ServerFlavors  []string `json:"server_flavors,omitempty"`
	MixedProducers bool     `json:"mixed_producers"`
}

type jsonSummary struct {
	TotalTransactions   int    `json:"total_transactions"`
	PartialTransactions int    `json:"partial_transactions"`
	UnknownTransactions int    `json:"unknown_transactions"`
	TotalRows           int    `json:"total_rows"`
	TotalEvents         int    `json:"total_events"`
	StartTime           string `json:"start_time"`
	EndTime             string `json:"end_time"`
	Duration            string `json:"duration"`
}

type jsonDiagnostics struct {
	FileCoverage      jsonFileCoverage `json:"file_coverage"`
	CountedEventBytes int64            `json:"counted_event_bytes"`
	DDLEvents         []jsonDDLEvent   `json:"ddl_events"`
	// DDLEventsOmitted is set only for --diagnostics summary (ADR 0011, #308).
	// Full omits the key, including when the count would be 0.
	DDLEventsOmitted        *int                 `json:"ddl_events_omitted,omitempty"`
	LargestTransactions     []jsonTransaction    `json:"largest_transactions"`
	LongestTransactions     []jsonTransaction    `json:"longest_transactions"`
	WidestTransactions      []jsonTransaction    `json:"widest_transactions"`
	LargestByteTransactions []jsonTransaction    `json:"largest_byte_transactions,omitempty"`
	OpenDMLGroups           []jsonOpenDMLGroup   `json:"open_dml_groups,omitempty"`
	DurationBuckets         []jsonDurationBucket `json:"duration_buckets,omitempty"`
	FileSegments            []jsonFileSegment    `json:"file_segments"`
	HotIntervals            []jsonHotInterval    `json:"hot_intervals"`
	Findings                []jsonFinding        `json:"findings"`
	InputFormatGuess        string               `json:"input_format_guess"`
	IgnoredQueryDMLEvents   int                  `json:"ignored_query_dml_events"`
	IgnoredQueryEvents      int                  `json:"ignored_query_events,omitempty"`
	OpenExplicitGroups      int                  `json:"open_explicit_groups,omitempty"`
	UnmappedEvents          int                  `json:"unmapped_events,omitempty"`
}

type jsonFileCoverage struct {
	Selected []jsonFileCoverageItem `json:"selected"`
	Skipped  []jsonFileCoverageItem `json:"skipped"`
}

type jsonFileCoverageItem struct {
	BinlogPath   string `json:"binlog_path"`
	Reason       string `json:"reason,omitempty"`
	Size         int64  `json:"size"`
	FirstEventAt string `json:"first_event_at,omitempty"`
	LastEventAt  string `json:"last_event_at,omitempty"`
}

type jsonDDLEvent struct {
	BinlogPath      string     `json:"binlog_path,omitempty"`
	Timestamp       string     `json:"timestamp"`
	Schema          string     `json:"schema,omitempty"`
	Table           string     `json:"table,omitempty"`
	Operation       string     `json:"operation"`
	Object          string     `json:"object,omitempty"`
	Statement       string     `json:"statement,omitempty"`
	PositionStart   int64      `json:"position_start,omitempty"`
	PositionEnd     int64      `json:"position_end,omitempty"`
	BinlogBytes     int64      `json:"binlog_bytes,omitempty"`
	GTID            string     `json:"gtid,omitempty"`
	GTIDNote        string     `json:"gtid_note,omitempty"`
	TxnStartFile    string     `json:"txn_start_file,omitempty"`
	TxnStartPos     int64      `json:"txn_start_pos,omitempty"`
	ServerID        uint32     `json:"server_id,omitempty"`
	ThreadID        uint32     `json:"thread_id,omitempty"`
	Actor           *jsonActor `json:"actor,omitempty"`
	MysqlbinlogStop string     `json:"mysqlbinlog_stop,omitempty"`
	StopGTID        string     `json:"stop_gtid,omitempty"`
	StopNote        string     `json:"stop_note,omitempty"`
}

type jsonHotInterval struct {
	Minute      string         `json:"minute"`
	TotalRows   int            `json:"total_rows"`
	TxnCount    int            `json:"txn_count"`
	EventCount  int            `json:"event_count"`
	BinlogBytes int64          `json:"binlog_bytes"`
	DDLCount    int            `json:"ddl_count"`
	TableRows   map[string]int `json:"table_rows,omitempty"`
}

type jsonFinding struct {
	Kind         string   `json:"kind"`
	Severity     string   `json:"severity"`
	Message      string   `json:"message"`
	TxnKey       string   `json:"txn_key,omitempty"`
	Minute       string   `json:"minute,omitempty"`
	EvidenceRefs []string `json:"evidence_refs,omitempty"`
}

type jsonFileSegment struct {
	StartTime   string `json:"start_time"`
	EndTime     string `json:"end_time"`
	BinlogBytes int64  `json:"binlog_bytes"`
	Rows        int    `json:"rows"`
	Events      int    `json:"events"`
}

type jsonAlert struct {
	Type     string         `json:"type"`
	Severity string         `json:"severity"`
	Message  string         `json:"message"`
	TxnKey   string         `json:"txn_key,omitempty"`
	GTID     string         `json:"gtid,omitempty"`
	Minute   string         `json:"minute,omitempty"`
	Details  map[string]any `json:"details,omitempty"`
}

type jsonSnapshot struct {
	Name             string              `json:"name"`
	Label            string              `json:"label"`
	CreatedAt        string              `json:"created_at"`
	BinlogvizVersion string              `json:"binlogviz_version"`
	InputMode        string              `json:"input_mode"`
	Input            jsonSnapshotInput   `json:"input"`
	Window           jsonSnapshotWindow  `json:"window"`
	Filters          jsonSnapshotFilters `json:"filters"`
}

type jsonSnapshotInput struct {
	Files   []string `json:"files"`
	FromDir string   `json:"from_dir"`
	Prefix  string   `json:"prefix"`
}

type jsonSnapshotWindow struct {
	StartTime string `json:"start_time"`
	EndTime   string `json:"end_time"`
}

type jsonSnapshotFilters struct {
	IncludeSchemas []string `json:"include_schema"`
	ExcludeSchemas []string `json:"exclude_schema"`
	IncludeTables  []string `json:"include_table"`
	ExcludeTables  []string `json:"exclude_table"`
	DML            []string `json:"dml,omitempty"`
}

// RenderJSONWithOptions serializes an AnalysisResult with explicit presentation controls.
func RenderJSONWithOptions(result model.AnalysisResult, opts Options) (string, error) {
	opts = normalizeOptions(opts)
	prepared, err := prepareSpilledJSON(result)
	if err != nil {
		return "", err
	}
	jr := convertToJSON(prepared, opts, newView(prepared, opts))
	data, err := json.MarshalIndent(jr, "", "  ")
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func writeJSON(w io.Writer, result model.AnalysisResult, opts Options, built view.View) error {
	prepared, err := prepareSpilledJSON(result)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(convertToJSON(prepared, opts, built))
}

// prepareSpilledJSON copies spilled per-minute row counts onto the minutes
// before any byte is written. A read error returns here, so stdout stays
// empty (ADR 0017 decision 8, ADR 0019). The encode that follows is the
// in-memory path, and the SIGTERM window is that encode.
func prepareSpilledJSON(result model.AnalysisResult) (model.AnalysisResult, error) {
	if result.MinuteTables == nil || len(result.Minutes) == 0 {
		return result, nil
	}
	if err := result.MinuteTables.Err(); err != nil {
		return result, err
	}
	minutes := append([]model.MinuteBucket(nil), result.Minutes...)
	for i := range minutes {
		if len(minutes[i].TableRows) > 0 {
			continue
		}
		minutes[i].TableRows = result.MinuteTables.TableRows(minutes[i].Minute)
		if err := result.MinuteTables.Err(); err != nil {
			return result, err
		}
	}
	result.Minutes = minutes
	result.MinuteTables = nil
	return result, nil
}

func convertToJSON(result model.AnalysisResult, opts Options, built view.View) jsonAnalysisResult {
	threads, threadsOmitted := limitThreads(result.Threads, opts.TopThreads)
	hotRows, hotOmitted := limitHotRows(result.HotRows.Rows, opts.TopRows)
	fingerprintsListed := limitFingerprints(result.StatementFingerprints, opts.TopFingerprints)
	converted := jsonAnalysisResult{
		ReportVersion:                 currentReportVersion,
		WorkloadID:                    result.WorkloadID,
		Scope:                         convertScope(result.Scope),
		Provenance:                    convertProvenance(result.Provenance),
		Selection:                     convertSelection(result.Selection),
		SQLContext:                    jsonSQLContext{Mode: opts.SQLContextMode, Available: result.SQLContextAvailable},
		Summary:                       convertSummary(result.Summary, opts),
		Timeseries:                    convertTimeseries(result.Timeseries, opts),
		DiagnosticsMode:               reducedDiagnosticsMode(opts.DiagnosticsMode),
		Diagnostics:                   convertDiagnostics(result.Diagnostics, opts, built),
		Tables:                        convertTables(result.Tables, opts.DefinitionKeys),
		Threads:                       convertThreads(threads),
		ThreadsListed:                 len(threads),
		ThreadsOmitted:                threadsOmitted,
		ThreadsRankedBy:               result.ThreadsRankedBy,
		HotRows:                       convertHotRows(hotRows, opts),
		HotRowsKeySource:              result.HotRows.KeySource,
		HotRowsListed:                 len(hotRows),
		HotRowsOmitted:                hotOmitted,
		HotRowTrackLimit:              result.HotRows.TrackLimit,
		HotRowsOverflow:               result.HotRows.Overflow,
		HotRowsNote:                   hotRowsNote(result.HotRows),
		HotRowUnavailable:             convertHotRowGaps(result.HotRows.Unavailable),
		Transactions:                  convertTransactions(built.Key, opts, result.Diagnostics.ServerVersion),
		TransactionsListed:            len(built.Key),
		TransactionsOmitted:           built.Omitted,
		Patterns:                      convertPatterns(result.Patterns, opts.SQLContextMode),
		StatementFingerprints:         convertFingerprints(fingerprintsListed, opts.SQLContextMode),
		StatementFingerprintsListed:   len(fingerprintsListed),
		StatementFingerprintsOmitted:  len(result.StatementFingerprints) - len(fingerprintsListed),
		StatementFingerprintsOverflow: result.FingerprintOverflow,
		Minutes:                       convertMinutes(result.Minutes, opts),
		Alerts:                        convertAlerts(result.Alerts, opts),
		Warnings:                      result.Warnings,
		PatternDrilldowns:             convertDrilldowns(result.PatternDrilldowns, opts.SQLContextMode, opts),
		ReplicaApplyDelay:             convertApplyDelay(result.Diagnostics.ApplyDelay, opts.TopN, opts),
		Snapshot:                      convertSnapshot(result.Snapshot, opts),
	}
	if rowValuesSuppressed(opts) {
		converted.RowValuesNote = i18n.T("report.text.rowValuesSuppressed")
	} else if showRowValues(opts) {
		converted.ColumnNamesNote = columnNamesNote(result)
	}
	converted.PrimaryKeyNote = primaryKeyView(result.Tables, opts.DefinitionKeys).note
	return converted
}

func convertSelection(selection *model.AnalysisSelection) *jsonSelection {
	if selection == nil {
		return nil
	}
	return &jsonSelection{
		RequestedStartPosition: cloneJSONInt64(selection.RequestedStartPosition),
		RequestedStopPosition:  cloneJSONInt64(selection.RequestedStopPosition),
		EffectiveStartPosition: cloneJSONInt64(selection.EffectiveStartPosition),
		EffectiveStopPosition:  cloneJSONInt64(selection.EffectiveStopPosition),
		IncludeGTIDs:           copyStringSlice(selection.IncludeGTIDs),
		ExcludeGTIDs:           copyStringSlice(selection.ExcludeGTIDs),
		ResolvedGTIDFlavor:     selection.ResolvedGTIDFlavor,
		MatchedGTIDSet:         copyStringSlice(selection.MatchedGTIDSet),
		MatchedTransactions:    cloneJSONInt(selection.MatchedTransactions),
		ThreadIDs:              append([]uint32(nil), selection.ThreadIDs...),
	}
}

func cloneJSONInt(value *int) *int {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func cloneJSONInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func convertScope(scope *model.SnapshotFilters) *jsonSnapshotFilters {
	if scope == nil {
		return nil
	}
	converted := convertSnapshotFilters(*scope)
	return &converted
}

func convertProvenance(provenance model.ReportProvenance) *jsonProvenance {
	if len(provenance.ServerIDs) == 0 && len(provenance.ServerVersions) == 0 && len(provenance.ServerFlavors) == 0 {
		return nil
	}
	return &jsonProvenance{
		ServerIDs:      append([]uint32(nil), provenance.ServerIDs...),
		ServerVersions: copyStringSlice(provenance.ServerVersions),
		ServerFlavors:  copyStringSlice(provenance.ServerFlavors),
		MixedProducers: provenance.MixedProducers,
	}
}

// reducedDiagnosticsMode is the diagnostics_mode marker: set only for
// summary and off, so a full document stays byte-identical (ADR 0011 §3).
func reducedDiagnosticsMode(mode DiagnosticsMode) DiagnosticsMode {
	if mode == DiagnosticsFull || mode == "" {
		return ""
	}
	return mode
}

func convertDiagnostics(diagnostics model.Diagnostics, opts Options, built view.View) *jsonDiagnostics {
	if opts.DiagnosticsMode == DiagnosticsOff {
		return nil
	}
	events := diagnostics.DDLEvents
	var ddlOmitted *int
	if opts.DiagnosticsMode == DiagnosticsSummary {
		// These lists are already at the top level (transactions, timeseries,
		// minutes, alerts). Dropping the copies is what --diagnostics summary is for.
		// The transaction lists come from the view, which is nil in this mode.
		diagnostics.FileSegments = nil
		diagnostics.HotIntervals = nil
		diagnostics.Findings = nil
		// ddl_events is not copied elsewhere. Cap it like the text timeline (ADR 0011, #308).
		var extra int
		events, extra = limitDDLEvents(events, opts.TopN)
		ddlOmitted = &extra
	}
	mode := opts.SQLContextMode
	out := jsonDiagnostics{
		FileCoverage:            convertFileCoverage(diagnostics.FileCoverage, opts),
		CountedEventBytes:       diagnostics.CountedEventBytes,
		DDLEvents:               convertDDLEvents(events, mode, diagnostics.ServerVersion, opts),
		DDLEventsOmitted:        ddlOmitted,
		LargestTransactions:     convertTransactions(built.Largest, opts, diagnostics.ServerVersion),
		LongestTransactions:     convertTransactions(built.Longest, opts, diagnostics.ServerVersion),
		WidestTransactions:      convertTransactions(built.Widest, opts, diagnostics.ServerVersion),
		LargestByteTransactions: convertOptionalTransactions(built.LargestBytes, opts, diagnostics.ServerVersion),
		OpenDMLGroups:           convertOpenDMLGroups(diagnostics.OpenDMLGroups, opts),
		DurationBuckets:         convertDurationBuckets(diagnostics.DurationBuckets),
		FileSegments:            convertFileSegments(diagnostics.FileSegments, opts),
		HotIntervals:            convertHotIntervals(diagnostics.HotIntervals, opts),
		Findings:                convertFindings(diagnostics.Findings, opts),
		InputFormatGuess:        diagnostics.InputFormatGuess,
		IgnoredQueryDMLEvents:   diagnostics.IgnoredQueryDMLEvents,
		IgnoredQueryEvents:      diagnostics.IgnoredQueryEvents,
		OpenExplicitGroups:      diagnostics.OpenExplicitGroups,
		UnmappedEvents:          diagnostics.UnmappedEvents,
	}
	return &out
}

func convertFileCoverage(coverage model.FileCoverage, opts Options) jsonFileCoverage {
	return jsonFileCoverage{
		Selected: convertFileCoverageItems(coverage.Selected, opts),
		Skipped:  convertFileCoverageItems(coverage.Skipped, opts),
	}
}

func convertFileCoverageItems(items []model.FileCoverageItem, opts Options) []jsonFileCoverageItem {
	if items == nil {
		return []jsonFileCoverageItem{}
	}
	result := make([]jsonFileCoverageItem, len(items))
	for i, item := range items {
		result[i] = jsonFileCoverageItem{
			BinlogPath:   item.BinlogPath,
			Reason:       item.Reason,
			Size:         item.Size,
			FirstEventAt: opts.formatJSONTime(item.FirstEventAt),
			LastEventAt:  opts.formatJSONTime(item.LastEventAt),
		}
	}
	return result
}

// limitDDLEvents keeps the first limit events in timeline order.
// A non-positive limit keeps every event. The CLI never passes one:
// --top 0 is the default 10 after normalizeOptions, not unlimited (ADR 0011).
// The omitted count is the rest.
func limitDDLEvents(events []model.DDLEvent, limit int) ([]model.DDLEvent, int) {
	if limit <= 0 || len(events) <= limit {
		return events, 0
	}
	return events[:limit], len(events) - limit
}

func convertDDLEvents(events []model.DDLEvent, mode SQLContextMode, serverVersion string, opts Options) []jsonDDLEvent {
	if events == nil {
		return []jsonDDLEvent{}
	}
	result := make([]jsonDDLEvent, len(events))
	for i, event := range events {
		path, pos := ddlTxnAnchor(event)
		item := jsonDDLEvent{
			BinlogPath:      event.BinlogPath,
			Timestamp:       opts.formatJSONTime(event.Timestamp),
			Schema:          event.Schema,
			Table:           event.Table,
			Operation:       event.Operation,
			Object:          event.Object,
			Statement:       ddlStatementForMode(event, mode),
			PositionStart:   event.PositionStart,
			PositionEnd:     event.PositionEnd,
			BinlogBytes:     event.BinlogBytes,
			GTID:            event.GTID,
			TxnStartFile:    path,
			TxnStartPos:     pos,
			ServerID:        event.ServerID,
			ThreadID:        event.ThreadID,
			MysqlbinlogStop: ddlMysqlbinlogStop(path, pos, serverVersion),
			StopGTID:        event.GTID,
		}
		if event.ActorUser != "" || event.ActorHost != "" {
			item.Actor = &jsonActor{User: event.ActorUser, Host: event.ActorHost}
		}
		if event.GTID == "" {
			item.GTIDNote = i18n.T("report.text.ddlGTIDUnavailable")
		}
		if item.MysqlbinlogStop != "" || item.StopGTID != "" {
			item.StopNote = i18n.T("report.text.ddlStopBefore")
		}
		result[i] = item
	}
	return result
}

func convertHotIntervals(intervals []model.MinuteBucket, opts Options) []jsonHotInterval {
	if intervals == nil {
		return []jsonHotInterval{}
	}
	result := make([]jsonHotInterval, len(intervals))
	for i, interval := range intervals {
		result[i] = jsonHotInterval{
			Minute:      opts.formatJSONTime(interval.Minute),
			TotalRows:   interval.TotalRows,
			TxnCount:    interval.TxnCount,
			EventCount:  interval.EventCount,
			BinlogBytes: interval.BinlogBytes,
			DDLCount:    interval.DDLCount,
			TableRows:   copyStringIntMap(interval.TableRows),
		}
	}
	return result
}

func convertFindings(findings []model.Finding, opts Options) []jsonFinding {
	if findings == nil {
		return []jsonFinding{}
	}
	result := make([]jsonFinding, len(findings))
	for i, finding := range findings {
		result[i] = jsonFinding{
			Kind:         finding.Kind,
			Severity:     finding.Severity,
			Message:      finding.Message,
			TxnKey:       finding.TxnKey,
			Minute:       opts.formatJSONTime(finding.Minute),
			EvidenceRefs: copyStringSlice(finding.EvidenceRefs),
		}
	}
	return result
}

func convertFileSegments(segments []model.FileSegment, opts Options) []jsonFileSegment {
	if segments == nil {
		return []jsonFileSegment{}
	}
	result := make([]jsonFileSegment, len(segments))
	for i, seg := range segments {
		result[i] = jsonFileSegment{
			StartTime:   opts.formatJSONTime(seg.StartTime),
			EndTime:     opts.formatJSONTime(seg.EndTime),
			BinlogBytes: seg.BinlogBytes,
			Rows:        seg.Rows,
			Events:      seg.Events,
		}
	}
	return result
}

func convertSummary(s model.WorkloadSummary, opts Options) jsonSummary {
	return jsonSummary{
		TotalTransactions:   s.TotalTransactions,
		PartialTransactions: s.PartialTransactions,
		UnknownTransactions: s.UnknownTransactions,
		TotalRows:           s.TotalRows,
		TotalEvents:         s.TotalEvents,
		StartTime:           opts.formatJSONTime(s.StartTime),
		EndTime:             opts.formatJSONTime(s.EndTime),
		Duration:            s.Duration.String(),
	}
}

func convertAlerts(alerts []model.Alert, opts Options) []jsonAlert {
	if alerts == nil {
		return []jsonAlert{}
	}
	result := make([]jsonAlert, len(alerts))
	for i, a := range alerts {
		result[i] = jsonAlert{
			Type:     a.Type,
			Severity: a.Severity,
			Message:  a.Message,
			TxnKey:   a.TxnKey,
			GTID:     a.GTID,
			Minute:   opts.formatJSONTime(a.Minute),
			Details:  copyStringAnyMap(a.Details, opts),
		}
	}
	return result
}

func convertSnapshot(snapshot *model.Snapshot, opts Options) *jsonSnapshot {
	if snapshot == nil {
		return nil
	}
	return &jsonSnapshot{
		Name:             snapshot.Name,
		Label:            snapshot.Label,
		CreatedAt:        opts.formatJSONTime(snapshot.CreatedAt),
		BinlogvizVersion: snapshot.BinlogvizVersion,
		InputMode:        snapshot.InputMode,
		Input:            convertSnapshotInput(snapshot.Input),
		Window:           convertSnapshotWindow(snapshot.Window, opts),
		Filters:          convertSnapshotFilters(snapshot.Filters),
	}
}

func convertSnapshotInput(input model.SnapshotInput) jsonSnapshotInput {
	return jsonSnapshotInput{
		Files:   copyStringSlice(input.Files),
		FromDir: input.FromDir,
		Prefix:  input.Prefix,
	}
}

func convertSnapshotWindow(window model.SnapshotWindow, opts Options) jsonSnapshotWindow {
	return jsonSnapshotWindow{
		StartTime: opts.formatJSONTime(window.StartTime),
		EndTime:   opts.formatJSONTime(window.EndTime),
	}
}

func convertSnapshotFilters(filters model.SnapshotFilters) jsonSnapshotFilters {
	return jsonSnapshotFilters{
		IncludeSchemas: copyStringSlice(filters.IncludeSchemas),
		ExcludeSchemas: copyStringSlice(filters.ExcludeSchemas),
		IncludeTables:  copyStringSlice(filters.IncludeTables),
		ExcludeTables:  copyStringSlice(filters.ExcludeTables),
		DML:            copyStringSlice(filters.IncludeDML),
	}
}

func copyStringSlice(values []string) []string {
	if values == nil {
		return []string{}
	}
	result := make([]string, len(values))
	copy(result, values)
	return result
}

func copyStringIntMap(m map[string]int) map[string]int {
	if m == nil {
		return nil
	}
	result := make(map[string]int, len(m))
	for k, v := range m {
		result[k] = v
	}
	return result
}

func copyStringAnyMap(m map[string]any, opts Options) map[string]any {
	if m == nil {
		return nil
	}
	result := make(map[string]any, len(m))
	for k, v := range m {
		result[k] = normalizeJSONTimeValue(v, opts)
	}
	return result
}

func normalizeJSONTimeValue(value any, opts Options) any {
	switch value := value.(type) {
	case time.Time:
		return opts.formatJSONTime(value)
	case map[string]any:
		return copyStringAnyMap(value, opts)
	case []any:
		result := make([]any, len(value))
		for i, item := range value {
			result[i] = normalizeJSONTimeValue(item, opts)
		}
		return result
	default:
		return value
	}
}

func (o Options) formatJSONTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return displaytz.RFC3339(t, o.Display)
}
