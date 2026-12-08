// Package analyzer incrementally builds report-ready projections without retaining all transactions.
package analyzer

import (
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"binlogviz/internal/model"
)

// ReportSnapshot holds a point-in-time view of aggregated report state.
type ReportSnapshot struct {
	Summary               model.WorkloadSummary
	Provenance            model.ReportProvenance
	SQLContextAvailable   bool
	Tables                []model.TableStats
	Transactions          []model.Transaction
	Threads               []model.ThreadStats
	ThreadsRankedBy       string
	Patterns              []model.PatternStats
	StatementFingerprints []model.StatementFingerprint
	FingerprintOverflow   int
	Minutes               []model.MinuteBucket
	Timeseries            model.Timeseries
	Diagnostics           model.Diagnostics
	Alerts                []model.Alert
	Warnings              int
	PatternDrilldowns     []model.PatternDrilldown
}

// ReportAggregator maintains bounded streaming state for report assembly.
type ReportAggregator struct {
	opts Options

	totalTransactions   int
	partialTransactions int
	unknownTransactions int
	totalRows           int
	totalEvents         int
	startTime           time.Time
	endTime             time.Time
	warnings            int
	sqlContextAvailable bool
	serverIDs           map[uint32]struct{}
	serverVersions      map[string]struct{}
	serverFlavors       map[string]struct{}
	lastServer          serverProvenance

	topTransactions     *topN[txnRank]
	incompleteEvidence  *topN[txnRank]
	largest             *topN[txnRank]
	longest             *topN[txnRank]
	widest              *topN[txnRank]
	largestBytes        *topN[txnRank]
	durations           durationTracker
	alertReferencedTxns map[string]model.Transaction
	minutes             []model.MinuteBucket
	alerts              []model.Alert
	ddlEvents           []model.DDLEvent
	fileCoverage        model.FileCoverage
	threads             threadAggregator
	patterns            map[uint64][]*model.PatternStats
	patternOrder        []*model.PatternStats
	patternRepTxns      map[string]*topN[txnRank]
	patternTables       []string
	tableNames          map[tableIdentity]string
	tableRows           map[string]int
	singleTableRows     reportCount
	singleOpRows        reportCount
	patternOps          []string
	fingerprints        map[string]*fingerprintGroup
	fingerprintOverflow int
	fingerprintOrder    []string
	txnSize             txnSizeTracker
	operationCounts     map[time.Time]*operationMinuteStats
	lastOperationMinute time.Time
	lastOperationStats  *operationMinuteStats
	ddlSyntax           ddlSyntax
	applyDelay          applyDelayTracker
	// minuteRows is set when per-table minute rows were spilled. Spike
	// detection and the top hot intervals read it instead of TableRows.
	minuteRows func(minute time.Time) map[string]int
}

type txnSizeTracker struct {
	ranges  [4]struct{ min, max int }
	buckets [4]model.TxnSizeBucket
}

func newTxnSizeTracker() txnSizeTracker {
	return txnSizeTracker{
		ranges: [4]struct{ min, max int }{
			{1, 9}, {10, 99}, {100, 999}, {1000, 0},
		},
		buckets: [4]model.TxnSizeBucket{
			{Label: "1-9"}, {Label: "10-99"}, {Label: "100-999"}, {Label: "1000+"},
		},
	}
}

func (t *txnSizeTracker) add(txn model.Transaction) {
	t.addValues(txn.TotalRows, txn.BinlogBytes)
}

func (t *txnSizeTracker) addValues(rows int, bytes int64) {
	for i, r := range t.ranges {
		if rows < r.min {
			continue
		}
		if r.max > 0 && rows > r.max {
			continue
		}
		t.buckets[i].TxnCount++
		t.buckets[i].Rows += rows
		t.buckets[i].BinlogBytes += bytes
		break
	}
}

type durationTracker struct {
	counts [4]int
}

var durationBuckets = [...]string{"<1s", "1s-10s", "10s-30s", ">=30s"}

// durationBucket indexes the bucket labels in ascending order.
func durationBucket(d time.Duration) int {
	switch {
	case d < time.Second:
		return 0
	case d < 10*time.Second:
		return 1
	case d < 30*time.Second:
		return 2
	default:
		return 3
	}
}

func (t *durationTracker) add(d time.Duration) {
	t.counts[durationBucket(d)]++
}

func (t durationTracker) snapshot() []model.DurationBucket {
	var out []model.DurationBucket
	for i, count := range t.counts {
		if count == 0 {
			continue
		}
		out = append(out, model.DurationBucket{Label: durationBuckets[i], TxnCount: count})
	}
	return out
}

func (t *txnSizeTracker) snapshot() model.TxnSizeSeriesSummary {
	nonEmpty := make([]model.TxnSizeBucket, 0, 4)
	for _, b := range t.buckets {
		if b.TxnCount > 0 {
			nonEmpty = append(nonEmpty, b)
		}
	}
	return model.TxnSizeSeriesSummary{Buckets: nonEmpty}
}

// NewReportAggregator creates a streaming report aggregator with the given options.
func NewReportAggregator(opts Options) *ReportAggregator {
	return &ReportAggregator{
		opts:                opts,
		patterns:            make(map[uint64][]*model.PatternStats),
		patternRepTxns:      make(map[string]*topN[txnRank]),
		tableNames:          make(map[tableIdentity]string),
		tableRows:           make(map[string]int),
		txnSize:             newTxnSizeTracker(),
		operationCounts:     make(map[time.Time]*operationMinuteStats),
		alertReferencedTxns: make(map[string]model.Transaction),
		serverIDs:           make(map[uint32]struct{}),
		serverVersions:      make(map[string]struct{}),
		serverFlavors:       make(map[string]struct{}),
	}
}

// ConsumeEvent updates aggregate counters from a normalized event.
func (a *ReportAggregator) ConsumeEvent(ev *model.NormalizedEvent) {
	if a == nil {
		return
	}
	a.totalEvents++
	if a.startTime.IsZero() || ev.Timestamp.Before(a.startTime) {
		a.startTime = ev.Timestamp
	}
	if a.endTime.IsZero() || ev.Timestamp.After(a.endTime) {
		a.endTime = ev.Timestamp
	}
	a.consumeProvenance(ev.ServerID, ev.ServerVersion, ev.ServerFlavor)
}

// ConsumeOperationEvent records operation-level counts for chart series.
func (a *ReportAggregator) ConsumeOperationEvent(ev *model.NormalizedEvent, minute time.Time) {
	if a == nil {
		return
	}
	_, _, isDDL := a.ddlSyntax.parse(ev)
	a.consumeOperationEvent(ev, minute, isDDL)
}

func (a *ReportAggregator) consumeOperationEvent(ev *model.NormalizedEvent, minute time.Time, isDDL bool) {
	stats := a.lastOperationStats
	if stats == nil || minute != a.lastOperationMinute {
		stats = a.operationCounts[minute]
		if stats == nil {
			stats = &operationMinuteStats{}
			a.operationCounts[minute] = stats
		}
		a.lastOperationMinute, a.lastOperationStats = minute, stats
	}
	switch ev.Operation {
	case "INSERT":
		stats.insertEvents++
	case "UPDATE":
		stats.updateEvents++
	case "DELETE":
		stats.deleteEvents++
	}
	if isDDL {
		stats.ddlEvents++
	}
}

// ConsumeTransaction ingests a materialized transaction into bounded report state.
func (a *ReportAggregator) ConsumeTransaction(txn model.Transaction, sources ...stmtSource) {
	a.consumeTransaction(txn, nil, sources)
}

func (a *ReportAggregator) consumeTransaction(txn model.Transaction, pending *txnDetails, sources []stmtSource) {
	if a == nil {
		return
	}
	var seq uint64
	if pending != nil {
		seq = pending.seq
		if pending.tables != nil {
			txn.Tables = a.borrowTableRows(pending.tables)
		}
		if pending.operations != nil {
			txn.Operations = pending.operations
		}
		if pending.query.SQL != "" || pending.rawSQL != nil {
			txn.QueryContext = &pending.query
		}
	}
	sid, gno := "", int64(0)
	if pending != nil {
		sid, gno = pending.gtidSID, pending.gtidGNO
	}
	a.applyDelay.add(txn, sid, gno, a.opts.TopTransactions)
	a.threads.add(txn)
	a.totalTransactions++
	a.totalRows += txn.TotalRows
	if txn.QueryContext != nil && (txn.QueryContext.SQL != "" || (pending != nil && pending.rawSQL != nil)) {
		a.sqlContextAvailable = true
	}
	a.consumeProvenance(txn.ServerID, txn.ServerVersion, txn.ServerFlavor)
	if txn.QueryContext != nil && txn.QueryContext.Truncated {
		a.warnings++
	}
	// Partial and unknown transactions count their rows in totalRows and in fingerprints.
	a.consumeFingerprints(&txn, sources)
	txn.RetainedStatements = nil
	if txn.EffectiveCompleteness() != model.TransactionComplete {
		a.consumeIncomplete(retainTransaction(txn, pending), seq)
		return
	}
	a.durations.add(txn.Duration)
	a.txnSize.add(txn)
	p := a.consumePattern(txn, pending)
	large := exceedsLargeTransaction(txn, a.opts)
	rank := txnRank{txn: txn, seq: seq}
	if large || a.acceptsTransaction(rank, p.PatternKey) {
		rank.txn = retainTransaction(txn, pending)
		a.recordRanked(rank, p.PatternKey)
		if large {
			a.recordLargeTransactionAlerts(rank.txn)
		}
	}
}

// borrowTableRows supplies the report's table names without allocating an owned map.
// The next transaction overwrites it, so every retained copy must clone it.
func (a *ReportAggregator) borrowTableRows(src map[tableIdentity]int) map[string]int {
	clear(a.tableRows)
	if len(src) == 0 {
		return nil
	}
	for id, rows := range src {
		name, ok := a.tableNames[id]
		if !ok {
			name = id.String()
			a.tableNames[id] = name
		}
		a.tableRows[name] = rows
	}
	return a.tableRows
}

// A borrowed one-key report map can be reused until a transaction is retained.
type reportCount struct {
	count singleCount[string]
	rows  map[string]int
}

func (r *reportCount) borrow(c singleCount[string]) map[string]int {
	if c != r.count {
		if r.rows == nil {
			r.rows = make(map[string]int, 1)
		} else if r.count.key != c.key {
			delete(r.rows, r.count.key)
		}
		r.rows[c.key] = c.rows
		r.count = c
	}
	return r.rows
}

func retainTransaction(txn model.Transaction, pending *txnDetails) model.Transaction {
	if pending != nil {
		ops := txn.Operations
		txn = pending.materialize(txn, maps.Clone(txn.Tables))
		if pending.operations == nil {
			txn.Operations = maps.Clone(ops)
			if txn.Operations == nil {
				txn.Operations = make(map[string]int)
			}
		}
	}
	return txn
}

func (a *ReportAggregator) consumeIncomplete(txn model.Transaction, seq uint64) {
	if txn.IsPartial() {
		a.partialTransactions++
	} else {
		a.unknownTransactions++
	}
	a.alerts = append(a.alerts, incompleteTransactionAlert(txn))
	a.alertReferencedTxns[txn.TxnKey] = txn
	addRanked(&a.incompleteEvidence, a.opts.TopTransactions, transactionSeqBetter, txnRank{txn: txn, seq: seq})
}

func (a *ReportAggregator) acceptsTransaction(rank txnRank, patternKey string) bool {
	return a.topTransactions.accepts(rank) || a.largest.accepts(rank) ||
		a.longest.accepts(rank) || a.widest.accepts(rank) ||
		a.largestBytes.accepts(rank) || a.patternRepTxns[patternKey].accepts(rank)
}

func (a *ReportAggregator) recordRanked(rank txnRank, patternKey string) {
	addRanked(&a.topTransactions, a.opts.TopTransactions, transactionRowsBetter, rank)
	addRanked(&a.largest, 5, transactionRowsBetter, rank)
	addRanked(&a.longest, 5, transactionDurationBetter, rank)
	addRanked(&a.widest, 5, transactionWidthBetter, rank)
	addRanked(&a.largestBytes, 3, transactionBytesBetter, rank)
	rep := a.patternRepTxns[patternKey]
	addRanked(&rep, maxRepresentativeTxns, transactionRowsBetter, rank)
	a.patternRepTxns[patternKey] = rep
}

func (a *ReportAggregator) recordLargeTransactionAlerts(txn model.Transaction) {
	alerts := DetectLargeTransactionAlerts([]model.Transaction{txn}, a.opts)
	a.alerts = append(a.alerts, alerts...)
	if len(alerts) != 0 && txn.TxnKey != "" {
		if _, exists := a.alertReferencedTxns[txn.TxnKey]; !exists {
			a.alertReferencedTxns[txn.TxnKey] = txn
		}
	}
}

func exceedsLargeTransaction(txn model.Transaction, opts Options) bool {
	return (opts.LargeTxnRows > 0 && txn.TotalRows > opts.LargeTxnRows) ||
		(opts.LargeTxnDuration > 0 && txn.Duration > opts.LargeTxnDuration)
}

func (a *Analyzer) recordCompletedTransactions(kept []int) error {
	if len(kept) == 0 {
		return nil
	}
	b := a.txnBuilder
	_, discardDetails := a.store.(noopDetailStore)
	var persisted []model.Transaction
	if !discardDetails {
		persisted = make([]model.Transaction, 0, len(kept))
	}
	for _, i := range kept {
		txn, d, counts := b.completed[i], &b.pending[i], b.pendingSingles[i]
		if id := counts.table.key; id.table != "" {
			name := b.qualifiedTable(id.schema, id.table)
			txn.Tables = a.reportAgg.singleTableRows.borrow(singleCount[string]{name, counts.table.rows})
		}
		if counts.op.key != "" {
			txn.Operations = a.reportAgg.singleOpRows.borrow(counts.op)
		}
		if discardDetails {
			a.reportAgg.consumeTransaction(txn, d, d.sources)
			continue
		}
		if d.tables != nil {
			txn.Tables = a.reportAgg.borrowTableRows(d.tables)
		}
		txn = retainTransaction(txn, d)
		materializeQuerySummary(&txn)
		persisted = append(persisted, txn)
		a.reportAgg.ConsumeTransaction(txn, d.sources...)
	}
	if discardDetails {
		return nil
	}
	return a.store.RecordTransactions(toPersistedTransactions(persisted))
}

func materializeQuerySummary(txn *model.Transaction) {
	if txn.QuerySummary == "" && txn.QueryContext != nil {
		txn.QuerySummary = model.FormatQuerySummary(txn.QueryContext.SQL, txn.QueryContext.OriginalBytes)
	}
}

func formatTransactionSummaries(transactions []model.Transaction) {
	for i := range transactions {
		materializeQuerySummary(&transactions[i])
	}
}

type serverProvenance struct {
	serverID      uint32
	serverVersion string
	serverFlavor  string
}

func (p serverProvenance) complete() bool {
	return p.serverID != 0 && p.serverVersion != "" && p.serverFlavor != ""
}

func (p *serverProvenance) fillServer(ev *model.NormalizedEvent) bool {
	if p.serverID == 0 {
		p.serverID = ev.ServerID
	}
	if p.serverVersion == "" {
		p.serverVersion = ev.ServerVersion
	}
	if p.serverFlavor == "" {
		p.serverFlavor = ev.ServerFlavor
	}
	return p.complete()
}

func (a *ReportAggregator) consumeProvenance(serverID uint32, serverVersion, serverFlavor string) {
	p := serverProvenance{serverID, serverVersion, serverFlavor}
	if p == a.lastServer {
		return
	}
	a.lastServer = p
	if serverID != 0 {
		a.serverIDs[serverID] = struct{}{}
	}
	if serverVersion != "" {
		a.serverVersions[serverVersion] = struct{}{}
	}
	if serverFlavor != "" {
		a.serverFlavors[serverFlavor] = struct{}{}
	}
}

// hotIntervals is the busiest minutes. When per-table rows were spilled,
// only these copies are filled, not every minute.
func hotIntervals(minutes []model.MinuteBucket, lookup func(time.Time) map[string]int) []model.MinuteBucket {
	hot := SelectHotIntervals(minutes, 5)
	if lookup == nil {
		return hot
	}
	for i := range hot {
		if len(hot[i].TableRows) == 0 {
			hot[i].TableRows = lookup(hot[i].Minute)
		}
	}
	return hot
}

// ConsumeMinuteBucket appends a minute bucket to the aggregation state.
func (a *ReportAggregator) ConsumeMinuteBucket(bucket model.MinuteBucket) {
	if a == nil {
		return
	}
	a.minutes = append(a.minutes, bucket)
}

// ConsumeDDLEvents appends DDL events to the aggregation state.
func (a *ReportAggregator) ConsumeDDLEvents(events []model.DDLEvent) {
	if a == nil || len(events) == 0 {
		return
	}
	a.ddlEvents = append(a.ddlEvents, events...)
}

// SetFileCoverage stores file coverage information.
func (a *ReportAggregator) SetFileCoverage(coverage model.FileCoverage) {
	if a == nil {
		return
	}
	a.fileCoverage = coverage
}

// Err reports state the aggregator could not read back (spilled apply-delay
// values). Check it after Snapshot.
func (a *ReportAggregator) Err() error {
	if a == nil {
		return nil
	}
	return a.applyDelay.err()
}

// Close releases the apply-delay spill file, if one was created.
func (a *ReportAggregator) Close() {
	if a == nil {
		return
	}
	a.applyDelay.close()
}

// Snapshot returns a point-in-time view of all aggregated report state.
func (a *ReportAggregator) Snapshot() ReportSnapshot {
	if a == nil {
		return ReportSnapshot{}
	}
	minutes := append([]model.MinuteBucket(nil), a.minutes...)
	sort.Slice(minutes, func(i, j int) bool { return minutes[i].Minute.Before(minutes[j].Minute) })
	patterns := a.snapshotPatterns()
	fingerprints := a.snapshotFingerprints()
	threads, threadsRankedBy := a.threads.snapshot()
	alerts := append([]model.Alert(nil), a.alerts...)
	alerts = append(alerts, detectSpikeAlerts(minutes, a.opts, a.minuteRows)...)

	summary := model.WorkloadSummary{
		TotalTransactions:   a.totalTransactions,
		PartialTransactions: a.partialTransactions,
		UnknownTransactions: a.unknownTransactions,
		TotalRows:           a.totalRows,
		TotalEvents:         a.totalEvents,
		StartTime:           a.startTime,
		EndTime:             a.endTime,
	}
	if !summary.StartTime.IsZero() && !summary.EndTime.IsZero() {
		summary.Duration = summary.EndTime.Sub(summary.StartTime)
	}

	// Merge largest + alert-referenced transactions into a single evidence pool.
	evidenceTxns := mergeEvidenceTransactions(rankedTransactions(a.largest), a.alertReferencedTxns)
	drilldownTxns := mergeEvidenceTransactions(evidenceTxns, flattenPatternRepTxns(a.patternRepTxns))
	formatTransactionSummaries(drilldownTxns)
	fileSegments := BuildFileSegments(minutes, 5)
	var countedEventBytes int64
	for _, minute := range minutes {
		countedEventBytes += minute.BinlogBytes
	}

	diagnostics := model.Diagnostics{
		FileCoverage:            a.fileCoverage,
		CountedEventBytes:       countedEventBytes,
		DDLEvents:               append([]model.DDLEvent(nil), a.ddlEvents...),
		LargestTransactions:     rankedTransactions(a.largest),
		LongestTransactions:     rankedTransactions(a.longest),
		WidestTransactions:      rankedTransactions(a.widest),
		LargestByteTransactions: rankedTransactions(a.largestBytes),
		DurationBuckets:         a.durations.snapshot(),
		FileSegments:            fileSegments,
		HotIntervals:            hotIntervals(minutes, a.minuteRows),
		Findings:                BuildFindingsFromAlerts(alerts, minutes, evidenceTxns, a.ddlEvents),
		ApplyDelay:              a.applyDelay.snapshot(),
	}

	formatTransactionSummaries(diagnostics.LargestTransactions)
	formatTransactionSummaries(diagnostics.LongestTransactions)
	formatTransactionSummaries(diagnostics.WidestTransactions)
	formatTransactionSummaries(diagnostics.LargestByteTransactions)

	operationCounts := make(map[time.Time]operationMinuteStats, len(a.operationCounts))
	for minute, stats := range a.operationCounts {
		operationCounts[minute] = *stats
	}
	series := BuildTimeseries(TimeseriesBuildInput{Minutes: minutes, OperationCounts: operationCounts})
	series.TxnSizeSeriesSummary = a.txnSize.snapshot()

	transactions := rankedTransactions(a.topTransactions)
	incomplete := rankedTransactions(a.incompleteEvidence)
	if a.opts.TopTransactions == 0 {
		transactions = append(transactions, incomplete...)
	} else if remaining := a.opts.TopTransactions - len(transactions); remaining > 0 {
		if remaining > len(incomplete) {
			remaining = len(incomplete)
		}
		transactions = append(transactions, incomplete[:remaining]...)
	}
	formatTransactionSummaries(transactions)
	return ReportSnapshot{
		Summary:               summary,
		Provenance:            a.snapshotProvenance(),
		SQLContextAvailable:   a.sqlContextAvailable,
		Transactions:          transactions,
		Threads:               threads,
		ThreadsRankedBy:       threadsRankedBy,
		Patterns:              patterns,
		StatementFingerprints: fingerprints,
		FingerprintOverflow:   a.fingerprintOverflow,
		Minutes:               minutes,
		Timeseries:            series,
		Diagnostics:           diagnostics,
		Alerts:                alerts,
		Warnings:              a.warnings,
		PatternDrilldowns:     BuildPatternDrilldowns(patterns, minutes, drilldownTxns, alerts),
	}
}

func (a *ReportAggregator) snapshotProvenance() model.ReportProvenance {
	provenance := model.ReportProvenance{
		ServerIDs:      make([]uint32, 0, len(a.serverIDs)),
		ServerVersions: make([]string, 0, len(a.serverVersions)),
		ServerFlavors:  make([]string, 0, len(a.serverFlavors)),
		MixedProducers: len(a.serverIDs) > 1 || len(a.serverVersions) > 1 || len(a.serverFlavors) > 1,
	}
	for id := range a.serverIDs {
		provenance.ServerIDs = append(provenance.ServerIDs, id)
	}
	for version := range a.serverVersions {
		provenance.ServerVersions = append(provenance.ServerVersions, version)
	}
	for flavor := range a.serverFlavors {
		provenance.ServerFlavors = append(provenance.ServerFlavors, flavor)
	}
	sort.Slice(provenance.ServerIDs, func(i, j int) bool { return provenance.ServerIDs[i] < provenance.ServerIDs[j] })
	sort.Strings(provenance.ServerVersions)
	sort.Strings(provenance.ServerFlavors)
	return provenance
}

func incompleteTransactionAlert(txn model.Transaction) model.Alert {
	status := txn.EffectiveCompleteness()
	alertType := "unknown_transaction"
	if txn.IsPartial() {
		alertType = "partial_transaction"
	}
	return model.Alert{
		Type:     alertType,
		Severity: "warning",
		Message:  "Transaction " + txn.TxnKey + " has " + string(status) + " evidence; whole-transaction conclusions are suppressed",
		TxnKey:   txn.TxnKey,
		GTID:     txn.GTID,
		Details: map[string]any{
			"completeness": status,
			"retained_span": map[string]any{
				"binlog_file_start": txn.BinlogPathStart,
				"binlog_file_end":   txn.BinlogPathEnd,
				"pos_start":         txn.PositionStart,
				"pos_end":           txn.PositionEnd,
			},
			"replay_available": txn.FullReplayAvailable(),
		},
	}
}

func flattenPatternRepTxns(byPattern map[string]*topN[txnRank]) map[string]model.Transaction {
	if len(byPattern) == 0 {
		return nil
	}
	out := make(map[string]model.Transaction)
	for _, txns := range byPattern {
		for _, item := range txns.sorted() {
			if item.txn.TxnKey != "" {
				out[item.txn.TxnKey] = item.txn
			}
		}
	}
	return out
}

func cloneMapEnsureNonNil(src map[string]int) map[string]int {
	if len(src) == 0 {
		return make(map[string]int)
	}
	dst := make(map[string]int, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func (a *ReportAggregator) patternFor(txn model.Transaction) *model.PatternStats {
	a.patternTables = sortPatternNames(a.patternTables, txn.Tables)
	a.patternOps = sortPatternNames(a.patternOps, txn.Operations)
	shape := rowsPerEventBucket(txn.TotalRows, txn.EventCount)
	var buf [4096]byte
	key := append(buf[:0], "tables="...)
	key = appendPatternNames(key, a.patternTables)
	key = append(key, "|ops="...)
	key = appendPatternNames(key, a.patternOps)
	key = append(key, "|shape="...)
	key = append(key, shape...)
	hash := fpHash(key)
	for _, p := range a.patterns[hash] {
		if p.PatternKey == string(key) {
			return p
		}
	}
	patternKey, label := patternIdentity(txn)
	p := &model.PatternStats{
		PatternKey: patternKey,
		Label:      label,
		Tables:     make(map[string]int),
		Operations: make(map[string]int),
	}
	a.patterns[hash] = append(a.patterns[hash], p)
	a.patternOrder = append(a.patternOrder, p)
	return p
}

func sortPatternNames(names []string, values map[string]int) []string {
	clear(names)
	names = names[:0]
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func appendPatternNames(dst []byte, names []string) []byte {
	for i, name := range names {
		if i > 0 {
			dst = append(dst, '+')
		}
		dst = append(dst, name...)
	}
	return dst
}

func (a *ReportAggregator) consumePattern(txn model.Transaction, pending *txnDetails) *model.PatternStats {
	p := a.patternFor(txn)
	p.TotalRows += txn.TotalRows
	p.TxnCount++
	p.EventCount += txn.EventCount
	for k, v := range txn.Tables {
		p.Tables[k] += v
	}
	for k, v := range txn.Operations {
		p.Operations[k] += v
	}
	if p.SampleQuerySummary == "" {
		if txn.QueryContext == nil || txn.QueryContext.SQL == "" {
			if pending != nil {
				txn.QueryContext = pending.queryContext()
			}
		}
		materializeQuerySummary(&txn)
		if strings.TrimSpace(txn.QuerySummary) != "" {
			p.SampleQuerySummary = txn.QuerySummary
		}
	}
	return p
}

func (a *ReportAggregator) snapshotPatterns() []model.PatternStats {
	if len(a.patternOrder) == 0 {
		return []model.PatternStats{}
	}
	out := make([]model.PatternStats, 0, len(a.patternOrder))
	for _, p := range a.patternOrder {
		if p.TxnCount == 0 {
			continue
		}
		cp := *p
		cp.Tables = cloneMapEnsureNonNil(p.Tables)
		cp.Operations = cloneMapEnsureNonNil(p.Operations)
		cp.AvgRowsPerTxn = float64(cp.TotalRows) / float64(cp.TxnCount)
		if a.totalTransactions > 0 {
			cp.ShareOfTransactions = float64(cp.TxnCount) / float64(a.totalTransactions)
		}
		if a.totalRows > 0 {
			cp.ShareOfRows = float64(cp.TotalRows) / float64(a.totalRows)
		}
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].TotalRows != out[j].TotalRows {
			return out[i].TotalRows > out[j].TotalRows
		}
		if out[i].TxnCount != out[j].TxnCount {
			return out[i].TxnCount > out[j].TxnCount
		}
		return out[i].PatternKey < out[j].PatternKey
	})
	return out
}
