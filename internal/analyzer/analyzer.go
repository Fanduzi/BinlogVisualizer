// Package analyzer orchestrates incremental binlog analysis over normalized events.
package analyzer

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"binlogviz/internal/detailstore"
	"binlogviz/internal/model"
)

// Analyzer orchestrates the complete binlog analysis pipeline.
// It consumes normalized events and produces a complete analysis result.
type Analyzer struct {
	opts   Options
	store  detailStore
	filter *EventFilter

	// Sub-aggregators
	txnBuilder *TransactionBuilder
	tableAgg   *TableAggregator
	hotRows    *hotRowAggregator
	minuteAgg  *MinuteAggregator
	activity   *activityStore
	ddlAgg     *DDLAggregator
	reportAgg  *ReportAggregator

	// Event tracking
	eventCount int
	startTime  time.Time
	endTime    time.Time

	// Lifecycle state
	finalized bool
	result    *model.AnalysisResult
	err       error
	selection model.AnalysisSelection

	// gtidGroups is the GTID selector decision for the open group and for a
	// group the current event closed, by transaction key. A group's GTID is
	// fixed by its GTID event, which opens it, so the decision is known before
	// any of its retained events arrive and they stream straight through
	// (docs/engineering/gtid-filter-streaming.md). Entries leave at drain.
	gtidGroups      map[string]*gtidGroup
	inputGTIDFlavor string
	matchedGTIDs    *matchedGTIDSet

	// threadGroups is the --thread-id decision per transaction key, same
	// lifecycle as gtidGroups. Unlike a GTID the id can arrive late — only
	// QUERY events carry one — so a group may hold its GTID-class events
	// until attribution lands or proves absent (ADR 0027, groupselect.go).
	threadGroups map[string]*threadGroup
	threadIDSet  map[uint32]struct{}
}

// New creates a new Analyzer with the given options.
func New(opts Options) *Analyzer {
	a := &Analyzer{opts: opts}
	if opts.DetailStoreMode == DetailStoreDuckDB {
		a.store = newInMemoryStore()
	} else {
		a.store = noopDetailStore{}
	}
	a.reset()
	return a
}

// NewWithStore creates a new Analyzer backed by a caller-managed store.
func NewWithStore(opts Options, store *detailstore.DuckDBStore) *Analyzer {
	opts.DetailStoreMode = DetailStoreDuckDB
	a := &Analyzer{
		opts:  opts,
		store: store,
	}
	a.reset()
	return a
}

// Analyze processes a slice of normalized events and returns the complete analysis result.
// It is a thin wrapper around the streaming Consume/Finalize API.
func (a *Analyzer) Analyze(events []model.NormalizedEvent) (*model.AnalysisResult, error) {
	a.reset()

	for _, ev := range events {
		if err := a.Consume(ev); err != nil {
			return nil, err
		}
	}

	return a.Finalize()
}

// NoteIgnoredQuery records a dropped session-prefix QUERY on the open group.
// It does not close the group and does not count the event.
func (a *Analyzer) NoteIgnoredQuery() {
	if a == nil || a.err != nil || a.finalized || a.txnBuilder == nil {
		return
	}
	a.txnBuilder.NoteIgnoredQuery()
}

// Consume processes a single normalized event through the analyzer's streaming pipeline.
// Events outside the configured time window are observed only for transaction boundaries.
// Once an error is returned, the analyzer remains failed and future Consume/Finalize calls return that error.
func (a *Analyzer) Consume(ev model.NormalizedEvent) error {
	return a.ConsumePtr(&ev)
}

// ConsumePtr is Consume for a caller that owns one event and finishes with it
// before the next one arrives: the analyzer keeps no reference after the call.
func (a *Analyzer) ConsumePtr(ev *model.NormalizedEvent) error {
	if a.err != nil {
		return a.err
	}
	if a.finalized {
		return errors.New("analyzer already finalized")
	}
	relation, err := a.eventWindowRelation(ev)
	if err != nil {
		a.err = err
		return err
	}
	if err := a.consume(ev, relation); err != nil {
		a.err = err
		return err
	}
	return nil
}

// Finalize flushes any in-flight state and assembles the final analysis result.
// It is idempotent after a successful finalize.
func (a *Analyzer) Finalize() (*model.AnalysisResult, error) {
	if a.err != nil {
		return nil, a.err
	}
	if a.finalized {
		return a.result, nil
	}

	if err := a.flushTransactions(); err != nil {
		a.err = err
		return nil, err
	}
	if a.opts.HasGTIDSelectors() && a.inputGTIDFlavor == "" {
		a.err = fmt.Errorf("cannot resolve GTID flavor from input")
		return nil, a.err
	}
	inline := true
	if a.activity != nil {
		inline = a.activity.inline()
		if err := a.activity.Err(); err != nil {
			a.err = err
			return nil, err
		}
		a.minuteAgg.includeRows = inline
		a.tableAgg.fillActivity = inline
		if !inline {
			a.reportAgg.minuteRows = a.activity.TableRows
		}
	}
	buckets := a.minuteAgg.DrainAll()
	if a.activity != nil {
		if err := a.activity.Err(); err != nil {
			a.err = err
			return nil, err
		}
	}
	if err := a.persistMinuteBuckets(buckets); err != nil {
		a.err = err
		return nil, err
	}
	if err := a.store.Flush(); err != nil {
		a.err = err
		return nil, err
	}

	a.reportAgg.ConsumeDDLEvents(a.ddlAgg.Snapshot())

	a.result, a.err = a.assembleResult()
	a.reportAgg.Close()
	if a.err != nil {
		return nil, a.err
	}
	if a.activity != nil {
		if inline && a.result.MinuteTables == nil {
			a.activity.Close()
		} else if !inline {
			a.result.MinuteTables = a.activity
		}
	}
	a.finalized = true
	return a.result, nil
}

func (a *Analyzer) flushTransactions() error {
	if err := a.txnBuilder.inFlightUnclassifiedError(); err != nil {
		return err
	}
	a.txnBuilder.Flush()
	return a.persistCompletedTransactions()
}

func (a *Analyzer) windowRelation(ts time.Time) windowRelation {
	// Check start boundary (inclusive)
	if a.opts.Start != nil && ts.Before(*a.opts.Start) {
		return beforeWindow
	}
	// Check end boundary (inclusive)
	if a.opts.End != nil && ts.After(*a.opts.End) {
		return afterWindow
	}
	return insideWindow
}

func (a *Analyzer) eventWindowRelation(ev *model.NormalizedEvent) (windowRelation, error) {
	relation := a.windowRelation(ev.Timestamp)
	before := relation == beforeWindow
	after := relation == afterWindow
	if a.opts.HasPositionSelectors() {
		if a.opts.StartPosition != nil && *a.opts.StartPosition < 4 {
			return insideWindow, fmt.Errorf("start position %d is before the first binlog event boundary", *a.opts.StartPosition)
		}
		if a.opts.StopPosition != nil && *a.opts.StopPosition < 4 {
			return insideWindow, fmt.Errorf("stop position %d is before the first binlog event boundary", *a.opts.StopPosition)
		}
		if a.opts.StartPosition != nil && a.opts.StopPosition != nil && *a.opts.StopPosition <= *a.opts.StartPosition {
			return insideWindow, fmt.Errorf("stop position %d must be greater than start position %d", *a.opts.StopPosition, *a.opts.StartPosition)
		}
		if ev.PositionStart <= 0 || ev.PositionEnd <= ev.PositionStart {
			return insideWindow, fmt.Errorf("position selection requires exact event offsets, got [%d,%d)", ev.PositionStart, ev.PositionEnd)
		}
		if a.opts.StartPosition != nil && ev.PositionStart < *a.opts.StartPosition {
			before = true
		}
		if a.opts.StopPosition != nil && ev.PositionStart >= *a.opts.StopPosition {
			after = true
		}
	}
	switch {
	case before && after:
		return outsideBoth, nil
	case before:
		return beforeWindow, nil
	case after:
		return afterWindow, nil
	default:
		return insideWindow, nil
	}
}

func (a *Analyzer) observeGTIDFlavor(ev *model.NormalizedEvent) error {
	if !a.opts.HasGTIDSelectors() {
		return nil
	}
	flavor := strings.ToLower(strings.TrimSpace(ev.ServerFlavor))
	if flavor != "" && flavor != "mysql" && flavor != "mariadb" {
		return fmt.Errorf("unsupported input GTID flavor %q", ev.ServerFlavor)
	}
	if ev.GTID != "" {
		gtidFlavor, err := transactionGTIDFlavor(ev.GTID)
		if err != nil {
			return err
		}
		if flavor != "" && flavor != gtidFlavor {
			return fmt.Errorf("input flavor %s conflicts with GTID %q", flavor, ev.GTID)
		}
		flavor = gtidFlavor
	}
	if flavor == "" {
		return nil
	}
	if flavor != a.opts.GTIDSelector.Flavor() {
		return fmt.Errorf("GTID selector flavor %s conflicts with input flavor %s", a.opts.GTIDSelector.Flavor(), flavor)
	}
	if a.inputGTIDFlavor != "" && a.inputGTIDFlavor != flavor {
		return fmt.Errorf("mixed input GTID flavors: %s and %s", a.inputGTIDFlavor, flavor)
	}
	a.inputGTIDFlavor = flavor
	return nil
}

// consume passes a single event to all sub-aggregators.
// If TransactionBuilder returns an error (e.g., boundary violation),
// fan-out to other aggregators is stopped to prevent inconsistent state.
func (a *Analyzer) consume(ev *model.NormalizedEvent, relation windowRelation) error {
	a.materializeRawQuery(ev)
	a.ddlAgg.syntax.enrich(ev)
	if a.opts.EventSink != nil {
		a.observeSink(*ev)
	}
	if err := a.observeGTIDFlavor(ev); err != nil {
		return err
	}
	if relation == insideWindow && a.opts.HasObjectFilters() && a.rejectsWorkload(ev) {
		a.noteSinkSkipped(*ev)
		a.txnBuilder.clearCurrentQueryContext()
		if ev.EventType == "DDL" {
			if err := a.txnBuilder.consumeWindowed(ev, relation); err != nil {
				return err
			}
			if err := a.noteFilteredDDL(*ev); err != nil {
				return err
			}
			return a.persistCompletedTransactions()
		}
		return nil
	}
	if relation == insideWindow && ev.EventType == "ROWS" && !a.filter.AllowOperation(ev.Operation) {
		a.noteSinkSkipped(*ev)
		a.txnBuilder.clearCurrentQueryContext()
		return nil
	}

	// TransactionBuilder is the source of truth for transaction boundaries.
	// If it returns an error, stop processing to avoid inconsistent state.
	if err := a.txnBuilder.consumeWindowed(ev, relation); err != nil {
		return err
	}
	a.withDDLHold(ev)
	// The transaction builder already copied the bounded images it keeps.
	// Drop them here so GTID buffering and later aggregators do not retain cell values.
	ev.RowImages = nil
	a.withCurrentTxnKey(ev)
	a.withTxnLocation(ev)
	if a.opts.HasGTIDSelectors() || a.opts.HasThreadIDSelector() {
		if relation != insideWindow || ev.TxnKey == "" {
			if a.opts.HasThreadIDSelector() && ev.TxnKey != "" {
				if err := a.resolvePendingThreadGroup(ev.TxnKey); err != nil {
					return err
				}
			}
			return a.persistCompletedTransactions()
		}
		// An event of a group it just closed (XID, COMMIT, a GTID-started
		// DDL) is aggregated before that group drains; an event of the open
		// group after any group this event closed. That is the order the
		// old per-group buffer replayed them in.
		if ev.TxnKey != a.txnBuilder.CurrentTxnKey() {
			if err := a.retainSelectedGroupEvent(ev); err != nil {
				return err
			}
			return a.persistCompletedTransactions()
		}
		if err := a.persistCompletedTransactions(); err != nil {
			return err
		}
		return a.retainSelectedGroupEvent(ev)
	}
	if relation != insideWindow {
		return a.persistCompletedTransactions()
	}
	a.aggregateRetainedEventAt(ev, truncateToMinute(ev.Timestamp))
	return a.persistCompletedTransactions()
}

// noteFilteredDDL hands the planner an in-range DDL that the table or schema
// filter left out of the report. The filter judges a DDL by its first name
// only; the planner reads every name (ADR 0015). Under group selectors the
// DDL waits for its group's match, like a retained event.
func (a *Analyzer) noteFilteredDDL(ev model.NormalizedEvent) error {
	sink, ok := a.opts.EventSink.(FilteredDDLSink)
	if !ok {
		return nil
	}
	a.withDDLHold(&ev)
	ev.RowImages = nil
	a.withCurrentTxnKey(&ev)
	if a.opts.HasGTIDSelectors() {
		if group := a.gtidGroupFor(ev.TxnKey); group == nil || !group.matched {
			return nil
		}
	}
	if a.opts.HasThreadIDSelector() {
		selected, err := a.threadSelectedDiverted(ev.TxnKey)
		if err != nil || !selected {
			return err
		}
	}
	sink.NoteFilteredDDL(ev)
	return nil
}

func (a *Analyzer) aggregateRetainedEvent(ev *model.NormalizedEvent) error {
	a.aggregateRetainedEventAt(ev, truncateToMinute(ev.Timestamp))
	return nil
}

func (a *Analyzer) aggregateRetainedEventAt(ev *model.NormalizedEvent, minute time.Time) {
	if a.opts.EventSink != nil {
		a.noteSinkRetained(*ev)
	}
	a.recordEffectivePosition(ev)
	stmt, d, isDDL := a.ddlAgg.syntax.parse(ev)
	isWorkload := ev.EventType == "ROWS" || ev.EventType == "DDL"
	if isDDL && (ev.EventType == "QUERY" || ev.EventType == "ROWS_QUERY") {
		isWorkload = true
		if a.opts.HasObjectFilters() {
			copy := *ev
			applyDDLIdentity(&copy, stmt)
			ev = &copy
		}
	}

	// Track event count and time bounds only after transaction state accepted the event.
	a.eventCount++
	if a.startTime.IsZero() || ev.Timestamp.Before(a.startTime) {
		a.startTime = ev.Timestamp
	}
	if a.endTime.IsZero() || ev.Timestamp.After(a.endTime) {
		a.endTime = ev.Timestamp
	}

	// Only fan out to other aggregators if transaction processing succeeded.
	// A DML kind filter counts workload events only, matching an object filter:
	// boundaries of a dropped INSERT group are not summary events or bytes.
	if a.filter.Allow(ev.Schema, ev.Table) && (!a.opts.HasDMLFilter() || isWorkload) {
		a.reportAgg.consumeOperationEvent(ev, minute, isDDL)
		drops := ddlDropTargets(ev, stmt, d, isDDL)
		if isDDL {
			a.ddlAgg.consume(ev, stmt, d, drops)
		}
		txnSeq := a.txnBuilder.lastEventTxnSeq
		if txnSeq == 0 && a.txnBuilder.current != nil {
			txnSeq = a.txnBuilder.current.seq
		}
		a.tableAgg.consume(ev, minute, drops, eventTxnIdentity(ev.TxnKey, []uint64{txnSeq}))
		a.hotRows.Consume(ev, txnSeq)
		a.minuteAgg.Consume(ev, minute, txnSeq)
	}
	if (!a.opts.HasObjectFilters() && !a.opts.HasDMLFilter()) || isWorkload {
		a.reportAgg.ConsumeEvent(ev)
	}

	// The minute map is the bucket. Event timestamps are not a high-water
	// mark: a transaction can carry its start time after later commits are
	// already in the stream. Draining here would drop that minute and the
	// late events would open a second one. Finalize drains the map once.
}

func (a *Analyzer) withDDLHold(ev *model.NormalizedEvent) {
	gtid, path, pos, ok := a.txnBuilder.takeDDLHold()
	if !ok {
		return
	}
	ev.HoldingGTID = gtid
	ev.HoldingStartPath = path
	ev.HoldingStartPos = pos
}

func (a *Analyzer) withTxnLocation(ev *model.NormalizedEvent) {
	b := a.txnBuilder
	gtid, path, pos := b.touchLocation()
	ev.TxnGTID, ev.TxnStartPath, ev.TxnStartPos = gtid, path, pos
	if b.current != nil {
		ev.TxnGTIDSID, ev.TxnGTIDGNO = b.current.gtidSID, b.current.gtidGNO
	}
}

// withCurrentTxnKey names the transaction for the consumers that key their own
// state by it: the group selectors and the planner sinks. The other aggregators
// count transactions by sequence, so an unselected stream formats no key.
func (a *Analyzer) withCurrentTxnKey(ev *model.NormalizedEvent) {
	if ev.TxnKey != "" || !a.needsTxnKeys() {
		return
	}
	if txnKey := a.txnBuilder.LastEventTxnKey(); txnKey != "" {
		ev.TxnKey = txnKey
	} else if txnKey := a.txnBuilder.CurrentTxnKey(); txnKey != "" {
		ev.TxnKey = txnKey
	}
}

func (a *Analyzer) needsTxnKeys() bool {
	return a.opts.HasGTIDSelectors() || a.opts.HasThreadIDSelector() || a.opts.EventSink != nil
}

// reset clears all internal state for a fresh analysis run.
func (a *Analyzer) reset() {
	if a.activity != nil && (a.result == nil || a.result.MinuteTables != a.activity) {
		a.activity.Close()
	}
	a.err = nil
	a.txnBuilder = NewTransactionBuilder()
	a.txnBuilder.streaming = true
	a.txnBuilder.groupKeys = a.opts.HasGTIDSelectors() || a.opts.HasThreadIDSelector()
	a.txnBuilder.materializeGTIDs = a.opts.HasGTIDSelectors() || a.opts.EventSink != nil
	a.activity = newActivityStore()
	a.tableAgg = NewTableAggregator()
	a.tableAgg.series = a.activity
	a.hotRows = newHotRowAggregator(HotRowTrackLimit)
	a.minuteAgg = NewMinuteAggregator()
	a.minuteAgg.series = a.activity
	a.ddlAgg = NewDDLAggregator()
	a.reportAgg.Close()
	a.reportAgg = NewReportAggregator(a.opts)
	a.filter = NewEventFilter(a.opts)
	a.eventCount = 0
	a.startTime = time.Time{}
	a.endTime = time.Time{}
	a.finalized = false
	a.result = nil
	a.selection = model.AnalysisSelection{
		RequestedStartPosition: cloneInt64(a.opts.StartPosition),
		RequestedStopPosition:  cloneInt64(a.opts.StopPosition),
	}
	if a.opts.HasGTIDSelectors() {
		a.selection.IncludeGTIDs = a.opts.GTIDSelector.Include()
		a.selection.ExcludeGTIDs = a.opts.GTIDSelector.Exclude()
	}
	if a.opts.HasThreadIDSelector() {
		a.selection.ThreadIDs = append([]uint32(nil), a.opts.ThreadIDs...)
	}
	a.gtidGroups = make(map[string]*gtidGroup)
	a.threadIDSet = make(map[uint32]struct{}, len(a.opts.ThreadIDs))
	for _, id := range a.opts.ThreadIDs {
		a.threadIDSet[id] = struct{}{}
	}
	a.threadGroups = make(map[string]*threadGroup)
	a.inputGTIDFlavor = ""
	a.matchedGTIDs = newMatchedGTIDSet()
	if a.store != nil {
		a.err = a.store.Reset()
	}
}

// assembleResult builds the final AnalysisResult from the streaming report aggregator snapshot.
func (a *Analyzer) assembleResult() (*model.AnalysisResult, error) {
	snap := a.reportAgg.Snapshot()
	if err := a.reportAgg.Err(); err != nil {
		return nil, err
	}

	topTransactions := snap.Transactions
	if err := a.attachTopTransactionSQL(topTransactions); err != nil {
		return nil, err
	}

	scope := &model.SnapshotFilters{
		IncludeSchemas: append([]string(nil), a.opts.IncludeSchemas...),
		ExcludeSchemas: append([]string(nil), a.opts.ExcludeSchemas...),
		IncludeTables:  append([]string(nil), a.opts.IncludeTables...),
		ExcludeTables:  append([]string(nil), a.opts.ExcludeTables...),
		IncludeDML:     append([]string(nil), a.opts.IncludeDML...),
	}
	result := &model.AnalysisResult{
		WorkloadID:            a.opts.WorkloadID,
		Scope:                 scope,
		Summary:               snap.Summary,
		Provenance:            snap.Provenance,
		SQLContextAvailable:   snap.SQLContextAvailable,
		Timeseries:            snap.Timeseries,
		Tables:                a.tableAgg.Snapshot(),
		Threads:               snap.Threads,
		ThreadsRankedBy:       snap.ThreadsRankedBy,
		HotRows:               a.hotRows.Snapshot(),
		Transactions:          topTransactions,
		Patterns:              snap.Patterns,
		StatementFingerprints: snap.StatementFingerprints,
		FingerprintOverflow:   snap.FingerprintOverflow,
		Minutes:               snap.Minutes,
		Diagnostics:           snap.Diagnostics,
		Alerts:                snap.Alerts,
		Warnings:              snap.Warnings,
		PatternDrilldowns:     snap.PatternDrilldowns,
	}
	if a.opts.HasPositionSelectors() || a.opts.HasGTIDSelectors() || a.opts.HasThreadIDSelector() {
		a.selection.ResolvedGTIDFlavor = a.inputGTIDFlavor
		a.selection.MatchedGTIDSet = a.matchedGTIDs.strings()
		if a.opts.HasGTIDSelectors() {
			count := a.matchedGTIDs.count
			a.selection.MatchedTransactions = &count
		}
		selection := a.selection
		result.Selection = &selection
	}
	if err := a.activity.Err(); err != nil {
		return nil, err
	}
	result.Diagnostics.OpenExplicitGroups = a.txnBuilder.OpenExplicitGroups()
	if groups := a.txnBuilder.OpenDMLGroups(); len(groups) > 0 {
		result.Diagnostics.OpenDMLGroups = groups
		alerts := OpenDMLAlerts(groups, a.opts.LargeTxnDuration)
		result.Alerts = append(alerts, result.Alerts...)
		findings := BuildFindingsFromAlerts(alerts, nil, nil, nil)
		result.Diagnostics.Findings = append(findings, result.Diagnostics.Findings...)
	}
	if pkAlerts := NoPrimaryKeyAlerts(result.Tables); len(pkAlerts) > 0 {
		result.Alerts = append(pkAlerts, result.Alerts...)
		findings := BuildFindingsFromAlerts(pkAlerts, nil, nil, nil)
		result.Diagnostics.Findings = append(findings, result.Diagnostics.Findings...)
	}
	return result, nil
}

func (a *Analyzer) recordEffectivePosition(ev *model.NormalizedEvent) {
	if !a.opts.HasPositionSelectors() || ev.PositionStart <= 0 || ev.PositionEnd <= ev.PositionStart {
		return
	}
	if a.selection.EffectiveStartPosition == nil || ev.PositionStart < *a.selection.EffectiveStartPosition {
		a.selection.EffectiveStartPosition = cloneInt64(&ev.PositionStart)
	}
	if a.selection.EffectiveStopPosition == nil || ev.PositionEnd > *a.selection.EffectiveStopPosition {
		a.selection.EffectiveStopPosition = cloneInt64(&ev.PositionEnd)
	}
}

func cloneInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func (a *Analyzer) attachTopTransactionSQL(transactions []model.Transaction) error {
	if len(transactions) == 0 {
		return nil
	}
	if a.opts.DetailStoreMode == DetailStoreNone {
		return nil
	}
	keys := make([]string, 0, len(transactions))
	for _, txn := range transactions {
		if txn.QueryContext != nil && txn.QueryContext.SQL == "" {
			keys = append(keys, txn.TxnKey)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	sqlByTxn, err := a.store.ResolveTransactionQuerySQL(keys)
	if err != nil {
		return err
	}
	for i := range transactions {
		if transactions[i].QueryContext == nil {
			continue
		}
		transactions[i].QueryContext.SQL = sqlByTxn[transactions[i].TxnKey]
	}
	return nil
}

func (a *Analyzer) persistCompletedTransactions() error {
	b := a.txnBuilder
	if len(b.completed) == 0 {
		return nil
	}
	defer b.recycleCompleted()
	var inline [2]int
	kept := inline[:0]
	for i, txn := range b.completed {
		var tGroup *threadGroup
		if a.opts.HasThreadIDSelector() {
			tGroup = a.threadGroups[txn.TxnKey]
			delete(a.threadGroups, txn.TxnKey)
			if err := a.resolveFinalizedPendingThread(txn, tGroup); err != nil {
				return err
			}
		}
		if a.opts.HasGTIDSelectors() {
			group := a.gtidGroups[txn.TxnKey]
			delete(a.gtidGroups, txn.TxnKey)
			if txn.EffectiveCompleteness() == model.TransactionUnknown {
				return fmt.Errorf("cannot apply GTID selectors: transaction %s has unresolved boundaries", txn.TxnKey)
			}
			matched, err := a.opts.GTIDSelector.Match(txn.GTID)
			if err != nil {
				return err
			}
			if group != nil && (group.gtid != txn.GTID || group.matched != matched) {
				// The builder only takes a GTID from the GTID event that opens
				// a group, so this cannot happen; fail rather than misreport.
				return fmt.Errorf("cannot apply GTID selectors: transaction %s was filtered as GTID %q but closed as %q", txn.TxnKey, group.gtid, txn.GTID)
			}
			added := false
			if txn.GTID != "" && a.opts.GTIDSelector.Flavor() == "mariadb" {
				// Every MariaDB GTID read, matched or not, tells the matched
				// set whether a domain's sequence numbers repeat.
				identity, err := a.opts.GTIDSelector.canonicalIdentity(txn.GTID)
				if err != nil {
					return err
				}
				// A matched one is added in the same step, so a limit error
				// counts it.
				keep := matched && group != nil && group.retained
				if err := a.matchedGTIDs.read(identity, keep); err != nil {
					return err
				}
				added = keep
			}
			if !matched {
				continue
			}
			if !added && txn.GTID != "" && group != nil && group.retained {
				identity, err := a.opts.GTIDSelector.canonicalIdentity(txn.GTID)
				if err != nil {
					return err
				}
				if err := a.matchedGTIDs.add(identity); err != nil {
					return err
				}
			}
		}
		if a.opts.HasThreadIDSelector() {
			keep, err := a.threadKeepsFinalized(txn, tGroup)
			if err != nil {
				return err
			}
			if !keep {
				continue
			}
		}
		if d := &b.pending[i]; d.openExplicit {
			b.openExplicitGroups++
			if d.openDML != nil {
				b.openDML = append(b.openDML, *d.openDML)
			}
		}
		if retainCompletedTransaction(txn) {
			kept = append(kept, i)
		}
	}
	return a.recordCompletedTransactions(kept)
}

func (a *Analyzer) rejectsWorkload(ev *model.NormalizedEvent) bool {
	switch ev.EventType {
	case "ROWS", "DDL":
		return !a.filter.Allow(ev.Schema, ev.Table)
	case "QUERY", "ROWS_QUERY":
		stmt, _, ok := a.ddlAgg.syntax.parse(ev)
		if ok {
			workload := *ev
			applyDDLIdentity(&workload, stmt)
			return !a.filter.Allow(workload.Schema, workload.Table)
		}
	}
	return false
}

func (a *Analyzer) persistMinuteBuckets(buckets []model.MinuteBucket) error {
	if len(buckets) == 0 {
		return nil
	}
	for _, bucket := range buckets {
		a.reportAgg.ConsumeMinuteBucket(bucket)
	}
	if _, ok := a.store.(noopDetailStore); ok || a.minuteAgg.includeRows || a.activity == nil {
		return a.store.RecordMinuteBuckets(buckets)
	}
	// One minute at a time so a DuckDB batch can flush instead of holding
	// every table in every minute. The in-memory detail store keeps them;
	// that store is the destination.
	for i := range buckets {
		one := buckets[i]
		one.TableRows = a.activity.TableRows(one.Minute)
		if err := a.activity.Err(); err != nil {
			return err
		}
		if err := a.store.RecordMinuteBuckets([]model.MinuteBucket{one}); err != nil {
			return err
		}
	}
	return nil
}
