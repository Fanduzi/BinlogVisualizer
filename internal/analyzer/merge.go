package analyzer

import (
	"bufio"
	"cmp"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"binlogviz/internal/model"
)

// ErrMergeNeedsSerial indicates that independent chunk state cannot reproduce
// the serial result. The caller can replay the input through one analyzer.
var ErrMergeNeedsSerial = errors.New("chunk state requires serial analysis")

// FinalizeMerged consumes analyzers in input order. Only the last chunk may
// end with an open transaction, since earlier transactions can continue into
// the next range. The result owns any spill file retained for rendering.
func FinalizeMerged(chunks []*Analyzer) (result *model.AnalysisResult, err error) {
	merged := chunks[0]
	defer func() {
		for _, chunk := range chunks[1:] {
			chunk.Close()
		}
		if err != nil {
			merged.Close()
		}
	}()
	for _, chunk := range chunks {
		if chunk.err != nil {
			return nil, chunk.err
		}
		if err := chunk.flushTransactions(); err != nil {
			if chunk.opts.HasGTIDSelectors() || chunk.opts.HasThreadIDSelector() {
				return nil, ErrMergeNeedsSerial
			}
			return nil, err
		}
		if err := chunk.activity.Err(); err != nil {
			return nil, err
		}
	}
	base := merged.txnBuilder.txnCounter
	for _, chunk := range chunks[1:] {
		if err := merged.mergeChunk(chunk, base); err != nil {
			return nil, err
		}
		base += chunk.txnBuilder.txnCounter
	}
	merged.txnBuilder.txnCounter = base
	return merged.Finalize()
}

// HasOpenTransaction reports whether the next event can still affect the
// current group. A file boundary is not necessarily a transaction boundary.
func (a *Analyzer) HasOpenTransaction() bool { return a.txnBuilder.current != nil }

// Close discards intermediate analysis state. A completed result owns any
// activity spill file it still needs.
func (a *Analyzer) Close() {
	if a.result == nil || a.result.MinuteTables != a.activity {
		a.activity.Close()
	}
	a.reportAgg.Close()
}

func (a *Analyzer) mergeChunk(src *Analyzer, base uint64) error {
	if err := a.matchedGTIDs.mergeFrom(src.matchedGTIDs); err != nil {
		return err
	}
	if a.inputGTIDFlavor == "" {
		a.inputGTIDFlavor = src.inputGTIDFlavor
	}
	if err := a.activity.mergeFrom(src.activity); err != nil {
		return err
	}
	a.eventCount += src.eventCount
	a.startTime = earliestTime(a.startTime, src.startTime)
	a.endTime = latestTime(a.endTime, src.endTime)
	a.tableAgg.mergeFrom(src.tableAgg)
	a.minuteAgg.mergeFrom(src.minuteAgg)
	a.hotRows.mergeFrom(src.hotRows)
	a.ddlAgg.events = append(a.ddlAgg.events, src.ddlAgg.events...)
	a.txnBuilder.openExplicitGroups += src.txnBuilder.openExplicitGroups
	for _, group := range src.txnBuilder.openDML {
		group.TxnKey = shiftedTxnKey(group.TxnKey, base)
		a.txnBuilder.openDML = append(a.txnBuilder.openDML, group)
	}
	return a.reportAgg.mergeFrom(src.reportAgg, base)
}

func shiftedTxnKey(key string, base uint64) string {
	if base == 0 || !strings.HasPrefix(key, "txn-") {
		return key
	}
	number, err := strconv.ParseUint(key[len("txn-"):], 10, 64)
	if err != nil {
		return key
	}
	return txnKey(number + base)
}

func earliestTime(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

func latestTime(a, b time.Time) time.Time {
	if a.IsZero() || b.After(a) {
		return b
	}
	return a
}

func (a *activityStore) mergeFrom(src *activityStore) error {
	if a.index == nil {
		a.index = make(map[cellKey]int, len(a.cells)+len(src.cells))
		for i, rec := range a.cells {
			a.index[cellKey{min: rec.minute, id: rec.id}] = i
		}
	}
	// Resolve each source table once; a record merge then needs no name.
	ids := make([]uint32, len(src.names))
	for i, table := range src.names {
		ids[i] = a.idOf(table.id)
	}
	add := func(minute int64, rec actRec) {
		rec.id = ids[rec.id]
		if dst := a.touchNanos(minute, rec.id); dst != nil {
			addAct(dst, rec)
		}
	}
	for _, run := range src.runs {
		reader := runReader{base: run.off, n: run.n}
		for a.err == nil {
			if err := reader.pull(src); err != nil {
				return err
			}
			if !reader.ok {
				break
			}
			add(reader.min, reader.rec)
		}
	}
	for _, rec := range src.cells {
		add(rec.minute, rec)
	}
	return a.err
}

func (a *TableAggregator) mergeFrom(src *TableAggregator) {
	for id, from := range src.tables {
		to := a.tables[id]
		if to == nil {
			a.tables[id] = from
			continue
		}
		to.totalRows += from.totalRows
		to.insertRows += from.insertRows
		to.updateRows += from.updateRows
		to.updateEvents += from.updateEvents
		to.deleteRows += from.deleteRows
		to.eventCount += from.eventCount
		to.binlogBytes += from.binlogBytes
		to.ddlCount += from.ddlCount
		to.noPKInsert += from.noPKInsert
		to.noPKUpdate += from.noPKUpdate
		to.noPKDelete += from.noPKDelete
		to.txnCount += from.txnCount
		if from.keyStatus != "" { // A DDL-only chunk has no key verdict.
			to.keyStatus = mergeKeyStatus(to.keyStatus, from.keyStatus)
		}
		to.lastChangedAt = latestTime(to.lastChangedAt, from.lastChangedAt)
	}
}

func (a *MinuteAggregator) mergeFrom(src *MinuteAggregator) {
	for minute, from := range src.buckets {
		to := a.buckets[minute]
		if to == nil {
			a.buckets[minute] = from
			continue
		}
		to.totalRows += from.totalRows
		to.eventCount += from.eventCount
		to.binlogBytes += from.binlogBytes
		to.ddlCount += from.ddlCount
		to.insertEvents += from.insertEvents
		to.updateEvents += from.updateEvents
		to.deleteEvents += from.deleteEvents
		to.txnCount += from.txnCount
	}
}

// A missing key may have up to the other summary's minimum count. Adding
// that bound before pruning preserves the Space-Saving error guarantee.
func (a *hotRowAggregator) mergeFrom(src *hotRowAggregator) {
	leftMin, rightMin := 0, 0
	if a.overflow {
		leftMin = a.items[0].touches
	}
	if src.overflow {
		rightMin = src.items[0].touches
	}
	for key, to := range a.byKey {
		from := src.byKey[key]
		if from == nil {
			to.touches += rightMin
			to.inherited += rightMin
			continue
		}
		to.touches += from.touches
		to.inherited += from.inherited
		to.schemaTouches += from.schemaTouches
		to.txns += from.txns
		to.lastAt = from.lastAt
		to.lastGTID, to.lastGTIDSID, to.lastGTIDGNO = from.lastGTID, from.lastGTIDSID, from.lastGTIDGNO
		to.lastFile, to.lastPos = from.lastFile, from.lastPos
	}
	for key, from := range src.byKey {
		if a.byKey[key] == nil {
			from.touches += leftMin
			from.inherited += leftMin
			a.byKey[key] = from
			a.items = append(a.items, from)
		}
	}
	a.overflow = a.overflow || src.overflow || len(a.items) > a.limit
	for i, item := range a.items {
		item.heapIdx = i
	}
	heap.Init(&a.items)
	for len(a.items) > a.limit {
		victim := heap.Pop(&a.items).(*hotAcc)
		delete(a.byKey, victim.key)
	}
	maps.Copy(a.ranked, src.ranked)
	for id, gap := range src.unavailable {
		if _, exists := a.unavailable[id]; !exists {
			a.unavailable[id] = gap
		}
	}
	for id := range a.ranked {
		delete(a.unavailable, id)
	}
}

func (a *threadAggregator) mergeFrom(src threadAggregator) {
	if len(src.byKey) == 0 {
		return
	}
	if a.byKey == nil {
		a.byKey = src.byKey
		return
	}
	for key, from := range src.byKey {
		to := a.byKey[key]
		if to == nil {
			a.byKey[key] = from
			continue
		}
		to.rows += from.rows
		to.events += from.events
		to.txns += from.txns
		to.bytes += from.bytes
		if (from.user != "" || from.host != "") && ((to.user == "" && to.host == "") || from.actorRows > to.actorRows) {
			to.user, to.host, to.actorRows = from.user, from.host, from.actorRows
		}
		if to.schemas == nil {
			to.schemas = from.schemas
		} else {
			addCounts(to.schemas, from.schemas)
		}
	}
}

func addCounts(dst, src map[string]int) {
	for key, count := range src {
		dst[key] += count
	}
}

func (a *ReportAggregator) mergeFrom(src *ReportAggregator, base uint64) error {
	if err := a.mergeFingerprints(src); err != nil {
		return err
	}
	if err := a.applyDelay.mergeFrom(&src.applyDelay); err != nil {
		return err
	}
	a.totalTransactions += src.totalTransactions
	a.partialTransactions += src.partialTransactions
	a.unknownTransactions += src.unknownTransactions
	a.totalRows += src.totalRows
	a.totalEvents += src.totalEvents
	a.warnings += src.warnings
	a.sqlContextAvailable = a.sqlContextAvailable || src.sqlContextAvailable
	a.startTime = earliestTime(a.startTime, src.startTime)
	a.endTime = latestTime(a.endTime, src.endTime)
	maps.Copy(a.serverIDs, src.serverIDs)
	maps.Copy(a.serverVersions, src.serverVersions)
	maps.Copy(a.serverFlavors, src.serverFlavors)
	a.mergeRanks(src, base)
	for i, count := range src.durations.counts {
		a.durations.counts[i] += count
	}
	for i, from := range src.txnSize.buckets {
		to := &a.txnSize.buckets[i]
		to.TxnCount += from.TxnCount
		to.Rows += from.Rows
		to.BinlogBytes += from.BinlogBytes
	}
	a.threads.mergeFrom(src.threads)
	for minute, from := range src.operationCounts {
		to := a.operationCounts[minute]
		if to == nil {
			a.operationCounts[minute] = from
			continue
		}
		to.insertEvents += from.insertEvents
		to.updateEvents += from.updateEvents
		to.deleteEvents += from.deleteEvents
		to.ddlEvents += from.ddlEvents
	}
	a.mergePatterns(src)
	a.mergeAlerts(src, base)
	return nil
}

func (a *ReportAggregator) mergeRanks(src *ReportAggregator, base uint64) {
	mergeTxnRanks(&a.topTransactions, src.topTransactions, base)
	mergeTxnRanks(&a.incompleteEvidence, src.incompleteEvidence, base)
	mergeTxnRanks(&a.largest, src.largest, base)
	mergeTxnRanks(&a.longest, src.longest, base)
	mergeTxnRanks(&a.widest, src.widest, base)
	mergeTxnRanks(&a.largestBytes, src.largestBytes, base)
	for key, list := range src.patternRepTxns {
		current := a.patternRepTxns[key]
		mergeTxnRanks(&current, list, base)
		a.patternRepTxns[key] = current
	}
}

func mergeTxnRanks(dst **topN[txnRank], src *topN[txnRank], base uint64) {
	if src == nil {
		return
	}
	for i := range src.items {
		rank := &src.items[i].v
		rank.txn.TxnKey = shiftedTxnKey(rank.txn.TxnKey, base)
		rank.seq += base
	}
	src.fresh = false
	mergeTopN(dst, src)
}

func mergeTopN[T any](dst **topN[T], src *topN[T]) {
	if src == nil {
		return
	}
	if *dst == nil {
		*dst = src
		return
	}
	// Visit retained entries in arrival order so comparator ties stay stable.
	if src.limit > 0 {
		sort.Slice(src.items, func(i, j int) bool { return src.items[i].seq < src.items[j].seq })
	}
	for _, item := range src.items {
		(*dst).add(item.v)
	}
}

func mergeEvidenceTransactions(largest []model.Transaction, alertReferenced map[string]model.Transaction) []model.Transaction {
	if len(alertReferenced) == 0 {
		return append([]model.Transaction(nil), largest...)
	}
	seen := make(map[string]struct{}, len(largest)+len(alertReferenced))
	out := make([]model.Transaction, 0, len(largest)+len(alertReferenced))
	for _, txn := range largest {
		if txn.TxnKey != "" {
			seen[txn.TxnKey] = struct{}{}
		}
		out = append(out, txn)
	}
	keys := make([]string, 0, len(alertReferenced))
	for key := range alertReferenced {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return naturalTxnKeyLess(keys[i], keys[j]) })
	for _, key := range keys {
		txn := alertReferenced[key]
		if _, exists := seen[txn.TxnKey]; !exists {
			out = append(out, txn)
		}
	}
	return out
}

func (a *ReportAggregator) mergeAlerts(src *ReportAggregator, base uint64) {
	for _, txn := range src.alertReferencedTxns {
		txn.TxnKey = shiftedTxnKey(txn.TxnKey, base)
		a.alertReferencedTxns[txn.TxnKey] = txn
	}
	for _, alert := range src.alerts {
		if alert.TxnKey != "" && base != 0 {
			key := shiftedTxnKey(alert.TxnKey, base)
			alert.Message = strings.Replace(alert.Message, alert.TxnKey, key, 1)
			alert.TxnKey = key
		}
		a.alerts = append(a.alerts, alert)
	}
}

func (a *ReportAggregator) mergePatterns(src *ReportAggregator) {
	for hash, patterns := range src.patterns {
		for _, from := range patterns {
			var to *model.PatternStats
			for _, found := range a.patterns[hash] {
				if found.PatternKey == from.PatternKey {
					to = found
					break
				}
			}
			if to == nil {
				a.patterns[hash] = append(a.patterns[hash], from)
				a.patternOrder = append(a.patternOrder, from)
				continue
			}
			to.TotalRows += from.TotalRows
			to.TxnCount += from.TxnCount
			to.EventCount += from.EventCount
			addCounts(to.Tables, from.Tables)
			addCounts(to.Operations, from.Operations)
			if to.SampleQuerySummary == "" {
				to.SampleQuerySummary = from.SampleQuerySummary
			}
		}
	}
}

func (a *ReportAggregator) mergeFingerprints(src *ReportAggregator) error {
	if a.fingerprints == nil {
		a.fingerprints, a.fingerprintOrder = src.fingerprints, src.fingerprintOrder
		a.fingerprintOverflow = src.fingerprintOverflow
		return nil
	}
	for _, key := range src.fingerprintOrder {
		from := src.fingerprints[key]
		to := a.fingerprints[key]
		switch {
		case to != nil:
			to.statements += from.statements
			to.rows += from.rows
			addCounts(to.tables, from.tables)
			if to.sample == "" {
				to.sample = from.sample
			}
		case len(a.fingerprints) < fingerprintTrackLimit:
			a.fingerprints[key] = from
			a.fingerprintOrder = append(a.fingerprintOrder, key)
		default:
			a.fingerprintOverflow += from.statements
		}
	}
	if src.fingerprintOverflow > 0 {
		for key := range a.fingerprints {
			if src.fingerprints[key] == nil {
				// A key rejected locally may have been admitted earlier globally.
				return ErrMergeNeedsSerial
			}
		}
	}
	a.fingerprintOverflow += src.fingerprintOverflow
	return nil
}

func (t *applyDelayTracker) mergeFrom(src *applyDelayTracker) error {
	if err := t.values.mergeFrom(&src.values); err != nil {
		return err
	}
	if src.has && (!t.has || src.maxUs > t.maxUs || (src.maxUs == t.maxUs && src.maxImmediate.Before(t.maxImmediate))) {
		t.has, t.maxUs, t.maxImmediate = true, src.maxUs, src.maxImmediate
	}
	mergeTopN(&t.top, src.top)
	return nil
}

func (d *delayValues) mergeFrom(src *delayValues) error {
	d.n += int(src.zeros)
	d.zeros += src.zeros
	if src.spilled > 0 {
		if src.file == nil {
			return errors.New("apply-delay values were spilled to a file that is closed")
		}
		reader := bufio.NewReaderSize(io.NewSectionReader(src.file, 0, src.spilled*8), 64<<10)
		var word [8]byte
		for range src.spilled {
			if _, err := io.ReadFull(reader, word[:]); err != nil {
				return fmt.Errorf("read spilled apply-delay values: %w", err)
			}
			d.add(int64(binary.LittleEndian.Uint64(word[:])))
		}
	}
	for _, value := range src.mem {
		d.add(value)
	}
	return src.err
}

func (m *matchedGTIDSet) mergeFrom(src *matchedGTIDSet) error {
	// A prefix of the combined stream cannot need more intervals than the
	// sum of the chunk peaks. Near the limit, serial replay preserves exactly
	// when a representation is dropped or the limit is reached.
	m.peak += src.peak
	if m.peak > MatchedGTIDIntervalLimit {
		return ErrMergeNeedsSerial
	}
	m.count += src.count
	if m.flavor == "" {
		m.flavor = src.flavor
	}
	for key, from := range src.mysql {
		if to := m.mysql[key]; to != nil {
			mergeGTIDRanges(to, from)
		} else {
			m.mysql[key] = from
		}
	}
	for domain, from := range src.maria {
		to := m.maria[domain]
		if to == nil {
			m.maria[domain] = from
			continue
		}
		// Repeats in any input GTID, even if unmatched, rule out the shared form.
		repeat := mergeGTIDRanges(&to.seen, &from.seen)
		to.conflict = to.conflict || from.conflict || repeat
		mergeGTIDRanges(&to.shared, &from.shared)
		maps.Copy(to.servers, from.servers)
		for server, ranges := range from.exact {
			if current := to.exact[server]; current != nil {
				to.exactN -= current.n
				mergeGTIDRanges(current, ranges)
				to.exactN += current.n
			} else {
				to.exact[server] = ranges
				to.exactN += ranges.n
			}
		}
	}
	return nil
}

// mergeGTIDRanges unions two interval lists and reports whether they overlap.
// The combined list is used only for rendering. Server-label transitions
// are needed by the serial path only after dropping the exact form.
func mergeGTIDRanges(dst, src *rangeList) bool {
	all := make([]labeledRange, 0, dst.n+src.n)
	for _, list := range []*rangeList{dst, src} {
		for _, chunk := range list.chunks {
			all = append(all, chunk...)
		}
	}
	slices.SortFunc(all, func(a, b labeledRange) int { return cmp.Compare(a.start, b.start) })
	var overlap bool
	var kept []labeledRange
	for _, r := range all {
		if n := len(kept); n > 0 {
			last := &kept[n-1]
			if r.start <= last.end || r.start-1 == last.end {
				overlap = overlap || r.start <= last.end
				last.end = max(last.end, r.end)
				continue
			}
		}
		kept = append(kept, r)
	}
	*dst = rangeList{n: len(kept), chunks: slices.Collect(slices.Chunk(kept, rangeChunkMax))}
	return overlap
}
