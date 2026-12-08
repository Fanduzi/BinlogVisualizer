package analyzer

import (
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"binlogviz/internal/binlog"
	"binlogviz/internal/model"
	"binlogviz/internal/report"
)

// TestFinalizeMergedMatchesSerial requires one result for every chunk split
// point: transaction numbers, arrival order, and errors keep serial meaning.
func TestFinalizeMergedMatchesSerial(t *testing.T) {
	for _, path := range fixturePaths(t) {
		t.Run(filepath.Base(path), func(t *testing.T) {
			events, err := normalizedEvents(path)
			if err != nil {
				t.Skipf("fixture cannot be parsed: %v", err)
			}
			want, wantErr := New(DefaultOptions()).Analyze(events)
			for _, parts := range []int{1, 2, 4, 8} {
				got, gotErr := analyzeInParts(t, events, parts, DefaultOptions())
				assertSameAnalysis(t, path, parts, want, wantErr, got, gotErr)
			}
		})
	}
}

// TestFinalizeMergedSpilledActivityMatchesSerial forces both series and
// apply-delay values onto temp files before the merge reads them back.
func TestFinalizeMergedSpilledActivityMatchesSerial(t *testing.T) {
	savedLimit, savedResident := activityInlineLimit, spillResidentBytes
	defer func() { activityInlineLimit, spillResidentBytes = savedLimit, savedResident }()
	activityInlineLimit, spillResidentBytes = 1, 128
	spillDelays := func(a *Analyzer) { a.reportAgg.applyDelay.values.spillAt = 1 }
	path := fixturePath(t, "mysql-8.0.46-hot-rows-full.binlog")
	events, err := normalizedEvents(path)
	if err != nil {
		t.Fatal(err)
	}
	want, wantErr := New(DefaultOptions()).Analyze(events)
	for _, parts := range []int{1, 3, 8} {
		got, gotErr := analyzeInPartsWith(t, events, parts, DefaultOptions(), spillDelays)
		assertSameAnalysis(t, path, parts, want, wantErr, got, gotErr)
	}
}

func TestFinalizeMergedKeepsInlineAndPromotedTransactionCounts(t *testing.T) {
	at := time.Unix(1773576000, 0).UTC()
	var events []model.NormalizedEvent
	for i, table := range []string{"orders", "items", "returns"} {
		events = append(events,
			model.NormalizedEvent{Timestamp: at, EventType: "BEGIN", ServerID: uint32(i + 1)},
			model.NormalizedEvent{Timestamp: at, EventType: "ROWS", ServerID: 9,
				ServerVersion: "8.4.11", ServerFlavor: "mysql", Schema: "shop", Table: table, Operation: "INSERT", RowCount: 2},
		)
		if i == 1 {
			events = append(events, model.NormalizedEvent{Timestamp: at, EventType: "ROWS",
				ServerVersion: "11.8.3", ServerFlavor: "mariadb", Schema: "shop", Table: "orders", Operation: "UPDATE", RowCount: 3})
		}
		events = append(events, model.NormalizedEvent{Timestamp: at, EventType: "XID"})
	}
	opts := DefaultOptions()
	want, wantErr := New(opts).Analyze(events)
	got, gotErr := analyzeInParts(t, events, 3, opts)
	assertSameAnalysis(t, "mixed groups", 3, want, wantErr, got, gotErr)
	if !slices.Equal(got.Provenance.ServerIDs, []uint32{1, 2, 3, 9}) ||
		!slices.Equal(got.Provenance.ServerFlavors, []string{"mariadb", "mysql"}) || !got.Provenance.MixedProducers {
		t.Fatalf("producer set: %+v", got.Provenance)
	}
	for _, txn := range got.Transactions {
		if txn.ServerVersion != "8.4.11" || txn.ServerFlavor != "mysql" {
			t.Errorf("transaction lost first-known server metadata: %+v", txn)
		}
		switch txn.TxnKey {
		case "txn-1", "txn-3":
			table := "shop.orders"
			if txn.TxnKey == "txn-3" {
				table = "shop.returns"
			}
			if !maps.Equal(txn.Tables, map[string]int{table: 2}) || !maps.Equal(txn.Operations, map[string]int{"INSERT": 2}) {
				t.Errorf("single-table counts for %s: %v %v", txn.TxnKey, txn.Tables, txn.Operations)
			}
		case "txn-2":
			if !maps.Equal(txn.Tables, map[string]int{"shop.items": 2, "shop.orders": 3}) ||
				!maps.Equal(txn.Operations, map[string]int{"INSERT": 2, "UPDATE": 3}) {
				t.Errorf("multi-table counts: %v %v", txn.Tables, txn.Operations)
			}
		}
	}
}

func TestTransactionBuilderReusesPromotedCountsAcrossInlineGroups(t *testing.T) {
	b := NewTransactionBuilder()
	b.streaming = true
	first := model.NormalizedEvent{EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "UPDATE", RowCount: 2}
	second := model.NormalizedEvent{EventType: "ROWS", Schema: "shop", Table: "returns", Operation: "INSERT", RowCount: 1}
	closeGroup := model.NormalizedEvent{EventType: "XID"}
	allocs := testing.AllocsPerRun(100, func() {
		for _, ev := range []*model.NormalizedEvent{&first, &closeGroup, &first, &second, &closeGroup} {
			if err := b.consumeWindowed(ev, insideWindow); err != nil {
				t.Fatal(err)
			}
			b.recycleCompleted()
		}
	})
	if allocs != 0 {
		t.Fatalf("alternating single- and multi-table transactions allocated %v times", allocs)
	}
}

func TestFinalizeMergedGTIDSelectorMatchesSerial(t *testing.T) {
	path := fixturePath(t, "mysql-8.0.46-dml-full.binlog")
	events, err := normalizedEvents(path)
	if err != nil {
		t.Fatal(err)
	}
	gtid := firstGTIDIn(t, events)
	selector, err := ParseGTIDSelector([]string{gtid}, nil)
	if err != nil {
		t.Fatal(err)
	}
	opts := DefaultOptions()
	opts.GTIDSelector = selector
	want, wantErr := New(opts).Analyze(events)
	for _, parts := range []int{1, 4} {
		got, gotErr := analyzeInParts(t, events, parts, opts)
		assertSameAnalysis(t, path, parts, want, wantErr, got, gotErr)
	}
}

func TestFinalizeMergedReturnsEarliestChunkError(t *testing.T) {
	first, second, third := New(DefaultOptions()), New(DefaultOptions()), New(DefaultOptions())
	first.err = errors.New("first chunk")
	second.err = errors.New("second chunk")
	third.err = errors.New("third chunk")
	if _, err := FinalizeMerged([]*Analyzer{first, second, third}); err == nil || err.Error() != "first chunk" {
		t.Fatalf("earliest error not returned: %v", err)
	}
	clean := New(DefaultOptions())
	late := New(DefaultOptions())
	late.err = errors.New("late chunk")
	if _, err := FinalizeMerged([]*Analyzer{clean, late, second}); err == nil || err.Error() != "late chunk" {
		t.Fatalf("first failing chunk not reported: %v", err)
	}
}

func assertSameAnalysis(t *testing.T, path string, parts int, want *model.AnalysisResult, wantErr error, got *model.AnalysisResult, gotErr error) {
	t.Helper()
	if (wantErr == nil) != (gotErr == nil) || (wantErr != nil && wantErr.Error() != gotErr.Error()) {
		t.Fatalf("%s parts %d: serial error %v, merged error %v", path, parts, wantErr, gotErr)
	}
	if wantErr != nil {
		return
	}
	wantJSON, err := report.RenderJSONWithOptions(*want, report.Options{})
	if err != nil {
		t.Fatal(err)
	}
	gotJSON, err := report.RenderJSONWithOptions(*got, report.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if gotJSON != wantJSON {
		at := 0
		for at < min(len(gotJSON), len(wantJSON)) && gotJSON[at] == wantJSON[at] {
			at++
		}
		t.Fatalf("%s parts %d differs at byte %d\nmerged: %q\nserial: %q", path, parts, at, window(gotJSON, at), window(wantJSON, at))
	}
}

func window(s string, at int) string {
	return s[max(0, at-100):min(len(s), at+200)]
}

func analyzeInParts(t *testing.T, events []model.NormalizedEvent, parts int, opts Options) (*model.AnalysisResult, error) {
	return analyzeInPartsWith(t, events, parts, opts, nil)
}

func analyzeInPartsWith(t *testing.T, events []model.NormalizedEvent, parts int, opts Options, prepare func(*Analyzer)) (*model.AnalysisResult, error) {
	t.Helper()
	partsOfEvents := splitAtTransactionBoundaries(events, parts)
	analyzers := make([]*Analyzer, len(partsOfEvents))
	for i, part := range partsOfEvents {
		analyzers[i] = New(opts)
		if prepare != nil {
			prepare(analyzers[i])
		}
		for _, ev := range part {
			if err := analyzers[i].Consume(ev); err != nil {
				return nil, err
			}
		}
	}
	return FinalizeMerged(analyzers)
}

// splitAtTransactionBoundaries slices the stream after closed transactions,
// which is where the chunk indexer cuts a real file.
func splitAtTransactionBoundaries(events []model.NormalizedEvent, parts int) [][]model.NormalizedEvent {
	if parts < 2 || len(events) < 2*parts {
		return [][]model.NormalizedEvent{events}
	}
	bounds := []int{0}
	for i := 1; i < parts; i++ {
		for j := len(events) * i / parts; j < len(events); j++ {
			if closesTransaction(events[j]) {
				bounds = append(bounds, j+1)
				break
			}
		}
	}
	bounds = append(bounds, len(events))
	out := make([][]model.NormalizedEvent, 0, len(bounds)-1)
	for i := 0; i+1 < len(bounds); i++ {
		if bounds[i] < bounds[i+1] {
			out = append(out, events[bounds[i]:bounds[i+1]])
		}
	}
	return out
}

func closesTransaction(ev model.NormalizedEvent) bool {
	switch ev.EventType {
	case "XID", "COMMIT", "ROLLBACK", "XA_PREPARE", "XA_COMMIT", "XA_ROLLBACK":
		return true
	}
	return false
}

func normalizedEvents(path string) ([]model.NormalizedEvent, error) {
	var events []model.NormalizedEvent
	err := binlog.NewParser().ParseFiles([]string{path}, func(raw binlog.RawEvent) error {
		var ev model.NormalizedEvent
		ok, err := binlog.NormalizeRawEventInto(raw, &ev)
		if err != nil || !ok {
			return err
		}
		events = append(events, ev)
		return nil
	})
	return events, err
}

func firstGTIDIn(t *testing.T, events []model.NormalizedEvent) string {
	t.Helper()
	for _, ev := range events {
		if ev.GTID != "" {
			return ev.GTID
		}
	}
	t.Fatal("fixture has no GTID")
	return ""
}

func fixturePaths(t *testing.T) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("..", "binlog", "testdata", "*.binlog"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("fixtures: %v (%d files)", err, len(paths))
	}
	return paths
}

func fixturePath(t *testing.T, name string) string {
	t.Helper()
	return filepath.Join("..", "binlog", "testdata", name)
}

func TestFinalizeMergedSpilledDelayKeepsGlobalP95(t *testing.T) {
	path := fixturePath(t, "mysql-8.0.46-replica-apply.binlog")
	events, err := normalizedEvents(path)
	if err != nil {
		t.Fatal(err)
	}
	opts := DefaultOptions()
	want, wantErr := New(opts).Analyze(events)
	if wantErr != nil || want.Diagnostics.ApplyDelay == nil || want.Diagnostics.ApplyDelay.P95 == 0 {
		t.Fatalf("fixture does not produce a nonzero delay percentile: %v", wantErr)
	}
	got, gotErr := analyzeInPartsWith(t, events, 4, opts, func(a *Analyzer) {
		a.reportAgg.applyDelay.values.spillAt = 1
	})
	assertSameAnalysis(t, path, 4, want, wantErr, got, gotErr)
}

func TestMergeDelayValuesCountsZerosAcrossSpills(t *testing.T) {
	var dst delayValues
	dst.spillAt = 2
	defer dst.close()
	var all []int64
	for _, values := range [][]int64{{1, 2, 0, 3}, make([]int64, 100), {-2, -1, 0, 7, 8, 9, 10}} {
		src := delayValues{spillAt: 2}
		for _, v := range values {
			src.add(v)
		}
		err := dst.mergeFrom(&src)
		src.close()
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, values...)
		if got, err := dst.p95(); err != nil || got != sortedP95(all) {
			t.Fatalf("merged p95 %d, %v, want %d", got, err, sortedP95(all))
		}
	}
}

func TestMergeHotRowsRemainsBoundedAboveCapacity(t *testing.T) {
	const limit = 3
	left, right := newHotRowAggregator(limit), newHotRowAggregator(limit)
	counts := make(map[string]int)
	var total int
	for i, aggregate := range []*hotRowAggregator{left, right} {
		for j := range 25 {
			key := fmt.Sprintf("id=%d", i*25+j)
			for _, text := range []string{key, "id=100", "id=100"} {
				aggregate.Consume(&model.NormalizedEvent{
					Operation: "UPDATE", Schema: "shop", Table: "orders",
					KeyStatus: model.KeyStatusHasPK, RowKeys: []string{text},
				})
				counts[text]++
				total++
			}
		}
	}
	left.mergeFrom(right)
	rows := left.Snapshot().Rows
	if len(rows) != limit || rows[0].PrimaryKey != "id=100" || rows[0].Touches != counts["id=100"] {
		t.Fatalf("head or capacity changed: %+v", rows)
	}
	for _, row := range rows {
		if delta := row.Touches - counts[row.PrimaryKey]; delta < 0 || delta > total/limit {
			t.Fatalf("%s error %d exceeds the Space-Saving bound %d", row.PrimaryKey, delta, total/limit)
		}
	}
}

func TestMergeFingerprintsKeepsGlobalFirstSeenGroups(t *testing.T) {
	left, right := NewReportAggregator(DefaultOptions()), NewReportAggregator(DefaultOptions())
	add := func(a *ReportAggregator, key, sample string) {
		a.consumeFingerprints(&model.Transaction{RetainedStatements: []model.RetainedStatement{{Fingerprint: key, Sample: sample, Rows: 1}}}, nil)
	}
	for i := range fingerprintTrackLimit - 1 {
		add(left, fmt.Sprintf("prior%d", i), "earliest")
	}
	add(right, "first", "first")
	add(right, "second", "second")
	add(right, "prior0", "later")
	if err := left.mergeFingerprints(right); err != nil {
		t.Fatal(err)
	}
	if left.fingerprints["first"] == nil || left.fingerprints["second"] != nil || left.fingerprintOverflow != 1 {
		t.Fatal("first-seen admission or overflow changed")
	}
	if group := left.fingerprints["prior0"]; group.sample != "earliest" || group.statements != 2 {
		t.Fatalf("prior group lost its sample or totals: %+v", group)
	}
}

func TestMergeMatchedGTIDIntervalsChecksUnmatchedMariaDBRepeats(t *testing.T) {
	type readGTID struct {
		id   string
		keep bool
	}
	streams := [][]readGTID{
		{{"0-1-1", true}, {"0-2-2", true}, {"0-1-3", true}},
		{{"0-2-4", true}, {"0-1-5", true}, {"0-2-6", true}, {"0-3-3", false}, {"0-1-5", true}},
	}
	serial, merged := newMatchedGTIDSet(), newMatchedGTIDSet()
	for _, stream := range streams {
		part := newMatchedGTIDSet()
		for _, read := range stream {
			for _, set := range []*matchedGTIDSet{part, serial} {
				if err := set.read(read.id, read.keep); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := merged.mergeFrom(part); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(merged.strings(), serial.strings()) || merged.count != serial.count {
		t.Fatalf("merged set %v (%d matches), want %v (%d matches)", merged.strings(), merged.count, serial.strings(), serial.count)
	}
}
