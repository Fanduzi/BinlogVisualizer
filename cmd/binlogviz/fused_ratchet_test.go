package binlogviz

import (
	"runtime"
	"testing"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/report"
)

func TestFusedAnalyzeAllocationCeiling(t *testing.T) {
	const (
		workers           = 4
		minFixtureBytes   = 8 << 20
		maxAllocsPerEvent = 0.16
		maxBytesPerEvent  = 150.0
	)
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(workers))
	paths, size, _ := writeScaledBinlogs(t, mustFixturePath(t, "mysql-8.0.46-hot-rows-full.binlog"), minFixtureBytes, 1)
	if size < minFixtureBytes || size < mapReduceMinBytes {
		t.Fatalf("scaled fixture has %d bytes, want at least %d", size, max(minFixtureBytes, mapReduceMinBytes))
	}
	opts := analyzer.DefaultOptions()
	input := analysisInput{paths: paths, opts: opts, parser: binlog.NewParser()}
	warm, err := analyzeFilesFast(input, analyzer.New(opts))
	if err != nil {
		t.Fatal(err)
	}
	if warm.result.MinuteTables != nil {
		warm.result.MinuteTables.Close()
	}

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	stream := analyzer.New(opts)
	got, err := analyzeFilesFast(input, stream)
	runtime.ReadMemStats(&after)
	defer stream.Close()
	if err != nil {
		t.Fatal(err)
	}
	if got.result.MinuteTables != nil {
		defer got.result.MinuteTables.Close()
	}
	// Only serial analysis finalizes the analyzer passed to analyzeFilesFast.
	if serial, err := stream.Finalize(); err != nil || serial == got.result {
		t.Fatalf("analyzeFilesFast used the serial analyzer (error: %v)", err)
	}
	if got.rawEvents == 0 {
		t.Fatal("analyzeFilesFast returned no events")
	}
	allocs := float64(after.Mallocs-before.Mallocs) / float64(got.rawEvents)
	bytes := float64(after.TotalAlloc-before.TotalAlloc) / float64(got.rawEvents)
	t.Logf("%d bytes, %d events, %.4f allocs/event, %.2f B/event", size, got.rawEvents, allocs, bytes)
	if allocs > maxAllocsPerEvent || bytes > maxBytesPerEvent {
		t.Errorf("allocation ceiling exceeded: %.4f allocs/event (limit %.2f), %.2f B/event (limit %.0f)", allocs, maxAllocsPerEvent, bytes, maxBytesPerEvent)
	}
	assertFusedRatchetOutput(t, input, workers, got)
}

func assertFusedRatchetOutput(t *testing.T, input analysisInput, workers int, got analyzedFiles) {
	t.Helper()
	files, maxChunks := mapAnalysisFiles(input.paths, workers)
	for _, file := range files {
		defer func() { _ = file.file.Close() }()
	}
	if maxChunks == 0 {
		t.Fatal("could not map the scaled fixture")
	}
	schema, ok := binlog.MappedAnalysisSchema(input.parser)
	if !ok {
		t.Fatal("default analyze parser does not support mapped analysis")
	}
	chunks := mapAnalysisChunks(files, maxChunks, input, schema, workers)
	fused := 0
	for _, chunk := range chunks {
		if chunk.fused {
			fused++
		}
	}
	want, used, err := reduceMappedChunks(input.progress, chunks, input.opts.HasGTIDSelectors())
	if err != nil || !used {
		t.Fatalf("could not reduce mapped chunks: used=%v, error=%v", used, err)
	}
	if want.result.MinuteTables != nil {
		defer want.result.MinuteTables.Close()
	}
	if fused < 2 || fused != len(chunks) {
		t.Fatalf("%d fused chunks, %d replayed", fused, len(chunks)-fused)
	}
	t.Logf("%d fused chunks, zero replayed", fused)
	if got.rawEvents != want.rawEvents || got.observer != want.observer {
		t.Fatal("analyzeFilesFast event count or format observations differ from fused Map-Reduce")
	}
	gotJSON, gotErr := report.Render(*got.result, report.Options{}, "json")
	wantJSON, wantErr := report.Render(*want.result, report.Options{}, "json")
	if gotErr != nil || wantErr != nil {
		t.Fatalf("render analyzeFilesFast: %v, render fused Map-Reduce: %v", gotErr, wantErr)
	}
	assertMapReduceJSON(t, workers, wantJSON, nil, gotJSON, nil)
}
