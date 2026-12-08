package binlogviz

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/clierr"
)

func TestMapReduceAnalyzeJSONParity(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	fixtures, err := filepath.Glob(filepath.Join(filepath.Dir(mustFixturePath(t, "minimal.binlog")), "*.binlog"))
	if err != nil || len(fixtures) == 0 {
		t.Fatalf("fixtures: %v (%d files)", err, len(fixtures))
	}
	for _, path := range append(fixtures, fastXAOracleFixture(t)) {
		t.Run(filepath.Base(path), func(t *testing.T) {
			assertMapReduceParity(t, []string{path}, "", analyzer.DefaultOptions())
		})
	}
}

func TestMapReduceAnalyzeSingleAndMultipleFiles(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	fixture := mustFixturePath(t, "mysql-8.0.46-hot-rows-full.binlog")
	for _, count := range []int{1, 3} {
		paths, _, _ := writeScaledBinlogs(t, fixture, 50_000, count)
		opts := analyzer.DefaultOptions()
		opts.LargeTxnRows, opts.DetectSpikes = 2, true
		assertMapReduceParity(t, paths, "", opts)
		setMapReduceTestThresholds(t, 1)
		files, maxChunks := mapAnalysisFiles(paths, 8)
		if maxChunks == 0 {
			t.Skip("mmap unavailable")
		}
		_, sizes := totalInputBytes(paths)
		progress := &aggregateProgress{fileSizes: sizes, offsets: make([]int64, len(paths))}
		chunks := mapAnalysisChunks(files, maxChunks, analysisInput{opts: opts, progress: progress}, nil, 8)
		for _, chunk := range chunks {
			chunk.analyzer.Close()
		}
		for i, plan := range files {
			_ = plan.file.Close()
			if progress.offsets[i] != sizes[i] {
				t.Errorf("file %d progress %d, want %d", i, progress.offsets[i], sizes[i])
			}
		}
		if len(chunks) <= len(files) {
			t.Fatalf("expected intra-file chunking for %d files, got %d chunks", len(files), len(chunks))
		}
	}
}

// TestMapReduceFusedChunkParity runs the scaled real workloads on the fused
// chunk reader and requires both bit-for-bit parity and no fallback chunk.
func TestMapReduceFusedChunkParity(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	cases := []struct {
		name    string
		fixture string
		target  int
		files   int
	}{
		{name: "small-txn", fixture: "mysql-8.0.46-hot-rows-full.binlog", target: 50_000, files: 1},
		{name: "batch-dml", fixture: "mysql-8.0.46-dml-full.binlog", target: 100_000, files: 1},
		{name: "wide-schema", fixture: "mysql-8.4.11-wide-full.binlog", target: 60_000, files: 1},
		{name: "multi-file", fixture: "mysql-8.0.46-dml-full.binlog", target: 50_000, files: 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			paths, _, _ := writeScaledBinlogs(t, mustFixturePath(t, tc.fixture), tc.target, tc.files)
			opts := analyzer.DefaultOptions()
			opts.LargeTxnRows, opts.DetectSpikes = 2, true
			assertMapReduceParity(t, paths, "", opts)
			assertFullyFused(t, paths, opts, nil)
		})
	}
	t.Run("rotate-at-eof", func(t *testing.T) {
		assertFullyFused(t, []string{mustFixturePath(t, "mysql-8.4.11-wide-full.binlog")}, analyzer.DefaultOptions(), nil)
	})
}

// TestMapReduceUniqueLiteralSQLParity rewrites a literal in every copied
// statement, so the raw-SQL fingerprint cache misses on every transaction.
func TestMapReduceUniqueLiteralSQLParity(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	for _, fixture := range []string{"mysql-8.0.46-dml-full.binlog", "mysql-8.4.11-wide-full.binlog"} {
		t.Run(fixture, func(t *testing.T) {
			paths, _, _ := writeScaledBinlogsWithSQL(t, mustFixturePath(t, fixture), 100_000, 1, true)
			opts := analyzer.DefaultOptions()
			assertMapReduceParity(t, paths, "", opts)
			assertFullyFused(t, paths, opts, nil)
		})
	}
}

func assertFullyFused(t *testing.T, paths []string, opts analyzer.Options, schema binlog.FlashSchemaResolver) {
	t.Helper()
	setMapReduceTestThresholds(t, 1)
	files, maxChunks := mapAnalysisFiles(paths, 8)
	if maxChunks == 0 {
		t.Skip("mmap unavailable")
	}
	for _, file := range files {
		defer func() { _ = file.file.Close() }()
	}
	chunks := mapAnalysisChunks(files, maxChunks, analysisInput{opts: opts}, schema, 8)
	fused, rawEvents := 0, 0
	var observer binlog.FormatObserver
	for _, chunk := range chunks {
		chunk.analyzer.Close()
		if chunk.err != nil {
			t.Error(chunk.err)
		}
		if chunk.fused {
			fused++
		}
		rawEvents += chunk.rawEvents
		observer.Merge(chunk.observer)
	}
	if fused == 0 || fused != len(chunks) {
		t.Fatalf("%d fused chunks, %d replayed", fused, len(chunks)-fused)
	}
	assertFusedObservations(t, paths, rawEvents, observer)
	t.Logf("%d fused chunks, zero replayed", fused)
}

func assertFusedObservations(t *testing.T, paths []string, rawEvents int, observer binlog.FormatObserver) {
	t.Helper()
	var want binlog.FormatObserver
	wantEvents := 0
	if err := binlog.NewParser().ParseFiles(paths, func(raw binlog.RawEvent) error {
		want.Observe(raw)
		wantEvents++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if rawEvents != wantEvents || observer != want {
		t.Fatalf("fused read observed %d raw events and %+v, serial observed %d and %+v", rawEvents, observer, wantEvents, want)
	}
}

func TestMapReduceAnalyzeFiltersParity(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	const schema = `CREATE TABLE Shop.Counters (label VARCHAR(32), id INT UNSIGNED PRIMARY KEY, n INT);
		CREATE TABLE shop.inventory (sku VARCHAR(16), wh INT, qty INT, PRIMARY KEY (sku, wh));`
	minimal := mustFixturePath(t, "mysql-8.0.46-hot-rows-minimal.binlog")
	minPaths, _, _ := writeScaledBinlogs(t, minimal, 50_000, 1)
	t.Run("fused-schema-file", func(t *testing.T) {
		opts := analyzer.DefaultOptions()
		assertMapReduceParity(t, minPaths, schema, opts)
		assertFullyFused(t, minPaths, opts, analyzeSchemaCatalog(schema, ""))
	})
	full := mustFixturePath(t, "mysql-8.0.46-hot-rows-full.binlog")
	paths, _, _ := writeScaledBinlogs(t, full, 64_000, 1)
	selection := mapReduceFixtureSelection(t, paths[0])
	selector, err := analyzer.ParseGTIDSelector([]string{selection.gtid}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		paths  []string
		schema string
		set    func(*analyzer.Options)
	}{
		{name: "schema-file", paths: []string{minimal, full}, schema: schema, set: func(*analyzer.Options) {}},
		{name: "gtid", paths: paths, set: func(o *analyzer.Options) { o.GTIDSelector = selector }},
		{name: "thread", paths: paths, set: func(o *analyzer.Options) { o.ThreadIDs = []uint32{selection.thread} }},
		{name: "time", paths: paths, set: func(o *analyzer.Options) { o.Start, o.End = &selection.start, &selection.end }},
		{name: "table", paths: paths, set: func(o *analyzer.Options) { o.IncludeTables = []string{selection.table} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := analyzer.DefaultOptions()
			tc.set(&opts)
			if out, err := mapReduceOracleJSON(t, tc.paths, tc.schema, 0, opts); err != nil || !strings.Contains(out, `"transactions": [`) {
				t.Fatalf("selector did not retain report transactions: %v", err)
			}
			assertMapReduceParity(t, tc.paths, tc.schema, opts)
		})
	}
}

func TestMapReduceCorruptSemantics(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	fixture := mustFixturePath(t, "mysql-8.0.46-dml-full.binlog")
	paths, _, _ := writeScaledBinlogs(t, fixture, 65_000, 2)
	early, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	late, err := os.ReadFile(paths[1])
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt the later file as well, then require the first file's error.
	late[len(late)-1] ^= 0xff
	if err := os.WriteFile(paths[1], late, 0o600); err != nil {
		t.Fatal(err)
	}
	offset := 4
	for offset < len(early)/2 {
		offset += int(binary.LittleEndian.Uint32(early[offset+9:]))
	}
	badCRC, badSize := append([]byte(nil), early...), append([]byte(nil), early...)
	badCRC[offset+19] ^= 0xff
	binary.LittleEndian.PutUint32(badSize[offset+9:], 4)
	cases := map[string][]byte{
		"truncated-header": early[:offset+7],
		"truncated-event":  early[:len(early)-1],
		"short-size":       badSize,
		"checksum":         badCRC,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), name+".binlog")
			if err := os.WriteFile(path, body, 0o600); err != nil {
				t.Fatal(err)
			}
			opts := analyzer.DefaultOptions()
			want, wantErr := mapReduceOracleJSON(t, []string{path}, "", 0, opts)
			if kind, _ := ErrorKind(wantErr); kind != clierr.KindCorrupt {
				t.Fatalf("serial result: %v", wantErr)
			}
			got, gotErr := mapReduceOracleJSON(t, []string{path, paths[1]}, "", 8, opts)
			assertMapReduceJSON(t, 8, want, wantErr, got, gotErr)
		})
	}
}

func assertMapReduceParity(t *testing.T, paths []string, schema string, opts analyzer.Options) {
	t.Helper()
	want, wantErr := mapReduceOracleJSON(t, paths, schema, 0, opts)
	for _, workers := range []int{1, 2, 4, 8} {
		got, gotErr := mapReduceOracleJSON(t, paths, schema, workers, opts)
		assertMapReduceJSON(t, workers, want, wantErr, got, gotErr)
	}
}

func assertMapReduceJSON(t *testing.T, workers int, want string, wantErr error, got string, gotErr error) {
	t.Helper()
	if ExitCode(gotErr) != ExitCode(wantErr) {
		t.Fatalf("workers %d: got %v, want %v", workers, gotErr, wantErr)
	}
	if got == want {
		return
	}
	at := 0
	for at < min(len(got), len(want)) && got[at] == want[at] {
		at++
	}
	around := func(s string) string { return s[max(0, at-80):min(len(s), at+160)] }
	t.Fatalf("workers %d differs at byte %d\nmap-reduce: %q\nserial:     %q", workers, at, around(got), around(want))
}

func setMapReduceTestThresholds(t *testing.T, minBytes int64) {
	t.Helper()
	savedMin, savedChunk := mapReduceMinBytes, mapReduceMinChunkBytes
	t.Cleanup(func() { mapReduceMinBytes, mapReduceMinChunkBytes = savedMin, savedChunk })
	mapReduceMinBytes, mapReduceMinChunkBytes = minBytes, 4096
}

func mapReduceOracleJSON(t *testing.T, paths []string, schema string, workers int, opts analyzer.Options) (string, error) {
	t.Helper()
	savedMin, savedChunk := mapReduceMinBytes, mapReduceMinChunkBytes
	defer func() { mapReduceMinBytes, mapReduceMinChunkBytes = savedMin, savedChunk }()
	if workers == 0 {
		mapReduceMinBytes = 1 << 50
	} else {
		mapReduceMinBytes, mapReduceMinChunkBytes = 1, 512
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(workers))
	}
	p := binlog.NewParser()
	run := testAnalysis{parser: p}
	applySchemaCatalog(p, &run.reportOpts, &analyzeOptions{schemaSQL: schema})
	out, _, err := captureStdoutStderrRun(t, func() error { return run.run(paths, opts, "json") })
	if err != nil {
		kind, details := ErrorKind(err)
		out += string(clierr.JSONLine(kind, ExitCode(err), err.Error(), details))
	}
	return out, err
}

type fixtureSelection struct {
	gtid, table string
	thread      uint32
	start, end  time.Time
}

func mapReduceFixtureSelection(t *testing.T, path string) fixtureSelection {
	t.Helper()
	var selected fixtureSelection
	var gtid string
	var thread uint32
	if err := binlog.NewParser().ParseFiles([]string{path}, func(raw binlog.RawEvent) error {
		if raw.GTID != "" {
			gtid, thread = raw.GTID, 0
		}
		if raw.ThreadID != 0 {
			thread = raw.ThreadID
		}
		if binlog.IsRowImageEvent(raw.EventType) {
			if selected.gtid == "" && thread != 0 {
				selected.gtid, selected.thread = gtid, thread
				selected.table = raw.Schema + "." + raw.Table
				selected.start = raw.Timestamp
			}
			selected.end = raw.Timestamp
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if selected.gtid == "" || !selected.end.After(selected.start) {
		t.Fatalf("fixture is missing selector evidence: %+v", selected)
	}
	return selected
}
