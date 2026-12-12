package binlogviz

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"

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
	assertFusedChunks(t, paths, opts, schema, 8)
}

func assertFusedChunks(t *testing.T, paths []string, opts analyzer.Options, schema binlog.FlashSchemaResolver, workers int) int {
	t.Helper()
	setMapReduceTestThresholds(t, 1)
	files, maxChunks := mapAnalysisFiles(paths, workers)
	if maxChunks == 0 {
		t.Skip("mmap unavailable")
	}
	for _, file := range files {
		defer func() { _ = file.file.Close() }()
	}
	chunks := mapAnalysisChunks(files, maxChunks, analysisInput{opts: opts}, schema, workers)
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
	return fused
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

func readMapReduceFixture(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestAnalyzeMapReduceFilteredRowsValidateWireData(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	paths, first := timedFilterFixture(t)
	original := readMapReduceFixture(t, paths[0])
	for _, corrupt := range []string{"crc", "json"} {
		t.Run(corrupt, func(t *testing.T) {
			path := corruptFilteredJSONRow(t, original, corrupt == "json")
			for _, filter := range []string{"table", "dml", "time"} {
				t.Run(filter, func(t *testing.T) {
					opts := analyzer.DefaultOptions()
					switch filter {
					case "table":
						opts.IncludeTables = []string{"aux1.heap"}
					case "dml":
						opts.IncludeDML = []string{"UPDATE"}
					case "time":
						start := first.Add(time.Minute)
						opts.Start = &start
					}
					input := []string{path}
					want, wantErr := mapReduceOracleJSON(t, input, "", 0, opts)
					if kind, _ := ErrorKind(wantErr); kind != clierr.KindCorrupt {
						t.Fatalf("serial result: %v", wantErr)
					}
					got, gotErr := mapReduceOracleJSON(t, input, "", 4, opts)
					assertMapReduceJSON(t, 4, want, wantErr, got, gotErr)
				})
			}
		})
	}
}

func corruptFilteredJSONRow(t *testing.T, source []byte, fixCRC bool) string {
	t.Helper()
	data := bytes.Clone(source)
	for at := 4; at < len(data); {
		end := at + int(binary.LittleEndian.Uint32(data[at+9:]))
		frame := data[at:end]
		if replication.EventType(frame[4]) == replication.WRITE_ROWS_EVENTv2 {
			// The fixture's one-key JSON object has a key offset of 11 within its 16-byte body.
			key := bytes.Index(frame, []byte{17, 0, 0, 0, 0, 1, 0, 16, 0, 11, 0, 3, 0})
			if key < 0 {
				t.Fatal("could not locate the JSON key offset")
			}
			frame[key+9] = 255
			if fixCRC {
				stampRealBytesFrame(frame, 0, uint32(end))
			}
			path := filepath.Join(t.TempDir(), "corrupt-json.binlog")
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
			return path
		}
		at = end
	}
	t.Fatal("fixture has no INSERT frame")
	return ""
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
	want, wantStderr, wantErr := mapReduceOracleOutput(t, paths, schema, 0, opts)
	for _, workers := range []int{1, 2, 4, 8} {
		got, stderr, gotErr := mapReduceOracleOutput(t, paths, schema, workers, opts)
		assertMapReduceJSON(t, workers, want, wantErr, got, gotErr)
		if stderr != wantStderr {
			t.Fatalf("workers %d stderr %q, want %q", workers, stderr, wantStderr)
		}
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
	out, _, err := mapReduceOracleOutput(t, paths, schema, workers, opts)
	return out, err
}

func mapReduceOracleOutput(t *testing.T, paths []string, schema string, workers int, opts analyzer.Options) (string, string, error) {
	t.Helper()
	return mapReduceOracleFormat(t, paths, schema, workers, opts, "json")
}

func mapReduceOracleFormat(t *testing.T, paths []string, schema string, workers int, opts analyzer.Options, format string) (string, string, error) {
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
	out, stderr, err := captureStdoutStderrRun(t, func() error { return run.run(paths, opts, format) })
	if err != nil {
		kind, details := ErrorKind(err)
		out += string(clierr.JSONLine(kind, ExitCode(err), err.Error(), details))
	}
	return out, stderr, err
}

type fixtureSelection struct {
	gtid, table string
	thread      uint32
	start, end  time.Time
}

func mapReduceFixtureSelection(t testing.TB, path string) fixtureSelection {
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

// TestMapReduceFusedGroupSelectors runs the GTID and --thread-id
// selectors through the fused chunk reader and requires byte-for-byte parity
// with serial analysis at every worker count. The fixture's groups carry an
// attributed thread id, so no chunk needs the exact reader.
func TestMapReduceFusedGroupSelectors(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	paths, _, _ := writeScaledBinlogs(t, mustFixturePath(t, "mysql-8.0.46-hot-rows-full.binlog"), 64_000, 2)
	selection := mapReduceFixtureSelection(t, paths[0])
	sid := strings.Split(selection.gtid, ":")[0]
	cases := []struct {
		name string
		set  func(*analyzer.Options)
	}{
		{"gtid-include", func(o *analyzer.Options) { o.GTIDSelector = mustGTIDSelector(t, []string{selection.gtid}, nil) }},
		{"gtid-range", func(o *analyzer.Options) { o.GTIDSelector = mustGTIDSelector(t, []string{sid + ":1-1000000"}, nil) }},
		{"gtid-exclude", func(o *analyzer.Options) { o.GTIDSelector = mustGTIDSelector(t, nil, []string{selection.gtid}) }},
		{"gtid-include-exclude", func(o *analyzer.Options) {
			o.GTIDSelector = mustGTIDSelector(t, []string{sid + ":1-9999"}, []string{sid + ":1-7"})
		}},
		{"thread", func(o *analyzer.Options) { o.ThreadIDs = []uint32{selection.thread} }},
		{"thread-and-gtid", func(o *analyzer.Options) {
			o.ThreadIDs = []uint32{selection.thread}
			o.GTIDSelector = mustGTIDSelector(t, []string{sid + ":1-9999"}, nil)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := analyzer.DefaultOptions()
			tc.set(&opts)
			assertMapReduceParity(t, paths, "", opts)
			assertFullyFused(t, paths, opts, nil)
		})
	}
}

func mustGTIDSelector(t *testing.T, include, exclude []string) *analyzer.GTIDSelector {
	t.Helper()
	selector, err := analyzer.ParseGTIDSelector(include, exclude)
	if err != nil {
		t.Fatal(err)
	}
	return selector
}

// TestAnalyzeMapReduceFusedGroupSelectorFilters combines the group selectors
// with the window, schema/table and DML filters and pins the exit-2 empty
// selection messages and the matched set the report lists.
func TestMapReduceFusedGroupSelectorFilters(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	paths, first := timedFilterFixture(t)
	selection := mapReduceFixtureSelection(t, paths[0])
	sid := strings.Split(selection.gtid, ":")[0]
	inside := []string{sid + ":1-1000000"}
	start, end := first.Add(160*time.Second), first.Add(342*time.Second)
	cases := []struct {
		name string
		set  func(*analyzer.Options)
	}{
		{"gtid-time", func(o *analyzer.Options) {
			o.GTIDSelector, o.Start, o.End = mustGTIDSelector(t, inside, nil), &start, &end
		}},
		{"gtid-table", func(o *analyzer.Options) {
			o.GTIDSelector, o.IncludeTables = mustGTIDSelector(t, inside, nil), []string{"aux1.heap"}
		}},
		{"gtid-dml", func(o *analyzer.Options) {
			o.GTIDSelector, o.IncludeDML = mustGTIDSelector(t, inside, nil), []string{"DELETE"}
		}},
		{"thread-table-dml", func(o *analyzer.Options) {
			o.ThreadIDs, o.IncludeTables, o.IncludeDML = []uint32{selection.thread}, []string{"aux1.heap"}, []string{"DELETE"}
		}},
		{"all", func(o *analyzer.Options) {
			late := start.Add(time.Nanosecond)
			o.GTIDSelector = mustGTIDSelector(t, inside, []string{selection.gtid})
			o.ThreadIDs, o.Start, o.End = []uint32{selection.thread}, &late, &end
			o.IncludeSchemas, o.IncludeTables, o.IncludeDML = []string{"aux1"}, []string{"aux1.heap"}, []string{"DELETE"}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := analyzer.DefaultOptions()
			tc.set(&opts)
			assertMapReduceParity(t, paths, "", opts)
		})
	}
	t.Run("gtid-miss", func(t *testing.T) {
		const missing = "11111111-1111-1111-1111-111111111111:1"
		opts := analyzer.DefaultOptions()
		opts.GTIDSelector = mustGTIDSelector(t, []string{missing}, nil)
		assertMapReduceParity(t, paths, "", opts)
		setMapReduceTestThresholds(t, 1)
		assertFusedEmptyMatch(t, paths, opts, "window matched 0 events", "--include-gtids", missing)
	})
	t.Run("thread-miss", func(t *testing.T) {
		id := strconv.FormatUint(uint64(selection.thread+1), 10)
		opts := analyzer.DefaultOptions()
		opts.ThreadIDs = []uint32{selection.thread + 1}
		assertMapReduceParity(t, paths, "", opts)
		setMapReduceTestThresholds(t, 1)
		assertFusedEmptyMatch(t, paths, opts, "window matched 0 events", "--thread-id", id)
	})
}

func TestMapReduceGroupSelectorMatchesMariaDB(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	for _, fixture := range []string{"mariadb-10.11.14-dml.binlog", "mariadb-11.8.9-wide-full.binlog"} {
		t.Run(fixture, func(t *testing.T) {
			paths := []string{mustFixturePath(t, fixture)}
			ids := fixtureGTIDs(t, paths[0])
			for _, exclude := range [][]string{nil, ids[:1]} {
				opts := analyzer.DefaultOptions()
				opts.GTIDSelector = mustGTIDSelector(t, ids, exclude)
				assertMapReduceParity(t, paths, "", opts)
			}
			if strings.Contains(fixture, "wide") {
				opts := analyzer.DefaultOptions()
				opts.GTIDSelector = mustGTIDSelector(t, ids, nil)
				assertFullyFused(t, paths, opts, nil)
			}
		})
	}
}

// fixtureGTIDs returns the distinct transaction identities of one file.
func fixtureGTIDs(t *testing.T, path string) []string {
	t.Helper()
	seen := make(map[string]struct{})
	var out []string
	if err := binlog.NewParser().ParseFiles([]string{path}, func(raw binlog.RawEvent) error {
		if raw.EventType != "GTID" || raw.GTID == "" {
			return nil
		}
		if _, ok := seen[raw.GTID]; !ok {
			seen[raw.GTID] = struct{}{}
			out = append(out, raw.GTID)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestMapReduceGroupSelectorsValidateExcludedWireData(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	paths, _ := timedFilterFixture(t)
	original := readMapReduceFixture(t, paths[0])
	selection := mapReduceFixtureSelection(t, paths[0])
	for _, corrupt := range []string{"crc", "json"} {
		t.Run(corrupt, func(t *testing.T) {
			input := []string{corruptFilteredJSONRow(t, original, corrupt == "json")}
			for _, threadOnly := range []bool{false, true} {
				opts := analyzer.DefaultOptions()
				if threadOnly {
					opts.ThreadIDs = []uint32{selection.thread + 1}
				} else {
					opts.GTIDSelector = mustGTIDSelector(t, nil, []string{selection.gtid})
				}
				if _, err := mapReduceOracleJSON(t, input, "", 0, opts); ExitCode(err) != 5 {
					t.Fatalf("serial result: %v", err)
				}
				assertMapReduceParity(t, input, "", opts)
			}
		})
	}
}

func TestMapReduceThreadIDDirectStatement(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	paths := []string{mustFixturePath(t, "mysql-8.0.46-hot-rows-full.binlog")}
	opts := analyzer.DefaultOptions()
	opts.ThreadIDs = []uint32{15}
	opts.GTIDSelector = mustGTIDSelector(t, fixtureGTIDs(t, paths[0])[4:5], nil)
	out, err := mapReduceOracleJSON(t, paths, "", 0, opts)
	if err != nil || !strings.Contains(out, "CREATE TABLE shop.counters") {
		t.Fatalf("serial did not retain the direct statement: %v", err)
	}
	assertMapReduceParity(t, paths, "", opts)

	tp := loadSyntheticTemplate(t)
	mixed := filepath.Join(t.TempDir(), "mixed.binlog")
	writeSyntheticFile(t, mixed, func(emit func([]byte)) {
		const txn = 14 // The template gives this transaction thread id 15.
		emit(tp.event(0, txn, txn))
		emit(tp.event(1, txn, txn))
		query := tp.event(1, txn, txn)
		query = append(query[:len(query)-len("BEGIN")-4], "UPDATE shop.counters SET n = 2"...)
		query = append(query, 0, 0, 0, 0)
		binary.LittleEndian.PutUint32(query[9:], uint32(len(query)))
		emit(query)
		for _, kind := range []int{2, 3, 4} {
			emit(tp.event(kind, txn, txn))
		}
	})
	paths = append(paths, mixed)
	opts.GTIDSelector = nil
	_, stderr, err := mapReduceOracleOutput(t, paths, "", 0, opts)
	if err != nil || !strings.Contains(stderr, binlog.StatementOrMixedWarning) {
		t.Fatalf("serial mixed input: %v, stderr %q", err, stderr)
	}
	assertMapReduceParity(t, paths, "", opts)
}

func TestAnalyzeMapReducePositionWindows(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	paths, first := timedFilterFixture(t)
	gtids := fixtureFramePositions(t, paths[0], replication.GTID_EVENT)
	rows := fixtureFramePositions(t, paths[0], replication.DELETE_ROWS_EVENTv2)
	fdeEnd := fixtureFramePositions(t, paths[0], replication.PREVIOUS_GTIDS_EVENT)[0]
	set := mapReduceFixtureSelection(t, paths[0])
	sid, _, _ := strings.Cut(set.gtid, ":")
	start, end := first.Add(160*time.Second), first.Add(342*time.Second)
	for _, tc := range []struct {
		name        string
		start, stop *int64
		replay      int
		match       string
	}{
		{"start", &gtids[12], nil, 0, ""},
		{"stop", nil, &gtids[36], 0, ""},
		{"both", &gtids[12], &gtids[36], 0, ""},
		{"partial-start", &rows[12], nil, 1, `"partial_start"`},
		{"partial-end", nil, &rows[36], 1, `"partial_end"`},
		{"all-filters", &gtids[12], &gtids[36], 0, `"matched_gtid_set"`},
		{"fde-only", int64Pointer(4), &fdeEnd, 0, "window matched 0 events"},
		{"disjoint-time-and-position", &gtids[36], nil, 0, "window matched 0 events"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := analyzer.DefaultOptions()
			opts.StartPosition, opts.StopPosition = tc.start, tc.stop
			if tc.name == "all-filters" {
				opts.Start, opts.End = &start, &end
				opts.IncludeTables, opts.IncludeDML = []string{"aux1.heap"}, []string{"DELETE"}
				opts.GTIDSelector = mustGTIDSelector(t, []string{sid + ":1-1000000"}, []string{set.gtid})
				opts.ThreadIDs = []uint32{set.thread}
			}
			if tc.name == "disjoint-time-and-position" {
				opts.End = &end
			}
			assertPositionParity(t, paths, opts, tc.match, tc.replay)
		})
	}
}

func TestAnalyzeMapReducePositionPayload(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path, _ := writeScaledCompressed(t, 85_000, "")
	paths := []string{path}
	gtids := fixtureFramePositions(t, path, replication.GTID_EVENT)
	payloads := fixtureFramePositions(t, path, replication.TRANSACTION_PAYLOAD_EVENT)
	opts := analyzer.DefaultOptions()
	opts.StartPosition, opts.StopPosition = &gtids[15], &gtids[35]
	t.Run("whole-wrappers", func(t *testing.T) {
		assertPositionParity(t, paths, opts, `"effective_stop_position"`, 0)
	})
	opts.StartPosition = &payloads[15]
	t.Run("start-on-wrapper", func(t *testing.T) {
		assertPositionParity(t, paths, opts, `"partial_start"`, 1)
	})
}

func assertPositionParity(t *testing.T, paths []string, opts analyzer.Options, match string, replay int) {
	t.Helper()
	for _, format := range []string{"json", "text"} {
		want, wantStderr, wantErr := mapReduceOracleFormat(t, paths, "", 0, opts, format)
		wantExit := 0
		if match == "window matched 0 events" {
			wantExit = 2
		}
		if ExitCode(wantErr) != wantExit || format == "json" && !strings.Contains(want, match) {
			t.Fatalf("serial %s: expected exit %d and %q, got %v", format, wantExit, match, wantErr)
		}
		for _, workers := range []int{1, 2, 4, 8} {
			got, stderr, gotErr := mapReduceOracleFormat(t, paths, "", workers, opts, format)
			assertMapReduceJSON(t, workers, want, wantErr, got, gotErr)
			if stderr != wantStderr {
				t.Fatalf("%s with %d workers: stderr %q, want %q", format, workers, stderr, wantStderr)
			}
		}
	}
	setMapReduceTestThresholds(t, 1)
	for _, workers := range []int{1, 2, 4, 8} {
		assertPositionChunks(t, paths, opts, workers, replay)
	}
}

func assertPositionChunks(t *testing.T, paths []string, opts analyzer.Options, workers, wantReplay int) {
	t.Helper()
	files, maxChunks := mapAnalysisFiles(paths, workers)
	if maxChunks == 0 {
		t.Skip("mmap unavailable")
	}
	defer func() { _ = files[0].file.Close() }()
	positions, err := newPositionBoundaryValidator(paths, opts)
	if err != nil {
		t.Fatal(err)
	}
	chunks := mapAnalysisChunks(files, maxChunks, analysisInput{opts: opts}, nil, workers)
	replay := 0
	for _, chunk := range chunks {
		if !chunk.fused {
			replay++
		}
	}
	result, used, err := reduceMappedChunks(nil, chunks, opts.HasGTIDSelectors() || opts.HasThreadIDSelector(), positions)
	if err != nil || !used || replay != wantReplay || len(chunks) != workers {
		t.Fatalf("workers %d: used=%t, chunks=%d (replayed %d, want %d), err=%v", workers, used, len(chunks), replay, wantReplay, err)
	}
	if result.result.MinuteTables != nil {
		defer result.result.MinuteTables.Close()
	}
	assertFusedObservations(t, paths, result.rawEvents, result.observer)
}

func TestAnalyzeMapReducePositionErrors(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	paths, _ := timedFilterFixture(t)
	image := readMapReduceFixture(t, paths[0])
	gtids := fixtureFramePositions(t, paths[0], replication.GTID_EVENT)
	for _, tc := range []struct {
		name        string
		path        string
		start, stop *int64
		exit        int
		message     string
	}{
		{"not-boundary", paths[0], int64Pointer(gtids[9] + 1), nil, 3, "not an exact event boundary"},
		{"past-eof", paths[0], nil, int64Pointer(int64(len(image)) + 1), 3, "out of range"},
		{"start-below-header", paths[0], int64Pointer(2), nil, 1, "before the first binlog event boundary"},
		{"stop-below-header", paths[0], nil, int64Pointer(3), 1, "before the first binlog event boundary"},
		{"crc-outside", corruptFilteredJSONRow(t, image, false), &gtids[9], nil, 5, "CRC32"},
		{"json-outside", corruptFilteredJSONRow(t, image, true), &gtids[9], nil, 5, "JSON"},
		{"corruption-before-boundary-check", corruptFilteredJSONRow(t, image, false), int64Pointer(gtids[9] + 1), nil, 5, "CRC32"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := analyzer.DefaultOptions()
			opts.StartPosition, opts.StopPosition = tc.start, tc.stop
			input := []string{tc.path}
			_, err := mapReduceOracleJSON(t, input, "", 0, opts)
			if ExitCode(err) != tc.exit || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("serial error: %v, want exit %d and %q", err, tc.exit, tc.message)
			}
			assertMapReduceParity(t, input, "", opts)
		})
	}
	for _, stop := range []string{"5", "4"} {
		code, _, stderr := runRoot(t, "--quiet", "analyze", paths[0], "--start-position", "5", "--stop-position", stop)
		if code != 3 || strings.TrimSpace(stderr) != "Error: --stop-position must be greater than --start-position" {
			t.Fatalf("reversed range: exit %d, %q", code, stderr)
		}
	}
}
