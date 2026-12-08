package binlogviz

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/spf13/cobra"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/clierr"
	"binlogviz/internal/detailstore"
	"binlogviz/internal/flashback"
	"binlogviz/internal/redo"
	"binlogviz/internal/report"
)

const predicateWideFixture = "mysql-8.4.11-wide-full.binlog"

func TestPredicatePushdownCLIParity(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	schema := filepath.Join(t.TempDir(), "schema.sql")
	const counters = "CREATE TABLE shop.counters (label VARCHAR(32) NOT NULL, id INT UNSIGNED PRIMARY KEY, n INT NOT NULL);"
	if err := os.WriteFile(schema, []byte(counters), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, command, fixture string
		flags                  []string
		code                   int
		contains               string
	}{
		{"guard with where", "flashback", predicateWideFixture,
			[]string{"--include-table", "shop.heap", "--conflict", "guard", "--where", "id = 1"}, 0, "INSERT INTO `shop`.`heap`"},
		{"plan with partial transaction selection", "flashback", predicateWideFixture,
			[]string{"--include-table", "heap", "--plan"}, 0, `"plan_version": 2`},
		{"matching rows outside the GTID selection still conflict", "flashback", "mysql-8.0.46-hot-rows-full.binlog",
			[]string{"--include-table", "shop.counters", "--include-gtids", "87adba67-c25d-11f1-ba98-822b383dbcd0:8", "--plan"}, 7, `"later_gtid": "87adba67-c25d-11f1-ba98-822b383dbcd0:11"`},
		{"DDL refers to selected table in later rename pair", "flashback", "mysql-8.4.11-ddlfilter-rename-swap-later.binlog",
			[]string{"--include-table", "rn.t1", "--plan"}, 6, `"reason": "ddl_in_range"`},
		{"schema file resolves MINIMAL names", "flashback", "mysql-8.0.46-hot-rows-minimal.binlog",
			[]string{"--include-table", "shop.counters", "--exclude-gtids", "87adba67-c25d-11f1-ba98-822b383dbcd0:1-7", "--schema-file", schema}, 0, "`shop`.`counters`"},
		{"MariaDB emits the MariaDB apply dialect", "flashback", "mariadb-10.11.19-wide-full.binlog",
			[]string{"--include-table", "shop.heap"}, 0, "GET DIAGNOSTICS @binlogviz_ncond = NUMBER;"},
		{"redo retains matching SQL", "redo", predicateWideFixture,
			[]string{"--include-schema", "shop", "--exclude-table", "wide"}, 0, "DELETE FROM `shop`.`heap`"},
		{"redo refuses missing column names", "redo", "mysql-8.0.46-dml-minimal.binlog",
			[]string{"--include-table", "shop.orders"}, 6, ""},
		{"analyze retains matching row images", "analyze", predicateWideFixture,
			[]string{"--show-rows", "--format", "json", "--include-table", " `shop` . `heap` "}, 0, `"before":`},
		{"analyze excludes other schemas", "analyze", "mysql-8.0.46-hot-rows-full.binlog",
			[]string{"--show-rows", "--format", "json", "--include-schema", "shop", "--exclude-table", "shop.counters,heap"}, 0, `"before":`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertPredicateCLIParity(t, tc.command, mustFixturePath(t, tc.fixture), tc.flags, tc.code, tc.contains)
		})
	}
}

func TestPredicatePushdownPreservesCaseFoldedConflicts(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := predicateCaseVariantFixture(t)
	// analyzer.Analyzer.consume calls observeSink before rejectsWorkload.
	// flashback.rowKeyHash folds identifiers, so the later excluded spelling
	// still conflicts with the selected spelling's keys.
	for _, tc := range []struct {
		name     string
		flags    []string
		code     int
		contains string
	}{
		{"refuse case variant", []string{"--include-table", "shop.wide", "--plan"}, 7, `"table": "shop.Wide"`},
		{"guard case variant", []string{"--include-table", "shop.wide", "--conflict", "guard", "--plan"}, 0, `"table": "shop.Wide"`},
		{"retain conflicts even with an exact exclusion", []string{"--exclude-table", "shop.Wide,shop.heap", "--plan"}, 7, `"table": "shop.Wide"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertPredicateCLIParity(t, "flashback", path, tc.flags, tc.code, tc.contains)
		})
	}
}

func assertPredicateCLIParity(t *testing.T, command, path string, flags []string, code int, contains string) {
	t.Helper()
	gotCode, got, stderr := runRoot(t, append([]string{"--error-format=json", "--quiet", command, path}, flags...)...)
	want, _, wantErr := captureStdoutStderrRun(t, func() error { return predicateLegacyCLI(t, command, path, flags) })
	if wantCode := ExitCode(wantErr); gotCode != code || wantCode != code {
		t.Fatalf("pushdown exit %d (%s), full decode exit %d (%v), want %d", gotCode, stderr, wantCode, wantErr, code)
	}
	if got != want {
		i := 0
		for i < min(len(got), len(want)) && got[i] == want[i] {
			i++
		}
		sample := func(s string) string { return s[max(0, i-60):min(len(s), i+160)] }
		t.Fatalf("stdout differs at byte %d\npushdown: %q\nfull decode: %q", i, sample(got), sample(want))
	}
	if !strings.Contains(got, contains) {
		t.Fatalf("stdout is missing %q\n%s", contains, got)
	}
	if wantErr != nil {
		kind, details := ErrorKind(wantErr)
		wantJSON := strings.TrimSpace(string(clierr.JSONLine(kind, code, wantErr.Error(), details)))
		if gotJSON := lastJSONLine(stderr); gotJSON != wantJSON {
			t.Fatalf("errors differ\npushdown: %s\nfull decode: %s", gotJSON, wantJSON)
		}
	}
}

// predicateLegacyCLI uses the regular streaming pipeline with full capture and
// no parser filter. The command above runs the same selections with pushdown.
func predicateLegacyCLI(t *testing.T, command, path string, flags []string) error {
	t.Helper()
	var opts analyzeOptions
	cmd := &cobra.Command{}
	switch command {
	case "flashback":
		registerFlashbackFlags(cmd, &opts)
	case "redo":
		registerRedoFlags(cmd, &opts)
	case "analyze":
		registerAnalyzeFlags(cmd, &opts)
	}
	if err := cmd.ParseFlags(flags); err != nil {
		t.Fatal(err)
	}
	markAnalyzeFlagsChanged(cmd, &opts)
	if err := readAnalyzeSchemaFile(&opts); err != nil {
		t.Fatal(err)
	}
	if err := compileWhereFlag(&opts); err != nil {
		t.Fatal(err)
	}
	selection := buildAnalyzerOptions(&opts, time.Time{}, time.Time{})
	gtids, err := buildGTIDSelector(&opts)
	if err != nil {
		t.Fatal(err)
	}
	selection.GTIDSelector = gtids
	p := binlog.NewParser()
	format, output, reportOpts := "text", sqlOutput{}, report.Options{}
	switch command {
	case "flashback":
		output.flashback = flashback.New(flashbackPlannerOptions(selection, &opts))
		defer output.flashback.Close()
		selection.EventSink = output.flashback
	case "redo":
		output.redo = redo.New(redo.Options{SchemaSQL: opts.schemaSQL, SchemaFileDB: opts.schemaFileDB, Where: opts.whereExpr})
		defer output.redo.Close()
		selection.EventSink = output.redo
	case "analyze":
		format = opts.format
		reportOpts, err = buildReportOptions(&opts)
		if err != nil {
			t.Fatal(err)
		}
		reportOpts.ShowRows = opts.showRows
		enableRowImageCapture(&selection, &opts, reportOpts)
	}
	applySchemaCatalog(p, &reportOpts, &opts)
	if command == "analyze" {
		p = predicateLegacyRowImages{p, p.(binlog.RowImageParser), p.(binlog.ProgressParser)}
	}
	paths := []string{path}
	return runAnalysisStreamingFastWithOutput(paths, selection, reportOpts, format, p, func(o analyzer.Options, _ *detailstore.DuckDBStore) commandAnalyzer {
		return analyzer.New(o)
	}, createDuckDBTempStore, "", nil, fileCoverageForPaths(paths), "", "", outputDestination{}, nil, output)
}

type predicateLegacyRowImages struct {
	binlog.Parser
	binlog.RowImageParser
	binlog.ProgressParser
}

func predicateCaseVariantFixture(t *testing.T) string {
	t.Helper()
	paths, _, _ := writeScaledBinlogs(t, mustFixturePath(t, predicateWideFixture), 3_000, 1)
	data, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	committed, changed := false, 0
	for pos := binlogHeaderPosition; pos < int64(len(data)); {
		size := int64(binary.LittleEndian.Uint32(data[pos+9:]))
		frame := data[pos : pos+size]
		switch replication.EventType(frame[4]) {
		case replication.XID_EVENT:
			committed = true
		case replication.TABLE_MAP_EVENT:
			if at := bytes.Index(frame, []byte("wide\x00")); committed && at >= 0 {
				frame[at] = 'W'
				stampRealBytesFrame(frame, 0, uint32(pos+size))
				changed++
			}
		}
		pos += size
	}
	if changed == 0 {
		t.Fatal("no later shop.wide table maps")
	}
	if err := os.WriteFile(paths[0], data, 0o600); err != nil {
		t.Fatal(err)
	}
	return paths[0]
}

func BenchmarkFlashbackSelectiveTablePushdown(b *testing.B) {
	fixture := filepath.Join("..", "..", "internal", "binlog", "testdata", predicateWideFixture)
	paths, size, repeats := writeScaledBinlogs(b, fixture, 8<<20, 1)
	for _, mode := range []struct {
		name     string
		pushdown bool
	}{{"off", false}, {"on", true}} {
		b.Run(mode.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(size)
			for range b.N {
				rows, err := benchmarkSelectiveFlashback(paths, mode.pushdown)
				if err != nil || rows != int64(repeats) {
					b.Fatalf("undo rows: got %d, want %d, error %v", rows, repeats, err)
				}
			}
		})
	}
}

func benchmarkSelectiveFlashback(paths []string, pushdown bool) (int64, error) {
	p := binlog.NewParser()
	p.(binlog.FlashbackParser).SetCaptureFlashback(true)
	opts := analyzer.DefaultOptions()
	opts.IncludeTables = []string{"shop.heap"}
	if pushdown {
		configureRowFilter(p, opts)
	}
	planner := flashback.New(flashbackPlannerOptions(opts, &analyzeOptions{}))
	defer planner.Close()
	opts.EventSink = planner
	if _, err := analyzeFilesFast(analysisInput{paths: paths, opts: opts, parser: p, serial: true}, analyzer.New(opts)); err != nil {
		return 0, err
	}
	return planner.WriteTo(io.Discard)
}
