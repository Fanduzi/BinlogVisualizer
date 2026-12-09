package binlogviz

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"

	"binlogviz/internal/analyzer"
)

// TestAnalyzeGTIDFilterRetainedHeap is the E1 bound for analyze under
// --include-gtids / --exclude-gtids (#376). Before #376 the analyzer held
// every in-window event of the open group until the group closed (about
// 4.3KB per event), so one large transaction could exhaust memory.
//
// The child measures live heap the way TestAnalyzeRetainedHeap does (see
// sampledAnalyzer), on synthetic MySQL 8.0 binlogs from the hot-rows fixture:
//
//   - many: 25k and then 100k one-row transactions, --include-gtids
//     selecting the same 2000 of them. The 100k run may peak at most
//     maxAnalyzeExtraHeap above the 25k run.
//   - giant: one transaction of 75k and then 300k UPDATE_ROWS events (each
//     after its TABLE_MAP), selected by --include-gtids, and the 300k one
//     also with --exclude-gtids of another GTID. Each 300k run may peak at
//     most maxAnalyzeExtraHeap above the 75k run.
//
// The matched set is fixed on purpose: JSON selection.matched_gtids lists
// every matched GTID, so that list grows with the matches, like the alerts
// list grows with alerts.
//
// It runs in the plain `go test ./...` of CI's verify job and does not skip
// under -race.
func TestAnalyzeGTIDFilterRetainedHeap(t *testing.T) {
	switch mode := os.Getenv("BINLOGVIZ_ANAMEM_GTID"); mode {
	case "child":
		analyzeGTIDMemChild(t)
		return
	case "":
	default:
		t.Fatalf("BINLOGVIZ_ANAMEM_GTID=%q: only this test sets it, to child", mode)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestAnalyzeGTIDFilterRetainedHeap$", "-test.count=1", "-test.v")
	cmd.Env = append(os.Environ(),
		"BINLOGVIZ_ANAMEM_GTID=child",
		"GOMEMLIMIT=256MiB",
	)
	out, err := cmd.CombinedOutput()
	t.Logf("%s", out)
	if err != nil {
		t.Fatalf("analyze retained heap grows under GTID filters: %v\n%s", err, out)
	}
	if strings.Count(string(out), "anamem-gtid case=") != 5 || !strings.Contains(string(out), "--- PASS: TestAnalyzeGTIDFilterRetainedHeap") {
		t.Fatalf("child did not measure every run and pass:\n%s", out)
	}
}

func analyzeGTIDMemChild(t *testing.T) {
	t.Helper()
	tp := loadSyntheticTemplate(t)
	dir := t.TempDir()
	selector := func(include, exclude []string) analyzer.Options {
		sel, err := analyzer.ParseGTIDSelector(include, exclude)
		if err != nil {
			t.Fatal(err)
		}
		opts := analyzer.DefaultOptions()
		opts.GTIDSelector = sel
		return opts
	}
	sid := tp.sid()
	const picked = 2000
	many := selector([]string{fmt.Sprintf("%s:1-%d", sid, picked)}, nil)
	first := selector([]string{sid + ":1"}, nil)
	notOther := selector([]string{sid + ":1"}, []string{sid + ":2"})

	run := func(name, file string, opts analyzer.Options, wantTxns, wantRows int) analyzeMemRun {
		path := filepath.Join(dir, file)
		r := measureAnalyzeHeap(t, path, opts, wantTxns)
		if r.rows != wantRows || r.matched != wantTxns {
			t.Fatalf("%s: %d rows and %d matched GTIDs, want %d and %d", name, r.rows, r.matched, wantRows, wantTxns)
		}
		fmt.Printf("anamem-gtid case=%s events=%d samples=%d peak_bytes=%d\n", name, r.events, r.samples, r.peak)
		return r
	}
	limit := func(what string, base, big analyzeMemRun, units int, unit string) {
		extra := int64(big.peak) - int64(base.peak)
		per := float64(extra) / float64(units)
		fmt.Printf("anamem-gtid %s extra_heap=%d per_%s=%.2f limit=%d\n", what, extra, unit, per, maxAnalyzeExtraHeap)
		if extra > maxAnalyzeExtraHeap {
			t.Fatalf("%s: analyze live heap grew %d bytes (%d -> %d; %.1f bytes/%s); limit %d bytes",
				what, extra, base.peak, big.peak, per, unit, maxAnalyzeExtraHeap)
		}
	}

	for _, n := range []int{picked, 25000, 100000} {
		writeSyntheticFile(t, filepath.Join(dir, fmt.Sprintf("many.%d", n)), func(emit func([]byte)) {
			for i := 0; i < n; i++ {
				for j := range tp.tmpl {
					emit(tp.event(j, i, i))
				}
			}
		})
	}
	measureAnalyzeHeap(t, filepath.Join(dir, fmt.Sprintf("many.%d", picked)), many, picked) // warm-up
	small := run("many-25k", "many.25000", many, picked, picked)
	large := run("many-100k", "many.100000", many, picked, picked)
	limit("many", small, large, 75000, "txn")

	const giantBase, giantN = 75000, 300000
	for _, n := range []int{giantBase, giantN} {
		writeSyntheticFile(t, filepath.Join(dir, fmt.Sprintf("giant.%d", n)), func(emit func([]byte)) {
			emit(tp.event(0, 0, 0)) // GTID :1
			emit(tp.event(1, 0, 0)) // BEGIN
			for r := 0; r < n; r++ {
				emit(tp.event(2, 0, r)) // TABLE_MAP
				emit(tp.event(3, 0, r)) // UPDATE_ROWS, primary key r+1
			}
			emit(tp.event(4, 0, 0)) // XID
			for j := range tp.tmpl {
				emit(tp.event(j, 1, n)) // GTID :2, one row
			}
		})
	}
	giantSmall := run("giant-75k", "giant.75000", first, 1, giantBase)
	giantLarge := run("giant-300k", "giant.300000", first, 1, giantN)
	giantExcl := run("giant-300k-exclude", "giant.300000", notOther, 1, giantN)
	if giantLarge.events < 2*giantN {
		t.Fatalf("giant transaction had %d events, want at least %d", giantLarge.events, 2*giantN)
	}
	limit("giant", giantSmall, giantLarge, giantN-giantBase, "event")
	limit("giant-exclude", giantSmall, giantExcl, giantN-giantBase, "event")
}

func writeSyntheticFile(t *testing.T, path string, body func(emit func([]byte))) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	out := bufio.NewWriterSize(f, 1<<20)
	emit := loadSyntheticTemplate(t).writer(t, out)
	body(emit)
	if err := out.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestAnalyzeMatchedGTIDSetHeap is the E1 bound for the matched GTID evidence
// under GTID selectors (#379). selection.matched_gtid_set is an interval set,
// so memory grows with the gaps between matched GTIDs, not with matches.
//
// The child writes synthetic MySQL 8.0 binlogs of 262,144 and 1,048,576
// transactions (GTID, BEGIN, XID; every 1024th of the first 262,144 also has
// its TABLE_MAP and UPDATE_ROWS, so both files report the same 256 row
// transactions and differ only in matched GTIDs) and measures live heap as
// TestAnalyzeRetainedHeap does, under two selectors that match nearly every
// transaction with a fixed number of gaps:
//
//   - exclude-one: --exclude-gtids of a single GTID (2 intervals).
//   - gappy: --include-gtids covering everything and --exclude-gtids of three
//     GTIDs (4 intervals).
//
// The 1M run may peak at most maxAnalyzeExtraHeap above the 262k run. Before
// #379 every matched GTID stayed in a map until the report was built (about
// 200 bytes each), so the extra 786k matches cost about 150MB.
func TestAnalyzeMatchedGTIDSetHeap(t *testing.T) {
	switch mode := os.Getenv("BINLOGVIZ_ANAMEM_MATCHED"); mode {
	case "child":
		analyzeMatchedGTIDMemChild(t)
		return
	case "":
	default:
		t.Fatalf("BINLOGVIZ_ANAMEM_MATCHED=%q: only this test sets it, to child", mode)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestAnalyzeMatchedGTIDSetHeap$", "-test.count=1", "-test.v")
	cmd.Env = append(os.Environ(),
		"BINLOGVIZ_ANAMEM_MATCHED=child",
		"GOMEMLIMIT=256MiB",
	)
	out, err := cmd.CombinedOutput()
	t.Logf("%s", out)
	if err != nil {
		t.Fatalf("analyze heap grows with matched GTIDs: %v\n%s", err, out)
	}
	if strings.Count(string(out), "anamem-matched case=") != 4 || !strings.Contains(string(out), "--- PASS: TestAnalyzeMatchedGTIDSetHeap") {
		t.Fatalf("child did not measure every run and pass:\n%s", out)
	}
}

func analyzeMatchedGTIDMemChild(t *testing.T) {
	t.Helper()
	tp := loadSyntheticTemplate(t)
	sid := tp.sid()
	dir := t.TempDir()
	const smallN, largeN, rowsEvery = 1 << 18, 1 << 20, 1024
	write := func(n int) string {
		path := filepath.Join(dir, fmt.Sprintf("matched.%d", n))
		writeSyntheticFile(t, path, func(emit func([]byte)) {
			for i := 0; i < n; i++ {
				emit(tp.event(0, i, i))
				emit(tp.event(1, i, i))
				if i%rowsEvery == 0 && i < smallN {
					emit(tp.event(2, i, i))
					emit(tp.event(3, i, i))
				}
				emit(tp.event(4, i, i))
			}
		})
		return path
	}
	type selCase struct {
		name             string
		include, exclude []string
		excluded         int
		set              func(n int) string
	}
	cases := []selCase{
		{"exclude-one", nil, []string{sid + ":5"}, 1,
			func(n int) string { return fmt.Sprintf("%s:1-4:6-%d", sid, n) }},
		{"gappy", []string{sid + ":1-9999999"}, []string{sid + ":7:77:777"}, 3,
			func(n int) string { return fmt.Sprintf("%s:1-6:8-76:78-776:778-%d", sid, n) }},
	}
	runs := map[string]analyzeMemRun{}
	for _, n := range []int{smallN, largeN} {
		path := write(n)
		const withRows = smallN / rowsEvery
		for _, c := range cases {
			sel, err := analyzer.ParseGTIDSelector(c.include, c.exclude)
			if err != nil {
				t.Fatal(err)
			}
			opts := analyzer.DefaultOptions()
			opts.GTIDSelector = sel
			if n == smallN && c.name == cases[0].name {
				measureAnalyzeHeap(t, path, opts, withRows) // warm-up
			}
			r := measureAnalyzeHeap(t, path, opts, withRows)
			if r.matched != n-c.excluded || len(r.set) != 1 || r.set[0] != c.set(n) {
				t.Fatalf("%s n=%d: matched %d set %v, want %d and %s", c.name, n, r.matched, r.set, n-c.excluded, c.set(n))
			}
			fmt.Printf("anamem-matched case=%s txns=%d matched=%d events=%d samples=%d peak_bytes=%d\n", c.name, n, r.matched, r.events, r.samples, r.peak)
			runs[fmt.Sprintf("%s/%d", c.name, n)] = r
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range cases {
		small, large := runs[fmt.Sprintf("%s/%d", c.name, smallN)], runs[fmt.Sprintf("%s/%d", c.name, largeN)]
		extra := int64(large.peak) - int64(small.peak)
		per := float64(extra) / float64(largeN-smallN)
		fmt.Printf("anamem-matched %s extra_heap=%d per_match=%.2f limit=%d\n", c.name, extra, per, maxAnalyzeExtraHeap)
		if extra > maxAnalyzeExtraHeap {
			t.Fatalf("%s: analyze live heap grew %d bytes from %d to %d matched transactions (%.1f bytes/match); limit %d bytes",
				c.name, extra, smallN-c.excluded, largeN-c.excluded, per, maxAnalyzeExtraHeap)
		}
	}
}

func TestMapReduceMatchedGTIDIntervalCeiling(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	tp := loadSyntheticTemplate(t)
	for _, flavor := range []string{"mysql", "mariadb"} {
		t.Run(flavor, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "binlog.000001")
			var exclude string
			if flavor == "mysql" {
				exclude = tp.sid() + ":2"
				writeSyntheticFile(t, path, func(emit func([]byte)) {
					for i := range analyzer.MatchedGTIDIntervalLimit + 1 {
						emit(tp.event(0, i*2, 0))
						emit(tp.event(4, i, 0))
					}
				})
			} else {
				exclude = "0-7-2"
				writeSparseMariaDBGTIDs(t, path)
			}
			opts := analyzer.DefaultOptions()
			opts.GTIDSelector = mustGTIDSelector(t, nil, []string{exclude})
			paths := []string{path}
			_, err := mapReduceOracleJSON(t, paths, "", 0, opts)
			_, details := ErrorKind(err)
			if ExitCode(err) != 10 || details["reason"] != "matched_gtid_intervals" ||
				details["limit"] != 100_000 || details["intervals"] != 100_001 {
				t.Fatalf("serial ceiling: %v (%v)", err, details)
			}
			assertMapReduceParity(t, paths, "", opts)
		})
	}
}

func writeSparseMariaDBGTIDs(t *testing.T, path string) {
	t.Helper()
	data := readMapReduceFixture(t, mustFixturePath(t, "mariadb-11.8.9-wide-full.binlog"))
	tp := syntheticTemplate{magic: data[:4]}
	var gtid, xid []byte
	for at := 4; at < len(data); {
		end := at + int(binary.LittleEndian.Uint32(data[at+9:]))
		frame := data[at:end]
		switch replication.EventType(frame[4]) {
		case replication.FORMAT_DESCRIPTION_EVENT:
			tp.header = append(tp.header, frame)
		case replication.MARIADB_GTID_EVENT:
			gtid = bytes.Clone(frame)
		case replication.XID_EVENT:
			xid = bytes.Clone(frame)
		}
		at = end
	}
	if gtid == nil || xid == nil {
		t.Fatal("expected a MariaDB GTID and XID")
	}
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	out := bufio.NewWriterSize(file, 1<<20)
	emit := tp.writer(t, out)
	for i := range analyzer.MatchedGTIDIntervalLimit + 1 {
		binary.LittleEndian.PutUint64(gtid[replication.EventHeaderSize:], uint64(i*2+1))
		emit(gtid)
		emit(xid)
	}
	if err := out.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}
