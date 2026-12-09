package binlogviz

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/klauspost/compress/zstd"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/model"
)

func BenchmarkRealBytesSmallTxn(b *testing.B) {
	benchmarkRealBytes(b, "mysql-8.0.46-hot-rows-full.binlog", 10_000_000, 1)
}

func BenchmarkRealBytesBatchDML(b *testing.B) {
	benchmarkRealBytes(b, "mysql-8.0.46-dml-full.binlog", 20_000_000, 1)
}

func BenchmarkRealBytesWideSchema(b *testing.B) {
	benchmarkRealBytes(b, "mysql-8.4.11-wide-full.binlog", 10_000_000, 1)
}

func BenchmarkRealBytesMultiFile(b *testing.B) {
	benchmarkRealBytes(b, "mysql-8.0.46-dml-full.binlog", 5_000_000, 4)
}

func BenchmarkRealBytesCompressed(b *testing.B) {
	benchmarkRealBytes(b, "mysql80_transaction_payload.binlog", 10_000_000, 1)
}

// BenchmarkRealBytesUniqueLiterals rewrites a numeric literal in every copied
// statement, so the raw-SQL fingerprint cache misses on every transaction and
// the benchmark measures tokenization rather than a cache hit.
func BenchmarkRealBytesUniqueLiterals(b *testing.B) {
	b.Run("BatchDML", func(b *testing.B) {
		benchmarkRealBytesWorkload(b, "mysql-8.0.46-dml-full.binlog", 20_000_000, 1, true)
	})
	b.Run("WideSchema", func(b *testing.B) {
		benchmarkRealBytesWorkload(b, "mysql-8.4.11-wide-full.binlog", 10_000_000, 1, true)
	})
}

func benchmarkRealBytes(b *testing.B, fixture string, target, fileCount int) {
	b.Helper()
	benchmarkRealBytesWorkload(b, fixture, target, fileCount, false)
}

func benchmarkRealBytesWorkload(b *testing.B, fixture string, target, fileCount int, uniqueLiterals bool) {
	b.Helper()
	path := filepath.Join("..", "..", "internal", "binlog", "testdata", fixture)
	original, err := analyzeRealBytesOnce([]string{path})
	if err != nil {
		b.Fatalf("analyze source fixture: %v", err)
	}
	start := time.Now()
	paths, total, repeats := writeScaledBinlogsWithSQL(b, path, target, fileCount, uniqueLiterals)
	elapsed := time.Since(start)
	result, err := analyzeRealBytesOnce(paths)
	if err != nil {
		b.Fatalf("analyze scaled fixture: %v", err)
	}
	wantTxns, wantRows := original.TotalTransactions*repeats, original.TotalRows*repeats
	if wantTxns == 0 || wantRows == 0 || result.TotalTransactions != wantTxns || result.TotalRows != wantRows {
		b.Fatalf("scaled %s: got %d transactions and %d rows, want %d and %d", fixture, result.TotalTransactions, result.TotalRows, wantTxns, wantRows)
	}
	b.Logf("scaled %d bytes in %v, verified %d transactions and %d rows", total, elapsed, wantTxns, wantRows)
	b.SetBytes(total)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := analyzeRealBytesOnce(paths); err != nil {
			b.Fatalf("analyze: %v", err)
		}
	}
}

func BenchmarkRealBytesFiltered(b *testing.B) {
	fixture := filepath.Join("..", "..", "internal", "binlog", "testdata", "mysql-8.4.11-wide-full.binlog")
	paths, size, _ := writeScaledBinlogs(b, fixture, 20_000_000, 1)
	selection := mapReduceFixtureSelection(b, paths[0])
	gtids := fixtureFramePositions(b, paths[0], replication.GTID_EVENT)
	startPosition, stopPosition := gtids[45*len(gtids)/100], gtids[55*len(gtids)/100]
	duration := selection.end.Sub(selection.start)
	start, end := selection.start.Add(45*duration/100), selection.end.Add(-45*duration/100)
	selector, err := analyzer.ParseGTIDSelector([]string{selection.gtid + "-999999999"}, []string{selection.gtid})
	if err != nil {
		b.Fatal(err)
	}
	cases := []struct {
		name string
		set  func(*analyzer.Options)
	}{
		{"GTID", func(o *analyzer.Options) { o.GTIDSelector = selector }},
		{"ThreadID", func(o *analyzer.Options) { o.ThreadIDs = []uint32{selection.thread} }},
		{"Table", func(o *analyzer.Options) { o.IncludeTables = []string{"shop.heap"} }},
		{"DML", func(o *analyzer.Options) { o.IncludeDML = []string{"DELETE"} }},
		{"TimeWindow", func(o *analyzer.Options) { o.Start, o.End = &start, &end }},
		{"PositionWindow", func(o *analyzer.Options) { o.StartPosition, o.StopPosition = &startPosition, &stopPosition }},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			opts := analyzer.DefaultOptions()
			tc.set(&opts)
			b.SetBytes(size)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				summary, err := analyzeRealBytesWithOptions(paths, opts)
				if err != nil || summary.TotalRows == 0 {
					b.Fatalf("filtered analyze: %d rows, %v", summary.TotalRows, err)
				}
			}
		})
	}
}

// fixtureFramePositions finds physical positions in the generated fixtures,
// including frames with deliberately corrupt bodies.
func fixtureFramePositions(t testing.TB, path string, kind replication.EventType) []int64 {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var positions []int64
	for pos := len(replication.BinLogFileHeader); pos < len(data); {
		if replication.EventType(data[pos+4]) == kind {
			positions = append(positions, int64(pos))
		}
		pos += int(binary.LittleEndian.Uint32(data[pos+9:]))
	}
	return positions
}

func analyzeRealBytesOnce(paths []string) (model.WorkloadSummary, error) {
	return analyzeRealBytesWithOptions(paths, analyzer.DefaultOptions())
}

func analyzeRealBytesWithOptions(paths []string, opts analyzer.Options) (model.WorkloadSummary, error) {
	positions, err := newPositionBoundaryValidator(paths, opts)
	if err != nil {
		return model.WorkloadSummary{}, err
	}
	files, err := analyzeFilesFast(analysisInput{paths: paths, opts: opts, parser: binlog.NewParser(), positions: positions}, analyzer.New(opts))
	if err != nil {
		return model.WorkloadSummary{}, err
	}
	if files.result.MinuteTables != nil {
		files.result.MinuteTables.Close()
	}
	return files.result.Summary, nil
}

func writeScaledBinlogs(b testing.TB, path string, target, fileCount int) ([]string, int64, int) {
	b.Helper()
	return writeScaledBinlogsWithSQL(b, path, target, fileCount, false)
}

func writeScaledBinlogsWithSQL(b testing.TB, path string, target, fileCount int, uniqueLiterals bool) ([]string, int64, int) {
	b.Helper()
	source, err := os.ReadFile(path)
	if err != nil {
		b.Fatal(err)
	}
	prefix, frames, timestampStride := repeatableBinlogFrames(b, source)
	repeatBytes := 0
	for _, frame := range frames {
		repeatBytes += len(frame)
	}
	repeats := (target - len(prefix) + repeatBytes - 1) / repeatBytes
	dir := b.TempDir()
	paths := make([]string, fileCount)
	image := make([]byte, 0, len(prefix)+repeats*repeatBytes)
	gno := binary.LittleEndian.Uint64(frames[0][benchmarkGNOOffset:])
	literal := int64(10_000_000)
	var total int64
	for i := range paths {
		image = append(image[:0], prefix...)
		for copyIndex := range repeats {
			shift := uint32(i*repeats+copyIndex+1) * timestampStride
			for _, frame := range frames {
				start := len(image)
				kind := replication.EventType(frame[4])
				if uniqueLiterals && kind == replication.ROWS_QUERY_EVENT {
					image = appendUniqueStatement(b, image, frame, literal)
					literal++
				} else {
					image = append(image, frame...)
				}
				if kind == replication.GTID_EVENT {
					binary.LittleEndian.PutUint64(image[start+benchmarkGNOOffset:], gno)
					shiftFixtureCommitTimes(image[start:], shift)
					gno++
				}
				stampRealBytesFrame(image[start:], shift, uint32(len(image)))
			}
		}
		paths[i] = filepath.Join(dir, fmt.Sprintf("mysql-bin.%06d", i+1))
		if err := os.WriteFile(paths[i], image, 0o600); err != nil {
			b.Fatal(err)
		}
		total += int64(len(image))
	}
	return paths, total, repeats * fileCount
}

// The fixtures use untagged MySQL GTIDs. The flags byte and 16-byte SID
// precede the GNO in the event body.
const benchmarkGNOOffset = replication.EventHeaderSize + 1 + 16

func repeatableBinlogFrames(b testing.TB, source []byte) ([]byte, [][]byte, uint32) {
	b.Helper()
	var prefix []byte
	var frames [][]byte
	var first, last uint32
	for offset := len(replication.BinLogFileHeader); offset < len(source); {
		size := int(binary.LittleEndian.Uint32(source[offset+9:]))
		frame := source[offset : offset+size]
		kind := replication.EventType(frame[4])
		offset += size
		switch kind {
		case replication.FORMAT_DESCRIPTION_EVENT, replication.PREVIOUS_GTIDS_EVENT:
			prefix = source[:offset]
			continue
		case replication.ROTATE_EVENT, replication.STOP_EVENT:
			continue
		}
		// The leading GTIDs in these fixtures are standalone DDL groups.
		if len(frames) == 0 {
			if kind != replication.GTID_EVENT || frame[replication.EventHeaderSize]&1 != 0 {
				continue
			}
			first = binary.LittleEndian.Uint32(frame)
			last = first
		}
		frames = append(frames, frame)
		timestamp := binary.LittleEndian.Uint32(frame)
		first, last = min(first, timestamp), max(last, timestamp)
	}
	if len(frames) == 0 {
		b.Fatal("fixture has no repeatable workload")
	}
	switch replication.EventType(frames[len(frames)-1][4]) {
	case replication.XID_EVENT:
	case replication.TRANSACTION_PAYLOAD_EVENT:
		// Keep the GTID and inner timestamps aligned without recompressing.
		return prefix, frames, 0
	default:
		b.Fatal("fixture must end its repeatable workload with a committed transaction")
	}
	return prefix, frames, last - first + 1
}

func shiftFixtureCommitTimes(frame []byte, seconds uint32) {
	const (
		// The untagged MySQL GTID fixtures include the logical-clock type,
		// last-committed and sequence-number fields before the commit time.
		immediateAt = benchmarkGNOOffset + 8 + 1 + 8 + 8
		originalBit = 1 << 55
	)
	micros := uint64(seconds) * 1_000_000
	stamp := frame[immediateAt : immediateAt+7]
	immediate := mysql.FixedLengthInt(stamp)
	var encoded [8]byte
	binary.LittleEndian.PutUint64(encoded[:], immediate+micros)
	copy(stamp, encoded[:])
	if immediate&originalBit != 0 {
		stamp = frame[immediateAt+7 : immediateAt+14]
		binary.LittleEndian.PutUint64(encoded[:], mysql.FixedLengthInt(stamp)+micros)
		copy(stamp, encoded[:])
	}
}

func stampRealBytesFrame(frame []byte, shift, end uint32) {
	binary.LittleEndian.PutUint32(frame, binary.LittleEndian.Uint32(frame)+shift)
	binary.LittleEndian.PutUint32(frame[13:], end)
	checksum := len(frame) - replication.BinlogChecksumLength
	binary.LittleEndian.PutUint32(frame[checksum:], crc32.ChecksumIEEE(frame[:checksum]))
}

// appendUniqueStatement rewrites the first numeric literal in each of the
// selected fixtures' ROWS_QUERY events. The scaler stamps the CRC and log
// position after this replacement changes the frame length.
func appendUniqueStatement(b testing.TB, image, frame []byte, literal int64) []byte {
	b.Helper()
	const sqlAt = replication.EventHeaderSize + 1
	limit := len(frame) - replication.BinlogChecksumLength
	for start := sqlAt; start < limit; start++ {
		if !isBenchmarkDigit(frame[start]) {
			continue
		}
		end := start + 1
		for end < limit && isBenchmarkDigit(frame[end]) {
			end++
		}
		at := len(image)
		image = append(image, frame[:start]...)
		image = strconv.AppendInt(image, literal, 10)
		image = append(image, frame[end:]...)
		binary.LittleEndian.PutUint32(image[at+9:], uint32(len(image)-at))
		return image
	}
	b.Fatalf("benchmark ROWS_QUERY lacks a numeric literal: %q", frame[sqlAt:limit])
	return nil
}

func isBenchmarkDigit(c byte) bool { return c >= '0' && c <= '9' }

func TestAnalyzeMapReduceFusedObjectAndDMLFilters(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	paths, _ := timedFilterFixture(t)
	deleteOnly := []string{mustFixturePath(t, "mysql-8.4.11-minimal-delete-only.binlog")}
	cases := []struct {
		name string
		set  func(*analyzer.Options)
	}{
		{"include-table", func(o *analyzer.Options) { o.IncludeTables = []string{" `aux1` . `heap` "} }},
		{"include-multiple-tables", func(o *analyzer.Options) { o.IncludeTables = []string{"shop.wide", "heap"} }},
		{"exclude-table", func(o *analyzer.Options) { o.ExcludeTables = []string{"wide"} }},
		{"exclude-multiple-tables", func(o *analyzer.Options) { o.ExcludeTables = []string{"shop.wide", "heap"} }},
		{"include-table-miss", func(o *analyzer.Options) { o.IncludeTables = []string{"missing"} }},
		{"include-schema", func(o *analyzer.Options) { o.IncludeSchemas = []string{"shop"} }},
		{"exclude-schema", func(o *analyzer.Options) { o.ExcludeSchemas = []string{"shop"} }},
		{"exclude-takes-priority", func(o *analyzer.Options) {
			o.IncludeSchemas, o.ExcludeTables = []string{"aux1", "shop"}, []string{"shop.wide"}
		}},
		{"dml-insert", func(o *analyzer.Options) { o.IncludeDML = []string{"INSERT"} }},
		{"dml-update", func(o *analyzer.Options) { o.IncludeDML = []string{"UPDATE"} }},
		{"dml-delete", func(o *analyzer.Options) { o.IncludeDML = []string{"DELETE"} }},
		{"dml-update-delete", func(o *analyzer.Options) { o.IncludeDML = []string{"UPDATE", "DELETE"} }},
		{"dml-miss", func(o *analyzer.Options) { o.IncludeDML = []string{"INSERT"} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts, input := analyzer.DefaultOptions(), paths
			tc.set(&opts)
			if tc.name == "dml-miss" {
				input = deleteOnly
			}
			assertMapReduceParity(t, input, "", opts)
			assertFullyFused(t, input, opts, nil)
			switch tc.name {
			case "include-table-miss":
				assertFusedEmptyMatch(t, input, opts, "schema/table filter matched no events", "--include-table", "missing")
			case "dml-miss":
				assertFusedEmptyMatch(t, input, opts, "dml filter matched no events", "--dml", "insert")
			}
		})
	}
}

func TestAnalyzeMapReduceFusedTimeWindow(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	paths, first := timedFilterFixture(t)
	start, end := first.Add(160*time.Second), first.Add(342*time.Second)
	lateStart, earlyEnd := start.Add(time.Nanosecond), end.Add(-time.Nanosecond)
	before, after := first.Add(-time.Second), first.Add(time.Hour)
	subsecondStart, subsecondEnd := start.Add(time.Nanosecond), start.Add(2*time.Nanosecond)
	cases := []struct {
		name                string
		start, end          *time.Time
		partial, empty, mix bool
	}{
		{name: "strictly-inside", start: &start, end: &end},
		{name: "start-only", start: &start},
		{name: "end-only", end: &end},
		{name: "partial-start", start: &lateStart, end: &end, partial: true},
		{name: "partial-end", start: &start, end: &earlyEnd, partial: true},
		{name: "partial-both-ends", start: &lateStart, end: &earlyEnd, partial: true},
		{name: "before-all", end: &before, empty: true},
		{name: "after-all", start: &after, empty: true},
		{name: "no-integral-second", start: &subsecondStart, end: &subsecondEnd, empty: true},
		{name: "combined", start: &lateStart, end: &earlyEnd, partial: true, mix: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := analyzer.DefaultOptions()
			opts.Start, opts.End = tc.start, tc.end
			if tc.mix {
				opts.IncludeTables, opts.IncludeDML = []string{"aux1.heap"}, []string{"DELETE"}
			}
			assertMapReduceParity(t, paths, "", opts)
			if tc.partial {
				assertTimeWindowReplay(t, paths, opts)
			} else {
				assertFullyFused(t, paths, opts, nil)
			}
			if tc.name == "after-all" {
				assertFusedEmptyMatch(t, paths, opts, "window matched 0 events", "--start", after.Format(time.RFC3339))
			} else if tc.empty {
				_, err := mapReduceOracleJSON(t, paths, "", 4, opts)
				if ExitCode(err) != 2 || !strings.Contains(err.Error(), "window matched 0 events") {
					t.Fatalf("empty window: %v", err)
				}
			}
		})
	}
}

func assertFusedEmptyMatch(t *testing.T, paths []string, opts analyzer.Options, message string, flags ...string) {
	t.Helper()
	result, used, err := runAnalysisMapReduce(analysisInput{paths: paths, opts: opts}, nil, 4)
	if err != nil || !used {
		t.Fatalf("map-reduce: used=%t, err=%v", used, err)
	}
	if summary := result.result.Summary; summary.TotalEvents != 0 || !summary.StartTime.IsZero() || !summary.EndTime.IsZero() {
		t.Fatalf("expected an empty summary, got %+v", summary)
	}
	args := append([]string{"--quiet", "analyze", "--format", "json", paths[0]}, flags...)
	code, stdout, stderr := runRoot(t, args...)
	if code != 2 || stdout != "" || strings.TrimSpace(stderr) != "Error: "+message {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
}

func assertTimeWindowReplay(t *testing.T, paths []string, opts analyzer.Options) {
	t.Helper()
	setMapReduceTestThresholds(t, 1)
	files, maxChunks := mapAnalysisFiles(paths, 4)
	if maxChunks == 0 {
		t.Skip("mmap unavailable")
	}
	defer func() { _ = files[0].file.Close() }()
	chunks := mapAnalysisChunks(files, maxChunks, analysisInput{opts: opts}, nil, 4)
	replayed := 0
	for _, chunk := range chunks {
		if !chunk.fused {
			replayed++
		}
	}
	result, used, err := reduceMappedChunks(nil, chunks, false)
	if err != nil || !used {
		t.Fatalf("reduce: used=%t, err=%v", used, err)
	}
	if replayed < 1 || replayed > 2 || replayed == len(chunks) || result.result.Summary.PartialTransactions == 0 {
		t.Fatalf("%d of %d chunks replayed, %d partial transactions", replayed, len(chunks), result.result.Summary.PartialTransactions)
	}
	assertFusedObservations(t, paths, result.rawEvents, result.observer)
}

// Each fixture copy is one mixed-table transaction. Give BEGIN, row events
// and XID distinct seconds, and put GTID at commit time as MySQL can.
func timedFilterFixture(t *testing.T) ([]string, time.Time) {
	t.Helper()
	paths, _, _ := writeScaledBinlogs(t, mustFixturePath(t, "mysql-8.4.11-wide-full.binlog"), 110_000, 1)
	data := readMapReduceFixture(t, paths[0])
	const first = uint32(1_792_485_700)
	base := first - 10
	for at := 4; at < len(data); {
		end := at + int(binary.LittleEndian.Uint32(data[at+9:]))
		frame := data[at:end]
		ts := base + 1
		switch replication.EventType(frame[4]) {
		case replication.FORMAT_DESCRIPTION_EVENT, replication.PREVIOUS_GTIDS_EVENT:
			at = end
			continue
		case replication.GTID_EVENT:
			base += 10
			ts = base + 2
		case replication.QUERY_EVENT:
			ts = base
		case replication.XID_EVENT:
			ts = base + 2
		case replication.TABLE_MAP_EVENT:
			if off := bytes.Index(frame, []byte("shop\x00\x04heap")); off >= 0 {
				copy(frame[off:], "aux1")
			}
		case replication.ROWS_QUERY_EVENT:
			if off := bytes.Index(frame, []byte("shop.heap")); off >= 0 {
				copy(frame[off:], "aux1")
			}
		}
		binary.LittleEndian.PutUint32(frame, ts)
		stampRealBytesFrame(frame, 0, uint32(end))
		at = end
	}
	if err := os.WriteFile(paths[0], data, 0o600); err != nil {
		t.Fatal(err)
	}
	return paths, time.Unix(int64(first), 0).UTC()
}

func TestPayloadScaledRealBytesFused(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	paths, _, _ := writeScaledBinlogs(t, mustFixturePath(t, "mysql80_transaction_payload.binlog"), 2<<20, 1)
	opts := analyzer.DefaultOptions()
	opts.LargeTxnRows = 2
	assertMapReduceParity(t, paths, "", opts)
	for _, workers := range []int{1, 2, 4, 8} {
		if chunks := assertFusedChunks(t, paths, opts, nil, workers); chunks != workers {
			t.Fatalf("%d workers ran %d fused chunks", workers, chunks)
		}
	}
}

func TestPayloadCompressedFiltersFused(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path, copies := writeScaledCompressed(t, 2<<20, "")
	paths := []string{path}
	selection := mapReduceFixtureSelection(t, path)
	first := selection.start.Add(-time.Second)
	start := first.Add(time.Duration(copies/3) * payloadCopyInterval)
	end := first.Add(time.Duration(copies*2/3)*payloadCopyInterval + 2*time.Second)
	sid, gno, _ := strings.Cut(selection.gtid, ":")
	firstGNO, err := strconv.Atoi(gno)
	if err != nil {
		t.Fatal(err)
	}
	include := fmt.Sprintf("%s:%d-%d", sid, firstGNO+copies/3, firstGNO+copies*2/3)
	exclude := fmt.Sprintf("%s:%d", sid, firstGNO+copies/2)
	selector := mustGTIDSelector(t, []string{include}, []string{exclude})
	cases := []struct {
		name string
		set  func(*analyzer.Options)
	}{
		{"unfiltered", func(*analyzer.Options) {}},
		{"table", func(o *analyzer.Options) { o.IncludeTables = []string{"shop.wide"} }},
		{"dml", func(o *analyzer.Options) { o.IncludeDML = []string{"INSERT"} }},
		{"time", func(o *analyzer.Options) { o.Start, o.End = &start, &end }},
		{"gtid", func(o *analyzer.Options) { o.GTIDSelector = selector }},
		{"thread", func(o *analyzer.Options) { o.ThreadIDs = []uint32{selection.thread} }},
		{"combined", func(o *analyzer.Options) {
			o.IncludeSchemas, o.IncludeTables, o.IncludeDML = []string{"shop"}, []string{"wide"}, []string{"DELETE"}
			o.Start, o.End, o.GTIDSelector, o.ThreadIDs = &start, &end, selector, []uint32{selection.thread}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := analyzer.DefaultOptions()
			opts.LargeTxnRows = 2
			tc.set(&opts)
			if out, err := mapReduceOracleJSON(t, paths, "", 0, opts); err != nil || !strings.Contains(out, `"transactions": [`) {
				t.Fatalf("selection did not retain transactions: %v", err)
			}
			assertMapReduceParity(t, paths, "", opts)
			assertFullyFused(t, paths, opts, nil)
		})
	}
	t.Run("partial-time-window", func(t *testing.T) {
		opts := analyzer.DefaultOptions()
		partialStart, partialEnd := start.Add(time.Second), end.Add(-time.Second)
		opts.Start, opts.End = &partialStart, &partialEnd
		assertMapReduceParity(t, paths, "", opts)
		assertTimeWindowReplay(t, paths, opts)
	})
}

func TestPayloadCorruptionParity(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	cases := []struct{ mode, message string }{
		{"crc", "CRC32 checksum mismatch"},
		{"zstd", "payload does not decompress"},
		{"truncated", "exceeds the payload"},
		{"json", "JSON"},
		{"no-table-map", "has no table map before it"},
		{"declared-size", "more than the limit"},
	}
	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			path, _ := writeScaledCompressed(t, 32_000, tc.mode)
			opts := analyzer.DefaultOptions()
			// Exclude the corrupt transaction's rows and still require wire validation.
			opts.ExcludeTables = []string{"shop.wide"}
			_, err := mapReduceOracleJSON(t, []string{path}, "", 0, opts)
			if ExitCode(err) != 5 || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("serial result: %v, want exit 5 and %q", err, tc.message)
			}
			assertMapReduceParity(t, []string{path}, "", opts)
			assertCorruptPayloadReplays(t, path, opts)
		})
	}
}

func assertCorruptPayloadReplays(t *testing.T, path string, opts analyzer.Options) {
	t.Helper()
	setMapReduceTestThresholds(t, 1)
	files, maxChunks := mapAnalysisFiles([]string{path}, 4)
	if maxChunks == 0 {
		t.Skip("mmap unavailable")
	}
	defer func() { _ = files[0].file.Close() }()
	chunks := mapAnalysisChunks(files, maxChunks, analysisInput{opts: opts}, nil, 4)
	replayed := 0
	for _, chunk := range chunks {
		chunk.analyzer.Close()
		if !chunk.fused {
			if chunk.err == nil {
				t.Fatal("a clean chunk replayed")
			}
			replayed++
		}
	}
	if replayed != 1 || len(chunks) < 2 {
		t.Fatalf("%d chunks, %d replayed", len(chunks), replayed)
	}
}

const payloadCopyInterval = 10 * time.Second

// Compress a copy of the wide fixture's row transaction at each timestamp.
// Keep the physical prefix intact and stamp log positions on the outer frames.
func writeScaledCompressed(t *testing.T, target int, corrupt string) (string, int) {
	t.Helper()
	fixture := readMapReduceFixture(t, mustFixturePath(t, "mysql-8.4.11-wide-full.binlog"))
	prefix, frames, _ := repeatableBinlogFrames(t, fixture)
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = encoder.Close() }()
	gtid := bytes.Clone(frames[0])
	baseGNO := binary.LittleEndian.Uint64(gtid[benchmarkGNOOffset:])
	image := append(make([]byte, 0, target), prefix...)
	copies := 0
	for len(image) < target {
		mode := ""
		if copies == 10 {
			mode = corrupt
		}
		shift := uint32(copies) * uint32(payloadCopyInterval/time.Second)
		copy(gtid, frames[0])
		binary.LittleEndian.PutUint64(gtid[benchmarkGNOOffset:], baseGNO+uint64(copies))
		shiftFixtureCommitTimes(gtid, shift+2)
		stampRealBytesFrame(gtid, shift+2, uint32(len(image)+len(gtid)))
		image = append(image, gtid...)
		payloadAt := len(image)
		image = appendCompressedTransaction(t, image, encoder, gtid, frames[1:], shift, mode)
		stampRealBytesFrame(image[payloadAt:], 3, uint32(len(image)))
		if mode == "crc" {
			image[len(image)-1] ^= 0xff
		}
		copies++
	}
	path := filepath.Join(t.TempDir(), "payload.binlog")
	if err := os.WriteFile(path, image, 0o600); err != nil {
		t.Fatal(err)
	}
	return path, copies
}

func appendCompressedTransaction(t *testing.T, image []byte, encoder *zstd.Encoder, gtid []byte, frames [][]byte, shift uint32, corrupt string) []byte {
	t.Helper()
	var inner []byte
	for _, frame := range frames {
		kind := replication.EventType(frame[4])
		if corrupt == "no-table-map" && kind == replication.TABLE_MAP_EVENT {
			continue
		}
		at := len(inner)
		inner = append(inner, frame[:len(frame)-replication.BinlogChecksumLength]...)
		event := inner[at:]
		binary.LittleEndian.PutUint32(event[9:], uint32(len(event)))
		binary.LittleEndian.PutUint32(event[13:], 0)
		ts := binary.LittleEndian.Uint32(event) + shift
		switch kind {
		case replication.QUERY_EVENT:
			if shift/uint32(payloadCopyInterval/time.Second)%2 != 0 {
				thread := event[replication.EventHeaderSize:]
				binary.LittleEndian.PutUint32(thread, binary.LittleEndian.Uint32(thread)+1)
			}
		case replication.XID_EVENT:
			ts += 2
		default:
			ts++
		}
		binary.LittleEndian.PutUint32(event, ts)
		if corrupt == "json" && kind == replication.WRITE_ROWS_EVENTv2 {
			at := bytes.Index(event, []byte{17, 0, 0, 0, 0, 1, 0, 16, 0, 11, 0, 3, 0})
			if at < 0 {
				t.Fatal("could not locate the JSON key offset")
			}
			event[at+9] = 255
		}
	}
	if corrupt == "truncated" {
		inner = inner[:len(inner)-5]
	}
	compressed := encoder.EncodeAll(inner, nil)
	if corrupt == "zstd" {
		compressed[len(compressed)-1] ^= 0xff
	}
	declared := uint64(len(inner))
	if corrupt == "declared-size" {
		declared = 1<<30 + 1
	}
	at := len(image)
	image = append(image, gtid[:replication.EventHeaderSize]...)
	image[at+4] = byte(replication.TRANSACTION_PAYLOAD_EVENT)
	image = appendPayloadField(image, replication.OTW_PAYLOAD_SIZE_FIELD, uint64(len(compressed)))
	image = appendPayloadField(image, replication.OTW_PAYLOAD_COMPRESSION_TYPE_FIELD, replication.ZSTD)
	image = appendPayloadField(image, replication.OTW_PAYLOAD_UNCOMPRESSED_SIZE_FIELD, declared)
	image = append(image, replication.OTW_PAYLOAD_HEADER_END_MARK)
	image = append(image, compressed...)
	image = append(image, 0, 0, 0, 0)
	binary.LittleEndian.PutUint32(image[at+9:], uint32(len(image)-at))
	return image
}

func appendPayloadField(dst []byte, field byte, v uint64) []byte {
	if v < 251 {
		return append(dst, field, 1, byte(v))
	}
	if v < 1<<16 {
		return append(dst, field, 3, 0xfc, byte(v), byte(v>>8))
	}
	return binary.LittleEndian.AppendUint64(append(dst, field, 9, 0xfe), v)
}
