package binlogviz

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"runtime/metrics"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/model"
)

// TestLargeInputBaseline is the E2 gate: a generated binlog of at least
// 100MB has a baseline for time and memory, and a regression fails CI.
// The design is docs/engineering/large-input-baseline.md.
//
// The child writes two MySQL 8.0 binlogs from the hot-rows transaction
// template (about 12.5MB and at least 100MB, eight times as many
// transactions), spread over 256 tables and one commit a second, so the
// small file spans about 641 minutes and the large one about 5126. It
// runs analyze, then flashback generate, on each. Analyze goes through the real parser and aggregator and writes json, text,
// markdown, and html. Nothing is committed as a fixture.
//
// Ratio gates catch super-linear growth. Absolute gates on the large run
// (live heap after GC, bytes allocated per event, process CPU per event)
// catch a uniform slowdown and a fixed retained buffer, which a large/small
// ratio accepts. Process CPU is getrusage user+sys, not
// /cpu/classes/total:cpu-seconds (that metric is GOMAXPROCS times wall time).
//
// It runs in the plain `go test ./...` of CI's verify job. A -race build
// skips it: parsing two files this size under the race detector is too slow
// for a local -race run, and verify is not a race build.
func TestLargeInputBaseline(t *testing.T) {
	if largeInputRace {
		t.Skip("-race build: parsing a >=100MB binlog under the race detector is too slow for this gate; CI's verify job runs this check in plain go test ./...")
	}
	switch mode := os.Getenv("BINLOGVIZ_LARGE_INPUT"); mode {
	case "child":
		largeInputChild(t)
		return
	case "":
	default:
		t.Fatalf("BINLOGVIZ_LARGE_INPUT=%q: only this test sets it, to child", mode)
	}
	// The parent owns the directory. The child's t.TempDir would be left
	// behind (~118MB) if a go test timeout killed this process first.
	dir := t.TempDir()
	ctx, cancel := largeInputChildContext(t)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLargeInputBaseline$", "-test.count=1", "-test.v")
	cmd.Env = append(os.Environ(),
		"BINLOGVIZ_LARGE_INPUT=child",
		"BINLOGVIZ_LARGE_INPUT_DIR="+dir,
		// Above the passing heap (~25MB analyze and flashback) so GC stays
		// on the unlimited path. High enough that a retained buffer still
		// reaches the absolute heap assertion.
		"GOMEMLIMIT=2GiB",
	)
	cmd.WaitDelay = 3 * time.Second
	setChildDeathSignal(cmd)
	out, runErr := cmd.CombinedOutput()
	t.Logf("%s", out)
	// Judge first, then write the summary, so the summary carries the
	// parent's verdict and the failing check.
	outcome := evaluateLargeInputChild(string(out), runErr, errors.Is(ctx.Err(), context.DeadlineExceeded))
	body, alert := outcome.summary()
	t.Logf("%s", body)
	if alert {
		fmt.Fprintln(os.Stderr, body)
	}
	if err := appendStepSummary(os.Getenv("GITHUB_STEP_SUMMARY"), body); err != nil {
		t.Errorf("TestLargeInputBaseline could not write the CI step summary: %v", err)
	}
	if outcome.err != nil {
		t.Fatalf("large-input baseline: %v\n%s", outcome.err, out)
	}
}

// largeInputChildContext stops the child a few seconds before t.Deadline so
// this test can return and remove the temp dir. go test's timeout kills the
// parent without running cleanup.
func largeInputChildContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	if d, ok := t.Deadline(); ok {
		stop := d.Add(-5 * time.Second)
		if !stop.After(time.Now()) {
			stop = time.Now().Add(time.Second)
		}
		return context.WithDeadline(context.Background(), stop)
	}
	return context.WithCancel(context.Background())
}

// largeInputMinBytes is the E2 floor. 100 << 20, not 100e6.
const largeInputMinBytes = 100 << 20

// largeInputSampleEvery is how often the analyze goroutine forces a GC and
// reads the live heap. 20k events is a few dozen samples on the large file,
// enough to see a buffer that grows through the run, without the samples
// becoming the work.
const largeInputSampleEvery = 20000

// maxLargeInputExtraHeap is how many more live-heap bytes the large run may
// peak at than the small run, in the same process, after a warmup.
// Retaining a 1KB copy of every event is about 1.3GB over this span and fails.
// A fixed buffer held on both runs does not move this gap; the absolute caps
// below catch that.
const maxLargeInputExtraHeap int64 = 1 << 20

// largeInputCPUSlack multiplies the input-size ratio to cap process CPU.
// The ratio gate fails when the large run's process CPU exceeds this times
// the linear extrapolation from the small run (slack × small × byte ratio).
// A uniform slowdown stays near the size ratio and does not trip it; the
// per-event cap does. An O(n^2) step moves the ratio toward the square of
// the size ratio.
const largeInputCPUSlack = 2.0

// largeInputAllocSlack caps (bytes allocated per event on the large run)
// divided by the same figure on the small run.
const largeInputAllocSlack = 1.5

// Absolute caps are the large run alone, after GC. Process-CPU caps leave
// room for shared runners. The deterministic analyze allocation cap is more
// than twice the measured 825 B/event.
// See docs/engineering/large-input-baseline.md for the measurements.
//
// CPU is seconds of process user+sys per event (getrusage RUSAGE_SELF).
const (
	maxAnalyzeLiveHeap        uint64 = 32 << 20
	maxFlashbackLiveHeap      uint64 = 64 << 20
	maxAnalyzeAllocPerEvent          = 1800.0
	maxFlashbackAllocPerEvent        = 20000.0
	maxAnalyzeCPUPerEvent            = 10e-6
	maxFlashbackCPUPerEvent          = 50e-6
)

// maxDelaySpillPerTxn caps the analyze apply-delay temp file. The file is 8
// bytes per spilled transaction. 64 still fails a spill of the row image.
const maxDelaySpillPerTxn = 64.0

// maxFlashbackBytesPerTxn is the extra live heap per extra transaction on the
// flashback runs. Measured about 31 bytes: the conflict-key map, one primary
// key per row. Keeping the row images is hundreds of bytes per row. 40 fails
// that, and a leak of 8 bytes per event, together with the per-minute budget.
const maxFlashbackBytesPerTxn = 40.0

// Live heap allowed per minute of time span, on top of the fixed caps. The
// analyzer keeps a minute bucket per minute and an activity point per table
// per minute; on this template (4 tables a minute) analyze measures about
// 2925 bytes per extra minute, with the same number on every run, and
// flashback about 1360 beside its 31 bytes per transaction. The budgets are
// about 1.2x and 1.5x: 16KB per minute fails by far, and with 60
// transactions a minute a leak of more than about 15 bytes per transaction
// (3 per event) exceeds the analyze slack.
const (
	maxAnalyzeHeapPerMinute   = 3584.0
	maxFlashbackHeapPerMinute = 2048.0
)

// slowFaultIters is fixed extra CPU per event for the slow fault. It is
// enough that analyze's process CPU per event clears maxAnalyzeCPUPerEvent
// while the large/small ratio stays near the size ratio.
const slowFaultIters = 170000

// largeInputFaults are the regressions BINLOGVIZ_LARGE_INPUT_FAULT can
// inject. Each one must fail the gate except pause; docs/engineering/large-input-baseline.md
// lists the measurements.
var largeInputFaults = map[string]bool{
	"":           true,
	"retain":     true, // analyze: 1KB copy of every event
	"retain256":  true, // analyze: one 256MiB buffer for the whole run
	"quadratic":  true, // analyze: O(n) extra work per event
	"slow":       true, // analyze: fixed extra CPU per event
	"pause":      true, // analyze: 7s sleep once (must pass)
	"slowfirst":  true, // analyze: slow on the first measured pair only (must pass, attempts=2)
	"pertable":   true, // analyze: 512KB kept per distinct table
	"minuteheap": true, // analyze: 16KB kept per minute bucket
	"minutescan": true, // analyze: every event walks every minute bucket
	"flashslow":  true, // flashback: fixed extra CPU per event
	"flashleak":  true, // flashback: 8 bytes kept per event
}

func largeInputFaultNames() string {
	var names []string
	for n := range largeInputFaults {
		if n != "" {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

func largeInputChild(t *testing.T) {
	t.Helper()
	fault := os.Getenv("BINLOGVIZ_LARGE_INPUT_FAULT")
	if !largeInputFaults[fault] {
		t.Fatalf("BINLOGVIZ_LARGE_INPUT_FAULT=%q, want one of %s, or unset", fault, largeInputFaultNames())
	}
	if fault != "" {
		fmt.Printf("large-input fault=%s\n", fault)
	}

	tp := loadSyntheticTemplate(t)
	tp.stepMicros = largeInputStepMicros
	shape := newLargeShape(t, tp, largeInputTables)
	smallN, largeN := scaledTxnCounts(t, tp)
	dir := os.Getenv("BINLOGVIZ_LARGE_INPUT_DIR")
	if dir == "" {
		dir = t.TempDir()
	}
	warm := writeScaledBinlog(t, shape, dir+"/warm.bin", 2000)
	smallPath := dir + "/small.bin"
	largePath := dir + "/large.bin"
	smallBytes := writeScaledBinlog(t, shape, smallPath, smallN)
	largeBytes := writeScaledBinlog(t, shape, largePath, largeN)
	fmt.Printf("large-input large_bytes=%d small_bytes=%d warm_bytes=%d txns=%d,%d tables=%d minutes=%d,%d\n",
		largeBytes, smallBytes, warm, smallN, largeN, largeInputTables, spanMinutes(smallN), spanMinutes(largeN))
	fmt.Println(largeInputInput{Fault: fault, LargeBytes: largeBytes, SmallBytes: smallBytes, Txns: [2]int{smallN, largeN},
		Minutes: [2]int{spanMinutes(smallN), spanMinutes(largeN)}, Tables: largeInputTables}.line())
	if largeBytes < largeInputMinBytes {
		t.Fatalf("large binlog is %d bytes, want at least %d", largeBytes, largeInputMinBytes)
	}
	byteRatio := float64(largeBytes) / float64(smallBytes)
	if byteRatio < 7 || byteRatio > 9 {
		t.Fatalf("size ratio %.2f, want about 8 (small %d, large %d)", byteRatio, smallBytes, largeBytes)
	}

	// slowfirst is the slow fault on the first measured analyze pair only:
	// a host stall in miniature. The retry must absorb it and pass.
	analyzeFault := func(attempt int) string {
		if fault != "slowfirst" {
			return fault
		}
		if attempt == 1 {
			return "slow"
		}
		return ""
	}
	measureAnalyze(t, dir+"/warm.bin", 2000, analyzeFault(0)) // warmup: one-time report and runtime caches
	analyze := runGatedPair("analyze", func(attempt int) (largeRun, largeRun) {
		small := measureAnalyze(t, smallPath, smallN, analyzeFault(attempt))
		large := measureAnalyze(t, largePath, largeN, analyzeFault(attempt))
		small.minutes, large.minutes = spanMinutes(smallN), spanMinutes(largeN)
		printAnalyze("small", small)
		printAnalyze("large", large)
		return small, large
	}, func(small, large largeRun) pairResult {
		return checkScale("analyze", small, large, byteRatio, true, 0)
	}, func(msg string) { fmt.Printf("large-input analyze retry: %s\n", msg) })
	fmt.Println(analyze.line())
	if err := analyze.err(); err != nil {
		t.Fatal(err)
	}

	measureFlashback(t, dir+"/warm.bin", fault) // same warmup, on the flashback path
	flash := runGatedPair("flashback", func(int) (largeRun, largeRun) {
		smallFlash := measureFlashback(t, smallPath, fault)
		largeFlash := measureFlashback(t, largePath, fault)
		smallFlash.run.txns = smallN
		largeFlash.run.txns = largeN
		smallFlash.run.minutes, largeFlash.run.minutes = spanMinutes(smallN), spanMinutes(largeN)
		printFlash("small", smallFlash)
		printFlash("large", largeFlash)
		smallFlash.run.sql = smallFlash.sql
		largeFlash.run.sql = largeFlash.sql
		return smallFlash.run, largeFlash.run
	}, func(small, large largeRun) pairResult {
		r := checkScale("flashback", small, large, byteRatio, false, maxFlashbackBytesPerTxn)
		r.add(checkFlashbackOutput(small, large, byteRatio))
		return r
	}, func(msg string) { fmt.Printf("large-input flashback retry: %s\n", msg) })
	fmt.Println(flash.line())
	if err := flash.err(); err != nil {
		t.Fatal(err)
	}
	fmt.Printf("large-input attempts analyze=%d flashback=%d\n", analyze.Attempts, flash.Attempts)
}

// largeInputAnalyzer samples live heap on the goroutine that feeds analyze.
type largeInputAnalyzer struct {
	inner           *analyzer.Analyzer
	every           int
	fault           string
	consumed        int
	samples         int
	peak            uint64
	spill           int64
	finalizeSampled bool
	result          *model.AnalysisResult
	kept            [][]byte
	pad             []byte
	sink            int
	paused          bool
	tables          map[string][]byte
	minutes         map[int64]int
	minuteBufs      map[int64][]byte
}

func (s *largeInputAnalyzer) Consume(ev model.NormalizedEvent) error {
	if err := s.inner.Consume(ev); err != nil {
		return err
	}
	s.consumed++
	switch s.fault {
	case "retain":
		// 1KB owned by the analyzer, standing in for a regression that keeps
		// every event. The copy is the point: a pointer into a reused parser
		// buffer would not grow the heap.
		s.kept = append(s.kept, bytes.Repeat([]byte{1}, 1024))
	case "retain256":
		// One buffer for the whole run. Both sizes hold it, so large−small
		// stays flat and only the absolute heap cap fails.
		if s.pad == nil {
			s.pad = make([]byte, 256<<20)
			s.pad[0] = 1
		}
	case "quadratic":
		for i := 0; i < s.consumed; i += 32 {
			s.sink += i
		}
	case "slow":
		acc := s.sink
		for i := 0; i < slowFaultIters; i++ {
			acc += i
		}
		s.sink = acc
	case "pertable":
		// State sized per table rather than per event: invisible with one
		// table, 128MiB across the template's 256.
		if ev.Table != "" {
			key := ev.Schema + "." + ev.Table
			if s.tables == nil {
				s.tables = map[string][]byte{}
			}
			if _, ok := s.tables[key]; !ok {
				b := make([]byte, 512<<10)
				b[0] = 1
				s.tables[key] = b
			}
		}
	case "minuteheap":
		// 16KB per minute bucket: about 70MiB more on the large run, whose
		// span has about 4500 more minutes.
		m := ev.Timestamp.Unix() / 60
		if s.minuteBufs == nil {
			s.minuteBufs = map[int64][]byte{}
		}
		if _, ok := s.minuteBufs[m]; !ok {
			b := make([]byte, 16<<10)
			b[0] = 1
			s.minuteBufs[m] = b
		}
	case "minutescan":
		// A per-event walk over every minute bucket seen so far.
		m := ev.Timestamp.Unix() / 60
		if s.minutes == nil {
			s.minutes = map[int64]int{}
		}
		s.minutes[m]++
		for _, c := range s.minutes {
			s.sink += c
		}
	case "pause":
		// Once, on the large file only (the small file stays under this
		// event count). Sleep is not process CPU.
		if !s.paused && s.consumed == 500_000 {
			s.paused = true
			time.Sleep(7 * time.Second)
		}
	}
	if s.consumed%s.every == 0 {
		s.sample()
	}
	return nil
}

func (s *largeInputAnalyzer) Finalize() (*model.AnalysisResult, error) {
	s.spill = deletedTempBytes("binlogviz-apply-delay-")
	s.sample()
	res, err := s.inner.Finalize()
	if err != nil {
		return nil, err
	}
	s.sample()
	s.finalizeSampled = true
	s.result = res
	runtime.KeepAlive(s.kept)
	runtime.KeepAlive(s.pad)
	runtime.KeepAlive(s.sink)
	runtime.KeepAlive(s.tables)
	runtime.KeepAlive(s.minuteBufs)
	return res, nil
}

func (s *largeInputAnalyzer) sample() {
	s.samples++
	notePeak(&s.peak)
}

func notePeak(peak *uint64) {
	runtime.GC()
	m := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(m)
	if m[0].Value.Kind() != metrics.KindUint64 {
		panic(fmt.Sprintf("/gc/heap/live:bytes unsupported: kind %v", m[0].Value.Kind()))
	}
	if live := m[0].Value.Uint64(); live > *peak {
		*peak = live
	}
}

// heapParser samples on the parse goroutine. Flashback's SQL writer type-asserts
// *analyzer.Analyzer, so the analyzer itself cannot be wrapped.
type heapParser struct {
	inner  binlog.Parser
	every  int
	events int
	peak   uint64
	spill  int64
	fault  string
	kept   [][8]byte
	sink   int
}

func (p *heapParser) wrap(handler func(binlog.RawEvent) error) func(binlog.RawEvent) error {
	return func(raw binlog.RawEvent) error {
		if err := handler(raw); err != nil {
			return err
		}
		p.events++
		switch p.fault {
		case "flashslow":
			acc := p.sink
			for i := 0; i < slowFaultIters; i++ {
				acc += i
			}
			p.sink = acc
		case "flashleak":
			// 8 bytes per event kept to the end of the parse, about 40
			// bytes per transaction: the leak QA's #382 review saw pass
			// the old 100 B/transaction cap.
			p.kept = append(p.kept, [8]byte{1})
		}
		if p.events%p.every == 0 {
			notePeak(&p.peak)
			if n := deletedTempBytes("binlogviz-flashback-"); n > p.spill {
				p.spill = n
			}
		}
		return nil
	}
}

func (p *heapParser) ParseFiles(paths []string, handler func(binlog.RawEvent) error) error {
	err := p.inner.ParseFiles(paths, p.wrap(handler))
	p.finishParse()
	return err
}

func (p *heapParser) ParseFilesWithProgress(paths []string, onProgress func(binlog.ParseProgress), handler func(binlog.RawEvent) error) error {
	err := p.inner.(binlog.ProgressParser).ParseFilesWithProgress(paths, onProgress, p.wrap(handler))
	p.finishParse()
	return err
}

func (p *heapParser) SetCaptureFlashback(on bool) {
	p.inner.(binlog.FlashbackParser).SetCaptureFlashback(on)
}

func (p *heapParser) SetFlashSchemaResolver(r binlog.FlashSchemaResolver) {
	p.inner.(binlog.FlashSchemaParser).SetFlashSchemaResolver(r)
}

func (p *heapParser) SetCaptureRowImages(on bool) {
	p.inner.(binlog.RowImageParser).SetCaptureRowImages(on)
}

func (p *heapParser) finishParse() {
	notePeak(&p.peak)
	if n := deletedTempBytes("binlogviz-flashback-"); n > p.spill {
		p.spill = n
	}
}

// processCPUSeconds is this process's user+sys time. /cpu/classes/total:cpu-seconds
// is GOMAXPROCS times wall time, so a pause during the run moves it.
func processCPUSeconds(t *testing.T) float64 {
	t.Helper()
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		t.Fatal(err)
	}
	return float64(ru.Utime.Nano()+ru.Stime.Nano()) / 1e9
}

// spillStatAvailable reports whether deleted temp files can be sized.
// The check reads /proc/self/fd. Off Linux that directory is absent and the
// spill assertions are skipped; heap and CPU gates still run.
func spillStatAvailable() bool {
	if runtime.GOOS != "linux" {
		return false
	}
	f, err := os.Open("/proc/self/fd")
	if err != nil {
		return false
	}
	_ = f.Close()
	return true
}

func deletedTempBytes(substr string) int64 {
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1
	}
	var total int64
	for _, fd := range fds {
		link := "/proc/self/fd/" + fd.Name()
		target, err := os.Readlink(link)
		if err != nil || !strings.Contains(target, substr) {
			continue
		}
		// The script temp is created only after parse. Ignore it here so a
		// flashback sample is the row spill, not the generated SQL.
		if strings.Contains(target, "binlogviz-flashback-script-") {
			continue
		}
		fi, err := os.Stat(link)
		if err != nil {
			continue
		}
		total += fi.Size()
	}
	return total
}

// streamStdout runs fn with os.Stdout on a pipe and copies what fn writes
// into w. Nothing is retained beyond w (a large flashback script is ~140MB).
func streamStdout(t *testing.T, w io.Writer, fn func()) {
	t.Helper()
	r, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = pw
	defer func() {
		os.Stdout = old
		_ = pw.Close()
		_ = r.Close()
	}()
	done := make(chan error, 1)
	go func() {
		_, err := io.CopyBuffer(w, r, make([]byte, 256<<10))
		done <- err
	}()
	fn()
	os.Stdout = old
	_ = pw.Close()
	if err := <-done; err != nil {
		t.Fatalf("read stdout: %v", err)
	}
}
