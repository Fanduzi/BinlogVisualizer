// Package binlogviz validates analyze file discovery, path resolution, and concurrent multi-file parsing.
package binlogviz

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/detailstore"
	"binlogviz/internal/model"
	"binlogviz/internal/report"
)

func TestAnalyzeCommandRejectsMissingFiles(t *testing.T) {
	cmd := newAnalyzeCommand()
	cmd.SetArgs([]string{"missing-binlog.000001"})

	// Silence usage output during test
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	if err := cmd.Execute(); err == nil {
		t.Fatal("expected error for missing file")
	}
}

func TestResolveAnalyzePathsRejectsMixedModes(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	opts := &analyzeOptions{fromDir: "/tmp/binlogs", prefix: "mysql-bin."}

	_, _, _, err := resolveAnalyzePaths([]string{"mysql-bin.000123"}, opts)
	if err == nil || !strings.Contains(err.Error(), "cannot combine") {
		t.Fatalf("expected mixed-mode error, got %v", err)
	}
}

func TestResolveAnalyzePathsRejectsIncompleteDiscoveryFlags(t *testing.T) {
	tests := []struct {
		name string
		opts *analyzeOptions
	}{
		{name: "missing prefix", opts: &analyzeOptions{fromDir: "/tmp/binlogs"}},
		{name: "missing from-dir", opts: &analyzeOptions{prefix: "mysql-bin."}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, err := resolveAnalyzePaths(nil, tt.opts)
			if err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestResolveAnalyzePathsExplicitArgsRemainUnchanged(t *testing.T) {
	opts := &analyzeOptions{}
	want := []string{"a", "b"}

	got, discovered, _, err := resolveAnalyzePaths(want, opts)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if discovered {
		t.Fatal("expected explicit mode")
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("unexpected paths: %#v", got)
	}
}

func TestRunAnalysisParsesMultipleFilesConcurrentlyAndConsumesInOrder(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	paths := []string{"mysql-bin.000044", "mysql-bin.000045", "mysql-bin.000046"}
	// Analyze sizes its parse pool from GOMAXPROCS, so a one-CPU runner gets
	// one worker by design. Give it one per file so the pool, not the
	// runner, decides whether files overlap.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(len(paths)))

	// The later files do not emit until the first file is open, and the
	// first file does not emit until the later files have emitted, so the
	// run finishes only if their parses overlapped. Consumption must still
	// follow file order. No sleeps: a serial parse blocks here and fails at
	// the timeout instead of passing by luck.
	firstOpen := make(chan struct{})
	laterDone := make(chan struct{}, len(paths)-1)
	timeout := make(chan struct{})
	stopTimer := time.AfterFunc(10*time.Second, func() { close(timeout) })
	defer stopTimer.Stop()
	var mu sync.Mutex
	activeParses := 0
	peakParses := 0
	parser := &mockParser{
		parseFilesWithProgress: func(parsePaths []string, onProgress func(binlog.ParseProgress), handler func(binlog.RawEvent) error) error {
			for _, path := range parsePaths {
				index := slices.Index(paths, path)
				if index < 0 {
					return fmt.Errorf("unexpected path %q", path)
				}
				mu.Lock()
				activeParses++
				if activeParses > peakParses {
					peakParses = activeParses
				}
				mu.Unlock()

				if index == 0 {
					close(firstOpen)
					for i := 1; i < len(paths); i++ {
						select {
						case <-laterDone:
						case <-timeout:
							return fmt.Errorf("%s: later files were not parsed while it was open", path)
						}
					}
				} else {
					select {
					case <-firstOpen:
					case <-timeout:
						return fmt.Errorf("%s: parsed before or after %s, not alongside it", path, paths[0])
					}
				}
				if onProgress != nil {
					onProgress(binlog.ParseProgress{Path: path, Index: index, Offset: 1})
				}
				if err := handler(binlog.RawEvent{
					Timestamp:  time.Date(2026, 4, 18, 10, index, 0, 0, time.UTC),
					BinlogPath: path,
					EventType:  "WRITE_ROWS",
					Schema:     "shop",
					Table:      path,
					RowCount:   1,
				}); err != nil {
					return err
				}
				if index > 0 {
					laterDone <- struct{}{}
				}

				mu.Lock()
				activeParses--
				mu.Unlock()
			}
			return nil
		},
	}

	fakeAnalyzer := &fakeStreamingAnalyzer{finalResult: &model.AnalysisResult{}}
	_, _, err := captureStdoutStderrRun(t, func() error {
		return runAnalysisStreamingWithSnapshotDeps(paths, analyzer.DefaultOptions(), report.Options{}, "json", parser, nil, func(opts analyzer.Options, store *detailstore.DuckDBStore) commandAnalyzer {
			return fakeAnalyzer
		}, createDuckDBTempStore, t.TempDir(), nil, model.FileCoverage{}, "", "", outputDestination{}, nil, sqlOutput{})
	})
	if err != nil {
		t.Fatalf("runAnalysisStreamingFastWithSnapshot returned error: %v", err)
	}

	mu.Lock()
	gotPeak := peakParses
	mu.Unlock()
	if gotPeak < 2 {
		t.Fatalf("expected multiple files to be parsed concurrently, peak concurrency was %d", gotPeak)
	}

	if len(fakeAnalyzer.consumed) != len(paths) {
		t.Fatalf("expected %d consumed events, got %d", len(paths), len(fakeAnalyzer.consumed))
	}
	for index, path := range paths {
		if fakeAnalyzer.consumed[index].BinlogPath != path {
			t.Fatalf("expected analyzer consumption to preserve file order at %d: want %s got %s", index, path, fakeAnalyzer.consumed[index].BinlogPath)
		}
	}
}

func TestDiscoverBinlogPathsFindsAndSortsNumericSuffixes(t *testing.T) {
	dir := t.TempDir()
	mustWriteFile(t, dir+"/mysql-bin.000124")
	mustWriteFile(t, dir+"/mysql-bin.000123")
	mustWriteFile(t, dir+"/mysql-bin.index")
	mustWriteFile(t, dir+"/other.log")

	got, err := discoverBinlogPaths(dir, "mysql-bin.")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []string{dir + "/mysql-bin.000123", dir + "/mysql-bin.000124"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("unexpected paths: want=%v got=%v", want, got)
	}
}

func TestDiscoverBinlogPathsSortsByNumericSuffixNotLexicalOrder(t *testing.T) {
	dir := t.TempDir()
	mustWriteFile(t, dir+"/mysql-bin.10")
	mustWriteFile(t, dir+"/mysql-bin.9")

	got, err := discoverBinlogPaths(dir, "mysql-bin.")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []string{dir + "/mysql-bin.9", dir + "/mysql-bin.10"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("unexpected numeric order: want=%v got=%v", want, got)
	}
}

func TestDiscoverBinlogPathsSortsNumericSuffixesWithoutDotSeparator(t *testing.T) {
	dir := t.TempDir()
	mustWriteFile(t, dir+"/mysql-bin10")
	mustWriteFile(t, dir+"/mysql-bin9")

	got, err := discoverBinlogPaths(dir, "mysql-bin")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []string{dir + "/mysql-bin9", dir + "/mysql-bin10"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("unexpected numeric order without dot separator: want=%v got=%v", want, got)
	}
}

func TestDiscoverBinlogPathsFailsWhenNoMatches(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	dir := t.TempDir()
	mustWriteFile(t, dir+"/mysql-bin.index")

	_, err := discoverBinlogPaths(dir, "mysql-bin.")
	if err == nil || !strings.Contains(err.Error(), "no matching binlog files") {
		t.Fatalf("expected no-match error, got %v", err)
	}
}

func TestAnalyzeCommandRejectsFromDirWithoutPrefix(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	cmd := newAnalyzeCommand()
	cmd.SetArgs([]string{"--from-dir", t.TempDir()})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	err := cmd.Execute()
	if err == nil || !strings.Contains(err.Error(), "exactly one of --prefix or --index-file") {
		t.Fatalf("expected selector-pairing error, got %v", err)
	}
}

func TestAnalyzeCommandRejectsPrefixWithoutFromDir(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	cmd := newAnalyzeCommand()
	cmd.SetArgs([]string{"--prefix", "mysql-bin."})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	err := cmd.Execute()
	if err == nil || !strings.Contains(err.Error(), "exactly one of --prefix or --index-file") {
		t.Fatalf("expected selector-pairing error, got %v", err)
	}
}

func TestAnalyzeCommandRejectsMixedPositionalAndDiscoveryModes(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	file, err := os.CreateTemp(t.TempDir(), "binlog.*")
	if err != nil {
		t.Fatalf("create temp file: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close temp file: %v", err)
	}

	cmd := newAnalyzeCommand()
	cmd.SetArgs([]string{file.Name(), "--from-dir", t.TempDir(), "--prefix", "mysql-bin."})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	err = cmd.Execute()
	if err == nil || !strings.Contains(err.Error(), "cannot combine") {
		t.Fatalf("expected mixed-mode error, got %v", err)
	}
}

func TestAnalyzeCommandDiscoveryModePrintsResolvedFilesToStderr(t *testing.T) {
	dir := t.TempDir()
	fixture := mustFixturePath(t, "minimal.binlog")
	copyFile(t, fixture, dir+"/mysql-bin.000123")
	copyFile(t, fixture, dir+"/mysql-bin.000124")

	cmd := newAnalyzeCommand()
	cmd.SetArgs([]string{"--from-dir", dir, "--prefix", "mysql-bin.", "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !json.Valid([]byte(stdout)) {
		t.Fatalf("stdout must be valid json: %s", stdout)
	}
	if !strings.Contains(stderr, "mysql-bin.000123") || !strings.Contains(stderr, "mysql-bin.000124") {
		t.Fatalf("stderr must list resolved files, got: %s", stderr)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
		t.Fatalf("unmarshal stdout json: %v", err)
	}
	diagnostics, ok := parsed["diagnostics"].(map[string]any)
	if !ok {
		t.Fatalf("expected diagnostics object, got %v", parsed["diagnostics"])
	}
	fileCoverage, ok := diagnostics["file_coverage"].(map[string]any)
	if !ok {
		t.Fatalf("expected diagnostics.file_coverage object, got %v", diagnostics["file_coverage"])
	}
	selected, ok := fileCoverage["selected"].([]any)
	if !ok || len(selected) != 2 {
		t.Fatalf("expected two selected file coverage entries, got %v", fileCoverage["selected"])
	}
}

func TestResolveAnalyzePathsDiscoveryModeNarrowsFilesByTimeWindow(t *testing.T) {
	dir := t.TempDir()
	path44 := filepath.Join(dir, "mysql-bin.000044")
	path45 := filepath.Join(dir, "mysql-bin.000045")
	path46 := filepath.Join(dir, "mysql-bin.000046")
	mustWriteFile(t, path44)
	mustWriteFile(t, path45)
	mustWriteFile(t, path46)

	mustSetFileModTime(t, path44, time.Date(2026, 4, 5, 9, 30, 0, 0, time.UTC))
	mustSetFileModTime(t, path45, time.Date(2026, 4, 5, 10, 30, 0, 0, time.UTC))
	mustSetFileModTime(t, path46, time.Date(2026, 4, 5, 11, 30, 0, 0, time.UTC))

	originalProbeAnalyzePaths := probeAnalyzePaths
	probeAnalyzePaths = func(paths []string, workerCount int) ([]binlog.FileProbe, error) {
		return []binlog.FileProbe{
			{
				BinlogPath:   path44,
				FirstEventAt: time.Date(2026, 4, 5, 8, 45, 0, 0, time.UTC),
				LastEventAt:  time.Date(2026, 4, 5, 9, 59, 59, 0, time.UTC),
			},
			{
				BinlogPath:   path45,
				FirstEventAt: time.Date(2026, 4, 5, 10, 30, 1, 0, time.UTC),
				LastEventAt:  time.Date(2026, 4, 5, 11, 30, 0, 0, time.UTC),
			},
			{
				BinlogPath:   path46,
				FirstEventAt: time.Date(2026, 4, 5, 11, 30, 1, 0, time.UTC),
				LastEventAt:  time.Date(2026, 4, 5, 12, 0, 0, 0, time.UTC),
			},
		}, nil
	}
	t.Cleanup(func() {
		probeAnalyzePaths = originalProbeAnalyzePaths
	})

	opts := &analyzeOptions{
		fromDir:   dir,
		prefix:    "mysql-bin.",
		startTime: "2026-04-05T09:00:00Z",
		endTime:   "2026-04-05T10:00:00Z",
	}

	got, discovered, _, err := resolveAnalyzePaths(nil, opts)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !discovered {
		t.Fatal("expected discovery mode")
	}

	want := []string{path44, path45}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("unexpected time-window paths: want=%v got=%v", want, got)
	}
}

func mustWriteFile(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("test"), 0o644); err != nil {
		t.Fatalf("write file %s: %v", path, err)
	}
}

func mustSetFileModTime(t *testing.T, path string, modTime time.Time) {
	t.Helper()
	if err := os.Chtimes(path, modTime, modTime); err != nil {
		t.Fatalf("set mod time for %s: %v", path, err)
	}
}

func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read file %s: %v", src, err)
	}
	if err := os.WriteFile(dst, data, 0o644); err != nil {
		t.Fatalf("write file %s: %v", dst, err)
	}
}
