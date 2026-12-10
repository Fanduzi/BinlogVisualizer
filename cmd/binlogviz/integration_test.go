// Package binlogviz validates end-to-end analyze command execution, streaming, and fixtures.
package binlogviz

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/detailstore"
	"binlogviz/internal/model"
	"binlogviz/internal/report"
)

type fakeStreamingAnalyzer struct {
	consumed     []model.NormalizedEvent
	consumeErr   error
	finalizeErr  error
	finalResult  *model.AnalysisResult
	finalized    bool
	consumeCalls int
}

func (f *fakeStreamingAnalyzer) Consume(ev model.NormalizedEvent) error {
	f.consumeCalls++
	if f.consumeErr != nil {
		return f.consumeErr
	}
	f.consumed = append(f.consumed, ev)
	return nil
}

func (f *fakeStreamingAnalyzer) Finalize() (*model.AnalysisResult, error) {
	f.finalized = true
	if f.finalizeErr != nil {
		return nil, f.finalizeErr
	}
	if f.finalResult != nil {
		return f.finalResult, nil
	}
	return &model.AnalysisResult{}, nil
}

// mockParser implements binlog.Parser for testing.
type mockParser struct {
	events                 []binlog.RawEvent
	err                    error
	parseFiles             func(paths []string, handler func(binlog.RawEvent) error) error
	parseFilesWithProgress func(paths []string, onProgress func(binlog.ParseProgress), handler func(binlog.RawEvent) error) error
}

func (m *mockParser) ParseFiles(paths []string, handler func(binlog.RawEvent) error) error {
	if m.parseFiles != nil {
		return m.parseFiles(paths, handler)
	}
	if m.err != nil {
		return m.err
	}
	for _, ev := range m.events {
		if err := handler(ev); err != nil {
			return err
		}
	}
	return nil
}

func (m *mockParser) ParseFilesWithProgress(paths []string, onProgress func(binlog.ParseProgress), handler func(binlog.RawEvent) error) error {
	if m.parseFilesWithProgress != nil {
		return m.parseFilesWithProgress(paths, onProgress, handler)
	}
	if m.parseFiles != nil {
		return m.parseFiles(paths, handler)
	}
	if m.err != nil {
		return m.err
	}
	for index, path := range paths {
		for _, ev := range m.events {
			if onProgress != nil {
				onProgress(binlog.ParseProgress{Path: path, Index: index, Offset: int64(ev.Position)})
			}
			if err := handler(ev); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestRunAnalysisHappyPath(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	// Create mock parser with sample events
	mock := &mockParser{
		events: []binlog.RawEvent{
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 0, 0, time.UTC), EventType: "QUERY", Query: "BEGIN"},
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 1, 0, time.UTC), EventType: "TABLE_MAP", Schema: "shop", Table: "orders"},
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 1, 0, time.UTC), EventType: "WRITE_ROWS", Schema: "shop", Table: "orders", RowCount: 5},
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 2, 0, time.UTC), EventType: "XID"},
		},
	}

	opts := analyzer.Options{
		TopTables:       10,
		TopTransactions: 10,
	}

	output, err := captureStdoutRun(t, func() error {
		return testAnalysis{parser: mock}.run([]string{"dummy.binlog"}, opts, "text")
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify output contains expected sections
	if !bytes.Contains([]byte(output), []byte("=== Summary ===")) {
		t.Error("expected output to contain Summary section")
	}
	if !bytes.Contains([]byte(output), []byte("=== Top Tables ===")) {
		t.Error("expected output to contain Top Tables section")
	}
	if !bytes.Contains([]byte(output), []byte("shop.orders")) {
		t.Error("expected output to contain shop.orders table")
	}
	if !bytes.Contains([]byte(output), []byte("Total Transactions: 1")) {
		t.Error("expected output to show 1 transaction")
	}
	if !bytes.Contains([]byte(output), []byte("=== Next Actions ===")) {
		t.Error("expected output to contain Next Actions section")
	}
}

func TestRunAnalysisStreamsEventsDirectlyIntoAnalyzer(t *testing.T) {
	fakeAnalyzer := &fakeStreamingAnalyzer{
		finalResult: &model.AnalysisResult{
			Summary: model.WorkloadSummary{TotalTransactions: 1, TotalRows: 5, TotalEvents: 3},
			Tables:  []model.TableStats{{Schema: "shop", Table: "orders", TotalRows: 5}},
		},
	}
	parserSawConsume := false
	mock := &mockParser{
		events: []binlog.RawEvent{
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 0, 0, time.UTC), EventType: "QUERY", Query: "BEGIN"},
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 1, 0, time.UTC), EventType: "WRITE_ROWS", Schema: "shop", Table: "orders", RowCount: 5},
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 2, 0, time.UTC), EventType: "XID"},
		},
	}

	mock.parseFiles = func(paths []string, handler func(binlog.RawEvent) error) error {
		for idx, ev := range mock.events {
			if err := handler(ev); err != nil {
				return err
			}
			if idx == 1 && fakeAnalyzer.consumeCalls > 0 {
				parserSawConsume = true
			}
		}
		return nil
	}

	_, err := captureStdoutRun(t, func() error {
		return runAnalysisStreamingWithSnapshotDeps([]string{"dummy.binlog"}, analyzer.Options{}, report.Options{}, "text", mock, binlog.NormalizeRawEvent, func(opts analyzer.Options, store *detailstore.DuckDBStore) commandAnalyzer {
			return fakeAnalyzer
		}, createDuckDBTempStore, "", nil, model.FileCoverage{}, "", "", outputDestination{}, nil, sqlOutput{})
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !parserSawConsume {
		t.Fatal("expected analyzer.Consume to run during parser callback, not after full collection")
	}
	if fakeAnalyzer.consumeCalls != 3 {
		t.Fatalf("expected 3 consume calls, got %d", fakeAnalyzer.consumeCalls)
	}
	if !fakeAnalyzer.finalized {
		t.Fatal("expected Finalize to be called after parsing")
	}
}

func TestRunAnalysisJSONOutput(t *testing.T) {
	mock := &mockParser{
		events: []binlog.RawEvent{
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 0, 0, time.UTC), EventType: "QUERY", Query: "BEGIN"},
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 1, 0, time.UTC), EventType: "WRITE_ROWS", Schema: "test", Table: "users", RowCount: 3},
			{Timestamp: time.Date(2026, 3, 14, 10, 0, 2, 0, time.UTC), EventType: "XID"},
		},
	}

	opts := analyzer.Options{TopTables: 10, TopTransactions: 10}

	output, err := captureStdoutRun(t, func() error {
		return testAnalysis{parser: mock}.run([]string{"dummy.binlog"}, opts, "json")
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify JSON output starts with { and contains expected fields
	if output[0] != '{' {
		t.Error("expected JSON output to start with '{'")
	}
	if !bytes.Contains([]byte(output), []byte(`"total_transactions": 1`)) {
		t.Error("expected JSON to contain total_transactions")
	}
	if !bytes.Contains([]byte(output), []byte(`"schema": "test"`)) {
		t.Error("expected JSON to contain test schema")
	}
}

func TestRunAnalysisJSONPreservesMariaDBXAAndLoadDataBoundaries(t *testing.T) {
	ts := time.Date(2026, 8, 29, 12, 0, 0, 0, time.UTC)
	xid := "X'6276742d3537',X'',1"
	mock := &mockParser{events: []binlog.RawEvent{
		{Timestamp: ts, EventType: "GTID", GTID: "0-7-1859"},
		{Timestamp: ts, EventType: "QUERY", Query: "XA START " + xid, ThreadID: 1878, ActorUser: "loader", ActorHost: "db.local", PositionStart: 3802, PositionEnd: 3900, BinlogPath: "mariadb-bin.000001"},
		{Timestamp: ts.Add(time.Second), EventType: "WRITE_ROWS", Schema: "dogfood_cut", Table: "xa_a", RowCount: 2, PositionStart: 3900, PositionEnd: 4100, BinlogPath: "mariadb-bin.000001"},
		{Timestamp: ts.Add(2 * time.Second), EventType: "UPDATE_ROWS", Schema: "dogfood_cut", Table: "xa_b", RowCount: 1, PositionStart: 4100, PositionEnd: 4300, BinlogPath: "mariadb-bin.000001"},
		{Timestamp: ts.Add(3 * time.Second), EventType: "XA_PREPARE", XAXID: xid, PositionStart: 4300, PositionEnd: 4444, BinlogPath: "mariadb-bin.000001"},
		{Timestamp: ts.Add(4 * time.Second), EventType: "GTID", GTID: "0-7-1860", PositionStart: 4444, PositionEnd: 4500, BinlogPath: "mariadb-bin.000001"},
		{Timestamp: ts.Add(4 * time.Second), EventType: "QUERY", Query: "XA COMMIT " + xid, PositionStart: 4500, PositionEnd: 4560, BinlogPath: "mariadb-bin.000001"},
		{Timestamp: ts.Add(5 * time.Second), EventType: "GTID", GTID: "0-7-1861"},
		{Timestamp: ts.Add(5 * time.Second), EventType: "QUERY", Query: "BEGIN", ThreadID: 1879},
		{Timestamp: ts.Add(5 * time.Second), EventType: "WRITE_ROWS", Schema: "dogfood_cut", Table: "next_gtid", RowCount: 4},
		{Timestamp: ts.Add(6 * time.Second), EventType: "XID", XID: "3928"},
		{Timestamp: ts.Add(7 * time.Second), EventType: "GTID", GTID: "0-7-1862"},
		{Timestamp: ts.Add(7 * time.Second), EventType: "ROWS_QUERY", QuerySQL: "LOAD DATA INFILE '/tmp/slow.csv' INTO TABLE dogfood_cut.slow"},
		{Timestamp: ts.Add(8 * time.Second), EventType: "WRITE_ROWS", Schema: "dogfood_cut", Table: "slow", RowCount: 2},
		{Timestamp: ts.Add(9 * time.Second), EventType: "XID"},
	}}
	for i := range mock.events {
		mock.events[i].ServerID = 7
		mock.events[i].ServerVersion = "11.8.3-MariaDB-log"
		mock.events[i].ServerFlavor = "mariadb"
	}

	stdout, _, err := captureStdoutStderrRun(t, func() error {
		return testAnalysis{parser: mock, reportOpts: report.Options{SQLContextMode: report.SQLContextFull}}.run([]string{"dummy.binlog"}, analyzer.DefaultOptions(), "json")
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var parsed struct {
		ReportVersion int `json:"report_version"`
		Provenance    struct {
			ServerIDs      []uint32 `json:"server_ids"`
			MixedProducers bool     `json:"mixed_producers"`
		} `json:"provenance"`
		SQLContext struct {
			Mode      string `json:"mode"`
			Available bool   `json:"available"`
		} `json:"sql_context"`
		Transactions []struct {
			XAXID    string `json:"xa_xid"`
			ServerID uint32 `json:"server_id"`
			GTID     string `json:"gtid"`
			ThreadID uint32 `json:"thread_id"`
			XID      string `json:"xid"`
			Actor    *struct {
				User string `json:"user"`
				Host string `json:"host"`
			} `json:"actor"`
			TotalRows  int            `json:"total_rows"`
			PosStart   int64          `json:"pos_start"`
			PosEnd     int64          `json:"pos_end"`
			Tables     map[string]int `json:"tables"`
			Operations map[string]int `json:"operations"`
			QuerySQL   string         `json:"query_sql"`
		} `json:"transactions"`
	}
	if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
		t.Fatalf("decode analyze JSON: %v\n%s", err, stdout)
	}
	if parsed.ReportVersion != 4 || !slices.Equal(parsed.Provenance.ServerIDs, []uint32{7}) || parsed.Provenance.MixedProducers {
		t.Fatalf("unexpected report provenance: %+v", parsed)
	}
	if parsed.SQLContext.Mode != "full" || !parsed.SQLContext.Available {
		t.Fatalf("unexpected SQL context metadata: %+v", parsed.SQLContext)
	}
	if len(parsed.Transactions) != 4 {
		t.Fatalf("expected XA PREPARE, XA COMMIT, following GTID, and LOAD DATA transactions, got %+v", parsed.Transactions)
	}
	var xa, commit, next, load = parsed.Transactions[0], parsed.Transactions[0], parsed.Transactions[0], parsed.Transactions[0]
	for _, txn := range parsed.Transactions {
		switch {
		case txn.GTID == "0-7-1859":
			xa = txn
		case txn.GTID == "0-7-1860":
			commit = txn
		case txn.Tables["dogfood_cut.next_gtid"] > 0:
			next = txn
		case txn.Tables["dogfood_cut.slow"] > 0:
			load = txn
		}
	}
	if xa.XAXID != xid || xa.TotalRows != 3 || xa.PosStart != 3802 || xa.PosEnd != 4444 || xa.Tables["dogfood_cut.next_gtid"] != 0 {
		t.Fatalf("unexpected prepared XA transaction: %+v", xa)
	}
	if xa.ServerID != 7 || xa.GTID != "0-7-1859" || xa.ThreadID != 1878 || xa.Actor == nil || xa.Actor.User != "loader" {
		t.Fatalf("unexpected XA provenance: %+v", xa)
	}
	if commit.XAXID != xid || commit.TotalRows != 0 || commit.GTID != "0-7-1860" {
		t.Fatalf("unexpected XA COMMIT transaction: %+v", commit)
	}
	if next.XAXID != "" || next.TotalRows != 4 || next.Operations["INSERT"] != 4 || next.GTID != "0-7-1861" || next.ThreadID != 1879 || next.XID != "3928" {
		t.Fatalf("unexpected following GTID transaction: %+v", next)
	}
	if load.TotalRows != 2 || load.Operations["LOAD_DATA"] != 2 || load.Operations["INSERT"] != 0 {
		t.Fatalf("unexpected LOAD DATA transaction: %+v", load)
	}
	if load.QuerySQL != "LOAD DATA INFILE '/tmp/slow.csv' INTO TABLE dogfood_cut.slow" {
		t.Fatalf("full mode did not expose source LOAD DATA SQL: %+v", load)
	}

	assertSelectedMariaDBXACommit(t, mock, xid)
}

func TestRunAnalysisPropagatesNormalizeError(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	wantErr := errors.New("normalize boom")
	err := runAnalysisStreamingWithSnapshotDeps([]string{"dummy.binlog"}, analyzer.Options{}, report.Options{}, "text", &mockParser{
		events: []binlog.RawEvent{{Timestamp: time.Now(), EventType: "WRITE_ROWS", Position: 42}},
	}, func(raw binlog.RawEvent) (*model.NormalizedEvent, error) {
		return nil, wantErr
	}, func(opts analyzer.Options, store *detailstore.DuckDBStore) commandAnalyzer {
		return &fakeStreamingAnalyzer{}
	}, createDuckDBTempStore, "", nil, model.FileCoverage{}, "", "", outputDestination{}, nil, sqlOutput{})
	if err == nil {
		t.Fatal("expected normalize error")
	}
	if got := err.Error(); got != "parse error: normalize error at position 42: normalize boom" {
		t.Fatalf("unexpected error: %s", got)
	}
}

func TestRunAnalysisPropagatesAnalyzerConsumeError(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	wantErr := errors.New("consume boom")
	err := runAnalysisStreamingWithSnapshotDeps([]string{"dummy.binlog"}, analyzer.Options{}, report.Options{}, "text", &mockParser{
		events: []binlog.RawEvent{{Timestamp: time.Now(), EventType: "WRITE_ROWS", Schema: "shop", Table: "orders", RowCount: 1}},
	}, binlog.NormalizeRawEvent, func(opts analyzer.Options, store *detailstore.DuckDBStore) commandAnalyzer {
		return &fakeStreamingAnalyzer{consumeErr: wantErr}
	}, createDuckDBTempStore, "", nil, model.FileCoverage{}, "", "", outputDestination{}, nil, sqlOutput{})
	if err == nil {
		t.Fatal("expected analyzer consume error")
	}
	if got := err.Error(); got != "parse error: analysis consume error: consume boom" {
		t.Fatalf("unexpected error: %s", got)
	}
}

func TestRunAnalysisPropagatesAnalyzerFinalizeError(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	wantErr := errors.New("finalize boom")
	err := runAnalysisStreamingWithSnapshotDeps([]string{"dummy.binlog"}, analyzer.Options{}, report.Options{}, "text", &mockParser{
		events: []binlog.RawEvent{{Timestamp: time.Now(), EventType: "WRITE_ROWS", Schema: "shop", Table: "orders", RowCount: 1}},
	}, binlog.NormalizeRawEvent, func(opts analyzer.Options, store *detailstore.DuckDBStore) commandAnalyzer {
		return &fakeStreamingAnalyzer{finalizeErr: wantErr}
	}, createDuckDBTempStore, "", nil, model.FileCoverage{}, "", "", outputDestination{}, nil, sqlOutput{})
	if err == nil {
		t.Fatal("expected analyzer finalize error")
	}
	if got := err.Error(); got != "analysis finalize error: finalize boom" {
		t.Fatalf("unexpected error: %s", got)
	}
}

func TestBuildAnalyzerOptionsIncludesSpikeDefaults(t *testing.T) {
	// When detectSpikes is enabled, spike detection parameters should have defaults
	cliOpts := &analyzeOptions{
		detectSpikes: true,
	}

	result := buildAnalyzerOptions(cliOpts, time.Time{}, time.Time{})

	// Verify spike detection is enabled
	if !result.DetectSpikes {
		t.Error("expected DetectSpikes to be true")
	}

	// Verify spike detection has valid defaults (not zero values)
	if result.SpikeWindow <= 0 {
		t.Errorf("expected SpikeWindow > 0, got %d", result.SpikeWindow)
	}
	if result.SpikeFactor <= 0 {
		t.Errorf("expected SpikeFactor > 0, got %f", result.SpikeFactor)
	}
	if result.SpikeMinRows <= 0 {
		t.Errorf("expected SpikeMinRows > 0, got %d", result.SpikeMinRows)
	}
}

func TestBuildAnalyzerOptionsUsesDefaultOptions(t *testing.T) {
	// Verify that buildAnalyzerOptions uses DefaultOptions as base
	cliOpts := &analyzeOptions{
		topTables:        10,
		topTransactions:  10,
		largeTrxRows:     1000,
		largeTrxDuration: 30 * time.Second,
	}

	result := buildAnalyzerOptions(cliOpts, time.Time{}, time.Time{})

	// Check that we got the defaults from analyzer.DefaultOptions()
	defaults := analyzer.DefaultOptions()

	// These should match defaults when not overridden by CLI
	if result.SpikeWindow != defaults.SpikeWindow {
		t.Errorf("SpikeWindow: expected %d, got %d", defaults.SpikeWindow, result.SpikeWindow)
	}
	if result.SpikeFactor != defaults.SpikeFactor {
		t.Errorf("SpikeFactor: expected %f, got %f", defaults.SpikeFactor, result.SpikeFactor)
	}
	if result.SpikeMinRows != defaults.SpikeMinRows {
		t.Errorf("SpikeMinRows: expected %d, got %d", defaults.SpikeMinRows, result.SpikeMinRows)
	}
}

func TestSpikeDetectionWithDefaultsProducesAlert(t *testing.T) {
	// Create events spanning 10 minutes with a spike at minute 7
	base := time.Date(2026, 3, 15, 10, 0, 0, 0, time.UTC)
	mock := &mockParser{}

	// Generate events: 6 minutes of baseline, then a spike
	for minute := 0; minute < 10; minute++ {
		rowCount := 100 // baseline
		if minute >= 7 {
			rowCount = 600 // spike (6x baseline)
		}
		for i := 0; i < rowCount; i++ {
			mock.events = append(mock.events, binlog.RawEvent{
				Timestamp: base.Add(time.Duration(minute)*time.Minute + time.Duration(i)*time.Millisecond),
				EventType: "WRITE_ROWS",
				Schema:    "shop",
				Table:     "orders",
				RowCount:  1,
			})
		}
	}

	// Use DefaultOptions which includes spike detection defaults
	opts := analyzer.DefaultOptions()
	opts.DetectSpikes = true

	output, err := captureStdoutRun(t, func() error {
		return testAnalysis{parser: mock}.run([]string{"dummy.binlog"}, opts, "json")
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify spike alert is produced
	if !bytes.Contains([]byte(output), []byte(`"type": "spike"`)) {
		t.Error("expected spike alert in output")
	}
}

// TestRealBinlogFixtureEndToEnd verifies the complete parsing pipeline with a real MySQL binlog file.
// This test uses internal/binlog/testdata/minimal.binlog which was generated from MySQL 5.7 with ROW binlog format.
// See internal/binlog/testdata/README.md for fixture generation instructions.
func TestRealBinlogFixtureEndToEnd(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	fixturePath := mustFixturePath(t, "minimal.binlog")

	// Run the full pipeline with real parser
	opts := analyzer.DefaultOptions()

	output, err := captureStdoutRun(t, func() error {
		return testAnalysis{}.run([]string{fixturePath}, opts, "text")
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify output contains expected sections
	if !bytes.Contains([]byte(output), []byte("=== Summary ===")) {
		t.Error("expected output to contain Summary section")
	}
	if !bytes.Contains([]byte(output), []byte("=== Top Tables ===")) {
		t.Error("expected output to contain Top Tables section")
	}
	// The fixture contains INSERT/UPDATE/DELETE on testdb.users
	if !bytes.Contains([]byte(output), []byte("testdb.users")) {
		t.Error("expected output to contain testdb.users table")
	}
	// Verify we have total row activity in the summary (2 INSERT + 1 UPDATE + 1 DELETE)
	if !bytes.Contains([]byte(output), []byte("Total Rows: 4")) {
		t.Error("expected output to contain 'Total Rows: 4'")
	}
	if !bytes.Contains([]byte(output), []byte("Input File Size: 1.5KB")) {
		t.Error("expected output to contain selected input file size")
	}
	if !bytes.Contains([]byte(output), []byte("Counted Event Bytes:")) {
		t.Error("expected output to distinguish counted event bytes")
	}
}

func TestRealBinlogFixtureJSONIncludesNonZeroTransactionCounts(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	fixturePath := mustFixturePath(t, "minimal.binlog")

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return testAnalysis{}.run([]string{fixturePath}, analyzer.DefaultOptions(), "json")
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.TrimSpace(stderr) == "" {
		t.Fatal("expected progress output on stderr for real fixture run")
	}

	var decoded struct {
		Summary struct {
			TotalTransactions int `json:"total_transactions"`
		} `json:"summary"`
		Tables []struct {
			Schema   string `json:"schema"`
			Table    string `json:"table"`
			TxnCount int    `json:"txn_count"`
		} `json:"tables"`
		Minutes []struct {
			Minute   string `json:"minute"`
			TxnCount int    `json:"txn_count"`
		} `json:"minutes"`
	}
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
		t.Fatalf("decode analyze json: %v\n%s", err, stdout)
	}
	if decoded.Summary.TotalTransactions != 4 {
		t.Fatalf("summary.total_transactions = %d, want 4", decoded.Summary.TotalTransactions)
	}

	var usersTxn int
	foundUsers := false
	for _, table := range decoded.Tables {
		if table.Schema == "testdb" && table.Table == "users" {
			foundUsers = true
			usersTxn = table.TxnCount
		}
	}
	if !foundUsers || usersTxn != 4 {
		t.Fatalf("testdb.users txn_count = %d, found = %v, want 4; tables = %+v", usersTxn, foundUsers, decoded.Tables)
	}

	if len(decoded.Minutes) != 1 || decoded.Minutes[0].TxnCount != 4 {
		t.Fatalf("minutes = %+v, want one minute with txn_count 4", decoded.Minutes)
	}
}

func TestAnalyzeTextOutputHidesMinutesUntilRequested(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	fixture := mustFixturePath(t, "minimal.binlog")
	cmd := NewRootCommand()
	cmd.SetArgs([]string{"analyze", fixture, "--format", "text"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("analyze text failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	if strings.Contains(stdout, "Minute Details") {
		t.Fatalf("default output should hide minute details\nstdout=%s\nstderr=%s", stdout, stderr)
	}
}

func TestAnalyzeShowMinutesFlagEnablesMinuteDetails(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	fixture := mustFixturePath(t, "minimal.binlog")
	cmd := NewRootCommand()
	cmd.SetArgs([]string{"analyze", fixture, "--format", "text", "--show-minutes"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error {
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("analyze text failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	if !strings.Contains(stdout, "Minute Details") {
		t.Fatalf("expected minute details with --show-minutes\nstdout=%s\nstderr=%s", stdout, stderr)
	}
}

// Helper functions to create test data
