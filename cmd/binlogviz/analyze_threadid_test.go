// Package binlogviz tests the --thread-id selector at the CLI boundary (ADR 0027).
package binlogviz

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/compare"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/spf13/cobra"
)

func TestThreadIDFlagRejectsMalformedValues(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "non numeric", args: []string{"--thread-id", "abc"}},
		{name: "zero", args: []string{"--thread-id", "0"}},
		{name: "overflow", args: []string{"--thread-id", "4294967296"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, cmd := range []*cobra.Command{newAnalyzeCommand(), newFlashbackCommand(), newRedoCommand()} {
				cmd.SetArgs(append([]string{"missing.bin"}, tc.args...))
				err := cmd.Execute()
				if err == nil || !strings.Contains(err.Error(), "invalid --thread-id") {
					t.Fatalf("%s: err = %v, want invalid --thread-id", cmd.Name(), err)
				}
			}
		})
	}
}

func TestAnalyzeThreadIDSelectionReportRoundTrips(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 14, 0, 0, 0, time.UTC)
	parser := &mockParser{events: []binlog.RawEvent{
		{Timestamp: base, EventType: "FORMAT_DESCRIPTION", PositionStart: 4, PositionEnd: 100, Position: 100, ServerVersion: "8.0.36", ServerFlavor: "mysql"},
		{Timestamp: base.Add(time.Second), EventType: "GTID", PositionStart: 100, PositionEnd: 120, Position: 120, GTID: sid + ":1", ServerID: 7, ServerVersion: "8.0.36", ServerFlavor: "mysql"},
		{Timestamp: base.Add(2 * time.Second), EventType: "QUERY", Query: "BEGIN", ThreadID: 41, PositionStart: 120, PositionEnd: 140, Position: 140, ServerID: 7, ServerVersion: "8.0.36", ServerFlavor: "mysql"},
		{Timestamp: base.Add(3 * time.Second), EventType: "WRITE_ROWS", Schema: "shop", Table: "orders", RowCount: 1, PositionStart: 140, PositionEnd: 160, Position: 160, ServerID: 7, ServerVersion: "8.0.36", ServerFlavor: "mysql"},
		{Timestamp: base.Add(4 * time.Second), EventType: "XID", XID: "9", PositionStart: 160, PositionEnd: 180, Position: 180, ServerID: 7, ServerVersion: "8.0.36", ServerFlavor: "mysql"},
		{Timestamp: base.Add(5 * time.Second), EventType: "GTID", PositionStart: 180, PositionEnd: 200, Position: 200, GTID: sid + ":2", ServerID: 7, ServerVersion: "8.0.36", ServerFlavor: "mysql"},
		{Timestamp: base.Add(6 * time.Second), EventType: "QUERY", Query: "BEGIN", ThreadID: 42, PositionStart: 200, PositionEnd: 220, Position: 220, ServerID: 7, ServerVersion: "8.0.36", ServerFlavor: "mysql"},
		{Timestamp: base.Add(7 * time.Second), EventType: "WRITE_ROWS", Schema: "shop", Table: "orders", RowCount: 1, PositionStart: 220, PositionEnd: 240, Position: 240, ServerID: 7, ServerVersion: "8.0.36", ServerFlavor: "mysql"},
		{Timestamp: base.Add(8 * time.Second), EventType: "XID", XID: "10", PositionStart: 240, PositionEnd: 260, Position: 260, ServerID: 7, ServerVersion: "8.0.36", ServerFlavor: "mysql"},
	}}
	opts := analyzer.DefaultOptions()
	opts.ThreadIDs = []uint32{41}
	stdout, err := captureStdoutRun(t, func() error {
		return testAnalysis{parser: parser}.run([]string{"synthetic.bin"}, opts, "json")
	})
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := compare.DecodeReportJSON([]byte(stdout))
	if err != nil {
		t.Fatalf("decode report: %v\n%s", err, stdout)
	}
	if decoded.Selection == nil || len(decoded.Selection.ThreadIDs) != 1 || decoded.Selection.ThreadIDs[0] != 41 {
		t.Fatalf("selection = %+v", decoded.Selection)
	}
	if len(decoded.Transactions) != 1 || decoded.Transactions[0].ThreadID != 41 {
		t.Fatalf("transactions = %+v", decoded.Transactions)
	}
	// A thread selector is not a GTID selector: no matched GTID evidence.
	var raw struct {
		Selection map[string]json.RawMessage `json:"selection"`
	}
	if err := json.Unmarshal([]byte(stdout), &raw); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"matched_transactions", "matched_gtid_set", "include_gtids", "exclude_gtids"} {
		if value, ok := raw.Selection[key]; ok {
			t.Fatalf("thread-only selection has %s=%s", key, value)
		}
	}
}

func TestAnalyzeThreadIDNoMatchExitsTwoWithoutReport(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	base := time.Date(2026, 11, 2, 14, 30, 0, 0, time.UTC)
	parser := &mockParser{events: []binlog.RawEvent{
		{Timestamp: base, EventType: "FORMAT_DESCRIPTION", PositionStart: 4, PositionEnd: 100, Position: 100, ServerVersion: "8.0.36"},
		{Timestamp: base.Add(time.Second), EventType: "GTID", PositionStart: 100, PositionEnd: 120, Position: 120, GTID: sid + ":2", ServerFlavor: "mysql"},
		{Timestamp: base.Add(2 * time.Second), EventType: "QUERY", Query: "BEGIN", ThreadID: 42, PositionStart: 120, PositionEnd: 140, Position: 140, ServerFlavor: "mysql"},
		{Timestamp: base.Add(3 * time.Second), EventType: "WRITE_ROWS", Schema: "shop", Table: "orders", RowCount: 1, PositionStart: 140, PositionEnd: 160, Position: 160, ServerFlavor: "mysql"},
		{Timestamp: base.Add(4 * time.Second), EventType: "XID", PositionStart: 160, PositionEnd: 180, Position: 180, ServerFlavor: "mysql"},
	}}
	opts := analyzer.DefaultOptions()
	opts.ThreadIDs = []uint32{41}
	stdout, err := captureStdoutRun(t, func() error {
		return testAnalysis{parser: parser}.run([]string{"synthetic.bin"}, opts, "json")
	})
	if ExitCode(err) != 2 || stdout != "" {
		t.Fatalf("exit=%d err=%v stdout=%q", ExitCode(err), err, stdout)
	}
}

// ADR 0028: --prefix matches relay-bin.NNNNNN the same way it matches
// mysql-bin.NNNNNN — a relay log is a valid input while the server keeps it.
// Subdirectories and non-matching names stay excluded.
func TestDiscoverBinlogPathsMatchesRelayLogPrefix(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"relay-bin.000002", "relay-bin.000001", "mysql-bin.000001", "relay-bin.index"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "relay-bin.000007"), 0o755); err != nil {
		t.Fatal(err)
	}
	paths, err := discoverBinlogPaths(dir, "relay-bin")
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 2 || filepath.Base(paths[0]) != "relay-bin.000001" || filepath.Base(paths[1]) != "relay-bin.000002" {
		t.Fatalf("paths = %v, want relay-bin.000001, relay-bin.000002 in numeric order", paths)
	}
}

func TestAnalyzeThreadIDStopPositionBetweenGTIDAndBegin(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	fixture := mustFixturePath(t, "mysql-8.0.46-committed-duration.binlog")

	// Reference run without --thread-id (all txns in this fixture belong to thread 10).
	refOut, refErr, err := executeAnalyzeLikeMain(t, fixture, "--stop-position", "571", "--format", "json")
	if err != nil {
		t.Fatalf("reference run: %v\n%s", err, refErr)
	}
	refDoc, err := compare.DecodeReportJSON([]byte(refOut))
	if err != nil {
		t.Fatalf("decode ref: %v", err)
	}

	for _, tc := range []struct {
		name  string
		extra []string
	}{
		{"default", nil},
		{"show-rows", []string{"--show-rows"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{fixture, "--thread-id", "10", "--stop-position", "571", "--format", "json"}, tc.extra...)
			stdout, stderr, err := executeAnalyzeLikeMain(t, args...)
			if err != nil {
				t.Fatalf("analyze --thread-id 10 --stop-position 571 (%s): exit=%d err=%v\nstderr=%s", tc.name, ExitCode(err), err, stderr)
			}
			got, err := compare.DecodeReportJSON([]byte(stdout))
			if err != nil {
				t.Fatalf("decode json: %v\n%s", err, stdout)
			}
			if got.Summary.TotalTransactions != 1 || got.Summary.TotalRows != 1 {
				t.Fatalf("summary = %+v, want 1 txn, 1 row", got.Summary)
			}
			if got.Summary.TotalEvents != refDoc.Summary.TotalEvents {
				t.Fatalf("TotalEvents=%d, want %d matching reference", got.Summary.TotalEvents, refDoc.Summary.TotalEvents)
			}
			if got.Selection == nil || got.Selection.EffectiveStopPosition == nil || *got.Selection.EffectiveStopPosition != 571 {
				t.Fatalf("selection = %+v, want effective_stop_position=571", got.Selection)
			}
		})
	}

	// Non-matching thread exits 2 (no data), never 5 (corrupt).
	_, _, err = executeAnalyzeLikeMain(t, fixture, "--thread-id", "999", "--stop-position", "571", "--format", "json")
	if ExitCode(err) != 2 {
		t.Fatalf("non-matching thread exit = %d (%v), want 2", ExitCode(err), err)
	}
}

func TestAnalyzeThreadIDExcludedOpenGroupDoesNotLeakDiagnostics(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	committed := mustFixturePath(t, "mysql-8.0.46-committed-duration.binlog")
	openPrefix := writeOpenBeginEOFPrefix(t, mustFixturePath(t, "mysql-8.0.46-open-begin-dml.binlog"))

	stdout, stderr, err := executeAnalyzeLikeMain(t, "--format", "json", "--thread-id", "10", committed, openPrefix)
	if err != nil {
		t.Fatalf("analyze --thread-id 10: %v\n%s", err, stderr)
	}
	var decoded struct {
		Summary struct {
			TotalTransactions int `json:"total_transactions"`
		} `json:"summary"`
		Diagnostics struct {
			OpenExplicitGroups int   `json:"open_explicit_groups"`
			OpenDMLGroups      []any `json:"open_dml_groups"`
			Findings           []struct {
				Kind string `json:"kind"`
			} `json:"findings"`
		} `json:"diagnostics"`
		Alerts []struct {
			Type string `json:"type"`
		} `json:"alerts"`
	}
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
		t.Fatalf("unmarshal json: %v\n%s", err, stdout)
	}
	if decoded.Summary.TotalTransactions != 2 {
		t.Fatalf("total_transactions=%d, want 2", decoded.Summary.TotalTransactions)
	}
	if decoded.Diagnostics.OpenExplicitGroups != 0 || len(decoded.Diagnostics.OpenDMLGroups) != 0 {
		t.Fatalf("excluded thread leaked open groups: count=%d dml=%+v", decoded.Diagnostics.OpenExplicitGroups, decoded.Diagnostics.OpenDMLGroups)
	}
	for _, alert := range decoded.Alerts {
		if alert.Type == "open_dml_group" {
			t.Fatalf("excluded thread leaked open_dml_group alert: %s", stdout)
		}
	}
	for _, finding := range decoded.Diagnostics.Findings {
		if finding.Kind == "open_dml_group" {
			t.Fatalf("excluded thread leaked open_dml_group finding: %s", stdout)
		}
	}
}

func writeOpenBeginEOFPrefix(t *testing.T, src string) string {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	pos, gtids, cut := 4, 0, 0
	for pos+19 <= len(data) {
		size := int(binary.LittleEndian.Uint32(data[pos+9 : pos+13]))
		if size < 19 || pos+size > len(data) {
			t.Fatalf("bad event size %d at %d", size, pos)
		}
		if replication.EventType(data[pos+4]) == replication.GTID_EVENT {
			gtids++
			if gtids == 2 {
				cut = pos
				break
			}
		}
		pos += size
	}
	if cut == 0 {
		t.Fatal("fixture missing second GTID boundary")
	}
	dst := filepath.Join(t.TempDir(), "open-begin-eof.binlog")
	if err := os.WriteFile(dst, data[:cut], 0o600); err != nil {
		t.Fatal(err)
	}
	return dst
}
