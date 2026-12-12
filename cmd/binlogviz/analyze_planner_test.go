// Package binlogviz verifies analyze discovery planning derived from probed binlog coverage.
package binlogviz

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"

	"binlogviz/internal/binlog"
)

func TestBuildAnalyzePlanNarrowsToCoveredFiles(t *testing.T) {
	start := time.Date(2026, 4, 5, 9, 0, 0, 0, time.UTC)
	end := time.Date(2026, 4, 5, 10, 0, 0, 0, time.UTC)

	probes := []binlog.FileProbe{
		{
			BinlogPath:   "mysql-bin.000044",
			FirstEventAt: start.Add(-time.Hour),
			LastEventAt:  end.Add(-time.Minute),
		},
		{
			BinlogPath:   "mysql-bin.000045",
			FirstEventAt: end.Add(time.Minute),
			LastEventAt:  end.Add(2 * time.Hour),
		},
	}

	plan := buildAnalyzePlan(probes, start, end, 4)
	if len(plan.Paths) != 2 || plan.Paths[0] != "mysql-bin.000044" || plan.Paths[1] != "mysql-bin.000045" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if plan.WorkerCount != 2 {
		t.Fatalf("expected 2 workers for selected plus boundary-context files, got %d", plan.WorkerCount)
	}
}

func TestBuildAnalyzePlanFallsBackToAllProbesWithoutWindow(t *testing.T) {
	probes := []binlog.FileProbe{
		{BinlogPath: "mysql-bin.000044"},
		{BinlogPath: "mysql-bin.000045"},
	}

	plan := buildAnalyzePlan(probes, time.Time{}, time.Time{}, 8)
	if len(plan.Paths) != 2 {
		t.Fatalf("expected all paths without window, got %+v", plan)
	}
	if plan.WorkerCount != 2 {
		t.Fatalf("expected worker count capped to path count, got %d", plan.WorkerCount)
	}
}

func TestProbeOverlapsWindowIncludesFileWhenLastEventAtIsZero(t *testing.T) {
	// When offset probing fails, LastEventAt stays zero. The planner must
	// treat zero LastEventAt as "unknown end time" and include the file
	// conservatively, as long as FirstEventAt is not after the window end.
	probe := binlog.FileProbe{
		BinlogPath:   "mysql-bin.000044",
		FirstEventAt: time.Date(2026, 4, 5, 4, 0, 0, 0, time.UTC),
		LastEventAt:  time.Time{}, // zero — offset probe failed
	}
	start := time.Date(2026, 4, 5, 14, 0, 0, 0, time.UTC)
	end := time.Date(2026, 4, 5, 15, 0, 0, 0, time.UTC)

	if !probeOverlapsWindow(probe, start, end) {
		t.Fatal("expected file with zero LastEventAt to be included (conservative)")
	}
}

func TestProbeOverlapsWindowExcludesFileWhenFirstEventAfterEnd(t *testing.T) {
	probe := binlog.FileProbe{
		BinlogPath:   "mysql-bin.000045",
		FirstEventAt: time.Date(2026, 4, 5, 16, 0, 0, 0, time.UTC),
		LastEventAt:  time.Date(2026, 4, 5, 17, 0, 0, 0, time.UTC),
	}
	start := time.Date(2026, 4, 5, 14, 0, 0, 0, time.UTC)
	end := time.Date(2026, 4, 5, 15, 0, 0, 0, time.UTC)

	if probeOverlapsWindow(probe, start, end) {
		t.Fatal("expected file starting after window end to be excluded")
	}
}

func TestBuildAnalyzePlanIncludesFileWithZeroLastEventAt(t *testing.T) {
	start := time.Date(2026, 4, 5, 14, 0, 0, 0, time.UTC)
	end := time.Date(2026, 4, 5, 15, 0, 0, 0, time.UTC)

	probes := []binlog.FileProbe{
		{
			BinlogPath:   "mysql-bin.000044",
			FirstEventAt: time.Date(2026, 4, 5, 4, 0, 0, 0, time.UTC),
			LastEventAt:  time.Time{}, // zero — large file, offset probe failed
		},
		{
			BinlogPath:   "mysql-bin.000045",
			FirstEventAt: time.Date(2026, 4, 5, 15, 30, 0, 0, time.UTC),
			LastEventAt:  time.Date(2026, 4, 5, 16, 0, 0, 0, time.UTC),
		},
	}

	plan := buildAnalyzePlan(probes, start, end, 4)
	if len(plan.Paths) != 2 || plan.Paths[0] != "mysql-bin.000044" || plan.Paths[1] != "mysql-bin.000045" {
		t.Fatalf("expected selected file plus following boundary context, got %+v", plan.Paths)
	}
}

func TestBuildAnalyzePlanIncludesAdjacentRotationContext(t *testing.T) {
	start := time.Date(2026, 4, 5, 10, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	probes := []binlog.FileProbe{
		{BinlogPath: "mysql-bin.000043", FirstEventAt: start.Add(-2 * time.Hour), LastEventAt: start.Add(-time.Hour)},
		{BinlogPath: "mysql-bin.000044", FirstEventAt: start, LastEventAt: end},
		{BinlogPath: "mysql-bin.000045", FirstEventAt: end.Add(time.Hour), LastEventAt: end.Add(2 * time.Hour)},
	}

	plan := buildAnalyzePlan(probes, start, end, 4)
	if len(plan.Paths) != 3 {
		t.Fatalf("paths=%v, want preceding and following transaction-boundary context", plan.Paths)
	}
}

func TestAnalyzeFromDirEndKeepsCopiedRotationsAfterModTime(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	src := mustFixturePath(t, "mysql-8.0.46-committed-duration.binlog")
	baseBytes, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	// Three numbered rotations whose event timestamps run from 11:29:26 to
	// 11:31:28 UTC, copied after the incident so every file's mtime is past --end.
	endCut := "2026-10-02T11:32:00Z"
	mtimeBase := time.Date(2026, 10, 2, 11, 39, 26, 0, time.UTC)
	explicit := make([]string, 3)
	for i := range 3 {
		rotated := rewriteFixtureGTIDGNOs(t, baseBytes, uint64(i*10+1))
		p := filepath.Join(dir, "mysql-bin.00000"+string(rune('1'+i)))
		if err := os.WriteFile(p, rotated, 0o600); err != nil {
			t.Fatal(err)
		}
		mt := mtimeBase.Add(time.Duration(i) * time.Minute)
		if err := os.Chtimes(p, mt, mt); err != nil {
			t.Fatal(err)
		}
		explicit[i] = p
	}

	expOut, expErr, err := executeAnalyzeLikeMain(t, append(append([]string{}, explicit...), "--end", endCut, "--format", "json")...)
	if err != nil {
		t.Fatalf("explicit analyze: %v\n%s", err, expErr)
	}
	dirOut, dirErr, err := executeAnalyzeLikeMain(t, "--from-dir", dir, "--prefix", "mysql-bin", "--end", endCut, "--format", "json")
	if err != nil {
		t.Fatalf("from-dir analyze: %v\n%s", err, dirErr)
	}

	type summaryDoc struct {
		Summary struct {
			TotalTransactions int `json:"total_transactions"`
			TotalRows         int `json:"total_rows"`
			TotalEvents       int `json:"total_events"`
		} `json:"summary"`
		Diagnostics struct {
			FileCoverage struct {
				Selected []any `json:"selected"`
				Skipped  []any `json:"skipped"`
			} `json:"file_coverage"`
		} `json:"diagnostics"`
	}
	var wantDoc, gotDoc summaryDoc
	if err := json.Unmarshal([]byte(expOut), &wantDoc); err != nil {
		t.Fatalf("unmarshal explicit: %v", err)
	}
	if err := json.Unmarshal([]byte(dirOut), &gotDoc); err != nil {
		t.Fatalf("unmarshal from-dir: %v", err)
	}
	if gotDoc.Summary != wantDoc.Summary || gotDoc.Summary.TotalTransactions != 6 || gotDoc.Summary.TotalRows != 6 {
		t.Fatalf("from-dir summary=%+v, explicit summary=%+v (want 6 txns, 6 rows)", gotDoc.Summary, wantDoc.Summary)
	}
	if len(gotDoc.Diagnostics.FileCoverage.Selected) != 3 || len(gotDoc.Diagnostics.FileCoverage.Skipped) != 0 {
		t.Fatalf("coverage selected=%d skipped=%d, want 3/0", len(gotDoc.Diagnostics.FileCoverage.Selected), len(gotDoc.Diagnostics.FileCoverage.Skipped))
	}
}

func rewriteFixtureGTIDGNOs(t *testing.T, src []byte, startGNO uint64) []byte {
	t.Helper()
	out := append([]byte(nil), src...)
	gno := startGNO
	for pos := 4; pos+19 <= len(out); {
		size := int(binary.LittleEndian.Uint32(out[pos+9 : pos+13]))
		if size < 19 || pos+size > len(out) {
			t.Fatalf("bad event size %d at %d", size, pos)
		}
		if replication.EventType(out[pos+4]) == replication.GTID_EVENT {
			// GTID body: 1-byte flags + 16-byte SID + 8-byte GNO.
			gnoOff := pos + replication.EventHeaderSize + 1 + 16
			binary.LittleEndian.PutUint64(out[gnoOff:gnoOff+8], gno)
			gno++
			crcOff := pos + size - replication.BinlogChecksumLength
			binary.LittleEndian.PutUint32(out[crcOff:crcOff+4], crc32.ChecksumIEEE(out[pos:crcOff]))
		}
		pos += size
	}
	return out
}
