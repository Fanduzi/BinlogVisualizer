package binlogviz

import (
	"archive/zip"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlogviz/internal/clierr"
	"binlogviz/internal/workflow"
)

func TestWorkflowRunRejectsInvalidPlanBeforeCreatingOutput(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	cases := []struct {
		name string
		yaml string
	}{
		{
			name: "window path traversal",
			yaml: `
version: 1
workflow:
  name: traversal-test
  output_dir: OUTDIR
defaults:
  input:
    from_dir: /tmp
    prefix: mysql-bin.
windows:
  - name: ../../external
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`,
		},
		{
			name: "invalid sql_context",
			yaml: `
version: 1
workflow:
  name: bad-sql-context
  output_dir: OUTDIR
defaults:
  input:
    from_dir: /tmp
    prefix: mysql-bin.
  analyze:
    sql_context: summray
windows:
  - name: week1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`,
		},
		{
			name: "invalid snapshot window name",
			yaml: `
version: 1
workflow:
  name: bad-snap-name
  output_dir: OUTDIR
defaults:
  input:
    from_dir: /tmp
    prefix: mysql-bin.
  snapshot:
    save: true
windows:
  - name: week.1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			outDir := filepath.Join(root, "out")
			planPath := filepath.Join(root, "plan.yaml")
			content := strings.ReplaceAll(tc.yaml, "OUTDIR", outDir)
			if err := os.WriteFile(planPath, []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}

			_, _, valErr := captureStdoutStderrRun(t, func() error {
				return execRoot(t, "workflow", "validate", planPath, "--format", "json")
			})
			assertKind(t, valErr, clierr.KindCorrupt, "invalid_plan")

			_, _, runErr := captureStdoutStderrRun(t, func() error {
				return execRoot(t, "workflow", "run", planPath, "--output-dir", outDir)
			})
			assertKind(t, runErr, clierr.KindCorrupt, "invalid_plan")

			if _, err := os.Stat(outDir); !os.IsNotExist(err) {
				t.Fatalf("invalid plan must not create output dir %s (stat err=%v)", outDir, err)
			}
		})
	}
}

func TestWorkflowResumeDoesNotOverwriteUnrelatedSnapshotAfterCollision(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	foreignContent := `{"owner":"unrelated-workflow"}`
	foreignPath := filepath.Join(snapshotDir, "week1.json")
	if err := os.WriteFile(foreignPath, []byte(foreignContent), 0o644); err != nil {
		t.Fatal(err)
	}

	// Initial run must fail on snapshot collision without modifying the foreign snapshot.
	if err := ledgerRun(t, planPath, outputDir, snapshotDir); err == nil {
		t.Fatal("expected initial workflow run to fail on existing unrelated snapshot")
	}
	got, err := os.ReadFile(foreignPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != foreignContent {
		t.Fatalf("initial run mutated foreign snapshot: %q", string(got))
	}

	// Plain resume must also keep exclusive creation and never overwrite the unrelated snapshot.
	_, _, resumeErr := captureStdoutStderrRun(t, func() error {
		return execRoot(t, "workflow", "resume", outputDir, "--snapshot-dir", snapshotDir)
	})
	if resumeErr == nil {
		t.Fatal("expected resume after snapshot collision to refuse overwriting unrelated snapshot")
	}
	got, err = os.ReadFile(foreignPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != foreignContent {
		t.Fatalf("resume overwrote unrelated snapshot: got %q, want %q", string(got), foreignContent)
	}
}

func TestWorkflowCleanAndResumeLockBeforeReadingManifestAndPreserveMissingRoot(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	// Missing root must fail as KindInput and must NOT create the directory.
	missingRoot := filepath.Join(t.TempDir(), "does-not-exist")
	for _, args := range [][]string{
		{"workflow", "clean", missingRoot, "--apply"},
		{"workflow", "resume", missingRoot},
	} {
		_, _, err := captureStdoutStderrRun(t, func() error {
			return execRoot(t, args...)
		})
		var cerr *clierr.Error
		if !errors.As(err, &cerr) || cerr.Kind != clierr.KindInput {
			t.Fatalf("%v: expected KindInput for missing root, got %v", args, err)
		}
		if _, statErr := os.Stat(missingRoot); !os.IsNotExist(statErr) {
			t.Fatalf("%v created missing root %s (stat err=%v)", args, missingRoot, statErr)
		}
	}

	// Existing dir without manifest.json yet while locked: lock must fire BEFORE manifest read.
	lockedDir := t.TempDir()
	unlock, err := workflow.LockDir(lockedDir)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()

	_, _, cleanErr := captureStdoutStderrRun(t, func() error {
		return execRoot(t, "workflow", "clean", lockedDir, "--apply")
	})
	assertKind(t, cleanErr, clierr.KindRefused, "locked")

	_, _, resumeErr := captureStdoutStderrRun(t, func() error {
		return execRoot(t, "workflow", "resume", lockedDir)
	})
	assertKind(t, resumeErr, clierr.KindRefused, "locked")
}

func TestWorkflowResumeReadsOriginalRelativeInputsAfterChdir(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	// Workspace A: relative from_dir ./binlogs with minimal.binlog
	dirA := t.TempDir()
	binlogA := filepath.Join(dirA, "binlogs")
	if err := os.MkdirAll(binlogA, 0o755); err != nil {
		t.Fatal(err)
	}
	origBytes, err := os.ReadFile(filepath.Join("testdata", "minimal.binlog"))
	if err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"000001", "000002"} {
		if err := os.WriteFile(filepath.Join(binlogA, "mysql-bin."+suffix), origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Workspace B: different cwd with a different binlog at the same relative path ./binlogs/mysql-bin.000001
	dirB := t.TempDir()
	binlogB := filepath.Join(dirB, "binlogs")
	if err := os.MkdirAll(binlogB, 0o755); err != nil {
		t.Fatal(err)
	}
	decoyBytes, err := os.ReadFile(filepath.Join("testdata", "sample-binlog", "mysql-bin.000001"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binlogB, "mysql-bin.000001"), decoyBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	outputDir := filepath.Join(dirA, "artifacts")
	snapshotDir := filepath.Join(dirA, "snaps")
	templateBytes, err := os.ReadFile(filepath.Join("testdata", "workflow", "basic-plan.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	planText := strings.ReplaceAll(string(templateBytes), "PLACEHOLDER/artifacts", outputDir)
	planText = strings.ReplaceAll(planText, "PLACEHOLDER/binlog", "binlogs")
	planPath := filepath.Join(dirA, "plan.yaml")
	if err := os.WriteFile(planPath, []byte(planText), 0o644); err != nil {
		t.Fatal(err)
	}

	t.Chdir(dirA)
	if err := ledgerRun(t, planPath, outputDir, snapshotDir); err != nil {
		t.Fatalf("initial run from dirA: %v", err)
	}

	mf, err := workflowManifestFromJSON(filepath.Join(outputDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(mf.ResolvedInputFiles) == 0 {
		t.Fatal("expected resolved_input_files to be populated")
	}
	for _, p := range mf.ResolvedInputFiles {
		if !filepath.IsAbs(p) {
			t.Fatalf("resolved_input_files must be absolute, got %q", p)
		}
	}

	beforeWeek2, err := os.ReadFile(filepath.Join(outputDir, "analyze", "week2.json"))
	if err != nil {
		t.Fatal(err)
	}

	// Switch cwd to dirB (where ./binlogs has decoy data) and rerun week2.
	t.Chdir(dirB)
	if _, _, err := captureStdoutStderrRun(t, func() error {
		return execRoot(t, "workflow", "resume", outputDir, "--rerun", "analyze:week2")
	}); err != nil {
		t.Fatalf("resume from dirB failed: %v", err)
	}

	afterWeek2, err := os.ReadFile(filepath.Join(outputDir, "analyze", "week2.json"))
	if err != nil {
		t.Fatal(err)
	}
	var beforeReport, afterReport struct {
		Summary struct {
			TotalRows int `json:"total_rows"`
		} `json:"summary"`
		Snapshot struct {
			Input struct {
				Files []string `json:"files"`
			} `json:"input"`
		} `json:"snapshot"`
	}
	if err := json.Unmarshal(beforeWeek2, &beforeReport); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(afterWeek2, &afterReport); err != nil {
		t.Fatal(err)
	}
	if afterReport.Summary.TotalRows != beforeReport.Summary.TotalRows {
		t.Fatalf("resume read wrong binlogs after chdir: rows %d != %d", afterReport.Summary.TotalRows, beforeReport.Summary.TotalRows)
	}
	for _, f := range afterReport.Snapshot.Input.Files {
		if !filepath.IsAbs(f) || strings.HasPrefix(f, dirB) {
			t.Fatalf("resume input path escaped to decoy dirB: %q", f)
		}
	}
}

func TestWorkflowResumeSnapshotDirOverrideUpdatesManifestLedgerAndExport(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	_, outputDir, planPath, snapA := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")
	if err := ledgerRun(t, planPath, outputDir, snapA); err != nil {
		t.Fatalf("initial run: %v", err)
	}

	parent := t.TempDir()
	t.Chdir(parent)
	relSnapB := "snaps-b"
	absSnapB, err := filepath.Abs(relSnapB)
	if err != nil {
		t.Fatal(err)
	}

	if _, _, err := captureStdoutStderrRun(t, func() error {
		return execRoot(t, "workflow", "resume", outputDir, "--snapshot-dir", relSnapB, "--rerun", "analyze:week1")
	}); err != nil {
		t.Fatalf("resume with --snapshot-dir override: %v", err)
	}

	mf, err := workflowManifestFromJSON(filepath.Join(outputDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !workflow.SamePath(mf.SnapshotDir, absSnapB) || !filepath.IsAbs(mf.SnapshotDir) {
		t.Fatalf("manifest.snapshot_dir = %q, want absolute %q", mf.SnapshotDir, absSnapB)
	}

	ledger, err := workflow.ReadLedger(outputDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"week1.json", "week2.json"} {
		snapPath := filepath.Join(absSnapB, name)
		sum, err := workflow.FileSHA256(snapPath)
		if err != nil {
			t.Fatalf("expected snapshot %s in new snapshot dir B: %v", snapPath, err)
		}
		if !ledger.Attributed(workflow.LedgerSnapshot, name, sum) {
			t.Fatalf("ledger missing hash for new snapshot %s in %s", name, absSnapB)
		}
	}

	// Remove old snapA completely and verify export --include-snapshots reads from snapB.
	if err := os.RemoveAll(snapA); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(parent, "export.zip")
	if _, _, err := captureStdoutStderrRun(t, func() error {
		return execRoot(t, "workflow", "export", outputDir, "--include-snapshots", "--output", archive)
	}); err != nil {
		t.Fatalf("export after snapshot-dir switch: %v", err)
	}
	zr, err := zip.OpenReader(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = zr.Close() }()
	foundSnaps := map[string]bool{}
	for _, f := range zr.File {
		if strings.Contains(f.Name, "/snapshots/") {
			rc, err := f.Open()
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(rc)
			_ = rc.Close()
			if err != nil {
				t.Fatal(err)
			}
			if len(body) > 0 {
				foundSnaps[filepath.Base(f.Name)] = true
			}
		}
	}
	if !foundSnaps["week1.json"] || !foundSnaps["week2.json"] {
		t.Fatalf("export missing snapshots from new snapshot dir B: %v", foundSnaps)
	}
}
