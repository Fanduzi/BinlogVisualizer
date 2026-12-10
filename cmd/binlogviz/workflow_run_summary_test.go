// Package binlogviz verifies workflow run index HTML and summary recommendation artifacts.
package binlogviz

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/workflow"
)

// TestWorkflowRunWritesIndexHTMLOnSuccess tests that a successful run writes index.html.
func TestWorkflowRunWritesIndexHTMLOnSuccess(t *testing.T) {
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	if err := cmd.Execute(); err != nil {
		t.Fatalf("workflow run: %v", err)
	}

	indexPath := filepath.Join(outputDir, "index.html")
	data, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	html := string(data)
	for _, token := range []string{"multi-window-test", "./compare/week2_vs_week1.html", "./manifest.json"} {
		if !strings.Contains(html, token) {
			t.Fatalf("expected %q in workflow index", token)
		}
	}
}

// TestWorkflowRunWritesIndexHTMLOnFailure tests that a failed run still writes index.html.
func TestWorkflowRunWritesIndexHTMLOnFailure(t *testing.T) {
	planDir := t.TempDir()
	outputDir := filepath.Join(t.TempDir(), "artifacts")

	plan := strings.ReplaceAll(`
version: 1
workflow:
  name: failing-index-test
  output_dir: PLACEHOLDER
defaults:
  input:
    from_dir: /nonexistent/path/mysql
    prefix: mysql-bin.
windows:
  - name: baseline
    start: 2025-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
`, "PLACEHOLDER", outputDir)

	planPath := filepath.Join(planDir, "plan.yaml")
	if err := os.WriteFile(planPath, []byte(plan), 0o644); err != nil {
		t.Fatalf("write plan: %v", err)
	}

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	_ = cmd.Execute()

	indexPath := filepath.Join(outputDir, "index.html")
	data, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatalf("read index.html on failure: %v", err)
	}
	html := string(data)
	if !strings.Contains(html, "failed") {
		t.Fatalf("expected 'failed' status in index.html")
	}
	if !strings.Contains(html, "failing-index-test") {
		t.Fatalf("expected workflow name in index.html")
	}
	if !strings.Contains(html, "step-error") {
		t.Fatalf("expected error block in index.html")
	}
	if !strings.Contains(html, "discover binlog files") {
		t.Fatalf("expected discovery error message in index.html")
	}
}

func TestWorkflowRunWritesWorkflowSummaryRecommendations(t *testing.T) {
	outputDir := t.TempDir()
	writeWorkflowSummaryFixtureArtifacts(t, outputDir)

	mf := workflow.Manifest{
		WorkflowName: "multi-window-test",
		Status:       "success",
		Steps: []workflow.StepRecord{
			{Kind: "compare", Name: "week2_vs_week1", Status: "success", Artifacts: []string{"compare/week2_vs_week1.json", "compare/week2_vs_week1.html"}},
			{Kind: "trend", Name: "weekly_series", Status: "success", Artifacts: []string{"trend/weekly_series.json", "trend/weekly_series.html"}},
		},
	}

	if err := finalizeWorkflow(outputDir, &mf, time.Time{}, io.Discard, nil); err != nil {
		t.Fatalf("finalize workflow: %v", err)
	}

	stored, err := workflowManifestFromJSON(filepath.Join(outputDir, "manifest.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if stored.WorkflowSummary.Recommendations == nil {
		t.Fatal("workflow_summary.recommendations should be non-nil")
	}
	if len(stored.WorkflowSummary.Recommendations) == 0 {
		t.Fatal("expected workflow_summary.recommendations to be populated")
	}
	if len(stored.WorkflowSummary.Findings) == 0 {
		t.Fatal("expected workflow_summary.findings to be populated")
	}
}

func TestWorkflowRunFailedLateStepStillWritesWorkflowSummary(t *testing.T) {
	outputDir := t.TempDir()
	writeWorkflowSummaryFixtureArtifacts(t, outputDir)

	mf := workflow.Manifest{
		WorkflowName: "multi-window-test",
		Status:       "success",
		Steps: []workflow.StepRecord{
			{Kind: "compare", Name: "week2_vs_week1", Status: "success", Artifacts: []string{"compare/week2_vs_week1.json", "compare/week2_vs_week1.html"}},
			{Kind: "trend", Name: "weekly_series", Status: "failed", Error: "trend render failed"},
		},
	}

	err := finalizeWorkflow(outputDir, &mf, time.Time{}, io.Discard, errors.New("trend render failed"))
	if err == nil {
		t.Fatal("expected workflow finalization to return the step error")
	}

	stored, readErr := workflowManifestFromJSON(filepath.Join(outputDir, "manifest.json"))
	if readErr != nil {
		t.Fatalf("read manifest: %v", readErr)
	}
	if stored.Status != "failed" {
		t.Fatalf("expected failed manifest status, got %q", stored.Status)
	}
	if stored.WorkflowSummary.Findings == nil || stored.WorkflowSummary.Recommendations == nil || stored.WorkflowSummary.Warnings == nil {
		t.Fatalf("expected non-nil workflow_summary arrays, got %#v", stored.WorkflowSummary)
	}
	if len(stored.WorkflowSummary.Findings) == 0 && len(stored.WorkflowSummary.Recommendations) == 0 {
		t.Fatal("expected workflow_summary to keep earlier successful compare/trend rollups")
	}
}

func TestWorkflowFinalizeRecordsSummaryWarningsWithoutFailingWrites(t *testing.T) {
	outputDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(outputDir, "compare"), 0o755); err != nil {
		t.Fatalf("mkdir compare dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outputDir, "compare", "week2_vs_week1.json"), []byte("not-json"), 0o644); err != nil {
		t.Fatalf("write malformed compare json: %v", err)
	}

	mf := workflow.Manifest{
		WorkflowName: "warning-test",
		Status:       "success",
		Steps: []workflow.StepRecord{
			{Kind: "compare", Name: "week2_vs_week1", Status: "success", Artifacts: []string{"compare/week2_vs_week1.json"}},
		},
	}

	if err := finalizeWorkflow(outputDir, &mf, time.Time{}, io.Discard, nil); err != nil {
		t.Fatalf("finalize workflow: %v", err)
	}

	stored, err := workflowManifestFromJSON(filepath.Join(outputDir, "manifest.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if stored.Status != "success" {
		t.Fatalf("expected manifest status success, got %q", stored.Status)
	}
	wantWarning := `compare step "week2_vs_week1": invalid JSON artifact "compare/week2_vs_week1.json"`
	if len(stored.WorkflowSummary.Warnings) != 1 || stored.WorkflowSummary.Warnings[0] != wantWarning {
		t.Fatalf("warnings = %#v, want [%q]", stored.WorkflowSummary.Warnings, wantWarning)
	}
	if _, err := os.Stat(filepath.Join(outputDir, "index.html")); err != nil {
		t.Fatalf("expected index.html to be written: %v", err)
	}
}

func TestWorkflowRunWithoutCompareOrTrendWritesEmptyWorkflowSummary(t *testing.T) {
	binlogDir := t.TempDir()
	fixtureSrc := filepath.Join("testdata", "minimal.binlog")
	src, err := os.ReadFile(fixtureSrc)
	if err != nil {
		t.Fatalf("read binlog fixture: %v", err)
	}
	for _, suffix := range []string{"000001", "000002"} {
		dst := filepath.Join(binlogDir, "mysql-bin."+suffix)
		if err := os.WriteFile(dst, src, 0o644); err != nil {
			t.Fatalf("write binlog fixture %s: %v", dst, err)
		}
	}

	rootDir := t.TempDir()
	outputDir := filepath.Join(rootDir, "artifacts")
	plan := strings.ReplaceAll(`
version: 1
workflow:
  name: analyze-only
  output_dir: OUTPUT_PLACEHOLDER
defaults:
  input:
    from_dir: BINLOG_PLACEHOLDER
    prefix: mysql-bin.
  analyze:
    format: json
  snapshot:
    save: true
windows:
  - name: week1
    start: 2025-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
`, "OUTPUT_PLACEHOLDER", outputDir)
	plan = strings.ReplaceAll(plan, "BINLOG_PLACEHOLDER", binlogDir)

	planPath := filepath.Join(t.TempDir(), "plan.yaml")
	if err := os.WriteFile(planPath, []byte(plan), 0o644); err != nil {
		t.Fatalf("write plan: %v", err)
	}

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", t.TempDir()})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	if err := cmd.Execute(); err != nil {
		t.Fatalf("workflow run: %v", err)
	}

	mf, err := workflowManifestFromJSON(filepath.Join(outputDir, "manifest.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if len(mf.WorkflowSummary.Findings) != 0 {
		t.Fatalf("findings len = %d, want 0", len(mf.WorkflowSummary.Findings))
	}
	if len(mf.WorkflowSummary.Recommendations) != 0 {
		t.Fatalf("recommendations len = %d, want 0", len(mf.WorkflowSummary.Recommendations))
	}
	if len(mf.WorkflowSummary.Warnings) != 0 {
		t.Fatalf("warnings len = %d, want 0", len(mf.WorkflowSummary.Warnings))
	}
}
