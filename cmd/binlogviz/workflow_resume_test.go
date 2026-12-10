// Package binlogviz verifies workflow resume validation, step reuse, and plan path guards.
package binlogviz

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlogviz/internal/workflow"
)

func TestWorkflowResumeRefreshesWorkflowSummary(t *testing.T) {
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	runCmd := NewRootCommand()
	runCmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	runCmd.SilenceUsage = true
	runCmd.SilenceErrors = true
	if err := runCmd.Execute(); err != nil {
		t.Fatalf("workflow run: %v", err)
	}

	manifestPath := filepath.Join(outputDir, "manifest.json")
	before, err := workflowManifestFromJSON(manifestPath)
	if err != nil {
		t.Fatalf("read manifest before resume: %v", err)
	}
	before.WorkflowSummary = workflow.WorkflowSummary{
		Findings: []workflow.WorkflowFinding{{
			Kind:              "stale_finding",
			Title:             "Stale finding",
			Summary:           "should be replaced on resume",
			SourceStepKind:    "compare",
			SourceStepName:    "week2_vs_week1",
			SourceReportPath:  "compare/week2_vs_week1.json",
			SourceReportLabel: "week2_vs_week1",
		}},
		Recommendations: []workflow.WorkflowRecommendation{{
			Kind:              "stale_recommendation",
			Priority:          "high",
			Title:             "Stale recommendation",
			Summary:           "should be replaced on resume",
			SourceStepKind:    "compare",
			SourceStepName:    "week2_vs_week1",
			SourceReportPath:  "compare/week2_vs_week1.json",
			SourceReportLabel: "week2_vs_week1",
		}},
		Warnings: []string{"stale warning"},
	}
	if err := workflow.WriteManifest(manifestPath, before); err != nil {
		t.Fatalf("write stale manifest: %v", err)
	}

	resumeCmd := NewRootCommand()
	resumeCmd.SetArgs([]string{"workflow", "resume", outputDir, "--snapshot-dir", snapshotDir, "--rerun", "compare:week2_vs_week1"})
	resumeCmd.SilenceUsage = true
	resumeCmd.SilenceErrors = true
	if err := resumeCmd.Execute(); err != nil {
		t.Fatalf("workflow resume: %v", err)
	}

	after, err := workflowManifestFromJSON(manifestPath)
	if err != nil {
		t.Fatalf("read manifest after resume: %v", err)
	}
	if after.Mode != "resume" {
		t.Fatalf("expected mode=resume, got %q", after.Mode)
	}
	if after.Attempt != 2 {
		t.Fatalf("expected attempt=2, got %d", after.Attempt)
	}
	if len(after.WorkflowSummary.Findings) != 1 ||
		after.WorkflowSummary.Findings[0].Kind != "comparability_guard" ||
		after.WorkflowSummary.Findings[0].SourceStepKind != "compare" ||
		after.WorkflowSummary.Findings[0].SourceStepName != "week2_vs_week1" {
		t.Fatalf("expected refreshed workflow_summary to propagate one compare guard, got %#v", after.WorkflowSummary.Findings)
	}
	if len(after.WorkflowSummary.Recommendations) != 0 {
		t.Fatalf("expected refreshed workflow_summary.recommendations to be empty, got %#v", after.WorkflowSummary.Recommendations)
	}
	if len(after.WorkflowSummary.Warnings) != 0 {
		t.Fatalf("expected refreshed workflow_summary.warnings to be empty, got %#v", after.WorkflowSummary.Warnings)
	}
}

// --- Workflow resume tests ---

// TestWorkflowResumeReusesSuccessfulSteps tests that resume reuses previously
// successful analyze steps and only reruns failed compare/trend.
func TestWorkflowResumeReusesSuccessfulSteps(t *testing.T) {
	binlogDir, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	// Step 1: Run the full workflow successfully
	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	if err := cmd.Execute(); err != nil {
		t.Fatalf("initial workflow run: %v", err)
	}

	// Step 2: Delete compare and trend artifacts to simulate a late-stage failure
	for _, path := range []string{
		filepath.Join(outputDir, "compare", "week2_vs_week1.json"),
		filepath.Join(outputDir, "compare", "week2_vs_week1.html"),
		filepath.Join(outputDir, "trend", "weekly_series.json"),
		filepath.Join(outputDir, "trend", "weekly_series.html"),
	} {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			t.Fatalf("remove artifact %s: %v", path, err)
		}
	}

	// Step 3: Resume the workflow
	cmd2 := NewRootCommand()
	cmd2.SetArgs([]string{"workflow", "resume", outputDir, "--snapshot-dir", snapshotDir})
	cmd2.SilenceUsage = true
	cmd2.SilenceErrors = true

	if err := cmd2.Execute(); err != nil {
		t.Fatalf("workflow resume: %v", err)
	}

	// Verify manifest shows resume mode
	manifestPath := filepath.Join(outputDir, "manifest.json")
	mf, err := workflowManifestFromJSON(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if mf.Mode != "resume" {
		t.Fatalf("expected mode=resume, got %q", mf.Mode)
	}
	if mf.Attempt != 2 {
		t.Fatalf("expected attempt=2, got %d", mf.Attempt)
	}
	if mf.Status != "success" {
		t.Fatalf("expected status=success, got %q", mf.Status)
	}

	// Verify reused analyze steps
	for _, step := range mf.Steps {
		if step.Kind == "analyze" {
			if step.Execution != "reused" {
				t.Fatalf("expected analyze step %q to be reused, got %q", step.Name, step.Execution)
			}
		}
		if step.Kind == "compare" || step.Kind == "trend" {
			if step.Execution != "executed" {
				t.Fatalf("expected %s step %q to be executed, got %q", step.Kind, step.Name, step.Execution)
			}
		}
	}

	// Verify restored artifacts exist
	for _, path := range []string{
		filepath.Join(outputDir, "compare", "week2_vs_week1.json"),
		filepath.Join(outputDir, "trend", "weekly_series.json"),
	} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("expected restored artifact at %s: %v", path, err)
		}
	}

	_ = binlogDir
}

// TestWorkflowResumeRefusesLegacyManifest tests that resume refuses a manifest
// without manifest_version.
func TestWorkflowResumeRefusesLegacyManifest(t *testing.T) {
	outputDir := t.TempDir()

	// Write a legacy manifest without manifest_version
	legacyManifest := `{
  "workflow_name": "old-run",
  "status": "success",
  "steps": []
}`
	manifestPath := filepath.Join(outputDir, "manifest.json")
	if err := os.WriteFile(manifestPath, []byte(legacyManifest), 0o644); err != nil {
		t.Fatalf("write legacy manifest: %v", err)
	}

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "resume", outputDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	err := cmd.Execute()
	if err == nil {
		t.Fatal("expected resume to refuse legacy manifest")
	}
	if !strings.Contains(err.Error(), "legacy") {
		t.Fatalf("expected legacy format error, got: %v", err)
	}
}

// TestWorkflowResumeRefusesPlanHashMismatch tests that resume refuses when the
// plan file has changed since the original run.
func TestWorkflowResumeRefusesPlanHashMismatch(t *testing.T) {
	outputDir := t.TempDir()

	// Write a valid plan file inside the workflow root
	planPath := filepath.Join(outputDir, "plan.yaml")
	plan := `
version: 1
workflow:
  name: hash-test
  output_dir: /tmp/out
defaults:
  input:
    from_dir: /tmp/mysql
    prefix: mysql-bin.
windows:
  - name: w1
    start: 2025-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
`
	if err := os.WriteFile(planPath, []byte(plan), 0o644); err != nil {
		t.Fatalf("write plan: %v", err)
	}

	// Write a v2 manifest with a wrong plan_sha256
	manifest := `{
  "manifest_version": 2,
  "mode": "run",
  "attempt": 1,
  "workflow_name": "hash-test",
  "plan_path": "` + strings.ReplaceAll(planPath, `\`, `\\`) + `",
  "plan_sha256": "deadbeef00",
  "resolved_input_files": ["/tmp/mysql-bin.000001"],
  "status": "success",
  "steps": []
}`
	if err := os.WriteFile(filepath.Join(outputDir, "manifest.json"), []byte(manifest), 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "resume", outputDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	err := cmd.Execute()
	if err == nil {
		t.Fatal("expected resume to refuse plan hash mismatch")
	}
	if !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("expected hash mismatch error, got: %v", err)
	}
}

// TestWorkflowResumeRefusesUnknownRerunSelector tests that resume refuses an
// unknown --rerun selector.
func TestWorkflowResumeRefusesUnknownRerunSelector(t *testing.T) {
	binlogDir, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	// Run the full workflow first
	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	if err := cmd.Execute(); err != nil {
		t.Fatalf("initial run: %v", err)
	}

	// Resume with unknown selector
	cmd2 := NewRootCommand()
	cmd2.SetArgs([]string{"workflow", "resume", outputDir, "--snapshot-dir", snapshotDir, "--rerun", "analyze:nonexistent"})
	cmd2.SilenceUsage = true
	cmd2.SilenceErrors = true

	err := cmd2.Execute()
	if err == nil {
		t.Fatal("expected resume to refuse unknown selector")
	}
	if !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("expected unknown selector error, got: %v", err)
	}

	_ = binlogDir
}

// TestWorkflowResumeNothingToDo tests that resume after a fully successful
// run exits 0 with one stderr line and no Usage dump.
func TestWorkflowResumeNothingToDo(t *testing.T) {
	binlogDir, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	if err := cmd.Execute(); err != nil {
		t.Fatalf("initial run: %v", err)
	}

	cmd2 := NewRootCommand()
	cmd2.SetArgs([]string{"workflow", "resume", outputDir, "--snapshot-dir", snapshotDir})

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd2.Execute() })
	if err != nil {
		t.Fatalf("expected nothing-to-resume to exit 0, got: %v", err)
	}
	if strings.TrimSpace(stdout) != "" {
		t.Fatalf("expected empty stdout, got %q", stdout)
	}
	if strings.TrimSpace(stderr) != "nothing to resume" {
		t.Fatalf("expected one stderr line %q, got %q", "nothing to resume", stderr)
	}
	if strings.Contains(stderr, "Usage:") || strings.Contains(stdout, "Usage:") {
		t.Fatalf("did not expect Usage dump, stdout=%q stderr=%q", stdout, stderr)
	}

	_ = binlogDir
}

// TestWorkflowResumeExplicitRerun tests that --rerun analyze:week2 invalidates
// dependent compare and trend jobs.
func TestWorkflowResumeExplicitRerun(t *testing.T) {
	binlogDir, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	// Run the full workflow first
	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	if err := cmd.Execute(); err != nil {
		t.Fatalf("initial run: %v", err)
	}

	// Resume with explicit --rerun analyze:week2
	cmd2 := NewRootCommand()
	cmd2.SetArgs([]string{"workflow", "resume", outputDir, "--snapshot-dir", snapshotDir, "--rerun", "analyze:week2"})
	cmd2.SilenceUsage = true
	cmd2.SilenceErrors = true

	if err := cmd2.Execute(); err != nil {
		t.Fatalf("workflow resume with rerun: %v", err)
	}

	// Verify manifest
	manifestPath := filepath.Join(outputDir, "manifest.json")
	mf, err := workflowManifestFromJSON(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if mf.Mode != "resume" {
		t.Fatalf("expected mode=resume, got %q", mf.Mode)
	}
	if mf.Attempt != 2 {
		t.Fatalf("expected attempt=2, got %d", mf.Attempt)
	}

	// week1 analyze should be reused, week2 should be executed
	for _, step := range mf.Steps {
		if step.Kind == "analyze" && step.Name == "week1" {
			if step.Execution != "reused" {
				t.Fatalf("expected week1 to be reused, got %q", step.Execution)
			}
		}
		if step.Kind == "analyze" && step.Name == "week2" {
			if step.Execution != "executed" {
				t.Fatalf("expected week2 to be executed, got %q", step.Execution)
			}
		}
		if step.Kind == "compare" {
			if step.Execution != "executed" {
				t.Fatalf("expected compare to be executed (depends on week2), got %q", step.Execution)
			}
		}
		if step.Kind == "trend" {
			if step.Execution != "executed" {
				t.Fatalf("expected trend to be executed (depends on week2), got %q", step.Execution)
			}
		}
	}

	_ = binlogDir
}

func TestWorkflowRelativeOutputRootRemainsResumable(t *testing.T) {
	_, originalOutputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")
	planContent, err := os.ReadFile(planPath)
	if err != nil {
		t.Fatalf("read plan: %v", err)
	}

	workDir := t.TempDir()
	t.Chdir(workDir)
	relativeOutputDir := filepath.Join("artifacts", "relative")
	// Replace the generated absolute output root while keeping the input fixture absolute.
	updatedPlanContent := strings.Replace(string(planContent), originalOutputDir, relativeOutputDir, 1)
	if updatedPlanContent == string(planContent) {
		t.Fatal("relative-output plan did not replace the generated output root")
	}
	planContent = []byte(updatedPlanContent)
	relativePlanPath := filepath.Join(workDir, "plan.yaml")
	if err := os.WriteFile(relativePlanPath, planContent, 0o644); err != nil {
		t.Fatalf("write relative-output plan: %v", err)
	}

	runCmd := NewRootCommand()
	runCmd.SetArgs([]string{"workflow", "run", relativePlanPath, "--snapshot-dir", snapshotDir})
	runCmd.SilenceUsage = true
	runCmd.SilenceErrors = true
	if err := runCmd.Execute(); err != nil {
		t.Fatalf("workflow run with relative output root: %v", err)
	}

	outputDir := filepath.Join(workDir, relativeOutputDir)
	manifest, err := workflowManifestFromJSON(filepath.Join(outputDir, "manifest.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if manifest.PlanPath != filepath.Join(outputDir, "plan.yaml") {
		t.Fatalf("manifest plan_path = %q, want canonical %q", manifest.PlanPath, filepath.Join(outputDir, "plan.yaml"))
	}

	statusCmd := NewRootCommand()
	statusCmd.SetArgs([]string{"workflow", "status", relativeOutputDir, "--format", "json"})
	statusCmd.SilenceUsage = true
	statusCmd.SilenceErrors = true
	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return statusCmd.Execute() })
	if err != nil {
		t.Fatalf("workflow status with relative output root: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty status stderr, got %q", stderr)
	}
	var status struct {
		Resumable   bool   `json:"resumable"`
		ResumeError string `json:"resume_error"`
	}
	if err := json.Unmarshal([]byte(stdout), &status); err != nil {
		t.Fatalf("decode status: %v\n%s", err, stdout)
	}
	if !status.Resumable {
		t.Fatalf("expected relative-output workflow to be resumable, got %q", status.ResumeError)
	}

	resumeCmd := NewRootCommand()
	resumeCmd.SetArgs([]string{"workflow", "resume", relativeOutputDir, "--snapshot-dir", snapshotDir, "--rerun", "analyze:week2"})
	resumeCmd.SilenceUsage = true
	resumeCmd.SilenceErrors = true
	if err := resumeCmd.Execute(); err != nil {
		t.Fatalf("workflow resume with relative output root: %v", err)
	}

	manifest, err = workflowManifestFromJSON(filepath.Join(outputDir, "manifest.json"))
	if err != nil {
		t.Fatalf("read resumed manifest: %v", err)
	}
	if manifest.Attempt != 2 {
		t.Fatalf("resumed manifest attempt = %d, want 2", manifest.Attempt)
	}
	foundWeek2 := false
	for _, step := range manifest.Steps {
		if step.Kind == "analyze" && step.Name == "week2" {
			foundWeek2 = true
			if step.Execution != "executed" {
				t.Fatalf("week2 execution = %q, want executed", step.Execution)
			}
		}
	}
	if !foundWeek2 {
		t.Fatal("resumed manifest did not include analyze:week2")
	}
}

func TestWorkflowResumeOutsidePlanPathHardFails(t *testing.T) {
	outputDir := t.TempDir()
	outsideDir := t.TempDir()
	outsidePlan := filepath.Join(outsideDir, "plan.yaml")
	if err := os.WriteFile(outsidePlan, []byte("version: 1\n"), 0o644); err != nil {
		t.Fatalf("write outside plan: %v", err)
	}

	manifest := workflow.Manifest{
		ManifestVersion:    2,
		WorkflowName:       "trust-test",
		PlanPath:           outsidePlan,
		PlanSHA256:         "abc",
		ResolvedInputFiles: []string{"/tmp/mysql-bin.000001"},
		Status:             "success",
		Steps:              []workflow.StepRecord{},
	}
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outputDir, "manifest.json"), append(manifestBytes, '\n'), 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "resume", outputDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	err = cmd.Execute()
	if err == nil {
		t.Fatal("expected resume to hard-fail for outside-root plan_path")
	}
	if !strings.Contains(err.Error(), "trust") {
		t.Fatalf("expected trust-boundary error, got: %v", err)
	}
}

func TestWorkflowResumeSymlinkEscapedPlanPathFails(t *testing.T) {
	outputDir := t.TempDir()
	outsideDir := t.TempDir() + "-outside"
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatalf("mkdir outside: %v", err)
	}
	outsidePlan := filepath.Join(outsideDir, "plan.yaml")
	if err := os.WriteFile(outsidePlan, []byte("version: 1\n"), 0o644); err != nil {
		t.Fatalf("write outside plan: %v", err)
	}

	linkPath := filepath.Join(outputDir, "plan.yaml")
	if err := os.Symlink(outsidePlan, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	manifest := workflow.Manifest{
		ManifestVersion:    2,
		WorkflowName:       "trust-symlink-test",
		PlanPath:           linkPath,
		PlanSHA256:         "abc",
		ResolvedInputFiles: []string{"/tmp/mysql-bin.000001"},
		Status:             "success",
		Steps:              []workflow.StepRecord{},
	}
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outputDir, "manifest.json"), append(manifestBytes, '\n'), 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "resume", outputDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	err = cmd.Execute()
	if err == nil {
		t.Fatal("expected resume to hard-fail for symlink-escaped plan_path")
	}
	if !strings.Contains(err.Error(), "trust") {
		t.Fatalf("expected trust-boundary error, got: %v", err)
	}
}
