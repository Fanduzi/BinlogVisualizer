// Package binlogviz verifies workflow status text and JSON inspection output.
package binlogviz

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlogviz/internal/workflow"
)

func TestWorkflowStatusFailedDiscoveryIsNotComplete(t *testing.T) {
	planDir := t.TempDir()
	outputDir := filepath.Join(t.TempDir(), "artifacts")
	plan := strings.ReplaceAll(`
version: 1
workflow:
  name: missing-input
  output_dir: PLACEHOLDER
defaults:
  input:
    from_dir: /nonexistent/path/mysql
    prefix: mysql-bin.
windows:
  - name: week1
    start: 2025-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
`, "PLACEHOLDER", outputDir)
	planPath := filepath.Join(planDir, "plan.yaml")
	if err := os.WriteFile(planPath, []byte(plan), 0o644); err != nil {
		t.Fatalf("write plan: %v", err)
	}

	runCmd := NewRootCommand()
	runCmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir})
	runCmd.SilenceUsage = true
	runCmd.SilenceErrors = true
	if err := runCmd.Execute(); err == nil {
		t.Fatal("expected workflow run to fail when from_dir is missing")
	}

	statusCmd := NewRootCommand()
	statusCmd.SetArgs([]string{"workflow", "status", outputDir, "--format", "json"})
	statusCmd.SilenceUsage = true
	statusCmd.SilenceErrors = true
	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return statusCmd.Execute() })
	if err != nil {
		t.Fatalf("workflow status: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	var decoded struct {
		Status       string `json:"status"`
		RuntimeState string `json:"runtime_state"`
	}
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
		t.Fatalf("decode json output: %v\n%s", err, stdout)
	}
	if decoded.Status != "failed" {
		t.Fatalf("expected status failed, got %#v", decoded)
	}
	if decoded.RuntimeState == "complete" {
		t.Fatalf("runtime_state must not be complete after failed discovery, got %#v\n%s", decoded, stdout)
	}
}

func TestWorkflowStatusTextOutputForHealthyRoot(t *testing.T) {
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	if err := cmd.Execute(); err != nil {
		t.Fatalf("workflow run: %v", err)
	}

	statusCmd := NewRootCommand()
	statusCmd.SetArgs([]string{"workflow", "status", outputDir})
	statusCmd.SilenceUsage = true
	statusCmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return statusCmd.Execute() })
	if err != nil {
		t.Fatalf("workflow status: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	for _, token := range []string{"Workflow Status:", "Runtime State: complete", "Resumable: yes", "Resume Preview", "reuse analyze:week1"} {
		if !strings.Contains(stdout, token) {
			t.Fatalf("expected %q in stdout, got %q", token, stdout)
		}
	}
}

func TestWorkflowStatusJSONOutputForHealthyRoot(t *testing.T) {
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	if err := cmd.Execute(); err != nil {
		t.Fatalf("workflow run: %v", err)
	}

	statusCmd := NewRootCommand()
	statusCmd.SetArgs([]string{"workflow", "status", outputDir, "--format", "json"})
	statusCmd.SilenceUsage = true
	statusCmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return statusCmd.Execute() })
	if err != nil {
		t.Fatalf("workflow status: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	var decoded struct {
		WorkflowName  string `json:"workflow_name"`
		RuntimeState  string `json:"runtime_state"`
		Resumable     bool   `json:"resumable"`
		ResumePreview []struct {
			Action string `json:"action"`
		} `json:"resume_preview"`
	}
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
		t.Fatalf("decode json output: %v\n%s", err, stdout)
	}
	if decoded.WorkflowName != "multi-window-test" || decoded.RuntimeState != "complete" || !decoded.Resumable || len(decoded.ResumePreview) != 4 {
		t.Fatalf("unexpected status json payload: %#v", decoded)
	}
}

func TestWorkflowStatusJSONOutputIncludesWorkflowSummary(t *testing.T) {
	outputDir := t.TempDir()
	manifest := workflow.Manifest{
		ManifestVersion: 2,
		WorkflowName:    "status-summary-json",
		Status:          "success",
		WorkflowSummary: workflow.WorkflowSummary{
			Findings: []workflow.WorkflowFinding{{
				Kind:              "pattern_driver",
				Title:             "Top pattern driver",
				Summary:           "refunds.create drove most row growth",
				SourceStepKind:    "compare",
				SourceStepName:    "week2_vs_week1",
				SourceReportPath:  "compare/week2_vs_week1.html",
				SourceReportLabel: "week2_vs_week1",
			}},
			Recommendations: []workflow.WorkflowRecommendation{{
				Kind:                "check_pattern_driver",
				Priority:            "high",
				Title:               "Check pattern driver",
				Summary:             "Review the source report.",
				RelatedFindingKinds: []string{"pattern_driver"},
				SourceStepKind:      "compare",
				SourceStepName:      "week2_vs_week1",
				SourceReportPath:    "compare/week2_vs_week1.html",
				SourceReportLabel:   "week2_vs_week1",
			}},
			Warnings: []string{"compare step \"week2_vs_week1\": missing JSON artifact"},
		},
		Steps: []workflow.StepRecord{},
	}
	if err := workflow.WriteManifest(filepath.Join(outputDir, "manifest.json"), manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	statusCmd := NewRootCommand()
	statusCmd.SetArgs([]string{"workflow", "status", outputDir, "--format", "json"})
	statusCmd.SilenceUsage = true
	statusCmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return statusCmd.Execute() })
	if err != nil {
		t.Fatalf("workflow status: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	var decoded struct {
		WorkflowSummary workflow.WorkflowSummary `json:"workflow_summary"`
	}
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
		t.Fatalf("decode json output: %v\n%s", err, stdout)
	}
	if len(decoded.WorkflowSummary.Findings) != 1 {
		t.Fatalf("expected 1 finding, got %#v", decoded.WorkflowSummary)
	}
	if len(decoded.WorkflowSummary.Recommendations) != 1 {
		t.Fatalf("expected 1 recommendation, got %#v", decoded.WorkflowSummary)
	}
	if len(decoded.WorkflowSummary.Warnings) != 1 {
		t.Fatalf("expected 1 warning, got %#v", decoded.WorkflowSummary)
	}
}

func TestWorkflowStatusShowsIncompleteWhenArtifactMissing(t *testing.T) {
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	if err := cmd.Execute(); err != nil {
		t.Fatalf("workflow run: %v", err)
	}
	if err := os.Remove(filepath.Join(outputDir, "compare", "week2_vs_week1.json")); err != nil {
		t.Fatalf("remove compare artifact: %v", err)
	}

	statusCmd := NewRootCommand()
	statusCmd.SetArgs([]string{"workflow", "status", outputDir})
	statusCmd.SilenceUsage = true
	statusCmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return statusCmd.Execute() })
	if err != nil {
		t.Fatalf("workflow status: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	for _, token := range []string{"Runtime State: incomplete", "rerun compare:week2_vs_week1", "artifact file missing"} {
		if !strings.Contains(stdout, token) {
			t.Fatalf("expected %q in stdout, got %q", token, stdout)
		}
	}
}

func TestWorkflowStatusLegacyManifestRemainsInspectable(t *testing.T) {
	outputDir := t.TempDir()
	legacyManifest := `{
  "workflow_name": "legacy-run",
  "status": "failed",
  "steps": []
}`
	if err := os.WriteFile(filepath.Join(outputDir, "manifest.json"), []byte(legacyManifest), 0o644); err != nil {
		t.Fatalf("write legacy manifest: %v", err)
	}

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "status", outputDir, "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("workflow status: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	var decoded struct {
		ManifestVersion int                      `json:"manifest_version"`
		Resumable       bool                     `json:"resumable"`
		ResumeError     string                   `json:"resume_error"`
		WorkflowSummary workflow.WorkflowSummary `json:"workflow_summary"`
	}
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
		t.Fatalf("decode json output: %v\n%s", err, stdout)
	}
	if decoded.ManifestVersion != 0 || decoded.Resumable {
		t.Fatalf("unexpected legacy status payload: %#v", decoded)
	}
	if !strings.Contains(decoded.ResumeError, "legacy format") {
		t.Fatalf("expected legacy format error, got %#v", decoded)
	}
	if decoded.WorkflowSummary.Findings == nil || decoded.WorkflowSummary.Recommendations == nil || decoded.WorkflowSummary.Warnings == nil {
		t.Fatalf("expected normalized workflow_summary arrays, got %#v", decoded.WorkflowSummary)
	}
}

func TestWorkflowStatusTextOutputIncludesWorkflowSummarySections(t *testing.T) {
	outputDir := t.TempDir()
	manifest := workflow.Manifest{
		ManifestVersion: 2,
		WorkflowName:    "status-summary-text",
		Status:          "success",
		WorkflowSummary: workflow.WorkflowSummary{
			Findings: []workflow.WorkflowFinding{{
				Kind:              "pattern_driver",
				Title:             "Top pattern driver",
				Summary:           "refunds.create drove most row growth",
				SourceStepKind:    "compare",
				SourceStepName:    "week2_vs_week1",
				SourceReportPath:  "compare/week2_vs_week1.html",
				SourceReportLabel: "week2_vs_week1",
			}},
			Recommendations: []workflow.WorkflowRecommendation{{
				Kind:                "check_pattern_driver",
				Priority:            "high",
				Title:               "Check pattern driver",
				Summary:             "Review the source report.",
				RelatedFindingKinds: []string{"pattern_driver"},
				SourceStepKind:      "compare",
				SourceStepName:      "week2_vs_week1",
				SourceReportPath:    "compare/week2_vs_week1.html",
				SourceReportLabel:   "week2_vs_week1",
			}},
			Warnings: []string{"compare step \"week2_vs_week1\": missing JSON artifact"},
		},
		Steps: []workflow.StepRecord{},
	}
	if err := workflow.WriteManifest(filepath.Join(outputDir, "manifest.json"), manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	statusCmd := NewRootCommand()
	statusCmd.SetArgs([]string{"workflow", "status", outputDir})
	statusCmd.SilenceUsage = true
	statusCmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return statusCmd.Execute() })
	if err != nil {
		t.Fatalf("workflow status: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	for _, token := range []string{
		"Workflow Recommendations",
		"Workflow Findings",
		"Workflow Summary Warnings",
		"Check pattern driver",
		"Top pattern driver",
		`compare step "week2_vs_week1": missing JSON artifact`,
	} {
		if !strings.Contains(stdout, token) {
			t.Fatalf("expected %q in stdout, got %q", token, stdout)
		}
	}
}

func TestWorkflowStatusTextOutputOmitsEmptyWorkflowSummarySections(t *testing.T) {
	outputDir := t.TempDir()
	manifest := workflow.Manifest{
		ManifestVersion: 2,
		WorkflowName:    "status-summary-empty-sections",
		Status:          "success",
		WorkflowSummary: workflow.WorkflowSummary{
			Findings:        []workflow.WorkflowFinding{},
			Recommendations: []workflow.WorkflowRecommendation{},
			Warnings:        []string{"compare step \"week2_vs_week1\": missing JSON artifact"},
		},
		Steps: []workflow.StepRecord{},
	}
	if err := workflow.WriteManifest(filepath.Join(outputDir, "manifest.json"), manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	statusCmd := NewRootCommand()
	statusCmd.SetArgs([]string{"workflow", "status", outputDir})
	statusCmd.SilenceUsage = true
	statusCmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return statusCmd.Execute() })
	if err != nil {
		t.Fatalf("workflow status: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	if !strings.Contains(stdout, "Workflow Summary Warnings") {
		t.Fatalf("expected warnings section, got %q", stdout)
	}
	for _, token := range []string{"Workflow Recommendations", "Workflow Findings"} {
		if strings.Contains(stdout, token) {
			t.Fatalf("expected %q to be omitted, got %q", token, stdout)
		}
	}
}

func TestWorkflowStatusRejectsMissingManifest(t *testing.T) {
	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "status", t.TempDir()})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	err := cmd.Execute()
	if err == nil {
		t.Fatal("expected missing manifest error")
	}
	if !strings.Contains(err.Error(), "manifest.json") {
		t.Fatalf("expected manifest error, got %v", err)
	}
}

func TestWorkflowStatusRejectsUnsupportedFormat(t *testing.T) {
	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "status", t.TempDir(), "--format", "yaml"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	err := cmd.Execute()
	if err == nil {
		t.Fatal("expected invalid format error")
	}
	if !strings.Contains(err.Error(), "unsupported workflow status format") {
		t.Fatalf("expected invalid format error, got %v", err)
	}
}

func TestWorkflowStatusShowsPlanLoadFailureAsNonResumable(t *testing.T) {
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	if err := cmd.Execute(); err != nil {
		t.Fatalf("workflow run: %v", err)
	}

	manifestPath := filepath.Join(outputDir, "manifest.json")
	manifest, err := workflowManifestFromJSON(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	// Overwrite the trusted plan.yaml with invalid YAML to trigger load failure
	brokenPlanPath := filepath.Join(outputDir, "plan.yaml")
	if err := os.WriteFile(brokenPlanPath, []byte("not: [valid"), 0o644); err != nil {
		t.Fatalf("write broken plan: %v", err)
	}
	manifest.PlanPath = brokenPlanPath
	manifest.PlanSHA256, err = computeFileSHA256(brokenPlanPath)
	if err != nil {
		t.Fatalf("hash broken plan: %v", err)
	}
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	if err := os.WriteFile(manifestPath, append(manifestBytes, '\n'), 0o644); err != nil {
		t.Fatalf("rewrite manifest: %v", err)
	}

	t.Run("text", func(t *testing.T) {
		statusCmd := NewRootCommand()
		statusCmd.SetArgs([]string{"workflow", "status", outputDir})
		statusCmd.SilenceUsage = true
		statusCmd.SilenceErrors = true

		stdout, stderr, err := captureStdoutStderrRun(t, func() error { return statusCmd.Execute() })
		if err != nil {
			t.Fatalf("workflow status: %v", err)
		}
		if strings.TrimSpace(stderr) != "" {
			t.Fatalf("expected empty stderr, got %q", stderr)
		}
		for _, token := range []string{"Resumable: no", "Reason:", "load plan"} {
			if !strings.Contains(stdout, token) {
				t.Fatalf("expected %q in stdout, got %q", token, stdout)
			}
		}
		if strings.Contains(stdout, "Resume Preview") {
			t.Fatalf("expected preview to be omitted when plan load fails, got %q", stdout)
		}
	})

	t.Run("json", func(t *testing.T) {
		statusCmd := NewRootCommand()
		statusCmd.SetArgs([]string{"workflow", "status", outputDir, "--format", "json"})
		statusCmd.SilenceUsage = true
		statusCmd.SilenceErrors = true

		stdout, stderr, err := captureStdoutStderrRun(t, func() error { return statusCmd.Execute() })
		if err != nil {
			t.Fatalf("workflow status: %v", err)
		}
		if strings.TrimSpace(stderr) != "" {
			t.Fatalf("expected empty stderr, got %q", stderr)
		}
		var decoded struct {
			Resumable     bool   `json:"resumable"`
			ResumeError   string `json:"resume_error"`
			ResumePreview []any  `json:"resume_preview"`
		}
		if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
			t.Fatalf("decode json output: %v\n%s", err, stdout)
		}
		if decoded.Resumable {
			t.Fatalf("expected resumable false, got %#v", decoded)
		}
		if !strings.Contains(decoded.ResumeError, "load plan") {
			t.Fatalf("expected load plan error, got %#v", decoded)
		}
		if len(decoded.ResumePreview) != 0 {
			t.Fatalf("expected preview to be omitted, got %#v", decoded)
		}
	})
}

func TestWorkflowStatusOutsidePlanPathDegradesToNonResumable(t *testing.T) {
	outputDir := t.TempDir()
	outsideDir := t.TempDir()
	outsidePlan := filepath.Join(outsideDir, "plan.yaml")
	if err := os.WriteFile(outsidePlan, []byte("version: 1\n"), 0o644); err != nil {
		t.Fatalf("write outside plan: %v", err)
	}

	manifest := workflow.Manifest{
		ManifestVersion: 2,
		WorkflowName:    "trust-test",
		PlanPath:        outsidePlan,
		Status:          "success",
		Steps:           []workflow.StepRecord{},
	}
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outputDir, "manifest.json"), append(manifestBytes, '\n'), 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	t.Run("text", func(t *testing.T) {
		cmd := NewRootCommand()
		cmd.SetArgs([]string{"workflow", "status", outputDir})
		cmd.SilenceUsage = true
		cmd.SilenceErrors = true

		stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
		if err != nil {
			t.Fatalf("workflow status should succeed: %v", err)
		}
		if strings.TrimSpace(stderr) != "" {
			t.Fatalf("expected empty stderr, got %q", stderr)
		}
		if !strings.Contains(stdout, "Resumable: no") {
			t.Fatalf("expected Resumable: no, got %q", stdout)
		}
		if !strings.Contains(stdout, "Reason:") || !strings.Contains(stdout, "trust") {
			t.Fatalf("expected trust-boundary reason, got %q", stdout)
		}
	})

	t.Run("json", func(t *testing.T) {
		cmd := NewRootCommand()
		cmd.SetArgs([]string{"workflow", "status", outputDir, "--format", "json"})
		cmd.SilenceUsage = true
		cmd.SilenceErrors = true

		stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
		if err != nil {
			t.Fatalf("workflow status should succeed: %v", err)
		}
		if strings.TrimSpace(stderr) != "" {
			t.Fatalf("expected empty stderr, got %q", stderr)
		}
		var decoded struct {
			Resumable   bool   `json:"resumable"`
			ResumeError string `json:"resume_error"`
		}
		if err := json.Unmarshal([]byte(stdout), &decoded); err != nil {
			t.Fatalf("decode json: %v\n%s", err, stdout)
		}
		if decoded.Resumable {
			t.Fatal("expected resumable false")
		}
		if !strings.Contains(decoded.ResumeError, "trust") {
			t.Fatalf("expected trust-boundary resume_error, got %q", decoded.ResumeError)
		}
	})
}
