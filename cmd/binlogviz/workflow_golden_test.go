// Package binlogviz verifies stable workflow command golden outputs.
package binlogviz

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestWorkflowRunGoldenManifest(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	if err := cmd.Execute(); err != nil {
		t.Fatalf("workflow run: %v", err)
	}

	manifestPath := filepath.Join(outputDir, "manifest.json")
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}

	got := normalizeWorkflowManifest(string(data), outputDir, snapshotDir)
	want := mustReadGolden(t, "workflow-basic-manifest.golden.json")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow manifest golden mismatch\n%s", diff)
	}
}

func TestWorkflowRunGoldenArtifactTree(t *testing.T) {
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	if err := cmd.Execute(); err != nil {
		t.Fatalf("workflow run: %v", err)
	}

	tree := listArtifactTree(t, outputDir)
	got := normalizeWorkflowTree(tree, outputDir)
	want := mustReadGolden(t, "workflow-basic-tree.golden.txt")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow artifact tree golden mismatch\n%s", diff)
	}
}

func TestWorkflowRunGoldenFailedManifest(t *testing.T) {
	planDir := t.TempDir()
	outputDir := filepath.Join(t.TempDir(), "artifacts")

	plan := strings.ReplaceAll(`
version: 1
workflow:
  name: failing-test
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

	manifestPath := filepath.Join(outputDir, "manifest.json")
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}

	got := normalizeWorkflowManifest(string(data), outputDir, "")
	want := mustReadGolden(t, "workflow-failed-manifest.golden.json")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow failed manifest golden mismatch\n%s", diff)
	}
}

func TestWorkflowValidateGoldenTextValid(t *testing.T) {
	_, outputDir, planPath, _ := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "validate", planPath})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("workflow validate: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	got := strings.ReplaceAll(stdout, outputDir, "<output-dir>")
	want := mustReadGolden(t, "workflow-validate-valid.golden.txt")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow validate valid text golden mismatch\n%s", diff)
	}
}

func TestWorkflowValidateGoldenTextInvalid(t *testing.T) {
	planDir := t.TempDir()
	planPath := filepath.Join(planDir, "invalid-plan.yaml")
	plan := `
version: 1
workflow:
  name: invalid
  output_dir: ./artifacts
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
windows:
  - name: baseline
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
compare:
  - name: drift
    current: incident
    baseline: baseline
    formats: [json]
`
	if err := os.WriteFile(planPath, []byte(plan), 0o644); err != nil {
		t.Fatalf("write plan: %v", err)
	}

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "validate", planPath})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err == nil {
		t.Fatal("expected workflow validate to fail")
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	want := mustReadGolden(t, "workflow-validate-invalid.golden.txt")
	if diff := diffGolden(want, stdout); diff != "" {
		t.Fatalf("workflow validate invalid text golden mismatch\n%s", diff)
	}
}

func TestWorkflowValidateGoldenJSONValid(t *testing.T) {
	_, outputDir, planPath, _ := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "validate", planPath, "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("workflow validate: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	got := strings.ReplaceAll(stdout, outputDir, "<output-dir>")
	want := mustReadGolden(t, "workflow-validate-valid.golden.json")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow validate valid json golden mismatch\n%s", diff)
	}
}

func TestWorkflowValidateGoldenJSONInvalid(t *testing.T) {
	planDir := t.TempDir()
	planPath := filepath.Join(planDir, "invalid-plan.yaml")
	plan := `
version: 1
workflow:
  name: invalid
  output_dir: ./artifacts
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
windows:
  - name: baseline
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
compare:
  - name: drift
    current: incident
    baseline: baseline
    formats: [json]
`
	if err := os.WriteFile(planPath, []byte(plan), 0o644); err != nil {
		t.Fatalf("write plan: %v", err)
	}

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "validate", planPath, "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err == nil {
		t.Fatal("expected workflow validate to fail")
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	want := mustReadGolden(t, "workflow-validate-invalid.golden.json")
	if diff := diffGolden(want, stdout); diff != "" {
		t.Fatalf("workflow validate invalid json golden mismatch\n%s", diff)
	}
}

func TestWorkflowDescribeGoldenText(t *testing.T) {
	_, outputDir, planPath, _ := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "describe", planPath})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("workflow describe: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	got := strings.ReplaceAll(stdout, outputDir, "<output-dir>")
	want := mustReadGolden(t, "workflow-describe.golden.txt")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow describe text golden mismatch\n%s", diff)
	}
}

func TestWorkflowDescribeGoldenJSON(t *testing.T) {
	_, outputDir, planPath, _ := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "describe", planPath, "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("workflow describe: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	got := strings.ReplaceAll(stdout, outputDir, "<output-dir>")
	want := mustReadGolden(t, "workflow-describe.golden.json")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow describe json golden mismatch\n%s", diff)
	}
}

func normalizeWorkflowManifest(raw, outputDir, snapshotDir string) string {
	out := strings.ReplaceAll(raw, outputDir, "<output-dir>")
	if snapshotDir != "" {
		out = strings.ReplaceAll(out, snapshotDir, "<snapshot-dir>")
	}
	// Normalize dynamic timestamp fields
	out = timestampPattern.ReplaceAllString(out, `"<timestamp>"`)
	// plan_path now points at the workflow-root copy: <output-dir>/plan.yaml.
	// Normalize top-level error (locale-dependent OS messages)
	out = manifestErrorPattern.ReplaceAllString(out, `"error": "<discovery-error>"`)
	// Normalize plan_sha256 (changes with plan content)
	out = planSHA256Pattern.ReplaceAllString(out, `"plan_sha256": "<plan-sha>"`)
	out = runIDPattern.ReplaceAllString(out, `"run_id": "<run-id>"`)
	// Normalize resolved_input_files (contains temp paths)
	out = resolvedFilesPattern.ReplaceAllString(out, `"resolved_input_files": ["<resolved-files>"]`)
	return out
}

func normalizeWorkflowTree(lines []string, outputDir string) string {
	normalized := make([]string, len(lines))
	for i, l := range lines {
		normalized[i] = strings.ReplaceAll(l, outputDir, "<output-dir>")
	}
	return strings.Join(normalized, "\n")
}

func listArtifactTree(t *testing.T, root string) []string {
	t.Helper()
	var lines []string
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		lines = append(lines, rel)
		return nil
	})
	if err != nil {
		t.Fatalf("walk artifact tree: %v", err)
	}
	return lines
}

func TestWorkflowIndexGoldenSuccess(t *testing.T) {
	forceEnglishRuntimeOutput(t)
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

	got := normalizeWorkflowIndex(string(data), outputDir, snapshotDir)
	want := mustReadGolden(t, "workflow-basic-index.golden.html")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow index success golden mismatch\n%s", diff)
	}
}

func TestWorkflowIndexGoldenFailure(t *testing.T) {
	planDir := t.TempDir()
	outputDir := filepath.Join(t.TempDir(), "artifacts")

	plan := strings.ReplaceAll(`
version: 1
workflow:
  name: failing-index-golden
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
		t.Fatalf("read index.html: %v", err)
	}

	got := normalizeWorkflowIndex(string(data), outputDir, "")
	want := mustReadGolden(t, "workflow-failed-index.golden.html")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow index failure golden mismatch\n%s", diff)
	}
}

func TestWorkflowStatusTextGoldenSuccess(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	runCmd := NewRootCommand()
	runCmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	runCmd.SilenceUsage = true
	runCmd.SilenceErrors = true
	if err := runCmd.Execute(); err != nil {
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

	got := normalizeWorkflowStatusOutput(stdout, outputDir)
	want := mustReadGolden(t, "workflow-status-success.golden.txt")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow status success text golden mismatch\n%s", diff)
	}
}

func TestWorkflowStatusJSONGoldenSuccess(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	runCmd := NewRootCommand()
	runCmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	runCmd.SilenceUsage = true
	runCmd.SilenceErrors = true
	if err := runCmd.Execute(); err != nil {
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

	got := normalizeWorkflowStatusOutput(stdout, outputDir)
	want := mustReadGolden(t, "workflow-status-success.golden.json")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow status success json golden mismatch\n%s", diff)
	}
}

func TestWorkflowStatusTextGoldenIncomplete(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	_, outputDir, planPath, snapshotDir := setupWorkflowTestWithSnapshots(t, "basic-plan.yaml")

	runCmd := NewRootCommand()
	runCmd.SetArgs([]string{"workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir})
	runCmd.SilenceUsage = true
	runCmd.SilenceErrors = true
	if err := runCmd.Execute(); err != nil {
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

	got := normalizeWorkflowStatusOutput(stdout, outputDir)
	want := mustReadGolden(t, "workflow-status-incomplete.golden.txt")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow status incomplete text golden mismatch\n%s", diff)
	}
}

func TestWorkflowStatusJSONGoldenLegacy(t *testing.T) {
	outputDir := t.TempDir()
	legacyManifest := `{
  "workflow_name": "legacy-run",
  "status": "failed",
  "steps": []
}`
	if err := os.WriteFile(filepath.Join(outputDir, "manifest.json"), []byte(legacyManifest), 0o644); err != nil {
		t.Fatalf("write legacy manifest: %v", err)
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

	got := normalizeWorkflowStatusOutput(stdout, outputDir)
	want := mustReadGolden(t, "workflow-status-legacy.golden.json")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow status legacy json golden mismatch\n%s", diff)
	}
}

func TestWorkflowCleanTextGoldenDryRun(t *testing.T) {
	outputDir := setupWorkflowCleanCommandFixture(t)

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "clean", outputDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("workflow clean: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	got := normalizeWorkflowCleanOutput(stdout, outputDir)
	want := mustReadGolden(t, "workflow-clean-dry-run.golden.txt")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow clean dry-run text golden mismatch\n%s", diff)
	}
}

func TestWorkflowCleanJSONGoldenDryRun(t *testing.T) {
	outputDir := setupWorkflowCleanCommandFixture(t)

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "clean", outputDir, "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("workflow clean: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	got := normalizeWorkflowCleanOutput(stdout, outputDir)
	want := mustReadGolden(t, "workflow-clean-dry-run.golden.json")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow clean dry-run json golden mismatch\n%s", diff)
	}
}

func TestWorkflowCleanTextGoldenApply(t *testing.T) {
	outputDir := setupWorkflowCleanCommandFixture(t)

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "clean", outputDir, "--apply", "--include-snapshots", "--snapshot-dir", filepath.Join(outputDir, "snapshots")})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("workflow clean apply: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	got := normalizeWorkflowCleanOutput(stdout, outputDir)
	want := mustReadGolden(t, "workflow-clean-apply.golden.txt")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow clean apply text golden mismatch\n%s", diff)
	}
}

func TestWorkflowExportGoldenTextSuccess(t *testing.T) {
	outputDir := setupWorkflowExportCommandFixture(t)

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "export", outputDir})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("workflow export: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	got := normalizeWorkflowExportOutput(stdout, outputDir, outputDir+".zip")
	want := mustReadGolden(t, "workflow-export-success.golden.txt")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow export success text golden mismatch\n%s", diff)
	}
}

func TestWorkflowExportGoldenJSONSuccess(t *testing.T) {
	outputDir := setupWorkflowExportCommandFixture(t)

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"workflow", "export", outputDir, "--format", "json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true

	stdout, stderr, err := captureStdoutStderrRun(t, func() error { return cmd.Execute() })
	if err != nil {
		t.Fatalf("workflow export: %v", err)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}

	got := normalizeWorkflowExportOutput(stdout, outputDir, outputDir+".zip")
	want := mustReadGolden(t, "workflow-export-success.golden.json")
	if diff := diffGolden(want, got); diff != "" {
		t.Fatalf("workflow export success json golden mismatch\n%s", diff)
	}
}

func normalizeWorkflowIndex(raw, outputDir, snapshotDir string) string {
	out := strings.ReplaceAll(raw, outputDir, "<output-dir>")
	if snapshotDir != "" {
		out = strings.ReplaceAll(out, snapshotDir, "<snapshot-dir>")
	}
	out = timestampPattern.ReplaceAllString(out, `<timestamp>`)
	out = regexp.MustCompile(`\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z`).ReplaceAllString(out, `<timestamp>`)
	testRoot := filepath.Dir(filepath.Dir(outputDir))
	if testRoot != "" && testRoot != "." && testRoot != "/" {
		out = strings.ReplaceAll(out, testRoot+"/", "<test-root>/")
	}
	// Normalize workflow error text (locale-dependent)
	out = regexp.MustCompile(`discover binlog files: [^<]+`).ReplaceAllString(out, `<discovery-error>`)
	return out
}

func normalizeWorkflowStatusOutput(raw, outputDir string) string {
	out := strings.ReplaceAll(raw, outputDir, "<output-dir>")
	testRoot := filepath.Dir(filepath.Dir(outputDir))
	if testRoot != "" && testRoot != "." && testRoot != "/" {
		out = strings.ReplaceAll(out, testRoot+"/", "<test-root>/")
	}
	out = planSHA256Pattern.ReplaceAllString(out, `"plan_sha256": "<plan-sha>"`)
	return out
}

func normalizeWorkflowCleanOutput(raw, outputDir string) string {
	out := raw
	// workflow clean reports symlink-resolved paths (t.TempDir is under
	// /private/var on darwin); mask the resolved forms before the raw ones.
	if resolved, err := filepath.EvalSymlinks(outputDir); err == nil {
		out = strings.ReplaceAll(out, resolved, "<output-dir>")
	}
	out = strings.ReplaceAll(out, outputDir, "<output-dir>")
	testRoot := filepath.Dir(filepath.Dir(outputDir))
	if resolved, err := filepath.EvalSymlinks(testRoot); err == nil {
		out = strings.ReplaceAll(out, resolved+"/", "<test-root>/")
	}
	if testRoot != "" && testRoot != "." && testRoot != "/" {
		out = strings.ReplaceAll(out, testRoot+"/", "<test-root>/")
	}
	return trashIDPattern.ReplaceAllString(out, "/.trash/<trash-id>")
}

func normalizeWorkflowExportOutput(raw, outputDir, archivePath string) string {
	out := strings.ReplaceAll(raw, archivePath, "<archive-path>")
	out = strings.ReplaceAll(out, outputDir, "<output-dir>")
	testRoot := filepath.Dir(filepath.Dir(outputDir))
	if testRoot != "" && testRoot != "." && testRoot != "/" {
		out = strings.ReplaceAll(out, testRoot+"/", "<test-root>/")
	}
	return out
}
