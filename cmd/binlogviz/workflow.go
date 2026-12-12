// Package binlogviz defines the workflow CLI commands for run, resume, validate, describe, status, clean, and export.
package binlogviz

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"binlogviz/internal/clierr"
	"binlogviz/internal/displaytz"
	"binlogviz/internal/i18n"
	"binlogviz/internal/snapshot"
	"binlogviz/internal/workflow"
)

func newWorkflowCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "workflow",
		Short: i18n.T("cmd.workflow.short"),
		Example: `  binlogviz workflow validate incident.yaml
  binlogviz workflow run incident.yaml --output-dir incident-out
  binlogviz workflow status incident-out`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Run: func(cmd *cobra.Command, args []string) {
			_ = cmd.Help()
		},
	}
	cmd.AddCommand(newWorkflowRunCommand())
	cmd.AddCommand(newWorkflowResumeCommand())
	cmd.AddCommand(newWorkflowValidateCommand())
	cmd.AddCommand(newWorkflowDescribeCommand())
	cmd.AddCommand(newWorkflowStatusCommand())
	cmd.AddCommand(newWorkflowCleanCommand())
	cmd.AddCommand(newWorkflowExportCommand())
	return cmd
}

type workflowDescribeOptions struct {
	format string
}

type workflowStatusOptions struct {
	format string
}

type workflowCleanOptions struct {
	snapshotDir      string
	force            bool
	apply            bool
	includeSnapshots bool
	format           string
}

type workflowExportOptions struct {
	output           string
	includeSnapshots bool
	format           string
}

func newWorkflowStatusCommand() *cobra.Command {
	opts := &workflowStatusOptions{}

	cmd := &cobra.Command{
		Use:   i18n.T("cmd.workflow.status.use"),
		Short: i18n.T("cmd.workflow.status.short"),
		Example: `  binlogviz workflow status incident-out
  binlogviz workflow status incident-out --format json`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.format != "text" && opts.format != "json" {
				return clierr.Errorf(clierr.KindUsage, "%s", i18n.Tf("error.workflowFormat", map[string]any{"Command": "status", "Value": opts.format}))
			}

			outputDir := args[0]
			manifestPath := filepath.Join(outputDir, "manifest.json")
			manifest, err := workflowManifestFromJSON(manifestPath)
			if err != nil {
				return clierr.Errorf(clierr.KindInput, "read workflow manifest %s: %w", manifestPath, err)
			}

			var plan *workflow.Plan
			var planLoadErr error
			if manifest.PlanPath != "" {
				// Trust-boundary check: only open the rooted plan.yaml.
				if canonicalPlanPath, trustErr := workflow.ValidateWorkflowPlanPath(outputDir, manifest.PlanPath); trustErr == nil {
					f, err := os.Open(canonicalPlanPath)
					if err == nil {
						defer func() { _ = f.Close() }()
						loaded, loadErr := workflow.LoadPlan(f)
						if loadErr == nil {
							plan = &loaded
						} else {
							planLoadErr = clierr.Errorf(clierr.KindInput, "cannot resume: load plan: %w", loadErr)
						}
					}
				}
			}

			status, err := workflow.BuildStatus(outputDir, manifest, plan)
			if planLoadErr != nil {
				status.Resumable = false
				status.ResumeError = planLoadErr.Error()
				status.ResumePreview = nil
			}
			if err != nil {
				return err
			}
			return writeWorkflowStatusOutput(cmd.OutOrStdout(), opts.format, status)
		},
	}

	cmd.Flags().StringVar(&opts.format, "format", "text", i18n.T("cmd.workflow.flag.format"))

	return cmd
}

func newWorkflowCleanCommand() *cobra.Command {
	opts := &workflowCleanOptions{}

	cmd := &cobra.Command{
		Use:   i18n.T("cmd.workflow.clean.use"),
		Short: i18n.T("cmd.workflow.clean.short"),
		Example: `  binlogviz workflow clean incident-out
  binlogviz workflow clean incident-out --format json`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.format != "text" && opts.format != "json" {
				return clierr.Errorf(clierr.KindUsage, "%s", i18n.Tf("error.workflowFormat", map[string]any{"Command": "clean", "Value": opts.format}))
			}

			outputDir := args[0]
			manifest, unlock, err := lockAndLoadWorkflowManifest(outputDir, func(manifestPath string, err error) error {
				return clierr.Errorf(clierr.KindInput, "read workflow manifest %s: %w", manifestPath, err)
			})
			if err != nil {
				return err
			}
			defer unlock()

			snapshotDir := ""
			if opts.includeSnapshots {
				// Never from the manifest alone (ADR 0009 §8).
				snapshotDir, err = snapshot.ResolveSnapshotDir(opts.snapshotDir)
				if err != nil {
					return clierr.Errorf(clierr.KindInput, "resolve snapshot dir: %w", err)
				}
			}
			result, err := workflow.DiscoverCleanCandidatesWithOptions(outputDir, manifest, workflow.CleanOptions{
				IncludeSnapshots: opts.includeSnapshots,
				Force:            opts.force,
				SnapshotDir:      snapshotDir,
			})
			if err != nil {
				return err
			}
			if opts.apply {
				result, err = workflow.ApplyClean(result)
				if err != nil {
					return err
				}
			}
			if err := writeWorkflowCleanOutput(cmd.OutOrStdout(), opts.format, result); err != nil {
				return err
			}
			if opts.apply && len(result.Skipped) > 0 {
				causes := make([]string, 0, len(result.Skipped))
				for _, path := range result.Skipped {
					causes = append(causes, path+": "+result.SkipReasons[path])
				}
				return clierr.Errorf(clierr.KindOutput, "%s", i18n.Tf("error.workflowCleanSkipped", map[string]any{"Count": len(result.Skipped), "Reasons": strings.Join(causes, "; ")}))
			}
			return nil
		},
	}

	cmd.Flags().BoolVar(&opts.apply, "apply", false, i18n.T("cmd.workflow.flag.apply"))
	cmd.Flags().BoolVar(&opts.includeSnapshots, "include-snapshots", false, i18n.T("cmd.workflow.flag.includeSnapshots"))
	cmd.Flags().StringVar(&opts.snapshotDir, "snapshot-dir", "", i18n.T("cmd.workflow.flag.cleanSnapshotDir"))
	cmd.Flags().BoolVar(&opts.force, "force", false, i18n.T("cmd.workflow.flag.force"))
	cmd.Flags().StringVar(&opts.format, "format", "text", i18n.T("cmd.workflow.flag.format"))

	return cmd
}

func newWorkflowExportCommand() *cobra.Command {
	opts := &workflowExportOptions{}

	cmd := &cobra.Command{
		Use:   i18n.T("cmd.workflow.export.use"),
		Short: i18n.T("cmd.workflow.export.short"),
		Example: `  binlogviz workflow export incident-out --output incident.zip
  binlogviz workflow export incident-out --format json --output incident.zip`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.format != "text" && opts.format != "json" {
				return clierr.Errorf(clierr.KindUsage, "%s", i18n.Tf("error.workflowFormat", map[string]any{"Command": "export", "Value": opts.format}))
			}

			outputDir := args[0]
			manifestPath := filepath.Join(outputDir, "manifest.json")
			manifest, err := workflowManifestFromJSON(manifestPath)
			if err != nil {
				return clierr.Errorf(clierr.KindInput, "read workflow manifest %s: %w", manifestPath, err)
			}

			archivePath, err := resolveWorkflowExportArchivePath(outputDir, opts.output)
			if err != nil {
				return err
			}

			result, err := workflow.BuildExport(outputDir, manifest, workflow.ExportOptions{IncludeSnapshots: opts.includeSnapshots})
			if err != nil {
				return err
			}
			if err := workflow.WriteExportArchive(archivePath, result); err != nil {
				return err
			}
			if !result.PlanIncluded {
				// Scripts that read only the exit code must still see this.
				// With JSON errors it is one JSON line, like errors.
				if jsonErrors() {
					line, _ := json.Marshal(map[string]any{"warning": map[string]string{"code": "plan_not_included", "message": result.PlanWarning}})
					_, _ = fmt.Fprintln(cmd.ErrOrStderr(), string(line))
				} else {
					_, _ = fmt.Fprint(cmd.ErrOrStderr(), i18n.Tf("warning.workflowPlanNotIncluded", map[string]any{"Reason": result.PlanWarning}))
				}
			}

			return writeWorkflowExportOutput(cmd.OutOrStdout(), opts.format, buildWorkflowExportOutput(manifest.WorkflowName, outputDir, archivePath, opts.format, result))
		},
	}

	cmd.Flags().StringVarP(&opts.output, "output", "o", "", i18n.T("cmd.workflow.flag.output"))
	cmd.Flags().BoolVar(&opts.includeSnapshots, "include-snapshots", false, i18n.T("cmd.workflow.flag.exportIncludeSnapshots"))
	cmd.Flags().StringVar(&opts.format, "format", "text", i18n.T("cmd.workflow.flag.format"))

	return cmd
}

func newWorkflowDescribeCommand() *cobra.Command {
	opts := &workflowDescribeOptions{}

	cmd := &cobra.Command{
		Use:   i18n.T("cmd.workflow.describe.use"),
		Short: i18n.T("cmd.workflow.describe.short"),
		Example: `  binlogviz workflow describe incident.yaml
  binlogviz workflow describe incident.yaml --format json`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.format != "text" && opts.format != "json" {
				return clierr.Errorf(clierr.KindUsage, "%s", i18n.Tf("error.workflowFormat", map[string]any{"Command": "describe", "Value": opts.format}))
			}

			planPath := args[0]
			f, err := os.Open(planPath)
			if err != nil {
				openErr := clierr.Errorf(clierr.KindInput, "open workflow plan: %w", err)
				writeWorkflowValidateFailure(cmd.OutOrStdout(), opts.format, openErr)
				return openErr
			}
			defer func() { _ = f.Close() }()

			plan, err := workflow.LoadPlan(f)
			if err != nil {
				writeWorkflowValidateFailure(cmd.OutOrStdout(), opts.format, err)
				return err
			}

			desc := workflow.BuildDescriptionIn(plan, displaytz.From(cmd.Context()))
			return writeWorkflowDescribeOutput(cmd.OutOrStdout(), opts.format, desc)
		},
	}

	cmd.Flags().StringVar(&opts.format, "format", "text", i18n.T("cmd.workflow.flag.format"))

	return cmd
}

type workflowValidateOptions struct {
	format string
}

func newWorkflowValidateCommand() *cobra.Command {
	opts := &workflowValidateOptions{}

	cmd := &cobra.Command{
		Use:   i18n.T("cmd.workflow.validate.use"),
		Short: i18n.T("cmd.workflow.validate.short"),
		Example: `  binlogviz workflow validate incident.yaml
  binlogviz workflow validate incident.yaml --format json`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.format != "text" && opts.format != "json" {
				return clierr.Errorf(clierr.KindUsage, "%s", i18n.Tf("error.workflowFormat", map[string]any{"Command": "validate", "Value": opts.format}))
			}

			planPath := args[0]
			f, err := os.Open(planPath)
			if err != nil {
				openErr := clierr.Errorf(clierr.KindInput, "open workflow plan: %w", err)
				writeWorkflowValidateFailure(cmd.OutOrStdout(), opts.format, openErr)
				return openErr
			}
			defer func() { _ = f.Close() }()

			plan, err := workflow.LoadPlan(f)
			if err != nil {
				writeWorkflowValidateFailure(cmd.OutOrStdout(), opts.format, err)
				return err
			}

			return writeWorkflowValidateSuccess(cmd.OutOrStdout(), opts.format, plan, workflow.PlanInputWarnings(plan))
		},
	}

	cmd.Flags().StringVar(&opts.format, "format", "text", i18n.T("cmd.workflow.flag.format"))

	return cmd
}

type workflowRunOptions struct {
	outputDir   string
	snapshotDir string
}

func newWorkflowRunCommand() *cobra.Command {
	opts := &workflowRunOptions{}

	cmd := &cobra.Command{
		Use:           i18n.T("cmd.workflow.run.use"),
		Short:         i18n.T("cmd.workflow.run.short"),
		Example:       `  binlogviz workflow run incident.yaml --output-dir incident-run`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			planPath := args[0]
			stderr := cmd.OutOrStderr()

			f, err := os.Open(planPath)
			if err != nil {
				return clierr.Errorf(clierr.KindInput, "open workflow plan: %w", err)
			}
			defer func() { _ = f.Close() }()

			plan, err := workflow.LoadPlan(f)
			if err != nil {
				return err
			}

			outputDir := plan.Workflow.OutputDir
			if opts.outputDir != "" {
				outputDir = opts.outputDir
			}
			absPlanPath, _ := filepath.Abs(planPath)

			return executeWorkflow(plan, outputDir, opts.snapshotDir, absPlanPath, stderr, displaytz.From(cmd.Context()))
		},
	}

	cmd.Flags().StringVar(&opts.outputDir, "output-dir", "", i18n.T("cmd.workflow.flag.outputDir"))
	cmd.Flags().StringVar(&opts.snapshotDir, "snapshot-dir", "", i18n.T("cmd.workflow.flag.snapshotDir"))

	return cmd
}

type workflowResumeOptions struct {
	snapshotDir string
	rerun       []string
}

func newWorkflowResumeCommand() *cobra.Command {
	opts := &workflowResumeOptions{}

	cmd := &cobra.Command{
		Use:           i18n.T("cmd.workflow.resume.use"),
		Short:         i18n.T("cmd.workflow.resume.short"),
		Example:       `  binlogviz workflow resume incident-out`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			outputDir := args[0]
			stderr := cmd.OutOrStderr()

			return executeResume(outputDir, opts.snapshotDir, opts.rerun, stderr, displaytz.From(cmd.Context()))
		},
	}

	cmd.Flags().StringVar(&opts.snapshotDir, "snapshot-dir", "", i18n.T("cmd.workflow.flag.snapshotDir"))
	cmd.Flags().StringArrayVar(&opts.rerun, "rerun", nil, i18n.T("cmd.workflow.flag.rerun"))

	return cmd
}

// lockAndLoadWorkflowManifest checks that outputDir exists (preserving the
// missing-root input error without creating directories), acquires the
// workflow lock, and reads the authoritative manifest under the lock.
func lockAndLoadWorkflowManifest(outputDir string, wrapErr func(manifestPath string, err error) error) (workflow.Manifest, func(), error) {
	manifestPath := filepath.Join(outputDir, "manifest.json")
	if info, statErr := os.Stat(outputDir); statErr != nil || !info.IsDir() {
		_, err := workflowManifestFromJSON(manifestPath)
		return workflow.Manifest{}, nil, wrapErr(manifestPath, err)
	}
	unlock, err := workflow.LockDir(outputDir)
	if err != nil {
		return workflow.Manifest{}, nil, err
	}
	mf, err := workflowManifestFromJSON(manifestPath)
	if err != nil {
		unlock()
		return workflow.Manifest{}, nil, wrapErr(manifestPath, err)
	}
	return mf, unlock, nil
}

func resolveAbsolutePaths(paths []string) ([]string, error) {
	resolved := make([]string, len(paths))
	for i, p := range paths {
		abs, err := filepath.Abs(p)
		if err != nil {
			return nil, err
		}
		resolved[i] = abs
	}
	return resolved, nil
}

func loadResumableWorkflowPlan(outputDir string, mf workflow.Manifest) (workflow.Plan, error) {
	if mf.ManifestVersion == 0 && mf.WorkflowName == "" && mf.Status == "" && mf.PlanPath == "" && len(mf.Steps) == 0 {
		return workflow.Plan{}, workflow.ValidateResumableManifest(mf, "", "", "")
	}
	if mf.ManifestVersion == 0 {
		return workflow.Plan{}, clierr.Errorf(clierr.KindUnsupported, "%s", i18n.T("error.workflowResumeNoVersion"))
	}
	if mf.ManifestVersion != 2 {
		return workflow.Plan{}, clierr.Errorf(clierr.KindUnsupported, "%s", i18n.Tf("error.workflowResumeVersionUnsupported", map[string]any{"Version": mf.ManifestVersion}))
	}
	if mf.PlanPath == "" {
		return workflow.Plan{}, clierr.Errorf(clierr.KindCorrupt, "%s", i18n.T("error.workflowResumeNoPlanPath"))
	}
	if err := workflow.CheckArtifactVersions(outputDir, mf); err != nil {
		return workflow.Plan{}, err
	}
	canonicalPlanPath, err := workflow.ValidateWorkflowPlanPath(outputDir, mf.PlanPath)
	if err != nil {
		return workflow.Plan{}, err
	}
	f, err := os.Open(canonicalPlanPath)
	if err != nil {
		return workflow.Plan{}, clierr.Errorf(clierr.KindInput, "open plan file %s: %w", canonicalPlanPath, err)
	}
	defer func() { _ = f.Close() }()

	plan, err := workflow.LoadPlan(f)
	if err != nil {
		return workflow.Plan{}, clierr.Errorf(clierr.KindInput, "load plan: %w", err)
	}
	planSHA256, err := computeFileSHA256(canonicalPlanPath)
	if err != nil {
		return workflow.Plan{}, clierr.Errorf(clierr.KindInput, "hash plan file: %w", err)
	}
	if err := workflow.ValidateResumableManifest(mf, outputDir, canonicalPlanPath, planSHA256); err != nil {
		return workflow.Plan{}, err
	}
	return plan, nil
}

func resolveResumeSnapshotDir(outputDir string, plan workflow.Plan, mf workflow.Manifest, override string) (string, error) {
	effective := workflow.ResolveManifestSnapshotDir(outputDir, mf.SnapshotDir)
	if !plan.Defaults.Snapshot.Save {
		return effective, nil
	}
	if override != "" {
		resolved, err := snapshot.ResolveSnapshotDir(override)
		if err != nil {
			return "", clierr.Errorf(clierr.KindOutput, "resolve snapshot dir: %w", err)
		}
		return resolved, nil
	}
	if effective == "" {
		resolved, err := snapshot.ResolveSnapshotDir("")
		if err != nil {
			return "", clierr.Errorf(clierr.KindOutput, "resolve snapshot dir: %w", err)
		}
		return resolved, nil
	}
	return effective, nil
}
