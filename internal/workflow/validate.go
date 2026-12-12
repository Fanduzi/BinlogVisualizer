package workflow

import (
	"binlogviz/internal/clierr"
	"binlogviz/internal/report"
	"binlogviz/internal/snapshot"
	"fmt"
	"os"
	"strings"
	"time"
)

// ValidatePlan checks structural and cross-reference rules for a workflow plan.
func ValidatePlan(plan Plan) error {
	if plan.Version == 0 {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "workflow plan version is required")
	}
	if plan.Version != 1 {
		return clierr.Errorf(clierr.KindUnsupported, "unsupported workflow plan version %d (only version 1 is supported)", plan.Version)
	}
	if plan.Workflow.Name == "" {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "workflow name is required")
	}
	if plan.Workflow.OutputDir == "" {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "workflow output_dir is required")
	}
	if plan.Defaults.Input.FromDir == "" {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.input.from_dir is required")
	}
	if plan.Defaults.Input.Prefix == "" {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.input.prefix is required")
	}
	if len(plan.Windows) == 0 {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "at least one window is required")
	}

	// Validate analyze format is json in v1
	if plan.Defaults.Analyze.Format != "" && plan.Defaults.Analyze.Format != "json" {
		return clierr.Errorf(clierr.KindUnsupported, "defaults.analyze.format must be json in v1 (got %q)", plan.Defaults.Analyze.Format)
	}

	seen, err := validateWindows(plan)
	if err != nil {
		return err
	}
	if err := validateCompareJobs(plan.Compare, seen); err != nil {
		return err
	}
	if err := validateTrendJobs(plan.Trend, seen); err != nil {
		return err
	}

	if plan.Defaults.Analyze.SQLContext != "" {
		if _, err := report.ParseSQLContextMode(plan.Defaults.Analyze.SQLContext); err != nil {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.analyze.sql_context: %w", err)
		}
	}

	// Validate large_trx_duration if provided
	if plan.Defaults.Analyze.LargeTrxDuration != "" {
		if _, err := time.ParseDuration(plan.Defaults.Analyze.LargeTrxDuration); err != nil {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.analyze.large_trx_duration: %w", err)
		}
	}

	return nil
}

func validateStepName(kind, name string) error {
	if err := validateRelPath(name); err != nil || strings.Contains(name, "/") {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "%s name %q must be a single non-hidden filename component", kind, name)
	}
	return nil
}

func validateWindows(plan Plan) (map[string]bool, error) {
	seen := make(map[string]bool, len(plan.Windows))
	for i, w := range plan.Windows {
		if w.Name == "" {
			return nil, clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "window[%d]: name is required", i)
		}
		if err := validateStepName("window", w.Name); err != nil {
			return nil, err
		}
		if plan.Defaults.Snapshot.Save {
			if err := snapshot.ValidateName(w.Name); err != nil {
				return nil, clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "window %q: invalid snapshot name: %w", w.Name, err)
			}
		}
		if seen[w.Name] {
			return nil, clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "duplicate window name %q", w.Name)
		}
		seen[w.Name] = true
		if w.Start.IsZero() {
			return nil, clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "window %q: start is required", w.Name)
		}
		if w.End.IsZero() {
			return nil, clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "window %q: end is required", w.Name)
		}
		if !w.End.After(w.Start) {
			return nil, clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "window %q: end must be after start", w.Name)
		}
	}
	return seen, nil
}

func validateCompareJobs(jobs []CompareJob, seen map[string]bool) error {
	seenCompare := make(map[string]bool, len(jobs))
	for _, job := range jobs {
		if job.Name == "" {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "compare job: name is required")
		}
		if err := validateStepName("compare job", job.Name); err != nil {
			return err
		}
		if seenCompare[job.Name] {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "duplicate compare job name %q", job.Name)
		}
		seenCompare[job.Name] = true
		if !seen[job.Current] {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "compare %q references unknown current window %q", job.Name, job.Current)
		}
		if !seen[job.Baseline] {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "compare %q references unknown baseline window %q", job.Name, job.Baseline)
		}
		if err := validateFormats(job.Formats, "compare", job.Name); err != nil {
			return err
		}
	}
	return nil
}

func validateTrendJobs(jobs []TrendJob, seen map[string]bool) error {
	seenTrend := make(map[string]bool, len(jobs))
	for _, job := range jobs {
		if job.Name == "" {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "trend job: name is required")
		}
		if err := validateStepName("trend job", job.Name); err != nil {
			return err
		}
		if seenTrend[job.Name] {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "duplicate trend job name %q", job.Name)
		}
		seenTrend[job.Name] = true
		if len(job.Snapshots) < 2 {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "trend %q requires at least 2 snapshots", job.Name)
		}
		for _, snap := range job.Snapshots {
			if !seen[snap] {
				return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "trend %q references unknown snapshot window %q", job.Name, snap)
			}
		}
		if err := validateFormats(job.Formats, "trend", job.Name); err != nil {
			return err
		}
	}
	return nil
}

// PlanInputWarnings returns non-fatal operator warnings for defaults.input.from_dir.
// Validate still succeeds; these catch plans that are structurally valid but
// obviously not runnable (placeholders or a missing input directory).
func PlanInputWarnings(plan Plan) []string {
	fromDir := strings.TrimSpace(plan.Defaults.Input.FromDir)
	if fromDir == "" {
		return nil
	}

	var warnings []string
	if looksLikeInputPlaceholder(fromDir) {
		warnings = append(warnings, fmt.Sprintf("defaults.input.from_dir looks like a placeholder: %s", fromDir))
	}
	info, err := os.Stat(fromDir)
	if err != nil {
		if os.IsNotExist(err) {
			warnings = append(warnings, fmt.Sprintf("defaults.input.from_dir does not exist: %s", fromDir))
		} else {
			warnings = append(warnings, fmt.Sprintf("defaults.input.from_dir is not readable: %s (%v)", fromDir, err))
		}
		return warnings
	}
	if !info.IsDir() {
		warnings = append(warnings, fmt.Sprintf("defaults.input.from_dir is not a directory: %s", fromDir))
	}
	return warnings
}

func looksLikeInputPlaceholder(path string) bool {
	lower := strings.ToLower(path)
	for _, token := range []string{"placeholder", "changeme", "your-binlog", "path/to", "<", "fixme", "todo", "xxx"} {
		if strings.Contains(lower, token) {
			return true
		}
	}
	return false
}

func validateFormats(formats []string, kind, name string) error {
	if len(formats) == 0 {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "%s %q: at least one format is required", kind, name)
	}
	seen := make(map[string]bool, len(formats))
	for _, f := range formats {
		switch f {
		case "json", "html":
		default:
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "%s %q: unsupported format %q (allowed: json, html)", kind, name, f)
		}
		if seen[f] {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "%s %q: duplicate format %q", kind, name, f)
		}
		seen[f] = true
	}
	return nil
}
