package workflow

import (
	"binlogviz/internal/analyzer"
	"binlogviz/internal/clierr"
	"binlogviz/internal/report"
	"binlogviz/internal/snapshot"
	"fmt"
	"os"
	"path/filepath"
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
	if err := validateDefaultInput(plan); err != nil {
		return err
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
	return validateAnalyzeDefaults(plan.Defaults.Analyze)
}

func validateDefaultInput(plan Plan) error {
	in := plan.Defaults.Input
	if in.Prefix != "" && in.IndexFile != "" {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.input.prefix and defaults.input.index_file cannot be combined")
	}
	allOverrideDir := len(plan.Windows) > 0
	allOverrideSelector := len(plan.Windows) > 0
	for _, w := range plan.Windows {
		if w.Input == nil || w.Input.FromDir == "" {
			allOverrideDir = false
		}
		if w.Input == nil || (w.Input.Prefix == "" && w.Input.IndexFile == "") {
			allOverrideSelector = false
		}
	}
	if in.FromDir == "" && !allOverrideDir {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.input.from_dir is required")
	}
	if in.Prefix == "" && in.IndexFile == "" && !allOverrideSelector {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.input.prefix is required (or specify defaults.input.index_file)")
	}
	return nil
}

func validateAnalyzeDefaults(da AnalyzeDefaults) error {
	if da.SQLContext != "" {
		if _, err := report.ParseSQLContextMode(da.SQLContext); err != nil {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.analyze.sql_context: %w", err)
		}
	}
	if da.LargeTrxDuration != "" {
		d, err := time.ParseDuration(da.LargeTrxDuration)
		if err != nil {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.analyze.large_trx_duration: %w", err)
		}
		if d < 0 {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.analyze.large_trx_duration must be 0 or more")
		}
	}
	if err := validateAnalyzeCounts(da); err != nil {
		return err
	}
	if da.SchemaFileDB != "" && da.SchemaFile == "" {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.analyze.schema_file_db requires defaults.analyze.schema_file")
	}
	if len(da.DML) > 0 {
		if _, err := analyzer.ParseDMLKinds(da.DML); err != nil {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.analyze.dml: %w", err)
		}
	}
	if len(da.ThreadID) > 0 {
		if _, err := analyzer.ParseThreadIDs(da.ThreadID); err != nil {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.analyze.thread_id: %w", err)
		}
	}
	if len(da.IncludeGTIDs) > 0 || len(da.ExcludeGTIDs) > 0 {
		if _, err := analyzer.ParseGTIDSelector(da.IncludeGTIDs, da.ExcludeGTIDs); err != nil {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.analyze.include_gtids/exclude_gtids: %w", err)
		}
	}
	return nil
}

func validateAnalyzeCounts(da AnalyzeDefaults) error {
	counts := []struct {
		field string
		value int
	}{
		{"top_tables", da.TopTables},
		{"top_transactions", da.TopTransactions},
		{"top_minutes", da.TopMinutes},
		{"top_threads", da.TopThreads},
		{"top_rows", da.TopRows},
		{"top_fingerprints", da.TopFingerprints},
		{"large_trx_rows", da.LargeTrxRows},
		{"spike_window", da.SpikeWindow},
		{"spike_min_rows", da.SpikeMinRows},
	}
	for _, c := range counts {
		if c.value < 0 {
			return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.analyze.%s must be 0 or more", c.field)
		}
	}
	if da.SpikeFactor < 0 {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "defaults.analyze.spike_factor must be 0 or more")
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
		if err := validateWindowInput(plan.Defaults.Input, w); err != nil {
			return nil, err
		}
	}
	return seen, nil
}

func validateWindowInput(defaults InputDefaults, w Window) error {
	if w.Input == nil {
		return nil
	}
	if w.Input.Prefix != "" && w.Input.IndexFile != "" {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "window %q: input.prefix and input.index_file cannot be combined", w.Name)
	}
	eff := EffectiveWindowInput(defaults, w.Input)
	if eff.FromDir == "" {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "window %q: input.from_dir is required", w.Name)
	}
	if eff.Prefix == "" && eff.IndexFile == "" {
		return clierr.Reasonf(clierr.KindCorrupt, "invalid_plan", "window %q: input.prefix or input.index_file is required", w.Name)
	}
	return nil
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

// PlanInputWarnings returns non-fatal operator warnings for input paths and
// optional schema_file references. Validate still succeeds; these catch plans
// that are structurally valid but obviously not runnable (placeholders or a
// missing input directory/file).
func PlanInputWarnings(plan Plan) []string {
	var warnings []string
	fromDir := strings.TrimSpace(plan.Defaults.Input.FromDir)
	if fromDir != "" {
		warnings = append(warnings, dirWarnings("defaults.input.from_dir", fromDir)...)
		if indexFile := strings.TrimSpace(plan.Defaults.Input.IndexFile); indexFile != "" {
			indexPath := indexFile
			if !filepath.IsAbs(indexPath) {
				indexPath = filepath.Join(fromDir, indexPath)
			}
			warnings = append(warnings, fileWarnings("defaults.input.index_file", indexPath)...)
		}
	}
	if schemaFile := strings.TrimSpace(plan.Defaults.Analyze.SchemaFile); schemaFile != "" {
		warnings = append(warnings, fileWarnings("defaults.analyze.schema_file", schemaFile)...)
	}
	for _, w := range plan.Windows {
		if w.Input == nil {
			continue
		}
		eff := EffectiveWindowInput(plan.Defaults.Input, w.Input)
		if w.Input.FromDir != "" {
			warnings = append(warnings, dirWarnings(fmt.Sprintf("window %q input.from_dir", w.Name), strings.TrimSpace(w.Input.FromDir))...)
		}
		if indexFile := strings.TrimSpace(w.Input.IndexFile); indexFile != "" && strings.TrimSpace(eff.FromDir) != "" {
			indexPath := indexFile
			if !filepath.IsAbs(indexPath) {
				indexPath = filepath.Join(strings.TrimSpace(eff.FromDir), indexPath)
			}
			warnings = append(warnings, fileWarnings(fmt.Sprintf("window %q input.index_file", w.Name), indexPath)...)
		}
	}
	return warnings
}

func dirWarnings(label, path string) []string {
	var warnings []string
	if looksLikeInputPlaceholder(path) {
		warnings = append(warnings, fmt.Sprintf("%s looks like a placeholder: %s", label, path))
	}
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			warnings = append(warnings, fmt.Sprintf("%s does not exist: %s", label, path))
		} else {
			warnings = append(warnings, fmt.Sprintf("%s is not readable: %s (%v)", label, path, err))
		}
		return warnings
	}
	if !info.IsDir() {
		warnings = append(warnings, fmt.Sprintf("%s is not a directory: %s", label, path))
	}
	return warnings
}

func fileWarnings(label, path string) []string {
	var warnings []string
	if looksLikeInputPlaceholder(path) {
		warnings = append(warnings, fmt.Sprintf("%s looks like a placeholder: %s", label, path))
	}
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			warnings = append(warnings, fmt.Sprintf("%s does not exist: %s", label, path))
		} else {
			warnings = append(warnings, fmt.Sprintf("%s is not readable: %s (%v)", label, path, err))
		}
		return warnings
	}
	if info.IsDir() {
		warnings = append(warnings, fmt.Sprintf("%s is a directory: %s", label, path))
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
