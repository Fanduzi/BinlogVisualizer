// Package binlogviz builds workflow analyze inputs, options, and Map-Reduce execution.
package binlogviz

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/clierr"
	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
	"binlogviz/internal/report"
	"binlogviz/internal/schemacatalog"
	"binlogviz/internal/workflow"
)

func resolveWorkflowInputPaths(in workflow.InputDefaults) ([]string, error) {
	var (
		paths []string
		err   error
	)
	if in.IndexFile != "" {
		paths, err = readIndexFilePaths(in.FromDir, in.IndexFile)
	} else {
		paths, err = discoverBinlogPaths(in.FromDir, in.Prefix)
	}
	if err != nil {
		return nil, clierr.Errorf(clierr.KindInput, "discover binlog files: %w", err)
	}
	paths, err = resolveAbsolutePaths(paths)
	if err != nil {
		return nil, clierr.Errorf(clierr.KindInput, "resolve binlog files: %w", err)
	}
	return paths, nil
}

func loadWorkflowSchemaCatalog(schemaPath, schemaDB string) (*schemacatalog.Catalog, string, error) {
	if strings.TrimSpace(schemaPath) == "" {
		return nil, "", nil
	}
	absPath, err := filepath.Abs(schemaPath)
	if err != nil {
		return nil, "", clierr.Errorf(clierr.KindInput, "resolve schema file %s: %w", schemaPath, err)
	}
	body, err := os.ReadFile(absPath)
	if err != nil {
		return nil, "", clierr.Wrap(clierr.KindInput, clierr.Errorf(clierr.KindInput, "%s", i18n.Tf("error.flashbackSchemaFile", map[string]any{
			"Path":  schemaPath,
			"Error": err.Error(),
		})))
	}
	return analyzeSchemaCatalog(string(body), schemaDB), absPath, nil
}

func buildWorkflowAnalyzerOptions(plan workflow.Plan) (analyzer.Options, error) {
	opts := analyzer.DefaultOptions()

	da := plan.Defaults.Analyze
	opts.WorkloadID = strings.TrimSpace(da.WorkloadID)
	if da.TopTables != 0 {
		opts.TopTables = da.TopTables
	}
	if da.TopTransactions != 0 {
		opts.TopTransactions = da.TopTransactions
	}
	if da.TopMinutes != 0 {
		opts.TopMinutes = da.TopMinutes
	}
	opts.DetectSpikes = da.DetectSpikes
	if da.LargeTrxRows != 0 {
		opts.LargeTxnRows = da.LargeTrxRows
	}
	if da.LargeTrxDuration != "" {
		d, err := time.ParseDuration(da.LargeTrxDuration)
		if err != nil {
			return analyzer.Options{}, clierr.Errorf(clierr.KindCorrupt, "parse defaults.analyze.large_trx_duration: %w", err)
		}
		opts.LargeTxnDuration = d
	}
	if da.SpikeWindow != 0 {
		opts.SpikeWindow = da.SpikeWindow
	}
	if da.SpikeFactor != 0 {
		opts.SpikeFactor = da.SpikeFactor
	}
	if da.SpikeMinRows != 0 {
		opts.SpikeMinRows = da.SpikeMinRows
	}
	opts.IncludeSchemas = da.IncludeSchemas
	opts.ExcludeSchemas = da.ExcludeSchemas
	opts.IncludeTables = da.IncludeTables
	opts.ExcludeTables = da.ExcludeTables

	if len(da.DML) > 0 {
		kinds, err := analyzer.ParseDMLKinds(da.DML)
		if err != nil {
			return analyzer.Options{}, clierr.Errorf(clierr.KindCorrupt, "parse defaults.analyze.dml: %w", err)
		}
		opts.IncludeDML = kinds
	}
	if len(da.ThreadID) > 0 {
		ids, err := analyzer.ParseThreadIDs(da.ThreadID)
		if err != nil {
			return analyzer.Options{}, clierr.Errorf(clierr.KindCorrupt, "parse defaults.analyze.thread_id: %w", err)
		}
		opts.ThreadIDs = ids
	}
	if len(da.IncludeGTIDs) > 0 || len(da.ExcludeGTIDs) > 0 {
		selector, err := analyzer.ParseGTIDSelector(da.IncludeGTIDs, da.ExcludeGTIDs)
		if err != nil {
			return analyzer.Options{}, clierr.Errorf(clierr.KindCorrupt, "parse defaults.analyze.include_gtids/exclude_gtids: %w", err)
		}
		opts.GTIDSelector = selector
	}

	return opts, nil
}

func buildWorkflowReportOptions(plan workflow.Plan, loc *time.Location, catalog *schemacatalog.Catalog) (report.Options, error) {
	da := plan.Defaults.Analyze
	mode := report.SQLContextSummary
	if da.SQLContext != "" {
		var err error
		mode, err = report.ParseSQLContextMode(da.SQLContext)
		if err != nil {
			return report.Options{}, err
		}
	}
	opts := report.Options{
		SQLContextMode: mode,
		Display:        loc,
		DefinitionKeys: definitionKeys(catalog),
	}
	if da.TopTables > 0 {
		opts.TopTables = da.TopTables
		opts.TopTablesSet = true
	}
	if da.TopThreads > 0 {
		opts.TopThreads = da.TopThreads
		opts.TopThreadsSet = true
	}
	if da.TopRows > 0 {
		opts.TopRows = da.TopRows
		opts.TopRowsSet = true
	}
	if da.TopFingerprints > 0 {
		opts.TopFingerprints = da.TopFingerprints
		opts.TopFingerprintsSet = true
	}
	return opts, nil
}

// runWorkflowAnalyzePipeline executes one workflow analyze window through the
// shared analyzeFilesFast engine (parallel Map-Reduce for eligible local files,
// ordered streaming fallback for ineligible inputs).
func runWorkflowAnalyzePipeline(paths []string, opts analyzer.Options, catalog *schemacatalog.Catalog, stderr io.Writer) (*model.AnalysisResult, error) {
	progress, err := newAggregateProgress(paths, stderr)
	if err != nil {
		return nil, clierr.Errorf(clierr.KindError, "build parse progress: %w", err)
	}

	a := analyzer.New(opts)

	parser := binlog.NewParser()
	if catalog != nil {
		if setter, ok := parser.(binlog.FlashSchemaParser); ok {
			setter.SetFlashSchemaResolver(catalog)
		}
	}
	if opts.CaptureRowImages {
		configureRowFilter(parser, opts)
		if rows, ok := parser.(binlog.RowImageParser); ok {
			rows.SetCaptureRowImages(true)
		}
	}

	files, err := analyzeFilesFast(analysisInput{
		paths:    paths,
		opts:     opts,
		parser:   parser,
		progress: progress,
	}, a)
	if err != nil {
		return nil, err
	}
	applyFileCoverage(files.result, paths, model.FileCoverage{})
	if err := noteWorkflowInputFormat(files.result, files.observer, stderr); err != nil {
		return nil, err
	}
	return files.result, nil
}

func noteWorkflowInputFormat(result *model.AnalysisResult, observer binlog.FormatObserver, stderr io.Writer) error {
	if result == nil {
		return nil
	}
	result.Diagnostics.InputFormatGuess = observer.Guess()
	result.Diagnostics.IgnoredQueryDMLEvents = observer.QueryDMLEvents
	result.Diagnostics.IgnoredQueryEvents = observer.IgnoredQueryEvents
	result.Diagnostics.UnmappedEvents = observer.UnmappedEvents
	result.Diagnostics.ServerVersion = observer.ServerVersion
	if observer.QueryDMLEvents == 0 {
		return nil
	}
	if observer.RowImageEvents == 0 {
		return clierr.Errorf(clierr.KindUnsupported, "%s", binlog.StatementOrMixedWarning)
	}
	_, _ = fmt.Fprintln(stderr, binlog.StatementOrMixedWarning)
	result.Alerts = append(result.Alerts, model.Alert{
		Type:     "input_format",
		Severity: "warning",
		Message: fmt.Sprintf("%s: counted %d ROW images, ignored %d Query-DML events",
			observer.Guess(), observer.RowImageEvents, observer.QueryDMLEvents),
	})
	return nil
}

func appendUniquePaths(existing, extra []string) []string {
	seen := make(map[string]bool, len(existing))
	for _, p := range existing {
		seen[p] = true
	}
	out := existing
	for _, p := range extra {
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	return out
}
