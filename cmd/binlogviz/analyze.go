// Package binlogviz defines the analyze CLI command and manages command-scoped DuckDB temp-store lifecycle.
package binlogviz

import (
	"binlogviz/internal/clierr"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/schollz/progressbar/v3"
	"github.com/spf13/cobra"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/detailstore"
	"binlogviz/internal/displaytz"
	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
	"binlogviz/internal/mysqlexpr"
	"binlogviz/internal/report"
	"binlogviz/internal/snapshot"
	"binlogviz/internal/splitout"
)

type commandAnalyzer interface {
	Consume(model.NormalizedEvent) error
	Finalize() (*model.AnalysisResult, error)
}

type normalizeRawEventFunc func(binlog.RawEvent) (*model.NormalizedEvent, error)
type commandAnalyzerFactory func(opts analyzer.Options, store *detailstore.DuckDBStore) commandAnalyzer
type tempStoreFactory func(root string) (*detailstore.DuckDBStore, func() error, string, error)

type aggregateProgress struct {
	bar          *progressbar.ProgressBar
	fileSizes    []int64
	offsets      []int64
	statusWriter io.Writer
}

// analyzeOptions holds the parsed CLI flags for the analyze command.
type analyzeOptions struct {
	conflict               string
	plan                   bool
	conflictLimit          int
	startTime              string
	endTime                string
	startPosition          int64
	stopPosition           int64
	startPositionSet       bool
	stopPositionSet        bool
	includeGTIDs           []string
	excludeGTIDs           []string
	fromDir                string
	prefix                 string
	indexFile              string
	format                 string
	csvDataset             string
	csvDatasetChanged      bool
	output                 string
	snapshotName           string
	snapshotDir            string
	workloadID             string
	sqlContext             string
	diagnostics            string
	top                    int
	topTables              int
	topTransactions        int
	topThreads             int
	topThreadsChanged      bool
	topRows                int
	topRowsChanged         bool
	topFingerprints        int
	topFingerprintsChanged bool
	details                bool
	showMinutes            bool
	showPatterns           bool
	showFingerprints       bool
	detectSpikes           bool
	largeTrxRows           int
	largeTrxDuration       time.Duration
	topMinutes             int
	spikeWindow            int
	spikeFactor            float64
	spikeMinRows           int
	includeSchemas         []string
	excludeSchemas         []string
	includeTables          []string
	excludeTables          []string
	schemaFile             string
	schemaFileDB           string
	schemaSQL              string
	dml                    []string
	dmlKinds               []string
	threadIDs              []string
	threadIDList           []uint32
	where                  string
	whereExpr              *mysqlexpr.WhereExpr
	showRows               bool
	display                *time.Location
	topTablesChanged       bool
	topTransactionsChanged bool
	detailStore            string
	remote                 bool
	remoteHost             string
	remotePort             uint16
	remoteSocket           string
	remoteUser             string
	remotePassword         string
	remoteServerID         uint32
	remoteStartFile        string
	remoteStartPos         uint32
	remoteStartGTID        string
	remoteSSLMode          string
	remoteSSLCA            string
	remoteSSLCert          string
	remoteSSLKey           string
	splitDir               string
	filePerTable           bool
	maxStmtsPerFile        int64
	split                  *splitout.Spec

	remoteDefaultsFile        string
	remoteDefaultsGroupSuffix string
}

func newAnalyzeCommand() *cobra.Command {
	opts := &analyzeOptions{}

	cmd := &cobra.Command{
		Use:   i18n.T("cmd.analyze.use"),
		Short: i18n.T("cmd.analyze.short"),
		Long:  i18n.T("cmd.analyze.long"),
		Example: `  # Write spike in a UTC window, then the transaction, then a guarded flashback.
  # 14:05 at +08:00 is 06:05Z. Report times are UTC. Filters accept an offset.
  binlogviz analyze mysql-bin.000001 --start 2026-10-19T06:00:00Z --end 2026-10-19T06:10:00Z --detect-spikes
  binlogviz analyze mysql-bin.000001 --start 2026-10-19T06:05:00Z --end 2026-10-19T06:06:00Z --format json --diagnostics summary
  binlogviz flashback mysql-bin.000001 --plan
  binlogviz flashback mysql-bin.000001 --conflict guard`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args: func(cmd *cobra.Command, args []string) error {
			hasArgs, hasFromDir, hasPrefix, hasIndex := len(args) > 0, opts.fromDir != "", opts.prefix != "", opts.indexFile != ""
			if hasArgs && (hasFromDir || hasPrefix || hasIndex) {
				return clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.combineArgsWithDir"))
			}
			if (hasFromDir || hasPrefix || hasIndex) && (!hasFromDir || hasPrefix == hasIndex) {
				return clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.fromDirPrefixOrIndex"))
			}
			if err := validateRemoteArgs(cmd, args, opts); err != nil {
				return err
			}
			if hasArgs || hasFromDir || analyzeRemoteRequested(cmd) {
				return nil
			}
			return clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.requiresBinlogOrDir"))
		},
		RunE: func(cmd *cobra.Command, args []string) (err error) {
			// Each stage gives its untyped errors a kind (ADR 0008): flags and
			// options are usage, finding and opening inputs is input; the
			// pipeline types its own errors.
			stage := clierr.KindUsage
			defer func() { err = clierr.Wrap(stage, err) }()
			// #251: an unknown --format is a usage error, before any input is read.
			if _, ferr := report.ParseFormat(opts.format); ferr != nil {
				return ferr
			}
			// A zoneless --start/--end uses this zone when --tz is set, including UTC.
			opts.display = displaytz.From(cmd.Context())
			startTime, endTime, err := parseTimeRange(opts.startTime, opts.endTime, opts.display)
			if err != nil {
				return err
			}

			markAnalyzeFlagsChanged(cmd, opts)
			if err := validateAnalyzeSelectionInput(args, opts); err != nil {
				return err
			}

			// An explicit empty flag is a usage error. ParseDiagnosticsMode
			// still maps "" to full for the report.Options zero value (#308).
			if cmd.Flags().Changed("diagnostics") && opts.diagnostics == "" {
				return clierr.Errorf(clierr.KindUsage, "invalid --diagnostics %q (allowed: full, summary, off)", opts.diagnostics)
			}
			// Same contract for --csv-dataset: empty means unset, but an
			// explicitly-empty value is a usage error.
			if opts.csvDatasetChanged && opts.csvDataset == "" {
				return clierr.Errorf(clierr.KindUsage, "invalid --csv-dataset %q (allowed: tables, transactions, patterns, fingerprints)", opts.csvDataset)
			}
			reportOpts, err := buildReportOptions(opts)
			if err != nil {
				return err
			}
			if err := validateAnalyzeOptions(opts); err != nil {
				return err
			}
			reportOpts.ShowRows = opts.showRows
			reportOpts.Display = opts.display
			gtidSelector, err := buildGTIDSelector(opts)
			if err != nil {
				return err
			}

			opts.remote = analyzeRemoteRequested(cmd)
			parser := binlog.NewParser()
			var paths []string
			var pathAliases map[string]string
			var fileCoverage model.FileCoverage
			discovered := false
			if opts.remote {
				runCfg, err := buildRemoteRunConfig(cmd, opts)
				if err != nil {
					return err
				}
				stage = clierr.KindInput
				src, boundary, err := openRemoteInput(cmd.Context(), runCfg)
				if err != nil {
					return err
				}
				defer src.Close()
				parser = binlog.NewRemoteParser(cmd.Context(), src, boundary)
				paths = []string{runCfg.origin}
				discovered = true
				fileCoverage = remoteFileCoverage(runCfg.origin, src.Manifest(), runCfg.cfg.Start.File, runCfg.cfg.GTIDSet != nil)
				printResolvedPaths(infoWriter(os.Stderr), paths)
			} else {
				stage = clierr.KindInput
				var err error
				paths, discovered, fileCoverage, err = resolveAnalyzePaths(args, opts)
				if err != nil {
					return err
				}
				var cleanupInputs func()
				paths, pathAliases, cleanupInputs, err = materializeAnalyzePaths(paths)
				if cleanupInputs != nil {
					defer cleanupInputs()
				}
				if err != nil {
					return err
				}
				if !discovered {
					fileCoverage = fileCoverageForPaths(paths)
				}
				if discovered {
					printResolvedPaths(infoWriter(os.Stderr), paths)
				}
				if len(paths) == 0 {
					return clierr.Errorf(clierr.KindInput, "%s", i18n.T("error.noResolvedFiles"))
				}

				// Validate input files exist
				if err := validateFiles(paths); err != nil {
					return err
				}
			}

			// Resolve output destination
			stage = clierr.KindUsage
			dest, err := resolveOutputDestination(paths, discovered, opts.output, opts.format)
			if err != nil {
				return err
			}

			if err := prepareAnalyzeRun(opts); err != nil {
				return err
			}

			applySchemaCatalog(parser, &reportOpts, opts)
			// Build analyzer options
			analyzerOpts := buildAnalyzerOptions(opts, startTime, endTime)
			analyzerOpts.GTIDSelector = gtidSelector
			enableRowImageCapture(&analyzerOpts, opts, reportOpts)
			snapshotMeta := buildSnapshotMetadata(displayPaths(paths, pathAliases), opts, startTime, endTime, discovered)

			// Execute the analysis pipeline
			stage = clierr.KindError
			return runAnalysisStreamingFastWithOutput(paths, analyzerOpts, reportOpts, opts.format, parser, func(opts analyzer.Options, store *detailstore.DuckDBStore) commandAnalyzer {
				if opts.DetailStoreMode == analyzer.DetailStoreDuckDB {
					return analyzer.NewWithStore(opts, store)
				}
				return analyzer.New(opts)
			}, func(root string) (*detailstore.DuckDBStore, func() error, string, error) {
				return createDuckDBTempStore(root)
			}, "", snapshotMeta, fileCoverage, opts.snapshotName, opts.snapshotDir, dest, pathAliases, sqlOutput{})
		},
	}

	registerAnalyzeFlags(cmd, opts)
	return cmd
}

func configureRowFilter(parser binlog.Parser, opts analyzer.Options) {
	if rfp, ok := parser.(binlog.RowFilterParser); ok && opts.HasObjectFilters() {
		rfp.SetRowFilter(binlog.RowFilter{
			IncludeSchemas: opts.IncludeSchemas, ExcludeSchemas: opts.ExcludeSchemas,
			IncludeTables: opts.IncludeTables, ExcludeTables: opts.ExcludeTables,
		})
	}
}

func buildGTIDSelector(opts *analyzeOptions) (*analyzer.GTIDSelector, error) {
	if opts == nil || len(opts.includeGTIDs) == 0 && len(opts.excludeGTIDs) == 0 {
		return nil, nil
	}
	return analyzer.ParseGTIDSelector(opts.includeGTIDs, opts.excludeGTIDs)
}

func totalInputBytes(paths []string) (int64, []int64) {
	fileSizes := make([]int64, len(paths))
	total := int64(0)
	for index, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			return 0, nil
		}
		size := info.Size()
		fileSizes[index] = size
		total += size
	}
	return total, fileSizes
}

func newAggregateProgress(paths []string, out io.Writer) (*aggregateProgress, error) {
	totalBytes, fileSizes := totalInputBytes(paths)
	out = infoWriter(out)
	// The bar is for people at a terminal; a pipe or file gets only the
	// plain "Finalizing analysis..." line, and --quiet gets nothing (#253).
	if totalBytes <= 0 || len(fileSizes) == 0 || !interactiveStderr() {
		return &aggregateProgress{fileSizes: fileSizes, offsets: make([]int64, len(paths)), statusWriter: out}, nil
	}
	bar := progressbar.NewOptions64(
		totalBytes,
		progressbar.OptionSetWriter(out),
		progressbar.OptionSetDescription(i18n.T("progress.parsingBinlogs")),
		progressbar.OptionSetWidth(20),
		progressbar.OptionShowBytes(true),
		progressbar.OptionSetRenderBlankState(true),
		progressbar.OptionThrottle(65*time.Millisecond),
	)
	return &aggregateProgress{bar: bar, fileSizes: fileSizes, offsets: make([]int64, len(paths)), statusWriter: out}, nil
}

func (p *aggregateProgress) Advance(progress binlog.ParseProgress) {
	if p == nil {
		return
	}
	if progress.Index < 0 || progress.Index >= len(p.fileSizes) {
		return
	}
	fileSize := p.fileSizes[progress.Index]
	offset := progress.Offset
	if offset < 0 {
		offset = 0
	}
	if fileSize > 0 && offset > fileSize {
		offset = fileSize
	}
	if offset < p.offsets[progress.Index] {
		offset = p.offsets[progress.Index]
	}
	p.offsets[progress.Index] = offset
	if p.bar != nil {
		_ = p.bar.Set64(p.currentTotal())
	}
}

func (p *aggregateProgress) currentTotal() int64 {
	total := int64(0)
	for _, offset := range p.offsets {
		total += offset
	}
	return total
}

func (p *aggregateProgress) FinishFile(index int) {
	if p == nil || index < 0 || index >= len(p.fileSizes) {
		return
	}
	p.Advance(binlog.ParseProgress{Index: index, Offset: p.fileSizes[index]})
}

func (p *aggregateProgress) FinishParse() {
	if p == nil || p.bar == nil {
		return
	}
	_ = p.bar.Finish()
}

func (p *aggregateProgress) Finalizing() {
	if p == nil || p.statusWriter == nil {
		return
	}
	_, _ = fmt.Fprintln(p.statusWriter, i18n.T("progress.finalizingAnalysis"))
}

func runAnalysisStreamingWithSnapshotDeps(
	paths []string,
	opts analyzer.Options,
	reportOpts report.Options,
	format string,
	parser binlog.Parser,
	normalize normalizeRawEventFunc,
	newAnalyzer commandAnalyzerFactory,
	newTempStore tempStoreFactory,
	tempRoot string,
	snapshotMeta *model.Snapshot,
	fileCoverage model.FileCoverage,
	snapshotName string,
	snapshotDir string,
	dest outputDestination,
	pathAliases map[string]string,
	sql sqlOutput,
) (retErr error) {
	if err := snapshotNameFormatError(format, snapshotName); err != nil {
		return err
	}
	positionValidator, err := newPositionBoundaryValidator(paths, opts)
	if err != nil {
		return err
	}
	progress, err := newAggregateProgress(paths, os.Stderr)
	if err != nil {
		return clierr.Errorf(clierr.KindError, "%s", i18n.Tf("error.buildParseProgress", map[string]any{"Error": err.Error()}))
	}
	if opts.CaptureRowImages {
		configureRowFilter(parser, opts)
		if rows, ok := parser.(binlog.RowImageParser); ok {
			rows.SetCaptureRowImages(true)
		}
	}
	if sql.flashback != nil {
		if rows, ok := parser.(binlog.FlashbackParser); ok {
			rows.SetCaptureFlashback(true)
		}
	}
	if sql.redo != nil {
		if rows, ok := parser.(binlog.RedoParser); ok {
			rows.SetCaptureRedo(true)
		}
	}

	var store *detailstore.DuckDBStore
	if opts.DetailStoreMode == analyzer.DetailStoreDuckDB {
		var cleanup func() error
		store, cleanup, _, err = newTempStore(tempRoot)
		if err != nil {
			return clierr.Errorf(clierr.KindOutput, "%s", i18n.Tf("error.createTempStore", map[string]any{"Error": err.Error()}))
		}
		defer func() {
			if err := cleanup(); err != nil && retErr == nil {
				retErr = clierr.Errorf(clierr.KindOutput, "cleanup temporary store: %w", err)
			}
		}()
	}

	files, err := analyzeFilesFast(analysisInput{
		paths: paths, opts: opts, parser: parser, normalize: normalize,
		progress: progress, positions: positionValidator,
		serial: sql.flashback != nil || sql.redo != nil || len(pathAliases) != 0,
	}, newAnalyzer(opts, store))
	if err != nil {
		return err
	}
	return finishStreamingRun(streamingRun{
		paths:          paths,
		opts:           opts,
		reportOpts:     reportOpts,
		format:         format,
		rawEvents:      files.rawEvents,
		formatObserver: files.observer,
		result:         files.result,
		snapshotMeta:   snapshotMeta,
		fileCoverage:   fileCoverage,
		snapshotName:   snapshotName,
		snapshotDir:    snapshotDir,
		dest:           dest,
		pathAliases:    pathAliases,
		sql:            sql,
	})
}

// streamFeed is the per-parse handler: it observes progress metadata,
// normalizes each raw event, and feeds one analyzer.
type streamFeed struct {
	positions *positionBoundaryValidator
	observer  binlog.FormatObserver
	rawEvents int
	normalize normalizeRawEventFunc
	analyzer  commandAnalyzer
}

func (f *streamFeed) handle(raw binlog.RawEvent) error {
	return f.consume(&raw, nil)
}

// handleMapped is handle for a parser that reuses its event and for a worker
// that reuses one normalized event across calls.
func (f *streamFeed) handleMapped(raw *binlog.RawEvent, dst *model.NormalizedEvent) error {
	return f.consume(raw, dst)
}

func (f *streamFeed) consume(raw *binlog.RawEvent, dst *model.NormalizedEvent) error {
	f.positions.Observe(raw)
	f.observer.Observe(*raw)
	f.rawEvents++
	if f.normalize != nil {
		normalized, err := f.normalize(*raw)
		if err != nil {
			return normalizeEventError(raw, err)
		}
		if normalized == nil {
			noteSkippedIgnoredQuery(f.analyzer, *raw)
			return nil
		}
		dst = normalized
	} else {
		if dst == nil {
			dst = &model.NormalizedEvent{}
		}
		ok, err := binlog.NormalizeRawEventPtrInto(raw, dst)
		if err != nil {
			return normalizeEventError(raw, err)
		}
		if !ok {
			noteSkippedIgnoredQuery(f.analyzer, *raw)
			return nil
		}
	}
	return f.consumeNormalized(dst)
}

func (f *streamFeed) consumeNormalized(ev *model.NormalizedEvent) error {
	var err error
	if fast, ok := f.analyzer.(*analyzer.Analyzer); ok {
		err = fast.ConsumePtr(ev)
	} else {
		err = f.analyzer.Consume(*ev)
	}
	if err == nil {
		return nil
	}
	if operatorGroupError(err) {
		return err
	}
	if resource := analyzerResourceError(err); resource != nil {
		return resource
	}
	return clierr.Errorf(clierr.KindError, "%s", i18n.Tf("error.analysisConsumeError", map[string]any{"Error": err.Error()}))
}

func normalizeEventError(raw *binlog.RawEvent, err error) error {
	return clierr.Errorf(clierr.KindError, "%s", i18n.Tf("error.normalizeError", map[string]any{"Position": raw.Position, "Error": err.Error()}))
}

// finalizeAnalysisError maps an analyzer finalize error to its kind.
func finalizeAnalysisError(err error) error {
	if localized := localizedOperatorGroupError(err); localized != nil {
		return localized
	}
	if resource := analyzerResourceError(err); resource != nil {
		return resource
	}
	if spill := asSpill(err); spill != nil {
		return spill
	}
	return clierr.Errorf(clierr.KindError, "%s", i18n.Tf("error.analysisFinalizeError", map[string]any{"Error": err.Error()}))
}

// asSpill maps a failed activity-spill read to kind spill. Analysis finalize
// and report rendering both use it. A spill write that falls back to memory
// is not this error.
func asSpill(err error) error {
	var spill *analyzer.SpillReadError
	if errors.As(err, &spill) {
		return clierr.Wrap(clierr.KindSpill, err)
	}
	return nil
}

// classifyReportWriteErr maps a spill read to kind spill. HTML keeps any
// other error untyped. Every other format's write failure is kind output.
func classifyReportWriteErr(format string, err error) error {
	if err == nil {
		return nil
	}
	if spill := asSpill(err); spill != nil {
		return spill
	}
	if format == "html" {
		return err
	}
	return clierr.Wrap(clierr.KindOutput, err)
}

func hasFileCoverage(fileCoverage model.FileCoverage) bool {
	return len(fileCoverage.Selected) > 0 || len(fileCoverage.Skipped) > 0
}

func applyFileCoverage(result *model.AnalysisResult, paths []string, fileCoverage model.FileCoverage) {
	if result == nil {
		return
	}
	if !hasFileCoverage(fileCoverage) {
		fileCoverage = fileCoverageForPaths(paths)
	}
	if hasFileCoverage(fileCoverage) {
		result.Diagnostics.FileCoverage = fileCoverage
	}
}

func noteInputFormat(result *model.AnalysisResult, observer binlog.FormatObserver) error {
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
	_, _ = fmt.Fprintln(os.Stderr, binlog.StatementOrMixedWarning)
	result.Alerts = append(result.Alerts, model.Alert{
		Type:     "input_format",
		Severity: "warning",
		Message: fmt.Sprintf("%s: counted %d ROW images, ignored %d Query-DML events",
			observer.Guess(), observer.RowImageEvents, observer.QueryDMLEvents),
	})
	return nil
}

func runAnalysisStreamingFastWithOutput(
	paths []string,
	opts analyzer.Options,
	reportOpts report.Options,
	format string,
	parser binlog.Parser,
	newAnalyzer commandAnalyzerFactory,
	newTempStore tempStoreFactory,
	tempRoot string,
	snapshotMeta *model.Snapshot,
	fileCoverage model.FileCoverage,
	snapshotName string,
	snapshotDir string,
	dest outputDestination,
	pathAliases map[string]string,
	sql sqlOutput,
) error {
	return runAnalysisStreamingWithSnapshotDeps(paths, opts, reportOpts, format, parser, nil, newAnalyzer, newTempStore, tempRoot, snapshotMeta, fileCoverage, snapshotName, snapshotDir, dest, pathAliases, sql)
}

func saveAndWriteJSONReport(result model.AnalysisResult, reportOpts report.Options, snapshotName, snapshotDir string, warnNoWorkloadID bool) error {
	result.Snapshot = resolveAnalyzeSnapshotMetadata(result.Snapshot, result.Summary)

	// The snapshot is an archive and always keeps full diagnostics; only the
	// stdout document takes the --diagnostics budget (ADR 0011 §3).
	// The file is an archive other commands read later. It stays UTC.
	// --tz changes only the stdout copy (ADR 0017). time.UTC (--tz UTC)
	// keeps the historical spelling, so it uses this same render.
	archiveOpts := report.ArchiveOptions(reportOpts)
	archiveOpts.Display = nil
	archive, err := report.RenderJSONWithOptions(result, archiveOpts)
	if err != nil {
		return err
	}
	payload := archive
	if (reportOpts.Display != nil && reportOpts.Display != time.UTC) || (reportOpts.DiagnosticsMode != report.DiagnosticsFull && reportOpts.DiagnosticsMode != "") {
		payload, err = report.RenderJSONWithOptions(result, reportOpts)
		if err != nil {
			return err
		}
	}

	savedPath, err := snapshot.SaveJSON(snapshotDir, snapshotName, []byte(archive))
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(infoWriter(os.Stderr), "Saved snapshot %q to %s\n", snapshotName, savedPath); err != nil {
		return err
	}
	if warnNoWorkloadID {
		// Now that the file exists, the consequence is a fact.
		fmt.Fprintf(os.Stderr, "warning: %s\n", i18n.T("warning.snapshotWorkloadID"))
	}
	_, err = fmt.Fprint(os.Stdout, payload)
	return err
}

func resolveAnalyzeSnapshotMetadata(snapshotMeta *model.Snapshot, summary model.WorkloadSummary) *model.Snapshot {
	if snapshotMeta == nil {
		return nil
	}

	resolved := *snapshotMeta
	if resolved.Window.StartTime.IsZero() {
		resolved.Window.StartTime = summary.StartTime
	}
	if resolved.Window.EndTime.IsZero() {
		resolved.Window.EndTime = summary.EndTime
	}
	return &resolved
}

func createDuckDBTempStore(root string) (*detailstore.DuckDBStore, func() error, string, error) {
	tempDir, err := os.MkdirTemp(root, "binlogviz-duckdb-*")
	if err != nil {
		return nil, nil, "", err
	}
	path := filepath.Join(tempDir, "analysis.duckdb")
	store, err := detailstore.NewDuckDBStore(path, detailstore.DefaultBatchFlushRows)
	if err != nil {
		_ = os.RemoveAll(tempDir)
		return nil, nil, "", err
	}
	cleanup := func() error {
		closeErr := store.Close()
		removeErr := os.RemoveAll(tempDir)
		if closeErr != nil {
			return closeErr
		}
		return removeErr
	}
	return store, cleanup, path, nil
}

// readAnalyzeSchemaFile reads --schema-file into the SQL text the analyzer and
// the row-image capture use (ADR 0030), the way flashback reads its own flag.
func readAnalyzeSchemaFile(opts *analyzeOptions) error {
	if opts.schemaFile == "" {
		return nil
	}
	body, err := os.ReadFile(opts.schemaFile)
	if err != nil {
		return clierr.Wrap(clierr.KindInput, clierr.Errorf(clierr.KindInput, "%s", i18n.Tf("error.flashbackSchemaFile", map[string]any{
			"Path":  opts.schemaFile,
			"Error": err.Error(),
		})))
	}
	opts.schemaSQL = string(body)
	return nil
}
