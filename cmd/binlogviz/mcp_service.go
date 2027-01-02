package binlogviz

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/clierr"
	"binlogviz/internal/displaytz"
	"binlogviz/internal/flashback"
	"binlogviz/internal/i18n"
	"binlogviz/internal/mcpserver"
	"binlogviz/internal/model"
	"binlogviz/internal/redo"
	"binlogviz/internal/remote"
	"binlogviz/internal/report"
)

type mcpBackend struct{}

func newMCPBackend() mcpserver.Backend {
	return mcpBackend{}
}

func (mcpBackend) AnalyzeBinlog(ctx context.Context, in mcpserver.AnalyzeBinlogInput, checkFile func(string) (string, error)) (mcpserver.ToolOutput, error) {
	loc, err := displaytz.Parse(strings.TrimSpace(in.TZ) != "", in.TZ)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	opts, err := buildMCPAnalyzeOptions(in, loc)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	startTime, endTime, err := parseTimeRange(opts.startTime, opts.endTime, loc)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	if err := validateAnalyzeSelectionInput(in.Paths, opts); err != nil {
		return mcpserver.ToolOutput{}, err
	}
	reportOpts, err := buildReportOptions(opts)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	if err := validateAnalyzeOptions(opts); err != nil {
		return mcpserver.ToolOutput{}, err
	}
	reportOpts.ShowRows = opts.showRows
	reportOpts.Display = loc
	gtidSelector, err := buildGTIDSelector(opts)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	if err := readAnalyzeSchemaFile(opts); err != nil {
		return mcpserver.ToolOutput{}, err
	}

	opened, err := openMCPBinlogInput(ctx, in.Paths, opts, in.Remote, checkFile)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	defer opened.cleanup()

	applySchemaCatalog(opened.parser, &reportOpts, opts)
	analyzerOpts := buildAnalyzerOptions(opts, startTime, endTime)
	analyzerOpts.GTIDSelector = gtidSelector
	enableRowImageCapture(&analyzerOpts, opts, reportOpts)
	if analyzerOpts.CaptureRowImages {
		configureRowFilter(opened.parser, analyzerOpts)
		if rows, ok := opened.parser.(binlog.RowImageParser); ok {
			rows.SetCaptureRowImages(true)
		}
	}
	posValidator, err := newPositionBoundaryValidator(opened.paths, analyzerOpts)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}

	files, err := analyzeFilesFast(analysisInput{
		paths:     opened.paths,
		opts:      analyzerOpts,
		parser:    opened.parser,
		positions: posValidator,
	}, analyzer.New(analyzerOpts))
	if err != nil {
		return mcpserver.ToolOutput{}, normalizeMCPError(err)
	}
	if err := normalizeMCPError(applyAnalyzeOutcomeGuards(opened.paths, analyzerOpts, files.result, files.rawEvents, files.observer)); err != nil {
		return mcpserver.ToolOutput{}, err
	}
	applyFileCoverage(files.result, opened.paths, opened.fileCoverage)
	if err := applyMCPInputFormat(files.result, files.observer); err != nil {
		return mcpserver.ToolOutput{}, err
	}

	payload, err := report.RenderJSONWithOptions(*files.result, reportOpts)
	if err != nil {
		return mcpserver.ToolOutput{}, classifyReportWriteErr("json", err)
	}
	return mcpserver.ToolOutput{JSON: []byte(payload)}, nil
}

func (mcpBackend) PlanFlashback(ctx context.Context, in mcpserver.PlanFlashbackInput, checkFile func(string) (string, error)) (mcpserver.ToolOutput, error) {
	if err := flashback.ValidateResourceEnv(); err != nil {
		return mcpserver.ToolOutput{}, err
	}
	loc, err := displaytz.Parse(strings.TrimSpace(in.TZ) != "", in.TZ)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	opts := buildMCPFlashbackOptions(in, loc)
	startTime, endTime, err := parseTimeRange(opts.startTime, opts.endTime, loc)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	if err := validateAnalyzeSelectionInput(in.Paths, opts); err != nil {
		return mcpserver.ToolOutput{}, err
	}
	mode, err := report.ParseSQLContextMode(opts.sqlContext)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	if mode == report.SQLContextOff {
		body, jerr := json.MarshalIndent(flashback.SQLContextOffPlan(opts.conflict, i18n.T("error.flashbackSQLContext")), "", "  ")
		if jerr != nil {
			return mcpserver.ToolOutput{}, jerr
		}
		return mcpserver.ToolOutput{JSON: body, SuggestedCommand: mcpserver.BuildFlashbackCLICommand(in)}, nil
	}
	if !flashback.ValidFlashbackConflict(opts.conflict) {
		return mcpserver.ToolOutput{}, clierr.Errorf(clierr.KindUsage, "%s", i18n.Tf("error.flashbackConflictFlag", map[string]any{"Value": opts.conflict}))
	}
	if err := prepareMCPPlanFilters(opts); err != nil {
		return mcpserver.ToolOutput{}, err
	}
	gtidSelector, err := buildGTIDSelector(opts)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}

	opened, err := openMCPBinlogInput(ctx, in.Paths, opts, in.Remote, checkFile)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	defer opened.cleanup()

	analyzerOpts := buildAnalyzerOptions(opts, startTime, endTime)
	analyzerOpts.GTIDSelector = gtidSelector
	planner := flashback.New(flashbackPlannerOptions(analyzerOpts, opts))
	defer planner.Close()
	analyzerOpts.EventSink = planner
	applySchemaCatalog(opened.parser, nil, opts)
	configureRowFilter(opened.parser, analyzerOpts)
	if rows, ok := opened.parser.(binlog.FlashbackParser); ok {
		rows.SetCaptureFlashback(true)
	}
	posValidator, err := newPositionBoundaryValidator(opened.paths, analyzerOpts)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}

	files, err := analyzeFilesFast(analysisInput{
		paths:     opened.paths,
		opts:      analyzerOpts,
		parser:    opened.parser,
		positions: posValidator,
		serial:    true,
	}, analyzer.New(analyzerOpts))
	if err != nil {
		return mcpserver.ToolOutput{}, normalizeMCPError(err)
	}
	if err := normalizeMCPError(applyAnalyzeOutcomeGuards(opened.paths, analyzerOpts, files.result, files.rawEvents, files.observer)); err != nil {
		return mcpserver.ToolOutput{}, err
	}
	if err := applyMCPInputFormat(files.result, files.observer); err != nil {
		return mcpserver.ToolOutput{}, err
	}

	var buf bytes.Buffer
	planErr := planner.WritePlan(&buf)
	if buf.Len() > 0 {
		return mcpserver.ToolOutput{
			JSON:             buf.Bytes(),
			SuggestedCommand: mcpserver.BuildFlashbackCLICommand(in),
		}, nil
	}
	return mcpserver.ToolOutput{}, flashbackExit(planErr)
}

func (mcpBackend) PlanRedo(ctx context.Context, in mcpserver.PlanRedoInput, checkFile func(string) (string, error)) (mcpserver.ToolOutput, error) {
	if err := redo.ValidateResourceEnv(); err != nil {
		return mcpserver.ToolOutput{}, err
	}
	loc, err := displaytz.Parse(strings.TrimSpace(in.TZ) != "", in.TZ)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	opts := buildMCPRedoOptions(in, loc)
	startTime, endTime, err := parseTimeRange(opts.startTime, opts.endTime, loc)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	if err := validateAnalyzeSelectionInput(in.Paths, opts); err != nil {
		return mcpserver.ToolOutput{}, err
	}
	if err := prepareMCPPlanFilters(opts); err != nil {
		return mcpserver.ToolOutput{}, err
	}
	gtidSelector, err := buildGTIDSelector(opts)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}

	opened, err := openMCPBinlogInput(ctx, in.Paths, opts, in.Remote, checkFile)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	defer opened.cleanup()

	analyzerOpts := buildAnalyzerOptions(opts, startTime, endTime)
	analyzerOpts.GTIDSelector = gtidSelector
	planner := redo.New(redo.Options{
		SchemaSQL:    opts.schemaSQL,
		SchemaFileDB: opts.schemaFileDB,
		Plan:         true,
		Where:        opts.whereExpr,
	})
	defer planner.Close()
	analyzerOpts.EventSink = planner
	applySchemaCatalog(opened.parser, nil, opts)
	configureRowFilter(opened.parser, analyzerOpts)
	if rows, ok := opened.parser.(binlog.RedoParser); ok {
		rows.SetCaptureRedo(true)
	}
	posValidator, err := newPositionBoundaryValidator(opened.paths, analyzerOpts)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}

	files, err := analyzeFilesFast(analysisInput{
		paths:     opened.paths,
		opts:      analyzerOpts,
		parser:    opened.parser,
		positions: posValidator,
		serial:    true,
	}, analyzer.New(analyzerOpts))
	if err != nil {
		return mcpserver.ToolOutput{}, normalizeMCPError(err)
	}
	if err := rejectEmptyOrIncompleteBinlog(opened.paths, files.rawEvents); err != nil {
		return mcpserver.ToolOutput{}, err
	}
	if files.observer.QueryDMLEvents > 0 {
		body, jerr := json.MarshalIndent(redo.StatementFormatPlan(i18n.T("error.redoStatementFormat")), "", "  ")
		if jerr != nil {
			return mcpserver.ToolOutput{}, jerr
		}
		return mcpserver.ToolOutput{JSON: body, SuggestedCommand: mcpserver.BuildRedoCLICommand(in)}, nil
	}
	if _, err := planner.Prepare(); err == nil && planner.Statements() == 0 {
		return mcpserver.ToolOutput{}, clierr.New(clierr.KindNoData, i18n.T("error.noAnalyzableEvents"))
	}

	var buf bytes.Buffer
	planErr := planner.WritePlan(&buf)
	if buf.Len() > 0 {
		return mcpserver.ToolOutput{
			JSON:             buf.Bytes(),
			SuggestedCommand: mcpserver.BuildRedoCLICommand(in),
		}, nil
	}
	return mcpserver.ToolOutput{}, redoExit(planErr)
}

func buildMCPAnalyzeOptions(in mcpserver.AnalyzeBinlogInput, loc *time.Location) (*analyzeOptions, error) {
	opts := &analyzeOptions{
		startTime:      in.Start,
		endTime:        in.End,
		includeGTIDs:   in.IncludeGTIDs,
		excludeGTIDs:   in.ExcludeGTIDs,
		fromDir:        in.FromDir,
		prefix:         in.Prefix,
		indexFile:      in.IndexFile,
		format:         "json",
		workloadID:     in.WorkloadID,
		sqlContext:     in.SQLContext,
		diagnostics:    in.Diagnostics,
		top:            in.Top,
		detectSpikes:   in.DetectSpikes,
		largeTrxRows:   in.LargeTrxRows,
		spikeWindow:    in.SpikeWindow,
		spikeFactor:    in.SpikeFactor,
		spikeMinRows:   in.SpikeMinRows,
		includeSchemas: in.IncludeSchemas,
		excludeSchemas: in.ExcludeSchemas,
		includeTables:  in.IncludeTables,
		excludeTables:  in.ExcludeTables,
		schemaFile:     in.SchemaFile,
		schemaFileDB:   in.SchemaFileDB,
		dml:            in.DML,
		threadIDs:      in.ThreadIDs,
		showRows:       in.ShowRows,
		display:        loc,
		detailStore:    "none",
		remote:         in.Remote != nil,
	}
	if strings.TrimSpace(in.LargeTrxDuration) != "" {
		dur, err := time.ParseDuration(strings.TrimSpace(in.LargeTrxDuration))
		if err != nil {
			return nil, clierr.Errorf(clierr.KindUsage, "invalid large_trx_duration %q: %w", in.LargeTrxDuration, err)
		}
		opts.largeTrxDuration = dur
	}
	applyMCPPositionPointers(opts, in.StartPosition, in.StopPosition)
	if in.TopTables != nil {
		opts.topTables = *in.TopTables
		opts.topTablesChanged = true
	}
	if in.TopTransactions != nil {
		opts.topTransactions = *in.TopTransactions
		opts.topTransactionsChanged = true
	}
	if in.TopThreads != nil {
		opts.topThreads = *in.TopThreads
		opts.topThreadsChanged = true
	}
	if in.TopRows != nil {
		opts.topRows = *in.TopRows
		opts.topRowsChanged = true
	}
	if in.TopFingerprints != nil {
		opts.topFingerprints = *in.TopFingerprints
		opts.topFingerprintsChanged = true
	}
	return opts, nil
}

func buildMCPFlashbackOptions(in mcpserver.PlanFlashbackInput, loc *time.Location) *analyzeOptions {
	opts := &analyzeOptions{
		startTime:      in.Start,
		endTime:        in.End,
		includeGTIDs:   in.IncludeGTIDs,
		excludeGTIDs:   in.ExcludeGTIDs,
		fromDir:        in.FromDir,
		prefix:         in.Prefix,
		indexFile:      in.IndexFile,
		includeSchemas: in.IncludeSchemas,
		excludeSchemas: in.ExcludeSchemas,
		includeTables:  in.IncludeTables,
		excludeTables:  in.ExcludeTables,
		schemaFile:     in.SchemaFile,
		schemaFileDB:   in.SchemaFileDB,
		dml:            in.DML,
		threadIDs:      in.ThreadIDs,
		where:          in.Where,
		sqlContext:     in.SQLContext,
		conflict:       in.Conflict,
		plan:           true,
		display:        loc,
		detailStore:    "none",
		remote:         in.Remote != nil,
	}
	if in.ConflictLimit != nil {
		opts.conflictLimit = *in.ConflictLimit
	}
	applyMCPPositionPointers(opts, in.StartPosition, in.StopPosition)
	return opts
}

func buildMCPRedoOptions(in mcpserver.PlanRedoInput, loc *time.Location) *analyzeOptions {
	opts := &analyzeOptions{
		startTime:      in.Start,
		endTime:        in.End,
		includeGTIDs:   in.IncludeGTIDs,
		excludeGTIDs:   in.ExcludeGTIDs,
		fromDir:        in.FromDir,
		prefix:         in.Prefix,
		indexFile:      in.IndexFile,
		includeSchemas: in.IncludeSchemas,
		excludeSchemas: in.ExcludeSchemas,
		includeTables:  in.IncludeTables,
		excludeTables:  in.ExcludeTables,
		schemaFile:     in.SchemaFile,
		schemaFileDB:   in.SchemaFileDB,
		dml:            in.DML,
		threadIDs:      in.ThreadIDs,
		where:          in.Where,
		plan:           true,
		display:        loc,
		detailStore:    "none",
		remote:         in.Remote != nil,
	}
	applyMCPPositionPointers(opts, in.StartPosition, in.StopPosition)
	return opts
}

func applyMCPPositionPointers(opts *analyzeOptions, startPos, stopPos *int64) {
	if startPos != nil {
		opts.startPosition = *startPos
		opts.startPositionSet = true
	}
	if stopPos != nil {
		opts.stopPosition = *stopPos
		opts.stopPositionSet = true
	}
}

func prepareMCPPlanFilters(opts *analyzeOptions) error {
	if err := readAnalyzeSchemaFile(opts); err != nil {
		return err
	}
	kinds, err := analyzer.ParseDMLKinds(opts.dml)
	if err != nil {
		return err
	}
	opts.dmlKinds = kinds
	threadIDs, err := analyzer.ParseThreadIDs(opts.threadIDs)
	if err != nil {
		return err
	}
	opts.threadIDList = threadIDs
	return compileWhereFlag(opts)
}

type mcpOpenedInput struct {
	parser       binlog.Parser
	paths        []string
	fileCoverage model.FileCoverage
	cleanup      func()
}

func openMCPBinlogInput(
	ctx context.Context,
	args []string,
	opts *analyzeOptions,
	remoteIn *mcpserver.RemoteInput,
	checkFile func(string) (string, error),
) (mcpOpenedInput, error) {
	opened := mcpOpenedInput{parser: binlog.NewParser(), cleanup: func() {}}
	if remoteIn != nil {
		if opts.startPositionSet || opts.stopPositionSet {
			return opened, clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.remoteCombineArgs"))
		}
		runCfg, err := buildMCPRemoteRunConfig(remoteIn, checkFile)
		if err != nil {
			return opened, err
		}
		src, boundary, err := openRemoteInput(ctx, runCfg)
		if err != nil {
			return opened, err
		}
		opened.cleanup = src.Close
		opened.parser = binlog.NewRemoteParser(ctx, src, boundary)
		opened.paths = []string{runCfg.origin}
		opened.fileCoverage = remoteFileCoverage(runCfg.origin, src.Manifest(), runCfg.cfg.Start.File, runCfg.cfg.GTIDSet != nil)
		return opened, nil
	}

	paths, discovered, fileCoverage, err := resolveAnalyzePaths(args, opts)
	if err != nil {
		return opened, err
	}
	if checkFile != nil {
		for i, p := range paths {
			checked, cerr := checkFile(p)
			if cerr != nil {
				return opened, cerr
			}
			paths[i] = checked
		}
	}
	if !discovered {
		fileCoverage = fileCoverageForPaths(paths)
	}
	if len(paths) == 0 {
		return opened, clierr.Errorf(clierr.KindInput, "%s", i18n.T("error.noResolvedFiles"))
	}
	if err := validateFiles(paths); err != nil {
		return opened, err
	}
	opened.paths = paths
	opened.fileCoverage = fileCoverage
	return opened, nil
}

func buildMCPRemoteRunConfig(r *mcpserver.RemoteInput, checkFile func(string) (string, error)) (remoteRunConfig, error) {
	out := remoteRunConfig{}
	if r.DefaultsGroupSuffix != "" && r.DefaultsFile == "" {
		return out, clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.remoteDefaultsSuffixRequiresFile"))
	}
	if r.Socket != "" && (r.Host != "" || r.Port != 0) {
		return out, clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.remoteSocketConflict"))
	}
	if r.DefaultsFile == "" && strings.TrimSpace(r.Host) == "" && strings.TrimSpace(r.Socket) == "" {
		return out, clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.remoteRequiresHost"))
	}
	if r.StartPos != nil && r.StartFile == "" {
		return out, clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.remotePosRequiresFile"))
	}
	startPos := uint32(binlogHeaderPosition)
	if r.StartPos != nil {
		startPos = *r.StartPos
	}
	if startPos < uint32(binlogHeaderPosition) {
		return out, clierr.Errorf(clierr.KindUsage, "%s", i18n.Tf("error.remotePosBeforeHeader", map[string]any{"Pos": startPos}))
	}
	if r.StartGTID != "" && (r.StartFile != "" || r.StartPos != nil) {
		return out, clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.remoteGTIDConflict"))
	}

	var defaults remote.DefaultsOptions
	if r.DefaultsFile != "" {
		loaded, err := remote.LoadDefaultsFile(r.DefaultsFile, r.DefaultsGroupSuffix)
		if err != nil {
			var pathErr *os.PathError
			if errors.As(err, &pathErr) {
				return out, clierr.WithDetails(clierr.KindInput, err, map[string]any{"reason": "defaults_file"})
			}
			return out, clierr.Wrap(clierr.KindUsage, err)
		}
		defaults = loaded
	}

	endpoint, err := resolveMCPRemoteEndpoint(r, defaults)
	if err != nil {
		return out, err
	}

	sslModeText := r.SSLMode
	if sslModeText == "" {
		if defaults.HasSSLMode {
			sslModeText = string(defaults.SSLMode)
		} else {
			sslModeText = string(remote.SSLPreferred)
		}
	}
	sslCA, sslCert, sslKey, err := resolveMCPRemoteTLSFiles(r, defaults, checkFile)
	if err != nil {
		return out, err
	}
	sslMode, err := remote.ParseSSLMode(sslModeText)
	if err != nil {
		return out, clierr.Wrap(clierr.KindUsage, err)
	}
	if err := remote.ValidateTLSFlags(sslMode, sslCA, sslCert, sslKey); err != nil {
		return out, clierr.Wrap(clierr.KindUsage, err)
	}
	if endpoint.socket != "" {
		if err := remote.ValidateSocketTLS(sslMode); err != nil {
			return out, clierr.Wrap(clierr.KindUsage, err)
		}
	}

	user := r.User
	if user == "" && defaults.HasUser {
		user = defaults.User
	}
	if user == "" {
		user = defaultRemoteUser()
	}
	if user == "" {
		return out, clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.remoteUserMissing"))
	}

	// Passwords never come from MCP tool arguments: only host defaults_file or env var.
	password := os.Getenv("BINLOGVIZ_MYSQL_PASSWORD")
	if defaults.HasPassword {
		password = defaults.Password
	}

	out.cfg = remote.Config{
		Host:     endpoint.host,
		Port:     endpoint.port,
		Socket:   endpoint.socket,
		User:     user,
		Password: password,
		ServerID: r.ServerID,
		SSLMode:  sslMode,
		SSLCA:    sslCA,
		SSLCert:  sslCert,
		SSLKey:   sslKey,
	}
	if r.StartGTID != "" {
		set, flavor, err := remote.ParseStartGTID(r.StartGTID)
		if err != nil {
			return out, clierr.Errorf(clierr.KindUsage, "invalid start_gtid: %s", err.Error())
		}
		out.cfg.GTIDSet = set
		out.cfg.Flavor = flavor
	} else {
		out.cfg.Start = remote.StartPos{File: r.StartFile, Pos: startPos}
	}
	out.origin = endpoint.origin
	return out, nil
}

func resolveMCPRemoteEndpoint(r *mcpserver.RemoteInput, defaults remote.DefaultsOptions) (remoteEndpoint, error) {
	if r.Socket != "" {
		sock := strings.TrimSpace(r.Socket)
		if sock == "" {
			return remoteEndpoint{}, clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.remoteSocketEmpty"))
		}
		return remoteEndpoint{socket: sock, origin: fmt.Sprintf("remote://unix:%s", sock)}, nil
	}
	if r.Host == "" && defaults.UseSocket() {
		if r.Port != 0 {
			return remoteEndpoint{}, clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.remotePortWithDefaultsSocket"))
		}
		sock := strings.TrimSpace(defaults.Socket)
		return remoteEndpoint{socket: sock, origin: fmt.Sprintf("remote://unix:%s", sock)}, nil
	}
	host := r.Host
	if host == "" && defaults.HasHost {
		host = defaults.Host
	}
	port, portSet := r.Port, r.Port != 0
	if !portSet && defaults.HasPort {
		port, portSet = defaults.Port, true
	}
	if !portSet {
		port = 3306
	}
	host, port, err := remote.NormalizeHost(strings.TrimSpace(host), port, portSet)
	if err != nil {
		return remoteEndpoint{}, clierr.Errorf(clierr.KindUsage, "%s", err.Error())
	}
	if host == "" {
		return remoteEndpoint{}, clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.remoteRequiresHost"))
	}
	return remoteEndpoint{host: host, port: port, origin: fmt.Sprintf("remote://%s:%d", host, port)}, nil
}

func resolveMCPRemoteTLSFiles(r *mcpserver.RemoteInput, defaults remote.DefaultsOptions, checkFile func(string) (string, error)) (string, string, string, error) {
	pick := func(explicit, fromFile string, hasFile bool) (string, error) {
		val := explicit
		if val == "" && hasFile {
			val = fromFile
		}
		if val == "" || checkFile == nil {
			return val, nil
		}
		return checkFile(val)
	}
	ca, err := pick(r.SSLCA, defaults.SSLCA, defaults.HasSSLCA)
	if err != nil {
		return "", "", "", err
	}
	cert, err := pick(r.SSLCert, defaults.SSLCert, defaults.HasSSLCert)
	if err != nil {
		return "", "", "", err
	}
	key, err := pick(r.SSLKey, defaults.SSLKey, defaults.HasSSLKey)
	if err != nil {
		return "", "", "", err
	}
	return ca, cert, key, nil
}

func applyMCPInputFormat(result *model.AnalysisResult, observer binlog.FormatObserver) error {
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
	result.Alerts = append(result.Alerts, model.Alert{
		Type:     "input_format",
		Severity: "warning",
		Message: fmt.Sprintf("%s: counted %d ROW images, ignored %d Query-DML events",
			observer.Guess(), observer.RowImageEvents, observer.QueryDMLEvents),
	})
	return nil
}

func normalizeMCPError(err error) error {
	if err == nil {
		return nil
	}
	var exitErr *ExitError
	if errors.As(err, &exitErr) && exitErr != nil && exitErr.Code != 0 {
		return clierr.New(clierr.KindForCode(exitErr.Code), exitErr.Msg)
	}
	return err
}
