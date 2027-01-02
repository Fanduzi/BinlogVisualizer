package mcpserver

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"binlogviz/internal/clierr"
	"binlogviz/internal/snapshot"
)

const (
	defaultTopN          = 10
	maxTopN              = 50
	defaultShowRowsTxns  = 5
	maxShowRowsTxns      = 20
	defaultConflictLimit = 20
	maxConflictLimit     = 100
)

func (s *Server) handleAnalyzeBinlog(ctx context.Context, _ *mcp.CallToolRequest, in AnalyzeBinlogInput) (*mcp.CallToolResult, any, error) {
	if err := s.validateAnalyzeInput(&in); err != nil {
		return errorToolResult(err), nil, nil
	}
	release, err := s.policy.Acquire(ctx)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	defer release()

	out, err := s.backend.AnalyzeBinlog(ctx, in, s.policy.CheckFile)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	return s.buildToolResult(out)
}

func (s *Server) handleCompareReports(ctx context.Context, _ *mcp.CallToolRequest, in CompareReportsInput) (*mcp.CallToolResult, any, error) {
	if err := s.validateCompareInput(&in); err != nil {
		return errorToolResult(err), nil, nil
	}
	release, err := s.policy.Acquire(ctx)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	defer release()

	out, err := s.backend.CompareReports(ctx, in)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	return s.buildToolResult(out)
}

func (s *Server) handleTrendSnapshots(ctx context.Context, _ *mcp.CallToolRequest, in TrendSnapshotsInput) (*mcp.CallToolResult, any, error) {
	if err := s.validateTrendInput(&in); err != nil {
		return errorToolResult(err), nil, nil
	}
	release, err := s.policy.Acquire(ctx)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	defer release()

	out, err := s.backend.TrendSnapshots(ctx, in, s.policy.CheckSnapshotFile)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	return s.buildToolResult(out)
}

func (s *Server) handlePlanFlashback(ctx context.Context, _ *mcp.CallToolRequest, in PlanFlashbackInput) (*mcp.CallToolResult, any, error) {
	if err := s.validatePlanFlashbackInput(&in); err != nil {
		return errorToolResult(err), nil, nil
	}
	release, err := s.policy.Acquire(ctx)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	defer release()

	out, err := s.backend.PlanFlashback(ctx, in, s.policy.CheckFile)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	if out.SuggestedCommand == "" {
		out.SuggestedCommand = BuildFlashbackCLICommand(in)
	}
	return s.buildToolResult(out)
}

func (s *Server) handlePlanRedo(ctx context.Context, _ *mcp.CallToolRequest, in PlanRedoInput) (*mcp.CallToolResult, any, error) {
	if err := s.validatePlanRedoInput(&in); err != nil {
		return errorToolResult(err), nil, nil
	}
	release, err := s.policy.Acquire(ctx)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	defer release()

	out, err := s.backend.PlanRedo(ctx, in, s.policy.CheckFile)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	if out.SuggestedCommand == "" {
		out.SuggestedCommand = BuildRedoCLICommand(in)
	}
	return s.buildToolResult(out)
}

func (s *Server) handleListSnapshots(ctx context.Context, _ *mcp.CallToolRequest, in ListSnapshotsInput) (*mcp.CallToolResult, any, error) {
	dir, err := s.policy.ResolveSnapshotDir(in.SnapshotDir)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	in.SnapshotDir = dir

	out, err := s.backend.ListSnapshots(ctx, in)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	return s.buildToolResult(out)
}

func (s *Server) handleShowSnapshot(ctx context.Context, _ *mcp.CallToolRequest, in ShowSnapshotInput) (*mcp.CallToolResult, any, error) {
	if err := snapshot.ValidateName(in.Name); err != nil {
		return errorToolResult(err), nil, nil
	}
	dir, err := s.policy.ResolveSnapshotDir(in.SnapshotDir)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	if err := s.policy.CheckSnapshotFile(dir, in.Name); err != nil {
		return errorToolResult(err), nil, nil
	}
	in.SnapshotDir = dir

	out, err := s.backend.ShowSnapshot(ctx, in)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	return s.buildToolResult(out)
}

func (s *Server) handleDescribeWorkflow(ctx context.Context, _ *mcp.CallToolRequest, in DescribeWorkflowInput) (*mcp.CallToolResult, any, error) {
	planPath, err := s.policy.CheckFile(in.PlanPath)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	in.PlanPath = planPath

	out, err := s.backend.DescribeWorkflow(ctx, in)
	if err != nil {
		return errorToolResult(err), nil, nil
	}
	return s.buildToolResult(out)
}

func (s *Server) validateAnalyzeInput(in *AnalyzeBinlogInput) error {
	if err := s.validateSourceInputs(&in.Paths, &in.FromDir, &in.Prefix, &in.IndexFile, in.Remote); err != nil {
		return err
	}
	if err := s.validateSchemaFile(&in.SchemaFile, in.SchemaFileDB); err != nil {
		return err
	}
	if strings.TrimSpace(in.Diagnostics) == "" {
		in.Diagnostics = "summary"
	}
	if strings.TrimSpace(in.SQLContext) == "" {
		in.SQLContext = "summary"
	}
	if in.Top < 0 || in.Top > maxTopN {
		return clierr.Errorf(clierr.KindUsage, "invalid top %d: must be between 1 and %d", in.Top, maxTopN)
	}
	if in.Top == 0 {
		in.Top = defaultTopN
	}
	for _, item := range []struct {
		name string
		val  *int
	}{
		{"top_tables", in.TopTables},
		{"top_transactions", in.TopTransactions},
		{"top_threads", in.TopThreads},
		{"top_rows", in.TopRows},
		{"top_fingerprints", in.TopFingerprints},
	} {
		if item.val != nil && (*item.val < 0 || *item.val > maxTopN) {
			return clierr.Errorf(clierr.KindUsage, "invalid %s %d: must be between 0 and %d", item.name, *item.val, maxTopN)
		}
	}
	if in.ShowRows {
		if !hasShowRowsNarrowingFilter(*in) {
			return clierr.Reasonf(
				clierr.KindUsage,
				"show_rows_requires_filter",
				"show_rows requires at least one narrowing filter: include_tables, include_gtids, start+end, start_position+stop_position, or dml",
			)
		}
		if in.TopTransactions == nil {
			limit := min(in.Top, defaultShowRowsTxns)
			in.TopTransactions = &limit
		} else if *in.TopTransactions <= 0 || *in.TopTransactions > maxShowRowsTxns {
			return clierr.Errorf(
				clierr.KindUsage,
				"invalid top_transactions %d with show_rows: must be between 1 and %d",
				*in.TopTransactions, maxShowRowsTxns,
			)
		}
	}
	return nil
}

func hasShowRowsNarrowingFilter(in AnalyzeBinlogInput) bool {
	if len(in.IncludeTables) > 0 || len(in.IncludeGTIDs) > 0 || len(in.DML) > 0 {
		return true
	}
	if strings.TrimSpace(in.Start) != "" && strings.TrimSpace(in.End) != "" {
		return true
	}
	return in.StartPosition != nil && in.StopPosition != nil
}

func (s *Server) validateCompareInput(in *CompareReportsInput) error {
	hasCurSnap := strings.TrimSpace(in.CurrentSnapshot) != ""
	hasBaseSnap := strings.TrimSpace(in.BaselineSnapshot) != ""
	hasCurPath := strings.TrimSpace(in.CurrentReportPath) != ""
	hasBasePath := strings.TrimSpace(in.BaselineReportPath) != ""

	hasSnaps := hasCurSnap || hasBaseSnap
	hasPaths := hasCurPath || hasBasePath
	if hasSnaps && hasPaths {
		return clierr.New(clierr.KindUsage, "compare_reports cannot combine snapshot names with report paths")
	}
	if !hasSnaps && !hasPaths {
		return clierr.New(clierr.KindUsage, "compare_reports requires current_snapshot+baseline_snapshot or current_report_path+baseline_report_path")
	}
	if hasSnaps {
		if !hasCurSnap || !hasBaseSnap {
			return clierr.New(clierr.KindUsage, "compare_reports requires both current_snapshot and baseline_snapshot")
		}
		dir, err := s.policy.ResolveSnapshotDir(in.SnapshotDir)
		if err != nil {
			return err
		}
		if err := s.policy.CheckSnapshotFile(dir, in.CurrentSnapshot); err != nil {
			return err
		}
		if err := s.policy.CheckSnapshotFile(dir, in.BaselineSnapshot); err != nil {
			return err
		}
		in.SnapshotDir = dir
		return nil
	}
	if !hasCurPath || !hasBasePath {
		return clierr.New(clierr.KindUsage, "compare_reports requires both current_report_path and baseline_report_path")
	}
	curPath, err := s.policy.CheckFile(in.CurrentReportPath)
	if err != nil {
		return err
	}
	basePath, err := s.policy.CheckFile(in.BaselineReportPath)
	if err != nil {
		return err
	}
	in.CurrentReportPath = curPath
	in.BaselineReportPath = basePath
	return nil
}

func (s *Server) validateTrendInput(in *TrendSnapshotsInput) error {
	hasPattern := strings.TrimSpace(in.FromSnapshots) != ""
	if hasPattern && len(in.Snapshots) > 0 {
		return clierr.New(clierr.KindUsage, "trend_snapshots cannot combine snapshots with from_snapshots")
	}
	if !hasPattern && len(in.Snapshots) < 2 {
		return clierr.New(clierr.KindUsage, "trend_snapshots requires at least 2 snapshots or from_snapshots")
	}
	if in.TopTables < 0 || in.TopTables > maxTopN {
		return clierr.Errorf(clierr.KindUsage, "invalid top_tables %d: must be between 1 and %d", in.TopTables, maxTopN)
	}
	if in.TopTables == 0 {
		in.TopTables = defaultTopN
	}
	if strings.TrimSpace(in.Order) == "" {
		in.Order = "cli"
	}
	dir, err := s.policy.ResolveSnapshotDir(in.SnapshotDir)
	if err != nil {
		return err
	}
	for _, name := range in.Snapshots {
		if err := s.policy.CheckSnapshotFile(dir, name); err != nil {
			return err
		}
	}
	if strings.TrimSpace(in.BaselineSnapshot) != "" {
		if err := s.policy.CheckSnapshotFile(dir, in.BaselineSnapshot); err != nil {
			return err
		}
	}
	in.SnapshotDir = dir
	return nil
}

func (s *Server) validatePlanFlashbackInput(in *PlanFlashbackInput) error {
	if err := s.validateSourceInputs(&in.Paths, &in.FromDir, &in.Prefix, &in.IndexFile, in.Remote); err != nil {
		return err
	}
	if err := s.validateSchemaFile(&in.SchemaFile, in.SchemaFileDB); err != nil {
		return err
	}
	if strings.TrimSpace(in.SQLContext) == "" {
		in.SQLContext = "summary"
	}
	if strings.TrimSpace(in.Conflict) == "" {
		in.Conflict = "refuse"
	}
	if in.ConflictLimit == nil {
		limit := defaultConflictLimit
		in.ConflictLimit = &limit
	} else if *in.ConflictLimit < 1 || *in.ConflictLimit > maxConflictLimit {
		return clierr.Errorf(clierr.KindUsage, "invalid conflict_limit %d: must be between 1 and %d", *in.ConflictLimit, maxConflictLimit)
	}
	return nil
}

func (s *Server) validatePlanRedoInput(in *PlanRedoInput) error {
	if err := s.validateSourceInputs(&in.Paths, &in.FromDir, &in.Prefix, &in.IndexFile, in.Remote); err != nil {
		return err
	}
	return s.validateSchemaFile(&in.SchemaFile, in.SchemaFileDB)
}

func (s *Server) validateSourceInputs(paths *[]string, fromDir, prefix, indexFile *string, remote *RemoteInput) error {
	hasPaths := len(*paths) > 0
	hasDir := strings.TrimSpace(*fromDir) != "" || strings.TrimSpace(*prefix) != "" || strings.TrimSpace(*indexFile) != ""
	hasRemote := remote != nil

	modes := 0
	if hasPaths {
		modes++
	}
	if hasDir {
		modes++
	}
	if hasRemote {
		modes++
	}
	if modes == 0 {
		return clierr.New(clierr.KindUsage, "specify one input source: paths, from_dir with prefix/index_file, or remote")
	}
	if modes > 1 {
		return clierr.New(clierr.KindUsage, "input sources paths, from_dir, and remote are mutually exclusive")
	}

	if hasPaths {
		checked := make([]string, len(*paths))
		for i, p := range *paths {
			resolved, err := s.policy.CheckFile(p)
			if err != nil {
				return err
			}
			checked[i] = resolved
		}
		*paths = checked
		return nil
	}

	if hasDir {
		if strings.TrimSpace(*fromDir) == "" || (strings.TrimSpace(*prefix) != "") == (strings.TrimSpace(*indexFile) != "") {
			return clierr.New(clierr.KindUsage, "from_dir requires exactly one of prefix or index_file")
		}
		dir, err := s.policy.CheckDir(*fromDir)
		if err != nil {
			return err
		}
		*fromDir = dir
		if strings.TrimSpace(*indexFile) != "" {
			idx := strings.TrimSpace(*indexFile)
			if isStdinPath(idx) {
				return stdinNotAllowedError(*indexFile)
			}
			if !filepath.IsAbs(idx) {
				idx = filepath.Join(dir, idx)
			}
			checkedIdx, err := s.policy.CheckFile(idx)
			if err != nil {
				return err
			}
			*indexFile = checkedIdx
		}
		return nil
	}

	return s.validateRemoteInput(remote)
}

func (s *Server) validateRemoteInput(r *RemoteInput) error {
	if err := s.policy.CheckRemote(); err != nil {
		return err
	}
	if r.Socket != "" {
		if strings.ContainsRune(r.Socket, 0) {
			return pathNotAllowedError(r.Socket)
		}
		if isStdinPath(strings.TrimSpace(r.Socket)) {
			return stdinNotAllowedError(r.Socket)
		}
	}
	if r.DefaultsFile != "" {
		resolved, err := s.policy.CheckFile(r.DefaultsFile)
		if err != nil {
			return err
		}
		r.DefaultsFile = resolved
	}
	if r.SSLCA != "" {
		resolved, err := s.policy.CheckFile(r.SSLCA)
		if err != nil {
			return err
		}
		r.SSLCA = resolved
	}
	if r.SSLCert != "" {
		resolved, err := s.policy.CheckFile(r.SSLCert)
		if err != nil {
			return err
		}
		r.SSLCert = resolved
	}
	if r.SSLKey != "" {
		resolved, err := s.policy.CheckFile(r.SSLKey)
		if err != nil {
			return err
		}
		r.SSLKey = resolved
	}
	return nil
}

func (s *Server) validateSchemaFile(schemaFile *string, schemaFileDB string) error {
	if strings.TrimSpace(schemaFileDB) != "" && strings.TrimSpace(*schemaFile) == "" {
		return clierr.New(clierr.KindUsage, "schema_file_db requires schema_file")
	}
	if strings.TrimSpace(*schemaFile) == "" {
		return nil
	}
	resolved, err := s.policy.CheckFile(*schemaFile)
	if err != nil {
		return err
	}
	*schemaFile = resolved
	return nil
}

func (s *Server) buildToolResult(out ToolOutput) (*mcp.CallToolResult, any, error) {
	payload := strings.TrimSpace(string(out.JSON))
	totalBytes := len(payload)
	content := []mcp.Content{
		&mcp.TextContent{Text: payload},
	}
	var meta mcp.Meta
	if out.SuggestedCommand != "" {
		note := "Suggested human CLI command (review generated SQL before applying):\n" + out.SuggestedCommand
		totalBytes += len(note)
		content = append(content, &mcp.TextContent{Text: note})
		meta = mcp.Meta{"suggested_command": out.SuggestedCommand}
	}
	for _, note := range out.Notes {
		if strings.TrimSpace(note) == "" {
			continue
		}
		totalBytes += len(note)
		content = append(content, &mcp.TextContent{Text: note})
	}
	if err := s.policy.CheckOutputBytes(totalBytes); err != nil {
		return errorToolResult(err), nil, nil
	}
	res := &mcp.CallToolResult{
		Meta:    meta,
		Content: content,
	}
	return res, json.RawMessage(payload), nil
}

func errorToolResult(err error) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{
			&mcp.TextContent{Text: FormatToolError(err)},
		},
	}
}
