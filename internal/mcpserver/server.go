package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"binlogviz/internal/clierr"
	"binlogviz/internal/version"
)

// ServerConfig configures the BinlogViz MCP server.
type ServerConfig struct {
	Policy PolicyConfig
}

// CatalogDocument is the JSON output emitted by `binlogviz mcp --list-tools`.
type CatalogDocument struct {
	Server CatalogServer `json:"server"`
	Policy PolicySummary `json:"policy"`
	Tools  []CatalogTool `json:"tools"`
}

// CatalogServer describes the MCP server identity and transport.
type CatalogServer struct {
	Name      string `json:"name"`
	Version   string `json:"version"`
	Transport string `json:"transport"`
}

// CatalogTool describes one registered read-only MCP tool in `--list-tools`.
type CatalogTool struct {
	Name        string               `json:"name"`
	Description string               `json:"description"`
	Schema      string               `json:"schema"`
	Annotations *mcp.ToolAnnotations `json:"annotations"`
	InputSchema any                  `json:"inputSchema"`
}

// Server wraps the official MCP Go SDK server, security policy, and tool catalog.
type Server struct {
	mcpServer *mcp.Server
	policy    *Policy
	backend   Backend
	catalog   []CatalogTool
}

// NewServer constructs a configured read-only BinlogViz MCP server with all 8 tools registered.
func NewServer(cfg ServerConfig, backend Backend) (*Server, error) {
	policy, err := NewPolicy(cfg.Policy)
	if err != nil {
		return nil, err
	}
	if backend == nil {
		return nil, clierr.New(clierr.KindError, "mcp server requires a non-nil backend")
	}

	mcpSrv := mcp.NewServer(
		&mcp.Implementation{
			Name:    "binlogviz",
			Version: version.Version,
		},
		&mcp.ServerOptions{
			Instructions: "BinlogViz read-only MCP server for MySQL/MariaDB ROW binlog analysis, report comparison, snapshot trending, dry-run flashback/redo planning, and workflow plan description.",
		},
	)

	s := &Server{
		mcpServer: mcpSrv,
		policy:    policy,
		backend:   backend,
		catalog:   make([]CatalogTool, 0, 8),
	}
	if err := s.registerTools(); err != nil {
		return nil, err
	}
	return s, nil
}

// Run serves the MCP JSON-RPC protocol over transport until ctx is canceled or transport closes.
func (s *Server) Run(ctx context.Context, transport mcp.Transport) error {
	return s.mcpServer.Run(ctx, transport)
}

// Catalog returns the JSON-serializable tool catalog and active policy summary.
func (s *Server) Catalog() CatalogDocument {
	tools := make([]CatalogTool, len(s.catalog))
	copy(tools, s.catalog)
	return CatalogDocument{
		Server: CatalogServer{
			Name:      "binlogviz",
			Version:   version.Version,
			Transport: "stdio",
		},
		Policy: s.policy.Summary(),
		Tools:  tools,
	}
}

// CatalogJSON renders the `--list-tools` discovery JSON document.
func (s *Server) CatalogJSON() ([]byte, error) {
	body, err := json.MarshalIndent(s.Catalog(), "", "  ")
	if err != nil {
		return nil, err
	}
	return append(body, '\n'), nil
}

func (s *Server) annotations(title string) *mcp.ToolAnnotations {
	destructive := false
	openWorld := s.policy.AllowRemote()
	return &mcp.ToolAnnotations{
		Title:           title,
		ReadOnlyHint:    true,
		DestructiveHint: &destructive,
		IdempotentHint:  true,
		OpenWorldHint:   &openWorld,
	}
}

func registerTypedTool[In any](
	s *Server,
	name, title, description, schemaDoc string,
	handler mcp.ToolHandlerFor[In, any],
) error {
	inSchema, err := jsonschema.For[In](nil)
	if err != nil {
		return fmt.Errorf("infer schema for %s: %w", name, err)
	}
	ann := s.annotations(title)
	tool := &mcp.Tool{
		Name:        name,
		Title:       title,
		Description: description,
		Annotations: ann,
		InputSchema: inSchema,
	}
	mcp.AddTool[In, any](s.mcpServer, tool, handler)
	s.catalog = append(s.catalog, CatalogTool{
		Name:        name,
		Description: description,
		Schema:      schemaDoc,
		Annotations: ann,
		InputSchema: inSchema,
	})
	return nil
}

func (s *Server) registerTools() error {
	if err := registerTypedTool(
		s,
		"analyze_binlog",
		"Analyze Binlog",
		"Analyze MySQL/MariaDB ROW binlogs (local files, .gz/.zst archives, directory discovery, or opt-in read-only remote dump) and return a report_version 4 JSON summary.",
		"docs/schema/analyze.json",
		s.handleAnalyzeBinlog,
	); err != nil {
		return err
	}
	if err := registerTypedTool(
		s,
		"compare_reports",
		"Compare Reports",
		"Compare a current and baseline BinlogViz analyze report by snapshot name or local JSON report path (schema_version 1).",
		"docs/schema/compare.json",
		s.handleCompareReports,
	); err != nil {
		return err
	}
	if err := registerTypedTool(
		s,
		"trend_snapshots",
		"Trend Snapshots",
		"Build a multi-snapshot trend report from explicit snapshot names or a glob pattern inside an allowed snapshot directory (schema_version 1).",
		"docs/schema/trend.json",
		s.handleTrendSnapshots,
	); err != nil {
		return err
	}
	if err := registerTypedTool(
		s,
		"plan_flashback",
		"Plan Flashback (Dry-Run)",
		"Compute a dry-run flashback plan (plan_version 3) with conflict and refusal checks plus a copyable human CLI command. Never emits full SQL dumps or applies changes.",
		"docs/schema/flashback-plan.json",
		s.handlePlanFlashback,
	); err != nil {
		return err
	}
	if err := registerTypedTool(
		s,
		"plan_redo",
		"Plan Redo (Dry-Run)",
		"Compute a dry-run forward redo plan (plan_version 1) with refusal checks plus a copyable human CLI command. Never emits full SQL dumps or applies changes.",
		"docs/schema/redo-plan.json",
		s.handlePlanRedo,
	); err != nil {
		return err
	}
	if err := registerTypedTool(
		s,
		"list_snapshots",
		"List Snapshots",
		"List stored BinlogViz snapshots and their diagnostics_mode markers in an allowed snapshot directory (schema_version 1).",
		"docs/schema/snapshot-list.json",
		s.handleListSnapshots,
	); err != nil {
		return err
	}
	if err := registerTypedTool(
		s,
		"show_snapshot",
		"Show Snapshot",
		"Inspect metadata and workload totals for one named BinlogViz snapshot inside an allowed snapshot directory (schema_version 1).",
		"docs/schema/snapshot-show.json",
		s.handleShowSnapshot,
	); err != nil {
		return err
	}
	return registerTypedTool(
		s,
		"describe_workflow",
		"Describe Workflow Plan",
		"Statically validate and describe a workflow plan.yaml without executing workflow run or workflow clean (schema_version 1).",
		"docs/schema/workflow-describe.json",
		s.handleDescribeWorkflow,
	)
}
