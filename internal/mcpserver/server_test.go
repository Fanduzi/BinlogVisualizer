package mcpserver

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type stubBackend struct {
	analyzeFn  func(context.Context, AnalyzeBinlogInput) (ToolOutput, error)
	compareFn  func(context.Context, CompareReportsInput) (ToolOutput, error)
	trendFn    func(context.Context, TrendSnapshotsInput) (ToolOutput, error)
	flashFn    func(context.Context, PlanFlashbackInput) (ToolOutput, error)
	redoFn     func(context.Context, PlanRedoInput) (ToolOutput, error)
	listFn     func(context.Context, ListSnapshotsInput) (ToolOutput, error)
	showFn     func(context.Context, ShowSnapshotInput) (ToolOutput, error)
	describeFn func(context.Context, DescribeWorkflowInput) (ToolOutput, error)
}

func (b stubBackend) AnalyzeBinlog(ctx context.Context, in AnalyzeBinlogInput, _ func(string) (string, error)) (ToolOutput, error) {
	if b.analyzeFn != nil {
		return b.analyzeFn(ctx, in)
	}
	return ToolOutput{JSON: []byte(`{"report_version":4}`)}, nil
}

func (b stubBackend) CompareReports(ctx context.Context, in CompareReportsInput) (ToolOutput, error) {
	if b.compareFn != nil {
		return b.compareFn(ctx, in)
	}
	return ToolOutput{JSON: []byte(`{"schema_version":1}`)}, nil
}

func (b stubBackend) TrendSnapshots(ctx context.Context, in TrendSnapshotsInput, _ func(string, string) error) (ToolOutput, error) {
	if b.trendFn != nil {
		return b.trendFn(ctx, in)
	}
	return ToolOutput{JSON: []byte(`{"schema_version":1}`)}, nil
}

func (b stubBackend) PlanFlashback(ctx context.Context, in PlanFlashbackInput, _ func(string) (string, error)) (ToolOutput, error) {
	if b.flashFn != nil {
		return b.flashFn(ctx, in)
	}
	return ToolOutput{JSON: []byte(`{"plan_version":3}`)}, nil
}

func (b stubBackend) PlanRedo(ctx context.Context, in PlanRedoInput, _ func(string) (string, error)) (ToolOutput, error) {
	if b.redoFn != nil {
		return b.redoFn(ctx, in)
	}
	return ToolOutput{JSON: []byte(`{"plan_version":1}`)}, nil
}

func (b stubBackend) ListSnapshots(ctx context.Context, in ListSnapshotsInput) (ToolOutput, error) {
	if b.listFn != nil {
		return b.listFn(ctx, in)
	}
	return ToolOutput{JSON: []byte(`{"schema_version":1,"snapshot_dir":"","snapshots":[]}`)}, nil
}

func (b stubBackend) ShowSnapshot(ctx context.Context, in ShowSnapshotInput) (ToolOutput, error) {
	if b.showFn != nil {
		return b.showFn(ctx, in)
	}
	return ToolOutput{JSON: []byte(`{"schema_version":1,"snapshot":{}}`)}, nil
}

func (b stubBackend) DescribeWorkflow(ctx context.Context, in DescribeWorkflowInput) (ToolOutput, error) {
	if b.describeFn != nil {
		return b.describeFn(ctx, in)
	}
	return ToolOutput{JSON: []byte(`{"schema_version":1,"workflow_name":"ok"}`)}, nil
}

func connectInMemoryClient(t *testing.T, srv *Server) *mcp.ClientSession {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Run(ctx, serverTransport)
	}()

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1.0.0"}, nil)
	session, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		cancel()
		<-done
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() {
		_ = session.Close()
		cancel()
		<-done
	})
	return session
}

func decodeToolErrorEnvelope(t *testing.T, res *mcp.CallToolResult) (kind string, code int, reason string, msg string) {
	t.Helper()
	if !res.IsError {
		t.Fatalf("expected IsError=true, got result: %+v", res)
	}
	if len(res.Content) == 0 {
		t.Fatal("expected error content")
	}
	tc, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("content[0] is %T, want *mcp.TextContent", res.Content[0])
	}
	var env struct {
		Error struct {
			Kind    string         `json:"kind"`
			Code    int            `json:"code"`
			Message string         `json:"message"`
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(tc.Text), &env); err != nil {
		t.Fatalf("tool error is not JSON: %v\n%s", err, tc.Text)
	}
	reason, _ = env.Error.Details["reason"].(string)
	return env.Error.Kind, env.Error.Code, reason, env.Error.Message
}

func TestServerLists8ReadOnlyToolsWithoutForbiddenFields(t *testing.T) {
	dir := t.TempDir()
	srv, err := NewServer(ServerConfig{
		Policy: PolicyConfig{AllowDirs: []string{dir}, AllowRemote: false},
	}, stubBackend{})
	if err != nil {
		t.Fatal(err)
	}
	session := connectInMemoryClient(t, srv)

	listed, err := session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	wantNames := map[string]bool{
		"analyze_binlog":    false,
		"compare_reports":   false,
		"trend_snapshots":   false,
		"plan_flashback":    false,
		"plan_redo":         false,
		"list_snapshots":    false,
		"show_snapshot":     false,
		"describe_workflow": false,
	}
	if len(listed.Tools) != len(wantNames) {
		t.Fatalf("got %d tools, want %d", len(listed.Tools), len(wantNames))
	}
	for _, tool := range listed.Tools {
		if _, ok := wantNames[tool.Name]; !ok {
			t.Fatalf("unexpected tool %q", tool.Name)
		}
		wantNames[tool.Name] = true
		if tool.Annotations == nil {
			t.Fatalf("%s missing annotations", tool.Name)
		}
		if !tool.Annotations.ReadOnlyHint || !tool.Annotations.IdempotentHint {
			t.Fatalf("%s annotations must be readOnly+idempotent: %+v", tool.Name, tool.Annotations)
		}
		if tool.Annotations.DestructiveHint == nil || *tool.Annotations.DestructiveHint {
			t.Fatalf("%s DestructiveHint must be false: %+v", tool.Name, tool.Annotations)
		}
		if tool.Annotations.OpenWorldHint == nil || *tool.Annotations.OpenWorldHint {
			t.Fatalf("%s OpenWorldHint must be false when --allow-remote=false", tool.Name)
		}
		rawSchema, err := json.Marshal(tool.InputSchema)
		if err != nil {
			t.Fatal(err)
		}
		lower := strings.ToLower(string(rawSchema))
		if strings.Contains(lower, `"password"`) || strings.Contains(lower, `"detail_store"`) {
			t.Fatalf("%s schema exposes forbidden field:\n%s", tool.Name, rawSchema)
		}
	}

	catalogJSON, err := srv.CatalogJSON()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.ToLower(string(catalogJSON)), `"password"`) || strings.Contains(strings.ToLower(string(catalogJSON)), `"detail_store"`) {
		t.Fatalf("catalog JSON exposes forbidden field:\n%s", catalogJSON)
	}
}

func TestServerGuardrailsAndCaps(t *testing.T) {
	dir := t.TempDir()
	binlogFile := filepath.Join(dir, "mysql-bin.000001")
	if err := os.WriteFile(binlogFile, []byte("stub"), 0o644); err != nil {
		t.Fatal(err)
	}

	var gotTopTxns int
	srv, err := NewServer(ServerConfig{
		Policy: PolicyConfig{
			AllowDirs:      []string{dir},
			AllowRemote:    false,
			MaxOutputBytes: 128,
		},
	}, stubBackend{
		analyzeFn: func(_ context.Context, in AnalyzeBinlogInput) (ToolOutput, error) {
			if in.TopTransactions != nil {
				gotTopTxns = *in.TopTransactions
			}
			if in.WorkloadID == "oversize" {
				return ToolOutput{JSON: []byte(`{"report_version":4,"padding":"` + strings.Repeat("a", 256) + `"}`)}, nil
			}
			return ToolOutput{JSON: []byte(`{"report_version":4}`)}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	session := connectInMemoryClient(t, srv)

	t.Run("show_rows without narrowing filter is rejected", func(t *testing.T) {
		res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name:      "analyze_binlog",
			Arguments: map[string]any{"paths": []string{binlogFile}, "show_rows": true},
		})
		if err != nil {
			t.Fatal(err)
		}
		kind, _, reason, _ := decodeToolErrorEnvelope(t, res)
		if kind != "usage" || reason != "show_rows_requires_filter" {
			t.Fatalf("got kind=%s reason=%s, want usage/show_rows_requires_filter", kind, reason)
		}
	})

	t.Run("show_rows with narrowing filter defaults top_transactions to 5", func(t *testing.T) {
		gotTopTxns = 0
		res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name: "analyze_binlog",
			Arguments: map[string]any{
				"paths":     []string{binlogFile},
				"show_rows": true,
				"dml":       []string{"delete"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.IsError {
			t.Fatalf("unexpected error: %+v", res.Content)
		}
		if gotTopTxns != 5 {
			t.Fatalf("top_transactions = %d, want 5", gotTopTxns)
		}
	})

	t.Run("show_rows rejects top_transactions above 20", func(t *testing.T) {
		res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name: "analyze_binlog",
			Arguments: map[string]any{
				"paths":            []string{binlogFile},
				"show_rows":        true,
				"include_tables":   []string{"app.orders"},
				"top_transactions": 25,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		kind, _, _, _ := decodeToolErrorEnvelope(t, res)
		if kind != "usage" {
			t.Fatalf("kind = %s, want usage", kind)
		}
	})

	t.Run("remote refused when allow-remote is false", func(t *testing.T) {
		res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name:      "analyze_binlog",
			Arguments: map[string]any{"remote": map[string]any{"host": "127.0.0.1"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		kind, _, reason, _ := decodeToolErrorEnvelope(t, res)
		if kind != "refused" || reason != "remote_disabled" {
			t.Fatalf("got kind=%s reason=%s, want refused/remote_disabled", kind, reason)
		}
	})

	t.Run("max-output-bytes exceeded returns mcp_output_limit", func(t *testing.T) {
		res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name: "analyze_binlog",
			Arguments: map[string]any{
				"paths":       []string{binlogFile},
				"workload_id": "oversize",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		kind, code, reason, _ := decodeToolErrorEnvelope(t, res)
		if kind != "resource" || code != 10 || reason != "mcp_output_limit" {
			t.Fatalf("got kind=%s code=%d reason=%s, want resource/10/mcp_output_limit", kind, code, reason)
		}
	})

	t.Run("password and detail_store rejected by input schema", func(t *testing.T) {
		res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name:      "analyze_binlog",
			Arguments: map[string]any{"paths": []string{binlogFile}, "detail_store": "duckdb"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if !res.IsError {
			t.Fatal("expected schema validation error for detail_store")
		}
		res, err = session.CallTool(context.Background(), &mcp.CallToolParams{
			Name:      "analyze_binlog",
			Arguments: map[string]any{"remote": map[string]any{"host": "127.0.0.1", "password": "secret"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if !res.IsError {
			t.Fatal("expected schema validation error for password")
		}
	})
}

func TestServerConcurrencyLimitUnderRace(t *testing.T) {
	dir := t.TempDir()
	binlogFile := filepath.Join(dir, "mysql-bin.000001")
	if err := os.WriteFile(binlogFile, []byte("stub"), 0o644); err != nil {
		t.Fatal(err)
	}

	var active atomic.Int32
	var peak atomic.Int32
	srv, err := NewServer(ServerConfig{
		Policy: PolicyConfig{
			AllowDirs:     []string{dir},
			MaxConcurrent: 2,
		},
	}, stubBackend{
		analyzeFn: func(_ context.Context, _ AnalyzeBinlogInput) (ToolOutput, error) {
			cur := active.Add(1)
			for {
				prev := peak.Load()
				if cur <= prev || peak.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			active.Add(-1)
			return ToolOutput{JSON: []byte(`{"report_version":4}`)}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	session := connectInMemoryClient(t, srv)

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
				Name:      "analyze_binlog",
				Arguments: map[string]any{"paths": []string{binlogFile}},
			})
			if err != nil {
				errs <- err
				return
			}
			if res.IsError {
				errs <- os.ErrInvalid
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent CallTool failed: %v", err)
	}
	if got := peak.Load(); got > 2 {
		t.Fatalf("peak concurrency = %d, want <= 2", got)
	}
}
