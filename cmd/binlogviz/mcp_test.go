package binlogviz

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"binlogviz/internal/mcpserver"
	"binlogviz/internal/remote"
)

func connectRealMCPServer(t *testing.T, opts *mcpOptions) *mcp.ClientSession {
	t.Helper()
	srv, err := newMCPServer(opts)
	if err != nil {
		t.Fatalf("newMCPServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Run(ctx, serverTransport)
	}()

	client := mcp.NewClient(&mcp.Implementation{Name: "binlogviz-e2e-test", Version: "1.0.0"}, nil)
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

func loadCompiledSchema(t *testing.T, name string) *jsonschema.Schema {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "docs", "schema", name+".json"))
	if err != nil {
		t.Fatalf("read schema %s: %v", name, err)
	}
	sch, err := compileDraft202012(raw)
	if err != nil {
		t.Fatalf("compile schema %s: %v", name, err)
	}
	return sch
}

func assertToolMatchesSchema(t *testing.T, res *mcp.CallToolResult, schemaName string) string {
	t.Helper()
	if res.IsError {
		t.Fatalf("%s returned error: %+v", schemaName, res.Content)
	}
	if len(res.Content) == 0 {
		t.Fatalf("%s returned empty content", schemaName)
	}
	tc, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("%s content[0] is %T, want *mcp.TextContent", schemaName, res.Content[0])
	}
	sch := loadCompiledSchema(t, schemaName)
	if err := validateDraft202012(sch, tc.Text); err != nil {
		t.Fatalf("%s Content[0] failed docs/schema/%s.json: %v\n%s", schemaName, schemaName, err, tc.Text)
	}
	if res.StructuredContent == nil {
		t.Fatalf("%s missing StructuredContent", schemaName)
	}
	structuredBytes, err := json.Marshal(res.StructuredContent)
	if err != nil {
		t.Fatalf("%s marshal StructuredContent: %v", schemaName, err)
	}
	if err := validateDraft202012(sch, string(structuredBytes)); err != nil {
		t.Fatalf("%s StructuredContent failed docs/schema/%s.json: %v\n%s", schemaName, schemaName, err, string(structuredBytes))
	}
	return tc.Text
}

func decodeMCPError(t *testing.T, res *mcp.CallToolResult) (kind string, code int, reason string, message string) {
	t.Helper()
	if !res.IsError {
		t.Fatalf("expected IsError=true, got %+v", res)
	}
	tc := res.Content[0].(*mcp.TextContent)
	var env struct {
		Error struct {
			Kind    string         `json:"kind"`
			Code    int            `json:"code"`
			Message string         `json:"message"`
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(tc.Text), &env); err != nil {
		t.Fatalf("invalid error JSON: %v\n%s", err, tc.Text)
	}
	reason, _ = env.Error.Details["reason"].(string)
	return env.Error.Kind, env.Error.Code, reason, env.Error.Message
}

func TestMCPCLIFlagsAndListTools(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	t.Run("missing allow-dir exits 3 immediately", func(t *testing.T) {
		code, stdout, stderr := runRoot(t, "mcp")
		if code != 3 || stdout != "" || !strings.Contains(stderr, "--allow-dir") {
			t.Fatalf("exit=%d stdout=%q stderr=%q, want exit 3 mentioning --allow-dir", code, stdout, stderr)
		}
	})

	t.Run("list-tools prints valid JSON catalog and active policy", func(t *testing.T) {
		dir := t.TempDir()
		code, stdout, stderr := runRoot(t, "mcp", "--allow-dir", dir, "--list-tools")
		if code != 0 || stderr != "" {
			t.Fatalf("exit=%d stderr=%q\n%s", code, stderr, stdout)
		}
		var doc mcpserver.CatalogDocument
		if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
			t.Fatalf("invalid catalog JSON: %v\n%s", err, stdout)
		}
		if doc.Server.Name != "binlogviz" || doc.Server.Transport != "stdio" {
			t.Fatalf("unexpected server info: %+v", doc.Server)
		}
		if len(doc.Tools) != 8 {
			t.Fatalf("got %d tools, want 8", len(doc.Tools))
		}
		if doc.Policy.AllowRemote || doc.Policy.AllowAnyPath || doc.Policy.MaxOutputBytes != mcpserver.DefaultMaxOutputBytes || doc.Policy.MaxConcurrent != mcpserver.DefaultMaxConcurrent {
			t.Fatalf("unexpected default policy: %+v", doc.Policy)
		}
	})

	t.Run("invalid numeric limits exit 3", func(t *testing.T) {
		dir := t.TempDir()
		if code, _, _ := runRoot(t, "mcp", "--allow-dir", dir, "--max-output-bytes", "0", "--list-tools"); code != 3 {
			t.Fatalf("max-output-bytes=0 exit=%d, want 3", code)
		}
		if code, _, _ := runRoot(t, "mcp", "--allow-dir", dir, "--max-concurrent", "0", "--list-tools"); code != 3 {
			t.Fatalf("max-concurrent=0 exit=%d, want 3", code)
		}
	})

	t.Run("zh-CN help is localized", func(t *testing.T) {
		code, stdout, stderr := runRoot(t, "--lang", "zh-CN", "mcp", "--help")
		if code != 0 || !strings.Contains(stdout, "白名单") {
			t.Fatalf("zh-CN mcp --help exit=%d stderr=%q\n%s", code, stderr, stdout)
		}
	})
}

type mcpFixtureSandbox struct {
	root            string
	binlogDir       string
	gzDir           string
	snapDir         string
	localBinlog     string
	fullFlashPath   string
	minImagePath    string
	reportAPath     string
	reportBPath     string
	reducedPath     string
	validPlanPath   string
	invalidPlanPath string
}

func prepareMCPFixtureSandbox(t *testing.T) mcpFixtureSandbox {
	t.Helper()
	sandbox := t.TempDir()
	binlogDir := filepath.Join(sandbox, "binlogs")
	gzDir := filepath.Join(sandbox, "gzlogs")
	snapDir := filepath.Join(sandbox, "snapshots")
	for _, dir := range []string{binlogDir, gzDir, snapDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	minimalBytes := mustReadFixtureBytes(t, "minimal.binlog")
	localBinlog := filepath.Join(binlogDir, "mysql-bin.000001")
	mcpWriteFile(t, localBinlog, minimalBytes)
	writeGzipFile(t, filepath.Join(gzDir, "mysql-bin.000001.gz"), minimalBytes)

	fullFlashPath := filepath.Join(sandbox, "full-flash.binlog")
	mcpWriteFile(t, fullFlashPath, mustReadFixtureBytes(t, "mysql-8.0.46-flashback-full.binlog"))
	minImagePath := filepath.Join(sandbox, "min-image.binlog")
	mcpWriteFile(t, minImagePath, mustReadFixtureBytes(t, "mysql-8.0.46-flashback-minimal-image.binlog"))

	reportAPath := filepath.Join(sandbox, "report-a.json")
	reportBPath := filepath.Join(sandbox, "report-b.json")
	for _, item := range []struct {
		snap string
		out  string
	}{
		{"snap-a", reportAPath},
		{"snap-b", reportBPath},
	} {
		code, stdout, stderr := runRoot(t, "analyze", localBinlog, "--format", "json", "-q",
			"--workload-id", "orders-prod", "--snapshot-name", item.snap, "--snapshot-dir", snapDir)
		if code != 0 {
			t.Fatalf("seed %s exit %d: %s\n%s", item.snap, code, stderr, stdout)
		}
		mcpWriteFile(t, item.out, []byte(stdout))
	}

	code, reducedJSON, stderr := runRoot(t, "analyze", localBinlog, "--format", "json", "-q", "--diagnostics", "summary")
	if code != 0 {
		t.Fatalf("seed reduced exit %d: %s", code, stderr)
	}
	reducedPath := filepath.Join(sandbox, "reduced.json")
	mcpWriteFile(t, reducedPath, []byte(reducedJSON))
	mcpWriteFile(t, filepath.Join(snapDir, "snap-reduced.json"), []byte(reducedJSON))

	validPlanPath := filepath.Join(sandbox, "valid-plan.yaml")
	mcpWriteFile(t, validPlanPath, []byte(exampleIncidentPlan))
	invalidPlanPath := filepath.Join(sandbox, "invalid-plan.yaml")
	mcpWriteFile(t, invalidPlanPath, []byte("version: 99\nworkflow:\n  name: bad\n"))

	return mcpFixtureSandbox{
		root:            sandbox,
		binlogDir:       binlogDir,
		gzDir:           gzDir,
		snapDir:         snapDir,
		localBinlog:     localBinlog,
		fullFlashPath:   fullFlashPath,
		minImagePath:    minImagePath,
		reportAPath:     reportAPath,
		reportBPath:     reportBPath,
		reducedPath:     reducedPath,
		validPlanPath:   validPlanPath,
		invalidPlanPath: invalidPlanPath,
	}
}

func mustReadFixtureBytes(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(mustFixturePath(t, name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func mcpWriteFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func callMCPTool(t *testing.T, session *mcp.ClientSession, name string, args map[string]any) *mcp.CallToolResult {
	t.Helper()
	res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      name,
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("CallTool %s: %v", name, err)
	}
	return res
}

func TestMCPAll8ToolsEndToEndAndSchemas(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	fx := prepareMCPFixtureSandbox(t)
	session := connectRealMCPServer(t, &mcpOptions{
		allowDirs:      []string{fx.root},
		snapshotDir:    fx.snapDir,
		maxOutputBytes: mcpserver.DefaultMaxOutputBytes,
		maxConcurrent:  2,
	})

	t.Run("1 analyze_binlog", func(t *testing.T) { verifyMCPAnalyzeBinlog(t, session, fx) })
	t.Run("2 compare_reports", func(t *testing.T) { verifyMCPCompareReports(t, session, fx) })
	t.Run("3 trend_snapshots", func(t *testing.T) { verifyMCPTrendSnapshots(t, session) })
	t.Run("4 plan_flashback", func(t *testing.T) { verifyMCPPlanFlashback(t, session, fx) })
	t.Run("5 plan_redo", func(t *testing.T) { verifyMCPPlanRedo(t, session, fx) })
	t.Run("6 list_snapshots", func(t *testing.T) { verifyMCPListSnapshots(t, session) })
	t.Run("7 show_snapshot", func(t *testing.T) { verifyMCPShowSnapshot(t, session) })
	t.Run("8 describe_workflow", func(t *testing.T) { verifyMCPDescribeWorkflow(t, session, fx) })
}

func verifyMCPAnalyzeBinlog(t *testing.T, session *mcp.ClientSession, fx mcpFixtureSandbox) {
	res := callMCPTool(t, session, "analyze_binlog", map[string]any{"paths": []string{fx.localBinlog}, "tz": "Asia/Shanghai"})
	text := assertToolMatchesSchema(t, res, "analyze")
	if !strings.Contains(text, `"diagnostics_mode": "summary"`) || !strings.Contains(text, "+08:00") {
		t.Fatalf("expected summary diagnostics and +08:00 timestamps:\n%s", text)
	}
	if tzFlag != "" {
		t.Fatalf("global tzFlag was mutated to %q", tzFlag)
	}
	assertToolMatchesSchema(t, callMCPTool(t, session, "analyze_binlog", map[string]any{
		"from_dir": fx.gzDir,
		"prefix":   "mysql-bin.",
	}), "analyze")
	assertToolMatchesSchema(t, callMCPTool(t, session, "analyze_binlog", map[string]any{
		"paths":     []string{fx.localBinlog},
		"show_rows": true,
		"dml":       []string{"insert"},
	}), "analyze")
}

func verifyMCPCompareReports(t *testing.T, session *mcp.ClientSession, fx mcpFixtureSandbox) {
	assertToolMatchesSchema(t, callMCPTool(t, session, "compare_reports", map[string]any{
		"current_snapshot":  "snap-b",
		"baseline_snapshot": "snap-a",
	}), "compare")
	assertToolMatchesSchema(t, callMCPTool(t, session, "compare_reports", map[string]any{
		"current_report_path":  fx.reportBPath,
		"baseline_report_path": fx.reportAPath,
	}), "compare")
	resReduced := callMCPTool(t, session, "compare_reports", map[string]any{
		"current_report_path":  fx.reducedPath,
		"baseline_report_path": fx.reportAPath,
	})
	kind, _, reason, _ := decodeMCPError(t, resReduced)
	if kind != "unsupported" || reason != "reduced_diagnostics" {
		t.Fatalf("got kind=%s reason=%s, want unsupported/reduced_diagnostics", kind, reason)
	}
}

func verifyMCPTrendSnapshots(t *testing.T, session *mcp.ClientSession) {
	text := assertToolMatchesSchema(t, callMCPTool(t, session, "trend_snapshots", map[string]any{
		"snapshots":         []string{"snap-a", "snap-b"},
		"baseline_snapshot": "snap-a",
		"order":             "time",
		"top_tables":        5,
		"tz":                "Asia/Shanghai",
	}), "trend")
	if !strings.Contains(text, "+08:00") {
		t.Fatalf("expected trend timestamps in Asia/Shanghai:\n%s", text)
	}
	assertToolMatchesSchema(t, callMCPTool(t, session, "trend_snapshots", map[string]any{
		"from_snapshots": "snap-[ab]",
	}), "trend")
}

func verifyMCPPlanFlashback(t *testing.T, session *mcp.ClientSession, fx mcpFixtureSandbox) {
	res := callMCPTool(t, session, "plan_flashback", map[string]any{
		"paths":    []string{fx.fullFlashPath},
		"conflict": "guard",
	})
	text := assertToolMatchesSchema(t, res, "flashback-plan")
	if !strings.Contains(text, `"plan_version": 3`) || !strings.Contains(text, `"would_refuse": false`) {
		t.Fatalf("unexpected flashback plan:\n%s", text)
	}
	if len(res.Content) < 2 {
		t.Fatalf("expected suggested CLI command in Content[1], got %d blocks", len(res.Content))
	}
	hint := res.Content[1].(*mcp.TextContent).Text
	if !strings.Contains(hint, "binlogviz flashback") || !strings.Contains(hint, "--conflict guard") {
		t.Fatalf("unexpected suggested flashback command:\n%s", hint)
	}
	refText := assertToolMatchesSchema(t, callMCPTool(t, session, "plan_flashback", map[string]any{
		"paths": []string{fx.minImagePath},
	}), "flashback-plan")
	if !strings.Contains(refText, `"would_refuse": true`) || !strings.Contains(refText, `"row_image"`) {
		t.Fatalf("expected row_image refusal plan:\n%s", refText)
	}
	offText := assertToolMatchesSchema(t, callMCPTool(t, session, "plan_flashback", map[string]any{
		"paths":       []string{fx.fullFlashPath},
		"sql_context": "off",
	}), "flashback-plan")
	if !strings.Contains(offText, `"sql_context_off"`) {
		t.Fatalf("expected sql_context_off refusal plan:\n%s", offText)
	}
}

func verifyMCPPlanRedo(t *testing.T, session *mcp.ClientSession, fx mcpFixtureSandbox) {
	res := callMCPTool(t, session, "plan_redo", map[string]any{"paths": []string{fx.fullFlashPath}})
	text := assertToolMatchesSchema(t, res, "redo-plan")
	if !strings.Contains(text, `"plan_version": 1`) || !strings.Contains(text, `"would_refuse": false`) {
		t.Fatalf("unexpected redo plan:\n%s", text)
	}
	if len(res.Content) < 2 || !strings.Contains(res.Content[1].(*mcp.TextContent).Text, "binlogviz redo") {
		t.Fatalf("missing suggested redo CLI command: %+v", res.Content)
	}
}

func verifyMCPListSnapshots(t *testing.T, session *mcp.ClientSession) {
	text := assertToolMatchesSchema(t, callMCPTool(t, session, "list_snapshots", map[string]any{}), "snapshot-list")
	if !strings.Contains(text, `"snap-a"`) || !strings.Contains(text, `"diagnostics_mode": "summary"`) {
		t.Fatalf("expected snap-a and reduced diagnostics_mode:\n%s", text)
	}
}

func verifyMCPShowSnapshot(t *testing.T, session *mcp.ClientSession) {
	assertToolMatchesSchema(t, callMCPTool(t, session, "show_snapshot", map[string]any{"name": "snap-a"}), "snapshot-show")
	resBad := callMCPTool(t, session, "show_snapshot", map[string]any{"name": "../evil"})
	if kind, _, _, _ := decodeMCPError(t, resBad); kind != "usage" {
		t.Fatalf("invalid snapshot name kind=%s, want usage", kind)
	}
}

func verifyMCPDescribeWorkflow(t *testing.T, session *mcp.ClientSession, fx mcpFixtureSandbox) {
	assertToolMatchesSchema(t, callMCPTool(t, session, "describe_workflow", map[string]any{"plan_path": fx.validPlanPath}), "workflow-describe")
	invText := assertToolMatchesSchema(t, callMCPTool(t, session, "describe_workflow", map[string]any{"plan_path": fx.invalidPlanPath}), "workflow-describe")
	if !strings.Contains(invText, `"valid": false`) {
		t.Fatalf("expected valid:false failure document:\n%s", invText)
	}
}

func TestMCPSecurityRemoteAndConcurrencyE2E(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	outer := t.TempDir()
	allowed := filepath.Join(outer, "allowed")
	if err := os.MkdirAll(allowed, 0o755); err != nil {
		t.Fatal(err)
	}
	minimalBytes, err := os.ReadFile(mustFixturePath(t, "minimal.binlog"))
	if err != nil {
		t.Fatal(err)
	}
	insideFile := filepath.Join(allowed, "mysql-bin.000001")
	outsideFile := filepath.Join(outer, "secret.binlog")
	if err := os.WriteFile(insideFile, minimalBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outsideFile, minimalBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(allowed, "escape.binlog")
	if err := os.Symlink(outsideFile, escapeLink); err != nil {
		t.Fatal(err)
	}

	session := connectRealMCPServer(t, &mcpOptions{
		allowDirs:      []string{allowed},
		maxOutputBytes: mcpserver.DefaultMaxOutputBytes,
		maxConcurrent:  2,
	})

	for name, args := range map[string]map[string]any{
		"traversal": {"paths": []string{filepath.Join(allowed, "..", "secret.binlog")}},
		"symlink":   {"paths": []string{escapeLink}},
	} {
		res, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: "analyze_binlog", Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		if kind, _, reason, _ := decodeMCPError(t, res); kind != "refused" || reason != "path_not_allowed" {
			t.Fatalf("%s: got kind=%s reason=%s, want refused/path_not_allowed", name, kind, reason)
		}
	}

	for _, stdinPath := range []string{"-", "/dev/stdin"} {
		res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name:      "analyze_binlog",
			Arguments: map[string]any{"paths": []string{stdinPath}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if kind, _, _, _ := decodeMCPError(t, res); kind != "refused" {
			t.Fatalf("%q: got kind=%s, want refused", stdinPath, kind)
		}
	}

	// Small output limit triggers mcp_output_limit on real analyze output.
	tinySession := connectRealMCPServer(t, &mcpOptions{
		allowDirs:      []string{allowed},
		maxOutputBytes: 128,
		maxConcurrent:  2,
	})
	resTiny, err := tinySession.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "analyze_binlog",
		Arguments: map[string]any{"paths": []string{insideFile}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if kind, code, reason, _ := decodeMCPError(t, resTiny); kind != "resource" || code != 10 || reason != "mcp_output_limit" {
		t.Fatalf("tiny cap: got kind=%s code=%d reason=%s, want resource/10/mcp_output_limit", kind, code, reason)
	}

	// Opt-in --allow-remote reads password exclusively from BINLOGVIZ_MYSQL_PASSWORD.
	t.Setenv("BINLOGVIZ_MYSQL_PASSWORD", "env-only-password")
	origOpen := remoteOpenSource
	t.Cleanup(func() { remoteOpenSource = origOpen })
	var capturedPassword string
	remoteOpenSource = func(_ context.Context, cfg remote.Config) (remoteSource, error) {
		capturedPassword = cfg.Password
		return newFakeRemoteSourceFromFile(t, insideFile, "mysql-bin.000001"), nil
	}
	remoteSession := connectRealMCPServer(t, &mcpOptions{
		allowDirs:      []string{allowed},
		allowRemote:    true,
		maxOutputBytes: mcpserver.DefaultMaxOutputBytes,
		maxConcurrent:  2,
	})
	resRemote, err := remoteSession.CallTool(context.Background(), &mcp.CallToolParams{
		Name: "analyze_binlog",
		Arguments: map[string]any{
			"remote": map[string]any{"host": "127.0.0.1", "user": "repl"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	assertToolMatchesSchema(t, resRemote, "analyze")
	if capturedPassword != "env-only-password" {
		t.Fatalf("remote password = %q, want env-only-password", capturedPassword)
	}

	// Concurrent real analyze_binlog calls under -race must succeed without data races.
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
				Name:      "analyze_binlog",
				Arguments: map[string]any{"paths": []string{insideFile}},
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
		t.Fatalf("concurrent real analyze_binlog failed: %v", err)
	}
}

func writeGzipFile(t *testing.T, dst string, data []byte) {
	t.Helper()
	f, err := os.Create(dst)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	if _, err := gz.Write(data); err != nil {
		_ = gz.Close()
		_ = f.Close()
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func newFakeRemoteSourceFromFile(t *testing.T, path, name string) remoteSource {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	frames := splitRawBinlogFrames(t, raw)
	return &mcpFakeRemoteSource{
		frames:   frames,
		manifest: []remote.LogFile{{Name: name, Size: int64(len(raw))}},
	}
}

type mcpFakeRemoteSource struct {
	frames   [][]byte
	idx      int
	manifest []remote.LogFile
}

func (f *mcpFakeRemoteSource) Next(_ context.Context) ([]byte, error) {
	if f.idx >= len(f.frames) {
		return nil, io.EOF
	}
	frame := f.frames[f.idx]
	f.idx++
	return frame, nil
}

func (f *mcpFakeRemoteSource) Manifest() []remote.LogFile { return f.manifest }
func (f *mcpFakeRemoteSource) Close()                     {}

func splitRawBinlogFrames(t *testing.T, raw []byte) [][]byte {
	t.Helper()
	if len(raw) < 4 {
		t.Fatal("binlog too short")
	}
	var frames [][]byte
	for off := 4; off+19 <= len(raw); {
		size := int(uint32(raw[off+9]) | uint32(raw[off+10])<<8 | uint32(raw[off+11])<<16 | uint32(raw[off+12])<<24)
		if size < 19 || off+size > len(raw) {
			t.Fatalf("invalid event size %d at offset %d", size, off)
		}
		frame := append([]byte(nil), raw[off:off+size]...)
		frames = append(frames, frame)
		off += size
	}
	return frames
}
