package binlogviz

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"binlogviz/internal/mcpserver"
	"binlogviz/internal/remote"
)

func TestMCPSecurityDefaultsFileSchemaEscapeAndZeroStdout(t *testing.T) {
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
	if err := os.WriteFile(insideFile, minimalBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	outsideSchema := filepath.Join(outer, "outside.sql")
	if err := os.WriteFile(outsideSchema, []byte("CREATE TABLE t (id INT PRIMARY KEY);\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	outsidePlan := filepath.Join(outer, "outside.yaml")
	if err := os.WriteFile(outsidePlan, []byte(exampleIncidentPlan), 0o644); err != nil {
		t.Fatal(err)
	}
	outsideCA := filepath.Join(outer, "ca.pem")
	if err := os.WriteFile(outsideCA, []byte("dummy"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Valid binlog.index inside allowed dir works; out-of-bounds schema_file & plan_path are refused.
	indexPath := filepath.Join(allowed, "mysql-bin.index")
	if err := os.WriteFile(indexPath, []byte("./mysql-bin.000001\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// defaults_file inside allowed dir supplies host, user, password; second defaults_file references outside ssl-ca.
	goodDefaults := filepath.Join(allowed, "good.cnf")
	if err := os.WriteFile(goodDefaults, []byte("[client]\nhost=127.0.0.1\nuser=repl\npassword=file-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	badCADefaults := filepath.Join(allowed, "bad-ca.cnf")
	if err := os.WriteFile(badCADefaults, []byte("[client]\nhost=127.0.0.1\nuser=repl\nssl-mode=verify_ca\nssl-ca="+outsideCA+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	outsideDefaults := filepath.Join(outer, "outside.cnf")
	if err := os.WriteFile(outsideDefaults, []byte("[client]\nhost=127.0.0.1\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	origOpen := remoteOpenSource
	t.Cleanup(func() { remoteOpenSource = origOpen })
	var capturedCfg remote.Config
	remoteOpenSource = func(_ context.Context, cfg remote.Config) (remoteSource, error) {
		capturedCfg = cfg
		return newFakeRemoteSourceFromFile(t, insideFile, "mysql-bin.000001"), nil
	}

	session := connectRealMCPServer(t, &mcpOptions{
		allowDirs:      []string{allowed},
		allowRemote:    true,
		maxOutputBytes: mcpserver.DefaultMaxOutputBytes,
		maxConcurrent:  2,
	})

	t.Run("index_file inside allow-dir succeeds with zero stdout pollution", func(t *testing.T) {
		stdout, _, runErr := captureStdoutStderrRun(t, func() error {
			res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
				Name: "analyze_binlog",
				Arguments: map[string]any{
					"from_dir":   allowed,
					"index_file": "mysql-bin.index",
				},
			})
			if err != nil {
				return err
			}
			assertToolMatchesSchema(t, res, "analyze")
			return nil
		})
		if runErr != nil {
			t.Fatal(runErr)
		}
		if stdout != "" {
			t.Fatalf("MCP tool polluted os.Stdout: %q", stdout)
		}
	})

	t.Run("schema_file and plan_path outside allow-dir are refused", func(t *testing.T) {
		resSchema, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name: "analyze_binlog",
			Arguments: map[string]any{
				"paths":       []string{insideFile},
				"schema_file": outsideSchema,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if kind, _, reason, _ := decodeMCPError(t, resSchema); kind != "refused" || reason != "path_not_allowed" {
			t.Fatalf("outside schema_file: got kind=%s reason=%s, want refused/path_not_allowed", kind, reason)
		}

		resPlan, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name:      "describe_workflow",
			Arguments: map[string]any{"plan_path": outsidePlan},
		})
		if err != nil {
			t.Fatal(err)
		}
		if kind, _, reason, _ := decodeMCPError(t, resPlan); kind != "refused" || reason != "path_not_allowed" {
			t.Fatalf("outside plan_path: got kind=%s reason=%s, want refused/path_not_allowed", kind, reason)
		}
	})

	t.Run("defaults_file inside allow-dir supplies password; outside defaults_file or ssl-ca refused", func(t *testing.T) {
		resOK, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name:      "analyze_binlog",
			Arguments: map[string]any{"remote": map[string]any{"defaults_file": goodDefaults}},
		})
		if err != nil {
			t.Fatal(err)
		}
		assertToolMatchesSchema(t, resOK, "analyze")
		if capturedCfg.Password != "file-secret" {
			t.Fatalf("capturedCfg.Password = %q, want file-secret", capturedCfg.Password)
		}

		for name, df := range map[string]string{
			"outside defaults_file": outsideDefaults,
			"outside ssl-ca":        badCADefaults,
		} {
			resBad, err := session.CallTool(context.Background(), &mcp.CallToolParams{
				Name:      "analyze_binlog",
				Arguments: map[string]any{"remote": map[string]any{"defaults_file": df}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if kind, _, reason, _ := decodeMCPError(t, resBad); kind != "refused" || reason != "path_not_allowed" {
				t.Fatalf("%s: got kind=%s reason=%s, want refused/path_not_allowed", name, kind, reason)
			}
		}
	})

	t.Run("plan_redo refusal emits schema-valid redo-plan", func(t *testing.T) {
		minImgBytes, err := os.ReadFile(mustFixturePath(t, "mysql-8.4.11-wide-minimal.binlog"))
		if err != nil {
			t.Fatal(err)
		}
		minImgPath := filepath.Join(allowed, "wide-minimal.binlog")
		if err := os.WriteFile(minImgPath, minImgBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name:      "plan_redo",
			Arguments: map[string]any{"paths": []string{minImgPath}},
		})
		if err != nil {
			t.Fatal(err)
		}
		text := assertToolMatchesSchema(t, res, "redo-plan")
		if !strings.Contains(text, `"would_refuse": true`) || !strings.Contains(text, `"row_image"`) {
			t.Fatalf("expected would_refuse:true row_image redo plan:\n%s", text)
		}
	})
}
