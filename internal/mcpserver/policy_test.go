package mcpserver

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/clierr"
)

func TestNewPolicyValidation(t *testing.T) {
	t.Run("requires allow-dir or allow-any-path", func(t *testing.T) {
		_, err := NewPolicy(PolicyConfig{})
		if err == nil {
			t.Fatal("expected usage error")
		}
		kind, _ := clierr.Of(err)
		if kind != clierr.KindUsage {
			t.Fatalf("kind = %s, want usage (%v)", kind, err)
		}
	})

	t.Run("rejects empty allow-dir entry", func(t *testing.T) {
		_, err := NewPolicy(PolicyConfig{AllowDirs: []string{"  "}})
		kind, _ := clierr.Of(err)
		if kind != clierr.KindUsage {
			t.Fatalf("kind = %s, want usage (%v)", kind, err)
		}
	})

	t.Run("rejects missing or non-directory allow-dir", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "does-not-exist")
		_, err := NewPolicy(PolicyConfig{AllowDirs: []string{missing}})
		if kind, _ := clierr.Of(err); kind != clierr.KindInput {
			t.Fatalf("missing dir kind = %s, want input (%v)", kind, err)
		}

		file := filepath.Join(t.TempDir(), "regular.binlog")
		if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		_, err = NewPolicy(PolicyConfig{AllowDirs: []string{file}})
		if kind, _ := clierr.Of(err); kind != clierr.KindInput {
			t.Fatalf("file as allow-dir kind = %s, want input (%v)", kind, err)
		}
	})

	t.Run("rejects negative resource limits", func(t *testing.T) {
		dir := t.TempDir()
		if _, err := NewPolicy(PolicyConfig{AllowDirs: []string{dir}, MaxOutputBytes: -1}); err == nil {
			t.Fatal("expected error for negative max output bytes")
		}
		if _, err := NewPolicy(PolicyConfig{AllowDirs: []string{dir}, MaxConcurrent: -1}); err == nil {
			t.Fatal("expected error for negative max concurrent")
		}
	})
}

func TestPolicyPathContainmentAndSymlinks(t *testing.T) {
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	sibling := filepath.Join(base, "allowed-sibling")
	outside := filepath.Join(base, "outside")
	for _, d := range []string{allowed, sibling, outside} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	insideFile := filepath.Join(allowed, "mysql-bin.000001")
	siblingFile := filepath.Join(sibling, "mysql-bin.000001")
	outsideFile := filepath.Join(outside, "secret.binlog")
	for _, f := range []string{insideFile, siblingFile, outsideFile} {
		if err := os.WriteFile(f, []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	insideLink := filepath.Join(allowed, "good-link.binlog")
	if err := os.Symlink(insideFile, insideLink); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(allowed, "escape-link.binlog")
	if err := os.Symlink(outsideFile, escapeLink); err != nil {
		t.Fatal(err)
	}
	danglingEscape := filepath.Join(allowed, "dangling-escape.binlog")
	if err := os.Symlink(filepath.Join(outside, "missing.binlog"), danglingEscape); err != nil {
		t.Fatal(err)
	}

	policy, err := NewPolicy(PolicyConfig{AllowDirs: []string{allowed}})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := policy.CheckFile(insideFile); err != nil {
		t.Fatalf("inside file rejected: %v", err)
	}
	if _, err := policy.CheckFile(insideLink); err != nil {
		t.Fatalf("in-dir symlink rejected: %v", err)
	}

	for name, candidate := range map[string]string{
		"parent traversal": filepath.Join(allowed, "..", "outside", "secret.binlog"),
		"sibling prefix":   siblingFile,
		"outside file":     outsideFile,
		"symlink escape":   escapeLink,
		"dangling escape":  danglingEscape,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := policy.CheckFile(candidate)
			if err == nil {
				t.Fatalf("expected %s (%s) to be refused", name, candidate)
			}
			kind, details := clierr.Of(err)
			if kind != clierr.KindRefused || details["reason"] != "path_not_allowed" {
				t.Fatalf("got kind=%s details=%v (%v), want refused/path_not_allowed", kind, details, err)
			}
		})
	}
}

func TestPolicyRejectsStdinEvenWithAllowAnyPath(t *testing.T) {
	policy, err := NewPolicy(PolicyConfig{AllowAnyPath: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"-", "/dev/stdin", "/dev/fd/0", "/proc/self/fd/0"} {
		_, err := policy.CheckFile(path)
		if err == nil {
			t.Fatalf("expected %q to be refused", path)
		}
		kind, details := clierr.Of(err)
		if kind != clierr.KindRefused || details["reason"] != "stdin_not_allowed" {
			t.Fatalf("%q: got kind=%s details=%v, want refused/stdin_not_allowed", path, kind, details)
		}
	}
}

func TestPolicySnapshotIsolationAndSymlinkEscape(t *testing.T) {
	base := t.TempDir()
	allowDir := filepath.Join(base, "binlogs")
	snapDir := filepath.Join(base, "snaps")
	outside := filepath.Join(base, "outside")
	for _, d := range []string{allowDir, snapDir, outside} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	secret := filepath.Join(outside, "stolen.json")
	if err := os.WriteFile(secret, []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(snapDir, "escape.json")); err != nil {
		t.Fatal(err)
	}

	policy, err := NewPolicy(PolicyConfig{AllowDirs: []string{allowDir}, SnapshotDir: snapDir})
	if err != nil {
		t.Fatal(err)
	}
	gotDir, err := policy.ResolveSnapshotDir("")
	if err != nil {
		t.Fatalf("ResolveSnapshotDir: %v", err)
	}
	if gotDir != snapDir {
		t.Fatalf("ResolveSnapshotDir = %q, want %q", gotDir, snapDir)
	}
	if err := policy.CheckSnapshotFile(gotDir, "escape"); err == nil {
		t.Fatal("expected symlinked snapshot outside sandbox to be refused")
	} else if kind, details := clierr.Of(err); kind != clierr.KindRefused || details["reason"] != "path_not_allowed" {
		t.Fatalf("got kind=%s details=%v, want refused/path_not_allowed", kind, details)
	}

	// Without --snapshot-dir, default ~/.binlogviz/snapshots outside --allow-dir must be refused.
	strictPolicy, err := NewPolicy(PolicyConfig{AllowDirs: []string{allowDir}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := strictPolicy.ResolveSnapshotDir(""); err == nil {
		t.Fatal("expected default snapshot dir outside --allow-dir to be refused")
	} else if kind, details := clierr.Of(err); kind != clierr.KindRefused || details["reason"] != "path_not_allowed" {
		t.Fatalf("got kind=%s details=%v, want refused/path_not_allowed", kind, details)
	}
}

func TestPolicyRemoteOutputLimitConcurrencyAndRedaction(t *testing.T) {
	dir := t.TempDir()
	policy, err := NewPolicy(PolicyConfig{
		AllowDirs:      []string{dir},
		AllowRemote:    false,
		MaxOutputBytes: 64,
		MaxConcurrent:  1,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := policy.CheckRemote(); err == nil {
		t.Fatal("expected remote_disabled")
	} else if kind, details := clierr.Of(err); kind != clierr.KindRefused || details["reason"] != "remote_disabled" {
		t.Fatalf("got kind=%s details=%v, want refused/remote_disabled", kind, details)
	}

	if err := policy.CheckOutputBytes(65); err == nil {
		t.Fatal("expected mcp_output_limit")
	} else if kind, details := clierr.Of(err); kind != clierr.KindResource || details["reason"] != "mcp_output_limit" {
		t.Fatalf("got kind=%s details=%v, want resource/mcp_output_limit", kind, details)
	}

	release, err := policy.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := policy.Acquire(ctx); err == nil {
		t.Fatal("expected second concurrent acquire to block until timeout")
	}
	release()

	t.Setenv("BINLOGVIZ_MYSQL_PASSWORD", "top-secret-pw-123")
	rawErr := clierr.Errorf(clierr.KindInput, "auth failed for top-secret-pw-123 on ALTER USER u IDENTIFIED BY 'sql-secret'")
	encoded := FormatToolError(rawErr)
	if strings.Contains(encoded, "top-secret-pw-123") || strings.Contains(encoded, "sql-secret") {
		t.Fatalf("secret leaked in formatted MCP error: %s", encoded)
	}
	var doc struct {
		Error struct {
			Kind    string `json:"kind"`
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(encoded), &doc); err != nil {
		t.Fatalf("error JSON invalid: %v\n%s", err, encoded)
	}
	if doc.Error.Kind != "input" || doc.Error.Code != 4 {
		t.Fatalf("unexpected error envelope: %+v", doc.Error)
	}
}

func TestBuildCLICommandsNeverEmitPassword(t *testing.T) {
	limit := 15
	startPos := int64(123)
	fbCmd := BuildFlashbackCLICommand(PlanFlashbackInput{
		Paths:         []string{"/data/mysql-bin.000001"},
		IncludeTables: []string{"app.orders"},
		Where:         "status = 'deleted'",
		Conflict:      "guard",
		ConflictLimit: &limit,
		StartPosition: &startPos,
	})
	for _, want := range []string{"binlogviz flashback", "/data/mysql-bin.000001", "--include-table app.orders", "--where 'status = '\\''deleted'\\'''", "--conflict guard", "--conflict-limit 15", "--start-position 123", "> undo.sql"} {
		if !strings.Contains(fbCmd, want) {
			t.Fatalf("flashback command missing %q:\n%s", want, fbCmd)
		}
	}
	if strings.Contains(fbCmd, "--plan") || strings.Contains(fbCmd, "--password") {
		t.Fatalf("flashback command must omit --plan and --password:\n%s", fbCmd)
	}

	redoCmd := BuildRedoCLICommand(PlanRedoInput{
		Remote: &RemoteInput{Host: "10.0.0.5", User: "repl", DefaultsFile: "/data/my.cnf"},
		DML:    []string{"insert", "update"},
	})
	for _, want := range []string{"binlogviz redo", "--host 10.0.0.5", "--user repl", "--defaults-file /data/my.cnf", "--dml insert,update", "> redo.sql"} {
		if !strings.Contains(redoCmd, want) {
			t.Fatalf("redo command missing %q:\n%s", want, redoCmd)
		}
	}
	if strings.Contains(redoCmd, "--password") {
		t.Fatalf("redo command must never include --password:\n%s", redoCmd)
	}
}
