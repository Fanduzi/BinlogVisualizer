package binlogviz

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"binlogviz/internal/guard"
)

func procedureCall(sql string) string {
	const marker = "CALL binlogviz.binlogviz_fb_end_"
	i := strings.LastIndex(sql, marker)
	if i < 0 {
		return ""
	}
	rest := sql[i+len("CALL "):]
	end := strings.Index(rest, "()")
	if end < 0 {
		return ""
	}
	return rest[:end]
}

func writeVerifyFixture(t *testing.T) string {
	t.Helper()
	var b strings.Builder
	g := guard.New(nil)
	if err := g.Write(&b, func(emit func(guard.Piece) error) error {
		return emit(guard.Piece{Kind: guard.PieceStmt, Text: "DO 0"})
	}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "flashback.sql")
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestFlashbackVerifyHelpUsage(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	code, stdout, stderr := runRoot(t, "flashback", "verify", "--help")
	out := stdout + stderr
	if code != 0 {
		t.Fatalf("exit %d\n%s", code, out)
	}
	const usage = "Usage:\n  binlogviz flashback verify <file>"
	if !strings.Contains(out, usage) || strings.Contains(out, "flashback flashback") {
		t.Fatalf("verify help usage:\n%s", out)
	}
	if !strings.Contains(out, "ALTER ROUTINE") {
		t.Fatalf("verify help omits ALTER ROUTINE:\n%s", out)
	}
}

func TestSubcommandHelpUsageMatchesCommandPath(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	root := NewRootCommand()
	var walk func(*cobra.Command)
	walk = func(c *cobra.Command) {
		for _, child := range c.Commands() {
			if !child.IsAvailableCommand() {
				continue
			}
			path := child.CommandPath()
			var buf strings.Builder
			child.SetOut(&buf)
			child.SetErr(&buf)
			if err := child.Help(); err != nil {
				t.Fatalf("%s help: %v", path, err)
			}
			help := buf.String()
			if !strings.Contains(help, "Usage:\n  "+path+" ") && !strings.Contains(help, "Usage:\n  "+path+"\n") {
				t.Errorf("%s help usage is not %q:\n%s", path, path, help)
			}
			if parent := child.Parent(); parent != nil {
				dup := parent.Name() + " " + parent.Name()
				if strings.Contains(help, dup) {
					t.Errorf("%s help repeats %q:\n%s", path, dup, help)
				}
			}
			walk(child)
		}
	}
	walk(root)
}

func TestFlashbackHelpListsAlterRoutine(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	code, stdout, stderr := runRoot(t, "flashback", "--help")
	out := stdout + stderr
	if code != 0 || !strings.Contains(out, "ALTER ROUTINE") {
		t.Fatalf("flashback help exit %d, ALTER ROUTINE missing:\n%s", code, out)
	}
}

func TestFlashbackVerifyJSONAndRefusals(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := writeVerifyFixture(t)
	code, stdout, stderr := runRoot(t, "--error-format", "json", "flashback", "verify", path, "--format", "json")
	if code != 0 || !strings.HasPrefix(strings.TrimSpace(stdout), "{\n  \"schema_version\": 1") || !strings.Contains(stdout, `"command": "flashback verify"`) || !strings.Contains(stdout, `"ok": true`) {
		t.Fatalf("json exit %d\nstdout %s\nstderr %s", code, stdout, stderr)
	}
	code, stdout, stderr = runRoot(t, "flashback", "verify", path)
	if code != 0 || !strings.Contains(stdout, "SET @binlogviz_want = 1;") || strings.Contains(stdout, "has no commit trailer") {
		t.Fatalf("sql exit %d\n%s\n%s", code, stdout, stderr)
	}

	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	edited := strings.Replace(string(body), "DO 0", "DO 1", 1)
	bad := filepath.Join(t.TempDir(), "edited.sql")
	if err := os.WriteFile(bad, []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr = runRoot(t, "--error-format", "json", "flashback", "verify", bad)
	if code != 6 || stdout != "" || !strings.Contains(stderr, `"reason":"digest_mismatch"`) {
		t.Fatalf("edited exit %d\nstdout %q\nstderr %s", code, stdout, stderr)
	}
	cut := filepath.Join(t.TempDir(), "cut.sql")
	if err := os.WriteFile(cut, body[:len(body)/2], 0o644); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr = runRoot(t, "--error-format", "json", "flashback", "verify", cut)
	if code != 6 || stdout != "" || !strings.Contains(stderr, `"reason":"truncated"`) && !strings.Contains(stderr, `"reason":"missing_trailer"`) {
		t.Fatalf("cut exit %d\nstdout %q\nstderr %s", code, stdout, stderr)
	}
	empty := filepath.Join(t.TempDir(), "empty.sql")
	if err := os.WriteFile(empty, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	code, stdout, _ = runRoot(t, "--error-format", "json", "flashback", "verify", empty)
	if code != 5 || stdout != "" {
		t.Fatalf("empty exit %d stdout %q", code, stdout)
	}
	code, stdout, _ = runRoot(t, "flashback", "verify", filepath.Join(t.TempDir(), "missing.sql"))
	if code != 4 || stdout != "" {
		t.Fatalf("missing exit %d stdout %q", code, stdout)
	}
	code, stdout, _ = runRoot(t, "flashback", "verify", path, "--format", "yaml")
	if code != 3 || stdout != "" {
		t.Fatalf("format exit %d stdout %q", code, stdout)
	}
}

func TestFlashbackVerifyMatchesGeneratedScript(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := mustFixturePath(t, "mysql-8.0.46-flashback-full.binlog")
	stdout, stderr, err := executeFlashbackLikeMain(t, path)
	if err != nil {
		t.Fatalf("flashback: %v\n%s", err, stderr)
	}
	script := filepath.Join(t.TempDir(), "flashback.sql")
	if err := os.WriteFile(script, []byte(stdout), 0o644); err != nil {
		t.Fatal(err)
	}
	code, out, errOut := runRoot(t, "flashback", "verify", script)
	if code != 0 || strings.Contains(out, "has no commit trailer") || !strings.Contains(out, "SET @binlogviz_want = 1;") {
		t.Fatalf("verify exit %d\nstderr %s\nout bytes %d", code, errOut, len(out))
	}
	fileCall := procedureCall(stdout)
	applyCall := procedureCall(out)
	if fileCall == "" || applyCall == "" || applyCall == fileCall || !strings.HasPrefix(applyCall, fileCall+"_") {
		t.Fatalf("procedure call file %q apply %q", fileCall, applyCall)
	}
	code, jout, errOut := runRoot(t, "--error-format", "json", "flashback", "verify", script, "--format", "json")
	if code != 0 || !strings.Contains(jout, `"ok": true`) || !strings.Contains(jout, `"statements":`) {
		t.Fatalf("json exit %d\n%s\n%s", code, jout, errOut)
	}

	// Mutating a mode-0 CALL token or dropping a payload semicolon must fail
	// identically in both JSON and SQL verify modes with exit 6 and empty stdout.
	tok := strings.TrimPrefix(fileCall, "binlogviz.binlogviz_fb_end_")
	callLine := "CALL " + fileCall + "();"
	trailerAt := strings.Index(stdout, "-- binlogviz-trailer")
	lastCall := strings.LastIndex(stdout[:trailerAt], callLine)
	if lastCall < 0 || len(tok) != 16 {
		t.Fatalf("missing call line %q in script", callLine)
	}
	badToken := stdout[:lastCall] + "CALL binlogviz.binlogviz_fb_end_0000000000000000();" + stdout[lastCall+len(callLine):]

	lastPayload := strings.LastIndex(stdout[:trailerAt], "SET @binlogviz_sql = ")
	lineEnd := strings.IndexByte(stdout[lastPayload:], '\n')
	if lastPayload < 0 || lineEnd < 0 {
		t.Fatal("missing final payload line")
	}
	origLine := stdout[lastPayload : lastPayload+lineEnd]
	noSemi := stdout[:lastPayload] + strings.TrimSuffix(origLine, ";") + stdout[lastPayload+lineEnd:]

	for _, tc := range []struct {
		name string
		body string
	}{
		{"mismatched_call_token", badToken},
		{"missing_payload_semicolon", noSemi},
	} {
		badPath := filepath.Join(t.TempDir(), tc.name+".sql")
		if err := os.WriteFile(badPath, []byte(tc.body), 0o644); err != nil {
			t.Fatal(err)
		}
		for _, args := range [][]string{
			{"--error-format", "json", "flashback", "verify", badPath, "--format", "json"},
			{"--error-format", "json", "flashback", "verify", badPath},
		} {
			code, out, errOut := runRoot(t, args...)
			if code != 6 || out != "" {
				t.Fatalf("%s (%v): exit=%d stdout_bytes=%d stderr=%s", tc.name, args, code, len(out), errOut)
			}
		}
	}
}

func TestFlashbackVerifyMemoryCeiling(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := writeVerifyFixture(t)
	t.Setenv("BINLOGVIZ_MEMORY_BYTES", "1")
	code, stdout, stderr := runRoot(t, "--error-format", "json", "flashback", "verify", path)
	if code != 10 || stdout != "" || !strings.Contains(stderr, `"kind":"resource"`) || !strings.Contains(stderr, `"reason":"memory_limit"`) || strings.Contains(stderr, `"code":2`) {
		t.Fatalf("exit %d\nstdout %q\nstderr %s", code, stdout, stderr)
	}
	t.Setenv("BINLOGVIZ_MEMORY_BYTES", "abc")
	code, stdout, stderr = runRoot(t, "--error-format", "json", "flashback", "verify", path)
	if code != 3 || stdout != "" || !strings.Contains(stderr, `"kind":"usage"`) || !strings.Contains(stderr, "BINLOGVIZ_MEMORY_BYTES") {
		t.Fatalf("bad ceiling exit %d\nstdout %q\nstderr %s", code, stdout, stderr)
	}
}

func TestFlashbackByteEnvExit(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := mustFixturePath(t, "minimal.binlog")
	for _, name := range []string{"BINLOGVIZ_SPILL_BYTES", "BINLOGVIZ_MEMORY_BYTES"} {
		for _, v := range []string{"abc", "0", "-1", "1MB", ""} {
			t.Run(name+"="+v, func(t *testing.T) {
				t.Setenv(name, v)
				code, stdout, stderr := runRoot(t, "--error-format", "json", "flashback", path)
				if code != 3 || stdout != "" || !strings.Contains(stderr, `"kind":"usage"`) || !strings.Contains(stderr, name) {
					t.Fatalf("exit %d\nstdout %q\nstderr %s", code, stdout, stderr)
				}
			})
		}
	}
}
