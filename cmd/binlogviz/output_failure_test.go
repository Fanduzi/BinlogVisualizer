package binlogviz

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"binlogviz/internal/clierr"
	"binlogviz/internal/version"
	"binlogviz/internal/workflow"
)

type failOnWrite struct {
	failAt int
	calls  int
	err    error
}

func TestWorkflowOutputFailureStderr(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	oldQuiet, oldFormat := quietFlag, errorFormat
	t.Cleanup(func() { quietFlag, errorFormat = oldQuiet, oldFormat })
	quietFlag, errorFormat = false, ""
	t.Setenv("BINLOGVIZ_ERROR_FORMAT", "")
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "analyze"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "analyze", "week1.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "ledger.jsonl"), 0o700); err != nil {
		t.Fatal(err)
	}
	manifest := workflow.Manifest{
		WorkflowName: "stderr-failure",
		Status:       "success",
		Steps: []workflow.StepRecord{{
			Kind: "analyze", Name: "week1", Status: "success", Execution: "executed", Artifacts: []string{"analyze/week1.json"},
		}},
	}
	stderr := &failOnWrite{failAt: 1, err: errors.New("stderr failed")}
	if err := finalizeWorkflow(dir, &manifest, time.Now(), stderr, nil); err != nil {
		t.Fatalf("stderr failure changed workflow result: %v", err)
	}
	if stderr.calls < 1 {
		t.Fatal("expected a stderr write")
	}
	for _, name := range []string{"manifest.json", "index.html"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Errorf("missing %s: %v", name, err)
		}
	}
}

func (w *failOnWrite) Write(p []byte) (int, error) {
	w.calls++
	if w.calls == w.failAt {
		return 0, w.err
	}
	return len(p), nil
}

func TestVersionOutputFailure(t *testing.T) {
	oldCommit := version.Commit
	version.Commit = "test-commit"
	t.Cleanup(func() { version.Commit = oldCommit })
	t.Setenv("BINLOGVIZ_ERROR_FORMAT", "")
	sentinel := errors.New("output write failed")
	for _, tc := range []struct {
		name   string
		args   []string
		failAt int
	}{
		{"text-logo", []string{"version"}, 1},
		{"text-version", []string{"version"}, 2},
		{"text-commit", []string{"version"}, 3},
		{"json", []string{"version", "--format", "json"}, 1},
		{"root-version", []string{"-v"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := &failOnWrite{failAt: tc.failAt, err: sentinel}
			cmd := NewRootCommand()
			cmd.SetArgs(tc.args)
			cmd.SetOut(out)
			cmd.SetErr(io.Discard)
			err := cmd.Execute()
			if !errors.Is(err, sentinel) {
				t.Errorf("got error %v, want output failure %v (writes=%d)", err, sentinel, out.calls)
			}
			if kind, _ := ErrorKind(err); kind != clierr.KindOutput {
				t.Errorf("error kind = %q, want %q", kind, clierr.KindOutput)
			}
		})
	}
}
