package binlogviz

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"binlogviz/internal/i18n"
)

func TestMain(m *testing.M) {
	if os.Getenv("BINLOGVIZ_SIGNAL_CHILD") == "1" {
		runStdinInterruptChild()
	}
	// Deterministic locale: i18n.Init("") detects LANG/LC_ALL, and command
	// tests pinning English output must not inherit the machine's locale.
	_ = os.Setenv("LANG", "en_US.UTF-8")
	_ = os.Setenv("LC_ALL", "en_US.UTF-8")
	os.Exit(m.Run())
}

func runStdinInterruptChild() {
	_ = i18n.Init("en")
	InstallInterruptHandler()
	cmd := NewRootCommand()
	cmd.SetArgs([]string{"analyze", "-"})
	err := cmd.Execute()
	if err != nil {
		PrintCommandError(os.Stderr, err)
		os.Exit(ExitCode(err))
	}
	os.Exit(0)
}

func TestAnalyzeDashReadsPipedBinlog(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	fixture := mustFixturePath(t, "minimal.binlog")
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	go func() {
		_, _ = w.Write(data)
		_ = w.Close()
	}()
	restoreStdin(t, r)

	stdout, stderr, err := executeAnalyzeLikeMain(t, "-", "--format", "text")
	if err != nil {
		t.Fatalf("analyze -: %v\nstderr=%s", err, stderr)
	}
	for _, want := range []string{"=== Top Threads (by rows) ===", "thread_id", "3"} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("stdin report missing %q\n%s", want, stdout)
		}
	}
	if strings.Contains(stdout, "user@host") {
		t.Fatalf("stdin report invented user@host:\n%s", stdout)
	}
	if strings.Contains(stdout, "binlogviz-stdin-") {
		t.Fatalf("stdin report leaked the temp path:\n%s", stdout)
	}
}

func TestAnalyzeDashOnDevNullIsEmptyNotATerminal(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	devNull, err := os.Open("/dev/null")
	if err != nil {
		t.Fatalf("open /dev/null: %v", err)
	}
	if isTerminal(devNull) {
		t.Fatal("/dev/null must not look like a terminal")
	}
	restoreStdin(t, devNull)

	stdout, stderr, err := executeAnalyzeLikeMain(t, "-")
	if err == nil {
		t.Fatal("expected empty stdin to fail")
	}
	if stdout != "" {
		t.Fatalf("expected empty stdout, got %q", stdout)
	}
	if strings.Contains(err.Error(), "terminal") || !strings.Contains(err.Error(), "stdin has no data") {
		t.Fatalf("error = %v", err)
	}
	if !strings.Contains(stderr, "Error:") || strings.Contains(stderr, "file not found: -") {
		t.Fatalf("stderr = %q", stderr)
	}
}

func TestAnalyzeDashOnTTYIsAClearError(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	tty := openTestTTY(t)
	if !isTerminal(tty) {
		t.Fatal("pty must be a terminal")
	}
	restoreStdin(t, tty)

	stdout, _, err := executeAnalyzeLikeMain(t, "-")
	if err == nil {
		t.Fatal("expected a terminal stdin to fail")
	}
	if stdout != "" {
		t.Fatalf("expected empty stdout, got %q", stdout)
	}
	if !strings.Contains(err.Error(), "stdin is a terminal") {
		t.Fatalf("error = %v", err)
	}
}

func TestAnalyzeDashEmptyPipeIsAClearError(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	_ = w.Close()
	restoreStdin(t, r)

	_, _, err = executeAnalyzeLikeMain(t, "-")
	if err == nil || !strings.Contains(err.Error(), "stdin has no data") {
		t.Fatalf("error = %v", err)
	}
}

func TestAnalyzeReadsNamedPipe(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	fixture := mustFixturePath(t, "minimal.binlog")
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	fifo := filepath.Join(t.TempDir(), "mysql-bin.pipe")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	errCh := make(chan error, 1)
	go func() {
		f, openErr := os.OpenFile(fifo, os.O_WRONLY, 0)
		if openErr != nil {
			errCh <- openErr
			return
		}
		_, writeErr := f.Write(data)
		closeErr := f.Close()
		if writeErr != nil {
			errCh <- writeErr
			return
		}
		errCh <- closeErr
	}()

	stdout, stderr, err := executeAnalyzeLikeMain(t, fifo, "--format", "json")
	if writeErr := <-errCh; writeErr != nil {
		t.Fatalf("fifo write: %v", writeErr)
	}
	if err != nil {
		t.Fatalf("analyze fifo: %v\nstderr=%s", err, stderr)
	}
	if !strings.Contains(stdout, `"threads"`) || !strings.Contains(stdout, `"thread_id": 3`) {
		t.Fatalf("fifo json missing threads:\n%s", stdout)
	}
}

func TestAnalyzeStdinTempRemovedOnSuccessAndBadMagic(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)

	fixture := mustFixturePath(t, "minimal.binlog")
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	feedStdin(t, data)
	if _, _, err := executeAnalyzeLikeMain(t, "-"); err != nil {
		t.Fatalf("analyze -: %v", err)
	}
	if leftovers := stdinTempLeftovers(t, tmp); len(leftovers) != 0 {
		t.Fatalf("success left stdin copies: %v", leftovers)
	}

	feedStdin(t, []byte("not a binlog"))
	if _, _, err := executeAnalyzeLikeMain(t, "-"); err == nil {
		t.Fatal("bad magic must fail")
	}
	if leftovers := stdinTempLeftovers(t, tmp); len(leftovers) != 0 {
		t.Fatalf("error left stdin copies: %v", leftovers)
	}
}

type signalCleanupCase struct {
	name string
	sig  os.Signal
	code int
}

func TestAnalyzeStdinTempRemovedOnSignal(t *testing.T) {
	for _, tc := range stdinCleanupSignals() {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^$")
			cmd.Env = signalChildEnv(tmp)
			stdin, err := cmd.StdinPipe()
			if err != nil {
				t.Fatalf("stdin pipe: %v", err)
			}
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			cmd.Stdout = ioDiscard()
			if err := cmd.Start(); err != nil {
				t.Fatalf("start child: %v", err)
			}
			if _, err := stdin.Write([]byte{0xfe, 0x62, 0x69, 0x6e}); err != nil {
				t.Fatalf("write: %v", err)
			}
			waitForStdinCopy(t, tmp)
			if err := cmd.Process.Signal(tc.sig); err != nil {
				t.Fatalf("signal: %v", err)
			}
			waitErr := waitCmd(t, cmd)
			_ = stdin.Close()
			var exitErr *exec.ExitError
			if !errors.As(waitErr, &exitErr) {
				t.Fatalf("wait = %v stderr=%s", waitErr, stderr.String())
			}
			if exitErr.ExitCode() != tc.code {
				t.Fatalf("exit %d, want %d; stderr=%s", exitErr.ExitCode(), tc.code, stderr.String())
			}
			if !strings.Contains(stderr.String(), "Error: interrupted") {
				t.Fatalf("stderr = %q", stderr.String())
			}
			if leftovers := stdinTempLeftovers(t, tmp); len(leftovers) != 0 {
				t.Fatalf("signal left stdin copies: %v", leftovers)
			}
		})
	}
}

func TestAnalyzeFileNamedStdinStillReplays(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	fixture := mustFixturePath(t, "minimal.binlog")
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	path := filepath.Join(t.TempDir(), "stdin")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	stdout, stderr, err := executeAnalyzeLikeMain(t, path, "--format", "json")
	if err != nil {
		t.Fatalf("analyze file stdin: %v\n%s", err, stderr)
	}
	if strings.Contains(stdout, "input came from stdin") || strings.Contains(stdout, "binlogviz-stdin-") {
		t.Fatalf("a real file named stdin was treated as a pipe:\n%s", stdout)
	}
	if !strings.Contains(stdout, "mysqlbinlog ") || !strings.Contains(stdout, abs) {
		t.Fatalf("replay did not use the file path %s\n%s", abs, stdout)
	}
}

func TestAnalyzeStdinReplayDoesNotInventAPath(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	fixture := mustFixturePath(t, "minimal.binlog")
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	feedStdin(t, data)
	stdout, stderr, err := executeAnalyzeLikeMain(t, "-", "--format", "json")
	if err != nil {
		t.Fatalf("analyze -: %v\n%s", err, stderr)
	}
	if strings.Contains(stdout, "binlogviz-stdin-") || strings.Contains(stdout, "/stdin") {
		t.Fatalf("json invented a stdin path:\n%s", stdout)
	}
	var parsed struct {
		Transactions []struct {
			BinlogFileStart string `json:"binlog_file_start"`
			ReplayAvailable bool   `json:"replay_available"`
			MysqlbinlogCmd  string `json:"mysqlbinlog_cmd"`
			ReplayNote      string `json:"replay_note"`
		} `json:"transactions"`
	}
	if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
		t.Fatalf("json: %v", err)
	}
	if len(parsed.Transactions) == 0 {
		t.Fatal("expected a transaction from the fixture")
	}
	for _, txn := range parsed.Transactions {
		if txn.BinlogFileStart != "stdin" {
			t.Fatalf("binlog_file_start = %q", txn.BinlogFileStart)
		}
		if txn.ReplayAvailable || txn.MysqlbinlogCmd != "" {
			t.Fatalf("stdin replay must not be a command: %+v", txn)
		}
		if !strings.Contains(txn.ReplayNote, "input came from stdin") || strings.Contains(txn.ReplayNote, "mysqlbinlog") {
			t.Fatalf("replay note = %q", txn.ReplayNote)
		}
	}
}

func TestAnalyzeStdinAliasesApplyDelayAndOpenGroupMessages(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	// 1. Replica apply delay transactions must alias txn_start_file to "stdin".
	applyData, err := os.ReadFile(mustFixturePath(t, "mysql-8.0.46-replica-apply.binlog"))
	if err != nil {
		t.Fatal(err)
	}
	feedStdin(t, applyData)
	stdout, stderr, err := executeAnalyzeLikeMain(t, "--format", "json", "-")
	if err != nil {
		t.Fatalf("stdin replica apply: %v\n%s", err, stderr)
	}
	if strings.Contains(stdout, "binlogviz-stdin-") || strings.Contains(stdout, "/stdin") {
		t.Fatalf("replica apply json leaked spool path:\n%s", stdout)
	}
	var applyDoc struct {
		ReplicaApplyDelay *struct {
			Transactions []struct {
				TxnStartFile string `json:"txn_start_file"`
			} `json:"transactions"`
		} `json:"replica_apply_delay"`
	}
	if err := json.Unmarshal([]byte(stdout), &applyDoc); err != nil {
		t.Fatalf("unmarshal apply delay: %v", err)
	}
	if applyDoc.ReplicaApplyDelay == nil || len(applyDoc.ReplicaApplyDelay.Transactions) == 0 {
		t.Fatalf("expected replica_apply_delay transactions:\n%s", stdout)
	}
	for i, txn := range applyDoc.ReplicaApplyDelay.Transactions {
		if txn.TxnStartFile != "stdin" {
			t.Fatalf("replica_apply_delay.transactions[%d].txn_start_file = %q, want stdin", i, txn.TxnStartFile)
		}
	}

	// 2. Open-group alert and finding messages must alias the spool path to "stdin".
	openPrefixPath := writeOpenBeginEOFPrefix(t, mustFixturePath(t, "mysql-8.0.46-open-begin-dml.binlog"))
	openData, err := os.ReadFile(openPrefixPath)
	if err != nil {
		t.Fatal(err)
	}
	feedStdin(t, openData)
	openOut, openErr, err := executeAnalyzeLikeMain(t, "--format", "json", "-")
	if err != nil {
		t.Fatalf("stdin open group: %v\n%s", err, openErr)
	}
	if strings.Contains(openOut, "binlogviz-stdin-") || strings.Contains(openOut, "/stdin") {
		t.Fatalf("open group json leaked spool path:\n%s", openOut)
	}
	var openDoc struct {
		Alerts []struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"alerts"`
		Diagnostics struct {
			OpenDMLGroups []struct {
				BinlogFileStart string `json:"binlog_file_start"`
			} `json:"open_dml_groups"`
			Findings []struct {
				Kind    string `json:"kind"`
				Message string `json:"message"`
			} `json:"findings"`
		} `json:"diagnostics"`
	}
	if err := json.Unmarshal([]byte(openOut), &openDoc); err != nil {
		t.Fatalf("unmarshal open group: %v", err)
	}
	if len(openDoc.Diagnostics.OpenDMLGroups) != 1 || openDoc.Diagnostics.OpenDMLGroups[0].BinlogFileStart != "stdin" {
		t.Fatalf("open_dml_groups = %+v", openDoc.Diagnostics.OpenDMLGroups)
	}
	if len(openDoc.Alerts) == 0 || !strings.Contains(openDoc.Alerts[0].Message, "stdin:") {
		t.Fatalf("open group alert message = %+v, want stdin:", openDoc.Alerts)
	}
	if len(openDoc.Diagnostics.Findings) == 0 || !strings.Contains(openDoc.Diagnostics.Findings[0].Message, "stdin:") {
		t.Fatalf("open group finding message = %+v, want stdin:", openDoc.Diagnostics.Findings)
	}
}

func feedStdin(t *testing.T, data []byte) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	go func() {
		_, _ = w.Write(data)
		_ = w.Close()
	}()
	restoreStdin(t, r)
}

func stdinTempLeftovers(t *testing.T, root string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(root, "binlogviz-stdin-*"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	return matches
}

func signalChildEnv(tmp string) []string {
	env := make([]string, 0, len(os.Environ())+4)
	for _, item := range os.Environ() {
		if strings.HasPrefix(item, "BINLOGVIZ_SIGNAL_CHILD=") || strings.HasPrefix(item, "TMPDIR=") {
			continue
		}
		env = append(env, item)
	}
	return append(env, "BINLOGVIZ_SIGNAL_CHILD=1", "TMPDIR="+tmp, "LANG=C", "LC_ALL=C")
}

func waitForStdinCopy(t *testing.T, root string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		matches, _ := filepath.Glob(filepath.Join(root, "binlogviz-stdin-*", "stdin"))
		if len(matches) > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("stdin temp copy never appeared")
}

func waitCmd(t *testing.T, cmd *exec.Cmd) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("child did not exit after the signal")
		return nil
	}
}

func ioDiscard() *bytes.Buffer {
	return &bytes.Buffer{}
}

func restoreStdin(t *testing.T, next *os.File) {
	t.Helper()
	old := os.Stdin
	os.Stdin = next
	t.Cleanup(func() {
		os.Stdin = old
		if next != nil {
			_ = next.Close()
		}
	})
}
