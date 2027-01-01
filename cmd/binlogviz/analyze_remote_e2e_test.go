// Package binlogviz runs the remote analyze golden path against a live MySQL
// server, gated on BINLOGVIZ_FLASHBACK_E2E like the other server tests.
package binlogviz

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"binlogviz/internal/clierr"
)

// TestAnalyzeRemoteMySQL80 exercises the remote input end to end: a
// replication account dumps the live server's binlog history through
// --host/--user plus BINLOGVIZ_MYSQL_PASSWORD, bounded at the manifest end.
func TestAnalyzeRemoteMySQL80(t *testing.T) {
	if os.Getenv("BINLOGVIZ_FLASHBACK_E2E") == "" {
		t.Skip("set BINLOGVIZ_FLASHBACK_E2E=1 to run against a local MySQL server")
	}
	forceEnglishRuntimeOutput(t)
	if _, err := exec.LookPath("sudo"); err != nil && os.Getenv("BINLOGVIZ_MYSQL") == "" {
		t.Fatal("BINLOGVIZ_FLASHBACK_E2E requires sudo mysql or BINLOGVIZ_MYSQL")
	}
	vars := e2eMySQL(t, "SELECT @@log_bin, @@binlog_format, @@version")
	fields := strings.Fields(vars)
	if len(fields) < 3 || fields[0] != "1" || fields[1] != "ROW" || !e2eMySQL80plus(fields[2]) {
		t.Fatalf("server is not MySQL 8.0 or newer with ROW binlogging: %s", vars)
	}

	e2eMySQL(t, `
DROP DATABASE IF EXISTS remsrc;
CREATE DATABASE remsrc;
CREATE TABLE remsrc.t (id INT PRIMARY KEY, v INT NOT NULL);`)
	e2eMySQL(t, `
DROP USER IF EXISTS 'binlogviz_remote'@'%';
CREATE USER 'binlogviz_remote'@'%' IDENTIFIED BY 'remsrc-pw-123';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'binlogviz_remote'@'%';
FLUSH PRIVILEGES;
FLUSH LOGS;`)
	e2eMySQL(t, `INSERT INTO remsrc.t VALUES (1, 10), (2, 20), (3, 30);`)
	t.Cleanup(func() {
		_, _ = e2eMySQLResult(t, "DROP USER IF EXISTS 'binlogviz_remote'@'%'; DROP DATABASE IF EXISTS remsrc;")
	})
	t.Setenv("BINLOGVIZ_MYSQL_PASSWORD", "remsrc-pw-123")

	out, stderr, err := executeAnalyzeLikeMain(t,
		"--host", e2eRemoteHost(), "--user", "binlogviz_remote",
		"--include-table", "remsrc.t", "--format", "json")
	if err != nil {
		t.Fatalf("remote analyze failed: %v\nstderr=%s", err, stderr)
	}
	var report struct {
		Summary struct {
			TotalRows   int `json:"total_rows"`
			TotalEvents int `json:"total_events"`
		} `json:"summary"`
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("json report did not parse: %v\n%.400s", err, out)
	}
	if report.Summary.TotalRows < 3 || report.Summary.TotalEvents == 0 {
		t.Fatalf("remote analyze saw no workload: rows=%d events=%d", report.Summary.TotalRows, report.Summary.TotalEvents)
	}

	// --start-file bounds the dump: the last manifest row is the server's
	// newest binlog. Parsed locally — binlogNames is a flashback helper
	// that requires two logs, and CI keeps exactly one.
	logs := e2eMySQL(t, "SHOW BINARY LOGS")
	last := ""
	for _, line := range strings.Split(logs, "\n") {
		if fields := strings.Fields(line); len(fields) > 0 {
			last = fields[0]
		}
	}
	if last == "" {
		t.Fatalf("SHOW BINARY LOGS returned no rows:\n%s", logs)
	}
	if _, stderr, err = executeAnalyzeLikeMain(t,
		"--host", e2eRemoteHost(), "--user", "binlogviz_remote",
		"--start-file", last, "--format", "json"); err != nil {
		t.Fatalf("--start-file %s failed: %v\nstderr=%s", last, err, stderr)
	}
	// A purged name fails input, not a server error the operator decodes.
	_, _, err = executeAnalyzeLikeMain(t,
		"--host", e2eRemoteHost(), "--user", "binlogviz_remote", "--start-file", "binlog.999999")
	if err == nil {
		t.Fatal("a start-file absent from the manifest must fail")
	}
	var cerr *clierr.Error
	if !errors.As(err, &cerr) || cerr.Kind != clierr.KindInput || cerr.Details["reason"] != "start_file" {
		t.Fatalf("missing start-file = %v, want input/start_file", err)
	}

	// A wrong password is an input failure, never a report.
	_, stderr, err = executeAnalyzeLikeMain(t,
		"--host", e2eRemoteHost(), "--user", "binlogviz_remote", "--password", "wrong")
	if err == nil {
		t.Fatal("a wrong password must fail")
	}
	if !errors.As(err, &cerr) || cerr.Kind != clierr.KindInput {
		t.Fatalf("auth failure = %v, want input; stderr=%s", err, stderr)
	}

	// When a host-accessible Unix socket is available (either via explicit
	// BINLOGVIZ_E2E_SOCKET from a bind-mounted service container or a direct
	// host MySQL server), verify live Unix socket connectivity across analyze,
	// flashback, and redo.
	if sock := strings.TrimSpace(os.Getenv("BINLOGVIZ_E2E_SOCKET")); sock != "" {
		verifyAnalyzeRemoteUnixSocket(t, last, sock)
	} else if os.Getenv("BINLOGVIZ_E2E_PORT") == "" && e2eDatadirPrefix() == "" {
		verifyAnalyzeRemoteUnixSocket(t, last, "")
	}
}

func verifyAnalyzeRemoteUnixSocket(t *testing.T, lastBinlog, sockOverride string) {
	t.Helper()
	sock := sockOverride
	if sock == "" {
		sock = strings.TrimSpace(e2eMySQL(t, "SELECT @@socket"))
	}
	if sock == "" {
		t.Fatal("SELECT @@socket returned empty path")
	}
	info, err := os.Stat(sock)
	if err != nil {
		t.Fatalf("unix socket %q not accessible: %v", sock, err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		t.Fatalf("path %q is not a Unix domain socket (mode=%v)", sock, info.Mode())
	}

	assertSocketAnalyze := func(label string, args ...string) {
		t.Helper()
		out, stderr, err := executeAnalyzeLikeMain(t, args...)
		if err != nil {
			t.Fatalf("%s failed: %v\nstderr=%s", label, err, stderr)
		}
		if !strings.Contains(stderr, "remote://unix:"+sock) {
			t.Fatalf("%s stderr missing socket origin:\n%s", label, stderr)
		}
		var rep struct {
			Summary struct {
				TotalRows   int `json:"total_rows"`
				TotalEvents int `json:"total_events"`
			} `json:"summary"`
		}
		if err := json.Unmarshal([]byte(out), &rep); err != nil {
			t.Fatalf("%s json did not parse: %v\n%.400s", label, err, out)
		}
		if rep.Summary.TotalRows < 3 || rep.Summary.TotalEvents == 0 {
			t.Fatalf("%s saw no workload: rows=%d events=%d", label, rep.Summary.TotalRows, rep.Summary.TotalEvents)
		}
	}

	assertSocketAnalyze("socket analyze preferred",
		"--socket", sock, "--user", "binlogviz_remote",
		"--include-table", "remsrc.t", "--format", "json")

	cnf := writeRemoteDefaults(t, fmt.Sprintf("[client]\nport = 3306\nsocket = %s\nuser = binlogviz_remote\npassword = remsrc-pw-123\n", sock))
	assertSocketAnalyze("socket analyze defaults-file",
		"--defaults-file", cnf, "--include-table", "remsrc.t", "--format", "json")

	fbOut, fbErr, err := executeFlashbackLikeMain(t,
		"--socket", sock, "--user", "binlogviz_remote",
		"--start-file", lastBinlog, "--include-table", "remsrc.t")
	if err != nil {
		t.Fatalf("socket flashback failed: %v\nstderr=%s", err, fbErr)
	}
	if !strings.Contains(fbOut, "DELETE FROM `remsrc`.`t`") {
		t.Fatalf("socket flashback missing DELETE SQL:\n%.400s", fbOut)
	}

	redoOut, redoErr, err := executeRedoLikeMain(t,
		"--socket", sock, "--user", "binlogviz_remote",
		"--start-file", lastBinlog, "--include-table", "remsrc.t")
	if err != nil {
		t.Fatalf("socket redo failed: %v\nstderr=%s", err, redoErr)
	}
	if !strings.Contains(redoOut, "INSERT INTO `remsrc`.`t`") {
		t.Fatalf("socket redo missing INSERT SQL:\n%.400s", redoOut)
	}

	// Flush privileges to clear the caching_sha2_password cache so disabled-TLS
	// authentication exercises the full Unix socket auth path.
	e2eMySQL(t, "FLUSH PRIVILEGES")
	assertSocketAnalyze("socket analyze ssl-mode disabled",
		"--socket", sock, "--user", "binlogviz_remote", "--ssl-mode", "disabled",
		"--include-table", "remsrc.t", "--format", "json")
}
