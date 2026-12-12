package binlogviz

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// flashbackTargetGuardE2E covers a wrong dump that the evaluator can contradict,
// a matching-values wrong dump that must die in the apply guard (including a
// no-primary-key duplicate), a real post-ALTER generated column, and JSON
// null / decimal generated columns.
func flashbackTargetGuardE2E(t *testing.T) {
	t.Helper()
	e2eMySQL(t, `
DROP DATABASE IF EXISTS p178a;
DROP DATABASE IF EXISTS p183;
DROP DATABASE IF EXISTS p183ok;
DROP DATABASE IF EXISTS p182;
DROP DATABASE IF EXISTS p186;
CREATE DATABASE p178a;
CREATE DATABASE p183;
CREATE DATABASE p183ok;
CREATE DATABASE p182;
CREATE DATABASE p186;
CREATE TABLE p178a.t (
  id INT NOT NULL,
  code VARCHAR(20) CHARACTER SET ascii,
  c VARCHAR(20) CHARACTER SET ascii,
  PRIMARY KEY (id)
);
INSERT INTO p178a.t VALUES (1, 'ab', 'note-1');
CREATE TABLE p183.t (
  id INT NOT NULL,
  x VARCHAR(20),
  c VARCHAR(20),
  PRIMARY KEY (id)
);
INSERT INTO p183.t VALUES (1, 'ab', 'AB');
CREATE TABLE p183.heap (
  x VARCHAR(20),
  note VARCHAR(40),
  n INT
);
INSERT INTO p183.heap VALUES ('dup', 'kept-note', 1);
CREATE TABLE p183ok.t (
  id INT NOT NULL,
  x VARCHAR(20),
  c VARCHAR(20),
  PRIMARY KEY (id)
);
ALTER TABLE p183ok.t CHANGE c c VARCHAR(20) GENERATED ALWAYS AS (UPPER(x)) STORED;
INSERT INTO p183ok.t (id, x) VALUES (1, 'ab');
CREATE TABLE p182.j (
  id INT NOT NULL,
  doc JSON,
  v VARCHAR(64) AS (doc->>'$.v'),
  PRIMARY KEY (id)
);
INSERT INTO p182.j (id, doc) VALUES
  (1, JSON_OBJECT('v', CAST('null' AS JSON))),
  (2, JSON_OBJECT('v', CAST(1.0 AS JSON))),
  (3, JSON_OBJECT('v', CAST(0.1 AS JSON))),
  (4, JSON_OBJECT('v', CAST(1e2 AS JSON)));
CREATE TABLE p186.guardwide (
  id INT NOT NULL,
  `+wideGuardCols()+`,
  PRIMARY KEY (id)
);
INSERT INTO p186.guardwide VALUES (1, `+wideGuardVals()+`);
`)
	stored := e2eMySQL(t, "SELECT id, v FROM p182.j ORDER BY id")
	t.Logf("JSON generated values:\n%s", stored)

	e2eMySQL(t, "FLUSH LOGS")
	e2eMySQL(t, `
START TRANSACTION;
DELETE FROM p178a.t;
UPDATE p183.t SET x = 'cd', c = 'CD' WHERE id = 1;
INSERT INTO p183.heap VALUES ('dup', 'DUP', 1);
UPDATE p183ok.t SET x = 'zz' WHERE id = 1;
DELETE FROM p182.j;
DELETE FROM p186.guardwide;
COMMIT;`)
	path := e2eIncidentBinlog(t)
	assertTargetGuardSchemaMismatch(t, path)
	assertTargetGuardRestore(t, path, stored)
	assertWideTargetGuard(t, path)
}

func assertTargetGuardSchemaMismatch(t *testing.T, asciiPath string) {
	t.Helper()
	const asciiSum = "CHECKSUM TABLE p178a.t"
	asciiAfter := e2eMySQL(t, asciiSum)
	asciiRows := e2eMySQL(t, "SELECT COUNT(*) FROM p178a.t")
	asciiSchema := "USE `p178a`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `code` varchar(20) CHARACTER SET ascii DEFAULT NULL,\n" +
		"  `c` varchar(20) CHARACTER SET ascii GENERATED ALWAYS AS (upper(`code`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	asciiFile := filepath.Join(t.TempDir(), "ascii.sql")
	if err := os.WriteFile(asciiFile, []byte(asciiSchema), 0o644); err != nil {
		t.Fatal(err)
	}
	stdout, stderr, err := executeFlashbackLikeMain(t, asciiPath, "--schema-file", asciiFile, "--include-table", "p178a.t")
	assertFlashbackRefused(t, stdout, stderr, err, "note-1")
	if got := e2eMySQL(t, asciiSum); got != asciiAfter || e2eMySQL(t, "SELECT COUNT(*) FROM p178a.t") != asciiRows {
		t.Fatalf("ascii refusal changed rows\nbefore %s\nafter %s", asciiAfter, got)
	}

	const matchSum = "CHECKSUM TABLE p183.t, p183.heap"
	matchAfter := e2eMySQL(t, matchSum)
	matchSchema := "USE `p183`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `x` varchar(20) DEFAULT NULL,\n" +
		"  `c` varchar(20) GENERATED ALWAYS AS (upper(`x`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n" +
		"CREATE TABLE `heap` (\n" +
		"  `x` varchar(20) DEFAULT NULL,\n" +
		"  `note` varchar(40) GENERATED ALWAYS AS (upper(`x`)) STORED,\n" +
		"  `n` int DEFAULT NULL\n);\n"
	matchFile := filepath.Join(t.TempDir(), "match.sql")
	if err := os.WriteFile(matchFile, []byte(matchSchema), 0o644); err != nil {
		t.Fatal(err)
	}
	sql, stderr, err := executeFlashbackLikeMain(t, asciiPath, "--schema-file", matchFile, "--include-table", "p183.t,p183.heap")
	if err != nil {
		t.Fatalf("matching dump: %v\n%s", err, stderr)
	}
	for _, name := range []string{"p183.t.c", "p183.heap.note"} {
		if !strings.Contains(sql, "'"+name+"'") {
			t.Fatalf("guard missing %s:\n%s", name, sql)
		}
	}
	if !strings.Contains(sql, "schema file does not match the target") || !guardBeforeFirstGTID(sql) {
		t.Fatalf("guard:\n%s", sql)
	}
	if !flashbackScriptHas(sql, "CAST(`note` AS BINARY) <=> CAST('DUP' AS BINARY)") {
		t.Fatalf("no-pk WHERE dropped the generated column:\n%s", sql)
	}
	if sqlAssignsColumn(sql, "`c`") || sqlAssignsColumn(sql, "`note`") {
		t.Fatalf("matching dump assigned a generated column:\n%s", sql)
	}
	out, applyErr := e2eMySQLResult(t, sql)
	t.Logf("GUARD_APPLY_OUTPUT_BEGIN\n%s\nGUARD_APPLY_OUTPUT_END", out)
	if applyErr == nil || !strings.Contains(out, "schema file does not match the target") || !strings.Contains(out, "p183.t.c") || !strings.Contains(out, "p183.heap.note") {
		t.Fatalf("guard apply err=%v\n%s\nsql:\n%s", applyErr, out, sql)
	}
	if got := e2eMySQL(t, matchSum); got != matchAfter {
		t.Fatalf("guard apply changed rows\nbefore:\n%s\nafter:\n%s", matchAfter, got)
	}
	assertTargetGuardFailureModes(t, sql, matchSum, matchAfter)
	heap := e2eMySQL(t, "SELECT x, note, n FROM p183.heap ORDER BY note")
	if !strings.Contains(heap, "kept-note") || !strings.Contains(heap, "DUP") {
		t.Fatalf("duplicate rows:\n%s", heap)
	}

}

func assertTargetGuardRestore(t *testing.T, asciiPath, stored string) {
	t.Helper()
	okBefore := e2eMySQL(t, "SELECT id, x, c FROM p183ok.t")
	okWant := "1\tab\tAB"
	dump := e2eTool(t, "mysqldump", []string{
		"--no-data", "--default-character-set=utf8mb4", "--set-gtid-purged=OFF",
		"--databases", "p183ok",
	}, "")
	dumpPath := filepath.Join(t.TempDir(), "p183ok.sql")
	if err := os.WriteFile(dumpPath, []byte(dump), 0o644); err != nil {
		t.Fatal(err)
	}
	sql, stderr, err := executeFlashbackLikeMain(t, asciiPath, "--schema-file", dumpPath, "--include-table", "p183ok.t")
	if err != nil {
		t.Fatalf("post-alter restore: %v\n%s\ndump:\n%s", err, stderr, dump)
	}
	if !strings.Contains(sql, "schema file does not match the target") || !strings.Contains(sql, "'p183ok.t.c'") {
		t.Fatalf("post-alter guard:\n%s", sql)
	}
	probe := e2eMySQL(t, committingFlashback(t, sql)+"SELECT CONCAT('RO=', @@SESSION.transaction_read_only, ' AC=', @@SESSION.autocommit);\n")
	if !strings.Contains(probe, "RO=0") || !strings.Contains(probe, "AC=1") {
		t.Fatalf("matching guard changed the session: %q", probe)
	}
	if got := e2eMySQL(t, "SELECT id, x, c FROM p183ok.t"); strings.TrimSpace(got) != okWant {
		t.Fatalf("post-alter row %q want %q\nwas %q\nsql:\n%s", strings.TrimSpace(got), okWant, strings.TrimSpace(okBefore), sql)
	}
	jsonDump := e2eTool(t, "mysqldump", []string{
		"--no-data", "--default-character-set=utf8mb4", "--set-gtid-purged=OFF",
		"--databases", "p182",
	}, "")
	jsonPath := filepath.Join(t.TempDir(), "p182.sql")
	if err := os.WriteFile(jsonPath, []byte(jsonDump), 0o644); err != nil {
		t.Fatal(err)
	}
	sql, stderr, err = executeFlashbackLikeMain(t, asciiPath, "--schema-file", jsonPath, "--include-table", "p182.j")
	if err != nil {
		t.Fatalf("json flashback: %v\n%s\nstored before delete:\n%s\ndump:\n%s", err, stderr, stored, jsonDump)
	}
	if strings.Contains(stderr, "does not match") {
		t.Fatalf("json contradiction:\n%s\nstored:\n%s\nsql:\n%s", stderr, stored, sql)
	}
	e2eMySQL(t, committingFlashback(t, sql))
	if got := e2eMySQL(t, "SELECT id, v FROM p182.j ORDER BY id"); got != stored {
		t.Fatalf("json restored\nwant:\n%s\ngot:\n%s\nsql:\n%s", stored, got, sql)
	}

}

func wideGuardCols() string {
	parts := make([]string, 12)
	for i := range parts {
		parts[i] = fmt.Sprintf("`col_%02d` VARCHAR(40)", i+1)
	}
	return strings.Join(parts, ",\n  ")
}

func wideGuardVals() string {
	parts := make([]string, 12)
	for i := range parts {
		parts[i] = "'x'"
	}
	return strings.Join(parts, ", ")
}

// assertGuardVersionChoice runs the guard's own version check from script on
// this server with @@version replaced by each string, and checks which servers
// are refused and which read-only variable is read.
func lineStartIndex(sql, fragment string) int {
	from := 0
	for {
		i := strings.Index(sql[from:], fragment)
		if i < 0 {
			return -1
		}
		at := from + i
		if at == 0 || sql[at-1] == '\n' {
			return at
		}
		from = at + 1
	}
}

func assertGuardVersionChoice(t *testing.T, script string) {
	t.Helper()
	// The digest payload quotes the same text mid-line. The check is the copy
	// that starts a line, which is the SQL the server runs.
	start := lineStartIndex(script, "SET @binlogviz_maria = ")
	roAt := lineStartIndex(script, "SET @binlogviz_ro = ")
	if start < 0 || roAt < start {
		t.Fatalf("version check not found:\n%s", script)
	}
	end := roAt + strings.Index(script[roAt:], "\n") + 1
	block := strings.ReplaceAll(script[start:end], "@@version", "@binlogviz_v")
	cases := []struct {
		version, old, ro string
	}{
		{"5.5.62", "1", "tx_read_only"},
		{"5.6.51-log", "1", "tx_read_only"},
		{"5.7.0", "0", "tx_read_only"},
		{"5.7.9", "0", "tx_read_only"},
		{"5.7.19-log", "0", "tx_read_only"},
		{"5.7.20", "0", "transaction_read_only"},
		{"5.7.44-48-log", "0", "transaction_read_only"},
		{"8.0.46-0ubuntu0.24.04.4", "0", "transaction_read_only"},
		{"8.0.36-28", "0", "transaction_read_only"},
		{"8.4.3", "0", "transaction_read_only"},
		{"9.1.0", "0", "transaction_read_only"},
		{"10.1.48-MariaDB", "1", "tx_read_only"},
		{"10.6.28-MariaDB-log", "0", "tx_read_only"},
		{"10.11.19-MariaDB-ubu2204-log", "0", "tx_read_only"},
		{"5.5.5-10.11.6-MariaDB", "0", "tx_read_only"},
		{"11.0.6-MariaDB", "0", "tx_read_only"},
		{"11.1.6-MariaDB", "0", "transaction_read_only"},
		{"11.4.13-MariaDB", "0", "transaction_read_only"},
		{"12.0.2-MariaDB", "0", "transaction_read_only"},
	}
	var b strings.Builder
	for _, tc := range cases {
		fmt.Fprintf(&b, "SET @binlogviz_v = '%s';\n%sSELECT CONCAT(@binlogviz_v, ' ', @binlogviz_old, ' ', @binlogviz_ro);\n", tc.version, block)
	}
	got := strings.Split(strings.TrimSpace(e2eMySQL(t, b.String())), "\n")
	if len(got) != len(cases) {
		t.Fatalf("version check output:\n%s", strings.Join(got, "\n"))
	}
	for i, tc := range cases {
		if want := tc.version + " " + tc.old + " " + tc.ro; strings.TrimSpace(got[i]) != want {
			t.Errorf("version check %q want %q", got[i], want)
		}
	}
}

func assertGuardForceKeepsRows(t *testing.T, label, script, checksumSQL, before string, check func(string)) {
	t.Helper()
	out, err := e2eMySQLForce(t, script)
	t.Logf("GUARD_%s_OUTPUT_BEGIN\n%s\nGUARD_%s_OUTPUT_END", label, out, label)
	if err != nil {
		t.Fatalf("%s force exit: %v\n%s", label, err, out)
	}
	if got := e2eMySQL(t, checksumSQL); got != before {
		t.Fatalf("%s changed rows\nbefore:\n%s\nafter:\n%s", label, before, got)
	}
	if check != nil {
		check(out)
	}
}
