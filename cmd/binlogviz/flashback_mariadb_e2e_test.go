package binlogviz

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/guard"
)

// The live MariaDB apply matrix (ADR 0034). Every test below needs a real
// MariaDB 10.11 or 11.8 server whose binlog this process can copy, so it is
// gated on three variables and the CI job runs it once per version with no
// skip allowed:
//
//	BINLOGVIZ_MARIADB_E2E=1
//	BINLOGVIZ_MARIADB_MYSQL='docker exec -i -e MYSQL_PWD=... <id> mariadb --protocol=socket -uroot'
//	BINLOGVIZ_MARIADB_DATADIR_PREFIX='<id>:'   (host directory, or "<container>:")
//
// The server must run with --binlog-format=ROW --binlog-row-image=FULL
// --binlog-row-metadata=FULL; the CI job asserts that.

var (
	cleanCommit = regexp.MustCompile(`(?m)^binlogviz: undo committed, [1-9][0-9]* statements$`)
	skipCommit  = regexp.MustCompile(`(?m)^binlogviz: undo committed with skips, [1-9][0-9]* applied, [1-9][0-9]* skipped$`)
)

func mariaE2E(t *testing.T) {
	t.Helper()
	if os.Getenv("BINLOGVIZ_MARIADB_E2E") != "1" {
		t.Skip("set BINLOGVIZ_MARIADB_E2E=1 to apply flashback scripts on a live MariaDB server")
	}
	forceEnglishRuntimeOutput(t)
	if strings.TrimSpace(os.Getenv("BINLOGVIZ_MARIADB_MYSQL")) == "" || strings.TrimSpace(os.Getenv("BINLOGVIZ_MARIADB_DATADIR_PREFIX")) == "" {
		t.Fatal("BINLOGVIZ_MARIADB_E2E requires BINLOGVIZ_MARIADB_MYSQL and BINLOGVIZ_MARIADB_DATADIR_PREFIX")
	}
	if ver := mariaValue(t, "SELECT VERSION()"); !strings.Contains(ver, "MariaDB") {
		t.Fatalf("server %q is not MariaDB", ver)
	}
}

func mariaClientArgs(t *testing.T) []string {
	t.Helper()
	base := strings.Fields(os.Getenv("BINLOGVIZ_MARIADB_MYSQL"))
	if len(base) == 0 {
		t.Fatal("BINLOGVIZ_MARIADB_MYSQL is not set")
	}
	return base
}

// mariaRun pipes SQL through the MariaDB client. force is its --force.
func mariaRun(t *testing.T, force bool, stdin string) (string, error) {
	t.Helper()
	return mariaRunAs(t, "", "", force, stdin)
}

// mariaRunAs is mariaRun as another account. The later --user and --password
// win over the ones in the client command.
func mariaRunAs(t *testing.T, user, pass string, force bool, stdin string) (string, error) {
	t.Helper()
	args := append([]string{}, mariaClientArgs(t)...)
	if user != "" {
		args = append(args, "--user="+user, "--password="+pass)
	}
	if force {
		args = append(args, "--force", "--quick")
	}
	args = append(args, "--default-character-set=utf8mb4", "-N", "--batch")
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Stdin = strings.NewReader(stdin)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func mariaSQL(t *testing.T, stdin string) string {
	t.Helper()
	out, err := mariaRun(t, false, stdin)
	if err != nil {
		t.Fatalf("mariadb: %v\n%s\nSQL:\n%s", err, out, stdin)
	}
	return out
}

func mariaValue(t *testing.T, stdin string) string {
	t.Helper()
	return strings.TrimSpace(mariaSQL(t, stdin))
}

// mariaSetup creates the database and its tables, then rotates the binlog so
// the incident is the only row change in the file the test reads.
func mariaSetup(t *testing.T, db, ddl string) {
	t.Helper()
	mariaSQL(t, "DROP DATABASE IF EXISTS "+db+";\nCREATE DATABASE "+db+";\n"+ddl+"\nFLUSH LOGS;\n")
	t.Cleanup(func() {
		_, _ = mariaRun(t, true, "DROP DATABASE IF EXISTS "+db+";\nDROP DATABASE IF EXISTS binlogviz;\n")
	})
}

// mariaIncidentBinlog copies the closed binlog that holds the incident.
func mariaIncidentBinlog(t *testing.T) string {
	t.Helper()
	mariaSQL(t, "FLUSH LOGS")
	datadir := strings.TrimSpace(mariaValue(t, "SELECT @@datadir"))
	names := binlogNames(t, mariaValue(t, "SHOW BINARY LOGS"))
	name := names[len(names)-2]
	dst := filepath.Join(t.TempDir(), name)
	mariaCopy(t, os.Getenv("BINLOGVIZ_MARIADB_DATADIR_PREFIX")+datadir+"/"+name, dst)
	return dst
}

// mariaCopy copies a binlog out of the server's datadir. A prefix ending in
// ":" names a container, as the MySQL 5.7 job does.
func mariaCopy(t *testing.T, src, dst string) {
	t.Helper()
	if strings.HasSuffix(os.Getenv("BINLOGVIZ_MARIADB_DATADIR_PREFIX"), ":") {
		if out, err := exec.Command("docker", "cp", src, dst).CombinedOutput(); err != nil {
			t.Fatalf("docker cp %s: %v\n%s", src, err, out)
		}
		if err := os.Chmod(dst, 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	if out, err := exec.Command("cp", src, dst).CombinedOutput(); err != nil {
		t.Fatalf("cp %s: %v\n%s", src, err, out)
	}
}

// mariaVerified is the SQL "flashback verify" prints for script.
func mariaVerified(t *testing.T, script string) string {
	t.Helper()
	code, apply, stderr := runRoot(t, "flashback", "verify", writeTempScript(t, script))
	if code != 0 || !strings.Contains(apply, "SET @binlogviz_want = 1;") {
		t.Fatalf("flashback verify exit %d\n%s\n%s", code, stderr, apply)
	}
	return apply
}

func mariaRoutines(t *testing.T) string {
	t.Helper()
	return mariaValue(t, "SELECT COUNT(*) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = 'binlogviz'")
}

// TestMariaDBCleanRoundTrip is the ADR 0014 clean path on MariaDB: every undo
// kind, every datatype shape, a no-PK table, and both conflict modes print the
// documented line and restore the pre-change rows, with and without --force.
func TestMariaDBCleanRoundTrip(t *testing.T) {
	mariaE2E(t)
	const db = "bv523a"
	const ddl = `CREATE TABLE bv523a.t (
  id INT NOT NULL PRIMARY KEY,
  v INT NOT NULL,
  note VARCHAR(40) NULL,
  amount DECIMAL(10,2) NULL,
  seen_at DATETIME(3) NULL,
  raw VARBINARY(8) NULL,
  doc JSON NULL
) DEFAULT CHARSET=utf8mb4;
CREATE TABLE bv523a.h (a VARCHAR(10) NULL, b VARCHAR(10) NULL);
INSERT INTO bv523a.t VALUES
  (1,1,'one',1.00,'2026-01-01 00:00:00.000',X'01','{"k":1}'),
  (2,2,'two',2.00,'2026-01-02 00:00:00.000',X'02','{"k":2}'),
  (3,3,'三',3.03,'2026-01-03 00:00:00.123',X'03FF00','{"k":3}');
INSERT INTO bv523a.h VALUES ('seed','0'),('gone','0');`
	const dml = `INSERT INTO bv523a.t VALUES (4,4,'four',4.40,'2026-01-04 00:00:00.000',X'04','{"k":4}');
UPDATE bv523a.t SET v = 20, note = NULL, amount = 20.25, seen_at = '2026-02-02 00:00:00.000', raw = X'FF', doc = '{"k":20}' WHERE id = 2;
DELETE FROM bv523a.t WHERE id = 3;
INSERT INTO bv523a.h VALUES ('fresh','1');
DELETE FROM bv523a.h WHERE a = 'gone';`
	mariaSetup(t, db, ddl)
	before := mariaValue(t, `SELECT CONCAT(id, ':', v, ':', IFNULL(note, '-'), ':', IFNULL(amount, '-'), ':', IFNULL(seen_at, '-'), ':', IFNULL(HEX(raw), '-'), ':', IFNULL(doc, '-')) FROM bv523a.t
UNION ALL SELECT CONCAT('h:', a, ':', b) FROM bv523a.h ORDER BY 1`)
	mariaSQL(t, dml)
	path := mariaIncidentBinlog(t)

	refuse, stderr, err := executeFlashbackLikeMain(t, path, "--include-schema", db)
	if err != nil {
		t.Fatalf("flashback: %v\n%s", err, stderr)
	}
	if strings.Contains(stderr, "mariadb_apply_unsupported") {
		t.Fatalf("MariaDB binlog still warns:\n%s", stderr)
	}
	guardScript, guardErr, err := executeFlashbackLikeMain(t, path, "--include-schema", db, "--conflict", "guard")
	if err != nil || guardErr != "" && strings.Contains(guardErr, "Error:") {
		t.Fatalf("flashback --conflict guard: %v\n%s", err, guardErr)
	}
	if !strings.Contains(refuse, "LIMIT 1") {
		t.Fatal("refuse script lost the no-primary-key row limit")
	}
	refuseApply, guardApply := mariaVerified(t, refuse), mariaVerified(t, guardScript)

	rows := func(t *testing.T) string {
		t.Helper()
		return mariaValue(t, `SELECT CONCAT(id, ':', v, ':', IFNULL(note, '-'), ':', IFNULL(amount, '-'), ':', IFNULL(seen_at, '-'), ':', IFNULL(HEX(raw), '-'), ':', IFNULL(doc, '-')) FROM bv523a.t
UNION ALL SELECT CONCAT('h:', a, ':', b) FROM bv523a.h ORDER BY 1`)
	}
	reset := func(t *testing.T) {
		t.Helper()
		// The binlog is already copied, so rebuilding the tables and replaying
		// the incident is safe and makes every subtest start from the same rows.
		mariaSQL(t, "DROP TABLE IF EXISTS bv523a.t, bv523a.h;\n"+ddl+"\n"+dml)
		if got := rows(t); !strings.Contains(got, "2:20:-:20.25") || strings.Contains(got, "3:3:三") {
			t.Fatalf("reset did not reach the incident state:\n%s", got)
		}
	}
	run := func(t *testing.T, force bool, apply string) string {
		t.Helper()
		out, err := mariaRun(t, force, apply)
		if err != nil {
			t.Fatalf("apply: %v\n%s", err, out)
		}
		return out
	}

	t.Run("refuse", func(t *testing.T) {
		out := run(t, false, refuseApply)
		if !hasOutputLine(out, "binlogviz: undo committed, 5 statements") || strings.Contains(out, "undo rolled back") {
			t.Fatalf("clean apply did not print the commit line:\n%s", out)
		}
		if got := rows(t); got != before {
			t.Fatalf("undo did not restore the rows\nwant:\n%s\ngot:\n%s\n%s", before, got, out)
		}
		if n := mariaRoutines(t); n != "0" {
			t.Fatalf("%s routines left behind", n)
		}
	})
	t.Run("refuse_force", func(t *testing.T) {
		reset(t)
		out := run(t, true, refuseApply)
		if !hasOutputLine(out, "binlogviz: undo committed, 5 statements") {
			t.Fatalf("--force clean apply did not print the commit line:\n%s", out)
		}
		if got := rows(t); got != before {
			t.Fatalf("--force undo did not restore the rows\nwant:\n%s\ngot:\n%s", before, got)
		}
	})
	t.Run("guard_skips_the_raced_row", func(t *testing.T) {
		reset(t)
		mariaSQL(t, "UPDATE bv523a.t SET note = 'raced' WHERE id = 2")
		out := run(t, false, guardApply)
		if !hasOutputLine(out, "binlogviz: undo committed with skips, 4 applied, 1 skipped") || !hasOutputLine(out, "binlogviz: undo skipped, 1 rows") || cleanCommit.MatchString(out) {
			t.Fatalf("guard apply did not print the skip line:\n%s", out)
		}
		got := rows(t)
		if !strings.Contains(got, "2:20:raced") {
			t.Fatalf("the raced row was overwritten:\n%s", got)
		}
		if !strings.Contains(got, "3:3:三") || strings.Contains(got, "4:4:four") {
			t.Fatalf("the other undos did not land:\n%s", got)
		}
	})
	t.Run("guard_force", func(t *testing.T) {
		reset(t)
		mariaSQL(t, "UPDATE bv523a.t SET note = 'raced' WHERE id = 2")
		out := run(t, true, guardApply)
		if !hasOutputLine(out, "binlogviz: undo committed with skips, 4 applied, 1 skipped") || !hasOutputLine(out, "binlogviz: undo skipped, 1 rows") {
			t.Fatalf("guard --force apply did not print the skip line:\n%s", out)
		}
	})
	t.Run("guard_all_skipped", func(t *testing.T) {
		reset(t)
		mariaSQL(t, `UPDATE bv523a.t SET note = 'raced' WHERE id = 2;
DELETE FROM bv523a.t WHERE id = 4;
INSERT INTO bv523a.t VALUES (3, 3, 'back', 3.00, '2026-01-03 00:00:00.000', X'03', '{"k":3}');
INSERT INTO bv523a.h VALUES ('gone','0');
DELETE FROM bv523a.h WHERE a = 'fresh';`)
		out := run(t, false, guardApply)
		if !hasOutputLine(out, "binlogviz: undo skipped, 5 rows") || cleanCommit.MatchString(out) || skipCommit.MatchString(out) {
			t.Fatalf("an apply that only skipped printed success:\n%s", out)
		}
	})
	t.Run("same_session_resets_apply_counts", func(t *testing.T) {
		reset(t)
		out := run(t, true, guardApply+mariaVerified(t, guardScript))
		if len(cleanCommit.FindAllString(out, -1)) != 1 || !hasOutputLine(out, "binlogviz: undo committed, 5 statements") || !hasOutputLine(out, "binlogviz: undo skipped, 5 rows") || skipCommit.MatchString(out) {
			t.Fatalf("one apply's counts leaked into the next:\n%s", out)
		}
		if got := rows(t); got != before {
			t.Fatalf("same-session retry did not preserve restored rows:\n%s", got)
		}
	})
}

// TestMariaDBPublishedScriptDoesNotCommit applies the file itself, without
// verify: it must change no row, leave no routine, and exit non-zero.
func TestMariaDBPublishedScriptDoesNotCommit(t *testing.T) {
	mariaE2E(t)
	const db = "bv523b"
	mariaSetup(t, db, `CREATE TABLE bv523b.t (id INT NOT NULL PRIMARY KEY, v INT NOT NULL);
INSERT INTO bv523b.t VALUES (1,1),(2,2);`)
	before := mariaValue(t, "SELECT CONCAT(id, ':', v) FROM bv523b.t ORDER BY id")
	mariaSQL(t, "UPDATE bv523b.t SET v = 30 WHERE id = 1; UPDATE bv523b.t SET v = 40 WHERE id = 2;")
	incident := mariaValue(t, "SELECT CONCAT(id, ':', v) FROM bv523b.t ORDER BY id")
	path := mariaIncidentBinlog(t)
	script, stderr, err := executeFlashbackLikeMain(t, path, "--include-schema", db)
	if err != nil {
		t.Fatalf("flashback: %v\n%s", err, stderr)
	}
	if _, err := guard.Verify(strings.NewReader(script)); err != nil {
		t.Fatalf("the published file is not intact: %v", err)
	}
	out, err := mariaRun(t, false, script)
	if err == nil {
		t.Fatalf("the published file exited 0:\n%s", out)
	}
	if !strings.Contains(out, "no commit trailer") || cleanCommit.MatchString(out) {
		t.Fatalf("published apply:\n%s", out)
	}
	if got := mariaValue(t, "SELECT CONCAT(id, ':', v) FROM bv523b.t ORDER BY id"); got != incident {
		t.Fatalf("the published file changed rows\nwant:\n%s\ngot:\n%s", incident, got)
	}
	if n := mariaRoutines(t); n != "0" {
		t.Fatalf("%s routines left behind", n)
	}
	if out := mariaSQL(t, mariaVerified(t, script)); !cleanCommit.MatchString(out) {
		t.Fatalf("the verified apply did not commit:\n%s", out)
	}
	if got := mariaValue(t, "SELECT CONCAT(id, ':', v) FROM bv523b.t ORDER BY id"); got != before {
		t.Fatalf("verified apply\nwant:\n%s\ngot:\n%s", before, got)
	}
}

// TestMariaDBStatementFailureRollsBack is ADR 0014 row 2 on MariaDB. A
// statement error, a duplicate key, and a zero-row keyed undo each roll the
// one undo transaction back: no row of the script changes, the real errno is
// reported, and the nonce procedure is gone, with and without --force.
func TestMariaDBStatementFailureRollsBack(t *testing.T) {
	mariaE2E(t)
	const db = "bv523c"
	const ddl = `CREATE TABLE bv523c.t (id INT NOT NULL PRIMARY KEY, v INT NOT NULL);
CREATE TABLE bv523c.u (id INT NOT NULL PRIMARY KEY, v INT NOT NULL);
INSERT INTO bv523c.t VALUES (1,1);
INSERT INTO bv523c.u VALUES (1,1);`
	cases := []struct{ name, incident, breakage, want string }{
		{"missing_table", "UPDATE bv523c.u SET v = 9 WHERE id = 1", "DROP TABLE bv523c.u", "1146"},
		{"missing_column", "UPDATE bv523c.u SET v = 9 WHERE id = 1", "ALTER TABLE bv523c.u DROP COLUMN v", "1054"},
		{"duplicate_key", "DELETE FROM bv523c.u WHERE id = 1", "INSERT INTO bv523c.u VALUES (1, 7)", "1062"},
		{"zero_row_keyed", "UPDATE bv523c.u SET v = 9 WHERE id = 1", "DELETE FROM bv523c.u WHERE id = 1", "45000"},
	}
	for _, force := range []bool{false, true} {
		for _, tc := range cases {
			name := tc.name
			if force {
				name += "_force"
			}
			t.Run(name, func(t *testing.T) {
				mariaSetup(t, db, ddl)
				mariaSQL(t, tc.incident+";\nUPDATE bv523c.t SET v = 9 WHERE id = 1;")
				path := mariaIncidentBinlog(t)
				script, stderr, err := executeFlashbackLikeMain(t, path, "--include-schema", db)
				if err != nil {
					t.Fatalf("flashback: %v\n%s", err, stderr)
				}
				apply := mariaVerified(t, script)
				mariaSQL(t, tc.breakage)
				out, err := mariaRun(t, force, apply)
				if !strings.Contains(out, "binlogviz: undo rolled back, no rows changed") {
					t.Fatalf("no rollback line (err %v):\n%s", err, out)
				}
				if !strings.Contains(out, "(ERROR "+tc.want+": ") || !strings.Contains(out, "ERROR 1231") {
					t.Fatalf("rollback line lacks ERROR %s:\n%s", tc.want, out)
				}
				if !force && err == nil {
					t.Fatal("the client exited 0 without --force")
				}
				if cleanCommit.MatchString(out) {
					t.Fatalf("a failed apply printed the commit line:\n%s", out)
				}
				if got := mariaValue(t, "SELECT v FROM bv523c.t WHERE id = 1"); got != "9" {
					t.Fatalf("the rollback committed t: v=%s\n%s", got, out)
				}
				if n := mariaRoutines(t); n != "0" {
					t.Fatalf("%s routines left behind", n)
				}
				if xa := mariaValue(t, "XA RECOVER"); xa != "" {
					t.Fatalf("a prepared XA transaction survived: %s", xa)
				}
			})
		}
	}
}

// TestMariaDBPreXAFailureStaysPoisoned is ADR 0014's grant invariant on
// MariaDB: a failure before XA START, here a missing ALTER ROUTINE, leaves the
// flag at 0, so --force still commits nothing.
func TestMariaDBPreXAFailureStaysPoisoned(t *testing.T) {
	mariaE2E(t)
	const db = "bv523d"
	mariaSetup(t, db, `CREATE TABLE bv523d.t (id INT NOT NULL PRIMARY KEY, v INT NOT NULL);
INSERT INTO bv523d.t VALUES (1,1);`)
	mariaSQL(t, "UPDATE bv523d.t SET v = 9 WHERE id = 1")
	path := mariaIncidentBinlog(t)
	script, stderr, err := executeFlashbackLikeMain(t, path, "--include-schema", db)
	if err != nil {
		t.Fatalf("flashback: %v\n%s", err, stderr)
	}
	if strings.Contains(script, "GET STACKED DIAGNOSTICS") {
		t.Fatalf("a MariaDB binlog rendered the MySQL procedure:\n%s", script)
	}
	apply := mariaVerified(t, script)
	mariaSQL(t, `DROP USER IF EXISTS 'bv523'@'%';
CREATE USER 'bv523'@'%' IDENTIFIED BY 'bv523pw';
GRANT SELECT, INSERT, UPDATE, DELETE ON bv523d.* TO 'bv523'@'%';
GRANT CREATE, CREATE ROUTINE ON binlogviz.* TO 'bv523'@'%';`)
	t.Cleanup(func() { _, _ = mariaRun(t, true, "DROP USER IF EXISTS 'bv523'@'%';") })

	for _, force := range []bool{false, true} {
		name := "missing_alter_routine"
		if force {
			name += "_force"
		}
		t.Run(name, func(t *testing.T) {
			mariaSQL(t, "DROP DATABASE IF EXISTS binlogviz")
			out, err := mariaRunAs(t, "bv523", "bv523pw", force, apply)
			if !force {
				if err == nil || !strings.Contains(out, "ERROR 1370") {
					t.Fatalf("client did not stop on the missing grant:\n%s", out)
				}
			} else if !strings.Contains(out, "ERROR 1370") || !strings.Contains(out, "undo rolled back") {
				t.Fatalf("--force lost the pre-XA failure:\n%s", out)
			}
			if cleanCommit.MatchString(out) {
				t.Fatalf("a pre-XA failure printed the commit line:\n%s", out)
			}
			if got := mariaValue(t, "SELECT v FROM bv523d.t WHERE id = 1"); got != "9" {
				t.Fatalf("a pre-XA failure committed the undo: v=%s\n%s", got, out)
			}
		})
	}
}

// TestMariaDBTruncatedFileStopsImplicitly is ADR 0014 row 7 on MariaDB: a cut
// prefix followed by BEGIN, DDL, or a second script in the same session is
// ERROR 1399 and commits nothing.
func TestMariaDBTruncatedFileStopsImplicitly(t *testing.T) {
	mariaE2E(t)
	const db = "bv523e"
	const dml = "UPDATE bv523e.t SET v = 30 WHERE id = 1;\nUPDATE bv523e.t SET v = 40 WHERE id = 2;"
	mariaSetup(t, db, `CREATE TABLE bv523e.t (id INT NOT NULL PRIMARY KEY, v INT NOT NULL);
INSERT INTO bv523e.t VALUES (1,1),(2,2);`)
	mariaSQL(t, dml)
	path := mariaIncidentBinlog(t)
	script, stderr, err := executeFlashbackLikeMain(t, path, "--include-schema", db)
	if err != nil {
		t.Fatalf("flashback: %v\n%s", err, stderr)
	}
	cut := cutFlashbackBefore(t, script, "-- binlogviz-trailer")
	mid := cutFlashbackMidUndo(t, script)
	incident := mariaValue(t, "SELECT CONCAT(id, ':', v) FROM bv523e.t ORDER BY id")
	for _, tc := range []struct{ name, body string }{
		{"cut_then_begin", cut + "BEGIN;\n"},
		{"cut_then_ddl", cut + "CREATE TABLE bv523e.noise (id INT);\n"},
		{"cut_then_script", cut + script},
		{"cut_mid_then_begin", mid + "BEGIN;\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mariaSQL(t, dml)
			out, _ := mariaRun(t, false, tc.body)
			if !strings.Contains(out, "ERROR 1399") {
				t.Fatalf("the implicit commit was not refused:\n%s", out)
			}
			if got := mariaValue(t, "SELECT CONCAT(id, ':', v) FROM bv523e.t ORDER BY id"); got != incident {
				t.Fatalf("a cut prefix committed\nwant:\n%s\ngot:\n%s\n%s", incident, got, out)
			}
		})
	}
	t.Run("force_cut_then_verified_script", func(t *testing.T) {
		out, _ := mariaRun(t, true, mid+mariaVerified(t, script))
		if !strings.Contains(out, "ERROR 1399") || cleanCommit.MatchString(out) {
			t.Fatalf("a second script ran over an active XA:\n%s", out)
		}
		if got := mariaValue(t, "SELECT CONCAT(id, ':', v) FROM bv523e.t ORDER BY id"); got != incident {
			t.Fatalf("the second script changed rows: %s", got)
		}
	})
	t.Run("duplicate_xa_start_leaves_read_only", func(t *testing.T) {
		xa := regexp.MustCompile(`(?m)^ +XA START '([0-9a-f]{16})';`).FindStringSubmatch(script)
		if xa == nil {
			t.Fatal("script is missing its XA identifier")
		}
		holdMariaXA(t, xa[1])
		out, _ := mariaRun(t, true, mariaVerified(t, script)+"INSERT INTO bv523e.t VALUES (3, 3);\n")
		if !strings.Contains(out, "undo rolled back") || !strings.Contains(out, "ERROR 1792") || cleanCommit.MatchString(out) {
			t.Fatalf("a failed XA START did not leave the session read-only:\n%s", out)
		}
		if got := mariaValue(t, "SELECT CONCAT(id, ':', v) FROM bv523e.t ORDER BY id"); got != incident {
			t.Fatalf("the failed XA START let a write through: %s", got)
		}
	})
}

// holdMariaXA keeps an empty active XA open until the subtest disconnects.
func holdMariaXA(t *testing.T, xid string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	args := mariaClientArgs(t)
	cmd := exec.CommandContext(ctx, args[0], append(args[1:], "--batch", "-N", "--unbuffered")...)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = in.Close()
		if err := cmd.Wait(); err != nil {
			t.Error(err)
		}
	})
	if _, err := fmt.Fprintf(in, "XA START '%s';\nSELECT 'active';\n", xid); err != nil {
		t.Fatal(err)
	}
	if line, err := bufio.NewReader(out).ReadString('\n'); err != nil || line != "active\n" {
		t.Fatalf("failed to start competing XA: %q, %v", line, err)
	}
}

func hasOutputLine(output, line string) bool {
	return strings.Contains("\n"+output+"\n", "\n"+line+"\n")
}

// TestMariaDBCrossFlavorStop keeps the two dialects apart. A MySQL-dialect
// script fed to MariaDB stops with ERROR 1231 and the reason before any undo
// runs or any procedure is created, with and without --force. A MariaDB-dialect
// script carries the mirror-image stop for MySQL.
func TestMariaDBCrossFlavorStop(t *testing.T) {
	mariaE2E(t)
	mariaSQL(t, "CREATE DATABASE IF NOT EXISTS shop; CREATE TABLE shop.heap (id INT, note VARCHAR(32));")
	t.Cleanup(func() { mariaSQL(t, "DROP TABLE shop.heap; DROP DATABASE IF EXISTS binlogviz;") })
	script, stderr, err := executeFlashbackLikeMain(t, mustFixturePath(t, "mysql-8.4.11-wide-full.binlog"), "--include-table", "shop.heap")
	if err != nil {
		t.Fatalf("flashback: %v\n%s", err, stderr)
	}
	if !strings.Contains(script, guard.MariaDBStopSQL()) {
		t.Fatalf("a MySQL binlog script lost its MariaDB stop:\n%s", script)
	}
	apply := mariaVerified(t, script)
	mariaSQL(t, "DROP DATABASE IF EXISTS binlogviz")
	for _, force := range []bool{false, true} {
		name := "mysql_script_on_mariadb"
		if force {
			name += "_force"
		}
		t.Run(name, func(t *testing.T) {
			out, err := mariaRun(t, force, apply)
			if !strings.Contains(out, "ERROR 1231") || !strings.Contains(out, guard.MariaDBStopMessage) {
				t.Fatalf("the stop did not raise its reason:\n%s", out)
			}
			if got := mariaValue(t, "SELECT COUNT(*) FROM shop.heap"); got != "0" {
				t.Fatalf("the cross-flavor script inserted %s rows", got)
			}
			if cleanCommit.MatchString(out) {
				t.Fatalf("a stopped script printed the commit line:\n%s", out)
			}
			if !force && err == nil {
				t.Fatal("the client exited 0 without --force")
			}
			if n := mariaRoutines(t); n != "0" {
				t.Fatalf("the stop let %s procedures be created", n)
			}
			if force && !strings.Contains(out, "ERROR 1235") {
				t.Fatalf("--force lost the stop reason in the rollback line:\n%s", out)
			}
		})
	}

	mariaScript, stderr, err := executeFlashbackLikeMain(t, mustFixturePath(t, "mariadb-10.11.19-wide-full.binlog"), "--schema-file", writeVersionMatrixSchema(t, "longtext"))
	if err != nil {
		t.Fatalf("MariaDB flashback: %v\n%s", err, stderr)
	}
	if !strings.Contains(mariaScript, guard.MySQLStopSQL()) || strings.Contains(mariaScript, guard.MariaDBStopSQL()) {
		t.Fatalf("a MariaDB binlog script must stop on MySQL:\n%s", mariaScript)
	}
	if !strings.Contains(mariaScript, guard.MySQLStopMessage) || strings.Contains(guard.MySQLStopMessage, ",") {
		t.Fatalf("the MySQL stop message is %q", guard.MySQLStopMessage)
	}
}

// TestMariaDBGuardMismatchIsReadOnly is ADR 0014's guard on MariaDB: a schema
// mismatch fails SET sql_mode with ERROR 1231 and leaves the session read-only,
// so the statement a `--force` client sends next is ERROR 1792. A matching
// target commits.
func TestMariaDBGuardMismatchIsReadOnly(t *testing.T) {
	mariaE2E(t)
	mariaSQL(t, `
DROP DATABASE IF EXISTS bv523g;
CREATE DATABASE bv523g;
CREATE TABLE bv523g.t (id INT NOT NULL PRIMARY KEY, v INT NOT NULL);
INSERT INTO bv523g.t VALUES (1,1);
DROP DATABASE IF EXISTS binlogviz;`)
	t.Cleanup(func() { _, _ = mariaRun(t, true, "DROP DATABASE IF EXISTS bv523g; DROP DATABASE IF EXISTS binlogviz;") })
	apply := mariaVerified(t, mariaGuardScript(t, "gen"))

	out, err := mariaRun(t, true, apply+"\nINSERT INTO bv523g.t VALUES (2, 2);\n")
	if !strings.Contains(out, "schema file does not match the target: bv523g.t.gen") || !strings.Contains(out, "ERROR 1231") {
		t.Fatalf("the guard did not name the mismatch (err %v):\n%s", err, out)
	}
	if !strings.Contains(out, "ERROR 1792") {
		t.Fatalf("the session was not left read-only:\n%s", out)
	}
	if cleanCommit.MatchString(out) {
		t.Fatalf("a mismatched guard printed the commit line:\n%s", out)
	}
	if got := mariaValue(t, "SELECT COUNT(*) FROM bv523g.t"); got != "1" {
		t.Fatalf("the guard let a write through: %s rows\n%s", got, out)
	}

	mariaSQL(t, "DROP TABLE bv523g.t")
	mariaSQL(t, "CREATE TABLE bv523g.t (id INT NOT NULL PRIMARY KEY, v INT NOT NULL, gen INT AS (v * 2) STORED)")
	mariaSQL(t, "INSERT INTO bv523g.t (id, v) VALUES (1, 1)")
	out, err = mariaRun(t, false, apply)
	if err != nil || !cleanCommit.MatchString(out) {
		t.Fatalf("a matching guard did not commit (err %v):\n%s", err, out)
	}
	if got := mariaValue(t, "SELECT CONCAT(v, ':', gen) FROM bv523g.t WHERE id = 1"); got != "0:0" {
		t.Fatalf("the guarded undo did not land: %s", got)
	}
}

// mariaGuardScript is a MariaDB-dialect script whose guard names one column.
func mariaGuardScript(t *testing.T, col string) string {
	t.Helper()
	g := guard.NewMariaDB([]guard.Col{{Schema: "bv523g", Table: "t", Column: col}})
	var b strings.Builder
	err := g.Write(&b, func(emit func(guard.Piece) error) error {
		for i, stmt := range []string{
			"SET @binlogviz_saved_mode = @@SESSION.sql_mode, SESSION sql_mode = REPLACE(REPLACE(@@SESSION.sql_mode, 'PAD_CHAR_TO_FULL_LENGTH', ''), 'NO_BACKSLASH_ESCAPES', '')",
			"SET NAMES utf8mb4",
			"SET time_zone = '+00:00'",
			"SET @binlogviz_bad = NULL",
			"SET @binlogviz_txn = 0",
			"SET @binlogviz_next_mode = NULL",
		} {
			text := stmt + ";\n"
			if i == 0 {
				text = stmt + ";"
			}
			if err := emit(guard.Piece{Kind: guard.PieceRaw, Text: text}); err != nil {
				return err
			}
			if i == 0 {
				if err := emit(guard.Piece{Kind: guard.PieceRaw, Text: g.StopSQL()}); err != nil {
					return err
				}
			}
		}
		for _, p := range []guard.Piece{
			{Kind: guard.PieceRaw, Text: g.Header()},
			{Kind: guard.PieceRaw, Text: g.ProcedureSQL()},
			{Kind: guard.PieceRaw, Text: g.UndoOpenSQL()},
			{Kind: guard.PieceStmt, Text: "SET @binlogviz_txn = 1"},
			{Kind: guard.PieceStmt, Text: fmt.Sprintf("E\nUPDATE `bv523g`.`t` SET `v` = 0 WHERE `id` <=> 1 AND %s", g.RowCond())},
		} {
			if err := emit(p); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return b.String()
}
