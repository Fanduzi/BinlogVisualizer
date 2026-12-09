package binlogviz

import (
	"binlogviz/internal/mysqlexpr"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestFlashbackRoundTripMySQL80(t *testing.T) {
	if os.Getenv("BINLOGVIZ_FLASHBACK_E2E") == "" {
		t.Skip("set BINLOGVIZ_FLASHBACK_E2E=1 to round-trip on a local MySQL server")
	}
	forceEnglishRuntimeOutput(t)
	if _, err := exec.LookPath("sudo"); err != nil && os.Getenv("BINLOGVIZ_MYSQL") == "" {
		t.Fatal("BINLOGVIZ_FLASHBACK_E2E requires sudo mysql or BINLOGVIZ_MYSQL")
	}

	vars := e2eMySQL(t, "SELECT @@log_bin, @@binlog_format, @@binlog_row_image, @@binlog_row_metadata, @@gtid_mode, @@version")
	fields := strings.Fields(vars)
	if len(fields) < 6 || fields[0] != "1" || fields[1] != "ROW" || fields[2] != "FULL" || fields[3] != "FULL" || fields[4] != "ON" || !e2eMySQL80plus(fields[5]) {
		t.Fatalf("server is not MySQL 8.0 or newer with ROW/GTID/FULL: %s", vars)
	}

	mode := e2eMySQL(t, "SELECT @@SESSION.sql_mode")
	if !strings.Contains(mode, "STRICT_TRANS_TABLES") && !strings.Contains(mode, "STRICT_ALL_TABLES") {
		t.Fatalf("server sql_mode is not strict: %s", mode)
	}

	const checksumSQL = "CHECKSUM TABLE shop.wide, shop.heap, shop.jdoc, shop.jheap, shop.chars, shop.gen, shop.es, shop.cj, shop.yearnum"
	e2eResetBinlogs(t, fields[5])
	e2eMySQL(t, readTestdata(t, "flashback_setup.sql"))
	beforeSum := e2eMySQL(t, checksumSQL)
	beforeRows := e2eMySQL(t, flashbackOrderSQL)
	genBefore := e2eMySQL(t, "CHECKSUM TABLE shop.gen")
	cjBefore := e2eMySQL(t, "CHECKSUM TABLE shop.cj")
	esBefore := e2eMySQL(t, "CHECKSUM TABLE shop.es")
	yearBefore := e2eMySQL(t, "CHECKSUM TABLE shop.yearnum")
	executed := e2eGTIDSet(e2eMySQL(t, "SELECT @@GLOBAL.gtid_executed"))
	e2eMySQL(t, "FLUSH LOGS")
	e2eMySQL(t, readTestdata(t, "flashback_incident.sql"))
	afterSum := e2eMySQL(t, checksumSQL)
	if afterSum == beforeSum {
		t.Fatalf("incident did not change checksums:\n%s", afterSum)
	}
	e2eMySQL(t, "FLUSH LOGS")

	datadir := strings.TrimSpace(e2eMySQL(t, "SELECT @@datadir"))
	names := binlogNames(t, e2eMySQL(t, "SHOW BINARY LOGS"))
	dir := t.TempDir()
	closed := make([]string, 0, len(names)-1)
	for _, name := range names[:len(names)-1] {
		dst := dir + "/" + name
		e2eCopy(t, datadir+"/"+name, dst)
		closed = append(closed, dst)
	}
	incidentPath := closed[len(closed)-1]
	if !binlogHasEventType(t, incidentPath, transactionPayloadEventType) {
		t.Fatal("incident binlog has no TRANSACTION_PAYLOAD_EVENT; binlog_transaction_compression did not wrap the JSON delete")
	}

	genSQL, cjSQL, esSQL := prepareFlashbackRoundTripSQL(t, dir, incidentPath)

	sql, stderr, err := executeFlashbackLikeMain(t, append(closed, "--exclude-gtids", executed)...)
	if err != nil {
		t.Fatalf("flashback exclude %s: %v\n%s", executed, err, stderr)
	}
	assertRoundTripFlashbackSQL(t, sql)
	e2eMySQL(t, committingFlashback(t, sql))
	restored := e2eMySQL(t, checksumSQL)
	if restored != beforeSum {
		t.Fatalf("checksum\nbefore:\n%s\nafter incident:\n%s\nrestored:\n%s", beforeSum, afterSum, restored)
	}
	rows := e2eMySQL(t, flashbackOrderSQL)
	if rows != beforeRows {
		t.Fatalf("ordered rows\nbefore:\n%s\nrestored:\n%s", beforeRows, rows)
	}

	e2eMySQL(t, `
START TRANSACTION;
UPDATE shop.gen SET base = 11 WHERE id = 1;
DELETE FROM shop.gen WHERE id = 2;
INSERT INTO shop.gen (id, base) VALUES (4, 40);
COMMIT;`)
	e2eMySQL(t, committingFlashback(t, genSQL))
	if got := e2eMySQL(t, "CHECKSUM TABLE shop.gen"); got != genBefore {
		t.Fatalf("gen checksum\nbefore:\n%s\nrestored:\n%s", genBefore, got)
	}

	e2eMySQL(t, "DELETE FROM shop.cj")
	e2eMySQL(t, committingFlashback(t, cjSQL))
	if got := e2eMySQL(t, "CHECKSUM TABLE shop.cj"); got != cjBefore {
		t.Fatalf("cj checksum\nbefore:\n%s\nrestored:\n%s", cjBefore, got)
	}

	e2eMySQL(t, "DELETE FROM shop.es")
	e2eMySQL(t, committingFlashback(t, esSQL))
	if got := e2eMySQL(t, "CHECKSUM TABLE shop.es"); got != esBefore {
		t.Fatalf("strict es checksum\nbefore:\n%s\nrestored:\n%s", esBefore, got)
	}
	e2eMySQL(t, "DELETE FROM shop.es")
	e2eMySQL(t, "SET SESSION sql_mode='';\n"+committingFlashback(t, esSQL))
	if got := e2eMySQL(t, "CHECKSUM TABLE shop.es"); got != esBefore {
		t.Fatalf("non-strict es checksum\nbefore:\n%s\nrestored:\n%s", esBefore, got)
	}

	yearSQL, yearErr, err := executeFlashbackLikeMain(t, incidentPath, "--include-table", "shop.yearnum")
	if err != nil {
		t.Fatalf("year: %v\n%s", err, yearErr)
	}
	for _, needle := range []string{"4000000000", "3000000000", "18446744073709551615", "-9223372036854775808", "255", "-32768", "-12.5"} {
		if !strings.Contains(yearSQL, needle) {
			t.Fatalf("year sql missing %s:\n%s", needle, yearSQL)
		}
	}
	for _, bad := range []string{"-294967296", "-1294967296"} {
		if strings.Contains(yearSQL, bad) {
			t.Fatalf("year sql still has shifted value %s:\n%s", bad, yearSQL)
		}
	}
	yearSchema := filepath.Join(t.TempDir(), "yearnum.sql")
	yearSchemaBody := "USE `shop`;\n" + e2eMySQL(t, "SHOW CREATE TABLE shop.yearnum")
	if err := os.WriteFile(yearSchema, []byte(yearSchemaBody), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, yearSchemaErr, err := executeFlashbackLikeMain(t, incidentPath, "--include-table", "shop.yearnum", "--schema-file", yearSchema); err != nil {
		t.Fatalf("year schema file: %v\n%s\n%s", err, yearSchemaErr, yearSchemaBody)
	}
	for _, mode := range []struct{ name, prefix string }{
		{name: "strict", prefix: ""},
		{name: "non-strict", prefix: "SET SESSION sql_mode='';\n"},
	} {
		e2eMySQL(t, mode.prefix+yearIncidentReplay)
		if got := e2eMySQL(t, "CHECKSUM TABLE shop.yearnum"); got == yearBefore {
			t.Fatalf("%s year incident did not change checksum:\n%s", mode.name, got)
		}
		e2eMySQL(t, mode.prefix+committingFlashback(t, yearSQL))
		if got := e2eMySQL(t, "CHECKSUM TABLE shop.yearnum"); got != yearBefore {
			t.Fatalf("%s year checksum\nbefore:\n%s\nrestored:\n%s\nsql:\n%s", mode.name, yearBefore, got, yearSQL)
		}
	}

	flashbackSchemaMatchE2E(t)
	flashbackSchemaLayoutE2E(t)
	flashbackEnumZeroE2E(t)
	flashbackGeneratedExprE2E(t)
	flashbackGeneratedLossE2E(t)
	flashbackTargetGuardE2E(t)
	flashbackDecimalGeneratedE2E(t, mysqlexpr.EventDialect(fields[5], "mysql", 0).RoundsDecimalExpressions())
	flashbackGuardKeyMoveE2E(t)
}

// flashbackGuardKeyMoveE2E: one transaction moves keys 1..3 to
// 101..103, then a later one reuses key 2. The default policy refuses with
// exit 7. --conflict guard applies on MySQL 8.0 without ERROR 1062 or
// ERROR 1093: 101 and 103 move back, 102 stays, and the later row (2, 7) is
// kept.
func flashbackGuardKeyMoveE2E(t *testing.T) {
	t.Helper()
	const gtid = "b1a2c3d4-0270-4000-8000-000000000270:1"
	e2eMySQL(t, `
DROP TABLE IF EXISTS shop.pkmove;
CREATE TABLE shop.pkmove (id INT NOT NULL, v INT NOT NULL, PRIMARY KEY (id));
INSERT INTO shop.pkmove VALUES (1, 0), (2, 0), (3, 0);`)
	e2eMySQL(t, "FLUSH LOGS")
	e2eMySQL(t, "SET GTID_NEXT = '"+gtid+"';\nUPDATE shop.pkmove SET id = id + 100 WHERE id <= 3;\nSET GTID_NEXT = 'AUTOMATIC';")
	e2eMySQL(t, "INSERT INTO shop.pkmove VALUES (2, 7)")
	path := e2eIncidentBinlog(t)

	stdout, stderr, err := executeFlashbackLikeMain(t, path, "--include-gtids", gtid)
	if got := ExitCode(err); got != 7 || stdout != "" {
		t.Fatalf("default policy: exit %d, want 7; err=%v\nstdout:\n%s\nstderr:\n%s", got, err, stdout, stderr)
	}
	sql, stderr, err := executeFlashbackLikeMain(t, path, "--include-gtids", gtid, "--conflict", "guard")
	if err != nil {
		t.Fatalf("guard: %v\n%s", err, stderr)
	}
	if strings.Count(sql, "AS binlogviz_key)") != 3 {
		t.Fatalf("guard sql has no key check on every move-back:\n%s", sql)
	}
	if out, err := e2eMySQLResult(t, committingFlashback(t, sql)); err != nil {
		t.Fatalf("guard apply: %v\n%s\nsql:\n%s", err, out, sql)
	}
	got := strings.TrimSpace(e2eMySQL(t, "SELECT id, v FROM shop.pkmove ORDER BY id"))
	if want := "1\t0\n2\t7\n3\t0\n102\t0"; got != want {
		t.Fatalf("pkmove rows\ngot:\n%s\nwant:\n%s\nsql:\n%s", got, want, sql)
	}
}

// flashbackSchemaMatchE2E refuses a schema file that is newer than the incident table.
// The CREATE stays in the previous binlog, so the file is the only definition.
func flashbackSchemaMatchE2E(t *testing.T) {
	t.Helper()
	e2eMySQL(t, `
DROP TABLE IF EXISTS shop.stale;
CREATE TABLE shop.stale (
  id INT NOT NULL,
  a INT NULL,
  c INT NULL,
  PRIMARY KEY (id)
);
INSERT INTO shop.stale VALUES (1, 10, 99);`)
	e2eMySQL(t, "FLUSH LOGS")
	e2eMySQL(t, "DELETE FROM shop.stale WHERE id = 1")
	path := e2eIncidentBinlog(t)
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "generated",
			body: "USE `shop`;\nCREATE TABLE `stale` (\n  `id` int NOT NULL,\n  `a` int DEFAULT NULL,\n  `c` int GENERATED ALWAYS AS ((`a` + 1)) STORED,\n  PRIMARY KEY (`id`)\n);\n",
			want: "c is generated",
		},
		{
			name: "extra",
			body: "USE `shop`;\nCREATE TABLE `stale` (\n  `id` int NOT NULL,\n  `a` int DEFAULT NULL,\n  `c` int DEFAULT NULL,\n  `d` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n",
			want: "extra d",
		},
		{
			name: "missing",
			body: "USE `shop`;\nCREATE TABLE `stale` (\n  `id` int NOT NULL,\n  `a` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n",
			want: "missing c",
		},
		{
			name: "reordered",
			body: "USE `shop`;\nCREATE TABLE `stale` (\n  `id` int NOT NULL,\n  `c` int DEFAULT NULL,\n  `a` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n",
			want: "reordered",
		},
	}
	for _, tc := range cases {
		schema := filepath.Join(t.TempDir(), tc.name+".sql")
		if err := os.WriteFile(schema, []byte(tc.body), 0o644); err != nil {
			t.Fatal(err)
		}
		stdout, stderr, err := executeFlashbackLikeMain(t, path, "--schema-file", schema, "--include-table", "shop.stale")
		assertFlashbackRefused(t, stdout, stderr, err, "shop.stale")
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: error %v, want %q\nstderr:\n%s", tc.name, err, tc.want, stderr)
		}
		for _, hint := range []string{"does not match", "--include-table", "incident time"} {
			if !strings.Contains(err.Error(), hint) || strings.Contains(err.Error(), "cannot verify") {
				t.Fatalf("%s: error %v, want a real mismatch hint", tc.name, err)
			}
		}
	}
}

// flashbackSchemaLayoutE2E restores shop.gen and shop.wide from a plain mysqldump
// and from two SHOW CREATE TABLE rows that have no semicolon between them.
func flashbackSchemaLayoutE2E(t *testing.T) {
	t.Helper()
	const sumSQL = "CHECKSUM TABLE shop.gen, shop.wide"
	const mutate = `
START TRANSACTION;
UPDATE shop.gen SET base = 11 WHERE id = 1;
DELETE FROM shop.gen WHERE id = 2;
INSERT INTO shop.gen (id, base) VALUES (4, 40);
UPDATE shop.wide SET note = 'schema-file' WHERE id = 1 AND bucket = 1;
COMMIT;`
	restore := func(schemaPath, label string) {
		t.Helper()
		before := e2eMySQL(t, sumSQL)
		e2eMySQL(t, "FLUSH LOGS")
		e2eMySQL(t, mutate)
		path := e2eIncidentBinlog(t)
		sql, stderr, err := executeFlashbackLikeMain(t, path, "--schema-file", schemaPath, "--include-table", "shop.gen,shop.wide")
		if err != nil {
			t.Fatalf("%s: %v\n%s", label, err, stderr)
		}
		if strings.Contains(sql, "`virt`") || strings.Contains(sql, "`stor`") || !strings.Contains(sql, "shop`.`wide") {
			t.Fatalf("%s sql:\n%s\nstderr:\n%s", label, sql, stderr)
		}
		e2eMySQL(t, committingFlashback(t, sql))
		if got := e2eMySQL(t, sumSQL); got != before {
			t.Fatalf("%s checksum\nbefore:\n%s\nrestored:\n%s", label, before, got)
		}
	}

	dump := e2eTool(t, "mysqldump", []string{"--no-data", "--default-character-set=utf8mb4", "--set-gtid-purged=OFF", "shop"}, "")
	if !strings.Contains(dump, "Database: shop") || strings.Contains(dump, "\nUSE ") {
		t.Fatalf("mysqldump --no-data shop:\n%s", dump)
	}
	dumpPath := filepath.Join(t.TempDir(), "shop.sql")
	if err := os.WriteFile(dumpPath, []byte(dump), 0o644); err != nil {
		t.Fatal(err)
	}
	restore(dumpPath, "mysqldump")

	show := e2eMySQL(t, "SHOW CREATE TABLE shop.gen; SHOW CREATE TABLE shop.wide;")
	if strings.Count(show, "CREATE TABLE") < 2 || strings.Contains(show, "USE ") {
		t.Fatalf("show create:\n%s", show)
	}
	showPath := filepath.Join(t.TempDir(), "show.sql")
	if err := os.WriteFile(showPath, []byte(show), 0o644); err != nil {
		t.Fatal(err)
	}
	restore(showPath, "show create")
}

func flashbackEnumZeroE2E(t *testing.T) {
	t.Helper()
	e2eMySQL(t, `
DROP TABLE IF EXISTS shop.ezero;
CREATE TABLE shop.ezero (
  id INT NOT NULL,
  e ENUM('red','blue') NOT NULL,
  PRIMARY KEY (id)
);`)
	e2eMySQL(t, "SET SESSION sql_mode=''; INSERT INTO shop.ezero VALUES (1, 0), (2, 1);")
	before := e2eMySQL(t, "CHECKSUM TABLE shop.ezero")
	indexes := e2eMySQL(t, "SELECT id, e+0 FROM shop.ezero ORDER BY id")
	if indexes != "1\t0\n2\t1\n" && indexes != "1\t0\n2\t1" {
		t.Fatalf("enum indexes:\n%q", indexes)
	}
	e2eMySQL(t, "FLUSH LOGS")
	e2eMySQL(t, `
START TRANSACTION;
DELETE FROM shop.ezero WHERE id = 2;
DELETE FROM shop.ezero WHERE id = 1;
COMMIT;`)
	path := e2eIncidentBinlog(t)
	sql, stderr, err := executeFlashbackLikeMain(t, path, "--include-table", "shop.ezero")
	if err != nil {
		t.Fatalf("enum 0: %v\n%s", err, stderr)
	}
	const relax = "\nSET @binlogviz_next_mode = TRIM"
	if strings.Count(sql, "SET @binlogviz_next_mode = TRIM") != 2 || !strings.Contains(sql, relax) {
		t.Fatalf("enum 0 sql:\n%s", sql)
	}
	rest := sql[strings.Index(sql, relax):]
	zero := strings.Index(rest, "(1, 0)")
	one := strings.Index(rest, "(2, 1)")
	if zero < 0 || one < 0 || zero > one || strings.Contains(rest[zero:one], "SET @binlogviz_next_mode = TRIM") {
		t.Fatalf("enum 0 wrap:\n%s", sql)
	}
	for _, mode := range []struct {
		name    string
		prefix  string
		restore bool
	}{
		{name: "strict", restore: true},
		{name: "empty", prefix: "SET SESSION sql_mode='';\n", restore: true},
		{name: "no-backslash", prefix: "SET SESSION sql_mode='NO_BACKSLASH_ESCAPES';\n", restore: true},
		{name: "traditional", prefix: "SET SESSION sql_mode='TRADITIONAL';\n", restore: true},
	} {
		baseline := e2eSessionMode(t, mode.prefix+"DO 0;")
		e2eMySQL(t, "DELETE FROM shop.ezero")
		gotMode := e2eSessionMode(t, mode.prefix+committingFlashback(t, sql))
		if got := e2eMySQL(t, "CHECKSUM TABLE shop.ezero"); got != before {
			t.Fatalf("%s enum 0 checksum\nbefore:\n%s\nrestored:\n%s", mode.name, before, got)
		}
		if got := e2eMySQL(t, "SELECT id, e+0 FROM shop.ezero ORDER BY id"); got != indexes {
			t.Fatalf("%s enum 0 indexes\nbefore:\n%q\nrestored:\n%q", mode.name, indexes, got)
		}
		if mode.restore {
			if gotMode != baseline {
				t.Fatalf("%s sql_mode\nbefore: %q\nafter: %q", mode.name, baseline, gotMode)
			}
			if mode.name == "traditional" && !strings.Contains(gotMode, "TRADITIONAL") {
				t.Fatalf("traditional mode was not restored: %q", gotMode)
			}
			continue
		}
		if gotMode != "" {
			t.Fatalf("%s sql_mode = %q, want empty after the header strips NO_BACKSLASH_ESCAPES", mode.name, gotMode)
		}
	}
}

func e2eSessionMode(t *testing.T, sql string) string {
	t.Helper()
	out := e2eMySQL(t, sql+"\nSELECT CONCAT('MODE=[', @@SESSION.sql_mode, ']');")
	const marker = "MODE=["
	i := strings.Index(out, marker)
	if i < 0 {
		t.Fatalf("mode probe:\n%s", out)
	}
	rest := out[i+len(marker):]
	j := strings.IndexByte(rest, ']')
	if j < 0 {
		t.Fatalf("mode probe:\n%s", out)
	}
	return rest[:j]
}

// flashbackGeneratedExprE2E restores tables whose generated columns use JSON,
// UPPER, CONCAT, integer division, and DIV from a mysqldump --no-data taken at incident time.
func flashbackGeneratedExprE2E(t *testing.T) {
	t.Helper()
	e2eMySQL(t, `
DROP DATABASE IF EXISTS p160;
DROP DATABASE IF EXISTS p164;
CREATE DATABASE p160;
CREATE DATABASE p164;
CREATE TABLE p160.gen (
  id INT NOT NULL,
  j JSON,
  jv VARCHAR(20) AS (j->>'$.k') VIRTUAL,
  PRIMARY KEY (id)
);
CREATE TABLE p160.gen_nopk (
  a INT,
  v VARCHAR(10) AS (UPPER(a)) VIRTUAL
);
CREATE TABLE p160.names (
  id INT NOT NULL,
  first VARCHAR(40),
  last VARCHAR(40),
  full_name VARCHAR(80) AS (CONCAT(first, ' ', last)) STORED,
  PRIMARY KEY (id)
);
CREATE TABLE p164.ar (
  id INT NOT NULL,
  a INT,
  b INT,
  s1 INT AS ((a + b) * 3 - 1) STORED,
  s2 INT AS (a / 2) STORED,
  s3 BIGINT AS (-a * b) VIRTUAL,
  s4 INT AS (a DIV 2) VIRTUAL,
  PRIMARY KEY (id)
);
INSERT INTO p160.gen (id, j) VALUES (1, '{"k":"ab"}'), (2, '{"k":"cd"}');
INSERT INTO p160.gen_nopk (a) VALUES (1), (2);
INSERT INTO p160.names (id, first, last) VALUES (1, 'Ada', 'Lovelace'), (2, 'Grace', NULL);
INSERT INTO p164.ar (id, a, b) VALUES (1, 5, 7), (2, -5, NULL), (3, 4, 0);
`)
	stored := e2eMySQL(t, "SELECT id, a, b, s1, s2, s3, s4 FROM p164.ar ORDER BY id")
	const wantStored = "1\t5\t7\t35\t3\t-35\t2\n2\t-5\tNULL\tNULL\t-3\tNULL\t-2\n3\t4\t0\t11\t2\t0\t2"
	if strings.TrimSpace(stored) != wantStored {
		t.Fatalf("MySQL stored generated values:\n%q", stored)
	}
	const sumSQL = "CHECKSUM TABLE p160.gen, p160.gen_nopk, p160.names, p164.ar"
	before := e2eMySQL(t, sumSQL)
	e2eMySQL(t, "FLUSH LOGS")
	e2eMySQL(t, `
START TRANSACTION;
UPDATE p160.gen SET j = '{"k":"zz"}' WHERE id = 1;
DELETE FROM p160.gen WHERE id = 2;
INSERT INTO p160.gen (id, j) VALUES (3, '{"k":"new"}');
UPDATE p160.gen_nopk SET a = 9 WHERE a = 1;
DELETE FROM p160.gen_nopk WHERE a = 2;
INSERT INTO p160.gen_nopk (a) VALUES (8);
UPDATE p164.ar SET a = 9, b = 1 WHERE id = 1;
DELETE FROM p164.ar WHERE id = 2;
INSERT INTO p164.ar (id, a, b) VALUES (4, 8, 3);
UPDATE p160.names SET first = 'Augusta' WHERE id = 1;
DELETE FROM p160.names WHERE id = 2;
INSERT INTO p160.names (id, first, last) VALUES (3, 'Grace', 'Hopper');
COMMIT;`)
	if e2eMySQL(t, sumSQL) == before {
		t.Fatal("incident did not change generated-column checksums")
	}
	path := e2eIncidentBinlog(t)
	dump := e2eTool(t, "mysqldump", []string{
		"--no-data", "--default-character-set=utf8mb4", "--set-gtid-purged=OFF",
		"--databases", "p160", "p164",
	}, "")
	lowerDump := strings.ToLower(dump)
	if !strings.Contains(lowerDump, "json_extract") && !strings.Contains(dump, "->>") {
		t.Fatalf("dump missing json generated column:\n%s", dump)
	}
	if !strings.Contains(lowerDump, "upper") || !strings.Contains(lowerDump, "div") || !strings.Contains(lowerDump, "concat") {
		t.Fatalf("dump missing UPPER, DIV, or CONCAT:\n%s", dump)
	}
	dumpPath := filepath.Join(t.TempDir(), "generated.sql")
	if err := os.WriteFile(dumpPath, []byte(dump), 0o644); err != nil {
		t.Fatal(err)
	}
	sql, stderr, err := executeFlashbackLikeMain(t, path, "--schema-file", dumpPath, "--include-table", "p160.gen,p160.gen_nopk,p160.names,p164.ar")
	if err != nil {
		t.Fatalf("generated expr: %v\n%s\ndump:\n%s", err, stderr, dump)
	}
	if strings.Contains(stderr, "does not match") || strings.Contains(stderr, "cannot verify") || strings.Contains(stderr, "not verified") || strings.Contains(sql, "-- WARNING: generated column") {
		t.Fatalf("verifiable generated columns were not checked:\nstderr:\n%s\nsql:\n%s\ndump:\n%s", stderr, sql, dump)
	}
	for _, col := range []string{"`jv`", "`v`", "`s1`", "`s2`", "`s3`", "`s4`", "`full_name`"} {
		if sqlAssignsColumn(sql, col) {
			t.Fatalf("sql still assigns %s:\n%s", col, sql)
		}
	}
	if !strings.Contains(sql, "schema file does not match the target") || !strings.Contains(sql, "p160.gen.jv") || !guardBeforeFirstGTID(sql) {
		t.Fatalf("missing generated-column guard:\n%s", sql)
	}
	e2eMySQL(t, committingFlashback(t, sql))
	if got := e2eMySQL(t, sumSQL); got != before {
		t.Fatalf("generated checksum\nbefore:\n%s\nrestored:\n%s\nsql:\n%s", before, got, sql)
	}
}

// flashbackGeneratedLossE2E refuses a schema file that marks a real column as generated
// when the logged values contradict the expression. One file is a wrong-environment
// dump. The other is a post-ALTER dump used on the pre-ALTER binlog. Both exit 1
// with no SQL.
func flashbackGeneratedLossE2E(t *testing.T) {
	t.Helper()
	e2eMySQL(t, `
DROP DATABASE IF EXISTS p178;
DROP DATABASE IF EXISTS p178b;
CREATE DATABASE p178;
CREATE DATABASE p178b;
CREATE TABLE p178.t (
  id INT NOT NULL,
  x VARCHAR(20),
  c VARCHAR(20),
  n VARCHAR(20),
  PRIMARY KEY (id)
);
CREATE TABLE p178.cust (
  id INT NOT NULL,
  first VARCHAR(40),
  last VARCHAR(40),
  full_name VARCHAR(80),
  PRIMARY KEY (id)
);
INSERT INTO p178.t VALUES (1, 'abc', 'manual-1', 'n1'), (3, 'def', 'keep me', 'n3');
INSERT INTO p178.cust VALUES (1, 'Ada', 'Lovelace', 'Countess of Lovelace'), (3, 'Grace', 'Hopper', 'Rear Adm. Hopper');
CREATE TABLE p178b.t (
  id INT NOT NULL,
  x VARCHAR(20),
  c VARCHAR(20),
  PRIMARY KEY (id)
);
INSERT INTO p178b.t VALUES (1, 'abc', 'manual-1'), (2, 'def', 'keep');
`)
	e2eMySQL(t, "FLUSH LOGS")
	e2eMySQL(t, `
START TRANSACTION;
UPDATE p178.t SET c = 'oops' WHERE id = 1;
UPDATE p178.t SET c = NULL WHERE id = 3;
UPDATE p178.cust SET full_name = 'WRONG' WHERE id = 1;
UPDATE p178.cust SET full_name = NULL WHERE id = 3;
UPDATE p178b.t SET c = 'oops' WHERE id = 1;
DELETE FROM p178b.t WHERE id = 2;
COMMIT;`)
	path := e2eIncidentBinlog(t)
	wrong := "USE `p178`;\n" +
		"CREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `x` varchar(20) DEFAULT NULL,\n" +
		"  `c` varchar(20) GENERATED ALWAYS AS (upper(`x`)) STORED,\n" +
		"  `n` varchar(20) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`)\n);\n" +
		"CREATE TABLE `cust` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `first` varchar(40) DEFAULT NULL,\n" +
		"  `last` varchar(40) DEFAULT NULL,\n" +
		"  `full_name` varchar(80) GENERATED ALWAYS AS (concat(`first`,_utf8mb4' ',`last`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	wrongPath := filepath.Join(t.TempDir(), "wrong-env.sql")
	if err := os.WriteFile(wrongPath, []byte(wrong), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, table := range []struct{ name, want string }{
		{name: "p178.t", want: "manual-1"},
		{name: "p178.cust", want: "Countess"},
	} {
		stdout, stderr, err := executeFlashbackLikeMain(t, path, "--schema-file", wrongPath, "--include-table", table.name)
		assertFlashbackRefused(t, stdout, stderr, err, table.want)
		if !strings.Contains(err.Error(), table.name) || strings.Contains(err.Error(), "cannot verify") {
			t.Fatalf("%s: %v", table.name, err)
		}
	}

	e2eMySQL(t, "ALTER TABLE p178b.t CHANGE c c VARCHAR(20) GENERATED ALWAYS AS (UPPER(x)) STORED")
	dump := e2eTool(t, "mysqldump", []string{
		"--no-data", "--default-character-set=utf8mb4", "--set-gtid-purged=OFF",
		"--databases", "p178b",
	}, "")
	if !strings.Contains(strings.ToLower(dump), "upper") {
		t.Fatalf("post-alter dump missing UPPER:\n%s", dump)
	}
	dumpPath := filepath.Join(t.TempDir(), "post-alter.sql")
	if err := os.WriteFile(dumpPath, []byte(dump), 0o644); err != nil {
		t.Fatal(err)
	}
	stdout, stderr, err := executeFlashbackLikeMain(t, path, "--schema-file", dumpPath, "--include-table", "p178b.t")
	assertFlashbackRefused(t, stdout, stderr, err, "p178b.t")
	if !strings.Contains(strings.ToLower(err.Error()), "upper") || !strings.Contains(err.Error(), "manual-1") {
		t.Fatalf("post-alter contradiction: %v", err)
	}
}
