package binlogviz

import (
	"binlogviz/internal/guard"
	"bytes"
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestFlashbackSQLOnMySQL80FullFixture(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := mustFixturePath(t, "mysql-8.0.46-flashback-full.binlog")
	stdout, stderr, err := executeFlashbackLikeMain(t, path)
	if err != nil {
		t.Fatalf("flashback: %v\n%s", err, stderr)
	}
	if strings.Count(stderr, "Error:") != 0 {
		t.Fatalf("stderr:\n%s", stderr)
	}
	if !strings.Contains(stderr, "shop.wide") || !strings.Contains(stderr, "shop.heap") || !strings.Contains(stderr, "generated columns cannot be ruled out") {
		t.Fatalf("incident fixture warning:\n%s", stderr)
	}
	for _, want := range []string{
		"SET NAMES utf8mb4",
		"SET time_zone = '+00:00'",
		"-9223372036854775808",
		"18446744073709551615",
		"4294967295",
		"-2147483648",
		"-123456789012.3400",
		"2026-10-06 14:05:01.123456",
		"2026-10-06 14:05:01.500000",
		`it\'s "bad" \\ 雪`,
		"X'DEADBEEFFF00'",
		"X'00FFFE'",
		"JSON_OBJECT(",
		", 2, 5)",
		"WHERE `id` <=> 30 AND `bucket` <=> 9",
		"-- no primary key on shop.heap; this matches every column and LIMIT 1",
		"LIMIT 1",
		"-- gtid: ",
		"-- binlog: mysql-8.0.46-flashback-full.binlog:",
		"XA START",
		"-- binlogviz-trailer",
	} {
		if !flashbackScriptHas(stdout, want) {
			t.Fatalf("missing %q\n%s", want, stdout)
		}
	}
	// One transaction for the whole undo: the raw statement and its digest payload.
	if strings.Count(stdout, "XA START") != 2 || strings.Contains(stdout, "\nCOMMIT;\n") {
		t.Fatalf("transactions:\n%s", stdout)
	}
	undoLast := strings.Index(stdout, "DELETE FROM `shop`.`heap` WHERE `id` <=> 5")
	undoDelete := strings.Index(stdout, "18446744073709551615")
	if undoLast < 0 || undoDelete < 0 || undoLast > undoDelete {
		t.Fatalf("reverse order:\n%s", stdout)
	}
	if strings.Contains(stdout, "CREATE TABLE") || strings.Contains(stdout, "ALTER ") || strings.Contains(stdout, "DROP TABLE") {
		t.Fatalf("emitted DDL:\n%s", stdout)
	}

	onlyDelete, deleteErr, err := executeFlashbackLikeMain(t, path, "--dml", "delete")
	if err != nil {
		t.Fatalf("dml delete: %v", err)
	}
	if strings.Count(onlyDelete, "XA START") != 2 || !strings.Contains(onlyDelete, "18446744073709551615") || strings.Contains(onlyDelete, "`id` <=> 10") {
		t.Fatalf("dml delete kept the wrong rows:\n%s", onlyDelete)
	}
	if strings.Contains(deleteErr, "only partly undone") {
		t.Fatalf("dml delete warned:\n%s", deleteErr)
	}

	heap, heapErr, err := executeFlashbackLikeMain(t, path, "--include-table", "shop.heap")
	if err != nil {
		t.Fatalf("heap: %v", err)
	}
	if !strings.Contains(heapErr, "only partly undone") {
		t.Fatalf("split warning missing:\n%s", heapErr)
	}
	if strings.Contains(heap, "shop`.`wide") || !strings.Contains(heap, "shop`.`heap") {
		t.Fatalf("table filter:\n%s", heap)
	}

	pos := flashbackBinlogPos(t, stdout)
	narrow, _, err := executeFlashbackLikeMain(t, path, "--start-position", strconv.FormatInt(pos, 10))
	if err != nil {
		t.Fatalf("position: %v", err)
	}
	if strings.Count(narrow, "XA START") != 2 || !strings.Contains(narrow, "`id` <=> 5") || strings.Contains(narrow, "18446744073709551615") {
		t.Fatalf("position window:\n%s", narrow)
	}
}

func TestFlashbackSchemaFileClearsGeneratedWarning(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := mustFixturePath(t, "mysql-8.0.46-flashback-full.binlog")
	schema := filepath.Join(t.TempDir(), "wide.sql")
	if err := os.WriteFile(schema, []byte("USE `shop`;\n"+shopWideCreateSQL), 0o644); err != nil {
		t.Fatal(err)
	}
	stdout, stderr, err := executeFlashbackLikeMain(t, path, "--include-table", "shop.wide", "--schema-file", schema)
	if err != nil {
		t.Fatalf("schema file: %v\n%s", err, stderr)
	}
	if strings.Contains(stderr, "generated columns cannot be ruled out") || !strings.Contains(stdout, "18446744073709551615") {
		t.Fatalf("stdout:\n%s\nstderr:\n%s", stdout, stderr)
	}
}

func TestFlashbackSchemaFileRefusesMismatch(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := mustFixturePath(t, "mysql-8.0.46-flashback-full.binlog")
	dir := t.TempDir()
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "missing",
			body: "USE `shop`;\nCREATE TABLE `wide` (\n  `id` bigint NOT NULL,\n  `bucket` int NOT NULL,\n  PRIMARY KEY (`id`, `bucket`)\n);\n",
			want: "missing",
		},
		{
			name: "extra",
			body: "USE `shop`;\n" + strings.Replace(shopWideCreateSQL, "  PRIMARY KEY (id, bucket)\n", "  extra_col INT NULL,\n  PRIMARY KEY (id, bucket)\n", 1),
			want: "extra extra_col",
		},
		{
			name: "reordered",
			body: "USE `shop`;\n" + strings.Replace(shopWideCreateSQL, "  note VARCHAR(255) NULL,\n  raw BLOB NULL,\n", "  raw BLOB NULL,\n  note VARCHAR(255) NULL,\n", 1),
			want: "reordered",
		},
		{
			name: "generated",
			body: "USE `shop`;\n" + strings.Replace(shopWideCreateSQL, "  note VARCHAR(255) NULL,\n", "  note VARCHAR(255) GENERATED ALWAYS AS (1) VIRTUAL,\n", 1),
			want: "note is generated",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			schema := filepath.Join(dir, tc.name+".sql")
			if err := os.WriteFile(schema, []byte(tc.body), 0o644); err != nil {
				t.Fatal(err)
			}
			stdout, stderr, err := executeFlashbackLikeMain(t, path, "--include-table", "shop.wide", "--schema-file", schema)
			assertFlashbackRefused(t, stdout, stderr, err, "shop.wide")
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %v, want %q", err, tc.want)
			}
		})
	}
}

// shopWideCreateSQL is the incident-time shop.wide definition from the MySQL 8.0.46 flashback fixture.
const shopWideCreateSQL = `CREATE TABLE shop.wide (
  id BIGINT NOT NULL,
  bucket INT NOT NULL,
  i_tiny TINYINT NULL,
  i_tiny_u TINYINT UNSIGNED NULL,
  i_small SMALLINT NULL,
  i_int INT NULL,
  i_int_u INT UNSIGNED NULL,
  i_big BIGINT NULL,
  i_big_u BIGINT UNSIGNED NULL,
  qty INT NULL,
  price DECIMAL(18,4) NULL,
  created_at DATETIME(6) NULL,
  updated_at TIMESTAMP(6) NULL,
  note VARCHAR(255) NULL,
  raw BLOB NULL,
  bits VARBINARY(16) NULL,
  payload JSON NULL,
  color ENUM('red','blue','green') NULL,
  flags SET('a','b','c') NULL,
  PRIMARY KEY (id, bucket)
);
`

func TestFlashbackRefusesIncompleteMetadataImageAndDDL(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	minimal := mustFixturePath(t, "mysql-8.0.46-flashback-minimal-image.binlog")
	stdout, stderr, err := executeFlashbackLikeMain(t, minimal)
	assertFlashbackRefused(t, stdout, stderr, err, "shop.wide: row image is not FULL (before- or after-image is incomplete)")

	names := mustFixturePath(t, "mysql-8.0.46-dml-minimal.binlog")
	stdout, stderr, err = executeFlashbackLikeMain(t, names, "--include-gtids", "f4d3a60a-c1de-11f1-a30a-822b383dbcd0:4")
	assertFlashbackRefused(t, stdout, stderr, err, "shop.orders: column names are unavailable (binlog_row_metadata is not FULL)")

	ddl := mustFixturePath(t, "mysql-8.0.46-index-ddl.binlog")
	stdout, stderr, err = executeFlashbackLikeMain(t, ddl)
	assertFlashbackRefused(t, stdout, stderr, err, "idxbug: DDL in the selected range (CREATE DATABASE idxbug); flashback does not undo schema changes")

	full := mustFixturePath(t, "mysql-8.0.46-flashback-full.binlog")
	stdout, stderr, err = executeFlashbackLikeMain(t, full, "--sql-context", "off")
	assertFlashbackRefused(t, stdout, stderr, err, "flashback prints row values; --sql-context off refuses that")
}

func TestFlashbackNothingSelectedUsesAnalyzeExit(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := mustFixturePath(t, "mysql-8.0.46-flashback-full.binlog")

	stdout, stderr, err := executeFlashbackLikeMain(t, path, "--include-table", "shop.missing")
	assertAnalyzeNoDataExit(t, stdout, stderr, err, "schema/table filter matched no events")

	stdout, stderr, err = executeFlashbackLikeMain(t, path, "--include-gtids", "00000000-0000-0000-0000-000000000000:1")
	assertAnalyzeNoDataExit(t, stdout, stderr, err, "window matched 0 events")

	stdout, stderr, err = executeFlashbackLikeMain(t, path, "--dml", "insert", "--include-table", "shop.missing")
	assertAnalyzeNoDataExit(t, stdout, stderr, err, "dml filter matched no events")
}

func TestAnalyzeOutputDoesNotIncludeFlashbackSQL(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := mustFixturePath(t, "mysql-8.0.46-flashback-full.binlog")
	stdout, stderr, err := executeAnalyzeLikeMain(t, path, "--format", "text")
	if err != nil {
		t.Fatalf("analyze: %v\n%s", err, stderr)
	}
	if strings.Contains(stdout, "flashback reverses") || strings.Contains(stdout, "SET NAMES utf8mb4") || strings.Contains(stdout, "START TRANSACTION;") {
		t.Fatalf("analyze printed undo SQL:\n%s", stdout)
	}
	_, stderr, err = executeAnalyzeLikeMain(t, path, "--include-table", "shop.heap", "--format", "text")
	if err != nil {
		t.Fatalf("analyze heap: %v\n%s", err, stderr)
	}
	if strings.Contains(stderr, "only partly undone") {
		t.Fatalf("analyze warned:\n%s", stderr)
	}
}

func TestFlashbackHelpWording(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	stdout, stderr, err := executeFlashbackLikeMain(t, "--help")
	if err != nil {
		t.Fatalf("help: %v\n%s", err, stderr)
	}
	out := stdout + stderr
	if strings.Contains(out, "Only count these ROW kinds") || strings.Contains(out, "Only analyze") || strings.Contains(out, "allow-unverified-generated") || !strings.Contains(out, "Only undo these ROW kinds") || !strings.Contains(out, "Only undo these schemas") || !strings.Contains(out, "Only undo these tables") || !strings.Contains(out, "SQL file of table definitions") || !strings.Contains(out, "Print SQL that reverses selected ROW changes") || !strings.Contains(out, "checks that each omitted generated column is generated on the target") || !strings.Contains(out, "What to do when a selected row") || !strings.Contains(out, "Print a JSON plan") || !strings.Contains(out, "No progress bar") || !strings.Contains(out, "Error output on stderr") {
		t.Fatalf("english help:\n%s", out)
	}

	cmd := NewRootCommand()
	cmd.SetArgs([]string{"--lang", "zh-CN", "flashback", "--help"})
	stdout, stderr, err = captureStdoutStderrRun(t, func() error {
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("zh help: %v\n%s", err, stderr)
	}
	out = stdout + stderr
	for _, want := range []string{
		"只撤销这些 ROW 类型",
		"打印 SQL，把选中的 ROW 变更撤回去",
		"只撤销这些 schema",
		"只撤销这些表",
		"起始位点",
		"结束位点",
		"只撤销匹配该 GTID 集合的完整事务",
		"跳过匹配该 GTID 集合的完整事务",
		"表定义 SQL 文件",
		"始终离线",
		"无法计算生成列表达式",
		"成员序号 / 位掩码",
		"用法:",
		"选项:",
		"全局选项:",
		"输出语言",
		"选中的行在扫描的 binlog 中之后又被修改时怎么办",
		"输出 JSON 计划",
		"stderr 不输出进度条和提示行",
		"stderr 上的错误格式",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("zh help missing %q:\n%s", want, out)
		}
	}
	for _, banned := range []string{"Only analyze", "Start position", "Flags:", "Global Flags:", "Usage:", "Omit a generated column", "What to do when a selected row", "Print a JSON plan", "No progress bar", "Error output on stderr"} {
		if strings.Contains(out, banned) {
			t.Fatalf("zh help still has %q:\n%s", banned, out)
		}
	}
}

func executeFlashbackLikeMain(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	cmd := NewRootCommand()
	cmd.SetArgs(append([]string{"flashback"}, args...))
	return captureStdoutStderrRun(t, func() error {
		err := cmd.Execute()
		if err != nil {
			PrintCommandError(os.Stderr, err)
		}
		return err
	})
}

func assertFlashbackRefused(t *testing.T, stdout, stderr string, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected refusal %q, stdout=%q stderr=%q", want, stdout, stderr)
	}
	if got := ExitCode(err); got != 6 {
		t.Fatalf("exit %d, want 6; err=%v", got, err)
	}
	if stdout != "" {
		t.Fatalf("refusal printed SQL:\n%s", stdout)
	}
	assertNoUsageDump(t, stderr)
	if strings.Count(stderr, "Error:") != 1 {
		t.Fatalf("Error count, stderr:\n%s", stderr)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("error %v, want %q", err, want)
	}
}

func flashbackBinlogPos(t *testing.T, sql string) int64 {
	t.Helper()
	const marker = "-- binlog: mysql-8.0.46-flashback-full.binlog:"
	i := strings.Index(sql, marker)
	if i < 0 {
		t.Fatalf("missing binlog comment:\n%s", sql)
	}
	rest := sql[i+len(marker):]
	end := strings.IndexByte(rest, '\n')
	if end < 0 {
		end = len(rest)
	}
	pos, err := strconv.ParseInt(strings.TrimSpace(rest[:end]), 10, 64)
	if err != nil || pos <= 0 {
		t.Fatalf("position %q: %v", rest[:end], err)
	}
	return pos
}

func sqlAssignsColumn(sql, col string) bool {
	for _, stmt := range strings.Split(sql, ";") {
		body := stmt
		if i := strings.Index(strings.ToUpper(stmt), " WHERE "); i >= 0 {
			body = stmt[:i]
		}
		if strings.Contains(body, col) {
			return true
		}
	}
	return false
}

func guardBeforeFirstGTID(sql string) bool {
	guard := strings.Index(sql, "@binlogviz_mismatch")
	gtid := strings.Index(sql, "-- gtid:")
	return guard > 0 && gtid > guard
}

func e2eIncidentBinlog(t *testing.T) string {
	t.Helper()
	e2eMySQL(t, "FLUSH LOGS")
	datadir := strings.TrimSpace(e2eMySQL(t, "SELECT @@datadir"))
	names := binlogNames(t, e2eMySQL(t, "SHOW BINARY LOGS"))
	name := names[len(names)-2]
	dst := filepath.Join(t.TempDir(), name)
	e2eCopy(t, datadir+"/"+name, dst)
	return dst
}

func e2eTool(t *testing.T, bin string, args []string, stdin string) string {
	t.Helper()
	base := strings.Fields(os.Getenv("BINLOGVIZ_MYSQL"))
	if len(base) == 0 {
		base = []string{"sudo", "mysql"}
	}
	for i, arg := range base {
		if arg == "mysql" || strings.HasSuffix(arg, "/mysql") {
			base[i] = bin
			break
		}
	}
	cmd := exec.Command(base[0], append(base[1:], args...)...)
	cmd.Stdin = strings.NewReader(stdin)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("%s: %v\n%s", bin, err, stderr.String())
	}
	return stdout.String()
}

// transactionPayloadEventType is MySQL TRANSACTION_PAYLOAD_EVENT.
const transactionPayloadEventType = 40

func binlogHasEventType(t *testing.T, path string, typ byte) bool {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	off := 4
	for off+19 <= len(data) {
		size := int(binary.LittleEndian.Uint32(data[off+9 : off+13]))
		if size < 19 || off+size > len(data) {
			t.Fatalf("%s: bad event at %d size %d", path, off, size)
		}
		if data[off+4] == typ {
			return true
		}
		off += size
	}
	return false
}

const flashbackOrderSQL = `
SELECT id, bucket, i_tiny, i_tiny_u, i_small, i_int, i_int_u, i_big, i_big_u, qty, price,
       DATE_FORMAT(created_at, '%Y-%m-%d %H:%i:%s.%f'),
       DATE_FORMAT(updated_at, '%Y-%m-%d %H:%i:%s.%f'),
       note, HEX(raw), HEX(bits), payload, color, flags
FROM shop.wide ORDER BY id, bucket;
SELECT id, note FROM shop.heap ORDER BY id, note;
SELECT id, HEX(doc) FROM shop.jdoc ORDER BY id;
SELECT HEX(doc) FROM shop.jheap ORDER BY HEX(doc);
SELECT id, HEX(l1), HEX(u16) FROM shop.chars ORDER BY id;
SELECT id, base, virt, stor FROM shop.gen ORDER BY id;
SELECT id, HEX(e), HEX(s), HEX(eu) FROM shop.es ORDER BY id;
SELECT id, HEX(j) FROM shop.cj ORDER BY id;
SELECT yr, yr2, region, id, note, n, si, ui, sb, tu, mi, ss FROM shop.yearnum ORDER BY yr, yr2, region, id;
`

// yearIncidentReplay is the shop.yearnum DML inside flashback_incident.sql.
// The binlog copy of that DML is wrapped in binlog_transaction_compression.
const yearIncidentReplay = `
START TRANSACTION;
INSERT INTO shop.yearnum VALUES (2026, 1999, 1, 3000000000, 'junk', 1.0, 1, 1, 1, 1, 1, 1);
UPDATE shop.yearnum SET note = 'oops', n = 9.5, si = -9, ui = 1, sb = 1, tu = 1, mi = 1, ss = 1
  WHERE yr = 2026 AND yr2 = 1999 AND region = 1 AND id = 4000000000;
DELETE FROM shop.yearnum WHERE yr = 2026 AND yr2 = 1999 AND region = 1 AND id = 7;
COMMIT;
`

func readTestdata(t *testing.T, name string) string {
	t.Helper()
	body, err := os.ReadFile(mustFixturePath(t, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(body)
}

func binlogNames(t *testing.T, logs string) []string {
	t.Helper()
	var names []string
	for _, line := range strings.Split(logs, "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && strings.Contains(fields[0], ".") {
			names = append(names, fields[0])
		}
	}
	if len(names) < 2 {
		t.Fatalf("binary logs:\n%s", logs)
	}
	return names
}

func e2eGTIDSet(raw string) string {
	var parts []string
	for _, part := range strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r' || r == ' ' || r == '\t'
	}) {
		if part != "" {
			parts = append(parts, part)
		}
	}
	return strings.Join(parts, ",")
}

// committingFlashback is the SQL verify prints: the script plus the
// conditional COMMIT. mysql of the file itself rolls the undo back.
func committingFlashback(t *testing.T, sql string) string {
	t.Helper()
	reader := strings.NewReader(sql)
	if _, err := guard.Verify(reader); err != nil {
		t.Fatalf("flashback verify: %v", err)
	}
	var out bytes.Buffer
	if err := guard.CopyApply(&out, reader, int64(len(sql))); err != nil {
		t.Fatalf("flashback apply: %v", err)
	}
	return out.String()
}

func flashbackScriptHas(sql, fragment string) bool {
	if strings.Contains(sql, fragment) {
		return true
	}
	var b strings.Builder
	for i := 0; i < len(fragment); i++ {
		switch fragment[i] {
		case '\\', '\'':
			b.WriteByte('\\')
			b.WriteByte(fragment[i])
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case 0:
			b.WriteString(`\0`)
		default:
			b.WriteByte(fragment[i])
		}
	}
	if strings.Contains(sql, b.String()) {
		return true
	}
	return strings.Contains(sql, strings.ReplaceAll(fragment, "'", "''"))
}

// flashbackPayload reads one SET @binlogviz_sql line. The literal is a MySQL
// string: backslash escapes, or doubled quotes when the payload has none.
func flashbackPayload(line string) (string, bool) {
	const pfx = "SET @binlogviz_sql = "
	if !strings.HasPrefix(line, pfx) || !strings.HasSuffix(line, ";") {
		return "", false
	}
	lit := strings.TrimSuffix(line[len(pfx):], ";")
	if len(lit) < 2 || lit[0] != '\'' || lit[len(lit)-1] != '\'' {
		return "", false
	}
	var b strings.Builder
	for i := 1; i < len(lit)-1; i++ {
		if lit[i] == '\'' && i+1 < len(lit)-1 && lit[i+1] == '\'' {
			b.WriteByte('\'')
			i++
			continue
		}
		if lit[i] != '\\' {
			b.WriteByte(lit[i])
			continue
		}
		if i+1 >= len(lit)-1 {
			return "", false
		}
		i++
		switch lit[i] {
		case '\\', '\'', '"':
			b.WriteByte(lit[i])
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case '0':
			b.WriteByte(0)
		default:
			b.WriteByte(lit[i])
		}
	}
	return b.String(), true
}

// undoStatements unwraps every SET @binlogviz_sql payload in a flashback script
// and strips the E/G/T row-count tag, returning bare statement bodies. Assert
// undo content against these, never against the wrapped script text — the
// wrapper escapes quotes and drops the trailing semicolon.
func undoStatements(script string) []string {
	var stmts []string
	for _, line := range strings.Split(script, "\n") {
		payload, ok := flashbackPayload(line)
		if !ok {
			continue
		}
		if len(payload) > 2 && payload[1] == '\n' && (payload[0] == 'E' || payload[0] == 'G' || payload[0] == 'T') {
			payload = payload[2:]
		}
		stmts = append(stmts, payload)
	}
	return stmts
}

func e2eMySQL(t *testing.T, stdin string) string {
	t.Helper()
	out, err := e2eMySQLResult(t, stdin)
	if err != nil {
		t.Fatalf("mysql: %v\n%s\nSQL:\n%s", err, out, stdin)
	}
	return out
}

func e2eMySQLResult(t *testing.T, stdin string) (string, error) {
	t.Helper()
	return e2eMySQLRun(t, stdin, false)
}

// e2eMySQLForce applies stdin with the client flag that continues after an error.
// stdbuf keeps the guard's SELECT ahead of the later error lines in the captured log.
func e2eMySQLForce(t *testing.T, stdin string) (string, error) {
	t.Helper()
	return e2eMySQLRun(t, stdin, true)
}

func e2eMySQLRun(t *testing.T, stdin string, force bool) (string, error) {
	t.Helper()
	base := strings.Fields(os.Getenv("BINLOGVIZ_MYSQL"))
	if len(base) == 0 {
		base = []string{"sudo", "mysql"}
	}
	args := make([]string, 0, len(base)+8)
	if force {
		inserted := false
		for _, arg := range base {
			if !inserted && (arg == "mysql" || strings.HasSuffix(arg, "/mysql")) {
				args = append(args, "stdbuf", "-o0", "-e0", arg)
				inserted = true
				continue
			}
			args = append(args, arg)
		}
		args = append(args, "--force", "--quick")
	} else {
		args = append(args, base...)
	}
	args = append(args, "--default-character-set=utf8mb4", "-N", "--batch")
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Stdin = strings.NewReader(stdin)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func mysqlErrorLine(out, code string) string {
	needle := "ERROR " + code
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, needle) {
			return line
		}
	}
	return ""
}
