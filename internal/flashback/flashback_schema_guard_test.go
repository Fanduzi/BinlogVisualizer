package flashback_test

import (
	"regexp"
	"strings"
	"testing"

	"binlogviz/internal/guard"
	"binlogviz/internal/model"
)

func quoteSQL(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('\'')
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\', '\'':
			b.WriteByte('\\')
			b.WriteByte(s[i])
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case 0:
			b.WriteString(`\0`)
		default:
			b.WriteByte(s[i])
		}
	}
	b.WriteByte('\'')
	return b.String()
}

func guardBeforeTransaction(sql string) bool {
	guard := strings.Index(sql, "binlogviz_mismatch")
	gtid := strings.Index(sql, "-- gtid:")
	sets := strings.Index(sql, "SET NAMES utf8mb4")
	return guard > sets && (gtid < 0 || guard < gtid)
}

func TestGeneratedGuardReadOnlyText(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `x` varchar(20) DEFAULT NULL,\n" +
		"  `c` varchar(32) GENERATED ALWAYS AS (md5(`x`)) STORED,\n" +
		"  `d` varchar(40) GENERATED ALWAYS AS (sha(`x`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	cols := []model.FlashCol{
		{Base: "int", HasSign: true},
		{Base: "varchar", Charset: "utf8mb4"},
		{Base: "varchar", Charset: "utf8mb4"},
		{Base: "varchar", Charset: "utf8mb4"},
	}
	row := model.FlashRow{
		Schema: "shop", Table: "t", Op: "UPDATE",
		Columns: []string{"id", "x", "c", "d"}, Cols: cols,
		Before: []string{"1", "'ab'", "'old-c'", "'old-d'"},
		After:  []string{"1", "'cd'", "'new-c'", "'new-d'"},
		PK:     []int{0},
	}
	sql, _, err := flashSchemaResult(t, schema, "", row)
	if err != nil {
		t.Fatal(err)
	}
	execAt := strings.Index(sql, "EXECUTE binlogviz_fb_msg_x9q;")
	lockAt := strings.Index(sql, "SET SESSION TRANSACTION READ ONLY;")
	modeAt := strings.Index(sql, "SET SESSION sql_mode = @binlogviz_mode;")
	if execAt < 0 || lockAt < 0 || modeAt < 0 || execAt > lockAt || lockAt > modeAt {
		t.Fatalf("message, lock, then sql_mode:\n%s", sql)
	}
	lock := renderedGuardLock(t, sql)
	if strings.Count(sql, lock) != 1 {
		t.Fatalf("header lock count %d, want 1:\n%s", strings.Count(sql, lock), sql)
	}
	start := strings.Index(sql, "XA START '")
	if start < 0 || start < strings.Index(sql, lock) {
		t.Fatalf("START TRANSACTION is not after the header lock:\n%s", sql)
	}
	for _, want := range []string{"SEPARATOR ', '", "SEPARATOR ' | '", "200", "columns)", "COMMIT;"} {
		if !strings.Contains(sql, want) {
			t.Fatalf("missing %q\n%s", want, sql)
		}
	}
	if !guardBeforeTransaction(sql) {
		t.Fatalf("guard is not in the header:\n%s", sql)
	}
}

func TestGeneratedGuardFailClosedSQL(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `c` varchar(32) GENERATED ALWAYS AS (md5(`id`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	cols := []model.FlashCol{
		{Base: "int", HasSign: true},
		{Base: "varchar", Charset: "utf8mb4"},
	}
	row := model.FlashRow{
		Schema: "shop", Table: "t", Op: "DELETE",
		Columns: []string{"id", "c"}, Cols: cols,
		Before: []string{"1", "'abc'"},
		PK:     []int{0},
	}
	sql, _, err := flashSchemaResult(t, schema, "", row)
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range []string{
		"binlogviz: target server is older than MySQL 5.7.0 or MariaDB 10.2 and is not supported for apply",
		"binlogviz: generated-column guard did not run",
	} {
		if strings.Contains(msg, ",") || len(msg) > 200 || !strings.Contains(sql, quoteSQL(msg)) {
			t.Fatalf("message %q in:\n%s", msg, sql)
		}
	}
	// The lock names no variable, so no server version can turn it into ERROR 1193.
	if strings.Contains(sql, "SET SESSION transaction_read_only") || strings.Contains(sql, "SET SESSION tx_read_only") || strings.Contains(sql, "@binlogviz_lock_sql") {
		t.Fatalf("lock names a read-only variable:\n%s", sql)
	}
	if strings.Contains(sql, "PREPARE binlogviz_lock ") || strings.Contains(sql, "PREPARE binlogviz_guard ") {
		t.Fatalf("old statement names:\n%s", sql)
	}
	resetAt := indexStmt(sql, "SET @binlogviz_checked = 0;")
	checkAt := indexStmt(sql, "INTO @binlogviz_mismatch, @binlogviz_safe, @binlogviz_n, @binlogviz_checked")
	verAt := indexStmt(sql, "SET @binlogviz_maria = IF(LOCATE('MariaDB', @@version) > 0, 1, 0);\n")
	roAt := indexStmt(sql, "PREPARE binlogviz_fb_ro_x9q FROM @binlogviz_ro_sql;")
	token := guardToken(t, sql)
	okSet := "SET @binlogviz_ok = IF(@binlogviz_old <=> 0 AND @binlogviz_checked <=> 1 AND @binlogviz_mismatch IS NULL AND NOT (@binlogviz_ro_was <=> 1), '" + token + "', NULL);"
	unlockAt := strings.Index(sql, okSet)
	lock := renderedGuardLock(t, sql)
	lockAt := indexStmt(sql, lock)
	modeAt := indexStmt(sql, "SET SESSION sql_mode = @binlogviz_mode;")
	order := []int{resetAt, checkAt, verAt, roAt, unlockAt, lockAt, modeAt}
	for i, at := range order {
		if at < 0 || (i > 0 && order[i-1] > at) {
			t.Fatalf("guard order %v:\n%s", order, sql)
		}
	}
	// The read-only flag is read before the first lock.
	if roAt > indexStmt(sql, "SET SESSION TRANSACTION READ ONLY;") {
		t.Fatalf("flag read after the lock:\n%s", sql)
	}
	// READ WRITE appears only in the token-gated lock; nothing else unlocks.
	gated := "SET @binlogviz_unlock_sql = IF(@binlogviz_ok <=> '" + token + "', 'SET SESSION TRANSACTION READ WRITE', 'DO 0');"
	// The executable lock is once. The digest payload of the header quotes the
	// same READ WRITE text a second time and does not repeat the lock.
	if strings.Count(sql, gated) != 1 || strings.Count(sql, lock) != 1 {
		t.Fatalf("unlock outside the token-gated lock:\n%s", sql)
	}
	if !strings.HasPrefix(lock, "COMMIT;\nSET SESSION TRANSACTION READ ONLY;\n"+gated+"\nPREPARE binlogviz_fb_unlock_x9q FROM @binlogviz_unlock_sql;\n") {
		t.Fatalf("lock: %q", lock)
	}
	start := strings.Index(sql, "XA START '")
	if start < 0 || start < strings.Index(sql, lock) || strings.Contains(sql[start:], lock) {
		t.Fatalf("per-transaction lock:\n%s", sql)
	}
	for _, want := range []string{
		"LOCATE('MariaDB', @@version)",
		"SUBSTRING(@@version, 7)",
		"@binlogviz_major = 11 AND @binlogviz_minor >= 1",
		"@binlogviz_major = 10 AND @binlogviz_minor >= 2",
		"@binlogviz_minor >= 7",
		"@binlogviz_patch >= 20",
		"Apply requires MySQL 5.7 or newer; on MariaDB the script stops before this guard.",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("missing %q\n%s", want, sql)
		}
	}
	if !guardBeforeTransaction(sql) {
		t.Fatalf("guard is not in the header:\n%s", sql)
	}
}

var guardTokenRe = regexp.MustCompile(`SET @binlogviz_ok = IF\(.*, '([0-9a-f]{16})', NULL\);`)

// guardToken returns the per-script token the guard sets on a match.
func guardToken(t *testing.T, sql string) string {
	t.Helper()
	m := guardTokenRe.FindAllStringSubmatch(sql, -1)
	if len(m) == 0 {
		t.Fatalf("want a token assignment:\n%s", sql)
	}
	for _, one := range m[1:] {
		if one[1] != m[0][1] {
			t.Fatalf("two tokens %s and %s", m[0][1], one[1])
		}
	}
	mark := guardTokenMark(t)
	if strings.Contains(sql, mark) {
		t.Fatalf("token placeholder left in the script:\n%s", sql)
	}
	return m[0][1]
}

// guardTokenMark is the placeholder RowCond quotes. The planner never sees it;
// the test uses it only to prove Seal replaced every copy.
func guardTokenMark(t *testing.T) string {
	t.Helper()
	raw := guard.New([]guard.Col{{Schema: "s", Table: "t", Column: "c"}}).RowCond()
	i := strings.IndexByte(raw, '\'')
	if i < 0 {
		t.Fatalf("row condition: %q", raw)
	}
	j := strings.IndexByte(raw[i+1:], '\'')
	if j <= 0 {
		t.Fatalf("row condition: %q", raw)
	}
	return raw[i+1 : i+1+j]
}

// renderedGuardLock is the header's lock statement, sealed with this script's
// token: the header tail, before the sql_mode restore.
func renderedGuardLock(t *testing.T, sql string) string {
	t.Helper()
	raw := guard.New([]guard.Col{{Schema: "s", Table: "t", Column: "c"}}).Header()
	start := strings.LastIndex(raw, "COMMIT;\nSET SESSION TRANSACTION READ ONLY;\n")
	end := strings.Index(raw, "SET SESSION sql_mode = @binlogviz_mode;\n")
	if start < 0 || end < start {
		t.Fatalf("header lock not found:\n%s", raw)
	}
	return strings.ReplaceAll(raw[start:end], guardTokenMark(t), guardToken(t, sql))
}

// Every undo statement checks this script's token, so a block
// from another script, a header-less block, or the rest of a block after a
// reconnect changes no row; the token differs between scripts and is stable.
func TestGeneratedGuardTokenGatesEveryStatement(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `x` varchar(20) DEFAULT NULL,\n" +
		"  `c` varchar(32) GENERATED ALWAYS AS (md5(`x`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	cols := []model.FlashCol{
		{Base: "int", HasSign: true},
		{Base: "varchar", Charset: "utf8mb4"},
		{Base: "varchar", Charset: "utf8mb4"},
	}
	rows := func(id string) []model.FlashRow {
		return []model.FlashRow{
			{Schema: "shop", Table: "t", Op: "DELETE", Columns: []string{"id", "x", "c"}, Cols: cols,
				Before: []string{id, "'ab'", "'h1'"}, PK: []int{0}},
			{Schema: "shop", Table: "t", Op: "UPDATE", Columns: []string{"id", "x", "c"}, Cols: cols,
				Before: []string{"7", "'ab'", "'h1'"}, After: []string{"7", "'cd'", "'h2'"}, PK: []int{0}},
			{Schema: "shop", Table: "t", Op: "INSERT", Columns: []string{"id", "x", "c"}, Cols: cols,
				After: []string{"8", "'ef'", "'h3'"}, PK: []int{0}},
		}
	}
	sql, _, err := flashSchemaResult(t, schema, "", rows("1")...)
	if err != nil {
		t.Fatal(err)
	}
	token := guardToken(t, sql)
	cond := "CASE WHEN @binlogviz_ok <=> '" + token + "' THEN 1 ELSE (SELECT @binlogviz_bad := 1 UNION ALL SELECT 1) END"
	for _, want := range []string{
		"INSERT INTO `shop`.`t` (`id`, `x`) SELECT 1, 'ab' FROM DUAL WHERE " + cond,
		"UPDATE `shop`.`t` SET `id` = 7, `x` = 'ab' WHERE `id` <=> 7 AND " + cond,
		"DELETE FROM `shop`.`t` WHERE `id` <=> 8 AND " + cond,
	} {
		if !scriptHas(sql, want) {
			t.Fatalf("missing %q\n%s", want, sql)
		}
	}
	if strings.Contains(sql, " VALUES (") {
		t.Fatalf("ungated INSERT:\n%s", sql)
	}
	again, _, err := flashSchemaResult(t, schema, "", rows("1")...)
	if err != nil || again != sql {
		t.Fatalf("token is not stable: %v", err)
	}
	other, _, err := flashSchemaResult(t, schema, "", rows("2")...)
	if err != nil {
		t.Fatal(err)
	}
	if guardToken(t, other) == token {
		t.Fatalf("two scripts share token %s", token)
	}
	for _, msg := range []string{"binlogviz: this session is already read-only so the script cannot write. Disconnect and apply the script again in a new session"} {
		if strings.Contains(msg, ",") || len(msg) > 200 || !strings.Contains(sql, quoteSQL(msg)) {
			t.Fatalf("message %q in:\n%s", msg, sql)
		}
	}
	if !strings.Contains(sql, quoteSQL(". This session is now read-only: disconnect, fix the schema file, and apply the script again in a new session.")) {
		t.Fatalf("mismatch hint missing:\n%s", sql)
	}
}
