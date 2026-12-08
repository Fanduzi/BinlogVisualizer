package guard

import (
	"bytes"
	"strings"
	"testing"
)

// mariaScript renders a MariaDB-dialect script with the pieces a flashback
// script carries, including one plain and one mode-wrapped undo.
func mariaScript(t *testing.T, g Guard) string {
	t.Helper()
	var b strings.Builder
	err := g.Write(&b, func(emit func(Piece) error) error {
		for _, p := range []Piece{
			{Kind: PieceComment, Text: "-- banner\n"},
			{Kind: PieceRaw, Text: "SET NAMES utf8mb4;\n"},
			{Kind: PieceRaw, Text: g.StopSQL()},
			{Kind: PieceRaw, Text: g.Header()},
			{Kind: PieceRaw, Text: g.ProcedureSQL()},
			{Kind: PieceRaw, Text: g.UndoOpenSQL()},
			{Kind: PieceStmt, Text: "SET @binlogviz_txn = 1"},
			{Kind: PieceRaw, Text: g.BlockGate()},
			{Kind: PieceStmt, Text: "E\nUPDATE `shop`.`t` SET `v` = 1 WHERE `id` <=> 1"},
			{Kind: PieceStmt, Text: "SET @binlogviz_next_mode = @@SESSION.sql_mode;\nG\nUPDATE `shop`.`t` SET `v` = 2 WHERE `id` <=> 2"},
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

// The MariaDB-dialect script keeps the ADR 0014 shape: one sealed digest, the
// documented client lines, the same three modes, and a published file that
// does not commit.
func TestMariaDBScriptRoundTrip(t *testing.T) {
	orig := newApplyNonce
	newApplyNonce = func() (string, error) { return "fedcba9876543210", nil }
	t.Cleanup(func() { newApplyNonce = orig })
	g := NewMariaDB([]Col{{Schema: "shop", Table: "t", Column: "gen"}})
	if g.Dialect() != DialectMariaDB {
		t.Fatal("NewMariaDB did not select the dialect")
	}
	script := mariaScript(t, g)
	if strings.Contains(script, guardTokenMark) {
		t.Fatal("placeholder left in the script")
	}
	if !strings.HasSuffix(script, noCommitSQL+"\n") || !strings.Contains(script, "SET @binlogviz_want = 0;") {
		t.Fatal("MariaDB script does not end on the no-commit trailer")
	}
	if !strings.Contains(script, MySQLStopSQL()) || strings.Contains(script, MariaDBStopSQL()) {
		t.Fatal("MariaDB script must carry the stop that keeps it off MySQL")
	}
	if strings.Contains(script, "GET STACKED DIAGNOSTICS") {
		t.Fatalf("MariaDB script carries MySQL-only syntax:\n%s", script)
	}
	for _, want := range []string{
		"GET DIAGNOSTICS @binlogviz_ncond = NUMBER;",
		"GET DIAGNOSTICS CONDITION 1 @binlogviz_seen_errno = MYSQL_ERRNO",
		"XA START '", "XA COMMIT '", "' ONE PHASE;",
		"keyed undo affected ", "guard undo affected ",
		"undo committed with skips",
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("MariaDB script lacks %q", want)
		}
	}
	if again := mariaScript(t, g); again != script {
		t.Fatal("Write is not deterministic")
	}
	res, err := Verify(strings.NewReader(script))
	if err != nil {
		t.Fatal(err)
	}
	if res.Statements == 0 || len(res.Digest) != 64 {
		t.Fatalf("result %+v", res)
	}
	apply := applyScript(t, script)
	if strings.Contains(apply, noCommitSQL) || !strings.Contains(apply, "SET @binlogviz_want = 1;") || strings.Contains(apply, "SET @binlogviz_want = 0;") {
		t.Fatal("MariaDB apply SQL did not replace the trailer")
	}
	if !applyProcedureRenamed(script, apply) {
		t.Fatalf("MariaDB apply SQL did not rename the finish procedure:\n%s", apply)
	}
	if strings.Contains(apply, "XA END '"+tokenOf(script)+"_") || strings.Contains(apply, "XA COMMIT '"+tokenOf(script)+"_") {
		t.Fatal("the XA id was renamed with the procedure")
	}
	if !strings.Contains(apply, execCheckSQL) {
		t.Fatal("MariaDB apply SQL dropped the dialect's check line")
	}
}

// Both directions of the cross-flavor stop name the reason and raise it as
// ERROR 1231, so a mistaken apply changes nothing.
func TestCrossFlavorStopSQL(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		msg  string
		test string
		do   string
	}{
		{"mysql script on MariaDB", MariaDBStopSQL(), MariaDBStopMessage, "LOCATE('MariaDB', @@version) > 0", "'DO 0'"},
		{"mariadb script on MySQL", MySQLStopSQL(), MySQLStopMessage, "LOCATE('MariaDB', @@version) = 0", "'DO 0'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if strings.Contains(tc.msg, ",") {
				t.Fatalf("a sql_mode value cannot hold a comma: %q", tc.msg)
			}
			if !strings.Contains(tc.sql, tc.test) || !strings.Contains(tc.sql, "'SET SESSION sql_mode = ''"+tc.msg+"'''") || !strings.Contains(tc.sql, tc.do) {
				t.Fatalf("stop SQL:\n%s", tc.sql)
			}
			// The flag is cleared before the raise, so a client that continues
			// cannot commit an undo.
			if strings.Index(tc.sql, "@binlogviz_applied = IF") > strings.Index(tc.sql, "EXECUTE ") {
				t.Fatalf("flag cleared after the raise:\n%s", tc.sql)
			}
			if strings.Count(tc.sql, "\nPREPARE binlogviz") != 1 || strings.Count(tc.sql, "\nDEALLOCATE PREPARE binlogviz") != 1 {
				t.Fatalf("prepare/deallocate mismatch:\n%s", tc.sql)
			}
		})
	}
	if MySQLStopMessage == MariaDBStopMessage {
		t.Fatal("the two stops must say which map is wrong")
	}
}

// MySQL scripts keep every byte of the ADR 0014 protocol, including the stop
// that holds them off MariaDB.
func TestMySQLScriptKeepsItsProtocol(t *testing.T) {
	g := New(nil)
	script := renderScript(t, g,
		Piece{Kind: PieceRaw, Text: g.StopSQL()},
		Piece{Kind: PieceRaw, Text: g.ProcedureSQL()},
		Piece{Kind: PieceRaw, Text: g.UndoOpenSQL()},
		Piece{Kind: PieceStmt, Text: "SET @binlogviz_next_mode = @@SESSION.sql_mode;\nDO 0"},
	)
	for _, want := range []string{MariaDBStopSQL(), "GET STACKED DIAGNOSTICS", clientDiagSQL + "\n" + clientFlagSQL + "\n" + appliedCheckSQL} {
		if !strings.Contains(script, want) {
			t.Fatalf("MySQL script lacks %q", want)
		}
	}
	for _, absent := range []string{mariaDigestInitSQL, MySQLStopSQL(), "GET DIAGNOSTICS @binlogviz_ncond"} {
		if strings.Contains(script, absent) {
			t.Fatalf("MySQL script gained %q", absent)
		}
	}
}

// Verify and CopyApply accept both dialects and refuse a file that mixes their
// check lines, in either direction.
func TestVerifyRefusesMixedDialects(t *testing.T) {
	mysql := renderScript(t, New(nil), Piece{Kind: PieceRaw, Text: "DO 0;\n"}, Piece{Kind: PieceStmt, Text: "DO 1"})
	maria := renderScript(t, NewMariaDB(nil), Piece{Kind: PieceRaw, Text: "DO 0;\n"}, Piece{Kind: PieceStmt, Text: "DO 1"})
	for _, tc := range []struct {
		name   string
		script string
		from   string
		to     string
	}{
		{"mysql file with a MariaDB line", mysql, appliedRecordSQL(), execCheckSQL + "\n"},
		{"mariadb file with MySQL lines", maria, execCheckSQL + "\n", appliedRecordSQL()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mixed := strings.Replace(tc.script, tc.from, tc.to, 1)
			if mixed == tc.script {
				t.Fatal("the rewrite did not land")
			}
			if _, err := Verify(strings.NewReader(mixed)); err == nil {
				t.Fatal("Verify accepted a mixed file")
			}
			var out bytes.Buffer
			if err := CopyApply(&out, strings.NewReader(mixed), int64(len(mixed))); err == nil {
				t.Fatal("CopyApply accepted a mixed file")
			}
		})
	}
}

// The MariaDB seal rejects the same tampering the MySQL seal rejects.
func TestMariaDBVerifyRefusesTamperedScripts(t *testing.T) {
	script := renderScript(t, NewMariaDB(nil),
		Piece{Kind: PieceRaw, Text: "SET NAMES utf8mb4;\n"},
		Piece{Kind: PieceStmt, Text: "UPDATE t SET v = 1 WHERE id = 1"},
		Piece{Kind: PieceStmt, Text: "UPDATE t SET v = 2 WHERE id = 2"},
	)
	cases := []struct {
		name   string
		mutate func(string) string
		reason string
	}{
		{"edited value", func(s string) string { return strings.Replace(s, "SET v = 1", "SET v = 9", 1) }, "digest_mismatch"},
		{"appended", func(s string) string { return s + "DELETE FROM t;\n" }, "appended"},
		{"truncated", func(s string) string {
			i := strings.Index(s, "UPDATE t SET v = 1")
			if i < 0 {
				t.Fatal("statement")
			}
			return s[:i+8]
		}, "truncated"},
		{"missing trailer", func(s string) string { return s[:strings.Index(s, markerTrailer)] }, "missing_trailer"},
		{"dropped check line", func(s string) string { return strings.Replace(s, execCheckSQL+"\n", "", 3) }, "truncated"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Verify(strings.NewReader(tc.mutate(script)))
			ve, ok := err.(*VerifyError)
			if !ok || ve.Reason != tc.reason {
				t.Fatalf("reason %v, want %s", err, tc.reason)
			}
		})
	}
}

// The MariaDB guard header carries the same checks with the dialect's
// requirement, and it seals the same token.
func TestMariaDBGuardHeader(t *testing.T) {
	g := NewMariaDB([]Col{{Schema: "d", Table: "t", Column: "g"}})
	h := g.Header()
	if !strings.Contains(h, guardHeaderMariaDB) || strings.Contains(h, guardHeaderMySQL) {
		t.Fatalf("MariaDB guard comment:\n%s", h)
	}
	if !strings.Contains(h, guardServerCheckSQL()) || !strings.Contains(h, guardTokenMark) {
		t.Fatal("MariaDB guard header lost the server check or the token")
	}
	if h == New([]Col{{Schema: "d", Table: "t", Column: "g"}}).Header() {
		t.Fatal("the two dialects share one header comment")
	}
	if !strings.Contains(guardHeaderMariaDB, "Apply on a supported MariaDB server.") || !strings.Contains(guardHeaderMariaDB, "GENERATED on the target") {
		t.Fatal("MariaDB guard comment must name the target family")
	}
	// MariaDB 11.1+ has transaction_read_only; the header already reads it.
	if !strings.Contains(guardServerCheckSQL(), "'transaction_read_only'") {
		t.Fatal("guard lost the MariaDB read-only variable")
	}
}
