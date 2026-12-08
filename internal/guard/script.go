package guard

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"strings"
)

// Piece is one unit of a flashback script. Comment lines are not digested.
// Stmt is prepared from the same string that is hashed. Raw is executed as
// written; the bytes are also the digest payload, because XA START, the
// finish procedure, and the guard header cannot be prepared.
type PieceKind int

const (
	PieceComment PieceKind = iota
	PieceStmt
	PieceRaw
)

// Piece is one comment, prepared statement, or raw section.
type Piece struct {
	Kind PieceKind
	Text string
}

const (
	digestDomain = "binlogviz-flashback-v1"
	trailerMark  = "binlogviz-trailer-v1"

	digestInitSQL = "SET @binlogviz_digest = SHA2('binlogviz-flashback-v1', 256), @binlogviz_applied = 1;"
	// digestInitV031 is the v0.31.0 init line: the same domain, no applied flag.
	digestInitV031 = "SET @binlogviz_digest = SHA2('binlogviz-flashback-v1', 256);"
	digestStepSQL  = "SET @binlogviz_digest = SHA2(CONCAT(@binlogviz_digest, @binlogviz_sql), 256);"
	// rollbackMessage is the line a rolled-back apply prints. A procedure cannot
	// drop itself (ERROR 1357), so the client prints this after DROP PROCEDURE.
	rollbackMessage = "binlogviz: undo rolled back, no rows changed; fix the cause and apply verify output again"
	// commitSelect is the success line when nothing was skipped. The pieces
	// are separate so the literal is not in the statement text. mysql
	// --force -v echoes that text; a plain grep of the echo is not a commit.
	// N is the number of undo statements that changed a row. Zero does not
	// print the line, and neither does a run that skipped any row.
	commitSelect = "SELECT CONCAT('binlog', 'viz: ', 'undo committed, ', IFNULL(@binlogviz_n, 0), ' statements') FROM DUAL WHERE @binlogviz_sealed <=> 1 AND @binlogviz_applied <=> 1 AND @binlogviz_want <=> 1 AND @binlogviz_n > 0 AND IFNULL(@binlogviz_m, 0) = 0;"
	// skipCommitSelect is the success line when some guard undos were skipped
	// and some changed a row. It does not match the clean-line regex.
	skipCommitSelect = "SELECT CONCAT('binlog', 'viz: ', 'undo committed with skips, ', IFNULL(@binlogviz_n, 0), ' applied, ', IFNULL(@binlogviz_m, 0), ' skipped') FROM DUAL WHERE @binlogviz_sealed <=> 1 AND @binlogviz_applied <=> 1 AND @binlogviz_want <=> 1 AND @binlogviz_n > 0 AND @binlogviz_m > 0;"
	// skipSelect counts --conflict guard undos that matched nothing. It is
	// not the success line.
	skipSelect = "SELECT CONCAT('binlog', 'viz: ', 'undo skipped, ', IFNULL(@binlogviz_m, 0), ' rows') FROM DUAL WHERE @binlogviz_sealed <=> 1 AND @binlogviz_applied <=> 1 AND @binlogviz_want <=> 1 AND @binlogviz_m > 0;"
	// sql_notes is restored with the mode. It is off during the apply so
	// CREATE DATABASE IF NOT EXISTS (1007) and DROP PROCEDURE IF EXISTS (1305)
	// stay warnings. Those warnings use SQLSTATE HY000 and 42000, so a
	// diagnostics check would treat them as errors.
	failRestore = "SET SESSION sql_mode = IFNULL(@binlogviz_saved_mode, @@SESSION.sql_mode), sql_notes = IFNULL(@binlogviz_saved_notes, @@SESSION.sql_notes);"
	failApply   = "SET SESSION sql_mode = IFNULL(@binlogviz_fail, @@SESSION.sql_mode);"
	// clientDiagSQL reads the previous statement's errno. It has to be the
	// next statement: a later SET clears the condition area. A warning
	// (SQLSTATE class 01, or errno 1287) is not a failure. The flag is a
	// separate statement: one SET reads user variables from before it, so it
	// cannot both store the flag and test it. appliedCheckSQL then poisons
	// the run and keeps the first real error, so 1370 and 1044 are not 0.
	clientDiagSQL = "GET DIAGNOSTICS CONDITION 1 @binlogviz_seen_errno = MYSQL_ERRNO, @binlogviz_seen_sqlstate = RETURNED_SQLSTATE, @binlogviz_seen_msg = MESSAGE_TEXT;"
	// 1287 is the user-variable deprecation warning. 3135 is the warning from
	// setting a strict sql_mode without the modes MySQL wants folded into it.
	// 3090 is the MySQL 5.7 warning for a deprecated combination mode
	// (MYSQL40, POSTGRESQL). All three use a SQLSTATE outside class 01 and
	// the statement still succeeds.
	clientFlagSQL   = "SET @binlogviz_client_err = IF(@binlogviz_seen_errno IS NOT NULL AND NOT (@binlogviz_seen_errno <=> 1287 OR @binlogviz_seen_errno <=> 3135 OR @binlogviz_seen_errno <=> 3090) AND LEFT(IFNULL(@binlogviz_seen_sqlstate, ''), 2) NOT IN ('00', '01'), 1, 0);"
	appliedCheckSQL = "SET @binlogviz_applied = IF(@binlogviz_applied <=> 1 AND @binlogviz_client_err <=> 0, 1, 0), @binlogviz_errmsg = IF(@binlogviz_errno IS NULL AND @binlogviz_client_err <=> 1, @binlogviz_seen_msg, @binlogviz_errmsg), @binlogviz_errno = IF(@binlogviz_errno IS NULL AND @binlogviz_client_err <=> 1, @binlogviz_seen_errno, @binlogviz_errno);"
	// execCheckSQL is the line after an undo CALL. The handler already kept a
	// statement error, and that CALL does not leave a client warning. The
	// three-line check stays on raw pieces (SET sql_mode, CREATE, DROP).
	execCheckSQL = "SET @binlogviz_applied = IF(@binlogviz_applied <=> 1 AND @@error_count = 0, 1, 0);"
	// rollbackSelectUnreleased is the finish line of a script sealed by an
	// unreleased build. It was never shipped. verify names it old_format.
	rollbackSelectUnreleased = "SELECT CONCAT('" + rollbackMessage + "', IF(@binlogviz_errno IS NULL, '', CONCAT(' (ERROR ', @binlogviz_errno, ')'))) FROM DUAL WHERE NOT (@binlogviz_sealed <=> 1 AND @binlogviz_applied <=> 1 AND @binlogviz_want <=> 1);"
	// commitSelectUnreleased is that build's success line: one contiguous
	// literal, and it printed even when every undo had been skipped.
	commitSelectUnreleased = "SELECT CONCAT('binlogviz: undo committed, ', IFNULL(@binlogviz_n, 0), ' statements') FROM DUAL WHERE @binlogviz_sealed <=> 1 AND @binlogviz_applied <=> 1 AND @binlogviz_want <=> 1;"

	markerExec    = "-- binlogviz-exec"
	markerRaw     = "-- binlogviz-raw"
	markerTrailer = "-- binlogviz-trailer"

	stmtPrepare = "PREPARE binlogviz_fb_stmt_x9q FROM @binlogviz_sql;"
	stmtExecute = "EXECUTE binlogviz_fb_stmt_x9q;"
	stmtDealloc = "DEALLOCATE PREPARE binlogviz_fb_stmt_x9q;"

	// noCommitSQL is the last line of a published script. It errors so a
	// client that skips verify cannot treat the run as success. The XA is
	// already rolled back by then. verify replaces the finish through this line.
	noCommitSQL = "SET SESSION sql_mode = 'binlogviz: flashback script has no commit trailer; run binlogviz flashback verify';"

	trailerStepSQL = "SET @binlogviz_digest = SHA2(CONCAT(@binlogviz_digest, 'binlogviz-trailer-v1'), 256);"
)

// scrubMsg replaces C0 controls and DEL with a space. A duplicate-key message
// can contain the row value, including a newline, and the rollback line and
// the stderr copy would otherwise print that as its own line.
func scrubMsg(expr string) string {
	for c := 0; c <= 31; c++ {
		expr = fmt.Sprintf("REPLACE(%s,CHAR(%d),' ')", expr, c)
	}
	return fmt.Sprintf("REPLACE(%s,CHAR(127),' ')", expr)
}

// rollbackSelect prints the rollback line. failAssign stores the same text
// for stderr (ERROR 1231) and NULL when nothing failed, including a published
// file whose only error is the no-commit trailer. Commas would split the
// sql_mode value, so they become semicolons.
var (
	rollbackSelect = "SELECT CONCAT('" + rollbackMessage + "', IF(@binlogviz_errno IS NULL, '', CONCAT(' (ERROR ', @binlogviz_errno, IF(@binlogviz_errmsg IS NULL, '', CONCAT(': ', " + scrubMsg("@binlogviz_errmsg") + ")), ')'))) FROM DUAL WHERE NOT (@binlogviz_sealed <=> 1 AND @binlogviz_applied <=> 1 AND @binlogviz_want <=> 1);"
	failAssign     = "SET @binlogviz_fail = " + failExpr + ";"
	failExpr       = "IF(@binlogviz_sealed <=> 1 AND @binlogviz_applied <=> 1 AND @binlogviz_want <=> 1 OR @binlogviz_errno IS NULL, NULL, CONCAT('ERROR ', @binlogviz_errno, ': ', " + scrubMsg("REPLACE(IFNULL(@binlogviz_errmsg, 'undo rolled back'), ',', ';')") + "))"
)

// VerifyError is a script verify will not commit. Reason is the stable
// details.reason value. Version is set for old_format and names the release
// that wrote the script.
type VerifyError struct {
	Reason  string
	Version string
}

func (e *VerifyError) Error() string {
	if e == nil {
		return ""
	}
	return e.Reason
}

// Result is a script whose digest matches its trailer.
type Result struct {
	Statements int
	Digest     string
}

// Write seals a script. render is called twice and must emit the same pieces
// in the same order. The published script does not commit. The token names
// the XA id and the finish procedure. It is the guard session token when the
// script has a guard.
func (g Guard) Write(w io.Writer, render func(emit func(Piece) error) error) error {
	h := sha256.New()
	if err := render(func(p Piece) error {
		if p.Kind == PieceComment {
			return nil
		}
		_, _ = h.Write([]byte(p.Text))
		_, _ = h.Write([]byte{0})
		return nil
	}); err != nil {
		return err
	}
	token := hex.EncodeToString(h.Sum(nil)[:8])
	sub := func(s string) string {
		return strings.ReplaceAll(s, guardTokenMark, token)
	}

	bw := bufio.NewWriter(w)
	digest := sha256hex(g.dialect.domain())
	started := false
	write := func(s string) error {
		_, err := bw.WriteString(s)
		return err
	}
	ensure := func() error {
		if started {
			return nil
		}
		started = true
		return write(g.dialect.initSQL() + "\n")
	}
	err := render(func(p Piece) error {
		switch p.Kind {
		case PieceComment:
			text := p.Text
			if text == "" {
				return nil
			}
			if !strings.HasSuffix(text, "\n") {
				text += "\n"
			}
			return write(text)
		case PieceStmt:
			if err := ensure(); err != nil {
				return err
			}
			stmt := strings.TrimSpace(sub(p.Text))
			stmt = strings.TrimSuffix(stmt, ";")
			return writeExec(write, &digest, stmt, token, g)
		case PieceRaw:
			if err := ensure(); err != nil {
				return err
			}
			return writeRaw(write, &digest, sub(p.Text), g)
		default:
			return fmt.Errorf("guard: unknown piece")
		}
	})
	if err != nil {
		return err
	}
	if !started {
		if err := ensure(); err != nil {
			return err
		}
	}
	if err := writeTrailer(write, digest, token, g.dialect); err != nil {
		return err
	}
	return bw.Flush()
}

// ProcedureSQL creates the finish procedure before the undo transaction.
// Write substitutes guardTokenMark. The stock mysql client is required
// because the body uses DELIMITER. The procedure is schema-qualified so the
// session needs no default database.
//
// The section is one raw piece, so the check after the piece sees only the
// last statement. mysql --force keeps going, and a successful CREATE
// PROCEDURE resets @@error_count. Each server statement records the flag
// first. DELIMITER is a client command; the check for CREATE PROCEDURE is
// after DELIMITER ;.
func ProcedureSQL() string {
	return procedureSQL(appliedRecordSQL(), mysqlHandlerSQL(), "CONTINUE")
}

func procedureSQL(check, modeZero, xaStartHandler string) string {
	name := procedureName(guardTokenMark)
	return "SET @binlogviz_saved_notes = @@SESSION.sql_notes, SESSION sql_notes = 0;\n" +
		check +
		"CREATE DATABASE IF NOT EXISTS binlogviz;\n" +
		check +
		"DROP PROCEDURE IF EXISTS " + name + ";\n" +
		check +
		"DELIMITER $$\n" +
		"CREATE PROCEDURE " + name + "()\n" +
		"SQL SECURITY INVOKER\n" +
		"BEGIN\n" +
		"  IF @binlogviz_mode <=> 0 THEN\n" +
		modeZero +
		"  ELSEIF @binlogviz_mode <=> 1 THEN\n" +
		modeOneSQL(xaStartHandler) +
		"  ELSE\n" +
		modeTwoSQL() +
		"  END IF;\n" +
		"END$$\n" +
		"DELIMITER ;\n" +
		check
}

func mysqlHandlerSQL() string {
	return "    BEGIN\n" +
		"      DECLARE CONTINUE HANDLER FOR SQLEXCEPTION\n" +
		"      BEGIN\n" +
		"        GET STACKED DIAGNOSTICS @binlogviz_ncond = NUMBER;\n" +
		captureCondition(1) +
		"        IF @binlogviz_ncond >= 2 THEN\n" +
		captureCondition(2) +
		"        END IF;\n" +
		"        IF @binlogviz_ncond >= 3 THEN\n" +
		captureCondition(3) +
		"        END IF;\n" +
		"        SET @binlogviz_applied = 0;\n" +
		"      END;\n" +
		modeZeroTailSQL()
}

// UndoOpenSQL opens the one undo transaction inside the MySQL procedure.
func UndoOpenSQL() string {
	return undoOpenSQL(appliedRecordSQL())
}

func undoOpenSQL(check string) string {
	return "SET @binlogviz_mode = 1;\n" +
		"CALL " + procedureName(guardTokenMark) + "();\n" + check
}

// modeZeroTailSQL is the rest of mode 0 after the handler: one undo
// statement from @binlogviz_sql, ROW_COUNT() before DEALLOCATE, and the
// E/G/T bookkeeping. The row that failed already set the flag to 0, so no
// count below can turn a failure into a skip.
func modeZeroTailSQL() string {
	return "      SET @binlogviz_use_mode = @binlogviz_next_mode;\n" +
		"      SET @binlogviz_next_mode = NULL;\n" +
		"      IF @binlogviz_use_mode IS NOT NULL THEN\n" +
		"        SET SESSION sql_mode = @binlogviz_use_mode;\n" +
		"      END IF;\n" +
		"      SET @binlogviz_expect = NULL, @binlogviz_guard = NULL, @binlogviz_tally = NULL;\n" +
		"      IF LEFT(@binlogviz_sql, 2) = CONCAT('E', CHAR(10)) THEN\n" +
		"        SET @binlogviz_expect = 1, @binlogviz_tally = 1;\n" +
		"        SET @binlogviz_sql = SUBSTRING(@binlogviz_sql, 3);\n" +
		"      ELSEIF LEFT(@binlogviz_sql, 2) = CONCAT('G', CHAR(10)) THEN\n" +
		"        SET @binlogviz_guard = 1;\n" +
		"        SET @binlogviz_sql = SUBSTRING(@binlogviz_sql, 3);\n" +
		"      ELSEIF LEFT(@binlogviz_sql, 2) = CONCAT('T', CHAR(10)) THEN\n" +
		"        SET @binlogviz_tally = 1;\n" +
		"        SET @binlogviz_sql = SUBSTRING(@binlogviz_sql, 3);\n" +
		"      END IF;\n" +
		"      PREPARE binlogviz_fb_stmt_x9q FROM @binlogviz_sql;\n" +
		"      EXECUTE binlogviz_fb_stmt_x9q;\n" +
		"      SET @binlogviz_rows = ROW_COUNT();\n" +
		"      DEALLOCATE PREPARE binlogviz_fb_stmt_x9q;\n" +
		"      IF @binlogviz_expect <=> 1 AND @binlogviz_applied <=> 1 AND NOT (@binlogviz_rows <=> 1) THEN\n" +
		"        SET @binlogviz_applied = 0;\n" +
		"        SET @binlogviz_errno = IFNULL(@binlogviz_errno, 45000);\n" +
		"        SET @binlogviz_errmsg = IFNULL(@binlogviz_errmsg, CONCAT('keyed undo affected ', IFNULL(@binlogviz_rows, 0), ' rows, expected 1'));\n" +
		"      ELSEIF @binlogviz_guard <=> 1 AND @binlogviz_applied <=> 1 AND NOT (@binlogviz_rows <=> 0 OR @binlogviz_rows <=> 1) THEN\n" +
		"        SET @binlogviz_applied = 0;\n" +
		"        SET @binlogviz_errno = IFNULL(@binlogviz_errno, 45000);\n" +
		"        SET @binlogviz_errmsg = IFNULL(@binlogviz_errmsg, CONCAT('guard undo affected ', IFNULL(@binlogviz_rows, 0), ' rows, expected 0 or 1'));\n" +
		"      ELSEIF @binlogviz_guard <=> 1 AND @binlogviz_applied <=> 1 AND @binlogviz_rows <=> 0 THEN\n" +
		"        SET @binlogviz_m = IFNULL(@binlogviz_m, 0) + 1;\n" +
		"      ELSEIF (@binlogviz_tally <=> 1 OR (@binlogviz_guard <=> 1 AND @binlogviz_rows <=> 1)) AND @binlogviz_applied <=> 1 THEN\n" +
		"        SET @binlogviz_n = IFNULL(@binlogviz_n, 0) + 1;\n" +
		"      END IF;\n" +
		"    END;\n"
}

// modeOneSQL opens the XA. A failure leaves the run flagged, and the
// procedure then makes the session read-only.
func modeOneSQL(handler string) string {
	return "    BEGIN\n" +
		"      DECLARE " + handler + " HANDLER FOR SQLEXCEPTION\n" +
		"      BEGIN\n" +
		"        SET @binlogviz_applied = 0;\n" +
		"        SET @binlogviz_xa = 0;\n" +
		"      END;\n" +
		"      XA START '" + guardTokenMark + "';\n" +
		"      SET @binlogviz_xa = 1;\n" +
		"    END;\n" +
		"    IF NOT (@binlogviz_xa <=> 1) THEN\n" +
		"      SET SESSION TRANSACTION READ ONLY;\n" +
		"    END IF;\n"
}

// modeTwoSQL is the finish. It commits only when the seal, the sticky flag,
// and @binlogviz_want are all 1; otherwise it rolls the XA back.
func modeTwoSQL() string {
	return "    IF @binlogviz_sealed <=> 1 AND @binlogviz_applied <=> 1 AND @binlogviz_want <=> 1 THEN\n" +
		"      BEGIN\n" +
		"        DECLARE EXIT HANDLER FOR SQLEXCEPTION\n" +
		"        BEGIN\n" +
		"          SET @binlogviz_applied = 0;\n" +
		"          BEGIN\n" +
		"            DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN END;\n" +
		"            XA END '" + guardTokenMark + "';\n" +
		"            XA ROLLBACK '" + guardTokenMark + "';\n" +
		"          END;\n" +
		"        END;\n" +
		"        XA END '" + guardTokenMark + "';\n" +
		"        XA COMMIT '" + guardTokenMark + "' ONE PHASE;\n" +
		"      END;\n" +
		"    ELSE\n" +
		"      BEGIN\n" +
		"        DECLARE CONTINUE HANDLER FOR SQLEXCEPTION\n" +
		"        BEGIN\n" +
		"          SET @binlogviz_applied = 0;\n" +
		"        END;\n" +
		"        XA END '" + guardTokenMark + "';\n" +
		"        XA ROLLBACK '" + guardTokenMark + "';\n" +
		"      END;\n" +
		"    END IF;\n"
}

func procedureName(token string) string {
	return "binlogviz.binlogviz_fb_end_" + token
}

func finishBody(name string, want int, dialect Dialect) string {
	var check string
	failure := failAssign
	if dialect == DialectMariaDB {
		check = execCheckSQL + "\n"
		failure = mariaFailAssign
	}
	return fmt.Sprintf("SET @binlogviz_want = %d;\nSET @binlogviz_mode = 2;\nCALL %s();\n%sDROP PROCEDURE IF EXISTS %s;\n%s\n%s\n%s\n%s\n%s\n%s\n%s\n", want, name, check, name, commitSelect, skipCommitSelect, skipSelect, rollbackSelect, failure, failRestore, failApply)
}

func appliedRecordSQL() string {
	return clientDiagSQL + "\n" + clientFlagSQL + "\n" + appliedCheckSQL + "\n"
}

func publishedSuffix(token string, dialect Dialect) string {
	return finishBody(procedureName(token), 0, dialect) + noCommitSQL + "\n"
}

// newApplyNonce is 16 hex characters, one per verify. Tests pin it.
var newApplyNonce = func() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func parsePublishedSuffix(tail string, dialect Dialect) (string, bool) {
	const head = "SET @binlogviz_want = 0;\nSET @binlogviz_mode = 2;\nCALL binlogviz.binlogviz_fb_end_"
	if len(tail) < len(head)+16 || !strings.HasPrefix(tail, head) {
		return "", false
	}
	token := tail[len(head) : len(head)+16]
	return token, strings.Trim(token, "0123456789abcdef") == "" && tail == publishedSuffix(token, dialect)
}

func writeExec(write func(string) error, digest *string, stmt, token string, g Guard) error {
	if err := write(markerExec + "\n"); err != nil {
		return err
	}
	if err := write("SET @binlogviz_sql = " + payloadQuote(stmt) + ";\n"); err != nil {
		return err
	}
	if err := write(digestStepSQL + "\n"); err != nil {
		return err
	}
	*digest = sha256hex(*digest + stmt)
	call := "CALL " + procedureName(token) + "();"
	lines := append([]string{"SET @binlogviz_mode = 0;", call}, g.dialect.checkLines(false, stmt)...)
	for _, line := range lines {
		if err := write(line + "\n"); err != nil {
			return err
		}
	}
	return nil
}

func writeRaw(write func(string) error, digest *string, raw string, g Guard) error {
	if err := write(markerRaw + "\n"); err != nil {
		return err
	}
	if err := write("SET @binlogviz_sql = " + payloadQuote(raw) + ";\n"); err != nil {
		return err
	}
	if err := write(digestStepSQL + "\n"); err != nil {
		return err
	}
	*digest = sha256hex(*digest + raw)
	if err := write(raw); err != nil {
		return err
	}
	// A payload with no newline is one physical line. The break after it is
	// not part of the payload, so the quote needs no backslash. The mode
	// strip is parsed while NO_BACKSLASH_ESCAPES may still be on.
	if !strings.HasSuffix(raw, "\n") {
		if err := write("\n"); err != nil {
			return err
		}
	}
	return write(g.recordSQL())
}

func writeTrailer(write func(string) error, digest, token string, dialect Dialect) error {
	final := sha256hex(digest + trailerMark)
	sealed := "SET @binlogviz_sealed = IF(@binlogviz_digest = '" + final + "' AND NOT (@binlogviz_bad <=> 1), 1, 0);"
	for _, line := range []string{markerTrailer, trailerStepSQL, sealed} {
		if err := write(line + "\n"); err != nil {
			return err
		}
	}
	return write(publishedSuffix(token, dialect))
}

func sha256hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// captureCondition keeps the first diagnostics condition that is a real
// error. STACKED is required: on MySQL 8.0, CURRENT is already cleared when
// PREPARE fails, and the following DEALLOCATE then reports 1243. Condition
// numbers are literals: MySQL 5.7 rejects a variable. Errno 1287 is the
// deprecation warning from assigning a user variable inside an expression,
// and SQLSTATE class 00/01 is success or a warning. The first real errno
// sticks, so a later 1243 does not replace 1143, 1146, or 1054. Three
// conditions are captured; the statement error has been 1 or 2.
func captureCondition(n int) string {
	return fmt.Sprintf("        GET STACKED DIAGNOSTICS CONDITION %d @binlogviz_seen_errno = MYSQL_ERRNO, @binlogviz_seen_sqlstate = RETURNED_SQLSTATE, @binlogviz_seen_msg = MESSAGE_TEXT;\n"+
		"        IF @binlogviz_errno IS NULL AND @binlogviz_seen_errno IS NOT NULL AND NOT (@binlogviz_seen_errno <=> 1287) AND LEFT(IFNULL(@binlogviz_seen_sqlstate, ''), 2) NOT IN ('00', '01') THEN\n"+
		"          SET @binlogviz_errno = @binlogviz_seen_errno, @binlogviz_errmsg = @binlogviz_seen_msg;\n"+
		"        END IF;\n", n)
}
