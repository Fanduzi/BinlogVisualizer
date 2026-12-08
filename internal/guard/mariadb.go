package guard

import (
	"fmt"
	"strings"
)

// The MariaDB apply dialect (ADR 0034). A script rendered from a MariaDB
// binlog keeps every ADR 0014 guarantee and prints the same client lines as a
// MySQL script. What changes is the finish procedure and the check lines:
// MariaDB has no GET STACKED DIAGNOSTICS, and its GET DIAGNOSTICS reads the
// current condition area rather than a stacked one.
//
// On 10.11.20 and 11.8.10 the mode-0 handler reads the original server
// error in condition 1, and CALL returns with @@error_count at zero.

// Bind the dialect to the digest so replacing the init and all check lines
// cannot turn an existing seal into one for the other server family.
const mariaDigestDomain = digestDomain + "-mariadb"
const mariaDigestInitSQL = "SET @binlogviz_digest = SHA2('" + mariaDigestDomain + "', 256), @binlogviz_applied = 1, @binlogviz_errno = NULL, @binlogviz_errmsg = NULL, @binlogviz_n = 0, @binlogviz_m = 0, @binlogviz_xa = 0, @binlogviz_saved_notes = NULL;"

func (d Dialect) domain() string {
	if d == DialectMariaDB {
		return mariaDigestDomain
	}
	return digestDomain
}

func (d Dialect) initSQL() string {
	if d == DialectMariaDB {
		return mariaDigestInitSQL
	}
	return digestInitSQL
}

// The client already prints errors outside the handler. Also signal any
// failed verified apply whose handler could not record an errno.
var mariaFailAssign = "SET @binlogviz_fail = IF(@binlogviz_want <=> 1 AND NOT (@binlogviz_sealed <=> 1 AND @binlogviz_applied <=> 1) AND @binlogviz_errno IS NULL, '" + rollbackMessage + "', " + failExpr + ");"

// MariaDBStopMessage is the error a MySQL-dialect script raises on a MariaDB
// server. It is a sql_mode value, so it has no commas.
const MariaDBStopMessage = "binlogviz: flashback apply does not support MariaDB; no rows were changed; see docs/concept/limitations.md"

// MariaDBStopSQL stops a MySQL-dialect script on MariaDB before anything
// else runs. On MySQL it runs DO 0. It is one raw piece: the check lines
// after it read the previous statement, so the flag is set here directly.
func MariaDBStopSQL() string {
	maria := "LOCATE('MariaDB', @@version) > 0"
	return "SET @binlogviz_applied = IF(" + maria + ", 0, @binlogviz_applied), " +
		"@binlogviz_errmsg = IF(" + maria + " AND @binlogviz_errno IS NULL, '" + MariaDBStopMessage + "', @binlogviz_errmsg), " +
		"@binlogviz_errno = IF(" + maria + " AND @binlogviz_errno IS NULL, 1235, @binlogviz_errno);\n" +
		"SET @binlogviz_maria_sql = IF(" + maria + ", 'SET SESSION sql_mode = ''" + MariaDBStopMessage + "''', 'DO 0');\n" +
		"PREPARE binlogviz_fb_maria_x9q FROM @binlogviz_maria_sql;\n" +
		"EXECUTE binlogviz_fb_maria_x9q;\n" +
		"DEALLOCATE PREPARE binlogviz_fb_maria_x9q;\n"
}

// MySQLStopMessage is the error a MariaDB-dialect script raises on MySQL. It
// is a sql_mode value, so it has no commas.
const MySQLStopMessage = "binlogviz: MariaDB flashback script cannot be applied on MySQL; no rows were changed"

// MySQLStopSQL stops a MariaDB-dialect script on MySQL before anything else
// runs, so the other direction of the cross-flavor check reads the same way
// as MariaDBStopSQL. On MariaDB it runs DO 0.
func MySQLStopSQL() string {
	mysql := "LOCATE('MariaDB', @@version) = 0"
	return "SET @binlogviz_applied = IF(" + mysql + ", 0, @binlogviz_applied), " +
		"@binlogviz_errmsg = IF(" + mysql + " AND @binlogviz_errno IS NULL, '" + MySQLStopMessage + "', @binlogviz_errmsg), " +
		"@binlogviz_errno = IF(" + mysql + " AND @binlogviz_errno IS NULL, 1235, @binlogviz_errno);\n" +
		"SET @binlogviz_mysql_sql = IF(" + mysql + ", 'SET SESSION sql_mode = ''" + MySQLStopMessage + "''', 'DO 0');\n" +
		"PREPARE binlogviz_fb_mysql_x9q FROM @binlogviz_mysql_sql;\n" +
		"EXECUTE binlogviz_fb_mysql_x9q;\n" +
		"DEALLOCATE PREPARE binlogviz_fb_mysql_x9q;\n"
}

// ProcedureSQLMariaDB creates the MariaDB finish procedure. Its mode-0
// handler reads the current condition area. The XA start handler exits its
// block on failure so the following assignment cannot mark the XA started.
func ProcedureSQLMariaDB() string {
	modeZero := "    BEGIN\n" +
		"      DECLARE CONTINUE HANDLER FOR SQLEXCEPTION\n" +
		"      BEGIN\n" +
		"        GET DIAGNOSTICS @binlogviz_ncond = NUMBER;\n" +
		"        IF @binlogviz_ncond >= 1 THEN\n" +
		mariaCondition(1) +
		"        END IF;\n" +
		"        IF @binlogviz_ncond >= 2 THEN\n" +
		mariaCondition(2) +
		"        END IF;\n" +
		"        IF @binlogviz_ncond >= 3 THEN\n" +
		mariaCondition(3) +
		"        END IF;\n" +
		"        SET @binlogviz_applied = 0;\n" +
		"      END;\n" +
		modeZeroTailSQL()
	return procedureSQL(execCheckSQL+"\n", "    IF @binlogviz_xa <=> 1 AND @binlogviz_applied <=> 1 THEN\n"+
		"  "+strings.ReplaceAll(strings.TrimSuffix(modeZero, "\n"), "\n", "\n  ")+"\n    END IF;\n", "EXIT")
}

// mariaCondition keeps the first condition that is a real error. MariaDB
// reports the statement error as condition 1, and reading up to the count
// read above never asks for a missing condition (ERROR 1758).
func mariaCondition(n int) string {
	return fmt.Sprintf("        GET DIAGNOSTICS CONDITION %d @binlogviz_seen_errno = MYSQL_ERRNO, @binlogviz_seen_sqlstate = RETURNED_SQLSTATE, @binlogviz_seen_msg = MESSAGE_TEXT;\n"+
		"        IF @binlogviz_errno IS NULL AND @binlogviz_seen_errno IS NOT NULL AND LEFT(IFNULL(@binlogviz_seen_sqlstate, ''), 2) NOT IN ('00', '01') THEN\n"+
		"          SET @binlogviz_errno = @binlogviz_seen_errno, @binlogviz_errmsg = @binlogviz_seen_msg;\n"+
		"        END IF;\n", n)
}
