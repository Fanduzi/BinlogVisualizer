package binlogviz

import (
	"net"
	"os"
	"strings"
	"testing"

	"binlogviz/internal/guard"
)

func TestMariaDBRemoteDump(t *testing.T) {
	mariaE2E(t)
	host, port, err := net.SplitHostPort(os.Getenv("BINLOGVIZ_MARIADB_REMOTE_HOST"))
	if err != nil || host == "" || port == "" {
		t.Fatal("MariaDB remote e2e needs BINLOGVIZ_MARIADB_REMOTE_HOST as host:port")
	}
	mariaSQL(t, `
DROP USER IF EXISTS 'binlogviz_remote'@'%';
CREATE USER 'binlogviz_remote'@'%' IDENTIFIED BY 'mariaremote-pw';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'binlogviz_remote'@'%';`)
	t.Cleanup(func() { _, _ = mariaRun(t, true, "DROP USER IF EXISTS 'binlogviz_remote'@'%';") })
	t.Setenv("BINLOGVIZ_MYSQL_PASSWORD", "mariaremote-pw")
	remote := []string{"--host", host, "--port", port, "--user", "binlogviz_remote", "--include-table", "mariaremote.t"}

	mariaSetup(t, "mariaremote", "CREATE TABLE mariaremote.t (id INT PRIMARY KEY, v INT NOT NULL);")
	mariaSQL(t, "INSERT INTO mariaremote.t VALUES (1, 10)")
	startGTID := mariaValue(t, "SELECT @@GLOBAL.gtid_binlog_pos")
	if len(strings.Split(startGTID, "-")) != 3 {
		t.Fatalf("expected a single MariaDB GTID, got %q", startGTID)
	}
	start := strings.Fields(mariaValue(t, "SHOW MASTER STATUS"))
	if len(start) < 2 {
		t.Fatalf("missing file and position from SHOW MASTER STATUS: %v", start)
	}
	mariaSQL(t, `
START TRANSACTION;
UPDATE mariaremote.t SET v = 11 WHERE id = 1;
INSERT INTO mariaremote.t VALUES (2, 20);
COMMIT;`)

	incident := []mbImage{
		{op: "UPDATE", before: []string{"1", "10"}, after: []string{"1", "11"}},
		{op: "INSERT", after: []string{"2", "20"}},
	}
	full := append([]mbImage{{op: "INSERT", after: []string{"1", "10"}}}, incident...)
	t.Run("file_dump", func(t *testing.T) {
		assertMariaRemoteRows(t, full, 2, append(remote, "--start-file", start[0])...)
	})
	t.Run("gtid_dump", func(t *testing.T) {
		assertMariaRemoteRows(t, incident, 1, append(remote, "--start-gtid", startGTID)...)
	})
	t.Run("flashback", func(t *testing.T) {
		script, stderr, err := executeFlashbackLikeMain(t, append(remote,
			"--start-file", start[0], "--start-pos", start[1])...)
		if err != nil {
			t.Fatalf("remote flashback: %v\n%s", err, stderr)
		}
		if !strings.Contains(script, guard.MySQLStopSQL()) {
			t.Fatalf("expected MariaDB apply dialect:\n%s", script)
		}
		out := mariaSQL(t, mariaVerified(t, script))
		if !hasOutputLine(out, "binlogviz: undo committed, 2 statements") {
			t.Fatalf("remote undo did not commit:\n%s", out)
		}
		if got := mariaValue(t, "SELECT CONCAT(id, ':', v) FROM mariaremote.t ORDER BY id"); got != "1:10" {
			t.Fatalf("restored rows = %q, want 1:10", got)
		}
	})
}

func assertMariaRemoteRows(t *testing.T, want []mbImage, transactions int, args ...string) {
	t.Helper()
	out, stderr, err := executeAnalyzeLikeMain(t, append(args,
		"--show-rows", "--top-transactions", "0", "--format", "json")...)
	if err != nil {
		t.Fatalf("remote analyze: %v\n%s", err, stderr)
	}
	doc := decodeRowReport(t, out)
	rows := vizRowsInOrder(doc)
	if doc.Summary.TotalTransactions != transactions || doc.Summary.TotalRows != len(want) || len(rows) != len(want) {
		t.Fatalf("wanted %d transactions and %d rows, got %+v with %d row images", transactions, len(want), doc.Summary, len(rows))
	}
	for i, image := range rows {
		if image.Op != want[i].op || !rowCellsMatch(image, want[i]) {
			t.Fatalf("row %d = %+v, want %+v", i, image, want[i])
		}
	}
}
