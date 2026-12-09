package binlogviz

import (
	"net"
	"os"
	"strings"
	"testing"

	"binlogviz/internal/clierr"
	"binlogviz/internal/remote"
)

func TestRemoteTLSMutualAuthMySQL84(t *testing.T) {
	ca, cert, key := os.Getenv("BINLOGVIZ_E2E_TLS_CA"), os.Getenv("BINLOGVIZ_E2E_TLS_CERT"), os.Getenv("BINLOGVIZ_E2E_TLS_KEY")
	wrongCA := os.Getenv("BINLOGVIZ_E2E_TLS_WRONG_CA")
	if os.Getenv("BINLOGVIZ_FLASHBACK_E2E") != "1" || (ca == "" && cert == "" && key == "" && wrongCA == "") {
		if os.Getenv("BINLOGVIZ_E2E_TLS") == "1" {
			t.Fatal("MySQL TLS e2e requires BINLOGVIZ_FLASHBACK_E2E=1 and the TLS certificate paths")
		}
		t.Skip("set BINLOGVIZ_FLASHBACK_E2E=1 and the TLS certificate paths to run against a live MySQL 8.4 server")
	}
	if ca == "" || cert == "" || key == "" || wrongCA == "" {
		t.Fatal("MySQL TLS e2e needs BINLOGVIZ_E2E_TLS_CA, BINLOGVIZ_E2E_TLS_CERT, BINLOGVIZ_E2E_TLS_KEY, and BINLOGVIZ_E2E_TLS_WRONG_CA")
	}
	forceEnglishRuntimeOutput(t)
	file := setupRemoteTLSMySQL84(t)
	host := e2eRemoteHost()
	_, port, err := net.SplitHostPort(host)
	if err != nil {
		t.Fatal(err)
	}
	// Docker publishes the same service on both loopback addresses. The
	// server certificate's IP SAN covers only the IPv4 address.
	other := net.JoinHostPort("::1", port)
	base := []string{"--start-file", file, "--include-table", "tlssrc.t"}
	t.Setenv("BINLOGVIZ_MYSQL_PASSWORD", "tlstest-pw")

	t.Run("verify_ca_without_matching_name", func(t *testing.T) {
		assertTLSAnalyzeRows(t, mysqlTLSFlags(base, other, "binlogviz_tls", "verify_ca", ca)...)
	})
	t.Run("verify_identity", func(t *testing.T) {
		assertTLSAnalyzeRows(t, mysqlTLSFlags(base, host, "binlogviz_tls", "verify_identity", ca)...)
	})
	for _, mode := range []string{"verify_ca", "verify_identity"} {
		t.Run(mode+"_wrong_ca", func(t *testing.T) {
			args := mysqlTLSFlags(base, host, "binlogviz_tls", mode, wrongCA)
			assertKind(t, execRoot(t, append([]string{"analyze"}, args...)...), clierr.KindInput, string(remote.ReasonTLS))
		})
	}
	t.Run("verify_identity_mismatched_name", func(t *testing.T) {
		args := mysqlTLSFlags(base, other, "binlogviz_tls", "verify_identity", ca)
		assertKind(t, execRoot(t, append([]string{"analyze"}, args...)...), clierr.KindInput, string(remote.ReasonTLS))
	})
	t.Run("require_x509", func(t *testing.T) {
		t.Setenv("BINLOGVIZ_MYSQL_PASSWORD", "tlstest-x509-pw")
		args := mysqlTLSFlags(base, host, "binlogviz_x509", "verify_identity", ca)
		for _, tc := range []struct{ command, want string }{
			{"analyze", "Total Rows"},
			{"flashback", "DELETE FROM `tlssrc`.`t` WHERE `id` <=> 1"},
			{"redo", "INSERT INTO `tlssrc`.`t` (`id`, `v`) VALUES (1, 10)"},
		} {
			t.Run(tc.command, func(t *testing.T) {
				flags := append([]string{tc.command}, args...)
				assertKind(t, execRoot(t, flags...), clierr.KindInput, string(remote.ReasonAuth))
				code, out, stderr := runRoot(t, append(flags, "--ssl-cert", cert, "--ssl-key", key)...)
				if code != 0 || !strings.Contains(out, tc.want) {
					t.Fatalf("%s with a client certificate: exit %d, missing %q\nstdout:\n%s\nstderr:\n%s", tc.command, code, tc.want, out, stderr)
				}
			})
		}
	})
}

func setupRemoteTLSMySQL84(t *testing.T) string {
	t.Helper()
	if version := mysqlBatchValue(e2eMySQL(t, "SELECT @@version")); !strings.HasPrefix(version, "8.4.") {
		t.Fatalf("expected MySQL 8.4, got %q", version)
	}
	e2eMySQL(t, `
DROP DATABASE IF EXISTS tlssrc;
CREATE DATABASE tlssrc;
CREATE TABLE tlssrc.t (id INT PRIMARY KEY, v INT NOT NULL);
DROP USER IF EXISTS 'binlogviz_tls'@'%', 'binlogviz_x509'@'%';
CREATE USER 'binlogviz_tls'@'%' IDENTIFIED BY 'tlstest-pw';
CREATE USER 'binlogviz_x509'@'%' IDENTIFIED BY 'tlstest-x509-pw' REQUIRE X509;
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'binlogviz_tls'@'%', 'binlogviz_x509'@'%';
FLUSH LOGS;
INSERT INTO tlssrc.t VALUES (1, 10);`)
	t.Cleanup(func() {
		_, _ = e2eMySQLResult(t, "DROP USER IF EXISTS 'binlogviz_tls'@'%', 'binlogviz_x509'@'%'; DROP DATABASE IF EXISTS tlssrc;")
	})
	logs := binlogNames(t, e2eMySQL(t, "SHOW BINARY LOGS"))
	return logs[len(logs)-1]
}

func mysqlTLSFlags(base []string, host, user, mode, ca string) []string {
	return append([]string{"--host", host, "--user", user, "--ssl-mode", mode, "--ssl-ca", ca}, base...)
}

func assertTLSAnalyzeRows(t *testing.T, args ...string) {
	t.Helper()
	out, stderr, err := executeAnalyzeLikeMain(t, append(args, "--format", "json")...)
	if err != nil {
		t.Fatalf("remote TLS analyze: %v\n%s", err, stderr)
	}
	if rows := decodeRowReport(t, out).Summary.TotalRows; rows != 1 {
		t.Fatalf("remote TLS analyze read %d rows, want 1", rows)
	}
}
