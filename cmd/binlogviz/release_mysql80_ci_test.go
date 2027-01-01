package binlogviz

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The MySQL 8.0 e2e job is production-readiness C1: pinned to a concrete 8.0
// patch image (not the drifting runner-preinstalled server), sharing its Unix
// socket with the host so --socket e2e stays active, and unsilenceable.
func TestMySQL80FlashbackE2EJobIsPinnedAndCannotBeSilenced(t *testing.T) {
	job := mysql80E2EJob(t)
	if !strings.Contains(job, "name: flashback e2e") {
		t.Fatal("ci.yml has no job named flashback e2e")
	}
	if regexp.MustCompile(`(?m)^\s+(?:- )?if:`).MatchString(job) || strings.Contains(job, "continue-on-error") {
		t.Fatalf("MySQL 8.0 e2e must fail the workflow, not be skipped or continue-on-error:\n%s", job)
	}
	if !regexp.MustCompile(`(?m)^        image: mysql:8\.0\.[0-9]+$`).MatchString(job) {
		t.Fatalf("MySQL 8.0 e2e service is not pinned to an 8.0.x patch release:\n%s", job)
	}
	for _, want := range []string{
		"actions/checkout@v7",
		"actions/setup-go@v7",
		"ports:\n          - 3306:3306",
		"volumes:\n          - /tmp/binlogviz-mysql80-sock:/var/run/binlogviz-sock",
		"mysqladmin ping",
		"server-id=1",
		"log_bin=mysql-bin",
		"binlog_format=ROW",
		"binlog_row_image=FULL",
		"binlog_row_metadata=FULL",
		"gtid_mode=ON",
		"binlog_checksum=CRC32",
		"binlog_rows_query_log_events=ON",
		"socket=/var/run/binlogviz-sock/mysqld.sock",
		"SELECT @@version, @@log_bin, @@binlog_format, @@binlog_row_image, @@binlog_row_metadata, @@gtid_mode, @@binlog_checksum",
		`[[ "$1" != 8.0.* ]]`,
		"BINLOGVIZ_FLASHBACK_E2E=1",
		`BINLOGVIZ_E2E_DATADIR_PREFIX: "${{ job.services.mysql80.id }}:"`,
		"BINLOGVIZ_E2E_SOCKET: /tmp/binlogviz-mysql80-sock/mysqld.sock",
		"BINLOGVIZ_GUARD_MYSQL: docker exec -i -e MYSQL_PWD=e2e80",
	} {
		if !strings.Contains(job, want) {
			t.Fatalf("MySQL 8.0 e2e job lost %q:\n%s", want, job)
		}
	}
	for _, name := range mysql84E2ETests {
		if !strings.Contains(job, name) {
			t.Fatalf("MySQL 8.0 e2e job does not run %s", name)
		}
	}
	for _, name := range guardOnServerTests {
		if !strings.Contains(job, name) {
			t.Fatalf("MySQL 8.0 e2e job does not require %s", name)
		}
	}
}

func mysql80E2EJob(t *testing.T) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	return ciJob(t, string(body), "flashback-e2e")
}
