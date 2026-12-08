package binlogviz

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var mysql84E2ETests = []string{
	"TestFlashbackRoundTripMySQL80",
	"TestFlashbackMinimalMetadataMySQL80",
	"TestFlashbackStaleDefinitionKeyMySQL80",
	"TestNumericDecodeMySQL80",
	"TestFlashbackFailedApplyDropsAndSignals",
	"TestAnalyzeRemoteMySQL80",
	"TestRedoReplayMySQL80",
	"TestRedoRemoteMySQL80",
	"TestFlashbackRemoteMySQL80",
	"TestRedoWhereReplayMySQL80",
	"TestFlashbackWhereMySQL80",
	"TestSplitFlashbackPerTableRoundTrip",
	"TestSplitRedoPartsRoundTrip",
	"TestAnalyzeFingerprintsMySQL80",
	"TestAnalyzeThreadIDMySQL80",
}

var guardOnServerTests = []string{
	"TestGuardMessageOnServer",
	"TestGuardMatchOnServer",
	"TestGuardMessageCutSweepOnServer",
}

// The 8.4 apply round trips are the LTS evidence behind production-readiness
// C3: a pinned 8.4 service, the same flags as 8.0, and no way to silence it.
func TestMySQL84FlashbackE2EJobCannotBeSilenced(t *testing.T) {
	job := mysql84E2EJob(t)
	if !strings.Contains(job, "name: flashback e2e (MySQL 8.4)") {
		t.Fatal("ci.yml has no job named flashback e2e (MySQL 8.4)")
	}
	if regexp.MustCompile(`(?m)^    if:`).MatchString(job) || strings.Contains(job, "continue-on-error") {
		t.Fatalf("MySQL 8.4 e2e must fail the workflow, not be skipped or continue-on-error:\n%s", job)
	}
	for _, want := range []string{
		"actions/checkout@v7",
		"actions/setup-go@v7",
		"image: mysql:8.4.",
		"ports:\n          - 3306:3306",
		"mysqladmin ping",
		"server-id=1",
		"log_bin=mysql-bin",
		"binlog_format=ROW",
		"binlog_row_image=FULL",
		"binlog_row_metadata=FULL",
		"gtid_mode=ON",
		"binlog_checksum=CRC32",
		"binlog_rows_query_log_events=ON",
	} {
		if !strings.Contains(job, want) {
			t.Fatalf("MySQL 8.4 e2e job lost %q:\n%s", want, job)
		}
	}
}

func TestMySQL84FlashbackE2ERequiresActualPass(t *testing.T) {
	job := mysql84E2EJob(t)
	for _, want := range []string{
		"SELECT @@version",
		`[[ "$1" != 8.4.* ]]`,
		`BINLOGVIZ_FLASHBACK_E2E: "1"`,
		`BINLOGVIZ_MYSQL: docker exec -i -e MYSQL_PWD=e2e84 ${{ job.services.mysql84.id }} mysql --protocol=socket -uroot`,
		`BINLOGVIZ_E2E_DATADIR_PREFIX: "${{ job.services.mysql84.id }}:"`,
		`if grep -E '^[[:space:]]*--- SKIP:' "$log"; then`,
		`echo "MySQL 8.4 e2e skipped" >&2` + "\n            exit 1",
		`if ! grep -q -E "^--- PASS: ${name} \\(" "$log"; then`,
		"internal/guard",
		"-run 'OnServer'",
		`BINLOGVIZ_GUARD_MYSQL: docker exec -i`,
		"set -euo pipefail",
	} {
		if !strings.Contains(job, want) {
			t.Fatalf("MySQL 8.4 e2e job no longer proves real execution: missing %q", want)
		}
	}
	for _, name := range mysql84E2ETests {
		if !strings.Contains(job, name) {
			t.Fatalf("MySQL 8.4 e2e job does not run %s", name)
		}
	}
	for _, name := range guardOnServerTests {
		if !strings.Contains(job, name) {
			t.Fatalf("MySQL 8.4 e2e job does not require %s", name)
		}
	}
}

func mysql84E2EJob(t *testing.T) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	return ciJob(t, string(body), "flashback-e2e-mysql84")
}
