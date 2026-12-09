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
		"subjectAltName=IP:127.0.0.1,DNS:localhost",
		"extendedKeyUsage=serverAuth",
		"extendedKeyUsage=clientAuth",
		"chown -R mysql:mysql /etc/mysql/binlogviz-tls",
		"chmod 600 /etc/mysql/binlogviz-tls/server.key",
		"ssl_ca=/etc/mysql/binlogviz-tls/ca.pem",
		"ssl_cert=/etc/mysql/binlogviz-tls/server.pem",
		"ssl_key=/etc/mysql/binlogviz-tls/server.key",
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

// The remote TLS step is the only place the certificate modes meet a real
// server, so a skip or a -run miss must fail the job that owns it.
func TestMySQL84RemoteTLSJobRequiresActualPass(t *testing.T) {
	_, step, found := strings.Cut(mysql84E2EJob(t), "\n      - name: Remote TLS and mTLS on MySQL 8.4\n")
	if !found {
		t.Fatal("MySQL 8.4 e2e is missing the remote TLS step")
	}
	step, _, _ = strings.Cut(step, "\n      - ")
	if regexp.MustCompile(`(?m)^        if:`).MatchString(step) || strings.Contains(step, "|| true") || strings.Contains(step, "set +") {
		t.Fatal("MySQL 8.4 remote TLS step must run and propagate failures")
	}
	for _, want := range []string{
		`BINLOGVIZ_FLASHBACK_E2E: "1"`,
		`BINLOGVIZ_E2E_TLS: "1"`,
		`BINLOGVIZ_MYSQL: docker exec -i -e MYSQL_PWD=e2e84 ${{ job.services.mysql84.id }} mysql --protocol=socket -uroot`,
		`BINLOGVIZ_E2E_TLS_CA: ${{ runner.temp }}/binlogviz-mysql84-tls/ca.pem`,
		`BINLOGVIZ_E2E_TLS_CERT: ${{ runner.temp }}/binlogviz-mysql84-tls/client.pem`,
		`BINLOGVIZ_E2E_TLS_KEY: ${{ runner.temp }}/binlogviz-mysql84-tls/client.key`,
		`BINLOGVIZ_E2E_TLS_WRONG_CA: ${{ runner.temp }}/binlogviz-mysql84-tls/wrong-ca.pem`,
		`go test -count=1 -timeout 4m -v ./cmd/binlogviz -run '^TestRemoteTLSMutualAuthMySQL84$' 2>&1 | tee "$log"`,
		`if grep -E '^[[:space:]]*--- SKIP:' "$log"; then` + "\n" +
			`            echo "MySQL 8.4 remote TLS e2e skipped" >&2` + "\n            exit 1",
		`if ! grep -q -E '^--- PASS: TestRemoteTLSMutualAuthMySQL84 \(' "$log"; then` + "\n" +
			`            echo "missing --- PASS for TestRemoteTLSMutualAuthMySQL84" >&2` + "\n            exit 1",
		"set -euo pipefail",
	} {
		if !strings.Contains(step, want) {
			t.Fatalf("MySQL 8.4 remote TLS step no longer proves real execution: missing %q", want)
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
