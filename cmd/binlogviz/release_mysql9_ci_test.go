package binlogviz

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var mysql9ExtraE2ETests = []string{
	"TestFlashbackRoundTripMySQL80BinaryPad",
	"TestFlashbackRoundTripMySQL80GuardSkipMarker",
	"TestFlashbackRoundTripMySQL80Integrity",
	"TestFlashbackRoundTripMySQL80MarkerNewline",
	"TestFlashbackRoundTripMySQL80NoPKGuardRerun",
	"TestFlashbackRoundTripMySQL80PadCharModes",
	"TestFlashbackRoundTripMySQL80PartialCommit",
	"TestFlashbackRoundTripMySQL80PreXAGrantForce",
	"TestFlashbackRoundTripMySQL80RawApplyNoErrorZero",
}

// The 9.x apply round trips close the last C3 gap: production-readiness named
// MySQL 9.x coverage as blocked on a pinned live server, so the job applies the
// same scripts on 9.7 as on the 8.4 LTS line, with no way to silence it.
func TestMySQL9FlashbackE2EJobCannotBeSilenced(t *testing.T) {
	job := mysql9E2EJob(t)
	if !strings.Contains(job, "name: flashback e2e (MySQL 9)") {
		t.Fatal("ci.yml has no job named flashback e2e (MySQL 9)")
	}
	if regexp.MustCompile(`(?m)^\s+(?:- )?if:`).MatchString(job) || strings.Contains(job, "continue-on-error") {
		t.Fatalf("MySQL 9 e2e must fail the workflow, not be skipped or continue-on-error:\n%s", job)
	}
	if !regexp.MustCompile(`(?m)^        image: mysql:9\.[0-9]+\.[0-9]+$`).MatchString(job) {
		t.Fatalf("MySQL 9 e2e service is not pinned to a 9.x patch release:\n%s", job)
	}
	for _, want := range []string{
		"actions/checkout@v7",
		"actions/setup-go@v7",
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
			t.Fatalf("MySQL 9 e2e job lost %q:\n%s", want, job)
		}
	}
}

func TestMySQL9FlashbackE2ERequiresActualPass(t *testing.T) {
	job := mysql9E2EJob(t)
	_, tail, ok := strings.Cut(job, "      - name: Round-trip flashback on MySQL 9\n")
	if !ok {
		t.Fatal("missing MySQL 9 round-trip step")
	}
	roundTrip, guard, ok := strings.Cut(tail, "      - name: Guard SQL on MySQL 9\n")
	if !ok {
		t.Fatal("missing MySQL 9 guard step")
	}
	for _, step := range []string{roundTrip, guard} {
		for _, want := range []string{
			"set -euo pipefail",
			`if grep -E '^[[:space:]]*--- SKIP:' "$log"; then`,
			`if ! grep -q -E "^--- PASS: ${name} \\(" "$log"; then`,
		} {
			if !strings.Contains(step, want) {
				t.Fatalf("MySQL 9 step lost %q", want)
			}
		}
		if strings.Count(step, "exit 1") != 2 {
			t.Fatal("MySQL 9 step must fail on a skip or missing pass")
		}
	}
	for _, want := range []string{
		"SELECT @@version, @@log_bin, @@binlog_format, @@binlog_row_image, @@binlog_row_metadata, @@gtid_mode, @@binlog_checksum",
		`[[ "$1" != 9.7.* ]]`,
		`[ "$2" != "1" ] || [ "$3" != "ROW" ] || [ "$4" != "FULL" ] || [ "$5" != "FULL" ] || [ "$6" != "ON" ] || [ "$7" != "CRC32" ]`,
		"docker restart",
		`BINLOGVIZ_FLASHBACK_E2E: "1"`,
		`BINLOGVIZ_MYSQL: docker exec -i -e MYSQL_PWD=e2e9 ${{ job.services.mysql9.id }} mysql --protocol=socket -uroot`,
		`BINLOGVIZ_E2E_DATADIR_PREFIX: "${{ job.services.mysql9.id }}:"`,
		`run="^(${names// /|})$"`,
		`-v ./cmd/binlogviz -run "$run"`,
		`for name in $names; do`,
		`BINLOGVIZ_GUARD_MYSQL: docker exec -i -e MYSQL_PWD=e2e9 ${{ job.services.mysql9.id }} mysql --protocol=socket -uroot`,
		"-v ./internal/guard",
		"-run 'OnServer'",
		"for name in " + strings.Join(guardOnServerTests, " ") + "; do",
	} {
		if !strings.Contains(job, want) {
			t.Fatalf("MySQL 9 e2e job no longer proves real execution: missing %q", want)
		}
	}
	_, names, _ := strings.Cut(roundTrip, "names='")
	names, _, _ = strings.Cut(names, "'")
	required := strings.Fields(names)
	if len(required) != len(mysql84E2ETests)+len(mysql9ExtraE2ETests) {
		t.Fatalf("MySQL 9 e2e selects the wrong number of tests: %v", required)
	}
	for _, name := range append(append([]string(nil), mysql84E2ETests...), mysql9ExtraE2ETests...) {
		if !slices.Contains(required, name) {
			t.Fatalf("MySQL 9 e2e job does not both run and require %s", name)
		}
	}
}

func mysql9E2EJob(t *testing.T) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	return ciJob(t, string(body), "flashback-e2e-mysql9")
}
