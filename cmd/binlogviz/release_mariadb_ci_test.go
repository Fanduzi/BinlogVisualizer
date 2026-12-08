package binlogviz

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestReleaseMariaDBCIJobCannotBeSilenced(t *testing.T) {
	root := repoRoot(t)
	workflow, err := os.ReadFile(filepath.Join(root, ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var ci struct {
		Jobs map[string]struct {
			Name            string
			If              string
			ContinueOnError string `yaml:"continue-on-error"`
			Services        map[string]struct{ Image, Command string }
			Steps           []struct {
				Name, If, Run   string
				ContinueOnError string `yaml:"continue-on-error"`
			}
		}
	}
	if err := yaml.Unmarshal(workflow, &ci); err != nil {
		t.Fatal(err)
	}
	job, ok := ci.Jobs["flashback-e2e-mariadb"]
	if !ok || job.Name != "MariaDB flashback e2e" || job.If != "" || job.ContinueOnError != "" {
		t.Fatal("the MariaDB flashback job must always run and propagate failures")
	}
	for name, version := range map[string]string{"mariadb1011": "10.11", "mariadb118": "11.8"} {
		service := job.Services[name]
		if !regexp.MustCompile(`^mariadb:` + regexp.QuoteMeta(version) + `\.[0-9]+$`).MatchString(service.Image) {
			t.Errorf("%s needs a pinned MariaDB %s patch tag, got %q", name, version, service.Image)
		}
		for _, flag := range []string{"--server-id=1", "--log-bin=mysql-bin", "--binlog-format=ROW", "--binlog-row-image=FULL", "--binlog-row-metadata=FULL"} {
			if !strings.Contains(service.Command, flag) {
				t.Errorf("%s lacks %s", name, flag)
			}
		}
	}
	runs := make(map[string]string)
	for _, step := range job.Steps {
		if step.If != "" || step.ContinueOnError != "" {
			t.Errorf("step %q may be skipped or its failure ignored", step.Name)
		}
		runs[step.Name] = step.Run
	}
	assertMariaDBCIRun(t, runs["Verify both MariaDB servers"], []string{
		"set -euo pipefail", "SELECT VERSION()", `"${want}".*MariaDB*)`, "exit 1",
		`check 10.11 "${{ job.services.mariadb1011.id }}"`, `check 11.8 "${{ job.services.mariadb118.id }}"`,
	})
	names := mariaE2ETestNames(t, filepath.Join(root, "cmd", "binlogviz", "flashback_mariadb_e2e_test.go"))
	assertMariaDBCIRun(t, runs["MariaDB flashback matrix"], []string{
		"set -euo pipefail", "names='" + strings.Join(names, " ") + "'", `run="^(${names// /|})$"`,
		`for pair in "10.11:${{ job.services.mariadb1011.id }}" "11.8:${{ job.services.mariadb118.id }}"; do`,
		"BINLOGVIZ_MARIADB_E2E=1", "BINLOGVIZ_MARIADB_MYSQL=", `BINLOGVIZ_MARIADB_DATADIR_PREFIX="${id}:"`,
		`go test -count=1 -timeout 8m -v ./cmd/binlogviz -run "$run" 2>&1 | tee "$log"`,
		`(?s)if grep -E .*--- SKIP:.*?exit 1`,
		`(?s)for name in \$names; do\s+if ! grep -q -E "\^--- PASS: .*?exit 1`,
	})
}

func assertMariaDBCIRun(t *testing.T, script string, checks []string) {
	t.Helper()
	for _, check := range checks {
		var found bool
		if strings.HasPrefix(check, "(?s)") {
			found = regexp.MustCompile(check).MatchString(script)
		} else {
			found = strings.Contains(script, check)
		}
		if !found {
			t.Errorf("MariaDB flashback job must enforce %q", check)
		}
	}
	if strings.Contains(script, "|| true") || strings.Contains(script, "exit 0") || strings.Contains(script, "set +") {
		t.Error("MariaDB flashback job masks failures")
	}
}

func mariaE2ETestNames(t *testing.T, path string) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && strings.HasPrefix(fn.Name.Name, "Test") {
			names = append(names, fn.Name.Name)
		}
	}
	if len(names) < 7 {
		t.Fatalf("MariaDB apply matrix is incomplete: %v", names)
	}
	return names
}
