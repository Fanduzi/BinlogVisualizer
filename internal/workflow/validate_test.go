package workflow

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlogviz/internal/clierr"
)

func TestPlanInputWarningsPlaceholder(t *testing.T) {
	plan := Plan{
		Defaults: Defaults{Input: InputDefaults{FromDir: "PLACEHOLDER/binlog", Prefix: "mysql-bin."}},
	}
	warnings := PlanInputWarnings(plan)
	if len(warnings) < 2 {
		t.Fatalf("expected placeholder and missing-dir warnings, got %v", warnings)
	}
	joined := strings.Join(warnings, "\n")
	if !strings.Contains(joined, "placeholder") {
		t.Fatalf("expected placeholder warning, got %v", warnings)
	}
	if !strings.Contains(joined, "does not exist") {
		t.Fatalf("expected missing from_dir warning, got %v", warnings)
	}
}

func TestPlanInputWarningsMissingDirectory(t *testing.T) {
	plan := Plan{
		Defaults: Defaults{Input: InputDefaults{FromDir: filepath.Join(t.TempDir(), "no-such-binlog"), Prefix: "mysql-bin."}},
	}
	warnings := PlanInputWarnings(plan)
	if len(warnings) != 1 {
		t.Fatalf("expected 1 missing-dir warning, got %v", warnings)
	}
	if !strings.Contains(warnings[0], "does not exist") {
		t.Fatalf("expected missing from_dir warning, got %v", warnings)
	}
}

func TestPlanInputWarningsExistingDirectory(t *testing.T) {
	dir := t.TempDir()
	plan := Plan{
		Defaults: Defaults{Input: InputDefaults{FromDir: dir, Prefix: "mysql-bin."}},
	}
	warnings := PlanInputWarnings(plan)
	if len(warnings) != 0 {
		t.Fatalf("expected no warnings for existing from_dir, got %v", warnings)
	}
}

func TestPlanInputWarningsNotADirectory(t *testing.T) {
	file := filepath.Join(t.TempDir(), "mysql-bin.000001")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}
	plan := Plan{
		Defaults: Defaults{Input: InputDefaults{FromDir: file, Prefix: "mysql-bin."}},
	}
	warnings := PlanInputWarnings(plan)
	if len(warnings) != 1 || !strings.Contains(warnings[0], "not a directory") {
		t.Fatalf("expected not-a-directory warning, got %v", warnings)
	}
}

func assertInvalidPlanErr(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected invalid_plan error, got nil")
	}
	var cerr *clierr.Error
	if !errors.As(err, &cerr) || cerr.Kind != clierr.KindCorrupt || cerr.Details["reason"] != "invalid_plan" {
		t.Fatalf("expected KindCorrupt/invalid_plan, got %v", err)
	}
}

func TestValidatePlanRejectsStepNameTraversalAndHiddenNames(t *testing.T) {
	badNames := []string{"../../external", "sub/dir", ".hidden", "..", `a\b`}
	for _, bad := range badNames {
		t.Run("window/"+bad, func(t *testing.T) {
			_, err := LoadPlan(strings.NewReader(`
version: 1
workflow:
  name: incident
  output_dir: ./artifacts
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
windows:
  - name: "` + strings.ReplaceAll(bad, `\`, `\\`) + `"
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`))
			assertInvalidPlanErr(t, err)
		})
		t.Run("compare/"+bad, func(t *testing.T) {
			_, err := LoadPlan(strings.NewReader(`
version: 1
workflow:
  name: incident
  output_dir: ./artifacts
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
windows:
  - name: week1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
  - name: week2
    start: 2026-04-09T10:30:00Z
    end: 2026-04-09T11:00:00Z
compare:
  - name: "` + strings.ReplaceAll(bad, `\`, `\\`) + `"
    current: week2
    baseline: week1
    formats: [json]
`))
			assertInvalidPlanErr(t, err)
		})
		t.Run("trend/"+bad, func(t *testing.T) {
			_, err := LoadPlan(strings.NewReader(`
version: 1
workflow:
  name: incident
  output_dir: ./artifacts
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
windows:
  - name: week1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
  - name: week2
    start: 2026-04-09T10:30:00Z
    end: 2026-04-09T11:00:00Z
trend:
  - name: "` + strings.ReplaceAll(bad, `\`, `\\`) + `"
    snapshots: [week1, week2]
    formats: [json]
`))
			assertInvalidPlanErr(t, err)
		})
	}
}

func TestValidatePlanChecksSQLContextAndSnapshotNames(t *testing.T) {
	t.Run("bad sql_context", func(t *testing.T) {
		_, err := LoadPlan(strings.NewReader(`
version: 1
workflow:
  name: incident
  output_dir: ./artifacts
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
  analyze:
    sql_context: summray
windows:
  - name: week1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`))
		assertInvalidPlanErr(t, err)
	})

	t.Run("bad snapshot window name when save enabled", func(t *testing.T) {
		_, err := LoadPlan(strings.NewReader(`
version: 1
workflow:
  name: incident
  output_dir: ./artifacts
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
  snapshot:
    save: true
windows:
  - name: week.1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`))
		assertInvalidPlanErr(t, err)
	})

	t.Run("dotted window name allowed when snapshot save disabled", func(t *testing.T) {
		_, err := LoadPlan(strings.NewReader(`
version: 1
workflow:
  name: incident
  output_dir: ./artifacts
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
  snapshot:
    save: false
windows:
  - name: week.1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`))
		if err != nil {
			t.Fatalf("expected valid plan when snapshot save disabled, got %v", err)
		}
	})
}
