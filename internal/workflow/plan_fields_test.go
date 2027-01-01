package workflow

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestLoadPlanAcceptsExtendedInputAndAnalyzeFields(t *testing.T) {
	plan, err := LoadPlan(strings.NewReader(`
version: 1
workflow:
  name: extended-plan
  output_dir: ./artifacts/ext
defaults:
  input:
    from_dir: /var/lib/mysql
    index_file: mysql-bin.index
  analyze:
    format: json
    workload_id: orders-prod
    sql_context: summary
    top_tables: 15
    top_transactions: 12
    top_minutes: 30
    top_threads: 8
    top_rows: 5
    top_fingerprints: 7
    schema_file: ./schema.sql
    schema_file_db: shop
    dml: [delete, insert]
    thread_id: [42, "10,11"]
    include_gtids: ["f4d3a60a-c1de-11f1-a30a-822b383dbcd0:1-5"]
    exclude_gtids: ["f4d3a60a-c1de-11f1-a30a-822b383dbcd0:3"]
  snapshot:
    save: true
windows:
  - name: baseline
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
  - name: incident
    start: 2026-04-09T11:00:00Z
    end: 2026-04-09T11:30:00Z
    workload_id: orders-canary
    input:
      index_file: incident.index
`))
	if err != nil {
		t.Fatalf("LoadPlan returned error: %v", err)
	}
	if plan.Defaults.Input.IndexFile != "mysql-bin.index" {
		t.Fatalf("index_file = %q", plan.Defaults.Input.IndexFile)
	}
	if plan.Defaults.Analyze.WorkloadID != "orders-prod" {
		t.Fatalf("workload_id = %q", plan.Defaults.Analyze.WorkloadID)
	}
	if plan.Defaults.Analyze.SchemaFile != "./schema.sql" || plan.Defaults.Analyze.SchemaFileDB != "shop" {
		t.Fatalf("schema_file=%q db=%q", plan.Defaults.Analyze.SchemaFile, plan.Defaults.Analyze.SchemaFileDB)
	}
	if !reflect.DeepEqual(plan.Defaults.Analyze.DML, []string{"delete", "insert"}) {
		t.Fatalf("dml = %v", plan.Defaults.Analyze.DML)
	}
	if !reflect.DeepEqual(plan.Defaults.Analyze.ThreadID, []string{"42", "10,11"}) {
		t.Fatalf("thread_id = %v", plan.Defaults.Analyze.ThreadID)
	}
	if plan.Defaults.Analyze.TopThreads != 8 || plan.Defaults.Analyze.TopRows != 5 || plan.Defaults.Analyze.TopFingerprints != 7 {
		t.Fatalf("top limits = threads:%d rows:%d fingerprints:%d",
			plan.Defaults.Analyze.TopThreads, plan.Defaults.Analyze.TopRows, plan.Defaults.Analyze.TopFingerprints)
	}

	if got := EffectiveWindowWorkloadID(plan, plan.Windows[0]); got != "orders-prod" {
		t.Fatalf("window 0 workload_id = %q, want orders-prod", got)
	}
	if got := EffectiveWindowWorkloadID(plan, plan.Windows[1]); got != "orders-canary" {
		t.Fatalf("window 1 workload_id = %q, want orders-canary", got)
	}
	eff1 := EffectiveWindowInput(plan.Defaults.Input, plan.Windows[1].Input)
	if eff1.FromDir != "/var/lib/mysql" || eff1.IndexFile != "incident.index" || eff1.Prefix != "" {
		t.Fatalf("window 1 effective input = %+v", eff1)
	}

	desc := BuildDescriptionIn(plan, nil)
	if desc.WorkloadID != "orders-prod" {
		t.Fatalf("describe workload_id = %q", desc.WorkloadID)
	}
	if desc.Windows[0].WorkloadID != "orders-prod" || desc.Windows[1].WorkloadID != "orders-canary" {
		t.Fatalf("describe window workload_ids = %+v", desc.Windows)
	}
}

func TestLoadPlanAllowsPerWindowInputWithoutDefaultSelector(t *testing.T) {
	plan, err := LoadPlan(strings.NewReader(`
version: 1
workflow:
  name: per-window-index
  output_dir: ./out
defaults:
  input:
    from_dir: /var/lib/mysql
windows:
  - name: w1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
    input:
      index_file: w1.index
  - name: w2
    start: 2026-04-09T11:00:00Z
    end: 2026-04-09T11:30:00Z
    input:
      from_dir: /var/lib/mysql-w2
      prefix: mysql-bin.
`))
	if err != nil {
		t.Fatalf("LoadPlan failed: %v", err)
	}
	eff1 := EffectiveWindowInput(plan.Defaults.Input, plan.Windows[0].Input)
	if eff1.FromDir != "/var/lib/mysql" || eff1.IndexFile != "w1.index" {
		t.Fatalf("eff1 = %+v", eff1)
	}
	eff2 := EffectiveWindowInput(plan.Defaults.Input, plan.Windows[1].Input)
	if eff2.FromDir != "/var/lib/mysql-w2" || eff2.Prefix != "mysql-bin." || eff2.IndexFile != "" {
		t.Fatalf("eff2 = %+v", eff2)
	}
}

func TestValidatePlanRejectsInvalidExtendedFields(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		wantSub string
	}{
		{
			name: "prefix and index_file combined",
			yaml: `
version: 1
workflow:
  name: bad
  output_dir: ./out
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
    index_file: mysql-bin.index
windows:
  - name: w1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`,
			wantSub: "cannot be combined",
		},
		{
			name: "window prefix and index_file combined",
			yaml: `
version: 1
workflow:
  name: bad
  output_dir: ./out
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
windows:
  - name: w1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
    input:
      prefix: mysql-bin.
      index_file: mysql-bin.index
`,
			wantSub: "input.prefix and input.index_file cannot be combined",
		},
		{
			name: "schema_file_db without schema_file",
			yaml: `
version: 1
workflow:
  name: bad
  output_dir: ./out
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
  analyze:
    schema_file_db: shop
windows:
  - name: w1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`,
			wantSub: "schema_file_db requires defaults.analyze.schema_file",
		},
		{
			name: "invalid dml kind",
			yaml: `
version: 1
workflow:
  name: bad
  output_dir: ./out
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
  analyze:
    dml: [truncate]
windows:
  - name: w1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`,
			wantSub: "defaults.analyze.dml",
		},
		{
			name: "invalid thread_id zero",
			yaml: `
version: 1
workflow:
  name: bad
  output_dir: ./out
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
  analyze:
    thread_id: [0]
windows:
  - name: w1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`,
			wantSub: "defaults.analyze.thread_id",
		},
		{
			name: "invalid include_gtids",
			yaml: `
version: 1
workflow:
  name: bad
  output_dir: ./out
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
  analyze:
    include_gtids: ["not-a-gtid"]
windows:
  - name: w1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`,
			wantSub: "defaults.analyze.include_gtids/exclude_gtids",
		},
		{
			name: "negative top_fingerprints",
			yaml: `
version: 1
workflow:
  name: bad
  output_dir: ./out
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
  analyze:
    top_fingerprints: -1
windows:
  - name: w1
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
`,
			wantSub: "defaults.analyze.top_fingerprints must be 0 or more",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadPlan(strings.NewReader(tc.yaml))
			assertInvalidPlanErr(t, err)
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error = %v, want substring %q", err, tc.wantSub)
			}
		})
	}
}

func TestPlanInputWarningsChecksIndexAndSchemaFiles(t *testing.T) {
	dir := t.TempDir()
	existingIndex := filepath.Join(dir, "ok.index")
	if err := os.WriteFile(existingIndex, []byte("mysql-bin.000001\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	existingSchema := filepath.Join(dir, "schema.sql")
	if err := os.WriteFile(existingSchema, []byte("CREATE TABLE t (id INT PRIMARY KEY);\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	clean := Plan{
		Defaults: Defaults{
			Input:   InputDefaults{FromDir: dir, IndexFile: "ok.index"},
			Analyze: AnalyzeDefaults{SchemaFile: existingSchema},
		},
	}
	if warnings := PlanInputWarnings(clean); len(warnings) != 0 {
		t.Fatalf("expected zero warnings for existing files, got %v", warnings)
	}

	missing := Plan{
		Defaults: Defaults{
			Input:   InputDefaults{FromDir: dir, IndexFile: "missing.index"},
			Analyze: AnalyzeDefaults{SchemaFile: filepath.Join(dir, "missing.sql")},
		},
	}
	warnings := PlanInputWarnings(missing)
	joined := strings.Join(warnings, "\n")
	if !strings.Contains(joined, "defaults.input.index_file does not exist") {
		t.Fatalf("expected missing index_file warning, got %v", warnings)
	}
	if !strings.Contains(joined, "defaults.analyze.schema_file does not exist") {
		t.Fatalf("expected missing schema_file warning, got %v", warnings)
	}
}
