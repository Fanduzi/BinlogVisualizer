package binlogviz

import (
	"encoding/json"
	"strings"
	"testing"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
	"binlogviz/internal/redo"
	"binlogviz/internal/report"
)

func TestRedoPlanFullFixtureMatchesSchema(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := mustFixturePath(t, "mysql-8.0.46-dml-full.binlog")
	code, stdout, stderr := runRoot(t, "redo", path, "--plan", "-q")
	if code != 0 {
		t.Fatalf("redo --plan exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("redo --plan -q wrote unexpected stderr:\n%s", stderr)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("plan is not JSON: %v\n%s", err, stdout)
	}
	schema := readPublishedSchema(t, repoRoot(t), "redo-plan")
	if err := validateSchema(t, schema, doc); err != nil {
		t.Fatalf("redo --plan failed docs/schema/redo-plan.json: %v\n%s", err, stdout)
	}
	var plan redo.RedoPlan
	if err := json.Unmarshal([]byte(stdout), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.PlanVersion != redo.RedoPlanVersion || plan.WouldRefuse || plan.Refusal != nil {
		t.Fatalf("unexpected plan header: %+v", plan)
	}
	if plan.Transactions == 0 || plan.Statements == 0 || plan.Rows == 0 || len(plan.Tables) == 0 {
		t.Fatalf("expected non-zero counts on full DML fixture: %+v", plan)
	}
	if plan.PassthroughStatements == 0 {
		t.Fatalf("expected passthrough DDL statements in mysql-8.0.46-dml-full.binlog: %+v", plan)
	}
	if strings.Contains(stdout, "INSERT INTO") || strings.Contains(stdout, "SET NAMES") {
		t.Fatalf("redo --plan emitted SQL:\n%s", stdout)
	}
}

func TestRedoPlanRefusalPrintsSchemaValidPlan(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	cases := []struct {
		name   string
		args   []string
		reason string
	}{
		{
			name:   "row_image",
			args:   []string{"redo", mustFixturePath(t, "mysql-8.4.11-wide-minimal.binlog"), "--plan"},
			reason: "row_image",
		},
		{
			name:   "names",
			args:   []string{"redo", mustFixturePath(t, "mysql-5.7.44-wide-full.binlog"), "--plan"},
			reason: "names",
		},
		{
			name:   "where_column",
			args:   []string{"redo", mustFixturePath(t, "mysql-8.0.46-dml-full.binlog"), "--where", "no_such_col = 1", "--plan"},
			reason: "where_column",
		},
	}
	schema := readPublishedSchema(t, repoRoot(t), "redo-plan")
	for _, format := range []string{"text", "json"} {
		for _, tc := range cases {
			t.Run(format+"/"+tc.name, func(t *testing.T) {
				code, stdout, stderr := runRoot(t, append([]string{"--error-format", format}, tc.args...)...)
				if code != 6 {
					t.Fatalf("exit %d, want 6\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
				}
				var inst any
				if err := json.Unmarshal([]byte(stdout), &inst); err != nil {
					t.Fatalf("stdout is not JSON: %v\n%s", err, stdout)
				}
				if err := validateSchema(t, schema, inst); err != nil {
					t.Fatalf("refusal plan fails redo-plan schema: %v\n%s", err, stdout)
				}
				var plan redo.RedoPlan
				if err := json.Unmarshal([]byte(stdout), &plan); err != nil {
					t.Fatal(err)
				}
				if !plan.WouldRefuse || plan.Refusal == nil || plan.Refusal.Kind != "refused" || plan.Refusal.Reason != tc.reason {
					t.Fatalf("plan refusal = %+v", plan.Refusal)
				}
				if plan.Transactions != 0 || plan.Statements != 0 || plan.Rows != 0 || len(plan.Tables) != 0 {
					t.Fatalf("refusal plan should zero counts: %+v", plan)
				}
				if format == "json" {
					var errDoc struct {
						Error struct {
							Kind    string         `json:"kind"`
							Code    int            `json:"code"`
							Details map[string]any `json:"details"`
						} `json:"error"`
					}
					if err := json.Unmarshal([]byte(strings.TrimSpace(stderr)), &errDoc); err != nil {
						t.Fatalf("stderr is not pure JSON: %v\n%s", err, stderr)
					}
					if errDoc.Error.Kind != "refused" || errDoc.Error.Code != 6 || errDoc.Error.Details["reason"] != tc.reason {
						t.Fatalf("stderr error = %+v", errDoc.Error)
					}
				} else if !strings.Contains(stderr, "Error:") {
					t.Fatalf("stderr missing Error::\n%s", stderr)
				}
			})
		}
	}
}

func TestRedoPlanStatementFormatRefusalMatchesSchema(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	planner := redo.New(redo.Options{Plan: true})
	t.Cleanup(planner.Close)

	stdout, runErr := captureStdoutRun(t, func() error {
		return finishStreamingRun(streamingRun{
			paths:          []string{"stmt.binlog"},
			opts:           analyzer.DefaultOptions(),
			reportOpts:     report.Options{},
			format:         "text",
			rawEvents:      2,
			formatObserver: binlog.FormatObserver{QueryDMLEvents: 1},
			result:         &model.AnalysisResult{},
			sql:            sqlOutput{redo: planner},
		})
	})
	if runErr == nil || ExitCode(runErr) != 9 {
		t.Fatalf("statement_format err = %v (exit %d), want exit 9", runErr, ExitCode(runErr))
	}
	var inst any
	if err := json.Unmarshal([]byte(stdout), &inst); err != nil {
		t.Fatalf("stdout is not JSON: %v\n%s", err, stdout)
	}
	schema := readPublishedSchema(t, repoRoot(t), "redo-plan")
	if err := validateSchema(t, schema, inst); err != nil {
		t.Fatalf("statement_format plan fails redo-plan schema: %v\n%s", err, stdout)
	}
	var plan redo.RedoPlan
	if err := json.Unmarshal([]byte(stdout), &plan); err != nil {
		t.Fatal(err)
	}
	if !plan.WouldRefuse || plan.Refusal == nil || plan.Refusal.Kind != "unsupported" || plan.Refusal.Reason != "statement_format" {
		t.Fatalf("statement_format plan refusal = %+v", plan.Refusal)
	}
}

func TestRedoPlanEmptySelectionExitsTwoWithEmptyStdout(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := mustFixturePath(t, "mysql-8.0.46-dml-full.binlog")
	code, stdout, stderr := runRoot(t, "redo", path, "--include-gtids", "00000000-0000-0000-0000-000000000000:1", "--plan")
	if code != 2 || stdout != "" {
		t.Fatalf("exit %d stdout %q\nstderr:\n%s", code, stdout, stderr)
	}
}

func TestRedoPlanSpillCeilingExitsTenWithEmptyStdout(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	t.Setenv("BINLOGVIZ_SPILL_BYTES", "1")
	path := mustFixturePath(t, "mysql-8.0.46-dml-full.binlog")
	code, stdout, stderr := runRoot(t, "--error-format", "json", "redo", path, "--plan", "-q")
	if code != 10 || stdout != "" {
		t.Fatalf("exit %d stdout %q\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, `"kind":"resource"`) || !strings.Contains(stderr, "spill_limit") {
		t.Fatalf("stderr = %s", stderr)
	}
}

func TestRedoPlanHelpLocalized(t *testing.T) {
	t.Cleanup(func() {
		langFlag = ""
		_ = i18n.Init("en")
	})
	for _, tc := range []struct{ lang, want string }{
		{"en", "Print a JSON plan (plan_version 1:"},
		{"zh-CN", "输出 JSON 计划（plan_version 1："},
	} {
		t.Run(tc.lang, func(t *testing.T) {
			code, stdout, stderr := runRoot(t, "--lang", tc.lang, "redo", "--help")
			if code != 0 {
				t.Fatalf("help exit %d: %s", code, stderr)
			}
			if !strings.Contains(stdout, "--plan") || !strings.Contains(stdout, tc.want) {
				t.Fatalf("redo --help (%s) missing %q:\n%s", tc.lang, tc.want, stdout)
			}
		})
	}
}
