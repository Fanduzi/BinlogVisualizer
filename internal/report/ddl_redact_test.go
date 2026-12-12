package report_test

import (
	"strings"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
	"binlogviz/internal/report"
)

func TestAuthDDLSecretsRedactedInAllReportFormats(t *testing.T) {
	if err := i18n.Init("en"); err != nil {
		t.Fatalf("i18n.Init: %v", err)
	}
	t.Cleanup(func() {
		_ = i18n.Init("en")
	})

	base := time.Date(2026, 10, 21, 8, 30, 0, 0, time.UTC)
	cases := []struct {
		name   string
		sql    string
		marker string
	}{
		{
			name:   "comment before secret",
			sql:    "ALTER USER 'u'@'%' IDENTIFIED BY /* note */ 'MARK_ONE'",
			marker: "MARK_ONE",
		},
		{
			name:   "line comment before secret",
			sql:    "ALTER USER 'u'@'%' IDENTIFIED BY -- note\n 'MARK_LINE'",
			marker: "MARK_LINE",
		},
		{
			name:   "replace old secret",
			sql:    "ALTER USER 'u'@'%' IDENTIFIED BY 'normal' REPLACE 'MARK_TWO'",
			marker: "MARK_TWO",
		},
		{
			name:   "set password quoted equals",
			sql:    "SET PASSWORD FOR 'a=b'@'%' = 'MARK_THREE'",
			marker: "MARK_THREE",
		},
		{
			name:   "grant doubled double quotes",
			sql:    `GRANT ALL ON *.* TO 'u'@'%' IDENTIFIED BY "a""MARK_FOUR"`,
			marker: "MARK_FOUR",
		},
	}

	events := make([]model.NormalizedEvent, 0, len(cases))
	for i, tc := range cases {
		events = append(events, model.NormalizedEvent{
			Timestamp:     base.Add(time.Duration(i) * time.Second),
			EventType:     "QUERY",
			BinlogPath:    "mysql-bin.000001",
			PositionStart: int64(200 + i*200),
			PositionEnd:   int64(350 + i*200),
			BinlogBytes:   150,
			QuerySQL:      tc.sql,
		})
	}

	result, err := analyzer.New(analyzer.DefaultOptions()).Analyze(events)
	if err != nil {
		t.Fatalf("Analyze: %v", err)
	}
	if len(result.Diagnostics.DDLEvents) != len(cases) {
		t.Fatalf("ddl events = %d, want %d (%+v)", len(result.Diagnostics.DDLEvents), len(cases), result.Diagnostics.DDLEvents)
	}

	for _, mode := range []report.SQLContextMode{report.SQLContextSummary, report.SQLContextFull} {
		opts := report.Options{SQLContextMode: mode, TopN: 10}
		text, err := report.Render(*result, opts, "text")
		if err != nil {
			t.Fatalf("text %s: %v", mode, err)
		}
		md, err := report.Render(*result, opts, "markdown")
		if err != nil {
			t.Fatalf("markdown %s: %v", mode, err)
		}
		html, err := report.Render(*result, opts, "html")
		if err != nil {
			t.Fatalf("html %s: %v", mode, err)
		}
		js, err := report.RenderJSONWithOptions(*result, opts)
		if err != nil {
			t.Fatalf("json %s: %v", mode, err)
		}

		for format, out := range map[string]string{
			"text":     text,
			"markdown": md,
			"html":     html,
			"json":     js,
		} {
			for _, tc := range cases {
				if strings.Contains(out, tc.marker) {
					t.Fatalf("%s/%s leaked %s (%s):\n%s", format, mode, tc.marker, tc.name, out)
				}
			}
			if !strings.Contains(out, "secret") {
				t.Fatalf("%s/%s missing redacted placeholder:\n%s", format, mode, out)
			}
		}
	}
}
