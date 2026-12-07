package report

import (
	"bytes"
	"regexp"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/model"
)

var generatedTime = regexp.MustCompile(`\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} UTC`)

func TestWriteMatchesRenderers(t *testing.T) {
	result := model.AnalysisResult{
		Summary: model.WorkloadSummary{
			TotalTransactions: 4,
			TotalRows:         9,
			StartTime:         time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC),
			EndTime:           time.Date(2026, 3, 9, 10, 5, 0, 0, time.UTC),
			Duration:          5 * time.Minute,
		},
		Transactions: []model.Transaction{{
			TxnKey:       "listed",
			TotalRows:    2,
			QuerySummary: "UPDATE t SET a = 1",
		}},
		Diagnostics: model.Diagnostics{
			LargestTransactions: []model.Transaction{
				{TxnKey: "big", TotalRows: 8, Tables: map[string]int{"shop.t": 8}},
			},
			LongestTransactions: []model.Transaction{
				{TxnKey: "slow", TotalRows: 1, Duration: time.Second},
			},
			WidestTransactions: []model.Transaction{
				{TxnKey: "wide", TotalRows: 1, Tables: map[string]int{"a": 1, "b": 1}},
			},
		},
	}
	opts := normalizeOptions(Options{TopN: 10, SQLContextMode: SQLContextSummary})
	built := newView(result, opts)
	checks := []struct {
		format string
		render func() (string, error)
	}{
		{"text", func() (string, error) { return renderText(result, opts, built) }},
		{"markdown", func() (string, error) { return renderMarkdown(result, opts, built) }},
		{"html", func() (string, error) { return renderHTML(result, opts, built) }},
	}
	for _, check := range checks {
		want, err := check.render()
		if err != nil {
			t.Fatalf("%s render: %v", check.format, err)
		}
		var got bytes.Buffer
		if err := Write(&got, result, opts, check.format); err != nil {
			t.Fatalf("%s write: %v", check.format, err)
		}
		gotText, wantText := got.String(), want
		if check.format == "html" {
			gotText = generatedTime.ReplaceAllString(gotText, "TIME")
			wantText = generatedTime.ReplaceAllString(wantText, "TIME")
		}
		if gotText != wantText {
			t.Fatalf("%s Write differs from the renderer", check.format)
		}
	}
	archive, err := RenderJSONWithOptions(result, opts)
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := Write(&output, result, opts, "json"); err != nil {
		t.Fatal(err)
	}
	if strings.HasSuffix(archive, "\n") || output.String() != archive+"\n" {
		t.Fatal("report JSON should match snapshot JSON with one trailing newline")
	}
}

func TestWriteRendersEveryKnownFormat(t *testing.T) {
	for _, format := range knownFormats {
		t.Run(string(format), func(t *testing.T) {
			var buf bytes.Buffer
			err := Write(&buf, model.AnalysisResult{}, Options{}, string(format))
			if err != nil {
				t.Fatalf("knownFormats has %q but Write did not render it: %v", format, err)
			}
		})
	}
}

func TestWriteUnknownFormatWritesNothing(t *testing.T) {
	var buf bytes.Buffer
	err := Write(&buf, model.AnalysisResult{Summary: model.WorkloadSummary{TotalRows: 1}}, Options{}, "yaml")
	if err == nil || !strings.Contains(err.Error(), `unknown format "yaml"`) {
		t.Fatalf("err = %v", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("wrote %q", buf.String())
	}
	err = Write(&buf, model.AnalysisResult{}, Options{}, "md")
	if err == nil || !strings.Contains(err.Error(), `unknown format "md"`) {
		t.Fatalf("md err = %v", err)
	}
}
