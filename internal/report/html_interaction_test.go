package report

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/model"
)

func TestRenderHTMLProvidesRawNumbersForTableSorting(t *testing.T) {
	out, err := Render(model.AnalysisResult{Tables: []model.TableStats{{
		Schema: "shop", Table: "orders", TotalRows: 100, InsertRows: 50, UpdateRows: 40, DeleteRows: 10, DDLCount: 3, EventCount: 20,
	}}}, Options{}, "html")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`class="num op-ins" data-raw="50">50 (50.0%)`,
		`class="num op-upd" data-raw="40">40 (40.0%)`,
		`class="num op-del" data-raw="10">10 (10.0%)`,
		`class="num" data-raw="3">3 (15.0%)`,
		`Number(a.cells[colIdx].dataset.raw)`,
		`Number(b.cells[colIdx].dataset.raw)`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing table sort data or lookup %q", want)
		}
	}
}

func TestRenderHTMLCustomTooltipsEscapeLabels(t *testing.T) {
	out, err := Render(model.AnalysisResult{Tables: []model.TableStats{{Schema: "shop", Table: `<orders & "returns">`, TotalRows: 1}}}, Options{}, "html")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, `\u003corders \u0026 \"returns\"\u003e`) {
		t.Fatal("expected the table label to be escaped in the chart data")
	}
	if count := strings.Count(out, `+ escapeHTML(p.name) +`); count != 4 || strings.Contains(out, `+ p.name +`) {
		t.Fatalf("expected all four tooltip formatters to escape their label, got %d", count)
	}
}

func TestRenderHTMLTableDetailIDsDistinguishIdentifiers(t *testing.T) {
	activity := []model.TableActivityPoint{{Minute: time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC), Rows: 1}}
	out, err := Render(model.AnalysisResult{Tables: []model.TableStats{
		{Schema: "db", Table: "a_b", Activity: activity},
		{Schema: "db", Table: "a-b", Activity: activity},
		{Schema: "db", Table: `a"b`, Activity: activity},
	}}, Options{}, "html")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"db.a_b", "db.a-b", `db.a"b`} {
		id := fmt.Sprintf(`id="table-detail-%x"`, key)
		if strings.Count(out, id) != 1 {
			t.Errorf("expected a unique detail row for %q with %s", key, id)
		}
	}
	if strings.Contains(out, `querySelector('tr.table-detail-row[data-table-key=`) {
		t.Fatal("detail lookup interpolates a table key into a selector")
	}
}
