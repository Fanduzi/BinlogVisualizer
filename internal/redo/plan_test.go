package redo

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"binlogviz/internal/model"
)

func TestRedoWritePlanCountsRowsTablesAndPassthrough(t *testing.T) {
	p := New(Options{Plan: true})
	t.Cleanup(p.Close)
	if !p.PlanMode() {
		t.Fatal("PlanMode() = false, want true")
	}

	upd := insertRow()
	upd.Op = "UPDATE"
	upd.Table = "alpha"
	upd.Before = []any{int64(1), "old"}
	upd.After = []any{int64(1), "new"}

	del := insertRow()
	del.Op = "DELETE"
	del.Before = []any{int64(2), "gone"}
	del.After = nil

	ddl := model.NormalizedEvent{
		EventType:   "DDL",
		TxnKey:      "txn-ddl",
		QuerySchema: "shop",
		QuerySQL:    "CREATE TABLE shop.audit (id INT PRIMARY KEY)",
	}
	for _, e := range []model.NormalizedEvent{
		ddl,
		ev("GTID", "txn-1", "uuid:1"),
		ev("BEGIN", "txn-1", "uuid:1"),
		ev("ROWS", "txn-1", "uuid:1", insertRow(), upd, del),
		ev("XID", "txn-1", "uuid:1"),
	} {
		p.Note(e)
	}

	var buf strings.Builder
	if err := p.WritePlan(&buf); err != nil {
		t.Fatalf("WritePlan: %v\n%s", err, buf.String())
	}
	var got RedoPlan
	if err := json.Unmarshal([]byte(buf.String()), &got); err != nil {
		t.Fatalf("unmarshal plan: %v\n%s", err, buf.String())
	}
	if got.PlanVersion != RedoPlanVersion || got.WouldRefuse || got.Refusal != nil {
		t.Fatalf("unexpected header: %+v", got)
	}
	if got.Transactions != 2 || got.Statements != 6 || got.PassthroughStatements != 1 || got.Rows != 3 {
		t.Fatalf("counts = txns:%d stmts:%d passthrough:%d rows:%d, want 2/6/1/3",
			got.Transactions, got.Statements, got.PassthroughStatements, got.Rows)
	}
	if len(got.Tables) != 2 ||
		got.Tables[0] != (RedoPlanTable{Table: "shop.alpha", Update: 1}) ||
		got.Tables[1] != (RedoPlanTable{Table: "shop.orders", Insert: 1, Delete: 1}) {
		t.Fatalf("tables = %+v", got.Tables)
	}
	if len(got.Warnings) == 0 {
		t.Fatalf("expected table_definition_missing warnings, got none")
	}
}

func TestRedoWritePlanRefusalZeroesCountsAndNamesReason(t *testing.T) {
	p := New(Options{Plan: true})
	t.Cleanup(p.Close)
	row := model.RedoRow{
		Schema:  "shop",
		Table:   "orders",
		Op:      "INSERT",
		Columns: []string{"@1"},
		Names:   model.RowNamesPositional,
		Cols:    []model.FlashCol{intCol()},
		After:   []any{int64(1)},
	}
	p.Note(ev("ROWS", "txn-1", "uuid:1", row))

	var buf strings.Builder
	err := p.WritePlan(&buf)
	if err == nil {
		t.Fatal("expected refusal error")
	}
	reason, table, ok := RefusalDetails(err)
	if !ok || reason != "names" || table != "shop.orders" {
		t.Fatalf("RefusalDetails = (%q, %q, %v), want (names, shop.orders, true)", reason, table, ok)
	}
	var got RedoPlan
	if jerr := json.Unmarshal([]byte(buf.String()), &got); jerr != nil {
		t.Fatalf("unmarshal plan: %v\n%s", jerr, buf.String())
	}
	if got.PlanVersion != RedoPlanVersion || !got.WouldRefuse || got.Refusal == nil {
		t.Fatalf("refusal plan: %+v", got)
	}
	if got.Refusal.Kind != "refused" || got.Refusal.Reason != "names" || got.Refusal.Table != "shop.orders" || got.Refusal.Message == "" {
		t.Fatalf("refusal details: %+v", got.Refusal)
	}
	if got.Transactions != 0 || got.Statements != 0 || got.Rows != 0 || len(got.Tables) != 0 {
		t.Fatalf("refusal plan should zero counts: %+v", got)
	}
}

func TestRedoWritePlanCatchesRenderTimeRefusal(t *testing.T) {
	// A table whose only column is generated fails during row emission,
	// not Prepare; WritePlan must still catch it and zero partial counts.
	schema := "CREATE TABLE shop.onlygen (g INT GENERATED ALWAYS AS (1) STORED);\n"
	p := New(Options{SchemaSQL: schema, Plan: true})
	t.Cleanup(p.Close)
	genRow := model.RedoRow{
		Schema: "shop", Table: "onlygen", Op: "INSERT",
		Columns: []string{"g"}, Names: model.RowNamesFull,
		Cols:  []model.FlashCol{intCol()},
		After: []any{int64(1)},
	}
	p.Note(ev("ROWS", "txn-1", "uuid:1", insertRow()))
	genEv := ev("ROWS", "txn-2", "uuid:2", genRow)
	genEv.Table = "onlygen"
	p.Note(genEv)

	var buf strings.Builder
	err := p.WritePlan(&buf)
	if err == nil {
		t.Fatal("expected render-time refusal error")
	}
	var got RedoPlan
	if jerr := json.Unmarshal([]byte(buf.String()), &got); jerr != nil {
		t.Fatalf("unmarshal plan: %v\n%s", jerr, buf.String())
	}
	if !got.WouldRefuse || got.Refusal == nil || got.Refusal.Reason != "generated_row" || got.Refusal.Table != "shop.onlygen" {
		t.Fatalf("render-time refusal: %+v", got.Refusal)
	}
	if got.Transactions != 0 || got.Statements != 0 || got.Rows != 0 || len(got.Tables) != 0 {
		t.Fatalf("render-time refusal must zero counts: %+v", got)
	}
}

func TestRedoWritePlanResourceErrorWritesNothing(t *testing.T) {
	p := New(Options{Plan: true})
	t.Cleanup(p.Close)
	p.err = &ResourceError{Reason: "spill_limit", Used: 20, Limit: 10}

	var buf strings.Builder
	err := p.WritePlan(&buf)
	var resource *ResourceError
	if !errors.As(err, &resource) {
		t.Fatalf("err = %v, want *ResourceError", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("resource error wrote %d bytes to plan output:\n%s", buf.Len(), buf.String())
	}
}

func TestRedoStatementFormatPlan(t *testing.T) {
	plan := StatementFormatPlan("statement-format DML refused")
	if plan.PlanVersion != RedoPlanVersion || !plan.WouldRefuse || plan.Refusal == nil {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if plan.Refusal.Kind != "unsupported" || plan.Refusal.Reason != "statement_format" {
		t.Fatalf("unexpected refusal: %+v", plan.Refusal)
	}
	if plan.Tables == nil || plan.Warnings == nil {
		t.Fatal("Tables and Warnings must marshal as empty arrays, not null")
	}
}
