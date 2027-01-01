// Package redo builds the --plan JSON dry-run preview and its JSON Schema.
package redo

import (
	"encoding/json"
	"errors"
	"io"
	"sort"

	"binlogviz/internal/clierr"
	"binlogviz/internal/jsonschema"
	"binlogviz/internal/model"
)

// RedoPlanVersion is the redo --plan schema version. It changes only when a
// field changes meaning or type; added fields keep it.
const RedoPlanVersion = 1

// RedoPlan is the redo --plan output: what the forward script would replay,
// and why it would be refused.
type RedoPlan struct {
	PlanVersion           int                      `json:"plan_version"`
	Transactions          int                      `json:"transactions"`
	Statements            int64                    `json:"statements"`
	PassthroughStatements int64                    `json:"passthrough_statements"`
	Rows                  int64                    `json:"rows"`
	Tables                []RedoPlanTable          `json:"tables"`
	WouldRefuse           bool                     `json:"would_refuse"`
	Refusal               *RedoPlanRefusal         `json:"refusal"`
	Warnings              []model.FlashbackWarning `json:"warnings"`
}

// RedoPlanTable counts the logged row operations redo would replay, per table.
type RedoPlanTable struct {
	Table  string `json:"table"`
	Insert int    `json:"insert"`
	Update int    `json:"update"`
	Delete int    `json:"delete"`
}

// RedoPlanRefusal explains why a real redo run would print no script. Kind is
// the exit kind: "refused" (exit 6) or "unsupported" (exit 9). After a refusal,
// the counts stay zero.
type RedoPlanRefusal struct {
	Kind    string `json:"kind"`
	Message string `json:"message"`
	Reason  string `json:"reason,omitempty"`
	Table   string `json:"table,omitempty"`
}

// PlanJSONSchema is the Draft 2020-12 JSON Schema of redo --plan.
func PlanJSONSchema() ([]byte, error) {
	return jsonschema.Versioned(RedoPlan{}, "redo-plan", "plan_version", RedoPlanVersion)
}

// StatementFormatPlan is the --plan body when statement-format DML refuses
// before planning (exit 9, unsupported). Counts stay zero.
func StatementFormatPlan(message string) RedoPlan {
	return RedoPlan{
		PlanVersion: RedoPlanVersion,
		Tables:      []RedoPlanTable{},
		Warnings:    []model.FlashbackWarning{},
		WouldRefuse: true,
		Refusal: &RedoPlanRefusal{
			Kind:    string(clierr.KindUnsupported),
			Message: message,
			Reason:  "statement_format",
		},
	}
}

// PlanMode reports whether --plan replaces SQL output with the JSON plan.
func (a *Planner) PlanMode() bool { return a != nil && a.opts.Plan }

// WritePlan writes the JSON dry-run plan instead of SQL. It returns the error
// a real run would return after writing the plan so the exit code matches. A
// refusal (exit 6) writes the plan with would_refuse and refusal set; resource
// ceilings (exit 10) and non-refusal I/O errors write nothing.
func (a *Planner) WritePlan(w io.Writer) error {
	plan, err := a.redoPlan()
	if err != nil {
		var resource *ResourceError
		if errors.As(err, &resource) {
			return err
		}
		reason, table, ok := RefusalDetails(err)
		if !ok {
			return err
		}
		plan.WouldRefuse = true
		plan.Refusal = &RedoPlanRefusal{
			Kind:    string(clierr.KindRefused),
			Message: err.Error(),
			Reason:  reason,
		}
		if table != "" && table != "selected range" {
			plan.Refusal.Table = table
		}
	}
	body, jerr := json.MarshalIndent(plan, "", "  ")
	if jerr != nil {
		return jerr
	}
	if _, werr := w.Write(append(body, '\n')); werr != nil {
		return werr
	}
	return err
}

// redoPlan dry-runs every validation and render check that WriteTo performs
// and tallies the transactions, statements, passthrough queries, rows, and
// per-table counts without writing SQL.
func (a *Planner) redoPlan() (plan RedoPlan, err error) {
	plan = RedoPlan{
		PlanVersion: RedoPlanVersion,
		Tables:      []RedoPlanTable{},
		Warnings:    []model.FlashbackWarning{},
	}
	defer func() {
		if list := a.WarningList(); len(list) > 0 {
			plan.Warnings = append([]model.FlashbackWarning{}, list...)
		}
	}()
	if _, err = a.Prepare(); err != nil {
		return plan, err
	}
	if a.stmtCount == 0 {
		return plan, nil
	}
	tables := map[string]*RedoPlanTable{}
	seenTxns := map[string]struct{}{}
	dry := &emitState{
		open:         map[string]bool{},
		closed:       map[string]bool{},
		xa:           map[string]bool{},
		xaSynthStart: a.xaSynthStart,
		xaSynthDone:  map[string]bool{},
		gtidByKey:    map[string]string{},
	}
	err = a.spill.forward(func(rec *stagedRecord) error {
		a.settleBinds(rec)
		dry.closeForeign(rec.key)
		if rec.kind != recGTID && rec.kind != recComment {
			if synthErr := dry.flushSynthXAStart(rec.key); synthErr != nil {
				return synthErr
			}
		}
		if emitErr := a.emitRecord(dry, rec); emitErr != nil {
			return emitErr
		}
		countPlanRecord(&plan, rec, seenTxns, tables)
		return nil
	})
	if err != nil {
		plan.Transactions = 0
		plan.Statements = 0
		plan.PassthroughStatements = 0
		plan.Rows = 0
		plan.Tables = []RedoPlanTable{}
		return plan, err
	}
	plan.Statements = a.stmtCount
	for _, t := range tables {
		plan.Tables = append(plan.Tables, *t)
	}
	sort.Slice(plan.Tables, func(i, j int) bool { return plan.Tables[i].Table < plan.Tables[j].Table })
	return plan, nil
}

func countPlanRecord(plan *RedoPlan, rec *stagedRecord, seenTxns map[string]struct{}, tables map[string]*RedoPlanTable) {
	if rec.kind != recGTID && rec.kind != recComment {
		if rec.key != "" {
			if _, ok := seenTxns[rec.key]; !ok {
				seenTxns[rec.key] = struct{}{}
				plan.Transactions++
			}
		} else if rec.kind == recRows || rec.kind == recStmt || rec.kind == recXAPair {
			plan.Transactions++
		}
	}
	switch rec.kind {
	case recStmt:
		if !rec.xaVerb {
			plan.PassthroughStatements++
		}
	case recRows:
		for i := range rec.rows {
			row := &rec.rows[i]
			plan.Rows++
			name := redoTable(row.Schema, row.Table)
			t := tables[name]
			if t == nil {
				t = &RedoPlanTable{Table: name}
				tables[name] = t
			}
			switch row.Op {
			case "INSERT":
				t.Insert++
			case "UPDATE":
				t.Update++
			default:
				t.Delete++
			}
		}
	}
}
