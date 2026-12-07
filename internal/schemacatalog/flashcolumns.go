// Package schemacatalog resolves a table definition for undo capture.
package schemacatalog

import (
	"strings"

	"binlogviz/internal/model"
	"binlogviz/internal/mysqlexpr"
)

// Resolve binds schema.table for a selected row event. The first call for a
// name may bind a letter-case match from the schema file.
func (g *Catalog) Resolve(schema, table string) Resolution {
	if g == nil {
		return Resolution{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.foldCase(schema, table)
	return g.peek(schema, table)
}

// Peek reports the current binding of schema.table without binding anything.
func (g *Catalog) Peek(schema, table string) Resolution {
	if g == nil {
		return Resolution{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.peek(schema, table)
}

// FlashColumns is the resolver hook the undo capture uses when the binlog has
// no column names (ADR 0030): the definition's columns in table order, and the
// primary-key column indexes it declares (empty when it declares no key, which
// sends the undo to its all-columns + LIMIT 1 path). It reports false when no
// definition covers the table, which leaves the existing row_metadata refusal
// in place.
func (g *Catalog) FlashColumns(schema, table string) ([]mysqlexpr.SchemaCol, []int, bool) {
	if g == nil {
		return nil, nil, false
	}
	res := g.Resolve(schema, table)
	switch res.Kind {
	case Exact, Fold:
		if len(res.Cols) == 0 {
			return nil, nil, false
		}
		return res.Cols, PrimaryKeyIndexes(res.Cols), true
	default:
		return nil, nil, false
	}
}

// PrimaryKeyIndexes lists the columns a definition declares as its primary key,
// in table order. An empty result means it declares no key (ADR 0030).
func PrimaryKeyIndexes(cols []mysqlexpr.SchemaCol) []int {
	var pk []int
	for i := range cols {
		if cols[i].Primary {
			pk = append(pk, i)
		}
	}
	return pk
}

// dropDefinitionKey forgets the primary key a definition declared, because a
// later ALTER changed it and the catalog does not model key changes: the
// columns stay usable, and undo loses the key, so it matches every column
// instead of addressing a row by a key the definition no longer owns.
func (g *Catalog) dropDefinitionKey(key string) {
	cols, ok := g.defs[key]
	if !ok {
		return
	}
	next := mysqlexpr.CloneSchemaCols(cols)
	dropped := false
	for i := range next {
		if next[i].Primary {
			next[i].Primary = false
			dropped = true
		}
	}
	if !dropped {
		return
	}
	g.setDef(key, next, g.fromFile[key])
	schema, table, _ := strings.Cut(key, "\x00")
	label := table
	if schema != "" {
		label = schema + "." + table
	}
	g.keyNotes = append(g.keyNotes, model.NewFlashWarning(model.WarnSchemaFileKeyUnmodelled, "warning.flashbackSchemaKey", map[string]any{"Table": label}))
}
