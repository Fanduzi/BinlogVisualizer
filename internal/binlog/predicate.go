package binlog

import (
	"slices"
	"strings"

	"github.com/go-mysql-org/go-mysql/replication"
)

// RowFilter selects the schema and table names that need captured row values.
type RowFilter struct {
	IncludeSchemas []string
	ExcludeSchemas []string
	IncludeTables  []string
	ExcludeTables  []string
}

// Active reports whether the caller supplied a schema or table filter.
func (f RowFilter) Active() bool {
	return len(f.IncludeSchemas)+len(f.ExcludeSchemas)+len(f.IncludeTables)+len(f.ExcludeTables) != 0
}

// Matches uses the same case-sensitive row selection as analyzer.EventFilter.Allow.
func (f RowFilter) Matches(schema, table string) bool {
	if slices.Contains(f.ExcludeSchemas, schema) || (len(f.IncludeSchemas) != 0 && !slices.Contains(f.IncludeSchemas, schema)) {
		return false
	}
	_, excluded := matchTableSelectors(f.ExcludeTables, schema, table, false)
	hasInclude, included := matchTableSelectors(f.IncludeTables, schema, table, false)
	return !excluded && (!hasInclude || included)
}

func matchTableSelectors(values []string, schema, table string, fold bool) (hasSelectors, matches bool) {
	for _, value := range values {
		raw := strings.TrimSpace(strings.ReplaceAll(value, "`", ""))
		if raw == "" {
			continue
		}
		hasSelectors = true
		selectorSchema, selectorTable, dotted := strings.Cut(raw, ".")
		selectorSchema, selectorTable = strings.TrimSpace(selectorSchema), strings.TrimSpace(selectorTable)
		if !dotted || selectorSchema == "" || selectorTable == "" || strings.Contains(selectorTable, ".") {
			selectorSchema, selectorTable = "", raw
		}
		if fold {
			selectorSchema, selectorTable = strings.ToLower(selectorSchema), strings.ToLower(selectorTable)
		}
		if selectorTable == table && (selectorSchema == "" || selectorSchema == schema) {
			return true, true
		}
	}
	return hasSelectors, false
}

type rowCaptureFilter struct {
	RowFilter
	flashback      bool
	schemaResolver bool
	emit           func(replication.EventHeader, *RawEvent) error
}

// Flashback observes rows before filtering and lowercases both names in its
// conflict keys. An exact exclusion can still leave a case variant selected.
func (f rowCaptureFilter) mayShareConflictKey(schema, table string) bool {
	schema, table = strings.ToLower(schema), strings.ToLower(table)
	if len(f.IncludeSchemas) != 0 && !slices.ContainsFunc(f.IncludeSchemas, func(name string) bool {
		return strings.ToLower(name) == schema
	}) {
		return false
	}
	hasInclude, included := matchTableSelectors(f.IncludeTables, schema, table, true)
	return !hasInclude || included
}

func (f rowCaptureFilter) scanPlan(cached cachedTableMap) *tableScanPlan {
	if cached.rowFilterMatch || (f.flashback && f.mayShareConflictKey(cached.name.schema, cached.name.table)) {
		return nil
	}
	// A resolver can bind schema-file definitions during image or key capture.
	table := cached.event
	if f.schemaResolver && (!flashNamesComplete(table, len(table.ColumnType)) || len(cached.name.pk.indexes) == 0) {
		return nil
	}
	return newTableScanPlan(table, pkMeta{})
}
