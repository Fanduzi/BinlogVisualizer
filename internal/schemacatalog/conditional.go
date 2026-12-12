// Package schemacatalog handles CREATE TABLE IF NOT EXISTS existence rules so
// a no-op conditional CREATE cannot replace a known definition or omit columns
// as generated without corroboration.
package schemacatalog

import "binlogviz/internal/mysqlexpr"

func (g *Catalog) markLive(key string) {
	if g.live == nil {
		g.live = map[string]bool{}
	}
	g.live[key] = true
	delete(g.absent, key)
}

func (g *Catalog) markAbsent(key string) {
	if g.absent == nil {
		g.absent = map[string]bool{}
	}
	g.absent[key] = true
	delete(g.live, key)
}

// conditionalCreateRetainsExisting reports whether an in-stream CREATE TABLE
// IF NOT EXISTS targets a table already known to exist (from --schema-file,
// an earlier CREATE/ALTER/RENAME, or a previously observed table map).
func (g *Catalog) conditionalCreateRetainsExisting(schema, table, key string) bool {
	if schema == "" {
		return g.pending[table] != nil
	}
	if g.live[key] || g.known(key) || g.unknown(schema, table) {
		return true
	}
	g.observe(schema, table)
	g.foldCase(schema, table)
	return g.known(key) || g.unknown(schema, table)
}

// finishCreate applies a parsed CREATE TABLE definition. Conditional in-stream
// CREATE TABLE IF NOT EXISTS is trusted only when the table is known absent
// (for example after DROP TABLE in the same stream). When prior existence is
// unknown, a conditional body that declares generated columns is refused so
// replay cannot omit stored columns on a pre-existing table; a conditional
// body with no generated columns is left unrecorded rather than assumed.
func (g *Catalog) finishCreate(schema, table string, cols []mysqlexpr.SchemaCol, fromFile, ifNotExists bool) {
	key := generatedKey(schema, table)
	if !g.readingFile && ifNotExists && !g.absent[key] {
		if len(mysqlexpr.GeneratedNameSet(cols)) > 0 {
			if schema == "" {
				g.putPendingBad(table, ConditionalCreate)
				return
			}
			g.markBad(key, ConditionalCreate)
		}
		return
	}
	if !g.readingFile && schema != "" {
		g.markLive(key)
	}
	g.installCreate(schema, table, cols, fromFile)
}
