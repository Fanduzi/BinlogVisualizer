// Package mysqlexpr updates schema column lists from ALTER definitions.
package mysqlexpr

import (
	"strings"
	"unicode"
)

func schemaColIndex(cols []SchemaCol, name string) int {
	for i, col := range cols {
		if strings.EqualFold(col.Name, name) {
			return i
		}
	}
	return -1
}

func removeSchemaCol(cols []SchemaCol, name string) []SchemaCol {
	idx := schemaColIndex(cols, name)
	if idx < 0 {
		return cols
	}
	return removeSchemaColAt(cols, idx)
}

func removeSchemaColAt(cols []SchemaCol, idx int) []SchemaCol {
	out := make([]SchemaCol, 0, len(cols)-1)
	out = append(out, cols[:idx]...)
	out = append(out, cols[idx+1:]...)
	return out
}

func insertSchemaCol(cols []SchemaCol, pos int, col SchemaCol) []SchemaCol {
	if pos < 0 || pos > len(cols) {
		pos = len(cols)
	}
	out := make([]SchemaCol, 0, len(cols)+1)
	out = append(out, cols[:pos]...)
	out = append(out, col)
	out = append(out, cols[pos:]...)
	return out
}

func columnInsertPos(cols []SchemaCol, def string) int {
	sc := &Scan{S: def}
	depth := 0
	for sc.I < len(sc.S) {
		sc.Skip()
		if sc.I >= len(sc.S) {
			break
		}
		switch sc.S[sc.I] {
		case '(':
			depth++
			sc.I++
		case ')':
			if depth > 0 {
				depth--
			}
			sc.I++
		case '\'', '"', '`':
			sc.skipString(sc.S[sc.I])
		default:
			if !identStart(sc.S[sc.I]) {
				sc.I++
				continue
			}
			word := sc.bare()
			if depth != 0 {
				continue
			}
			if strings.EqualFold(word, "FIRST") {
				return 0
			}
			if strings.EqualFold(word, "AFTER") {
				name, ok := sc.Ident()
				if !ok {
					return len(cols)
				}
				idx := schemaColIndex(cols, name)
				if idx < 0 {
					return len(cols)
				}
				return idx + 1
			}
		}
	}
	return len(cols)
}

func AlterNoColumnChange(action string) bool {
	sc := &Scan{S: strings.TrimSpace(action)}
	verb := strings.ToUpper(sc.Word())
	kind := strings.ToUpper(sc.PeekWord())
	switch verb {
	case "ADD":
		switch kind {
		case "INDEX", "KEY", "UNIQUE", "FULLTEXT", "SPATIAL", "CONSTRAINT", "PRIMARY", "FOREIGN":
			return true
		}
	case "DROP":
		switch kind {
		case "INDEX", "KEY", "PRIMARY", "FOREIGN", "CONSTRAINT", "CHECK":
			return true
		}
	case "RENAME":
		return !strings.EqualFold(kind, "COLUMN")
	case "ALGORITHM", "LOCK", "FORCE", "ORDER", "CONVERT", "DISABLE", "ENABLE", "DISCARD", "IMPORT", "COMMENT":
		return true
	}
	return false
}

func AlterSlice(cols *[]SchemaCol, action string) bool {
	if AlterNoColumnChange(action) {
		return true
	}
	sc := &Scan{S: strings.TrimSpace(action)}
	verb := strings.ToUpper(sc.Word())
	switch verb {
	case "ADD":
		if strings.EqualFold(sc.PeekWord(), "COLUMN") {
			sc.Word()
		}
		if sc.WordIs("IF") {
			sc.WordIs("NOT")
			sc.WordIs("EXISTS")
		}
		if sc.PeekByte() == '(' {
			body, ok := sc.ParenBody()
			if !ok {
				return false
			}
			added, ok := ParseSchemaColumns(body)
			if !ok {
				return false
			}
			*cols = append(*cols, added...)
			return true
		}
		return addOneColumn(cols, sc.Rest())
	case "DROP":
		if strings.EqualFold(sc.PeekWord(), "COLUMN") {
			sc.Word()
		}
		if sc.WordIs("IF") {
			sc.WordIs("EXISTS")
		}
		name, ok := sc.Ident()
		if !ok {
			return false
		}
		*cols = removeSchemaCol(*cols, name)
		return true
	case "MODIFY":
		sc.WordIs("COLUMN")
		return replaceSchemaColumn(cols, sc.Rest(), "")
	case "CHANGE":
		sc.WordIs("COLUMN")
		old, ok := sc.Ident()
		if !ok {
			return false
		}
		return replaceSchemaColumn(cols, sc.Rest(), old)
	case "RENAME":
		if !sc.WordIs("COLUMN") {
			return true
		}
		old, ok := sc.Ident()
		if !ok || !sc.WordIs("TO") {
			return false
		}
		next, ok := sc.Ident()
		if !ok {
			return false
		}
		idx := schemaColIndex(*cols, old)
		if idx < 0 {
			return true
		}
		(*cols)[idx].Name = next
		return true
	default:
		return true
	}
}

func addOneColumn(cols *[]SchemaCol, def string) bool {
	col, ok := parseSchemaColumn(def)
	if !ok {
		return false
	}
	// A schema file taken after this ALTER already has the column. MySQL
	// rejects a duplicate ADD, so an identical column means the file
	// includes the ALTER and the definition is already in effect.
	if idx := schemaColIndex(*cols, col.Name); idx >= 0 && sameSchemaCol((*cols)[idx], col) {
		return true
	}
	pos := columnInsertPos(*cols, def)
	*cols = insertSchemaCol(*cols, pos, col)
	return true
}

// sameSchemaCol reports whether two parsed columns have the same name, type
// and generation expression. Quoting, spacing and outer parentheses in the
// expression are ignored because mysqldump rewrites them. A charset counts
// only when both sides name one, since a file applies the table default.
func sameSchemaCol(a, b SchemaCol) bool {
	if !strings.EqualFold(a.Name, b.Name) || a.Generated != b.Generated ||
		!strings.EqualFold(a.base, b.base) || a.unsigned != b.unsigned {
		return false
	}
	if a.Generated && normalizeGenExpr(a.Expr) != normalizeGenExpr(b.Expr) {
		return false
	}
	if a.charset != "" && b.charset != "" && normalizeCharset(a.charset) != normalizeCharset(b.charset) {
		return false
	}
	if a.hasPrec && b.hasPrec && (a.prec != b.prec || a.scale != b.scale) {
		return false
	}
	if len(a.members) != len(b.members) {
		return false
	}
	for i := range a.members {
		if a.members[i] != b.members[i] {
			return false
		}
	}
	return true
}

func normalizeGenExpr(expr string) string {
	var b strings.Builder
	for _, r := range expr {
		if r == '`' || unicode.IsSpace(r) {
			continue
		}
		b.WriteRune(unicode.ToLower(r))
	}
	out := b.String()
	for len(out) >= 2 && out[0] == '(' && out[len(out)-1] == ')' && outerParen(out) {
		out = out[1 : len(out)-1]
	}
	return out
}

// outerParen reports whether the first '(' closes at the last byte.
func outerParen(s string) bool {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 && i != len(s)-1 {
				return false
			}
		}
	}
	return depth == 0
}

func replaceSchemaColumn(cols *[]SchemaCol, def, old string) bool {
	col, ok := parseSchemaColumn(def)
	if !ok {
		return false
	}
	name := old
	if name == "" {
		name = col.Name
	}
	idx := schemaColIndex(*cols, name)
	if idx < 0 {
		return false
	}
	move := columnMoves(def)
	*cols = removeSchemaColAt(*cols, idx)
	pos := idx
	if move {
		pos = columnInsertPos(*cols, def)
	}
	*cols = insertSchemaCol(*cols, pos, col)
	return true
}

func columnMoves(def string) bool {
	sc := &Scan{S: def}
	depth := 0
	for sc.I < len(sc.S) {
		sc.Skip()
		if sc.I >= len(sc.S) {
			return false
		}
		switch sc.S[sc.I] {
		case '(':
			depth++
			sc.I++
		case ')':
			if depth > 0 {
				depth--
			}
			sc.I++
		case '\'', '"', '`':
			sc.skipString(sc.S[sc.I])
		default:
			if !identStart(sc.S[sc.I]) {
				sc.I++
				continue
			}
			word := sc.bare()
			if depth != 0 {
				continue
			}
			if strings.EqualFold(word, "FIRST") || strings.EqualFold(word, "AFTER") {
				return true
			}
		}
	}
	return false
}
