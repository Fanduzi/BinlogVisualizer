// Package redact strips credential literals from SQL that an error or a report quotes.
package redact

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// Credentials replaces password and authentication-hash literals so a
// report can be pasted into a ticket. The replacement matches MySQL's
// rewritten general log: the secret becomes <secret>.
func Credentials(sql string) string {
	spans := credentialSpans(sql)
	if len(spans) == 0 {
		return sql
	}
	var b strings.Builder
	b.Grow(len(sql))
	last := 0
	for _, sp := range spans {
		if sp.start < last || sp.end < sp.start || sp.end > len(sql) {
			continue
		}
		b.WriteString(sql[last:sp.start])
		b.WriteString("<secret>")
		last = sp.end
	}
	b.WriteString(sql[last:])
	return b.String()
}

// Statement is the one way an error message quotes SQL: credentials
// are redacted on the whole statement, before any cut to one line, so a
// cut can never leave half a secret unrecognized (#250).
func Statement(sql string) string {
	return Credentials(sql)
}

type credSpan struct{ start, end int }

func credentialSpans(sql string) []credSpan {
	var spans []credSpan
	for i := 0; i < len(sql); {
		if end, ok := skipComment(sql, i); ok {
			i = end
			continue
		}
		if sql[i] == '\'' || sql[i] == '"' || sql[i] == '`' {
			if end, ok := consumeQuoted(sql, i); ok {
				i = end
				continue
			}
		}
		if hasWordAt(sql, i, "identified") {
			if found := identifiedCredentialSpans(sql, i); len(found) > 0 {
				spans = append(spans, found...)
				i = found[len(found)-1].end
				continue
			}
		}
		if hasWordAt(sql, i, "set") {
			if found := setPasswordSecrets(sql, i); len(found) > 0 {
				spans = append(spans, found...)
				i = found[len(found)-1].end
				continue
			}
		}
		i++
	}
	return spans
}

type secretSpan struct{ start, end int }

// identifiedCredentialSpans redacts MySQL IDENTIFIED BY / WITH … AS|BY and
// MariaDB IDENTIFIED {VIA|WITH} plugin {USING|AS|BY} [PASSWORD('…')|'…'],
// including a chain of OR plugin rules and optional REPLACE old-password clauses.
func identifiedCredentialSpans(sql string, identAt int) []credSpan {
	j := skipSpaceAndComments(sql, identAt+len("identified"))
	if hasWordAt(sql, j, "by") {
		j = skipSpaceAndComments(sql, j+len("by"))
		if hasWordAt(sql, j, "random") {
			j = skipSpaceAndComments(sql, j+len("random"))
			if hasWordAt(sql, j, "password") {
				j += len("password")
			}
			if rep, ok := consumeReplaceSecret(sql, j); ok {
				return []credSpan{rep}
			}
			return nil
		}
		if hasWordAt(sql, j, "password") {
			j = skipSpaceAndComments(sql, j+len("password"))
		}
		sec, ok := consumeSecret(sql, j)
		if !ok {
			return nil
		}
		spans := []credSpan{{start: sec.start, end: sec.end}}
		if rep, ok := consumeReplaceSecret(sql, sec.end); ok {
			spans = append(spans, rep)
		}
		return spans
	}
	intro := ""
	switch {
	case hasWordAt(sql, j, "with"):
		intro = "with"
	case hasWordAt(sql, j, "via"):
		intro = "via"
	default:
		return nil
	}
	return authRuleSecrets(sql, j+len(intro))
}

func authRuleSecrets(sql string, j int) []credSpan {
	var spans []credSpan
	for {
		j = skipPluginName(sql, skipSpaceAndComments(sql, j))
		j = skipSpaceAndComments(sql, j)
		if word, ok := authBinder(sql, j); ok {
			j = skipSpaceAndComments(sql, j+len(word))
			if hasWordAt(sql, j, "random") {
				j = skipSpaceAndComments(sql, j+len("random"))
				if hasWordAt(sql, j, "password") {
					j += len("password")
				}
				if rep, ok := consumeReplaceSecret(sql, j); ok {
					spans = append(spans, rep)
					j = rep.end
				}
			} else if span, next, ok := takeAuthSecret(sql, j); ok {
				spans = append(spans, span)
				j = next
				if rep, ok := consumeReplaceSecret(sql, j); ok {
					spans = append(spans, rep)
					j = rep.end
				}
			}
		}
		j = skipSpaceAndComments(sql, j)
		if !hasWordAt(sql, j, "or") {
			return spans
		}
		j += len("or")
	}
}

func authBinder(sql string, i int) (string, bool) {
	switch {
	case hasWordAt(sql, i, "using"):
		return "using", true
	case hasWordAt(sql, i, "as"):
		return "as", true
	case hasWordAt(sql, i, "by"):
		return "by", true
	default:
		return "", false
	}
}

// takeAuthSecret replaces PASSWORD('…') entirely, or the literal after a bare
// PASSWORD keyword. A quoted or bare hash is the literal itself.
func takeAuthSecret(sql string, j int) (credSpan, int, bool) {
	j = skipSpaceAndComments(sql, j)
	if hasWordAt(sql, j, "password") {
		after := skipSpaceAndComments(sql, j+len("password"))
		if after < len(sql) && sql[after] == '(' {
			end, ok := consumeCall(sql, after)
			if !ok {
				return credSpan{}, j, false
			}
			return credSpan{start: j, end: end}, end, true
		}
		j = after
	}
	sec, ok := consumeSecret(sql, j)
	if !ok {
		return credSpan{}, j, false
	}
	return credSpan(sec), sec.end, true
}

func consumeReplaceSecret(sql string, i int) (credSpan, bool) {
	j := skipSpaceAndComments(sql, i)
	if !hasWordAt(sql, j, "replace") {
		return credSpan{}, false
	}
	j = skipSpaceAndComments(sql, j+len("replace"))
	sec, ok := consumeSecret(sql, j)
	if !ok {
		return credSpan{}, false
	}
	return credSpan(sec), true
}

func setPasswordSecrets(sql string, setAt int) []credSpan {
	j := skipSpaceAndComments(sql, setAt+len("set"))
	if !hasWordAt(sql, j, "password") {
		return nil
	}
	eq, ok := findTopLevelAssign(sql, j+len("password"))
	if !ok {
		return nil
	}
	k := skipSpaceAndComments(sql, eq+1)
	var first credSpan
	if hasWordAt(sql, k, "password") {
		after := skipSpaceAndComments(sql, k+len("password"))
		if after < len(sql) && sql[after] == '(' {
			if end, ok := consumeCall(sql, after); ok {
				first = credSpan{start: k, end: end}
			}
		}
	}
	if first.end == 0 {
		sec, ok := consumeSecret(sql, k)
		if !ok {
			return nil
		}
		first = credSpan(sec)
	}
	spans := []credSpan{first}
	if rep, ok := consumeReplaceSecret(sql, first.end); ok {
		spans = append(spans, rep)
	}
	return spans
}

func findTopLevelAssign(sql string, start int) (int, bool) {
	for i := start; i < len(sql); {
		if next := skipSpaceAndComments(sql, i); next != i {
			i = next
			continue
		}
		switch sql[i] {
		case '\'', '"', '`':
			end, ok := consumeQuoted(sql, i)
			if !ok {
				return 0, false
			}
			i = end
		case '=':
			return i, true
		case ';':
			return 0, false
		default:
			i++
		}
	}
	return 0, false
}

func consumeSecret(sql string, i int) (secretSpan, bool) {
	if i >= len(sql) {
		return secretSpan{}, false
	}
	switch sql[i] {
	case '\'', '"', '`':
		end, ok := consumeQuoted(sql, i)
		if !ok {
			return secretSpan{}, false
		}
		return secretSpan{start: i, end: end}, true
	default:
		end := i
		for end < len(sql) && !isSQLSpace(sql[end]) && sql[end] != ';' && sql[end] != ',' && !startsComment(sql, end) {
			end++
		}
		if end == i {
			return secretSpan{}, false
		}
		return secretSpan{start: i, end: end}, true
	}
}

func consumeCall(sql string, paren int) (int, bool) {
	depth := 0
	for j := paren; j < len(sql); j++ {
		if end, ok := skipComment(sql, j); ok {
			j = end - 1
			continue
		}
		switch sql[j] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return j + 1, true
			}
		case '\'', '"', '`':
			end, ok := consumeQuoted(sql, j)
			if !ok {
				return 0, false
			}
			j = end - 1
		}
	}
	return 0, false
}

func consumeQuoted(sql string, i int) (int, bool) {
	if i >= len(sql) {
		return 0, false
	}
	q := sql[i]
	for j := i + 1; j < len(sql); j++ {
		if sql[j] == '\\' && q != '`' && j+1 < len(sql) {
			j++
			continue
		}
		if sql[j] == q {
			if j+1 < len(sql) && sql[j+1] == q {
				j++
				continue
			}
			return j + 1, true
		}
	}
	return 0, false
}

func skipPluginName(sql string, i int) int {
	i = skipSpaceAndComments(sql, i)
	if i >= len(sql) {
		return i
	}
	if sql[i] == '\'' || sql[i] == '"' || sql[i] == '`' {
		if end, ok := consumeQuoted(sql, i); ok {
			return end
		}
	}
	j := i
	for j < len(sql) && !isSQLSpace(sql[j]) && !startsComment(sql, j) {
		j++
	}
	return j
}

func skipSpaceAndComments(sql string, i int) int {
	for i < len(sql) {
		if isSQLSpace(sql[i]) {
			i++
			continue
		}
		if end, ok := skipComment(sql, i); ok {
			i = end
			continue
		}
		break
	}
	return i
}

func startsComment(sql string, i int) bool {
	_, ok := skipComment(sql, i)
	return ok
}

func skipComment(sql string, i int) (int, bool) {
	if i+1 < len(sql) && sql[i] == '/' && sql[i+1] == '*' {
		if i+2 < len(sql) && sql[i+2] == '!' {
			return i, false
		}
		if end := strings.Index(sql[i+2:], "*/"); end >= 0 {
			return i + 2 + end + 2, true
		}
		return len(sql), true
	}
	if i+1 < len(sql) && sql[i] == '-' && sql[i+1] == '-' {
		if i+2 == len(sql) || isSQLSpace(sql[i+2]) {
			if nl := strings.IndexByte(sql[i+2:], '\n'); nl >= 0 {
				return i + 2 + nl + 1, true
			}
			return len(sql), true
		}
	}
	if sql[i] == '#' {
		if nl := strings.IndexByte(sql[i+1:], '\n'); nl >= 0 {
			return i + 1 + nl + 1, true
		}
		return len(sql), true
	}
	return i, false
}

func isSQLSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\f' || b == '\v'
}

func hasWordAt(sql string, i int, word string) bool {
	if i < 0 || i+len(word) > len(sql) {
		return false
	}
	if !strings.EqualFold(sql[i:i+len(word)], word) {
		return false
	}
	if i > 0 && isIdentByte(sql[i-1]) {
		return false
	}
	if i+len(word) < len(sql) && isIdentByte(sql[i+len(word)]) {
		return false
	}
	return true
}

func isIdentByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

// Display drops bytes that are not safe to print on a terminal.
func Display(s string) string {
	if s == "" || (utf8.ValidString(s) && !hasControl(s)) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError || unicode.IsControl(r) {
			i += size
			continue
		}
		b.WriteRune(r)
		i += size
	}
	return b.String()
}

func hasControl(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}
