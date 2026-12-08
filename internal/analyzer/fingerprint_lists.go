package analyzer

// The literal-list shortcut skips a VALUES or IN list that the normalizer
// would collapse to one "(?)" group anyway, so a thousand values cost one
// scan instead of a thousand tokens.

// literalGroup emits the tokens a literal-only list collapses to: the open
// paren, one literal, and the close that rewrites the group to "(?)".
func (p *fpNormalizer) literalGroup(sql string, start, end int) {
	open, _ := scanFingerprintToken(sql, start)
	p.openParen(open)
	p.noteContent(true)
	p.emit(fpTextToken(fpLiteral, true))
	close, _ := scanFingerprintToken(sql, end-1)
	p.closeParen(close)
}

// scanLiteralList reports the offset after the ")" of a parenthesized list that
// holds only literals, separators, comments and whitespace. Anything a token
// would classify as a word or an operator other than a sign keeps the list on
// the token path, so the shortcut never changes a group's text.
func scanLiteralList(sql string, i int) (int, bool) {
	sawLiteral := false
	for j := i + 1; j < len(sql); {
		c := sql[j]
		switch {
		case isFPSpace(c) || c == ';':
			j++
		case c == ',':
			j++
		case c == ')':
			return j + 1, sawLiteral
		case c == '-' && j+1 < len(sql) && sql[j+1] == '-' && (j+2 >= len(sql) || isFPSpace(sql[j+2])):
			j = fpSkipToNewline(sql, j+2)
		case c == '-' || c == '+':
			sawLiteral = true
			j++
		case c == '?' || (c == '%' && j+1 < len(sql) && sql[j+1] == 's'):
			sawLiteral = true
			if c == '?' {
				j++
			} else {
				j += 2
			}
		case c == ':' && j+1 < len(sql) && isFPIdentStart(sql[j+1]):
			sawLiteral = true
			j = fpIdentEnd(sql, j+2)
		case c == '\'' || c == '"':
			sawLiteral = true
			j = fpSkipQuoted(sql, j, c)
		case isFPLiteralPrefix(sql, j):
			sawLiteral = true
			j = fpSkipQuoted(sql, j+1, '\'')
		case isFPDigit(c) || (c == '.' && j+1 < len(sql) && isFPDigit(sql[j+1])):
			sawLiteral = true
			end, ident := fpScanNumber(sql, j)
			if ident {
				return 0, false
			}
			j = end
		case c == '#':
			j = fpSkipToNewline(sql, j+1)
		case c == '/' && j+1 < len(sql) && sql[j+1] == '*':
			j = fpSkipBlockComment(sql, j+2)
		case hasFoldPrefix(sql[j:], "null") && !isFPIdentPartAt(sql, j+len("null")):
			sawLiteral = true
			j += len("null")
		default:
			return 0, false
		}
	}
	return 0, false
}

// hasFoldPrefix reports a case-insensitive ASCII word prefix.
func hasFoldPrefix(sql string, word string) bool {
	if len(sql) < len(word) {
		return false
	}
	for i := 0; i < len(word); i++ {
		c := sql[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != word[i] {
			return false
		}
	}
	return true
}

func isFPIdentPartAt(sql string, i int) bool {
	return i < len(sql) && isFPIdentPart(sql[i])
}
