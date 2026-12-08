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

// Each comma followed by another folded group leaves the normalizer in the
// same state. Consume only complete tuples so a partial or non-literal tail
// resumes at its comma on the token path.
func scanLiteralList(sql string, i int) (int, bool) {
	end, ok := scanLiteralTuple(sql, i)
	if !ok {
		return 0, false
	}
	for {
		comma := skipListTrivia(sql, end)
		if comma == len(sql) || sql[comma] != ',' {
			return end, true
		}
		open := skipListTrivia(sql, comma+1)
		if open == len(sql) || sql[open] != '(' {
			return end, true
		}
		next, ok := scanLiteralTuple(sql, open)
		if !ok {
			return end, true
		}
		end = next
	}
}

func skipListTrivia(sql string, i int) int {
	for i < len(sql) {
		switch {
		case isFPSpace(sql[i]):
			i++
		case sql[i] == '#':
			i = fpSkipToNewline(sql, i+1)
		case sql[i] == '-' && i+1 < len(sql) && sql[i+1] == '-' && (i+2 == len(sql) || isFPSpace(sql[i+2])):
			i = fpSkipToNewline(sql, i+2)
		case sql[i] == '/' && i+1 < len(sql) && sql[i+1] == '*':
			i = fpSkipBlockComment(sql, i+2)
		default:
			return i
		}
	}
	return i
}

func scanLiteralTuple(sql string, i int) (int, bool) {
	depth, sawLiteral := 1, false
	for j := i + 1; j < len(sql); {
		c := sql[j]
		switch cls := fpByteClasses[c]; {
		case cls == fpClassQuote:
			sawLiteral = true
			j = fpSkipQuoted(sql, j, c)
		case cls == fpClassDigit || (c == '.' && j+1 < len(sql) && fpByteClasses[sql[j+1]] == fpClassDigit):
			end, ident := fpScanNumber(sql, j)
			if ident {
				return 0, false
			}
			sawLiteral, j = true, end
		case c == ',' || isFPSpace(c):
			j++
		case c == ')':
			if !sawLiteral {
				return 0, false
			}
			depth--
			j++
			if depth == 0 {
				return j, true
			}
		case c == '(':
			// Bound rescanning when a deeply nested expression cannot fold.
			if depth == 16 {
				return 0, false
			}
			depth++
			sawLiteral = false
			j++
		case c == '#' || c == '/' || c == '-':
			if next := skipListTrivia(sql, j); next != j {
				j = next
			} else if c == '-' {
				sawLiteral = true
				j++
			} else {
				return 0, false
			}
		case c == '+' || c == '?':
			sawLiteral = true
			j++
		case c == '%' && j+1 < len(sql) && sql[j+1] == 's':
			sawLiteral = true
			j += 2
		case c == ':' && j+1 < len(sql) && isFPIdentStart(sql[j+1]):
			sawLiteral = true
			j = fpIdentEnd(sql, j+2)
		case isFPLiteralPrefix(sql, j):
			sawLiteral = true
			j = fpSkipQuoted(sql, j+1, '\'')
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
