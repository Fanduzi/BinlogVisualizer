package analyzer

// fpByteClass is the tokenizer's first dispatch: one table lookup instead of a
// chain of range comparisons per byte.
type fpByteClass uint8

const (
	fpClassPunct fpByteClass = iota
	fpClassSpace
	fpClassDigit
	fpClassIdent
	fpClassFoldIdent
	fpClassQuote
	fpClassBacktick
)

var fpByteClasses = func() (table [256]fpByteClass) {
	for c := range 256 {
		b := byte(c)
		switch {
		case isFPSpace(b) || b == ';':
			table[c] = fpClassSpace
		case isFPDigit(b):
			table[c] = fpClassDigit
		case b >= 0x80 || (b >= 'A' && b <= 'Z'):
			table[c] = fpClassFoldIdent
		case isFPIdentStart(b):
			table[c] = fpClassIdent
		case b == '\'' || b == '"':
			table[c] = fpClassQuote
		case b == '`':
			table[c] = fpClassBacktick
		}
	}
	return table
}()

func scanFingerprintToken(sql string, i int) (fpToken, int) {
	c := sql[i]
	literal := fpToken{text: fpLiteral, kind: fpKind{word: true, literal: true}}
	class := fpByteClasses[c]
	switch class {
	case fpClassSpace:
		return fpToken{}, i + 1
	case fpClassQuote:
		return literal, fpSkipQuoted(sql, i, c)
	case fpClassBacktick:
		ident, end := fpScanBacktick(sql, i)
		return fpTextToken(ident, true), end
	case fpClassDigit:
		end, ident := fpScanNumber(sql, i)
		if ident {
			return fpTextToken(sql[i:end], true), end
		}
		return literal, end
	case fpClassIdent, fpClassFoldIdent:
		if isFPLiteralPrefix(sql, i) {
			return literal, fpSkipQuoted(sql, i+1, '\'')
		}
		return scanFPWord(sql, i, class == fpClassFoldIdent)
	}
	switch c {
	case '-':
		if i+1 < len(sql) && sql[i+1] == '-' && (i+2 >= len(sql) || isFPSpace(sql[i+2])) {
			return fpToken{}, fpSkipToNewline(sql, i+2)
		}
	case '#':
		return fpToken{}, fpSkipToNewline(sql, i+1)
	case '/':
		if i+1 < len(sql) && sql[i+1] == '*' {
			return fpToken{}, fpSkipBlockComment(sql, i+2)
		}
	case '?':
		return literal, i + 1
	case '*':
		return fpTextToken("*", true), i + 1
	case '%':
		if i+1 < len(sql) && sql[i+1] == 's' {
			return literal, i + 2
		}
	case ':':
		if i+1 < len(sql) && isFPIdentStart(sql[i+1]) {
			return literal, fpIdentEnd(sql, i+2)
		}
	case '.':
		if i+1 < len(sql) && isFPDigit(sql[i+1]) {
			end, ident := fpScanNumber(sql, i)
			if ident {
				return fpTextToken(sql[i:end], true), end
			}
			return literal, end
		}
	}
	return fpTextToken(sql[i:i+1], false), i + 1
}

func scanFPWord(sql string, start int, fold bool) (fpToken, int) {
	end := start + 1
	for end < len(sql) {
		class := fpByteClasses[sql[end]]
		if class < fpClassDigit || class > fpClassFoldIdent {
			break
		}
		if class == fpClassFoldIdent {
			fold = true
		}
		end++
	}
	return fpWordToken(sql[start:end], end < len(sql) && sql[end] == '(', fold), end
}
