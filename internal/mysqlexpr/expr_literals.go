// Package mysqlexpr reads generated-expression literals and identifies column references.
package mysqlexpr

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

func (sc *Scan) startsArrow() bool {
	return sc.I+1 < len(sc.S) && sc.S[sc.I] == '-' && sc.S[sc.I+1] == '>'
}

func (sc *Scan) consumeArrow() (unquote, ok bool) {
	sc.Skip()
	if !sc.startsArrow() {
		return false, false
	}
	sc.I += 2
	if sc.I < len(sc.S) && sc.S[sc.I] == '>' {
		sc.I++
		return true, true
	}
	return false, true
}

// foldText applies MySQL case conversion for the charsets this checker models.
// latin1 uses the charset's 1:1 map, so µ (0xB5) stays µ. utf8mb4 uses that map
// for Latin-1 letters and maps µ (U+00B5) to Μ (U+039C). ß and ÿ, and every
// other code point above Latin-1, stay unverified.
// binary is unchanged, which is MySQL's rule for the binary charset.
func foldText(text, charset string, upper bool) (string, bool) {
	switch charset {
	case "binary":
		return text, true
	case "latin1":
		for _, r := range text {
			if r > 0xFF {
				return "", false
			}
		}
		var b strings.Builder
		for _, r := range text {
			b.WriteRune(rune(latin1Case(byte(r), upper)))
		}
		return b.String(), true
	case "utf8mb4", "utf8", "ascii", "":
		var b strings.Builder
		for _, r := range text {
			mapped, ok := utf8Case(r, upper)
			if !ok {
				return "", false
			}
			b.WriteRune(mapped)
		}
		return b.String(), true
	default:
		return "", false
	}
}

func utf8Case(r rune, upper bool) (rune, bool) {
	if upper && r == 0x00B5 {
		return 0x039C, true
	}
	if r == 0xDF || r == 0xFF || r > 0xFF {
		return 0, false
	}
	return rune(latin1Case(byte(r), upper)), true
}

// latin1Case is MySQL's latin1 to_upper / to_lower map.
// ß (0xDF) and ÿ (0xFF) stay themselves. × and ÷ stay themselves.
func latin1Case(b byte, upper bool) byte {
	if upper {
		switch {
		case b >= 'a' && b <= 'z':
			return b - 32
		case b >= 0xE0 && b <= 0xF6:
			return b - 0x20
		case b >= 0xF8 && b <= 0xFE:
			return b - 0x20
		default:
			return b
		}
	}
	switch {
	case b >= 'A' && b <= 'Z':
		return b + 32
	case b >= 0xC0 && b <= 0xD6:
		return b + 0x20
	case b >= 0xD8 && b <= 0xDE:
		return b + 0x20
	default:
		return b
	}
}

func (sc *Scan) quotedText(charset string) (GenVal, bool, bool) {
	text, ok := sc.decodeQuoted()
	if !ok {
		return GenVal{}, false, false
	}
	collated := sc.skipCollate()
	switch charset {
	case "latin1":
		raw := make([]byte, 0, len(text))
		for _, r := range text {
			if r > 0xFF {
				return GenVal{}, false, false
			}
			raw = append(raw, byte(r))
		}
		return GenVal{kind: genText, text: text, raw: raw, haveRaw: true, charset: "latin1", decoded: true}, true, collated
	case "binary":
		return GenVal{kind: genText, text: text, raw: []byte(text), haveRaw: true, charset: "binary", decoded: true}, true, collated
	case "utf8mb4", "utf8", "ascii", "":
		return genTextVal(text, "utf8mb4"), true, collated
	default:
		return GenVal{kind: genText, charset: charset}, true, collated
	}
}

func (sc *Scan) decodeQuoted() (string, bool) {
	if sc.I >= len(sc.S) {
		return "", false
	}
	q := sc.S[sc.I]
	if q != '\'' && q != '"' {
		return "", false
	}
	sc.I++
	var b strings.Builder
	for sc.I < len(sc.S) {
		c := sc.S[sc.I]
		if c == q {
			if sc.I+1 < len(sc.S) && sc.S[sc.I+1] == q {
				b.WriteByte(q)
				sc.I += 2
				continue
			}
			sc.I++
			return b.String(), true
		}
		if c == '\\' && sc.I+1 < len(sc.S) {
			sc.I++
			b.WriteByte(decodeSQLEscape(sc.S[sc.I]))
			sc.I++
			continue
		}
		b.WriteByte(c)
		sc.I++
	}
	return "", false
}

func decodeSQLEscape(c byte) byte {
	switch c {
	case '0':
		return 0
	case 'n':
		return '\n'
	case 'r':
		return '\r'
	case 't':
		return '\t'
	case 'b':
		return '\b'
	case 'Z':
		return 0x1a
	default:
		return c
	}
}

func (sc *Scan) constString() (string, bool) {
	v, ok := sc.evalAtom()
	if !ok || v.kind != genText {
		return "", false
	}
	return v.text, true
}

func (sc *Scan) introducedLiteral(name string) (GenVal, bool, bool, bool, bool) {
	charset := strings.ToLower(strings.TrimPrefix(name, "_"))
	save := *sc
	sc.Skip()
	if sc.I >= len(sc.S) {
		*sc = save
		return GenVal{}, false, false, false, false
	}
	if sc.S[sc.I] == '\'' || sc.S[sc.I] == '"' {
		v, ok, collated := sc.quotedText(normalizeIntroCharset(charset))
		return v, ok, true, collated, false
	}
	if v, ok, parsed := sc.hexBinary(); parsed {
		if !ok {
			return GenVal{}, false, true, false, true
		}
		return tagCharset(v, normalizeIntroCharset(charset)), true, true, sc.skipCollate(), true
	}
	*sc = save
	return GenVal{}, false, false, false, false
}

func normalizeIntroCharset(charset string) string {
	switch charset {
	case "utf8", "utf8mb3", "utf8mb4":
		return "utf8mb4"
	case "latin1":
		return "latin1"
	case "binary":
		return "binary"
	case "ascii":
		return "ascii"
	default:
		return charset
	}
}

func tagCharset(v GenVal, charset string) GenVal {
	v.decoded = false
	v.text = ""
	v.charset = charset
	switch charset {
	case "latin1":
		if !v.haveRaw {
			return v
		}
		v.charset = "latin1"
		v.text = latin1ToUTF8(v.raw)
		v.decoded = true
		return v
	case "utf8mb4", "utf8":
		if v.haveRaw && utf8.Valid(v.raw) {
			v.charset = "utf8mb4"
			v.text = string(v.raw)
			v.decoded = true
		}
		return v
	case "ascii":
		if v.haveRaw && asciiBytes(v.raw) {
			v.charset = "ascii"
			v.text = string(v.raw)
			v.decoded = true
		}
		return v
	case "binary":
		v.charset = "binary"
		v.text = string(v.raw)
		v.decoded = true
		return v
	default:
		return v
	}
}

func asciiBytes(raw []byte) bool {
	for _, b := range raw {
		if b >= 0x80 {
			return false
		}
	}
	return true
}

func latin1ToUTF8(raw []byte) string {
	var b strings.Builder
	for _, c := range raw {
		b.WriteRune(rune(c))
	}
	return b.String()
}

func (sc *Scan) hexBinary() (GenVal, bool, bool) {
	sc.Skip()
	if sc.I >= len(sc.S) {
		return GenVal{}, false, false
	}
	if sc.S[sc.I] == '0' && sc.I+1 < len(sc.S) && (sc.S[sc.I+1] == 'x' || sc.S[sc.I+1] == 'X') {
		sc.I += 2
		start := sc.I
		for sc.I < len(sc.S) && isHex(sc.S[sc.I]) {
			sc.I++
		}
		raw, ok := decodeHex(sc.S[start:sc.I])
		if !ok {
			return GenVal{}, false, true
		}
		return GenVal{kind: genText, raw: raw, haveRaw: true, charset: "binary", text: string(raw), decoded: true}, true, true
	}
	if (sc.S[sc.I] == 'X' || sc.S[sc.I] == 'x') && sc.I+1 < len(sc.S) && sc.S[sc.I+1] == '\'' {
		sc.I += 2
		start := sc.I
		for sc.I < len(sc.S) && sc.S[sc.I] != '\'' {
			sc.I++
		}
		if sc.I >= len(sc.S) {
			return GenVal{}, false, true
		}
		raw, ok := decodeHex(sc.S[start:sc.I])
		sc.I++
		if !ok {
			return GenVal{}, false, true
		}
		return GenVal{kind: genText, raw: raw, haveRaw: true, charset: "binary", text: string(raw), decoded: true}, true, true
	}
	return GenVal{}, false, false
}

// bitLiteral reads b'0101': the bit literal's numeric value, the same one a
// BIT column's logged literal carries. The cursor is on b or B followed by a
// quote; up to 64 bits.
func (sc *Scan) bitLiteral() (GenVal, bool) {
	sc.I += 2
	start := sc.I
	for sc.I < len(sc.S) && (sc.S[sc.I] == '0' || sc.S[sc.I] == '1') {
		sc.I++
	}
	if sc.I == start || sc.I-start > 64 || sc.I >= len(sc.S) || sc.S[sc.I] != '\'' {
		return GenVal{}, false
	}
	digits := sc.S[start:sc.I]
	sc.I++
	var bits uint64
	for i := 0; i < len(digits); i++ {
		bits = bits<<1 | uint64(digits[i]-'0')
	}
	v, ok := genNumVal(strconv.FormatUint(bits, 10))
	if !ok {
		return GenVal{}, false
	}
	v.base = "bit"
	v.unsigned = true
	return v, true
}

func isHex(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func decodeHex(s string) ([]byte, bool) {
	if len(s)%2 != 0 {
		return nil, false
	}
	out := make([]byte, len(s)/2)
	for i := 0; i < len(out); i++ {
		hi, ok1 := fromHex(s[i*2])
		lo, ok2 := fromHex(s[i*2+1])
		if !ok1 || !ok2 {
			return nil, false
		}
		out[i] = hi<<4 | lo
	}
	return out, true
}

func fromHex(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

func (sc *Scan) skipCollate() bool {
	if sc.WordIs("COLLATE") {
		_, _ = sc.Ident()
		return true
	}
	return false
}

func isNullWord(name string) bool { return strings.EqualFold(name, "NULL") }

func isBoolWord(name string) bool {
	return strings.EqualFold(name, "TRUE") || strings.EqualFold(name, "FALSE")
}

// bareSyntaxWord is a keyword that is not a column even when a column has that name.
// `DIV` in `a DIV 2` is the operator. A column of that name is written in backticks.
func bareSyntaxWord(name string) bool {
	switch strings.ToUpper(name) {
	case "AND", "OR", "XOR", "NOT", "DIV", "MOD", "IS", "IN", "LIKE", "RLIKE", "REGEXP",
		"BETWEEN", "CASE", "WHEN", "THEN", "ELSE", "END", "AS", "COLLATE", "USING",
		"FROM", "INTERVAL", "SEPARATOR":
		return true
	default:
		return false
	}
}

// generatedRefs lists column names the expression reads.
// ok is false when the expression text is not well-formed.
// A bare syntax keyword is not a column. Any other identifier that names a column is.
func generatedRefs(expr string, columns []string) (refs []string, ok bool) {
	known := map[string]struct{}{}
	for _, name := range columns {
		known[strings.ToLower(name)] = struct{}{}
	}
	sc := &Scan{S: expr}
	seen := map[string]struct{}{}
	for sc.I < len(sc.S) {
		sc.Skip()
		if sc.I >= len(sc.S) {
			break
		}
		switch sc.S[sc.I] {
		case '\'', '"':
			if _, ok := sc.decodeQuoted(); !ok {
				return nil, false
			}
		default:
			if sc.S[sc.I] == '0' && sc.I+1 < len(sc.S) && (sc.S[sc.I+1] == 'x' || sc.S[sc.I+1] == 'X') {
				if _, _, parsed := sc.hexBinary(); !parsed {
					sc.I++
				}
				continue
			}
			if sc.S[sc.I] == 'X' || sc.S[sc.I] == 'x' {
				if _, _, parsed := sc.hexBinary(); parsed {
					continue
				}
			}
			if sc.S[sc.I] != '`' && !identStart(sc.S[sc.I]) {
				sc.I++
				continue
			}
			quoted := sc.S[sc.I] == '`'
			name, ok := sc.Ident()
			if !ok {
				return nil, false
			}
			if !quoted && strings.HasPrefix(name, "_") {
				if _, _, parsed, _, _ := sc.introducedLiteral(name); parsed {
					continue
				}
			}
			if sc.PeekByte() == '(' {
				continue
			}
			if !quoted && bareSyntaxWord(name) {
				continue
			}
			key := strings.ToLower(name)
			if _, isCol := known[key]; !isCol {
				continue
			}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			refs = append(refs, key)
		}
	}
	return refs, true
}

func columnLit(im LoggedImage, name string) (string, bool) {
	for i, col := range im.Columns {
		if strings.EqualFold(col, name) && i < len(im.Values) {
			return im.Values[i], true
		}
	}
	return "", false
}

func refKey(im LoggedImage, refs []string) (string, bool) {
	var b strings.Builder
	for _, name := range refs {
		lit, ok := columnLit(im, name)
		if !ok {
			return "", false
		}
		fmt.Fprintf(&b, "%d:%s\x00", len(lit), lit)
	}
	return b.String(), true
}
