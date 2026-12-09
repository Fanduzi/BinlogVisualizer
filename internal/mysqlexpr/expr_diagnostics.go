// Package mysqlexpr formats generated-column review diagnostics.
package mysqlexpr

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/encoding/japanese"
	"golang.org/x/text/encoding/korean"
	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/encoding/traditionalchinese"
	xunicode "golang.org/x/text/encoding/unicode"

	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
)

func exampleImage(im LoggedImage, meta []SchemaCol) string {
	parts := make([]string, 0, len(im.Columns))
	for i, name := range im.Columns {
		lit := "NULL"
		if i < len(im.Values) {
			lit = im.Values[i]
		}
		col, found := schemaColByName(meta, name)
		parts = append(parts, name+"="+exampleCell(lit, col, found))
	}
	return OneLine(strings.Join(parts, ", "), 180)
}

func schemaColByName(meta []SchemaCol, name string) (SchemaCol, bool) {
	for _, col := range meta {
		if strings.EqualFold(col.Name, name) {
			return col, true
		}
	}
	return SchemaCol{}, false
}

func exampleCell(lit string, col SchemaCol, found bool) string {
	if found {
		if text, ok := exampleMember(lit, col); ok {
			return text
		}
	}
	return exampleLiteral(lit)
}

// exampleMember prints an ENUM index or SET bitmask as schema-file labels.
// ok is false when the column has no member list or the literal is not one.
func exampleMember(lit string, col SchemaCol) (string, bool) {
	base := strings.ToLower(col.base)
	if (base != "enum" && base != "set") || len(col.members) == 0 {
		return "", false
	}
	s := strings.TrimSpace(lit)
	if strings.EqualFold(s, "NULL") {
		return "NULL", true
	}
	if base == "enum" {
		idx, err := strconv.ParseInt(s, 10, 64)
		if err != nil || idx < 0 || idx > int64(len(col.members)) {
			return "", false
		}
		if idx == 0 {
			return quoteExampleText(""), true
		}
		return quoteExampleText(col.members[idx-1]), true
	}
	bits, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return "", false
	}
	if len(col.members) < 64 && bits>>uint(len(col.members)) != 0 {
		return "", false
	}
	var parts []string
	for i, member := range col.members {
		if bits&(uint64(1)<<uint(i)) != 0 {
			parts = append(parts, member)
		}
	}
	return quoteExampleText(strings.Join(parts, ",")), true
}

// exampleLiteral shows a logged SQL literal in a contradiction error.
// A text-charset introducer whose bytes are printable text becomes a quoted
// string. Binary bytes and any non-printable value stay in the original form.
func exampleLiteral(lit string) string {
	charset, raw, ok := introducerHex(strings.TrimSpace(lit))
	if !ok || charset == "binary" {
		return lit
	}
	text, ok := decodeTextCharset(charset, raw)
	if !ok || !printableText(text) {
		return lit
	}
	return quoteExampleText(text)
}

func introducerHex(lit string) (charset string, raw []byte, ok bool) {
	if len(lit) < 2 || lit[0] != '_' {
		return "", nil, false
	}
	i := 1
	for i < len(lit) {
		c := lit[i]
		if c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
			i++
			continue
		}
		break
	}
	if i == 1 {
		return "", nil, false
	}
	raw, ok = hexIntroducerBody(strings.TrimSpace(lit[i:]))
	if !ok {
		return "", nil, false
	}
	return strings.ToLower(lit[1:i]), raw, true
}

func hexIntroducerBody(s string) ([]byte, bool) {
	if strings.HasPrefix(strings.ToLower(s), "0x") {
		return decodeHex(s[2:])
	}
	if len(s) >= 2 && (s[0] == 'X' || s[0] == 'x') && s[1] == '\'' && strings.HasSuffix(s, "'") {
		return decodeHex(s[2 : len(s)-1])
	}
	return nil, false
}

func decodeTextCharset(charset string, raw []byte) (string, bool) {
	switch charset {
	case "ascii":
		if !asciiBytes(raw) {
			return "", false
		}
		return string(raw), true
	case "utf8", "utf8mb3", "utf8mb4":
		if !utf8.Valid(raw) {
			return "", false
		}
		return string(raw), true
	case "ucs2":
		return decodeUCS2(raw)
	case "utf32":
		return decodeUTF32BE(raw)
	}
	if enc, ok := textCharsetEncoding(charset); ok {
		return decodeEncoding(enc, raw)
	}
	return asciiSupersetText(charset, raw)
}

func textCharsetEncoding(charset string) (encoding.Encoding, bool) {
	switch charset {
	case "latin1":
		return charmap.Windows1252, true
	case "latin2":
		return charmap.ISO8859_2, true
	case "latin5":
		return charmap.ISO8859_9, true
	case "latin7":
		return charmap.ISO8859_13, true
	case "greek":
		return charmap.ISO8859_7, true
	case "hebrew":
		return charmap.ISO8859_8, true
	case "cp850":
		return charmap.CodePage850, true
	case "cp852":
		return charmap.CodePage852, true
	case "cp866":
		return charmap.CodePage866, true
	case "cp1250":
		return charmap.Windows1250, true
	case "cp1251":
		return charmap.Windows1251, true
	case "cp1256":
		return charmap.Windows1256, true
	case "cp1257":
		return charmap.Windows1257, true
	case "koi8r":
		return charmap.KOI8R, true
	case "koi8u":
		return charmap.KOI8U, true
	case "macroman":
		return charmap.Macintosh, true
	case "gbk", "gb2312":
		return simplifiedchinese.GBK, true
	case "gb18030":
		return simplifiedchinese.GB18030, true
	case "big5":
		return traditionalchinese.Big5, true
	case "sjis", "cp932":
		return japanese.ShiftJIS, true
	case "ujis", "eucjpms":
		return japanese.EUCJP, true
	case "euckr":
		return korean.EUCKR, true
	case "utf16":
		return xunicode.UTF16(xunicode.BigEndian, xunicode.IgnoreBOM), true
	case "utf16le":
		return xunicode.UTF16(xunicode.LittleEndian, xunicode.IgnoreBOM), true
	default:
		return nil, false
	}
}

func decodeEncoding(enc encoding.Encoding, raw []byte) (string, bool) {
	out, err := enc.NewDecoder().Bytes(raw)
	if err != nil || bytes.ContainsRune(out, unicode.ReplacementChar) {
		return "", false
	}
	return string(out), true
}

// asciiSupersetText covers a text charset that has no exact decoder here.
// Letters, digits, and the punctuation those charsets do not remap are the
// same character. swe7, dec8, and hp8 remap ASCII punctuation, so they stay hex.
func asciiSupersetText(charset string, raw []byte) (string, bool) {
	switch charset {
	case "swe7", "dec8", "hp8":
		return "", false
	}
	for _, b := range raw {
		if b < 0x20 || b > 0x7E {
			return "", false
		}
	}
	return string(raw), true
}

func decodeUCS2(raw []byte) (string, bool) {
	if len(raw)%2 != 0 {
		return "", false
	}
	var b strings.Builder
	for i := 0; i < len(raw); i += 2 {
		r := rune(uint16(raw[i])<<8 | uint16(raw[i+1]))
		if r >= 0xD800 && r <= 0xDFFF {
			return "", false
		}
		b.WriteRune(r)
	}
	return b.String(), true
}

func decodeUTF32BE(raw []byte) (string, bool) {
	if len(raw)%4 != 0 {
		return "", false
	}
	var b strings.Builder
	for i := 0; i < len(raw); i += 4 {
		r := rune(uint32(raw[i])<<24 | uint32(raw[i+1])<<16 | uint32(raw[i+2])<<8 | uint32(raw[i+3]))
		if !utf8.ValidRune(r) {
			return "", false
		}
		b.WriteRune(r)
	}
	return b.String(), true
}

func printableText(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if !unicode.IsPrint(r) {
			return false
		}
	}
	return true
}

func quoteExampleText(s string) string {
	var b strings.Builder
	b.WriteByte('\'')
	for _, r := range s {
		if r == '\\' || r == '\'' {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	b.WriteByte('\'')
	return b.String()
}

func GeneratedMismatch(table string, col SchemaCol, example string) error {
	return schemaMismatch(table, []string{i18n.Tf("error.flashbackSchemaGenerated", map[string]any{
		"Column":  col.Name,
		"Expr":    exprText(col.Expr),
		"Example": example,
	})})
}

// DivIncrementMismatch replaces the usual schema-file advice: the dump is
// probably right and the server ran with a non-default div_precision_increment.
// unchecked increments are named so a partial fit does not read as exact.
// The long hand-restore note is not part of it; see DivIncrementHint.
func DivIncrementMismatch(table string, col SchemaCol, example string, fit, unchecked []int) error {
	var clause string
	switch {
	case len(unchecked) == 0:
		clause = i18n.Tf("error.flashbackDivIncFit", map[string]any{"Increments": intRanges(fit)})
	case len(fit) == 0:
		clause = i18n.Tf("error.flashbackDivIncUnchecked", map[string]any{"Unchecked": intRanges(unchecked)})
	default:
		clause = i18n.Tf("error.flashbackDivIncFitUnchecked", map[string]any{"Increments": intRanges(fit), "Unchecked": intRanges(unchecked)})
	}
	return fmt.Errorf("%s", i18n.Tf("error.flashbackSchemaDivInc", map[string]any{
		"Table":   table,
		"Column":  col.Name,
		"Expr":    exprText(col.Expr),
		"Fit":     clause,
		"Example": example,
	}))
}

// DivIncrementHint is the hand-restore note (SET SESSION, FLUSH TABLES and
// its cost, the fresh-connection route). It is printed once per run, on the
// first increment refusal line, not once per column. name is that
// table as SQL (`db`.`tbl`).
func DivIncrementHint(name string, fit, unchecked []int) string {
	vals := fit
	if len(vals) == 0 {
		vals = unchecked
	}
	return i18n.Tf("error.flashbackSchemaDivIncHint", map[string]any{
		"N":    exampleIncrement(vals),
		"Name": name,
	})
}

// exampleIncrement picks the N shown in the hint: the start of the first run
// of two or more consecutive increments, else the first one, leaving out 0
// when anything else is listed: "0, 28-30" gives 28 and "0-3" gives 1, since
// an increment of 0 is an odd value to suggest.
func exampleIncrement(vals []int) int {
	if len(vals) > 1 && vals[0] == 0 {
		vals = vals[1:]
	}
	for i := 0; i+1 < len(vals); i++ {
		if vals[i+1] == vals[i]+1 {
			return vals[i]
		}
	}
	if len(vals) > 0 {
		return vals[0]
	}
	return 0
}

// SQLTableName is schema.table with backtick quoting, as an operator would
// type it after FLUSH TABLES.
func SQLTableName(schema, table string) string {
	q := func(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }
	if schema == "" {
		return q(table)
	}
	return q(schema) + "." + q(table)
}

// intRanges prints sorted ints as "0-3, 5, 8-30".
func intRanges(vals []int) string {
	var parts []string
	for i := 0; i < len(vals); {
		j := i
		for j+1 < len(vals) && vals[j+1] == vals[j]+1 {
			j++
		}
		if j == i {
			parts = append(parts, strconv.Itoa(vals[i]))
		} else {
			parts = append(parts, strconv.Itoa(vals[i])+"-"+strconv.Itoa(vals[j]))
		}
		i = j + 1
	}
	return strings.Join(parts, ", ")
}

func UnverifiedGeneratedWarning(table string, col SchemaCol) model.FlashbackWarning {
	return model.NewFlashWarning(model.WarnGeneratedColumnUnverified, "warning.flashbackSchemaUnchecked", map[string]any{
		"Table":  table,
		"Column": col.Name,
		"Expr":   exprText(col.Expr),
	})
}

// UnverifiedGeneratedComment is the script-header line. It stays English, like the other script comments.
func UnverifiedGeneratedComment(table string, col SchemaCol) string {
	return "-- WARNING: generated column " + table + "." + col.Name + " not verified (" + exprText(col.Expr) + "); it is left out of the script. The guard below checks that this column is generated on the target."
}
