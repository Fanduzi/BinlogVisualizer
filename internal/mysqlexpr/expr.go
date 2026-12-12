// Package mysqlexpr evaluates generated-column expressions against logged row images.
package mysqlexpr

import (
	"math"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"
)

// genKind is the value of one generated-expression result or logged literal.
type genKind uint8

const (
	genBad genKind = iota
	genNull
	genNum
	genText
	genJSON
)

// GenVal is a logged literal or an expression result.
// text is Unicode when decoded is set. An undecoded charset is unverifiable.
// raw is the original bytes when known. base and the precision fields are the
// schema column the literal came from, so string functions can use that type.
type GenVal struct {
	kind     genKind
	n        *big.Rat
	numText  string
	text     string
	raw      []byte
	haveRaw  bool
	charset  string
	decoded  bool
	j        *jNode
	base     string
	members  []string
	prec     int
	scale    int
	hasPrec  bool
	unsigned bool
	approx   bool
}

type LoggedImage struct {
	Columns []string
	Values  []string
}

func genNullVal() GenVal { return GenVal{kind: genNull} }

const maxApproxLiteralLen = 128

func genNumVal(text string) (GenVal, bool) {
	if strings.ContainsAny(text, "eE") {
		return genApproxNumVal(text)
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok {
		return GenVal{}, false
	}
	return GenVal{kind: genNum, n: r, numText: text}, true
}

func genApproxNumVal(text string) (GenVal, bool) {
	f, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
		return GenVal{}, false
	}
	if len(text) > maxApproxLiteralLen {
		return GenVal{kind: genNum, numText: text, approx: true}, true
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok {
		return GenVal{}, false
	}
	if _, exact := exactFloat64(r); !exact {
		// Retain the approximate type without an exact rational so no
		// comparison or arithmetic path can mistake a rounded DOUBLE for exact.
		return GenVal{kind: genNum, numText: text, approx: true}, true
	}
	return GenVal{kind: genNum, n: r, numText: text, approx: true}, true
}

func genTextVal(text, charset string) GenVal {
	if charset == "" {
		charset = "utf8mb4"
	}
	return GenVal{kind: genText, text: text, raw: []byte(text), haveRaw: true, charset: charset, decoded: true}
}

func (v GenVal) asInt() (intVal, bool) {
	switch v.kind {
	case genNull:
		return intVal{null: true}, true
	case genNum:
		if v.n == nil || v.approx {
			return intVal{}, false
		}
		return intVal{n: v.n, unsigned: v.unsigned}, true
	default:
		return intVal{}, false
	}
}

func applyGenAdd(left, right GenVal, op byte) (GenVal, bool) {
	li, ok1 := left.asInt()
	ri, ok2 := right.asInt()
	if !ok1 || !ok2 {
		return GenVal{}, false
	}
	if li.null || ri.null {
		return genNullVal(), true
	}
	n := new(big.Rat)
	if op == '+' {
		n.Add(li.n, ri.n)
	} else {
		n.Sub(li.n, ri.n)
	}
	unsigned := li.unsigned || ri.unsigned
	// MySQL rejects a signed BIGINT sum or difference (ERROR 1690); with an
	// UNSIGNED operand the arithmetic is unsigned, so a negative operand or
	// a result outside [0, 2^64-1] errors too. Either way the value is
	// unverified, not a result the checker may claim.
	if unsigned && (li.n.Sign() < 0 || ri.n.Sign() < 0 || !fitsUnsignedBigint(n)) {
		return GenVal{}, false
	}
	if !unsigned && !fitsSignedBigint(n) {
		return GenVal{}, false
	}
	return GenVal{kind: genNum, n: n, unsigned: unsigned}, true
}

func evalGenCall(name string, args []GenVal) (GenVal, bool) {
	switch strings.ToUpper(name) {
	case "UPPER":
		return evalCaseFunc(args, true)
	case "LOWER":
		return evalCaseFunc(args, false)
	case "CONCAT":
		return evalConcat(args)
	case "CONCAT_WS":
		return evalConcatWS(args)
	case "LENGTH", "OCTET_LENGTH":
		return evalLength(args, false)
	case "CHAR_LENGTH", "CHARACTER_LENGTH":
		return evalLength(args, true)
	case "JSON_EXTRACT":
		return evalJSONExtract(args)
	case "JSON_UNQUOTE":
		return evalJSONUnquote(args)
	case "MOD":
		if len(args) != 2 {
			return GenVal{}, false
		}
		li, ok1 := args[0].asInt()
		ri, ok2 := args[1].asInt()
		if !ok1 || !ok2 {
			return GenVal{}, false
		}
		next, ok := applyIntDiv(li, ri, true)
		if !ok {
			return GenVal{}, false
		}
		if next.null {
			return genNullVal(), true
		}
		return GenVal{kind: genNum, n: next.n}, true
	default:
		return GenVal{}, false
	}
}

func evalCaseFunc(args []GenVal, upper bool) (GenVal, bool) {
	if len(args) != 1 {
		return GenVal{}, false
	}
	v := args[0]
	if v.kind == genNull {
		return genNullVal(), true
	}
	src, ok := v.coerceText()
	if !ok {
		return GenVal{}, false
	}
	if src.kind == genNull {
		return genNullVal(), true
	}
	if src.charset == "binary" {
		return src, true
	}
	folded, ok := foldText(src.text, src.charset, upper)
	if !ok {
		return GenVal{}, false
	}
	out := genTextVal(folded, src.charset)
	if src.charset == "latin1" {
		// foldText guarantees every rune is Latin-1, so raw holds the
		// charset's own bytes, not the UTF-8 form genTextVal assumes.
		raw := make([]byte, 0, len(folded))
		for _, r := range folded {
			raw = append(raw, byte(r))
		}
		out.raw = raw
	}
	return out, true
}

func evalConcat(args []GenVal) (GenVal, bool) {
	if len(args) == 0 {
		return GenVal{}, false
	}
	var b strings.Builder
	charset := "utf8mb4"
	for _, arg := range args {
		if arg.kind == genNull {
			return genNullVal(), true
		}
		piece, ok := arg.coerceText()
		if !ok || piece.kind == genNull {
			return GenVal{}, false
		}
		if piece.charset == "binary" || !singleCharset(charset, piece.charset) {
			return GenVal{}, false
		}
		if piece.charset != "ascii" && piece.charset != "" {
			charset = piece.charset
		}
		b.WriteString(piece.text)
	}
	if charset == "" {
		charset = "utf8mb4"
	}
	return genTextVal(b.String(), charset), true
}

func singleCharset(have, next string) bool {
	if next == "" || next == "ascii" || next == "utf8mb4" || next == "utf8" || next == "latin1" {
		if have == "" || have == "ascii" || have == "utf8mb4" || have == "utf8" || have == "latin1" {
			// latin1 and utf8mb4 both decode to Unicode here, so concatenation is the characters.
			return true
		}
	}
	return have == next
}

func evalConcatWS(args []GenVal) (GenVal, bool) {
	if len(args) < 1 {
		return GenVal{}, false
	}
	if args[0].kind == genNull {
		return genNullVal(), true
	}
	sep, ok := args[0].coerceText()
	if !ok || sep.kind == genNull {
		return GenVal{}, false
	}
	var b strings.Builder
	n := 0
	for _, arg := range args[1:] {
		if arg.kind == genNull {
			continue
		}
		piece, ok := arg.coerceText()
		if !ok || piece.kind == genNull {
			return GenVal{}, false
		}
		if piece.charset == "binary" {
			return GenVal{}, false
		}
		if n > 0 {
			b.WriteString(sep.text)
		}
		b.WriteString(piece.text)
		n++
	}
	return genTextVal(b.String(), "utf8mb4"), true
}

func evalLength(args []GenVal, chars bool) (GenVal, bool) {
	if len(args) != 1 {
		return GenVal{}, false
	}
	v := args[0]
	if v.kind == genNull {
		return genNullVal(), true
	}
	// BINARY(n) is stored padded with 0x00. The binlog image drops that pad,
	// and both LENGTH and CHAR_LENGTH count the declared width. No width is BINARY(1).
	if v.base == "binary" {
		width := 1
		if v.hasPrec && v.prec > 0 {
			width = v.prec
		}
		return genNumVal(strconv.Itoa(width))
	}
	// LENGTH is the byte count of the stored value in any charset.
	if !chars && v.kind == genText && v.haveRaw && v.decoded {
		return genNumVal(strconv.Itoa(len(v.raw)))
	}
	src, ok := v.coerceText()
	if !ok || src.kind == genNull {
		return GenVal{}, false
	}
	var n int
	switch src.charset {
	case "utf8mb4", "utf8", "ascii", "":
		if chars {
			n = utf8.RuneCountInString(src.text)
		} else {
			n = len(src.text)
		}
	case "latin1", "binary":
		if !src.haveRaw {
			return GenVal{}, false
		}
		n = len(src.raw)
	default:
		return GenVal{}, false
	}
	return genNumVal(strconv.Itoa(n))
}

func (v GenVal) coerceText() (GenVal, bool) {
	if v.kind == genNull {
		return genNullVal(), true
	}
	switch v.base {
	case "enum":
		return v.enumAsText()
	case "set":
		return v.setAsText()
	case "decimal":
		return v.decimalAsText()
	case "float", "double", "timestamp", "div", "bit":
		return GenVal{}, false
	case "time", "datetime":
		return v.temporalAsText()
	case "year":
		return v.yearAsText()
	}
	switch v.kind {
	case genNull:
		return genNullVal(), true
	case genText:
		if !v.decoded {
			return GenVal{}, false
		}
		switch v.charset {
		case "binary", "utf8mb4", "utf8", "ascii", "latin1", "":
			return v, true
		default:
			return GenVal{}, false
		}
	case genNum:
		if v.n == nil || v.approx || !v.n.IsInt() {
			return GenVal{}, false
		}
		return genTextVal(v.n.Num().String(), "ascii"), true
	default:
		return GenVal{}, false
	}
}

// mysqlMaxDivPrecIncrement is the largest div_precision_increment MySQL accepts.
const mysqlMaxDivPrecIncrement = 30

type imageResult int

const (
	imageMatch imageResult = iota
	imageMismatch
	imageUnknown
)

func (v GenVal) enumAsText() (GenVal, bool) {
	if v.kind == genNull {
		return genNullVal(), true
	}
	if !knownTextCharset(v.charset) {
		return GenVal{}, false
	}
	idx, ok := v.exactInt()
	if !ok || idx < 0 || idx > int64(len(v.members)) {
		return GenVal{}, false
	}
	if idx == 0 {
		return genTextVal("", textCharset(v.charset)), true
	}
	return genTextVal(v.members[idx-1], textCharset(v.charset)), true
}

func (v GenVal) setAsText() (GenVal, bool) {
	if v.kind == genNull {
		return genNullVal(), true
	}
	if !knownTextCharset(v.charset) || len(v.members) > 64 {
		return GenVal{}, false
	}
	bits, ok := v.exactUint()
	if !ok {
		return GenVal{}, false
	}
	if len(v.members) < 64 && bits>>uint(len(v.members)) != 0 {
		return GenVal{}, false
	}
	var parts []string
	for i, member := range v.members {
		if bits&(uint64(1)<<uint(i)) != 0 {
			parts = append(parts, member)
		}
	}
	return genTextVal(strings.Join(parts, ","), textCharset(v.charset)), true
}

func (v GenVal) decimalAsText() (GenVal, bool) {
	if v.kind == genNull {
		return genNullVal(), true
	}
	if v.kind != genNum || v.n == nil {
		return GenVal{}, false
	}
	scale := 0
	if v.hasPrec {
		scale = v.scale
	}
	if text, ok := decimalLiteralScale(v.numText, scale); ok {
		return genTextVal(text, "ascii"), true
	}
	return genTextVal(formatRatScale(v.n, scale), "ascii"), true
}

func decimalLiteralScale(text string, scale int) (string, bool) {
	text = strings.TrimSpace(text)
	if text == "" || strings.ContainsAny(text, "eE") {
		return "", false
	}
	body := text
	if strings.HasPrefix(body, "+") || strings.HasPrefix(body, "-") {
		body = body[1:]
	}
	intPart, frac, hasDot := strings.Cut(body, ".")
	if intPart == "" || strings.Contains(intPart, ".") {
		return "", false
	}
	for i := 0; i < len(intPart); i++ {
		if intPart[i] < '0' || intPart[i] > '9' {
			return "", false
		}
	}
	if hasDot {
		if len(frac) != scale {
			return "", false
		}
		for i := 0; i < len(frac); i++ {
			if frac[i] < '0' || frac[i] > '9' {
				return "", false
			}
		}
	} else if scale != 0 {
		return "", false
	}
	if strings.HasPrefix(text, "-") && strings.Trim(body, "0.") == "" {
		return strings.TrimPrefix(text, "-"), true
	}
	return text, true
}

func formatRatScale(r *big.Rat, scale int) string {
	if scale < 0 {
		scale = 0
	}
	abs := new(big.Rat).Abs(r)
	s := abs.FloatString(scale)
	if r.Sign() < 0 {
		return "-" + s
	}
	return s
}

func (v GenVal) temporalAsText() (GenVal, bool) {
	if v.kind == genNull {
		return genNullVal(), true
	}
	if v.kind != genText || !v.decoded {
		return GenVal{}, false
	}
	fsp := 0
	if v.hasPrec {
		fsp = v.prec
	}
	text, ok := padFractional(v.text, fsp)
	if !ok {
		return GenVal{}, false
	}
	return genTextVal(text, "ascii"), true
}

func padFractional(text string, fsp int) (string, bool) {
	if fsp < 0 || fsp > 6 {
		return "", false
	}
	base, frac, has := strings.Cut(text, ".")
	if !has {
		frac = ""
	}
	if fsp == 0 {
		if strings.Trim(frac, "0") != "" {
			return "", false
		}
		return base, true
	}
	if len(frac) > fsp {
		if strings.Trim(frac[fsp:], "0") != "" {
			return "", false
		}
		frac = frac[:fsp]
	}
	if len(frac) < fsp {
		frac += strings.Repeat("0", fsp-len(frac))
	}
	return base + "." + frac, true
}

func (v GenVal) exactInt() (int64, bool) {
	if v.kind != genNum || v.n == nil || !v.n.IsInt() {
		return 0, false
	}
	num := v.n.Num()
	if !num.IsInt64() {
		return 0, false
	}
	return num.Int64(), true
}

func (v GenVal) exactUint() (uint64, bool) {
	if v.kind != genNum || v.n == nil || !v.n.IsInt() || v.n.Sign() < 0 {
		return 0, false
	}
	num := v.n.Num()
	if !num.IsUint64() {
		return 0, false
	}
	return num.Uint64(), true
}

func knownTextCharset(charset string) bool {
	switch charset {
	case "", "utf8", "utf8mb4", "ascii", "latin1", "binary":
		return true
	default:
		return false
	}
}

func textCharset(charset string) string {
	switch charset {
	case "", "utf8", "utf8mb4":
		return "utf8mb4"
	default:
		return charset
	}
}

// intVal is an exact rational. The final comparison rounds half away from
// zero, which is how MySQL assigns that result to an integer column.
// `/` keeps the exact quotient. `DIV` and `%`/`MOD` are integer operations
// and truncate toward zero. A zero divisor is NULL, matching a non-strict
// insert that stored NULL.
type intVal struct {
	null     bool
	n        *big.Rat
	unsigned bool
}

func intValMatches(v intVal, lit string) bool {
	if v.null {
		return lit == "NULL"
	}
	if v.n == nil {
		return false
	}
	want, ok := new(big.Int).SetString(lit, 10)
	return ok && roundRatHalfAway(v.n).Cmp(want) == 0
}

func roundRatHalfAway(r *big.Rat) *big.Int {
	num := r.Num()
	den := r.Denom()
	q := new(big.Int)
	rem := new(big.Int)
	q.QuoRem(num, den, rem)
	twice := new(big.Int).Lsh(new(big.Int).Abs(rem), 1)
	if twice.Cmp(den) >= 0 {
		if num.Sign() >= 0 {
			q.Add(q, big.NewInt(1))
		} else {
			q.Sub(q, big.NewInt(1))
		}
	}
	return q
}

func consumeMulOp(sc *Scan) (string, bool) {
	sc.Skip()
	if sc.I >= len(sc.S) {
		return "", false
	}
	switch sc.S[sc.I] {
	case '*', '/', '%':
		op := string(sc.S[sc.I])
		sc.I++
		return op, true
	}
	if !identStart(sc.S[sc.I]) {
		return "", false
	}
	save := *sc
	word := strings.ToUpper(sc.bare())
	if word == "DIV" || word == "MOD" {
		return word, true
	}
	*sc = save
	return "", false
}

func applyMulOp(left, right intVal, op string) (intVal, bool) {
	if left.null || right.null {
		return intVal{null: true}, true
	}
	switch op {
	case "*":
		unsigned := left.unsigned || right.unsigned
		prod := new(big.Rat).Mul(left.n, right.n)
		if unsigned && (left.n.Sign() < 0 || right.n.Sign() < 0 || !fitsUnsignedBigint(prod)) {
			return intVal{}, false
		}
		if !unsigned && !fitsSignedBigint(prod) {
			return intVal{}, false
		}
		return intVal{n: prod, unsigned: unsigned}, true
	case "/":
		if right.n.Sign() == 0 {
			return intVal{null: true}, true
		}
		return intVal{n: new(big.Rat).Quo(left.n, right.n)}, true
	case "DIV":
		return applyIntDiv(left, right, false)
	case "%", "MOD":
		return applyIntDiv(left, right, true)
	default:
		return intVal{}, false
	}
}

// applyIntDiv evaluates DIV (remainder == false) or %/MOD.
// Both operands must already be integers. A fractional operand cannot be
// checked, because MySQL's decimal DIV is not the same as truncating first.
func applyIntDiv(left, right intVal, remainder bool) (intVal, bool) {
	if left.null || right.null {
		return intVal{null: true}, true
	}
	li, ok1 := ratAsInt(left.n)
	ri, ok2 := ratAsInt(right.n)
	if !ok1 || !ok2 {
		return intVal{}, false
	}
	if ri.Sign() == 0 {
		return intVal{null: true}, true
	}
	if (left.unsigned || right.unsigned) && (li.Sign() < 0 || ri.Sign() < 0) {
		// With an UNSIGNED operand MySQL converts the pair to unsigned
		// BIGINT first; a negative operand is not modelled.
		return intVal{}, false
	}
	var out *big.Int
	if remainder {
		out = new(big.Int).Rem(li, ri)
	} else {
		out = new(big.Int).Quo(li, ri)
		if out.Cmp(maxInt64Big) > 0 || out.Cmp(minInt64Big) < 0 {
			return intVal{}, false
		}
	}
	return intVal{n: new(big.Rat).SetInt(out), unsigned: left.unsigned || right.unsigned}, true
}

func ratAsInt(r *big.Rat) (*big.Int, bool) {
	if r == nil || !r.IsInt() {
		return nil, false
	}
	return new(big.Int).Set(r.Num()), true
}
