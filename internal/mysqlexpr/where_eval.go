// Package mysqlexpr: scalar evaluation, truth coercion, and comparison for --where.
package mysqlexpr

import (
	"bytes"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// evalWhere evaluates one scalar expression inside a --where predicate.
// Unlike EvalGenExpr, division never claims an unrounded rational whose value
// depends on div_precision_increment or MySQL vs MariaDB decimal rounding.
func (n *exprNode) evalWhere(env map[string]GenVal) (GenVal, bool) {
	if n.collate {
		return GenVal{}, false
	}
	switch n.kind {
	case exAdd:
		left, ok := n.l.evalWhere(env)
		if !ok {
			return GenVal{}, false
		}
		right, ok := n.r.evalWhere(env)
		if !ok {
			return GenVal{}, false
		}
		return evalWhereAdd(left, right, n.op)
	case exMul:
		left, ok := n.l.evalWhere(env)
		if !ok {
			return GenVal{}, false
		}
		right, ok := n.r.evalWhere(env)
		if !ok {
			return GenVal{}, false
		}
		return evalWhereMul(left, right, n.mulOp)
	case exUnary:
		v, ok := n.x.evalWhere(env)
		if !ok {
			return GenVal{}, false
		}
		return evalWhereUnary(v, n.op)
	case exArrow:
		v, ok := n.x.evalWhere(env)
		if !ok {
			return GenVal{}, false
		}
		return applyJSONArrow(v, n.path, n.unquote)
	case exLit:
		return n.lit.clone(), true
	case exNum:
		return genNumVal(n.num)
	case exNull:
		return genNullVal(), true
	case exBool:
		if n.truth {
			return genNumVal("1")
		}
		return genNumVal("0")
	case exCol:
		v, ok := env[n.name]
		if !ok || v.kind == genBad {
			return GenVal{}, false
		}
		return v, true
	case exCall:
		args := make([]GenVal, 0, len(n.args))
		for _, arg := range n.args {
			v, ok := arg.evalWhere(env)
			if !ok {
				return GenVal{}, false
			}
			args = append(args, v)
		}
		if strings.EqualFold(n.name, "MOD") {
			if len(args) != 2 {
				return GenVal{}, false
			}
			return evalWhereMul(args[0], args[1], "MOD")
		}
		return evalGenCall(n.name, args)
	}
	return GenVal{}, false
}

func evalWhereUnary(v GenVal, op byte) (GenVal, bool) {
	if v.kind == genNull || op == '+' {
		return v, true
	}
	if v.kind != genNum {
		return GenVal{}, false
	}
	if v.approx {
		if v.n == nil {
			return v, true
		}
		return GenVal{kind: genNum, n: new(big.Rat).Neg(v.n), approx: true}, true
	}
	if v.n == nil || v.unsigned {
		return GenVal{}, false
	}
	neg := new(big.Rat).Neg(v.n)
	if !isDecimalWhereNum(v) {
		if !fitsSignedBigint(neg) {
			return GenVal{}, false
		}
		return GenVal{kind: genNum, n: neg}, true
	}
	scale, ok := whereNumScale(v)
	if !ok || scale > mysqlDecMaxScale || decDigits(neg, scale) > mysqlDecMaxPrec {
		return GenVal{}, false
	}
	return GenVal{kind: genNum, n: neg, base: v.base, scale: scale, hasPrec: true}, true
}

func evalWhereAdd(left, right GenVal, op byte) (GenVal, bool) {
	if !whereNumericOrNull(left) || !whereNumericOrNull(right) {
		return GenVal{}, false
	}
	if left.kind == genNull || right.kind == genNull {
		return genNullVal(), true
	}
	if left.approx || right.approx || left.n == nil || right.n == nil {
		return GenVal{}, false
	}
	if !isDecimalWhereNum(left) && !isDecimalWhereNum(right) {
		return applyGenAdd(left, right, op)
	}
	ld, ok1 := whereDecVal(left)
	rd, ok2 := whereDecVal(right)
	if !ok1 || !ok2 {
		return GenVal{}, false
	}
	res, ok := applyDecAdd(ld, rd, op)
	return decToWhereGen(res, ok, "decimal")
}

func evalWhereMul(left, right GenVal, op string) (GenVal, bool) {
	if !whereNumericOrNull(left) || !whereNumericOrNull(right) {
		return GenVal{}, false
	}
	if left.kind == genNull || right.kind == genNull {
		return genNullVal(), true
	}
	if left.approx || right.approx || left.n == nil || right.n == nil {
		return GenVal{}, false
	}
	if op == "/" {
		return evalWhereDiv(left, right)
	}
	if !isDecimalWhereNum(left) && !isDecimalWhereNum(right) {
		li, ok1 := left.asInt()
		ri, ok2 := right.asInt()
		if !ok1 || !ok2 {
			return GenVal{}, false
		}
		next, ok := applyMulOp(li, ri, op)
		if !ok {
			return GenVal{}, false
		}
		if next.null {
			return genNullVal(), true
		}
		return GenVal{kind: genNum, n: next.n, unsigned: next.unsigned}, true
	}
	ld, ok1 := whereDecVal(left)
	rd, ok2 := whereDecVal(right)
	if !ok1 || !ok2 {
		return GenVal{}, false
	}
	switch op {
	case "*":
		res, ok := applyDecMul(ld, rd, "*", decimalEval{inc: mysqlDefaultDivPrecIncrement})
		return decToWhereGen(res, ok, "decimal")
	case "DIV":
		res, ok := decIntOp(ld, rd, false)
		return decToWhereGen(res, ok, "")
	case "%", "MOD":
		res, ok := decIntOp(ld, rd, true)
		return decToWhereGen(res, ok, "decimal")
	default:
		return GenVal{}, false
	}
}

// evalWhereDiv evaluates `/` for --where only when the quotient is exact at
// the dividend's own scale. Any lossy division depends on div_precision_increment
// and MySQL-vs-MariaDB rounding rules and stays unknown (ADR 0024).
func evalWhereDiv(left, right GenVal) (GenVal, bool) {
	if right.n.Sign() == 0 {
		return genNullVal(), true
	}
	if left.n.Sign() == 0 {
		return GenVal{kind: genNum, n: new(big.Rat), base: "div", scale: 0, hasPrec: true}, true
	}
	leftScale, ok1 := whereNumScale(left)
	rightScale, ok2 := whereNumScale(right)
	if !ok1 || !ok2 {
		return GenVal{}, false
	}
	if leftScale > mysqlDecMaxScale || rightScale > mysqlDecMaxScale ||
		decDigits(left.n, leftScale) > mysqlDecMaxPrec || decDigits(right.n, rightScale) > mysqlDecMaxPrec {
		return GenVal{}, false
	}
	q := new(big.Rat).Quo(left.n, right.n)
	if !ratAtScale(q, leftScale) || decDigits(q, leftScale) > mysqlDecMaxPrec {
		return GenVal{}, false
	}
	return GenVal{kind: genNum, n: q, base: "div", scale: leftScale, hasPrec: true}, true
}

func whereNumericOrNull(v GenVal) bool {
	return v.kind == genNull || v.kind == genNum
}

func isDecimalWhereNum(v GenVal) bool {
	if v.base == "decimal" || v.base == "div" {
		return true
	}
	if v.base == "" && (strings.Contains(v.numText, ".") || (v.n != nil && !v.n.IsInt())) {
		return true
	}
	return false
}

func whereNumScale(v GenVal) (int, bool) {
	if v.kind != genNum || v.n == nil || v.approx {
		return 0, false
	}
	switch v.base {
	case "decimal", "div":
		if v.hasPrec {
			return v.scale, v.scale >= 0 && v.scale <= mysqlDecMaxScale
		}
		s, ok := literalDecimalScale(v.numText)
		return s, ok && s <= mysqlDecMaxScale
	case "":
		if s, ok := literalDecimalScale(v.numText); ok {
			return s, s <= mysqlDecMaxScale
		}
		if v.n.IsInt() {
			return 0, true
		}
		return 0, false
	case "tinyint", "smallint", "mediumint", "int", "bigint", "year", "bit":
		if v.n.IsInt() {
			return 0, true
		}
		return 0, false
	default:
		return 0, false
	}
}

func literalDecimalScale(text string) (int, bool) {
	s := trimASCIISpace(text)
	if s == "" || strings.ContainsAny(s, "eE") {
		return 0, false
	}
	if s[0] == '+' || s[0] == '-' {
		s = s[1:]
	}
	intPart, frac, hasDot := strings.Cut(s, ".")
	if (intPart == "" && frac == "") || strings.Contains(frac, ".") {
		return 0, false
	}
	for i := 0; i < len(intPart); i++ {
		if intPart[i] < '0' || intPart[i] > '9' {
			return 0, false
		}
	}
	for i := 0; i < len(frac); i++ {
		if frac[i] < '0' || frac[i] > '9' {
			return 0, false
		}
	}
	if !hasDot {
		return 0, true
	}
	return len(frac), true
}

func whereDecVal(v GenVal) (DecVal, bool) {
	if v.kind == genNull {
		return DecVal{null: true}, true
	}
	if v.kind != genNum || v.n == nil || v.approx {
		return DecVal{}, false
	}
	scale, ok := whereNumScale(v)
	if !ok || !ratAtScale(v.n, scale) {
		return DecVal{}, false
	}
	if v.base == "decimal" || v.base == "div" || strings.Contains(v.numText, ".") || !v.n.IsInt() {
		return DecVal{n: new(big.Rat).Set(v.n), scale: scale, declaredScale: scale}, true
	}
	if v.base == "" {
		if fitsSignedBigint(v.n) {
			return DecVal{n: new(big.Rat).Set(v.n), scale: 0, intKind: true}, true
		}
		if fitsUnsignedBigint(v.n) {
			return DecVal{n: new(big.Rat).Set(v.n), scale: 0, intKind: true, unsigned: true}, true
		}
		return DecVal{n: new(big.Rat).Set(v.n), scale: 0}, true
	}
	intKind := fitsSignedBigint(v.n)
	if v.unsigned {
		intKind = fitsUnsignedBigint(v.n)
	}
	return DecVal{n: new(big.Rat).Set(v.n), scale: 0, intKind: intKind, unsigned: v.unsigned}, true
}

func decToWhereGen(v DecVal, ok bool, base string) (GenVal, bool) {
	if !ok {
		return GenVal{}, false
	}
	if v.null {
		return genNullVal(), true
	}
	if v.mode != decClaim || v.n == nil {
		return GenVal{}, false
	}
	if base == "" {
		return GenVal{kind: genNum, n: v.n, unsigned: v.unsigned}, true
	}
	return GenVal{kind: genNum, n: v.n, base: base, scale: v.scale, hasPrec: true, unsigned: v.unsigned}, true
}

// truthValue is MySQL's boolean coercion of one value: nonzero numbers are
// true, zero numbers are false, strict numeric strings follow MySQL float
// truthiness, and NULL, binary, temporal, and non-strict strings are unknown
// so NOT and IS FALSE never turn a truthy prefix ('2gone') into a match.
func (v GenVal) truthValue() wTruth {
	switch v.kind {
	case genNum:
		if v.n == nil {
			return wUnknown
		}
		if v.approx {
			if _, ok := exactFloat64(v.n); !ok {
				return wUnknown
			}
		}
		return wTruthOf(v.n.Sign() != 0)
	case genText:
		if !v.decoded || v.charset == "binary" || isTemporalBase(v.base) {
			return wUnknown
		}
		r, ok := strictNumText(v.text)
		if !ok {
			return wUnknown
		}
		f, err := strconv.ParseFloat(trimASCIISpace(v.text), 64)
		if err != nil || math.IsInf(f, 0) || math.IsNaN(f) || (f == 0) != (r.Sign() == 0) {
			return wUnknown
		}
		return wTruthOf(r.Sign() != 0)
	default:
		return wUnknown
	}
}

// compareGen orders two values the way a WHERE comparison can claim exactly
// (ADR 0024): ok=false is unknown, never a match. nullSafe is the <=> rule —
// the only operator that decides NULL operands.
func compareGen(l, r GenVal, nullSafe, eqOnly bool) (int, bool) {
	if l.kind == genBad || r.kind == genBad {
		return 0, false
	}
	if l.kind == genNull || r.kind == genNull {
		if !nullSafe {
			return 0, false
		}
		switch {
		case l.kind == genNull && r.kind == genNull:
			return 0, true
		case l.kind == genNull:
			return -1, true
		default:
			return 1, true
		}
	}
	// Temporal columns must never fall through to lexical text ordering.
	if isTemporalBase(l.base) || isTemporalBase(r.base) {
		return compareTemporal(l, r)
	}
	// An ENUM/SET literal is its index or bitmask; against text the member
	// label is what MySQL compares.
	if l.kind == genNum && len(l.members) > 0 && r.kind == genText {
		if lt, ok := l.coerceText(); ok {
			return compareTextClaim(lt, r, eqOnly)
		}
		return 0, false
	}
	if r.kind == genNum && len(r.members) > 0 && l.kind == genText {
		if rt, ok := r.coerceText(); ok {
			sign, ok := compareTextClaim(rt, l, eqOnly)
			return -sign, ok
		}
		return 0, false
	}
	if l.kind == genNum && r.kind == genNum {
		if (l.base == "enum" || l.base == "set") && (r.base == "enum" || r.base == "set") {
			lt, ok1 := l.coerceText()
			rt, ok2 := r.coerceText()
			if !ok1 || !ok2 {
				return 0, false
			}
			return compareTextClaim(lt, rt, eqOnly)
		}
		return compareNumGen(l, r)
	}
	if l.kind == genText && r.kind == genText {
		return compareTextClaim(l, r, eqOnly)
	}
	if l.kind == genNum && r.kind == genText {
		return compareNumText(l, r)
	}
	if l.kind == genText && r.kind == genNum {
		sign, ok := compareNumText(r, l)
		return -sign, ok
	}
	if l.kind == genJSON && r.kind == genJSON {
		if l.j == nil || r.j == nil || !jsonEqual(l.j, r.j) {
			return 0, false
		}
		return 0, true
	}
	return 0, false
}

func compareNumGen(l, r GenVal) (int, bool) {
	if l.n == nil || r.n == nil {
		return 0, false
	}
	if l.base == "year" && r.base != "year" && !isFullMySQLYear(r.n) {
		return 0, false
	}
	if r.base == "year" && l.base != "year" && !isFullMySQLYear(l.n) {
		return 0, false
	}
	if l.approx || r.approx {
		if _, ok := exactFloat64(l.n); !ok {
			return 0, false
		}
		if _, ok := exactFloat64(r.n); !ok {
			return 0, false
		}
	}
	return l.n.Cmp(r.n), true
}

// isFullMySQLYear reports whether r is an integer 0 or 1901..2155, where MySQL
// compares YEAR columns without 1- or 2-digit century expansion (1..99 -> 1970..2069).
func isFullMySQLYear(r *big.Rat) bool {
	if r == nil || !r.IsInt() || !r.Num().IsInt64() {
		return false
	}
	y := r.Num().Int64()
	return y == 0 || (y >= 1901 && y <= 2155)
}

func compareNumText(num, text GenVal) (int, bool) {
	if num.n == nil || num.base == "year" || num.base == "bit" || !text.decoded || text.charset == "binary" {
		return 0, false
	}
	n, ok := strictNumText(text.text)
	if !ok {
		return 0, false
	}
	// MySQL compares number-vs-string operands in IEEE 754 DOUBLE; decline
	// whenever either operand cannot be represented exactly in float64.
	if _, ok := exactFloat64(num.n); !ok {
		return 0, false
	}
	if _, ok := exactFloat64(n); !ok {
		return 0, false
	}
	return num.n.Cmp(n), true
}

// compareTextClaim compares two text values only when the result holds across
// MySQL's binary, case-insensitive, accent-insensitive, and PAD SPACE/NO PAD
// collations. The binlog carries charset metadata without the collation name,
// so any non-ASCII inequality or collation-sensitive ordering is unknown.
func compareTextClaim(l, r GenVal, eqOnly bool) (int, bool) {
	if !l.decoded || !r.decoded {
		return 0, false
	}
	if l.charset == "binary" || r.charset == "binary" {
		if !l.haveRaw || !r.haveRaw {
			return 0, false
		}
		if (l.charset == "latin1" && !isASCIIString(l.text)) || (r.charset == "latin1" && !isASCIIString(r.text)) {
			return 0, false
		}
		return bytes.Compare(l.raw, r.raw), true
	}
	if !knownNonBinaryTextCharset(l.charset) || !knownNonBinaryTextCharset(r.charset) {
		return 0, false
	}
	if l.text == r.text {
		return 0, true
	}
	if !isASCIIString(l.text) || !isASCIIString(r.text) {
		return 0, false
	}
	if hasASCIIControl(l.text) || hasASCIIControl(r.text) {
		return 0, false
	}
	lf, rf := asciiLower(l.text), asciiLower(r.text)
	// Case-insensitive and PAD SPACE collations ignore letter case and
	// trailing spaces while NO PAD and binary collations do not.
	if strings.TrimRight(lf, " ") == strings.TrimRight(rf, " ") {
		return 0, false
	}
	if eqOnly {
		return signOf(strings.Compare(lf, rf)), true
	}
	if !orderSafeASCIIDiff(l.text, r.text) {
		return 0, false
	}
	plain := strings.Compare(l.text, r.text)
	folded := strings.Compare(lf, rf)
	if signOf(plain) != signOf(folded) {
		return 0, false
	}
	return plain, true
}

func knownNonBinaryTextCharset(charset string) bool {
	switch charset {
	case "", "utf8", "utf8mb4", "ascii", "latin1":
		return true
	default:
		return false
	}
}

func isASCIIString(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func hasASCIIControl(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7F {
			return true
		}
	}
	return false
}

func asciiLower(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b.WriteByte(c)
	}
	return b.String()
}

// orderSafeASCIIDiff reports whether the first differing position between two
// printable ASCII strings compares only spaces and alphanumerics. ASCII
// punctuation orders before digits/letters in UCA collations (utf8mb4_0900_ai_ci)
// but after them in binary order, so punctuation divergence is unknown.
func orderSafeASCIIDiff(a, b string) bool {
	n := min(len(a), len(b))
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return isASCIIAlnumOrSpace(a[i]) && isASCIIAlnumOrSpace(b[i])
		}
	}
	if len(a) > n {
		return isASCIIAlnumOrSpace(a[n])
	}
	if len(b) > n {
		return isASCIIAlnumOrSpace(b[n])
	}
	return true
}

func isASCIIAlnumOrSpace(c byte) bool {
	return c == ' ' || (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
}

func exactFloat64(r *big.Rat) (float64, bool) {
	if r == nil {
		return 0, false
	}
	f, exact := r.Float64()
	if !exact || math.IsInf(f, 0) || math.IsNaN(f) {
		return 0, false
	}
	return f, true
}

func signOf(n int) int {
	switch {
	case n < 0:
		return -1
	case n > 0:
		return 1
	default:
		return 0
	}
}

// strictNumText parses a full-string decimal literal — no leading-prefix
// coercion and only ASCII whitespace trimming, matching MySQL's my_strntod.
func strictNumText(text string) (*big.Rat, bool) {
	s := trimASCIISpace(text)
	if len(s) == 0 || len(s) > maxApproxLiteralLen || !numericText(s) {
		return nil, false
	}
	return new(big.Rat).SetString(s)
}

func trimASCIISpace(s string) string {
	start, end := 0, len(s)
	for start < end && isASCIISpace(s[start]) {
		start++
	}
	for end > start && isASCIISpace(s[end-1]) {
		end--
	}
	return s[start:end]
}

func isASCIISpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

func numericText(s string) bool {
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	digits := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
		digits++
	}
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
			digits++
		}
	}
	if digits == 0 {
		return false
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		exp := 0
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
			exp++
		}
		if exp == 0 {
			return false
		}
	}
	return i == len(s)
}
