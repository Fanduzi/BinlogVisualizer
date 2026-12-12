// Package mysqlexpr: the --where row predicate (ADR 0024).
package mysqlexpr

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"binlogviz/internal/model"
)

type whereKind uint8

const (
	wAnd whereKind = iota + 1
	wOr
	wXor
	wNot
	wCmp    // scalar op scalar: op
	wIs     // scalar IS [NOT] NULL/TRUE/FALSE: isOp, neg
	wIn     // scalar [NOT] IN (args): neg
	wScalar // bare scalar truth test
)

// whereNode is one node of a compiled predicate. Nodes are shared between
// evaluations and never modified after compiling.
type whereNode struct {
	kind   whereKind
	l, r   *whereNode
	x      *whereNode
	scalar *exprNode
	rhs    *exprNode
	args   []*exprNode
	op     string // = <=> <> != < <= > >=
	isOp   string // NULL TRUE FALSE
	neg    bool
}

// WhereExpr is a compiled --where predicate. refs holds the column names it
// reads, lower-cased; a row event missing one refuses where_column before
// any row is evaluated.
type WhereExpr struct {
	root *whereNode
	refs map[string]struct{}
}

var errWhereSyntax = errors.New("syntax error")

// CompileWhere parses one --where expression. An error means the predicate
// is malformed or outside the supported subset — a usage error, decided
// before any input is read.
func CompileWhere(expr string) (*WhereExpr, error) {
	root, err := compileWhereBody(expr)
	if err != nil {
		return nil, err
	}
	w := &WhereExpr{root: root, refs: map[string]struct{}{}}
	if err := w.collect(root); err != nil {
		return nil, err
	}
	return w, nil
}

func compileWhereBody(body string) (*whereNode, error) {
	sc := &Scan{S: body}
	n, err := pWhereOr(sc)
	if err != nil {
		return nil, err
	}
	sc.Skip()
	if sc.I != len(sc.S) {
		return nil, errWhereSyntax
	}
	return n, nil
}

// MySQL boolean precedence: NOT below comparisons but above AND, then XOR,
// then OR.
func pWhereOr(sc *Scan) (*whereNode, error) {
	left, err := pWhereXor(sc)
	if err != nil {
		return nil, err
	}
	for sc.WordIs("OR") {
		right, err := pWhereXor(sc)
		if err != nil {
			return nil, err
		}
		left = &whereNode{kind: wOr, l: left, r: right}
	}
	return left, nil
}

func pWhereXor(sc *Scan) (*whereNode, error) {
	left, err := pWhereAnd(sc)
	if err != nil {
		return nil, err
	}
	for sc.WordIs("XOR") {
		right, err := pWhereAnd(sc)
		if err != nil {
			return nil, err
		}
		left = &whereNode{kind: wXor, l: left, r: right}
	}
	return left, nil
}

func pWhereAnd(sc *Scan) (*whereNode, error) {
	left, err := pWhereNot(sc)
	if err != nil {
		return nil, err
	}
	for sc.WordIs("AND") {
		right, err := pWhereNot(sc)
		if err != nil {
			return nil, err
		}
		left = &whereNode{kind: wAnd, l: left, r: right}
	}
	return left, nil
}

func pWhereNot(sc *Scan) (*whereNode, error) {
	sc.Skip()
	if sc.WordIs("NOT") {
		x, err := pWhereNot(sc)
		if err != nil {
			return nil, err
		}
		return &whereNode{kind: wNot, x: x}, nil
	}
	return pWherePred(sc)
}

// pWherePred parses one predicate: a scalar optionally followed by a
// comparator, IS test, or IN list; a bare scalar is a truth test. When the
// scalar grammar fails on a parenthesized boolean group ((a AND b)), the
// whole body inside the parens is compiled as a nested predicate.
func pWherePred(sc *Scan) (*whereNode, error) {
	save := *sc
	if left, ok := pexAdd(sc); ok {
		return pWhereTail(sc, left)
	}
	*sc = save
	if sc.PeekByte() != '(' {
		return nil, errWhereSyntax
	}
	body, ok := sc.ParenBody()
	if !ok {
		return nil, errWhereSyntax
	}
	return compileWhereBody(body)
}

func pWhereTail(sc *Scan, left *exprNode) (*whereNode, error) {
	sc.Skip()
	if sc.WordIs("IS") {
		neg := sc.WordIs("NOT")
		op := strings.ToUpper(sc.Word())
		if op == "UNKNOWN" {
			op = "NULL"
		}
		switch op {
		case "NULL", "TRUE", "FALSE":
			return &whereNode{kind: wIs, scalar: left, isOp: op, neg: neg}, nil
		}
		return nil, errWhereSyntax
	}
	save := *sc
	neg := sc.WordIs("NOT")
	if sc.WordIs("IN") {
		body, ok := sc.ParenBody()
		if !ok {
			return nil, errWhereSyntax
		}
		var args []*exprNode
		for _, part := range SplitComma(body) {
			arg, ok := parseExprText(part)
			if !ok {
				return nil, errWhereSyntax
			}
			args = append(args, arg)
		}
		if len(args) == 0 {
			return nil, errWhereSyntax
		}
		return &whereNode{kind: wIn, scalar: left, args: args, neg: neg}, nil
	}
	*sc = save
	if op, ok := consumeCmpOp(sc); ok {
		rhs, ok := pexAdd(sc)
		if !ok {
			return nil, errWhereSyntax
		}
		return &whereNode{kind: wCmp, scalar: left, op: op, rhs: rhs}, nil
	}
	return &whereNode{kind: wScalar, scalar: left}, nil
}

// consumeCmpOp reads a run of comparison operator characters. Anything
// outside the supported set leaves the cursor alone.
func consumeCmpOp(sc *Scan) (string, bool) {
	sc.Skip()
	start := sc.I
	for sc.I < len(sc.S) && strings.IndexByte("<>=!", sc.S[sc.I]) >= 0 {
		sc.I++
	}
	switch sc.S[start:sc.I] {
	case "=", "<=>", "<>", "!=", "<", "<=", ">", ">=":
		return sc.S[start:sc.I], true
	}
	sc.I = start
	return "", false
}

// whereFunction is the generated-column function whitelist the predicate
// shares (ADR 0024). Anything else is a compile error, not a per-row miss.
func whereFunction(name string) bool {
	switch strings.ToUpper(name) {
	case "UPPER", "LOWER", "CONCAT", "CONCAT_WS",
		"LENGTH", "OCTET_LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH",
		"JSON_EXTRACT", "JSON_UNQUOTE", "MOD":
		return true
	default:
		return false
	}
}

// collect validates the compiled tree and records referenced column names.
func (w *WhereExpr) collect(n *whereNode) error {
	switch n.kind {
	case wAnd, wOr, wXor:
		if err := w.collect(n.l); err != nil {
			return err
		}
		return w.collect(n.r)
	case wNot:
		return w.collect(n.x)
	}
	scalars := append([]*exprNode{n.scalar, n.rhs}, n.args...)
	for _, s := range scalars {
		if err := w.checkScalar(s); err != nil {
			return err
		}
	}
	return nil
}

func (w *WhereExpr) checkScalar(n *exprNode) error {
	if n == nil {
		return nil
	}
	if n.collate {
		return errors.New("COLLATE is not supported in --where")
	}
	switch n.kind {
	case exCol:
		w.refs[n.name] = struct{}{}
	case exCall:
		if n.quoted || !whereFunction(n.name) {
			return fmt.Errorf("function %s is not supported in --where", strings.ToUpper(n.name))
		}
	}
	for _, c := range []*exprNode{n.l, n.r, n.x} {
		if err := w.checkScalar(c); err != nil {
			return err
		}
	}
	for _, a := range n.args {
		if err := w.checkScalar(a); err != nil {
			return err
		}
	}
	return nil
}

// Refs is the sorted, lower-cased column name set the predicate reads.
func (w *WhereExpr) Refs() []string {
	out := make([]string, 0, len(w.refs))
	for name := range w.refs {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// References reports whether the predicate reads this column name.
func (w *WhereExpr) References(name string) bool {
	_, ok := w.refs[strings.ToLower(name)]
	return ok
}

// MissingRef is the first referenced column absent from the row event's
// column set, or "" — the where_column refusal the planner raises (ADR 0024).
func (w *WhereExpr) MissingRef(columns []string) string {
	have := make(map[string]struct{}, len(columns))
	for _, name := range columns {
		have[strings.ToLower(name)] = struct{}{}
	}
	for _, ref := range w.Refs() {
		if _, ok := have[ref]; !ok {
			return ref
		}
	}
	return ""
}

// LiteralCell parses one emitted literal — a FlashRow image cell or an
// EmitLiteral output — and tags it with the column's resolved facts, so enum
// labels, unsigned arithmetic, and charset handling apply to comparisons.
// An unparseable literal is genBad: unverifiable, never a match.
func LiteralCell(lit string, col model.FlashCol) GenVal {
	v, ok := parseLoggedValue(lit)
	if !ok {
		return GenVal{kind: genBad}
	}
	return attachFlashMeta(v, col)
}

// attachFlashMeta is attachColMeta for the row-image column descriptor:
// base type, member list, precision, signedness, and the charset the cell's
// own literal did not already declare.
func attachFlashMeta(v GenVal, col model.FlashCol) GenVal {
	v.base = col.Base
	if len(col.Members) > 0 {
		v.members = append([]string(nil), col.Members...)
	}
	if col.HasPrec {
		v.prec, v.scale, v.hasPrec = col.Prec, col.Scale, true
	} else if col.HasFSP {
		v.prec, v.hasPrec = col.FSP, true
	}
	v.unsigned = col.Unsigned || col.Base == "bit"
	if col.Base == "float" || col.Base == "double" {
		v.approx = true
		if col.Base == "float" {
			v.n = nil
		} else if _, exact := exactFloat64(v.n); !exact {
			v.n = nil
		}
	}
	if col.Binary {
		v.charset = "binary"
	} else if v.charset == "" {
		v.charset = col.Charset
	}
	return v
}

// wTruth is a three-valued predicate result: false, unknown (NULL or
// unverifiable), true. Only wTrue keeps the row.
type wTruth int8

const (
	wFalse   wTruth = -1
	wUnknown wTruth = 0
	wTrue    wTruth = 1
)

// Match evaluates the predicate on one image env. The env holds the
// referenced columns of the image the row's operation matches on (ADR 0024).
func (w *WhereExpr) Match(env map[string]GenVal) bool {
	return w != nil && w.root != nil && w.root.eval(env) == wTrue
}

func (n *whereNode) eval(env map[string]GenVal) wTruth {
	switch n.kind {
	case wAnd:
		l, r := n.l.eval(env), n.r.eval(env)
		if l == wFalse || r == wFalse {
			return wFalse
		}
		if l == wUnknown || r == wUnknown {
			return wUnknown
		}
		return wTrue
	case wOr:
		l, r := n.l.eval(env), n.r.eval(env)
		if l == wTrue || r == wTrue {
			return wTrue
		}
		if l == wUnknown || r == wUnknown {
			return wUnknown
		}
		return wFalse
	case wXor:
		l, r := n.l.eval(env), n.r.eval(env)
		if l == wUnknown || r == wUnknown {
			return wUnknown
		}
		if l == r {
			return wFalse
		}
		return wTrue
	case wNot:
		switch n.x.eval(env) {
		case wTrue:
			return wFalse
		case wFalse:
			return wTrue
		default:
			return wUnknown
		}
	case wCmp:
		return n.evalCmp(env)
	case wIs:
		return n.evalIs(env)
	case wIn:
		return n.evalIn(env)
	default: // wScalar
		v, ok := n.scalar.evalWhere(env)
		if !ok {
			return wUnknown
		}
		return v.truthValue()
	}
}

func (n *whereNode) evalCmp(env map[string]GenVal) wTruth {
	left, ok := n.scalar.evalWhere(env)
	if !ok {
		return wUnknown
	}
	right, ok := n.rhs.evalWhere(env)
	if !ok {
		return wUnknown
	}
	eqOnly := n.op == "=" || n.op == "<=>" || n.op == "<>" || n.op == "!="
	sign, ok := compareGen(left, right, n.op == "<=>", eqOnly)
	if !ok {
		return wUnknown
	}
	switch n.op {
	case "=", "<=>":
		return wTruthOf(sign == 0)
	case "<>", "!=":
		return wTruthOf(sign != 0)
	case "<":
		return wTruthOf(sign < 0)
	case "<=":
		return wTruthOf(sign <= 0)
	case ">":
		return wTruthOf(sign > 0)
	default: // ">="
		return wTruthOf(sign >= 0)
	}
}

func (n *whereNode) evalIs(env map[string]GenVal) wTruth {
	v, ok := n.scalar.evalWhere(env)
	if !ok {
		return wUnknown
	}
	var truth wTruth
	switch n.isOp {
	case "NULL":
		truth = wTruthOf(v.kind == genNull)
	default: // TRUE, FALSE
		if v.kind == genNull {
			// MySQL defines NULL IS TRUE and NULL IS FALSE as 0 (false);
			// NULL IS NOT TRUE and NULL IS NOT FALSE negate that to 1.
			truth = wFalse
		} else {
			tv := v.truthValue()
			if tv == wUnknown {
				return wUnknown
			}
			want := wTrue
			if n.isOp == "FALSE" {
				want = wFalse
			}
			truth = wTruthOf(tv == want)
		}
	}
	if n.neg {
		return truth.negate()
	}
	return truth
}

func (n *whereNode) evalIn(env map[string]GenVal) wTruth {
	base, ok := n.scalar.evalWhere(env)
	if !ok {
		return wUnknown
	}
	unknown := false
	for _, arg := range n.args {
		v, ok := arg.evalWhere(env)
		if !ok {
			unknown = true
			continue
		}
		sign, ok := compareGen(base, v, false, true)
		if !ok {
			unknown = true
			continue
		}
		if sign == 0 {
			return wTruthOf(!n.neg)
		}
	}
	if unknown {
		return wUnknown
	}
	return wTruthOf(n.neg)
}

func wTruthOf(b bool) wTruth {
	if b {
		return wTrue
	}
	return wFalse
}

func (t wTruth) negate() wTruth { return -t }
