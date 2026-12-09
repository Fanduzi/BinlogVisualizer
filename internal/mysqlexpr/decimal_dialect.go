package mysqlexpr

// RoundsDecimalExpressions reports whether MySQL rounds arithmetic results
// to their declared scale before feeding them to another operation or a
// generated column. Item_func_numhybrid::val_decimal gained this in 9.3.
func (d Dialect) RoundsDecimalExpressions() bool {
	return !d.MariaDB && d.VersionID >= 90300
}

type decimalEval struct {
	inc          int
	roundResults bool
}

func (e decimalEval) eval(expr string, env map[string]GenVal) (DecVal, bool) {
	if e.roundResults {
		return evalDecimal(expr, env, e)
	}
	return EvalDecExprInc(expr, env, e.inc)
}

func (e decimalEval) mulScale(left, right DecVal, op string) int {
	switch op {
	case "/":
		return left.declaredScale + e.inc
	case "*":
		return left.declaredScale + right.declaredScale
	case "DIV":
		return 0
	default:
		return max(left.declaredScale, right.declaredScale)
	}
}

func (e decimalEval) finish(v DecVal, ok bool, declaredScale int) (DecVal, bool) {
	if !e.roundResults {
		return decZeroScale(v, ok)
	}
	if !ok || v.null || v.mode == decOmit || v.intKind {
		return v, ok
	}
	declaredScale = min(declaredScale, mysqlDecMaxScale)
	// decimal_div first cuts to its word-aligned width. MySQL 9.3+ then
	// rounds that result, including intermediate quotients, to its SQL scale.
	if v.scale > declaredScale {
		v = placeDec(roundRatToScale(v.n, declaredScale), declaredScale, false)
	}
	v.declaredScale = declaredScale
	return v, ok
}
