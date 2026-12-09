package mysqlexpr

import "testing"

func TestSourceRoundsDecimalExpressions(t *testing.T) {
	for _, tc := range []struct {
		version string
		round   bool
	}{
		{"", false},
		{"8.0.46", false},
		{"8.4.13", false},
		{"9.2.0", false},
		{"9.3.0", true},
		{"9.7.4-log", true},
		{"11.8.10-MariaDB", false},
	} {
		if got := EventDialect(tc.version, "", 0).RoundsDecimalExpressions(); got != tc.round {
			t.Errorf("%q rounds decimal expressions = %v, want %v", tc.version, got, tc.round)
		}
	}
}

func TestMySQL93RoundsIntermediateDecimals(t *testing.T) {
	env := map[string]GenVal{"d": decCol("d", "1.00", 10, 2).val}
	for _, tc := range []struct {
		expr   string
		inc    int
		stored string
	}{
		{"2 / 3", 4, "0.6667000000"},
		{"-2 / 3", 4, "-0.6667000000"},
		{"(2 / 3) * 3", 4, "2.0001000000"},
		{"(1 / 3) / 7", 4, "0.0476142900"},
		{"1 / (2 / 3)", 4, "1.4999000000"},
		{"((d - d) + 1) / (2 / 3)", 4, "1.4999250000"},
		{"(d / 30000000 + 1) / 3", 4, "0.3333333333"},
		{"7 / 4", 0, "1.0000000000"},
	} {
		v, ok := evalDecimal(tc.expr, env, decimalEval{inc: tc.inc, roundResults: true})
		col := SchemaCol{base: "decimal", prec: 40, scale: 10, hasPrec: true}
		if !ok || v.mode != decClaim {
			t.Errorf("%s at increment %d was unverified", tc.expr, tc.inc)
			continue
		}
		if match, confident := matchDecLiteral(v, tc.stored, col); !match || !confident {
			t.Errorf("%s at increment %d evaluated to %s, MySQL stored %s", tc.expr, tc.inc, v.n.FloatString(10), tc.stored)
		}
	}
}
