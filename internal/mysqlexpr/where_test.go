package mysqlexpr

import (
	"testing"

	"binlogviz/internal/model"
)

// whereEnv builds the per-image env the planners build: literal text parsed
// by LiteralCell, tagged with the column's facts. Only the referenced cells
// cost a parse at runtime, but tests may pass every column.
func whereEnv(names []string, lits []string, cols []model.FlashCol) map[string]GenVal {
	env := make(map[string]GenVal, len(names))
	for i, name := range names {
		var col model.FlashCol
		if i < len(cols) {
			col = cols[i]
		}
		env[name] = LiteralCell(lits[i], col)
	}
	return env
}

func intFlashCol() model.FlashCol  { return model.FlashCol{Base: "int", HasSign: true} }
func textFlashCol() model.FlashCol { return model.FlashCol{Base: "varchar", Charset: "utf8mb4"} }

// match compiles the predicate and evaluates it against one image.
func match(t *testing.T, expr string, names []string, lits []string, cols []model.FlashCol) bool {
	t.Helper()
	w, err := CompileWhere(expr)
	if err != nil {
		t.Fatalf("CompileWhere(%q): %v", expr, err)
	}
	return w.Match(whereEnv(names, lits, cols))
}

func TestWhereCompileErrors(t *testing.T) {
	// Compile failures are usage errors decided before any input is read:
	// malformed text and everything outside the documented subset (ADR 0024).
	for _, expr := range []string{
		"", "user_id <", "user_id = ", "(", "user_id <> <> 1",
		"a BETWEEN 1 AND 2", "t.a = 1", "a LIKE 'x%'", "a REGEXP 'x'",
		"a = NOW()", "a = LEFT(b, 1)", "a COLLATE utf8mb4_bin = 'x'",
		"a IN ()", "a = (SELECT 1)", "a IS", "a NOT", "AND a = 1",
		"a = 1 OR", "NOT", "'x' 0x41",
	} {
		if _, err := CompileWhere(expr); err == nil {
			t.Fatalf("CompileWhere(%q) should fail", expr)
		}
	}
}

func TestWhereCompiles(t *testing.T) {
	for _, expr := range []string{
		"user_id < 400", "`user_id` < 400", "a = 1", "a <=> NULL",
		"a <> 'x'", "a != 'x'", "a <= 5", "a >= -5", "a IS NULL", "a IS NOT NULL",
		"a IS TRUE", "a IS NOT FALSE", "a IN (1, 'x', NULL)", "a NOT IN (1)",
		"a = 1 AND b = 2 OR c = 3", "a = 1 XOR b = 2", "NOT a = 1",
		"(a = 1 AND b = 2) OR c = 3", "((a = 1))", "a + 1 < b * 2",
		"UPPER(a) = 'X'", "j->>'$.id' = 7", "a = b'00101'", "n = 1e2", "n < 2.5",
		"a = b", "user_id", "1 = 1", "0 AND a = 1",
	} {
		if _, err := CompileWhere(expr); err != nil {
			t.Fatalf("CompileWhere(%q): %v", expr, err)
		}
	}
}

func TestWhereRefsAndMissing(t *testing.T) {
	w, err := CompileWhere("User_ID < 400 AND `status` IN ('a')")
	if err != nil {
		t.Fatal(err)
	}
	refs := w.Refs()
	if len(refs) != 2 || refs[0] != "status" || refs[1] != "user_id" {
		t.Fatalf("refs: %#v", refs)
	}
	if !w.References("USER_ID") || w.References("missing") {
		t.Fatal("References")
	}
	if got := w.MissingRef([]string{"user_id"}); got != "status" {
		t.Fatalf("MissingRef: %q", got)
	}
	if got := w.MissingRef([]string{"USER_ID", "Status"}); got != "" {
		t.Fatalf("MissingRef case fold: %q", got)
	}
}

func TestWhereNumericComparisons(t *testing.T) {
	names := []string{"user_id"}
	cols := []model.FlashCol{intFlashCol()}
	for _, tc := range []struct {
		expr string
		lit  string
		want bool
	}{
		{"user_id < 400", "399", true},
		{"user_id < 400", "400", false},
		{"user_id < 400", "401", false},
		{"user_id <= 400", "400", true},
		{"user_id = 400", "400", true},
		{"user_id != 400", "400", false},
		{"user_id > 399", "400", true},
		{"user_id >= 400", "399", false},
		{"user_id + 1 = 400", "399", true},
		{"user_id = '400'", "400", true},
		{"user_id = 'abc'", "400", false}, // 'abc' is not a number: unverifiable, never a match
		{"user_id = 4e2", "400", true},
		{"user_id = 4.0e2", "400", true},
		{"user_id < 400.5", "400", true},
		{"user_id < 400", "NULL", false}, // three-valued: NULL is not a match
		{"user_id IS NULL", "NULL", true},
		{"user_id IS NOT NULL", "399", true},
		{"user_id <=> NULL", "NULL", true},
		{"user_id <=> NULL", "399", false},
		{"user_id <=> 399", "399", true},
	} {
		if got := match(t, tc.expr, names, []string{tc.lit}, cols); got != tc.want {
			t.Fatalf("%q on %s: got %v, want %v", tc.expr, tc.lit, got, tc.want)
		}
	}
}

func TestWhereBooleanLayer(t *testing.T) {
	names := []string{"a", "b"}
	cols := []model.FlashCol{intFlashCol(), intFlashCol()}
	for _, tc := range []struct {
		expr string
		lits []string
		want bool
	}{
		{"a = 1 AND b = 2", []string{"1", "2"}, true},
		{"a = 1 AND b = 2", []string{"1", "3"}, false},
		{"a = 1 OR b = 2", []string{"9", "2"}, true},
		{"a = 1 OR b = 2", []string{"9", "9"}, false},
		{"a = 1 XOR b = 2", []string{"1", "9"}, true},
		{"a = 1 XOR b = 2", []string{"1", "2"}, false},
		{"NOT a = 1", []string{"9", "0"}, true},
		{"NOT (a = 1 AND b = 2)", []string{"1", "9"}, true},
		{"(a = 1 AND b = 2) OR b = 9", []string{"9", "9"}, true},
		// Three-valued: NULL AND false is false; NULL OR true is true.
		{"a = 1 AND b = 2", []string{"NULL", "9"}, false},
		{"a = 1 OR b = 2", []string{"NULL", "2"}, true},
		{"a = 1 OR b = 2", []string{"NULL", "9"}, false},
		{"a = 1 XOR b = 2", []string{"NULL", "2"}, false},
		{"NOT a = 1", []string{"NULL", "0"}, false},
		{"a IN (1, 2, 3)", []string{"2", "0"}, true},
		{"a IN (1, 2, 3)", []string{"9", "0"}, false},
		{"a NOT IN (1, 2)", []string{"9", "0"}, true},
		{"a NOT IN (1, 2)", []string{"1", "0"}, false},
		{"a IN (1, NULL)", []string{"9", "0"}, false}, // no hit, NULL member: unknown
		{"a IS TRUE", []string{"5", "0"}, true},
		{"a IS TRUE", []string{"0", "0"}, false},
		{"a IS FALSE", []string{"0", "0"}, true},
		{"a IS TRUE", []string{"NULL", "0"}, false},
		{"a", []string{"3", "0"}, true},
		{"a", []string{"0", "0"}, false},
	} {
		if got := match(t, tc.expr, names, tc.lits, cols); got != tc.want {
			t.Fatalf("%q on %#v: got %v, want %v", tc.expr, tc.lits, got, tc.want)
		}
	}
}

func TestWhereTextClaims(t *testing.T) {
	names := []string{"name"}
	cols := []model.FlashCol{textFlashCol()}
	for _, tc := range []struct {
		expr string
		lit  string
		want bool
	}{
		{"name = 'x'", "'x'", true},
		{"name = 'x'", "'y'", false},
		{"name < 'm'", "'a'", true},
		{"name < 'm'", "'z'", false},
		// Only a letter-case difference: the collation is not in the binlog,
		// so the claim is unverifiable and the row is excluded (ADR 0024).
		{"name = 'X'", "'x'", false},
		{"name != 'X'", "'x'", false},
		// A trailing-space-only difference: PAD SPACE collations say equal,
		// NO PAD says not — unverifiable in either direction.
		{"name = 'x'", "'x '", false},
		{"name != 'x'", "'x '", false},
		{"name = 'abc' AND 1 = 1", "'abc'", true},
		{"UPPER(name) = 'X'", "'x'", true},
		{"name IN ('a', 'b')", "'b'", true},
	} {
		if got := match(t, tc.expr, names, []string{tc.lit}, cols); got != tc.want {
			t.Fatalf("%q on %s: got %v, want %v", tc.expr, tc.lit, got, tc.want)
		}
	}
}

func TestWhereEnumAndBitCells(t *testing.T) {
	// An ENUM cell is its index literal; the label is what MySQL compares.
	enumCol := model.FlashCol{Base: "enum", Members: []string{"a", "b", "c"}}
	names := []string{"status"}
	if !match(t, "status = 'b'", names, []string{"2"}, []model.FlashCol{enumCol}) {
		t.Fatal("enum index 2 should equal label 'b'")
	}
	if match(t, "status = 'z'", names, []string{"2"}, []model.FlashCol{enumCol}) {
		t.Fatal("enum index 2 should not equal 'z'")
	}
	// A BIT cell is the b'..' literal's numeric value.
	bitCol := model.FlashCol{Base: "bit"}
	if !match(t, "flags = 5", []string{"flags"}, []string{"b'00101'"}, []model.FlashCol{bitCol}) {
		t.Fatal("b'00101' should equal 5")
	}
	if !match(t, "flags = b'101'", []string{"flags"}, []string{"b'00101'"}, []model.FlashCol{bitCol}) {
		t.Fatal("b'00101' should equal b'101'")
	}
}

func TestWhereUnverifiableIsNotAMatch(t *testing.T) {
	// A missing env entry, an unparseable literal, and an undecoded text cell
	// are unknown — excluded, never guessed (ADR 0024).
	w, err := CompileWhere("a = 1")
	if err != nil {
		t.Fatal(err)
	}
	if w.Match(map[string]GenVal{}) {
		t.Fatal("empty env should not match")
	}
	if w.Match(map[string]GenVal{"a": {kind: genBad}}) {
		t.Fatal("bad cell should not match")
	}
	if w.Match(map[string]GenVal{"a": {kind: genText, text: "1", decoded: false}}) {
		t.Fatal("undecoded text should not match")
	}
	if w.Match(nil) {
		t.Fatal("nil env should not match")
	}
	var nilW *WhereExpr
	if nilW.Match(nil) {
		t.Fatal("nil predicate should not match")
	}
}

func TestWhereRoundedDivisionAndApproxLiterals(t *testing.T) {
	names := []string{"id", "i", "s", "price"}
	lits := []string{"400", "18446744073709551615", "9223372036854775807", "10.50"}
	cols := []model.FlashCol{
		intFlashCol(),
		{Base: "bigint", HasSign: true, Unsigned: true},
		{Base: "bigint", HasSign: true},
		{Base: "decimal", HasPrec: true, Prec: 10, Scale: 2},
	}
	for _, tc := range []struct {
		expr string
		want bool
	}{
		// Lossy division depends on div_precision_increment / server rounding.
		{"1 / 10000000000 > 0", false},
		{"NOT (1 / 10000000000 > 0)", false},
		{"1 / 10000000000 = 0", false},
		{"1 / 100000 > 0", false},
		{"(1 / 3) * 3 = 1", false},
		{"(1 / 3) * 3 < 1", false},
		{"1 / 3 = 0.3333", false},
		{"1 / 3 > 0.3333", false},
		{"5 / 2 = 2.5", false},
		{"price / 4 = 2.625", false},
		{"CONCAT(6 / 2) = '3.0000'", false},
		// Exact division at dividend scale is identical across versions and increments.
		{"6 / 2 = 3", true},
		{"10 / 2 > 4", true},
		{"price / 2 = 5.25", true},
		{"0 / 7 = 0", true},
		{"1 / 0 IS NULL", true},
		// Scientific-notation literals are approximate DOUBLEs; large integers
		// and decimals that round in float64 stay unknown.
		{"i <> 18446744073709551614e0", false},
		{"i != 18446744073709551614e0", false},
		{"i = 18446744073709551614e0", false},
		{"i > 18446744073709551614e0", false},
		{"i <> 18446744073709551616e0", false},
		{"i NOT IN (18446744073709551614e0)", false},
		{"i <> '18446744073709551614'", false},
		{"s <> '9223372036854775806'", false},
		{"0.1e0 + 0.2e0 = 0.3", false},
		{"0.1e0 + 0.2e0 <> 0.3", false},
		{"1e-400", false},
		{"NOT 1e-400", false},
		{"1e309 IS NOT NULL", false},
		// Exact integer/decimal and float64-exact comparisons stay verifiable.
		{"i = 18446744073709551615", true},
		{"i <> 18446744073709551614", true},
		{"s = 9223372036854775807", true},
		{"id = 4e2", true},
		{"-id = -4e2", true},
		{"price + 0.50 = 11", true},
		{"price * 2 = 21", true},
		{"id > -400.5", true},
	} {
		if got := match(t, tc.expr, names, lits, cols); got != tc.want {
			t.Fatalf("%q: got %v, want %v", tc.expr, got, tc.want)
		}
	}
	// FLOAT/DOUBLE columns are approximate too: inexact comparisons stay unknown.
	if match(t, "f <> 0.1", []string{"f"}, []string{"0.1"}, []model.FlashCol{{Base: "float"}}) {
		t.Fatal("float column should not claim exact inequality")
	}
	if match(t, "d <> 18446744073709551614", []string{"d"}, []string{"18446744073709551615"}, []model.FlashCol{{Base: "double"}}) {
		t.Fatal("double column should not claim exact inequality past 2^53")
	}
}

func TestWhereNotAndTruthCoercion(t *testing.T) {
	names := []string{"id", "v", "zero_s", "num_s", "nbsp_s", "under_s", "d", "j", "n", "flags", "yr"}
	lits := []string{
		"2", "'gone'", "' 0.0 '", "' -2.5 '", "'\u00A01'", "'1e-400'",
		"'2026-10-06 12:30:00'", `CAST('true' AS JSON)`, "NULL", "b'00101'", "2026",
	}
	cols := []model.FlashCol{
		intFlashCol(),
		textFlashCol(),
		textFlashCol(),
		textFlashCol(),
		textFlashCol(),
		textFlashCol(),
		{Base: "datetime", HasFSP: true, FSP: 6},
		{Base: "json"},
		intFlashCol(),
		{Base: "bit"},
		{Base: "year"},
	}
	for _, tc := range []struct {
		expr string
		want bool
	}{
		// Numeric-prefix string '2gone' is truthy in MySQL; NOT and IS FALSE / IS NOT TRUE must stay unknown.
		{"NOT CONCAT(id, v)", false},
		{"CONCAT(id, v)", false},
		{"CONCAT(id, v) IS FALSE", false},
		{"CONCAT(id, v) IS NOT TRUE", false},
		{"CONCAT(id, v) IS TRUE", false},
		{"NOT v", false},
		{"v IS FALSE", false},
		{"v IS NOT TRUE", false},
		// Strict numeric strings behave deterministically.
		{"NOT zero_s", true},
		{"zero_s IS FALSE", true},
		{"num_s", true},
		{"NOT num_s", false},
		// Non-ASCII whitespace and float underflow stay unknown.
		{"nbsp_s", false},
		{"NOT nbsp_s", false},
		{"under_s", false},
		{"NOT under_s", false},
		// Binary hex, temporal, and JSON values never coerce to false.
		{"NOT X'30'", false},
		{"48 <> X'30'", false},
		{"NOT d", false},
		{"d IS NOT TRUE", false},
		{"j IS NOT TRUE", false},
		// NULL retains SQL 3VL semantics for IS [NOT] TRUE/FALSE.
		{"n IS TRUE", false},
		{"n IS FALSE", false},
		{"n IS NOT TRUE", true},
		{"n IS NOT FALSE", true},
		// BIT and YEAR against strings / 2-digit integers use type-specific conversions in MySQL.
		{"flags = '5'", false},
		{"flags <> '5'", false},
		{"yr = '26'", false},
		{"yr <> '26'", false},
		{"yr <> 26", false},
		{"yr = 2026", true},
		{"yr <> 2025", true},
	} {
		if got := match(t, tc.expr, names, lits, cols); got != tc.want {
			t.Fatalf("%q: got %v, want %v", tc.expr, got, tc.want)
		}
	}
}

func TestWhereCollationAndAccentSafety(t *testing.T) {
	names := []string{"v", "accent", "sp", "ctrl", "u", "b"}
	lits := []string{"'gone'", "'goné'", "'x '", "'a\x01'", "'user-1'", "X'676F6E65'"}
	cols := []model.FlashCol{
		textFlashCol(),
		textFlashCol(),
		textFlashCol(),
		textFlashCol(),
		textFlashCol(),
		{Base: "varbinary", Charset: "binary", Binary: true},
	}
	for _, tc := range []struct {
		expr string
		want bool
	}{
		// Accent-insensitive collations equate 'gone' and 'goné'.
		{"v <> 'goné'", false},
		{"v != 'goné'", false},
		{"v = 'goné'", false},
		{"v < 'goné'", false},
		{"v > 'goné'", false},
		{"v NOT IN ('goné', 'other')", false},
		{"NOT (v = 'goné')", false},
		// Identical Unicode text is equal under every collation.
		{"accent = 'goné'", true},
		{"accent <> 'goné'", false},
		// Trailing space + case difference equates under PAD SPACE _ci collations.
		{"sp <> 'X'", false},
		{"sp = 'X'", false},
		// Control characters are primary-ignorable under utf8mb4_0900_ai_ci.
		{"ctrl <> 'a'", false},
		// ASCII punctuation orders differently in UCA vs binary, while equality is invariant.
		{"v < '{'", false},
		{"'9' < '_'", false},
		{"'!' < '_'", false},
		{"v <> '{'", true},
		{"u < 'user-2'", true},
		// Binary charset compares raw bytes directly.
		{"b <> X'676F6EC3A9'", true},
		{"b = X'676F6E65'", true},
		{"b < X'676F6EC3A9'", true},
	} {
		if got := match(t, tc.expr, names, lits, cols); got != tc.want {
			t.Fatalf("%q: got %v, want %v", tc.expr, got, tc.want)
		}
	}
}

func TestWhereTemporalComparisons(t *testing.T) {
	names := []string{"d", "dt", "ts", "ts2", "tm", "tm_neg", "tm_big"}
	lits := []string{
		"'2026-10-06 12:30:00'",
		"'2026-10-06'",
		"'2026-10-06 12:30:00'",
		"'2026-10-07 00:00:00'",
		"'10:00:00'",
		"'-01:00:00'",
		"'26:00:00'",
	}
	cols := []model.FlashCol{
		{Base: "datetime", HasFSP: true, FSP: 6},
		{Base: "date"},
		{Base: "timestamp", HasFSP: true, FSP: 6},
		{Base: "timestamp", HasFSP: true, FSP: 6},
		{Base: "time", HasFSP: true, FSP: 6},
		{Base: "time", HasFSP: true, FSP: 6},
		{Base: "time", HasFSP: true, FSP: 6},
	}
	for _, tc := range []struct {
		expr string
		want bool
	}{
		// DATETIME vs relaxed and ISO string literals.
		{"d < '2026-2-01'", false},
		{"d <= '2026-2-01'", false},
		{"d > '2026-2-01'", true},
		{"d >= '2026-2-01'", true},
		{"NOT (d < '2026-2-01')", true},
		{"d = '2026-10-06 12:30:00.000000'", true},
		{"d = '2026-10-6 12:30:00'", true},
		{"d = '2026-10-06T12:30:00'", true},
		{"d = '2026/10/6 12:30:00'", true},
		{"d < '2026-10-06 12:30:00.1'", true},
		{"d > '2026-10-06 12:29:59.999999'", true},
		// Ambiguous, invalid, timezone-bearing, or over-precision literals stay unknown.
		{"d < 'abc'", false},
		{"d > 'abc'", false},
		{"d <> 'abc'", false},
		{"d = 'abc'", false},
		{"d < '26-02-01'", false},
		{"d < '2026-02-29'", false},
		{"d = '2026-10-06T12:30:00Z'", false},
		{"d = '2026-10-06 12:30:00.0000005'", false},
		{"d = '0000-00-00 00:00:00'", false},
		// DATE vs string literals and DATETIME.
		{"dt < '2026-2-01'", false},
		{"dt > '2026-2-01'", true},
		{"dt = '2026-10-6'", true},
		{"dt = '2026-10-06 00:00:00'", true},
		{"dt < '2026-10-06 12:30:00'", true},
		{"dt < d", true},
		// TIMESTAMP vs UTC string literals and TIMESTAMP peers; cross-type with DATETIME stays unknown.
		{"ts < '2026-2-01'", false},
		{"ts > '2026-2-01'", true},
		{"ts = '2026-10-06 12:30:00.000000'", true},
		{"ts < ts2", true},
		{"ts = d", false},
		// TIME vs relaxed, negative, and day-prefixed literals.
		{"tm < '2:00:00'", false},
		{"tm > '2:00:00'", true},
		{"tm = '10:00'", true},
		{"tm = '10:00:00.000000'", true},
		{"tm < '10:00:00.1'", true},
		{"tm_neg < '-10:00:00'", false},
		{"tm_neg > '-10:00:00'", true},
		{"tm_big = '1 02:00:00'", true},
		{"tm < 'abc'", false},
		{"tm < '20000'", false},
		{"tm = d", false},
	} {
		if got := match(t, tc.expr, names, lits, cols); got != tc.want {
			t.Fatalf("%q: got %v, want %v", tc.expr, got, tc.want)
		}
	}
}
