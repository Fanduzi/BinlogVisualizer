package mysqlexpr

import (
	"fmt"
	"strings"
	"testing"

	"binlogviz/internal/model"
)

type whereDiffCase struct {
	name             string
	expr             string
	expectServerZero bool
	expectMatch      bool
}

// testDiffWhere checks the ADR 0024 true-only contract against a live MySQL or
// MariaDB server: whenever WhereExpr.Match returns true, the server must also
// evaluate the predicate to 1 (true) on the same row.
func testDiffWhere(t *testing.T, mariaDB bool) {
	t.Helper()
	coll := "utf8mb4_0900_ai_ci"
	if mariaDB {
		coll = "utf8mb4_uca1400_ai_ci"
	}
	setup := fmt.Sprintf(`SET NAMES utf8mb4 COLLATE %s;
SET SESSION time_zone = '+00:00';
CREATE DATABASE IF NOT EXISTS bvdiffexpr;
DROP TABLE IF EXISTS bvdiffexpr.w;
CREATE TABLE bvdiffexpr.w (
  id INT NOT NULL,
  i_u BIGINT UNSIGNED NOT NULL,
  i_s BIGINT NOT NULL,
  price DECIMAL(10,2) NOT NULL,
  v VARCHAR(64) CHARACTER SET utf8mb4 COLLATE %s NOT NULL,
  b VARBINARY(64) NOT NULL,
  d DATETIME(6) NOT NULL,
  dt DATE NOT NULL,
  ts TIMESTAMP(6) NOT NULL,
  tm TIME(6) NOT NULL,
  tm_neg TIME(6) NOT NULL,
  tm_big TIME(6) NOT NULL,
  yr YEAR NOT NULL,
  flags BIT(5) NOT NULL,
  e ENUM('gone', 'stay') CHARACTER SET utf8mb4 COLLATE %s NOT NULL
);
INSERT INTO bvdiffexpr.w VALUES (
  2,
  18446744073709551615,
  9223372036854775807,
  10.50,
  'gone',
  _binary 'gone',
  '2026-10-06 12:30:00',
  '2026-10-06',
  '2026-10-06 12:30:00',
  '10:00:00',
  '-01:00:00',
  '26:00:00',
  2026,
  b'00101',
  'gone'
);`, coll, coll, coll)
	diffMySQLMust(t, setup)

	env := whereEnv(
		[]string{"id", "i_u", "i_s", "price", "v", "b", "d", "dt", "ts", "tm", "tm_neg", "tm_big", "yr", "flags", "e"},
		[]string{
			"2",
			"18446744073709551615",
			"9223372036854775807",
			"10.50",
			"'gone'",
			"X'676F6E65'",
			"'2026-10-06 12:30:00'",
			"'2026-10-06'",
			"'2026-10-06 12:30:00'",
			"'10:00:00'",
			"'-01:00:00'",
			"'26:00:00'",
			"2026",
			"b'00101'",
			"1",
		},
		[]model.FlashCol{
			{Base: "int", HasSign: true},
			{Base: "bigint", HasSign: true, Unsigned: true},
			{Base: "bigint", HasSign: true},
			{Base: "decimal", HasPrec: true, Prec: 10, Scale: 2},
			{Base: "varchar", Charset: "utf8mb4"},
			{Base: "varbinary", Charset: "binary", Binary: true},
			{Base: "datetime", HasFSP: true, FSP: 6},
			{Base: "date"},
			{Base: "timestamp", HasFSP: true, FSP: 6},
			{Base: "time", HasFSP: true, FSP: 6},
			{Base: "time", HasFSP: true, FSP: 6},
			{Base: "time", HasFSP: true, FSP: 6},
			{Base: "year"},
			{Base: "bit"},
			{Base: "enum", Charset: "utf8mb4", Members: []string{"gone", "stay"}},
		},
	)

	cases := []whereDiffCase{
		// The four false-positive reproducers must evaluate to 0 on the server and false locally.
		{name: "repro-div-rounded", expr: "1 / 10000000000 > 0", expectServerZero: true},
		{name: "repro-approx-ubig", expr: "i_u <> 18446744073709551614e0", expectServerZero: true},
		{name: "repro-not-prefix", expr: "NOT CONCAT(id, v)", expectServerZero: true},
		{name: "repro-ai-ci-neq", expr: "v <> 'goné'", expectServerZero: true},
		{name: "repro-datetime-order", expr: "d < '2026-2-01'", expectServerZero: true},
		// Related edge cases that must never produce false positives.
		{name: "prefix-is-not-true", expr: "CONCAT(id, v) IS NOT TRUE", expectServerZero: true},
		{name: "prefix-is-false", expr: "CONCAT(id, v) IS FALSE", expectServerZero: true},
		{name: "enum-ai-ci-neq", expr: "e <> 'goné'", expectServerZero: true},
		{name: "ascii-punct-order", expr: "v < '{'", expectServerZero: true},
		{name: "not-datetime", expr: "NOT d", expectServerZero: true},
		{name: "not-1e-400", expr: "1e-400 IS TRUE", expectServerZero: true},
		{name: "year-two-digit-neq", expr: "yr <> '26'", expectServerZero: true},
		{name: "year-int-two-digit-neq", expr: "yr <> 26", expectServerZero: true},
		{name: "bit-vs-string-neq", expr: "flags <> '5'", expectServerZero: true},
		{name: "bit-lit-vs-string", expr: "b'00101' = '5'", expectServerZero: true},
		{name: "time-short-hour", expr: "tm < '2:00:00'", expectServerZero: true},
		{name: "time-neg-order", expr: "tm_neg < '-10:00:00'", expectServerZero: true},
		{name: "date-short-month", expr: "dt < '2026-2-01'", expectServerZero: true},
		{name: "ts-short-month", expr: "ts < '2026-2-01'", expectServerZero: true},
		{name: "ubig-vs-string", expr: "i_u <> '18446744073709551614'"},
		{name: "div-fifth-digit", expr: "1 / 100000 > 0"},
		{name: "div-third-mul", expr: "(1 / 3) * 3 = 1"},
		// Provably true predicates must match both locally and on the server.
		{name: "exact-div", expr: "6 / 2 = 3", expectMatch: true},
		{name: "exact-dec-div", expr: "price / 2 = 5.25", expectMatch: true},
		{name: "exact-ubig", expr: "i_u = 18446744073709551615", expectMatch: true},
		{name: "exact-float-sci", expr: "id = 2e0", expectMatch: true},
		{name: "datetime-gt", expr: "d > '2026-2-01'", expectMatch: true},
		{name: "datetime-fsp-eq", expr: "d = '2026-10-06 12:30:00.000000'", expectMatch: true},
		{name: "date-lt-datetime", expr: "dt < '2026-10-06 12:30:00'", expectMatch: true},
		{name: "ts-gt", expr: "ts > '2026-2-01'", expectMatch: true},
		{name: "time-gt", expr: "tm > '2:00:00'", expectMatch: true},
		{name: "time-hm-eq", expr: "tm = '10:00'", expectMatch: true},
		{name: "time-neg-gt", expr: "tm_neg > '-10:00:00'", expectMatch: true},
		{name: "time-day-eq", expr: "tm_big = '1 02:00:00'", expectMatch: true},
		{name: "binary-neq", expr: "b <> X'676F6EC3A9'", expectMatch: true},
		{name: "ascii-eq", expr: "v = 'gone'", expectMatch: true},
		{name: "ascii-neq", expr: "v <> 'stay'", expectMatch: true},
		{name: "year-full-neq", expr: "yr <> 2025", expectMatch: true},
		{name: "year-full-eq", expr: "yr = 2026", expectMatch: true},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			w, err := CompileWhere(tc.expr)
			if err != nil {
				t.Fatalf("CompileWhere(%q): %v", tc.expr, err)
			}
			got := w.Match(env)
			q := fmt.Sprintf("SET NAMES utf8mb4 COLLATE %s; SET SESSION time_zone = '+00:00'; SET SESSION div_precision_increment = 4; SELECT IF(%s, 1, 0) FROM bvdiffexpr.w", coll, tc.expr)
			out, err := diffMySQL(q)
			if err != nil {
				if got {
					t.Fatalf("false positive: %q matched locally but server rejected it: %v", tc.expr, err)
				}
				return
			}
			srv := strings.TrimSpace(lastNonEmpty(out))
			if got && srv != "1" {
				t.Fatalf("ADR 0024 false positive for %q: local=true, server=%q", tc.expr, srv)
			}
			if tc.expectServerZero {
				if srv != "0" {
					t.Fatalf("reproducer %q: server=%q, want 0", tc.expr, srv)
				}
				if got {
					t.Fatalf("reproducer %q: local=true, want false", tc.expr)
				}
			}
			if tc.expectMatch {
				if srv != "1" || !got {
					t.Fatalf("expected match for %q: local=%v, server=%q", tc.expr, got, srv)
				}
			}
		})
	}
}
