package analyzer

import (
	"fmt"
	"strings"
	"testing"
)

// fingerprintTokensOnly runs the normalizer without the literal-list shortcut,
// so a test can require the shortcut to change nothing.
func fingerprintTokensOnly(sql string) string {
	var buf [4096]byte
	var frames [256]fpFrame
	p := fpNormalizer{out: buf[:], frames: frames[:]}
	return p.normalize(sql, nil)
}

func TestFingerprintLiteralListShortcutMatchesTokenizer(t *testing.T) {
	var manyValues strings.Builder
	manyValues.WriteString("INSERT INTO t (id, name, note) VALUES ")
	for i := range 300 {
		if i > 0 {
			manyValues.WriteString(", ")
		}
		fmt.Fprintf(&manyValues, "(%d, 'n%d', NULL)", i, i)
	}
	manyValues.WriteString(" ON DUPLICATE KEY UPDATE name = VALUES(name), note = 'x'")

	var manyIN strings.Builder
	manyIN.WriteString("SELECT * FROM t WHERE id IN (")
	for i := range 1000 {
		if i > 0 {
			manyIN.WriteString(",")
		}
		fmt.Fprintf(&manyIN, "%d", i)
	}
	manyIN.WriteString(") AND name = 'x'")

	cases := []string{
		"INSERT INTO t (a,b) VALUES (1,'x'),(2,'y'),(3,NULL)",
		"INSERT INTO t VALUES (1), (2), (3)",
		"INSERT INTO t VALUES ('it''s', \"a\\\"b\", 'c\\\\d')",
		"INSERT INTO t VALUES (0x1f, .5, 1e3, -2, +3, x'ff', b'01', n'z')",
		"INSERT INTO t VALUES (1 /* c */, 2), (3, -- tail\n 4), (# hash\n 5, 6)",
		"INSERT INTO `t` (`a b`) VALUES (:name, %s, ?)",
		"INSERT INTO t VALUES (TRUE), (FALSE), (nullify), (NULL)",
		"INSERT INTO t VALUES (DEFAULT)",
		"INSERT INTO t VALUES (now())",
		"INSERT INTO t VALUES ()",
		"INSERT INTO t VALUES (1), (2) SELECT * FROM u WHERE x IN (1, 2)",
		"SELECT * FROM t WHERE id IN (SELECT id FROM u)",
		"SELECT * FROM t WHERE id IN (1, 2, 3) AND (a + 1) > 2",
		"SELECT count(1), max(2) FROM t",
		"SELECT * FROM t WHERE (id = 5)",
		"SELECT (1)",
		"SELECT * FROM t WHERE id IN (1, 2",
		"SELECT * FROM t WHERE id IN (1, 'unterminated)",
		"INSERT INTO t VALUES (1), (2), /* unterminated",
		"\n\nINSERT INTO t VALUES\n(1,\n2\n),\n(3,4)",
		"INSERT INTO t VALUES (1) /* ,)( */ , # )\n ((2), (3, 'a,(')), (4) ON DUPLICATE KEY UPDATE v = 5",
		`INSERT INTO t VALUES (1), ("x\\\"(,)"), ('it''s)'), (x'2a'), (.5e-2, :p, %s, ?)`,
		"INSERT INTO t VALUES (1), (-- nested\n (0b10, NULL)), (1foo), (2)",
		"INSERT INTO t VALUES (1), ((), 2), (3); INSERT INTO u VALUES (4), (5)",
		"INSERT INTO t VALUES (1); , (2), (3), /* unclosed",
		"INSERT INTO t VALUES (1), ((2), (3 + f(4))), (5), (6) returning id",
		"INSERT INTO t VALUES (1), ((2)), (((3)), 4), ((5), ",
		"INSERT INTO t VALUES (1), (2), (1 / 3), (4), (5)",
		"SELECT f((1), (2), x), g((3), (4)), ((5), (6), z)",
		"INSERT INTO t VALUES (1), " + strings.Repeat("(", 32) + "(2), x" + strings.Repeat(")", 32),
		manyValues.String(),
		manyIN.String(),
	}
	for _, sql := range cases {
		t.Run(fmt.Sprintf("%.40q", sql), func(t *testing.T) {
			want := fingerprintTokensOnly(sql)
			if got := FingerprintSQL(sql); got != want {
				t.Fatalf("shortcut changed the fingerprint\n sql:  %q\n full: %q\n fast: %q", sql, want, got)
			}
		})
	}
}

func FuzzFingerprintLiteralTupleParity(f *testing.F) {
	for _, seed := range []string{"(2), (3)", "((1), 2), ((3),())", "#(\n (x'ff')", "(1), (2;3), (4)", "(1, `,`, 2)", "(1), ('\\\\')"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, tail string) {
		sql := "INSERT INTO t VALUES (1), " + tail
		if got, want := FingerprintSQL(sql), fingerprintTokensOnly(sql); got != want {
			t.Fatalf("%q: got %q, want %q", sql, got, want)
		}
	})
}

func TestFingerprintLiteralListShortcutFoldsRepeatedTuples(t *testing.T) {
	sql := "INSERT INTO t (a) VALUES (1),(2),(3),(4)"
	if got, want := FingerprintSQL(sql), FingerprintSQL("INSERT INTO t (a) VALUES (1)"); got != want {
		t.Fatalf("multi-row values %q, single row %q", got, want)
	}
}
