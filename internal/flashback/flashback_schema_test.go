package flashback_test

import (
	"strings"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/flashback"
	"binlogviz/internal/model"
)

func TestSchemaFileRefusesMismatches(t *testing.T) {
	const base = "USE `shop`;\nCREATE TABLE `t` (\n  `id` int NOT NULL,\n  `a` int DEFAULT NULL,\n  `c` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"
	row := func(names, before []string, cols []model.FlashCol) model.FlashRow {
		return model.FlashRow{
			Schema: "shop", Table: "t", Op: "DELETE",
			Columns: names, Cols: cols, Before: before, PK: []int{0},
		}
	}
	ints := intCols(3)
	cases := []struct {
		name   string
		schema string
		flash  model.FlashRow
		want   []string
	}{
		{
			name:   "extra",
			schema: strings.Replace(base, "  `c` int DEFAULT NULL,\n", "  `c` int DEFAULT NULL,\n  `d` int DEFAULT NULL,\n", 1),
			flash:  row([]string{"id", "a", "c"}, []string{"1", "10", "99"}, ints),
			want:   []string{"shop.t", "extra d"},
		},
		{
			name:   "missing",
			schema: strings.Replace(base, "  `c` int DEFAULT NULL,\n", "", 1),
			flash:  row([]string{"id", "a", "c"}, []string{"1", "10", "99"}, ints),
			want:   []string{"shop.t", "missing c"},
		},
		{
			name:   "reordered",
			schema: strings.Replace(base, "  `a` int DEFAULT NULL,\n  `c` int DEFAULT NULL,\n", "  `c` int DEFAULT NULL,\n  `a` int DEFAULT NULL,\n", 1),
			flash:  row([]string{"id", "a", "c"}, []string{"1", "10", "99"}, ints),
			want:   []string{"shop.t", "reordered", "c, a", "a, c"},
		},
		{
			name:   "renamed",
			schema: strings.Replace(base, "`c`", "`d`", 1),
			flash:  row([]string{"id", "a", "c"}, []string{"1", "10", "99"}, ints),
			want:   []string{"shop.t", "extra d", "missing c"},
		},
		{
			name:   "type",
			schema: strings.Replace(base, "  `c` int DEFAULT NULL,\n", "  `c` bigint DEFAULT NULL,\n", 1),
			flash:  row([]string{"id", "a", "c"}, []string{"1", "10", "99"}, ints),
			want:   []string{"shop.t", "c is bigint", "int"},
		},
		{
			name:   "unsigned",
			schema: strings.Replace(base, "  `c` int DEFAULT NULL,\n", "  `c` int unsigned DEFAULT NULL,\n", 1),
			flash:  row([]string{"id", "a", "c"}, []string{"1", "10", "99"}, ints),
			want:   []string{"shop.t", "c is unsigned", "signed"},
		},
		{
			name:   "charset",
			schema: "USE `shop`;\nCREATE TABLE `t` (`id` int NOT NULL, `note` varchar(32) CHARACTER SET utf8mb4, PRIMARY KEY (`id`));\n",
			flash: row([]string{"id", "note"}, []string{"1", "'a'"}, []model.FlashCol{
				{Base: "int", HasSign: true},
				{Base: "varchar", Charset: "latin1"},
			}),
			want: []string{"shop.t", "note is utf8mb4", "latin1"},
		},
		{
			name:   "enum members",
			schema: "USE `shop`;\nCREATE TABLE `t` (`id` int NOT NULL, `e` enum('red','blue'), PRIMARY KEY (`id`));\n",
			flash: row([]string{"id", "e"}, []string{"1", "1"}, []model.FlashCol{
				{Base: "int", HasSign: true},
				{Base: "enum", Members: []string{"red", "green"}},
			}),
			want: []string{"shop.t", "e is"},
		},
		{
			name:   "decimal",
			schema: "USE `shop`;\nCREATE TABLE `t` (`id` int NOT NULL, `price` decimal(10,2), PRIMARY KEY (`id`));\n",
			flash: row([]string{"id", "price"}, []string{"1", "1.00"}, []model.FlashCol{
				{Base: "int", HasSign: true},
				{Base: "decimal", HasPrec: true, Prec: 18, Scale: 4},
			}),
			want: []string{"shop.t", "price is decimal(10,2)", "decimal(18,4)"},
		},
		{
			name:   "fsp",
			schema: "USE `shop`;\nCREATE TABLE `t` (`id` int NOT NULL, `ts` datetime(3), PRIMARY KEY (`id`));\n",
			flash: row([]string{"id", "ts"}, []string{"1", "'2026-10-07 00:00:00.000000'"}, []model.FlashCol{
				{Base: "int", HasSign: true},
				{Base: "datetime", HasFSP: true, FSP: 6},
			}),
			want: []string{"shop.t", "ts is datetime(3)", "datetime(6)"},
		},
		{
			name:   "generated values differ",
			schema: strings.Replace(base, "  `c` int DEFAULT NULL,\n", "  `c` int GENERATED ALWAYS AS ((`a` + 1)) STORED,\n", 1),
			flash:  row([]string{"id", "a", "c"}, []string{"1", "10", "99"}, ints),
			want:   []string{"shop.t", "does not match", "c is generated", "a` + 1", "example", "--include-table", "incident time"},
		},
		{
			name:   "division truncated",
			schema: strings.Replace(base, "  `c` int DEFAULT NULL,\n", "  `c` int GENERATED ALWAYS AS ((`a` / 2)) STORED,\n", 1),
			flash:  row([]string{"id", "a", "c"}, []string{"1", "5", "2"}, ints),
			want:   []string{"shop.t", "does not match", "c is generated", "/ 2", "--include-table"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sql, err := flashSchemaSQL(t, tc.schema, "", tc.flash)
			if err == nil || sql != "" {
				t.Fatalf("sql %q err %v", sql, err)
			}
			if strings.Contains(err.Error(), "cannot verify") {
				t.Fatalf("mismatch was reported as unverifiable: %v", err)
			}
			for _, want := range append(tc.want, "does not match", "--include-table", "incident time", "ALTER") {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %v, missing %q", err, want)
				}
			}
		})
	}
}

func TestSchemaFileVerifiesJSONAndUpper(t *testing.T) {
	const schema = "USE `p160`;\nCREATE TABLE `gen` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `j` json DEFAULT NULL,\n" +
		"  `jv` varchar(20) GENERATED ALWAYS AS (j->>'$.k') VIRTUAL,\n" +
		"  PRIMARY KEY (`id`)\n);\n" +
		"CREATE TABLE `gen_nopk` (\n" +
		"  `a` int DEFAULT NULL,\n" +
		"  `v` varchar(10) GENERATED ALWAYS AS (UPPER(`a`)) VIRTUAL\n);\n" +
		"CREATE TABLE `names` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `first` varchar(40) DEFAULT NULL,\n" +
		"  `last` varchar(40) DEFAULT NULL,\n" +
		"  `full_name` varchar(80) GENERATED ALWAYS AS (concat(`first`,_utf8mb4' ',`last`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n" +
		"CREATE TABLE `j2` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `j` json DEFAULT NULL,\n" +
		"  `jv` varchar(20) GENERATED ALWAYS AS (json_unquote(json_extract(`j`,_utf8mb4'$.k'))) VIRTUAL,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	rows := []model.FlashRow{
		{
			Schema: "p160", Table: "gen", Op: "DELETE",
			Columns: []string{"id", "j", "jv"},
			Cols: []model.FlashCol{
				{Base: "int", HasSign: true},
				{Base: "json"},
				{Base: "varchar", Charset: "utf8mb4"},
			},
			Before: []string{"1", "CAST('{\"k\":\"ab\"}' AS JSON)", "'ab'"},
			PK:     []int{0},
		},
		{
			Schema: "p160", Table: "gen", Op: "DELETE",
			Columns: []string{"id", "j", "jv"},
			Cols: []model.FlashCol{
				{Base: "int", HasSign: true},
				{Base: "json"},
				{Base: "varchar", Charset: "utf8mb4"},
			},
			Before: []string{"2", "CAST('{\"k\":\"cd\"}' AS JSON)", "'cd'"},
			PK:     []int{0},
		},
		{
			Schema: "p160", Table: "gen_nopk", Op: "DELETE", NoPK: true,
			Columns: []string{"a", "v"},
			Cols: []model.FlashCol{
				{Base: "int", HasSign: true},
				{Base: "varchar"},
			},
			Before: []string{"1", "'1'"},
		},
		{
			Schema: "p160", Table: "names", Op: "DELETE",
			Columns: []string{"id", "first", "last", "full_name"},
			Cols: []model.FlashCol{
				{Base: "int", HasSign: true},
				{Base: "varchar", Charset: "utf8mb4"},
				{Base: "varchar", Charset: "utf8mb4"},
				{Base: "varchar", Charset: "utf8mb4"},
			},
			Before: []string{"1", "'Ada'", "'Lovelace'", "'Ada Lovelace'"},
			PK:     []int{0},
		},
		{
			Schema: "p160", Table: "names", Op: "DELETE",
			Columns: []string{"id", "first", "last", "full_name"},
			Cols: []model.FlashCol{
				{Base: "int", HasSign: true},
				{Base: "varchar", Charset: "utf8mb4"},
				{Base: "varchar", Charset: "utf8mb4"},
				{Base: "varchar", Charset: "utf8mb4"},
			},
			Before: []string{"2", "'Grace'", "NULL", "NULL"},
			PK:     []int{0},
		},
		{
			Schema: "p160", Table: "j2", Op: "DELETE",
			Columns: []string{"id", "j", "jv"},
			Cols: []model.FlashCol{
				{Base: "int", HasSign: true},
				{Base: "json"},
				{Base: "varchar", Charset: "utf8mb4"},
			},
			Before: []string{"1", "JSON_OBJECT('k', 'ab')", "'ab'"},
			PK:     []int{0},
		},
	}
	sql, warnings, err := flashSchemaResult(t, schema, "", rows...)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sql, "`jv`") || strings.Contains(sql, "`v`") || strings.Contains(sql, "`full_name`") || !scriptHas(sql, "INSERT INTO `p160`.`gen` (`id`, `j`)") || !scriptHas(sql, "SELECT 2, 'Grace', NULL FROM DUAL WHERE ") {
		t.Fatalf("sql:\n%s", sql)
	}
	if len(warnings) != 0 {
		t.Fatalf("verifiable expressions should not warn: %#v", warnings)
	}
}

func TestSchemaFileIntegerGeneratedOps(t *testing.T) {
	const schema = "USE `p164`;\nCREATE TABLE `ar` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `a` int DEFAULT NULL,\n" +
		"  `b` int DEFAULT NULL,\n" +
		"  `s1` int GENERATED ALWAYS AS (((`a` + `b`) * 3) - 1) STORED,\n" +
		"  `s2` int GENERATED ALWAYS AS ((`a` / 2)) STORED,\n" +
		"  `s3` bigint GENERATED ALWAYS AS ((-(`a`) * `b`)) VIRTUAL,\n" +
		"  `s4` int GENERATED ALWAYS AS ((`a` DIV 2)) VIRTUAL,\n" +
		"  `s5` int GENERATED ALWAYS AS ((`a` % 2)) VIRTUAL,\n" +
		"  `s6` int GENERATED ALWAYS AS (MOD(`a`, 2)) VIRTUAL,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	cols := []model.FlashCol{
		{Base: "int", HasSign: true},
		{Base: "int", HasSign: true},
		{Base: "int", HasSign: true},
		{Base: "int", HasSign: true},
		{Base: "int", HasSign: true},
		{Base: "bigint", HasSign: true},
		{Base: "int", HasSign: true},
		{Base: "int", HasSign: true},
		{Base: "int", HasSign: true},
	}
	names := []string{"id", "a", "b", "s1", "s2", "s3", "s4", "s5", "s6"}
	row := func(before []string) model.FlashRow {
		return model.FlashRow{
			Schema: "p164", Table: "ar", Op: "DELETE",
			Columns: names, Cols: cols, Before: before, PK: []int{0},
		}
	}
	sql, warnings, err := flashSchemaResult(t, schema, "",
		row([]string{"1", "5", "7", "35", "3", "-35", "2", "1", "1"}),
		row([]string{"2", "-5", "NULL", "NULL", "-3", "NULL", "-2", "-1", "-1"}),
		row([]string{"3", "4", "0", "11", "2", "0", "2", "0", "0"}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sql, "`s1`") || strings.Contains(sql, "`s2`") || strings.Contains(sql, "`s4`") || !strings.Contains(sql, "SELECT 2, -5, NULL FROM DUAL WHERE ") {
		t.Fatalf("sql:\n%s", sql)
	}
	if len(warnings) != 0 {
		t.Fatalf("integer expressions should be checked, warnings: %#v", warnings)
	}

	bad, err := flashSchemaSQL(t, schema, "", row([]string{"1", "5", "7", "35", "2", "-35", "3", "1", "1"}))
	if err == nil || bad != "" || !strings.Contains(err.Error(), "does not match") || !strings.Contains(err.Error(), "s2") {
		t.Fatalf("sql %q err %v", bad, err)
	}
}

func TestSchemaFileRefusesGeneratedContradiction(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `x` varchar(20) DEFAULT NULL,\n" +
		"  `c` varchar(20) GENERATED ALWAYS AS (UPPER(`x`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	cols := []model.FlashCol{
		{Base: "int", HasSign: true},
		{Base: "varchar", Charset: "utf8mb4"},
		{Base: "varchar", Charset: "utf8mb4"},
	}
	row := model.FlashRow{
		Schema: "shop", Table: "t", Op: "UPDATE",
		Columns: []string{"id", "x", "c"}, Cols: cols,
		Before: []string{"1", "'abc'", "'manual-1'"},
		After:  []string{"1", "'abc'", "'oops'"},
		PK:     []int{0},
	}
	sql, _, err := flashSchemaResult(t, schema, "", row)
	if err == nil || sql != "" {
		t.Fatalf("sql %q err %v", sql, err)
	}
	for _, want := range []string{"shop.t", "c is generated", "UPPER", "manual-1", "does not match", "--include-table"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %v, missing %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "cannot verify") || strings.Contains(err.Error(), "--allow-unverified-generated") {
		t.Fatalf("contradiction looked unverified: %v", err)
	}
}

func TestSchemaFileAsciiExampleIsText(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `code` varchar(20) CHARACTER SET ascii DEFAULT NULL,\n" +
		"  `c` varchar(20) CHARACTER SET ascii GENERATED ALWAYS AS (upper(`code`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	row := model.FlashRow{
		Schema: "shop", Table: "t", Op: "DELETE",
		Columns: []string{"id", "code", "c"},
		Cols: []model.FlashCol{
			{Base: "int", HasSign: true},
			{Base: "varchar", Charset: "ascii"},
			{Base: "varchar", Charset: "ascii"},
		},
		Before: []string{"1", "_ascii 0x6162", "_ascii 0x6E6F74652D31"},
		PK:     []int{0},
	}
	sql, _, err := flashSchemaResult(t, schema, "", row)
	if err == nil || sql != "" {
		t.Fatalf("sql %q err %v", sql, err)
	}
	if !strings.Contains(err.Error(), "note-1") || !strings.Contains(err.Error(), "code='ab'") || strings.Contains(err.Error(), "0x6E6F74652D31") {
		t.Fatalf("example stayed hex: %v", err)
	}
}

func TestSchemaFileEnumSetExampleUsesLabels(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `e` enum('a','b') CHARACTER SET utf8mb4,\n" +
		"  `s` set('x','y') CHARACTER SET utf8mb4,\n" +
		"  `c` varchar(20) CHARACTER SET utf8mb4 GENERATED ALWAYS AS (upper(`e`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	row := model.FlashRow{
		Schema: "shop", Table: "t", Op: "DELETE",
		Columns: []string{"id", "e", "s", "c"},
		Cols: []model.FlashCol{
			{Base: "int", HasSign: true},
			{Base: "enum", Members: []string{"a", "b"}, Charset: "utf8mb4"},
			{Base: "set", Members: []string{"x", "y"}, Charset: "utf8mb4"},
			{Base: "varchar", Charset: "utf8mb4"},
		},
		Before: []string{"1", "1", "3", "'no'"},
		PK:     []int{0},
	}
	sql, _, err := flashSchemaResult(t, schema, "", row)
	if err == nil || sql != "" {
		t.Fatalf("sql %q err %v", sql, err)
	}
	if !strings.Contains(err.Error(), "e='a'") || !strings.Contains(err.Error(), "s='x,y'") {
		t.Fatalf("example kept indexes: %v", err)
	}
}

func TestSchemaFileRefusesDependencyClash(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `x` varchar(20) DEFAULT NULL,\n" +
		"  `c` varchar(40) GENERATED ALWAYS AS (MD5(`x`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	cols := []model.FlashCol{
		{Base: "int", HasSign: true},
		{Base: "varchar", Charset: "utf8mb4"},
		{Base: "varchar", Charset: "utf8mb4"},
	}
	update := model.FlashRow{
		Schema: "shop", Table: "t", Op: "UPDATE",
		Columns: []string{"id", "x", "c"}, Cols: cols,
		Before: []string{"1", "'abc'", "'manual-1'"},
		After:  []string{"1", "'abc'", "'oops'"},
		PK:     []int{0},
	}
	insert := model.FlashRow{
		Schema: "shop", Table: "t", Op: "INSERT",
		Columns: []string{"id", "x", "c"}, Cols: cols,
		After: []string{"1", "'abc'", "'one'"},
		PK:    []int{0},
	}
	deleted := model.FlashRow{
		Schema: "shop", Table: "t", Op: "DELETE",
		Columns: []string{"id", "x", "c"}, Cols: cols,
		Before: []string{"2", "'abc'", "'two'"},
		PK:     []int{0},
	}
	for _, rows := range [][]model.FlashRow{{update}, {insert, deleted}} {
		sql, _, err := flashSchemaResult(t, schema, "", rows...)
		if err == nil || sql != "" {
			t.Fatalf("sql %q err %v", sql, err)
		}
		for _, want := range []string{"shop.t", "c is generated", "MD5", "does not match"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error %v, missing %q", err, want)
			}
		}
	}
}

func TestSchemaFileReportsEveryContradiction(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `x` varchar(20) DEFAULT NULL,\n" +
		"  `c` varchar(20) GENERATED ALWAYS AS (UPPER(`x`)) STORED,\n" +
		"  `d` varchar(20) GENERATED ALWAYS AS (UPPER(`x`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n" +
		"CREATE TABLE `u` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `x` varchar(20) DEFAULT NULL,\n" +
		"  `c` varchar(20) GENERATED ALWAYS AS (UPPER(`x`)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	cols := []model.FlashCol{
		{Base: "int", HasSign: true},
		{Base: "varchar", Charset: "utf8mb4"},
		{Base: "varchar", Charset: "utf8mb4"},
		{Base: "varchar", Charset: "utf8mb4"},
	}
	ucols := cols[:3]
	one := model.FlashRow{
		Schema: "shop", Table: "t", Op: "UPDATE",
		Columns: []string{"id", "x", "c", "d"}, Cols: cols,
		Before: []string{"1", "'ab'", "'no'", "'no'"},
		After:  []string{"1", "'ab'", "'NO'", "'NO'"},
		PK:     []int{0},
	}
	two := model.FlashRow{
		Schema: "shop", Table: "u", Op: "UPDATE",
		Columns: []string{"id", "x", "c"}, Cols: ucols,
		Before: []string{"1", "'ab'", "'zz'"},
		After:  []string{"1", "'ab'", "'zz'"},
		PK:     []int{0},
	}
	sql, _, err := flashSchemaResult(t, schema, "", one, two)
	if err == nil || sql != "" {
		t.Fatalf("sql %q err %v", sql, err)
	}
	if strings.Count(err.Error(), "Error:") != 0 {
		t.Fatalf("contradiction text contains Error:: %v", err)
	}
	for _, want := range []string{"shop.t", "shop.u", "c is generated", "d is generated"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %v, missing %q", err, want)
		}
	}
}

func TestEscapedQuoteGeneratedExpr(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `s` varchar(20) DEFAULT NULL,\n" +
		"  `g` varchar(40) GENERATED ALWAYS AS (concat(`s`,_utf8mb4'it\\'s',_utf8mb4'\\\\t')) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	row := model.FlashRow{
		Schema: "shop", Table: "t", Op: "DELETE",
		Columns: []string{"id", "s", "g"},
		Cols: []model.FlashCol{
			{Base: "int", HasSign: true},
			{Base: "varchar", Charset: "utf8mb4"},
			{Base: "varchar", Charset: "utf8mb4"},
		},
		Before: []string{"1", "'a'", `'ait\'s\\t'`},
		PK:     []int{0},
	}
	sql, warnings, err := flashSchemaResult(t, schema, "", row)
	if err != nil {
		t.Fatal(err)
	}
	if len(warnings) != 0 || strings.Contains(sql, "`g`") && strings.Contains(sql, "VALUES") && strings.Contains(sql, "`g`,") {
		t.Fatalf("warnings %#v sql:\n%s", warnings, sql)
	}
	if !scriptHas(sql, "INSERT INTO `shop`.`t` (`id`, `s`) SELECT 1, 'a' FROM DUAL WHERE CASE WHEN @binlogviz_ok <=> '") {
		t.Fatalf("sql:\n%s", sql)
	}
	if !strings.Contains(sql, "'shop.t.g'") {
		t.Fatalf("guard missing shop.t.g:\n%s", sql)
	}
}

func TestSchemaFileUnverifiedGeneratedWarns(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `t` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `x` varchar(20) DEFAULT NULL,\n" +
		"  `c` varchar(40) GENERATED ALWAYS AS (MD5(`x`)) STORED,\n" +
		"  `note` varchar(20) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	cols := []model.FlashCol{
		{Base: "int", HasSign: true},
		{Base: "varchar", Charset: "utf8mb4"},
		{Base: "varchar", Charset: "utf8mb4"},
		{Base: "varchar", Charset: "utf8mb4"},
	}
	row := model.FlashRow{
		Schema: "shop", Table: "t", Op: "UPDATE",
		Columns: []string{"id", "x", "c", "note"}, Cols: cols,
		Before: []string{"1", "'abc'", "'aaa'", "'keep'"},
		After:  []string{"1", "'def'", "'bbb'", "'keep'"},
		PK:     []int{0},
	}
	sql, warnings, err := flashSchemaResult(t, schema, "", row)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sql, "SET `c`") || strings.Contains(sql, "`c`,") || strings.Contains(sql, ", `c`") || !strings.Contains(sql, "`note`") || !strings.Contains(sql, "-- WARNING: generated column shop.t.c not verified") || !strings.Contains(sql, "The guard below checks") || !strings.Contains(sql, "schema file does not match the target") || !strings.Contains(sql, "'shop.t.c'") {
		t.Fatalf("sql:\n%s", sql)
	}
	if !guardBeforeTransaction(sql) {
		t.Fatalf("guard is not in the header:\n%s", sql)
	}
	if !strings.Contains(sql, "FROM DUAL WHERE NOT EXISTS") || strings.Contains(sql, "AS q WHERE") {
		t.Fatalf("guard arm is not SELECT ... FROM DUAL:\n%s", sql)
	}
	text := strings.Join(warnings, "\n")
	if !strings.Contains(text, "shop.t.c") || !strings.Contains(text, "not verified") || !strings.Contains(text, "MD5") || !strings.Contains(text, "guard") {
		t.Fatalf("warnings:\n%s", text)
	}
}

func intCols(n int) []model.FlashCol {
	cols := make([]model.FlashCol, n)
	for i := range cols {
		cols[i] = model.FlashCol{Base: "int", HasSign: true}
	}
	return cols
}

func flashEvent(row model.FlashRow) model.NormalizedEvent {
	return model.NormalizedEvent{
		Timestamp: time.Date(2026, 10, 7, 0, 0, 0, 0, time.UTC),
		EventType: "ROWS", Operation: "DELETE", Schema: row.Schema, Table: row.Table,
		BinlogPath: "mysql-bin.000001", PositionStart: 10, PositionEnd: 20,
		FlashRows: []model.FlashRow{row},
	}
}

func flashSchemaSQL(t *testing.T, schema, db string, rows ...model.FlashRow) (string, error) {
	t.Helper()
	sql, _, err := flashSchemaResult(t, schema, db, rows...)
	return sql, err
}

func flashSchemaResult(t *testing.T, schema, db string, rows ...model.FlashRow) (string, []string, error) {
	t.Helper()
	a, plan := flashRun(t, analyzer.Options{}, flashback.Options{SchemaSQL: schema, SchemaFileDB: db})
	events := make([]model.NormalizedEvent, len(rows))
	for i, row := range rows {
		events[i] = flashEvent(row)
		events[i].PositionStart = int64(10 + i*10)
		events[i].PositionEnd = events[i].PositionStart + 10
	}
	consumeFlash(t, a, events...)
	sql, err := plan.SQL()
	return sql, plan.Warnings(), err
}

func consumeFlash(t *testing.T, a *analyzer.Analyzer, events ...model.NormalizedEvent) {
	t.Helper()
	for _, ev := range events {
		if err := a.Consume(ev); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.Finalize(); err != nil {
		t.Fatal(err)
	}
}
