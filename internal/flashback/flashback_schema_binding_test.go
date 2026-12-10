package flashback_test

import (
	"strings"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/flashback"
	"binlogviz/internal/model"
	"binlogviz/internal/mysqlexpr"
)

// Integer assignment through the one evaluator (the separate integer
// evaluator was removed): an exact result, rounded half away from zero.

func TestSchemaFileAcceptsMatchingGeneratedAndSkipsIncomparableEnums(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `gen` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `base` int DEFAULT NULL,\n" +
		"  `virt` int GENERATED ALWAYS AS ((`base` + 1)) VIRTUAL,\n" +
		"  `stor` int GENERATED ALWAYS AS ((`base` * 2)) STORED,\n" +
		"  PRIMARY KEY (`id`)\n);\n" +
		"CREATE TABLE `es` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `e` enum('plain','café') CHARACTER SET latin1,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	sql, err := flashSchemaSQL(t, schema, "",
		model.FlashRow{
			Schema: "shop", Table: "gen", Op: "DELETE",
			Columns: []string{"id", "base", "virt", "stor"},
			Cols:    intCols(4),
			Before:  []string{"1", "10", "11", "20"},
			PK:      []int{0},
		},
		model.FlashRow{
			Schema: "shop", Table: "gen", Op: "DELETE",
			Columns: []string{"id", "base", "virt", "stor"},
			Cols:    intCols(4),
			Before:  []string{"3", "NULL", "NULL", "NULL"},
			PK:      []int{0},
		},
		model.FlashRow{
			Schema: "shop", Table: "es", Op: "DELETE",
			Columns: []string{"id", "e"},
			Cols: []model.FlashCol{
				{Base: "int", HasSign: true},
				{Base: "enum", Charset: "latin1", Members: []string{"plain", "caf\xe9"}},
			},
			Before: []string{"1", "2"},
			PK:     []int{0},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !scriptHas(sql, "INSERT INTO `shop`.`gen` (`id`, `base`) SELECT 3, NULL FROM DUAL WHERE CASE WHEN @binlogviz_ok <=> '") || strings.Contains(sql, "`virt`") || strings.Contains(sql, "`stor`") {
		t.Fatalf("generated sql:\n%s", sql)
	}
	if !scriptHas(sql, "INSERT INTO `shop`.`es` (`id`, `e`) SELECT 1, 2 FROM DUAL WHERE CASE WHEN @binlogviz_ok <=> '") {
		t.Fatalf("enum sql:\n%s", sql)
	}
}

func TestSchemaFileLayoutsBindWithoutUSE(t *testing.T) {
	const gen = "CREATE TABLE `gen` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `base` int DEFAULT NULL,\n" +
		"  `virt` int GENERATED ALWAYS AS ((`base` + 1)) VIRTUAL,\n" +
		"  PRIMARY KEY (`id`)\n)"
	const wide = "CREATE TABLE `wide` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `note` varchar(64) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`)\n)"
	genRow := model.FlashRow{
		Schema: "shop", Table: "gen", Op: "DELETE",
		Columns: []string{"id", "base", "virt"}, Cols: intCols(3),
		Before: []string{"1", "10", "11"}, PK: []int{0},
	}
	wideRow := model.FlashRow{
		Schema: "shop", Table: "wide", Op: "DELETE",
		Columns: []string{"id", "note"}, Cols: []model.FlashCol{{Base: "int", HasSign: true}, {Base: "varchar"}},
		Before: []string{"1", "'a'"}, PK: []int{0},
	}
	header := "-- Host: localhost    Database: shop\r\n" + gen + ";\n"
	sql, err := flashSchemaSQL(t, header, "", genRow)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sql, "`virt`") {
		t.Fatalf("header sql:\n%s", sql)
	}

	sql, err = flashSchemaSQL(t, gen+";\n", "shop", genRow)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sql, "`virt`") {
		t.Fatalf("schema-file-db sql:\n%s", sql)
	}

	// Same database spelled differently is still that database.
	sql, err = flashSchemaSQL(t, header, "Shop", genRow)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sql, "`virt`") {
		t.Fatalf("equal fold sql:\n%s", sql)
	}

	batch := "gen\t" + strings.ReplaceAll(gen, "\n", "\\n") + "\nwide\t" + strings.ReplaceAll(wide, "\n", "\\n")
	a, plan := flashRun(t, analyzer.Options{}, flashback.Options{SchemaSQL: batch})
	consumeFlash(t, a, flashEvent(genRow), flashEvent(wideRow))
	sql, err = plan.SQL()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sql, "`virt`") || !scriptHas(sql, "INSERT INTO `shop`.`wide` (`id`, `note`) SELECT 1, 'a' FROM DUAL WHERE CASE WHEN @binlogviz_ok <=> '") {
		t.Fatalf("multi show create:\n%s", sql)
	}
	if warnings := plan.Warnings(); len(warnings) != 0 {
		t.Fatalf("warnings: %#v", warnings)
	}
}

func TestSchemaFileAmbiguousDoesNotGuess(t *testing.T) {
	const gen = "CREATE TABLE `gen` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `virt` int GENERATED ALWAYS AS ((`id` + 1)) VIRTUAL,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	row := model.FlashRow{
		Schema: "shop", Table: "gen", Op: "DELETE",
		Columns: []string{"id", "virt"}, Cols: intCols(2),
		Before: []string{"1", "2"}, PK: []int{0},
	}
	a, plan := flashRun(t, analyzer.Options{}, flashback.Options{SchemaSQL: "-- Host: localhost    Database: shop\n" + gen, SchemaFileDB: "other"})
	consumeFlash(t, a, flashEvent(row))
	sql, err := plan.SQL()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sql, "`virt`") {
		t.Fatalf("ambiguous db omitted the column:\n%s", sql)
	}
	warnings := plan.Warnings()
	if len(warnings) < 2 || !strings.Contains(warnings[0], "shop") || !strings.Contains(warnings[0], "other") || !strings.Contains(strings.Join(warnings, "\n"), "generated columns cannot be ruled out") {
		t.Fatalf("warnings: %#v", warnings)
	}

	both, bothPlan := flashRun(t, analyzer.Options{}, flashback.Options{SchemaSQL: gen})
	other := row
	other.Schema = "other"
	consumeFlash(t, both, flashEvent(row), flashEvent(other))
	sql, err = bothPlan.SQL()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(sql, "`virt`") != 2 {
		t.Fatalf("two schemas guessed:\n%s", sql)
	}
	text := strings.Join(bothPlan.Warnings(), "\n")
	if !strings.Contains(text, "gen") || !strings.Contains(text, "shop") || !strings.Contains(text, "other") || !strings.Contains(text, "was not used") {
		t.Fatalf("warnings: %s", text)
	}
}

func TestSchemaFileAlterUsesTheDefinitionInEffect(t *testing.T) {
	const schema = "USE `shop`;\nCREATE TABLE `t` (\n  `id` int NOT NULL,\n  `a` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"
	const gtid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	selector, err := analyzer.ParseGTIDSelector(nil, []string{gtid + ":2"})
	if err != nil {
		t.Fatal(err)
	}
	a, plan := flashRun(t, analyzer.Options{GTIDSelector: selector}, flashback.Options{SchemaSQL: schema})
	base := time.Date(2026, 10, 7, 0, 0, 0, 0, time.UTC)
	events := []model.NormalizedEvent{
		{Timestamp: base, EventType: "GTID", GTID: gtid + ":1", BinlogPath: "mysql-bin.000001", PositionStart: 100, PositionEnd: 140},
		{Timestamp: base, EventType: "BEGIN", BinlogPath: "mysql-bin.000001", PositionStart: 140, PositionEnd: 160},
		{Timestamp: base, EventType: "ROWS", Operation: "DELETE", Schema: "shop", Table: "t", BinlogPath: "mysql-bin.000001", PositionStart: 160, PositionEnd: 200, FlashRows: []model.FlashRow{{
			Schema: "shop", Table: "t", Op: "DELETE",
			Columns: []string{"id", "a"}, Cols: intCols(2), Before: []string{"1", "10"}, PK: []int{0},
		}}},
		{Timestamp: base, EventType: "XID", BinlogPath: "mysql-bin.000001", PositionStart: 200, PositionEnd: 240},
		{Timestamp: base.Add(time.Second), EventType: "GTID", GTID: gtid + ":2", BinlogPath: "mysql-bin.000001", PositionStart: 240, PositionEnd: 280},
		{Timestamp: base.Add(time.Second), EventType: "DDL", Schema: "shop", Table: "t", QuerySQL: "ALTER TABLE shop.t ADD COLUMN b INT AFTER id", BinlogPath: "mysql-bin.000001", PositionStart: 280, PositionEnd: 320},
		{Timestamp: base.Add(2 * time.Second), EventType: "GTID", GTID: gtid + ":3", BinlogPath: "mysql-bin.000001", PositionStart: 320, PositionEnd: 360},
		{Timestamp: base.Add(2 * time.Second), EventType: "BEGIN", BinlogPath: "mysql-bin.000001", PositionStart: 360, PositionEnd: 380},
		{Timestamp: base.Add(2 * time.Second), EventType: "ROWS", Operation: "DELETE", Schema: "shop", Table: "t", BinlogPath: "mysql-bin.000001", PositionStart: 380, PositionEnd: 420, FlashRows: []model.FlashRow{{
			Schema: "shop", Table: "t", Op: "DELETE",
			Columns: []string{"id", "b", "a"}, Cols: intCols(3), Before: []string{"2", "7", "20"}, PK: []int{0},
		}}},
		{Timestamp: base.Add(2 * time.Second), EventType: "XID", BinlogPath: "mysql-bin.000001", PositionStart: 420, PositionEnd: 460},
	}
	consumeFlash(t, a, events...)
	sql, err := plan.SQL()
	if err != nil {
		t.Fatal(err)
	}
	if !scriptHas(sql, "INSERT INTO `shop`.`t` (`id`, `a`) VALUES (1, 10)") || !scriptHas(sql, "INSERT INTO `shop`.`t` (`id`, `b`, `a`) VALUES (2, 7, 20)") {
		t.Fatalf("alter sql:\n%s", sql)
	}

	refused, refusedPlan := flashRun(t, analyzer.Options{}, flashback.Options{SchemaSQL: schema})
	consumeFlash(t, refused, events...)
	sql, err = refusedPlan.SQL()
	if err == nil || sql != "" || !strings.Contains(err.Error(), "DDL in the selected range") {
		t.Fatalf("sql %q err %v", sql, err)
	}

	badSel, err := analyzer.ParseGTIDSelector(nil, []string{gtid + ":1"})
	if err != nil {
		t.Fatal(err)
	}
	bad, badPlan := flashRun(t, analyzer.Options{GTIDSelector: badSel}, flashback.Options{SchemaSQL: schema})
	badEvents := []model.NormalizedEvent{
		{Timestamp: base, EventType: "GTID", GTID: gtid + ":1", BinlogPath: "mysql-bin.000001", PositionStart: 100, PositionEnd: 140},
		{Timestamp: base, EventType: "DDL", Schema: "shop", Table: "t", QuerySQL: "ALTER TABLE shop.t ADD COLUMN", BinlogPath: "mysql-bin.000001", PositionStart: 140, PositionEnd: 180},
		{Timestamp: base.Add(time.Second), EventType: "GTID", GTID: gtid + ":2", BinlogPath: "mysql-bin.000001", PositionStart: 180, PositionEnd: 220},
		{Timestamp: base.Add(time.Second), EventType: "BEGIN", BinlogPath: "mysql-bin.000001", PositionStart: 220, PositionEnd: 240},
		{Timestamp: base.Add(time.Second), EventType: "ROWS", Operation: "DELETE", Schema: "shop", Table: "t", BinlogPath: "mysql-bin.000001", PositionStart: 240, PositionEnd: 280, FlashRows: []model.FlashRow{{
			Schema: "shop", Table: "t", Op: "DELETE",
			Columns: []string{"id", "a"}, Cols: intCols(2), Before: []string{"1", "10"}, PK: []int{0},
		}}},
		{Timestamp: base.Add(time.Second), EventType: "XID", BinlogPath: "mysql-bin.000001", PositionStart: 280, PositionEnd: 300},
	}
	consumeFlash(t, bad, badEvents...)
	sql, err = badPlan.SQL()
	if err == nil || sql != "" || !strings.Contains(err.Error(), "shop.t: generated columns are unknown") {
		t.Fatalf("sql %q err %v", sql, err)
	}
}

func TestEnumIndexZeroWrapsOnlyThatStatement(t *testing.T) {
	a, plan := flashRun(t, analyzer.Options{}, flashback.Options{})
	consumeFlash(t, a,
		flashEvent(model.FlashRow{
			Schema: "shop", Table: "ezero", Op: "DELETE",
			Columns: []string{"id", "e"}, Before: []string{"2", "1"}, PK: []int{0},
		}),
		flashEvent(model.FlashRow{
			Schema: "shop", Table: "ezero", Op: "DELETE", NonStrict: true,
			Columns: []string{"id", "e"}, Before: []string{"1", "0"}, PK: []int{0},
		}),
	)
	sql, err := plan.SQL()
	if err != nil {
		t.Fatal(err)
	}
	const relax = "\nSET @binlogviz_next_mode = TRIM"
	// Quoted into the digest payload, and written again as the client statement.
	if strings.Count(sql, "SET @binlogviz_next_mode = TRIM") != 2 || !strings.Contains(sql, relax) || !strings.Contains(sql, "STRICT_TRANS_TABLES") || !strings.Contains(sql, "STRICT_ALL_TABLES") || !strings.Contains(sql, ",TRADITIONAL,") {
		t.Fatalf("wrap:\n%s", sql)
	}
	rest := sql[strings.Index(sql, relax):]
	zero := strings.Index(rest, "VALUES (1, 0)")
	one := strings.Index(rest, "VALUES (2, 1)")
	if zero < 0 || one < 0 || zero > one || strings.Contains(rest[zero:one], "SET @binlogviz_next_mode = TRIM") {
		t.Fatalf("wrapped the wrong statement:\n%s", sql)
	}
	if !scriptHas(sql, "INSERT INTO `shop`.`ezero` (`id`, `e`) VALUES (2, 1)") {
		t.Fatalf("missing strict row:\n%s", sql)
	}
}

func TestSchemaFileDatabaseHeaderWithSpace(t *testing.T) {
	if got := mysqlexpr.DumpDatabase("-- Host: localhost    Database: p185 q\n"); got != "p185 q" {
		t.Fatalf("header db = %q", got)
	}
	if got := mysqlexpr.DumpDatabase("-- Host: localhost    Database: shop  \r\n"); got != "shop" {
		t.Fatalf("header db = %q", got)
	}
	const gen = "CREATE TABLE `we'ird` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `virt` int GENERATED ALWAYS AS ((`id` + 1)) VIRTUAL,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	row := model.FlashRow{
		Schema: "p185 q", Table: "we'ird", Op: "DELETE",
		Columns: []string{"id", "virt"}, Cols: intCols(2),
		Before: []string{"1", "2"}, PK: []int{0},
	}
	sql, err := flashSchemaSQL(t, "-- Host: localhost    Database: p185 q\n"+gen, "", row)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sql, "`virt`") {
		t.Fatalf("header with a space did not bind the table:\n%s", sql)
	}
}

func TestSchemaFileLetterCaseFold(t *testing.T) {
	const gen = "USE `P185L`;\nCREATE TABLE `MixT` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `Gc` int GENERATED ALWAYS AS ((`id` + 1)) VIRTUAL,\n" +
		"  PRIMARY KEY (`id`)\n);\n"
	row := model.FlashRow{
		Schema: "p185l", Table: "mixt", Op: "DELETE",
		Columns: []string{"id", "Gc"}, Cols: intCols(2),
		Before: []string{"1", "2"}, PK: []int{0},
	}
	a, plan := flashRun(t, analyzer.Options{}, flashback.Options{SchemaSQL: gen})
	consumeFlash(t, a, flashEvent(row))
	sql, err := plan.SQL()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sql, "`Gc`") {
		t.Fatalf("lower-case binlog name did not use the file definition:\n%s", sql)
	}
	text := strings.Join(plan.Warnings(), "\n")
	if !strings.Contains(text, "p185l.mixt") || !strings.Contains(text, "P185L.MixT") || strings.Contains(text, "generated columns cannot be ruled out") {
		t.Fatalf("warnings: %s", text)
	}

	// A mixed-case binlog name may be a different table on a
	// lower_case_table_names=0 server, so it is only named, not used.
	upper := row
	upper.Schema, upper.Table = "P185L", "mixt"
	b, bPlan := flashRun(t, analyzer.Options{}, flashback.Options{SchemaSQL: gen})
	consumeFlash(t, b, flashEvent(upper))
	sql, err = bPlan.SQL()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sql, "`Gc`") {
		t.Fatalf("mixed-case binlog name used a folded definition:\n%s", sql)
	}
	text = strings.Join(bPlan.Warnings(), "\n")
	if !strings.Contains(text, "P185L.MixT") || !strings.Contains(text, "was not used") || !strings.Contains(text, "generated columns cannot be ruled out") {
		t.Fatalf("warnings: %s", text)
	}

	// A refused folded table names the file table too, both for a
	// generated value that contradicts the file and for a column mismatch.
	const label = "p185l.mixt (schema file table P185L.MixT, letter case differs): "
	bad := row
	bad.Before = []string{"1", "5"}
	d, dPlan := flashRun(t, analyzer.Options{}, flashback.Options{SchemaSQL: gen})
	consumeFlash(t, d, flashEvent(bad))
	if _, err = dPlan.SQL(); err == nil || !strings.HasPrefix(err.Error(), label) {
		t.Fatalf("generated refusal = %v", err)
	}
	extra := row
	extra.Columns, extra.Cols, extra.Before = []string{"id", "Gc", "Z"}, intCols(3), []string{"1", "2", "3"}
	e, ePlan := flashRun(t, analyzer.Options{}, flashback.Options{SchemaSQL: gen})
	consumeFlash(t, e, flashEvent(extra))
	if _, err = ePlan.SQL(); err == nil || !strings.HasPrefix(err.Error(), label) || !strings.Contains(err.Error(), "does not match the binlog columns") {
		t.Fatalf("column refusal = %v", err)
	}
	if text := strings.Join(plan.Warnings(), "\n"); !strings.Contains(text, "lower_case_table_names=0") {
		t.Fatalf("fold warning does not state its assumption: %s", text)
	}

	// Two file tables that fold to the same name are not guessed between.
	two := gen + "CREATE TABLE `mixT` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n);\n"
	c, cPlan := flashRun(t, analyzer.Options{}, flashback.Options{SchemaSQL: two})
	consumeFlash(t, c, flashEvent(row))
	sql, err = cPlan.SQL()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sql, "`Gc`") {
		t.Fatalf("ambiguous fold guessed:\n%s", sql)
	}
}
