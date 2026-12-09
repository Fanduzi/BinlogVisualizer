package binlogviz

import (
	"fmt"
	"math/big"
	"strings"
)

type numericKind int

const (
	numInt numericKind = iota
	numDec
	numYear
	numBit
	numFloat
	numDouble
	numText
	numSkip
)

type numericCol struct {
	name     string
	ddl      string
	kind     numericKind
	bits     int
	prec     int
	scale    int
	unsigned bool
}

type numericTable struct {
	name     string
	key      string
	group    string // exact, bit, float
	compress bool
	create   string
	insert   string
	incident string
	cols     []numericCol
}

func numericTables() []numericTable {
	exact := []numericCol{
		intCol("ti", "TINYINT", 8, false),
		intCol("ti_u", "TINYINT UNSIGNED", 8, true),
		intCol("ti_z", "TINYINT ZEROFILL", 8, true),
		intCol("si", "SMALLINT", 16, false),
		intCol("si_u", "SMALLINT UNSIGNED", 16, true),
		intCol("si_z", "SMALLINT ZEROFILL", 16, true),
		intCol("mi", "MEDIUMINT", 24, false),
		intCol("mi_u", "MEDIUMINT UNSIGNED", 24, true),
		intCol("mi_z", "MEDIUMINT ZEROFILL", 24, true),
		intCol("i", "INT", 32, false),
		intCol("i_u", "INT UNSIGNED", 32, true),
		intCol("i_z", "INT ZEROFILL", 32, true),
		intCol("bi", "BIGINT", 64, false),
		intCol("bi_u", "BIGINT UNSIGNED", 64, true),
		intCol("bi_z", "BIGINT ZEROFILL", 64, true),
		decCol("d10", "DECIMAL(10,0)", 10, 0, false),
		decCol("d10u", "DECIMAL(10,0) UNSIGNED", 10, 0, true),
		decCol("d102", "DECIMAL(10,2)", 10, 2, false),
		decCol("d102u", "DECIMAL(10,2) UNSIGNED", 10, 2, true),
		decCol("d184", "DECIMAL(18,4)", 18, 4, false),
		decCol("d65", "DECIMAL(65,0)", 65, 0, false),
		decCol("d65u", "DECIMAL(65,0) UNSIGNED", 65, 0, true),
		decCol("d6530", "DECIMAL(65,30)", 65, 30, false),
		decCol("d11", "DECIMAL(1,0)", 1, 0, false),
		decCol("d310", "DECIMAL(31,10) UNSIGNED", 31, 10, true),
		decCol("dz", "DECIMAL(10,2) ZEROFILL", 10, 2, true),
		{name: "y", ddl: "YEAR NULL", kind: numYear},
	}
	yearP := numericCol{name: "py", ddl: "YEAR NULL", kind: numYear}
	enumP := numericCol{name: "pe", ddl: "ENUM('a','b') NULL", kind: numSkip}
	setP := numericCol{name: "ps", ddl: "SET('a','b','c') NULL", kind: numSkip}
	id := numericCol{name: "id", ddl: "INT NOT NULL", kind: numInt, bits: 32}
	note := numericCol{name: "note", ddl: "VARCHAR(32) NULL", kind: numText}

	var bits []numericCol
	for n := 1; n <= 64; n++ {
		bits = append(bits, numericCol{
			name: fmt.Sprintf("b%d", n), ddl: fmt.Sprintf("BIT(%d) NULL", n),
			kind: numBit, bits: n, unsigned: true,
		})
	}
	bitPrefix := []numericCol{
		bitN(1), bitN(8), bitN(24), bitN(32), bitN(63), bitN(64),
		intCol("mi_u", "MEDIUMINT UNSIGNED", 24, true),
	}
	floats := []numericCol{
		{name: "f", ddl: "FLOAT NULL", kind: numFloat},
		{name: "fu", ddl: "FLOAT UNSIGNED NULL", kind: numFloat, unsigned: true},
		{name: "fz", ddl: "FLOAT ZEROFILL NULL", kind: numFloat, unsigned: true},
		{name: "d", ddl: "DOUBLE NULL", kind: numDouble},
		{name: "du", ddl: "DOUBLE UNSIGNED NULL", kind: numDouble, unsigned: true},
		{name: "dz", ddl: "DOUBLE ZEROFILL NULL", kind: numDouble, unsigned: true},
	}

	rev := append([]numericCol(nil), exact...)
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	layouts := []struct {
		name, group  string
		pk, compress bool
		prefix, cols []numericCol
	}{
		{"wide", "exact", true, false, nil, exact},
		{"py", "exact", true, false, []numericCol{yearP}, exact},
		{"pe", "exact", true, false, []numericCol{enumP}, exact},
		{"ps", "exact", true, false, []numericCol{setP}, exact},
		{"yes", "exact", true, true, []numericCol{yearP, enumP, setP}, rev},
		{"nopk", "exact", false, false, nil, exact},
		{"bits", "bit", true, false, nil, bits},
		{"bitsyes", "bit", true, true, []numericCol{yearP, enumP, setP}, bitPrefix},
		{"fl", "float", true, false, nil, floats},
		{"flyes", "float", true, true, []numericCol{yearP, enumP, setP}, floats},
	}
	var out []numericTable
	for _, layout := range layouts {
		cols := append([]numericCol{id, note}, append(append([]numericCol{}, layout.prefix...), layout.cols...)...)
		out = append(out, newNumericTable(layout.name, "id", layout.group, layout.pk, layout.compress, cols))
	}
	out = append(out, numericHandTables()...)
	return out
}

func intCol(name, ddl string, bits int, unsigned bool) numericCol {
	return numericCol{name: name, ddl: ddl + " NULL", kind: numInt, bits: bits, unsigned: unsigned}
}

func decCol(name, ddl string, prec, scale int, unsigned bool) numericCol {
	return numericCol{name: name, ddl: ddl + " NULL", kind: numDec, prec: prec, scale: scale, unsigned: unsigned}
}

func bitN(n int) numericCol {
	return numericCol{name: fmt.Sprintf("b%d", n), ddl: fmt.Sprintf("BIT(%d) NULL", n), kind: numBit, bits: n, unsigned: true}
}

func newNumericTable(name, key, group string, pk, compress bool, cols []numericCol) numericTable {
	defs := make([]string, len(cols))
	names := make([]string, len(cols))
	for i, col := range cols {
		defs[i] = "`" + col.name + "` " + col.ddl
		names[i] = "`" + col.name + "`"
	}
	body := strings.Join(defs, ",\n  ")
	if pk {
		body += ",\n  PRIMARY KEY (`" + key + "`)"
	}
	create := "CREATE TABLE numx.`" + name + "` (\n  " + body + "\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;\n"
	var values []string
	for i, slot := range numericSlots {
		one := make([]string, len(cols))
		for c, col := range cols {
			one[c] = numericLiteral(col, slot, i)
		}
		values = append(values, "("+strings.Join(one, ", ")+")")
	}
	insert := "INSERT INTO numx.`" + name + "` (" + strings.Join(names, ", ") + ") VALUES\n" + strings.Join(values, ",\n") + ";\n"
	if compress {
		insert = "SET SESSION binlog_transaction_compression=ON;\nSTART TRANSACTION;\n" + insert + "COMMIT;\nSET SESSION binlog_transaction_compression=OFF;\n"
	}
	junk := make([]string, len(cols))
	for c, col := range cols {
		junk[c] = numericJunk(col)
	}
	incident := "START TRANSACTION;\n" +
		"UPDATE numx.`" + name + "` SET `note`='oops';\n" +
		"DELETE FROM numx.`" + name + "` WHERE `id`=1;\n" +
		"INSERT INTO numx.`" + name + "` (" + strings.Join(names, ", ") + ") VALUES (" + strings.Join(junk, ", ") + ");\n" +
		"COMMIT;\n"
	if compress {
		incident = "SET SESSION binlog_transaction_compression=ON;\n" + incident + "SET SESSION binlog_transaction_compression=OFF;\n"
	}
	return numericTable{
		name: name, key: key, group: group, compress: compress,
		create: create, insert: insert, incident: incident, cols: cols,
	}
}

func numericHandTables() []numericTable {
	mipk := numericTable{
		name: "mipk", key: "id", group: "exact", compress: true,
		cols: []numericCol{
			{name: "id", ddl: "MEDIUMINT UNSIGNED NOT NULL", kind: numInt, bits: 24, unsigned: true},
			{name: "note", kind: numText},
		},
		create: "CREATE TABLE numx.mipk (id MEDIUMINT UNSIGNED NOT NULL PRIMARY KEY, note VARCHAR(20)) ENGINE=InnoDB;\n",
		insert: `SET SESSION binlog_transaction_compression=ON;
START TRANSACTION;
INSERT INTO numx.mipk (id, note) VALUES
(0, 'z'), (1, 'one'), (5, 'small'), (8388607, 'powm1'), (8388608, 'pow'),
(9000000, 'original'), (16777214, 'max1'), (16777215, 'max');
COMMIT;
SET SESSION binlog_transaction_compression=OFF;
`,
		incident: `SET SESSION binlog_transaction_compression=ON;
START TRANSACTION;
UPDATE numx.mipk SET note='oops' WHERE id=9000000;
UPDATE numx.mipk SET note='oops2' WHERE id=9000000;
UPDATE numx.mipk SET note='oops3' WHERE id=9000000;
UPDATE numx.mipk SET note='x' WHERE id=8388608;
UPDATE numx.mipk SET note='y' WHERE id=16777215;
DELETE FROM numx.mipk WHERE id=5;
INSERT INTO numx.mipk (id, note) VALUES (2, 'junk');
COMMIT;
SET SESSION binlog_transaction_compression=OFF;
`,
	}
	minopk := numericTable{
		name: "minopk", key: "m", group: "exact",
		cols: []numericCol{
			{name: "m", kind: numInt, bits: 24, unsigned: true},
			{name: "note", kind: numText},
		},
		create: "CREATE TABLE numx.minopk (m MEDIUMINT UNSIGNED, note VARCHAR(20)) ENGINE=InnoDB;\n",
		insert: `INSERT INTO numx.minopk (m, note) VALUES
(0, 'z'), (1, 'one'), (7, 'keep7'), (8388608, 'pow'), (9000000, 'nine'),
(12000000, 'keep'), (16777214, 'max1'), (16777215, 'max');
`,
		incident: `SET SESSION binlog_transaction_compression=ON;
START TRANSACTION;
UPDATE numx.minopk SET note='oops' WHERE m=12000000;
DELETE FROM numx.minopk WHERE m=7;
INSERT INTO numx.minopk (m, note) VALUES (3, 'new');
COMMIT;
SET SESSION binlog_transaction_compression=OFF;
`,
	}
	return []numericTable{mipk, minopk}
}

var numericSlots = []string{"min", "min1", "neg1", "zero", "one", "powm1", "pow", "max1", "max", "null", "m9", "m12"}

func numericLiteral(col numericCol, slot string, row int) string {
	switch col.name {
	case "id":
		return fmt.Sprintf("%d", row+1)
	case "note":
		return "'" + slot + "'"
	case "py":
		return numericCycle([]string{"2026", "1901", "2155", "0", "NULL"}, row)
	case "pe":
		return numericCycle([]string{"'a'", "'b'", "NULL"}, row)
	case "ps":
		return numericCycle([]string{"'a'", "'a,b'", "''", "NULL"}, row)
	}
	switch col.kind {
	case numYear:
		return yearLiteral(slot)
	case numInt:
		return intLiteral(col.bits, col.unsigned, slot)
	case numDec:
		return decLiteral(col.prec, col.scale, col.unsigned, slot)
	case numBit:
		return intLiteral(col.bits, true, slot)
	case numFloat, numDouble:
		return floatLiteral(col.kind, col.unsigned, slot)
	default:
		return "NULL"
	}
}

func numericJunk(col numericCol) string {
	switch col.name {
	case "id":
		return "100"
	case "note":
		return "'junk'"
	case "py":
		return "2026"
	case "pe":
		return "'a'"
	case "ps":
		return "'a'"
	}
	switch col.kind {
	case numYear:
		return "2026"
	case numInt, numBit:
		if col.unsigned && col.bits == 24 {
			return "9000000"
		}
		return "0"
	default:
		return "0"
	}
}

func numericCycle(values []string, row int) string {
	return values[row%len(values)]
}

func yearLiteral(slot string) string {
	switch slot {
	case "min":
		return "1901"
	case "min1":
		return "1902"
	case "zero":
		return "0"
	case "max1":
		return "2154"
	case "max":
		return "2155"
	default:
		return "NULL"
	}
}

func intLiteral(bits int, unsigned bool, slot string) string {
	if slot == "null" || bits <= 0 || bits > 64 {
		return "NULL"
	}
	maxV := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), uint(bits)), big.NewInt(1))
	minV := big.NewInt(0)
	if !unsigned {
		maxV = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), uint(bits-1)), big.NewInt(1))
		minV = new(big.Int).Neg(new(big.Int).Add(new(big.Int).Set(maxV), big.NewInt(1)))
	}
	var v *big.Int
	switch slot {
	case "min":
		v = minV
	case "min1":
		v = new(big.Int).Add(minV, big.NewInt(1))
	case "neg1":
		v = big.NewInt(-1)
	case "zero":
		v = big.NewInt(0)
	case "one":
		v = big.NewInt(1)
	case "powm1":
		v = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), uint(bits-1)), big.NewInt(1))
	case "pow":
		v = new(big.Int).Lsh(big.NewInt(1), uint(bits-1))
	case "max1":
		v = new(big.Int).Sub(maxV, big.NewInt(1))
	case "max":
		v = maxV
	case "m9":
		v = big.NewInt(9000000)
	case "m12":
		v = big.NewInt(12000000)
	default:
		return "NULL"
	}
	if v.Cmp(minV) < 0 || v.Cmp(maxV) > 0 {
		return "NULL"
	}
	return sqlBigInt(v)
}

func sqlBigInt(v *big.Int) string {
	min64 := new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 63))
	if v.Cmp(min64) == 0 {
		return "(-9223372036854775807-1)"
	}
	max64 := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 63), big.NewInt(1))
	if v.Cmp(max64) > 0 {
		return "CAST(" + v.String() + " AS UNSIGNED)"
	}
	return v.String()
}

func decLiteral(prec, scale int, unsigned bool, slot string) string {
	if slot == "null" {
		return "NULL"
	}
	maxUnits := new(big.Int).Sub(pow10(prec), big.NewInt(1))
	minUnits := big.NewInt(0)
	if !unsigned {
		minUnits = new(big.Int).Neg(new(big.Int).Set(maxUnits))
	}
	one := big.NewInt(1)
	if scale > 0 {
		one = pow10(scale)
	}
	var units *big.Int
	switch slot {
	case "min":
		units = minUnits
	case "min1":
		units = new(big.Int).Add(minUnits, big.NewInt(1))
	case "neg1":
		units = new(big.Int).Neg(new(big.Int).Set(one))
	case "zero":
		units = big.NewInt(0)
	case "one":
		units = one
	case "powm1":
		units = new(big.Int).Mul(big.NewInt(8388607), pow10(scale))
	case "pow":
		units = new(big.Int).Mul(big.NewInt(8388608), pow10(scale))
	case "max1":
		units = new(big.Int).Sub(maxUnits, big.NewInt(1))
	case "max":
		units = maxUnits
	case "m9":
		units = new(big.Int).Mul(big.NewInt(9000000), pow10(scale))
	case "m12":
		units = new(big.Int).Mul(big.NewInt(12000000), pow10(scale))
	default:
		return "NULL"
	}
	if units.Cmp(minUnits) < 0 || units.Cmp(maxUnits) > 0 {
		return "NULL"
	}
	return formatScaled(units, scale)
}

func pow10(n int) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}

func formatScaled(units *big.Int, scale int) string {
	neg := units.Sign() < 0
	abs := new(big.Int).Abs(units)
	digits := abs.String()
	var text string
	if scale == 0 {
		text = digits
	} else if len(digits) <= scale {
		text = "0." + strings.Repeat("0", scale-len(digits)) + digits
	} else {
		text = digits[:len(digits)-scale] + "." + digits[len(digits)-scale:]
	}
	if neg {
		return "-" + text
	}
	return text
}

func floatLiteral(kind numericKind, unsigned bool, slot string) string {
	if slot == "null" {
		return "NULL"
	}
	if unsigned && (slot == "min" || slot == "min1" || slot == "neg1" || slot == "m12") {
		return "NULL"
	}
	body := ""
	neg := false
	switch slot {
	case "min":
		neg = true
		if kind == numFloat {
			body = "3.402823466e+38"
		} else {
			body = "1.7976931348623157e+308"
		}
	case "max":
		if kind == numFloat {
			body = "3.402823466e+38"
		} else {
			body = "1.7976931348623157e+308"
		}
	case "min1":
		neg = true
		if kind == numFloat {
			body = "1e38"
		} else {
			body = "1e308"
		}
	case "max1":
		if kind == numFloat {
			body = "1e38"
		} else {
			body = "1e308"
		}
	case "neg1":
		return castFloat(kind, "-1")
	case "zero":
		return "0"
	case "one":
		return "1"
	case "powm1":
		return "8388607"
	case "pow":
		return "8388608"
	case "m9":
		return castFloat(kind, "0.1")
	case "m12":
		return castFloat(kind, "-0.1")
	default:
		return "NULL"
	}
	if neg {
		body = "-" + body
	}
	return castFloat(kind, body)
}

func castFloat(kind numericKind, body string) string {
	if kind == numFloat {
		return "CAST('" + body + "' AS FLOAT)"
	}
	return "CAST('" + body + "' AS DOUBLE)"
}
