package binlogviz

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestNumericDecodeMySQL80 is the numeric decode oracle.
// It builds every integer and numeric type, several column orders, and the
// boundary values, then checks analyze --show-rows and a flashback checksum
// round trip under strict and non-strict sql_mode.
func TestNumericDecodeMySQL80(t *testing.T) {
	if os.Getenv("BINLOGVIZ_FLASHBACK_E2E") != "1" {
		t.Skip("set BINLOGVIZ_FLASHBACK_E2E=1 to run the live MySQL numeric matrix")
	}
	if _, err := exec.LookPath("sudo"); err != nil && os.Getenv("BINLOGVIZ_MYSQL") == "" {
		t.Fatal("BINLOGVIZ_FLASHBACK_E2E requires sudo mysql or BINLOGVIZ_MYSQL")
	}
	forceEnglishRuntimeOutput(t)

	tables := numericTables()
	e2eResetBinlogs(t, mysqlVersion(numericMySQL(t, "SELECT @@version")))
	numericMySQL(t, "DROP DATABASE IF EXISTS numx; CREATE DATABASE numx")
	var create, insert bytes.Buffer
	for _, tbl := range tables {
		create.WriteString(tbl.create)
		insert.WriteString(tbl.insert)
	}
	numericMySQL(t, create.String())
	numericMySQL(t, "FLUSH LOGS")
	numericMySQL(t, insert.String())
	dataBinlog := numericClosedBinlog(t)
	if !binlogHasEventType(t, dataBinlog, transactionPayloadEventType) {
		t.Fatal("data binlog has no TRANSACTION_PAYLOAD_EVENT; compressed inserts were not recorded")
	}

	stdout, stderr, err := executeAnalyzeLikeMain(t, dataBinlog,
		"--format", "json", "--show-rows",
		"--top-transactions", "0", "--top-rows", "0",
		"--include-schema", "numx")
	if err != nil {
		t.Fatalf("analyze json: %v\n%s", err, stderr)
	}
	var report numericReport
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("analyze json: %v\n%s", err, stdout[:min(500, len(stdout))])
	}
	if report.TransactionsOmitted != 0 {
		t.Fatalf("transactions_omitted=%d", report.TransactionsOmitted)
	}
	viz := numericViz(t, report)
	for _, txn := range report.Transactions {
		if txn.RowsOmitted != 0 {
			t.Fatalf("%s rows_omitted=%d", txn.GTID, txn.RowsOmitted)
		}
	}
	floatInexact := numericCompare(t, tables, viz)
	numericCrossCheck(t, dataBinlog, tables, viz)

	text, stderr, err := executeAnalyzeLikeMain(t, dataBinlog,
		"--format", "text", "--show-rows",
		"--top-transactions", "0", "--top-rows", "0",
		"--include-schema", "numx")
	if err != nil {
		t.Fatalf("analyze text: %v\n%s", err, stderr)
	}
	numericBanSignExtend(t, "analyze text", text)
	if !strings.Contains(text, "mi_u=9000000") || !strings.Contains(text, "mi_u=16777215") || !strings.Contains(text, "mi_u=8388608") {
		t.Fatalf("analyze text missing a corrected MEDIUMINT UNSIGNED boundary:\n%s", numericSnippet(text, "mi_u="))
	}

	exact, bits, floats := numericGroups(tables)
	beforeExact := numericChecksum(t, exact)
	beforeBits := numericChecksum(t, bits)
	beforeFloat := numericChecksum(t, floats)

	var exactIncident, bitIncident, floatIncident strings.Builder
	for _, tbl := range tables {
		switch tbl.group {
		case "bit":
			bitIncident.WriteString(tbl.incident)
		case "float":
			floatIncident.WriteString(tbl.incident)
		default:
			exactIncident.WriteString(tbl.incident)
		}
	}
	numericMySQL(t, exactIncident.String())
	exactBinlog := numericClosedBinlog(t)
	if !binlogHasEventType(t, exactBinlog, transactionPayloadEventType) {
		t.Fatal("incident binlog has no TRANSACTION_PAYLOAD_EVENT")
	}
	numericRoundTrip(t, exactBinlog, exactIncident.String(), exact, beforeExact, true)
	numericHotRows(t, exactBinlog)

	// The exact round trip writes its own binlog events. Rotate those away
	// so the BIT file is only the BIT incident.
	numericMySQL(t, "FLUSH LOGS")
	numericMySQL(t, bitIncident.String())
	bitBinlog := numericClosedBinlog(t)
	numericRoundTrip(t, bitBinlog, bitIncident.String(), bits, beforeBits, false)

	numericMySQL(t, "FLUSH LOGS")
	numericMySQL(t, floatIncident.String())
	floatBinlog := numericClosedBinlog(t)
	if floatInexact {
		sql, stderr, err := executeFlashbackLikeMain(t, floatBinlog, "--include-schema", "numx")
		if err == nil {
			t.Fatal("FLOAT/DOUBLE was not exact in analyze, but flashback printed SQL")
		}
		if sql != "" {
			t.Fatalf("inexact float flashback printed SQL:\n%s", sql)
		}
		if !strings.Contains(stderr, "FLOAT") && !strings.Contains(stderr, "DOUBLE") {
			t.Fatalf("float refusal does not name the type:\n%s", stderr)
		}
	} else {
		numericRoundTrip(t, floatBinlog, floatIncident.String(), floats, beforeFloat, false)
	}
}

type numericReport struct {
	Transactions []struct {
		GTID        string `json:"gtid"`
		RowsOmitted int    `json:"rows_omitted"`
		Rows        []struct {
			Schema  string   `json:"schema"`
			Table   string   `json:"table"`
			Op      string   `json:"op"`
			Columns []string `json:"columns"`
			After   []any    `json:"after"`
		} `json:"rows"`
	} `json:"transactions"`
	TransactionsOmitted int `json:"transactions_omitted"`
	HotRows             []struct {
		Schema     string `json:"schema"`
		Table      string `json:"table"`
		PrimaryKey string `json:"primary_key"`
		Touches    int    `json:"touches"`
	} `json:"hot_rows"`
}

func numericGroups(tables []numericTable) (exact, bits, floats []string) {
	for _, tbl := range tables {
		switch tbl.group {
		case "bit":
			bits = append(bits, tbl.name)
		case "float":
			floats = append(floats, tbl.name)
		default:
			exact = append(exact, tbl.name)
		}
	}
	return exact, bits, floats
}

func numericChecksum(t *testing.T, names []string) string {
	t.Helper()
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = "numx.`" + name + "`"
	}
	return numericMySQL(t, "CHECKSUM TABLE "+strings.Join(quoted, ", "))
}

func numericRoundTrip(t *testing.T, binlog, incident string, names []string, before string, bounds bool) {
	t.Helper()
	sql, stderr, err := executeFlashbackLikeMain(t, binlog, "--include-schema", "numx")
	if err != nil {
		t.Fatalf("flashback %s: %v\n%s", names[0], err, stderr)
	}
	if sql == "" {
		t.Fatalf("flashback %s printed no SQL", names[0])
	}
	numericBanSignExtend(t, "flashback", sql)
	if bounds {
		for _, good := range []string{"9000000", "8388608", "16777215", "12000000"} {
			if !strings.Contains(sql, good) {
				t.Fatalf("flashback SQL missing %s", good)
			}
		}
	}
	numericMySQL(t, committingFlashback(t, sql))
	if got := numericChecksum(t, names); got != before {
		t.Fatalf("strict checksum\nbefore:\n%s\nrestored:\n%s", before, got)
	}
	numericMySQL(t, incident)
	numericMySQL(t, "SET SESSION sql_mode='';\n"+committingFlashback(t, sql))
	if got := numericChecksum(t, names); got != before {
		t.Fatalf("non-strict checksum\nbefore:\n%s\nrestored:\n%s", before, got)
	}
}

func numericHotRows(t *testing.T, binlog string) {
	t.Helper()
	stdout, stderr, err := executeAnalyzeLikeMain(t, binlog,
		"--format", "json", "--top-transactions", "0", "--top-rows", "0",
		"--include-schema", "numx")
	if err != nil {
		t.Fatalf("hot rows: %v\n%s", err, stderr)
	}
	numericBanSignExtend(t, "hot-row json", stdout)
	var report numericReport
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, row := range report.HotRows {
		if row.Schema == "numx" && row.Table == "mipk" && row.PrimaryKey == "id=9000000" && row.Touches >= 3 {
			found = true
		}
		if strings.Contains(row.PrimaryKey, "4287190080") || strings.Contains(row.PrimaryKey, "4286578688") {
			t.Fatalf("hot row key %s", row.PrimaryKey)
		}
	}
	if !found {
		t.Fatalf("hot rows missing numx.mipk id=9000000 x3: %+v", report.HotRows)
	}
	text, stderr, err := executeAnalyzeLikeMain(t, binlog,
		"--format", "text", "--top-transactions", "0", "--top-rows", "0",
		"--include-schema", "numx")
	if err != nil {
		t.Fatalf("hot rows text: %v\n%s", err, stderr)
	}
	if !strings.Contains(text, "numx.mipk id=9000000") {
		t.Fatalf("hot row text missing id=9000000:\n%s", numericSnippet(text, "mipk"))
	}
	numericBanSignExtend(t, "hot-row text", text)
}

func numericBanSignExtend(t *testing.T, where, body string) {
	t.Helper()
	for _, bad := range []string{"4287190080", "4286578688", "4290190080"} {
		if strings.Contains(body, bad) {
			t.Fatalf("%s still has sign-extended MEDIUMINT %s\n%s", where, bad, numericSnippet(body, bad))
		}
	}
}

func numericSnippet(body, needle string) string {
	i := strings.Index(body, needle)
	if i < 0 {
		if len(body) > 400 {
			return body[:400]
		}
		return body
	}
	start := i - 80
	if start < 0 {
		start = 0
	}
	end := i + 120
	if end > len(body) {
		end = len(body)
	}
	return body[start:end]
}

// numericViz is table -> key -> column -> text. INSERT after-images only.
func numericViz(t *testing.T, report numericReport) map[string]map[string]map[string]string {
	t.Helper()
	out := map[string]map[string]map[string]string{}
	for _, txn := range report.Transactions {
		for _, row := range txn.Rows {
			if row.Op != "INSERT" || row.Schema != "numx" {
				continue
			}
			cells := map[string]string{}
			for i, name := range row.Columns {
				cells[name] = numericCell(nil)
				if i < len(row.After) {
					cells[name] = numericCell(row.After[i])
				}
			}
			key := cells["id"]
			if key == "" {
				key = cells["m"]
			}
			if key == "" {
				t.Fatalf("%s row has no key: %+v", row.Table, cells)
			}
			if out[row.Table] == nil {
				out[row.Table] = map[string]map[string]string{}
			}
			out[row.Table][key] = cells
		}
	}
	return out
}

func numericCell(v any) string {
	if v == nil {
		return "NULL"
	}
	switch typed := v.(type) {
	case string:
		return typed
	default:
		return fmt.Sprint(typed)
	}
}

func numericCompare(t *testing.T, tables []numericTable, viz map[string]map[string]map[string]string) bool {
	t.Helper()
	var bad []string
	var floats []string
	floatInexact := false
	checked := 0
	for _, tbl := range tables {
		truth := numericTruth(t, tbl)
		got := viz[tbl.name]
		if got == nil {
			bad = append(bad, tbl.name+": no decoded rows")
			continue
		}
		for id, cols := range truth {
			row := got[id]
			if row == nil {
				bad = append(bad, fmt.Sprintf("%s id=%s: missing from analyze", tbl.name, id))
				continue
			}
			for _, col := range tbl.cols {
				if col.kind == numSkip {
					continue
				}
				checked++
				want := cols[col.name]
				have := row[col.name]
				switch col.kind {
				case numFloat, numDouble:
					if numericMarker(have) {
						floatInexact = true
						continue
					}
					if have == "NULL" && want == "NULL" {
						continue
					}
					if ratsEqual(have, want) {
						continue
					}
					floats = append(floats, fmt.Sprintf("%s\t%s\t%s\t%s\t%s", tbl.name, id, col.name, floatCast(col.kind), have))
				case numText:
					if have != want {
						bad = append(bad, fmt.Sprintf("%s %s=%s %s: mysql %q viz %q", tbl.name, tbl.key, id, col.name, want, have))
					}
				default:
					if numericMarker(have) {
						bad = append(bad, fmt.Sprintf("%s %s=%s %s: marker %s for a value MySQL holds as %s", tbl.name, tbl.key, id, col.name, have, want))
						continue
					}
					if !ratsEqual(have, want) {
						bad = append(bad, fmt.Sprintf("%s %s=%s %s: mysql %q viz %q", tbl.name, tbl.key, id, col.name, want, have))
					}
				}
			}
		}
	}
	bad = append(bad, numericFloatEqual(t, floats)...)
	if len(bad) > 0 {
		if len(bad) > 30 {
			bad = append(bad[:30], fmt.Sprintf("... %d more", len(bad)-30))
		}
		t.Fatalf("numeric decode mismatch:\n%s", strings.Join(bad, "\n"))
	}
	if checked == 0 {
		t.Fatal("numeric matrix checked no values")
	}
	t.Logf("checked %d numeric values", checked)
	return floatInexact
}

func numericTruth(t *testing.T, tbl numericTable) map[string]map[string]string {
	t.Helper()
	var exprs []string
	for _, col := range tbl.cols {
		if col.kind == numSkip {
			continue
		}
		exprs = append(exprs, numericSelectExpr(col))
	}
	query := "SELECT " + strings.Join(exprs, ", ") + " FROM numx.`" + tbl.name + "` ORDER BY `" + tbl.key + "`"
	raw := numericMySQL(t, query)
	out := map[string]map[string]string{}
	names := numericCheckedNames(tbl)
	for _, line := range strings.Split(strings.TrimRight(raw, "\n"), "\n") {
		if line == "" {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != len(names) {
			t.Fatalf("%s select fields %d want %d: %q", tbl.name, len(fields), len(names), line)
		}
		row := map[string]string{}
		for i, name := range names {
			row[name] = fields[i]
		}
		out[row[tbl.key]] = row
	}
	return out
}

func numericCheckedNames(tbl numericTable) []string {
	var names []string
	for _, col := range tbl.cols {
		if col.kind == numSkip {
			continue
		}
		names = append(names, col.name)
	}
	return names
}

func numericSelectExpr(col numericCol) string {
	switch col.kind {
	case numBit:
		return fmt.Sprintf("IF(`%s` IS NULL,'NULL',CONV(HEX(`%s`),16,10))", col.name, col.name)
	case numText:
		return fmt.Sprintf("IF(`%s` IS NULL,'NULL',`%s`)", col.name, col.name)
	default:
		return fmt.Sprintf("IF(`%s` IS NULL,'NULL',CAST(`%s` AS CHAR))", col.name, col.name)
	}
}

func floatCast(kind numericKind) string {
	if kind == numFloat {
		return "FLOAT"
	}
	return "DOUBLE"
}

func numericMarker(text string) bool {
	return strings.HasPrefix(text, "<") && strings.HasSuffix(text, ">")
}

func ratsEqual(a, b string) bool {
	if a == "NULL" || b == "NULL" {
		return a == b
	}
	left, okL := new(big.Rat).SetString(a)
	right, okR := new(big.Rat).SetString(b)
	if !okL || !okR {
		return false
	}
	return left.Cmp(right) == 0
}

func numericFloatEqual(t *testing.T, rows []string) []string {
	t.Helper()
	if len(rows) == 0 {
		return nil
	}
	var parts []string
	for i, row := range rows {
		fields := strings.Split(row, "\t")
		table, id, col, cast, viz := fields[0], fields[1], fields[2], fields[3], fields[4]
		if strings.ContainsAny(viz, "'\\") {
			return []string{fmt.Sprintf("%s.%s %s viz %q is not a float literal", table, id, col, viz)}
		}
		parts = append(parts, fmt.Sprintf(
			"SELECT '%d', IF((SELECT `%s` FROM numx.`%s` WHERE `%s`=%s) <=> CAST('%s' AS %s), '1', '0')",
			i, col, table, numericKey(table), id, viz, cast))
	}
	raw := numericMySQL(t, strings.Join(parts, " UNION ALL "))
	var bad []string
	lines := strings.Split(strings.TrimRight(raw, "\n"), "\n")
	if len(lines) != len(rows) {
		return []string{fmt.Sprintf("float equality returned %d lines for %d checks:\n%s", len(lines), len(rows), raw)}
	}
	for i, line := range lines {
		fields := strings.Fields(line)
		if len(fields) != 2 || fields[1] != "1" {
			bad = append(bad, "float "+rows[i]+" mysql equality "+line)
		}
	}
	return bad
}

func numericKey(table string) string {
	if table == "minopk" {
		return "m"
	}
	return "id"
}

var (
	numericInsertRE = regexp.MustCompile("^### INSERT INTO `([^`]+)`\\.`([^`]+)`")
	numericFieldRE  = regexp.MustCompile(`^###\s+@(\d+)=(.*)$`)
)

func numericCrossCheck(t *testing.T, path string, tables []numericTable, viz map[string]map[string]map[string]string) {
	t.Helper()
	cmd := exec.Command("mysqlbinlog", "--no-defaults", "-vv", "--base64-output=DECODE-ROWS", path)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("mysqlbinlog: %v\n%s", err, out)
	}
	byName := map[string]numericTable{}
	for _, tbl := range tables {
		byName[tbl.name] = tbl
	}
	var bad []string
	var table string
	vals := map[int]string{}
	flush := func() {
		if table == "" || len(vals) == 0 {
			vals = map[int]string{}
			return
		}
		tbl, ok := byName[table]
		if !ok {
			vals = map[int]string{}
			return
		}
		got := map[string]string{}
		for i, col := range tbl.cols {
			text, ok := vals[i+1]
			if !ok {
				continue
			}
			got[col.name] = text
		}
		id := got[tbl.key]
		row := viz[table][id]
		if row == nil {
			bad = append(bad, fmt.Sprintf("mysqlbinlog %s %s=%s not in analyze", table, tbl.key, id))
			vals = map[int]string{}
			return
		}
		for _, col := range tbl.cols {
			if col.kind == numSkip || col.kind == numText || col.kind == numFloat || col.kind == numDouble {
				continue
			}
			want := got[col.name]
			have := row[col.name]
			if want == "" || numericMarker(have) {
				continue
			}
			// mysqlbinlog adds 1900 to a zero YEAR byte. MySQL stores 0000.
			if col.kind == numYear && have == "0" && (want == "1900" || want == "0000" || want == "0") {
				continue
			}
			if !ratsEqual(have, want) {
				bad = append(bad, fmt.Sprintf("mysqlbinlog %s %s=%s %s: binlog %q viz %q", table, tbl.key, id, col.name, want, have))
			}
		}
		vals = map[int]string{}
	}
	for _, line := range strings.Split(string(out), "\n") {
		if m := numericInsertRE.FindStringSubmatch(line); m != nil {
			flush()
			if m[1] == "numx" {
				table = m[2]
			} else {
				table = ""
			}
			continue
		}
		if m := numericFieldRE.FindStringSubmatch(line); m != nil && table != "" {
			n := 0
			if count, err := fmt.Sscanf(m[1], "%d", &n); err != nil || count != 1 {
				t.Fatalf("parse numeric column %q: count=%d error=%v", m[1], count, err)
			}
			tbl := byName[table]
			var col numericCol
			if n >= 1 && n <= len(tbl.cols) {
				col = tbl.cols[n-1]
			}
			text, ok := numericBinlogHeld(m[2], col.unsigned && col.kind != numYear)
			if ok {
				vals[n] = text
			}
		}
	}
	flush()
	if len(bad) > 0 {
		if len(bad) > 20 {
			bad = append(bad[:20], fmt.Sprintf("... %d more", len(bad)-20))
		}
		t.Fatalf("mysqlbinlog cross-check:\n%s", strings.Join(bad, "\n"))
	}
}

func numericBinlogHeld(raw string, unsigned bool) (string, bool) {
	if i := strings.Index(raw, " /*"); i >= 0 {
		raw = raw[:i]
	}
	raw = strings.TrimSpace(raw)
	if raw == "NULL" || strings.HasPrefix(raw, "NULL") {
		return "NULL", true
	}
	if strings.HasPrefix(raw, "'") || strings.HasPrefix(raw, "b'") {
		return "", false
	}
	signed := raw
	wide := ""
	if i := strings.Index(raw, " ("); i >= 0 {
		signed = strings.TrimSpace(raw[:i])
		wide = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(raw[i+2:]), ")"))
	}
	if unsigned && wide != "" {
		return wide, true
	}
	return signed, true
}

func numericMySQL(t *testing.T, stdin string) string {
	t.Helper()
	base := strings.Fields(os.Getenv("BINLOGVIZ_MYSQL"))
	if len(base) == 0 {
		base = []string{"sudo", "mysql"}
	}
	args := append(append([]string{}, base[1:]...), "--default-character-set=utf8mb4", "-N", "--batch")
	cmd := exec.Command(base[0], args...)
	cmd.Stdin = strings.NewReader(stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		snippet := stdin
		if len(snippet) > 1500 {
			snippet = snippet[:1500] + "\n..."
		}
		t.Fatalf("mysql: %v\nstderr:\n%s\nstdout:\n%s\nSQL:\n%s", err, stderr.String(), stdout.String(), snippet)
	}
	return stdout.String()
}

func numericClosedBinlog(t *testing.T) string {
	t.Helper()
	numericMySQL(t, "FLUSH LOGS")
	datadir := strings.TrimSpace(numericMySQL(t, "SELECT @@datadir"))
	names := binlogNames(t, numericMySQL(t, "SHOW BINARY LOGS"))
	name := names[len(names)-2]
	dst := filepath.Join(t.TempDir(), name)
	e2eCopy(t, strings.TrimRight(datadir, "/")+"/"+name, dst)
	return dst
}
