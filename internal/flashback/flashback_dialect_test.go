package flashback_test

import (
	"strings"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/flashback"
	"binlogviz/internal/guard"
	"binlogviz/internal/model"
)

// flavorEvents is one row event from a server of the given flavor.
func flavorEvents(flavor, binlog string) []model.NormalizedEvent {
	at := time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC)
	base := model.NormalizedEvent{Timestamp: at, BinlogPath: binlog, PositionStart: 4, PositionEnd: 14, ServerFlavor: flavor}
	begin := base
	begin.EventType, begin.PositionStart, begin.PositionEnd = "BEGIN", 14, 24
	rows := flashEvent(model.FlashRow{
		Schema: "shop", Table: "t", Op: "UPDATE",
		Columns: []string{"id", "v"}, Cols: intCols(2),
		Before: []string{"1", "1"}, After: []string{"1", "2"}, PK: []int{0},
	})
	rows.ServerFlavor, rows.PositionStart, rows.PositionEnd = flavor, 24, 34
	xid := base
	xid.EventType, xid.PositionStart, xid.PositionEnd = "XID", 34, 44
	return []model.NormalizedEvent{begin, rows, xid}
}

// A MariaDB binlog renders the MariaDB apply dialect and prints no warning; a
// MySQL binlog keeps the MySQL protocol byte for byte (ADR 0034).
func TestFlashbackPicksTheApplyDialect(t *testing.T) {
	for _, tc := range []struct {
		flavor string
		binlog string
		want   guard.Dialect
	}{
		{"mariadb", "mariadb-bin.000001", guard.DialectMariaDB},
		{"mysql", "mysql-bin.000001", guard.DialectMySQL},
		{"", "mysql-bin.000001", guard.DialectMySQL},
	} {
		t.Run(tc.flavor, func(t *testing.T) {
			a, plan := flashRun(t, analyzer.Options{}, flashback.Options{})
			consumeFlash(t, a, flavorEvents(tc.flavor, tc.binlog)...)
			sql, err := plan.SQL()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := guard.Verify(strings.NewReader(sql)); err != nil {
				t.Fatalf("verify: %v\n%s", err, sql)
			}
			mariaSQL := strings.Contains(sql, "GET DIAGNOSTICS @binlogviz_ncond = NUMBER;") && !strings.Contains(sql, "GET STACKED DIAGNOSTICS")
			wantMaria := tc.want == guard.DialectMariaDB
			if mariaSQL != wantMaria {
				t.Fatalf("MariaDB SQL = %v, want %v\n%s", mariaSQL, wantMaria, sql)
			}
			if stop := guard.MySQLStopSQL(); wantMaria != strings.Contains(sql, stop) {
				t.Fatalf("cross-flavor stop for %v wrong:\n%s", tc.want, sql)
			}
			if stop := guard.MariaDBStopSQL(); wantMaria == strings.Contains(sql, stop) {
				t.Fatalf("wrong stop piece for %v:\n%s", tc.want, sql)
			}
			for _, w := range plan.Warnings() {
				if strings.Contains(w, "MariaDB") {
					t.Fatalf("MariaDB apply warning is back: %s", w)
				}
			}
		})
	}
}
