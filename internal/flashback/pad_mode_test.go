package flashback_test

import (
	"strings"
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/flashback"
	"binlogviz/internal/model"
)

// The header must strip PAD_CHAR_TO_FULL_LENGTH before CREATE PROCEDURE, and
// a keyed UPDATE or DELETE undo must be marked so a 0-row match cannot commit.
func TestFlashbackStripsPadAndMarksKeyedUndos(t *testing.T) {
	sql := flashSQL(t, flashback.Options{},
		flashRow("UPDATE", false, []int{0}),
		flashRow("DELETE", false, []int{0}),
		flashRow("INSERT", false, []int{0}),
	)
	const strip = "SET @binlogviz_saved_mode = @@SESSION.sql_mode, SESSION sql_mode = CONCAT_WS(',', NULLIF(TRIM(BOTH ',' FROM REPLACE(REPLACE(@@SESSION.sql_mode, 'PAD_CHAR_TO_FULL_LENGTH', ''), 'NO_BACKSLASH_ESCAPES', '')), ''), 'NO_AUTO_VALUE_ON_ZERO')"
	if !strings.Contains(sql, strip) {
		t.Fatalf("header does not configure PAD_CHAR_TO_FULL_LENGTH/NO_BACKSLASH_ESCAPES/NO_AUTO_VALUE_ON_ZERO:\n%s", sql)
	}
	if strings.Contains(sql, "binlogviz: undo committed") || !strings.Contains(sql, `'undo committed, '`) {
		t.Fatal("commit marker must be assembled from pieces")
	}
	if !strings.Contains(sql, `E\nUPDATE`) || !strings.Contains(sql, `E\nDELETE`) {
		t.Fatalf("keyed UPDATE/DELETE undo is not required to affect one row:\n%s", sql)
	}
	if !strings.Contains(sql, `T\nINSERT`) {
		t.Fatalf("INSERT undo should be counted and not required to match one row:\n%s", sql)
	}
	if strings.Contains(sql, `E\nINSERT`) {
		t.Fatal("INSERT undo must not require one row")
	}

	guarded := flashSQL(t, flashback.Options{Conflict: "guard"}, flashRow("UPDATE", false, []int{0}))
	if strings.Contains(guarded, `E\nUPDATE`) || strings.Contains(guarded, `T\nUPDATE`) || !strings.Contains(guarded, `G\nUPDATE`) {
		t.Fatal("--conflict guard must be its own row check")
	}
	noPK := flashSQL(t, flashback.Options{}, flashRow("UPDATE", true, nil))
	if !strings.Contains(noPK, `E\nUPDATE`) || strings.Contains(noPK, `T\nUPDATE`) {
		t.Fatal("a no-PK UPDATE undo must affect exactly one row")
	}
	guardInsert := flashSQL(t, flashback.Options{Conflict: "guard"}, flashRow("DELETE", true, nil))
	if !strings.Contains(guardInsert, "NOT EXISTS (SELECT 1 FROM `shop`.`c` WHERE `k` <=> \\'k4\\' AND `v` <=> 4)") || !strings.Contains(guardInsert, `G\nINSERT`) {
		t.Fatalf("a no-PK guard insert must check the image before inserting:\n%s", guardInsert)
	}
	plainInsert := flashSQL(t, flashback.Options{}, flashRow("DELETE", true, nil))
	if strings.Contains(plainInsert, "FROM DUAL WHERE NOT EXISTS") {
		t.Fatal("a refuse no-PK insert is not a guard check")
	}
}

func flashRow(op string, noPK bool, pk []int) model.FlashRow {
	return model.FlashRow{
		Schema: "shop", Table: "c", Op: op, NoPK: noPK, PK: pk,
		Columns: []string{"k", "v"},
		Before:  []string{"'k4'", "4"},
		After:   []string{"'k4'", "104"},
	}
}

func flashSQL(t *testing.T, popts flashback.Options, rows ...model.FlashRow) string {
	t.Helper()
	a, plan := flashRun(t, analyzer.Options{}, popts)
	base := time.Date(2026, 10, 19, 12, 0, 0, 0, time.UTC)
	ev := model.NormalizedEvent{
		Timestamp: base, EventType: "ROWS", Operation: "UPDATE", Schema: "shop", Table: "c",
		BinlogPath: "mysql-bin.000001", PositionStart: 10, PositionEnd: 40,
		FlashRows: rows,
	}
	if err := a.Consume(ev); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Finalize(); err != nil {
		t.Fatal(err)
	}
	sql, err := plan.SQL()
	if err != nil {
		t.Fatal(err)
	}
	return sql
}
