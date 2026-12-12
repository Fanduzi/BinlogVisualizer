package flashback_test

import (
	"testing"
	"time"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/flashback"
	"binlogviz/internal/model"
	"binlogviz/internal/mysqlexpr"
)

func feedXA(t *testing.T, aopts analyzer.Options, popts flashback.Options, events ...model.NormalizedEvent) *flashback.Planner {
	t.Helper()
	a, plan := flashRun(t, aopts, popts)
	base := time.Date(2026, 10, 14, 6, 5, 6, 0, time.UTC)
	pos := int64(4)
	for _, ev := range events {
		ev.Timestamp = base
		ev.BinlogPath = "mysql-bin.000001"
		ev.PositionStart = pos
		pos += 40
		ev.PositionEnd = pos
		if err := a.Consume(ev); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.Finalize(); err != nil {
		t.Fatal(err)
	}
	return plan
}

func heapDelete(val string) model.FlashRow {
	return model.FlashRow{
		Schema: "s", Table: "heap", Op: "DELETE",
		Columns: []string{"v"},
		Cols:    []model.FlashCol{{Base: "varchar", Charset: "utf8mb4"}},
		Before:  []string{val},
		NoPK:    true,
	}
}

func TestFlashbackDiscardsRolledBackXA(t *testing.T) {
	plan := feedXA(t, analyzer.Options{}, flashback.Options{},
		model.NormalizedEvent{EventType: "GTID", GTID: conflictUUID + ":1"},
		model.NormalizedEvent{EventType: "XA_START", XAXID: "'x'", QuerySQL: "XA START 'x'"},
		model.NormalizedEvent{EventType: "ROWS", Operation: "DELETE", Schema: "s", Table: "heap", RowCount: 1, FlashRows: []model.FlashRow{heapDelete("'gone'")}},
		model.NormalizedEvent{EventType: "XA_END", XAXID: "'x'", QuerySQL: "XA END 'x'"},
		model.NormalizedEvent{EventType: "XA_PREPARE", XAXID: "X'78',X'',1"},
		model.NormalizedEvent{EventType: "GTID", GTID: conflictUUID + ":2"},
		model.NormalizedEvent{EventType: "XA_ROLLBACK", XAXID: "X'78',X'',1", QuerySQL: "XA ROLLBACK X'78',X'',1"},
	)
	rows, err := plan.Prepare()
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	if rows != 0 {
		t.Fatalf("rolled-back XA kept %d rows, want 0", rows)
	}
}

func TestFlashbackKeepsCommittedXAAndRefusesUnresolvedPrepare(t *testing.T) {
	// Committed XA is kept (including XID syntax normalization across 'x' and X'78',X'',1).
	committed := feedXA(t, analyzer.Options{}, flashback.Options{},
		model.NormalizedEvent{EventType: "GTID", GTID: conflictUUID + ":1"},
		model.NormalizedEvent{EventType: "XA_START", XAXID: "'x'", QuerySQL: "XA START 'x'"},
		model.NormalizedEvent{EventType: "ROWS", Operation: "DELETE", Schema: "s", Table: "heap", RowCount: 1, FlashRows: []model.FlashRow{heapDelete("'kept'")}},
		model.NormalizedEvent{EventType: "XA_END", XAXID: "'x'", QuerySQL: "XA END 'x'"},
		model.NormalizedEvent{EventType: "XA_PREPARE", XAXID: "X'78',X'',1"},
		model.NormalizedEvent{EventType: "GTID", GTID: conflictUUID + ":2"},
		model.NormalizedEvent{EventType: "XA_COMMIT", XAXID: "X'78',X'',1", QuerySQL: "XA COMMIT X'78',X'',1"},
	)
	sql, err := committed.SQL()
	if err != nil {
		t.Fatalf("committed XA failed: %v", err)
	}
	if !scriptHas(sql, "INSERT INTO `s`.`heap` (`v`) VALUES ('kept')") {
		t.Fatalf("committed XA missing undo:\n%s", sql)
	}

	// Unresolved XA PREPARE at EOF must refuse with exit-6 xa_unresolved.
	unresolved := feedXA(t, analyzer.Options{}, flashback.Options{},
		model.NormalizedEvent{EventType: "GTID", GTID: conflictUUID + ":1"},
		model.NormalizedEvent{EventType: "XA_START", XAXID: "'y'", QuerySQL: "XA START 'y'"},
		model.NormalizedEvent{EventType: "ROWS", Operation: "DELETE", Schema: "s", Table: "heap", RowCount: 1, FlashRows: []model.FlashRow{heapDelete("'pending'")}},
		model.NormalizedEvent{EventType: "XA_END", XAXID: "'y'", QuerySQL: "XA END 'y'"},
		model.NormalizedEvent{EventType: "XA_PREPARE", XAXID: "X'79',X'',1"},
	)
	sql, err = unresolved.SQL()
	if err == nil || sql != "" {
		t.Fatalf("unresolved XA should refuse: sql=%q err=%v", sql, err)
	}
	if reason, _, ok := flashback.RefusalDetails(err); !ok || reason != "xa_unresolved" {
		t.Fatalf("want xa_unresolved refusal, got %v", err)
	}
}

func TestFlashbackXAReusedXIDAndRolledBackConflictCleanup(t *testing.T) {
	// Same XID committed once then rolled back once: only the committed row is
	// undone, and a rolled-back XA touching a selected key does not fabricate
	// a conflict.
	plan := feedXA(t, analyzer.Options{}, flashback.Options{},
		model.NormalizedEvent{EventType: "GTID", GTID: conflictUUID + ":1"},
		model.NormalizedEvent{EventType: "XA_START", XAXID: "'dup'", QuerySQL: "XA START 'dup'"},
		model.NormalizedEvent{EventType: "ROWS", Operation: "UPDATE", Schema: "shop", Table: "orders", RowCount: 1, FlashRows: []model.FlashRow{orderUpdate("1", "10", "20")}},
		model.NormalizedEvent{EventType: "XA_END", XAXID: "'dup'", QuerySQL: "XA END 'dup'"},
		model.NormalizedEvent{EventType: "XA_PREPARE", XAXID: "'dup'"},
		model.NormalizedEvent{EventType: "GTID", GTID: conflictUUID + ":2"},
		model.NormalizedEvent{EventType: "XA_COMMIT", XAXID: "'dup'", QuerySQL: "XA COMMIT 'dup'"},
		model.NormalizedEvent{EventType: "GTID", GTID: conflictUUID + ":3"},
		model.NormalizedEvent{EventType: "XA_START", XAXID: "'dup'", QuerySQL: "XA START 'dup'"},
		model.NormalizedEvent{EventType: "ROWS", Operation: "UPDATE", Schema: "shop", Table: "orders", RowCount: 1, FlashRows: []model.FlashRow{orderUpdate("1", "20", "30")}},
		model.NormalizedEvent{EventType: "XA_END", XAXID: "'dup'", QuerySQL: "XA END 'dup'"},
		model.NormalizedEvent{EventType: "XA_PREPARE", XAXID: "'dup'"},
		model.NormalizedEvent{EventType: "GTID", GTID: conflictUUID + ":4"},
		model.NormalizedEvent{EventType: "XA_ROLLBACK", XAXID: "'dup'", QuerySQL: "XA ROLLBACK 'dup'"},
	)
	sql, err := plan.SQL()
	if err != nil {
		t.Fatalf("reused XID failed: %v", err)
	}
	if !scriptHas(sql, "SET `id` = 1, `amount` = 10 WHERE `id` <=> 1") || scriptHas(sql, "`amount` = 20") {
		t.Fatalf("wrong undo SQL for reused XID:\n%s", sql)
	}
}

func TestFlashbackKeepsXAOnePhase(t *testing.T) {
	plan := feedXA(t, analyzer.Options{}, flashback.Options{},
		model.NormalizedEvent{EventType: "GTID", GTID: conflictUUID + ":1"},
		model.NormalizedEvent{EventType: "XA_START", XAXID: "'x'", QuerySQL: "XA START 'x'"},
		model.NormalizedEvent{EventType: "ROWS", Operation: "DELETE", Schema: "s", Table: "heap", RowCount: 1, FlashRows: []model.FlashRow{heapDelete("'kept'")}},
		model.NormalizedEvent{EventType: "XA_END", XAXID: "'x'", QuerySQL: "XA END 'x'"},
		model.NormalizedEvent{EventType: "XA_PREPARE", XAXID: "X'78',X'',1", XAOnePhase: true},
	)
	sql, err := plan.SQL()
	if err != nil {
		t.Fatalf("one-phase XA failed: %v", err)
	}
	if !scriptHas(sql, "INSERT INTO `s`.`heap` (`v`) VALUES ('kept')") {
		t.Fatalf("one-phase XA missing undo:\n%s", sql)
	}
}

func TestFlashbackMariaDBXAWithoutXAStart(t *testing.T) {
	// MariaDB embeds XA START in MARIADB_GTID_EVENT, so ROWS arrive before
	// XA_PREPARE/XA_END. Rolled-back branches must still be discarded,
	// unresolved prepares refused, committed branches kept, and a rolled-back
	// MariaDB XA touching a selected non-XA key must not fabricate a conflict.
	rolledBack := feedXA(t, analyzer.Options{}, flashback.Options{},
		model.NormalizedEvent{EventType: "GTID", GTID: "0-1-1"},
		model.NormalizedEvent{EventType: "ROWS", Operation: "DELETE", Schema: "s", Table: "heap", RowCount: 1, FlashRows: []model.FlashRow{heapDelete("'rb'")}},
		model.NormalizedEvent{EventType: "XA_PREPARE", XAXID: "X'6d',X'',1"},
		model.NormalizedEvent{EventType: "GTID", GTID: "0-1-2"},
		model.NormalizedEvent{EventType: "XA_ROLLBACK", XAXID: "X'6d',X'',1", QuerySQL: "XA ROLLBACK X'6d',X'',1"},
	)
	if rows, err := rolledBack.Prepare(); err != nil || rows != 0 {
		t.Fatalf("MariaDB rolled-back XA: rows=%d err=%v, want 0 nil", rows, err)
	}

	unresolved := feedXA(t, analyzer.Options{}, flashback.Options{},
		model.NormalizedEvent{EventType: "GTID", GTID: "0-1-1"},
		model.NormalizedEvent{EventType: "ROWS", Operation: "DELETE", Schema: "s", Table: "heap", RowCount: 1, FlashRows: []model.FlashRow{heapDelete("'open'")}},
		model.NormalizedEvent{EventType: "XA_PREPARE", XAXID: "X'6f',X'',1"},
	)
	if sql, err := unresolved.SQL(); err == nil || sql != "" {
		t.Fatalf("MariaDB unresolved XA should refuse: sql=%q err=%v", sql, err)
	} else if reason, _, ok := flashback.RefusalDetails(err); !ok || reason != "xa_unresolved" {
		t.Fatalf("want xa_unresolved refusal, got %v", err)
	}

	// Non-XA selected txn (before amount=10) followed by a rolled-back MariaDB
	// XA on the same key (before amount=20, excluded by --where) must neither
	// undo the XA nor report a conflict.
	w, err := mysqlexpr.CompileWhere("amount = 10")
	if err != nil {
		t.Fatal(err)
	}
	noFalseConflict := feedXA(t, analyzer.Options{}, flashback.Options{Where: w},
		model.NormalizedEvent{EventType: "GTID", GTID: "0-1-1"},
		model.NormalizedEvent{EventType: "BEGIN"},
		model.NormalizedEvent{EventType: "ROWS", Operation: "UPDATE", Schema: "shop", Table: "orders", RowCount: 1, FlashRows: []model.FlashRow{orderUpdate("1", "10", "20")}},
		model.NormalizedEvent{EventType: "XID"},
		model.NormalizedEvent{EventType: "GTID", GTID: "0-1-2"},
		model.NormalizedEvent{EventType: "ROWS", Operation: "UPDATE", Schema: "shop", Table: "orders", RowCount: 1, FlashRows: []model.FlashRow{orderUpdate("1", "20", "30")}},
		model.NormalizedEvent{EventType: "XA_PREPARE", XAXID: "X'72',X'',1"},
		model.NormalizedEvent{EventType: "GTID", GTID: "0-1-3"},
		model.NormalizedEvent{EventType: "XA_ROLLBACK", XAXID: "X'72',X'',1", QuerySQL: "XA ROLLBACK X'72',X'',1"},
	)
	sql, err := noFalseConflict.SQL()
	if err != nil {
		t.Fatalf("rolled-back MariaDB XA fabricated conflict or error: %v", err)
	}
	if !scriptHas(sql, "SET `id` = 1, `amount` = 10 WHERE `id` <=> 1") || scriptHas(sql, "`amount` = 20") {
		t.Fatalf("unexpected undo SQL:\n%s", sql)
	}
}
