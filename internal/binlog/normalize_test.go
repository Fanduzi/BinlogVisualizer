// Package binlog verifies raw binlog normalization into analyzer-facing events.
package binlog

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"binlogviz/internal/model"

	"github.com/go-mysql-org/go-mysql/replication"
)

func TestNormalizeGTIDKeepsCommitTimestamps(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType:                kindGTID,
		GTID:                     "24bc7852-9cb7-11ee-8089-0242ac120002:7",
		OriginalCommitTimestamp:  11,
		ImmediateCommitTimestamp: 19,
	})
	if err != nil || ev == nil {
		t.Fatalf("normalize: %v ev=%v", err, ev)
	}
	if ev.EventType != "GTID" || ev.OriginalCommitUs != 11 || ev.ImmediateCommitUs != 19 {
		t.Fatalf("event=%+v", ev)
	}
	absent, err := testNormalizeRawEvent(RawEvent{EventType: kindGTID, GTID: "24bc7852-9cb7-11ee-8089-0242ac120002:8"})
	if err != nil || absent == nil || absent.OriginalCommitUs != 0 || absent.ImmediateCommitUs != 0 {
		t.Fatalf("absent timestamps=%+v err=%v", absent, err)
	}
}

func TestNormalizeWriteRowsEvent(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "WRITE_ROWS",
		Schema:    "shop",
		Table:     "orders",
		RowCount:  3,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.Operation != "INSERT" || ev.RowCount != 3 {
		t.Fatalf("unexpected normalized event: %+v", ev)
	}
}

func TestNormalizeUpdateRowsEventCorrectsRowCount(t *testing.T) {
	// UPDATE_ROWS already has correct RowCount from parser (rows/2)
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "UPDATE_ROWS",
		Schema:    "shop",
		Table:     "orders",
		RowCount:  5, // already corrected by parser
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.Operation != "UPDATE" || ev.RowCount != 5 {
		t.Fatalf("unexpected normalized event: %+v", ev)
	}
}

func TestNormalizePartialUpdateRowsAsUpdate(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{EventType: canonicalEventType(replication.PARTIAL_UPDATE_ROWS_EVENT), RowCount: 2})
	if err != nil {
		t.Fatal(err)
	}
	if ev == nil || ev.EventType != "ROWS" || ev.Operation != "UPDATE" || ev.RowCount != 2 {
		t.Fatalf("partial-update normalized=%+v, want ROWS UPDATE with 2 rows", ev)
	}
}

func TestNormalizeDeleteRowsEvent(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "DELETE_ROWS",
		Schema:    "shop",
		Table:     "orders",
		RowCount:  2,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.Operation != "DELETE" || ev.RowCount != 2 {
		t.Fatalf("unexpected normalized event: %+v", ev)
	}
}

func TestNormalizeQueryBeginEvent(t *testing.T) {
	ts := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	ev, err := testNormalizeRawEvent(RawEvent{
		Timestamp: ts,
		EventType: "QUERY",
		Query:     "BEGIN",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "BEGIN" {
		t.Fatalf("expected BEGIN event type, got: %s", ev.EventType)
	}
}

func TestNormalizeQueryCommitEvent(t *testing.T) {
	ts := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	ev, err := testNormalizeRawEvent(RawEvent{
		Timestamp: ts,
		EventType: "QUERY",
		Query:     "COMMIT",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "COMMIT" {
		t.Fatalf("expected COMMIT event type, got: %s", ev.EventType)
	}
}

func TestNormalizePlainRollback(t *testing.T) {
	for _, query := range []string{"ROLLBACK", "rollback", "ROLLBACK WORK", "ROLLBACK;"} {
		t.Run(query, func(t *testing.T) {
			ev, err := testNormalizeRawEvent(RawEvent{EventType: "QUERY", Query: query})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if ev == nil || ev.EventType != "ROLLBACK" {
				t.Fatalf("expected ROLLBACK event, got %+v", ev)
			}
		})
	}

	ev, err := testNormalizeRawEvent(RawEvent{EventType: "QUERY", Query: "ROLLBACK TO SAVEPOINT s1"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev == nil || ev.EventType != "UNCLASSIFIED_QUERY" {
		t.Fatalf("ROLLBACK TO SAVEPOINT must stay unclassified, got %+v", ev)
	}
	if IsIgnoredQueryEvent(RawEvent{EventType: "QUERY", Query: "ROLLBACK TO SAVEPOINT s1"}) {
		t.Fatal("ROLLBACK TO SAVEPOINT must not be Ignored QUERY")
	}
}

func TestIsIgnoredQueryEvent(t *testing.T) {
	if !IsIgnoredQueryEvent(RawEvent{EventType: "QUERY", Query: "SET timestamp=1710000000"}) {
		t.Fatal("SET timestamp must be an Ignored QUERY event")
	}
	if IsIgnoredQueryEvent(RawEvent{EventType: "QUERY", Query: "SET ROLE ALL"}) {
		t.Fatal("SET ROLE must not be Ignored QUERY")
	}
	if IsIgnoredQueryEvent(RawEvent{EventType: "QUERY", Query: "SET PASSWORD FOR 'm2'@'%' = PASSWORD('a1')"}) {
		t.Fatal("SET PASSWORD must not be Ignored QUERY")
	}
	if IsIgnoredQueryEvent(RawEvent{EventType: "GTID", Query: "SET timestamp=1710000000"}) {
		t.Fatal("non-QUERY events are not Ignored QUERY events")
	}
	ev, err := testNormalizeRawEvent(RawEvent{EventType: "QUERY", Query: "SET PASSWORD FOR 'm2'@'%' = PASSWORD('a1')"})
	if err != nil || ev == nil || ev.EventType != "DDL" {
		t.Fatalf("SET PASSWORD must be DDL, err=%v ev=%+v", err, ev)
	}
}

func TestNormalizeMariaDBXAQueries(t *testing.T) {
	tests := []struct {
		query     string
		eventType string
	}{
		{query: "XA START 'batch-57'", eventType: "XA_START"},
		{query: "XA BEGIN 'batch-57'", eventType: "XA_START"},
		{query: "XA END 'batch-57'", eventType: "XA_END"},
		{query: "XA PREPARE 'batch-57'", eventType: "XA_PREPARE"},
		{query: "XA COMMIT 'batch-57'", eventType: "XA_COMMIT"},
		{query: "XA ROLLBACK 'batch-57'", eventType: "XA_ROLLBACK"},
	}

	for _, tt := range tests {
		t.Run(tt.eventType, func(t *testing.T) {
			ev, err := testNormalizeRawEvent(RawEvent{EventType: "QUERY", Query: tt.query})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if ev == nil || ev.EventType != tt.eventType {
				t.Fatalf("expected %s event, got %+v", tt.eventType, ev)
			}
			if ev.XAXID != "'batch-57'" {
				t.Fatalf("expected XA identifier to survive normalization, got %q", ev.XAXID)
			}
		})
	}
}

func TestNormalizeMariaDBXAPrepareLogEvent(t *testing.T) {
	for _, onePhase := range []bool{false, true} {
		ev, err := testNormalizeRawEvent(RawEvent{EventType: "XA_PREPARE", XAXID: "X'7869642d3633',X'',1", XAOnePhase: onePhase})
		if err != nil || ev == nil || ev.EventType != "XA_PREPARE" || ev.XAOnePhase != onePhase {
			t.Fatalf("onePhase=%v: got ev=%+v err=%v", onePhase, ev, err)
		}
	}
}

func TestNormalizeXIDEvent(t *testing.T) {
	ts := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	ev, err := testNormalizeRawEvent(RawEvent{
		Timestamp: ts,
		EventType: "XID",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "XID" {
		t.Fatalf("expected XID event type, got: %s", ev.EventType)
	}
}

func TestNormalizeTableMapEvent(t *testing.T) {
	ts := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	ev, err := testNormalizeRawEvent(RawEvent{
		Timestamp: ts,
		EventType: "TABLE_MAP",
		Schema:    "shop",
		Table:     "orders",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "TABLE_MAP" || ev.Schema != "shop" || ev.Table != "orders" {
		t.Fatalf("unexpected normalized event: %+v", ev)
	}
}

func TestNormalizeSkipUnsupportedEvent(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "FORMAT_DESCRIPTION",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev != nil {
		t.Fatalf("expected nil for unsupported event, got: %+v", ev)
	}
}

func TestNormalizeSkipEmptyEventType(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev != nil {
		t.Fatalf("expected nil for empty event type, got: %+v", ev)
	}
}

func TestNormalizeRawEventIntoSkipsEmptyEventType(t *testing.T) {
	var dst model.NormalizedEvent
	ok, err := testNormalizeRawEventInto(RawEvent{}, &dst)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Fatalf("expected empty event type to be skipped")
	}
}

func TestNormalizeRawEventIntoResetsReusableDestination(t *testing.T) {
	dst := model.NormalizedEvent{
		EventType:      "ROWS_QUERY",
		Operation:      "INSERT",
		QuerySQL:       "stale",
		QueryTruncated: true,
	}

	ok, err := testNormalizeRawEventInto(RawEvent{
		EventType: "WRITE_ROWS",
		Schema:    "shop",
		Table:     "orders",
		RowCount:  3,
	}, &dst)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatal("expected event to be kept")
	}
	if dst.EventType != "ROWS" || dst.Operation != "INSERT" {
		t.Fatalf("unexpected normalized event: %+v", dst)
	}
	if dst.QuerySQL != "" || dst.QueryTruncated {
		t.Fatalf("expected reusable destination to be reset, got %+v", dst)
	}
}

func TestNormalizeRawEventPreservesBinlogMetadata(t *testing.T) {
	ts := time.Date(2026, 3, 15, 14, 10, 26, 0, time.UTC)
	ev, err := testNormalizeRawEvent(RawEvent{
		Timestamp:     ts,
		EventType:     "WRITE_ROWS",
		Schema:        "shop",
		Table:         "orders",
		RowCount:      3,
		BinlogPath:    "mysql-bin.000123",
		PositionStart: 553,
		PositionEnd:   599,
		BinlogBytes:   46,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev == nil {
		t.Fatal("expected normalized event")
	}
	if ev.BinlogPath != "mysql-bin.000123" {
		t.Fatalf("expected BinlogPath to be preserved, got %q", ev.BinlogPath)
	}
	if ev.PositionStart != 553 {
		t.Fatalf("expected PositionStart=553, got %d", ev.PositionStart)
	}
	if ev.PositionEnd != 599 {
		t.Fatalf("expected PositionEnd=599, got %d", ev.PositionEnd)
	}
	if ev.BinlogBytes != 46 {
		t.Fatalf("expected BinlogBytes=46, got %d", ev.BinlogBytes)
	}
}

func TestNormalizeRawEventPreservesTransactionProvenance(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType:     "GTID",
		ServerID:      7,
		ServerVersion: "11.8.3-MariaDB-log",
		ServerFlavor:  "mariadb",
		GTID:          "0-7-1848",
		ThreadID:      1875,
		XID:           "3928",
		ActorUser:     "alice",
		ActorHost:     "db.local",
	})
	if err != nil {
		t.Fatalf("NormalizeRawEvent: %v", err)
	}
	if ev == nil || ev.EventType != "GTID" {
		t.Fatalf("expected normalized GTID event, got %+v", ev)
	}
	if ev.ServerID != 7 || ev.ServerVersion != "11.8.3-MariaDB-log" || ev.ServerFlavor != "mariadb" ||
		ev.GTID != "0-7-1848" || ev.ThreadID != 1875 || ev.XID != "3928" ||
		ev.ActorUser != "alice" || ev.ActorHost != "db.local" {
		t.Fatalf("provenance was not preserved: %+v", ev)
	}
}

func TestNormalizeQueryEventBegin(t *testing.T) {
	ts := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	ev, err := testNormalizeRawEvent(RawEvent{
		Timestamp: ts,
		EventType: "QUERY",
		Query:     "BEGIN",
		Schema:    "testdb",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "BEGIN" {
		t.Fatalf("expected BEGIN event type, got: %s", ev.EventType)
	}
	if ev.Schema != "testdb" {
		t.Fatalf("expected schema testdb, got: %s", ev.Schema)
	}
}

func TestNormalizeQueryEventCommit(t *testing.T) {
	ts := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	ev, err := testNormalizeRawEvent(RawEvent{
		Timestamp: ts,
		EventType: "QUERY",
		Query:     "COMMIT",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "COMMIT" {
		t.Fatalf("expected COMMIT event type, got: %s", ev.EventType)
	}
}

func TestNormalizeXIDEventCamelCase(t *testing.T) {
	ts := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	ev, err := testNormalizeRawEvent(RawEvent{
		Timestamp: ts,
		EventType: "XID",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "XID" {
		t.Fatalf("expected XID event type, got: %s", ev.EventType)
	}
}

func TestNormalizeTableMapEventCamelCase(t *testing.T) {
	ts := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	ev, err := testNormalizeRawEvent(RawEvent{
		Timestamp: ts,
		EventType: "TABLE_MAP",
		Schema:    "testdb",
		Table:     "users",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "TABLE_MAP" || ev.Schema != "testdb" || ev.Table != "users" {
		t.Fatalf("unexpected normalized event: %+v", ev)
	}
}

func TestNormalizeWriteRowsEventV2(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "WRITE_ROWS",
		Schema:    "testdb",
		Table:     "users",
		RowCount:  1,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.Operation != "INSERT" || ev.RowCount != 1 {
		t.Fatalf("unexpected normalized event: %+v", ev)
	}
}

func TestNormalizeUpdateRowsEventV2(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "UPDATE_ROWS",
		Schema:    "testdb",
		Table:     "users",
		RowCount:  2,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.Operation != "UPDATE" || ev.RowCount != 2 {
		t.Fatalf("unexpected normalized event: %+v", ev)
	}
}

func TestNormalizeDeleteRowsEventV2(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "DELETE_ROWS",
		Schema:    "testdb",
		Table:     "users",
		RowCount:  1,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.Operation != "DELETE" || ev.RowCount != 1 {
		t.Fatalf("unexpected normalized event: %+v", ev)
	}
}

// Tests for RowsQueryEvent (original SQL capture)

func TestNormalizeRowsQueryEvent(t *testing.T) {
	ts := time.Date(2026, 3, 15, 10, 0, 0, 0, time.UTC)
	sql := "INSERT INTO users (id, name) VALUES (1, 'Alice')"
	ev, err := testNormalizeRawEvent(RawEvent{
		Timestamp: ts,
		EventType: "ROWS_QUERY",
		QuerySQL:  sql,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "ROWS_QUERY" {
		t.Fatalf("expected ROWS_QUERY event type, got: %s", ev.EventType)
	}
	if ev.QuerySQL != sql {
		t.Fatalf("unexpected QuerySQL: %s", ev.QuerySQL)
	}
	if ev.QueryTruncated {
		t.Fatalf("expected QueryTruncated=false for short query")
	}
	if ev.QueryOriginalBytes != len(sql) {
		t.Fatalf("expected QueryOriginalBytes=%d, got %d", len(sql), ev.QueryOriginalBytes)
	}
}

func TestNormalizeRejectsLegacyGoMysqlTypeNames(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{EventType: "QueryEvent", Query: "BEGIN"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev != nil {
		t.Fatalf("legacy go-mysql String() names must not normalize, got %+v", ev)
	}
}

func TestNormalizeMariaDBLoadDataAnnotation(t *testing.T) {
	query := "LOAD DATA INFILE '/tmp/slow.csv' INTO TABLE dogfood_cut.slow"
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "ROWS_QUERY",
		QuerySQL:  query,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev == nil || ev.EventType != "ROWS_QUERY" || ev.Operation != "LOAD_DATA" {
		t.Fatalf("expected LOAD_DATA row context, got %+v", ev)
	}
	if ev.QuerySQL != query || ev.QueryOriginalBytes != len(query) {
		t.Fatalf("expected annotation SQL to survive normalization, got %+v", ev)
	}
}

func TestNormalizeQueryEventLoadDataUsesRowsQueryPipeline(t *testing.T) {
	query := "  LOAD DATA INFILE '/tmp/slow.csv' INTO TABLE dogfood_cut.slow  "
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "QUERY",
		Query:     query,
		ThreadID:  1875,
	})
	if err != nil {
		t.Fatalf("NormalizeRawEvent: %v", err)
	}
	if ev == nil || ev.EventType != "ROWS_QUERY" || ev.Operation != "LOAD_DATA" {
		t.Fatalf("expected LOAD DATA query context, got %+v", ev)
	}
	if ev.QuerySQL != query || ev.QueryOriginalBytes != len(query) || ev.ThreadID != 1875 {
		t.Fatalf("expected QueryEvent SQL and provenance to enter existing context pipeline, got %+v", ev)
	}
}

func TestNormalizeRowsQueryEventCamelCase(t *testing.T) {
	ts := time.Date(2026, 3, 15, 10, 0, 0, 0, time.UTC)
	ev, err := testNormalizeRawEvent(RawEvent{
		Timestamp: ts,
		EventType: "ROWS_QUERY",
		QuerySQL:  "UPDATE products SET price = 99.99 WHERE id = 42",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "ROWS_QUERY" {
		t.Fatalf("expected ROWS_QUERY event type, got: %s", ev.EventType)
	}
}

func TestNormalizeRowsQueryEventEmptySQL(t *testing.T) {
	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "ROWS_QUERY",
		QuerySQL:  "",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "ROWS_QUERY" {
		t.Fatalf("expected ROWS_QUERY event type, got: %s", ev.EventType)
	}
	if ev.QuerySQL != "" {
		t.Fatalf("expected empty QuerySQL, got: %s", ev.QuerySQL)
	}
}

func TestNormalizeRowsQueryEventTruncation(t *testing.T) {
	// Create a SQL string longer than 4096 bytes
	longSQL := "INSERT INTO big_table VALUES (" + makeLongString(5000) + ")"
	originalBytes := len(longSQL)
	if originalBytes <= 4096 {
		t.Fatalf("test SQL not long enough: %d bytes", originalBytes)
	}

	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "ROWS_QUERY",
		QuerySQL:  longSQL,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.EventType != "ROWS_QUERY" {
		t.Fatalf("expected ROWS_QUERY event type, got: %s", ev.EventType)
	}
	if len(ev.QuerySQL) > 4096 {
		t.Fatalf("expected QuerySQL to be truncated to <=4096 bytes, got: %d", len(ev.QuerySQL))
	}
	if !ev.QueryTruncated {
		t.Fatalf("expected QueryTruncated=true for truncated query")
	}
	// KEY TEST: OriginalBytes must be the ORIGINAL length, not the truncated length
	if ev.QueryOriginalBytes != originalBytes {
		t.Fatalf("expected QueryOriginalBytes=%d (original), got %d", originalBytes, ev.QueryOriginalBytes)
	}
	if ev.QueryOriginalBytes == len(ev.QuerySQL) {
		t.Fatalf("QueryOriginalBytes should NOT equal truncated SQL length %d, but it does", len(ev.QuerySQL))
	}
}

func TestNormalizeRowsQueryEventTruncationUTF8Boundary(t *testing.T) {
	prefix := strings.Repeat("a", model.MaxStoredSQLBytes-1)
	longSQL := prefix + "界suffix"

	ev, err := testNormalizeRawEvent(RawEvent{
		EventType: "ROWS_QUERY",
		QuerySQL:  longSQL,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ev.QuerySQL) > model.MaxStoredSQLBytes {
		t.Fatalf("expected QuerySQL to be truncated to <=%d bytes, got: %d", model.MaxStoredSQLBytes, len(ev.QuerySQL))
	}
	if !utf8.ValidString(ev.QuerySQL) {
		t.Fatalf("expected truncated QuerySQL to remain valid UTF-8, got %q", ev.QuerySQL)
	}
	if strings.Contains(ev.QuerySQL, "界") {
		t.Fatalf("expected partial rune to be removed from truncated QuerySQL, got %q", ev.QuerySQL)
	}
}

func TestNormalizeQueryDDLCreateTableAndDatabase(t *testing.T) {
	createTable, err := testNormalizeRawEvent(RawEvent{
		EventType:     "QUERY",
		Schema:        "testdb",
		Query:         "CREATE TABLE users (\n  id INT PRIMARY KEY,\n  name VARCHAR(100)\n)",
		SQLMode:       4,
		PositionStart: 219,
		PositionEnd:   361,
		BinlogBytes:   142,
		BinlogPath:    "mysql-bin.000004",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if createTable == nil {
		t.Fatal("expected CREATE TABLE Query event to be kept")
	}
	if createTable.EventType != "DDL" {
		t.Fatalf("expected EventType=DDL, got %q", createTable.EventType)
	}
	if !strings.Contains(createTable.QuerySQL, "CREATE TABLE users") {
		t.Fatalf("expected QuerySQL to keep CREATE TABLE text, got %q", createTable.QuerySQL)
	}
	if createTable.SQLMode != 4 {
		t.Fatalf("SQLMode=%d, want the query event sql_mode", createTable.SQLMode)
	}
	if createTable.Schema != "testdb" || createTable.PositionStart != 219 || createTable.BinlogBytes != 142 {
		t.Fatalf("expected schema/positions preserved, got %+v", createTable)
	}

	createDB, err := testNormalizeRawEvent(RawEvent{
		EventType: "QUERY",
		Query:     "CREATE DATABASE IF NOT EXISTS dogfood",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if createDB == nil || createDB.EventType != "DDL" {
		t.Fatalf("expected CREATE DATABASE to be kept as DDL, got %+v", createDB)
	}
}

func TestNormalizeQueryDDLGrantAndCreateUser(t *testing.T) {
	grant, err := testNormalizeRawEvent(RawEvent{
		EventType: "QUERY",
		Query:     "GRANT REPLICATION SLAVE ON *.* TO 'repl'@'127.0.0.1'",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if grant == nil || grant.EventType != "DDL" {
		t.Fatalf("expected GRANT to be kept as DDL, got %+v", grant)
	}

	createUser, err := testNormalizeRawEvent(RawEvent{
		EventType: "QUERY",
		Query:     "CREATE USER 'repl'@'%'",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if createUser == nil || createUser.EventType != "DDL" {
		t.Fatalf("expected CREATE USER to be kept as DDL, got %+v", createUser)
	}

	revoke, err := testNormalizeRawEvent(RawEvent{
		EventType: "QUERY",
		Query:     "REVOKE ALL PRIVILEGES ON *.* FROM 'repl'@'%'",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if revoke == nil || revoke.EventType != "DDL" {
		t.Fatalf("expected REVOKE to be kept as DDL, got %+v", revoke)
	}
}

func TestNormalizeIndependentAdminQueriesAreAdminNotDDL(t *testing.T) {
	queries := []string{
		"ANALYZE TABLE app.orders",
		"OPTIMIZE TABLE app.orders",
		"FLUSH PRIVILEGES",
		"FLUSH PRIVILEGES;",
		"FLUSH TABLES",
		"FLUSH TABLES;",
		"SET DEFAULT ROLE admin TO 'app'@'%'",
		"SET ROLE ALL",
		"SET ROLE ALL;",
		"SET ROLE app_read",
		"CHECK TABLE app.orders",
		"check table testdb.users",
	}
	for _, query := range queries {
		ev, err := testNormalizeRawEvent(RawEvent{EventType: "QUERY", Query: query, ServerFlavor: "mysql"})
		if err != nil {
			t.Fatalf("normalize %q: %v", query, err)
		}
		if ev == nil || ev.EventType != "ADMIN" {
			t.Fatalf("expected ADMIN for %q, got %+v", query, ev)
		}
		if ev.EventType == "DDL" {
			t.Fatalf("admin query %q must not be classified as DDL", query)
		}
	}

	for _, query := range []string{"FLUSH TABLES WITH READ LOCK", "FLUSH TABLES testdb.users"} {
		ev, err := testNormalizeRawEvent(RawEvent{EventType: "QUERY", Query: query, ServerFlavor: "mysql"})
		if err != nil {
			t.Fatalf("normalize %q: %v", query, err)
		}
		if ev == nil || ev.EventType != "UNCLASSIFIED_QUERY" || ev.QuerySQL != query {
			t.Fatalf("expected Unclassified QUERY for %q, got %+v", query, ev)
		}
	}
}

func TestNormalizeSkipsNonTransactionalQueryWithoutAllocation(t *testing.T) {
	raw := RawEvent{
		EventType: "QUERY",
		Schema:    "shop",
		Query:     "SET timestamp=1710000000",
	}

	var dst model.NormalizedEvent
	allocs := testing.AllocsPerRun(1000, func() {
		ok, err := NormalizeRawEventPtrInto(&raw, &dst)
		if err != nil {
			panic(err)
		}
		if ok {
			panic("expected skipped query event to return false")
		}
	})

	if allocs != 0 {
		t.Fatalf("expected zero allocations for skipped non-transactional query, got %.2f", allocs)
	}
}

// makeLongString creates a string of the specified byte length (approximate)
func makeLongString(targetLen int) string {
	result := "'"
	for len(result) < targetLen {
		result += "x"
	}
	return result + "'"
}

func TestNormalizeRowsQueryBytesMatchText(t *testing.T) {
	long := strings.Repeat("é", model.MaxStoredSQLBytes/2+1)
	cases := []string{"", "INSERT INTO t VALUES (1)", long, long + "x", "LOAD DATA INFILE 'x' INTO TABLE t", "LOADING DATA", "  load data x"}
	for _, sql := range cases {
		text, err := testNormalizeRawEvent(RawEvent{EventType: kindRowsQuery, QuerySQL: sql})
		if err != nil {
			t.Fatalf("%q: %v", sql, err)
		}
		mapped, err := testNormalizeRawEvent(RawEvent{EventType: kindRowsQuery, RawQuerySQL: []byte(sql)})
		if err != nil {
			t.Fatalf("%q: %v", sql, err)
		}
		if text == nil || mapped == nil || text.EventType != mapped.EventType || text.Operation != mapped.Operation ||
			text.QueryTruncated != mapped.QueryTruncated || text.QueryOriginalBytes != mapped.QueryOriginalBytes {
			t.Fatalf("%q: text %+v, bytes %+v", sql, text, mapped)
		}
		if mapped.QuerySQL != "" {
			t.Fatalf("%q: mapped SQL was copied eagerly: %q", sql, mapped.QuerySQL)
		}
		// The analyzer copies the bytes through the same bounding helper.
		stored := model.NewQueryContext(string(mapped.RawQuerySQL))
		if text.QuerySQL == "" {
			if stored != nil {
				t.Fatalf("%q: stored %+v for an empty statement", sql, stored)
			}
			continue
		}
		if stored == nil || stored.SQL != text.QuerySQL || stored.Truncated != text.QueryTruncated || stored.OriginalBytes != text.QueryOriginalBytes {
			t.Fatalf("%q: stored %+v, text %+v", sql, stored, text)
		}
	}
}
