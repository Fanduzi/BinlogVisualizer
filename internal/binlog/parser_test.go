// Package binlog verifies parser construction, progress helpers, and table-name reuse behavior.
package binlog

import (
	"testing"

	"binlogviz/internal/model"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

func TestNewParserReturnsImplementation(t *testing.T) {
	if NewParser() == nil {
		t.Fatal("expected parser")
	}
}

func TestClampProgressOffsetClampsToFileSize(t *testing.T) {
	got := clampProgressOffset(120, 100)
	if got != 100 {
		t.Fatalf("expected 100, got %d", got)
	}
}

func TestClampProgressOffsetPreservesValidOffset(t *testing.T) {
	got := clampProgressOffset(40, 100)
	if got != 40 {
		t.Fatalf("expected 40, got %d", got)
	}
}

func TestMaxInt64IgnoresRegression(t *testing.T) {
	got := maxInt64(40, 30)
	if got != 40 {
		t.Fatalf("expected 40, got %d", got)
	}
}

func TestApplyBinlogEventMetadataReusesCachedTableNameForRowsEvents(t *testing.T) {
	tableNames := map[uint64]cachedTableName{}

	var tableMapRaw RawEvent
	applyBinlogEventMetadata(&tableMapRaw, replication.TABLE_MAP_EVENT, &replication.TableMapEvent{
		TableID: 42,
		Schema:  []byte("app"),
		Table:   []byte("orders"),
	}, tableNames)

	if tableMapRaw.Schema != "app" || tableMapRaw.Table != "orders" {
		t.Fatalf("expected table map raw event to expose app.orders, got %s.%s", tableMapRaw.Schema, tableMapRaw.Table)
	}
	if got := tableNames[42]; got.schema != "app" || got.table != "orders" {
		t.Fatalf("expected cached table name app.orders, got %#v", got)
	}

	var rowsRaw RawEvent
	applyBinlogEventMetadata(&rowsRaw, replication.WRITE_ROWS_EVENTv2, &replication.RowsEvent{
		TableID: 42,
		Rows: [][]any{
			{1, "a"},
			{2, "b"},
		},
	}, tableNames)

	if rowsRaw.Schema != "app" || rowsRaw.Table != "orders" {
		t.Fatalf("expected rows event to reuse cached app.orders, got %s.%s", rowsRaw.Schema, rowsRaw.Table)
	}
	if rowsRaw.RowCount != 2 {
		t.Fatalf("expected RowCount=2, got %d", rowsRaw.RowCount)
	}
}

func TestApplyBinlogEventMetadataCountsUpdateLogicalRows(t *testing.T) {
	var raw RawEvent
	applyBinlogEventMetadata(&raw, replication.UPDATE_ROWS_EVENTv2, &replication.RowsEvent{
		Rows: [][]any{
			{1, "before"},
			{1, "after"},
			{2, "before"},
			{2, "after"},
		},
	}, nil)

	if raw.RowCount != 2 {
		t.Fatalf("expected parser to count 2 logical UPDATE rows from 4 images, got %d", raw.RowCount)
	}
}

func TestApplyBinlogEventMetadataCountsPartialUpdateLogicalRows(t *testing.T) {
	var raw RawEvent
	applyBinlogEventMetadata(&raw, replication.PARTIAL_UPDATE_ROWS_EVENT, &replication.RowsEvent{
		Rows: [][]any{
			{1, "before"},
			{1, "after"},
		},
	}, nil)
	if raw.RowCount != 1 {
		t.Fatalf("expected partial-update to count 1 logical UPDATE row from 2 images, got %d", raw.RowCount)
	}
}

func TestApplyBinlogEventMetadataCopiesMySQL8CommitTimestamps(t *testing.T) {
	sid := []byte{0x24, 0xbc, 0x78, 0x52, 0x9c, 0xb7, 0x11, 0xee, 0x80, 0x89, 0x02, 0x42, 0xac, 0x12, 0x00, 0x02}
	var raw RawEvent
	applyBinlogEventMetadata(&raw, replication.GTID_EVENT, &replication.GTIDEvent{
		SID:                      sid,
		GNO:                      7,
		OriginalCommitTimestamp:  1_000_000,
		ImmediateCommitTimestamp: 2_500_000,
	}, nil)
	if raw.GTID != "24bc7852-9cb7-11ee-8089-0242ac120002:7" {
		t.Fatalf("gtid=%q", raw.GTID)
	}
	if raw.OriginalCommitTimestamp != 1_000_000 || raw.ImmediateCommitTimestamp != 2_500_000 {
		t.Fatalf("timestamps orig=%d imm=%d", raw.OriginalCommitTimestamp, raw.ImmediateCommitTimestamp)
	}

	var anon RawEvent
	applyBinlogEventMetadata(&anon, replication.ANONYMOUS_GTID_EVENT, &replication.GTIDEvent{
		SID:                      sid,
		GNO:                      8,
		OriginalCommitTimestamp:  3_000_000,
		ImmediateCommitTimestamp: 4_000_000,
	}, nil)
	if anon.GTID != "" || anon.OriginalCommitTimestamp != 3_000_000 || anon.ImmediateCommitTimestamp != 4_000_000 {
		t.Fatalf("anonymous timestamps=%+v", anon)
	}

	var tagged RawEvent
	applyBinlogEventMetadata(&tagged, replication.GTID_TAGGED_LOG_EVENT, &replication.GtidTaggedLogEvent{
		GTIDEvent: replication.GTIDEvent{
			OriginalCommitTimestamp:  5,
			ImmediateCommitTimestamp: 9,
		},
	}, nil)
	if tagged.OriginalCommitTimestamp != 5 || tagged.ImmediateCommitTimestamp != 9 {
		t.Fatalf("tagged timestamps orig=%d imm=%d", tagged.OriginalCommitTimestamp, tagged.ImmediateCommitTimestamp)
	}

	var missing RawEvent
	applyBinlogEventMetadata(&missing, replication.GTID_EVENT, &replication.GTIDEvent{
		SID:                      sid,
		GNO:                      1,
		ImmediateCommitTimestamp: 2_500_000,
	}, nil)
	if missing.OriginalCommitTimestamp != 0 || missing.ImmediateCommitTimestamp != 0 {
		t.Fatalf("partial timestamps leaked: %+v", missing)
	}

	var maria RawEvent
	applyBinlogEventMetadata(&maria, replication.MARIADB_GTID_EVENT, &replication.MariadbGTIDEvent{
		GTID: mysql.MariadbGTID{DomainID: 0, ServerID: 7, SequenceNumber: 1},
	}, nil)
	if maria.OriginalCommitTimestamp != 0 || maria.ImmediateCommitTimestamp != 0 {
		t.Fatalf("MariaDB GTID grew commit timestamps: %+v", maria)
	}
}

func TestApplyBinlogEventMetadataAnonymousGTIDLeavesEmptyIdentity(t *testing.T) {
	var raw RawEvent
	applyBinlogEventMetadata(&raw, replication.ANONYMOUS_GTID_EVENT, &replication.GTIDEvent{
		SID: []byte{0x24, 0xbc, 0x78, 0x52, 0x9c, 0xb7, 0x11, 0xee, 0x80, 0x89, 0x02, 0x42, 0xac, 0x12, 0x00, 0x02},
		GNO: 7,
	}, nil)
	if raw.GTID != "" {
		t.Fatalf("anonymous GTID identity=%q, want empty", raw.GTID)
	}
}

func TestApplyBinlogEventMetadataCapturesFormatDescriptionServerVersion(t *testing.T) {
	var raw RawEvent
	applyBinlogEventMetadata(&raw, replication.FORMAT_DESCRIPTION_EVENT, &replication.FormatDescriptionEvent{
		ServerVersion: "11.4.2-MariaDB-log",
	}, nil)
	if raw.ServerVersion != "11.4.2-MariaDB-log" {
		t.Fatalf("ServerVersion=%q, want MariaDB Format Description version", raw.ServerVersion)
	}
	if raw.ServerFlavor != "mariadb" {
		t.Fatalf("ServerFlavor=%q, want mariadb", raw.ServerFlavor)
	}
}

func TestApplyBinlogEventMetadataCapturesTransactionProvenance(t *testing.T) {
	var query RawEvent
	applyBinlogEventMetadata(&query, replication.QUERY_EVENT, &replication.QueryEvent{
		SlaveProxyID: 1875,
		StatusVars: []byte{
			0, 1, 0, 0, 0,
			11,
			5, 'a', 'l', 'i', 'c', 'e',
			8, 'd', 'b', '.', 'l', 'o', 'c', 'a', 'l',
		},
	}, nil)
	if query.ThreadID != 1875 || query.ActorUser != "alice" || query.ActorHost != "db.local" {
		t.Fatalf("unexpected Query provenance: %+v", query)
	}
	if query.SQLMode != 0 {
		t.Fatalf("SQLMode=%d, want 0 when the status vars omit it", query.SQLMode)
	}

	var mode RawEvent
	applyBinlogEventMetadata(&mode, replication.QUERY_EVENT, &replication.QueryEvent{
		StatusVars: []byte{
			1, 4, 0, 0, 0, 0, 0, 0, 0,
			11,
			5, 'a', 'l', 'i', 'c', 'e',
			8, 'd', 'b', '.', 'l', 'o', 'c', 'a', 'l',
		},
	}, nil)
	if mode.SQLMode != 4 || mode.ActorUser != "alice" || mode.ActorHost != "db.local" {
		t.Fatalf("sql_mode provenance: %+v, want mode 4 and alice@db.local", mode)
	}

	var mysqlGTID RawEvent
	applyBinlogEventMetadata(&mysqlGTID, replication.GTID_EVENT, &replication.GTIDEvent{
		SID: []byte{0x24, 0xbc, 0x78, 0x52, 0x9c, 0xb7, 0x11, 0xee, 0x80, 0x89, 0x02, 0x42, 0xac, 0x12, 0x00, 0x02},
		GNO: 42,
	}, nil)
	if mysqlGTID.GTID != "24bc7852-9cb7-11ee-8089-0242ac120002:42" {
		t.Fatalf("unexpected MySQL GTID %q", mysqlGTID.GTID)
	}

	var mariaGTID RawEvent
	applyBinlogEventMetadata(&mariaGTID, replication.MARIADB_GTID_EVENT, &replication.MariadbGTIDEvent{
		GTID: mysql.MariadbGTID{DomainID: 0, ServerID: 7, SequenceNumber: 1848},
	}, nil)
	if mariaGTID.GTID != "0-7-1848" {
		t.Fatalf("unexpected MariaDB GTID %q", mariaGTID.GTID)
	}

	var xid RawEvent
	applyBinlogEventMetadata(&xid, replication.XID_EVENT, &replication.XIDEvent{XID: 3928}, nil)
	if xid.XID != "3928" {
		t.Fatalf("unexpected XID %q", xid.XID)
	}
}

func TestMariaDBXAPrepareXID(t *testing.T) {
	body := []byte{
		0,
		1, 0, 0, 0,
		6, 0, 0, 0,
		0, 0, 0, 0,
		'x', 'i', 'd', '-', '6', '3',
	}
	if got, onePhase := mariaDBXAPrepareXID(body); got != "X'7869642d3633',X'',1" || onePhase {
		t.Fatalf("XA XID = %q onePhase=%v, want two-phase", got, onePhase)
	}
	if got, onePhase := mariaDBXAPrepareXID(body[:len(body)-1]); got != "" || onePhase {
		t.Fatalf("truncated XA XID = %q onePhase=%v, want empty/false", got, onePhase)
	}
	var raw RawEvent
	applyBinlogEventMetadata(&raw, replication.XA_PREPARE_LOG_EVENT, &replication.GenericEvent{Data: body}, nil)
	if raw.XAXID != "X'7869642d3633',X'',1" || raw.XAOnePhase {
		t.Fatalf("physical XA_PREPARE XID = %q onePhase=%v", raw.XAXID, raw.XAOnePhase)
	}

	onePhaseBody := append([]byte(nil), body...)
	onePhaseBody[0] = 1
	if got, onePhase := mariaDBXAPrepareXID(onePhaseBody); got != "X'7869642d3633',X'',1" || !onePhase {
		t.Fatalf("one-phase XA XID = %q onePhase=%v, want true", got, onePhase)
	}
	var onePhaseRaw RawEvent
	applyBinlogEventMetadata(&onePhaseRaw, replication.XA_PREPARE_LOG_EVENT, &replication.GenericEvent{Data: onePhaseBody}, nil)
	if onePhaseRaw.XAXID != "X'7869642d3633',X'',1" || !onePhaseRaw.XAOnePhase {
		t.Fatalf("physical one-phase XA_PREPARE XID = %q onePhase=%v", onePhaseRaw.XAXID, onePhaseRaw.XAOnePhase)
	}
}

func TestApplyBinlogEventMetadataCapturesMariaDBAnnotateRowsQuery(t *testing.T) {
	var raw RawEvent
	query := "LOAD DATA INFILE '/tmp/slow.csv' INTO TABLE dogfood_cut.slow"
	applyBinlogEventMetadata(&raw, replication.MARIADB_ANNOTATE_ROWS_EVENT, &replication.MariadbAnnotateRowsEvent{
		Query: []byte(query),
	}, nil)
	if raw.QuerySQL != query {
		t.Fatalf("QuerySQL=%q, want MariaDB annotation", raw.QuerySQL)
	}
}

func TestApplyBinlogEventMetadataCountsSingleUpdateAsOneRow(t *testing.T) {
	var raw RawEvent
	applyBinlogEventMetadata(&raw, replication.UPDATE_ROWS_EVENTv2, &replication.RowsEvent{
		Rows: [][]any{
			{1, "before"},
			{1, "after"},
		},
	}, nil)

	if raw.RowCount != 1 {
		t.Fatalf("expected single-row UPDATE to count as 1 logical row, got %d", raw.RowCount)
	}
}

func BenchmarkApplyBinlogEventMetadataCachedRowsEvent(b *testing.B) {
	tableNames := map[uint64]cachedTableName{
		42: {schema: "app", table: "orders"},
	}
	rows := &replication.RowsEvent{
		TableID: 42,
		Rows: [][]any{
			{1, "a"},
			{2, "b"},
			{3, "c"},
			{4, "d"},
		},
	}

	b.ReportAllocs()
	var raw RawEvent
	for i := 0; i < b.N; i++ {
		raw = RawEvent{}
		applyBinlogEventMetadata(&raw, replication.WRITE_ROWS_EVENTv2, rows, tableNames)
	}
	_ = raw
}

// --- Real parser benchmarks in the binlog package for pure parser-layer measurement ---

func BenchmarkRealFixtureParseOnly(b *testing.B) {
	fixture := "testdata/minimal.binlog"
	p := NewParser()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count := 0
		if err := p.ParseFiles([]string{fixture}, func(raw RawEvent) error {
			count++
			return nil
		}); err != nil {
			b.Fatalf("ParseFiles: %v", err)
		}
		_ = count
	}
}

func BenchmarkRealFixtureParseAndNormalize(b *testing.B) {
	fixture := "testdata/minimal.binlog"
	p := NewParser()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count := 0
		if err := p.ParseFiles([]string{fixture}, func(raw RawEvent) error {
			var ev model.NormalizedEvent
			ok, err := testNormalizeRawEventInto(raw, &ev)
			if err != nil {
				return err
			}
			if ok {
				count++
			}
			return nil
		}); err != nil {
			b.Fatalf("ParseFiles: %v", err)
		}
		_ = count
	}
}

func BenchmarkRealFixtureParseWithProgress(b *testing.B) {
	fixture := "testdata/minimal.binlog"
	pp := NewParser().(ProgressParser)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		progressCalls := 0
		eventCount := 0
		if err := pp.ParseFilesWithProgress([]string{fixture}, func(progress ParseProgress) {
			progressCalls++
		}, func(raw RawEvent) error {
			eventCount++
			return nil
		}); err != nil {
			b.Fatalf("ParseFilesWithProgress: %v", err)
		}
		_ = progressCalls
		_ = eventCount
	}
}

func TestRealFixtureContainsExpectedEvents(t *testing.T) {
	fixture := "testdata/minimal.binlog"
	p := NewParser()

	eventTypes := map[string]int{}
	if err := p.ParseFiles([]string{fixture}, func(raw RawEvent) error {
		eventTypes[raw.EventType]++
		return nil
	}); err != nil {
		t.Fatalf("ParseFiles: %v", err)
	}

	t.Logf("Event types in fixture: %v", eventTypes)

	// The minimal.binlog should contain at least some row events
	hasRows := false
	for et := range eventTypes {
		if isRowsEventTypeForTest(et) {
			hasRows = true
		}
	}
	if !hasRows {
		t.Fatal("expected fixture to contain at least one rows event, got:", eventTypes)
	}
}

func TestRealFixturePropagatesProducerMetadata(t *testing.T) {
	fixture := "testdata/minimal.binlog"
	p := NewParser()
	seenRows := false

	if err := p.ParseFiles([]string{fixture}, func(raw RawEvent) error {
		if !isRowsEventTypeForTest(raw.EventType) {
			return nil
		}
		seenRows = true
		if raw.ServerID == 0 || raw.ServerVersion == "" || raw.ServerFlavor == "" {
			t.Fatalf("row event missing producer metadata: %+v", raw)
		}
		return nil
	}); err != nil {
		t.Fatalf("ParseFiles: %v", err)
	}
	if !seenRows {
		t.Fatal("expected fixture row events")
	}
}

func isRowsEventTypeForTest(eventType string) bool {
	return eventType == kindWriteRows || eventType == kindUpdateRows || eventType == kindDeleteRows
}
