// Package analyzer aggregates per-table write statistics for final reports.
package analyzer

import (
	"maps"
	"sort"
	"strconv"
	"time"

	"binlogviz/internal/model"
)

// TableAggregator tracks per-table write statistics.
type TableAggregator struct {
	tables       map[tableIdentity]*tableStats
	series       *activityStore
	fillActivity bool
	// Consecutive events usually touch one table; keep its lookup for them.
	lastKey   tableIdentity
	lastStats *tableStats
	dialect   ddlSyntax
}

type tableStats struct {
	schema        string
	table         string
	totalRows     int
	insertRows    int
	updateRows    int
	updateEvents  int
	deleteRows    int
	eventCount    int
	binlogBytes   int64
	ddlCount      int
	lastChangedAt time.Time
	keyStatus     string
	noPKInsert    int
	noPKUpdate    int
	noPKDelete    int
	// txnCount counts distinct transactions that touched this table. Each
	// transaction's events arrive contiguously (the analyzer assigns a sequence
	// in binlog order and never reuses one), so a change of sequence is a new
	// transaction: O(1) per table instead of one set entry per transaction.
	txnCount int
	lastTxn  txnIdentity
	activity map[time.Time]*tableActivityPoint // nil when series is set
}

type tableActivityPoint struct {
	minute      time.Time
	rows        int
	insertRows  int
	updateRows  int
	deleteRows  int
	eventCount  int
	binlogBytes int64
	ddlCount    int
}

// NewTableAggregator creates a new TableAggregator.
func NewTableAggregator() *TableAggregator {
	return &TableAggregator{
		tables: make(map[tableIdentity]*tableStats),
	}
}

// Consume processes a normalized event and updates table statistics.
// Only row mutation events (INSERT, UPDATE, DELETE) are counted.
// Non-row events like TABLE_MAP, BEGIN, COMMIT are ignored.
// A multi-table DROP TABLE is charged to each named table.
func (a *TableAggregator) Consume(ev *model.NormalizedEvent, minute time.Time) {
	var drops []tableIdentity
	if ev.EventType == "DDL" && ev.QuerySQL != "" {
		stmt, d, ok := a.dialect.parse(ev)
		drops = ddlDropTargets(ev, stmt, d, ok)
	}
	a.consume(ev, minute, drops, txnIdentity{key: ev.TxnKey})
}

func (a *TableAggregator) consume(ev *model.NormalizedEvent, minute time.Time, drops []tableIdentity, txn txnIdentity) {
	isDDL := ev.EventType == "DDL"
	if isDDL && len(drops) > 1 {
		for _, id := range drops {
			if id.schema != "" && id.table != "" {
				a.add(ev, id, minute, isDDL, txn)
			}
		}
		return
	}
	if ev.Schema != "" && ev.Table != "" && (isDDL || isRowMutation(ev.Operation)) {
		a.add(ev, newTableIdentity(ev.Schema, ev.Table), minute, isDDL, txn)
	}
}

func (a *TableAggregator) add(ev *model.NormalizedEvent, key tableIdentity, minute time.Time, isDDL bool, txn txnIdentity) {
	ts := a.lastStats
	if ts == nil || a.lastKey != key {
		ts = a.tables[key]
		if ts == nil {
			ts = &tableStats{schema: key.schema, table: key.table}
			if a.series == nil {
				ts.activity = make(map[time.Time]*tableActivityPoint)
			}
			a.tables[key] = ts
		}
		a.lastKey, a.lastStats = key, ts
	}

	ts.eventCount++
	ts.binlogBytes += ev.BinlogBytes
	if ts.lastChangedAt.IsZero() || ev.Timestamp.After(ts.lastChangedAt) {
		ts.lastChangedAt = ev.Timestamp
	}

	if isDDL {
		ts.ddlCount++
	} else {
		ts.totalRows += ev.RowCount
		switch ev.Operation {
		case "INSERT":
			ts.insertRows += ev.RowCount
		case "UPDATE":
			ts.updateRows += ev.RowCount
			ts.updateEvents++
		case "DELETE":
			ts.deleteRows += ev.RowCount
		}
		ts.observeKeyStatus(ev)
		if txn != (txnIdentity{}) && !txn.equal(ts.lastTxn) {
			ts.txnCount++
			ts.lastTxn = txn
		}
	}

	if a.series != nil {
		a.series.addTable(key, minute, *ev, isDDL)
		return
	}
	point, exists := ts.activity[minute]
	if !exists {
		point = &tableActivityPoint{minute: minute}
		ts.activity[minute] = point
	}
	point.eventCount++
	point.binlogBytes += ev.BinlogBytes
	if isDDL {
		point.ddlCount++
	} else {
		point.rows += ev.RowCount
		switch ev.Operation {
		case "INSERT":
			point.insertRows += ev.RowCount
		case "UPDATE":
			point.updateRows += ev.RowCount
		case "DELETE":
			point.deleteRows += ev.RowCount
		}
	}
}

// Snapshot returns all table statistics sorted for reporting.
// Sort order: TotalRows DESC, Schema ASC, Table ASC
func (a *TableAggregator) Snapshot() []model.TableStats {
	result := make([]model.TableStats, 0, len(a.tables))
	for _, ts := range a.tables {
		activity := a.activityFor(ts)

		result = append(result, model.TableStats{
			Schema:         ts.schema,
			Table:          ts.table,
			TotalRows:      ts.totalRows,
			InsertRows:     ts.insertRows,
			UpdateRows:     ts.updateRows,
			UpdateEvents:   ts.updateEvents,
			DeleteRows:     ts.deleteRows,
			TxnCount:       ts.txnCount,
			EventCount:     ts.eventCount,
			BinlogBytes:    ts.binlogBytes,
			DDLCount:       ts.ddlCount,
			LastChangedAt:  ts.lastChangedAt,
			Activity:       activity,
			KeyStatus:      ts.keyStatus,
			NoPKInsertRows: ts.noPKInsert,
			NoPKUpdateRows: ts.noPKUpdate,
			NoPKDeleteRows: ts.noPKDelete,
		})
	}

	// Sort for deterministic output
	sort.Slice(result, func(i, j int) bool {
		if result[i].TotalRows != result[j].TotalRows {
			return result[i].TotalRows > result[j].TotalRows // DESC
		}
		if result[i].Schema != result[j].Schema {
			return result[i].Schema < result[j].Schema // ASC
		}
		return result[i].Table < result[j].Table // ASC
	})

	return result
}

func (a *TableAggregator) activityFor(ts *tableStats) []model.TableActivityPoint {
	if a.series != nil {
		if !a.fillActivity {
			return nil
		}
		return a.series.Activity(ts.schema, ts.table)
	}
	activity := make([]model.TableActivityPoint, 0, len(ts.activity))
	for _, point := range ts.activity {
		activity = append(activity, model.TableActivityPoint{
			Minute:      point.minute,
			Rows:        point.rows,
			InsertRows:  point.insertRows,
			UpdateRows:  point.updateRows,
			DeleteRows:  point.deleteRows,
			EventCount:  point.eventCount,
			BinlogBytes: point.binlogBytes,
			DDLCount:    point.ddlCount,
		})
	}
	sort.Slice(activity, func(i, j int) bool {
		return activity[i].Minute.Before(activity[j].Minute)
	})
	return activity
}

func (ts *tableStats) observeKeyStatus(ev *model.NormalizedEvent) {
	status := ev.KeyStatus
	if status == "" {
		status = model.KeyStatusUnknown
	}
	ts.keyStatus = mergeKeyStatus(ts.keyStatus, status)
	if status != model.KeyStatusNoPK {
		return
	}
	switch ev.Operation {
	case "INSERT":
		ts.noPKInsert += ev.RowCount
	case "UPDATE":
		ts.noPKUpdate += ev.RowCount
	case "DELETE":
		ts.noPKDelete += ev.RowCount
	}
}

func mergeKeyStatus(current, next string) string {
	if current == "" || current == next {
		return next
	}
	if current == model.KeyStatusNoPK || next == model.KeyStatusNoPK {
		return model.KeyStatusNoPK
	}
	return model.KeyStatusUnknown
}

func exportTxnTables(src map[tableIdentity]int) map[string]int {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]int, len(src))
	for key, rows := range src {
		dst[key.String()] = rows
	}
	return dst
}

// isRowMutation returns true if the operation represents a row mutation.
func isRowMutation(op string) bool {
	switch op {
	case "INSERT", "UPDATE", "DELETE":
		return true
	default:
		return false
	}
}

// txnDetails owns the builder's scratch maps until the completed group is drained.
type txnDetails struct {
	seq          uint64
	tables       map[tableIdentity]int
	operations   map[string]int
	query        model.QueryContext
	rawSQL       []byte
	gtidSID      string
	gtidGNO      int64
	xidUint      uint64
	replay       model.TransactionReplaySpan
	sources      []stmtSource
	openExplicit bool
	openDML      *model.OpenDMLGroup
}

func (t *inFlightTxn) details() txnDetails {
	d := txnDetails{
		seq:        t.seq,
		tables:     t.tables,
		operations: t.operations,
		query:      model.QueryContext{SQL: t.retainedQuerySQL, Truncated: t.retainedQueryTruncated, OriginalBytes: t.retainedQueryOriginalBytes},
		rawSQL:     t.retainedQueryRaw,
		gtidSID:    t.gtidSID,
		gtidGNO:    t.gtidGNO,
		xidUint:    t.xidUint,
		sources:    t.stmtSources,
	}
	if t.completeness() != model.TransactionUnknown && t.fullPositionStart > 0 &&
		t.fullPositionEnd > t.fullPositionStart && t.fullBinlogPathStart != "" {
		d.replay = model.TransactionReplaySpan{
			BinlogPathStart: t.fullBinlogPathStart,
			BinlogPathEnd:   t.fullBinlogPathEnd,
			PositionStart:   t.fullPositionStart,
			PositionEnd:     t.fullPositionEnd,
			BinlogBytes:     t.fullBinlogBytes,
		}
	}
	return d
}

func (d *txnDetails) materialize(txn model.Transaction, tables map[string]int) model.Transaction {
	if txn.TxnKey == "" {
		txn.TxnKey = txnKey(d.seq)
	}
	if txn.GTID == "" && d.gtidSID != "" {
		txn.GTID = model.GTIDText(d.gtidSID, d.gtidGNO)
	}
	if txn.XID == "" && d.xidUint != 0 {
		txn.XID = strconv.FormatUint(d.xidUint, 10)
	}
	txn.Tables = tables
	txn.Operations = maps.Clone(d.operations)
	txn.QueryContext = d.queryContext()
	if d.replay.BinlogPathStart != "" {
		span := d.replay
		txn.FullReplaySpan = &span
	}
	return txn
}

// queryContext completes the stored statement: the text when the event carried
// it, or a bounded copy of the mapped bytes the transaction retained.
func (d *txnDetails) queryContext() *model.QueryContext {
	if d.query.SQL != "" || d.rawSQL == nil {
		return model.NewQueryContextFromNormalized(d.query.SQL, d.query.Truncated, d.query.OriginalBytes)
	}
	return model.NewQueryContext(string(d.rawSQL))
}

func (b *TransactionBuilder) recycleTxnMaps(d txnDetails) {
	clear(d.tables)
	clear(d.operations)
	b.tableScratch, b.operationScratch = d.tables, d.operations
}
