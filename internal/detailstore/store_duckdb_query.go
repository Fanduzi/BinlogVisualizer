//go:build cgo

// Package detailstore reads analysis results from DuckDB.
package detailstore

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"binlogviz/internal/model"
)

func (s *DuckDBStore) QueryAllTransactions() ([]model.Transaction, error) {
	count, err := s.countTransactions()
	if err != nil {
		return nil, err
	}
	baseRows, err := s.queryTransactions(`
SELECT txn_key, server_id, server_version, server_flavor, gtid, thread_id, xid, actor_user, actor_host, xa_xid, start_time, end_time, duration_ms, total_rows, event_count, binlog_bytes, binlog_path_start, binlog_path_end, position_start, position_end, completeness, full_binlog_path_start, full_binlog_path_end, full_position_start, full_position_end, full_binlog_bytes, query_summary, query_truncated, query_original_bytes
FROM transactions
ORDER BY start_time ASC, txn_key ASC`, count)
	if err != nil {
		return nil, err
	}
	return s.hydrateTransactions(baseRows, false)
}

func (s *DuckDBStore) QueryTopTransactions(limit int) ([]model.Transaction, error) {
	query := `
SELECT txn_key, server_id, server_version, server_flavor, gtid, thread_id, xid, actor_user, actor_host, xa_xid, start_time, end_time, duration_ms, total_rows, event_count, binlog_bytes, binlog_path_start, binlog_path_end, position_start, position_end, completeness, full_binlog_path_start, full_binlog_path_end, full_position_start, full_position_end, full_binlog_bytes, query_summary, query_truncated, query_original_bytes
FROM transactions
ORDER BY total_rows DESC, txn_key ASC`
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", limit)
	}
	baseRows, err := s.queryTransactions(query, limit)
	if err != nil {
		return nil, err
	}
	return s.hydrateTransactions(baseRows, true)
}

func (s *DuckDBStore) ResolveTransactionQuerySQL(txnKeys []string) (map[string]string, error) {
	if len(txnKeys) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(txnKeys))
	wanted := make(map[string]struct{}, len(txnKeys))
	for _, key := range txnKeys {
		if key != "" {
			if _, ok := wanted[key]; !ok {
				wanted[key] = struct{}{}
				keys = append(keys, key)
			}
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(keys)), ",")
	args := make([]any, 0, len(keys))
	for _, key := range keys {
		args = append(args, key)
	}
	rows, err := s.db.Query(`
SELECT txn_key, query_sql
FROM transaction_sql_contexts
WHERE txn_key IN (`+placeholders+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	resolved := make(map[string]string, len(wanted))
	for rows.Next() {
		var txnKey string
		var sqlText string
		if err := rows.Scan(&txnKey, &sqlText); err != nil {
			return nil, err
		}
		resolved[txnKey] = sqlText
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return resolved, nil
}

func (s *DuckDBStore) QueryMinuteBuckets() ([]model.MinuteBucket, error) {
	rows, err := s.db.Query(`
SELECT minute, total_rows, txn_count, event_count, binlog_bytes, ddl_count
FROM minute_buckets
ORDER BY minute ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	buckets := make([]model.MinuteBucket, 0)
	indexByMinute := make(map[time.Time]int)
	for rows.Next() {
		var minute time.Time
		var totalRows, txnCount, eventCount, binlogBytes, ddlCount int64
		if err := rows.Scan(&minute, &totalRows, &txnCount, &eventCount, &binlogBytes, &ddlCount); err != nil {
			return nil, err
		}
		indexByMinute[minute] = len(buckets)
		buckets = append(buckets, model.MinuteBucket{
			Minute:      minute,
			TotalRows:   int(totalRows),
			TxnCount:    int(txnCount),
			EventCount:  int(eventCount),
			BinlogBytes: binlogBytes,
			DDLCount:    int(ddlCount),
			TableRows:   make(map[string]int),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	tableRows, err := s.db.Query(`
SELECT minute, table_key, rows
FROM minute_table_rows
ORDER BY minute ASC, table_key ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tableRows.Close() }()

	for tableRows.Next() {
		var minute time.Time
		var tableKey string
		var rowsCount int64
		if err := tableRows.Scan(&minute, &tableKey, &rowsCount); err != nil {
			return nil, err
		}
		idx, ok := indexByMinute[minute]
		if !ok {
			continue
		}
		buckets[idx].TableRows[tableKey] = int(rowsCount)
	}
	if err := tableRows.Err(); err != nil {
		return nil, err
	}

	return buckets, nil
}

func (s *DuckDBStore) QueryAlerts() ([]model.Alert, error) {
	rows, err := s.db.Query(`
SELECT type, severity, txn_key, minute, message, details_json, gtid
FROM alerts`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	alerts := make([]model.Alert, 0)
	for rows.Next() {
		var row alertRow
		var minute sql.NullTime
		if err := rows.Scan(&row.Type, &row.Severity, &row.TxnKey, &minute, &row.Message, &row.DetailsJSON, &row.GTID); err != nil {
			return nil, err
		}
		alert := model.Alert{
			Type:     row.Type,
			Severity: row.Severity,
			TxnKey:   row.TxnKey,
			GTID:     row.GTID,
			Message:  row.Message,
			Details:  map[string]any{},
		}
		if minute.Valid {
			alert.Minute = minute.Time
		}
		if row.DetailsJSON != "" {
			if err := json.Unmarshal([]byte(row.DetailsJSON), &alert.Details); err != nil {
				return nil, err
			}
		}
		alerts = append(alerts, alert)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	sort.Slice(alerts, func(i, j int) bool {
		rank := func(a model.Alert) int {
			if a.Type == "large_transaction" {
				return 0
			}
			return 1
		}
		if rank(alerts[i]) != rank(alerts[j]) {
			return rank(alerts[i]) < rank(alerts[j])
		}
		if !alerts[i].Minute.Equal(alerts[j].Minute) {
			if alerts[i].Minute.IsZero() {
				return true
			}
			if alerts[j].Minute.IsZero() {
				return false
			}
			return alerts[i].Minute.Before(alerts[j].Minute)
		}
		if alerts[i].TxnKey != alerts[j].TxnKey {
			return alerts[i].TxnKey < alerts[j].TxnKey
		}
		if alerts[i].Type != alerts[j].Type {
			return alerts[i].Type < alerts[j].Type
		}
		return alerts[i].Message < alerts[j].Message
	})

	return alerts, nil
}

func (s *DuckDBStore) countTransactions() (int, error) {
	var count int64
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM transactions`).Scan(&count); err != nil {
		return 0, err
	}
	if count <= 0 {
		return 0, nil
	}
	if count > int64(^uint(0)>>1) {
		return 0, fmt.Errorf("transaction count %d exceeds int capacity", count)
	}
	return int(count), nil
}

func (s *DuckDBStore) queryTransactions(query string, capacityHint int) ([]transactionRow, error) {
	if capacityHint < 0 {
		capacityHint = 0
	}
	rows, err := s.db.Query(query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	result := make([]transactionRow, 0, capacityHint)
	for rows.Next() {
		var row transactionRow
		if err := rows.Scan(
			&row.TxnKey, &row.ServerID, &row.ServerVersion, &row.ServerFlavor, &row.GTID, &row.ThreadID, &row.XID, &row.ActorUser, &row.ActorHost,
			&row.XAXID, &row.StartTime, &row.EndTime, &row.DurationMS, &row.TotalRows, &row.EventCount, &row.BinlogBytes,
			&row.BinlogPathStart, &row.BinlogPathEnd, &row.PositionStart, &row.PositionEnd,
			&row.Completeness, &row.FullBinlogPathStart, &row.FullBinlogPathEnd, &row.FullPositionStart, &row.FullPositionEnd, &row.FullBinlogBytes,
			&row.QuerySummary, &row.QueryTruncated, &row.QueryOriginalBytes,
		); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *DuckDBStore) hydrateTransactions(baseRows []transactionRow, restrictToKeys bool) ([]model.Transaction, error) {
	if len(baseRows) == 0 {
		return nil, nil
	}

	txns := make([]model.Transaction, len(baseRows))
	indexByTxnKey := make(map[string]int, len(baseRows))
	keys := make([]string, 0, len(baseRows))
	for i, row := range baseRows {
		txns[i] = model.Transaction{
			TxnKey:          row.TxnKey,
			ServerID:        row.ServerID,
			ServerVersion:   row.ServerVersion,
			ServerFlavor:    row.ServerFlavor,
			GTID:            row.GTID,
			ThreadID:        row.ThreadID,
			XID:             row.XID,
			ActorUser:       row.ActorUser,
			ActorHost:       row.ActorHost,
			XAXID:           row.XAXID,
			StartTime:       row.StartTime,
			EndTime:         row.EndTime,
			Duration:        time.Duration(row.DurationMS) * time.Millisecond,
			TotalRows:       int(row.TotalRows),
			EventCount:      int(row.EventCount),
			BinlogBytes:     row.BinlogBytes,
			BinlogPathStart: row.BinlogPathStart,
			BinlogPathEnd:   row.BinlogPathEnd,
			PositionStart:   row.PositionStart,
			PositionEnd:     row.PositionEnd,
			Completeness:    model.TransactionCompleteness(row.Completeness),
			QuerySummary:    row.QuerySummary,
		}
		if row.FullBinlogPathStart != "" {
			txns[i].FullReplaySpan = &model.TransactionReplaySpan{
				BinlogPathStart: row.FullBinlogPathStart,
				BinlogPathEnd:   row.FullBinlogPathEnd,
				PositionStart:   row.FullPositionStart,
				PositionEnd:     row.FullPositionEnd,
				BinlogBytes:     row.FullBinlogBytes,
			}
		}
		if row.QuerySummary != "" || row.QueryTruncated || row.QueryOriginalBytes > 0 {
			txns[i].QueryContext = &model.QueryContext{
				Truncated:     row.QueryTruncated,
				OriginalBytes: int(row.QueryOriginalBytes),
			}
		}
		indexByTxnKey[row.TxnKey] = i
		keys = append(keys, row.TxnKey)
	}

	if err := s.fillTransactionMaps(indexByTxnKey, txns, keys, restrictToKeys); err != nil {
		return nil, err
	}
	return txns, nil
}

func (s *DuckDBStore) fillTransactionMaps(indexByTxnKey map[string]int, txns []model.Transaction, keys []string, restrictToKeys bool) error {
	tableQuery := `
SELECT txn_key, table_key, rows
FROM transaction_tables`
	tableArgs := make([]any, 0, len(keys))
	if restrictToKeys {
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(keys)), ",")
		tableQuery += "\nWHERE txn_key IN (" + placeholders + ")"
		for _, key := range keys {
			tableArgs = append(tableArgs, key)
		}
	}
	tableQuery += "\nORDER BY txn_key ASC, table_key ASC"
	tableRows, err := s.db.Query(tableQuery, tableArgs...)
	if err != nil {
		return err
	}
	defer func() { _ = tableRows.Close() }()

	for tableRows.Next() {
		var txnKey, tableKey string
		var rowsCount int64
		if err := tableRows.Scan(&txnKey, &tableKey, &rowsCount); err != nil {
			return err
		}
		if idx, ok := indexByTxnKey[txnKey]; ok {
			if txns[idx].Tables == nil {
				txns[idx].Tables = make(map[string]int)
			}
			txns[idx].Tables[tableKey] = int(rowsCount)
		}
	}
	if err := tableRows.Err(); err != nil {
		return err
	}

	opQuery := `
SELECT txn_key, operation, rows
FROM transaction_operations`
	opArgs := make([]any, 0, len(keys))
	if restrictToKeys {
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(keys)), ",")
		opQuery += "\nWHERE txn_key IN (" + placeholders + ")"
		for _, key := range keys {
			opArgs = append(opArgs, key)
		}
	}
	opQuery += "\nORDER BY txn_key ASC, operation ASC"
	opRows, err := s.db.Query(opQuery, opArgs...)
	if err != nil {
		return err
	}
	defer func() { _ = opRows.Close() }()

	for opRows.Next() {
		var txnKey, operation string
		var rowsCount int64
		if err := opRows.Scan(&txnKey, &operation, &rowsCount); err != nil {
			return err
		}
		if idx, ok := indexByTxnKey[txnKey]; ok {
			if txns[idx].Operations == nil {
				txns[idx].Operations = make(map[string]int)
			}
			txns[idx].Operations[operation] = int(rowsCount)
		}
	}
	return opRows.Err()
}
