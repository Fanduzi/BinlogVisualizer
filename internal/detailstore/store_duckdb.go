//go:build cgo

// Package detailstore persists high-cardinality analysis results in DuckDB batches.
package detailstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"

	"binlogviz/internal/model"

	duckdb "github.com/marcboeker/go-duckdb"
)

// DuckDBStore persists analysis results in a temporary DuckDB database.
type DuckDBStore struct {
	path string
	db   *sql.DB

	batchRowThreshold  int
	batchByteThreshold int
	bufferedRows       int
	bufferedBytes      int

	transactionsBatch []transactionRow
	txnSQLBatch       []transactionSQLContextRow
	txnTablesBatch    []transactionTableRow
	txnOpsBatch       []transactionOperationRow
	minutesBatch      []minuteBucketRow
	minuteTablesBatch []minuteTableRow
	alertsBatch       []alertRow
}

// Path returns the underlying DuckDB file path.
func (s *DuckDBStore) Path() string {
	return s.path
}

// NewDuckDBStore opens or creates a DuckDB result store at path.
func NewDuckDBStore(path string, batchRows int) (*DuckDBStore, error) {
	if batchRows <= 0 {
		batchRows = DefaultBatchFlushRows
	}
	db, err := sql.Open("duckdb", path)
	if err != nil {
		return nil, err
	}

	store := &DuckDBStore{
		path:               path,
		db:                 db,
		batchRowThreshold:  batchRows,
		batchByteThreshold: defaultBatchFlushBytes,
	}
	if err := store.initSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

func (s *DuckDBStore) Reset() error {
	for _, stmt := range []string{
		"DELETE FROM alerts",
		"DELETE FROM minute_table_rows",
		"DELETE FROM minute_buckets",
		"DELETE FROM transaction_sql_contexts",
		"DELETE FROM transaction_operations",
		"DELETE FROM transaction_tables",
		"DELETE FROM transactions",
	} {
		if _, err := s.db.Exec(stmt); err != nil {
			return err
		}
	}
	s.transactionsBatch = nil
	s.txnSQLBatch = nil
	s.txnTablesBatch = nil
	s.txnOpsBatch = nil
	s.minutesBatch = nil
	s.minuteTablesBatch = nil
	s.alertsBatch = nil
	s.bufferedRows = 0
	s.bufferedBytes = 0
	return nil
}

func (s *DuckDBStore) Close() error {
	return s.db.Close()
}

func (s *DuckDBStore) RecordTransactions(transactions []Transaction) error {
	if len(transactions) == 0 {
		return nil
	}

	additionalTxnSQL := 0
	additionalTxnTables := 0
	additionalTxnOps := 0
	for _, txn := range transactions {
		if txn.QuerySQL != "" {
			additionalTxnSQL++
		}
		additionalTxnTables += len(txn.TableRows)
		additionalTxnOps += len(txn.Operations)
	}
	s.transactionsBatch = growSlice(s.transactionsBatch, len(transactions))
	s.txnSQLBatch = growSlice(s.txnSQLBatch, additionalTxnSQL)
	s.txnTablesBatch = growSlice(s.txnTablesBatch, additionalTxnTables)
	s.txnOpsBatch = growSlice(s.txnOpsBatch, additionalTxnOps)

	for _, txn := range transactions {
		s.transactionsBatch = append(s.transactionsBatch, transactionRow{
			TxnKey:              txn.TxnKey,
			ServerID:            txn.ServerID,
			ServerVersion:       txn.ServerVersion,
			ServerFlavor:        txn.ServerFlavor,
			GTID:                txn.GTID,
			ThreadID:            txn.ThreadID,
			XID:                 txn.XID,
			ActorUser:           txn.ActorUser,
			ActorHost:           txn.ActorHost,
			XAXID:               txn.XAXID,
			StartTime:           txn.StartTime,
			EndTime:             txn.EndTime,
			DurationMS:          txn.DurationMS,
			TotalRows:           txn.TotalRows,
			EventCount:          txn.EventCount,
			BinlogBytes:         txn.BinlogBytes,
			BinlogPathStart:     txn.BinlogPathStart,
			BinlogPathEnd:       txn.BinlogPathEnd,
			PositionStart:       txn.PositionStart,
			PositionEnd:         txn.PositionEnd,
			Completeness:        string(txn.Completeness),
			FullBinlogPathStart: txn.FullBinlogPathStart,
			FullBinlogPathEnd:   txn.FullBinlogPathEnd,
			FullPositionStart:   txn.FullPositionStart,
			FullPositionEnd:     txn.FullPositionEnd,
			FullBinlogBytes:     txn.FullBinlogBytes,
			QuerySummary:        txn.QuerySummary,
			QueryTruncated:      txn.QueryTruncated,
			QueryOriginalBytes:  txn.QueryOriginalBytes,
		})
		s.bufferTopLevelRow(estimateStringBytes(txn.TxnKey) + estimateStringBytes(txn.ServerVersion) + estimateStringBytes(txn.ServerFlavor) + estimateStringBytes(txn.GTID) + estimateStringBytes(txn.XID) + estimateStringBytes(txn.ActorUser) + estimateStringBytes(txn.ActorHost) + estimateStringBytes(txn.XAXID) + estimateStringBytes(txn.QuerySummary) + estimateStringBytes(txn.BinlogPathStart) + estimateStringBytes(txn.BinlogPathEnd) + estimateStringBytes(txn.FullBinlogPathStart) + estimateStringBytes(txn.FullBinlogPathEnd) + 160)
		if txn.QuerySQL != "" {
			s.txnSQLBatch = append(s.txnSQLBatch, transactionSQLContextRow{
				TxnKey:             txn.TxnKey,
				QuerySQL:           txn.QuerySQL,
				QueryTruncated:     txn.QueryTruncated,
				QueryOriginalBytes: txn.QueryOriginalBytes,
			})
			s.bufferBytes(estimateStringBytes(txn.TxnKey) + estimateStringBytes(txn.QuerySQL) + 16)
		}

		for tableKey, rows := range txn.TableRows {
			s.txnTablesBatch = append(s.txnTablesBatch, transactionTableRow{
				TxnKey:   txn.TxnKey,
				TableKey: tableKey,
				Rows:     int64(rows),
			})
			s.bufferBytes(estimateStringBytes(txn.TxnKey) + estimateStringBytes(tableKey) + 8)
		}
		for operation, rows := range txn.Operations {
			s.txnOpsBatch = append(s.txnOpsBatch, transactionOperationRow{
				TxnKey:    txn.TxnKey,
				Operation: operation,
				Rows:      int64(rows),
			})
			s.bufferBytes(estimateStringBytes(txn.TxnKey) + estimateStringBytes(operation) + 8)
		}
	}
	return s.flushIfNeeded()
}

func (s *DuckDBStore) RecordMinuteBuckets(buckets []model.MinuteBucket) error {
	if len(buckets) == 0 {
		return nil
	}

	additionalMinuteTables := 0
	for _, bucket := range buckets {
		additionalMinuteTables += len(bucket.TableRows)
	}
	s.minutesBatch = growSlice(s.minutesBatch, len(buckets))
	s.minuteTablesBatch = growSlice(s.minuteTablesBatch, additionalMinuteTables)

	for _, bucket := range buckets {
		s.minutesBatch = append(s.minutesBatch, minuteBucketRow{
			Minute:      bucket.Minute,
			TotalRows:   int64(bucket.TotalRows),
			TxnCount:    int64(bucket.TxnCount),
			EventCount:  int64(bucket.EventCount),
			BinlogBytes: bucket.BinlogBytes,
			DDLCount:    int64(bucket.DDLCount),
		})
		s.bufferTopLevelRow(48)

		for tableKey, rows := range bucket.TableRows {
			s.minuteTablesBatch = append(s.minuteTablesBatch, minuteTableRow{
				Minute:   bucket.Minute,
				TableKey: tableKey,
				Rows:     int64(rows),
			})
			s.bufferBytes(estimateStringBytes(tableKey) + 16)
		}
	}
	return s.flushIfNeeded()
}

func (s *DuckDBStore) RecordAlerts(alerts []model.Alert) error {
	for _, alert := range alerts {
		detailsJSON, err := json.Marshal(alert.Details)
		if err != nil {
			return err
		}
		s.alertsBatch = append(s.alertsBatch, alertRow{
			Type:        alert.Type,
			Severity:    alert.Severity,
			TxnKey:      alert.TxnKey,
			Minute:      alert.Minute,
			Message:     alert.Message,
			DetailsJSON: string(detailsJSON),
			GTID:        alert.GTID,
		})
		s.bufferTopLevelRow(estimateStringBytes(alert.Type) + estimateStringBytes(alert.Severity) + estimateStringBytes(alert.TxnKey) + estimateStringBytes(alert.Message) + estimateStringBytes(alert.GTID) + len(detailsJSON) + 16)
	}
	return s.flushIfNeeded()
}

func (s *DuckDBStore) Flush() error {
	if len(s.transactionsBatch) > 0 {
		if err := s.appendRows("transactions", func(app *duckdb.Appender) error {
			for _, row := range s.transactionsBatch {
				if err := app.AppendRow(row.TxnKey, row.ServerID, row.ServerVersion, row.ServerFlavor, row.GTID, row.ThreadID, row.XID, row.ActorUser, row.ActorHost, row.XAXID, row.StartTime, row.EndTime, row.DurationMS, row.TotalRows, row.EventCount, row.BinlogBytes, row.BinlogPathStart, row.BinlogPathEnd, row.PositionStart, row.PositionEnd, row.Completeness, row.FullBinlogPathStart, row.FullBinlogPathEnd, row.FullPositionStart, row.FullPositionEnd, row.FullBinlogBytes, row.QuerySummary, row.QueryTruncated, row.QueryOriginalBytes); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		s.transactionsBatch = s.transactionsBatch[:0]
	}
	if len(s.txnTablesBatch) > 0 {
		if err := s.appendRows("transaction_tables", func(app *duckdb.Appender) error {
			for _, row := range s.txnTablesBatch {
				if err := app.AppendRow(row.TxnKey, row.TableKey, row.Rows); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		s.txnTablesBatch = s.txnTablesBatch[:0]
	}
	if len(s.txnSQLBatch) > 0 {
		if err := s.appendRows("transaction_sql_contexts", func(app *duckdb.Appender) error {
			for _, row := range s.txnSQLBatch {
				if err := app.AppendRow(row.TxnKey, row.QuerySQL, row.QueryTruncated, row.QueryOriginalBytes); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		s.txnSQLBatch = s.txnSQLBatch[:0]
	}
	if len(s.txnOpsBatch) > 0 {
		if err := s.appendRows("transaction_operations", func(app *duckdb.Appender) error {
			for _, row := range s.txnOpsBatch {
				if err := app.AppendRow(row.TxnKey, row.Operation, row.Rows); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		s.txnOpsBatch = s.txnOpsBatch[:0]
	}
	if len(s.minutesBatch) > 0 {
		if err := s.appendRows("minute_buckets", func(app *duckdb.Appender) error {
			for _, row := range s.minutesBatch {
				if err := app.AppendRow(row.Minute, row.TotalRows, row.TxnCount, row.EventCount, row.BinlogBytes, row.DDLCount); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		s.minutesBatch = s.minutesBatch[:0]
	}
	if len(s.minuteTablesBatch) > 0 {
		if err := s.appendRows("minute_table_rows", func(app *duckdb.Appender) error {
			for _, row := range s.minuteTablesBatch {
				if err := app.AppendRow(row.Minute, row.TableKey, row.Rows); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		s.minuteTablesBatch = s.minuteTablesBatch[:0]
	}
	if len(s.alertsBatch) > 0 {
		if err := s.appendRows("alerts", func(app *duckdb.Appender) error {
			for _, row := range s.alertsBatch {
				if err := app.AppendRow(row.Type, row.Severity, row.TxnKey, zeroTimeToNil(row.Minute), row.Message, row.DetailsJSON, row.GTID); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		s.alertsBatch = s.alertsBatch[:0]
	}

	s.bufferedRows = 0
	s.bufferedBytes = 0
	return nil
}

func (s *DuckDBStore) initSchema() error {
	for _, stmt := range []string{
		`CREATE TABLE IF NOT EXISTS transactions (
			txn_key VARCHAR,
			server_id UINTEGER,
			server_version VARCHAR,
			server_flavor VARCHAR,
			gtid VARCHAR,
			thread_id UINTEGER,
			xid VARCHAR,
			actor_user VARCHAR,
			actor_host VARCHAR,
			xa_xid VARCHAR,
			start_time TIMESTAMP,
			end_time TIMESTAMP,
			duration_ms BIGINT,
			total_rows BIGINT,
			event_count BIGINT,
			binlog_bytes BIGINT,
			binlog_path_start VARCHAR,
			binlog_path_end VARCHAR,
			position_start BIGINT,
			position_end BIGINT,
			completeness VARCHAR,
			full_binlog_path_start VARCHAR,
			full_binlog_path_end VARCHAR,
			full_position_start BIGINT,
			full_position_end BIGINT,
			full_binlog_bytes BIGINT,
			query_summary VARCHAR,
			query_truncated BOOLEAN,
			query_original_bytes BIGINT
		)`,
		`CREATE TABLE IF NOT EXISTS transaction_tables (
			txn_key VARCHAR,
			table_key VARCHAR,
			rows BIGINT
		)`,
		`CREATE TABLE IF NOT EXISTS transaction_sql_contexts (
			txn_key VARCHAR PRIMARY KEY,
			query_sql VARCHAR,
			query_truncated BOOLEAN,
			query_original_bytes BIGINT
		)`,
		`CREATE TABLE IF NOT EXISTS transaction_operations (
			txn_key VARCHAR,
			operation VARCHAR,
			rows BIGINT
		)`,
		`CREATE TABLE IF NOT EXISTS minute_buckets (
			minute TIMESTAMP,
			total_rows BIGINT,
			txn_count BIGINT,
			event_count BIGINT,
			binlog_bytes BIGINT,
			ddl_count BIGINT
		)`,
		`CREATE TABLE IF NOT EXISTS minute_table_rows (
			minute TIMESTAMP,
			table_key VARCHAR,
			rows BIGINT
		)`,
		`CREATE TABLE IF NOT EXISTS alerts (
			type VARCHAR,
			severity VARCHAR,
			txn_key VARCHAR,
			minute TIMESTAMP,
			message VARCHAR,
			details_json VARCHAR,
			gtid VARCHAR
		)`,
	} {
		if _, err := s.db.Exec(stmt); err != nil {
			return err
		}
	}
	return nil
}

func (s *DuckDBStore) appendRows(table string, fill func(app *duckdb.Appender) error) (retErr error) {
	conn, err := s.db.Conn(context.Background())
	if err != nil {
		return err
	}
	defer func() {
		if err := conn.Close(); err != nil && retErr == nil {
			retErr = err
		}
	}()

	return conn.Raw(func(raw any) (retErr error) {
		driverConn, ok := raw.(driver.Conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", raw)
		}
		appender, err := duckdb.NewAppenderFromConn(driverConn, "", table)
		if err != nil {
			return err
		}
		defer func() {
			if err := appender.Close(); err != nil && retErr == nil {
				retErr = err
			}
		}()

		if err := fill(appender); err != nil {
			return err
		}
		return appender.Flush()
	})
}

func (s *DuckDBStore) flushIfNeeded() error {
	if s.bufferedRows >= s.batchRowThreshold || s.bufferedBytes >= s.batchByteThreshold {
		return s.Flush()
	}
	return nil
}

func (s *DuckDBStore) bufferTopLevelRow(bytes int) {
	s.bufferedRows++
	s.bufferedBytes += bytes
}

func (s *DuckDBStore) bufferBytes(bytes int) {
	s.bufferedBytes += bytes
}
