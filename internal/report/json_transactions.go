package report

import "binlogviz/internal/model"

type jsonTransaction struct {
	TxnKey             string         `json:"txn_key"`
	XAXID              string         `json:"xa_xid,omitempty"`
	ServerID           uint32         `json:"server_id,omitempty"`
	ServerVersion      string         `json:"server_version,omitempty"`
	ServerFlavor       string         `json:"server_flavor,omitempty"`
	GTID               string         `json:"gtid,omitempty"`
	ThreadID           uint32         `json:"thread_id,omitempty"`
	XID                string         `json:"xid,omitempty"`
	Actor              *jsonActor     `json:"actor,omitempty"`
	StartTime          string         `json:"start_time"`
	EndTime            string         `json:"end_time"`
	Duration           string         `json:"duration"`
	TotalRows          int            `json:"total_rows"`
	EventCount         int            `json:"event_count"`
	BinlogBytes        int64          `json:"binlog_bytes"`
	BinlogFileStart    string         `json:"binlog_file_start,omitempty"`
	BinlogFileEnd      string         `json:"binlog_file_end,omitempty"`
	PosStart           int64          `json:"pos_start,omitempty"`
	PosEnd             int64          `json:"pos_end,omitempty"`
	Completeness       string         `json:"completeness"`
	ReplayAvailable    bool           `json:"replay_available"`
	ReplayScope        string         `json:"replay_scope,omitempty"`
	ReplayNote         string         `json:"replay_note,omitempty"`
	Tables             map[string]int `json:"tables,omitempty"`
	Operations         map[string]int `json:"operations,omitempty"`
	QuerySummary       string         `json:"query_summary,omitempty"`
	QuerySQL           string         `json:"query_sql,omitempty"`
	QueryTruncated     *bool          `json:"query_truncated,omitempty"`
	QueryOriginalBytes *int           `json:"query_original_bytes,omitempty"`
	MysqlbinlogCmd     string         `json:"mysqlbinlog_cmd,omitempty"`
	Rows               []jsonRowImage `json:"rows,omitempty"`
	RowsOmitted        int            `json:"rows_omitted,omitempty"`
}

type jsonActor struct {
	User string `json:"user,omitempty"`
	Host string `json:"host,omitempty"`
}

type jsonOpenDMLGroup struct {
	TxnKey          string         `json:"txn_key"`
	GTID            string         `json:"gtid,omitempty"`
	StartTime       string         `json:"start_time"`
	EndTime         string         `json:"end_time"`
	Duration        string         `json:"duration"`
	TotalRows       int            `json:"total_rows"`
	Tables          map[string]int `json:"tables,omitempty"`
	BinlogFileStart string         `json:"binlog_file_start,omitempty"`
	BinlogFileEnd   string         `json:"binlog_file_end,omitempty"`
	PosStart        int64          `json:"pos_start,omitempty"`
	PosEnd          int64          `json:"pos_end,omitempty"`
	Note            string         `json:"note"`
}

type jsonDurationBucket struct {
	Label    string `json:"label"`
	TxnCount int    `json:"txn_count"`
}

// jsonApplyDelay is omitted entirely when commit timestamps are unavailable.
// max_delay_us and p95_delay_us are signed microseconds and are 0 when every
// counted pair is equal. They are never a stand-in for a missing timestamp.
type jsonApplyDelay struct {
	Origin       string              `json:"origin"`
	MaxDelayUs   int64               `json:"max_delay_us"`
	P95DelayUs   int64               `json:"p95_delay_us"`
	PeakMinute   string              `json:"peak_minute,omitempty"`
	Transactions []jsonApplyDelayTxn `json:"transactions,omitempty"`
}

type jsonApplyDelayTxn struct {
	GTID                string         `json:"gtid,omitempty"`
	TxnStartFile        string         `json:"txn_start_file,omitempty"`
	TxnStartPos         int64          `json:"txn_start_pos,omitempty"`
	OriginalCommitUs    uint64         `json:"original_commit_us,omitempty"`
	ImmediateCommitUs   uint64         `json:"immediate_commit_us,omitempty"`
	OriginalCommitTime  string         `json:"original_commit_time,omitempty"`
	ImmediateCommitTime string         `json:"immediate_commit_time,omitempty"`
	DelayUs             int64          `json:"delay_us"`
	Tables              map[string]int `json:"tables,omitempty"`
}

func convertOptionalTransactions(txns []model.Transaction, opts Options, serverVersion string) []jsonTransaction {
	if len(txns) == 0 {
		return nil
	}
	return convertTransactions(txns, opts, serverVersion)
}

func convertOpenDMLGroups(groups []model.OpenDMLGroup, opts Options) []jsonOpenDMLGroup {
	if len(groups) == 0 {
		return nil
	}
	out := make([]jsonOpenDMLGroup, len(groups))
	for i, group := range groups {
		out[i] = jsonOpenDMLGroup{
			TxnKey:          group.TxnKey,
			GTID:            group.GTID,
			StartTime:       opts.formatJSONTime(group.StartTime),
			EndTime:         opts.formatJSONTime(group.EndTime),
			Duration:        group.Duration.String(),
			TotalRows:       group.TotalRows,
			Tables:          copyStringIntMap(group.Tables),
			BinlogFileStart: group.BinlogPathStart,
			BinlogFileEnd:   group.BinlogPathEnd,
			PosStart:        group.PositionStart,
			PosEnd:          group.PositionEnd,
			Note:            model.OpenDMLNote,
		}
	}
	return out
}

func convertDurationBuckets(buckets []model.DurationBucket) []jsonDurationBucket {
	if len(buckets) == 0 {
		return nil
	}
	out := make([]jsonDurationBucket, len(buckets))
	for i, bucket := range buckets {
		out[i] = jsonDurationBucket{Label: bucket.Label, TxnCount: bucket.TxnCount}
	}
	return out
}

func convertTransactions(txns []model.Transaction, opts Options, serverVersion string) []jsonTransaction {
	mode := opts.SQLContextMode
	if txns == nil {
		return []jsonTransaction{}
	}
	result := make([]jsonTransaction, len(txns))
	for i, t := range txns {
		jt := jsonTransaction{
			TxnKey:          t.TxnKey,
			XAXID:           t.XAXID,
			ServerID:        t.ServerID,
			ServerVersion:   t.ServerVersion,
			ServerFlavor:    t.ServerFlavor,
			GTID:            t.GTID,
			ThreadID:        t.ThreadID,
			XID:             t.XID,
			StartTime:       opts.formatJSONTime(t.StartTime),
			EndTime:         opts.formatJSONTime(t.EndTime),
			Duration:        t.Duration.String(),
			TotalRows:       t.TotalRows,
			EventCount:      t.EventCount,
			BinlogBytes:     t.BinlogBytes,
			BinlogFileStart: t.BinlogPathStart,
			BinlogFileEnd:   t.BinlogPathEnd,
			PosStart:        t.PositionStart,
			PosEnd:          t.PositionEnd,
			Completeness:    string(t.EffectiveCompleteness()),
			ReplayAvailable: txnReplayAvailable(t),
			Tables:          copyStringIntMap(t.Tables),
			Operations:      copyStringIntMap(t.Operations),
		}
		if t.ActorUser != "" || t.ActorHost != "" {
			jt.Actor = &jsonActor{User: t.ActorUser, Host: t.ActorHost}
		}
		if jt.ReplayAvailable {
			jt.ReplayScope = "full_transaction"
		}
		jt.ReplayNote = stdinReplayNote(t)
		switch mode {
		case SQLContextOff:
			// omit all query-related fields
		case SQLContextFull:
			jt.QuerySummary = t.QuerySummary
			if t.QueryContext != nil {
				jt.QuerySQL = model.DisplayStoredSQL(t.QueryContext.SQL, t.QueryContext.Truncated, t.QueryContext.OriginalBytes)
				jt.QueryTruncated = boolPtr(t.QueryContext.Truncated)
				jt.QueryOriginalBytes = intPtr(t.QueryContext.OriginalBytes)
			}
		case SQLContextSummary:
			fallthrough
		default:
			jt.QuerySummary = t.QuerySummary
			if t.QueryContext != nil {
				jt.QueryTruncated = boolPtr(t.QueryContext.Truncated)
				jt.QueryOriginalBytes = intPtr(t.QueryContext.OriginalBytes)
			}
		}
		jt.MysqlbinlogCmd = mysqlbinlogCmd(t, serverVersion)
		if showRowValues(opts) {
			jt.Rows = convertRowImages(t.RowImages)
			jt.RowsOmitted = t.RowImagesOmitted
		}
		result[i] = jt
	}
	return result
}

func convertApplyDelay(delay *model.ApplyDelay, topN int, opts Options) *jsonApplyDelay {
	shown := visibleApplyDelay(delay, topN)
	if shown == nil {
		return nil
	}
	out := &jsonApplyDelay{
		Origin:     string(shown.Origin),
		MaxDelayUs: shown.Max.Microseconds(),
		P95DelayUs: shown.P95.Microseconds(),
		PeakMinute: opts.formatJSONTime(shown.PeakMinute),
	}
	if len(shown.Transactions) == 0 {
		return out
	}
	out.Transactions = make([]jsonApplyDelayTxn, len(shown.Transactions))
	for i, txn := range shown.Transactions {
		out.Transactions[i] = jsonApplyDelayTxn{
			GTID:                txn.GTID,
			TxnStartFile:        txn.TxnStartPath,
			TxnStartPos:         txn.TxnStartPos,
			OriginalCommitUs:    commitMicros(txn.OriginalCommit),
			ImmediateCommitUs:   commitMicros(txn.ImmediateCommit),
			OriginalCommitTime:  opts.formatCommitJSON(txn.OriginalCommit),
			ImmediateCommitTime: opts.formatCommitJSON(txn.ImmediateCommit),
			DelayUs:             txn.Delay.Microseconds(),
			Tables:              copyStringIntMap(txn.Tables),
		}
	}
	return out
}

func boolPtr(v bool) *bool {
	return &v
}

func intPtr(v int) *int {
	return &v
}
