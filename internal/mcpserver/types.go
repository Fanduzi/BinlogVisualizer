package mcpserver

import "context"

// RemoteInput describes read-only remote COM_BINLOG_DUMP parameters.
// Passwords are never accepted in tool input; credentials come only from
// host-side BINLOGVIZ_MYSQL_PASSWORD or an allowlisted defaults_file.
type RemoteInput struct {
	Host                string  `json:"host,omitempty" jsonschema:"MySQL or MariaDB host for read-only remote binlog streaming"`
	Port                uint16  `json:"port,omitempty" jsonschema:"Server TCP port (defaults to 3306)"`
	Socket              string  `json:"socket,omitempty" jsonschema:"Unix domain socket path (mutually exclusive with host and port)"`
	User                string  `json:"user,omitempty" jsonschema:"MySQL replication user name"`
	ServerID            uint32  `json:"server_id,omitempty" jsonschema:"Pseudo-replica server_id (0 chooses a random non-zero ID)"`
	StartFile           string  `json:"start_file,omitempty" jsonschema:"Remote binlog file name to start streaming from"`
	StartPos            *uint32 `json:"start_pos,omitempty" jsonschema:"Byte offset within start_file (minimum 4, requires start_file)"`
	StartGTID           string  `json:"start_gtid,omitempty" jsonschema:"GTID set to start streaming from (mutually exclusive with start_file and start_pos)"`
	SSLMode             string  `json:"ssl_mode,omitempty" jsonschema:"TLS mode: disabled, preferred, required, verify_ca, or verify_identity"`
	SSLCA               string  `json:"ssl_ca,omitempty" jsonschema:"Path to CA certificate PEM file inside --allow-dir"`
	SSLCert             string  `json:"ssl_cert,omitempty" jsonschema:"Path to client certificate PEM file inside --allow-dir"`
	SSLKey              string  `json:"ssl_key,omitempty" jsonschema:"Path to client private key PEM file inside --allow-dir"`
	DefaultsFile        string  `json:"defaults_file,omitempty" jsonschema:"Path to MySQL client option file inside --allow-dir"`
	DefaultsGroupSuffix string  `json:"defaults_group_suffix,omitempty" jsonschema:"Optional option-group suffix for defaults_file"`
}

// AnalyzeBinlogInput is the input schema for analyze_binlog.
type AnalyzeBinlogInput struct {
	Paths            []string     `json:"paths,omitempty" jsonschema:"Explicit local binlog file paths (raw, .gz, or .zst) inside --allow-dir"`
	FromDir          string       `json:"from_dir,omitempty" jsonschema:"Directory inside --allow-dir for binlog discovery (use with prefix or index_file)"`
	Prefix           string       `json:"prefix,omitempty" jsonschema:"Binlog filename prefix inside from_dir (mutually exclusive with index_file)"`
	IndexFile        string       `json:"index_file,omitempty" jsonschema:"Server binlog.index manifest inside from_dir (mutually exclusive with prefix)"`
	Remote           *RemoteInput `json:"remote,omitempty" jsonschema:"Opt-in read-only remote binlog dump configuration (requires --allow-remote)"`
	Start            string       `json:"start,omitempty" jsonschema:"Start time filter (RFC3339 or YYYY-MM-DD HH:MM:SS)"`
	End              string       `json:"end,omitempty" jsonschema:"End time filter (RFC3339 or YYYY-MM-DD HH:MM:SS)"`
	TZ               string       `json:"tz,omitempty" jsonschema:"IANA display time zone for rendered timestamps (for example Asia/Shanghai)"`
	StartPosition    *int64       `json:"start_position,omitempty" jsonschema:"Inclusive start event byte boundary for a single explicit binlog file"`
	StopPosition     *int64       `json:"stop_position,omitempty" jsonschema:"Exclusive stop event byte boundary or EOF for a single explicit binlog file"`
	IncludeGTIDs     []string     `json:"include_gtids,omitempty" jsonschema:"Include only transactions matching these GTID sets"`
	ExcludeGTIDs     []string     `json:"exclude_gtids,omitempty" jsonschema:"Exclude transactions matching these GTID sets"`
	IncludeSchemas   []string     `json:"include_schemas,omitempty" jsonschema:"Include only these schemas"`
	ExcludeSchemas   []string     `json:"exclude_schemas,omitempty" jsonschema:"Exclude these schemas"`
	IncludeTables    []string     `json:"include_tables,omitempty" jsonschema:"Include only these tables (table or schema.table)"`
	ExcludeTables    []string     `json:"exclude_tables,omitempty" jsonschema:"Exclude these tables (table or schema.table)"`
	DML              []string     `json:"dml,omitempty" jsonschema:"Include only these DML kinds: insert, update, delete"`
	ThreadIDs        []string     `json:"thread_ids,omitempty" jsonschema:"Include only transactions written by these binlog connection thread IDs"`
	DetectSpikes     bool         `json:"detect_spikes,omitempty" jsonschema:"Enable write spike detection alerts"`
	LargeTrxRows     int          `json:"large_trx_rows,omitempty" jsonschema:"Row threshold for large-transaction alerts"`
	LargeTrxDuration string       `json:"large_trx_duration,omitempty" jsonschema:"Duration threshold for large-transaction alerts (for example 30s)"`
	SpikeWindow      int          `json:"spike_window,omitempty" jsonschema:"Rolling baseline window in minutes for spike detection"`
	SpikeFactor      float64      `json:"spike_factor,omitempty" jsonschema:"Multiplier above baseline to trigger a spike alert"`
	SpikeMinRows     int          `json:"spike_min_rows,omitempty" jsonschema:"Minimum rows in a minute to trigger a spike alert"`
	SchemaFile       string       `json:"schema_file,omitempty" jsonschema:"Path to SQL DDL schema dump inside --allow-dir for Hot Rows keys and show_rows column names"`
	SchemaFileDB     string       `json:"schema_file_db,omitempty" jsonschema:"Default database for unqualified table definitions in schema_file"`
	WorkloadID       string       `json:"workload_id,omitempty" jsonschema:"Optional workload identity label recorded in the report"`
	Diagnostics      string       `json:"diagnostics,omitempty" jsonschema:"Diagnostics JSON budget: summary (default), full, or off"`
	Top              int          `json:"top,omitempty" jsonschema:"Default ranked item limit (default 10, max 50)"`
	TopTables        *int         `json:"top_tables,omitempty" jsonschema:"Override ranked table limit (max 50)"`
	TopTransactions  *int         `json:"top_transactions,omitempty" jsonschema:"Override ranked transaction limit (max 50, or 1..20 when show_rows is true)"`
	TopThreads       *int         `json:"top_threads,omitempty" jsonschema:"Override ranked thread limit (max 50)"`
	TopRows          *int         `json:"top_rows,omitempty" jsonschema:"Override hot primary-key limit (max 50)"`
	TopFingerprints  *int         `json:"top_fingerprints,omitempty" jsonschema:"Override statement fingerprint limit (max 50)"`
	SQLContext       string       `json:"sql_context,omitempty" jsonschema:"Query text mode: summary (default), full, or off"`
	ShowRows         bool         `json:"show_rows,omitempty" jsonschema:"Include bounded row images; requires a narrowing filter and caps top_transactions at 20"`
}

// CompareReportsInput is the input schema for compare_reports.
type CompareReportsInput struct {
	CurrentSnapshot    string `json:"current_snapshot,omitempty" jsonschema:"Current snapshot name inside snapshot_dir"`
	BaselineSnapshot   string `json:"baseline_snapshot,omitempty" jsonschema:"Baseline snapshot name inside snapshot_dir"`
	SnapshotDir        string `json:"snapshot_dir,omitempty" jsonschema:"Optional snapshot directory override inside allowed directories"`
	CurrentReportPath  string `json:"current_report_path,omitempty" jsonschema:"Path to current analyze JSON report inside --allow-dir"`
	BaselineReportPath string `json:"baseline_report_path,omitempty" jsonschema:"Path to baseline analyze JSON report inside --allow-dir"`
}

// TrendSnapshotsInput is the input schema for trend_snapshots.
type TrendSnapshotsInput struct {
	Snapshots        []string `json:"snapshots,omitempty" jsonschema:"Ordered list of at least 2 snapshot names (mutually exclusive with from_snapshots)"`
	FromSnapshots    string   `json:"from_snapshots,omitempty" jsonschema:"Glob pattern selecting at least 2 snapshots (mutually exclusive with snapshots)"`
	BaselineSnapshot string   `json:"baseline_snapshot,omitempty" jsonschema:"Optional baseline snapshot name for delta calculation"`
	SnapshotDir      string   `json:"snapshot_dir,omitempty" jsonschema:"Optional snapshot directory override inside allowed directories"`
	Order            string   `json:"order,omitempty" jsonschema:"Snapshot ordering: cli (default) or time"`
	TopTables        int      `json:"top_tables,omitempty" jsonschema:"Maximum table trends to include (default 10, max 50)"`
	TZ               string   `json:"tz,omitempty" jsonschema:"IANA display time zone for rendered timestamps"`
}

// PlanFlashbackInput is the input schema for plan_flashback (dry-run only).
type PlanFlashbackInput struct {
	Paths          []string     `json:"paths,omitempty" jsonschema:"Explicit local binlog file paths inside --allow-dir"`
	FromDir        string       `json:"from_dir,omitempty" jsonschema:"Directory inside --allow-dir for binlog discovery (use with prefix or index_file)"`
	Prefix         string       `json:"prefix,omitempty" jsonschema:"Binlog filename prefix inside from_dir (mutually exclusive with index_file)"`
	IndexFile      string       `json:"index_file,omitempty" jsonschema:"Server binlog.index manifest inside from_dir (mutually exclusive with prefix)"`
	Remote         *RemoteInput `json:"remote,omitempty" jsonschema:"Opt-in read-only remote binlog dump configuration (requires --allow-remote)"`
	Start          string       `json:"start,omitempty" jsonschema:"Start time filter (RFC3339 or YYYY-MM-DD HH:MM:SS)"`
	End            string       `json:"end,omitempty" jsonschema:"End time filter (RFC3339 or YYYY-MM-DD HH:MM:SS)"`
	TZ             string       `json:"tz,omitempty" jsonschema:"IANA time zone for interpreting zoneless start/end values"`
	StartPosition  *int64       `json:"start_position,omitempty" jsonschema:"Inclusive start event byte boundary for a single explicit binlog file"`
	StopPosition   *int64       `json:"stop_position,omitempty" jsonschema:"Exclusive stop event byte boundary or EOF for a single explicit binlog file"`
	IncludeGTIDs   []string     `json:"include_gtids,omitempty" jsonschema:"Include only transactions matching these GTID sets"`
	ExcludeGTIDs   []string     `json:"exclude_gtids,omitempty" jsonschema:"Exclude transactions matching these GTID sets"`
	IncludeSchemas []string     `json:"include_schemas,omitempty" jsonschema:"Include only these schemas"`
	ExcludeSchemas []string     `json:"exclude_schemas,omitempty" jsonschema:"Exclude these schemas"`
	IncludeTables  []string     `json:"include_tables,omitempty" jsonschema:"Include only these tables"`
	ExcludeTables  []string     `json:"exclude_tables,omitempty" jsonschema:"Exclude these tables"`
	DML            []string     `json:"dml,omitempty" jsonschema:"Include only these DML kinds: insert, update, delete"`
	ThreadIDs      []string     `json:"thread_ids,omitempty" jsonschema:"Include only transactions written by these binlog connection thread IDs"`
	Where          string       `json:"where,omitempty" jsonschema:"Row-level SQL WHERE predicate filtering logged rows"`
	SchemaFile     string       `json:"schema_file,omitempty" jsonschema:"Path to SQL DDL schema dump inside --allow-dir"`
	SchemaFileDB   string       `json:"schema_file_db,omitempty" jsonschema:"Default database for unqualified table definitions in schema_file"`
	SQLContext     string       `json:"sql_context,omitempty" jsonschema:"SQL context mode: summary (default), full, or off"`
	Conflict       string       `json:"conflict,omitempty" jsonschema:"Conflict policy: refuse (default) or guard"`
	ConflictLimit  *int         `json:"conflict_limit,omitempty" jsonschema:"Maximum later-write conflicts to list (default 20, max 100)"`
}

// PlanRedoInput is the input schema for plan_redo (dry-run only).
type PlanRedoInput struct {
	Paths          []string     `json:"paths,omitempty" jsonschema:"Explicit local binlog file paths inside --allow-dir"`
	FromDir        string       `json:"from_dir,omitempty" jsonschema:"Directory inside --allow-dir for binlog discovery (use with prefix or index_file)"`
	Prefix         string       `json:"prefix,omitempty" jsonschema:"Binlog filename prefix inside from_dir (mutually exclusive with index_file)"`
	IndexFile      string       `json:"index_file,omitempty" jsonschema:"Server binlog.index manifest inside from_dir (mutually exclusive with prefix)"`
	Remote         *RemoteInput `json:"remote,omitempty" jsonschema:"Opt-in read-only remote binlog dump configuration (requires --allow-remote)"`
	Start          string       `json:"start,omitempty" jsonschema:"Start time filter (RFC3339 or YYYY-MM-DD HH:MM:SS)"`
	End            string       `json:"end,omitempty" jsonschema:"End time filter (RFC3339 or YYYY-MM-DD HH:MM:SS)"`
	TZ             string       `json:"tz,omitempty" jsonschema:"IANA time zone for interpreting zoneless start/end values"`
	StartPosition  *int64       `json:"start_position,omitempty" jsonschema:"Inclusive start event byte boundary for a single explicit binlog file"`
	StopPosition   *int64       `json:"stop_position,omitempty" jsonschema:"Exclusive stop event byte boundary or EOF for a single explicit binlog file"`
	IncludeGTIDs   []string     `json:"include_gtids,omitempty" jsonschema:"Include only transactions matching these GTID sets"`
	ExcludeGTIDs   []string     `json:"exclude_gtids,omitempty" jsonschema:"Exclude transactions matching these GTID sets"`
	IncludeSchemas []string     `json:"include_schemas,omitempty" jsonschema:"Include only these schemas"`
	ExcludeSchemas []string     `json:"exclude_schemas,omitempty" jsonschema:"Exclude these schemas"`
	IncludeTables  []string     `json:"include_tables,omitempty" jsonschema:"Include only these tables"`
	ExcludeTables  []string     `json:"exclude_tables,omitempty" jsonschema:"Exclude these tables"`
	DML            []string     `json:"dml,omitempty" jsonschema:"Include only these DML kinds: insert, update, delete"`
	ThreadIDs      []string     `json:"thread_ids,omitempty" jsonschema:"Include only transactions written by these binlog connection thread IDs"`
	Where          string       `json:"where,omitempty" jsonschema:"Row-level SQL WHERE predicate filtering logged rows"`
	SchemaFile     string       `json:"schema_file,omitempty" jsonschema:"Path to SQL DDL schema dump inside --allow-dir"`
	SchemaFileDB   string       `json:"schema_file_db,omitempty" jsonschema:"Default database for unqualified table definitions in schema_file"`
}

// ListSnapshotsInput is the input schema for list_snapshots.
type ListSnapshotsInput struct {
	SnapshotDir string `json:"snapshot_dir,omitempty" jsonschema:"Optional snapshot directory override inside allowed directories"`
	TZ          string `json:"tz,omitempty" jsonschema:"IANA display time zone for rendered timestamps"`
}

// ShowSnapshotInput is the input schema for show_snapshot.
type ShowSnapshotInput struct {
	Name        string `json:"name" jsonschema:"Snapshot name to inspect"`
	SnapshotDir string `json:"snapshot_dir,omitempty" jsonschema:"Optional snapshot directory override inside allowed directories"`
	TZ          string `json:"tz,omitempty" jsonschema:"IANA display time zone for rendered timestamps"`
}

// DescribeWorkflowInput is the input schema for describe_workflow (static validate + describe only).
type DescribeWorkflowInput struct {
	PlanPath string `json:"plan_path" jsonschema:"Path to workflow plan.yaml inside --allow-dir"`
	TZ       string `json:"tz,omitempty" jsonschema:"IANA display time zone for rendered window timestamps"`
}

// ToolOutput carries the schema-aligned JSON payload plus optional operator notes.
type ToolOutput struct {
	JSON             []byte
	SuggestedCommand string
	Notes            []string
}

// Backend executes the 8 read-only BinlogViz operations in-memory without touching stdio or globals.
type Backend interface {
	AnalyzeBinlog(ctx context.Context, in AnalyzeBinlogInput, checkFile func(string) (string, error)) (ToolOutput, error)
	CompareReports(ctx context.Context, in CompareReportsInput) (ToolOutput, error)
	TrendSnapshots(ctx context.Context, in TrendSnapshotsInput, checkSnapshotFile func(string, string) error) (ToolOutput, error)
	PlanFlashback(ctx context.Context, in PlanFlashbackInput, checkFile func(string) (string, error)) (ToolOutput, error)
	PlanRedo(ctx context.Context, in PlanRedoInput, checkFile func(string) (string, error)) (ToolOutput, error)
	ListSnapshots(ctx context.Context, in ListSnapshotsInput) (ToolOutput, error)
	ShowSnapshot(ctx context.Context, in ShowSnapshotInput) (ToolOutput, error)
	DescribeWorkflow(ctx context.Context, in DescribeWorkflowInput) (ToolOutput, error)
}
