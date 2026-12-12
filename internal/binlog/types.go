// Package binlog defines raw binlog event types and parser contracts used by the command layer.
package binlog

import (
	"time"

	"binlogviz/internal/model"
)

// RawEvent represents a raw binlog event before normalization.
// This type isolates the analyzer from parser-specific types.
type RawEvent struct {
	Timestamp     time.Time
	BinlogPath    string
	PositionStart int64
	PositionEnd   int64
	BinlogBytes   int64
	EventType     string
	Schema        string
	Table         string
	Query         string // SQL query for QUERY events (e.g., BEGIN, COMMIT)
	QuerySQL      string // Original SQL from Rows_query_log_event (when binlog_rows_query_log_events=ON)
	RawQuerySQL   []byte // Read-only mapped SQL, valid until the owning MappedFile closes.
	ServerID      uint32 // Event-header server ID; zero means unavailable.
	ServerVersion string // Format Description server version, when the event carries one.
	ServerFlavor  string // mysql or mariadb, derived from ServerVersion when available.
	SQLMode       uint64 // Query-event sql_mode (Q_SQL_MODE_CODE). Zero means it was not carried.
	GTID          string
	GTIDSID       string
	GTIDGNO       int64
	// OriginalCommitTimestamp and ImmediateCommitTimestamp are MySQL 8 GTID
	// commit times in microseconds since the Unix epoch. Zero means the event
	// did not carry them (MySQL 5.7, MariaDB, or a zero timestamp).
	OriginalCommitTimestamp  uint64
	ImmediateCommitTimestamp uint64
	ThreadID                 uint32
	XID                      string // Decimal transaction XID; empty means unavailable.
	XIDUint                  uint64
	XAXID                    string // SQL-form XA identifier; empty means unavailable.
	XAOnePhase               bool   // True when XA_PREPARE_LOG_EVENT carries the one-phase flag.
	ActorUser                string
	ActorHost                string
	RowCount                 int
	KeyStatus                string           // has_pk, no_pk, or unknown from TABLE_MAP optional metadata.
	RowImages                []model.RowImage // Set only when row-image capture is on. Nil otherwise.
	RowImagesOmitted         int
	// FlashRows is set only when flashback capture is on. Nil otherwise.
	FlashRows []model.FlashRow
	// flashSchema resolves a table definition when the binlog has no column
	// names (ADR 0030). Set by the parser from its own resolver; nil keeps the
	// row_metadata refusal.
	flashSchema FlashSchemaResolver
	// RedoRows is set only when redo capture is on. Nil otherwise.
	RedoRows []model.RedoRow
	// RowKeys are UPDATE/DELETE primary-key identities from FULL metadata, or
	// from --schema-file when the table map carried no key.
	// Nil when the key is not known. Never guessed from column @1.
	RowKeys []string
	// RowKeysFromSchema marks keys the definition supplied (ADR 0032).
	RowKeysFromSchema bool
	FastPKs           model.IntegerRowKeys
	// schemaKeys is the parser's per-run key cache, shared by every event.
	schemaKeys map[string]definitionKey
	Position   uint32 // Legacy next-event position retained for existing callers and error messages.
}

// Parser defines the interface for parsing binlog files.
// Implementations should wrap parser libraries and emit RawEvents with source metadata populated.
type Parser interface {
	// ParseFiles reads one or more binlog files and calls handler for each event.
	ParseFiles(paths []string, handler func(RawEvent) error) error
}

// EventReuseParser is implemented by parsers whose event may be reused after
// the handler returns. A consumer turns it on only while it handles each event
// before the next one arrives.
type EventReuseParser interface {
	SetEventReuse(on bool)
}

// ParseProgress reports file-relative parse progress for a specific input path occurrence.
type ParseProgress struct {
	Path   string
	Index  int
	Offset int64
}

// ProgressParser optionally reports file-relative parse progress during parsing.
type ProgressParser interface {
	ParseFilesWithProgress(paths []string, onProgress func(ParseProgress), handler func(RawEvent) error) error
}

// OffsetParser parses binlog files starting from a byte offset.
type OffsetParser interface {
	ParseFilesFromOffset(paths []string, offset int64, handler func(RawEvent) error) error
}

// RowImageParser is implemented by parsers that can keep bounded row images.
// Capture stays off unless the caller turns it on, so a normal analyze does not retain cell values.
type RowImageParser interface {
	SetCaptureRowImages(on bool)
}

// FlashbackParser is implemented by parsers that can keep exact row images for undo SQL.
// Capture stays off unless the flashback command turns it on.
type FlashbackParser interface {
	SetCaptureFlashback(on bool)
}

// RedoParser is implemented by parsers that can keep raw row images for
// forward (redo) SQL. Capture stays off unless the redo command turns it on.
type RedoParser interface {
	SetCaptureRedo(on bool)
}
