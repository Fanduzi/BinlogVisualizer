package mcpserver

import (
	"fmt"
	"strconv"
	"strings"
)

// BuildFlashbackCLICommand constructs a copyable human CLI command for operator review.
// Passwords are never emitted; operators supply credentials via environment or defaults-file.
func BuildFlashbackCLICommand(in PlanFlashbackInput) string {
	parts := []string{"binlogviz", "flashback"}
	parts = appendInputArgs(parts, in.Paths, in.FromDir, in.Prefix, in.IndexFile, in.Remote)
	parts = appendCommonFilterArgs(parts, commonFilters{
		start:          in.Start,
		end:            in.End,
		tz:             in.TZ,
		startPosition:  in.StartPosition,
		stopPosition:   in.StopPosition,
		includeGTIDs:   in.IncludeGTIDs,
		excludeGTIDs:   in.ExcludeGTIDs,
		includeSchemas: in.IncludeSchemas,
		excludeSchemas: in.ExcludeSchemas,
		includeTables:  in.IncludeTables,
		excludeTables:  in.ExcludeTables,
		dml:            in.DML,
		threadIDs:      in.ThreadIDs,
		where:          in.Where,
		schemaFile:     in.SchemaFile,
		schemaFileDB:   in.SchemaFileDB,
	})
	if strings.TrimSpace(in.Conflict) != "" {
		parts = append(parts, "--conflict", shellQuote(strings.TrimSpace(in.Conflict)))
	}
	if in.ConflictLimit != nil {
		parts = append(parts, "--conflict-limit", strconv.Itoa(*in.ConflictLimit))
	}
	return strings.Join(parts, " ") + " > undo.sql"
}

// BuildRedoCLICommand constructs a copyable human CLI command for operator review.
// Passwords are never emitted; operators supply credentials via environment or defaults-file.
func BuildRedoCLICommand(in PlanRedoInput) string {
	parts := []string{"binlogviz", "redo"}
	parts = appendInputArgs(parts, in.Paths, in.FromDir, in.Prefix, in.IndexFile, in.Remote)
	parts = appendCommonFilterArgs(parts, commonFilters{
		start:          in.Start,
		end:            in.End,
		tz:             in.TZ,
		startPosition:  in.StartPosition,
		stopPosition:   in.StopPosition,
		includeGTIDs:   in.IncludeGTIDs,
		excludeGTIDs:   in.ExcludeGTIDs,
		includeSchemas: in.IncludeSchemas,
		excludeSchemas: in.ExcludeSchemas,
		includeTables:  in.IncludeTables,
		excludeTables:  in.ExcludeTables,
		dml:            in.DML,
		threadIDs:      in.ThreadIDs,
		where:          in.Where,
		schemaFile:     in.SchemaFile,
		schemaFileDB:   in.SchemaFileDB,
	})
	return strings.Join(parts, " ") + " > redo.sql"
}

type commonFilters struct {
	start          string
	end            string
	tz             string
	startPosition  *int64
	stopPosition   *int64
	includeGTIDs   []string
	excludeGTIDs   []string
	includeSchemas []string
	excludeSchemas []string
	includeTables  []string
	excludeTables  []string
	dml            []string
	threadIDs      []string
	where          string
	schemaFile     string
	schemaFileDB   string
}

func appendInputArgs(parts, paths []string, fromDir, prefix, indexFile string, remote *RemoteInput) []string {
	for _, p := range paths {
		parts = append(parts, shellQuote(p))
	}
	if fromDir != "" {
		parts = append(parts, "--from-dir", shellQuote(fromDir))
	}
	if prefix != "" {
		parts = append(parts, "--prefix", shellQuote(prefix))
	}
	if indexFile != "" {
		parts = append(parts, "--index-file", shellQuote(indexFile))
	}
	if remote != nil {
		parts = appendRemoteArgs(parts, remote)
	}
	return parts
}

func appendRemoteArgs(parts []string, r *RemoteInput) []string {
	if r.Host != "" {
		parts = append(parts, "--host", shellQuote(r.Host))
	}
	if r.Port != 0 {
		parts = append(parts, "--port", strconv.FormatUint(uint64(r.Port), 10))
	}
	if r.Socket != "" {
		parts = append(parts, "--socket", shellQuote(r.Socket))
	}
	if r.User != "" {
		parts = append(parts, "--user", shellQuote(r.User))
	}
	if r.ServerID != 0 {
		parts = append(parts, "--server-id", strconv.FormatUint(uint64(r.ServerID), 10))
	}
	if r.StartFile != "" {
		parts = append(parts, "--start-file", shellQuote(r.StartFile))
	}
	if r.StartPos != nil {
		parts = append(parts, "--start-pos", strconv.FormatUint(uint64(*r.StartPos), 10))
	}
	if r.StartGTID != "" {
		parts = append(parts, "--start-gtid", shellQuote(r.StartGTID))
	}
	if r.SSLMode != "" {
		parts = append(parts, "--ssl-mode", shellQuote(r.SSLMode))
	}
	if r.SSLCA != "" {
		parts = append(parts, "--ssl-ca", shellQuote(r.SSLCA))
	}
	if r.SSLCert != "" {
		parts = append(parts, "--ssl-cert", shellQuote(r.SSLCert))
	}
	if r.SSLKey != "" {
		parts = append(parts, "--ssl-key", shellQuote(r.SSLKey))
	}
	if r.DefaultsFile != "" {
		parts = append(parts, "--defaults-file", shellQuote(r.DefaultsFile))
	}
	if r.DefaultsGroupSuffix != "" {
		parts = append(parts, "--defaults-group-suffix", shellQuote(r.DefaultsGroupSuffix))
	}
	return parts
}

func appendCommonFilterArgs(parts []string, f commonFilters) []string {
	if f.tz != "" {
		parts = append(parts, "--tz", shellQuote(f.tz))
	}
	if f.start != "" {
		parts = append(parts, "--start", shellQuote(f.start))
	}
	if f.end != "" {
		parts = append(parts, "--end", shellQuote(f.end))
	}
	if f.startPosition != nil {
		parts = append(parts, "--start-position", strconv.FormatInt(*f.startPosition, 10))
	}
	if f.stopPosition != nil {
		parts = append(parts, "--stop-position", strconv.FormatInt(*f.stopPosition, 10))
	}
	parts = appendSliceFlag(parts, "--include-gtids", f.includeGTIDs)
	parts = appendSliceFlag(parts, "--exclude-gtids", f.excludeGTIDs)
	parts = appendSliceFlag(parts, "--include-schema", f.includeSchemas)
	parts = appendSliceFlag(parts, "--exclude-schema", f.excludeSchemas)
	parts = appendSliceFlag(parts, "--include-table", f.includeTables)
	parts = appendSliceFlag(parts, "--exclude-table", f.excludeTables)
	parts = appendSliceFlag(parts, "--dml", f.dml)
	parts = appendSliceFlag(parts, "--thread-id", f.threadIDs)
	if strings.TrimSpace(f.where) != "" {
		parts = append(parts, "--where", shellQuote(f.where))
	}
	if f.schemaFile != "" {
		parts = append(parts, "--schema-file", shellQuote(f.schemaFile))
	}
	if f.schemaFileDB != "" {
		parts = append(parts, "--schema-file-db", shellQuote(f.schemaFileDB))
	}
	return parts
}

func appendSliceFlag(parts []string, flag string, values []string) []string {
	if len(values) == 0 {
		return parts
	}
	return append(parts, flag, shellQuote(strings.Join(values, ",")))
}

func isSafeShellRune(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') ||
		r == '/' || r == '.' || r == '_' || r == '-' || r == ':' || r == ',' || r == '@'
}

func shellQuote(value string) string {
	if value == "" {
		return "''"
	}
	safe := true
	for _, r := range value {
		if !isSafeShellRune(r) {
			safe = false
			break
		}
	}
	if safe {
		return value
	}
	return fmt.Sprintf("'%s'", strings.ReplaceAll(value, "'", `'\''`))
}
