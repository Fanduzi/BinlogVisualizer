# Remote Module

Replication-protocol client for remote binlog input (ADR 0021): a pseudo-replica `COM_BINLOG_DUMP`/`COM_BINLOG_DUMP_GTID` session over `go-mysql`'s `BinlogSyncer`, bounded to the `SHOW BINARY LOGS` manifest taken at connect time.

## Files

| File | Responsibility |
|------|----------------|
| `remote.go` | Defines the remote connection `Config` (TCP `Host`/`Port` or Unix domain `Socket`) and live dump `Source`. `Open` builds the TLS configuration, probes `SHOW BINARY LOGS` on the authenticated dump connection, validates the start point, and starts the raw dump with retries and logging disabled. Unix sockets normalize bare paths for `go-mysql` protocol detection and dial `"unix"` directly. `preferred` tries plaintext only after a server declares no TLS capability. `NormalizeHost` splits an optional `host:port`. `Source.Next` returns raw event bytes or `io.EOF` on a clean close. |
| `defaults.go` | `LoadDefaultsFile` parses an explicitly named MySQL client option file: `[client]`, `[binlogviz]`, then the `--defaults-group-suffix` variants. Returns `DefaultsOptions` with presence flags and `UseSocket()` group-precedence rules for `socket` vs `host`, so an explicit empty value overrides an earlier one. Read failures wrap `*os.PathError`; syntax and option errors name the file and line and never echo a value. `!include`/`!includedir` are refused. |
| `tls.go` | Loads client key pairs and CA bundles. `verify_ca` verifies the chain in `VerifyConnection`. `verify_identity` uses Go's TLS verification with `ServerName` set to the normalized host and is rejected by `ValidateSocketTLS` over Unix sockets. Either uses the system roots when `--ssl-ca` is omitted. |
| `manifest.go` | `SHOW BINARY LOGS` probe: the ordered `(name, size)` manifest whose last row is the bounded-read end; needs `REPLICATION CLIENT`. `validateStart` fails `--start-file` absent from the manifest (`start_file`) and `--start-pos` past its probed size (`start_pos`) before the dump starts. An empty start file means the server's first binlog, as an empty `MASTER_LOG_FILE` does for a real replica. |
| `gtid.go` | `ParseStartGTID`: tries the MySQL `uuid:intervals` form, then the MariaDB `domain-server-seq` form; the format that parses selects the protocol flavor (`mysql` → `COM_BINLOG_DUMP_GTID`, `mariadb` → `SET @slave_connect_state` + dump). The value means "the set already consumed"; a bare `uuid:N` expands to `uuid:1-N`, while multiple intervals remain literal. MariaDB sets containing an all-zero or empty GTID are rejected because go-mysql serializes them as empty list elements. |
| `errors.go` | `Error{Reason}` taxonomy and `classifyOpenError`: `connect`, `tls`, `auth`, `manifest`, `privilege`, `start_file`, `start_pos`, `stream`. Command layer maps them to `clierr` kinds and `details.reason`. |
| `*_test.go` | Covers flag-value parsing, manifest and start validation, error classification, and the `BinlogStreamer` seam. `tls_test.go` uses an in-process TLS server and ephemeral certificates to exercise chain verification, hostname matching, and mutual TLS. `defaults_test.go` covers group precedence, quoting and escapes, unknown keys, include directives, invalid values, and that no error echoes a password. `fuzz_gtid_test.go` verifies set serialization round trips and `uuid:N` shorthand. |

## Exports

- `type Config` — one remote input request; `Password` is never printed (go-mysql clears it before logging config; the syncer logger is discarded anyway).
- `func Open(ctx, Config) (*Source, error)` — probe, validate, dump.
- `type Source` — `Next(ctx) ([]byte, error)`, `Manifest() []LogFile`, `ServerVersion() string`, `Close()`. Satisfies `binlog.FrameSource`.
- `type LogFile` — one manifest row.
- `type StartPos` — `File` (empty = first binlog), `Pos`.
- `type SSLMode` — `disabled`, `preferred` (the `analyze` default, mysql-client parity), `required`, `verify_ca`, `verify_identity` (`ParseSSLMode` validates).
- `func ValidateTLSFlags(mode SSLMode, ca, cert, key string) error` — the flag combination rule the CLI reports as usage.
- `func ValidateSocketTLS(mode SSLMode) error` — rejects `verify_identity` when connecting over a Unix domain socket.
- `func ParseStartGTID(string) (mysql.GTIDSet, flavor string, error)`
- `func NormalizeHost(host string, port uint16, portSet bool) (string, uint16, error)`
- `type DefaultsOptions` / `func (DefaultsOptions) UseSocket() bool` / `func LoadDefaultsFile(path, groupSuffix string) (DefaultsOptions, error)` — the opt-in option-file reader.
- `type Error` / `type Reason` — typed failures for the command layer.

## Dependencies

- Upstream:
  - `github.com/go-mysql-org/go-mysql` (`client`, `mysql`, `replication`) — protocol client; no new runtime dependency.
  - Standard library only otherwise; `clierr` stays in `cmd`.
- Downstream:
  - `cmd/binlogviz/analyze_remote.go` builds `Config`, maps `Error` to kinds.
  - `internal/binlog` consumes `Source` through the `FrameSource` seam.

## Update Rule

If members, interfaces, or dependencies change, update this file in the same change.
