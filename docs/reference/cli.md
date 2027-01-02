# CLI Reference

This document defines the user-facing contract for the `binlogviz` root command, `binlogviz analyze`, `binlogviz flashback`, `binlogviz redo`, `binlogviz compare`, `binlogviz trend`, `binlogviz snapshot`, `binlogviz schema`, `binlogviz mcp`, `binlogviz workflow run`, `binlogviz workflow resume`, `binlogviz workflow status`, `binlogviz workflow clean`, `binlogviz workflow export`, `binlogviz workflow validate`, and `binlogviz workflow describe`.

If you want the fastest operator path instead of the full contract, start with [Quickstart](../recipe/quickstart.md) or [Analyze Local Binlogs](../recipe/analyze-local-binlogs.md).

## Command Syntax

```bash
binlogviz --version
binlogviz version --format json
binlogviz --lang zh-CN analyze <binlog files...>
binlogviz analyze <binlog files...>
binlogviz analyze --from-dir DIR --prefix PREFIX
binlogviz analyze --from-dir DIR --prefix PREFIX --format json --snapshot-name NAME
binlogviz flashback <binlog files...>
binlogviz flashback --from-dir DIR --prefix PREFIX
binlogviz flashback --from-dir DIR --index-file FILE
binlogviz flashback --host HOST --user USER
binlogviz flashback --socket /var/run/mysqld/mysqld.sock --user USER
binlogviz redo mysql-bin.000123 --plan
binlogviz redo <binlog files...>
binlogviz redo --from-dir DIR --prefix PREFIX
binlogviz redo --host HOST --user USER
binlogviz redo --socket /var/run/mysqld/mysqld.sock --user USER
binlogviz schema
binlogviz schema redo-plan
binlogviz mcp --allow-dir DIR
binlogviz mcp --allow-dir DIR --list-tools
binlogviz compare <current.json> <baseline.json>
binlogviz compare --current-snapshot CURRENT --baseline-snapshot BASELINE
binlogviz trend <snapshot...>
binlogviz trend --from-snapshots 'incident-*'
binlogviz snapshot save <report.json> --name NAME
binlogviz snapshot list
binlogviz snapshot show <name>
binlogviz workflow run <plan.yaml>
binlogviz workflow run <plan.yaml> --output-dir ./artifacts
binlogviz workflow resume <output_dir>
binlogviz workflow resume <output_dir> --rerun analyze:week2
binlogviz workflow status <output_dir>
binlogviz workflow status <output_dir> --format json
binlogviz workflow clean <output_dir>
binlogviz workflow clean <output_dir> --format json
binlogviz workflow clean <output_dir> --apply --include-snapshots
binlogviz workflow export <output_dir>
binlogviz workflow export <output_dir> --output ./incident.zip
binlogviz workflow export <output_dir> -o ./incident.zip
binlogviz workflow export <output_dir> --include-snapshots --format json
binlogviz workflow validate <plan.yaml>
binlogviz workflow validate <plan.yaml> --format json
binlogviz workflow describe <plan.yaml>
binlogviz workflow describe <plan.yaml> --format json
```

## Global Flags

These flags are available on the root command and apply before subcommand execution:

| Flag | Default | Description |
|------|---------|-------------|
| `--lang` | env-detected | Output language, for example `en` or `zh-CN`; it also applies to `--help`. |
| `--quiet`, `-q` | `false` | Suppress ordinary progress and informational stderr lines. Errors and warnings remain; report stdout is unchanged. |
| `--error-format` | `text` or `BINLOGVIZ_ERROR_FORMAT` | Error output format: `text` or `json`. An explicit flag overrides the environment; an invalid or empty explicit value is a usage error (exit 3). JSON error mode also suppresses ordinary informational stderr lines, but not warnings. |
| `--tz` | historical UTC spelling | IANA display zone for rendered timestamps, for example `Asia/Shanghai`. Absent or `UTC` keeps ` UTC` in text, Markdown, and HTML and `Z` in JSON. A --start or --end value with no zone is read in the --tz zone when --tz is set, including --tz UTC, and in the local timezone of the machine running binlogviz when --tz is not set. An empty, unknown, or `Local` name is exit 3. See [output-format.md](output-format.md). |
| `--version`, `-v` | `false` | Print the version string and exit. `binlogviz version` also prints the git commit when the build has one; `binlogviz version --format json` prints `{"schema_version": 1, "version", "commit", "commit_time", "modified", "go_version"}` for scripts and agents (`commit` comes from the Go build info, else from `-ldflags -X binlogviz/internal/version.Commit=…`/`CommitTime=…`, and is `""` for a build with neither). Any other `--format` exits 3. |

## `analyze` Command Syntax

`analyze` accepts exactly one input mode per invocation:

- **Positional file mode**: pass one or more local binlog file paths as positional arguments. `-` reads one binary binlog from stdin.
- **Discovery mode**: pass `--from-dir` and `--prefix` together so BinlogViz resolves matching files from a directory, or `--from-dir` and `--index-file` to follow a server `binlog.index` manifest (the index order is the read order and every listed file must exist).
- **Remote mode** streams binlog events from a live MySQL or MariaDB server as a pseudo-replica. Supply an endpoint through `--host`, `--socket`, or `--defaults-file`. Remote flags are mutually exclusive with positional files, `-`, `--from-dir`, `--prefix`, `--index-file`, `--start-position`, and `--stop-position`.

Default text and JSON reports name, on each transaction, `server_id`, `thread_id`, GTID, and `xid` or XA xid when the binlog events contain them. `user@host` appears only when the binlog stored an invoker. A field the events do not have is left out; the report does not fill in `0` or an empty string. Markdown and HTML follow the same rule.

## Input Rules

### Positional file mode

Use positional arguments when you already know the exact files to analyze.

```bash
binlogviz analyze mysql-bin.000123
binlogviz analyze mysql-bin.000123.gz mysql-bin.000124.zst
cat mysql-bin.000123 | binlogviz analyze -
```

Local files and stdin pipes can be raw binlogs or gzip (`.gz`, magic `0x1f 0x8b`) / zstd (`.zst`, magic `0x28 0xb5 0x2f 0xfd`) compressed binlog archives across `analyze`, `flashback`, `redo`, and `workflow`. Compressed inputs are detected by magic bytes, bypass `mmap` Map-Reduce chunking cleanly via the bounded streaming parser, and report damaged or truncated streams as `corrupt` (exit 5, `details.reason: "corrupt_archive"`). At-rest encrypted binlogs (`binlog_encryption=ON`, header magic `0xfd 'b' 'i' 'n'`, raw or inside `.gz`/`.zst`) cannot be decoded offline and exit 9 (`unsupported`, `details.reason: "encrypted_binlog"`) with guidance to stream decrypted events via `--host`, `--socket`, or `--defaults-file`.

`-` reads one binary binlog (raw, gzip, or zstd) from a pipe or other non-seekable input. Parsing needs seek, so the bytes are copied to a temporary file and deleted when the command finishes. `binlogviz analyze -` on a terminal, or an empty pipe, fails with `Error:` before parsing. A named pipe path is treated the same way. `mysqlbinlog` text output is not a binlog and fails the magic-header check.

### Discovery mode

Use discovery mode when you want BinlogViz to resolve an ordered file set for you.

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin.
```

### Positional vs discovery behavior

- Positional file arguments and discovery flags are mutually exclusive.
- `--from-dir` needs exactly one of `--prefix` or `--index-file`.
- If neither positional files nor a complete discovery pair is provided, the command fails.

For the exact discovery matching, ordering, resolved-file reporting, and invalid-combination contract, see [Input Discovery Reference](input-discovery.md).

### Remote mode

Use remote mode when the binlog files cannot be copied — managed databases, hosts you may not stage on, or space and permission limits.

```bash
export BINLOGVIZ_MYSQL_PASSWORD='secret'
binlogviz analyze --host db.internal --user replica
binlogviz analyze --host db.internal:3307 --user replica --start-file binlog.000041 --start-pos 12345
binlogviz analyze --host db.internal --user replica --start-gtid '3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5'
binlogviz analyze --host mariadb.internal --user replica --start-gtid '0-1-300'
binlogviz analyze --socket /var/run/mysqld/mysqld.sock --user replica
binlogviz analyze --defaults-file ~/.binlogviz.my.cnf
binlogviz flashback --defaults-file ~/.binlogviz.my.cnf --start-file binlog.000041
binlogviz redo --defaults-file ~/.binlogviz.my.cnf --defaults-group-suffix _mtls
```

The client registers as a pseudo-replica (`COM_BINLOG_DUMP`, or `COM_BINLOG_DUMP_GTID` for MySQL GTID start and `@slave_connect_state` for MariaDB) and streams each event through the same byte-level checks as file input. The account needs `REPLICATION SLAVE` and `REPLICATION CLIENT`.

The read is bounded: at connect time the client snapshots `SHOW BINARY LOGS` and stops at the end of the last listed file. Events written after the probe, and a server rotation past the probed list, are excluded rather than racing the report. With no start selector the dump covers the server's whole retained history from its first binlog. `--start-file` must be in the probed list (a purged name fails `input` with `reason: start_file`) and `--start-pos` must not exceed its probed size (`usage`). `--start-gtid` means "the set already consumed": the stream begins at the first transaction after it; a bare `uuid:N` expands to `uuid:1-N`. The GTID set's format selects the wire flavor — MySQL `uuid:intervals` and MariaDB `domain-server-seq` need no `--flavor` flag.

The OS login name is the default account. Set `BINLOGVIZ_MYSQL_PASSWORD` or use an option file to keep the password out of the command line. BinlogViz generates a cryptographically random pseudo-replica ID when `--server-id` is omitted.

`analyze`, `flashback`, and `redo` share the same TLS options.

- `preferred` attempts TLS without verifying the server certificate. It retries in plaintext only if the server advertises no TLS capability, before authentication.
- `required` requires TLS and skips server certificate verification.
- `verify_ca` verifies the certificate chain against the CA certificates in `--ssl-ca` or the system roots. It accepts any hostname on a trusted certificate.
- `verify_identity` also matches the hostname or IP from `--host` against the certificate's subject alternative names. It cannot be used with `--socket` (exit 3); use `verify_ca`, `required`, `preferred`, or `disabled` over a Unix domain socket.
- `disabled` uses plaintext and rejects certificate flags.

Provide `--ssl-cert` and `--ssl-key` together to use a replication account configured with `REQUIRE X509`. Unusable certificate files and TLS certificate verification failures return `input` (exit 4) with `reason: tls`. A connection that drops while reading events returns `input` with `reason: stream`.

```bash
binlogviz analyze --host mysql.example.com --user replica \
  --ssl-mode verify_identity --ssl-ca ca.pem \
  --ssl-cert client-cert.pem --ssl-key client-key.pem
```

#### Connection settings from an option file

`--defaults-file FILE` loads remote connection settings from the named MySQL client option file. BinlogViz reads `~/.my.cnf` or `/etc/my.cnf` only when you name that file explicitly. The flag selects remote mode, and a `host` or `socket` entry can supply the server endpoint.

```ini
[client]
host = db.internal
port = 3307
user = replica
password = "s3cret#not-a-comment"

[binlogviz]
ssl-mode = verify_ca
ssl-ca = /etc/ssl/certs/db-ca.pem

[binlogviz_mtls]
ssl-cert = /etc/ssl/client-cert.pem
ssl-key = /etc/ssl/client-key.pem
```

```bash
chmod 600 ~/.binlogviz.my.cnf
binlogviz analyze --defaults-file ~/.binlogviz.my.cnf
```

- Groups are read in this order, later values winning: `[client]`, `[binlogviz]`, then, with `--defaults-group-suffix SUFFIX`, `[clientSUFFIX]` and `[binlogvizSUFFIX]`. Group names are case-insensitive, and a later key wins inside a group.
- Option names are case-insensitive and `_` and `-` are interchangeable (`ssl_ca` is `ssl-ca`). Supported keys are `host`, `port`, `socket`, `user`, `password`, `ssl-mode`, `ssl-ca`, `ssl-cert`, and `ssl-key`.
- Other keys are ignored in `[client]`/`[clientSUFFIX]`, so a DBA's real option file (`pager`, `default-character-set`, …) works unchanged. In `[binlogviz]`/`[binlogvizSUFFIX]` an unknown key is a usage error (exit 3) naming the key and line; no value is ever printed.
- `!include` and `!includedir` are refused (exit 3): the named file is read alone.
- Use single or double quotes around values containing `#`, `;`, or leading or trailing spaces. Outside quotes, `#` and `;` start comments. After a closing quote, only whitespace or a comment may follow. The supported MySQL escapes are `\\`, `\'`, `\"`, `\n`, `\t`, `\r`, `\b`, and `\s`.
- Explicit flags take precedence over file values. Explicit `--socket` dials the Unix socket and ignores `host`/`port` in the file; explicit `--host` dials TCP and ignores `socket` in the file. When neither `--host` nor `--socket` is passed, `socket` in the file is used if `host` is absent, empty, or `localhost`, or if `socket` came from a higher-precedence group than `host`; a `port` in the file is ignored when using a Unix socket, while an explicit `--port` on the command line fails with exit 3. For passwords, `BINLOGVIZ_MYSQL_PASSWORD` applies only if both sources omit the password. An explicit `password=` supplies an empty password. The default user is the OS login name and the default TLS mode is `preferred`. Port precedence for TCP is `--port`, the file's `port`, the port embedded in `host`, then 3306.
- TLS flags merge before validation, so `ssl-ca` from the file with `--ssl-mode verify_identity` on the command line works for TCP, `ssl-mode = verify_identity` over a Unix socket is refused (exit 3), and `--ssl-mode disabled` over a file that sets `ssl-ca` is refused (exit 3).
- A missing or unreadable file is `input` (exit 4) with `details.reason: "defaults_file"`. A syntax or option error in it is `usage` (exit 3).
- `--defaults-group-suffix` requires `--defaults-file`. Either flag excludes positional files, `-`, `--from-dir`, `--prefix`, `--index-file`, `--start-position`, and `--stop-position`.
- Without `--host` or `--socket`, the file must supply a non-empty `host` or `socket`; otherwise the run fails with a usage error (exit 3).

## Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--start` | none | Start time, inclusive. RFC3339, or `YYYY-MM-DD HH:MM:SS`, with an optional `±HH:MM` or a trailing ` UTC`. Explicit offsets define the instant. A --start or --end value with no zone is read in the --tz zone when --tz is set, including --tz UTC, and in the local timezone of the machine running binlogviz when --tz is not set. |
| `--end` | none | End time, inclusive. Same formats as `--start`. A --start or --end value with no zone is read in the --tz zone when --tz is set, including --tz UTC, and in the local timezone of the machine running binlogviz when --tz is not set. |
| `--start-position` | none | Exact inclusive event boundary on one explicit binlog file. |
| `--stop-position` | none | Exact exclusive event boundary, or EOF, on one explicit binlog file. |
| `--include-gtids` | none | Include complete groups matching a MySQL UUID range set, or MariaDB identities `domain-server-seq` and ranges `domain-server-first..last` (no whitespace next to `..`). A report's `selection.matched_gtid_set` is valid input. |
| `--exclude-gtids` | none | Exclude matching complete groups after include; exclusion wins. |
| `--thread-id` | none | Comma-separated binlog connection ids (`thread_id`): keep only transaction groups written under one of them. The id is connection-scoped and the server reuses it — it is not an application identity. Composes AND-style with the other selectors; a group with no thread id never matches. |
| `--from-dir` | none | Discover binlog files from this directory. Must be used with `--prefix`. |
| `--prefix` | none | Filename prefix used with `--from-dir`. Must be used with `--from-dir`. Optional `.` before the numeric suffix, plus optional `.gz` or `.zst` archive extension; duplicate sequence numbers refuse with exit 4 (`duplicate_sequence`). A complete filename selects that file; for one file, pass the path. |
| `--index-file` | none | Binlog index manifest inside `--from-dir` (for example `binlog.index`). Entries resolve relative to the directory and read in listed order; every entry must be an existing file inside `--from-dir` — `..`, absolute paths to elsewhere, entries whose symlink target escapes, the index listing itself, and a second spelling of one file all refuse rather than clamp or double-read. Mutually exclusive with `--prefix`. |
| `--host` | none | Read binlog events from a live server: `host` or `host:port`. Its presence selects remote input mode. Mutually exclusive with `--socket`. |
| `--port` | `3306` | Explicit port for remote input. Takes precedence over the option file and an embedded host port. Mutually exclusive with `--socket` (and with a Unix socket selected from `--defaults-file`). |
| `--socket` | none | Unix domain socket path for a local MySQL or MariaDB server. Its presence selects remote input mode. Mutually exclusive with `--host`, `--port`, and `--ssl-mode verify_identity`. |
| `--user` | OS login name | Replication account for remote input. |
| `--password` | none | Account password. When omitted, use `password` from the option file or fall back to `BINLOGVIZ_MYSQL_PASSWORD`. |
| `--server-id` | `0` = random | `server_id` the pseudo-replica registers with; a nonzero value, crypto-random when unset. |
| `--start-file` | none | Binlog file name on the server to begin reading from; without it the read covers the server's whole retained history. |
| `--start-pos` | `4` | Byte position in `--start-file`; requires `--start-file` and must be at least 4. |
| `--start-gtid` | none | Executed GTID set to resume after (MySQL `uuid:intervals` or MariaDB `domain-server-seq`); mutually exclusive with `--start-file`/`--start-pos`. |
| `--ssl-mode` | `preferred` | Remote TLS mode. Accepts `disabled`, `preferred`, `required`, `verify_ca`, or `verify_identity`. |
| `--ssl-ca` | none | PEM file of trusted CA certificates for `verify_ca` and `verify_identity`. Defaults to the system root CAs. |
| `--ssl-cert` | none | PEM client certificate for mutual TLS. Requires `--ssl-key`. |
| `--ssl-key` | none | PEM private key for the client certificate. Requires `--ssl-cert`. |
| `--defaults-file` | none | MySQL client option file to read connection settings from. Only this flag reads one; `~/.my.cnf` and `/etc/my.cnf` are never read implicitly. It selects remote input mode. See [Connection settings from an option file](#connection-settings-from-an-option-file). |
| `--defaults-group-suffix` | none | Also read the `[client<suffix>]` and `[binlogviz<suffix>]` groups from `--defaults-file`, after `[client]` and `[binlogviz]`. Requires `--defaults-file`. |
| `--format` | `text` | Report output format: `text`, `json`, `markdown` (alias `md`), `html`, `csv`, or `tsv`. |
| `--output`, `-o` | auto | HTML output file path. Only supported with `--format html`. Default: derived cwd file on a TTY; stdout when stdout is redirected. Use `-` to force stdout. |
| `--csv-dataset` | `tables` | Dataset written by `--format csv`/`tsv`: `tables`, `transactions`, `patterns`, or `fingerprints`. A dataset flag with any other format is a usage error (exit 3). |
| `--snapshot-name` | none | Save the JSON analyze output as `<name>.json`. Requires `--format json`. Without `--workload-id` the save prints one stderr warning: `compare` and `trend` will report unknown comparability for that snapshot. |
| `--snapshot-dir` | home-based default | Directory used when saving a snapshot. Default: `~/.binlogviz/snapshots`. |
| `--workload-id` | none | Explicit workload identity persisted in the analyze report (since report v3). Use the same non-empty token only for snapshots of the same workload. |
| `--sql-context` | `summary` | Query text in every format, including default text, DDL statements, and `--show-patterns`: `summary` (one bounded line), `off` (omit query text and `--show-rows` cell values), or `full` (stored SQL, including DDL statement text, capped at 4096 bytes and marked when cut). MySQL and MariaDB auth-DDL credential literals are redacted in every mode. |
| `--diagnostics` | `full` | How much of `diagnostics` `analyze --format json` includes. `full` is today's object. `summary` keeps coverage, counts, open uncommitted groups, and duration buckets, caps `ddl_events` at `--top` (default 10) with `ddl_events_omitted`, and empties the transaction rankings, file segments, hot intervals, and findings (those are already `transactions`, `timeseries`, `minutes`, and `alerts`). `off` omits `diagnostics`. Text, Markdown, and HTML ignore this flag. An explicit empty value is a usage error (exit 3). A trimmed document carries `"diagnostics_mode": "summary"` or `"off"`. JSON `null` is absent. A non-string is corrupt (exit 5). It is a stdout budget only: `--snapshot-name` always saves full diagnostics, and compare, trend, and `snapshot save` refuse a trimmed document (exit 9, `reduced_diagnostics`). `snapshot list` marks one instead of refusing it. |
| `--top-tables` | inherits `--top` (`10`) | Number of top tables to display in human-readable reports (`0` = unlimited); JSON always retains all table aggregates. Overrides `--top` when set explicitly. |
| `--top-transactions` | inherits `--top` (`10`) | Number of top transactions to include in the report (`0` = unlimited). Overrides `--top` when set explicitly. |
| `--top-threads` | inherits `--top` | Number of top threads or sessions in every format; `0` is unlimited. |
| `--top-rows` | inherits `--top` | Number of hot primary keys in every format; `0` is unlimited. |
| `--top-fingerprints` | inherits `--top` | Number of statement fingerprint groups in the JSON list, text/Markdown/HTML sections, and the `fingerprints` CSV/TSV dataset; `0` is unlimited. The aggregation itself always covers the whole selected workload. |
| `--top` | `10` | Default number of ranked items inherited by `--top-tables`, `--top-transactions`, `--top-threads`, `--top-rows`, `--top-fingerprints`, replica apply-delay slowest transactions, `--diagnostics summary` `ddl_events`, and text detail sections (minutes, patterns). `0` is this default, not unlimited. |
| `--details` | `false` | Show minute details, write-shape patterns, and statement fingerprints in the text report. |
| `--show-minutes` | `false` | Show minute-level activity in the text report. |
| `--show-patterns` | `false` | Show write-shape patterns in the text report. |
| `--show-fingerprints` | `false` | Show the statement fingerprint ranking in the text report. |
| `--detail-store` | `none` | Deprecated transition no-op: only `none` is accepted. Passing `duckdb` fails with exit `3` (`usage`) and migration guidance to use the default bounded streaming and spill engine. |
| `--detect-spikes` | `false` | Enable write spike detection. |
| `--large-trx-rows` | `1000` | Row threshold for large transaction alerts. |
| `--large-trx-duration` | `30s` | Duration threshold for large transaction alerts. |
| `--top-minutes` | `60` | Number of top active minutes to include in the report. |
| `--spike-window` | `5` | Rolling baseline window in minutes for spike detection. |
| `--spike-factor` | `3.0` | Multiplier over baseline to trigger a spike alert. |
| `--spike-min-rows` | `100` | Minimum row count for a minute to be considered a spike candidate. |
| `--include-schema` | none | Comma-separated list of schemas to analyze (all others excluded). |
| `--exclude-schema` | none | Comma-separated list of schemas to skip. |
| `--include-table` | none | Comma-separated objects to analyze (all others excluded). `TABLE` or `SCHEMA.TABLE`, including VIEW, EVENT, FUNCTION, PROCEDURE, and TRIGGER names. |
| `--exclude-table` | none | Comma-separated objects to skip. `TABLE` or `SCHEMA.TABLE`, including VIEW, EVENT, FUNCTION, PROCEDURE, and TRIGGER names. |
| `--dml` | none | Comma-separated ROW kinds to count: `insert`, `update`, `delete`. Combinable. Composes with schema, table, time, position, and GTID filters. A kind filter that matches nothing exits 2: `Error: dml filter matched no events`. |
| `--show-rows` | `false` | Print bounded row values for listed transactions (DELETE before-image, UPDATE changed columns, INSERT after-image). Column names come from `binlog_row_metadata=FULL` when the binlog has them, otherwise from `--schema-file`, otherwise the columns are `@1`..`@N` and the JSON carries `names_from` on the image. `--sql-context off` omits the values. |
| `--schema-file` | none | SQL file of table definitions (`mysqldump --no-data`, or one or more `SHOW CREATE TABLE` results) that must describe the tables as they were at incident time. With `--show-rows` it names the columns when the binlog has no row metadata, and the Summary reports the primary key from that file where the binlog cannot say (ADR 0031). A definition that covers the table but describes a different column count is reported with both counts (`names_note`), not silently ignored. It also supplies the key Hot Rows ranks when the binlog records none (`hot_rows_key_source` in JSON). Optional; `analyze` stays offline. |
| `--schema-file-db` | none | Database for unqualified table names in `--schema-file` when the file has no `USE` and no mysqldump `Database:` header. |

When the binlog is MySQL 8 with `binlog_row_metadata=FULL`, TABLE_MAP optional metadata names each table's primary key (`SIMPLE_PRIMARY_KEY` or `PRIMARY_KEY_WITH_PREFIX`) or records that the table has none. Every format then lists tables that have no primary key and received UPDATE or DELETE rows, ranked by those row counts. A replica applying those rows can scan the table. INSERT-only tables without a primary key are named and are not ranked as that lag risk. One UPDATE or DELETE row is enough to raise a `no_primary_key` warning next to the large-transaction and spike alerts; there is no separate threshold flag. Without FULL metadata the report does not guess: each such table is `unknown`, and the report says primary key presence is unknown because `binlog_row_metadata` is not FULL. `--include-table`, schema filters, `--dml`, and time, position, and GTID selectors apply to this section the same way they apply to Top Tables. The analyze report does not generate undo SQL. `binlogviz flashback` does.

Hot Rows ranks individual primary keys by how many UPDATE and DELETE row images touched them. Each entry has the touch count, the number of distinct transactions, the first and last event time, and the GTID plus file:byte of the first and last transaction (the transaction start, so `mysqlbinlog` or BinlogServer can open that group). Identity comes from the binlog's own metadata when it records one (MySQL 8 `binlog_row_metadata=FULL`'s `SIMPLE_PRIMARY_KEY` or `PRIMARY_KEY_WITH_PREFIX`, using the named columns, not column `@1`); otherwise from the primary key `--schema-file` declares, and that row is marked `[--schema-file]`; a key the binlog also answered stays unmarked. When neither names the key, that table is not ranked and the report says hot-row tracking is unavailable because `binlog_row_metadata` is not FULL. `key_status` and the `no_primary_key` warning still report the binlog metadata alone. A table with no primary key is not ranked in this section. `--top` limits the list; `--top-rows` overrides it; `0` keeps every tracked key. `--sql-context off` hides the key values and keeps the counts. The same filters as Top Tables apply. Tracking keeps at most 8192 primary keys. When a new key arrives after that, it replaces the least-touched key and its touch count starts at the dropped count plus one; the report says the cap was hit and marks that row approximate. A key that was never replaced stays exact. JSON fields: `hot_rows`, `hot_rows_listed`, `hot_rows_omitted`, `hot_row_track_limit`, `hot_rows_overflow`, `hot_rows_note`, `hot_row_unavailable`, `hot_rows_key_source` (the whole ranking came from the definition), `hot_rows[].key_source`.

Statement Fingerprints group the `Rows_query` statement text MySQL logs ahead of each row block (`binlog_rows_query_log_events=ON`): comments are stripped, string/numeric/hex/binary literals and placeholders become `?`, whitespace folds, and literal lists collapse to `(?)`, so `DELETE FROM t WHERE id IN (1, 2, 3)` and `DELETE FROM t WHERE id IN (7)` rank together as one shape. Each group reports statement occurrences, attributed row count, row share, per-table counts, and one bounded sample. Aggregation covers the whole selected workload, including transactions not listed under `--top-transactions`, and respects the same filters. Groups are ranked by rows, then statements, then text. Tracking keeps at most 8192 distinct groups; occurrences beyond the cap are counted in `statement_fingerprints_overflow` instead of being grouped. The text section is opt-in via `--show-fingerprints` or `--details` and says explicitly when the binlog carried no `Rows_query` text. Markdown (`--format markdown`) and HTML (`--format html`) render the Statement Fingerprints table automatically when fingerprints are captured (and render the explicit absent-state note when `--show-fingerprints` or `--details` is set); HTML also provides copy buttons and concise copyable follow-up CLI hints (`analyze` / `flashback --plan`) for local binlog inputs. `--sql-context off` hides samples and keeps the counts. JSON fields: `statement_fingerprints`, `statement_fingerprints_listed`, `statement_fingerprints_omitted`, `statement_fingerprints_overflow`. The `fingerprints` CSV/TSV dataset lists the same bounded ranking.

Position selectors reject discovery and multiple explicit files, reversed/out-of-range/mid-event values, and use `[start, stop)` semantics. Position and time predicates intersect. GTID selectors operate after complete group reconstruction across ordered rotations; anonymous groups match no active selector, including exclude-only selectors. Standalone anonymous DDL and unkeyed context are discarded without preventing a later matching keyed group from being retained. Mixed/conflicting/unresolved flavors fail, and a valid selection with no retained events exits 2 without a report. `--thread-id` selects whole transaction groups by the binlog `thread_id` (the writer's connection id, carried on query events): it is connection-scoped and reused after disconnects, so it identifies sessions, not applications. Transactions with no recorded thread id never match, including under comma-separated multi-id lists.

The DDL Timeline names each DDL's transaction when the binlog has a GTID (MySQL `uuid:seq` or MariaDB `domain-server-seq`), the file byte where that transaction starts (the GTID event's start, not the Query event and not `end_log_pos`), and two copyable values: `mysqlbinlog --stop-position=<N> <file>` and BinlogServer `stop_gtid=<gtid>`. Both replay earlier events and exclude that DDL. No GTID (`GTID_MODE=OFF` or anonymous) omits the GTID and says it is unavailable; the position hint remains. `--sql-context off` still omits only the statement. Exit codes are unchanged.

### Snapshot-saving behavior

`analyze` can optionally persist a JSON snapshot alongside the `stdout` report. `--snapshot-name` always stores full diagnostics in UTC, while `--diagnostics` and `--tz` apply only to `stdout`.

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. \
  --workload-id orders-production \
  --format json \
  --snapshot-name incident_current
```

Rules:

- `--snapshot-name` requires `--format json`
- the snapshot name must be a single file stem containing only letters, digits, `-`, or `_`
- `--snapshot-dir` overrides the default home-based snapshot store
- when `--snapshot-name` is present, the report still goes to `stdout`
- the save confirmation is normally written to `stderr` (see global flags above)

If `--snapshot-dir` is omitted, BinlogViz saves to `~/.binlogviz/snapshots/<name>.json`.

Detail flags for the text report:

```bash
binlogviz analyze mysql-bin.000123 --details --show-minutes --show-patterns
```

## `flashback` Command Syntax

```bash
binlogviz flashback <binlog files...>
binlogviz flashback --from-dir DIR --prefix PREFIX
binlogviz flashback --from-dir DIR --index-file FILE
binlogviz flashback --host db.internal --user replica --start-file binlog.000041 --start-pos 4
binlogviz flashback mysql-bin.000123 --include-table shop.orders --dml delete
binlogviz flashback mysql-bin.000123 --include-table shop.orders --where "user_id < 400"
binlogviz flashback mysql-bin.000123 --schema-file schema.sql
binlogviz flashback mysql-bin.000123 --schema-file schema.sql --schema-file-db shop
binlogviz flashback mysql-bin.000123 --output-dir undo/ --file-per-table
binlogviz flashback mysql-bin.000123 --output-dir undo/ --max-statements-per-file 500
binlogviz flashback verify flashback.sql | mysql --default-character-set=utf8mb4
binlogviz flashback verify flashback.sql --format json
```

`flashback` prints SQL that undoes the selected row changes. stdout is the script. It does not connect to a database except to read remote binlogs. Input rules match `analyze`, including remote mode: positional files, stdin `-`, `--from-dir` with `--prefix` or `--index-file`, or the replication input `--host`/`--port`/`--socket`/`--user`/`--password`/`--server-id`/`--start-file`/`--start-pos`/`--start-gtid`/`--ssl-mode`/`--ssl-ca`/`--ssl-cert`/`--ssl-key`/`--defaults-file`/`--defaults-group-suffix` (see Remote mode for the credential, TLS, start-selector, and option-file contract). A remote read is bounded by the binlog manifest captured at connection time — it never follows. Remote mode rejects positional/discovery input and the local position selectors; `--start-pos` needs `--start-file`, and `--start-gtid` is mutually exclusive with `--start-file`/`--start-pos`. A remote read that starts or ends inside a transaction undoes the delivered part; `partial_transaction` warnings mark selection splits, not window cuts. Always review and test the generated SQL before applying it.

Selectors match `analyze`: `--include-schema`, `--exclude-schema`, `--include-table`, `--exclude-table`, `--dml`, `--start`, `--end`, `--start-position`, `--stop-position` (single explicit file only), `--include-gtids`, `--exclude-gtids`, `--thread-id`, and `--where`. `--schema-file` is optional SQL (`mysqldump --no-data`, or one or more `SHOW CREATE TABLE` results, including `mysql --batch` where newlines inside the statement are `\n`) and is not a filter. When the binlog has no row metadata (MySQL 8.x `MINIMAL`, and 5.7) it also supplies the column names, the type facts, and the primary key; the script comment, stderr, and `--plan` say the key came from that file. An `ALTER` that changes the key drops it with a `schema_file_key_unmodelled` warning, and the undo falls back to matching every column. It must describe each table as it was at incident time. A plain dump needs no `USE`: the database is the `-- Host: ... Database:` header, `--schema-file-db`, or the only schema of that table in the binlog. Several `SHOW CREATE TABLE` results may share one file with no `;` between them. An ambiguous database is a warning, and that definition is not used. A `Database:` header name may contain spaces. When the binlog name is all lower case and the file has the table only under different letter case (a dump from a `lower_case_table_names=0` server for a binlog from a `lower_case_table_names=1` or `2` server), flashback uses that table, warns with the file table name, and still checks the rows against it. A mixed-case binlog name, or two file tables that differ only in case, is not folded. A DELETE becomes `INSERT` of the before-image. An INSERT becomes `DELETE` of the after-image. An UPDATE sets every column to the before-image and matches the primary key from the after-image. Order is reverse binlog order. The undo is one XA transaction and the file does not commit. `mysql --force` does not commit a prefix, and a later `BEGIN`, `START TRANSACTION`, or DDL in the same session does not either (ADR 0014). Apply needs `CREATE`, `CREATE ROUTINE`, and `ALTER ROUTINE` on `binlogviz.*`, `SELECT, INSERT, UPDATE, DELETE` on the tables the undo changes, and the stock `mysql` client. `verify` creates a new finish procedure for that run and drops it at the end. Leftover procedures are removed with `DROP DATABASE binlogviz`. Apply with `binlogviz flashback verify <file> | mysql --default-character-set=utf8mb4`. A comment names the original GTID, or `GTID unavailable`, and `file:start-position`.

The binlog needs `binlog_row_image=FULL`. When it also carries `binlog_row_metadata=FULL` the names, type facts, and key come from it; otherwise `--schema-file` supplies them (see above), and a row with neither is refused. A table with no primary key is matched on every column with `LIMIT 1`, and a comment says so. The `INSERT` of a deleted row does not use `LIMIT 1`.

`--where EXPR` keeps only the rows whose predicate is provably true, ANDed with the other selectors (ADR 0024). The predicate reads the row image the operation matches on: the after image of an INSERT and the before image of a DELETE or an UPDATE. Supported syntax is a subset of MySQL: column names (backquoted when needed), integer and decimal literals, `'quoted'` strings, `X'..'` and `b'..'` literals, `NULL`, `TRUE`, `FALSE`, the comparisons `=`, `<=>`, `<>`, `!=`, `<`, `<=`, `>`, `>=`, `IS [NOT] NULL|TRUE|FALSE`, `[NOT] IN (...)`, `AND`, `OR`, `XOR`, `NOT`, parentheses, arithmetic `+ - * / DIV % MOD`, and the generated-column functions `UPPER`, `LOWER`, `CONCAT`, `CONCAT_WS`, `LENGTH`, `CHAR_LENGTH`, `OCTET_LENGTH`, `CHARACTER_LENGTH`, `JSON_EXTRACT`, `JSON_UNQUOTE`, `MOD`. Everything else — `BETWEEN`, `LIKE`, `REGEXP`, qualified `t.c` names, `COLLATE`, subqueries, other functions — is a usage error before any input is read (`invalid --where ...`). Evaluation follows MySQL's three-valued logic: a predicate that is `NULL`, false, or cannot be verified exactly does not select the row — the binlog carries a charset but never a collation, so a text comparison whose byte order and case-folded order disagree is unverifiable, and so is a number compared to non-numeric text. A predicate naming a column the row does not have is exit 6 with `details.reason` `where_column`. A transaction the predicate keeps only in part warns on stderr like a table or `--dml` selection, and a run with no selected rows left is the same exit 2 as an empty selection.

JSON is rebuilt from the binary document, including JSON inside a `binlog_transaction_compression=ON` transaction, so decimals, datetimes, and the sign of `-0.0` round-trip. A non-`utf8mb4` character column is a charset introducer and hex bytes (`_latin1 0xE9`). `ENUM` is the member index and `SET` is the bitmask. `ENUM` index 0 is restored by saving `@@SESSION.sql_mode`, dropping `STRICT_TRANS_TABLES`, `STRICT_ALL_TABLES`, and `TRADITIONAL` for that statement only, and restoring the saved mode. A zero month or day in a date (`'0000-00-00'`) gets the same wrap with `NO_ZERO_DATE` and `NO_ZERO_IN_DATE` dropped, and a statement that leaves out a generated column logged as `NULL` drops `ERROR_FOR_DIVISION_BY_ZERO`, so a row written by a non-strict session restores under a strict one with strict mode still on (#180). Generated columns are omitted from `INSERT` and `UPDATE` assignments when `CREATE` or `ALTER` in the parsed files names them, including events excluded by `--exclude-gtids`, or when `--schema-file` names them. A schema-file expression is checked when it is integer or `DECIMAL` `+`, `-`, `*`, `/`, `DIV`, `%`, or `MOD`, or `UPPER`, `LOWER`, `CONCAT`, `CONCAT_WS`, `LENGTH`, `CHAR_LENGTH`, or simple JSON extraction. `/` into an integer rounds half away from zero. `/` into `DECIMAL(p,s)` keeps MySQL's default 9-digit division width for integer operands, then rounds half away from zero to scale `s` (`5 / 2` in `DECIMAL(40,4)` is `2.5000`; `1 / 7` in `DECIMAL(40,9)` is `0.142857142`). A logged value that contradicts the expression is exit 6 (kind refused) and prints no SQL, including a quotient written with `div_precision_increment = 0`. A result that does not fit the column, when the logged value is the non-strict clip, is omitted with a warning. An expression that cannot be checked is omitted. stderr warns, and a guard after the session `SET` lines fails apply unless that column is generated on the target. The error line names every mismatched column. A client that continues after the error is switched to a read-only session, so later writes fail. A target column that is generated with a different expression passes the guard and is recomputed. MySQL 8 `TABLE_MAP` optional metadata does not mark generated columns, and a `FULL` image includes both virtual and stored values, so those values are what the check uses. When they equal a checked expression, a real column still cannot be told apart from a generated one. Flashback checks a schema file against those columns and prints nothing when they differ. The error says the file does not match and names the next step: an incident-time dump, an older dump if an `ALTER` came later, or `--include-table` to leave the table out. If a definition was seen and cannot be read, flashback refuses the table and prints nothing. If a selected table has no definition, the script still lists every column and stderr warns that generated columns cannot be ruled out and that apply can stop at `ERROR 3105` and roll the undo back.

`ON DELETE` / `ON UPDATE CASCADE` child rows are not in the binlog and are not restored. Triggers fire on undo. A later change to a selected row within the scanned binlogs refuses the script with exit 7 (`--conflict refuse`, the default). `--conflict guard` matches each undo against the logged after image instead of the primary key alone, a DELETE undo inserts only when the key is absent, and an UPDATE undo that moves a primary key back changes no row when another row now holds that key (instead of failing with `ERROR 1062`). `--plan` prints a JSON plan (`plan_version` 3: transactions, rows per table, conflicts, guarded statements, `would_refuse`, `refusal`, `warnings`) with the exit code the real run would return. A refusal still prints the plan: `refusal` is `{"kind": "conflict"|"refused", "message": ...}` for exit 7 or 6, and `null` otherwise; after `refused` the counts are zero. Each `warnings` entry is `{"code", "message"}`; the codes are `partial_transaction`, `table_definition_missing`, `generated_column_unverified`, `schema_file_db_mismatch`, `schema_file_table_ambiguous`, `schema_file_case_folded`, `schema_file_case_mismatch`, `schema_file_key` and `schema_file_key_unmodelled`, and do not change with `--lang`. `--conflict-limit N` (default 20, `0` for all) sets how many conflicts the plan and the exit 7 error list; `count` is always the full count. Changes outside the scanned binlogs are not seen. A table filter or `--dml` that keeps only some rows of a transaction prints a warning on stderr. Review the script and test it. Apply it in a single session on the primary (`sql_log_bin=1`) so replicas follow under new GTIDs. A statement that fails rolls the undo back, including under `mysql --force`. Do not cut the script into blocks: `binlogviz flashback verify` rejects a file that is missing a piece or the trailer, and `mysql < flashback.sql` commits nothing. A cut prefix followed by `BEGIN` or DDL does not commit it (ADR 0014). `TIMESTAMP` literals are UTC and the script sets `time_zone='+00:00'`. The remaining limits, including a real column whose logged values equal a checked expression (#166) and a column added and then modified or renamed within the parsed binlogs, are in `docs/concept/limitations.md`. `sql_mode=TRADITIONAL` is handled for `ENUM` index 0 (#168).

`--output-dir DIR` writes a directory of split SQL files instead of one stdout script (ADR 0025). It requires at least one of `--file-per-table` or `--max-statements-per-file N`, and those flags require `--output-dir`. `--file-per-table` writes one file set per selected table in the order each table first appears walking the binlog backward, named `<schema>.<table>.sql` (or `<schema>.<table>-NNNNNN.sql` when count splitting also applies). `--max-statements-per-file N` chunks the undo stream at `N` statements per `part-NNNNNN.sql`; combined with `--file-per-table` it bounds each table's file set. `DIR` must be new or empty and its parent must exist — anything else is a usage error. Every file is a complete sealed script on its own: its own procedure, XA transaction, digest, and trailer, verifiable and applicable independently through `binlogviz flashback verify`. The atomic-apply unit is each file, not the run — files of different tables apply in any order (mind foreign keys), while count chunks of one stream must apply in `MANIFEST` order. `MANIFEST` lists the files in apply order. The directory publishes atomically: files stage in a sibling temp directory and rename into place only after every file is fsynced and `MANIFEST` written, so a failure leaves no partial file set. Under `--max-statements-per-file`, a transaction whose undo lands in more than one file warns per GTID on stderr (per-table files alone split a transaction by design and do not warn). `--plan` does not combine with split output.

Exit 6 (`refused`), one `Error:` line, and no SQL when column names are missing, a row image is incomplete, a column cannot be rendered exactly, a seen table definition cannot be read, `--schema-file` does not match the binlog columns, a generated value contradicts the expression, the selected range contains DDL, or `--sql-context off`. Nothing selected is exit 2 with the same `Error:` line as `analyze` and empty stdout. `--sql-context` otherwise has no effect on the script: flashback does not print original statements, and cell values are not redacted. Auth DDL in the selected range is refused as DDL.

## `redo` Command Syntax

```bash
binlogviz redo <binlog files...>
binlogviz redo --from-dir DIR --prefix PREFIX
binlogviz redo --from-dir DIR --index-file FILE
binlogviz redo --host db.internal --user replica --start-file binlog.000041 --start-pos 4
binlogviz redo mysql-bin.000123 --plan
binlogviz redo mysql-bin.000123 --include-table shop.orders --dml insert
binlogviz redo mysql-bin.000123 --include-table shop.orders --where "user_id < 400"
binlogviz redo mysql-bin.000123 --schema-file schema.sql
binlogviz redo mysql-bin.000123 --output-dir replay/ --max-statements-per-file 500
cat mysql-bin.000123 | binlogviz redo -
```

`redo` prints SQL that replays the selected changes in binlog order — the `2sql` direction. stdout is the script, staged until parsing and planning complete, so a refusal or a damaged file leaves nothing behind. It does not connect to a database except to read remote binlogs. Review the script and apply it yourself — to a copy for point-in-time recovery, or for selective replay and audit.

Input rules match `analyze`, including remote mode: positional files, stdin `-`, `--from-dir` with `--prefix` or `--index-file`, or the replication input `--host`/`--port`/`--socket`/`--user`/`--password`/`--server-id`/`--start-file`/`--start-pos`/`--start-gtid`/`--ssl-mode`/`--ssl-ca`/`--ssl-cert`/`--ssl-key`/`--defaults-file`/`--defaults-group-suffix`. A remote read is bounded by the binlog manifest captured at connection time — it never follows. Remote mode rejects positional/discovery input and the local position selectors; `--start-pos` needs `--start-file`, and `--start-gtid` is mutually exclusive with `--start-file`/`--start-pos`. Selectors match `analyze`: `--include-schema`, `--exclude-schema`, `--include-table`, `--exclude-table`, `--dml`, `--start`, `--end`, `--start-position`, `--stop-position` (single explicit file only), `--include-gtids`, `--exclude-gtids`, `--thread-id`, and `--where`. `--schema-file` and `--schema-file-db` follow the flashback contract — the file must describe each table as it was at incident time and is not a filter.

`--where EXPR` keeps only the rows whose predicate is provably true, ANDed with the other selectors. The predicate reads the after image of an INSERT and the before image of a DELETE or an UPDATE — the same matched image, the same expression subset, three-valued result, `where_column` refusal, and partial-transaction warning as `flashback --where` above (ADR 0024). Under `binlog_row_metadata=MINIMAL` the predicate's column names resolve through `--schema-file` or parsed DDL exactly like the emitted columns do; with no resolving definition the `names` refusal still wins.

A logged INSERT emits `INSERT` of the after image, a logged DELETE emits `DELETE` matching the before image, and a logged UPDATE emits `UPDATE` setting the after image and matching the before image — on the primary key when the table map names one, else on every column with `LIMIT 1` and a `no primary key` comment, all matched NULL-safe with `<=>`. Generated columns are omitted from writes when a definition names them, exactly as flashback. Values render through the same literal machinery as undo: JSON rebuilt from the binary document, charset introducers for non-`utf8mb4` text, hex for binary, `b'...'` for BIT, ENUM/SET member labels, and the sql_mode relax-wrap for ENUM index 0, zero dates, and a logged NULL in a generated column.

Transaction boundaries mirror the source stream. A group that logged `BEGIN` emits `BEGIN;`; XID emits `COMMIT;`, a logged ROLLBACK emits `ROLLBACK;`. DDL, ADMIN, and other kept QUERY statements pass through verbatim — implicit-commit work the source never wrapped — with `USE` emitted when the statement's default database differs from the last one emitted. `ROWS_QUERY` annotations become `--` comments, and a GTID event becomes `-- gtid:`/`-- binlog:` comments. A group still open at the end of the input gets a trailer `COMMIT;` plus a stderr warning. XA verbs pass through; a server-generated XA PREPARE marker expands to the `XA END`/`XA PREPARE` pair replay needs. The script opens with `SET` lines matching the flashback session (sql_mode relax, `SET NAMES utf8mb4`, UTC `time_zone`).

The binlog needs `binlog_row_image=FULL`. With `binlog_row_metadata=MINIMAL`, names and type facts come from `--schema-file` or DDL parsed in the scanned files: every comparable fact (base type, signedness, charset, members, precision, FSP) is checked against the row first, and a contradiction, a column-count mismatch, or no resolving definition refuses the script — names alone are not enough. STATEMENT- or MIXED-format input refuses: a statement-format DML event anywhere in the scanned input exits 9 with `details.reason` `statement_format`, since emitting a script would replay changes outside the row selection.

`--output-dir DIR` splits the replay into `part-NNNNNN.sql` files under `DIR` instead of one stdout script (ADR 0025). It requires `--max-statements-per-file N`, which bounds each part at `N` statements (row statements and transaction verbs count; comments do not), and the flag requires `--output-dir`. `DIR` must be new or empty and its parent must exist. Parts preserve binlog order and apply in `MANIFEST` order. Each part is independently executable: it opens with the session `SET` lines and current `USE` context, and when a boundary falls inside a transaction the part ends with `COMMIT;` and the next part reopens the transaction with a continuation comment plus `BEGIN;` — a transaction spanning files warns per GTID on stderr, and no part contains an empty `BEGIN;`/`COMMIT;` stub. The directory publishes atomically through the same staged-rename contract as flashback: a failure leaves no partial file set. There is no `--file-per-table` on `redo` — per-table files would scatter one transaction's replay across files and break binlog order.

`--plan` prints a JSON dry-run plan (`plan_version` 1: `transactions`, `statements`, `passthrough_statements`, `rows`, per-table `tables` counts, `would_refuse`, `refusal`, `warnings`) instead of SQL, with the exit code the real run would return. A refusal (exit 6) or statement-format refusal (exit 9, `details.reason` `statement_format`) still prints the plan with `would_refuse: true`, `refusal` populated, and zeroed counts. A resource ceiling (exit 10) or empty selection (exit 2) prints nothing. `--plan` cannot be combined with split output (`--output-dir` / `--max-statements-per-file`). Its Draft 2020-12 schema is available via `binlogviz schema redo-plan` and `docs/schema/redo-plan.json`.

A refusal exits 6 with `details.reason` — `capture` (row image incomplete), `column_type` (a cell cannot be rendered exactly), `names` (MINIMAL with no definition), `schema` (a definition contradicts the row), `generated_unknown`, `generated_row`, `row_image`, `where_column`, or `truncated_query` — plus `details.table` when it names one table, and no SQL. Resource ceilings (`BINLOGVIZ_SPILL_BYTES`, `BINLOGVIZ_MEMORY_BYTES`) exit 10. Nothing selected is exit 2, empty stdout. Warnings — a table with no definition, a filter that keeps part of a transaction, the cut-transaction trailer — print on stderr and do not change with `--lang`. There is no `verify`/`apply` for redo, no `--follow`, no reconnect/resume, no snapshot input, and no per-table or per-transaction output splitting (ADR 0022; count-based splitting via `--output-dir` is ADR 0025).

## `compare` Command Syntax

```bash
binlogviz compare <current.json> <baseline.json>
binlogviz compare <current.json> <baseline.json> --format text
binlogviz compare <current.json> <baseline.json> --format json
binlogviz compare <current.json> <baseline.json> --format html
binlogviz compare --current-snapshot current --baseline-snapshot baseline
binlogviz compare --current-snapshot current --baseline-snapshot baseline --snapshot-dir /tmp/binlogviz-snapshots
```

`compare` supports two input modes per invocation:

- **File mode**: exactly two positional JSON reports
- **Snapshot mode**: `--current-snapshot` plus `--baseline-snapshot`

### File mode

`compare` accepts exactly two positional arguments in file mode:

- `current.json`: the current BinlogViz analysis report
- `baseline.json`: the baseline BinlogViz analysis report

### Snapshot mode

Snapshot mode loads previously saved analyze JSON reports by name:

- `--current-snapshot`: snapshot name used as the current report
- `--baseline-snapshot`: snapshot name used as the baseline report
- `--snapshot-dir`: optional snapshot directory override; default is `~/.binlogviz/snapshots`

The command does not support discovery mode, binlog files, Markdown output, or mixing file mode with snapshot mode.

## `compare` Input Rules

`compare` only accepts JSON reports generated by `binlogviz analyze --format json`, whether they are loaded from explicit files or from the snapshot store.

Validation rules:

- file mode requires both positional arguments
- snapshot mode requires both `--current-snapshot` and `--baseline-snapshot`
- file mode and snapshot mode cannot be combined
- each input must be readable local JSON
- each input must match the BinlogViz analyze JSON report shape
- the command rejects non-BinlogViz JSON and malformed JSON before rendering begins

Accepted output formats:

| Flag | Default | Description |
|------|---------|-------------|
| `--current-snapshot` | none | Snapshot name used as the current report in snapshot mode. |
| `--baseline-snapshot` | none | Snapshot name used as the baseline report in snapshot mode. |
| `--snapshot-dir` | home-based default | Snapshot directory used in snapshot mode. Default: `~/.binlogviz/snapshots`. |
| `--format` | `text` | Compare report output format: `text`, `json`, or `html`. |

Representative usage:

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. --workload-id orders-production --format json --snapshot-name current > current.json
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. --workload-id orders-production --format json --snapshot-name baseline > baseline.json

binlogviz compare --current-snapshot current --baseline-snapshot baseline
binlogviz compare --current-snapshot current --baseline-snapshot baseline --format json > compare.json
binlogviz compare --current-snapshot current --baseline-snapshot baseline --format html > compare.html

# Legacy file mode remains supported
binlogviz compare current.json baseline.json
binlogviz compare current.json baseline.json --format json > compare.json
binlogviz compare current.json baseline.json --format html > compare.html
```

### Comparability contract

Compare JSON exposes `comparability.verdict` as `comparable`, `not_comparable`, or `unknown`, with stable `reason_codes` and per-input `evidence`. Raw numeric deltas are always rendered. Ordinary causal findings, recommendations, and drilldowns appear only when non-empty workload IDs match, known producer flavor and configured scope are compatible, and report-v3 transaction completeness evidence is adequate.

Different workload IDs, conflicting known flavors or mixed producers, and incompatible scopes are `not_comparable`. Missing identity/provenance/scope, legacy v0-v2 metadata, and missing or partial/unknown completeness evidence are `unknown`. Guarded output contains one prominent comparability finding first and suppresses every ordinary causal narrative. Server ID/version, observed schemas, filenames, and flavor remain evidence only; none can substitute for `--workload-id`.

## `trend` Command Syntax

```bash
binlogviz trend <snapshot-a> <snapshot-b> [<snapshot-c> ...]
binlogviz trend <snapshot-a> <snapshot-b> --baseline-snapshot baseline
binlogviz trend --from-snapshots 'incident-*'
binlogviz trend --from-snapshots 'incident-*' --baseline-snapshot baseline --format html > trend.html
```

`trend` is snapshot-oriented and supports two mutually exclusive input modes per invocation:

- **Explicit snapshot mode**: two or more snapshot names as positional arguments
- **Pattern mode**: `--from-snapshots <pattern>` selects snapshot names from the snapshot store

Rules:

- explicit snapshot mode and pattern mode cannot be combined
- the resolved trend set must contain at least two snapshots
- explicit `trend A B` keeps A→B by default (`--order cli`); pattern mode keeps the snapshot-store selection order
- `--order time` sorts by effective window start time ascending and normally prints `trend: reordered by window start_time: ...` on stderr when that changes the story
- trend uses `snapshot.window.start_time` when present and falls back to `summary.start_time` for older snapshots
- `--baseline-snapshot` is optional and does not automatically become a trend point unless it was selected separately
- all trend formats include pattern trends; `text` and `json` expose `Top Pattern Trends` / `pattern_trends`, and `html` adds an interactive `Pattern Trends` section
- the comparability check covers the optional baseline and every point; one guarded input suppresses causal trend findings, recommendations, and drilldowns while retaining raw points and movements
- HTML trend output defaults to the `share of rows` view and lets you switch to absolute `rows`

Accepted flags:

| Flag | Default | Description |
|------|---------|-------------|
| `--format` | `text` | Trend report output format: `text`, `json`, or `html`. |
| `--from-snapshots` | none | Pattern used to select snapshots by name from the snapshot store. |
| `--baseline-snapshot` | none | Optional snapshot used for per-point delta calculations. |
| `--snapshot-dir` | home-based default | Directory used when loading snapshots. Default: `~/.binlogviz/snapshots`. |
| `--top-tables` | `10` | Number of top-table trend series to include in trend output. |
| `--order` | `cli` | Trend point order: `cli` keeps argument or selection order; `time` sorts by window start time. |

## `snapshot` Command Syntax

```bash
binlogviz snapshot save <report.json> --name NAME
binlogviz snapshot save <report.json> --name NAME --snapshot-dir /tmp/binlogviz-snapshots
binlogviz snapshot list
binlogviz snapshot list --format json
binlogviz snapshot show <name>
binlogviz snapshot show <name> --format json
binlogviz snapshot rename <old-name> <new-name>
binlogviz snapshot delete <name>
```

The `snapshot` command manages analyze JSON reports stored by name.

### `snapshot save`

`snapshot save` copies one analyze JSON report into the snapshot store.

Rules:

- `<report.json>` must be a local JSON file that matches the analyze report shape
- `--name` is required
- `--snapshot-dir` overrides the default `~/.binlogviz/snapshots` location
- successful saves print no payload to `stdout`
- successful saves normally print `Saved snapshot "<name>" to <path>` to `stderr`

Accepted flags:

| Flag | Default | Description |
|------|---------|-------------|
| `--name` | none | Required snapshot name used as the stored snapshot identifier. |
| `--snapshot-dir` | home-based default | Directory used when saving the snapshot. Default: `~/.binlogviz/snapshots`. |

### `snapshot list`

`snapshot list` supports two output modes:

- text mode (default): prints a human-readable table with `name`, `label`, `created_at`, `input_mode`, `window`, and `diagnostics` (`-` when the marker is absent, null, `full`, or not a string; `(empty)` when it is `""`; otherwise the mode). Label, created_at, and window stay for `""`.
- JSON mode: prints a machine-readable object with `snapshot_dir` and `snapshots`. A trimmed file adds `diagnostics_mode` on its entry, including `""`. The key is omitted otherwise. `schema_version` stays 1. List exits 0 either way. Show, compare, trend, and `snapshot save` still refuse `""` (exit 9).

Accepted flags:

- `--format text`
- `--format json`
- `--snapshot-dir /path/to/store`

### `snapshot show`

`snapshot show <name>` supports two output modes:

- text mode (default): prints a small summary to `stdout`, including snapshot name, resolved path, identity metadata, filters, and top-level totals
- JSON mode: prints a machine-readable object containing the normalized snapshot descriptor under `snapshot`

Accepted flags:

- `--format text`
- `--format json`
- `--snapshot-dir /path/to/store`

### `snapshot rename`

`snapshot rename <old-name> <new-name>` renames a stored snapshot in the snapshot store.

Rules:

- both names must pass the same snapshot-name validation as `snapshot save`
- the command keeps the stored snapshot identity aligned with the new file name
- successful renames normally print `Renamed snapshot "<old>" to "<new>" at <path>` to `stderr`

### `snapshot delete`

`snapshot delete <name>` removes one stored snapshot from the snapshot store.

Rules:

- the name must pass snapshot-name validation
- successful deletes normally print `Deleted snapshot "<name>" at <path>` to `stderr`

## Time and Validation Behavior

### Time filters

`--start` and `--end` accept RFC3339 (recommended across machines), `YYYY-MM-DD HH:MM:SS`, that form plus `±HH:MM`, and a trailing ` UTC`. An offset or a trailing ` UTC` is the instant. A --start or --end value with no zone is read in the --tz zone when --tz is set, including --tz UTC, and in the local timezone of the machine running binlogviz when --tz is not set. `--tz UTC` and `--tz Etc/UTC` resolve that value to the same instant. With no `--tz`, report timestamps stay UTC. `--tz Asia/Shanghai` renders those same instants with a numeric offset. `--tz UTC` keeps the ` UTC` / `Z` spelling. Snapshot files stay UTC, including `snapshot save` of a report that was rendered with `--tz`.

A zoneless value that falls in a DST gap or an overlap in that zone is exit 3. The error names the value, the zone, and why, and tells you to add an explicit offset. An offset whose absolute value is greater than 14:00, such as `+24:00` or `+14:30`, or whose minutes are not 00, 30, or 45, is the same exit. `+14:00`, `+05:30`, and `+05:45` are valid.

```bash
binlogviz analyze mysql-bin.000123 \
  --start "2026-03-15T10:00:00Z" \
  --end "2026-03-15T10:30:00Z"

binlogviz analyze mysql-bin.000123 \
  --start "2026-09-12T00:00:00+08:00" \
  --end "2026-09-14T15:00:00+08:00"

binlogviz analyze mysql-bin.000123 \
  --start "2026-09-12 00:00:00" \
  --end "2026-09-14 15:00:00"
```

Validation rules:

- An invalid `--start` value fails with an `invalid start time format` error.
- An invalid `--end` value fails with an `invalid end time format` error.
- If both are provided, `--end` must not be earlier than `--start`.

### Input validation

Validation happens before analysis starts:

- Missing files fail with `file not found: <path>`.
- Unreadable discovery directories fail with a directory read error.
- Discovery mode with no matches fails with `no matching binlog files found under <dir> with prefix "<prefix>"`.
- Invalid input mode combinations fail fast before parsing.

## Error and Invalid Combination Behavior

The command rejects these invalid combinations:

- positional files plus `--from-dir`, `--prefix`, or `--index-file`
- positional files or `-` plus `--host`, `--socket`, `--defaults-file`, or `--defaults-group-suffix`
- `--host`, `--socket`, `--defaults-file`, or `--defaults-group-suffix` plus `--from-dir`, `--prefix`, `--index-file`, `--start-position`, or `--stop-position`
- `--socket` with an empty path, `--socket` plus `--host` or `--port`, an explicit `--port` when `--defaults-file` selects a Unix socket, or `--ssl-mode verify_identity` over a Unix socket
- `--defaults-group-suffix` without `--defaults-file`, or an empty `--defaults-file`
- `--from-dir` without exactly one of `--prefix` or `--index-file`
- `--prefix` or `--index-file` without `--from-dir`
- `--port`, `--user`, `--password`, `--server-id`, `--start-file`, `--start-pos`, `--start-gtid`, `--ssl-mode`, `--ssl-ca`, `--ssl-cert`, or `--ssl-key` without `--host`, `--socket`, or a `host`/`socket` in `--defaults-file`
- `--defaults-file` with no `--host`, no `--socket`, and neither a non-empty `host` nor `socket` in the file
- a missing or unreadable `--defaults-file` (exit 4, `details.reason: "defaults_file"`), or a syntax error, unknown `[binlogviz]` option, `!include`/`!includedir`, or invalid value in it (exit 3)
- `--ssl-cert` without `--ssl-key` or the reverse, and `--ssl-ca`, `--ssl-cert`, or `--ssl-key` with `--ssl-mode disabled`
- `--start-gtid` together with `--start-file` or an explicit `--start-pos`
- `--start-pos` without `--start-file` (`--start-file` alone is allowed; `--start-pos` defaults to `4`)
- a `--host` with an empty host (`:3306`) or empty port (`db:`) half
- `--start-pos` below `4`, `--port 0` or a port past `65535`, an empty `--start-gtid`, or an `--ssl-mode` other than `disabled`/`preferred`/`required`/`verify_ca`/`verify_identity`
- no positional files, no complete discovery pair, and no remote endpoint (`--host`, `--socket`, or `--defaults-file`)
- `--snapshot-name` without `--format json`

Representative failure cases:

```bash
# Invalid: mixed input modes
binlogviz analyze mysql-bin.000123 --from-dir /var/lib/mysql --prefix mysql-bin.

# Invalid: incomplete discovery mode
binlogviz analyze --from-dir /var/lib/mysql
```

## Output Channels

BinlogViz deliberately separates machine-consumable report output from operator-facing status output.

### Standard output (`stdout`)

`stdout` is reserved for the final analysis report:

- text report by default
- JSON report when `--format json` is set
- Markdown report when `--format markdown` (or `--format md`) is set
- HTML report when `--format html` is set

This allows safe shell redirection and scripting.

```bash
binlogviz analyze mysql-bin.000123 --format json > report.json
binlogviz analyze mysql-bin.000123 --format markdown > report.md
binlogviz analyze mysql-bin.000123 --format html > report.html
```

**HTML output note:** On an interactive TTY, `analyze --format html` without `--output` writes a derived cwd file (e.g., `mysql-bin.000123.html`, or `binlogviz-report.html` for multiple files / `--from-dir`). When stdout is a pipe or redirect, the HTML document goes to stdout so `analyze --format html > report.html` is a real report. `--output <path>` writes that path; `--output -` forces stdout. `compare` and `trend` HTML already write stdout.

### Standard error (`stderr`)

`stderr` is used for operator-facing runtime status:

- parse progress output
- `Finalizing analysis...`
- resolved file listings in discovery mode
- snapshot save confirmations when `--snapshot-name` is used
- command errors

This keeps `stdout` clean for pipelines and file redirection.

For the exact channel contract and JSON field-level behavior, see [Output Format Reference](output-format.md).

## `compare` Output Channels

`compare` keeps the same report-to-`stdout` behavior, but it does not emit analyze-style progress output:

- `stdout` carries the final compare report
- `stderr` carries command errors

`compare` output by format:

- `text`: terminal-friendly compare summary with deltas
- `json`: machine-readable compare result
- `html`: self-contained visual compare report with charts

Examples:

```bash
binlogviz compare current.json baseline.json > compare.txt
binlogviz compare current.json baseline.json --format json > compare.json
binlogviz compare current.json baseline.json --format html > compare.html
```

For the compare output structure and user-visible report contents, see [Output Format Reference](output-format.md).

## `snapshot` Output Channels

`snapshot` subcommands use the channels below:

- `snapshot save`: no report payload on `stdout`; save confirmation on `stderr`
- `snapshot list`: snapshot names on `stdout`
- `snapshot show`: snapshot metadata and summary on `stdout`
- command failures: CLI error path on `stderr`

## Examples

### Analyze one file

```bash
binlogviz analyze mysql-bin.000123
```

### Analyze multiple files

```bash
binlogviz analyze mysql-bin.000123 mysql-bin.000124
```

### Analyze with discovery mode

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin.
```

### Render JSON for downstream processing

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. --format json > analyze.json
```

### Tune report size and alerts

```bash
binlogviz analyze mysql-bin.000123 mysql-bin.000124 \
  --top-tables 20 \
  --top-transactions 20 \
  --top-minutes 30 \
  --detect-spikes \
  --spike-window 10 \
  --spike-factor 5.0 \
  --large-trx-rows 5000 \
  --large-trx-duration 60s
```

### Filter by schema or table

```bash
# Only analyze a specific schema
binlogviz analyze mysql-bin.000123 --include-schema mydb

# Exclude system schemas
binlogviz analyze mysql-bin.000123 --exclude-schema mysql,sys,information_schema

# Only analyze specific tables
binlogviz analyze mysql-bin.000123 \
  --include-schema mydb \
  --include-table orders,payments
```

### Compare two JSON reports

```bash
binlogviz compare current.json baseline.json
```

### Render compare JSON for downstream processing

```bash
binlogviz compare current.json baseline.json --format json > compare.json
```

### Render a visual compare report

```bash
binlogviz compare current.json baseline.json --format html > compare.html
```

## `workflow run` Command Syntax

```bash
binlogviz workflow run <plan.yaml>
binlogviz workflow run <plan.yaml> --output-dir ./artifacts
binlogviz workflow run <plan.yaml> --snapshot-dir /tmp/snapshots
```

`workflow run` executes a declarative YAML plan that describes one or more analysis windows, optional compare jobs, and optional trend jobs. Eligible local-file analyze windows run through the same parallel Map-Reduce engine as `binlogviz analyze` (falling back to ordered streaming automatically when ineligible). It produces a deterministic artifact tree plus a `manifest.json`. The manifest always includes a normalized `workflow_summary` object with `findings`, `recommendations`, and `warnings` arrays. That summary is rebuilt best-effort from successful compare/trend JSON artifacts only, so summary warnings never change workflow or step status semantics.

### Plan format

The plan file uses YAML with `version: 1`. The root sections are:

- `version` — required, must be `1`
- `workflow` — workflow name and output directory
- `defaults` — shared input source, analyze options, and snapshot settings
  - `defaults.input`: `from_dir` plus exactly one of `prefix` or `index_file` (same containment and ordering rules as `analyze --from-dir --index-file`). Remote live replication inputs (`--host`, `--socket`, `--defaults-file`) are intentionally outside `plan.yaml` so workflow manifests, Map-Reduce scanning, and `workflow resume` remain deterministic and credential-free; for remote servers, capture snapshots with `binlogviz analyze --host/--socket/--defaults-file --snapshot-name ...` and feed them to `compare` / `trend`.
  - `defaults.analyze`: `format` (`json`), `workload_id` (propagated into report/snapshot metadata so generated `compare` and `trend` reports achieve `comparable` verdict instead of `unknown` / `missing_workload_identity`), `sql_context`, `top_tables`, `top_transactions`, `top_minutes`, `top_threads`, `top_rows`, `top_fingerprints`, `detect_spikes`, `large_trx_rows`, `large_trx_duration`, `spike_window`, `spike_factor`, `spike_min_rows`, `include_schema`, `exclude_schema`, `include_table`, `exclude_table`, `schema_file`, `schema_file_db`, `dml`, `thread_id`, `include_gtids`, `exclude_gtids`.
  - `defaults.snapshot`: `save` (`true`/`false`).
- `windows` — one or more named time windows (`name`, `start`, `end`, plus optional per-window `workload_id` and `input` overrides)
- `compare` — optional compare jobs referencing named windows
- `trend` — optional trend jobs referencing named windows

A runnable sample plan ships at the repository root as `incident.yaml`. It points `from_dir` at `cmd/binlogviz/testdata/sample-binlog` so `binlogviz workflow run incident.yaml` works without a local MySQL datadir. GitHub Release archives ship a bundled `incident.yaml` with `from_dir: testdata/sample-binlog` so the same command works after extract.

Example plan:

```yaml
version: 1
workflow:
  name: incident-investigation
  output_dir: ./artifacts/incident
defaults:
  input:
    from_dir: /var/lib/mysql
    prefix: mysql-bin.
    # Or use index_file: mysql-bin.index instead of prefix
  analyze:
    format: json
    workload_id: orders-production
    top_tables: 10
    # Optional selectors & metadata:
    # schema_file: ./schema.sql
    # dml: [insert, update, delete]
    # thread_id: [42]
    # include_gtids: ["3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"]
  snapshot:
    save: true
windows:
  - name: baseline
    start: 2026-04-09T10:00:00Z
    end: 2026-04-09T10:30:00Z
  - name: incident
    start: 2026-04-09T11:00:00Z
    end: 2026-04-09T11:30:00Z
compare:
  - name: incident_vs_baseline
    current: incident
    baseline: baseline
    formats: [json, html]
trend:
  - name: incident_series
    snapshots: [baseline, incident]
    formats: [json, html]
```

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--output-dir` | plan-defined | Override the plan-defined output directory. |
| `--snapshot-dir` | home-based default | Override the snapshot storage directory. |

### Output layout

```
<output_dir>/
  index.html
  manifest.json
  analyze/
    baseline.json
    incident.json
  compare/
    incident_vs_baseline.json
    incident_vs_baseline.html
  trend/
    incident_series.json
    incident_series.html
```

### Execution order

1. Validate and load the plan
2. Create the output directory layout
3. Run all analyze windows in plan order
4. Run compare jobs in plan order
5. Run trend jobs in plan order
6. Write `manifest.json`
7. Write `index.html`

### Workflow summary rebuild

`workflow run` persists a compact workflow-level rollup into `manifest.json`:

- `workflow_summary.findings`, `workflow_summary.recommendations`, and `workflow_summary.warnings` are always present as normalized arrays
- only successful `compare` and `trend` steps contribute summary items
- summary extraction reads JSON artifacts only
- findings and recommendations are deterministically deduplicated and capped at 5 items each
- missing required top-level arrays append warnings, while present-but-empty arrays remain valid and warning-free
- `index.html` prefers HTML source links for workflow summary items and falls back to JSON when no HTML artifact exists
- workflow summary evidence links append `#anchor` only for HTML source reports; JSON fallback links omit anchors
- summary rebuild is best-effort: missing, unreadable, or invalid summary sources append warning strings instead of failing the workflow
- summary warnings never change workflow or step status semantics

### Error handling

- Plan validation errors fail before any artifact is written
- Runtime step failures stop at the first failed step
- Already written artifacts remain on disk
- `manifest.json` is always written with `status: failed` and the failed step's error
- `index.html` is always written on both success and failure

### Output channels

- `stdout` is unused in v1
- `stderr` carries progress lines and the final manifest path
- `index.html` is written to `<output_dir>/index.html` as a self-contained workflow landing page showing workflow metadata, step status, and artifact links

## `workflow status` Command Syntax

```bash
binlogviz workflow status <output_dir>
binlogviz workflow status <output_dir> --format text
binlogviz workflow status <output_dir> --format json
```

`workflow status` inspects an existing workflow output directory without modifying it. It reads `manifest.json`, checks whether each artifact recorded in the manifest currently exists, carries through the persisted `workflow_summary`, determines whether the workflow root is resumable, and optionally builds a dry-run resume preview when the saved plan can be loaded.

The command is read-only:

- it never executes workflow steps
- it never rewrites `manifest.json`, `index.html`, or any artifact
- it never repairs missing artifacts or snapshots
- it never mutates runtime state on disk

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--format` | `text` | Status output format: `text` or `json`. |

### Runtime inspection behavior

`workflow status` reports these top-level runtime facts:

- workflow name, output root, manifest version, mode, attempt, and manifest status
- `runtime_state`, which is `complete` only when the manifest has `resolved_input_files`, at least one successful step, all recorded artifacts are present, and, if the saved plan can be loaded, reusable snapshots needed for resume are intact; otherwise `incomplete`. A failed discovery with empty steps is `incomplete`, not `complete`.
- `resumable`, which is `true` only when the workflow root passes resume validation
- `resume_error`, which explains why resume is unavailable for legacy manifests, missing plan files, plan hash mismatches, invalid plan loads, or other resume guard failures
- persisted `workflow_summary`, with normalized `findings`, `recommendations`, and `warnings` arrays copied from the manifest without recomputation
- per-step artifact presence, using the recorded artifact paths from the manifest
- `resume_preview`, when the saved plan loads successfully and a dry resume plan can be derived

Legacy manifests remain inspectable. When the manifest is from the pre-v2 format, the command still renders status output but reports `resumable: false` and a non-empty `resume_error`.

### Trust-boundary behavior

`workflow status` only trusts workflow-local rooted plan references. When `manifest.plan_path` resolves outside the workflow root or escapes via symlinks, the plan is treated as untrusted: the command still succeeds and reports full status, but sets `resumable` to `false` and populates `resume_error` with a trust-boundary explanation. Outside-root and symlink-escaped plan paths are rejected before the file is opened. The trust check is performed by `ValidateWorkflowPlanPath(outputDir, planPath)`.

### Output behavior

- supports `text` and `json` only
- fails before rendering when `<output_dir>/manifest.json` cannot be read
- exits 9 (`unsupported`, reason `unsupported_artifact_version`) with empty stdout when a recorded compare or trend JSON artifact has a `schema_version` this build does not know (ADR 0010)
- keeps all output on `stdout`
- does not use `stderr` for progress reporting
- omits `resume_preview` when the plan is unavailable or cannot be loaded

## `workflow clean` Command Syntax

```bash
binlogviz workflow clean <output_dir>
binlogviz workflow clean <output_dir> --format text
binlogviz workflow clean <output_dir> --format json
binlogviz workflow clean <output_dir> --apply
binlogviz workflow clean <output_dir> --apply --include-snapshots
```

`workflow clean` inspects one existing workflow root and reports or deletes orphaned generated files that are no longer referenced by the current `manifest.json`.

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--apply` | `false` | Move discovered cleanup candidates into `<output_dir>/.trash/<id>/` (snapshots: `<snapshot_dir>/.trash/<id>/`) instead of only previewing them. Clean never empties the trash; delete it yourself. |
| `--snapshot-dir` | default snapshot dir | Snapshot directory used by `--include-snapshots`. Clean never takes it from the manifest alone: if `manifest.snapshot_dir` names another directory, clean exits 6 (`snapshot_dir_mismatch`). |
| `--force` | `false` | Also delete unattributed outputs of recorded step kinds, and allow a directory without `ledger.jsonl`. Never reaches beyond the real `analyze/`, `compare/`, `trend/` dirs. |
| `--include-snapshots` | `false` | Include orphaned snapshot JSON files from `manifest.snapshot_dir`. |
| `--format` | `text` | Cleanup output format: `text` or `json`. |

### Cleanup scope and safety guarantees

`workflow clean` is intentionally narrow:

- it scans only workflow-generated directories: `analyze/`, `compare/`, and `trend/`
- it considers only known generated extensions in those directories
- it treats `steps[].artifacts` in the current manifest as the live artifact set
- it treats successful analyze `snapshot_name` values as the live snapshot set
- it never deletes `manifest.json`
- it never deletes `index.html`
- it never deletes plan files
- it never deletes unknown files outside the deterministic workflow artifact set
- it deletes only files recorded in `ledger.jsonl` with a matching sha256 (relative paths only; an absolute or `..` path makes the ledger untrusted, exit 5)
- it refuses (exit 6, `trust_boundary`) when `analyze/`, `compare/` or `trend/` is a symlink, even with `--force`, and never follows a symlinked file
- deletion is a rename into `.trash/<id>/` inside the same root, never an unlink; every target on both sides is checked before the first move, so a refusal leaves nothing half-moved
- with `--include-snapshots`, the snapshot dir is `--snapshot-dir` or the default, and it must match the manifest's `snapshot_dir` (exit 6, `snapshot_dir_mismatch`); exports store `snapshot_dir` as the relative `snapshots`, so after restoring an archive pass `--snapshot-dir <restored>/snapshots`
- `workflow run`, `resume` and `clean` hold an exclusive lock on `<output_dir>/.lock`; a concurrent one exits 6 (`locked`)
- it refuses (exit 9, `unsupported_artifact_version`) and deletes nothing when a recorded compare or trend JSON artifact has a `schema_version` this build does not know, so an older binlogviz never decides what a newer run owns (ADR 0010)

Known generated extensions in scope:

- `analyze`: `.json`
- `compare`: `.json`, `.html`
- `trend`: `.json`, `.html`

### Error behavior

`workflow clean` fails before rendering only when cleanup cannot be evaluated meaningfully:

- `<output_dir>/manifest.json` is missing
- the manifest is unreadable or invalid
- one of the workflow artifact directories is unreadable

Additional rules:

- a missing snapshot directory is not an error; it yields zero snapshot candidates
- per-file delete failures in `--apply` mode do not stop the cleanup pass
- failed deletions are reported in `skipped`
- if any deletion is skipped, the command exits non-zero after writing output

### Output behavior

- `text` mode prints a summary block followed by orphan, deleted, and skipped lists
- `json` mode writes a stable machine-readable object with `workflow_name`, `output_dir`, `mode`, `include_snapshots`, `artifact_orphans`, `snapshot_orphans`, `deleted`, `skipped`, and `counts`
- output is written to `stdout`
- command errors continue to use the normal CLI failure path

### Non-goals

`workflow clean` does not:

- repair workflow state
- rewrite manifest contents
- decide what `resume` should do next
- perform global cleanup outside one workflow root
- implement retention windows, TTLs, or age-based pruning

## `workflow export` Command Syntax

```bash
binlogviz workflow export <output_dir>
binlogviz workflow export <output_dir> --output ./incident.zip
binlogviz workflow export <output_dir> -o ./incident.zip
binlogviz workflow export <output_dir> --include-snapshots
binlogviz workflow export <output_dir> --format json
```

`workflow export` bundles an existing workflow root into a deterministic, read-only zip archive. It reads `manifest.json`, includes `manifest.json` itself, best-effort includes `index.html`, includes only manifest-declared workflow artifacts, and best-effort includes `plan.yaml` from `manifest.plan_path` when present. It never reruns workflow steps, never rebuilds workflow summary, and never mutates files under the workflow root.

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--output`, `-o` | `<output_dir>.zip` | Archive output path. The default is derived from `filepath.Clean(output_dir) + ".zip"`. |
| `--include-snapshots` | `false` | Include only snapshot JSON files referenced by the manifest. |
| `--format` | `text` | Export command result format: `text` or `json`. |

### Export rules and safety guarantees

- `manifest.json` is required and is always included in the archive
- `index.html` is included best-effort and becomes a warning if missing
- workflow artifacts are loaded only from `steps[].artifacts` in the manifest
- artifacts outside the workflow root are skipped with warnings
- `plan.yaml` is included as `plan.yaml` only when `manifest.plan_path` is present, resolves inside the workflow root, is readable, still matches `manifest.plan_sha256`, and still parses as the recorded workflow plan metadata; otherwise it becomes a warning
- snapshots are excluded by default
- with `--include-snapshots`, only referenced snapshot JSON files are considered, and an empty `manifest.snapshot_dir` becomes a warning instead of reading from the current working directory
- missing manifest artifacts, missing snapshots, and missing plan/index inputs become warnings rather than fatal errors
- the archive output path must be outside the workflow root; paths inside the root are rejected
- zip entry ordering, timestamps, and file modes are normalized so repeated exports are deterministic

### Failure behavior

`workflow export` fails before writing a successful result when:

- `<output_dir>/manifest.json` is missing, unreadable, or invalid
- an included artifact cannot be read for reasons other than file absence in optional best-effort paths
- archive creation or writing fails
- the archive output path resolves inside the workflow root

### Output behavior

- all result output is written to `stdout`
- the command does not use `stderr` for progress output
- `text` mode writes a compact operator summary with an optional `Warnings` section
- `json` mode writes a machine-readable object with `workflow_name`, `output_dir`, `archive_path`, `format`, `included_files`, `included_snapshots`, and `warnings`

## `workflow validate` Command Syntax

```bash
binlogviz workflow validate <plan.yaml>
binlogviz workflow validate <plan.yaml> --format text
binlogviz workflow validate <plan.yaml> --format json
```

`workflow validate` answers whether a workflow plan is statically runnable. It reads only `plan.yaml`, loads it with strict YAML field validation, and applies the same static plan validation used by `workflow run` before execution begins.

Validation covers workflow metadata, window definitions, named references, duplicate compare/trend job names, and duplicate format entries inside compare/trend jobs. The command does not inspect `output_dir`, `manifest.json`, `index.html`, or any existing runtime artifacts.

A structurally valid plan still exits zero when `defaults.input.from_dir` looks like a placeholder (for example `PLACEHOLDER/binlog`) or does not exist. Those cases are reported as `warnings` in text and JSON output. They do not make the plan invalid.

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--format` | `text` | Validation result format: `text` or `json`. |

### Success contract

- exits zero when the plan is valid
- writes a text or JSON summary to `stdout`
- reports workflow name, window count, compare job count, trend job count, output root, and any `from_dir` warnings

### Failure contract

- exits non-zero when the plan is invalid or unreadable
- writes a text or JSON error payload to `stdout`
- also returns the CLI error through the normal command failure path, so default CLI execution may emit an error line on `stderr`

## `workflow describe` Command Syntax

```bash
binlogviz workflow describe <plan.yaml>
binlogviz workflow describe <plan.yaml> --format text
binlogviz workflow describe <plan.yaml> --format json
```

`workflow describe` answers how a workflow plan would run without executing it. It reads only `plan.yaml`, requires the plan to pass static validation first, and then renders a deterministic preview derived from the plan alone.

The preview includes workflow metadata, analyze windows, compare jobs, trend jobs, declared dependencies, planned artifact paths, and snapshot names when `defaults.snapshot.save` is enabled. The command does not inspect `output_dir`, `manifest.json`, `index.html`, or any previously generated outputs.

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--format` | `text` | Description output format: `text` or `json`. |

### Output behavior

- supports `text` and `json` only
- does not render HTML
- fails before rendering if the plan is invalid or unreadable
- on failure, writes the error payload to `stdout` and still returns the command error, so default CLI execution may also emit an error line on `stderr`
- preserves plan order for analyze windows, compare jobs, and trend jobs

## `workflow resume` Command Syntax

```bash
binlogviz workflow resume <output_dir>
binlogviz workflow resume <output_dir> --snapshot-dir /tmp/snapshots
binlogviz workflow resume <output_dir> --rerun analyze:week2 --rerun compare:incident_vs_baseline
```

`workflow resume` continues a previously executed workflow from its output directory. It reads the existing `manifest.json`, reuses successful steps, and reruns failed or missing ones. If every step already succeeded with intact artifacts and no `--rerun` selector is given, the command exits 0 and normally prints one `stderr` line: `nothing to resume`. Use `--rerun` to force work on a successful root.

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--snapshot-dir` | home-based default | Override the snapshot storage directory. |
| `--rerun` | none | Repeatable explicit step selector. Forces a specific step to rerun regardless of its previous status. |

### Selector grammar

The `--rerun` flag accepts step selectors in the form `<kind>:<name>`:

| Kind | Name matches | Example |
|------|-------------|---------|
| `analyze` | Window name from the plan | `analyze:week2` |
| `compare` | Compare job name from the plan | `compare:incident_vs_baseline` |
| `trend` | Trend job name from the plan | `trend:incident_series` |

Multiple `--rerun` flags can be combined to force-rerun several steps in one invocation.

### Resume behavior

1. Load the existing `manifest.json` from `<output_dir>`
2. Validate the manifest version (must be v2; legacy pre-v2 manifests are rejected)
3. Verify the plan file hash matches the original run (refuses if the plan changed)
4. For each plan step:
   - If the step succeeded and is not listed in `--rerun`, mark it as reused
   - If the step failed, is missing, or is listed in `--rerun`, execute it again
5. Dependency-aware rerun: rerunning an `analyze` step invalidates downstream `compare` and `trend` steps that reference it
6. Write an updated `manifest.json` with per-step execution status (`executed` or `reused`)
7. Write an updated `index.html` showing mode, attempt number, and per-step execution labels

### Guard conditions

Resume refuses to proceed when:

- `<output_dir>` does not contain a `manifest.json`
- The manifest was produced by a legacy pre-v2 run (missing `manifest_version` field)
- The plan file SHA-256 does not match the `plan_sha256` recorded in the manifest
- The plan path recorded in the manifest resolves outside the workflow root or escapes via symlinks (trust-boundary hard fail)
- A recorded compare or trend JSON artifact has a `schema_version` this build does not know: exit 9 (`unsupported`, reason `unsupported_artifact_version`), nothing is run or rewritten (ADR 0010)

`ValidateWorkflowPlanPath(outputDir, planPath)` is called before the plan file is opened. Outside-root and symlink-escaped paths are rejected unconditionally. `ValidateResumableManifest` now takes four arguments `(m Manifest, outputDir string, planPath string, planSHA256 string)` to enforce the trust boundary during resume validation.

### Output layout

The output layout is identical to `workflow run`. Resume overwrites artifacts for rerun steps and leaves reused step artifacts unchanged.

### Output channels

- `stdout` is unused
- `stderr` carries progress lines and the final manifest path
- `index.html` is written to `<output_dir>/index.html` and includes the resume mode, attempt number, and per-step execution labels (`executed` / `reused`)

## `schema` Command Syntax

```bash
binlogviz schema
binlogviz schema analyze
binlogviz schema flashback-plan
binlogviz schema redo-plan
```

`schema` prints the Draft 2020-12 JSON Schema for any versioned JSON output, derived directly from the Go types the commands marshal (ADR 0017). Running `binlogviz schema` with no argument prints every schema name (one per line): `analyze`, `flashback-plan`, `redo-plan`, `compare`, `trend`, `snapshot-list`, `snapshot-show`, `workflow-validate`, `workflow-describe`, `workflow-status`, `workflow-clean`, `workflow-export`, `version`, and `flashback-verify`. The identical files ship under `docs/schema/<name>.json`. Passing an unknown schema name exits 3 (`usage`).

## `mcp` Command Syntax

```bash
binlogviz mcp --allow-dir /var/lib/mysql
binlogviz mcp --allow-dir /var/lib/mysql --snapshot-dir /var/lib/binlogviz/snapshots
binlogviz mcp --allow-dir . --list-tools
binlogviz mcp --allow-dir /etc/binlogviz --allow-remote
```

`mcp` runs BinlogViz as a pure-Go, read-only Model Context Protocol (MCP) server over stdio. It exposes 8 read-only tools (`analyze_binlog`, `compare_reports`, `trend_snapshots`, `plan_flashback`, `plan_redo`, `list_snapshots`, `show_snapshot`, and `describe_workflow`) backed by in-memory service calls aligned with the published Draft 2020-12 JSON schemas.

Running `binlogviz mcp` without at least one `--allow-dir` and without `--allow-any-path` exits `3` (`usage`) immediately and never waits on stdin. See [Read-Only Stdio MCP Server](../recipe/mcp.md) for client setup and security details.

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--allow-dir` | none (required unless `--allow-any-path`) | Repeatable local read-only directory allowlist. Every file and directory parameter is validated via `filepath.Abs` lexical containment and `filepath.EvalSymlinks` physical containment. Out-of-bounds paths return `kind: "refused"`, `details.reason: "path_not_allowed"`. |
| `--allow-any-path` | `false` | Explicit opt-in to disable the `--allow-dir` allowlist for local read-only file access. Stdin aliases (`-`, `/dev/stdin`) and non-regular devices remain refused. |
| `--snapshot-dir` | none | Optional explicit snapshot store directory authorized for `list_snapshots`, `show_snapshot`, `compare_reports`, and `trend_snapshots`. |
| `--allow-remote` | `false` | Explicit opt-in to allow read-only remote `COM_BINLOG_DUMP` streaming. Disabled by default (`kind: "refused"`, `details.reason: "remote_disabled"`). Credentials come only from host `BINLOGVIZ_MYSQL_PASSWORD` or an allowlisted `--defaults-file`; `password` is never exposed in any tool schema. |
| `--max-output-bytes` | `262144` | Fail-closed maximum response payload size in bytes for any MCP tool call (`kind: "resource"`, `details.reason: "mcp_output_limit"`). Must be positive. |
| `--max-concurrent` | `2` | Maximum number of concurrent heavy analysis tool executions. Must be positive. |
| `--list-tools` | `false` | Print the JSON catalog of registered MCP tools and active sandbox policy to stdout and exit `0` immediately. |

### Output channels

- Normal serving mode: `stdin` and `stdout` carry MCP JSON-RPC frames exclusively; tool execution never writes progress bars or diagnostics to `stdout`.
- `--list-tools` mode: writes the JSON discovery document to `stdout` and exits `0`.
- Startup validation errors exit non-zero (`3` for usage, `4` for inaccessible `--allow-dir`, `8` for stdout write failures) and respect `--error-format`.
