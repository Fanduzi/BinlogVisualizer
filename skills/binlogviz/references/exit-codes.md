# BinlogViz Exit Codes & JSON Error Reference

Pass `--error-format json` (or `BINLOGVIZ_ERROR_FORMAT=json`) to emit one locale-independent JSON error line on `stderr`:

```json
{"error":{"kind":"refused","code":6,"message":"...","details":{"reason":"row_metadata","table":"shop.orders"}}}
```

`kind` and `code` never change with `--lang`; only `message` is localized.

## Exit Codes (`0`–`11`)

| Exit | `error.kind` | Meaning & Agent Action |
|---|---|---|
| `0` | — | Success. |
| `1` | `error` | General failure with no narrower kind (e.g. open `BEGIN` or unclassified `QUERY`). |
| `2` | `no_data` | Complete binlog, zero events/rows matched time window or filters (`stdout` empty). Broaden selectors. |
| `3` | `usage` | Bad command/flag/arg: invalid `--format`, `--error-format`, `--diagnostics`, `--tz` (unknown/`Local`/DST gap or overlap), `--where`, `--conflict`, split flags, `--ssl-mode verify_identity` with `--socket`, non-positive `BINLOGVIZ_SPILL_BYTES`/`BINLOGVIZ_MEMORY_BYTES`, or remote `start_pos`. |
| `4` | `input` | Missing/unreadable file, dir, snapshot, `--schema-file`, or `--defaults-file`; `--from-dir --prefix` sequence collision; or remote connect/TLS/auth/manifest/privilege/start_file/stream error. |
| `5` | `corrupt` | Non-binlog, empty/truncated/CRC-bad binlog, corrupt `.gz`/`.zst` archive, bad JSON/YAML, non-string `diagnostics_mode`, or invalid workflow plan/manifest/ledger. |
| `6` | `refused` | Fail-closed safety refusal (`flashback`, `flashback verify`, `redo`, `workflow resume`/`clean`/`run` lock). Under `--plan`, schema-valid JSON with `would_refuse: true` is still written to `stdout`. |
| `7` | `conflict` | `flashback` found later writes to selected rows under `--conflict refuse`. `details` includes `count` and `listed` (`table`, `key`, `later_gtid`, `later_position`). |
| `8` | `output` | Failed writing report, SQL script, split output, temp file, or cleanup move (e.g. `ENOSPC`). |
| `9` | `unsupported` | Encrypted binlog (`0xfd'bin'`), `STATEMENT`/`MIXED` binlog with no `ROW` images, statement-format DML in `redo`, reduced diagnostics passed to `compare`/`trend`/`snapshot save`, or newer contract version. |
| `10` | `resource` | Enforced ceiling hit (`spill_limit`, `memory_limit`, or `matched_gtid_intervals`). Never treat as `no_data`. |
| `11` | `spill` | `analyze` failed reading back its per-(table, minute) activity spill (`stdout` empty). |

Process signals keep standard shell exit codes: `SIGHUP` `129`, `SIGINT` `130`, `SIGQUIT` `131`, `SIGPIPE` `141`, `SIGTERM` `143`.

## `details.reason` Quick Lookup

### Input, Archives & Remote (`4`, `5`, `9`)

| `details.reason` | Exit | Cause & Next Step |
|---|---|---|
| `duplicate_sequence` | `4` | Two files share one sequence in `--from-dir --prefix` (e.g. plain + `.gz`). Pass explicit paths or `--index-file`. |
| `defaults_file` | `4` | Option file unreadable or invalid. Verify path and `[client]`/`[binlogviz]` section. |
| `connect`, `tls`, `auth`, `manifest`, `privilege`, `start_file`, `stream` | `4` | Remote dump failed (`start_pos` is exit `3`). Check network, TLS certs, `BINLOGVIZ_MYSQL_PASSWORD`/`--defaults-file`, `REPLICATION SLAVE` + `REPLICATION CLIENT`, and start selector. |
| `corrupt_archive` | `5` | Truncated or damaged `.gz`/`.zst` archive. Re-copy or verify source checksums. |
| `encrypted_binlog` | `9` | MySQL `8.0`+ `binlog_encryption=ON` (`0xfd'bin'`, raw or archived). Switch to bounded remote dump (`--host`/`--socket`/`--defaults-file`). |
| `reduced_diagnostics` | `9` | `--diagnostics summary` or `off` JSON passed to `compare`, `trend`, or `snapshot save`. Use a full `--snapshot-name` snapshot instead. |
| `statement_format` | `9` | Statement-format DML seen in `redo` input. Cannot emit safe ROW redo SQL. |

### Flashback & Redo Generation Refusals (`6`)

| `details.reason` | Scope | Cause & Next Step |
|---|---|---|
| `row_metadata` / `names` | flashback / redo | Column names or keys unavailable (`MINIMAL` metadata or MySQL `5.7`). Pass incident-time `--schema-file` (and `--schema-file-db`). |
| `row_image` | both | Source lacks `binlog_row_image=FULL` (or MariaDB omitted generated columns). Exclude table or restore from backup. |
| `ddl_in_range` | flashback | DDL inside selected range (`details.table` may list tables). Narrow GTID/position selectors or use DDL `stop_gtid` / `--stop-position` for PITR. |
| `schema` / `schema_mismatch` | both / flashback | `--schema-file` column count, names, or types disagree with the binlog. Supply schema matching incident time. |
| `generated_unknown`, `generated_mismatch`, `generated_row` | both | Generated column expression cannot be checked or contradicts logged values. Verify incident-time table definition. |
| `column_type` | both | Column type cannot be rendered losslessly (`FLOAT`, `DOUBLE`, `GEOMETRY`, `VECTOR`, partial JSON, unknown charset/collation). |
| `row_capture` / `capture` | flashback / redo | Row image could not be captured safely for SQL emission. Cross-check with `mysqlbinlog`. |
| `truncated_query` | redo | Passthrough query text was truncated in the binlog. Narrow scope or inspect with `mysqlbinlog`. |
| `where_column` | both | `--where` names a column absent from the matched table. Fix the predicate. |
| `sql_context_off` | flashback | `--sql-context off` suppresses row values needed for SQL. Omit `--sql-context off`. |
| `xa_unresolved` | flashback | XA branch lacks `XA COMMIT` or `XA ROLLBACK` in scanned files. Widen binlog range. |
| `conflict_check` | flashback | Later change on a selected table cannot be verified for conflicts. Inspect later writes or rerun with `--conflict guard`. |

### Flashback Verify (`6`, `stdout` empty)

`not_flashback`, `truncated`, `missing_trailer`, `appended`, `digest_mismatch`, `old_format` (script written by an older release; regenerate with current `binlogviz`).

### Workflow (`5` / `6`)

- Exit `5`: `invalid_plan`, `untrusted_manifest` (missing `workflow_name`), `untrusted_ledger`.
- Exit `6`: `plan_changed`, `trust_boundary`, `untrusted_manifest`, `run_not_successful`, `no_ledger`, `snapshot_dir_mismatch`, `locked`.

### Resource Ceilings (`10`)

- `spill_limit`: row/review spill exceeded `BINLOGVIZ_SPILL_BYTES`.
- `memory_limit`: heap exceeded `BINLOGVIZ_MEMORY_BYTES` (or `GOMEMLIMIT`).
- `matched_gtid_intervals`: matched GTIDs exceeded 100,000 disjoint intervals; narrow selectors or split inputs.
- `mcp_output_limit`: MCP tool response exceeded `--max-output-bytes` (default `262144`); narrow filters or reduce `top`.

### MCP Server Sandbox (`3`, `6`)

- `show_rows_requires_filter` (`3` / `usage`): `analyze_binlog` with `show_rows: true` requires a narrowing filter (`include_tables`, `include_gtids`, `start`+`end`, `start_position`+`stop_position`, or `dml`).
- `path_not_allowed` (`6` / `refused`): file, directory, or default snapshot store is outside `--allow-dir` / `--snapshot-dir` (checked after resolving symlinks).
- `stdin_not_allowed` (`6` / `refused`): stdin aliases (`-`, `/dev/stdin`) and non-regular devices are refused in MCP mode.
- `remote_disabled` (`6` / `refused`): `remote` input requires starting `binlogviz mcp` with `--allow-remote`.

## JSON Output Version Keys

Check the version key first before decoding; inspect schemas with `binlogviz schema <name>`:

| Output | Version Key | Value |
|---|---|---|
| `analyze --format json` / snapshots | `report_version` | `4` |
| `flashback --plan` | `plan_version` | `3` |
| `redo --plan` | `plan_version` | `1` |
| `compare`, `trend`, `snapshot list\|show`, `workflow *`, `flashback verify`, `version` (`--format json`) | `schema_version` | `1` |
