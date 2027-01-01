# Output Format Reference

This document explains what `binlogviz analyze`, `binlogviz compare`, `binlogviz trend`, `binlogviz workflow run`, `binlogviz workflow resume`, `binlogviz workflow status`, `binlogviz workflow clean`, `binlogviz workflow export`, `binlogviz workflow validate`, and `binlogviz workflow describe` write to `stdout` and `stderr`.

If you want the fastest operator path first, start with [Quickstart](../recipe/quickstart.md) or [Analyze Local Binlogs](../recipe/analyze-local-binlogs.md).

## Output Channel Contract

BinlogViz uses separate output channels for different purposes:

- `analyze`: `stdout` carries the final analysis report; `stderr` carries progress, resolved discovery files, finalization status, snapshot save confirmations, and runtime errors.
- `compare`: `stdout` carries the final compare report; command failures are reported through the CLI error path on `stderr`.
- `trend`: `stdout` carries the final trend report; command failures are reported through the CLI error path on `stderr`.
- `workflow run`: `stdout` is unused in v1; `stderr` carries progress lines and the final manifest path. All reports are written to the artifact directory tree under `<output_dir>/`. A `manifest.json` and `index.html` are always written regardless of success or failure. `manifest.json` always includes a normalized `workflow_summary` object, and `index.html` renders `Workflow Recommendations`, `Workflow Findings`, and `Workflow Summary Warnings` when summary items are present.
- `workflow resume`: `stdout` is unused; `stderr` carries progress lines and the final manifest path. Resume reuses successful step artifacts and reruns failed, missing, or explicitly selected steps. The updated `manifest.json` records per-step execution status (`executed` or `reused`). `index.html` includes the resume mode, attempt number, and per-step execution labels.
- `workflow status`: `stdout` carries either a text or JSON runtime inspection result. The command reads `manifest.json`, checks artifact presence, reports `runtime_state`, `resumable`, `resume_error`, and per-step status, and may include a dry `resume_preview`. It is read-only and does not use `stderr` for progress output.
- `workflow clean`: `stdout` carries either a text or JSON cleanup summary. The command reads `manifest.json`, reports orphaned workflow artifacts and optional orphaned snapshots, and in `--apply` mode also reports `deleted`, `skipped`, `skip_reasons` (path to cause, when a move failed), and `trash_dir` / `snapshot_trash_dir` (where files were moved; clean never empties them). It does not use `stderr` for progress output, but a skipped deletion still causes a non-zero command exit after the `stdout` payload is written.
- `workflow export`: `stdout` carries either a text or JSON export summary. The command reads `manifest.json`, writes a deterministic zip archive outside the workflow root, and reports included-file counts plus warnings. It does not use `stderr` for progress output.
- `workflow validate`: `stdout` carries either a text or JSON validation result. The command reads only `plan.yaml`, performs static plan validation, and exits non-zero on invalid plans. On failure it also returns the command error, so default CLI execution may emit an error line on `stderr` after the `stdout` payload.
- `workflow describe`: `stdout` carries either a text or JSON static preview of workflow execution order and artifact paths. The command reads only `plan.yaml`, renders no HTML, and does not inspect runtime outputs. On failure, JSON stdout is the same `{schema_version, valid: false, error}` document as `workflow validate`, and the command also returns the error, so default CLI execution may emit an error line on `stderr` after the `stdout` payload.

This separation matters because it keeps report output safe for redirection and automation.

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. --format json > analyze.json
```

In the example above, the JSON report is written to `analyze.json`, while progress and discovery status remain visible on the terminal through `stderr`.

If you also pass `--snapshot-name`, the JSON payload still goes to `stdout`, and BinlogViz prints a save confirmation such as `Saved snapshot "incident_current" to /home/user/.binlogviz/snapshots/incident_current.json` on `stderr`.

## JSON Versioning

Every JSON document on `stdout` has a top-level integer version key (ADR 0010). A consumer should read it first and refuse a version it does not know.

| Output | Version key | Current |
|---|---|---|
| `analyze --format json`, saved snapshots | `report_version` | 4 |
| `flashback --plan` | `plan_version` | 3 |
| `redo --plan` | `plan_version` | 1 |
| `compare`, `trend`, `snapshot list`, `snapshot show` with `--format json` | `schema_version` | 1 |
| `workflow validate`, `describe`, `status`, `clean`, `export` with `--format json` | `schema_version` | 1 |
| `version --format json` | `schema_version` | 1 |
| `flashback verify --format json` | `schema_version` | 1 |

`schema_version` is always the first key. Each output bumps its own number only for a breaking change (a key removed or renamed, or its type or meaning changed), and CHANGELOG marks the bump as breaking. New keys can appear without a bump. Compare and trend artifacts written by `workflow run` carry the same key. `workflow status`, `resume` and `clean` follow the same rule for them: a recorded compare or trend JSON artifact whose `schema_version` is not an integer from 1 to the version this build writes exits 9 (`unsupported`, `details.reason` `unsupported_artifact_version`, with `artifact`, `step_kind`, `step_name`, `schema_version` and `supported_version`), prints nothing on stdout, and changes nothing on disk. An artifact without the key was written before ADR 0010 and is still read. The one-line `{"error":…}` and `{"warning":…}` lines on `stderr` are not versioned documents; their shape is fixed by ADR 0009. `workflow status` also reports `manifest_version`, the version of the manifest it read. `flashback verify --format json` carries `schema_version` 1.

## JSON Schema

Every versioned JSON document has a Draft 2020-12 schema derived from the Go type the command marshals (ADR 0017). `binlogviz schema` prints the names. `binlogviz schema analyze` prints the schema for that name. The same documents are files under `docs/schema/` (`analyze.json`, `flashback-plan.json`, `redo-plan.json`, `compare.json`, `trend.json`, `snapshot-list.json`, `snapshot-show.json`, `workflow-validate.json`, `workflow-describe.json`, `workflow-status.json`, `workflow-clean.json`, `workflow-export.json`, `version.json`, `flashback-verify.json`) and are in the release archive at those paths. `workflow validate` is one schema covering the success object and the failure object. `workflow describe` is a `oneOf` of the success object and that same failure object, so the success object's required keys stay required. On failure, every other JSON command in that list prints nothing on stdout; the error is on stderr. The schema command's own stdout is a JSON Schema document, not a versioned result, so it has no `schema_version`. An unknown name is exit 3.

`report_version` stays 4, `flashback --plan` `plan_version` is 3 (the pre-1.0 `experimental` key was removed on GA graduation), `redo --plan` `plan_version` is 1, and every `schema_version` stays 1. Passing `--tz` changes the offset spelling of timestamp strings. It does not add or remove a key, and it does not change a value's type.

## Display timezone

With no `--tz`, or with `--tz UTC`, rendered times keep the historical spelling: text, Markdown, and HTML end in ` UTC`, and JSON uses RFC3339 with `Z`. `--tz` takes an IANA name such as `Asia/Shanghai`. Any other zone uses a numeric offset and never an abbreviation (`2006-01-02 15:04:05 -07:00` in text, Markdown, and HTML; RFC3339 with that offset in JSON; `Z` only when that instant's offset is zero, so `Etc/UTC` JSON stays `Z` and the human form uses `+00:00`). The Timestamps line names the IANA zone.

`--tz` applies to analyze text, Markdown, HTML, and JSON (including generated-at, chart labels, busiest minutes, and apply-delay times), compare and trend HTML generated-at, the Current/Baseline window, trend start times, and the compare HTML hot-interval Minute cells, snapshot list and show `created_at` and window times, workflow describe window times, `version` `commit_time` when it is RFC3339, and the analyze artifacts and compare/trend HTML that `workflow run` and `workflow resume` write. It does not rewrite compare or trend JSON or text, workflow status/clean/export bookkeeping times, row-cell `TIMESTAMP` or `DATETIME` values, or flashback SQL. Snapshot files are written in UTC even when the saving command was passed `--tz`, and `snapshot save` rewrites a report that was rendered with `--tz` to UTC before writing it. List and show only change the printed copy. An empty, unknown, or `Local` `--tz` is exit 3, kind `usage`.

`--start` and `--end` accept RFC3339, `YYYY-MM-DD HH:MM:SS`, that form plus `±HH:MM`, and a trailing ` UTC`. An offset or a trailing ` UTC` is the instant. A --start or --end value with no zone is read in the --tz zone when --tz is set, including --tz UTC, and in the local timezone of the machine running binlogviz when --tz is not set. `--tz UTC` and `--tz Etc/UTC` resolve that value to the same instant. A zoneless value in a DST gap or overlap is exit 3: the error names the value, the zone, and why, and tells you to add an explicit offset. An offset greater than 14:00 in absolute value, or with minutes other than 00, 30, or 45, is the same exit.

## Available Formats

### `analyze`

| Flag value | Alias | Description |
|---|---|---|
| `text` | — | Default. Human-readable terminal output. |
| `json` | — | Machine-readable JSON. |
| `markdown` | `md` | GitHub-flavored Markdown with tables. |
| `html` | — | Self-contained HTML with interactive charts and theme switcher. |
| `csv` | — | One report dataset as RFC 4180 CSV; `--csv-dataset` selects it. |
| `tsv` | — | Same datasets with tab delimiters. |

### `compare`

| Flag value | Description |
|---|---|
| `text` | Default. Human-readable compare summary with deltas. |
| `json` | Machine-readable compare result. |
| `html` | Self-contained visual compare report with interactive charts. |

### `trend`

| Flag value | Description |
|---|---|
| `text` | Default. Human-readable multi-snapshot trend report. |
| `json` | Machine-readable trend result with `pattern_trends`. |
| `html` | Self-contained trend report with charts and a Pattern Trends section. |

### `workflow status`

| Flag value | Description |
|---|---|
| `text` | Default. Human-readable runtime inspection summary with step artifact presence and optional resume preview. |
| `json` | Machine-readable status object with `runtime_state`, `resumable`, `resume_error`, `steps`, and optional `resume_preview`. |

### `workflow clean`

| Flag value | Description |
|---|---|
| `text` | Default. Human-readable cleanup summary with orphan, deleted, and skipped lists. |
| `json` | Machine-readable cleanup result with orphan/deletion arrays and aggregate counts. |

### `workflow export`

| Flag value | Description |
|---|---|
| `text` | Default. Human-readable export summary with workflow name, output root, archive path, included counts, and optional warnings. |
| `json` | Machine-readable export result with archive metadata, included counts, and warnings. |

### `workflow validate`

| Flag value | Description |
|---|---|
| `text` | Default. Human-readable validation summary or error. |
| `json` | Machine-readable validation result with `valid` and summary/error fields. |

### `workflow describe`

| Flag value | Description |
|---|---|
| `text` | Default. Human-readable static preview of analyze, compare, and trend execution. |
| `json` | Machine-readable static description derived from the plan. |

## Text Output

Text mode is the default report format. It renders a fixed six-section report.

### 1. Workload Summary

The `Workload Summary` section provides top-level totals for the analyzed result set:

- total transactions
- partial transactions
- unknown transactions
- total rows
- total events
- time range
- duration

Example heading from the shipped sample:

```text
=== Workload Summary ===
```

### 2. Top Tables

The `Top Tables` section ranks tables by total affected rows and includes per-table operation breakdowns.

Useful fields shown in text output include:

- schema and table name
- total rows
- insert row count
- update row count
- delete row count
- distinct transaction count

Example heading:

```text
=== Top Tables ===
```

When `binlog_row_metadata=FULL` and a table with no primary key received UPDATE or DELETE rows, a `No Primary Key` section follows Top Tables. It ranks those tables by UPDATE+DELETE rows. INSERT-only tables without a primary key are one line under that section, or one summary line when nothing was updated or deleted, and are not numbered as a lag risk. If every row table has a primary key, the summary grows by one line: `primary key present on every table`. If FULL metadata is absent, the summary grows by one line: `primary key presence unknown (binlog_row_metadata is not FULL)`. That line is not a claim that any table lacks a primary key. A `no_primary_key` warning is also listed with the other alerts when an UPDATE or DELETE hit a no-primary-key table.

### Hot Rows

`Hot Rows` follows Top Transactions and precedes Top Findings. It ranks individual primary keys by how many UPDATE and DELETE row images touched them. INSERT images are not counted. A table with no primary key is not ranked here. The section is omitted when there are no ranked keys, no unavailable tables, and the tracking cap was not hit.

Each listed row shows:

- `schema.table` and the primary-key value (`id=7`, or `sku=BOLT, wh=1` for a composite key)
- touch count
- number of distinct transactions that touched that key
- first and last event time (UTC)
- GTID and `file:byte` of the first and last transaction that touched it (the transaction start, so `mysqlbinlog` or BinlogServer can open that group)
- `approximate` when that key inherited a dropped key's count after the tracking cap was hit

The key comes from MySQL 8 `binlog_row_metadata=FULL` (`SIMPLE_PRIMARY_KEY` or `PRIMARY_KEY_WITH_PREFIX`) when the binlog records it; otherwise from the primary key `--schema-file` declares, and that line is marked `[--schema-file]` (a key the binlog also answered stays unmarked; JSON `key_source`, plus `hot_rows_key_source` when every ranked key came from the definition). The report does not guess from column `@1`. When neither names the key for a table that received UPDATE or DELETE rows, the section says `hot-row tracking unavailable for <schema.table>: primary key is not in the binlog (binlog_row_metadata is not FULL)`. When the key columns are known but a row image omitted them, the section says the primary key was not in the row image. `--top` limits the list. `--top-rows` overrides it. `0` keeps every tracked key. `--sql-context off` hides the key values (`primary key values hidden (--sql-context off)`) and keeps the counts, times, GTIDs, and positions. The same table, DML, time, position, and GTID filters as Top Tables apply.

Tracking keeps at most 8192 primary keys. When a new key arrives after that, it replaces the least-touched key and starts from that dropped count plus one. The report then says the cap was hit. A row that inherited a dropped count is marked approximate. A key that was never replaced keeps an exact count.

```text
=== Hot Rows ===
  UPDATE and DELETE row images, by primary key.
  1. shop.counters id=7
     touches=7  transactions=6
     first 2026-10-06 14:00:01 UTC  <gtid> <file>:<pos>
     last  2026-10-06 14:00:06 UTC  <gtid> <file>:<pos>
```

Markdown uses a table under `## Hot Rows`. HTML uses `id="hot-rows-table"`.

### 3. Top Threads

`Top Threads` ranks sessions by rows when any session wrote rows. Otherwise it ranks by events, then bytes, then transactions. The heading names the metric, for example `Top Threads (by rows)`.

Columns that have no data in the displayed rows are omitted. A field the binlog did not carry is not printed as `0` or an empty actor.

- `thread_id` when the binlog stored one
- `server_id` when the event header had one
- `user@host` when the binlog stored an invoker
- schema when a table in the session named one
- rows, events, bytes, and transactions when that metric is non-zero
- share of the ranking metric

`--top` limits the section. `--top-threads` overrides it. `0` keeps every session. JSON uses the same limit.

```text
=== Top Threads (by rows) ===
  # thread_id server_id rows events txns share
  1 14        1         50001 12     1    62.3%
```

### 4. Top Transactions

The `Top Transactions` section lists the `--top-transactions` ranking, the same transactions as Markdown, JSON `transactions`, and the HTML transaction lookup. A transaction is printed once, with its replay command and row images; when it is also one of the capped largest, longest, or widest champions, those labels are joined in front of it (`Largest/Longest transaction: ...`). The committed-duration buckets stay in this section.

Useful fields shown in text output include:

- transaction key
- total rows
- duration
- event count
- `server_id`, `thread_id`, GTID, `xid` or XA xid, and `user@host` when that transaction has them; omitted otherwise
- SQL context lines when enabled by `--sql-context`

Example heading:

```text
=== Top Transactions ===
```

### 5. Top Patterns

The `Top Patterns` section groups recurring write transaction shapes.

Useful fields shown in text output include:

- pattern label
- total rows
- transaction count
- average rows per transaction
- optional sample query summary when `--sql-context` is `summary` or `full`; omitted when it is `off`
- optional drilldown block for selected high-signal patterns (why, workload peak minutes, workload transactions)

Example heading:

```text
=== Top Patterns ===
```

### 6. Minute Activity

The `Minute Activity` section summarizes write activity by minute.

Useful fields shown in text output include:

- minute timestamp bucket
- total rows for that minute
- transaction count for that minute

Example heading:

```text
=== Minute Activity ===
```

### Replica Apply Delay

After Busiest Minutes, `Replica Apply Delay` reports how far behind a replica was. MySQL 8.0 GTID events (including anonymous GTID events) carry `original_commit_timestamp` and `immediate_commit_timestamp`, both in microseconds. Delay is immediate minus original. The lead sentence says this assumes the source and replica clocks agree. That sentence is not a finding, and a negative delay is not an alert.

- A replica, meaning any counted transaction whose timestamps differ, prints the max delay, the nearest-rank p95, the minute where delay peaked, and the slowest transactions. `--top` limits that list. Each line has the GTID when one is present, the transaction start `file:byte` (the GTID event's `# at` byte, the same convention as the DDL Timeline, not the Query event and not `end_log_pos`), both commit times, the delay, and the tables and rows in that transaction.
- A source, meaning every counted pair is equal, is one line: `Source: original and immediate commit timestamps are equal.` There is no table.
- A file without these fields (MySQL 5.7, MariaDB, or a zero timestamp) prints one line, `commit timestamps unavailable`, and does not print the clock sentence.

The same table, schema, time, position, GTID, and `--dml` filters that decide Top Tables decide which transactions count. `--sql-context off` hides statements and keeps the timestamps and positions.

### 7. Alerts

The `Alerts` section lists detected warnings from analysis logic.

Examples include:

- `large_transaction`
- `spike`
- `no_primary_key`

Example heading:

```text
=== Alerts ===
```

### Statement Fingerprints

`Statement Fingerprints` is an opt-in section enabled by `--show-fingerprints` or `--details`; it renders after Next Steps. It ranks normalized `Rows_query` statement shapes — comments stripped, literals folded to `?`, literal lists collapsed to `(?)` — across the whole selected workload, not just the transactions listed under `--top-transactions`. Each entry shows the fingerprint, attributed `rows`, statement `stmts` occurrences, `share` of total rows, per-table counts, and a bounded `Sample` of the first seen statement (`--sql-context off` hides the sample). `--top` limits the list; `--top-fingerprints` overrides it; `0` keeps every tracked group. When the binlog carried no `Rows_query` text the section prints `no Rows_query statement text captured; binlog_rows_query_log_events may be off`; when text existed but nothing was retained it prints `no retained statement fingerprints`. Omitted groups and tracker-cap overflow print their own lines. Tracking keeps at most 8192 distinct groups.

```text
=== Statement Fingerprints ===
  1. delete from shop.orders where id in (?)
     rows=40 stmts=1 share=83.3% tables=shop.orders=40
     Sample: DELETE FROM shop.orders WHERE id IN (2, 3000000000)
```

## JSON Output

Use `--format json` when the result needs to be consumed by scripts, automation, or downstream tools.

```bash
binlogviz analyze mysql-bin.000123 --format json
```

The JSON report exposes the finalized analysis result in a stable, script-friendly shape with snake_case field names.

### Top-level contract

The top-level JSON object always contains these fields:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `report_version` | integer | yes | Analyze report contract version; current version is `4`; readers accept v0-v4 |
| `provenance` | object | no | Deterministic producer sets plus `mixed_producers`; omitted when producer evidence is unavailable |
| `selection` | object | no | Requested selectors and effective position/GTID evidence; omitted when no position, GTID, or thread-id selector is active |
| `sql_context` | object | yes | Selected `mode` and report-wide source-SQL `available` flag |
| `summary` | object | yes | Overall totals and time bounds |
| `tables` | array | yes | Complete table aggregates in deterministic order; human renderers may display only the configured top tables; empty array when no table results exist |
| `transactions` | array | yes | Top transaction aggregates; empty array when no transaction results exist |
| `transactions_listed` | integer | yes | Number of transaction aggregates present in `transactions` |
| `transactions_omitted` | integer | yes | Number of analyzed transactions omitted from `transactions`; `0` when `--top-transactions 0` is used |
| `patterns` | array | yes | Top pattern aggregates; empty array when no pattern results exist |
| `statement_fingerprints` | array | yes | Bounded `Rows_query` statement-shape ranking; empty array when no statement text was captured |
| `statement_fingerprints_listed` | integer | yes | Number of fingerprint groups present in `statement_fingerprints` |
| `statement_fingerprints_omitted` | integer | yes | Groups below the `--top-fingerprints` cut; `0` when unlimited |
| `statement_fingerprints_overflow` | integer | no | Statement occurrences that could not be grouped after the 8192-group tracker cap; omitted when `0` |
| `minutes` | array | yes | Per-minute aggregates; empty array when no minute buckets exist |
| `alerts` | array | yes | Detected alerts; empty array when no alerts exist |
| `warnings` | integer | yes | Count of analysis warnings recorded in the finalized result |
| `pattern_drilldowns` | array | yes | Bounded drilldown summaries for high-signal patterns; empty array when nothing qualifies |
| `snapshot` | object | no | Present only when `analyze` is invoked with `--snapshot-name` |
| `primary_key_note` | string | no | Present when the binlog could not answer for every row table: it says presence is unknown (for some or all tables), adds that the key came from `--schema-file` when a definition answered every table, and names the marked tables when only some answers came from it (ADR 0031). Omitted when the binlog answered for every row table |
| `replica_apply_delay` | object | no | MySQL 8 commit-timestamp apply delay. Omitted when no counted transaction carried both timestamps. Never an empty object and never a stand-in `0` for a missing timestamp. See below. |

### `replica_apply_delay`

Present only when at least one counted row transaction has both `original_commit_timestamp` and `immediate_commit_timestamp`. Counted transactions are the same retained row transactions as Top Tables: table, schema, time, position, GTID, and `--dml` filters apply. A DDL-only or zero-row group does not count. `--sql-context off` does not remove this object.

| Field | Type | Required | Notes |
|------|------|----------|------|
| `origin` | string | yes | `replica` when any counted delay is non-zero, otherwise `source`. These English tokens are not translated. |
| `max_delay_us` | integer | yes | Signed microseconds. `0` when every counted pair is equal. |
| `p95_delay_us` | integer | yes | Nearest-rank 95th percentile: the 1-based rank `ceil(0.95*n)`, so the value is an observed delay. Computed over every counted transaction, not only the listed ones. |
| `peak_minute` | string | no | UTC minute of the immediate commit time of the maximum delay. Ties break toward the earlier immediate time. RFC3339. Omitted when that time is zero. |
| `transactions` | array | no | Present only when `origin` is `replica`. Limited by `--top`, or by `--top-transactions` when that flag is set explicitly. Omitted for a source, not serialized as `[]`. |

Each `transactions` entry:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `gtid` | string | no | Omitted when the transaction has no GTID, including an anonymous GTID. |
| `txn_start_file` | string | no | Path passed to analyze. Omitted when unknown. |
| `txn_start_pos` | integer | no | Start byte of the GTID event (`# at`), the same convention as `diagnostics.ddl_events[].txn_start_pos`. Not the Query event and not `end_log_pos`. |
| `original_commit_us` | integer | no | Original commit time, microseconds since the Unix epoch. |
| `immediate_commit_us` | integer | no | Immediate commit time, microseconds since the Unix epoch. |
| `original_commit_time` | string | no | RFC3339Nano UTC. |
| `immediate_commit_time` | string | no | RFC3339Nano UTC. |
| `delay_us` | integer | yes | Signed immediate minus original. A real `0` stays. A missing timestamp is not a row. |
| `tables` | object | no | `schema.table` to row count for rows that passed the filters. Omitted when empty. |

Missing strings and missing numbers are omitted. They are not empty strings and they are not `0`.

### `summary`

`summary` is always present and contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `total_transactions` | integer | yes | Total analyzed transactions |
| `partial_transactions` | integer | yes | Transactions with `partial_start`, `partial_end`, or `partial_both` retained evidence |
| `unknown_transactions` | integer | yes | Transactions whose physical boundaries could not be established |
| `total_rows` | integer | yes | Total logical affected rows (UPDATE before/after images count as one row) |
| `total_events` | integer | yes | Total normalized events included in analysis |
| `start_time` | string | yes | RFC3339 timestamp, or empty string when no timestamp is available |
| `end_time` | string | yes | RFC3339 timestamp, or empty string when no timestamp is available |
| `duration` | string | yes | Duration string from the finalized result |

### `provenance`

When producer evidence exists, `provenance` contains sorted unique `server_ids`, `server_versions`, and `server_flavors`, plus an explicit `mixed_producers` boolean. Missing legacy evidence stays unknown and is not rendered as zero or an empty identity.

### `selection`

`selection` preserves issue-time selectors separately from retained evidence. Position fields are byte offsets; GTID lists are canonical and sorted.

| Field | Type | Required | Notes |
|------|------|----------|------|
| `requested_start_position` | integer | no | Requested inclusive position |
| `requested_stop_position` | integer | no | Requested exclusive position or EOF |
| `effective_start_position` | integer | no | First retained normalized event boundary |
| `effective_stop_position` | integer | no | End boundary of the last retained normalized event |
| `include_gtids` | array | no | Canonical MySQL sets or exact MariaDB identities |
| `exclude_gtids` | array | no | Canonical exclusions applied after include |
| `resolved_gtid_flavor` | string | no | `mysql` or `mariadb` after selector/input agreement |
| `thread_ids` | array | no | Requested `--thread-id` connection ids, sorted and deduplicated. Present whenever `--thread-id` is set, matching or not (ADR 0027) |
| `matched_gtid_set` | array | no | GTIDs the selectors matched, as an interval set (report_version 4, #379). MySQL: one `uuid:1-4:6-3000000` entry per server UUID, sorted by UUID. MariaDB: one entry per run of consecutive sequence numbers, `domain-server-seq` or `domain-server-first..last`, sorted by domain, server, then sequence. When several servers write one domain (alternating writers) and no sequence number of that domain appears twice in the input, the domain's ranges are taken over its sequence numbers and listed once per server (`0-7-1..9`, `0-8-1..9`), whichever form has fewer entries; identities in those ranges that the input does not contain are not transactions. Every entry is valid `--include-gtids` input, and the whole list passed back as `--include-gtids` on the same input selects exactly the matched transactions. A GTID read twice appears once. Present only when GTID selectors matched |
| `matched_transactions` | integer | no | Number of transaction groups the GTID selectors matched that kept at least one event inside the time and position window, counted once per group read: a GTID read twice (the same file passed twice, or overlapping files) counts twice, though it appears once in `matched_gtid_set`. It includes matched groups with no retained row, such as a DDL transaction or a group whose rows lie past `--stop-position`; `summary.total_transactions` leaves those out (it counts transactions with retained rows, and XA-prepared groups), so the two can differ. Present whenever GTID selectors are set; absent with position or time selectors alone |

Report_version 3 listed every matched identity in `matched_gtids` instead, so it grew with the number of matches. Version 4 removes that key; compare and trend still read v3 reports. The set holds at most 100,000 entries (intervals) in total; a run whose matched GTIDs need more stops with exit 10 `resource`, `details.reason` `matched_gtid_intervals` (with `limit` and `intervals`), and prints no report. Narrow `--include-gtids`/`--exclude-gtids` or split the input.

### `tables`

`tables` is always present as an array. Each entry contains:

| Field | Type | Required |
|------|------|----------|
| `schema` | string | yes |
| `table` | string | yes |
| `total_rows` | integer | yes |
| `insert_rows` | integer | yes |
| `update_rows` | integer | yes | Logical UPDATE rows (before/after images count as one row) |
| `update_events` | integer | yes | Number of UPDATE row events |
| `delete_rows` | integer | yes |
| `txn_count` | integer | yes | Distinct transactions that wrote row images to this table. A DDL-only group does not increment it. |
| `key_status` | string | no | `has_pk`, `no_pk`, or `unknown` for a table that received row events. Omitted when the table had no row events. `has_pk` means FULL metadata included `SIMPLE_PRIMARY_KEY` or `PRIMARY_KEY_WITH_PREFIX`. `no_pk` means FULL metadata was present and neither field was. `unknown` means `binlog_row_metadata` is not FULL; it is not a claim that the table lacks a key. `update_rows` and `delete_rows` are the filtered counts. A `no_pk` table is a replica lag risk only when `update_rows` or `delete_rows` is greater than zero |
| `key_source` | string | no | `schema_file` when `--schema-file` declares this table's key and `key_status` is `unknown` (ADR 0031); a table the definition covers without a key has none. Omitted otherwise |

`diagnostics.input_format_guess` is `ROW`, `STATEMENT`, `MIXED`, or empty when there is not enough signal. `diagnostics.ignored_query_dml_events` counts QUERY-event DML that had no corresponding row images. `diagnostics.open_explicit_groups`, when present, counts `BEGIN` groups that reached end of input without `COMMIT` or plain `ROLLBACK`. It is omitted when zero. A later GTID after that open `BEGIN` does not produce a report: analyze exits 1 with `open BEGIN without close`.

`--diagnostics` (default `full`) changes only this JSON object. `summary` keeps `file_coverage`, `counted_event_bytes`, `open_dml_groups`, `duration_buckets`, `input_format_guess`, and the ignored-query, open-group, and unmapped counts. `ddl_events` in `summary` is the first `--top` events in timeline order (default 10), and `ddl_events_omitted` counts the rest, including 0 when every event fit. `full` still lists every DDL event and does not emit `ddl_events_omitted`. `summary` emits empty arrays for `largest_transactions`, `longest_transactions`, `widest_transactions`, `file_segments`, `hot_intervals`, and `findings` (`largest_byte_transactions` stays omitted when empty). `off` omits the `diagnostics` key. Text, Markdown, and HTML ignore the flag. `report_version` is the same for `full`, `summary` and `off` (4 since #379; it stayed 3 when `summary` was added, because the default and `full` document did not change and `ddl_events_omitted` is a new key only on the opt-in `summary` document, ADR 0010). The `summary` change is breaking for a consumer that treated `summary` `ddl_events` as the complete timeline (v0.28.0). A `summary` or `off` document has a top-level `diagnostics_mode` (`"summary"` or `"off"`); a full document has no such key. The flag trims stdout only: a snapshot saved with `--snapshot-name`, and every workflow artifact, keeps full diagnostics. `compare`, `trend`, `snapshot save`, and workflow resume refuse a report whose `diagnostics_mode` is a string other than `full` with exit 9 (`unsupported`, `details.reason: reduced_diagnostics`, `details.diagnostics_mode`), instead of comparing omitted lists as empty. JSON `null` and a missing `diagnostics_mode` are absent: compare runs and `snapshot save` writes the file. A non-string value, such as `1`, is corrupt (exit 5), not `reduced_diagnostics`. An explicitly set `--diagnostics ""` is a usage error (exit 3). An omitted flag, and the library zero value, stay `full`. `snapshot list` stays exit 0 and marks a reduced file (text column `DIAGNOSTICS`, JSON `diagnostics_mode` on that entry, `schema_version` stays 1) instead of waiting for show, compare, or trend. See ADR 0011 §3.

`diagnostics.counted_event_bytes` is the sum of retained row/DDL event bytes after schema/table filtering. `diagnostics.file_coverage.selected[].size` is physical input-file size; missing size metadata is unavailable rather than zero in human-readable reports. `diagnostics.ddl_events` is the DDL occurrence timeline (time, operation, object, statement, positions, and, when the binlog has one, the GTID of the transaction that holds that DDL). It does not measure MDL or lock-wait duration. `diagnostics.open_dml_groups`, when present, lists explicit `BEGIN` groups that wrote row images and reached end of input without `COMMIT` or plain `ROLLBACK`. Each entry's `note` says the group is still uncommitted in this file/window and is not lock-contention proof. `diagnostics.duration_buckets` counts committed transactions in `<1s`, `1s-10s`, `10s-30s`, and `>=30s`. `diagnostics.largest_byte_transactions` ranks committed transactions by binlog bytes. Those three fields are omitted when empty.

Default text prints the DDL timeline, open uncommitted DML, up to three longest committed transactions, the duration buckets, byte contributors, and a per-file size/span when more than one file is selected. `--large-trx-duration` still alerts on committed transactions over that duration and also warns on open DML groups over the same threshold. A later GTID after an open `BEGIN` still exits 1 with an empty stdout; if that group wrote rows, the Error line includes duration, rows, tables, and position. DDL-only input exits 0. ADMIN-only input still exits 2. `FLUSH TABLES WITH READ LOCK` stays Unclassified QUERY (exit 1) and is not listed as an admin or lock statement.

### `transactions`

`transactions` is always present as an array. Each entry always contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `txn_key` | string | yes | Transaction identifier used in reports |
| `xa_xid` | string | no | MariaDB XA identifier; omitted for non-XA transactions |
| `server_id` | integer | no | Event-header producer ID; omitted when unavailable |
| `server_version` | string | no | FormatDescription server version; omitted when unavailable |
| `server_flavor` | string | no | `mysql` or `mariadb`, derived from the server version |
| `gtid` | string | no | Canonical MySQL or MariaDB GTID; omitted when unavailable |
| `thread_id` | integer | no | QueryEvent thread ID; omitted when unavailable |
| `xid` | string | no | Commit XID serialized as a decimal string |
| `actor` | object | no | Best-effort `user` / `host` invoker evidence when present in the binlog |
| `start_time` | string | yes | RFC3339 timestamp, or empty string when unset |
| `end_time` | string | yes | RFC3339 timestamp, or empty string when unset |
| `duration` | string | yes | Go duration string |
| `total_rows` | integer | yes | Total rows touched by the transaction |
| `event_count` | integer | yes | Number of events in the transaction |
| `binlog_bytes` | integer | yes | Bytes covered by retained in-window transaction evidence |
| `binlog_file_start` | string | no | First file containing retained in-window evidence |
| `binlog_file_end` | string | no | Last file containing retained in-window evidence |
| `pos_start` | integer | no | Start position of retained in-window evidence |
| `pos_end` | integer | no | End position of retained in-window evidence |
| `completeness` | string | yes | `complete`, `partial_start`, `partial_end`, `partial_both`, or `unknown` |
| `replay_available` | boolean | yes | Whether a trusted full-transaction replay command can be emitted. False when the input was stdin, even if the span itself is complete |
| `replay_scope` | string | no | `full_transaction` when replay is available |
| `mysqlbinlog_cmd` | string | no | Labelled full-transaction replay command; omitted without a trusted full span, and omitted for stdin |
| `replay_note` | string | no | Present for stdin when the span would otherwise be replayable. Names start and stop positions and says there is no file path |
| `tables` | object | no | JSON object whose keys are table names and whose values are integer counts; omitted when the map is nil or empty (`omitempty`) |
| `operations` | object | no | JSON object whose keys are operation names (`INSERT`, `UPDATE`, `DELETE`, or `LOAD_DATA`) and whose values are affected-row counts; omitted when the map is nil or empty (`omitempty`) |
| `query_summary` | string | no | Omitted when SQL-context mode suppresses it or when no summary exists |
| `query_sql` | string | no | Present only in `--sql-context full` when bounded SQL context exists. A store cut appends `… [truncated: <shown> of <original> bytes]` |
| `query_truncated` | boolean | no | Omitted when no query context exists. When present, true only when stored SQL hit the 4096-byte cap. A 160-character summary of a shorter statement stays false |
| `query_original_bytes` | integer | no | Omitted when no query context exists; when present, reports original SQL byte length |
| `rows` | array | no | Present only with `--show-rows` and `--sql-context` other than `off`. Each element is one logical row: `op` (`INSERT`, `UPDATE`, `DELETE`), `columns`, `names` (`full` or `positional`), `names_from` (`schema_file` when `--schema-file` supplied the labels, omitted otherwise), `names_note` (present when a definition covers the table but describes a different column count; the sentence gives both counts), `before`, `after`, and `changed` (UPDATE column labels that differ). A cell is a string, or JSON `null` for SQL NULL. A `TIMESTAMP` cell is the UTC wall clock of the stored instant, including fractional seconds, and does not follow the process timezone. A `DATETIME` cell is the wall clock stored in the binlog. At most 32 images per transaction |
| `rows_omitted` | integer | no | Logical rows not stored after that cap |

Transaction rows, operations, event counts, and retained positions remain inclusive and event-window scoped. Adjacent parsed events can establish physical boundaries but do not add out-of-window workload. `partial_start` means the physical start is outside the selected window, `partial_end` means the physical end is outside it, and `partial_both` means both are outside it. Missing or legacy boundary metadata is `unknown`, never inferred as complete. Complete ranked entries appear first in `transactions`; bounded partial/unknown evidence fills remaining slots in natural numeric `txn-N` key order without participating in that whole-transaction ranking. Partial and unknown evidence is also excluded from size histograms, patterns, and ordinary large-transaction alerts.

#### SQL-context mode behavior

`transactions` query fields depend on `--sql-context`:

- `off`: omit query text and DDL statement text in every format, including text `Query:` lines under `--show-patterns`, Markdown blockquotes, HTML transaction evidence, and the DDL timeline statement. Operation, object, and position stay. `--show-rows` cell values are omitted too; the report says `row values omitted because --sql-context is off`. Hot Rows hides primary-key values the same way and keeps touch counts, times, GTIDs, and file positions
- `summary`: include one whitespace-normalized `query_summary` whose SQL body is at most 160 characters; a cut appends `… [truncated: <shown> of <original> bytes]`. Include truncation metadata only when context exists. `query_truncated` stays false unless the 4096-byte store cap was hit. Default text prints that line on Top Transactions. DDL timeline statements use the same one-line summary
- `full`: additionally include UTF-8-safe `query_sql` bounded to 4096 bytes plus original-byte metadata when context exists. A cut appends the same marker. Default text prints that SQL on Top Transactions. DDL timeline statements print the stored statement, also capped at 4096 bytes, with the marker when cut

`diagnostics.ddl_events[].statement` follows the same mode. `off` omits it. Credential literals, including MariaDB `IDENTIFIED VIA`/`WITH` … `USING`/`AS` and `OR` plugin chains, are already `<secret>` before that choice. `gtid`, positions, and the stop hint are not statement text and stay in every mode.

Each `diagnostics.ddl_events` entry adds:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `gtid` | string | no | MySQL `uuid:seq` or MariaDB `domain-server-seq` of the transaction that holds this DDL. Omitted when the binlog has no GTID (`GTID_MODE=OFF` or an anonymous GTID). Never an empty string |
| `gtid_note` | string | no | Present only when `gtid` is omitted. Says GTID is unavailable |
| `txn_start_file` | string | no | File that contains the start of that transaction |
| `txn_start_pos` | integer | no | Byte offset where that transaction starts. This is the GTID event's start when a GTID event exists, not the Query event and not `end_log_pos` |
| `server_id` | integer | no | Event-header server id of the DDL event, when the binlog recorded it |
| `thread_id` | integer | no | Query thread id, when the binlog recorded it |
| `actor` | object | no | `user` / `host` when the DDL event stored an invoker |
| `mysqlbinlog_stop` | string | no | `mysqlbinlog --stop-position=<txn_start_pos> <txn_start_file>` (or `mariadb-binlog` when the server version is MariaDB). Replays earlier events and excludes this DDL. Omitted for stdin, which has no file path |
| `stop_gtid` | string | no | Same value as `gtid`. Pass it as BinlogServer `stop_gtid`. Omitted when `gtid` is omitted |
| `stop_note` | string | no | Present with `mysqlbinlog_stop` or `stop_gtid`. Says the stop replays earlier events and excludes this DDL |

`position_start` / `position_end` stay the Query event that contains the statement. Text, Markdown, and HTML print the same GTID, transaction-start byte, `mysqlbinlog --stop-position`, and `BinlogServer stop_gtid` next to the timeline entry. This does not generate rollback SQL and does not claim a completed recovery. `SET PASSWORD` is on the timeline. CREATE/ALTER/DROP VIEW, TRIGGER, PROCEDURE, FUNCTION, and EVENT stay on the timeline with object type `view`, `trigger`, `routine`, or `event`. CREATE and DROP TRIGGER both use the trigger name. Unrecognized DDL stays as operation `DDL` and object `ddl`. `--include-table` matches those names. A match exits 0 even when the object changed no rows.

`sql_context.available` reports whether any source SQL was observed across the full report, even when it falls outside the top transactions. `full` may therefore be selected with `available=false`. Provenance never depends on this mode, and no mode serializes row-image values.

Named snapshots persist this complete report-v3 payload. Snapshot/compare readers continue to accept report versions 0 through 2 without inventing missing identity.

### `hot_rows`

`hot_rows` is always present as an array. It is the primary-key ranking behind Hot Rows, limited by `--top` or `--top-rows` the same way as the text section. `hot_rows_listed` and `hot_rows_omitted` count that limit. `hot_row_track_limit` is `8192` when analyze tracked keys. `hot_rows_overflow` is present and true when a new key replaced the least-touched key. `hot_rows_note` repeats the cap sentence in that case. `hot_rows_key_source` is `schema_file` only when every ranked key came from `--schema-file` because the binlog carried no row metadata (ADR 0032), and is omitted in a mixed window; each `hot_rows` entry then carries `key_source` for its own key. `hot_row_unavailable` lists tables that received UPDATE or DELETE rows and whose primary key is not in the binlog. Each gap has `schema`, `table`, `reason` (`metadata` or `values`), and `message`.

| Field | Type | Required | Notes |
|------|------|----------|------|
| `schema` | string | yes | Schema name |
| `table` | string | yes | Table name |
| `primary_key` | string | no | `id=7` or `sku=BOLT, wh=1`. Omitted when `--sql-context off` |
| `key_hidden` | boolean | no | True when `--sql-context off` hid the key. Counts stay |
| `key_source` | string | no | `schema_file` when every touch of this key needed `--schema-file`; omitted when the binlog answered any of them (ADR 0032) |
| `touches` | integer | yes | UPDATE and DELETE row images that carried this key. Exact unless `approximate` is true |
| `transactions` | integer | yes | Distinct transactions that touched this key. Exact for a key that was never replaced |
| `first_time` | string | no | RFC3339 UTC time of the first touch |
| `last_time` | string | no | RFC3339 UTC time of the last touch |
| `first_gtid` | string | no | GTID of the first transaction that touched this key |
| `first_file` | string | no | Basename of the file that holds that transaction's start |
| `first_pos` | integer | no | Byte offset of that transaction's start |
| `last_gtid` | string | no | GTID of the last transaction that touched this key |
| `last_file` | string | no | Basename of the file that holds that transaction's start |
| `last_pos` | integer | no | Byte offset of that transaction's start |
| `approximate` | boolean | no | True when this key inherited a dropped key's touch count after the 8192 cap |

### `threads`

`threads` is always present as an array. It is the session ranking behind Top Threads, limited by `--top` or `--top-threads` the same way as the text section. `threads_listed` and `threads_omitted` count that limit. `threads_ranked_by` is `rows`, `events`, `bytes`, or `transactions`, and is omitted when no session had a thread id or actor.

| Field | Type | Required | Notes |
|------|------|----------|------|
| `thread_id` | integer | no | Omitted when the binlog had no thread id |
| `server_id` | integer | no | Omitted when unavailable |
| `actor` | object | no | `user` / `host` when the binlog stored an invoker |
| `schema` | string | no | Dominant schema by rows |
| `schemas` | array | no | Present when the session touched more than one schema |
| `rows` | integer | yes | Affected rows |
| `events` | integer | yes | Normalized events |
| `transactions` | integer | yes | Transactions in this session |
| `binlog_bytes` | integer | no | Omitted when zero |
| `share` | number | yes | Fraction of the ranking metric |
| `share_of_rows` | number | yes | Fraction of rows across ranked sessions |

### `patterns`

`patterns` is always present as an array. Each entry contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `pattern_key` | string | yes | Deterministic structural identity for the workload pattern |
| `label` | string | yes | Human-readable pattern description |
| `total_rows` | integer | yes | Total rows contributed by transactions in this pattern |
| `txn_count` | integer | yes | Number of transactions grouped into this pattern |
| `event_count` | integer | yes | Number of events grouped into this pattern |
| `share_of_rows` | number | yes | Fraction of total analyzed rows attributed to this pattern |
| `share_of_txns` | number | yes | Fraction of total analyzed transactions attributed to this pattern |
| `avg_rows_per_txn` | number | yes | Average rows per transaction inside this pattern |
| `tables` | object | yes | Aggregate table-to-row map for the pattern |
| `operations` | object | yes | Aggregate operation-to-row map for the pattern |
| `sample_query_summary` | string | no | Optional representative query summary when available |

### `statement_fingerprints`

`statement_fingerprints` is always present as an array. It is the `Rows_query` statement-shape ranking behind Statement Fingerprints, limited by `--top` or `--top-fingerprints` the same way as the text, Markdown, and HTML sections; `statement_fingerprints_listed` and `statement_fingerprints_omitted` count that limit. `statement_fingerprints_overflow` is present when the 8192-group tracker cap dropped occurrences. Aggregation covers the whole selected workload — including transactions not listed under `transactions` — and respects the same filters. The array is empty when the binlog carried no `Rows_query` text; `sql_context.available` distinguishes that case from an empty workload. Entries are ranked by rows, then statements, then fingerprint text.

| Field | Type | Required | Notes |
|------|------|----------|------|
| `fingerprint` | string | yes | Normalized statement shape; literals are `?`, literal lists are `(?)` |
| `sample` | string | no | First stored statement text for the group; omitted when `--sql-context off` |
| `statements` | integer | yes | Statement occurrences that produced this shape |
| `rows` | integer | yes | Row images attributed to those occurrences |
| `share_of_rows` | number | yes | Fraction of total analyzed rows attributed to this shape |
| `tables` | object | yes | Per-table row map for this shape |

### `pattern_drilldowns`

`pattern_drilldowns` is always present as an array. It contains bounded drilldown summaries for high-signal patterns. It is empty when no pattern crosses the selection threshold.

Each entry contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `pattern_key` | string | yes | Links back to the parent pattern entry |
| `label` | string | yes | Human-readable pattern description |
| `why_selected` | string | yes | Short explanation of which signals triggered selection |
| `share_of_rows` | number | yes | Fraction of total rows attributed to this pattern |
| `share_of_txns` | number | yes | Fraction of total transactions attributed to this pattern |
| `avg_rows_per_txn` | number | yes | Average rows per transaction in this pattern |
| `signal_flags` | object | yes | Signal flags indicating dominance and/or anomaly |
| `busiest_minutes` | array | yes | At most 2 workload peak minute summaries (window-level context, not pattern-specific) |
| `representative_transactions` | array | yes | At most 2 workload transaction summaries (window-level context, not pattern-specific) |

#### `signal_flags`

| Field | Type | Required | Notes |
|------|------|----------|------|
| `dominance` | boolean | yes | Whether the pattern dominates workload volume |
| `anomaly` | boolean | yes | Whether the pattern is spike-aligned or unusually concentrated |

#### `busiest_minutes` entries

| Field | Type | Required | Notes |
|------|------|----------|------|
| `minute` | string | yes | RFC3339 timestamp |
| `total_rows` | integer | yes | Rows in that minute |
| `txn_count` | integer | yes | Transactions in that minute |

#### `representative_transactions` entries

| Field | Type | Required | Notes |
|------|------|----------|------|
| `txn_key` | string | yes | Transaction identifier |
| `total_rows` | integer | yes | Total rows in the transaction |
| `duration` | string | yes | Go duration string |
| `query_summary` | string | no | Optional query summary |

### `minutes`

`minutes` is always present as an array. Each entry contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `minute` | string | yes | RFC3339 minute bucket timestamp |
| `total_rows` | integer | yes | Total rows in the minute bucket |
| `txn_count` | integer | yes | Distinct row-image transactions in the minute. DDL does not increment it. |
| `table_rows` | object | no | JSON object whose keys are table identifiers and whose values are integer row counts; omitted when the map is nil or empty (`omitempty`) |

### `alerts`

`alerts` is always present as an array. Each entry contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `type` | string | yes | `large_transaction`, `open_dml_group`, `spike`, `input_format`, `partial_transaction`, `unknown_transaction`, or `no_primary_key` |
| `severity` | string | yes | Current alert severity string |
| `message` | string | yes | Human-readable alert message. It still names the internal `txn_key`, not the GTID. |
| `txn_key` | string | no | Present for transaction-scoped alerts |
| `gtid` | string | no | Present when that transaction has a GTID (MySQL `uuid:seq` or MariaDB `domain-server-seq`). Same string as `transactions[].gtid`. Omitted for an anonymous group and for alerts that are not about one transaction (`spike`, `input_format`, `no_primary_key`). Pass it to `flashback --include-gtids`. |
| `minute` | string | no | Present for minute-scoped alerts; RFC3339 when present |
| `details` | object | no | JSON object containing structured alert details; omitted when no structured detail payload exists |

`partial_transaction` and `unknown_transaction` details contain `completeness`, a retained event-window `retained_span`, and `replay_available`. Replay is unavailable for XID-only evidence and for cross-file endpoints because the report (v3 and later) does not carry the full ordered intermediate-file list.

### `warnings`

`warnings` is always present as an integer count.

It counts analysis warnings accumulated in the finalized result object. This value is part of the machine-readable report on `stdout`; it is not a count of progress lines or `stderr` messages. A non-zero value indicates the analysis completed with warning conditions recorded in the result, not that JSON output is malformed.

Current implementation increments this count when transaction query context had to be truncated to the bounded stored SQL size. It is not a list, and MIXED undercount is reported in `alerts` (`type=input_format`) plus `diagnostics.ignored_query_dml_events`, not by inflating this integer.

### `snapshot`

`snapshot` is omitted unless `analyze` is run with `--snapshot-name`. When present, it is a flat top-level object, not a nested metadata wrapper.

| Field | Type | Required | Notes |
|------|------|----------|------|
| `name` | string | yes | Snapshot file stem chosen by `--snapshot-name` |
| `label` | string | yes | Current implementation matches `name` |
| `created_at` | string | yes | RFC3339 timestamp generated when the report is rendered |
| `binlogviz_version` | string | yes | Version string embedded in the binary |
| `input_mode` | string | yes | `files` for positional file mode, `discovery` for `--from-dir`/`--prefix` mode |
| `input` | object | yes | Snapshot input details |
| `window` | object | yes | Snapshot time-window details |
| `filters` | object | yes | Snapshot schema/table filter details |

#### `snapshot.input`

| Field | Type | Required | Notes |
|------|------|----------|------|
| `files` | array | yes | Ordered input file paths used by the analyze run |
| `from_dir` | string | yes | Discovery directory, or empty string in positional file mode |
| `prefix` | string | yes | Discovery prefix, or empty string in positional file mode |

#### `snapshot.window`

| Field | Type | Required | Notes |
|------|------|----------|------|
| `start_time` | string | yes | RFC3339 timestamp, or empty string when `--start` is unset |
| `end_time` | string | yes | RFC3339 timestamp, or empty string when `--end` is unset |

#### `snapshot.filters`

| Field | Type | Required | Notes |
|------|------|----------|------|
| `include_schema` | array | yes | Included schemas, or empty array |
| `exclude_schema` | array | yes | Excluded schemas, or empty array |
| `include_table` | array | yes | Included tables, or empty array |
| `exclude_table` | array | yes | Excluded tables, or empty array |
| `dml` | array | no | `--dml` kinds in order `INSERT`, `UPDATE`, `DELETE`. Omitted when the flag was not set. The same field is on report `scope` |

## Markdown Output

Markdown mode renders a GitHub-flavored incident report with workload summary (including partial/unknown counts and input-format context), top tables, top transactions (including transaction keys, completeness, replay availability, bytes, file spans, and commands when trusted), per-minute activity, DDL Timeline, and Findings. Evidence tables escape pipe characters, missing spans render as `N/A`, and replay commands use fenced code blocks.

```bash
binlogviz analyze mysql-bin.000123 --format markdown > report.md
```

The output is safe to pipe into any Markdown renderer or paste directly into GitHub issues, pull request comments, or wiki pages.

## HTML Output

HTML mode renders a self-contained single-file report. All styles, chart library (ECharts), and data are embedded inline — no external dependencies or internet connection required.

```bash
# Redirect: HTML document on stdout
binlogviz analyze mysql-bin.000123 --format html > report.html

# Interactive TTY: writes mysql-bin.000123.html in cwd
binlogviz analyze mysql-bin.000123 --format html

# Explicit output path
binlogviz analyze mysql-bin.000123 --format html --output report.html

# Force stdout
binlogviz analyze mysql-bin.000123 --format html --output -
```

The report includes:

- Summary stat cards (transactions, rows, events, time range)
- Interactive line chart: rows and transactions per minute
- Interactive bar chart: top tables by rows
- Interactive donut chart: INSERT / UPDATE / DELETE operation mix
- Top tables detail table
- Pattern Drilldowns section for selected high-signal patterns (collapsible cards with signal flags and metric help)

## CSV and TSV Output

`--format csv` and `--format tsv` write exactly one report dataset as a flat delimited table on stdout: one header row plus one record per element, RFC 4180 quoting via the Go `encoding/csv` writer (TSV uses a tab delimiter). Output is deterministic — rows follow the same ranking the JSON report lists. An empty dataset still writes its header row so consumers keep a schema. `--output` is not supported for these formats (usage error, exit 3); redirect stdout instead.

```bash
# Table aggregates (default dataset)
binlogviz analyze mysql-bin.000123 --format csv > tables.csv

# Ranked transactions as TSV
binlogviz analyze mysql-bin.000123 --format tsv --csv-dataset transactions > txns.tsv

# Statement fingerprints from Rows_query text
binlogviz analyze mysql-bin.000123 --format csv --csv-dataset fingerprints > fps.csv
```

`--csv-dataset` selects one of four datasets. Passing it with any other `--format` value is a usage error (exit 3), as is an unknown or empty dataset name.

| Dataset | Columns |
|---------|---------|
| `tables` (default) | `schema`, `table`, `total_rows`, `insert_rows`, `update_rows`, `update_events`, `delete_rows`, `txn_count`, `event_count`, `binlog_bytes`, `ddl_count`, `key_status` |
| `transactions` | `txn_key`, `gtid`, `xa_xid`, `thread_id`, `xid`, `start_time`, `end_time`, `duration_ms`, `total_rows`, `event_count`, `binlog_bytes`, `completeness`, `binlog_file_start`, `binlog_file_end`, `pos_start`, `pos_end`, `tables`, `operations`, `query_summary` |
| `patterns` | `pattern_key`, `label`, `total_rows`, `txn_count`, `event_count`, `share_of_rows`, `share_of_txns`, `avg_rows_per_txn`, `tables`, `operations`, `sample_query_summary` |
| `fingerprints` | `fingerprint`, `statements`, `rows`, `share_of_rows`, `tables`, `sample` |

Per-map cells such as `tables` and `operations` serialize as `name=count` pairs joined by `;` with names sorted. The `transactions` dataset lists the same bounded top-N `transactions` ranking the JSON report carries; the `fingerprints` dataset lists the `--top-fingerprints` bounded ranking (aggregation itself always covers the whole selected workload). `query_summary`, `sample_query_summary`, and `sample` are blank when `--sql-context off` — the counts stay.

## Trend Output

`binlogviz trend` renders a chronological report for two or more snapshots. It uses the same stdout/stderr separation rules as the other commands and supports `text`, `json`, and `html`.

Text output includes the new `Top Pattern Trends` section and a `Key Findings` section when trend summary findings are present, followed by a `Recommended Next Checks` section when recommendations are available. JSON output always contains a top-level `pattern_trends` array with per-pattern rows and share series, a `trend_summary` array with deterministic finding objects capped at 5, a `recommendations` array with operator follow-up suggestions derived from findings, and a `pattern_drilldowns` array with bounded drilldown summaries for high-signal cross-window pattern share movements (empty when nothing qualifies). Trend recommendation kinds: `track_rising_pattern`, `confirm_declining_pattern`, `review_growing_table`, `watch_workload_concentration`, or `capture_followup_snapshot`. Each finding may include `evidence_refs` linking it back to relevant report sections (`pattern_trends`, `table_trends`, `ordered_points`). HTML output includes an interactive `Pattern Trends` section that defaults to `share of rows` and can switch to absolute `rows`, a `Key Findings` section with clickable evidence ref links when findings are present, a `Recommended Next Checks` section with priority badges and evidence links, and a drilldown details section beneath the pattern trends chart when high-signal patterns are detected.

#### `pattern_drilldowns` entries (trend)

Each entry contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `pattern_key` | string | yes | Write-pattern identifier |
| `label` | string | yes | Human-readable pattern label |
| `why_selected` | string | yes | One-sentence explanation of why this pattern was selected for drilldown |
| `start_share` | float | yes | Share of rows in the first snapshot |
| `end_share` | float | yes | Share of rows in the last snapshot |
| `share_delta` | float | yes | Share delta across the series |
| `start_rows` | integer | yes | Row count in the first snapshot |
| `end_rows` | integer | yes | Row count in the last snapshot |
| `rows_delta` | integer | yes | Row delta across the series |
| `signal_flags` | object | yes | Detection signals: `dominant_share_shift`, `steady_rise`, `steady_fall`, `concentrated_jump` |
| `key_points` | array | yes | Up to 2 key-point summaries; each has `label` and `summary` strings |

At most 2 drilldowns are returned, sorted by dominance score.

## Compare JSON Output

Use `binlogviz compare --format json` when the comparison result needs to be consumed by scripts or other tools.

```bash
binlogviz compare --current-snapshot current --baseline-snapshot baseline --format json
```

The compare JSON contract always contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `summary` | object | yes | Rows, transactions, and warning deltas |
| `key_findings` | array | yes | Deterministic finding summaries capped at 5; empty array when signal is low |
| `recommendations` | array | yes | Operator follow-up suggestions derived from key findings; empty array when no suggestions apply |
| `table_changes` | array | yes | Per-table row deltas |
| `pattern_changes` | array | yes | Write-pattern deltas matched by `pattern_key`, sorted by absolute row delta |
| `operation_mix` | array | yes | INSERT / UPDATE / DELETE deltas |
| `alert_changes` | object | yes | Added and removed alerts |
| `current_label` | string | yes | Snapshot-aware label when metadata exists; otherwise `current` |
| `baseline_label` | string | yes | Snapshot-aware label when metadata exists; otherwise `baseline` |
| `pattern_drilldowns` | array | yes | Bounded drilldown summaries for high-signal cross-window pattern movements; empty array when nothing qualifies |
| `current_snapshot` | object | no | Present when the current input report contains analyze snapshot metadata |
| `baseline_snapshot` | object | no | Present when the baseline input report contains analyze snapshot metadata |

`current_snapshot` and `baseline_snapshot` reuse the same field contract as the analyze `snapshot` object above.

#### `pattern_drilldowns` entries (compare)

Each entry contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `pattern_key` | string | yes | Write-pattern identifier |
| `label` | string | yes | Human-readable pattern label |
| `why_selected` | string | yes | One-sentence explanation of why this pattern was selected for drilldown |
| `baseline_rows` | integer | yes | Row count in the baseline window |
| `current_rows` | integer | yes | Row count in the current window |
| `delta_rows` | integer | yes | Row delta between windows |
| `baseline_txns` | integer | yes | Transaction count in the baseline window |
| `current_txns` | integer | yes | Transaction count in the current window |
| `delta_txns` | integer | yes | Transaction delta between windows |
| `signal_flags` | object | yes | Detection signals: `dominant_delta`, `new_pattern`, `disappeared`, `txn_rows_diverged` |
| `key_points` | array | yes | Up to 2 key-point summaries; each has `label` and `summary` strings |

At most 2 drilldowns are returned, sorted by dominance score.

### Compatibility with legacy file mode

The snapshot workflow does not replace the original compare path. `compare` still accepts two explicit analyze JSON files:

```bash
binlogviz compare current.json baseline.json --format json
```

Compatibility rules:

- file mode remains fully supported
- reports that already contain top-level `snapshot` metadata will surface it again as `current_snapshot` and `baseline_snapshot`
- older analyze JSON files without snapshot metadata still compare successfully
- when snapshot metadata is absent, compare falls back to `current` and `baseline` labels and omits `current_snapshot` / `baseline_snapshot`

## Snapshot Command Output

The `snapshot` subcommands use these output contracts:

- `snapshot save` writes no payload to `stdout` and prints `Saved snapshot "<name>" to <path>` to `stderr`
- `snapshot list --format text` writes a human-readable table with `name`, `label`, `created_at`, `input_mode`, `window`, and `diagnostics`. The diagnostics cell is `-` unless the file's `diagnostics_mode` is a string other than `full` (a `--diagnostics summary` or `off` document copied into the snapshot dir). List still exits 0
- `snapshot list --format json` writes a machine-readable object with `snapshot_dir` and `snapshots`. `schema_version` stays 1. A reduced snapshot entry adds `diagnostics_mode`; a full snapshot omits it
- `snapshot show --format text` writes metadata and a summary block to `stdout`
- `snapshot show --format json` writes a machine-readable object with the normalized descriptor under `snapshot`
- `snapshot rename` and `snapshot delete` do not write a report payload to `stdout`; they print success confirmations to `stderr`

### Themes

The HTML report includes a theme switcher in the header (five coloured dots). Available themes: **Nebula** (default, dark indigo/cyan), **Forest** (dark emerald/amber), **Navy** (dark sky/gold), **Ember** (dark orange/rose), **Light** (light). Theme preference is saved in `localStorage`.

## stderr Isolation

BinlogViz keeps final report output on `stdout`.

For `analyze`, `stderr` carries parse progress, discovery resolution, finalization status, and errors. For `compare`, the current implementation writes the rendered report to `stdout` and surfaces command failures through the CLI error path on `stderr`.

## Compare Output

Use `binlogviz compare` when you already have two JSON reports produced by `binlogviz analyze --format json` and want to understand how the current window differs from a baseline.

```bash
binlogviz compare current.json baseline.json
binlogviz compare current.json baseline.json --format json > compare.json
binlogviz compare current.json baseline.json --format html > compare.html
```

The compare command accepts exactly two BinlogViz analyze JSON reports:

- `current.json`: the newer or incident window you want to inspect
- `baseline.json`: the reference window you want to compare against

### Compare Text Output

Text mode renders a fixed compare report for terminal review. It includes:

- `Current Label` and `Baseline Label` lines derived from snapshot metadata when present, otherwise `current` and `baseline`
- snapshot context lines for requested window, input mode, source summary, and active filters when snapshot metadata is present
- named baseline/current input-file size and counted event-byte lines
- top-level deltas for rows, transactions, and warnings
- top table changes sorted by absolute row delta
- `Key Findings` between warnings and `Top Table Changes` when findings are present, with `evidence:` labels linking findings to relevant report sections
- `Recommended Next Checks` after `Key Findings` when recommendations are present, with priority labels and `evidence:` labels
- `Top Pattern Changes` between `Top Table Changes` and `Operation Mix`
- operation mix changes for `INSERT`, `UPDATE`, and `DELETE`
- alert additions and removals

This is the fastest operator view when you want to see whether the current workload is larger, more write-heavy, or triggering different warnings than the baseline.

### Compare JSON Output

Use `--format json` when another tool needs structured compare data.

```bash
binlogviz compare current.json baseline.json --format json
```

The JSON report serializes the compare result in a stable snake_case shape.

#### Top-level compare contract

| Field | Type | Required | Notes |
|------|------|----------|------|
| `summary` | object | yes | Current/baseline totals and delta values |
| `key_findings` | array | yes | Deterministic finding summaries capped at 5; empty array when signal is low |
| `recommendations` | array | yes | Operator follow-up suggestions derived from key findings; empty array when no suggestions apply |
| `table_changes` | array | yes | Table-level row deltas sorted by absolute change |
| `pattern_changes` | array | yes | Write-pattern deltas matched by `pattern_key`, sorted by absolute row delta |
| `operation_mix` | array | yes | Operation deltas for `insert`, `update`, and `delete` |
| `alert_changes` | object | yes | Added and removed alerts |
| `current_label` | string | yes | Snapshot-aware label when current snapshot metadata is present; otherwise `current` |
| `baseline_label` | string | yes | Snapshot-aware label when baseline snapshot metadata is present; otherwise `baseline` |
| `pattern_drilldowns` | array | yes | Bounded drilldown summaries for high-signal cross-window pattern movements; empty array when nothing qualifies |

#### `key_findings` entries

Each entry in the `key_findings` array contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `kind` | string | yes | Finding category: `volume_change`, `pattern_driver`, `table_driver`, `operation_mix_drift`, or `new_pattern` |
| `title` | string | yes | Short human-readable title |
| `summary` | string | yes | One-sentence evidence-based summary |
| `evidence` | object | yes | Structured key-value map with supporting metrics |
| `evidence_refs` | array | no | Traceability links to report sections; omitted when empty |

Each `evidence_refs` entry contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `section` | string | yes | Report section the finding links to (e.g. `table_changes`, `pattern_changes`, `operation_mix`) |
| `key` | string | no | Item key within the section (e.g. `orders.refunds`); omitted for section-level refs |
| `label` | string | yes | Human-readable label for the linked item |
| `anchor` | string | yes | HTML anchor ID for in-page navigation |

At a user level, the JSON output answers the same operational questions as the text report, but in a deterministic structure for pipelines, dashboards, or follow-up automation.

#### `recommendations` entries

Each entry in the `recommendations` array contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `kind` | string | yes | Recommendation category (compare): `check_pattern_driver`, `check_table_hotspot`, `check_new_write_pattern`, `check_operation_mix_shift`, `check_volume_growth_source`, or `check_volume_drop_source` |
| `priority` | string | yes | Follow-up priority: `high` or `medium` |
| `title` | string | yes | Short human-readable title |
| `summary` | string | yes | One-sentence actionable suggestion |
| `rationale` | string | yes | Why this recommendation was generated |
| `related_finding_kinds` | array | yes | The finding kinds that triggered this recommendation |
| `evidence_refs` | array | no | Traceability links to report sections; omitted when empty |

Recommendations use conservative language (check, confirm, review, capture) and never claim root cause. Priority indicates follow-up urgency, not incident severity. At most 5 recommendations are returned, ordered by priority then kind.

### Compare HTML Output

HTML mode renders a self-contained visual compare report. It is not a text diff page wrapped in HTML.

```bash
binlogviz compare current.json baseline.json --format html > compare.html
```

The report includes chart-based sections for:

- summary comparison between baseline and current totals
- top table changes ranked by row delta
- pattern changes ranked by row delta
- operation mix comparison
- alert change visibility for added and removed alerts

When snapshot metadata is present, the HTML header also exposes compare context such as labels, requested window, input mode, source summary, and active filters.

The page also includes compare summary cards and detailed tables/lists so an operator can move between the chart view and the exact affected tables or alerts without switching tools.

### What `analyze` writes to `stderr`

`analyze` writes these items to `stderr`:

- parse progress output
- `Resolved binlog files:` listings when discovery mode is used
- `Finalizing analysis...`
- `HTML report saved to …` when `--format html` writes a file
- `Error: window matched 0 events` when `--start`/`--end` matches no events (exit 2, empty stdout)
- `Error: schema/table filter matched no events` when an active schema or object filter leaves no row activity and no view, event, routine, or trigger DDL (exit 2, empty stdout). A matching view, event, function, procedure, or trigger exits 0 and prints that DDL.
- `Error: dml filter matched no events` when `--dml` is set and no row image of those kinds was counted (exit 2, empty stdout). This is checked before the schema/table message when both filters match nothing.
- `Error: binlog has no analyzable events` for a complete Format Description-only (or rotate-only) file (exit 2, empty stdout)
- `Error: binlog is truncated or corrupt: …` when the file ends in a partial event, including leftover bytes after the last complete event (exit 1, empty stdout)
- command errors (exit 1 unless noted)

A progress bar stays on the current stderr line until the parse finishes. A later `Error:` erases that line first, so the error is not appended to the bar.

### Compare errors on `stderr`

`compare` does not emit analyze-style progress output today. It writes the rendered compare report to `stdout`; if the command fails, the CLI surfaces the error on `stderr`.

### Why this matters

This behavior lets you safely:

- redirect text output to a file
- redirect JSON output into another tool
- inspect analyze discovery results and progress without contaminating the report stream

## Workflow Status Output

`binlogviz workflow status` reports the runtime state of an existing workflow root without mutating it.

### Text output

Text mode writes a human-readable inspection summary to `stdout`.

The top block includes:

- `Workflow Status`
- `Output Root`
- `Manifest Version`
- `Mode`
- `Attempt`
- `Status`
- `Runtime State`
- `Resumable`
- optional `Reason` when `resume_error` is non-empty

It then renders:

- a `Steps` section with one entry per recorded manifest step
- per-step `status`
- optional per-step `execution`
- per-step artifact presence, showing recorded relative paths and marking missing files as missing
- optional `Workflow Recommendations`, `Workflow Findings`, and `Workflow Summary Warnings` sections rendered only when the persisted manifest arrays are non-empty
- an optional `Resume Preview` section with dry-run `reuse` / `rerun` decisions and their reasons

Representative meanings:

- `Runtime State: complete` means the manifest has `resolved_input_files`, at least one successful step, all recorded artifacts exist, and, when the saved plan can still be loaded, reusable snapshots needed for resume are still present
- `Runtime State: incomplete` means there is no successful step, `resolved_input_files` is empty, at least one recorded artifact is missing, or a reusable snapshot needed by a successful analyze step is missing
- `Resumable: yes` means the root passed resume validation
- `Resumable: no` with `Reason:` means the root is inspectable but not resumable

### JSON output

JSON mode writes a single machine-readable object to `stdout`.

Top-level fields:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `workflow_name` | string | yes | Workflow name from the manifest |
| `output_dir` | string | yes | Output root inspected by the command |
| `manifest_version` | integer | yes | Manifest contract version |
| `mode` | string | yes | `run` or `resume` |
| `attempt` | integer | yes | Attempt counter recorded in the manifest |
| `status` | string | yes | Manifest status, such as `success` or `failed` |
| `runtime_state` | string | yes | `complete` or `incomplete` based on current runtime inspection |
| `resumable` | boolean | yes | Whether resume is currently allowed |
| `resume_error` | string | yes | Empty when resumable; explanatory string otherwise |
| `workflow_summary` | object | yes | Persisted manifest summary copied through as normalized arrays without recomputation |
| `steps` | array | yes | Per-step runtime inspection records |
| `resume_preview` | array | no | Dry-run resume decisions; omitted when no plan-derived preview is available |

Each `steps` entry contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `kind` | string | yes | Step kind such as `analyze`, `compare`, or `trend` |
| `name` | string | yes | Step name from the manifest |
| `status` | string | yes | Recorded manifest step status |
| `execution` | string | no | Recorded execution label when present |
| `artifacts` | array | no | Current artifact presence records |

Each `artifacts` entry contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `path` | string | yes | Artifact path relative to `<output_dir>` |
| `exists` | boolean | yes | Whether that artifact file exists right now |

Each `resume_preview` entry contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `kind` | string | yes | Planned step kind |
| `name` | string | yes | Planned step name |
| `action` | string | yes | `reuse` or `rerun` |
| `reason` | string | yes | Dry-run explanation for the chosen action |

Legacy manifests remain inspectable in both text and JSON output. In that case the command still renders status, but returns `resumable: false` and a non-empty `resume_error`.

### Trust-boundary failure in status

When the plan path recorded in the manifest resolves outside the workflow root or escapes via symlinks, `workflow status` treats the plan as untrusted. The command still succeeds, but:

- `resumable` is set to `false`
- `resume_error` contains a trust-boundary explanation string
- `resume_preview` is omitted
- all other fields (steps, workflow_summary, runtime_state) are reported normally

The trust check is performed by `ValidateWorkflowPlanPath(outputDir, planPath)` before the plan file is opened.

## Workflow Clean Output

`binlogviz workflow clean` reports orphaned workflow-generated files that are not referenced by the current manifest, and optionally reports orphaned snapshot JSON files.

### Text output

Text mode writes a cleanup summary to `stdout` with these sections:

- workflow name and output root
- cleanup mode: `dry-run` or `apply`
- whether snapshots were included
- aggregate counts for artifact orphans, snapshot orphans, deleted, and skipped
- `Orphaned Artifacts`
- `Orphaned Snapshots`
- `Deleted`
- `Skipped`

Representative behavior:

- in dry-run mode, `Deleted` remains empty
- without `--include-snapshots`, `Orphaned Snapshots` reports `none`
- in apply mode, successful deletions are listed under `Deleted`
- failed deletions are listed under `Skipped`

### JSON output

JSON mode writes one machine-readable object to `stdout`.

Top-level fields:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `workflow_name` | string | yes | Workflow name from the manifest |
| `output_dir` | string | yes | Output root inspected by the command |
| `mode` | string | yes | `dry-run` or `apply` |
| `include_snapshots` | boolean | yes | Whether snapshot cleanup was enabled |
| `artifact_orphans` | array | yes | Relative artifact paths under `analyze/`, `compare/`, and `trend/` |
| `snapshot_orphans` | array | yes | Snapshot file names from `manifest.snapshot_dir` |
| `deleted` | array | yes | Successfully deleted candidate paths or snapshot file names |
| `skipped` | array | yes | Candidate paths or snapshot file names that could not be deleted |
| `counts` | object | yes | Aggregate orphan/deletion totals |

The `counts` object contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `artifact_orphans` | integer | yes | Count of orphaned workflow artifacts |
| `snapshot_orphans` | integer | yes | Count of orphaned snapshots |
| `deleted` | integer | yes | Count of successful deletions |
| `skipped` | integer | yes | Count of skipped deletions |

### Failure behavior

- missing or unreadable `manifest.json` fails before rendering
- unreadable workflow artifact directories fail before rendering
- a missing snapshot directory yields zero snapshot candidates, not an error
- skipped deletions in apply mode still write the full output, then return a non-zero command error

## Workflow Export Output

`binlogviz workflow export` reports the result of bundling an existing workflow root into a deterministic zip archive.

### Text output

Text mode writes a compact operator summary to `stdout`:

- `Workflow Export`
- `Workflow: <workflow_name>`
- `Output Root: <output_dir>`
- `Archive: <archive_path>`
- `Format: zip`
- `Included Files: <count>`
- `Included Snapshots: <count>`
- optional `Warnings` section with one warning per line prefixed by `- `

Representative behavior:

- the summary is written only after archive creation succeeds
- `Format` reports the archive format (`zip`), not the CLI render mode
- `Included Files` counts all archived entries, including `manifest.json`, `index.html` when present, manifest-declared artifacts, validated `plan.yaml` entries, and optional snapshots
- `Included Snapshots` counts only archived entries under `snapshots/`
- missing optional inputs such as `index.html`, manifest artifacts, referenced snapshots, or a `plan.yaml` candidate that resolves outside the workflow root, no longer matches `manifest.plan_sha256`, or no longer parses as the recorded workflow metadata appear in `Warnings`
- when `--include-snapshots` is enabled and `manifest.snapshot_dir` is empty, the result records a warning instead of falling back to the current working directory

### JSON output

JSON mode writes one machine-readable object to `stdout`.

Top-level fields:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `workflow_name` | string | yes | Workflow name loaded from `manifest.json` |
| `output_dir` | string | yes | Workflow root passed to the command |
| `archive_path` | string | yes | Final archive output path |
| `format` | string | yes | Always `zip` in the current implementation |
| `included_files` | integer | yes | Count of archived entries after deterministic dedupe |
| `included_snapshots` | integer | yes | Count of archived entries under `snapshots/` |
| `warnings` | array<string> | yes | Warning strings collected during export; empty array when none |

### Channel behavior

- all export result payloads are written to `stdout`
- the command does not emit progress lines to `stderr`
- command failures continue to use the normal CLI error path

## Workflow Validate Output

`binlogviz workflow validate` reports whether a plan is statically valid before any execution begins.
It rejects duplicate compare/trend job names and duplicate format entries within a single compare/trend job.

### Text output

Text mode writes one of these shapes to `stdout`:

- success: `Workflow plan valid` followed by workflow name, window count, compare job count, trend job count, and output root
- failure: `Workflow plan invalid` followed by the validation error message

### JSON output

Success output contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `valid` | boolean | yes | `true` for a valid plan |
| `workflow_name` | string | yes | Workflow name from the plan |
| `windows` | integer | yes | Number of analyze windows |
| `compare_jobs` | integer | yes | Number of compare jobs |
| `trend_jobs` | integer | yes | Number of trend jobs |
| `output_dir` | string | yes | Output root declared in the plan |

Failure output contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `valid` | boolean | yes | Always `false` |
| `error` | string | yes | Validation or file-read error message |

## Workflow Describe Output

`binlogviz workflow describe` reports how a valid plan would execute, using only plan-derived data.

### Text output

Text mode writes these sections to `stdout` in order:

1. workflow header with workflow name, output root, and snapshot-save setting
2. `Analyze Windows` with each named window, RFC3339 start/end, planned analyze artifact paths, and optional snapshot name
3. `Compare Jobs` with each job name, declared dependencies, and planned compare artifact paths
4. `Trend Jobs` with each job name, declared snapshot dependencies, and planned trend artifact paths

### JSON output

The JSON description contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `workflow_name` | string | yes | Workflow name from the plan |
| `output_dir` | string | yes | Output root from the plan |
| `snapshot_save` | boolean | yes | Whether named snapshots are planned for analyze windows |
| `windows` | array | yes | Ordered analyze-window descriptions |
| `compare` | array | yes | Ordered compare-job descriptions |
| `trend` | array | yes | Ordered trend-job descriptions |

Each `windows` entry contains `name`, `start`, `end`, `artifacts`, and optional `snapshot_name`.
Each `compare` entry contains `name`, `current`, `baseline`, and `artifacts`.
Each `trend` entry contains `name`, `snapshots`, and `artifacts`.

When the plan file does not open or does not load, JSON stdout is the same failure object as `workflow validate`:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `valid` | boolean | yes | Always `false` |
| `error` | string | yes | Decode or file-read error message |

The published schema is a `oneOf` of the success object above and this failure object. A success document still requires `workflow_name`, `output_dir`, and `snapshot_save`.

## Workflow Manifest

`workflow run` and `workflow resume` write a `manifest.json` to `<output_dir>/manifest.json`. Manifest v2 adds fields that support the resume workflow.

### Manifest v2 fields

| Field | Type | Required | Notes |
|------|------|----------|------|
| `manifest_version` | integer | yes | Manifest contract version; current version is `2` |
| `status` | string | yes | `success` or `failed` |
| `mode` | string | yes | `run` for a fresh execution, `resume` for a resumed execution |
| `attempt` | integer | yes | Execution attempt number; starts at `1` for `run`, increments on each `resume` |
| `plan_sha256` | string | yes | SHA-256 hash of the plan file at the time of the first run |
| `resolved_input_files` | array<string> | yes | Resolved input file paths captured during discovery |
| `snapshot_dir` | string | yes | Snapshot directory used during execution |
| `workflow_summary` | object | yes | Workflow-level rollup rebuilt from successful compare/trend JSON artifacts |
| `steps` | array | yes | Per-step status records |
| `error` | string | no | Present when `status` is `failed`; contains the failure message |

### `workflow_summary`

`workflow_summary` is always normalized to this shape:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `findings` | array | yes | Workflow findings sourced from compare `key_findings` and trend `trend_summary` |
| `recommendations` | array | yes | Workflow recommendations sourced from compare/trend `recommendations` |
| `warnings` | array<string> | yes | Best-effort aggregation warnings |

Behavior notes:

- only successful `compare` and `trend` steps contribute summary items
- summary extraction reads JSON artifacts only
- missing required top-level arrays append warnings; present-but-empty arrays are valid and do not warn
- summary warnings capture missing, unreadable, or invalid summary sources
- summary warnings never flip workflow success/failure semantics
- workflow summary source links prefer HTML reports; evidence links may append `#anchor` only for HTML source reports, while JSON fallbacks omit anchors
- `index.html` renders `Workflow Recommendations`, `Workflow Findings`, and `Workflow Summary Warnings` only when those arrays are non-empty

### Per-step fields

Each entry in the `steps` array contains:

| Field | Type | Required | Notes |
|------|------|----------|------|
| `kind` | string | yes | Step kind: `analyze`, `compare`, or `trend` |
| `name` | string | yes | Step name from the plan |
| `status` | string | yes | `success` or `failed` |
| `execution` | string | no | `executed` (step was run) or `reused` (step was carried over from a previous run) |
| `artifacts` | array<string> | no | Planned artifact paths relative to `<output_dir>` |
| `snapshot_name` | string | no | Present for analyze steps when snapshot saving is enabled |
| `error` | string | no | Present when the step failed |

### Resume and manifest interaction

- `workflow resume` reads the existing `manifest.json` to determine which steps succeeded and can be reused
- Resume refuses legacy pre-v2 manifests (those missing the `manifest_version` field)
- Resume refuses to proceed if the plan file hash does not match `plan_sha256` in the manifest
- Resume refuses to proceed if the plan path resolves outside the workflow root or escapes via symlinks (trust-boundary hard fail, enforced by `ValidateWorkflowPlanPath(outputDir, planPath)` before the file is opened)
- `ValidateResumableManifest` now takes four arguments `(m Manifest, outputDir string, planPath string, planSHA256 string)` to enforce the trust boundary during resume validation
- The updated manifest preserves all fields from the original run and updates `mode`, `attempt`, `steps`, and `status`

### index.html updates

When the manifest contains `mode: resume`, `index.html` shows:

- the resume mode label
- the current attempt number
- per-step execution labels (`executed` or `reused`) alongside the step status

## Examples

### Save text output while keeping status in the terminal

```bash
binlogviz analyze mysql-bin.000123 > report.txt
```

### Save JSON output for downstream processing

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. --format json > report.json
```

### Generate a Markdown report

```bash
binlogviz analyze mysql-bin.000123 --format markdown > report.md
```

### Generate a self-contained HTML report

```bash
binlogviz analyze mysql-bin.000123 --format html
```

On a TTY this writes a derived cwd file (e.g., `mysql-bin.000123.html`). Redirected stdout receives the HTML document. Use `--output report.html` for an explicit path, or `--output -` to force stdout. The file is self-contained — all charts and styles are embedded inline. Open it in any browser without an internet connection.

### Capture channels separately

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. \
  > report.txt \
  2> analyze.stderr.log
```
