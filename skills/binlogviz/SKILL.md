---
name: binlogviz
description: "Analyze MySQL and MariaDB ROW binlogs for write spikes, replication lag, pre/post-deploy diff or trend regressions, and safe atomic flashback or redo recovery planning. Use for MySQL/MariaDB ROW binlog 写入突增、主从复制延迟、发布前后对比/趋势分析、误删误改 flashback 回滚或 redo 重放规划。"
---

# BinlogViz DBA Triage & Recovery Planning

Triage MySQL (`5.7`, `8.0`, `8.4`, `9.x`) and MariaDB (`10.11`, `11.8`) `ROW` binlogs with bounded token usage and fail-closed safety.

## Hard Safety Guardrails

1. **Read-only planning only — NEVER execute recovery SQL.**
   - Run analysis, `--plan` dry-runs, and script generation only.
   - NEVER pipe or execute `flashback` or `redo` SQL against `mysql`, `mariadb`, or any database in an agent turn; hand the reviewed apply command to the human operator.
2. **No inline credentials — NEVER put passwords in flags or tool inputs.**
   - Pass remote passwords only via `BINLOGVIZ_MYSQL_PASSWORD` or `--defaults-file`.
   - NEVER use `--password` on the command line or include secrets in MCP tool arguments.

## Execution Priority

### 1. MCP-First (Preferred when loaded)

If `binlogviz mcp` is loaded (configured with `--allow-dir <dir>` or `--allow-any-path`, optional `--snapshot-dir <dir>`, `--allow-remote`, `--max-output-bytes`, `--max-concurrent`; probe with `--list-tools`; setup in `docs/recipe/mcp.md`), prefer its 8 read-only stdio tools:

| Tool | Purpose |
|---|---|
| `analyze_binlog` | Binlog summary, spikes, lag, fingerprints, threads, hot rows |
| `compare_reports` | Diff two windows or snapshots with causal findings |
| `trend_snapshots` | Multi-window workload movement across snapshots |
| `plan_flashback` | Undo dry-run (`plan_version` 3) + copyable CLI command |
| `plan_redo` | Forward replay dry-run (`plan_version` 1) + copyable CLI command |
| `list_snapshots` | List saved snapshots and `diagnostics_mode` |
| `show_snapshot` | Inspect one saved snapshot without re-reading binlogs |
| `describe_workflow` | Preview deterministic artifact layout for a `plan.yaml` |

`binlogviz mcp` never writes files or applies SQL. After operator sign-off on a clean plan, hand the returned CLI command (or generate the sealed SQL script via local CLI) without applying it.

### 2. Local CLI Fallback

When MCP tools are absent, drive local `binlogviz`:

1. Probe first: `binlogviz version --format json`.
   - If missing, instruct the user to install (macOS: `brew tap Fanduzi/binlogviz && brew install --cask binlogviz`; Linux: `install.sh` from `Fanduzi/BinlogVisualizer`) before continuing.
2. Always pass `--error-format json` (or `BINLOGVIZ_ERROR_FORMAT=json`) for a single locale-independent stderr line: `{"error":{"kind","code","message","details?"}}`.
3. Default `analyze` to `--format json --diagnostics summary` to cap `ddl_events` and drop duplicate rankings.
4. On any non-zero exit, branch on `code`, `kind`, and `details.reason` in [`references/exit-codes.md`](references/exit-codes.md).

## Workflow 1: Write Spike & Replication Lag Triage

Locate the busy minute, lagging transactions, hot tables/rows, and SQL shapes, then drill down to rows.

1. **Broad scan with spike detection**:
   - MCP: `analyze_binlog` with spike detection enabled over target files/dir and window.
   - CLI:
     ```bash
     binlogviz --error-format json analyze \
       --from-dir /var/lib/mysql --prefix mysql-bin. \
       --start "2026-10-19T06:00:00Z" --end "2026-10-19T06:10:00Z" \
       --detect-spikes --format json --diagnostics summary
     ```
2. **Read key triage signals**:
   - `alerts[].gtid`: matches `transactions[].gtid` for large-txn alerts (spike, format, and `no_primary_key` alerts have no `gtid`).
   - `statement_fingerprints`: top write shapes (`fingerprint`, `rows`, `share_of_rows`, `statements`, `tables`; text needs `--show-fingerprints`).
   - `replica_apply_delay`: `max_delay_us`, `p95_delay_us`, `peak_minute`, slowest `transactions[]` (`gtid`, `txn_start_file`, `txn_start_pos`, `delay_us`) on MySQL `8.0`+ replicas with `log_replica_updates`.
   - `tables`, `threads`, `hot_rows`, and `no_primary_key` alerts (no-PK `UPDATE`/`DELETE` triggers replica scans).
3. **Narrowed row drilldown**:
   - Filter with `--include-gtids '<gtid>'` (or `--include-table`, `--dml`, tight window) + `--show-rows`.
   - Pass `--schema-file <ddl.sql>` (plus `--schema-file-db <db>` if needed) whenever the binlog lacks `binlog_row_metadata=FULL` (`MINIMAL` or MySQL `5.7`) to resolve column names and primary keys instead of `@1..@N`:
     ```bash
     binlogviz --error-format json analyze mysql-bin.000001 \
       --include-gtids '<gtid>' --show-rows --schema-file schema.sql \
       --format json --diagnostics summary
     ```
   - **Done when**: busy window, table/fingerprint, and target GTID(s) or `file:pos` are confirmed.

## Workflow 2: Pre/Post-Deploy Compare & Trend

Quantify workload shifts and causal findings across deploy or incident windows.

1. **Capture full snapshots with a shared `--workload-id`**:
   - Use the exact same non-empty `--workload-id` on both windows (missing -> `unknown`; mismatched ID/scope/flavor -> `not_comparable`, which suppresses causal findings while keeping raw deltas).
   - `--snapshot-name` always stores **full** diagnostics even when stdout uses `--diagnostics summary`:
     ```bash
     binlogviz --error-format json analyze \
       --from-dir /var/lib/mysql --prefix mysql-bin. \
       --start "2026-10-19T05:00:00Z" --end "2026-10-19T06:00:00Z" \
       --workload-id orders-prod --format json --diagnostics summary \
       --snapshot-name pre_deploy --snapshot-dir /tmp/snaps
     ```
2. **Compare or trend saved snapshots**:
   - MCP: `list_snapshots` -> `show_snapshot` -> `compare_reports` / `trend_snapshots` (or `describe_workflow` for `plan.yaml`).
   - CLI (`trend` defaults to `--order cli`; pass `--order time` to sort by window start):
     ```bash
     binlogviz --error-format json compare \
       --current-snapshot post_deploy --baseline-snapshot pre_deploy \
       --snapshot-dir /tmp/snaps --format json
     binlogviz --error-format json trend pre_deploy post_deploy \
       --snapshot-dir /tmp/snaps --order time --format json
     ```
3. **Reduced-diagnostics guard**:
   - NEVER feed `--diagnostics summary` or `--diagnostics off` stdout JSON into `compare`, `trend`, or `snapshot save` — they exit `9` (`unsupported`, `details.reason: "reduced_diagnostics"`).
   - Always pass `--snapshot-name` snapshots or `--diagnostics full` reports.
   - **Done when**: comparability verdict, table/DML deltas, and alert shifts are reported.

## Workflow 3: Safe Recovery Planning (Flashback & Redo)

Always dry-run with `--plan` first, resolve refusals/conflicts, and hand apply commands to the human operator.

1. **Dry-run plan first**:
   - MCP: `plan_flashback` (`plan_version` 3) or `plan_redo` (`plan_version` 1).
   - CLI:
     ```bash
     binlogviz --error-format json flashback mysql-bin.000001 \
       --include-gtids '<gtid>' --include-table shop.orders --dml delete \
       --where "user_id = 17" --schema-file schema.sql --plan

     binlogviz --error-format json redo mysql-bin.000001 \
       --include-gtids '<gtid>' --plan
     ```
2. **Interpret plan JSON and exit codes**:
   - **Exit `6` (`refused`)**: `--plan` still emits JSON (`would_refuse: true`, `refusal.reason`, optional `refusal.table`). See [`references/exit-codes.md`](references/exit-codes.md):
     - `row_metadata` / `names`: pass incident-time `--schema-file`.
     - `ddl_in_range`: narrow GTID/position selectors, or hand the operator DDL `stop_gtid` / `--stop-position` for PITR.
     - `row_image`: source lacks `binlog_row_image=FULL` (or MariaDB omitted generated columns); exclude table or restore from backup.
     - `where_column` / `sql_context_off` / `xa_unresolved`: fix `--where`, drop `--sql-context off`, or widen range for `XA COMMIT`/`XA ROLLBACK`.
   - **Exit `7` (`conflict`)** (default `--conflict refuse`): selected rows changed again later (`conflicts.count`, `conflicts.listed` with `table`, `key`, `later_gtid`, `later_position`). Show later writes to the operator; switch to `--conflict guard` (skips later-changed rows via after-image check) only with explicit operator confirmation.
   - **Exit `9` (`statement_format`)** on `redo`: statement-format DML in input; ROW redo cannot replay safely.
3. **Emit script & hand off apply command**:
   - After a clean plan (`would_refuse: false`) and operator sign-off, write the sealed file (`> flashback.sql`, or `--output-dir <dir>` with `--file-per-table` / `--max-statements-per-file`) and hand the **human operator** the apply command:
     ```bash
     # MySQL:
     binlogviz flashback verify flashback.sql | mysql --default-character-set=utf8mb4
     # MariaDB (10.11 / 11.8):
     binlogviz flashback verify flashback.sql | mariadb --default-character-set=utf8mb4
     ```
   - Operator notes: piping raw `flashback.sql` without `flashback verify` commits nothing; rollback prints `binlogviz: undo rolled back, no rows changed`; commit prints `binlogviz: undo committed, <N> statements` (or `...with skips, <A> applied, <S> skipped`). For `redo`, hand over reviewed `redo.sql` without executing it.

## Workflow 4: Archives, Encryption & Edge-Case Branching

- **Transparent `.gz` / `.zst` archives**:
  - `analyze`, `flashback`, `redo`, `workflow`, and stdin `-` detect gzip/zstd via magic bytes; `--from-dir --prefix` sorts mixed plain/compressed rotations numerically.
  - Exit `4` (`duplicate_sequence`): two files share a sequence (e.g. `.000001` and `.000001.gz`). Pass explicit paths or `--index-file`.
  - Exit `5` (`corrupt_archive`): damaged/truncated `.gz`/`.zst`. Verify checksums or re-copy source.
- **At-rest encrypted binlogs (`binlog_encryption=ON`, header `0xfd'bin'`)**:
  - Exit `9` (`encrypted_binlog`), raw or inside `.gz`/`.zst`; never decrypted offline.
  - Switch to a bounded read-only remote dump (`REPLICATION SLAVE` + `REPLICATION CLIENT`; password via `BINLOGVIZ_MYSQL_PASSWORD` or `--defaults-file`; MCP needs `--allow-remote`):
    ```bash
    binlogviz --error-format json analyze \
      --host db.internal --user replica --ssl-mode verify_identity \
      --start-file mysql-bin.000041 --start-pos 4 \
      --format json --diagnostics summary
    ```
  - Also supports `--socket <path>` / `--defaults-file <my.cnf>` (`--ssl-mode verify_identity` fails on `--socket`, exit `3`).
- **GTID interval & resource ceilings (exit `10`)**:
  - `matched_gtid_intervals`: GTID filters produced > 100,000 disjoint intervals; narrow selectors or split inputs.
  - `spill_limit` / `memory_limit`: adjust `BINLOGVIZ_SPILL_BYTES` / `BINLOGVIZ_MEMORY_BYTES` / `GOMEMLIMIT`.
- **Timezone (`--tz`) semantics**:
  - Absent or `--tz UTC` renders UTC (`Z` in JSON, ` UTC` in text/Markdown/HTML). `--tz <IANA>` (e.g. `Asia/Shanghai`) renders numeric offsets (`+08:00`); snapshots always stay UTC.
  - Explicit offset or trailing ` UTC` in `--start`/`--end` is unambiguous; zoneless `YYYY-MM-DD HH:MM:SS` uses `--tz` if set, else host local time (DST gap/overlap, unknown zone, or `--tz Local` exits `3`). Prefer RFC3339 with offset.
- **Full exit-code & `details.reason` lookup**: [`references/exit-codes.md`](references/exit-codes.md).
