# Analyze Behavior Details

This page holds the detailed `analyze` behavior that used to live in the project README. The README keeps the commands; this page keeps the exact rules. For flags see the [CLI Reference](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/cli.md); for report fields see the [Output Format Reference](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/output-format.md).

## Sample binlog and release archive contents

The same 1500-byte fixture lives at `cmd/binlogviz/testdata/minimal.binlog` in the repo. Each GitHub Release tar.gz also includes that file as `testdata/minimal.binlog`, a discovery-layout copy at `testdata/sample-binlog/mysql-bin.000001`, an `incident.yaml` whose `from_dir` points at that directory, `README.md`, `README_ZH.md`, `docs/agents/USING-BINLOGVIZ.md` (plus the zh-CN guide), and the docs pages the README links to: `docs/reference/analyze-behavior`, `docs/recipe/flashback`, `docs/recipe/compare-trend-workflow`, and `docs/concept/architecture`, each with its `.zh-CN.md` page. After extract, `./binlogviz analyze testdata/minimal.binlog` and `./binlogviz workflow run incident.yaml` do not need a clone. Agents start at `docs/agents/USING-BINLOGVIZ.md`.

## Reading a binlog from stdin

`analyze -` reads one binary binlog from a pipe. The parser needs a seekable file, so stdin is copied to a temporary file and removed when the command finishes, including SIGHUP (exit 129), Ctrl-C (exit 130), SIGQUIT (exit 131), and SIGTERM (exit 143). A terminal fails before parsing. `/dev/null` and an empty pipe say `stdin has no data`. Replay hints for that input say it came from stdin and do not point at a file. `mysqlbinlog` text output is not a binlog.

## Reading a binlog from a live server

`analyze --host`, `--socket`, or `--defaults-file` reads events straight from a live MySQL or MariaDB server over the replication protocol (TCP or local Unix domain socket), like `mysqlbinlog -R`, so the binlog files never have to be copied. The account needs `REPLICATION SLAVE` and `REPLICATION CLIENT`. The read is bounded at the `SHOW BINARY LOGS` list taken at connect, and a dropped connection is an `input` failure (`reason: stream`), not a short report. Start anywhere in the retained history with `--start-file`/`--start-pos` or `--start-gtid` (MySQL `uuid:intervals` or MariaDB `domain-server-seq`; the format picks the wire flavor). The password comes from `--password`, `--defaults-file`, or `BINLOGVIZ_MYSQL_PASSWORD` and is never printed. `--ssl-mode` takes `preferred` (default), `required`, `disabled`, `verify_ca`, or `verify_identity`. Both verification modes check the server certificate chain using `--ssl-ca` or the system roots, and `verify_identity` also checks the TCP hostname (`verify_identity` is refused with `--socket`). Supply `--ssl-cert` and `--ssl-key` together to present a client certificate for accounts that `REQUIRE X509`. `--socket` cannot be combined with `--host` or `--port`, and remote flags are mutually exclusive with file paths, `-`, `--from-dir`/`--prefix`/`--index-file`, and `--start-position`/`--stop-position`. The full flag and error contract is in the [CLI Reference](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/cli.md).

## Top Threads

The default text report includes Top Threads, ranked by rows (or by events, bytes, or transactions when there are no row images). It shows `thread_id`, and `server_id`, `user@host`, and schema when the binlog stored them, so "who wrote the most" does not need `jq`. `--top` limits that section; `--top-threads 0` keeps every session. JSON exposes the same ranking as `threads`.

## Hot Rows

The same report includes Hot Rows: the primary keys touched by the most UPDATE and DELETE row images. Each line has the touch count, how many transactions touched that key, the first and last event time, and the GTID plus file:byte of the first and last transaction, so you can open that group in `mysqlbinlog` or BinlogServer. The key comes from MySQL 8 `binlog_row_metadata=FULL` when the binlog records it; otherwise from the key `--schema-file` declares, and such a row is marked `[--schema-file]` (JSON: `key_source` per row, plus `hot_rows_key_source` when every ranked key came from the definition). A mixed window claims no single source and marks only the rows the definition answered; a key the binlog also answered stays unmarked. If neither names the key, the report says hot-row tracking is unavailable for that table and does not guess from column `@1`. `key_status` and the `no_primary_key` alert still report only what the binlog metadata says (ADR 0032). Tables with no primary key are not ranked here. `--top` limits the section; `--top-rows` overrides it (`0` keeps every tracked key). `--sql-context off` hides the key values and keeps the counts. JSON uses `hot_rows`. Tracking keeps at most 8192 primary keys. A new key after that replaces the least-touched key; the report says the cap was hit, and a row that inherited a dropped key's count is marked approximate. A key that stayed in the table keeps an exact count.

## Transaction positions and `mysqlbinlog`

Each transaction prints `file:start-position-end-position`. A span that covers the transaction events also prints a copyable `mysqlbinlog --start-position … --stop-position …` command. An XID-only interval is the commit marker alone (31 bytes): it prints the position and no command, because starting a replay there gives the commit without the row events. Use a printed position as `--start-position` only when the report offered that command, and confirm with `mysqlbinlog -v` before pinning a restore to it.

## Exit codes

`analyze` exits **0** when at least one event was counted, exit 5 (kind corrupt) when the file could not be analyzed (corrupt, truncated, or no Format Description), and **2** when a complete binlog parsed but counted zero events (empty `--start`/`--end` window, or Format Description / rotate only). A schema or table filter that matches nothing is also exit 2, and its `Error:` line says the filter matched no events. `--dml` that matches nothing is the same exit, with `Error: dml filter matched no events`. A filter that matches a view, event, function, procedure, or trigger exits 0 and prints that DDL even when no rows changed. Exit 2 writes nothing to `stdout` and one `Error:` line to `stderr`. If a progress bar is still on the current stderr line, that line is cleared before `Error:`.

## Time windows without a zone

`--start`/`--end` also accept `YYYY-MM-DD HH:MM:SS`. A --start or --end value with no zone is read in the --tz zone when --tz is set, including --tz UTC, and in the local timezone of the machine running binlogviz when --tz is not set. Prefer RFC3339 with an explicit offset across machines.

## Table filter names

`--include-table` / `--exclude-table` accept `TABLE` or `SCHEMA.TABLE`, and the same form for a view, event, function, procedure, or trigger. `CREATE TRIGGER` and `DROP TRIGGER` are both named by the trigger, so pass that name.

## Why is my replica lagging?

```bash
binlogviz analyze mysql-bin.000123
```

A `No Primary Key` section lists tables that received UPDATE or DELETE rows and have no primary key, ranked by those counts. On a replica, each of those rows can scan the table. `primary key presence unknown (binlog_row_metadata is not FULL)` means the binlog did not record key presence; it is not a claim that a table lacks a key. INSERT-only tables without a primary key are named and are not ranked as this risk. When the key knowledge came from `--schema-file` because the binlog recorded none, the section and the summary say so, and the counts are the table's ordinary UPDATE and DELETE rows.

On a replica binlog from MySQL 8.0 or newer with `log_replica_updates`, `Replica Apply Delay` follows Busiest Minutes. Delay is immediate commit time minus original commit time, and it assumes the source and replica clocks agree. The section gives the max and p95 delay, the minute where delay peaked, and the slowest transactions: GTID, transaction start file:byte, both commit times, delay, and the tables in that transaction. `--top` limits that list. A source binlog, where the two timestamps are equal, is one line and no table. MySQL 5.7 and MariaDB print `commit timestamps unavailable`.

## Measured throughput

The v0.44 two-tier parallel engine was measured on an Apple M4 Pro (12 cores, Go 1.26.10) using workloads derived from MySQL 8.0.46 and 8.4.11 binlogs with CRC32 and `binlog_row_metadata=FULL`.

### In-process real-bytes benchmark (`BenchmarkRealBytes`)

| Workload | Input | Throughput |
|---|---:|---:|
| W1 Small-Txn OLTP | 50 MB | 1,897 MB/s |
| W2 Batch-Heavy DML | 100 MB | 7,099 MB/s |
| W3 Wide Schema + JSON | 50 MB | 4,959 MB/s |
| W4 Multi-File | 4×25 MB | 7,080 MB/s |

With unique SQL literals and a 0% raw-SQL cache hit rate, `BenchmarkRealBytesUniqueLiterals` measured 3,124 MB/s for BatchDML and 1,628 MB/s for WideSchema.

### Compiled CLI end-to-end

The `binlogviz analyze --format json -q` subprocess measurements include process startup and full JSON output.

| Workload | Input | Wall time | Throughput |
|---|---:|---:|---:|
| W1 Small-Txn OLTP | 100 MB | 45.9 ms | 2,180 MB/s |
| W2 Batch-Heavy DML | 200 MB | 51.4 ms | 3,891 MB/s |
| W3 Wide Schema + JSON | 100 MB | 42.3 ms | 2,363 MB/s |
| W4 Multi-File | 4×50 MB | 49.7 ms | 4,025 MB/s |

Multi-GB/s throughput assumes a warm OS page cache or fast local NVMe. Cold cloud block storage such as EBS gp3 caps throughput at the storage bandwidth. Remote `--host` dumps stream sequentially and are limited by the server and network. Stdin pipes, `--detail-store duckdb`, and `--show-rows` automatically use the streaming path. Analysis also replays through that path if a chunk boundary leaves a transaction open.

Fused parallel chunks apply time windows, `--start-position`/`--stop-position`, schema/table and `--dml` filters, `--include-gtids`/`--exclude-gtids`, and `--thread-id` selection. Position windows still require exact event boundaries. If the window cuts through a transaction, the affected chunk replays through the streaming analyzer to report partial-transaction coverage. A transaction that stays open across a chunk boundary takes the full run through the streaming path.

Zstd-compressed transactions (`TRANSACTION_PAYLOAD_EVENT` with `binlog_transaction_compression=ON`) also use the fused parallel fast path, reaching 585 MB/s in compressed wire bytes (7.25× speedup on an Apple M4 Pro) while preserving CRC32 checks and atomic fallback to the streaming reader on corrupt payloads.

For the workload construction and benchmark methodology, see the [engineering writeup](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/blog/100x-mysql-binlog-analyze-engine.md).

## Analyze performance gate

For regression checks, run the real-bytes benchmark suite. It exercises the parser and analyzer on binlog data, including the unique-literal cases.

```bash
go test -run='^$' -bench='^BenchmarkRealBytes' -benchmem ./cmd/binlogviz
```

For incident triage, the target is 10 seconds for a representative 1 GB local binlog on the target DBA environment. Measure the default `--detail-store none` path with a warm OS page cache. Treat runs over 15 seconds under comparable conditions as performance failures and profile with `pprof`.

```bash
time binlogviz analyze /path/to/mysql-bin.000044 --format json -q > /dev/null
```

## Release artifacts

The authoritative release artifacts are produced by the GitHub Actions release workflow. macOS artifacts are built on native runners, while Linux artifacts are built inside a manylinux2014 userspace so the glibc baseline stays compatible with CentOS 7 / glibc 2.17. Local `goreleaser` is intended for config validation and optional current-host checks, not as the primary release path.

## Release validation

Pull requests and release builds now validate packaged artifacts, not only source-tree tests.

The maintainer-facing smoke path verifies that one built archive can:

- extract successfully
- include the binary, `testdata/minimal.binlog`, `testdata/sample-binlog/`, `incident.yaml`, `README.md`, `README_ZH.md`, `LICENSE`, and `docs/agents/USING-BINLOGVIZ.md`
- run `--version`
- execute `analyze` on the bundled sample
- save snapshots
- run `compare`
- run `trend`
- run `workflow run incident.yaml` from the extract directory
