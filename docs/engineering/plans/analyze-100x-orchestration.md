# High-Throughput Binlog Analyze Engine (100x) — Execution & Orchestration Plan

Date: 2026-12-08. Design contract: [ADR 0033](../../adr/0033-high-throughput-analyze-engine.md).  
Branch base: `perf/analyze-100x` (stacked on PR #510 `Fanduzi/fix-509-decouple-baseline`, which carries the `#505` parallel schema race fix, `#507` zero-deadcode baseline, and `#509` analyzer decoupling).

## Mission

Raise `binlogviz analyze` end-to-end parsing and analysis throughput from the measured **18.7–69.9 MB/s** baseline toward the hardware roofline (**0.8–1.8 GB/s** single-core; **3.5–6.5 GB/s** multi-core on warm cache / NVMe — **100x–280x** speedup) without adding hardware resources or sacrificing functionality, correctness, safety, stability, or maintainability.

## Worker Model & Anti-Over-Defense Discipline

Workers run via Orca orchestration using `--agent pi --model magpie/group/smart-split` (a hybrid of `gpt-6.2-sol` and `deepseek-v4.1-flash`). Because GPT-family models tend to over-defend, every worker spec MUST enforce:

1. **No speculative guards or defensive bloat**: Do not add nil checks on private invariants guaranteed by the caller, redundant double-validation, speculative fallback branches, or unused configuration knobs.
2. **Simplicity & Surgical Changes (AGENTS.md Rules 2 & 3)**: Minimum code that solves the assigned scope; do not refactor untouched adjacent files.
3. **Codehealth & Zero Deadcode**: Every new file <= 800 lines; every function complexity <= 40 (aim <= 25), <= 150 lines, <= 100 statements; zero issue-number references (`#123`, `issue 511`) in Go comments; zero unreachable functions (`make codehealth` and `make lint` MUST pass).
4. **No Co-Authored-By trailers** in commits.

## Phased Issue Map & Parallel Wave Schedule

| Wave | Phase / Issue | Scope & Owned Files | Projected Cumulative Speedup |
|---|---|---|---|
| **Wave 1** (parallel, 0 overlap) | **#511 (P0): I/O + `TABLE_MAP` Cache + Real-Bytes Bench** | `internal/binlog/event_reader.go`, `parser.go`, `rows.go`, `signedness.go`, `cmd/binlogviz/real_bytes_benchmark_test.go` | **2.5x–4x** (alone) |
| **Wave 1** (parallel, 0 overlap) | **#512 (P1): Analyzer Hot Path + DDL Short-Circuit + Batched Parallel** | `internal/analyzer/{ddl,fingerprint,analyzer,transactions,tables,buckets,hotrows,report_aggregator}.go`, `cmd/binlogviz/analyze_parallel.go` | **6x–12x** (with P0) |
| **Wave 2** (sequential after Wave 1 merge) | **#513 (P2): Tier 1 Native Row Scanner + Inline JSON Validator + Single-Pass zstd + Compact HotRows** | `internal/binlog/fast_*.go`, `event_reader.go`, `parser.go`, `rows.go`, `value_bounds.go`, `internal/analyzer/hotrows.go`, `cmd/binlogviz/fast_differential_test.go` | **30x–85x** (single-core 0.8–1.8 GB/s) |
| **Wave 3** (after Wave 2 merge) | **#514 (P3): `mmap` EventSource + Intra-File Transaction-Boundary Map-Reduce** | `internal/binlog/mmap_*.go`, `chunk_index.go`, `internal/analyzer/mapreduce.go`, `cmd/binlogviz/analyze_mapreduce.go`, `analyze.go` | **100x–280x** (multi-core 3.5–6.5 GB/s) |
| **Wave 4** (after Wave 3 merge) | **#515 (P4): Flashback / Redo / Show-Rows Predicate Pushdown** | `internal/binlog/predicate.go`, `event_reader.go`, `cmd/binlogviz/{flashback,redo}.go` | **20x–100x** on filtered recovery |
| **Wave 5** (after #511–#515) | **#516 (P5): Fused Unfiltered Dense-Array Chunk Worker + SIMD/Cached Fingerprinting** | `internal/binlog/chunk_fast.go`, `internal/analyzer/fast_chunk*.go`, `internal/analyzer/fingerprint.go`, `cmd/binlogviz/analyze_mapreduce.go` | **100x–250x** (multi-core 3.5–7.0 GB/s) |

## Detailed Workstream Contracts

### P0 — Buffered Reader, `TABLE_MAP` Raw-Bytes Cache, Real-Bytes Benchmarks
- Replace 2x`pread` + 2x`make` per event in `internal/binlog/event_reader.go` with a 4 MB buffered sequential reader (single read of header + body without double-reading the 19-byte header). Keep exact offset/size/truncation/CRC32 error behavior.
- Cache `TABLE_MAP` metadata in `internal/binlog/` by `tableID` keyed on `bytes.Equal(rawBody, cached.rawBody)` so identical repeated `TABLE_MAP` events reuse `tableName`, `keyStatus`, `pkMeta`, and `unsignedMap` with zero allocations.
- Add `cmd/binlogviz/real_bytes_benchmark_test.go` scaling real fixtures from `internal/binlog/testdata/` (`mysql-8.0.46-hot-rows-full.binlog`, `mysql-8.0.46-dml-full.binlog`, `mysql-8.4.11-wide-full.binlog`) with valid GNO/timestamp/`end_log_pos`/CRC32 into repeatable W1/W2/W3/W4 benchmarks reporting `MB/s`, `B/op`, `allocs/op`.

### P1 — Analyzer Zero-Alloc Hot Path, DDL Short-Circuit, Batched Parallel Channels
- Short-circuit `DDLEventFromNormalizedEvent` when `ev.QuerySQL == ""` or non-DDL before dialect parsing, and cache `ServerVersion -> Dialect` once per `ServerVersion` change (eliminates per-event `fmt.Sscanf`).
- Rewrite `internal/analyzer/fingerprint.go` normalization to a single-pass `[4096]byte` stack-buffered scanner with 64-bit hash memoization and exact byte comparison, preserving 100% existing fingerprint output.
- Eliminate repeated `NormalizedEvent` value copies across `Analyzer`, `ReportAggregator`, and sub-aggregators (pass `*model.NormalizedEvent`).
- Compute `truncateToMinute` once per event instead of 3x; cache last-used table & minute bucket pointers for temporal locality.
- Make `TransactionBuilder` reuse internal maps/slices across transactions and defer `FormatQuerySummary` until a transaction actually enters or stays in a Top-N heap (or is needed by a drilldown/filter).
- Batch `orderedParseItem` slices (e.g., 256 events per batch) in `cmd/binlogviz/analyze_parallel.go` instead of per-event channel sends.

### P2 — Tier 1 Native Wire-Width Row Scanner + Inline Zero-Alloc JSON + Single-Pass zstd + Compact HotRows
- Add declarative MySQL/MariaDB wire-width table and `TablePlan` builder (`internal/binlog/fast_tablemap.go`, `fast_rows.go`).
- On `analyze` mode (`!capture && !flash && !redo`), skip `go-mysql` `RowsEvent.Decode` entirely when `TablePlan` supports all columns/flags: count rows directly, validate `MYSQL_TYPE_JSON` inline via zero-alloc `validateJSONBinary` (`internal/binlog/fast_json.go`, preserving `TestJSONSelfReferenceIsCorrupt` and depth/offset limits with zero reflection), and extract only PK column values on `UPDATE_ROWS`/`DELETE_ROWS`.
- Fall back explicitly to `go-mysql` on any unsupported column type, partial JSON update, MariaDB compressed row event, or literal capture mode.
- Replace double zstd decompression in `internal/binlog/value_bounds.go` with single-pass `sync.Pool` zstd decompression buffered into a bounded single-transaction staging list (still rejecting corrupt payloads before emitting any inner event).
- Avoid eager `id=...` string formatting in `internal/binlog/rows.go` / `internal/analyzer/hotrows.go` for single-integer and raw-byte PKs until `Finalize()` renders top hot rows.
- Add differential oracle test (`cmd/binlogviz/fast_differential_test.go`) asserting bit-for-bit JSON report equivalence between Tier 1 fast path and Tier 2 legacy path across every fixture in `internal/binlog/testdata/` plus hostile fixtures.

### P3 — `mmap` EventSource + Single-File Transaction-Boundary Map-Reduce
- Add 64-bit read-only `mmap` (`internal/binlog/mmap_unix.go`, `mmap_other.go`) with clean fallback to the P0 buffered reader for stdin, pipes, 32-bit platforms, or non-regular files.
- Add Stage 0 header indexer (`internal/binlog/chunk_index.go`) walking 19-byte headers to locate safe transaction-closed cut points (GTID and non-GTID, XA-safe, DDL-safe, corrupt-header-safe) and active `(tableID -> tableMapOffset)` snapshots.
- Implement zero-shared-state chunk workers + deterministic ordered Reduce (`internal/analyzer/mapreduce.go`, `cmd/binlogviz/analyze_mapreduce.go`):
  - Per-chunk hardware CRC32 + Tier 1 native scan + local dense state.
  - Prefix-sum `TxnKey` rebasing for exact `txn-1..N` parity.
  - Earliest `(fileIdx, offset)` error retention.
  - Exact merge for tables, minutes, threads, fingerprints, patterns, DDL, apply delay, top-N transactions, alerts, diagnostics, and mergeable Space-Saving hot rows.
- Add worker-count equivalence tests (`workers = 1, 2, 4, 8` across small chunk boundaries) and `-race` coverage.

### P4 — Flashback / Redo / Show-Rows Predicate Pushdown
- Push time-window and table-filter predicates down to raw event header / `TABLE_MAP` level before invoking `go-mysql` row decoding in `--flashback`, `--redo`, and `--show-rows`.

## Verification Gates (Every Wave)

1. `go test -count=1 ./...` — 100% pass, 0 skipped regressions.
2. `go test -race -count=1 ./internal/binlog/... ./internal/analyzer/... ./cmd/binlogviz/...` — 0 data races.
3. Differential Oracle (P2/P3): bit-for-bit JSON report parity between fast engine and legacy engine across all MySQL 5.7/8.0/8.4/9.x, MariaDB 10.x/11.x, and hostile fixtures.
4. Real-bytes benchmarks (`W1–W4`): verify throughput (`MB/s`), heap allocation (`B/op`), and `allocs/op` progression after every wave.
5. `make codehealth`, `make lint`, `make codehealth-compare` — zero violations, zero deadcode, zero new issue refs in Go comments.
