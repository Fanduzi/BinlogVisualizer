# ADR 0033: Two-Tier High-Throughput Binlog Analyze Engine

Status: accepted (2026-12-08).

## Context

Empirical profiling of BinlogViz on real MySQL 8.0.46 and 8.4.11 CRC32 `binlog_row_metadata=FULL` binlogs (Apple M4 Pro, 12 cores, Go 1.26) measured the baseline throughput and resource profile across four representative workloads:

| Workload | Size | Baseline Time | Throughput | Heap Alloc (Amplification) | Allocs | GCs |
|---|---:|---:|---:|---:|---:|---:|
| W1 Small-Txn OLTP (123k txns, 806k events) | 50 MB | 2.67 s | 18.7 MB/s | 1,487 MB (29.7x) | 23.3 M | 486 |
| W2 Batch-Heavy DML (36k txns, 578k rows) | 100 MB | 2.11 s | 47.3 MB/s | 1,875 MB (18.8x) | 23.6 M | 575 |
| W3 Wide Schema + JSON (26k txns, 387k events) | 50 MB | 2.00 s | 25.0 MB/s | 1,355 MB (27.1x) | 17.1 M | 418 |
| W4 Multi-File 4x25 MB (`analyze_parallel`) | 100 MB | 1.50 s | 66.7 MB/s | 1,877 MB (18.8x) | 23.6 M | 523 |

On the same machine, the physical hardware roofline for 100 MB of the same binlog is:
- Warm page-cache `read(2)` (4 MB buffer): 13.4–16.0 GB/s
- `mmap` 19-byte event-header walk (1 core): 9.0–9.4 GB/s
- `mmap` hardware `crc32.ChecksumIEEE` per event: 10.5 GB/s (1 core), 55–70 GB/s (8–12 cores)

The ~150x–350x gap between baseline throughput and hardware roofline comes from seven compounded architectural inefficiencies confirmed by `pprof` and stage-isolated benchmarks:

1. **Per-event unbuffered I/O (`internal/binlog/event_reader.go`)**: Every event issues two `pread` syscalls and two heap allocations (`make([]byte, 19)` then `make([]byte, eventSize)`), reading the 19-byte header twice and spending 10%–19% of wall time in kernel transitions.
2. **Full `go-mysql` cell decoding for `analyze` (`internal/binlog/parser.go`, `rows.go`)**: `analyze` (without `--show-rows`, `--flashback`, or `--redo`) discards 100% of decoded `[][]any` cell values for `WRITE_ROWS` and needs only the 1–2 primary-key columns for `UPDATE_ROWS`/`DELETE_ROWS`, yet `go-mysql` allocates boxed values and re-marshals JSON cells via `goccy/go-json` (>1.7 GB heap allocs per 100 MB).
3. **Double walk and reflection for JSON bounds (`internal/binlog/value_bounds.go`, `flashback_walk.go`)**: Any table with a JSON column triggers 5 `reflect.FieldByName` lookups per event plus a full row walk allocating `[]jsonCell`, immediately followed by a second full row walk inside `go-mysql`. Similarly, `decodePayload` decompresses every zstd `TRANSACTION_PAYLOAD_EVENT` twice to preserve payload atomicity.
4. **Per-event `fmt.Sscanf` on `ServerVersion` (`internal/analyzer/ddl.go`)**: `DDLEventFromNormalizedEvent` parses `"8.0.46"` via `fmt.Sscanf` before checking whether `QuerySQL` is empty or DDL, allocating `fmt.newScanState` 2–3 times per event on zero-DDL workloads.
5. **Repeated `TABLE_MAP` metadata decoding (`internal/binlog/parser.go`, `rows.go`, `signedness.go`)**: MySQL emits a `TABLE_MAP` before every `ROWS_EVENT`. Re-running `cachedFromTable`, `pkMetaFrom`, and `unsignedMap` on identical `TABLE_MAP` bytes allocates fresh maps and slices per event.
6. **Eager formatting of 99.95% discarded data (`transactions.go`, `fingerprint.go`, `hotrows.go`, `parser.go`)**: `FormatQuerySummary`, GTID `UUID:GNO` formatting, Hot Rows `id=...` string joins, and SQL fingerprint tokenization execute eagerly for every transaction and row, even though Top-N heaps discard almost all of them.
7. **Serial single-file execution and per-event channel contention (`cmd/binlogviz/analyze_parallel.go`, `internal/analyzer/`)**: Single-file analysis runs on 1 core. Multi-file parallelism sends ~400-byte `orderedParseItem` structs one event at a time over Go channels (38% CPU in `runtime.schedule`/`pthread_cond_*`), while all six sub-aggregators run serially on the main goroutine with 12+ value copies of `NormalizedEvent` per event.

A full-feature zero-allocation parallel prototype (CRC32 + row counting + PK extraction + SQL fingerprinting + transaction/table/minute/thread aggregation) achieved 1.18–2.50 GB/s single-core (38x–137x) and 7.18–8.99 GB/s on 8 cores (177x–495x) on W1–W3.

## Decision

Adopt a **Two-Tier Hybrid Engine with Intra-File Transaction-Boundary Map-Reduce**, delivered incrementally in five phases (P0–P4) with zero feature regression, zero new external/CGO dependencies, and bit-for-bit differential verification against the existing engine:

1. **Tier 1 (Native Fast Path for `analyze`, ~99.5% of binlog bytes) + Tier 2 (`go-mysql` Exact Fallback, <0.5% rare/literal modes)**:
   - Retain `go-mysql` as the exact fallback for `--flashback`, `--redo`, `--show-rows`, MariaDB compressed row events, partial JSON updates (until natively supported), and any unrecognized column type or event flag.
   - All native wire-width rules live in one declarative table keyed by MySQL/MariaDB wire column type; unknown types or flags fall back explicitly to Tier 2 rather than guessing.
2. **Buffered Sequential Reader & 64-bit Read-Only `mmap` (`EventSource`)**:
   - Eliminate per-event `pread` syscalls and header re-reads via a 4 MB buffered sequential reader (P0), then add 64-bit read-only `mmap` (P3) with automatic fallback to the buffered reader on stdin, pipes, non-seekable streams, 32-bit platforms, or `mmap` failure.
3. **Cached `TABLE_MAP` Plans, Native Wire-Width Row Scanner, Inline Zero-Alloc JSON Validator, and Single-Pass Pooled zstd**:
   - Cache compiled `TablePlan` structs keyed by `tableID` with `bytes.Equal` validation against the raw `TABLE_MAP` body bytes, avoiding repeated `unsignedMap`, column-name, and PK-metadata allocation.
   - Cache parsed `ServerVersion -> Dialect` once per `FORMAT_DESCRIPTION_EVENT` and short-circuit `DDLEventFromNormalizedEvent` before dialect lookup when `QuerySQL == ""`.
   - Scan `ROWS_EVENT` wire bytes directly in Tier 1 without allocating `[][]any`; validate `MYSQL_TYPE_JSON` offsets and nesting depth inline with zero allocations and zero reflection (preserving all hostile JSON bounds guarantees); extract only PK bytes for `UPDATE_ROWS`/`DELETE_ROWS`.
   - Decompress `TRANSACTION_PAYLOAD_EVENT` once with a pooled zstd decoder into a reusable worker-local transaction staging area, committing into aggregates only after the full payload validates (preserving atomicity without double decompression).
4. **Compact, Lazy-Materialized Aggregation State**:
   - Pass event structs by pointer and consolidate duplicate table/minute lookups.
   - Fingerprint `ROWS_QUERY` bytes via a single-pass stack-buffered normalizer (`[4096]byte`) backed by a hash-memoized template table.
   - Store lightweight references `(fileIdx, offset, len)` for `QuerySummary`, `(sidIdx, gno)` for GTIDs, and compact `(denseTableID, pkUint64 / rawBytes)` for Hot Rows; materialize human-readable strings at `Finalize()` only for the retained Top-N report items.
   - Batch multi-file parallel channel transfers instead of sending one event per channel operation.
5. **Stage 0 Transaction-Boundary Indexer + Zero-Shared-State Map-Reduce + Deterministic Ordered Reduce**:
   - For local files above the parallel threshold (default multi-MB, excluding `--detail-store duckdb`, `--show-rows`, stdin, and `--from-master`), Stage 0 walks 19-byte event headers (~9 GB/s) to locate safe transaction-closed cut points (valid for both GTID and non-GTID streams, respecting XA and DDL boundaries) and snapshots active `(tableID -> tableMapOffset)` references per chunk.
   - Workers run lock-free on disjoint chunks, verifying hardware CRC32 and accumulating into worker-local bounded state.
   - Ordered Reduce merges worker states deterministically:
     - **Exact `TxnKey` (`txn-1..N`)**: Prefix-sum per-chunk transaction counts rebase local transaction numbers to exact global sequence numbers.
     - **Exact Error Semantics**: Retain the error at the smallest `(fileIdx, offset)` across all chunks, matching serial failure positions.
     - **Exact Core Metrics**: Table stats, minute buckets, thread stats, fingerprints, patterns, DDL events, apply delay, top-N transactions, diagnostics, and alerts merge associatively with bit-for-bit equivalence.
     - **Hot Rows Merge**: Exact when unique hot keys <= 8,192 (the Space-Saving capacity). Above 8,192 unique keys, mergeable Space-Saving preserves the standard `epsilon = 1/k` error bound; single-stream deterministic tie-breaking remains available via single-worker execution.
6. **Predicate Pushdown for Flashback / Redo / Show-Rows (P4)**:
   - Apply time-window and `tableID` filtering on raw event headers / `TABLE_MAP` metadata before invoking `go-mysql` row decoding.

## Considered Options

- **Tune around `go-mysql` without a native row scanner**: Rejected. Even with zero-copy `mmap` and batched channels, `go-mysql`'s `[][]any` decoding and JSON re-marshaling cap single-core throughput around 100–250 MB/s (4x–8x), far short of the hardware roofline.
- **Replace `go-mysql` entirely across all modes including `--flashback`/`--redo`**: Rejected. Reimplementing every historical MySQL/MariaDB edge case for literal SQL rendering would add thousands of lines of brittle code for modes that touch <0.5% of typical analyze bytes. The two-tier split keeps Tier 1 compact and maintainable while Tier 2 preserves complete edge-case coverage.
- **Rewrite the parser in Rust/C via CGO**: Rejected. Pure Go with `mmap`, hardware CRC32 (`hash/crc32`), and zero-allocation wire scanning already reaches 7–9 GB/s in prototype benchmarks while preserving `CGO_ENABLED=0` cross-platform single-binary builds and existing Go toolchain simplicity.
- **Skip CRC32 verification or hostile JSON validation**: Rejected. Correctness and safety against corrupt or adversarial binlogs are non-negotiable product invariants. Parallelizing hardware CRC32 across cores yields 55–70 GB/s, making full verification effectively free.

## Consequences

- **Achievable speedup and honest physical bounds**:
  - Single-core production target (after P2): **0.8–1.8 GB/s** (**30x–85x** over baseline) with >99% reduction in heap allocations and GC cycles.
  - Multi-core single-file/multi-file target (after P3) on warm page cache or fast local NVMe: **3.5–6.5 GB/s** (**100x–280x** over baseline).
  - On cold, bandwidth-limited cloud block storage (e.g., 125–500 MB/s EBS gp3) or remote replication streams (`--from-master`), wall-clock speed is physically capped by I/O or network bandwidth while CPU usage drops below 10% of one core.
- **No public contract break**: CLI flags, exit codes, JSON schema (`report_version`), text/Markdown/HTML layouts, and bounded-memory guarantees remain unchanged.
- **Verification discipline**: Every phase is gated by a differential oracle comparing legacy vs fast output across all MySQL 5.7/8.0/8.4/9.x, MariaDB 10.x/11.x, and hostile fixtures, plus `go test -race -count=1 ./...`, `make codehealth`, `make lint`, and a real-bytes multi-workload benchmark suite (replacing the `mockParser`-only blind spot).
