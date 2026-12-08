# From 18 MB/s to 7 GB/s: How We Made MySQL ROW Binlog Analysis 100× Faster in Pure Go

Published: 2026-12-08 · Design contract: [ADR 0033](../adr/0033-high-throughput-analyze-engine.md)

When a production MySQL instance hits a write spike or replication lag, an on-call DBA does not want to wait minutes for a diagnostic CLI to finish chewing through a few gigabytes of binary logs. BinlogViz was already convenient to run locally, had a documented JSON and exit-code contract, and preserved bounded memory on large inputs—yet under the hood, `binlogviz analyze` was running at **18.7 to 66.7 MB/s** on a modern laptop whose SSD and CPU could read and checksum the exact same bytes hundreds of times faster.

Over six incremental phases (P0 through P5), we rebuilt the hot path of BinlogViz's analyze engine in **pure Go** (`CGO_ENABLED=0`), pushing real-bytes throughput to **1.90–7.10 GB/s** (**101×–198×** faster across all four benchmark workloads) and cutting heap allocations by **99.93%–99.96%**—without changing a single CLI flag, exit code, report field, CRC32 check, or hostile-binlog safety guard.

This post walks through how we measured the hardware roofline, found seven compounded architectural wastes, designed a two-tier hybrid scanner with intra-file Map-Reduce and a fused dense-array worker, verified bit-for-bit parity, and where physical I/O boundaries honestly kick in.

---

## 1. The Wake-Up Call: Mock Benchmarks Hide Real Costs

Our first lesson was uncomfortable: our existing benchmark suite used an in-memory mock parser. It measured Go aggregation structs while completely bypassing file I/O, binary framing, `TABLE_MAP` decoding, `ROWS_EVENT` cell parsing, CRC32 checks, and `ROWS_QUERY` text handling.

Before touching a single line of production code, we built a real-bytes benchmark suite (`cmd/binlogviz/real_bytes_benchmark_test.go`) by scaling real MySQL 8.0.46 and 8.4.11 CRC32 `binlog_row_metadata=FULL` fixtures into four repeatable workloads with valid GTID sequence numbers, timestamps, `end_log_pos` offsets, and CRC32 checksums:

| Workload | Size | Shape | Baseline Time | Throughput | Heap Alloc (Amplification) | Allocs | GC Cycles |
|---|---:|---|---:|---:|---:|---:|---:|
| **W1** Small-Txn OLTP | 50 MB | 123k txns, 806k events | 2.67 s | 18.7 MB/s | 1,487 MB (29.7×) | 23.3 M | 486 |
| **W2** Batch-Heavy DML | 100 MB | 36k txns, 578k rows | 2.11 s | 47.3 MB/s | 1,875 MB (18.8×) | 23.6 M | 575 |
| **W3** Wide Schema + JSON | 50 MB | 26k txns, 387k events | 2.00 s | 25.0 MB/s | 1,355 MB (27.1×) | 17.1 M | 418 |
| **W4** Multi-File (4×25 MB) | 100 MB | Parallel file pool | 1.50 s | 66.7 MB/s | 1,877 MB (18.8×) | 23.6 M | 523 |

*(Measured on Apple M4 Pro, 12 cores, `darwin/arm64`, Go 1.26.10.)*

Analyzing a 50 MB small-transaction binlog was allocating **1.49 GB of heap**—nearly **30×** the input file size—and triggering **486 GC cycles**.

---

## 2. First Principles: Measure the Hardware Roofline First

Before deciding whether Go itself was the bottleneck or whether we should even think about CGO/Rust, we measured what the machine could physically do on the exact same 100 MB binlog file:

- Warm page-cache `read(2)` with a 4 MiB buffer: **13.4–16.0 GB/s**
- `mmap` 19-byte MySQL event-header walk (1 core): **9.0–9.4 GB/s**
- `mmap` + hardware `crc32.ChecksumIEEE` per event: **10.5 GB/s** (1 core), **55–70 GB/s** (8–12 cores)

The numbers settled the debate immediately. The machine could scan and checksum binlog frames at tens of gigabytes per second; our pipeline was running at 18–66 MB/s—a **150× to 350×** gap caused entirely by software overhead, not language runtime limits.

A quick `pprof` pass exposed **seven compounded architectural wastes**:

1. **Double `pread` and double allocation per event** (`internal/binlog/event_reader.go`): every event issued one `pread` + `make([]byte, 19)` for the header and a second `pread` + `make([]byte, eventSize)` for the full frame, spending 10%–19% of wall time in syscalls.
2. **Full `go-mysql` cell decoding thrown away immediately**: `analyze` (without `--show-rows`) discards 100% of decoded `[][]any` cells on `WRITE_ROWS` and needs only the 1–2 primary-key columns on `UPDATE_ROWS`/`DELETE_ROWS`. Yet `go-mysql` boxed every column into `any` and re-marshaled JSON columns through `goccy/go-json`, burning >1.7 GB of heap per 100 MB.
3. **Reflection + double walks for safety checks**: any table with a JSON column ran five `reflect.FieldByName` calls and a full row walk to check hostile JSON nesting/offsets, immediately followed by `go-mysql` walking the exact same rows again. Similarly, zstd-compressed `TRANSACTION_PAYLOAD_EVENT` frames were decompressed twice to preserve transaction atomicity.
4. **Per-event `fmt.Sscanf` on `ServerVersion`**: `DDLEventFromNormalizedEvent` parsed `"8.0.46"` with `fmt.Sscanf` *before* checking whether `QuerySQL` was empty, allocating scan state millions of times on zero-DDL workloads.
5. **Re-decoding identical `TABLE_MAP` events**: MySQL emits a `TABLE_MAP` before every `ROWS_EVENT`. Rebuilding column maps, PK metadata, and unsignedness maps on byte-identical `TABLE_MAP` payloads allocated fresh maps on every event.
6. **Eager string formatting for 99.95% discarded items**: `txn-N` keys, `FormatQuerySummary`, GTID `UUID:GNO` strings, Hot Rows `id=...` joins, and SQL fingerprints were materialized eagerly for every transaction and row, even though Top-N heaps keep only a handful of winners.
7. **Single-core execution and per-event channel contention**: single-file analysis used one CPU core; multi-file mode shipped ~400-byte structs one event at a time across Go channels (38% CPU in scheduler/mutex overhead) into a serial aggregator that copied `NormalizedEvent` by value a dozen times per event.

---

## 3. Architecture: Two-Tier Hybrid Engine + Intra-File Map-Reduce

Rewriting every MySQL/MariaDB wire quirk for literal SQL rendering (`flashback`, `redo`, `--show-rows`) would have created thousands of lines of brittle code for modes that care about exact column literals. Conversely, keeping `go-mysql` in the `analyze` hot path capped single-core speed around 100–250 MB/s no matter how clever the surrounding I/O became.

Instead, we adopted a **Two-Tier Hybrid Engine** ([ADR 0033](../adr/0033-high-throughput-analyze-engine.md)):

- **Tier 1 (Native Fast Path, ~99.5% of `analyze` bytes)**: pure-Go wire-width scanner + inline zero-alloc JSON validator + single-pass pooled zstd + fused dense-array chunk accumulator.
- **Tier 2 (`go-mysql` Exact Fallback, <0.5% rare/literal modes)**: preserved verbatim for `flashback`, `redo`, `--show-rows`, MariaDB compressed row events, partial JSON updates, and any unrecognized column type or event flag. Unknown wire types never guess; they fall back cleanly to Tier 2.

For local files above the parallel threshold, we added **Stage 0 Transaction-Boundary Map-Reduce**:

```text
  Local Binlog File(s) (read-only 64-bit mmap, buffered fallback on pipes/32-bit)
            │
            ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ Stage 0: 19-byte Header Indexer (~9 GB/s)                           │
  │  • Finds safe transaction-closed cut points (GTID, non-GTID, XA, DDL)│
  │  • Snapshots active (tableID -> tableMapOffset) at each cut point   │
  │  • Streams chunks to workers as soon as each boundary closes        │
  └─────────────────────────────────────────────────────────────────────┘
            │  disjoint [start, end) byte ranges (pipelined)
            ▼
  ┌─────────────────────┐  ┌─────────────────────┐  ┌─────────────────────┐
  │ Worker 0 (lock-free)│  │ Worker 1 (lock-free)│  │ Worker N (lock-free)│
  │ • Hardware CRC32    │  │ • Hardware CRC32    │  │ • Hardware CRC32    │
  │ • Tier 1 wire scan  │  │ • Tier 1 wire scan  │  │ • Tier 1 wire scan  │
  │ • Fused dense arrays│  │ • Fused dense arrays│  │ • Fused dense arrays│
  │ • 256-slot FP cache │  │ • 256-slot FP cache │  │ • 256-slot FP cache │
  └──────────┬──────────┘  └──────────┬──────────┘  └──────────┬──────────┘
             └────────────────────────┼────────────────────────┘
                                      ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ Deterministic Ordered Reduce (internal/analyzer/merge.go)           │
  │  • Prefix-sum TxnKey rebasing -> exact txn-1..N sequence            │
  │  • Earliest (fileIdx, offset) error wins -> exact failure semantics │
  │  • Associative merge of tables, minutes, threads, patterns, alerts  │
  │  • Materialize Top-N strings, GTIDs, and Hot Row keys at Finalize() │
  └─────────────────────────────────────────────────────────────────────┘
```

Every worker is completely lock-free and owns its own memory. Nothing is shared across cores until the ordered Reduce phase at the end.

---

## 4. Six Phases from 18 MB/s to 7 GB/s

We landed the engine in six testable, benchmarked phases, requiring every phase to pass the full test suite, `-race`, `codehealth`, `golangci-lint`, and differential output checks before moving on.

### P0: Stop Fighting the Kernel (`internal/binlog/event_reader.go`, `parser.go`)
- Replaced double `pread` + double heap allocation per event with a 4 MiB buffered sequential reader (`event_reader.go`), preserving exact offset, truncation, and CRC32 error reporting.
- Cached compiled `TABLE_MAP` metadata keyed by `tableID` and verified with `bytes.Equal` on raw body bytes so repeated identical `TABLE_MAP` events reuse column plans with zero allocations.
- Landed `cmd/binlogviz/real_bytes_benchmark_test.go` so every subsequent change was measured on real MySQL bytes.

### P1: Zero-Alloc Analyzer Plumbing (`internal/analyzer/`, `cmd/binlogviz/analyze_parallel.go`)
- Short-circuited `DDLEventFromNormalizedEvent` when `QuerySQL == ""` and cached `ServerVersion -> Dialect` once per `FORMAT_DESCRIPTION_EVENT`, killing millions of `fmt.Sscanf` allocations.
- Rewrote SQL fingerprinting to use a stack-allocated `[4096]byte` scratch buffer and hash-memoized template lookups.
- Switched event dispatch to `*model.NormalizedEvent`, computed `truncateToMinute` once instead of three times, and batched multi-file parallel channel transfers instead of sending one event per channel op.

### P2: Tier 1 Native Wire-Width Row Scanner (`internal/binlog/fast_rows.go`, `fast_events.go`)
- Added a declarative MySQL/MariaDB wire-width table so `analyze` skips `go-mysql`'s `RowsEvent.Decode` entirely on supported tables: it walks packed null bitmaps and column wire widths directly in the raw event slice, counts rows in place, and extracts *only* primary-key bytes on `UPDATE_ROWS`/`DELETE_ROWS`.
- Replaced reflection-based JSON bounds checking with an inline zero-allocation binary JSON offset/depth validator (`fast_rows.go`) that preserves every hostile-binlog bound check (`TestJSONSelfReferenceIsCorrupt`, depth limits, offset monotonicity).
- Replaced double zstd decompression with a pooled single-pass decoder staging inner events before committing them atomically.
- Deferred Hot Rows `id=...` string formatting using compact integer and raw-byte keys.
- Added the differential oracle (`cmd/binlogviz/fast_differential_test.go`) asserting bit-for-bit JSON report parity between Tier 1 and Tier 2 across all 50+ fixtures.

### P3: `mmap`, Lazy Transactions, Intra-File Map-Reduce, and Compact State
- Added 64-bit read-only `mmap` (`mmap_unix.go`, `mmap_other.go`) with seamless fallback to the buffered reader for stdin, pipes, and 32-bit platforms, plus native composite and string PK scanning (0/30 `go-mysql` fallbacks on `hot-rows-full.binlog`).
- Deferred `Transaction` struct and `txn-N` string materialization until a transaction actually enters or survives a Top-N heap, and checked `topN.accepts` before cloning apply-delay table lists.
- Built Stage 0 (`chunk_index.go`), lock-free chunk workers (`analyze_mapreduce.go`), and deterministic ordered Reduce (`merge.go`). Chunks now stream into workers as Stage 0 discovers boundaries rather than waiting for full-file indexing.
- Eliminated the remaining allocation hotspots uncovered by follow-up `pprof` runs: interned `schema.table` handles, zero-alloc byte hot-key comparisons, reused worker event buffers, compact lazy GTID/XID storage, zero-delay counter fast paths (`apply_delay_values.go`), generic non-boxing `topN`, value-typed activity records (`activity_rec.go`), and repeated literal-tuple folding in `VALUES (...),(...)` / `IN (...)` lists (fuzz-tested for 546k executions).

### P4: Predicate Pushdown for Recovery (`internal/binlog/predicate.go`)
- `flashback`, `redo`, and `analyze --show-rows` still need full column values via Tier 2 `go-mysql`, so they cannot skip decoding *matched* rows.
- However, in real production incidents, a DBA usually targets one table or one 10-minute window inside gigabytes of unrelated traffic. Pushing time-window and `tableID` predicates down to raw event headers and `TABLE_MAP` metadata lets BinlogViz skip non-matching `ROWS_EVENT` frames completely before `go-mysql` ever allocates a cell.

### P5: Fused Dense-Array Chunk Worker (`internal/binlog/chunk_fast.go`, `internal/analyzer/fast_chunk*.go`, `fingerprint_token.go`)
After P3, `pprof` showed that SmallTxn was already at ~420 MB/s and BatchDML at ~1.6 GB/s—fast, yet still paying a heavy tax per event to fill intermediate `RawEvent`/`NormalizedEvent` structs, hash `schema.table` strings in maps, and re-tokenize repeated `ROWS_QUERY` SQL templates.

P5 closed that final gap to >100× across every workload:
- **Fused scanning + dense accumulation**: for unfiltered mapped chunks (`chunk_fast.go` + `fast_chunk.go`), the worker reads directly from the `mmap` slice into dense integer-indexed slices—tables indexed by dense `tableIdx`, minutes by dense offset arrays, single-table transaction fast paths without map allocation—exporting into the standard mergeable `ChunkState` only once at the end of the chunk.
- **256-slot direct-mapped exact-bytes fingerprint cache**: identical `ROWS_QUERY` byte slices hit a tiny L1-resident table via exact byte compare before touching the tokenizer.
- **Fast SQL scanner (`fingerprint_token.go`)**: when every query has unique literals (0% raw-SQL cache hit), an ASCII byte classification table + `bytes.IndexByte` quote skipping normalizes literals at gigabytes per second.
- **Clean safety fallback**: whenever a chunk encounters an unsupported event, open group, or filter condition that the fused path does not handle, it falls back deterministically to the standard path with zero behavioral drift.

---

## 5. Measured Results

### In-Process Real-Bytes Benchmarks (ADR-Size Workloads)

Command: `go test -run=^$ -bench='^BenchmarkRealBytes' -benchmem ./cmd/binlogviz` on Apple M4 Pro (12 cores, `darwin/arm64`, Go 1.26.10):

| Workload | Baseline | After P5 | Speedup | Heap Allocs Reduction |
|---|---:|---:|---:|---:|
| **W1** Small-Txn OLTP (50 MB) | 18.7 MB/s | **1,897 MB/s** | **101.5×** | **-99.93%** |
| **W2** Batch-Heavy DML (100 MB) | 47.3 MB/s | **7,099 MB/s** | **150.1×** | **-99.96%** |
| **W3** Wide Schema + JSON (50 MB) | 25.0 MB/s | **4,959 MB/s** | **198.4×** | **-99.95%** |
| **W4** Multi-File (4×25 MB) | 66.7 MB/s | **7,080 MB/s** | **106.1×** | **-99.96%** |

### Stress Test: Unique-Literal SQL (0% Raw-SQL Cache Hit)

To make sure the fingerprint cache was not flattering synthetic repetition, we added `BenchmarkRealBytesUniqueLiterals`, where every `ROWS_QUERY` carries distinct literal values so the exact-bytes cache hit rate is **0%**:

- **BatchDML (unique literals)**: **3,124 MB/s** (**66×** over baseline)
- **WideSchema + JSON (unique literals)**: **1,628 MB/s** (**65×** over baseline)

### End-to-End Compiled CLI Subprocess (Process Startup + Full JSON Output)

Running the real compiled `binlogviz analyze --format json -q` binary end-to-end against larger local files:

| Workload | Input Size | Wall Time | End-to-End Throughput | vs. Baseline |
|---|---:|---:|---:|---:|
| **W1** Small-Txn OLTP | 100 MB | 45.9 ms | **2,180 MB/s** | **116.6×** |
| **W2** Batch-Heavy DML | 200 MB | 51.4 ms | **3,891 MB/s** | **82.3×** |
| **W3** Wide Schema + JSON | 100 MB | 42.3 ms | **2,363 MB/s** | **94.5×** |
| **W4** Multi-File (4×50 MB) | 200 MB | 49.7 ms | **4,025 MB/s** | **60.3×** |

### Recovery Predicate Pushdown (P4)

On the 8 MiB selective-table flashback benchmark (50% of rows belonging to non-matching tables):
- Throughput moved from **51.4 MB/s → 96.5 MB/s** (**1.88×**), with **-53.8% allocs/op** and **-54.3% B/op**.
- Because skipping a non-matching `ROWS_EVENT` costs only a header jump, the speedup scales proportionally with selectivity—in real multi-table binlogs where the target table is 1%–5% of total writes, selective flashback and redo spend almost zero time decoding unrelated rows.

---

## 6. Honest Boundaries & Trade-Offs

Performance numbers are only useful when you also state where they stop applying:

1. **Cold disk and cloud block storage**: 2–7 GB/s assumes files live in the OS page cache or on fast local NVMe. On cold EBS gp3 (125–500 MB/s) or network storage, wall-clock speed is physically capped by storage throughput—though CPU utilization now drops below 10% of a single core instead of pegging your host.
2. **Remote replication streams (`--host`) and stdin pipes**: live server dumps and non-seekable pipes cannot be `mmap`-indexed ahead of time; they stream sequentially through the P0–P2 Tier 1 engine and are bounded by network/pipe speed.
3. **Serial fallback modes**: `--detail-store duckdb`, `--show-rows`, and chunks with unclosed cross-boundary state or local fingerprint/GTID limits fall back to exact serial execution automatically so correctness is never traded away.
4. **Hot Rows above 8,192 unique keys**: exact when unique hot keys ≤ 8,192; above the Space-Saving capacity, merging worker summaries preserves the standard Space-Saving error bound (`ε = 1/k`), matching the bounded-memory design already documented for single-stream runs.

---

## 7. Proving Zero Regression

A 100× rewrite is worthless if a single transaction count, GTID, DDL timestamp, or hostile-input error drifts. Every phase had to pass four verification layers:

1. **Differential Oracle (`cmd/binlogviz/fast_differential_test.go`, `internal/binlog/fast_oracle_test.go`)**: runs both Tier 1 / Map-Reduce and Tier 2 legacy paths across all MySQL 5.7, 8.0, 8.4, 9.7, MariaDB 10.11, 11.8, zstd payload, and hostile JSON/corrupt fixtures and asserts **byte-for-byte identical JSON reports**.
2. **Worker-Count & Race Testing**: `analyze_mapreduce_test.go` verifies identical outputs across 1, 2, 4, and 8 workers with tiny forced chunk boundaries; `go test -race -count=1` passes across all packages with 0 races.
3. **Fuzzing & Static Gates**: 546k+ fuzz executions on the SQL literal-tuple folder, `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build ./...`, `golangci-lint`, and `codehealth` (0 deadcode, file-size and complexity ratchets enforced).
4. **54-Case Real-Binlog CLI End-to-End Matrix**: drove the compiled binary across all six analyze formats (`text`, `json`, `markdown`, `html`, `csv`, `tsv`), all MySQL/MariaDB server versions, `--from-dir`/`--prefix`, filters, `--show-rows`, `--include-gtids`, `--thread-id`, `--schema-file` on MINIMAL, `--detail-store duckdb`, stdin pipes, corrupt-file exit 5, `flashback` (SQL, `--plan`, `--where`, pushdown, DDL/MINIMAL refusals exit 6), `redo` (SQL, pushdown, `--output-dir` split), `snapshot`, `compare`, `trend`, and `workflow`.

---

## 8. Five Lessons We Will Carry Forward

1. **Benchmark real bytes on day zero.** A mock parser benchmark can look fast for months while hiding 30× allocation amplification right in front of you.
2. **Compute the hardware roofline before choosing an architecture.** Measuring `read(2)`, `mmap`, and hardware CRC32 took ten minutes and saved us from an unnecessary CGO/Rust detour.
3. **Never pay to decode or format what Top-N will throw away.** Eliminating eager `[][]any` decoding and 99.95%-discarded string formatting delivered more gain than any micro-optimization.
4. **Use a two-tier split instead of a total rewrite.** Keeping `go-mysql` as an explicit Tier 2 fallback let Tier 1 stay small, auditable, and fast without sacrificing a decade of MySQL edge-case handling.
5. **Pair every fast path with a differential oracle.** Byte-for-byte comparison against the reference engine turned aggressive optimizations—including fused dense arrays and parallel Map-Reduce—from risky bets into routine, verifiable engineering.
