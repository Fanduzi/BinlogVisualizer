# Product Architecture

BinlogViz reads MySQL ROW binlog input from local files, a stdin pipe, or a live server, and turns it into analysis reports, comparisons, and recovery SQL. The engine is two-tier: a native fast path carries ordinary `analyze` runs, and the exact `go-mysql` decoder handles literal capture modes and rare wire types. Local files above the parallel threshold are analyzed with a transaction-boundary Map-Reduce, so one input is read once and the final report is assembled after parsing.

## High-Level Flow

```text
binlog input -> transaction-boundary index -> chunk workers -> ordered reduce -> renderer -> output
```

For inputs that cannot be indexed ahead of time, the same pipeline runs as a single streaming pass:

```text
binlog input -> parser -> normalize -> analyzer -> finalize -> renderer -> output
```

At the command level, `binlogviz analyze` resolves input paths, validates them, builds analyzer options, then runs the parse-to-report pipeline.

## Two-Tier Hybrid Engine

The engine's design contract is [ADR 0033](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/adr/0033-high-throughput-analyze-engine.md).

- **Tier 1** carries the ordinary `analyze` path, roughly 99.5% of bytes. It reads 19-byte event headers and row images directly from the wire without building `[][]any` cells, validates binary JSON offsets and nesting depth inline with no allocation or reflection, extracts only primary-key bytes for UPDATE and DELETE images, and decompresses a `TRANSACTION_PAYLOAD_EVENT` once with a pooled zstd decoder, committing the inner events only after the whole payload validates. Its fused chunk worker accumulates into dense arrays indexed by dense table and minute IDs instead of hashing strings per event.
- **Tier 2** is `go-mysql`'s exact decoder, kept for `flashback`, `redo`, `--show-rows`, MariaDB compressed row events, partial JSON updates, and any unrecognized column type or event flag. A declarative wire-width table keyed by column type decides the tier; an unknown type falls back instead of guessing.

For local regular files of at least 2 MiB (excluding stdin, `--show-rows`, and `--detail-store duckdb`), `internal/binlog` maps the file read-only and Stage 0 walks its event headers to find transaction-closed cut points, valid for GTID and non-GTID streams and respecting XA and DDL boundaries. Each cut point snapshots the active `tableID -> TABLE_MAP` references, and chunks stream to workers as soon as they close. Workers own their memory, verify hardware CRC32, and share nothing until the Reduce.

The ordered Reduce keeps the parallel result identical to a single-stream run:

- transaction keys are rebased with per-chunk prefix sums, so numbering stays `txn-1..N`
- the error at the smallest `(file, offset)` wins, matching where a serial read would fail
- table, minute, thread, fingerprint, pattern, DDL, apply-delay, and alert state merge associatively, and human-readable strings are materialized at `Finalize()` only for retained Top-N items
- Hot Rows is exact up to its 8192-key capacity; past that the merge keeps the standard Space-Saving error bound

Guardrails keep correctness ahead of speed. A chunk that ends inside an open group, a merge that needs serial state, or a selector that needs global ordering replays the run through the streaming path. Pipes, remote streams, and files below the threshold never take the parallel path.

### Predicate pushdown

Recovery commands still need exact column literals, so `flashback`, `redo`, and `analyze --show-rows` decode matched rows through Tier 2. The schema and table filters are pushed into row capture: an excluded table's `TABLE_MAP` compiles to a skip plan, and its `ROWS_EVENT` frames are dropped before `go-mysql` allocates a cell. Time windows narrow the input earlier, where file probes outside `--start`/`--end` are skipped and each remaining event is checked against the window before it reaches the planner. In a selective single-table recovery, skipping an unrelated `ROWS_EVENT` costs only a header jump.

## Pipeline Stages

### 1. Parser

The parser reads one or more local binlog files and emits raw binlog events through callbacks. It can run in explicit file mode or in discovery mode, where the command first resolves an ordered file list from `--from-dir` and `--prefix`.

This stage is responsible for reading the binlog stream, not for building the final operator report.

### 2. Normalize

Raw parser events are converted into a stable internal event shape before analysis. This keeps the analyzer insulated from parser-specific details and gives the rest of the pipeline a consistent event contract.

### 3. Analyzer

The analyzer consumes normalized events as they arrive. It reconstructs transactions, updates workload summaries, tracks table and minute-level activity, and prepares alert inputs such as large transactions and optional write spikes.

This is still part of the streaming path: events are consumed incrementally instead of collecting the full input in memory first.

### 4. Finalize

After parsing finishes, the command switches from event ingestion to result assembly. This is where BinlogViz completes analysis output that depends on the full input window, including top-N style report sections and other finalize-time aggregation work.

The command prints a finalizing status message before this step so operators can distinguish parsing progress from result assembly work.

### 5. Render

Once `Finalize()` returns the assembled analysis result, the renderer writes either text or JSON output to standard output. Rendering is intentionally separated from parsing and analysis so user-facing presentation stays clean and predictable.

## Streaming Command Path

The command path is intentionally streaming:

1. Resolve input files.
2. Validate files exist.
3. Create an optional detail store (default: none, skipped in default mode).
4. Parse events.
5. Normalize each event immediately.
6. Forward each normalized event directly to `analyzer.Consume`.
7. Call `Finalize()` once parsing is complete.
8. Render the final report to `stdout`.

This design lets BinlogViz handle ordered binlog ranges without first building a large in-memory event buffer. Local regular files of at least 2 MiB with the plain analyze options take the parallel path above instead, and both paths end in the same `Finalize()` and render steps.

## Aggregate Progress Behavior

When the parser supports progress callbacks, BinlogViz renders aggregate parsing progress to `stderr`. Progress is based on the total size of all ordered input files rather than on a per-file spinner, so operators get one overall view of parse advancement across the full input set.

After parsing completes, BinlogViz marks parsing as finished and prints `Finalizing analysis...` on `stderr` before calling `Finalize()`.

## Why Progress and Discovery Output Use stderr

BinlogViz keeps report data on `stdout` and human-oriented status output on `stderr`.

That split matters for operators who want to pipe or redirect the report:

- Text report on `stdout` can be redirected to a file.
- JSON report on `stdout` stays machine-consumable.
- Progress updates on `stderr` do not corrupt text or JSON output.
- Discovery-mode resolved file listings on `stderr` document what was analyzed without polluting the report stream.

In discovery mode, the command prints the resolved ordered binlog file list to `stderr` before analysis starts.

## DuckDB in the Pipeline

The default and recommended analyze path is `--detail-store none`, which produces the user-facing JSON/HTML/text reports without creating a DuckDB temporary store. `--detail-store duckdb` is retained as an experimental/debug compatibility backend for development comparisons and future detail-query features; current user-facing reports do not require it.

When `--detail-store duckdb` is used, `binlogviz analyze` creates one command-owned temporary DuckDB store for the run, passes it into the analyzer, and cleans it up when the command exits.

For lifecycle details, operational implications, and what users may notice during large analyses, see [DuckDB Temp Store](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/concept/duckdb-temp-store.md).

## Modules

The Cobra command layer streams normalized binlog events into the analyzer, then delegates stable machine and human presentation to report, compare, and trend modules.

| Module | Responsibility | Documentation |
|--------|----------------|---------------|
| `cmd/binlogviz` | CLI commands and end-to-end orchestration | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/cmd/binlogviz/README.md) |
| `internal/binlog` | Binlog parsing, probing, and normalization | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/binlog/README.md) |
| `internal/remote` | Replication-protocol client for remote binlog input (pseudo-replica dump) | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/remote/README.md) |
| `internal/analyzer` | Streaming aggregation and diagnostics | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/analyzer/README.md) |
| `internal/mysqlexpr` | Generated-column expression checker and CREATE/ALTER column parser | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/mysqlexpr/README.md) |
| `internal/schemacatalog` | Which table definition flashback uses for a binlog `db.table` | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/schemacatalog/README.md) |
| `internal/model` | Shared analysis and evidence types | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/model/README.md) |
| `internal/report` | Analyze text, JSON, Markdown, and HTML renderers | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/report/README.md) |
| `internal/i18n` | Embedded English and Simplified Chinese presentation messages | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/i18n/README.md) |
| `internal/compare` | Two-report comparison and rendering | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/compare/README.md) |
| `internal/trend` | Ordered multi-snapshot trend analysis and rendering | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/trend/README.md) |
| `internal/snapshot` | Named analyze snapshot persistence | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/snapshot/README.md) |
| `internal/workflow` | Multi-step investigation plans and manifests | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/workflow/README.md) |
| `internal/jsonout` | Versioned JSON writer: `schema_version` first on every JSON output without its own key (ADR 0010) | [ADR 0010](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/adr/0010-every-json-output-is-versioned.md) |
| `internal/splitout` | Staged split-SQL output directories and the `MANIFEST` publish (ADR 0025) | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/splitout/README.md) |
