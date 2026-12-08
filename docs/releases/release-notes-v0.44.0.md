# BinlogViz v0.44.0 Release Notes

Release date: 2026-12-08

## Install or upgrade

```bash
brew upgrade --cask binlogviz          # macOS
# Linux: rerun install.sh, which resolves the latest release
```

Drop-in performance and reliability release: no CLI flag, exit code, or output layout changed; `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.

## Highlights

- **100× faster `binlogviz analyze` with a two-tier hybrid parallel engine (ADR 0033).** Local ROW binlog files are now indexed along transaction boundaries, read through 64-bit read-only `mmap` (with automatic 4 MiB buffered fallback for pipes, stdin, and 32-bit targets), verified with hardware CRC32, and scanned across CPU cores via a fused native wire-width scanner and dense-array accumulator with deterministic ordered reduction. On real MySQL 8.0/8.4 binlogs (Apple M4 Pro, 12 cores), in-process analysis throughput moves from **18.7–66.7 MB/s** to **1.90–7.10 GB/s** (**101×–198×** faster across small-transaction OLTP, batch DML, wide-schema JSON, and multi-file workloads) while cutting heap allocations by **99.93%–99.96%**—with `go-mysql` retained as the exact fallback for rare wire types and literal capture modes.
- **Zero-allocation safety checks and faster SQL fingerprinting.** Binary JSON bounds and nesting-depth validation now run inline without reflection, zstd-compressed `TRANSACTION_PAYLOAD_EVENT` frames decompress in a single pooled pass without losing atomicity, `TABLE_MAP` column plans are cached by raw bytes, and SQL fingerprinting combines a 256-slot exact-bytes cache with a fast ASCII/quote-skipping scanner and repeated literal-tuple folding.
- **Predicate pushdown for `flashback`, `redo`, and `analyze --show-rows`.** Time-window and table filters now evaluate against raw event headers and `TABLE_MAP` metadata before invoking row decoding, skipping unrelated tables cleanly (1.88× faster with 53.8% fewer allocations at 50% selectivity, scaling proportionally on selective single-table recovery).
- **Engineering writeup included in the repository.** The profiling methodology, hardware roofline, architecture, trade-offs, and verification lessons are documented in [From 18 MB/s to 7 GB/s: How We Made MySQL ROW Binlog Analysis 100× Faster in Pure Go](../blog/100x-mysql-binlog-analyze-engine.md) ([中文版](../blog/100x-mysql-binlog-analyze-engine.zh-CN.md)).

## Fixes

- **Eliminated concurrent map race on `--schema-file` parallel runs.** Schema definition key caches are now scoped per parse run and `schemacatalog.Catalog` access is mutex-guarded.
- **Hardened HTML reports and fixed `--tz` handling in `compare` and `trend`.** ECharts tooltips now escape table names safely, numeric table columns sort by raw values rather than concatenated display text, `localStorage` access is guarded, `trend` light-theme legends render cleanly, `--tz` propagates to `compare` and `trend` text output, and comparability evidence records DML and `thread_ids` filters.
- **Hardened release builds and decoupled internal packages.** Linux release builds now verify the downloaded Go tarball SHA256 before extraction, `internal/analyzer` no longer imports SQL planners directly, and dead production functions were removed down to zero.

## Compatibility

- `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.
- No CLI flag, exit code, section name, JSON key, or text/Markdown/HTML/CSV/TSV layout changed.
- `binlogviz analyze` produces byte-for-byte identical JSON reports between the native fast path and the fallback path across the MySQL 5.7/8.0/8.4/9.7, MariaDB 10.11/11.8, zstd, and hostile fixture suite.

## Known issues / out of scope

- Multi-GB/s throughput assumes warm OS page cache or fast local NVMe; on cold cloud block storage (e.g. EBS gp3) or remote replication streams (`--host`), wall time is bounded by I/O or network bandwidth while CPU usage stays low.
- `--detail-store duckdb`, `--show-rows`, stdin pipes, remote streams, and chunks with unclosed cross-boundary groups fall back automatically to exact serial execution.
- Hot Rows remains exact up to 8,192 unique primary keys; above that cap, parallel Space-Saving merge preserves the standard `ε = 1/k` bounded-memory error bound.

## Tests and CI

- Differential oracle (`TestFastDifferentialOracle` and `internal/binlog/fast_oracle_test.go`) proves byte-for-byte JSON parity across 50+ MySQL 5.7/8.0/8.4/9.7, MariaDB 10.11/11.8, zstd, and hostile fixtures, plus worker-count equivalence (`1/2/4/8` workers) and 546k+ fuzz executions on literal-tuple folding.
- Predicate pushdown regressions (`cmd/binlogviz/predicate_pushdown_test.go`) verify SQL, JSON, DDL/MINIMAL refusals, and case-folded conflict parity for `flashback`, `redo`, and `analyze --show-rows`.
- Full `go test ./...`, `go vet ./...`, `go test -race ./...`, `make codehealth` (0 deadcode), `make lint`, `goreleaser check`, packaged archive smoke test, and a 54-case real-binlog CLI end-to-end matrix all passed, along with a full `release.yml` four-platform dry run before tagging.

## Verification

The tagged commit's parent carries the merged pull requests (#510 and #517), and `main` passed `ci`, `lint`, `Cloudflare Pages`, and the `release.yml` dry run (`verify`, `vet and race`, `darwin verify`, `flashback e2e`, `flashback difftest`, `MySQL 5.7 compatibility`, `codehealth`, `golangci-lint`, `release-prep self-test`, `landing overflow`, `validate-homebrew`, and all four platform archive builds).
