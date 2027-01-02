# DuckDB Temp Store (Removed)

> **Status: Removed completely for v1.0.** The legacy DuckDB temporary detail store (`github.com/marcboeker/go-duckdb` CGO dependency) and the `--detail-store` CLI flag have been completely removed. BinlogViz now builds and ships as a pure-Go (`CGO_ENABLED=0`) binary using the default bounded streaming and unlinked temp-file spill engine.

## Migration

- Remove `--detail-store` from any existing scripts or command invocations.
- Passing `--detail-store` with any value (including `none` or `duckdb`) is no longer accepted and exits with code `3` (`usage`, `unknown flag: --detail-store`).

## Why It Was Removed

Starting in v0.19.0, the default analyze path switched to bounded streaming aggregation (`ReportAggregator`) plus unlinked temp-file spilling for wide `(table, minute)` activity series (ADR 0019) and apply-delay percentiles without opening DuckDB.

Keeping `go-duckdb` only for the unused opt-in backend forced CGO toolchains, C++ runtime linking, `manylinux2014` Linux release containers, and `distroless/cc` images for every build. Removing DuckDB eliminates CGO across the entire repository, produces static Linux binaries (`CGO_ENABLED=0`), and moves the container runtime to `gcr.io/distroless/static-debian12:nonroot`.

## Current Architecture

For the active pure-Go streaming, parallel Map-Reduce, and temp-file spill model, see [Product Architecture](architecture.md) and [ADR 0019](../adr/0019-activity-series-spill.md).
