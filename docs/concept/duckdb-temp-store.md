# DuckDB Temp Store (Removed)

> **Status: Removed.** The legacy DuckDB temporary detail store (`--detail-store duckdb` and the `github.com/marcboeker/go-duckdb` CGO dependency) has been removed. BinlogViz now builds and ships as a pure-Go (`CGO_ENABLED=0`) binary using the default bounded streaming and unlinked temp-file spill engine.

## Migration

- Omit `--detail-store` (recommended).
- `--detail-store none` remains accepted as a transition no-op so existing scripts that pinned the v0.19.0+ default keep working.
- `--detail-store duckdb` exits with code `3` (`usage`) and an actionable migration message pointing to the default bounded streaming and spill engine.

## Why It Was Removed

Starting in v0.19.0, the default analyze path switched to bounded streaming aggregation (`ReportAggregator`) plus unlinked temp-file spilling for wide `(table, minute)` activity series (ADR 0019) and apply-delay percentiles without opening DuckDB.

Keeping `go-duckdb` only for the unused opt-in backend forced CGO toolchains, C++ runtime linking, `manylinux2014` Linux release containers, and `distroless/cc` images for every build. Removing DuckDB eliminates CGO across the entire repository, produces static Linux binaries (`CGO_ENABLED=0`), and moves the container runtime to `gcr.io/distroless/static-debian12:nonroot`.

## Current Architecture

For the active pure-Go streaming, parallel Map-Reduce, and temp-file spill model, see [Product Architecture](architecture.md) and [ADR 0019](../adr/0019-activity-series-spill.md).
