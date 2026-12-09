# BinlogViz v0.47.0 Release Notes

Release date: 2026-12-10

## Install or upgrade

```bash
brew upgrade --cask binlogviz          # macOS
# Linux: rerun install.sh, which resolves the latest release
```

Additive feature, performance, and CI reliability release: no existing CLI flag, exit code, or output layout changed; `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.

## Highlights

- **16.8× faster `--start-position` / `--stop-position` analysis on the fused parallel engine.** Local single-file position windows now execute inside the P5 fused Map-Reduce chunk workers instead of falling back to single-threaded streaming, closing the last local selector fallback. Fused workers verify CRCs, track exact frame boundaries across regular events and zstd-compressed `TRANSACTION_PAYLOAD_EVENT` wrappers, compose with time, schema/table, `--dml`, GTID, and `--thread-id` filters, and replay only chunks containing a transaction straddling a position boundary. On Apple M4 Pro real-bytes benchmarks, `PositionWindow` moves from **362.22 MB/s** to **6,077.57 MB/s** (**16.8×**), with **99.3%** fewer allocated bytes and **98.8%** fewer allocations.
- **Explicit MySQL client option file support (`--defaults-file` and `--defaults-group-suffix`) for remote binlog reads.** `analyze`, `flashback`, and `redo` can now load `host`, `port`, `user`, `password`, `ssl-mode`, `ssl-ca`, `ssl-cert`, and `ssl-key` from an explicit `0600` `.my.cnf` file (`[client]` and `[binlogviz]` plus optional group suffixes). Loading is strictly opt-in (`~/.my.cnf` is never read implicitly), rejects `!include` / `!includedir` directives and unknown `[binlogviz]` keys loudly, follows `CLI flag > --defaults-file > BINLOGVIZ_MYSQL_PASSWORD > defaults` precedence, never leaks secrets in errors, and is verified live against MySQL 8.4 `REQUIRE X509` mutual TLS.
- **Nightly Go fuzzing CI with an AST/YAML coverage contract.** Added `.github/workflows/fuzz-nightly.yml` running all seven repository Go fuzz targets nightly and on `workflow_dispatch` (with crasher artifact uploads on failure), backed by `TestFuzzNightlyWorkflowCoversEveryFuzzTarget` so newly added fuzz targets cannot drift out of nightly coverage.

## Fixes

- **Serialized live differential test packages against shared DB services.** Added `-p 1` to all six differential `go test` invocations across `ci.yml` and `difftest-nightly.yml` (locked by `release_gate_ci_test.go`) and switched MariaDB's conflict-refusal GTID capture to session-local `@@last_gtid`, eliminating cross-package concurrency races on shared MySQL / MariaDB containers.
- **Stabilized the alternating-minute spill RSS check and refreshed operator docs.** Streamed `TestAlternatingMinuteSpillStaysBounded` directly into `Consume` without pre-allocating a ~100 MB event slice (cutting child pre-GC heap peaks from 520 MB to 225 MB on Linux arm64 while keeping all heap, RSS, spill, and JSON parity assertions unchanged). Updated bilingual `limitations`, `analyze-behavior`, `production-readiness`, and the version-free landing page to reflect current behavior.

## Compatibility

- `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.
- `--defaults-file` and `--defaults-group-suffix` are purely additive and opt-in; existing invocations without `--defaults-file` preserve identical behavior.
- Fused `--start-position` / `--stop-position` runs produce byte-for-byte identical JSON/text reports, raw-event counts, `FormatObserver` state, and boundary/corruption errors to serial execution across 1/2/4/8 workers.

## Known issues / out of scope

- Multi-GB/s throughput assumes warm OS page cache or fast local NVMe; cold cloud block storage and remote `--host` streams remain I/O- or network-bound.
- `--show-rows`, `--detail-store duckdb`, stdin pipes, and remote `--host` streams continue to use the exact streaming path.

## Tests and CI

- Live MySQL 8.4.13 (`TestRemoteTLSMutualAuthMySQL84/defaults_file_require_x509`), MySQL 9.7.4, MySQL 8.0, MySQL 5.7.44, and MariaDB 10.11.20 / 11.8.10 e2e and differential suites all run with zero-skip enforcement in CI.
- Live `fuzz-nightly.yml` dispatch (`#48329368113`) passed all 7 Go fuzz targets on Ubuntu in 2m43s.
- Full `go test -count=1 ./...`, `go vet ./...`, `go test -race -count=1 ./...`, `make codehealth`, `make lint`, `goreleaser check`, `make release-check-test`, packaged archive smoke test, and Tip QA all passed on `5108c40`.

## Verification

The tagged commit's parent (`5108c40`) carries the merged pull requests (#550, #551, #552, #554, #557, and #558), and `main` passed `ci`, `lint`, `Cloudflare Pages`, live `fuzz-nightly.yml`, and Tip QA (`verify`, `vet and race`, `darwin verify`, `flashback e2e`, `flashback e2e (MySQL 8.4)`, `flashback e2e (MySQL 9)`, `MariaDB flashback e2e`, `MySQL 5.7 compatibility`, `flashback difftest`, `codehealth`, `golangci-lint`, `release-prep self-test`, and `landing overflow`).
