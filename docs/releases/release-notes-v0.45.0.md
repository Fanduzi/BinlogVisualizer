# BinlogViz v0.45.0 Release Notes

Release date: 2026-12-09

## Install or upgrade

```bash
brew upgrade --cask binlogviz          # macOS
# Linux: rerun install.sh, which resolves the latest release
```

Additive feature and compatibility release: no CLI flag, exit code, or report layout changed; `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.

## Highlights

- **Atomic flashback apply on MariaDB 10.11 and 11.8 (ADR 0034).** `binlogviz flashback` now detects MariaDB binlogs automatically and emits a MariaDB-compatible atomic apply wrapper using standard `GET DIAGNOSTICS` and per-statement `@@error_count` checks (avoiding MySQL-only `GET STACKED DIAGNOSTICS`). Every ADR 0014 safety guarantee holds on MariaDB—clean round-trip, `--conflict guard` row skipping, statement failure and `--force` rollback, pre-`XA START` failure staying poisoned, truncated-file implicit stop (`ERROR 1399`), generated-column guard mismatch leaving a read-only session (`ERROR 1231`), and bidirectional cross-flavor `ERROR 1231` rejection with zero rows changed. MySQL generated scripts remain byte-for-byte unchanged, and the retired `mariadb_apply_unsupported` warning is no longer emitted.
- **4.5×–5.1× faster filtered `binlogviz analyze` on the fused dense-array engine.** Time-window (`--start`/`--end`), schema/table (`--include-schema`/`--exclude-schema`/`--include-table`/`--exclude-table`), and DML (`--dml`) filters now run on the P5 fused chunk worker with chunk-local replay for partial-window boundary groups while keeping CRC32 and hostile-JSON validation on excluded rows. On Apple M4 Pro real-bytes benchmarks, filtered throughput moves from **800–1,336 MB/s** to **4.09–6.06 GB/s** (**4.53×–5.10×**) with **73%–88%** fewer heap allocations and byte-for-byte parity across 1/2/4/8 workers.
- **Live MySQL 8.4 LTS and MariaDB 10.11/11.8 CI e2e coverage.** CI now enforces pinned `mysql:8.4.13` flashback round-trip + guard SQL integration tests and pinned `mariadb:10.11.20` + `mariadb:11.8.10` atomic flashback apply matrices on every PR and release, failing on any skip or missing pass.
- **Tighter performance regression ratchets and refreshed bilingual docs.** Tightened the 100 MiB analyze baseline ceiling (`1,800 B/event`, `10 µs/event`), added a dedicated fused Map-Reduce allocation ceiling (`TestFusedAnalyzeAllocationCeiling`), and refreshed bilingual `analyze-behavior`, `limitations`, and `architecture` reference pages.

## Fixes

- **Hardened CI and release workflows on Node 24 Actions.** Upgraded all seven GitHub Actions across `ci.yml`, `lint.yml`, `release.yml`, and `difftest-nightly.yml` to Node 24 majors, added three-attempt `go mod download` retries, moved retried Go tarball + SHA256 downloads to the Ubuntu host runner, and mounted the runner's `GOMODCACHE` read-write into manylinux2014 builds.
- **Enabled MySQL 8.4 in `BINARY` and `PAD_CHAR_TO_FULL_LENGTH` live flashback tests.** Updated both test version gates to run live against MySQL 8.4 in addition to MySQL 8.0 and 5.7.
- **Reduced `internal/guard/script.go` complexity and recorded codehealth paydown.** Split script copying and verification helpers into dedicated files (`internal/guard/copy.go`, `internal/guard/verify.go`) and removed the oversized-file baseline entry.

## Compatibility

- `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.
- No CLI flag, exit code, section name, or output layout changed; MySQL flashback SQL output is byte-for-byte identical to v0.44.0.
- MariaDB flashback scripts now apply natively, so `flashback --plan` no longer emits the `mariadb_apply_unsupported` warning code.

## Known issues / out of scope

- Live flashback apply round-trip CI covers MySQL 8.0, MySQL 8.4 LTS, and MariaDB 10.11 / 11.8; live apply round-trip on MySQL 9.x remains out of scope (offline version-matrix decode and generation are covered).
- MariaDB 11.8 omits generated columns from row images even under `binlog_row_image=FULL`, so whole-file flashback on tables with generated columns is refused (exit 6); target unaffected tables with `--include-table`.
- Multi-GB/s throughput assumes warm OS page cache or fast local NVMe; cold cloud block storage and remote replication streams (`--host`) remain I/O- or network-bound.

## Tests and CI

- Live MariaDB matrix (`cmd/binlogviz/flashback_mariadb_e2e_test.go`, locked by `TestReleaseMariaDBCIJobCannotBeSilenced`) runs all 7 top-level tests / 24 subtests with zero skips on both `mariadb:10.11.20` and `mariadb:11.8.10`, plus cross-flavor rejection on MySQL 8.4.
- Live MySQL 8.4 LTS matrix (`flashback-e2e-mysql84`, locked by `cmd/binlogviz/release_mysql84_ci_test.go`) runs all 24 cmd/binlogviz server tests and 3 `internal/guard` `OnServer` tests with zero skips on `mysql:8.4.13`.
- Filtered fused fast-path tests prove byte-for-byte parity with serial execution at 1/2/4/8 workers, exact exit-2 empty-window errors, and corrupt CRC/JSON detection on excluded rows.
- Full `go test -count=1 ./...`, `go vet ./...`, `go test -race -count=1 ./...`, `make codehealth`, `make lint`, `goreleaser check`, `make release-check-test`, packaged archive smoke test, and a full `release.yml` four-platform dry run all passed before tagging.

## Verification

The tagged commit's parent (`276236f`) carries the merged pull requests (#525, #526, #527, and #528), and `main` passed `ci`, `lint`, `Cloudflare Pages`, Tip QA, and the `release.yml` dry run (`verify`, `vet and race`, `darwin verify`, `flashback e2e`, `flashback e2e (MySQL 8.4)`, `MariaDB flashback e2e`, `MySQL 5.7 compatibility`, `flashback difftest`, `codehealth`, `golangci-lint`, `release-prep self-test`, `landing overflow`, `validate-homebrew`, and all four platform archive builds).
