# BinlogViz v0.46.0 Release Notes

Release date: 2026-12-09

## Install or upgrade

```bash
brew upgrade --cask binlogviz          # macOS
# Linux: rerun install.sh, which resolves the latest release
```

Additive feature, performance, and compatibility release: no existing CLI flag, exit code, or output layout changed; `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.

## Highlights

- **Strict TLS verification and mTLS for remote `--host` binlog reads.** `analyze`, `flashback`, and `redo` now support `--ssl-mode verify_ca` (CA chain verification) and `--ssl-mode verify_identity` (CA chain + hostname/SAN verification), along with `--ssl-ca`, `--ssl-cert`, and `--ssl-key` for custom root CAs and `REQUIRE X509` client-certificate authentication. TLS handshake and certificate failures classify consistently as `input`/`tls` (exit 4) and are never downgraded by `preferred`.
- **7.25× faster zstd-compressed transactions (`binlog_transaction_compression=ON`) on the fused parallel engine.** Stage 0 transaction-boundary indexing and the P5 fused chunk worker now scan `TRANSACTION_PAYLOAD_EVENT` frames directly with pooled single-pass zstd decompression, outer CRC32 verification, and atomic fallback on corrupt payloads. On Apple M4 Pro real-bytes benchmarks, compressed wire throughput rises from **80.75 MB/s** to **585.38 MB/s** (**7.25×**) with **98.5%** fewer allocated bytes and **98.0%** fewer allocations across unfiltered and filtered runs.
- **3.8×–4.9× faster `--include-gtids`/`--exclude-gtids` and `--thread-id` analysis on the fused engine.** Both MySQL (`UUID:GNO`) and MariaDB (`domain-server-seq`) GTID selectors and `--thread-id` now execute inside the fused dense-array chunk worker alongside time-window, schema/table, and `--dml` filters, keeping `matched_gtid_set`, the 100,000-interval exit-10 ceiling, and CRC32/hostile-JSON checks on excluded rows intact. On Apple M4 Pro, GTID filtering moves from **713.7 → 3,528.1 MB/s** (**4.94×**, allocs **-99.3%**) and `--thread-id` moves from **914.1 → 3,458.1 MB/s** (**3.78×**, allocs **-95.0%**).
- **Live MySQL 9.7.4 e2e, MariaDB 11.8 differential testing, and remote MariaDB / TLS CI coverage.** CI now enforces pinned `mysql:9.7.4` flashback round-trip + guard SQL tests, pinned `mariadb:11.8.10` expression and flashback differential tests, live MySQL 8.4 `verify_ca`/`verify_identity`/`REQUIRE X509` TLS tests, and live MariaDB 10.11 & 11.8 remote `--host` / `--start-gtid` dump tests on every PR and release.

## Fixes

- **Fixed generated-column `DECIMAL` verification on MySQL 9.3+.** Live MySQL 9.7.4 testing caught a MySQL 9.3+ behavior change where generated `DECIMAL` arithmetic rounds intermediate results before reuse; `internal/mysqlexpr` and `internal/flashback` now select the `DECIMAL` rounding dialect from the binlog's source server version while keeping MySQL 8.0 and 8.4 checks unchanged.
- **Cleared all remaining oversized production files from the codehealth baseline.** Split the remaining 10 oversized production files across `internal/report`, `internal/compare`, `internal/trend`, `internal/analyzer`, `internal/detailstore`, and `internal/mysqlexpr` below the 800-line ceiling (`"files": {}`), updated module READMEs and bilingual `analyze-behavior` docs, and refreshed the version-free landing page for MariaDB atomic flashback apply and filtered parallel analysis.

## Compatibility

- `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.
- New remote flags (`--ssl-ca`, `--ssl-cert`, `--ssl-key`) and `--ssl-mode` values (`verify_ca`, `verify_identity`) are purely additive; existing `disabled`, `preferred`, and `required` behavior is unchanged.
- No existing CLI flag, exit code, section name, or output layout changed; all fused GTID, `--thread-id`, and zstd runs produce byte-for-byte identical JSON reports to serial execution across 1/2/4/8 workers.

## Known issues / out of scope

- Multi-GB/s throughput assumes warm OS page cache or fast local NVMe; cold cloud block storage and remote `--host` streams remain I/O- or network-bound.
- `--start-position`/`--stop-position`, `--show-rows`, `--detail-store duckdb`, stdin pipes, and remote streams continue to use the exact streaming path.

## Tests and CI

- Live MySQL 9.7.4 (`flashback-e2e-mysql9`), MySQL 8.4.13 (`flashback-e2e-mysql84` including `TestRemoteTLSMutualAuthMySQL84`), MySQL 8.0, MySQL 5.7.44, and MariaDB 10.11.20 / 11.8.10 (`flashback-e2e-mariadb` including `TestMariaDBRemoteDump`) all run with zero-skip enforcement locked by CI guard tests.
- Differential testing (`flashback-difftest` and `difftest-nightly.yml`) runs live on pinned MySQL 8.0.46, MySQL 8.4.13, and MariaDB 11.8.10.
- Full `go test -count=1 ./...`, `go vet ./...`, `go test -race -count=1 ./...`, `make codehealth` (zero oversized production files, zero deadcode), `make lint`, `goreleaser check`, `make release-check-test`, packaged archive smoke test, Tip QA, and a full `release.yml` four-platform dry run all passed before tagging.

## Verification

The tagged commit's parent (`c60b211`) carries the merged pull requests (#534, #535, #536, #537, #541, #542, #543, and #545), and `main` passed `ci`, `lint`, `Cloudflare Pages`, Tip QA, and the `release.yml` dry run (`#48266107770`: `verify`, `vet and race`, `darwin verify`, `flashback e2e`, `flashback e2e (MySQL 8.4)`, `flashback e2e (MySQL 9)`, `MariaDB flashback e2e`, `MySQL 5.7 compatibility`, `flashback difftest`, `codehealth`, `golangci-lint`, `release-prep self-test`, `landing overflow`, `validate-homebrew`, and all four platform archive builds).
