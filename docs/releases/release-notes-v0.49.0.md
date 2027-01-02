# BinlogViz v0.49.0 Release Notes

Release date: 2027-01-02

## Install or upgrade

```bash
brew upgrade --cask binlogviz          # macOS
# Linux: rerun install.sh, which resolves the latest release
# Container (linux/amd64, linux/arm64):
docker run --rm --read-only ghcr.io/fanduzi/binlogviz:v0.49.0 --version
```

Pre-1.0 minor release with pure-Go (`CGO_ENABLED=0`) static builds and `distroless/static` container packaging, GA graduation for `flashback` and `redo` (with new `redo --plan` at `plan_version: 1` and `COMPATIBILITY.md`), workflow Map-Reduce and HTML/Markdown Statement Fingerprints, transparent `.gz`/`.zst` binlog reading and encrypted binlog detection, and two pre-1.0 breaking cleanups: legacy `--detail-store duckdb` is removed (`--detail-store none` remains a transition no-op) and `flashback --plan` bumps `plan_version` from `2` to `3` with `"experimental"` removed. `report_version` stays `4` and `flashback verify --format json` `schema_version` stays `1`.

## Highlights

- **Pure-Go (`CGO_ENABLED=0`) static builds, `distroless/static` container, and DuckDB removal (#585).** Removed `internal/detailstore`, `github.com/marcboeker/go-duckdb`, and all transitive CGO dependencies. Switched repository builds, CI, `.goreleaser.yml`, `Dockerfile` (`gcr.io/distroless/static-debian12:nonroot`), and `release.yml` to pure Go (`CGO_ENABLED=0`), replacing `manylinux2014` CGO cross-containers with native static Linux binaries while preserving release archive names, checksums, Homebrew cask sync, and multi-arch GHCR container publishing. `--detail-store none` remains accepted as a transition no-op, while `--detail-store duckdb` now exits `3` (`usage`) with migration guidance to the default bounded streaming and spill engine.
- **`flashback` and `redo` GA graduation, `redo --plan` (`plan_version: 1`), and `COMPATIBILITY.md` (#588).** Graduated `flashback`, `flashback verify`, and `redo` to GA by removing the unconditional `[experimental]` stderr warning line and `[experimental]` help prefixes while preserving SQL review headers, `flashback verify` digest checks, and fail-closed refusals. Removed the pre-1.0 `"experimental"` key from `flashback --plan` JSON output and bumped `plan_version` from `2` to `3` per ADR 0010 (`docs/schema/flashback-plan.json`). Added `redo --plan` JSON dry-run preview (`plan_version` `1`, reporting transactions, statements, passthrough statements, rows, per-table counts, refusal details, and warning codes) with Draft 2020-12 schema `docs/schema/redo-plan.json` and `binlogviz schema redo-plan`. Added root `COMPATIBILITY.md` defining the `v1.x` Semantic Versioning policy, CLI/stream/exit-code (0–11) stability guarantees, JSON schema evolution rules, deprecation policy, and explicit `--top` inheritance contract across all five `--top-*` flags.
- **Transparent `.gz`/`.zst` compressed binlog reading and encrypted binlog detection (#587).** Added transparent local `.gz` (gzip) and `.zst` (zstd) compressed binlog reading across `analyze`, `flashback`, `redo`, `workflow`, and piped stdin (`-`) via magic-byte detection, cleanly bypassing `mmap` Map-Reduce chunking into the bounded streaming parser. Extended `--from-dir --prefix` discovery to sort archived and uncompressed rotations in numeric sequence order while refusing duplicate sequence collisions (`exit 4`, `details.reason: "duplicate_sequence"`), and classified corrupt or truncated compressed streams (`exit 5`, `details.reason: "corrupt_archive"`). Added explicit detection for MySQL 8.0+ at-rest encrypted binlogs (`binlog_encryption=ON`, header magic `0xfd'bin'`, raw or inside `.gz`/`.zst` archives), exiting `9` (`unsupported`, `details.reason: "encrypted_binlog"`) with actionable guidance to stream decrypted events via `--host`, `--socket`, or `--defaults-file`.
- **Workflow Map-Reduce acceleration, `plan.yaml` parity, and Markdown/HTML Statement Fingerprints (#586).** Connected `workflow run` and `workflow resume` local-file analysis windows to the parallel Map-Reduce engine (preserving ordered streaming fallback for ineligible inputs) and aligned workflow analyze artifacts with `analyze` format/file-coverage diagnostics. Extended `workflow` `plan.yaml` with `workload_id` (default and per-window override, enabling `comparable` verdicts in workflow-generated `compare` and `trend` reports), `index_file` (default and per-window input override), `schema_file`/`schema_file_db`, `dml`, `thread_id`, `include_gtids`/`exclude_gtids`, and `top_threads`/`top_rows`/`top_fingerprints`, plus additive `workload_id` fields in `workflow describe` and its published JSON Schema. Completed ADR 0026 Statement Fingerprints rendering in `--format markdown` and `--format html` reports (respecting `--top-fingerprints`, `--sql-context off`, overflow reporting, escaping/XSS safety, and EN/`zh-CN` localization) and added concise copyable follow-up CLI hints (`analyze` / `flashback --plan`) in HTML reports for local binlog inputs.

## Fixes

- **Bilingual landing-page incident demo (#584).** Added a bilingual incident walkthrough demo (`docs/landing/media/binlogviz-{en,zh-CN}.{jpg,mp4}` and 720p mobile variants) showing how BinlogViz traces a write spike to one transaction, with localized poster-first deferred playback, explicit asset size and type checks, and language-switch/overflow coverage while keeping the landing HTML budget and version-free guard intact.
- **MySQL 8.0.46 CI service pin and production-readiness refresh (#588).** Pinned the MySQL 8.0 CI `flashback e2e` service to `mysql:8.0.46` with host-mounted Unix socket verification and refreshed `docs/engineering/production-readiness.md`.

## Compatibility

- **Breaking (`flashback --plan`)**: `plan_version` bumped from `2` to `3` with the pre-1.0 `"experimental"` key removed (`docs/schema/flashback-plan.json` regenerated).
- **Breaking (`--detail-store duckdb`)**: Legacy DuckDB detail store removed; `--detail-store duckdb` now exits `3` (`usage`) with migration guidance. `--detail-store none` remains accepted as a transition no-op.
- **Additive**: `redo --plan` added at `plan_version` `1` (`docs/schema/redo-plan.json`, `binlogviz schema redo-plan`); `workflow describe` stays `schema_version` `1` with additive `workload_id` fields; exit code `9` (`unsupported`) now classifies at-rest encrypted binlogs (`details.reason: "encrypted_binlog"`), exit code `4` classifies duplicate sequence collisions (`details.reason: "duplicate_sequence"`), and exit code `5` classifies corrupt compressed archives (`details.reason: "corrupt_archive"`).
- **Unchanged**: `analyze` `report_version` stays `4`, `flashback verify --format json` `schema_version` stays `1`, and all other CLI flags, exit-code meanings (0–11), and output layouts remain compatible.

## Known issues / out of scope

- Multi-GB/s throughput assumes warm OS page cache or fast local NVMe; cold cloud block storage, `.gz`/`.zst` compressed archives, and remote `--host` / `--socket` replication dumps remain I/O-, decompression-, or protocol-bound.
- `--show-rows`, `.gz`/`.zst` compressed inputs, stdin pipes, and live `--host` / `--socket` dumps continue to use the exact bounded streaming path.
- Local decryption of MySQL 8.0+ at-rest encrypted binlogs (`0xfd'bin'`) is out of scope; stream decrypted events from the server via `--host`, `--socket`, or `--defaults-file`.

## Tests and CI

- Full `go test -count=1 ./...`, `go vet ./...`, `go test -race -count=1 ./...`, `goreleaser check`, `make release-check-test`, `make codehealth`, `make lint`, and packaged archive smoke test all passed on `4341a72`.
- Pure-Go (`CGO_ENABLED=0`) static builds (`readelf` check on Linux, zero C++/DuckDB linkage via `otool -L` on macOS) and `gcr.io/distroless/static-debian12:nonroot` `--read-only` container smoke checks passed across CI and release dry-run builds.
- A full `release.yml` `workflow_dispatch` dry-run (`#53225939704`) verified all four pure-Go platform builds (`darwin/{amd64,arm64}`, `linux/{amd64,arm64}`), `validate-homebrew`, `release-prep`, full `ci` matrix, and `container` smoke end to end while skipping GitHub Release and GHCR publication.

## Verification

The tagged commit's parent (`4341a72`) carries the merged pull requests (#584, #585, #586, #587, and #588), and `main` passed `ci`, `lint`, `Cloudflare Pages`, and the `release.yml` `workflow_dispatch` dry-run (`verify`, `vet and race`, `darwin verify`, `container smoke`, `flashback e2e`, `flashback e2e (MySQL 8.4)`, `flashback e2e (MySQL 9)`, `MariaDB flashback e2e`, `MySQL 5.7 compatibility`, `flashback difftest`, `codehealth`, `golangci-lint`, `release-prep self-test`, and `landing overflow`).
