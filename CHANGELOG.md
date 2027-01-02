# Changelog

This file records user-visible changes for tagged releases.

## [Unreleased]

## v1.0.0

Release date: 2027-01-03

Highlights:

- Added pure-Go read-only stdio MCP server subcommand (`binlogviz mcp`) backed by `github.com/modelcontextprotocol/go-sdk` with 8 schema-aligned tools (`analyze_binlog`, `compare_reports`, `trend_snapshots`, `plan_flashback`, `plan_redo`, `list_snapshots`, `show_snapshot`, `describe_workflow`), `--list-tools` discovery probe, required `--allow-dir` path allowlist (lexical + symlink containment, stdin/device rejection, optional `--allow-any-path` and `--snapshot-dir`), opt-in `--allow-remote` streaming without exposing `password` or `detail_store` in tool schemas, `--max-output-bytes` fail-closed response capping, `--max-concurrent` concurrency limiting, credential redaction, and bilingual MCP setup docs (`docs/recipe/mcp{,.zh-CN}.md`, `docs/reference/cli{,.zh-CN}.md`).
- Added the root installable DBA agent skill (`skills/README.md`, `skills/binlogviz/SKILL.md`, and `skills/binlogviz/references/exit-codes.md`) for `npx skills add Fanduzi/BinlogVisualizer --skill binlogviz` and offline release archives, covering MCP-first / CLI-fallback MySQL and MariaDB `ROW` binlog triage, compare/trend workflows, safe read-only flashback/redo planning, and automated skill and archive guard tests.
- Added Linux `.deb` and `.rpm` (`amd64` and `arm64`) release packaging via `packaging/nfpm.yaml`, synced `.goreleaser.yml` `nfpms`, and automated package verification (`scripts/package_smoke.sh`) in `ci.yml` and `release.yml`, installing `/usr/bin/binlogviz` alongside license, bilingual docs, `COMPATIBILITY.md`, JSON schemas, and the offline `skills/` bundle.
- Added SPDX 2.3 SBOM generation (`binlogviz_<version>_sbom.spdx.json` via pinned `anchore/sbom-action@v0.24.4`), expanded `binlogviz_<version>_checksums.txt` and GitHub Release uploads to all 10 release assets (4 `.tar.gz`, 4 `.deb`/`.rpm`, SPDX 2.3 SBOM, and checksums), and preserved Homebrew Cask SHA-256 sync.
- Added GitHub Artifact Attestations (`actions/attest@v4`) for SLSA Build Provenance and SPDX 2.3 SBOM on GitHub Release artifacts plus BuildKit SBOM/provenance (`sbom: true`, `provenance: mode=max`) and OCI registry provenance attestations on `ghcr.io/fanduzi/binlogviz` multi-arch container images, strictly gated on `push` to `refs/tags/v*` with minimal job-scoped permissions.
- **Breaking (`analyze`)**: Completely removed the deprecated `--detail-store` CLI flag (both `none` and `duckdb` are now rejected as `unknown flag: --detail-store` with exit `3` / `usage`), aligned `scripts/container_smoke.sh` to verify `binlogviz mcp --allow-dir . --list-tools` and `--detail-store` rejection under read-only distroless containers, and finalized `v1.0` GA contracts and documentation across `COMPATIBILITY.md`, `README.md`, `README_ZH.md`, `docs/landing/index.html`, `docs/engineering/production-readiness.md`, `docs/releases/README.md`, and `.agents/skills/binlogviz-release/SKILL.md`.

Related notes:

- [v1.0.0 release notes](docs/releases/release-notes-v1.0.0.md)
- [v1.0.0 中文发行说明](docs/releases/release-notes-v1.0.0.zh-CN.md)

## v0.49.0

Release date: 2027-01-02

Highlights:

- Removed the legacy DuckDB temporary detail store (`internal/detailstore`, `github.com/marcboeker/go-duckdb`, and its transitive CGO dependencies) and switched all repository builds, CI verification, `.goreleaser.yml`, `Dockerfile` (`gcr.io/distroless/static-debian12:nonroot`), and `.github/workflows/release.yml` to pure Go (`CGO_ENABLED=0`), replacing `manylinux2014` CGO cross-containers with static Linux binaries while preserving release archive names, checksums, Homebrew cask sync, and multi-arch GHCR container publishing. `--detail-store none` remains accepted as a transition no-op, while `--detail-store duckdb` now exits `3` (`usage`) with migration guidance to the default bounded streaming and spill engine.
- Graduated `flashback`, `flashback verify`, and `redo` to GA (removing the unconditional `[experimental]` stderr warning line and `[experimental]` help prefixes while preserving SQL review headers, `flashback verify` digest checks, and fail-closed refusals), added `redo --plan` JSON dry-run preview (`plan_version` `1`, `docs/schema/redo-plan.json`, `binlogviz schema redo-plan`), and added root `COMPATIBILITY.md` defining the `v1.x` Semantic Versioning policy, CLI/stream/exit-code (0–11) stability guarantees, JSON schema evolution rules, deprecation policy, and explicit `--top` inheritance contract across all five `--top-*` flags.
- **Breaking (`flashback --plan`)**: Removed the pre-1.0 `"experimental"` key from `flashback --plan` JSON output and bumped `plan_version` from `2` to `3` per ADR 0010, regenerating `docs/schema/flashback-plan.json`.
- Added transparent local `.gz` (gzip) and `.zst` (zstd) compressed binlog reading across `analyze`, `flashback`, `redo`, `workflow`, and piped stdin (`-`) via magic-byte detection (routing to the bounded streaming parser, sorting mixed `--from-dir --prefix` rotations in numeric sequence order with `exit 4` `duplicate_sequence` collision refusal and `exit 5` `corrupt_archive` classification), plus explicit detection for MySQL 8.0+ at-rest encrypted binlogs (`binlog_encryption=ON`, header magic `0xfd'bin'`, raw or inside `.gz`/`.zst` archives) exiting `9` (`unsupported`, `details.reason: "encrypted_binlog"`).
- Connected `workflow run` and `workflow resume` local-file analysis windows to the parallel Map-Reduce engine (with ordered streaming fallback and `analyze` format/file-coverage diagnostic parity), extended `workflow` `plan.yaml` with `workload_id` (and additive `workflow describe` fields), `index_file`, `schema_file`/`schema_file_db`, `dml`, `thread_id`, `include_gtids`/`exclude_gtids`, and `top_threads`/`top_rows`/`top_fingerprints`, and completed ADR 0026 Statement Fingerprints rendering in `--format markdown` and `--format html` reports plus copyable local follow-up CLI hints in HTML reports.

Fixes:

- Added the bilingual incident walkthrough demo (`docs/landing/media/binlogviz-{en,zh-CN}.{jpg,mp4}` and 720p variants) with localized poster-first deferred playback and asset/overflow checks on the version-free landing page.
- Pinned the MySQL 8.0 CI e2e job to `mysql:8.0.46` (with host-mounted Unix socket verification) and refreshed `docs/engineering/production-readiness.md`.

Related notes:

- [v0.49.0 release notes](docs/releases/release-notes-v0.49.0.md)
- [v0.49.0 中文发行说明](docs/releases/release-notes-v0.49.0.zh-CN.md)

## v0.48.1

Release date: 2026-12-12

Highlights:

- Fixed two P0 split-output data-integrity bugs: preserved reverse-order undo across `--output-dir` flashback chunk boundaries (with overflow-safe per-table ceiling division) and kept active XA branches (including MariaDB GTID-embedded `XA START`) intact inside one split redo file.
- Added source XA outcome tracking in `flashback` (discarding rolled-back XA rows/conflicts, keeping committed two-phase and `XA COMMIT ... ONE PHASE` transactions, refusing unresolved prepares at EOF) and fixed `redo` to stop duplicating `XA END` (`ERROR 1399`) while preserving `XA COMMIT <xid> ONE PHASE;`.
- Eliminated four P1 `--where` false-positive evaluation bugs under ADR 0024 across exact division / approximate `DOUBLE` comparisons, unknown truth propagation through `NOT` / `IS [NOT] TRUE/FALSE`, unknown-collation text ordering, and temporal `DATE`/`DATETIME`/`TIMESTAMP`/`TIME` comparisons, verified against live MySQL 8.0, MySQL 8.4, and MariaDB 11.8 differential suites.

Fixes:

- Hardened flashback conflict detection, SQL fidelity, and redo safety: per-row conflict evidence under partial `--where`, later `MINIMAL` partial-PK extraction and uncertainty refusal, exact binary text matching in `--conflict guard` and no-PK predicates, `NO_AUTO_VALUE_ON_ZERO` replay setup, `CREATE TABLE IF NOT EXISTS` catalog retention, pre-filter generated-column checks, `flashback verify` JSON/SQL grammar parity, in-stream `CREATE TABLE` metadata for `MINIMAL` redo, and redo staged SQL spill accounting.
- Fixed discovery, parser, and analyzer parity bugs: removed mtime pre-pruning in `--from-dir`, decoded zstd payload inner `TIMESTAMP` cells in UTC, required initial FDE on offset-0 local files, resolved pending GTID-only `--thread-id` slots, aggregated Hot Rows on complete primary keys with `Finalize`-only 64-byte display truncation and blob PK quoting, bounded mapped `ROWS_QUERY` to 4,096 UTF-8-safe bytes before fingerprinting, gated open-group evidence on selectors, computed `--show-rows` diffs pre-truncation, fixed relative `--index-file` joins, preserved typed `clierr.Error` across `wrapParseError`, and aliased stdin spool paths across all report sections.
- Fixed remote 6-to-7-digit binlog rollover (`999999` → `1000000`), live remote probe socket deadlines, async `1236` mapping, auth-DDL redaction gaps, `remote://` replay availability, compare DDL identity, `snapshot rename` null-root rejection, workflow locking/validation/resume/snapshot safety, stdout `KindOutput` (exit 8) wrapping, and early `--lang` initialization.
- Gated `release.yml` publication on `github.event_name == 'push'` so manual tag dispatches never republish, made non-tag archive versions slash-safe, fixed `scripts/compare-analyze-formats.sh` Bash 3.2 portability, and updated bilingual README, CLI, agent, readiness, and landing docs.

Related notes:

- [v0.48.1 release notes](docs/releases/release-notes-v0.48.1.md)
- [v0.48.1 中文发行说明](docs/releases/release-notes-v0.48.1.zh-CN.md)

## v0.48.0

Release date: 2026-12-10

Highlights:

- Added Unix domain socket support (`--socket <path>` and MySQL option-file `socket=`) across `analyze`, `flashback`, and `redo`, with MySQL-compatible `.my.cnf` transport precedence, `caching_sha2_password` authentication over non-TLS Unix sockets, loud refusal of `--ssl-mode verify_identity` on sockets (exit 3), bilingual help/docs, and live MySQL 8.0/8.4 and MariaDB 11.8 Unix socket verification.
- Added minimal non-root distroless OCI container packaging (`Dockerfile`, `.dockerignore`, `scripts/container_smoke.sh`), PR `container smoke` CI verification, and multi-arch (`linux/amd64`, `linux/arm64`) tag publishing to `ghcr.io/fanduzi/binlogviz` in `release.yml`.
- Split all 14 remaining oversized `*_test.go` files into 23 cohesive sibling test files (max 705 lines), clearing `"test_files"` in `internal/codehealth/baseline.json` to `{}`.

Fixes:

- Synced `README.md`, `README_ZH.md`, bundled `docs/agents/USING-BINLOGVIZ{,.zh-CN}.md`, and `docs/landing/index.html` to reflect MariaDB 10.11/11.8 atomic flashback apply, localized `--help`, `--defaults-file`, strict TLS/mTLS, `SHOW BINARY LOG STATUS`, MySQL 8.4/9.x compatibility, and fused position filtering.

Related notes:

- [v0.48.0 release notes](docs/releases/release-notes-v0.48.0.md)
- [v0.48.0 中文发行说明](docs/releases/release-notes-v0.48.0.zh-CN.md)

## v0.47.0

Release date: 2026-12-10

Highlights:

- Extended the P5 fused parallel Map-Reduce engine to local `--start-position` and `--stop-position` windows, reaching **6,077.57 MB/s** (**16.8×** faster, **-99.3%** allocated bytes, **-98.8%** allocations) on `PositionWindow` while preserving exact frame boundary validation, zstd wrapper span semantics, and partial-transaction chunk replay with byte-for-byte parity across 1/2/4/8 workers.
- Added explicit opt-in MySQL client option file support (`--defaults-file` and `--defaults-group-suffix`) across `analyze`, `flashback`, and `redo`, supporting `[client]` / `[binlogviz]` profiles and TLS/mTLS keys with `CLI flag > --defaults-file > BINLOGVIZ_MYSQL_PASSWORD` precedence and live MySQL 8.4 `REQUIRE X509` CI verification.
- Added `.github/workflows/fuzz-nightly.yml` running all 7 repository Go fuzz targets nightly and on manual dispatch, locked by `TestFuzzNightlyWorkflowCoversEveryFuzzTarget`.

Fixes:

- Serialized differential `go test` package runs (`-p 1`) across `ci.yml` and `difftest-nightly.yml` and switched MariaDB's conflict-refusal GTID capture to session-local `@@last_gtid`.
- Streamed `TestAlternatingMinuteSpillStaysBounded` directly into `Consume` to eliminate Linux `VmRSS` arena fragmentation flakes, and synced bilingual `limitations`, `analyze-behavior`, `production-readiness`, and the version-free landing page.

Related notes:

- [v0.47.0 release notes](docs/releases/release-notes-v0.47.0.md)
- [v0.47.0 中文发行说明](docs/releases/release-notes-v0.47.0.zh-CN.md)

## v0.46.0

Release date: 2026-12-09

Highlights:

- Added strict remote TLS certificate verification (`--ssl-mode verify_ca` and `verify_identity`) and certificate/mTLS flags (`--ssl-ca`, `--ssl-cert`, `--ssl-key`) across `analyze`, `flashback`, and `redo`, verified live against MySQL 8.4 (`REQUIRE X509` mTLS and CA/SAN checks).
- Extended the P5 fused dense-array chunk worker to zstd-compressed transactions (`TRANSACTION_PAYLOAD_EVENT` / `binlog_transaction_compression=ON`), reaching **585.4 MB/s** compressed wire throughput (**7.25×** faster, **-98.5%** heap bytes, **-98.0%** allocations) while keeping CRC32 verification and atomic fallback on corrupt payloads.
- Extended the P5 fused chunk worker to `--include-gtids`/`--exclude-gtids` (MySQL and MariaDB) and `--thread-id`, reaching **3.53 GB/s** (**4.94×**, allocs **-99.3%**) on GTID filtering and **3.46 GB/s** (**3.78×**, allocs **-95.0%**) on `--thread-id` filtering with byte-for-byte parity across 1/2/4/8 workers.
- Added required live CI coverage for MySQL 9.7.4 (`flashback-e2e-mysql9`), MariaDB 11.8.10 differential tests, live MySQL 8.4 TLS/mTLS e2e, and live MariaDB 10.11 & 11.8 remote `--host` / `--start-gtid` dump e2e.

Fixes:

- Modeled MySQL 9.3+ generated-column `DECIMAL` arithmetic rounding using the binlog source server version while keeping MySQL 8.0 and 8.4 checks strictly unchanged.
- Split all 10 remaining oversized production files below the 800-line `codehealth` ceiling (`"files": {}`), updated module READMEs and bilingual `analyze-behavior` docs, and refreshed the version-free landing page for MariaDB atomic flashback apply and filtered parallel analysis.

Related notes:

- [v0.46.0 release notes](docs/releases/release-notes-v0.46.0.md)
- [v0.46.0 中文发行说明](docs/releases/release-notes-v0.46.0.zh-CN.md)

## v0.45.0

Release date: 2026-12-09

Highlights:

- Atomic flashback apply for MariaDB 10.11 and 11.8 (ADR 0034): automatically emits a MariaDB-compatible atomic wrapper using standard `GET DIAGNOSTICS` and `@@error_count` checks while preserving every ADR 0014 transactional safety guarantee and bidirectional cross-flavor `ERROR 1231` stops; retires `mariadb_apply_unsupported` while keeping MySQL SQL output byte-for-byte unchanged.
- Extended the P5 fused dense-array chunk worker to time-window (`--start`/`--end`), schema/table, and `--dml` filtered `binlogviz analyze` runs, raising filtered throughput to **4.09–6.06 GB/s** (**4.53×–5.10×** faster, **73%–88%** fewer allocations) with byte-for-byte parity across 1/2/4/8 workers.
- Added required live CI e2e matrices for MySQL 8.4 LTS (`mysql:8.4.13`) and MariaDB 10.11 / 11.8 (`mariadb:10.11.20` and `mariadb:11.8.10`), tightened large-input analyze allocation/CPU ratchets with a fused Map-Reduce allocation ceiling, and refreshed bilingual `analyze-behavior`, `limitations`, and `architecture` docs.

Fixes:

- Upgraded all seven GitHub Actions workflows to Node 24 majors, added three-attempt `go mod download` retries, and mounted `GOMODCACHE` read-write into Linux manylinux2014 release builds.
- Enabled MySQL 8.4 in `BINARY` and `PAD_CHAR_TO_FULL_LENGTH` live flashback round-trip tests and split `internal/guard/script.go` to pay down the codehealth baseline.

Related notes:

- [v0.45.0 release notes](docs/releases/release-notes-v0.45.0.md)
- [v0.45.0 中文发行说明](docs/releases/release-notes-v0.45.0.zh-CN.md)

## v0.44.0

Release date: 2026-12-08

Highlights:

- Two-tier high-throughput parallel `analyze` engine (ADR 0033): 64-bit read-only `mmap` with buffered fallback, Stage 0 transaction-boundary header indexing, hardware CRC32, native wire-width row scanning, inline zero-alloc JSON bounds validation, single-pass pooled zstd decompression, fused dense-array chunk accumulation, and deterministic ordered reduction deliver **1.90–7.10 GB/s** (**101×–198×** over baseline) with **99.93%–99.96%** fewer heap allocations across small-txn, batch-DML, wide-JSON, and multi-file workloads.
- Tier 1 time-window and table-filter predicate pushdown for `flashback`, `redo`, and `analyze --show-rows` skips non-matching tables before `go-mysql` row decoding.
- Added the bilingual engineering deep dive [From 18 MB/s to 7 GB/s](docs/blog/100x-mysql-binlog-analyze-engine.md) ([中文版](docs/blog/100x-mysql-binlog-analyze-engine.zh-CN.md)) and refreshed the version-free landing page to reflect the parallel engine and recovery pushdown.

Fixes:

- Fixed `--schema-file` concurrent map access under parallel parsing and guarded `schemacatalog.Catalog` access.
- Escaped ECharts HTML tooltips, sorted numeric report columns by raw values, guarded `localStorage`, fixed `trend` light-theme legends, propagated `--tz` into `compare`/`trend` text output, and included DML/`thread_ids` filters in comparability evidence.
- Verified downloaded Go tarball SHA256 in Linux release builds, decoupled `internal/analyzer` from SQL planners, and paid deadcode down to zero.

Related notes:

- [v0.44.0 release notes](docs/releases/release-notes-v0.44.0.md)
- [v0.44.0 中文发行说明](docs/releases/release-notes-v0.44.0.zh-CN.md)

## v0.43.1

Release date: 2026-11-05

Fixes:

- `--help` follows `--lang`: the description, subcommand list, and every flag usage line are in the requested language for analyze, compare, trend, snapshot, workflow, schema, redo, version, and help itself. `flashback` already did; nothing else about the report changed.

Related notes:

- [v0.43.1 release notes](docs/releases/release-notes-v0.43.1.md)

## v0.43.0

Release date: 2026-11-04

Highlights:

- Hot Rows ranks the primary key `--schema-file` declares when the binlog carries no row metadata (MySQL 8 `binlog_row_metadata=MINIMAL`, MySQL 5.7). The section says the keys come from the file, each such row is marked `[--schema-file]`, and JSON carries `hot_rows_key_source` plus per-row `key_source`.
- A key the binlog answered stays unmarked, even when `binlog_row_metadata` switched mid-window, so no run claims a source it cannot back.
- `key_status` and the `no_primary_key` alert still report only what the binlog recorded (ADR 0032).

Related notes:

- [v0.43.0 release notes](docs/releases/release-notes-v0.43.0.md)

## v0.42.0

Release date: 2026-11-04

Highlights:

- The analyze report explains where the primary key came from: with `--schema-file` and no binlog row metadata, the Summary names the definition, tables it answered are marked `[--schema-file]` in the No Primary Key section, and every JSON table entry carries `key_source`.
- Partial coverage keeps the "presence unknown" wording instead of crediting the definition for tables it does not cover; the binlog still answers first wherever it can.
- A definition whose column count does not match the row is stated with both counts (`names_note`), not silently replaced by `@1`..`@N`.
- `analyze --snapshot-name` without `--workload-id` warns once, after the snapshot is written, that compare and trend will report unknown comparability.

Related notes:

- [v0.42.0 release notes](docs/releases/release-notes-v0.42.0.md)
- [v0.42.0 中文发行说明](docs/releases/release-notes-v0.42.0.zh-CN.md)

## v0.41.0

Release date: 2026-11-03

Highlights:

- `--schema-file` now supplies the column names, type facts, and primary key for undo when the binlog has none, so `flashback` works on MySQL 8.x `binlog_row_metadata=MINIMAL` (the default) and on MySQL 5.7, aligned with `redo`.
- The key a definition declares is labelled on stderr, in the script header, and in `--plan`; an `ALTER` that changes it drops the key with a `schema_file_key_unmodelled` warning and the undo matches every column instead.
- `analyze --show-rows --schema-file` prints the definition's column names, the summary names the source, and the JSON image carries `names_from` (`report_version` stays 4). `analyze` gains `--schema-file` and `--schema-file-db`.
- Fixed: a key-changing `ALTER` used to print both the unmodelled and the key-source warning while emitting keyed SQL; a width mismatch is now a `schema` refusal naming both counts instead of "no definition covers this table".
- Three live-server cases are now required in CI (8.0 MINIMAL, stale key, 5.7.44); a SKIP fails the job.

Related notes:

- [v0.41.0 release notes](docs/releases/release-notes-v0.41.0.md)
- [v0.41.0 中文发行说明](docs/releases/release-notes-v0.41.0.zh-CN.md)

## v0.40.0

Release date: 2026-11-02

Highlights:

- The zh-CN text report is fully localized: table headers, and column padding measured in terminal cells, so a CJK schema or table name stays aligned.
- Top Transactions prints each transaction once, labelled with every ranking it won, one `mysqlbinlog` command and one set of row images.
- Release archives carry `LICENSE`; the v0.38.0 and v0.36.0 release dates now match their tags, and three stale `退出 1` exit codes in the zh docs are corrected.
- README leads with where the tool sits next to `mysqlbinlog`, `pt-query-digest`, and `binlog2sql`/`my2sql`, what a first run prints, and measured cost on two real binlogs.
- From this release on, `check-release-prep.sh` requires an install or upgrade section in both notes.

Related notes:

- [v0.40.0 release notes](docs/releases/release-notes-v0.40.0.md)
- [v0.40.0 中文发行说明](docs/releases/release-notes-v0.40.0.zh-CN.md)

## v0.39.0

Release date: 2026-11-01

Highlights:

- Localized human-readable workflow, snapshot, compare, and trend messages and compare/trend text reports.
- Preserve disjoint MySQL GTID intervals ending in a singleton and reject disappearing MariaDB GTID entries before replication connects.
- Suppress ordinary workflow, snapshot, and trend progress in quiet and JSON-error modes while preserving warnings. Propagate version output failures and retain earlier errors over cleanup failures.
- Add SQL, redaction, JSON Schema, generated-column review, and fuzz regressions; reduce lint findings without loosening the baseline.
- Configure a dedicated MySQL 5.7 compatibility CI job that rejects skips and requires the test's root PASS.

Related notes:

- [v0.39.0 release notes](docs/releases/release-notes-v0.39.0.md)
- [v0.39.0 中文发行说明](docs/releases/release-notes-v0.39.0.zh-CN.md)

## v0.38.0

Release date: 2026-10-31

Highlights:

- The roadmap epic against `mysqlbinlog`/`binlog2sql`/`my2sql`/`pt-query-digest` is fully delivered (#256 closed): `binlogviz redo` forward SQL, remote flashback reads, `--where` row filtering, `--output-dir` split scripts, CSV/TSV analyze exports, statement fingerprints, and the `--thread-id` selector.
- `binlogviz redo` replays selected changes as forward SQL — binlog2sql default mode — on every input mode including `--host`, for bounded PITR replay (#459, ADR 0022).
- `flashback`/`redo --where <expr>` applies row-level predicates on MySQL comparison semantics for surgical undo/replay scope (#462, ADR 0024).
- `--output-dir` publishes a staged directory of complete SQL scripts atomically: per-table sealed flashback scripts (`--file-per-table`) or size-rotated redo parts (`--max-statements-per-file`) (#463, ADR 0025).
- `analyze` exports `tables`/`transactions`/`patterns`/`fingerprints` as CSV/TSV and ranks statement fingerprints workload-wide, pt-query-digest style (#464, ADR 0026).
- `--thread-id` selects transaction groups by binlog connection id across analyze/flashback/redo; `--index-file` manifests are now a closed trust boundary (#465, ADRs 0027–0028).

Related notes:

- [v0.38.0 release notes](docs/releases/release-notes-v0.38.0.md)
- [v0.38.0 中文发行说明](docs/releases/release-notes-v0.38.0.zh-CN.md)

### Added

- `binlogviz redo`: forward SQL emitter — real UPDATEs, PK `<=>` matching or full-image `LIMIT 1` fallback, DDL bare, `USE` tracking, XA pass-through, BEGIN/COMMIT mirroring, staged output (ADR 0022).
- `flashback --host`: remote bounded read for flashback; `--index-file`, `--from-dir`/`--prefix` parity across analyze/flashback/redo (ADR 0023).
- `flashback`/`redo --where`: predicate layer in `internal/mysqlexpr` — before-image semantics for UPDATE/DELETE, after-image for INSERT, conservative three-valued logic, loud refusal on unverifiable columns (ADR 0024).
- `--output-dir`, `--file-per-table` (flashback), `--max-statements-per-file` (redo): `internal/splitout` atomic directory publication with fsync + MANIFEST-last + rename; every file is independently verifiable/applicable (ADR 0025).
- `analyze --format csv|tsv --csv-dataset`: RFC 4180 exports with JSON-identical bounding; `statement_fingerprints` in JSON (additive, `report_version` stays 4), `--show-fingerprints` text section (implied by `--details`), `fingerprints` dataset; 8192-group cap with overflow accounting (ADR 0026).
- `--thread-id` on all three commands: complete-group selection by connection id, `StringSliceVar` repeated/comma-separated values, `selection.thread_ids` in JSON (ADR 0027).
- `--index-file` hardening: lexical containment, existence, self-reference, duplicate file identity, and post-`EvalSymlinks` containment checks; relay-log inputs documented (ADR 0028).
- Live e2e coverage: redo replay, remote redo/flashback, `--where`, split round-trips, fingerprints, `--thread-id` — all in the mandatory PASS-verification loop.
- L2 READMEs for all internal packages; ADRs 0022–0028.

### Fixed

- `codehealth lint` local gate: isolated `GOLANGCI_LINT_CACHE` per run plus root-normalized finding paths fix stale-path false positives/deceptive passes (#466, #467).
- `undoStatements` shared helper replaces copy-paste across flashback tests (#461).
- Dead i18n keys (20) removed from both locales; tree is `gofmt -s` clean (#468).
- CI: macos-14 runners migrated to macos-15 ahead of the GitHub brownout.

## v0.37.0

Release date: 2026-10-30

Highlights:

- `analyze --host HOST` streams binlog events from a live MySQL or MariaDB server as a pseudo-replica (replication protocol, pure Go — `CGO_ENABLED=0` still builds), closing the `mysqlbinlog -R`/`binlog2sql`/`my2sql` remote-read gap (#256, ADR 0021).
- Bounded reads: the connect-time `SHOW BINARY LOGS` snapshot bounds the stream, so a report always terminates at a defined point — including when the last event lands exactly on the manifest boundary.
- Start positioning via `--start-file`/`--start-pos` or `--start-gtid` (MySQL and MariaDB GTID flavors inferred from set syntax; bare `uuid:N` expands to `uuid:1-N`).
- `--ssl-mode` defaults to `preferred` (TLS when offered, `mysql`-client style); the password comes from `--password` or `BINLOGVIZ_MYSQL_PASSWORD` and is never logged.
- Remote failures carry typed reasons (`connect`, `tls`, `auth`, `manifest`, `privilege`, `start_file`, `start_pos`, `stream`) in the `clierr` taxonomy; a mid-read drop fails loudly instead of producing a short report.

Related notes:

- [v0.37.0 release notes](docs/releases/release-notes-v0.37.0.md)
- [v0.37.0 中文发行说明](docs/releases/release-notes-v0.37.0.zh-CN.md)

### Added

- `analyze --host`: remote input mode — `--port`, `--user`, `--password`, `--server-id` (0 = crypto-random), `--start-file`, `--start-pos`, `--start-gtid`, `--ssl-mode` (`disabled`/`preferred`/`required`, default `preferred`); mutually exclusive with positional files, `-`, `--from-dir`, `--prefix`, `--index-file`, `--start-position`, and `--stop-position`.
- `internal/remote`: manifest probe, GTID flavor detection, TLS policy, typed error reasons.
- `internal/binlog`: `FrameSource` seam and remote parser sharing the checked event decode.
- `TestAnalyzeRemoteMySQL80` live e2e in the `flashback e2e` CI job.

## v0.36.0

Release date: 2026-10-29

Highlights:

- Generated-column verification fixes: UNSIGNED arithmetic now applies MySQL's unsigned bounds (ERROR 1690 semantics), `/` division results are DECIMAL at `div_precision_increment` scale, and YEAR 0, DATETIME fractional rounding, BINARY `0x00` padding, and `_latin1` introducer literals assign correctly (#450).
- `CREATE/ALTER/DROP/RENAME USER` reports every named account with the right table attribution (#421); multi-pair `RENAME TABLE` attributes per pair.
- `analyze --from-dir DIR --index-file NAME` reads a server's `binlog.index` manifest in listed order and fails on missing entries (#256).
- The release gate is proven on real GitHub runs: e2e-silencing mutations (`if:`, `continue-on-error`) are caught by the static lock, and builds gate on `ci` (checks 1–4, #420).
- Text and Markdown reports order Top Transactions before Hot Rows (#255). `report_version` 4, `plan_version` 2, and `schema_version` 1 are unchanged.

Related notes:

- [v0.36.0 release notes](docs/releases/release-notes-v0.36.0.md)
- [v0.36.0 中文发行说明](docs/releases/release-notes-v0.36.0.zh-CN.md)

### Added

- `analyze --from-dir DIR --index-file NAME`: index-manifest discovery, mutually exclusive with `--prefix`; entries resolve relative to the directory, read in listed order, missing entries fail loudly.
- `landing-overflow` CI job: headless Chromium asserts `scrollWidth` fits the viewport at 320/768/1280px (#451).
- `darwin verify` CI job on macos-14; difftest nightly workflow with pinned MySQL images (`8.0.46`/`8.4.13`); `go test -count=1` in CI.
- `internal/detailstore`: the DuckDB adapter moved out of `internal/analyzer` (ADR 0012 step 6, #257); `CGO_ENABLED=0` still builds.

### Fixed

- UNSIGNED `+`, `-`, `*`, `DIV`, `%`, and unary minus in generated-column checks apply `[0, 2^64-1]` bounds in both evaluation domains; out-of-range operands or results fail verification (#450).
- `CONCAT(7/7)` verifies as `'1.0000'` and `7/2` as `'3.5000'` per `div_precision_increment` (#450).
- USER DDL fan-out reports every named account (#421); `describe` failure output pins `valid:false`; `--start`/`--end` offset errors are localized; HTML minute-chart labels carry a date prefix across midnight; a timestamp-looking `workload_id` survives `snapshot save`; the GTID ceiling message drops "can need fewer" when wrong; refusal excerpts collapse whitespace.
- Release gates: `TestFlashbackE2EJobCannotBeSilenced` pins no `if:`/`continue-on-error:` on the e2e job and no `if: always()` on build/release; `TestVetRaceAndGuardWiringPresent` pins vet-race and guard-SQL wiring; `TestBuildVerifiesCheckoutMatchesTag` pins `git rev-parse HEAD` + clean-tree check before builds (#420).
- `release-prep` runs under `pipefail` and shares `scripts/landing-allowed-numbers.txt` with the Go landing guard (#451). README guard is an allowlist with archive-wide offline link checking (#447). `codehealth-compare` no longer updates the baseline on failure; lint attributes lines to the right file; committed submodules are findings (#454).

## v0.35.2

Release date: 2026-10-27

Highlights:

- The per-(table, minute) activity series no longer grows the heap with tables times minutes (#423, #389, ADR 0019). Past 8192 points it spills to an unlinked temp file as sorted runs with a tiered merge and one final merge. On a 2M-point file analyze took 24.05s against 27.43s for v0.35.1, with 1372MiB RSS against 2260MiB.
- A failed read of that spill exits 11 with kind `spill` and empty stdout.
- No breaking changes: output is byte-identical, and `report_version` 4, `plan_version` 2, and `schema_version` 1 are unchanged. Known issues: #439, #418, #420, #421.

Related notes:

- [v0.35.2 release notes](docs/releases/release-notes-v0.35.2.md)
- [v0.35.2 中文发行说明](docs/releases/release-notes-v0.35.2.zh-CN.md)

### Fixed

- `analyze` and `flashback` no longer keep every (table, minute) activity point in memory, about 220 bytes each (#423, closes #389). Up to 8192 points the series stays in memory. Past that, a 320KiB buffer is written as sorted runs to an unlinked temp file (`binlogviz-activity-*`), eight runs on a level merge into one on the next, and one final k-way merge sums the rest. The parse never reads the file back, and temp I/O stays near linear. JSON, text, Markdown, HTML, compare, and trend inputs are byte-identical (ADR 0019).
- Before a flush extends the spill file, free space must cover the write plus a 32MiB reserve; otherwise the series stays in memory. A spill file that cannot be created or written also keeps the series in memory.

### Added

- Exit code 11, kind `spill`: a failed read of the activity spill while finishing the analysis (including `--detail-store duckdb`) or while rendering json, text, markdown, or html. Stdout is empty (`docs/reference/exit-codes.md`).
- `TestWideActivityHeap` (2MiB cap on the live-heap gap between 4 and 60 tables a minute), `TestSequentialSpillIOScales`, `TestLaggingReplicaScales`, and the spill bound, reserve, and read-error tests. `docs/production-readiness.md` E1 names the per-(table, minute) term; 24 MET / 0 PARTIAL / 0 NOT MET.

## v0.35.1

Release date: 2026-10-26

Highlights:

- One identifier reader for every DDL name (#412): server-generated multi-table `DROP TABLE` reports each real table (#410), and quoted, ANSI-quoted, digit-led, and version-commented names are read by the server's rules. Filtered flashback no longer refuses a readable DDL that names only other tables.
- `workflow describe --format json` failure output validates against its published schema (#407).
- The release pipeline runs vet, `-race`, the failed-apply and guard SQL tests, and flashback e2e on the tagged commit before building, and every archive reports its commit (#417, #419, #303). `docs/production-readiness.md` is 24 of 24 MET.
- No breaking changes: `report_version` 4, `plan_version` 2, and `schema_version` 1 are unchanged. Known issues: #418, #420, #421.

Related notes:

- [v0.35.1 release notes](docs/releases/release-notes-v0.35.1.md)
- [v0.35.1 中文发行说明](docs/releases/release-notes-v0.35.1.zh-CN.md)

### Fixed

- Server-generated multi-table `DROP TABLE` names are read as an identifier list instead of split on dots, so `analyze` and unfiltered `flashback` no longer report a made-up table such as ``z`,`db.t1``. `analyze` reports one DDL target per table; flashback still exits 6 and lists every table in its message and `details.table` (#410, #375).
- `mysqlexpr.Reader` is the only DDL name reader for `CREATE`, `ALTER`, `RENAME`, `TRUNCATE`, and `DROP`. Doubled backticks undouble the same way everywhere, a quoted name is never a keyword, `ANSI_QUOTES` comes from the event's `sql_mode`, and version comments follow each flavor's digit rules and count only when the server version is known and not older. Digit-led unquoted names are names; `USER` statements keep the account spelling. The flashback refusal shows five names then "and N more" and escapes control characters. DDL counts in every format, `compare`, and `trend` are statements (`4 targets in 2 statements`) (#412, #411).
- `workflow describe --format json` and `workflow validate --format json` failure documents validate against the published schema; the describe schema is a `oneOf` of success and failure. `TestJSONFailureOutputMatchesSchema` covers one failure of every JSON command (#407, #404).

### Changed

- Linux release archives report the commit they were built from: `release.yml` passes the tagged commit and its time as ldflags in all four build jobs, and the release smoke fails when `version --format json` does not report that commit (#303).
- `release.yml` runs the full CI workflow, including flashback e2e on MySQL 8.0, on the tagged commit, and the builds wait for it (F3). CI runs `go vet` and `go test -race` on every PR (F4), and flashback e2e runs the failed-apply and guard SQL server tests (B5). `docs/production-readiness.md`: 24 MET / 0 PARTIAL / 0 NOT MET (#417, #419).

## v0.35.0

Release date: 2026-10-21

Highlights:

- **Breaking for `analyze --format json`: `report_version` is 4 (#379).** `selection.matched_gtids` is replaced by the interval set `selection.matched_gtid_set` and the count `selection.matched_transactions`, so analyze memory under `--include-gtids`/`--exclude-gtids` grows with the gaps between matched GTIDs, not with matches. More than 100,000 intervals is exit 10 `matched_gtid_intervals`. `compare` and `trend` read v3 and v4 reports.
- `binlogviz schema` prints the JSON Schema of every versioned JSON output, also shipped as `docs/schema/*.json`, and `--tz` selects an IANA display zone (ADR 0017, #255). Without `--tz` output is unchanged.
- `analyze` memory no longer grows with the number of transactions or with the size of one transaction under a GTID filter (#364, #376). The busiest minute and spikes no longer split a minute in two when event timestamps go backwards (#377).
- Text, Markdown, JSON, and HTML list the same key transactions (#352). A flashback script stops on MariaDB with a clear ERROR 1231 and changes nothing.
- Security: built with Go 1.26.10 (GO-2026-6809 and 23 other standard-library advisories) and `mapstructure` v2.4.0 (GO-2025-3787).
- `plan_version` stays 2 and `schema_version` stays 1. Known issues: #399, #400, #403, #404, and #303 (Linux release archives still report an empty commit).

Related notes:

- [v0.35.0 release notes](docs/releases/release-notes-v0.35.0.md)
- [v0.35.0 中文发行说明](docs/releases/release-notes-v0.35.0.zh-CN.md)

### Security

- `github.com/go-viper/mapstructure/v2` v2.2.1 -> v2.4.0 (indirect, through `go-duckdb` v1.8.5, which is unchanged) for GO-2025-3787 (GHSA-fv92-fjc5-jj9h, fixed in v2.3.0) and GHSA-2464-8j7c-4cjm (fixed in v2.4.0): decode errors could include the raw input value. Successful decodes are unchanged; decode error messages no longer echo the value.
- Build with Go 1.26.10. govulncheck reported 24 Go 1.26.1 standard library vulnerabilities reachable from binlogviz, including GO-2026-6809 (`crypto/x509`), GO-2026-6599/6600 (`html/template`), GO-2026-6603/6611/6612/6613/6617 (`net/http`) and GO-2026-6604 (`os`). Building from source requires Go 1.26.10+. No module changes.

### Added

- `binlogviz schema` prints the JSON Schema of every versioned JSON output. The same documents are `docs/schema/*.json` and are packed into the release archive. `--tz` selects an IANA display zone for rendered timestamps. Absent or `UTC` keeps the previous ` UTC` / `Z` spelling, so existing output is unchanged. `report_version` stays 4 (#379), `plan_version` stays 2, and `schema_version` stays 1. A --start or --end value with no zone is read in the --tz zone when --tz is set, including --tz UTC, and in the local timezone of the machine running binlogviz when --tz is not set. An offset or a trailing ` UTC` is that instant. A DST gap or overlap, and an offset past 14:00 or with minutes other than 00, 30, or 45, is exit 3. Snapshot files stay UTC, including `snapshot save`. Compare HTML Minute cells follow `--tz`. `Local` and an unknown zone are exit 3 (ADR 0017, #255).
- Version-matrix fixtures for MySQL 5.7.44, 8.4.11, 9.7.2 and MariaDB 10.11.19, 11.8.9: `analyze` is compared with each server's own `mysqlbinlog -vv` decode, and the flashback boundary (FULL undone, MINIMAL, DDL, missing row metadata and 11.8 generated columns refused) is tested (#366).
- `flashback` warns `mariadb_apply_unsupported` for a MariaDB binlog.

### Changed

- **Breaking for `analyze --format json`: `report_version` is 4 (#379).** `selection.matched_gtids`, one entry per matched transaction, is replaced by `selection.matched_gtid_set`, an interval set (MySQL `uuid:1-4:6-3000000` per server UUID; MariaDB `domain-server-seq` or `domain-server-first..last` per run of sequence numbers, per server, or shared by the servers that write one domain), and `selection.matched_transactions`, the number of matched transaction groups with at least one event in the time and position window, once per group read (a GTID read twice counts twice; a matched DDL group or a group cut by `--stop-position` before its first row counts too, so it can exceed `summary.total_transactions`). `--include-gtids` and `--exclude-gtids` accept MariaDB `d-s-first..last` ranges, so the set can be passed back and selects exactly the matched transactions (#381 QA F1, F2). Reports without GTID selectors change only in `report_version`. `compare` and `trend` read v3 and v4 reports. Before, every matched GTID stayed in memory until the report was written (117-375 bytes per match), so `--exclude-gtids` of one GTID on a 3M-transaction binlog ran out of memory with exit 2; memory now grows with the gaps between matched GTIDs, not with matches. `TestAnalyzeMatchedGTIDSetHeap` in CI covers 1,048,576 vs 262,144 matched transactions with a single-GTID exclude: 92MB more heap before, 13-20KB after (GOMAXPROCS 1 and 8).
- `analyze` and `flashback` with `--include-gtids`/`--exclude-gtids` exit 10 `resource`, `details.reason` `matched_gtid_intervals`, when the matched GTIDs need more than 100,000 separate intervals, instead of growing without bound (#379). The message is localized and gives the number of intervals needed, and `flashback --help` lists the reason. MariaDB servers that alternate in one domain no longer need one interval per transaction. Inserting GTIDs in descending order is no longer quadratic. `compare` and `trend` reject a negative `matched_transactions` as corrupt (exit 5).
- The exit-10 `matched_gtid_intervals` count for MariaDB is the smaller of the per-server and shared counts, taken after the transaction that stopped the run is stored, so writers with gaps between their sequence numbers no longer report the shared cost (two such writers reported 200,002 where 100,001 are needed). The message says a sequence number repeats only when one did; a count that fits but whose form was dropped, and a per-server count after the shared form was dropped, have their own messages, in en and zh-CN.
- `compare` merges MariaDB GTID selectors per domain and server before the scope check, so `0-7-1,0-7-2` and `0-7-1..2` no longer report `incompatible_scope`.
- A MariaDB GTID range with whitespace next to `..` is rejected on both sides (`0-7-1 ..5` was accepted, `0-7-1.. 5` refused); whitespace around a whole token is still ignored.
- `docs/production-readiness.md`: E1 (bounded memory), E2 (a generated 100MB binlog gated on heap and CPU in CI, `TestLargeInputBaseline`), and D5 (JSON Schema and `--tz`) are MET; 20 MET / 1 PARTIAL / 3 NOT MET, 4 of 24 remain.
- A flashback script stops on a MariaDB server at its first statements with ERROR 1231 `binlogviz: flashback apply does not support MariaDB; no rows were changed; ...` and changes nothing, also under `mysql --force`. It used to stop at an unrelated `ERROR 1064` while creating the finish procedure, or with `--force` roll back with `ERROR 1758`. The undo statements from a MariaDB binlog are exact; applying them on MariaDB is not supported.
- The missing-row-metadata refusal on a MariaDB binlog names MariaDB 10.5+ `binlog_row_metadata=FULL` (default `NO_LOG`) instead of MySQL 8.0.14.
- Scripts generated by v0.34.0 or earlier do not carry the MariaDB stop. They still pass `flashback verify` and fail safely on MariaDB the old way (`ERROR 1064`, or `ERROR 1758` with `--force`, no rows changed). Regenerate them with this version to get the clear ERROR 1231 stop.
- Analyze text, Markdown, JSON, and HTML now list the same key transactions: the `--top-transactions` ranking (`AnalysisResult.Transactions`). Text no longer substitutes a separate largest/longest/widest set, and HTML evidence no longer names a transaction outside that list. A listed transaction that is also one of those capped champions keeps the label (`Largest transaction`, `Longest transaction`, `Widest transaction`). This change does not touch the JSON shape: `transactions`, `transactions_listed`, and `transactions_omitted` are unchanged, and `report_version` is 4 only because of #379 (#352, ADR 0012).
- `analyze` memory no longer grows with the number of transactions: per-table and per-minute transaction counts no longer keep a key set, the hot-row map is rebuilt so delete/insert churn cannot grow it, and the apply-delay P95 keeps at most 8192 values in memory and spills the rest to an unlinked temp file (about 8 bytes of temp disk per transaction; it falls back to memory if no temp file can be created). The exact nearest-rank P95 and all analyze output are byte-identical. `TestAnalyzeRetainedHeap` in CI asserts the peak live heap at 100k transactions stays within 256KiB of 25k (#364). If the spilled delays cannot be read back, `analyze` fails with `read spilled apply-delay values` instead of dropping the apply-delay section; `TestAnalyzerFailsWhenSpilledDelaysCannotBeRead` pins this.
- `analyze` and `flashback` with `--include-gtids` or `--exclude-gtids` no longer hold the open transaction in memory. Before, every event of the open transaction was buffered until it closed (about 4.3KB per event), so one transaction of 300k row events ran out of memory and crashed with exit 2. The include/exclude decision is now made from the GTID event that opens the transaction, and events stream through. Output is unchanged. `TestAnalyzeGTIDFilterRetainedHeap` in CI covers 100k vs 25k transactions under a filter and one 300k-event transaction (#376, `docs/gtid-filter-streaming.md`). The matched GTID evidence is bounded too (#379, above).

### Fixed

- `analyze` counts each minute once when event timestamps go backwards. A transaction still open across a minute boundary carries its start time after later commits, and v0.34.1 then opened a second bucket for a minute that already had one, so the minute was listed twice with its rows and transactions split, the busiest minute was undercounted, and spike detection could miss it or warn on a split bucket. Out-of-order events now merge into the existing minute. Row and transaction totals are unchanged; the per-minute timeline, busiest minute, and spike warnings in every format can change for such binlogs (in BinlogQA's 663-file corpus, 11 files lose 36 duplicate minutes, and one MariaDB file drops 9 false spike warnings) (#377).

## v0.34.1

Release date: 2026-10-20

Highlights:

- P1 fix, upgrade if you use filtered flashback: with `--include-table`, `--exclude-table`, `--include-schema`, or `--exclude-schema`, v0.34.0 and earlier checked an in-range DDL against its first-named table only, so a `RENAME TABLE` or `DROP TABLE` that named the selected table later was not refused and the undo could write rows into the wrong table. Every table a DDL names is now checked, and a DDL that cannot be read completely refuses (#368, ADR 0015).
- Every command's `--help` has a runnable example, and tests prove no command prompts or waits on stdin (#365).
- No breaking changes for analyze or unfiltered flashback. `schema_version` 1, `plan_version` 2, `report_version` 3, analyze output, and exit codes are unchanged from v0.34.0. Filtered flashback refuses more ranges.
- Known issue: Linux release archives still report an empty commit (#303).

Related notes:

- [v0.34.1 release notes](docs/releases/release-notes-v0.34.1.md)
- [v0.34.1 中文发行说明](docs/releases/release-notes-v0.34.1.zh-CN.md)

### Added

- Every command's `--help` includes a runnable example (#365, #255). `TestCommandsDoNotPrompt` and `TestNoInteractivePromptAPI` fail when a command prompts or blocks on stdin, and `TestFlashbackPlanRefusalPrintsReasons` checks that `flashback --plan` still prints the refusal on exit 6.

### Fixed

- Flashback under `--include-table`, `--exclude-table`, `--include-schema`, or `--exclude-schema` no longer misses a DDL in range whose selected table is not its first name. `RENAME TABLE rn.t2 TO rn.tmp, rn.t1 TO rn.t2, rn.tmp TO rn.t1` or `DROP TABLE rn.z, rn.t1` with `--include-table rn.t1` exited 0 and the undo wrote the other table's rows into rn.t1 (v0.34.0 and earlier). Every name a DDL uses as a source or a target is now checked, and a DDL the reader cannot read completely refuses (exit 6, `ddl_in_range`). With no table or schema filter the refusal is unchanged (#368, ADR 0015).

## v0.34.0

Release date: 2026-10-20

Highlights:

- ADR 0012 step 5: text, Markdown, JSON, and HTML read one transaction view from `internal/report/view`, and `report.Write` is the only format switch (#353). A listed format with no case returns `unhandled format` instead of rendering text (#356, #354).
- The memory-bound tests measure live heap at fixed points and pass at `GOMAXPROCS=1` (#358, #361, closes #351). `docs/production-readiness.md` is new (#359).
- No breaking changes and no user-visible output change. `schema_version` 1, `plan_version` 2, `report_version` 3, analyze output, flashback scripts, `--help`, and exit codes are unchanged from v0.33.1.
- Known issue: Linux release archives still report an empty commit (#303).

Related notes:

- [v0.34.0 release notes](docs/releases/release-notes-v0.34.0.md)
- [v0.34.0 中文发行说明](docs/releases/release-notes-v0.34.0.zh-CN.md)

### Changed

- Internal: `view.Build` in `internal/report/view` is the only transaction selection. Text, Markdown, JSON, and HTML read that value, and `report.Write` builds it before it dispatches the format (ADR 0012 step 5, #353, #257). Output bytes are unchanged. `scripts/compare-analyze-formats.sh` diffs every analyze format, flashback SQL, and `--plan` for the repository binlogs between two commits.
- Internal: `knownFormats` is the one list `ParseFormat` accepts. The `report.Write` switch has no default arm, so a listed format with no case returns `unhandled format` and writes nothing. `TestWriteRendersEveryKnownFormat` renders every listed value (#356, fixes #354). An unknown `--format` still exits 3 before input is read.

### Fixed

- Tests: `TestGeneratedReviewRSS` reads `/gc/heap/live:bytes` in the review's goroutine instead of a fixed 64MB VmHWM cap, with a 100 bytes/row limit, and fails when the review never reported. `TestVerifyDoesNotBufferTheScript` compares a script with one four times larger and caps the small run's peak at 512KiB. The parallel-parse test in `cmd/binlogviz` passes at `GOMAXPROCS=1` (#358, #361, closes #351). The release binary is unchanged; the test hook in `internal/flashback/review.go` is nil unless a test sets it.

### Added

- `docs/production-readiness.md`: the 24-item production-readiness checklist (#359).

## v0.33.1

Release date: 2026-10-20

Highlights:

- Patch release that closes the #312 follow-ups: `snapshot list` shows an empty `diagnostics_mode` as `(empty)`, `analyze --help` documents the summary DDL cap, README links outside the archive are absolute, and zh-CN `flashback --help` is complete.
- No breaking changes. `schema_version` 1, `plan_version` 2, `report_version` 3, analyze output, and flashback scripts are unchanged from v0.33.0.
- Known issue: Linux release archives still report an empty commit (#303).

Related notes:

- [v0.33.1 release notes](docs/releases/release-notes-v0.33.1.md)
- [v0.33.1 中文发行说明](docs/releases/release-notes-v0.33.1.zh-CN.md)

### Fixed

- `snapshot list` shows a file with `diagnostics_mode` `""` as `(empty)`, keeps its label, created_at, and window, and includes `"diagnostics_mode": ""` in JSON. Readers still refuse that file with exit 9 (#312, ADR 0011).
- `analyze --help` says that `--diagnostics summary` caps `ddl_events` at `--top` and reports `ddl_events_omitted`, and that `--top 0` is the default 10, not unlimited (#312).
- `README.md` and `README_ZH.md` in the release archive link to files the tarball does not ship with GitHub URLs on `main`. Links to files in the archive stay relative (#312).
- zh-CN `flashback --help` translates `--conflict`, `--plan`, `--error-format`, and `-q` (#312).

## v0.33.0

Release date: 2026-10-20

Highlights:

- **Breaking for flashback apply:** v0.32.0 scripts must be regenerated; `flashback verify` exits 6 with `details.reason` `old_format` (#342). Success is the anchored line `binlogviz: undo committed, N statements` (or `... with skips, N applied, M skipped`), not the `mysql` exit code.
- Apply grants on the undo tables are `SELECT, INSERT, UPDATE, DELETE` (#341). Under `PAD_CHAR_TO_FULL_LENGTH` and with `BINARY(n)` keys a keyed undo now matches; one that does not change exactly one row rolls back (#347, #348). A failed apply drops its procedure and prints the real error (#338, #343). Refusals carry `details.reason` (#344).
- `schema_version` 1, `plan_version` 2, `report_version` 3, and analyze output are unchanged.
- Known issue: Linux release archives still report an empty commit (#303).

Related notes:

- [v0.33.0 release notes](docs/releases/release-notes-v0.33.0.md)
- [v0.33.0 中文发行说明](docs/releases/release-notes-v0.33.0.zh-CN.md)

### Changed

- Flashback apply grants on the tables the undo changes are `SELECT, INSERT, UPDATE, DELETE`. v0.32.0 omitted `SELECT`; `UPDATE` and `DELETE ... WHERE` then fail with ERROR 1143 (#341).
- **Breaking:** a flashback script written by v0.32.0 must be regenerated. `flashback verify` exits 6 with `details.reason` `old_format` (#342).
- A failed apply drops the finish procedure it created. Success is `binlogviz: undo committed, N statements` when nothing was skipped, and `binlogviz: undo committed with skips, N applied, M skipped` otherwise. Exit 0 without the matching line is not success. A rolled-back apply prints `binlogviz: undo rolled back, no rows changed` and stderr shows the real errno and message (#338, #343, #347). A kill before the finish `CALL`, or a `CALL` that never enters, can still leave the procedure. `DROP DATABASE IF EXISTS binlogviz` needs `DROP` on `binlogviz.*`.
- `PAD_CHAR_TO_FULL_LENGTH` is removed before `CREATE PROCEDURE`, and a keyed `UPDATE` or `DELETE` undo that does not affect exactly one row rolls the apply back (#347). That includes a no-PK `LIMIT 1` match. The saved `sql_mode` is restored after the apply, including when it fails.
- `BINARY(n)` values in a flashback are padded to n bytes with `0x00`, in `WHERE`, `SET`, and `INSERT`. v0.32.0 wrote the short value, so a keyed undo matched 0 rows (#348). `VARBINARY`, `BLOB`, and `CHAR` are not padded.
- Success, when nothing was skipped, is a line matching `^binlogviz: undo committed, [0-9]+ statements$`. When some rows were skipped it is `^binlogviz: undo committed with skips, [0-9]+ applied, [0-9]+ skipped$`. The marker is `CONCAT` pieces, so the literal is not in the SQL. `mysql --force -v` echoes the statement, and a plain grep of that echo is not a commit. N counts undo statements that changed exactly one row. `--conflict guard` counts 1 row as applied, 0 rows as skipped, and any other count as a rollback. A no-PK `INSERT` undo under `--conflict guard` inserts only when that image is absent, so a second apply skips it. Control characters in a server message are replaced before the rollback line and the stderr copy, so a value cannot forge the commit line. MySQL 5.7 warning 3090 (a deprecated combination `sql_mode`) is not a failure. A published file applied without `verify` does not report `ERROR 0`; the no-commit trailer is the error. `--plan --sql-context off` reports `would_refuse` true with reason `sql_context_off` and exits 6. A stream cut after `COMMIT` leaves the undo committed with no marker.
- `flashback verify` reports an intact v0.31 or v0.32.0 script as `details.reason` `old_format` and says to regenerate it (#342).
- Flashback generation refusals set `details.reason` (`row_metadata`, `row_image`, `column_type`, `row_capture`, `ddl_in_range`, `generated_unknown`, `generated_mismatch`, `generated_row`, `schema_mismatch`, `sql_context_off`) and `details.table` when one table is named. A MySQL 5.7 binlog cannot be undone (#344).
- README exit codes match the CLI (corrupt input is exit 5, a flashback refusal is exit 6). `trend` keeps argument order unless `--order time` is set. `install.sh --help` prints usage (#345).

## v0.32.0

Release date: 2026-10-20

Highlights:

- **Breaking for flashback apply:** ADR 0014 (#332, #337). A failed apply never commits a prefix of the undo: the undo is one XA transaction, so script `BEGIN` / `START TRANSACTION` / DDL cannot commit it, and the finish commits only when every statement succeeded (#328, #329). v0.31.0 scripts do not verify; regenerate them.
- Apply needs `CREATE`, `CREATE ROUTINE`, `ALTER ROUTINE` on `binlogviz.*`, plus `EXECUTE` when `automatic_sp_privileges=0`; `XA_RECOVER_ADMIN` is not needed (#333). A failure before `XA START` stays recorded under `mysql --force`. Each run gets its own `SQL SECURITY INVOKER` finish procedure, so leftovers do not block (#334). `flashback verify --help` usage is fixed (#335). Clean leftovers with `DROP DATABASE IF EXISTS binlogviz`.
- `schema_version` 1, `plan_version` 2, `report_version` 3, and analyze output are unchanged.
- Known issues: some missing-grant paths leave the per-run finish procedure behind (#338); Linux release archives still report an empty commit (#303).

Related notes:

- [v0.32.0 release notes](docs/releases/release-notes-v0.32.0.md)
- [v0.32.0 中文发行说明](docs/releases/release-notes-v0.32.0.zh-CN.md)

### Breaking

- Flashback SQL from v0.31.0 does not verify. Regenerate it. Apply creates the `binlogviz` database if it is absent and a procedure in it, and needs `CREATE`, `CREATE ROUTINE`, and `ALTER ROUTINE` on `binlogviz.*`. The stock `mysql` client is required (`DELIMITER`). `schema_version` stays 1 and `plan_version` stays 2 (#328, #329, #333, ADR 0014).

### Fixed

- `binlogviz flashback verify | mysql --force` no longer commits a prefix of the undo when the target is missing a table or a column (#328). A truncated file followed by another script, `BEGIN`, `START TRANSACTION`, or DDL, and a complete file followed by those under `--force`, no longer commit the undo (#329). The undo is one XA transaction. The finish commits only when every statement succeeded. See ADR 0014.
- The XA apply grant on `binlogviz.*` is `CREATE`, `CREATE ROUTINE`, and `ALTER ROUTINE`. `DROP PROCEDURE IF EXISTS` needs `ALTER ROUTINE` even when the procedure does not exist (ERROR 1370). Under `mysql --force` that 1370 used to be wiped by the following `CREATE PROCEDURE`, and the undo committed; the failure now stays recorded, so a pre-XA error does not commit. `CREATE` on that schema covers `CREATE DATABASE IF NOT EXISTS binlogviz`. `XA RECOVER` is not used, so `XA_RECOVER_ADMIN` is not required. With `automatic_sp_privileges=0`, `CALL` also needs `EXECUTE` on `binlogviz.*`. The same grant works on MySQL 5.7 and 8.0 (#333, ADR 0014).
- `binlogviz flashback verify` gives each apply its own finish procedure, `binlogviz.binlogviz_fb_end_<token>_<nonce>`, and drops that procedure at the end. A leftover routine owned by a `SYSTEM_USER` account (ERROR 1227 on MySQL 8.0) does not block the next apply. MySQL 5.7 has no `SYSTEM_USER` privilege. Clean leftovers with `DROP DATABASE binlogviz`. New scripts create the procedure `SQL SECURITY INVOKER`. `schema_version` stays 1 and `plan_version` stays 2 (#334, ADR 0014).
- `binlogviz flashback verify --help` prints that command's usage. Sibling subcommands were already correct (#335).

## v0.31.0

Release date: 2026-10-20

Highlights:

- **Breaking for flashback apply:** ADR 0013 apply-time integrity (#318, #321). The published undo is one transaction that never commits by itself. `binlogviz flashback verify` checks the digest and emits the conditional `COMMIT`; apply with `binlogviz flashback verify file.sql | mysql`, not `mysql < file`. The SQL is the new sealed format, not byte-compatible with v0.30.0; `plan_version` stays 2.
- Partial, edited, reordered, appended, or truncated scripts are refused by `verify` with exit 6 and commit nothing. Generation exit 8 leaves no applyable prefix. Invalid `BINLOGVIZ_SPILL_BYTES` / `BINLOGVIZ_MEMORY_BYTES` are exit 3.
- `flashback verify` streams: RSS about 34–41 MB on 400 MB+ scripts; a heap ceiling is exit 10 `memory_limit` (#327).
- Known issues: `verify | mysql --force` can commit partial undo when the target lacks a table or column (#328); an implicit commit after a truncated or complete file can commit (#329); Linux release archives still report an empty commit (#303).

Related notes:

- [v0.31.0 release notes](docs/releases/release-notes-v0.31.0.md)
- [v0.31.0 中文发行说明](docs/releases/release-notes-v0.31.0.zh-CN.md)

### Breaking

- Applying a flashback script is a new command (ADR 0013, #318, #321). `mysql < flashback.sql` no longer changes data, including when the file is intact. Apply with `binlogviz flashback verify <file> | mysql --default-character-set=utf8mb4`. The undo is one transaction, not one per original transaction. The SQL is not byte-compatible with v0.30.0. `plan_version` stays 2.
- `BINLOGVIZ_SPILL_BYTES` and `BINLOGVIZ_MEMORY_BYTES`, when set, must be a positive base-10 integer. `abc`, `0`, `-1`, `1MB`, and empty are exit 3 before a binlog is read. Unset still means no spill ceiling, and the memory ceiling stays `GOMEMLIMIT`.

### Fixed

- `binlogviz flashback verify` hashes the undo while it reads and does not load the script into memory (#327). SQL output is emitted from a temp file after the digest matches. A heap ceiling is exit 10 (`memory_limit`). A full disk while writing that temp file is exit 8. Neither is exit 2.
- A flashback script commits nothing unless it is complete and unmodified (#318, #321, ADR 0013). Edited values, a deleted undo statement, reordered statements, appended SQL, and a truncated file are refused by `binlogviz flashback verify` (exit 6) and commit nothing under `mysql`, including `--force`. A token that does not match inside one statement is ERROR 1242, not a silent zero-row update. Generation writes the script to a temp file and copies it to stdout only after that write succeeds, so exit 8 does not leave a prefix that applies.
- `TestGeneratedReviewRSS` skips under `-race`. Its failure text says 64MB.

## v0.30.0

Release date: 2026-10-19

Highlights:

- ADR 0012 steps 1–4: `mysqlexpr`, `schemacatalog`, `guard`, and the flashback planner each live in their own package (#257, #315, #316, #320). Analyze and flashback output stay byte-identical to v0.29.0 on the tip-QA corpora; `report_version` 3 and `plan_version` 2 stay.
- Exit 10 `resource` for flashback spill and memory ceilings (`details.reason` `spill_limit` / `memory_limit`), with `BINLOGVIZ_SPILL_BYTES` (#317, #320). Never exit 2.
- Generated-column review with `--schema-file` streams: on a 1.07 GB binlog that produced a 1.13 GB script, tip RSS is about 128 MB where v0.29.0 OOMed with exit 2 (#317).
- `guard.Seal` / `SealWriter` refuse a digest shorter than 8 bytes instead of panicking (#319).
- Known issues: Linux release archives still report an empty commit (#303); a script truncated by disk full (exit 8) can still partially apply (#321); the guard token does not detect content edits (#318).

Related notes:

- [v0.30.0 release notes](docs/releases/release-notes-v0.30.0.md)
- [v0.30.0 中文发行说明](docs/releases/release-notes-v0.30.0.zh-CN.md)

### Changed

- Internal: the expression evaluator and the schema catalog moved out of `internal/analyzer` into `internal/mysqlexpr` and `internal/schemacatalog` (ADR 0012 steps 1–2, #257, #315). Analyze and flashback output are unchanged. `report_version` and `plan_version` stay.
- Internal: the apply guard moved out of `internal/analyzer` into `internal/guard` (ADR 0012 step 3, #257, #316). Analyze and flashback output are unchanged. `report_version` and `plan_version` stay.
- Internal: the flashback planner moved out of `internal/analyzer` into `internal/flashback` (ADR 0012 step 4, #257, #320). Analyze and flashback output on the tip-QA corpora are byte-identical to v0.29.0, apart from cases that formerly crashed. `report_version` and `plan_version` stay.

### Added

- Flashback exit 10 `resource` (#317, #320, ADR 0012). `details.reason` is `spill_limit` when `BINLOGVIZ_SPILL_BYTES` is a positive byte count and the row spill plus the generated-column review spill grow past it, or `memory_limit` when `HeapAlloc` stays above 90% of `GOMEMLIMIT` after one GC. Unset or non-positive / unparseable `BINLOGVIZ_SPILL_BYTES` means no byte ceiling. A full disk stays exit 8. Exit 10 writes no plan and no script, and is never exit 2. `flashback --help` and the agent usage guide document exit 10, the reason values, and `BINLOGVIZ_SPILL_BYTES` (#322).

### Fixed

- Generated-column review with `--schema-file` streams row images instead of holding them all in memory (#317, #320). On a 1.07 GB binlog that produced a 1.13 GB undo script, tip RSS is about 128 MB; v0.29.0 OOMed with exit 2 around 813 MB. Scripts that completed under v0.29.0 stay byte-identical.
- `guard.Seal` and `guard.SealWriter` return an error for a digest shorter than 8 bytes instead of panicking (#319, #320).

## v0.29.0

Release date: 2026-10-19

Highlights:

- **Breaking for `--diagnostics summary` only:** `diagnostics.ddl_events` is capped at the first `--top` events, and `ddl_events_omitted` counts the rest. Default and `--diagnostics full` output is byte-identical to v0.28.0, and `report_version` stays 3. On a 1.07 GB binlog, summary is 32632 B, down from 42759 B in v0.28.0 (ADR 0011, #308, #311).
- `snapshot list` marks a reduced file, with a new `DIAGNOSTICS` text column and `diagnostics_mode` in JSON. `diagnostics_mode` edge values are pinned, and `--diagnostics ""` exits 3 (#308, #311).
- `--help` examples on six commands, rewritten `flashback --sql-context` help, and an operator and agent usage guide. Release archives now ship both guides plus `README.md` and `README_ZH.md` (#255, #311).
- Known issues: Linux release archives still report an empty commit (#303); #311 P3 follow-ups, including dead relative README links inside the archive (#312); `.github/workflows/README.md` lists the old archive file set until a workflow-scoped fix lands.

Related notes:

- [v0.29.0 release notes](docs/releases/release-notes-v0.29.0.md)
- [v0.29.0 中文发行说明](docs/releases/release-notes-v0.29.0.zh-CN.md)

### Changed

- **Breaking for `--diagnostics summary` only (#308, ADR 0011).** `diagnostics.ddl_events` is the first `--top` events in timeline order (default 10), and `diagnostics.ddl_events_omitted` counts the rest, including 0. v0.28.0 listed every DDL event in summary. `report_version` stays 3: default and `--diagnostics full` JSON are byte-identical, and an added key on the opt-in summary document is not a `report_version` bump (ADR 0010). `full` still lists every DDL event and does not emit `ddl_events_omitted`.

### Added

- `snapshot list` marks a reduced document (`--diagnostics summary` or `off` copied into the snapshot dir) with a `DIAGNOSTICS` column and, in JSON, `diagnostics_mode` on that entry. List still exits 0. `schema_version` stays 1. `snapshot show`, compare, and trend still refuse the file with exit 9 (#308).
- `analyze`, `flashback`, `snapshot`, `compare`, `trend`, and `workflow` `--help` include examples. The analyze and flashback examples are the spike, GTID, `flashback --plan`, `--conflict guard` recipe (#255).
- `docs/agents/USING-BINLOGVIZ.md` (and zh-CN) is the operator and agent usage guide. Release archives include it, plus `README.md` and `README_ZH.md` (#255). The other files in `docs/agents/` stay internal delivery notes.

### Fixed

- An explicitly set `--diagnostics ""` is a usage error (exit 3). The library zero value is still `full` (#308).
- `diagnostics_mode` edge values are pinned and documented: JSON `null` is the same as a missing key, `"full"` is accepted, any other string (including `""`) is refused with exit 9 (`reduced_diagnostics`), and a non-string such as `1` is corrupt (exit 5) (#308).
- `flashback --help` describes `--sql-context` as the undo-SQL flag. `summary` and `full` do not change the script. `off` is refused. The analyze wording about default text, DDL statements, and `--show-patterns` is gone (#255).

## v0.28.0

Release date: 2026-10-19

Highlights:

- `analyze --diagnostics full|summary|off` shrinks `analyze --format json` for agents. The default `full` is unchanged; on a 1.07 GB binlog, stdout is 63042 / 42759 / 22627 bytes (ADR 0011, #282, #307).
- A transaction alert carries its `gtid`, ready for `flashback --include-gtids` (#282, #307).
- Snapshots and workflow artifacts always keep full diagnostics. compare, trend, `snapshot save|show` and workflow resume/`--rerun` refuse a trimmed report with exit 9 (`reduced_diagnostics`) instead of comparing omitted lists as empty (#307).
- No breaking changes: `report_version` 3 and `plan_version` 2 are unchanged. Known issues: Linux release archives still report an empty commit (#303); `--diagnostics` P3 follow-ups (#308).

Related notes:

- [v0.28.0 release notes](docs/releases/release-notes-v0.28.0.md)
- [v0.28.0 中文发行说明](docs/releases/release-notes-v0.28.0.zh-CN.md)

### Added

- `binlogviz analyze --diagnostics full|summary|off` (default `full`) shrinks `analyze --format json`. `summary` keeps coverage, counts, the DDL timeline, open uncommitted groups, and duration buckets, and empties the transaction rankings and the other diagnostics lists already present at the top level. `off` omits `diagnostics`. Text, Markdown, and HTML are unchanged. `report_version` stays 3 (ADR 0011, #282). The flag trims stdout only: a trimmed document carries `diagnostics_mode`, `--snapshot-name` and workflow artifacts always keep full diagnostics, and a trimmed document is refused with exit 9 (`unsupported`, `details.reason: reduced_diagnostics`) by `compare` (files, either side, and snapshots), `trend` (named snapshots, `--baseline-snapshot`, `--from-snapshots`), `snapshot save` and `snapshot show`, and `workflow resume`/`--rerun` when they reuse an analyze artifact, rather than reporting deltas against omitted lists. A report without `diagnostics_mode` compares as before.
- A transaction alert in analyze JSON carries `gtid` when that transaction has one, the same string as `transactions[].gtid`, so an agent can pass it to `flashback --include-gtids` without joining on `txn_key`. `message` and `txn_key` are unchanged. `--detail-store duckdb` keeps the alert GTID too (ADR 0011, #282).

## v0.27.0

Release date: 2026-10-19

Highlights:

- Every JSON output is versioned: `compare`, `trend`, `snapshot` and `workflow` JSON start with `"schema_version": 1`; `analyze` and `flashback --plan` output is unchanged (ADR 0010, #282, #302).
- `workflow status`, `resume` and `clean` refuse a compare or trend artifact with an unknown `schema_version` with exit 9 (#282, #302).
- `binlogviz version` prints the build's git commit, and `version --format json` prints it for agents (#282, #302).
- No breaking changes. Known issue: Linux release archives report an empty commit until the release workflow is updated (#303).

Related notes:

- [v0.27.0 release notes](docs/releases/release-notes-v0.27.0.md)
- [v0.27.0 中文发行说明](docs/releases/release-notes-v0.27.0.zh-CN.md)

### Added

- Every JSON output is versioned. `compare`, `trend`, `snapshot list|show` and `workflow validate|describe|status|clean|export` with `--format json` now start with `"schema_version": 1`; `analyze` keeps `report_version` and `flashback --plan` keeps `plan_version`, and their output is byte-identical. See "JSON Versioning" in docs/reference/output-format.md and ADR 0010 (#282).
- `binlogviz version` prints the git commit of the build, and `binlogviz version --format json` prints `schema_version`, `version`, `commit`, `commit_time`, `modified` and `go_version`, so an agent can confirm which build it drives (#282). The commit comes from the Go build info, or from `-X binlogviz/internal/version.Commit`/`CommitTime` ldflags when the build has none. macOS release archives and builds from a git checkout include it; Linux release archives report `commit: ""` until the release workflow passes those ldflags (ADR 0010 §5, #303).
- `workflow status`, `workflow resume` and `workflow clean` refuse a compare or trend artifact whose `schema_version` this build does not know: exit 9 (`unsupported`, `details.reason: unsupported_artifact_version`), empty stdout, nothing run or deleted. Artifacts without the key (written by v0.26.1 and earlier) still read (#282).
- `scripts/release_smoke.sh` checks that `version --format json` is versioned, and with `BINLOGVIZ_SMOKE_EXPECT_COMMIT=<sha>` or `BINLOGVIZ_SMOKE_REQUIRE_COMMIT=1` fails when the binary does not report that commit (#282).

Not breaking: no key is removed or changed. A consumer that rejects unknown keys will see the new `schema_version`.

## v0.26.1

Release date: 2026-10-17

Highlights:

- `flashback --conflict guard` no longer fails with `ERROR 1062` when a primary key was moved and the old key reused later (#270, #299). No breaking changes.

Related notes:

- [v0.26.1 release notes](docs/releases/release-notes-v0.26.1.md)
- [v0.26.1 中文发行说明](docs/releases/release-notes-v0.26.1.zh-CN.md)

### Fixed

- `flashback --conflict guard` no longer fails with `ERROR 1062` when an UPDATE moved a primary key and a later row reused the old key. The move-back now changes no row, like any other row changed later, and the rest of the block applies; the default `--conflict refuse` still exits 7 for it (#270, #299).

## v0.26.0

Release date: 2026-10-17

Highlights:

- Breaking for scripts: `flashback --plan` is `plan_version` 2. Warnings carry a stable `code`, and exit 6 and exit 7 refusals print the plan with a `refusal` field (#270, #282, #296).
- `flashback --conflict-limit N` sets how many conflicts the plan and the exit 7 details list (#270, #296).

Related notes:

- [v0.26.0 release notes](docs/releases/release-notes-v0.26.0.md)
- [v0.26.0 中文发行说明](docs/releases/release-notes-v0.26.0.zh-CN.md)

### Changed

- **Breaking for scripts: `flashback --plan` is `plan_version` 2 (#270, #282).** Each `warnings` entry is now `{"code", "message"}` with a stable code (`partial_transaction`, `table_definition_missing`, `generated_column_unverified`, `schema_file_db_mismatch`, `schema_file_table_ambiguous`, `schema_file_case_folded`, `schema_file_case_mismatch`) and a message without the localized `warning:` prefix. A refusal now prints the plan too: exit 6 (DDL, non-FULL row image, FLOAT and the other refusals) used to print nothing; now `would_refuse` is true and the new `refusal` field is `{"kind": "refused", "message": ...}`, or `"conflict"` for exit 7. `refusal` is `null` when nothing is refused. Stderr warnings are unchanged.

### Added

- `flashback --conflict-limit N` (default 20, `0` for all) sets how many conflicts `--plan` and the exit 7 error details list, so an operator can review every conflicting key before choosing `--conflict guard` (#270).

## v0.25.0

Release date: 2026-10-17

Highlights:

- Breaking for scripts: every command error has a kind, exit 9 `unsupported` is new, and many failures moved off exit 1 (ADR 0009, #277, #284, #286).
- `workflow clean` deletes only files its ledger attributes, moves them to `.trash`, and refuses untrusted manifests, failed runs and paths outside the root (#287, #288, #289, #290, #291).
- `install.sh` fails closed on checksum problems and missing tools, and defaults to the latest release (#281, #283, #285, #292).
- Real MySQL 8.0 compressed transactions of 16 MiB and up parse, with bounded streaming decompression (#278, #293).

Related notes:

- [v0.25.0 release notes](docs/releases/release-notes-v0.25.0.md)
- [v0.25.0 中文发行说明](docs/releases/release-notes-v0.25.0.zh-CN.md)

### Install

- **`install.sh` no longer fails silently or installs an unverified binary (#285).** A checksum mismatch now prints `checksum mismatch for <archive> (expected …, got …)` and an archive missing from `checksums.txt` prints `no checksum for <archive>`; both exit 1 and install nothing. With no `sha256sum`, `shasum`, or `openssl` the script refuses instead of warning and continuing; `--no-verify` skips the check on purpose. A release that does not exist names the URL and release instead of a bare `curl: (22)`. `--version 0.24.0` (no `v`) is accepted, `--bin-dir` with no value and a malformed `--version` get a clear message, `wget` works when `curl` is missing, replacing an existing install names the old version, and `--dry-run` prints `verify=`.
- The manual tarball snippets in README.md and README_ZH.md resolve the latest release tag instead of hard-coding `v0.24.0`, check the sha256 with `sha256sum -c -` / `shasum -a 256 -c -` so a mismatch prints `FAILED`, and stop before unpacking when it fails. The install-docs test now also rejects pinned `releases/download/vX.Y.Z/` URLs.

### Fixed

- **Real MySQL 8.0 compressed transactions of 16 MiB and up now parse (#278, #293).** With `binlog_transaction_compression=ON`, MySQL writes the uncompressed size of a payload of 16 MiB or more as a 9-byte field, which v0.24.0 refused with exit 5. Decompression is now streamed and bounded: each inner event is checked and released as it is decoded, a payload is handed to `analyze`/`flashback` only after it decodes cleanly (so a payload corrupt at its last event prints nothing and exits 5), and a payload may name at most 65536 distinct tables. On BinlogQA's runs a 33 KB zstd bomb and a 99 KB file declaring ~1 GiB of tiny events both exit 5 at about 30–44 MB peak memory; a 30 MB real MySQL 8.0.36 binlog parses at 95–160 MB. A valid ~1 GiB payload of tiny events takes about 45 s, because it is decompressed twice.
- A compressed transaction payload (`binlog_transaction_compression=ON`) that declares more than 1 GiB uncompressed now fails with a message like `payload declares 1.0 GiB (1073741825 bytes) uncompressed, more than the limit 1.0 GiB (1073741824 bytes)` instead of the misleading `payload header field exceeds the event` (#278). MySQL writes sizes of 2^24 and up as a 9-byte field, which the header check refused. Either way the parse stops with exit 5; only the message changes.

- **P2 (QA r2 on #290): `workflow clean --include-snapshots` trusted `manifest.snapshot_dir`.** Cleaning a restored export moved snapshots in the original snapshot dir, and a forged `snapshot_dir` could move files out of any directory. Clean now takes the snapshot dir only from the new `clean --snapshot-dir` flag or the default, and refuses with exit 6 (`snapshot_dir_mismatch`) when the manifest names a different one. `workflow export` writes `snapshot_dir` as the relative `snapshots`. A ledger snapshot entry must be recorded by its own step (`analyze:<name>` for `<name>.json`), else 5 `untrusted_ledger`.
- `workflow clean --apply` checks every trash target on both sides (artifacts and snapshots) before moving anything, so a refusal leaves nothing half-moved. Exit 8 now names each file and the cause, and clean JSON gains `skip_reasons`.
- The deletion guard test now covers `cmd/binlogviz`, `internal/workflow` and `internal/snapshot`, catches function-value and import aliases, `os.Root` methods and `os/exec`, and checks a reviewed allowlist.

- **P1 #289: `workflow clean` deleted the last good run's outputs and snapshots after a failed re-run.** A failed run rewrites the manifest, so clean's view no longer matched the disk. Clean now uses per-file attribution (ADR 0009 §8). `workflow run`/`resume` append every file they write (path, step, run id, sha256) to `<output_dir>/ledger.jsonl`, and clean deletes only ledger-recorded files whose sha256 still matches and that no current step owns. Everything else is kept and listed in `kept_orphans`; `--force` (new) also deletes unattributed outputs of recorded step kinds. Clean refuses with exit 6 when the latest run did not succeed (`run_not_successful`, not overridable). `--include-snapshots` deletes only snapshots the ledger attributes, never one the workflow did not create.
- **P1 (QA r5 on #290): `workflow clean` could delete files outside the workflow root.** A forged ledger snapshot entry (absolute or `snapshots/../` path with the right sha256) or a symlinked `analyze/`, `compare/` or `trend/` dir made clean delete through it with exit 0. All deletions now go through one primitive that takes the root plus a relative path, refuses `..`, absolute paths and symlinks at every component, and moves files to `<root>/.trash/<id>/` (snapshots: `<snapshot-dir>/.trash/<id>/`) instead of unlinking; clean never empties the trash. Ledger paths are relative only (snapshots are a bare `<name>.json`); anything else is 5 `untrusted_ledger`. A symlinked kind dir is 6 `trust_boundary`, even with `--force`. Symlinked files are never deleted. `workflow run`, `resume` and `clean` take an exclusive lock on `<root>/.lock` (6 `locked`). `workflow export` includes `ledger.jsonl`.
- **Migration:** workflow directories from earlier versions have no ledger, so clean refuses (6, `no_ledger`). Re-run `binlogviz workflow run <plan.yaml>` into the directory to rebuild it, or pass `--force` (it never deletes snapshots).
- Clean JSON gains `force`, `ledger` and `kept_orphans`; `snapshot_orphans` and deleted snapshot entries are snapshot file names relative to the snapshot dir; `--apply` adds `trash_dir` and `snapshot_trash_dir`. The manifest gains `run_id`.
- `workflow export`'s plan warning follows `--error-format json` (one `{"warning":{…}}` line).

- **P1: `workflow clean --apply` deleted every output when the manifest was untrustworthy.** A `{}` manifest, or one with `steps` missing or `[]`, made clean treat every analyze/compare/trend output as orphaned, delete them all and exit 0. Clean (preview and `--apply`) now refuses and deletes nothing: a manifest missing required fields exits 5, and one that records no steps while artifacts exist exits 6, both with `details.reason: untrusted_manifest`. Clean also only considers files of kinds the manifest recorded steps for (ADR 0009 §8).
- `workflow export` with a `{}` manifest exits 5 instead of writing an archive with only index.html and manifest.json. With no recorded steps it warns that artifacts are not included. When plan.yaml is not included it now warns on stderr too, and `--format json` reports `plan_included` (new field).

### Breaking: exit codes for scripts (#277, ADR 0009)

Every command error now has a kind, and some failures changed exit code. Scripts that test `$? -eq 1` or `$? -eq 4` for the cases below must be updated. The JSON error `kind` (`--error-format json`) is the stable contract; see [docs/reference/exit-codes.md](docs/reference/exit-codes.md).

New exit code: **9 `unsupported`**, for format and version limits only.

| Case | Before | After |
|---|---|---|
| `snapshot save` without `--name`, or with an invalid name | 1 | 3 usage |
| `snapshot save` when the snapshot already exists | 1 | 3 usage |
| `snapshot list`/`show`, `workflow status`/`clean`/`export` with an invalid `--format` | 1 | 3 usage |
| `--error-format=` (empty) | 0 (ignored) | 3 usage |
| `--start-position`/`--stop-position` out of range or not on an event boundary | 1 | 3 usage |
| `compare --current-snapshot` without `--baseline-snapshot`, mixed compare modes; `trend` with fewer than 2 snapshots | 1 | 3 usage |
| `workflow resume --rerun` with a bad selector | 1 | 3 usage |
| `snapshot show`/`delete`/`rename` of an unknown snapshot; `trend`/`compare` with a missing snapshot | 1 | 4 input |
| A snapshot or snapshot source that cannot be read (missing, mode 000) | 1 | 4 input |
| `workflow describe`/`validate`/`run`/`status`/`clean`/`export` with a missing plan or output directory | 1 | 4 input |
| `snapshot save` or `compare` with JSON that does not decode | 1 | 5 corrupt |
| A report or snapshot that is valid JSON but lacks required fields (for example `{}`); the message is now "corrupt BinlogViz report: missing required fields" | 1 | 5 corrupt |
| A workflow plan that does not decode, or fails validation (`details.reason: invalid_plan`) | 1 | 5 corrupt |
| A workflow manifest that reads but does not decode (`{bad`) in `resume`/`status`/`clean`/`export` | 1 | 5 corrupt |
| A workflow manifest with none of its fields (`{}`) in `resume` | 1 | 5 corrupt |
| `workflow resume` when plan.yaml changed since the run (`details.reason: plan_changed`) | 1 | 6 refused |
| `workflow resume` when the manifest's `plan_path` is outside the workflow root (`details.reason: trust_boundary`) | 1 | 6 refused |
| `workflow clean` / `export` with a manifest missing `workflow_name` (`{}`) (`details.reason: untrusted_manifest`) | 0 (clean deleted every output) | 5 corrupt |
| `workflow clean` with a manifest that records no steps while artifacts exist (`details.reason: untrusted_manifest`) | 0 (clean deleted every output) | 6 refused |
| `workflow clean` after a failed run (`details.reason: run_not_successful`) | 0 (clean deleted the last good outputs and snapshots, #289) | 6 refused |
| `workflow clean` in a workflow dir without `ledger.jsonl` (`details.reason: no_ledger`; `--force` overrides) | 0 | 6 refused |
| `workflow clean` with a symlinked `analyze/`, `compare/` or `trend/` dir (`details.reason: trust_boundary`, even with `--force`) | 0 (deleted through the symlink) | 6 refused |
| `workflow clean` with a ledger path that is absolute or contains `..` (`details.reason: untrusted_ledger`) | 0 (deleted the target) | 5 corrupt |
| `workflow clean --include-snapshots` when `manifest.snapshot_dir` is not `--snapshot-dir` or the default (`details.reason: snapshot_dir_mismatch`) | 0 (moved files in the manifest's dir) | 6 refused |
| `workflow run` / `resume` / `clean` while another holds `<root>/.lock` (`details.reason: locked`) | ran concurrently | 6 refused |
| `analyze /dev/null`, or empty stdin | 4 | 5 corrupt, the same as an empty file |
| A STATEMENT or MIXED binlog with no ROW images (`analyze`, `flashback`) | 1 | 9 unsupported |
| A report with a `report_version` newer than this build | 1 | 9 unsupported |
| A workflow plan version, or a legacy or newer `manifest_version`, this build cannot run or resume | 1 | 9 unsupported |
| Writing a snapshot, workflow artifact, manifest or export archive fails | 1 | 8 output |

`workflow status` and `workflow export` are read-only: on a `plan_path` outside the workflow root they still exit 0 (status reports the run as not resumable; export skips plan.yaml with a warning).

Exit 1 is now only for failures with no better kind: ADR 0001's open `BEGIN` and unclassified QUERY, and internal errors. A test fails the build if any command error is created without a kind.

## v0.24.0

Release date: 2026-10-15

Highlights:

- ADR 0008: row stream, streaming flashback and typed errors.
- `binlogviz flashback` streams row images through a temp file, so memory no longer grows with the undo set (#258).
- flashback refuses with exit 7 when a selected row was changed again later; `--conflict guard` writes guarded undo SQL and `--plan` prints a JSON plan (#259). A later change inside the selection is not a conflict (#267).
- Typed exit codes (1 error, 2 no_data, 3 usage, 4 input, 5 corrupt, 6 refused, 7 conflict, 8 output) and `--error-format json` / `BINLOGVIZ_ERROR_FORMAT=json` with one JSON line on stderr (#263, #268). See [docs/reference/exit-codes.md](docs/reference/exit-codes.md).
- No progress bar or ANSI escape codes when stderr is not a terminal; `-q`/`--quiet` (#253).
- Credentials, including password hashes, are redacted in flashback messages (#250).
- Top transactions are ranked with a heap, with no quadratic slowdown (#252).
- Event CRC32 is verified and hostile input is bounded before decoding (counts, rows widths, JSON offsets and depth, payload size); corrupt input exits 5 (#271, #272).
- MariaDB 11.4 collation ids and leading QUERY comments (#269).

### Behavior changes

- Several failures that exited 1 now exit 3, 4, 5 or 6; exit 1 is only failures with no other kind.
- flashback can now refuse with exit 7 (conflict).
- Corrupt input exits 5 instead of exit 0 with wrong output or exit 2 after a panic.

### Known gaps

#277, #278, #255, #256, #257, #270.

Related notes:

- [v0.24.0 release notes](docs/releases/release-notes-v0.24.0.md)
- [v0.24.0 中文发行说明](docs/releases/release-notes-v0.24.0.zh-CN.md)

## v0.23.34

Release date: 2026-10-13

Highlights:

- `binlogviz flashback` messages only; generated SQL, exit codes and accept/refuse are unchanged from v0.23.33.
- zh-CN: errors start with `错误：` and case-fold warnings with `警告：`; the remaining English phrases are translated (#227, #244, #246).
- The hand-restore advice for `div_precision_increment` refusals: `SET SESSION div_precision_increment=N` (N defined, with a sensible example), then ``FLUSH TABLES `db`.`tbl` ``, then the INSERT. It says FLUSH TABLES waits for statements still running on the table while new queries queue behind it, and offers a fresh connection instead (#227, #244, #246).
- That advice is printed once per run instead of on every refused column; each refusal stays one line. Refusal stderr is about 31-41% smaller (#246).
- A correct dump whose real increment flashback can't check (for example `10-30`) is told it may be right, not that it is wrong (#243). A column that fits no increment at all gets a plain mismatch lead (#231).

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- flashback cannot tell a correct dump at an uncheckable increment from a wrong dump; such columns are still refused, with the "may be right" wording.
- A column added and then modified or renamed within the parsed binlogs still makes a correct incident-time dump fail with `reordered ... c, c` (fails safe).

Related notes:

- [v0.23.34 release notes](docs/releases/release-notes-v0.23.34.md)
- [v0.23.34 中文发行说明](docs/releases/release-notes-v0.23.34.zh-CN.md)

## v0.23.33

Release date: 2026-10-13

Highlights:

- `binlogviz flashback`: generated columns are checked the way MySQL 8.0 computes them in two more places. `->'$.v[0]'` on a non-array JSON value is the value itself (#237). A `/` inside `DIV`, `%` or `MOD` on DECIMAL keeps MySQL's rounding (#238). Both could give a rare false accept before. More `DIV`/`%` DECIMAL columns are now verified and kept in the script. A few columns that were verified only by luck are now can't-verify (left out with a guard, never accepted wrongly).
- #225: a case-fold refusal names the schema-file table in zh-CN and on every refused table.
- Internal refactors with byte-identical output: schema catalog (#234), guard module (#235), expression evaluator (#236).
- The repository history was rewritten on 2026-10-12. Commit hashes from before that date changed; release tags point at the rewritten commits.

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- [#227](https://github.com/Fanduzi/BinlogVisualizer/issues/227) (remaining): zh-CN refusals still start with the English `Error:` prefix, and `FLUSH TABLES` is not mentioned.
- [#231](https://github.com/Fanduzi/BinlogVisualizer/issues/231): wrong-dump columns that fit no increment often get the increment wording instead of "the dump is wrong". Still refused.
- A column added and then modified or renamed within the parsed binlogs still makes a correct incident-time dump fail with `reordered ... c, c` (fails safe).

Related notes:

- [v0.23.33 release notes](docs/releases/release-notes-v0.23.33.md)
- [v0.23.33 中文发行说明](docs/releases/release-notes-v0.23.33.zh-CN.md)

## v0.23.32

Release date: 2026-10-12

Highlights:

- `binlogviz flashback`: the `div_precision_increment` hint for a refused `/` column (#193) is fast again and names the increments it could not check (#226, part of #227). On a 19.5 MB, 186-table binlog a refused run takes 27.2 s, against 407.7 s on v0.23.29 and about 10 h on v0.23.30/31. Increments that could not be evaluated are listed as not checked instead of being dropped, and the advice now says `--exclude-table` (or `--include-table` listing only the other tables). Accept and refuse decisions and scripts are unchanged.

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- [#225](https://github.com/Fanduzi/BinlogVisualizer/issues/225): the schema-file table label is missing from zh-CN refusals and from every refused folded table after the first. Message only.
- [#227](https://github.com/Fanduzi/BinlogVisualizer/issues/227) (remaining): zh-CN refusals still start with the English `Error:` prefix, and `FLUSH TABLES` is not mentioned.
- [#231](https://github.com/Fanduzi/BinlogVisualizer/issues/231): wrong-dump columns that fit no increment now often get the increment wording instead of "the dump is wrong". Still refused.
- A column added and then modified or renamed within the parsed binlogs still makes a correct incident-time dump fail with `reordered ... c, c` (fails safe).

Related notes:

- [v0.23.32 release notes](docs/releases/release-notes-v0.23.32.md)
- [v0.23.32 中文发行说明](docs/releases/release-notes-v0.23.32.zh-CN.md)

## v0.23.31

Release date: 2026-10-12

Highlights:

- `binlogviz flashback --schema-file`: when a table matched through the letter-case fold is refused, the error names the schema-file table as well as the binlog table, and the fold warning says it assumes the binlog server had `lower_case_table_names=1` or `2` (#215). Accept and refuse decisions and scripts are unchanged.

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- [#225](https://github.com/Fanduzi/BinlogVisualizer/issues/225): the new schema-file table label is missing from zh-CN refusals and from every refused table after the first. Message only; flashback still exits 1.
- [#226](https://github.com/Fanduzi/BinlogVisualizer/issues/226): the #193 `div_precision_increment` hint makes a refused run much slower on large binlogs. Performance only.
- [#227](https://github.com/Fanduzi/BinlogVisualizer/issues/227): the #193 increment range can be cut short or left out. No named increment is wrong.
- A column added and then modified or renamed within the parsed binlogs still makes a correct incident-time dump fail with `reordered ... c, c` (fails safe).

Related notes:

- [v0.23.31 release notes](docs/releases/release-notes-v0.23.31.md)
- [v0.23.31 中文发行说明](docs/releases/release-notes-v0.23.31.zh-CN.md)

## v0.23.30

Release date: 2026-10-10

Highlights:

- `binlogviz flashback --schema-file` names the `div_precision_increment` values that fit when a generated column with `/` is refused (#193). The table is still refused, but the error says the dump may be right and points at `--include-table` / `--exclude-table`, instead of only blaming the dump. Accept and refuse decisions and scripts are unchanged.

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- [#215](https://github.com/Fanduzi/BinlogVisualizer/issues/215): the letter-case fold assumes a `lower_case_table_names=1` or `2` binlog server; a refused folded table is named by its binlog name. Both fail safe.
- A column added and then modified or renamed within the parsed binlogs still makes a correct incident-time dump fail with `reordered ... c, c` (fails safe).
- A `--schema-file-db` warning that conflicts with several `Database:` headers names only the last one.

Related notes:

- [v0.23.30 release notes](docs/releases/release-notes-v0.23.30.md)
- [v0.23.30 中文发行说明](docs/releases/release-notes-v0.23.30.zh-CN.md)

## v0.23.29

Release date: 2026-10-09

Highlights:

- `binlogviz flashback --schema-file` binds more correct dumps (#167). An `ADD COLUMN` from the parsed binlogs whose column is already in the dump with the same definition is treated as already applied, so the incident-time dump is no longer refused with `reordered ... c, c`. Each `Database:` header in a file of joined mysqldump outputs binds the dump that follows it, as `USE` does. When an ambiguous unqualified name leaves several tables without a definition, each one is warned about. Off-timeline dumps and changed definitions are still refused.

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- [#193](https://github.com/Fanduzi/BinlogVisualizer/issues/193): a non-default `div_precision_increment` with `DECIMAL` operands.
- [#215](https://github.com/Fanduzi/BinlogVisualizer/issues/215): the letter-case fold assumes a `lower_case_table_names=1` or `2` binlog server; a refused folded table is named by its binlog name. Both fail safe.
- A column added and then modified or renamed within the parsed binlogs still makes a correct incident-time dump fail with `reordered ... c, c` (fails safe).
- A `--schema-file-db` warning that conflicts with several `Database:` headers names only the last one.

Related notes:

- [v0.23.29 release notes](docs/releases/release-notes-v0.23.29.md)
- [v0.23.29 中文发行说明](docs/releases/release-notes-v0.23.29.zh-CN.md)

## v0.23.28

Release date: 2026-10-09

Highlights:

- `binlogviz flashback --schema-file` now reads a mysqldump `Database:` header whose name has spaces, and uses a dump table whose names differ from the binlog only in letter case when the binlog names are all lower case, as with a `lower_case_table_names=0` dump and a `lower_case_table_names=1` or `2` binlog (#187). A warning names the file table it used, and the rows are still checked against it. A mixed-case binlog name, or two file tables that fold to the same name, is not guessed: the warning names the near miss.

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- [#215](https://github.com/Fanduzi/BinlogVisualizer/issues/215): the letter-case fold assumes an all-lower-case binlog name comes from a `lower_case_table_names=1` or `2` server. On a `lower_case_table_names=0` server with both `t` and `T`, a dump that has only `T` is used for `t`, and the apply guard or flashback refuses a case that v0.23.27 restored. A refused folded table is named by its binlog name, not the file table. Both fail safe.
- [#167](https://github.com/Fanduzi/BinlogVisualizer/issues/167): an `ALTER` in the parsed binlog is applied a second time on top of a schema file that already contains it; joined dumps use only the first `Database:` header.
- [#193](https://github.com/Fanduzi/BinlogVisualizer/issues/193): a non-default `div_precision_increment` with `DECIMAL` operands.

Related notes:

- [v0.23.28 release notes](docs/releases/release-notes-v0.23.28.md)
- [v0.23.28 中文发行说明](docs/releases/release-notes-v0.23.28.zh-CN.md)

## v0.23.27

Release date: 2026-10-09

Highlights:

- The `binlogviz flashback` guard error no longer shows a column that does not exist (#208). A name ending in ` |` could form the ` | ` separator, so the 200-byte cut kept part of that name. Every `|` in a guard label is now shown as `/`; the guard's `SELECT` on stdout and the SQL keep the real names. The guard refuses in the same cases and writes no rows.

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- In the guard error line, a `|` in a column name is shown as `/`, so `a|b` and `a/b` look the same there. stdout and the SQL keep the real names.
- [#167](https://github.com/Fanduzi/BinlogVisualizer/issues/167): an `ALTER` in the parsed binlog is applied a second time on top of a schema file that already contains it; joined dumps use only the first `Database:` header.
- [#187](https://github.com/Fanduzi/BinlogVisualizer/issues/187), [#193](https://github.com/Fanduzi/BinlogVisualizer/issues/193): a `Database:` header with a space and mixed-case names under `lower_case_table_names`; a non-default `div_precision_increment` with `DECIMAL` operands.

Related notes:

- [v0.23.27 release notes](docs/releases/release-notes-v0.23.27.md)
- [v0.23.27 中文发行说明](docs/releases/release-notes-v0.23.27.zh-CN.md)

## v0.23.26

Release date: 2026-10-09

Highlights:

- The `binlogviz flashback` guard error keeps non-ASCII column names (#192). MySQL cuts the `ERROR 1231` value at 200 bytes; the guard now picks whole names by bytes instead of characters, so CJK names are listed instead of falling back to the bare count. When no whole name fits, the value is the count form with no trailing `: `. The guard refuses in the same cases and writes no rows.

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- [#167](https://github.com/Fanduzi/BinlogVisualizer/issues/167): an `ALTER` in the parsed binlog is applied a second time on top of a schema file that already contains it; joined dumps use only the first `Database:` header.
- [#187](https://github.com/Fanduzi/BinlogVisualizer/issues/187), [#193](https://github.com/Fanduzi/BinlogVisualizer/issues/193): a `Database:` header with a space and mixed-case names under `lower_case_table_names`; a non-default `div_precision_increment` with `DECIMAL` operands.
- [#208](https://github.com/Fanduzi/BinlogVisualizer/issues/208): a column name ending in ` |` can be cut mid-name in the guard error. Cosmetic; the guard still refuses and writes no rows.

Related notes:

- [v0.23.26 release notes](docs/releases/release-notes-v0.23.26.md)
- [v0.23.26 中文发行说明](docs/releases/release-notes-v0.23.26.zh-CN.md)

## v0.23.25

Release date: 2026-10-09

Highlights:

- `binlogviz flashback` restores rows written by a non-strict session when the script is applied in a strict one (#180). A zero month or day in a `DATE`, `DATETIME` or `TIMESTAMP` no longer stops apply at `ERROR 1292`, and a left-out generated column such as `a / b` written with `b` = 0 no longer stops it at `ERROR 1365`. Only that statement drops `NO_ZERO_DATE` and `NO_ZERO_IN_DATE`, or `ERROR_FOR_DIVISION_BY_ZERO`, plus `TRADITIONAL`, and the saved `@@SESSION.sql_mode` is restored right after it. Strict mode stays on, so a value that does not fit the target still fails.

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- [#167](https://github.com/Fanduzi/BinlogVisualizer/issues/167): an `ALTER` in the parsed binlog is applied a second time on top of a schema file that already contains it; joined dumps use only the first `Database:` header.
- [#187](https://github.com/Fanduzi/BinlogVisualizer/issues/187), [#192](https://github.com/Fanduzi/BinlogVisualizer/issues/192), [#193](https://github.com/Fanduzi/BinlogVisualizer/issues/193): a `Database:` header with a space and mixed-case names under `lower_case_table_names`; non-ASCII column names in the guard error; a non-default `div_precision_increment` with `DECIMAL` operands.

Related notes:

- [v0.23.25 release notes](docs/releases/release-notes-v0.23.25.md)
- [v0.23.25 中文发行说明](docs/releases/release-notes-v0.23.25.zh-CN.md)

## v0.23.24

Release date: 2026-10-09

Highlights:

- `binlogviz flashback` closes the last ways a guarded script could still write wrong rows after its guard failed (#197, #191). `analyze` output and scripts without a guard are unchanged from v0.23.23. Details follow.
- `binlogviz flashback` binds the apply guard to the script. The guard sets `@binlogviz_ok` to a token derived from the script text only on a match, each block unlocks only with that token, and every undo statement checks it (`INSERT ... SELECT ... FROM DUAL WHERE @binlogviz_ok <=> '<token>'`, `AND @binlogviz_ok <=> '<token>'` in `UPDATE`/`DELETE`). A header-less block pasted after another, correct script in the same session no longer writes (`ERROR 1792`), and when an interactive client reconnects in the middle of a block, the rest of that block changes no row. The same holds inside `XA START`. Fixes #197. A script applied in a session that is already read-only, for example after a failed guard, now stops at its own guard with `binlogviz: this session is already read-only so the script cannot write. Disconnect and apply the script again in a new session`, and a mismatch prints that the session is now read-only and what to do. Fixes #191. Scripts without a guard are unchanged.

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- On a correct target, a reconnect in the middle of a block leaves that block not applied (earlier statements roll back, the rest change nothing). Resume from that block, with the header, in a new session.
- [#167](https://github.com/Fanduzi/BinlogVisualizer/issues/167): an `ALTER` in the parsed binlog is applied a second time on top of a schema file that already contains it; joined dumps use only the first `Database:` header.
- [#180](https://github.com/Fanduzi/BinlogVisualizer/issues/180): rows written by a non-strict session can fail under a strict session (`ERROR 1292`, `ERROR 1365`). Apply with the original session's `sql_mode`.
- [#187](https://github.com/Fanduzi/BinlogVisualizer/issues/187), [#192](https://github.com/Fanduzi/BinlogVisualizer/issues/192), [#193](https://github.com/Fanduzi/BinlogVisualizer/issues/193): a `Database:` header with a space and mixed-case names under `lower_case_table_names`; non-ASCII column names in the guard error; a non-default `div_precision_increment` with `DECIMAL` operands.
- Resuming after a failed apply: keep the header, delete only the blocks above the failed one, and run the header plus the failed block and everything after it in a new session.

Related notes:

- [v0.23.24 release notes](docs/releases/release-notes-v0.23.24.md)
- [v0.23.24 中文发行说明](docs/releases/release-notes-v0.23.24.zh-CN.md)

## v0.23.23

Release date: 2026-10-09

Highlights:

- `binlogviz flashback` hardening. A correct incident-time `--schema-file` is accepted for more generated-column expressions (#166, #178, #179, #182), a wrong one is refused or stopped by an apply-time guard (#183, #184, #186), and that guard fails closed on MySQL 5.7+, MariaDB 10.2+, older servers, and a server that refuses `PREPARE` (#190, #194, #195, #196). `analyze` output is unchanged from v0.23.22. Details follow.
- The `binlogviz flashback` guard fails closed. It locks the session with `SET SESSION TRANSACTION READ ONLY`, which names no server variable, and switches it back only when the check ran in that session, every column matched, and the server is supported. MariaDB 10.x–11.0, which has no `transaction_read_only`, is now locked: a wrong schema file applied with `mysql --force` writes no rows and leaves the GTID unchanged (Fixes #194). MySQL 5.6 and MariaDB 10.1 fail the guard with `binlogviz: target server is older than MySQL 5.7.0 or MariaDB 10.2 and is not supported for apply` and stay read-only (Fixes #195). A server that refuses `PREPARE` (`max_prepared_stmt_count`) stays read-only instead of writing; on a correct target that stops the apply at `ERROR 1461`. Each transaction block locks again before it starts. A block run without the header, or after a reconnect, stays read-only only in a fresh session, one that has not run a matching guard. Known limitations, #197: a header-less block pasted after a correct script in the same session still writes with exit 0, and an interactive client that reconnects in the middle of a block lets the rest of that block commit. Batch `mysql --force` is not affected. The prepared statements are named `binlogviz_fb_*_x9q` (Fixes #196). A match leaves the session read-only flag as it was. Apply is supported on MySQL 5.7 and newer and MariaDB 10.2 and newer.
- Applying a `binlogviz flashback` script no longer changes rows when the schema file marks a real column as generated and the client continues after the guard error. The guard prints every mismatched column, commits, and sets the session read-only, so `mysql --force`, an interactive `source` or paste, `mysqlsh --force`, `mysqlsh --interactive`, and a GUI runner set to continue on error fail every later write with `ERROR 1792`. Disconnect, fix the schema file, and apply again in a new session. A new session is not read-only. The error line itself lists every mismatched column; a long list shows the count and the first names. A refusal example prints `ENUM` and `SET` labels from the schema file. A target column that is generated with a different expression still passes the guard, and MySQL recomputes it. A script whose schema file matches the target restores the same bytes and leaves the session read-only flag as it was. Fixes #183. Fixes #186.
- `binlogviz flashback` accepts a correct incident-time `--schema-file` when a generated column is `DECIMAL(p,s)`, or an integer, computed with `+`, `-`, `*`, `/`, `DIV`, `%`, or `MOD`. Division uses MySQL 8.0's width at the default `div_precision_increment` of 4: integer operands keep 9 fractional digits, the extra remainder is cut off, and assignment rounds half away from zero to the column scale. An intermediate product, sum, or quotient is not rounded to fit 30 fractional digits or 65 digits of precision. Past either limit, a DECIMAL target is unverified. An integer target rounds an exact product once. `5 / 2` in `DECIMAL(40,4)` is `2.5000`. `1 / 7` in `DECIMAL(40,9)` is `0.142857142`. `(1 / 10000000000) * 10000000000` is `0`. A logged value that contradicts that result still exits 1 and prints no SQL. That includes values written with `div_precision_increment = 0` (`5 / 2` stored as `2.0000`, or as the integer `2`), because the binlog does not record the variable and treating the truncation as unverifiable would also accept `DIV` written as `/`. A result that does not fit the column is not a match. When the logged value is the endpoint a non-strict `sql_mode` stores (`TINYINT` `127` or `-128`, `DECIMAL(4,2)` `99.99`), the column is unverified: stderr warns and the header says it was not verified. Any other logged value is refused. Fixes #179.
- `binlogviz flashback` checks a schema-file generated column against the logged row images before omitting it. `UPPER`, `LOWER`, `CONCAT`, `CONCAT_WS`, `LENGTH` / `CHAR_LENGTH`, and simple JSON extraction (`->`, `->>`, `JSON_EXTRACT`, `JSON_UNQUOTE` with a constant path) are evaluated, together with integer `+`, `-`, `*`, `/`, `DIV`, `%`, and `MOD`. Integer `/` is rounded the way MySQL assigns to an integer, half away from zero (`5 / 2` is `3`, `-5 / 2` is `-3`). A logged value that is not the expression exits 1 and prints no SQL, including when every referenced column is unchanged and the generated column changes. The error names the table, column, expression, and one example row. That example prints printable text for a text charset and keeps the hex literal for binary or non-printable bytes. Every contradicting table and column is named in that one error. An expression that cannot be modelled exactly is unverifiable: it is not a match and not a mismatch. That column is omitted with no flag, stderr warns once, and the script header says the guard checks the target. For every schema-file generated column the script omits, one guard after the three `SET` lines and before the first transaction reads `information_schema.COLUMNS.EXTRA`. Apply fails before any transaction when the column is not `STORED GENERATED` or `VIRTUAL GENERATED`. The error says the schema file does not match the target and lists every mismatched `db.table.column`. A no-primary-key `WHERE` keeps generated columns, so an INSERT undo does not delete a different duplicate row. `ascii` decodes when every byte is below 0x80; an unknown or undecodable charset is unverifiable. JSON `->>` of null is the text `null`. JSON decimals and doubles unquote as MySQL prints them, and JSON `1` is not equal to `1.0`. `UPPER` maps `µ` to `Μ`. `ENUM`/`SET`, `DECIMAL` scale, and `TIME`/`DATETIME` fractional seconds are checked when the type is known; `TIMESTAMP` in a string function stays unverifiable. A backslash inside a quoted expression, including `\'`, parses. A real column whose logged values happen to equal a checked expression can still be omitted, and the guard stops apply. If the live column was altered to generated after the incident, the original value cannot be written back. Fixes #178. Documented, not changed: a row written under a non-strict `sql_mode` (a zero date, or a generated `a/b` with `b` = 0) can fail to apply under a strict session with `ERROR 1292` or `ERROR 1365` after earlier transactions committed. Apply with the original session's `sql_mode` (#180).
- `binlogviz flashback` drops `TRADITIONAL` as well as `STRICT_TRANS_TABLES` and `STRICT_ALL_TABLES` for the one statement that writes an `ENUM` index of 0, then restores the saved `@@SESSION.sql_mode`. `sql_mode=TRADITIONAL` no longer expands back to strict mode, so that statement does not stop at `ERROR 1265`. An empty `sql_mode` and a session that started with `NO_BACKSLASH_ESCAPES` still restore the row. Fixes #168.

### Known limitations

Review a flashback script, test it, and apply it in a single new session on the primary, with the script header. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- [#197](https://github.com/Fanduzi/BinlogVisualizer/issues/197): a header-less block pasted into a session that already applied a correct script still writes, with exit 0, and an interactive client that reconnects in the middle of a block commits the rest of that block (see also [#191](https://github.com/Fanduzi/BinlogVisualizer/issues/191)). Batch `mysql --force` is not affected.
- [#167](https://github.com/Fanduzi/BinlogVisualizer/issues/167): an `ALTER` in the parsed binlog is applied a second time on top of a schema file that already contains it; joined dumps use only the first `Database:` header.
- [#180](https://github.com/Fanduzi/BinlogVisualizer/issues/180): rows written by a non-strict session can fail under a strict session (`ERROR 1292`, `ERROR 1365`). Apply with the original session's `sql_mode`.
- [#187](https://github.com/Fanduzi/BinlogVisualizer/issues/187), [#192](https://github.com/Fanduzi/BinlogVisualizer/issues/192), [#193](https://github.com/Fanduzi/BinlogVisualizer/issues/193): a `Database:` header with a space and mixed-case names under `lower_case_table_names`; non-ASCII column names in the guard error; a non-default `div_precision_increment` with `DECIMAL` operands.
- Resuming after a failed apply: keep the header, delete only the blocks above the failed one, and run the header plus the failed block and everything after it in a new session.

Related notes:

- [v0.23.23 release notes](docs/releases/release-notes-v0.23.23.md)
- [v0.23.23 中文发行说明](docs/releases/release-notes-v0.23.23.zh-CN.md)

## v0.23.22

Release date: 2026-10-08

Highlights:

- New command `binlogviz flashback` (#153) prints SQL that undoes selected DELETE, UPDATE, and INSERT row changes from a MySQL 8 binlog, without connecting to a database. It restores exactly or refuses before printing any SQL. Fixes from pre-release dogfooding are folded in: #154, #155, #156, #158, #159, #161, #162, #163, #165, #170, and #171. #173 fixes the resume-after-failure steps (keep the `SET` header). The CI job `flashback e2e` runs the checksum round trip (`TestFlashbackRoundTripMySQL80`) and a numeric oracle (`TestNumericDecodeMySQL80`) on MySQL 8.0.46. The oracle compares `analyze --show-rows` with `mysqlbinlog -vv` for every integer width signed, unsigned, and `ZEROFILL`, `DECIMAL(10,0)` to `DECIMAL(65,30)`, `BIT(1)` to `BIT(64)`, `FLOAT`, `DOUBLE`, and `YEAR`, `ENUM`, and `SET` placed before numeric columns. Details follow.
- `binlogviz flashback`, `analyze --show-rows`, and Hot Rows read a `MEDIUMINT` as 24 bits. go-mysql sign-extends the 3-byte value to int32, and a uint32 conversion kept that sign byte, so an unsigned value at or above `8388608` was wrong (`9000000` became `4287190080`, `8388608` became `4286578688`, `16777215` became `4294967295`, `12000000` became `4290190080`). The unsigned reading is the low 24 bits. That is the flashback literal, the `--show-rows` text and JSON cell, and the Hot Rows primary-key label, including a row inside a compressed transaction (`binlog_transaction_compression=ON`). A `DECIMAL` is printed in full; strings and blobs still stop at 64 bytes. A `FLOAT` whose shortest decimal sits above the largest finite float32 (`3.4028235e+38`) is printed as `<FLOAT>`, not as a number MySQL rejects. `FLOAT` and `DOUBLE` are still refused by flashback. `BIT(1)` through `BIT(64)` is the unsigned integer in `--show-rows` and a `b'...'` literal of that width in flashback, including a compressed transaction, and the checksum round trip matches. This is a fix (#170). Every `analyze` output change from v0.23.21 is listed under "`analyze` output changes from v0.23.21" below. A live MySQL 8.0 numeric matrix covers every integer and numeric type, signed and unsigned, `ZEROFILL`, several `DECIMAL` precisions, `FLOAT`, `DOUBLE`, `BIT(1)` through `BIT(64)`, and `YEAR`, with `YEAR`, `ENUM`, and `SET` placed before the numeric columns.
- `binlogviz flashback` and `analyze --show-rows` read the TABLE_MAP SIGNEDNESS bitmap the way MySQL writes it. YEAR and the old DECIMAL type count as numeric (`has_signedess_information_type` in `sql/field_common_properties.h`), so a YEAR column before `INT`, `BIGINT`, `TINYINT`, `SMALLINT`, `MEDIUMINT`, `DECIMAL`, `FLOAT`, or `DOUBLE` no longer shifts the signedness of every following numeric column. `4000000000` stays `4000000000` and `18446744073709551615` stays `18446744073709551615`, including a row inside a compressed transaction (`binlog_transaction_compression=ON`). `--schema-file` uses the same bitmap, so a YEAR before `INT UNSIGNED` matches a correct schema file. This is a fix (#165). `analyze` text, Markdown, JSON, and HTML stay byte-identical on every existing fixture that does not have this layout. On a YEAR-then-unsigned table, `--show-rows` prints the correct values, and Hot Rows key labels in the default analyze output change with them (`id=-294967296` becomes `id=4000000000`).
- `binlogviz flashback` checks `--schema-file` against the binlog `TABLE_MAP` for every selected row: column count, names, order, and, where the binlog has them, type, signedness, charset, `ENUM`/`SET` members, decimal precision, and fractional seconds. A mismatch names the table and the columns and prints no SQL. That includes a generated flag whose logged values are not the expression, and an expression that cannot be checked. The file must describe the table as it was at incident time. A `CREATE` in the parsed files replaces the file for that table. An `ALTER` in the parsed files, including one excluded from the undo, updates the definition used for later events; an `ALTER` inside the selected range still refuses. A plain `mysqldump --no-data db` dump needs no `USE`: the database is the `-- Host: ... Database:` header, `--schema-file-db`, or the only schema of that table in the binlog. Several `SHOW CREATE TABLE` results may share one file with no `;` between them. When the database is ambiguous, flashback warns and does not use that definition. An `ENUM` index of `0` is restored by saving `@@SESSION.sql_mode`, dropping `STRICT_TRANS_TABLES` and `STRICT_ALL_TABLES` for that statement only, and restoring the saved mode. `analyze` output is unchanged.
- `binlogviz flashback` omits generated columns when `--schema-file` supplies the definition (`mysqldump --no-data`, or `SHOW CREATE TABLE` after `USE`, including `mysql --batch` output), including when the incident binlog has no `CREATE TABLE`. MySQL 8 `TABLE_MAP` optional metadata does not mark generated columns, and a `FULL` row image stores both virtual and stored values, so the binlog alone cannot tell them apart. A selected table with no definition still prints SQL and writes a stderr warning that names the table, says generated columns cannot be ruled out, and says applying it can stop at `ERROR 3105` with earlier transactions already committed. A definition that was seen and cannot be read still refuses and prints no SQL. JSON inside a transaction recorded with `binlog_transaction_compression=ON` is restored from the binary document. `ENUM` is the member index and `SET` is the bitmask, so a `latin1` or `gbk` value restores exactly under strict and non-strict `sql_mode`. `flashback --help` says undo for `--include-schema` and `--include-table`, and `--lang zh-CN` translates the position and GTID flags and the usage headings. On MySQL 8.0, checksums match the pre-incident state for a generated-column table restored from the incident binlog plus `--schema-file`, a JSON table restored from a compressed transaction, and `latin1`/`gbk` `ENUM`/`SET` columns restored under both `sql_mode`s. `analyze` output is unchanged.
- `binlogviz flashback` restores JSON from the binary document, so a decimal stays a decimal (`9.99`, `CAST('9.99' AS DECIMAL(11,2))`, `10.0`), a datetime stays `CAST(... AS DATETIME(6))`, and `-0.0` keeps its sign. A JSON value that cannot be represented exactly is refused with the table and column, and no SQL. Non-`utf8mb4` character columns are charset introducers and raw bytes (`_latin1 0xE9`, `_utf16 0x00410042`); an unknown collation is refused the same way. Virtual and stored generated columns are omitted from `INSERT` and `UPDATE` assignments, and from a no-primary-key `WHERE` when a base column remains, using `CREATE` and `ALTER` in the parsed files (including `--exclude-gtids`). A definition that cannot be read refuses the table before any SQL is printed. A table or `--dml` filter that undoes only part of a transaction prints a warning on stderr. `flashback --help` says which ROW kinds are undone, and `--lang zh-CN` translates that help. On MySQL 8.0.46, checksums of `shop.wide`, `shop.heap`, a JSON document table, a primary-key-less JSON table, `latin1`/`utf16` columns, and a table with virtual and stored generated columns match the pre-incident state after the generated script is applied. `analyze` output is unchanged. See `docs/concept/limitations.md` for cascade children, triggers, later overwrites, partial transactions, and applying on the primary.
- `binlogviz flashback` prints SQL that undoes selected ROW changes, without connecting to a database. A DELETE becomes `INSERT` of the before-image, an INSERT becomes `DELETE`, and an UPDATE restores the before-image, matching the after-image primary key. Statements are in reverse binlog order, one `START TRANSACTION` / `COMMIT` per original transaction, with a comment for the original GTID (or `GTID unavailable`) and `file:start-position`. Selectors are the same as `analyze`: table, schema, `--dml`, time, position, and GTID. Requires `binlog_row_metadata=FULL` and `binlog_row_image=FULL`. A table with no primary key is matched on every column with `LIMIT 1`, and the statement says so. Missing names, an incomplete image, a column that cannot be rendered exactly (`FLOAT`, `DOUBLE`, `GEOMETRY`, `VECTOR`, and the other cases in `docs/concept/limitations.md`), DDL in the selected range, or `--sql-context off` exits 1 with one `Error:` line and no SQL. Nothing selected is the same exit 2 as `analyze`. `analyze` text, Markdown, JSON, and HTML are unchanged when flashback is not used. On MySQL 8.0.46, checksums of `shop.wide` and `shop.heap` match the pre-incident state after a bad DELETE, a multi-row UPDATE (including a primary-key change), and an INSERT batch are undone from the incident binlog alone.

`analyze` output changes from v0.23.21:

These are corrected values. Each new value matches `mysqlbinlog -vv`. Fixtures that contain none of these types are byte-identical to v0.23.21, `FLOAT` and `DOUBLE` output is unchanged, and exit codes are unchanged.

- YEAR before an unsigned or signed numeric column (#165): `--show-rows` values and Hot Rows key labels. Examples: `-1` becomes `255` for `TINYINT UNSIGNED`, `-1` becomes `18446744073709551615` for `BIGINT UNSIGNED`, and the Hot Rows label `id=-294967296` becomes `id=4000000000`.
- `MEDIUMINT UNSIGNED` at or above `8388608` (2^23), including `ZEROFILL` (#170): `--show-rows` values and Hot Rows key labels. `4286578688` becomes `8388608`, `4294967295` becomes `16777215`, and `id=4287190080` becomes `id=9000000`.
- Hot Rows primary-key labels and ordering in the default text, Markdown, JSON, and HTML output. The label is corrected for the two cases above and for a `BIT(64)` primary key with the high bit set (`b=-1 (18446744073709551615)` becomes `b=18446744073709551615`, and `b=-9223372036854775808 (9223372036854775808)` becomes `b=9223372036854775808`). Rows that are ranked by their key move with the corrected label, together with their first and last GTID and position.
- `BIT(64)` values with the high bit set under `--show-rows`: `-1 (18446744073709551615)` becomes `18446744073709551615`.
- `DECIMAL` values longer than 64 bytes under `--show-rows` are printed in full instead of `... [truncated: 64 of 66 bytes]`.

### Known limitations

Review a flashback script, test it, and apply it in a single session on the primary. A statement that fails leaves earlier transactions in the script committed. See `docs/concept/limitations.md`.

- [#166](https://github.com/Fanduzi/BinlogVisualizer/issues/166): a correct `--schema-file` is refused when a generated column uses an expression the checker cannot verify (JSON extraction, `UPPER`, `CONCAT`, `DIV`, and `/` when MySQL rounded the result). Omitting `--schema-file` still assigns that column, and apply stops at `ERROR 3105` with earlier transactions already committed. Pass the binlog that holds `CREATE TABLE` (or a later `ALTER`) and select the incident with `--include-gtids`, or delete the generated columns from the script. `--include-table` / `--exclude-table` only skips the table.
- [#167](https://github.com/Fanduzi/BinlogVisualizer/issues/167): an `ALTER` in the parsed binlog is applied a second time on top of a schema file that already contains it. The error lists the same column twice (`reordered (schema file ...; binlog ...)`, `id, a, b, c, c`). Use a dump taken before that `ALTER`, or leave out the binlog file that holds it. Joined dumps need `USE db;` before each one, or one flashback per database with `--schema-file-db` and that database's own dump file. A per-database run against the joined file refuses or warns and does not use the definition (fails safe, does not restore). An ambiguous name needs `USE` or a qualified table.
- [#168](https://github.com/Fanduzi/BinlogVisualizer/issues/168): restoring `ENUM` index 0 under `sql_mode=TRADITIONAL` fails with `ERROR 1265`. `SELECT @@SESSION.sql_mode` contains `TRADITIONAL`, and the script contains `@binlogviz_sql_mode`. Set the session to `STRICT_TRANS_TABLES,STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION` (TRADITIONAL without the `TRADITIONAL` token). An outer transaction does not help: each original transaction has its own `START TRANSACTION`, which commits implicitly.
- Resuming after a failed apply: blocks above the failure are already committed, and blocks below it are not. The script is in reverse binlog order. Re-running the whole script duplicates rows in a table with no primary key (`ERROR 1062` on a primary key). Keep the header (`SET NAMES`, `SET time_zone = '+00:00'`, `SET SESSION sql_mode`, every line before the first `-- gtid:`), delete only the transaction blocks above the failed one, and run the header plus the failed block and everything after it in a new session. Without the header, `TIMESTAMP` values are restored shifted by the session time zone and apply still exits 0 (#173). The failed block is the last `-- gtid:` line at or before the line number in the client error. Do not re-run a transaction that already committed.

Related notes:

- [v0.23.22 release notes](docs/releases/release-notes-v0.23.22.md)
- [v0.23.22 中文发行说明](docs/releases/release-notes-v0.23.22.zh-CN.md)

## v0.23.21

Release date: 2026-10-07

Highlights:

- `binlogviz analyze` ranks Hot Rows: the primary keys touched by the most UPDATE and DELETE row images, in text, Markdown, JSON, and HTML. Each entry has the touch count, distinct transactions, first and last event time, and the GTID plus file:byte of the first and last transaction. Identity comes only from MySQL 8 `binlog_row_metadata=FULL`. When the key is not in the binlog, the report says hot-row tracking is unavailable for that table and does not guess from column `@1`. Tables with no primary key are not ranked. `--top` limits the section; `--top-rows` overrides it (`0` keeps every tracked key). `--sql-context off` hides the key values and keeps the counts. Tracking keeps at most 8192 primary keys. A new key after that replaces the least-touched key; a row that inherited a dropped count is marked approximate. On `mysql-8.0.46-hot-rows-full.binlog`, `shop.counters` `id=7` has 7 touches across 6 transactions. Exit codes are unchanged.

Related notes:

- [v0.23.21 release notes](docs/releases/release-notes-v0.23.21.md)
- [v0.23.21 中文发行说明](docs/releases/release-notes-v0.23.21.zh-CN.md)

## v0.23.20

Release date: 2026-10-07

Highlights:

- `binlogviz analyze` reports replica apply delay from MySQL 8 `original_commit_timestamp` and `immediate_commit_timestamp`, after Busiest Minutes, in text, Markdown, and HTML. `--lang zh-CN` translates the section. JSON adds optional `replica_apply_delay`. On `mysql-8.0.46-replica-apply.binlog` the max delay is 5426519 µs (5.426519s), p95 is 5208595 µs (5.208595s), the peak minute is 2026-10-07 11:41:00 UTC, and the slowest transaction is `11458b63-c244-11f1-a0d2-822b383dbcd0:7` at byte 197 (`shop.audit`, 1 row). The lead sentence assumes the source and replica clocks agree and is not a finding. A source file where the two timestamps are equal says so in one line; JSON `origin` is `source` and `max_delay_us` is 0, with no transaction ranking. Missing timestamps print `commit timestamps unavailable`, omit `replica_apply_delay`, and never fake a delay of 0. There is no new flag. Exit codes are unchanged.

Related notes:

- [v0.23.20 release notes](docs/releases/release-notes-v0.23.20.md)
- [v0.23.20 中文发行说明](docs/releases/release-notes-v0.23.20.zh-CN.md)

## v0.23.19

Release date: 2026-10-07

Highlights:

- DDL Timeline names the transaction that holds each DDL. `diagnostics.ddl_events[].gtid` is set when the binlog has one (MySQL `uuid:seq` or MariaDB `domain-server-seq`) and omitted, with `GTID unavailable`, when GTID is off or anonymous. The file and byte are where that transaction starts: the GTID event start when one exists, not the Query event and not `end_log_pos`. `position_start` and `position_end` stay the Query event. The timeline prints copy-ready `mysqlbinlog --stop-position=<N> <file>` and, when a GTID exists, `BinlogServer stop_gtid=<gtid>`. That stop replays earlier events and excludes this DDL. On `mysql-8.0.46-drop-table.binlog`, `DROP TABLE shop.orders` is `4d8275bc-c221-11f1-a25e-822b383dbcd0:2` at byte 523. `server_id`, `thread_id`, and `user@host` appear only when the DDL event recorded them. `--sql-context off` still drops the statement. There is no new flag. Exit codes are unchanged. JSON fields are additive. Pairs with BinlogServer v0.5.54 `stop_gtid`.

Related notes:

- [v0.23.19 release notes](docs/releases/release-notes-v0.23.19.md)
- [v0.23.19 中文发行说明](docs/releases/release-notes-v0.23.19.zh-CN.md)

## v0.23.18

Release date: 2026-10-07

Highlights:

- `binlogviz analyze` names the tables that produced each busiest minute in text, Markdown, and HTML. On `mysql-8.0.46-busiest-minute.binlog`, Activity peaks at `Rows/min: 32.0 at 2026-03-15 14:05` (`shop.orders` 30, `shop.catalog` 2) while Top Tables stays led by `shop.catalog` (82). JSON `diagnostics.hot_intervals[].table_rows` and `minutes[].table_rows` are unchanged. There is no new flag. `--detect-spikes` stays opt-in.

Related notes:

- [v0.23.18 release notes](docs/releases/release-notes-v0.23.18.md)
- [v0.23.18 中文发行说明](docs/releases/release-notes-v0.23.18.zh-CN.md)

## v0.23.17

Release date: 2026-10-07

Highlights:

- `binlogviz analyze` lists tables that received UPDATE or DELETE rows and have no primary key, ranked by those counts, in text, Markdown, JSON, and HTML. On a replica, those rows can scan the table. MySQL 8 `binlog_row_metadata=FULL` TABLE_MAP metadata (`SIMPLE_PRIMARY_KEY` / `PRIMARY_KEY_WITH_PREFIX`) marks each table `has_pk`, `no_pk`, or `unknown`. INSERT-only no-PK tables are named and are not ranked as a lag risk. Without FULL metadata the report leaves presence `unknown` and does not emit `no_pk`. A `no_primary_key` warning is added to Top Findings. There is no new flag.

Related notes:

- [v0.23.17 release notes](docs/releases/release-notes-v0.23.17.md)
- [v0.23.17 中文发行说明](docs/releases/release-notes-v0.23.17.zh-CN.md)

## v0.23.16

Release date: 2026-10-07

Highlights:

- `--show-rows` prints `TIMESTAMP` (including fractional seconds) as the UTC wall clock of the stored instant. It no longer follows the process timezone. `DATETIME` is unchanged.

Related notes:

- [v0.23.16 release notes](docs/releases/release-notes-v0.23.16.md)
- [v0.23.16 中文发行说明](docs/releases/release-notes-v0.23.16.zh-CN.md)

## v0.23.15

Release date: 2026-10-07

Highlights:

- `--dml insert,update,delete` (combinable) keeps only those ROW kinds. It composes with existing table, schema, time, position, and GTID filters. Summary, Top Tables, Top Transactions, Top Threads, and alerts count only the kept kinds, and the report names the filter. Nothing matched is exit 2, empty stdout, `Error: dml filter matched no events`. JSON field: `scope.dml`.
- `--show-rows` is off by default. On: DELETE before-image; UPDATE only changed columns (`before -> after`) plus the unchanged count; INSERT after-image. Column names come from MySQL 8 `binlog_row_metadata=FULL`; otherwise `@1`..`@N` and the report says names are missing. Unsigned FULL prints unsigned (for example `3000000000`). Without signedness metadata, integers that differ print both forms. Bounds: 32 logical rows per transaction, 64 bytes per value, with `… [truncated: <shown> of <original> bytes]` and a count of omitted rows. `--sql-context off` also omits these cell values and says so. Each listed transaction still has `mysqlbinlog_cmd`. JSON: `transactions[].rows` with `op`, `columns`, `names`, `before`, `after`, and `changed` (DELETE sets `before`, INSERT sets `after`, UPDATE sets both and `changed`; SQL NULL is JSON `null`), plus `column_names_note` and `row_values_note`.
- Default text, Markdown, JSON, and HTML are unchanged when neither flag is set. Flashback SQL is not in this release.
- Known issue (#132), not a blocker and not fixed: `--show-rows` `TIMESTAMP` values follow the process timezone. `mysqlbinlog -v` shows the UTC instant. `DATETIME` is unaffected.

Related notes:

- [v0.23.15 release notes](docs/releases/release-notes-v0.23.15.md)
- [v0.23.15 中文发行说明](docs/releases/release-notes-v0.23.15.zh-CN.md)

## v0.23.14

Release date: 2026-10-06

Highlights:

- Default text, Markdown, JSON, and HTML analyze reports include Top Threads/Sessions, ranked by rows when any session wrote rows, otherwise by events, bytes, or transactions. Each row shows thread id, and server id, user@host, and schema when the binlog carried them. `--top` limits the section; `--top-threads` overrides it (`0` is unlimited). JSON field: `threads`.
- `--sql-context off` omits query text and DDL statement text from every format. `summary` keeps one bounded line. `full` prints stored SQL capped at 4096 bytes. A cut in any format ends with `… [truncated: <shown> of <original> bytes]`. `query_truncated` means that 4096-byte store cap, not the 160-character summary line.
- MySQL `IDENTIFIED BY` and `IDENTIFIED WITH … AS` or `BY`, `GRANT … IDENTIFIED`, and `SET PASSWORD` credential literals are rewritten to `<secret>` before they are shown, in every `--sql-context` mode. MariaDB `IDENTIFIED VIA` or `WITH` plus `USING`, `AS`, or `BY` is included, including `PASSWORD('…')` and a hash literal, and so is a chain of `OR` plugin rules.
- MariaDB `SET PASSWORD` is DDL: it closes its GTID group, appears on the DDL Timeline, and the password is `<secret>`. It is not an Ignored QUERY.
- `--sql-context full` caps DDL statement text at the same 4096-byte store limit as query text and appends `… [truncated: <shown> of <original> bytes]` when that cap cuts it. `summary` still uses the 160-character line and the original byte length.
- DDL Timeline keeps `CREATE`/`ALTER`/`DROP` `VIEW`, `TRIGGER`, `PROCEDURE`, `FUNCTION`, and `EVENT` (object `view`, `trigger`, `routine`, or `event`). `CREATE TRIGGER` and `DROP TRIGGER` both use the trigger name. DDL that does not match a known object is still listed as generic `DDL` instead of being dropped.
- `--include-table` / `--exclude-table` match those object names the same way as tables (`TABLE` or `SCHEMA.TABLE`). A filter that matches a view, event, function, procedure, or trigger exits 0 and prints that DDL even when no rows changed. A filter that matches nothing is still exit 2.
- `binlogviz analyze -` and a non-seekable path such as a pipe read a binary binlog from stdin (copied to a temporary file because parsing needs seek). The copy is removed when the command finishes, including SIGHUP (exit 129), SIGINT (exit 130, `Error: interrupted`), SIGQUIT (exit 131), and SIGTERM (exit 143). Only a real terminal is reported as a terminal; `/dev/null` and an empty pipe say `stdin has no data`. Stdin replay hints name the positions and do not invent a file path. `mysqlbinlog` text is not a binlog and still fails the magic-header check.

Related notes:

- [v0.23.14 release notes](docs/releases/release-notes-v0.23.14.md)
- [v0.23.14 中文发行说明](docs/releases/release-notes-v0.23.14.zh-CN.md)

## v0.23.13

Release date: 2026-10-05

Highlights:

- `CREATE INDEX`, `CREATE UNIQUE INDEX`, `CREATE FULLTEXT INDEX`, `CREATE SPATIAL INDEX`, and `DROP INDEX` are counted on the table after `ON`, on the DDL timeline, in the per-table list, and under `--include-table`
- `CREATE UNIQUE INDEX` and `CREATE FULLTEXT INDEX` stay on the DDL timeline, and `CREATE SPATIAL INDEX` does too
- A schema written in the statement wins over the `USE` database
- `ON t(col)` and `CREATE TABLE t(id INT)` without a space are parsed as the table name

Related notes:

- [v0.23.13 release notes](docs/releases/release-notes-v0.23.13.md)
- [v0.23.13 中文发行说明](docs/releases/release-notes-v0.23.13.zh-CN.md)

## v0.23.12

Release date: 2026-10-03

Highlights:

- Default text, Markdown, and HTML analyze reports name, per transaction, `server_id`, `thread_id`, GTID, and `xid` or XA xid when the events have them
- `user@host` appears only when the binlog stored an invoker; a missing field stays absent (no `0`, no empty string)
- JSON already had these fields; `--sql-context full` is unchanged

Related notes:

- [v0.23.12 release notes](docs/releases/release-notes-v0.23.12.md)
- [v0.23.12 中文发行说明](docs/releases/release-notes-v0.23.12.zh-CN.md)

## v0.23.11

Release date: 2026-10-03

Highlights:

- A schema or table filter that matches nothing stays exit 2, with empty stdout and `Error: schema/table filter matched no events`
- A file that ends in a partial event is exit 1, `Error: binlog is truncated or corrupt` (that case previously shared exit 2 with an empty filter)
- A bad magic header stays exit 1 (`not a MySQL binlog`); a complete Format Description-only file stays exit 2 (`binlog has no analyzable events`)
- `--snapshot-name` with any format other than json fails before a report and writes no snapshot file; `--format json --snapshot-name` still saves the JSON snapshot and exits 0
- A failing command clears the stderr progress line before `Error:`; analyze results are unchanged

Related notes:

- [v0.23.11 release notes](docs/releases/release-notes-v0.23.11.md)
- [v0.23.11 中文发行说明](docs/releases/release-notes-v0.23.11.zh-CN.md)

## v0.23.10

Release date: 2026-10-02

Highlights:

- Committed duration is the earliest-to-latest non-zero in-window timestamp
- MySQL 8 stamps the leading GTID and the XID at commit, so file-order duration after `SLEEP` was 0s; `BEGIN` and row events keep the statement start
- Fixture `mysql-8.0.46-committed-duration.binlog` (`SLEEP(2)`) lands in the `1s-10s` bucket; `--large-trx-duration 1s` warns and the default `30s` does not
- Fixture `mysql-8.0.46-open-begin-dml.binlog` locks the open BEGIN+DML path: the full file exits 1 with duration, rows, tables, and span on the `Error:` line; an EOF prefix exits 0 and keeps `diagnostics.open_dml_groups`

Related notes:

- [v0.23.10 release notes](docs/releases/release-notes-v0.23.10.md)
- [v0.23.10 中文发行说明](docs/releases/release-notes-v0.23.10.zh-CN.md)

## v0.23.9

Release date: 2026-10-02

Highlights:

- `CHECK TABLE` is ADMIN by the two-word prefix, from a MySQL 8.0.46 ROW+GTID fixture
- `SET ROLE` is ADMIN by the two-word prefix, including `SET ROLE ALL` and `SET ROLE <name>`
- A maintenance-only GTID group of those statements closes, so the following business transaction lets analyze exit 0
- Exact `FLUSH TABLES` is unchanged; `FLUSH TABLES WITH READ LOCK` stays Unclassified QUERY

Related notes:

- [v0.23.9 release notes](docs/releases/release-notes-v0.23.9.md)
- [v0.23.9 中文发行说明](docs/releases/release-notes-v0.23.9.zh-CN.md)

## v0.23.8

Release date: 2026-10-02

Highlights:

- Default text prints a DDL occurrence timeline (time, operation, object, position, statement prefix)
- Open uncommitted BEGIN+DML groups are reported with duration, tables, rows, and file position span
- Default text lists longest committed transactions beside largest-by-rows and prints duration buckets
- Default text shows top transaction and table byte contributors, and per-file size/time span metrics
- Table and minute `txn_count` count distinct row-image transactions
- `trend` and `snapshot` failures print one `Error:` line and do not dump Usage
- Plain `ROLLBACK` closes explicit groups and `XA END` releases groups on subsequent GTID
- Specific `Error:` messages distinguish open `BEGIN`, `ROLLBACK TO SAVEPOINT`, and Ignored-only failures
- Project-local verify-binlogviz skill included for DBA-level CLI verification

Related notes:

- [v0.23.8 release notes](docs/releases/release-notes-v0.23.8.md)
- [v0.23.8 中文发行说明](docs/releases/release-notes-v0.23.8.zh-CN.md)

## v0.23.7

Release date: 2026-09-21

Highlights:

- Unclassified QUERY fails analyze with a statement prefix instead of a fake conflicting GTID
- Ignored QUERY is counted and never closes a transaction group
- Transaction payload inner ROW images are counted on one file-relative wrapper span
- Exact `FLUSH TABLES` is ADMIN from a MySQL 8.0.46 dialect fixture

Related notes:

- [v0.23.7 release notes](docs/releases/release-notes-v0.23.7.md)
- [v0.23.7 中文发行说明](docs/releases/release-notes-v0.23.7.zh-CN.md)

## v0.23.6

Release date: 2026-09-15

Highlights:

- Independent management QUERY (`ANALYZE TABLE`, `OPTIMIZE TABLE`, `FLUSH PRIVILEGES`, `SET DEFAULT ROLE`) closes its GTID group
- `--start`/`--end` accept `YYYY-MM-DD HH:MM:SS` in the machine-local timezone
- Explicit RFC3339 offsets and in-transaction GTID conflicts are unchanged

Related notes:

- [v0.23.6 release notes](docs/releases/release-notes-v0.23.6.md)
- [v0.23.6 中文发行说明](docs/releases/release-notes-v0.23.6.zh-CN.md)

## v0.23.5

Release date: 2026-09-07

Highlights:

- XA ROLLBACK closes its GTID group so the next GTID does not fail analyze
- Default analyze no longer needs CGO or DuckDB
- JSON reports unmapped parser events
- Zero-row XA is retained only with a recorded file location

Related notes:

- [v0.23.5 release notes](docs/releases/release-notes-v0.23.5.md)
- [v0.23.5 中文发行说明](docs/releases/release-notes-v0.23.5.zh-CN.md)

## v0.23.4

Release date: 2026-09-06

Highlights:

- Consecutive MariaDB GRANT/REVOKE DDL GTIDs no longer fail analysis
- `--include-table` accepts `SCHEMA.TABLE`
- `--prefix` accepts a complete filename
- `workflow export` accepts `-o`

Related notes:

- [v0.23.4 release notes](docs/releases/release-notes-v0.23.4.md)
- [v0.23.4 中文发行说明](docs/releases/release-notes-v0.23.4.zh-CN.md)

## v0.23.3

Release date: 2026-08-30

Highlights:

- Physical MariaDB XA PREPARE events retain their SQL-form `xa_xid`
- Zero-row XA COMMIT remains visible under its own GTID
- GTID and position selectors can target the XA COMMIT transaction
- Ordinary zero-row GTID groups and out-of-window XA ghosts remain omitted

Related notes:

- [v0.23.3 release notes](docs/releases/release-notes-v0.23.3.md)
- [v0.23.3 中文发行说明](docs/releases/release-notes-v0.23.3.zh-CN.md)

## v0.23.2

Release date: 2026-08-30

Highlights:

- Physical MariaDB XA PREPARE events close their GTID group
- The next legal GTID no longer fails analysis as a conflict
- Position and GTID selection work across prepared XA transactions
- Real in-transaction GTID conflicts remain rejected

Related notes:

- [v0.23.2 release notes](docs/releases/release-notes-v0.23.2.md)
- [v0.23.2 中文发行说明](docs/releases/release-notes-v0.23.2.zh-CN.md)

## v0.23.1

Release date: 2026-08-30

Highlights:

- Consecutive MariaDB DDL GTIDs no longer fail analysis with `conflicting GTID`
- GTID-started DDL groups close at their implicit DDL boundary
- Object-filtered DDL preserves the boundary without leaking into aggregates
- Explicit in-transaction GTID conflicts remain rejected

Related notes:

- [v0.23.1 release notes](docs/releases/release-notes-v0.23.1.md)
- [v0.23.1 中文发行说明](docs/releases/release-notes-v0.23.1.zh-CN.md)

## v0.23.0

Release date: 2026-08-30

Highlights:

- Position and GTID analyze windows (`--start-position`, `--stop-position`, `--include-gtids`, `--exclude-gtids`)
- Compare/trend require a comparable workload before causal narrative; raw deltas remain
- Reports keep replayable `file:pos` / `mysqlbinlog` evidence, provenance, and Markdown ticket fields
- `--top` and JSON transaction bounds no longer silently drop or rewrite operator data
- #59 is the scorecard for issues #42–#58, not a separate runtime contract

Related notes:

- [v0.23.0 release notes](docs/releases/release-notes-v0.23.0.md)
- [v0.23.0 中文发行说明](docs/releases/release-notes-v0.23.0.zh-CN.md)

## v0.22.1

Release date: 2026-08-29

Highlights:

- Release tar.gz includes the sample ROW binlog and an archive-relative `incident.yaml`
- `analyze --format html > report.html` writes HTML to stdout when stdout is not a TTY
- STATEMENT (zero ROW images) exits 1 with empty stdout; MIXED JSON adds an `input_format` alert
- Parsed-but-zero-events exits 2; magic-only stays exit 1
- Sub-second TPS prints `N/A (sub-second)`; workflow failures print `Error:` once
- Replay commands use absolute paths and `mariadb-binlog` on MariaDB Format Description

Related notes:

- [v0.22.1 release notes](docs/releases/release-notes-v0.22.1.md)
- [v0.22.1 中文发行说明](docs/releases/release-notes-v0.22.1.zh-CN.md)

## v0.22.0

Release date: 2026-08-26

Highlights:

- Redesigned HTML report UI with dark-mode aesthetic, glowing status indicators, and responsive glassmorphism cards across Analyze, Compare, and Trend reports
- Added sortable `BINLOG BYTES` physical volume metrics in Top Tables, transaction diagnostics cards, and hot interval summaries
- Added synchronized multi-chart linkage (`echarts.connect`) across shared-dimension timelines
- Added interactive mouse-selection range zoom (Toolbox Area Zoom & Restore, bottom DataZoom Slider, and wheel zoom)
- Added floating back-to-top button, theme switcher, and one-click `mysqlbinlog` command copy buttons

Related notes:

- [v0.22.0 release notes](docs/releases/release-notes-v0.22.0.md)
- [v0.22.0 中文发行说明](docs/releases/release-notes-v0.22.0.zh-CN.md)

## v0.19.0

Release date: 2026-04-19

Highlights:

- Changed default `--detail-store` from `duckdb` to `none`; `binlogviz analyze` no longer creates a DuckDB temp store by default
- `none` mode does not create a DuckDB database, does not call `ResolveTransactionQuerySQL`, and does not write to disk
- `--detail-store duckdb` remains available as an experimental/debug compatibility backend
- Default `none` reduces max RSS by about 38% on the 988 MB real binlog sample (199–203 MB vs 320–323 MB); JSON output is identical to `duckdb` mode across all 10 top-level report fields

Related notes:

- [v0.19.0 release notes](docs/releases/release-notes-v0.19.0.md)
- [v0.19.0 中文发行说明](docs/releases/release-notes-v0.19.0.zh-CN.md)

## v0.18.1

Release date: 2026-04-19

Highlights:

- Added an external real-binlog benchmark gated by `BINLOGVIZ_REAL_BINLOG`
- Reduced finalize allocation hotspots and store transaction scan memory
- Tuned DuckDB transaction batch flushes from 5,000 to 10,000 rows

Related notes:

- [v0.18.1 release notes](docs/releases/release-notes-v0.18.1.md)
- [v0.18.1 中文发行说明](docs/releases/release-notes-v0.18.1.zh-CN.md)

## v0.18.0

Release date: 2026-04-16

Highlights:

- Added directory-based analyze discovery with `--from-dir`, `--prefix`, `--start`, and `--end`
- Added richer analyzer diagnostics, redesigned HTML reports, and compare/trend diagnostic deltas
- Complete English/Chinese localization across HTML surfaces

Related notes:

- [v0.18.0 release notes](docs/releases/release-notes-v0.18.0.md)

## v0.17.0

Release date: 2026-04-13

Highlights:

- Added bounded cross-window pattern drilldowns for both `compare` and `trend`, so high-signal pattern changes now carry short explanatory context across windows
- Added top-level `pattern_drilldowns` arrays to compare and trend JSON outputs; the field is always present and remains empty when nothing qualifies
- Compare drilldowns now explain new patterns, disappeared patterns, and dominant row-movement shifts with bounded key points
- Trend drilldowns now explain rising, falling, and concentrated cross-window share shifts with bounded key points
- HTML compare and trend reports now render labeled drilldown detail cards beneath the pattern sections
- Bounded payloads remain enforced: at most 2 drilldowns per report and at most 2 key points per drilldown

Related notes:

- [v0.17.0 release notes](docs/releases/release-notes-v0.17.0.md)
- [v0.17.0 中文发行说明](docs/releases/release-notes-v0.17.0.zh-CN.md)

## v0.16.0

Release date: 2026-04-12

Highlights:

- Added selective pattern drilldowns: an optional explanatory layer that appears when one or more write patterns cross a high-signal threshold
- New top-level JSON field `pattern_drilldowns` (always present as array, empty when no pattern qualifies)
- Text output renders indented drilldown blocks under qualifying patterns; HTML output renders collapsible drilldown cards with signal flags and metric help
- Bounded payloads: at most 2 drilldowns per analysis, 2 workload peak minutes per drilldown, 2 workload transactions per drilldown
- Mixed signal model: dominance (share thresholds) + anomaly (table-aligned alerts, high rows-per-txn ratio)
- Workload-scoped wording: busiest minutes and representative transactions are described as window-level context, not pattern-owned data

Related notes:

- [v0.16.0 release notes](docs/releases/release-notes-v0.16.0.md)
- [v0.16.0 中文发行说明](docs/releases/release-notes-v0.16.0.zh-CN.md)

## v0.15.0

Release date: 2026-04-11

Highlights:

- Hardened workflow trust boundary: `workflow resume` and `workflow status` now validate that `plan_path` resolves to `<output_dir>/plan.yaml` inside the workflow root before opening any file
- Added symlink escape detection so malicious manifests cannot reference files outside the workflow root
- Tightened plan path acceptance to rooted `plan.yaml` only — nested paths and renamed files are rejected
- All plan-path consumers (`resume`, `status`) now use the canonical resolved path instead of the raw manifest value

Related notes:

- [v0.15.0 release notes](docs/releases/release-notes-v0.15.0.md)
- [v0.15.0 中文发行说明](docs/releases/release-notes-v0.15.0.zh-CN.md)

## v0.14.0

Release date: 2026-04-11

Highlights:

- Added workflow-level summary aggregation so workflow manifests and HTML landing pages now surface cross-report findings and recommendations
- Added `workflow status` support for persisted `workflow_summary` in both text and JSON outputs
- Added `workflow export` for deterministic workflow handoff bundles with optional snapshot inclusion
- Added operator recommendation surfaces for compare and trend outputs
- Hardened explanation evidence refs, workflow summary contracts, and export containment/path normalization behavior

Related notes:

- [v0.14.0 release notes](docs/releases/release-notes-v0.14.0.md)
- [v0.14.0 中文发行说明](docs/releases/release-notes-v0.14.0.zh-CN.md)

## v0.9.1

Release date: 2026-04-04

Highlights:

- Fixed streaming `txn_count` propagation so table and minute summaries report real transaction counts
- Made `analyze --snapshot-name` snapshots immediately usable in `trend` even without explicit `--start` / `--end`
- Added trend fallback to `summary.start_time` / `summary.end_time` for older snapshots missing `snapshot.window`
- Turned `warnings` into a real bounded-degradation signal and surfaced it in text reports
- Upgraded `snapshot list --format text` into a readable inventory table and aligned current-version docs with `v0.9.1`

Related notes:

- [v0.9.1 release notes](docs/releases/release-notes-v0.9.1.md)
- [v0.9.1 中文发行说明](docs/releases/release-notes-v0.9.1.zh-CN.md)

## v0.8.3

Release date: 2026-04-02

Highlights:

- Added `binlogviz snapshot rename` and `binlogviz snapshot delete` for long-lived snapshot store management
- Added `snapshot list --format json` and `snapshot show --format json` for script-friendly snapshot inspection
- Added richer compare text/HTML context with snapshot input mode, source summary, filters, and requested window
- Added integration coverage for old analyze JSON import, default snapshot directory behavior, conflicts, invalid names, and missing snapshot flows
- Kept legacy `binlogviz compare <current.json> <baseline.json>` file mode and compare JSON structure backward-compatible

Related notes:

- [v0.8.3 release notes](docs/releases/release-notes-v0.8.3.md)
- [v0.8.3 中文发行说明](docs/releases/release-notes-v0.8.3.zh-CN.md)

## v0.8.0

Release date: 2026-04-02

Highlights:

- Added snapshot-aware analyze workflow with `--snapshot-name` and optional `--snapshot-dir`
- Added `binlogviz snapshot save`, `binlogviz snapshot list`, and `binlogviz snapshot show`
- Added compare snapshot mode with `--current-snapshot` and `--baseline-snapshot`
- Added top-level analyze JSON snapshot metadata plus compare JSON `current_snapshot` and `baseline_snapshot`
- Kept legacy `binlogviz compare <current.json> <baseline.json>` file mode compatible for existing automation

Related notes:

- [v0.8.0 release notes](docs/releases/release-notes-v0.8.0.md)
- [v0.8.0 中文发行说明](docs/releases/release-notes-v0.8.0.zh-CN.md)

## v0.5.0

Release date: 2026-03-28

Highlights:

- Exposed previously hidden CLI flags: `--top-minutes`, `--spike-window`, `--spike-factor`, `--spike-min-rows`
- Added schema/table filtering at analysis time: `--include-schema`, `--exclude-schema`, `--include-table`, `--exclude-table`

Related notes:

- [v0.5.0 release notes](docs/releases/release-notes-v0.5.0.md)
- [v0.5.0 中文发行说明](docs/releases/release-notes-v0.5.0.zh-CN.md)

## v0.4.0

Release date: 2026-03-28

Highlights:

- Added internationalization (i18n) support for English and Chinese
- Added `--lang` flag to switch output language
- Added automatic language detection from `LANG` and `LC_ALL` environment variables
- Localized error messages, report output, and alert messages

Related notes:

- [v0.4.0 release notes](docs/releases/release-notes-v0.4.0.md)
- [v0.4.0 中文发行说明](docs/releases/release-notes-v0.4.0.zh-CN.md)

## v0.3.0

Release date: 2026-03-27

Highlights:

- Added discovery mode with `--from-dir` and `--prefix` flags to automatically discover and order binlog files from a directory
- Added `binlogviz version` command (prints ASCII logo + version) and `--version` flag (prints version only)
- Restructured documentation into concept/recipe/reference sections with bilingual coverage
- Improved `validateFiles` error messages to distinguish "file not found" from other access errors

Related notes:

- [v0.3.0 release notes](docs/releases/release-notes-v0.3.0.md)
- [v0.3.0 中文发行说明](docs/releases/release-notes-v0.3.0.zh-CN.md)

## v0.2.3

Release date: 2026-03-24

Highlights:

- Added aggregate parse progress for `binlogviz analyze`, based on the summed size of ordered input binlog files
- Kept progress and finalization status on `stderr` so text and JSON reports remain clean on `stdout`
- Added parser progress plumbing and regression coverage for duplicate input paths and output-stream separation

Related notes:

- [v0.2.3 release notes](docs/releases/release-notes-v0.2.3.md)
- [v0.2.3 中文发行说明](docs/releases/release-notes-v0.2.3.zh-CN.md)

## v0.2.2

Release date: 2026-03-19

Highlights:

- Raised the documented and enforced Go toolchain requirement to `1.26.1`
- Added a Chinese repository README
- Added repository-level `CHANGELOG.md` and `SECURITY.md`
- Updated top-level documentation navigation and release entry links

Related notes:

- [v0.2.2 release notes](docs/releases/release-notes-v0.2.2.md)
- [v0.2.2 中文发行说明](docs/releases/release-notes-v0.2.2.zh-CN.md)

## v0.2.1

Release date: 2026-03-19

Highlights:

- Switched the analysis pipeline to true streaming command execution:
  - `ParseFiles -> NormalizeRawEvent -> analyzer.Consume -> analyzer.Finalize`
- Added DuckDB-backed finalize-time result assembly for high-cardinality analysis data
- Added `--sql-context summary|off|full`
- Added bounded `Rows_query_log_event` SQL context support
- Added real binlog fixture coverage, broader streaming benchmarks, and release packaging workflow
- Fixed the release pipeline so GitHub Releases can publish downloadable artifacts

Related notes:

- [v0.2.1 release notes](docs/releases/release-notes-v0.2.1.md)
- [v0.2.1 中文发行说明](docs/releases/release-notes-v0.2.1.zh-CN.md)

## v0.2.0

This tag was superseded and is not a supported public release.
