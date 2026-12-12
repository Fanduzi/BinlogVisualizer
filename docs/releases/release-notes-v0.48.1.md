# BinlogViz v0.48.1 Release Notes

Release date: 2026-12-12

## Install or upgrade

```bash
brew upgrade --cask binlogviz          # macOS
# Linux: rerun install.sh, which resolves the latest release
# Container (linux/amd64, linux/arm64):
docker run --rm --read-only ghcr.io/fanduzi/binlogviz:v0.48.1 --version
```

Hardening and bug-fix patch release: fixes two P0 split-output data-integrity bugs plus P1/P2 defects across flashback, redo, `--where` evaluation, discovery/parser/analyzer parity, remote binlog streaming, secret redaction, workflow safety, and release gating; `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.

## Highlights

- **Split flashback reverse ordering and split redo XA branch containment (P0 fixes).** Fixed split `--output-dir` flashback emitting rows in the wrong intra-transaction order across chunk boundaries (leaving stale final row values on replay), prevented ceiling-division overflow on large per-table limits, and kept active XA branches (including MariaDB GTID-embedded `XA START`) intact inside a single split redo file so rolled-back XA DML can never spill into an uncommitted or separate session.
- **XA outcome tracking and one-phase XA fidelity across `flashback` and `redo`.** `flashback` now tracks source XA outcomes across MySQL and MariaDB—discarding rolled-back XA rows and their conflict claims, keeping committed two-phase and `XA COMMIT ... ONE PHASE` transactions, and refusing unresolved `XA PREPARE` branches at EOF (`xa_unresolved`). `redo` no longer emits duplicate `XA END` statements (which previously triggered MySQL `ERROR 1399`) and preserves `XA COMMIT <xid> ONE PHASE;` instead of turning one-phase commits into `XA PREPARE`.
- **Strict ADR 0024 true-only `--where` predicate evaluation.** Eliminated four false-positive `--where` evaluation bugs verified against live MySQL 8.0, MySQL 8.4, and MariaDB 11.8 differential suites: exact dividend-scale division and approximate `DOUBLE` semantics for scientific notation and number-vs-string/`YEAR`/`BIT` comparisons, unknown propagation through `NOT` and `IS [NOT] TRUE/FALSE` for non-strict strings like `'2gone'`, conservative unknown-collation text ordering, and true temporal ordering for `DATE`/`DATETIME`/`TIMESTAMP`/`TIME` without lexical fallback.

## Fixes

- **Flashback conflict safety, SQL fidelity, and redo hardening.** Tracked conflict candidates per logical row change so partial `--where` keeps excluded conflict evidence; extracted partial PK cells on later `MINIMAL` images and refused unverifiable conflict uncertainty in default mode; enforced exact binary text matching in `--conflict guard` and no-PK predicates while preserving keyed PK lookups; enabled `NO_AUTO_VALUE_ON_ZERO` in replay session `sql_mode`; retained known definitions across `CREATE TABLE IF NOT EXISTS` while refusing ambiguous conditional generated columns; validated generated-column contradictions before `--where` filters rows; aligned `flashback verify` JSON and SQL grammar checks; retained in-stream `CREATE TABLE` metadata for `MINIMAL` redo rows; and charged staged redo SQL bytes against `BINLOGVIZ_SPILL_BYTES`.
- **Discovery, parser, and analyzer parity fixes.** Removed mtime-based pre-pruning in `--from-dir` window discovery so copied or restored rotations are never missed; decoded zstd `TransactionPayloadEvent` inner `TIMESTAMP` cells in UTC to avoid DST fallback collisions; required an initial `FORMAT_DESCRIPTION_EVENT` on local files read from offset 0; resolved pending GTID-only `--thread-id` slots on outside-window attribution and drain; aggregated Hot Rows on complete primary keys and applied the 64-byte display cap (with proper blob PK quoting) only in `Finalize`; bounded mapped `ROWS_QUERY` bytes to 4,096 UTF-8-safe bytes before fingerprinting; gated open-group evidence on group selectors; computed `--show-rows` changed columns before display truncation; fixed relative `--index-file` joins; preserved typed `clierr.Error` kinds across `wrapParseError`; and aliased stdin spool paths in apply-delay rankings, hot rows, alerts, and findings.
- **Remote streaming, credential redaction, reports, compare, snapshot, workflow, and CLI fixes.** Fixed 6-to-7-digit binlog rollover (`999999` → `1000000`) by checking boundaries in manifest order; enforced live socket deadlines during the 15s remote probe timeout and mapped async error `1236` to `ReasonStartFile`; closed auth-DDL redaction gaps (comments, `REPLACE` old passwords, quoted `SET PASSWORD` accounts, doubled-quote escapes); marked `remote://` report spans `replay_available=false` without fake local `mysqlbinlog` commands; keyed compare DDL diffs by file + span + UTC instant; rejected null/non-object JSON roots in `snapshot rename`; hardened workflow step names, static validation, lock-before-read clean/resume, exclusive unowned snapshot writes, and absolute input paths; wrapped stdout write errors as `KindOutput` (exit 8); and initialized `--lang` before Cobra argument validation.
- **Release workflow, helper script, and bilingual documentation updates.** Gated GitHub Release and GHCR publishing in `release.yml` on `github.event_name == 'push'` so manual `workflow_dispatch` on a `v*` tag never republishes; made non-tag archive versions slash-safe; fixed the README one-user `--where` example (`user_id = 17`), `scripts/compare-analyze-formats.sh` Bash 3.2 portability and multiline HTML timestamp normalization, and CLI/agent/readiness docs; and documented GHCR container usage and `--socket` inputs in READMEs and the landing page.

## Compatibility

- `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.
- Existing CLI flags, exit-code meanings, and output layouts remain compatible; stricter `--where`, XA, and conflict checks fail closed rather than silently emitting wrong SQL.

## Known issues / out of scope

- Multi-GB/s throughput assumes warm OS page cache or fast local NVMe; cold cloud block storage and remote `--host` / `--socket` replication dumps remain I/O- or protocol-bound.
- `--show-rows`, `--detail-store duckdb`, stdin pipes, and live `--host` / `--socket` dumps continue to use the exact bounded streaming path.

## Tests and CI

- Verified live against Docker `mysql:8.0.46`, `mysql:8.4.13`, and `mariadb:11.8.10` for split flashback ordering, split redo XA containment, two-phase and one-phase XA redo/flashback replay (empty `XA RECOVER`), `--where` differential suites (80 generated-column + 39 `--where` cases per engine), and exact binary guard/no-PK predicates.
- Full `go test -count=1 ./...`, `go vet ./...`, `go test -race -count=1 ./...`, `goreleaser check`, `make release-check-test`, `make codehealth`, `make lint`, and packaged archive smoke test all passed on `267530d`.
- A full `release.yml` `workflow_dispatch` dry-run (`#48951744020`) verified the updated release-gating workflow end to end across all four platform builds and container smoke while skipping GitHub Release and GHCR publication.

## Verification

The tagged commit's parent (`267530d`) carries the merged pull requests (#570, #577, #578, #579, #580, #581, and #582), and `main` passed `ci`, `lint`, `Cloudflare Pages`, and the `release.yml` `workflow_dispatch` dry-run (`verify`, `vet and race`, `darwin verify`, `container smoke`, `flashback e2e`, `flashback e2e (MySQL 8.4)`, `flashback e2e (MySQL 9)`, `MariaDB flashback e2e`, `MySQL 5.7 compatibility`, `flashback difftest`, `codehealth`, `golangci-lint`, `release-prep self-test`, and `landing overflow`).
