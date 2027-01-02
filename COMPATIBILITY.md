# Compatibility Policy

This document defines the stability contract for BinlogViz `v1.x` releases: Semantic Versioning guarantees, CLI and exit-code compatibility, JSON output schemas, deprecation rules, and product boundaries.

## 1. Semantic Versioning (`v1.x`)

BinlogViz follows [Semantic Versioning 2.0.0](https://semver.org/) starting at `v1.0.0` (`vMAJOR.MINOR.PATCH`):

- **Patch (`v1.y.Z`)**: Bug fixes, performance improvements, documentation fixes, and security or data-integrity fixes. No CLI flags or JSON fields are removed or incompatibly changed.
- **Minor (`v1.Y.0`)**: Backward-compatible additions — new subcommands, new optional flags, new optional JSON keys, new `details.reason` or `warnings[].code` values, new report views, and support for newer MySQL or MariaDB server versions.
- **Major (`v2.0.0`)**: Breaking changes to the CLI surface, exit-code meanings, stream separation, or default flag behavior.

### What Is Additive (Non-Breaking) in `v1.x`

- Adding a new subcommand, flag, or allowed enum value (for example a new `--format` or `--csv-dataset`).
- Adding new keys to any JSON document without changing existing keys' names, types, or semantics.
- Adding new machine-readable `details.reason` tokens on error envelopes or new `warnings[].code` values.
- Fixing incorrect SQL literals, missing refusals, or expression-checker bugs in `flashback` or `redo` (including disagreements surfaced by live MySQL/MariaDB differential tests). Correctness and fail-closed safety take precedence over preserving buggy output.
- Adjusting human-readable `text`, `markdown`, or `html` prose, spacing, or visual layout. Automation should consume JSON, CSV/TSV, exit codes, and `binlogviz schema` rather than scraping prose or HTML markup.

### What Is Breaking

- Removing or renaming a GA subcommand or flag, or changing a flag's default behavior in a way that alters existing invocations.
- Reassigning an exit code (0–11) or changing a stable `error.kind` string.
- Removing, renaming, or changing the JSON type or semantics of an existing JSON field (requires bumping that document's independent version key and is reserved for a major release unless explicitly noted pre-`v1.0`).
- Violating stdout/stderr channel separation (for example printing progress or banners onto `stdout`, or printing non-JSON banner noise onto `stderr` under `--error-format json`).

## 2. CLI Surface, Streams, and Exit Codes

### Stable GA Commands

All top-level commands ship under the `v1` stability contract:

- `analyze`
- `flashback` and `flashback verify`
- `redo`
- `compare`
- `trend`
- `snapshot` (`save`, `list`, `show`, `rename`, `delete`)
- `workflow` (`run`, `resume`, `status`, `clean`, `export`, `validate`, `describe`)
- `mcp` (strictly read-only stdio MCP server exposing 8 schema-aligned tools: `analyze_binlog`, `compare_reports`, `trend_snapshots`, `plan_flashback`, `plan_redo`, `list_snapshots`, `show_snapshot`, `describe_workflow`; `--list-tools` discovery probe; required `--allow-dir` lexical + symlink sandbox with optional `--allow-any-path` and `--snapshot-dir`; opt-in `--allow-remote`; fail-closed `--max-output-bytes` and `--max-concurrent` bounds; zero `password` or `detail_store` fields in tool schemas)
- `schema`
- `version`

`flashback` and `redo` are GA commands: they emit no `[experimental]` prefix in `--help` and no unconditional `[experimental]` warning line on `stderr`. Safety remains enforced by fail-closed refusals, SQL review headers, `flashback verify` sealed-script digest checks, and atomic XA rollback protection.

### Flag Semantics Guarantees

- **Display timezone (`--tz`)**: Absent or `--tz UTC` preserves historical UTC output (`Z` in JSON; ` UTC` in text/Markdown/HTML). Saved snapshots are always persisted in UTC regardless of `--tz`.
- **`--top` inheritance**: On `analyze`, `--top` (default `10`; `--top 0` resolves to the default `10`, not unlimited) sets the inherited default limit for all five ranking flags — `--top-tables`, `--top-transactions`, `--top-threads`, `--top-rows`, and `--top-fingerprints` — as well as text detail sections, replica apply-delay slowest transactions, and `--diagnostics summary` `ddl_events`. Setting any `--top-*` flag explicitly overrides `--top` independently; explicit `0` means unlimited for those five flags. JSON `tables` always retains complete table aggregates regardless of `--top`/`--top-tables`.
- **`--detail-store` removed**: The pre-1.0 DuckDB detail store and the `--detail-store` CLI flag were completely removed for `v1.0` so BinlogViz ships strictly as a pure-Go (`CGO_ENABLED=0`) binary backed by the bounded streaming and unlinked temp-file spill engine. Passing `--detail-store` (with `none`, `duckdb`, or any other value) is no longer accepted and exits `3` (`usage`, `unknown flag: --detail-store`).
- **Non-interactive execution**: No command prompts on stdin or requires a TTY. Reading `-` (stdin) fails immediately with a typed error if stdin is a terminal or empty.

### Stdout and Stderr Channel Contract

- **`stdout`**: Reserved exclusively for the command's primary artifact (analysis report, SQL script, JSON plan, JSON Schema, or command JSON/text summary). On failures that do not define a failure JSON document, `stdout` is empty.
- **`stderr`**: Carries progress bars (interactive TTY only, disabled when `TERM=dumb` or redirected), informational notices, localized warnings, and the single final error line.
- **`--quiet` / `-q`**: Suppresses progress and informational notices on `stderr`; warnings and errors remain; `stdout` is unchanged.
- **`--error-format json`** (or `BINLOGVIZ_ERROR_FORMAT=json`): Suppresses informational notices and emits a single `{"error":{"kind","code","message","details?"}}` JSON line on `stderr` upon failure (plus `{"warning":...}` lines where applicable). `kind` and `code` are locale-independent and never translated by `--lang`.

### Exit Code Taxonomy (0–11)

Exit codes and `error.kind` strings are frozen across `v1.x` (see [docs/reference/exit-codes.md](docs/reference/exit-codes.md)):

| Exit | `error.kind` | Meaning |
|------|--------------|---------|
| `0` | — | Success |
| `1` | `error` | General failure with no narrower classification |
| `2` | `no_data` | Valid input with zero selected/emitted events or statements |
| `3` | `usage` | Invalid command, unknown flag (including removed pre-1.0 `--detail-store`), argument, or flag combination |
| `4` | `input` | Missing or unreadable file, directory, option file, snapshot, duplicate sequence collision in `--from-dir --prefix` discovery (`details.reason: "duplicate_sequence"`), or remote connection/stream error |
| `5` | `corrupt` | Non-binlog, empty/truncated/corrupt binlog or `.gz`/`.zst` compressed archive (`details.reason: "corrupt_archive"`), invalid JSON/YAML, or invalid workflow plan/manifest |
| `6` | `refused` | Fail-closed safety refusal (`flashback`, `flashback verify`, `redo`, `workflow resume`/`clean`) |
| `7` | `conflict` | `flashback` detected later writes to selected rows under `--conflict refuse` |
| `8` | `output` | Failed to write report, script, split output, temp file, or failed cleanup move |
| `9` | `unsupported` | Unsupported input format or contract version (e.g., MySQL 8.0+ at-rest encrypted binlogs with `0xfd'bin'` header [`details.reason: "encrypted_binlog"`], STATEMENT/MIXED without ROW images, statement-format DML in `redo`, newer `report_version`/`schema_version`, or reduced diagnostics passed to compare/trend/snapshot save) |
| `10` | `resource` | Enforced resource ceiling (`BINLOGVIZ_SPILL_BYTES`, `BINLOGVIZ_MEMORY_BYTES`/`GOMEMLIMIT`, or matched GTID interval ceiling) |
| `11` | `spill` | Failed readback of the `analyze` per-(table, minute) activity spill |

Process signals retain standard shell exit codes (`129` SIGHUP, `130` SIGINT, `131` SIGQUIT, `143` SIGTERM).

## 3. JSON Output Contracts and Schemas

Every JSON document written to `stdout` carries a top-level integer contract version key (`report_version`, `plan_version`, or `schema_version`), enforced by CI tests (`TestEveryJSONOutputIsVersioned`, `TestJSONOutputMatchesSchema`, `TestJSONFailureOutputMatchesSchema`, `TestPublishedSchemaMatchesGenerator`, and `TestDraft202012Schemas`).

### Published Schemas (`binlogviz schema`)

All 14 Draft 2020-12 JSON Schemas are embedded in the binary via `binlogviz schema <name>` and shipped under `docs/schema/<name>.json`:

| Schema name | Command | Version key | Current version |
|-------------|---------|-------------|-----------------|
| `analyze` | `analyze --format json` (and saved snapshots) | `report_version` | `4` |
| `flashback-plan` | `flashback --plan` | `plan_version` | `3` |
| `redo-plan` | `redo --plan` | `plan_version` | `1` |
| `flashback-verify` | `flashback verify --format json` | `schema_version` | `1` |
| `compare` | `compare --format json` | `schema_version` | `1` |
| `trend` | `trend --format json` | `schema_version` | `1` |
| `snapshot-list` | `snapshot list --format json` | `schema_version` | `1` |
| `snapshot-show` | `snapshot show --format json` | `schema_version` | `1` |
| `workflow-validate` | `workflow validate --format json` | `schema_version` | `1` |
| `workflow-describe` | `workflow describe --format json` | `schema_version` | `1` |
| `workflow-status` | `workflow status --format json` | `schema_version` | `1` |
| `workflow-clean` | `workflow clean --format json` | `schema_version` | `1` |
| `workflow-export` | `workflow export --format json` | `schema_version` | `1` |
| `version` | `version --format json` | `schema_version` | `1` |

Note on `flashback-plan`, `redo-plan`, and `workflow-describe`: graduating `flashback` to GA removed the pre-1.0 `"experimental"` key from `flashback --plan`, bumping `plan_version` from `2` to `3` per ADR 0010 so `v1.0` ships without experimental schema fields. `redo --plan` enters GA at `plan_version` `1`. `workflow-describe` remains at `schema_version` `1` with additive `workload_id` default and per-window fields from `plan.yaml`.

### Schema Evolution Rules

1. **Read the version key first**: Consumers should check `report_version` / `plan_version` / `schema_version` before decoding and fail closed on an unknown version.
2. **Additive changes do not bump the version**: New optional fields may be added to an output in minor releases without changing its version integer. Consumers that want forward compatibility across `v1.x` minor releases should ignore unknown keys; the published Draft 2020-12 schemas use `additionalProperties: false` to match the exact shape emitted by that release.
3. **Breaking JSON changes bump independently**: Removing, renaming, or changing the type or meaning of a field bumps that output's version integer independently and is marked breaking in `CHANGELOG.md`.
4. **Stored artifact compatibility**: Snapshot and workflow readers accept historical `report_version` `0`–`4` reports and pre-versioned workflow artifacts, and fail closed with exit `9` (`unsupported`) when given a newer version written by a later release.
5. **Failure documents**: Commands that emit JSON on failure (`flashback --plan` on exit `6`/`7`, `redo --plan` on exit `6`/`9`, `workflow validate --format json` and `workflow describe --format json` on exit `4`/`5`, and `workflow clean --apply --format json` on exit `8`) always validate against their published schema. All other JSON commands leave `stdout` empty on failure.
6. **Stderr diagnostics**: Single-line `{"error":...}` and `{"warning":...}` stderr envelopes follow ADR 0009 and are not versioned documents in `binlogviz schema`.

## 4. Deprecation Policy

- Deprecated commands, flags, or modes are marked in `--help`, `CHANGELOG.md`, and reference documentation for at least one minor release before removal.
- Deprecated interfaces are **not removed within `v1.x`**; removal happens only in the next major release (`v2.0.0`).
- Security fixes, trust-boundary checks, and data-integrity refusals are exempt from deprecation waiting periods when keeping the old behavior would risk silent data corruption or security exposure.

## 5. Supported Engines and Non-Goals Boundary

- **Supported binlog engines and inputs**: `ROW`-format binlogs from MySQL `5.7`, `8.0`, `8.4 LTS`, and `9.x`, and MariaDB `10.11` and `11.8` — local plain or `.gz`/`.zst` compressed files, piped stdin `-` (plain or `.gz`/`.zst`), `--from-dir` discovery (including `.gz`/`.zst` rotations), and bounded read-only remote dumps via `--host`, `--socket`, or `--defaults-file`. Release binaries are self-contained pure Go (`CGO_ENABLED=0`) with no external runtime library or database dependencies.
- **Explicit non-goals** (see [docs/concept/limitations.md](docs/concept/limitations.md)):
  - Connecting to a database to apply changes (both `flashback` and `redo` emit SQL for operator review and execution).
  - Running as a continuous daemon, replication manager, or `--follow` binlog tailer.
  - Local decryption of at-rest encrypted binlogs (`binlog_encryption=ON`, header `0xfd'bin'`); these are explicitly detected and refused with exit `9` (`encrypted_binlog`), directing operators to stream decrypted events via `--host`, `--socket`, or `--defaults-file`.
  - Full `STATEMENT` or `MIXED` binlog analysis or statement-format DML replay.
  - Lossless archival of unbounded raw SQL text.
  - Interactive confirmation prompts or TUI workflows.

## 6. Release Surfaces and Supply-Chain Verification

Each tagged GitHub Release publishes a deterministic 10-asset manifest built natively in pure Go (`CGO_ENABLED=0`) plus attested multi-arch container images:

- **Platform archives (4)**: `binlogviz_<version>_{darwin,linux}_{amd64,arm64}.tar.gz` (plus macOS Homebrew Cask sync on `Fanduzi/homebrew-binlogviz`), bundling the static binary, sample ROW binlogs, `incident.yaml`, bilingual docs, all 14 Draft 2020-12 JSON Schemas, and the offline DBA Agent Skill (`skills/binlogviz/`).
- **Linux packages (4)**: `binlogviz_<version>_linux_{amd64,arm64}.{deb,rpm}` installing `/usr/bin/binlogviz`, license, bilingual docs, `COMPATIBILITY.md`, JSON schemas, and `skills/` under `/usr/share/doc/binlogviz/`.
- **SPDX 2.3 SBOM and checksums (2)**: `binlogviz_<version>_sbom.spdx.json` and `binlogviz_<version>_checksums.txt` (SHA-256 over all 9 release artifacts).
- **GitHub Artifact Attestations**: Signed SLSA Build Provenance and SPDX 2.3 SBOM attestations on all release tarballs and `.deb`/`.rpm` packages, plus BuildKit SBOM/provenance and OCI registry provenance attestations on `ghcr.io/fanduzi/binlogviz` (`linux/amd64`, `linux/arm64`), verifiable via `gh attestation verify`.
- **Installable DBA Agent Skill**: `skills/binlogviz/SKILL.md` (installable via `npx skills add Fanduzi/BinlogVisualizer --skill binlogviz` and bundled offline in archives and Linux packages).

## Related Contracts

- [CLI Reference](docs/reference/cli.md)
- [MCP Server Setup](docs/recipe/mcp.md)
- [DBA Agent Skill](skills/binlogviz/SKILL.md)
- [Output Format Reference](docs/reference/output-format.md)
- [Exit Codes and JSON Errors](docs/reference/exit-codes.md)
- [Limitations](docs/concept/limitations.md)
- [Security Policy](SECURITY.md)
