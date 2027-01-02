# BinlogViz v1.0.0 Release Notes

Release date: 2027-01-03

## Install or upgrade

```bash
# macOS (Homebrew Cask)
brew upgrade --cask binlogviz

# Linux: rerun install.sh (resolves latest release), or install native .deb / .rpm packages
curl -fsSLO https://raw.githubusercontent.com/Fanduzi/BinlogVisualizer/main/install.sh
sh ./install.sh
sudo apt install ./binlogviz_1.0.0_linux_<arch>.deb    # Debian / Ubuntu (amd64, arm64)
sudo dnf install ./binlogviz_1.0.0_linux_<arch>.rpm    # RHEL / Rocky / Fedora (amd64, arm64)

# Container (linux/amd64, linux/arm64, non-root distroless/static)
docker run --rm --read-only ghcr.io/fanduzi/binlogviz:v1.0.0 --version

# Supply-chain verification (SLSA Build Provenance, SPDX 2.3 SBOM, OCI container)
gh attestation verify binlogviz_1.0.0_linux_amd64.tar.gz --repo Fanduzi/BinlogVisualizer
gh attestation verify binlogviz_1.0.0_linux_amd64.tar.gz --repo Fanduzi/BinlogVisualizer \
  --predicate-type https://spdx.dev/Document/v2.3
gh attestation verify oci://ghcr.io/fanduzi/binlogviz:v1.0.0 --repo Fanduzi/BinlogVisualizer
```

`v1.0.0` is BinlogViz's General Availability (GA) graduation from `v0.49.0`: all 25 production-readiness criteria in `docs/engineering/production-readiness.md` are **MET (25/25)**, all binaries ship as self-contained pure-Go (`CGO_ENABLED=0`) static builds, and the `v1.x` Semantic Versioning 2.0.0 compatibility contract in `COMPATIBILITY.md` now takes effect. This release adds the pure-Go read-only stdio MCP server (`binlogviz mcp`), the installable root DBA Agent Skill (`skills/binlogviz/`), enterprise Linux `.deb`/`.rpm` packaging with SPDX 2.3 SBOM and GitHub Artifact Attestations, and completes the removal of the deprecated `--detail-store` CLI flag. All 14 published Draft 2020-12 JSON Schema versions are unchanged from `v0.49.0`.

## Highlights

- **Pure-Go read-only stdio MCP server (`binlogviz mcp`) (#590).** Added a built-in, read-only Model Context Protocol server backed by `github.com/modelcontextprotocol/go-sdk` exposing 8 schema-aligned tools (`analyze_binlog`, `compare_reports`, `trend_snapshots`, `plan_flashback`, `plan_redo`, `list_snapshots`, `show_snapshot`, `describe_workflow`). Includes a fast `--list-tools` JSON catalog probe, required `--allow-dir` lexical and symlink-safe path sandboxing (with optional `--allow-any-path` and dedicated `--snapshot-dir`), stdin and device-file refusal, opt-in `--allow-remote` streaming with zero `password` or `detail_store` fields in tool schemas, fail-closed `--max-output-bytes` (default `262144`, 256 KiB) and `--max-concurrent` (default `2`) bounds, credential redaction, and bilingual setup guides (`docs/recipe/mcp{,.zh-CN}.md`, `docs/reference/cli{,.zh-CN}.md`).
- **Installable root DBA Agent Skill (`skills/binlogviz/`) (#591).** Added `skills/README.md`, `skills/binlogviz/SKILL.md`, and `skills/binlogviz/references/exit-codes.md` for direct installation via `npx skills add Fanduzi/BinlogVisualizer --skill binlogviz` and offline distribution inside every release tarball and Linux `.deb`/`.rpm` package. Encodes MCP-first / CLI-fallback MySQL and MariaDB `ROW` binlog triage, compare/trend workflows, and safe read-only flashback/redo planning, guarded by automated skill and archive drift tests.
- **Enterprise Linux `.deb`/`.rpm` packages, SPDX 2.3 SBOM, and GitHub Artifact Attestations (#592).** Added native Linux `.deb` and `.rpm` (`amd64`, `arm64`) packages via `packaging/nfpm.yaml` (synced with `.goreleaser.yml` and verified by `scripts/package_smoke.sh`) installing `/usr/bin/binlogviz`, license, bilingual docs, `COMPATIBILITY.md`, all 14 Draft 2020-12 JSON Schemas, and offline `skills/`. Added SPDX 2.3 SBOM generation (`binlogviz_1.0.0_sbom.spdx.json` via pinned `anchore/sbom-action@v0.24.4`), expanded releases to a deterministic 10-asset manifest with SHA-256 `checksums.txt` and Homebrew Cask sync, and enabled `actions/attest@v4` SLSA Build Provenance and SPDX 2.3 SBOM attestations on release assets plus BuildKit SBOM/provenance and OCI registry provenance attestations on `ghcr.io/fanduzi/binlogviz` multi-arch images.
- **Removal of deprecated `--detail-store` CLI flag and `v1.0` GA documentation refresh (#593).** Completely removed `--detail-store` from `analyze` so `v1.0` ships a clean pure-Go CLI surface (`unknown flag: --detail-store`, exit `3` / `usage`), updated `scripts/container_smoke.sh` to verify `binlogviz mcp --allow-dir . --list-tools` and `--detail-store` rejection under `--read-only` distroless containers, and finalized `COMPATIBILITY.md`, `docs/engineering/production-readiness.md` (25/25 MET), bilingual READMEs, version-free landing page, and release documentation.

## Compatibility

- **Breaking (`analyze --detail-store`)**: The deprecated `--detail-store` flag has been completely removed (both `none` and `duckdb` are now rejected as `unknown flag: --detail-store` with exit code `3` / `usage`). Remove `--detail-store` from existing scripts; BinlogViz always runs on its pure-Go bounded streaming and unlinked temp-file spill engine.
- **Unchanged JSON contracts**: All 14 published Draft 2020-12 JSON Schemas (`docs/schema/*.json`, `binlogviz schema <name>`) keep their exact `v0.49.0` contract versions:
  - `analyze` (`report_version: 4`)
  - `flashback --plan` (`plan_version: 3`)
  - `redo --plan` (`plan_version: 1`)
  - `flashback verify`, `compare`, `trend`, `snapshot` (`list`, `show`), `workflow` (`validate`, `describe`, `status`, `clean`, `export`), and `version` (`schema_version: 1`)
- **`v1.x` stability commitment**: Governed by `COMPATIBILITY.md` under Semantic Versioning 2.0.0 — CLI subcommands and flags, stdout/stderr channel separation, frozen exit codes (0–11), JSON schema evolution rules, and the deprecation policy now hold across `v1.x`.

## Known issues / out of scope

- `binlogviz mcp` is strictly read-only: mutating snapshot operations (`save`/`rename`/`delete`), `workflow run`/`clean`, split SQL file writing, and executing SQL against MySQL/MariaDB are intentionally out of scope. Remote `COM_BINLOG_DUMP` remains disabled by default unless `--allow-remote` is explicitly passed.
- Multi-GB/s throughput assumes warm OS page cache or fast local NVMe; cold cloud block storage, `.gz`/`.zst` compressed archives, stdin pipes, and live `--host` / `--socket` replication dumps remain I/O-, decompression-, or protocol-bound.
- Local decryption of MySQL 8.0+ at-rest encrypted binlogs (`0xfd'bin'`) is out of scope; stream decrypted events from the server via `--host`, `--socket`, or `--defaults-file`.
- Full `STATEMENT` / `MIXED` binlog analysis without `ROW` images and continuous daemon / `--follow` tailing remain non-goals (`COMPATIBILITY.md`, `docs/concept/limitations.md`).

## Tests and CI

- Candidate SHA `7319b43` passed all local gates: `CGO_ENABLED=0 go test -count=1 ./...`, `go vet ./...`, `go test -race ./...`, `goreleaser check`, `make release-check-test`, `make codehealth`, and `make lint`.
- A full `release.yml` `workflow_dispatch` dry-run (`#53264086512`) passed 21/21 runnable jobs on `7319b43` — including all four pure-Go native builds (`darwin/{amd64,arm64}`, `linux/{amd64,arm64}`), `package-linux` (`.deb`/`.rpm` packaging and `scripts/package_smoke.sh`), `sbom` (76-package SPDX 2.3 SBOM verification), `container` (`--read-only` distroless smoke), `validate-homebrew`, `release-prep`, and the full `ci` matrix — while cleanly skipping the tag-only `github-release` publish and attestation gates.
- Real stdio JSON-RPC MCP Tip QA verified all 8 registered `binlogviz mcp` tools, `--list-tools`, `--allow-dir` symlink sandbox enforcement, `--allow-remote` default refusal, and `--max-output-bytes` capping end to end against real fixtures.
- Production readiness checklist (`docs/engineering/production-readiness.md`): **25/25 MET** (0 PARTIAL, 0 NOT MET).

## Verification

The tagged commit's parent (`7319b43`) carries the merged pull requests (#590, #591, #592, and #593), and `main` passed `ci` (`#53264082230`), `lint` (`#53264082281`), `Cloudflare Pages`, and the `release.yml` `workflow_dispatch` dry-run (`#53264086512`).
