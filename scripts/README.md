# Scripts

Release packaging helpers used by GitHub Actions and local smoke checks.

## Files

| File | Responsibility |
|------|----------------|
| `pack_release_archive.sh` | Packs a built `binlogviz` binary with the sample ROW fixture, a workflow plan whose `from_dir` exists inside the archive, the READMEs, the agent usage guide, the installable DBA skill (`skills/README.md`, `skills/binlogviz/SKILL.md`, `skills/binlogviz/references/exit-codes.md`), the user docs pages the READMEs link to (`docs/reference/analyze-behavior`, `docs/recipe/flashback`, `docs/recipe/compare-trend-workflow`, `docs/concept/architecture`, EN and zh-CN), and `docs/schema/*.json`. |
| `release-incident.yaml` | Archive-relative sample plan copied into each platform tar.gz as `incident.yaml`. |
| `release_smoke.sh` | Extracts a packed archive, checks `version --format json` (and, when asked, the embedded commit), and runs analyze / compare / trend / workflow against the bundled sample. |
| `package_smoke.sh` | Verifies `.deb` and `.rpm` Linux packages produced from `packaging/nfpm.yaml`: checks `dpkg-deb`/`rpm` metadata, permissions, license/docs/schema/skills contents, and on matching host architecture extracts `/usr/bin/binlogviz`, verifies zero `readelf -d` `(NEEDED)` dependencies, checks `version --format json` commit identity, and smoke-runs `analyze` against `minimal.binlog`. |
| `check-landing-overflow.mjs` | Uses Playwright to check both languages across mobile and desktop widths. Checks horizontal overflow, localized posters, deferred video loading and the first MP4 request on keyboard playback. |
| `check-release-prep.sh` | Release-prep gate (`make release-check`, and `release.yml`'s `release-prep` job on a tag before any build): for `vX.Y.Z` (optionally at a git ref; default the working tree) requires `docs/releases/release-notes-vX.Y.Z.md` and `.zh-CN.md` titled for that version (and, from v0.40.0 on, carrying a `## Install or upgrade` section so the published release body opens with the upgrade line), a `## vX.Y.Z` section in `CHANGELOG.md`, no README/README_ZH install pin naming another release (installs resolve `releases/latest`, #281/#285), and no text file under `docs/landing/` naming a release version, because the landing page is version-free and a release never edits it. The scan excludes the six demo binaries listed in `cmd/binlogviz/landing_media_test.go`. Only release-shaped tokens count — `v1.2`, `v1.2.3` or bare `1.2.3`, also inside archive names, character references or HTML comments; a token followed by another `.digit` (`10.0.0.1`) is not a version and neither is a bare two-part number (`MySQL 8.0`, `1.5 GB`) — minus the contexts in `landing-allowed-numbers.txt`, which the Go landing guard (`cmd/binlogviz`) reads too so CI and this gate agree. It checks short pins only; nothing has to append history to the README or landing page. |
| `check-release-prep-test.sh` | Self-test for `check-release-prep.sh`: builds fake complete and one-gap-each releases in a temp git repo; the complete one must pass and every incomplete one must fail. `ci.yml` runs it on every PR. |
| `landing-allowed-numbers.txt` | Shared allowlist for both landing version gates (`check-release-prep.sh` and `cmd/binlogviz`'s landing guard): contexts in which a release-shaped token may appear, one per line as `context<TAB>reason`. Every context must still appear in each landing text file, so a stale entry fails. |
| `compare-analyze-formats.sh` | Diffs analyze text/JSON/Markdown/HTML and flashback SQL / `--plan` of two binaries on every `*.binlog` under a tree. HTML generated-at timestamps are normalized first. |

## Interfaces

- `bash scripts/pack_release_archive.sh <binary> <archive.tar.gz>` — writes a tar.gz with `binlogviz`, `testdata/minimal.binlog`, `testdata/sample-binlog/mysql-bin.000001`, `incident.yaml`, `README.md`, `README_ZH.md`, `docs/agents/USING-BINLOGVIZ.md` plus `docs/agents/USING-BINLOGVIZ.zh-CN.md`, `skills/` (`skills/README.md`, `skills/binlogviz/SKILL.md`, `skills/binlogviz/references/exit-codes.md`), the eight README-linked docs pages, and every `docs/schema/*.json`.
- `bash scripts/release_smoke.sh <archive.tar.gz>` — operator smoke path on an already packed archive. Optional env: `BINLOGVIZ_SMOKE_EXPECT_COMMIT=<sha>` fails unless `version --format json` reports exactly that commit; `BINLOGVIZ_SMOKE_REQUIRE_COMMIT=1` fails when `commit` or `commit_time` is empty (ADR 0010).
- `bash scripts/package_smoke.sh <pkg.deb|pkg.rpm> [...]` — verifies metadata and contents of `.deb` and `.rpm` packages for `amd64`/`arm64`, and on host-arch packages extracts `/usr/bin/binlogviz`, verifies pure-Go static linkage (`readelf -d`), checks `version --format json` (`BINLOGVIZ_SMOKE_EXPECT_COMMIT`, `BINLOGVIZ_SMOKE_REQUIRE_COMMIT=1`), and runs `analyze` on `minimal.binlog`.
- `make release-check VERSION=vX.Y.Z [REF=<git-ref>]` / `bash scripts/check-release-prep.sh vX.Y.Z [git-ref]` — exit 0 when every release surface is ready for the version, 1 with one `FAIL` line per gap, 2 on bad arguments. It also fails, with a `git fetch --tags` hint, when the clone has no `vX.Y.Z` tags (a shallow `fetch-depth: 1` checkout) or no tag older than the version, instead of passing vacuously. The `CHANGELOG.md` section needs a body line before the next `## ` heading; headings and lines inside code fences or HTML comments do not count. A README pin is read with its whole version (`v1.1.0.1`, `-rc1`, quoted, or `--version 1.0.0` without the `v`) and must equal the version exactly. Pre-release versions (`vX.Y.Z-rc1`) are rejected on purpose (exit 2). `cmd/binlogviz`'s `TestReleaseWaitsForReleasePrep` keeps `release-prep` in `release.yml`'s `build.needs`.
- `make release-check-test` / `bash scripts/check-release-prep-test.sh` — exit 0 when the gate passes the complete fake release and fails each incomplete one.
- `bash scripts/compare-analyze-formats.sh <old-binary> <new-binary> [repo-root]` — exit 0 when every testdata binlog matches on stdout, stderr, and exit code.

## Dependencies

- Upstream: `cmd/binlogviz/testdata/minimal.binlog` and `cmd/binlogviz/testdata/sample-binlog/mysql-bin.000001` (the 1500-byte ROW fixture).
- Upstream for the release-prep gate: `CHANGELOG.md`, `README.md`, `README_ZH.md`, `docs/releases/`, all text files under `docs/landing/`, and `scripts/landing-allowed-numbers.txt` (shared with the Go landing guard).
- Downstream: `.github/workflows/release.yml`, `.github/workflows/ci.yml`, and `cmd/binlogviz/release_archive_test.go`.

## Update Rule

If packing members, extra-file paths, or smoke checks change, update this file in the same change.
