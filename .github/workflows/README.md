# GitHub Workflows

## Members

| File | Responsibility |
|------|----------------|
| `ci.yml` | Runs on pushes to `main`, pull requests, and release workflow calls. Runs Go tests on Linux and macOS, checks GoReleaser, smoke-tests a packaged archive and local Linux `.deb`/`.rpm` packages (`packaging/nfpm.yaml`, `scripts/package_smoke.sh`), builds and smoke-tests the minimal read-only container image (`container-smoke`), runs vet and race tests, and checks landing-page overflow and release-prep. Runs pinned MySQL 8.0.46 (with host-shared Unix socket e2e), pinned 8.4.13, and pinned 9.7.4 flashback apply round trips and guard SQL integration tests, MySQL 8.4 strict remote TLS e2e (`verify_ca`, `verify_identity`, and `REQUIRE X509` mutual TLS), MariaDB 10.11 and 11.8 atomic flashback apply and live `analyze --host`, `--start-gtid`, and `flashback --host` e2e tests, MySQL 5.7.44 compatibility tests, and differential tests on MySQL 8.0 and 8.4 and MariaDB 11.8.10. The database e2e and differential jobs fail on skips or missing required passes. |
| `lint.yml` | Runs on pushes to `main` and pull requests. Checks for new golangci-lint findings, enforces the codehealth baseline and checks that generated files match their generators. |
| `difftest-nightly.yml` | Runs the expanded differential corpus on MySQL 8.0 and 8.4 and MariaDB 11.8.10 every night and on manual dispatch. |
| `fuzz-nightly.yml` | Runs every Go fuzz target for 30 seconds on Ubuntu every night and on manual dispatch, with an optional `fuzztime` input. Uploads crasher files when a run fails. |
| `release.yml` | Runs on `v*` tags and on manual dispatch. Builds and smoke-tests archives after reusable CI and release-prep pass, checks Homebrew tap write access, packages pre-verified Linux binaries into `.deb` and `.rpm` packages (`package-linux`) and smoke-tests them, generates and validates an SPDX 2.3 SBOM (`sbom`), and builds and smoke-tests the `linux/amd64` minimal read-only container image locally (`container`). Tag push runs publish all 10 release assets (4 `.tar.gz` archives, 4 `.deb`/`.rpm` packages, SPDX 2.3 SBOM, and SHA-256 checksums) and bilingual notes to GitHub Releases, attach SLSA Build Provenance and SPDX SBOM attestations via `actions/attest@v4`, synchronize the Homebrew cask, and push attested multi-arch (`linux/amd64`, `linux/arm64`) images to `ghcr.io/fanduzi/binlogviz`. |

## Notes

- The release workflow is intentionally limited to the Phase 2 platform matrix, built natively in pure Go (`CGO_ENABLED=0`):
  - `darwin/amd64` on `macos-15-intel`
  - `darwin/arm64` on `macos-15`
  - `linux/amd64` on `ubuntu-latest` (static binary verified with `readelf -d`)
  - `linux/arm64` on `ubuntu-24.04-arm` (static binary verified with `readelf -d`)
- Release builds give `go mod download` up to three attempts before compiling and reuse the runner's Go module cache, which `setup-go` keys on `go.sum` across workflows.
- The tag-triggered `release.yml` workflow is the only trusted release path. Local GoReleaser usage is limited to `goreleaser check` and optional single-target validation on the current host.
- Use manual `release.yml` runs to validate the pipeline before cutting a tag. Manual runs exercise the release-prep self-test and the same Homebrew tap write check as tag runs. Official publishing requires a tag push to `refs/tags/v*` (manual dispatches never publish, even when targeting a `v*` tag).
- Cloudflare Pages is an external GitHub integration, not a repository workflow. A successful deployment check on the release-preparation commit publishes `docs/landing/`, including the demo media, to `https://binlogviz.pages.dev`.
- GitHub Release publishing and Homebrew tap synchronization cannot be atomic across repositories. Before publishing, the workflow validates the tap token's real write access by creating and deleting a temporary branch ref; if the later tap push still fails, rerun the failed job instead of moving or recreating the tag.
- The `container-smoke` job in `ci.yml` builds the default `source` stage in `Dockerfile` (Go 1.26.10 `CGO_ENABLED=0` build on `gcr.io/distroless/static-debian12:nonroot`) with `COMMIT` and `COMMIT_TIME` build args and runs `scripts/container_smoke.sh` under `--read-only` (including stdin piping with `--tmpfs /tmp`, `--tz Asia/Shanghai`, `mcp --allow-dir . --list-tools` 8-tool JSON catalog verification, and exit-3 unknown-flag rejection for removed `--detail-store`).
- The `package-linux` job in `release.yml` waits for `build`, extracts the pre-verified static `linux/amd64` and `linux/arm64` binaries from the build artifacts, installs SHA-256-verified `nfpm` v2.49.2, packages `binlogviz_${VERSION}_linux_{amd64,arm64}.{deb,rpm}` from `packaging/nfpm.yaml`, runs `scripts/package_smoke.sh` (verifying `dpkg-deb`/`rpm` metadata and contents plus host-arch extraction, zero `readelf -d` `(NEEDED)` entries, and `version --format json` commit identity), and uploads `dist-linux-packages`. Non-tag dry-run executions use slash-safe SemVer `0.0.0-ci.<12-char-sha>`.
- The `sbom` job in `release.yml` waits for `build`, generates an SPDX 2.3 JSON SBOM (`binlogviz_${VERSION}_sbom.spdx.json`) from a clean repository checkout using pinned `anchore/sbom-action@v0.24.4` (`format: spdx-json`, `upload-artifact: false`, `upload-release-assets: false`), validates `SPDX-2.3` structure and Go module entries, and uploads `dist-sbom`.
- The `container` job in `release.yml` waits for `build`, extracts the pre-verified static `linux/amd64` and `linux/arm64` binaries from the build artifacts into a staging context (`amd64/binlogviz`, `arm64/binlogviz`), builds the `Dockerfile` `release` stage for `linux/amd64`, and runs `scripts/container_smoke.sh`. On `push` runs to `refs/tags/v*` only, it logs in to `ghcr.io` with `GITHUB_TOKEN`, computes `vX.Y.Z`, `vX.Y`, and `latest` tags with `docker/metadata-action@v6`, pushes the multi-arch `linux/amd64,linux/arm64` image to `ghcr.io/fanduzi/binlogviz` via `docker/build-push-action@v7` with `sbom: true` and `provenance: mode=max`, and attaches a signed provenance attestation to the OCI registry via `actions/attest@v4` (`push-to-registry: true`, scoped via job-level `contents: read`, `packages: write`, `id-token: write`, `attestations: write`).
- Top-level `permissions` in `release.yml` stay minimal (`contents: read`). Write permissions (`contents: write`, `id-token: write`, `attestations: write` on `release`; `packages: write`, `id-token: write`, `attestations: write` on `container`) are scoped to those jobs only, and every publishing and attestation step is gated by `github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')`.
- `fuzz-nightly.yml` runs at 03:17 UTC and on manual dispatch. The optional `fuzztime` input defaults to `30s` per target and accepts a whole number followed by `s` or `m`. A crasher stops the run. On failure, the workflow collects files under `testdata/fuzz` across packages in the `fuzz-crashers` artifact and retains it for 14 days.
  - `./cmd/binlogviz`: `FuzzReadIndexFilePaths`
  - `./internal/analyzer`: `FuzzFingerprintLiteralTupleParity`
  - `./internal/binlog`: `FuzzBinlogParse`, `FuzzRemoteEventFrame`
  - `./internal/flashback`: `FuzzDDLReferences`
  - `./internal/mysqlexpr`: `FuzzCompileWhere`
  - `./internal/remote`: `FuzzParseStartGTID`
- `TestFuzzNightlyWorkflowCoversEveryFuzzTarget` fails `go test ./...` when a fuzz target lacks a nightly command for its package or a command names a target that no longer exists.

## Release Checklist

Before pushing a new release tag:

- Confirm `go test ./...` passes locally.
- Update the versioned release surfaces in the same release-preparation commit:
  - `CHANGELOG.md`
  - both release note files, shaped like `docs/releases/TEMPLATE.md`:
    - `docs/releases/release-notes-vX.Y.Z.md`
    - `docs/releases/release-notes-vX.Y.Z.zh-CN.md`
    - From v0.40.0 on each opens with `## Install or upgrade` / `## 安装或升级`;
      `make release-check` fails the release without it.
  - the `Recently released` table in `docs/releases/README.md`
- Limit release-preparation edits to the files above. `install.sh` and the README install commands resolve `releases/latest`. See [Releasing BinlogViz](../../docs/RELEASING.md#2-the-prep-pr).
- Do not add release notes, a per-version section, or new behavior detail to `README.md` / `README_ZH.md`. Release notes go in the two release note files and `CHANGELOG.md`. Behavior detail goes in `docs/reference/` or `docs/recipe/` (for example `docs/reference/analyze-behavior.md`, `docs/recipe/flashback.md`, `docs/recipe/compare-trend-workflow.md`, and their `.zh-CN.md` pages); the README keeps the command and a link. `TestReadmeStaysConcise` is an allowlist guard: the `##` headings must equal each file's fixed list, and no release-shaped token may appear outside install-command lines and the allowed tokens (Go toolchain, MySQL server). Relative links in any Markdown file the release archive ships must resolve inside the archive; `TestReleaseArchiveReadmeLinksStayInside` fails the PR otherwise.
- Do not edit `docs/landing/` for a release. The landing page names no version and installs the latest release. `TestLandingPageHasNoReleaseHistory` fails the PR on a release-shaped version token (the same rule `make release-check` uses — `vX.Y`, `vX.Y.Z` or `X.Y.Z`, comments included, minus the shared `scripts/landing-allowed-numbers.txt` contexts), an unlisted section, id, link or script, hidden content, or landing text over its size cap. `TestLandingDemoAssets` checks the six local media files separately.
- Run `make release-check VERSION=vX.Y.Z` on the release-preparation commit. The tag goes on that commit: `release.yml`'s `release-prep` job runs the same check on the tag before any build and fails the release if a surface is missing or stale.
- After the release-preparation PR merges, confirm both the `verify` and `Cloudflare Pages` checks pass on its commit on `main`.
- Run the `release.yml` workflow via `workflow_dispatch` after any workflow or packaging change, and verify:
  - `ci` and `release-prep` pass
  - `validate-homebrew` passes
  - both darwin build jobs pass
  - both Linux pure-Go static build jobs pass
  - the `package-linux` job builds and smoke-tests all 4 `.deb`/`.rpm` packages
  - the `sbom` job generates and validates the SPDX 2.3 SBOM
  - the `container` job builds and smoke-tests `linux/amd64` without pushing or attesting on GHCR
  - the `github-release` job is skipped when running manually
- Keep Linux release packaging pure Go (`CGO_ENABLED=0`, zero dynamic shared-library dependencies verified with `readelf -d`) so release binaries run across Linux distributions without glibc version coupling.
- Keep `-buildvcs=false` with explicit `-ldflags` commit identity (`Version`, `Commit`, `CommitTime`) across release and container builds so build stamping stays deterministic.
- Keep Linux and Darwin archives on the same extra-file set from `scripts/pack_release_archive.sh` (binary, `testdata/minimal.binlog`, `testdata/sample-binlog/mysql-bin.000001`, archive-relative `incident.yaml`).
- Keep release artifact names in sync across:
  - `release.yml`
  - `packaging/nfpm.yaml`
  - `.goreleaser.yml`
  - `install.sh`
  - install examples in `README.md` and `README_ZH.md`

After pushing the version tag:

- Confirm the tag-triggered `release.yml` run succeeds, including all four build jobs, `package-linux`, `sbom`, `container`, and `github-release`.
- Confirm `ghcr.io/fanduzi/binlogviz` published the `vX.Y.Z`, `vX.Y`, and `latest` multi-arch (`linux/amd64`, `linux/arm64`) tags and passes `gh attestation verify oci://ghcr.io/fanduzi/binlogviz:vX.Y.Z --repo Fanduzi/BinlogVisualizer`.
- Confirm the GitHub Release is public and contains all 10 assets: 4 platform `.tar.gz` archives, 4 Linux `.deb`/`.rpm` packages, `binlogviz_X.Y.Z_sbom.spdx.json`, and `binlogviz_X.Y.Z_checksums.txt`.
- Download one archive (and `.deb`/`.rpm` on Linux) for the current host, verify its checksum and GitHub attestations (`gh attestation verify <file> --repo Fanduzi/BinlogVisualizer` and `--predicate-type https://spdx.dev/Document/v2.3`), and confirm `binlogviz --version` reports the tag version.
- Confirm `Fanduzi/homebrew-binlogviz/Casks/binlogviz.rb` has the target version and the same four `.tar.gz` checksums.
- Recheck that the public landing page loads.
