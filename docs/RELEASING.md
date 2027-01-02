# Releasing BinlogViz

The full step-by-step procedure is the release skill:
[.agents/skills/binlogviz-release/SKILL.md](../.agents/skills/binlogviz-release/SKILL.md).
Workflow details (runners, `CGO_ENABLED=0` static builds, `-buildvcs=false`, the Homebrew
token) are in [.github/workflows/README.md](../.github/workflows/README.md).
This page is the short checklist. If they disagree, fix them in the same PR.

## Rules

- At most one release per day, and only when `main` has at least one
  user-visible change since the last tag. A P0/P1 fix may ship as a hotfix
  right away. Never release once per PR.
- `main` takes the prep commit through the PR with a rebase merge
  (`gh pr merge --rebase`), so history stays linear; squash and merge commits are
  both disabled on the protected branch. Never push to `main` directly and never
  force-push.
- Tags are annotated, with the message `Release vX.Y.Z` and the tagger
  `Fan() <18501341937@163.com>`, on the prep commit. A pushed tag is never moved
  or deleted; a bad release is fixed by the next patch. If only the Homebrew
  sync failed, re-run that job.
- No AI-tool attribution or names in commits, branches, PR titles or bodies.
- No delivery evidence files (QA transcripts, run logs) in the repository.

## 1. Gates

On a clean checkout of the `main` commit that tip QA passed:

```bash
go test ./...
go vet ./...
go test -race ./...
goreleaser check
make release-check-test
```

Then build and smoke-test a packaged archive the way `ci.yml` does
(`scripts/pack_release_archive.sh`, then `scripts/release_smoke.sh`). The
`flashback e2e` job must be green on the same commit. After any change to
`release.yml`, `.goreleaser.yml`, `packaging/nfpm.yaml`, `install.sh`, or the
packing/smoke scripts, run `release.yml` with `workflow_dispatch` first.

## 2. The prep PR

One commit, `docs: prepare vX.Y.Z release notes and changelog`:

| File | Change |
|---|---|
| `docs/releases/release-notes-vX.Y.Z.md` | `# BinlogViz vX.Y.Z Release Notes`, release date, then `## Install or upgrade` first — required since v0.40.0 and enforced by `scripts/check-release-prep.sh` — followed by the sections the notes use: highlights, fixes, compatibility, known issues, tests and CI, verification. |
| `docs/releases/release-notes-vX.Y.Z.zh-CN.md` | `# BinlogViz vX.Y.Z 发布说明`, the same sections in the same order. |
| `CHANGELOG.md` | A `## vX.Y.Z` section with a `Release date:` line, a few user-facing bullets, and a `Related notes:` link to the English file. Keep `## [Unreleased]` above it, empty. |
| `docs/releases/README.md` | Add the version to the recent-version table. |

Do not change `README.md`, `README_ZH.md`, `install.sh` or
`docs/landing/index.html` for a release. They install from `releases/latest`
and name no version.

Then run `make release-check VERSION=vX.Y.Z`. It must print
`all release surfaces ready for vX.Y.Z`.

## 3. Tag

After the prep PR is fast-forwarded to `main` and its `verify` and
`Cloudflare Pages` checks pass:

```bash
git pull --ff-only origin main
make release-check VERSION=vX.Y.Z REF=HEAD
git tag -a vX.Y.Z -m "Release vX.Y.Z"
git push origin vX.Y.Z
```

## 4. Verify

- The `release.yml` run is green: `ci`, `release-prep`, `validate-homebrew`,
  all four builds, `package-linux`, `sbom`, `container`, and `github-release`.
- `gh release view vX.Y.Z` lists 10 assets:
  - 4 platform archives (`binlogviz_X.Y.Z_{darwin,linux}_{amd64,arm64}.tar.gz`)
  - 4 Linux packages (`binlogviz_X.Y.Z_linux_{amd64,arm64}.{deb,rpm}`)
  - `binlogviz_X.Y.Z_sbom.spdx.json` (SPDX 2.3 SBOM)
  - `binlogviz_X.Y.Z_checksums.txt` (SHA-256 manifest covering all 9 files above)
- One downloaded archive (and, on Linux, `.deb`/`.rpm` package) passes its
  checksum, and `binlogviz --version` reports X.Y.Z.
- Verify SLSA Build Provenance, SPDX SBOM, and GHCR container attestations:
  ```bash
  gh attestation verify binlogviz_X.Y.Z_linux_amd64.tar.gz --repo Fanduzi/BinlogVisualizer
  gh attestation verify binlogviz_X.Y.Z_linux_amd64.deb --repo Fanduzi/BinlogVisualizer
  gh attestation verify binlogviz_X.Y.Z_linux_amd64.rpm --repo Fanduzi/BinlogVisualizer
  gh attestation verify binlogviz_X.Y.Z_linux_amd64.tar.gz --repo Fanduzi/BinlogVisualizer \
    --predicate-type https://spdx.dev/Document/v2.3
  gh attestation verify oci://ghcr.io/fanduzi/binlogviz:vX.Y.Z --repo Fanduzi/BinlogVisualizer
  ```
- `Casks/binlogviz.rb` in `Fanduzi/homebrew-binlogviz` has version X.Y.Z and
  matching darwin and linux sha256 values.
- The `Cloudflare Pages` check succeeded, and https://binlogviz.pages.dev is
  live with no version string.
