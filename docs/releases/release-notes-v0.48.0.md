# BinlogViz v0.48.0 Release Notes

Release date: 2026-12-10

## Install or upgrade

```bash
brew upgrade --cask binlogviz          # macOS
# Linux: rerun install.sh, which resolves the latest release
# Container (linux/amd64, linux/arm64):
docker run --rm --read-only ghcr.io/fanduzi/binlogviz:v0.48.0 --version
```

Additive feature, container packaging, documentation, and codehealth release: no existing CLI flag, exit code, or output layout changed; `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.

## Highlights

- **Unix domain socket support (`--socket` and `.my.cnf` `socket=`) for remote binlog reads.** `analyze`, `flashback`, and `redo` can now connect to a local MySQL or MariaDB server over a Unix domain socket via `--socket <path>` or an opt-in `--defaults-file` carrying `socket=` (including standard `/etc/my.cnf` `[client]` sections that also list `port=3306`). Precedence follows standard client rules (`CLI --socket` / `--host` overrides file values, explicit CLI `--socket` combined with `--host` or `--port` exits 3, and in file-only mode `host=localhost` or a higher-precedence group's `socket=` selects the socket). `go-mysql` receives a slash-normalized Unix address so `caching_sha2_password` authenticates cleanly even with `--ssl-mode disabled`; `--ssl-mode verify_identity` is refused loudly (exit 3) on sockets while `disabled`, `preferred`, `required`, and `verify_ca` (including mTLS) work normally.
- **Minimal, non-root, read-only multi-arch OCI container image (`ghcr.io/fanduzi/binlogviz`).** Added a distroless (`gcr.io/distroless/cc-debian12:nonroot`, ~28 MB compressed) multi-stage `Dockerfile` supporting both local source builds (`docker build .`) and release packaging of pre-verified `manylinux2014` (`GLIBC_2.17`) binaries for `linux/amd64` and `linux/arm64`. Every PR runs `scripts/container_smoke.sh` under `--read-only` (verifying non-root user, `version --format json` commit identity, mounted binlog analysis, `stdin -`, `--tz Asia/Shanghai`, and CGO DuckDB with `--tmpfs /tmp`), and tag releases publish `vX.Y.Z`, `vX.Y`, and `latest` to GHCR after local release-stage smoke checks pass.
- **Zero oversized production or test files in `codehealth` baseline.** Split all 14 remaining oversized `*_test.go` files into 23 cohesive sibling test files (maximum 705 lines across all 37 files) while preserving all 1,462 test functions and pinned memory-test locations, clearing `"test_files"` in `internal/codehealth/baseline.json` to `{}` alongside `"files": {}`.

## Fixes

- **Refreshed GitHub front-door READMEs, bundled agent usage guides, and landing page copy.** Updated `README.md`, `README_ZH.md`, `docs/agents/USING-BINLOGVIZ{,.zh-CN}.md`, and `docs/landing/index.html` to reflect MariaDB 10.11/11.8 atomic flashback apply (`| mariadb`), localized `--lang --help`, opt-in `--defaults-file` and strict TLS/mTLS, `SHOW BINARY LOG STATUS`, MySQL 8.4/9.x live compatibility, and the two-tier parallel `mmap` Map-Reduce fast path with fused position filtering.

## Compatibility

- `report_version` stays 4, `plan_version` stays 2, and `flashback verify --format json` `schema_version` stays 1.
- `--socket` and option-file `socket=` are purely additive; existing TCP `--host` and `--defaults-file` invocations preserve identical behavior.
- The OCI container image is additive distribution alongside macOS/Linux tarballs, `install.sh`, and Homebrew cask.

## Known issues / out of scope

- Multi-GB/s throughput assumes warm OS page cache or fast local NVMe; cold cloud block storage and remote `--host` / `--socket` replication dumps remain I/O- or protocol-bound.
- `--show-rows`, `--detail-store duckdb`, stdin pipes, and live `--host` / `--socket` dumps continue to use the exact bounded streaming path.

## Tests and CI

- Live Unix domain socket verification passed on Ubuntu MySQL 8.0 (`flashback-e2e` `TestAnalyzeRemoteMySQL80`, including `FLUSH PRIVILEGES` + `--ssl-mode disabled`), live Docker `mysql:8.4.13`, and live Docker `mariadb:11.8.10` across `analyze`, `flashback`, `redo`, and `--defaults-file`.
- `ci/container smoke` passed on every PR, and a full `release.yml` `workflow_dispatch` dry-run (`#48568747826`) verified the `manylinux2014` → `container` release-stage smoke pipeline end to end on GitHub Actions.
- Full `go test -count=1 ./...`, `go vet ./...`, `-race` suites, `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build ./...`, `make codehealth`, `make lint`, `goreleaser check`, `make release-check-test`, and packaged archive smoke test all passed on `3ffbc8a`.

## Verification

The tagged commit's parent (`3ffbc8a`) carries the merged pull requests (#560, #564, #565, #566, and #568), and `main` passed `ci`, `lint`, `Cloudflare Pages`, and the `release.yml` `workflow_dispatch` container dry-run (`verify`, `vet and race`, `darwin verify`, `container smoke`, `flashback e2e`, `flashback e2e (MySQL 8.4)`, `flashback e2e (MySQL 9)`, `MariaDB flashback e2e`, `MySQL 5.7 compatibility`, `flashback difftest`, `codehealth`, `golangci-lint`, `release-prep self-test`, and `landing overflow`).
