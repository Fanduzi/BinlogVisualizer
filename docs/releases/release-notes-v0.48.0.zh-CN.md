# BinlogViz v0.48.0 发布说明

发布日期：2026-12-10

## 安装或升级

```bash
brew upgrade --cask binlogviz          # macOS
# Linux：重新运行 install.sh，它会解析最新版本
# 容器（linux/amd64、linux/arm64）：
docker run --rm --read-only ghcr.io/fanduzi/binlogviz:v0.48.0 --version
```

功能、容器分发、文档对齐与代码健康度版本：没有修改或删除任何既有 CLI 参数、退出码或报告布局；`report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。

## 亮点

- **远程 binlog 读取支持 Unix Domain Socket（`--socket` 与 `.my.cnf` `socket=`）。** `analyze`、`flashback` 与 `redo` 现可通过 `--socket <path>` 或显式 `--defaults-file` 中的 `socket=` 连接本机 MySQL / MariaDB 实例（兼容标准 `/etc/my.cnf` `[client]` 段同时存在 `port=3306` 与 `socket=` 的常见写法）。优先级遵循标准客户端语义（命令行 `--socket`/`--host` 覆盖文件配置，命令行同时传 `--socket` 与 `--host`/`--port` 时退出 3，仅由选项文件决定时 `host=localhost` 或更高优先级段的 `socket=` 选择 socket）。传入 `go-mysql` 的地址保证带 `/` 使 `c.proto="unix"`，从而 `--ssl-mode disabled` 下 `caching_sha2_password` 也能正常认证；socket 模式下 `--ssl-mode verify_identity` 显式拒绝（退出 3），`disabled`、`preferred`、`required` 与 `verify_ca`（含 mTLS）均正常工作。
- **最小化、非 root、只读多架构 OCI 容器镜像（`ghcr.io/fanduzi/binlogviz`）。** 新增基于 `gcr.io/distroless/cc-debian12:nonroot`（压缩体积 ~28 MB）的多阶段 `Dockerfile`，同时支持本地源码构建（`docker build .`）和发布流水线直接封装已校验的 `manylinux2014`（`GLIBC_2.17`）`linux/amd64`、`linux/arm64` 二进制。每个 PR 均通过 `scripts/container_smoke.sh` 在 `--read-only` 下验证非 root 身份、`version --format json` 提交号、挂载 binlog 分析、`stdin -`、`--tz Asia/Shanghai` 及带 `--tmpfs /tmp` 的 CGO DuckDB；打 tag 发布时通过本地镜像冒烟后推送 `vX.Y.Z`、`vX.Y` 与 `latest` 至 GHCR。
- **`codehealth` 基线实现生产与测试超长文件双清零。** 将最后 14 个超 800 行 `*_test.go` 文件按职责内聚拆分为 23 个同级测试文件（全部 37 个文件最大 705 行），完整保留全部 1,462 个 `Test*` 函数与内存测试固定路径，`internal/codehealth/baseline.json` 的 `"test_files"` 与 `"files"` 均已清零为 `{}`。

## 修复

- **同步 GitHub 首页 README、发布包内 Agent 使用指南与落地页文案。** 刷新 `README.md`、`README_ZH.md`、`docs/agents/USING-BINLOGVIZ{,.zh-CN}.md` 与 `docs/landing/index.html`，修正并补齐 MariaDB 10.11/11.8 原子 flashback（`| mariadb`）、`--lang` 本地化 `--help`、显式 `--defaults-file` 与严格 TLS/mTLS、`SHOW BINARY LOG STATUS`、MySQL 8.4/9.x 实测兼容性，以及支持位置窗口融合的双层并行 `mmap` Map-Reduce 路径。

## 兼容性

- `report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。
- `--socket` 与选项文件 `socket=` 纯属增量能力；既有 TCP `--host` 与 `--defaults-file` 调用行为完全不变。
- GHCR OCI 容器镜像作为 macOS/Linux 归档、`install.sh` 与 Homebrew cask 之外的增量分发通道。

## 已知问题 / 不在本次范围

- 多 GB/s 吞吐以热页缓存或高速本地 NVMe 为前提；冷云盘与远端 `--host` / `--socket` 复制流仍受存储或协议带宽约束。
- `--show-rows`、`--detail-store duckdb`、stdin 管道与存活服务器 `--host` / `--socket` 转储继续使用精确有界流式路径。

## 测试与 CI

- 真实 Unix domain socket 端到端测试已在 CI Ubuntu 宿主机 MySQL 8.0（`flashback-e2e` `TestAnalyzeRemoteMySQL80`，含 `FLUSH PRIVILEGES` + `--ssl-mode disabled`）、Docker `mysql:8.4.13` 与 Docker `mariadb:11.8.10` 上全量通过，覆盖 `analyze`、`flashback`、`redo` 与 `--defaults-file`。
- 每个 PR 均运行并通过 `ci/container smoke`，并在 `main` 上执行 `release.yml` `workflow_dispatch` 演练（`#48568747826`）端到端验证了 `manylinux2014` → `container` 发布镜像冒烟全链路。
- 候选提交 `3ffbc8a` 已全量通过 `go test -count=1 ./...`、`go vet ./...`、`-race` 套件、`GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build ./...`、`make codehealth`、`make lint`、`goreleaser check`、`make release-check-test` 与打包归档冒烟。

## 验证

打了 tag 的提交，其父提交（`3ffbc8a`）包含全部已合并 PR（#560、#564、#565、#566 与 #568）；`main` 已通过 `ci`、`lint`、`Cloudflare Pages` 与 `release.yml` `workflow_dispatch` 容器演练（`verify`、`vet and race`、`darwin verify`、`container smoke`、`flashback e2e`、`flashback e2e (MySQL 8.4)`、`flashback e2e (MySQL 9)`、`MariaDB flashback e2e`、`MySQL 5.7 compatibility`、`flashback difftest`、`codehealth`、`golangci-lint`、`release-prep self-test` 与 `landing overflow`）。
