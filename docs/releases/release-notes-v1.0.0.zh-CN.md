# BinlogViz v1.0.0 发布说明

发布日期：2027-01-03

## 安装或升级

```bash
# macOS（Homebrew Cask）
brew upgrade --cask binlogviz

# Linux：重新运行 install.sh（自动解析最新版本），或安装原生 .deb / .rpm 包
curl -fsSLO https://raw.githubusercontent.com/Fanduzi/BinlogVisualizer/main/install.sh
sh ./install.sh
sudo apt install ./binlogviz_1.0.0_linux_<arch>.deb    # Debian / Ubuntu（amd64、arm64）
sudo dnf install ./binlogviz_1.0.0_linux_<arch>.rpm    # RHEL / Rocky / Fedora（amd64、arm64）

# 容器（linux/amd64、linux/arm64，非 root distroless/static）
docker run --rm --read-only ghcr.io/fanduzi/binlogviz:v1.0.0 --version

# 供应链证明校验（SLSA 构建溯源、SPDX 2.3 SBOM、OCI 容器证明）
gh attestation verify binlogviz_1.0.0_linux_amd64.tar.gz --repo Fanduzi/BinlogVisualizer
gh attestation verify binlogviz_1.0.0_linux_amd64.tar.gz --repo Fanduzi/BinlogVisualizer \
  --predicate-type https://spdx.dev/Document/v2.3
gh attestation verify oci://ghcr.io/fanduzi/binlogviz:v1.0.0 --repo Fanduzi/BinlogVisualizer
```

`v1.0.0` 是 BinlogViz 自 `v0.49.0` 正式毕业的 GA 里程碑版本：`docs/engineering/production-readiness.md` 全部 25 项生产就绪验收条目均已 **MET（25/25）**，全平台交付零 CGO 依赖的纯 Go（`CGO_ENABLED=0`）静态二进制，且根目录 `COMPATIBILITY.md` 规定的 `v1.x` 语义化版本（SemVer 2.0.0）稳定性承诺正式生效。本次发布新增纯 Go 只读 stdio MCP Server（`binlogviz mcp`）、根仓库可安装 DBA Agent Skill（`skills/binlogviz/`）、企业级 Linux `.deb`/`.rpm` 打包与 SPDX 2.3 SBOM / GitHub Artifact Attestations 供应链证明，并彻底移除已弃用的 `--detail-store` CLI 参数。全部 14 份已发布 Draft 2020-12 JSON Schema 版本均与 `v0.49.0` 保持一致。

## 亮点

- **纯 Go 只读 stdio MCP Server（`binlogviz mcp`）（#590）。** 基于 `github.com/modelcontextprotocol/go-sdk` 内置只读 Model Context Protocol 服务，提供 8 个与 JSON Schema 对齐的只读工具（`analyze_binlog`、`compare_reports`、`trend_snapshots`、`plan_flashback`、`plan_redo`、`list_snapshots`、`show_snapshot`、`describe_workflow`）。支持快速输出工具目录与安全策略的 `--list-tools` 探测、必需 `--allow-dir` 词法与符号链接防逃逸沙箱（可选 `--allow-any-path` 与独立 `--snapshot-dir`）、stdin 与设备文件拒绝、默认关闭且需显式 `--allow-remote` 开启的只读远程流（工具 Schema 不暴露 `password` 或 `detail_store` 字段）、fail-closed 限流的 `--max-output-bytes`（默认 `262144`，256 KiB）与 `--max-concurrent`（默认 `2`）、凭据脱敏以及中英文配置文档（`docs/recipe/mcp{,.zh-CN}.md`、`docs/reference/cli{,.zh-CN}.md`）。
- **根仓库可安装 DBA Agent Skill（`skills/binlogviz/`）（#591）。** 新增 `skills/README.md`、`skills/binlogviz/SKILL.md` 与 `skills/binlogviz/references/exit-codes.md`，支持通过 `npx skills add Fanduzi/BinlogVisualizer --skill binlogviz` 一键安装，并随每份发布 tar 包及 Linux `.deb`/`.rpm` 包离线分发。内置 MCP 优先、CLI 回退的 MySQL / MariaDB `ROW` binlog 排障、compare/trend 工作流与安全只读 flashback/redo 规划流程，并由自动化技能与归档防漂移测试锁住。
- **企业级 Linux `.deb`/`.rpm` 打包、SPDX 2.3 SBOM 与 GitHub Artifact Attestations（#592）。** 通过 `packaging/nfpm.yaml`（与 `.goreleaser.yml` 同步，并由 `scripts/package_smoke.sh` 校验）新增原生 Linux `.deb` 与 `.rpm`（`amd64`、`arm64`）包，安装 `/usr/bin/binlogviz` 及许可证、双语文档、`COMPATIBILITY.md`、全部 14 份 Draft 2020-12 JSON Schema 与离线 `skills/` 目录。新增 SPDX 2.3 SBOM 生成（通过锁定版本 `anchore/sbom-action@v0.24.4` 产出 `binlogviz_1.0.0_sbom.spdx.json`），将 Release 扩展为确定性的 10 项产物清单（含 SHA-256 `checksums.txt` 与 Homebrew Cask 同步），并接入 `actions/attest@v4` 为 Release 资产签发 SLSA Build Provenance 与 SPDX 2.3 SBOM 证明，同时为 `ghcr.io/fanduzi/binlogviz` 多架构容器镜像附加 BuildKit SBOM/provenance 与 OCI 镜像仓溯源证明。
- **彻底移除已弃用的 `--detail-store` CLI 参数与 `v1.0` GA 文档收口（#593）。** 从 `analyze` 中彻底移除 `--detail-store` 参数以保持简洁的纯 Go `v1.0` CLI 接口面（传入后退出码 `3` / `usage`，报 `unknown flag: --detail-store`）；更新 `scripts/container_smoke.sh`，在 `--read-only` distroless 容器内验证 `binlogviz mcp --allow-dir . --list-tools` 与 `--detail-store` 拒绝行为；同步收口 `COMPATIBILITY.md`、`docs/engineering/production-readiness.md`（25/25 MET）、双语 README、无版本号落地页与发布文档。

## 兼容性

- **破坏性变更（`analyze --detail-store`）**：已彻底移除 `--detail-store` 参数（传入 `none`、`duckdb` 或任何值均报 `unknown flag: --detail-store`，以退出码 `3` / `usage` 退出）。请从既有脚本中移除 `--detail-store`；BinlogViz 始终使用纯 Go 有界流式与未链接临时文件溢出引擎。
- **JSON 契约保持不变**：全部 14 份已发布 Draft 2020-12 JSON Schema（`docs/schema/*.json`、`binlogviz schema <name>`）均与 `v0.49.0` 保持完全一致的版本号：
  - `analyze`（`report_version: 4`）
  - `flashback --plan`（`plan_version: 3`）
  - `redo --plan`（`plan_version: 1`）
  - `flashback verify`、`compare`、`trend`、`snapshot`（`list`、`show`）、`workflow`（`validate`、`describe`、`status`、`clean`、`export`）与 `version`（`schema_version: 1`）
- **`v1.x` 稳定性承诺**：自 `v1.0.0` 起按 `COMPATIBILITY.md` 执行语义化版本 2.0.0 规则——CLI 子命令与参数、stdout/stderr 通道分离、冻结退出码（0–11）、JSON Schema 演进规则及弃用策略在 `v1.x` 周期内持续生效。

## 已知问题 / 不在本次范围

- `binlogviz mcp` 保持严格只读：快照变更操作（`save`/`rename`/`delete`）、`workflow run`/`clean`、拆分 SQL 落盘以及向 MySQL/MariaDB 执行生成 SQL 均刻意排除在范围之外。远程 `COM_BINLOG_DUMP` 默认禁用，仅在显式指定 `--allow-remote` 时开启。
- 多 GB/s 吞吐以热页缓存或高速本地 NVMe 为前提；冷云盘、`.gz`/`.zst` 压缩归档、stdin 管道与存活服务器 `--host` / `--socket` 复制流仍受存储、解压或协议带宽约束。
- 本地解密 MySQL 8.0+ 静态加密 binlog（`0xfd'bin'`）不在范围之内；请通过 `--host`、`--socket` 或 `--defaults-file` 从服务端读取解密后的事件流。
- 缺少 `ROW` 镜像的完整 `STATEMENT` / `MIXED` binlog 分析与常驻守护进程 / `--follow` 跟踪仍属于显式非目标（见 `COMPATIBILITY.md`、`docs/concept/limitations.md`）。

## 测试与 CI

- 候选提交 `7319b43` 已全量通过本地门禁：`CGO_ENABLED=0 go test -count=1 ./...`、`go vet ./...`、`go test -race ./...`、`goreleaser check`、`make release-check-test`、`make codehealth` 与 `make lint`。
- 在 `7319b43` 上执行完整 `release.yml` `workflow_dispatch` 演练（`#53264086512`），21/21 个可运行作业全部绿灯——覆盖四平台纯 Go 原生构建（`darwin/{amd64,arm64}`、`linux/{amd64,arm64}`）、`package-linux`（`.deb`/`.rpm` 打包与 `scripts/package_smoke.sh` 冒烟）、`sbom`（76 个包的 SPDX 2.3 SBOM 校验）、`container`（`--read-only` distroless 冒烟）、`validate-homebrew`、`release-prep` 及完整 `ci` 矩阵——同时按预期跳过仅 tag 触发的 `github-release` 发布与证明签名门禁。
- 真实 stdio JSON-RPC MCP Tip QA 已针对真实夹具端到端验证全部 8 个已注册 `binlogviz mcp` 工具、`--list-tools`、`--allow-dir` 符号链接沙箱拦截、`--allow-remote` 默认拒绝及 `--max-output-bytes` 上限截断。
- 生产就绪验收清单（`docs/engineering/production-readiness.md`）：**25/25 MET**（0 PARTIAL、0 NOT MET）。

## 验证

打了 tag 的提交，其父提交（`7319b43`）包含全部已合并 PR（#590、#591、#592 与 #593）；`main` 已通过 `ci`（`#53264082230`）、`lint`（`#53264082281`）、`Cloudflare Pages` 与 `release.yml` `workflow_dispatch` 演练（`#53264086512`）。
