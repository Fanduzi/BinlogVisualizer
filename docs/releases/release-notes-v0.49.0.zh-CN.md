# BinlogViz v0.49.0 发布说明

发布日期：2027-01-02

## 安装或升级

```bash
brew upgrade --cask binlogviz          # macOS
# Linux：重新运行 install.sh，它会解析最新版本
# 容器（linux/amd64、linux/arm64）：
docker run --rm --read-only ghcr.io/fanduzi/binlogviz:v0.49.0 --version
```

1.0 前的重要次版本：全面切换至纯 Go（`CGO_ENABLED=0`）静态构建与 `distroless/static` 容器镜像，`flashback` 与 `redo` 正式毕业至 GA（新增 `redo --plan` `plan_version: 1` 与根级 `COMPATIBILITY.md`），补齐 `workflow` 并行 Map-Reduce 与 Markdown/HTML 语句指纹渲染，支持本地 `.gz`/`.zst` 压缩 binlog 透明读取与静态加密 binlog 识别，并包含两项 1.0 前破坏性清理：移除遗留 `--detail-store duckdb`（`--detail-store none` 保留为过渡期无操作参数），以及 `flashback --plan` 移除 `"experimental"` 字段并将 `plan_version` 从 `2` 升至 `3`。`report_version` 仍是 `4`，`flashback verify --format json` 的 `schema_version` 仍是 `1`。

## 亮点

- **纯 Go（`CGO_ENABLED=0`）静态构建、`distroless/static` 容器镜像与 DuckDB 移除（#585）。** 移除 `internal/detailstore`、`github.com/marcboeker/go-duckdb` 及其传递 CGO 依赖。将全仓库构建、CI、`.goreleaser.yml`、`Dockerfile`（`gcr.io/distroless/static-debian12:nonroot`）与 `release.yml` 全面切换为纯 Go（`CGO_ENABLED=0`），以原生静态 Linux 二进制替代 `manylinux2014` CGO 交叉构建容器，同时保持发布归档命名、校验和、Homebrew cask 同步与多架构 GHCR 容器发布不变。`--detail-store none` 继续作为过渡期无操作参数被接受，`--detail-store duckdb` 现退出 `3`（`usage`）并给出迁移至默认有界流式与溢出引擎的指引。
- **`flashback` 与 `redo` 正式 GA、新增 `redo --plan`（`plan_version: 1`）与 `COMPATIBILITY.md`（#588）。** 将 `flashback`、`flashback verify` 与 `redo` 毕业至 GA：移除无条件输出的 `[experimental]` stderr 提示行与 `--help` 中的 `[experimental]` 前缀，同时保留 SQL 审核头、`flashback verify` 摘要校验与 fail-closed 拒绝机制。按 ADR 0010 从 `flashback --plan` JSON 输出中移除 1.0 前的 `"experimental"` 键，并将 `plan_version` 从 `2` 升至 `3`（同步更新 `docs/schema/flashback-plan.json`）。新增 `redo --plan` JSON 预演输出（`plan_version` 为 `1`，报告事务数、语句数、透传语句数、行数、按表统计、拒绝详情与告警码），发布 Draft 2020-12 Schema `docs/schema/redo-plan.json` 并注册 `binlogviz schema redo-plan`。新增根级 `COMPATIBILITY.md`，明确 `v1.x` 语义化版本策略、CLI/标准流/退出码（0–11）稳定性承诺、JSON Schema 演进规则、弃用策略以及 `--top` 对全部五个 `--top-*` 参数的继承契约。
- **透明读取 `.gz`/`.zst` 压缩 binlog 与静态加密 binlog 识别（#587）。** 基于魔数检测，在 `analyze`、`flashback`、`redo`、`workflow` 与标准输入管道（`-`）中支持本地 `.gz`（gzip）和 `.zst`（zstd）压缩 binlog 透明读取，自动绕过 `mmap` Map-Reduce 分片进入有界流式解析器。扩展 `--from-dir --prefix` 文件发现以按数字序号排序压缩与未压缩轮转文件，并显式拒绝重复序号冲突（退出码 `4`，`details.reason: "duplicate_sequence"`），将损坏或截断的压缩流归类为 `exit 5`（`details.reason: "corrupt_archive"`）。新增对 MySQL 8.0+ 静态加密 binlog（`binlog_encryption=ON`，头魔数 `0xfd'bin'`，无论原始文件或封装在 `.gz`/`.zst` 内）的显式检测，返回结构化 `unsupported` 退出码 `9`（`details.reason: "encrypted_binlog"`），指引运维通过 `--host`、`--socket` 或 `--defaults-file` 拉取已解密流。
- **`workflow` 并行 Map-Reduce 加速、`plan.yaml` 能力对齐与 Markdown/HTML 语句指纹（#586）。** 将 `workflow run` 与 `workflow resume` 的本地文件分析窗口接入并行 Map-Reduce 引擎（对不满足条件的输入保持有序流式回退），并将工作流分析产物的格式与文件覆盖诊断与 `analyze` 对齐。扩展 `workflow` `plan.yaml`，新增 `workload_id`（默认与按窗口覆写，使工作流生成的 `compare` 与 `trend` 报告可得出 `comparable` 结论）、`index_file`（默认与按窗口输入覆写）、`schema_file`/`schema_file_db`、`dml`、`thread_id`、`include_gtids`/`exclude_gtids` 与 `top_threads`/`top_rows`/`top_fingerprints`，并在 `workflow describe` 及其已发布 JSON Schema 中增量补充 `workload_id` 字段。补齐 `--format markdown` 与 `--format html` 报告中的 ADR 0026 语句指纹（Statement Fingerprints）渲染（遵循 `--top-fingerprints`、`--sql-context off`、溢出提示、转义/XSS 安全与中英文双语本地化），并为本地 binlog 的 HTML 报告补充简洁可复制的后续 CLI 提示（`analyze` / `flashback --plan`）。

## 修复

- **双语落地页故障排查演示（#584）。** 在落地页新增中英文故障排查演示（`docs/landing/media/binlogviz-{en,zh-CN}.{jpg,mp4}` 及 720p 移动端版本），展示 BinlogViz 如何将写入尖峰定位到单条事务，支持按语言优先加载封面图与点击延迟播放，并补齐资产大小/类型校验、语言切换与溢出检测，同时保持 HTML 体积预算与无版本号门禁通过。
- **MySQL 8.0.46 CI 服务镜像锁定与生产就绪度文档刷新（#588）。** 将 MySQL 8.0 CI `flashback e2e` 服务锁定至 `mysql:8.0.46`（含宿主机挂载 Unix socket 实测验证），并更新 `docs/engineering/production-readiness.md`。

## 兼容性

- **破坏性变更（`flashback --plan`）**：移除 1.0 前 `"experimental"` 键，`plan_version` 从 `2` 升至 `3`（已重新生成 `docs/schema/flashback-plan.json`）。
- **破坏性变更（`--detail-store duckdb`）**：移除遗留 DuckDB 详情存储；`--detail-store duckdb` 现退出 `3`（`usage`）并输出迁移指引；`--detail-store none` 保留为过渡期无操作参数。
- **增量变更**：新增 `redo --plan`（`plan_version` 为 `1`，`docs/schema/redo-plan.json`、`binlogviz schema redo-plan`）；`workflow describe` 保持 `schema_version` `1` 并增量补充 `workload_id` 字段；退出码 `9`（`unsupported`）新增静态加密 binlog 分类（`details.reason: "encrypted_binlog"`），退出码 `4` 新增重复序号冲突分类（`details.reason: "duplicate_sequence"`），退出码 `5` 新增损坏压缩归档分类（`details.reason: "corrupt_archive"`）。
- **保持不变**：`analyze` 的 `report_version` 仍是 `4`，`flashback verify --format json` 的 `schema_version` 仍是 `1`，其余既有 CLI 参数、退出码语义（0–11）与输出布局均保持兼容。

## 已知问题 / 不在本次范围

- 多 GB/s 吞吐以热页缓存或高速本地 NVMe 为前提；冷云盘、`.gz`/`.zst` 压缩输入与远端 `--host` / `--socket` 复制流仍受存储、解压或协议带宽约束。
- `--show-rows`、`.gz`/`.zst` 压缩输入、stdin 管道与存活服务器 `--host` / `--socket` 转储继续使用精确有界流式路径。
- 本地解密 MySQL 8.0+ 静态加密 binlog（`0xfd'bin'`）不在范围之内；请通过 `--host`、`--socket` 或 `--defaults-file` 从服务端读取解密后的事件流。

## 测试与 CI

- 候选提交 `4341a72` 已全量通过 `go test -count=1 ./...`、`go vet ./...`、`go test -race -count=1 ./...`、`goreleaser check`、`make release-check-test`、`make codehealth`、`make lint` 与打包归档冒烟。
- 纯 Go（`CGO_ENABLED=0`）静态构建（Linux 经 `readelf` 校验、macOS 经 `otool -L` 校验零 C++/DuckDB 依赖）与 `gcr.io/distroless/static-debian12:nonroot` `--read-only` 容器冒烟已在 CI 与发布演练中全部通过。
- 已在 `main` 上执行 `release.yml` `workflow_dispatch` 演练（`#53225939704`），端到端验证了四平台纯 Go 构建（`darwin/{amd64,arm64}`、`linux/{amd64,arm64}`）、`validate-homebrew`、`release-prep`、全量 `ci` 矩阵与 `container` 镜像冒烟，同时按预期跳过 GitHub Release 与 GHCR 发布。

## 验证

打了 tag 的提交，其父提交（`4341a72`）包含全部已合并 PR（#584、#585、#586、#587 与 #588）；`main` 已通过 `ci`、`lint`、`Cloudflare Pages` 与 `release.yml` `workflow_dispatch` 演练（`verify`、`vet and race`、`darwin verify`、`container smoke`、`flashback e2e`、`flashback e2e (MySQL 8.4)`、`flashback e2e (MySQL 9)`、`MariaDB flashback e2e`、`MySQL 5.7 compatibility`、`flashback difftest`、`codehealth`、`golangci-lint`、`release-prep self-test` 与 `landing overflow`）。
