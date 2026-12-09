# BinlogViz v0.47.0 发布说明

发布日期：2026-12-10

## 安装或升级

```bash
brew upgrade --cask binlogviz          # macOS
# Linux：重新运行 install.sh，它会解析最新版本
```

功能、性能与 CI 稳定性增强版本：没有修改或删除任何既有 CLI 参数、退出码或报告布局；`report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。

## 亮点

- **`--start-position` / `--stop-position` 接入融合并行引擎，提速 16.8×。** 本地单文件位置窗口现直接在 P5 融合 Map-Reduce 分片 Worker 中执行，补齐了本地选择器的最后一块串行回退路径。融合 Worker 全程校验 CRC32、跨常规事件与 zstd 压缩 `TRANSACTION_PAYLOAD_EVENT` 外帧精确追踪位置边界，并与时间、库表、`--dml`、GTID 及 `--thread-id` 过滤无缝组合，仅对跨位置边界的部分事务分片触发局部精确回放。在 Apple M4 Pro 真实字节基准上，`PositionWindow` 从 **362.22 MB/s** 提升至 **6,077.57 MB/s**（**16.8×**），堆分配字节减少 **99.3%**、分配次数减少 **98.8%**。
- **远端 binlog 读取支持显式 MySQL 客户端选项文件（`--defaults-file` 与 `--defaults-group-suffix`）。** `analyze`、`flashback` 与 `redo` 现可从显式指定的 `0600` `.my.cnf` 文件读取 `host`、`port`、`user`、`password`、`ssl-mode`、`ssl-ca`、`ssl-cert` 与 `ssl-key`（支持 `[client]`、`[binlogviz]` 及可选后缀段）。严格采用显式启用策略（绝不隐式读取 `~/.my.cnf`），对 `!include` / `!includedir` 与未知 `[binlogviz]` 配置项显式报错，遵循 `命令行标志 > --defaults-file > BINLOGVIZ_MYSQL_PASSWORD > 默认值` 优先级，报错绝不泄露密码，并已在 MySQL 8.4 `REQUIRE X509` 双向 TLS 真机上通过验证。
- **新增每日定时 Go Fuzz CI 与 AST/YAML 覆盖契约。** 新增 `.github/workflows/fuzz-nightly.yml`，每日定时及手动触发运行仓库全部 7 个 Go fuzz 目标（失败时自动上传 `fuzz-crashers` 产物），并由 `TestFuzzNightlyWorkflowCoversEveryFuzzTarget` 锁门，确保后续新增 fuzzer 不会漏配。

## 修复

- **修复共享数据库容器下的差分测试跨包并发竞态。** 为 `ci.yml` 与 `difftest-nightly.yml` 中全部 6 处差分 `go test` 命令加上 `-p 1`（由 `release_gate_ci_test.go` 锁门），并将 MariaDB 冲突拒绝用例的 GTID 获取改为同会话的 `@@last_gtid`，彻底消除多包并发写同一测试实例导致的误报。
- **消除交替分钟 spill 测试的 Linux RSS 碎片抖动并刷新运维文档。** 将 `TestAlternatingMinuteSpillStaysBounded` 改为流式逐条喂入 `Consume`，去掉 ~100 MB 的预分配事件切片（Linux arm64 子进程 GC 前峰值堆由 520 MB 降至 225 MB，全部 heap / RSS / spill / JSON 一致性断言保持不变）；同时修正双语 `limitations`、`analyze-behavior`、`production-readiness` 与无版本号落地页。

## 兼容性

- `report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。
- `--defaults-file` 与 `--defaults-group-suffix` 纯属增量显式扩展；未传入 `--defaults-file` 的既有调用行为完全不变。
- `--start-position` / `--stop-position` 融合路径在 1/2/4/8 Worker 下与串行执行输出逐字节一致的 JSON/文本报告、原始事件计数、`FormatObserver` 状态与边界/损坏错误。

## 已知问题 / 不在本次范围

- 多 GB/s 吞吐以热页缓存或高速本地 NVMe 为前提；冷云盘与远端 `--host` 复制流仍受存储或网络带宽约束。
- `--show-rows`、`--detail-store duckdb`、stdin 管道与远端 `--host` 复制流继续使用精确流式路径。

## 测试与 CI

- 真实服务器 CI 矩阵持续强制 0 skip 运行 MySQL 8.4.13（含 `TestRemoteTLSMutualAuthMySQL84/defaults_file_require_x509`）、MySQL 9.7.4、MySQL 8.0、MySQL 5.7.44 及 MariaDB 10.11.20 / 11.8.10 端到端与差分测试。
- 线上手动触发 `fuzz-nightly.yml`（`#48329368113`）已在 Ubuntu 上 2m43s 全部通过 7 个 Go fuzz 目标。
- 候选提交 `5108c40` 已全量通过 `go test -count=1 ./...`、`go vet ./...`、`go test -race -count=1 ./...`、`make codehealth`、`make lint`、`goreleaser check`、`make release-check-test`、打包归档冒烟与 Tip QA。

## 验证

打了 tag 的提交，其父提交（`5108c40`）包含全部已合并 PR（#550、#551、#552、#554、#557 与 #558）；`main` 已通过 `ci`、`lint`、`Cloudflare Pages`、线上 `fuzz-nightly.yml` 与 Tip QA（`verify`、`vet and race`、`darwin verify`、`flashback e2e`、`flashback e2e (MySQL 8.4)`、`flashback e2e (MySQL 9)`、`MariaDB flashback e2e`、`MySQL 5.7 compatibility`、`flashback difftest`、`codehealth`、`golangci-lint`、`release-prep self-test` 与 `landing overflow`）。
