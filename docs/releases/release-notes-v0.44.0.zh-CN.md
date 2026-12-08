# BinlogViz v0.44.0 发布说明

发布日期：2026-12-08

## 安装或升级

```bash
brew upgrade --cask binlogviz          # macOS
# Linux：重新运行 install.sh，它会解析最新版本
```

无缝性能与稳定性升级：没有新增、删除或变更任何 CLI 参数、退出码或输出布局；`report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。

## 亮点

- **双层混合并行分析引擎，带来 100× 级 `binlogviz analyze` 吞吐跃升（ADR 0033）。** 本地 ROW binlog 现按事务边界索引、通过 64 位只读 `mmap` 读取（管道、stdin 与 32 位平台自动回退 4 MiB 缓冲读）、开启硬件 CRC32 校验，并由融合原生线宽扫描器与稠密数组累加器多核无锁扫描、最终确定性有序归约。在真实 MySQL 8.0/8.4 binlog 上（Apple M4 Pro，12 核），进程内分析吞吐从 **18.7–66.7 MB/s** 提升至 **1.90–7.10 GB/s**（小事务 OLTP、批量 DML、宽表 JSON 与多文件四类负载全面实现 **101×–198×** 加速），堆分配次数下降 **99.93%–99.96%**；罕见协议类型与字面量采集模式仍由 `go-mysql` 精确兜底。
- **零分配安全校验与极速 SQL 指纹归一化。** 二进制 JSON 偏移与嵌套深度校验改为内联零反射扫描；zstd 压缩的 `TRANSACTION_PAYLOAD_EVENT` 改为池化单遍解压且保持事务原子性；`TABLE_MAP` 列计划按原始字节缓存复用；SQL 指纹结合 256 槽原文快表、ASCII 查表引号快跳与重复字面量元组折叠。
- **`flashback`、`redo` 与 `analyze --show-rows` 谓词下推。** 时间窗口与表过滤现下推至原始事件头和 `TABLE_MAP` 阶段，在进入行解码前直接跳过无关表（50% 选择率下提速 1.88×、分配减少 53.8%，在单表精准恢复场景下收益随过滤比线性放大）。
- **随仓库发布完整工程复盘博客。** 性能画像、硬件天花板测算、双层架构与回归验证经验已整理至 [从 18 MB/s 到 7 GB/s：纯 Go 实现 MySQL ROW Binlog 分析 100 倍性能跃升](../blog/100x-mysql-binlog-analyze-engine.zh-CN.md)（[English](../blog/100x-mysql-binlog-analyze-engine.md)）。

## 修复

- **修复 `--schema-file` 并发解析竞态。** schema 定义键缓存改为按单次解析隔离，`schemacatalog.Catalog` 并发访问加锁保护。
- **加固 HTML 报告并补齐 `compare`/`trend` 的 `--tz` 传递。** ECharts tooltip 安全转义表名，数值列改为按原始值排序，`localStorage` 增加异常保护，修复 `trend` 浅色主题图例展示，`--tz` 正确透传到 `compare` 和 `trend` 文本输出，并在可比性证据中记录 DML 与 `thread_ids` 过滤条件。
- **加固发布构建与模块解耦。** Linux 发布构建在解压下载的 Go 压缩包前先校验 SHA256，`internal/analyzer` 解除对 SQL planner 的直接依赖，仓库死代码清零。

## 兼容性

- `report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。
- 没有任何 CLI 参数、退出码、报告节名、JSON 字段或 text/Markdown/HTML/CSV/TSV 布局变化。
- 覆盖 MySQL 5.7/8.0/8.4/9.7、MariaDB 10.11/11.8、zstd 负载及恶意 fixture 的差分测试证明，原生快路径与兜底路径输出的 JSON 报告逐字节一致。

## 已知问题 / 不在本次范围

- 多 GB/s 吞吐以热页缓存或高速本地 NVMe 为前提；在冷盘云盘（如 EBS gp3）或远端复制流（`--host`）场景下，总耗时受存储或网络带宽限制，但 CPU 占用已大幅降低。
- `--detail-store duckdb`、`--show-rows`、stdin 管道、远端流以及遇到跨分片未闭合事务组时，引擎自动回退到精确串行执行。
- 热点行在 8,192 个唯一主键以内完全精确；超出上限后，并行 Space-Saving 归约遵循标准 `ε = 1/k` 有界内存误差界。

## 测试与 CI

- 差分预言机（`TestFastDifferentialOracle` 与 `internal/binlog/fast_oracle_test.go`）在 50+ 真实 MySQL 5.7/8.0/8.4/9.7、MariaDB 10.11/11.8、zstd 与恶意 fixture 上验证 JSON 逐字节等价，并覆盖 1/2/4/8 Worker 等价性与 54.6 万次字面量元组折叠 fuzz。
- 谓词下推回归（`cmd/binlogviz/predicate_pushdown_test.go`）验证 `flashback`、`redo` 与 `analyze --show-rows` 的 SQL、JSON、DDL/MINIMAL 拒绝与大小写折叠冲突一致性。
- 全仓 `go test ./...`、`go vet ./...`、`go test -race ./...`、`make codehealth`（0 死代码）、`make lint`、`goreleaser check`、打包归档冒烟与 54 项真实 binlog CLI 端到端验收全部通过，且打 tag 前完成了 `release.yml` 四平台预演。

## 验证

打了 tag 的提交，其父提交包含全部已合并 PR（#510 与 #517）；`main` 已通过 `ci`、`lint`、`Cloudflare Pages` 与 `release.yml` 全平台预演（`verify`、`vet and race`、`darwin verify`、`flashback e2e`、`flashback difftest`、`MySQL 5.7 compatibility`、`codehealth`、`golangci-lint`、`release-prep self-test`、`landing overflow`、`validate-homebrew` 与四平台归档构建）。
