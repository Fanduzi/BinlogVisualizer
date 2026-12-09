# BinlogViz v0.45.0 发布说明

发布日期：2026-12-09

## 安装或升级

```bash
brew upgrade --cask binlogviz          # macOS
# Linux：重新运行 install.sh，它会解析最新版本
```

功能增强与兼容性扩展版本：没有新增、删除或变更任何 CLI 参数、退出码或报告布局；`report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。

## 亮点

- **支持 MariaDB 10.11 与 11.8 原子 flashback apply（ADR 0034）。** `binlogviz flashback` 现可自动识别 MariaDB binlog 并生成 MariaDB 专用原子执行封装（使用标准 `GET DIAGNOSTICS` 与逐段 `@@error_count` 检查，避开 MySQL 专有的 `GET STACKED DIAGNOSTICS`）。ADR 0014 的全部安全保证在 MariaDB 上完整成立——干净往返、`--conflict guard` 行跳过、语句失败及 `--force` 整笔回滚、`XA START` 前失败持续阻断提交、截断文件隐式中止（`ERROR 1399`）、生成列 guard 失配留下只读会话（`ERROR 1231`），以及 MySQL/MariaDB 双向跨家族 `ERROR 1231` 拦截且零行修改。MySQL 生成脚本保持逐字节不变，原 `mariadb_apply_unsupported` 告警已移除。
- **过滤分析接入融合稠密数组快路径，提速 4.5×–5.1×。** 时间窗口（`--start`/`--end`）、库表过滤（`--include-schema`/`--exclude-schema`/`--include-table`/`--exclude-table`）与 `--dml` 过滤现全面接入 P5 融合分片 Worker，对跨窗口边界事务组使用分片局部回放，并对被过滤行保留完整的 CRC32 与恶意 JSON 校验。在 Apple M4 Pro 真实字节基准上，过滤吞吐从 **800–1,336 MB/s** 提升至 **4.09–6.06 GB/s**（**4.53×–5.10×**），堆分配次数降低 **73%–88%**，1/2/4/8 Worker 输出逐字节一致。
- **补齐 MySQL 8.4 LTS 与 MariaDB 10.11/11.8 真实服务器 CI 必选门禁。** CI 现于每个 PR 和发版上固定运行 `mysql:8.4.13` 往返与 guard SQL 集成测试，以及 `mariadb:10.11.20` 与 `mariadb:11.8.10` 双版本原子 flashback apply 矩阵，任何跳过或缺失 PASS 均判失败。
- **收紧性能防退化门禁并刷新双语核心文档。** 将 100 MiB 分析基准上限收紧至 `1,800 B/event` 与 `10 µs/event`，新增融合 Map-Reduce 分配上限守卫（`TestFusedAnalyzeAllocationCeiling`），并同步更新中英文 `analyze-behavior`、`limitations` 与 `architecture` 文档。

## 修复

- **CI 与发布工作流全面升级 Node 24 Actions 并加固下载缓存。** 将 `ci.yml`、`lint.yml`、`release.yml`、`difftest-nightly.yml` 中的全部 7 个 GitHub Actions 升级至 Node 24 原生大版本，新增 3 次 `go mod download` 重试，在宿主机完成带重试与 SHA256 校验的 Go 压缩包下载，并将 runner 的 `GOMODCACHE` 以读写方式挂载进 manylinux2014 构建容器。
- **在 `BINARY` 与 `PAD_CHAR_TO_FULL_LENGTH` 真实 flashback 测试中启用 MySQL 8.4。** 更新两项测试的版本门槛，使其在 MySQL 8.4 与 8.0 / 5.7 上同步执行。
- **拆分 `internal/guard/script.go` 并完成 codehealth 减债。** 将脚本复制与校验逻辑拆分至 `internal/guard/copy.go` 与 `internal/guard/verify.go`，移除了大文件基线豁免。

## 兼容性

- `report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。
- 没有任何 CLI 参数、退出码、报告节名或输出布局变化；MySQL flashback 生成的 SQL 与 v0.44.0 逐字节一致。
- MariaDB flashback 脚本现已支持原生安全执行，因此 `flashback --plan` 不再输出 `mariadb_apply_unsupported` 告警代码。

## 已知问题 / 不在本次范围

- 真实服务器 flashback apply 往返 CI 覆盖 MySQL 8.0、MySQL 8.4 LTS 与 MariaDB 10.11 / 11.8；MySQL 9.x 的真实服务器往返仍不在本次范围（离线版本矩阵解码与生成已覆盖）。
- MariaDB 11.8 即使在 `binlog_row_image=FULL` 下也不将生成列写入行镜像，含生成列的表整文件 flashback 会以退出码 6 拒绝；可通过 `--include-table` 仅选择无生成列的表。
- 多 GB/s 吞吐以热页缓存或高速本地 NVMe 为前提；冷云盘与远端复制流（`--host`）仍受 I/O 或网络带宽约束。

## 测试与 CI

- 真实 MariaDB 矩阵（`cmd/binlogviz/flashback_mariadb_e2e_test.go`，由 `TestReleaseMariaDBCIJobCannotBeSilenced` 锁定）在 `mariadb:10.11.20` 与 `mariadb:11.8.10` 上分别跑通全部 7 项顶层测试 / 24 个子测试且 0 skip，并验证 MySQL 8.4 跨家族拦截。
- 真实 MySQL 8.4 LTS 矩阵（`flashback-e2e-mysql84`，由 `cmd/binlogviz/release_mysql84_ci_test.go` 锁定）在 `mysql:8.4.13` 上跑通全部 24 项 cmd/binlogviz 服务器测试与 3 项 `internal/guard` `OnServer` 测试且 0 skip。
- 过滤融合快路径测试覆盖 1/2/4/8 Worker 与串行路径逐字节等价、空窗口退出码 2 精确报错以及排除行上的损坏 CRC/JSON 检出。
- 打 tag 前已全量通过 `go test -count=1 ./...`、`go vet ./...`、`go test -race -count=1 ./...`、`make codehealth`、`make lint`、`goreleaser check`、`make release-check-test`、打包归档冒烟测试以及 `release.yml` 四平台预演。

## 验证

打了 tag 的提交，其父提交（`276236f`）包含全部已合并 PR（#525、#526、#527 与 #528）；`main` 已通过 `ci`、`lint`、`Cloudflare Pages`、Tip QA 与 `release.yml` 全平台预演（`verify`、`vet and race`、`darwin verify`、`flashback e2e`、`flashback e2e (MySQL 8.4)`、`MariaDB flashback e2e`、`MySQL 5.7 compatibility`、`flashback difftest`、`codehealth`、`golangci-lint`、`release-prep self-test`、`landing overflow`、`validate-homebrew` 与四平台归档构建）。
