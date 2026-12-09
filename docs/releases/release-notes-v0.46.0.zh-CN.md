# BinlogViz v0.46.0 发布说明

发布日期：2026-12-09

## 安装或升级

```bash
brew upgrade --cask binlogviz          # macOS
# Linux：重新运行 install.sh，它会解析最新版本
```

功能、性能与兼容性增强版本：没有修改或删除任何既有 CLI 参数、退出码或报告布局；`report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。

## 亮点

- **远端 `--host` 读取支持严格 TLS 证书校验与 mTLS 双向认证。** `analyze`、`flashback`、`redo` 现支持 `--ssl-mode verify_ca`（校验 CA 证书链）和 `--ssl-mode verify_identity`（校验 CA 证书链与主机名/SAN），并新增 `--ssl-ca`、`--ssl-cert`、`--ssl-key` 以支持自定义根 CA 与 `REQUIRE X509` 客户端证书认证。TLS 握手与证书校验失败统一归类为 `input`/`tls`（退出码 4），`preferred` 模式绝不会降级明文。
- **zstd 压缩事务（`binlog_transaction_compression=ON`）接入融合并行快路径，提速 7.25×。** Stage 0 事务边界索引与 P5 融合分片 Worker 现可直接以池化单遍 zstd 解压扫描 `TRANSACTION_PAYLOAD_EVENT` 帧，同时保留外帧 CRC32 校验与坏包原子回退。在 Apple M4 Pro 真实字节基准上，压缩字节吞吐从 **80.75 MB/s** 提升至 **585.38 MB/s**（**7.25×**），堆分配字节减少 **98.5%**、分配次数减少 **98.0%**，全面支持无过滤与带过滤场景。
- **`--include-gtids`/`--exclude-gtids` 与 `--thread-id` 接入融合快路径，提速 3.8×–4.9×。** MySQL（`UUID:GNO`）与 MariaDB（`domain-server-seq`）GTID 选择器及 `--thread-id` 现与时间窗口、库表、`--dml` 过滤一同在融合稠密数组 Worker 中执行，完整保留 `matched_gtid_set`、10 万区间退出码 10 上限以及排除行上的 CRC32/恶意 JSON 校验。Apple M4 Pro 实测：GTID 过滤 **713.7 → 3,528.1 MB/s**（**4.94×**，分配次数 **-99.3%**），`--thread-id` 过滤 **914.1 → 3,458.1 MB/s**（**3.78×**，分配次数 **-95.0%**）。
- **新增 MySQL 9.7.4 真机 e2e、MariaDB 11.8 差分测试，以及远端 TLS / MariaDB 必选 CI 覆盖。** CI 现于每个 PR 和发版上强制运行固定 `mysql:9.7.4` flashback 往返与 guard SQL、固定 `mariadb:11.8.10` 表达式与 flashback 差分测试、MySQL 8.4 真机 `verify_ca`/`verify_identity`/`REQUIRE X509` TLS 测试，以及 MariaDB 10.11 & 11.8 真机远端 `--host` / `--start-gtid` 抓取与回滚测试。

## 修复

- **修复 MySQL 9.3+ 生成列 `DECIMAL` 精度校验误拒。** 真机 MySQL 9.7.4 测试捕获了 MySQL 9.3+ 生成列 `DECIMAL` 算术在复用前提前舍入的行为变化；`internal/mysqlexpr` 与 `internal/flashback` 现按 binlog 源服务器版本选择对应的 `DECIMAL` 舍入方言，同时保持 MySQL 8.0 / 8.4 严格校验不变。
- **全仓生产代码超大文件基线清零并刷新文档与落地页。** 将 `internal/report`、`internal/compare`、`internal/trend`、`internal/analyzer`、`internal/detailstore`、`internal/mysqlexpr` 剩余全部 10 个超 800 行生产文件拆至上限以内（`baseline.json` `"files": {}`），同步 6 个模块 README 与双语 `analyze-behavior` 文档，并更新无版本号落地页以反映 MariaDB 原子 flashback apply 与过滤并行分析。

## 兼容性

- `report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。
- 新增远端参数（`--ssl-ca`、`--ssl-cert`、`--ssl-key`）与 `--ssl-mode` 取值（`verify_ca`、`verify_identity`）纯属增量扩展；既有 `disabled`、`preferred`、`required` 行为不变。
- 没有任何既有 CLI 参数、退出码、报告节名或输出布局变化；GTID、`--thread-id` 与 zstd 融合快路径在 1/2/4/8 Worker 下均与串行执行输出逐字节一致的 JSON 报告。

## 已知问题 / 不在本次范围

- 多 GB/s 吞吐以热页缓存或高速本地 NVMe 为前提；冷云盘与远端 `--host` 复制流仍受存储或网络带宽约束。
- `--start-position`/`--stop-position`、`--show-rows`、`--detail-store duckdb`、stdin 管道与远端流继续使用精确流式路径。

## 测试与 CI

- 真实服务器 CI 矩阵现完整覆盖 MySQL 9.7.4（`flashback-e2e-mysql9`）、MySQL 8.4.13（`flashback-e2e-mysql84`，含 `TestRemoteTLSMutualAuthMySQL84`）、MySQL 8.0、MySQL 5.7.44 以及 MariaDB 10.11.20 / 11.8.10（`flashback-e2e-mariadb`，含 `TestMariaDBRemoteDump`），所有任务均强制 0 skip 且由 CI 守卫测试锁定。
- 差分测试（`flashback-difftest` 与 `difftest-nightly.yml`）在固定 MySQL 8.0.46、MySQL 8.4.13 与 MariaDB 11.8.10 上实时运行。
- 打 tag 前已全量通过 `go test -count=1 ./...`、`go vet ./...`、`go test -race -count=1 ./...`、`make codehealth`（0 超长生产文件、0 死代码）、`make lint`、`goreleaser check`、`make release-check-test`、打包归档冒烟、Tip QA 及 `release.yml` 四平台预演。

## 验证

打了 tag 的提交，其父提交（`c60b211`）包含全部已合并 PR（#534、#535、#536、#537、#541、#542、#543 与 #545）；`main` 已通过 `ci`、`lint`、`Cloudflare Pages`、Tip QA 与 `release.yml` 全平台预演（`#48266107770`：`verify`、`vet and race`、`darwin verify`、`flashback e2e`、`flashback e2e (MySQL 8.4)`、`flashback e2e (MySQL 9)`、`MariaDB flashback e2e`、`MySQL 5.7 compatibility`、`flashback difftest`、`codehealth`、`golangci-lint`、`release-prep self-test`、`landing overflow`、`validate-homebrew` 与四平台归档构建）。
