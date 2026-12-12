# BinlogViz v0.48.1 发布说明

发布日期：2026-12-12

## 安装或升级

```bash
brew upgrade --cask binlogviz          # macOS
# Linux：重新运行 install.sh，它会解析最新版本
# 容器（linux/amd64、linux/arm64）：
docker run --rm --read-only ghcr.io/fanduzi/binlogviz:v0.48.1 --version
```

稳定性与缺陷修复补丁版本：修复 2 项拆分输出数据正确性 P0 缺陷，以及 flashback、redo、`--where` 求值、文件发现/解析/分析器一致性、远程 binlog 拉取、凭证脱敏、workflow 安全性与发布门禁中的多项 P1/P2 问题；`report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。

## 亮点

- **拆分 flashback 逆序与拆分 redo XA 分支完整性（P0 修复）。** 修复 `--output-dir` 拆分 flashback 跨分片时事务内行顺序反转错误（此前回放后会留下错误的最终值），消除大上限按表拆分时的上取整整数溢出；并确保活跃 XA 分支（含 MariaDB 嵌入在 GTID 事件中的 `XA START`）完整留在同一个拆分 redo 文件中，避免回滚 XA 事务内的 DML 被拆分提交。
- **跨 `flashback` 与 `redo` 的 XA 结果跟踪与单阶段 XA 精确还原。** `flashback` 现跟踪 MySQL 与 MariaDB 源端 XA 事务结果——丢弃已回滚 XA 的行与冲突声明，保留已提交的两阶段与 `XA COMMIT ... ONE PHASE` 事务，并在 EOF 仍有未决 `XA PREPARE` 时显式拒绝（`xa_unresolved`）；`redo` 不再重复输出 `XA END`（此前触发 MySQL `ERROR 1399`），并将 `XA COMMIT <xid> ONE PHASE;` 原样保留而非误写成 `XA PREPARE`。
- **严格执行 ADR 0024 的 `--where` 仅真求值契约。** 修复 4 项 `--where` 假阳性求值缺陷并经 MySQL 8.0、MySQL 8.4 与 MariaDB 11.8 真库差分测试验证：限定 `--where` 除法仅在被除数标度精确可除时求值并保留科学计数法与数值/字符串/`YEAR`/`BIT` 比较的 `DOUBLE` 近似语义；保证 `'2gone'` 等非严格字符串、二进制字面量、时间单元格与不可验证值经 `NOT` 和 `IS [NOT] TRUE/FALSE` 时保持未知；在未知排序规则下保守拒绝不安全文本序比较；按时间语义比较 `DATE`/`DATETIME`/`TIMESTAMP`/`TIME` 而不再退化为字典序。

## 修复

- **Flashback 冲突检查、SQL 精确性与 redo 加固。** 按逻辑行变更维度跟踪冲突候选，确保部分 `--where` 选中时保留被排除行的冲突证据；从后续 `MINIMAL` 行镜像提取部分主键列用于冲突检测并在默认模式下拒绝无法验证的冲突不确定性；在 `--conflict guard` 与无主键谓词中强制精确二进制文本比对同时保留主键索引查找；在回放会话 `sql_mode` 中启用 `NO_AUTO_VALUE_ON_ZERO` 以精确还原显式自增 0 键；跨 `CREATE TABLE IF NOT EXISTS` 保留已知表定义并拒绝存在歧义的条件生成列定义；在 `--where` 过滤前校验全部受检镜像的生成列矛盾；对齐 `flashback verify` 的 JSON 与 SQL 语法校验；在 redo 中保留流内 `CREATE TABLE` 的 `MINIMAL` 列元数据；并将 redo 暂存 SQL 临时文件字节计入 `BINLOGVIZ_SPILL_BYTES`。
- **发现、解析与分析器一致性修复。** 移除 `--from-dir` 时间窗口发现中按文件系统 `mtime` 预剪枝的逻辑，避免漏扫拷贝/恢复的轮转文件；以 UTC 解码 zstd `TransactionPayloadEvent` 内部 `TIMESTAMP` 单元格消除夏令时回拨碰撞；要求从偏移 0 读取的本地 binlog 必须具备初始 `FORMAT_DESCRIPTION_EVENT`；在窗口外归属到达与结束排空时补齐待决 GTID-only `--thread-id` 槽位；Hot Rows 按完整主键聚合、仅在 `Finalize` 时应用 64 字节展示截断（并按主键规则转义截断后的二进制主键）；在指纹归一化前对映射 `ROWS_QUERY` 按 UTF-8 安全截断至 4,096 字节；仅在事务组选择器接受后发布未关闭组计数与证据；在 64 字节截断前计算 `--show-rows` 变更列；修复相对 `--from-dir` 下 `--index-file` `./` 条目拼接；保留跨 `wrapParseError` 的类型化 `clierr.Error`；并将 stdin 临时文件路径在应用延迟排行、Hot Rows、告警与诊断发现中统一别名化。
- **远程流、凭证脱敏、报告、对比、快照、workflow 与 CLI 修复。** 按 manifest 顺序判定边界，修复 6 位升 7 位 binlog 轮转（`999999` → `1000000`）静默截断；为 15 秒远程探活在存活 `net.Conn` 上施加真实 deadline 并将异步错误 `1236` 映射为 `ReasonStartFile`；补齐认证 DDL 脱敏缺口（SQL 注释、`REPLACE` 旧密码、带引号 `SET PASSWORD` 账号、`""` 转义）；将 `remote://` 报告跨度标记为 `replay_available=false` 且不再输出无效的本地 `mysqlbinlog` 命令；`compare` 的 DDL 差异改按文件 + 位置跨度 + UTC 时刻建键；`snapshot rename` 拒绝 `null`/非对象 JSON 根；加固 workflow 步骤名校验、静态 `sql_context`/快照校验、clean/resume 先加锁后读 manifest、非自有快照独占写入与绝对输入路径；stdout 写错统一封装为 `KindOutput`（退出码 8）；并在 Cobra 参数校验前初始化 `--lang`。
- **发布流水线、辅助脚本与双语文档更新。** 在 `release.yml` 中要求 `github.event_name == 'push'` 才执行 GitHub Release 与 GHCR 推送，阻止在 `v*` tag 上手动 `workflow_dispatch` 误触发重复发布；非 tag 归档版本改用无斜杠字符形式；修正 README 单用户 `--where` 示例（`user_id = 17`）、`scripts/compare-analyze-formats.sh` 对 Bash 3.2 的兼容性与多行 HTML 时间戳归一化、CLI/Agent/就绪度文档偏差，并在 README 与落地页补充 GHCR 容器与 `--socket` 用法说明。

## 兼容性

- `report_version` 仍是 4，`plan_version` 仍是 2，`flashback verify --format json` 的 `schema_version` 仍是 1。
- 既有 CLI 参数、退出码语义与输出布局保持兼容；更严格的 `--where`、XA 与冲突检查遵循 fail-closed 原则，宁可显式拒绝也不静默输出错误 SQL。

## 已知问题 / 不在本次范围

- 多 GB/s 吞吐以热页缓存或高速本地 NVMe 为前提；冷云盘与远端 `--host` / `--socket` 复制流仍受存储或协议带宽约束。
- `--show-rows`、`--detail-store duckdb`、stdin 管道与存活服务器 `--host` / `--socket` 转储继续使用精确有界流式路径。

## 测试与 CI

- 已在 Docker `mysql:8.0.46`、`mysql:8.4.13` 与 `mariadb:11.8.10` 真库上实测验证拆分 flashback 顺序、拆分 redo XA 分支完整性、两阶段与单阶段 XA 的 redo/flashback 回放（`XA RECOVER` 为空）、`--where` 差分测试套件（每引擎 80 条生成列 + 39 条 `--where` 用例）以及二进制 guard/无主键精确比对。
- 候选提交 `267530d` 已全量通过 `go test -count=1 ./...`、`go vet ./...`、`go test -race -count=1 ./...`、`goreleaser check`、`make release-check-test`、`make codehealth`、`make lint` 与打包归档冒烟。
- 已在 `main` 上执行 `release.yml` `workflow_dispatch` 演练（`#48951744020`），端到端验证了四平台构建、container 镜像冒烟以及非 tag push 跳过 GitHub Release 与 GHCR 发布的门禁行为。

## 验证

打了 tag 的提交，其父提交（`267530d`）包含全部已合并 PR（#570、#577、#578、#579、#580、#581 与 #582）；`main` 已通过 `ci`、`lint`、`Cloudflare Pages` 与 `release.yml` `workflow_dispatch` 演练（`verify`、`vet and race`、`darwin verify`、`container smoke`、`flashback e2e`、`flashback e2e (MySQL 8.4)`、`flashback e2e (MySQL 9)`、`MariaDB flashback e2e`、`MySQL 5.7 compatibility`、`flashback difftest`、`codehealth`、`golangci-lint`、`release-prep self-test` 与 `landing overflow`）。
