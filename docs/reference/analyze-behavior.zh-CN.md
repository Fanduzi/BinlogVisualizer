# Analyze 行为细节

本页收录原先写在项目 README 里的 `analyze` 细节规则。README 只保留命令；精确规则写在这里。参数见 [CLI 参考](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/cli.zh-CN.md)，报告字段见 [输出格式参考](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/output-format.zh-CN.md)。

## 样例 binlog 与发布包内容

同一份 1500 字节样本在仓库的 `cmd/binlogviz/testdata/minimal.binlog`。GitHub Release 的每个 tar.gz 也会带上这份文件（`testdata/minimal.binlog`）、discovery 布局副本 `testdata/sample-binlog/mysql-bin.000001`、`from_dir` 指向该目录的 `incident.yaml`、`README.md`、`README_ZH.md`、`LICENSE`，`docs/agents/USING-BINLOGVIZ.md`（和中文指南），以及 README 链接到的文档页：`docs/reference/analyze-behavior`、`docs/recipe/flashback`、`docs/recipe/compare-trend-workflow` 和 `docs/concept/architecture`，每页都带 `.zh-CN.md` 版本。解压后执行 `./binlogviz analyze testdata/minimal.binlog` 和 `./binlogviz workflow run incident.yaml`，不需要再 clone 仓库。给代理的用法从 `docs/agents/USING-BINLOGVIZ.md` 开始。

## 从 stdin 读取 binlog

`analyze -` 从管道读取一份二进制 binlog。解析需要可 seek 的文件，所以会把 stdin 复制到临时文件，命令结束时删除，包括 SIGHUP（退出码 129）、Ctrl-C（退出码 130）、SIGQUIT（退出码 131）和 SIGTERM（退出码 143）。终端会在解析前失败。`/dev/null` 和空管道报 `stdin 没有数据`。这种输入的回放提示会说明来自 stdin，不会编造文件路径。`mysqlbinlog` 的文本输出不是 binlog。

## 从存活服务器读取 binlog

`analyze --host`、`--socket` 或 `--defaults-file` 通过复制协议（TCP 或本地 Unix 域套接字）直接从一台存活的 MySQL 或 MariaDB 服务器读取事件，与 `mysqlbinlog -R` 相同，无需把 binlog 文件复制到本机。账号需要 `REPLICATION SLAVE` 和 `REPLICATION CLIENT`。读取以连接时拿到的 `SHOW BINARY LOGS` 清单为界；中途连接断开是 `input` 失败（`reason: stream`），而不是产出截短的报告。起点可用 `--start-file`/`--start-pos`，也可用 `--start-gtid`（MySQL `uuid:intervals` 或 MariaDB `domain-server-seq`，格式自行决定线路 flavor）。密码来自 `--password`、`--defaults-file` 或 `BINLOGVIZ_MYSQL_PASSWORD`，绝不打印。`--ssl-mode` 支持 `preferred`（默认）、`required`、`disabled`、`verify_ca` 和 `verify_identity`。两种校验模式均使用 `--ssl-ca` 指定的 CA 证书或系统根证书校验服务器证书链，`verify_identity` 还会校验 TCP 主机名（`--socket` 下拒绝 `verify_identity`）。使用 `REQUIRE X509` 账号时，可同时提供 `--ssl-cert` 和 `--ssl-key` 来出示客户端证书。`--socket` 不能与 `--host` 或 `--port` 同时使用，远程参数与文件路径、`-`、`--from-dir`/`--prefix`/`--index-file` 以及 `--start-position`/`--stop-position` 互斥。完整的参数与错误契约见 [CLI 参考](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/cli.zh-CN.md)。

## 热点线程

默认文本报告包含热点线程，有行变更时按行数排序（否则按事件数、字节或事务数）。binlog 里有的 `thread_id`、`server_id`、`user@host` 和 schema 会写出来，回答「谁写最多」不必再 `jq`。`--top` 限制这一节；`--top-threads 0` 保留全部会话。JSON 的同一排名在 `threads`。

## 热点行

同一份报告还有热点行：被 UPDATE 和 DELETE 行镜像碰到次数最多的主键。每一条给出次数、碰到它的事务数、第一次和最后一次的事件时间，以及最早和最晚那个事务的 GTID 和 file:byte，可以直接拿去跑 `mysqlbinlog` 或 BinlogServer。主键仅在 binlog 记录时来自 MySQL 8 `binlog_row_metadata=FULL`；没有记录时来自 `--schema-file` 声明的主键，这样的行会标 `[--schema-file]`（JSON 每行带 `key_source`，当每一条排上的键都来自定义时另有 `hot_rows_key_source`）。混合窗口不声称单一来源，只标记由定义回答的行；binlog 也回答过的键不标。两者都没有时，报告会说明这张表无法追踪热点行，不会拿第 1 列 `@1` 来猜。`key_status` 与 `no_primary_key` 告警仍然只反映 binlog 元数据记下的内容（ADR 0032）。没有主键的表不进这个排名。`--top` 限制这一节；`--top-rows` 覆盖它（`0` 保留已追踪的全部键）。`--sql-context off` 隐藏键值，次数仍在。JSON 字段是 `hot_rows`。追踪最多保留 8192 个主键。超出后，新键替换被碰到次数最少的键；报告会说明达到了上限，继承了被丢掉键的计数的行标成近似。一直留在表里的键计数是精确的。

## 事务位置与 `mysqlbinlog`

每个事务打印 `file:start-position-end-position`。跨度覆盖事务事件时，还会打印一条可直接复制的 `mysqlbinlog --start-position … --stop-position …` 命令。XID-only 区间只有提交标记本身（31 字节）：它打印位置但不给命令，因为从那里重放只能拿到提交、没有行事件。只有当报告给出了那条命令时，才把打印出来的位置当作 `--start-position`；拿它做恢复之前先用 `mysqlbinlog -v` 确认。

## 退出码

`analyze` 在计入至少 1 个事件时退出 **0**；无法分析（损坏、截断、没有 Format Description）时退出码 5（kind corrupt）；完整 binlog 解析成功但计入 0 个事件（空的 `--start`/`--end` 窗口，或仅 Format Description / rotate）时退出 **2**。schema 或 table 过滤没有匹配到事件同样是 exit 2，`Error:` 会写明过滤没有匹配。`--dml` 没有匹配到事件也是 exit 2，`Error: dml filter matched no events`。过滤匹配到 view、event、function、procedure 或 trigger 时退出 0，即使没有行变更也会打印这条 DDL。exit 2 不写 `stdout`，只在 `stderr` 打一行 `Error:`。如果进度条还停在当前 stderr 行，打印 `Error:` 之前会先清掉那一行。

## 没有时区的时间窗口

`--start`/`--end` 也接受 `YYYY-MM-DD HH:MM:SS`。没有时区的 --start 或 --end，在设置了 --tz 时按 --tz 读取，包括 --tz UTC；没有设置 --tz 时，按运行 binlogviz 的机器的本地时区读取。跨机器请优先使用带显式偏移的 RFC3339。

## 表过滤的名字

`--include-table` / `--exclude-table` 接受 `TABLE` 或 `SCHEMA.TABLE`，view、event、function、procedure、trigger 也是同样的写法。`CREATE TRIGGER` 和 `DROP TRIGGER` 都用触发器名字，过滤时传这个名字。

## 为什么副本在延迟？

```bash
binlogviz analyze mysql-bin.000123
```

「无主键」一节列出收到了 UPDATE 或 DELETE、并且没有主键的表，按这些行数排序。副本应用这些行时可能全表扫描。`主键是否存在未知（binlog_row_metadata 不是 FULL）` 表示 binlog 没有记下主键信息，不是在说某张表没有主键。没有主键但只有 INSERT 的表会点名，但不会被排成这种风险。如果主键信息来自 `--schema-file`（binlog 没有记录），这一节和摘要都会写明来源，计数用该表平时的 UPDATE 与 DELETE 行数。

MySQL 8.0 及以上、并且打开了 `log_replica_updates` 的副本 binlog，在最忙分钟之后有「副本应用延迟」。延迟是本机提交时间减去原始提交时间，并假设源库和副本的时钟一致。这一节给出最大延迟、p95、延迟达到峰值的分钟，以及最慢的事务：GTID、事务起点 file:byte、两个提交时间、延迟，以及该事务里的表。`--top` 限制列出几条。两个时间戳相同的源库 binlog 只说一行，没有表。MySQL 5.7 和 MariaDB 打印 `提交时间戳不可用`。

## 实测吞吐

v0.44 双层并行引擎的测试环境为 Apple M4 Pro（12 核，Go 1.26.10）。测试负载取自启用了 CRC32 和 `binlog_row_metadata=FULL` 的 MySQL 8.0.46、8.4.11 binlog。

### 进程内真实字节基准（`BenchmarkRealBytes`）

| 负载 | 输入大小 | 吞吐 |
|---|---:|---:|
| W1 小事务 OLTP | 50 MB | 1,897 MB/s |
| W2 批量 DML | 100 MB | 7,099 MB/s |
| W3 宽表与 JSON | 50 MB | 4,959 MB/s |
| W4 多文件 | 4×25 MB | 7,080 MB/s |

在 SQL 字面量各不相同、SQL 原文缓存命中率为 0% 的情况下，`BenchmarkRealBytesUniqueLiterals` 测得 BatchDML 为 3,124 MB/s，WideSchema 为 1,628 MB/s。

### 编译后的 CLI 端到端测试

以子进程运行 `binlogviz analyze --format json -q`，计时包含进程启动和完整 JSON 输出。

| 负载 | 输入大小 | 耗时 | 吞吐 |
|---|---:|---:|---:|
| W1 小事务 OLTP | 100 MB | 45.9 ms | 2,180 MB/s |
| W2 批量 DML | 200 MB | 51.4 ms | 3,891 MB/s |
| W3 宽表与 JSON | 100 MB | 42.3 ms | 2,363 MB/s |
| W4 多文件 | 4×50 MB | 49.7 ms | 4,025 MB/s |

数 GB/s 的吞吐以操作系统页缓存已预热或使用高速本地 NVMe 为前提。冷读 EBS gp3 等云块存储时，吞吐受存储带宽限制。`--host` 按顺序读取远程复制流，速率取决于服务器和网络。stdin 管道、`--detail-store duckdb` 和 `--show-rows` 会自动走流式路径。若分片边界存在未闭合的事务，分析也会回退到流式路径重新执行。

融合的并行分片支持时间窗口、`--start-position`/`--stop-position`、schema/table 和 `--dml` 过滤，以及 `--include-gtids`/`--exclude-gtids` 和 `--thread-id` 选择。位置窗口仍要求精确的事件边界。如果窗口切入事务内部，受影响的分片会通过流式分析器重新执行，以报告部分事务的覆盖范围。若事务跨分片边界仍未闭合，则整个分析会通过流式路径重新执行。

启用 `binlog_transaction_compression=ON` 后，zstd 压缩事务（`TRANSACTION_PAYLOAD_EVENT`）也走融合的并行快速路径，按压缩字节计吞吐为 585 MB/s（在 Apple M4 Pro 上加速 7.25×），同时保留 CRC32 校验，并在负载损坏时原子回退到流式读取。

负载构造和测试方法见[工程博客](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/blog/100x-mysql-binlog-analyze-engine.zh-CN.md)。

## 分析性能门禁

检查性能回归时，运行真实字节基准。它使用 binlog 数据测试解析和分析，并涵盖 SQL 字面量各不相同的场景。

```bash
go test -run='^$' -bench='^BenchmarkRealBytes' -benchmem ./cmd/binlogviz
```

面向故障排查，在目标 DBA 环境中分析一个有代表性的 1 GB 本地 binlog，目标耗时为 10 秒。测量时使用默认的 `--detail-store none`，并预热操作系统页缓存。在可比条件下超过 15 秒，视为未通过性能门禁，并用 `pprof` 定位瓶颈。

```bash
time binlogviz analyze /path/to/mysql-bin.000044 --format json -q > /dev/null
```

## Release artifact

权威 release artifact 由 GitHub Actions release workflow 产出。macOS 产物在原生 runner 上构建，Linux 产物则在 manylinux2014 用户态中构建，以保持对 CentOS 7 / glibc 2.17 的兼容基线。本地 `goreleaser` 更适合做配置校验和当前宿主机的可选验证，不是主要发布路径。
