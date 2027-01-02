<div align="center">

# BinlogViz

[![Release](https://img.shields.io/github/v/release/Fanduzi/BinlogVisualizer?display_name=tag)](https://github.com/Fanduzi/BinlogVisualizer/releases)
![Platform](https://img.shields.io/badge/platform-darwin%20amd64%20%7C%20darwin%20arm64%20%7C%20linux%20amd64%20%7C%20linux%20arm64-blue)
![Go Version](https://img.shields.io/badge/go-1.26.10-00ADD8?logo=go)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](#license)

[![English](https://img.shields.io/badge/docs-English-blue)](README.md) [![简体中文](https://img.shields.io/badge/docs-简体中文-yellow)](README_ZH.md)

[![变更记录](https://img.shields.io/badge/变更记录-informational)](https://github.com/Fanduzi/BinlogVisualizer/blob/main/CHANGELOG.md) [![安全策略](https://img.shields.io/badge/安全策略-important)](https://github.com/Fanduzi/BinlogVisualizer/blob/main/SECURITY.md) [![发行说明](https://img.shields.io/badge/发行说明-success)](https://github.com/Fanduzi/BinlogVisualizer/tree/main/docs/releases)
</div>

BinlogViz 是一个面向 DBA 和运维人员的本地 MySQL `ROW` binlog 分析 CLI。它专门用于回答真实运维问题：哪些表写入最重、哪些事务异常大、尖峰发生在哪些分钟、某个故障窗口内的负载究竟发生了什么。

BinlogViz 做的是 **ROW binlog 的快速摘要**：热表、写入形态、上线前后 compare，对文件做一次扫描。

它**不是** STATEMENT / MIXED 全量分析器——这类文件会空成功或只统计到 ROW 子集。报告里的位置是文件证据，不是恢复点；什么时候可以拿来用见 [Analyze 行为细节](docs/reference/analyze-behavior.zh-CN.md)。

## 截图

### Analyze HTML 报告

![Analyze HTML 报告](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/images/analyze-html.png)

### Compare HTML 报告

![Compare HTML 报告](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/images/compare-html.png)

## 安装

### macOS 首选：Homebrew Cask

Homebrew **仅适用于 macOS**。Linux 请用下面的 tarball 或 `install.sh`。

```bash
brew tap Fanduzi/binlogviz
brew install --cask binlogviz
```

这条路径会安装预编译 release artifact，并在安装时移除 macOS quarantine 属性。不需要其他依赖：BinlogViz 以自包含纯 Go 二进制分发。

### Linux：原生包、install.sh 或 tarball

```bash
curl -fsSLO https://raw.githubusercontent.com/Fanduzi/BinlogVisualizer/main/install.sh
sh ./install.sh            # latest release; pin with --version vX.Y.Z
```

`install.sh` 会按 `checksums.txt` 校验 sha256（`--no-verify` 跳过），支持 `--version vX.Y.Z`、`--bin-dir DIR`（无 root 可用 `~/.local/bin`）与 `--dry-run`。

[GitHub Releases](https://github.com/Fanduzi/BinlogVisualizer/releases) 同步提供 Linux 原生 `.deb`/`.rpm` 包（`amd64`/`arm64`）、tarball（建议解压到单独目录）、SPDX 2.3 SBOM 与 `checksums.txt`；可用 `gh attestation verify <file> --repo Fanduzi/BinlogVisualizer` 验证 SLSA 溯源、SBOM 与 GHCR 镜像。

### 容器（GHCR）

多架构（`linux/amd64`、`linux/arm64`）非 root distroless 镜像：

```bash
docker run --rm --read-only -v /path/to/binlogs:/work:ro \
  ghcr.io/fanduzi/binlogviz:latest analyze /work/mysql-bin.000123
```

### 备选：从源码构建

```bash
git clone https://github.com/Fanduzi/BinlogVisualizer.git && cd BinlogVisualizer
go build -o binlogviz .    # 或：go install .
```

未注入 release ldflags 的源码构建在 `binlogviz --version` 中显示 `dev`；`binlogviz version` 会输出 Logo 与版本号。

## 快速开始

### 用样例 ROW binlog 验证安装

```bash
curl -fsSLO https://raw.githubusercontent.com/Fanduzi/BinlogVisualizer/main/cmd/binlogviz/testdata/minimal.binlog
binlogviz analyze minimal.binlog
```

它会打印 Summary、热点表、热点线程、DDL 时间线、重点事务和关键发现。这次运行完整的 76 行报告在[这里](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/examples/analyze-output.txt)，同一份报告的 [JSON](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/examples/analyze-output.json) 也在旁边。

Release 归档也带这份样本，以及解压后即可运行的 `incident.yaml`。归档内容、stdin 输入、热点线程、热点行和退出码见 [Analyze 行为细节](docs/reference/analyze-behavior.zh-CN.md)。

### 检查你自己的文件

```bash
binlogviz analyze mysql-bin.000123          # 明文、.gz 或 .zst
cat mysql-bin.000123 | binlogviz analyze -
```

### 按 binlog 顺序分析整个目录

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin.
```

### 直接读取存活服务器，无需复制文件

远程模式以伪副本身份（`COM_BINLOG_DUMP`）通过 TCP `--host`、Unix `--socket` 或显式 `--defaults-file`（`.my.cnf` `host=`/`socket=`，绝不隐式读取）连接。账号需要 `REPLICATION SLAVE` 和 `REPLICATION CLIENT`，凭据绝不打印。

```bash
export BINLOGVIZ_MYSQL_PASSWORD='secret'
binlogviz analyze --host db.internal --user replica
binlogviz analyze --host db.internal --user replica \
  --start-file binlog.000041 --start-pos 12345     # 或 --start-gtid 'uuid:1-5' / '0-1-300'
```

读取在连接时快照的 `SHOW BINARY LOGS` 末尾处停止，不会追赶正在写入的服务器。严格 TLS（`--ssl-mode verify_ca|verify_identity` 与 `--ssl-ca`/`--ssl-cert`/`--ssl-key`）、起点选择器和错误契约见 [Analyze 行为细节](docs/reference/analyze-behavior.zh-CN.md#从存活服务器读取-binlog)。

### 聚焦某个故障时间窗口

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. \
  --start "2026-03-15T10:00:00Z" \
  --end "2026-03-15T10:30:00Z"
```

### 从 binlog 位点或 GTID 起

位点取自 `SHOW BINARY LOG STATUS`（MySQL 8.4+）或 `SHOW MASTER STATUS`，是单文件上的精确事件边界，使用半开区间 `[start, stop)`；可与时间条件取交集。

```bash
binlogviz analyze mysql-bin.000015 --start-position 1651 --stop-position 4096
binlogviz analyze mysql-bin.000015 --include-gtids '24bc7850-2c16-11e6-a073-0242ac110002:7-12'
binlogviz analyze mariadb-bin.000015 --include-gtids '0-7-1857,0-7-1859' --exclude-gtids '0-7-1859'
```

### 只看某个 schema 或表

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. \
  --include-schema orders \
  --include-table payments
```

### 把机器可读结果交给脚本或其他工具

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. --format json > analyze.json
```

### 生成 Markdown 或 HTML 报告

```bash
binlogviz analyze mysql-bin.000123 --format markdown > report.md
binlogviz analyze mysql-bin.000123 --format html              # 终端下写入 mysql-bin.000123.html
binlogviz analyze mysql-bin.000123 --format html --output -   # 或重定向 stdout / 指定 --output report.html
```

HTML 报告包含交互式图表（每分钟行数/事务数、热点表、操作类型分布）、可选模式钻取，以及五主题切换器。

## 找到并撤销误改的行

`flashback` 和 `redo` 只打印 SQL：你审阅、你自己执行，两者都不会连库写入。

### 找到误删并看到被删的行

```bash
binlogviz analyze mysql-bin.000123 \
  --include-table shop.orders \
  --dml delete \
  --start "2026-10-06 14:00:00" \
  --end "2026-10-06 14:10:00" \
  --show-rows
```

### 找到误操作的 DROP

```bash
binlogviz analyze mysql-bin.000123
```

报告里的 DDL 时间线列出每条 `DROP TABLE`、`TRUNCATE` 和 `ALTER` 的 GTID 和起始位置，可直接用作时间点恢复的 stop GTID 或 `--stop-position`。见 [找到误操作的 DROP](docs/recipe/flashback.zh-CN.md#找到误操作的-drop)。

### 撤销误改的行

先用 `analyze`、DDL 时间线或 `--show-rows` 找到那个事务，再打印只撤销这些行变更的 SQL——本地 binlog 或在线服务器（`--host` 加远程参数；读取以连接时的 binlog 清单为界）都可以。

```bash
binlogviz analyze mysql-bin.000123 \
  --include-table shop.orders \
  --dml delete \
  --show-rows

binlogviz flashback mysql-bin.000123 \
  --include-table shop.orders \
  --dml delete \
  --where "user_id = 17" \
  > flashback.sql

binlogviz flashback verify flashback.sql | mysql --default-character-set=utf8mb4
```

`--where` 只保留谓词可证为真的行——`user_id = 17` 只匹配该用户 ID 被删的订单，而不是整表。`--output-dir` 把撤销拆成可独立校验的文件（ADR 0025）。`--show-rows` 的上限、DDL 时间线的停止点、flashback 的前提条件、拒绝情形、冲突、执行权限和提交标记见 [找到并撤销误改的行](docs/recipe/flashback.zh-CN.md)。

### 把变更重演成前滚 SQL

```bash
binlogviz redo mysql-bin.000123 --include-table shop.orders > redo.sql
```

`redo` 打印可重放的前滚 SQL——即 `2sql` 方向——输入和选择条件与 `analyze` 相同，包括有界远端读取。`--output-dir` 把重演拆成有序的部分文件（ADR 0025）。[前提条件和拒绝情形](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/cli.zh-CN.md#redo-命令语法)。

## 快照、对比、趋势与 workflow

窗口只需读一次：存成快照之后，compare 和 trend 不必再扫 binlog。`--workload-id` 决定 compare 和 trend 能不能谈原因、而不只是谈原始差值，所以两张快照要传同一个。

```bash
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. \
  --start "2026-03-15T10:00:00Z" --end "2026-03-15T10:30:00Z" \
  --workload-id orders-production --format json --snapshot-name incident_current
binlogviz analyze --from-dir /var/lib/mysql --prefix mysql-bin. \
  --start "2026-03-08T10:00:00Z" --end "2026-03-08T10:30:00Z" \
  --workload-id orders-production --format json --snapshot-name incident_baseline

binlogviz compare --current-snapshot incident_current \
  --baseline-snapshot incident_baseline --format html > compare.html
binlogviz trend --from-snapshots 'incident_*' \
  --baseline-snapshot incident_baseline --format html > trend.html
```

`--snapshot-name` 仍然把 JSON 报告写到 `stdout`，同时把同一份载荷存到 `~/.binlogviz/snapshots/<name>.json`；`snapshot list`、`show`、`rename`、`delete` 管理它们。多步调查可以用一份 plan 文件跑，仓库自带一份指向样本、可直接运行的 `incident.yaml`：

```bash
binlogviz workflow run incident.yaml
```

可比性、trend 排序，以及 `workflow resume`、`status`、`clean`、`export`、`validate`、`describe` 的生命周期见 [快照、对比、趋势与 workflow](docs/recipe/compare-trend-workflow.zh-CN.md)。

### AI 代理：MCP 服务器与技能

通过纯 Go 只读 stdio MCP 服务器暴露 8 个对齐 Schema 的工具（必需 `--allow-dir` 沙箱，可选 `--allow-remote`），或安装 DBA Agent Skill：

```bash
binlogviz mcp --allow-dir /var/lib/mysql --list-tools
npx skills add Fanduzi/BinlogVisualizer --skill binlogviz
```

接入与沙箱策略见 [MCP 服务器](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/recipe/mcp.zh-CN.md) 与 [DBA Agent Skill](skills/binlogviz/SKILL.md)。

## 和其它工具怎么分工

它和 DBA 手上已有的工具并排使用，不替代它们。区别在于各自收什么、给什么：

| 工具 | 收 → 给 | 什么时候用它 |
|---|---|---|
| `mysqlbinlog` | binlog → 解码后的事件 | 需要精确的事件流或字节区间。BinlogViz 会为它排出的重点事务直接打印可复制的 `mysqlbinlog` 命令。 |
| `pt-query-digest` | 慢查询日志 → 查询摘要 | 问题是“哪些 SQL 慢”。它不读 binlog。 |
| `binlog2sql`、`my2sql` | binlog → 撤销或前滚 SQL；`my2sql` 还有统计 | 你想从一条流里得到脚本。BinlogViz 同样能做撤销和重放，另外多出报告、快照和对比这三层，以及给生成的脚本配一个校验器。 |

这张表说的是输入输出的边界，不是这些工具的性能对比。实测吞吐与物理边界见 [Analyze 行为细节](docs/reference/analyze-behavior.zh-CN.md#实测吞吐)，副本延迟问题见 [为什么副本在延迟？](docs/reference/analyze-behavior.zh-CN.md#为什么副本在延迟)。

## 多语言支持

运行时输出——错误、报告、进度和文本表格——支持英文和简体中文。用 `--lang zh-CN` 指定，或者让 `LANG=zh_CN.UTF-8` 决定；默认是 `en`。

```bash
binlogviz --lang zh-CN analyze mysql-bin.000123
```

传入 `--lang` 时，`--help` 也会本地化（`binlogviz --lang zh-CN <cmd> --help`），按对应语言输出命令和参数帮助。

## 按任务阅读文档

- **第一次跑：** [快速开始](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/recipe/quickstart.zh-CN.md)、[分析本地 binlog](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/recipe/analyze-local-binlogs.zh-CN.md)、[常见错误排查](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/recipe/troubleshoot-common-errors.zh-CN.md)
- **恢复数据：** [找到并撤销误改的行](docs/recipe/flashback.zh-CN.md)、[重放为前滚 SQL](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/cli.zh-CN.md#redo-command-syntax)、[快照、对比、趋势与 workflow](docs/recipe/compare-trend-workflow.zh-CN.md)
- **AI 与代理：** [MCP 服务器](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/recipe/mcp.zh-CN.md)、[DBA Agent Skill](skills/binlogviz/SKILL.md)、[Agent 使用指南](docs/agents/USING-BINLOGVIZ.zh-CN.md)
- **精确契约：** [CLI 参考](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/cli.zh-CN.md)、[输出格式](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/output-format.zh-CN.md)、[输入发现](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/input-discovery.zh-CN.md)、[Analyze 行为细节](docs/reference/analyze-behavior.zh-CN.md)
- **模型与边界：** [产品架构](docs/concept/architecture.zh-CN.md)、[分析模型](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/concept/analysis-model.zh-CN.md)、[限制与边界](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/concept/limitations.zh-CN.md)
- **策略：** [兼容性策略](https://github.com/Fanduzi/BinlogVisualizer/blob/main/COMPATIBILITY.md)、[安全策略](https://github.com/Fanduzi/BinlogVisualizer/blob/main/SECURITY.md)
- **其它：** [全部文档](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/README.md)、[示例输出](https://github.com/Fanduzi/BinlogVisualizer/tree/main/docs/examples)、[发行说明](https://github.com/Fanduzi/BinlogVisualizer/tree/main/docs/releases)、[变更记录](https://github.com/Fanduzi/BinlogVisualizer/blob/main/CHANGELOG.md)

## 架构

本地文件的 `analyze` 走双层并行 `mmap` + 事务边界 Map-Reduce 快速路径；stdin、`--host` 和 `--show-rows` 走有界流式回退。结果交由 report、snapshot、compare、trend 和 workflow 模块输出，详见 [产品架构](docs/concept/architecture.zh-CN.md)。

## 环境要求

- MySQL（5.7、8.0、8.4、9.x）和 MariaDB（10.11、11.8）的 `ROW` binlog，来自磁盘、stdin 或存活服务器
- `flashback`/`redo`：需要 `FULL` 行镜像，列名和主键取自 `FULL` 行元数据或 `--schema-file`（覆盖 `MINIMAL` 元数据与 MySQL 5.7）；`flashback` 为 MySQL（`| mysql`）和 MariaDB 10.11/11.8（`| mariadb`）生成原子执行脚本，见 [找到并撤销误改的行](docs/recipe/flashback.zh-CN.md)
- 如果从源码构建，需要 Go 1.26.10+

## License

Apache 2.0
