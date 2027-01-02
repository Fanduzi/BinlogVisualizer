# 只读 Stdio MCP 服务器

English: [mcp.md](mcp.md)

`binlogviz mcp` 以纯 Go 只读方式通过 stdio 暴露 BinlogViz 的 Model Context Protocol（MCP）服务。Claude Code、Cursor、Codex 等 MCP 客户端可以直接在进程内分析本地 ROW binlog、对比报告、查看多快照趋势、预演 flashback/redo 计划以及静态解析 workflow 计划，无需子进程封装，也不会写入磁盘或变更数据库。

完整参数契约见 [CLI 参考](../reference/cli.zh-CN.md#mcp-命令语法)。

## 快速自检

在接入 MCP 客户端前，先用 `--list-tools` 检查已注册工具与生效的安全策略：

```bash
binlogviz mcp --allow-dir /var/lib/mysql --list-tools
```

`--list-tools` 会校验启动参数，向 stdout 输出 JSON 格式的工具目录与生效策略并立即以退出码 `0` 退出。如果运行 `binlogviz mcp` 时既未传入 `--allow-dir` 也未传入 `--allow-any-path`，命令会立即以退出码 `3`（`usage`）失败，绝不阻塞等待 stdin。

## 客户端配置（stdio）

### Claude Code

```bash
claude mcp add binlogviz -- \
  binlogviz mcp \
  --allow-dir /path/to/binlogs \
  --snapshot-dir /path/to/snapshots
```

或在 MCP JSON 配置中添加：

```json
{
  "mcpServers": {
    "binlogviz": {
      "command": "binlogviz",
      "args": [
        "mcp",
        "--allow-dir", "/path/to/binlogs",
        "--snapshot-dir", "/path/to/snapshots"
      ]
    }
  }
}
```

### Cursor

在 `.cursor/mcp.json`（或全局 Cursor MCP 配置）中添加：

```json
{
  "mcpServers": {
    "binlogviz": {
      "command": "binlogviz",
      "args": [
        "mcp",
        "--allow-dir", "/path/to/binlogs",
        "--snapshot-dir", "/path/to/snapshots"
      ]
    }
  }
}
```

### Codex

在 `~/.codex/config.toml` 中添加 stdio MCP 服务器配置：

```toml
[mcp_servers.binlogviz]
command = "binlogviz"
args = [
  "mcp",
  "--allow-dir", "/path/to/binlogs",
  "--snapshot-dir", "/path/to/snapshots"
]
```

## 安全模型与防护栏

`binlogviz mcp` 默认遵循最小权限与离线优先原则：

- **纯只读工具集**：全部 8 个工具均标注 `readOnlyHint: true`、`destructiveHint: false`、`idempotentHint: true`。服务不会保存、重命名或删除快照，不会执行 `workflow run` 或 `workflow clean`，不会写出拆分 SQL，也不会向 MySQL/MariaDB 执行任何写入。
- **强制路径白名单（`--allow-dir`）**：所有本地文件与目录参数（`paths`、`from_dir`、`index_file`、`schema_file`、`current_report_path`、`baseline_report_path`、`plan_path`、`defaults_file`、`ssl_ca`、`ssl_cert`、`ssl_key`）均经过 `filepath.Abs` 词法包含检查与 `filepath.EvalSymlinks` 物理包含检查（含悬空符号链接）。越界路径返回结构化错误 `kind: "refused"`、`details.reason: "path_not_allowed"`。仅在明确需要放开本地只读路径限制时才传入 `--allow-any-path`。
- **禁止劫持 stdio**：`-`、`/dev/stdin`、`/dev/fd/0`、`/proc/self/fd/0`、命名管道与字符设备始终被拒绝（`stdin_not_allowed`），即使启用 `--allow-any-path` 亦然。
- **快照目录隔离（`--snapshot-dir`）**：建议显式传入 `--snapshot-dir` 为 snapshot/compare/trend 工具授权独立快照目录。未指定 `--snapshot-dir` 时，除非默认 `~/.binlogviz/snapshots` 位于 `--allow-dir` 内或开启了 `--allow-any-path`，否则会被拒绝。快照名通过 `snapshot.ValidateName` 校验，指向目录外的 `.json` 符号链接也会被拒绝。
- **响应大小与并发上限**：`--max-output-bytes`（默认 `262144`，即 256 KiB）在响应超限时 fail-closed 返回 `kind: "resource"`、`details.reason: "mcp_output_limit"`，避免撑爆模型上下文；`--max-concurrent`（默认 `2`）限制重型分析工具的并发度。
- **凭据脱敏**：工具错误文本在返回前都会经过 `internal/redact` 脱敏，同时抹除宿主机 `BINLOGVIZ_MYSQL_PASSWORD` 值。

## 显式开启只读远程流式读取（`--allow-remote`）

远程 `COM_BINLOG_DUMP` **默认禁用**（返回 `kind: "refused"`、`details.reason: "remote_disabled"`）。仅在需要从 MySQL 或 MariaDB 远程只读拉取 binlog 时显式传入 `--allow-remote`：

```json
{
  "mcpServers": {
    "binlogviz": {
      "command": "binlogviz",
      "args": [
        "mcp",
        "--allow-dir", "/etc/binlogviz",
        "--allow-remote"
      ],
      "env": {
        "BINLOGVIZ_MYSQL_PASSWORD": "your-replication-password"
      }
    }
  }
}
```

任何 MCP 工具的输入 Schema 都**绝不暴露 `password` 字段**。远程凭据只能来自：

1. 宿主机环境变量 `BINLOGVIZ_MYSQL_PASSWORD`，或
2. 位于 `--allow-dir` 内的 `remote.defaults_file`（其中引用的 `ssl-ca` / `ssl-cert` / `ssl-key` 也必须位于 `--allow-dir` 内）。

## 已注册的 8 个工具

全部 8 个工具均返回与已发布 Draft 2020-12 JSON Schema（`docs/schema/*.json`）严格对齐的结构化 JSON：

| 工具 | 对应 Schema | 用途与默认限制 |
|---|---|---|
| `analyze_binlog` | `docs/schema/analyze.json`（`report_version: 4`） | 分析本地 binlog（原始文件、`.gz`、`.zst`）、`from_dir`+（`prefix`\|`index_file`）或显式开启的 `remote`。默认 `diagnostics: "summary"`、`top: 10`（上限 `50`）、`sql_context: "summary"`、`show_rows: false`。开启 `show_rows: true` 时必须提供至少一个收窄过滤条件（`include_tables`、`include_gtids`、`start`+`end`、`start_position`+`stop_position` 或 `dml`），且 `top_transactions` 默认 `5`、上限 `20`。 |
| `compare_reports` | `docs/schema/compare.json`（`schema_version: 1`） | 通过 `current_snapshot`+`baseline_snapshot` 或 `current_report_path`+`baseline_report_path` 对比两份报告，保留 `reduced_diagnostics` 拒绝契约（`kind: "unsupported"`）。 |
| `trend_snapshots` | `docs/schema/trend.json`（`schema_version: 1`） | 基于 `snapshots` 或 `from_snapshots` 生成多快照趋势，支持 `baseline_snapshot`、`order`（`cli`\|`time`）、`top_tables`（默认 `10`、上限 `50`）与 `tz`。 |
| `plan_flashback` | `docs/schema/flashback-plan.json`（`plan_version: 3`） | 仅做 flashback 干跑预演，支持全部过滤条件、`where`、`schema_file`/`schema_file_db`、`conflict`（`refuse`\|`guard`）及 `conflict_limit`（默认 `20`、上限 `100`）。附带可直接复制的人工复核 CLI 命令，绝不输出完整撤销 SQL 或执行写入。 |
| `plan_redo` | `docs/schema/redo-plan.json`（`plan_version: 1`） | 仅做前滚 redo 干跑预演，支持全部过滤条件、`where`、`schema_file`/`schema_file_db`，附带人工复核 CLI 命令，绝不输出完整 SQL。 |
| `list_snapshots` | `docs/schema/snapshot-list.json`（`schema_version: 1`） | 列出授权快照目录中的所有快照，并保留精简诊断报告的 `diagnostics_mode` 标记。 |
| `show_snapshot` | `docs/schema/snapshot-show.json`（`schema_version: 1`） | 读取单个命名快照的元数据与工作负载汇总计数。 |
| `describe_workflow` | `docs/schema/workflow-describe.json`（`schema_version: 1`） | 仅对 `plan.yaml` 做静态校验与描述，绝不执行 `workflow run` 或 `workflow clean`。 |
