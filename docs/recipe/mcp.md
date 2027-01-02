# Read-Only Stdio MCP Server

中文版：[mcp.zh-CN.md](mcp.zh-CN.md)

`binlogviz mcp` exposes BinlogViz as a pure-Go, read-only Model Context Protocol (MCP) server over stdio. AI coding and operations clients (Claude Code, Cursor, Codex, and other MCP hosts) can inspect local ROW binlogs, compare reports, trend snapshots, preview flashback/redo plans, and describe workflow plans directly in-memory without shell wrappers, write access, or database mutations.

Full flag reference: [CLI Reference](../reference/cli.md#mcp-command-syntax).

## Quick Verification Probe

Verify the registered tools and active sandbox policy before configuring an MCP client:

```bash
binlogviz mcp --allow-dir /var/lib/mysql --list-tools
```

`--list-tools` validates the flags, prints the JSON tool catalog and active policy to stdout, and exits `0` immediately. Running `binlogviz mcp` without `--allow-dir` (and without `--allow-any-path`) fails fast with exit `3` (`usage`) and never blocks on stdin.

## Client Setup (stdio)

### Claude Code

```bash
claude mcp add binlogviz -- \
  binlogviz mcp \
  --allow-dir /path/to/binlogs \
  --snapshot-dir /path/to/snapshots
```

Or add it to your MCP settings JSON:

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

Add the server to `.cursor/mcp.json` (or global Cursor MCP settings):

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

Add a stdio MCP server block to `~/.codex/config.toml`:

```toml
[mcp_servers.binlogviz]
command = "binlogviz"
args = [
  "mcp",
  "--allow-dir", "/path/to/binlogs",
  "--snapshot-dir", "/path/to/snapshots"
]
```

## Security Model & Guardrails

`binlogviz mcp` is designed for least-privilege, offline-by-default operation:

- **Read-only tools only**: Every registered tool is annotated `readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`. The server never saves/renames/deletes snapshots, never runs `workflow run` / `workflow clean`, never writes split SQL files, and never executes SQL against MySQL/MariaDB.
- **Required path allowlist (`--allow-dir`)**: Every local file and directory parameter (`paths`, `from_dir`, `index_file`, `schema_file`, `current_report_path`, `baseline_report_path`, `plan_path`, `defaults_file`, `ssl_ca`, `ssl_cert`, `ssl_key`) is checked with `filepath.Abs` lexical containment AND `filepath.EvalSymlinks` physical containment (including dangling symlinks) against the repeatable `--allow-dir` roots. Out-of-bounds paths return a structured error with `kind: "refused"`, `details.reason: "path_not_allowed"`. Use `--allow-any-path` only when you explicitly want to disable directory containment.
- **No stdin hijacking**: `-`, `/dev/stdin`, `/dev/fd/0`, `/proc/self/fd/0`, named pipes, and character devices are always refused (`stdin_not_allowed`), even under `--allow-any-path`.
- **Snapshot isolation (`--snapshot-dir`)**: Configure `--snapshot-dir` to grant snapshot/compare/trend tools access to one dedicated snapshot store. When `--snapshot-dir` is omitted, the default `~/.binlogviz/snapshots` directory is refused unless it is already inside `--allow-dir` or `--allow-any-path` is set. Snapshot names are validated via `snapshot.ValidateName`, and symlinked `.json` files escaping the store are refused.
- **Bounded responses & concurrency**: `--max-output-bytes` (default `262144`, 256 KiB) fails closed with `kind: "resource"`, `details.reason: "mcp_output_limit"` instead of flooding the model context window. `--max-concurrent` (default `2`) bounds concurrent heavy analyses.
- **Secret redaction**: Any credential literals in SQL error excerpts and any host `BINLOGVIZ_MYSQL_PASSWORD` value are redacted to `<secret>` before returning tool errors.

## Opt-In Read-Only Remote Streaming (`--allow-remote`)

Remote `COM_BINLOG_DUMP` is **disabled by default** (`kind: "refused"`, `details.reason: "remote_disabled"`). Enable it only when you want the MCP server to stream binlogs read-only from a MySQL or MariaDB server:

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

Credentials are **never** accepted in MCP tool arguments (`password` is excluded from all input schemas). Supply remote credentials only through:

1. Host environment variable `BINLOGVIZ_MYSQL_PASSWORD`, or
2. A MySQL option file passed via `remote.defaults_file` whose path (and any `ssl-ca` / `ssl-cert` / `ssl-key` paths inside it) resides within `--allow-dir`.

## Registered Tools (8)

All 8 tools return structured JSON aligned directly with BinlogViz's published Draft 2020-12 JSON Schemas (`docs/schema/*.json`):

| Tool | Schema | Purpose & Key Defaults |
|---|---|---|
| `analyze_binlog` | `docs/schema/analyze.json` (`report_version: 4`) | Analyzes local binlogs (raw, `.gz`, `.zst`), `from_dir`+(`prefix`\|`index_file`), or opt-in `remote`. Defaults to `diagnostics: "summary"`, `top: 10` (max `50`), `sql_context: "summary"`, `show_rows: false`. Setting `show_rows: true` requires at least one narrowing filter (`include_tables`, `include_gtids`, `start`+`end`, `start_position`+`stop_position`, or `dml`) and caps `top_transactions` (default `5`, max `20`). |
| `compare_reports` | `docs/schema/compare.json` (`schema_version: 1`) | Compares `current_snapshot`+`baseline_snapshot` or `current_report_path`+`baseline_report_path`. Preserves `reduced_diagnostics` refusal (`kind: "unsupported"`). |
| `trend_snapshots` | `docs/schema/trend.json` (`schema_version: 1`) | Builds multi-snapshot trends from `snapshots` or `from_snapshots`, optional `baseline_snapshot`, `order` (`cli`\|`time`), `top_tables` (default `10`, max `50`), and `tz`. |
| `plan_flashback` | `docs/schema/flashback-plan.json` (`plan_version: 3`) | Dry-run flashback planning ONLY with filters, `where`, `schema_file`/`schema_file_db`, `conflict` (`refuse`\|`guard`), and `conflict_limit` (default `20`, max `100`). Returns a copyable human CLI command for operator review and never emits full SQL dumps. |
| `plan_redo` | `docs/schema/redo-plan.json` (`plan_version: 1`) | Dry-run forward redo planning ONLY with filters, `where`, and `schema_file`/`schema_file_db`. Returns a copyable human CLI command and never emits full SQL dumps. |
| `list_snapshots` | `docs/schema/snapshot-list.json` (`schema_version: 1`) | Lists stored snapshots inside the authorized snapshot directory, including `diagnostics_mode` markers for reduced snapshots. |
| `show_snapshot` | `docs/schema/snapshot-show.json` (`schema_version: 1`) | Reads metadata and workload summary totals for one named snapshot. |
| `describe_workflow` | `docs/schema/workflow-describe.json` (`schema_version: 1`) | Statically validates and describes a workflow `plan.yaml` without executing `workflow run` or `workflow clean`. |
