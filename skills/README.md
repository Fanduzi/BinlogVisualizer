# BinlogViz Skills

Installable AI agent skills for MySQL and MariaDB `ROW` binlog incident triage, pre/post-deploy workload diff and trend analysis, and safe atomic flashback/redo recovery planning. Works with Claude Code, Codex, Cursor, and other `skills`-compatible agents.

> 中文说明：本目录提供面向 DBA 与运维的可安装 Agent Skill（与仓库内部维护用的 `.agents/skills/` 相互独立），覆盖 MySQL/MariaDB `ROW` binlog 写入突增排查、主从延迟定位、发布前后对比/趋势分析及安全原子 flashback/redo 恢复规划。

## binlogviz

- Skill definition: [`binlogviz/SKILL.md`](binlogviz/SKILL.md)
- Exit codes & `details.reason` quick lookup: [`binlogviz/references/exit-codes.md`](binlogviz/references/exit-codes.md)

### Install

**Option 1 — `npx skills` (recommended)**

```bash
npx skills add Fanduzi/BinlogVisualizer --skill binlogviz
```

Target Claude Code directly or install globally across projects:

```bash
npx skills add Fanduzi/BinlogVisualizer --skill binlogviz -a claude-code
npx skills add Fanduzi/BinlogVisualizer --skill binlogviz -a claude-code -g
```

Keep installed skills up to date:

```bash
npx skills update
```

**Option 2 — Manual copy from a release archive (offline / air-gapped hosts)**

Every GitHub Release tarball bundles `skills/binlogviz/` alongside the `binlogviz` binary. After extracting the release archive, copy the skill folder into your agent's skill directory:

```bash
mkdir -p ~/.claude/skills
cp -R ./skills/binlogviz ~/.claude/skills/binlogviz
```

### Pairing with `binlogviz mcp` and Local CLI

- **MCP-first (preferred when configured)**: Run `binlogviz mcp --allow-dir <binlog-dir>` (repeatable; or explicit `--allow-any-path` to disable the directory allowlist) as a read-only stdio MCP server exposing 8 tools (`analyze_binlog`, `compare_reports`, `trend_snapshots`, `plan_flashback`, `plan_redo`, `list_snapshots`, `show_snapshot`, `describe_workflow`). Add `--snapshot-dir <dir>` to authorize a dedicated snapshot store, `--allow-remote` only when read-only live dumps are permitted, `--max-output-bytes` (default `262144`, 256 KiB) / `--max-concurrent` (default `2`) to tune bounds, and `--list-tools` to print the JSON tool catalog and active policy. Whenever those MCP tools are loaded, the `binlogviz` skill uses them first.
- **CLI fallback**: When MCP tools are not loaded, the skill drives the local `binlogviz` binary with `--error-format json` for machine-readable stderr envelopes and `--diagnostics summary` by default to stay within context token budgets.
- **Safety boundary**: Both MCP and CLI planning modes stay read-only against target databases. The skill never executes generated flashback or redo SQL and never passes database passwords in CLI flags or tool inputs.

### Requirement

Install the pure-Go `binlogviz` binary first:

**macOS (Homebrew Cask):**

```bash
brew tap Fanduzi/binlogviz
brew install --cask binlogviz
```

**Linux (`install.sh`):**

```bash
curl -fsSLO https://raw.githubusercontent.com/Fanduzi/BinlogVisualizer/main/install.sh
sh ./install.sh --bin-dir "$HOME/.local/bin"
```

Verify installation:

```bash
binlogviz version --format json
```

### Further Reading

- Read-only stdio MCP setup: [`docs/recipe/mcp.md`](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/recipe/mcp.md) | [`docs/recipe/mcp.zh-CN.md`](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/recipe/mcp.zh-CN.md)
- Agent & operator CLI guide: [`USING-BINLOGVIZ.md`](../docs/agents/USING-BINLOGVIZ.md) | [`USING-BINLOGVIZ.zh-CN.md`](../docs/agents/USING-BINLOGVIZ.zh-CN.md)
- Project overview: [`README.md`](../README.md) | [`README_ZH.md`](../README_ZH.md)
