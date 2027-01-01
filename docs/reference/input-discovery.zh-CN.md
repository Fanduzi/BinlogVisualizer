# 输入发现参考

本文档定义了 BinlogViz 在 discovery 模式下如何解析 binlog 文件。

## Discovery 模式契约

通过 `--from-dir` 加两个选择器之一开启 discovery 模式：

```bash
binlogviz analyze --from-dir DIR --prefix PREFIX
binlogviz analyze --from-dir DIR --index-file binlog.index
```

要求如下：

- `--from-dir` 提供需要扫描的目录。
- `--prefix` 提供匹配文件必须具备的文件名前缀。
- `--index-file` 提供 `--from-dir` 目录中的服务器 binlog 索引清单。相对条目按目录解析，按列出顺序读取——被轮转删除或缺失的条目会让命令失败，而不是静默丢掉一部分历史。每个条目都必须解析为 `--from-dir` 内的文件：`..` 穿越、指向别处的绝对路径、目标逃逸到目录外的符号链接一律拒绝（目录内的绝对路径允许）；清单列出自身、或以任何写法重复列出同一文件——`x`/`./x`、绝对路径、符号链接别名、硬链接——也拒绝，而不是钳制或重复读取。`CRLF` 行尾、空行和 `./` 前缀是接受的。不能与 `--prefix` 同时使用。
- `--prefix` 与 `--index-file` 必须且只能提供一个。
- discovery 模式不能与位置参数 binlog 文件参数同时使用。
- discovery 模式不能与远程模式（`--host`）同时使用。

如果你已经明确知道要分析哪些文件，应该改用位置参数文件模式。如果文件根本无法复制，改用远程模式——见下文“远程模式”。

## 匹配规则

BinlogViz 只扫描 `DIR` 目录下的直接子项，并对每个条目应用以下规则：

1. 目录会被排除。
2. 符号链接会被排除。
3. 文件名必须以 `PREFIX` 开头。
4. `PREFIX` 若等于完整文件名，则只选择该文件。
5. 否则先去掉末尾单个可选归档扩展名（`.gz` 或 `.zst`），`PREFIX` 之后的后缀必须是非空数字；`PREFIX` 和数字之间允许有一个可选的 `.`。

因此 `--prefix mysql-bin` 和 `--prefix mysql-bin.` 都会匹配 `mysql-bin.000008`、`mysql-bin.000008.gz` 和 `mysql-bin.000008.zst`（`log_bin_basename` 及压缩归档轮转的常见形式）。`--prefix mysql-bin.000008` 只匹配 `mysql-bin.000008`。单文件请用位置参数传路径。

discovery 会接受这样的文件名：

- `mysql-bin.000123`
- `mysql-bin.000123.gz`
- `mysql-bin.000124.zst`

也会排除这样的文件名：

- `mysql-bin.`，因为后缀为空
- `mysql-bin.gz` / `mysql-bin.zst`，因为没有数字后缀
- `mysql-bin.index` / `mysql-bin.index.gz`，因为后缀不是纯数字
- `mysql-bin.000123.tmp` / `mysql-bin.000123.tar.gz` / `mysql-bin.000123.gz.zst`，因为不是纯数字加单个 `.gz`/`.zst` 后缀
- `relay-bin.000123`，因为前缀不匹配

`--prefix relay-bin` 会像 `mysql-bin` 匹配二进制日志一样匹配 relay log（`relay-bin.000123`），`relay-log.index` 也可以配合 `--index-file` 使用——relay log 在文件存在期间是合法输入，但服务端在应用完成后会立即清理它，所以实际上只有传输途中或已停止的副本上才能读到。

## 数字后缀匹配

前缀之后的部分会被解析为一个十进制整数。

例如，当 `--prefix mysql-bin.` 时：

- `mysql-bin.9` 会以 `9` 这个后缀匹配
- `mysql-bin.010` 会以 `010` 这个后缀匹配
- `mysql-bin.000123` 会以 `000123` 这个后缀匹配

正是“仅数字后缀”这一规则，使 discovery 模式适合处理有序的 MySQL 风格 binlog 序列。

## 排序规则

匹配完成后，BinlogViz 会在分析前先对文件排序。

主规则：

- 文件按解析后的数字后缀升序排列。

这样可以避免类似把 `mysql-bin.10` 排到 `mysql-bin.2` 前面的字符串字典序错误。

重复序号规则：

- 如果两个匹配文件解析出相同的数字序号（例如 `mysql-bin.000042` 与 `mysql-bin.000042.gz`、`mysql-bin.000042.gz` 与 `mysql-bin.000042.zst`，或 `mysql-bin.42` 与 `mysql-bin.000042.gz`），discovery 会返回 `input` 错误（退出码 4，`details.reason: "duplicate_sequence"`）并列出两个冲突文件名，而不是重复统计或静默丢弃其中一份。请清理或隔离重复文件，或改用显式文件路径 / `--index-file`。

最终解析出的路径列表会按照这个顺序传入分析管线。

## 已解析文件报告

当 discovery 成功时，BinlogViz 会在开始解析前把有序文件列表打印到 `stderr`：

```text
Resolved binlog files:
- /var/lib/mysql/mysql-bin.000123
- /var/lib/mysql/mysql-bin.000124
```

这能帮助操作者确认到底会分析哪些文件，同时保持 `stdout` 仍然可用于文本或 JSON 报告输出。

## 远程模式

远程模式是 `analyze` 的第四种输入模式，由 `--host` 选择：BinlogViz 不再解析本地文件，而是以伪副本身份连接一台存活的 MySQL 或 MariaDB 服务器，通过 `COM_BINLOG_DUMP`（或 GTID 形式）流式读取事件。它与所有本地输入模式——位置参数文件、stdin `-` 以及全部 discovery flag——互斥，也与本地的 `--start-position`/`--stop-position` 选择器互斥；远程读取改用 `--start-file`/`--start-pos` 或 `--start-gtid`。

读取是有界的：连接时探测的服务器端 `SHOW BINARY LOGS` 清单定义了最后一个文件及其大小，报告不会去追赶新写入的数据。报告的文件覆盖信息也来自该清单：`--start-file` 之前的文件记为 skipped，其余记为 selected，每项标记为 `remote://host:port/<name>`。

参数列表、起点语义、TLS 模式、凭据和错误契约请参见 [CLI 参考](cli.zh-CN.md) 中的“远程模式”一节。

## 非法用法

BinlogViz 会拒绝以下与 discovery 相关的输入组合：

### 混用输入模式

不能把位置参数文件与 discovery flags 混在一起使用。

```bash
binlogviz analyze mysql-bin.000123 --from-dir /var/lib/mysql --prefix mysql-bin.
```

它会以如下错误失败：

```text
cannot combine positional binlog files with --from-dir/--prefix
```

### Discovery 参数不完整

不能只提供两个 discovery flag 中的一个。

```bash
binlogviz analyze --from-dir /var/lib/mysql
binlogviz analyze --prefix mysql-bin.
```

它们都会以如下错误失败：

```text
--from-dir and --prefix must be provided together
```

### 无匹配项

如果目录可读，但没有任何条目满足匹配规则，命令会失败。

代表性错误如下：

```text
no matching binlog files found under /var/lib/mysql with prefix "mysql-bin."
```

## 操作建议

在以下情况使用 discovery 模式：

- binlog 文件集中存放在同一个目录中
- 文件序列遵循稳定的数字命名规则
- 你希望由 BinlogViz 自动确定有序输入列表

在以下情况使用位置参数文件模式：

- 你需要手工挑选一个子集
- 文件并不遵循统一的“前缀 + 数字后缀”契约
- 你希望使用 shell 展开或显式逐文件控制

在以下情况使用远程模式：

- binlog 文件无法复制到本机（托管数据库、权限或空间受限）
- 你希望像 `mysqlbinlog -R` 那样直接从服务器读取
