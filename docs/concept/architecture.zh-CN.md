# 产品架构

BinlogViz 从本地文件、stdin 管道或存活服务器读取 MySQL ROW binlog，产出分析报告、对比结果和恢复 SQL。引擎分为两层：日常 `analyze` 走原生快速路径，需要完整字面量的模式和罕见线协议类型由 `go-mysql` 精确解码。本地文件超过并行阈值时使用事务边界 Map-Reduce，同一份输入只读一遍，解析完成后再组装最终报告。

## 高层流程

```text
binlog 输入 -> 事务边界索引 -> 分片 Worker -> 有序归约 -> 渲染 -> 输出
```

无法预先索引的输入走同一条管线的单遍流式路径：

```text
binlog 输入 -> parser -> normalize -> analyzer -> finalize -> renderer -> output
```

在命令层面，`binlogviz analyze` 会先解析输入路径、校验输入、构建分析器选项，然后执行这条从解析到报告的管线。

## 双层混合引擎

引擎的设计契约见 [ADR 0033](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/adr/0033-high-throughput-analyze-engine.md)。

- **Tier 1** 负责日常 `analyze` 路径，覆盖约 99.5% 的字节。它直接从线协议读取 19 字节事件头和行镜像，不构造 `[][]any` 单元格；内联校验二进制 JSON 的偏移和嵌套深度，零分配、零反射；对 UPDATE 和 DELETE 镜像只取主键字节；`TRANSACTION_PAYLOAD_EVENT` 用池化的 zstd 解码器只解压一次，整段负载校验通过后才提交内部事件。融合的分片 Worker 累加到按稠密表编号和分钟编号索引的数组，不再为每个事件哈希字符串。
- **Tier 2** 是 `go-mysql` 精确解码器，保留给 `flashback`、`redo`、`--show-rows`、MariaDB 压缩行事件、部分 JSON 更新，以及任何未识别的列类型或事件标志。哪一层处理由按列类型索引的声明式线宽表决定；遇到未知类型回退，不猜测。

对于 2 MiB 及以上的本地普通文件（stdin、`--show-rows` 和 `--detail-store duckdb` 除外），`internal/binlog` 以只读方式映射文件，Stage 0 遍历事件头，找出事务闭合的切分点；这些切分点对 GTID 和非 GTID 流都成立，并遵守 XA 和 DDL 边界。每个切分点记录当时活跃的 `tableID -> TABLE_MAP` 引用，分片一旦闭合就派发给 Worker。Worker 独享内存，做硬件 CRC32 校验，在归约之前不共享任何状态。

有序 Reduce 保证并行结果与单流结果一致：

- 事务键按每个分片的事务数做前缀和重算，编号仍是 `txn-1..N`
- `(file, offset)` 最小的错误胜出，与串行读取的失败位置一致
- 表、分钟桶、线程、指纹、模式、DDL、复制延迟和告警状态按可结合的方式合并，人读字符串只在 `Finalize()` 时为最终入选的 Top-N 条目物化
- 热点行在 8192 个键的容量内完全精确；超出后归约保持标准的 Space-Saving 误差界

正确性优先于速度。分片结束时若还有未闭合的事务组、归约需要串行状态，或选择器需要全局顺序，这次分析会回退到流式路径重新执行。管道、远程流和小于阈值的文件从不走并行路径。

### 谓词下推

恢复命令需要精确的列字面量，所以 `flashback`、`redo` 和 `analyze --show-rows` 命中行仍由 Tier 2 解码。schema 和表过滤会下推到行捕获阶段：被排除表的 `TABLE_MAP` 编译成跳过计划，它的 `ROWS_EVENT` 帧在 `go-mysql` 分配单元格之前就被丢弃。时间窗口会更早地缩小输入范围：文件探测结果落在 `--start`/`--end` 之外的会被跳过，剩余事件在到达 planner 之前逐个核对窗口。在只恢复单表的场景里，跳过一个无关的 `ROWS_EVENT` 只需一次事件头偏移跳转。

## 管线阶段

### 1. Parser

Parser 负责读取一个或多个本地 binlog 文件，并通过回调发出原始 binlog 事件。它既可以运行在显式文件模式下，也可以运行在 discovery 模式下：命令先根据 `--from-dir` 和 `--prefix` 解析出一个有序文件列表，再开始分析。

这一阶段负责读取 binlog 流，不负责构建最终的用户报告。

### 2. Normalize

原始 Parser 事件会先转换成稳定的内部事件结构，再进入分析阶段。这样分析器就不需要直接依赖 Parser 的细节，后续阶段也都可以基于一致的事件契约工作。

### 3. Analyzer

Analyzer 会在事件到达时立刻消费标准化事件。它会重建事务、更新负载汇总、跟踪表级和分钟级活动，并准备大事务和可选写入尖峰等告警输入。

这一阶段仍然属于流式路径：事件是增量消费的，而不是先把全部输入缓存在内存里。

### 4. Finalize

解析结束后，命令会从“事件摄取”切换到“结果组装”。BinlogViz 会在这一阶段完成依赖完整输入窗口的输出，例如 Top-N 风格报告章节以及其他 finalize 阶段的聚合工作。

命令会在进入这一步之前打印最终组装状态消息，帮助操作者区分“解析进度”和“结果组装”两个阶段。

### 5. Render

当 `Finalize()` 返回完整的分析结果后，渲染器会把文本或 JSON 输出写到标准输出。渲染阶段与解析和分析阶段刻意分离，这样用户可见的输出格式才能保持清晰、稳定和可预期。

## 流式命令路径

命令路径刻意保持流式：

1. 解析输入文件。
2. 校验文件存在。
3. 创建可选的明细存储（默认：none，默认模式下跳过）。
4. 解析事件。
5. 立刻标准化每个事件。
6. 直接把标准化事件传给 `analyzer.Consume`。
7. 在解析完成后调用一次 `Finalize()`。
8. 把最终报告渲染到 `stdout`。

这种设计使 BinlogViz 能处理有序 binlog 范围，而不需要先在内存里构建一个巨大的事件缓冲区。2 MiB 及以上的本地普通文件在使用普通 analyze 选项时改走上面的并行路径，两种路径最终都进入同一个 `Finalize()` 和渲染步骤。

## 聚合进度行为

当 Parser 支持进度回调时，BinlogViz 会把聚合后的解析进度渲染到 `stderr`。进度基于所有有序输入文件的总大小，而不是每个文件单独显示一个进度指示器，因此操作者看到的是整个输入集的统一进度视图。

解析完成后，BinlogViz 会把解析标记为结束，并在调用 `Finalize()` 之前向 `stderr` 打印 `Finalizing analysis...`。

## 为什么进度和 discovery 输出使用 stderr

BinlogViz 把报告数据保留在 `stdout`，把面向人的状态输出放在 `stderr`。

这种拆分对需要管道或重定向报告的操作者很重要：

- `stdout` 上的文本报告可以安全重定向到文件。
- `stdout` 上的 JSON 报告可以保持机器可消费。
- `stderr` 上的进度更新不会污染文本或 JSON 输出。
- discovery 模式下输出到 `stderr` 的已解析文件列表，可以说明实际分析了什么，而不会污染报告流。

在 discovery 模式下，命令会在分析开始前把解析出的有序 binlog 文件列表打印到 `stderr`。

## 管线中的 DuckDB

默认且推荐的 analyze 路径是 `--detail-store none`，它无需创建 DuckDB 临时存储即可生成用户可见的 JSON/HTML/text 报告。`--detail-store duckdb` 目前保留为实验性/调试/兼容后端，用于开发对照和未来明细查询能力；当前用户可见报告不依赖它。

当使用 `--detail-store duckdb` 时，`binlogviz analyze` 会创建一个命令拥有的临时 DuckDB 存储，把它传给分析器，并在命令退出时清理掉。

如果你想看生命周期细节、运维侧影响，以及大规模分析时用户可能观察到的现象，请继续阅读 [DuckDB 临时存储](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/concept/duckdb-temp-store.zh-CN.md)。

## 模块

Cobra 命令层把规范化后的 binlog 事件流式交给分析器，再把稳定的机器输出和人读输出交给 report、compare、trend 模块。

| 模块 | 职责 | 文档 |
|------|------|------|
| `cmd/binlogviz` | CLI 命令和端到端编排 | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/cmd/binlogviz/README.md) |
| `internal/binlog` | binlog 解析、探测和规范化 | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/binlog/README.md) |
| `internal/remote` | 远程 binlog 输入的复制协议客户端（伪副本转储） | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/remote/README.md) |
| `internal/analyzer` | 流式聚合和诊断 | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/analyzer/README.md) |
| `internal/mysqlexpr` | 生成列表达式核对，以及 CREATE/ALTER 列解析 | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/mysqlexpr/README.md) |
| `internal/schemacatalog` | flashback 为某个 binlog `db.table` 选用哪份表定义 | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/schemacatalog/README.md) |
| `internal/model` | 共享的分析和证据类型 | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/model/README.md) |
| `internal/report` | analyze 的文本、JSON、Markdown 和 HTML 渲染 | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/report/README.md) |
| `internal/i18n` | 内嵌的英文和简体中文展示文案 | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/i18n/README.md) |
| `internal/compare` | 两份报告的对比和渲染 | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/compare/README.md) |
| `internal/trend` | 有序多快照趋势分析和渲染 | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/trend/README.md) |
| `internal/snapshot` | 命名 analyze 快照的持久化 | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/snapshot/README.md) |
| `internal/workflow` | 多步调查 plan 和 manifest | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/workflow/README.md) |
| `internal/jsonout` | 带版本的 JSON 输出：没有自带版本键的 JSON 输出都以 `schema_version` 开头（ADR 0010） | [ADR 0010](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/adr/0010-every-json-output-is-versioned.md) |
| `internal/splitout` | 拆分 SQL 输出目录的暂存与 `MANIFEST` 原子发布（ADR 0025） | [README](https://github.com/Fanduzi/BinlogVisualizer/blob/main/internal/splitout/README.md) |
