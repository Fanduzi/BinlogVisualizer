# 限制与边界

本文说明 BinlogViz 的产品边界，帮助运维人员理解这个工具被设计成做什么，以及它刻意不做什么。

## 支持的 Binlog 格式

BinlogViz 面向 MySQL 与 MariaDB `ROW` 格式 binlog，可从本地文件、stdin 管道或在线服务器读取。

这个边界非常重要，因为分析器的设计前提是消费规范化后的行级事件，并从行级写入活动中推导负载统计。如果你的运维问题依赖 statement-based replay 语义，那么应该选择另一类工具链。

MIXED 文件会少计：只统计 ROW image，没有行镜像的 Query-DML 会被忽略。不要把 MIXED / STATEMENT 报告当成全量写入。分析会在 stderr 警告 `binlog appears STATEMENT or MIXED; only ROW images are counted`；文件完全没有 row image 时以非 0 退出。

MySQL 8.0+ 启用静态加密的 binlog（`binlog_encryption=ON`，4 字节文件头 `0xfd 'b' 'i' 'n'`，无论是原始文件还是 `.gz`/`.zst` 压缩归档内）在没有服务器 keyring 的情况下无法离线解码。BinlogViz 会显式识别该加密文件头并以退出码 9（`unsupported`，`details.reason: "encrypted_binlog"`）拒绝，提示改用 `--host`、`--socket` 或 `--defaults-file` 从在线服务器读取已解密的事件流。

换句话说，当你的输入是 `ROW` 格式 binlog 序列，并且目标是做负载分析而不是逻辑回放时，BinlogViz 才是合适的工具。

## 输入范围

BinlogViz 可以从本地文件集、stdin 管道，或通过复制协议从存活的 MySQL/MariaDB 服务器读取 binlog。命令接受以下输入方式：

- 显式位置参数 binlog 路径（支持原始 binlog 及按魔数自动识别的 `.gz` gzip / `.zst` zstd 压缩归档）
- 使用 `--from-dir` 加 `--prefix` 的 discovery 模式：扫描单个目录，按前缀加纯数字后缀过滤（同时发现 `.gz`/`.zst` 压缩归档并按数字序号排序；同一序号同时存在多份文件时以退出码 4 拒绝）
- 使用 `--from-dir` 加 `--index-file` 的 discovery 模式：按服务器 `binlog.index` 清单列出的顺序读取（支持清单中列出的 `.gz`/`.zst` 归档）
- 通过 stdin `-` 读取：把管道（原始、gzip 或 zstd）复制到临时文件，命令结束时删除
- 通过 `--host` 读取存活服务器：执行只读复制转储（类似 `mysqlbinlog -R`），范围以连接时 `SHOW BINARY LOGS` 的清单为界

远程读取绝不向服务器写入。账号需要 `REPLICATION SLAVE` 和 `REPLICATION CLIENT`，密码来自 `--password` 或 `BINLOGVIZ_MYSQL_PASSWORD`。默认的 `preferred` 模式在服务器支持时使用 TLS，但不校验证书。`--ssl-mode verify_identity` 校验证书链和服务器名称，`--ssl-mode verify_ca` 仅校验证书链。需要自定义 CA 时用 `--ssl-ca`。账号需要客户端证书（mTLS）时，请同时提供 `--ssl-cert` 和 `--ssl-key`。BinlogViz 仍然不管理复制位点、不推进副本位点，也不作为持续 tail binlog 的守护进程；远程连接中途断开属于 `input` 失败，不会产出截短的报告。远程参数契约见 [CLI 参考](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/cli.zh-CN.md)。

这让输入契约保持可预测，但不开 stdin 或服务器读取时，仍需要运维人员自行准备本地文件。

## 运行模型

本地普通文件合计达到 2 MiB 的标准 `analyze` 运行可使用双层引擎和事务边界 Map-Reduce：

```text
resolve -> Stage 0 事务边界索引 -> 并行分片 Worker -> 有序归约 -> render
```

- 并行引擎使用 64 位只读 `mmap`。Stage 0 索引出事务闭合的切分点，各 Worker 扫描互不重叠的分片，最后由 Reduce 按输入顺序合并。
- 融合 Worker 支持时间窗口、schema 与 table 过滤、DML、GTID 和线程 ID 选择条件，也支持 MySQL 的 zstd 压缩事务。需要精确解码的分片会通过内存映射解析器重放。
- 并行结果与单流结果一致。分片边界上仍有未闭合事务、无法有序合并时，分析会回到流式路径重放。

单遍流式路径（`parse -> normalize -> consume -> finalize -> render`）处理：

- stdin 管道、`--host` 远程流、`.gz`/`.zst` 压缩 binlog 归档，以及低于并行阈值的本地输入
- 本地位点选择（`--start-position` 与 `--stop-position`）
- `--show-rows`，需要保留行镜像交给 `go-mysql` 解码

两条路径都在解析完成后组装最终报告。输入较大时仍可能出现明显的收尾耗时，并在高基数时将宽 `(表, 分钟)` 活动序列或复制延迟样本溢出到匿名临时文件。这个产品优化的是有界分析，而不是零磁盘、也不是完全增量式的交互探索。

## SQL 上下文边界

SQL 上下文是有界的，而且面向展示。

当前限制包括：

- 存储 SQL 最大 `4096` 字节，被这个上限截断时以 `… [truncated: <shown> of <original> bytes]` 结尾
- 查询摘要的 SQL 正文最大 `160` 个字符，被截断时后面再加同一标记
- 查询字段和 DDL 语句文本是否展示由 `--sql-context` 控制（`off` 两者都省略）
- `--sql-context off` 也会省略 `--show-rows` 的单元格，报告会写明这些值被省略
- `query_truncated` 表示 4096 字节存储上限，不是 160 字符摘要

这意味着：

- BinlogViz 不承诺无损保存原始 SQL 文本
- `summary` 模式用于帮助运维快速建立判断上下文
- 即便是 `full` 模式，也只会暴露有界存储后的 SQL，而不是无限长度的原始语句

如果你的流程需要完整长 SQL 的归档或取证保存，就不应把 BinlogViz 当作那个系统。

## 行值

`--show-rows` 默认关闭。打开后，列出的事务带有界行镜像：DELETE 是前镜像，UPDATE 只列出变化的列，INSERT 是后镜像。每个事务最多保留 32 个逻辑行。字符串和二进制值最多 64 字节。整数、小数和 `BIT` 会完整打印，因此 `DECIMAL(65)` 不会被截成一个错误的数。被截断时使用 `… [truncated: shown of original bytes]`，事务上会写明省略了多少行。

列名来自 binlog 的前提是 `binlog_row_metadata=FULL`（MySQL 8.0.1+）；否则来自 `--schema-file`（当它覆盖这张表时），报告会说明来源。两者都没有时列是 `@1`..`@N`，报告会说明没有列名。没有这份元数据时，有符号和无符号读数不同的整数会两种都打印，和 `mysqlbinlog -v` 一样。有 FULL 元数据时，按 binlog 记录的有无符号打印。

定义声明为无主键的表会出现在「无主键」一节，但不会产生 `no_primary_key` 告警：告警来自 binlog 元数据，定义只是次级来源（ADR 0031）。热点行是唯一也接受定义主键的排名，因为它需要在读取每个事件时就知道身份（ADR 0032）；只有文件能回答主键的行才标 `[--schema-file]`，混合窗口不声称单一来源，报告里的 `key_status` 仍然只反映元数据。`--schema-file` 是主键存在性的次级来源：`binlog_row_metadata` 能回答的地方以它为准；binlog 回答不了的表由定义回答，并且只有所有有行变更的表都来自定义时，报告才写明来源是 `--schema-file`，混合场景不声称任何单一来源。定义覆盖该表但列数不符时，会写出两个列数（`names_note`），列名仍是 `@1`..`@N`。用 `--snapshot-name` 存快照而没有给 `--workload-id` 时，会打印一行 stderr 警告：`compare` 和 `trend` 对这份快照会报 unknown 可比性。

`--sql-context off` 不打印这些单元格。账号 DDL 的 `<secret>` 打码不变；它作用于语句文本，不是行单元格。同一事务上的 `mysqlbinlog_cmd` 用来对照。analyze 报告不打印撤销 SQL。`binlogviz flashback` 会打印，见下一节。

## Flashback SQL

`binlogviz flashback` 打印撤销选定行变更的 SQL。和 `analyze`、`redo` 一样，它接受本地 binlog 文件、stdin（`-`）、`--from-dir` 目录发现，以及通过 `--host` 的只读远程 binlog 转储。读取转储时绝不向源服务器写入。flashback 是实验功能。先审阅并测试生成的 SQL，再在主库的同一个会话里执行。

DELETE 变成前镜像的 `INSERT`。INSERT 变成后镜像的 `DELETE`。UPDATE 把每一列设回前镜像，`WHERE` 用后镜像的主键。语句按 binlog 逆序。整个撤销是一个 XA 事务，文件本身不会提交。注释写原 GTID，没有则写 `GTID unavailable`，以及 `file:start-position`（文件名和该事务起点字节）。

### 源 binlog 与服务器要求

表、schema、`--dml`、时间、位点、GTID 与 `analyze` 是同一套选择条件。行镜像必须是完整的（`binlog_row_image=FULL`）。列名、类型事实和主键来自服务器记录的 `binlog_row_metadata=FULL`；没有记录时来自 `--schema-file`，而这份文件必须描述事故当时的表结构。MySQL 5.7 完全没有行元数据，所以必须给这份文件。镜像不完整或没有可用列定义的行会被拒绝（退出码 6），不打印 SQL。从文件取来的主键会在脚本、stderr 和 `--plan` 里标明来源。MySQL 8.4 LTS 和 9.x 的行元数据要求与 8.0 相同。

MariaDB 10.11 和 11.8 的 binlog 使用 MariaDB 执行方言。MariaDB 在 binlog 中把 `JSON` 列记为 `LONGTEXT`。执行所需权限和 XA 保护与 MySQL 相同，包括 `--force` 下的回滚，以及截断的脚本后再执行 DDL 或 `BEGIN` 时返回 ERROR 1399。两个方言在对方的服务器上都会返回 ERROR 1231。[ADR 0034](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/adr/0034-flashback-apply-on-mariadb.md) 记录了 MariaDB 10.11.20 和 11.8.10 的实测结果。

MariaDB 11.8 即使 `binlog_row_image=FULL` 也不把生成列写入行镜像，有生成列的表按镜像不全拒绝，除非 `--include-table` 把这张表排除。脚本会设置 `utf8mb4`、`time_zone='+00:00'`，并在创建收尾过程之前去掉 `PAD_CHAR_TO_FULL_LENGTH` 和 `NO_BACKSLASH_ESCAPES`，成功执行后再把保存的模式设回去。`TIMESTAMP` 字面量是存储时刻的 UTC 墙钟。

没有主键的表仍然可以撤销：`DELETE` 或 `UPDATE` 匹配每一列并加 `LIMIT 1`，注释会说明。把被删行插回去的 `INSERT` 不用 `LIMIT 1`。

### 列值

JSON 按二进制文档重建（`JSON_OBJECT` / `JSON_ARRAY`，标量则用 `CAST(... AS JSON)`），小数仍是小数，日期时间仍是日期时间，`-0.0` 保留符号。`binlog_transaction_compression=ON` 记下的事务也一样。非 `utf8mb4` 的字符列写成字符集引导符加原始字节（`_latin1 0xE9`、`_utf16 0x00410042`）。`binary` 校对仍是 `X'...'`。`utf8mb4` 仍是带引号的字符串。`ENUM` 写成从 1 开始的成员序号（`0` 是空成员），`SET` 写成位掩码（bit 0 是第一个成员）。带引号的成员名是列自己的字符集，`latin1` 或 `gbk` 在 `SET NAMES utf8mb4` 下并不精确：严格 `sql_mode` 会返回 `ERROR 1265`，非严格模式可能写成空值。数字在两种模式下都还原同一个成员。序号 0 不是成员。严格 `sql_mode` 会报 `ERROR 1265`。flashback 还原这一行时先保存 `@@SESSION.sql_mode`，只在这一条语句去掉 `STRICT_TRANS_TABLES`、`STRICT_ALL_TABLES` 和 `TRADITIONAL`，然后把保存的模式设回去。`TRADITIONAL` 也要去掉，因为 MySQL 会把它展开回那两个严格模式。其他语句仍是严格模式。空的 `sql_mode` 以及会话一开始带 `NO_BACKSLASH_ESCAPES` 时，这一行仍然能还原。脚本头在 `CREATE PROCEDURE` 之前去掉 `PAD_CHAR_TO_FULL_LENGTH` 和 `NO_BACKSLASH_ESCAPES`，成功执行后再把保存的模式设回去。

### 生成列

生成列（VIRTUAL 或 STORED）在定义已知时不写入 `INSERT` 列清单和 `UPDATE` 赋值。没有主键时，`WHERE` 仍然比较生成列和其余每一列，因此把 `INSERT` 撤回去时不会删到另一行重复数据。生成列若属于主键，仍留在 `WHERE` 中。它们不出现在 `INSERT` 和 `UPDATE` 的赋值里。列名来自解析到的 binlog 里的 `CREATE TABLE` 和 `ALTER TABLE`，包括被 `--exclude-gtids` 或时间窗口排除的事务，也来自 `--schema-file`（`mysqldump --no-data`，或 `SHOW CREATE TABLE`，含 `mysql --batch` 把语句里的换行写成 `\n` 的输出）。核对只使用 binlog 事件和你提供的定义。MySQL 8 的 `TABLE_MAP` 可选元数据止于 `COLUMN_VISIBILITY`（不可见列，不是生成列），`binlog_row_image=FULL` 同时存下虚拟列和存储列的值，所以缺一个单元格并不是信号。`FULL` 镜像仍然记下了这个值，flashback 会拿它和 schema 文件里的表达式核对。定义出现过但读不出来时，flashback 拒绝该表且不打印 SQL。选中的表从未有过定义时，flashback 仍打印脚本，列出每一列，并在脚本之前把警告写到 stderr。警告点名这张表，说明不能排除生成列，并且执行可能在 `ERROR 3105` 停下，撤销会回滚。

### schema 文件比对

`--schema-file` 必须是行被写入时的表结构。flashback 拿这份定义和每个选中事件的 binlog `TABLE_MAP` 比较：列数、列名、顺序，以及 binlog 里有的类型、有无符号、字符集、`ENUM`/`SET` 成员、小数精度和小数秒。不一致时点名这张表和有差异的列，说明文件对不上，并且不打印 SQL。错误里还会说明下一步：用事故当时的转储；若之后有 `ALTER`，用更早的转储；或用 `--include-table` 把这张表排除。
### 生成列表达式

生成列在每一行的记录值都等于表达式时才省略。能核对的是整数和 `DECIMAL` 的 `+`、`-`、`*`、`/`、`DIV`、`%`、`MOD`、括号、列名和 `NULL`，以及 `UPPER`、`LOWER`、`CONCAT`、`CONCAT_WS`、`LENGTH`、`CHAR_LENGTH` 和简单的 JSON 提取（`->`、`->>`、带常量路径的 `JSON_EXTRACT`、`JSON_UNQUOTE`）。`/` 赋给整数时按 MySQL 的方式舍入，远离零的一半进位，所以整数列里的 `5 / 2` 是 `3`，`-5 / 2` 是 `-3`。这个表达式记下 `2` 就是矛盾。`DIV` 向零截断。`DECIMAL(p,s)` 列使用同一组运算符。flashback 按 binlog 的源版本选择算术规则。MySQL 9.3 及以后会先把中间的 `DECIMAL` 结果按声明的标度舍入，再参与下一步运算或赋给列。下面的除法示例按 MySQL 8.0 的规则和默认 `div_precision_increment = 4` 计算。整数除以整数保留 9 位小数：每个操作数的标度先向上取整到 9 的倍数，增量花在这份填充上，两者之和再向上取整到 9 的倍数，除法写满这些位后把余数丢掉，最后一位不舍入。赋给列时再按列的标度做远离零的一半进位。`DECIMAL(40,4)` 里的 `5 / 2` 是 `2.5000`，`15 / 4` 是 `3.7500`。`1 / 7` 在 `DECIMAL(40,4)` 是 `0.1429`，在 `DECIMAL(40,6)` 是 `0.142857`，在 `DECIMAL(40,9)` 是 `0.142857142`。把循环小数舍入成 `0.142857143` 对不上。`2 / 3` 在 `DECIMAL(40,9)` 是 `0.666666666`。`(1 / 10000000000) * 10000000000` 在 `DECIMAL(40,4)` 是 `0.0000`，同一表达式在 `BIGINT` 列是 `0`，因为 9 位小数的商已经是 0。`NULL` 和除以 0 的结果是 `NULL`。binlog 不记录 `div_precision_increment`。这个变量为 0 时写下的值（`5 / 2` 存成 `2.0000`，或存成整数 `2`）和默认宽度矛盾，会被拒绝。把它当成无法核对，也会把写成 `/` 的 `DIV` 放过去。增量 1 到 9 对整数操作数仍然是这 9 位小数，记下的值能够对上。增量 10 及以上保留 18 位，列的标度宽到能看出多出来的位数时会被拒绝。如果操作数是 `DECIMAL`，或者商之后又参与乘法或加法（例如 `(a / b) * b`、`(a / b) + c`），任何非默认增量都可能改变存下来的数字，`DECIMAL(12,4)` 这样的窄列也一样，flashback 会拒绝这些行。当 `/` 列记下的值在 0 到 30 之间的某个其他增量下与表达式一致时，报错会写出能对上的增量。核对不了的增量（例如商超过 30 位小数，或值被截到列的范围）会作为无法核对的增量写出来，而不是省略，所以不完整的范围不会被当成精确范围。没有能核对的增量对得上、但有些增量无法核对时，报错会写出这些增量，并保留两种解释。这时转储可能没错，可以用 `--exclude-table` 把这张表排除（或用 `--include-table` 只列出其他表）。这张表仍然会被拒绝，因为 binlog 无法说明服务器用的是哪个增量。结果放不进列类型时，记下的值若是非严格 `sql_mode` 存下的端点，则无法核对；记下的是其他值，则是矛盾。这些端点是 `TINYINT` 的 `127` 和 `-128`，`TINYINT UNSIGNED` 的 `0` 和 `255`，`INT` 的 `2147483647` 和 `-2147483648`，以及 `DECIMAL(4,2)` 的 `99.99` 和 `-99.99`。该列被省略，stderr 警告一次，脚本头说明它未经核对。这不是匹配：真实列碰巧存着这个端点时，同样只警告。范围内的值仍会核对，包括表达式算出来的 `0`。`UPPER` 和 `LOWER` 只覆盖 `ascii`、`latin1` 的一一对应，以及 `utf8mb4` 里拉丁字母和 `µ`（U+00B5）到 `Μ`（U+039C）。`ß`、`ÿ` 以及其他超出拉丁字母的码位不核对。`NULL` 仍是 `NULL`，但 `CONCAT_WS` 会跳过 `NULL` 参数。记下的值对不上这个表达式时，退出 6，并且不打印 SQL。错误会点名表、列、表达式，并给出一行示例。示例里的 `ENUM` 和 `SET` 会打印 schema 文件里的成员名。两份镜像里表达式引用的列相同、生成列不同，也一样拒绝，包括只改了这一列的 `UPDATE`，以及一对 `INSERT`/`DELETE`。
### 无法核对的情况与执行守卫

表达式无法精确计算、且记下的值没有矛盾时，脚本省略该列。stderr 对这一列警告一次。脚本头有一行英文注释 `-- WARNING: generated column db.tbl.col not verified`，说明下面的守卫会检查目标。核对不了的情况只算无法核对：既不当成匹配，也不当成矛盾。已经证明的矛盾，包括两份镜像里引用的值相同而生成列不同，仍然退出 6，不打印 SQL。记下的值恰好等于能核对的表达式时，flashback 当时仍然分不开真实列和生成列。脚本里的守卫会在目标上拦住这种情况，包括客户端遇错继续：会话变成只读，后面的写入都会失败。目标上的生成列表达式和 schema 文件不同时，守卫仍会放过，值由目标重新计算。
### schema 文件里的库名解析

解析到的文件里若有 `CREATE`，就用它替换文件里的这张表。解析到的 `ALTER`（含被时间或 GTID 排除的语句）会更新之后事件使用的定义。选定范围内的 `ALTER` 仍然拒绝，因为 flashback 不撤销 DDL。普通的 `mysqldump --no-data db` 没有 `USE`。库名来自 `-- Host: ... Database:` 头、`--schema-file-db`，或这张表在 binlog 里只出现在一个库时的那个库。多份 `SHOW CREATE TABLE` 可以放在同一个文件里，中间没有 `;`，包括 `mysql --batch` 的输出。转储头和 `--schema-file-db` 不一致，或表名出现在多个库时，flashback 警告并且不用这份定义。

### 已知限制

即使字面量精确，这些限制仍然在：

- `ON DELETE CASCADE` 和 `ON UPDATE CASCADE` 改动的子表行不在 binlog 里，flashback 不会把它们改回去。
- 撤销执行时，表上的触发器会触发。
- 默认会检查解析到的 binlog 里同一个行键之后是否又被改过，发现冲突就以退出码 7（`conflict`）结束，不输出 SQL。解析范围之外的修改看不到。`--conflict guard` 让脚本跳过当前状态已不再等于记下后镜像的行，撤销 DELETE 时要求主键仍然不存在。
- 表过滤或 `--dml` 可能只撤销一个事务里的一部分行变更。这时 stderr 打出警告，stdout 仍是保留行的 SQL。时间、位点、GTID 选择丢掉的是整个事务，不警告。
- 先审阅并测试脚本。在主库的同一个会话里执行，并保持 `sql_log_bin=1`，副本才会在新 GTID 下跟上。不要在副本上执行。某条语句失败时，撤销会回滚，`mysql --force` 也一样。请用 `binlogviz flashback verify` 应用。

### 执行撤销脚本

先审阅并测试脚本，再在主库的同一个会话里用 `binlogviz flashback verify <file> | mysql --default-character-set=utf8mb4` 执行。文件本身不会提交。某条语句失败时，撤销会回滚，`mysql --force` 也一样，并打印 `binlogviz: undo rolled back, no rows changed`。不加 `--force` 时 mysql 退出码为 1。什么都没跳过时，成功是匹配 `^binlogviz: undo committed, [0-9]+ statements$` 的一行。有跳过时，成功是匹配 `^binlogviz: undo committed with skips, [0-9]+ applied, [0-9]+ skipped$` 的一行。标记由 CONCAT 拼出，字面量不在 SQL 里。`mysql --force -v` 会回显语句，对回显做普通 grep 不能当成提交。自动化用 `set -o pipefail` 和 `grep -E`。退出码 0 但没有匹配的那一行不算成功。N 是恰好改了一行的撤销语句数。带键的 `UPDATE` 或 `DELETE`，包括无主键的 `LIMIT 1`，必须恰好影响一行，否则撤销回滚。`--conflict guard` 把影响 1 行算作已应用，0 行算作跳过，其它行数算作回滚。只有至少改了一行且没有跳过时，才打印不带 skips 的成功标记。`BINARY(n)` 的值会补 0x00 到 n 字节；`VARBINARY`、`BLOB` 和 `CHAR` 不补。`COMMIT` 之后流被截断时，撤销已经提交，但没有这一行。执行需要在 `binlogviz.*` 上具备 `CREATE`、`CREATE ROUTINE` 和 `ALTER ROUTINE`，在撤销改动的表上具备 `SELECT, INSERT, UPDATE, DELETE`，以及支持 `DELIMITER` 的客户端（如 `mysql` 或 `mariadb`）。

- `--schema-file` 把真实列标成生成列时，若记下的值恰好等于 binlogviz 能核对的表达式，或者表达式无法核对且没有矛盾（`c` 一直被写成 `a + 1`、`UPPER(x)`，或 `first` 与 `last` 拼出来的名字），这一列仍会被省略，命令以退出码 0 结束（[#166](https://github.com/Fanduzi/BinlogVisualizer/issues/166)）。MySQL 8 的行元数据不标记生成列，flashback 当时分不开这种情况和正确的转储。脚本会在三条 `SET` 之后、第一个事务之前放一个守卫。目标上 `information_schema.COLUMNS.EXTRA` 不是 `STORED GENERATED` 或 `VIRTUAL GENERATED` 时，执行在任何事务之前失败。错误说明 schema 文件和目标对不上，错误行会列出每一个对不上的 `库.表.列`，不是只列出第一个。名单太长时给出个数和前几个列名。目标上这一列是 `GENERATED`、但表达式和 schema 文件不同时，守卫会放过：它只看 `EXTRA`，值由目标重新计算，还原结果仍然正确。`mysql --force`、在 mysql 提示符里 `source` 或粘贴、`mysqlsh --force`、`mysqlsh --interactive`，以及设成遇错继续的图形工具，都会在这条错误之后接着往下跑。守卫会先把这个会话改成只读，所以后面的每一条写入都报 `ERROR 1792`，行不会被改掉。断开连接。新会话不是只读的。改好 schema 文件后再执行脚本。加锁用的是 `SET SESSION TRANSACTION READ ONLY`，它不引用任何服务器变量，所以在 MySQL 5.6.5 及以上、MariaDB 10.0 及以上效果一样，包括没有 `transaction_read_only` 的 MariaDB 10.x–11.0。守卫先加锁，只有在同一个会话里检查确实跑过、每一列都匹配、而且服务器受支持时，才把会话改回可写。守卫的某一步失败时，例如服务器拒绝 `PREPARE`（`max_prepared_stmt_count` 用满或为 0），会话保持只读，之后每一条写入都报 `ERROR 1792`。后面的每个块都留在这同一个事务里。块开头的门会准备 `SET SESSION TRANSACTION READ ONLY`，除非 `@binlogviz_txn` 为 1 且会话持有这份脚本的令牌，那时它准备 `DO 0`，文件头里的解锁保持有效。这个门不会 `COMMIT`。守卫只有在同一个会话里检查确实跑过并且匹配时，才把 `@binlogviz_ok` 设成这个令牌；令牌由脚本自身的内容算出。每一条撤销语句也会检查令牌。条件是 `CASE WHEN @binlogviz_ok <=> '<令牌>' THEN 1 ELSE (SELECT @binlogviz_bad := 1 UNION ALL SELECT 1) END`。匹配时返回 1。不匹配是 `ERROR 1242`，并设置 `@binlogviz_bad`，`--force` 也清不掉这个标记。去掉文件头单独执行的事务块、在已经正确执行过一份脚本的会话里粘贴的另一份脚本的事务块、重连之后执行的事务块，都会变成只读，写入报 `ERROR 1792` 或 `ERROR 1242`。撤销是一个事务，所以执行到一半时重连，还没提交的语句全部回滚。没有按块续跑。对原来的文件跑 `binlogviz flashback verify`，把输出在新会话里执行（[#197](https://github.com/Fanduzi/BinlogVisualizer/issues/197)、[#318](https://github.com/Fanduzi/BinlogVisualizer/issues/318)）。撤销本身是一个 XA 事务（ADR 0014）。在这个 XA 事务里执行 `SET SESSION TRANSACTION READ ONLY` 不会失败，也不会把当前事务改成只读，它作用于下一个事务。XA 事务还开着的时候，`BEGIN`、`START TRANSACTION` 和 DDL 会报 ERROR 1399，不会把撤销提交掉。如果会话在执行脚本前已经是只读的，例如前一份脚本的守卫没通过，这份脚本会停在自己的守卫，提示 `binlogviz: this session is already read-only so the script cannot write. Disconnect and apply the script again in a new session`，而不是每条写入都只报一个 `ERROR 1792`（[#191](https://github.com/Fanduzi/BinlogVisualizer/issues/191)）。截取脚本执行时，务必带上文件头，并在新会话里执行。目标正确时，如果 `PREPARE` 失败，脚本停在 `ERROR 1461`，什么都不还原；调大 `max_prepared_stmt_count` 后重新执行。执行前就是只读的会话，执行后仍是只读。支持执行的服务器是 MySQL 5.7 及以上，守卫已在 MySQL 5.7.19、5.7.44、8.0 上实测。MariaDB 10.11 和 11.8 的 binlog 生成 MariaDB 执行方言，带有相同的只读会话守卫和 XA 原子回滚保护。脚本拿到对方的服务器家族上执行时，会在改动任何行之前返回 ERROR 1231。更老的服务器（MySQL 5.6、MariaDB 10.1）会停在 `binlogviz: target server is older than MySQL 5.7.0 or MariaDB 10.2 and is not supported for apply`，并且保持只读，所以 `mysql --force` 在那里也写不进去。MySQL 5.6.5 之前和 MariaDB 10.0 之前没有只读会话模式：遇错即停的客户端会停在守卫，但遇错继续的客户端不会被锁住。在同一个会话里关掉只读再继续，会把错误的行写进去。这能拦住环境不对的转储，以及表达式恰好等于记下的值的转储，也包括没有主键时把 `INSERT` 撤回去却删到另一行重复数据。记下的值与表达式矛盾时，包括只改了这个所谓生成列的 `UPDATE`，以退出码 6 拒绝，并且不打印 SQL。表里确实有生成列时，不传 `--schema-file` 解决不了问题：脚本仍会给这些列赋值，执行停在 `ERROR 3105`，撤销会回滚。
- 事故之后如果把普通列改成了生成列，原来的值写不回去。`ALTER` 之后的转储，在记下的值和这个新表达式矛盾时会被拒绝。事故当时的转储仍把这一列当成普通列去赋值，执行停在 `ERROR 3105`，因为目标上这一列已经是生成列。要还原其他列，从事故当时的脚本里把这一列从 `INSERT` 清单和 `SET` 清单中删掉。MySQL 会重新计算它。算出来的值和当初存下的值不一样时，这不是原来的值。不加修改、直接加 `--force` 执行，仍然不会提交前缀：ERROR 3105 会把 `@binlogviz_applied` 设成 0，结束过程回滚这个 XA 事务（ADR 0014）。
- 非严格会话写下的行，在严格会话里也能还原（[#180](https://github.com/Fanduzi/BinlogVisualizer/issues/180)）。flashback 离线就能看出这些值，只给那一条语句包一层保存再恢复的 `@@SESSION.sql_mode`，只去掉会拒绝这个存下的值的那几个标志，外加 `TRADITIONAL`：`DATE`、`DATETIME`、`TIMESTAMP` 的月或日为零（`'0000-00-00'`、`'2026-00-15'`）时去掉 `NO_ZERO_DATE` 和 `NO_ZERO_IN_DATE`；脚本略去的生成列记下的值是 `NULL` 时去掉 `ERROR_FOR_DIVISION_BY_ZERO`，这样 `b` 为 0 时 `a/b`、`DIV`、`%` 重新算出来还是 `NULL`。这些语句仍是严格模式，其他放不进目标列的值照样报错。其他只有非严格会话才接受的值（被截断的字符串、超范围的数）不会出现在 binlog 里，因为服务器存的是截断后的值。脚本不知道的生成列仍会被赋值，执行停在 `ERROR 3105`，见上文。
- 守卫报错那一行里，列名中的 `|` 显示为 `/`，所以 `a|b` 和 `a/b` 在那里看起来一样（[#208](https://github.com/Fanduzi/BinlogVisualizer/issues/208)）。守卫在 stdout 上的 `SELECT` 和 SQL 里仍是真实列名。
- 某一列在解析到的 binlog 里先被加上（`ADD COLUMN`），之后又在其中被修改或改名（`MODIFY`、`CHANGE`、`RENAME COLUMN`）时，正确的事故当时转储仍会失败：flashback 退出 6，报 `reordered (schema file ...; binlog ...)`，同一列出现两次（`c, c`）。会安全失败，不打印 SQL。只解析包含事故的那个 binlog，或者用在 `ADD` 之后、后一次 `ALTER` 之前导出的转储。
- 在拼接的多份转储里，`--schema-file-db` 与好几个 `Database:` 头冲突时，警告 `--schema-file 的 Database 头是 …，--schema-file-db 是 …` 只写出最后一个冲突的头。结尾的「未带库名的表没有使用」也不准确：转储头与 `--schema-file-db` 一致的那一段里的表会被使用。请逐个检查文件里的 `Database:` 头。
- [#215](https://github.com/Fanduzi/BinlogVisualizer/issues/215)：binlog 里的表名全是小写、而 `--schema-file` 里只有大小写不同的同名表时，flashback 采用文件里的这张表（[#187](https://github.com/Fanduzi/BinlogVisualizer/issues/187)）。这是假定产生 binlog 的库 `lower_case_table_names=1` 或 `2`。在 `lower_case_table_names=0` 的库上，`t` 和 `T` 可以是两张表，只含 `T` 的转储会被用在 `t` 上：守卫在任何写入之前停止执行，或者 flashback 退出 6；同样的情况 v0.23.27 在没有表定义的情况下能还原。折叠后的表被拒绝时，错误先写 binlog 表名和文件表名（`p187x.mixt (schema file table P187X.MixT, letter case differs): ...`），再说明原因。两者都会安全失败。请用表名与 binlog 完全一致的转储，或用 `--include-table`、`--exclude-table` 把这张表排除。

### 执行失败之后

发布的脚本不会提交撤销。撤销是一个 XA 事务。`mysql < flashback.sql` 以 `@binlogviz_want = 0` 调用结束过程，也就是 `XA END` 和 `XA ROLLBACK`，然后停在结尾。`--force` 会跳过结尾的报错，但仍然不会提交：结束过程已经把 XA 事务回滚了。某条语句失败，包括缺表（ERROR 1146）或缺列（ERROR 1054），会把 `@binlogviz_applied` 设成 0，所以即使 `verify` 允许提交，结束过程也会回滚。截断的文件让 XA 事务停在 `ACTIVE`。同一个会话里后面的 `BEGIN`、`START TRANSACTION`、DDL 或第二份脚本会报 ERROR 1399，不会把这个前缀提交。断开连接会回滚 `ACTIVE` 或 `IDLE` 的 XA 事务。改过的值、删掉的语句、重排的语句、结尾之后追加的 SQL，`binlogviz flashback verify` 都会拒绝（退出码 6，`details.reason` 为 `truncated`、`missing_trailer`、`digest_mismatch`、`appended` 或 `not_flashback`），直接交给 `mysql` 也不会提交。

应用方式：

```bash
binlogviz flashback verify flashback.sql | mysql --default-character-set=utf8mb4
```

在 `binlogviz.*` 上需要 `CREATE`、`CREATE ROUTINE` 和 `ALTER ROUTINE`，在撤销改动的表上需要 `SELECT, INSERT, UPDATE, DELETE`：

```sql
GRANT CREATE, CREATE ROUTINE, ALTER ROUTINE ON `binlogviz`.* TO 'account'@'host';
GRANT SELECT, INSERT, UPDATE, DELETE ON `schema`.* TO 'account'@'host';
```

这个库上的 `CREATE` 覆盖 `CREATE DATABASE IF NOT EXISTS binlogviz`，库还不存在时也一样。没有 `ALTER ROUTINE` 时，`DROP PROCEDURE IF EXISTS` 会报 ERROR 1370，过程还不存在也一样。`CALL` 需要 `EXECUTE`。MySQL 5.7 和 8.0 上 `automatic_sp_privileges` 默认为 1，创建者会在新过程上得到它。设为 0 时，还要授予 `binlogviz.*` 上的 `EXECUTE`。脚本不执行 `XA RECOVER`，所以不需要 `XA_RECOVER_ADMIN`，这些 XA 语句也不需要 `SUPER`。开着 binlog 时 `CREATE PROCEDURE` 不需要 `SUPER` 或 `log_bin_trust_function_creators`。撤销语句本身需要对目标表的 `SELECT, INSERT, UPDATE, DELETE`。`UPDATE` 和 `DELETE ... WHERE` 需要 `SELECT`（没有时是 ERROR 1143）。使用实现 `DELIMITER` 的客户端。MariaDB 上可用 `mariadb` 客户端执行同一套管道。

`verify` 把结束过程命名为 `binlogviz.binlogviz_fb_end_<token>_<nonce>`，这次执行专用。过程不能删除自己（ERROR 1357）。收尾返回之后，下一条客户端语句删掉这个过程，提交和回滚都一样。XA id 仍是 `<token>`。`CREATE PROCEDURE` 之后、收尾 `CALL` 之前如果被杀掉或断开，会留下这一次的过程。第一次 `CALL` 进不了过程体时也一样（`automatic_sp_privileges=0` 且没有 `EXECUTE`），除非客户端用了 `--force`。MySQL 8.0 上，定义者带有 `SYSTEM_USER` 的过程，没有该权限的账号 `DROP PROCEDURE` 会报 ERROR 1227。MySQL 5.7 没有 `SYSTEM_USER` 权限。这些残留不会挡住下一次执行。`DROP DATABASE IF EXISTS binlogviz` 需要 `binlogviz.*` 上的 `DROP`，不需要 `SYSTEM_USER`，也不需要 `ALTER ROUTINE`：

```sql
DROP DATABASE IF EXISTS binlogviz;
```

下一次执行会重新创建这个库。里面只有这些辅助对象。

失败的一次应用没有提交事务表上的前缀。在新会话里对原来的文件再执行上面的命令。不要把文件切成块。verify 会拒绝缺了片段或结尾的文件。没有按块续跑。

拷贝到 shell 重定向的中途失败可能留下前缀；这个前缀没有提交结尾，后面的 `BEGIN` 或 DDL 也不会把它提交。生成失败（退出码 8，或溢出、内存上限的退出码 10）不会写出脚本字节。

撤销会一直持有锁，直到结束，并且可能超过 `max_binlog_cache_size`。结束过程不会 `XA PREPARE`。失败的结束不会留下一份已准备、可供其他会话提交的事务。

下面这些没有保证。重新计算了载荷和结尾十六进制的修改是一份新脚本，verify 会接受。只改守卫头或 `XA START`、不改摘要载荷的手工修改，MySQL 里的摘要链看不见；verify 会拒绝，直接 `mysql < file` 仍然不会提交。按文件里印出的 id 手工粘贴 `XA END '<token>'` 和 `XA COMMIT '<token>' ONE PHASE` 会提交还开着的撤销。在 XA 事务里粘贴普通 `COMMIT` 是 ERROR 1399，不会提交。非事务表（MyISAM）在语句执行时就把行改掉了，`XA ROLLBACK` 撤不回去。不要对非事务表做 flashback。两份哈希出同一个令牌的脚本同时执行会共用一个 XA id：后一次 `XA START` 失败，加了 `--force` 时那个会话会被设成只读。完整的表在 ADR 0014。

以下情况无法精确生成撤销 SQL，flashback 会以退出码 6（`refused`）结束，stdout 没有 SQL。默认错误格式会打印一行 `Error:`，说明原因，并在适用时点名表。

- 没有列名
- 前镜像或后镜像不完整（`binlog_row_image` 为 `MINIMAL` 或 `NOBLOB`）
- 某一列无法精确写成字面量（`FLOAT`、`DOUBLE`、`GEOMETRY`、`VECTOR`、不完整的 JSON、无法精确表示的 JSON、`utf8mb4` 列里的非法 UTF-8、未知校对，或缺少有无符号、字符集、ENUM/SET 成员）。`BIT` 是列宽的 `b'...'` 字面量。MySQL 无法转回的 `FLOAT` 或 `DOUBLE` 在 `--show-rows` 里写成 `<FLOAT>` 或 `<DOUBLE>`，而不是一个错误的数。
- binlog 或 `--schema-file` 里出现过 `CREATE` 或 `ALTER`，但语句读不出来
- `--schema-file` 和某个选中事件的 binlog 列不一致
- 选定范围内有 DDL（不生成反向 DDL）。使用 `--include-table`、`--exclude-table`、`--include-schema` 或 `--exclude-schema` 时，范围内的 DDL 只要点名的任何一张表（不论作为源还是目标）可能是被选中的表，仍然拒绝：`RENAME TABLE` 列表里的每一对、多表 `DROP TABLE` 的每个表名、`ALTER TABLE ... RENAME TO`、`REFERENCES` 和 `CREATE TABLE ... LIKE`；不带库名的表按会话的默认库解析，大小写不敏感。`CREATE`、`ALTER` 或 `DROP DATABASE` 在被选中的表可能位于该库时拒绝。读不完整的语句（视图、触发器、存储过程、`EXCHANGE PARTITION`、`CREATE TABLE ... SELECT`、可执行注释 `/*! */`，或被截断的语句文本）同样拒绝，报错会说明原因。只点名被过滤掉的表的 DDL 放行。账号和权限语句（`GRANT`、`REVOKE`、`CREATE USER`、`SET PASSWORD`）不改任何表，在表或库过滤下放行（ADR 0015）。
- 使用了 `--sql-context off`，因为脚本就是行值

什么都没选中时，退出码 2 和 `Error:` 与 `analyze` 相同（`schema/table filter matched no events`、`dml filter matched no events` 或 `window matched 0 events`），stdout 为空。没有表或库过滤时，选定范围内的账号 DDL 按 DDL 拒绝。flashback 从不抄写语句文本，所以两种情况下密钥都不会进入脚本。单元格的值不打码。不使用 flashback 时，analyze 的文本、Markdown、JSON 和 HTML 不变。

## 输出与契约边界

BinlogViz 有意把输出通道分离：

- 最终报告写到 `stdout`
- 进度、解析出的文件列表、finalize 状态以及命令错误写到 `stderr`

这个契约便于 shell 重定向和自动化，但也意味着运维人员不应把 `stderr` 内容误当成报告载荷的一部分。如果你只重定向 `stdout`，得到的是报告；如果你也想保留运行状态日志，就要单独捕获 `stderr`。

## 产品焦点

BinlogViz 聚焦于负载分析，而不是完整的数据库运维控制面。

它被设计来回答的问题包括：

- 哪些表最热
- 哪些事务最大
- 什么时候出现活动尖峰
- 整体写入负载长什么样

它并不定位为：

- MySQL 复制管理器
- 实时 binlog tailing 服务
- statement replay 引擎（flashback 只为选定范围生成反向行 DML，不重放原始语句）
- 完整历史数据重建工具
- 通用 SQL 可观测性平台

## 明确的非目标

为了保持产品聚焦，以下内容是当前文档范围内的明确非目标：

- 管理或修改 MySQL 服务器状态，包括在远程读取时向服务器写入
- 充当复制管理器，推进或修复复制位点
- 作为持续 tail binlog 或向远程采集器转发 binlog 流的守护进程
- 在报告中无限制保存原始 SQL 文本
- 将进度输出并入机器可读报告流
- 替代更深入的复制、取证或可观测性系统

当你需要的是本地文件、stdin 管道或只读在线服务器转储中 ROW binlog 工作负载的快速运维总结，或撤销一组选定行变更的 SQL 时，使用 BinlogViz。若你需要托管的复制、持续采集、重放原始语句，或更广泛的数据库运维平台，则应该选择其他工具。
