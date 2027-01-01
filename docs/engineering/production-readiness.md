# BinlogViz 生产级验收清单

基线已从 `e09ac79`（v0.46.0）刷新至当前开发主干（v0.48.1 之后、v0.49.0 纯 Go 与 GA 契约收口阶段，2027-01-02）。

状态口径：
- **MET**：有自动检查，今天每个 PR 或每次 push main 都在 CI 里跑并且通过。
- **PARTIAL**：只覆盖一部分，或只在 CI 之外（QA 本地）跑。
- **NOT MET**：没有可重跑的自动检查，或者已知缺陷还开着。

`ci.yml` 在每个 PR 和 push main 时运行这些任务：

- `verify` 在 `CGO_ENABLED=0` 下运行 `go test -count=1 ./...`、`goreleaser check`，以纯 Go 静态方式（`CGO_ENABLED=0 -buildvcs=false -trimpath` 加 commit ldflags）构建并用 `readelf -d` 确认无动态库依赖，打包后用 `release_smoke.sh` 核对包报告的 commit。
- `darwin verify` 在 macOS 上以 `CGO_ENABLED=0` 运行 `go test -count=1 ./...`。
- `vet and race` 运行 `go vet ./...` 和 `go test -race -count=1 -timeout 40m ./...`。
- `landing overflow` 用 Playwright 检查落地页在 320、768、1280 px 视口下的横向溢出。
- `release-prep self-test` 验证发布准备检查能区分完整和不完整的发布。
- `container smoke` 以 `CGO_ENABLED=0` 构建非 root `gcr.io/distroless/static-debian12:nonroot` 容器镜像，并用 `scripts/container_smoke.sh` 在 `--read-only` 下验证 stdin（`--tmpfs /tmp`）、`--tz`、`--detail-store none` 以及已移除 `--detail-store duckdb` 的退出码 3 拒绝。
- `MySQL 5.7 compatibility` 在固定的 `mysql:5.7.44`（按 sha256 digest 锁定）上检查旧版 SQL mode 与 MINIMAL 元数据兼容性。
- `flashback e2e` 在固定的 `mysql:8.0.46` 服务容器上验证撤销、重放、远程 TCP/Unix socket（`--socket` 与 `--defaults-file`）读取、拆分输出、`--where` 和 `internal/guard` 的 `OnServer` 测试。
- `flashback e2e (MySQL 8.4)` 在固定的 `mysql:8.4.13` 上运行端到端测试和 guard SQL 测试，并验证严格远程 TLS（`verify_ca`、`verify_identity`）及 mTLS（含 `--defaults-file`）。
- `flashback e2e (MySQL 9)` 在固定的 `mysql:9.7.4` 上运行端到端测试和 guard SQL 测试。
- `MariaDB flashback e2e` 在固定的 `mariadb:10.11.20` 和 `mariadb:11.8.10` 上验证撤销脚本和真实服务器的远程 binlog 转储，含 `--start-gtid`。
- `flashback difftest` 在 `mysql:8.0.46`、`mysql:8.4.13` 和 `mariadb:11.8.10` 上对照服务器串行（`-p 1`）验证表达式、`--where` 谓词和 flashback。

另有两个独立夜间工作流：`difftest-nightly.yml` 每日在 `mysql:8.0.46`、`mysql:8.4.13`、`mariadb:11.8.10` 上跑扩展差分语料；`fuzz-nightly.yml` 每日跑全部 7 个 Go fuzz target（由 `TestFuzzNightlyWorkflowCoversEveryFuzzTarget` 锁住覆盖）。`lint.yml` 在每个 PR 和 push main 上运行 `make lint`、`make codehealth` 和 `make codehealth-regen`（当前生产文件与测试文件超限基线均为 `{}`）。

需要真实数据库的测试由对应任务启用。实测任务会检查 SKIP 和所需的 PASS，防止测试被静默跳过。

## A. 分析正确性

| # | 要求 | 验证 | 状态 | 阻塞 |
|---|---|---|---|---|
| A1 | analyze 在固定语料上的统计和报告输出稳定；遇到 STATEMENT/MIXED 格式时报警，无 ROW 镜像时以非 0 退出 | `golden_test.go`、`analyze_corpus_rich_test.go`、`TestStatementBinlogIsUnsupported`、`TestAnalyzeMixedBinlogWarnsAndRecordsIgnoredQueryDML`，用 `internal/binlog/testdata` 下的 MySQL 8.0.46 夹具（都小于 10KB） | MET | 注意：QA 用的 37 个真实 binlog（含 105MB 的 rt325）只在 QA 机器上，不在仓库也不在 CI |
| A2 | 解析结果和独立实现（mysqlbinlog）交叉校验 | `dml_rows_test.go`、`replica_apply_test.go`、`drop_table_gtid_test.go`，对照仓库里提交的 `.mysqlbinlog.txt` 解码 | MET | — |
| A3 | text、Markdown、JSON、HTML 选出的「重点事务」是同一批 | `TestAnalyzeFormatsShareKeyTransactions`（`go test ./...`，verify）比较四种格式的**有序**事务序列（顺序不同也算失败），并检查 HTML 证据不越出这一批。夹具是 `internal/binlog/testdata` 里的 `mysql-8.0.46-busiest-minute.binlog`、`mysql-8.0.46-committed-duration.binlog`、`mysql-8.0.46-dml-full.binlog`，另加一例 `busiest-minute --start-position 384 --top-transactions 0`：txn-1 被窗口截成 `partial_start`，排在完整事务之后，测试要求列表里确有不完整证据的事务。变异检查：某一格式倒序、丢掉不完整事务、只列冠军、截断、多列、丢首行，都会让测试失败 | MET | — |

## B. Flashback 安全（绝不写错数据）

| # | 要求 | 验证 | 状态 | 阻塞 |
|---|---|---|---|---|
| B1 | 选中的行在之后被改过时，默认拒绝（exit 7，不输出 SQL）；`--conflict guard` 只回滚 after image 能对上的行 | `TestFlashbackConflictExitCode`（`go test ./...`）和 `flashback e2e` 的 `TestFlashbackRoundTripMySQL80`（含主键复用）、`…GuardSkipMarker`、`…NoPKGuardRerun` | MET | — |
| B2 | 无法精确还原的列类型、镜像不全、DDL、schema 对不上时，exit 6 拒绝，一行 SQL 都不输出 | `TestFlashbackRefusesIncompleteMetadataImageAndDDL`、`TestFlashbackRefusalJSONReasons`、`TestFlashbackSchemaFileRefusesMismatch`、`TestNumericDecodeMySQL80` | MET | — |
| B3 | 回滚往返后数据和原状态逐行一致；任何一条默认模式下按主键回滚的语句影响的不是恰好 1 行，整笔回滚，不留部分提交 | `TestFlashbackRoundTripMySQL80`、`…Integrity`、`…PartialCommit`、`…PadCharModes`、`…BinaryPad`、`…PreXAGrantForce`（flashback e2e，8.0） | MET | — |
| B4 | 被改过的脚本、旧格式的脚本，`flashback verify` 一律拒绝 | `TestVerifyRefusesTamperedScripts`、`TestVerify*IsOldFormat`、`TestWriteDigestsTheExecutedString` | MET | — |
| B5 | apply 因语句失败而回滚时清理收尾过程并报告失败；guard SQL 在真实服务器上行为正确 | `TestFlashbackFailedApplyDropsAndSignals`（flashback e2e 的 `-run` 里，并要求 `--- PASS`）；`TestGuardMessageOnServer`、`TestGuardMatchOnServer`、`TestGuardMessageCutSweepOnServer`（flashback e2e 的「Guard SQL on MySQL 8.0」一步，`BINLOGVIZ_GUARD_MYSQL` 指向同一台 MySQL 8.0，有 SKIP 或缺 PASS 就失败） | MET | — |

## C. MySQL 版本矩阵

| # | 要求 | 验证 | 状态 | 阻塞 |
|---|---|---|---|---|
| C1 | MySQL 8.0 上 analyze、flashback 和 redo 端到端正确（镜像版本固定） | `flashback e2e` job 使用固定的 `mysql:8.0.46` Docker 服务容器（不再依赖 runner 预装版本），核对 `8.0.*` + ROW/GTID/FULL/CRC32，并通过挂载的 Unix 域套接字（`BINLOGVIZ_E2E_SOCKET`）保持 `--socket` 与 `--defaults-file socket=` 实测。由 `TestMySQL80FlashbackE2EJobIsPinnedAndCannotBeSilenced`、`TestReleaseWaitsForFlashbackE2E`、`TestFlashbackE2EJobCannotBeSilenced` 锁住 | MET | — |
| C2 | MySQL 5.7：analyze 正确，flashback 需要完整行镜像和 `--schema-file`，缺少列名时退出 6 | `TestVersionMatrixAnalyzeMatchesDecode`、`TestVersionMatrixFlashbackBoundary`（`go test ./...`）。夹具 `mysql-5.7.44-wide-full`、`wide-minimal`、`ddl`，对照提交的 `mysqlbinlog -vv` 解码。行和 DDL 与解码一致；列名是位置序号，文本报告写提交时间戳不可用。flashback 在缺少列名时以退出码 6 拒绝，stdout 为空。`TestFlashbackMySQL57DeprecatedMode` 在 `MySQL 5.7 compatibility` 上验证弃用的 SQL mode 触发 3090 警告时，脚本仍能提交并打印提交标记 | MET | — |
| C3 | MySQL 8.4 LTS（以及 9.x）支持或明确拒绝 | 同上，夹具 `mysql-8.4.11`、`mysql-9.7.2` 的 wide-full、wide-minimal、ddl。FULL 镜像加 `--schema-file` 生成脚本：前镜像（无符号、DECIMAL、DATETIME(6)、TIMESTAMP(6)、TEXT、BLOB、JSON、ENUM、SET）在 SQL 里，后镜像不在，生成列不写入。MINIMAL 镜像和范围内的 DDL 以退出码 6 拒绝，不产出 SQL。`flashback e2e (MySQL 8.4)` 和 `flashback e2e (MySQL 9)` 分别在固定的 `mysql:8.4.13` 和 `mysql:9.7.4` 上运行端到端测试和 3 项 guard SQL 测试。8.4 job 另有 `TestRemoteTLSMutualAuthMySQL84` 检查严格 TLS 和 mTLS。MySQL 9 job 核对 ROW/GTID/FULL/CRC32，任何 SKIP 或缺少所需的 PASS 都会失败。生成列校验按 binlog 的源版本处理 MySQL 9.3 起的 DECIMAL 舍入，并拒绝不匹配的定义 | MET | — |
| C4 | MariaDB：analyze 正确；flashback 的支持边界写清楚并且有测试 | 同上，夹具 `mariadb-10.11.19`、`mariadb-11.8.9`，对照提交的 `mariadb-binlog -vv` 解码。analyze 一致，文本报告写提交时间戳不可用。10.11 的 FULL 镜像加 schema 文件（JSON 列在 binlog 里是 longtext）生成脚本。MINIMAL 和 DDL 拒绝。11.8 即使 `binlog_row_image=FULL` 也不把生成列写入行镜像，整文件以退出码 6 拒绝；`--include-table shop.heap` 只撤销没有生成列的表。MariaDB binlog 生成 MariaDB 执行方言（ADR 0034）：收尾过程用普通 `GET DIAGNOSTICS`，每段后是一行 `@@error_count` 检查，ADR 0014 的全部保证在 MariaDB 上成立（干净往返、`--conflict guard` 跳过、语句失败与 `--force` 回滚、`XA START` 前失败仍不提交、截断文件后跟 `BEGIN`/DDL 是 ERROR 1399、生成列 guard 以 1231 停下并留下只读会话），对向脚本在两个家族之间都以 ERROR 1231 停下、不改数据。`TestMariaDBCleanRoundTrip`、`TestMariaDBPublishedScriptDoesNotCommit`、`TestMariaDBStatementFailureRollsBack`、`TestMariaDBPreXAFailureStaysPoisoned`、`TestMariaDBTruncatedFileStopsImplicitly`、`TestMariaDBCrossFlavorStop`、`TestMariaDBGuardMismatchIsReadOnly` 和 `TestMariaDBRemoteDump` 在 CI 的 `flashback-e2e-mariadb` 里对 `mariadb:10.11.20` 和 `mariadb:11.8.10` 各跑一遍，不允许跳过（`TestReleaseMariaDBCIJobCannotBeSilenced` 锁住该 job）；已在 10.11.20 / 11.8.10 上实测 | MET | — |

## D. Agent 使用契约

| # | 要求 | 验证 | 状态 | 阻塞 |
|---|---|---|---|---|
| D1 | 每个 JSON 输出都带必需的版本键（默认 `schema_version`，`analyze --format json` 与保存的快照为 `report_version`，`flashback --plan` 与 `redo --plan` 为 `plan_version`），遇到不认识的版本就拒绝 | `TestEveryJSONOutputIsVersioned`、`internal/jsonout` 单测、`TestWorkflowRefusesUnknownArtifactSchemaVersion`；`flashback` 与 `redo` 已从实验态毕业进入 GA（无 `[experimental]` stderr/help 噪声，`flashback --plan` 升至 `plan_version` 3 移除 `experimental` 字段，`redo --plan` 为 `plan_version` 1）；v1.x 稳定性与演化契约写明在根目录 `COMPATIBILITY.md` | MET | — |
| D2 | 退出码按种类结构化，没有不带类型的错误 | `TestExitTaxonomy277`、`TestNoUntypedErrors`、`exit_kinds*_test.go`；`docs/reference/exit-codes.md` | MET | — |
| D3 | 每个子命令的 `--help` 都能自解释，并带 Example | `TestEveryCommandHasExample` 走命令树（不写死名单），缺 Example、Example 里没有该命令的可执行行，或 `--help` 没印出来，就失败。`TestCommandExamplesRun` 在仓库夹具上执行每条 Example | MET | — |
| D4 | 没有交互提示；默认安全；有 dry-run | `TestCommandsDoNotPrompt`：每个命令在非 TTY、stdin 阻塞时限时返回，输出里没有确认提示；用法里把 `-` 写成 stdin 时，stdin 已关闭则立刻报没有数据，不提问。`TestNoInteractivePromptAPI` 禁止提示库、`fmt.Scan` 和 `ReadPassword`（读 stdin 只允许 `analyze_stdin.go`）。`TestFlashbackPlanRefusalPrintsReasons`、`TestRedoPlanRefusalPrintsSchemaValidPlan`、`TestRedoPlanStatementFormatRefusalMatchesSchema`：exit 6/7/9 时 `flashback --plan` 与 `redo --plan` 的 stdout 仍是带 `plan_version` 且通过 Draft 2020-12 校验的 JSON，里面有 `would_refuse` 和 `refusal`；`--error-format json` 的 stderr 为纯单行 JSON 错误对象（无实验警告噪声）。`install.sh --dry-run`；`workflow clean` 默认只预览 | MET | — |
| D5 | 有机器可读的输出 schema（JSON Schema 或 describe 命令），显示时区可选（`--tz`） | `TestJSONOutputMatchesSchema` 用 `schemaOutputs()`（共 14 份 Draft 2020-12 schema，含 `flashback-plan` v3 与新增 `redo-plan` v1，与 `TestEveryJSONOutputIsVersioned` 同一份名单）跑每条 JSON 命令，拿成功时的 stdout 对 `docs/schema/<name>.json` 做校验；名单里多一个名字、少一个 runner 或少一个文件就失败。`TestJSONFailureOutputMatchesSchema` 用同一份名单跑每条命令的一次失败：失败时写到 stdout 的 JSON 文档必须通过该命令的 schema（`workflow describe` 与 `workflow validate` 打印 `{schema_version, valid:false, error}`；describe 的 schema 是成功形状与这个失败形状的 `oneOf`，成功文档仍要求 `output_dir`、`snapshot_save`、`workflow_name`）。失败时 stdout 为空的命令，用例要求 stdout 为空。名单里少一条失败用例就失败。`TestPublishedSchemaMatchesGenerator` 要求文件、生成器和 `binlogviz schema <name>` 的字节一致。`TestSchemaRejectsDroppedProperty` 从 analyze schema 删掉 `summary` 后真实输出必须校验失败。`TestSchemaRejectsUnknownField` 给输出加一个 schema 里没有的字段必须失败。`TestDisplayTimezone` 用 `Asia/Kolkata`（+05:30）、`America/New_York`（夏令时）和 `Etc/UTC` 跑 analyze 的 JSON/文本/Markdown/HTML，时刻不变、偏移正确，并检查 snapshot list/show、workflow describe、compare/trend HTML；非法或空的 `--tz` 退出码 3、kind `usage`。`TestDefaultOutputByteIdentical` 在不传 `--tz` 时比较 `TZ=UTC` 与 `TZ=America/New_York` 的 analyze JSON/文本/Markdown，必须逐字节相同且仍是 `Z` / ` UTC`。`TestStartEndTimezone` 证明不带 `--tz` 时 `YYYY-MM-DD HH:MM:SS` 仍按机器本地时区；设置了 `--tz` 时无时区的值按 `--tz` 解释，包括 `--tz UTC`（与 `Etc/UTC` 同一时刻）；`±HH:MM` 和结尾 ` UTC` 是该时刻。`TestZonelessWindowAcrossHosts` 在 Atlantic/Azores、Asia/Shanghai、America/New_York 上核对 analyze 快照窗口和 flashback undo。`TestDSTGapAndOverlapRefused` 与 `TestInvalidUTCOffsetRefused` 要求空档、重叠和非法偏移退出码 3。`TestSnapshotSaveStoresUTC` 要求 `snapshot save` 把 `+14:00` 报告写成 UTC 并能 compare、trend。`TestSnapshotListWindowFollowsTimezone` 核对 list 的 window start。`TestCompareHTMLMinuteFollowsTimezone` 核对 compare HTML 的 Minute 单元格。`TestDraft202012Schemas` 用外部 Draft 2020-12 校验器检查 `docs/schema`。`TestSnapshotFileStaysUTC` 证明快照文件始终是 UTC。都在 `go test ./...`（verify）里跑 | MET | — |

## E. 大输入与资源上界

| # | 要求 | 验证 | 状态 | 阻塞 |
|---|---|---|---|---|
| E1 | analyze、flashback、verify 的内存有上界，大输入走 spill，不会整份读进内存 | analyze：`TestAnalyzeRetainedHeap`（先跑 2000 个事务预热，再分别用 2.5 万和 10 万个事务的合成 MySQL 8.0 副本 binlog 走完整 analyze 流程，每 2000 个事件和 Finalize 前后在 analyze 的 goroutine 上 GC 后测 live heap；10 万比 2.5 万多出的峰值堆必须小于 256KiB，实测约 -5KB 到 67KB，每个事务不到 1 字节）。#364 把这三处按事务增长的状态改成常数大小，输出和 v0.34.0 逐字节相同：按表、按分钟的事务 key 集合换成「计数 + 上一个 key」（事务 key 按 binlog 顺序单调分配，同一事务的行事件是连续的）；热点行 map 每淘汰 `limit` 次重建一次，清掉 Go map 删除留下的墓碑；apply-delay 的精确 P95（nearest-rank）在内存里最多留 8192 个值，超过后写到已 unlink 的临时文件，再用 4 趟 16 位基数选择取第 k 小（每个事务约 8 字节临时盘，5000 万个事务约 400MB；建不了临时文件时退回内存）。(表, 分钟) 系列（每张表的活动点和每分钟的 table_rows）以前约每个点 220 字节，500 张表 × 7 天约 1GB（#389）。超过 8192 个点后写到已 unlink 的临时文件 `binlogviz-activity-*`（每个点 68 字节）。分析过程只把满了的 320KiB 缓冲区写成按 (分钟, 表) 排序的 run，不清回磁盘上的旧分钟。同一层满 8 个 run 就归并成下一层的一个 run，只读这一层，不把已经归并过的大 run 再读一遍。结束时把剩下的各层做一次 k 路归并。解析期间不读这个文件。这些倍数不是运行时强制的：测试在每次 flush 和每次归并的钩子上钉住高水位 ≤ 点数 × 68 的 16 倍、截断后 ≤ 2 倍，读写字节 ≤ 8 · 文件 · (1 + log8(点数 / 缓冲单元格))。320KiB 是缓冲区，用来给 WideActivityHeap 的 2MiB 缺口两侧各留约 1MiB，不是为了把热分钟留在内存里再读回来。spill 所在文件系统剩余空间不足以再留 32MiB 时不再扩大文件，其余留在内存；statfs 本身失败则允许写入，避免占满 TMPDIR 拖垮 flashback SQL 等临时文件。报告按一分钟或一张正在展示的表读回。JSON 在第一个 stdout 字节之前读完 spill，再走内联的同一条编码路径；分析收尾或渲染时读失败则 stdout 为空，退出码 11，kind 为 spill，不是 error 或 output（ADR 0017 第 8 条、ADR 0019），字节与内联时相同。SIGTERM 的截断窗口是这次编码，与 main 相同。8192 个点以内在 Finalize 复制回分钟和表，小报告走原来的编码路径。建不了临时文件或写失败时退回内存（ADR 0019）。`TestWideActivityHeap` 用同样 24000 个事务比较每分钟 4 张表和每分钟 60 张表，多出的 live heap 必须 ≤ 2MiB：未 spill 时 analyze 多 7421024 字节、flashback 多 5410568 字节，spill 之后 run 40442527076 的 `wide-heap` 行（spill 代码与 69a03e2 相同）analyze 多 1019240 字节、flashback 多 651848 字节，距 2MiB 上限分别还剩 1077912 和 1445304 字节。仍随输入增长、但不随事务数增长的：时间跨度（分钟桶，约 1–2KB/分钟）和 spill 后的每分钟索引、不同的表/线程/语句模式数；告警（大事务、不完整事务）按告警数增长，因为文本报告要逐条列出。flashback generate：`TestFlashbackSpillLimitOnFixture`、`TestGeneratedReviewRSS`；verify：`TestFlashbackVerifyMemoryCeiling`、`TestVerifyDoesNotBufferTheScript`。都在 CI `verify` 的 `go test ./...` 里跑；`TestGeneratedReviewRSS`、`TestVerifyDoesNotBufferTheScript` 在 -race 下用 `t.Skip` 跳过并写明原因，`TestEveryMemoryTestRunsInCIVerify` 保证 `verify` 一直是非 -race 的 `go test ./...`，这些测试都在而且没有 race 构建标签。GTID 过滤：`TestAnalyzeGTIDFilterRetainedHeap`（同样的测法：`--include-gtids` 选同样 2000 个事务时 10 万比 2.5 万个事务；一个 30 万个 UPDATE_ROWS 事件的大事务比 7.5 万个，分别在 include 和 include+exclude 下；多出的峰值堆都必须小于 256KiB，实测不到 12KB）。#376 之前 GTID 过滤会把当前事务的每个事件缓存到事务结束（每个事件约 4.3KB），30 万事件的事务会 OOM、exit 2；现在 include/exclude 在事务开头的 GTID 事件就能定下来，事件直接流过，每个事务只留常数大小的状态，输出不变（`docs/engineering/gtid-filter-streaming.md`）。匹配证据：`TestAnalyzeMatchedGTIDSetHeap`（合成 MySQL 8.0 binlog，26.2 万比 104.9 万个事务，带行事件的事务固定 256 个；分别用 `--exclude-gtids` 单个 GTID，和 `--include-gtids` 全覆盖加排除 3 个 GTID；匹配数涨 4 倍、区间数不变，多出的峰值堆必须小于 256KiB，实测 13–20KB，GOMAXPROCS=1 和 8 都通过）。#379 之前 `selection.matched_gtids` 逐个保存匹配到的 GTID，同一测试里每个匹配约 117 字节、多出约 92MB，QA 在 300 万事务的 binlog 上 `--exclude-gtids` 单个 GTID 会 OOM、exit 2；现在改成 `selection.matched_gtid_set`（按 UUID 合并的区间，如 `uuid:1-4:6-3000000`）加 `matched_transactions` 计数，`report_version` 升到 4，内存随区间数而不是匹配数增长；区间超过 10 万个时 exit 10，`details.reason` 为 `matched_gtid_intervals`（`TestAnalyzeMatchedGTIDIntervalCeilingExitsTen`）。这些测试与 `TestLargeInputBaseline`、`TestFusedAnalyzeAllocationCeiling`、`TestAlternatingMinuteSpillStaysBounded` 一并登记在 `e1MemoryTests`，由 `TestEveryMemoryTestRunsInCIVerify` 核对 | MET | — |
| E2 | 大文件（≥100 MiB）的耗时和内存有基准，回退会让 CI 失败 | `TestLargeInputBaseline`（`docs/engineering/large-input-baseline.md`）在父进程的临时目录用 hot-rows 事务模板写出确定性的 MySQL 8.0 binlog，不提交大文件，也不读 `BINLOGVIZ_REAL_BINLOG`。模板分到 256 张表（每分钟写其中 4 张，下一分钟换下 4 张），事务间隔 1 秒：小文件 38437 个事务（13107174 字节，约 641 分钟），大文件 307500 个事务（104857657 字节，≥100MiB，约 5126 分钟、3.6 天）。analyze 与 flashback 各自先预热，再在同一进程里跑小、大两个文件；analyze 走真实解析和聚合，写成 json、text、markdown、html（报告边写边扫描，不留在内存里）。时间是本进程 user+sys（`syscall.Getrusage(RUSAGE_SELF)`）。live heap 按「固定部分 + 每分钟」建模：analyze 大减小 ≤ 1MiB + 3584 B × 多出的分钟（#389 之后实测 1238；此前 2925，那时每分钟 4 个 (表, 分钟) 点还在堆上），绝对 ≤ 32MiB + 3584 B × 分钟（实测 16.4MB，此前 24.6MB）；flashback 大减小 ≤ 1MiB + 2048 B × 分钟 + 40 B × 事务（实测约 322 B/分钟 + 31 B/事务，此前约 1360 B/分钟 + 31 B/事务），绝对 ≤ 64MiB + 2048 B × 分钟。大文件约 2 万个 (表, 分钟) 点，超过 8192 后系列在临时文件里，所以这里的每分钟项是分钟桶，不再含那 4 个点。同一分钟里很多表由 `TestWideActivityHeap` 覆盖（E1）。堆上限保持原值。进程 CPU 比 ≤ 字节数比的 2 倍。analyze 的上限为 10 µs/event 和 1800 B/event，flashback 的上限为 50 µs/event 和 20000 B/event，大、小文件的每事件分配比 ≤ 1.5。apply-delay 临时文件每事务 ≤ 64 字节；flashback 行 spill 每输入字节 ≤ 小文件 2 倍，SQL 大小比须在输入大小比的 0.5–2 倍以内。只有 CPU 门失败时整对重测一次，两次都失败才算失败（QA 在 8 核全满时 82 次里出现过 1 次 17.23 > 16）；堆、分配、spill、输出失败不重试，`TestLargeInputCPURetry` 钉住这条规则（比值约 37 的 quadratic 两次都失败）。每事件 CPU 和分配上限只对这个合成模板成立，真实大文件 analyze 是 9–65µs/事件，不是对真实成本的承诺。注入的故障都会失败：`pertable`（每表 512KB）、`minuteheap`（每分钟 16KB）、`minutescan`（每个事件扫一遍分钟桶，两次都失败）、`flashslow`、`flashleak`（flashback 每事件 8 字节）、`quadratic`、`slow`、`retain`、`retain256`；`pause` 睡 7 秒照常通过；`slowfirst`（只拖慢第一对 analyze）重测一次后通过，attempts=2。父进程只看子进程每条路径一行的 verdict 记录（次数、实测值、失败项），不再数 scale= 行，所以重测通过不会被误判。`TestFusedAnalyzeAllocationCeiling` 在至少 8 MiB 的合成文件上用 4 个 worker 检查融合分析，每事件最多 0.16 次分配和 150 字节，并核对只有融合分片、没有回退及 JSON 输出一致。该测试和 `TestLargeInputBaseline` 都登记在 `e1MemoryTests`。CI 的 `go test ./...` 不显示通过包的输出，所以测试把每条路径一行的「实测/上限」写进 `$GITHUB_STEP_SUMMARY`（运行摘要页），判定之后再写：通过 ✅，重测或离上限 1.5 倍以内 ⚠️，失败 ❌，标题是子进程的失败原因，低于 1 倍余量的项（含紧门）标 over_cap=；写摘要失败会让测试失败。在 CI `verify` 的 `go test -count=1 ./...` 里跑，-race 下跳过并写明原因。列在 `TestEveryMemoryTestRunsInCIVerify` | MET | — |

## F. 安装与发布完整性

| # | 要求 | 验证 | 状态 | 阻塞 |
|---|---|---|---|---|
| F1 | 4 个平台的包带 checksums；`install.sh` 校验 sha256，没有校验工具时直接失败；Homebrew cask 与多架构 GHCR 容器镜像同步 | `release.yml`（且仅 `github.event_name == 'push'` 发布，手动 dispatch 不发布）；`TestInstallScriptInstallsVerifiedArchive`、`…RefusesBadDownloads`、`…FailsClosedWithoutShaTool`；`release_smoke.sh`（CI verify）；`container-smoke` 与 `scripts/container_smoke.sh` 验证纯 Go 非 root `distroless/static-debian12:nonroot` 容器镜像 | MET | — |
| F2 | 发布出来的二进制报告正确的 commit | `release.yml` 4 个构建 job 均在原生 runner 上以 `CGO_ENABLED=0 -buildvcs=false -trimpath` 和 `-X binlogviz/internal/version.Commit=${GITHUB_SHA}` / `CommitTime` 构建（Linux 产物经 `readelf -d` 校验无动态库依赖），并以 `BINLOGVIZ_SMOKE_EXPECT_COMMIT=${GITHUB_SHA}`、`BINLOGVIZ_SMOKE_REQUIRE_COMMIT=1` 跑 `release_smoke.sh`，commit 不对或为空就挡住发布。CI `verify` 每个 PR 用同样的纯 Go `-buildvcs=false -trimpath` 加 ldflags 构建、`readelf -d` 校验静态链接，再以 `BINLOGVIZ_SMOKE_EXPECT_COMMIT=${{ github.sha }}` 跑包的 smoke | MET | — |
| F3 | 打 tag 触发的发布，只发布已经过了 flashback e2e 的 commit | `release.yml` 的 `ci` job 以 `uses: ./.github/workflows/ci.yml` 在 tag 所在 commit 上跑完整 CI（含上述兼容性、端到端和差分测试），4 个 build job 都 `needs: [test, ci]`，没过就不打包、不发布（失败的 commit 会留下一个没有 release 的 `v*` tag）。`TestReleaseWaitsForFlashbackE2E`（`go test ./...`，每个 PR）锁住这条依赖：`ci.yml` 可被调用且保留 flashback-e2e，`release.yml` 调用它且 build 依赖它；`TestFlashbackE2EJobCannotBeSilenced` 另锁住 e2e 不能被 `if:`/`continue-on-error:` 静默、build/release 不能 `if: always()` 绕过；`TestVetRaceAndGuardWiringPresent` 锁住 vet-race 与 guard SQL 接线 | MET | — |
| F4 | CI 里跑 `go vet` 和 `-race` | `ci.yml` 的 `vet and race` job：`go vet ./...` 和 `go test -race -count=1 ./...`，每个 PR 和 push main 都跑；E1 的内存测试在 -race 下按 `TestEveryMemoryTestRunsInCIVerify` 的约定 Skip，仍由 `verify` 的普通 `go test ./...` 覆盖 | MET | — |

## G. 文档

| # | 要求 | 验证 | 状态 | 阻塞 |
|---|---|---|---|---|
| G1 | 发布包里带 README、agent 使用指南与全部 JSON Schema，文档里的链接在包内包外都能打开；公开契约文档完整 | `TestReleaseArchiveListsBinarySampleAndWorkflowPlan`、`TestReleaseArchiveReadmeLinksStayInside`、`install_docs_test.go`、`TestCLIReferenceDocumentsPublicFlags`、`TestTopFlagInheritanceDocumented`；根目录新增 `COMPATIBILITY.md` 固化 v1.x SemVer、CLI/退出码、JSON Schema 与弃用策略 | MET | — |

## 计数

共 24 项：**MET 24 / PARTIAL 0 / NOT MET 0**，还剩 0 项。

清单上的项都已 MET。

自 v0.46.0 以来的主要加固：v0.47.0 补充本地位点窗口融合并行、`--defaults-file` 与每日 7 目标 fuzz-nightly；v0.48.0 补充 Unix 域套接字 `--socket`、多架构非 root distroless GHCR 镜像并清零 `test_files` 代码健康基线；v0.48.1 修复拆分输出/XA 一阶段提交/4 处 `--where` 误判等高优先级缺陷；v0.49.0 收口移除遗留 DuckDB 并全链路切换为纯 Go 静态构建（`CGO_ENABLED=0`、`distroless/static-debian12:nonroot`）、打通 workflow 本地窗口 Map-Reduce 并行分析与 `plan.yaml` 扩展及 Markdown/HTML 语句指纹渲染、支持 `.gz`/`.zst` 压缩 binlog 透明读取与 MySQL 8.0+ 加密 binlog（`0xfd'bin'`，exit 9）显式检测、消除 C1 的 MySQL 8.0 版本漂移（锁定 `mysql:8.0.46` 并保持 Unix socket 实测）、毕业 `flashback`/`redo` 并新增 `redo --plan` 与 `redo-plan` Schema、固化 `--top` 继承契约并发布 `COMPATIBILITY.md`。
