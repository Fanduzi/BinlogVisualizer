# Report Module

Analyze report renderers for text, JSON, Markdown, HTML, and delimited CSV/TSV dataset output.

## Members

| File | Responsibility |
|------|----------------|
| `options.go` | Defines renderer presentation controls, including `summary/off/full` SQL context modes, `full/summary/off` diagnostics modes, `ArchiveOptions` (full diagnostics for snapshots and workflow artifacts), table display limits, the Hot Rows and statement-fingerprint top-Ns (`TopFingerprints` inherits `--top`, explicit `0` is unlimited), `CSVDataset` (`tables`/`transactions`/`patterns`/`fingerprints`), `ShowFingerprints` (`--details` implies it), `knownFormats` (the list `ParseFormat` accepts, including `csv`/`tsv`), and the minute-chart label layout (HH:MM, or with the date when the span crosses midnight in the display zone). |
| `write.go` | Builds one `internal/report/view` value, then writes text, JSON, Markdown, or HTML; `csv`/`tsv` skip the view and stream one flat dataset via `csv.go`. An unknown format writes nothing. The switch has no default arm; a listed format with no case returns an unhandled-format error. |
| `csv.go` | Writes one report dataset as RFC 4180 CSV or tab-delimited TSV: header row plus one record per element, deterministic ranking shared with JSON, `name=count;` map cells, `query_summary`/`sample` cells blanked under `--sql-context off`, header still written when the dataset is empty (ADR 0026). |
| `view/` | Selects the transaction lists once: listed rows, text champions, HTML evidence, and the JSON diagnostic lists. |
| `hotrows.go` | Renders the Hot Rows ranking for text and Markdown. `--sql-context off` hides key values and keeps counts. JSON and HTML use the same limit. |
| `product.go` | Owns shared report presentation defaults, metric labels, and byte-coverage helpers used by all renderers. |
| `text.go` | Renders the text report shell: it calls each section in report order, and owns the Top Transactions list, open DML groups, committed duration buckets, the shared transaction identity/query/replay lines, and the timestamp, byte, and duration formatting every text section uses. The activity, table, thread, and diagnosis sections live in `text_activity.go` and `text_diagnostics.go`. |
| `busiest.go` | Ranks a minute's tables by rows and renders that list for text. Markdown and HTML call the same ranking. |
| `rows.go` | Formats those row images for text, Markdown, and HTML. `--sql-context off` suppresses the cells. |
| `text_activity.go` | Renders the activity half of the text report: busiest minutes with the tables that produced those rows, the minute sparkline and TPS peak, opt-in minute and write-shape detail sections, pattern drilldowns, the no-primary-key lag section, Top Tables, and Top Threads. |
| `text_diagnostics.go` | Renders the diagnostic half of the text report: the diagnostics summary, selected input-file and counted-event byte metrics, byte contributors, Top Findings, Next Actions, and the DDL timeline with its stop hints. The DDL timeline counts statements, and prints the target count when one statement names several tables. That phrase follows the report language. |
| `ddl_timeline.go` | Formats one DDL entry's GTID (or the unavailable note), transaction-start byte, and copyable `mysqlbinlog --stop-position` / BinlogServer `stop_gtid` hint for every report format. |
| `markdown.go` | Renders GitHub-flavored Markdown incident records (UTC unless a display zone is set) with transaction completeness/span/replay, busiest minutes and per-minute driving tables, DDL, a workload row when one statement names several tables, input-format, optional Ignored QUERY counts, optional open-explicit-group counts, and finding evidence. |
| `json.go` | Serializes the report v4 document: explicit workload identity/scope, RFC3339 timestamps (`Z` unless a display zone is set), requested/effective position and GTID evidence, counted bytes, optional Ignored QUERY counts, optional open-explicit-group counts, unmapped parser events, producer provenance, SQL metadata, DDL timeline GTID plus transaction-start stop hints, `alerts[].gtid` when the transaction has one, and `--diagnostics summary|off` with a `diagnostics_mode` marker. Summary caps `ddl_events` at `--top` (`--top 0` is the default 10, not unlimited) and adds `ddl_events_omitted` (#308, #312). A spilled per-(table, minute) series is read before the first JSON byte, then encoded on the in-memory path so the bytes match; a read error writes nothing. The transaction and activity projections live in `json_transactions.go` and `json_activity.go`. |
| `json_transactions.go` | Projects transactions, open DML groups, duration buckets, and apply delay into their JSON shapes, including bounded query fields, XA identity, explicit safe replay metadata, transaction list/completeness counts, and the GTID copy on an alert. |
| `json_activity.go` | Projects activity into its JSON shapes: timeseries and transaction-size series, tables with their key source, threads, hot rows and their gaps, patterns, drilldowns, minute buckets, and the always-present `statement_fingerprints` ranking with listed/omitted counts and an omitted-when-zero `statement_fingerprints_overflow`. |
| `html_data.go` | Assembles `htmlReportData` for the HTML template: `buildHTMLData` is a thin orchestrator over per-section builders (summary header + transaction lookup, tables + activity series, threads + column flags, alerts + executive top-4, DDL events, hot rows, scope notes, transaction evidence, hot intervals, file coverage, file segments + throughput series, minute/TPS charts, top-tables bar + ops pie, pattern drilldowns, apply delay). The display-limited table list and the minute-chart label layout are computed once in the orchestrator and passed to the sections that share them. |
| `html_chrome.go` | Shared five-theme CSS tokens spliced into analyze, compare, and trend HTML. |
| `mysqlbinlog.go` | Formats retained evidence spans and builds `mysqlbinlog` / `mariadb-binlog` commands only from trusted single-file full replay spans, preferring per-transaction producer versions. Stdin input emits `replay_note` (positions, no path) and leaves `mysqlbinlog_cmd` empty. |
| `html.go` | Renders the self-contained HTML report with ranges/evidence/charts labelled in the display zone (UTC when unset; a minute chart crossing midnight prefixes the date to every label), completeness and byte cards, deduplicated transaction evidence, transaction-key lookup, human-only table limits, a Hot Rows table, hot intervals naming each minute's tables, a DDL card counted in statements, responsive charts, and trusted replay commands. Owns the `htmlReportData` template contract and the shared cell/format helpers. |
| `html_template.go` | The HTML page template, assembled from the head, the shared theme tokens, the styles, the detail styles, the body, and the script. |
| `html_template_body.go` | The template body: executive summary, risks and findings, activity overview, hot objects, and the diagnostic evidence sections. |
| `html_template_detail_styles.go` | The interactive-table styles the drilldown sections use. |
| `html_template_script.go` | The template script: chart construction, transaction lookup, and drilldown controls. |

## Interfaces

| API | Contract |
|-----|----------|
| `Write(w, result, opts, format) error` | Builds one view, then writes that format. Unknown format returns the `ParseFormat` error and writes nothing. A `knownFormats` value with no case returns an unhandled-format error and writes nothing. |
| `view.Build(result, Limits) View` | The only transaction selection. Text, Markdown, JSON, and HTML read it. |
| `Render(result, opts, format) (string, error)` | `Write` into a string. JSON includes the trailing newline `Encode` adds. |
| `ParseSQLContextMode(raw string) (SQLContextMode, error)` | Validates CLI-provided SQL context modes: `summary`, `off`, `full`. |
| `RenderJSONWithOptions(result model.AnalysisResult, opts Options) (string, error)` | Renders a snapshot or workflow archive document with explicit presentation controls; its bytes carry no trailing newline. |
| `FormatBinlogSpan(txn model.Transaction)` | Formats a transaction file span using the same display rules as analyze HTML. |
| `FormatReplayCommand(txn model.Transaction, serverVersion string)` | Builds the same safe replay command used by analyze JSON/HTML. |
| `SharedHTMLThemeCSS` | Five-theme CSS tokens spliced into analyze, compare, and trend HTML templates. |

## Dependencies

- Upstream:
  - `internal/model` provides complete `AnalysisResult`, `Transaction`, and bounded `QueryContext` data.
- Downstream:
  - `cmd/binlogviz` passes CLI-selected SQL context mode into this module.

## Notes

- `summary` preserves the current default behavior.
- `off` omits query summaries, full SQL, and truncation metadata from transaction, pattern, and drilldown JSON projections while leaving provenance unchanged.
- `summary` emits one whitespace-normalized line bounded to 160 characters.
- `full` only exposes UTF-8-safe SQL bounded to 4096 bytes from `QueryContext.SQL`; it never reconstructs row values or unbounded original SQL.
- JSON always records the selected SQL-context mode and report-wide source-SQL availability; `full` with `available=false` is valid.
- `product.go` owns presentation defaults such as `DefaultTopN` so text, HTML, and command flags share one report contract.
- With no display zone, human analyze timestamps are normalized to UTC and display a `UTC` suffix, and each human summary states `Timestamps: UTC (binlog)`. Report JSON keeps machine-readable RFC3339 timestamps normalized to `Z`. A display zone (`--tz`) renders the same instants with a numeric offset and names that zone on the Timestamps line. `--tz UTC` keeps that UTC spelling and still reads a zoneless `--start` or `--end` in UTC. Snapshot files stay UTC, including `snapshot save` of a `--tz` report. `report_version` stays 4 (ADR 0017).
- `AnalysisResult.Tables` is complete; JSON preserves every table, while human renderers apply `TopTables` and report how many tables were omitted.
- An explicit `TopTables=0` with `TopTablesSet=true` keeps human table sections unbounded; an omitted table limit inherits `TopN` for compatibility.
- The default text report is an incident brief: summary, hot tables, and largest transactions first; findings and activity come after. When a hot interval has rows, Busiest Minutes follows Activity and names the tables in that minute. Replica Apply Delay follows Busiest Minutes: a ranking when any counted MySQL 8 commit-timestamp delay is non-zero, one source line when every pair is equal, and `commit timestamps unavailable` when the fields are absent. Minute activity and write-shape patterns require explicit detail options. `--show-minutes` appends those same driving tables to each minute line.
- Text Top Findings are the same `diagnostics.findings` / `alerts` as JSON. Hot intervals and longest transactions are evidence only; they are not synthesized into critical/warning findings.
- Text Next Actions shows a suspicious position only when a finding or alert references a transaction with recorded location evidence; clean workload diagnostics do not promote ranked evidence to an alert.
- The text Top Tables report sizes its table-name column to the widest displayed name; `Affected Rows` covers INSERT/UPDATE/DELETE rows and `Row Share` is that table's portion of all affected rows.
- Text rendering is intentionally kept on a fast path: it must not build HTML chart data, read embedded ECharts assets, or render pattern drilldowns unless detail options request them.
- When `summary.duration` is shorter than one second and there is at least one transaction, the text activity TPS peak is `N/A (sub-second)` (i18n) instead of `TxnCount/60`. Rows/min and JSON `timeseries.tps_series` stay numeric.
- Since report v3 the JSON always emits transaction completeness and replay availability plus summary partial/unknown counts. Compare and snapshot loaders continue accepting legacy report versions and treat missing completeness as unknown.
- Since report v3 the JSON persists optional `workload_id` and exact configured `scope`; only the explicit non-empty workload token can positively identify the same workload across reports.
- The JSON renderer omits `snapshot` entirely when `AnalysisResult.Snapshot` is nil, preserving optional snapshot behavior.
- The HTML renderer keeps activity charts readable on large reports by using a larger responsive grid and suppressing non-essential legends that can overlap chart content.
- Analyze HTML shows a neutral DDL activity notice in Risks & Findings when DDL events exist without alerts; the healthy empty state is reserved for reports without alerts or DDL.
- The HTML renderer now follows a DBA reading path: executive summary (with key findings strip), risks & findings, activity overview, hot objects, then diagnostic evidence (transaction evidence, DDL timeline, pattern drilldowns, file coverage, binlog throughput).
- Analyze text and HTML label selected physical input-file bytes separately from counted filtered event bytes; missing selected-file size metadata renders as unavailable. Default text also prints the DDL occurrence timeline, open uncommitted DML, committed duration buckets, longest transactions, byte contributors, and a multi-file size/span hint. JSON omits empty `open_dml_groups`, `duration_buckets`, and `largest_byte_transactions`.
- Transaction evidence in HTML renders each category champion once, annotates every category it wins, and keeps a separate lookup for the bounded transaction payload.
- JSON always reports `transactions_listed` and `transactions_omitted` alongside the bounded `transactions` array. Text, Markdown, JSON `transactions`, and the HTML lookup render `view.Key`, which is `AnalysisResult.Transactions`. HTML evidence is a category champion only when that transaction is in `Key` (#352).
- `Write` is the format switch. It builds the view before it accepts the format. The switch has no default arm. A format on the `ParseFormat` list with no case returns an unhandled-format error and writes nothing.
- Rendered transaction evidence and pattern representatives expose transaction keys to the HTML search control.
- The report emits optional top-level `selection` evidence: requested/effective positions, canonical include/exclude GTIDs, resolved flavor, requested `thread_ids` (sorted, present whenever `--thread-id` is set, ADR 0027), and, under GTID selectors, `matched_gtid_set` (an interval set) and `matched_transactions` (report v4, #379; v3 listed `matched_gtids`). Existing provenance, SQL, completeness, and replay fields are unchanged.
- Text, Markdown, and HTML print `server_id`, `thread_id`, GTID, `xid` or `xa_xid`, and `user@host` on a transaction only when that value is present. Zero and empty values stay omitted. JSON already omits the same fields.

## Update Rule

If members, interfaces, or dependencies change, update this file in the same change.
