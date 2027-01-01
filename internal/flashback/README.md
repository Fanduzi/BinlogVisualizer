# Flashback planner

Undo SQL for selected ROW changes (ADR 0012 step 4). `internal/analyzer` holds one `*Planner` and calls it from the event loop. `cmd` uses `Planner()`.

## Members

| File | Responsibility |
|------|----------------|
| `planner.go` | Collects filtered rows into spill-backed groups, runs the schema catalog and conflict check per event, and coordinates `Prepare`/`WriteTo`. A schema-file mismatch prints no SQL. A generated value that contradicts the expression refuses the script and names every contradicting column; an expression that cannot be checked is omitted, stderr warns, and the header says the guard checks the target. A selected table with no definition warns and still prints. A key taken from `--schema-file` is re-derived from the planner's own catalog before staging, so an `ALTER` that changes it wins, and the script, stderr, and `--plan` name where the key came from (ADR 0030). Warns when a table or DML filter splits a transaction. `Prepare` runs every refusal and counts rows; a refusal writes nothing. `Publish` copies the sealed script to stdout only after the temp file is complete; a failure of that copy can leave a prefix that has no commit trailer; a following BEGIN or DDL does not commit it (ADR 0014). Memory does not grow with the binlog (ADR 0008). |
| `render.go` | Writes kept groups as reverse-order undo SQL through `guard` pieces: omits generated columns from INSERT and UPDATE assignments, keeps them in a no-primary-key WHERE, wraps an ENUM index of 0 in a sql_mode save and restore that also drops TRADITIONAL, and writes review `--` notes ahead of the statements. Statement assembly — quoted identifiers, `<=>` WHERE shapes, generated-column omission, the sql_mode drop expression — delegates to `internal/sqlemit`, the vocabulary redo shares (ADR 0022). `WriteTo`/`WriteFlashback` render twice through `guard.Write` (ADR 0013). |
| `refusal.go` | The refusal taxonomy: `GenerationRefusal` exit-6 codes with `RefusalDetails`, the DDL-in-range decision (ADR 0015), the names a refusal lists (a multi-table DROP or a USER statement puts every name in the refusal's table field and the first five, control characters escaped, in the message), and row-capture, schema-width, and generated-row refusals. |
| `ddlrefs.go` | Reads every table and schema one DDL names, as a source or a target, for the DDL-in-range refusal under a table or schema filter, and lists the names the unfiltered refusal reports (every DROP TABLE table, every USER statement account from `mysqlexpr.ParseDropUser`/`ParseRenameUser`). DROP TABLE names come from `mysqlexpr.ParseDropTable`. A versioned comment runs when the event's server version runs it (five digits on MySQL, five or six on MariaDB), a digit-leading name is a name, and a double-quoted name is an identifier when the event's sql_mode has ANSI_QUOTES. An unknown version, a double quote without that mode, any other shape it does not know completely, and truncated text return ok=false and refuse (ADR 0015). |
| `fuzz_ddlrefs_test.go` | Fuzzes `ddlReferences` on real and refused statement shapes across the dialect dimensions (ANSI_QUOTES, flavor, server version); ok=false is correct, only a panic is a bug (`go test -fuzz=FuzzDDLReferences -fuzztime=20s`). |
| `review.go` | Generated-column review streams the row spill. It keeps one mismatch example per column, not the images. Identical-input clashes are sorted on a second unlinked temp file (ADR 0012, #317). |
| `resource.go` | `ResourceError`: `spill_limit` (`BINLOGVIZ_SPILL_BYTES`) and `memory_limit` (`GOMEMLIMIT`, HeapAlloc still over 90% after one GC). The CLI exits 10, never 2. |
| `conflict.go` | Conflicts (#259): one 8-byte hash per selected row key; every later row event from another transaction, selected or not, that touches one is a conflict. Default refuses (`FlashbackConflictError`, CLI exit 7); `guard` matches each undo against the after image, and a key-moving UPDATE undo runs only when the old key is free (#270); `WritePlan` prints the JSON plan (`plan_version` 3, graduated from v2 without the pre-1.0 `experimental` key), including on a refusal (`refusal`); `--conflict-limit` bounds the listed conflicts. |
| `spill.go` | Row storage (ADR 0008, #258): finished transaction parts (at most `ChunkRows` rows each) go to an unlinked temp file as length-framed records, read forward for checks and last-first for rendering. Binds and column type lists are interned once. Resident memory is one part, not the binlog. |
| `where.go` | The `Options.Where` row filter (ADR 0024): evaluates the compiled `mysqlexpr.WhereExpr` over each row's matched image (INSERT after, DELETE/UPDATE before) after the event's existing checks and before staging. An unknown predicate column refuses with `where_column`; a row the predicate does not prove is dropped and counted into the split-transaction bookkeeping exactly like a table or DML skip. |
| `split.go` | Split output (ADR 0025): `PrepareSplit` enumerates the output units on one backward pass — per-table units in backward-first-seen table order, count chunks inside each stream — and marks the transactions whose undo spans files for the stderr warning. `WriteSplit` writes each unit through the same `writeFlashbackScript` seam as the monolith, so every file is its own sealed guard script (procedure, XA, digest, trailer) holding only its row subset — per-file atomicity, not per-run. A split file lists only its own table's generated-column notes. |

## Interfaces

| API | Contract |
|-----|----------|
| `New(Options) *Planner` | Loads the schema catalog from `SchemaSQL` / `SchemaFileDB`. `Options.Selection` is the table or schema filter, or nil; with a filter, a DDL in range refuses only when a name in it could hold a selected row (ADR 0015). `Options.Where` is the compiled `*mysqlexpr.WhereExpr` row predicate, or nil (ADR 0024). |
| `(*Planner).Observe` | Conflict check and catalog observe for one event, before the transaction builder consumes it. |
| `(*Planner).Note`, `NoteSkipped` | Records a retained event, or a skipped one for the split-transaction warning. The analyzer also passes every in-range DDL the object filter left out of the report. |
| `(*Planner).Prepare() (int, error)` | Every refusal and the undo row count. Zero rows is an empty script. |
| `(*Planner).WriteTo(w) (int64, error)` | Streams the script. The count is undo rows, not bytes. |
| `(*Planner).PrepareSplit(spec) error` | Runs `Prepare`, then enumerates the split units and spanning-transaction warnings (ADR 0025). |
| `(*Planner).WriteSplit(sink, spec) (int64, error)` | Writes each unit as its own sealed script through `sink.WriteFile`, then publishes the directory. |
| `(*Planner).WritePlan` | `--plan` JSON. |
| `(*Planner).SQL` | The whole script in memory. Tests use it; the CLI uses `WriteTo`. |
| `ChunkRows` | Spill part size (2048). |

## Dependencies

- Upstream: `internal/model`, `internal/mysqlexpr`, `internal/schemacatalog`, `internal/guard`, `internal/redact`, `internal/clierr`, `internal/i18n`, `internal/splitout` (ADR 0025).
- Downstream: `internal/analyzer` and `cmd/binlogviz`. This package does not import `analyzer`.

## Update Rule

If members, interfaces, or dependencies change, update this file in the same change.
