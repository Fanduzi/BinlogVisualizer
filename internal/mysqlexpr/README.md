# MySQL expression module

Generated-column checker, the CREATE/ALTER column parser, and the row-predicate evaluator (`--where`, ADR 0024). The schema catalog calls the parser. Flashback calls the checker. Flashback and redo call the predicate evaluator. Neither imports this package's caller. See ADR 0007 and ADR 0012.

## Members

| File | Responsibility |
|------|----------------|
| `eval.go` | One grammar parsed once per expression into a cached tree, evaluated in the general domain (`EvalGenExpr`) or the exact-DECIMAL domain (`EvalDecExprInc`, a checked subset). |
| `expr.go` | Evaluates a schema-file generated expression against logged SQL literals: integer and DECIMAL arithmetic, `UPPER`/`LOWER`, `CONCAT`/`CONCAT_WS`, and `LENGTH`/`CHAR_LENGTH`. Division uses MySQL's default 9-digit width, then rounds half away from zero to the column scale. An intermediate past 30 fractional digits or 65 digits of precision is not rounded to fit: a DECIMAL target is unverified, and an integer target rounds an exact product once. A result outside the column type is unverifiable only when the logged value is the non-strict clip. A YEAR value coerced to text renders 4 digits ('0000' for YEAR 0). Identical inputs with a different generated value is a mismatch even when the expression cannot be evaluated. An unmodelled charset or type is unverifiable, never a match and never a mismatch. Literal reading lives in `expr_literals.go` and diagnostic text in `expr_diagnostics.go`. |
| `expr_literals.go` | Reads the literals in a generated expression and its logged images: quoted text with escapes, `_charset` introducers, hex and bit literals, collation and arrow forms, plus `generatedRefs`, which lists the columns an expression reads. A _charset'..' quoted literal outside the dump-safe UTF family is not evaluated, since the dumped expression may have lost its bytes; a hex or binary literal names its bytes and is evaluated in any charset. |
| `expr_diagnostics.go` | Renders the diagnostic side of a mismatch: the one example image a mismatch names, with printable text in a text charset as text and binary or non-printable bytes as hex, ENUM and SET values in that example using the schema-file member labels, plus `GeneratedMismatch`, `DivIncrementMismatch`, `DivIncrementHint`, and the unverified-generated warning and comment. |
| `assign.go` | The column-assignment half of generated-column checking: compares the evaluated value against the logged literal under the target type — integer bounds, BINARY zero-padding, TIME/DATETIME fraction rounding, CHAR padding, and the JSON member compare. Unmodelled assignment semantics (a non-strict truncation, a fraction carry into the seconds) are unverified. |
| `expr_json.go` | The JSON half of the value domain: constant-path extraction and unquote, and node-tree equality under MySQL's number handling (JSON numbers compare by value, -0 is 0, fixed-point when the literal is not a float). |
| `expr_decimal.go` | The exact-DECIMAL arithmetic: decimal.cc's 9-digit intermediate words, DIV and % over a rounded /, and half-away-from-zero assignment rounding to the column scale; past 30 fractional digits or 65 digits of precision a DECIMAL target is unverified and an integer target rounds an exact product once. |
| `schema.go` | `SchemaCol` and the column parser. Checks a column list against TABLE_MAP metadata: count, names, order, and types where the binlog has them. Dump segmentation, table charset application, one-line trimming, and the integer `/` helper that rounds half away from zero live here; the ALTER column-list updates live in `schema_alter.go`. |
| `schema_alter.go` | Applies one ALTER action to a column list: add, drop, modify, rename, and reorder, with the insert position from the definition and `AlterNoColumnChange` telling an action that leaves the list alone. |
| `schemakey.go` | Primary-key capture for CREATE and ALTER text (ADR 0030): `SchemaCol.Primary` from an inline or table-level `PRIMARY KEY (...)` (index name, `CONSTRAINT` name, composite and quoted columns), and `AlterChangesPrimaryKey`, which tells a key-changing ALTER from one that leaves the key alone. |
| `schemafill.go` | The check-then-merge pair `internal/redo` uses under `binlog_row_metadata=MINIMAL` (ADR 0022): `CheckSchemaCol` refuses a definition whose comparable facts (base type, signedness, charset, members, precision/scale, FSP) contradict the row's own, and `FillFlashCol` fills the row-metadata facts MINIMAL lacks — signedness, charset, ENUM/SET members, binary affinity — after the check passes. |
| `scan.go` | `Scan` over CREATE/ALTER and schema-file text: dump segments, statements, and the words the catalog walker reads. mysql --batch newlines (`\n`) are whitespace. A backslash inside a quoted string stays inside that string. |
| `ident.go` | One identifier reader for DDL names. A doubled backtick or, under ANSI_QUOTES, a doubled double-quote is one character. A quoted name is not a keyword. An unquoted name may start with a digit (`2fa_codes`); a number or an exponent (`1e5`) does not. A versioned comment runs only when the server version is known and the comment's version is not newer; MySQL reads five digits (six from 8.1 when a space follows), MariaDB five or six. Otherwise it cannot be read. `AccountAfter` keeps a user account's quotes. |
| `droptable.go` | `ParseDropTable` reads a DROP TABLE name list with that reader (`IF EXISTS`, `TEMPORARY`, plain comments, versioned comments, ANSI_QUOTES). A MariaDB rewrite (`/* generated by server */`) does not take names from the preserved comment. Analyzer and flashback both call it. |
| `userlist.go` | `ParseDropUser` reads a DROP USER account list and `ParseRenameUser` a RENAME USER `old TO new` pair list, accounts keeping their quoted spelling. Analyzer and flashback both call them. |
| `renametable.go` | `ParseRenameTable` reads a RENAME TABLE `old TO new` pair list through the same identifier reader. Analyzer calls it; a quoted numeric-looking name is still a name. |
| `where.go` | The `--where` row predicate (ADR 0024): `CompileWhere` parses one expression over the scalar grammar into a `WhereExpr`, and `(*WhereExpr).Match` evaluates it against a caller-supplied column lookup. Comparisons, `IS [NOT]`, `[NOT] IN`, boolean `AND`/`OR`/`XOR`/`NOT`, arithmetic, and the generated-column function set are supported; anything else (BETWEEN, LIKE, qualified names, other functions) fails compilation so the CLI can reject it before reading input. Evaluation is three-valued like MySQL; only a provably-true result matches — an unverifiable comparison (byte-vs-folded text order, non-numeric text coerced to a number) never does. `Columns` reports the bare names the predicate reads. |
| `review_stream_contract_test.go` | Checks streaming generated-column review lifecycle, dependency clashes, and division-increment alternatives. |
| `fuzz_where_test.go` | Fuzzes `CompileWhere` on grammar and near-miss seeds; a successful compile is also evaluated through `Refs`, `MissingRef` and `Match` on a fixed env — errors are correct, only a panic is a bug (`go test -fuzz=FuzzCompileWhere -fuzztime=20s`). |

## Interfaces

| API | Contract |
|-----|----------|
| `EvalGenExpr`, `EvalDecExprInc` | One tree, two domains (ADR 0007). Callers do not touch the cached tree. |
| `SchemaCol` | One column type. `Name`, `Generated`, and `Expr` are exported. The other fields stay next to the parser. |
| `ParseSchemaColumns`, `CloneSchemaCols`, `ApplyTableCharset`, `AlterSlice`, `AlterNoColumnChange`, `GeneratedNameSet`, `ValidateSchemaRow`, `CheckSchemaCol`, `FillFlashCol`, `DumpSegments`, `DumpDatabase`, `SchemaColNames` | Column lists and schema-file text; `CheckSchemaCol`/`FillFlashCol` are the MINIMAL-metadata check-then-merge pair redo uses (ADR 0022). |
| `NewStreamReview`, `(*StreamReview).Observe`/`Finish`/`NoteClash`/`NoteDiv`/`MarkDivDone`/`Outcome`/`DivIncrementFit`, `DivIncrementMismatch`, `DivIncrementHint`, `GeneratedMismatch`, `SQLTableName`, `UnverifiedGeneratedComment`, `UnverifiedGeneratedWarning` | Generated-column review. The caller streams logged images through the review and keeps the dependency records itself. |
| `NewScan`, `Scan` | The walker reads `Skip`, `Word`, `WordIs`, `Ident`, `Rest`, `UnreadWord`, `Qualified`, `ParenBody`, `PeekWord`, `PeekByte`, and the text and index `S` and `I`. |
| `CompileWhere`, `WhereExpr` | The `--where` predicate (ADR 0024): compiled once at flag time, `Match` answers provably-true per row image, `Columns` lists the names it reads. |

## Dependencies

- Upstream: `internal/model` (`FlashbackWarning`, `FlashRow`) and `internal/i18n`.
- Downstream: `internal/schemacatalog`, `internal/flashback`, `internal/redo`, and `internal/analyzer`.

## Update Rule

If members, interfaces, or dependencies change, update this file in the same change.
