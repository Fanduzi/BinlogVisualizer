# Find and Undo Bad Rows

This page holds the row-image, DDL Timeline, and flashback detail that used to live in the project README. Known limits are in [Limitations](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/concept/limitations.md); flags are in the [CLI Reference](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/reference/cli.md).

Flashback is experimental: review the generated SQL before applying it.

## Find the bad DELETE and see its rows

```bash
binlogviz analyze mysql-bin.000123 \
  --include-table shop.orders \
  --dml delete \
  --start "2026-10-06 14:00:00" \
  --end "2026-10-06 14:10:00" \
  --show-rows
```

`--dml` takes `insert`, `update`, and `delete`, combined with commas. It applies together with `--include-table` / `--exclude-table`, `--include-schema`, `--start` / `--end`, positions, and GTID filters. Summary, Top Tables, Top Transactions, Top Threads, and alerts count only the kinds you kept, and the report names the filter. A kind filter that matches nothing exits 2 with `Error: dml filter matched no events`.

### What `--show-rows` prints

`--show-rows` is off unless you pass it. For each listed transaction it prints the DELETE before-image, the UPDATE columns that changed (`before -> after`), and the INSERT after-image. The binlog's own names show when it carries `binlog_row_metadata=FULL`. With `--schema-file` the definition's names are used instead, and the summary says so. With neither, the columns are `@1`..`@N` and the report says names are missing. Values are bounded (32 rows per transaction; strings and blobs stop at 64 bytes; integers, decimals, and `BIT` are printed in full) and a cut is marked, including how many rows were left out. `--sql-context off` omits these values and says so. The transaction's `mysqlbinlog_cmd` is still there for a cross-check. The report itself does not print undo SQL; `binlogviz flashback` does, with the same selectors. A `TIMESTAMP` column is the UTC wall clock of the stored instant, including fractional seconds, and does not follow this machine's timezone. A `DATETIME` column stays the wall clock written in the binlog.

## Find an accidental DROP

```bash
binlogviz analyze mysql-bin.000123
```

The DDL Timeline lists `DROP TABLE`, `TRUNCATE`, and `ALTER` with the GTID of that transaction and the file byte where the transaction starts. Copy `BinlogServer stop_gtid=<gtid>` or `mysqlbinlog --stop-position=<N> <file>`. That stop replays earlier events and excludes the DDL. No GTID in the binlog prints `GTID unavailable` and still prints the position. The timeline does not generate undo SQL. `binlogviz flashback` also refuses a selected range that contains DDL.

## Undo the bad rows

Find the transaction with `analyze`, the DDL Timeline, or `--show-rows`. Then print SQL that reverses only those row changes. Review the script. Apply it yourself. Flashback does not connect to a database.

```bash
binlogviz analyze mysql-bin.000123 \
  --include-table shop.orders \
  --dml delete \
  --show-rows

binlogviz flashback mysql-bin.000123 \
  --include-table shop.orders \
  --dml delete \
  > flashback.sql

binlogviz flashback verify flashback.sql | mysql --default-character-set=utf8mb4
```

`--dml`, `--include-table`, `--include-schema`, `--start` / `--end`, `--start-position` / `--stop-position`, and `--include-gtids` / `--exclude-gtids` are the same selectors as `analyze`. `--schema-file` is not a filter: it supplies table definitions and flashback stays offline. When the binlog name is all lower case and the file has the table only under different letter case (a `lower_case_table_names=0` dump), flashback uses it and warns with the file table name. 
### What the script does

A DELETE becomes an `INSERT` of the before-image. An INSERT becomes a `DELETE`. An UPDATE sets the row back to the before-image and matches the primary key from the after-image, so a changed key still finds the current row. Statements are in reverse binlog order, last transaction first and last row first inside it. The undo is one XA transaction and the file does not `COMMIT`. Apply it with `binlogviz flashback verify`. A comment names the original GTID (`GTID unavailable` when the binlog has none) and `file:start-position`, the basename and the byte where that transaction starts, so you can cross-check with `mysqlbinlog`. `--output-dir` with `--file-per-table` or `--max-statements-per-file` writes a directory of sealed scripts instead of one stdout file — every split file verifies and applies on its own through `binlogviz flashback verify`, and `MANIFEST` lists the apply order (ADR 0025).

### Requirements on the source binlog

The binlog must have been recorded with `binlog_row_image=FULL`. Column names, the type facts the literals need, and the primary key come from `binlog_row_metadata=FULL` when the server recorded them (MySQL 8.0.14+, MariaDB 10.5+); otherwise they come from `--schema-file`, which must describe the table as it was at incident time. MySQL 5.7 has no row metadata at all, so it needs that file. A row with neither a definition nor a complete image is refused (exit 6), and a `MINIMAL` row image or DDL in the selected range is refused. MySQL 8.4 LTS and 9.x follow the 8.0 rule.

Binlogs from MariaDB 10.11 and 11.8 produce MariaDB apply scripts. MariaDB logs `JSON` columns as `LONGTEXT`. Apply the output in one session with `binlogviz flashback verify flashback.sql | mariadb`. Each script checks the target server family and raises ERROR 1231 on a mismatch. A statement failure rolls back the undo, including under `--force`. [MariaDB apply protocol and live test results](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/adr/0034-flashback-apply-on-mariadb.md)

MariaDB 11.8 leaves generated columns out of the row image even when `binlog_row_image=FULL`, so that table is refused as an incomplete image; `--include-table` can leave it out.
### Script header and column values

The script sets `utf8mb4`, `time_zone='+00:00'` (`TIMESTAMP` literals are the UTC wall clock), and, before creating the finish procedure, removes `PAD_CHAR_TO_FULL_LENGTH` and `NO_BACKSLASH_ESCAPES`, then restores the saved mode after a successful apply. A table with no primary key is undone by matching every column and `LIMIT 1`, and the statement says so in a comment. `INSERT` of a deleted row does not use `LIMIT 1`. JSON is rebuilt from the binary document, including JSON inside a transaction recorded with `binlog_transaction_compression=ON`. A non-`utf8mb4` string is a charset introducer and hex bytes. `ENUM` is the member index and `SET` is the bitmask, so a `latin1` or `gbk` value is exact under strict and non-strict `sql_mode`. 
### Generated columns

Generated columns named by `CREATE` or `ALTER` in the parsed files, or by `--schema-file` (`mysqldump --no-data`, or `SHOW CREATE TABLE`), are left out of `INSERT` and `UPDATE` assignments only when that definition matches the binlog. MySQL 8 row metadata does not mark generated columns, and a `FULL` image includes both virtual and stored values, so those logged values are checked against the expression. The schema file must describe the table as it was at incident time. Flashback checks column count, names, order, and the types the binlog records, and prints no SQL when they differ. A generated column is omitted when every logged value matches the expression. The check covers integer and `DECIMAL` `+`, `-`, `*`, `/`, `DIV`, `%`, `MOD`, plus `UPPER`, `LOWER`, `CONCAT`, `CONCAT_WS`, `LENGTH`, `CHAR_LENGTH`, and simple JSON extraction. `/` into an integer is rounded half away from zero, so `5 / 2` is `3` and `-5 / 2` is `-3`. `/` into `DECIMAL(p,s)` keeps MySQL's default division width (9 fractional digits for integer operands) and then rounds half away from zero to scale `s`, so `5 / 2` in `DECIMAL(40,4)` is `2.5000` and `1 / 7` in `DECIMAL(40,9)` is `0.142857142`. A logged value that contradicts the expression is exit 6 (kind refused) and prints no SQL, including a quotient written with `div_precision_increment = 0`. A result that does not fit the column, when the logged value is the non-strict clip, is omitted with a warning. An expression that cannot be checked is omitted, stderr warns, and a guard after the session `SET` lines fails apply unless that column is generated on the target. A client that continues is switched to a read-only session, so later writes fail. When the logged values equal a checked expression, a real column still cannot be told apart from a generated one until that guard runs. A no-primary-key `WHERE` keeps generated columns. 
### Schema files

A plain `mysqldump --no-data db` file needs no `USE`: the database is the dump's `Database:` header (in a file of joined dumps, each header covers the dump after it), `--schema-file-db`, or the only schema of that table in the binlog. Several `SHOW CREATE TABLE` results can share a file with no `;` between them. An ambiguous database is a warning, and that definition is not used. An `ENUM` index of 0, the error member from a non-strict insert, is written as `0`. The script saves `@@SESSION.sql_mode`, drops `STRICT_TRANS_TABLES`, `STRICT_ALL_TABLES`, and `TRADITIONAL` for that statement only, and restores the saved mode. `TRADITIONAL` is removed because MySQL expands it back into the strict modes. When a selected table has no definition, the script still lists every column and stderr warns that generated columns cannot be ruled out and that apply can stop at `ERROR 3105` and the undo rolls back.

### Conflicts, cascades, and triggers

`ON DELETE` / `ON UPDATE CASCADE` child rows are not restored. Triggers fire on undo. A selected row that was changed again later in the scanned binlogs is a conflict: flashback refuses with exit 7 and prints no script. `--conflict guard` writes it with each undo matched against the logged after image (a row changed later is left alone, including a primary key moved back onto a key a later row now holds), and `--plan` prints a JSON summary instead of SQL. Changes outside the scanned binlogs are not seen. A table filter or `--dml` that undoes only part of a transaction prints a warning on stderr. 
### Applying the script

Review the script and test it. Apply it in a single session on the primary with `sql_log_bin=1`. A statement that fails rolls the undo back, including under `mysql --force` (a missing table or column does not commit the statements that succeeded). The undo is one XA transaction: `BEGIN`, `START TRANSACTION`, and DDL while it is open fail with ERROR 1399 and do not commit it (#328, #329, ADR 0014). `mysql < flashback.sql` commits nothing, including an intact file: the finish rolls the XA transaction back and the trailer errors. `binlogviz flashback verify` refuses an edited, truncated, reordered, or extended file (exit 6) and is what allows the finish to commit, and only when every statement succeeded. Apply needs `CREATE`, `CREATE ROUTINE`, and `ALTER ROUTINE` on `binlogviz.*`, `SELECT, INSERT, UPDATE, DELETE` on the tables the undo changes, and the stock `mysql` client (`DELIMITER`). When `automatic_sp_privileges=0`, also grant `EXECUTE` on `binlogviz.*`. `UPDATE` and `DELETE ... WHERE` need `SELECT` (ERROR 1143 without it). `verify` creates a new finish procedure for that run and drops it at the end, including when the undo rolls back, so a leftover procedure does not block the next apply. A rolled-back apply prints `binlogviz: undo rolled back, no rows changed`. Without `--force` the mysql client exits 1. Success, when nothing was skipped, is a line matching `^binlogviz: undo committed, [0-9]+ statements$`. When some rows were skipped it is `^binlogviz: undo committed with skips, [0-9]+ applied, [0-9]+ skipped$`. The marker is CONCAT pieces, so that literal is not in the SQL. `mysql --force -v` echoes the statement, and a plain grep of that echo is not a commit. Automation uses `set -o pipefail` and `grep -E`. Exit 0 without the matching line is not success. N counts undo statements that changed exactly one row. A keyed `UPDATE` or `DELETE`, including a no-PK `LIMIT 1` match, must affect exactly one row or the undo rolls back. `--conflict guard` counts 1 row as applied, 0 rows as skipped, and any other count as a rollback. The clean marker prints only when at least one row changed and nothing was skipped. `BINARY(n)` values are written padded to n bytes with 0x00; `VARBINARY`, `BLOB`, and `CHAR` are not. A stream cut after `COMMIT` leaves the undo committed with no marker. An administrator removes leftovers with `DROP DATABASE binlogviz`. A generation that fails writes no script bytes. A copy to a shell redirect that dies mid-write can leave a prefix; that prefix has no commit trailer, and a later `BEGIN` or DDL does not commit it. Known limits are in [docs/concept/limitations.md](https://github.com/Fanduzi/BinlogVisualizer/blob/main/docs/concept/limitations.md): a schema file that marks a real column as generated can still omit that column and exit 0 when the logged values equal a checked expression ([#166](https://github.com/Fanduzi/BinlogVisualizer/issues/166)). A contradiction is refused. A wrong dump that still exits 0 is stopped by the apply guard before any transaction. A client that continues after the error is switched to a read-only session, so later writes fail; disconnect, fix the schema file, and apply again in a new session. If the live column was altered to generated after the incident, the original value cannot be written back. Rows written under a non-strict `sql_mode` (a zero date, or a generated `a/b` with `b` = 0) restore under a strict session: only that statement drops the flag that would reject the stored value ([#180](https://github.com/Fanduzi/BinlogVisualizer/issues/180)). Omitting `--schema-file` still assigns a real generated column and apply can stop at `ERROR 3105`. `ENUM` index 0 drops `TRADITIONAL` with the strict modes for that statement and then restores the saved `sql_mode`, including `sql_mode=TRADITIONAL` ([#168](https://github.com/Fanduzi/BinlogVisualizer/issues/168)). A failed apply commits nothing, so run `binlogviz flashback verify` on the original file again in a new session. Do not resume from a `-- gtid:` block. Applying the same script twice can duplicate rows in a table with no primary key. Keep the script's `SET NAMES`, `SET time_zone`, and `SET SESSION sql_mode` header; without it, `TIMESTAMP` values shift by the session time zone. The steps are in that document.

### When flashback refuses

Flashback exits with exit 6 (kind refused), writes one `Error:` line, and prints no SQL when column names are missing, a before- or after-image is incomplete, a column type cannot be rendered exactly (`FLOAT`, `DOUBLE`, `GEOMETRY`, `VECTOR`, a partial or inexact JSON value, an unknown charset, or missing signedness, collation, or ENUM/SET members), a table definition was seen and cannot be read, `--schema-file` does not match the binlog columns, a generated value contradicts the expression, or the selected range contains DDL. Under a table or schema filter, a DDL in range refuses when any table it names, including a later pair of a `RENAME TABLE` list or a later name of a multi-table `DROP TABLE`, could be a selected table, and refuses when the statement cannot be read completely (ADR 0015). `--sql-context off` is the same refusal: the script is the row values. 
### When nothing is selected

Nothing selected is exit 2 with the same `Error:` line `analyze` uses (`schema/table filter matched no events`, `dml filter matched no events`, or `window matched 0 events`) and empty stdout. Auth-DDL `<secret>` redaction still applies to statement text in `analyze`. Flashback does not print those statements; with no table or schema filter, an auth DDL in the selected range is refused as DDL. Cell values are not redacted. `analyze` text, Markdown, JSON, and HTML are unchanged when you do not run `flashback`.
