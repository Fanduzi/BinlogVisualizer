# ADR 0034: Flashback apply on MariaDB

Accepted 2026-12-09. Tracks #523 and supersedes ADR 0016 for scripts generated from MariaDB binlogs. The atomic apply guarantees in [ADR 0014](0014-flashback-no-partial-commit.md) apply to InnoDB on both server families.

## Decision

Flashback selects its SQL dialect from the binlog's server flavor. MySQL output remains byte-identical. MariaDB output uses the same three procedure modes and client result lines. The `plan_version` remains 2 and the JSON `schema_version` remains 1. Flashback no longer emits `mariadb_apply_unsupported`. Existing generation refusals still apply, including incomplete images for generated columns on MariaDB 11.8 even with `binlog_row_image=FULL`.

Each dialect checks `@@version` immediately after stripping the apply-sensitive SQL modes. On the wrong server family, the script records the failure and raises ERROR 1231 before undoing any row. The error for a MariaDB script sent to MySQL is `binlogviz: MariaDB flashback script cannot be applied on MySQL; no rows were changed`. With `--force`, the client may reach routine setup and cleanup, but the poisoned flag prevents the undo from committing.

### MariaDB procedure and client checks

- Mode 0 runs the prepared statement only when this invocation started its XA and the applied flag is still 1. Its exception handler reads plain `GET DIAGNOSTICS` for the condition count, then captures `MYSQL_ERRNO`, `RETURNED_SQLSTATE`, and `MESSAGE_TEXT` from available conditions. It keeps the first real error and poisons the run. Statement-local `sql_mode`, the `E`/`G`/`T` row-count rules, and applied and skipped counts use the shared procedure body.
- Mode 1 starts the XA with the script's token. An `EXIT` handler skips the assignment that would otherwise mark a failed `XA START` as successful. The session switches to read-only when the start failed.
- Mode 2 uses `XA END` and `XA COMMIT ... ONE PHASE` only when the seal matched, the applied flag is 1, and the client requested commit. Otherwise it ends and rolls back the XA. The client checks the finish `CALL` before dropping the routine and printing the result.

MariaDB uses `SET @binlogviz_applied = IF(@binlogviz_applied <=> 1 AND @@error_count = 0, 1, 0);` after each piece and directly after the server statements inside the routine setup. A later successful statement leaves a prior failure recorded. The client's error line carries the errno for a statement the procedure could not handle, such as a privilege denial before `XA START`. The procedure supplies the errno for an undo error, and the finish restores `sql_mode` and `sql_notes` before signaling failure with ERROR 1231. The published file always requests rollback and ends with the no-commit error.

### Seal and compatibility

The MariaDB digest starts in the `binlogviz-flashback-v1-mariadb` domain. Its initialization also clears the previous apply's counters and diagnostics so a new run can use the same client session. `verify` reads the dialect from this initialization and requires its exact check lines and trailer. Changing the initialization and replacing every check line still invalidates the digest. The original MySQL initialization and legacy `old_format` detection continue to work.

`CopyApply` validates the published suffix, rewrites the routine to a per-invocation nonce, and recomputes the seal using that dialect. The XA identifier stays the original token. The published SQL and the output of `verify` use `DELIMITER` and require a compatible client such as `mariadb` or `mysql`.

## Live evidence

Probed with real Docker servers `mariadb:10.11.20` and `mariadb:11.8.10` using `ROW` format and `FULL` images and metadata.

| Probe | Result on both versions |
|---|---|
| Missing table at `PREPARE`, duplicate key at `EXECUTE` | The handler read 1146 (`42S02`) and 1062 (`23000`) respectively as condition 1. Reading `NUMBER` first preserved the condition. Later 1243 errors after a failed prepare did not replace the first error. |
| Diagnostics after a clean statement | `GET DIAGNOSTICS ... NUMBER` does not raise 1758. `GET DIAGNOSTICS CONDITION 1` on an empty diagnostics area leaves its target variables unchanged and records 1758, poisoning a subsequent `@@error_count` check. |
| Failed create database, drop procedure, create procedure, and `CALL` | The following statement read a nonzero `@@error_count`. The sticky check left the flag at 0 after subsequent success. `sql_notes=0` suppresses the normal setup notes. |
| `SET SESSION sql_mode = 'ERROR 1062: duplicate key'` | ERROR 1231 includes the rejected value and leaves the previous mode active. |
| Active XA followed by `BEGIN`, DDL, or another apply | ERROR 1399 and the open undo rolled back on disconnect. A duplicate XA start left the competing client's session read-only. |

The live tests passed with zero skips on both releases. They captured a real binlog and checked clean and guarded round trips, exact commit and skip counts, rollback and nonce cleanup after statement failures, a denied routine grant under `--force`, a cut stream and subsequent statements in the same session, and a generated-column mismatch that left the session read-only. MySQL scripts stopped on both MariaDB versions. The reverse check also raised ERROR 1231 with zero row changes on MySQL 8.4.10, with and without `--force`. CI repeats the MariaDB matrix against both pinned patch tags and fails on a skipped or missing test.

The grant and engine boundaries remain those of ADR 0014. Apply in one session using `binlogviz flashback verify flashback.sql | mariadb`, and check the result lines if the client uses `--force`.
