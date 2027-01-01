# Input Discovery Reference

This document defines how BinlogViz resolves binlog files when you use discovery mode.

## Discovery Mode Contract

Use discovery mode with `--from-dir` plus exactly one selector:

```bash
binlogviz analyze --from-dir DIR --prefix PREFIX
binlogviz analyze --from-dir DIR --index-file binlog.index
```

Requirements:

- `--from-dir` supplies the directory to scan.
- `--prefix` supplies the filename prefix that matching files must start with.
- `--index-file` supplies a server binlog index manifest inside `--from-dir`. Entries resolve relative to the directory, read in listed order — a rotated-away or missing entry fails the command rather than silently dropping part of the history. Every entry must resolve to a file inside `--from-dir`: `..` traversal, absolute paths to elsewhere, and in-dir symlinks whose target escapes are refused (absolute paths inside the directory are allowed); an entry that names the index itself or repeats an earlier file by any spelling — `x`/`./x`, absolute, symlink alias, or hardlink — is refused rather than clamping or double-reading. `CRLF` endings, blank lines, and `./` prefixes are accepted. It cannot be combined with `--prefix`.
- Exactly one of `--prefix` or `--index-file` is required with `--from-dir`.
- Discovery mode cannot be combined with positional binlog file arguments.
- Discovery mode cannot be combined with remote mode (`--host`).

If you already know the exact files you want, use positional file mode instead. If the files cannot be copied at all, use remote mode — see "Remote mode" below.

## Matching Rules

BinlogViz scans only the immediate entries under `DIR` and applies these rules to each entry:

1. Directories are excluded.
2. Symlinks are excluded.
3. The filename must start with `PREFIX`.
4. A `PREFIX` that equals the filename selects that file only.
5. Otherwise an optional single archive extension (`.gz` or `.zst`) is stripped, and the suffix after `PREFIX` must be non-empty digits, optionally with a single `.` immediately after `PREFIX`.

That means `--prefix mysql-bin` and `--prefix mysql-bin.` both match `mysql-bin.000008`, `mysql-bin.000008.gz`, and `mysql-bin.000008.zst` (the form produced by `log_bin_basename` and archived rotations). `--prefix mysql-bin.000008` matches only `mysql-bin.000008`. For one file, pass the path as a positional argument.

Discovery accepts names such as:

- `mysql-bin.000123`
- `mysql-bin.000123.gz`
- `mysql-bin.000124.zst`

And excludes names such as:

- `mysql-bin.` because the suffix is empty
- `mysql-bin.gz` / `mysql-bin.zst` because there is no numeric suffix
- `mysql-bin.index` / `mysql-bin.index.gz` because the suffix is not numeric
- `mysql-bin.000123.tmp` / `mysql-bin.000123.tar.gz` / `mysql-bin.000123.gz.zst` because the suffix is not digits plus a single `.gz`/`.zst` extension
- `relay-bin.000123` because the prefix does not match

`--prefix relay-bin` does match relay logs (`relay-bin.000123`) the same way `mysql-bin` matches binary logs, and a `relay-log.index` works under `--index-file` — a relay log is a valid input while it exists, though the server purges relay files as soon as they are applied, so in practice they are only readable in transit or on a stopped replica.

## Numeric Suffix Matching

The portion after the prefix is parsed as a base-10 integer.

For example, with `--prefix mysql-bin.`:

- `mysql-bin.9` matches with suffix `9`
- `mysql-bin.010` matches with suffix `010`
- `mysql-bin.000123` matches with suffix `000123`

The numeric-only rule is what makes discovery suitable for ordered MySQL-style binlog sequences.

## Ordering Rules

After matching, BinlogViz sorts the files before analysis.

Primary rule:

- Files are ordered by the parsed numeric suffix in ascending order.

This avoids lexical ordering mistakes such as placing `mysql-bin.10` before `mysql-bin.2`.

Duplicate-sequence rule:

- If two matched files share the same numeric sequence value (for example `mysql-bin.000042` alongside `mysql-bin.000042.gz`, `mysql-bin.000042.gz` alongside `mysql-bin.000042.zst`, or `mysql-bin.42` alongside `mysql-bin.000042.gz`), discovery refuses with an `input` error (exit 4, `details.reason: "duplicate_sequence"`) naming both files instead of double-counting or silently dropping one copy. Remove or separate the duplicate, or pass explicit file paths or `--index-file`.

The resolved paths are then passed to the analysis pipeline in that final order.

## Resolved File Reporting

When discovery succeeds, BinlogViz prints the ordered file list to `stderr` before parsing starts:

```text
Resolved binlog files:
- /var/lib/mysql/mysql-bin.000123
- /var/lib/mysql/mysql-bin.000124
```

This helps operators verify exactly which files will be analyzed while keeping `stdout` available for text or JSON report output.

## Remote Mode

Remote mode is `analyze`'s fourth input mode, selected by `--host`: instead of resolving local files, BinlogViz connects to a live MySQL or MariaDB server as a pseudo-replica and streams events from `COM_BINLOG_DUMP` (or the GTID form). It is mutually exclusive with every local input mode — positional files, stdin `-`, and all discovery flags — and with the local `--start-position`/`--stop-position` selectors; remote reads use `--start-file`/`--start-pos` or `--start-gtid` instead.

The stream is bounded: the server-side `SHOW BINARY LOGS` list probed at connect time defines the last file and its size, so a report never races newly written data. The report's file coverage comes from that manifest: files before `--start-file` are reported as skipped, the rest selected, each labeled `remote://host:port/<name>`.

For the flag list, start-point semantics, TLS modes, credentials, and error contract, see "Remote mode" in the [CLI Reference](cli.md#remote-mode).

## Invalid Usage

BinlogViz rejects these discovery-related input combinations:

### Mixed input modes

You cannot combine positional files with discovery flags.

```bash
binlogviz analyze mysql-bin.000123 --from-dir /var/lib/mysql --prefix mysql-bin.
```

This fails with:

```text
cannot combine positional binlog files with --from-dir/--prefix
```

### Incomplete discovery mode

You cannot provide only one of the two discovery flags.

```bash
binlogviz analyze --from-dir /var/lib/mysql
binlogviz analyze --prefix mysql-bin.
```

These fail with:

```text
--from-dir and --prefix must be provided together
```

### No matches

If the directory can be read but no entries satisfy the matching rules, the command fails.

Representative error:

```text
no matching binlog files found under /var/lib/mysql with prefix "mysql-bin."
```

## Operator Guidance

Use discovery mode when:

- the binlog files are stored together in one directory
- the sequence follows a stable numeric naming scheme
- you want BinlogViz to determine the ordered input list for you

Use positional file mode when:

- you need a hand-picked subset
- the files do not share one numeric-prefix contract
- you want shell expansion or explicit per-file control

Use remote mode when:

- the binlog files cannot be copied to this machine (managed databases, permission or space limits)
- you want to read straight from the server like `mysqlbinlog -R` does
