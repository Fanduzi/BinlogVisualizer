# Security Policy

## Supported Versions

Security fixes are only guaranteed for the latest tagged release on the [GitHub Releases](https://github.com/Fanduzi/BinlogVisualizer/releases) page. That release is currently [`v0.23.12`](https://github.com/Fanduzi/BinlogVisualizer/releases/tag/v0.23.12).

Older tags may remain visible for historical reasons, but they should not be treated as supported production releases.

## Reporting a Vulnerability

If you believe you have found a security issue in BinlogViz:

1. Do not open a public GitHub issue with full exploit details.
2. Contact the maintainer privately first.
3. Include:
   - affected version or commit
   - operating system and architecture
   - reproduction steps
   - impact assessment
   - any suggested mitigation, if available

If no dedicated security contact channel is published yet, use the repository owner contact path and clearly mark the message as a security report.

## Scope Notes

BinlogViz is a local CLI tool for offline binlog analysis. The main security-sensitive areas are:

- parsing untrusted binlog files
- temporary local spill files during analysis and recovery
- optional SQL context in rendered output
- installation and release artifact verification

Users should:

- verify release checksums before running downloaded binaries
- treat generated reports and JSON output as potentially sensitive if SQL context is enabled
- handle archived stderr logs carefully because they may still contain runtime context such as resolved file lists, progress history, and error details
