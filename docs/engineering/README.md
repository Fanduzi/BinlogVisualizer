# Engineering records

This folder is the project's own paper trail. It is not documentation for people who use
BinlogViz — those pages live one level up, indexed in [docs/README.md](../README.md).

| Folder or file | What it holds |
|---|---|
| [ADR directory](../adr/) | Architecture decision records and the context for each decision |
| [Development standards](../development/) | Coding standards and the size and complexity limits |
| `plans/` | Tracked implementation plans |
| `superpowers/` | Design specs and long-form plans for the report redesign |
| `agents/` | Issue-tracker and triage conventions and the domain glossary |
| `production-readiness.md` | The production checklist and which items are met |
| `large-input-baseline.md` | The time and memory gate for large inputs, and how it is measured |
| `gtid-filter-streaming.md` | Why GTID filtering is decided at the group's first event |
| `CODE_SMELLS.md` | Known structural debt, with the reason it is still there |
| `architecture-review-2026-09-06.html` | A dated review snapshot |

Two rules keep this folder honest:

- Paths and version numbers in a dated plan describe the tree at the time it was written.
- A live document (a checklist, a baseline, a standard) is updated with the code that
  changes it, the same as the reference pages.
