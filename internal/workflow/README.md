# Workflow Package

Orchestration primitives for `binlogviz workflow run <plan.yaml>`, `binlogviz workflow resume <output_dir>`, and workflow inspection/cleanup commands such as `workflow status` and `workflow clean`.

## Files

| File | Responsibility |
|------|----------------|
| `plan.go` | YAML plan schema and decoder. |
| `validate.go` | Structural and cross-reference validation rules. |
| `layout.go` | Deterministic artifact directory and file path helpers. |
| `manifest.go` | Manifest and step-record structs plus JSON serialization. |
| `index.go` | Workflow index HTML renderer built from manifest data. |
| `resume.go` | Resume planner: selector parsing, manifest validation, resume plan builder. |
| `describe.go` | Static workflow preview model and deterministic description builder. |
| `planref.go` | Plan-path trust validation: ensures `manifest.plan_path` resolves inside the workflow root before opening. |
| `status.go` | Read-only runtime status model, artifact existence inspection, and dry resume preview builder. |
| `clean.go` | Orphan discovery and apply-mode deletion for workflow-generated artifacts plus opt-in snapshot cleanup. Gate: `CheckCleanTrust`, latest run `success` (`run_not_successful`), ledger present (`no_ledger` unless Force). Deletes only ledger-attributed files whose sha256 matches; others are `kept_orphans` (Force deletes unattributed outputs of recorded kinds, never snapshots). Kind dirs must be real dirs (`trust_boundary`); the snapshot dir comes from the caller (`snapshot_dir_mismatch`); `ApplyClean` preflights both sides, then moves with `TrashFile` only. |
| `ledger.go` | Append-only `ledger.jsonl` of every file a run wrote (path, kind, step, run id, sha256); `Attributed` answers whether the workflow wrote exactly these bytes Paths are relative only; absolute/`..`/malformed entries are 5 `untrusted_ledger` (ADR 0009 §8). |
| `safefs.go` | The only deletion primitive: `TrashFile(root, rel, id)` rejects absolute/`..`/hidden paths and symlinks at every component and renames into `<root>/.trash/<id>/` inside `os.Root`; also `PrepareTrash` (the same checks without moving, used to preflight every target), `CheckKindDir`, `IsPlainFile`. Guarded by `TestWorkflowDeletesOnlyThroughPrimitive`. |
| `lock.go`, `lock_unix.go`, `lock_other.go` | `LockDir`: exclusive `flock` on `<root>/.lock` on Unix; non-Unix uses an exclusive lock file and removes it on release. A conflict is 6 `locked`. |
| `trust.go` | Manifest trust gate (ADR 0009 §8): `CheckManifestIntegrity` (missing workflow_name is corrupt 5, newer manifest_version is 9) and `CheckCleanTrust` (no recorded steps while artifacts exist is refused 6, then `CheckArtifactVersions`); both carry `details.reason: untrusted_manifest`. |
| `artifact_version.go` | `CheckArtifactVersions` (ADR 0010): a recorded compare/trend JSON artifact whose `schema_version` is not an integer in 1..`compare.SchemaVersion`/`trend.SchemaVersion` is 9 `unsupported_artifact_version` (details: artifact, step_kind, step_name, schema_version, supported_version); no key is a pre-ADR artifact and passes. Called by `BuildStatus`, `CheckCleanTrust` and `workflow resume`. |
| `export.go` | Manifest-driven, read-only export bundle assembly and deterministic zip archive writing; success requires ZIP and file finalization. |

## Manifest Versioning

The manifest uses an explicit `manifest_version` field. The current version is **2**.

| Version | Changes |
|---------|---------|
| 2 | Added `manifest_version`, `mode`, `attempt`, `plan_sha256`, `resolved_input_files`, `snapshot_dir` fields; added `execution` field to `StepRecord`. |

### Resume-Safe Metadata (v2)

These fields enable safe resume and partial rerun:

| Field | Purpose |
|-------|---------|
| `manifest_version` | Schema version for forward-compatible parsing. |
| `mode` | `"run"` for fresh execution, `"resume"` for partial rerun. |
| `attempt` | Monotonically increasing attempt counter (1-based). |
| `plan_sha256` | SHA-256 of the plan YAML; resume refuses if the plan changed. |
| `resolved_input_files` | Discovered input file paths; reused on resume without re-discovery. |
| `snapshot_dir` | Snapshot storage directory override. |

### Step Execution Labels

Each `StepRecord` carries an `execution` field:

| Value | Meaning |
|-------|---------|
| `"executed"` | Step ran during this attempt. |
| `"reused"` | Step output was reused from a previous attempt. |

## Plan-Path Trust Boundary

`workflow run` persists a rooted `plan.yaml` copy inside the workflow root. `workflow status` and `workflow resume` trust only workflow-local rooted plan references.

- `plan_path` must resolve inside `<output_dir>`
- `plan_path` must not escape via `..`
- `plan_path` must not escape via symlink resolution
- Untrusted `plan_path` values are rejected before file open

### Status Behavior

When `plan_path` is untrusted:
- The command still succeeds (read-only)
- `resumable` becomes `false`
- `resume_error` explains the trust-boundary failure
- The command does not open or parse the external plan file

### Resume Behavior

When `plan_path` is untrusted:
- The command fails before opening the plan
- No rerun planning happens
- No workflow files are rewritten

## Exports

- `LoadPlan(io.Reader) (Plan, error)` — Decodes and validates a YAML workflow plan.
- `ValidatePlan(Plan) error` — Checks structural and cross-reference rules, including duplicate window, compare-job, and trend-job names.
- `PlanInputWarnings(Plan) []string` — Non-fatal warnings for placeholder or missing `defaults.input.from_dir`.
- `ArtifactPath(root, kind, name, format string) string` — Resolves deterministic artifact file paths.
- `BuildDescriptionIn(plan Plan, loc *time.Location) Description` — Builds a static workflow preview from plan-only data using deterministic artifact naming, with a display zone for window times; a nil zone keeps the UTC `Z` spelling.
- `Description` / `WindowDescription` / `CompareDescription` / `TrendDescription` — Structured static preview model for text/json rendering.
- `BuildStatus(outputDir string, manifest Manifest, plan *Plan) (Status, error)` — Builds a read-only runtime inspection model from manifest data, artifact presence checks, and dry resume planning.
- `Status` / `StepStatus` / `ArtifactStatus` / `ResumePreviewStep` — Structured runtime status model for text/json rendering.
- `DiscoverCleanCandidatesWithOptions(outputDir string, manifest Manifest, opts CleanOptions) (CleanResult, error)` — Discovers orphaned workflow-generated artifacts and optional snapshot JSON files using the manifest as the source of truth; `opts.Force` decides what an unlisted artifact of a recorded step kind may delete.
- `ApplyClean(result CleanResult) CleanResult` — Applies best-effort deletion for discovered cleanup candidates and records deleted/skipped paths.
- `CleanOptions` / `CleanResult` / `CleanCounts` — Structured cleanup model for text/json rendering and apply-mode summaries.
- `BuildExport(outputDir string, manifest Manifest, opts ExportOptions) (ExportResult, error)` — Builds a manifest-driven, read-only export bundle including `manifest.json`, manifest-declared artifacts, optional `index.html`, `plan.yaml` only when `manifest.plan_path` stays inside the workflow root, still matches `manifest.plan_sha256`, and still parses as the recorded workflow metadata, plus opt-in referenced snapshots.
- `WriteExportArchive(path string, result ExportResult) error` — Writes deterministic zip output with stable entry ordering, fixed timestamps, normalized file permissions, and output-path rejection when the archive target is inside the workflow root.
- `ExportOptions` / `ExportResult` / `ExportEntry` — Structured export model for text/json rendering and archive writing.
- `EnsureLayout(root string) error` — Creates the analyze/compare/trend directory tree.
- `Manifest` / `StepRecord` — Manifest structs.
- `WriteManifest(path string, m Manifest) error` — Writes manifest.json.
- `RenderIndex(input IndexInput) (string, error)` — Renders a self-contained HTML workflow index page from manifest data.
- `IndexInput` — Renderer input holding the output root and manifest.

### Resume Planner

Exported from `resume.go`:

- `RerunSelector` — Parsed `kind:name` step selector.
- `PlannedStep` — A step with a resolved execution decision (execute or reuse) and reason.
- `ResumePlan` — Full plan listing steps to execute and reuse, plus updated manifest.
- `ParseRerunSelectors(plan Plan, raw []string) ([]RerunSelector, error)` — Parses `--rerun kind:name` flags and validates against plan.
- `ValidateResumableManifest(m Manifest, outputDir string, planPath string, planSHA256 string) error` — Checks manifest is resumable (v2, trust-boundary validation, matching plan hash, has input files).
- `ValidateWorkflowPlanPath(outputDir string, planPath string) (string, error)` — Validates that `planPath` resolves to the trusted workflow-local rooted `plan.yaml`, rejects outside-root/symlink-escaped/nested/renamed paths, and returns the canonical absolute path for subsequent file operations.
- `BuildResumePlan(plan Plan, m Manifest, selectors []string, outputDir string, snapshotDir string) (ResumePlan, error)` — Builds dependency-aware step list with invalidation propagation. Returns `ErrNothingToResume` when every step already succeeded with intact artifacts and no `--rerun` selector was given.
- `ErrNothingToResume` — Sentinel for a successful root with nothing left to execute.

## Dependencies

- Upstream: `internal/clierr`, `internal/compare`, `internal/displaytz`, `internal/trend`, and the YAML decoder.
- Downstream: `cmd/binlogviz` orchestrates workflow execution and inspection.

## Update Rule

If plan fields, validation rules, layout conventions, manifest fields, or resume planner exports change, update this file in the same change.
