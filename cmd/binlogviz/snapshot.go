package binlogviz

import (
	"binlogviz/internal/clierr"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	comparepkg "binlogviz/internal/compare"
	"binlogviz/internal/displaytz"
	"binlogviz/internal/i18n"
	"binlogviz/internal/jsonout"
	snapshotpkg "binlogviz/internal/snapshot"
	"binlogviz/internal/version"
)

type snapshotOptions struct {
	dir    string
	name   string
	format string
}

func newSnapshotCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "snapshot",
		Short: i18n.T("cmd.snapshot.short"),
		Example: `  binlogviz analyze mysql-bin.000001 --format json --snapshot-name incident-listed --snapshot-dir snaps
  binlogviz snapshot list --snapshot-dir snaps
  binlogviz snapshot show incident-listed --snapshot-dir snaps`,
		Run: func(cmd *cobra.Command, args []string) {
			_ = cmd.Help()
		},
	}

	cmd.AddCommand(newSnapshotSaveCommand())
	cmd.AddCommand(newSnapshotListCommand())
	cmd.AddCommand(newSnapshotShowCommand())
	cmd.AddCommand(newSnapshotRenameCommand())
	cmd.AddCommand(newSnapshotDeleteCommand())

	return cmd
}

func newSnapshotSaveCommand() *cobra.Command {
	opts := &snapshotOptions{}

	cmd := &cobra.Command{
		Use:           i18n.T("cmd.snapshot.save.use"),
		Short:         i18n.T("cmd.snapshot.save.short"),
		Example:       `  binlogviz snapshot save analyze.json --name incident-saved --snapshot-dir snaps`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			// #277: a missing --name is a usage error (exit 3), not cobra's
			// untyped required-flag error.
			if opts.name == "" {
				return clierr.Errorf(clierr.KindUsage, "%s", i18n.T("error.snapshotNameRequired"))
			}
			if err := snapshotpkg.ValidateName(opts.name); err != nil {
				return err
			}
			data, err := os.ReadFile(args[0])
			if err != nil {
				return clierr.Errorf(clierr.KindInput, "read snapshot source %s: %w", args[0], err)
			}
			if _, err := comparepkg.DecodeReportJSON(data); err != nil {
				return clierr.Errorf(clierr.KindCorrupt, "decode snapshot source %s: %w", args[0], err)
			}

			normalized, err := normalizeSnapshotReport(data, opts.name, time.Now().UTC())
			if err != nil {
				return clierr.Errorf(clierr.KindCorrupt, "normalize snapshot source %s: %w", args[0], err)
			}

			savedPath, err := snapshotpkg.SaveJSON(opts.dir, opts.name, normalized)
			if err != nil {
				return err
			}
			_, err = fmt.Fprint(infoWriter(cmd.ErrOrStderr()), i18n.Tf("cmd.snapshot.saved", map[string]any{"Name": opts.name, "Path": savedPath}))
			return clierr.Wrap(clierr.KindOutput, err)
		},
	}

	cmd.Flags().StringVar(&opts.name, "name", "", i18n.T("cmd.snapshot.flag.name"))
	cmd.Flags().StringVar(&opts.dir, "snapshot-dir", "", i18n.T("cmd.snapshot.flag.snapshotDir"))

	return cmd
}

func newSnapshotListCommand() *cobra.Command {
	opts := &snapshotOptions{format: "text"}

	cmd := &cobra.Command{
		Use:   "list",
		Short: i18n.T("cmd.snapshot.list.short"),
		Example: `  binlogviz snapshot list --snapshot-dir snaps
  binlogviz snapshot list --format json --snapshot-dir snaps`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			entries, err := snapshotpkg.ListSnapshots(opts.dir)
			if err != nil {
				return err
			}
			entries = displaySnapshotEntries(entries, displaytz.From(cmd.Context()))
			switch opts.format {
			case "text":
				return writeSnapshotListText(cmd.OutOrStdout(), entries)
			case "json":
				resolvedDir, err := snapshotpkg.ResolveSnapshotDir(opts.dir)
				if err != nil {
					return err
				}
				return writeSnapshotJSON(cmd.OutOrStdout(), snapshotListJSON{
					SnapshotDir: resolvedDir,
					Snapshots:   entries,
				})
			default:
				return clierr.Errorf(clierr.KindUsage, "%s", i18n.Tf("error.unsupportedFormat", map[string]any{"Subject": "snapshot list", "Value": opts.format}))
			}
		},
	}

	cmd.Flags().StringVar(&opts.dir, "snapshot-dir", "", i18n.T("cmd.snapshot.flag.snapshotDirLoad"))
	cmd.Flags().StringVar(&opts.format, "format", "text", i18n.T("cmd.snapshot.flag.listFormat"))
	return cmd
}

func newSnapshotShowCommand() *cobra.Command {
	opts := &snapshotOptions{format: "text"}

	cmd := &cobra.Command{
		Use:   i18n.T("cmd.snapshot.show.use"),
		Short: i18n.T("cmd.snapshot.show.short"),
		Example: `  binlogviz snapshot show incident-current --snapshot-dir snaps
  binlogviz snapshot show incident-current --format json --snapshot-dir snaps`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			switch opts.format {
			case "text", "json":
			default:
				return clierr.Errorf(clierr.KindUsage, "%s", i18n.Tf("error.unsupportedFormat", map[string]any{"Subject": "snapshot show", "Value": opts.format}))
			}

			desc, err := snapshotpkg.DescribeSnapshot(opts.dir, args[0])
			if err != nil {
				return err
			}
			desc = displaySnapshotDescriptor(desc, displaytz.From(cmd.Context()))
			switch opts.format {
			case "text":
				for _, line := range buildSnapshotShowLines(desc) {
					if _, err := fmt.Fprintln(cmd.OutOrStdout(), line); err != nil {
						return clierr.Wrap(clierr.KindOutput, err)
					}
				}
				return nil
			case "json":
				return writeSnapshotJSON(cmd.OutOrStdout(), snapshotShowJSON{Snapshot: desc})
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&opts.dir, "snapshot-dir", "", i18n.T("cmd.snapshot.flag.snapshotDirLoad"))
	cmd.Flags().StringVar(&opts.format, "format", "text", i18n.T("cmd.snapshot.flag.showFormat"))
	return cmd
}

func newSnapshotRenameCommand() *cobra.Command {
	opts := &snapshotOptions{}

	cmd := &cobra.Command{
		Use:           i18n.T("cmd.snapshot.rename.use"),
		Short:         i18n.T("cmd.snapshot.rename.short"),
		Example:       `  binlogviz snapshot rename incident-current incident-renamed --snapshot-dir snaps`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			newPath, err := snapshotpkg.RenameSnapshot(opts.dir, args[0], args[1])
			if err != nil {
				return err
			}
			_, err = fmt.Fprint(infoWriter(cmd.ErrOrStderr()), i18n.Tf("cmd.snapshot.renamed", map[string]any{"Old": args[0], "New": args[1], "Path": newPath}))
			return clierr.Wrap(clierr.KindOutput, err)
		},
	}

	cmd.Flags().StringVar(&opts.dir, "snapshot-dir", "", i18n.T("cmd.snapshot.flag.snapshotDirLoad"))
	return cmd
}

func newSnapshotDeleteCommand() *cobra.Command {
	opts := &snapshotOptions{}

	cmd := &cobra.Command{
		Use:           i18n.T("cmd.snapshot.delete.use"),
		Short:         i18n.T("cmd.snapshot.delete.short"),
		Example:       `  binlogviz snapshot delete incident-current --snapshot-dir snaps`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			deletedPath, err := snapshotpkg.DeleteSnapshot(opts.dir, args[0])
			if err != nil {
				return err
			}
			_, err = fmt.Fprint(infoWriter(cmd.ErrOrStderr()), i18n.Tf("cmd.snapshot.deleted", map[string]any{"Name": args[0], "Path": deletedPath}))
			return clierr.Wrap(clierr.KindOutput, err)
		},
	}

	cmd.Flags().StringVar(&opts.dir, "snapshot-dir", "", i18n.T("cmd.snapshot.flag.snapshotDirLoad"))
	return cmd
}

func normalizeSnapshotReport(data []byte, name string, now time.Time) ([]byte, error) {
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, err
	}

	snapshot := map[string]any{}
	if existing, ok := payload["snapshot"].(map[string]any); ok {
		snapshot = existing
	}

	snapshot["name"] = name
	if strings.TrimSpace(asString(snapshot["label"])) == "" {
		snapshot["label"] = name
	}
	snapshot["created_at"] = now.Format(time.RFC3339)
	snapshot["binlogviz_version"] = version.Version
	if strings.TrimSpace(asString(snapshot["input_mode"])) == "" {
		snapshot["input_mode"] = "imported"
	}
	if _, ok := snapshot["input"].(map[string]any); !ok {
		snapshot["input"] = map[string]any{
			"files":    []any{},
			"from_dir": "",
			"prefix":   "",
		}
	}
	if _, ok := snapshot["filters"].(map[string]any); !ok {
		snapshot["filters"] = map[string]any{
			"include_schema": []any{},
			"exclude_schema": []any{},
			"include_table":  []any{},
			"exclude_table":  []any{},
		}
	}
	if _, ok := snapshot["window"].(map[string]any); !ok {
		snapshot["window"] = deriveSnapshotWindow(payload["summary"])
	}

	payload["snapshot"] = snapshot
	// A report rendered with --tz carries numeric offsets. The file other
	// commands read later stays UTC (ADR 0017), same as --snapshot-name.
	rewriteSnapshotTimesUTC(payload)
	return json.MarshalIndent(payload, "", "  ")
}

// rewriteSnapshotTimesUTC rewrites every RFC3339 timestamp in the document
// to UTC with a Z suffix. Other strings, including row cells, stay as stored.
// A field counts as a timestamp by its key — timestamp itself, or a name
// ending in _time, _at, or _minute — so an RFC3339-looking workload_id or
// any other free string keeps its spelling.
func rewriteSnapshotTimesUTC(v any) {
	rewriteSnapshotTimeValue(v, "")
}

func rewriteSnapshotTimeValue(v any, key string) {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			if s, ok := child.(string); ok {
				if isSnapshotTimeKey(k) {
					if utc, ok := utcTimestamp(s); ok {
						x[k] = utc
					}
				}
				continue
			}
			rewriteSnapshotTimeValue(child, k)
		}
	case []any:
		for i, child := range x {
			if s, ok := child.(string); ok {
				if isSnapshotTimeKey(key) {
					if utc, ok := utcTimestamp(s); ok {
						x[i] = utc
					}
				}
				continue
			}
			rewriteSnapshotTimeValue(child, key)
		}
	}
}

func isSnapshotTimeKey(key string) bool {
	return key == "timestamp" ||
		key == "minute" ||
		strings.HasSuffix(key, "_time") ||
		strings.HasSuffix(key, "_at") ||
		strings.HasSuffix(key, "_minute")
}

func utcTimestamp(value string) (string, bool) {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		parsed, err = time.Parse(time.RFC3339, value)
		if err != nil {
			return "", false
		}
	}
	if strings.Contains(value, ".") {
		return parsed.UTC().Format(time.RFC3339Nano), true
	}
	return parsed.UTC().Format(time.RFC3339), true
}

func deriveSnapshotWindow(summaryValue any) map[string]any {
	window := map[string]any{
		"start_time": "",
		"end_time":   "",
	}
	summary, ok := summaryValue.(map[string]any)
	if !ok {
		return window
	}
	window["start_time"] = asString(summary["start_time"])
	window["end_time"] = asString(summary["end_time"])
	return window
}

func asString(value any) string {
	s, _ := value.(string)
	return s
}

func buildSnapshotShowLines(desc snapshotpkg.Descriptor) []string {
	lines := []string{
		i18n.Tf("cmd.snapshot.show.name", map[string]any{"Value": desc.Name}),
		i18n.Tf("cmd.snapshot.show.path", map[string]any{"Value": desc.Path}),
	}
	if desc.Label != "" {
		lines = append(lines, i18n.Tf("cmd.snapshot.show.label", map[string]any{"Value": desc.Label}))
	}
	if desc.CreatedAt != "" {
		lines = append(lines, i18n.Tf("cmd.snapshot.show.createdAt", map[string]any{"Value": desc.CreatedAt}))
	}
	if desc.BinlogvizVersion != "" {
		lines = append(lines, i18n.Tf("cmd.snapshot.show.binlogvizVersion", map[string]any{"Value": desc.BinlogvizVersion}))
	}
	if desc.InputMode != "" {
		lines = append(lines, i18n.Tf("cmd.snapshot.show.inputMode", map[string]any{"Value": desc.InputMode}))
	}
	if source := formatSnapshotSource(desc.Input); source != "" {
		lines = append(lines, i18n.Tf("cmd.snapshot.show.inputSource", map[string]any{"Value": source}))
	}
	if filters := formatSnapshotFilters(desc.Filters); filters != "" {
		lines = append(lines, i18n.Tf("cmd.snapshot.show.filters", map[string]any{"Value": filters}))
	}
	lines = append(lines,
		i18n.Tf("cmd.snapshot.show.totalTransactions", map[string]any{"Value": desc.Summary.TotalTransactions}),
		i18n.Tf("cmd.snapshot.show.totalRows", map[string]any{"Value": desc.Summary.TotalRows}),
		i18n.Tf("cmd.snapshot.show.totalEvents", map[string]any{"Value": desc.Summary.TotalEvents}),
		i18n.Tf("cmd.snapshot.show.warnings", map[string]any{"Value": desc.Warnings}),
	)
	return lines
}

// snapshotListJSON is snapshot list --format json. Field order matches the
// alphabetical order encoding/json used when this object was a map.
type snapshotListJSON struct {
	SnapshotDir string              `json:"snapshot_dir"`
	Snapshots   []snapshotpkg.Entry `json:"snapshots"`
}

// snapshotShowJSON is snapshot show --format json.
type snapshotShowJSON struct {
	Snapshot snapshotpkg.Descriptor `json:"snapshot"`
}

// displaySnapshotEntries rewrites stored RFC3339 timestamps for display.
// A nil location returns the same slice, so the default JSON stays byte-identical.
func displaySnapshotEntries(entries []snapshotpkg.Entry, loc *time.Location) []snapshotpkg.Entry {
	if loc == nil || loc == time.UTC {
		return entries
	}
	out := append([]snapshotpkg.Entry(nil), entries...)
	for i := range out {
		out[i].CreatedAt = displaytz.Stored(out[i].CreatedAt, loc)
		out[i].Window.StartTime = displaytz.Stored(out[i].Window.StartTime, loc)
		out[i].Window.EndTime = displaytz.Stored(out[i].Window.EndTime, loc)
	}
	return out
}

func displaySnapshotDescriptor(desc snapshotpkg.Descriptor, loc *time.Location) snapshotpkg.Descriptor {
	if loc == nil || loc == time.UTC {
		return desc
	}
	desc.CreatedAt = displaytz.Stored(desc.CreatedAt, loc)
	desc.Window.StartTime = displaytz.Stored(desc.Window.StartTime, loc)
	desc.Window.EndTime = displaytz.Stored(desc.Window.EndTime, loc)
	return desc
}

func writeSnapshotJSON(out io.Writer, payload any) error {
	data, err := jsonout.Marshal(snapshotSchemaVersion, payload)
	if err != nil {
		return clierr.Wrap(clierr.KindOutput, err)
	}
	_, err = fmt.Fprintln(out, string(data))
	return clierr.Wrap(clierr.KindOutput, err)
}

func writeSnapshotListText(out io.Writer, entries []snapshotpkg.Entry) error {
	tw := tabwriter.NewWriter(outputErrWriter{w: out}, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, i18n.T("cmd.snapshot.listHeader")); err != nil {
		return clierr.Wrap(clierr.KindOutput, err)
	}
	for _, entry := range entries {
		if _, err := fmt.Fprintf(
			tw,
			"%s\t%s\t%s\t%s\t%s\t%s\n",
			entry.Name,
			orDash(entry.Label),
			orDash(entry.CreatedAt),
			orDash(entry.InputMode),
			formatSnapshotWindow(entry.Window),
			formatListDiagnostics(entry.DiagnosticsMode),
		); err != nil {
			return clierr.Wrap(clierr.KindOutput, err)
		}
	}
	return clierr.Wrap(clierr.KindOutput, tw.Flush())
}

func formatSnapshotSource(input snapshotpkg.Input) string {
	parts := make([]string, 0, 3)
	if len(input.Files) > 0 {
		parts = append(parts, fmt.Sprintf("files=%d", len(input.Files)))
	}
	if input.FromDir != "" {
		parts = append(parts, "from_dir="+input.FromDir)
	}
	if input.Prefix != "" {
		parts = append(parts, "prefix="+input.Prefix)
	}
	return strings.Join(parts, " ")
}

func formatSnapshotFilters(filters snapshotpkg.Filters) string {
	parts := make([]string, 0, 4)
	if len(filters.IncludeSchemas) > 0 {
		parts = append(parts, "include_schema="+strings.Join(filters.IncludeSchemas, ","))
	}
	if len(filters.ExcludeSchemas) > 0 {
		parts = append(parts, "exclude_schema="+strings.Join(filters.ExcludeSchemas, ","))
	}
	if len(filters.IncludeTables) > 0 {
		parts = append(parts, "include_table="+strings.Join(filters.IncludeTables, ","))
	}
	if len(filters.ExcludeTables) > 0 {
		parts = append(parts, "exclude_table="+strings.Join(filters.ExcludeTables, ","))
	}
	if len(filters.DML) > 0 {
		parts = append(parts, "dml="+strings.Join(filters.DML, ","))
	}
	slices.Sort(parts)
	return strings.Join(parts, " ")
}

func formatSnapshotWindow(window snapshotpkg.Window) string {
	start := strings.TrimSpace(window.StartTime)
	end := strings.TrimSpace(window.EndTime)
	switch {
	case start != "" && end != "":
		return start + " -> " + end
	case start != "":
		return start
	case end != "":
		return end
	default:
		return "-"
	}
}

func formatListDiagnostics(mode *string) string {
	if mode == nil {
		return "-"
	}
	if *mode == "" {
		return i18n.T("cmd.snapshot.emptyDiagnostics")
	}
	return *mode
}

func orDash(value string) string {
	if strings.TrimSpace(value) == "" {
		return "-"
	}
	return value
}
