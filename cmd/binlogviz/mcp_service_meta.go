package binlogviz

import (
	"context"
	"os"
	"path"
	"strings"
	"time"

	"binlogviz/internal/clierr"
	comparepkg "binlogviz/internal/compare"
	"binlogviz/internal/displaytz"
	"binlogviz/internal/i18n"
	"binlogviz/internal/jsonout"
	"binlogviz/internal/mcpserver"
	"binlogviz/internal/redact"
	snapshotpkg "binlogviz/internal/snapshot"
	trendpkg "binlogviz/internal/trend"
	"binlogviz/internal/workflow"
)

func (mcpBackend) CompareReports(_ context.Context, in mcpserver.CompareReportsInput) (mcpserver.ToolOutput, error) {
	var current, baseline comparepkg.InputReport
	var err error
	if strings.TrimSpace(in.CurrentSnapshot) != "" {
		current, err = loadSnapshotCompareReport("current", in.SnapshotDir, in.CurrentSnapshot)
		if err != nil {
			return mcpserver.ToolOutput{}, err
		}
		baseline, err = loadSnapshotCompareReport("baseline", in.SnapshotDir, in.BaselineSnapshot)
		if err != nil {
			return mcpserver.ToolOutput{}, err
		}
	} else {
		current, err = loadCompareReport("current", in.CurrentReportPath)
		if err != nil {
			return mcpserver.ToolOutput{}, err
		}
		baseline, err = loadCompareReport("baseline", in.BaselineReportPath)
		if err != nil {
			return mcpserver.ToolOutput{}, err
		}
	}

	result := comparepkg.BuildCompareResult(current, baseline)
	output, err := comparepkg.RenderJSON(result)
	if err != nil {
		return mcpserver.ToolOutput{}, clierr.Errorf(clierr.KindError, "render compare output (json): %w", err)
	}
	return mcpserver.ToolOutput{JSON: []byte(output)}, nil
}

func (mcpBackend) TrendSnapshots(_ context.Context, in mcpserver.TrendSnapshotsInput, checkSnapshotFile func(string, string) error) (mcpserver.ToolOutput, error) {
	loc, err := displaytz.Parse(strings.TrimSpace(in.TZ) != "", in.TZ)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	resolvedDir, err := snapshotpkg.ResolveSnapshotDir(in.SnapshotDir)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}

	points, inputMode, err := loadMCPTrendPoints(resolvedDir, in, checkSnapshotFile)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}

	var baseline *trendpkg.BuildInput
	if strings.TrimSpace(in.BaselineSnapshot) != "" {
		loaded, err := loadTrendSnapshot(resolvedDir, in.BaselineSnapshot)
		if err != nil {
			return mcpserver.ToolOutput{}, trendLoadError("baseline", in.BaselineSnapshot, err)
		}
		baseline = &loaded
	}

	result, err := trendpkg.BuildResult(trendpkg.BuildOptions{
		InputMode:   inputMode,
		SnapshotDir: resolvedDir,
		Points:      points,
		Baseline:    baseline,
		TopTables:   in.TopTables,
		Order:       in.Order,
	})
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	displayTrendResult(&result, loc)

	output, err := trendpkg.RenderJSON(result)
	if err != nil {
		return mcpserver.ToolOutput{}, clierr.Errorf(clierr.KindError, "render trend output (json): %w", err)
	}
	return mcpserver.ToolOutput{JSON: []byte(output)}, nil
}

func loadMCPTrendPoints(resolvedDir string, in mcpserver.TrendSnapshotsInput, checkSnapshotFile func(string, string) error) ([]trendpkg.BuildInput, string, error) {
	if strings.TrimSpace(in.FromSnapshots) != "" {
		pattern := strings.TrimSpace(in.FromSnapshots)
		entries, err := snapshotpkg.ListSnapshots(resolvedDir)
		if err != nil {
			return nil, "", err
		}
		selected := make([]trendpkg.BuildInput, 0, len(entries))
		for _, entry := range entries {
			matched, matchErr := path.Match(pattern, entry.Name)
			if matchErr != nil {
				return nil, "", clierr.Errorf(clierr.KindUsage, "invalid snapshot pattern %q: %w", pattern, matchErr)
			}
			if !matched {
				continue
			}
			if checkSnapshotFile != nil {
				if err := checkSnapshotFile(resolvedDir, entry.Name); err != nil {
					return nil, "", err
				}
			}
			loaded, err := loadTrendSnapshot(resolvedDir, entry.Name)
			if err != nil {
				return nil, "", trendLoadError("trend", entry.Name, err)
			}
			selected = append(selected, loaded)
		}
		if len(selected) < 2 {
			return nil, "", clierr.Errorf(clierr.KindUsage, "%s", i18n.Tf("error.trendMinSnapshotsPattern", map[string]any{"Pattern": pattern}))
		}
		return selected, "pattern", nil
	}

	selected := make([]trendpkg.BuildInput, 0, len(in.Snapshots))
	for _, name := range in.Snapshots {
		loaded, err := loadTrendSnapshot(resolvedDir, name)
		if err != nil {
			return nil, "", trendLoadError("trend", name, err)
		}
		selected = append(selected, loaded)
	}
	return selected, "explicit", nil
}

func displayTrendResult(result *trendpkg.Result, loc *time.Location) {
	if result == nil || loc == nil || loc == time.UTC {
		return
	}
	if result.BaselineSnapshot != nil {
		result.BaselineSnapshot.CreatedAt = displaytz.Stored(result.BaselineSnapshot.CreatedAt, loc)
		result.BaselineSnapshot.Window.StartTime = displaytz.Stored(result.BaselineSnapshot.Window.StartTime, loc)
		result.BaselineSnapshot.Window.EndTime = displaytz.Stored(result.BaselineSnapshot.Window.EndTime, loc)
	}
	for i := range result.Points {
		p := &result.Points[i]
		p.Snapshot.CreatedAt = displaytz.Stored(p.Snapshot.CreatedAt, loc)
		p.Snapshot.Window.StartTime = displaytz.Stored(p.Snapshot.Window.StartTime, loc)
		p.Snapshot.Window.EndTime = displaytz.Stored(p.Snapshot.Window.EndTime, loc)
		p.Window.StartTime = displaytz.Stored(p.Window.StartTime, loc)
		p.Window.EndTime = displaytz.Stored(p.Window.EndTime, loc)
	}
	for i := range result.TableTrends {
		for j := range result.TableTrends[i].Series {
			result.TableTrends[i].Series[j].StartTime = displaytz.Stored(result.TableTrends[i].Series[j].StartTime, loc)
		}
	}
}

func (mcpBackend) ListSnapshots(_ context.Context, in mcpserver.ListSnapshotsInput) (mcpserver.ToolOutput, error) {
	loc, err := displaytz.Parse(strings.TrimSpace(in.TZ) != "", in.TZ)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	entries, err := snapshotpkg.ListSnapshots(in.SnapshotDir)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	entries = displaySnapshotEntries(entries, loc)
	resolvedDir, err := snapshotpkg.ResolveSnapshotDir(in.SnapshotDir)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	data, err := jsonout.Marshal(snapshotSchemaVersion, snapshotListJSON{
		SnapshotDir: resolvedDir,
		Snapshots:   entries,
	})
	if err != nil {
		return mcpserver.ToolOutput{}, clierr.Wrap(clierr.KindOutput, err)
	}
	return mcpserver.ToolOutput{JSON: data}, nil
}

func (mcpBackend) ShowSnapshot(_ context.Context, in mcpserver.ShowSnapshotInput) (mcpserver.ToolOutput, error) {
	loc, err := displaytz.Parse(strings.TrimSpace(in.TZ) != "", in.TZ)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	desc, err := snapshotpkg.DescribeSnapshot(in.SnapshotDir, in.Name)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	desc = displaySnapshotDescriptor(desc, loc)
	data, err := jsonout.Marshal(snapshotSchemaVersion, snapshotShowJSON{Snapshot: desc})
	if err != nil {
		return mcpserver.ToolOutput{}, clierr.Wrap(clierr.KindOutput, err)
	}
	return mcpserver.ToolOutput{JSON: data}, nil
}

func (mcpBackend) DescribeWorkflow(_ context.Context, in mcpserver.DescribeWorkflowInput) (mcpserver.ToolOutput, error) {
	loc, err := displaytz.Parse(strings.TrimSpace(in.TZ) != "", in.TZ)
	if err != nil {
		return mcpserver.ToolOutput{}, err
	}
	f, err := os.Open(in.PlanPath)
	if err != nil {
		return mcpserver.ToolOutput{}, clierr.Errorf(clierr.KindInput, "open workflow plan: %w", err)
	}
	defer func() { _ = f.Close() }()

	plan, err := workflow.LoadPlan(f)
	if err != nil {
		data, merr := jsonout.Marshal(workflowDescribeSchemaVersion, workflowDescribeErrorJSON{
			Valid: false,
			Error: redact.Credentials(err.Error()),
		})
		if merr != nil {
			return mcpserver.ToolOutput{}, clierr.Wrap(clierr.KindOutput, merr)
		}
		return mcpserver.ToolOutput{JSON: data}, nil
	}

	desc := workflow.BuildDescriptionIn(plan, loc)
	data, err := jsonout.Marshal(workflowDescribeSchemaVersion, desc)
	if err != nil {
		return mcpserver.ToolOutput{}, clierr.Wrap(clierr.KindOutput, err)
	}
	var notes []string
	if warnings := workflow.PlanInputWarnings(plan); len(warnings) > 0 {
		notes = append(notes, "Workflow plan warnings:\n- "+strings.Join(warnings, "\n- "))
	}
	return mcpserver.ToolOutput{JSON: data, Notes: notes}, nil
}
