// Package binlogviz owns the post-parse tail of the streaming run.
package binlogviz

import (
	"os"
	"strings"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/flashback"
	"binlogviz/internal/model"
	"binlogviz/internal/redo"
	"binlogviz/internal/report"
	"binlogviz/internal/splitout"
)

// streamingRun carries the finished-parse state into finishStreamingRun.
type streamingRun struct {
	paths          []string
	opts           analyzer.Options
	reportOpts     report.Options
	format         string
	rawEvents      int
	formatObserver binlog.FormatObserver
	result         *model.AnalysisResult
	snapshotMeta   *model.Snapshot
	fileCoverage   model.FileCoverage
	snapshotName   string
	snapshotDir    string
	dest           outputDestination
	pathAliases    map[string]string
	sql            sqlOutput
}

// sqlOutput carries the command-owned planner and its output destination.
type sqlOutput struct {
	flashback *flashback.Planner
	redo      *redo.Planner
	split     *splitout.Spec
}

// finishStreamingRun owns the post-parse tail: the SQL-output branches
// (redo, then the report-side no-data guards, then flashback) and the
// report writers.
func finishStreamingRun(run streamingRun) error {
	opts := run.opts
	result := run.result
	formatObserver := run.formatObserver
	if run.sql.redo != nil {
		// Redo can emit DDL or ADMIN events even when no rows matched.
		if err := rejectEmptyOrIncompleteBinlog(run.paths, run.rawEvents); err != nil {
			return err
		}
		return writeRedoSQL(run.sql.redo, formatObserver, run.sql.split)
	}
	if err := applyAnalyzeOutcomeGuards(run.paths, opts, result, run.rawEvents, formatObserver); err != nil {
		return err
	}
	applyFileCoverage(result, run.paths, run.fileCoverage)
	aliasAnalysisPaths(result, run.pathAliases)
	if err := noteInputFormat(result, formatObserver); err != nil {
		return err
	}
	if run.sql.flashback != nil {
		return writeFlashbackSQL(run.sql.flashback, run.sql.split)
	}
	if run.snapshotMeta != nil {
		result.Snapshot = run.snapshotMeta
	}
	if run.snapshotName != "" {
		warnNoWorkload := run.snapshotName != "" && strings.TrimSpace(opts.WorkloadID) == ""
		if err := saveAndWriteJSONReport(*result, run.reportOpts, run.snapshotName, run.snapshotDir, warnNoWorkload); err != nil {
			return classifyReportWriteErr("json", err)
		}
		return nil
	}
	// An HTML file, or HTML on a resolved stdout destination, keeps the
	// previous error kind: a render or write failure returns as-is.
	// A spill read is its own kind. Every other report goes through
	// report.Write, which builds the view and then refuses an unknown
	// format instead of rendering text.
	if run.format == "html" && (run.dest.IsFile || run.dest.IsStdout) {
		body, err := report.Render(*result, run.reportOpts, run.format)
		if err != nil {
			return classifyReportWriteErr(run.format, err)
		}
		if err := writeHTMLAtomically(run.dest, body); err != nil {
			return err
		}
		if run.dest.IsFile {
			printHTMLSaveConfirmation(run.dest.Path)
		}
		return nil
	}
	if err := report.Write(os.Stdout, *result, run.reportOpts, run.format); err != nil {
		return classifyReportWriteErr(run.format, err)
	}
	return nil
}
