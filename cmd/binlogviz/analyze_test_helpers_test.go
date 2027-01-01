package binlogviz

import (
	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/model"
	"binlogviz/internal/report"
)

// testAnalysis configures a pipeline test. Its zero value uses the real parser
// and default report options.
type testAnalysis struct {
	parser       binlog.Parser
	reportOpts   report.Options
	snapshotMeta *model.Snapshot
	snapshotName string
	snapshotDir  string
}

func (a testAnalysis) run(paths []string, opts analyzer.Options, format string) error {
	if a.parser == nil {
		a.parser = binlog.NewParser()
	}
	newAnalyzer := func(opts analyzer.Options) commandAnalyzer {
		return analyzer.New(opts)
	}
	return runAnalysisStreamingWithSnapshotDeps(paths, opts, a.reportOpts, format, a.parser, nil, newAnalyzer, a.snapshotMeta, model.FileCoverage{}, a.snapshotName, a.snapshotDir, outputDestination{}, nil, sqlOutput{})
}
