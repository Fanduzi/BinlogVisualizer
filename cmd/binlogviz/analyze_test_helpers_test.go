package binlogviz

import (
	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/detailstore"
	"binlogviz/internal/model"
	"binlogviz/internal/report"
)

// testAnalysis configures a pipeline test. Its zero value uses the real parser
// and temporary detail store, with default report options.
type testAnalysis struct {
	parser         binlog.Parser
	tempRoot       string
	onStoreCreated func(string)
	reportOpts     report.Options
	snapshotMeta   *model.Snapshot
	snapshotName   string
	snapshotDir    string
}

func (a testAnalysis) run(paths []string, opts analyzer.Options, format string) error {
	if a.parser == nil {
		a.parser = binlog.NewParser()
	}
	newAnalyzer := func(opts analyzer.Options, store *detailstore.DuckDBStore) commandAnalyzer {
		if opts.DetailStoreMode == analyzer.DetailStoreDuckDB {
			return analyzer.NewWithStore(opts, store)
		}
		return analyzer.New(opts)
	}
	newStore := func(root string) (*detailstore.DuckDBStore, func() error, string, error) {
		store, cleanup, path, err := createDuckDBTempStore(root)
		if err == nil && a.onStoreCreated != nil {
			a.onStoreCreated(path)
		}
		return store, cleanup, path, err
	}
	return runAnalysisStreamingWithSnapshotDeps(paths, opts, a.reportOpts, format, a.parser, nil, newAnalyzer, newStore, a.tempRoot, a.snapshotMeta, model.FileCoverage{}, a.snapshotName, a.snapshotDir, outputDestination{}, nil, sqlOutput{})
}
