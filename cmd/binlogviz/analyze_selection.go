// Package binlogviz validates exact analyze position selectors against parsed binlog event boundaries.
package binlogviz

import (
	"binlogviz/internal/clierr"
	"os"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
)

const binlogHeaderPosition int64 = 4

type positionBoundaryValidator struct {
	start         *int64
	stop          *int64
	fileSize      int64
	compressed    bool
	maxObserved   int64
	startBoundary bool
	stopBoundary  bool
}

func newPositionBoundaryValidator(paths []string, opts analyzer.Options) (*positionBoundaryValidator, error) {
	if !opts.HasPositionSelectors() {
		return nil, nil
	}
	if len(paths) != 1 {
		return nil, clierr.Errorf(clierr.KindUsage, "position selectors require exactly one explicit binlog file")
	}
	info, err := os.Stat(paths[0])
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, clierr.Errorf(clierr.KindUsage, "position selectors require exactly one explicit binlog file: %q is not a regular file", paths[0])
	}
	compressed, _ := binlog.IsCompressedFile(paths[0])
	return &positionBoundaryValidator{
		start:       opts.StartPosition,
		stop:        opts.StopPosition,
		fileSize:    info.Size(),
		compressed:  compressed,
		maxObserved: binlogHeaderPosition,
	}, nil
}

func (v *positionBoundaryValidator) Observe(raw *binlog.RawEvent) {
	if v == nil {
		return
	}
	if raw.PositionEnd > v.maxObserved {
		v.maxObserved = raw.PositionEnd
	}
	if v.start != nil && (raw.PositionStart == *v.start || raw.PositionEnd == *v.start) {
		v.startBoundary = true
	}
	if v.stop != nil && (raw.PositionStart == *v.stop || raw.PositionEnd == *v.stop) {
		v.stopBoundary = true
	}
}

// MergeEdges folds one chunk's observed window edges into the run's validator.
func (v *positionBoundaryValidator) MergeEdges(start, stop bool) {
	if v == nil {
		return
	}
	v.startBoundary = v.startBoundary || start
	v.stopBoundary = v.stopBoundary || stop
}

func (v *positionBoundaryValidator) Validate() error {
	if v == nil {
		return nil
	}
	if err := v.validatePosition("--start-position", v.start, v.startBoundary); err != nil {
		return err
	}
	return v.validatePosition("--stop-position", v.stop, v.stopBoundary)
}

func (v *positionBoundaryValidator) effectiveSize() int64 {
	if v.compressed {
		return v.maxObserved
	}
	return v.fileSize
}

func (v *positionBoundaryValidator) validatePosition(flag string, value *int64, observedBoundary bool) error {
	if value == nil {
		return nil
	}
	limit := v.effectiveSize()
	if *value < binlogHeaderPosition || *value > limit {
		return clierr.Errorf(clierr.KindUsage, "%s %d is out of range [%d,%d]", flag, *value, binlogHeaderPosition, limit)
	}
	if observedBoundary || *value == limit {
		return nil
	}
	return clierr.Errorf(clierr.KindUsage, "%s %d is not an exact event boundary", flag, *value)
}
