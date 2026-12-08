package binlogviz

import (
	"errors"
	"fmt"
	"testing"

	"binlogviz/internal/binlog"
)

// batchFakeParser emits raw events with one progress callback each and
// records per-file event order through BinlogPath.
type batchFakeParser struct {
	events int
	errAt  int
}

func (p *batchFakeParser) ParseFilesWithProgress(paths []string, onProgress func(binlog.ParseProgress), handler func(binlog.RawEvent) error) error {
	for _, path := range paths {
		for i := 0; i < p.events; i++ {
			if onProgress != nil {
				onProgress(binlog.ParseProgress{Offset: int64(i)})
			}
			if err := handler(binlog.RawEvent{BinlogPath: path, PositionStart: int64(i)}); err != nil {
				return err
			}
			if p.errAt > 0 && p.errAt == i {
				return fmt.Errorf("parse %s: boom", path)
			}
		}
	}
	return nil
}

func TestParallelOrderedBatchesKeepFileAndEventOrder(t *testing.T) {
	paths := []string{"a", "b", "c"}
	parser := &batchFakeParser{events: 600}
	var events, progress []string
	err := parseFilesWithProgressParallelOrdered(paths, parser, 3,
		func(p binlog.ParseProgress) { progress = append(progress, fmt.Sprintf("%s/%d", p.Path, p.Index)) },
		func(raw binlog.RawEvent) error {
			events = append(events, fmt.Sprintf("%s/%d", raw.BinlogPath, raw.PositionStart))
			return nil
		})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(events) != parser.events*len(paths) || len(progress) != len(events) {
		t.Fatalf("events=%d progress=%d", len(events), len(progress))
	}
	for i := 0; i < len(paths); i++ {
		for j := 0; j < parser.events; j++ {
			want := fmt.Sprintf("%s/%d", paths[i], j)
			if events[i*parser.events+j] != want {
				t.Fatalf("event %d = %q, want %q", i*parser.events+j, events[i*parser.events+j], want)
			}
		}
	}
}

func TestParallelOrderedBatchesPropagateHandlerError(t *testing.T) {
	stop := errors.New("handler stop")
	parser := &batchFakeParser{events: 300}
	seen := 0
	err := parseFilesWithProgressParallelOrdered([]string{"a", "b"}, parser, 2, nil, func(binlog.RawEvent) error {
		seen++
		if seen == 5 {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) {
		t.Fatalf("error = %v, want %v", err, stop)
	}
}

func TestParallelOrderedBatchesPropagateParseError(t *testing.T) {
	parser := &batchFakeParser{events: 300, errAt: 3}
	err := parseFilesWithProgressParallelOrdered([]string{"a", "b"}, parser, 2, nil, func(binlog.RawEvent) error { return nil })
	if err == nil || err.Error() != "parse a: boom" {
		t.Fatalf("error = %v, want parse a: boom", err)
	}
}
