// Package binlogviz coordinates bounded parallel parsing for multi-file analyze runs.
package binlogviz

import (
	"errors"
	"sync"

	"binlogviz/internal/binlog"
)

const (
	analyzeParseBatchSize     = 256
	analyzeParseProgressBytes = 1 << 20
)

var (
	errParallelParseStopped = errors.New("parallel parse stopped")
	parseBatchPool          = sync.Pool{New: func() any {
		return new(orderedParseBatch)
	}}
)

type orderedParseItem struct {
	raw         binlog.RawEvent
	progress    binlog.ParseProgress
	err         error
	hasRaw      bool
	hasProgress bool
}

type orderedParseBatch struct {
	items [analyzeParseBatchSize]orderedParseItem
	used  int
}

func (b *orderedParseBatch) release() {
	clear(b.items[:b.used])
	b.used = 0
	parseBatchPool.Put(b)
}

func parseFilesWithProgressParallelOrdered(paths []string, parser binlog.ProgressParser, workerCount int, onProgress func(binlog.ParseProgress), handler func(binlog.RawEvent) error) error {
	// A batch holds events until the ordered reader delivers it, so a
	// multi-file read must not share one.
	if reuse, ok := parser.(binlog.EventReuseParser); ok && len(paths) > 1 {
		reuse.SetEventReuse(false)
	}
	if len(paths) <= 1 {
		return parser.ParseFilesWithProgress(paths, onProgress, handler)
	}
	if workerCount <= 0 {
		workerCount = 1
	}
	if workerCount > len(paths) {
		workerCount = len(paths)
	}

	channels := make([]chan *orderedParseBatch, len(paths))
	for index := range paths {
		channels[index] = make(chan *orderedParseBatch, 1)
	}

	jobs := make(chan int, len(paths))
	done := make(chan struct{})
	var wg sync.WaitGroup
	defer func() {
		close(done)
		wg.Wait()
	}()
	for worker := 0; worker < workerCount; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range jobs {
				select {
				case <-done:
					return
				default:
				}
				parseSingleFileOrdered(paths[index], index, parser, channels[index], done)
			}
		}()
	}
	for index := range paths {
		jobs <- index
	}
	close(jobs)

	for _, batches := range channels {
		for batch := range batches {
			err := deliverParseBatch(batch.items[:batch.used], onProgress, handler)
			batch.release()
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func deliverParseBatch(batch []orderedParseItem, onProgress func(binlog.ParseProgress), handler func(binlog.RawEvent) error) error {
	for i := range batch {
		if batch[i].err != nil {
			return batch[i].err
		}
		if batch[i].hasProgress && onProgress != nil {
			onProgress(batch[i].progress)
		}
		if batch[i].hasRaw {
			if err := handler(batch[i].raw); err != nil {
				return err
			}
		}
	}
	return nil
}

func parseSingleFileOrdered(path string, index int, parser binlog.ProgressParser, out chan<- *orderedParseBatch, done <-chan struct{}) {
	defer close(out)

	var batch *orderedParseBatch
	defer func() {
		if batch != nil {
			batch.release()
		}
	}()
	flush := func() error {
		select {
		case <-done:
			return errParallelParseStopped
		case out <- batch:
			batch = nil
			return nil
		}
	}
	appendItem := func(item orderedParseItem) error {
		if batch == nil {
			batch = parseBatchPool.Get().(*orderedParseBatch)
		}
		batch.items[batch.used] = item
		batch.used++
		if batch.used == analyzeParseBatchSize {
			return flush()
		}
		return nil
	}
	var stopped error
	var lastProgress int64
	err := parser.ParseFilesWithProgress([]string{path}, func(progress binlog.ParseProgress) {
		if stopped == nil {
			progress.Path = path
			progress.Index = index
			stopped = appendItem(orderedParseItem{progress: progress, hasProgress: true})
			if stopped == nil && progress.Offset-lastProgress >= analyzeParseProgressBytes {
				lastProgress = progress.Offset
				if batch != nil {
					stopped = flush()
				}
			}
		}
	}, func(raw binlog.RawEvent) error {
		if stopped != nil {
			return stopped
		}
		return appendItem(orderedParseItem{raw: raw, hasRaw: true})
	})
	switch {
	case stopped != nil, errors.Is(err, errParallelParseStopped):
		return
	case err != nil:
		if appendItem(orderedParseItem{err: err}) != nil {
			return
		}
	}
	if batch != nil {
		_ = flush()
	}
}
