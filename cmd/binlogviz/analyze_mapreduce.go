package binlogviz

import (
	"errors"
	"os"
	"runtime"
	"sync"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/model"
)

var mapReduceMinBytes int64 = 2 << 20
var mapReduceMinChunkBytes int64 = 128 << 10

type analysisInput struct {
	paths     []string
	opts      analyzer.Options
	parser    binlog.Parser
	progress  *aggregateProgress
	normalize normalizeRawEventFunc
	positions *positionBoundaryValidator
	serial    bool
}

type analyzedFiles struct {
	result    *model.AnalysisResult
	rawEvents int
	observer  binlog.FormatObserver
}

// analyzeFilesFast is the local and streaming analysis entry point used by
// the CLI and real-bytes benchmarks. Custom analyzer wrappers stay in use.
func analyzeFilesFast(input analysisInput, stream commandAnalyzer) (analyzedFiles, error) {
	if _, ok := stream.(*analyzer.Analyzer); ok && !input.serial && input.normalize == nil &&
		!input.opts.CaptureRowImages && input.opts.DetailStoreMode != analyzer.DetailStoreDuckDB &&
		input.opts.EventSink == nil && !input.opts.HasPositionSelectors() {
		if schema, supported := binlog.MappedAnalysisSchema(input.parser); supported {
			files, used, err := runAnalysisMapReduce(input, schema, runtime.GOMAXPROCS(0))
			if used {
				return files, err
			}
		}
	}
	feed := &streamFeed{positions: input.positions, normalize: input.normalize, analyzer: stream}
	if parser, ok := input.parser.(binlog.ProgressParser); ok {
		workers := defaultAnalyzeProbeWorkers(len(input.paths))
		if err := parseFilesWithProgressParallelOrdered(input.paths, parser, workers, input.progress.Advance, feed.handle); err != nil {
			return analyzedFiles{}, wrapParseError(err)
		}
		for index := range input.paths {
			input.progress.FinishFile(index)
		}
	} else if err := input.parser.ParseFiles(input.paths, feed.handle); err != nil {
		return analyzedFiles{}, wrapParseError(err)
	}
	if err := input.positions.Validate(); err != nil {
		return analyzedFiles{}, err
	}
	input.progress.FinishParse()
	input.progress.Finalizing()
	result, err := stream.Finalize()
	if err != nil {
		return analyzedFiles{}, finalizeAnalysisError(err)
	}
	return analyzedFiles{result: result, rawEvents: feed.rawEvents, observer: feed.observer}, nil
}

type mappedChunk struct {
	file      *binlog.MappedFile
	fileIndex int
	span      binlog.FileChunk
}

type mappedChunkResult struct {
	analyzer   *analyzer.Analyzer
	rawEvents  int
	observer   binlog.FormatObserver
	err        error
	consumeErr bool
}

func runAnalysisMapReduce(input analysisInput, schema binlog.FlashSchemaResolver, workers int) (analyzedFiles, bool, error) {
	files, chunks := mapAnalysisFiles(input.paths, workers)
	defer func() {
		for _, file := range files {
			_ = file.Close()
		}
	}()
	if len(chunks) == 0 {
		return analyzedFiles{}, false, nil
	}
	return reduceMappedChunks(input.progress, mapAnalysisChunks(chunks, input, schema, workers), input.opts.HasGTIDSelectors())
}

func mapAnalysisFiles(paths []string, workers int) ([]*binlog.MappedFile, []mappedChunk) {
	sizes := make([]int64, len(paths))
	var total int64
	for i, path := range paths {
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			return nil, nil
		}
		sizes[i] = info.Size()
		total += sizes[i]
	}
	if total == 0 || total < mapReduceMinBytes {
		return nil, nil
	}
	files := make([]*binlog.MappedFile, 0, len(paths))
	chunks := make([]mappedChunk, 0, max(workers, len(paths)))
	for index, path := range paths {
		file, err := binlog.OpenMappedFile(path)
		if err != nil || file == nil {
			// The ordered reader reports the first error even if this is a late file.
			return files, nil
		}
		files = append(files, file)
		target := max(1, int(int64(workers)*sizes[index]/total))
		for _, chunk := range binlog.IndexMappedChunks(file, target, mapReduceMinChunkBytes) {
			chunks = append(chunks, mappedChunk{file: file, fileIndex: index, span: chunk})
		}
	}
	return files, chunks
}

func mapAnalysisChunks(chunks []mappedChunk, input analysisInput, schema binlog.FlashSchemaResolver, workers int) []mappedChunkResult {
	results := make([]mappedChunkResult, len(chunks))
	completed := make(chan int, workers)
	var group sync.WaitGroup
	workers = min(workers, len(chunks))
	for lane := range workers {
		group.Go(func() {
			for index := lane; index < len(chunks); index += workers {
				results[index] = analyzeMappedChunk(chunks[index], input.opts, schema)
				completed <- index
			}
		})
	}
	for range chunks {
		index := <-completed
		chunk := chunks[index]
		size := chunk.span.End - chunk.span.Start
		if chunk.span.IsFirst {
			size = chunk.span.End
		}
		if input.progress != nil {
			input.progress.Advance(binlog.ParseProgress{Index: chunk.fileIndex, Offset: input.progress.offsets[chunk.fileIndex] + size})
		}
	}
	group.Wait()
	return results
}

func analyzeMappedChunk(chunk mappedChunk, opts analyzer.Options, schema binlog.FlashSchemaResolver) mappedChunkResult {
	a := analyzer.New(opts)
	feed := &streamFeed{analyzer: a}
	var ev model.NormalizedEvent
	var consumeErr error
	err := binlog.ParseMappedChunkPtr(chunk.file, chunk.span, schema, func(raw *binlog.RawEvent) error {
		consumeErr = feed.handleMapped(raw, &ev)
		return consumeErr
	})
	return mappedChunkResult{analyzer: a, rawEvents: feed.rawEvents, observer: feed.observer, err: err, consumeErr: consumeErr != nil}
}

func reduceMappedChunks(progress *aggregateProgress, mapped []mappedChunkResult, gtidSelectors bool) (analyzedFiles, bool, error) {
	var files analyzedFiles
	chunks := make([]*analyzer.Analyzer, len(mapped))
	for i, part := range mapped {
		chunks[i] = part.analyzer
	}
	for i, part := range mapped {
		if part.err != nil || (i < len(mapped)-1 && part.analyzer.HasOpenTransaction()) {
			for _, chunk := range chunks {
				chunk.Close()
			}
			if part.err == nil || part.consumeErr || gtidSelectors {
				// Replay when an open group, transaction numbers or the global
				// selector limit can change which error the serial stream reports.
				return analyzedFiles{}, false, nil
			}
			return analyzedFiles{}, true, wrapParseError(part.err)
		}
		files.rawEvents += part.rawEvents
		files.observer.Merge(part.observer)
	}
	result, err := analyzer.FinalizeMerged(chunks)
	if errors.Is(err, analyzer.ErrMergeNeedsSerial) {
		return analyzedFiles{}, false, nil
	}
	if err != nil {
		return analyzedFiles{}, true, finalizeAnalysisError(err)
	}
	progress.FinishParse()
	progress.Finalizing()
	files.result = result
	return files, true, nil
}
