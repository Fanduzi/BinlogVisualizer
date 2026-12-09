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
		input.opts.EventSink == nil && validMappedPositionWindow(input.opts) {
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

type mappedAnalysisFile struct {
	file   *binlog.MappedFile
	target int
}

type mappedChunk struct {
	file      *binlog.MappedFile
	fileIndex int
	index     int
	span      binlog.FileChunk
}

type mappedChunkResult struct {
	analyzer   *analyzer.Analyzer
	rawEvents  int
	observer   binlog.FormatObserver
	err        error
	consumeErr bool
	fused      bool
	startEdge  bool
	stopEdge   bool
	effStart   int64
	effStop    int64
}

func runAnalysisMapReduce(input analysisInput, schema binlog.FlashSchemaResolver, workers int) (analyzedFiles, bool, error) {
	files, maxChunks := mapAnalysisFiles(input.paths, workers)
	defer func() {
		for _, plan := range files {
			_ = plan.file.Close()
		}
	}()
	if maxChunks == 0 {
		return analyzedFiles{}, false, nil
	}
	mapped := mapAnalysisChunks(files, maxChunks, input, schema, min(workers, maxChunks))
	return reduceMappedChunks(input.progress, mapped, input.opts.HasGTIDSelectors() || input.opts.HasThreadIDSelector(), input.positions)
}

// applyMappedEffectivePositions restores the retained in-window span, which a
// merged result only inherits from its first chunk.
func applyMappedEffectivePositions(result *model.AnalysisResult, mapped []mappedChunkResult) {
	if result == nil || result.Selection == nil {
		return
	}
	var start, stop int64
	for _, part := range mapped {
		if part.effStart != 0 && (start == 0 || part.effStart < start) {
			start = part.effStart
		}
		stop = max(stop, part.effStop)
	}
	if start != 0 && stop > start {
		result.Selection.EffectiveStartPosition, result.Selection.EffectiveStopPosition = &start, &stop
	}
}

func mapAnalysisFiles(paths []string, workers int) ([]mappedAnalysisFile, int) {
	sizes := make([]int64, len(paths))
	var total int64
	for i, path := range paths {
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			return nil, 0
		}
		sizes[i] = info.Size()
		total += sizes[i]
	}
	if total == 0 || total < mapReduceMinBytes {
		return nil, 0
	}
	files := make([]mappedAnalysisFile, 0, len(paths))
	maxChunks := 0
	for index, path := range paths {
		file, err := binlog.OpenMappedFile(path)
		if err != nil || file == nil {
			// The ordered reader reports the first error even if this is a late file.
			return files, 0
		}
		target := max(1, int(int64(workers)*sizes[index]/total))
		files = append(files, mappedAnalysisFile{file: file, target: target})
		maxChunks += target
	}
	return files, maxChunks
}

func mapAnalysisChunks(files []mappedAnalysisFile, maxChunks int, input analysisInput, schema binlog.FlashSchemaResolver, workers int) []mappedChunkResult {
	results := make([]mappedChunkResult, maxChunks)
	if workers == 1 {
		for i, plan := range files {
			span := binlog.IndexMappedChunks(plan.file, 1, mapReduceMinChunkBytes)[0]
			results[i] = analyzeMappedChunk(mappedChunk{file: plan.file, fileIndex: i, span: span}, input.opts, schema)
			input.progress.FinishFile(i)
		}
		return results[:len(files)]
	}
	jobs := make(chan mappedChunk, workers)
	var group sync.WaitGroup
	var progressMu sync.Mutex
	for range workers {
		group.Go(func() {
			for chunk := range jobs {
				results[chunk.index] = analyzeMappedChunk(chunk, input.opts, schema)
				if input.progress != nil {
					advanceChunkProgress(input.progress, &progressMu, chunk)
				}
			}
		})
	}
	count := 0
	for i, plan := range files {
		binlog.StreamMappedChunks(plan.file, plan.target, mapReduceMinChunkBytes, func(span binlog.FileChunk) {
			jobs <- mappedChunk{file: plan.file, fileIndex: i, index: count, span: span}
			count++
		})
	}
	close(jobs)
	group.Wait()
	return results[:count]
}

func advanceChunkProgress(progress *aggregateProgress, mu *sync.Mutex, chunk mappedChunk) {
	mu.Lock()
	defer mu.Unlock()
	size := chunk.span.End - chunk.span.Start
	if chunk.span.IsFirst {
		size = chunk.span.End
	}
	progress.Advance(binlog.ParseProgress{Index: chunk.fileIndex, Offset: progress.offsets[chunk.fileIndex] + size})
}

func analyzeMappedChunk(chunk mappedChunk, opts analyzer.Options, schema binlog.FlashSchemaResolver) mappedChunkResult {
	if isFusedStandardAnalyze(opts) {
		if fused, ok := analyzeMappedChunkFused(chunk, opts, schema); ok {
			return fused
		}
	}
	a := analyzer.New(opts)
	edges := &positionBoundaryValidator{start: opts.StartPosition, stop: opts.StopPosition}
	feed := &streamFeed{analyzer: a, positions: edges}
	var ev model.NormalizedEvent
	var consumeErr error
	err := binlog.ParseMappedChunkPtr(chunk.file, chunk.span, schema, func(raw *binlog.RawEvent) error {
		consumeErr = feed.handleMapped(raw, &ev)
		return consumeErr
	})
	effStart, effStop := a.EffectivePositions()
	return mappedChunkResult{
		analyzer: a, rawEvents: feed.rawEvents, observer: feed.observer, err: err, consumeErr: consumeErr != nil,
		startEdge: edges.startBoundary, stopEdge: edges.stopBoundary,
		effStart: effStart, effStop: effStop,
	}
}

// isFusedStandardAnalyze reports whether the fused worker supports the options.
func isFusedStandardAnalyze(opts analyzer.Options) bool {
	return validMappedPositionWindow(opts) && opts.EventSink == nil && !opts.CaptureRowImages &&
		opts.DetailStoreMode != analyzer.DetailStoreDuckDB
}

// These bounds are rejected by the analyzer during serial parsing.
func validMappedPositionWindow(opts analyzer.Options) bool {
	start, stop := opts.StartPosition, opts.StopPosition
	if start != nil && *start < binlogHeaderPosition || stop != nil && *stop < binlogHeaderPosition {
		return false
	}
	return start == nil || stop == nil || *stop > *start
}

// analyzeMappedChunkFused scans one chunk straight from the mapping. The exact
// reader handles unsupported events, open groups and partial-window groups.
func analyzeMappedChunkFused(chunk mappedChunk, opts analyzer.Options, schema binlog.FlashSchemaResolver) (mappedChunkResult, bool) {
	fast := analyzer.NewFastChunk(opts, chunk.file.Path())
	rawEvents, observer, ok, err := binlog.ScanMappedChunkFused(chunk.file, chunk.span, schema, fast)
	if err != nil || !ok || fast.NeedsReplay() {
		fast.Close()
		return mappedChunkResult{}, false
	}
	a, err := fast.ExportAnalyzer()
	startEdge, stopEdge := fast.PositionEdges()
	effStart, effStop := fast.EffectivePositions()
	return mappedChunkResult{
		analyzer: a, rawEvents: rawEvents, observer: observer, fused: true, err: err, consumeErr: err != nil,
		startEdge: startEdge, stopEdge: stopEdge, effStart: effStart, effStop: effStop,
	}, true
}

func reduceMappedChunks(progress *aggregateProgress, mapped []mappedChunkResult, groupSelectors bool, validators ...*positionBoundaryValidator) (analyzedFiles, bool, error) {
	var validator *positionBoundaryValidator
	if len(validators) != 0 {
		validator = validators[0]
	}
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
			if part.err == nil || part.consumeErr || groupSelectors || validator != nil {
				// Replay when an open group, transaction numbers or the global
				// selector limit can change which error the serial stream reports.
				return analyzedFiles{}, false, nil
			}
			return analyzedFiles{}, true, wrapParseError(part.err)
		}
		files.rawEvents += part.rawEvents
		files.observer.Merge(part.observer)
	}
	// Serial validates boundaries after parsing and before finalization. Keep
	// the observations local until the merged result is accepted.
	var positions positionBoundaryValidator
	if validator != nil {
		positions = *validator
		for _, part := range mapped {
			positions.MergeEdges(part.startEdge, part.stopEdge)
		}
		if err := positions.Validate(); err != nil {
			for _, chunk := range chunks {
				chunk.Close()
			}
			return analyzedFiles{}, true, err
		}
	}
	result, err := analyzer.FinalizeMerged(chunks)
	if errors.Is(err, analyzer.ErrMergeNeedsSerial) {
		return analyzedFiles{}, false, nil
	}
	if err != nil {
		return analyzedFiles{}, true, finalizeAnalysisError(err)
	}
	if validator != nil {
		*validator = positions
		applyMappedEffectivePositions(result, mapped)
	}
	progress.FinishParse()
	progress.Finalizing()
	files.result = result
	return files, true, nil
}
