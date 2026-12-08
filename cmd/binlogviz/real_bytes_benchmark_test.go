package binlogviz

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/model"
)

func BenchmarkRealBytesSmallTxn(b *testing.B) {
	benchmarkRealBytes(b, "mysql-8.0.46-hot-rows-full.binlog", 10_000_000, 1)
}

func BenchmarkRealBytesBatchDML(b *testing.B) {
	benchmarkRealBytes(b, "mysql-8.0.46-dml-full.binlog", 20_000_000, 1)
}

func BenchmarkRealBytesWideSchema(b *testing.B) {
	benchmarkRealBytes(b, "mysql-8.4.11-wide-full.binlog", 10_000_000, 1)
}

func BenchmarkRealBytesMultiFile(b *testing.B) {
	benchmarkRealBytes(b, "mysql-8.0.46-dml-full.binlog", 5_000_000, 4)
}

func benchmarkRealBytes(b *testing.B, fixture string, target, fileCount int) {
	b.Helper()
	path := filepath.Join("..", "..", "internal", "binlog", "testdata", fixture)
	original, err := analyzeRealBytesOnce([]string{path})
	if err != nil {
		b.Fatalf("analyze source fixture: %v", err)
	}
	start := time.Now()
	paths, total, repeats := writeScaledBinlogs(b, path, target, fileCount)
	elapsed := time.Since(start)
	result, err := analyzeRealBytesOnce(paths)
	if err != nil {
		b.Fatalf("analyze scaled fixture: %v", err)
	}
	wantTxns, wantRows := original.TotalTransactions*repeats, original.TotalRows*repeats
	if wantTxns == 0 || wantRows == 0 || result.TotalTransactions != wantTxns || result.TotalRows != wantRows {
		b.Fatalf("scaled %s: got %d transactions and %d rows, want %d and %d", fixture, result.TotalTransactions, result.TotalRows, wantTxns, wantRows)
	}
	b.Logf("scaled %d bytes in %v, verified %d transactions and %d rows", total, elapsed, wantTxns, wantRows)
	b.SetBytes(total)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := analyzeRealBytesOnce(paths); err != nil {
			b.Fatalf("analyze: %v", err)
		}
	}
}

func analyzeRealBytesOnce(paths []string) (model.WorkloadSummary, error) {
	a := analyzer.New(analyzer.DefaultOptions())
	parser := binlog.NewParser().(binlog.ProgressParser)
	handler := func(raw binlog.RawEvent) error {
		var normalized model.NormalizedEvent
		ok, err := binlog.NormalizeRawEventInto(raw, &normalized)
		if err != nil || !ok {
			return err
		}
		return a.Consume(normalized)
	}
	if err := parseFilesWithProgressParallelOrdered(paths, parser, defaultAnalyzeProbeWorkers(len(paths)), nil, handler); err != nil {
		return model.WorkloadSummary{}, err
	}
	result, err := a.Finalize()
	if err != nil {
		return model.WorkloadSummary{}, err
	}
	return result.Summary, nil
}

func writeScaledBinlogs(b *testing.B, path string, target, fileCount int) ([]string, int64, int) {
	b.Helper()
	source, err := os.ReadFile(path)
	if err != nil {
		b.Fatal(err)
	}
	prefix, frames, timestampStride := repeatableBinlogFrames(b, source)
	repeatBytes := 0
	for _, frame := range frames {
		repeatBytes += len(frame)
	}
	repeats := (target - len(prefix) + repeatBytes - 1) / repeatBytes
	dir := b.TempDir()
	paths := make([]string, fileCount)
	image := make([]byte, 0, len(prefix)+repeats*repeatBytes)
	gno := binary.LittleEndian.Uint64(frames[0][benchmarkGNOOffset:])
	for i := range paths {
		image = append(image[:0], prefix...)
		for copyIndex := range repeats {
			shift := uint32(i*repeats+copyIndex+1) * timestampStride
			for _, frame := range frames {
				start := len(image)
				image = append(image, frame...)
				if replication.EventType(frame[4]) == replication.GTID_EVENT {
					binary.LittleEndian.PutUint64(image[start+benchmarkGNOOffset:], gno)
					shiftFixtureCommitTimes(image[start:], shift)
					gno++
				}
				stampRealBytesFrame(image[start:], shift, uint32(len(image)))
			}
		}
		paths[i] = filepath.Join(dir, fmt.Sprintf("mysql-bin.%06d", i+1))
		if err := os.WriteFile(paths[i], image, 0o600); err != nil {
			b.Fatal(err)
		}
	}
	return paths, int64(len(image)) * int64(fileCount), repeats * fileCount
}

// The fixtures use untagged MySQL GTIDs. The flags byte and 16-byte SID
// precede the GNO in the event body.
const benchmarkGNOOffset = replication.EventHeaderSize + 1 + 16

func repeatableBinlogFrames(b *testing.B, source []byte) ([]byte, [][]byte, uint32) {
	b.Helper()
	var prefix []byte
	var frames [][]byte
	var first, last uint32
	for offset := len(replication.BinLogFileHeader); offset < len(source); {
		size := int(binary.LittleEndian.Uint32(source[offset+9:]))
		frame := source[offset : offset+size]
		kind := replication.EventType(frame[4])
		offset += size
		switch kind {
		case replication.FORMAT_DESCRIPTION_EVENT, replication.PREVIOUS_GTIDS_EVENT:
			prefix = source[:offset]
			continue
		case replication.ROTATE_EVENT, replication.STOP_EVENT:
			continue
		}
		// The leading GTIDs in these fixtures are standalone DDL groups.
		if len(frames) == 0 {
			if kind != replication.GTID_EVENT || frame[replication.EventHeaderSize]&1 != 0 {
				continue
			}
			first = binary.LittleEndian.Uint32(frame)
			last = first
		}
		frames = append(frames, frame)
		timestamp := binary.LittleEndian.Uint32(frame)
		first, last = min(first, timestamp), max(last, timestamp)
	}
	if len(frames) == 0 || replication.EventType(frames[len(frames)-1][4]) != replication.XID_EVENT {
		b.Fatal("fixture must end its repeatable workload with a committed transaction")
	}
	return prefix, frames, last - first + 1
}

func shiftFixtureCommitTimes(frame []byte, seconds uint32) {
	const (
		// The untagged MySQL GTID fixtures include the logical-clock type,
		// last-committed and sequence-number fields before the commit time.
		immediateAt = benchmarkGNOOffset + 8 + 1 + 8 + 8
		originalBit = 1 << 55
	)
	micros := uint64(seconds) * 1_000_000
	stamp := frame[immediateAt : immediateAt+7]
	immediate := mysql.FixedLengthInt(stamp)
	var encoded [8]byte
	binary.LittleEndian.PutUint64(encoded[:], immediate+micros)
	copy(stamp, encoded[:])
	if immediate&originalBit != 0 {
		stamp = frame[immediateAt+7 : immediateAt+14]
		binary.LittleEndian.PutUint64(encoded[:], mysql.FixedLengthInt(stamp)+micros)
		copy(stamp, encoded[:])
	}
}

func stampRealBytesFrame(frame []byte, shift, end uint32) {
	binary.LittleEndian.PutUint32(frame, binary.LittleEndian.Uint32(frame)+shift)
	binary.LittleEndian.PutUint32(frame[13:], end)
	checksum := len(frame) - replication.BinlogChecksumLength
	binary.LittleEndian.PutUint32(frame[checksum:], crc32.ChecksumIEEE(frame[:checksum]))
}
