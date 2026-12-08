package binlog

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"
)

func TestParseFilesFromOffsetReadsFormatDescriptionThenOffset(t *testing.T) {
	const fixture = "testdata/mysql-8.0.46-dml-full.binlog"
	type observed struct {
		kind  string
		start int64
	}
	collect := func(events *[]observed) func(RawEvent) error {
		return func(raw RawEvent) error {
			*events = append(*events, observed{kind: raw.EventType, start: raw.PositionStart})
			return nil
		}
	}

	var full []observed
	if err := NewParser().ParseFiles([]string{fixture}, collect(&full)); err != nil {
		t.Fatal(err)
	}
	offsetIndex := 0
	for i, event := range full {
		if event.kind == kindGTID {
			offsetIndex = i
			break
		}
	}
	if offsetIndex == 0 {
		t.Fatal("fixture has no GTID event to start from")
	}

	offset := full[offsetIndex].start
	var fromOffset []observed
	var serverVersion string
	collectOffset := collect(&fromOffset)
	err := NewParser().(OffsetParser).ParseFilesFromOffset([]string{fixture}, offset, func(raw RawEvent) error {
		if len(fromOffset) == 0 {
			serverVersion = raw.ServerVersion
		}
		return collectOffset(raw)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(fromOffset) != len(full)-offsetIndex+1 {
		t.Fatalf("read %d events from offset %d, want the Format Description plus %d", len(fromOffset), offset, len(full)-offsetIndex)
	}
	if fromOffset[0].kind != kindFormatDescription || fromOffset[0].start != binlogMagicSize {
		t.Fatalf("first event = %+v, want the Format Description at %d", fromOffset[0], binlogMagicSize)
	}
	if serverVersion == "" {
		t.Fatal("Format Description handed on without a server version")
	}
	for i, want := range full[offsetIndex:] {
		if got := fromOffset[i+1]; got != want {
			t.Fatalf("event %d = %+v, want %+v", i+1, got, want)
		}
	}
}

func TestParseFilesFromOffsetCountsSkippedRowsBeforeCorruption(t *testing.T) {
	const (
		fixture        = "testdata/mysql-8.0.46-dml-full.binlog"
		firstWriteRows = 1656
		nextRowsQuery  = 1831
	)
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	if replication.EventType(data[firstWriteRows+4]) != replication.WRITE_ROWS_EVENTv2 ||
		replication.EventType(data[nextRowsQuery+4]) != replication.ROWS_QUERY_EVENT {
		t.Fatal("fixture no longer has the expected event boundaries")
	}
	data[nextRowsQuery+replication.EventHeaderSize] ^= 1
	path := filepath.Join(t.TempDir(), "corrupt-after-skipped-row.binlog")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	var seen []string
	err = NewParser().(OffsetParser).ParseFilesFromOffset([]string{path}, firstWriteRows, func(raw RawEvent) error {
		seen = append(seen, raw.EventType)
		return nil
	})
	var corrupt *CorruptEventError
	if !errors.As(err, &corrupt) || corrupt.Offset != nextRowsQuery || corrupt.Cause != "CRC32 checksum mismatch" {
		t.Fatalf("got %v, want CRC32 mismatch at %d", err, nextRowsQuery)
	}
	if len(seen) != 1 || seen[0] != kindFormatDescription {
		t.Fatalf("read %v, want only the Format Description before corruption", seen)
	}
}

func TestReadEventsReusesOnlyMatchingTableMaps(t *testing.T) {
	const fixture = "testdata/mysql-8.0.46-dml-full.binlog"
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	// Keep the first two identical map bodies. Change only the third one's
	// schema and timestamp, leaving its table ID and rows usable.
	var maps int
	for pos := binlogMagicSize; pos < len(data); {
		size := int(binary.LittleEndian.Uint32(data[pos+eventSizeOffset:]))
		frame := data[pos : pos+size]
		if replication.EventType(frame[4]) == replication.TABLE_MAP_EVENT {
			maps++
			if maps == 3 {
				const firstSchemaByte = replication.EventHeaderSize + 6 + 2 + 1
				frame[firstSchemaByte] = 'c'
				binary.LittleEndian.PutUint32(frame, 42)
				footer := size - replication.BinlogChecksumLength
				binary.LittleEndian.PutUint32(frame[footer:], crc32.ChecksumIEEE(frame[:footer]))
				break
			}
		}
		pos += size
	}
	path := filepath.Join(t.TempDir(), "changed-table-map.binlog")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	var cached, last *replication.TableMapEvent
	var firstPos uint32
	var seen int
	consumed := int64(binlogMagicSize)
	err = readEvents(replication.NewBinlogParser(), path, 0, &consumed, nil, func(ev *replication.BinlogEvent) error {
		consumed += int64(ev.Header.EventSize)
		switch event := ev.Event.(type) {
		case *replication.TableMapEvent:
			last = event
			seen++
			switch seen {
			case 1:
				cached, firstPos = event, ev.Header.LogPos
			case 2:
				if event != cached || ev.Header.LogPos <= firstPos {
					t.Fatal("identical table map must reuse the decoded body and preserve the new file position")
				}
			case 3:
				if event == cached || string(event.Schema) != "chop" || ev.Header.Timestamp != 42 {
					t.Fatalf("changed table map: schema=%q, time=%d", event.Schema, ev.Header.Timestamp)
				}
			}
		case *replication.RowsEvent:
			if event.Table != last {
				t.Fatal("rows did not decode with the most recent table map")
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if seen < 3 || string(cached.Schema) != "shop" {
		t.Fatal("replacing a table map must preserve existing references to it")
	}
}
