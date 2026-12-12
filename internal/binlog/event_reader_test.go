package binlog

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"
)

func TestBufferedEventStream(t *testing.T) {
	data := xidEvents(2)
	for _, tc := range []struct {
		name   string
		data   []byte
		count  int
		endErr error
	}{
		{"complete", data, 2, nil},
		{"partial-header", data[:len(data)-9], 1, io.ErrUnexpectedEOF},
		{"partial-body", data[:len(data)-1], 1, io.EOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var consumed int64
			r := eventReader{
				bp: replication.NewBinlogParser(), reader: bufio.NewReader(bytes.NewReader(tc.data)),
				size: -1, consumed: &consumed, fault: &rowsFault{},
			}
			var seen []*replication.BinlogEvent
			var endErr error
			for {
				n, err := r.next(consumed, func(ev *replication.BinlogEvent) error {
					seen = append(seen, ev)
					return nil
				})
				if n == 0 || err != nil {
					endErr = err
					break
				}
				consumed += n
			}
			if len(seen) != tc.count || !errors.Is(endErr, tc.endErr) {
				t.Fatalf("read %d events with error %v, want %d and %v", len(seen), endErr, tc.count, tc.endErr)
			}
			for i, ev := range seen {
				if ev.Event.(*replication.XIDEvent).XID != uint64(i) {
					t.Fatalf("event %d: %+v", i, ev.Event)
				}
			}
		})
	}
}

func TestReadEventsRetainedPayloadCanReplayAfterReturn(t *testing.T) {
	const path = "testdata/mysql80_transaction_payload.binlog"
	var kept *replication.BinlogEvent
	consumed := int64(binlogMagicSize)
	err := readEvents(replication.NewBinlogParser(), path, 0, &consumed, nil, func(ev *replication.BinlogEvent) error {
		consumed += int64(ev.Header.EventSize)
		if _, ok := ev.Event.(*streamedPayload); ok {
			kept = ev
		}
		return nil
	})
	if err != nil || kept == nil {
		t.Fatalf("read payload: %v (found %t)", err, kept != nil)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	end := int(kept.Header.LogPos)
	if !bytes.Equal(kept.RawData, data[end-int(kept.Header.EventSize):end]) {
		t.Fatal("retained payload frame changed")
	}
	inners := 0
	if err := kept.Event.(*streamedPayload).each(func(*replication.BinlogEvent) error {
		inners++
		return nil
	}); err != nil || inners == 0 {
		t.Fatalf("retained payload replay: %d events, %v", inners, err)
	}
}

func TestParseFilesRetainsCapturedCells(t *testing.T) {
	const path = "testdata/mysql-8.0.46-dml-full.binlog"
	p := NewParser().(*parser)
	p.SetCaptureRowImages(true)
	p.SetCaptureFlashback(true)
	var first RawEvent
	keepFirstWrite := func(raw RawEvent) error {
		if raw.EventType == kindWriteRows && first.EventType == "" {
			first = raw
		}
		return nil
	}
	err := p.ParseFiles([]string{path}, keepFirstWrite)
	if err != nil || len(first.RowImages) == 0 || len(first.FlashRows) == 0 {
		t.Fatalf("read captured rows: %v, event %+v", err, first)
	}
	if got := first.RowImages[0].After[3].Text; got != "alpha" {
		t.Fatalf("captured note %q, want alpha", got)
	}
	if got := first.FlashRows[0].After[3]; !strings.Contains(got, "alpha") && !strings.Contains(got, "616c706861") {
		t.Fatalf("flashback note %q, want an alpha literal", got)
	}

	p.SetCaptureFlashback(false)
	p.SetCaptureRowImages(false)
	p.SetCaptureRedo(true)
	first = RawEvent{}
	err = p.ParseFiles([]string{path}, keepFirstWrite)
	if err != nil || len(first.RedoRows) == 0 {
		t.Fatalf("read redo rows: %v, event %+v", err, first)
	}
	redo := first.RedoRows[0]
	if redo.After[3] != "alpha" || !bytes.Equal(redo.After[7].([]byte), []byte{1}) || !bytes.Contains(redo.AfterDocs[6], []byte("sku")) {
		t.Fatalf("redo cells changed: %+v", redo)
	}
}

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

func TestParseFilesRequiresInitialFormatDescriptionPerFile(t *testing.T) {
	const valid = "testdata/mysql-8.0.46-committed-duration.binlog"
	data, err := os.ReadFile(valid)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	magicOnly := filepath.Join(dir, "magic-only.binlog")
	if err := os.WriteFile(magicOnly, data[:binlogMagicSize], 0o600); err != nil {
		t.Fatal(err)
	}
	// Magic followed directly by the fixture's GTID frame [197,276) with no FDE.
	noFDE := filepath.Join(dir, "no-fde-gtid.binlog")
	if err := os.WriteFile(noFDE, append(append([]byte{}, data[:binlogMagicSize]...), data[197:276]...), 0o600); err != nil {
		t.Fatal(err)
	}
	// Valid file containing only an FDE must still parse cleanly.
	fdeLen := int(binary.LittleEndian.Uint32(data[binlogMagicSize+eventSizeOffset:]))
	fdeOnly := filepath.Join(dir, "fde-only.binlog")
	if err := os.WriteFile(fdeOnly, data[:binlogMagicSize+fdeLen], 0o600); err != nil {
		t.Fatal(err)
	}

	for _, bad := range []struct {
		name string
		path string
	}{
		{"magic-only after valid", magicOnly},
		{"non-FDE first event after valid", noFDE},
	} {
		t.Run(bad.name, func(t *testing.T) {
			err := NewParser().ParseFiles([]string{valid, bad.path}, func(RawEvent) error { return nil })
			if !errors.Is(err, ErrNoFormatDescription) {
				t.Fatalf("err = %v, want ErrNoFormatDescription", err)
			}
		})
	}

	var fdeEvents int
	if err := NewParser().ParseFiles([]string{fdeOnly}, func(raw RawEvent) error {
		if raw.EventType != kindFormatDescription {
			t.Fatalf("unexpected event %q in FDE-only file", raw.EventType)
		}
		fdeEvents++
		return nil
	}); err != nil {
		t.Fatalf("FDE-only file failed: %v", err)
	}
	if fdeEvents != 1 {
		t.Fatalf("FDE-only events = %d, want 1", fdeEvents)
	}
}
