package binlog

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"

	"binlogviz/internal/model"
)

// TestChunkedParseMatchesSerial reads every fixture through the chunk indexer
// and requires the same events, in the same order, or the same error.
func TestChunkedParseMatchesSerial(t *testing.T) {
	fixtures, err := filepath.Glob("testdata/*.binlog")
	if err != nil || len(fixtures) == 0 {
		t.Fatalf("fixtures: %v (%d files)", err, len(fixtures))
	}
	for _, path := range fixtures {
		t.Run(filepath.Base(path), func(t *testing.T) {
			want, wantErr := collectSerialEvents(t, path)
			mf := mapChunkFixture(t, path)
			chunks := IndexMappedChunks(mf, 4, 1024)
			var got []RawEvent
			var gotErr error
			for _, chunk := range chunks {
				gotErr = parseChunk(mf, chunk, func(raw RawEvent) { got = append(got, carriedEvent(t, raw)) })
				if gotErr != nil {
					break
				}
			}
			if (wantErr == nil) != (gotErr == nil) || (wantErr != nil && wantErr.Error() != gotErr.Error()) {
				t.Fatalf("serial error %v, chunked error %v", wantErr, gotErr)
			}
			if wantErr != nil {
				return
			}
			if len(got) != len(want) {
				t.Fatalf("%d chunks produced %d events, serial produced %d", len(chunks), len(got), len(want))
			}
			for i := range want {
				want[i] = carriedEvent(t, want[i])
				if !reflect.DeepEqual(want[i], got[i]) {
					t.Fatalf("event %d differs\nserial  %+v\nchunked %+v", i, want[i], got[i])
				}
			}
		})
	}
}

func TestIndexMappedChunksCoversFileAndCutsSafely(t *testing.T) {
	path := filepath.Join("testdata", "mysql-8.0.46-dml-full.binlog")
	mf := mapChunkFixture(t, path)
	chunks := IndexMappedChunks(mf, 8, 1024)
	if len(chunks) < 2 {
		t.Fatalf("expected several chunks, got %d", len(chunks))
	}
	for i, chunk := range chunks {
		if chunk.Start >= chunk.End {
			t.Fatalf("chunk %d is empty: [%d,%d)", i, chunk.Start, chunk.End)
		}
		if chunk.IsFirst != (i == 0) || chunk.IsLast != (i == len(chunks)-1) {
			t.Fatalf("chunk %d has wrong first/last flags: %+v", i, chunk)
		}
		if chunk.IsFirst && chunk.Start != binlogMagicSize {
			t.Fatalf("first chunk starts at %d", chunk.Start)
		}
		if i > 0 && chunks[i-1].End != chunk.Start {
			t.Fatalf("chunk %d starts at %d, previous ends at %d", i, chunk.Start, chunks[i-1].End)
		}
		if chunk.IsLast && chunk.End != int64(len(mf.data)) {
			t.Fatalf("last chunk ends at %d, file is %d bytes", chunk.End, len(mf.data))
		}
		for _, offset := range chunk.TableMapOffsets {
			if offset < binlogMagicSize || offset >= chunk.Start {
				t.Fatalf("chunk %d primes table map at %d, outside [4,%d)", i, offset, chunk.Start)
			}
		}
	}
}

func TestIndexMappedChunksMalformedHeaderKeepsTail(t *testing.T) {
	body := readFixture(t, "mysql-8.0.46-dml-full.binlog")
	fdeEnd := binlogMagicSize + int(eventSizeAt(body, binlogMagicSize))
	if fdeEnd+replication.EventHeaderSize > len(body) {
		t.Skip("fixture has no event after the Format Description")
	}
	corrupt := append([]byte(nil), body...)
	// A too-small event ends the walk exactly where a worker must report it.
	copy(corrupt[fdeEnd+eventSizeOffset:], []byte{4, 0, 0, 0})
	path := writeTempBinlog(t, corrupt)
	mf := mapChunkFixture(t, path)
	chunks := IndexMappedChunks(mf, 6, 1024)
	if len(chunks) == 0 || !chunks[len(chunks)-1].IsLast || chunks[len(chunks)-1].End != int64(len(mf.data)) {
		t.Fatalf("last chunk does not reach the file end: %+v", chunks)
	}
	wantEvents, wantErr := collectSerialEvents(t, path)
	var got []RawEvent
	gotErr := parseChunks(t, mf, chunks, func(raw RawEvent) { got = append(got, raw) })
	if wantErr == nil || gotErr == nil || wantErr.Error() != gotErr.Error() {
		t.Fatalf("serial error %v, chunked error %v", wantErr, gotErr)
	}
	if len(got) != len(wantEvents) {
		t.Fatalf("chunked events before the failure %d, serial %d", len(got), len(wantEvents))
	}
}

func TestChunkedParseTruncatedTailMatchesSerial(t *testing.T) {
	body := readFixture(t, "mysql-8.0.46-dml-full.binlog")
	for _, cut := range []int{1, 7, 18} {
		path := writeTempBinlog(t, body[:len(body)-cut])
		want, wantErr := collectSerialEvents(t, path)
		var got []RawEvent
		mf := mapChunkFixture(t, path)
		gotErr := parseChunks(t, mf, IndexMappedChunks(mf, 4, 1024), func(raw RawEvent) { got = append(got, raw) })
		if wantErr == nil || gotErr == nil || wantErr.Error() != gotErr.Error() {
			t.Fatalf("cut %d: serial error %v, chunked error %v", cut, wantErr, gotErr)
		}
		if len(got) != len(want) {
			t.Fatalf("cut %d: chunked %d events, serial %d", cut, len(got), len(want))
		}
	}
}

func TestOpenMappedFileFallsBackWithoutMapping(t *testing.T) {
	if got, err := OpenMappedFile(filepath.Join(t.TempDir(), "missing")); err == nil || got != nil {
		t.Fatalf("missing file: %v, %v", got, err)
	}
	empty := writeTempBinlog(t, nil)
	if got, err := OpenMappedFile(empty); got != nil || err != nil {
		t.Fatalf("empty file: %v, %v", got, err)
	}
	mapChunkFixture(t, filepath.Join("testdata", "minimal.binlog"))
	bad := writeTempBinlog(t, []byte("not a binlog"))
	if got, err := OpenMappedFile(bad); got != nil || err == nil {
		t.Fatalf("bad magic: %v, %v", got, err)
	}
}

// carriedEvent maps the reused-event form onto the serial form and copies the
// row-key scratch a chunked handler shares with the next event.
func carriedEvent(t *testing.T, raw RawEvent) RawEvent {
	t.Helper()
	if raw.GTIDSID != "" {
		text := model.GTIDText(raw.GTIDSID, raw.GTIDGNO)
		if raw.GTID != "" && raw.GTID != text {
			t.Fatalf("compact GTID %q disagrees with text %q", text, raw.GTID)
		}
		raw.GTID, raw.GTIDSID, raw.GTIDGNO = text, "", 0
	}
	if raw.XIDUint != 0 {
		text := strconv.FormatUint(raw.XIDUint, 10)
		if raw.XID != "" && raw.XID != text {
			t.Fatalf("compact XID %q disagrees with text %q", text, raw.XID)
		}
		raw.XID, raw.XIDUint = text, 0
	}
	if raw.RawQuerySQL != nil {
		raw.QuerySQL, raw.RawQuerySQL = string(raw.RawQuerySQL), nil
	}
	raw.RowKeys = append([]string(nil), raw.RowKeys...)
	raw.FastPKs.Values = append([]uint64(nil), raw.FastPKs.Values...)
	return raw
}

func collectSerialEvents(t *testing.T, path string) ([]RawEvent, error) {
	t.Helper()
	var out []RawEvent
	err := NewParser().ParseFiles([]string{path}, func(raw RawEvent) error {
		out = append(out, raw)
		return nil
	})
	return out, err
}

func mapChunkFixture(t *testing.T, path string) *MappedFile {
	t.Helper()
	mf, err := OpenMappedFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if mf == nil {
		t.Skip("mmap unavailable")
	}
	t.Cleanup(func() { _ = mf.Close() })
	return mf
}

func parseChunks(t *testing.T, mf *MappedFile, chunks []FileChunk, handler func(RawEvent)) error {
	t.Helper()
	for _, chunk := range chunks {
		if err := parseChunk(mf, chunk, handler); err != nil {
			return err
		}
	}
	return nil
}

func parseChunk(mf *MappedFile, chunk FileChunk, handler func(RawEvent)) error {
	return ParseMappedChunkPtr(mf, chunk, nil, func(raw *RawEvent) error {
		handler(*raw)
		return nil
	})
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func writeTempBinlog(t *testing.T, body []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "case.binlog")
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func eventSizeAt(body []byte, at int) uint32 {
	return binary.LittleEndian.Uint32(body[at+eventSizeOffset:])
}

func TestChunkedParsePrimesActiveTableMapWithoutEmittingIt(t *testing.T) {
	fixture := readFixture(t, "minimal.binlog")
	prefix := fixture[:binlogMagicSize+int(eventSizeAt(fixture, binlogMagicSize))]
	data := append([]byte(nil), prefix...)
	data = appendChunkQuery(data, "BEGIN")
	mapOffset := int64(len(data))
	data = appendTestChunkEvent(data, replication.TABLE_MAP_EVENT, chunkTestBody(t, fixture, replication.TABLE_MAP_EVENT))
	data = appendTestChunkEvent(data, replication.XID_EVENT, make([]byte, 8))
	cut := int64(len(data))
	data = appendChunkQuery(data, "BEGIN")
	data = appendTestChunkEvent(data, replication.WRITE_ROWS_EVENTv2, chunkTestBody(t, fixture, replication.WRITE_ROWS_EVENTv2))
	data = appendTestChunkEvent(data, replication.XID_EVENT, make([]byte, 8))
	path := writeTempBinlog(t, data)
	mf := mapChunkFixture(t, path)
	chunks := IndexMappedChunks(mf, 2, 1)
	if len(chunks) != 2 || chunks[1].Start != cut || !slices.Equal(chunks[1].TableMapOffsets, []int64{mapOffset}) {
		t.Fatalf("expected a cut after the first non-GTID transaction with its table map cached, got %+v", chunks)
	}
	want, wantErr := collectSerialEvents(t, path)
	var got []RawEvent
	gotErr := parseChunks(t, mf, chunks, func(raw RawEvent) { got = append(got, raw) })
	if wantErr != nil || gotErr != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("serial %d events (%v), mapped %d events (%v)", len(want), wantErr, len(got), gotErr)
	}
}

func TestIndexMappedChunksKeepsXAUntilResolved(t *testing.T) {
	fixture := readFixture(t, "minimal.binlog")
	fdeEnd := binlogMagicSize + int(eventSizeAt(fixture, binlogMagicSize))
	data := append([]byte(nil), fixture[:fdeEnd]...)
	data = appendChunkQuery(data, "XA START 'chunk'")
	data = appendChunkQuery(data, "XA END 'chunk'")
	data = appendChunkQuery(data, "XA PREPARE 'chunk'")
	data = appendChunkQuery(data, "SET @a='"+strings.Repeat("x", 2048)+"'")
	data = appendTestChunkEvent(data, replication.XID_EVENT, make([]byte, 8))
	data = appendChunkQuery(data, "XA COMMIT 'chunk'")
	resolved := int64(len(data))
	data = appendChunkQuery(data, "BEGIN")
	data = appendChunkQuery(data, "COMMIT")
	data = appendChunkQuery(data, "BEGIN")
	data = appendChunkQuery(data, "COMMIT")
	mf := mapChunkFixture(t, writeTempBinlog(t, data))
	chunks := IndexMappedChunks(mf, 4, 1)
	if len(chunks) != 2 || chunks[0].End <= resolved {
		t.Fatalf("expected a split only after a transaction following XA closed, got %+v", chunks)
	}
}

func chunkTestBody(t *testing.T, file []byte, eventType replication.EventType) []byte {
	t.Helper()
	for pos := binlogMagicSize; pos < len(file); {
		end := pos + int(eventSizeAt(file, pos))
		if replication.EventType(file[pos+4]) == eventType {
			return file[pos+replication.EventHeaderSize : end-replication.BinlogChecksumLength]
		}
		pos = end
	}
	t.Fatalf("fixture has no %s", eventType)
	return nil
}

func appendChunkQuery(dst []byte, query string) []byte {
	return appendTestChunkEvent(dst, replication.QUERY_EVENT, append(make([]byte, 14), query...))
}

func appendTestChunkEvent(dst []byte, eventType replication.EventType, body []byte) []byte {
	start := len(dst)
	size := replication.EventHeaderSize + len(body) + replication.BinlogChecksumLength
	dst = append(dst, make([]byte, size)...)
	frame := dst[start:]
	frame[4] = byte(eventType)
	binary.LittleEndian.PutUint32(frame[5:], 1)
	binary.LittleEndian.PutUint32(frame[eventSizeOffset:], uint32(size))
	binary.LittleEndian.PutUint32(frame[13:], uint32(len(dst)))
	copy(frame[replication.EventHeaderSize:], body)
	n := size - replication.BinlogChecksumLength
	binary.LittleEndian.PutUint32(frame[n:], crc32.ChecksumIEEE(frame[:n]))
	return dst
}

// TestMappedChunkPtrMatchesSerial reads a fixture through the pointer handler,
// which shares one event and one row-key scratch, and requires the serial
// events byte for byte.
func TestMappedChunkPtrMatchesSerial(t *testing.T) {
	for _, name := range []string{"mysql-8.0.46-dml-full.binlog", "mysql-8.0.46-hot-rows-full.binlog", "mysql-8.4.11-wide-full.binlog"} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join("testdata", name)
			want, wantErr := collectSerialEvents(t, path)
			mf := mapChunkFixture(t, path)
			var got []RawEvent
			var gotErr error
			for _, chunk := range IndexMappedChunks(mf, 4, 1024) {
				gotErr = ParseMappedChunkPtr(mf, chunk, nil, func(raw *RawEvent) error {
					got = append(got, carriedEvent(t, *raw))
					return nil
				})
				if gotErr != nil {
					break
				}
			}
			if (wantErr == nil) != (gotErr == nil) || (wantErr != nil && wantErr.Error() != gotErr.Error()) {
				t.Fatalf("serial error %v, chunked error %v", wantErr, gotErr)
			}
			if len(got) != len(want) {
				t.Fatalf("pointer handler produced %d events, serial produced %d", len(got), len(want))
			}
			for i := range want {
				want[i] = carriedEvent(t, want[i])
				if !reflect.DeepEqual(want[i], got[i]) {
					t.Fatalf("event %d differs\nserial  %+v\nchunked %+v", i, want[i], got[i])
				}
			}
		})
	}
}

func TestParseFilesReusedEventMatchesValues(t *testing.T) {
	path := filepath.Join("testdata", "mysql-8.0.46-dml-full.binlog")
	want, wantErr := collectSerialEvents(t, path)
	p := NewParser()
	p.(EventReuseParser).SetEventReuse(true)
	var got []RawEvent
	gotErr := p.ParseFiles([]string{path}, func(raw RawEvent) error {
		got = append(got, carriedEvent(t, raw))
		return nil
	})
	if (wantErr == nil) != (gotErr == nil) || len(got) != len(want) {
		t.Fatalf("reused parse produced %d events (error %v), want %d (error %v)", len(got), gotErr, len(want), wantErr)
	}
	for i := range want {
		if want[i] = carriedEvent(t, want[i]); !reflect.DeepEqual(want[i], got[i]) {
			t.Fatalf("event %d differs\nvalues %+v\nreused %+v", i, want[i], got[i])
		}
	}
}
