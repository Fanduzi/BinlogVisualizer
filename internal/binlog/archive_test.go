package binlog

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func compressGzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(data); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func compressZstdBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatalf("zstd writer: %v", err)
	}
	if _, err := zw.Write(data); err != nil {
		t.Fatalf("zstd write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zstd close: %v", err)
	}
	return buf.Bytes()
}

func writeArchiveFile(t *testing.T, path string, data []byte) string {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

type eventDigest struct {
	EventType     string
	PositionStart int64
	PositionEnd   int64
	BinlogBytes   int64
	Schema        string
	Table         string
	Query         string
	GTID          string
	XID           string
	RowCount      int
	ServerVersion string
	ServerID      uint32
	ThreadID      uint32
}

func parseEventDigests(t *testing.T, path string) []eventDigest {
	t.Helper()
	var out []eventDigest
	if err := NewParser().ParseFiles([]string{path}, func(raw RawEvent) error {
		out = append(out, eventDigest{
			EventType:     raw.EventType,
			PositionStart: raw.PositionStart,
			PositionEnd:   raw.PositionEnd,
			BinlogBytes:   raw.BinlogBytes,
			Schema:        raw.Schema,
			Table:         raw.Table,
			Query:         raw.Query,
			GTID:          raw.GTID,
			XID:           raw.XID,
			RowCount:      raw.RowCount,
			ServerVersion: raw.ServerVersion,
			ServerID:      raw.ServerID,
			ThreadID:      raw.ThreadID,
		})
		return nil
	}); err != nil {
		t.Fatalf("ParseFiles(%s): %v", path, err)
	}
	return out
}

func TestParseFilesCompressedParity(t *testing.T) {
	fixtures := []string{
		"testdata/mysql-8.0.46-dml-full.binlog",
		"testdata/mysql80_transaction_payload.binlog",
		"testdata/mysql-8.0.46-committed-duration.binlog",
	}
	dir := t.TempDir()

	for _, fixture := range fixtures {
		raw, err := os.ReadFile(fixture)
		if err != nil {
			t.Fatalf("read %s: %v", fixture, err)
		}
		want := parseEventDigests(t, fixture)
		if len(want) == 0 {
			t.Fatalf("fixture %s produced 0 events", fixture)
		}
		base := filepath.Base(fixture)

		mid := len(raw) / 2
		multiGzip := append(compressGzipBytes(t, raw[:mid]), compressGzipBytes(t, raw[mid:])...)

		cases := []struct {
			name string
			path string
		}{
			{"gzip", writeArchiveFile(t, filepath.Join(dir, base+".gz"), compressGzipBytes(t, raw))},
			{"zstd", writeArchiveFile(t, filepath.Join(dir, base+".zst"), compressZstdBytes(t, raw))},
			{"gzip-no-ext", writeArchiveFile(t, filepath.Join(dir, base+".magicgz"), compressGzipBytes(t, raw))},
			{"zstd-no-ext", writeArchiveFile(t, filepath.Join(dir, base+".magiczst"), compressZstdBytes(t, raw))},
			{"gzip-multimember", writeArchiveFile(t, filepath.Join(dir, base+".multi.gz"), multiGzip)},
		}
		for _, tc := range cases {
			t.Run(base+"/"+tc.name, func(t *testing.T) {
				got := parseEventDigests(t, tc.path)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("event mismatch for %s: got %d events, want %d", tc.name, len(got), len(want))
				}
			})
		}
	}
}

func TestParseFilesTinyCompressedFDEOnlyDoesNotFalsePositiveTail(t *testing.T) {
	raw, err := os.ReadFile("testdata/mysql-8.0.46-committed-duration.binlog")
	if err != nil {
		t.Fatal(err)
	}
	fdeLen := int(binary.LittleEndian.Uint32(raw[binlogMagicSize+eventSizeOffset:]))
	fdeOnly := raw[:binlogMagicSize+fdeLen]
	dir := t.TempDir()

	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"gzip", compressGzipBytes(t, fdeOnly)},
		{"zstd", compressZstdBytes(t, fdeOnly)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeArchiveFile(t, filepath.Join(dir, "fde."+tc.name), tc.data)
			events := parseEventDigests(t, path)
			if len(events) != 1 || events[0].EventType != kindFormatDescription {
				t.Fatalf("got %+v, want single FDE", events)
			}
		})
	}
}

func TestParseFilesCompressedCaptureModes(t *testing.T) {
	raw, err := os.ReadFile("testdata/mysql-8.0.46-dml-full.binlog")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	gzPath := writeArchiveFile(t, filepath.Join(dir, "dml.binlog.gz"), compressGzipBytes(t, raw))
	zstPath := writeArchiveFile(t, filepath.Join(dir, "dml.binlog.zst"), compressZstdBytes(t, raw))

	for _, tc := range []struct {
		name string
		path string
	}{
		{"gzip", gzPath},
		{"zstd", zstPath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewParser().(*parser)
			p.SetCaptureRowImages(true)
			p.SetCaptureFlashback(true)
			var first RawEvent
			if err := p.ParseFiles([]string{tc.path}, func(ev RawEvent) error {
				if ev.EventType == kindWriteRows && first.EventType == "" {
					first = ev
				}
				return nil
			}); err != nil {
				t.Fatalf("parse flash/rows: %v", err)
			}
			if len(first.RowImages) == 0 || len(first.FlashRows) == 0 || first.RowImages[0].After[3].Text != "alpha" {
				t.Fatalf("captured rows mismatch: %+v", first)
			}

			p.SetCaptureRowImages(false)
			p.SetCaptureFlashback(false)
			p.SetCaptureRedo(true)
			first = RawEvent{}
			if err := p.ParseFiles([]string{tc.path}, func(ev RawEvent) error {
				if ev.EventType == kindWriteRows && first.EventType == "" {
					first = ev
				}
				return nil
			}); err != nil {
				t.Fatalf("parse redo: %v", err)
			}
			if len(first.RedoRows) == 0 || first.RedoRows[0].After[3] != "alpha" {
				t.Fatalf("captured redo mismatch: %+v", first)
			}
		})
	}
}

func TestParseFilesFromOffsetCompressed(t *testing.T) {
	const fixture = "testdata/mysql-8.0.46-dml-full.binlog"
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	full := parseEventDigests(t, fixture)
	offsetIndex := 0
	for i, ev := range full {
		if ev.EventType == kindGTID {
			offsetIndex = i
			break
		}
	}
	if offsetIndex == 0 {
		t.Fatal("fixture has no GTID event")
	}
	offset := full[offsetIndex].PositionStart

	dir := t.TempDir()
	for _, tc := range []struct {
		name string
		path string
	}{
		{"gzip", writeArchiveFile(t, filepath.Join(dir, "dml.binlog.gz"), compressGzipBytes(t, raw))},
		{"zstd", writeArchiveFile(t, filepath.Join(dir, "dml.binlog.zst"), compressZstdBytes(t, raw))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []eventDigest
			err := NewParser().(OffsetParser).ParseFilesFromOffset([]string{tc.path}, offset, func(ev RawEvent) error {
				got = append(got, eventDigest{
					EventType:     ev.EventType,
					PositionStart: ev.PositionStart,
					PositionEnd:   ev.PositionEnd,
					BinlogBytes:   ev.BinlogBytes,
					Schema:        ev.Schema,
					Table:         ev.Table,
					Query:         ev.Query,
					GTID:          ev.GTID,
					XID:           ev.XID,
					RowCount:      ev.RowCount,
					ServerVersion: ev.ServerVersion,
					ServerID:      ev.ServerID,
					ThreadID:      ev.ThreadID,
				})
				return nil
			})
			if err != nil {
				t.Fatalf("ParseFilesFromOffset: %v", err)
			}
			want := append([]eventDigest{full[0]}, full[offsetIndex:]...)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("offset events mismatch: got %d, want %d", len(got), len(want))
			}
		})
	}
}

func TestProbeFilesCompressedParity(t *testing.T) {
	const fixture = "testdata/mysql-8.0.46-committed-duration.binlog"
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	want, err := ProbeFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, tc := range []struct {
		name string
		path string
	}{
		{"gzip", writeArchiveFile(t, filepath.Join(dir, "mysql-bin.000001.gz"), compressGzipBytes(t, raw))},
		{"zstd", writeArchiveFile(t, filepath.Join(dir, "mysql-bin.000001.zst"), compressZstdBytes(t, raw))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ProbeFile(tc.path)
			if err != nil {
				t.Fatalf("ProbeFile: %v", err)
			}
			if !got.FirstEventAt.Equal(want.FirstEventAt) {
				t.Fatalf("FirstEventAt = %v, want %v", got.FirstEventAt, want.FirstEventAt)
			}
		})
	}
}

func TestOpenMappedFileCompressedAndEncrypted(t *testing.T) {
	raw, err := os.ReadFile("testdata/mysql-8.0.46-dml-full.binlog")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"gzip", compressGzipBytes(t, raw)},
		{"zstd", compressZstdBytes(t, raw)},
		{"truncated-gzip-magic", []byte{0x1f, 0x8b}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeArchiveFile(t, filepath.Join(dir, tc.name), tc.data)
			mf, err := OpenMappedFile(path)
			if err != nil || mf != nil {
				if mf != nil {
					_ = mf.Close()
				}
				t.Fatalf("OpenMappedFile(%s) = (%v, %v), want (nil, nil)", tc.name, mf, err)
			}
		})
	}

	encPath := writeArchiveFile(t, filepath.Join(dir, "encrypted.binlog"), append(append([]byte{}, EncryptedBinlogMagic...), 0x01, 0x02, 0x03))
	mf, err := OpenMappedFile(encPath)
	if mf != nil {
		_ = mf.Close()
	}
	var encErr *EncryptedBinlogError
	if !errors.As(err, &encErr) || encErr.Path != encPath {
		t.Fatalf("OpenMappedFile(encrypted) = (%v, %v), want EncryptedBinlogError", mf, err)
	}
}

func TestEncryptedBinlogDetectionRawAndCompressed(t *testing.T) {
	payload := append(append([]byte{}, EncryptedBinlogMagic...), 0x01, 0x00, 0x00, 0x10)
	dir := t.TempDir()

	cases := []struct {
		name string
		path string
	}{
		{"raw-4byte", writeArchiveFile(t, filepath.Join(dir, "enc4.binlog"), EncryptedBinlogMagic)},
		{"raw", writeArchiveFile(t, filepath.Join(dir, "enc.binlog"), payload)},
		{"gzip", writeArchiveFile(t, filepath.Join(dir, "enc.binlog.gz"), compressGzipBytes(t, payload))},
		{"zstd", writeArchiveFile(t, filepath.Join(dir, "enc.binlog.zst"), compressZstdBytes(t, payload))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := NewParser().ParseFiles([]string{tc.path}, func(RawEvent) error { return nil })
			var encErr *EncryptedBinlogError
			if !errors.As(err, &encErr) || encErr.Path != tc.path {
				t.Fatalf("ParseFiles(%s) err = %v, want EncryptedBinlogError", tc.name, err)
			}
			_, probeErr := ProbeFile(tc.path)
			if !errors.As(probeErr, &encErr) {
				t.Fatalf("ProbeFile(%s) err = %v, want EncryptedBinlogError", tc.name, probeErr)
			}
		})
	}
}

func TestCorruptAndEdgeCompressedArchives(t *testing.T) {
	raw, err := os.ReadFile("testdata/mysql-8.0.46-dml-full.binlog")
	if err != nil {
		t.Fatal(err)
	}
	gzValid := compressGzipBytes(t, raw)
	zstValid := compressZstdBytes(t, raw)

	gzBadCRC := append([]byte(nil), gzValid...)
	gzBadCRC[len(gzBadCRC)-5] ^= 0xff

	zstBadBody := append([]byte(nil), zstValid...)
	zstBadBody[len(zstBadBody)/2] ^= 0xff

	dir := t.TempDir()
	archiveCases := []struct {
		name       string
		data       []byte
		wantFormat string
	}{
		{"gzip-magic-only", []byte{0x1f, 0x8b}, "gzip"},
		{"gzip-truncated", gzValid[:len(gzValid)/2], "gzip"},
		{"gzip-bad-crc", gzBadCRC, "gzip"},
		{"gzip-trailing-garbage", append(append([]byte(nil), gzValid...), "junk"...), "gzip"},
		{"zstd-magic-only", []byte{0x28, 0xb5, 0x2f, 0xfd}, "zstd"},
		{"zstd-truncated", zstValid[:len(zstValid)/2], "zstd"},
		{"zstd-bad-body", zstBadBody, "zstd"},
		{"zstd-trailing-garbage", append(append([]byte(nil), zstValid...), "junk"...), "zstd"},
	}
	for _, tc := range archiveCases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeArchiveFile(t, filepath.Join(dir, tc.name), tc.data)
			err := NewParser().ParseFiles([]string{path}, func(RawEvent) error { return nil })
			var archErr *CorruptArchiveError
			if !errors.As(err, &archErr) {
				t.Fatalf("ParseFiles(%s) err = %v, want CorruptArchiveError", tc.name, err)
			}
			if archErr.Format != tc.wantFormat || archErr.Path != path {
				t.Fatalf("CorruptArchiveError = %+v, want format=%s path=%s", archErr, tc.wantFormat, path)
			}
		})
	}

	// Valid compression wrapping invalid/truncated binlog content.
	t.Run("gzip-empty-content", func(t *testing.T) {
		path := writeArchiveFile(t, filepath.Join(dir, "empty.binlog.gz"), compressGzipBytes(t, nil))
		err := NewParser().ParseFiles([]string{path}, func(RawEvent) error { return nil })
		if !errors.Is(err, io.EOF) {
			t.Fatalf("err = %v, want io.EOF", err)
		}
	})
	t.Run("zstd-magic-only-no-fde", func(t *testing.T) {
		path := writeArchiveFile(t, filepath.Join(dir, "nofde.binlog.zst"), compressZstdBytes(t, raw[:binlogMagicSize]))
		err := NewParser().ParseFiles([]string{path}, func(RawEvent) error { return nil })
		if !errors.Is(err, ErrNoFormatDescription) {
			t.Fatalf("err = %v, want ErrNoFormatDescription", err)
		}
	})
	t.Run("gzip-truncated-inner-binlog", func(t *testing.T) {
		path := writeArchiveFile(t, filepath.Join(dir, "trunc.binlog.gz"), compressGzipBytes(t, raw[:250]))
		err := NewParser().ParseFiles([]string{path}, func(RawEvent) error { return nil })
		if err == nil {
			t.Fatal("expected error for truncated inner binlog")
		}
		var archErr *CorruptArchiveError
		if errors.As(err, &archErr) {
			t.Fatalf("valid gzip wrapping truncated binlog should not be CorruptArchiveError: %v", err)
		}
	})
}
