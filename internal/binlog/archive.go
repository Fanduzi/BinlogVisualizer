// Package binlog detects compressed binlog archives (.gz/.zst) and at-rest encrypted headers.
package binlog

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/klauspost/compress/zstd"
)

// EncryptedBinlogMagic is the 4-byte file header written by MySQL 8.0+ when
// binlog_encryption=ON (0xfd 'b' 'i' 'n').
var EncryptedBinlogMagic = []byte{0xfd, 'b', 'i', 'n'}

// maxArchiveZstdWindow bounds zstd archive decompression memory to 128 MiB,
// covering standard zstd compression levels up to --ultra -22.
const maxArchiveZstdWindow = 128 << 20

// archiveKind identifies transparent outer compression on a local binlog stream.
type archiveKind uint8

const (
	archiveNone archiveKind = iota
	archiveGzip
	archiveZstd
)

func (k archiveKind) String() string {
	switch k {
	case archiveGzip:
		return "gzip"
	case archiveZstd:
		return "zstd"
	default:
		return "none"
	}
}

// EncryptedBinlogError reports a MySQL 8.0+ at-rest encrypted binlog
// (binlog_encryption=ON, header magic 0xfd 'b' 'i' 'n') that cannot be decoded
// offline without the server keyring.
type EncryptedBinlogError struct {
	Path string
}

func (e *EncryptedBinlogError) Error() string {
	return fmt.Sprintf("%s: binlog is encrypted at rest (binlog_encryption=ON, header 0xfd'bin') and cannot be decoded offline", e.Path)
}

// CorruptArchiveError reports a corrupt or truncated outer gzip or zstd stream.
type CorruptArchiveError struct {
	Path   string
	Format string
	Cause  string
}

func (e *CorruptArchiveError) Error() string {
	return fmt.Sprintf("%s: corrupt or truncated %s binlog archive: %s", e.Path, e.Format, e.Cause)
}

var errMappedArchive = errors.New("compressed binlog archive cannot be mmap-indexed")

func detectArchiveMagic(head []byte) archiveKind {
	if len(head) >= 2 && head[0] == 0x1f && head[1] == 0x8b {
		return archiveGzip
	}
	if len(head) >= 4 && head[0] == 0x28 && head[1] == 0xb5 && head[2] == 0x2f && head[3] == 0xfd {
		return archiveZstd
	}
	return archiveNone
}

func isEncryptedBinlogMagic(head []byte) bool {
	return len(head) >= binlogMagicSize && bytes.Equal(head[:binlogMagicSize], EncryptedBinlogMagic)
}

// IsCompressedFile reports whether path starts with a supported compressed
// binlog archive magic (gzip or zstd).
func IsCompressedFile(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	var head [binlogMagicSize]byte
	n, err := io.ReadFull(f, head[:])
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return false, err
	}
	return detectArchiveMagic(head[:n]) != archiveNone, nil
}

type archiveReader struct {
	path   string
	format string
	r      io.Reader
	close  func() error
}

func (a *archiveReader) Read(p []byte) (int, error) {
	n, err := a.r.Read(p)
	if err != nil && err != io.EOF {
		return n, &CorruptArchiveError{Path: a.path, Format: a.format, Cause: err.Error()}
	}
	return n, err
}

func (a *archiveReader) Close() error {
	if a == nil || a.close == nil {
		return nil
	}
	return a.close()
}

func openArchiveReader(path string, kind archiveKind, src io.Reader) (*archiveReader, error) {
	format := kind.String()
	switch kind {
	case archiveGzip:
		if _, ok := src.(*bufio.Reader); !ok {
			src = bufio.NewReaderSize(src, 64<<10)
		}
		gz, err := gzip.NewReader(src)
		if err != nil {
			return nil, &CorruptArchiveError{Path: path, Format: format, Cause: err.Error()}
		}
		return &archiveReader{path: path, format: format, r: gz, close: gz.Close}, nil
	case archiveZstd:
		dec, err := zstd.NewReader(src,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderLowmem(true),
			zstd.WithDecoderMaxWindow(maxArchiveZstdWindow),
		)
		if err != nil {
			return nil, &CorruptArchiveError{Path: path, Format: format, Cause: err.Error()}
		}
		return &archiveReader{
			path:   path,
			format: format,
			r:      dec,
			close: func() error {
				dec.Close()
				return nil
			},
		}, nil
	default:
		return nil, fmt.Errorf("%s: unsupported archive format %v", path, kind)
	}
}

func (r *eventReader) openFile(f *os.File, info os.FileInfo) ([]byte, func(), error) {
	r.size = info.Size()
	var cleanups []func()
	cleanup := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}
	onCleanup := func(fn func()) { cleanups = append(cleanups, fn) }

	var rawSource io.Reader
	var kind archiveKind
	var magic [binlogMagicSize]byte
	var head []byte

	if mapped, unmap, ok := mapBinlog(f, info); ok {
		kind = detectArchiveMagic(mapped)
		if kind != archiveNone {
			// Compressed archives are streamed, never mmap-indexed; f stays at offset 0.
			_ = unmap()
			rawSource = f
		} else {
			onCleanup(func() { _ = unmap() })
			r.mapped = mapped
			if len(mapped) < binlogMagicSize {
				cleanup()
				return nil, nil, io.ErrUnexpectedEOF
			}
			head = mapped[:binlogMagicSize]
		}
	} else {
		src := streamReaders.Get().(*bufio.Reader)
		src.Reset(f)
		onCleanup(func() {
			src.Reset(nil)
			streamReaders.Put(src)
		})
		peeked, peekErr := src.Peek(binlogMagicSize)
		if len(peeked) == 0 {
			cleanup()
			if peekErr != nil {
				return nil, nil, peekErr
			}
			return nil, nil, io.EOF
		}
		kind = detectArchiveMagic(peeked)
		if kind != archiveNone {
			rawSource = src
		} else {
			if len(peeked) < binlogMagicSize {
				cleanup()
				if peekErr == io.EOF {
					return nil, nil, io.ErrUnexpectedEOF
				}
				return nil, nil, peekErr
			}
			copy(magic[:], peeked[:binlogMagicSize])
			_, _ = src.Discard(binlogMagicSize)
			head = magic[:]
			r.reader = src
			if !info.Mode().IsRegular() {
				r.size = -1
			}
		}
	}

	if kind != archiveNone {
		ar, err := openArchiveReader(r.path, kind, rawSource)
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		onCleanup(func() { _ = ar.Close() })
		br := streamReaders.Get().(*bufio.Reader)
		br.Reset(ar)
		onCleanup(func() {
			br.Reset(nil)
			streamReaders.Put(br)
		})
		r.compressed = true
		r.size = -1
		r.reader = br
		if _, err := io.ReadFull(r.reader, magic[:]); err != nil {
			cleanup()
			return nil, nil, err
		}
		head = magic[:]
	}

	return head, cleanup, nil
}
