// Package binlog verifies that damaged or hostile event bytes stop the parse
// before go-mysql decodes them.
package binlog

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const hostileFixture = "testdata/qa274-spike-m80-head.binlog"

// flipAt flips one byte of the fixture and, when fixCRC is set, recomputes
// the CRC32 footer of the event that holds it, so only the bounds checks can
// catch the damage.
func flipAt(t *testing.T, off int, mask byte, fixCRC bool) string {
	t.Helper()
	body, err := os.ReadFile(hostileFixture)
	if err != nil {
		t.Fatal(err)
	}
	body[off] ^= mask
	if fixCRC {
		pos := binlogMagicSize
		for {
			size := int(binary.LittleEndian.Uint32(body[pos+9:]))
			if off < pos+size {
				binary.LittleEndian.PutUint32(body[pos+size-4:], crc32.ChecksumIEEE(body[pos:pos+size-4]))
				break
			}
			pos += size
		}
	}
	path := filepath.Join(t.TempDir(), "hostile.binlog")
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func parseWithin(t *testing.T, path string, flash bool) error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		p := NewParser()
		if flash {
			p.(FlashbackParser).SetCaptureFlashback(true)
		}
		done <- p.ParseFiles([]string{path}, func(RawEvent) error { return nil })
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("%s: parse did not finish", path)
		return nil
	}
}

func TestHostileFixtureIsIntact(t *testing.T) {
	if err := parseWithin(t, hostileFixture, true); err != nil {
		t.Fatalf("intact fixture: %v", err)
	}
}

func TestHostileEventBytesAreCorrupt(t *testing.T) {
	for _, off := range []int{148, 149, 150, 1029, 1034, 1035} {
		for _, mask := range []byte{0x01, 0xff} {
			for _, fixCRC := range []bool{false, true} {
				for _, flash := range []bool{false, true} {
					err := parseWithin(t, flipAt(t, off, mask, fixCRC), flash)
					var corrupt *CorruptEventError
					if err == nil || (!fixCRC && !errors.As(err, &corrupt)) {
						t.Fatalf("offset %d mask %#x fixCRC %v flash %v: want a corrupt-event error, got %v", off, mask, fixCRC, flash, err)
					}
				}
			}
		}
	}
}
