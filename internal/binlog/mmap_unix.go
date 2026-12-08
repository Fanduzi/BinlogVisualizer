//go:build unix && (amd64 || arm64 || riscv64 || ppc64le || s390x || loong64)

package binlog

import (
	"os"

	"golang.org/x/sys/unix"
)

func mapBinlog(f *os.File, info os.FileInfo) ([]byte, func() error, bool) {
	if info.Size() <= 0 || !info.Mode().IsRegular() {
		return nil, nil, false
	}
	data, err := unix.Mmap(int(f.Fd()), 0, int(info.Size()), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, nil, false
	}
	_ = unix.Madvise(data, unix.MADV_SEQUENTIAL)
	return data, func() error { return unix.Munmap(data) }, true
}
