//go:build !(unix && (amd64 || arm64 || riscv64 || ppc64le || s390x || loong64))

package binlog

import "os"

// mapBinlog has no mapping here, so readEvents uses its buffered reader.
func mapBinlog(*os.File, os.FileInfo) ([]byte, func() error, bool) {
	return nil, nil, false
}
