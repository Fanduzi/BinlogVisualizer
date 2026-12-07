//go:build unix

package analyzer

import "golang.org/x/sys/unix"

// statfsAvail reports the bytes available on the filesystem holding dir.
func statfsAvail(dir string) (uint64, bool) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, false
	}
	return st.Bavail * uint64(st.Bsize), true
}
