//go:build !unix

package analyzer

// statfsAvail reports that free-space data is unavailable.
func statfsAvail(string) (uint64, bool) { return 0, false }
