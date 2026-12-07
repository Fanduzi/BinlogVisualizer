// Package reslimit reads byte ceilings and measures the live Go heap.
package reslimit

import (
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
)

// ByteCeiling returns zero for an unset variable. If a set value is invalid,
// invalid holds the value to show in an error message.
func ByteCeiling(name string) (bytes int64, invalid string) {
	value, set := os.LookupEnv(name)
	if !set {
		return 0, ""
	}
	if value == "" {
		return 0, "empty"
	}
	bytes, err := strconv.ParseInt(value, 10, 64)
	if err != nil || bytes <= 0 {
		return 0, value
	}
	return bytes, ""
}

// HeapOver reports a heap that is still at or above 90 percent of the ceiling
// after one garbage collection. A zero ceiling uses GOMEMLIMIT.
func HeapOver(limit int64) (ceiling, used int64, over bool) {
	if limit == 0 {
		limit = debug.SetMemoryLimit(-1)
	}
	if limit <= 0 || limit > 1<<62 {
		return limit, 0, false
	}
	threshold := limit/10*9 + limit%10*9/10
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	if int64(stats.HeapAlloc) < threshold {
		return limit, 0, false
	}
	runtime.GC()
	runtime.ReadMemStats(&stats)
	used = int64(stats.HeapAlloc)
	return limit, used, used >= threshold
}
