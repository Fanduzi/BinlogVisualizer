package analyzer

// SetActivityInlineLimitForTest sets how many (table, minute) points stay
// on the result. The returned function restores the previous limit.
func SetActivityInlineLimitForTest(n int) func() {
	prev := activityInlineLimit
	activityInlineLimit = n
	return func() { activityInlineLimit = prev }
}

// SetSpillResidentBytesForTest sets the buffer budget. The returned
// function restores the previous budget.
func SetSpillResidentBytesForTest(n int) func() {
	prev := spillResidentBytes
	spillResidentBytes = n
	return func() { spillResidentBytes = prev }
}

// SetSpillDiskAvailForTest installs the free-space check. The returned
// function restores the previous one.
func SetSpillDiskAvailForTest(fn func() (uint64, bool)) func() {
	prev := spillDiskAvail
	spillDiskAvail = fn
	return func() { spillDiskAvail = prev }
}

// SetSpillObserveForTest installs the flush and merge hook. The returned
// function restores the previous hook.
func SetSpillObserveForTest(fn func(*activityStore)) func() {
	prev := spillObserve
	spillObserve = fn
	return func() { spillObserve = prev }
}
