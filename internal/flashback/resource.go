package flashback

import (
	"binlogviz/internal/clierr"
	"binlogviz/internal/i18n"
	"binlogviz/internal/reslimit"
)

// ResourceError is an enforced ceiling (ADR 0012). Reason is spill_limit or
// memory_limit. The CLI maps it to exit 10, never exit 2.
type ResourceError struct {
	Reason string
	Limit  int64
	Used   int64
}

func (e *ResourceError) Error() string {
	if e == nil {
		return ""
	}
	return i18n.Tf("error.flashbackResource", map[string]any{
		"Reason": e.Reason,
		"Limit":  e.Limit,
		"Used":   e.Used,
	})
}

// ValidateResourceEnv rejects a set-but-unusable ceiling before any binlog is
// read. Unset means no spill ceiling, and the memory ceiling stays GOMEMLIMIT
// (ADR 0013).
func ValidateResourceEnv() error {
	if _, err := spillLimitFromEnv(); err != nil {
		return err
	}
	_, err := memoryLimitFromEnv()
	return err
}

func spillLimitFromEnv() (int64, error) {
	return parseByteCeiling("BINLOGVIZ_SPILL_BYTES")
}

func memoryLimitFromEnv() (int64, error) {
	return parseByteCeiling("BINLOGVIZ_MEMORY_BYTES")
}

func parseByteCeiling(name string) (int64, error) {
	limit, invalid := reslimit.ByteCeiling(name)
	if invalid != "" {
		return 0, clierr.Errorf(clierr.KindUsage, "%s", i18n.Tf("error.flashbackByteEnv", map[string]any{
			"Name":  name,
			"Value": invalid,
		}))
	}
	return limit, nil
}

// reviewBudget fails when the row spill plus the review spill pass the ceiling.
func (a *Planner) reviewBudget(reviewBytes int64) error {
	return a.overBudget(reviewBytes)
}

func (a *Planner) overBudget(extra int64) error {
	if a == nil || a.spillLimit <= 0 {
		return nil
	}
	var row int64
	if a.flashSpill != nil {
		row += a.flashSpill.size
	}
	if a.reviewDropSpill != nil {
		row += a.reviewDropSpill.size
	}
	used := row + extra
	if used > a.spillLimit {
		return &ResourceError{Reason: "spill_limit", Limit: a.spillLimit, Used: used}
	}
	return nil
}

// checkMemory fails when HeapAlloc stays above 90% of the ceiling after one GC.
// The ceiling is BINLOGVIZ_MEMORY_BYTES when that is set, otherwise a finite
// GOMEMLIMIT (ADR 0013). A value above GOMEMLIMIT does not raise the runtime limit.
func (a *Planner) checkMemory() error {
	if a == nil {
		return nil
	}
	return heapOver(a.memLimit)
}

// CheckMemory is the flashback heap ceiling for paths that are not the planner,
// including flashback verify. An invalid BINLOGVIZ_MEMORY_BYTES is a usage error.
func CheckMemory() error {
	limit, err := memoryLimitFromEnv()
	if err != nil {
		return err
	}
	return heapOver(limit)
}

func heapOver(limit int64) error {
	if ceiling, used, over := reslimit.HeapOver(limit); over {
		return &ResourceError{Reason: "memory_limit", Limit: ceiling, Used: used}
	}
	return nil
}
