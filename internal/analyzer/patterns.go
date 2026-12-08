// Package analyzer derives deterministic workload patterns from finalized transactions.
package analyzer

import (
	"fmt"
	"sort"
	"strings"

	"binlogviz/internal/model"
)

func patternIdentity(txn model.Transaction) (string, string) {
	tables := sortedMapKeys(txn.Tables)
	ops := sortedMapKeys(txn.Operations)
	shape := rowsPerEventBucket(txn.TotalRows, txn.EventCount)

	key := fmt.Sprintf("tables=%s|ops=%s|shape=%s", strings.Join(tables, "+"), strings.Join(ops, "+"), shape)
	if len(tables) == 0 && len(ops) == 0 {
		return key, "unknown workload shape"
	}

	label := fmt.Sprintf("%s / %s / %s batch", humanJoin(tables), humanJoin(ops), shape)
	return key, label
}

func sortedMapKeys(m map[string]int) []string {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func rowsPerEventBucket(totalRows, eventCount int) string {
	return [...]string{"tiny", "small", "medium", "large"}[rowsPerEventShape(totalRows, eventCount)]
}

func rowsPerEventShape(totalRows, eventCount int) int {
	if eventCount <= 0 {
		if totalRows <= 0 {
			return 0
		}
		return 3
	}

	rowsPerEvent := float64(totalRows) / float64(eventCount)
	switch {
	case rowsPerEvent < 2:
		return 0
	case rowsPerEvent <= 5:
		return 1
	case rowsPerEvent <= 20:
		return 2
	default:
		return 3
	}
}

func humanJoin(parts []string) string {
	if len(parts) == 0 {
		return "unknown"
	}
	return strings.Join(parts, " + ")
}
