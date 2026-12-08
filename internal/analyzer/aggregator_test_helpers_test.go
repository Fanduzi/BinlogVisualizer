package analyzer

import (
	"time"

	"binlogviz/internal/model"
)

// evAt passes an event to a sub-aggregator with the minute bucket the analyzer
// computes once per event.
func evAt(ev model.NormalizedEvent) (*model.NormalizedEvent, time.Time) {
	return &ev, truncateToMinute(ev.Timestamp)
}

// evPtr passes an event to an aggregator that only reads it.
func evPtr(ev model.NormalizedEvent) *model.NormalizedEvent { return &ev }
