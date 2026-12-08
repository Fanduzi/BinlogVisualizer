package analyzer

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"binlogviz/internal/model"
)

func (b *TransactionBuilder) openBeginFailure(conflictAt time.Time) error {
	e := &OpenBeginError{}
	if b == nil || b.current == nil {
		return e
	}
	e.SavepointRollback = b.current.sawSavepointRollback
	if b.current.totalRows <= 0 {
		return e
	}
	e.Rows = b.current.totalRows
	e.Tables = joinedTxnTables(b.current.tables)
	if e.Tables == "" {
		e.Tables = "-"
	}
	start := b.current.startTime
	end := b.current.endTime
	if !conflictAt.IsZero() && (end.IsZero() || conflictAt.After(end)) {
		end = conflictAt
	}
	if !start.IsZero() && !end.Before(start) {
		e.Duration = end.Sub(start)
	}
	e.Location = openSpanLocation(b.current.binlogPathStart, b.current.binlogPathEnd, b.current.positionStart, b.current.positionEnd)
	return e
}

func openDMLGroupFrom(t *inFlightTxn) model.OpenDMLGroup {
	group := model.OpenDMLGroup{
		TxnKey:          t.key(),
		GTID:            t.gtidString(),
		StartTime:       t.startTime,
		EndTime:         t.endTime,
		TotalRows:       t.totalRows,
		Tables:          exportTxnTables(t.tables),
		BinlogPathStart: t.binlogPathStart,
		BinlogPathEnd:   t.binlogPathEnd,
		PositionStart:   t.positionStart,
		PositionEnd:     t.positionEnd,
	}
	if !t.startTime.IsZero() && !t.endTime.Before(t.startTime) {
		group.Duration = t.endTime.Sub(t.startTime)
	}
	return group
}

func joinedTxnTables(tables map[tableIdentity]int) string {
	if len(tables) == 0 {
		return ""
	}
	names := make([]string, 0, len(tables))
	for key := range tables {
		names = append(names, key.String())
	}
	sort.Strings(names)
	const maxNames = 8
	if len(names) > maxNames {
		return strings.Join(names[:maxNames], ",") + fmt.Sprintf(",+%d", len(names)-maxNames)
	}
	return strings.Join(names, ",")
}

func openSpanLocation(pathStart, pathEnd string, start, end int64) string {
	switch {
	case pathStart != "" && pathEnd != "" && pathStart == pathEnd && start != 0 && end != 0:
		return fmt.Sprintf("%s:%d-%d", pathStart, start, end)
	case pathStart != "" && start != 0 && end != 0:
		return fmt.Sprintf("%s:%d-%d", pathStart, start, end)
	case pathStart != "":
		return pathStart
	case start != 0 || end != 0:
		return fmt.Sprintf("%d-%d", start, end)
	default:
		return "N/A"
	}
}
