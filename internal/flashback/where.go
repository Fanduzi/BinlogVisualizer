// Package flashback: the --where row predicate applied at staging.
package flashback

import (
	"fmt"
	"strings"

	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
	"binlogviz/internal/mysqlexpr"
)

// flashSelection partitions one checked row event's rows into kept and
// dropped subsets while preserving each row's original index in ev.FlashRows.
type flashSelection struct {
	kept       []model.FlashRow
	keptIdx    []int
	dropped    []model.FlashRow
	droppedIdx []int
}

// selectFlashRows partitions the rows of one checked row event by the --where
// predicate. The checked-image checks ran before this; the predicate only
// decides which rows are staged.
func (a *Planner) selectFlashRows(rows []model.FlashRow) (flashSelection, error) {
	w := a.opts.Where
	if w == nil || len(rows) == 0 {
		idx := make([]int, len(rows))
		for i := range rows {
			idx[i] = i
		}
		return flashSelection{kept: rows, keptIdx: idx}, nil
	}
	sel := flashSelection{
		kept:    make([]model.FlashRow, 0, len(rows)),
		keptIdx: make([]int, 0, len(rows)),
	}
	for i, row := range rows {
		if missing := w.MissingRef(row.Columns); missing != "" {
			return flashSelection{}, whereColumnError(a.refusalTable(row.Schema, row.Table), missing)
		}
		image := row.Before
		if row.Op == "INSERT" {
			image = row.After
		}
		env := make(map[string]mysqlexpr.GenVal, len(w.Refs()))
		for c, name := range row.Columns {
			lname := strings.ToLower(name)
			if c >= len(image) || !w.References(lname) {
				continue
			}
			var col model.FlashCol
			if c < len(row.Cols) {
				col = row.Cols[c]
			}
			env[lname] = mysqlexpr.LiteralCell(image[c], col)
		}
		if w.Match(env) {
			sel.kept = append(sel.kept, row)
			sel.keptIdx = append(sel.keptIdx, i)
		} else {
			sel.dropped = append(sel.dropped, row)
			sel.droppedIdx = append(sel.droppedIdx, i)
		}
	}
	return sel, nil
}

// whereColumnError refuses a predicate that names a column the row does not
// have — the MySQL ERROR 1054 shape (ADR 0024).
func whereColumnError(table, column string) error {
	return refuse("where_column", table, fmt.Errorf("%s", i18n.Tf("error.whereColumn", map[string]any{
		"Table":  table,
		"Column": column,
	})))
}
