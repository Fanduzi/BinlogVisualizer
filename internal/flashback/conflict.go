// Package flashback detects conflicts: later changes to selected rows.
package flashback

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"path/filepath"
	"sort"
	"strings"

	"binlogviz/internal/clierr"
	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
	"binlogviz/internal/mysqlexpr"
)

// Flashback conflict policies (--conflict).
const (
	FlashbackConflictRefuse = "refuse"
	FlashbackConflictGuard  = "guard"
)

// flashConflictListed is the default bound on the conflicts kept for
// messages and the plan (--conflict-limit).
const flashConflictListed = 20

// conflictLimit is how many conflicts to list; negative lists all.
func (a *Planner) conflictLimit() int {
	if a.opts.ConflictLimit == 0 {
		return flashConflictListed
	}
	return a.opts.ConflictLimit
}

// FlashbackConflict is one later change to a selected row.
type FlashbackConflict struct {
	Table         string `json:"table"`
	Key           string `json:"key"`
	LaterGTID     string `json:"later_gtid"`
	LaterPosition string `json:"later_position"`
	LaterOp       string `json:"later_op"`
}

// FlashbackConflictError refuses a script that would overwrite later changes.
type FlashbackConflictError struct {
	Count  int
	Listed []FlashbackConflict
}

func (e *FlashbackConflictError) Error() string {
	first := ""
	if len(e.Listed) > 0 {
		c := e.Listed[0]
		first = fmt.Sprintf("%s %s (%s %s at %s)", c.Table, c.Key, c.LaterOp, c.LaterGTID, c.LaterPosition)
	}
	return i18n.Tf("error.flashbackConflict", map[string]any{"Count": e.Count, "First": first})
}

// ValidFlashbackConflict reports whether policy is a --conflict value.
func ValidFlashbackConflict(policy string) bool {
	switch policy {
	case "", FlashbackConflictRefuse, FlashbackConflictGuard:
		return true
	}
	return false
}

func (a *Planner) conflictPolicy() string {
	if a.opts.Conflict == FlashbackConflictGuard {
		return FlashbackConflictGuard
	}
	return FlashbackConflictRefuse
}

func (a *Planner) postImageGuard() bool {
	return a.conflictPolicy() == FlashbackConflictGuard
}

func rowKeyHash(row *model.FlashRow, image []string) (uint64, bool) {
	if image == nil || len(row.Columns) == 0 {
		return 0, false
	}
	h := fnv.New64a()
	h.Write([]byte(strings.ToLower(row.Schema)))
	h.Write([]byte{0})
	h.Write([]byte(strings.ToLower(row.Table)))
	if !row.NoPK && len(row.PK) > 0 {
		for _, i := range row.PK {
			if i < 0 || i >= len(image) {
				return 0, false
			}
			h.Write([]byte{0})
			h.Write([]byte(image[i]))
		}
		return h.Sum64(), true
	}
	h.Write([]byte{1})
	for _, v := range image {
		h.Write([]byte{0})
		h.Write([]byte(v))
	}
	return h.Sum64(), true
}

func txnHash(key string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(key))
	return h.Sum64()
}

func rowKeyLabel(row *model.FlashRow, image []string) string {
	if row.NoPK || len(row.PK) == 0 {
		return "(no primary key; whole row image)"
	}
	parts := make([]string, 0, len(row.PK))
	for _, i := range row.PK {
		if i >= 0 && i < len(image) && i < len(row.Columns) {
			parts = append(parts, row.Columns[i]+"="+mysqlexpr.OneLine(image[i], 64))
		}
	}
	return strings.Join(parts, ",")
}

const (
	keyOwnerNonXA uint8 = 1 << iota
	keyOwnerXA
)

func lowerTableKey(schema, table string) tableKey {
	return tableKey{schema: strings.ToLower(schema), table: strings.ToLower(table)}
}

// changeRef uniquely identifies one logical row change in the scanned binlog
// stream so selecting one row of a transaction resolves only that row's
// conflict candidate and leaves excluded touches of the same key intact.
type changeRef struct {
	path    string
	pos     int64
	rowIdx  int
	rowHash uint64
}

func makeChangeRef(ev model.NormalizedEvent, rowIdx int, row *model.FlashRow) changeRef {
	h := fnv.New64a()
	if row != nil {
		h.Write([]byte(strings.ToLower(row.Schema)))
		h.Write([]byte{0})
		h.Write([]byte(strings.ToLower(row.Table)))
		h.Write([]byte{0})
		h.Write([]byte(row.Op))
		for _, img := range [][]string{row.Before, row.After} {
			h.Write([]byte{1})
			if img == nil {
				h.Write([]byte{0})
				continue
			}
			h.Write([]byte{2})
			for _, v := range img {
				h.Write([]byte{0})
				h.Write([]byte(v))
			}
		}
	}
	return changeRef{path: ev.BinlogPath, pos: ev.PositionStart, rowIdx: rowIdx, rowHash: h.Sum64()}
}

// conflictRef deduplicates settled conflicts per transaction and key.
type conflictRef struct {
	txn uint64
	pos string
	key uint64
}

// pendingConflict is a candidate until the run ends: selecting the exact row
// change drops only that change's candidate; rolled-back XA drops its entries.
type pendingConflict struct {
	seq    int64
	txn    uint64
	key    uint64
	xaID   int64
	detail FlashbackConflict
}

// conflictUncertainty records a later row event on a selected table whose
// identity cells could not be checked for conflicts (e.g. a no-PK MINIMAL
// image or missing metadata). Default generation refuses instead of declaring
// no conflict.
type conflictUncertainty struct {
	seq     int64
	txn     uint64
	table   string
	tk      tableKey
	op      string
	pos     string
	problem string
	xaID    int64
}

func (a *Planner) isTableSelected(tk tableKey) bool {
	return a.flashSelectedTables[tk] != 0
}

func (a *Planner) addSelectedRowKeys(ev model.NormalizedEvent, rowIdx int, row *model.FlashRow, xaID int64) {
	if a.flashKeys == nil {
		a.flashKeys = map[uint64]uint8{}
	}
	if a.flashSelectedTables == nil {
		a.flashSelectedTables = map[tableKey]uint8{}
	}
	tk := lowerTableKey(row.Schema, row.Table)
	bit := keyOwnerNonXA
	if xaID != 0 {
		bit = keyOwnerXA
		if a.flashXATables == nil {
			a.flashXATables = map[int64]map[tableKey]struct{}{}
		}
		if a.flashXATables[xaID] == nil {
			a.flashXATables[xaID] = map[tableKey]struct{}{}
		}
		a.flashXATables[xaID][tk] = struct{}{}
	}
	if xaID == 0 && a.flashSelectedTables[tk]&keyOwnerNonXA == 0 {
		a.trackOpenTxnNewTable(ev.TxnKey, tk)
	}
	a.flashSelectedTables[tk] |= bit
	for _, image := range [][]string{row.Before, row.After} {
		k, ok := rowKeyHash(row, image)
		if !ok {
			continue
		}
		if xaID == 0 && a.flashKeys[k]&keyOwnerNonXA == 0 {
			a.trackOpenTxnNewKey(ev.TxnKey, k)
		}
		a.flashKeys[k] |= bit
		if xaID != 0 {
			if a.flashXAKeys == nil {
				a.flashXAKeys = map[int64]map[uint64]struct{}{}
			}
			if a.flashXAKeys[xaID] == nil {
				a.flashXAKeys[xaID] = map[uint64]struct{}{}
			}
			a.flashXAKeys[xaID][k] = struct{}{}
		}
	}
	ref := makeChangeRef(ev, rowIdx, row)
	delete(a.flashPending, ref)
	delete(a.flashUnchecked, ref)
}

// noteSelectionConflicts updates selected keys and conflict evidence in exact
// event row order: kept rows register their keys and clear only their own
// change candidate, while dropped rows (e.g. excluded by --where) are checked
// against already-selected keys so excluded later touches inside the same
// transaction or event are never lost.
func (a *Planner) noteSelectionConflicts(ev model.NormalizedEvent, sel flashSelection, xaID int64) {
	ki, di := 0, 0
	txn := txnHash(ev.TxnKey)
	gtid := ev.TxnGTID
	for ki < len(sel.kept) || di < len(sel.dropped) {
		takeKept := di >= len(sel.dropped) || (ki < len(sel.kept) && sel.keptIdx[ki] < sel.droppedIdx[di])
		if takeKept {
			a.addSelectedRowKeys(ev, sel.keptIdx[ki], &sel.kept[ki], xaID)
			ki++
			continue
		}
		row := &sel.dropped[di]
		a.recordRowConflicts(ev, sel.droppedIdx[di], row, [][]string{row.Before, row.After}, txn, gtid, xaID)
		di++
	}
}

func (a *Planner) recordRowConflicts(ev model.NormalizedEvent, rowIdx int, row *model.FlashRow, images [][]string, txn uint64, gtid string, xaID int64) {
	if len(a.flashKeys) == 0 {
		return
	}
	ref := makeChangeRef(ev, rowIdx, row)
	if _, exists := a.flashPending[ref]; exists {
		return
	}
	if gtid == "" {
		gtid = "GTID unavailable"
	}
	pos := fmt.Sprintf("%s:%d", filepath.Base(ev.BinlogPath), ev.PositionStart)
	var hits []pendingConflict
	seenKey := map[uint64]struct{}{}
	for _, image := range images {
		k, ok := rowKeyHash(row, image)
		if !ok || a.flashKeys[k] == 0 {
			continue
		}
		if _, dup := seenKey[k]; dup {
			continue
		}
		seenKey[k] = struct{}{}
		a.flashPendingSeq++
		hits = append(hits, pendingConflict{
			seq:  a.flashPendingSeq,
			txn:  txn,
			key:  k,
			xaID: xaID,
			detail: FlashbackConflict{
				Table:         flashTable(row.Schema, row.Table),
				Key:           rowKeyLabel(row, image),
				LaterGTID:     gtid,
				LaterPosition: pos,
				LaterOp:       row.Op,
			},
		})
	}
	if len(hits) == 0 {
		return
	}
	if a.flashPending == nil {
		a.flashPending = map[changeRef][]pendingConflict{}
	}
	a.flashPending[ref] = hits
}

func (a *Planner) recordConflictUncertainty(ev model.NormalizedEvent, rowIdx int, row *model.FlashRow, problem string, txn uint64, xaID int64) {
	ref := makeChangeRef(ev, rowIdx, row)
	if _, exists := a.flashUnchecked[ref]; exists {
		return
	}
	if a.flashUnchecked == nil {
		a.flashUnchecked = map[changeRef]conflictUncertainty{}
	}
	op := ev.Operation
	schema, table := ev.Schema, ev.Table
	if row != nil {
		if row.Op != "" {
			op = row.Op
		}
		if row.Schema != "" {
			schema = row.Schema
		}
		if row.Table != "" {
			table = row.Table
		}
	}
	a.flashPendingSeq++
	a.flashUnchecked[ref] = conflictUncertainty{
		seq:     a.flashPendingSeq,
		txn:     txn,
		table:   flashTable(schema, table),
		tk:      lowerTableKey(schema, table),
		op:      op,
		pos:     fmt.Sprintf("%s:%d", filepath.Base(ev.BinlogPath), ev.PositionStart),
		problem: problem,
		xaID:    xaID,
	}
}

func hasCompletePK(row *model.FlashRow, image []string) bool {
	if image == nil || row.NoPK || len(row.PK) == 0 {
		return false
	}
	for _, idx := range row.PK {
		if idx < 0 || idx >= len(image) || image[idx] == "" {
			return false
		}
	}
	return true
}

func partialRowKeyImages(row *model.FlashRow) ([][]string, bool) {
	if row.ProblemKind != model.FlashProblemImage || row.NoPK || len(row.PK) == 0 {
		return nil, false
	}
	switch row.Op {
	case "DELETE":
		if hasCompletePK(row, row.Before) {
			return [][]string{row.Before}, true
		}
	case "INSERT":
		if hasCompletePK(row, row.After) {
			return [][]string{row.After}, true
		}
	case "UPDATE":
		if hasCompletePK(row, row.Before) && hasCompletePK(row, row.After) {
			return [][]string{row.Before, row.After}, true
		}
	}
	return nil, false
}

// checkFlashConflict runs on every row event before any filter. A selected
// key touched by a later unselected change is a conflict; a later incomplete
// or uncapturable event on a selected table checks available PK cells or
// records conflict uncertainty instead of silently declaring no conflict.
func (a *Planner) checkFlashConflict(ev model.NormalizedEvent) {
	if ev.EventType != "ROWS" || (len(a.flashKeys) == 0 && len(a.flashSelectedTables) == 0) {
		return
	}
	tk := lowerTableKey(ev.Schema, ev.Table)
	if !a.isTableSelected(tk) {
		return
	}
	xaID := a.xaBranchForTxn(a.conflictTxn)
	if xaID == 0 && a.xa != nil && a.xa.pendingStartID != 0 {
		xaID = a.xa.pendingStartID
	}
	var txn uint64
	if a.conflictTxn != "" {
		txn = txnHash(a.conflictTxn)
	}
	if len(ev.FlashRows) == 0 {
		a.recordConflictUncertainty(ev, -1, nil, model.FlashProblemCapture, txn, xaID)
		return
	}
	for i := range ev.FlashRows {
		row := &ev.FlashRows[i]
		if row.ProblemKind != "" {
			if imgs, ok := partialRowKeyImages(row); ok {
				a.recordRowConflicts(ev, i, row, imgs, txn, a.conflictGTID, xaID)
			} else {
				a.recordConflictUncertainty(ev, i, row, row.ProblemKind, txn, xaID)
			}
			continue
		}
		a.recordRowConflicts(ev, i, row, [][]string{row.Before, row.After}, txn, a.conflictGTID, xaID)
	}
}

// discardXAConflicts removes conflict candidates and selected-key claims that
// belonged exclusively to a rolled-back source XA branch.
func (a *Planner) discardXAConflicts(xaID int64, txnKeys []string) {
	if xaID == 0 {
		return
	}
	xaTxns := map[uint64]bool{}
	for _, k := range txnKeys {
		if k != "" {
			xaTxns[txnHash(k)] = true
		}
	}
	droppedKeys := map[uint64]struct{}{}
	if keys := a.flashXAKeys[xaID]; len(keys) > 0 {
		delete(a.flashXAKeys, xaID)
		for k := range keys {
			if a.flashKeys[k]&keyOwnerNonXA != 0 || a.anyXAOwnsKey(k) {
				continue
			}
			delete(a.flashKeys, k)
			droppedKeys[k] = struct{}{}
		}
	}
	droppedTables := map[tableKey]struct{}{}
	if tbls := a.flashXATables[xaID]; len(tbls) > 0 {
		delete(a.flashXATables, xaID)
		for tk := range tbls {
			if a.flashSelectedTables[tk]&keyOwnerNonXA != 0 || a.anyXAOwnsTable(tk) {
				continue
			}
			delete(a.flashSelectedTables, tk)
			droppedTables[tk] = struct{}{}
		}
	}
	for ref, items := range a.flashPending {
		kept := items[:0]
		for _, p := range items {
			if p.xaID == xaID || xaTxns[p.txn] {
				continue
			}
			if _, gone := droppedKeys[p.key]; gone {
				continue
			}
			kept = append(kept, p)
		}
		if len(kept) == 0 {
			delete(a.flashPending, ref)
		} else {
			a.flashPending[ref] = kept
		}
	}
	for ref, u := range a.flashUnchecked {
		if u.xaID == xaID || xaTxns[u.txn] {
			delete(a.flashUnchecked, ref)
			continue
		}
		if _, gone := droppedTables[u.tk]; gone {
			delete(a.flashUnchecked, ref)
		}
	}
}

func (a *Planner) anyXAOwnsKey(k uint64) bool {
	for _, set := range a.flashXAKeys {
		if _, ok := set[k]; ok {
			return true
		}
	}
	return false
}

func (a *Planner) anyXAOwnsTable(tk tableKey) bool {
	for _, set := range a.flashXATables {
		if _, ok := set[tk]; ok {
			return true
		}
	}
	return false
}

// settleConflicts turns the candidates left after the run into the
// conflict count and the first listed conflicts, in binlog order.
func (a *Planner) settleConflicts() {
	if a.flashConflictsSettled {
		return
	}
	a.flashConflictsSettled = true
	var all []pendingConflict
	for _, items := range a.flashPending {
		all = append(all, items...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].seq < all[j].seq })
	seen := map[conflictRef]struct{}{}
	left := make([]pendingConflict, 0, len(all))
	for _, p := range all {
		cr := conflictRef{txn: p.txn, key: p.key}
		if p.txn == 0 {
			cr.pos = p.detail.LaterPosition
		}
		if _, dup := seen[cr]; dup {
			continue
		}
		seen[cr] = struct{}{}
		left = append(left, p)
	}
	a.flashConflicts = len(left)
	a.flashConflictList = nil
	limit := a.conflictLimit()
	for i := 0; i < len(left) && (limit < 0 || i < limit); i++ {
		a.flashConflictList = append(a.flashConflictList, left[i].detail)
	}
}

func (a *Planner) conflictError() error {
	a.settleConflicts()
	if a.postImageGuard() {
		return nil
	}
	if a.flashConflicts > 0 {
		return &FlashbackConflictError{Count: a.flashConflicts, Listed: append([]FlashbackConflict(nil), a.flashConflictList...)}
	}
	if len(a.flashUnchecked) > 0 {
		var first conflictUncertainty
		have := false
		for _, u := range a.flashUnchecked {
			if !have || u.seq < first.seq {
				first = u
				have = true
			}
		}
		return refuse("conflict_check", first.table, fmt.Errorf("flashback refused: cannot verify later %s on %s at %s for conflicts (%s); rerun with --conflict guard", first.op, first.table, first.pos, first.problem))
	}
	return nil
}

// FlashbackPlanVersion is the --plan schema version. It changes only when a
// field changes meaning or type; added fields keep it.
// 2: warnings are {code, message} objects; refusal names why the script is refused (#270, #282).
const FlashbackPlanVersion = 2

// FlashbackPlan is the --plan output: what the script would undo, and why it
// would be refused.
type FlashbackPlan struct {
	PlanVersion int `json:"plan_version"`
	// Experimental is always true. Adding the key does not bump plan_version
	// (ADR 0010). ADR 0020.
	Experimental      bool                     `json:"experimental"`
	Transactions      int                      `json:"transactions"`
	Rows              int                      `json:"rows"`
	Tables            []FlashbackPlanTable     `json:"tables"`
	ConflictPolicy    string                   `json:"conflict_policy"`
	Conflicts         FlashbackPlanCounts      `json:"conflicts"`
	GuardedStatements int                      `json:"guarded_statements"`
	WouldRefuse       bool                     `json:"would_refuse"`
	Refusal           *FlashbackPlanRefusal    `json:"refusal"`
	Warnings          []model.FlashbackWarning `json:"warnings"`
}

// FlashbackPlanRefusal is why the real run would print no script. Kind is
// the exit kind: "conflict" (exit 7) or "refused" (exit 6). After a
// "refused", the counts are zero: the rows were not read to the end.
type FlashbackPlanRefusal struct {
	Kind    string `json:"kind"`
	Message string `json:"message"`
	Reason  string `json:"reason,omitempty"`
	Table   string `json:"table,omitempty"`
}

// FlashbackPlanTable counts the logged operations an undo reverses, per table.
type FlashbackPlanTable struct {
	Table  string `json:"table"`
	Insert int    `json:"insert"`
	Update int    `json:"update"`
	Delete int    `json:"delete"`
}

// FlashbackPlanCounts lists conflicts, bounded by --conflict-limit.
type FlashbackPlanCounts struct {
	Count   int                 `json:"count"`
	Listed  []FlashbackConflict `json:"listed"`
	Omitted int                 `json:"omitted"`
}

// SQLContextOffPlan is the --plan body when --sql-context off refuses before
// any row is read. Counts stay zero. The message is the refusal text.
func SQLContextOffPlan(policy, message string) FlashbackPlan {
	if policy == "" {
		policy = FlashbackConflictRefuse
	}
	return FlashbackPlan{
		PlanVersion:    FlashbackPlanVersion,
		Experimental:   true,
		ConflictPolicy: policy,
		Tables:         []FlashbackPlanTable{},
		Conflicts:      FlashbackPlanCounts{Listed: []FlashbackConflict{}},
		Warnings:       []model.FlashbackWarning{},
		WouldRefuse:    true,
		Refusal: &FlashbackPlanRefusal{
			Kind:    "refused",
			Message: message,
			Reason:  "sql_context_off",
		},
	}
}

// WriteFlashbackPlan writes the JSON plan instead of SQL. It returns the
// error a real run would return after writing the plan, so the exit code
// matches. A refusal (exit 6) or a conflict (exit 7) still writes a plan,
// with would_refuse and refusal set; any other failure writes none.
func (a *Planner) WritePlan(w io.Writer) error {
	plan, err := a.flashbackPlan()
	if err != nil {
		var resource *ResourceError
		if errors.As(err, &resource) {
			return err
		}
		kind := clierr.KindRefused
		var conflict *FlashbackConflictError
		if errors.As(err, &conflict) {
			kind = clierr.KindConflict
		} else if typed, _ := clierr.Of(err); typed != clierr.KindError {
			return err
		}
		plan.WouldRefuse = true
		plan.Refusal = &FlashbackPlanRefusal{Kind: string(kind), Message: err.Error()}
		if reason, table, ok := RefusalDetails(err); ok {
			plan.Refusal.Reason = reason
			if table != "" && table != "selected range" {
				plan.Refusal.Table = table
			}
		}
	}
	body, jerr := json.MarshalIndent(plan, "", "  ")
	if jerr != nil {
		return jerr
	}
	if _, werr := w.Write(append(body, '\n')); werr != nil {
		return werr
	}
	return err
}

// flashbackPlan counts what the script would undo. The error is the one the
// real run would return; the plan holds what was known when it stopped.
func (a *Planner) flashbackPlan() (plan FlashbackPlan, err error) {
	plan = FlashbackPlan{
		PlanVersion:    FlashbackPlanVersion,
		Experimental:   true,
		ConflictPolicy: a.conflictPolicy(),
		Tables:         []FlashbackPlanTable{},
		Conflicts:      FlashbackPlanCounts{Listed: []FlashbackConflict{}},
	}
	defer func() {
		plan.Warnings = append([]model.FlashbackWarning{}, a.WarningList()...)
	}()
	if _, err = a.prepareChecks(); err != nil {
		return plan, err
	}
	tables := map[string]*FlashbackPlanTable{}
	guard := a.postImageGuard()
	lastID := int64(-1)
	err = a.eachFlashGroup(false, func(g *flashGroup) error {
		if g.id != lastID {
			lastID = g.id
			plan.Transactions++
		}
		for i := range g.rows {
			row := &g.rows[i]
			plan.Rows++
			name := flashTable(row.Schema, row.Table)
			t := tables[name]
			if t == nil {
				t = &FlashbackPlanTable{Table: name}
				tables[name] = t
			}
			switch row.Op {
			case "INSERT":
				t.Insert++
			case "UPDATE":
				t.Update++
			default:
				t.Delete++
			}
			if guard && postImageGuarded(row) {
				plan.GuardedStatements++
			}
		}
		return nil
	})
	if err != nil {
		return plan, err
	}
	for _, t := range tables {
		plan.Tables = append(plan.Tables, *t)
	}
	sort.Slice(plan.Tables, func(i, j int) bool { return plan.Tables[i].Table < plan.Tables[j].Table })
	a.settleConflicts()
	plan.Conflicts = FlashbackPlanCounts{Count: a.flashConflicts, Listed: append([]FlashbackConflict{}, a.flashConflictList...)}
	plan.Conflicts.Omitted = plan.Conflicts.Count - len(plan.Conflicts.Listed)
	return plan, a.conflictError()
}

// postImageGuarded reports whether --conflict guard changes this row's undo.
// Every undo is guarded, including a no-PK INSERT, which matches the inserted
// image before inserting.
func postImageGuarded(_ *model.FlashRow) bool {
	return true
}

// FlashbackPlanMode reports whether --plan replaces the SQL with the JSON plan.
func (a *Planner) PlanMode() bool { return a != nil && a.opts.Plan }
