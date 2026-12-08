// Package analyzer keeps the best N items of a stream in rank order.
package analyzer

import (
	"sort"
	"strconv"
	"strings"
	"time"

	"binlogviz/internal/model"
)

type ranked[T any] struct {
	v   T
	seq int64
}

// topN is a bounded max-heap on rank (root = worst kept item) or, with no
// limit, an append-only list. sorted() sorts once and caches until the next add.
type topN[T any] struct {
	limit  int
	better func(left, right T) bool
	items  []ranked[T]
	seq    int64
	cache  []T
	fresh  bool
}

func newTopN[T any](limit int, better func(left, right T) bool) *topN[T] {
	t := &topN[T]{limit: limit, better: better}
	if limit > 0 {
		t.items = make([]ranked[T], 0, min(limit, 32))
	}
	return t
}

// before is the total rank order: better first, then earlier arrival.
func (t *topN[T]) before(a, b ranked[T]) bool {
	if t.better(a.v, b.v) {
		return true
	}
	if t.better(b.v, a.v) {
		return false
	}
	return a.seq < b.seq
}

// full reports whether the list holds every slot it can keep.
func (t *topN[T]) full() bool { return t.limit > 0 && len(t.items) >= t.limit }

// accepts reports whether v would enter the heap, without mutating it. A list
// that was never created keeps everything: its first add creates it.
func (t *topN[T]) accepts(v T) bool {
	if t == nil {
		return true
	}
	return t.limit <= 0 || len(t.items) < t.limit || t.better(v, t.items[0].v)
}

func (t *topN[T]) add(v T) {
	if t == nil {
		return
	}
	item := ranked[T]{v: v, seq: t.seq}
	t.seq++
	t.fresh = false
	switch {
	case t.limit <= 0:
		t.items = append(t.items, item)
	case len(t.items) < t.limit:
		t.items = append(t.items, item)
		t.siftUp(len(t.items) - 1)
	case t.before(item, t.items[0]):
		t.items[0] = item
		t.siftDown(0)
	}
}

// sorted returns the kept items, best first. The slice is shared until the
// next add; callers copy before changing it.
func (t *topN[T]) sorted() []T {
	if t == nil || len(t.items) == 0 {
		return nil
	}
	if t.fresh {
		return t.cache
	}
	order := append([]ranked[T](nil), t.items...)
	sort.Slice(order, func(i, j int) bool { return t.before(order[i], order[j]) })
	out := make([]T, len(order))
	for i := range order {
		out[i] = order[i].v
	}
	t.cache, t.fresh = out, true
	return out
}

func (t *topN[T]) siftUp(i int) {
	item := t.items[i]
	for i > 0 {
		parent := (i - 1) / 2
		if !t.before(t.items[parent], item) {
			break
		}
		t.items[i] = t.items[parent]
		i = parent
	}
	t.items[i] = item
}

func (t *topN[T]) siftDown(i int) {
	item := t.items[i]
	for i < len(t.items)/2 {
		child := 2*i + 1
		if right := child + 1; right < len(t.items) && t.before(t.items[child], t.items[right]) {
			child = right
		}
		if !t.before(item, t.items[child]) {
			break
		}
		t.items[i] = t.items[child]
		i = child
	}
	t.items[i] = item
}

// txnRank uses the sequence for tie-breaking before a key has been formatted.
type txnRank struct {
	txn model.Transaction
	seq uint64
}

// addRanked adds txn to a ranked list, creating it with limit and better on
// first use. Each add is O(log limit), or O(1) when unlimited.
func addRanked(list **topN[txnRank], limit int, better func(left, right txnRank) bool, txn txnRank) {
	if *list == nil {
		*list = newTopN(limit, better)
	}
	(*list).add(txn)
}

// rankedTransactions returns a ranked list's transactions, best first.
func rankedTransactions(list *topN[txnRank]) []model.Transaction {
	items := list.sorted()
	if len(items) == 0 {
		return nil
	}
	out := make([]model.Transaction, len(items))
	for i, item := range items {
		out[i] = item.txn
	}
	return out
}

func transactionRowsBetter(left, right txnRank) bool {
	if left.txn.TotalRows != right.txn.TotalRows {
		return left.txn.TotalRows > right.txn.TotalRows
	}
	if left.txn.BinlogBytes != right.txn.BinlogBytes {
		return left.txn.BinlogBytes > right.txn.BinlogBytes
	}
	return transactionSeqBetter(left, right)
}

func transactionBytesBetter(left, right txnRank) bool {
	if left.txn.BinlogBytes != right.txn.BinlogBytes {
		return left.txn.BinlogBytes > right.txn.BinlogBytes
	}
	if left.txn.TotalRows != right.txn.TotalRows {
		return left.txn.TotalRows > right.txn.TotalRows
	}
	return transactionSeqBetter(left, right)
}

func transactionDurationBetter(left, right txnRank) bool {
	if left.txn.Duration != right.txn.Duration {
		return left.txn.Duration > right.txn.Duration
	}
	if left.txn.TotalRows != right.txn.TotalRows {
		return left.txn.TotalRows > right.txn.TotalRows
	}
	return transactionSeqBetter(left, right)
}

func transactionWidthBetter(left, right txnRank) bool {
	if len(left.txn.Tables) != len(right.txn.Tables) {
		return len(left.txn.Tables) > len(right.txn.Tables)
	}
	if left.txn.TotalRows != right.txn.TotalRows {
		return left.txn.TotalRows > right.txn.TotalRows
	}
	return transactionSeqBetter(left, right)
}

// transactionSeqBetter orders by binlog position, the natural key order.
func transactionSeqBetter(left, right txnRank) bool {
	if left.seq != 0 && right.seq != 0 {
		return left.seq < right.seq
	}
	return naturalTxnKeyLess(left.txn.TxnKey, right.txn.TxnKey)
}

func naturalTxnKeyLess(left, right string) bool {
	const prefix = "txn-"
	if strings.HasPrefix(left, prefix) && strings.HasPrefix(right, prefix) {
		leftNumber, leftErr := strconv.ParseUint(left[len(prefix):], 10, 64)
		rightNumber, rightErr := strconv.ParseUint(right[len(prefix):], 10, 64)
		if leftErr == nil && rightErr == nil && leftNumber != rightNumber {
			return leftNumber < rightNumber
		}
	}
	return left < right
}

// topNFloors holds the worst kept value of each fixed-size ranking: its
// comparator's primary value and the tie-break value behind it.
type topNFloors struct {
	rows   topNFloor
	bytes  topNFloor
	dur    topNFloor
	widest topNFloor
}

type topNFloor struct {
	primary int64
	tie     int64
	set     bool
}

// rejects reports whether a candidate at (primary, tie) loses to this floor.
// A tie on both falls back to arrival order, which a later candidate never wins.
func (f topNFloor) rejects(primary, tie int64) bool {
	return f.set && (primary < f.primary || (primary == f.primary && tie <= f.tie))
}

// rejectsValues checks the primary and secondary values of each ranking.
func (f topNFloors) rejectsValues(rows, width int, bytes int64, dur time.Duration) bool {
	return f.rows.rejects(int64(rows), bytes) && f.bytes.rejects(bytes, int64(rows)) &&
		f.dur.rejects(int64(dur), int64(rows)) && f.widest.rejects(int64(width), int64(rows))
}

// rankFloors runs after a ranked candidate fills or changes the heaps. The two
// row rankings share the looser floor because a candidate must miss both.
func (a *ReportAggregator) rankFloors() topNFloors {
	top, largest := a.topTransactions, a.largest
	longest, widest, bytes := a.longest, a.widest, a.largestBytes
	if !top.full() || !largest.full() || !longest.full() || !widest.full() || !bytes.full() {
		return topNFloors{}
	}
	rows := largest.items[0].v
	if transactionRowsBetter(rows, top.items[0].v) {
		rows = top.items[0].v
	}
	byBytes, byDuration, byWidth := bytes.items[0].v.txn, longest.items[0].v.txn, widest.items[0].v.txn
	return topNFloors{
		rows:   rankFloor(rows),
		bytes:  topNFloor{byBytes.BinlogBytes, int64(byBytes.TotalRows), true},
		dur:    topNFloor{int64(byDuration.Duration), int64(byDuration.TotalRows), true},
		widest: topNFloor{int64(len(byWidth.Tables)), int64(byWidth.TotalRows), true},
	}
}

func rankFloor(rank txnRank) topNFloor {
	return topNFloor{primary: int64(rank.txn.TotalRows), tie: rank.txn.BinlogBytes, set: true}
}
