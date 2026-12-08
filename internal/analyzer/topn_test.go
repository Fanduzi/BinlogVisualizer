package analyzer

import (
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"binlogviz/internal/model"
)

// referenceInsert is the v0.23.34 insertion: linear scan and shift. It is
// the semantic oracle for topN: a new item goes after existing equal items,
// and at capacity the last item is dropped.
func referenceInsert(current []txnRank, txn txnRank, limit int, better func(left, right txnRank) bool) []txnRank {
	if limit == 0 {
		limit = len(current) + 1
	}
	insertAt := len(current)
	for index := range current {
		if better(txn, current[index]) {
			insertAt = index
			break
		}
	}
	if insertAt == len(current) {
		if len(current) < limit {
			return append(current, txn)
		}
		return current
	}
	if len(current) < limit {
		current = append(current, txnRank{})
	}
	copy(current[insertAt+1:], current[insertAt:])
	current[insertAt] = txn
	if len(current) > limit {
		current = current[:limit]
	}
	return current
}

func TestTopNMatchesReferenceOrder(t *testing.T) {
	rng := rand.New(rand.NewSource(252))
	for _, limit := range []int{0, 1, 3, 5, 100} {
		var want []txnRank
		got := newTopN(limit, transactionRowsBetter)
		for i := 1; i <= 3000; i++ {
			// Few distinct row counts, so ties exercise both forms of the key.
			seq := uint64(i)
			txn := txnRank{txn: model.Transaction{TxnKey: txnKey(seq), TotalRows: rng.Intn(20)}, seq: seq}
			want = referenceInsert(want, txn, limit, func(left, right txnRank) bool {
				if left.txn.TotalRows != right.txn.TotalRows {
					return left.txn.TotalRows > right.txn.TotalRows
				}
				return naturalTxnKeyLess(left.txn.TxnKey, right.txn.TxnKey)
			})
			accepted := slices.ContainsFunc(want, func(item txnRank) bool { return item.seq == seq })
			if got.accepts(txn) != accepted {
				t.Fatalf("limit %d: acceptance differs for %s", limit, txn.txn.TxnKey)
			}
			got.add(txn)
		}
		if !reflect.DeepEqual(got.sorted(), want) {
			t.Fatalf("limit %d: order differs from v0.23.34", limit)
		}
	}
}

func TestTopNBoundedAddsDoNotAllocate(t *testing.T) {
	top := newTopN(32, transactionRowsBetter)
	allocs := testing.AllocsPerRun(20, func() {
		top.items = top.items[:0]
		for i := range 64 {
			top.add(txnRank{txn: model.Transaction{TotalRows: i}})
		}
	})
	if allocs != 0 {
		t.Fatalf("filling and updating a bounded heap allocated %v times", allocs)
	}
}

// Unlimited rankings must not use quadratic insertion.
func TestTopNUnlimitedIsNotQuadratic(t *testing.T) {
	compares := 0
	better := func(l, r txnRank) bool { compares++; return l.txn.TotalRows > r.txn.TotalRows }
	const n = 20000
	top := newTopN(0, better)
	for i := 0; i < n; i++ {
		top.add(txnRank{txn: model.Transaction{TotalRows: i % 97}})
	}
	if len(top.sorted()) != n {
		t.Fatal("unlimited keeps every transaction")
	}
	// n log2 n is about 286k; quadratic insertion is about 200M.
	if compares > 2_000_000 {
		t.Fatalf("%d comparisons for %d transactions", compares, n)
	}
}
