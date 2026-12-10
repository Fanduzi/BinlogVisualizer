package analyzer

import (
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"time"

	"binlogviz/internal/model"
)

// TestMatchedGTIDSetDropExactCountsConflictedDomain: a domain
// already in conflict when the per-server form is dropped reports its
// per-server count taken before the ranges are freed (1-7-1, 1-8-1: 2), not
// one derived from shared, which holds sequence 1 once.
func TestMatchedGTIDSetDropExactCountsConflictedDomain(t *testing.T) {
	withLimit(t, 4)
	all, matched := alternating(5)
	all = append([]string{"1-7-1", "1-8-1"}, all...)
	matched["1-7-1"], matched["1-8-1"] = true, true
	limit := limitOf(t, func() error { _, err := matchedSetFrom(t, all, matched); return err }())
	// domain 0 renders shared (1..3 on 7 and 8: 2), domain 1 needs 2.
	if limit.Intervals != 4 || !limit.Dropped {
		t.Fatalf("got %+v, want 4 dropped", limit)
	}
}

// TestMatchedGTIDSetDropSharedCountsFormlessDomain: when the shared form is
// dropped after the per-server one, the count
// is taken before the shared ranges are freed, not 0. 1..10 alternating
// needs 10 per server but 2 shared (1..10 on 7 and 8), and no sequence
// number repeats, so the count is 2 and the message says the form was
// dropped, not that a sequence number repeats.
func TestMatchedGTIDSetDropSharedCountsFormlessDomain(t *testing.T) {
	withLimit(t, 4)
	all, matched := alternating(10)
	for _, seq := range []int{12, 14, 16, 18} { // unmatched: the seen ranges pass 4
		all = append(all, fmt.Sprintf("0-7-%d", seq))
	}
	err := func() error { _, err := matchedSetFrom(t, all, matched); return err }()
	limit := limitOf(t, err)
	if limit.Intervals != 2 || !limit.Dropped || limit.Reason != MatchedGTIDLimitFormDropped {
		t.Fatalf("got %+v, want 2 form_dropped", limit)
	}
	if msg := err.Error(); strings.Contains(msg, "repeat") || !strings.Contains(msg, "at least 2 separate GTID intervals, within the limit of 4, but the form that holds them was dropped") {
		t.Fatalf("message: %v", msg)
	}
}

// TestMatchedGTIDSetTiePrefersPerServer: when both forms
// need the same number of entries, the per-server one is rendered, because
// it names only identities that were read.
func TestMatchedGTIDSetTiePrefersPerServer(t *testing.T) {
	all := []string{"0-7-1", "0-8-2"}
	set, err := matchedSetFrom(t, all, map[string]bool{"0-7-1": true, "0-8-2": true})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := set.strings(), []string{"0-7-1", "0-8-2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// TestMatchedGTIDSetSeenRangesAreBounded: the repeat
// check holds at most MatchedGTIDIntervalLimit ranges of sequence numbers
// read; past that it is freed with the shared form, whether an unmatched or
// a matched transaction passes it, and domains then use the per-server form.
func TestMatchedGTIDSetSeenRangesAreBounded(t *testing.T) {
	withLimit(t, 4)
	for _, last := range []bool{false, true} {
		set := newMatchedGTIDSet()
		for _, seq := range []int{1, 3, 5, 7} {
			if err := set.read(fmt.Sprintf("0-7-%d", seq), false); err != nil {
				t.Fatal(err)
			}
		}
		if set.sharedOff || set.seenTotal != 4 {
			t.Fatalf("at the limit: sharedOff=%v seen=%d", set.sharedOff, set.seenTotal)
		}
		if err := set.read("0-7-9", last); err != nil {
			t.Fatal(err)
		}
		if !set.sharedOff || set.seenTotal != 0 || set.maria[0].seen.n != 0 || set.maria[0].shared.n != 0 {
			t.Fatalf("matched=%v past the limit: sharedOff=%v seen=%d/%d shared=%d", last, set.sharedOff, set.seenTotal, set.maria[0].seen.n, set.maria[0].shared.n)
		}
		// Alternating writers then need one range per transaction.
		var err error
		for seq := 10; seq <= 14 && err == nil; seq++ {
			err = set.read(fmt.Sprintf("1-%d-%d", 7+seq%2, seq), true)
		}
		if limit := limitOf(t, err); !limit.Dropped {
			t.Fatalf("matched=%v: %+v", last, limit)
		}
	}
}

// TestMatchedGTIDSetDropExactRecosts: dropping the
// per-server form recounts every domain, so a domain that rendered
// per-server and now renders shared (3 servers x 3 ranges) is counted, and
// the set fails instead of rendering 11 entries over a limit of 10. The
// count is what the transactions need: 3 per server for domain
// 1 and 2 shared for domain 0, 5, within the limit, with the per-server form
// dropped.
func TestMatchedGTIDSetDropExactRecosts(t *testing.T) {
	withLimit(t, 10)
	all, matched := alternating(8)
	all = append([]string{"1-7-1", "1-8-3", "1-9-5"}, all...)
	for _, id := range all[:3] {
		matched[id] = true
	}
	set, err := matchedSetFrom(t, all, matched)
	limit := limitOf(t, err)
	if limit.Intervals != 5 || limit.Reason != MatchedGTIDLimitFormDropped {
		t.Fatalf("got %+v (set %v), want 5 form_dropped", limit, set.strings())
	}
}

// TestMatchedGTIDSetSeenFirstThreeWriters covers three gappy writers at a
// lower limit: writers 7, 8, 9 in turn on sequence numbers 2, 4, 6, ...
// leave one range per transaction in every form; shared needs 3 entries per
// range. The matched transaction is stored, then the seen overflow drops
// the shared form, and the run stops on the per-server count, 11 (the
// stopping transaction included), not 33 (the shared cost).
func TestMatchedGTIDSetSeenFirstThreeWriters(t *testing.T) {
	withLimit(t, 10)
	var all []string
	matched := map[string]bool{}
	for i := 1; i <= 30; i++ {
		id := fmt.Sprintf("0-%d-%d", 7+(i-1)%3, 2*i)
		all = append(all, id)
		matched[id] = true
	}
	set, err := matchedSetFrom(t, all, matched)
	limit := limitOf(t, err)
	if limit.Intervals != 11 || limit.Reason != MatchedGTIDLimitPerServer || set.count != 11 {
		t.Fatalf("got %+v after %d matched, want 11 per_server after 11", limit, set.count)
	}
	if real := trueNeed(all[:11], matched); limit.Intervals != real {
		t.Fatalf("reported %d, real %d", limit.Intervals, real)
	}
	// shared renders 11 ranges x 3 writers = 33 > 11, so the message must
	// not claim it could need fewer.
	if limit.SharedSmaller {
		t.Fatalf("sharedSmaller true for 33 > 11: %+v", limit)
	}
	if msg := err.Error(); strings.Contains(msg, "repeat") || !strings.Contains(msg, "at least 11 separate GTID intervals kept per server; at most 10 can be tracked, and the shared form, which needs at least as many, was dropped") {
		t.Fatalf("message: %v", msg)
	}
}

// TestMatchedGTIDSetDropExactReportsPerServerCount checks gappy per-server
// counting: 7 then 8 write the odd sequence numbers, an
// unmatched 9 the even ones, so the seen ranges stay one range. Every
// matched transaction is its own range: 11 per server, 22 shared. When the
// per-server ranges pass the limit they are freed, the shared cost passes
// it too, and the error reports 11, derived from the shared ranges, not 22.
func TestMatchedGTIDSetDropExactReportsPerServerCount(t *testing.T) {
	withLimit(t, 10)
	var all []string
	matched := map[string]bool{}
	for k := 0; k < 20; k++ {
		writer := 7
		if k >= 10 {
			writer = 8
		}
		odd, even := fmt.Sprintf("0-%d-%d", writer, 2*k+1), fmt.Sprintf("0-9-%d", 2*k+2)
		all = append(all, odd, even)
		matched[odd] = true
	}
	set, err := matchedSetFrom(t, all, matched)
	limit := limitOf(t, err)
	if limit.Intervals != 11 || limit.Reason != MatchedGTIDLimitPlain || limit.Dropped || set.count != 11 {
		t.Fatalf("got %+v after %d matched, want 11 plain after 11", limit, set.count)
	}
	if real := trueNeed(all[:21], matched); limit.Intervals != real {
		t.Fatalf("reported %d, real %d", limit.Intervals, real)
	}
}

// TestMatchedGTIDSetRepeatBoundsAreExact pins the repeat count where the
// labels next to the repeated sequence number are known: a looser lower
// bound would still be safe, but less
// precise. Each case drops the per-server form on the alternating domain,
// then repeats a sequence number of the other one. The reported count
// equals the real need of the matched transactions read.
func TestMatchedGTIDSetRepeatBoundsAreExact(t *testing.T) {
	withLimit(t, 8)
	alt := func(domain int, skip string) ([]string, map[string]bool) {
		var all []string
		matched := map[string]bool{}
		for seq := 1; seq <= 12; seq++ {
			id := fmt.Sprintf("%d-%d-%d", domain, 7+seq%2, seq)
			all = append(all, id)
			matched[id] = id != skip
		}
		return all, matched
	}
	join := func(head []string, domain int, skip string, tail ...string) ([]string, map[string]bool) {
		all, matched := alt(domain, skip)
		for _, id := range head {
			matched[id] = true
		}
		for _, id := range tail {
			matched[id] = true
		}
		return append(append(append([]string{}, head...), all...), tail...), matched
	}
	run := []int{}
	for i := 1; i <= 10; i++ {
		run = append(run, i)
	}
	sevenRun := make([]string, 0, 11)
	for _, i := range run {
		sevenRun = append(sevenRun, fmt.Sprintf("0-7-%d", i))
	}
	sevenRun = append(sevenRun, "0-8-20")
	for _, tc := range []struct {
		name  string
		input func() ([]string, map[string]bool)
		want  int
	}{
		// 0-7-1..10 has no label change, so every label in it is known:
		// 0-8-5 is a range of its own (3 for domain 0, 4 shared for domain 1).
		{"no change in the range", func() ([]string, map[string]bool) { return join(sevenRun, 1, "1-8-3", "0-8-5") }, 7},
		// 10..14 is 7,7,8,8,7: the label of 10, the range start, is known
		// to be 7, so 0-8-11 cannot join it and joins 0-8-12 only.
		{"known range start", func() ([]string, map[string]bool) {
			return join([]string{"0-7-10", "0-7-11", "0-8-12", "0-8-13", "0-7-14"}, 1, "1-8-3", "0-8-11")
		}, 7},
		// 1-8-1 repeats 1, the start of 1-7-1's range: found there, it is a
		// range of its own (2 for domain 1, 4 shared for domain 0).
		{"repeat at the range start", func() ([]string, map[string]bool) { return join(nil, 0, "0-8-3", "1-7-1", "1-8-1") }, 6},
	} {
		all, matched := tc.input()
		limit := limitOf(t, func() error { _, err := matchedSetFrom(t, all, matched); return err }())
		if limit.Intervals != tc.want || limit.Reason != MatchedGTIDLimitRepeat {
			t.Fatalf("%s: got %+v, want %d repeat", tc.name, limit, tc.want)
		}
		if real := trueNeed(all, matched); limit.Intervals != real {
			t.Fatalf("%s: reported %d, real %d", tc.name, limit.Intervals, real)
		}
	}
}

// TestMatchedGTIDSetLimitErrorIsTruthful: for random MariaDB inputs, every
// limit error reports at most the real need of the matched transactions read
// up to the stop (a per-server count when the shared form was dropped
// earlier), a count over the limit for the plain message and within it for
// form_dropped, and the repeat message only when a sequence number repeated.
func TestMatchedGTIDSetLimitErrorIsTruthful(t *testing.T) {
	withLimit(t, 8)
	rng := rand.New(rand.NewSource(390))
	seen := map[MatchedGTIDLimitReason]int{}
	for round := 0; round < 3000; round++ {
		var all []string
		matched := map[string]bool{}
		servers, n := 1+rng.Intn(3), 5+rng.Intn(40)
		for i := 1; i <= n; i++ {
			domain, seq := rng.Intn(2), i*(1+round%2)
			if rng.Intn(15) == 0 {
				seq = 1 + rng.Intn(seq) // may repeat
			}
			id := fmt.Sprintf("%d-%d-%d", domain, 7+rng.Intn(servers), seq)
			if round%3 == 0 {
				id = fmt.Sprintf("%d-%d-%d", domain, 7+i%servers, seq)
			}
			all = append(all, id)
			if _, ok := matched[id]; !ok {
				matched[id] = rng.Intn(6) != 0
			}
		}
		set := newMatchedGTIDSet()
		var err error
		stop := 0
		for stop < len(all) && err == nil {
			err = set.read(all[stop], matched[all[stop]])
			stop++
		}
		if err == nil {
			continue
		}
		limit := limitOf(t, err)
		seen[limit.Reason]++
		prefix := all[:stop]
		repeats := map[string]bool{}
		repeated := false
		for _, id := range prefix {
			d, _, q, _ := mariaIdentity(id)
			key := fmt.Sprint(d, "-", q)
			repeated = repeated || repeats[key]
			repeats[key] = true
		}
		real := trueNeed(prefix, matched)
		bad := ""
		switch limit.Reason {
		case MatchedGTIDLimitPlain:
			if limit.Intervals <= limit.Limit || limit.Intervals > real {
				bad = "plain"
			}
		case MatchedGTIDLimitFormDropped:
			if limit.Intervals > limit.Limit || limit.Intervals > real {
				bad = "form_dropped"
			}
		case MatchedGTIDLimitRepeat:
			if !repeated || limit.Intervals > real {
				bad = "repeat"
			}
		case MatchedGTIDLimitPerServer:
			if limit.Intervals <= limit.Limit {
				bad = "per_server"
			}
		}
		if bad != "" || limit.Dropped != (limit.Reason != MatchedGTIDLimitPlain) {
			t.Fatalf("round %d: %s: %+v, real %d; input %v matched %v", round, bad, limit, real, prefix, matched)
		}
	}
	for _, reason := range []MatchedGTIDLimitReason{MatchedGTIDLimitPlain, MatchedGTIDLimitFormDropped, MatchedGTIDLimitRepeat, MatchedGTIDLimitPerServer} {
		if seen[reason] < 20 {
			t.Fatalf("only %d rounds stopped with %q: %v", seen[reason], reason, seen)
		}
	}
}

// trueNeed is the reference count: per domain, the per-server ranges when a sequence number repeats among all identities read, else min(per-server, shared ranges x servers).
func trueNeed(all []string, matched map[string]bool) int {
	type dom struct {
		seen    map[uint64]int
		per     map[uint64]map[uint64]bool
		shared  map[uint64]bool
		repeats bool
	}
	doms := map[uint64]*dom{}
	for _, id := range all {
		d, s, q, _ := mariaIdentity(id)
		x := doms[d]
		if x == nil {
			x = &dom{seen: map[uint64]int{}, per: map[uint64]map[uint64]bool{}, shared: map[uint64]bool{}}
			doms[d] = x
		}
		x.seen[q]++
		if x.seen[q] > 1 {
			x.repeats = true
		}
		if !matched[id] {
			continue
		}
		if x.per[s] == nil {
			x.per[s] = map[uint64]bool{}
		}
		x.per[s][q] = true
		x.shared[q] = true
	}
	none := func(uint64) string { return "" }
	span := func(a, b uint64) string { return "" }
	total := 0
	for _, x := range doms {
		if len(x.per) == 0 {
			continue
		}
		per := 0
		for _, seqs := range x.per {
			per += len(refRanges(seqs, none, span))
		}
		shared := len(refRanges(x.shared, none, span)) * len(x.per)
		if x.repeats || per <= shared {
			total += per
		} else {
			total += shared
		}
	}
	return total
}

// TestMatchedGTIDSetMariaDBPositionWindow:
// with a position window, a MariaDB transaction that matches the selector
// but has no event inside the window is read for the repeat check only; it
// is not added to matched_gtid_set or counted.
func TestMatchedGTIDSetMariaDBPositionWindow(t *testing.T) {
	base := time.Date(2026, 10, 21, 9, 0, 0, 0, time.UTC)
	var events []model.NormalizedEvent
	pos := int64(4)
	add := func(ev model.NormalizedEvent) {
		ev.Timestamp, ev.ServerFlavor, ev.BinlogPath = base, "mariadb", "mariadb-bin.000001"
		ev.PositionStart, ev.PositionEnd = pos, pos+20
		events = append(events, ev)
		pos += 20
	}
	for seq := 1; seq <= 6; seq++ {
		add(model.NormalizedEvent{EventType: "GTID", GTID: fmt.Sprintf("0-%d-%d", 7+seq/4, seq)})
		add(model.NormalizedEvent{EventType: "BEGIN"})
		add(model.NormalizedEvent{EventType: "ROWS", Schema: "shop", Table: "orders", Operation: "INSERT", RowCount: 1})
		add(model.NormalizedEvent{EventType: "XID"})
	}
	selector, err := ParseGTIDSelector(nil, []string{"99-99-99"})
	if err != nil {
		t.Fatal(err)
	}
	// Each transaction is 80 bytes from 4: 1-3 end at 244, 4-6 after it.
	stop, start := int64(244), int64(244)
	for _, tc := range []struct {
		name        string
		start, stop *int64
		want        []string
	}{
		{"stop position", nil, &stop, []string{"0-7-1..3"}},
		{"start position", &start, nil, []string{"0-8-4..6"}},
	} {
		opts := DefaultOptions()
		opts.GTIDSelector = selector
		opts.StartPosition, opts.StopPosition = tc.start, tc.stop
		result, err := New(opts).Analyze(events)
		if err != nil {
			t.Fatal(err)
		}
		sel := result.Selection
		if sel == nil || !reflect.DeepEqual(sel.MatchedGTIDSet, tc.want) || sel.MatchedTransactions == nil || *sel.MatchedTransactions != 3 {
			t.Fatalf("%s: selection %+v", tc.name, sel)
		}
	}
}

// gappyKept is writers 7, 8, ... round-robin with sequence 2i, every
// transaction kept. i=100001 is 0-9-200002 for three writers and
// 0-8-200002 for two.
func gappyKept(n, writers int) ([]string, map[string]bool) {
	all := make([]string, 0, n)
	matched := make(map[string]bool, n)
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("0-%d-%d", 7+(i%writers), 2*i)
		all = append(all, id)
		matched[id] = true
	}
	return all, matched
}

// TestMatchedGTIDSetGappyWritersReportPerServer verifies gappy writers at
// the real limit. 100,001 kept transactions, sequence 2i, stop at 0-9-200002
// (three writers) or 0-8-200002 (two). The shared cost is 300003 or 200002.
// The reported count is 100001, and nothing repeated.
func TestMatchedGTIDSetGappyWritersReportPerServer(t *testing.T) {
	for _, writers := range []int{2, 3} {
		all, matched := gappyKept(100_001, writers)
		set, err := matchedSetFrom(t, all, matched)
		limit := limitOf(t, err)
		if limit.Intervals != 100_001 || limit.Reason == MatchedGTIDLimitRepeat || set.count != 100_001 {
			t.Fatalf("%d writers: got %+v after %d, want 100001", writers, limit, set.count)
		}
		if strings.Contains(limit.Error(), "sequence number repeats") || !strings.Contains(limit.Error(), "at least 100001 separate GTID intervals kept per server") {
			t.Fatalf("%d writers message: %v", writers, limit)
		}
	}
}

// TestMatchedGTIDSetSeenOverflowCountsStoppingInterval: the per-server form
// is already gone, then one new matched sequence (not a repeat) pushes the
// seen list over the limit. The count includes that sequence. Returning from
// the seen check before the transaction is stored reports the smaller number.
func TestMatchedGTIDSetSeenOverflowCountsStoppingInterval(t *testing.T) {
	withLimit(t, 4)
	all, matched := alternating(8)
	for _, seq := range []int{20, 22, 24} { // seen reaches the limit, does not pass it
		all = append(all, fmt.Sprintf("0-7-%d", seq))
	}
	all = append(all, "0-7-30")
	matched["0-7-30"] = true
	limit := limitOf(t, func() error { _, err := matchedSetFrom(t, all, matched); return err }())
	withStopping := trueNeed(all, matched)
	without := trueNeed(all[:len(all)-1], matched)
	if limit.Intervals != withStopping || limit.Intervals == without || limit.Reason != MatchedGTIDLimitFormDropped {
		t.Fatalf("got %+v, want %d form_dropped (without the stopping transaction: %d)", limit, withStopping, without)
	}
	if strings.Contains(limit.Error(), "repeat") {
		t.Fatalf("message: %v", limit)
	}
}
