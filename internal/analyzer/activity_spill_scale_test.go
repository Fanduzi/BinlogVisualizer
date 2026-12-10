package analyzer

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
	"time"

	"binlogviz/internal/model"
	"binlogviz/internal/report"
)

// Two channels a few minutes apart, few enough tables to fit in the buffer.
// The parse writes them once at the end. The ops budget fails a path that
// reads the minute back on every switch; the wall budget leaves room for a
// slow runner and still fails a multi-second regression against memory.
func TestLaggingChannelsSpillKeepsUp(t *testing.T) {
	events := laggingChannelEvents()
	inlineStart := time.Now()
	inline := analyzeWithLimit(t, events, 1<<30)
	inlineDur := time.Since(inlineStart)
	spillStart := time.Now()
	spilled := analyzeWithLimit(t, events, 0)
	spillDur := time.Since(spillStart)
	t.Cleanup(func() {
		if spilled.MinuteTables != nil {
			spilled.MinuteTables.Close()
		}
	})
	src, ok := spilled.MinuteTables.(*activityStore)
	if !ok {
		t.Fatal("lagging series was inlined")
	}
	t.Logf("lag shape inline %s spill %s ops %d points %d", inlineDur, spillDur, src.ops, src.n)
	if src.ops > 8 {
		t.Fatalf("spill I/O ops %d, want at most 8 for two resident minutes", src.ops)
	}
	budget := inlineDur*5 + time.Second
	if spillDur > budget {
		t.Fatalf("spill %s exceeds %s (inline %s)", spillDur, budget, inlineDur)
	}
	opts := report.Options{}
	got, err := report.RenderJSONWithOptions(*spilled, opts)
	if err != nil {
		t.Fatal(err)
	}
	want, err := report.RenderJSONWithOptions(*inline, opts)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatal("lagging spilled JSON differs from in-memory")
	}
}

func laggingChannelEvents() []model.NormalizedEvent {
	const tables = 2000
	base := time.Date(2026, 4, 2, 0, 0, 0, 0, time.UTC)
	other := base.Add(3 * time.Minute)
	events := make([]model.NormalizedEvent, 0, tables*2*3)
	for tbl := 0; tbl < tables; tbl++ {
		name := fmt.Sprintf("t%04d", tbl)
		events = append(events, closedInsert(base, fmt.Sprintf("a%d", tbl), name, 1)...)
		events = append(events, closedInsert(other, fmt.Sprintf("b%d", tbl), name, 1)...)
	}
	return events
}

// Six channels two minutes apart, twelve channels one minute apart, and a
// random minute inside a ten-minute window. Each shape is at least 30k
// points and the hot minutes fit in the buffer, so the parse does not read
// the file. The ops ceiling is one read and one write per switch: a reload
// of every record is over it. The file's high water mark stays within the
// spill factor.
func TestInterleavedChannelsStayResident(t *testing.T) {
	tests := []struct {
		name                        string
		channels, gap, tables, cold int
		random                      bool
	}{
		{name: "6 channels 2 min apart", channels: 6, gap: 2, tables: 800, cold: 32},
		{name: "12 channels 1 min apart", channels: 12, gap: 1, tables: 400, cold: 63},
		{name: "random minute in a 10 min window", channels: 10, gap: 1, tables: 480, cold: 53, random: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			events, points, hotSwitches := channelShapeEvents(tc.channels, tc.gap, tc.tables, tc.cold, tc.random)
			if points < 30000 {
				t.Fatalf("points = %d, want at least 30000", points)
			}
			inlineStart := time.Now()
			inline := analyzeWithLimit(t, events, 1<<30)
			if _, err := report.RenderJSONWithOptions(*inline, report.Options{}); err != nil {
				t.Fatal(err)
			}
			inlineDur := time.Since(inlineStart)
			spillStart := time.Now()
			spilled := analyzeWithLimit(t, events, 0)
			got, err := report.RenderJSONWithOptions(*spilled, report.Options{})
			if err != nil {
				t.Fatal(err)
			}
			spillDur := time.Since(spillStart)
			t.Cleanup(func() {
				if spilled.MinuteTables != nil {
					spilled.MinuteTables.Close()
				}
			})
			src, ok := spilled.MinuteTables.(*activityStore)
			if !ok {
				t.Fatal("series was inlined")
			}
			if src.n != points {
				t.Fatalf("points = %d, want %d", src.n, points)
			}
			ceiling := hotSwitches/4 + tc.cold + tc.channels
			t.Logf("%s inline %s spill %s ops %d points %d switches %d file %d",
				tc.name, inlineDur, spillDur, src.ops, points, hotSwitches, src.spillBytes())
			if src.ops > ceiling {
				t.Fatalf("spill I/O ops %d, ceiling %d (switches %d)", src.ops, ceiling, hotSwitches)
			}
			bound := int64(spillFileFactor) * int64(points) * int64(actRecSize)
			finalBound := int64(spillFinalFactor) * int64(points) * int64(actRecSize)
			if file := src.peakSpill(); file <= 0 || file > bound {
				t.Fatalf("spill high water %d bytes, bound %d", file, bound)
			}
			if file := src.spillBytes(); file <= 0 || file > finalBound {
				t.Fatalf("spill file %d bytes, bound %d", file, finalBound)
			}
			budget := inlineDur*3 + time.Second
			if spillDur > budget {
				t.Fatalf("spill %s exceeds %s (inline %s)", spillDur, budget, inlineDur)
			}
			want, err := report.RenderJSONWithOptions(*inline, report.Options{})
			if err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Fatal("spilled JSON differs from in-memory")
			}
		})
	}
}

func channelShapeEvents(channels, gapMin, tables, cold int, randomMinute bool) ([]model.NormalizedEvent, int, int) {
	base := time.Date(2026, 4, 3, 0, 0, 0, 0, time.UTC)
	var events []model.NormalizedEvent
	var last time.Time
	hotSwitches := 0
	add := func(ts time.Time, key, table string, hot bool) {
		if hot && !last.IsZero() && !last.Equal(ts) {
			hotSwitches++
		}
		last = ts
		events = append(events, closedInsert(ts, key, table, 1)...)
	}
	for c := 0; c < cold; c++ {
		minute := base.Add(time.Duration(c) * time.Minute)
		for tbl := 0; tbl < tables; tbl++ {
			add(minute, fmt.Sprintf("c%d-%d", c, tbl), fmt.Sprintf("t%04d", tbl), false)
		}
	}
	hotBase := base.Add(time.Duration(cold+10) * time.Minute)
	if randomMinute {
		rng := rand.New(rand.NewSource(1))
		for tbl := 0; tbl < tables; tbl++ {
			for _, ch := range rng.Perm(channels) {
				add(hotBase.Add(time.Duration(ch*gapMin)*time.Minute), fmt.Sprintf("r%d-%d", tbl, ch), fmt.Sprintf("t%04d", tbl), true)
			}
		}
	} else {
		for tbl := 0; tbl < tables; tbl++ {
			for ch := 0; ch < channels; ch++ {
				add(hotBase.Add(time.Duration(ch*gapMin)*time.Minute), fmt.Sprintf("h%d-%d", tbl, ch), fmt.Sprintf("t%04d", tbl), true)
			}
		}
	}
	return events, (cold + channels) * tables, hotSwitches
}

// Two channels a minute apart, with a new table on every transaction, so the
// hot minutes grow past the resident budget. Twice the tables is twice the
// transactions. The spill work has to stay near that ratio, and the bytes
// moved have to stay within a constant of the final file.
func TestLaggingReplicaScales(t *testing.T) {
	small := measureLagReplica(t, 6000)
	large := measureLagReplica(t, 12000)
	t.Logf("lag tables=%d points=%d wall=%s io=%d file=%d peak=%d", small.tables, small.points, small.wall, small.io, small.file, small.peak)
	t.Logf("lag tables=%d points=%d wall=%s io=%d file=%d peak=%d", large.tables, large.points, large.wall, large.io, large.file, large.peak)
	if small.wall > 0 && large.wall > small.wall*5/2+time.Second {
		t.Fatalf("2× txns took %s vs %s, want at most about 2.5×", large.wall, small.wall)
	}
	for _, m := range []lagMeasure{small, large} {
		bound := int64(spillFileFactor) * int64(m.points) * actRecSize
		finalBound := int64(spillFinalFactor) * int64(m.points) * actRecSize
		if m.peak > bound {
			t.Fatalf("%d tables: peak file %d exceeds %d× %d points × %d", m.tables, m.peak, spillFileFactor, m.points, actRecSize)
		}
		if m.file > finalBound {
			t.Fatalf("%d tables: spill file %d exceeds %d× %d points × %d", m.tables, m.file, spillFinalFactor, m.points, actRecSize)
		}
		if m.file > 0 && m.io > spillIOLimit(m.points, m.file) {
			t.Fatalf("%d tables: spill io %d exceeds %d (file %d)", m.tables, m.io, spillIOLimit(m.points, m.file), m.file)
		}
	}
}

type lagMeasure struct {
	tables int
	points int
	wall   time.Duration
	io     int64
	file   int64
	peak   int64
}

func measureLagReplica(t *testing.T, tables int) lagMeasure {
	t.Helper()
	m0 := time.Date(2026, 4, 4, 0, 0, 0, 0, time.UTC)
	lag := m0.Add(time.Minute)
	events := make([]model.NormalizedEvent, 0, tables*2*3)
	for i := 0; i < tables; i++ {
		table := fmt.Sprintf("t%05d", i)
		events = append(events, closedInsert(m0, fmt.Sprintf("a%d", i), table, 1)...)
		events = append(events, closedInsert(lag, fmt.Sprintf("b%d", i), table, 1)...)
	}
	start := time.Now()
	result := analyzeMinutes(t, events)
	wall := time.Since(start)
	src, ok := result.MinuteTables.(*activityStore)
	if !ok {
		t.Fatal("lagging replica stayed in memory")
	}
	t.Cleanup(src.Close)
	return lagMeasure{tables: tables, points: src.n, wall: wall, io: src.spillIO(), file: src.spillBytes(), peak: src.peakSpill()}
}

// The same two minutes, rewritten. 4000 tables is 544000 bytes, past the
// 320KiB buffer, so every pass spills. 16 passes is twice 8. The high
// water mark is taken at every flush and merge; a run list that is not
// merged, not truncated, or not summed stays above the factor.
func TestRevisitedSpillStaysBounded(t *testing.T) {
	const tables = 4000
	const waves = 16
	m0 := time.Date(2026, 4, 5, 0, 0, 0, 0, time.UTC)
	lag := m0.Add(time.Minute)
	events := make([]model.NormalizedEvent, 0, tables*waves*2*3)
	bound := int64(spillFileFactor) * int64(tables*2) * actRecSize
	restore := SetSpillObserveForTest(func(st *activityStore) {
		if st.peakSpill() > bound {
			t.Fatalf("peak %d during a flush, bound %d", st.peakSpill(), bound)
		}
	})
	defer restore()
	for wave := 0; wave < waves; wave++ {
		for i := 0; i < tables; i++ {
			table := fmt.Sprintf("t%05d", i)
			events = append(events, closedInsert(m0, fmt.Sprintf("a%d-%d", wave, i), table, 1)...)
			events = append(events, closedInsert(lag, fmt.Sprintf("b%d-%d", wave, i), table, 1)...)
		}
	}
	spilled := analyzeWithLimit(t, events, 0)
	src, ok := spilled.MinuteTables.(*activityStore)
	if !ok {
		t.Fatal("revisited spill was inlined")
	}
	t.Cleanup(src.Close)
	points := tables * 2
	finalBound := int64(spillFinalFactor) * int64(points) * actRecSize
	t.Logf("revisit points=%d peak=%d file=%d io=%d bound=%d final=%d", src.n, src.peakSpill(), src.spillBytes(), src.spillIO(), bound, finalBound)
	if peak := src.peakSpill(); peak <= 0 || peak > bound {
		t.Fatalf("peak %d, bound %d for %d points", peak, bound, points)
	}
	if file := src.spillBytes(); file <= 0 || file > finalBound {
		t.Fatalf("file %d, bound %d for %d points", file, finalBound, points)
	}
	if src.n != points {
		t.Fatalf("points = %d, want %d", src.n, points)
	}
}

// spillIOLimit is c · file · (1 + log8(points / bufferCells)).
// The literals in TestSpillBoundFactorsStayTight keep c from being raised
// until the measured shapes need it.
func spillIOLimit(points int, file int64) int64 {
	cells := spillResidentBytes / actRecSize
	if cells < 1 {
		cells = 1
	}
	ratio := float64(points) / float64(cells)
	if ratio < 1 {
		ratio = 1
	}
	logs := math.Log(ratio) / math.Log(float64(spillRunK))
	return int64(math.Ceil(float64(spillIOCoeff) * float64(file) * (1 + logs)))
}

func TestSpillBoundFactorsStayTight(t *testing.T) {
	if spillFileFactor > 16 {
		t.Fatalf("spillFileFactor = %d, ceiling 16", spillFileFactor)
	}
	if spillFinalFactor > 2 {
		t.Fatalf("spillFinalFactor = %d, ceiling 2", spillFinalFactor)
	}
	if spillIOCoeff > 8 {
		t.Fatalf("spillIOCoeff = %d, ceiling 8", spillIOCoeff)
	}
	if spillRunK > 8 {
		t.Fatalf("spillRunK = %d, ceiling 8", spillRunK)
	}
}

// Exactly the reserve is free. The pending run does not fit on top of it.
// A check that ignores the write size still spills.
func TestReserveIncludesPendingWrite(t *testing.T) {
	restoreDisk := SetSpillDiskAvailForTest(func() (uint64, bool) {
		return uint64(spillReserve), true
	})
	defer restoreDisk()
	m0 := time.Date(2026, 3, 15, 14, 0, 0, 0, time.UTC)
	var events []model.NormalizedEvent
	for i := 0; i < 6; i++ {
		events = append(events, closedInsert(m0.Add(time.Duration(i)*time.Minute), fmt.Sprintf("k%d", i), "orders", i+1)...)
	}
	inline := analyzeWithLimit(t, events, 1<<20)
	spilled := analyzeWithLimit(t, events, 0)
	if spilled.MinuteTables != nil {
		spilled.MinuteTables.Close()
		t.Fatal("spill grew a file when free space was only the reserve")
	}
	if mustJSON(t, spilled) != mustJSON(t, inline) {
		t.Fatal("reserve fallback differs from the in-memory series")
	}
}

// Sequential points, 500 tables a minute, no revisits. Twice the points
// must not multiply io/file the way a flat merge of every run does, and
// four times the points must stay near four times the wall time.
func TestSequentialSpillIOScales(t *testing.T) {
	sizes := []int{250_000, 500_000, 1_000_000}
	var first, prev seqMeasure
	for _, n := range sizes {
		m := measureSequential(t, n)
		ratio := float64(m.io) / float64(m.file)
		t.Logf("seq points=%d wall=%s io=%d file=%d peak=%d ratio=%.2f", m.points, m.wall, m.io, m.file, m.peak, ratio)
		if lim := spillIOLimit(m.points, m.file); m.io > lim {
			t.Fatalf("%d points: spill io %d exceeds %d (%.2f× file)", m.points, m.io, lim, ratio)
		}
		bound := int64(spillFileFactor) * int64(m.points) * actRecSize
		if m.peak <= 0 || m.peak > bound {
			t.Fatalf("%d points: peak %d, bound %d", m.points, m.peak, bound)
		}
		finalBound := int64(spillFinalFactor) * int64(m.points) * actRecSize
		if m.file <= 0 || m.file > finalBound {
			t.Fatalf("%d points: file %d, bound %d", m.points, m.file, finalBound)
		}
		if prev.points > 0 && ratio > prev.ratio*1.35 && ratio > prev.ratio+8 {
			t.Fatalf("io/file %.2f at %d points vs %.2f at %d, want logarithmic", ratio, m.points, prev.ratio, prev.points)
		}
		// The race detector stretched a 4.31× plain run to 4.98× (13.68s vs
		// 2.75s) with the same bytes. The plain verify job is the wall check.
		if spillRSSComparable() && first.points > 0 && m.points >= first.points*4 && m.wall > first.wall*9/2+time.Second {
			t.Fatalf("%d points took %s vs %s at %d, want at most about 4.5×", m.points, m.wall, first.wall, first.points)
		}
		m.ratio = ratio
		if first.points == 0 {
			first = m
		}
		prev = m
	}
}

type seqMeasure struct {
	points int
	wall   time.Duration
	io     int64
	file   int64
	peak   int64
	ratio  float64
}

func measureSequential(t *testing.T, points int) seqMeasure {
	t.Helper()
	s := newActivityStore()
	s.limit = 0
	bound := int64(spillFileFactor) * int64(points) * actRecSize
	restore := SetSpillObserveForTest(func(st *activityStore) {
		if st.peakSpill() > bound {
			t.Fatalf("peak %d during a flush, bound %d for %d points", st.peakSpill(), bound, points)
		}
		levels := 1
		for _, r := range st.runs {
			if r.level+1 > levels {
				levels = r.level + 1
			}
		}
		if len(st.runs) > spillRunK*levels {
			t.Fatalf("%d open runs across %d levels", len(st.runs), levels)
		}
	})
	defer restore()
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	const tables = 500
	start := time.Now()
	for i := 0; i < points; i++ {
		minute := base.Add(time.Duration(i/tables) * time.Minute)
		id := tableIdentity{schema: "s", table: fmt.Sprintf("t%03d", i%tables)}
		s.addRows(id, minute, 1)
	}
	s.flushAll()
	wall := time.Since(start)
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if s.n != points {
		t.Fatalf("points = %d, want %d", s.n, points)
	}
	return seqMeasure{points: s.n, wall: wall, io: s.spillIO(), file: s.spillBytes(), peak: s.peakSpill()}
}
