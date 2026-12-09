// Package analyzer spills the per-(table, minute) series once it no longer fits a small report.
package analyzer

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"time"

	"binlogviz/internal/model"
)

// activityInlineLimit is how many (table, minute) points stay in memory.
// Past that, the series is an unlinked temp file and the result reads it
// back one minute (or one displayed table) at a time. 8192 points is a
// small report: the E2 template's large file is about 20k and spills, and
// its small file stays inline so the bytes of a small report do not change.
// A temp file that cannot be created falls back to memory, as apply-delay does.
var activityInlineLimit = 8192

// actRec keeps the minute beside its counters so a buffer can be sorted in place.
// The disk format stores the minute followed by 4 + 8*8 bytes of counters and ID.
type actRec struct {
	minute                                  int64
	id                                      uint32
	tableRows, rows, insertRows, updateRows uint64
	deleteRows, events, ddl, bytes          uint64
}

const actRecSize = 68

// diskRecSize is the on-disk record: the minute, then actRec.
const diskRecSize = 8 + actRecSize

// spillResidentBytes is the in-memory buffer of cell bytes. A full buffer
// is written out as one sorted run and cleared. Increments, including a
// revisit of a minute already written, only touch this buffer. ponytail:
// 320KiB. WideActivityHeap's 2MiB gap is the ceiling and wants about 1MiB
// free on both sides. This is not an eviction window: nothing is read back
// to make room.
var spillResidentBytes = 320 << 10

// spillFileFactor is the test high-water mark divided by points×68.
// Sequential points peak at 2×76/68 (2.24) while the merged copy is still
// at the end of the file. The 16-pass revisit peaked at 8.74, because
// duplicate runs stay on disk until their level merges. 16 is about twice
// that peak. Tests pin this constant; production does not stop spilling
// because of it.
const spillFileFactor = 16

// spillFinalFactor is the file after truncate, divided by points×68.
// One 76-byte record per point is 76/68. Tests pin this constant.
const spillFinalFactor = 2

// spillIOCoeff is c in the test bound
// I/O ≤ c · file · (1 + log8(points / bufferCells)).
// One sequential pass measured about 3.9. 8 is about twice that.
// A flat merge of every run is quadratic and crosses the bound. Tests pin
// this constant; production does not stop spilling because of it.
const spillIOCoeff = 8

// spillRunK is how many sorted runs of one level may sit in the file.
// One more, and those runs merge into one run of the next level.
// ponytail: 8. Past that a level would be merged with a larger level on
// every flush.
const spillRunK = 8

// spillReserve is free space left on the spill filesystem for temps that
// are not optional (flashback SQL, the DuckDB store). Past this the series
// stays in memory instead of filling the disk.
const spillReserve int64 = 32 << 20

// SpillReadError is a failed read of the spill file. The command maps it
// to its own kind; it is not a failure to write the report.
type SpillReadError struct{ Err error }

func (e *SpillReadError) Error() string {
	if e == nil || e.Err == nil {
		return "read spilled activity"
	}
	return "read spilled activity: " + e.Err.Error()
}

func (e *SpillReadError) Unwrap() error { return e.Err }

// spillDiskAvail, when set, replaces the free-space check. Tests use it
// as a small tmpfs. A false ok means the check itself failed.
var spillDiskAvail func() (avail uint64, ok bool)

// spillObserve, when set, runs after a buffer flush and after a merge.
// Tests pin the disk and I/O bounds there. Production leaves it nil.
var spillObserve func(*activityStore)

func (s *activityStore) observe() {
	if spillObserve != nil {
		spillObserve(s)
	}
}

// cellKey is one (minute, table) point. The minute is UTC unix nanos.
type cellKey struct {
	min int64
	id  uint32
}

// span is one minute inside the final merged run.
type span struct {
	min int64
	off int64
	n   int
}

// activityStore is the per-(table, minute) series for one analysis.
// The buffer accumulates every increment. Full buffers become sorted runs.
// Eight runs of one level merge into the next level. The end merges
// whatever levels remain. The parse never reads a run in order to update it.
type activityStore struct {
	limit int
	n     int
	ids   map[tableIdentity]uint32
	names []activityTable

	index map[cellKey]int
	cells []actRec
	last  int // index of the last touched cell, or -1 after a flush
	runs  []run
	spans []span

	off      int64
	file     *os.File
	path     string
	unlinked bool
	noSpill  bool
	// failWrites, when non-zero, fails that many spill writes and keeps the
	// series in memory. Tests use it as a full disk.
	failWrites int
	// ops counts writeAt and readAt calls. written and readBytes are the
	// bytes those calls moved. peak is the largest logical file size.
	ops       int
	written   int64
	readBytes int64
	peak      int64
	err       error
	closed    bool
}

func newActivityStore() *activityStore {
	s := &activityStore{
		limit: activityInlineLimit,
		ids:   make(map[tableIdentity]uint32),
		index: make(map[cellKey]int),
		last:  -1,
	}
	runtime.SetFinalizer(s, (*activityStore).Close)
	return s
}

var errNoRoom = errors.New("activity spill would fill the temp filesystem")

func (s *activityStore) addTable(id tableIdentity, minute time.Time, ev model.NormalizedEvent, isDDL bool) {
	rec := s.touch(minute, id)
	if rec == nil {
		return
	}
	rec.events++
	rec.bytes += uint64(ev.BinlogBytes)
	if isDDL {
		rec.ddl++
		return
	}
	rec.rows += uint64(ev.RowCount)
	switch ev.Operation {
	case "INSERT":
		rec.insertRows += uint64(ev.RowCount)
	case "UPDATE":
		rec.updateRows += uint64(ev.RowCount)
	case "DELETE":
		rec.deleteRows += uint64(ev.RowCount)
	}
}

func (s *activityStore) addRows(id tableIdentity, minute time.Time, rows int) {
	if rows <= 0 {
		return
	}
	rec := s.touch(minute, id)
	if rec == nil {
		return
	}
	rec.tableRows += uint64(rows)
}

func (s *activityStore) touch(minute time.Time, id tableIdentity) *actRec {
	return s.touchNanos(minute.UTC().UnixNano(), s.idOf(id))
}

// touchNanos is touch for a caller that already resolved the local table id.
func (s *activityStore) touchNanos(minute int64, id uint32) *actRec {
	if s.err != nil {
		return nil
	}
	key := cellKey{min: minute, id: id}
	if s.last >= 0 && s.cells[s.last].minute == minute && s.cells[s.last].id == id {
		return &s.cells[s.last]
	}
	if i, ok := s.index[key]; ok {
		s.last = i
		return &s.cells[i]
	}
	if !s.noSpill && s.n > s.limit && len(s.cells)*actRecSize > spillResidentBytes {
		if err := s.flushBuffer(); err != nil {
			if isSpillRead(err) {
				s.err = err
				return nil
			}
			s.keepInMemory()
			// The failed spill may have recalled a previous copy of this cell.
			return s.touchNanos(minute, id)
		}
	}
	s.last = len(s.cells)
	s.index[key] = s.last
	s.cells = append(s.cells, actRec{minute: minute, id: id})
	s.n++
	return &s.cells[s.last]
}

func (s *activityStore) idOf(id tableIdentity) uint32 {
	if s.last >= 0 {
		tid := s.cells[s.last].id
		if s.names[tid].id == id {
			return tid
		}
	}
	if tid, ok := s.ids[id]; ok {
		return tid
	}
	tid := uint32(len(s.names))
	s.names = append(s.names, activityTable{id: id, name: id.String()})
	s.ids[id] = tid
	return tid
}

func (s *activityStore) flushAll() {
	if s.err != nil {
		return
	}
	if s.noSpill {
		if err := s.recall(); err != nil {
			s.err = err
		}
		return
	}
	// A series that still fits the inline report stays in its map: write,
	// read back and index would only rebuild the state it already holds.
	if s.file == nil && len(s.runs) == 0 && s.n <= s.limit {
		return
	}
	if err := s.flushBuffer(); err != nil {
		if isSpillRead(err) {
			s.err = err
			return
		}
		s.keepInMemory()
		return
	}
	if len(s.runs) > 1 {
		if err := s.mergeAll(); err != nil {
			if isSpillRead(err) {
				s.err = err
				return
			}
			s.keepInMemory()
			return
		}
	}
	if len(s.runs) == 1 {
		// The merged run has one record per point. Counting buffer inserts
		// would count a revisit again.
		s.n = s.runs[0].n
		if err := s.indexRun(); err != nil {
			s.err = err
		}
	}
}

func (s *activityStore) keepInMemory() {
	s.noSpill = true
	if err := s.recall(); err != nil {
		s.err = err
	}
}

func (s *activityStore) canGrow(n int64) bool {
	if n <= 0 {
		return true
	}
	avail, ok := s.diskFree()
	if !ok {
		return true
	}
	return avail >= uint64(n)+uint64(spillReserve)
}

func (s *activityStore) diskFree() (uint64, bool) {
	if spillDiskAvail != nil {
		return spillDiskAvail()
	}
	dir := os.TempDir()
	if s.path != "" {
		dir = filepath.Dir(s.path)
	}
	return statfsAvail(dir)
}

func (s *activityStore) ensureFile() error {
	if s.file != nil {
		return nil
	}
	f, err := os.CreateTemp("", "binlogviz-activity-*")
	if err != nil {
		return err
	}
	s.file = f
	s.path = f.Name()
	s.unlinked = os.Remove(s.path) == nil
	return nil
}

func (s *activityStore) writeAt(p []byte, off int64) error {
	if s.failWrites > 0 {
		s.failWrites--
		return errors.New("activity spill write failed")
	}
	s.ops++
	n, err := s.file.WriteAt(p, off)
	if err != nil {
		return err
	}
	if n != len(p) {
		return io.ErrShortWrite
	}
	s.written += int64(n)
	return nil
}

func (s *activityStore) readAt(off int64, n int) ([]byte, error) {
	if n == 0 {
		return nil, nil
	}
	if s.file == nil {
		return nil, &SpillReadError{Err: errors.New("activity series was spilled to a file that is closed")}
	}
	s.ops++
	buf := make([]byte, n)
	if _, err := s.file.ReadAt(buf, off); err != nil {
		return nil, &SpillReadError{Err: err}
	}
	s.readBytes += int64(n)
	return buf, nil
}

// inline reports whether Finalize should copy the series onto the result.
// A small series, and a series that could not spill, is copied. A spilled
// series stays on the file and the result reads it through MinuteTables.
func (s *activityStore) inline() bool {
	if s == nil {
		return true
	}
	s.flushAll()
	if s.err != nil {
		return false
	}
	if s.noSpill || s.file == nil || s.n <= s.limit {
		if err := s.recall(); err != nil {
			s.err = err
			return false
		}
		s.dropFile()
		s.indexInline()
		return true
	}
	s.index, s.cells, s.last = nil, nil, -1
	return false
}

func (s *activityStore) dropFile() {
	if s.file == nil {
		return
	}
	_ = s.file.Close()
	if !s.unlinked {
		_ = os.Remove(s.path)
	}
	s.file = nil
	s.runs = nil
	s.spans = nil
	s.off = 0
}

// Err is a spill read that failed. Finalize and report writes surface it.
func (s *activityStore) Err() error {
	if s == nil {
		return nil
	}
	return s.err
}

// TableRows is the per-table row counts for one minute. Nil when the minute
// has no positive row counts. The map is a copy.
func (s *activityStore) TableRows(minute time.Time) map[string]int {
	recs, err := s.records(minute)
	if err != nil {
		if s.err == nil {
			s.err = err
		}
		return nil
	}
	var out map[string]int
	for _, rec := range recs {
		if rec.tableRows == 0 {
			continue
		}
		if out == nil {
			out = make(map[string]int)
		}
		out[s.names[rec.id].name] = int(rec.tableRows)
	}
	return out
}

// Activity is one table's points, oldest minute first. Nil when the table
// has no activity fields (a minute-only row count is not an activity point).
func (s *activityStore) Activity(schema, table string) []model.TableActivityPoint {
	tid, ok := s.ids[tableIdentity{schema: schema, table: table}]
	if !ok {
		return nil
	}
	var points []model.TableActivityPoint
	if n := s.names[tid].points; n > 0 {
		points = make([]model.TableActivityPoint, 0, n)
	}
	for _, sp := range s.spans {
		recs, err := s.readSpan(sp)
		if err != nil {
			if s.err == nil {
				s.err = err
			}
			return nil
		}
		i := sort.Search(len(recs), func(i int) bool { return recs[i].id >= tid })
		if i < len(recs) && recs[i].id == tid && recs[i].hasActivity() {
			points = append(points, recs[i].activityPoint(sp.min))
		}
	}
	return points
}

// Close releases the spill file. It is safe to call more than once.
// The result owns a spilled store until it calls Close.
func (s *activityStore) Close() {
	if s == nil || s.closed {
		return
	}
	s.closed = true
	runtime.SetFinalizer(s, nil)
	s.dropFile()
	s.index, s.cells, s.spans, s.last = nil, nil, nil, -1
	s.names = nil
	s.ids = nil
}

func (s *activityStore) records(minute time.Time) ([]actRec, error) {
	if s.closed {
		return nil, errors.New("activity series is closed")
	}
	key := minute.UTC().UnixNano()
	i := sort.Search(len(s.spans), func(i int) bool { return s.spans[i].min >= key })
	if i >= len(s.spans) || s.spans[i].min != key {
		return nil, nil
	}
	return s.readSpan(s.spans[i])
}

func (s *activityStore) readSpan(sp span) ([]actRec, error) {
	if len(s.cells) > 0 {
		return s.cells[sp.off : int(sp.off)+sp.n], nil
	}
	raw, err := s.readAt(sp.off, sp.n*diskRecSize)
	if err != nil {
		return nil, err
	}
	recs := make([]actRec, sp.n)
	for i := 0; i < sp.n; i++ {
		recs[i] = takeRec(raw[i*diskRecSize+8:])
	}
	return recs, nil
}

func (r actRec) hasActivity() bool {
	return r.rows|r.insertRows|r.updateRows|r.deleteRows|r.events|r.ddl|r.bytes != 0
}

func isSpillRead(err error) bool {
	var spill *SpillReadError
	return errors.As(err, &spill)
}
