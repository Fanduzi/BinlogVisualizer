// Package analyzer writes, merges, and indexes sorted activity spill runs.
package analyzer

import (
	"encoding/binary"
	"errors"
	"slices"
)

// run is one sorted spill of the buffer, or a merge of earlier runs.
// level 0 is a buffer flush. Eight runs of level i become one run of level i+1.
type run struct {
	off   int64
	n     int
	level int
}

func (s *activityStore) flushBuffer() error {
	if s.noSpill || len(s.cells) == 0 {
		return nil
	}
	s.last = -1
	slices.SortFunc(s.cells, compareActivityCells)
	buf := make([]byte, len(s.cells)*diskRecSize)
	for i, rec := range s.cells {
		putDisk(buf[i*diskRecSize:], rec.minute, rec)
	}
	if err := s.writeNew(buf); err != nil {
		for i, rec := range s.cells {
			s.index[cellKey{min: rec.minute, id: rec.id}] = i
		}
		return err
	}
	s.runs = append(s.runs, run{off: s.off - int64(len(buf)), n: len(s.cells)})
	clear(s.index)
	s.cells = s.cells[:0]
	if err := s.cascade(); err != nil {
		return err
	}
	s.observe()
	return nil
}

// cascade merges a level once it has spillRunK runs. Only that level is
// read. Larger levels stay where they are until the final merge.
func (s *activityStore) cascade() error {
	for {
		n := len(s.runs)
		if n < spillRunK {
			return nil
		}
		level := s.runs[n-1].level
		count := 1
		for i := n - 2; i >= 0 && s.runs[i].level == level; i-- {
			count++
		}
		if count < spillRunK {
			return nil
		}
		if err := s.mergeTail(count, level+1); err != nil {
			return err
		}
	}
}

// mergeAll is the last merge: every level, summed, then copied to the front.
func (s *activityStore) mergeAll() error {
	outN, err := s.writeMerge(s.runs)
	if err != nil {
		return err
	}
	from := s.off - int64(outN)*diskRecSize
	if err := s.rewindTo(0, from, int64(outN)*diskRecSize); err != nil {
		// The copy may have overwritten the inputs. The merged bytes at
		// the end are complete, so a fallback reads those and not the front.
		s.runs = []run{{off: from, n: outN}}
		return err
	}
	s.runs = []run{{off: 0, n: outN}}
	s.spans = nil
	s.observe()
	return nil
}

// mergeTail replaces the last count runs with one run of the next level.
// The prefix is not read.
func (s *activityStore) mergeTail(count, level int) error {
	n := len(s.runs)
	rs := s.runs[n-count:]
	dst := rs[0].off
	outN, err := s.writeMerge(rs)
	if err != nil {
		return err
	}
	from := s.off - int64(outN)*diskRecSize
	width := int64(outN) * diskRecSize
	if err := s.rewindTo(dst, from, width); err != nil {
		kept := make([]run, n-count, n-count+1)
		copy(kept, s.runs[:n-count])
		s.runs = append(kept, run{off: from, n: outN, level: level})
		return err
	}
	kept := make([]run, n-count, n-count+1)
	copy(kept, s.runs[:n-count])
	s.runs = append(kept, run{off: dst, n: outN, level: level})
	s.observe()
	return nil
}

// writeMerge appends a k-way merge of rs. Duplicate cells are summed.
// It does not change the run list.
func (s *activityStore) writeMerge(rs []run) (int, error) {
	if len(rs) == 0 {
		return 0, nil
	}
	cs := make([]runReader, len(rs))
	for i, r := range rs {
		cs[i] = runReader{base: r.off, n: r.n}
		if err := cs[i].pull(s); err != nil {
			return 0, err
		}
	}
	out := make([]byte, 0, 64*1024)
	var outN int
	var have bool
	var key cellKey
	var acc actRec
	flushOut := func() error {
		if len(out) == 0 {
			return nil
		}
		if err := s.writeNew(out); err != nil {
			return err
		}
		outN += len(out) / diskRecSize
		out = out[:0]
		return nil
	}
	emit := func(k cellKey, rec actRec) error {
		if len(out)+diskRecSize > cap(out) {
			if err := flushOut(); err != nil {
				return err
			}
		}
		n := len(out)
		out = out[:n+diskRecSize]
		putDisk(out[n:], k.min, rec)
		return nil
	}
	for {
		i := pickReader(cs)
		if i < 0 {
			break
		}
		k := cellKey{min: cs[i].min, id: cs[i].rec.id}
		rec := cs[i].rec
		if err := cs[i].pull(s); err != nil {
			return 0, err
		}
		if have && k == key {
			addAct(&acc, rec)
			continue
		}
		if have {
			if err := emit(key, acc); err != nil {
				return 0, err
			}
		}
		key, acc, have = k, rec, true
	}
	if have {
		if err := emit(key, acc); err != nil {
			return 0, err
		}
	}
	if err := flushOut(); err != nil {
		return 0, err
	}
	return outN, nil
}

func (s *activityStore) rewindTo(dst, from, n int64) error {
	if n == 0 {
		return errors.New("merged activity run is empty")
	}
	if from < dst+n {
		return errors.New("merged activity run overlaps its inputs")
	}
	const chunk = 64 * 1024
	var off int64
	for off < n {
		m := chunk
		if int64(m) > n-off {
			m = int(n - off)
		}
		buf, err := s.readAt(from+off, m)
		if err != nil {
			return err
		}
		if err := s.writeAt(buf, dst+off); err != nil {
			return err
		}
		off += int64(len(buf))
	}
	end := dst + n
	if err := s.file.Truncate(end); err != nil {
		return err
	}
	s.off = end
	return nil
}

func (s *activityStore) indexRun() error {
	r := s.runs[0]
	s.spans = nil
	const chunkRecs = (1 << 20) / diskRecSize
	var prev int64
	var have bool
	for at := 0; at < r.n; {
		n := r.n - at
		if n > chunkRecs {
			n = chunkRecs
		}
		raw, err := s.readAt(r.off+int64(at)*diskRecSize, n*diskRecSize)
		if err != nil {
			return err
		}
		for i := 0; i < n; i++ {
			min := int64(binary.LittleEndian.Uint64(raw[i*diskRecSize:]))
			if !have || min != prev {
				s.spans = append(s.spans, span{
					min: min,
					off: r.off + int64(at+i)*diskRecSize,
					n:   1,
				})
				prev = min
				have = true
				continue
			}
			s.spans[len(s.spans)-1].n++
		}
		at += n
	}
	return nil
}

// recall sums every run back into the buffer. A failed write uses it so a
// run already on disk is not dropped.
func (s *activityStore) recall() error {
	for _, r := range s.runs {
		c := runReader{base: r.off, n: r.n}
		if err := c.pull(s); err != nil {
			return err
		}
		for c.ok {
			k := cellKey{min: c.min, id: c.rec.id}
			if i, ok := s.index[k]; ok {
				addAct(&s.cells[i], c.rec)
			} else {
				c.rec.minute = c.min
				s.index[k] = len(s.cells)
				s.cells = append(s.cells, c.rec)
			}
			if err := c.pull(s); err != nil {
				return err
			}
		}
	}
	s.runs = nil
	s.spans = nil
	return nil
}

func (s *activityStore) writeNew(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if !s.canGrow(int64(len(p))) {
		return errNoRoom
	}
	if err := s.ensureFile(); err != nil {
		return err
	}
	if err := s.writeAt(p, s.off); err != nil {
		return err
	}
	s.off += int64(len(p))
	if s.off > s.peak {
		s.peak = s.off
	}
	return nil
}

type runReader struct {
	base int64
	n    int
	i    int
	buf  []byte
	pos  int
	min  int64
	rec  actRec
	ok   bool
}

func (c *runReader) pull(s *activityStore) error {
	if c.i >= c.n {
		c.ok = false
		return nil
	}
	if c.pos >= len(c.buf)/diskRecSize {
		want := c.n - c.i
		if maxN := (64 * 1024) / diskRecSize; want > maxN {
			want = maxN
		}
		raw, err := s.readAt(c.base+int64(c.i)*diskRecSize, want*diskRecSize)
		if err != nil {
			return err
		}
		c.buf = raw
		c.pos = 0
	}
	b := c.buf[c.pos*diskRecSize:]
	c.min = int64(binary.LittleEndian.Uint64(b[:8]))
	c.rec = takeRec(b[8:])
	c.pos++
	c.i++
	c.ok = true
	return nil
}

func pickReader(cs []runReader) int {
	best := -1
	for i := range cs {
		if !cs[i].ok {
			continue
		}
		if best < 0 || cs[i].min < cs[best].min || (cs[i].min == cs[best].min && cs[i].rec.id < cs[best].rec.id) {
			best = i
		}
	}
	return best
}

func addAct(dst *actRec, src actRec) {
	dst.tableRows += src.tableRows
	dst.rows += src.rows
	dst.insertRows += src.insertRows
	dst.updateRows += src.updateRows
	dst.deleteRows += src.deleteRows
	dst.events += src.events
	dst.ddl += src.ddl
	dst.bytes += src.bytes
}
