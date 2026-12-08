package analyzer

import (
	"cmp"
	"encoding/binary"
	"slices"
	"time"

	"binlogviz/internal/model"
)

type activityTable struct {
	id     tableIdentity
	name   string
	points int
}

func compareActivityCells(a, b actRec) int {
	if a.minute != b.minute {
		return cmp.Compare(a.minute, b.minute)
	}
	return cmp.Compare(a.id, b.id)
}

// Inline spans address the sorted cells by index. Spilled spans use file offsets.
func (s *activityStore) indexInline() {
	s.index, s.last = nil, -1
	slices.SortFunc(s.cells, compareActivityCells)
	for i := range s.names {
		s.names[i].points = 0
	}
	s.spans = s.spans[:0]
	for i, rec := range s.cells {
		if i == 0 || rec.minute != s.cells[i-1].minute {
			s.spans = append(s.spans, span{min: rec.minute, off: int64(i)})
		}
		s.spans[len(s.spans)-1].n++
		if rec.hasActivity() {
			s.names[rec.id].points++
		}
	}
}

func (r actRec) activityPoint(minute int64) model.TableActivityPoint {
	return model.TableActivityPoint{
		Minute: time.Unix(0, minute).UTC(), Rows: int(r.rows),
		InsertRows: int(r.insertRows), UpdateRows: int(r.updateRows), DeleteRows: int(r.deleteRows),
		EventCount: int(r.events), DDLCount: int(r.ddl), BinlogBytes: int64(r.bytes),
	}
}

// One spilled record is the minute followed by the actRec fields, little endian.

func putDisk(b []byte, min int64, r actRec) {
	binary.LittleEndian.PutUint64(b[0:8], uint64(min))
	putRec(b[8:], r)
}

func putRec(b []byte, r actRec) {
	binary.LittleEndian.PutUint32(b[0:4], r.id)
	binary.LittleEndian.PutUint64(b[4:12], r.tableRows)
	binary.LittleEndian.PutUint64(b[12:20], r.rows)
	binary.LittleEndian.PutUint64(b[20:28], r.insertRows)
	binary.LittleEndian.PutUint64(b[28:36], r.updateRows)
	binary.LittleEndian.PutUint64(b[36:44], r.deleteRows)
	binary.LittleEndian.PutUint64(b[44:52], r.events)
	binary.LittleEndian.PutUint64(b[52:60], r.ddl)
	binary.LittleEndian.PutUint64(b[60:68], r.bytes)
}

func takeRec(b []byte) actRec {
	return actRec{
		id:         binary.LittleEndian.Uint32(b[0:4]),
		tableRows:  binary.LittleEndian.Uint64(b[4:12]),
		rows:       binary.LittleEndian.Uint64(b[12:20]),
		insertRows: binary.LittleEndian.Uint64(b[20:28]),
		updateRows: binary.LittleEndian.Uint64(b[28:36]),
		deleteRows: binary.LittleEndian.Uint64(b[36:44]),
		events:     binary.LittleEndian.Uint64(b[44:52]),
		ddl:        binary.LittleEndian.Uint64(b[52:60]),
		bytes:      binary.LittleEndian.Uint64(b[60:68]),
	}
}
