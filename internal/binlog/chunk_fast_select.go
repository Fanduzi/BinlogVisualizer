package binlog

import (
	"encoding/binary"

	"github.com/go-mysql-org/go-mysql/replication"

	"binlogviz/internal/model"
)

func (f *fusedChunk) mariaGTID(frame, body []byte, ts uint32, start, end, size int64) bool {
	const fixed = 13
	if !f.selection.Group || f.flavor != "mariadb" || len(body) < fixed || f.state != fusedClosed {
		return false
	}
	if body[12]&replication.BINLOG_MARIADB_FL_GROUP_COMMIT_ID != 0 && len(body) < fixed+8 {
		return false
	}
	if !f.observeGroup(fusedGTID) {
		return false
	}
	domain := binary.LittleEndian.Uint32(body[8:])
	server := binary.LittleEndian.Uint32(frame[5:])
	sequence := binary.LittleEndian.Uint64(body)
	if domain == 0 && server == 0 && sequence == 0 {
		if f.inside {
			f.sink.OnAnonymousGTID(ts, start, end, size, 0, 0)
		}
		return true
	}
	f.sink.OnMariaDBGTID(ts, start, end, size, domain, server, sequence, f.inside)
	return true
}

func (f *fusedChunk) mariaEvent(kind replication.EventType, frame, body []byte, ts uint32, start, end, size int64, obs *FormatObserver) bool {
	switch kind {
	case replication.MARIADB_GTID_LIST_EVENT, replication.MARIADB_BINLOG_CHECKPOINT_EVENT:
		obs.UnmappedEvents++
		return checkEventBounds(kind, body) == nil
	case replication.MARIADB_GTID_EVENT:
		return f.mariaGTID(frame, body, ts, start, end, size)
	case replication.MARIADB_ANNOTATE_ROWS_EVENT:
		// The exact decoder truncates MariaDB annotations at UTF-8 boundaries.
		if len(body) == 0 || len(body) > model.MaxStoredSQLBytes || hasLoadDataPrefixBytes(body) || !f.observeGroup(fusedOpen) {
			return false
		}
		if f.inside {
			f.sink.OnRowsQuery(ts, start, end, size, body)
		}
		return true
	}
	return false
}
