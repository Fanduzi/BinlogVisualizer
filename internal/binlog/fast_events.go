package binlog

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"strconv"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

type fastAnalyze struct {
	emit       func(replication.EventHeader, RawEvent) error
	schema     FlashSchemaResolver
	schemaKeys map[string]definitionKey
	tableNames map[uint64]cachedTableName
	sids       map[[16]byte]string
}

// dispatchFast returns false for events that need go-mysql. A handled event
// with no raw kind names an inactive table and is skipped, as in Tier 2.
func (r *eventReader) dispatchFast(eventType replication.EventType, frame, body []byte) (bool, error) {
	raw, handled, err := r.fastFields(eventType, body)
	if err != nil || !handled {
		return handled, err
	}
	if raw.EventType == "" {
		*r.consumed += int64(len(frame))
		return true, nil
	}
	var header replication.EventHeader
	if err := header.Decode(frame); err != nil {
		return false, nil
	}
	return true, r.fast.emit(header, raw)
}

func (r *eventReader) fastFields(eventType replication.EventType, body []byte) (RawEvent, bool, error) {
	switch eventType {
	case replication.XID_EVENT:
		if len(body) < 8 {
			break
		}
		raw := RawEvent{EventType: kindXID}
		if xid := binary.LittleEndian.Uint64(body); xid != 0 {
			raw.XID = strconv.FormatUint(xid, 10)
		}
		return raw, true, nil
	case replication.GTID_EVENT, replication.ANONYMOUS_GTID_EVENT:
		raw, ok := r.fast.gtid(eventType, body)
		return raw, ok, nil
	case replication.QUERY_EVENT:
		raw, ok := fastQuery(body)
		return raw, ok, nil
	case replication.ROWS_QUERY_EVENT:
		if len(body) > 0 {
			return RawEvent{EventType: kindRowsQuery, QuerySQL: string(body[1:])}, true, nil
		}
	case replication.TABLE_MAP_EVENT:
		if id, cached, ok := r.lookupTableMap(body); ok {
			(*r.activeMaps)[id] = cached.event
			r.fast.tableNames[id] = cached.name
			return RawEvent{EventType: kindTableMap, Schema: cached.name.schema, Table: cached.name.table, KeyStatus: cached.name.keyStatus}, true, nil
		}
	case replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2,
		replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2,
		replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		return r.fastRows(eventType, body)
	}
	return RawEvent{}, false, nil
}

func (r *eventReader) lookupTableMap(body []byte) (uint64, cachedTableMap, bool) {
	if r.tableIDSize == 0 || len(body) < r.tableIDSize {
		return 0, cachedTableMap{}, false
	}
	id := mysql.FixedLengthInt(body[:r.tableIDSize])
	cached, ok := r.tableMaps[id]
	return id, cached, ok && bytes.Equal(body, cached.rawBody)
}

func (f *fastAnalyze) gtid(eventType replication.EventType, body []byte) (RawEvent, bool) {
	const gnoAt = 1 + replication.SidLength
	const fixed = gnoAt + 8
	if len(body) < fixed {
		return RawEvent{}, false
	}
	raw := RawEvent{EventType: canonicalEventType(eventType)}
	if !readGTIDTimestamps(&raw, body[fixed:]) {
		return RawEvent{}, false
	}
	if eventType == replication.GTID_EVENT {
		gno := int64(binary.LittleEndian.Uint64(body[gnoAt:]))
		if gno <= 0 || gno == int64(^uint64(0)>>1) {
			return RawEvent{}, false
		}
		sid := [16]byte(body[1:gnoAt])
		name, ok := f.sids[sid]
		if !ok {
			name = formatSID(sid)
			f.sids[sid] = name
		}
		var scratch [64]byte
		text := append(scratch[:0], name...)
		text = append(text, ':')
		raw.GTID = string(strconv.AppendInt(text, gno, 10))
	}
	return raw, true
}

func formatSID(sid [16]byte) string {
	var buf [36]byte
	hex.Encode(buf[0:8], sid[0:4])
	hex.Encode(buf[9:13], sid[4:6])
	hex.Encode(buf[14:18], sid[6:8])
	hex.Encode(buf[19:23], sid[8:10])
	hex.Encode(buf[24:36], sid[10:16])
	buf[8], buf[13], buf[18], buf[23] = '-', '-', '-', '-'
	return string(buf[:])
}

func readGTIDTimestamps(raw *RawEvent, ext []byte) bool {
	const logical = 1 + 2*replication.PartLogicalTimestampLength
	const timestampWidth = 7
	if len(ext) < logical+timestampWidth || ext[0] != replication.LogicalTimestampTypeCode {
		return true
	}
	immediate := mysql.FixedLengthInt(ext[logical : logical+timestampWidth])
	ext = ext[logical+timestampWidth:]
	const originalFlag = uint64(1) << 55
	original := immediate
	if immediate&originalFlag != 0 {
		if len(ext) < timestampWidth {
			return false
		}
		immediate &^= originalFlag
		original = mysql.FixedLengthInt(ext[:timestampWidth])
		ext = ext[timestampWidth:]
	}
	// go-mysql still reads transaction length and server versions, even though
	// analyze ignores them. Preserve its malformed-tail error behavior.
	if len(ext) > 0 {
		_, width, ok := boundedLengthInt(ext)
		if !ok {
			return false
		}
		ext = ext[width:]
		if len(ext) >= 4 && binary.LittleEndian.Uint32(ext)&(1<<31) != 0 && len(ext) < 8 {
			return false
		}
	}
	setCommitTimestamps(raw, original, immediate)
	return true
}

func fastQuery(body []byte) (RawEvent, bool) {
	statusEnd, schemaEnd, ok := queryOffsets(body)
	if !ok {
		return RawEvent{}, false
	}
	raw := RawEvent{EventType: kindQuery, ThreadID: binary.LittleEndian.Uint32(body), Schema: string(body[statusEnd:schemaEnd])}
	raw.ActorUser, raw.ActorHost, raw.SQLMode = queryEventActor(body[13:statusEnd])
	query := body[schemaEnd+1:]
	switch string(query) {
	case "BEGIN":
		raw.Query = "BEGIN"
	case "COMMIT":
		raw.Query = "COMMIT"
	case "ROLLBACK":
		raw.Query = "ROLLBACK"
	default:
		raw.Query = stripLeadingSQLComments(string(query))
	}
	return raw, true
}

func queryOffsets(body []byte) (statusEnd, schemaEnd int, ok bool) {
	const fixed = 13
	if len(body) < fixed {
		return 0, 0, false
	}
	statusEnd = fixed + int(binary.LittleEndian.Uint16(body[11:]))
	schemaEnd = statusEnd + int(body[8])
	return statusEnd, schemaEnd, schemaEnd < len(body)
}
