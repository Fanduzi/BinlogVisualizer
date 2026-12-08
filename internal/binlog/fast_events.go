package binlog

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"strconv"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"binlogviz/internal/model"
)

// fastAnalyze decodes the event kinds analyze reads without go-mysql.
// One reader owns one instance, so its event and key scratch can be reused.
// reuse stays off for a consumer that keeps the event past the callback, and
// mapped stays off when the mapped bytes can be unmapped before the consumer
// materializes what it retained.
type fastAnalyze struct {
	emit       func(replication.EventHeader, RawEvent) error
	emitPtr    func(replication.EventHeader, *RawEvent) error
	schema     FlashSchemaResolver
	schemaKeys map[string]definitionKey
	tableNames map[uint64]cachedTableName
	sids       map[[16]byte]string
	reuse      bool
	mapped     bool
	event      RawEvent
}

// resetEvent clears the fields one event may set and keeps the row-key scratch.
func (f *fastAnalyze) resetEvent() *RawEvent {
	ev := &f.event
	keys, pks := ev.RowKeys[:0], ev.FastPKs.Values[:0]
	*ev = RawEvent{RowKeys: keys, FastPKs: model.IntegerRowKeys{Values: pks}}
	return ev
}

// dispatchFast returns false for events that need go-mysql. A handled event
// with no raw kind names an inactive table and is skipped, as in Tier 2.
func (r *eventReader) dispatchFast(eventType replication.EventType, frame, body []byte) (bool, error) {
	if r.fast.emitPtr != nil {
		raw, handled, err := r.resetFastEvent(eventType, body)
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
		return true, r.fast.emitPtr(header, raw)
	}
	var raw RawEvent
	handled, err := r.fastFieldsInto(&raw, eventType, body)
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

func (r *eventReader) resetFastEvent(eventType replication.EventType, body []byte) (*RawEvent, bool, error) {
	ev := r.fast.resetEvent()
	handled, err := r.fastFieldsInto(ev, eventType, body)
	return ev, handled, err
}

func (r *eventReader) lookupTableMap(body []byte) (uint64, cachedTableMap, bool) {
	if r.tableIDSize == 0 || len(body) < r.tableIDSize {
		return 0, cachedTableMap{}, false
	}
	id := mysql.FixedLengthInt(body[:r.tableIDSize])
	cached, ok := r.tableMaps[id]
	return id, cached, ok && bytes.Equal(body, cached.rawBody)
}

func (r *eventReader) fastFieldsInto(ev *RawEvent, eventType replication.EventType, body []byte) (bool, error) {
	switch eventType {
	case replication.XID_EVENT:
		if len(body) < 8 {
			break
		}
		ev.EventType = kindXID
		if xid := binary.LittleEndian.Uint64(body); xid != 0 && r.fast.reuse {
			ev.XIDUint = xid
		} else if xid != 0 {
			ev.XID = strconv.FormatUint(xid, 10)
		}
		return true, nil
	case replication.GTID_EVENT, replication.ANONYMOUS_GTID_EVENT:
		return r.fast.gtid(eventType, body, ev), nil
	case replication.QUERY_EVENT:
		return fastQuery(body, ev), nil
	case replication.ROWS_QUERY_EVENT:
		if len(body) > 0 {
			ev.EventType = kindRowsQuery
			if r.fast.mapped {
				ev.RawQuerySQL = body[1:]
			} else {
				ev.QuerySQL = string(body[1:])
			}
			return true, nil
		}
	case replication.TABLE_MAP_EVENT:
		if id, cached, ok := r.lookupTableMap(body); ok {
			(*r.activeMaps)[id] = cached.event
			r.fast.tableNames[id] = cached.name
			ev.EventType = kindTableMap
			ev.Schema, ev.Table, ev.KeyStatus = cached.name.schema, cached.name.table, cached.name.keyStatus
			return true, nil
		}
	case replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2,
		replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2,
		replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		return r.fastRows(eventType, body, ev)
	}
	return false, nil
}

func (f *fastAnalyze) gtid(eventType replication.EventType, body []byte, raw *RawEvent) bool {
	const gnoAt = 1 + replication.SidLength
	const fixed = gnoAt + 8
	if len(body) < fixed {
		return false
	}
	raw.EventType = canonicalEventType(eventType)
	original, immediate, ok := readGTIDTimestamps(body[fixed:])
	if !ok {
		return false
	}
	setCommitTimestamps(raw, original, immediate)
	if eventType != replication.GTID_EVENT {
		return true
	}
	gno := int64(binary.LittleEndian.Uint64(body[gnoAt:]))
	if gno <= 0 || gno == int64(^uint64(0)>>1) {
		return false
	}
	sid := [16]byte(body[1:gnoAt])
	name, ok := f.sids[sid]
	if !ok {
		name = formatSID(sid)
		f.sids[sid] = name
	}
	// One form or the other: the text for a consumer outside the analyze
	// engine, the pair for the engine that formats it only when it is needed.
	if f.reuse {
		raw.GTIDSID, raw.GTIDGNO = name, gno
	} else {
		raw.GTID = model.GTIDText(name, gno)
	}
	return true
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

func readGTIDTimestamps(ext []byte) (original, immediate uint64, ok bool) {
	const logical = 1 + 2*replication.PartLogicalTimestampLength
	const timestampWidth = 7
	if len(ext) < logical+timestampWidth || ext[0] != replication.LogicalTimestampTypeCode {
		return 0, 0, true
	}
	immediate = mysql.FixedLengthInt(ext[logical : logical+timestampWidth])
	ext = ext[logical+timestampWidth:]
	const originalFlag = uint64(1) << 55
	original = immediate
	if immediate&originalFlag != 0 {
		if len(ext) < timestampWidth {
			return 0, 0, false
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
			return 0, 0, false
		}
		ext = ext[width:]
		if len(ext) >= 4 && binary.LittleEndian.Uint32(ext)&(1<<31) != 0 && len(ext) < 8 {
			return 0, 0, false
		}
	}
	if original == 0 || immediate == 0 {
		return 0, 0, true
	}
	return original, immediate, true
}

func fastQuery(body []byte, raw *RawEvent) bool {
	statusEnd, schemaEnd, ok := queryOffsets(body)
	if !ok {
		return false
	}
	raw.EventType = kindQuery
	raw.ThreadID = binary.LittleEndian.Uint32(body)
	raw.Schema = string(body[statusEnd:schemaEnd])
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
	return true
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
