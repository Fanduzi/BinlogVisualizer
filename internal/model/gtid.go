package model

import "strconv"

// GTIDText formats an untagged MySQL GTID, "sid:gno". It is called once where
// a report or a comparison needs the text, not for every event.
func GTIDText(sid string, gno int64) string {
	if sid == "" {
		return ""
	}
	var buf [64]byte
	text := append(buf[:0], sid...)
	text = append(text, ':')
	return string(strconv.AppendInt(text, gno, 10))
}

// AppendGTID appends "sid:gno" to dst without allocating.
func AppendGTID(dst []byte, sid string, gno int64) []byte {
	dst = append(dst, sid...)
	dst = append(dst, ':')
	return strconv.AppendInt(dst, gno, 10)
}

// GTIDString returns the event's GTID text, formatting an untagged pair once
// if the event carried it compactly.
func (ev *NormalizedEvent) GTIDString() string {
	if ev.GTID == "" && ev.GTIDSID != "" {
		ev.GTID = GTIDText(ev.GTIDSID, ev.GTIDGNO)
	}
	return ev.GTID
}

// XIDString returns the event's XID text, formatting a compact XID once.
func (ev *NormalizedEvent) XIDString() string {
	if ev.XID == "" && ev.XIDUint != 0 {
		ev.XID = strconv.FormatUint(ev.XIDUint, 10)
	}
	return ev.XID
}
