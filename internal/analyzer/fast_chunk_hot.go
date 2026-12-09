package analyzer

import (
	"container/heap"
	"time"

	"binlogviz/internal/model"
)

type denseHotKey struct {
	value uint64
	text  uint32
	table uint16
	mode  hotKeyMode
}

type denseHotStamp struct {
	seq      uint64
	pos, gno int64
	ts       uint32
	sid      uint16
}

type denseHotIntSlot struct {
	key                          denseHotKey
	first, last                  denseHotStamp
	touches, txns, schemaTouches int
}

// denseHot uses scalar slots until the exact key budget is exhausted. At
// that point the standard Space-Saving heap takes over with the same counts.
type denseHot struct {
	slots      []denseHotIntSlot
	count      int
	overflow   bool
	texts      []string
	textIDs    map[string]uint32
	lastPrefix string
	prefixID   uint32
	canonical  map[string]denseHotKey
}

func (f *FastChunk) observeHot(id uint16, ts uint32, status, prefix string, signed bool, ints []uint64, strs []string, fromSchema bool) {
	if status == model.KeyStatusNoPK {
		return
	}
	table := &f.tables[id]
	gap := model.HotRowReasonValues
	if status != model.KeyStatusHasPK && (!fromSchema || (len(strs) == 0 && prefix == "")) {
		gap = model.HotRowReasonMetadata
	} else if f.addHotKeys(id, ts, prefix, signed, ints, strs, fromSchema) {
		table.ranked, table.gap = true, ""
		return
	}
	if !table.ranked && table.gap == "" {
		table.gap = gap
	}
}

func (f *FastChunk) addHotKeys(id uint16, ts uint32, prefix string, signed bool, ints []uint64, strs []string, fromSchema bool) bool {
	t := &f.cur
	stamp := denseHotStamp{seq: f.seq, pos: t.startPos, gno: t.gno, ts: ts, sid: t.sid}
	added := len(ints) != 0
	if added {
		f.addHotInts(id, prefix, signed, ints, stamp, fromSchema)
	}
	for _, key := range strs {
		if key == "" {
			continue
		}
		added = true
		if f.hot.overflow {
			name := f.tables[id].id
			f.a.hotRows.observeTouch(hotTextKey(name.schema, name.table, key), f.hotTouch(stamp, fromSchema))
			continue
		}
		text := f.hot.textKey(key)
		text.table = id
		f.addHot(text, stamp, fromSchema)
	}
	return added
}

func (f *FastChunk) addHotInts(id uint16, prefix string, signed bool, ints []uint64, stamp denseHotStamp, fromSchema bool) {
	if f.hot.overflow {
		name := f.tables[id].id
		for _, value := range ints {
			key := hotKey{schema: name.schema, table: name.table, pk: prefix, value: value, mode: hotIntegerMode(signed, value)}
			f.a.hotRows.observeTouch(key, f.hotTouch(stamp, fromSchema))
		}
		return
	}
	p := f.hot.prefix(prefix)
	for _, value := range ints {
		f.addHot(denseHotKey{table: id, text: p, value: value, mode: hotIntegerMode(signed, value)}, stamp, fromSchema)
	}
}

func hotIntegerMode(signed bool, value uint64) hotKeyMode {
	if signed && int64(value) < 0 {
		return hotKeyNegative
	}
	return hotKeyUint
}

func (h *denseHot) prefix(text string) uint32 {
	if h.prefixID == 0 || text != h.lastPrefix {
		h.lastPrefix, h.prefixID = text, h.textID(text)
	}
	return h.prefixID
}

func (h *denseHot) textID(text string) uint32 {
	if id := h.textIDs[text]; id != 0 {
		return id
	}
	if h.textIDs == nil {
		h.textIDs = make(map[string]uint32)
	}
	h.texts = append(h.texts, text)
	id := uint32(len(h.texts))
	h.textIDs[text] = id
	return id
}

func (h *denseHot) textKey(text string) denseHotKey {
	if key, ok := h.canonical[text]; ok {
		return key
	}
	key := hotTextKey("", "", text)
	compact := denseHotKey{text: h.textID(key.pk), value: key.value, mode: key.mode}
	if h.canonical == nil {
		h.canonical = make(map[string]denseHotKey)
	}
	h.canonical[text] = compact
	return compact
}

func (f *FastChunk) addHot(key denseHotKey, stamp denseHotStamp, fromSchema bool) {
	h := &f.hot
	if !h.overflow && h.add(key, stamp, fromSchema) {
		return
	}
	if !h.overflow {
		f.exportHotSlots()
		h.slots, h.canonical = nil, nil
		h.overflow = true
	}
	f.a.hotRows.observeTouch(f.hotKey(key), f.hotTouch(stamp, fromSchema))
}

func (h *denseHot) add(key denseHotKey, stamp denseHotStamp, fromSchema bool) bool {
	if h.slots == nil {
		h.slots = make([]denseHotIntSlot, 256)
	}
	at := denseHotSlot(h.slots, key)
	slot := &h.slots[at]
	if slot.touches == 0 {
		if h.count == HotRowTrackLimit {
			return false
		}
		if h.count*2 >= len(h.slots) {
			old := h.slots
			h.slots = make([]denseHotIntSlot, len(old)*2)
			for _, entry := range old {
				if entry.touches != 0 {
					h.slots[denseHotSlot(h.slots, entry.key)] = entry
				}
			}
			slot = &h.slots[denseHotSlot(h.slots, key)]
		}
		h.count++
		slot.key, slot.first = key, stamp
	}
	slot.touches++
	if slot.last.seq != stamp.seq {
		slot.txns++
	}
	slot.last = stamp
	if fromSchema {
		slot.schemaTouches++
	}
	return true
}

func denseHotSlot(slots []denseHotIntSlot, key denseHotKey) uint64 {
	mask := uint64(len(slots) - 1)
	value := key.value ^ (uint64(key.text)<<32 | uint64(key.table)<<8 | uint64(key.mode))
	for i := mixDenseKey(value) & mask; ; i = (i + 1) & mask {
		if s := &slots[i]; s.touches == 0 || s.key == key {
			return i
		}
	}
}

func (f *FastChunk) hotKey(key denseHotKey) hotKey {
	table := f.tables[key.table].id
	return hotKey{schema: table.schema, table: table.table, pk: f.hot.texts[key.text-1], value: key.value, mode: key.mode}
}

func (f *FastChunk) hotTouch(stamp denseHotStamp, fromSchema bool) hotTouch {
	touch := hotTouch{at: time.Unix(int64(stamp.ts), 0), sid: f.sid(stamp.sid), gno: stamp.gno, file: f.path, pos: stamp.pos, txn: txnIdentity{seq: stamp.seq}, fromSchema: fromSchema}
	if stamp.sid != 0 && f.mariaFile {
		touch.gtid, touch.sid, touch.gno = f.mariaGTID(stamp.sid, stamp.gno), "", 0
	}
	return touch
}

func (f *FastChunk) exportHotSlots() {
	dst := f.a.hotRows
	entries := make([]hotAcc, 0, f.hot.count)
	for _, slot := range f.hot.slots {
		if slot.touches == 0 {
			continue
		}
		first, last := f.hotTouch(slot.first, false), f.hotTouch(slot.last, false)
		entries = append(entries, hotAcc{
			key: f.hotKey(slot.key), touches: slot.touches, schemaTouches: slot.schemaTouches,
			txns: slot.txns, lastTxn: last.txn, firstAt: first.at, lastAt: last.at,
			firstGTID: first.gtid, lastGTID: last.gtid, firstGTIDSID: first.sid, lastGTIDSID: last.sid, firstGTIDGNO: first.gno, lastGTIDGNO: last.gno,
			firstFile: f.path, lastFile: f.path, firstPos: first.pos, lastPos: last.pos,
			heapIdx: len(entries),
		})
	}
	for i := range entries {
		p := &entries[i]
		dst.byKey[p.key] = p
		dst.items = append(dst.items, p)
	}
	if len(dst.items) > 0 {
		heap.Init(&dst.items)
	}
}

func (f *FastChunk) exportHot() {
	f.exportHotSlots()
	for _, t := range f.tables {
		if t.ranked {
			f.a.hotRows.clearUnavailable(t.id.schema, t.id.table)
		} else if t.gap != "" {
			f.a.hotRows.noteUnavailable(t.id.schema, t.id.table, t.gap)
		}
	}
}
