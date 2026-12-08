// Package analyzer keeps a bounded ranking of primary keys touched by UPDATE and DELETE.
package analyzer

import (
	"bytes"
	"cmp"
	"container/heap"
	"sort"
	"strconv"
	"strings"
	"time"

	"binlogviz/internal/model"
)

// HotRowTrackLimit is the most primary keys analyze keeps while reading a binlog.
// A 1 GB file can name far more keys than this. When a new key arrives after the
// table is full, it replaces the least-touched key. Its touch count starts at
// the dropped count plus one, and the row is marked approximate. A key that
// stays in the table keeps an exact touch count, transaction count, and
// first/last transaction. Distinct transactions are counted from the stream
// order (one open group at a time), not from a set of every GTID.
const HotRowTrackLimit = 8192

type hotKey struct {
	schema string
	table  string
	pk     string // full text, or the prefix ending in '=' for an integer
	value  uint64
	mode   hotKeyMode
}

type hotKeyMode uint8

const (
	hotKeyText hotKeyMode = iota
	hotKeyUint
	hotKeyNegative
)

func (k hotKey) appendNumber(dst []byte) []byte {
	switch k.mode {
	case hotKeyUint:
		return strconv.AppendUint(dst, k.value, 10)
	case hotKeyNegative:
		return strconv.AppendInt(dst, int64(k.value), 10)
	default:
		return dst
	}
}

func (k hotKey) text() string {
	var buf [64]byte
	return k.pk + string(k.appendNumber(buf[:0]))
}

// Fallback events can describe a key already seen on the native path. A
// canonical decimal suffix has the same map identity in either representation.
func hotTextKey(schema, table, pk string) hotKey {
	key := hotKey{schema: schema, table: table, pk: pk}
	i := strings.LastIndexByte(pk, '=')
	if i < 0 || i == len(pk)-1 {
		return key
	}
	digits := pk[i+1:]
	if digits[0] == '-' {
		if len(digits) > 1 && digits[1] >= '1' && digits[1] <= '9' {
			if v, err := strconv.ParseInt(digits, 10, 64); err == nil {
				key.pk, key.value, key.mode = pk[:i+1], uint64(v), hotKeyNegative
			}
		}
	} else if digits[0] >= '0' && digits[0] <= '9' && (len(digits) == 1 || digits[0] != '0') {
		if v, err := strconv.ParseUint(digits, 10, 64); err == nil {
			key.pk, key.value, key.mode = pk[:i+1], v, hotKeyUint
		}
	}
	return key
}

type hotAcc struct {
	key           hotKey
	touches       int
	inherited     int
	txns          int
	lastTxn       txnIdentity
	firstAt       time.Time
	lastAt        time.Time
	firstGTID     string
	firstGTIDSID  string
	firstGTIDGNO  int64
	lastGTID      string
	lastGTIDSID   string
	lastGTIDGNO   int64
	firstFile     string
	lastFile      string
	firstPos      int64
	lastPos       int64
	heapIdx       int
	schemaTouches int
}

type hotHeap []*hotAcc

func (h hotHeap) Len() int { return len(h) }

func (h hotHeap) Less(i, j int) bool {
	if h[i].touches != h[j].touches {
		return h[i].touches < h[j].touches
	}
	return hotKeyLess(h[i].key, h[j].key)
}

func (h hotHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIdx = i
	h[j].heapIdx = j
}

func (h *hotHeap) Push(x any) {
	acc := x.(*hotAcc)
	acc.heapIdx = len(*h)
	*h = append(*h, acc)
}

func (h *hotHeap) Pop() any {
	old := *h
	n := len(old)
	acc := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return acc
}

func hotKeyLess(a, b hotKey) bool {
	if a.schema != b.schema {
		return a.schema < b.schema
	}
	if a.table != b.table {
		return a.table < b.table
	}
	if a.mode == hotKeyText && b.mode == hotKeyText {
		return a.pk < b.pk
	}
	n := min(len(a.pk), len(b.pk))
	if a.pk[:n] != b.pk[:n] {
		return a.pk[:n] < b.pk[:n]
	}
	var left, right [64]byte
	as, bs := a.appendNumber(left[:0]), b.appendNumber(right[:0])
	if len(a.pk) > n {
		return compareHotKeyTail(a.pk[n:], as, bs) < 0
	}
	return compareHotKeyTail(b.pk[n:], bs, as) > 0
}

// Compare prefix+suffix to other without copying a possibly long column name.
func compareHotKeyTail(prefix string, suffix, other []byte) int {
	n := min(len(prefix), len(other))
	if cmp := compareStringBytes(prefix[:n], other[:n]); cmp != 0 {
		return cmp
	}
	if n < len(prefix) {
		return 1
	}
	return bytes.Compare(suffix, other[n:])
}

// compareStringBytes orders s and b byte for byte, copying neither.
func compareStringBytes(s string, b []byte) int {
	n := min(len(s), len(b))
	for i := 0; i < n; i++ {
		if s[i] != b[i] {
			return cmp.Compare(s[i], b[i])
		}
	}
	return cmp.Compare(len(s), len(b))
}

type hotRowAggregator struct {
	limit       int
	byKey       map[hotKey]*hotAcc
	items       hotHeap
	overflow    bool
	evictions   int
	ranked      map[tableIdentity]struct{}
	unavailable map[tableIdentity]model.HotRowGap
}

func newHotRowAggregator(limit int) *hotRowAggregator {
	if limit <= 0 {
		limit = HotRowTrackLimit
	}
	return &hotRowAggregator{
		limit:       limit,
		byKey:       make(map[hotKey]*hotAcc),
		ranked:      make(map[tableIdentity]struct{}),
		unavailable: make(map[tableIdentity]model.HotRowGap),
	}
}

func (a *hotRowAggregator) Consume(ev *model.NormalizedEvent, seq ...uint64) {
	if a == nil || (ev.Operation != "UPDATE" && ev.Operation != "DELETE") {
		return
	}
	if ev.Schema == "" || ev.Table == "" {
		return
	}
	txn := eventTxnIdentity(ev.TxnKey, seq)
	switch ev.KeyStatus {
	case model.KeyStatusNoPK:
		return
	case model.KeyStatusHasPK:
		a.observeKeys(ev, txn)
	default:
		// The binlog could not name the key; a definition can, and the report
		// says so (ADR 0032). key_status and the no-key alert stay metadata-only.
		if !ev.RowKeysFromSchema || (len(ev.RowKeys) == 0 && ev.FastPKs.Prefix == "") {
			a.noteUnavailable(ev.Schema, ev.Table, model.HotRowReasonMetadata)
			return
		}
		a.observeKeys(ev, txn)
	}
}

// hotRowSource names where one ranked key's identity came from. A key the
// binlog also answered stays unmarked: the definition did not supply it.
func hotRowSource(acc *hotAcc) string {
	if acc.schemaTouches > 0 && acc.schemaTouches == acc.touches {
		return model.HotRowKeySourceSchemaFile
	}
	return ""
}

// observeKeys ranks every key an event carries, noting a table whose images
// did not carry the key columns.
func (a *hotRowAggregator) observeKeys(ev *model.NormalizedEvent, txn txnIdentity) {
	added := 0
	for _, key := range ev.RowKeys {
		if key == "" {
			continue
		}
		a.observe(ev, hotTextKey(ev.Schema, ev.Table, key), txn)
		added++
	}
	for _, value := range ev.FastPKs.Values {
		key := hotKey{schema: ev.Schema, table: ev.Table, pk: ev.FastPKs.Prefix, value: value, mode: hotKeyUint}
		if ev.FastPKs.Signed && int64(value) < 0 {
			key.mode = hotKeyNegative
		}
		a.observe(ev, key, txn)
		added++
	}
	if added == 0 {
		a.noteUnavailable(ev.Schema, ev.Table, model.HotRowReasonValues)
	} else {
		a.clearUnavailable(ev.Schema, ev.Table)
	}
}

func (a *hotRowAggregator) observe(ev *model.NormalizedEvent, key hotKey, txn txnIdentity) {
	cand := hotTouch{at: ev.Timestamp, gtid: ev.TxnGTID, sid: ev.TxnGTIDSID, gno: ev.TxnGTIDGNO,
		file: ev.TxnStartPath, pos: ev.TxnStartPos, txn: txn, fromSchema: ev.RowKeysFromSchema}
	a.observeTouch(key, cand)
}

type hotTouch struct {
	at              time.Time
	gtid, sid, file string
	gno, pos        int64
	txn             txnIdentity
	fromSchema      bool
}

func (a *hotRowAggregator) observeTouch(key hotKey, ev hotTouch) {
	if acc, ok := a.byKey[key]; ok {
		if ev.fromSchema {
			acc.schemaTouches++
		}
		acc.touches++
		if ev.txn == (txnIdentity{}) || !ev.txn.equal(acc.lastTxn) {
			acc.txns++
			acc.lastTxn = ev.txn
		}
		acc.lastAt = ev.at
		acc.lastGTID, acc.lastGTIDSID, acc.lastGTIDGNO = ev.gtid, ev.sid, ev.gno
		acc.lastFile, acc.lastPos = ev.file, ev.pos
		heap.Fix(&a.items, acc.heapIdx)
		return
	}
	acc := &hotAcc{
		key: key, touches: 1, txns: 1, lastTxn: ev.txn,
		firstAt: ev.at, lastAt: ev.at,
		firstGTID: ev.gtid, firstGTIDSID: ev.sid, firstGTIDGNO: ev.gno,
		lastGTID: ev.gtid, lastGTIDSID: ev.sid, lastGTIDGNO: ev.gno,
		firstFile: ev.file, lastFile: ev.file, firstPos: ev.pos, lastPos: ev.pos,
	}
	if ev.fromSchema {
		acc.schemaTouches = 1
	}
	if len(a.byKey) < a.limit {
		a.byKey[key] = acc
		heap.Push(&a.items, acc)
		return
	}
	a.overflow = true
	// Every replacement deletes a key and inserts one. The map's tombstones
	// make it grow (about 1MB by 100k replacements at limit 8192) although it
	// never holds more than limit keys, so rebuild it now and then.
	// Lookups and Snapshot (which sorts) do not depend on map layout.
	a.evictions++
	if a.evictions%a.limit == 0 {
		fresh := make(map[hotKey]*hotAcc, a.limit)
		for k, v := range a.byKey {
			fresh[k] = v
		}
		a.byKey = fresh
	}
	victim := a.items[0]
	delete(a.byKey, victim.key)
	acc.touches = victim.touches + 1
	acc.inherited = victim.touches
	*victim = *acc
	victim.heapIdx = 0
	a.byKey[key] = victim
	heap.Fix(&a.items, 0)
}

// hotGTIDText formats a compact GTID for the snapshot only.
func hotGTIDText(text, sid string, gno int64) string {
	if text == "" && sid != "" {
		return model.GTIDText(sid, gno)
	}
	return text
}

func (a *hotRowAggregator) noteUnavailable(schema, table, reason string) {
	id := newTableIdentity(schema, table)
	if _, ok := a.ranked[id]; ok {
		return
	}
	if _, ok := a.unavailable[id]; ok {
		return
	}
	a.unavailable[id] = model.HotRowGap{Schema: schema, Table: table, Reason: reason}
}

func (a *hotRowAggregator) clearUnavailable(schema, table string) {
	id := newTableIdentity(schema, table)
	a.ranked[id] = struct{}{}
	delete(a.unavailable, id)
}

func (a *hotRowAggregator) Snapshot() model.HotRowReport {
	if a == nil {
		return model.HotRowReport{TrackLimit: HotRowTrackLimit}
	}
	rows := make([]model.HotRow, 0, len(a.byKey))
	for _, acc := range a.byKey {
		rows = append(rows, model.HotRow{
			Schema:       acc.key.schema,
			Table:        acc.key.table,
			PrimaryKey:   acc.key.text(),
			Touches:      acc.touches,
			Transactions: acc.txns,
			FirstTime:    acc.firstAt,
			LastTime:     acc.lastAt,
			FirstGTID:    hotGTIDText(acc.firstGTID, acc.firstGTIDSID, acc.firstGTIDGNO),
			FirstFile:    acc.firstFile,
			FirstPos:     acc.firstPos,
			LastGTID:     hotGTIDText(acc.lastGTID, acc.lastGTIDSID, acc.lastGTIDGNO),
			LastFile:     acc.lastFile,
			LastPos:      acc.lastPos,
			Approximate:  acc.inherited > 0,
			KeySource:    hotRowSource(acc),
		})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Touches != rows[j].Touches {
			return rows[i].Touches > rows[j].Touches
		}
		if rows[i].Transactions != rows[j].Transactions {
			return rows[i].Transactions > rows[j].Transactions
		}
		if rows[i].Schema != rows[j].Schema {
			return rows[i].Schema < rows[j].Schema
		}
		if rows[i].Table != rows[j].Table {
			return rows[i].Table < rows[j].Table
		}
		return rows[i].PrimaryKey < rows[j].PrimaryKey
	})
	gaps := make([]model.HotRowGap, 0, len(a.unavailable))
	for _, gap := range a.unavailable {
		gaps = append(gaps, gap)
	}
	sort.Slice(gaps, func(i, j int) bool {
		if gaps[i].Schema != gaps[j].Schema {
			return gaps[i].Schema < gaps[j].Schema
		}
		return gaps[i].Table < gaps[j].Table
	})
	// A run states one source only when every ranked key came from the
	// definition; a mixed window marks the rows instead (ADR 0032).
	keySource := ""
	if len(rows) > 0 {
		keySource = model.HotRowKeySourceSchemaFile
		for _, row := range rows {
			if row.KeySource != model.HotRowKeySourceSchemaFile {
				keySource = ""
				break
			}
		}
	}
	return model.HotRowReport{
		Rows:        rows,
		Unavailable: gaps,
		TrackLimit:  a.limit,
		Overflow:    a.overflow,
		KeySource:   keySource,
	}
}
