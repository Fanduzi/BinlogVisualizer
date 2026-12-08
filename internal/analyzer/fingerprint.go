// Package analyzer normalizes Rows_query statement text into fingerprints and
// folds per-transaction statement evidence into workload-level groups.
package analyzer

import (
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
	"unsafe"

	"binlogviz/internal/model"
)

// fingerprintTrackLimit caps distinct fingerprint groups per report. It follows
// the HotRowTrackLimit precedent: an unbounded distinct-key map gets an explicit
// cap plus an overflow count instead of unbounded growth.
const fingerprintTrackLimit = 8192

const (
	fpLiteral = "?"
	fpGroup   = "(?)"
)

// fingerprintKeywords fold to lowercase when they appear as unquoted words.
// Deliberately scoped to DML vocabulary; anything else keeps source case.
var fingerprintKeywords = map[string]struct{}{
	// statement verbs and clauses
	"select": {}, "insert": {}, "update": {}, "delete": {}, "replace": {},
	"load": {}, "data": {}, "infile": {}, "into": {}, "outfile": {}, "dumpfile": {},
	"from": {}, "where": {}, "set": {}, "values": {}, "on": {}, "duplicate": {},
	"key": {}, "as": {}, "ignore": {}, "delayed": {}, "low_priority": {},
	"high_priority": {}, "concurrent": {}, "local": {}, "straight_join": {},
	"lock": {}, "share": {}, "mode": {}, "for": {}, "using": {},
	// boolean and condition words
	"and": {}, "or": {}, "not": {}, "xor": {}, "is": {}, "in": {}, "between": {},
	"like": {}, "rlike": {}, "regexp": {}, "sounds": {}, "null": {}, "exists": {},
	"case": {}, "when": {}, "then": {}, "else": {}, "end": {}, "if": {},
	"true": {}, "false": {}, "unknown": {},
	// projection and ordering
	"join": {}, "inner": {}, "left": {}, "right": {}, "outer": {}, "cross": {},
	"group": {}, "by": {}, "order": {}, "limit": {}, "offset": {}, "having": {},
	"union": {}, "all": {}, "distinct": {}, "distinctrow": {}, "asc": {},
	"desc": {}, "procedure": {}, "handler": {},
	// literal prefixes and interval units
	"date": {}, "time": {}, "timestamp": {}, "interval": {}, "day": {},
	"hour": {}, "minute": {}, "second": {}, "month": {}, "year": {},
	"week": {}, "quarter": {}, "microsecond": {}, "day_hour": {},
	"day_minute": {}, "day_second": {}, "day_microsecond": {},
	"hour_minute": {}, "hour_second": {}, "hour_microsecond": {},
	"minute_second": {}, "minute_microsecond": {}, "second_microsecond": {},
	"year_month": {},
}

type fpToken struct {
	text  string
	kind  fpKind
	lower bool
}

type fpKind struct {
	punct           byte
	word, kw        bool
	group, literal  bool
	commaAfterGroup bool
}

type fpFrame struct {
	start       int
	prev        fpKind
	content     bool
	collapsible bool
}

type fpNormalizer struct {
	out    []byte
	frames []fpFrame
	used   int
	depth  int
	prev   fpKind
	// fastLists skips a parenthesized list that would collapse to one literal
	// group anyway, so a long VALUES or IN list costs one scan, not one token
	// per value. A differential test pins it to the token-by-token output.
	fastLists bool
}

// FingerprintSQL normalizes Rows_query text for grouping. It replaces literals,
// folds keywords, and preserves identifier case.
func FingerprintSQL(sql string, memos ...*fingerprintMemo) string {
	var memo *fingerprintMemo
	if len(memos) > 0 {
		memo = memos[0]
	}
	if len(sql) > 256 {
		return fingerprintLongSQL(sql, memo)
	}
	var buf [4096]byte
	var frames [256]fpFrame
	p := fpNormalizer{out: buf[:], frames: frames[:], fastLists: true}
	return p.normalize(sql, memo)
}

// fingerprintLongSQL keeps the scratch and frame buffers on the memo, so a
// repeated multi-row statement costs no allocation and no stack zeroing.
func fingerprintLongSQL(sql string, memo *fingerprintMemo) string {
	if memo == nil {
		var buf [3 * model.MaxStoredSQLBytes]byte
		var frames [model.MaxStoredSQLBytes]fpFrame
		p := fpNormalizer{out: buf[:], frames: frames[:], fastLists: true}
		return p.normalize(sql, nil)
	}
	if memo.scratch == nil {
		memo.scratch = make([]byte, model.MaxStoredSQLBytes)
		memo.frames = make([]fpFrame, 16)
	}
	p := fpNormalizer{out: memo.scratch, frames: memo.frames, fastLists: true}
	out := p.normalize(sql, memo)
	memo.scratch, memo.frames = p.out, p.frames
	return out
}

func (p *fpNormalizer) normalize(sql string, memo *fingerprintMemo) string {
	for i := 0; i < len(sql); {
		if p.fastLists && sql[i] == '(' {
			if end, ok := scanLiteralList(sql, i); ok {
				p.literalGroup(sql, i, end)
				i = end
				continue
			}
		}
		var tok fpToken
		tok, i = scanFingerprintToken(sql, i)
		switch tok.kind.punct {
		case '(':
			p.openParen(tok)
		case ')':
			p.closeParen(tok)
		default:
			if tok.text != "" || tok.kind.word {
				p.noteContent(tok.kind.literal)
				p.emit(tok)
			}
		}
	}
	return memo.intern(p.out[:p.used])
}

func scanFingerprintToken(sql string, i int) (fpToken, int) {
	c := sql[i]
	literal := fpToken{text: fpLiteral, kind: fpKind{word: true, literal: true}}
	switch {
	case isFPSpace(c) || c == ';':
		return fpToken{}, i + 1
	case c == '-' && i+1 < len(sql) && sql[i+1] == '-' && (i+2 >= len(sql) || isFPSpace(sql[i+2])):
		return fpToken{}, fpSkipToNewline(sql, i+2)
	case c == '#':
		return fpToken{}, fpSkipToNewline(sql, i+1)
	case c == '/' && i+1 < len(sql) && sql[i+1] == '*':
		return fpToken{}, fpSkipBlockComment(sql, i+2)
	case c == '\'' || c == '"':
		return literal, fpSkipQuoted(sql, i, c)
	case c == '`':
		ident, end := fpScanBacktick(sql, i)
		return fpTextToken(ident, true), end
	case c == '?':
		return literal, i + 1
	case c == '*':
		return fpTextToken("*", true), i + 1
	case c == '%' && i+1 < len(sql) && sql[i+1] == 's':
		return literal, i + 2
	case c == ':' && i+1 < len(sql) && isFPIdentStart(sql[i+1]):
		return literal, fpIdentEnd(sql, i+2)
	case isFPLiteralPrefix(sql, i):
		return literal, fpSkipQuoted(sql, i+1, '\'')
	case isFPDigit(c) || (c == '.' && i+1 < len(sql) && isFPDigit(sql[i+1])):
		end, ident := fpScanNumber(sql, i)
		if ident {
			return fpTextToken(sql[i:end], true), end
		}
		return literal, end
	case isFPIdentStart(c):
		end := fpIdentEnd(sql, i+1)
		return fpWordToken(sql[i:end], end < len(sql) && sql[end] == '('), end
	default:
		return fpTextToken(sql[i:i+1], false), i + 1
	}
}

func fpIdentEnd(sql string, i int) int {
	for i < len(sql) && isFPIdentPart(sql[i]) {
		i++
	}
	return i
}

func fpTextToken(text string, word bool) fpToken {
	kind := fpKind{word: word, group: text == fpGroup}
	if len(text) == 1 {
		kind.punct = text[0]
	}
	switch text {
	case fpLiteral, fpGroup, "null", ",", "-", "+":
		kind.literal = true
	}
	return fpToken{text: text, kind: kind}
}

func fpWordToken(word string, function bool) fpToken {
	if _, ok := fingerprintKeywords[word]; ok {
		return fpToken{text: word, kind: fpKind{word: true, kw: true, literal: word == "null"}}
	}
	// Each rune can occupy up to three times as many bytes before case folding.
	const longestKeyword = len("second_microsecond")
	if len(word) <= 3*longestKeyword {
		var buf [9 * longestKeyword]byte
		lower := buf[:len(word)]
		if !fpLowerASCII(lower, word) {
			lower = fpAppendLower(buf[:0], word)
		}
		if _, ok := fingerprintKeywords[string(lower)]; ok {
			return fpToken{text: word, kind: fpKind{word: true, kw: true, literal: string(lower) == "null"}, lower: true}
		}
	}
	return fpToken{text: word, kind: fpKind{word: true}, lower: function}
}

// fpLowerASCII lowercases ASCII letters into dst and reports whether word was
// pure ASCII. Bytes above 0x7f need unicode.ToLower, so they take the rune path.
func fpLowerASCII(dst []byte, word string) bool {
	for i := 0; i < len(word); i++ {
		c := word[i]
		if c >= 0x80 {
			return false
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst[i] = c
	}
	return true
}

func fpAppendLower(dst []byte, word string) []byte {
	for _, r := range word {
		dst = utf8.AppendRune(dst, unicode.ToLower(r))
	}
	return dst
}

func (p *fpNormalizer) openParen(tok fpToken) {
	if p.depth == len(p.frames) {
		frames := make([]fpFrame, 2*len(p.frames))
		copy(frames, p.frames)
		p.frames = frames
	}
	p.frames[p.depth] = fpFrame{start: p.used, prev: p.prev, collapsible: true}
	p.depth++
	p.emit(tok)
}

func (p *fpNormalizer) closeParen(tok fpToken) {
	if p.depth == 0 {
		p.emit(tok)
		return
	}
	p.depth--
	frame := p.frames[p.depth]
	p.noteContent(frame.collapsible && frame.content)
	if frame.collapsible && frame.content {
		p.used, p.prev = frame.start, frame.prev
		tok = fpTextToken(fpGroup, true)
	}
	p.emit(tok)
}

func (p *fpNormalizer) noteContent(literal bool) {
	if p.depth != 0 {
		frame := &p.frames[p.depth-1]
		frame.content = true
		frame.collapsible = frame.collapsible && literal
	}
}

func (p *fpNormalizer) emit(tok fpToken) {
	if tok.kind.group && p.prev.commaAfterGroup {
		// Commas have a one-byte representation, including a quoted comma.
		p.used--
		p.prev = fpKind{word: true, group: true, literal: true}
		return
	}
	if fpNeedsSpace(p.prev, tok.kind) {
		p.reserve(1)[0] = ' '
	}
	if tok.lower {
		p.appendLower(tok.text)
	} else {
		copy(p.reserve(len(tok.text)), tok.text)
	}
	tok.kind.commaAfterGroup = tok.kind.punct == ',' && p.prev.group
	p.prev = tok.kind
}

func (p *fpNormalizer) reserve(size int) []byte {
	start := p.used
	p.used += size
	if p.used > len(p.out) {
		out := make([]byte, max(2*len(p.out), p.used))
		copy(out, p.out[:start])
		p.out = out
	}
	return p.out[start:p.used]
}

// appendLower folds one identifier to lowercase. ASCII stays one byte per
// byte; a non-ASCII rune can change length, so that token restarts on the
// rune path with the ASCII prefix discarded.
func (p *fpNormalizer) appendLower(text string) {
	start := p.used
	if fpLowerASCII(p.reserve(len(text)), text) {
		return
	}
	p.used = start
	for _, r := range text {
		lower := unicode.ToLower(r)
		utf8.EncodeRune(p.reserve(utf8.RuneLen(lower)), lower)
	}
}

func fpNeedsSpace(prev, cur fpKind) bool {
	switch cur.punct {
	case ',', ')', '.', ':':
		return false
	}
	switch prev.punct {
	case '(', '.', ':', '-', '+', '~', '/', '=', '<', '>', '!', '|', '&', '^', '%':
		return false
	}
	if cur.punct == '(' {
		return prev.kw
	}
	return cur.word && (prev.word || prev.punct == ')' || prev.punct == ',')
}

func isFPSpace(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', '\f', '\v':
		return true
	}
	return false
}

func isFPDigit(c byte) bool { return c >= '0' && c <= '9' }

func isFPAlpha(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// isFPIdentStart treats non-ASCII bytes as identifier characters so multibyte
// table names survive as opaque identifiers instead of splitting.
func isFPIdentStart(c byte) bool {
	return isFPAlpha(c) || c == '_' || c == '$' || c >= 0x80
}

func isFPIdentPart(c byte) bool {
	return isFPIdentStart(c) || isFPDigit(c)
}

// isFPLiteralPrefix reports a literal prefix run like x'..', b'..', n'..'.
func isFPLiteralPrefix(sql string, i int) bool {
	c := sql[i]
	return (c == 'x' || c == 'X' || c == 'b' || c == 'B' || c == 'n' || c == 'N') && i+1 < len(sql) && sql[i+1] == '\''
}

func fpSkipToNewline(sql string, i int) int {
	for i < len(sql) && sql[i] != '\n' {
		i++
	}
	return i
}

func fpSkipBlockComment(sql string, i int) int {
	end := strings.Index(sql[i:], "*/")
	if end < 0 {
		return len(sql)
	}
	return i + end + 2
}

// fpSkipQuoted consumes a single- or double-quoted string starting at the
// opening quote. Both backslash escapes and doubled-quote escapes are honored;
// an unterminated literal consumes to end of input.
func fpSkipQuoted(sql string, i int, q byte) int {
	i++
	for i < len(sql) {
		c := sql[i]
		if c == '\\' && i+1 < len(sql) {
			i += 2
			continue
		}
		if c == q {
			if i+1 < len(sql) && sql[i+1] == q {
				i += 2
				continue
			}
			return i + 1
		}
		i++
	}
	return len(sql)
}

// fpScanBacktick consumes a backtick-quoted identifier (doubled backtick is an
// escaped literal backtick) and returns the name without the quotes.
func fpScanBacktick(sql string, i int) (string, int) {
	i++
	start := i
	for i < len(sql) {
		if sql[i] == '`' {
			if i+1 < len(sql) && sql[i+1] == '`' {
				i += 2
				continue
			}
			return sql[start:i], i + 1
		}
		i++
	}
	return sql[start:], len(sql)
}

// fpScanNumber consumes a numeric token. If the numeric run is followed
// directly by identifier characters the whole token is a digit-leading
// identifier (2fa_codes) and reported as one.
func fpScanNumber(sql string, i int) (end int, ident bool) {
	n := len(sql)
	if sql[i] == '0' && i+1 < n && (sql[i+1] == 'x' || sql[i+1] == 'X' || sql[i+1] == 'b' || sql[i+1] == 'B') {
		j := i + 2
		for j < n && isFPIdentPart(sql[j]) {
			j++
		}
		if j == i+2 {
			// 0x with no digits: the 0 is a literal, x starts an identifier.
			return i + 1, false
		}
		if fpDigitsOnly(sql[i+2:j], sql[i+1]) {
			return j, false
		}
		return j, true
	}
	j := i
	for j < n && isFPDigit(sql[j]) {
		j++
	}
	if j < n && sql[j] == '.' {
		j++
		for j < n && isFPDigit(sql[j]) {
			j++
		}
	}
	if j < n && (sql[j] == 'e' || sql[j] == 'E') {
		k := j + 1
		if k < n && (sql[k] == '+' || sql[k] == '-') {
			k++
		}
		if k < n && isFPDigit(sql[k]) {
			for k < n && isFPDigit(sql[k]) {
				k++
			}
			j = k
		}
	}
	if j < n && isFPIdentPart(sql[j]) {
		for j < n && isFPIdentPart(sql[j]) {
			j++
		}
		return j, true
	}
	return j, false
}

func fpDigitsOnly(run string, prefix byte) bool {
	for i := 0; i < len(run); i++ {
		c := run[i]
		if prefix == 'x' || prefix == 'X' {
			if isFPDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') {
				continue
			}
			return false
		}
		if c != '0' && c != '1' {
			return false
		}
	}
	return len(run) > 0
}

// fingerprintMemo interns normalized templates within the report's tracking
// limit. Scratch and frames are reused across calls, so a long statement costs no
// allocation once the memo has grown to fit it.
type fingerprintMemo struct {
	groups  map[uint64][]string
	scratch []byte
	frames  []fpFrame
}

func (m *fingerprintMemo) intern(out []byte) string {
	if m == nil || len(out) == 0 {
		return string(out)
	}
	hash := fpHash(out)
	for _, key := range m.groups[hash] {
		if key == string(out) {
			return key
		}
	}
	key := string(out)
	if len(m.groups) < fingerprintTrackLimit {
		m.groups[hash] = append(m.groups[hash], key)
	}
	return key
}

func fpHash(out []byte) uint64 {
	hash := uint64(14695981039346656037)
	for _, c := range out {
		hash = (hash ^ uint64(c)) * 1099511628211
	}
	return hash
}

func (b *TransactionBuilder) fingerprintSQL(sql string) string {
	if b.fingerprints == nil {
		b.fingerprints = &fingerprintMemo{groups: make(map[uint64][]string)}
	}
	return FingerprintSQL(sql, b.fingerprints)
}

// fingerprintBytes reads mapped SQL in place. The bytes are a read-only
// mapping that outlives the call, and the interned result is a copy.
func (b *TransactionBuilder) fingerprintBytes(raw []byte) string {
	if b.fingerprints == nil {
		b.fingerprints = &fingerprintMemo{groups: make(map[uint64][]string)}
	}
	if len(raw) == 0 {
		return ""
	}
	return FingerprintSQL(unsafe.String(unsafe.SliceData(raw), len(raw)), b.fingerprints)
}

func (b *TransactionBuilder) fingerprintStatement(sql string, raw []byte) string {
	if sql == "" && raw != nil {
		return b.fingerprintBytes(raw)
	}
	return b.fingerprintSQL(sql)
}

// recordStatementOccurrence folds the retained Rows_query statement into
// per-transaction fingerprint evidence. The same scoping rules as
// retainedQuerySQL apply: only inside-window retained row events merge, and a
// statement cleared by a filtered event stops contributing (ADR 0026). One
// RetainedStatement is created per statement sequence — identical SQL under
// separate ROWS_QUERY events still counts as separate occurrences — then each
// row event attributes rows and tables to the latest occurrence.
func (b *TransactionBuilder) recordStatementOccurrence(ev *model.NormalizedEvent) {
	if b.current.querySQL == "" && b.current.rawSQL == nil {
		return
	}
	if b.current.emittedStmtSeq != b.current.stmtSeq {
		b.openStatement()
		b.current.emittedStmtSeq = b.current.stmtSeq
	}
	st := &b.current.stmts[len(b.current.stmts)-1]
	if ev.Schema != "" && ev.Table != "" {
		st.Tables[b.qualifiedTable(ev.Schema, ev.Table)] += ev.RowCount
	}
	st.Rows += ev.RowCount
}

// stmtSource keeps the SQL a statement sample is formatted from: the bounded
// text, or the mapped bytes copied only when a retained sample needs them.
type stmtSource struct {
	sql           string
	raw           []byte
	originalBytes int
}

func (s stmtSource) summary() string {
	if s.sql == "" && s.raw != nil {
		qc := model.NewQueryContext(string(s.raw))
		if qc == nil {
			return ""
		}
		return model.FormatQuerySummary(qc.SQL, qc.OriginalBytes)
	}
	return model.FormatQuerySummary(s.sql, s.originalBytes)
}

func (b *TransactionBuilder) openStatement() {
	t := b.current
	if t.stmts == nil {
		t.stmts, b.statementScratch = b.statementScratch, nil
		t.stmtSources, b.sourceScratch = b.sourceScratch, nil
	}
	i := len(t.stmts)
	if i == cap(t.stmts) {
		t.stmts = append(t.stmts, model.RetainedStatement{})
	} else {
		t.stmts = t.stmts[:i+1]
	}
	if t.stmts[i].Tables == nil {
		t.stmts[i].Tables = make(map[string]int, 1)
	}
	t.stmts[i].Fingerprint = b.fingerprintStatement(t.querySQL, t.rawSQL)
	t.stmtSources = append(t.stmtSources, stmtSource{sql: t.querySQL, raw: t.rawSQL, originalBytes: t.queryOriginalBytes})
}

func (b *TransactionBuilder) finishTransaction(txn model.Transaction) {
	txn.RetainedStatements = b.current.stmts
	d := b.current.details()
	if b.streaming {
		b.pending = append(b.pending, d)
	} else {
		txn = d.materialize(txn, exportTxnTables(d.tables))
		materializeQuerySummary(&txn)
		for i := range txn.RetainedStatements {
			txn.RetainedStatements[i].Sample = d.sources[i].summary()
		}
		b.recycleTxnMaps(d)
	}
	b.completed = append(b.completed, txn)
	b.scratch = inFlightTxn{}
}

func (b *TransactionBuilder) recycleCompleted() {
	for i := range b.completed {
		stmts := b.completed[i].RetainedStatements
		for j := range stmts {
			clear(stmts[j].Tables)
			stmts[j].Fingerprint, stmts[j].Rows = "", 0
		}
		if cap(stmts) > cap(b.statementScratch) {
			b.statementScratch = stmts[:0]
		}
		sources := b.pending[i].sources
		clear(sources)
		if cap(sources) > cap(b.sourceScratch) {
			b.sourceScratch = sources[:0]
		}
		b.recycleTxnMaps(b.pending[i])
	}
	clear(b.completed)
	clear(b.pending)
	b.completed = b.completed[:0]
	b.pending = b.pending[:0]
}

// fingerprintGroup accumulates one normalized statement's workload evidence.
type fingerprintGroup struct {
	sample     string
	statements int
	rows       int
	tables     map[string]int
}

// consumeFingerprints folds one transaction's retained statement occurrences
// into the workload groups. It runs for every persisted transaction —
// including partial and unknown ones — because their rows already count in
// the workload total. A new fingerprint past the group cap increments the
// overflow counter instead of opening a group.
func (a *ReportAggregator) consumeFingerprints(txn *model.Transaction, sources []stmtSource) {
	if len(txn.RetainedStatements) == 0 {
		return
	}
	if a.fingerprints == nil {
		a.fingerprints = make(map[string]*fingerprintGroup)
	}
	for i := range txn.RetainedStatements {
		st := &txn.RetainedStatements[i]
		g := a.fingerprints[st.Fingerprint]
		if g == nil {
			if len(a.fingerprints) >= fingerprintTrackLimit {
				a.fingerprintOverflow++
				continue
			}
			g = &fingerprintGroup{tables: make(map[string]int, len(st.Tables))}
			a.fingerprintOrder = append(a.fingerprintOrder, st.Fingerprint)
			a.fingerprints[st.Fingerprint] = g
		}
		g.statements++
		g.rows += st.Rows
		if g.sample == "" {
			if len(sources) > 0 {
				g.sample = sources[i].summary()
			} else {
				g.sample = st.Sample
			}
		}
		for t, n := range st.Tables {
			g.tables[t] += n
		}
	}
}

// snapshotFingerprints returns groups ranked by rows, then statement count,
// then fingerprint text — the same deterministic style as the pattern sort.
func (a *ReportAggregator) snapshotFingerprints() []model.StatementFingerprint {
	if len(a.fingerprints) == 0 {
		return []model.StatementFingerprint{}
	}
	out := make([]model.StatementFingerprint, 0, len(a.fingerprints))
	for fp, g := range a.fingerprints {
		sf := model.StatementFingerprint{
			Fingerprint: fp,
			Sample:      g.sample,
			Statements:  g.statements,
			Rows:        g.rows,
			Tables:      cloneMapEnsureNonNil(g.tables),
		}
		if a.totalRows > 0 {
			sf.ShareOfRows = float64(sf.Rows) / float64(a.totalRows)
		}
		out = append(out, sf)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Rows != out[j].Rows {
			return out[i].Rows > out[j].Rows
		}
		if out[i].Statements != out[j].Statements {
			return out[i].Statements > out[j].Statements
		}
		return out[i].Fingerprint < out[j].Fingerprint
	})
	return out
}
