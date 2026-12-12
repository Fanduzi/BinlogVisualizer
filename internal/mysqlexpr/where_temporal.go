// Package mysqlexpr: temporal parsing and comparison for --where.
package mysqlexpr

type mysqlDateTime struct {
	year  int
	month int
	day   int
	hour  int
	min   int
	sec   int
	usec  int
}

func isTemporalBase(base string) bool {
	switch base {
	case "date", "datetime", "timestamp", "time":
		return true
	default:
		return false
	}
}

// compareTemporal compares DATE, DATETIME, TIMESTAMP, and TIME columns against
// temporal peers or string literals using MySQL temporal order. Unparseable or
// ambiguous literals return ok=false (unknown) and never fall back to lexical order.
func compareTemporal(l, r GenVal) (int, bool) {
	if l.kind != genText || r.kind != genText || !l.decoded || !r.decoded {
		return 0, false
	}
	if l.charset == "binary" || r.charset == "binary" {
		return 0, false
	}
	if l.base == "time" || r.base == "time" {
		other := r.base
		if r.base == "time" {
			other = l.base
		}
		if other == "date" || other == "datetime" || other == "timestamp" {
			return 0, false
		}
		lt, ok1 := parseMySQLTime(l.text)
		rt, ok2 := parseMySQLTime(r.text)
		if !ok1 || !ok2 {
			return 0, false
		}
		return cmpInt64(lt, rt), true
	}
	if l.base == "timestamp" || r.base == "timestamp" {
		// Comparing a UTC TIMESTAMP column against a wall-clock DATE/DATETIME
		// column depends on the source session's time_zone.
		if (l.base == "timestamp" && (r.base == "date" || r.base == "datetime")) ||
			(r.base == "timestamp" && (l.base == "date" || l.base == "datetime")) {
			return 0, false
		}
	}
	ld, ok1 := parseMySQLDateTime(l.text)
	rd, ok2 := parseMySQLDateTime(r.text)
	if !ok1 || !ok2 {
		return 0, false
	}
	return cmpMySQLDateTime(ld, rd), true
}

// parseMySQLDateTime parses unambiguous MySQL DATE/DATETIME/TIMESTAMP text:
// 4-digit year, 1-2 digit month and day separated by '-', '/', or '.', and an
// optional ' ' or 'T' time part HH:MM:SS[.ffffff]. Two-digit years, zero dates,
// invalid calendar dates, timezone suffixes, and fractions past 6 digits are declined.
func parseMySQLDateTime(raw string) (mysqlDateTime, bool) {
	s := trimASCIISpace(raw)
	if len(s) == 0 {
		return mysqlDateTime{}, false
	}
	year, i, ok := readDigits(s, 0, 4, 4)
	if !ok || year < 1 || year > 9999 || i >= len(s) || !isDateSep(s[i]) {
		return mysqlDateTime{}, false
	}
	i++
	month, i, ok := readDigits(s, i, 1, 2)
	if !ok || month < 1 || month > 12 || i >= len(s) || !isDateSep(s[i]) {
		return mysqlDateTime{}, false
	}
	i++
	day, i, ok := readDigits(s, i, 1, 2)
	if !ok || day < 1 || day > daysInMonth(year, month) {
		return mysqlDateTime{}, false
	}
	dt := mysqlDateTime{year: year, month: month, day: day}
	if i == len(s) {
		return dt, true
	}
	switch s[i] {
	case 'T', 't':
		i++
	case ' ':
		for i < len(s) && s[i] == ' ' {
			i++
		}
	default:
		return mysqlDateTime{}, false
	}
	hour, i, ok := readDigits(s, i, 1, 2)
	if !ok || hour < 0 || hour > 23 || i >= len(s) || s[i] != ':' {
		return mysqlDateTime{}, false
	}
	i++
	minute, i, ok := readDigits(s, i, 1, 2)
	if !ok || minute < 0 || minute > 59 || i >= len(s) || s[i] != ':' {
		return mysqlDateTime{}, false
	}
	i++
	sec, i, ok := readDigits(s, i, 1, 2)
	if !ok || sec < 0 || sec > 59 {
		return mysqlDateTime{}, false
	}
	usec, i, ok := parseFractionMicros(s, i)
	if !ok || i != len(s) {
		return mysqlDateTime{}, false
	}
	dt.hour, dt.min, dt.sec, dt.usec = hour, minute, sec, usec
	return dt, true
}

// parseMySQLTime parses MySQL TIME strings into signed microseconds:
// [-][D ]HH:MM[:SS[.ffffff]] within MySQL's [-838:59:59, 838:59:59] range.
// Compact colon-less numbers and trailing characters are declined as unknown.
func parseMySQLTime(raw string) (int64, bool) {
	s := trimASCIISpace(raw)
	if len(s) == 0 {
		return 0, false
	}
	i := 0
	neg := false
	if s[i] == '-' {
		neg = true
		i++
	}
	dayStart := i
	first, next, ok := readDigits(s, i, 1, 3)
	if !ok || next >= len(s) {
		return 0, false
	}
	days, hours := 0, first
	i = next
	if s[i] == ' ' {
		if next-dayStart > 2 || first > 34 {
			return 0, false
		}
		days = first
		for i < len(s) && s[i] == ' ' {
			i++
		}
		hours, i, ok = readDigits(s, i, 1, 2)
		if !ok || hours > 23 || i >= len(s) {
			return 0, false
		}
	}
	if s[i] != ':' {
		return 0, false
	}
	i++
	minute, i, ok := readDigits(s, i, 1, 2)
	if !ok || minute > 59 {
		return 0, false
	}
	sec, usec := 0, 0
	if i < len(s) {
		if s[i] != ':' {
			return 0, false
		}
		i++
		sec, i, ok = readDigits(s, i, 1, 2)
		if !ok || sec > 59 {
			return 0, false
		}
		usec, i, ok = parseFractionMicros(s, i)
		if !ok {
			return 0, false
		}
	}
	if i != len(s) {
		return 0, false
	}
	totalHours := days*24 + hours
	if totalHours > 838 || (totalHours == 838 && minute == 59 && sec == 59 && usec > 0) {
		return 0, false
	}
	total := ((int64(totalHours)*3600+int64(minute)*60+int64(sec))*1_000_000 + int64(usec))
	if neg {
		total = -total
	}
	return total, true
}

func readDigits(s string, start, minDigits, maxDigits int) (val, next int, ok bool) {
	i := start
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		if i-start >= maxDigits {
			return 0, start, false
		}
		val = val*10 + int(s[i]-'0')
		i++
	}
	if i-start < minDigits {
		return 0, start, false
	}
	return val, i, true
}

func parseFractionMicros(s string, i int) (usec, next int, ok bool) {
	if i >= len(s) {
		return 0, i, true
	}
	if s[i] != '.' {
		return 0, i, false
	}
	i++
	start := i
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		if i-start >= 6 {
			return 0, start, false
		}
		usec = usec*10 + int(s[i]-'0')
		i++
	}
	n := i - start
	if n == 0 {
		return 0, start, false
	}
	for n < 6 {
		usec *= 10
		n++
	}
	return usec, i, true
}

func isDateSep(b byte) bool {
	return b == '-' || b == '/' || b == '.'
}

func daysInMonth(year, month int) int {
	switch month {
	case 4, 6, 9, 11:
		return 30
	case 2:
		if year%4 == 0 && (year%100 != 0 || year%400 == 0) {
			return 29
		}
		return 28
	default:
		return 31
	}
}

func cmpMySQLDateTime(a, b mysqlDateTime) int {
	for _, pair := range [7][2]int{
		{a.year, b.year},
		{a.month, b.month},
		{a.day, b.day},
		{a.hour, b.hour},
		{a.min, b.min},
		{a.sec, b.sec},
		{a.usec, b.usec},
	} {
		if pair[0] < pair[1] {
			return -1
		}
		if pair[0] > pair[1] {
			return 1
		}
	}
	return 0
}

func cmpInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}
