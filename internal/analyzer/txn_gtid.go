package analyzer

import "binlogviz/internal/model"

// The engine keeps an untagged MySQL GTID as its two parts and formats it when
// a report, a selector, or a comparison needs the text (ADR 0033).

func eventHasGTID(ev *model.NormalizedEvent) bool {
	return ev.GTID != "" || ev.GTIDSID != ""
}

func (t *inFlightTxn) hasGTID() bool {
	return t != nil && (t.gtid != "" || t.gtidSID != "")
}

// gtidString is the group's GTID text. It formats and caches the pair once.
func (t *inFlightTxn) gtidString() string {
	if t.gtid == "" && t.gtidSID != "" {
		t.gtid = model.GTIDText(t.gtidSID, t.gtidGNO)
	}
	return t.gtid
}

// holdsGTID reports whether the group's identity is the given one. An empty
// identity names no group, matching no GTID case.
func (t *inFlightTxn) holdsGTID(text, sid string, gno int64) bool {
	switch {
	case text == "" && sid == "":
		return false
	case text != "":
		return t.gtidString() == text
	case t.gtid != "":
		return t.gtid == model.GTIDText(sid, gno)
	default:
		return t.gtidSID == sid && t.gtidGNO == gno
	}
}

// qualifiedTable interns "schema.table" once per table, so a row event does not
// allocate a map key. The last name is checked first: rows arrive in runs on
// one table.
func (b *TransactionBuilder) qualifiedTable(schema, table string) string {
	if b.lastTable.schema == schema && b.lastTable.table == table {
		return b.lastName
	}
	id := tableIdentity{schema: schema, table: table}
	name, ok := b.tableNames[id]
	if !ok {
		name = schema + "." + table
		b.tableNames[id] = name
	}
	b.lastTable, b.lastName = id, name
	return name
}
