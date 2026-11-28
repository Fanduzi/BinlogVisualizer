// Package analyzer keeps internal table identities allocation-light until final model projection.
package analyzer

type tableIdentity struct {
	schema string
	table  string
}

func newTableIdentity(schema, table string) tableIdentity {
	return tableIdentity{schema: schema, table: table}
}

func (k tableIdentity) String() string {
	if k.schema == "" {
		return k.table
	}
	if k.table == "" {
		return k.schema
	}
	return k.schema + "." + k.table
}
