package compare

import "binlogviz/internal/jsonschema"

// JSONSchema is the schema of compare --format json. schema_version is added
// by jsonout.Marshal and is not a field of CompareResult.
func JSONSchema() ([]byte, error) {
	return jsonschema.Versioned(CompareResult{}, "compare", "schema_version", SchemaVersion)
}
