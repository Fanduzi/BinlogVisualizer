package trend

import "binlogviz/internal/jsonschema"

// JSONSchema is the schema of trend --format json. schema_version is added
// by jsonout.Marshal and is not a field of Result.
func JSONSchema() ([]byte, error) {
	return jsonschema.Versioned(Result{}, "trend", "schema_version", SchemaVersion)
}
