package jsonschema

import (
	"bytes"
	"encoding/json"
	"testing"

	santhosh "github.com/santhosh-tekuri/jsonschema/v6"
)

type sample struct {
	Name    string         `json:"name"`
	Count   int            `json:"count"`
	Labels  []string       `json:"labels,omitempty"`
	Extra   map[string]int `json:"extra,omitempty"`
	Note    *string        `json:"note,omitempty"`
	Missing []int          `json:"missing"`
}

func TestSchemaMatchesEncodingAndRejectsDrift(t *testing.T) {
	doc, err := Of(sample{})
	if err != nil {
		t.Fatal(err)
	}
	if err := AddVersion(doc, "schema_version", 1); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(sample{Name: "a", Count: 2, Missing: nil})
	if err != nil {
		t.Fatal(err)
	}
	var inst map[string]any
	if err := json.Unmarshal(raw, &inst); err != nil {
		t.Fatal(err)
	}
	inst["schema_version"] = 1
	if err := validateDoc(t, doc, inst); err != nil {
		t.Fatal(err)
	}

	dropped := cloneMap(doc)
	props := cloneMap(dropped["properties"].(map[string]any))
	delete(props, "name")
	dropped["properties"] = props
	if err := validateDoc(t, dropped, inst); err == nil {
		t.Fatal("dropping a property the object emits must fail")
	}

	inst["other"] = true
	if err := validateDoc(t, doc, inst); err == nil {
		t.Fatal("a field the schema does not name must fail")
	}
}

func TestOmitsEmptyRequired(t *testing.T) {
	type actor struct {
		User string `json:"user,omitempty"`
		Host string `json:"host,omitempty"`
	}
	doc, err := Of(struct {
		Actor actor `json:"actor"`
	}{})
	if err != nil {
		t.Fatal(err)
	}
	props := doc["properties"].(map[string]any)
	actorSchema := props["actor"].(map[string]any)
	if _, ok := actorSchema["required"]; ok {
		t.Fatalf("all-omitempty struct emitted required: %#v", actorSchema["required"])
	}
	raw, err := json.Marshal(actorSchema)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(`"required"`)) {
		t.Fatalf("marshaled schema still has required: %s", raw)
	}
}

func TestUnionKeepsOnlySharedRequiredKeys(t *testing.T) {
	type ok struct {
		Valid bool   `json:"valid"`
		Name  string `json:"name"`
	}
	type bad struct {
		Valid bool   `json:"valid"`
		Error string `json:"error"`
	}
	doc, err := Union(ok{}, bad{})
	if err != nil {
		t.Fatal(err)
	}
	req := stringList(doc["required"])
	if len(req) != 1 || req[0] != "valid" {
		t.Fatalf("required = %v", req)
	}
	raw, _ := json.Marshal(bad{Error: "no"})
	var inst map[string]any
	if err := json.Unmarshal(raw, &inst); err != nil {
		t.Fatal(err)
	}
	if err := validateDoc(t, doc, inst); err != nil {
		t.Fatal(err)
	}
}

func TestOneOfKeepsEachBranchRequired(t *testing.T) {
	type ok struct {
		Name string `json:"name"`
	}
	type bad struct {
		Valid bool   `json:"valid"`
		Error string `json:"error"`
	}
	raw, err := OneOfVersioned("sample", "schema_version", 1, ok{}, bad{})
	if err != nil {
		t.Fatal(err)
	}
	var schema map[string]any
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	success := map[string]any{"schema_version": float64(1), "name": "a"}
	failure := map[string]any{"schema_version": float64(1), "valid": false, "error": "no"}
	if err := validateDoc(t, schema, success); err != nil {
		t.Fatal(err)
	}
	if err := validateDoc(t, schema, failure); err != nil {
		t.Fatal(err)
	}
	if err := validateDoc(t, schema, map[string]any{"schema_version": float64(1)}); err == nil {
		t.Fatal("a document missing each branch's required keys must fail")
	}
	if err := validateDoc(t, schema, map[string]any{"schema_version": float64(1), "name": "a", "error": "no"}); err == nil {
		t.Fatal("a mix of the two shapes must fail")
	}
	if err := validateDoc(t, schema, map[string]any{"schema_version": float64(1), "valid": false}); err == nil {
		t.Fatal("a failure document missing error must fail")
	}
}

func cloneMap(in map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range in {
		out[k] = v
	}
	return out
}

// validateDoc compiles schema and validates inst with the Draft 2020-12
// library, so tests check what a conforming validator checks.
func validateDoc(t *testing.T, schema map[string]any, inst any) error {
	t.Helper()
	raw, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := santhosh.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	c := santhosh.NewCompiler()
	const loc = "https://binlogviz.test/schema.json"
	if err := c.AddResource(loc, doc); err != nil {
		t.Fatal(err)
	}
	sch, err := c.Compile(loc)
	if err != nil {
		t.Fatal(err)
	}
	return sch.Validate(inst)
}
