package flashback

import "binlogviz/internal/jsonschema"

// PlanJSONSchema is the schema of flashback --plan. plan_version is a field of the plan.
func PlanJSONSchema() ([]byte, error) {
	return jsonschema.Versioned(FlashbackPlan{}, "flashback-plan", "plan_version", FlashbackPlanVersion)
}
