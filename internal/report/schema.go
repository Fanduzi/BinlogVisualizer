package report

import "binlogviz/internal/jsonschema"

// ReportVersion is the analyze JSON contract version (report_version).
func ReportVersion() int { return currentReportVersion }

// AnalysisJSONSchema is the schema of analyze --format json and of a saved snapshot body.
func AnalysisJSONSchema() ([]byte, error) {
	return jsonschema.Versioned(jsonAnalysisResult{}, "analyze", "report_version", currentReportVersion)
}
