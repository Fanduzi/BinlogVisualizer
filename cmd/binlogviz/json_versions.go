// Package binlogviz: schema versions of the command JSON outputs (ADR 0010).
package binlogviz

const (
	snapshotSchemaVersion         = 1 // snapshot list|show --format json
	workflowValidateSchemaVersion = 1
	workflowDescribeSchemaVersion = 1
	workflowStatusSchemaVersion   = 1
	workflowCleanSchemaVersion    = 1
	workflowExportSchemaVersion   = 1
	versionSchemaVersion          = 1 // version --format json
)
