// Package binlogviz verifies workflow Map-Reduce wiring, workload_id
// comparability, and extended plan.yaml input/analyze fields end to end.
package binlogviz

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/model"
)

func TestWorkflowRunMatchesMapReduceAndAnalyzeParity(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	// Scale a real fixture across 2 files so Map-Reduce splits into multiple chunks.
	paths, _, _ := writeScaledBinlogs(t, mustFixturePath(t, "mysql-8.0.46-dml-full.binlog"), 40_000, 2)
	binlogDir := filepath.Dir(paths[0])
	outputDir := filepath.Join(t.TempDir(), "workflow-out")
	planPath := filepath.Join(t.TempDir(), "plan.yaml")

	plan := fmt.Sprintf(`version: 1
workflow:
  name: mr-parity
  output_dir: %s
defaults:
  input:
    from_dir: %s
    prefix: mysql-bin.
  analyze:
    format: json
    workload_id: orders-mr
    detect_spikes: true
    large_trx_rows: 2
windows:
  - name: full_window
    start: 2020-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
`, outputDir, binlogDir)
	if err := os.WriteFile(planPath, []byte(plan), 0o644); err != nil {
		t.Fatal(err)
	}

	// Lower Map-Reduce threshold so workflow run exercises the parallel Map-Reduce path.
	setMapReduceTestThresholds(t, 1)
	files, maxChunks := mapAnalysisFiles(paths, 4)
	if maxChunks < 2 {
		t.Skip("mmap unavailable or fixture too small for multi-chunk Map-Reduce")
	}
	for _, f := range files {
		_ = f.file.Close()
	}

	if err := execRoot(t, "workflow", "run", planPath, "--output-dir", outputDir); err != nil {
		t.Fatalf("workflow run: %v", err)
	}

	wfData, err := os.ReadFile(filepath.Join(outputDir, "analyze", "full_window.json"))
	if err != nil {
		t.Fatalf("read workflow analyze json: %v", err)
	}

	// Run standalone analyze with matching options and compare core report payload.
	code, analyzeOut, stderr := runRoot(t, "analyze",
		"--from-dir", binlogDir,
		"--prefix", "mysql-bin.",
		"--start", "2020-01-01T00:00:00Z",
		"--end", "2099-12-31T23:59:59Z",
		"--workload-id", "orders-mr",
		"--detect-spikes",
		"--large-trx-rows", "2",
		"--format", "json",
		"-q",
	)
	if code != 0 {
		t.Fatalf("standalone analyze exit %d: %s", code, stderr)
	}

	var wfDoc, cliDoc map[string]any
	if err := json.Unmarshal(wfData, &wfDoc); err != nil {
		t.Fatalf("decode workflow json: %v", err)
	}
	if err := json.Unmarshal([]byte(analyzeOut), &cliDoc); err != nil {
		t.Fatalf("decode analyze json: %v", err)
	}
	for _, field := range []string{"workload_id", "summary", "tables", "statement_fingerprints", "provenance", "scope"} {
		if !reflect.DeepEqual(wfDoc[field], cliDoc[field]) {
			t.Fatalf("workflow vs analyze mismatch on %q:\nworkflow=%#v\nanalyze=%#v", field, wfDoc[field], cliDoc[field])
		}
	}

	// Also verify the streaming fallback path when Map-Reduce threshold is not met.
	setMapReduceTestThresholds(t, 1<<40)
	fallbackDir := filepath.Join(t.TempDir(), "workflow-streaming")
	if err := execRoot(t, "workflow", "run", planPath, "--output-dir", fallbackDir); err != nil {
		t.Fatalf("workflow streaming fallback run: %v", err)
	}
	streamData, err := os.ReadFile(filepath.Join(fallbackDir, "analyze", "full_window.json"))
	if err != nil {
		t.Fatal(err)
	}
	var streamDoc map[string]any
	if err := json.Unmarshal(streamData, &streamDoc); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"workload_id", "summary", "tables", "statement_fingerprints", "provenance"} {
		if !reflect.DeepEqual(wfDoc[field], streamDoc[field]) {
			t.Fatalf("Map-Reduce vs streaming workflow mismatch on %q:\nmr=%#v\nstream=%#v", field, wfDoc[field], streamDoc[field])
		}
	}
}

func TestWorkflowWorkloadIDEnablesComparableCompareAndTrend(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	binlogDir := t.TempDir()
	src, err := os.ReadFile(mustFixturePath(t, "mysql-8.0.46-dml-full.binlog"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binlogDir, "mysql-bin.000001"), src, 0o644); err != nil {
		t.Fatal(err)
	}

	outputDir := filepath.Join(t.TempDir(), "out")
	snapshotDir := t.TempDir()
	planPath := filepath.Join(t.TempDir(), "plan.yaml")
	plan := fmt.Sprintf(`version: 1
workflow:
  name: comparable-test
  output_dir: %s
defaults:
  input:
    from_dir: %s
    prefix: mysql-bin.
  analyze:
    format: json
    workload_id: orders-production
    include_schema: [shop]
  snapshot:
    save: true
windows:
  - name: baseline
    start: 2020-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
  - name: incident
    start: 2020-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
compare:
  - name: incident_vs_baseline
    current: incident
    baseline: baseline
    formats: [json, html]
trend:
  - name: series
    snapshots: [baseline, incident]
    formats: [json, html]
`, outputDir, binlogDir)
	if err := os.WriteFile(planPath, []byte(plan), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := execRoot(t, "workflow", "run", planPath, "--output-dir", outputDir, "--snapshot-dir", snapshotDir); err != nil {
		t.Fatalf("workflow run: %v", err)
	}

	// Verify analyze JSON and saved snapshot carry workload_id and snapshot.filters.
	for _, path := range []string{
		filepath.Join(outputDir, "analyze", "baseline.json"),
		filepath.Join(snapshotDir, "baseline.json"),
	} {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		var doc struct {
			WorkloadID string `json:"workload_id"`
			Snapshot   struct {
				Filters struct {
					IncludeSchema []string `json:"include_schema"`
				} `json:"filters"`
			} `json:"snapshot"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		if doc.WorkloadID != "orders-production" {
			t.Fatalf("%s workload_id = %q, want orders-production", path, doc.WorkloadID)
		}
		if !reflect.DeepEqual(doc.Snapshot.Filters.IncludeSchema, []string{"shop"}) {
			t.Fatalf("%s snapshot.filters.include_schema = %v, want [shop]", path, doc.Snapshot.Filters.IncludeSchema)
		}
	}

	// Verify compare and trend achieve verdict == "comparable".
	for _, rel := range []string{
		filepath.Join("compare", "incident_vs_baseline.json"),
		filepath.Join("trend", "series.json"),
	} {
		raw, err := os.ReadFile(filepath.Join(outputDir, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		var doc struct {
			Comparability struct {
				Verdict     string   `json:"verdict"`
				ReasonCodes []string `json:"reason_codes"`
			} `json:"comparability"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("decode %s: %v", rel, err)
		}
		if doc.Comparability.Verdict != "comparable" {
			t.Fatalf("%s comparability = %+v, want verdict=comparable", rel, doc.Comparability)
		}
		if len(doc.Comparability.ReasonCodes) != 0 {
			t.Fatalf("%s unexpected reason_codes: %v", rel, doc.Comparability.ReasonCodes)
		}
	}

	// Manifest workflow_summary must not contain comparability_guard.
	mf, err := workflowManifestFromJSON(filepath.Join(outputDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range mf.WorkflowSummary.Findings {
		if f.Kind == "comparability_guard" {
			t.Fatalf("unexpected comparability_guard in manifest summary: %+v", f)
		}
	}

	// Verify workflow describe surfaces workload_id in text and JSON.
	code, descOut, stderr := runRoot(t, "workflow", "describe", planPath)
	if code != 0 || !strings.Contains(descOut, "Workload ID: orders-production") {
		t.Fatalf("describe text: code=%d stderr=%s\n%s", code, stderr, descOut)
	}
}

func TestWorkflowWindowWorkloadIDMismatchProducesNotComparable(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	binlogDir := t.TempDir()
	src, err := os.ReadFile(mustFixturePath(t, "mysql-8.0.46-dml-full.binlog"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binlogDir, "mysql-bin.000001"), src, 0o644); err != nil {
		t.Fatal(err)
	}

	outputDir := filepath.Join(t.TempDir(), "out")
	planPath := filepath.Join(t.TempDir(), "plan.yaml")
	plan := fmt.Sprintf(`version: 1
workflow:
  name: mismatch-test
  output_dir: %s
defaults:
  input:
    from_dir: %s
    prefix: mysql-bin.
  analyze:
    workload_id: orders-prod
windows:
  - name: baseline
    start: 2020-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
  - name: staging
    start: 2020-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
    workload_id: orders-staging
compare:
  - name: diff
    current: staging
    baseline: baseline
    formats: [json]
`, outputDir, binlogDir)
	if err := os.WriteFile(planPath, []byte(plan), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := execRoot(t, "workflow", "run", planPath, "--output-dir", outputDir); err != nil {
		t.Fatalf("workflow run: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(outputDir, "compare", "diff.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Comparability struct {
			Verdict     string   `json:"verdict"`
			ReasonCodes []string `json:"reason_codes"`
		} `json:"comparability"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Comparability.Verdict != "not_comparable" {
		t.Fatalf("verdict = %q, want not_comparable", doc.Comparability.Verdict)
	}
	assertStringSliceContains(t, doc.Comparability.ReasonCodes, "workload_identity_mismatch")
}

func TestWorkflowRunSupportsIndexFileSchemaFileAndSelectors(t *testing.T) {
	forceEnglishRuntimeOutput(t)

	// Subtest 1: index_file + dml + include_gtids + thread_id + top_fingerprints
	t.Run("index_file_and_selectors", func(t *testing.T) {
		workDir := t.TempDir()
		binlogDir := filepath.Join(workDir, "binlogs")
		if err := os.MkdirAll(binlogDir, 0o755); err != nil {
			t.Fatal(err)
		}
		src, err := os.ReadFile(mustFixturePath(t, "mysql-8.0.46-dml-minimal.binlog"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(binlogDir, "mysql-bin.000001"), src, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(binlogDir, "mysql-bin.index"), []byte("./mysql-bin.000001\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		// Discover one real thread_id and GTID from the fixture via analyze JSON.
		code, refOut, stderr := runRoot(t, "analyze", filepath.Join(binlogDir, "mysql-bin.000001"), "--format", "json", "-q")
		if code != 0 {
			t.Fatalf("reference analyze exit %d: %s", code, stderr)
		}
		var ref struct {
			Transactions []struct {
				GTID     string `json:"gtid"`
				ThreadID uint32 `json:"thread_id"`
			} `json:"transactions"`
		}
		if err := json.Unmarshal([]byte(refOut), &ref); err != nil || len(ref.Transactions) == 0 {
			t.Fatalf("decode reference transactions: err=%v len=%d", err, len(ref.Transactions))
		}
		var pickedGTID string
		var pickedThread uint32
		for _, txn := range ref.Transactions {
			if txn.GTID != "" && txn.ThreadID != 0 {
				pickedGTID = txn.GTID
				pickedThread = txn.ThreadID
				break
			}
		}
		if pickedGTID == "" || pickedThread == 0 {
			t.Fatalf("fixture did not expose GTID and thread_id: %+v", ref.Transactions)
		}

		outputDir := filepath.Join(workDir, "out")
		planPath := filepath.Join(workDir, "plan.yaml")
		plan := fmt.Sprintf(`version: 1
workflow:
  name: selector-workflow
  output_dir: %s
defaults:
  input:
    from_dir: %s
    index_file: mysql-bin.index
  analyze:
    workload_id: orders-sel
    dml: [delete, update, insert]
    thread_id: [%d]
    include_gtids: [%q]
    top_fingerprints: 1
windows:
  - name: w1
    start: 2020-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
`, outputDir, binlogDir, pickedThread, pickedGTID)
		if err := os.WriteFile(planPath, []byte(plan), 0o644); err != nil {
			t.Fatal(err)
		}

		if err := execRoot(t, "workflow", "run", planPath, "--output-dir", outputDir); err != nil {
			t.Fatalf("workflow run: %v", err)
		}

		raw, err := os.ReadFile(filepath.Join(outputDir, "analyze", "w1.json"))
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			WorkloadID string `json:"workload_id"`
			Scope      struct {
				DML []string `json:"dml"`
			} `json:"scope"`
			Selection struct {
				IncludeGTIDs []string `json:"include_gtids"`
				ThreadIDs    []uint32 `json:"thread_ids"`
			} `json:"selection"`
			Summary struct {
				TotalTransactions int `json:"total_transactions"`
			} `json:"summary"`
			Fingerprints []struct {
				Fingerprint string `json:"fingerprint"`
			} `json:"statement_fingerprints"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		if doc.WorkloadID != "orders-sel" {
			t.Fatalf("workload_id = %q", doc.WorkloadID)
		}
		if !reflect.DeepEqual(doc.Scope.DML, []string{"INSERT", "UPDATE", "DELETE"}) {
			t.Fatalf("scope.dml = %v", doc.Scope.DML)
		}
		if !reflect.DeepEqual(doc.Selection.ThreadIDs, []uint32{pickedThread}) {
			t.Fatalf("selection.thread_ids = %v, want [%d]", doc.Selection.ThreadIDs, pickedThread)
		}
		if len(doc.Selection.IncludeGTIDs) != 1 {
			t.Fatalf("selection.include_gtids = %v", doc.Selection.IncludeGTIDs)
		}
		if doc.Summary.TotalTransactions != 1 {
			t.Fatalf("total_transactions = %d, want 1", doc.Summary.TotalTransactions)
		}
		if len(doc.Fingerprints) > 1 {
			t.Fatalf("expected top_fingerprints=1 to bound fingerprints, got %d", len(doc.Fingerprints))
		}
	})

	// Subtest 2: schema_file + per-window index_file + resume after chdir
	t.Run("schema_file_and_window_input_resume_after_chdir", func(t *testing.T) {
		dirA := t.TempDir()
		binlogDir := filepath.Join(dirA, "binlogs")
		if err := os.MkdirAll(binlogDir, 0o755); err != nil {
			t.Fatal(err)
		}
		src, err := os.ReadFile(mustFixturePath(t, "mysql-8.0.46-hot-rows-minimal.binlog"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(binlogDir, "mysql-bin.000001"), src, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(binlogDir, "w1.index"), []byte("mysql-bin.000001\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		schemaSQL := `CREATE TABLE shop.counters (
  label VARCHAR(32) NOT NULL,
  id INT UNSIGNED NOT NULL,
  n INT NOT NULL,
  PRIMARY KEY (id)
);
CREATE TABLE shop.inventory (
  sku VARCHAR(16) NOT NULL,
  wh INT NOT NULL,
  qty INT NOT NULL,
  PRIMARY KEY (sku, wh)
);`
		if err := os.WriteFile(filepath.Join(dirA, "schema.sql"), []byte(schemaSQL), 0o644); err != nil {
			t.Fatal(err)
		}

		outputDir := filepath.Join(dirA, "out")
		planPath := filepath.Join(dirA, "plan.yaml")
		plan := fmt.Sprintf(`version: 1
workflow:
  name: schema-workflow
  output_dir: %s
defaults:
  input:
    from_dir: binlogs
  analyze:
    workload_id: hot-rows-wf
    schema_file: schema.sql
windows:
  - name: w1
    start: 2020-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
    input:
      index_file: w1.index
`, outputDir)
		if err := os.WriteFile(planPath, []byte(plan), 0o644); err != nil {
			t.Fatal(err)
		}

		t.Chdir(dirA)
		if err := execRoot(t, "workflow", "run", planPath, "--output-dir", outputDir); err != nil {
			t.Fatalf("workflow run: %v", err)
		}

		assertHotRowsFromSchema := func(label string) {
			t.Helper()
			raw, err := os.ReadFile(filepath.Join(outputDir, "analyze", "w1.json"))
			if err != nil {
				t.Fatalf("%s: read w1.json: %v", label, err)
			}
			var doc struct {
				HotRowsKeySource string `json:"hot_rows_key_source"`
				HotRows          []struct {
					Table      string `json:"table"`
					PrimaryKey string `json:"primary_key"`
				} `json:"hot_rows"`
			}
			if err := json.Unmarshal(raw, &doc); err != nil {
				t.Fatalf("%s: decode w1.json: %v", label, err)
			}
			if doc.HotRowsKeySource != model.HotRowKeySourceSchemaFile || len(doc.HotRows) == 0 {
				t.Fatalf("%s: expected hot_rows resolved from schema_file, got source=%q rows=%+v",
					label, doc.HotRowsKeySource, doc.HotRows)
			}
		}
		assertHotRowsFromSchema("initial run")

		// Switch cwd to an unrelated directory and rerun w1 via workflow resume.
		t.Chdir(t.TempDir())
		if err := execRoot(t, "workflow", "resume", outputDir, "--rerun", "analyze:w1"); err != nil {
			t.Fatalf("workflow resume after chdir: %v", err)
		}
		assertHotRowsFromSchema("resumed run")
	})

	// Subtest 3: verify ineligible analyzer options (CaptureRowImages) cleanly use streaming fallback.
	t.Run("ineligible_streaming_fallback", func(t *testing.T) {
		setMapReduceTestThresholds(t, 1)
		path := mustFixturePath(t, "minimal.binlog")
		opts := analyzer.DefaultOptions()
		opts.CaptureRowImages = true
		res, err := runWorkflowAnalyzePipeline([]string{path}, opts, nil, os.Stderr)
		if err != nil {
			t.Fatalf("streaming fallback with CaptureRowImages: %v", err)
		}
		if res == nil || res.Summary.TotalRows == 0 {
			t.Fatalf("expected non-empty result from streaming fallback, got %+v", res)
		}
	})
}
