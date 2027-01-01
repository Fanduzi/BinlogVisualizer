package binlogviz

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"binlogviz/internal/binlog"
)

func writeWorkflowPlanFile(t *testing.T, name, outDir, fromDir, prefix, indexFile string) string {
	t.Helper()
	inputLine := fmt.Sprintf("    prefix: %s", prefix)
	if indexFile != "" {
		inputLine = fmt.Sprintf("    index_file: %s", indexFile)
	}
	planYAML := fmt.Sprintf(`version: 1
workflow:
  name: %s
  output_dir: %s
defaults:
  input:
    from_dir: %s
%s
  analyze:
    format: json
windows:
  - name: win1
    start: 2020-01-01T00:00:00Z
    end: 2099-12-31T23:59:59Z
`, name, outDir, fromDir, inputLine)
	planPath := filepath.Join(t.TempDir(), name+"-plan.yaml")
	if err := os.WriteFile(planPath, []byte(planYAML), 0o600); err != nil {
		t.Fatalf("write workflow plan: %v", err)
	}
	return planPath
}

func TestWorkflowAnalyzePipelineCompressedMapReduceFallbackParity(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	resetRootGlobals(t)
	setMapReduceTestThresholds(t, 1)

	src := mustFixturePath(t, "mysql-8.0.46-committed-duration.binlog")
	baseBytes, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	r1 := rewriteFixtureGTIDGNOs(t, baseBytes, 1)
	r2 := rewriteFixtureGTIDGNOs(t, baseBytes, 100)
	r3 := rewriteFixtureGTIDGNOs(t, baseBytes, 200)

	plainDir := t.TempDir()
	mixedDir := t.TempDir()
	files := map[string][]byte{
		filepath.Join(plainDir, "mysql-bin.000001"):     r1,
		filepath.Join(plainDir, "mysql-bin.000002"):     r2,
		filepath.Join(plainDir, "mysql-bin.000003"):     r3,
		filepath.Join(mixedDir, "mysql-bin.000001"):     r1,
		filepath.Join(mixedDir, "mysql-bin.000002.gz"):  compressGzip(t, r2),
		filepath.Join(mixedDir, "mysql-bin.000003.zst"): compressZstd(t, r3),
		filepath.Join(mixedDir, "binlog.index"):         []byte("./mysql-bin.000001\n./mysql-bin.000002.gz\n./mysql-bin.000003.zst\n"),
	}
	for path, body := range files {
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	plainOut := filepath.Join(t.TempDir(), "plain-out")
	mixedOut := filepath.Join(t.TempDir(), "mixed-out")
	indexOut := filepath.Join(t.TempDir(), "index-out")

	plainPlan := writeWorkflowPlanFile(t, "wf-plain", plainOut, plainDir, "mysql-bin.", "")
	mixedPlan := writeWorkflowPlanFile(t, "wf-mixed", mixedOut, mixedDir, "mysql-bin.", "")
	indexPlan := writeWorkflowPlanFile(t, "wf-index", indexOut, mixedDir, "", "binlog.index")

	for _, tc := range []struct {
		name string
		plan string
	}{
		{"plain", plainPlan},
		{"mixed-prefix", mixedPlan},
		{"mixed-index-file", indexPlan},
	} {
		code, _, stderr := runRoot(t, "workflow", "run", tc.plan)
		if code != 0 {
			t.Fatalf("workflow run %s failed (%d): %s", tc.name, code, stderr)
		}
	}

	decodeReport := func(outDir string) map[string]any {
		data, readErr := os.ReadFile(filepath.Join(outDir, "analyze", "win1.json"))
		if readErr != nil {
			t.Fatalf("read workflow artifact from %s: %v", outDir, readErr)
		}
		var doc map[string]any
		if unmarshalErr := json.Unmarshal(data, &doc); unmarshalErr != nil {
			t.Fatalf("decode workflow artifact from %s: %v", outDir, unmarshalErr)
		}
		return doc
	}

	wantDoc := decodeReport(plainOut)
	for _, tc := range []struct {
		name   string
		outDir string
	}{
		{"mixed-prefix", mixedOut},
		{"mixed-index-file", indexOut},
	} {
		gotDoc := decodeReport(tc.outDir)
		for _, field := range []string{"summary", "tables", "statement_fingerprints"} {
			if !reflect.DeepEqual(gotDoc[field], wantDoc[field]) {
				t.Fatalf("%s mismatch on %q:\ngot  %#v\nwant %#v", tc.name, field, gotDoc[field], wantDoc[field])
			}
		}
	}
}

func TestWorkflowAnalyzePipelineArchiveAndEncryptionErrors(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	resetRootGlobals(t)
	setMapReduceTestThresholds(t, 1)

	fixture := mustFixturePath(t, "minimal.binlog")
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	gz := compressGzip(t, raw)
	zst := compressZstd(t, raw)
	enc := append(append([]byte{}, binlog.EncryptedBinlogMagic...), 0x01, 0x01, 0x00, 0x20)

	cases := []struct {
		name       string
		files      map[string][]byte
		wantCode   int
		wantKind   string
		wantReason string
		wantFormat string
	}{
		{
			name:       "corrupt-gz",
			files:      map[string][]byte{"mysql-bin.000001.gz": gz[:len(gz)/2]},
			wantCode:   5,
			wantKind:   "corrupt",
			wantReason: "corrupt_archive",
			wantFormat: "gzip",
		},
		{
			name:       "corrupt-zst",
			files:      map[string][]byte{"mysql-bin.000001.zst": zst[:len(zst)/2]},
			wantCode:   5,
			wantKind:   "corrupt",
			wantReason: "corrupt_archive",
			wantFormat: "zstd",
		},
		{
			name: "encrypted-raw-after-plain",
			files: map[string][]byte{
				"mysql-bin.000001": raw,
				"mysql-bin.000002": enc,
			},
			wantCode:   9,
			wantKind:   "unsupported",
			wantReason: "encrypted_binlog",
		},
		{
			name:       "encrypted-zst",
			files:      map[string][]byte{"mysql-bin.000001.zst": compressZstd(t, enc)},
			wantCode:   9,
			wantKind:   "unsupported",
			wantReason: "encrypted_binlog",
		},
		{
			name: "duplicate-sequence",
			files: map[string][]byte{
				"mysql-bin.000001":    raw,
				"mysql-bin.000001.gz": gz,
			},
			wantCode:   4,
			wantKind:   "input",
			wantReason: "duplicate_sequence",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			binDir := t.TempDir()
			for name, body := range tc.files {
				if err := os.WriteFile(filepath.Join(binDir, name), body, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			outDir := filepath.Join(t.TempDir(), "wf-out")
			planPath := writeWorkflowPlanFile(t, "wf-"+tc.name, outDir, binDir, "mysql-bin.", "")
			code, stdout, stderr := runRoot(t, "--error-format", "json", "workflow", "run", planPath)
			if code != tc.wantCode {
				t.Fatalf("%s: exit = %d, want %d\nstderr=%s", tc.name, code, tc.wantCode, stderr)
			}
			if stdout != "" {
				t.Fatalf("%s: stdout must be empty, got %q", tc.name, stdout)
			}
			env := parseJSONError(t, stderr)
			if env.Error.Kind != tc.wantKind || env.Error.Code != tc.wantCode {
				t.Fatalf("%s: envelope = %+v", tc.name, env)
			}
			if env.Error.Details["reason"] != tc.wantReason {
				t.Fatalf("%s: reason = %v, want %s", tc.name, env.Error.Details["reason"], tc.wantReason)
			}
			if tc.wantFormat != "" && env.Error.Details["format"] != tc.wantFormat {
				t.Fatalf("%s: format = %v, want %s", tc.name, env.Error.Details["format"], tc.wantFormat)
			}
		})
	}
}
