package binlogviz

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"

	"binlogviz/internal/binlog"
)

func compressGzip(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(data); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func compressZstd(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatalf("zstd writer: %v", err)
	}
	if _, err := zw.Write(data); err != nil {
		t.Fatalf("zstd write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zstd close: %v", err)
	}
	return buf.Bytes()
}

type jsonErrorEnvelope struct {
	Error struct {
		Kind    string         `json:"kind"`
		Code    int            `json:"code"`
		Message string         `json:"message"`
		Details map[string]any `json:"details"`
	} `json:"error"`
}

func parseJSONError(t *testing.T, stderr string) jsonErrorEnvelope {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(stderr), "\n")
	if len(lines) == 0 || lines[len(lines)-1] == "" {
		t.Fatalf("empty stderr, want JSON error line")
	}
	var env jsonErrorEnvelope
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &env); err != nil {
		t.Fatalf("unmarshal JSON error: %v\nstderr=%q", err, stderr)
	}
	return env
}

func resetRootGlobals(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		errorFormat = ""
		langFlag = ""
		quietFlag = false
		tzFlag = ""
	})
}

type analyzeParityDoc struct {
	Summary struct {
		TotalTransactions int `json:"total_transactions"`
		TotalRows         int `json:"total_rows"`
		TotalEvents       int `json:"total_events"`
	} `json:"summary"`
	Tables []struct {
		Schema    string `json:"schema"`
		Table     string `json:"table"`
		TotalRows int    `json:"total_rows"`
	} `json:"tables"`
	Transactions []struct {
		TxnKey        string `json:"txn_key"`
		PositionStart int64  `json:"position_start"`
		PositionEnd   int64  `json:"position_end"`
		TotalRows     int    `json:"total_rows"`
	} `json:"transactions"`
}

func decodeAnalyzeParity(t *testing.T, raw string) analyzeParityDoc {
	t.Helper()
	var doc analyzeParityDoc
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("unmarshal analyze JSON: %v\n%s", err, raw)
	}
	return doc
}

func TestAnalyzeCompressedSingleFileAndStdinParity(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	resetRootGlobals(t)

	fixture := mustFixturePath(t, "minimal.binlog")
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	gzPath := filepath.Join(dir, "minimal.binlog.gz")
	zstPath := filepath.Join(dir, "minimal.binlog.zst")
	if err := os.WriteFile(gzPath, compressGzip(t, raw), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(zstPath, compressZstd(t, raw), 0o600); err != nil {
		t.Fatal(err)
	}

	wantOut, wantErr, err := executeAnalyzeLikeMain(t, fixture, "--format", "json")
	if err != nil {
		t.Fatalf("uncompressed analyze: %v\n%s", err, wantErr)
	}
	want := decodeAnalyzeParity(t, wantOut)
	if want.Summary.TotalRows == 0 {
		t.Fatalf("expected non-zero rows from minimal.binlog")
	}

	for _, tc := range []struct {
		name string
		path string
	}{
		{"gzip", gzPath},
		{"zstd", zstPath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotOut, gotErr, err := executeAnalyzeLikeMain(t, tc.path, "--format", "json")
			if err != nil {
				t.Fatalf("analyze %s: %v\n%s", tc.name, err, gotErr)
			}
			got := decodeAnalyzeParity(t, gotOut)
			if got.Summary != want.Summary || len(got.Tables) != len(want.Tables) || len(got.Transactions) != len(want.Transactions) {
				t.Fatalf("%s parity mismatch:\ngot  %+v\nwant %+v", tc.name, got, want)
			}
		})
	}

	// Piped compressed stdin via magic peeking.
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"stdin-gzip", compressGzip(t, raw)},
		{"stdin-zstd", compressZstd(t, raw)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			feedStdin(t, tc.data)
			gotOut, gotErr, err := executeAnalyzeLikeMain(t, "-", "--format", "json")
			if err != nil {
				t.Fatalf("analyze %s: %v\n%s", tc.name, err, gotErr)
			}
			got := decodeAnalyzeParity(t, gotOut)
			if got.Summary != want.Summary {
				t.Fatalf("%s summary = %+v, want %+v", tc.name, got.Summary, want.Summary)
			}
		})
	}
}

func TestAnalyzeCompressedPositionSelectorsUseUncompressedEOF(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	resetRootGlobals(t)

	fixture := mustFixturePath(t, "minimal.binlog")
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	gzPath := filepath.Join(dir, "minimal.binlog.gz")
	zstPath := filepath.Join(dir, "minimal.binlog.zst")
	if err := os.WriteFile(gzPath, compressGzip(t, raw), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(zstPath, compressZstd(t, raw), 0o600); err != nil {
		t.Fatal(err)
	}

	// Stop at uncompressed EOF (strictly greater than the compressed file size).
	uncompressedEnd := int64(len(raw))
	wantOut, wantErr, err := executeAnalyzeLikeMain(t, fixture, "--start-position", "4", "--stop-position", itoa64(uncompressedEnd), "--format", "json")
	if err != nil {
		t.Fatalf("uncompressed position window: %v\n%s", err, wantErr)
	}
	want := decodeAnalyzeParity(t, wantOut)

	for _, path := range []string{gzPath, zstPath} {
		gotOut, gotErr, err := executeAnalyzeLikeMain(t, path, "--start-position", "4", "--stop-position", itoa64(uncompressedEnd), "--format", "json")
		if err != nil {
			t.Fatalf("compressed position window (%s): %v\n%s", path, err, gotErr)
		}
		if got := decodeAnalyzeParity(t, gotOut); got.Summary != want.Summary {
			t.Fatalf("position summary mismatch for %s: got %+v, want %+v", path, got.Summary, want.Summary)
		}
		code, _, stderr := runRoot(t, "analyze", path, "--stop-position", itoa64(uncompressedEnd+1))
		if code != 3 {
			t.Fatalf("out-of-range stop-position on %s: exit %d, want 3\n%s", path, code, stderr)
		}
	}
}

func itoa64(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestAnalyzeCompressedBypassesMapReduceCleanly(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	resetRootGlobals(t)

	// Force Map-Reduce eligibility threshold below fixture size to prove compressed
	// and mixed inputs bypass mmap chunking cleanly without panics or leaks.
	origMin := mapReduceMinBytes
	mapReduceMinBytes = 1
	t.Cleanup(func() { mapReduceMinBytes = origMin })

	src := mustFixturePath(t, "mysql-8.0.46-committed-duration.binlog")
	baseBytes, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	r1 := rewriteFixtureGTIDGNOs(t, baseBytes, 1)
	r2 := rewriteFixtureGTIDGNOs(t, baseBytes, 100)
	r3 := rewriteFixtureGTIDGNOs(t, baseBytes, 200)

	plain1 := filepath.Join(dir, "plain-1.binlog")
	plain2 := filepath.Join(dir, "plain-2.binlog")
	plain3 := filepath.Join(dir, "plain-3.binlog")
	gz2 := filepath.Join(dir, "comp-2.binlog.gz")
	zst3 := filepath.Join(dir, "comp-3.binlog.zst")
	for p, body := range map[string][]byte{
		plain1: r1, plain2: r2, plain3: r3,
		gz2: compressGzip(t, r2), zst3: compressZstd(t, r3),
	} {
		if err := os.WriteFile(p, body, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	wantOut, wantErr, err := executeAnalyzeLikeMain(t, plain1, plain2, plain3, "--format", "json")
	if err != nil {
		t.Fatalf("plain analyze: %v\n%s", err, wantErr)
	}
	gotOut, gotErr, err := executeAnalyzeLikeMain(t, plain1, gz2, zst3, "--format", "json")
	if err != nil {
		t.Fatalf("mixed compressed analyze: %v\n%s", err, gotErr)
	}
	if decodeAnalyzeParity(t, gotOut).Summary != decodeAnalyzeParity(t, wantOut).Summary {
		t.Fatalf("mixed compressed Map-Reduce fallback mismatch:\ngot=%s\nwant=%s", gotOut, wantOut)
	}
}

func TestDiscoveryCompressedOrderAndMultiFileAnalyzeParity(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	resetRootGlobals(t)

	// Unit matching checks for compressed extensions and rejected names.
	for _, tc := range []struct {
		name, prefix, want string
		ok                 bool
	}{
		{"mysql-bin.000042.gz", "mysql-bin.", "000042", true},
		{"mysql-bin.000042.zst", "mysql-bin.", "000042", true},
		{"mysql-bin.000042.gz", "mysql-bin", "000042", true},
		{"mysql-bin.000042.zst", "mysql-bin", "000042", true},
		{"mysql-bin000042.gz", "mysql-bin", "000042", true},
		{"mysql-bin.000042.gz", "mysql-bin.000042.gz", "0", true},
		{"mysql-bin.gz", "mysql-bin", "", false},
		{"mysql-bin.zst", "mysql-bin", "", false},
		{"mysql-bin.index.gz", "mysql-bin", "", false},
		{"mysql-bin.000042.gz.zst", "mysql-bin.", "", false},
		{"mysql-bin.000042.tar.gz", "mysql-bin.", "", false},
		{"mysql-bin.000042.bz2", "mysql-bin.", "", false},
	} {
		got, ok := binlogNumericSuffix(tc.name, tc.prefix)
		if ok != tc.ok || got != tc.want {
			t.Fatalf("binlogNumericSuffix(%q, %q) = (%q, %v), want (%q, %v)", tc.name, tc.prefix, got, ok, tc.want, tc.ok)
		}
	}

	// End-to-end mixed uncompressed + .gz + .zst directory discovery in numeric order (9, 10, 11).
	src := mustFixturePath(t, "mysql-8.0.46-committed-duration.binlog")
	baseBytes, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	r9 := rewriteFixtureGTIDGNOs(t, baseBytes, 1)
	r10 := rewriteFixtureGTIDGNOs(t, baseBytes, 100)
	r11 := rewriteFixtureGTIDGNOs(t, baseBytes, 200)

	plainDir := t.TempDir()
	mixedDir := t.TempDir()
	for p, body := range map[string][]byte{
		filepath.Join(plainDir, "mysql-bin.9"):         r9,
		filepath.Join(plainDir, "mysql-bin.10"):        r10,
		filepath.Join(plainDir, "mysql-bin.11"):        r11,
		filepath.Join(mixedDir, "mysql-bin.9.gz"):      compressGzip(t, r9),
		filepath.Join(mixedDir, "mysql-bin.10.zst"):    compressZstd(t, r10),
		filepath.Join(mixedDir, "mysql-bin.11"):        r11,
		filepath.Join(mixedDir, "mysql-bin.gz"):        []byte("ignored"),
		filepath.Join(mixedDir, "mysql-bin.index.gz"):  []byte("ignored"),
		filepath.Join(mixedDir, "mysql-bin.12.tar.gz"): []byte("ignored"),
	} {
		if err := os.WriteFile(p, body, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	discovered, err := discoverBinlogPaths(mixedDir, "mysql-bin.")
	if err != nil {
		t.Fatalf("discoverBinlogPaths: %v", err)
	}
	wantNames := []string{"mysql-bin.9.gz", "mysql-bin.10.zst", "mysql-bin.11"}
	if len(discovered) != len(wantNames) {
		t.Fatalf("discovered = %v, want %v", discovered, wantNames)
	}
	for i, want := range wantNames {
		if filepath.Base(discovered[i]) != want {
			t.Fatalf("discovered[%d] = %s, want %s", i, filepath.Base(discovered[i]), want)
		}
	}

	plainOut, plainErr, err := executeAnalyzeLikeMain(t, "--from-dir", plainDir, "--prefix", "mysql-bin.", "--format", "json")
	if err != nil {
		t.Fatalf("plain discovery analyze: %v\n%s", err, plainErr)
	}
	mixedOut, mixedErr, err := executeAnalyzeLikeMain(t, "--from-dir", mixedDir, "--prefix", "mysql-bin.", "--format", "json")
	if err != nil {
		t.Fatalf("mixed discovery analyze: %v\n%s", err, mixedErr)
	}
	if decodeAnalyzeParity(t, mixedOut).Summary != decodeAnalyzeParity(t, plainOut).Summary {
		t.Fatalf("mixed discovery summary mismatch:\ngot=%s\nwant=%s", mixedOut, plainOut)
	}

	// --index-file listing compressed entries in manifest order.
	indexBody := "./mysql-bin.9.gz\n./mysql-bin.10.zst\n./mysql-bin.11\n"
	if err := os.WriteFile(filepath.Join(mixedDir, "binlog.index"), []byte(indexBody), 0o600); err != nil {
		t.Fatal(err)
	}
	idxOut, idxErr, err := executeAnalyzeLikeMain(t, "--from-dir", mixedDir, "--index-file", "binlog.index", "--format", "json")
	if err != nil {
		t.Fatalf("index-file compressed analyze: %v\n%s", err, idxErr)
	}
	if decodeAnalyzeParity(t, idxOut).Summary != decodeAnalyzeParity(t, plainOut).Summary {
		t.Fatalf("index-file summary mismatch:\ngot=%s\nwant=%s", idxOut, plainOut)
	}
}

func TestDiscoveryDuplicateSequenceFailsWithStructuredInputError(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	resetRootGlobals(t)

	cases := []struct {
		name      string
		files     []string
		wantSeq   string
		wantFirst string
		wantSec   string
	}{
		{
			name:      "plain-and-gzip",
			files:     []string{"mysql-bin.000042", "mysql-bin.000042.gz"},
			wantSeq:   "42",
			wantFirst: "mysql-bin.000042",
			wantSec:   "mysql-bin.000042.gz",
		},
		{
			name:      "gzip-and-zstd",
			files:     []string{"mysql-bin.000042.gz", "mysql-bin.000042.zst"},
			wantSeq:   "42",
			wantFirst: "mysql-bin.000042.gz",
			wantSec:   "mysql-bin.000042.zst",
		},
		{
			name:      "different-zero-padding-with-gzip",
			files:     []string{"mysql-bin.42", "mysql-bin.000042.gz"},
			wantSeq:   "42",
			wantFirst: "mysql-bin.000042.gz",
			wantSec:   "mysql-bin.42",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, name := range tc.files {
				if err := os.WriteFile(filepath.Join(dir, name), []byte("placeholder"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			code, stdout, stderr := runRoot(t, "--error-format", "json", "analyze", "--from-dir", dir, "--prefix", "mysql-bin.")
			if code != 4 {
				t.Fatalf("exit = %d, want 4\nstderr=%s", code, stderr)
			}
			if stdout != "" {
				t.Fatalf("stdout must be empty, got %q", stdout)
			}
			env := parseJSONError(t, stderr)
			if env.Error.Kind != "input" || env.Error.Code != 4 {
				t.Fatalf("unexpected error envelope: %+v", env)
			}
			if env.Error.Details["reason"] != "duplicate_sequence" || env.Error.Details["sequence"] != tc.wantSeq {
				t.Fatalf("unexpected details: %+v", env.Error.Details)
			}
			if !strings.Contains(env.Error.Message, tc.wantFirst) || !strings.Contains(env.Error.Message, tc.wantSec) {
				t.Fatalf("message must name both colliding files (%s, %s): %q", tc.wantFirst, tc.wantSec, env.Error.Message)
			}
		})
	}
}

func TestFlashbackAndRedoOverCompressedFixtures(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	resetRootGlobals(t)

	fixture := mustFixturePath(t, "mysql-8.0.46-flashback-full.binlog")
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	gzPath := filepath.Join(dir, "mysql-bin.000001.gz")
	zstPath := filepath.Join(dir, "mysql-bin.000001.zst")
	if err := os.WriteFile(gzPath, compressGzip(t, raw), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(zstPath, compressZstd(t, raw), 0o600); err != nil {
		t.Fatal(err)
	}

	// Flashback plan parity.
	plainPlanCode, plainPlan, plainPlanErr := runRoot(t, "flashback", fixture, "--plan")
	if plainPlanCode != 0 {
		t.Fatalf("plain flashback --plan failed (%d): %s", plainPlanCode, plainPlanErr)
	}
	for _, path := range []string{gzPath, zstPath} {
		code, out, stderr := runRoot(t, "flashback", path, "--plan")
		if code != 0 {
			t.Fatalf("compressed flashback --plan (%s) failed (%d): %s", path, code, stderr)
		}
		if out != plainPlan {
			t.Fatalf("flashback --plan mismatch for %s:\ngot:\n%s\nwant:\n%s", path, out, plainPlan)
		}
	}

	// Flashback SQL generation succeeds and emits valid undo SQL.
	for _, path := range []string{gzPath, zstPath} {
		code, out, stderr := runRoot(t, "flashback", path)
		if code != 0 {
			t.Fatalf("compressed flashback SQL (%s) failed (%d): %s", path, code, stderr)
		}
		if !strings.Contains(out, "XA START") || !strings.Contains(out, "DELETE FROM") {
			t.Fatalf("compressed flashback SQL missing undo statements:\n%s", out)
		}
	}

	// Redo SQL generation parity against uncompressed fixture.
	plainRedoCode, plainRedo, plainRedoErr := runRoot(t, "redo", fixture)
	if plainRedoCode != 0 {
		t.Fatalf("plain redo failed (%d): %s", plainRedoCode, plainRedoErr)
	}
	plainBase := filepath.Base(fixture)
	for _, path := range []string{gzPath, zstPath} {
		code, out, stderr := runRoot(t, "redo", path)
		if code != 0 {
			t.Fatalf("compressed redo (%s) failed (%d): %s", path, code, stderr)
		}
		normalized := strings.ReplaceAll(out, path, fixture)
		normalized = strings.ReplaceAll(normalized, filepath.Base(path), plainBase)
		if normalized != plainRedo {
			t.Fatalf("redo SQL mismatch for %s:\ngot:\n%s\nwant:\n%s", path, normalized, plainRedo)
		}
	}
}

func TestWorkflowRunOverCompressedFromDir(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	resetRootGlobals(t)

	fixture := mustFixturePath(t, "minimal.binlog")
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "mysql-bin.000001.gz"), compressGzip(t, raw), 0o600); err != nil {
		t.Fatal(err)
	}
	outDir := filepath.Join(t.TempDir(), "wf-out")
	planPath := filepath.Join(t.TempDir(), "plan.yaml")
	planYAML := "version: 1\n" +
		"workflow:\n" +
		"  name: compressed-workflow\n" +
		"  output_dir: " + outDir + "\n" +
		"defaults:\n" +
		"  input:\n" +
		"    from_dir: " + binDir + "\n" +
		"    prefix: mysql-bin.\n" +
		"  analyze:\n" +
		"    format: json\n" +
		"windows:\n" +
		"  - name: win1\n" +
		"    start: 2026-03-15T14:00:00Z\n" +
		"    end: 2026-03-15T15:00:00Z\n"
	if err := os.WriteFile(planPath, []byte(planYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	code, _, stderr := runRoot(t, "workflow", "run", planPath)
	if code != 0 {
		t.Fatalf("workflow run over .gz failed (%d): %s", code, stderr)
	}
	artifact, err := os.ReadFile(filepath.Join(outDir, "analyze", "win1.json"))
	if err != nil {
		t.Fatalf("read workflow artifact: %v", err)
	}
	doc := decodeAnalyzeParity(t, string(artifact))
	if doc.Summary.TotalRows == 0 {
		t.Fatalf("expected counted rows in workflow artifact: %s", artifact)
	}
}

func TestEncryptedBinlogReturnsExitCode9Unsupported(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	resetRootGlobals(t)

	encBytes := append(append([]byte{}, binlog.EncryptedBinlogMagic...), 0x01, 0x01, 0x00, 0x20)
	dir := t.TempDir()
	rawPath := filepath.Join(dir, "mysql-bin.000001")
	gzPath := filepath.Join(dir, "mysql-bin.000002.gz")
	zstPath := filepath.Join(dir, "mysql-bin.000003.zst")
	for p, body := range map[string][]byte{
		rawPath: encBytes,
		gzPath:  compressGzip(t, encBytes),
		zstPath: compressZstd(t, encBytes),
	} {
		if err := os.WriteFile(p, body, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	assertEncrypted := func(t *testing.T, code int, stdout, stderr, wantPath string) {
		t.Helper()
		if code != 9 {
			t.Fatalf("exit code = %d, want 9 (unsupported)\nstderr=%s", code, stderr)
		}
		if stdout != "" {
			t.Fatalf("stdout must be empty, got %q", stdout)
		}
		env := parseJSONError(t, stderr)
		if env.Error.Kind != "unsupported" || env.Error.Code != 9 {
			t.Fatalf("unexpected error kind/code: %+v", env)
		}
		if env.Error.Details["reason"] != "encrypted_binlog" {
			t.Fatalf("details.reason = %v, want encrypted_binlog", env.Error.Details["reason"])
		}
		if wantPath != "" && env.Error.Details["path"] != wantPath {
			t.Fatalf("details.path = %v, want %s", env.Error.Details["path"], wantPath)
		}
		for _, wantSub := range []string{"binlog_encryption=ON", "--host", "--socket", "--defaults-file"} {
			if !strings.Contains(env.Error.Message, wantSub) {
				t.Fatalf("message missing %q: %q", wantSub, env.Error.Message)
			}
		}
	}

	for _, tc := range []struct {
		name     string
		args     []string
		wantPath string
	}{
		{"analyze-raw", []string{"--error-format", "json", "analyze", rawPath}, rawPath},
		{"analyze-gz", []string{"--error-format", "json", "analyze", gzPath}, gzPath},
		{"analyze-zst", []string{"--error-format", "json", "analyze", zstPath}, zstPath},
		{"analyze-from-dir", []string{"--error-format", "json", "analyze", "--from-dir", dir, "--prefix", "mysql-bin."}, ""},
		{"flashback-raw", []string{"--error-format", "json", "flashback", rawPath}, rawPath},
		{"flashback-gz", []string{"--error-format", "json", "flashback", gzPath}, gzPath},
		{"redo-raw", []string{"--error-format", "json", "redo", rawPath}, rawPath},
		{"redo-zst", []string{"--error-format", "json", "redo", zstPath}, zstPath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runRoot(t, tc.args...)
			assertEncrypted(t, code, stdout, stderr, tc.wantPath)
		})
	}

	// Stdin piped raw and gzip-wrapped encrypted binlogs must report "stdin", never a temp spool path.
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"stdin-raw", encBytes},
		{"stdin-gz", compressGzip(t, encBytes)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			feedStdin(t, tc.data)
			code, stdout, stderr := runRoot(t, "--error-format", "json", "analyze", "-")
			assertEncrypted(t, code, stdout, stderr, "stdin")
			if strings.Contains(stderr, "binlogviz-stdin-") {
				t.Fatalf("stdin encrypted error leaked temp path: %s", stderr)
			}
		})
	}

	// Workflow run over encrypted binlog directory must return exit 9 unsupported.
	t.Run("workflow-run", func(t *testing.T) {
		outDir := filepath.Join(t.TempDir(), "wf-enc")
		planPath := filepath.Join(t.TempDir(), "enc-plan.yaml")
		planYAML := "version: 1\n" +
			"workflow:\n" +
			"  name: enc-wf\n" +
			"  output_dir: " + outDir + "\n" +
			"defaults:\n" +
			"  input:\n" +
			"    from_dir: " + dir + "\n" +
			"    prefix: mysql-bin.\n" +
			"  analyze:\n" +
			"    format: json\n" +
			"windows:\n" +
			"  - name: win1\n" +
			"    start: 2026-03-15T14:00:00Z\n" +
			"    end: 2026-03-15T15:00:00Z\n"
		if err := os.WriteFile(planPath, []byte(planYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		code, _, stderr := runRoot(t, "--error-format", "json", "workflow", "run", planPath)
		if code != 9 {
			t.Fatalf("workflow run encrypted exit = %d, want 9\nstderr=%s", code, stderr)
		}
		env := parseJSONError(t, stderr)
		if env.Error.Kind != "unsupported" || env.Error.Details["reason"] != "encrypted_binlog" {
			t.Fatalf("workflow run error = %+v", env)
		}
	})

	// Localized zh-CN error keeps stable kind/code/reason.
	t.Run("zh-CN", func(t *testing.T) {
		code, stdout, stderr := runRoot(t, "--lang", "zh-CN", "--error-format", "json", "analyze", rawPath)
		if code != 9 || stdout != "" {
			t.Fatalf("zh-CN exit=%d stdout=%q stderr=%s", code, stdout, stderr)
		}
		env := parseJSONError(t, stderr)
		if env.Error.Kind != "unsupported" || env.Error.Code != 9 || env.Error.Details["reason"] != "encrypted_binlog" {
			t.Fatalf("zh-CN envelope = %+v", env)
		}
		if !strings.Contains(env.Error.Message, "静态加密") || !strings.Contains(env.Error.Message, "--host") {
			t.Fatalf("zh-CN message = %q", env.Error.Message)
		}
	})
}

func TestCorruptCompressedArchivesReturnExitCode5(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	resetRootGlobals(t)

	fixture := mustFixturePath(t, "minimal.binlog")
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	gz := compressGzip(t, raw)
	zst := compressZstd(t, raw)

	dir := t.TempDir()
	cases := []struct {
		name       string
		data       []byte
		wantReason string
		wantFormat string
	}{
		{"truncated-gz", gz[:len(gz)/2], "corrupt_archive", "gzip"},
		{"truncated-zst", zst[:len(zst)/2], "corrupt_archive", "zstd"},
		{"valid-gz-truncated-binlog", compressGzip(t, raw[:200]), "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, tc.name)
			if err := os.WriteFile(path, tc.data, 0o600); err != nil {
				t.Fatal(err)
			}
			code, stdout, stderr := runRoot(t, "--error-format", "json", "analyze", path)
			if code != 5 {
				t.Fatalf("%s: exit = %d, want 5\nstderr=%s", tc.name, code, stderr)
			}
			if stdout != "" {
				t.Fatalf("%s: stdout must be empty, got %q", tc.name, stdout)
			}
			env := parseJSONError(t, stderr)
			if env.Error.Kind != "corrupt" || env.Error.Code != 5 {
				t.Fatalf("%s: envelope = %+v", tc.name, env)
			}
			if tc.wantReason != "" && env.Error.Details["reason"] != tc.wantReason {
				t.Fatalf("%s: reason = %v, want %s", tc.name, env.Error.Details["reason"], tc.wantReason)
			}
			if tc.wantFormat != "" && env.Error.Details["format"] != tc.wantFormat {
				t.Fatalf("%s: format = %v, want %s", tc.name, env.Error.Details["format"], tc.wantFormat)
			}
		})
	}
}
