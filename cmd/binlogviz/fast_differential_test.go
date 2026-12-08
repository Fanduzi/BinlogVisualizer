package binlogviz

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"

	"binlogviz/internal/analyzer"
	"binlogviz/internal/binlog"
	"binlogviz/internal/clierr"
)

func TestFastDifferentialAnalyzeJSON(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	fixtureDir := filepath.Dir(mustFixturePath(t, "minimal.binlog"))
	fixtures, err := filepath.Glob(filepath.Join(fixtureDir, "*.binlog"))
	if err != nil || len(fixtures) == 0 {
		t.Fatalf("fixtures: %v (%d files)", err, len(fixtures))
	}
	const schema = `CREATE TABLE Shop.Counters (label VARCHAR(32), id INT UNSIGNED PRIMARY KEY, n INT);
		CREATE TABLE shop.inventory (sku VARCHAR(16), wh INT, qty INT, PRIMARY KEY (sku, wh));`
	for _, path := range fixtures {
		name := filepath.Base(path)
		wantExit := 0
		switch name {
		case "payload_inner_bad_query.binlog", "payload_inner_panic.binlog":
			wantExit = 5
		case "mysql-8.0.46-open-begin-dml.binlog":
			wantExit = 1
		}
		t.Run(name, func(t *testing.T) { assertFastJSON(t, []string{path}, "", wantExit) })
	}
	t.Run("minimal-with-schema-file", func(t *testing.T) {
		out := assertFastJSON(t, []string{mustFixturePath(t, "mysql-8.0.46-hot-rows-minimal.binlog")}, schema, 0)
		if !strings.Contains(out, `"key_source": "schema_file"`) || !strings.Contains(out, `"primary_key": "id=7"`) {
			t.Fatal("expected schema-derived hot rows")
		}
	})
	t.Run("mixed-schema-and-binlog-keys", func(t *testing.T) {
		assertFastJSON(t, []string{
			mustFixturePath(t, "mysql-8.0.46-hot-rows-minimal.binlog"),
			mustFixturePath(t, "mysql-8.0.46-hot-rows-full.binlog"),
		}, schema, 0)
	})
	t.Run("xa", func(t *testing.T) {
		out := assertFastJSON(t, []string{fastXAOracleFixture(t)}, "", 0)
		if !strings.Contains(out, `"xa_xid":`) {
			t.Fatal("expected XA transactions in the report")
		}
	})
}

func assertFastJSON(t *testing.T, paths []string, schema string, wantExit int) string {
	t.Helper()
	want, wantErr := fastOracleJSON(t, paths, schema, true)
	got, gotErr := fastOracleJSON(t, paths, schema, false)
	if ExitCode(wantErr) != wantExit || ExitCode(gotErr) != wantExit {
		t.Fatalf("fast: %v; legacy: %v", gotErr, wantErr)
	}
	if got != want {
		i := 0
		for i < min(len(got), len(want)) && got[i] == want[i] {
			i++
		}
		t.Fatalf("JSON differs at byte %d\nfast:   %q\nlegacy: %q", i, got[max(0, i-60):min(len(got), i+160)], want[max(0, i-60):min(len(want), i+160)])
	}
	return got
}

func fastOracleJSON(t *testing.T, paths []string, schema string, legacy bool) (string, error) {
	t.Helper()
	p := binlog.NewParser()
	a := testAnalysis{parser: p}
	applySchemaCatalog(p, &a.reportOpts, &analyzeOptions{schemaSQL: schema})
	if legacy {
		// Other packages cannot import binlog's export_test.go. Row capture
		// selects the exact decoder publicly, and the adapter drops its images.
		p.(binlog.RowImageParser).SetCaptureRowImages(true)
		a.parser = differentialLegacyParser{Parser: p, ProgressParser: p.(binlog.ProgressParser)}
	}
	out, _, err := captureStdoutStderrRun(t, func() error {
		return a.run(paths, analyzer.DefaultOptions(), "json")
	})
	if err != nil {
		kind, details := ErrorKind(err)
		out += string(clierr.JSONLine(kind, ExitCode(err), err.Error(), details))
	}
	return out, err
}

type differentialLegacyParser struct {
	binlog.Parser
	binlog.ProgressParser
}

func (p differentialLegacyParser) ParseFilesWithProgress(paths []string, progress func(binlog.ParseProgress), handler func(binlog.RawEvent) error) error {
	return p.ProgressParser.ParseFilesWithProgress(paths, progress, func(raw binlog.RawEvent) error {
		raw.RowImages, raw.RowImagesOmitted = nil, 0
		return handler(raw)
	})
}

func fastXAOracleFixture(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(mustFixturePath(t, "mysql-8.0.46-hot-rows-full.binlog"))
	if err != nil {
		t.Fatal(err)
	}
	const first = 4
	fdeEnd := first + int(binary.LittleEndian.Uint32(data[first+9:]))
	data = data[:fdeEnd]
	const xid = "X'6f7261636c65',X'',1"
	for i, action := range []string{"XA START " + xid, "XA END " + xid, "", "XA COMMIT " + xid} {
		eventType := replication.QUERY_EVENT
		body := make([]byte, 14) // fixed query header, then empty schema's NUL
		binary.LittleEndian.PutUint32(body, 3)
		body = append(body, action...)
		if action == "" {
			eventType = replication.XA_PREPARE_LOG_EVENT
			body = make([]byte, 13) // one-phase flag, format, gtrid and bqual lengths
			binary.LittleEndian.PutUint32(body[1:], 1)
			binary.LittleEndian.PutUint32(body[5:], uint32(len("oracle")))
			body = append(body, "oracle"...)
		}
		at := len(data)
		size := replication.EventHeaderSize + len(body) + 4
		data = append(data, make([]byte, size)...)
		event := data[at:]
		binary.LittleEndian.PutUint32(event, uint32(1_700_000_000+i))
		event[4] = byte(eventType)
		binary.LittleEndian.PutUint32(event[5:], 1)
		binary.LittleEndian.PutUint32(event[9:], uint32(size))
		binary.LittleEndian.PutUint32(event[13:], uint32(len(data)))
		copy(event[replication.EventHeaderSize:], body)
		binary.LittleEndian.PutUint32(event[size-4:], crc32.ChecksumIEEE(event[:size-4]))
	}
	path := filepath.Join(t.TempDir(), "xa.binlog")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
