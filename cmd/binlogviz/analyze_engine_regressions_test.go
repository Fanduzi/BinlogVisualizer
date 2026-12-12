// Package binlogviz verifies engine, discovery, parser, and analyzer regression fixes.
package binlogviz

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"

	"binlogviz/internal/clierr"
	"binlogviz/internal/model"
)

func TestAnalyzeMultiFileMissingFormatDescriptionExitsCorrupt(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	valid := mustFixturePath(t, "mysql-8.0.46-committed-duration.binlog")
	data, err := os.ReadFile(valid)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	magicOnly := filepath.Join(dir, "magic-only.binlog")
	if err := os.WriteFile(magicOnly, data[:4], 0o600); err != nil {
		t.Fatal(err)
	}
	noFDE := filepath.Join(dir, "magic-gtid-no-fde.binlog")
	if err := os.WriteFile(noFDE, append(append([]byte{}, data[:4]...), data[197:276]...), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		args []string
		pipe []byte
	}{
		{"valid then magic-only file", []string{"--format", "json", valid, magicOnly}, nil},
		{"valid then magic-only stdin", []string{"--format", "json", valid, "-"}, data[:4]},
		{"valid then non-FDE file", []string{"--format", "json", valid, noFDE}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.pipe != nil {
				feedStdin(t, tc.pipe)
			}
			stdout, stderr, runErr := executeAnalyzeLikeMain(t, tc.args...)
			if ExitCode(runErr) != 5 {
				t.Fatalf("exit=%d err=%v stdout=%q stderr=%q, want exit 5 (corrupt)", ExitCode(runErr), runErr, stdout, stderr)
			}
			if kind, _ := ErrorKind(runErr); kind != clierr.KindCorrupt {
				t.Fatalf("kind=%q, want corrupt", kind)
			}
			if stdout != "" {
				t.Fatalf("failed multi-file analyze emitted report: %q", stdout)
			}
		})
	}

	// MapReduce fallback: a >2 MiB valid first file still fails exit 5 when
	// followed by a magic-only second file.
	bigValid := padBinlogPastMapReduce(t, valid)
	stdout, _, runErr := executeAnalyzeLikeMain(t, "--format", "json", bigValid, magicOnly)
	if ExitCode(runErr) != 5 || stdout != "" {
		t.Fatalf("large+magic-only: exit=%d err=%v stdout=%q, want exit 5", ExitCode(runErr), runErr, stdout)
	}

	// Preserve exit 2 for a valid file containing ONLY an FDE.
	fdeOnly := writeFormatDescriptionOnlyBinlog(t)
	stdout, stderr, runErr := executeAnalyzeLikeMain(t, fdeOnly)
	assertAnalyzeNoDataExit(t, stdout, stderr, runErr, "no analyzable events")
}

func TestAnalyzeLongPrimaryKeyHotRowsAndRowDiffPastByte64(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	path := buildLongSKUUpdateBinlog(t)

	for _, tc := range []struct {
		name     string
		showRows bool
	}{
		{"default", false},
		{"show-rows", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"--format", "json", path}
			if tc.showRows {
				args = append(args, "--show-rows")
			}
			stdout, stderr, err := executeAnalyzeLikeMain(t, args...)
			if err != nil {
				t.Fatalf("analyze (%s): %v\n%s", tc.name, err, stderr)
			}
			var doc struct {
				HotRows []struct {
					Schema       string `json:"schema"`
					Table        string `json:"table"`
					PrimaryKey   string `json:"primary_key"`
					Touches      int    `json:"touches"`
					Transactions int    `json:"transactions"`
				} `json:"hot_rows"`
				Transactions []struct {
					Rows []struct {
						Changed []string `json:"changed"`
					} `json:"rows"`
				} `json:"transactions"`
			}
			if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
				t.Fatalf("unmarshal json: %v\n%s", err, stdout)
			}
			if len(doc.HotRows) != 2 {
				t.Fatalf("hot_rows count = %d (%+v), want 2 distinct long keys", len(doc.HotRows), doc.HotRows)
			}
			wantDisplay := "sku=" + strings.Repeat("a", model.MaxRowValueBytes) + model.TruncationMarker(model.MaxRowValueBytes, model.MaxRowValueBytes+1) + ", wh=1"
			for i, hr := range doc.HotRows {
				if hr.Touches != 1 || hr.Transactions != 1 || hr.PrimaryKey != wantDisplay {
					t.Fatalf("hot_rows[%d] = %+v, want 1 touch / 1 txn / %q", i, hr, wantDisplay)
				}
			}
			if tc.showRows {
				if len(doc.Transactions) != 1 || len(doc.Transactions[0].Rows) != 2 {
					t.Fatalf("transactions rows = %+v, want 2 update rows", doc.Transactions)
				}
				for i, row := range doc.Transactions[0].Rows {
					if len(row.Changed) != 1 || row.Changed[0] != "sku" {
						t.Fatalf("row[%d].changed = %v, want [sku]", i, row.Changed)
					}
				}
			}
		})
	}

	// Text --show-rows must not report "(no column changed)" when sku differs past byte 64.
	textOut, textErr, err := executeAnalyzeLikeMain(t, "--format", "text", "--show-rows", path)
	if err != nil {
		t.Fatalf("text --show-rows: %v\n%s", err, textErr)
	}
	if strings.Contains(textOut, "(no column changed)") {
		t.Fatalf("text --show-rows reported no column changed:\n%s", textOut)
	}
	if !strings.Contains(textOut, "sku=") {
		t.Fatalf("text --show-rows missing changed sku column:\n%s", textOut)
	}
}

func TestAnalyzeMappedLongRowsQueryFingerprintParity(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	longSQL := "INSERT /*" + strings.Repeat("x", 4500) + "*/ INTO users VALUES (123)"
	path, beginPos := buildMappedLongRowsQueryBinlog(t, longSQL)

	type fpDoc struct {
		StatementFingerprints []struct {
			Fingerprint string `json:"fingerprint"`
			Statements  int    `json:"statements"`
			Rows        int    `json:"rows"`
		} `json:"statement_fingerprints"`
		Transactions []struct {
			QueryTruncated     bool `json:"query_truncated"`
			QueryOriginalBytes int  `json:"query_original_bytes"`
		} `json:"transactions"`
	}
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"mapped-default", []string{"--format", "json", path}},
		{"mapped-start-position", []string{"--format", "json", "--start-position", strconv.FormatInt(beginPos, 10), path}},
		{"serial-show-rows", []string{"--format", "json", "--show-rows", path}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, err := executeAnalyzeLikeMain(t, tc.args...)
			if err != nil {
				t.Fatalf("%s: %v\n%s", tc.name, err, stderr)
			}
			var doc fpDoc
			if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
				t.Fatalf("unmarshal %s: %v\n%s", tc.name, err, stdout)
			}
			if len(doc.StatementFingerprints) == 0 || doc.StatementFingerprints[0].Fingerprint != "insert" {
				t.Fatalf("%s fingerprints = %+v, want [insert]", tc.name, doc.StatementFingerprints)
			}
			foundTruncated := false
			for _, txn := range doc.Transactions {
				if txn.QueryTruncated && txn.QueryOriginalBytes == len(longSQL) {
					foundTruncated = true
					break
				}
			}
			if !foundTruncated {
				t.Fatalf("%s txns = %+v, want a transaction with query_truncated=true and original_bytes=%d", tc.name, doc.Transactions, len(longSQL))
			}
		})
	}
}

func TestIndexFileRelativeFromDirAcceptsDotSlashEntry(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	src := mustFixturePath(t, "mysql-8.0.46-committed-duration.binlog")
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	parent := t.TempDir()
	sub := filepath.Join(parent, "logs")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "mysql-bin.000001"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "binlog.index"), []byte("./mysql-bin.000001\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(parent, "escape.binlog"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "escape.index"), []byte("../escape.binlog\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Chdir(parent)
	stdout, stderr, err := executeAnalyzeLikeMain(t, "--from-dir", "logs", "--index-file", "binlog.index", "--format", "json")
	if err != nil {
		t.Fatalf("relative --from-dir with ./ entry failed: exit=%d err=%v\n%s", ExitCode(err), err, stderr)
	}
	var doc struct {
		Summary struct {
			TotalTransactions int `json:"total_transactions"`
		} `json:"summary"`
	}
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if doc.Summary.TotalTransactions != 2 {
		t.Fatalf("total_transactions=%d, want 2", doc.Summary.TotalTransactions)
	}

	// Traversal escapes must remain rejected with exit 4 under relative --from-dir.
	_, _, err = executeAnalyzeLikeMain(t, "--from-dir", "logs", "--index-file", "escape.index", "--format", "json")
	if ExitCode(err) != 4 || !strings.Contains(err.Error(), "resolves outside") {
		t.Fatalf("relative escape: exit=%d err=%v, want exit 4 resolves outside", ExitCode(err), err)
	}
}

func TestAnalyzeWrongFlavorGTIDSelectorExitsErrorNotCorrupt(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	mysqlFixture := mustFixturePath(t, "mysql-8.0.46-committed-duration.binlog")

	code, _, stderr := runRoot(t, "analyze", "--error-format", "json", "--include-gtids", "0-1-1", mysqlFixture)
	if code != 1 {
		t.Fatalf("wrong-flavor GTID selector exit=%d, want 1 (error, not corrupt 5); stderr=%s", code, stderr)
	}
	var errDoc struct {
		Error struct {
			Kind    string `json:"kind"`
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(stderr)), &errDoc); err != nil {
		t.Fatalf("unmarshal json error %q: %v", stderr, err)
	}
	if errDoc.Error.Kind != string(clierr.KindError) || errDoc.Error.Code != 1 {
		t.Fatalf("json error = %+v, want kind=error code=1", errDoc.Error)
	}
	if !strings.Contains(errDoc.Error.Message, "conflicts with input flavor") {
		t.Fatalf("unexpected message: %q", errDoc.Error.Message)
	}
}

func buildLongSKUUpdateBinlog(t *testing.T) string {
	t.Helper()
	src := mustFixturePath(t, "mysql-8.0.46-hot-rows-full.binlog")
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	var fde, gtid, begin, invMap, xid []byte
	for pos := 4; pos+19 <= len(data); {
		size := int(binary.LittleEndian.Uint32(data[pos+9 : pos+13]))
		frame := append([]byte(nil), data[pos:pos+size]...)
		kind := replication.EventType(frame[4])
		switch kind {
		case replication.FORMAT_DESCRIPTION_EVENT:
			if fde == nil {
				fde = frame
			}
		case replication.GTID_EVENT:
			if gtid == nil {
				gtid = frame
			}
		case replication.QUERY_EVENT:
			if begin == nil && bytes.HasSuffix(frame[:len(frame)-4], []byte("BEGIN")) {
				begin = frame
			}
		case replication.TABLE_MAP_EVENT:
			if invMap == nil && bytes.Contains(frame, []byte("inventory\x00")) {
				invMap = frame
			}
		case replication.XID_EVENT:
			if xid == nil {
				xid = frame
			}
		}
		pos += size
	}
	if fde == nil || gtid == nil || begin == nil || invMap == nil || xid == nil {
		t.Fatal("hot-rows-full fixture missing required template frames")
	}

	// Widen shop.inventory.sku VARCHAR metadata from 64 bytes (0x0040) to 512 bytes (0x0200).
	body := invMap[replication.EventHeaderSize : len(invMap)-replication.BinlogChecksumLength]
	tableID := append([]byte(nil), body[:6]...)
	// Skip table_id(6) + flags(2) + schemaLen(1)+schema+NUL + tableLen(1)+table+NUL + colCount(1) + colTypes(3) + metaLen(1).
	p := 6 + 2
	p += 1 + int(body[p]) + 1
	p += 1 + int(body[p]) + 1
	colCount := int(body[p])
	p += 1 + colCount
	if colCount != 3 || body[p] != 2 {
		t.Fatalf("unexpected inventory table map layout: colCount=%d metaLen=%d", colCount, body[p])
	}
	binary.LittleEndian.PutUint16(body[p+1:p+3], 512)

	// Encode two UPDATE pairs with 65-byte SKUs sharing a 64-byte prefix.
	prefix := strings.Repeat("a", model.MaxRowValueBytes)
	updBody := make([]byte, 0, 512)
	updBody = append(updBody, tableID...)
	updBody = append(updBody, 1, 0) // STMT_END_F
	updBody = append(updBody, 2, 0) // extra_data_length=2
	updBody = append(updBody, 3)    // column_count=3
	updBody = append(updBody, 0x07, 0x07)
	appendRow := func(sku string, wh, qty int32) {
		updBody = append(updBody, 0x00) // null bitmap
		updBody = binary.LittleEndian.AppendUint16(updBody, uint16(len(sku)))
		updBody = append(updBody, sku...)
		updBody = binary.LittleEndian.AppendUint32(updBody, uint32(wh))
		updBody = binary.LittleEndian.AppendUint32(updBody, uint32(qty))
	}
	appendRow(prefix+"b", 1, 10)
	appendRow(prefix+"c", 1, 10)
	appendRow(prefix+"d", 1, 10)
	appendRow(prefix+"e", 1, 10)

	ts := binary.LittleEndian.Uint32(invMap[0:4])
	serverID := binary.LittleEndian.Uint32(invMap[5:9])
	updFrame := makeChecksummedFrame(ts, replication.UPDATE_ROWS_EVENTv2, serverID, updBody)

	out := assembleChecksummedBinlog(fde, gtid, begin, invMap, updFrame, xid)
	path := filepath.Join(t.TempDir(), "long-sku-update.binlog")
	if err := os.WriteFile(path, out, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func buildMappedLongRowsQueryBinlog(t *testing.T, sql string) (string, int64) {
	t.Helper()
	src := mustFixturePath(t, "mysql-8.0.46-committed-duration.binlog")
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	var frames [][]byte
	inserted := false
	for pos := 4; pos+19 <= len(data); {
		size := int(binary.LittleEndian.Uint32(data[pos+9 : pos+13]))
		frame := append([]byte(nil), data[pos:pos+size]...)
		kind := replication.EventType(frame[4])
		if !inserted && kind == replication.TABLE_MAP_EVENT {
			ts := binary.LittleEndian.Uint32(frame[0:4])
			serverID := binary.LittleEndian.Uint32(frame[5:9])
			rqBody := append([]byte{0}, sql...)
			frames = append(frames, makeChecksummedFrame(ts, replication.ROWS_QUERY_EVENT, serverID, rqBody))
			inserted = true
		}
		frames = append(frames, frame)
		pos += size
	}
	if !inserted {
		t.Fatal("fixture missing TABLE_MAP_EVENT")
	}
	out := assembleChecksummedBinlog(frames...)
	// Find the first BEGIN event's start position after re-laying out frames.
	beginPos := int64(0)
	for pos := 4; pos+19 <= len(out); {
		size := int(binary.LittleEndian.Uint32(out[pos+9 : pos+13]))
		if replication.EventType(out[pos+4]) == replication.QUERY_EVENT {
			beginPos = int64(pos)
			break
		}
		pos += size
	}
	if beginPos == 0 {
		t.Fatal("missing BEGIN position")
	}
	out = appendHeartbeatPadding(out, mapReduceMinBytes+64)
	path := filepath.Join(t.TempDir(), "mapped-long-rows-query.binlog")
	if err := os.WriteFile(path, out, 0o600); err != nil {
		t.Fatal(err)
	}
	return path, beginPos
}

func padBinlogPastMapReduce(t *testing.T, src string) string {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	padded := appendHeartbeatPadding(data, mapReduceMinBytes+64)
	path := filepath.Join(t.TempDir(), "padded-valid.binlog")
	if err := os.WriteFile(path, padded, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func appendHeartbeatPadding(binlogData []byte, minSize int64) []byte {
	out := append([]byte(nil), binlogData...)
	hbBody := bytes.Repeat([]byte{'h'}, 16<<10)
	for int64(len(out)) < minSize {
		frame := makeChecksummedFrame(0, replication.HEARTBEAT_EVENT, 1, hbBody)
		binary.LittleEndian.PutUint32(frame[13:17], uint32(len(out)+len(frame)))
		crcOff := len(frame) - replication.BinlogChecksumLength
		binary.LittleEndian.PutUint32(frame[crcOff:], crc32.ChecksumIEEE(frame[:crcOff]))
		out = append(out, frame...)
	}
	return out
}

func makeChecksummedFrame(ts uint32, kind replication.EventType, serverID uint32, body []byte) []byte {
	size := replication.EventHeaderSize + len(body) + replication.BinlogChecksumLength
	frame := make([]byte, size)
	binary.LittleEndian.PutUint32(frame[0:4], ts)
	frame[4] = byte(kind)
	binary.LittleEndian.PutUint32(frame[5:9], serverID)
	binary.LittleEndian.PutUint32(frame[9:13], uint32(size))
	copy(frame[replication.EventHeaderSize:], body)
	crcOff := size - replication.BinlogChecksumLength
	binary.LittleEndian.PutUint32(frame[crcOff:], crc32.ChecksumIEEE(frame[:crcOff]))
	return frame
}

func assembleChecksummedBinlog(frames ...[]byte) []byte {
	out := append([]byte(nil), replication.BinLogFileHeader...)
	for _, raw := range frames {
		frame := append([]byte(nil), raw...)
		binary.LittleEndian.PutUint32(frame[9:13], uint32(len(frame)))
		binary.LittleEndian.PutUint32(frame[13:17], uint32(len(out)+len(frame)))
		crcOff := len(frame) - replication.BinlogChecksumLength
		binary.LittleEndian.PutUint32(frame[crcOff:], crc32.ChecksumIEEE(frame[:crcOff]))
		out = append(out, frame...)
	}
	return out
}
