// Package report verifies Statement Fingerprints rendering in Markdown and HTML
// reports, including escaping/XSS safety, bounding, overflow, localization, and
// copyable follow-up CLI hint snippets.
package report

import (
	"strings"
	"testing"
	"time"

	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
)

func sampleFingerprintResult() model.AnalysisResult {
	t0 := time.Date(2026, 4, 15, 10, 5, 0, 0, time.UTC)
	return model.AnalysisResult{
		SQLContextAvailable: true,
		Summary: model.WorkloadSummary{
			TotalTransactions: 3,
			TotalRows:         1000,
			TotalEvents:       12,
			StartTime:         t0,
			EndTime:           t0.Add(2 * time.Minute),
			Duration:          2 * time.Minute,
		},
		Tables: []model.TableStats{
			{Schema: "shop", Table: "orders", TotalRows: 800, DeleteRows: 800, TxnCount: 2},
			{Schema: "shop", Table: "audit", TotalRows: 200, InsertRows: 200, TxnCount: 1},
		},
		Transactions: []model.Transaction{
			withFullReplaySpan(model.Transaction{
				TxnKey:          "gtid:11111111-1111-1111-1111-111111111111:42",
				GTID:            "11111111-1111-1111-1111-111111111111:42",
				Completeness:    model.TransactionComplete,
				TotalRows:       800,
				Duration:        2 * time.Second,
				BinlogPathStart: "/var/lib/mysql/mysql-bin.000008",
				BinlogPathEnd:   "/var/lib/mysql/mysql-bin.000008",
				PositionStart:   385,
				PositionEnd:     4096,
				Tables:          map[string]int{"shop.orders": 800},
				Operations:      map[string]int{"DELETE": 800},
			}),
		},
		StatementFingerprints: []model.StatementFingerprint{
			{
				Fingerprint: "delete from shop.orders where id in (?)",
				Sample:      "DELETE FROM shop.orders WHERE id IN (1, 2, 3)",
				Statements:  4,
				Rows:        800,
				ShareOfRows: 0.8,
				Tables:      map[string]int{"shop.orders": 800},
			},
			{
				Fingerprint: "insert into shop.audit values (?)",
				Sample:      "INSERT INTO shop.audit VALUES (10, 'ok')",
				Statements:  2,
				Rows:        200,
				ShareOfRows: 0.2,
				Tables:      map[string]int{"shop.audit": 200},
			},
		},
		FingerprintOverflow: 5,
		Diagnostics: model.Diagnostics{
			FileCoverage: model.FileCoverage{
				Selected: []model.FileCoverageItem{{
					BinlogPath: "/var/lib/mysql/mysql-bin.000008",
					Reason:     "selected",
					Size:       8192,
				}},
			},
			HotIntervals: []model.MinuteBucket{{
				Minute:     t0,
				TotalRows:  800,
				TxnCount:   2,
				EventCount: 8,
			}},
		},
	}
}

func TestRenderMarkdownStatementFingerprintsFullAndBounded(t *testing.T) {
	forceEnglishReportLocale(t)

	res := sampleFingerprintResult()
	out, err := Render(res, Options{TopFingerprints: 1, TopFingerprintsSet: true}, "markdown")
	if err != nil {
		t.Fatalf("Render markdown: %v", err)
	}
	for _, want := range []string{
		"## Statement Fingerprints",
		"| # | Fingerprint | Rows | Statements | Share | Tables | Sample |",
		"| 1 | delete from shop.orders where id in (?) | 800 | 4 | 80.0% | shop.orders=800 | DELETE FROM shop.orders WHERE id IN (1, 2, 3) |",
		"… and 1 more fingerprint groups",
		"fingerprint tracker cap reached: 5 statement occurrences not grouped",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in markdown:\n%s", want, out)
		}
	}
	if strings.Contains(out, "insert into shop.audit") {
		t.Fatalf("expected second fingerprint to be omitted by TopFingerprints=1:\n%s", out)
	}
}

func TestRenderMarkdownStatementFingerprintsSQLContextOffAndEscaping(t *testing.T) {
	forceEnglishReportLocale(t)

	res := sampleFingerprintResult()
	res.StatementFingerprints = []model.StatementFingerprint{{
		Fingerprint: "update shop.orders set note = ? where tag = ? /* a|b\\c */\n",
		Sample:      "UPDATE shop.orders SET note = 'secret|pipe' WHERE tag = 'x'",
		Statements:  1,
		Rows:        10,
		ShareOfRows: 1.0,
		Tables:      map[string]int{"shop.orders|2": 10},
	}}
	res.FingerprintOverflow = 0

	offOut, err := Render(res, Options{SQLContextMode: SQLContextOff}, "markdown")
	if err != nil {
		t.Fatalf("Render markdown off: %v", err)
	}
	if strings.Contains(offOut, "secret|pipe") || strings.Contains(offOut, "| Sample |") {
		t.Fatalf("--sql-context off leaked sample column or value:\n%s", offOut)
	}
	if !strings.Contains(offOut, `a\|b\\c`) || !strings.Contains(offOut, `shop.orders\|2=10`) {
		t.Fatalf("expected pipe and backslash escaping in markdown table:\n%s", offOut)
	}
}

func TestRenderMarkdownStatementFingerprintsAbsentStates(t *testing.T) {
	forceEnglishReportLocale(t)

	// Default empty result omits the section.
	emptyOut, err := Render(model.AnalysisResult{}, Options{}, "markdown")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(emptyOut, "Statement Fingerprints") {
		t.Fatalf("expected empty markdown without --show-fingerprints to omit section:\n%s", emptyOut)
	}

	// With --show-fingerprints and no Rows_query text, prints explicit absent placeholder.
	absentOut, err := Render(model.AnalysisResult{}, Options{ShowFingerprints: true}, "markdown")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(absentOut, "## Statement Fingerprints") || !strings.Contains(absentOut, "no Rows_query statement text captured") {
		t.Fatalf("expected absent Rows_query placeholder:\n%s", absentOut)
	}

	// With SQLContextAvailable=true but no retained statements, prints no-retained placeholder.
	retainedOut, err := Render(model.AnalysisResult{SQLContextAvailable: true}, Options{Details: true}, "markdown")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(retainedOut, "no retained statement fingerprints") {
		t.Fatalf("expected no-retained placeholder:\n%s", retainedOut)
	}
}

func TestRenderHTMLStatementFingerprintsAndFollowupHints(t *testing.T) {
	forceEnglishReportLocale(t)

	res := sampleFingerprintResult()
	res.Diagnostics.LargestTransactions = []model.Transaction{res.Transactions[0]}

	out, err := Render(res, Options{TopFingerprints: 1, TopFingerprintsSet: true}, "html")
	if err != nil {
		t.Fatalf("Render html: %v", err)
	}

	evidenceIdx := strings.Index(out, `id="section-evidence"`)
	fpIdx := strings.Index(out, `id="statement-fingerprints"`)
	hintsIdx := strings.Index(out, `id="followup-cli-hints"`)
	if evidenceIdx < 0 || fpIdx < evidenceIdx || hintsIdx < fpIdx {
		t.Fatalf("expected statement-fingerprints and followup-cli-hints inside section-evidence (ev=%d fp=%d hints=%d)", evidenceIdx, fpIdx, hintsIdx)
	}

	for _, want := range []string{
		`id="statement-fingerprints-table"`,
		"delete from shop.orders where id in (?)",
		"DELETE FROM shop.orders WHERE id IN (1, 2, 3)",
		"80.0%",
		"shop.orders · 800",
		"and 1 more fingerprint groups",
		"fingerprint tracker cap reached: 5 statement occurrences not grouped",
		`data-copy="delete from shop.orders where id in (?)"`,
		"Follow-up CLI Commands",
		"binlogviz analyze /var/lib/mysql/mysql-bin.000008 --include-table shop.orders --show-fingerprints",
		"binlogviz analyze /var/lib/mysql/mysql-bin.000008 --start 2026-04-15T10:05:00Z --end 2026-04-15T10:06:00Z --details",
		"binlogviz flashback /var/lib/mysql/mysql-bin.000008 --include-gtids 11111111-1111-1111-1111-111111111111:42 --plan",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected HTML to contain %q", want)
		}
	}
	if strings.Contains(out, "insert into shop.audit") {
		t.Fatal("expected second fingerprint omitted by TopFingerprints=1")
	}
}

func TestRenderHTMLStatementFingerprintsSQLContextOffAndXSSSafety(t *testing.T) {
	forceEnglishReportLocale(t)

	res := sampleFingerprintResult()
	res.StatementFingerprints = []model.StatementFingerprint{{
		Fingerprint: `update shop.<script>alert(1)</script> set v = ?`,
		Sample:      `UPDATE shop.<script>alert(1)</script> SET v = 'secret-val'`,
		Statements:  2,
		Rows:        50,
		ShareOfRows: 1.0,
		Tables:      map[string]int{`shop."bad<b>"`: 50},
	}}
	res.Diagnostics.FileCoverage.Selected = []model.FileCoverageItem{{
		BinlogPath: `/tmp/my binlogs/mysql'bin.000001`,
		Reason:     "selected",
		Size:       1024,
	}}
	res.Transactions = nil

	// Check XSS escaping in summary mode (with sample visible).
	out, err := Render(res, Options{}, "html")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, `<script>alert(1)</script>`) {
		t.Fatal("unescaped <script> tag leaked into HTML report")
	}
	if !strings.Contains(out, `&lt;script&gt;alert(1)&lt;/script&gt;`) {
		t.Fatal("expected escaped fingerprint text in HTML")
	}
	if !strings.Contains(out, `&#39;/tmp/my binlogs/mysql&#39;\&#39;&#39;bin.000001&#39;`) {
		t.Fatalf("expected POSIX-quoted and HTML-escaped file path in follow-up CLI hint")
	}

	// Check --sql-context off hides sample completely.
	offOut, err := Render(res, Options{SQLContextMode: SQLContextOff}, "html")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(offOut, "secret-val") {
		t.Fatal("--sql-context off leaked sample value into HTML")
	}
	if !strings.Contains(offOut, `&lt;script&gt;alert(1)&lt;/script&gt;`) {
		t.Fatal("expected normalized fingerprint to remain visible under --sql-context off")
	}
}

func TestRenderHTMLFollowupHintsSuppressedForNonLocalInputs(t *testing.T) {
	forceEnglishReportLocale(t)

	for _, path := range []string{"stdin", "remote://db.internal:3306/mysql-bin.000001"} {
		res := sampleFingerprintResult()
		res.Transactions = nil
		res.Diagnostics.FileCoverage.Selected = []model.FileCoverageItem{{BinlogPath: path}}
		out, err := Render(res, Options{}, "html")
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if strings.Contains(out, `id="followup-cli-hints"`) {
			t.Fatalf("%s: expected non-local input to suppress follow-up CLI hints", path)
		}
	}
}

func TestRenderFingerprintsLocalizedChinese(t *testing.T) {
	t.Cleanup(func() { _ = i18n.Init("en") })
	if err := i18n.Init("zh-CN"); err != nil {
		t.Fatal(err)
	}

	res := sampleFingerprintResult()
	mdOut, err := Render(res, Options{}, "markdown")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"## 语句指纹", "语句数", "占比", "涉及表", "样例"} {
		if !strings.Contains(mdOut, want) {
			t.Fatalf("expected zh-CN markdown to contain %q:\n%s", want, mdOut)
		}
	}

	htmlOut, err := Render(res, Options{}, "html")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"语句指纹", "后续排查命令", "下钻分析（热点表）", "闪回干跑计划"} {
		if !strings.Contains(htmlOut, want) {
			t.Fatalf("expected zh-CN html to contain %q", want)
		}
	}
}
