// Package binlogviz verifies end-to-end Statement Fingerprints rendering for
// analyze --format markdown and --format html against real ROW fixtures.
package binlogviz

import (
	"strings"
	"testing"
)

func TestAnalyzeMarkdownAndHTMLRenderStatementFingerprintsEndToEnd(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	fixture := mustFixturePath(t, "mysql-8.0.46-dml-minimal.binlog")

	code, mdOut, stderr := runRoot(t, "analyze", "--format", "markdown", fixture)
	if code != 0 {
		t.Fatalf("markdown exit %d\nstderr=%s", code, stderr)
	}
	for _, want := range []string{
		"## Statement Fingerprints",
		"delete from shop.orders where id in (?)",
	} {
		if !strings.Contains(mdOut, want) {
			t.Fatalf("expected %q in markdown output:\n%s", want, mdOut)
		}
	}

	code, htmlOut, stderr := runRoot(t, "analyze", "--format", "html", "--output", "-", fixture)
	if code != 0 {
		t.Fatalf("html exit %d\nstderr=%s", code, stderr)
	}
	for _, want := range []string{
		`id="statement-fingerprints"`,
		"delete from shop.orders where id in (?)",
		`id="followup-cli-hints"`,
		"binlogviz analyze ",
		"binlogviz flashback ",
		"--plan",
	} {
		if !strings.Contains(htmlOut, want) {
			t.Fatalf("expected %q in html output", want)
		}
	}

	// --sql-context off must keep fingerprints while hiding raw samples in HTML.
	code, htmlOff, stderr := runRoot(t, "analyze", "--format", "html", "--output", "-", "--sql-context", "off", fixture)
	if code != 0 {
		t.Fatalf("html off exit %d\nstderr=%s", code, stderr)
	}
	if !strings.Contains(htmlOff, "delete from shop.orders where id in (?)") {
		t.Fatal("expected normalized fingerprint under --sql-context off")
	}
	if strings.Contains(htmlOff, `class="fingerprint-sample"`) {
		t.Fatal("expected sample text hidden under --sql-context off")
	}

	// Binlog without Rows_query text prints explicit absent note when --show-fingerprints is set.
	noQueryFixture := mustFixturePath(t, "mysql-8.0.46-check-table.binlog")
	code, absentHTML, stderr := runRoot(t, "analyze", "--format", "html", "--output", "-", "--show-fingerprints", noQueryFixture)
	if code != 0 {
		t.Fatalf("absent html exit %d\nstderr=%s", code, stderr)
	}
	if !strings.Contains(absentHTML, `id="statement-fingerprints"`) || !strings.Contains(absentHTML, "no Rows_query statement text captured") {
		t.Fatal("expected explicit absent Rows_query message in HTML with --show-fingerprints")
	}
}
