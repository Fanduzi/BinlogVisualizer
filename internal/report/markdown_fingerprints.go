// Package report renders Statement Fingerprints in Markdown reports.
package report

import (
	"fmt"
	"strings"

	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
)

func mdStatementFingerprints(buf *strings.Builder, result model.AnalysisResult, opts Options) {
	if len(result.StatementFingerprints) == 0 && result.FingerprintOverflow == 0 && !opts.ShowFingerprints {
		return
	}
	buf.WriteString("## " + i18n.T("report.text.statementFingerprints") + "\n\n")
	if len(result.StatementFingerprints) == 0 {
		if !result.SQLContextAvailable {
			buf.WriteString("_" + i18n.T("report.placeholder.noRowsQueryText") + "_\n\n")
		} else {
			buf.WriteString("_" + i18n.T("report.placeholder.noFingerprints") + "_\n\n")
		}
		if result.FingerprintOverflow > 0 {
			buf.WriteString("_" + i18n.Tf("report.text.fingerprintsOverflow", map[string]any{"Count": result.FingerprintOverflow}) + "_\n\n")
		}
		return
	}

	listed := limitFingerprints(result.StatementFingerprints, opts.TopFingerprints)
	showSample := opts.SQLContextMode != SQLContextOff && fingerprintsHaveSample(listed)
	if showSample {
		fmt.Fprintf(buf, "| # | %s | %s | %s | %s | %s | %s |\n",
			i18n.T("report.html.analyze.fingerprint"),
			i18n.T("report.html.common.rows"),
			i18n.T("report.html.analyze.statements"),
			i18n.T("report.html.analyze.share"),
			i18n.T("report.html.analyze.tables"),
			i18n.T("report.label.sample"),
		)
		buf.WriteString("|---|---|---:|---:|---:|---|---|\n")
	} else {
		fmt.Fprintf(buf, "| # | %s | %s | %s | %s | %s |\n",
			i18n.T("report.html.analyze.fingerprint"),
			i18n.T("report.html.common.rows"),
			i18n.T("report.html.analyze.statements"),
			i18n.T("report.html.analyze.share"),
			i18n.T("report.html.analyze.tables"),
		)
		buf.WriteString("|---|---|---:|---:|---:|---|\n")
	}
	for i, fp := range listed {
		normalized := model.FormatQuerySummary(fp.Fingerprint, len(fp.Fingerprint))
		if showSample {
			fmt.Fprintf(buf, "| %d | %s | %s | %s | %.1f%% | %s | %s |\n",
				i+1,
				mdCell(normalized),
				formatInt(fp.Rows),
				formatInt(fp.Statements),
				fp.ShareOfRows*100,
				mdCell(delimitedCountMap(fp.Tables)),
				mdCell(fp.Sample),
			)
		} else {
			fmt.Fprintf(buf, "| %d | %s | %s | %s | %.1f%% | %s |\n",
				i+1,
				mdCell(normalized),
				formatInt(fp.Rows),
				formatInt(fp.Statements),
				fp.ShareOfRows*100,
				mdCell(delimitedCountMap(fp.Tables)),
			)
		}
	}
	if omitted := len(result.StatementFingerprints) - len(listed); omitted > 0 {
		buf.WriteString("\n_" + i18n.Tf("report.text.fingerprintsOmitted", map[string]any{"Count": omitted}) + "_\n")
	}
	if result.FingerprintOverflow > 0 {
		buf.WriteString("\n_" + i18n.Tf("report.text.fingerprintsOverflow", map[string]any{"Count": result.FingerprintOverflow}) + "_\n")
	}
	buf.WriteString("\n")
}

func fingerprintsHaveSample(fps []model.StatementFingerprint) bool {
	for _, fp := range fps {
		if strings.TrimSpace(fp.Sample) != "" {
			return true
		}
	}
	return false
}
