// Package report builds HTML view models for Statement Fingerprints and copyable follow-up CLI hints.
package report

import (
	"fmt"
	"strings"
	"time"

	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
	"binlogviz/internal/report/view"
)

type htmlFingerprintRow struct {
	Rank        int
	Fingerprint string
	Sample      string
	Rows        int
	Statements  int
	Share       string
	Tables      []htmlTxnTable
}

type htmlFollowupHint struct {
	Label   string
	Command string
}

func buildHTMLFingerprints(d *htmlReportData, result model.AnalysisResult, opts Options) {
	if len(result.StatementFingerprints) == 0 && result.FingerprintOverflow == 0 && !opts.ShowFingerprints {
		return
	}
	d.ShowStatementFingerprints = true
	if result.FingerprintOverflow > 0 {
		d.StatementFingerprintsOverflow = i18n.Tf("report.text.fingerprintsOverflow", map[string]any{"Count": result.FingerprintOverflow})
	}
	if len(result.StatementFingerprints) == 0 {
		if !result.SQLContextAvailable {
			d.StatementFingerprintsEmpty = i18n.T("report.placeholder.noRowsQueryText")
		} else {
			d.StatementFingerprintsEmpty = i18n.T("report.placeholder.noFingerprints")
		}
		return
	}

	listed := limitFingerprints(result.StatementFingerprints, opts.TopFingerprints)
	rows := make([]htmlFingerprintRow, 0, len(listed))
	for i, fp := range listed {
		sample := ""
		if opts.SQLContextMode != SQLContextOff {
			sample = strings.TrimSpace(fp.Sample)
		}
		rows = append(rows, htmlFingerprintRow{
			Rank:        i + 1,
			Fingerprint: model.FormatQuerySummary(fp.Fingerprint, len(fp.Fingerprint)),
			Sample:      sample,
			Rows:        fp.Rows,
			Statements:  fp.Statements,
			Share:       fmt.Sprintf("%.1f%%", fp.ShareOfRows*100),
			Tables:      sortedTxnTables(fp.Tables),
		})
	}
	d.StatementFingerprints = rows
	d.HasStatementFingerprints = len(rows) > 0
	if omitted := len(result.StatementFingerprints) - len(listed); omitted > 0 {
		d.StatementFingerprintsOmitted = i18n.Tf("report.text.fingerprintsOmitted", map[string]any{"Count": omitted})
	}
}

func buildHTMLFollowupHints(d *htmlReportData, result model.AnalysisResult, opts Options, built view.View) {
	inputArgs := followupInputArgs(result)
	if inputArgs == "" {
		return
	}

	hints := make([]htmlFollowupHint, 0, 3)
	topTable := topFollowupTable(result)
	if topTable != "" {
		hints = append(hints, htmlFollowupHint{
			Label:   i18n.T("report.html.analyze.followupAnalyzeTable"),
			Command: fmt.Sprintf("binlogviz analyze %s --include-table %s --show-fingerprints", inputArgs, shellQuoteArg(topTable)),
		})
	}
	if len(result.Diagnostics.HotIntervals) > 0 && !result.Diagnostics.HotIntervals[0].Minute.IsZero() {
		peak := result.Diagnostics.HotIntervals[0].Minute
		hints = append(hints, htmlFollowupHint{
			Label: i18n.T("report.html.analyze.followupAnalyzeWindow"),
			Command: fmt.Sprintf("binlogviz analyze %s --start %s --end %s --details",
				inputArgs,
				shellQuoteArg(opts.formatJSONTime(peak)),
				shellQuoteArg(opts.formatJSONTime(peak.Add(time.Minute))),
			),
		})
	}
	if cmd := buildTopFlashbackPlanHint(inputArgs, topTable, built.Key); cmd != "" {
		hints = append(hints, htmlFollowupHint{
			Label:   i18n.T("report.html.analyze.followupFlashbackPlan"),
			Command: cmd,
		})
	}
	d.FollowupHints = hints
	d.HasFollowupHints = len(hints) > 0
}

func buildTopFlashbackPlanHint(inputArgs, topTable string, keyTxns []model.Transaction) string {
	if len(keyTxns) > 0 {
		if cmd := flashbackPlanCmd(keyTxns[0]); cmd != "" {
			return cmd
		}
		if gtid := strings.TrimSpace(keyTxns[0].GTID); gtid != "" {
			return fmt.Sprintf("binlogviz flashback %s --include-gtids %s --plan", inputArgs, shellQuoteArg(gtid))
		}
	}
	if topTable != "" {
		return fmt.Sprintf("binlogviz flashback %s --include-table %s --plan", inputArgs, shellQuoteArg(topTable))
	}
	return ""
}

func flashbackPlanCmd(txn model.Transaction) string {
	if !txnReplayAvailable(txn) {
		return ""
	}
	span := txn.FullReplaySpan
	if span.BinlogPathStart != span.BinlogPathEnd {
		return ""
	}
	fileArg := replayFileArg(span.BinlogPathStart)
	if fileArg == "" {
		return ""
	}
	if gtid := strings.TrimSpace(txn.GTID); gtid != "" {
		return fmt.Sprintf("binlogviz flashback %s --include-gtids %s --plan", shellQuoteArg(fileArg), shellQuoteArg(gtid))
	}
	return fmt.Sprintf("binlogviz flashback %s --start-position %d --stop-position %d --plan",
		shellQuoteArg(fileArg), span.PositionStart, span.PositionEnd)
}

func followupInputArgs(result model.AnalysisResult) string {
	if result.Snapshot != nil && result.Snapshot.InputMode == "discovery" &&
		result.Snapshot.Input.FromDir != "" && result.Snapshot.Input.Prefix != "" {
		return fmt.Sprintf("--from-dir %s --prefix %s",
			shellQuoteArg(result.Snapshot.Input.FromDir),
			shellQuoteArg(result.Snapshot.Input.Prefix))
	}
	selected := result.Diagnostics.FileCoverage.Selected
	if len(selected) == 0 || len(selected) > 3 {
		return ""
	}
	parts := make([]string, 0, len(selected))
	for _, item := range selected {
		if isNonLocalBinlogPath(item.BinlogPath) {
			return ""
		}
		parts = append(parts, shellQuoteArg(item.BinlogPath))
	}
	return strings.Join(parts, " ")
}

func topFollowupTable(result model.AnalysisResult) string {
	if len(result.StatementFingerprints) > 0 {
		if tables := sortedTxnTables(result.StatementFingerprints[0].Tables); len(tables) > 0 {
			return tables[0].Name
		}
	}
	for _, t := range result.Tables {
		name := strings.Trim(strings.TrimSpace(t.Schema+"."+t.Table), ".")
		if name != "" {
			return name
		}
	}
	return ""
}

func shellQuoteArg(s string) string {
	if s == "" {
		return "''"
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		safe := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '_' || c == '.' || c == '/' || c == ':' || c == '@' || c == '=' || c == '+' || c == '-'
		if !safe {
			return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
		}
	}
	return s
}
