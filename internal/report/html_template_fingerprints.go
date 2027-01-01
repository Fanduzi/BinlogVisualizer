package report

const htmlReportTemplateEvidenceTail = `
    {{if .ShowStatementFingerprints}}
    <section class="evidence-sub" id="statement-fingerprints">
      <div class="evidence-sub-header">
        <span class="dot" style="background:var(--accent)"></span>
        <span>{{t "report.text.statementFingerprints"}}</span>
      </div>
      <div class="section-body">
        {{if .HasStatementFingerprints}}
        <div class="table-container">
          <table id="statement-fingerprints-table">
            <thead>
              <tr>
                <th>#</th>
                <th>{{t "report.html.analyze.fingerprint"}}</th>
                <th class="num">{{t "report.html.common.rows"}}</th>
                <th class="num">{{t "report.html.analyze.statements"}}</th>
                <th class="num">{{t "report.html.analyze.share"}}</th>
                <th>{{t "report.html.analyze.tables"}}</th>
                <th></th>
              </tr>
            </thead>
            <tbody>
              {{range .StatementFingerprints}}
              <tr>
                <td class="num">{{fmtIntHTML .Rank}}</td>
                <td class="fingerprint-cell">
                  <code class="fingerprint-sql">{{.Fingerprint}}</code>
                  {{if .Sample}}<div class="fingerprint-sample">{{t "report.label.sample"}}: <code>{{.Sample}}</code></div>{{end}}
                </td>
                <td class="num">{{fmtIntHTML .Rows}}</td>
                <td class="num">{{fmtIntHTML .Statements}}</td>
                <td class="num">{{.Share}}</td>
                <td>
                  {{if .Tables}}
                  <div class="diagnostic-tables">
                    {{range .Tables}}<span class="diagnostic-chip">{{.Name}} · {{fmtIntHTML .Rows}}</span>{{end}}
                  </div>
                  {{end}}
                </td>
                <td class="num"><button type="button" class="copy-btn" data-copy="{{.Fingerprint}}">📋 {{t "report.html.analyze.copy"}}</button></td>
              </tr>
              {{end}}
            </tbody>
          </table>
        </div>
        {{if .StatementFingerprintsOmitted}}<div class="section-desc" style="padding:8px 16px">{{.StatementFingerprintsOmitted}}</div>{{end}}
        {{if .StatementFingerprintsOverflow}}<div class="section-desc" style="padding:0 16px 14px;color:var(--warn)">{{.StatementFingerprintsOverflow}}</div>{{end}}
        {{else}}
        <div class="no-alerts"><span>{{.StatementFingerprintsEmpty}}</span></div>
        {{if .StatementFingerprintsOverflow}}<div class="section-desc" style="padding:0 16px 14px;color:var(--warn)">{{.StatementFingerprintsOverflow}}</div>{{end}}
        {{end}}
      </div>
    </section>
    {{end}}

    {{if .HasFollowupHints}}
    <section class="evidence-sub" id="followup-cli-hints">
      <div class="evidence-sub-header">
        <span class="dot" style="background:var(--primary)"></span>
        <span>{{t "report.html.analyze.followupHints"}}</span>
      </div>
      <div class="section-body">
        <div class="section-desc">{{t "report.html.analyze.followupHintsNote"}}</div>
        <div class="diagnostic-list">
          {{range .FollowupHints}}
          <div class="mysqlbinlog-row followup-row">
            <span class="followup-label">{{.Label}}:</span>
            <code class="mysqlbinlog-cmd">{{.Command}}</code>
            <button type="button" class="copy-btn" data-copy="{{.Command}}">📋 {{t "report.html.analyze.copy"}}</button>
          </div>
          {{end}}
        </div>
      </div>
    </section>
    {{end}}

    {{if .HasFileCoverage}}
    <section class="evidence-sub" id="analyzed-files">
      <div class="evidence-sub-header">
        <span class="dot" style="background:var(--success)"></span>
        <span>{{t "report.html.analyze.analyzedFiles"}}</span>
      </div>
      <div class="section-body">
        <div class="section-desc">{{t "report.html.analyze.analyzedFilesNote"}}</div>
        <div class="diagnostic-list" id="file-coverage">
          {{if .FileCoverage.Selected}}
          <div class="diagnostic-item">
            <div class="diagnostic-head">
              <div class="diagnostic-title">✅ {{t "report.html.analyze.selectedFiles"}}</div>
              <div class="diagnostic-meta">{{len .FileCoverage.Selected}}</div>
            </div>
            <div class="diagnostic-body">
              <div class="table-container">
                <table>
                  <thead>
                    <tr>
                      <th>{{t "report.html.analyze.binlogFile"}}</th>
                      <th class="num">{{t "report.html.analyze.fileSize"}}</th>
                      <th>{{t "report.html.analyze.selectionReason"}}</th>
                      <th>{{t "report.html.analyze.timeRange"}}</th>
                    </tr>
                  </thead>
                  <tbody>
                    {{range .FileCoverage.Selected}}
                    <tr>
                      <td class="name" style="font-weight:600">{{.BinlogPath}}</td>
                      <td class="num">{{.Size}}</td>
                      <td class="name">{{.Reason}}</td>
                      <td class="name">{{if .FirstEventAt}}{{.FirstEventAt}} → {{.LastEventAt}}{{end}}</td>
                    </tr>
                    {{end}}
                  </tbody>
                </table>
              </div>
            </div>
          </div>
          {{end}}
          {{if .FileCoverage.Skipped}}
          <div class="diagnostic-item">
            <div class="diagnostic-head">
              <div class="diagnostic-title">⏭️ {{t "report.html.analyze.skippedFiles"}}</div>
              <div class="diagnostic-meta">{{len .FileCoverage.Skipped}}</div>
            </div>
            <div class="diagnostic-body">
              <div class="table-container">
                <table>
                  <thead>
                    <tr>
                      <th>{{t "report.html.analyze.binlogFile"}}</th>
                      <th class="num">{{t "report.html.analyze.fileSize"}}</th>
                      <th>{{t "report.html.analyze.skipReason"}}</th>
                    </tr>
                  </thead>
                  <tbody>
                    {{range .FileCoverage.Skipped}}
                    <tr>
                      <td class="name" style="font-weight:600">{{.BinlogPath}}</td>
                      <td class="num">{{.Size}}</td>
                      <td class="name">{{.Reason}}</td>
                    </tr>
                    {{end}}
                  </tbody>
                </table>
              </div>
            </div>
          </div>
          {{end}}
          {{if not .FileCoverage.Selected}}{{if not .FileCoverage.Skipped}}
          <div class="no-alerts"><span>{{t "report.html.analyze.noFileCoverage"}}</span></div>
          {{end}}{{end}}
        </div>
      </div>
    </section>
    {{end}}

    {{if .HasFileSegments}}
    <section class="evidence-sub" id="binlog-throughput">
      <div class="evidence-sub-header">
        <span class="dot" style="background:var(--accent)"></span>
        <span>{{t "report.html.analyze.binlogThroughput"}}</span>
      </div>
      <div class="section-body">
        <div class="charts-grid">
          <div class="chart-panel chart-panel-wide">
            <div class="chart-title">{{t "report.html.analyze.throughputChart"}}</div>
            <div class="chart-box" id="chart-throughput" style="height:360px"></div>
          </div>
        </div>
      </div>
    </section>
    {{end}}

    </div>
  </section><!-- /section-evidence -->

  <div class="footer">
    {{t "report.html.common.generatedBy"}} &middot; {{.GeneratedAt}}
  </div>
</div>

<button id="btn-back-to-top" class="back-to-top" title="{{t "report.html.common.backToTop"}}" aria-label="{{t "report.html.common.backToTop"}}">
  <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round">
    <polyline points="18 15 12 9 6 15"></polyline>
  </svg>
</button>

<div class="toast" id="toast-notify"></div>

`
