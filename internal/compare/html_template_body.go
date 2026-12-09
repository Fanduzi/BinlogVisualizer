package compare

const compareHTMLTemplateBody = `</style>
</head>
<body>
  <div class="page">
    <div class="topbar">
      <header class="header">
        <div>
          <div class="header-brand">
            <div class="header-logo"><span>Binlog</span>Viz</div>
            <div class="header-type-tag">{{t "report.html.compare.logoSuffix"}}</div>
          </div>
          <div style="margin-top:4px;font-weight:600;font-size:13px">{{.Result.CurrentLabel}} vs {{.Result.BaselineLabel}}</div>
          {{if snapshotWindow .Result.CurrentSnapshot}}<div class="header-context">{{t "report.html.compare.currentWindow"}}: {{snapshotWindow .Result.CurrentSnapshot}}</div>{{end}}
          {{if snapshotWindow .Result.BaselineSnapshot}}<div class="header-context">{{t "report.html.compare.baselineWindow"}}: {{snapshotWindow .Result.BaselineSnapshot}}</div>{{end}}
          {{if snapshotInputMode .Result.CurrentSnapshot}}<div class="header-context">{{t "report.html.compare.currentInputMode"}}: {{snapshotInputMode .Result.CurrentSnapshot}}</div>{{end}}
          {{if snapshotInputMode .Result.BaselineSnapshot}}<div class="header-context">{{t "report.html.compare.baselineInputMode"}}: {{snapshotInputMode .Result.BaselineSnapshot}}</div>{{end}}
          {{if snapshotSource .Result.CurrentSnapshot}}<div class="header-context">{{t "report.html.compare.currentSource"}}: {{snapshotSource .Result.CurrentSnapshot}}</div>{{end}}
          {{if snapshotSource .Result.BaselineSnapshot}}<div class="header-context">{{t "report.html.compare.baselineSource"}}: {{snapshotSource .Result.BaselineSnapshot}}</div>{{end}}
          {{if snapshotFilters .Result.CurrentSnapshot}}<div class="header-context">{{t "report.html.compare.currentFilters"}}: {{snapshotFilters .Result.CurrentSnapshot}}</div>{{end}}
          {{if snapshotFilters .Result.BaselineSnapshot}}<div class="header-context">{{t "report.html.compare.baselineFilters"}}: {{snapshotFilters .Result.BaselineSnapshot}}</div>{{end}}
        </div>
        <div style="display:flex;align-items:center;gap:16px;">
          <div class="header-meta">
            <strong>{{t "report.html.common.generatedAt"}}</strong>
            <span>{{.GeneratedAt}}</span>
          </div>
          <div class="theme-switcher">
            <button class="theme-btn" data-t="nebula" title="Nebula"></button>
            <button class="theme-btn" data-t="forest" title="Forest"></button>
            <button class="theme-btn" data-t="navy"   title="Navy"></button>
            <button class="theme-btn" data-t="ember"  title="Ember"></button>
            <button class="theme-btn" data-t="light"  title="Light"></button>
          </div>
        </div>
      </header>
    </div>

    {{if .Guarded}}
    <section class="comparability-guard" id="comparability-guard">
      <h2>{{.GuardTitle}} [{{.Result.Comparability.Verdict}}]</h2>
      <p>{{.GuardSummary}}</p>
      <p><strong>{{.ReasonCodesLabel}}</strong> {{range $index, $reason := .Result.Comparability.ReasonCodes}}{{if $index}}, {{end}}{{$reason}}{{end}}</p>
      {{range .Result.Comparability.Evidence}}<p class="comparability-evidence">{{comparabilityEvidence .}}</p>{{end}}
    </section>
    {{end}}

    <section class="cards" id="compare-summary-cards">
      <article class="card">
        <div class="card-label">{{t "report.html.compare.rowsDelta"}}</div>
        <div class="card-value">{{formatDelta .Result.Summary.TotalRowsDelta}}</div>
        <div class="card-sub">{{compareLabel .Result.BaselineLabel}} {{.Result.Summary.BaselineTotalRows}} -> {{compareLabel .Result.CurrentLabel}} {{.Result.Summary.CurrentTotalRows}}</div>
      </article>
      <article class="card accent">
        <div class="card-label">{{t "report.html.compare.transactionsDelta"}}</div>
        <div class="card-value">{{formatDelta .Result.Summary.TotalTransactionsDelta}}</div>
        <div class="card-sub">{{compareLabel .Result.BaselineLabel}} {{.Result.Summary.BaselineTotalTransactions}} -> {{compareLabel .Result.CurrentLabel}} {{.Result.Summary.CurrentTotalTransactions}}</div>
      </article>
      <article class="card success">
        <div class="card-label">{{t "report.html.compare.addedAlerts"}}</div>
        <div class="card-value">{{len .Result.AlertChanges.Added}}</div>
        <div class="card-sub">{{t "report.html.compare.newAlertsIn"}} {{compareLabel .Result.CurrentLabel}}</div>
      </article>
      <article class="card warn">
        <div class="card-label">{{t "report.html.compare.removedAlerts"}}</div>
        <div class="card-value">{{len .Result.AlertChanges.Removed}}</div>
        <div class="card-sub">{{t "report.html.compare.alertsOnlyIn"}} {{compareLabel .Result.BaselineLabel}}</div>
      </article>
    </section>

    <section class="section" id="compare-byte-coverage">
      <div class="section-header"><span class="dot"></span>{{t "report.html.compare.byteCoverage"}}</div>
      <div class="section-body">
        <table>
          <thead>
            <tr>
              <th>{{t "report.html.compare.metric"}}</th>
              <th class="num">{{.Result.BaselineLabel}}</th>
              <th class="num">{{.Result.CurrentLabel}}</th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <td>{{t "report.html.analyze.inputFileSize"}}</td>
              <td class="num">{{formatOptionalBytes .Result.DiagnosticsDelta.BaselineInputFileBytes}}</td>
              <td class="num">{{formatOptionalBytes .Result.DiagnosticsDelta.CurrentInputFileBytes}}</td>
            </tr>
            <tr>
              <td>{{t "report.html.analyze.countedEventBytes"}}</td>
              <td class="num">{{formatBytes .Result.DiagnosticsDelta.BaselineCountedEventBytes}}</td>
              <td class="num">{{formatBytes .Result.DiagnosticsDelta.CurrentCountedEventBytes}}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </section>

    {{if and .Result.KeyFindings (not .Guarded)}}
    <section class="section" id="compare-key-findings">
      <div class="section-header"><span class="dot"></span>{{t "report.html.compare.keyFindings"}}</div>
      <div class="section-body">
        <div id="compare-findings-list"></div>
      </div>
    </section>
    {{end}}

    {{if .Result.Recommendations}}
    <section class="section" id="compare-recommendations">
      <div class="section-header"><span class="dot"></span>{{t "report.html.compare.recommendedNextChecks"}}</div>
      <div class="section-body">
        <div id="compare-recommendations-list"></div>
      </div>
    </section>
    {{end}}

    <section class="section">
      <div class="section-header"><span class="dot"></span>{{t "report.html.compare.summary"}}</div>
      <div class="section-body">
        <div id="compare-summary-chart" class="chart-box"></div>
      </div>
    </section>

    <section class="section" id="section-table-changes">
      <div class="section-header"><span class="dot"></span>{{t "report.html.compare.topTableChanges"}}</div>
      <div class="section-body two-col">
        <div id="compare-top-tables" class="chart-box"></div>
        <div>
          <table>
            <thead>
              <tr>
                <th>{{t "report.html.common.table"}}</th>
                <th class="num">{{.Result.BaselineLabel}}</th>
                <th class="num">{{.Result.CurrentLabel}}</th>
                <th class="num">{{t "report.html.compare.delta"}}</th>
                <th class="num">{{t "report.html.compare.deltaPercent"}}</th>
              </tr>
            </thead>
            <tbody>
              {{range .Result.TableChanges}}
              <tr>
                <td style="font-family:inherit;font-weight:600">{{.Schema}}.{{.Table}}</td>
                <td class="num">{{.BaselineRows}}</td>
                <td class="num">{{.CurrentRows}}</td>
                <td class="num">{{formatDelta .DeltaRows}}</td>
                <td class="num">{{formatPercent .CurrentRows .BaselineRows .DeltaPercent}}</td>
              </tr>
              {{end}}
            </tbody>
          </table>
        </div>
      </div>
    </section>

    <section class="section" id="section-pattern-changes">
      <div class="section-header"><span class="dot"></span>{{t "report.html.compare.patternChanges"}}</div>
      <div class="section-body pattern-stack">
        <div id="compare-pattern-changes" class="chart-box chart-box-tall"></div>
        <div>
          <table>
            <thead>
              <tr>
                <th>{{t "report.html.compare.pattern"}}</th>
                <th class="num">{{.Result.BaselineLabel}}</th>
                <th class="num">{{.Result.CurrentLabel}}</th>
                <th class="num">{{t "report.html.compare.deltaRows"}}</th>
                <th class="num">{{t "report.html.compare.deltaPercent"}}</th>
                <th class="num">{{t "report.html.compare.baselineTxns"}}</th>
                <th class="num">{{t "report.html.compare.currentTxns"}}</th>
                <th class="num">{{t "report.html.compare.deltaTxns"}}</th>
              </tr>
            </thead>
            <tbody>
              {{if .Result.PatternChanges}}
                {{range .Result.PatternChanges}}
                <tr>
                  <td>
                    <div><strong style="color:var(--text-heading)">{{if .Label}}{{.Label}}{{else}}{{.PatternKey}}{{end}}</strong></div>
                    {{if .SampleQuerySummary}}<div style="font-size:11.5px;color:var(--muted)">{{.SampleQuerySummary}}</div>{{end}}
                  </td>
                  <td class="num">{{.BaselineRows}}</td>
                  <td class="num">{{.CurrentRows}}</td>
                  <td class="num">{{formatDelta .DeltaRows}}</td>
                  <td class="num">{{formatPercent .CurrentRows .BaselineRows .DeltaPercent}}</td>
                  <td class="num">{{.BaselineTxnCount}}</td>
                  <td class="num">{{.CurrentTxnCount}}</td>
                  <td class="num">{{formatDelta .DeltaTxnCount}}</td>
                </tr>
                {{end}}
              {{else}}
                <tr>
                  <td colspan="8">{{t "report.html.compare.noPatternChanges"}}</td>
                </tr>
              {{end}}
            </tbody>
          </table>
        </div>
      </div>
      <div id="compare-pattern-drilldowns"></div>
    </section>

    <section class="section" id="section-operation-mix">
      <div class="section-header"><span class="dot"></span>{{t "report.html.common.operationMix"}}</div>
      <div class="section-body two-col">
        <div id="compare-ops-mix" class="chart-box"></div>
        <div>
          <table>
            <thead>
              <tr>
                <th>{{t "report.html.compare.operation"}}</th>
                <th class="num">{{.Result.BaselineLabel}}</th>
                <th class="num">{{.Result.CurrentLabel}}</th>
                <th class="num">{{t "report.html.compare.delta"}}</th>
              </tr>
            </thead>
            <tbody>
              {{range .Result.OperationMix}}
              <tr>
                <td style="font-family:inherit;font-weight:600">{{.Operation}}</td>
                <td class="num">{{.Baseline}}</td>
                <td class="num">{{.Current}}</td>
                <td class="num">{{formatDelta .Delta}}</td>
              </tr>
              {{end}}
            </tbody>
          </table>
        </div>
      </div>
    </section>

    <section class="section">
      <div class="section-header"><span class="dot"></span>{{t "report.html.compare.alertChanges"}}</div>
      <div class="section-body alerts-layout">
        <div id="compare-alerts" class="chart-box"></div>
        <div class="alert-columns">
          <div class="alert-column">
            <h3>{{t "report.html.compare.addedAlerts"}} ({{len .Result.AlertChanges.Added}})</h3>
            {{if .Result.AlertChanges.Added}}
              {{range .Result.AlertChanges.Added}}
              <div class="alert-item">
                <strong>{{.Type}}</strong>
                <p>{{.Message}}</p>
              </div>
              {{end}}
            {{else}}
              <div class="empty-state">{{t "report.html.compare.noAddedAlerts"}}</div>
            {{end}}
          </div>
          <div class="alert-column">
            <h3>{{t "report.html.compare.removedAlerts"}} ({{len .Result.AlertChanges.Removed}})</h3>
            {{if .Result.AlertChanges.Removed}}
              {{range .Result.AlertChanges.Removed}}
              <div class="alert-item">
                <strong>{{.Type}}</strong>
                <p>{{.Message}}</p>
              </div>
              {{end}}
            {{else}}
              <div class="empty-state">{{t "report.html.compare.noRemovedAlerts"}}</div>
            {{end}}
          </div>
        </div>
      </div>
    </section>

    <section class="section" id="compare-ddl-changes">
      <div class="section-header"><span class="dot"></span>{{t "report.html.compare.ddlChanges"}}</div>
      <div class="section-body">
        <div id="compare-ddl-chart" class="chart-box"></div>
        <div class="alert-columns" style="margin-top:18px">
          <div class="alert-column">
            <h3>{{t "report.html.compare.ddlAdded"}} ({{len .Result.DiagnosticsDelta.DDLChanges.Added}})</h3>
            {{if .Result.DiagnosticsDelta.DDLChanges.Added}}
            {{range .Result.DiagnosticsDelta.DDLChanges.Added}}
            <div class="alert-item">
              <strong>{{.Operation}}</strong>
              <p>{{.Schema}}.{{.Table}}: {{.Statement}}</p>
            </div>
            {{end}}
            {{else}}
            <div class="empty-state">{{t "report.html.compare.noAddedDDLEvents"}}</div>
            {{end}}
          </div>
          <div class="alert-column">
            <h3>{{t "report.html.compare.ddlRemoved"}} ({{len .Result.DiagnosticsDelta.DDLChanges.Removed}})</h3>
            {{if .Result.DiagnosticsDelta.DDLChanges.Removed}}
            {{range .Result.DiagnosticsDelta.DDLChanges.Removed}}
            <div class="alert-item">
              <strong>{{.Operation}}</strong>
              <p>{{.Schema}}.{{.Table}}: {{.Statement}}</p>
            </div>
            {{end}}
            {{else}}
            <div class="empty-state">{{t "report.html.compare.noRemovedDDLEvents"}}</div>
            {{end}}
          </div>
        </div>
      </div>
    </section>

    <section class="section" id="compare-txn-diagnostics">
      <div class="section-header"><span class="dot"></span>{{t "report.html.compare.txnDiagnostics"}}</div>
      <div class="section-body">
        <div id="compare-txn-chart" class="chart-box"></div>
        <table style="margin-top:18px">
          <thead>
            <tr>
              <th>{{t "report.html.compare.metric"}}</th>
              <th class="num">{{.Result.BaselineLabel}}</th>
              <th class="num">{{.Result.CurrentLabel}}</th>
              <th class="num">{{t "report.html.compare.delta"}}</th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <td>{{t "report.html.compare.largestTxnRows"}}</td>
              <td class="num">{{.Result.DiagnosticsDelta.TxnDiagnostics.LargestTxnDelta.BaselineRows}}</td>
              <td class="num">{{.Result.DiagnosticsDelta.TxnDiagnostics.LargestTxnDelta.CurrentRows}}</td>
              <td class="num">{{formatDelta .Result.DiagnosticsDelta.TxnDiagnostics.LargestTxnDelta.DeltaRows}}</td>
            </tr>
            <tr>
              <td>{{t "report.html.compare.longestTxnDuration"}}</td>
              <td class="num">{{.Result.DiagnosticsDelta.TxnDiagnostics.LongestTxnDelta.BaselineDuration}}</td>
              <td class="num">{{.Result.DiagnosticsDelta.TxnDiagnostics.LongestTxnDelta.CurrentDuration}}</td>
              <td class="num">—</td>
            </tr>
          </tbody>
        </table>
        {{if or .Result.DiagnosticsDelta.TxnDiagnostics.LargestTxnDelta.CurrentEvidence .Result.DiagnosticsDelta.TxnDiagnostics.LongestTxnDelta.CurrentEvidence}}
        <div class="replay-evidence">
          {{with .Result.DiagnosticsDelta.TxnDiagnostics.LargestTxnDelta.CurrentEvidence}}
          <div class="replay-evidence-card">
            <strong>{{t "report.html.analyze.largestTransactionsByRows"}}</strong>{{if .TxnKey}} — {{.TxnKey}}{{end}}
            {{if .BinlogSpan}}<div>📍 {{t "report.html.analyze.binlogSpan"}}: <code>{{.BinlogSpan}}</code></div>{{end}}
            {{if .MysqlbinlogCmd}}
            <div class="replay-command-row">
              <code class="replay-command">{{.MysqlbinlogCmd}}</code>
              <button type="button" class="replay-copy" data-copy="{{.MysqlbinlogCmd}}">📋 {{t "report.html.analyze.copy"}}</button>
            </div>
            {{end}}
          </div>
          {{end}}
          {{with .Result.DiagnosticsDelta.TxnDiagnostics.LongestTxnDelta.CurrentEvidence}}
          <div class="replay-evidence-card">
            <strong>{{t "report.html.analyze.longestTransactionsByDuration"}}</strong>{{if .TxnKey}} — {{.TxnKey}}{{end}}
            {{if .BinlogSpan}}<div>📍 {{t "report.html.analyze.binlogSpan"}}: <code>{{.BinlogSpan}}</code></div>{{end}}
            {{if .MysqlbinlogCmd}}
            <div class="replay-command-row">
              <code class="replay-command">{{.MysqlbinlogCmd}}</code>
              <button type="button" class="replay-copy" data-copy="{{.MysqlbinlogCmd}}">📋 {{t "report.html.analyze.copy"}}</button>
            </div>
            {{end}}
          </div>
          {{end}}
        </div>
        {{end}}
      </div>
    </section>

    <section class="section" id="compare-hot-intervals">
      <div class="section-header"><span class="dot"></span>{{t "report.html.compare.hotIntervalChanges"}}</div>
      <div class="section-body">
        <div id="compare-hot-chart" class="chart-box"></div>
        <table style="margin-top:18px">
          <thead>
            <tr>
              <th>{{t "report.html.compare.minute"}}</th>
              <th>{{t "report.html.compare.source"}}</th>
              <th class="num">{{t "report.html.common.totalRows"}}</th>
              <th class="num">{{t "report.html.compare.txnCount"}}</th>
              <th class="num">{{t "report.html.analyze.binlogBytes"}}</th>
            </tr>
          </thead>
          <tbody>
            {{range .Result.DiagnosticsDelta.HotIntervalDelta.TopItems}}
            <tr>
              <td>{{displayStored .Minute}}</td>
              <td>{{compareSource .Source}}</td>
              <td class="num">{{.TotalRows}}</td>
              <td class="num">{{.TxnCount}}</td>
              <td class="num" style="font-family:'JetBrains Mono',monospace;color:var(--primary);font-weight:600">{{formatBytes .BinlogBytes}}</td>
            </tr>
            {{end}}
          </tbody>
        </table>
      </div>
    </section>

    <section class="section" id="compare-event-mix-delta">
      <div class="section-header"><span class="dot"></span>{{t "report.html.compare.eventMixDelta"}}</div>
      <div class="section-body">
        <div id="compare-event-mix-chart" class="chart-box"></div>
      </div>
    </section>
  </div>

  <button id="btn-back-to-top" class="back-to-top" title="{{t "report.html.common.backToTop"}}" aria-label="{{t "report.html.common.backToTop"}}">
    <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round">
      <polyline points="18 15 12 9 6 15"></polyline>
    </svg>
  </button>

`
