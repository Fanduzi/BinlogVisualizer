package trend

const trendHTMLTemplateBody = `</style>
</head>
<body>
<div class="page">
  <section class="hero">
    <div class="hero-brand">
      <div>
        <h1><span>Binlog</span>Viz {{t "report.html.trend.hero"}}</h1>
        <p>{{t "report.html.common.generatedAt"}} {{.GeneratedAt}}</p>
        {{if .Result.BaselineSnapshot}}<p style="margin-top:2px">{{t "report.html.trend.baseline"}}: {{.Result.BaselineSnapshot.Label}} ({{.Result.BaselineSnapshot.Name}})</p>{{end}}
      </div>
    </div>
    <div class="theme-switcher">
      <button class="theme-btn" data-t="nebula" title="Nebula"></button>
      <button class="theme-btn" data-t="forest" title="Forest"></button>
      <button class="theme-btn" data-t="navy"   title="Navy"></button>
      <button class="theme-btn" data-t="ember"  title="Ember"></button>
      <button class="theme-btn" data-t="light"  title="Light"></button>
    </div>
  </section>

  {{if .Guarded}}
  <section class="comparability-guard" id="comparability-guard">
    <h2>{{.GuardTitle}} [{{.Result.Comparability.Verdict}}]</h2>
    <p>{{.GuardSummary}}</p>
    <p><strong>{{.ReasonCodesLabel}}</strong> {{range $index, $reason := .Result.Comparability.ReasonCodes}}{{if $index}}, {{end}}{{$reason}}{{end}}</p>
    {{range .Result.Comparability.Evidence}}<p class="comparability-evidence">{{comparabilityEvidence .}}</p>{{end}}
  </section>
  {{end}}

  <div class="cards">
    <div class="card">
      <div class="label">{{t "report.html.trend.firstSnapshot"}}</div>
      <div class="value">{{.Result.Insights.FirstSnapshot}}</div>
    </div>
    <div class="card">
      <div class="label">{{t "report.html.trend.lastSnapshot"}}</div>
      <div class="value">{{.Result.Insights.LastSnapshot}}</div>
    </div>
    <div class="card">
      <div class="label">{{t "report.html.trend.rowsDelta"}}</div>
      <div class="value">{{.Result.Insights.RowsDelta}}</div>
    </div>
    <div class="card">
      <div class="label">{{t "report.html.trend.txnDelta"}}</div>
      <div class="value">{{.Result.Insights.TxnsDelta}}</div>
    </div>
  </div>

  {{if and .Result.TrendSummary (not .Guarded)}}
  <section class="section" id="trend-key-findings">
    <div class="section-header">{{t "report.html.compare.keyFindings"}}</div>
    <div class="section-body">
      <div id="trend-findings-list"></div>
    </div>
  </section>
  {{end}}

  {{if .Result.Recommendations}}
  <section class="section" id="trend-recommendations">
    <div class="section-header">{{t "report.html.compare.recommendedNextChecks"}}</div>
    <div class="section-body">
      <div id="trend-recommendations-list"></div>
    </div>
  </section>
  {{end}}

  <section class="section">
    <div class="section-header">{{t "report.html.trend.overallTrend"}}</div>
    <div class="section-body">
      <div id="trend-overall-chart" class="chart-box"></div>
    </div>
  </section>

  <section class="section">
    <div class="section-header">{{t "report.html.common.operationMix"}}</div>
    <div class="section-body">
      <div id="trend-ops-chart" class="chart-box"></div>
    </div>
  </section>

  <section class="section" id="section-table-trends">
    <div class="section-header">{{t "report.html.trend.topTableMovement"}}</div>
    <div class="section-body">
      {{range $idx, $trend := .Result.TableTrends}}<span id="table-{{$idx}}"></span>{{end}}
      <div id="trend-tables-chart" class="chart-box"></div>
    </div>
  </section>

  <section class="section" id="section-pattern-trends">
    <div class="section-header">{{t "report.html.trend.patternTrends"}}</div>
    <div class="section-body">
      {{range $idx, $trend := .Result.PatternTrends}}<span id="pattern-{{$idx}}"></span>{{end}}
      {{if .Result.PatternTrends}}
      <div class="section-tools">
        <div class="segment-control" role="tablist" aria-label="{{t "report.html.trend.patternViewMode"}}">
          <button type="button" id="pattern-view-share" data-pattern-view="share" aria-pressed="true">{{t "report.html.trend.shareOfRows"}}</button>
          <button type="button" id="pattern-view-rows" data-pattern-view="rows" aria-pressed="false">{{t "report.html.common.rows"}}</button>
        </div>
        <div class="pattern-hint">{{t "report.html.trend.patternHint"}}</div>
      </div>
      <div id="trend-pattern-chart" class="pattern-chart"></div>
      {{else}}
      <div class="empty-state">{{t "report.html.trend.noPatternTrends"}}</div>
      {{end}}
      <div id="trend-pattern-drilldowns"></div>
    </div>
  </section>

  <section class="section" id="section-ordered-points">
    <div class="section-header">{{t "report.html.trend.orderedPoints"}}</div>
    <div class="section-body">
      <table>
        <thead>
          <tr>
            <th>{{t "report.html.trend.snapshot"}}</th>
            <th>{{t "report.html.trend.start"}}</th>
            <th>{{t "report.html.common.rows"}}</th>
            <th>{{t "report.html.common.txns"}}</th>
            <th>{{t "report.html.common.events"}}</th>
            <th>{{t "report.html.common.alerts"}}</th>
          </tr>
        </thead>
        <tbody>
          {{range $idx, $point := .Result.Points}}
          <tr id="point-{{$idx}}">
            <td>{{$point.Snapshot.Name}}</td>
            <td>{{displayStored $point.Window.StartTime}}</td>
            <td>{{$point.Summary.TotalRows}}</td>
            <td>{{$point.Summary.TotalTransactions}}</td>
            <td>{{$point.Summary.TotalEvents}}</td>
            <td>{{$point.AlertCount}}</td>
          </tr>
          {{end}}
        </tbody>
      </table>
    </div>
  </section>

  <section class="section">
    <div class="section-header">{{t "report.html.trend.tpsTrends"}}</div>
    <div class="section-body">
      <div id="trend-tps-chart" class="chart-box"></div>
    </div>
  </section>

  <section class="section">
    <div class="section-header">{{t "report.html.trend.ddlTrends"}}</div>
    <div class="section-body">
      <div id="trend-ddl-chart" class="chart-box"></div>
    </div>
  </section>

  <section class="section">
    <div class="section-header">{{t "report.html.trend.txnTrends"}}</div>
    <div class="section-body">
      <div id="trend-txn-chart" class="chart-box"></div>
      {{if .TxnEvidence}}
      <div class="replay-evidence">
        <div>{{t "report.html.analyze.transactionEvidence"}}</div>
        {{range .TxnEvidence}}
        <div class="replay-evidence-card">
          <strong>{{.Metric}}</strong> — {{.SnapshotName}}{{if .Evidence.TxnKey}} — {{.Evidence.TxnKey}}{{end}}
          {{if .Evidence.BinlogSpan}}<div>📍 {{t "report.html.analyze.binlogSpan"}}: <code>{{.Evidence.BinlogSpan}}</code></div>{{end}}
          {{if .Evidence.MysqlbinlogCmd}}
          <div class="replay-command-row">
            <code class="replay-command">{{.Evidence.MysqlbinlogCmd}}</code>
            <button type="button" class="replay-copy" data-copy="{{.Evidence.MysqlbinlogCmd}}">📋 {{t "report.html.analyze.copy"}}</button>
          </div>
          {{end}}
        </div>
        {{end}}
      </div>
      {{end}}
    </div>
  </section>

  <section class="section">
    <div class="section-header">{{t "report.html.trend.eventMixTrends"}}</div>
    <div class="section-body">
      <div id="trend-event-mix-chart" class="chart-box"></div>
    </div>
  </section>

  <section class="section">
    <div class="section-header">{{t "report.html.trend.hotIntervalTrends"}}</div>
    <div class="section-body">
      <div id="trend-hot-interval-chart" class="chart-box"></div>
    </div>
  </section>
</div>

<button id="btn-back-to-top" class="back-to-top" title="{{t "report.html.common.backToTop"}}" aria-label="{{t "report.html.common.backToTop"}}">
  <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round">
    <polyline points="18 15 12 9 6 15"></polyline>
  </svg>
</button>

`
