package report

const htmlReportTemplateBody = `</style>
</head>
<body>
<div class="page">

  <!-- Sticky Header / Topbar -->
  <div class="topbar">
    <div class="header">
      <div class="header-brand">
        <div class="header-logo"><span class="logo-badge">Binlog</span>Viz</div>
        <div class="header-type-tag">{{t "report.html.analyze.header"}}</div>
      </div>

      <nav class="nav-pills" aria-label="Sections">
        <a class="nav-pill" href="#executive-summary">⚡ {{t "report.html.analyze.executiveSummary"}}</a>
        <a class="nav-pill" href="#section-findings">🚨 {{t "report.html.analyze.sectionFindings"}}</a>
        <a class="nav-pill" href="#section-activity">📈 {{t "report.html.analyze.sectionActivity"}}</a>
        <a class="nav-pill" href="#section-replica-delay">⏱️ {{t "report.text.replicaApplyDelay"}}</a>
        <a class="nav-pill" href="#section-objects">🗄️ {{t "report.html.analyze.sectionObjects"}}</a>
        <a class="nav-pill" href="#section-evidence">🔬 {{t "report.html.analyze.sectionEvidence"}}</a>
      </nav>

      <div class="header-actions">
        <button type="button" class="action-btn" id="btn-copy-summary" title="Copy report summary to clipboard">
          <span>📋</span> {{t "report.html.analyze.copy"}}
        </button>
        <button type="button" class="action-btn" onclick="window.print()" title="Print or save as PDF">
          <span>🖨️</span> PDF
        </button>
        <div class="header-meta">
          <strong>{{t "report.html.common.generatedAt"}}</strong>
          {{.GeneratedAt}}
        </div>
        <div class="theme-switcher" aria-label="Theme selection">
          <button class="theme-btn" data-t="nebula" title="Nebula (Dark OLED)"></button>
          <button class="theme-btn" data-t="forest" title="Forest (Emerald)"></button>
          <button class="theme-btn" data-t="navy"   title="Navy (Sapphire)"></button>
          <button class="theme-btn" data-t="ember"  title="Ember (Sunset)"></button>
          <button class="theme-btn" data-t="light"  title="Light (Pro Slate)"></button>
        </div>
      </div>
    </div>
  </div>

  <!-- ═══ Section 1: Executive Summary ═══ -->
  <section class="section" id="executive-summary">
    <div class="section-header">
      <div class="section-header-title">
        <span class="dot"></span>
        <span>{{t "report.html.analyze.executiveSummary"}}</span>
      </div>
    </div>
    <div class="section-body" style="padding:16px">
      {{if .DMLFilter}}<p style="margin:0 0 12px;font-family:'JetBrains Mono',monospace;font-size:12px">{{t "report.label.dmlFilter"}}: {{.DMLFilter}}</p>
      {{end}}{{if .RowValuesNote}}<p style="margin:0 0 12px;font-size:12px">{{.RowValuesNote}}</p>
      {{end}}{{if .ColumnNamesNote}}<p style="margin:0 0 12px;font-size:12px">{{.ColumnNamesNote}}</p>
      {{end}}<div class="cards" style="margin-bottom:0">
        <div class="card">
          <div class="card-head">
            <div class="card-label">{{t "report.html.common.transactions"}}</div>
            <div class="card-icon">⚡</div>
          </div>
          <div class="card-value">{{fmtIntHTML .TotalTxns}}</div>
          <div class="card-sub">{{t "report.html.common.txns"}}</div>
        </div>
		<div class="card warn">
		  <div class="card-head">
			<div class="card-label">{{t "report.label.partialTransactions"}}</div>
			<div class="card-icon">⚠️</div>
		  </div>
		  <div class="card-value">{{fmtIntHTML .PartialTxns}}</div>
		  <div class="card-sub">{{t "report.html.common.txns"}}</div>
		</div>
		<div class="card">
		  <div class="card-head">
			<div class="card-label">{{t "report.label.unknownTransactions"}}</div>
			<div class="card-icon">❓</div>
		  </div>
		  <div class="card-value">{{fmtIntHTML .UnknownTxns}}</div>
		  <div class="card-sub">{{t "report.html.common.txns"}}</div>
		</div>
        <div class="card accent">
          <div class="card-head">
            <div class="card-label">{{t "report.html.common.affectedRows"}}</div>
            <div class="card-icon">📝</div>
          </div>
          <div class="card-value">{{fmtIntHTML .TotalRows}}</div>
          <div class="card-sub">{{t "report.html.common.rows"}}</div>
        </div>
        <div class="card success">
          <div class="card-head">
            <div class="card-label">{{t "report.html.common.events"}}</div>
            <div class="card-icon">📊</div>
          </div>
          <div class="card-value">{{fmtIntHTML .TotalEvents}}</div>
          <div class="card-sub">{{t "report.html.common.events"}}</div>
        </div>
        <div class="card accent">
          <div class="card-head">
            <div class="card-label">{{t "report.html.analyze.inputFileSize"}}</div>
            <div class="card-icon">💾</div>
          </div>
          {{if .HasInputFileSize}}
          <div class="card-value">{{.InputFileSize}}</div>
          {{else}}
          <div class="card-value" style="font-size:16px;color:var(--muted)">{{t "report.html.common.notAvailable"}}</div>
          {{end}}
          <div class="card-sub">{{t "report.html.analyze.selectedInputBytes"}}</div>
        </div>
        <div class="card success">
          <div class="card-head">
            <div class="card-label">{{t "report.html.analyze.countedEventBytes"}}</div>
            <div class="card-icon">📦</div>
          </div>
          <div class="card-value">{{.CountedEventBytes}}</div>
          <div class="card-sub">{{t "report.html.analyze.countedEventBytesNote"}}</div>
        </div>
        {{if .StartTime}}
        <div class="card warn">
          <div class="card-head">
            <div class="card-label">{{t "report.html.common.timeRange"}}</div>
            <div class="card-icon">⏱️</div>
          </div>
          <div class="card-value" style="font-size:13.5px;margin-top:4px;line-height:1.4">{{.StartTime}}</div>
          <div class="card-sub">→ {{.EndTime}}</div>
          <div class="card-sub" style="font-weight:600;color:var(--text)">{{t "report.html.common.duration"}}: {{.Duration}}</div>
          <div class="card-sub">{{t "report.label.timestamps"}}: {{.TimestampBasis}}</div>
        </div>
        {{else}}
        <div class="card">
          <div class="card-head">
            <div class="card-label">{{t "report.html.common.timeRange"}}</div>
            <div class="card-icon">⏱️</div>
          </div>
          <div class="card-value" style="font-size:16px;color:var(--muted)">{{t "report.html.common.notAvailable"}}</div>
        </div>
        {{end}}
        {{if .HasDDLEvents}}
        <div class="card danger">
          <div class="card-head">
            <div class="card-label">{{t "report.html.analyze.ddlCount"}}</div>
            <div class="card-icon">🚨</div>
          </div>
          <div class="card-value">{{fmtIntHTML .DDLCount}}</div>
          <div class="card-sub">{{if .DDLNote}}{{.DDLNote}}{{else}}{{t "report.html.analyze.ddlEvents"}}{{end}}</div>
        </div>
        {{end}}
      </div>
      {{if .HasAlerts}}
      <div class="key-findings" id="key-findings">
        <div class="key-findings-title">
          <span>⚠️</span> {{t "report.html.analyze.keyFindings"}}
        </div>
        {{range .TopAlerts}}
        <div class="key-finding-item">
          <span class="key-finding-badge {{.Severity}}">{{.Badge}}</span>
          <span>{{.Message}}</span>
        </div>
        {{end}}
      </div>
      {{end}}
    </div>
  </section>

  <!-- ═══ Section 2: Risks & Findings ═══ -->
  <section class="section" id="section-findings">
    <div class="section-header">
      <div class="section-header-title">
        <span class="dot" style="background:var(--danger);box-shadow:0 0 8px rgba(248,113,113,0.6)"></span>
        <span>{{t "report.html.analyze.sectionFindings"}}</span>
      </div>
    </div>
    <div class="section-body">
      {{if .HasAlerts}}
      <div class="alert-list">
        {{range .Alerts}}
        <div class="alert-item {{.Severity}}">
          <span class="alert-badge badge-{{.Badge}}">{{.Badge}}</span>
          <span class="alert-msg">{{.Message}}</span>
        </div>
        {{end}}
      </div>
      {{else if .HasDDLEvents}}
      <div class="alert-list">
        <div class="alert-item info">
          <span class="alert-badge badge-INFO">INFO</span>
          <span class="alert-msg">{{t "report.html.analyze.ddlActivityNotice"}}</span>
        </div>
      </div>
      {{else}}
      <div class="no-alerts">
        <span class="no-alerts-icon">✓</span>
        <span>{{t "report.html.analyze.noAlerts"}}</span>
      </div>
      {{end}}
    </div>
  </section>

  <!-- ═══ Section 3: Activity Overview ═══ -->
  <section class="section" id="section-activity">
    <div class="section-header">
      <div class="section-header-title">
        <span class="dot" style="background:var(--accent);box-shadow:0 0 8px rgba(34,211,238,0.6)"></span>
        <span>{{t "report.html.analyze.sectionActivity"}}</span>
      </div>
    </div>
    <div class="section-body">
      <div class="section-desc">{{t "report.html.analyze.activityCharts"}}</div>
      <div class="charts-grid">
        <div class="chart-panel chart-panel-large">
          <div class="chart-title">
            <span>{{t "report.html.analyze.avgTPSPerMinute"}}</span>
          </div>
          <div class="chart-box chart-large" id="chart-tps"></div>
        </div>
        <div class="chart-panel chart-panel-wide">
          <div class="chart-title">
            <span>{{t "report.html.analyze.rowsPerMinute"}}</span>
          </div>
          <div class="chart-box" id="chart-timeline"></div>
        </div>
        <div class="chart-panel">
          <div class="chart-title">
            <span>{{t "report.html.common.operationMix"}}</span>
          </div>
          <div class="chart-box" id="chart-ops"></div>
        </div>
        {{if .HasHotIntervals}}
        <div class="chart-panel">
          <div class="chart-title">
            <span>{{t "report.html.analyze.hotIntervals"}}</span>
          </div>
          <div class="diagnostic-list" style="padding:0">
            {{range .HotIntervals}}
            <div class="diagnostic-item">
              <div class="diagnostic-head">
                <div class="diagnostic-title">⏱️ {{.Timestamp}}</div>
                <div class="diagnostic-meta">{{t "report.html.common.rows"}}={{fmtIntHTML .Rows}} · {{t "report.html.common.txns"}}={{fmtIntHTML .Txns}} · {{t "report.html.common.events"}}={{fmtIntHTML .Events}}</div>
              </div>
              <div class="diagnostic-body">
                <div>{{t "report.html.analyze.binlogBytes"}}: {{fmtIntHTML .BinlogBytes}} <span style="color:var(--primary);font-weight:600;font-family:'JetBrains Mono',monospace;margin-left:4px">({{.BinlogBytesFormatted}})</span></div>
                {{if .DDLCount}}<div>{{t "report.html.analyze.ddlEvents"}}: {{fmtIntHTML .DDLCount}}</div>{{end}}
                {{range .Tables}}<div>{{.Name}} {{fmtIntHTML .Rows}}</div>{{end}}
                {{if .OmittedTablesLabel}}<div>{{.OmittedTablesLabel}}</div>{{end}}
              </div>
            </div>
            {{end}}
          </div>
        </div>
        {{end}}
      </div>
    </div>
  </section>

  <section class="section" id="section-replica-delay">
    <div class="section-header">
      <div class="section-header-title">
        <span class="dot" style="background:var(--warn);box-shadow:0 0 8px rgba(251,191,36,0.6)"></span>
        <span>{{t "report.text.replicaApplyDelay"}}</span>
      </div>
    </div>
    <div class="section-body">
      {{if .ApplyDelayUnavailable}}
      <div class="section-desc">{{t "report.text.replicaApplyDelayUnavailable"}}</div>
      {{else}}
      <div class="section-desc">{{t "report.text.replicaApplyDelayClock"}}</div>
      {{if .ApplyDelaySource}}
      <div class="section-desc">{{t "report.text.replicaApplyDelaySource"}}</div>
      {{else}}
      <div class="section-desc">{{t "report.text.replicaApplyDelayReplica"}}</div>
      <div class="section-desc">{{.ApplyDelayStats}}</div>
      {{range .ApplyDelayTxns}}
      <div class="diagnostic-item">
        <div class="diagnostic-head">
          <div class="diagnostic-title">{{if .GTID}}gtid={{.GTID}}{{end}}{{if .Start}} {{.Start}}{{end}}</div>
          <div class="diagnostic-meta">delay={{.Delay}}</div>
        </div>
        <div class="diagnostic-body">
          <div>original={{.Original}}</div>
          <div>immediate={{.Immediate}}</div>
          {{range .Tables}}<div>{{.Name}} {{fmtIntHTML .Rows}}</div>{{end}}
        </div>
      </div>
      {{end}}
      {{end}}
      {{end}}
    </div>
  </section>

  <!-- ═══ Section 4: Hot Objects ═══ -->
  <section class="section" id="section-objects">
    <div class="section-header">
      <div class="section-header-title">
        <span class="dot" style="background:var(--accent);box-shadow:0 0 8px rgba(34,211,238,0.6)"></span>
        <span>{{t "report.html.analyze.sectionObjects"}}</span>
      </div>
    </div>
    <div class="section-body">
      <div class="charts-grid" style="padding-bottom:0">
        <div class="chart-panel chart-panel-wide">
          <div class="chart-title">
            <span>{{t "report.html.analyze.topTablesByRows"}}</span>
          </div>
          <div class="chart-box" id="chart-tables"></div>
        </div>
      </div>
` + "      \n" + `      <div class="table-toolbar">
        <div class="diagnostic-title">
          <span>🗄️ {{t "report.html.analyze.topTables"}}</span>
        </div>
        <div class="table-search-box">
          <span>🔍</span>
          <input type="text" id="table-filter-input" placeholder="Search tables..." aria-label="Search tables">
        </div>
      </div>

      {{if .Tables}}
      <div class="table-container">
        <table id="top-tables-table">
          <thead>
            <tr>
              <th class="sortable" data-sort="schema">{{t "report.html.common.schema"}}</th>
              <th class="sortable" data-sort="table">{{t "report.html.common.table"}}</th>
              <th class="num sortable" data-sort="total">{{t "report.html.common.totalRows"}}</th>
              <th class="num sortable" data-sort="bytes">{{t "report.html.analyze.binlogBytes"}}</th>
              <th class="num sortable" data-sort="ins">{{t "report.html.analyze.insertPct"}}</th>
              <th class="num sortable" data-sort="upd">{{t "report.html.analyze.updatePct"}}</th>
              <th class="num sortable" data-sort="del">{{t "report.html.analyze.deletePct"}}</th>
              <th class="num sortable" data-sort="ddl">{{t "report.html.analyze.ddlPct"}}</th>
              <th class="num sortable" data-sort="txns">{{t "report.html.common.txns"}}</th>
            </tr>
          </thead>
          <tbody>
            {{range .Tables}}
            <tr class="table-summary-row{{if .HasActivity}} has-activity{{end}}" data-table-row="{{.Key}}" data-table-key="{{.Key}}" {{if .HasActivity}}data-table-dom-id="{{.DOMID}}"{{end}} title="{{if .HasActivity}}Click to view activity timeline & ops chart{{end}}">
              <td class="name">{{if .HasActivity}}<span class="table-chevron">▶</span>{{end}}{{.Schema}}</td>
              <td class="name" style="font-weight:600">{{.Table}}</td>
              <td class="num" data-raw="{{.Total}}">{{fmtIntHTML .Total}}</td>
              <td class="num" data-raw="{{.BinlogBytes}}" style="font-family:'JetBrains Mono',monospace;color:var(--primary);font-weight:600">{{.BinlogBytesFormatted}}</td>
              <td class="num op-ins" data-raw="{{.Inserts}}">{{.InsertPct}}</td>
              <td class="num op-upd" data-raw="{{.Updates}}">{{.UpdatePct}}</td>
              <td class="num op-del" data-raw="{{.Deletes}}">{{.DeletePct}}</td>
              <td class="num" data-raw="{{.DDLCount}}">{{.DDLPct}}</td>
              <td class="num" data-raw="{{.Txns}}">{{fmtIntHTML .Txns}}</td>
            </tr>
            {{if .HasActivity}}
            <tr class="table-detail-row" id="table-detail-{{.DOMID}}" data-table-key="{{.Key}}" data-table-dom-id="{{.DOMID}}" hidden>
              <td colspan="9">
                <div class="table-detail-panel">
                  <div class="table-detail-grid">
                    <div class="chart-panel">
                      <div class="chart-title">{{t "report.html.analyze.tableActivityChart"}} &mdash; {{.Key}}</div>
                      <div class="chart-box" id="chart-table-activity-{{.DOMID}}"></div>
                    </div>
                    <div class="chart-panel">
                      <div class="chart-title">{{t "report.html.analyze.tableOpsChart"}} &mdash; {{.Key}}</div>
                      <div class="chart-box" id="chart-table-ops-{{.DOMID}}"></div>
                    </div>
                  </div>
                </div>
              </td>
            </tr>
            {{end}}
            {{end}}
          </tbody>
        </table>
      </div>
	      {{if .OmittedTables}}
	      <div class="section-desc" style="padding:0 16px 8px">{{.OmittedTables}}</div>
	      {{end}}
      <div class="section-desc" style="padding:10px 16px 14px">{{t "report.html.analyze.opsNote"}}</div>
      {{else}}
      <div class="no-alerts"><span>{{t "report.html.analyze.noTableData"}}</span></div>
      {{end}}

      {{if .NoPKTables}}
      <div class="table-toolbar">
        <div class="diagnostic-title">
          <span>{{t "report.text.noPrimaryKey"}}</span>
        </div>
      </div>
      <div class="section-desc" style="padding:0 16px 8px">{{t "report.text.noPrimaryKeyLead"}}</div>
      <div class="table-container">
        <table id="no-primary-key-table">
          <thead>
            <tr>
              <th>#</th>
              <th>Table</th>
              <th class="num">UPDATE</th>
              <th class="num">DELETE</th>
            </tr>
          </thead>
          <tbody>
            {{range .NoPKTables}}
            <tr>
              <td>{{fmtIntHTML .Rank}}</td>
              <td class="name">{{.Name}}</td>
              <td class="num">{{fmtIntHTML .Update}}</td>
              <td class="num">{{fmtIntHTML .Delete}}</td>
            </tr>
            {{end}}
          </tbody>
        </table>
      </div>
      {{if .NoPKInsertOnly}}<div class="section-desc" style="padding:8px 16px 14px">{{.NoPKInsertOnly}}</div>{{end}}
      {{end}}
      {{if .PrimaryKeyNote}}
      <div class="section-desc" style="padding:0 16px 14px">{{.PrimaryKeyNote}}</div>
      {{end}}

      {{if .HasHotRows}}
      <div class="table-toolbar">
        <div class="diagnostic-title">
          <span>{{t "report.text.hotRows"}}</span>
        </div>
      </div>
      <div class="section-desc" style="padding:0 16px 8px">{{.HotRowsLead}}</div>
      {{if .HotRowsSource}}<div class="section-desc" style="padding:0 16px 8px">{{.HotRowsSource}}</div>{{end}}
      {{if .HotRowsHidden}}<div class="section-desc" style="padding:0 16px 8px">{{.HotRowsHidden}}</div>{{end}}
      {{if .HotRows}}
      <div class="table-container">
        <table id="hot-rows-table">
          <thead>
            <tr>
              <th>#</th>
              <th>Table</th>
              <th>Primary key</th>
              <th class="num">Touches</th>
              <th class="num">Transactions</th>
              <th>First</th>
              <th>Last</th>
              <th>First transaction</th>
              <th>Last transaction</th>
            </tr>
          </thead>
          <tbody>
            {{range .HotRows}}
            <tr>
              <td>{{fmtIntHTML .Rank}}</td>
              <td class="name">{{.Table}}</td>
              <td class="name">{{.Key}}</td>
              <td class="num">{{fmtIntHTML .Touches}}{{if .Approximate}} {{t "report.text.hotRowsApproximate"}}{{end}}</td>
              <td class="num">{{fmtIntHTML .Transactions}}</td>
              <td>{{.First}}</td>
              <td>{{.Last}}</td>
              <td>{{.FirstTxn}}</td>
              <td>{{.LastTxn}}</td>
            </tr>
            {{end}}
          </tbody>
        </table>
      </div>
      {{end}}
      {{if .HotRowsOmitted}}<div class="section-desc" style="padding:8px 16px">{{.HotRowsOmitted}}</div>{{end}}
      {{range .HotRowUnavailable}}<div class="section-desc" style="padding:0 16px 8px">{{.}}</div>{{end}}
      {{if .HotRowsNote}}<div class="section-desc" style="padding:0 16px 14px">{{.HotRowsNote}}</div>{{end}}
      {{end}}

      <div class="table-toolbar">
        <div class="diagnostic-title">
          <span>{{.ThreadsTitle}}</span>
        </div>
      </div>
      {{if .HasThreads}}
      <div class="table-container">
        <table id="top-threads-table">
          <thead>
            <tr>
              <th>#</th>
              {{if .ThreadShowID}}<th>thread_id</th>{{end}}
              {{if .ThreadShowServer}}<th>server_id</th>{{end}}
              {{if .ThreadShowActor}}<th>user@host</th>{{end}}
              {{if .ThreadShowSchema}}<th>schema</th>{{end}}
              {{if .ThreadShowRows}}<th class="num">rows</th>{{end}}
              {{if .ThreadShowEvents}}<th class="num">events</th>{{end}}
              {{if .ThreadShowBytes}}<th class="num">bytes</th>{{end}}
              {{if .ThreadShowTxns}}<th class="num">txns</th>{{end}}
              <th class="num">share</th>
            </tr>
          </thead>
          <tbody>
            {{range .Threads}}
            <tr>
              <td class="num">{{.Rank}}</td>
              {{if $.ThreadShowID}}<td class="name">{{.ThreadID}}</td>{{end}}
              {{if $.ThreadShowServer}}<td class="num">{{.ServerID}}</td>{{end}}
              {{if $.ThreadShowActor}}<td>{{.Actor}}</td>{{end}}
              {{if $.ThreadShowSchema}}<td>{{.Schema}}</td>{{end}}
              {{if $.ThreadShowRows}}<td class="num">{{fmtIntHTML .Rows}}</td>{{end}}
              {{if $.ThreadShowEvents}}<td class="num">{{fmtIntHTML .Events}}</td>{{end}}
              {{if $.ThreadShowBytes}}<td class="num">{{.Bytes}}</td>{{end}}
              {{if $.ThreadShowTxns}}<td class="num">{{fmtIntHTML .Txns}}</td>{{end}}
              <td class="num">{{.Share}}</td>
            </tr>
            {{end}}
          </tbody>
        </table>
      </div>
      {{if .OmittedThreads}}
      <div class="section-desc" style="padding:0 16px 8px">{{.OmittedThreads}}</div>
      {{end}}
      {{else}}
      <div class="no-alerts"><span>{{t "report.text.noThreads"}}</span></div>
      {{end}}
    </div>
  </section>

  <!-- ═══ Section 5: Diagnostic Evidence ═══ -->
  <section class="section" id="section-evidence">
    <div class="section-header">
      <div class="section-header-title">
        <span class="dot" style="background:var(--primary);box-shadow:0 0 8px rgba(var(--primary-rgb),0.6)"></span>
        <span>{{t "report.html.analyze.sectionEvidence"}}</span>
      </div>
      {{if or .HasTransactions .HasTransactionEvidence .HasDrilldowns}}
      <div class="table-search-box">
        <span>🔍</span>
        <input type="text" id="transaction-filter-input" placeholder="Search transactions..." aria-label="Search transactions">
      </div>
      {{end}}
    </div>
    <div class="section-body" style="padding:16px 16px 0">

    {{if .HasTransactions}}
    <section class="evidence-sub" id="transaction-lookup">
      <div class="evidence-sub-header">
        <span class="dot" style="background:var(--primary)"></span>
        <span>{{t "report.section.transactions"}}</span>
      </div>
      <div class="section-body">
        <div class="diagnostic-list">
          {{range .Transactions}}
          <div class="diagnostic-item" data-transaction-key="{{.TxnKey}}">
            <div class="diagnostic-head">
              <div class="diagnostic-title"><span>{{.TxnKey}}</span></div>
              <div class="diagnostic-meta">{{t "report.html.common.rows"}}={{fmtIntHTML .Rows}} · {{t "report.html.common.duration"}}={{.Duration}}{{if .Identity}} · {{.Identity}}{{end}}</div>
            </div>
          </div>
          {{end}}
        </div>
      </div>
    </section>
    {{end}}

    {{if .HasTransactionEvidence}}
    <section class="evidence-sub" id="transaction-evidence">
      <div class="evidence-sub-header">
        <span class="dot" style="background:var(--primary)"></span>
        <span>{{t "report.html.analyze.transactionEvidence"}}</span>
      </div>
      <div class="section-body">
        <div class="diagnostic-list">
          {{range .TransactionEvidence}}
          <div class="diagnostic-item" data-transaction-key="{{.TxnKey}}">
            <div class="diagnostic-head">
              <div class="diagnostic-title">
                <span>{{.TxnKey}}</span>
                {{range .Reasons}}<span class="drilldown-flag drilldown-flag-dominance">{{.}}</span>{{end}}
              </div>
              <div class="diagnostic-meta">{{t "report.html.common.rows"}}={{fmtIntHTML .Rows}} · {{t "report.html.common.events"}}={{fmtIntHTML .Events}} · {{t "report.html.common.duration"}}={{.Duration}} · {{len .Tables}} {{t "report.html.analyze.touchedTables"}}{{if .Identity}} · {{.Identity}}{{end}}</div>
            </div>
            <div class="diagnostic-body">
              {{if .Location}}<div>📍 {{t "report.html.analyze.binlogSpan"}}: <code style="font-family:'JetBrains Mono',monospace;color:var(--accent)">{{.Location}}</code></div>{{end}}
              <div>📦 {{t "report.html.analyze.binlogBytes"}}: {{fmtIntHTML .BinlogBytes}} <span style="color:var(--primary);font-weight:600;font-family:'JetBrains Mono',monospace;margin-left:4px">({{.BinlogBytesFormatted}})</span></div>
              {{if .MysqlbinlogCmd}}
              <div class="mysqlbinlog-row">
				<span>{{t "report.label.fullTransactionReplay"}}:</span>
                <code class="mysqlbinlog-cmd">{{.MysqlbinlogCmd}}</code>
                <button type="button" class="copy-btn" data-copy="{{.MysqlbinlogCmd}}">📋 {{t "report.html.analyze.copy"}}</button>
              </div>
              {{else if .ReplayNote}}
              <div>{{.ReplayNote}}</div>
              {{end}}
              {{if .QuerySummary}}<div style="padding:6px 10px;background:var(--surface);border-radius:6px;border:1px solid var(--border-subtle);font-family:'JetBrains Mono',monospace;font-size:11.5px">{{.QuerySummary}}</div>{{end}}{{if .RowText}}<pre style="margin:8px 0 0;padding:8px 10px;background:var(--surface);border-radius:6px;border:1px solid var(--border-subtle);font-family:'JetBrains Mono',monospace;font-size:11.5px;white-space:pre-wrap">{{.RowText}}</pre>{{end}}
              {{if .Tables}}
              <div class="diagnostic-tables">
                {{range .Tables}}<span class="diagnostic-chip">{{.Name}} · {{fmtIntHTML .Rows}} rows</span>{{end}}
              </div>
              {{end}}
            </div>
          </div>
          {{end}}
        </div>
      </div>
    </section>
    {{end}}

    {{if .HasDDLEvents}}
    <section class="evidence-sub" id="ddl-timeline">
      <div class="evidence-sub-header">
        <span class="dot" style="background:var(--warn)"></span>
        <span>{{t "report.html.analyze.ddlTimeline"}}</span>
      </div>
      <div class="section-body">
        <div class="diagnostic-list">
          {{range .DDLEvents}}
          <div class="diagnostic-item">
            <div class="diagnostic-head">
              <div class="diagnostic-title">
                <span class="key-finding-badge warning">{{.Operation}}</span>
                <span>{{.Object}}</span>
              </div>
              <div class="diagnostic-meta">{{.Timestamp}}</div>
            </div>
            <div class="diagnostic-body">
              {{if .Statement}}<div style="padding:8px 12px;background:var(--surface);border-radius:6px;border:1px solid var(--border-subtle);font-family:'JetBrains Mono',monospace;font-size:12px;color:var(--warn)">{{.Statement}}</div>{{end}}
              {{if .Location}}<div class="diagnostic-meta" style="align-self:flex-start">📍 {{.Location}}</div>{{end}}
              {{if .Identity}}<div class="diagnostic-meta" style="align-self:flex-start">{{.Identity}}</div>{{end}}
              {{if .TxnStart}}<div class="diagnostic-meta" style="align-self:flex-start">{{t "report.text.ddlTxnStart"}} {{.TxnStart}}</div>{{end}}
              {{if .Explain}}<div class="diagnostic-meta" style="align-self:flex-start">{{.Explain}}</div>{{end}}
              {{if .Mysqlbinlog}}<code class="mysqlbinlog-cmd">{{.Mysqlbinlog}}</code>{{end}}
              {{if .StopGTID}}<code class="mysqlbinlog-cmd">BinlogServer stop_gtid={{.StopGTID}}</code>{{end}}
            </div>
          </div>
          {{end}}
        </div>
      </div>
    </section>
    {{end}}

    {{if .HasDrilldowns}}
    <section class="evidence-sub" id="write-shape-patterns">
      <div class="evidence-sub-header">
        <span class="dot" style="background:var(--accent)"></span>
        <span>{{t "report.html.analyze.writeShapePatterns"}}</span>
      </div>
      <div class="section-body">
        <div class="alert-list">
          {{range .Drilldowns}}
          <details class="drilldown-card">
            <summary class="drilldown-summary">
              <strong>{{.Label}}</strong>
              <span class="drilldown-flags">
                {{if .SignalFlags.Dominance}}<span class="drilldown-flag drilldown-flag-dominance">{{t "report.html.common.dominance"}}</span>{{end}}
                {{if .SignalFlags.Anomaly}}<span class="drilldown-flag drilldown-flag-anomaly">{{t "report.html.common.anomaly"}}</span>{{end}}
              </span>
            </summary>
            <div class="drilldown-body">
              <p class="drilldown-why">{{.WhySelected}}</p>
              <div class="drilldown-metrics">
                <span class="drilldown-metric" title="{{t "report.html.analyze.shareOfRowsTitle"}}" aria-label="{{t "report.html.analyze.shareOfRowsTitle"}}">{{t "report.html.analyze.shareOfRowsLabel"}}: {{printf "%.0f" (mulFloat .ShareOfRows 100)}}%</span>
                <span class="drilldown-metric" title="{{t "report.html.analyze.shareOfTxnsTitle"}}" aria-label="{{t "report.html.analyze.shareOfTxnsTitle"}}">{{t "report.html.analyze.shareOfTxnsLabel"}}: {{printf "%.0f" (mulFloat .ShareOfTxns 100)}}%</span>
                <span class="drilldown-metric" title="{{t "report.html.analyze.avgRowsPerTxnTitle"}}" aria-label="{{t "report.html.analyze.avgRowsPerTxnTitle"}}">{{t "report.html.analyze.avgRowsPerTxn"}}: {{printf "%.0f" .AvgRowsPerTxn}}</span>
              </div>
              {{if .BusiestMinutes}}
              <div class="drilldown-subsection">
                <span class="drilldown-sublabel" title="{{t "report.html.analyze.workloadPeakMinutesTitle"}}">{{t "report.html.analyze.workloadPeakMinutes"}}</span>
                {{range .BusiestMinutes}}
                <div class="drilldown-minute">{{.Minute}} &mdash; {{fmtIntHTML .TotalRows}} {{t "report.html.common.rows"}}, {{fmtIntHTML .TxnCount}} {{t "report.html.common.txns"}}</div>
                {{end}}
              </div>
              {{end}}
              {{if .RepTxns}}
              <div class="drilldown-subsection">
                <span class="drilldown-sublabel" title="{{t "report.html.analyze.workloadTransactionsTitle"}}">{{t "report.html.analyze.workloadTransactions"}}</span>
                {{range .RepTxns}}
                <div class="drilldown-txn" data-transaction-key="{{.TxnKey}}">{{.TxnKey}} &mdash; {{fmtIntHTML .TotalRows}} {{t "report.html.common.rows"}}, {{.Duration}}</div>
                {{end}}
              </div>
              {{end}}
            </div>
          </details>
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
