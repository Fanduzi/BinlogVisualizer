package report

const htmlReportTemplateDetailStyles = `  /* ── Interactive Tables ── */
  .table-toolbar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 12px 16px;
    border-bottom: 1px solid var(--border);
    background: var(--surface2);
    gap: 12px;
    flex-wrap: wrap;
  }
  .table-search-box {
    display: flex;
    align-items: center;
    gap: 8px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 6px 12px;
    min-width: 240px;
  }
  .table-search-box input {
    background: transparent;
    border: none;
    color: var(--text);
    font-size: 12px;
    outline: none;
    width: 100%;
    font-family: inherit;
  }
  .table-search-box input::placeholder { color: var(--muted); }
  .table-meta-note {
    font-size: 11.5px;
    color: var(--muted);
  }

  .table-container {
    overflow-x: auto;
    width: 100%;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    font-size: 13px;
    text-align: left;
  }
  thead th {
    padding: 11px 16px;
    font-size: 11px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.7px;
    color: var(--muted);
    background: var(--surface2);
    border-bottom: 1px solid var(--border);
    user-select: none;
    white-space: nowrap;
  }
  thead th.sortable { cursor: pointer; transition: color 0.15s; }
  thead th.sortable:hover { color: var(--primary); }
  thead th.num { text-align: right; }
  tbody tr {
    border-bottom: 1px solid var(--border-subtle);
    transition: background 0.15s;
  }
  tbody tr:last-child { border-bottom: none; }
  tbody tr:hover { background: var(--surface-hover); }
  tbody tr.table-summary-row.has-activity { cursor: pointer; }
  tbody td {
    padding: 10px 16px;
    color: var(--text);
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 12.5px;
    font-variant-numeric: tabular-nums;
  }
  tbody td.name {
    font-family: inherit;
    font-size: 13px;
    font-weight: 500;
  }
  tbody td.num { text-align: right; }
  .op-ins { color: var(--insert); font-weight: 600; }
  .op-upd { color: var(--update); font-weight: 600; }
  .op-del { color: var(--delete); font-weight: 600; }
  .table-chevron {
    display: inline-block;
    margin-right: 6px;
    font-size: 9px;
    color: var(--muted);
    transition: transform 0.2s;
  }
  tr.open .table-chevron { transform: rotate(90deg); color: var(--primary); }

  /* ── Table Detail Expandable Panel ── */
  .table-detail-row[hidden] { display: none; }
  .table-detail-panel {
    padding: 18px;
    background: var(--surface2);
    border-top: 1px solid var(--border);
    border-bottom: 1px solid var(--border);
  }
  .table-detail-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 16px;
  }
  .table-detail-panel .chart-box { height: 260px; }

  /* ── Alerts & Findings ── */
  .alert-list { padding: 14px 16px; display: flex; flex-direction: column; gap: 10px; }
  .alert-item {
    display: flex;
    align-items: flex-start;
    gap: 12px;
    padding: 12px 16px;
    border-radius: 10px;
    border: 1px solid var(--border);
    background: var(--surface2);
    transition: transform 0.15s, border-color 0.15s;
  }
  .alert-item:hover { transform: translateX(2px); }
  .alert-item.warning  { border-left: 4px solid var(--warn); }
  .alert-item.critical { border-left: 4px solid var(--danger); }
  .alert-item.info     { border-left: 4px solid var(--primary); }
  .alert-badge {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 10px;
    font-weight: 800;
    padding: 2px 7px;
    border-radius: 4px;
    white-space: nowrap;
    margin-top: 1px;
    letter-spacing: 0.5px;
  }
  .badge-WARN { background: rgba(251, 191, 36, 0.18); color: var(--warn); }
  .badge-CRIT { background: rgba(248, 113, 113, 0.18); color: var(--danger); }
  .badge-INFO { background: rgba(129, 140, 248, 0.18); color: var(--primary); }
  .alert-msg  { color: var(--text); font-size: 13px; line-height: 1.5; font-weight: 450; }

  .no-alerts {
    padding: 28px 20px;
    color: var(--muted);
    font-size: 13px;
    display: flex;
    align-items: center;
    justify-content: center;
    gap: 10px;
    background: var(--surface2);
    border-radius: 10px;
    margin: 14px;
  }
  .no-alerts-icon {
    width: 22px;
    height: 22px;
    border-radius: 50%;
    background: rgba(52, 211, 153, 0.15);
    color: var(--success);
    display: flex;
    align-items: center;
    justify-content: center;
    font-size: 12px;
    font-weight: 800;
  }

  /* ── Diagnostic Champion Cards ── */
  .diagnostic-list {
    padding: 16px;
    display: flex;
    flex-direction: column;
    gap: 12px;
  }
  .diagnostic-item {
    padding: 16px;
    border: 1px solid var(--border);
    border-radius: 12px;
    background: var(--surface2);
    box-shadow: 0 4px 12px rgba(0, 0, 0, 0.15);
    transition: border-color 0.2s, transform 0.15s;
  }
  .diagnostic-item:hover {
    border-color: rgba(var(--primary-rgb), 0.3);
    transform: translateY(-1px);
  }
  .diagnostic-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    margin-bottom: 10px;
    flex-wrap: wrap;
  }
  .diagnostic-title {
    font-size: 13.5px;
    font-weight: 700;
    color: var(--text-heading);
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .diagnostic-meta {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 11.5px;
    color: var(--muted);
    background: var(--surface);
    padding: 2px 8px;
    border-radius: 6px;
    border: 1px solid var(--border-subtle);
  }
  .diagnostic-body {
    font-size: 12.5px;
    color: var(--text);
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .diagnostic-tables {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    margin-top: 4px;
  }
  .diagnostic-chip {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 11px;
    padding: 3px 9px;
    border-radius: 999px;
    background: rgba(var(--primary-rgb), 0.12);
    color: var(--primary);
    border: 1px solid rgba(var(--primary-rgb), 0.2);
  }

  /* ── Terminal Shell for Replay ── */
  .mysqlbinlog-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    margin-top: 6px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 8px 12px;
  }
  .mysqlbinlog-cmd {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 11.5px;
    color: var(--accent);
    word-break: break-all;
    user-select: all;
  }
  .copy-btn {
    font-size: 11px;
    font-weight: 600;
    padding: 4px 10px;
    border-radius: 6px;
    border: 1px solid var(--border);
    background: var(--surface2);
    color: var(--primary);
    cursor: pointer;
    flex-shrink: 0;
    transition: all 0.15s;
  }
  .copy-btn:hover {
    background: var(--primary);
    color: #ffffff;
    border-color: var(--primary);
  }

  /* ── Statement Fingerprints & Follow-up CLI Hints ── */
  .fingerprint-cell {
    max-width: 520px;
    white-space: normal;
  }
  .fingerprint-sql {
    display: block;
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 12px;
    color: var(--text-heading);
    word-break: break-word;
  }
  .fingerprint-sample {
    margin-top: 4px;
    font-family: inherit;
    font-size: 11px;
    color: var(--muted);
    word-break: break-word;
  }
  .fingerprint-sample code {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    color: var(--text);
  }
  .followup-row {
    margin-top: 0;
  }
  .followup-label {
    font-size: 12px;
    font-weight: 600;
    color: var(--text-heading);
    white-space: nowrap;
  }

  /* ── Drilldown Accordion Cards ── */
  .drilldown-card {
    border-radius: 10px;
    border: 1px solid var(--border);
    background: var(--surface2);
    overflow: hidden;
    transition: border-color 0.2s;
  }
  .drilldown-card:hover { border-color: rgba(var(--primary-rgb), 0.3); }
  .drilldown-summary {
    padding: 14px 18px;
    cursor: pointer;
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 13px;
    color: var(--text-heading);
    user-select: none;
    font-weight: 600;
  }
  .drilldown-summary:hover { background: var(--surface-hover); }
  .drilldown-flags { display: flex; gap: 6px; }
  .drilldown-flag {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 10px;
    font-weight: 700;
    padding: 2px 8px;
    border-radius: 999px;
    text-transform: uppercase;
    letter-spacing: 0.5px;
  }
  .drilldown-flag-dominance { background: rgba(var(--primary-rgb), 0.15); color: var(--primary); border: 1px solid rgba(var(--primary-rgb), 0.3); }
  .drilldown-flag-anomaly   { background: rgba(251, 191, 36, 0.15);  color: var(--warn);    border: 1px solid rgba(251, 191, 36, 0.3); }
  .drilldown-body { padding: 0 18px 18px; border-top: 1px solid var(--border-subtle); margin-top: 6px; padding-top: 14px; }
  .drilldown-why { color: var(--muted); font-size: 12.5px; margin: 0 0 12px; font-style: italic; }
  .drilldown-metrics { display: flex; flex-wrap: wrap; gap: 10px; margin-bottom: 14px; }
  .drilldown-metric {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 11px;
    color: var(--text);
    cursor: help;
    background: var(--surface);
    padding: 4px 10px;
    border-radius: 6px;
    border: 1px solid var(--border);
  }
  .drilldown-subsection { margin-bottom: 10px; }
  .drilldown-sublabel {
    font-size: 10.5px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.7px;
    color: var(--muted);
    display: block;
    margin-bottom: 6px;
  }
  .drilldown-minute, .drilldown-txn {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 11.5px;
    color: var(--text);
    padding: 3px 0;
  }

  /* ── Toast Notification ── */
  .toast {
    position: fixed;
    bottom: 24px;
    right: 24px;
    background: var(--surface);
    color: var(--text-heading);
    padding: 10px 18px;
    border-radius: 8px;
    border: 1px solid var(--primary);
    box-shadow: 0 10px 25px rgba(0, 0, 0, 0.4);
    font-size: 12.5px;
    font-weight: 600;
    z-index: 1000;
    opacity: 0;
    transform: translateY(10px);
    transition: opacity 0.2s, transform 0.2s;
    pointer-events: none;
  }
  .toast.show {
    opacity: 1;
    transform: translateY(0);
  }

  /* ── Footer ── */
  .footer {
    margin-top: 36px;
    text-align: center;
    color: var(--muted);
    font-size: 11.5px;
    padding-top: 20px;
    border-top: 1px solid var(--border-subtle);
  }

  /* ── Responsive Queries ── */
  @media (max-width: 960px) {
    .charts-grid { grid-template-columns: 1fr; }
    .chart-panel-wide { grid-column: auto; }
    .chart-box { height: 280px; }
    .table-detail-grid { grid-template-columns: 1fr; }
    .nav-pills { display: none; }
  }
  @media (max-width: 640px) {
    .cards { grid-template-columns: 1fr; }
    .header { flex-direction: column; align-items: flex-start; gap: 12px; }
    .header-actions { width: 100%; justify-content: space-between; }
    .header-meta { text-align: left; }
  }

  /* ── Back to Top Floating Button ── */
  .back-to-top {
    position: fixed;
    bottom: 28px;
    right: 28px;
    z-index: 999;
    width: 44px;
    height: 44px;
    border-radius: 50%;
    background: var(--surface2);
    border: 1px solid var(--border);
    color: var(--text-heading);
    display: flex;
    align-items: center;
    justify-content: center;
    cursor: pointer;
    box-shadow: var(--card-shadow);
    opacity: 0;
    pointer-events: none;
    transform: translateY(14px);
    transition: opacity 0.25s ease, transform 0.25s ease, background 0.15s ease, border-color 0.15s ease, color 0.15s ease;
  }
  .back-to-top.visible {
    opacity: 1;
    pointer-events: auto;
    transform: translateY(0);
  }
  .back-to-top:hover {
    background: var(--surface-hover);
    border-color: rgba(var(--primary-rgb), 0.5);
    color: var(--primary);
    transform: translateY(-2px);
  }

  /* ── Print Optimization ── */
  @media print {
    body { background: #ffffff !important; color: #000000 !important; }
    .topbar, .theme-switcher, .nav-pills, .action-btn, .copy-btn, .back-to-top { display: none !important; }
    .section, .card, .chart-panel { box-shadow: none !important; border: 1px solid #cccccc !important; break-inside: avoid; }
    .page { max-width: 100% !important; padding: 0 !important; }
  }
`
