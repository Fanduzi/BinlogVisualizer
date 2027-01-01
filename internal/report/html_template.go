// Package report defines the embedded HTML template for analyze reports.
package report

const htmlReportTemplate = htmlReportTemplateHead + SharedHTMLThemeCSS +
	htmlReportTemplateStyles + htmlReportTemplateDetailStyles +
	htmlReportTemplateBody + htmlReportTemplateEvidenceTail + htmlReportTemplateScript

const htmlReportTemplateHead = `<!DOCTYPE html>
<html lang="{{lang}}">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>{{t "report.html.analyze.title"}}</title>
<style>
`

const htmlReportTemplateStyles = `
  * { box-sizing: border-box; margin: 0; padding: 0; }
  html { scroll-behavior: smooth; }
  body {
    background: var(--bg);
    background-image: var(--bg-mesh);
    background-attachment: fixed;
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
    font-size: 13.5px;
    line-height: 1.6;
    min-height: 100vh;
    -webkit-font-smoothing: antialiased;
    -moz-osx-font-smoothing: grayscale;
  }
  a { color: var(--primary); text-decoration: none; transition: color 0.15s; }
  a:hover { color: var(--accent); }

  /* ── Layout Container ── */
  .page { max-width: 1320px; margin: 0 auto; padding: 16px 20px 60px; }

  /* ── Sticky Top Bar & Header ── */
  .topbar {
    position: sticky;
    top: 12px;
    z-index: 100;
    margin-bottom: 20px;
    backdrop-filter: blur(16px);
    -webkit-backdrop-filter: blur(16px);
    background: var(--header-bg);
    border: 1px solid var(--border);
    border-radius: 12px;
    box-shadow: var(--card-shadow);
    transition: background 0.3s, border-color 0.3s;
  }
  .header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 14px 20px;
    gap: 16px;
    flex-wrap: wrap;
  }
  .header-brand {
    display: flex;
    align-items: center;
    gap: 12px;
  }
  .header-logo {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 20px;
    font-weight: 800;
    letter-spacing: -0.5px;
    color: var(--text-heading);
    display: flex;
    align-items: center;
    gap: 6px;
  }
  .header-logo .logo-badge {
    background: linear-gradient(135deg, var(--primary), var(--accent));
    -webkit-background-clip: text;
    -webkit-text-fill-color: transparent;
  }
  .header-type-tag {
    font-family: "JetBrains Mono", monospace;
    font-size: 10px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.8px;
    padding: 2px 8px;
    border-radius: 999px;
    background: rgba(var(--primary-rgb), 0.12);
    color: var(--primary);
    border: 1px solid rgba(var(--primary-rgb), 0.2);
  }
  .nav-pills {
    display: flex;
    align-items: center;
    gap: 4px;
    background: var(--surface2);
    padding: 3px;
    border-radius: 999px;
    border: 1px solid var(--border);
  }
  .nav-pill {
    padding: 4px 10px;
    border-radius: 999px;
    font-size: 11px;
    font-weight: 600;
    color: var(--muted);
    transition: all 0.15s;
    white-space: nowrap;
  }
  .nav-pill:hover {
    color: var(--text-heading);
    background: var(--surface);
  }
  .header-actions {
    display: flex;
    align-items: center;
    gap: 14px;
  }
  .header-meta {
    text-align: right;
    color: var(--muted);
    font-size: 11.5px;
    line-height: 1.3;
  }
  .header-meta strong {
    color: var(--text-heading);
    font-size: 12.5px;
    display: block;
    font-weight: 600;
  }

  /* ── Action Buttons ── */
  .action-btn {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    font-size: 11.5px;
    font-weight: 600;
    padding: 5px 10px;
    border-radius: 6px;
    border: 1px solid var(--border);
    background: var(--surface2);
    color: var(--text);
    cursor: pointer;
    transition: all 0.15s;
    outline: none;
  }
  .action-btn:hover {
    background: var(--surface-hover);
    border-color: var(--primary);
    color: var(--primary);
  }

  /* ── Theme Switcher ── */
  .theme-switcher {
    display: flex;
    gap: 6px;
    align-items: center;
    padding: 3px 6px;
    background: var(--surface2);
    border-radius: 999px;
    border: 1px solid var(--border);
  }
  .theme-btn {
    width: 18px;
    height: 18px;
    border-radius: 50%;
    border: 2px solid transparent;
    cursor: pointer;
    transition: transform 0.15s, border-color 0.15s;
    padding: 0;
    outline: none;
    position: relative;
  }
  .theme-btn:hover { transform: scale(1.2); }
  .theme-btn.active { border-color: var(--text-heading); box-shadow: 0 0 8px rgba(var(--primary-rgb), 0.6); }
  .theme-btn[data-t="nebula"] { background: linear-gradient(135deg, #818cf8 50%, #22d3ee 50%); }
  .theme-btn[data-t="forest"] { background: linear-gradient(135deg, #4ade80 50%, #fbbf24 50%); }
  .theme-btn[data-t="navy"]   { background: linear-gradient(135deg, #60a5fa 50%, #fcd34d 50%); }
  .theme-btn[data-t="ember"]  { background: linear-gradient(135deg, #fb923c 50%, #f43f5e 50%); }
  .theme-btn[data-t="light"]  { background: linear-gradient(135deg, #f8fafc 50%, #4f46e5 50%); border-color: #cbd5e1; }

  /* ── Cards Grid (Bento Style) ── */
  .cards {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
    gap: 12px;
  }
  .card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 16px 18px;
    position: relative;
    overflow: hidden;
    box-shadow: var(--card-shadow);
    transition: transform 0.2s cubic-bezier(0.16, 1, 0.3, 1), border-color 0.2s;
  }
  .card:hover {
    transform: translateY(-2px);
    border-color: rgba(var(--primary-rgb), 0.35);
  }
  .card::before {
    content: '';
    position: absolute;
    top: 0; left: 0; right: 0;
    height: 3px;
    background: linear-gradient(90deg, var(--primary), var(--accent));
  }
  .card.accent::before  { background: linear-gradient(90deg, var(--accent), #38bdf8); }
  .card.success::before { background: linear-gradient(90deg, var(--success), #a7f3d0); }
  .card.warn::before    { background: linear-gradient(90deg, var(--warn), #fde68a); }
  .card.danger::before  { background: linear-gradient(90deg, var(--danger), #fecdd3); }

  .card-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 8px;
  }
  .card-label {
    font-size: 11px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.8px;
    color: var(--muted);
  }
  .card-icon {
    width: 24px;
    height: 24px;
    border-radius: 6px;
    display: flex;
    align-items: center;
    justify-content: center;
    background: var(--surface2);
    color: var(--primary);
    font-size: 12px;
  }
  .card.accent .card-icon { color: var(--accent); }
  .card.success .card-icon { color: var(--success); }
  .card.warn .card-icon { color: var(--warn); }
  .card.danger .card-icon { color: var(--danger); }

  .card-value {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 26px;
    font-weight: 800;
    color: var(--text-heading);
    line-height: 1.1;
    font-variant-numeric: tabular-nums;
  }
  .card-sub {
    font-size: 11px;
    color: var(--muted);
    margin-top: 6px;
    display: flex;
    align-items: center;
    gap: 4px;
  }

  /* ── Key Findings Strip ── */
  .key-findings {
    margin-top: 14px;
    padding: 12px 16px;
    border-radius: 10px;
    border: 1px solid var(--border);
    background: var(--surface2);
    border-left: 3px solid var(--warn);
  }
  .key-findings-title {
    font-size: 11px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.8px;
    color: var(--warn);
    margin-bottom: 8px;
    display: flex;
    align-items: center;
    gap: 6px;
  }
  .key-finding-item {
    display: flex;
    align-items: flex-start;
    gap: 10px;
    padding: 4px 0;
    font-size: 12.5px;
    color: var(--text);
  }
  .key-finding-badge {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 9.5px;
    font-weight: 700;
    padding: 2px 7px;
    border-radius: 4px;
    white-space: nowrap;
    flex-shrink: 0;
    text-transform: uppercase;
    letter-spacing: 0.4px;
  }
  .key-finding-badge.critical { background: rgba(248, 113, 113, 0.18); color: var(--danger); border: 1px solid rgba(248, 113, 113, 0.3); }
  .key-finding-badge.warning  { background: rgba(251, 191, 36, 0.18);  color: var(--warn);   border: 1px solid rgba(251, 191, 36, 0.3); }
  .key-finding-badge.info     { background: rgba(129, 140, 248, 0.18); color: var(--primary);border: 1px solid rgba(129, 140, 248, 0.3); }

  /* ── Section Shell ── */
  .section {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 14px;
    margin-bottom: 22px;
    overflow: hidden;
    box-shadow: var(--card-shadow);
    transition: border-color 0.2s;
  }
  .section:hover {
    border-color: rgba(var(--primary-rgb), 0.2);
  }
  .section-header {
    padding: 14px 20px;
    border-bottom: 1px solid var(--border);
    font-size: 13.5px;
    font-weight: 700;
    color: var(--text-heading);
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    background: var(--surface);
  }
  .section-header-title {
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .section-header .dot {
    width: 9px;
    height: 9px;
    border-radius: 50%;
    background: var(--primary);
    display: inline-block;
    box-shadow: 0 0 8px rgba(var(--primary-rgb), 0.6);
  }
  .section-body { padding: 0; }
  .section-desc {
    padding: 12px 20px 0;
    color: var(--muted);
    font-size: 12px;
  }

  /* ── Charts Grid ── */
  .charts-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 14px;
    padding: 16px;
  }
  .chart-panel {
    padding: 16px;
    border: 1px solid var(--border);
    border-radius: 12px;
    background: var(--surface2);
    position: relative;
    transition: border-color 0.2s;
  }
  .chart-panel:hover {
    border-color: rgba(var(--primary-rgb), 0.25);
  }
  .chart-panel-wide { grid-column: 1 / -1; }
  .chart-panel-large { grid-column: 1 / -1; }
  .chart-title {
    font-size: 11.5px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.8px;
    color: var(--muted);
    margin-bottom: 12px;
    display: flex;
    align-items: center;
    justify-content: space-between;
  }
  .chart-box { width: 100%; height: 320px; }
  .chart-large { min-height: 420px; }
  .chart-controls,
  .chart-legend-note { position: static; }

  /* ── Evidence Sub-section Styling ── */
  .evidence-sub {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 12px;
    margin-bottom: 16px;
    overflow: hidden;
  }
  .evidence-sub-header {
    padding: 12px 20px;
    border-bottom: 1px solid var(--border);
    font-size: 12.5px;
    font-weight: 700;
    color: var(--text-heading);
    display: flex;
    align-items: center;
    gap: 8px;
    background: var(--surface);
  }
  .evidence-sub-header .dot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
    display: inline-block;
  }

`
