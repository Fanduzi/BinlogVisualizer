package compare

import "binlogviz/internal/report"

const compareHTMLTemplate = compareHTMLTemplateHead + report.SharedHTMLThemeCSS +
	compareHTMLTemplateStyles + compareHTMLTemplateBody + compareHTMLTemplateScript

const compareHTMLTemplateHead = `<!DOCTYPE html>
<html lang="{{lang}}">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>{{t "report.html.compare.title"}}</title>
<style>
`

const compareHTMLTemplateStyles = `
  * { box-sizing: border-box; margin: 0; padding: 0; }
  html { scroll-behavior: smooth; }
  body {
    margin: 0;
    background: var(--bg);
    background-image: var(--bg-mesh);
    background-attachment: fixed;
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
    font-size: 13.5px;
    line-height: 1.6;
    -webkit-font-smoothing: antialiased;
  }
  .page { max-width: 1320px; margin: 0 auto; padding: 16px 20px 60px; }
` + "  \n" + `  .topbar {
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
  }
  .header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 16px;
    padding: 14px 20px;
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
    color: var(--text-heading);
  }
  .header-logo span {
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
  .header-context {
    font-size: 11.5px;
    color: var(--muted);
    margin-top: 2px;
  }
  .header-meta {
    text-align: right;
    color: var(--muted);
    font-size: 11.5px;
  }
  .header-meta strong {
    display: block;
    color: var(--text-heading);
    font-size: 12.5px;
    margin-bottom: 2px;
  }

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
    transition: transform 0.15s;
    padding: 0;
  }
  .theme-btn:hover { transform: scale(1.2); }
  .theme-btn.active { border-color: var(--text-heading); }
  .theme-btn[data-t="nebula"] { background: linear-gradient(135deg, #818cf8 50%, #22d3ee 50%); }
  .theme-btn[data-t="forest"] { background: linear-gradient(135deg, #4ade80 50%, #fbbf24 50%); }
  .theme-btn[data-t="navy"]   { background: linear-gradient(135deg, #60a5fa 50%, #fcd34d 50%); }
  .theme-btn[data-t="ember"]  { background: linear-gradient(135deg, #fb923c 50%, #f43f5e 50%); }
  .theme-btn[data-t="light"]  { background: linear-gradient(135deg, #f8fafc 50%, #4f46e5 50%); border-color: #cbd5e1; }

  .cards {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
    gap: 14px;
    margin-bottom: 22px;
  }
  .card {
    padding: 16px 18px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 12px;
    position: relative;
    overflow: hidden;
    box-shadow: var(--card-shadow);
    transition: transform 0.2s, border-color 0.2s;
  }
  .card:hover {
    transform: translateY(-2px);
    border-color: rgba(var(--primary-rgb), 0.35);
  }
  .card::before {
    content: "";
    position: absolute;
    left: 0;
    top: 0;
    width: 100%;
    height: 3px;
    background: linear-gradient(90deg, var(--primary), var(--accent));
  }
  .card.accent::before { background: linear-gradient(90deg, var(--accent), #38bdf8); }
  .card.success::before { background: linear-gradient(90deg, var(--success), #a7f3d0); }
  .card.warn::before { background: linear-gradient(90deg, var(--warn), #fde68a); }
  .card-label {
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.7px;
    text-transform: uppercase;
    color: var(--muted);
    margin-bottom: 8px;
  }
  .card-value {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 26px;
    font-weight: 800;
    color: var(--text-heading);
    font-variant-numeric: tabular-nums;
  }
  .card-sub { margin-top: 6px; color: var(--muted); font-size: 11.5px; }

  .section {
    margin-bottom: 22px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 14px;
    overflow: hidden;
    box-shadow: var(--card-shadow);
  }
  .section-header {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 14px 18px;
    border-bottom: 1px solid var(--border);
    font-size: 13.5px;
    font-weight: 700;
    color: var(--text-heading);
  }
  .section-header .dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: var(--primary);
    box-shadow: 0 0 8px rgba(var(--primary-rgb), 0.6);
  }
  .section-body { padding: 18px; }
  .comparability-guard {
    margin: 18px 0;
    padding: 16px 18px;
    border: 2px solid #f87171;
    border-radius: 10px;
    background: rgba(248,113,113,0.12);
  }
  .comparability-guard h2 { margin: 0 0 8px; color: #f87171; font-size: 16px; }
  .comparability-guard p { margin: 4px 0; }
  .comparability-evidence { font-family: "JetBrains Mono", monospace; font-size: 12px; overflow-wrap: anywhere; }
  .chart-box { width: 100%; height: 300px; }
  .chart-box-tall { height: 420px; }
  .two-col {
    display: grid;
    grid-template-columns: 1.1fr 0.9fr;
    gap: 18px;
  }
  .pattern-stack {
    display: flex;
    flex-direction: column;
    gap: 18px;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    font-size: 13px;
  }
  thead th {
    padding: 10px 14px;
    text-align: left;
    background: var(--surface2);
    color: var(--muted);
    font-size: 11px;
    text-transform: uppercase;
    letter-spacing: 0.6px;
    border-bottom: 1px solid var(--border);
  }
  thead th.num, tbody td.num { text-align: right; }
  tbody td {
    padding: 10px 14px;
    border-bottom: 1px solid var(--border);
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 12.5px;
  }
  tbody tr:last-child td { border-bottom: none; }
  tbody tr:hover { background: var(--surface-hover); }

  .alerts-layout {
    display: grid;
    grid-template-columns: 320px 1fr;
    gap: 18px;
  }
  .alert-columns {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 18px;
  }
  .alert-column h3 {
    margin: 0 0 10px;
    font-size: 13px;
    font-weight: 700;
    color: var(--text-heading);
  }
  .alert-item, .empty-state {
    padding: 12px 14px;
    border: 1px solid var(--border);
    border-radius: 8px;
    background: var(--surface2);
    margin-bottom: 10px;
  }
  .alert-item strong {
    display: inline-block;
    margin-bottom: 4px;
    font-size: 11px;
    text-transform: uppercase;
    letter-spacing: 0.6px;
    color: var(--muted);
  }
  .alert-item p, .empty-state {
    margin: 0;
    font-size: 13px;
  }
  .evidence-refs {
    font-size: 12px;
    color: var(--muted);
    margin-left: 6px;
    display: inline-flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 4px;
  }
  .evidence-refs a {
    color: var(--primary);
    text-decoration: none;
    background: rgba(var(--primary-rgb), 0.1);
    padding: 1px 7px;
    border-radius: 4px;
    border: 1px solid rgba(var(--primary-rgb), 0.22);
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 11px;
    transition: all 0.15s ease;
  }
  .evidence-refs a:hover {
    background: rgba(var(--primary-rgb), 0.22);
    border-color: rgba(var(--primary-rgb), 0.45);
    text-decoration: none;
  }
  .replay-evidence {
    display: grid;
    gap: 10px;
    margin-top: 18px;
  }
  .replay-evidence-card {
    padding: 12px 14px;
    border: 1px solid var(--border);
    border-radius: 8px;
    background: var(--surface2);
  }
  .replay-evidence-card code,
  .replay-command {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    word-break: break-all;
  }
  .replay-evidence-card code { color: var(--accent); }
  .replay-command-row {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 10px;
    margin-top: 8px;
    padding: 8px 10px;
    border: 1px solid var(--border);
    border-radius: 6px;
    background: var(--surface);
  }
  .replay-command { color: var(--accent); font-size: 11.5px; white-space: pre-wrap; }
  .replay-copy {
    flex-shrink: 0;
    padding: 4px 10px;
    border: 1px solid var(--border);
    border-radius: 6px;
    background: var(--surface2);
    color: var(--primary);
    cursor: pointer;
  }
  .replay-copy:hover { background: var(--primary); color: #ffffff; }
  #compare-findings-list ol,
  #compare-recommendations-list ol {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  #compare-findings-list li {
    display: block;
    padding: 14px 18px;
    border: 1px solid var(--border);
    border-radius: 8px;
    background: var(--surface2);
    font-size: 13px;
    line-height: 1.6;
    color: var(--text);
    transition: background 0.15s ease, border-color 0.15s ease, transform 0.15s ease;
  }
  #compare-findings-list li:hover {
    background: var(--surface-hover);
    border-color: rgba(var(--primary-rgb), 0.35);
    transform: translateX(2px);
  }
  #compare-findings-list li strong {
    display: inline-block;
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 11px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.6px;
    color: var(--primary);
    background: rgba(var(--primary-rgb), 0.12);
    padding: 2px 8px;
    border-radius: 4px;
    border: 1px solid rgba(var(--primary-rgb), 0.25);
    margin-right: 6px;
    vertical-align: middle;
  }
  .rec-item {
    display: block;
    padding: 14px 18px;
    border: 1px solid var(--border);
    border-radius: 8px;
    background: var(--surface2);
    margin-bottom: 0;
    font-size: 13px;
    line-height: 1.6;
    transition: background 0.15s ease, border-color 0.15s ease, transform 0.15s ease;
  }
  .rec-item:hover {
    background: var(--surface-hover);
    border-color: rgba(var(--primary-rgb), 0.35);
    transform: translateX(2px);
  }
  .rec-item strong {
    font-size: 13.5px;
    font-weight: 700;
    color: var(--text-heading);
    margin-left: 6px;
    vertical-align: middle;
  }
  .rec-badge {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    padding: 2px 8px;
    border-radius: 4px;
    font-family: "JetBrains Mono", monospace;
    font-size: 10.5px;
    font-weight: 800;
    text-transform: uppercase;
    letter-spacing: 0.6px;
    vertical-align: middle;
  }
  .rec-badge.high { background: rgba(248,113,113,0.18); color: #f87171; border: 1px solid rgba(248,113,113,0.3); }
  .rec-badge.medium { background: rgba(251,191,36,0.18); color: #fbbf24; border: 1px solid rgba(251,191,36,0.3); }
  .rec-badge.low { background: rgba(52,211,153,0.18); color: #34d399; border: 1px solid rgba(52,211,153,0.3); }
  .rec-summary { font-size: 13px; color: var(--text); line-height: 1.6; margin-top: 2px; }
  @media (max-width: 900px) {
    .two-col, .alerts-layout, .alert-columns { grid-template-columns: 1fr; }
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
`
