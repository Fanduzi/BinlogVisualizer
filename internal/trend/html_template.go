package trend

import "binlogviz/internal/report"

const trendHTMLTemplate = trendHTMLTemplateHead + report.SharedHTMLThemeCSS +
	trendHTMLTemplateStyles + trendHTMLTemplateBody + trendHTMLTemplateScript

const trendHTMLTemplateHead = `<!DOCTYPE html>
<html lang="{{lang}}">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>{{t "report.html.trend.title"}}</title>
<style>
`

const trendHTMLTemplateStyles = `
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

  .hero {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 14px;
    padding: 20px 24px;
    margin-bottom: 20px;
    box-shadow: var(--card-shadow);
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 16px;
    flex-wrap: wrap;
  }
  .hero-brand { display: flex; align-items: center; gap: 12px; }
  .hero h1 {
    margin: 0 0 4px;
    font-size: 22px;
    font-weight: 800;
    color: var(--text-heading);
    font-family: "JetBrains Mono", "Fira Code", monospace;
  }
  .hero h1 span {
    background: linear-gradient(135deg, var(--primary), var(--accent));
    -webkit-background-clip: text;
    -webkit-text-fill-color: transparent;
  }
  .hero p { margin: 0; color: var(--muted); font-size: 12px; }
` + "  \n" + `  .theme-switcher {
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
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 16px 18px;
    box-shadow: var(--card-shadow);
    position: relative;
    overflow: hidden;
    transition: transform 0.2s;
  }
  .card:hover { transform: translateY(-2px); border-color: rgba(var(--primary-rgb), 0.35); }
  .card::before {
    content: "";
    position: absolute;
    top: 0; left: 0; right: 0;
    height: 3px;
    background: linear-gradient(90deg, var(--primary), var(--accent));
  }
  .label {
    color: var(--muted);
    font-size: 11px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.8px;
  }
  .value {
    font-size: 24px;
    font-weight: 800;
    margin-top: 8px;
    color: var(--text-heading);
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-variant-numeric: tabular-nums;
  }

  .section {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 14px;
    margin-bottom: 22px;
    overflow: hidden;
    box-shadow: var(--card-shadow);
  }
  .section-header {
    padding: 14px 18px;
    border-bottom: 1px solid var(--border);
    font-weight: 700;
    font-size: 13.5px;
    color: var(--text-heading);
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .section-body { padding: 18px; }
  .section-tools {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    margin-bottom: 14px;
    flex-wrap: wrap;
  }
  .segment-control {
    display: inline-flex;
    padding: 3px;
    background: var(--surface2);
    border: 1px solid var(--border);
    border-radius: 999px;
    gap: 4px;
  }
  .segment-control button {
    appearance: none;
    border: 0;
    border-radius: 999px;
    background: transparent;
    color: var(--muted);
    padding: 6px 14px;
    font-size: 12px;
    font-weight: 700;
    letter-spacing: 0.5px;
    cursor: pointer;
    transition: background 0.15s, color 0.15s;
  }
  .segment-control button[aria-pressed="true"] {
    background: var(--primary);
    color: #04111c;
  }
  .pattern-chart { width: 100%; height: 420px; min-height: 420px; }
  .empty-state {
    padding: 18px;
    border: 1px dashed var(--border);
    border-radius: 10px;
    color: var(--muted);
    background: var(--surface2);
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
  .pattern-hint { color: var(--muted); font-size: 12px; }
  .chart-box { width: 100%; height: 320px; }
` + "  \n" + `  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td {
    padding: 10px 14px;
    border-bottom: 1px solid var(--border);
    text-align: left;
  }
  th {
    color: var(--muted);
    text-transform: uppercase;
    font-size: 11px;
    letter-spacing: 0.6px;
    background: var(--surface2);
    font-weight: 700;
  }
  td {
    font-family: "JetBrains Mono", "Fira Code", monospace;
    font-size: 12.5px;
  }
  tbody tr:hover { background: var(--surface-hover); }
  tbody tr:last-child td { border-bottom: none; }

  #trend-findings-list ol,
  #trend-recommendations-list ol {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  #trend-findings-list li {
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
  #trend-findings-list li:hover {
    background: var(--surface-hover);
    border-color: rgba(var(--primary-rgb), 0.35);
    transform: translateX(2px);
  }
  #trend-findings-list li strong {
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
