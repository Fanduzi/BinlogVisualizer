package report

const htmlReportTemplateScript = `<script>{{.EChartsJS}}</script>
<script>
(function() {
  var tpsLabels   = {{.TPSLabels}};
  var tpsValues   = {{.TPSValues}};
  var minuteLabels = {{.MinuteLabels}};
  var minuteRows   = {{.MinuteRows}};
  var minuteTxns   = {{.MinuteTxns}};
  var tableNames   = {{.TableBarNames}};
  var tableRows    = {{.TableBarRows}};
  var opsPie       = {{.OpsPie}};
  window.tableActivitySeries = {{.TableActivitySeries}};

  var c0, c1, c2, c3, cThroughput;
  var tableCharts = {};

  function escapeHTML(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, function(c) {
      return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c];
    });
  }

  function cssVar(name) {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }

  function showToast(msg) {
    var toast = document.getElementById('toast-notify');
    if (!toast) return;
    toast.textContent = msg;
    toast.classList.add('show');
    setTimeout(function() { toast.classList.remove('show'); }, 2000);
  }

  function makeTheme() {
    return {
      backgroundColor: 'transparent',
      textStyle: { color: cssVar('--muted'), fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif' },
      title: { textStyle: { color: cssVar('--text-heading') } },
      tooltip: {
        backgroundColor: cssVar('--surface2'),
        borderColor: cssVar('--border'),
        borderWidth: 1,
        padding: [10, 14],
        textStyle: { color: cssVar('--text'), fontSize: 12 },
        extraCssText: 'box-shadow: 0 8px 24px rgba(0,0,0,0.35); border-radius: 8px; backdrop-filter: blur(8px);'
      },
      axisPointer: { lineStyle: { color: cssVar('--primary'), width: 1.5, type: 'dashed' } }
    };
  }

  function makeToolbox() {
    var primary = cssVar('--primary');
    var muted = cssVar('--muted');
    return {
      right: 14,
      top: 0,
      itemSize: 13,
      iconStyle: { borderColor: muted },
      emphasis: { iconStyle: { borderColor: primary } },
      feature: {
        dataZoom: { yAxisIndex: 'none', title: { zoom: 'Select Zoom Range', back: 'Reset Zoom' } },
        restore: { title: 'Restore' }
      }
    };
  }

  function makeDataZoom() {
    var primary = cssVar('--primary');
    var muted = cssVar('--muted');
    return [
      { type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true },
      {
        type: 'slider',
        height: 14,
        bottom: 2,
        borderColor: 'transparent',
        backgroundColor: 'rgba(255, 255, 255, 0.03)',
        fillerColor: 'rgba(56, 189, 248, 0.16)',
        handleStyle: { color: primary, borderColor: primary },
        textStyle: { color: muted, fontSize: 10 }
      }
    ];
  }

  function renderCharts() {
    var t = makeTheme();
    var primary = cssVar('--primary');
    var accent  = cssVar('--accent');
    var insert  = cssVar('--insert');
    var update  = cssVar('--update');
    var del     = cssVar('--delete');
    var border  = cssVar('--border');
    var muted   = cssVar('--muted');
    var text    = cssVar('--text');
    var bg      = cssVar('--bg');

    if (c0) c0.dispose();
    if (c1) c1.dispose();
    if (c2) c2.dispose();
    if (c3) c3.dispose();

    var tpsEl = document.getElementById('chart-tps');
    if (tpsEl) {
      c0 = echarts.init(tpsEl, null, {renderer: 'svg'});
      c0.group = 'analyze_activity';
      c0.setOption({
        ...t,
        toolbox: makeToolbox(),
        legend: { show: false },
        dataZoom: makeDataZoom(),
        grid: { top: 28, bottom: 35, left: 55, right: 20 },
        xAxis: {
          type: 'category',
          data: tpsLabels,
          axisLine: { lineStyle: { color: border } },
          axisLabel: { color: muted, fontSize: 11, margin: 12 },
          splitLine: { show: false }
        },
        yAxis: {
          type: 'value',
          axisLine: { show: false },
          axisLabel: { color: muted, fontSize: 11 },
          splitLine: { lineStyle: { color: border, type: 'dashed' } }
        },
        tooltip: {
          ...t.tooltip,
          trigger: 'axis',
          formatter: function(params) {
            if (!params || !params.length) return '';
            var p = params[0];
            return '<div style="font-weight:700;margin-bottom:4px;color:' + text + '">' + escapeHTML(p.name) + '</div>' +
                   '<div style="display:flex;align-items:center;gap:6px">' +
                   '<span style="display:inline-block;width:8px;height:8px;border-radius:50%;background:' + accent + '"></span>' +
                   '<span>{{t "report.html.analyze.avgTPSPerMinute"}}:</span> <strong>' + Number(p.value).toFixed(2) + '</strong></div>';
          }
        },
        series: [{
          name: '{{t "report.html.analyze.avgTPSPerMinute"}}',
          type: 'line',
          data: tpsValues,
          smooth: 0.3,
          symbol: 'none',
          lineStyle: { color: accent, width: 2.5 },
          areaStyle: {
            color: {
              type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
              colorStops: [{offset: 0, color: accent + '33'}, {offset: 1, color: accent + '00'}]
            }
          }
        }]
      });
    }

    var timelineEl = document.getElementById('chart-timeline');
    if (timelineEl) {
      c1 = echarts.init(timelineEl, null, {renderer: 'svg'});
      c1.group = 'analyze_activity';
      c1.setOption({
        ...t,
        toolbox: makeToolbox(),
        legend: { show: false },
        dataZoom: makeDataZoom(),
        grid: { top: 28, bottom: 35, left: 55, right: 20 },
        xAxis: {
          type: 'category',
          data: minuteLabels,
          axisLine: { lineStyle: { color: border } },
          axisLabel: { color: muted, fontSize: 11, margin: 12 },
          splitLine: { show: false }
        },
        yAxis: {
          type: 'value',
          axisLine: { show: false },
          axisLabel: { color: muted, fontSize: 11 },
          splitLine: { lineStyle: { color: border, type: 'dashed' } }
        },
        tooltip: {
          ...t.tooltip,
          trigger: 'axis',
          formatter: function(params) {
            if (!params || !params.length) return '';
            var p = params[0];
            return '<div style="font-weight:700;margin-bottom:4px;color:' + text + '">' + escapeHTML(p.name) + '</div>' +
                   '<div style="display:flex;align-items:center;gap:6px">' +
                   '<span style="display:inline-block;width:8px;height:8px;border-radius:50%;background:' + primary + '"></span>' +
                   '<span>{{t "report.html.common.rows"}}:</span> <strong>' + Number(p.value).toLocaleString() + '</strong></div>';
          }
        },
        series: [{
          name: '{{t "report.html.common.rows"}}',
          type: 'line',
          data: minuteRows,
          smooth: 0.3,
          symbol: 'none',
          lineStyle: { color: primary, width: 2.5 },
          areaStyle: {
            color: {
              type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
              colorStops: [{offset: 0, color: primary + '4d'}, {offset: 1, color: primary + '00'}]
            }
          }
        }]
      });
    }

    if (c0 && c1) {
      echarts.connect('analyze_activity');
    }

    var tablesEl = document.getElementById('chart-tables');
    if (tablesEl) {
      c2 = echarts.init(tablesEl, null, {renderer: 'svg'});
      c2.setOption({
        ...t,
        legend: { show: false },
        dataZoom: [{ type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true, yAxisIndex: [0] }],
        grid: { top: 10, bottom: 25, left: 16, right: 24, containLabel: true },
        xAxis: {
          type: 'value',
          axisLabel: { color: muted, fontSize: 11 },
          axisLine: { show: false },
          splitLine: { lineStyle: { color: border, type: 'dashed' } }
        },
        yAxis: {
          type: 'category',
          data: tableNames,
          inverse: true,
          axisLine: { show: false },
          axisLabel: { color: muted, fontSize: 11, width: 140, overflow: 'truncate' },
          splitLine: { show: false }
        },
        tooltip: {
          ...t.tooltip,
          trigger: 'axis',
          axisPointer: { type: 'shadow' },
          formatter: function(params) {
            if (!params || !params.length) return '';
            var p = params[0];
            return '<div style="font-weight:700;margin-bottom:4px">' + escapeHTML(p.name) + '</div>' +
                   '<div>{{t "report.html.common.totalRows"}}: <strong>' + Number(p.value).toLocaleString() + '</strong></div>';
          }
        },
        series: [{
          type: 'bar',
          data: tableRows,
          barMaxWidth: 18,
          itemStyle: {
            color: {
              type: 'linear', x: 0, y: 0, x2: 1, y2: 0,
              colorStops: [{offset: 0, color: accent + 'bb'}, {offset: 1, color: accent}]
            },
            borderRadius: [0, 6, 6, 0]
          }
        }]
      });
    }

    var opsEl = document.getElementById('chart-ops');
    if (opsEl) {
      c3 = echarts.init(opsEl, null, {renderer: 'svg'});
      c3.setOption({
        ...t,
        tooltip: {
          ...t.tooltip,
          trigger: 'item',
          formatter: function(p) {
            return '<div style="font-weight:700;margin-bottom:4px">' + escapeHTML(p.name) + '</div>' +
                   '<div>' + p.marker + ' ' + Number(p.value).toLocaleString() + ' (' + p.percent + '%)</div>';
          }
        },
        legend: { bottom: 0, textStyle: { color: muted, fontSize: 11 }, itemGap: 14 },
        series: [{
          name: '{{t "report.html.common.operations"}}',
          type: 'pie',
          radius: ['45%', '72%'],
          center: ['50%', '44%'],
          data: opsPie,
          label: { show: false },
          emphasis: {
            label: { show: true, fontSize: 13, fontWeight: 700, color: text },
            itemStyle: { shadowBlur: 10, shadowOffsetX: 0, shadowColor: 'rgba(0, 0, 0, 0.5)' }
          },
          itemStyle: { borderColor: bg, borderWidth: 3 },
          color: [insert, update, del]
        }]
      });
    }
  }

  function renderTableCharts(tableKey, domID) {
    var data = window.tableActivitySeries[tableKey];
    if (!data) return;
    if (tableCharts[tableKey]) {
      tableCharts[tableKey].activity.resize();
      tableCharts[tableKey].ops.resize();
      return;
    }

    var t = makeTheme();
    var primary = cssVar('--primary');
    var insert  = cssVar('--insert');
    var update  = cssVar('--update');
    var del     = cssVar('--delete');
    var border  = cssVar('--border');
    var muted   = cssVar('--muted');

    var groupKey = 'table_' + domID;

    var actEl = document.getElementById('chart-table-activity-' + domID);
    if (!actEl) return;
    var activity = echarts.init(actEl, null, {renderer: 'svg'});
    activity.group = groupKey;
    activity.setOption({
      ...t,
      toolbox: makeToolbox(),
      legend: { show: false },
      dataZoom: makeDataZoom(),
      grid: { top: 28, bottom: 30, left: 58, right: 16 },
      xAxis: {
        type: 'category',
        data: data.labels,
        axisLine: { lineStyle: { color: border } },
        axisLabel: { color: muted, fontSize: 10 },
      },
      yAxis: {
        type: 'value',
        name: '{{t "report.text.rowsPerMinuteShort"}}',
        nameTextStyle: { color: muted, fontSize: 10 },
        axisLabel: { color: muted, fontSize: 10 },
        splitLine: { lineStyle: { color: border, type: 'dashed' } }
      },
      tooltip: { ...t.tooltip, trigger: 'axis' },
      series: [{
        name: '{{t "report.html.common.rows"}}',
        type: 'line',
        smooth: 0.25,
        symbol: 'circle',
        symbolSize: 6,
        data: data.rows,
        lineStyle: { color: primary, width: 2 }
      }]
    });

    var opsEl = document.getElementById('chart-table-ops-' + domID);
    if (!opsEl) return;
    var ops = echarts.init(opsEl, null, {renderer: 'svg'});
    ops.group = groupKey;
    ops.setOption({
      ...t,
      toolbox: makeToolbox(),
      legend: { top: 0, right: 48, textStyle: { color: muted, fontSize: 10 } },
      dataZoom: makeDataZoom(),
      grid: { top: 28, bottom: 30, left: 58, right: 16 },
      xAxis: {
        type: 'category',
        data: data.labels,
        axisLine: { lineStyle: { color: border } },
        axisLabel: { color: muted, fontSize: 10 },
      },
      yAxis: {
        type: 'value',
        name: '{{t "report.text.rowsPerMinuteShort"}}',
        nameTextStyle: { color: muted, fontSize: 10 },
        axisLabel: { color: muted, fontSize: 10 },
        splitLine: { lineStyle: { color: border, type: 'dashed' } }
      },
      tooltip: { ...t.tooltip, trigger: 'axis', axisPointer: { type: 'shadow' } },
      series: [
        { name: '{{t "report.html.common.inserts"}}', type: 'bar', stack: 'ops', data: data.insert_rows, itemStyle: { color: insert } },
        { name: '{{t "report.html.common.updates"}}', type: 'bar', stack: 'ops', data: data.update_rows, itemStyle: { color: update } },
        { name: '{{t "report.html.common.deletes"}}', type: 'bar', stack: 'ops', data: data.delete_rows, itemStyle: { color: del } }
      ]
    });

    echarts.connect(groupKey);
    tableCharts[tableKey] = { activity: activity, ops: ops };
  }

  // Theme switching
  function setTheme(name) {
    document.documentElement.setAttribute('data-theme', name);
    try { localStorage.setItem('bvtheme', name); } catch (e) {}
    document.querySelectorAll('.theme-btn').forEach(function(b) {
      b.classList.toggle('active', b.getAttribute('data-t') === name);
    });
    renderCharts();
    Object.keys(tableCharts).forEach(function(key) {
      tableCharts[key].activity.dispose();
      tableCharts[key].ops.dispose();
    });
    tableCharts = {};
    document.querySelectorAll('tr.table-detail-row:not([hidden])').forEach(function(row) {
      renderTableCharts(row.getAttribute('data-table-key'), row.getAttribute('data-table-dom-id'));
    });
    renderThroughputChart();
  }

  function detailRowFor(domID) {
    return domID ? document.getElementById('table-detail-' + domID) : null;
  }

  document.querySelectorAll('.theme-btn').forEach(function(btn) {
    btn.addEventListener('click', function() { setTheme(btn.getAttribute('data-t')); });
  });

  // Table Row Expand/Collapse
  document.querySelectorAll('tr.table-summary-row.has-activity').forEach(function(row) {
    row.addEventListener('click', function() {
      var tableKey = row.getAttribute('data-table-key');
      var domID = row.getAttribute('data-table-dom-id');
      var detail = detailRowFor(domID);
      if (!detail) return;
      var isHidden = detail.hasAttribute('hidden');
      document.querySelectorAll('tr.table-detail-row').forEach(function(other) {
        other.setAttribute('hidden', '');
      });
      document.querySelectorAll('tr.table-summary-row').forEach(function(r) {
        r.classList.remove('open');
      });
      if (!isHidden) {
        detail.setAttribute('hidden', '');
        return;
      }
      detail.removeAttribute('hidden');
      row.classList.add('open');
      renderTableCharts(tableKey, domID);
    });
  });

  // Live Table Filtering
  var tableFilterInput = document.getElementById('table-filter-input');
  if (tableFilterInput) {
    tableFilterInput.addEventListener('input', function(e) {
      var query = (e.target.value || '').toLowerCase().trim();
      var summaryRows = document.querySelectorAll('tr.table-summary-row');
      summaryRows.forEach(function(row) {
        var key = (row.getAttribute('data-table-key') || '').toLowerCase();
        var match = key.indexOf(query) !== -1;
        row.style.display = match ? '' : 'none';
        var detail = detailRowFor(row.getAttribute('data-table-dom-id'));
        if (detail && !match) {
          detail.setAttribute('hidden', '');
          row.classList.remove('open');
        }
      });
    });
  }

  // Live transaction filtering
  var transactionFilterInput = document.getElementById('transaction-filter-input');
  if (transactionFilterInput) {
    transactionFilterInput.addEventListener('input', function(e) {
      var query = (e.target.value || '').toLowerCase().trim();
      document.querySelectorAll('[data-transaction-key]').forEach(function(item) {
        var key = (item.getAttribute('data-transaction-key') || '').toLowerCase();
        item.style.display = key.indexOf(query) !== -1 ? '' : 'none';
      });
    });
  }

  // Table Column Sorting
  var currentSortCol = null;
  var currentSortAsc = true;
  document.querySelectorAll('#top-tables-table thead th.sortable').forEach(function(th) {
    th.addEventListener('click', function() {
      var sortKey = th.getAttribute('data-sort');
      if (currentSortCol === sortKey) {
        currentSortAsc = !currentSortAsc;
      } else {
        currentSortCol = sortKey;
        currentSortAsc = false; // default desc for metrics
      }
      var tbody = document.querySelector('#top-tables-table tbody');
      if (!tbody) return;
      var rows = Array.from(tbody.querySelectorAll('tr.table-summary-row'));
      rows.sort(function(a, b) {
        var colIdx = { schema: 0, table: 1, total: 2, bytes: 3, ins: 4, upd: 5, del: 6, ddl: 7, txns: 8 }[sortKey];
        if (colIdx < 2) {
          var aText = a.cells[colIdx].textContent.trim();
          var bText = b.cells[colIdx].textContent.trim();
          return currentSortAsc ? aText.localeCompare(bText) : bText.localeCompare(aText);
        }
        var aVal = Number(a.cells[colIdx].dataset.raw);
        var bVal = Number(b.cells[colIdx].dataset.raw);
        return currentSortAsc ? aVal - bVal : bVal - aVal;
      });
      rows.forEach(function(row) {
        tbody.appendChild(row);
        var detail = detailRowFor(row.getAttribute('data-table-dom-id'));
        if (detail) tbody.appendChild(detail);
      });
    });
  });

  // Throughput chart
  var throughputLabels = {{.ThroughputLabels}};
  var throughputBytes = {{.ThroughputBytes}};
  var throughputRows = {{.ThroughputRows}};

  function renderThroughputChart() {
    var el = document.getElementById('chart-throughput');
    if (!el || throughputLabels.length === 0) return;
    var t = makeTheme();
    var primary = cssVar('--primary');
    var accent = cssVar('--accent');
    var border = cssVar('--border');
    var muted = cssVar('--muted');

    cThroughput = cThroughput || echarts.init(el, null, {renderer: 'svg'});
    cThroughput.setOption({
      ...t,
      toolbox: makeToolbox(),
      legend: { textStyle: { color: muted, fontSize: 11 }, top: 2, left: 'center', itemGap: 24 },
      dataZoom: makeDataZoom(),
      grid: { top: 38, bottom: 35, left: 65, right: 65 },
      xAxis: {
        type: 'category',
        data: throughputLabels,
        axisLine: { lineStyle: { color: border } },
        axisLabel: { color: muted, fontSize: 11 }
      },
      yAxis: [
        {
          type: 'value',
          name: '{{t "report.html.analyze.binlogBytesShort"}}',
          nameTextStyle: { color: muted, fontSize: 11 },
          axisLabel: {
            color: muted,
            fontSize: 11,
            formatter: function(v) {
              if (v >= 1e9) return (v/1e9).toFixed(1) + ' GB';
              if (v >= 1e6) return (v/1e6).toFixed(1) + ' MB';
              if (v >= 1e3) return (v/1e3).toFixed(1) + ' KB';
              return v + ' B';
            }
          },
          splitLine: { lineStyle: { color: border, type: 'dashed' } }
        },
        {
          type: 'value',
          name: '{{t "report.html.common.rows"}}',
          nameTextStyle: { color: muted, fontSize: 11 },
          axisLabel: { color: muted, fontSize: 11 },
          splitLine: { show: false }
        }
      ],
      tooltip: { ...t.tooltip, trigger: 'axis' },
      series: [
        {
          name: '{{t "report.html.analyze.binlogBytesShort"}}',
          type: 'bar',
          data: throughputBytes,
          itemStyle: { color: primary, borderRadius: [4, 4, 0, 0] },
          barMaxWidth: 36
        },
        {
          name: '{{t "report.html.common.rows"}}',
          type: 'line',
          yAxisIndex: 1,
          data: throughputRows,
          smooth: 0.3,
          symbol: 'circle',
          symbolSize: 6,
          lineStyle: { color: accent, width: 2.5 }
        }
      ]
    });
  }

  // One-click Copy Helper
  document.querySelectorAll('button.copy-btn[data-copy]').forEach(function(btn) {
    btn.addEventListener('click', function(e) {
      e.stopPropagation();
      var text = btn.getAttribute('data-copy') || '';
      if (!text || !navigator.clipboard) return;
      navigator.clipboard.writeText(text).then(function() {
        var prev = btn.textContent;
        btn.textContent = '{{t "report.html.analyze.copied"}}';
        showToast('{{t "report.html.analyze.copied"}}');
        setTimeout(function() { btn.textContent = prev; }, 1500);
      });
    });
  });

  // Copy Executive Summary
  var copySummaryBtn = document.getElementById('btn-copy-summary');
  if (copySummaryBtn) {
    copySummaryBtn.addEventListener('click', function() {
      var summaryText = "# BinlogViz Analyze Report\n" +
        "- Transactions: {{.TotalTxns}}\n" +
        "- Affected Rows: {{.TotalRows}}\n" +
        "- Events: {{.TotalEvents}}\n" +
        "{{if .StartTime}}- Time Window: {{.StartTime}} -> {{.EndTime}} ({{.Duration}})\n{{end}}" +
        "- {{t "report.label.timestamps"}}: {{.TimestampBasis}}\n" +
        "- Generated: {{.GeneratedAt}}\n";
      if (navigator.clipboard) {
        navigator.clipboard.writeText(summaryText).then(function() {
          showToast("Summary copied to clipboard!");
        });
      }
    });
  }

  // Back to Top button listener
  var backToTopBtn = document.getElementById('btn-back-to-top');
  if (backToTopBtn) {
    window.addEventListener('scroll', function() {
      if (window.scrollY > 300) {
        backToTopBtn.classList.add('visible');
      } else {
        backToTopBtn.classList.remove('visible');
      }
    });
    backToTopBtn.addEventListener('click', function() {
      window.scrollTo({ top: 0, behavior: 'smooth' });
    });
  }

  // Initialize Theme
  var saved;
  try { saved = localStorage.getItem('bvtheme'); } catch (e) {}
  setTheme(saved || 'nebula');

  window.addEventListener('resize', function() {
    c0 && c0.resize();
    c1 && c1.resize();
    c2 && c2.resize();
    c3 && c3.resize();
    cThroughput && cThroughput.resize();
    Object.keys(tableCharts).forEach(function(key) {
      tableCharts[key].activity.resize();
      tableCharts[key].ops.resize();
    });
  });
})();
</script>
</body>
</html>
`
