package trend

const trendHTMLTemplateScript = `<script>{{.EChartsJS}}</script>
<script>
  const labels = {{.LabelsJSON}};
  const rows = {{.RowsJSON}};
  const txns = {{.TxnsJSON}};
  const events = {{.EventsJSON}};
  const inserts = {{.InsertJSON}};
  const updates = {{.UpdateJSON}};
  const deletes = {{.DeleteJSON}};
  const tableSeries = {{.TableSeriesJSON}};
  const patternSeries = {{.PatternSeriesJSON}};
  const patternDrilldowns = {{.PatternDrilldownsJSON}};
  const trendSummary = {{.TrendSummaryJSON}};
  window.trendRecommendations = {{.RecommendationsJSON}};
  window.trendTPSSeries = {{.TPSSeriesJSON}};
  window.trendDDLSeries = {{.DDLSeriesJSON}};
  window.trendTxnSeries = {{.TxnSeriesJSON}};
  window.trendEventMixSeries = {{.EventMixSeriesJSON}};
  window.trendHotIntervalSeries = {{.HotIntervalJSON}};

  var _lMaxTPS = {{t "report.html.trend.chartMaxTPS"}};
  var _lDDLEvents = {{t "report.html.trend.chartDDLEvents"}};
  var _lLargestTxnRows = {{t "report.html.trend.chartLargestTxnRows"}};
  var _lLongestTxnSec = {{t "report.html.trend.chartLongestTxnSec"}};
  var _lInsert = {{t "report.html.common.inserts"}};
  var _lUpdate = {{t "report.html.common.updates"}};
  var _lDelete = {{t "report.html.common.deletes"}};
  var _lDDL = {{t "report.html.common.ddl"}};
  var _lMaxHotRows = {{t "report.html.trend.chartMaxHotRows"}};
  var _lHotCount = {{t "report.html.trend.chartHotCount"}};
  var _lDrilldown = {{t "report.html.common.drilldown"}};

  const trendFindingsEl = document.getElementById('trend-findings-list');
  if (trendFindingsEl && trendSummary && trendSummary.length > 0) {
    const ol = document.createElement('ol');
    trendSummary.forEach(f => {
      const li = document.createElement('li');
      const strong = document.createElement('strong');
      strong.textContent = f.kind;
      li.appendChild(strong);
      li.appendChild(document.createTextNode(': ' + f.summary));
      if (f.evidence_refs && f.evidence_refs.length > 0) {
        const span = document.createElement('span');
        span.className = 'evidence-refs';
        span.appendChild(document.createTextNode('['));
        f.evidence_refs.forEach((r, i) => {
          if (i > 0) { span.appendChild(document.createTextNode(', ')); }
          const a = document.createElement('a');
          a.setAttribute('href', '#' + r.anchor);
          a.textContent = r.label;
          span.appendChild(a);
        });
        span.appendChild(document.createTextNode(']'));
        li.appendChild(document.createTextNode(' '));
        li.appendChild(span);
      }
      ol.appendChild(li);
    });
    trendFindingsEl.appendChild(ol);
  }

  const trendRecEl = document.getElementById('trend-recommendations-list');
  if (trendRecEl && window.trendRecommendations && window.trendRecommendations.length > 0) {
    const recOl = document.createElement('ol');
    window.trendRecommendations.forEach(rec => {
      const li = document.createElement('li');
      li.className = 'rec-item';
      const badge = document.createElement('span');
      badge.className = 'rec-badge ' + rec.priority;
      badge.textContent = rec.priority;
      li.appendChild(badge);
      li.appendChild(document.createTextNode(' '));
      const strong = document.createElement('strong');
      strong.textContent = rec.title;
      li.appendChild(strong);
      const summary = document.createElement('div');
      summary.className = 'rec-summary';
      summary.textContent = rec.summary;
      li.appendChild(summary);
      if (rec.evidence_refs && rec.evidence_refs.length > 0) {
        const span = document.createElement('span');
        span.className = 'evidence-refs';
        span.appendChild(document.createTextNode('['));
        rec.evidence_refs.forEach((r, i) => {
          if (i > 0) { span.appendChild(document.createTextNode(', ')); }
          const a = document.createElement('a');
          a.setAttribute('href', '#' + r.anchor);
          a.textContent = r.label;
          span.appendChild(a);
        });
        span.appendChild(document.createTextNode(']'));
        li.appendChild(document.createTextNode(' '));
        li.appendChild(span);
      }
      recOl.appendChild(li);
    });
    trendRecEl.appendChild(recOl);
  }

  function cssVar(name) {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }

  const overallChart = echarts.init(document.getElementById('trend-overall-chart'));
  const opsChart = echarts.init(document.getElementById('trend-ops-chart'));
  const tablesChart = echarts.init(document.getElementById('trend-tables-chart'));
  const patternChartEl = document.getElementById('trend-pattern-chart');
  let patternChart = patternChartEl && patternSeries.length > 0 ? echarts.init(patternChartEl) : null;
  const tpsChart = echarts.init(document.getElementById('trend-tps-chart'));
  const ddlChart = echarts.init(document.getElementById('trend-ddl-chart'));
  const txnChart = echarts.init(document.getElementById('trend-txn-chart'));
  const eventMixChart = echarts.init(document.getElementById('trend-event-mix-chart'));
  const hotIntervalChart = echarts.init(document.getElementById('trend-hot-interval-chart'));

  function makeTrendToolbox() {
    var primary = cssVar('--primary') || '#22d3ee';
    var muted   = cssVar('--muted') || '#8899b0';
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

  function makeTrendDataZoom() {
    var primary = cssVar('--primary') || '#22d3ee';
    var muted   = cssVar('--muted') || '#8899b0';
    return [
      { type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true },
      {
        type: 'slider',
        height: 14,
        bottom: 2,
        borderColor: 'transparent',
        backgroundColor: 'rgba(255, 255, 255, 0.03)',
        fillerColor: 'rgba(34, 211, 238, 0.16)',
        handleStyle: { color: primary, borderColor: primary },
        textStyle: { color: muted, fontSize: 10 }
      }
    ];
  }

  function renderTrendCharts() {
    var primary = cssVar('--primary') || '#22d3ee';
    var accent  = cssVar('--accent') || '#fbbf24';
    var border  = cssVar('--border') || '#223053';
    var muted   = cssVar('--muted') || '#8899b0';
    var text    = cssVar('--text') || '#f1f5f9';

    overallChart.group = 'trend_group';
    overallChart.setOption({
      backgroundColor: 'transparent',
      toolbox: makeTrendToolbox(),
      tooltip: { trigger: 'axis' },
      dataZoom: makeTrendDataZoom(),
      legend: { textStyle: { color: text } },
      grid: { top: 32, bottom: 35, left: 55, right: 25 },
      xAxis: { type: 'category', data: labels, axisLabel: { color: muted } },
      yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
      series: [
        { name: '{{t "report.html.common.rows"}}', type: 'line', smooth: true, data: rows, itemStyle: { color: primary } },
        { name: '{{t "report.html.common.transactions"}}', type: 'line', smooth: true, data: txns, itemStyle: { color: accent } },
        { name: '{{t "report.html.common.events"}}', type: 'line', smooth: true, data: events, itemStyle: { color: '#818cf8' } }
      ]
    });

    opsChart.group = 'trend_group';
    opsChart.setOption({
      backgroundColor: 'transparent',
      toolbox: makeTrendToolbox(),
      tooltip: { trigger: 'axis' },
      dataZoom: makeTrendDataZoom(),
      legend: { textStyle: { color: text } },
      grid: { top: 32, bottom: 35, left: 55, right: 25 },
      xAxis: { type: 'category', data: labels, axisLabel: { color: muted } },
      yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
      series: [
        { name: '{{t "report.html.common.inserts"}}', type: 'bar', stack: 'ops', data: inserts, itemStyle: { color: '#34d399' } },
        { name: '{{t "report.html.common.updates"}}', type: 'bar', stack: 'ops', data: updates, itemStyle: { color: '#38bdf8' } },
        { name: '{{t "report.html.common.deletes"}}', type: 'bar', stack: 'ops', data: deletes, itemStyle: { color: '#fb7185' } }
      ]
    });

    tablesChart.group = 'trend_group';
    tablesChart.setOption({
      backgroundColor: 'transparent',
      toolbox: makeTrendToolbox(),
      tooltip: { trigger: 'axis' },
      dataZoom: makeTrendDataZoom(),
      legend: { textStyle: { color: text } },
      grid: { top: 32, bottom: 35, left: 55, right: 25 },
      xAxis: { type: 'category', data: labels, axisLabel: { color: muted } },
      yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
      series: tableSeries
    });

    tpsChart.group = 'trend_group';
    tpsChart.setOption({
      backgroundColor: 'transparent',
      toolbox: makeTrendToolbox(),
      tooltip: { trigger: 'axis' },
      dataZoom: makeTrendDataZoom(),
      legend: { textStyle: { color: text } },
      grid: { top: 32, bottom: 35, left: 55, right: 25 },
      xAxis: { type: 'category', data: window.trendTPSSeries.map(p => p.snapshot_name), axisLabel: { color: muted } },
      yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
      series: [{ name: _lMaxTPS, type: 'line', smooth: true, data: window.trendTPSSeries.map(p => p.value), itemStyle: { color: primary } }]
    });

    ddlChart.group = 'trend_group';
    ddlChart.setOption({
      backgroundColor: 'transparent',
      toolbox: makeTrendToolbox(),
      tooltip: { trigger: 'axis' },
      dataZoom: makeTrendDataZoom(),
      legend: { textStyle: { color: text } },
      grid: { top: 32, bottom: 35, left: 55, right: 25 },
      xAxis: { type: 'category', data: window.trendDDLSeries.map(p => p.snapshot_name), axisLabel: { color: muted } },
      yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
      series: [{ name: _lDDLEvents, type: 'bar', data: window.trendDDLSeries.map(p => p.value), itemStyle: { color: accent, borderRadius: [4, 4, 0, 0] } }]
    });

    txnChart.group = 'trend_group';
    txnChart.setOption({
      backgroundColor: 'transparent',
      toolbox: makeTrendToolbox(),
      tooltip: { trigger: 'axis' },
      dataZoom: makeTrendDataZoom(),
      legend: { textStyle: { color: text } },
      grid: { top: 32, bottom: 35, left: 55, right: 25 },
      xAxis: { type: 'category', data: window.trendTxnSeries.map(p => p.snapshot_name), axisLabel: { color: muted } },
      yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
      series: [
        { name: _lLargestTxnRows, type: 'line', smooth: true, data: window.trendTxnSeries.map(p => p.size_value), itemStyle: { color: primary } },
        { name: _lLongestTxnSec, type: 'line', smooth: true, data: window.trendTxnSeries.map(p => p.dur_value), itemStyle: { color: accent } }
      ]
    });

    eventMixChart.group = 'trend_group';
    eventMixChart.setOption({
      backgroundColor: 'transparent',
      toolbox: makeTrendToolbox(),
      tooltip: { trigger: 'axis' },
      dataZoom: makeTrendDataZoom(),
      legend: { textStyle: { color: text } },
      grid: { top: 32, bottom: 35, left: 55, right: 25 },
      xAxis: { type: 'category', data: window.trendEventMixSeries.map(p => p.snapshot_name), axisLabel: { color: muted } },
      yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
      series: [
        { name: _lInsert, type: 'bar', stack: 'events', data: window.trendEventMixSeries.map(p => p.inserts), itemStyle: { color: '#34d399' } },
        { name: _lUpdate, type: 'bar', stack: 'events', data: window.trendEventMixSeries.map(p => p.updates), itemStyle: { color: '#22d3ee' } },
        { name: _lDelete, type: 'bar', stack: 'events', data: window.trendEventMixSeries.map(p => p.deletes), itemStyle: { color: '#f87171' } },
        { name: _lDDL, type: 'bar', stack: 'events', data: window.trendEventMixSeries.map(p => p.ddl), itemStyle: { color: '#fbbf24' } }
      ]
    });

    hotIntervalChart.group = 'trend_group';
    hotIntervalChart.setOption({
      backgroundColor: 'transparent',
      toolbox: makeTrendToolbox(),
      tooltip: { trigger: 'axis' },
      dataZoom: makeTrendDataZoom(),
      legend: { textStyle: { color: text } },
      grid: { top: 32, bottom: 35, left: 55, right: 25 },
      xAxis: { type: 'category', data: (window.trendHotIntervalSeries.max_hot_rows || []).map(p => p.snapshot_name), axisLabel: { color: muted } },
      yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
      series: [
        { name: _lMaxHotRows, type: 'line', smooth: true, data: (window.trendHotIntervalSeries.max_hot_rows || []).map(p => p.value), itemStyle: { color: '#f87171' } },
        { name: _lHotCount, type: 'bar', data: (window.trendHotIntervalSeries.hot_count_series || []).map(p => p.value), itemStyle: { color: accent, borderRadius: [4, 4, 0, 0] } }
      ]
    });

    const allCharts = [overallChart, opsChart, tablesChart, patternChart, tpsChart, ddlChart, txnChart, eventMixChart, hotIntervalChart].filter(Boolean);
    allCharts.forEach(c => { c.group = 'trend_group'; });
    echarts.connect('trend_group');
  }

  if (patternChart && patternSeries.length > 0) {
    const patternViewButtons = Array.from(document.querySelectorAll('[data-pattern-view]'));
    const applyPatternView = (view) => {
      const metricKey = view === 'rows' ? 'rows' : 'share_of_rows';
      const muted = cssVar('--muted') || '#94a3b8';
      const border = cssVar('--border') || '#1d2844';
      const text = cssVar('--text') || '#e5eefc';
      const axisLabel = view === 'rows'
        ? { color: muted }
        : { color: muted, formatter: (value) => (Number(value) * 100).toFixed(0) + '%' };
      const series = patternSeries.map((pattern) => {
        const data = metricKey === 'rows' ? pattern.rows : pattern.share_of_rows;
        return {
          name: pattern.label,
          type: 'line',
          smooth: true,
          symbolSize: 8,
          data
        };
      });

      patternChart.setOption({
        backgroundColor: 'transparent',
        tooltip: {
          trigger: 'axis',
          valueFormatter: metricKey === 'rows'
            ? (value) => String(value) + ' {{t "report.html.common.rows"}}'
            : (value) => (Number(value) * 100).toFixed(1) + '%'
        },
        dataZoom: [{ type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true }],
        legend: { type: 'scroll', bottom: 0, textStyle: { color: text } },
        grid: { left: 50, right: 24, top: 24, bottom: 72 },
        xAxis: { type: 'category', data: labels, axisLabel: { color: muted } },
        yAxis: {
          type: 'value',
          axisLabel,
          splitLine: { lineStyle: { color: border } }
        },
        series
      });

      patternViewButtons.forEach((button) => {
        button.setAttribute('aria-pressed', String(button.dataset.patternView === view));
      });
    };

    patternViewButtons.forEach((button) => {
      button.addEventListener('click', () => applyPatternView(button.dataset.patternView || 'share'));
    });

    applyPatternView('share');
  }

  const trendDrilldownsEl = document.getElementById('trend-pattern-drilldowns');
  if (trendDrilldownsEl && patternDrilldowns && patternDrilldowns.length > 0) {
    patternDrilldowns.forEach(dd => {
      const detail = document.createElement('div');
      detail.className = 'drilldown-details';
      detail.style.cssText = 'margin:12px 0;padding:12px 16px;border:1px solid var(--border);border-radius:8px;background:var(--surface2)';
      const title = document.createElement('div');
      title.className = 'drilldown-label';
      title.style.cssText = 'font-size:13px;font-weight:600;color:var(--text);margin-bottom:8px';
      title.textContent = dd.label || dd.pattern_key;
      detail.appendChild(title);
      const why = document.createElement('div');
      why.style.cssText = 'font-size:12px;color:var(--muted);margin-bottom:8px';
      why.appendChild(document.createTextNode(_lDrilldown));
      const whyStrong = document.createElement('strong');
      whyStrong.textContent = dd.why_selected;
      why.appendChild(whyStrong);
      detail.appendChild(why);
      if (dd.key_points && dd.key_points.length > 0) {
        dd.key_points.forEach(kp => {
          const kpRow = document.createElement('div');
          kpRow.style.cssText = 'font-size:12px;margin-top:4px';
          const kpLabel = document.createElement('span');
          kpLabel.className = 'kp-label';
          kpLabel.style.cssText = 'color:var(--accent);margin-right:6px';
          kpLabel.textContent = kp.label + ':';
          kpRow.appendChild(kpLabel);
          kpRow.appendChild(document.createTextNode(kp.summary));
          detail.appendChild(kpRow);
        });
      }
      trendDrilldownsEl.appendChild(detail);
    });
  }

  function setTheme(name) {
    document.documentElement.setAttribute('data-theme', name);
    try { localStorage.setItem('bvtheme', name); } catch (e) {}
    document.querySelectorAll('.theme-btn').forEach(function(b) {
      b.classList.toggle('active', b.getAttribute('data-t') === name);
    });
    renderTrendCharts();
    if (patternChart) {
      const muted = cssVar('--muted') || '#94a3b8';
      const border = cssVar('--border') || '#1d2844';
      const text = cssVar('--text') || '#e5eefc';
      patternChart.setOption({
        legend: { textStyle: { color: text } },
        xAxis: { axisLabel: { color: muted } },
        yAxis: { splitLine: { lineStyle: { color: border } } }
      });
    }
  }

  document.querySelectorAll('.theme-btn').forEach(function(btn) {
    btn.addEventListener('click', function() { setTheme(btn.getAttribute('data-t')); });
  });

  var savedTheme;
  try { savedTheme = localStorage.getItem('bvtheme'); } catch (e) {}
  setTheme(savedTheme || 'nebula');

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

  document.querySelectorAll('button.replay-copy[data-copy]').forEach(function(btn) {
    btn.addEventListener('click', function(e) {
      e.stopPropagation();
      var text = btn.getAttribute('data-copy') || '';
      if (!text || !navigator.clipboard) return;
      navigator.clipboard.writeText(text).then(function() {
        var previous = btn.textContent;
        btn.textContent = '{{t "report.html.analyze.copied"}}';
        setTimeout(function() { btn.textContent = previous; }, 1500);
      });
    });
  });

  window.addEventListener('resize', function () {
    overallChart.resize();
    opsChart.resize();
    tablesChart.resize();
    if (patternChart) patternChart.resize();
    tpsChart.resize();
    ddlChart.resize();
    txnChart.resize();
    eventMixChart.resize();
    hotIntervalChart.resize();
  });
</script>
</body>
</html>`
