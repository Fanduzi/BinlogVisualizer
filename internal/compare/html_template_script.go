package compare

const compareHTMLTemplateScript = `  <script>{{.EChartsJS}}</script>
  <script>
    window.compareSummaryPairs = {{.SummaryPairsJSON}};
    window.compareTopTables = {{.TopTablesJSON}};
    window.comparePatternChanges = {{.PatternChangesJSON}};
    window.comparePatternDrilldowns = {{.PatternDrilldownsJSON}};
    window.compareOpsMix = {{.OpsMixJSON}};
    window.compareAlertCounts = {{.AlertCountsJSON}};
    window.compareKeyFindings = {{.KeyFindingsJSON}};
    window.compareRecommendations = {{.RecommendationsJSON}};
    window.compareDDLChanges = {{.DDLChangesJSON}};
    window.compareTxnDiagnostics = {{.TxnDiagnosticsJSON}};
    window.compareHotIntervals = {{.HotIntervalsJSON}};
    window.compareEventMixDelta = {{.EventMixDeltaJSON}};

    var _lBaseline = {{t "report.html.compare.baseline"}};
    var _lCurrent = {{t "report.html.compare.current"}};
    var _lLargestTxnRows = {{t "report.html.compare.largestTxnRows"}};
    var _lLongestTxnSec = {{t "report.html.compare.longestTxnSec"}};
    var _lInsert = {{t "report.html.common.inserts"}};
    var _lUpdate = {{t "report.html.common.updates"}};
    var _lDelete = {{t "report.html.common.deletes"}};
    var _lDDL = {{t "report.html.common.ddl"}};
    var _lDrilldown = {{t "report.html.common.drilldown"}};

    const findingsEl = document.getElementById('compare-findings-list');
    if (findingsEl && window.compareKeyFindings && window.compareKeyFindings.length > 0) {
      const ol = document.createElement('ol');
      window.compareKeyFindings.forEach(f => {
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
          span.classList.add('evidence-refs');
          li.appendChild(span);
        }
        ol.appendChild(li);
      });
      findingsEl.appendChild(ol);
    }

    const recommendationsEl = document.getElementById('compare-recommendations-list');
    if (recommendationsEl && window.compareRecommendations && window.compareRecommendations.length > 0) {
      const recOl = document.createElement('ol');
      window.compareRecommendations.forEach(rec => {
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
      recommendationsEl.appendChild(recOl);
    }

    function cssVar(name) {
      return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    }

    var summaryChart = echarts.init(document.getElementById('compare-summary-chart'));
    var topTablesChart = echarts.init(document.getElementById('compare-top-tables'));
    var patternChangesChart = echarts.init(document.getElementById('compare-pattern-changes'));
    var opsMixChart = echarts.init(document.getElementById('compare-ops-mix'));
    var alertChart = echarts.init(document.getElementById('compare-alerts'));
    var ddlChart = echarts.init(document.getElementById('compare-ddl-chart'));
    var txnChart = echarts.init(document.getElementById('compare-txn-chart'));
    var hotChart = echarts.init(document.getElementById('compare-hot-chart'));
    var eventMixChart = echarts.init(document.getElementById('compare-event-mix-chart'));

    function makeCompareToolbox() {
      var primary = cssVar('--primary') || '#818cf8';
      var muted   = cssVar('--muted') || '#64748b';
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

    function renderAllCharts() {
      var primary = cssVar('--primary') || '#818cf8';
      var accent  = cssVar('--accent') || '#22d3ee';
      var border  = cssVar('--border') || '#1c1c2e';
      var muted   = cssVar('--muted') || '#64748b';
      var text    = cssVar('--text') || '#f1f5f9';

      summaryChart.setOption({
        animation: false,
        backgroundColor: 'transparent',
        toolbox: makeCompareToolbox(),
        tooltip: { show: false },
        dataZoom: [{ type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true, yAxisIndex: [0] }],
        legend: { data: ['{{t "report.html.compare.baseline"}}', '{{t "report.html.compare.current"}}'], bottom: 0, textStyle: { color: text } },
        grid: { left: 16, right: 24, top: 28, bottom: 48, containLabel: true },
        xAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
        yAxis: { type: 'category', data: window.compareSummaryPairs.map((item) => item.name), axisLabel: { color: text } },
        series: [
          { name: '{{t "report.html.compare.baseline"}}', type: 'bar', data: window.compareSummaryPairs.map((item) => item.baseline), itemStyle: { color: primary, borderRadius: [0, 4, 4, 0] } },
          { name: '{{t "report.html.compare.current"}}', type: 'bar', data: window.compareSummaryPairs.map((item) => item.current), itemStyle: { color: accent, borderRadius: [0, 4, 4, 0] } },
        ],
      });

      topTablesChart.setOption({
        animation: false,
        backgroundColor: 'transparent',
        toolbox: makeCompareToolbox(),
        tooltip: { show: false },
        dataZoom: [{ type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true, yAxisIndex: [0] }],
        legend: { data: ['{{t "report.html.compare.baseline"}}', '{{t "report.html.compare.current"}}'], bottom: 0, textStyle: { color: text } },
        grid: { left: 16, right: 24, top: 28, bottom: 48, containLabel: true },
        xAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
        yAxis: { type: 'category', data: window.compareTopTables.map((item) => item.name), axisLabel: { color: text } },
        series: [
          { name: '{{t "report.html.compare.baseline"}}', type: 'bar', data: window.compareTopTables.map((item) => item.baseline), itemStyle: { color: primary, borderRadius: [0, 4, 4, 0] } },
          { name: '{{t "report.html.compare.current"}}', type: 'bar', data: window.compareTopTables.map((item) => item.current), itemStyle: { color: accent, borderRadius: [0, 4, 4, 0] } },
        ],
      });

      patternChangesChart.setOption({
        animation: false,
        backgroundColor: 'transparent',
        toolbox: makeCompareToolbox(),
        tooltip: { show: false },
        dataZoom: [{ type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true, yAxisIndex: [0] }],
        legend: { data: ['{{t "report.html.compare.baseline"}}', '{{t "report.html.compare.current"}}'], bottom: 0, textStyle: { color: text } },
        grid: { left: 16, right: 24, top: 28, bottom: 56, containLabel: true },
        xAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
        yAxis: { type: 'category', data: window.comparePatternChanges.map((item) => item.name), axisLabel: { color: text } },
        series: [
          { name: '{{t "report.html.compare.baseline"}}', type: 'bar', data: window.comparePatternChanges.map((item) => item.baseline), itemStyle: { color: primary, borderRadius: [0, 4, 4, 0] } },
          { name: '{{t "report.html.compare.current"}}', type: 'bar', data: window.comparePatternChanges.map((item) => item.current), itemStyle: { color: accent, borderRadius: [0, 4, 4, 0] } },
        ],
      });

      opsMixChart.setOption({
        animation: false,
        backgroundColor: 'transparent',
        toolbox: makeCompareToolbox(),
        tooltip: { show: false },
        dataZoom: [{ type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true }],
        legend: { data: ['{{t "report.html.compare.baseline"}}', '{{t "report.html.compare.current"}}'], bottom: 0, textStyle: { color: text } },
        grid: { left: 16, right: 24, top: 28, bottom: 48, containLabel: true },
        xAxis: { type: 'category', data: window.compareOpsMix.map((item) => item.name), axisLabel: { color: text } },
        yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
        series: [
          { name: '{{t "report.html.compare.baseline"}}', type: 'bar', data: window.compareOpsMix.map((item) => item.baseline), itemStyle: { color: primary, borderRadius: [4, 4, 0, 0] } },
          { name: '{{t "report.html.compare.current"}}', type: 'bar', data: window.compareOpsMix.map((item) => item.current), itemStyle: { color: accent, borderRadius: [4, 4, 0, 0] } },
        ],
      });

      alertChart.setOption({
        animation: false,
        backgroundColor: 'transparent',
        tooltip: { show: false },
        dataZoom: [{ type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true }],
        grid: { left: 16, right: 24, top: 20, bottom: 24, containLabel: true },
        xAxis: { type: 'category', data: window.compareAlertCounts.map((item) => item.name), axisLabel: { color: text } },
        yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
        series: [{
          type: 'bar',
          data: window.compareAlertCounts.map((item, idx) => ({ value: item.value, itemStyle: { color: idx === 0 ? '#34d399' : '#f87171', borderRadius: [4, 4, 0, 0] } })),
          barWidth: 48,
        }],
      });

      ddlChart.setOption({
        animation: false,
        backgroundColor: 'transparent',
        tooltip: { show: false },
        dataZoom: [{ type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true }],
        grid: { left: 16, right: 24, top: 20, bottom: 24, containLabel: true },
        xAxis: { type: 'category', data: [_lBaseline, _lCurrent], axisLabel: { color: text } },
        yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
        series: [{
          type: 'bar',
          data: [
            { value: window.compareDDLChanges.baseline_count, itemStyle: { color: primary, borderRadius: [4, 4, 0, 0] } },
            { value: window.compareDDLChanges.current_count, itemStyle: { color: accent, borderRadius: [4, 4, 0, 0] } }
          ],
          barWidth: 48,
        }],
      });

      txnChart.setOption({
        animation: false,
        backgroundColor: 'transparent',
        tooltip: { show: false },
        dataZoom: [{ type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true }],
        legend: { data: [_lBaseline, _lCurrent], bottom: 0, textStyle: { color: text } },
        grid: { left: 16, right: 24, top: 16, bottom: 48, containLabel: true },
        xAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
        yAxis: { type: 'category', data: [_lLargestTxnRows, _lLongestTxnSec], axisLabel: { color: text } },
        series: [
          { name: _lBaseline, type: 'bar', data: [window.compareTxnDiagnostics.largest_txn.baseline_rows, window.compareTxnDiagnostics.longest_txn.baseline_seconds], itemStyle: { color: primary, borderRadius: [0, 4, 4, 0] } },
          { name: _lCurrent, type: 'bar', data: [window.compareTxnDiagnostics.largest_txn.current_rows, window.compareTxnDiagnostics.longest_txn.current_seconds], itemStyle: { color: accent, borderRadius: [0, 4, 4, 0] } },
        ],
      });

      hotChart.setOption({
        animation: false,
        backgroundColor: 'transparent',
        tooltip: { show: false },
        dataZoom: [{ type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true }],
        grid: { left: 16, right: 24, top: 20, bottom: 24, containLabel: true },
        xAxis: { type: 'category', data: [_lBaseline, _lCurrent], axisLabel: { color: text } },
        yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
        series: [{
          type: 'bar',
          data: [
            { value: window.compareHotIntervals.baseline_top_rows, itemStyle: { color: primary, borderRadius: [4, 4, 0, 0] } },
            { value: window.compareHotIntervals.current_top_rows, itemStyle: { color: accent, borderRadius: [4, 4, 0, 0] } }
          ],
          barWidth: 48,
        }],
      });

      eventMixChart.setOption({
        animation: false,
        backgroundColor: 'transparent',
        tooltip: { show: false },
        dataZoom: [{ type: 'inside', zoomOnMouseWheel: true, moveOnMouseMove: true }],
        grid: { left: 16, right: 24, top: 20, bottom: 24, containLabel: true },
        xAxis: { type: 'category', data: [_lInsert, _lUpdate, _lDelete, _lDDL], axisLabel: { color: text } },
        yAxis: { type: 'value', axisLabel: { color: muted }, splitLine: { lineStyle: { color: border } } },
        series: [{
          type: 'bar',
          data: [
            { value: window.compareEventMixDelta.insert_delta, itemStyle: { color: window.compareEventMixDelta.insert_delta >= 0 ? '#34d399' : '#f87171', borderRadius: [4, 4, 0, 0] } },
            { value: window.compareEventMixDelta.update_delta, itemStyle: { color: window.compareEventMixDelta.update_delta >= 0 ? '#34d399' : '#f87171', borderRadius: [4, 4, 0, 0] } },
            { value: window.compareEventMixDelta.delete_delta, itemStyle: { color: window.compareEventMixDelta.delete_delta >= 0 ? '#34d399' : '#f87171', borderRadius: [4, 4, 0, 0] } },
            { value: window.compareEventMixDelta.ddl_delta, itemStyle: { color: window.compareEventMixDelta.ddl_delta >= 0 ? '#34d399' : '#f87171', borderRadius: [4, 4, 0, 0] } },
          ],
          barWidth: 48,
        }],
      });
    }

    const drilldownsEl = document.getElementById('compare-pattern-drilldowns');
    if (drilldownsEl && window.comparePatternDrilldowns && window.comparePatternDrilldowns.length > 0) {
      window.comparePatternDrilldowns.forEach(dd => {
        const detail = document.createElement('div');
        detail.className = 'drilldown-details';
        detail.style.cssText = 'margin:12px 18px;padding:12px 16px;border:1px solid var(--border);border-radius:8px;background:var(--surface2)';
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
        drilldownsEl.appendChild(detail);
      });
    }

    function setTheme(name) {
      document.documentElement.setAttribute('data-theme', name);
      try { localStorage.setItem('bvtheme', name); } catch (e) {}
      document.querySelectorAll('.theme-btn').forEach(function(b) {
        b.classList.toggle('active', b.getAttribute('data-t') === name);
      });
      renderAllCharts();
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
      summaryChart.resize();
      topTablesChart.resize();
      patternChangesChart.resize();
      opsMixChart.resize();
      alertChart.resize();
      ddlChart.resize();
      txnChart.resize();
      hotChart.resize();
      eventMixChart.resize();
    });
  </script>
</body>
</html>`
