/* jh-reskin-skip
 * jh-top-chart.js - a chart at the top of the table pages that opened with only tables.
 *
 * Khalid, 2026-12-13: "Keep working on both" (the table pages with no chart at the top, and the slow fundamentals
 * panel). His standing ask, 2026-12-12: "Always think if the best visuals to interpret the engine data and make sure
 * it goes at least back to 1996 and add year change".
 *
 * Each listed page gets one or two small charts drawn from the very documents its engine writes (the page's own
 * tables read the same files, so the browser already holds most of them). Where the engine keeps history the chart
 * shows all of it, with the change from a year earlier under it; the S&P 500 page reaches back to 1950. The long
 * view since 1996 (jh-long-history.js) still sits at the foot of these pages. Leaders and the S&P 500 come first.
 *
 * Loaded on every page by the hook in jh-engine-pages.js; it draws only on the pages in PAGES. A page can opt out
 * with data-jh-no-top-chart on <body>.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else if (root) { root.JHTopChart = api; api.boot(root); }
})(typeof window !== 'undefined' ? window : this, function () {
  'use strict';
  var VERSION = '1.0.2';
  var S3 = 'https://justhodl-dashboard-live.s3.amazonaws.com/';
  var C = { ink: '#d1d4dc', dim: '#787b86', line: '#2a2e39', up: '#089981', down: '#f23645', blue: '#2962ff', amber: '#f5a524', teal: '#22ab94', violet: '#9c6ade' };

  function num(v) { return typeof v === 'number' && isFinite(v) ? v : null; }
  function fmt(v, dp) { if (v == null) return 'n/a'; var a = Math.abs(v); dp = dp == null ? (a >= 100 ? 0 : a >= 10 ? 1 : 2) : dp; return v.toLocaleString('en-US', { minimumFractionDigits: dp, maximumFractionDigits: dp }); }
  function sgn(v, dp) { return v == null ? 'n/a' : (v > 0 ? '+' : '') + fmt(v, dp); }
  function money(v) { if (v == null) return 'n/a'; var a = Math.abs(v); return '$' + (a >= 1e9 ? fmt(v / 1e9, 1) + 'B' : a >= 1e6 ? fmt(v / 1e6, 1) + 'M' : a >= 1e3 ? fmt(v / 1e3, 0) + 'K' : fmt(v, 0)); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }

  /* change from 12 rows earlier, in percent (levels) or in units (spreads, rates) */
  function yearChange(points, lag, diff) {
    var out = [];
    for (var i = lag; i < points.length; i++) {
      var a = points[i - lag][1], b = points[i][1];
      if (a == null || b == null) continue;
      if (diff) out.push([points[i][0], b - a]); else if (a > 0) out.push([points[i][0], (b / a - 1) * 100]);
    }
    return out;
  }
  function monthEnds(dates, vals) {
    var by = {}, order = [];
    for (var i = 0; i < dates.length; i++) {
      var m = String(dates[i]).slice(0, 7), v = num(vals[i]);
      if (v == null) continue;
      if (!by[m]) { by[m] = { last: v, sum: 0, n: 0 }; order.push(m); }
      by[m].last = v; by[m].sum += v; by[m].n++;
    }
    return order.map(function (m) { return { m: m, last: by[m].last, avg: by[m].sum / by[m].n }; });
  }
  function weekOf(day) {
    var t = Date.parse(String(day).slice(0, 10) + 'T00:00:00Z');
    if (!isFinite(t)) return null;
    var d = new Date(t), back = (d.getUTCDay() + 6) % 7;
    return new Date(t - back * 864e5).toISOString().slice(0, 10);
  }
  function countBy(rows, keyFn) {
    var m = {};
    rows.forEach(function (r) { var k = keyFn(r); if (k) m[k] = (m[k] || 0) + 1; });
    return m;
  }

  /* ---- what each page shows ------------------------------------------------------------------------------------ */
  var B = {};

  B.sp500 = function (d) {
    var out = [], h = d['data/return-outlook/history.json'], s = d['data/sp500.json'];
    var spx = h && Array.isArray(h.spx) ? h.spx.filter(function (r) { return num(r[1]) != null; }) : [];
    if (spx.length > 24) {
      var yc = yearChange(spx, 12, false), last = spx[spx.length - 1], lastYc = yc.length ? yc[yc.length - 1][1] : null;
      var ups = 0, yrs = 0;
      for (var i = 12; i < spx.length; i += 12) { yrs++; if (spx[i][1] > spx[i - 12][1]) ups++; }
      out.push({ type: 'line', title: 'S&P 500 since ' + spx[0][0].slice(0, 4), log: true,
        read: 'The S&P 500 is at ' + fmt(last[1], 0) + ', ' + sgn(lastYc, 1) + '% from a year earlier. It was higher than a year before in ' + ups + ' of ' + yrs + ' years since ' + spx[0][0].slice(0, 4) + '.',
        series: [{ name: 'S&P 500', color: C.blue, points: spx }], yc: yc, ycUnit: '%',
        note: 'Month-end levels. Bars: change from a year earlier.' });
    }
    if (s && s.sectors) {
      var rows = Object.keys(s.sectors).map(function (k) { var x = s.sectors[k] || {}; return [k, num(x.weight_pct), null, 'Forward P/E ' + fmt(num(x.pe_fwd), 1) + ', sales ' + sgn(num(x.revenue_yoy_pct), 1) + '% over a year']; })
        .filter(function (r) { return r[1] != null; }).sort(function (a, b) { return b[1] - a[1]; });
      if (rows.length) out.push({ type: 'hbars', title: 'Weight of each sector in the S&P 500', unit: '%', dp: 1, rows: rows, color: C.blue,
        read: rows[0][0] + ' is the largest sector at ' + fmt(rows[0][1], 1) + '% of the index.' });
    }
    return out;
  };

  B.analyst = function (d) {
    var a = d['data/analyst-actions.json'], out = [];
    if (!a) return out;
    var up = countBy(a.upgrades || [], function (r) { return String(r.date || '').slice(0, 10); }),
      dn = countBy(a.downgrades || [], function (r) { return String(r.date || '').slice(0, 10); }),
      ptu = countBy(a.pt_raises || [], function (r) { return String(r.date || '').slice(0, 10); }),
      ptd = countBy(a.pt_cuts || [], function (r) { return String(r.date || '').slice(0, 10); });
    var days = Object.keys(Object.assign({}, up, dn, ptu, ptd)).filter(Boolean).sort();
    if (days.length) {
      var c = a.counts || {};
      out.push({ type: 'bars', title: 'Rating changes and price targets by day', mirror: true, cats: days.map(function (x) { return x.slice(5); }),
        series: [{ name: 'Upgrades', color: C.up, values: days.map(function (x) { return up[x] || 0; }) },
          { name: 'Target raises', color: C.teal, values: days.map(function (x) { return ptu[x] || 0; }) },
          { name: 'Downgrades', color: C.down, values: days.map(function (x) { return dn[x] || 0; }), neg: true },
          { name: 'Target cuts', color: C.amber, values: days.map(function (x) { return ptd[x] || 0; }), neg: true }],
        read: 'Over the week: ' + (c.upgrades || 0) + ' upgrades against ' + (c.downgrades || 0) + ' downgrades, and ' + (c.pt_raises || 0) + ' target raises against ' + (c.pt_cuts || 0) + ' cuts.' });
    }
    var bull = (a.most_bullish || []).slice(0, 6).map(function (r) { return [r.ticker, num(r.net_score), C.up, r.n_up + ' up, ' + r.n_down + ' down, ' + (r.n_pt_raise || 0) + ' target raises']; }),
      bear = (a.most_bearish || []).slice(0, 6).map(function (r) { return [r.ticker, num(r.net_score), C.down, r.n_up + ' up, ' + r.n_down + ' down, ' + (r.n_pt_cut || 0) + ' target cuts']; });
    var rows = bull.concat(bear.reverse()).filter(function (r) { return r[1] != null; });
    if (rows.length) out.push({ type: 'hbars', title: 'Most bullish and most bearish analyst moves', rows: rows, signed: true,
      read: bull.length ? bull[0][0] + ' drew the most bullish analyst moves this week.' : '' });
    return out;
  };

  B.activist = function (d) {
    var a = d['data/activist-filings.json'], out = [];
    var rows = a && Array.isArray(a.entry_occurrences) ? a.entry_occurrences : [];
    if (!rows.length) return out;
    var kind = function (r) { var f = String(r.canonical_form || ''); return f.indexOf('13D') >= 0 ? 'act' : f.indexOf('13G') >= 0 ? 'pas' : null; };
    var byDay = {}, forms = countBy(rows, function (r) { return r.canonical_form; });
    rows.forEach(function (r) {
      var day = String(r.filing_accepted_at || r.feed_updated_at || '').slice(0, 10), k = kind(r);
      if (!day || !k) return; byDay[day] = byDay[day] || { act: 0, pas: 0 }; byDay[day][k]++;
    });
    var days = Object.keys(byDay).sort();
    if (days.length) out.push({ type: 'bars', title: 'Ownership filings by day', stacked: true, cats: days.map(function (x) { return x.slice(5); }),
      series: [{ name: '13D (may seek change)', color: C.amber, values: days.map(function (x) { return byDay[x].act; }) },
        { name: '13G (passive holder)', color: C.blue, values: days.map(function (x) { return byDay[x].pas; }) }],
      read: rows.length + ' filings seen; ' + ((forms['13D'] || 0) + (forms['13D/A'] || 0)) + ' are 13D, filed by holders of over 5% who may push for change.' });
    var fr = Object.keys(forms).map(function (k) { return [k, forms[k], k.indexOf('13D') >= 0 ? C.amber : C.blue]; }).sort(function (a, b) { return b[1] - a[1]; });
    if (fr.length) out.push({ type: 'hbars', title: 'Filings by form', rows: fr, unit: '', dp: 0,
      read: 'An /A form amends an earlier filing, usually a change in the stake.' });
    return out;
  };

  B.earnings = function (d) {
    var e = d['data/earnings.json'], out = [];
    var st = e && e.stats; if (!st || !st.by_bucket) return out;
    var names = { large: 'Large companies', mid: 'Mid-size', small: 'Small', micro: 'Micro' };
    var rows = ['large', 'mid', 'small', 'micro'].filter(function (k) { return st.by_bucket[k]; }).map(function (k) {
      var b = st.by_bucket[k]; return [names[k], num(b.beat_rate_pct), num(b.beat_rate_pct) >= 50 ? C.up : C.down, b.n + ' companies reported'];
    });
    if (rows.length) out.push({ type: 'hbars', title: 'Share of companies that beat profit estimates, by size', unit: '%', rows: rows, ref: 50, max: 100,
      read: 'Of ' + st.n_reporters + ' companies that reported, ' + fmt(num(st.beat_rate_pct), 1) + '% beat estimates; large companies beat far more often (' + fmt(rows[0][1], 1) + '%).' });
    var lg = (e.beat_league || []).filter(function (r) { return num(r.eps_surprise_pct) != null; }).slice(0, 10)
      .map(function (r) { return [r.t, Math.min(num(r.eps_surprise_pct), 500), C.up, 'Profit ' + sgn(num(r.eps_surprise_pct), 1) + '% vs estimate, sales ' + sgn(num(r.rev_surprise_pct), 1) + '%, reported ' + r.date]; });
    if (lg.length) out.push({ type: 'hbars', title: 'Largest profit beats', unit: '%', rows: lg, read: 'Bars cap at 500% so small estimates do not swamp the chart.' });
    return out;
  };

  B.insider = function (d) {
    var x = d['data/insider-clusters.json'], out = [];
    var cl = x && Array.isArray(x.clusters) ? x.clusters : [];
    if (!cl.length) return out;
    var top = cl.filter(function (r) { return num(r.total_value) != null; }).sort(function (a, b) { return b.total_value - a.total_value; }).slice(0, 10)
      .map(function (r) { return [r.ticker, r.total_value / 1e6, r.has_ceo ? C.amber : C.up, r.n_insiders + ' insiders' + (r.has_ceo ? ' incl. the CEO' : '') + ', ' + money(r.total_value) + ', ' + r.first_buy + ' to ' + r.last_buy]; });
    var wk = {};
    cl.forEach(function (r) { (r.transactions || []).forEach(function (t) { var w = weekOf(t.txn_date); if (w && num(t.value) != null) wk[w] = (wk[w] || 0) + t.value; }); });
    var today = new Date().toISOString().slice(0, 10);
    var weeks = Object.keys(wk).filter(function (w) { return w <= today; }).sort().slice(-16);
    if (weeks.length) {
      var lastW = wk[weeks[weeks.length - 1]];
      out.push({ type: 'bars', title: 'Insider buying in clusters, by week', cats: weeks.map(function (w) { return w.slice(5); }), unit: '$M',
        series: [{ name: 'Bought', color: C.up, values: weeks.map(function (w) { return wk[w] / 1e6; }) }],
        read: cl.length + ' clusters where several insiders bought; ' + money(lastW) + ' bought in the week of ' + weeks[weeks.length - 1] + '.' });
    }
    if (top.length) out.push({ type: 'hbars', title: 'Largest clusters by dollars bought', unit: '$M', rows: top,
      read: top[0][0] + ' leads with ' + money(top[0][1] * 1e6) + '. Amber bars include the CEO.' });
    return out;
  };

  B.supply = function (d) {
    var g = d['data/supply-chain-graph.json'], out = [];
    var nodes = g && Array.isArray(g.nodes) ? g.nodes : [];
    if (!nodes.length) return out;
    var by = {};
    nodes.forEach(function (n) { var p = num(n.perf_30d); if (p == null || !n.theme) return; var b = by[n.theme] = by[n.theme] || { s: 0, n: 0, s5: 0, n5: 0 }; b.s += p; b.n++; if (num(n.perf_5d) != null) { b.s5 += n.perf_5d; b.n5++; } });
    var rows = Object.keys(by).map(function (k) { var b = by[k], v = b.s / b.n; return [k, v, v >= 0 ? C.up : C.down, b.n + ' companies; last 5 days ' + sgn(b.n5 ? b.s5 / b.n5 : null, 1) + '%']; })
      .sort(function (a, b) { return b[1] - a[1]; });
    if (rows.length) out.push({ type: 'hbars', title: 'Average move over 30 days, by supply chain', unit: '%', rows: rows, signed: true,
      read: rows[0][0] + ' is the strongest chain (' + sgn(rows[0][1], 1) + '%), ' + rows[rows.length - 1][0] + ' the weakest (' + sgn(rows[rows.length - 1][1], 1) + '%).' });
    return out;
  };

  function tenorLabel(m) { return m < 12 ? m + 'M' : (m / 12) + 'Y'; }
  B.curve = function (d) {
    var y = d['data/yield-curve.json'], out = [];
    var cv = y && y.curves; if (!cv || !cv.nominal) return out;
    var nom = (cv.nominal.points || []).filter(function (p) { return num(p.value) != null; }).sort(function (a, b) { return a.tenor_months - b.tenor_months; });
    var real = cv.real ? (cv.real.points || []).filter(function (p) { return num(p.value) != null; }) : [];
    if (nom.length < 3) return out;
    var ten = nom.map(function (p) { return p.tenor_months; });
    real.forEach(function (p) { if (ten.indexOf(p.tenor_months) < 0) ten.push(p.tenor_months); });
    ten.sort(function (a, b) { return a - b; });
    var at = function (pts, m) { for (var i = 0; i < pts.length; i++) if (pts[i].tenor_months === m) return pts[i].value; return null; };
    var v2 = at(nom, 24), v10 = at(nom, 120), v3m = at(nom, 3);
    out.push({ type: 'line', title: 'Treasury yield curve on ' + (cv.nominal.observation_date || ''), cats: true, unit: '%',
      series: [{ name: 'Treasury yield', color: C.blue, points: ten.map(function (m) { return [tenorLabel(m), at(nom, m)]; }) },
        { name: 'Real yield (TIPS)', color: C.amber, points: ten.map(function (m) { return [tenorLabel(m), at(real, m)]; }) }],
      read: '10-year ' + fmt(v10, 2) + '%, 2-year ' + fmt(v2, 2) + '%, 3-month ' + fmt(v3m, 2) + '%. 10-year minus 2-year: ' + sgn(v10 != null && v2 != null ? (v10 - v2) * 100 : null, 0) + ' bp; minus 3-month: ' + sgn(v10 != null && v3m != null ? (v10 - v3m) * 100 : null, 0) + ' bp.' });
    return out;
  };

  B.options = function (d) {
    var x = d['data/dix-history.json'], out = [];
    if (!x || !Array.isArray(x.dates) || x.dates.length < 60) return out;
    var dix = monthEnds(x.dates, x.dix_pct), px = monthEnds(x.dates, x.price), gex = monthEnds(x.dates, x.gex_billions);
    var all = dix.map(function (r) { return r.avg; }), mean = all.reduce(function (s, v) { return s + v; }, 0) / all.length;
    var last = dix[dix.length - 1];
    out.push({ type: 'line', title: 'Dark-pool buying (DIX) and the S&P 500 since ' + x.dates[0].slice(0, 4), ref: mean,
      series: [{ name: 'DIX, month average', color: C.amber, points: dix.map(function (r) { return [r.m, r.avg]; }) },
        { name: 'S&P 500', color: C.blue, axis: 'r', log: true, points: px.map(function (r) { return [r.m, r.last]; }) }],
      read: 'DIX averaged ' + fmt(last.avg, 1) + '% in ' + last.m + ', against ' + fmt(mean, 1) + '% since ' + x.dates[0].slice(0, 4) + '. Higher readings mean more buying in dark pools.',
      note: 'Dashed line: the average since ' + x.dates[0].slice(0, 4) + '. Right scale: S&P 500.' });
    var g = gex.slice(-60), gl = g[g.length - 1];
    out.push({ type: 'bars', title: 'Dealer gamma (GEX), month average, last 5 years', unit: '$B', cats: g.map(function (r) { return r.m.slice(2); }), sparse: 6,
      series: [{ name: 'GEX', values: g.map(function (r) { return r.avg; }), signColor: true }],
      read: 'GEX averaged ' + fmt(gl.avg, 1) + ' billion in ' + gl.m + '. Positive gamma tends to calm moves; negative gamma tends to stretch them.' });
    return out;
  };

  B.bonds = function (d) {
    var b = d['data/bond-warroom.json'], out = [];
    var p = b && b.panels; if (!p) return out;
    var seen = {}, rows = [];
    ['us_rates', 'europe', 'japan', 'world'].forEach(function (k) {
      (p[k] || []).forEach(function (r) {
        var l = String(r.label || '');
        if (r.unit !== 'bp' || !/10Y/.test(l) || / - |real|TIPS|breakeven/i.test(l) || seen[l] || num(r.d20) == null) return;
        seen[l] = 1; rows.push([l, r.d20, r.d20 >= 0 ? C.amber : C.blue, 'Now ' + fmt(num(r.last), 2) + '%, ' + sgn(num(r.d5), 1) + ' bp over 5 days']);
      });
    });
    if (rows.length) {
      var us = rows[0];
      out.push({ type: 'hbars', title: '10-year yields: change over 20 trading days', unit: 'bp', rows: rows, signed: true,
        read: 'US 10-year ' + sgn(us[1], 1) + ' bp over 20 days. Blue: yields fell (bond prices rose); amber: yields rose.' });
    }
    var cr = (p.credit || []).filter(function (r) { return r.unit === 'bp' && num(r.d20) != null; })
      .map(function (r) { return [r.label, r.d20, r.d20 > 0 ? C.down : C.up, 'Now ' + fmt(num(r.last), 0) + ' bp']; });
    if (cr.length) out.push({ type: 'hbars', title: 'Credit spreads: change over 20 trading days', unit: 'bp', rows: cr, signed: true,
      read: 'Red: spreads widened (more stress); green: they narrowed.' });
    return out;
  };

  B.credit = function (d) {
    var h = d['data/credit-before-equity-history.json'], c = d['data/credit-before-equity.json'], out = [];
    if (h && Array.isArray(h.dates) && h.books) {
      var names = { ig: 'US investment grade', hy: 'US high yield', em: 'Emerging markets' }, colors = { ig: C.blue, hy: C.down, em: C.amber };
      var ser = ['hy', 'ig', 'em'].filter(function (k) { return Array.isArray(h.books[k]); }).map(function (k) {
        return { name: names[k], color: colors[k], points: h.dates.map(function (dt, i) { return [dt.slice(0, 7), num(h.books[k][i])]; }) };
      });
      if (ser.length) {
        var hy = ser[0].points, yc = yearChange(hy, 12, true), last = hy[hy.length - 1];
        out.push({ type: 'line', title: 'Middle company spread over Treasuries since ' + h.dates[0].slice(0, 4), unit: 'bp', series: ser, yc: yc, ycUnit: 'bp',
          read: 'High yield middle spread ' + fmt(last[1], 0) + ' bp in ' + last[0] + ', ' + sgn(yc.length ? yc[yc.length - 1][1] : null, 0) + ' bp from a year earlier.',
          note: 'Month-ends, from the bonds funds hold. Bars: high yield change from a year earlier.' });
      }
    }
    var ind = c && c.industries && Array.isArray(c.industries.all) ? c.industries.all : [];
    var rows = ind.filter(function (r) { return num(r.stress) != null; }).sort(function (a, b) { return b.stress - a.stress; })
      .map(function (r) { return [r.industry, r.stress, r.stress >= 50 ? C.down : r.stress >= 35 ? C.amber : C.up, 'Spread ' + fmt(num(r.spread_bp), 0) + ' bp, ' + (r.n_distressed || 0) + ' distressed of ' + r.n]; });
    if (rows.length) out.push({ type: 'hbars', title: 'Credit stress by industry (0 to 100)', rows: rows, max: 100, dp: 1,
      read: rows[0][0] + ' shows the most credit stress (' + fmt(rows[0][1], 1) + ').' });
    return out;
  };

  B.f13 = function (d) {
    var b = d['data/13f-book.json'], out = [];
    var s = b && b.book && b.book.sectors && b.book.sectors.cohort && b.book.sectors.cohort.sectors;
    if (!Array.isArray(s)) return out;
    var rows = s.filter(function (r) { return num(r.share_delta_pp) != null && !/unclassified/i.test(r.name); })
      .sort(function (a, b) { return b.share_delta_pp - a.share_delta_pp; })
      .map(function (r) { return [r.name, r.share_delta_pp, r.share_delta_pp >= 0 ? C.up : C.down, 'Now ' + fmt(num(r.share_pct), 1) + '% of the book, value ' + sgn(num(r.value_change_pct), 1) + '%']; });
    if (rows.length) out.push({ type: 'hbars', title: 'Where the tracked managers moved money last quarter', unit: 'pts', rows: rows, signed: true,
      read: 'Change in each sector\'s share of the managers\' books from the prior 13F period. ' + rows[0][0] + ' gained the most (' + sgn(rows[0][1], 2) + ' points).' });
    return out;
  };

  B.alerts = function (d) {
    var a = d['data/alert-sentinel.json'], out = [];
    var s = a && a.snapshot; if (!s) return out;
    var L = [['breakouts', 'Breakouts'], ['insider_decline', 'Insider buying after a fall'], ['value_pump', 'Cheap stocks with momentum'], ['papers', 'New research papers'],
      ['canary_reds', 'Warning signs on'], ['boom_signals', 'Boom signals'], ['sov_hot', 'Hot government bond markets'], ['hp_serious', 'Serious hot-potato flags'],
      ['ma_reclaim_200', 'Back above 200-day average'], ['ma_break_200', 'Fell below 200-day average'], ['fails_spikes', 'Delivery fail spikes'], ['stale_feeds', 'Feeds out of date']];
    var rows = L.map(function (p) { var v = s[p[0]]; v = Array.isArray(v) ? v.length : num(v); return v == null ? null : [p[1], v, p[0] === 'stale_feeds' || p[0] === 'canary_reds' || p[0] === 'ma_break_200' ? C.down : C.blue]; })
      .filter(Boolean);
    if (rows.length) out.push({ type: 'hbars', title: 'What the alert watch sees today', rows: rows, dp: 0,
      read: (a.n_changes || 0) + ' new changes since the last run.' });
    return out;
  };

  var PAGES = {
    'sp500.html': { docs: ['data/return-outlook/history.json', 'data/sp500.json'], build: B.sp500 },
    'analyst-actions.html': { docs: ['data/analyst-actions.json'], build: B.analyst },
    'activist-filings.html': { docs: ['data/activist-filings.json'], build: B.activist },
    'earnings.html': { docs: ['data/earnings.json'], build: B.earnings },
    'insider-clusters.html': { docs: ['data/insider-clusters.json'], build: B.insider },
    'supply-chain.html': { docs: ['data/supply-chain-graph.json'], build: B.supply },
    'yield-curve.html': { docs: ['data/yield-curve.json'], build: B.curve },
    'options.html': { docs: ['data/dix-history.json'], build: B.options },
    'bonds.html': { docs: ['data/bond-warroom.json'], build: B.bonds },
    'credit-before-equity.html': { docs: ['data/credit-before-equity-history.json', 'data/credit-before-equity.json'], build: B.credit },
    '13f.html': { docs: ['data/13f-book.json'], build: B.f13 },
    'alerts.html': { docs: ['data/alert-sentinel.json'], build: B.alerts }
  };

  /* ---- drawing ------------------------------------------------------------------------------------------------- */
  function scale(lo, hi, a, b, log) {
    if (log) { lo = Math.log(lo); hi = Math.log(hi); }
    var k = hi === lo ? 0 : (b - a) / (hi - lo);
    return function (v) { if (log) v = Math.log(v); return b - (v - lo) * k; };
  }
  function ticks(lo, hi, n) {
    var span = hi - lo || 1, step = Math.pow(10, Math.floor(Math.log10(span / n))), err = span / n / step;
    step *= err >= 7.5 ? 10 : err >= 3.5 ? 5 : err >= 1.5 ? 2 : 1;
    var out = []; for (var v = Math.ceil(lo / step) * step; v <= hi + 1e-9; v += step) out.push(+v.toFixed(10));
    return out;
  }
  function logTicks(lo, hi) {
    var out = [], m = [1, 2, 5];
    for (var e = Math.floor(Math.log10(lo)); e <= Math.ceil(Math.log10(hi)); e++) m.forEach(function (k) { var v = k * Math.pow(10, e); if (v >= lo && v <= hi) out.push(v); });
    return out.length >= 2 ? out : [lo, hi];
  }
  function extent(vals) { var lo = Infinity, hi = -Infinity; vals.forEach(function (v) { if (v != null) { if (v < lo) lo = v; if (v > hi) hi = v; } }); return [lo, hi]; }
  function legend(series) {
    return '<div class="jtc-leg">' + series.filter(function (s) { return s.name; }).map(function (s) { return '<span><i style="background:' + (s.color || C.blue) + '"></i>' + esc(s.name) + '</span>'; }).join('') + '</div>';
  }

  function svgLine(sp, W) {
    var H = sp.yc && sp.yc.length ? 250 : 200, top = 8, mainH = sp.yc && sp.yc.length ? 150 : 170, L = 44, R = sp.series.some(function (s) { return s.axis === 'r'; }) ? 52 : 12;
    var labels = sp.series[0].points.map(function (p) { return p[0]; }), n = labels.length;
    var x = function (i) { return L + (n <= 1 ? 0 : i * (W - L - R) / (n - 1)); };
    var idx = {}; labels.forEach(function (l, i) { idx[l] = i; });
    var out = '<svg viewBox="0 0 ' + W + ' ' + H + '" width="100%" height="' + H + '" role="img" aria-label="' + esc(sp.title) + '">';
    var axes = { l: sp.series.filter(function (s) { return s.axis !== 'r'; }), r: sp.series.filter(function (s) { return s.axis === 'r'; }) };
    var sc = {};
    ['l', 'r'].forEach(function (side) {
      if (!axes[side].length) return;
      var vals = []; axes[side].forEach(function (s) { s.points.forEach(function (p) { vals.push(p[1]); }); });
      if (side === 'l' && sp.ref != null) vals.push(sp.ref);
      var e = extent(vals), log = side === 'l' ? !!sp.log : !!axes[side][0].log;
      if (log && e[0] <= 0) log = false;
      var pad = log ? 0 : (e[1] - e[0]) * 0.06 || 1; e = [e[0] - (log ? 0 : pad), e[1] + pad];
      var f = scale(e[0], e[1], top, top + mainH, log), tk = log ? logTicks(e[0], e[1]) : ticks(e[0], e[1], 4);
      sc[side] = f;
      tk.forEach(function (t) {
        var yy = f(t).toFixed(1);
        if (side === 'l') out += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + yy + '" y2="' + yy + '" stroke="' + C.line + '"/>';
        out += '<text class="jtc-ax" x="' + (side === 'l' ? L - 4 : W - R + 4) + '" y="' + yy + '" dy="3" text-anchor="' + (side === 'l' ? 'end' : 'start') + '">' + fmt(t, Math.abs(t) < 10 && !log ? 1 : 0) + '</text>';
      });
    });
    if (sp.ref != null && sc.l) { var ry = sc.l(sp.ref).toFixed(1); out += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + ry + '" y2="' + ry + '" stroke="' + C.dim + '" stroke-dasharray="4 3"/>'; }
    sp.series.forEach(function (s) {
      var f = sc[s.axis === 'r' ? 'r' : 'l'], d = '', pen = false, lastPt = null;
      s.points.forEach(function (p) {
        var i = idx[p[0]]; if (i == null || p[1] == null || (sp.log && s.axis !== 'r' && p[1] <= 0)) { pen = false; return; }
        d += (pen ? 'L' : 'M') + x(i).toFixed(1) + ' ' + f(p[1]).toFixed(1); pen = true; lastPt = [x(i), f(p[1]), p[1]];
      });
      out += '<path d="' + d + '" fill="none" stroke="' + s.color + '" stroke-width="' + (sp.cats ? 2 : 1.4) + '"/>';
      if (sp.cats) s.points.forEach(function (p) { var i = idx[p[0]]; if (i != null && p[1] != null) out += '<circle cx="' + x(i).toFixed(1) + '" cy="' + f(p[1]).toFixed(1) + '" r="3" fill="' + s.color + '"><title>' + esc(s.name + ' ' + p[0] + ': ' + fmt(p[1], 2) + (sp.unit || '')) + '</title></circle>'; });
      if (lastPt && !sp.cats) out += '<circle cx="' + lastPt[0].toFixed(1) + '" cy="' + lastPt[1].toFixed(1) + '" r="2.5" fill="' + s.color + '"/>';
    });
    /* x labels: categories, or one per few years */
    var step = sp.cats ? 1 : Math.max(1, Math.ceil(n / Math.max(4, Math.floor((W - L - R) / 70))));
    var lastLab = -99;
    labels.forEach(function (l, i) {
      var isYear = !sp.cats && /-01$/.test(l);
      if (sp.cats || (isYear && i - lastLab >= step)) {
        out += '<text class="jtc-ax" x="' + x(i).toFixed(1) + '" y="' + (top + mainH + 13) + '" text-anchor="middle">' + esc(sp.cats ? l : l.slice(0, 4)) + '</text>'; lastLab = i;
      }
    });
    /* year change bars under the line */
    if (sp.yc && sp.yc.length) {
      var y0 = top + mainH + 22, yh = H - y0 - 4, e2 = extent(sp.yc.map(function (p) { return p[1]; })), m = Math.max(Math.abs(e2[0]), Math.abs(e2[1])) || 1;
      var mid = y0 + yh / 2, bw = Math.max(1, (W - L - R) / n - 0.4);
      out += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + mid + '" y2="' + mid + '" stroke="' + C.line + '"/>';
      out += '<text class="jtc-ax" x="' + (L - 4) + '" y="' + (y0 + 6) + '" text-anchor="end">' + sgn(m, 0) + (sp.ycUnit || '') + '</text><text class="jtc-ax" x="' + (L - 4) + '" y="' + (y0 + yh) + '" text-anchor="end">' + sgn(-m, 0) + (sp.ycUnit || '') + '</text>';
      sp.yc.forEach(function (p) {
        var i = idx[p[0]]; if (i == null) return;
        var hh = Math.abs(p[1]) / m * (yh / 2), up = p[1] >= 0;
        var good = sp.ycUnit === 'bp' ? !up : up;
        out += '<rect x="' + (x(i) - bw / 2).toFixed(1) + '" y="' + (up ? mid - hh : mid).toFixed(1) + '" width="' + bw.toFixed(2) + '" height="' + Math.max(0.5, hh).toFixed(1) + '" fill="' + (good ? C.up : C.down) + '" opacity=".75"><title>' + esc(p[0] + ': ' + sgn(p[1], 1) + (sp.ycUnit || '') + ' from a year earlier') + '</title></rect>';
      });
    }
    /* hover targets every month: value tooltips */
    if (!sp.cats) {
      var hw = (W - L - R) / Math.max(1, n - 1);
      for (var i = 0; i < n; i += Math.max(1, Math.floor(n / 240))) {
        var tip = labels[i] + ': ' + sp.series.map(function (s) { var v = null; for (var k = 0; k < s.points.length; k++) if (s.points[k][0] === labels[i]) { v = s.points[k][1]; break; } return s.name + ' ' + fmt(v); }).join(', ');
        out += '<rect x="' + (x(i) - hw / 2).toFixed(1) + '" y="' + top + '" width="' + Math.max(hw, 2).toFixed(1) + '" height="' + mainH + '" fill="transparent"><title>' + esc(tip) + '</title></rect>';
      }
    }
    return out + '</svg>';
  }

  function svgBars(sp, W) {
    var H = 190, top = 8, L = 44, R = 10, bot = 18, n = sp.cats.length, plotH = H - top - bot;
    var pos = sp.cats.map(function (_, i) { var s = 0; sp.series.forEach(function (se) { if (!se.neg && (se.values[i] || 0) > 0) s = sp.stacked || sp.mirror ? s + se.values[i] : Math.max(s, se.values[i]); }); return s; });
    var neg = sp.cats.map(function (_, i) { var s = 0; sp.series.forEach(function (se) { var v = se.neg ? -(se.values[i] || 0) : Math.min(0, se.values[i] || 0); if (v < 0) s = sp.stacked || sp.mirror ? s + v : Math.min(s, v); }); return s; });
    var hi = Math.max.apply(null, pos.concat([0])), lo = Math.min.apply(null, neg.concat([0]));
    if (hi === lo) hi = lo + 1;
    var f = scale(lo, hi, top, top + plotH, false), tk = ticks(lo, hi, 4), slot = (W - L - R) / n;
    var grouped = !sp.stacked && !sp.mirror && sp.series.length > 1, bw = Math.max(1, slot * 0.72 / (grouped ? sp.series.length : 1));
    var out = '<svg viewBox="0 0 ' + W + ' ' + H + '" width="100%" height="' + H + '" role="img" aria-label="' + esc(sp.title) + '">';
    tk.forEach(function (t) { var yy = f(t).toFixed(1); out += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + yy + '" y2="' + yy + '" stroke="' + (t === 0 ? C.dim : C.line) + '"/><text class="jtc-ax" x="' + (L - 4) + '" y="' + yy + '" dy="3" text-anchor="end">' + fmt(Math.abs(t), Math.abs(t) < 10 ? 1 : 0) + '</text>'; });
    for (var i = 0; i < n; i++) {
      var cx = L + slot * (i + 0.5), upAcc = 0, dnAcc = 0;
      sp.series.forEach(function (se, j) {
        var v = se.values[i]; if (v == null || v === 0) return;
        var val = se.neg ? -v : v, base = val >= 0 ? upAcc : dnAcc;
        var y1 = f(base + val), y0 = f(base);
        if (sp.stacked || sp.mirror) { if (val >= 0) upAcc += val; else dnAcc += val; }
        var bx = grouped ? cx - slot * 0.36 + j * bw : cx - bw / 2;
        var col = se.signColor ? (v >= 0 ? C.up : C.down) : se.color;
        out += '<rect x="' + bx.toFixed(1) + '" y="' + Math.min(y0, y1).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.max(0.5, Math.abs(y1 - y0)).toFixed(1) + '" fill="' + col + '"><title>' + esc(sp.cats[i] + ' ' + se.name + ': ' + fmt(v) + (sp.unit ? ' ' + sp.unit : '')) + '</title></rect>';
      });
      var every = sp.sparse || Math.max(1, Math.ceil(n / Math.floor((W - L - R) / 42)));
      if (i % every === 0 || i === n - 1 && n <= 12) out += '<text class="jtc-ax" x="' + cx.toFixed(1) + '" y="' + (H - 4) + '" text-anchor="middle">' + esc(sp.cats[i]) + '</text>';
    }
    return out + '</svg>';
  }

  function svgHbars(sp, W) {
    var rows = sp.rows.slice(0, 14), rh = 19, top = 4, lw = Math.min(190, Math.max(70, Math.max.apply(null, rows.map(function (r) { return String(r[0]).length; })) * 6.4)), R = 56;
    var H = top + rows.length * rh + 4, vals = rows.map(function (r) { return r[1]; });
    var hi = sp.max != null ? sp.max : Math.max.apply(null, vals.concat([0])), lo = Math.min.apply(null, vals.concat([0]));
    if (hi === lo) hi = lo + 1;
    var P = lo < 0 ? 46 : 0;                       /* room for the value labels of bars that run left */
    if (hi <= 0) R = 10;
    var X = function (v) { return lw + P + (v - lo) / (hi - lo) * (W - lw - P - R); }, x0 = X(0);
    var out = '<svg viewBox="0 0 ' + W + ' ' + H + '" width="100%" height="' + H + '" role="img" aria-label="' + esc(sp.title) + '">';
    if (lo < 0) out += '<line x1="' + x0 + '" x2="' + x0 + '" y1="' + top + '" y2="' + (H - 2) + '" stroke="' + C.dim + '"/>';
    if (sp.ref != null) { var rx = X(sp.ref); out += '<line x1="' + rx + '" x2="' + rx + '" y1="' + top + '" y2="' + (H - 2) + '" stroke="' + C.dim + '" stroke-dasharray="3 3"/>'; }
    rows.forEach(function (r, i) {
      var y = top + i * rh, v = r[1], a = X(Math.min(0, v)), b = X(Math.max(0, v)), col = r[2] || sp.color || (v >= 0 ? C.up : C.down);
      out += '<g><title>' + esc(r[0] + ': ' + (sp.signed ? sgn(v, sp.dp) : fmt(v, sp.dp)) + (sp.unit ? ' ' + sp.unit : '') + (r[3] ? '. ' + r[3] : '')) + '</title>'
        + '<text class="jtc-lab" x="' + (lw - 6) + '" y="' + (y + 13) + '" text-anchor="end">' + esc(String(r[0]).length > 30 ? String(r[0]).slice(0, 29) + '...' : r[0]) + '</text>'
        + '<rect x="' + a.toFixed(1) + '" y="' + (y + 3) + '" width="' + Math.max(1, b - a).toFixed(1) + '" height="' + (rh - 6) + '" rx="2" fill="' + col + '"/>'
        + '<text class="jtc-val" x="' + (v >= 0 ? b + 4 : a - 4).toFixed(1) + '" y="' + (y + 13) + '" text-anchor="' + (v >= 0 ? 'start' : 'end') + '">' + (sp.signed ? sgn(v, sp.dp) : fmt(v, sp.dp)) + (sp.unit === '%' ? '%' : '') + '</text></g>';
    });
    return out + '</svg>';
  }

  function svg(sp, W) {
    W = Math.max(320, Math.round(W || 560));
    if (sp.type === 'line') return svgLine(sp, W);
    if (sp.type === 'bars') return svgBars(sp, W);
    return svgHbars(sp, W);
  }

  var CSS = '.jtc{box-sizing:border-box;max-width:1180px;margin:14px auto 18px;padding:0 16px;color:' + C.ink + ';font:13px/1.45 system-ui,-apple-system,"Segoe UI",sans-serif;text-align:left}'
    + '.jtc *{box-sizing:border-box}.jtc-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(420px,1fr));gap:12px}@media(max-width:620px){.jtc-grid{grid-template-columns:1fr}}'
    + '.jtc-card{background:#131722;border:1px solid ' + C.line + ';border-radius:8px;padding:10px 12px 8px;min-width:0}.jtc-card h3{margin:0 0 2px;font-size:13.5px;font-weight:700;color:' + C.ink + ';letter-spacing:0;text-transform:none}'
    + '.jtc-read{margin:0 0 6px;font-size:12px;color:' + C.ink + '}.jtc-note{margin:2px 0 0;font-size:11px;color:' + C.dim + '}.jtc-ax{fill:' + C.dim + ';font:10px ui-monospace,Menlo,monospace}'
    + '.jtc-lab{fill:' + C.ink + ';font:11px system-ui,sans-serif}.jtc-val{fill:' + C.dim + ';font:10.5px ui-monospace,Menlo,monospace}.jtc-leg{display:flex;gap:12px;flex-wrap:wrap;font-size:11px;color:' + C.dim + ';margin:0 0 4px}'
    + '.jtc-leg i{display:inline-block;width:10px;height:3px;border-radius:2px;margin-right:5px;vertical-align:middle}.jtc-wait{color:' + C.dim + ';font-size:12px;padding:6px 0}';

  function card(sp, W) {
    var leg = sp.type === 'line' || (sp.type === 'bars' && sp.series.length > 1 && !sp.series[0].signColor) ? legend(sp.series) : '';
    return '<div class="jtc-card" data-jtc-type="' + sp.type + '"><h3>' + esc(sp.title) + '</h3>' + (sp.read ? '<p class="jtc-read">' + esc(sp.read) + '</p>' : '') + leg + svg(sp, W)
      + (sp.note ? '<p class="jtc-note">' + esc(sp.note) + '</p>' : '') + '</div>';
  }

  function pageName(win) {
    var p = String((win.location && win.location.pathname) || '').replace(/^\/+/, '');
    if (!p || /\/$/.test(p)) p += 'index.html';
    return p;
  }

  function place(doc, host) {
    var h1 = doc.querySelector('h1');
    var anchor = h1 && h1.closest ? (h1.closest('.hero,.top,header,.header,.page-head,.hdr') || h1) : null;
    if (anchor && anchor.parentNode && anchor.tagName !== 'BODY') anchor.parentNode.insertBefore(host, anchor.nextSibling);
    else if (doc.body) doc.body.insertBefore(host, doc.body.firstChild);
  }

  var cache = {};
  function load(win, key) {
    // the site's /data route first; the public bucket it mirrors if that route fails
    var get = function (url) { return win.fetch(url).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }); };
    if (!cache[key]) cache[key] = get('/' + key).catch(function () { return get(S3 + key); }).catch(function () { return null; });
    return cache[key];
  }

  function draw(win, host, specs) {
    var grid = host.querySelector('.jtc-grid'), w = grid ? grid.clientWidth : 0;
    var per = specs.length > 1 && w > 880 ? (w - 12) / 2 : w;
    grid.innerHTML = specs.map(function (sp) { return card(sp, per - 26); }).join('');
  }

  function boot(win) {
    if (!win || !win.document || win.__jhTopChart) return;
    win.__jhTopChart = 1;
    function go() {
      var doc = win.document, cfg = PAGES[pageName(win)];
      if (!cfg || doc.querySelector('.jtc') || (doc.body && doc.body.hasAttribute('data-jh-no-top-chart'))) return;
      if (!doc.getElementById('jtc-css')) { var st = doc.createElement('style'); st.id = 'jtc-css'; st.textContent = CSS; doc.head.appendChild(st); }
      var host = doc.createElement('section'); host.className = 'jtc'; host.setAttribute('data-jtc', VERSION);
      host.innerHTML = '<div class="jtc-grid"><div class="jtc-wait">Loading the chart...</div></div>';
      place(doc, host);
      var st = win.__jhTopChartState = { version: VERSION, page: pageName(win), status: 'loading', docs: {} };
      // a page that rebuilds its header after load can drop the section; put it back
      var tries = 0, keep = win.setInterval(function () { if (++tries > 20) win.clearInterval(keep); if (!doc.contains(host) && st.status !== 'empty') { place(doc, host); st.replaced = (st.replaced || 0) + 1; } }, 1500);
      Promise.all(cfg.docs.map(function (k) { return load(win, k); })).then(function (list) {
        var docs = {}; cfg.docs.forEach(function (k, i) { docs[k] = list[i]; st.docs[k] = list[i] ? 'read' : 'not read'; });
        var specs = [];
        try { specs = cfg.build(docs) || []; } catch (e) { specs = []; st.error = String(e && e.message || e).slice(0, 160); }
        if (!specs.length) { st.status = 'empty'; win.clearInterval(keep); host.parentNode && host.parentNode.removeChild(host); return; }
        try { draw(win, host, specs); st.status = 'drawn'; st.cards = specs.length; } catch (e) { st.status = 'draw failed'; st.error = String(e && e.message || e).slice(0, 160); }
        var rt; win.addEventListener('resize', function () { clearTimeout(rt); rt = setTimeout(function () { draw(win, host, specs); }, 200); });
      });
    }
    if (win.document.readyState === 'loading') win.document.addEventListener('DOMContentLoaded', function () { win.setTimeout(go, 200); });
    else win.setTimeout(go, 200);
  }

  return { VERSION: VERSION, PAGES: PAGES, BUILD: B, yearChange: yearChange, monthEnds: monthEnds, weekOf: weekOf, svg: svg, card: card, pageName: pageName, boot: boot };
});
