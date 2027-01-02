/* jh-pro-screens3.js 1.0.0: third round of pro-platform screens over JustHodl's own engines.
 *
 * Khalid, 2026-12-15: "Go add all Bloomberg features and all the important and cool features from the top charting
 * sites and financial systems used by large institutions and hedge funds to my system"
 *
 *   commodity-monitor.html  justhodl-commodity-monitor: every major commodity future on one board (returns heat,
 *                           52-week range, distance from the 1996 high, the year change and where it ranks, managed
 *                           money positioning, links to stocks and the dollar), a chart of any of them since 1996,
 *                           every calendar year since 1996 and each month's usual move (the commodity monitor screens
 *                           of the big terminals);
 *   econ-forecasts.html     justhodl-econ-forecasts: the IMF outlook for every economy to five years out and how it
 *                           moved since the last outlook, the Fed's projections and how they moved at each meeting,
 *                           and what professional forecasters expected against what happened since 1996 (the economic
 *                           forecast screens of the big terminals).
 *
 * Every list puts the S&P 500 (or the United States) first, then the largest markets.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHProScreens3 = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var COL = { good: '#5cc8a8', bad: '#e07a6a', line: '#e8e2d4', grid: '#2B2820', acc: '#F0B429', dim: '#8a836f', blue: '#8fb3e8', purple: '#b58fe0', orange: '#e09a5a' };
  var HEAT_SPAN = { '1d': 2, '1w': 5, '1m': 10, '3m': 18, '6m': 25, 'ytd': 30, '1y': 40, '3y': 60, '5y': 80, '10y': 120 };
  var PERIOD_LABEL = { '1d': '1 day', '1w': '1 week', '1m': '1 month', '3m': '3 months', '6m': '6 months', 'ytd': 'This year', '1y': '1 year', '3y': '3 years', '5y': '5 years', '10y': '10 years' };

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function day(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function monthYear(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4) : '–'; }
  function sgn(v) { return v > 0 ? '+' : v < 0 ? '−' : ''; }
  function pct(v, d) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(d == null ? 1 : d) + '%' : '–'; }
  function lvl(v, d) { return isNum(v) ? (v < 0 ? '−' : '') + Math.abs(v).toFixed(d == null ? 1 : d) + '%' : '–'; }
  function pts(v, d) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(d == null ? 1 : d) : '–'; }
  function cls(v) { return !isNum(v) ? 'ps-dim' : v > 0 ? 'ps-good' : v < 0 ? 'ps-bad' : ''; }
  function num(v, dd) {
    if (!isNum(v)) return '–';
    var a = Math.abs(v), d = dd != null ? dd : a >= 1000 ? 0 : a >= 100 ? 1 : a >= 1 ? 2 : 3;
    return v.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
  }
  function ordinal(n) { n = Math.round(n); var s = ['th', 'st', 'nd', 'rd'], v = n % 100; return n + (s[(v - 20) % 10] || s[v] || s[0]); }
  function fetchJson(win, path) {
    var tries = [path + '?t=' + Date.now(), 'https://justhodl.ai' + path + '?t=' + Date.now()];
    function go(k) { return win.fetch(tries[k], { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).catch(function (e) { if (k + 1 < tries.length) return go(k + 1); throw e; }); }
    return go(0);
  }
  function sourcesHtml(D) {
    return '<ul class="ps-fine">' + (D.notes || []).map(function (n) { return '<li>' + esc(n) + '</li>'; }).join('') + '</ul>' +
      (D.sources || []).map(function (s) { return '<p class="ps-credit">Source: <a href="' + esc(s.url) + '" target="_blank" rel="noopener">' + esc(s.name) + '</a>' + (s.note ? ' · ' + esc(s.note) : '') + '</p>'; }).join('');
  }
  function width(el) { return el && el.clientWidth ? Math.max(320, el.clientWidth - 30) : 900; }
  function tile(l, v, s, c) { return '<div class="ps-tile"><div class="ps-tl">' + l + '</div><div class="ps-tv ' + (c || '') + '">' + v + '</div><div class="ps-ts">' + s + '</div></div>'; }
  /* a cell's background: green up, red down, stronger with size (span = the move that gets full colour) */
  function heat(v, span) {
    if (!isNum(v)) return '';
    var a = Math.min(1, Math.abs(v) / (span || 10));
    return 'background:rgba(' + (v >= 0 ? '92,200,168,' : '224,122,106,') + (0.08 + 0.62 * a).toFixed(2) + ')';
  }
  /* date text to a decimal year: YYYY, YYYY-MM, YYYY-MM-DD, YYYY-Qn */
  function dec(d) {
    if (isNum(d)) return d;
    d = String(d || '');
    var y = +d.slice(0, 4);
    if (/^\d{4}-Q\d/.test(d)) return y + (+d.slice(6, 7) - 1) / 4;
    if (d.length >= 10) return y + ((+d.slice(5, 7) - 1) * 30.44 + (+d.slice(8, 10) - 1)) / 365.25;
    if (d.length >= 7) return y + (+d.slice(5, 7) - 1) / 12;
    return y;
  }
  function niceTicks(lo, hi, n) {
    var span = hi - lo, step = Math.pow(10, Math.floor(Math.log10(span / n))), err = n / span * step;
    if (err <= 0.15) step *= 10; else if (err <= 0.35) step *= 5; else if (err <= 0.75) step *= 2;
    var out = [], v = Math.ceil(lo / step) * step;
    for (; v <= hi + 1e-9; v += step) out.push(+v.toFixed(10));
    return out;
  }

  /* ------------------------------------------------------------------ one line chart for every screen
     series: [{ pts: [[x (decimal year), y]], col, w, dash, op, label }]; opt: width, height, fmt, log, from, ref, fcFrom (shade the forecast years),
     band: { pts: [[x, lo, hi]], col }.  Returns { svg, model } and the model feeds the hover readout. */
  function lineChart(series, opt) {
    opt = opt || {};
    var W = Math.max(320, opt.width || 900), H1 = opt.height || 260, L = 54, R = opt.endLabels === false ? 16 : 64, T = 14, B = 24, Ht = T + H1 + B, w = W - L - R;
    var fmt = opt.fmt || function (v) { return num(v, 1); };
    var S = series.map(function (s) { return Object.assign({}, s, { pts: (s.pts || []).filter(function (p) { return isNum(p[0]) && isNum(p[1]) && (!opt.log || p[1] > 0) && (opt.from == null || p[0] >= opt.from); }) }); }).filter(function (s) { return s.pts.length; });
    if (!S.length) return { svg: '<p class="ps-note">No figures for this view.</p>', model: null };
    var xs = [], ys = [];
    S.forEach(function (s) { s.pts.forEach(function (p) { xs.push(p[0]); ys.push(opt.log ? Math.log10(p[1]) : p[1]); }); });
    (opt.band && opt.band.pts || []).forEach(function (p) { if (opt.from == null || p[0] >= opt.from) { xs.push(p[0]); if (isNum(p[1])) ys.push(p[1]); if (isNum(p[2])) ys.push(p[2]); } });
    if (isNum(opt.ref)) ys.push(opt.ref);
    var x0 = Math.min.apply(null, xs), x1 = Math.max.apply(null, xs), y0 = Math.min.apply(null, ys), y1 = Math.max.apply(null, ys);
    if (x1 - x0 < 1e-6) { x0 -= 0.5; x1 += 0.5; }
    if (y1 - y0 < 1e-9) { y0 -= 1; y1 += 1; }
    var pad = (y1 - y0) * 0.06; y0 -= pad; y1 += pad;
    if (opt.zero && !opt.log) { y0 = Math.min(y0, 0); y1 = Math.max(y1, 0); }
    var X = function (v) { return L + (v - x0) / (x1 - x0) * w; }, Y = function (v) { return T + (1 - ((opt.log ? Math.log10(v) : v) - y0) / (y1 - y0)) * H1; };
    var s = '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + Ht + '" role="img" aria-label="' + esc(opt.label || 'chart') + '">';
    if (isNum(opt.fcFrom) && opt.fcFrom < x1) {
      var fx = X(Math.max(x0, opt.fcFrom));
      s += '<rect x="' + fx.toFixed(1) + '" y="' + T + '" width="' + (L + w - fx).toFixed(1) + '" height="' + H1 + '" fill="rgba(240,180,41,.06)"/><text class="ps-ax" x="' + (fx + 4).toFixed(1) + '" y="' + (T + 11) + '">forecast</text>';
    }
    var yt = opt.log ? (function () { var out = []; for (var k = Math.floor(y0); k <= Math.ceil(y1); k++) [1, 2, 5].forEach(function (m) { var v = Math.log10(m) + k; if (v >= y0 && v <= y1) out.push(Math.pow(10, v)); }); return out.length > 9 ? out.filter(function (v, i) { return i % 2 === 0; }) : out; })() : niceTicks(y0, y1, 5);
    yt.forEach(function (v) { var yy = Y(v); s += '<line x1="' + L + '" x2="' + (L + w) + '" y1="' + yy.toFixed(1) + '" y2="' + yy.toFixed(1) + '" stroke="' + COL.grid + '"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (yy + 4).toFixed(1) + '" text-anchor="end">' + esc(fmt(v, true)) + '</text>'; });
    var span = x1 - x0, every = span > 40 ? 5 : span > 20 ? 4 : span > 10 ? 2 : 1;
    for (var yr = Math.ceil(x0); yr <= Math.floor(x1); yr++) {
      if (yr % every) continue;
      s += '<line x1="' + X(yr).toFixed(1) + '" x2="' + X(yr).toFixed(1) + '" y1="' + T + '" y2="' + (T + H1) + '" stroke="' + COL.grid + '" stroke-dasharray="2 4"/><text class="ps-ax" x="' + X(yr).toFixed(1) + '" y="' + (Ht - 6) + '" text-anchor="middle">' + yr + '</text>';
    }
    if (isNum(opt.ref) && opt.ref > y0 && opt.ref < y1) s += '<line x1="' + L + '" x2="' + (L + w) + '" y1="' + Y(opt.ref).toFixed(1) + '" y2="' + Y(opt.ref).toFixed(1) + '" stroke="#5a5444" stroke-width="1.2"/>';
    if (opt.band) {
      var bp = opt.band.pts.filter(function (p) { return isNum(p[1]) && isNum(p[2]) && (opt.from == null || p[0] >= opt.from); });
      if (bp.length > 1) s += '<path d="M' + bp.map(function (p) { return X(p[0]).toFixed(1) + ' ' + Y(p[2]).toFixed(1); }).join('L') + 'L' + bp.slice().reverse().map(function (p) { return X(p[0]).toFixed(1) + ' ' + Y(p[1]).toFixed(1); }).join('L') + 'Z" fill="' + (opt.band.col || 'rgba(240,180,41,.14)') + '"/>';
    }
    var labs = [];
    S.forEach(function (sr) {
      var d = sr.pts.map(function (p, i) { return (i ? 'L' : 'M') + X(p[0]).toFixed(1) + ' ' + Y(p[1]).toFixed(1); }).join('');
      if (sr.pts.length === 1 || sr.dots) sr.pts.forEach(function (p) { s += '<circle cx="' + X(p[0]).toFixed(1) + '" cy="' + Y(p[1]).toFixed(1) + '" r="' + (sr.r || 2.6) + '" fill="' + sr.col + '" opacity="' + (sr.op || 1) + '"/>'; });
      if (sr.pts.length > 1 && !sr.dotsOnly) s += '<path d="' + d + '" fill="none" stroke="' + sr.col + '" stroke-width="' + (sr.w || 1.6) + '"' + (sr.dash ? ' stroke-dasharray="' + sr.dash + '"' : '') + ' opacity="' + (sr.op || 1) + '" stroke-linejoin="round"/>';
      if (sr.end !== false && opt.endLabels !== false) { var l = sr.pts[sr.pts.length - 1]; labs.push({ y: Y(l[1]), t: fmt(l[1]), col: sr.col }); }
    });
    labs.sort(function (a, b) { return a.y - b.y; });
    for (var i = 1; i < labs.length; i++) if (labs[i].y - labs[i - 1].y < 13) labs[i].y = labs[i - 1].y + 13;
    labs.forEach(function (l) { s += '<text class="ps-val" x="' + (L + w + 6) + '" y="' + (l.y + 4).toFixed(1) + '" style="fill:' + l.col + '">' + esc(l.t) + '</text>'; });
    s += '</svg>';
    return { svg: s, model: { x0: x0, x1: x1, L: L, w: w, W: W, series: S, fmt: fmt, xfmt: opt.xfmt } };
  }
  /* the readout under a chart for the point nearest the pointer */
  function readout(m, frac) {
    if (!m) return '';
    var x = m.x0 + Math.max(0, Math.min(1, frac)) * (m.x1 - m.x0), best = null;
    var parts = m.series.filter(function (s) { return s.label && s.hover !== false; }).map(function (s) {
      var p = null, d = Infinity;
      s.pts.forEach(function (q) { var dd = Math.abs(q[0] - x); if (dd < d) { d = dd; p = q; } });
      if (!p || d > Math.max(0.6, (m.x1 - m.x0) / 40)) return '';
      if (!best || Math.abs(p[0] - x) < Math.abs(best - x)) best = p[0];
      return '<span style="color:' + s.col + '">' + esc(s.label) + '</span> <b>' + esc(m.fmt(p[1])) + '</b>';
    }).filter(Boolean);
    if (!parts.length) return '';
    var xl = m.xfmt ? m.xfmt(best) : String(Math.floor(best + 1e-6));
    return '<b>' + esc(xl) + '</b> · ' + parts.join(' · ');
  }
  function xMonth(v) { var y = Math.floor(v + 1e-6), mo = Math.min(11, Math.round((v - y) * 12)); return MONTHS[mo] + ' ' + y; }
  function xQuarter(v) { var y = Math.floor(v + 1e-6); return y + ' Q' + (Math.round((v - y) * 4) + 1); }

  /* the change from a year before as monthly bars ([[YYYY-MM, %]]) */
  function yearBars(yc, opt) {
    opt = opt || {};
    yc = (yc || []).filter(function (p) { return isNum(p[1]) && (!opt.from || p[0] >= opt.from); });
    if (yc.length < 3) return '';
    var W = Math.max(320, opt.width || 900), H2 = 110, L = 54, R = 64, T = 16, B = 22, Ht = T + H2 + B, w = W - L - R;
    var n = yc.length, sorted = yc.map(function (p) { return Math.abs(p[1]); }).sort(function (a, b) { return a - b; });
    var ymax = Math.max(5, sorted[Math.floor((n - 1) * 0.98)]), y0 = T + H2 / 2, bw = Math.max(1, w / n - 0.5), x = function (i) { return L + i * w / Math.max(1, n - 1); };
    var s = '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + Ht + '" role="img" aria-label="change from a year before">';
    s += '<text class="ps-ax" x="' + L + '" y="10">change from a year before (bars past the edge are cut)</text><line x1="' + L + '" x2="' + (L + w) + '" y1="' + y0 + '" y2="' + y0 + '" stroke="' + COL.grid + '"/>';
    s += '<text class="ps-ax" x="' + (L - 6) + '" y="' + (T + 8) + '" text-anchor="end">' + pct(ymax, 0) + '</text><text class="ps-ax" x="' + (L - 6) + '" y="' + (T + H2) + '" text-anchor="end">' + pct(-ymax, 0) + '</text>';
    var ly = null, every = n > 240 ? 5 : n > 120 ? 2 : 1;
    yc.forEach(function (p, i) {
      var hh = Math.min(1, Math.abs(p[1]) / ymax) * (H2 / 2);
      s += '<rect x="' + (x(i) - bw / 2).toFixed(1) + '" y="' + (p[1] >= 0 ? y0 - hh : y0).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.max(0.5, hh).toFixed(1) + '" fill="' + (p[1] >= 0 ? COL.good : COL.bad) + '"/>';
      var yr = p[0].slice(0, 4);
      if (yr !== ly && p[0].slice(5, 7) === '01' && +yr % every === 0) s += '<text class="ps-ax" x="' + x(i).toFixed(1) + '" y="' + (Ht - 6) + '" text-anchor="middle">' + yr + '</text>';
      ly = yr;
    });
    var l = yc[n - 1];
    s += '<text class="ps-val" x="' + (L + w + 6) + '" y="' + (T + 10) + '">' + pct(l[1], 0) + '</text><text class="ps-ax" x="' + (L + w + 6) + '" y="' + (T + 24) + '">' + monthYear(l[0] + '-01') + '</text>';
    return s + '</svg>';
  }

  /* ------------------------------------------------------------------ commodity monitor */

  function cmRow(D, sym) { return (D.rows || []).filter(function (r) { return r.sym === sym; })[0]; }
  function cmName(r) { return r.sym === 'ESUSD' ? 'S&P 500 (front future)' : r.name; }
  function priceFmt(v) { return !isNum(v) ? '–' : Math.abs(v) >= 1000 ? num(v, 0) : Math.abs(v) >= 100 ? num(v, 1) : Math.abs(v) >= 10 ? num(v, 2) : num(v, 3); }

  function cmTiles(D) {
    var rows = (D.rows || []).filter(function (r) { return r.group !== 'Reference' && !r.stale; }), es = cmRow(D, 'ESUSD'), g = cmRow(D, 'GCUSD'), o = cmRow(D, 'CLUSD');
    var hi = rows.filter(function (r) { return isNum(r.range52) && r.range52 >= 95; }), lo = rows.filter(function (r) { return isNum(r.range52) && r.range52 <= 5; });
    var up = rows.filter(function (r) { return isNum(r.ret.ytd) && r.ret.ytd > 0; }).length;
    var best = (D.leaders || {}).ytd || [], worst = (D.laggards || {}).ytd || [];
    var h = '';
    if (es) h += tile('S&amp;P 500 future this year', pct(es.ret.ytd), 'against ' + up + ' of ' + rows.length + ' commodities up this year', cls(es.ret.ytd));
    if (g) h += tile('Gold', priceFmt(g.last), pct(g.ret.ytd) + ' this year · ' + (g.from_high > -0.5 ? 'at its high' : pct(g.from_high) + ' from its high'), cls(g.ret.ytd));
    if (o) h += tile('WTI crude oil', priceFmt(o.last), pct(o.ret.ytd) + ' this year · ' + pct(o.ret['1y']) + ' over 12 months', cls(o.ret.ytd));
    if (best.length) { var b = cmRow(D, best[0]), w = cmRow(D, worst[0]); h += tile('Best and worst this year', esc(b.name), pct(b.ret.ytd) + ' · worst ' + esc(w.name) + ' ' + pct(w.ret.ytd), 'ps-good'); }
    h += tile('Near 52-week highs and lows', hi.length + ' · ' + lo.length, (hi.length ? 'highs: ' + hi.slice(0, 3).map(function (r) { return esc(r.name); }).join(', ') : 'none at a high') + (lo.length ? '; lows: ' + lo.slice(0, 3).map(function (r) { return esc(r.name); }).join(', ') : ''));
    return h;
  }

  function rangeBar(r) {
    if (!isNum(r.range52)) return '–';
    var p = Math.max(0, Math.min(100, r.range52));
    return '<span class="ps3-range" title="low ' + priceFmt(r.lo52) + ' · high ' + priceFmt(r.hi52) + '"><i style="left:' + p + '%"></i></span> <span class="ps-dim">' + Math.round(p) + '</span>';
  }
  function cotCell(c) {
    if (!c || !isNum(c.net_pct)) return '<td class="ps-dim">–</td><td class="ps-dim">–</td>';
    var rk = c.p3y;
    return '<td class="' + cls(c.net_pct) + '">' + pct(c.net_pct, 0) + '</td><td style="' + (isNum(rk) ? heat(rk - 50, 50) : '') + '">' + (isNum(rk) ? Math.round(rk) : '–') + '</td>';
  }
  function cmBoard(D, cols) {
    var per = cols || ['1d', '1w', '1m', '3m', 'ytd', '1y', '5y', '10y'];
    var h = '<div class="ps-scroll"><table class="ps-t ps3-board"><thead><tr><th class="l">Market</th><th>Last</th>' + per.map(function (k) { return '<th title="' + esc(PERIOD_LABEL[k]) + '">' + (k === 'ytd' ? 'YTD' : k) + '</th>'; }).join('') +
      '<th class="l" title="where the price sits between its 52-week low (0) and high (100)">52-week range</th><th title="from the highest close since 1996">From high</th><th title="against the 200-day average">vs 200d</th>' +
      '<th title="the month against the same month a year before, and its rank among every month since 1996">Year change · rank</th><th title="net long share of open interest held by managed money">Funds net</th><th title="rank of that net position among the last 3 years (100 = most long)">3y rank</th><th title="weekly correlation with the S&amp;P 500 future over 52 weeks">With stocks</th><th title="weekly correlation with the dollar index">With $</th></tr></thead><tbody>';
    var g = null;
    (D.rows || []).forEach(function (r) {
      if (r.group !== g) { g = r.group; h += '<tr class="ps-grp"><td colspan="' + (per.length + 12) + '">' + esc(g === 'Reference' ? 'Stocks and the dollar' : g) + '</td></tr>'; }
      h += '<tr class="' + (r.sym === 'ESUSD' ? 'ps-pin' : '') + '"><td class="l"><button type="button" class="ps-name" data-cm-pick="' + esc(r.sym) + '">' + esc(cmName(r)) + '</button><span class="ps-sym">' + esc(r.unit || '') + '</span>' + (r.stale ? ' <span class="ps-chip">' + esc(day(r.date)) + '</span>' : '') + '</td><td>' + priceFmt(r.last) + '</td>' +
        per.map(function (k) { var v = r.ret[k]; return '<td class="ps3-hc" style="' + heat(v, HEAT_SPAN[k]) + (isNum(v) ? '' : ';color:var(--dim)') + '">' + pct(v) + '</td>'; }).join('') +
        '<td class="l">' + rangeBar(r) + '</td><td class="' + (isNum(r.from_high) && r.from_high > -2 ? 'ps-good' : r.from_high <= -40 ? 'ps-bad' : '') + '">' + pct(r.from_high, 0) + '</td><td class="' + cls(r.vs200) + '">' + pct(r.vs200, 0) + '</td>' +
        '<td><span class="' + cls(r.yc) + '">' + pct(r.yc, 0) + '</span> <span class="ps-dim">' + (isNum(r.yc_pct) ? ordinal(r.yc_pct) : '') + '</span></td>' + cotCell(r.cot) +
        '<td>' + (isNum(r.corr_stocks) ? r.corr_stocks.toFixed(2) : '–') + '</td><td>' + (isNum(r.corr_dollar) ? r.corr_dollar.toFixed(2) : '–') + '</td></tr>';
    });
    return h + '</tbody></table></div>';
  }

  /* every calendar year since 1996, newest first: a quilt of colours */
  function cmYears(D) {
    var Y = D.years || {}, all = {};
    Object.keys(Y).forEach(function (k) { Object.keys(Y[k]).forEach(function (y) { all[y] = 1; }); });
    var years = Object.keys(all).map(Number).sort(function (a, b) { return b - a; });
    if (!years.length) return '';
    var cur = new Date().getUTCFullYear();
    var h = '<div class="ps-scroll"><table class="ps-t ps3-quilt"><thead><tr><th class="l">Market</th>' + years.map(function (y) { return '<th>' + y + (y === cur ? '*' : '') + '</th>'; }).join('') + '</tr></thead><tbody>';
    (D.rows || []).forEach(function (r) {
      var v = Y[r.sym] || {};
      h += '<tr class="' + (r.sym === 'ESUSD' ? 'ps-pin' : '') + '"><td class="l"><button type="button" class="ps-name" data-cm-pick="' + esc(r.sym) + '">' + esc(cmName(r)) + '</button></td>' +
        years.map(function (y) { var x = v[String(y)]; return '<td class="ps3-hc" style="' + heat(x, 40) + (isNum(x) ? '' : ';color:var(--dim)') + '" title="' + esc(cmName(r)) + ' ' + y + ': ' + pct(x) + '">' + (isNum(x) ? Math.round(x) : '') + '</td>'; }).join('') + '</tr>';
    });
    return h + '</tbody></table></div>';
  }

  /* each calendar month's average move since 1996; the month we are in is outlined */
  function cmSeason(D) {
    var S = D.seasonality || {}, now = D.month_now;
    var h = '<div class="ps-scroll"><table class="ps-t ps3-season"><thead><tr><th class="l">Market</th>' + MONTHS.map(function (m, i) { return '<th class="' + (i + 1 === now ? 'ps3-now' : '') + '">' + m + '</th>'; }).join('') + '</tr></thead><tbody>';
    (D.rows || []).forEach(function (r) {
      var s = S[r.sym] || [];
      h += '<tr class="' + (r.sym === 'ESUSD' ? 'ps-pin' : '') + '"><td class="l"><button type="button" class="ps-name" data-cm-pick="' + esc(r.sym) + '">' + esc(cmName(r)) + '</button></td>' +
        MONTHS.map(function (m, i) {
          var c = s[i];
          if (!c) return '<td class="ps-dim' + (i + 1 === now ? ' ps3-now' : '') + '">–</td>';
          return '<td class="ps3-hc' + (i + 1 === now ? ' ps3-now' : '') + '" style="' + heat(c.avg, 4) + '" title="' + esc(cmName(r) + ', ' + m + ': average ' + pct(c.avg) + ', median ' + pct(c.med) + ', up in ' + c.up + '% of ' + c.n + ' years') + '">' + pct(c.avg) + '<br><span class="ps3-up">' + c.up + '% up</span></td>';
        }).join('') + '</tr>';
    });
    return h + '</tbody></table></div>';
  }

  /* managed money: how long or short, and whether that is extreme for the last three years */
  function cmPositioning(D) {
    var rows = (D.rows || []).filter(function (r) { return r.cot && isNum(r.cot.net_pct); });
    if (!rows.length) return '<p class="ps-note">No positioning figures this week.</p>';
    var h = '<div class="ps3-pos"><div class="ps3-pos-h"><span>Market</span><span>Net share of open interest (short ← → long)</span><span>3-year rank</span><span>4-week change</span></div>';
    rows.forEach(function (r) {
      var c = r.cot, v = Math.max(-60, Math.min(60, c.net_pct)), wpx = Math.abs(v) / 60 * 50;
      var ex = isNum(c.p3y) && (c.p3y >= 90 || c.p3y <= 10);
      h += '<div class="ps3-pos-r"><span><button type="button" class="ps-name" data-cm-pick="' + esc(r.sym) + '">' + esc(cmName(r)) + '</button>' + (ex ? ' <span class="ps-chip" style="color:' + COL.acc + '">' + (c.p3y >= 90 ? 'most long in 3 years' : 'most short in 3 years') + '</span>' : '') + '</span>' +
        '<span class="ps3-pos-track"><b></b><i style="' + (v >= 0 ? 'left:50%' : 'right:50%') + ';width:' + wpx.toFixed(1) + '%;background:' + (v >= 0 ? COL.good : COL.bad) + '"></i><em>' + pct(c.net_pct, 0) + '</em></span>' +
        '<span style="' + (isNum(c.p3y) ? heat(c.p3y - 50, 50) : '') + '">' + (isNum(c.p3y) ? Math.round(c.p3y) : '–') + '</span><span class="' + cls(c.d4_pct) + '">' + (isNum(c.d4_pct) ? pts(c.d4_pct, 1) + ' pts' : '–') + '</span></div>';
    });
    return h + '</div><p class="ps-fine">' + esc((rows[0].cot.who === 'managed money' ? 'Managed money' : 'Speculators') + ' as of ' + day(rows[0].cot.date)) + ' (CFTC Commitments of Traders, reported each Friday for the Tuesday before). A rank of 100 is the most long in three years of weekly reports, 0 the most short.</p>';
  }

  function cmLists(D) {
    var p = [['1m', 'This month'], ['ytd', 'This year'], ['1y', '12 months']];
    return '<div class="ps-lists">' + p.map(function (q) {
      var up = ((D.leaders || {})[q[0]] || []), dn = ((D.laggards || {})[q[0]] || []);
      var line = function (s) { var r = cmRow(D, s); return r ? '<div><button type="button" class="ps-name" data-cm-pick="' + esc(s) + '">' + esc(r.name) + '</button><span class="' + cls(r.ret[q[0]]) + '">' + pct(r.ret[q[0]]) + '</span></div>' : ''; };
      return '<div class="ps-list"><h3 class="ps-h4">' + q[1] + ': strongest</h3>' + up.map(line).join('') + '<h3 class="ps-h4" style="margin-top:10px">weakest</h3>' + dn.map(line).join('') + '</div>';
    }).join('') + '</div>';
  }

  /* ------------------------------------------------------------------ economic forecasts */

  var IND_FMT = {
    NGDP_RPCH: { div: true, span: 5, word: 'growth' }, PCPIPCH: { span: 10, word: 'inflation' }, LUR: { span: 15, word: 'unemployment' },
    GGXWDG_NGDP: { span: 120, word: 'government debt' }, GGXCNL_NGDP: { div: true, span: 6, word: 'budget balance' }, BCA_NGDPD: { div: true, span: 8, word: 'current account' }
  };
  function efRow(D, id) { return ((D.imf || {}).rows || []).filter(function (r) { return r.id === id; })[0]; }
  function efVal(r, ind, k) { var c = r && r.v && r.v[ind]; return c ? c[k] : null; }
  function sepItem(D, key) { return (((D.fed || {}).series) || []).filter(function (s) { return s.key === key; })[0]; }
  function lastOf(xs) { return xs && xs.length ? xs[xs.length - 1] : null; }
  function valFor(xs, year) { var p = (xs || []).filter(function (q) { return String(q[0]).slice(0, 4) === String(year); })[0]; return p ? p[1] : null; }

  function efTiles(D) {
    var y = D.year, us = efRow(D, 'USA'), wo = efRow(D, 'WEOWORLD'), ff = sepItem(D, 'ff'), spf = D.spf || {}, h = '';
    if (wo) h += tile('World growth', lvl(efVal(wo, 'NGDP_RPCH', 'now')), y + ' · ' + lvl(efVal(wo, 'NGDP_RPCH', 'next')) + ' in ' + (y + 1) + ' (IMF)');
    if (us) h += tile('US growth', lvl(efVal(us, 'NGDP_RPCH', 'now')), y + ' · ' + lvl(efVal(us, 'NGDP_RPCH', 'next')) + ' in ' + (y + 1) + ' · inflation ' + lvl(efVal(us, 'PCPIPCH', 'next')) + ' (IMF)');
    if (ff && ff.median && ff.median.length) {
      var nx = valFor(ff.median, y + 1), act = ((D.fed || {}).actual || {}).ff, lr = lastOf(ff.longer_run);
      h += tile('Fed funds, end of ' + (y + 1), lvl(nx, 2), 'Fed median' + (act ? '; now ' + lvl(act.value, 2) : '') + (lr ? '; longer run ' + lvl(lr[1], 2) : ''));
    }
    var rec = lastOf(spf.recession_next_q);
    if (rec) h += tile('Recession odds, next quarter', lvl(rec[1], 0), 'median forecaster, ' + esc(String(rec[0]).replace('-', ' ')) + ' survey', rec[1] >= 30 ? 'ps-bad' : '');
    var c10 = lastOf(spf.cpi10);
    if (c10) {
      var yb = (spf.cpi10 || []).filter(function (p) { return p[0] === (+String(c10[0]).slice(0, 4) - 1) + String(c10[0]).slice(4); })[0];
      h += tile('10-year inflation expected', lvl(c10[1], 2), 'median forecaster, ' + esc(String(c10[0]).replace('-', ' ')) + (yb ? ' · ' + pts(c10[1] - yb[1], 2) + ' pts on a year' : ''));
    }
    return h;
  }

  /* the IMF table for one indicator: United States, then the world and its groups, then countries by size */
  function efTable(D, ind, opt) {
    opt = opt || {};
    var y = D.year, q = (opt.q || '').trim().toLowerCase(), kind = opt.kind || 'all', f = IND_FMT[ind] || {}, haveRev = !!((D.imf || {}).prior_vintage_first_seen);
    var rows = ((D.imf || {}).rows || []).filter(function (r) {
      if (q) return r.name.toLowerCase().indexOf(q) >= 0 || r.id.toLowerCase() === q;
      if (!r.shown) return false;
      return r.id === 'USA' || kind === 'all' || (kind === 'groups' ? r.kind === 'group' : r.kind === 'country');
    }).filter(function (r) { var c = r.v[ind]; return c && (isNum(c.now) || isNum(c.next) || isNum(c.prev)); });
    var n = rows.length, shown = rows.slice(0, opt.limit || 60);
    var cell = function (v) { return '<td class="ps3-hc" style="' + (f.div ? heat(v, f.span) : '') + (isNum(v) ? '' : ';color:var(--dim)') + '">' + (f.div ? pct(v) : lvl(v)) + '</td>'; };
    var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Economy</th><th>' + (y - 1) + '</th><th>' + y + '</th><th>' + (y + 1) + '</th><th>' + (y + 5) + '</th>' +
      (haveRev ? '<th title="change since the previous IMF outlook">' + y + ' revised</th><th>' + (y + 1) + ' revised</th>' : '') + '<th title="size of the economy at purchasing-power parity">Size</th></tr></thead><tbody>';
    shown.forEach(function (r) {
      var c = r.v[ind] || {};
      h += '<tr class="' + (r.id === 'USA' ? 'ps-pin' : '') + '"><td class="l"><button type="button" class="ps-name" data-ef-area="' + esc(r.id) + '">' + esc(r.name) + '</button>' + (r.kind === 'group' ? ' <span class="ps-chip">group</span>' : '') + '</td>' +
        cell(c.prev) + cell(c.now) + cell(c.next) + cell(c.far) +
        (haveRev ? '<td class="' + cls(c.rev_now) + '">' + (isNum(c.rev_now) ? pts(c.rev_now) : '–') + '</td><td class="' + cls(c.rev_next) + '">' + (isNum(c.rev_next) ? pts(c.rev_next) : '–') + '</td>' : '') +
        '<td class="ps-dim">' + (isNum(r.ppp_bn) ? (r.ppp_bn >= 1000 ? '$' + (r.ppp_bn / 1000).toFixed(1) + 'T' : '$' + num(r.ppp_bn, 0) + 'B') : '') + '</td></tr>';
    });
    return { html: h + '</tbody></table></div>', n: n, shown: shown.length };
  }

  /* one economy's IMF history from 1980 and the forecast years, with the world for comparison */
  function efHistory(H, D, area, ind, opt) {
    var S = (H && H.series) || {}, one = function (id) { var a = (S[id] || {})[ind]; if (!a) return []; return a[1].map(function (v, k) { return [a[0] + k, v]; }).filter(function (p) { return isNum(p[1]); }); };
    var me = one(area), series = [];
    if (area !== 'WEOWORLD' && ind !== 'GGXWDG_NGDP') series.push({ pts: one('WEOWORLD'), col: COL.dim, w: 1.2, label: 'World', op: 0.9 });
    if (area !== 'USA') series.push({ pts: one('USA'), col: COL.blue, w: 1.2, label: 'United States', op: 0.75 });
    series.push({ pts: me, col: COL.acc, w: 2, label: (efRow(D, area) || {}).name || area });
    return lineChart(series, Object.assign({ fmt: function (v) { return lvl(v, 1); }, fcFrom: D.year - 0.5, label: 'IMF history and forecast', ref: 0, endLabels: true }, opt || {}));
  }

  /* the Fed's median path at every projection since 2015: older ones fade, the newest is bright with its range */
  function fedPaths(D, key, opt) {
    var it = sepItem(D, key);
    if (!it || !(it.paths || []).length) return { svg: '<p class="ps-note">No projections read.</p>', model: null };
    opt = opt || {};
    var paths = it.paths.slice(-(opt.keep || 12)), n = paths.length, series = [];
    paths.forEach(function (p, i) {
      var pts2 = Object.keys(p[1]).sort().map(function (y) { return [+y, p[1][y]]; }), newest = i === n - 1;
      series.push({ pts: pts2, col: newest ? COL.acc : COL.blue, op: newest ? 1 : 0.18 + 0.6 * i / Math.max(1, n - 1), w: newest ? 2.4 : 1.1, label: newest ? 'Median, ' + day(p[0]) : (i === n - 2 ? 'Previous, ' + day(p[0]) : null), end: newest, dots: true, r: newest ? 3 : 1.8 });
    });
    var band = (it.rh || []).map(function (p) { return [+String(p[0]).slice(0, 4), valFor(it.rl, String(p[0]).slice(0, 4)), p[1]]; });
    var act = ((D.fed || {}).actual || {})[key];
    if (act) series.push({ pts: [[dec(act.date), act.value]], col: COL.line, label: 'Latest actual', dots: true, r: 3.5, dotsOnly: true, end: false });
    var lr = lastOf(it.longer_run);
    if (lr) series.push({ pts: [[D.year + 3.6, lr[1]]], col: COL.purple, label: 'Longer run', dots: true, r: 4, dotsOnly: true });
    return lineChart(series, Object.assign({ fmt: function (v) { return lvl(v, 2); }, band: { pts: band, col: 'rgba(240,180,41,.12)' }, label: 'Fed projections', xfmt: function (v) { return v > D.year + 3 ? 'Longer run' : 'End of ' + Math.round(v); } }, opt || {}));
  }
  function fedTable(D, key) {
    var it = sepItem(D, key);
    if (!it || !(it.paths || []).length) return '';
    var years = {};
    it.paths.forEach(function (p) { Object.keys(p[1]).forEach(function (y) { years[y] = 1; }); });
    var ys = Object.keys(years).sort().slice(-6), rows = it.paths.slice(-10).reverse();
    var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Projection of</th>' + ys.map(function (y) { return '<th>End of ' + y + '</th>'; }).join('') + '</tr></thead><tbody>';
    rows.forEach(function (p, i) {
      var older = rows[i + 1];
      h += '<tr class="' + (i === 0 ? 'ps-pin' : '') + '"><td class="l">' + day(p[0]) + '</td>' + ys.map(function (y) {
        var v = p[1][y], w = older ? older[1][y] : null, ch = isNum(v) && isNum(w) ? v - w : null;
        return '<td>' + (isNum(v) ? lvl(v, 2) : '<span class="ps-dim">–</span>') + (isNum(ch) && Math.abs(ch) >= 0.005 ? ' <span class="' + (ch > 0 ? 'ps-good' : 'ps-bad') + '" style="font-size:10px">' + pts(ch, 2) + '</span>' : '') + '</td>';
      }).join('') + '</tr>';
    });
    return h + '</tbody></table></div><p class="ps-fine">Small figures show the change from the projection before. The Fed publishes projections four times a year.</p>';
  }
  function fedLongRun(D, opt) {
    var cols = { ff: COL.acc, gdp: COL.good, ur: COL.blue, pce: COL.orange, core: COL.purple };
    var series = (((D.fed || {}).series) || []).filter(function (s) { return (s.longer_run || []).length; }).map(function (s) { return { pts: s.longer_run.map(function (p) { return [dec(p[0]), p[1]]; }), col: cols[s.key] || COL.dim, label: s.label, w: 1.8 }; });
    return lineChart(series, Object.assign({ fmt: function (v) { return lvl(v, 2); }, label: 'Fed longer-run projections', xfmt: xMonth }, opt || {}));
  }

  /* what forecasters expected for a year against what happened */
  function spfChart(rows, opt) {
    rows = (rows || []).filter(function (r) { return r.year >= (opt.from || 1996); });
    var series = [
      { pts: rows.map(function (r) { return [r.year, r.actual]; }), col: COL.line, w: 2, label: 'What happened' },
      { pts: rows.map(function (r) { return [r.year, r.year_ahead]; }), col: COL.orange, w: 1.4, dash: '5 4', label: 'Forecast a year before', dots: true, r: 2.2 },
      { pts: rows.map(function (r) { return [r.year, r.q1]; }), col: COL.blue, w: 1.2, label: 'Forecast that January', dots: true, r: 2, end: false }
    ];
    return lineChart(series, Object.assign({ fmt: function (v) { return lvl(v, 1); } }, opt));
  }
  function missLine(rows, from) {
    var r1 = (rows || []).filter(function (r) { return r.year >= from && isNum(r.actual) && isNum(r.year_ahead); });
    if (!r1.length) return '';
    var abs = r1.reduce(function (a, r) { return a + Math.abs(r.actual - r.year_ahead); }, 0) / r1.length;
    var worst = r1.slice().sort(function (a, b) { return Math.abs(b.actual - b.year_ahead) - Math.abs(a.actual - a.year_ahead); })[0];
    var hi = r1.filter(function (r) { return r.actual > r.year_ahead; }).length;
    return 'A year ahead, forecasters missed by <b>' + abs.toFixed(2) + ' points</b> on average since ' + from + '; the result came in above the forecast in ' + hi + ' of ' + r1.length + ' years. The biggest miss was ' + worst.year + ': ' + lvl(worst.year_ahead) + ' expected, ' + lvl(worst.actual) + ' happened.';
  }

  /* the world map model for jh-world-map.js */
  function efMapModel(D) {
    var by = {}, y = D.year;
    ((D.imf || {}).rows || []).forEach(function (r) { if (r.kind === 'country') by[r.id] = r; });
    function lay(key, label, ind, k, kind, span, title) {
      return { key: key, label: label, kind: kind, span: span, title: title, unit: '%',
               legend: function (v) { return (kind === 'div' ? pct(v, 0) : lvl(v, 0)); },
               value: function (iso) { var v = efVal(by[iso], ind, k); return isNum(v) ? { v: v, text: kind === 'div' ? pct(v) : lvl(v), note: '· ' + (k === 'now' ? y : y + 1) + ' (IMF)' } : null; } };
    }
    return {
      key: 'econ-forecasts', title: 'The IMF outlook around the world', noneWord: 'no figure',
      source: 'IMF World Economic Outlook',
      layers: [
        lay('g0', 'Growth ' + y, 'NGDP_RPCH', 'now', 'div', 5, 'Real growth in ' + y + ' (IMF)'),
        lay('g1', 'Growth ' + (y + 1), 'NGDP_RPCH', 'next', 'div', 5, 'Real growth forecast for ' + (y + 1) + ' (IMF)'),
        lay('p1', 'Inflation ' + (y + 1), 'PCPIPCH', 'next', 'seq', 10, 'Inflation forecast for ' + (y + 1) + ' (IMF)'),
        lay('u1', 'Unemployment ' + (y + 1), 'LUR', 'next', 'seq', 15, 'Unemployment forecast for ' + (y + 1) + ' (IMF)'),
        lay('d0', 'Government debt', 'GGXWDG_NGDP', 'now', 'seq', 120, 'Government debt, share of the economy, ' + y + ' (IMF)'),
        lay('b0', 'Budget balance', 'GGXCNL_NGDP', 'now', 'div', 6, 'Government budget balance, share of the economy, ' + y + ' (IMF)')
      ],
      countries: function () { return Object.keys(by); },
      columns: function () {
        return [
          { k: 'g0', label: 'Growth ' + y, get: function (iso) { return efVal(by[iso], 'NGDP_RPCH', 'now'); }, text: function (v) { return pct(v); } },
          { k: 'g1', label: 'Growth ' + (y + 1), get: function (iso) { return efVal(by[iso], 'NGDP_RPCH', 'next'); }, text: function (v) { return pct(v); } },
          { k: 'p1', label: 'Inflation ' + (y + 1), get: function (iso) { return efVal(by[iso], 'PCPIPCH', 'next'); }, text: function (v) { return lvl(v); } },
          { k: 'u1', label: 'Unemployment ' + (y + 1), get: function (iso) { return efVal(by[iso], 'LUR', 'next'); }, text: function (v) { return lvl(v); } }
        ];
      },
      tip: function (iso) {
        var r = by[iso]; if (!r) return [];
        return [['Growth ' + y + ' · ' + (y + 1), pct(efVal(r, 'NGDP_RPCH', 'now')) + ' · ' + pct(efVal(r, 'NGDP_RPCH', 'next'))], ['Inflation ' + (y + 1), lvl(efVal(r, 'PCPIPCH', 'next'))], ['Debt', lvl(efVal(r, 'GGXWDG_NGDP', 'now'), 0) + ' of the economy']];
      },
      status: function () { return 'Outlook first seen ' + esc(day((D.imf || {}).vintage_first_seen)) + '. Click a country for its history below the map.'; }
    };
  }

  /* ------------------------------------------------------------------ mount */

  function mount(win, which) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var models = {}, tmr;
    function press(attr, val) { Array.prototype.forEach.call(doc.querySelectorAll('[' + attr + ']'), function (b) { b.setAttribute('aria-pressed', String(b.getAttribute(attr) === val)); }); }
    function fail(e, what) { $('ps-status').innerHTML = '<span class="ps-warn">The ' + what + ' could not be read (' + esc(e && e.message) + ').</span>'; }
    function put(id, r) { var el = $(id); if (!el) return; el.innerHTML = r.svg; models[id] = r.model; var t = $(id + '-tip'); if (t) t.innerHTML = t.getAttribute('data-hint') || ''; }
    function seg(attr, list, cur) { return list.map(function (p) { return '<button type="button" class="ps-btn" ' + attr + '="' + esc(p[0]) + '" aria-pressed="' + (String(p[0]) === String(cur)) + '">' + esc(p[1]) + '</button>'; }).join(''); }
    doc.addEventListener('mousemove', function (e) {
      var box = e.target.closest && e.target.closest('[data-ps3-chart]'); if (!box) return;
      var m = models[box.id], svg = box.querySelector('svg'), t = $(box.id + '-tip');
      if (!m || !svg || !t) return;
      var b = svg.getBoundingClientRect(), px = (e.clientX - b.left) / b.width * m.W;
      var txt = readout(m, (px - m.L) / m.w);
      if (txt) t.innerHTML = txt;
    });

    if (which === 'commodities') {
      var D = null, H = null, sc = { sym: 'GCUSD', from: '1996', log: false };
      var drawChart = function () {
        var r = cmRow(D, sc.sym) || {}, box = $('cm-chart');
        $('cm-title').textContent = cmName(r) || sc.sym;
        if (!H) { box.innerHTML = '<p class="ps-note">Reading the weekly history…</p>'; return; }
        var wk = ((H.weekly || {})[sc.sym] || []).map(function (p) { return [dec(p[0]), p[1]]; }), es = sc.sym !== 'ESUSD' && $('cm-vs').getAttribute('aria-pressed') === 'true';
        var series = [{ pts: wk, col: COL.acc, w: 1.6, label: cmName(r) }];
        if (es) {   // the S&P 500 future rebased to the commodity's first point in view
          var from = +sc.from, a = wk.filter(function (p) { return p[0] >= from; })[0], spx = ((H.weekly || {}).ESUSD || []).map(function (p) { return [dec(p[0]), p[1]]; }).filter(function (p) { return p[0] >= from; });
          if (a && spx.length) { var k = a[1] / spx[0][1]; series.unshift({ pts: spx.map(function (p) { return [p[0], p[1] * k]; }), col: COL.blue, w: 1.2, op: 0.8, label: 'S&P 500 future (same start)' }); }
        }
        put('cm-chart', lineChart(series, { width: width(box), height: 280, from: +sc.from, log: sc.log, fmt: function (v) { return priceFmt(v); }, label: cmName(r) + ' weekly closes', xfmt: function (v) { return day(new Date(Date.UTC(Math.floor(v), 0, 1) + (v - Math.floor(v)) * 365.25 * 864e5).toISOString().slice(0, 10)); } }));
        $('cm-yc').innerHTML = yearBars((H.year_change || {})[sc.sym], { width: width(box), from: sc.from });
        $('cm-note').innerHTML = r.sym ? esc(cmName(r)) + ' closed at <b>' + priceFmt(r.last) + '</b> ' + esc(r.unit || '') + ' on ' + day(r.date) + '. ' + (r.from_high > -0.5 ? '<b>That is its highest close since 1996.</b> ' : 'Its highest close since 1996 was on ' + day(r.high_date) + '; it sits <b>' + pct(r.from_high) + '</b> below it. ') +
          (isNum(r.yc) ? 'Against a year before it is ' + pct(r.yc, 0) + ', higher than ' + Math.round(r.yc_pct) + '% of months since 1996. ' : '') + (isNum(r.vol) ? 'It swung ' + r.vol + '% a year over the last 12 months.' : '') + (r.from > '1996-01-31' ? ' History starts ' + day(r.from) + '.' : '') : '';
      };
      var drawAll = function () {
        $('cm-tiles').innerHTML = cmTiles(D);
        $('cm-board').innerHTML = cmBoard(D);
        drawChart();
        $('cm-years').innerHTML = cmYears(D);
        $('cm-season').innerHTML = cmSeason(D);
        $('cm-pos').innerHTML = cmPositioning(D);
        $('cm-lists').innerHTML = cmLists(D);
      };
      doc.addEventListener('click', function (e) {
        if (!D || !e.target.closest) return;
        var t = e.target.closest('[data-cm-pick],[data-cm-span],#cm-log,#cm-vs'); if (!t) return;
        if (t.hasAttribute('data-cm-pick')) {
          sc.sym = t.getAttribute('data-cm-pick'); $('cm-sel').value = sc.sym; drawChart();
          if (!t.closest('#s-chart')) { var s = $('s-chart'); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: 'smooth', block: 'start' }); }
          return;
        }
        if (t.hasAttribute('data-cm-span')) { sc.from = t.getAttribute('data-cm-span'); press('data-cm-span', sc.from); }
        else if (t.id === 'cm-log') { sc.log = !sc.log; t.setAttribute('aria-pressed', String(sc.log)); }
        else if (t.id === 'cm-vs') t.setAttribute('aria-pressed', String(t.getAttribute('aria-pressed') !== 'true'));
        drawChart();
      });
      doc.addEventListener('change', function (e) { if (D && e.target && e.target.id === 'cm-sel') { sc.sym = e.target.value; drawChart(); } });
      fetchJson(win, '/data/commodity-monitor.json').then(function (d) {
        D = d;
        var es = cmRow(D, 'ESUSD');
        $('ps-status').innerHTML = 'Closes up to <b>' + day(D.as_of) + '</b>; positioning from the CFTC report of <b>' + day(D.cot_report) + '</b>. ' + ((D.rows || []).length - 2) + ' commodity futures' + (es ? '; the S&amp;P 500 future is ' + pct(es.ret.ytd) + ' this year' : '') + '. Updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.';
        $('cm-sel').innerHTML = (D.rows || []).map(function (r) { return '<option value="' + esc(r.sym) + '"' + (r.sym === sc.sym ? ' selected' : '') + '>' + esc(cmName(r)) + '</option>'; }).join('');
        $('cm-spans').innerHTML = seg('data-cm-span', [['1996', 'Since 1996'], [String(new Date().getUTCFullYear() - 10), '10 years'], [String(new Date().getUTCFullYear() - 5), '5 years'], [String(new Date().getUTCFullYear() - 1), '1 year']], sc.from);
        drawAll();
        $('ps-sources').innerHTML = sourcesHtml(D);
        fetchJson(win, '/data/commodity-monitor/history.json').then(function (h) { H = h; drawChart(); }).catch(function () { $('cm-chart').innerHTML = '<p class="ps-note">The weekly history could not be read.</p>'; });
      }).catch(function (e) { fail(e, 'commodity monitor document'); });
      win.addEventListener('resize', function () { clearTimeout(tmr); tmr = setTimeout(function () { if (D) drawAll(); }, 200); });
    } else if (which === 'forecasts') {
      var E = null, EH = null, map = null, se = { ind: 'NGDP_RPCH', kind: 'all', q: '', limit: 60, area: 'USA', fed: 'ff', spfFrom: 1996, recFrom: 1996 };
      var drawHist = function () {
        var box = $('ef-hist'), r = efRow(E, se.area) || {}, ind = ((E.imf || {}).indicators || []).filter(function (x) { return x.id === se.ind; })[0] || {};
        $('ef-hist-title').textContent = (r.name || se.area) + ': ' + (ind.label || se.ind).toLowerCase();
        if (!EH) { box.innerHTML = '<p class="ps-note">Reading the history…</p>'; return; }
        put('ef-hist', efHistory(EH, E, se.area, se.ind, { width: width(box), height: 240 }));
      };
      var drawTable = function () {
        var t = efTable(E, se.ind, { kind: se.kind, q: se.q, limit: se.limit });
        $('ef-table').innerHTML = t.html;
        $('ef-count').textContent = t.shown < t.n ? 'showing ' + t.shown + ' of ' + t.n : t.n + ' shown';
        $('ef-more').style.display = t.shown < t.n ? '' : 'none';
      };
      var drawFed = function () {
        var box = $('ef-fed'), it = sepItem(E, se.fed) || {};
        put('ef-fed', fedPaths(E, se.fed, { width: width(box), height: 260, keep: 12 }));
        $('ef-fed-table').innerHTML = fedTable(E, se.fed);
        var a = ((E.fed || {}).actual || {})[se.fed];
        $('ef-fed-note').innerHTML = esc(it.label || '') + ': the bright line is the median of the latest projections with its full range shaded; faded lines are the 11 projections before it, darker the older.' + (a ? ' Latest actual: ' + lvl(a.value, 2) + ' (' + esc(a.what) + ', ' + monthYear(a.date) + ').' : '');
      };
      var drawSpf = function () {
        var s = E.spf || {}, b1 = $('ef-spf-ur'), b2 = $('ef-spf-10');
        put('ef-spf-ur', spfChart(s.unemployment, { width: width(b1), height: 220, from: se.spfFrom, label: 'unemployment forecasts against outcomes' }));
        put('ef-spf-10', spfChart(s.ten_year, { width: width(b2), height: 220, from: se.spfFrom, label: '10-year yield forecasts against outcomes' }));
        $('ef-spf-ur-note').innerHTML = missLine(s.unemployment, se.spfFrom);
        $('ef-spf-10-note').innerHTML = missLine(s.ten_year, se.spfFrom);
        var q = function (xs) { return (xs || []).map(function (p) { return [dec(p[0]), p[1]]; }); }, b3 = $('ef-exp'), b4 = $('ef-rec');
        put('ef-exp', lineChart([{ pts: q(s.cpi10), col: COL.orange, w: 1.8, label: 'Inflation, next 10 years' }, { pts: q(s.rgdp10), col: COL.good, w: 1.8, label: 'Growth, next 10 years' }, { pts: q(s.cpi_next4), col: COL.blue, w: 1.2, op: 0.8, label: 'Inflation, a year out' }],
          { width: width(b3), height: 240, fmt: function (v) { return lvl(v, 1); }, from: 1990, label: 'long-run expectations', xfmt: xQuarter }));
        put('ef-rec', lineChart([{ pts: q(s.recession_next_q), col: COL.bad, w: 1.6, label: 'Odds of a fall in output next quarter' }],
          { width: width(b4), height: 200, fmt: function (v) { return lvl(v, 0); }, from: se.recFrom, zero: true, label: 'recession odds', xfmt: xQuarter }));
      };
      var drawAll2 = function () {
        $('ef-tiles').innerHTML = efTiles(E);
        drawTable(); drawHist(); drawFed();
        put('ef-fedlr', fedLongRun(E, { width: width($('ef-fedlr')), height: 220 }));
        drawSpf();
      };
      doc.addEventListener('click', function (e) {
        if (!E || !e.target.closest) return;
        var t = e.target.closest('[data-ef-ind],[data-ef-kind],[data-ef-area],[data-ef-fed],[data-ef-spf],[data-ef-rec],#ef-more'); if (!t) return;
        if (t.hasAttribute('data-ef-ind')) { se.ind = t.getAttribute('data-ef-ind'); press('data-ef-ind', se.ind); drawTable(); drawHist(); }
        else if (t.hasAttribute('data-ef-kind')) { se.kind = t.getAttribute('data-ef-kind'); press('data-ef-kind', se.kind); se.limit = 60; drawTable(); }
        else if (t.hasAttribute('data-ef-area')) { se.area = t.getAttribute('data-ef-area'); drawHist(); var s = $('s-hist'); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: 'smooth', block: 'start' }); }
        else if (t.hasAttribute('data-ef-fed')) { se.fed = t.getAttribute('data-ef-fed'); press('data-ef-fed', se.fed); drawFed(); }
        else if (t.hasAttribute('data-ef-spf')) { se.spfFrom = +t.getAttribute('data-ef-spf'); press('data-ef-spf', String(se.spfFrom)); drawSpf(); }
        else if (t.hasAttribute('data-ef-rec')) { se.recFrom = +t.getAttribute('data-ef-rec'); press('data-ef-rec', String(se.recFrom)); drawSpf(); }
        else if (t.id === 'ef-more') { se.limit += 120; drawTable(); }
      });
      doc.addEventListener('input', function (e) { if (E && e.target && e.target.id === 'ef-q') { se.q = e.target.value; drawTable(); } });
      fetchJson(win, '/data/econ-forecasts.json').then(function (d) {
        E = d;
        var im = E.imf || {};
        $('ps-status').innerHTML = 'IMF outlook first seen <b>' + day(im.vintage_first_seen) + '</b> (' + (im.rows || []).filter(function (r) { return r.kind === 'country'; }).length + ' economies); Fed projections up to <b>' + day((lastOf((sepItem(E, 'ff') || {}).paths) || [])[0]) + '</b>; forecasters\' survey ' + esc(String((E.spf || {}).latest_survey || '–').replace('-', ' ')) + '. Updated ' + esc(String(E.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.';
        $('ef-inds').innerHTML = seg('data-ef-ind', (im.indicators || []).map(function (x) { return [x.id, x.label]; }), se.ind);
        $('ef-kinds').innerHTML = seg('data-ef-kind', [['all', 'Everything'], ['countries', 'Countries'], ['groups', 'Groups']], se.kind);
        $('ef-feds').innerHTML = seg('data-ef-fed', (((E.fed || {}).series) || []).map(function (s) { return [s.key, s.label]; }), se.fed);
        $('ef-spfs').innerHTML = seg('data-ef-spf', [['1970', 'Since 1970'], ['1996', 'Since 1996'], ['2010', 'Since 2010']], String(se.spfFrom));
        $('ef-recs').innerHTML = seg('data-ef-rec', [['1968', 'Since 1968'], ['1996', 'Since 1996'], ['2015', 'Since 2015']], String(se.recFrom));
        drawAll2();
        $('ps-sources').innerHTML = sourcesHtml(E);
        if (win.JHWorldMap && $('ef-map')) { try { map = win.JHWorldMap.mount($('ef-map'), efMapModel(E)); } catch (err) { $('ef-map').innerHTML = ''; } }
        fetchJson(win, '/data/econ-forecasts/history.json').then(function (h) { EH = h; drawHist(); }).catch(function () { $('ef-hist').innerHTML = '<p class="ps-note">The history could not be read.</p>'; });
      }).catch(function (e) { fail(e, 'economic forecasts document'); });
      doc.addEventListener('click', function (e) {   // a click on a country in the map's sheet or table draws its history
        var t = e.target.closest && e.target.closest('#ef-map [data-iso]');
        if (t && E && efRow(E, t.getAttribute('data-iso'))) { se.area = t.getAttribute('data-iso'); drawHist(); }
      });
      win.addEventListener('resize', function () { clearTimeout(tmr); tmr = setTimeout(function () { if (E) drawAll2(); }, 200); });
    }
  }

  return { VERSION: VERSION, heat: heat, dec: dec, niceTicks: niceTicks, lineChart: lineChart, readout: readout, yearBars: yearBars, ordinal: ordinal,
           cmTiles: cmTiles, cmBoard: cmBoard, cmYears: cmYears, cmSeason: cmSeason, cmPositioning: cmPositioning, cmLists: cmLists,
           efTiles: efTiles, efTable: efTable, efHistory: efHistory, fedPaths: fedPaths, fedTable: fedTable, fedLongRun: fedLongRun, spfChart: spfChart, missLine: missLine, efMapModel: efMapModel,
           mount: mount };
});
