/* jh-pro-screens.js 1.0.0: four screens professional platforms keep on their front page, over JustHodl's own engines.
 *
 * Khalid, 2026-12-13: "Do deep research and add any popular features that are missing from my system from bloomberg or
 * other high end charting and financial platform"
 *
 *   asset-returns.html  justhodl-asset-returns: every asset class over 1 day to 10 years, best and worst, the calendar
 *                       years since 1996 ranked (Bloomberg TRAY / MRR, the returns grids of market dashboards);
 *   fx-matrix.html      justhodl-asset-returns: cross rates, moves between the most traded currencies, a strength
 *                       ranking, every currency against the dollar since 1996 (Bloomberg WCRS / FXC / the cross grid);
 *   index-movers.html   justhodl-index-movers: which members moved the S&P 500, the Dow and the Russell 2000, in
 *                       index points (Bloomberg MOV / IMAP);
 *   corp-calendar.html  justhodl-corp-calendar: dividends going ex, splits, IPOs and earnings day by day.
 *
 * Every list puts the S&P 500 (or the dollar on the currency page) first, then the leaders.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHProScreens = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var COL = { good: '#5cc8a8', bad: '#e07a6a', line: '#e8e2d4', grid: '#2B2820', acc: '#F0B429', blue: '#8fb3e8' };
  var GROUP_COL = { 'US stocks': '#F0B429', 'Style and factors': '#d9b45a', 'US sectors': '#c9a24a', 'World stocks': '#8fb3e8', 'Bonds': '#5cc8a8',
                    'Commodities': '#e09a5a', 'Real estate': '#b58fe0', 'Currencies': '#9aa6b5', 'Crypto': '#e07ab5', 'Volatility': '#8a836f' };

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function day(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function shortDay(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) : '–'; }
  function weekday(d) { return ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'][new Date(d + 'T12:00:00Z').getUTCDay()]; }
  function sgn(v) { return v > 0 ? '+' : v < 0 ? '−' : ''; }
  function pct(v, d) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(d == null ? 1 : d) + '%' : '–'; }
  function pts(v) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(Math.abs(v) >= 100 ? 0 : 1) : '–'; }
  function cls(v) { return !isNum(v) ? 'ps-dim' : v > 0 ? 'ps-good' : v < 0 ? 'ps-bad' : ''; }
  function num(v, dd) {
    if (!isNum(v)) return '–';
    var a = Math.abs(v), d = dd != null ? dd : a >= 1000 ? 0 : a >= 100 ? 1 : a >= 1 ? 2 : 4;
    return v.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
  }
  function money(v) {
    if (!isNum(v)) return '–';
    var a = Math.abs(v);
    return a >= 1e12 ? '$' + (v / 1e12).toFixed(2) + 'T' : a >= 1e9 ? '$' + (v / 1e9).toFixed(1) + 'B' : a >= 1e6 ? '$' + (v / 1e6).toFixed(0) + 'M' : '$' + num(v, 0);
  }
  /* heat colour for a return: green up, red down, stronger with size against `scale` */
  function heat(v, scale) {
    if (!isNum(v)) return '';
    var k = Math.min(1, Math.abs(v) / (scale || 10)), a = (0.15 + 0.75 * k).toFixed(2);
    var ink = a < 0.5 ? ';color:var(--txt)' : '';
    return (v >= 0 ? 'background:rgba(31,164,99,' + a + ')' : 'background:rgba(209,67,47,' + a + ')') + ink;
  }
  var SCALE = { '1d': 2, '1w': 4, '1m': 8, '3m': 12, '6m': 18, 'ytd': 20, '1y': 25, '3y': 15, '5y': 12, '10y': 10 };

  function spark(vals, w, h) {
    vals = (vals || []).filter(isNum);
    if (vals.length < 2) return '';
    w = w || 110; h = h || 24;
    var lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals), rg = hi - lo || 1;
    var d = vals.map(function (v, i) { return (i ? 'L' : 'M') + (i * (w - 2) / (vals.length - 1) + 1).toFixed(1) + ' ' + (h - 2 - (v - lo) / rg * (h - 4)).toFixed(1); }).join('');
    var up = vals[vals.length - 1] >= vals[0];
    return '<svg class="ps-spark" width="' + w + '" height="' + h + '" viewBox="0 0 ' + w + ' ' + h + '" aria-hidden="true"><path d="' + d + '" fill="none" stroke="' + (up ? COL.good : COL.bad) + '" stroke-width="1.3"/></svg>';
  }

  /* A monthly line (log scale when every value is positive) with the change from a year before as bars below. */
  function longSvg(m, yc, opt) {
    opt = opt || {};
    var from = opt.from || '0000';
    m = (m || []).filter(function (p) { return p[0] >= from && isNum(p[1]); });
    yc = (yc || []).filter(function (p) { return p[0] >= from && isNum(p[1]); });
    if (m.length < 3) return '<p class="ps-note">No monthly history.</p>';
    var W = Math.max(320, opt.width || 900), H1 = 230, H2 = 110, L = 56, R = 16, T = 14, G = 26, B = 22, H = T + H1 + G + H2 + B, w = W - L - R;
    var months = m.map(function (p) { return p[0]; });
    var n = months.length, x = function (i) { return L + (n === 1 ? 0 : i * w / (n - 1)); };
    var logk = m.every(function (p) { return p[1] > 0; }) && !opt.linear;
    var tv = function (v) { return logk ? Math.log(v) : v; };
    var vs = m.map(function (p) { return tv(p[1]); }), lo = Math.min.apply(null, vs), hi = Math.max.apply(null, vs), rg = hi - lo || 1;
    var y = function (v) { return T + H1 - (tv(v) - lo) / rg * H1; };
    var s = '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="' + esc(opt.label || 'history') + '">';
    for (var k = 0; k <= 4; k++) {
      var gv = logk ? Math.exp(lo + rg * k / 4) : lo + rg * k / 4, gy = T + H1 - H1 * k / 4;
      s += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + gy.toFixed(1) + '" y2="' + gy.toFixed(1) + '" stroke="' + COL.grid + '"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (gy + 4).toFixed(1) + '" text-anchor="end">' + esc(num(gv)) + '</text>';
    }
    var lastY = null;
    months.forEach(function (mo, i) {
      var yr = mo.slice(0, 4);
      if (yr !== lastY && mo.slice(5, 7) === '01' && (+yr % (n > 200 ? 4 : n > 80 ? 2 : 1) === 0)) {
        s += '<line x1="' + x(i).toFixed(1) + '" x2="' + x(i).toFixed(1) + '" y1="' + T + '" y2="' + (H - B) + '" stroke="' + COL.grid + '" stroke-dasharray="2 4"/><text class="ps-ax" x="' + x(i).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="middle">' + yr + '</text>';
      }
      lastY = yr;
    });
    s += '<path d="' + m.map(function (p, i) { return (i ? 'L' : 'M') + x(i).toFixed(1) + ' ' + y(p[1]).toFixed(1); }).join('') + '" fill="none" stroke="' + (opt.color || COL.line) + '" stroke-width="1.6"/>';
    var lp = m[m.length - 1];
    s += '<text class="ps-val" x="' + (W - R) + '" y="' + Math.max(T + 10, y(lp[1]) - 6).toFixed(1) + '" text-anchor="end">' + esc(num(lp[1])) + '</text>';
    // year change bars
    var top2 = T + H1 + G, byM = {};
    yc.forEach(function (p) { byM[p[0]] = p[1]; });
    var yv = yc.map(function (p) { return p[1]; }), ymax = Math.max(5, Math.max.apply(null, yv.map(Math.abs).concat([0])));
    var y0 = top2 + H2 / 2, bw = Math.max(1, w / n - 0.6);
    s += '<text class="ps-ax" x="' + L + '" y="' + (top2 - 8) + '">change from a year before</text>';
    s += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y0 + '" y2="' + y0 + '" stroke="' + COL.grid + '"/>';
    s += '<text class="ps-ax" x="' + (L - 6) + '" y="' + (top2 + 8) + '" text-anchor="end">' + pct(ymax, 0) + '</text><text class="ps-ax" x="' + (L - 6) + '" y="' + (top2 + H2) + '" text-anchor="end">' + pct(-ymax, 0) + '</text>';
    months.forEach(function (mo, i) {
      var v = byM[mo]; if (!isNum(v)) return;
      var h = Math.abs(v) / ymax * (H2 / 2);
      s += '<rect x="' + (x(i) - bw / 2).toFixed(1) + '" y="' + (v >= 0 ? y0 - h : y0).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.max(0.5, h).toFixed(1) + '" fill="' + (v >= 0 ? COL.good : COL.bad) + '"/>';
    });
    var lyc = yc[yc.length - 1];
    if (lyc) s += '<text class="ps-val" x="' + (W - R) + '" y="' + (top2 + 10) + '" text-anchor="end">' + esc(pct(lyc[1])) + ' (' + esc(MONTHS[+lyc[0].slice(5, 7) - 1] + ' ' + lyc[0].slice(0, 4)) + ')</text>';
    return s + '</svg>';
  }

  function spanButtons(attr, cur) {
    var spans = [['0000', 'Since 1996'], ['2016-12', '10 years'], ['2021-12', '5 years'], ['2023-12', '3 years'], ['2025-12', '1 year']];
    return spans.map(function (p) { return '<button type="button" class="ps-btn" ' + attr + '="' + p[0] + '" aria-pressed="' + (cur === p[0]) + '">' + p[1] + '</button>'; }).join('');
  }

  /* ------------------------------------------------------------------ cross-asset returns */

  function assetOrder(D, sortBy, group) {
    var rows = (D.assets || []).filter(function (a) { return !group || group === 'all' || a.group === group; });
    var spx = rows.filter(function (a) { return a.sym === 'SPY'; });
    var rest = rows.filter(function (a) { return a.sym !== 'SPY'; });
    if (sortBy && sortBy !== 'default') {
      rest.sort(function (a, b) {
        var av = sortBy === 'from_high' || sortBy === 'vs200' || sortBy === 'vol' ? a[sortBy] : (a.ret || {})[sortBy];
        var bv = sortBy === 'from_high' || sortBy === 'vs200' || sortBy === 'vol' ? b[sortBy] : (b.ret || {})[sortBy];
        return (isNum(bv) ? bv : -1e9) - (isNum(av) ? av : -1e9);
      });
    }
    return spx.concat(rest);
  }

  function returnsTable(D, sortBy, group) {
    var P = (D.periods || []).map(function (p) { return p.id; });
    var lab = { '1d': '1D', '1w': '1W', '1m': '1M', '3m': '3M', '6m': '6M', 'ytd': 'YTD', '1y': '1Y', '3y': '3Y/yr', '5y': '5Y/yr', '10y': '10Y/yr' };
    var h = '<table class="ps-t"><thead><tr><th class="l">Asset</th><th class="l">Class</th><th>Last</th>';
    P.forEach(function (p) { h += '<th class="ps-sort' + (sortBy === p ? ' ps-on' : '') + '" data-ar-sort="' + p + '" title="sort by ' + p + '">' + lab[p] + '</th>'; });
    h += '<th class="ps-sort' + (sortBy === 'from_high' ? ' ps-on' : '') + '" data-ar-sort="from_high">From high</th><th class="ps-sort' + (sortBy === 'vs200' ? ' ps-on' : '') + '" data-ar-sort="vs200">vs 200d</th><th class="ps-sort' + (sortBy === 'vol' ? ' ps-on' : '') + '" data-ar-sort="vol">Vol</th><th>6 months</th></tr></thead><tbody>';
    assetOrder(D, sortBy, group).forEach(function (a) {
      var r = a.ret || {};
      h += '<tr' + (a.sym === 'SPY' ? ' class="ps-pin"' : '') + '><td class="l"><button type="button" class="ps-name" data-ar-asset="' + esc(a.sym) + '">' + esc(a.name) + '</button><span class="ps-sym">' + esc(a.sym) + (a.basis === 'total return' ? ' · TR' : '') + '</span>' + (a.stale ? ' <span class="ps-chip">stale</span>' : '') + '</td>';
      h += '<td class="l" style="color:' + (GROUP_COL[a.group] || '#b5ad99') + '">' + esc(a.group) + '</td><td>' + num(a.last) + '</td>';
      P.forEach(function (p) { var v = r[p]; h += isNum(v) ? '<td class="ps-h" style="' + heat(v, SCALE[p]) + '">' + pct(v) + '</td>' : '<td class="ps-dim">–</td>'; });
      h += '<td class="' + cls(a.from_high) + '">' + pct(a.from_high) + '</td><td class="' + cls(a.vs200) + '">' + pct(a.vs200) + '</td><td>' + (isNum(a.vol) ? a.vol.toFixed(1) + '%' : '–') + '</td><td>' + spark(a.spark) + '</td></tr>';
    });
    return h + '</tbody></table>';
  }

  function leadersHtml(D, period) {
    var L = (D.leaders || {})[period];
    if (!L) return '';
    var name = {}; (D.assets || []).forEach(function (a) { name[a.sym] = a.name; });
    var block = function (title, list) {
      return '<div class="ps-list"><div class="ps-tl">' + esc(title) + '</div>' + list.map(function (p) { return '<div><span>' + esc(name[p[0]] || p[0]) + '</span><b class="' + cls(p[1]) + '">' + pct(p[1]) + '</b></div>'; }).join('') + '</div>';
    };
    return '<div class="ps-lists">' + block('Best', L.top) + block('Worst', L.bottom) + '</div>';
  }

  /* The calendar-year table: each year's column holds the asset classes ranked best to worst. */
  function quiltHtml(D, mode) {
    var Q = D.quilt || {}, years = Q.years || [], rows = Q.rows || [];
    if (!years.length) return '<p class="ps-note">No yearly returns yet.</p>';
    var byS = {}; rows.forEach(function (r) { byS[r.sym] = r; });
    var gOf = {}; (D.assets || []).forEach(function (a) { gOf[a.sym] = a.group; });
    if (mode === 'asset') {
      var h = '<table class="ps-t"><thead><tr><th class="l">Asset</th>' + years.map(function (y) { return '<th>' + y.slice(2) + '</th>'; }).join('') + '<th>Yearly since</th></tr></thead><tbody>';
      rows.forEach(function (r) {
        h += '<tr' + (r.sym === 'SPY' ? ' class="ps-pin"' : '') + '><td class="l">' + esc(r.name) + (r.carried_to ? ' <span class="ps-sym" title="years to ' + esc(r.carried_to) + ' follow ' + esc(r.with) + '">*</span>' : '') + '</td>';
        years.forEach(function (y) { var v = r.years[y]; h += isNum(v) ? '<td class="ps-h" style="' + heat(v, 30) + '">' + Math.round(v) + '</td>' : '<td class="ps-dim">·</td>'; });
        h += '<td class="' + cls(r.ann && r.ann.pct) + '">' + (r.ann ? pct(r.ann.pct) + ' <span class="ps-sym">' + esc(r.ann.since) + '</span>' : '–') + '</td></tr>';
      });
      return '<div class="ps-scroll">' + h + '</tbody></table></div>';
    }
    var maxN = 0; years.forEach(function (y) { maxN = Math.max(maxN, (Q.ranks[y] || []).length); });
    var g = '<div class="ps-scroll" style="padding:6px"><div class="ps-quilt" style="grid-template-columns:repeat(' + years.length + ',minmax(58px,1fr));min-width:' + (years.length * 62) + 'px">';
    years.forEach(function (y) { g += '<div class="ps-qh">' + y + '</div>'; });
    for (var i = 0; i < maxN; i++) {
      years.forEach(function (y) {
        var s = (Q.ranks[y] || [])[i];
        if (!s) { g += '<div class="ps-qe"></div>'; return; }
        var r = byS[s], v = r.years[y];
        g += '<div style="background:' + (GROUP_COL[gOf[s]] || '#9aa6b5') + (s === 'SPY' ? ';outline:2px solid #e8e2d4;outline-offset:-2px' : '') + '" title="' + esc(r.name + ' ' + y + ': ' + pct(v)) + '">' + esc(s.replace('^', '')) + '<br>' + pct(v, 0) + '</div>';
      });
    }
    return g + '</div></div>';
  }

  function firstYear(m, from) {
    m = m || [];
    var a = String((m[0] || [''])[0]), y0 = /-12$/.test(a) && m.length > 1 ? String(m[1][0]).slice(0, 4) : a.slice(0, 4);
    if (from && from !== '0000') { var f = /-12$/.test(from) ? String(+from.slice(0, 4) + 1) : String(from).slice(0, 4); if (f > y0) return f; }
    return y0;
  }

  function arStatus(D) {
    var n = (D.assets || []).length, tr = (D.assets || []).filter(function (a) { return a.basis === 'total return'; }).length;
    var crypto = D.stocks_as_of && D.as_of && D.as_of > D.stocks_as_of;
    return 'Closes up to <b>' + day(D.stocks_as_of || D.as_of) + '</b>' + (crypto ? ' (crypto and currencies to ' + day(D.as_of) + ')' : '') + '. ' + n + ' assets; ' + tr + ' funds counted with dividends reinvested (marked TR). Updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.' +
      ((D.missing || []).length ? ' Not served this run: ' + esc(D.missing.join(', ')) + '.' : '');
  }

  function sourcesHtml(D) {
    var src = D.sources || (D.source ? [D.source] : []);
    return '<ul class="ps-fine">' + (D.notes || []).map(function (n) { return '<li>' + esc(n) + '</li>'; }).join('') + '</ul>' +
      src.map(function (s) { return '<p class="ps-credit">Source: <a href="' + esc(s.url) + '" target="_blank" rel="noopener">' + esc(s.name) + '</a>' + (s.note ? ' · ' + esc(s.note) : '') + '</p>'; }).join('');
  }

  /* ------------------------------------------------------------------ currency matrix */

  function strengthBars(F, period) {
    var list = (F.rank || {})[period] || [];
    if (!list.length) return '<p class="ps-note">No ranking for this period.</p>';
    var name = {}; (F.currencies || []).forEach(function (c) { name[c.ccy] = c.name; });
    var mx = Math.max.apply(null, list.map(function (p) { return Math.abs(p[1]); }).concat([0.5]));
    var h = '<div class="ps-bars">';
    list.forEach(function (p) {
      var v = p[1], wd = Math.abs(v) / mx * 50;
      h += '<span class="ps-bn' + (p[0] === 'USD' ? ' ps-me' : '') + '">' + esc(p[0]) + ' <span class="ps-sym">' + esc(name[p[0]] || '') + '</span></span><span class="ps-track"><b></b><i style="' + (v >= 0 ? 'left:50%' : 'left:' + (50 - wd).toFixed(2) + '%') + ';width:' + wd.toFixed(2) + '%;background:' + (v >= 0 ? COL.good : COL.bad) + '"></i></span><span class="ps-bv ' + cls(v) + '">' + pct(v, 2) + '</span>';
    });
    return h + '</div>';
  }

  function matrixHtml(F, mode) {
    var M = F.matrix || {}, cc = M.ccys || [];
    if (!cc.length) return '';
    var grid = mode === 'rates' ? M.rates : (M.moves || {})[mode];
    if (!grid) return '<p class="ps-note">No moves for this period.</p>';
    var h = '<table class="ps-t"><thead><tr><th class="l">' + (mode === 'rates' ? 'One unit of' : 'Move of') + '</th>' + cc.map(function (c) { return '<th>' + esc(c) + '</th>'; }).join('') + '</tr></thead><tbody>';
    cc.forEach(function (a, i) {
      h += '<tr' + (a === 'USD' ? ' class="ps-pin"' : '') + '><td class="l"><b>' + esc(a) + '</b></td>';
      cc.forEach(function (b, j) {
        var v = grid[i][j];
        if (i === j || !isNum(v)) { h += '<td class="ps-dim">·</td>'; return; }
        h += mode === 'rates' ? '<td>' + num(v) + '</td>' : '<td class="ps-h" style="' + heat(v, SCALE[mode] || 5) + '">' + pct(v, Math.abs(v) < 10 ? 2 : 1) + '</td>';
      });
      h += '</tr>';
    });
    return '<div class="ps-scroll">' + h + '</tbody></table></div>';
  }

  function currencyTable(F) {
    var P = F.periods || [];
    var h = '<table class="ps-t"><thead><tr><th class="l">Currency</th><th class="l">Region</th><th>Per dollar</th><th>In dollars</th>' + P.map(function (p) { return '<th>' + p.toUpperCase() + '</th>'; }).join('') + '<th>From 1y high</th><th>Vol</th><th>6 months</th></tr></thead><tbody>';
    (F.currencies || []).forEach(function (c) {
      var r = c.vs_usd || {};
      h += '<tr' + (c.ccy === 'USD' ? ' class="ps-pin"' : '') + '><td class="l"><button type="button" class="ps-name" data-fx-ccy="' + esc(c.ccy) + '">' + esc(c.ccy) + '</button><span class="ps-sym">' + esc(c.name) + '</span>' + (c.stale ? ' <span class="ps-chip">stale</span>' : '') + '</td><td class="l ps-dim">' + esc(c.region) + '</td>';
      h += '<td>' + num(c.per_usd) + '</td><td>' + num(c.usd) + '</td>';
      P.forEach(function (p) { var v = r[p]; h += c.ccy === 'USD' ? '<td class="ps-dim">·</td>' : isNum(v) ? '<td class="ps-h" style="' + heat(v, SCALE[p] || 5) + '">' + pct(v) + '</td>' : '<td class="ps-dim">–</td>'; });
      h += '<td class="' + cls(c.from_high) + '">' + pct(c.from_high) + '</td><td>' + (isNum(c.vol) ? c.vol.toFixed(1) + '%' : '–') + '</td><td>' + spark(c.spark) + '</td></tr>';
    });
    return h + '</tbody></table>';
  }

  /* ------------------------------------------------------------------ index movers */

  function ixById(M, id) { return (M.indexes || []).filter(function (x) { return x.id === id; })[0] || null; }

  function moverTiles(ix, period) {
    var p = ix && ix.periods && ix.periods[period];
    if (!p) return '<p class="ps-note">' + esc((ix && ix.error) || 'No reading for this period.') + '</p>';
    var t = function (l, v, s, c) { return '<div class="ps-tile"><div class="ps-tl">' + esc(l) + '</div><div class="ps-tv ' + (c || '') + '">' + v + '</div><div class="ps-ts">' + s + '</div></div>'; };
    return '<div class="ps-tiles">' +
      t(ix.name, pts(p.change_pts) + ' pts', pct(p.change_pct, 2) + ' · ' + num(p.level_start) + ' → ' + num(ix.level) + ' (' + shortDay(p.start) + ' to ' + shortDay(ix.date) + ')', cls(p.change_pts)) +
      t('Members rose / fell', p.up + ' / ' + p.down, 'of ' + p.n + ' members with a price', p.up > p.down ? 'ps-good' : p.up < p.down ? 'ps-bad' : '') +
      t('Ten biggest movers', isNum(p.top10_share) ? Math.round(p.top10_share) + '%' : '–', 'of the index move came from the ten members that moved it most') +
      t('Members explain', isNum(p.explained) ? Math.round(p.explained) + '%' : '–', 'of the index move (' + pts(p.members_pts) + ' pts summed over members)') + '</div>';
  }

  function moverBars(ix, period, n) {
    var p = ix && ix.periods && ix.periods[period];
    if (!p) return '';
    var list = (p.top || []).slice(0, n || 12).concat((p.bottom || []).slice(0, n || 12).reverse());
    var mx = Math.max.apply(null, list.map(function (x) { return Math.abs(x.pts); }).concat([0.1]));
    var h = '<div class="ps-bars">';
    list.forEach(function (x) {
      var wd = Math.abs(x.pts) / mx * 50;
      h += '<span class="ps-bn" title="' + esc(x.name) + '">' + esc(x.t) + ' <span class="ps-sym">' + esc(x.name || '') + '</span></span><span class="ps-track"><b></b><i style="' + (x.pts >= 0 ? 'left:50%' : 'left:' + (50 - wd).toFixed(2) + '%') + ';width:' + wd.toFixed(2) + '%;background:' + (x.pts >= 0 ? COL.good : COL.bad) + '"></i></span><span class="ps-bv ' + cls(x.pts) + '">' + pts(x.pts) + '</span>';
    });
    return h + '</div>';
  }

  function sectorBars(ix, period) {
    var p = ix && ix.periods && ix.periods[period];
    if (!p || !(p.sectors || []).length) return '';
    var mx = Math.max.apply(null, p.sectors.map(function (s) { return Math.abs(s.pts); }).concat([0.1]));
    var h = '<div class="ps-bars">';
    p.sectors.forEach(function (s) {
      var wd = Math.abs(s.pts) / mx * 50;
      h += '<span class="ps-bn">' + esc(s.group) + ' <span class="ps-sym">' + s.up + '↑ ' + s.down + '↓</span></span><span class="ps-track"><b></b><i style="' + (s.pts >= 0 ? 'left:50%' : 'left:' + (50 - wd).toFixed(2) + '%') + ';width:' + wd.toFixed(2) + '%;background:' + (s.pts >= 0 ? COL.good : COL.bad) + '"></i></span><span class="ps-bv ' + cls(s.pts) + '">' + pts(s.pts) + '</span>';
    });
    return h + '</div>';
  }

  function moverTable(ix, period, filter) {
    var p = ix && ix.periods && ix.periods[period];
    if (!p) return '';
    var mem = ix.members || {}, q = (filter || '').trim().toUpperCase();
    var rows = (p.all || []).filter(function (r) { if (!q) return true; var m = mem[r[0]] || []; return r[0].indexOf(q) >= 0 || String(m[0] || '').toUpperCase().indexOf(q) >= 0 || String(m[1] || '').toUpperCase().indexOf(q) >= 0; });
    var h = '<table class="ps-t"><thead><tr><th>#</th><th class="l">Member</th><th class="l">Sector</th><th>Points</th><th>Return</th><th></th></tr></thead><tbody>';
    rows.forEach(function (r, i) {
      var m = mem[r[0]] || [];
      h += '<tr><td class="ps-dim">' + (i + 1) + '</td><td class="l"><a href="/chart.html#s=' + encodeURIComponent(r[0]) + '" style="color:var(--txt);text-decoration:none">' + esc(r[0]) + '</a><span class="ps-sym">' + esc(m[0] || '') + '</span></td><td class="l ps-dim">' + esc(m[1] || '') + '</td><td class="' + cls(r[1]) + '">' + pts(r[1]) + '</td><td class="ps-h" style="' + heat(r[2], SCALE[period] || 5) + '">' + pct(r[2]) + '</td><td></td></tr>';
    });
    return '<div class="ps-scroll" style="max-height:560px">' + h + '</tbody></table></div><p class="ps-fine">' + rows.length + ' members, biggest lift first.</p>';
  }

  function moverHistory(H, id) {
    var days = ((H && H.days) || []).filter(function (d) { return d[id]; }).slice(-30).reverse();
    if (!days.length) return '<p class="ps-note">The daily record starts with the first run and grows one line a session.</p>';
    var h = '<table class="ps-t"><thead><tr><th class="l">Session</th><th>Points</th><th>Change</th><th>Up / down</th><th class="l">Biggest lifts</th><th class="l">Biggest drags</th></tr></thead><tbody>';
    days.forEach(function (d) {
      var x = d[id];
      h += '<tr><td class="l">' + esc(day(d.date)) + '</td><td class="' + cls(x.pts) + '">' + pts(x.pts) + '</td><td class="' + cls(x.pct) + '">' + pct(x.pct, 2) + '</td><td>' + x.up + ' / ' + x.down + '</td><td class="l">' + (x.top || []).map(function (p) { return esc(p[0]) + ' <span class="ps-good">' + pts(p[1]) + '</span>'; }).join(', ') + '</td><td class="l">' + (x.bottom || []).map(function (p) { return esc(p[0]) + ' <span class="ps-bad">' + pts(p[1]) + '</span>'; }).join(', ') + '</td></tr>';
    });
    return '<div class="ps-scroll">' + h + '</tbody></table></div><p class="ps-fine">Kept since ' + esc(day(H.since)) + '; members\' past weights are not published for free, so the record grows from the first run.</p>';
  }

  /* ------------------------------------------------------------------ corporate events calendar */

  function calFilter(rows, spOnly, q) {
    q = (q || '').trim().toUpperCase();
    return rows.filter(function (r) {
      if (spOnly && !r.sp) return false;
      if (!q) return true;
      return String(r.t || '').toUpperCase().indexOf(q) >= 0 || String(r.name || '').toUpperCase().indexOf(q) >= 0;
    });
  }

  function calDays(C, kind, spOnly, q, today) {
    var days = C[kind] || [];
    var out = '';
    var shown = 0;
    days.forEach(function (d) {
      var rows = calFilter(d.rows, spOnly, q);
      if (!rows.length) return;
      shown += rows.length;
      var past = today && d.date < today;
      out += '<div class="ps-day"' + (past ? ' style="opacity:.7"' : '') + '><h3>' + esc(weekday(d.date) + ', ' + day(d.date)) + '<span>' + rows.length + (kind === 'dividends' ? ' going ex' : kind === 'earnings' ? ' reporting' : '') + (past ? ' · past' : d.date === today ? ' · today' : '') + '</span></h3><div class="ps-scroll">' + calTable(kind, rows) + '</div></div>';
    });
    return { html: out || '<p class="ps-note">Nothing matches.</p>', n: shown };
  }

  function calTable(kind, rows) {
    var h = '<table class="ps-t"><thead><tr>';
    var nm = function (r) { return '<td class="l"><a href="/chart.html#s=' + encodeURIComponent(r.t || '') + '" style="color:var(--txt);text-decoration:none">' + esc(r.t || '–') + '</a>' + (r.sp ? ' <span class="ps-chip" title="S&amp;P 500 member">S&amp;P</span>' : '') + '<span class="ps-sym">' + esc(r.name || '') + '</span></td>'; };
    if (kind === 'dividends') {
      h += '<th class="l">Company</th><th class="l">Sector</th><th>Size</th><th>Payment</th><th>Yield</th><th class="l">How often</th><th>Record</th><th>Paid</th><th>Declared</th></tr></thead><tbody>';
      rows.forEach(function (r) { h += '<tr>' + nm(r) + '<td class="l ps-dim">' + esc(r.sector || (r.kind === 'etf' ? 'Fund' : '')) + '</td><td>' + money(r.mcap) + '</td><td>$' + num(r.amt, r.amt < 1 ? 4 : 2) + '</td><td>' + (r.special ? '<span class="ps-chip" title="Much larger than its usual payments">special</span> ' + (isNum(r.pay_pct) ? r.pay_pct.toFixed(2) + '% of price' : '') : isNum(r.yield) ? r.yield.toFixed(2) + '%' : '–') + '</td><td class="l ps-dim">' + esc(r.freq || '') + '</td><td>' + esc(shortDay(r.rec)) + '</td><td>' + esc(shortDay(r.pay)) + '</td><td>' + esc(shortDay(r.decl)) + '</td></tr>'; });
    } else if (kind === 'earnings') {
      h += '<th class="l">Company</th><th class="l">Sector</th><th>Size</th><th>EPS expected</th><th>EPS reported</th><th>Sales expected</th><th>Sales reported</th></tr></thead><tbody>';
      rows.forEach(function (r) {
        var beat = isNum(r.eps) && isNum(r.eps_est) ? (r.eps >= r.eps_est ? 'ps-good' : 'ps-bad') : '';
        h += '<tr>' + nm(r) + '<td class="l ps-dim">' + esc(r.sector || '') + '</td><td>' + money(r.mcap) + '</td><td>' + num(r.eps_est, 2) + '</td><td class="' + beat + '">' + num(r.eps, 2) + '</td><td>' + money(r.rev_est) + '</td><td>' + money(r.rev) + '</td></tr>';
      });
    } else if (kind === 'splits') {
      h += '<th class="l">Company</th><th class="l">Sector</th><th>Size</th><th>Split</th><th class="l">Kind</th></tr></thead><tbody>';
      rows.forEach(function (r) { h += '<tr>' + nm(r) + '<td class="l ps-dim">' + esc(r.sector || '') + '</td><td>' + money(r.mcap) + '</td><td class="' + (r.reverse ? 'ps-bad' : 'ps-good') + '">' + esc(r.ratio || '–') + '</td><td class="l ps-dim">' + (r.reverse ? 'reverse split' : 'split') + '</td></tr>'; });
    } else {
      h += '<th class="l">Company</th><th class="l">Exchange</th><th>Price range</th><th>Shares</th><th>Deal size</th><th class="l">Status</th></tr></thead><tbody>';
      rows.forEach(function (r) { h += '<tr>' + nm(r) + '<td class="l">' + esc(r.exchange || '') + '</td><td>' + esc(r.range || '–') + '</td><td>' + (isNum(r.shares) ? num(r.shares, 0) : '–') + '</td><td>' + money(r.size) + '</td><td class="l ps-dim">' + esc(r.status || '') + '</td></tr>'; });
    }
    return h + '</tbody></table>';
  }

  function calHighlights(C) {
    var H = C.highlights || {}, cnt = C.counts || {};
    var list = function (title, rows, f) { return '<div class="ps-list"><div class="ps-tl">' + esc(title) + '</div>' + (rows.length ? rows.slice(0, 12).map(f).join('') : '<div class="ps-dim">none</div>') + '</div>'; };
    return '<div class="ps-tiles">' +
      ['dividends', 'earnings', 'splits', 'ipos'].map(function (k) { var lab = { dividends: 'Dividends going ex', earnings: 'Earnings reports', splits: 'Stock splits', ipos: 'IPOs' }[k]; return '<div class="ps-tile"><div class="ps-tl">' + lab + '</div><div class="ps-tv">' + (cnt[k] || 0) + '</div><div class="ps-ts">' + (k === 'dividends' ? (cnt.sp_dividends_this_week || 0) + ' S&amp;P 500 members go ex in the next 7 days' : k === 'earnings' ? (cnt.sp_earnings || 0) + ' S&amp;P 500 members report' : k === 'splits' ? (H.reverse_splits || []).length + ' reverse splits' : 'pricing or listing') + '</div></div>'; }).join('') + '</div>' +
      '<div class="ps-lists">' +
      list('S&P 500 going ex this week', H.sp_ex_this_week || [], function (p) { return '<div><span>' + esc(p[0]) + ' <span class="ps-sym">' + esc(shortDay(p[1])) + '</span></span><b>$' + num(p[2], 2) + (isNum(p[3]) ? ' · ' + p[3].toFixed(1) + '%' : '') + '</b></div>'; }) +
      list('Highest yields ahead ($2B+ companies)', H.top_yield || [], function (p) { return '<div><span>' + esc(p[0]) + ' <span class="ps-sym">' + esc(shortDay(p[1])) + '</span></span><b>' + (isNum(p[3]) ? p[3].toFixed(1) + '%' : '–') + '</b></div>'; }) +
      ((H.specials || []).length ? list('Likely special dividends (share of price)', H.specials, function (p) { return '<div><span>' + esc(p[0]) + ' <span class="ps-sym">' + esc(shortDay(p[1])) + ' · $' + num(p[2], 2) + '</span></span><b>' + (isNum(p[3]) ? p[3].toFixed(1) + '%' : '–') + '</b></div>'; }) : '') +
      list('Reverse splits', H.reverse_splits || [], function (p) { return '<div><span>' + esc(p[0]) + ' <span class="ps-sym">' + esc(shortDay(p[1])) + '</span></span><b class="ps-bad">' + esc(p[2]) + '</b></div>'; }) + '</div>';
  }

  /* ------------------------------------------------------------------ page wiring */

  function fetchJson(win, path) {
    var tries = [path + '?t=' + Date.now(), 'https://justhodl.ai' + path + '?t=' + Date.now()];
    function go(k) { return win.fetch(tries[k], { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).catch(function (e) { if (k + 1 < tries.length) return go(k + 1); throw e; }); }
    return go(0);
  }
  function width(el) { return el && el.clientWidth ? Math.max(320, el.clientWidth - 4) : 900; }

  function mount(win, which) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var st = { sort: 'default', group: 'all', lead: '1m', quilt: 'rank', asset: 'SPY', from: '0000', fxp: '1m', mx: 'rates', ccy: '_dollar', ix: 'spx', mp: '1d', q: '', kind: 'dividends', sp: false };
    var D = null, H = null;
    function press(attr, val) { Array.prototype.forEach.call(doc.querySelectorAll('[' + attr + ']'), function (b) { b.setAttribute('aria-pressed', String(b.getAttribute(attr) === val)); }); }
    function fail(e, what) { $('ps-status').innerHTML = '<span class="ps-warn">The ' + what + ' could not be read (' + esc(e && e.message) + ').</span>'; }

    if (which === 'asset-returns') {
      var drawLong = function () {
        var box = $('ar-long'); if (!box) return;
        var go = function () {
          var s = (H.series || {})[st.asset] || {};
          $('ar-long-title').textContent = (s.name || st.asset) + ' since ' + firstYear(s.m, st.from) + (s.carried_to && s.carried_to >= firstYear(s.m, st.from) ? ' (before ' + s.carried_to + ' the line follows its index or future)' : '') + (isNum(s.max_dd) ? ' · worst fall ' + pct(s.max_dd) : '');
          box.innerHTML = longSvg(s.m, s.yc, { from: st.from, width: width(box), label: s.name });
        };
        if (H) return go();
        box.innerHTML = '<p class="ps-note">Reading the monthly history…</p>';
        fetchJson(win, '/data/asset-returns/history.json').then(function (h) { H = h; go(); }).catch(function () { box.innerHTML = '<p class="ps-note ps-warn">The monthly history could not be read.</p>'; });
      };
      var draw = function () {
        $('ar-table').innerHTML = returnsTable(D, st.sort, st.group);
        $('ar-leaders').innerHTML = leadersHtml(D, st.lead);
        $('ar-quilt').innerHTML = quiltHtml(D, st.quilt);
      };
      doc.addEventListener('click', function (e) {
        var t = e.target.closest && e.target.closest('[data-ar-sort],[data-ar-group],[data-ar-lead],[data-ar-quilt],[data-ar-asset],[data-ar-span]'); if (!t || !D) return;
        if (t.hasAttribute('data-ar-sort')) { var v = t.getAttribute('data-ar-sort'); st.sort = st.sort === v ? 'default' : v; press('data-ar-sortb', st.sort); draw(); }
        else if (t.hasAttribute('data-ar-group')) { st.group = t.getAttribute('data-ar-group'); press('data-ar-group', st.group); draw(); }
        else if (t.hasAttribute('data-ar-lead')) { st.lead = t.getAttribute('data-ar-lead'); press('data-ar-lead', st.lead); draw(); }
        else if (t.hasAttribute('data-ar-quilt')) { st.quilt = t.getAttribute('data-ar-quilt'); press('data-ar-quilt', st.quilt); draw(); }
        else if (t.hasAttribute('data-ar-span')) { st.from = t.getAttribute('data-ar-span'); press('data-ar-span', st.from); drawLong(); }
        else if (t.hasAttribute('data-ar-asset')) { st.asset = t.getAttribute('data-ar-asset'); drawLong(); var s = $('s-long'); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: 'smooth', block: 'start' }); }
      });
      fetchJson(win, '/data/asset-returns.json').then(function (d) {
        D = d;
        $('ps-status').innerHTML = arStatus(D);
        $('ar-groups').innerHTML = '<button type="button" class="ps-btn" data-ar-group="all" aria-pressed="true">All</button>' + (D.groups || []).map(function (g) { return '<button type="button" class="ps-btn" data-ar-group="' + esc(g) + '" aria-pressed="false">' + esc(g) + '</button>'; }).join('');
        $('ar-leadp').innerHTML = (D.periods || []).map(function (p) { return '<button type="button" class="ps-btn" data-ar-lead="' + p.id + '" aria-pressed="' + (p.id === st.lead) + '">' + esc(p.label) + '</button>'; }).join('');
        $('ar-spans').innerHTML = spanButtons('data-ar-span', st.from);
        draw(); drawLong();
        $('ps-sources').innerHTML = sourcesHtml(D) + '<p class="ps-fine">' + esc((D.quilt || {}).note || '') + '</p>';
      }).catch(function (e) { fail(e, 'returns document'); });
    } else if (which === 'fx-matrix') {
      var drawFxLong = function () {
        var box = $('fx-long'); if (!box) return;
        var go = function () {
          var s = st.ccy === '_dollar' ? H.dollar_equal_weight : (H.series || {})[st.ccy];
          $('fx-long-title').textContent = st.ccy === '_dollar' ? 'The dollar against the average currency (equal weight)' : (s ? s.name + ' in dollars' : st.ccy);
          box.innerHTML = s ? longSvg(s.m, s.yc, { from: st.from, width: width(box), label: st.ccy }) : '<p class="ps-note">No history.</p>';
        };
        if (H) return go();
        fetchJson(win, '/data/fx-matrix/history.json').then(function (h) { H = h; go(); }).catch(function () { box.innerHTML = '<p class="ps-note ps-warn">The monthly history could not be read.</p>'; });
      };
      var drawFx = function () {
        $('fx-rank').innerHTML = strengthBars(D, st.fxp);
        $('fx-matrix').innerHTML = matrixHtml(D, st.mx);
        $('fx-table').innerHTML = currencyTable(D);
      };
      doc.addEventListener('click', function (e) {
        var t = e.target.closest && e.target.closest('[data-fx-p],[data-fx-mx],[data-fx-ccy],[data-fx-span]'); if (!t || !D) return;
        if (t.hasAttribute('data-fx-p')) { st.fxp = t.getAttribute('data-fx-p'); press('data-fx-p', st.fxp); drawFx(); }
        else if (t.hasAttribute('data-fx-mx')) { st.mx = t.getAttribute('data-fx-mx'); press('data-fx-mx', st.mx); drawFx(); }
        else if (t.hasAttribute('data-fx-span')) { st.from = t.getAttribute('data-fx-span'); press('data-fx-span', st.from); drawFxLong(); }
        else if (t.hasAttribute('data-fx-ccy')) { var c = t.getAttribute('data-fx-ccy'); st.ccy = c === 'USD' ? '_dollar' : c; drawFxLong(); var s = $('s-long'); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: 'smooth', block: 'start' }); }
      });
      fetchJson(win, '/data/fx-matrix.json').then(function (d) {
        D = d;
        var top = ((D.rank || {})['1m'] || [])[0], bot = ((D.rank || {})['1m'] || []).slice(-1)[0];
        $('ps-status').innerHTML = 'Rates up to <b>' + day(D.as_of) + '</b>. ' + ((D.currencies || []).length - 1) + ' currencies against the dollar' + (top ? '; strongest this month <b>' + esc(top[0]) + '</b> ' + pct(top[1], 2) + ', weakest <b>' + esc(bot[0]) + '</b> ' + pct(bot[1], 2) : '') + '. Updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.';
        var labs = { '1d': '1 day', '1w': '1 week', '1m': '1 month', '3m': '3 months', 'ytd': 'Year to date', '1y': '1 year', '3y': '3 years', '5y': '5 years' };
        $('fx-periods').innerHTML = (D.periods || []).map(function (p) { return '<button type="button" class="ps-btn" data-fx-p="' + p + '" aria-pressed="' + (p === st.fxp) + '">' + labs[p] + '</button>'; }).join('');
        $('fx-mxmodes').innerHTML = '<button type="button" class="ps-btn" data-fx-mx="rates" aria-pressed="true">Cross rates</button>' + ['1d', '1w', '1m', 'ytd', '1y'].map(function (p) { return '<button type="button" class="ps-btn" data-fx-mx="' + p + '" aria-pressed="false">Moves ' + labs[p] + '</button>'; }).join('');
        $('fx-spans').innerHTML = spanButtons('data-fx-span', st.from);
        drawFx(); drawFxLong();
        $('ps-sources').innerHTML = sourcesHtml(D) + '<p class="ps-fine">' + esc((D.matrix || {}).note || '') + '</p>';
      }).catch(function (e) { fail(e, 'currency document'); });
    } else if (which === 'index-movers') {
      var drawIx = function () {
        var ix = ixById(D, st.ix);
        $('im-tiles').innerHTML = moverTiles(ix, st.mp);
        $('im-bars').innerHTML = moverBars(ix, st.mp, 12);
        $('im-sectors').innerHTML = sectorBars(ix, st.mp);
        $('im-table').innerHTML = moverTable(ix, st.mp, st.q);
        $('im-notes').innerHTML = ix ? (ix.notes || []).map(function (n) { return '<p class="ps-fine">' + esc(n) + '</p>'; }).join('') + (ix.divisor ? '<p class="ps-fine">Dow divisor worked out from the closes: ' + ix.divisor + '.</p>' : '') : '';
        $('im-hist').innerHTML = H ? moverHistory(H, st.ix) : '';
      };
      doc.addEventListener('click', function (e) {
        var t = e.target.closest && e.target.closest('[data-im-ix],[data-im-p]'); if (!t || !D) return;
        if (t.hasAttribute('data-im-ix')) { st.ix = t.getAttribute('data-im-ix'); press('data-im-ix', st.ix); }
        else { st.mp = t.getAttribute('data-im-p'); press('data-im-p', st.mp); }
        drawIx();
      });
      doc.addEventListener('input', function (e) { if (e.target && e.target.id === 'im-q' && D) { st.q = e.target.value; $('im-table').innerHTML = moverTable(ixById(D, st.ix), st.mp, st.q); } });
      fetchJson(win, '/data/index-movers.json').then(function (d) {
        D = d;
        $('ps-status').innerHTML = 'Last session <b>' + day(D.as_of) + '</b>. Each member\'s points of its index\'s move. Updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.';
        $('im-ixs').innerHTML = (D.indexes || []).map(function (x) { return '<button type="button" class="ps-btn" data-im-ix="' + esc(x.id) + '" aria-pressed="' + (x.id === st.ix) + '">' + esc(x.name) + '</button>'; }).join('');
        $('im-ps').innerHTML = (D.periods || []).map(function (p) { return '<button type="button" class="ps-btn" data-im-p="' + p.id + '" aria-pressed="' + (p.id === st.mp) + '">' + esc(p.label) + '</button>'; }).join('');
        drawIx();
        $('ps-sources').innerHTML = sourcesHtml(D);
        fetchJson(win, '/data/index-movers/history.json').then(function (h) { H = h; $('im-hist').innerHTML = moverHistory(H, st.ix); }).catch(function () {});
      }).catch(function (e) { fail(e, 'index movers document'); });
    } else if (which === 'corp-calendar') {
      var drawCal = function () {
        var r = calDays(D, st.kind, st.sp, st.q, D.today);
        $('cc-days').innerHTML = r.html;
        $('cc-count').textContent = r.n + ' shown';
      };
      doc.addEventListener('click', function (e) {
        var t = e.target.closest && e.target.closest('[data-cc-kind],[data-cc-sp]'); if (!t || !D) return;
        if (t.hasAttribute('data-cc-kind')) { st.kind = t.getAttribute('data-cc-kind'); press('data-cc-kind', st.kind); }
        else { st.sp = !st.sp; t.setAttribute('aria-pressed', String(st.sp)); }
        drawCal();
      });
      doc.addEventListener('input', function (e) { if (e.target && e.target.id === 'cc-q' && D) { st.q = e.target.value; drawCal(); } });
      fetchJson(win, '/data/corp-calendar.json').then(function (d) {
        D = d;
        var w = D.window || {};
        $('ps-status').innerHTML = 'From <b>' + day(w.from) + '</b> to <b>' + day(w.to) + '</b> (earnings to ' + day(w.earnings_to) + '). Updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.';
        $('cc-high').innerHTML = calHighlights(D);
        drawCal();
        $('ps-sources').innerHTML = sourcesHtml(D);
      }).catch(function (e) { fail(e, 'calendar document'); });
    }
    var tmr; win.addEventListener('resize', function () { clearTimeout(tmr); tmr = setTimeout(function () { if (D && H && which === 'asset-returns') { var s = (H.series || {})[st.asset] || {}; $('ar-long').innerHTML = longSvg(s.m, s.yc, { from: st.from, width: width($('ar-long')) }); } }, 200); });
  }

  return { VERSION: VERSION, heat: heat, spark: spark, longSvg: longSvg, assetOrder: assetOrder, returnsTable: returnsTable, leadersHtml: leadersHtml,
           quiltHtml: quiltHtml, arStatus: arStatus, sourcesHtml: sourcesHtml, strengthBars: strengthBars, matrixHtml: matrixHtml,
           currencyTable: currencyTable, moverTiles: moverTiles, moverBars: moverBars, sectorBars: sectorBars, moverTable: moverTable,
           moverHistory: moverHistory, calDays: calDays, calHighlights: calHighlights, calFilter: calFilter, mount: mount };
});
