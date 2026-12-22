/* jh-portfolio-builder.js 1.1.0 (1.1.0, 2026-12-19: risk parity with equal risk and Black-Litterman on the combined score, shown when the engine publishes them) - portfolio builder page (portfolio-builder.html).

   Khalid, 2026-12-17 05:20 UTC: "I like the picking stocks and etfs and building portfolio ones so build them ...
   Im more focused on biggest gains smallest risk in all asset classes but they have to be pivked perfectly with no error".

   Reads data/portfolio-builder.json, which justhodl-portfolio-builder writes every evening: today's Black-Litterman
   portfolios at three risk levels, hierarchical risk parity, inverse volatility, equal weight and market weights over
   15 funds and bitcoin (stocks, Treasuries, inflation bonds, corporate and high-yield bonds, gold, commodities, cash);
   the covariance and blended returns behind them; factor exposures; the index hedge; and a walk-forward test of every
   method since 1996 against the S&P 500 and 60/40, with rebalancing rules and what made or lost money each year.

   In the browser: the same optimizer re-run under the reader's own limits, the hedge sized for their own amount and
   their own holdings (kept in this browser only) checked against the chosen mix. Nothing typed here is sent anywhere.

   window.JHPortfolioBuilder: the pure math (also loaded by tests/portfolio-builder.test.js under node) and mount(window). */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHPortfolioBuilder = api;
})(typeof window === 'object' ? window : this, function () {
  'use strict';
  var VERSION = '1.1.0';
  var STORE = 'jh-portbuilder';
  var DOC = 'data/portfolio-builder.json';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var CLASS_COLOR = { stocks: '#5b9bd5', bonds: '#5cc8a8', credit: '#9b8cf0', real: '#F0B429', crypto: '#e07a6a', cash: '#8a836f', hedge: '#c05fa0' };
  var METHOD_COLOR = {
    spx: '#e8e2d4', sixty40: '#8a836f', bl_balanced: '#F0B429', bl_growth: '#5b9bd5', bl_cautious: '#5cc8a8',
    bl_hedged: '#c05fa0', bl_score: '#00e5ff', erc: '#7fd1ae', hrp: '#9b8cf0', invvol: '#d8a06a', equal: '#6a9a6a', equilibrium: '#a0a0c8'
  };
  /* other tickers that track one of the builder's funds closely enough to count as it */
  var ALIAS = {
    VOO: 'SPY', IVV: 'SPY', SPLG: 'SPY', QQQM: 'QQQ', VTWO: 'IWM', IEFA: 'EFA', VEA: 'EFA', IEMG: 'EEM', VWO: 'EEM',
    VNQI: null, SCHH: 'VNQ', XLRE: 'VNQ', GOVT: null, VGIT: 'IEF', VGLT: 'TLT', SPTL: 'TLT', SCHP: 'TIP', VTIP: null,
    VCIT: 'LQD', IGIB: 'LQD', JNK: 'HYG', USHY: 'HYG', IAU: 'GLD', GLDM: 'GLD', SGOL: 'GLD', PDBC: 'DBC',
    BTC: 'BTCUSD', 'BTC-USD': 'BTCUSD', XBT: 'BTCUSD', IBIT: 'BTCUSD', FBTC: 'BTCUSD', GBTC: 'BTCUSD',
    BIL: 'CASH', SGOV: 'CASH', SHV: 'CASH', USFR: 'CASH', TFLO: 'CASH', CASH: 'CASH', USD: 'CASH'
  };

  // ------------------------------------------------------------------ linear algebra (as pb_math.py)
  function dot(a, b) { var s = 0; for (var i = 0; i < a.length; i++) s += a[i] * b[i]; return s; }
  function matvec(m, v) { return m.map(function (r) { return dot(r, v); }); }
  function tmatvec(m, v) { var n = m[0].length, o = new Array(n).fill(0); for (var i = 0; i < m.length; i++) for (var j = 0; j < n; j++) o[j] += m[i][j] * v[i]; return o; }
  function quad(w, s) { return dot(w, matvec(s, w)); }
  function inv(a) {
    var n = a.length, m = a.map(function (r, i) { var e = new Array(n).fill(0); e[i] = 1; return r.slice().concat(e); });
    for (var c = 0; c < n; c++) {
      var p = c;
      for (var r = c + 1; r < n; r++) if (Math.abs(m[r][c]) > Math.abs(m[p][c])) p = r;
      if (Math.abs(m[p][c]) < 1e-14) return null;
      var t = m[c]; m[c] = m[p]; m[p] = t;
      var d = m[c][c];
      for (var j = 0; j < 2 * n; j++) m[c][j] /= d;
      for (r = 0; r < n; r++) {
        if (r === c) continue;
        var f = m[r][c];
        if (f === 0) continue;
        for (j = 0; j < 2 * n; j++) m[r][j] -= f * m[c][j];
      }
    }
    return m.map(function (r) { return r.slice(n); });
  }

  /* minimise 1/2 x'Px + q'x subject to lo <= A x <= hi: the OSQP splitting with step-size updates (pb_math.qp). */
  function qp(p, q, a, lo, hi, o) {
    o = o || {};
    var n = q.length, m = a.length, sigma = 1e-6, alpha = 1.6, rho = o.rho || 0.1, iters = o.iters || 3000;
    var eps_abs = 1e-6, eps_rel = 1e-5, eq = lo.map(function (v, i) { return v === hi[i]; });
    function factor(r) {
      var rv = eq.map(function (e) { return e ? r * 1e3 : r; }), k = [];
      for (var i = 0; i < n; i++) {
        k.push([]);
        for (var j = 0; j < n; j++) {
          var s = p[i][j] + (i === j ? sigma : 0);
          for (var t = 0; t < m; t++) s += a[t][i] * rv[t] * a[t][j];
          k[i].push(s);
        }
      }
      return [rv, inv(k)];
    }
    var f = factor(rho), rhos = f[0], kinv = f[1];
    if (!kinv) return { x: null, ok: false };
    var x = o.x0 ? o.x0.slice() : new Array(n).fill(1 / n);
    var z = matvec(a, x).map(function (v, i) { return Math.min(hi[i], Math.max(lo[i], v)); });
    var y = new Array(m).fill(0), ok = false, k = 0, rp = 1, rd = 1;
    for (k = 1; k <= iters; k++) {
      var w = z.map(function (v, i) { return rhos[i] * v - y[i]; });
      var aw = tmatvec(a, w);
      var rhs = x.map(function (v, j) { return sigma * v - q[j] + aw[j]; });
      var xt = matvec(kinv, rhs), zt = matvec(a, xt);
      x = xt.map(function (v, j) { return alpha * v + (1 - alpha) * x[j]; });
      var zr = zt.map(function (v, i) { return alpha * v + (1 - alpha) * z[i]; });
      var zn = zr.map(function (v, i) { return Math.min(hi[i], Math.max(lo[i], v + y[i] / rhos[i])); });
      y = y.map(function (v, i) { return v + rhos[i] * (zr[i] - zn[i]); });
      z = zn;
      if (k % 10 === 0) {
        var ax = matvec(a, x), px = matvec(p, x), aty = tmatvec(a, y);
        rp = 0; rd = 0;
        for (var i = 0; i < m; i++) rp = Math.max(rp, Math.abs(ax[i] - z[i]));
        for (var j = 0; j < n; j++) rd = Math.max(rd, Math.abs(px[j] + q[j] + aty[j]));
        var nax = 0, nd = 0;
        ax.concat(z).forEach(function (v) { nax = Math.max(nax, Math.abs(v)); });
        px.concat(aty, q).forEach(function (v) { nd = Math.max(nd, Math.abs(v)); });
        if (rp <= eps_abs + eps_rel * nax && rd <= eps_abs + eps_rel * nd) { ok = true; break; }
        if (k % 50 === 0) {
          var ratio = Math.sqrt((rp / Math.max(nax, 1e-12)) / Math.max(rd / Math.max(nd, 1e-12), 1e-12));
          if (ratio > 5 || ratio < 0.2) {
            rho = Math.min(Math.max(rho * ratio, 1e-6), 1e6);
            var f2 = factor(rho);
            if (f2[1]) { rhos = f2[0]; kinv = f2[1]; }
          }
        }
      }
    }
    return { x: x, ok: ok, iters: k };
  }
  /* solver rows over the risky funds; cash is what is left (pb_build.constraint_rows). lim: {caps, groups:[{ix, lo, hi}], beta, betaCap, cashMax} */
  function constraintRows(n, lim) {
    var a = [new Array(n).fill(1)], lo = [1 - lim.cashMax], hi = [1];
    for (var i = 0; i < n; i++) { var r = new Array(n).fill(0); r[i] = 1; a.push(r); lo.push(0); hi.push(lim.caps[i]); }
    (lim.groups || []).forEach(function (g) {
      if (!g.ix.length) return;
      var r = new Array(n).fill(0); g.ix.forEach(function (j) { r[j] = 1; }); a.push(r); lo.push(g.lo); hi.push(g.hi);
    });
    if (lim.betaCap != null && lim.beta) { a.push(lim.beta.slice()); lo.push(-10); hi.push(lim.betaCap); }
    return { a: a, lo: lo, hi: hi };
  }
  function cleanWeights(x, caps) {
    var w = x.map(function (v, i) { v = Math.min(Math.max(v, 0), caps[i]); return v < 1e-5 ? 0 : v; });
    var t = w.reduce(function (s, v) { return s + v; }, 0);
    return t > 1 ? w.map(function (v) { return v / t; }) : w;
  }
  function vol(w, s) { return Math.sqrt(Math.max(quad(w, s), 0)); }
  function meanVariance(mu, s, lam, cons, x0) {
    var n = mu.length, p = s.map(function (r) { return r.map(function (v) { return lam * v; }); });
    return qp(p, mu.map(function (v) { return -v; }), cons.a, cons.lo, cons.hi, { x0: x0 });
  }
  /* the mean-variance portfolio whose volatility is closest to target (bisection on risk aversion, pb_math.target_vol) */
  function targetVol(mu, s, cons, caps, target) {
    var lo = Math.log(0.25), hi = Math.log(200), best = null, x0 = null;
    var r0 = meanVariance(mu, s, 0.25, cons);
    if (!r0.x) return null;
    var w0 = cleanWeights(r0.x, caps);
    if (vol(w0, s) <= target) return { w: w0, lam: 0.25, ok: r0.ok };
    for (var it = 0; it < 14; it++) {
      var mid = (lo + hi) / 2, lam = Math.exp(mid), r = meanVariance(mu, s, lam, cons, x0);
      if (!r.x) break;
      x0 = r.x;
      var w = cleanWeights(r.x, caps), v = vol(w, s);
      if (!best || Math.abs(v - target) < Math.abs(best.v - target)) best = { w: w, lam: lam, v: v, ok: r.ok };
      if (v > target) lo = mid; else hi = mid;
    }
    return best ? { w: best.w, lam: best.lam, ok: best.ok } : { w: w0, lam: 0.25, ok: r0.ok };
  }
  function riskContrib(w, s) {
    var sw = matvec(s, w), tot = dot(w, sw);
    return tot > 0 ? w.map(function (v, i) { return v * sw[i] / tot; }) : w.map(function () { return 0; });
  }
  /* share of the portfolio to put in a 1x inverse S&P 500 fund so that beta falls from b to target (pb_build.hedge) */
  function hedgeShare(b, target) { return b > target ? Math.max(0, (b - target) / (b + 1)) : 0; }

  // ------------------------------------------------------------------ holdings
  function sym(raw) {
    var s = String(raw || '').trim().toUpperCase();
    var i = s.indexOf(':'); if (i >= 0) s = s.slice(i + 1);
    return s.replace(/\./g, '-').replace(/^\$/, '');
  }
  function num(txt) {
    var m = String(txt).replace(/[$,\s]/g, '').match(/^([0-9]*\.?[0-9]+)([KMB]?)$/i);
    return m ? +m[1] * ({ '': 1, K: 1e3, M: 1e6, B: 1e9 })[m[2].toUpperCase()] : null;
  }
  /* "SPY 25000", "IEF $25k", "GLD 10%" (of value), one per line or comma; returns dollars per ticker */
  function parseHoldings(text, value) {
    var out = {}, bad = [];
    String(text || '').split(/[\n,;]+/).forEach(function (part) {
      var t = part.trim(); if (!t) return;
      var bits = t.split(/\s+/), s = sym(bits[0]), amt = bits.slice(1).join('');
      if (!/^[A-Z0-9\-^=]{1,15}$/.test(s)) { bad.push(t); return; }
      var d = null;
      if (/%$/.test(amt)) { var p = parseFloat(amt); if (isFinite(p) && value > 0) d = value * p / 100; }
      else if (amt) d = num(amt);
      if (d == null || !(d > 0)) { bad.push(t); return; }
      out[s] = (out[s] || 0) + d;
    });
    return { dollars: out, bad: bad };
  }
  /* map holdings onto the builder's funds: {inside:{fund:$}, outside:{ticker:$}, counted:{ticker:fund}} */
  function mapHoldings(dollars, funds) {
    var inside = {}, outside = {}, counted = {};
    Object.keys(dollars).forEach(function (t) {
      var f = funds.indexOf(t) >= 0 ? t : (ALIAS[t] && funds.indexOf(ALIAS[t]) >= 0 ? ALIAS[t] : null);
      if (f) { inside[f] = (inside[f] || 0) + dollars[t]; if (f !== t) counted[t] = f; }
      else outside[t] = dollars[t];
    });
    return { inside: inside, outside: outside, counted: counted };
  }
  /* drift of held weights from target weights and the trades a band rule calls for (pb_build.band_hit: pts or share) */
  function driftTrades(inside, target, pts, rel) {
    var tot = 0; Object.keys(inside).forEach(function (k) { tot += inside[k]; });
    var keys = {}; Object.keys(inside).concat(Object.keys(target)).forEach(function (k) { keys[k] = 1; });
    var rows = Object.keys(keys).map(function (k) {
      var h = tot > 0 ? (inside[k] || 0) / tot : 0, t = target[k] || 0, d = h - t;
      var hit = Math.abs(d) > pts || (t > 0 && Math.abs(d) / t > rel) || (t === 0 && h > 0.005);
      return { s: k, held: h, target: t, drift: d, hit: hit, trade: (t - h) * tot };
    });
    return { total: tot, rows: rows, any: rows.some(function (r) { return r.hit; }) };
  }

  // ------------------------------------------------------------------ page helpers
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function pct(v, d) { return v == null || !isFinite(v) ? '—' : (v * 100).toFixed(d == null ? 1 : d) + '%'; }
  function spct(v, d) { return v == null || !isFinite(v) ? '—' : (v > 0 ? '+' : '') + (v * 100).toFixed(d == null ? 1 : d) + '%'; }
  function f2(v) { return v == null || !isFinite(v) ? '—' : v.toFixed(2); }
  function usd(v) {
    if (v == null || !isFinite(v)) return '—';
    var a = Math.abs(v), s = v < 0 ? '-$' : '$';
    if (a >= 1e6) return s + (a / 1e6).toFixed(2) + 'M';
    return s + Math.round(a).toLocaleString('en-US');
  }
  function heat(v, span) {
    if (v == null || !isFinite(v)) return '#1b1912';
    var t = Math.max(-1, Math.min(1, v / (span || 0.3)));
    return t < 0 ? 'rgba(224,122,106,' + (0.18 + 0.75 * -t).toFixed(3) + ')' : 'rgba(92,200,168,' + (0.18 + 0.75 * t).toFixed(3) + ')';
  }
  function mlabel(m) { var y = +m.slice(0, 4), mo = +m.slice(5, 7); return ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'][mo - 1] + ' ' + y; }
  function addMonths(m, k) { var t = +m.slice(0, 4) * 12 + (+m.slice(5, 7) - 1) + k; return Math.floor(t / 12) + '-' + ('0' + (t % 12 + 1)).slice(-2); }

  /* line chart over month indexes: series [{id, name, color, pts:[[k, y]], width, dash}] */
  function lineSvg(series, months, o) {
    o = o || {};
    var W = o.w || 1100, H = o.h || 300, L = 62, R = 14, T = 12, B = 26, xs = [], ys = [];
    series.forEach(function (s) { s.pts.forEach(function (p) { if (p[1] != null && isFinite(p[1])) { xs.push(p[0]); ys.push(p[1]); } }); });
    if (!xs.length) return '<p class="ps-note">No data.</p>';
    var tr = o.log ? function (v) { return Math.log(v); } : function (v) { return v; };
    var x0 = Math.min.apply(null, xs), x1 = Math.max.apply(null, xs);
    var y0 = Math.min.apply(null, ys.map(tr)), y1 = Math.max.apply(null, ys.map(tr));
    if (o.zero) { y0 = Math.min(y0, 0); y1 = Math.max(y1, 0); }
    if (y1 === y0) { y1 += 0.01; y0 -= 0.01; }
    var pad = (y1 - y0) * 0.05; y0 -= pad; y1 += pad;
    var X = function (k) { return L + (k - x0) / ((x1 - x0) || 1) * (W - L - R); }, Y = function (v) { return T + (y1 - tr(v)) / (y1 - y0) * (H - T - B); };
    var g = '', i, fmt = o.fmt || function (v) { return pct(v, 0); };
    var ticks = [];
    if (o.log) {
      var lo = Math.exp(y0), hi = Math.exp(y1), steps = [1, 2, 5];
      for (var e = Math.floor(Math.log10(lo)); e <= Math.ceil(Math.log10(hi)); e++) steps.forEach(function (s) { var v = s * Math.pow(10, e); if (v >= lo && v <= hi) ticks.push(v); });
      if (ticks.length > 8) ticks = ticks.filter(function (v) { return /^1/.test(String(v)); });
    } else for (i = 0; i <= 4; i++) ticks.push(y0 + (y1 - y0) * i / 4);
    ticks.forEach(function (v) { g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="#2B2820"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + esc(fmt(v)) + '</text>'; });
    if (o.zero) g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#5a5540"/>';
    var nt = Math.min(8, x1 - x0);
    for (i = 0; i <= nt; i++) { var k = Math.round(x0 + (x1 - x0) * i / nt); g += '<text class="ps-ax" x="' + X(k).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="' + (i === 0 ? 'start' : i === nt ? 'end' : 'middle') + '">' + esc((months[k] || '').slice(0, 4)) + '</text>'; }
    (o.bands || []).forEach(function (b) { g += '<rect x="' + X(b[0]).toFixed(1) + '" y="' + T + '" width="' + Math.max(1, X(b[1]) - X(b[0])).toFixed(1) + '" height="' + (H - T - B) + '" fill="rgba(240,180,41,.07)"/>'; });
    series.forEach(function (s) {
      var d = '', on = false;
      s.pts.forEach(function (p) { if (p[1] == null || !isFinite(p[1])) { on = false; return; } d += (on ? 'L' : 'M') + X(p[0]).toFixed(1) + ',' + Y(p[1]).toFixed(1); on = true; });
      g += '<path d="' + d + '" fill="none" stroke="' + s.color + '" stroke-width="' + (s.width || 1.5) + '"' + (s.dash ? ' stroke-dasharray="4 3"' : '') + '/>';
    });
    return '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + H + '" data-x0="' + x0 + '" data-x1="' + x1 + '" data-l="' + L + '" data-r="' + R + '" data-w="' + W + '" role="img" aria-label="' + esc(o.label || 'chart') + '">' + g + '<line class="pb-cross" x1="0" x2="0" y1="' + T + '" y2="' + (H - B) + '" stroke="#8a836f" stroke-dasharray="2 3" style="display:none"/></svg>';
  }
  /* stacked area of class weights over month indexes: layers [{id, name, color, v:[...]}] (v sums to 1) */
  function areaSvg(layers, months, o) {
    o = o || {};
    var W = 1100, H = o.h || 260, L = 44, R = 14, T = 10, B = 26, n = months.length;
    if (!n) return '<p class="ps-note">No data.</p>';
    var X = function (k) { return L + k / Math.max(1, n - 1) * (W - L - R); }, Y = function (v) { return T + (1 - v) * (H - T - B); };
    var g = '', base = new Array(n).fill(0);
    [0, 0.25, 0.5, 0.75, 1].forEach(function (v) { g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v) + '" y2="' + Y(v) + '" stroke="#2B2820"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (Y(v) + 4) + '" text-anchor="end">' + (v * 100) + '%</text>'; });
    layers.forEach(function (ly) {
      var top = base.map(function (b, k) { return b + (ly.v[k] || 0); });
      var d = 'M' + X(0).toFixed(1) + ',' + Y(top[0]).toFixed(1);
      for (var k = 1; k < n; k++) d += 'L' + X(k).toFixed(1) + ',' + Y(top[k]).toFixed(1);
      for (k = n - 1; k >= 0; k--) d += 'L' + X(k).toFixed(1) + ',' + Y(base[k]).toFixed(1);
      g += '<path d="' + d + 'Z" fill="' + ly.color + '" fill-opacity=".85" stroke="none"/>';
      base = top;
    });
    var nt = 8;
    for (var i = 0; i <= nt; i++) { var k = Math.round((n - 1) * i / nt); g += '<text class="ps-ax" x="' + X(k).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="' + (i === 0 ? 'start' : i === nt ? 'end' : 'middle') + '">' + esc(months[k].slice(0, 4)) + '</text>'; }
    return '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + H + '" data-x0="0" data-x1="' + (n - 1) + '" data-l="' + L + '" data-r="' + R + '" data-w="' + W + '" role="img" aria-label="' + esc(o.label || 'weights over time') + '">' + g + '<line class="pb-cross" x1="0" x2="0" y1="' + T + '" y2="' + (H - B) + '" stroke="#e8e2d4" stroke-dasharray="2 3" style="display:none"/></svg>';
  }
  function bars(rows, o) {     // rows [{n, v, color, sub, mark}] on a 0..max track; mark = a limit line
    o = o || {};
    var mx = o.max || Math.max.apply(null, rows.map(function (r) { return Math.max(Math.abs(r.v || 0), r.mark || 0); }).concat([1e-9]));
    return '<div class="ps-bars">' + rows.map(function (r) {
      var w = Math.min(100, Math.abs(r.v || 0) / mx * 100);
      var left = o.signed ? (r.v < 0 ? 50 - w / 2 : 50) : 0, width = o.signed ? w / 2 : w;
      return '<div class="ps-bn" title="' + esc(r.n) + '">' + r.n + '</div><div class="ps-track">' +
        (o.signed ? '<b></b>' : '') + '<i style="left:' + left.toFixed(1) + '%;width:' + width.toFixed(1) + '%;background:' + (r.color || '#F0B429') + '"></i>' +
        (r.mark != null ? '<b style="left:' + Math.min(100, r.mark / mx * 100).toFixed(1) + '%;background:#e07a6a" title="limit"></b>' : '') +
        '</div><div class="ps-bv">' + (r.sub != null ? r.sub : pct(r.v, 1)) + '</div>';
    }).join('') + '</div>';
  }
  function hover(el, tipEl, fn) {
    var svg = el.querySelector('svg.ps-chart'); if (!svg) return;
    var cross = svg.querySelector('.pb-cross');
    function at(ev) {
      var rc = svg.getBoundingClientRect(), W = +svg.getAttribute('data-w'), L = +svg.getAttribute('data-l'), R = +svg.getAttribute('data-r');
      var x0 = +svg.getAttribute('data-x0'), x1 = +svg.getAttribute('data-x1');
      var px = (ev.clientX - rc.left) / rc.width * W;
      var k = Math.round(x0 + (px - L) / (W - L - R) * (x1 - x0));
      k = Math.max(x0, Math.min(x1, k));
      var xx = L + (k - x0) / ((x1 - x0) || 1) * (W - L - R);
      if (cross) { cross.setAttribute('x1', xx); cross.setAttribute('x2', xx); cross.style.display = ''; }
      tipEl.innerHTML = fn(k);
    }
    svg.addEventListener('mousemove', at);
    svg.addEventListener('touchmove', function (e) { if (e.touches[0]) at(e.touches[0]); }, { passive: true });
    svg.addEventListener('mouseleave', function () { if (cross) cross.style.display = 'none'; tipEl.innerHTML = tipEl.getAttribute('data-hint') || ''; });
  }

  // ------------------------------------------------------------------ the page
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var D = null, BY = {}, MS = {}, S = { pick: 'bl_balanced', chart: 'growth', on: {}, wsrc: 'bl_balanced', attr: 'bl_balanced', custom: null };
    function status(h) { $('pb-status').innerHTML = h; }
    function gj(p) {
      function one(base) { return win.fetch(base + '/' + p + '?t=' + Math.floor(Date.now() / 6e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
      return one(win.location && /justhodl\.ai$/.test(win.location.hostname) ? '' : 'https://justhodl.ai').catch(function () { return one(PX); });
    }
    function save(o) { try { var cur = JSON.parse(win.localStorage.getItem(STORE) || '{}'); Object.keys(o).forEach(function (k) { cur[k] = o[k]; }); win.localStorage.setItem(STORE, JSON.stringify(cur)); } catch (e) {} }
    function load() { try { return JSON.parse(win.localStorage.getItem(STORE) || '{}') || {}; } catch (e) { return {}; } }
    function name(s) { return s === 'CASH' ? 'Cash (3-month bills)' : s === 'SH' ? 'Inverse S&P 500 fund' : (BY[s] ? BY[s].n : s); }
    function cls(s) { return s === 'SH' ? 'hedge' : (BY[s] ? BY[s].c : 'cash'); }
    function tick(s) { return s === 'BTCUSD' ? 'BTC' : s; }
    function rf() { return D.rf || 0; }

    /* the portfolio shown at the top: one of today's, the hedged version or the reader's own */
    function current() {
      var t = D.today;
      if (S.pick === 'custom' && S.custom) return S.custom;
      if (S.pick === 'bl_hedged') {
        var g = t.portfolios.bl_growth, w = {}, h = t.spy_below_trend ? hedgeShare(g.beta || 0, 0.3) : 0;
        Object.keys(g.w).forEach(function (k) { w[k] = g.w[k] * (1 - h); });
        if (h > 0) w.SH = h;
        return { w: w, cash: g.cash * (1 - h), exp_return: g.exp_return, vol: g.vol, beta: (g.beta || 0) * (1 - h) - h, mix: g.mix, factors: g.factors, risk: g.risk, sharpe: g.sharpe, hedged: h };
      }
      return t.portfolios[S.pick];
    }
    function methodOf(id) { return MS[id === 'custom' ? 'bl_balanced' : id]; }

    // ---- 1. pick a portfolio
    var PICKS = [['bl_cautious', 'Cautious'], ['bl_balanced', 'Balanced'], ['bl_growth', 'Growth'], ['bl_hedged', 'Growth + hedge'], ['bl_score', 'Balanced on the combined score'], ['erc', 'Risk parity (equal risk)'], ['hrp', 'Hierarchical risk parity'], ['invvol', 'Inverse volatility'], ['equal', 'Equal weight'], ['equilibrium', 'Market weights'], ['custom', 'Your limits']];
    function renderPick() {
      $('pb-picks').innerHTML = PICKS.filter(function (p) { return p[0] === 'custom' || (D.today.portfolios || {})[p[0]]; }).map(function (p) {
        return '<button type="button" class="ps-btn" data-pick="' + p[0] + '" aria-pressed="' + (S.pick === p[0]) + '"' + (p[0] === 'custom' && !S.custom ? ' disabled title="Set your limits below first"' : '') + '>' + p[1] + '</button>';
      }).join('');
      var P = current(), M = methodOf(S.pick), spx = MS.spx, val = +String($('pb-value').value).replace(/[$,\s]/g, '') || 100000;
      var st = M && M.stats, sst = spx && spx.stats;
      function tile(l, v, s) { return '<div class="ps-tile"><div class="ps-tl">' + l + '</div><div class="ps-tv">' + v + '</div><div class="ps-ts">' + s + '</div></div>'; }
      $('pb-tiles').innerHTML =
        tile('Expected return, a year', pct(P.exp_return, 1), 'blended from market weights and the views · cash pays ' + pct(rf(), 1)) +
        tile('Volatility, a year', pct(P.vol, 1), 'from five years of months, shrunk · S&amp;P 500 ' + pct(Math.sqrt(D.today.sigma[D.today.syms.indexOf('SPY')][D.today.syms.indexOf('SPY')]), 1)) +
        tile('Return per unit of risk', f2(P.sharpe), 'expected return above cash ÷ volatility') +
        tile('Beta to the S&amp;P 500', f2(P.beta), 'limit ' + f2(D.beta_cap) + (P.hedged ? ' · after the hedge' : '')) +
        (st ? tile('Since ' + M.from.slice(0, 4) + ': yearly return', pct(st.cagr, 1), 'S&amp;P 500 ' + pct(sst.cagr, 1) + ' · tested month by month, no look-ahead' + (S.pick === 'custom' ? ' (balanced)' : '')) +
          tile('Worst fall', pct(st.max_dd, 1), 'S&amp;P 500 ' + pct(sst.max_dd, 1) + ' · Sharpe ' + f2(st.sharpe) + ' vs ' + f2(sst.sharpe)) : '');
      // allocation table: S&P 500 fund first, then largest weight first
      var ks = Object.keys(P.w).filter(function (k) { return P.w[k] > 5e-5; });
      ks.sort(function (a, b) { return (a === 'SPY' ? -1 : b === 'SPY' ? 1 : P.w[b] - P.w[a]); });
      if (P.cash > 5e-5) ks.push('CASH');
      var syms = D.today.syms, mu = D.today.mu, mx = Math.max.apply(null, ks.map(function (k) { return k === 'CASH' ? P.cash : P.w[k]; }));
      $('pb-alloc').innerHTML = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Fund</th><th class="l">Class</th><th class="l" style="width:30%">Weight</th><th>Weight</th><th>Dollars</th><th>Share of risk</th><th>Expected return</th><th>Cap</th></tr></thead><tbody>' +
        ks.map(function (k) {
          var w = k === 'CASH' ? P.cash : P.w[k], i = syms.indexOf(k), c = cls(k);
          return '<tr' + (k === 'SPY' ? ' class="ps-pin"' : '') + '><td class="l"><b>' + esc(tick(k)) + '</b><span class="ps-sym">' + esc(name(k)) + '</span></td><td class="l"><span class="ps-chip" style="color:' + CLASS_COLOR[c] + '">' + esc(c) + '</span></td>' +
            '<td class="l"><div class="ps-track"><i style="left:0;width:' + (w / mx * 100).toFixed(1) + '%;background:' + CLASS_COLOR[c] + '"></i></div></td><td>' + pct(w, 1) + '</td><td>' + usd(w * val) + '</td>' +
            '<td>' + (P.risk && P.risk[k] != null ? pct(P.risk[k], 0) : k === 'CASH' ? '0%' : '—') + '</td><td>' + (i >= 0 ? pct(mu[i] + rf(), 1) : k === 'CASH' ? pct(rf(), 1) : '—') + '</td><td class="ps-dim">' + (i >= 0 ? pct(D.today.caps[i], 0) : '') + '</td></tr>';
        }).join('') + '</tbody></table></div>';
      // class mix against the limits
      var mix = {}; ks.forEach(function (k) { var c = cls(k); mix[c] = (mix[c] || 0) + (k === 'CASH' ? P.cash : P.w[k]); });
      var lim = {}; D.groups.forEach(function (g) { g.c.forEach(function (c) { lim[c] = g.hi; }); });
      $('pb-mix').innerHTML = '<div class="ps-h4">Money by asset class · red line: the limit</div>' + bars(D.classes.concat([{ id: 'hedge', n: 'Index hedge' }]).filter(function (c) { return mix[c.id] || lim[c.id]; }).map(function (c) {
        return { n: c.n, v: mix[c.id] || 0, color: CLASS_COLOR[c.id], mark: lim[c.id] != null && lim[c.id] < 1 ? lim[c.id] : null };
      }), { max: 1 });
      renderBudget(P);
      renderHedge(P);
      renderHoldings();
    }

    // ---- 2. your limits: the optimizer re-run in the browser
    function renderLimits() {
      var syms = D.today.syms, saved = load().limits || {};
      var ex = saved.ex || {};
      $('pb-ex').innerHTML = syms.map(function (s) {
        return '<label class="pb-exl"><input type="checkbox" data-ex="' + s + '"' + (ex[s] ? '' : ' checked') + '> ' + esc(tick(s)) + '</label>';
      }).join('');
      ['vol', 'cap', 'stocks', 'crypto', 'cash', 'beta'].forEach(function (k) { if (saved[k] != null) $('pb-l-' + k).value = saved[k]; });
      Array.prototype.forEach.call(doc.querySelectorAll('#s-limits input[type=range]'), function (r) { showRange(r); });
    }
    function showRange(r) { var o = $(r.id + '-v'); if (o) o.textContent = r.id === 'pb-l-beta' ? (+r.value).toFixed(2) : r.value + '%'; }
    function runLimits() {
      var t = D.today, syms = t.syms, n = syms.length;
      var L = { vol: +$('pb-l-vol').value / 100, cap: +$('pb-l-cap').value / 100, stocks: +$('pb-l-stocks').value / 100, crypto: +$('pb-l-crypto').value / 100, cash: +$('pb-l-cash').value / 100, beta: +$('pb-l-beta').value };
      var ex = {};
      Array.prototype.forEach.call(doc.querySelectorAll('#pb-ex input[data-ex]'), function (c) { if (!c.checked) ex[c.getAttribute('data-ex')] = 1; });
      save({ limits: { vol: L.vol * 100, cap: L.cap * 100, stocks: L.stocks * 100, crypto: L.crypto * 100, cash: L.cash * 100, beta: L.beta, ex: ex } });
      var caps = syms.map(function (s, i) { return ex[s] ? 0 : Math.min(t.caps[i], L.cap); });
      var groups = [
        { ix: syms.map(function (s, i) { return BY[s].c === 'stocks' ? i : -1; }).filter(function (i) { return i >= 0; }), lo: 0, hi: L.stocks },
        { ix: syms.map(function (s, i) { return BY[s].c === 'crypto' ? i : -1; }).filter(function (i) { return i >= 0; }), lo: 0, hi: L.crypto },
        { ix: syms.map(function (s, i) { return BY[s].c === 'real' ? i : -1; }).filter(function (i) { return i >= 0; }), lo: 0, hi: (D.groups.filter(function (g) { return g.id === 'real'; })[0] || { hi: 1 }).hi }
      ];
      var maxIn = caps.reduce(function (a, b) { return a + b; }, 0);
      if (maxIn < 1 - L.cash) { $('pb-l-out').innerHTML = '<p class="ps-note ps-bad">The caps add up to ' + pct(maxIn, 0) + ' and cash may hold at most ' + pct(L.cash, 0) + ', so the money cannot all be placed. Raise a cap, include more funds or allow more cash.</p>'; return; }
      var cons = constraintRows(n, { caps: caps, groups: groups, beta: t.betas, betaCap: L.beta, cashMax: L.cash });
      var r = targetVol(t.mu, t.sigma, cons, caps, L.vol);
      if (!r || !r.w) { $('pb-l-out').innerHTML = '<p class="ps-note ps-bad">No mix meets all of these limits together. Loosen one of them.</p>'; return; }
      var w = r.w, wv = {}, mix = {}, risk = {}, rc = riskContrib(w, t.sigma), fac = {};
      syms.forEach(function (s, i) { if (w[i] > 5e-5) { wv[s] = w[i]; risk[s] = rc[i]; } mix[BY[s].c] = (mix[BY[s].c] || 0) + w[i]; });
      var cash = Math.max(0, 1 - w.reduce(function (a, b) { return a + b; }, 0));
      mix.cash = (mix.cash || 0) + cash;
      (D.factors || []).forEach(function (f) { fac[f.id] = syms.reduce(function (a, s, i) { return a + w[i] * ((t.factor_betas[s] || {})[f.id] || 0); }, 0); });
      var v = vol(w, t.sigma), er = dot(t.mu, w);
      S.custom = { w: wv, cash: cash, exp_return: er + rf(), excess_return: er, vol: v, sharpe: v > 0 ? er / v : null, beta: dot(t.betas, w), mix: mix, risk: risk, factors: fac, ok: r.ok };
      S.pick = 'custom';
      save({ pick: 'custom' });
      $('pb-l-out').innerHTML = '<p class="ps-note">' + (r.ok ? 'Solved.' : 'The solver stopped before its finest tolerance; the weights are within the limits but may be a little off the best.') +
        ' Expected return ' + pct(S.custom.exp_return, 1) + ', volatility ' + pct(v, 1) + (v < L.vol - 0.002 ? ' (the most these limits allow)' : '') + ', beta ' + f2(S.custom.beta) + '. Shown at the top as “Your limits”.</p>';
      renderPick();
      $('s-pick').scrollIntoView({ behavior: 'smooth', block: 'start' });
    }

    // ---- 3. risk budgets: factor exposures and beta
    function renderBudget(P) {
      var fx = P.factors || {}, spx = D.today.factor_betas.SPY || {};
      var rows = (D.factors || []).map(function (f) {
        return '<tr><td class="l">' + esc(f.n) + '</td><td>' + f2(fx[f.id]) + '</td><td class="ps-dim">' + f2(spx[f.id]) + '</td><td class="l" style="width:40%"><div class="ps-track"><b></b><i style="left:' + (fx[f.id] < 0 ? 50 - Math.min(50, Math.abs(fx[f.id]) * 50) : 50).toFixed(1) + '%;width:' + Math.min(50, Math.abs(fx[f.id] || 0) * 50).toFixed(1) + '%;background:' + (fx[f.id] < 0 ? '#e07a6a' : '#5cc8a8') + '"></i></div></td></tr>';
      }).join('');
      $('pb-budget').innerHTML = '<div class="ps-two"><div class="ps-chartwrap"><div class="ps-h4">Sensitivity to each factor · S&amp;P 500 fund beside it</div><div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Factor (one month)</th><th>This mix</th><th>S&amp;P 500</th><th class="l">-1 · 0 · +1</th></tr></thead><tbody>' + rows + '</tbody></table></div>' +
        '<p class="ps-fine">Read: a 1% move in the factor moves the mix by this many percent (for the 10-year yield and the high yield spread, a 1 point rise). From five years of months.</p></div>' +
        '<div class="ps-chartwrap"><div class="ps-h4">Share of the risk by fund · largest first</div>' +
        bars(Object.keys(P.risk || {}).sort(function (a, b) { return P.risk[b] - P.risk[a]; }).map(function (k) { return { n: esc(tick(k)) + ' <span class="ps-dim">' + esc(name(k)) + '</span>', v: P.risk[k], color: CLASS_COLOR[cls(k)], sub: pct(P.risk[k], 0) + ' <span class="ps-dim">w ' + pct(P.w[k], 0) + '</span>' }; }), {}) +
        '<p class="ps-fine">Each fund\'s share of the mix\'s variance. A fund with a big share of risk for a small weight is the one that moves the mix.</p></div></div>';
    }

    // ---- 4. index hedge
    function renderHedge(P) {
      var down = D.today.spy_below_trend, b = P.beta || 0;
      var val = +String($('pb-hval').value).replace(/[$,\s]/g, '') || 0, tb = +$('pb-htarget').value;
      var h = hedgeShare(b, tb);
      $('pb-hedge').innerHTML = '<div class="ps-tiles">' +
        '<div class="ps-tile"><div class="ps-tl">S&amp;P 500 against its 10-month average</div><div class="ps-tv ' + (down ? 'ps-bad' : 'ps-good') + '">' + (down ? 'Below' : 'Above') + '</div><div class="ps-ts">' + (down ? 'the hedged version holds the inverse fund now' : 'the hedged version holds no hedge now') + ' · month end ' + esc(mlabel(D.as_of)) + '</div></div>' +
        '<div class="ps-tile"><div class="ps-tl">Beta of the mix</div><div class="ps-tv">' + f2(b) + '</div><div class="ps-ts">' + esc(S.pick === 'bl_hedged' ? 'after the hedge' : 'before any hedge') + '</div></div>' +
        '<div class="ps-tile"><div class="ps-tl">Inverse S&amp;P 500 fund to buy</div><div class="ps-tv">' + usd(h * val) + '</div><div class="ps-ts">' + pct(h, 1) + ' of ' + usd(val) + ', paid for by trimming every holding in proportion · beta to ' + tb.toFixed(1) + '</div></div></div>' +
        '<p class="ps-fine">Sized as (beta − target) ÷ (beta + 1), because money moved into a −1 beta fund also leaves the holdings it came from. A 1x inverse fund resets daily, so over long stretches it does not mirror the index exactly; it costs about ' + pct(D.costs.hedge_fee_yearly, 2) + ' a year.</p>';
    }

    // ---- 5. your holdings against the chosen mix
    function riskHoldings() {
      try { var d = JSON.parse(win.localStorage.getItem('jh-riskengine') || 'null'); return d && d.text ? d : null; } catch (e) { return null; }
    }
    function renderHoldings() {
      var P = current(), funds = D.today.syms.concat(['CASH', 'SH']);
      var text = $('pb-hold').value, val = +String($('pb-hval2').value).replace(/[$,\s]/g, '') || 0;
      var out = $('pb-hold-out');
      if (!text.trim()) { out.innerHTML = '<p class="ps-note">Type or load your holdings to see how far they are from the chosen mix and what to trade.</p>'; return; }
      save({ holdings: text, hvalue: $('pb-hval2').value });
      var H = parseHoldings(text, val), Mp = mapHoldings(H.dollars, funds);
      var target = {}; Object.keys(P.w).forEach(function (k) { target[k] = P.w[k]; }); if (P.cash > 0) target.CASH = P.cash;
      var dt = driftTrades(Mp.inside, target, 0.05, 0.25);
      var outside = Object.keys(Mp.outside), outTot = outside.reduce(function (a, k) { return a + Mp.outside[k]; }, 0);
      var rows = dt.rows.sort(function (a, b) { return a.s === 'SPY' ? -1 : b.s === 'SPY' ? 1 : Math.abs(b.trade) - Math.abs(a.trade); });
      out.innerHTML = (dt.total > 0 ? '<p class="ps-note">' + (dt.any ? '<b class="ps-bad">Time to rebalance:</b> at least one fund is more than 5 points or a quarter away from its target.' : '<b class="ps-good">Inside the bands:</b> no fund is more than 5 points or a quarter away from its target, so trading now would mostly cost money.') +
        ' Planned on the ' + usd(dt.total) + ' held in the builder\'s funds and cash' + (outTot > 0 ? '; the ' + usd(outTot) + ' in other holdings is left as it is' : '') + '.</p>' +
        '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Fund</th><th>Held</th><th>Target</th><th>Drift</th><th>Trade</th><th class="l">Band</th></tr></thead><tbody>' +
        rows.map(function (r) {
          return '<tr' + (r.s === 'SPY' ? ' class="ps-pin"' : '') + '><td class="l"><b>' + esc(tick(r.s)) + '</b><span class="ps-sym">' + esc(name(r.s)) + '</span></td><td>' + pct(r.held, 1) + '</td><td>' + pct(r.target, 1) + '</td><td class="' + (r.hit ? 'ps-bad' : 'ps-dim') + '">' + spct(r.drift, 1) + '</td><td class="' + (r.trade > 0 ? 'ps-good' : 'ps-bad') + '">' + (Math.abs(r.trade) < 1 ? '—' : (r.trade > 0 ? 'Buy ' : 'Sell ') + usd(Math.abs(r.trade))) + '</td><td class="l">' + (r.hit ? '<span class="ps-chip" style="color:#e07a6a">outside</span>' : '<span class="ps-chip">inside</span>') + '</td></tr>';
        }).join('') + '</tbody></table></div>' : '<p class="ps-note">None of these holdings is one of the builder\'s funds, so there is nothing to compare yet.</p>') +
        (Object.keys(Mp.counted).length ? '<p class="ps-fine">Counted as the builder\'s fund that tracks the same thing: ' + Object.keys(Mp.counted).map(function (k) { return esc(k) + ' as ' + esc(tick(Mp.counted[k])); }).join(', ') + '.</p>' : '') +
        (outside.length ? '<p class="ps-fine">Not in the builder (left as they are): ' + outside.slice(0, 30).map(function (k) { return esc(k) + ' ' + usd(Mp.outside[k]); }).join(', ') + (outside.length > 30 ? ' …' : '') + '. The <a href="/risk-engine.html">risk engine</a> measures the whole portfolio.</p>' : '') +
        (H.bad.length ? '<p class="ps-fine ps-bad">Not read: ' + H.bad.slice(0, 8).map(esc).join(', ') + '</p>' : '');
    }

    // ---- 6. the test since 1996
    function renderCompare() {
      var ms = D.backtest.methods.slice();
      var lead = ms.filter(function (m) { return m.id === 'spx'; }).concat(ms.filter(function (m) { return m.id === 'sixty40'; }));
      var rest = ms.filter(function (m) { return !m.bench; }).sort(function (a, b) { return (b.stats.sharpe || -9) - (a.stats.sharpe || -9); });
      var list = lead.concat(rest);
      var split = D.backtest.half_split || '2010-12';
      $('pb-compare').innerHTML = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Method</th><th>Yearly return</th><th>Volatility</th><th>Worst fall</th><th>Sharpe</th><th>Sortino</th><th>Return ÷ worst fall</th><th>Worst year</th><th>Best year</th><th>$10,000 became</th><th>' + esc(list[0].from.slice(0, 4)) + '–' + split.slice(0, 4) + '</th><th>' + (+split.slice(0, 4) + 1) + '–now</th><th>Turnover</th><th>Costs a year</th></tr></thead><tbody>' +
        list.map(function (m) {
          var s = m.stats, sp = MS.spx.stats;
          return '<tr' + (m.id === 'spx' ? ' class="ps-pin"' : '') + '><td class="l"><i style="display:inline-block;width:10px;height:3px;background:' + METHOD_COLOR[m.id] + ';margin-right:6px;vertical-align:middle"></i>' + esc(m.n) + '</td>' +
            '<td class="' + (m.id !== 'spx' && s.cagr > sp.cagr ? 'ps-good' : '') + '">' + pct(s.cagr, 1) + '</td><td>' + pct(s.vol, 1) + '</td><td class="' + (m.id !== 'spx' && s.max_dd > sp.max_dd ? 'ps-good' : 'ps-bad') + '">' + pct(s.max_dd, 1) + '</td>' +
            '<td class="' + (m.id !== 'spx' && s.sharpe > sp.sharpe ? 'ps-good' : '') + '">' + f2(s.sharpe) + '</td><td>' + f2(s.sortino) + '</td><td>' + f2(s.calmar) + '</td><td>' + pct(s.worst_year, 1) + '</td><td>' + pct(s.best_year, 1) + '</td>' +
            '<td>' + usd(10000 * s.growth) + '</td><td>' + pct(s.first_half && s.first_half.cagr, 1) + '</td><td>' + pct(s.second_half && s.second_half.cagr, 1) + '</td><td>' + (s.turnover != null ? (s.turnover * 100).toFixed(0) + '%' : '—') + '</td><td>' + pct(s.costs, 2) + '</td></tr>';
        }).join('') + '</tbody></table></div>';
    }
    function aligned(m) {      // the method's curve on the shared month axis
      var months = D.backtest.months, off = months.indexOf(m.from);
      return { off: off < 0 ? 0 : off, c: m.curve };
    }
    function renderChart() {
      var months = D.backtest.months, ser = [];
      D.backtest.methods.forEach(function (m) {
        if (!S.on[m.id]) return;
        var a = aligned(m), pts = [];
        if (S.chart === 'growth') { pts.push([a.off - 1 >= 0 ? a.off - 1 : 0, 10000]); a.c.forEach(function (v, i) { pts.push([a.off + i, v]); }); }
        else if (S.chart === 'dd') { var pk = 10000; a.c.forEach(function (v, i) { pk = Math.max(pk, v); pts.push([a.off + i, v / pk - 1]); }); }
        else a.c.forEach(function (v, i) { if (i >= 12) pts.push([a.off + i, v / a.c[i - 12] - 1]); });
        ser.push({ id: m.id, name: m.n, color: METHOD_COLOR[m.id], pts: pts, width: m.id === 'spx' || m.id === S.pick ? 2.2 : 1.4, dash: m.id === 'sixty40' });
      });
      $('pb-legend').innerHTML = D.backtest.methods.map(function (m) {
        return '<button type="button" class="ps-btn pb-mbtn" data-m="' + m.id + '" aria-pressed="' + !!S.on[m.id] + '" style="border-left:3px solid ' + METHOD_COLOR[m.id] + '">' + esc(m.n) + '</button>';
      }).join('');
      var o = S.chart === 'growth' ? { log: true, fmt: function (v) { return usd(v); }, label: 'growth of $10,000' } : S.chart === 'dd' ? { zero: true, label: 'fall from the last high' } : { zero: true, label: 'return over the last 12 months' };
      o.h = 320;
      $('pb-chart').innerHTML = lineSvg(ser, months, o);
      hover($('pb-chart'), $('pb-chart-tip'), function (k) {
        return '<b>' + esc(mlabel(months[k])) + '</b> · ' + ser.map(function (s) {
          var p = s.pts.filter(function (q) { return q[0] === k; })[0];
          return '<span style="color:' + s.color + '">' + esc(s.name.replace(/ \(.*\)/, '')) + ' ' + (p ? (S.chart === 'growth' ? usd(p[1]) : pct(p[1], 1)) : '—') + '</span>';
        }).join(' · ');
      });
    }
    function renderYears() {
      var ms = [MS.spx, MS.sixty40].concat(D.backtest.methods.filter(function (m) { return !m.bench; })).filter(Boolean);
      var ys = Object.keys(MS.spx.years).sort().reverse(), mode = S.yr || 'ret';
      var thisYear = String(new Date().getUTCFullYear());
      $('pb-years').innerHTML = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Year</th>' + ms.map(function (m) { return '<th title="' + esc(m.n) + '">' + esc(m.n.replace('Black-Litterman', 'BL').replace(' (S&P 500 + Treasuries 7-10y)', '').replace('Hierarchical risk parity', 'HRP').replace(' + index hedge', ' + hedge').replace('Market weights (no views)', 'Market wts')) + '</th>'; }).join('') + '</tr></thead><tbody>' +
        ys.map(function (y) {
          return '<tr><td class="l">' + y + (y === thisYear ? ' <span class="ps-dim">so far</span>' : '') + '</td>' + ms.map(function (m) {
            var v = m.years[y], p = m.years[String(+y - 1)], s = MS.spx.years[y];
            var x = mode === 'ret' ? v : mode === 'vs' ? (v != null && s != null ? v - s : null) : (v != null && p != null ? v - p : null);
            return '<td class="ps-h" style="background:' + heat(x, mode === 'ret' ? 0.3 : 0.2) + '">' + (mode === 'ret' ? pct(x, 1) : spct(x, 1)) + '</td>';
          }).join('') + '</tr>';
        }).join('') + '</tbody></table></div>';
    }
    function renderDrawdowns() {
      var ids = ['spx', 'sixty40', 'bl_cautious', 'bl_balanced', 'bl_growth', 'bl_hedged', 'bl_score', 'erc', 'hrp'];
      $('pb-dd').innerHTML = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Method</th><th>Worst</th><th class="l">From the high</th><th class="l">To the bottom</th><th class="l">Back to the high</th><th>Second worst</th><th>Third worst</th></tr></thead><tbody>' +
        ids.filter(function (id) { return MS[id]; }).map(function (id) {
          var m = MS[id], d = m.drawdowns || [];
          return '<tr' + (id === 'spx' ? ' class="ps-pin"' : '') + '><td class="l">' + esc(m.n) + '</td><td class="ps-bad">' + pct(d[0] && d[0].depth, 1) + '</td><td class="l">' + (d[0] ? mlabel(d[0].peak) : '—') + '</td><td class="l">' + (d[0] ? mlabel(d[0].bottom) : '—') + '</td><td class="l">' + (d[0] ? (d[0].rec ? mlabel(d[0].rec) : 'not yet') : '—') + '</td>' +
            '<td>' + (d[1] ? pct(d[1].depth, 1) + ' <span class="ps-dim">' + d[1].bottom.slice(0, 4) + '</span>' : '—') + '</td><td>' + (d[2] ? pct(d[2].depth, 1) + ' <span class="ps-dim">' + d[2].bottom.slice(0, 4) + '</span>' : '—') + '</td></tr>';
        }).join('') + '</tbody></table></div>';
    }

    // ---- 7. weights over time
    function renderWeights() {
      var h = D.backtest.weights[S.wsrc]; if (!h) return;
      var order = ['stocks', 'bonds', 'credit', 'real', 'crypto', 'hedge', 'cash'];
      var layers = order.map(function (c) { return { id: c, color: CLASS_COLOR[c], v: [] }; });
      h.w.forEach(function (row) {
        var by = {}, tot = 0;
        row.forEach(function (x, i) { var c = cls(h.syms[i]); by[c] = (by[c] || 0) + x; tot += x; });
        by.cash = (by.cash || 0) + Math.max(0, 1 - tot);
        layers.forEach(function (l) { l.v.push(by[l.id] || 0); });
      });
      $('pb-wbtns').innerHTML = [['bl_balanced', 'Balanced'], ['bl_growth', 'Growth'], ['bl_score', 'Score'], ['erc', 'Risk parity'], ['hrp', 'HRP']].filter(function (p) { return D.backtest.weights[p[0]]; }).map(function (p) { return '<button type="button" class="ps-btn" data-w="' + p[0] + '" aria-pressed="' + (S.wsrc === p[0]) + '">' + p[1] + '</button>'; }).join('');
      $('pb-wlegend').innerHTML = layers.filter(function (l) { return l.v.some(function (v) { return v > 0.001; }); }).map(function (l) { return '<span><i style="background:' + l.color + ';height:10px"></i>' + esc((D.classes.filter(function (c) { return c.id === l.id; })[0] || { n: l.id === 'hedge' ? 'Index hedge' : l.id }).n) + '</span>'; }).join('');
      $('pb-weights').innerHTML = areaSvg(layers.filter(function (l) { return l.v.some(function (v) { return v > 0.001; }); }), h.months, { label: 'weights over time' });
      hover($('pb-weights'), $('pb-weights-tip'), function (k) {
        var row = h.w[k], parts = [];
        row.forEach(function (x, i) { if (x > 0.004) parts.push([h.syms[i], x]); });
        parts.sort(function (a, b) { return b[1] - a[1]; });
        var cash = Math.max(0, 1 - row.reduce(function (a, b) { return a + b; }, 0));
        return '<b>Set at the end of ' + esc(mlabel(h.months[k])) + '</b> · ' + parts.map(function (p) { return esc(tick(p[0])) + ' ' + pct(p[1], 0); }).join(' · ') + (cash > 0.004 ? ' · cash ' + pct(cash, 0) : '');
      });
    }

    // ---- 8. rebalancing rules
    function renderRebal() {
      var rs = D.backtest.rebalancing || [];
      var best = rs.slice().sort(function (a, b) { return (b.stats.sharpe || -9) - (a.stats.sharpe || -9); })[0];
      $('pb-rebal').innerHTML = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Rule (balanced mix)</th><th>Yearly return</th><th>Volatility</th><th>Worst fall</th><th>Sharpe</th><th>Months with a trade, a year</th><th>Turnover a year</th><th>Costs a year</th></tr></thead><tbody>' +
        rs.map(function (r) {
          var s = r.stats;
          return '<tr><td class="l">' + esc(r.n) + (best && r.id === best.id ? ' <span class="ps-chip" style="color:#5cc8a8">best Sharpe</span>' : '') + '</td><td>' + pct(s.cagr, 2) + '</td><td>' + pct(s.vol, 1) + '</td><td>' + pct(s.max_dd, 1) + '</td><td>' + f2(s.sharpe) + '</td><td>' + (r.trades_per_year != null ? r.trades_per_year.toFixed(1) : '—') + '</td><td>' + (s.turnover * 100).toFixed(0) + '%</td><td>' + pct(s.costs, 2) + '</td></tr>';
        }).join('') + '</tbody></table></div>' +
        '<p class="ps-fine">Every rule follows the same monthly targets; a band rule trades only when a fund drifts past its band, then trades all funds back to target.</p>';
    }

    // ---- 9. what made or lost money
    function renderAttr() {
      var m = MS[S.attr]; if (!m) return;
      var at = m.attribution || {}, ys = Object.keys(at).sort().reverse();
      var cols = ['stocks', 'bonds', 'credit', 'real', 'crypto', 'hedge', 'cash', 'costs', 'compounding'].filter(function (c) { return ys.some(function (y) { return at[y][c] != null && Math.abs(at[y][c]) > 1e-5; }); });
      var nm = { stocks: 'Stocks', bonds: 'Treasuries', credit: 'Corporate + high yield', real: 'Gold + commodities', crypto: 'Bitcoin', hedge: 'Index hedge', cash: 'Cash', costs: 'Trading costs', compounding: 'Compounding' };
      var tot = {}; cols.forEach(function (c) { tot[c] = ys.reduce(function (a, y) { return a + (at[y][c] || 0); }, 0); });
      $('pb-abtns').innerHTML = D.backtest.methods.filter(function (x) { return !x.bench; }).map(function (x) { return '<button type="button" class="ps-btn" data-a="' + x.id + '" aria-pressed="' + (S.attr === x.id) + '">' + esc(x.n.replace('Black-Litterman', 'BL')) + '</button>'; }).join('');
      $('pb-attr').innerHTML = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Year</th><th>Return</th>' + cols.map(function (c) { return '<th>' + nm[c] + '</th>'; }).join('') + '</tr></thead><tbody>' +
        '<tr class="ps-pin"><td class="l">All years, added up</td><td>—</td>' + cols.map(function (c) { return '<td class="ps-h" style="background:' + heat(tot[c], 0.6) + '">' + spct(tot[c], 1) + '</td>'; }).join('') + '</tr>' +
        ys.map(function (y) {
          return '<tr><td class="l">' + y + '</td><td class="ps-h" style="background:' + heat(m.years[y], 0.3) + '">' + spct(m.years[y], 1) + '</td>' + cols.map(function (c) { return '<td class="ps-h" style="background:' + heat(at[y][c], 0.15) + '">' + spct(at[y][c], 1) + '</td>'; }).join('') + '</tr>';
        }).join('') + '</tbody></table></div><p class="ps-fine">Each cell is the points of that year\'s return earned by the asset class (weight at the start of each month × its return that month, added over the year). Costs are the trading costs; compounding is what is left from months building on each other.</p>';
    }

    // ---- 10. views
    function renderViews() {
      var t = D.today, rec = (D.view_model || {}).record || {}, vs = {};
      (t.views || []).forEach(function (v) { vs[v.s] = v; });
      var pk = t.picker && t.picker.views ? t.picker.views : null, pkTrust = 1;
      if (pk) Object.keys(pk).forEach(function (k) { if (pk[k] && pk[k].trust != null) pkTrust = Math.min(pkTrust, pk[k].trust); });
      var syms = t.syms.slice().sort(function (a, b) { return a === 'SPY' ? -1 : b === 'SPY' ? 1 : t.mu[t.syms.indexOf(b)] - t.mu[t.syms.indexOf(a)]; });
      $('pb-views').innerHTML = '<div class="ps-tiles">' +
        '<div class="ps-tile"><div class="ps-tl">Where the views come from</div><div class="ps-tv">' + (t.picker ? 'Trend rule + picker' : 'Trend rule') + '</div><div class="ps-ts">' + (t.picker ? '12-1 month momentum and the 10-month trend, plus the asset picker\'s 12-month estimates at ' + pct(pkTrust, 0) + ' of the trust (its methods have not beaten their plain baskets since 2011), all blended with market weights' : '12-1 month momentum and the 10-month trend, fitted only on earlier months') + '</div></div>' +
        '<div class="ps-tile"><div class="ps-tl">Rule\'s record, out of sample</div><div class="ps-tv">' + pct(rec.hit_rate, 0) + '</div><div class="ps-ts">of ' + (rec.views || 0).toLocaleString('en-US') + ' monthly calls had the right sign · rank IC ' + f2(rec.ic) + ' (t ' + f2(rec.ic_t) + ')</div></div>' +
        '<div class="ps-tile"><div class="ps-tl">Top third minus bottom third</div><div class="ps-tv ' + ((rec.top_minus_bottom_yearly || 0) > 0 ? 'ps-good' : 'ps-bad') + '">' + spct(rec.top_minus_bottom_yearly, 1) + '</div><div class="ps-ts">a year, funds the rule liked most against least, next month</div></div>' +
        '<div class="ps-tile"><div class="ps-tl">Trust in the views today</div><div class="ps-tv">' + f2(t.view_confidence) + '</div><div class="ps-ts">from the rule\'s own t-statistics (0.25 weak to 1.5 strong) · covariance shrunk ' + pct(t.shrink, 0) + ' towards equal correlations</div></div></div>' +
        '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Fund</th><th>Market weights imply</th><th>Trend rule view</th>' + (pk ? '<th>Picker estimate</th>' : '') + '<th>Blended</th><th title="return over the last 12 months skipping the latest one, divided by the yearly volatility">12-1 momentum ÷ volatility</th><th>Above 10-month average</th><th>Volatility</th><th>Beta</th></tr></thead><tbody>' +
        syms.map(function (s) {
          var i = t.syms.indexOf(s), v = vs[s] || {};
          return '<tr' + (s === 'SPY' ? ' class="ps-pin"' : '') + '><td class="l"><b>' + esc(tick(s)) + '</b><span class="ps-sym">' + esc(name(s)) + '</span></td><td>' + pct(t.pi[i] + rf(), 1) + '</td><td>' + (v.q != null ? pct(v.q + rf(), 1) : '—') + '</td>' + (pk ? '<td>' + (pk[s] ? pct((typeof pk[s] === 'object' ? pk[s].q : pk[s] - rf()) + rf(), 1) + (pk[s].n ? '<span class="ps-dim"> · ' + pk[s].n + ' like months</span>' : '') : '—') + '</td>' : '') + '<td class="' + (t.mu[i] > t.pi[i] ? 'ps-good' : 'ps-bad') + '">' + pct(t.mu[i] + rf(), 1) + '</td>' +
            '<td>' + (v.mom == null || !isFinite(v.mom) ? '—' : (v.mom > 0 ? '+' : '') + v.mom.toFixed(2)) + '</td><td>' + (v.trend == null ? '—' : v.trend > 0 ? '<span class="ps-good">yes</span>' : '<span class="ps-bad">no</span>') + '</td><td>' + pct(Math.sqrt(t.sigma[i][i]), 1) + '</td><td>' + f2(t.betas[i]) + '</td></tr>';
        }).join('') + '</tbody></table></div><p class="ps-fine">Yearly returns, cash included. Black-Litterman starts from the returns that would make today\'s market weights the right portfolio and moves them towards each view in proportion to how much the view is trusted.</p>';
    }

    // ---- 11. funds and history
    function renderAssets() {
      $('pb-assets').innerHTML = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Fund</th><th class="l">Class</th><th class="l">History from</th><th class="l">Real fund from</th><th class="l">Built before that from</th><th>Built vs real: correlation</th><th>Tracking error</th><th>Gap a year</th><th>Cap</th></tr></thead><tbody>' +
        D.assets.map(function (a) {
          var b = a.built, ck = b && b.check;
          return '<tr' + (a.s === 'SPY' ? ' class="ps-pin"' : '') + '><td class="l"><b>' + esc(tick(a.s)) + '</b><span class="ps-sym">' + esc(a.n) + '</span></td><td class="l">' + esc(a.c) + '</td><td class="l">' + esc(a.from || '—') + '</td><td class="l">' + esc(a.real_from || a.from || '—') + '</td>' +
            '<td class="l">' + (b ? esc(b.how === 'treasury' ? 'FRED yields ' + [].concat(b.src).join(' + ') + ' as par bonds' : b.how === 'index' ? 'ICE BofA index ' + [].concat(b.src).join('') : b.how === 'bill' ? '3-month bill rate' : 'gold price ' + [].concat(b.src).join('')) + (b.fee ? ', less ' + pct(b.fee, 2) + ' fee' : '') : '<span class="ps-dim">fund only</span>') + '</td>' +
            '<td>' + (ck ? f2(ck.corr) : '—') + '</td><td>' + (ck ? pct(ck.tracking_error, 1) : '—') + '</td><td>' + (ck ? spct(ck.gap_yearly, 2) : '—') + '</td><td>' + pct(a.cap, 0) + '</td></tr>';
        }).join('') + '</tbody></table></div>';
      $('pb-method').innerHTML = (D.method || []).map(function (p) { return '<p class="ps-note">' + esc(p) + '</p>'; }).join('') +
        '<p class="ps-fine">Sources: <a href="' + esc(D.source.url) + '" target="_blank" rel="noopener">Financial Modeling Prep</a> (dividend-adjusted closes) and <a href="' + esc(D.source.fred) + '" target="_blank" rel="noopener">FRED</a> (Treasury yields, ICE BofA indexes, 3-month bills, the dollar, oil). Engine ' + esc(D.engine) + ' ' + esc(D.version) + ', run ' + esc(String(D.generated_at).slice(0, 16).replace('T', ' ')) + ' UTC. Past results do not promise future ones.</p>';
    }

    function wire() {
      doc.addEventListener('click', function (e) {
        var b = e.target.closest && e.target.closest('button'); if (!b) return;
        if (b.hasAttribute('data-pick') && !b.disabled) { S.pick = b.getAttribute('data-pick'); save({ pick: S.pick }); renderPick(); renderChart(); }
        else if (b.hasAttribute('data-m')) { var id = b.getAttribute('data-m'); S.on[id] = !S.on[id]; save({ on: S.on }); renderChart(); }
        else if (b.hasAttribute('data-chart')) { S.chart = b.getAttribute('data-chart'); Array.prototype.forEach.call(doc.querySelectorAll('[data-chart]'), function (x) { x.setAttribute('aria-pressed', x === b); }); renderChart(); }
        else if (b.hasAttribute('data-yr')) { S.yr = b.getAttribute('data-yr'); Array.prototype.forEach.call(doc.querySelectorAll('[data-yr]'), function (x) { x.setAttribute('aria-pressed', x === b); }); renderYears(); }
        else if (b.hasAttribute('data-w')) { S.wsrc = b.getAttribute('data-w'); renderWeights(); }
        else if (b.hasAttribute('data-a')) { S.attr = b.getAttribute('data-a'); renderAttr(); }
        else if (b.id === 'pb-l-run') runLimits();
        else if (b.id === 'pb-load') { var h = riskHoldings(); if (h) { $('pb-hold').value = h.text; if (h.value) $('pb-hval2').value = h.value; renderHoldings(); } }
      });
      Array.prototype.forEach.call(doc.querySelectorAll('#s-limits input[type=range]'), function (r) { r.addEventListener('input', function () { showRange(r); }); });
      $('pb-value').addEventListener('input', function () { save({ value: $('pb-value').value }); renderPick(); }); // the amount typed stays, like the limits beside it (2026-12-22)
      $('pb-hval').addEventListener('input', function () { save({ hedge_value: $('pb-hval').value }); renderHedge(current()); });
      $('pb-htarget').addEventListener('change', function () { renderHedge(current()); });
      $('pb-hold').addEventListener('input', renderHoldings);
      $('pb-hval2').addEventListener('input', renderHoldings);
    }

    function start() {
      status('Reading the portfolio builder…');
      gj(DOC).then(function (d) {
        D = d;
        D.assets.forEach(function (a) { BY[a.s] = a; });
        D.backtest.methods.forEach(function (m) { MS[m.id] = m; });
        var st = load();
        S.pick = st.pick && (st.pick !== 'custom') && (PICKS.some(function (p) { return p[0] === st.pick; })) ? st.pick : 'bl_balanced';
        if (st.value) $('pb-value').value = st.value;
        if (st.hedge_value) $('pb-hval').value = st.hedge_value;
        S.on = st.on || { spx: true, sixty40: true, bl_balanced: true, bl_growth: true, bl_hedged: true, hrp: true };
        if (st.holdings) { $('pb-hold').value = st.holdings; if (st.hvalue) $('pb-hval2').value = st.hvalue; }
        else { var rh = riskHoldings(); if (rh) { $('pb-hold').value = rh.text; if (rh.value) $('pb-hval2').value = rh.value; } }
        $('pb-load').disabled = !riskHoldings();
        var sp = MS.spx, best = D.backtest.methods.filter(function (m) { return !m.bench; }).sort(function (a, b) { return (b.stats.sharpe || -9) - (a.stats.sharpe || -9); })[0];
        status('Set at the end of <b>' + esc(mlabel(D.decided_at)) + '</b> from data up to then · tested month by month from ' + esc(mlabel(sp.from)) + ' to ' + esc(mlabel(sp.to)) +
          (best ? ' · best return for the risk: <b>' + esc(best.n) + '</b>, ' + pct(best.stats.cagr, 1) + ' a year with a worst fall of ' + pct(best.stats.max_dd, 1) + ' (S&amp;P 500 ' + pct(sp.stats.cagr, 1) + ', ' + pct(sp.stats.max_dd, 1) + ')' : '') + '.');
        renderLimits(); renderPick(); renderCompare(); renderChart(); renderYears(); renderDrawdowns(); renderWeights(); renderRebal(); renderAttr(); renderViews(); renderAssets();
      }).catch(function (e) { status('<span class="ps-bad">Could not read the portfolio builder (' + esc(e && e.message || e) + '). It is written every evening after the close.</span>'); });
    }
    wire();
    start();
    win.jhPortfolioBuilder = { state: function () { return { pick: S.pick, loaded: !!D, as_of: D && D.as_of, methods: D ? D.backtest.methods.length : 0, custom: !!S.custom }; }, runLimits: runLimits };
  }

  return {
    VERSION: VERSION, inv: inv, qp: qp, constraintRows: constraintRows, cleanWeights: cleanWeights, vol: vol, targetVol: targetVol,
    riskContrib: riskContrib, hedgeShare: hedgeShare, parseHoldings: parseHoldings, mapHoldings: mapHoldings, driftTrades: driftTrades,
    lineSvg: lineSvg, areaSvg: areaSvg, mount: mount
  };
});
