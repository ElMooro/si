/* jh-risk-engine.js 1.0.0 - portfolio risk engine page (risk-engine.html).

   Khalid, 2026-12-17 05:06 UTC, on a list that included "Portfolio risk engine: value at risk, expected loss in a crash,
   and your holdings run through 2008, 2020 and 2022 crisis replays": "I like these build all of them".

   Reads the shelf justhodl-risk-engine writes every day after the close: data/risk-engine.json (symbols, crises,
   scenarios, reference portfolios), data/risk-engine/calendar.json (trading days since 1995-12-29) and
   data/risk-engine/s/<SYMBOL>.json (dividend-adjusted daily returns on that calendar, a marked stand-in before the
   symbol traded). Every number about the reader's holdings is worked out here, in the browser: the holdings are kept
   in this browser only (localStorage "jh-riskengine") and never sent anywhere.

   window.JHRiskEngine: the pure math (also loaded by tests/risk-engine.test.js under node) and mount(window). */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHRiskEngine = api;
})(typeof window === 'object' ? window : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var STORE = 'jh-riskengine';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var COIN = { BTC: 'BTCUSD', 'BTC-USD': 'BTCUSD', BTCUSDT: 'BTCUSD', XBT: 'BTCUSD', ETH: 'ETHUSD', 'ETH-USD': 'ETHUSD', ETHUSDT: 'ETHUSD', SOL: 'SOLUSD', 'SOL-USD': 'SOLUSD', SOLUSDT: 'SOLUSD' };
  var EXAMPLE_N = 10;

  // ------------------------------------------------------------------ pure math
  function sym(raw) {
    var s = String(raw || '').trim().toUpperCase();
    var i = s.indexOf(':'); if (i >= 0) s = s.slice(i + 1);
    s = s.replace(/\./g, '-').replace(/^\$/, '');
    return COIN[s] || s;
  }
  function num(txt) {
    var m = String(txt).replace(/[$,\s]/g, '').match(/^([0-9]*\.?[0-9]+)([KMB]?)$/i);
    if (!m) return null;
    return +m[1] * ({ '': 1, K: 1e3, M: 1e6, B: 1e9 })[m[2].toUpperCase()];
  }
  /* "AAPL 25000", "AAPL $25k", "AAPL 25%", "AAPL" (shares what the portfolio value leaves), one per line or comma. */
  function parseHoldings(text, value) {
    var rows = [], bad = [], seen = {};
    String(text || '').split(/[\n,;]+/).forEach(function (part) {
      part = part.trim(); if (!part) return;
      var m = part.match(/^([A-Za-z0-9.^=:\-$]{1,24})(?:\s+|\s*[:=]\s*)?(.*)$/);
      if (!m) { bad.push(part); return; }
      var s = sym(m[1]), rest = (m[2] || '').trim(), row = { s: s, d: null, p: null };
      if (!s || seen[s]) { if (!s) bad.push(part); return; }
      if (rest) {
        if (/%$/.test(rest)) { var p = num(rest.slice(0, -1)); if (p == null) { bad.push(part); return; } row.p = p / 100; }
        else { var d = num(rest); if (d == null) { bad.push(part); return; } row.d = d; }
      }
      seen[s] = 1; rows.push(row);
    });
    value = +value > 0 ? +value : 1e6;
    var fixed = 0, open = 0;
    rows.forEach(function (r) { if (r.p != null) r.d = r.p * value; if (r.d != null) fixed += r.d; else open++; });
    var left = Math.max(0, value - fixed);
    rows.forEach(function (r) { if (r.d == null) r.d = open ? left / open : 0; });
    rows = rows.filter(function (r) { return r.d > 0; });
    var total = rows.reduce(function (a, r) { return a + r.d; }, 0);
    rows.forEach(function (r) { r.w = total ? r.d / total : 0; });
    return { rows: rows, bad: bad, total: total };
  }

  function unpack(file, useProxy) {
    var sc = file.scale || 1e5, r = file.r || [], out = new Array(r.length), cut = useProxy ? 0 : (file.i0 || 0);
    for (var k = 0; k < r.length; k++) out[k] = (r[k] == null || k < cut) ? null : r[k] / sc;
    return out;
  }
  function firstDay(ret) { for (var k = 0; k < ret.length; k++) if (ret[k] != null) return k; return -1; }
  /* returns from closes (data proxy bars) laid on the calendar: last close on or before each day, gaps of 7+ days end it */
  function alignBars(bars, cal) {
    var out = new Array(cal.length), j = 0, last = null, lastD = null, prev = null;
    for (var k = 0; k < cal.length; k++) {
      while (j < bars.length && bars[j].d <= cal[k]) { last = bars[j].c; lastD = bars[j].d; j++; }
      var cur = (last != null && (Date.parse(cal[k]) - Date.parse(lastD)) / 864e5 <= 7) ? last : null;
      out[k] = (prev != null && cur != null) ? cur / prev - 1 : null;
      prev = cur;
    }
    return out;
  }

  /* daily returns of the portfolio held at constant weights (put back to target every day), from `start`. */
  function portfolio(R, w, n) {
    var start = 0;
    R.forEach(function (r) { start = Math.max(start, firstDay(r)); });
    var p = new Array(n), gaps = 0;
    for (var k = 0; k < n; k++) {
      if (k < start) { p[k] = null; continue; }
      var x = 0;
      for (var i = 0; i < R.length; i++) { var v = R[i][k]; if (v == null) { gaps++; v = 0; } x += w[i] * v; }
      p[k] = x;
    }
    return { r: p, start: start, gaps: gaps };
  }
  function vals(r, from, to) {
    var out = [];
    for (var k = Math.max(0, from); k < Math.min(r.length, to); k++) if (r[k] != null) out.push(r[k]);
    return out;
  }
  function sorted(xs) { return xs.slice().sort(function (a, b) { return a - b; }); }
  function quantile(s, p) {           // s sorted ascending; linear interpolation
    if (!s.length) return null;
    var h = (s.length - 1) * p, lo = Math.floor(h), hi = Math.ceil(h);
    return s[lo] + (s[hi] - s[lo]) * (h - lo);
  }
  /* value at risk and expected shortfall as positive losses (fractions of the portfolio). */
  function histVaR(xs, a) { var s = sorted(xs); var q = quantile(s, 1 - a); return q == null ? null : -q; }
  function histES(xs, a) {
    var s = sorted(xs); if (!s.length) return null;
    var m = Math.max(1, Math.floor(s.length * (1 - a))), t = 0;
    for (var i = 0; i < m; i++) t += s[i];
    return -t / m;
  }
  function mean(xs) { var t = 0; for (var i = 0; i < xs.length; i++) t += xs[i]; return xs.length ? t / xs.length : 0; }
  function sd(xs) { if (xs.length < 2) return 0; var m = mean(xs), t = 0; for (var i = 0; i < xs.length; i++) t += (xs[i] - m) * (xs[i] - m); return Math.sqrt(t / (xs.length - 1)); }
  function moments(xs) {
    var m = mean(xs), s = sd(xs), n = xs.length, s3 = 0, s4 = 0;
    for (var i = 0; i < n; i++) { var z = (xs[i] - m) / (s || 1); s3 += z * z * z; s4 += z * z * z * z; }
    return { mean: m, sd: s, skew: n ? s3 / n : 0, kurt: n ? s4 / n - 3 : 0 };
  }
  /* standard normal quantile (Acklam) */
  function zq(p) {
    var a = [-39.69683028665376, 220.9460984245205, -275.9285104469687, 138.357751867269, -30.66479806614716, 2.506628277459239],
        b = [-54.47609879822406, 161.5858368580409, -155.6989798598866, 66.80131188771972, -13.28068155288572],
        c = [-0.007784894002430293, -0.3223964580411365, -2.400758277161838, -2.549732539343734, 4.374664141464968, 2.938163982698783],
        d = [0.007784695709041462, 0.3224671290700398, 2.445134137142996, 3.754408661907416], q, r;
    if (p < 0.02425) { q = Math.sqrt(-2 * Math.log(p)); return (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5]) / ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1); }
    if (p > 1 - 0.02425) return -zq(1 - p);
    q = p - 0.5; r = q * q;
    return (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * q / (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1);
  }
  function phi(z) { return Math.exp(-z * z / 2) / Math.sqrt(2 * Math.PI); }
  function normVaR(m, s, a) { return -(m + s * zq(1 - a)); }
  function normES(m, s, a) { var z = zq(1 - a); return -(m - s * phi(z) / (1 - a)); }
  function ewmaSd(xs, lam) {
    lam = lam || 0.94;
    if (xs.length < 30) return sd(xs);
    var v = 0, n0 = Math.min(30, xs.length);
    for (var i = 0; i < n0; i++) v += xs[i] * xs[i];
    v /= n0;
    for (i = n0; i < xs.length; i++) v = lam * v + (1 - lam) * xs[i] * xs[i];
    return Math.sqrt(v);
  }
  function cornishFisherVaR(xs, a) {
    var mo = moments(xs), z = zq(1 - a), S = mo.skew, K = mo.kurt;
    var zc = z + (z * z - 1) * S / 6 + (z * z * z - 3 * z) * K / 24 - (2 * z * z * z - 5 * z) * S * S / 36;
    return -(mo.mean + mo.sd * zc);
  }
  /* overlapping h-day compounded returns */
  function horizon(xs, h) {
    var out = [];
    for (var i = 0; i + h <= xs.length; i++) { var g = 1; for (var j = i; j < i + h; j++) g *= 1 + xs[j]; out.push(g - 1); }
    return out;
  }
  /* back test of a one-day 99% historical VaR over the last `days`, each day's VaR from the `look` days before it */
  function backtest(r, start, days, look, a) {
    days = days || 250; look = look || 500; a = a || 0.99;
    var n = r.length, from = Math.max(start + look, n - days), hits = [], rows = [];
    for (var k = from; k < n; k++) {
      if (r[k] == null) continue;
      var v = histVaR(vals(r, k - look, k), a);
      if (v == null) continue;
      var hit = r[k] < -v; rows.push([k, r[k], v, hit]); if (hit) hits.push(k);
    }
    var T = rows.length, x = hits.length, p = 1 - a, lr = null, pv = null;
    if (T) {
      var ph = x / T;
      var l0 = (T - x) * Math.log(1 - p) + x * Math.log(p);
      var l1 = (x === 0 ? T * Math.log(1) : (T - x === 0 ? 0 : (T - x) * Math.log(1 - ph)) + x * Math.log(ph));
      lr = Math.max(0, -2 * (l0 - l1));
      pv = chi1(lr);
    }
    var zone = x <= 4 ? 'green' : x <= 9 ? 'yellow' : 'red';
    return { rows: rows, days: T, hits: x, expected: T * p, lr: lr, p: pv, zone: zone };
  }
  function chi1(x) { return 1 - erf(Math.sqrt(x / 2)); }   // upper tail of chi-square with one degree of freedom
  function erf(x) {
    var t = 1 / (1 + 0.3275911 * Math.abs(x));
    var y = 1 - (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t * Math.exp(-x * x);
    return x >= 0 ? y : -y;
  }
  /* covariance matrix of the holdings over [from, n) with missing days as no move */
  function cov(R, from, to) {
    var m = R.length, mu = [], C = [], T = 0, i, j, k;
    for (i = 0; i < m; i++) { mu.push(0); C.push(new Array(m).fill(0)); }
    for (k = from; k < to; k++) { T++; for (i = 0; i < m; i++) mu[i] += R[i][k] || 0; }
    if (T < 2) return null;
    for (i = 0; i < m; i++) mu[i] /= T;
    for (k = from; k < to; k++) for (i = 0; i < m; i++) { var a = (R[i][k] || 0) - mu[i]; for (j = i; j < m; j++) C[i][j] += a * ((R[j][k] || 0) - mu[j]); }
    for (i = 0; i < m; i++) for (j = i; j < m; j++) { C[i][j] /= (T - 1); C[j][i] = C[i][j]; }
    return C;
  }
  function corrOf(C) {
    return C.map(function (row, i) { return row.map(function (v, j) { var d = Math.sqrt(C[i][i] * C[j][j]); return d > 0 ? v / d : 0; }); });
  }
  /* Euler split of a normal VaR over the holdings: component_i = w_i (C w)_i / sigma_p * z; adds up to the total */
  function components(C, w, a) {
    var m = w.length, Cw = [], v = 0, i, j;
    for (i = 0; i < m; i++) { var t = 0; for (j = 0; j < m; j++) t += C[i][j] * w[j]; Cw.push(t); v += w[i] * t; }
    var s = Math.sqrt(Math.max(v, 0)), z = -zq(1 - a);
    return { sigma: s, comp: w.map(function (wi, i) { return s > 0 ? wi * Cw[i] / s * z : 0; }), marginal: Cw.map(function (c) { return s > 0 ? c / s * z : 0; }) };
  }
  /* each holding's average loss on the portfolio's worst days (historical expected shortfall, split) */
  function esSplit(R, w, p, from, to, a) {
    var days = [];
    for (var k = from; k < to; k++) if (p[k] != null) days.push(k);
    days.sort(function (x, y) { return p[x] - p[y]; });
    var m = Math.max(1, Math.floor(days.length * (1 - a))), out = w.map(function () { return 0; });
    for (var t = 0; t < m; t++) for (var i = 0; i < w.length; i++) out[i] += w[i] * (R[i][days[t]] || 0);
    return out.map(function (x) { return -x / m; });
  }
  /* buy and hold through a window: the portfolio's path, each holding's own return and its part of the result */
  function replay(R, w, i, j, bench) {
    var g = w.map(function () { return 1; }), path = [0], bpath = [0], bg = 1, peak = 1, dd = 0, missing = 0;
    R.forEach(function (r, h) { for (var k = i + 1; k <= j; k++) if (r[k] == null) { missing += w[h]; break; } });
    for (var k = i + 1; k <= j; k++) {
      var v = 0;
      for (var h = 0; h < w.length; h++) { g[h] *= 1 + (R[h][k] || 0); v += w[h] * g[h]; }
      path.push(v - 1); peak = Math.max(peak, v); dd = Math.min(dd, v / peak - 1);
      if (bench) { bg *= 1 + (bench[k] || 0); bpath.push(bg - 1); }
    }
    var total = path[path.length - 1];
    return { ret: total, path: path, bench: bench ? bg - 1 : null, bpath: bpath, maxdd: dd, own: g.map(function (x) { return x - 1; }),
             part: g.map(function (x, h) { return w[h] * (x - 1); }), missing: missing };
  }
  function drawdowns(r, start) {
    var g = 1, peak = 1, out = new Array(r.length).fill(null), worst = 0, at = null;
    for (var k = start; k < r.length; k++) { g *= 1 + (r[k] || 0); peak = Math.max(peak, g); out[k] = g / peak - 1; if (out[k] < worst) { worst = out[k]; at = k; } }
    return { dd: out, worst: worst, at: at };
  }
  /* rolling one-year volatility and 99% historical VaR at each month end since the portfolio's start */
  function rolling(r, start, cal) {
    var out = [];
    for (var k = start + 252; k < r.length; k++) {
      var end = k === r.length - 1 || cal[k + 1].slice(0, 7) !== cal[k].slice(0, 7);
      if (!end) continue;
      var xs = vals(r, k - 251, k + 1);
      out.push({ k: k, d: cal[k], vol: sd(xs) * Math.sqrt(252), var99: histVaR(xs, 0.99) });
    }
    return out;
  }
  function years(r, start, cal) {
    var out = {}, order = [];
    for (var k = start; k < r.length; k++) {
      if (r[k] == null) continue;
      var y = cal[k].slice(0, 4);
      if (!out[y]) { out[y] = { y: y, g: 1, worst: 0, xs: [] }; order.push(y); }
      out[y].g *= 1 + r[k]; out[y].worst = Math.min(out[y].worst, r[k]); out[y].xs.push(r[k]);
    }
    return order.map(function (y) { var o = out[y]; return { y: y, ret: o.g - 1, worst: o.worst, var99: histVaR(o.xs, 0.99), days: o.xs.length }; });
  }
  function scenario(w, betas, f, shock, kind) {
    var parts = w.map(function (wi, i) { var b = (betas[i] || {})[f]; return b == null ? null : wi * b * shock; });
    var tot = parts.reduce(function (a, x) { return a + (x || 0); }, 0);
    return { ret: tot, parts: parts, missing: parts.reduce(function (a, x, i) { return a + (x == null ? w[i] : 0); }, 0) };
  }
  function concentration(w) {
    var s = w.slice().sort(function (a, b) { return b - a; }), hh = 0;
    w.forEach(function (x) { hh += x * x; });
    return { top: s[0] || 0, top5: s.slice(0, 5).reduce(function (a, x) { return a + x; }, 0), effN: hh ? 1 / hh : 0, hhi: hh };
  }

  /* factor model split (justhodl-factor-model's exposures.json): holdings [{s, w}] with w a share of the whole portfolio.
     Stocks the model does not cover are left out of this split and reported as `outside`. */
  function factorRisk(expo, holdings) {
    if (!expo || !expo.stocks || !expo.cov_annual) return null;
    var F = expo.factors, C = expo.cov_annual, nS = expo.sectors.length, st = expo.styles, x = F.map(function () { return 0; });
    var spec = 0, inside = 0, used = [];
    holdings.forEach(function (h) {
      var row = expo.stocks[h.s] || expo.stocks[h.s.replace(/-/g, '.')];
      if (!row) return;
      inside += h.w; used.push(h.s);
      x[0] += h.w; x[1 + row[0]] += h.w;
      for (var k = 0; k < st.length; k++) x[1 + nS + k] += h.w * (row[3 + k] || 0);
      spec += h.w * h.w * (row[2] || 0) * (row[2] || 0);
    });
    if (!inside) return { inside: 0, used: [] };
    var Cx = x.map(function (_, i) { var t = 0; for (var j = 0; j < x.length; j++) t += C[i][j] * x[j]; return t; });
    var part = x.map(function (v, i) { return v * Cx[i]; }), fvar = part.reduce(function (a, v) { return a + v; }, 0), tot = fvar + spec;
    var grp = { market: part[0], sectors: 0, styles: 0, specific: spec };
    for (var i = 1; i <= nS; i++) grp.sectors += part[i];
    for (i = 1 + nS; i < x.length; i++) grp.styles += part[i];
    return { inside: inside, used: used, x: x, part: part, factorVar: fvar, specVar: spec, vol: Math.sqrt(Math.max(tot, 0)), group: grp, total: tot,
             styles: st.map(function (id, k) { return { id: id, name: (expo.factor_names || [])[1 + nS + k] || id, x: x[1 + nS + k], share: tot ? part[1 + nS + k] / tot : 0 }; }),
             sectors: expo.sectors.map(function (n, k) { return { name: n, x: x[1 + k], share: tot ? part[1 + k] / tot : 0 }; }) };
  }

  /* everything the page shows about one portfolio */
  function analyse(input) {
    var cal = input.cal, n = cal.length, R = input.R, w = input.w, spy = input.spy;
    var P = portfolio(R, w, n), r = P.r, start = P.start;
    if (start < 0 || n - start < 260) return { error: 'the holdings share only ' + Math.max(0, n - start) + ' trading days; at least 260 are needed' };
    var y1 = vals(r, n - 252, n), y3 = vals(r, n - 756, n), all = vals(r, start, n);
    var m1 = moments(y1), m3 = moments(y3);
    var stressI = input.stress ? input.stress : null, sx = [];
    if (stressI) sx = vals(r, stressI[0], stressI[1] + 1);
    var M = [
      { id: 'h1', name: 'Historical, last year', v95: histVaR(y1, 0.95), v99: histVaR(y1, 0.99), e975: histES(y1, 0.975), e99: histES(y1, 0.99) },
      { id: 'h3', name: 'Historical, last 3 years', v95: histVaR(y3, 0.95), v99: histVaR(y3, 0.99), e975: histES(y3, 0.975), e99: histES(y3, 0.99) },
      { id: 'hall', name: 'Historical, since ' + cal[start].slice(0, 4), v95: histVaR(all, 0.95), v99: histVaR(all, 0.99), e975: histES(all, 0.975), e99: histES(all, 0.99) },
      { id: 'norm', name: 'Normal (bell curve), last year', v95: normVaR(m1.mean, m1.sd, 0.95), v99: normVaR(m1.mean, m1.sd, 0.99), e975: normES(m1.mean, m1.sd, 0.975), e99: normES(m1.mean, m1.sd, 0.99) },
      { id: 'ewma', name: 'Recent weighted (EWMA 0.94)', v95: normVaR(0, ewmaSd(y3), 0.95), v99: normVaR(0, ewmaSd(y3), 0.99), e975: normES(0, ewmaSd(y3), 0.975), e99: normES(0, ewmaSd(y3), 0.99) },
      { id: 'cf', name: 'Fat-tail adjusted (Cornish-Fisher), 3 years', v95: cornishFisherVaR(y3, 0.95), v99: cornishFisherVaR(y3, 0.99), e975: null, e99: null }
    ];
    if (sx.length > 120) M.push({ id: 'stress', name: 'Stressed: ' + (input.stressName || '2008-09'), v95: histVaR(sx, 0.95), v99: histVaR(sx, 0.99), e975: histES(sx, 0.975), e99: histES(sx, 0.99) });
    var h10 = horizon(y3, 10);
    var ten = { sqrt: (M[1].v99 || 0) * Math.sqrt(10), overlap: histVaR(h10, 0.99), es: histES(h10, 0.975) };
    var bt = backtest(r, start, 250, 500, 0.99);
    var covFrom = Math.max(start, n - 756), C = cov(R, covFrom, n), C1 = cov(R, Math.max(start, n - 252), n);
    var comp = C ? components(C, w, 0.99) : null, es = esSplit(R, w, r, covFrom, n, 0.975);
    var dd = drawdowns(r, start);
    var crises = (input.crises || []).map(function (c) {
      var rp = replay(R, w, c.i, c.j, spy);
      return { c: c, ok: c.i >= start, rp: rp };
    });
    var sc = (input.scenarios || []).map(function (s) {
      var f = (input.factors || []).filter(function (x) { return x.id === s.f; })[0] || {};
      return { s: s, f: f, x: scenario(w, input.betas || [], s.f, s.shock, f.kind) };
    });
    return {
      start: start, gaps: P.gaps, r: r, methods: M, ten: ten, backtest: bt, cov: C, corr: C1 ? corrOf(C1) : null, comp: comp, es: es,
      dd: dd, crises: crises, scenarios: sc, rolling: rolling(r, start, cal), years: years(r, start, cal), conc: concentration(w),
      vol1: m1.sd * Math.sqrt(252), vol3: m3.sd * Math.sqrt(252), skew: m3.skew, kurt: m3.kurt, y3: y3, y1: y1
    };
  }

  // ------------------------------------------------------------------ page helpers
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function pct(v, d) { return v == null || !isFinite(v) ? '—' : (v * 100).toFixed(d == null ? 1 : d) + '%'; }
  function spct(v, d) { return v == null || !isFinite(v) ? '—' : (v > 0 ? '+' : '') + (v * 100).toFixed(d == null ? 1 : d) + '%'; }
  function usd(v) {
    if (v == null || !isFinite(v)) return '—';
    var a = Math.abs(v), s = v < 0 ? '-$' : '$';
    if (a >= 1e9) return s + (a / 1e9).toFixed(2) + 'B';
    if (a >= 1e6) return s + (a / 1e6).toFixed(2) + 'M';
    if (a >= 1e4) return s + Math.round(a / 1e3).toLocaleString('en-US') + 'K';
    return s + Math.round(a).toLocaleString('en-US');
  }
  function heat(v, span) {      // red for losses, green for gains
    if (v == null || !isFinite(v)) return '#1b1912';
    var t = Math.max(-1, Math.min(1, v / (span || 0.3)));
    if (t < 0) return 'rgba(224,122,106,' + (0.18 + 0.75 * -t).toFixed(3) + ')';
    return 'rgba(92,200,168,' + (0.18 + 0.75 * t).toFixed(3) + ')';
  }
  function corrColor(v) {
    var t = Math.max(-1, Math.min(1, v || 0));
    return t >= 0 ? 'rgba(224,122,106,' + (0.12 + 0.8 * t).toFixed(3) + ')' : 'rgba(92,200,168,' + (0.12 + 0.8 * -t).toFixed(3) + ')';
  }
  /* line chart over calendar indexes: series [{name, color, pts:[[k, y]], dash}] */
  function lineSvg(series, cal, o) {
    o = o || {};
    var W = o.w || 1100, H = o.h || 260, L = 58, Rr = 12, T = 12, B = 26, xs = [], ys = [];
    series.forEach(function (s) { s.pts.forEach(function (p) { xs.push(p[0]); ys.push(p[1]); }); });
    if (!xs.length) return '<p class="ps-note">No data.</p>';
    var x0 = Math.min.apply(null, xs), x1 = Math.max.apply(null, xs), y0 = Math.min.apply(null, ys), y1 = Math.max.apply(null, ys);
    if (o.zero) { y0 = Math.min(y0, 0); y1 = Math.max(y1, 0); }
    if (y1 === y0) { y1 += 0.01; y0 -= 0.01; }
    var pad = (y1 - y0) * 0.06; y0 -= pad; y1 += pad;
    var X = function (k) { return L + (k - x0) / ((x1 - x0) || 1) * (W - L - Rr); }, Y = function (v) { return T + (y1 - v) / (y1 - y0) * (H - T - B); };
    var g = '', i, fmt = o.fmt || function (v) { return pct(v, 0); };
    for (i = 0; i <= 4; i++) { var v = y0 + (y1 - y0) * i / 4; g += '<line x1="' + L + '" x2="' + (W - Rr) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="#2B2820"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + esc(fmt(v)) + '</text>'; }
    if (o.zero) g += '<line x1="' + L + '" x2="' + (W - Rr) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#3A3628"/>';
    var ticks = o.ticks || 6;
    for (i = 0; i <= ticks; i++) { var k = Math.round(x0 + (x1 - x0) * i / ticks); g += '<text class="ps-ax" x="' + X(k).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="' + (i === 0 ? 'start' : i === ticks ? 'end' : 'middle') + '">' + esc(o.xfmt ? o.xfmt(k) : (cal[k] || '').slice(0, o.span > 800 ? 4 : 7)) + '</text>'; }
    (o.bands || []).forEach(function (b) { g += '<rect x="' + X(b[0]).toFixed(1) + '" y="' + T + '" width="' + Math.max(1, X(b[1]) - X(b[0])).toFixed(1) + '" height="' + (H - T - B) + '" fill="rgba(240,180,41,.07)"/>'; });
    series.forEach(function (s) {
      var d = '', on = false;
      s.pts.forEach(function (p) { if (p[1] == null) { on = false; return; } d += (on ? 'L' : 'M') + X(p[0]).toFixed(1) + ',' + Y(p[1]).toFixed(1); on = true; });
      g += '<path d="' + d + '" fill="none" stroke="' + s.color + '" stroke-width="' + (s.width || 1.6) + '"' + (s.dash ? ' stroke-dasharray="4 3"' : '') + '/>';
    });
    (o.marks || []).forEach(function (m) { g += '<circle cx="' + X(m[0]).toFixed(1) + '" cy="' + Y(m[1]).toFixed(1) + '" r="3.2" fill="' + (m[2] || '#e07a6a') + '"/>'; });
    return '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + H + '" data-x0="' + x0 + '" data-x1="' + x1 + '" data-l="' + L + '" data-r="' + Rr + '" data-w="' + W + '" role="img" aria-label="' + esc(o.label || 'chart') + '">' + g + '<line class="re-cross" x1="0" x2="0" y1="' + T + '" y2="' + (H - B) + '" stroke="#8a836f" stroke-dasharray="2 3" style="display:none"/></svg>';
  }
  function legend(items) { return '<div class="ps-legend">' + items.map(function (s) { return '<span><i style="background:' + s.color + '"></i>' + esc(s.name) + '</span>'; }).join('') + '</div>'; }
  function hover(el, tipEl, fn) {
    var svg = el.querySelector('svg'); if (!svg) return;
    var cross = svg.querySelector('.re-cross');
    svg.addEventListener('mousemove', function (ev) {
      var box = svg.getBoundingClientRect(), W = +svg.getAttribute('data-w'), L = +svg.getAttribute('data-l'), Rr = +svg.getAttribute('data-r');
      var x = (ev.clientX - box.left) / box.width * W, x0 = +svg.getAttribute('data-x0'), x1 = +svg.getAttribute('data-x1');
      var k = Math.round(x0 + (x - L) / (W - L - Rr) * (x1 - x0)); k = Math.max(x0, Math.min(x1, k));
      if (cross) { var px = L + (k - x0) / ((x1 - x0) || 1) * (W - L - Rr); cross.setAttribute('x1', px); cross.setAttribute('x2', px); cross.style.display = ''; }
      tipEl.innerHTML = fn(k);
    });
    svg.addEventListener('mouseleave', function () { if (cross) cross.style.display = 'none'; tipEl.innerHTML = tipEl.getAttribute('data-hint') || ''; });
  }

  // ------------------------------------------------------------------ the page
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var shelf = null, cal = null, files = {}, extra = {}, metaBy = {}, ix = {};
    var expoP = null;
    var S = { years: 0 };
    function gj(p) {
      function one(base) { return win.fetch(base + '/' + p + (p.indexOf('?') < 0 ? '?' : '&') + 't=' + Math.floor(Date.now() / 6e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
      return one(win.location && /justhodl\.ai$/.test(win.location.hostname) ? '' : 'https://justhodl.ai').catch(function () { return one(PX); });
    }
    function status(h) { $('re-status').innerHTML = h; }
    function save(o) { try { win.localStorage.setItem(STORE, JSON.stringify(o)); } catch (e) {} }
    function load() { try { return JSON.parse(win.localStorage.getItem(STORE) || 'null'); } catch (e) { return null; } }
    function file(s) {
      if (files[s]) return files[s];
      if (metaBy[s]) files[s] = gj('data/risk-engine/s/' + encodeURIComponent(s) + '.json').catch(function () { return null; });
      else files[s] = win.fetch(PX + '/yf-ohlc?symbol=' + encodeURIComponent(s.replace(/USD$/, '-USD').replace(/^([A-Z]+)-USD-USD$/, '$1-USD')) + '&range=max&interval=1d')
        .then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); })
        .then(function (d) {
          var m = {}, out = [];
          ((d && d.bars) || []).forEach(function (b) { var c = b && (b.adjclose != null ? +b.adjclose : +b.close); if (b && isFinite(b.time) && isFinite(c) && c > 0) m[new Date(b.time * 1000).toISOString().slice(0, 10)] = c; });
          Object.keys(m).sort().forEach(function (k) { out.push({ d: k, c: m[k] }); });
          if (out.length < 60) return null;
          extra[s] = true;
          return { s: s, ext: true, r: alignBars(out, cal), scale: 1, i0: null };
        }).catch(function () { return null; });
      return files[s];
    }
    function retsOf(f, useProxy) { return f.ext ? f.r.slice() : unpack(f, useProxy); }

    function watchlist() {
      var best = null;
      try {
        for (var i = 0; i < win.localStorage.length; i++) {
          var k = win.localStorage.key(i);
          if (k !== 'jh-tvwl-v1' && k.indexOf('jh-tvwl-v1:') !== 0) continue;
          var d = JSON.parse(win.localStorage.getItem(k) || 'null');
          if (d && d.lists) { best = d; if (k.indexOf(':') > 0) break; }
        }
      } catch (e) {}
      if (!best) return null;
      var list = best.lists[best.active] || best.lists[Object.keys(best.lists)[0]];
      if (!list) return null;
      var out = [];
      (list.items || []).forEach(function (it) { if (typeof it !== 'string' || it.indexOf('###') === 0) return; var s = sym(it); if (metaBy[s] && out.indexOf(s) < 0) out.push(s); });
      return { name: list.name, syms: out };
    }
    function labHoldings() {
      try { var d = JSON.parse(win.localStorage.getItem('jh-portlab') || 'null'); return d && d.text ? String(d.text) : null; } catch (e) { return null; }
    }
    function example() {
      var top = shelf.universe.filter(function (u) { return u.sp; }).sort(function (a, b) { return (b.mc || 0) - (a.mc || 0); }).slice(0, EXAMPLE_N);
      var tot = top.reduce(function (a, u) { return a + u.mc; }, 0);
      return top.map(function (u) { return u.s + ' ' + (u.mc / tot * 100).toFixed(1) + '%'; }).join('\n');
    }
    function setText(t, src) { $('re-input').value = t; S.src = src; }

    function presets() {
      var wl = watchlist(), b = [];
      b.push('<button type="button" class="ps-btn" data-pre="wl"' + (wl && wl.syms.length >= 2 ? '' : ' disabled') + '>Use my watchlist' + (wl ? ' (' + esc(wl.name || 'active list') + ', ' + wl.syms.length + ')' : '') + '</button>');
      b.push('<button type="button" class="ps-btn" data-pre="lab"' + (labHoldings() ? '' : ' disabled') + '>Use the optimizer\'s holdings</button>');
      b.push('<button type="button" class="ps-btn" data-pre="ex">Example: ten largest S&amp;P 500 companies</button>');
      b.push('<button type="button" class="ps-btn" data-pre="sixty">Example: 60/40</button>');
      $('re-presets').innerHTML = b.join('');
      $('re-presets').onclick = function (ev) {
        var t = ev.target.closest('[data-pre]'); if (!t || t.disabled) return;
        var k = t.getAttribute('data-pre');
        if (k === 'wl') { var w2 = watchlist(); setText(w2.syms.join('\n'), 'your watchlist "' + (w2.name || '') + '", equal dollars'); }
        if (k === 'lab') setText(labHoldings().replace(/\s*,\s*/g, '\n').replace(/(\d)(\s*)$/gm, '$1%').replace(/%%/g, '%'), 'the optimizer\'s holdings');
        if (k === 'ex') setText(example(), 'an example: the ten largest S&P 500 companies by market value');
        if (k === 'sixty') setText('SPY 60%\nIEF 40%', 'an example: 60% S&P 500, 40% 7-10 year Treasuries');
        run();
      };
    }

    function run() {
      var val = num($('re-value').value) || 1e6, text = $('re-input').value, useProxy = $('re-proxy').checked;
      var H = parseHoldings(text, val);
      save({ text: text, value: $('re-value').value, proxy: useProxy, src: S.src || null });
      if (!H.rows.length) { status('<span class="ps-warn">Type at least one holding.</span>'); return; }
      status('Reading ' + H.rows.length + ' holding' + (H.rows.length > 1 ? 's' : '') + '…');
      var need = H.rows.map(function (r) { return r.s; });
      ['SPY', 'IEF', 'QQQ', 'TLT', 'GLD', 'DBC'].forEach(function (s) { if (need.indexOf(s) < 0) need.push(s); });
      Promise.all(need.map(file)).then(function (fs) {
        var got = {}; need.forEach(function (s, i) { got[s] = fs[i]; });
        var miss = H.rows.filter(function (r) { return !got[r.s]; }).map(function (r) { return r.s; });
        var rows = H.rows.filter(function (r) { return got[r.s]; });
        if (!rows.length) { status('<span class="ps-warn">No prices found for ' + esc(miss.join(', ')) + '.</span>'); return; }
        var tot = rows.reduce(function (a, r) { return a + r.d; }, 0);
        rows.forEach(function (r) { r.w = r.d / tot; });
        var R = rows.map(function (r) { return retsOf(got[r.s], useProxy); });
        var spy = unpack(got.SPY, true);
        var st = shelf.stress ? [cal.findIndex(function (d) { return d >= shelf.stress.from; }), cal.reduce(function (a, d, k) { return d <= shelf.stress.to ? k : a; }, 0)] : null;
        var common = { cal: cal, spy: spy, crises: shelf.crises, scenarios: shelf.scenarios, factors: shelf.factors, stress: st, stressName: shelf.stress && shelf.stress.name, useProxy: useProxy };
        var A = analyse(Object.assign({ R: R, w: rows.map(function (r) { return r.w; }), betas: rows.map(function (r) { return (metaBy[r.s] || {}).fb || {}; }) }, common));
        if (A.error) { status('<span class="ps-warn">' + esc(A.error) + '.</span>'); return; }
        var B = analyse(Object.assign({ R: [spy], w: [1], betas: [(metaBy.SPY || {}).fb || {}] }, common));
        var refs = (shelf.reference || []).map(function (rf) {
          var RR = rf.h.map(function (h) { return got[h[0]] ? unpack(got[h[0]], true) : null; });
          if (RR.some(function (x) { return !x; })) return null;
          return { rf: rf, A: analyse(Object.assign({ R: RR, w: rf.h.map(function (h) { return h[1]; }), betas: rf.h.map(function (h) { return (metaBy[h[0]] || {}).fb || {}; }) }, common)) };
        }).filter(Boolean);
        var ctx = { H: H, rows: rows, R: R, A: A, B: B, refs: refs, tot: tot, miss: miss, useProxy: useProxy, got: got };
        S.last = ctx;
        paint(ctx);
        paintFactor(ctx);
        var proxied = rows.filter(function (r) { var m = metaBy[r.s]; return useProxy && m && m.p0 != null && m.i0 > A.start; }).map(function (r) { return r.s; });
        status('<b>' + usd(tot) + '</b> in ' + rows.length + ' holding' + (rows.length > 1 ? 's' : '') + (S.src ? ' (' + esc(S.src) + ')' : '') +
          ' · measured on ' + (cal.length - A.start).toLocaleString('en-US') + ' trading days from ' + cal[A.start] + ' to ' + cal[cal.length - 1] +
          (proxied.length ? ' · stand-in days before ' + esc(proxied.join(', ')) + ' traded' : '') +
          (miss.length ? ' · <span class="ps-warn">no prices for ' + esc(miss.join(', ')) + ' (left out)</span>' : '') +
          (Object.keys(extra).length ? ' · ' + esc(Object.keys(extra).filter(function (s) { return rows.some(function (r) { return r.s === s; }); }).join(', ')) + ' read from the data service (prices only, no stand-in)' : '') +
          ' · holdings stay in this browser');
        var host = $('ps-host'); if (host) host.setAttribute('data-re-ready', String(S.runs = (S.runs || 0) + 1));
      });
    }

    function tile(label, v, sub) { return '<div class="ps-tile"><div class="ps-tl">' + label + '</div><div class="ps-tv">' + v + '</div><div class="ps-ts">' + sub + '</div></div>'; }

    function paint(c) {
      var A = c.A, B = c.B, tot = c.tot, n = cal.length, rows = c.rows;
      var core = A.crises.filter(function (x) { return x.c.core; });
      var worst = A.crises.filter(function (x) { return x.ok; }).sort(function (a, b) { return a.rp.ret - b.rp.ret; })[0];
      var h3 = A.methods[1], b3 = B.methods[1];
      $('re-tiles').innerHTML = [
        tile('One-day loss, 1 day in 100', '<span class="ps-bad">' + usd(h3.v99 * tot) + '</span>', pct(h3.v99, 2) + ' of the portfolio · S&amp;P 500 ' + pct(b3.v99, 2) + ' · last 3 years of days'),
        tile('Average loss on the worst 2.5% of days', '<span class="ps-bad">' + usd(h3.e975 * tot) + '</span>', pct(h3.e975, 2) + ' · S&amp;P 500 ' + pct(b3.e975, 2) + ' · expected shortfall'),
        tile('Two-week loss, 1 in 100', '<span class="ps-bad">' + usd(A.ten.overlap * tot) + '</span>', pct(A.ten.overlap, 1) + ' · S&amp;P 500 ' + pct(B.ten.overlap, 1) + ' · 10 trading days'),
        tile('Volatility, last year', pct(A.vol1, 1), 'S&amp;P 500 ' + pct(B.vol1, 1) + ' · 3 years ' + pct(A.vol3, 1)),
        tile('Deepest fall since ' + cal[A.start].slice(0, 4), '<span class="ps-bad">' + pct(A.dd.worst, 1) + '</span>', 'bottom ' + (cal[A.dd.at] || '') + ' · now ' + pct(A.dd.dd[n - 1], 1) + ' below its top'),
        worst ? tile('Worst crisis replay', '<span class="ps-bad">' + usd(worst.rp.ret * tot) + '</span>', esc(worst.c.name) + ' ' + spct(worst.rp.ret, 1) + ' · S&amp;P 500 ' + spct(worst.rp.bench, 1)) : ''
      ].join('');

      // VaR methods
      var mrow = function (m, b) {
        return '<tr><td class="l">' + esc(m.name) + '</td>' + ['v95', 'v99', 'e975', 'e99'].map(function (k) {
          return '<td><span class="ps-bad">' + usd(m[k] == null ? null : m[k] * tot) + '</span> <span class="ps-dim">' + pct(m[k], 2) + '</span></td><td class="ps-dim">' + pct(b && b[k], 2) + '</td>';
        }).join('') + '</tr>';
      };
      $('re-methods').innerHTML = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Method</th><th>VaR 95% (1 day in 20)</th><th>S&amp;P 500</th><th>VaR 99% (1 in 100)</th><th>S&amp;P 500</th><th>Shortfall 97.5%</th><th>S&amp;P 500</th><th>Shortfall 99%</th><th>S&amp;P 500</th></tr></thead><tbody>' +
        A.methods.map(function (m, i) { return mrow(m, B.methods[i]); }).join('') +
        '<tr class="ps-pin"><td class="l">Ten trading days, 99% (overlapping, 3 years)</td><td colspan="2" class="ps-dim">√10 rule: ' + usd(A.ten.sqrt * tot) + '</td><td><span class="ps-bad">' + usd(A.ten.overlap * tot) + '</span> <span class="ps-dim">' + pct(A.ten.overlap, 2) + '</span></td><td class="ps-dim">' + pct(B.ten.overlap, 2) + '</td><td><span class="ps-bad">' + usd(A.ten.es * tot) + '</span> <span class="ps-dim">' + pct(A.ten.es, 2) + '</span></td><td class="ps-dim">' + pct(B.ten.es, 2) + '</td><td></td><td></td></tr>' +
        '</tbody></table></div><p class="ps-fine">Skew of daily returns ' + A.skew.toFixed(2) + ', excess kurtosis ' + A.kurt.toFixed(2) + ' (S&amp;P 500 ' + B.skew.toFixed(2) + ', ' + B.kurt.toFixed(2) + '). A fat-tail figure above the bell-curve figure means the bell curve understates this portfolio\'s bad days.</p>';

      // distribution histogram, last 3 years
      var xs = A.y3, lo = -0.08, hi = 0.08, nb = 64, bins = new Array(nb).fill(0), bb = new Array(nb).fill(0);
      xs.forEach(function (x) { var i = Math.floor((Math.max(lo, Math.min(hi - 1e-9, x)) - lo) / (hi - lo) * nb); bins[i]++; });
      B.y3.forEach(function (x) { var i = Math.floor((Math.max(lo, Math.min(hi - 1e-9, x)) - lo) / (hi - lo) * nb); bb[i]++; });
      var mx = Math.max.apply(null, bins.concat(bb)), W = 1100, Hh = 220, g = '';
      for (var i = 0; i < nb; i++) {
        var x = 40 + i / nb * (W - 60), bw = (W - 60) / nb - 1, mid = lo + (i + 0.5) / nb * (hi - lo);
        g += '<rect x="' + x.toFixed(1) + '" y="' + (Hh - 24 - bins[i] / mx * (Hh - 40)).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + (bins[i] / mx * (Hh - 40)).toFixed(1) + '" fill="' + (mid < -h3.v99 ? '#e07a6a' : mid < -h3.v95 ? '#c9955a' : '#5c6b62') + '"/>';
        g += '<rect x="' + (x + bw / 2 - 1).toFixed(1) + '" y="' + (Hh - 24 - bb[i] / mx * (Hh - 40)).toFixed(1) + '" width="2" height="' + (bb[i] / mx * (Hh - 40)).toFixed(1) + '" fill="#F0B429" opacity=".8"/>';
      }
      [[-h3.v99, 'VaR 99%'], [-h3.v95, 'VaR 95%']].forEach(function (v) { var x = 40 + (v[0] - lo) / (hi - lo) * (W - 60); g += '<line x1="' + x.toFixed(1) + '" x2="' + x.toFixed(1) + '" y1="10" y2="' + (Hh - 24) + '" stroke="#e8e2d4" stroke-dasharray="3 3"/><text class="ps-val" x="' + (x - 4).toFixed(1) + '" y="20" text-anchor="end">' + v[1] + ' ' + pct(v[0], 1) + '</text>'; });
      for (i = -8; i <= 8; i += 2) g += '<text class="ps-ax" x="' + (40 + (i / 100 - lo) / (hi - lo) * (W - 60)).toFixed(1) + '" y="' + (Hh - 6) + '" text-anchor="middle">' + i + '%</text>';
      $('re-dist').innerHTML = legend([{ name: 'Your portfolio, days in each bucket (red past VaR 99%, amber past VaR 95%)', color: '#5c6b62' }, { name: 'S&P 500', color: '#F0B429' }]) +
        '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + Hh + '" role="img" aria-label="daily returns, last 3 years">' + g + '</svg>';

      // back test
      var bt = A.backtest, pts = bt.rows.map(function (x) { return [x[0], x[1]]; }), vline = bt.rows.map(function (x) { return [x[0], -x[2]]; });
      var zc = { green: 'ps-good', yellow: '', red: 'ps-bad' }[bt.zone];
      $('re-bt-sum').innerHTML = '<b class="' + zc + '" style="text-transform:uppercase">' + bt.zone + ' zone</b>: ' + bt.hits + ' day' + (bt.hits === 1 ? '' : 's') + ' lost more than the 99% VaR in the last ' + bt.days + ' (about ' + bt.expected.toFixed(1) + ' expected). ' +
        'Kupiec test p-value ' + (bt.p == null ? '—' : bt.p.toFixed(2)) + (bt.p != null && bt.p < 0.05 ? ' (<span class="ps-bad">the model misses more often than it should</span>)' : ' (consistent with a 1-in-100 rate)') +
        '. Basel traffic light: 0-4 green, 5-9 yellow, 10 or more red. S&amp;P 500 over the same days: ' + B.backtest.hits + '.';
      $('re-bt').innerHTML = legend([{ name: 'Daily result', color: '#8a836f' }, { name: '99% VaR set the day before (from the 500 days before)', color: '#e07a6a' }]) +
        lineSvg([{ name: 'r', color: '#8a836f', pts: pts, width: 1 }, { name: 'v', color: '#e07a6a', pts: vline }], cal, { zero: true, fmt: function (v) { return pct(v, 1); }, marks: bt.rows.filter(function (x) { return x[3]; }).map(function (x) { return [x[0], x[1]]; }), label: 'VaR back test' });
      hover($('re-bt'), $('re-bt-tip'), function (k) { var row = bt.rows.filter(function (x) { return x[0] === k; })[0]; return row ? '<b>' + cal[k] + '</b> day ' + spct(row[1], 2) + ' (' + usd(row[1] * tot) + ') · VaR ' + pct(row[2], 2) + (row[3] ? ' · <span class="ps-bad">loss past VaR</span>' : '') : cal[k]; });

      // crisis replays: the three he named
      var cc = core.map(function (x) {
        var id = 're-core-' + x.c.id;
        return '<div class="ps-chartwrap"><div class="ps-h4">' + esc(x.c.name) + ' <span class="ps-dim">' + cal[x.c.i] + ' to ' + cal[x.c.j] + '</span></div>' +
          '<div class="re-big"><span class="' + (x.rp.ret < 0 ? 'ps-bad' : 'ps-good') + '">' + spct(x.rp.ret, 1) + '</span> <span class="re-usd">' + usd(x.rp.ret * tot) + '</span> <span class="ps-dim">S&amp;P 500 ' + spct(x.rp.bench, 1) + ' · deepest point ' + pct(x.rp.maxdd, 1) + '</span></div>' +
          (x.ok ? '' : '<p class="ps-fine ps-warn">Some holdings had not traded yet; ' + (c.useProxy ? 'their stand-ins or no move are used.' : 'they count as no move. Turn on stand-ins to fill them.') + '</p>') +
          (x.rp.missing > 0.001 ? '<p class="ps-fine">' + pct(x.rp.missing, 0) + ' of the portfolio had no prices for part of this window and counts as cash there.</p>' : '') +
          '<div id="' + id + '"></div><div class="ps-tip" id="' + id + '-tip" data-hint="Point at the chart for each day."></div></div>';
      }).join('');
      $('re-core').innerHTML = '<div class="ps-two re-three">' + cc + '</div>';
      core.forEach(function (x) {
        var id = 're-core-' + x.c.id, el = $(id);
        el.innerHTML = legend([{ name: 'Your portfolio', color: '#F0B429' }, { name: 'S&P 500', color: '#8a836f' }]) +
          lineSvg([{ name: 'p', color: '#F0B429', pts: x.rp.path.map(function (v, t) { return [x.c.i + t, v]; }), width: 2 }, { name: 'b', color: '#8a836f', pts: x.rp.bpath.map(function (v, t) { return [x.c.i + t, v]; }), dash: true }], cal, { zero: true, w: 560, h: 220, ticks: 3, label: x.c.name });
        hover(el, $(id + '-tip'), function (k) { var t = k - x.c.i; return '<b>' + cal[k] + '</b> you ' + spct(x.rp.path[t], 1) + ' (' + usd(x.rp.path[t] * tot) + ') · S&amp;P 500 ' + spct(x.rp.bpath[t], 1); });
      });
      // every crisis, table + holding heat map
      var cr = A.crises.slice();
      $('re-crises').innerHTML = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Crisis</th><th class="l">Window</th><th>Days</th><th>S&amp;P 500</th><th>Your portfolio</th><th>In dollars</th><th>Against S&amp;P 500</th><th>Deepest point</th></tr></thead><tbody>' +
        cr.map(function (x) {
          return '<tr' + (x.c.core ? ' class="ps-pin"' : '') + '><td class="l">' + esc(x.c.name) + (x.ok ? '' : ' <span class="ps-chip" title="some holdings had not traded yet">partial</span>') + '</td><td class="l ps-dim">' + cal[x.c.i] + ' to ' + cal[x.c.j] + '</td><td>' + (x.c.j - x.c.i) + '</td>' +
            '<td style="background:' + heat(x.rp.bench) + '">' + spct(x.rp.bench, 1) + '</td><td style="background:' + heat(x.rp.ret) + '"><b>' + spct(x.rp.ret, 1) + '</b></td><td>' + usd(x.rp.ret * tot) + '</td>' +
            '<td class="' + (x.rp.ret - x.rp.bench >= 0 ? 'ps-good' : 'ps-bad') + '">' + spct(x.rp.ret - x.rp.bench, 1) + '</td><td class="ps-bad">' + pct(x.rp.maxdd, 1) + '</td></tr>';
        }).join('') + '</tbody></table></div>';
      var hs = rows.map(function (r, h) { return { r: r, h: h }; }).sort(function (a, b) { return b.r.w - a.r.w; }).slice(0, 30);
      $('re-cheat').innerHTML = '<div class="ps-scroll"><table class="ps-t re-heat"><thead><tr><th class="l">Holding</th><th>Weight</th>' + cr.map(function (x) { return '<th title="' + esc(x.c.name) + '">' + esc(x.c.name.replace(/^(\d{4}) /, '$1 ').slice(0, 14)) + '</th>'; }).join('') + '</tr></thead><tbody>' +
        '<tr class="ps-pin"><td class="l">S&amp;P 500</td><td></td>' + cr.map(function (x) { return '<td style="background:' + heat(x.rp.bench) + '">' + spct(x.rp.bench, 0) + '</td>'; }).join('') + '</tr>' +
        '<tr class="ps-pin"><td class="l"><b>Your portfolio</b></td><td>100%</td>' + cr.map(function (x) { return '<td style="background:' + heat(x.rp.ret) + '"><b>' + spct(x.rp.ret, 0) + '</b></td>'; }).join('') + '</tr>' +
        hs.map(function (o) {
          var m = metaBy[o.r.s] || {};
          return '<tr><td class="l">' + esc(o.r.s) + '</td><td>' + pct(o.r.w, 1) + '</td>' + cr.map(function (x) {
            var traded = c.R[o.h].slice(x.c.i + 1, x.c.j + 1).some(function (v) { return v != null; });
            var proxied = m.i0 != null && x.c.j < m.i0;
            return traded ? '<td style="background:' + heat(x.rp.own[o.h]) + '"' + (proxied ? ' title="stand-in: had not traded yet"' : '') + '>' + spct(x.rp.own[o.h], 0) + (proxied ? '*' : '') + '</td>' : '<td class="ps-dim">—</td>';
          }).join('') + '</tr>';
        }).join('') + '</tbody></table></div><p class="ps-fine">Each holding\'s own return through the window, held from the first close to the last. * marks a stand-in (the holding had not traded yet). ' + (rows.length > 30 ? 'The 30 largest holdings are shown.' : '') + '</p>';

      // scenarios
      var smax = Math.max.apply(null, A.scenarios.map(function (x) { return Math.abs(x.x.ret); }).concat(B.scenarios.map(function (x) { return Math.abs(x.x.ret); })).concat([0.01]));
      $('re-scen').innerHTML = '<div class="ps-bars">' + A.scenarios.map(function (x, i) {
        var v = x.x.ret, b = B.scenarios[i].x.ret, wv = Math.abs(v) / smax * 50, wb = Math.abs(b) / smax * 50;
        return '<span class="ps-bn" title="' + esc(x.s.name) + '">' + esc(x.s.name) + '</span><span class="ps-track"><b></b>' +
          '<i style="left:' + (v < 0 ? 50 - wv : 50) + '%;width:' + wv + '%;background:' + (v < 0 ? '#e07a6a' : '#5cc8a8') + '"></i>' +
          '<i style="left:' + (b < 0 ? 50 - wb : 50) + '%;width:' + wb + '%;top:10px;height:3px;background:#F0B429"></i></span>' +
          '<span class="ps-bv ' + (v < 0 ? 'ps-bad' : 'ps-good') + '">' + spct(v, 1) + '<br><span class="ps-dim">' + usd(v * tot) + '</span></span>';
      }).join('') + '</div>' + legend([{ name: 'Your portfolio', color: '#e07a6a' }, { name: 'S&P 500 (thin line)', color: '#F0B429' }]) +
        '<p class="ps-fine">Each holding\'s sensitivity is the slope of its weekly moves on the factor\'s weekly moves over the last three years (' + esc((shelf.factor_weeks || {}).from || '') + ' to ' + esc((shelf.factor_weeks || {}).to || '') + '), one factor at a time, so these are straight-line estimates: a real crash moves several factors at once, which the crisis replays above show. ' +
        (A.scenarios.some(function (x) { return x.x.missing > 0.001; }) ? 'Holdings read from the data service have no sensitivities and count as no move here.' : '') + '</p>';

      // risk contributions
      var comp = A.comp, var99n = comp ? comp.sigma * -zq(0.01) : 0, esT = A.es.reduce(function (a, x) { return a + x; }, 0);
      var list = rows.map(function (r, h) {
        var m = metaBy[r.s] || {}, cv = comp ? comp.comp[h] : null;
        return { r: r, h: h, m: m, cv: cv, share: comp && var99n ? cv / var99n : null, es: A.es[h], esShare: esT ? A.es[h] / esT : null, liq: m.adv ? r.d / (0.2 * m.adv) : null };
      }).sort(function (a, b) { return (b.cv || 0) - (a.cv || 0); });
      var maxS = Math.max.apply(null, list.map(function (x) { return Math.max(Math.abs(x.share || 0), x.r.w); }).concat([0.01]));
      $('re-contrib').innerHTML = '<div class="ps-bars">' + list.slice(0, 25).map(function (x) {
        return '<span class="ps-bn">' + esc(x.r.s) + ' <span class="ps-dim">' + esc((x.m.n || '').slice(0, 26)) + '</span></span><span class="ps-track">' +
          '<i style="left:0;width:' + (x.r.w / maxS * 100).toFixed(1) + '%;background:#3A3628"></i>' +
          '<i style="left:0;top:4px;height:6px;width:' + (Math.max(0, x.share || 0) / maxS * 100).toFixed(1) + '%;background:' + ((x.share || 0) > x.r.w * 1.15 ? '#e07a6a' : (x.share || 0) < x.r.w * 0.85 ? '#5cc8a8' : '#F0B429') + '"></i></span>' +
          '<span class="ps-bv">' + pct(x.share, 1) + '</span>';
      }).join('') + '</div>' + legend([{ name: 'Weight', color: '#3A3628' }, { name: 'Share of the 99% VaR (red: more risk than weight, green: less)', color: '#F0B429' }]) +
        '<div class="ps-scroll" style="margin-top:10px"><table class="ps-t"><thead><tr><th class="l">Holding</th><th>Dollars</th><th>Weight</th><th>Volatility</th><th>Beta to S&amp;P 500</th><th>Part of VaR 99%</th><th>Share</th><th>Part of shortfall 97.5%</th><th>Share</th><th>Days to sell at 20% of volume</th><th>Since</th></tr></thead><tbody>' +
        '<tr class="ps-pin"><td class="l">S&amp;P 500 fund (SPY)</td><td></td><td></td><td>' + pct((metaBy.SPY || {}).vol, 1) + '</td><td>1.00</td><td></td><td></td><td></td><td></td><td>' + ((metaBy.SPY || {}).adv ? (tot / (0.2 * metaBy.SPY.adv)).toFixed(2) : '—') + '</td><td>' + cal[1].slice(0, 4) + '</td></tr>' +
        list.map(function (x) {
          return '<tr><td class="l">' + esc(x.r.s) + ' <span class="ps-sym">' + esc((x.m.n || '').slice(0, 34)) + '</span></td><td>' + usd(x.r.d) + '</td><td>' + pct(x.r.w, 1) + '</td><td>' + pct(x.m.vol, 1) + '</td><td>' + (x.m.beta == null ? '—' : x.m.beta.toFixed(2)) + '</td>' +
            '<td class="ps-bad">' + usd(x.cv == null ? null : x.cv * tot) + '</td><td>' + pct(x.share, 1) + '</td><td class="ps-bad">' + usd(x.es * tot) + '</td><td>' + pct(x.esShare, 1) + '</td>' +
            '<td class="' + (x.liq != null && x.liq > 1 ? 'ps-bad' : '') + '">' + (x.liq == null ? '—' : x.liq < 0.01 ? '<0.01' : x.liq.toFixed(2)) + '</td><td class="ps-dim">' + (x.m.i0 != null ? cal[x.m.i0].slice(0, 4) + (x.m.p0 != null ? ' (stand-in from ' + cal[x.m.p0].slice(0, 4) + ')' : '') : extra[x.r.s] ? 'data service' : '—') + '</td></tr>';
        }).join('') + '</tbody></table></div><p class="ps-fine">Parts of VaR split the bell-curve 99% VaR over the last three years (' + usd(var99n * tot) + ') by each holding\'s weight times its covariance with the portfolio; they add up to the total, and a negative part means the holding cuts risk. Parts of shortfall are each holding\'s average result on the portfolio\'s worst 2.5% of days. Days to sell assume selling at most 20% of the holding\'s average dollars traded a day over the last 20 sessions.</p>';

      // correlation
      if (A.corr && rows.length > 1) {
        var hh = rows.map(function (r, h) { return h; }).sort(function (a, b) { return rows[b].w - rows[a].w; }).slice(0, 25);
        $('re-corr').innerHTML = '<div class="ps-scroll"><table class="ps-t re-corr"><thead><tr><th class="l"></th>' + hh.map(function (h) { return '<th>' + esc(rows[h].s) + '</th>'; }).join('') + '</tr></thead><tbody>' +
          hh.map(function (i) { return '<tr><td class="l">' + esc(rows[i].s) + '</td>' + hh.map(function (j) { var v = A.corr[i][j]; return '<td style="background:' + corrColor(i === j ? null : v) + '">' + (i === j ? '' : v.toFixed(2)) + '</td>'; }).join('') + '</tr>'; }).join('') +
          '</tbody></table></div><p class="ps-fine">Correlation of daily returns over the last year: red moves together, green offsets. ' + (rows.length > 25 ? 'The 25 largest holdings are shown.' : '') + '</p>';
      } else $('re-corr').innerHTML = '<p class="ps-note">One holding: nothing to compare.</p>';

      // concentration and sectors
      var cn = A.conc, secs = {};
      rows.forEach(function (r) { var m = metaBy[r.s] || {}; var k = m.sec || (m.k === 'stock' ? 'Other stocks' : m.k === 'coin' ? 'Coins' : 'Funds and other'); secs[k] = (secs[k] || 0) + r.w; });
      var spx = shelf.spx_sectors || {}, keys = Object.keys(spx);
      Object.keys(secs).forEach(function (k) { if (keys.indexOf(k) < 0) keys.push(k); });
      var mxs = Math.max.apply(null, keys.map(function (k) { return Math.max(secs[k] || 0, spx[k] || 0); }).concat([0.01]));
      $('re-conc').innerHTML = '<div class="ps-tiles">' + tile('Largest holding', pct(cn.top, 1), esc(list.slice().sort(function (a, b) { return b.r.w - a.r.w; })[0].r.s)) + tile('Five largest', pct(cn.top5, 1), 'of the portfolio') +
        tile('Holdings that count', cn.effN.toFixed(1), 'effective number (1 ÷ sum of squared weights) of ' + rows.length) +
        tile('Hardest to sell', list.filter(function (x) { return x.liq != null; }).sort(function (a, b) { return b.liq - a.liq; }).map(function (x) { return esc(x.r.s) + ' ' + (x.liq < 0.01 ? '<0.01' : x.liq.toFixed(2)) + ' days'; })[0] || '—', 'at 20% of its daily dollar volume') + '</div>' +
        '<div class="ps-bars">' + keys.map(function (k) {
          return '<span class="ps-bn">' + esc(k) + '</span><span class="ps-track"><i style="left:0;width:' + ((secs[k] || 0) / mxs * 100).toFixed(1) + '%;background:#00e5ff"></i><i style="left:0;top:10px;height:3px;width:' + ((spx[k] || 0) / mxs * 100).toFixed(1) + '%;background:#F0B429"></i></span><span class="ps-bv">' + pct(secs[k] || 0, 1) + ' <span class="ps-dim">' + pct(spx[k], 0) + '</span></span>';
        }).join('') + '</div>' + legend([{ name: 'Your portfolio', color: '#00e5ff' }, { name: 'S&P 500 by market value', color: '#F0B429' }]);

      // risk over time
      paintTime(c);

      // years table, S&P 500 first
      var by = {}; B.years.forEach(function (y) { by[y.y] = y; });
      $('re-years').innerHTML = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Year</th><th>S&amp;P 500</th><th>Your portfolio</th><th>Difference</th><th>Worst day</th><th>S&amp;P 500 worst day</th><th>VaR 99% that year</th><th>Change on a year</th></tr></thead><tbody>' +
        A.years.slice().reverse().map(function (y, i, arr) {
          var b = by[y.y] || {}, prev = arr[i + 1];
          return '<tr><td class="l">' + y.y + (y.days < 240 && y.y !== cal[n - 1].slice(0, 4) ? ' <span class="ps-dim">(' + y.days + ' days)</span>' : y.y === cal[n - 1].slice(0, 4) ? ' <span class="ps-dim">to date</span>' : '') + '</td><td style="background:' + heat(b.ret, 0.4) + '">' + spct(b.ret, 1) + '</td><td style="background:' + heat(y.ret, 0.4) + '"><b>' + spct(y.ret, 1) + '</b></td>' +
            '<td class="' + ((y.ret - (b.ret || 0)) >= 0 ? 'ps-good' : 'ps-bad') + '">' + spct(y.ret - (b.ret || 0), 1) + '</td><td class="ps-bad">' + spct(y.worst, 1) + '</td><td class="ps-dim">' + spct(b.worst, 1) + '</td><td>' + pct(y.var99, 2) + '</td>' +
            '<td class="' + (prev && y.var99 > prev.var99 ? 'ps-bad' : 'ps-good') + '">' + (prev ? spct(y.var99 - prev.var99, 2).replace('%', ' pts') : '—') + '</td></tr>';
        }).join('') + '</tbody></table></div>';

      // reference portfolios, S&P 500 first
      var refRow = function (name, X, me) {
        var f = function (id) { var x = X.crises.filter(function (q) { return q.c.id === id; })[0]; return x ? '<td style="background:' + heat(x.rp.ret) + '">' + spct(x.rp.ret, 1) + '</td>' : '<td>—</td>'; };
        return '<tr' + (me ? ' class="ps-pin"' : '') + '><td class="l">' + (me ? '<b>' + esc(name) + '</b>' : esc(name)) + '</td><td>' + pct(X.vol1, 1) + '</td><td>' + pct(X.methods[1].v99, 2) + '</td><td>' + pct(X.methods[1].e975, 2) + '</td><td>' + pct(X.ten.overlap, 1) + '</td>' + f('gfc08') + f('covid20') + f('rates22') + '<td class="ps-bad">' + pct(X.dd.worst, 1) + '</td><td class="ps-dim">' + cal[X.start].slice(0, 4) + '</td></tr>';
      };
      $('re-refs').innerHTML = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Portfolio</th><th>Volatility, 1 year</th><th>VaR 99%, 1 day</th><th>Shortfall 97.5%</th><th>10-day VaR 99%</th><th>2008 crisis</th><th>2020 Covid</th><th>2022 rates</th><th>Deepest fall</th><th>Since</th></tr></thead><tbody>' +
        c.refs.map(function (x) { return refRow(x.rf.name, x.A, false); }).join('') + refRow('Your portfolio', A, true) + '</tbody></table></div>';
    }

    function paintTime(c) {
      var A = c.A, B = c.B, yoy = S.yoy;
      var map = function (X, key) {
        var byK = {}; X.rolling.forEach(function (p) { byK[p.d.slice(0, 7)] = p; });
        return X.rolling.map(function (p) {
          if (!yoy) return [p.k, p[key]];
          var prev = byK[(+p.d.slice(0, 4) - 1) + p.d.slice(4, 7)];
          return [p.k, prev ? p[key] - prev[key] : null];
        });
      };
      var key = S.timeKey || 'var99';
      var bands = shelf.crises.filter(function (x) { return x.core; }).map(function (x) { return [x.i, x.j]; });
      $('re-time').innerHTML = legend([{ name: 'Your portfolio', color: '#F0B429' }, { name: 'S&P 500', color: '#8a836f' }, { name: '2008, 2020, 2022 crises', color: 'rgba(240,180,41,.25)' }]) +
        lineSvg([{ name: 'p', color: '#F0B429', pts: map(A, key), width: 1.8 }, { name: 'b', color: '#8a836f', pts: map(B, key), dash: true }], cal,
          { zero: yoy, span: 9000, fmt: function (v) { return yoy ? (v > 0 ? '+' : '') + (v * 100).toFixed(key === 'vol' ? 0 : 1) + ' pts' : pct(v, key === 'vol' ? 0 : 1); }, bands: bands, label: 'risk over time', h: 280 });
      var byA = {}; A.rolling.forEach(function (p) { byA[p.k] = p; });
      var byB = {}; B.rolling.forEach(function (p) { byB[p.d.slice(0, 7)] = p; });
      hover($('re-time'), $('re-time-tip'), function (k) {
        var best = null; A.rolling.forEach(function (p) { if (!best || Math.abs(p.k - k) < Math.abs(best.k - k)) best = p; });
        if (!best) return '';
        var b = byB[best.d.slice(0, 7)] || {};
        return '<b>' + best.d + '</b> one-year volatility ' + pct(best.vol, 1) + ' (S&amp;P 500 ' + pct(b.vol, 1) + ') · 99% one-day VaR ' + pct(best.var99, 2) + ' = ' + usd(best.var99 * c.tot) + ' (S&amp;P 500 ' + pct(b.var99, 2) + ')';
      });
      [].forEach.call(doc.querySelectorAll('#re-time-btns [data-k]'), function (b) { b.setAttribute('aria-pressed', String(b.getAttribute('data-k') === key)); });
      $('re-yoy').setAttribute('aria-pressed', String(!!yoy));
    }

    function paintFactor(c) {
      var el = $('re-factor'); if (!el) return;
      if (!expoP) expoP = gj('data/factor-model/exposures.json').catch(function () { return null; });
      expoP.then(function (expo) {
        if (S.last !== c) return;
        if (!expo || !expo.stocks) { el.innerHTML = '<p class="ps-note">The factor model has not published its first stock exposures yet; this section fills in once it does.</p>'; return; }
        var mine = factorRisk(expo, c.rows.map(function (r) { return { s: r.s, w: r.w }; }));
        var spx = shelf.universe.filter(function (u) { return u.sp && u.mc; }), tm = spx.reduce(function (a, u) { return a + u.mc; }, 0);
        var bench = factorRisk(expo, spx.map(function (u) { return { s: u.s, w: u.mc / tm }; }));
        if (!mine || !mine.inside) { el.innerHTML = '<p class="ps-note">None of these holdings is a US stock the factor model covers (it covers ' + Object.keys(expo.stocks).length.toLocaleString('en-US') + ' US stocks; funds, bonds and coins are outside it).</p>'; return; }
        var sh = function (X, k) { return X && X.total ? X.group[k] / X.total : null; };
        var groups = [['market', 'Market'], ['sectors', 'Sectors'], ['styles', 'Styles'], ['specific', 'Each company on its own']];
        var mx = Math.max.apply(null, mine.styles.map(function (s) { return Math.abs(s.x); }).concat(bench ? bench.styles.map(function (s) { return Math.abs(s.x); }) : []).concat([0.25]));
        el.innerHTML = '<div class="ps-tiles">' +
          '<div class="ps-tile"><div class="ps-tl">Volatility by the factor model</div><div class="ps-tv">' + pct(mine.vol / mine.inside, 1) + '</div><div class="ps-ts">of the ' + pct(mine.inside, 0) + ' in covered US stocks · S&amp;P 500 ' + pct(bench && bench.vol / bench.inside, 1) + '</div></div>' +
          groups.map(function (g) { return '<div class="ps-tile"><div class="ps-tl">' + g[1] + '</div><div class="ps-tv">' + pct(sh(mine, g[0]), 0) + '</div><div class="ps-ts">of the risk · S&amp;P 500 ' + pct(sh(bench, g[0]), 0) + '</div></div>'; }).join('') + '</div>' +
          '<div class="ps-two"><div><div class="ps-h4">Style exposures (scaled to the covered stocks)</div><div class="ps-bars">' +
          mine.styles.map(function (s, k) {
            var v = s.x / mine.inside, b = bench ? bench.styles[k].x / bench.inside : 0, wv = Math.abs(v) / mx * 50, wb = Math.abs(b) / mx * 50;
            return '<span class="ps-bn">' + esc(s.name) + '</span><span class="ps-track"><b></b><i style="left:' + (v < 0 ? 50 - wv : 50) + '%;width:' + wv + '%;background:' + (v < 0 ? '#e07a6a' : '#5cc8a8') + '"></i>' +
              '<i style="left:' + (b < 0 ? 50 - wb : 50) + '%;width:' + wb + '%;top:10px;height:3px;background:#F0B429"></i></span><span class="ps-bv">' + v.toFixed(2) + ' <span class="ps-dim">' + b.toFixed(2) + '</span></span>';
          }).join('') + '</div>' + legend([{ name: 'Your stocks', color: '#5cc8a8' }, { name: 'S&P 500', color: '#F0B429' }]) + '</div>' +
          '<div><div class="ps-h4">Share of the factor model risk</div><div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Source</th><th>S&amp;P 500</th><th>Your stocks</th></tr></thead><tbody>' +
          groups.map(function (g) { return '<tr><td class="l">' + g[1] + '</td><td class="ps-dim">' + pct(sh(bench, g[0]), 1) + '</td><td>' + pct(sh(mine, g[0]), 1) + '</td></tr>'; }).join('') +
          mine.styles.map(function (s, k) { return '<tr><td class="l ps-dim">' + esc(s.name) + '</td><td class="ps-dim">' + pct(bench && bench.styles[k].share, 1) + '</td><td>' + pct(s.share, 1) + '</td></tr>'; }).join('') +
          mine.sectors.filter(function (q) { return Math.abs(q.share) > 0.005; }).sort(function (a, b) { return b.share - a.share; }).map(function (q) { var bq = bench && bench.sectors.filter(function (z) { return z.name === q.name; })[0]; return '<tr><td class="l ps-dim">' + esc(q.name) + '</td><td class="ps-dim">' + pct(bq && bq.share, 1) + '</td><td>' + pct(q.share, 1) + '</td></tr>'; }).join('') +
          '</tbody></table></div></div></div>' +
          '<p class="ps-fine">From the factor model of ' + esc(expo.as_of || '') + ' (' + Object.keys(expo.stocks).length.toLocaleString('en-US') + ' US stocks; exposures in standard deviations across stocks, covariance per year). ' +
          (mine.inside < 0.999 ? pct(1 - mine.inside, 0) + ' of the portfolio (funds, bonds, coins and stocks it does not cover) is outside this split; the sections above cover the whole portfolio. ' : '') +
          'Shares can be negative when a part offsets the rest.</p>';
      });
    }

    function start() {
      Promise.all([gj('data/risk-engine.json'), gj('data/risk-engine/calendar.json')]).then(function (x) {
        shelf = x[0]; cal = x[1].dates;
        shelf.universe.forEach(function (u, i) { metaBy[u.s] = u; ix[u.s] = i; });
        $('re-asof').textContent = 'Prices to ' + shelf.as_of + ' · ' + shelf.universe.length + ' symbols on the shelf (' + shelf.universe.filter(function (u) { return u.sp; }).length + ' S&P 500 companies) · updated ' + String(shelf.generated_at || '').replace('T', ' ').slice(0, 16) + ' UTC';
        $('re-symlist').innerHTML = shelf.universe.map(function (u) { return '<option value="' + esc(u.s) + '">' + esc(u.n) + '</option>'; }).join('');
        presets();
        var saved = load();
        if (saved && saved.text) { $('re-input').value = saved.text; $('re-value').value = saved.value || '1,000,000'; $('re-proxy').checked = saved.proxy !== false; S.src = saved.src; }
        else {
          var wl = watchlist();
          if (wl && wl.syms.length >= 3) setText(wl.syms.join('\n'), 'your watchlist "' + (wl.name || '') + '", equal dollars');
          else setText(example(), 'an example: the ten largest S&P 500 companies by market value');
        }
        $('re-run').onclick = run;
        $('re-input').addEventListener('keydown', function (e) { if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') run(); });
        $('re-proxy').onchange = run;
        $('re-time-btns').onclick = function (ev) { var b = ev.target.closest('[data-k]'); if (b) { S.timeKey = b.getAttribute('data-k'); if (S.last) paintTime(S.last); } };
        $('re-yoy').onclick = function () { S.yoy = !S.yoy; if (S.last) paintTime(S.last); };
        $('re-sources').innerHTML = '<p class="ps-note">' + (shelf.method || []).map(esc).join(' ') + '</p><p class="ps-note">Value at risk (VaR) is the loss a day (or ten days) should exceed only 1 time in 20 (95%) or 1 in 100 (99%). Expected shortfall is the average loss on the days past that line. Historical figures sort the portfolio\'s actual daily results at today\'s weights; normal figures assume a bell curve; EWMA weights recent days more (each day 6% of the weight, RiskMetrics); Cornish-Fisher bends the bell curve for skew and fat tails; the stressed figure uses ' + esc((shelf.stress || {}).name || '') + ' only, as banks must. Crisis replays hold today\'s dollars from the first close of the window to the last, without trading.</p>' +
          '<p class="ps-credit">Prices: <a href="' + esc((shelf.source || {}).url) + '" target="_blank" rel="noopener">Financial Modeling Prep</a> (dividend-adjusted daily closes) · factors: <a href="https://fred.stlouisfed.org/" target="_blank" rel="noopener">FRED</a> · engine ' + esc(shelf.engine) + ' ' + esc(shelf.version) + ' · page ' + VERSION + '</p>';
        run();
      }).catch(function (e) {
        status('<span class="ps-warn">The risk shelf could not be read (' + esc(e && e.message) + '). Try again in a minute.</span>');
        var secs = doc.querySelectorAll ? doc.querySelectorAll('section') : [];
        for (var k = 0; k < secs.length; k++) if (secs[k].id !== 's-input') secs[k].hidden = true;
      });
    }
    start();
  }

  return {
    VERSION: VERSION, parseHoldings: parseHoldings, sym: sym, unpack: unpack, alignBars: alignBars, portfolio: portfolio,
    histVaR: histVaR, histES: histES, normVaR: normVaR, normES: normES, ewmaSd: ewmaSd, cornishFisherVaR: cornishFisherVaR,
    zq: zq, horizon: horizon, backtest: backtest, cov: cov, corrOf: corrOf, components: components, esSplit: esSplit,
    replay: replay, drawdowns: drawdowns, rolling: rolling, years: years, scenario: scenario, concentration: concentration,
    analyse: analyse, factorRisk: factorRisk, mount: mount
  };
});
