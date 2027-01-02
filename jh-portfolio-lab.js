/* jh-portfolio-lab.js 1.0.0: the portfolio optimizer and risk lab (portfolio-lab.html).
   Pure math first (tested in tests/portfolio-lab.test.js), then the page.
   Prices: daily closes from the data proxy's /yf-ohlc route (split-adjusted prices; dividends are not added).
   Risk-free rate: the 3-month Treasury bill (FRED TB3MS) averaged over the window, or 0 when it cannot be read.
   Every number on the page is computed in the browser from those prices; nothing is typed in by hand. */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHPortfolioLab = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var DAY = 86400, YEAR = 252;

  /* ---------- data shaping ---------- */
  function dayKey(t) { return new Date(t * 1000).toISOString().slice(0, 10); }
  function cleanBars(bars) {
    var m = {}, out = [];
    (bars || []).forEach(function (b) {
      var c = b && (b.adjclose != null ? +b.adjclose : +b.close);
      if (!b || !isFinite(b.time) || !isFinite(c) || c <= 0) return;
      m[dayKey(b.time)] = c;
    });
    Object.keys(m).sort().forEach(function (d) { out.push({ d: d, c: m[d] }); });
    return out;
  }
  /* Common trading days of every series, from the latest first day onward. */
  function align(series, syms) {
    var maps = {}, start = '', end = '9999';
    syms.forEach(function (s) {
      var a = series[s] || [], m = {};
      a.forEach(function (p) { m[p.d] = p.c; });
      maps[s] = m;
      if (a.length) { if (a[0].d > start) start = a[0].d; if (a[a.length - 1].d < end) end = a[a.length - 1].d; }
      else start = '9999';
    });
    var days = Object.keys(maps[syms[0]] || {}).filter(function (d) {
      if (d < start || d > end) return false;
      for (var i = 0; i < syms.length; i++) if (maps[syms[i]][d] == null) return false;
      return true;
    }).sort();
    var px = {};
    syms.forEach(function (s) { px[s] = days.map(function (d) { return maps[s][d]; }); });
    return { days: days, px: px, start: days[0] || null, end: days[days.length - 1] || null };
  }
  function rets(p) { var r = []; for (var i = 1; i < p.length; i++) r.push(p[i] / p[i - 1] - 1); return r; }

  /* ---------- statistics ---------- */
  function mean(a) { var s = 0; for (var i = 0; i < a.length; i++) s += a[i]; return a.length ? s / a.length : NaN; }
  function sd(a) { var m = mean(a), s = 0; for (var i = 0; i < a.length; i++) s += (a[i] - m) * (a[i] - m); return a.length > 1 ? Math.sqrt(s / (a.length - 1)) : NaN; }
  function quantile(sorted, q) {
    if (!sorted.length) return NaN;
    var pos = (sorted.length - 1) * q, lo = Math.floor(pos), hi = Math.ceil(pos);
    return sorted[lo] + (sorted[hi] - sorted[lo]) * (pos - lo);
  }
  function maxDrawdown(r) {
    var v = 1, peak = 1, dd = 0, pk = 0, tr = 0, bestPk = 0;
    for (var i = 0; i < r.length; i++) {
      v *= 1 + r[i];
      if (v > peak) { peak = v; pk = i + 1; }
      var x = v / peak - 1;
      if (x < dd) { dd = x; tr = i + 1; bestPk = pk; }
    }
    return { dd: dd, peak: bestPk, trough: tr };
  }
  function stats(r, rf, bench) {
    rf = rf || 0;
    var n = r.length, g = 1;
    for (var i = 0; i < n; i++) g *= 1 + r[i];
    var m = mean(r), s = sd(r), down = 0, dn = 0;
    var rfd = rf / YEAR;
    for (i = 0; i < n; i++) { var x = Math.min(0, r[i] - rfd); down += x * x; dn++; }
    var dsd = Math.sqrt(down / Math.max(1, dn)) * Math.sqrt(YEAR);
    var sorted = r.slice().sort(function (a, b) { return a - b; });
    function cvar(q) { var cut = quantile(sorted, q), t = 0, k = 0; for (var j = 0; j < sorted.length && sorted[j] <= cut; j++) { t += sorted[j]; k++; } return k ? -t / k : NaN; }
    var out = {
      days: n,
      cagr: n ? Math.pow(g, YEAR / n) - 1 : NaN,
      total: g - 1,
      vol: s * Math.sqrt(YEAR),
      avg: m * YEAR,
      sharpe: (m * YEAR - rf) / (s * Math.sqrt(YEAR)),
      sortino: dsd > 0 ? (m * YEAR - rf) / dsd : NaN,
      mdd: maxDrawdown(r).dd,
      var95: -quantile(sorted, 0.05), var99: -quantile(sorted, 0.01),
      cvar95: cvar(0.05), cvar99: cvar(0.01),
      worstDay: sorted[0], bestDay: sorted[sorted.length - 1]
    };
    if (bench && bench.length === n) {
      var mb = mean(bench), c = 0, vb = 0;
      for (i = 0; i < n; i++) { c += (r[i] - m) * (bench[i] - mb); vb += (bench[i] - mb) * (bench[i] - mb); }
      out.beta = vb > 0 ? c / vb : NaN;
      out.corrSpx = vb > 0 && s > 0 ? (c / (n - 1)) / (s * sd(bench)) : NaN;
    }
    return out;
  }
  function covMatrix(R) {
    var k = R.length, n = R[0].length, mu = R.map(mean), C = [];
    for (var i = 0; i < k; i++) {
      C.push([]);
      for (var j = 0; j < k; j++) {
        if (j < i) { C[i].push(C[j][i]); continue; }
        var s = 0;
        for (var t = 0; t < n; t++) s += (R[i][t] - mu[i]) * (R[j][t] - mu[j]);
        C[i].push(s / (n - 1));
      }
    }
    return { cov: C, mu: mu };
  }
  function corrMatrix(C) {
    return C.map(function (row, i) { return row.map(function (v, j) { return v / Math.sqrt(C[i][i] * C[j][j]); }); });
  }
  function mulV(M, w) { return M.map(function (row) { var s = 0; for (var j = 0; j < w.length; j++) s += row[j] * w[j]; return s; }); }
  function dot(a, b) { var s = 0; for (var i = 0; i < a.length; i++) s += a[i] * b[i]; return s; }
  function portVol(C, w) { return Math.sqrt(Math.max(0, dot(w, mulV(C, w)))); }
  /* Each holding's share of the portfolio's risk (they add up to 1). */
  function riskContrib(C, w) {
    var Cw = mulV(C, w), v = dot(w, Cw);
    return w.map(function (x, i) { return v > 0 ? x * Cw[i] / v : 0; });
  }

  /* ---------- optimisation (long only, weights add to 1, each at most cap) ---------- */
  function project(v, cap) {
    var n = v.length; cap = Math.max(cap || 1, 1 / n);
    var lo = Math.min.apply(null, v) - cap - 1, hi = Math.max.apply(null, v);
    for (var it = 0; it < 80; it++) {
      var tau = (lo + hi) / 2, s = 0;
      for (var i = 0; i < n; i++) s += Math.min(cap, Math.max(0, v[i] - tau));
      if (s > 1) lo = tau; else hi = tau;
    }
    tau = (lo + hi) / 2;
    var w = v.map(function (x) { return Math.min(cap, Math.max(0, x - tau)); }), t = w.reduce(function (a, b) { return a + b; }, 0);
    return w.map(function (x) { return x / t; });
  }
  function maxEig(C) {
    var n = C.length, v = C.map(function () { return 1 / Math.sqrt(n); }), l = 0;
    for (var it = 0; it < 60; it++) {
      var u = mulV(C, v), nn = Math.sqrt(dot(u, u));
      if (!(nn > 0)) return 1e-12;
      l = nn; v = u.map(function (x) { return x / nn; });
    }
    return l;
  }
  /* minimise w'Cw - lam * mu'w (accelerated projected gradient). */
  function solve(C, mu, lam, cap, w0, L) {
    var n = mu.length, step = 1 / (2 * (L || maxEig(C)) + 1e-18);
    var w = project((w0 || mu.map(function () { return 1 / n; })).slice(), cap), y = w.slice(), t = 1;
    for (var it = 0; it < 4000; it++) {
      var g = mulV(C, y).map(function (x, i) { return 2 * x - lam * mu[i]; });
      var wn = project(y.map(function (x, i) { return x - step * g[i]; }), cap);
      var tn = (1 + Math.sqrt(1 + 4 * t * t)) / 2, ch = 0;
      for (var i = 0; i < n; i++) ch = Math.max(ch, Math.abs(wn[i] - w[i]));
      y = wn.map(function (x, i) { return x + ((t - 1) / tn) * (x - w[i]); });
      w = wn; t = tn;
      if (ch < 1e-11 && it > 20) break;
    }
    return w;
  }
  function riskParity(C) {
    var n = C.length, w = C.map(function (r, i) { return 1 / Math.sqrt(C[i][i]); });
    var s0 = w.reduce(function (a, b) { return a + b; }, 0); w = w.map(function (x) { return x / s0; });
    for (var it = 0; it < 500; it++) {
      var rc = riskContrib(C, w), worst = 0;
      w = w.map(function (x, i) { worst = Math.max(worst, Math.abs(rc[i] - 1 / n)); return x * Math.sqrt((1 / n) / Math.max(rc[i], 1e-12)); });
      var s = w.reduce(function (a, b) { return a + b; }, 0); w = w.map(function (x) { return x / s; });
      if (worst < 1e-9) break;
    }
    return w;
  }
  /* Annualised mean (mu) and covariance (C) in, the long-only efficient frontier and the named portfolios out. */
  function optimise(mu, C, rf, cap) {
    var n = mu.length, L = maxEig(C), spread = Math.max.apply(null, mu) - Math.min.apply(null, mu);
    var hi = 60 * L / Math.max(spread, 1e-6), K = 48, pts = [], w = null;
    function point(lam, w0) {
      var ww = solve(C, mu, lam, cap, w0, L), r = dot(ww, mu), v = portVol(C, ww);
      return { lam: lam, w: ww, ret: r, vol: v, sharpe: v > 0 ? (r - rf) / v : NaN };
    }
    for (var k = 0; k <= K; k++) { var p = point(hi * Math.pow(k / K, 3), w); w = p.w; pts.push(p); }
    var best = 0;
    pts.forEach(function (p, i) { if (p.sharpe > pts[best].sharpe) best = i; });
    var a = pts[Math.max(0, best - 1)].lam, b = pts[Math.min(K, best + 1)].lam, gr = (Math.sqrt(5) - 1) / 2;
    var c1 = b - gr * (b - a), c2 = a + gr * (b - a), p1 = point(c1, pts[best].w), p2 = point(c2, pts[best].w);
    for (var it = 0; it < 30; it++) {
      if (p1.sharpe > p2.sharpe) { b = c2; c2 = c1; p2 = p1; c1 = b - gr * (b - a); p1 = point(c1, p2.w); }
      else { a = c1; c1 = c2; p1 = p2; c2 = a + gr * (b - a); p2 = point(c2, p1.w); }
    }
    var ms = [pts[best], p1, p2].sort(function (x, y) { return y.sharpe - x.sharpe; })[0];
    var frontier = pts.filter(function (p, i) { return i === 0 || p.ret > pts[i - 1].ret + 1e-7; });
    var rp = riskParity(C), eq = mu.map(function () { return 1 / n; });
    function named(ww) { var r = dot(ww, mu), v = portVol(C, ww); return { w: ww, ret: r, vol: v, sharpe: v > 0 ? (r - rf) / v : NaN }; }
    return { frontier: frontier, minVar: named(pts[0].w), maxSharpe: named(ms.w), riskParity: named(rp), equal: named(eq), cap: Math.max(cap || 1, 1 / n) };
  }

  /* ---------- history: years, slumps ---------- */
  function lookup(series) { var m = {}; (series || []).forEach(function (p) { m[p.d] = p.c; }); return m; }
  function closeOnOrBefore(series, d) {
    var lo = 0, hi = series.length - 1, ans = null;
    while (lo <= hi) { var mid = (lo + hi) >> 1; if (series[mid].d <= d) { ans = series[mid]; lo = mid + 1; } else hi = mid - 1; }
    return ans;
  }
  function yearEnds(series) {
    var out = {};
    series.forEach(function (p) { out[p.d.slice(0, 4)] = p; });
    return out;
  }
  /* Calendar-year returns of the weights (put back to target each 1 January) and of the S&P 500, from 1996. */
  function calendarYears(series, syms, weights, bench, fromYear) {
    fromYear = fromYear || 1996;
    var ends = {}; syms.concat([bench]).forEach(function (s) { ends[s] = yearEnds(series[s] || []); });
    var bEnds = ends[bench], years = Object.keys(bEnds).filter(function (y) { return +y >= fromYear && bEnds[String(+y - 1)]; }).sort().reverse();
    var lastDay = (series[bench] || []).length ? series[bench][series[bench].length - 1].d : '';
    return years.map(function (y) {
      var prev = String(+y - 1), b = bEnds[y].c / bEnds[prev].c - 1, sum = 0, missing = [];
      syms.forEach(function (s, i) {
        var e = ends[s][y], p = ends[s][prev];
        if (!e || !p || e.d.slice(0, 4) !== y || p.d.slice(0, 4) !== prev || (y === lastDay.slice(0, 4) && e.d < lastDay.slice(0, 7) + '-01')) { missing.push(s); return; }
        sum += weights[i] * (e.c / p.c - 1);
      });
      return { year: +y, spx: b, port: missing.length ? null : sum, diff: missing.length ? null : sum - b, missing: missing, partial: y === lastDay.slice(0, 4) };
    });
  }
  /* Every S&P 500 slump of at least `min` (as a fraction) from 1996, peak to low, from the benchmark's own closes. */
  /* Falls from a record close, then falls of the same size from the highs on the way back up (2010 and 2011 sit inside 2007's). */
  function slumps(benchSeries, min, fromDate) {
    min = min || 0.15; fromDate = fromDate || '1996-01-01';
    var a = (benchSeries || []).filter(function (p) { return p.d >= fromDate; }), top = recordFalls(a, min), out = top.slice();
    top.forEach(function (s) {
      var seg = a.filter(function (p) { return p.d > s.low && (!s.recovered || p.d < s.recovered); });
      recordFalls(seg, min).forEach(function (x) { x.inside = s.peak; out.push(x); });
    });
    return out.sort(function (x, y) { return x.peak < y.peak ? -1 : 1; });
  }
  function recordFalls(a, min) {
    var out = [];
    if (!a.length) return out;
    var peak = a[0], low = null, open = false;
    for (var i = 1; i < a.length; i++) {
      var p = a[i];
      if (p.c >= peak.c) {
        if (open) out.push({ peak: peak.d, peakPx: peak.c, low: low.d, lowPx: low.c, drop: low.c / peak.c - 1, recovered: p.d });
        peak = p; low = null; open = false; continue;
      }
      if (!low || p.c < low.c) low = p;
      if (low.c / peak.c - 1 <= -min) open = true;
    }
    if (open) out.push({ peak: peak.d, peakPx: peak.c, low: low.d, lowPx: low.c, drop: low.c / peak.c - 1, recovered: null });
    return out;
  }
  /* What the weights did from each slump's peak to its low, held without trading. */
  function replay(slumpList, series, syms, weights) {
    return slumpList.map(function (s) {
      var sum = 0, missing = [], worst = null;
      syms.forEach(function (sym, i) {
        var a = series[sym] || [], p = closeOnOrBefore(a, s.peak), l = closeOnOrBefore(a, s.low);
        if (!a.length || !p || !l || a[0].d > s.peak) { missing.push(sym); return; }
        var r = l.c / p.c - 1; sum += weights[i] * r;
        if (!worst || r < worst.r) worst = { sym: sym, r: r };
      });
      return Object.assign({}, s, { port: missing.length ? null : sum, missing: missing, worst: worst, days: Math.round((Date.parse(s.low) - Date.parse(s.peak)) / DAY / 1000) });
    });
  }

  /* ---------- the whole run ---------- */
  function parseHoldings(text) {
    var out = [], seen = {};
    String(text || '').split(/[\n,;]+/).forEach(function (part) {
      var m = part.trim().toUpperCase().match(/^([A-Z0-9.^=\-]{1,15})(?:\s*[: ]\s*([0-9]*\.?[0-9]+)\s*%?)?$/);
      if (!m || seen[m[1]]) return;
      seen[m[1]] = 1;
      out.push({ sym: m[1].replace(/\./g, '-'), w: m[2] != null ? +m[2] : null });
    });
    var given = out.filter(function (h) { return h.w != null; }), tot = given.reduce(function (a, h) { return a + h.w; }, 0);
    var rest = out.length - given.length;
    out.forEach(function (h) { if (h.w == null) h.w = rest ? Math.max(0, (tot < 100 ? 100 - tot : 0)) / rest : 0; });
    var all = out.reduce(function (a, h) { return a + h.w; }, 0);
    if (!(all > 0)) out.forEach(function (h) { h.w = 1 / out.length; });
    else out.forEach(function (h) { h.w = h.w / all; });
    return out;
  }
  function trimWindow(al, years) {
    if (!years || !al.days.length) return al;
    var last = al.days[al.days.length - 1], cut = String(+last.slice(0, 4) - years) + last.slice(4);
    var i0 = 0; while (i0 < al.days.length && al.days[i0] < cut) i0++;
    var px = {}; Object.keys(al.px).forEach(function (s) { px[s] = al.px[s].slice(i0); });
    return { days: al.days.slice(i0), px: px, start: al.days[i0], end: last };
  }
  function analyse(series, holdings, opts) {
    opts = opts || {};
    var bench = opts.bench || 'SPY', rf = opts.rf || 0, syms = holdings.map(function (h) { return h.sym; }), w = holdings.map(function (h) { return h.w; });
    var have = syms.filter(function (s) { return (series[s] || []).length > 60; });
    if (have.length !== syms.length) return { error: 'no price history for ' + syms.filter(function (s) { return have.indexOf(s) < 0; }).join(', ') };
    var al = trimWindow(align(series, syms.indexOf(bench) >= 0 ? syms : syms.concat([bench])), opts.years || 0);
    if (al.days.length < 130) return { error: 'the holdings share only ' + al.days.length + ' trading days; at least 130 are needed' };
    var R = syms.map(function (s) { return rets(al.px[s]); }), B = rets(al.px[bench]);
    var cm = covMatrix(R), C = cm.cov.map(function (r) { return r.map(function (v) { return v * YEAR; }); }), mu = cm.mu.map(function (m) { return m * YEAR; });
    var P = B.map(function (_, t) { var s = 0; for (var i = 0; i < syms.length; i++) s += w[i] * R[i][t]; return s; });
    var lastYear = Math.min(YEAR, B.length), RY = R.map(function (r) { return r.slice(-lastYear); });
    var opt = optimise(mu, C, rf, opts.cap || 1);
    var named = { current: { w: w, ret: dot(w, mu), vol: portVol(C, w) } };
    named.current.sharpe = (named.current.ret - rf) / named.current.vol;
    ['minVar', 'maxSharpe', 'riskParity', 'equal'].forEach(function (k) { named[k] = opt[k]; });
    var nr = {}; Object.keys(named).forEach(function (k) {
      var ww = named[k].w, pr = B.map(function (_, t) { var s = 0; for (var i = 0; i < syms.length; i++) s += ww[i] * R[i][t]; return s; });
      nr[k] = stats(pr, rf, B);
    });
    var bSlumps = slumps(series[bench], opts.slump || 0.15, '1996-01-01');
    return {
      syms: syms, weights: w, bench: bench, rf: rf, window: { start: al.start, end: al.end, days: al.days.length },
      days: al.days, portRets: P, benchRets: B,
      holdings: syms.map(function (s, i) { return Object.assign({ sym: s, w: w[i] }, stats(R[i], rf, B)); }),
      port: stats(P, rf, B), benchStats: stats(B, rf, B),
      mu: mu, cov: C, corr: corrMatrix(cm.cov), corr1y: corrMatrix(covMatrix(RY).cov),
      risk: riskContrib(C, w), frontier: opt.frontier, named: named, namedStats: nr, cap: opt.cap,
      years: calendarYears(series, syms, w, bench, 1996),
      stress: replay(bSlumps, series, syms, w)
    };
  }

  /* ---------- page ---------- */
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var PRESETS = [
    { id: 'cross', n: 'Cross-asset ETFs', t: 'SPY 30, QQQ 10, IWM 5, EFA 10, EEM 5, TLT 10, IEF 10, LQD 5, HYG 5, GLD 5, DBC 3, VNQ 2' },
    { id: 'sixty', n: '60 / 40', t: 'SPY 60, IEF 40' },
    { id: 'sect', n: 'S&P 500 sectors', t: 'XLK, XLF, XLV, XLY, XLC, XLI, XLP, XLE, XLU, XLRE, XLB' },
    { id: 'mag', n: 'Magnificent 7', t: 'AAPL, MSFT, NVDA, AMZN, GOOGL, META, TSLA' },
    { id: 'aw', n: 'All-weather style', t: 'SPY 30, TLT 40, IEF 15, GLD 7.5, DBC 7.5' }
  ];
  var NAMES = { current: 'Your weights', minVar: 'Lowest risk', maxSharpe: 'Best return for risk', riskParity: 'Equal risk', equal: 'Equal weights' };
  var COLORS = { current: '#F0B429', minVar: '#5cc8a8', maxSharpe: '#00e5ff', riskParity: '#c58af9', equal: '#b5ad99' };
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function pct(x, d) { return isFinite(x) ? (x * 100).toFixed(d == null ? 1 : d) + '%' : '·'; }
  function spct(x, d) { return isFinite(x) ? (x >= 0 ? '+' : '') + (x * 100).toFixed(d == null ? 1 : d) + '%' : '·'; }
  function num(x, d) { return isFinite(x) ? x.toFixed(d == null ? 2 : d) : '·'; }
  function cls(x) { return isFinite(x) ? (x >= 0 ? 'ps-good' : 'ps-bad') : 'ps-dim'; }
  function heat(v) {
    var a = Math.max(-1, Math.min(1, v));
    if (a >= 0) return 'rgba(224,122,106,' + (0.12 + 0.78 * a).toFixed(2) + ')';
    return 'rgba(92,200,168,' + (0.12 + 0.78 * -a).toFixed(2) + ')';
  }
  function benchName(b) { return b === 'SPY' ? 'S&P 500 (SPY)' : b; }

  function tilesHtml(A) {
    var p = A.port, b = A.benchStats;
    function t(l, v, s, c) { return '<div class="ps-tile"><div class="ps-tl">' + l + '</div><div class="ps-tv ' + (c || '') + '">' + v + '</div><div class="ps-ts">' + s + '</div></div>'; }
    return t('Yearly return', spct(p.cagr), 'S&P 500 ' + spct(b.cagr) + ' over the same days', cls(p.cagr - b.cagr)) +
      t('Yearly swings (volatility)', pct(p.vol), 'S&P 500 ' + pct(b.vol)) +
      t('Sharpe ratio', num(p.sharpe), 'S&P 500 ' + num(b.sharpe) + ' · cash at ' + pct(A.rf, 2) + ' a year') +
      t('Deepest fall', pct(p.mdd), 'S&P 500 ' + pct(b.mdd), 'ps-bad') +
      t('Bad day, 1 in 20 (VaR 95%)', '−' + pct(p.var95, 2), 'average of the worst 5% of days −' + pct(p.cvar95, 2)) +
      t('Beta to the S&P 500', num(p.beta), 'correlation ' + num(p.corrSpx));
  }
  function holdingsHtml(A) {
    var order = A.holdings.map(function (h, i) { return i; });
    order.sort(function (x, y) {
      if (A.holdings[x].sym === A.bench) return -1; if (A.holdings[y].sym === A.bench) return 1;
      return A.holdings[y].w - A.holdings[x].w;
    });
    var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Holding</th><th>Weight</th><th>Share of risk</th><th>Yearly return</th><th>Volatility</th><th>Sharpe</th><th>Sortino</th><th>Deepest fall</th><th>VaR 95%</th><th>VaR 99%</th><th>Beta</th></tr></thead><tbody>';
    function row(name, x, w, rc, pin) {
      return '<tr' + (pin ? ' class="ps-pin"' : '') + '><td class="l">' + name + '</td><td>' + (w == null ? '' : pct(w)) + '</td><td>' + (rc == null ? '' : pct(rc)) + '</td><td class="' + cls(x.cagr) + '">' + spct(x.cagr) + '</td><td>' + pct(x.vol) + '</td><td>' + num(x.sharpe) + '</td><td>' + num(x.sortino) + '</td><td class="ps-bad">' + pct(x.mdd) + '</td><td>−' + pct(x.var95, 2) + '</td><td>−' + pct(x.var99, 2) + '</td><td>' + num(x.beta) + '</td></tr>';
    }
    var bi = A.syms.indexOf(A.bench);
    if (bi < 0) h += row(benchName(A.bench) + ' <span class="ps-sym">benchmark</span>', A.benchStats, null, null, true);
    else h += row(benchName(A.bench), A.holdings[bi], A.holdings[bi].w, A.risk[bi], true);
    h += row('<b>Your portfolio</b>', A.port, 1, 1, true);
    order.forEach(function (i) { if (i === bi) return; var x = A.holdings[i]; h += row(esc(x.sym), x, x.w, A.risk[i], false); });
    return h + '</tbody></table></div>';
  }
  function riskBarsHtml(A) {
    var idx = A.syms.map(function (s, i) { return i; }).sort(function (x, y) { return A.risk[y] - A.risk[x]; }), mx = Math.max.apply(null, A.risk.concat(A.weights));
    var h = '<div class="ps-legend"><span><i style="background:#6a6455"></i>weight</span><span><i style="background:#F0B429"></i>share of risk</span></div><div class="ps-bars" style="grid-template-columns:minmax(70px,120px) 1fr 120px">';
    idx.forEach(function (i) {
      h += '<div class="ps-bn">' + esc(A.syms[i]) + '</div><div class="ps-track" style="height:16px"><i style="left:0;top:0;height:7px;width:' + (100 * A.weights[i] / mx).toFixed(1) + '%;background:#6a6455"></i><i style="left:0;top:8px;height:7px;width:' + (100 * Math.max(0, A.risk[i]) / mx).toFixed(1) + '%;background:#F0B429"></i></div><div class="ps-bv">' + pct(A.weights[i]) + ' → <b>' + pct(A.risk[i]) + '</b></div>';
    });
    return h + '</div>';
  }
  function corrHtml(M, syms) {
    var n = syms.length, h = '<div class="ps-quilt" style="grid-template-columns:64px repeat(' + n + ',minmax(34px,1fr))"><div class="ps-qh"></div>';
    syms.forEach(function (s) { h += '<div class="ps-qh">' + esc(s) + '</div>'; });
    for (var i = 0; i < n; i++) {
      h += '<div class="ps-qh" style="text-align:left">' + esc(syms[i]) + '</div>';
      for (var j = 0; j < n; j++) h += '<div title="' + esc(syms[i] + ' with ' + syms[j] + ': ' + M[i][j].toFixed(2)) + '" style="background:' + (i === j ? '#2B2820' : heat(M[i][j])) + ';color:' + (i === j ? '#8a836f' : '#0C0B09') + '">' + (i === j ? '1' : M[i][j].toFixed(2)) + '</div>';
    }
    return h + '</div>';
  }
  function frontierSvg(A) {
    var W = 760, H = 360, l = 54, r = 16, t = 14, b = 38, pts = [];
    A.frontier.forEach(function (p) { pts.push([p.vol, p.ret]); });
    A.holdings.forEach(function (x, i) { pts.push([Math.sqrt(A.cov[i][i]), A.mu[i]]); });
    Object.keys(A.named).forEach(function (k) { pts.push([A.named[k].vol, A.named[k].ret]); });
    var x0 = 0, x1 = Math.max.apply(null, pts.map(function (p) { return p[0]; })) * 1.08;
    var y0 = Math.min(0, Math.min.apply(null, pts.map(function (p) { return p[1]; }))), y1 = Math.max.apply(null, pts.map(function (p) { return p[1]; })) * 1.1;
    function X(v) { return l + (v - x0) / (x1 - x0) * (W - l - r); }
    function Y(v) { return t + (1 - (v - y0) / (y1 - y0)) * (H - t - b); }
    var s = '<svg viewBox="0 0 ' + W + ' ' + H + '" width="100%" style="max-width:' + W + 'px;display:block" role="img" aria-label="efficient frontier">';
    for (var k = 0; k <= 5; k++) {
      var gx = x0 + (x1 - x0) * k / 5, gy = y0 + (y1 - y0) * k / 5;
      s += '<line x1="' + X(gx) + '" x2="' + X(gx) + '" y1="' + t + '" y2="' + (H - b) + '" stroke="#2B2820"/><text x="' + X(gx) + '" y="' + (H - b + 14) + '" fill="#8a836f" font-size="10" text-anchor="middle" font-family="monospace">' + pct(gx, 0) + '</text>';
      s += '<line x1="' + l + '" x2="' + (W - r) + '" y1="' + Y(gy) + '" y2="' + Y(gy) + '" stroke="#2B2820"/><text x="' + (l - 6) + '" y="' + (Y(gy) + 3) + '" fill="#8a836f" font-size="10" text-anchor="end" font-family="monospace">' + pct(gy, 0) + '</text>';
    }
    s += '<text x="' + ((l + W - r) / 2) + '" y="' + (H - 6) + '" fill="#b5ad99" font-size="11" text-anchor="middle">yearly swings (volatility)</text>';
    s += '<text x="12" y="' + ((t + H - b) / 2) + '" fill="#b5ad99" font-size="11" text-anchor="middle" transform="rotate(-90 12 ' + ((t + H - b) / 2) + ')">average yearly return</text>';
    s += '<path d="' + A.frontier.map(function (p, i) { return (i ? 'L' : 'M') + X(p.vol).toFixed(1) + ' ' + Y(p.ret).toFixed(1); }).join('') + '" fill="none" stroke="#F0B429" stroke-width="2.2"><title>Efficient frontier: the best average return for each level of swings, with no shorting and each holding at most ' + pct(A.cap, 0) + '</title></path>';
    A.holdings.forEach(function (x, i) {
      var vx = X(Math.sqrt(A.cov[i][i])), vy = Y(A.mu[i]);
      s += '<circle cx="' + vx.toFixed(1) + '" cy="' + vy.toFixed(1) + '" r="3.5" fill="#6a6455"><title>' + esc(x.sym) + ': return ' + pct(A.mu[i]) + ', swings ' + pct(Math.sqrt(A.cov[i][i])) + '</title></circle><text x="' + (vx + 5).toFixed(1) + '" y="' + (vy - 4).toFixed(1) + '" fill="#8a836f" font-size="10" font-family="monospace">' + esc(x.sym) + '</text>';
    });
    Object.keys(A.named).forEach(function (k) {
      var p = A.named[k];
      s += '<circle cx="' + X(p.vol).toFixed(1) + '" cy="' + Y(p.ret).toFixed(1) + '" r="' + (k === 'current' ? 7 : 6) + '" fill="' + COLORS[k] + '" stroke="#0C0B09" stroke-width="1.5"><title>' + NAMES[k] + ': return ' + pct(p.ret) + ', swings ' + pct(p.vol) + ', Sharpe ' + num(p.sharpe) + '</title></circle>';
    });
    return s + '</svg><div class="ps-legend" style="margin-top:6px">' + Object.keys(A.named).map(function (k) { return '<span><i style="background:' + COLORS[k] + ';height:9px;width:9px;border-radius:50%"></i>' + NAMES[k] + '</span>'; }).join('') + '<span><i style="background:#F0B429"></i>efficient frontier</span><span><i style="background:#6a6455;height:7px;width:7px;border-radius:50%"></i>single holding</span></div>';
  }
  function weightsHtml(A) {
    var keys = ['current', 'maxSharpe', 'minVar', 'riskParity', 'equal'], S = A.namedStats;
    var order = A.syms.map(function (s, i) { return i; }).sort(function (x, y) { if (A.syms[x] === A.bench) return -1; if (A.syms[y] === A.bench) return 1; return A.weights[y] - A.weights[x]; });
    var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l"></th>' + keys.map(function (k) { return '<th style="color:' + COLORS[k] + '">' + NAMES[k] + '</th>'; }).join('') + '</tr></thead><tbody>';
    function line(label, f, c) { return '<tr class="ps-pin"><td class="l">' + label + '</td>' + keys.map(function (k) { var v = f(k); return '<td class="' + (c ? cls(v) : '') + '">' + (c ? spct(v) : v) + '</td>'; }).join('') + '</tr>'; }
    h += line('Yearly return', function (k) { return S[k].cagr; }, true);
    h += line('Volatility', function (k) { return pct(S[k].vol); });
    h += line('Sharpe', function (k) { return num(S[k].sharpe); });
    h += line('Deepest fall', function (k) { return pct(S[k].mdd); });
    h += line('VaR 95% (one day)', function (k) { return '−' + pct(S[k].var95, 2); });
    order.forEach(function (i) {
      h += '<tr><td class="l">' + esc(A.syms[i] === A.bench ? benchName(A.syms[i]) : A.syms[i]) + '</td>' + keys.map(function (k) { var v = A.named[k].w[i]; return '<td' + (v < 0.0005 ? ' class="ps-dim"' : '') + '>' + pct(v) + '</td>'; }).join('') + '</tr>';
    });
    return h + '</tbody></table></div>';
  }
  function lineSvg(id, days, series, opts) {
    opts = opts || {};
    var W = 900, H = opts.h || 240, l = 58, r = 12, t = 10, b = 24, n = days.length;
    var all = []; series.forEach(function (s) { all = all.concat(s.v.filter(isFinite)); });
    var lo = Math.min.apply(null, all), hi = Math.max.apply(null, all);
    if (opts.zeroTop) hi = 0;
    var useLog = opts.log && lo > 0;
    function T(v) { return useLog ? Math.log(v) : v; }
    var tl = T(lo), th = T(hi); if (th === tl) th = tl + 1;
    function X(i) { return l + i / Math.max(1, n - 1) * (W - l - r); }
    function Y(v) { return t + (1 - (T(v) - tl) / (th - tl)) * (H - t - b); }
    var s = '<svg id="' + id + '" viewBox="0 0 ' + W + ' ' + H + '" width="100%" preserveAspectRatio="none" style="display:block;height:' + H + 'px">';
    for (var k = 0; k <= 4; k++) {
      var v = useLog ? Math.exp(tl + (th - tl) * k / 4) : lo + (hi - lo) * k / 4;
      s += '<line x1="' + l + '" x2="' + (W - r) + '" y1="' + Y(v) + '" y2="' + Y(v) + '" stroke="#2B2820"/><text x="' + (l - 6) + '" y="' + (Y(v) + 3) + '" fill="#8a836f" font-size="10" text-anchor="end" font-family="monospace">' + opts.fmt(v) + '</text>';
    }
    var lastY = '';
    for (var i = 0; i < n; i++) {
      var y = days[i].slice(0, 4);
      if (y !== lastY && (n < 800 || +y % Math.max(1, Math.round(n / 252 / 8)) === 0)) { s += '<text x="' + X(i) + '" y="' + (H - 6) + '" fill="#8a836f" font-size="10" font-family="monospace">' + y + '</text>'; }
      lastY = y;
    }
    series.forEach(function (sr) {
      var step = Math.max(1, Math.floor(n / 1400)), d = '';
      for (var i = 0; i < n; i += step) if (isFinite(sr.v[i])) d += (d ? 'L' : 'M') + X(i).toFixed(1) + ' ' + Y(sr.v[i]).toFixed(1);
      if (isFinite(sr.v[n - 1])) d += 'L' + X(n - 1).toFixed(1) + ' ' + Y(sr.v[n - 1]).toFixed(1);
      s += '<path d="' + d + '" fill="' + (sr.fill || 'none') + '" stroke="' + sr.c + '" stroke-width="' + (sr.w || 1.6) + '" vector-effect="non-scaling-stroke"/>';
    });
    return s + '<line class="pl-cross" x1="0" x2="0" y1="' + t + '" y2="' + (H - b) + '" stroke="#6a6455" style="display:none"/></svg>';
  }
  function growthData(A) {
    var g = [10000], gb = [10000], dd = [0], ddb = [0], pk = 10000, pkb = 10000;
    for (var i = 0; i < A.portRets.length; i++) {
      var v = g[i] * (1 + A.portRets[i]), vb = gb[i] * (1 + A.benchRets[i]);
      g.push(v); gb.push(vb); pk = Math.max(pk, v); pkb = Math.max(pkb, vb); dd.push(v / pk - 1); ddb.push(vb / pkb - 1);
    }
    return { g: g, gb: gb, dd: dd, ddb: ddb };
  }
  function yearsHtml(A) {
    var rows = A.years.filter(function (y) { return y.port != null; }), first = A.years.length ? A.years[A.years.length - 1].year : null;
    var h = '<div class="ps-scroll" style="max-height:520px"><table class="ps-t"><thead><tr><th class="l">Year</th><th>S&amp;P 500</th><th>Your weights</th><th>Difference</th><th class="l"></th></tr></thead><tbody>';
    A.years.forEach(function (y) {
      h += '<tr><td class="l">' + y.year + (y.partial ? ' <span class="ps-sym">so far</span>' : '') + '</td><td class="' + cls(y.spx) + '">' + spct(y.spx) + '</td><td class="' + cls(y.port) + '">' + (y.port == null ? '·' : spct(y.port)) + '</td><td class="' + cls(y.diff) + '">' + (y.diff == null ? '·' : spct(y.diff)) + '</td><td class="l ps-dim">' + (y.missing.length ? 'not yet trading: ' + esc(y.missing.join(', ')) : '') + '</td></tr>';
    });
    h += '</tbody></table></div>';
    var beat = rows.filter(function (y) { return !y.partial && y.diff > 0; }).length, full = rows.filter(function (y) { return !y.partial; }).length;
    return { html: h, note: full ? 'Your weights beat the S&P 500 in ' + beat + ' of ' + full + ' full years they can be measured' + (first ? ' (table from ' + first + ')' : '') + '. Weights are put back to target each 1 January; dividends are not added to either side.' : '' };
  }
  function yearBarsSvg(A) {
    var ys = A.years.slice().reverse(), W = 900, H = 200, l = 40, r = 8, t = 10, b = 22, n = ys.length;
    if (!n) return '';
    var vals = []; ys.forEach(function (y) { vals.push(y.spx); if (y.port != null) vals.push(y.port); });
    var lo = Math.min(0, Math.min.apply(null, vals)), hi = Math.max(0, Math.max.apply(null, vals)), bw = (W - l - r) / n;
    function Y(v) { return t + (1 - (v - lo) / (hi - lo)) * (H - t - b); }
    var s = '<svg viewBox="0 0 ' + W + ' ' + H + '" width="100%" style="display:block"><line x1="' + l + '" x2="' + (W - r) + '" y1="' + Y(0) + '" y2="' + Y(0) + '" stroke="#3A3628"/>';
    [lo, hi].forEach(function (v) { s += '<text x="' + (l - 4) + '" y="' + (Y(v) + 3) + '" fill="#8a836f" font-size="10" text-anchor="end" font-family="monospace">' + pct(v, 0) + '</text>'; });
    ys.forEach(function (y, i) {
      var x = l + i * bw;
      function bar(v, dx, c) { var y0 = Y(Math.max(0, v)), y1 = Y(Math.min(0, v)); return '<rect x="' + (x + dx).toFixed(1) + '" y="' + y0.toFixed(1) + '" width="' + Math.max(1, bw * 0.38).toFixed(1) + '" height="' + Math.max(0.5, y1 - y0).toFixed(1) + '" fill="' + c + '"><title>' + y.year + ' ' + (c === '#6a6455' ? 'S&P 500 ' : 'your weights ') + spct(v) + '</title></rect>'; }
      s += bar(y.spx, bw * 0.1, '#6a6455');
      if (y.port != null) s += bar(y.port, bw * 0.5, y.port >= y.spx ? '#5cc8a8' : '#e07a6a');
      if (n < 20 || i % 2 === 0) s += '<text x="' + (x + bw / 2) + '" y="' + (H - 6) + '" fill="#8a836f" font-size="9.5" text-anchor="middle" font-family="monospace">' + String(y.year).slice(2) + '</text>';
    });
    return s + '</svg><div class="ps-legend" style="margin-top:4px"><span><i style="background:#6a6455"></i>S&amp;P 500</span><span><i style="background:#5cc8a8"></i>your weights, ahead</span><span><i style="background:#e07a6a"></i>your weights, behind</span></div>';
  }
  function stressHtml(A) {
    var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">S&amp;P 500 slump</th><th>From the top</th><th>To the low</th><th>Days</th><th>S&amp;P 500</th><th>Your weights</th><th class="l">Worst holding</th><th class="l">Back at the top</th></tr></thead><tbody>';
    A.stress.slice().reverse().forEach(function (s) {
      h += '<tr><td class="l">' + s.peak.slice(0, 7) + (s.inside ? ' <span class="ps-sym">on the way back from ' + s.inside.slice(0, 7) + '</span>' : '') + '</td><td>' + s.peak + '</td><td>' + s.low + '</td><td>' + s.days + '</td><td class="ps-bad">' + spct(s.drop) + '</td><td class="' + cls(s.port) + '">' + (s.port == null ? '<span class="ps-dim">not all traded: ' + esc(s.missing.join(', ')) + '</span>' : spct(s.port)) + '</td><td class="l">' + (s.worst && s.port != null ? esc(s.worst.sym) + ' ' + spct(s.worst.r) : '') + '</td><td class="l">' + (s.recovered || '<span class="ps-warn">not yet</span>') + '</td></tr>';
    });
    return h + '</tbody></table></div>';
  }
  function sourcesHtml(A, meta) {
    return '<p class="ps-note">Prices: daily closes from the JustHodl data service (exchange data held in the JustHodl warehouse, Yahoo Finance where the warehouse has none). Closes are adjusted for splits; dividends are not added, so bond and high-dividend holdings look a little worse than their total return. ' +
      'Risk-free rate: ' + esc(meta.rfNote) + '. Statistics use the ' + A.window.days.toLocaleString() + ' trading days that every holding shares (' + A.window.start + ' to ' + A.window.end + '); the year table and the slump replay use each holding\'s full history back to 1996. ' +
      'Volatility is the standard deviation of daily returns × √252. Sharpe = (average daily return × 252 − cash rate) ÷ volatility. Sortino uses only the days below the cash rate. VaR and the average of the worst days come from the actual daily returns (historical, one day). Share of risk = weight × (covariance × weights) ÷ portfolio variance. ' +
      'The efficient frontier, lowest-risk and best return-for-risk mixes are found by minimising variance − λ × return with no shorting, weights adding to 100% and each holding at most ' + pct(A.cap, 0) + '. Past returns and correlations change; the optimiser trusts them fully, so treat its weights as a starting point, not a forecast.</p>';
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var cache = {}, rfCache = null, store = win.localStorage, last = null;
    function fetchJson(urls) {
      var i = 0;
      function next() {
        if (i >= urls.length) return Promise.reject(new Error('no answer'));
        var u = urls[i++];
        return win.fetch(u).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }).catch(next);
      }
      return next();
    }
    function bars(sym) {
      if (cache[sym]) return cache[sym];
      var q = '/yf-ohlc?symbol=' + encodeURIComponent(sym) + '&range=max&interval=1d';
      cache[sym] = fetchJson([PROXY + q, q]).then(function (d) { return cleanBars(d && d.bars); }).catch(function () { return []; });
      return cache[sym];
    }
    function cashSeries() {
      if (!rfCache) rfCache = fetchJson([PROXY + '/fred?series=TB3MS&obs=600']).then(function (d) { return (d && d.bars) || []; }).catch(function () { return []; });
      return rfCache;
    }
    function status(h) { $('ps-status').innerHTML = h; }
    function presets() {
      $('pl-presets').innerHTML = PRESETS.map(function (p) { return '<button type="button" class="ps-btn" data-pl-preset="' + p.id + '">' + p.n + '</button>'; }).join('');
      $('pl-presets').onclick = function (e) {
        var b = e.target.closest('[data-pl-preset]'); if (!b) return;
        var p = PRESETS.filter(function (x) { return x.id === b.getAttribute('data-pl-preset'); })[0];
        $('pl-input').value = p.t; run();
      };
    }
    function run() {
      var text = $('pl-input').value, holds = parseHoldings(text);
      if (holds.length < 2) { status('<span class="ps-warn">Type at least two tickers, for example <b>SPY 60, IEF 40</b>.</span>'); return; }
      if (holds.length > 25) { status('<span class="ps-warn">Up to 25 holdings at a time.</span>'); return; }
      var cap = +$('pl-cap').value || 1, years = +$('pl-years').value || 0;
      try { store.setItem('jh-portlab', JSON.stringify({ text: text, cap: cap, years: years })); } catch (e) { /* private mode */ }
      status('Reading daily prices for ' + holds.length + ' holdings and the S&amp;P 500…');
      var syms = holds.map(function (h) { return h.sym; }); if (syms.indexOf('SPY') < 0) syms.push('SPY');
      Promise.all(syms.map(bars).concat([cashSeries()])).then(function (res) {
        var series = {}; syms.forEach(function (s, i) { series[s] = res[i]; });
        var cash = res[res.length - 1], missing = syms.filter(function (s) { return series[s].length < 60; });
        if (missing.length) { status('<span class="ps-warn">No price history came back for ' + esc(missing.join(', ')) + '. Check the ticker (class shares use a dash, like BRK-B).</span>'); return; }
        var al = trimWindow(align(series, syms), years), rf = 0, rfNote = 'the 3-month Treasury bill rate could not be read, so cash counts as 0%';
        if (cash.length && al.start) {
          var inside = cash.filter(function (b) { return b.date >= al.start.slice(0, 7) && b.date <= al.end; });
          if (inside.length) { rf = mean(inside.map(function (b) { return b.value / 100; })); rfNote = 'the 3-month Treasury bill (FRED TB3MS) averaged ' + pct(rf, 2) + ' a year over the window'; }
        }
        var A = analyse(series, holds, { rf: rf, cap: cap, years: years, bench: 'SPY' });
        if (A.error) { status('<span class="ps-warn">' + esc(A.error) + '.</span>'); return; }
        last = A; draw(A, { rfNote: rfNote, years: years });
        var trimmed = holds.length && al.start && series.SPY[0] && al.start > series.SPY[0].d;
        status('<b>' + holds.length + ' holdings</b>, measured over the ' + A.window.days.toLocaleString() + ' trading days they all share, <b>' + A.window.start + '</b> to <b>' + A.window.end + '</b>' + (trimmed && !years ? ' (the youngest holding sets the start)' : '') + '. Cash rate ' + pct(rf, 2) + '. Point at any chart for its numbers.');
      }).catch(function (e) { status('<span class="ps-warn">The prices could not be read just now (' + esc(e && e.message) + ').</span>'); });
    }
    function hover(svgId, tipId, days, rows) {
      var svg = $(svgId), tip = $(tipId); if (!svg) return;
      var cross = svg.querySelector('.pl-cross');
      svg.addEventListener('mousemove', function (e) {
        var box = svg.getBoundingClientRect(), vb = svg.viewBox.baseVal, x = (e.clientX - box.left) / box.width * vb.width;
        var i = Math.round((x - 58) / (vb.width - 70) * (days.length - 1)); i = Math.max(0, Math.min(days.length - 1, i));
        cross.setAttribute('x1', 58 + i / (days.length - 1) * (vb.width - 70)); cross.setAttribute('x2', cross.getAttribute('x1')); cross.style.display = '';
        tip.innerHTML = '<b>' + days[i] + '</b> · ' + rows.map(function (r) { return '<span style="color:' + r.c + '">' + r.n + '</span> ' + r.f(r.v[i]); }).join(' · ');
      });
      svg.addEventListener('mouseleave', function () { cross.style.display = 'none'; tip.innerHTML = tip.getAttribute('data-hint') || ''; });
    }
    function draw(A, meta) {
      $('pl-tiles').innerHTML = tilesHtml(A);
      $('pl-hold').innerHTML = holdingsHtml(A);
      $('pl-riskbars').innerHTML = riskBarsHtml(A);
      var G = growthData(A), dd = A.days;
      var gs = [{ n: 'Your weights', c: '#F0B429', v: G.g, f: function (v) { return '$' + Math.round(v).toLocaleString(); } }, { n: 'S&P 500', c: '#8a836f', v: G.gb, f: function (v) { return '$' + Math.round(v).toLocaleString(); } }];
      $('pl-growth').innerHTML = lineSvg('pl-growth-svg', dd, gs, { log: true, fmt: function (v) { return '$' + (v >= 1000 ? Math.round(v / 1000) + 'k' : Math.round(v)); } });
      var ds = [{ n: 'Your weights', c: '#e07a6a', v: G.dd, fill: 'rgba(224,122,106,.18)', f: function (v) { return pct(v); } }, { n: 'S&P 500', c: '#8a836f', v: G.ddb, f: function (v) { return pct(v); } }];
      $('pl-dd').innerHTML = lineSvg('pl-dd-svg', dd, ds, { h: 150, zeroTop: true, fmt: function (v) { return pct(v, 0); } });
      hover('pl-growth-svg', 'pl-growth-tip', dd, gs); hover('pl-dd-svg', 'pl-dd-tip', dd, ds);
      $('pl-front').innerHTML = frontierSvg(A);
      $('pl-weights').innerHTML = weightsHtml(A);
      var cm = function () { var y1 = $('pl-c1y').getAttribute('aria-pressed') === 'true'; $('pl-corr').innerHTML = corrHtml(y1 ? A.corr1y : A.corr, A.syms); };
      $('pl-c1y').onclick = function () { this.setAttribute('aria-pressed', this.getAttribute('aria-pressed') === 'true' ? 'false' : 'true'); this.textContent = this.getAttribute('aria-pressed') === 'true' ? 'Showing the last year' : 'Show the last year'; cm(); };
      cm();
      var yh = yearsHtml(A);
      $('pl-yearbars').innerHTML = yearBarsSvg(A); $('pl-years-t').innerHTML = yh.html; $('pl-years-note').textContent = yh.note;
      $('pl-stress').innerHTML = stressHtml(A);
      $('ps-sources').innerHTML = sourcesHtml(A, meta);
      $('pl-use').onclick = function () {
        var k = $('pl-usek').value, w = A.named[k].w;
        $('pl-input').value = A.syms.map(function (s, i) { return s + ' ' + (w[i] * 100).toFixed(1); }).filter(function (x, i) { return w[i] >= 0.0005; }).join(', ');
        run();
      };
    }
    presets();
    var saved = null; try { saved = JSON.parse(store.getItem('jh-portlab') || 'null'); } catch (e) { saved = null; }
    var qs = new win.URLSearchParams(win.location.search);
    $('pl-input').value = qs.get('h') || (saved && saved.text) || PRESETS[0].t;
    if (saved && saved.cap) $('pl-cap').value = String(saved.cap);
    if (saved && saved.years != null) $('pl-years').value = String(saved.years);
    $('pl-run').onclick = run;
    $('pl-input').addEventListener('keydown', function (e) { if (e.key === 'Enter' && (e.ctrlKey || e.metaKey || !e.shiftKey)) { e.preventDefault(); run(); } });
    $('pl-cap').onchange = run; $('pl-years').onchange = run;
    run();
    win.jhPortfolioLab = function () { return last; };
  }

  return {
    cleanBars: cleanBars, align: align, rets: rets, stats: stats, covMatrix: covMatrix, corrMatrix: corrMatrix,
    riskContrib: riskContrib, project: project, solve: solve, riskParity: riskParity, optimise: optimise,
    calendarYears: calendarYears, slumps: slumps, replay: replay, parseHoldings: parseHoldings, trimWindow: trimWindow,
    analyse: analyse, portVol: portVol, PRESETS: PRESETS,
    html: { tiles: tilesHtml, holdings: holdingsHtml, risk: riskBarsHtml, corr: corrHtml, frontier: frontierSvg, weights: weightsHtml, years: yearsHtml, yearBars: yearBarsSvg, stress: stressHtml, line: lineSvg },
    mount: mount
  };
});
