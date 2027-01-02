/* jh-portfolio-core.js 1.0.0 - the portfolio engine's math, one file used twice.

   Khalid, 2026-12-22 04:12 UTC: "build an engine called portfolio: which consists of stocks, etfs, crypto i wanna allocate to my
   portfolio. I want the system to adjust the weighting based on current market conditions and to predict future returns in 1 M, 3M,
   1 year horizon ... run different scenarios ... It should run millions of scenarios on the background to give me the best optimized
   portfolio allocation".

   The daily engine (aws/lambdas/justhodl-portfolio) runs this file on millions of paths; the page (portfolio-engine.html) runs the
   same file on the engine's published market paths, so a portfolio typed on the page is worked out in the browser and never leaves
   it. The two copies are byte-identical (tests/portfolio-core.test.js).

   Model, in short
   - Nine market factors (S&P 500, Nasdaq 100, 7-10 year Treasuries, gold, dollar, oil, high yield, bitcoin, ether) move together in
     steps of 1/48 year. A hidden state (calm, normal, crisis) sets how large the moves are and how closely they move together; inside
     a state the size of moves drifts slowly (volatility clustering) and all factors share fat-tailed shocks.
   - An asset follows the factors through its sensitivities plus its own fat-tailed noise. A coin treasury company follows the coins
     it owns, its other assets, debt, preferred stock, share issuance and a premium that drifts back.
   - Long-run return assumptions are themselves uncertain and are drawn again on every path.
   Pure functions, no input or output, no clock, seeded random numbers. */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHPortfolioCore = api;
})(typeof self === 'object' && self ? self : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var FACTORS = ['SPX', 'NDX', 'UST', 'GOLD', 'USD', 'OIL', 'HY', 'BTC', 'ETH'];
  var GROUP = [0, 0, 1, 1, 1, 0, 0, 2, 2];                       // which slow volatility wave drives a factor: stocks, rates and metals, coins
  var K = FACTORS.length, STEPS = 48, BLOCKS = 12, PER = 4;      // 48 steps a year, 12 months of 4 steps
  var HZ = [1, 3, 12];                                           // 1 month, 3 months, 1 year in months
  var iS = 0, iB = 7, iE = 8;

  // ------------------------------------------------------------------ random numbers
  function hash(str) { var h = 2166136261 >>> 0; str = String(str); for (var i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 16777619); } return h >>> 0; }
  /* xoshiro128** seeded by splitmix; .u() uniform in (0,1), .n() standard normal (ziggurat, Marsaglia and Tsang) */
  var ZK = new Uint32Array(128), ZW = new Float64Array(128), ZF = new Float64Array(128);
  (function () {
    var m1 = 2147483648, dn = 3.442619855899, tn = dn, vn = 9.91256303526217e-3, q = vn / Math.exp(-0.5 * dn * dn);
    ZK[0] = Math.floor(dn / q * m1); ZK[1] = 0; ZW[0] = q / m1; ZW[127] = dn / m1; ZF[0] = 1; ZF[127] = Math.exp(-0.5 * dn * dn);
    for (var i = 126; i >= 1; i--) { dn = Math.sqrt(-2 * Math.log(vn / dn + Math.exp(-0.5 * dn * dn))); ZK[i + 1] = Math.floor(dn / tn * m1); tn = dn; ZF[i] = Math.exp(-0.5 * dn * dn); ZW[i] = dn / m1; }
  })();
  function Rng(seed) {
    var s = seed >>> 0, a = [0, 0, 0, 0];
    for (var i = 0; i < 4; i++) { s = (s + 0x9e3779b9) >>> 0; var z = s; z = Math.imul(z ^ (z >>> 16), 0x85ebca6b); z = Math.imul(z ^ (z >>> 13), 0xc2b2ae35); a[i] = (z ^ (z >>> 16)) >>> 0; }
    this.a = a[0] | 0; this.b = a[1] | 0; this.c = a[2] | 0; this.d = (a[3] | 1) | 0;
  }
  Rng.prototype.i = function () {
    var b = this.b, r = Math.imul(b, 5); r = Math.imul((r << 7) | (r >>> 25), 9);
    var t = b << 9; this.c ^= this.a; this.d ^= b; this.b ^= this.c; this.a ^= this.d; this.c ^= t; this.d = (this.d << 11) | (this.d >>> 21);
    return r | 0;
  };
  Rng.prototype.u = function () { return ((this.i() >>> 0) + 0.5) / 4294967296; };
  Rng.prototype.n = function () {
    for (;;) {
      var hz = this.i(), iz = hz & 127, x = hz * ZW[iz];
      if (Math.abs(hz) < ZK[iz]) return x;
      if (iz === 0) { var y, r = 3.442619855899; do { x = -Math.log(this.u()) / r; y = -Math.log(this.u()); } while (y + y < x * x); return hz > 0 ? r + x : -r - x; }
      if (ZF[iz] + this.u() * (ZF[iz - 1] - ZF[iz]) < Math.exp(-0.5 * x * x)) return x;
    }
  };
  /* sqrt((v-2)/chi2_v): the common fat-tail multiplier with unit variance after mixing, as a 2,048 point quantile table */
  var MIX = {};
  function mixTable(v) {
    if (MIX[v]) return MIX[v];
    var N = 2048, t = new Float64Array(N), r = new Rng(77 + v), M = 131072, xs = new Float64Array(M), i, k;
    for (i = 0; i < M; i++) { var c = 0; for (k = 0; k < v; k++) { var g = r.n(); c += g * g; } xs[i] = Math.sqrt((v - 2) / c); }
    xs.sort();
    var s2 = 0; for (i = 0; i < N; i++) { t[i] = xs[Math.floor((i + 0.5) / N * M)]; s2 += t[i] * t[i]; }
    s2 = Math.sqrt(s2 / N); for (i = 0; i < N; i++) t[i] = Math.min(t[i] / s2, 6);
    return (MIX[v] = t);
  }

  // ------------------------------------------------------------------ small statistics and linear algebra
  function mean(x) { var t = 0, n = 0; for (var i = 0; i < x.length; i++) if (x[i] != null && x[i] === x[i]) { t += x[i]; n++; } return n ? t / n : 0; }
  function sd(x) { var m = mean(x), t = 0, n = 0; for (var i = 0; i < x.length; i++) if (x[i] != null && x[i] === x[i]) { t += (x[i] - m) * (x[i] - m); n++; } return n > 1 ? Math.sqrt(t / (n - 1)) : 0; }
  function clamp(x, a, b) { return x < a ? a : x > b ? b : x; }
  function mat(n, m) { var a = []; for (var i = 0; i < n; i++) a.push(new Float64Array(m == null ? n : m)); return a; }
  function chol(a) {
    var n = a.length, l = mat(n), i, j, k;
    for (i = 0; i < n; i++) for (j = 0; j <= i; j++) {
      var s = a[i][j]; for (k = 0; k < j; k++) s -= l[i][k] * l[j][k];
      if (i === j) { if (s <= 1e-10) return null; l[i][i] = Math.sqrt(s); } else l[i][j] = s / l[j][j];
    }
    return l;
  }
  /* nearest usable correlation matrix: pull towards no correlation until it factors */
  function cholCorr(c) {
    for (var g = 0; g < 1; g += 0.02) {
      var a = c.map(function (r, i) { var o = Float64Array.from(r); for (var j = 0; j < o.length; j++) o[j] = i === j ? 1 : r[j] * (1 - g); return o; });
      var l = chol(a); if (l) { var ok = true; for (var i = 0; i < l.length; i++) if (l[i][i] < 0.05) ok = false; if (ok) return { l: l, c: a, pull: g }; }
    }
    return null;
  }
  function solve(a, b) {        // Gauss-Jordan with pivoting, a is n x n
    var n = b.length, m = a.map(function (r, i) { return Array.from(r).concat([b[i]]); });
    for (var c = 0; c < n; c++) {
      var p = c; for (var r = c + 1; r < n; r++) if (Math.abs(m[r][c]) > Math.abs(m[p][c])) p = r;
      if (Math.abs(m[p][c]) < 1e-14) return null; var t = m[c]; m[c] = m[p]; m[p] = t;
      for (r = 0; r < n; r++) if (r !== c) { var f = m[r][c] / m[c][c]; if (f) for (var k = c; k <= n; k++) m[r][k] -= f * m[c][k]; }
    }
    return m.map(function (r, i) { return r[n] / r[i]; });
  }
  function eigSym(a) {          // Jacobi; returns values (largest first) and vectors as columns
    var n = a.length, m = a.map(function (r) { return Float64Array.from(r); }), v = mat(n), i, j, k;
    for (i = 0; i < n; i++) v[i][i] = 1;
    for (var sweep = 0; sweep < 60; sweep++) {
      var off = 0; for (i = 0; i < n; i++) for (j = i + 1; j < n; j++) off += m[i][j] * m[i][j];
      if (off < 1e-18) break;
      for (i = 0; i < n; i++) for (j = i + 1; j < n; j++) {
        if (Math.abs(m[i][j]) < 1e-15) continue;
        var th = (m[j][j] - m[i][i]) / (2 * m[i][j]), t = (th >= 0 ? 1 : -1) / (Math.abs(th) + Math.sqrt(th * th + 1)), c = 1 / Math.sqrt(t * t + 1), s = t * c;
        for (k = 0; k < n; k++) { var x = m[k][i], y = m[k][j]; m[k][i] = c * x - s * y; m[k][j] = s * x + c * y; }
        for (k = 0; k < n; k++) { x = m[i][k]; y = m[j][k]; m[i][k] = c * x - s * y; m[j][k] = s * x + c * y; }
        for (k = 0; k < n; k++) { x = v[k][i]; y = v[k][j]; v[k][i] = c * x - s * y; v[k][j] = s * x + c * y; }
      }
    }
    var ix = []; for (i = 0; i < n; i++) ix.push(i); ix.sort(function (p, q) { return m[q][q] - m[p][p]; });
    return { val: ix.map(function (q) { return m[q][q]; }), vec: v.map(function (r) { return ix.map(function (q) { return r[q]; }); }) };
  }
  function sortedCopy(x) { var a = Float64Array.from(x); a.sort(); return a; }
  function q(s, p) { var n = s.length; if (!n) return null; var h = (n - 1) * p, lo = Math.floor(h), hi = Math.min(n - 1, lo + 1); return s[lo] + (s[hi] - s[lo]) * (h - lo); }
  function tailMean(s, p) { var m = Math.max(1, Math.round(s.length * p)), t = 0; for (var i = 0; i < m; i++) t += s[i]; return t / m; }

  // ------------------------------------------------------------------ calendar helpers
  /* log growth between week ends (last trading day of each ISO week). dates: 'YYYY-MM-DD'[]; returns {d: week end dates, ix: positions} */
  function weekEnds(dates) {
    var out = [], ix = [], prev = null;
    for (var i = 0; i < dates.length; i++) {
      var w = Math.floor((Date.parse(dates[i] + 'T00:00:00Z') / 864e5 + 3) / 7);     // Monday-based week number
      if (prev !== null && w !== prev) { out.push(dates[i - 1]); ix.push(i - 1); }
      prev = w;
    }
    return { d: out, ix: ix };
  }
  /* daily simple returns (null where unknown) -> log returns between consecutive week ends; a week with any missing day is null */
  function weekly(daily, ix) {
    var out = new Array(Math.max(0, ix.length - 1));
    for (var k = 1; k < ix.length; k++) {
      var s = 0, ok = true;
      for (var i = ix[k - 1] + 1; i <= ix[k]; i++) { var r = daily[i]; if (r == null || r !== r || r <= -1) { ok = false; break; } s += Math.log1p(r); }
      out[k - 1] = ok ? s : null;
    }
    return out;
  }

  // ------------------------------------------------------------------ hidden states of the stock market (Baum-Welch, three states)
  function hmm(x, iters) {
    var n = x.length, S = 3, m = mean(x), s0 = sd(x);
    var mu = [m + 0.1 * s0, m, m - 0.4 * s0], sg = [0.6 * s0, 1.0 * s0, 2.2 * s0], pi = [0.5, 0.4, 0.1];
    var P = [[0.96, 0.035, 0.005], [0.04, 0.93, 0.03], [0.01, 0.11, 0.88]];
    var al = mat(n, S), be = mat(n, S), g = mat(n, S), c = new Float64Array(n), b = mat(n, S), t, i, j;
    for (var it = 0; it < (iters || 60); it++) {
      for (t = 0; t < n; t++) for (i = 0; i < S; i++) { var z = (x[t] - mu[i]) / sg[i]; b[t][i] = Math.exp(-0.5 * z * z) / sg[i] + 1e-12; }
      for (t = 0; t < n; t++) { c[t] = 0; for (j = 0; j < S; j++) { var a = 0; if (t) for (i = 0; i < S; i++) a += al[t - 1][i] * P[i][j]; else a = pi[j]; al[t][j] = a * b[t][j]; c[t] += al[t][j]; } for (j = 0; j < S; j++) al[t][j] /= c[t]; }
      for (i = 0; i < S; i++) be[n - 1][i] = 1;
      for (t = n - 2; t >= 0; t--) for (i = 0; i < S; i++) { a = 0; for (j = 0; j < S; j++) a += P[i][j] * b[t + 1][j] * be[t + 1][j]; be[t][i] = a / c[t + 1]; }
      var N = [[1, 0.2, 0.02], [0.2, 1, 0.2], [0.02, 0.2, 1]].map(function (r) { return r.map(function (v) { return v * 2; }); }), gs = [0, 0, 0], gx = [0, 0, 0], gxx = [0, 0, 0];
      for (t = 0; t < n; t++) { for (i = 0; i < S; i++) { g[t][i] = al[t][i] * be[t][i]; gs[i] += g[t][i]; gx[i] += g[t][i] * x[t]; } if (t < n - 1) for (i = 0; i < S; i++) for (j = 0; j < S; j++) N[i][j] += al[t][i] * P[i][j] * b[t + 1][j] * be[t + 1][j] / c[t + 1]; }
      for (i = 0; i < S; i++) mu[i] = gx[i] / gs[i];
      for (t = 0; t < n; t++) for (i = 0; i < S; i++) gxx[i] += g[t][i] * (x[t] - mu[i]) * (x[t] - mu[i]);
      for (i = 0; i < S; i++) { sg[i] = Math.sqrt(gxx[i] / gs[i] + 1e-10); pi[i] = Math.max(g[0][i], 1e-3); var rs = N[i][0] + N[i][1] + N[i][2]; for (j = 0; j < S; j++) P[i][j] = N[i][j] / rs; }
    }
    var ord = [0, 1, 2].sort(function (p, r) { return sg[p] - sg[r]; }), st = [1 / 3, 1 / 3, 1 / 3];
    var P2 = ord.map(function (p) { return ord.map(function (r) { return P[p][r]; }); });
    for (it = 0; it < 4000; it++) { var ns = [0, 0, 0]; for (i = 0; i < S; i++) for (j = 0; j < S; j++) ns[j] += st[i] * P2[i][j]; st = ns; }
    return { mu: ord.map(function (p) { return mu[p]; }), sg: ord.map(function (p) { return sg[p]; }), P: P2, stat: st, now: ord.map(function (p) { return al[n - 1][p]; }),
      gamma: g.map(function (r) { return ord.map(function (p) { return r[p]; }); }), filt: al.map(function (r) { return ord.map(function (p) { return r[p]; }); }) };
  }

  // ------------------------------------------------------------------ calibration
  /* fw: K arrays of weekly log returns on the same weeks (null before a factor exists); prem: yearly arithmetic returns over cash
     {m[K], s[K]}; opts: {cash, nowVol[K] yearly volatility read from recent days, df, muShrink} -> everything simulate() needs */
  function calibrate(fw, prem, opts) {
    opts = opts || {};
    var n = fw[0].length, h = hmm(fw[0], opts.iters || 60), S = 3, W = 52, i, j, s, t;
    var vol = [], ks = mat(S, K), lt = [], wk = [];
    for (i = 0; i < K; i++) {
      var x = [], from = 0; for (t = 0; t < n; t++) if (fw[i][t] != null) { from = t; break; }
      for (t = from; t < n; t++) x.push(fw[i][t]);
      wk.push(x.length);
      // coins: volatility of the last eight years, the early years were a different market
      var tail = i >= iB ? x.slice(-Math.min(x.length, 8 * W)) : x;
      vol.push(sd(tail)); lt.push(sd(tail) * Math.sqrt(W));
      var m0 = mean(x), num = [0, 0, 0], den = [0, 0, 0], tot = 0, cnt = 0;
      for (t = from; t < n; t++) if (fw[i][t] != null) { var d = (fw[i][t] - m0) * (fw[i][t] - m0); tot += d; cnt++; for (s = 0; s < S; s++) { num[s] += h.gamma[t][s] * d; den[s] += h.gamma[t][s]; } }
      var v = tot / cnt, avg = 0;
      for (s = 0; s < S; s++) { var w = den[s] / (den[s] + 20); ks[s][i] = Math.sqrt(w * (den[s] ? num[s] / den[s] / v : 1) + (1 - w) * (s === 2 ? 2.5 : 1)); avg += h.stat[s] * ks[s][i] * ks[s][i]; }
      for (s = 0; s < S; s++) ks[s][i] /= Math.sqrt(avg);          // so the long-run volatility comes out as measured
    }
    // correlations: all weeks together, then by state with the state's own weeks counting for as much as there are of them
    function corr(weight, i, j, base) {
      var sw = 0, a = 0, b = 0, c = 0, d = 0, e = 0, t0 = (i >= iB || j >= iB) ? Math.max(0, n - 8 * W) : 0;
      for (var t = t0; t < n; t++) { var x = fw[i][t], y = fw[j][t]; if (x == null || y == null) continue; var w = weight ? weight[t] : 1; sw += w; a += w * x; b += w * y; }
      if (sw < 1e-9) return base == null ? 0 : base;
      a /= sw; b /= sw;
      for (t = t0; t < n; t++) { x = fw[i][t]; y = fw[j][t]; if (x == null || y == null) continue; w = weight ? weight[t] : 1; c += w * (x - a) * (y - b); d += w * (x - a) * (x - a); e += w * (y - b) * (y - b); }
      var r = c / Math.sqrt(d * e + 1e-30); if (base == null) return r;
      var k = sw / (sw + 40); return k * r + (1 - k) * base;
    }
    var R0 = mat(K); for (i = 0; i < K; i++) for (j = 0; j < K; j++) R0[i][j] = i === j ? 1 : corr(null, i, j, null);
    var R = [], L = [];
    for (s = 0; s < S; s++) {
      var g = h.gamma.map(function (r) { return r[s]; }), C = mat(K);
      for (i = 0; i < K; i++) for (j = 0; j <= i; j++) {
        var r = i === j ? 1 : corr(g, i, j, R0[i][j]);
        // risk assets never count as less tied together in a crisis than they are on average
        if (s === 2 && i !== j && [0, 1, 5, 6, 7, 8].indexOf(i) >= 0 && [0, 1, 5, 6, 7, 8].indexOf(j) >= 0) r = Math.max(r, R0[i][j] + (i >= iB && j >= iB ? 0 : 0.1));
        C[i][j] = C[j][i] = clamp(r, -0.97, 0.97);
      }
      var ch = cholCorr(C); R.push(ch.c.map(function (x) { return Array.from(x); })); L.push(ch.l.map(function (x) { return Array.from(x); }));
    }
    // slow volatility waves inside a state: spread of the 13-week volatility around what the state explains, less its own sampling noise
    var waves = [0, 1, 2].map(function (gr) {
      var rep = gr === 0 ? 0 : gr === 1 ? 2 : iB, xs = [], buf = [];
      for (var t = Math.max(0, n - 20 * W); t < n; t++) { var x = fw[rep][t]; if (x == null) continue; var k = 0; for (var s = 0; s < 3; s++) k += h.gamma[t][s] * ks[s][rep] * ks[s][rep]; buf.push(x * x / (vol[rep] * vol[rep] * k)); }
      for (t = 13; t <= buf.length; t += 13) { var a = 0; for (var j = t - 13; j < t; j++) a += buf[j]; xs.push(0.5 * Math.log(a / 13 + 1e-6)); }
      var noise = 0.5 * Math.sqrt(2 / 13) * 1.25;                 // of half a log chi-square mean of 13, a little more for fat tails
      return clamp(Math.sqrt(Math.max(0, sd(xs) * sd(xs) - noise * noise)), 0.08, gr === 2 ? 0.3 : 0.45);
    });
    var phi = Math.pow(0.5, 1 / 13), out = {
      v: VERSION, factors: FACTORS, cash: opts.cash || 0, df: opts.df || 5, vol: lt, volW: vol, weeks: wk, ks: ks.map(function (r) { return Array.from(r); }), R: R, L: L, R0: R0.map(function (r) { return Array.from(r); }),
      P: h.P, stat: h.stat, now: opts.now || h.now, sSd: h.sg.map(function (x) { return x * Math.sqrt(W); }), waves: waves, phi: phi, prem: { m: Array.from(prem.m), s: Array.from(prem.s) }, tilt: opts.tilt || null };
    // state drift, S&P 500 weekly, halved because a state's average return was far less steady than its volatility
    var mS = 0; for (s = 0; s < S; s++) mS += h.stat[s] * h.mu[s];
    var dv = h.mu.map(function (m) { return (opts.muShrink == null ? 0.5 : opts.muShrink) * (m - mS); });
    out.drift = [0, 1, 2].map(function (s) { return FACTORS.map(function (_, i) { return dv[s] * (i === 0 ? 1 : R0[i][0] * vol[i] / vol[0]); }); });
    // where each volatility wave stands today
    out.h0 = [0, 1, 2].map(function (gr) {
      var rep = gr === 0 ? 0 : gr === 1 ? 2 : iB, k = 0; for (var s = 0; s < 3; s++) k += out.now[s] * ks[s][rep] * ks[s][rep];
      return opts.nowVol && opts.nowVol[rep] ? clamp(0.8 * Math.log(opts.nowVol[rep] / (lt[rep] * Math.sqrt(k))), -2 * waves[gr], 2 * waves[gr]) : 0;
    });
    return out;
  }

  // ------------------------------------------------------------------ market paths
  /* n paths of K factors, cumulative-free monthly log returns: out[path * BLOCKS * K + block * K + factor]; size[path*BLOCKS+block] is the
     month's average volatility multiple for single assets' own noise. cond (optional): {state: s} keeps the path in one state. */
  function simulate(cal, n, seed, cond) {
    var out = new Float32Array(n * BLOCKS * K), size = new Float32Array(n * BLOCKS), rng = new Rng(seed), mix = mixTable(cal.df), i, j, s;
    var dt = 52 / STEPS, sq = Math.sqrt(dt), P = cal.P.map(function (r, i) { return r.map(function (p, j) { return (i === j ? 1 : 0) + dt * (p - (i === j ? 1 : 0)); }); });
    var phi = Math.pow(cal.phi, dt), inn = Math.sqrt(1 - phi * phi), wv = cal.waves;
    var Lf = cal.L.map(function (l) { var f = new Float64Array(K * K); for (var i = 0; i < K; i++) for (var j = 0; j <= i; j++) f[i * K + j] = l[i][j]; return f; });
    var sg = cal.ks.map(function (r) { return Float64Array.from(r.map(function (k, i) { return k * cal.volW[i] * sq; })); });
    var dr = cal.drift.map(function (r) { return Float64Array.from(r.map(function (x) { return x * dt; })); });
    var LP = cholCorr(cal.R0).l, z = new Float64Array(K), pr = new Float64Array(K), e2 = wv.map(function (w) { return w * w; });
    var cs = cal.vol.map(function (v) { return v * v / 2 / STEPS; }), c1 = cal.now[0], c2 = c1 + cal.now[1];
    var tl = cal.tilt ? Float64Array.from(cal.tilt) : null, h = [0, 0, 0], ex = [0, 0, 0], kk = cal.ks.map(function (r) { return (r[0] + 1) / 2; });
    for (var p = 0; p < n; p++) {
      for (i = 0; i < K; i++) z[i] = rng.n();
      for (i = 0; i < K; i++) { var a = 0; for (j = 0; j <= i; j++) a += LP[i][j] * z[j]; pr[i] = (cal.prem.m[i] + a * cal.prem.s[i]) / STEPS; }
      var u = rng.u(); s = cond ? cond.state : u < c1 ? 0 : u < c2 ? 1 : 2;
      h[0] = cal.h0[0] * phi; h[1] = cal.h0[1] * phi; h[2] = cal.h0[2] * phi;
      var o = p * BLOCKS * K, st = 0;
      for (var b = 0; b < BLOCKS; b++, o += K) {
        var sz = 0;
        for (var w = 0; w < PER; w++, st++) {
          if (!cond) { u = rng.u(); var r = P[s]; s = u < r[0] ? 0 : u < r[0] + r[1] ? 1 : 2; }
          var m = mix[(rng.i() >>> 21)], L = Lf[s], S = sg[s], D = dr[s];
          for (i = 0; i < 3; i++) ex[i] = Math.exp(h[i] - e2[i]) * m;           // mean of exp(2h) is one, so the long-run variance is kept
          for (i = 0; i < K; i++) z[i] = rng.n();
          for (i = 0; i < K; i++) {
            a = 0; var q = i * K; for (j = 0; j <= i; j++) a += L[q + j] * z[j];
            var mv = S[i] * ex[GROUP[i]] * a; out[o + i] += D[i] + pr[i] - cs[i] + (mv > 0.7 ? 0.7 : mv < -0.9 ? -0.9 : mv) + (tl ? tl[i] * TW[st] : 0);
          }
          sz += Math.exp(2 * (h[0] - e2[0])) * kk[s] * kk[s];
          for (i = 0; i < 3; i++) h[i] = phi * h[i] + inn * wv[i] * rng.n();
        }
        size[p * BLOCKS + b] = Math.sqrt(sz / PER);
      }
    }
    return { n: n, f: out, size: size };
  }
  /* a tilt is a yearly drift that fades with a half-life of six months */
  var TW = new Float64Array(STEPS); for (var _t = 0; _t < STEPS; _t++) TW[_t] = Math.pow(0.5, (_t + 0.5) / 24) / STEPS;

  // ------------------------------------------------------------------ assets
  /* sensitivities of an asset's weekly log moves to the nine factors: ridge regression, recent weeks count more, pulled to `prior`.
     Returns {b[K], own (yearly volatility left over), r2, weeks, vol, a (yearly average left over), sr} */
  var WIDE = [1, 1, 1, 1, 0.7, 0.7, 0.5, 1, 1];                    // junk bonds and the dollar overlap with the rest: held closer to the starting point
  function fit(y, fw, opts) {
    opts = opts || {};
    var n = y.length, from = Math.max(0, n - (opts.weeks || 156)), hl = opts.half || 104, prior = opts.prior || FACTORS.map(function () { return 0; }), i, j, t, X = [], Y = [], w = [];
    for (t = from; t < n; t++) { if (y[t] == null) continue; var row = [], ok = true; for (i = 0; i < K; i++) { var x = fw[i][t]; if (x == null) { ok = false; break; } row.push(x); } if (!ok) continue; X.push(row); Y.push(y[t]); w.push(Math.pow(0.5, (n - 1 - t) / hl)); }
    var m = X.length; if (m < (opts.min || 20)) return null;
    var sw = 0, my = 0, mx = new Float64Array(K); for (t = 0; t < m; t++) { sw += w[t]; my += w[t] * Y[t]; for (i = 0; i < K; i++) mx[i] += w[t] * X[t][i]; }
    my /= sw; for (i = 0; i < K; i++) mx[i] /= sw;
    var A = mat(K), v = new Array(K).fill(0), vy = 0, vx = new Float64Array(K);
    for (t = 0; t < m; t++) { var e = Y[t] - my; vy += w[t] * e * e; for (i = 0; i < K; i++) { var xi = X[t][i] - mx[i]; vx[i] += w[t] * xi * xi; for (j = 0; j < K; j++) A[i][j] += w[t] * xi * (X[t][j] - mx[j]); } }
    var resid0 = vy * 0.6;                                          // ridge size: prior spread of a sensitivity is one asset-volatility per factor-volatility, halved
    var sig2 = resid0 / sw;
    for (i = 0; i < K; i++) { var tau2 = Math.pow((opts.spread || 0.35) * WIDE[i] * Math.sqrt(vy / (vx[i] + 1e-12)), 2); var lam = sig2 / (tau2 + 1e-12); A[i][i] += lam; v[i] = lam * prior[i]; }
    for (t = 0; t < m; t++) for (i = 0; i < K; i++) v[i] += w[t] * (X[t][i] - mx[i]) * (Y[t] - my);
    var b = solve(A, v); if (!b) return null;
    var rss = 0; for (t = 0; t < m; t++) { var f = my; for (i = 0; i < K; i++) f += b[i] * (X[t][i] - mx[i]); rss += w[t] * (Y[t] - f) * (Y[t] - f); }
    return { b: b, own: Math.sqrt(rss / sw * 52), r2: 1 - rss / vy, weeks: m, vol: Math.sqrt(vy / sw * 52) };
  }
  /* an asset ready for asset(): sensitivities from its weekly record, noise left over, and what it earned beyond its sensitivities pulled
     hard towards zero (a single asset's own yearly reward per unit of its own risk is assumed to sit within 0.15 of zero, 0.3 for funds
     whose job is to lose a little, such as crash insurance). */
  var PRIOR = { stock: [1, 0, 0, 0, 0, 0, 0, 0, 0], fund: [0, 0, 0, 0, 0, 0, 0, 0, 0], coin: [0, 0, 0, 0, 0, 0, 0, 1, 0] };
  function describe(s, y, fw, cal, o) {
    o = o || {}; var wk = o.weeks || (o.cls === 'fund' ? 520 : 208), f = fit(y, fw, { weeks: wk, half: o.half || (o.cls === 'fund' ? 208 : 104), prior: PRIOR[o.cls || 'stock'], min: o.min || 26 }); if (!f) return null;
    function cw(t) { return o.cashW && o.cashW[t] != null ? o.cashW[t] : cal.cash / 52; }
    // what is left week by week, over the whole record the asset has beside the factors, newest weeks for today's noise
    var n = y.length, e = [], i, t; for (t = Math.max(0, n - Math.max(wk, 520)); t < n; t++) { if (y[t] == null || t < n - wk && o.since) continue; var x = y[t], ok = true; for (i = 0; i < K; i++) { if (fw[i][t] == null) { ok = false; break; } x -= f.b[i] * (fw[i][t] - cw(t)); } if (ok) e.push(x - cw(t)); }
    var ew = 0, sw = 0, m = e.length, me = mean(e); for (t = 0; t < m; t++) { var w = Math.pow(0.5, (m - 1 - t) / 13); ew += w * (e[t] - me) * (e[t] - me); sw += w; }
    var va = 0; for (i = 0; i < K; i++) { va -= f.b[i] * cal.vol[i] * cal.vol[i] / 2; for (var j = 0; j < K; j++) va += 0.5 * f.b[i] * f.b[j] * cal.R0[i][j] * cal.vol[i] * cal.vol[j]; }
    var yrs = m / 52, sr = o.srSd || 0.15, own = Math.max(f.own, 0.002), raw = me * 52 + va + own * own / 2, k = sr * sr / (sr * sr + 1 / yrs);
    return { s: s, kind: 'factor', b: f.b.map(function (v) { return Math.abs(v) < 0.005 ? 0 : v; }), own: own, a: k * raw, aS: sr * own * Math.sqrt(1 - k), nowOwn: clamp(Math.sqrt(ew / sw * 52) / own, 0.6, 1.8), weeks: f.weeks, r2: f.r2, vol: f.vol, rawA: raw };
  }

  function lin(b, x) { var t = 0; for (var i = 0; i < K; i++) t += b[i] * x[i]; return t; }

  /* one asset on the market paths: gross growth at the end of each month, out[path * BLOCKS + block].
     p.kind 'factor' (default): b, own, a (yearly arithmetic return over cash that the factors do not explain), aS (its uncertainty), fee
     p.kind 'cash': grows at the bill rate; p.kind 'treasury': see company() */
  function asset(cal, sim, p, seed, only) {
    var n = sim.n, out = new Float32Array(n * BLOCKS), rng = new Rng(hash('own:' + p.s) ^ (seed | 0)), i, k, o, b;
    if (p.kind === 'cash') { var g = cal.cash - (p.fee || 0); for (k = 0; k < n; k++) for (b = 0; b < BLOCKS; b++) out[k * BLOCKS + b] = Math.exp(g * (b + 1) / 12); return out; }
    if (p.kind === 'treasury') return company(cal, sim, p, rng, out);
    var B = p.b, mix = mixTable(5), ownM = (p.own || 0) / Math.sqrt(12), f = sim.f, va = 0;
    // arithmetic return wanted = sum b x factor premium + a; the log drift removes half the variance and adds back what the factors' own logs removed
    for (i = 0; i < K; i++) for (k = 0; k < K; k++) va += B[i] * B[k] * cal.R0[i][k] * cal.vol[i] * cal.vol[k];
    var c = cal.cash - (p.fee || 0) + (p.a || 0) - 0.5 * (va + (p.own || 0) * (p.own || 0)); for (i = 0; i < K; i++) c += B[i] * cal.vol[i] * cal.vol[i] / 2;
    c /= 12; var ns = (p.nowOwn || 1), aS = (p.aS || 0) / 12, nz = []; for (i = 0; i < K; i++) if (B[i]) nz.push(i);
    for (k = 0; k < n; k++) {
      var cum = 0, da = aS ? aS * rng.n() : 0; o = k * BLOCKS * K;
      for (b = 0; b < BLOCKS; b++, o += K) {
        var x = c + da; for (i = 0; i < nz.length; i++) x += B[nz[i]] * f[o + nz[i]];
        if (ownM) { var sc = sim.size[k * BLOCKS + b]; if (sc > 2.5) sc = 2.5; var nw = 1 + (ns - 1) * Math.pow(0.5, b / 3); x += ownM * nw * sc * mix[rng.i() >>> 21] * rng.n(); }
        cum += x; out[k * BLOCKS + b] = Math.exp(cum > 4 ? 4 : cum < -8 ? -8 : cum);
      }
    }
    return out;
  }
  /* a company whose main asset is coins. Per share of price 1 today: coins c[BTC, ETH], other = [{w, b, own}] stakes, cash and claims.
     premium today m0 (price over net assets), drifting to mT with half-life hm months; own = yearly noise of the premium; perm = the part
     of it that never fades; issue = shares sold a year as a share of the count (sold at the price of the day); drag = yearly cost of
     preferred dividends, interest and overhead less staking income, per unit of net assets today. */
  function company(cal, sim, p, rng, out) {
    var n = sim.n, f = sim.f, mix = mixTable(5), lmT = Math.log(p.mT || 1), ph = Math.pow(0.5, 1 / (p.hm || 9)), ownM = p.own / Math.sqrt(12), sTr = Math.sqrt(1 - (p.perm || 0)), sPe = Math.sqrt(p.perm || 0);
    var nav0 = p.nav, cB = p.coins[0], cE = p.coins[1], net = p.cash - p.claims, i;
    var oth = p.other || [], va = oth.map(function (x) { var a = 0; for (var i = 0; i < K; i++) for (var j = 0; j < K; j++) a += x.b[i] * x.b[j] * cal.R0[i][j] * cal.vol[i] * cal.vol[j]; var c = cal.cash - 0.5 * (a + x.own * x.own); for (i = 0; i < K; i++) c += x.b[i] * cal.vol[i] * cal.vol[i] / 2; return c / 12; });
    var cc = cal.cash / 12, soft = 0.12 * (cB + cE + oth.reduce(function (a, x) { return a + x.w; }, 0));
    function pos(v) { return 0.5 * (v + Math.sqrt(v * v + soft * soft)); }                 // shares keep a small option value when claims pass the assets
    var base = pos(nav0), prem0 = Math.log(p.m0 * nav0 / base);
    for (var k = 0; k < n; k++) {
      var lb = 0, le = 0, lo = oth.map(function () { return 0; }), tr = prem0 - lmT, s2 = 0, pe = 0, per = 1, o = k * BLOCKS * K;
      for (var b = 0; b < BLOCKS; b++, o += K) {
        var bB = f[o + iB] + cc, bE = f[o + iE] + cc; lb += bB; le += bE;
        var sc = sim.size[k * BLOCKS + b]; if (sc > 2.5) sc = 2.5;
        for (i = 0; i < oth.length; i++) { var x = va[i], B = oth[i].b; for (var j = 0; j < K; j++) if (B[j]) x += B[j] * f[o + j]; lo[i] += x + oth[i].own / Math.sqrt(12) * sc * mix[rng.i() >>> 21] * rng.n(); }
        var e = ownM * sc * mix[rng.i() >>> 21];
        tr = ph * tr + e * sTr * rng.n() + (p.bm || 0) * (cB >= cE ? bB : bE) * 1; pe += sPe ? e * sPe * rng.n() - 0.5 * ownM * ownM * sPe * sPe : 0;
        var v = cB * Math.exp(lb) + cE * Math.exp(le) + net - p.drag * nav0 * (b + 1) / 12; for (i = 0; i < oth.length; i++) v += oth[i].w * Math.exp(lo[i]);
        s2 = ph * ph * s2 + e * e * sTr * sTr; var m = Math.exp(clamp(tr + lmT + pe - 0.5 * s2, -2.3, 1.6));   // swings of the premium are noise, not a source of return
        per *= 1 + (p.issue || 0) / 12 * (clamp(m, 0.3, 3) - 1);                            // selling shares above net assets adds to each share, below it takes away
        var g = m * pos(v) * per; out[k * BLOCKS + b] = g < 1e-4 ? 1e-4 : g > 60 ? 60 : g;
      }
    }
    return out;
  }
  function growthAt(paths, months) { var n = paths.length / BLOCKS, o = new Float64Array(n), b = months - 1; for (var k = 0; k < n; k++) o[k] = paths[k * BLOCKS + b]; return o; }

  // ------------------------------------------------------------------ reading a distribution of growth factors
  function read(g, cash) {
    var s = sortedCopy(g), n = s.length, up = 0, dn = 0, loss = 0, half = 0, m = 0, l30 = 0; cash = cash == null ? 1 : cash;
    for (var i = 0; i < n; i++) { var r = s[i] - 1; m += r; if (r < 0) { loss++; dn -= r; } else up += r; if (r <= -0.5) half++; if (r <= -0.3) l30++; }
    return { mid: q(s, 0.5) - 1, avg: m / n, bad: q(s, 0.1) - 1, good: q(s, 0.9) - 1, p5: q(s, 0.05) - 1, p25: q(s, 0.25) - 1, p75: q(s, 0.75) - 1, p95: q(s, 0.95) - 1, p1: q(s, 0.01) - 1, es: tailMean(s, 0.05) - 1,
      loss: loss / n, l30: l30 / n, half: half / n, up: up / n, dn: dn / n, ratio: dn / n > 1e-4 ? up / dn : null, rr: tailMean(s, 0.05) < 0.995 ? (m / n - (cash - 1)) / (1 - tailMean(s, 0.05)) : null };
  }

  /* a distribution kept as counts, for runs too large to hold: 6,000 log-spaced bins between 0.0001 and 60 times the start */
  var HN = 6000, HA = Math.log(1e-4), HB = Math.log(61), HS = HN / (HB - HA);
  function Hist() { this.c = new Float64Array(HN); this.n = 0; this.up = 0; this.dn = 0; }
  Hist.prototype.add = function (g) { for (var i = 0; i < g.length; i++) { var x = g[i], b = Math.floor((Math.log(x < 1e-4 ? 1e-4 : x) - HA) * HS); this.c[b < 0 ? 0 : b >= HN ? HN - 1 : b]++; if (x < 1) this.dn += 1 - x; else this.up += x - 1; } this.n += g.length; };
  Hist.prototype.at = function (p) { var w = p * this.n, a = 0; for (var i = 0; i < HN; i++) { if (a + this.c[i] >= w && this.c[i]) return Math.exp(HA + (i + (w - a) / this.c[i]) / HS); a += this.c[i]; } return 60; };
  Hist.prototype.below = function (v) { var t = (Math.log(v) - HA) * HS, a = 0; for (var i = 0; i < HN && i < Math.floor(t); i++) a += this.c[i]; return (a + (t - Math.floor(t)) * (this.c[Math.floor(t)] || 0)) / this.n; };
  Hist.prototype.read = function (cash) {
    var w = 0.05 * this.n, a = 0, s = 0; for (var i = 0; i < HN && a < w; i++) { var k = Math.min(this.c[i], w - a); s += k * Math.exp(HA + (i + 0.5) / HS); a += k; }
    var es = s / w - 1, av = (this.up - this.dn) / this.n, me = this; function z(p) { return me.at(p) - 1; } cash = cash == null ? 1 : cash;
    return { mid: z(0.5), avg: av, bad: z(0.1), good: z(0.9), p5: z(0.05), p25: z(0.25), p75: z(0.75), p95: z(0.95), p1: z(0.01), es: es, loss: this.below(1), l30: this.below(0.7), half: this.below(0.5), up: this.up / this.n, dn: this.dn / this.n, ratio: this.dn / this.n > 1e-4 ? this.up / this.dn : null, rr: es < -0.005 ? (av - (cash - 1)) / -es : null };
  };

  // ------------------------------------------------------------------ portfolios on paths
  /* A: list of asset path arrays; w: weights (bought today and left alone) -> portfolio growth path */
  function blend(A, w) {
    var N = A[0].length, o = new Float64Array(N);
    for (var i = 0; i < A.length; i++) { var x = w[i], a = A[i]; if (!x) continue; for (var k = 0; k < N; k++) o[k] += x * a[k]; }
    return o;
  }
  function maxDrop(paths) {
    var n = paths.length / BLOCKS, o = new Float64Array(n);
    for (var k = 0; k < n; k++) { var pk = 1, d = 0; for (var b = 0; b < BLOCKS; b++) { var v = paths[k * BLOCKS + b]; if (v > pk) pk = v; else if (1 - v / pk > d) d = 1 - v / pk; } o[k] = 1 + (-d); }
    return o;
  }
  /* each holding's share of the loss in the worst p of outcomes at `months`; shares add to one */
  function tailShares(A, w, months, p) {
    var g = growthAt(blend(A, w), months), n = g.length, ix = Array.from({ length: n }, function (_, i) { return i; }).sort(function (a, b) { return g[a] - g[b]; }), m = Math.max(1, Math.round(n * p)), t = 0;
    var c = A.map(function (a, i) { if (!w[i]) return 0; var s = 0; for (var k = 0; k < m; k++) s += a[ix[k] * BLOCKS + months - 1] - 1; return s / m * w[i]; });
    c.forEach(function (x) { t += x; }); return { c: c, total: t, share: c.map(function (x) { return t < 0 ? x / t : 0; }) };
  }
  /* covariance of asset growth at a horizon, and the number of independent bets: exp(entropy) of the principal parts of the variance (Meucci) */
  function covOf(A, months) {
    var n = A[0].length / BLOCKS, m = A.length, b = months - 1, mu = [], C = mat(m), i, j, k;
    for (i = 0; i < m; i++) { var s = 0; for (k = 0; k < n; k++) s += A[i][k * BLOCKS + b]; mu.push(s / n); }
    for (i = 0; i < m; i++) for (j = i; j < m; j++) { s = 0; var a = A[i], c = A[j], mi = mu[i], mj = mu[j]; for (k = 0; k < n; k++) s += (a[k * BLOCKS + b] - mi) * (c[k * BLOCKS + b] - mj); C[i][j] = C[j][i] = s / (n - 1); }
    return { mu: mu, C: C };
  }
  function quad(C, w) { var t = 0; for (var i = 0; i < w.length; i++) if (w[i]) for (var j = 0; j < w.length; j++) if (w[j]) t += w[i] * w[j] * C[i][j]; return t; }
  function bets(C, w) {
    var ix = []; for (var i = 0; i < w.length; i++) if (w[i] > 1e-6 && C[i][i] > 1e-10) ix.push(i);
    if (!ix.length) return 0;
    var S = ix.map(function (a) { return ix.map(function (b) { return C[a][b]; }); }), e = eigSym(S), tot = 0, ps = [];
    for (var k = 0; k < ix.length; k++) { var x = 0; for (i = 0; i < ix.length; i++) x += e.vec[i][k] * w[ix[i]]; var v = x * x * Math.max(0, e.val[k]); ps.push(v); tot += v; }
    var h = 0; ps.forEach(function (p) { p /= tot; if (p > 1e-12) h -= p * Math.log(p); }); return Math.exp(h);
  }
  /* equal-weight version of the same count: how many separate things a list of assets really is, whatever the weights */
  function betsOfList(R) { var e = eigSym(R), t = 0, h = 0; e.val.forEach(function (v) { t += Math.max(0, v); }); e.val.forEach(function (v) { var p = Math.max(0, v) / t; if (p > 1e-12) h -= p * Math.log(p); }); return Math.exp(h); }
  /* of the weeks when x was in its worst p, how often y was in its own worst p */
  function tailDep(x, y, p) {
    var a = [], b = []; for (var i = 0; i < x.length; i++) if (x[i] != null && y[i] != null) { a.push(x[i]); b.push(y[i]); }
    if (a.length < 40) return { v: null, n: a.length };
    var qa = q(sortedCopy(a), p), qb = q(sortedCopy(b), p), n = 0, m = 0; for (i = 0; i < a.length; i++) if (a[i] <= qa) { n++; if (b[i] <= qb) m++; }
    return { v: n ? m / n : null, n: a.length, hits: n };
  }

  // ------------------------------------------------------------------ building weights
  /* nearest weights that add to one inside [lo, hi] (Euclidean, by bisection) */
  function project(w, lo, hi) {
    var a = -2, b = 2, n = w.length, i, o = new Float64Array(n), t;
    for (i = 0; i < n; i++) { a = Math.min(a, lo[i] - w[i] - 1); b = Math.max(b, hi[i] - w[i] + 1); }
    for (var k = 0; k < 60; k++) { var m = (a + b) / 2; t = 0; for (i = 0; i < n; i++) t += clamp(w[i] + m, lo[i], hi[i]); if (t > 1) b = m; else a = m; }
    for (i = 0; i < n; i++) o[i] = clamp(w[i] + (a + b) / 2, lo[i], hi[i]); return o;
  }
  function limits(n, opts) { var lo = new Float64Array(n), hi = new Float64Array(n).fill(1); if (opts && opts.lo) lo.set(opts.lo); if (opts && opts.hi) hi.set(opts.hi); return { lo: lo, hi: hi }; }
  /* a year's growth of every asset as columns: G[i][k]; dd: also keep monthly paths for the drawdown rule */
  function columns(A, months, take) { return A.map(function (a) { var n = Math.min(take || 1e9, a.length / BLOCKS), o = new Float64Array(n); for (var k = 0; k < n; k++) o[k] = a[k * BLOCKS + months - 1] - 1; return o; }); }
  function port(G, w) { var n = G[0].length, o = new Float64Array(n); for (var i = 0; i < G.length; i++) { var x = w[i], g = G[i]; if (x) for (var k = 0; k < n; k++) o[k] += x * g[k]; } return o; }
  function esOf(r, p) { var s = Float64Array.from(r); s.sort(); return tailMean(s, p); }

  /* highest expected growth (average log wealth) with the average of the worst 5% of years no worse than -limit.
     Projected gradient on growth minus lambda x tail loss; lambda found by bisection. G: yearly returns by asset. */
  function lossLimited(G, limit, opts) {
    opts = opts || {}; var n = G.length, N = G[0].length, L = limits(n, opts), m = Math.max(1, Math.round(N * 0.05)), i, k;
    var start = opts.start ? project(opts.start, L.lo, L.hi) : project(new Float64Array(n).fill(1 / n), L.lo, L.hi), iters = opts.iters || 160;
    var scale = G.map(function (g) { return Math.max(0.03, sd(g)); });
    function run(lam, w0) {
      var w = Float64Array.from(w0), avg = new Float64Array(n), cnt = 0, g = new Float64Array(n), best = null;
      for (var it = 0; it < iters; it++) {
        var r = port(G, w); g.fill(0);
        for (i = 0; i < n; i++) { var s = 0, gi = G[i]; for (k = 0; k < N; k++) s += gi[k] / (1 + r[k] > 0.02 ? 1 + r[k] : 0.02); g[i] = s / N; }
        if (lam > 0) { var th = kth(r, m), c = 0, sm = new Float64Array(n); for (k = 0; k < N; k++) if (r[k] <= th) { c++; for (i = 0; i < n; i++) sm[i] += G[i][k]; } for (i = 0; i < n; i++) g[i] += lam * sm[i] / c; }
        var gm = 0; for (i = 0; i < n; i++) gm += g[i] / n; var step = 0.5 / Math.sqrt(1 + it / 4), t = new Float64Array(n), nr = 0;
        for (i = 0; i < n; i++) { t[i] = (g[i] - gm) / (scale[i] * (1 + lam)); nr = Math.max(nr, Math.abs(t[i]) / scale[i]); }
        for (i = 0; i < n; i++) t[i] = w[i] + step * t[i] / scale[i] / (nr + 1e-3) * Math.min(1, nr * 2 + 0.05);
        w = project(t, L.lo, L.hi);
        if (it >= iters / 2) { cnt++; for (i = 0; i < n; i++) avg[i] += w[i]; }
      }
      for (i = 0; i < n; i++) avg[i] /= cnt; return project(avg, L.lo, L.hi);
    }
    var free = run(0, start), e0 = esOf(port(G, free), 0.05);
    if (e0 >= -limit) return { w: free, es: e0, lam: 0, ok: true };
    var a = Math.log(0.01), b = Math.log(60), w = start, last = null;
    for (var j = 0; j < (opts.bis || 11); j++) { var mid = (a + b) / 2; w = run(Math.exp(mid), last ? last.w : start); var e = esOf(port(G, w), 0.05); if (e >= -limit) { last = { w: w, es: e, lam: Math.exp(mid), ok: true }; b = mid; } else a = mid; }
    if (last) return last;
    w = run(200, start); e = esOf(port(G, w), 0.05); return { w: w, es: e, lam: 200, ok: e >= -limit };
  }
  function kth(r, m) { var s = Float64Array.from(r); s.sort(); return s[m - 1]; }

  /* families: assets that mostly move together count as one bet (average linkage, joined while their average correlation is 0.45 or more) */
  function families(C) {
    var n = C.length, cl = C.map(function (_, i) { return [i]; });
    function link(a, b) { var m = 0; a.forEach(function (i) { b.forEach(function (j) { m += C[i][j] / Math.sqrt(C[i][i] * C[j][j]); }); }); return m / a.length / b.length; }
    for (;;) { var bi = -1, bj = 0, bd = 0.45; for (var i = 0; i < cl.length; i++) for (var j = i + 1; j < cl.length; j++) { var d = link(cl[i], cl[j]); if (d >= bd) { bd = d; bi = i; bj = j; } } if (bi < 0) break; var u = cl[bi].concat(cl[bj]); cl.splice(bj, 1); cl.splice(bi, 1, u); }
    var f = new Array(n); cl.forEach(function (c, k) { c.forEach(function (i) { f[i] = k; }); }); return { of: f, list: cl };
  }
  /* equal risk: every family brings the same risk, and so does every member inside its family */
  function erc(C, flat) {
    var n = C.length, w = C.map(function (r, i) { return 1 / Math.sqrt(r[i]); }), fm = flat ? null : families(C), B = C.map(function (_, i) { return fm ? 1 / fm.list.length / fm.list[fm.of[i]].length : 1 / n; });
    for (var it = 0; it < 400; it++) { var d = 0; for (var i = 0; i < n; i++) { var c = 0; for (var j = 0; j < n; j++) if (j !== i) c += C[i][j] * w[j]; var x = (-c + Math.sqrt(c * c + 4 * C[i][i] * B[i])) / (2 * C[i][i]); d = Math.max(d, Math.abs(x - w[i])); w[i] = x; } if (d < 1e-10) break; }
    var t = w.reduce(function (a, x) { return a + x; }, 0); return w.map(function (x) { return x / t; });
  }
  /* hierarchical risk parity (Lopez de Prado): cluster by how alike the assets move, then split risk down the tree */
  function hrp(C) {
    var n = C.length; if (n === 1) return [1];
    var D = C.map(function (r, i) { return r.map ? Array.from(r).map(function (v, j) { return Math.sqrt(Math.max(0, (1 - v / Math.sqrt(C[i][i] * C[j][j])) / 2)); }) : null; });
    var cl = D.map(function (_, i) { return [i]; });
    function dist(a, b) { var m = 0; a.forEach(function (i) { b.forEach(function (j) { m += D[i][j]; }); }); return m / a.length / b.length; }
    while (cl.length > 1) { var bi = 0, bj = 1, bd = 9; for (var i = 0; i < cl.length; i++) for (var j = i + 1; j < cl.length; j++) { var d = dist(cl[i], cl[j]); if (d < bd - 1e-12) { bd = d; bi = i; bj = j; } } var nw = cl[bi].concat(cl[bj]); cl.splice(bj, 1); cl.splice(bi, 1, nw); }
    var w = new Array(n).fill(1);
    function cv(ix) { var iv = ix.map(function (i) { return 1 / C[i][i]; }), t = iv.reduce(function (a, b) { return a + b; }, 0), v = 0; ix.forEach(function (a, x) { ix.forEach(function (b, y) { v += iv[x] * iv[y] * C[a][b] / t / t; }); }); return v; }
    (function split(ix) { if (ix.length < 2) return; var h = ix.length >> 1, l = ix.slice(0, h), r = ix.slice(h), a = cv(l), b = cv(r), al = 1 - a / (a + b); l.forEach(function (i) { w[i] *= al; }); r.forEach(function (i) { w[i] *= 1 - al; }); split(l); split(r); })(cl[0]);
    var t = w.reduce(function (a, b) { return a + b; }, 0); return w.map(function (x) { return x / t; });
  }
  /* mean-variance weights for returns mu and covariance C at risk aversion lam, inside limits (projected gradient) */
  function meanVar(mu, C, lam, L, w0) {
    var n = mu.length, w = Float64Array.from(w0 || new Float64Array(n).fill(1 / n)), mx = 0, i, j; for (i = 0; i < n; i++) { var s = 0; for (j = 0; j < n; j++) s += Math.abs(C[i][j]); mx = Math.max(mx, s); }
    var st = 1 / (lam * mx + 1e-9), y = Float64Array.from(w), tk = 1;
    for (var it = 0; it < 400; it++) { var g = new Float64Array(n); for (i = 0; i < n; i++) { s = 0; for (j = 0; j < n; j++) s += C[i][j] * y[j]; g[i] = y[i] + st * (mu[i] - lam * s); } var nw = project(g, L.lo, L.hi), t2 = (1 + Math.sqrt(1 + 4 * tk * tk)) / 2; for (i = 0; i < n; i++) y[i] = nw[i] + (tk - 1) / t2 * (nw[i] - w[i]); w = nw; tk = t2; }
    return w;
  }
  /* mix a risky blend with cash (index c) so the bad-year average loss meets the limit; never borrows */
  function toLimit(G, risky, c, limit, L) {
    var a = 0, b = 1, n = G.length, w = null;
    function at(x) { var v = new Float64Array(n), u = 0; for (var i = 0; i < n; i++) if (i !== c) { v[i] = risky[i] * x; u += v[i]; } if (c >= 0) v[c] = Math.max(0, 1 - u); return project(v, L.lo, L.hi); }
    var t = 0; for (var i = 0; i < n; i++) if (i !== c) t += risky[i]; if (c >= 0 && t > 0) b = 1 / t;
    if (c < 0 || esOf(port(G, at(b)), 0.05) >= -limit) return at(b);
    for (var k = 0; k < 14; k++) { var m = (a + b) / 2; w = at(m); if (esOf(port(G, w), 0.05) >= -limit) a = m; else b = m; }
    return at(a);
  }
  /* every method for one goal. A: asset paths; meta: [{s, cash}]; limit: largest acceptable average loss in the worst 1-in-20 year */
  function methods(A, meta, limit, opts) {
    opts = opts || {}; var n = A.length, take = opts.take || 4000, G = columns(A, 12, take), L = limits(n, opts), c = -1, i, N = G[0].length; meta.forEach(function (m, i) { if (m.cash) c = i; });
    var cv = covOf(A.map(function (a) { return a.subarray(0, Math.min(a.length, take * BLOCKS)); }), 12), cg = G.map(mean), rk = [], out = {}; for (i = 0; i < n; i++) if (i !== c && L.hi[i] > 0) rk.push(i);
    function spread(v) { var w = new Float64Array(n); rk.forEach(function (i, k) { w[i] = v[k]; }); return w; }
    var S = rk.map(function (a) { return rk.map(function (b) { return cv.C[a][b]; }); });
    out.equal = L.hi.some(function (h, i) { return h < 1 / n - 1e-9; }) ? project(new Float64Array(n).fill(1 / n), L.lo, L.hi) : new Float64Array(n).fill(1 / n);
    out.limited = lossLimited(G, limit, opts).w;
    // resampled: the same rule on 24 different slices of the paths, each slice with its own draws of the return assumptions, averaged
    var R = opts.slices || 24, sz = Math.max(250, Math.floor(N / R)), acc = new Float64Array(n), rng = new Rng(20261222);
    for (var r = 0; r < R; r++) { var Gs = G.map(function () { return new Float64Array(sz); }), sh = opts.shift ? opts.shift(rng) : G.map(function () { return 0; }); for (var k = 0; k < sz; k++) { var x = Math.floor(rng.u() * N); for (i = 0; i < n; i++) Gs[i][k] = Math.max(-0.999, G[i][x] + sh[i]); } var w = lossLimited(Gs, limit, { lo: L.lo, hi: L.hi, start: out.limited, iters: 60, bis: 8 }).w; for (i = 0; i < n; i++) acc[i] += w[i] / R; }
    out.resampled = toLimit(G, acc, c, limit, L);
    out.bl = blFit(cg.map(function (m) { return m - (c >= 0 ? cg[c] : 0); }), cv.C, G, limit, L, c);
    out.riskparity = toLimit(G, spread(erc(S)), c, limit, L);
    out.hrp = toLimit(G, spread(hrp(S)), c, limit, L);
    // the mix the engine suggests: half resampled, half equal risk (which uses no return forecast at all), at the same loss limit
    var half = new Float64Array(n), a1 = 0, a2 = 0; for (i = 0; i < n; i++) if (i !== c) { a1 += out.resampled[i]; a2 += out.riskparity[i]; } for (i = 0; i < n; i++) if (i !== c) half[i] = 0.5 * (a1 > 1e-9 ? out.resampled[i] / a1 : 0) + 0.5 * (a2 > 1e-9 ? out.riskparity[i] / a2 : 0);
    out.steady = toLimit(G, half, c, limit, L);
    out.drawdown = ddLimited(A, limit, L, c, out.limited, take);
    return { w: out, G: G, cov: cv };
  }
  function blFit(mu, C, G, limit, L, c) { var a = Math.log(0.2), b = Math.log(400), best = null; for (var k = 0; k < 13; k++) { var m = (a + b) / 2, w = meanVar(mu, C, Math.exp(m), L); if (esOf(port(G, w), 0.05) >= -limit) { best = w; b = m; } else a = m; } return best || meanVar(mu, C, 400, L); }
  /* the same goal with the worst fall along the way in place of the year-end loss: average of the worst 5% of falls within `limit` */
  function ddLimited(A, limit, L, c, start, take) {
    var S = A.map(function (a) { return a.subarray(0, Math.min(a.length, take * BLOCKS)); }), w = Float64Array.from(start);
    function es(v) { var d = maxDrop(blend(S, v)); d.sort(); return tailMean(d, 0.05) - 1; }
    if (es(w) >= -limit || c < 0) return w;
    var a = 0, b = 1; for (var k = 0; k < 12; k++) { var m = (a + b) / 2, v = new Float64Array(w.length); for (var i = 0; i < w.length; i++) v[i] = w[i] * m; v[c] += 1 - m; v = project(v, L.lo, L.hi); if (es(v) >= -limit) a = m; else b = m; }
    v = new Float64Array(w.length); for (i = 0; i < w.length; i++) v[i] = w[i] * a; v[c] += 1 - a; return project(v, L.lo, L.hi);
  }

  /* one draw of "what if the return assumptions are off", as a yearly shift per asset: factor premiums move together, own returns alone */
  function shifter(cal, list) {
    var LP = cholCorr(cal.R0).l, ex = list.map(function (p) { return p.kind === 'treasury' ? FACTORS.map(function (_, i) { var x = i === iB ? p.coins[0] : i === iE ? p.coins[1] : 0; (p.other || []).forEach(function (o) { x += o.w * o.b[i]; }); return x * p.m0; }) : p.b || null; });
    return function (rng) { var z = [], e = [], i, j; for (i = 0; i < K; i++) z.push(rng.n()); for (i = 0; i < K; i++) { var a = 0; for (j = 0; j <= i; j++) a += LP[i][j] * z[j]; e.push(a * cal.prem.s[i]); }
      return ex.map(function (b, q) { var p = list[q]; return b ? lin(b, e) + (p.aS || (p.kind === 'treasury' ? 0.15 * p.own : 0)) * rng.n() : 0; }); };
  }

  // ------------------------------------------------------------------ scenarios
  /* draws of the factors given a scenario: sh[K] log moves (null = let the crisis-state links with the given ones decide), months long.
     The unknown ones keep the scatter the links leave, so results are ranges. */
  function shockDraws(cal, sh, months, n, seed, state, lean) {
    var R = cal.R[state == null ? 2 : state], sg = cal.ks[state == null ? 2 : state].map(function (k, i) { return k * cal.vol[i] * Math.sqrt(months / 12); }), kn = [], un = [], i, j, k;
    for (i = 0; i < K; i++) if (sh[i] == null) un.push(i); else kn.push(i);
    var out = new Float32Array(n * BLOCKS * K), size = new Float32Array(n * BLOCKS), rng = new Rng(seed || 5), mix = mixTable(cal.df);
    var Skk = kn.map(function (a) { return kn.map(function (b) { return R[a][b] * sg[a] * sg[b] + (a === b ? 0.05 * sg[a] * sg[a] : 0); }); });
    var x = kn.length ? solve(Skk, kn.map(function (a) { return sh[a]; })) : [], mu = new Float64Array(K);
    kn.forEach(function (a) { mu[a] = sh[a]; });
    un.forEach(function (u) { var s = 0; kn.forEach(function (a, q) { s += R[u][a] * sg[u] * sg[a] * x[q]; }); mu[u] = lean && lean[u] != null ? lean[u] : s; });
    var Cu = un.map(function (u) { var y = kn.length ? solve(Skk, kn.map(function (a) { return R[u][a] * sg[u] * sg[a]; })) : []; return un.map(function (v) { var s = R[u][v] * sg[u] * sg[v]; kn.forEach(function (a, q) { s -= y[q] * R[v][a] * sg[v] * sg[a]; }); return s; }); });
    var lu = un.length ? chol(Cu.map(function (r, i) { return r.map(function (v, j) { return i === j ? v + 1e-8 : v; }); })) : null, z = new Float64Array(un.length);
    for (k = 0; k < n; k++) {
      var m = mix[rng.i() >>> 21]; for (i = 0; i < un.length; i++) z[i] = rng.n();
      for (var f = 0; f < K; f++) out[k * BLOCKS * K + f] = mu[f];
      for (i = 0; i < un.length; i++) { var a = 0; if (lu) for (j = 0; j <= i; j++) a += lu[i][j] * z[j]; out[k * BLOCKS * K + un[i]] = clamp(mu[un[i]] + a * Math.min(m, 2.5), -3, 2.5); }
      size[k * BLOCKS] = Math.sqrt(months) * (state === 2 || state == null ? 1.5 : 1);                     // the asset's own noise over the whole window, in one block
    }
    return { n: n, f: out, size: size, mu: Array.from(mu), months: months };
  }
  /* growth of one asset over the whole scenario window: its sensitivities times the factor moves, bills, and its own scatter.
     Crisis scatter is half as large again as usual. A coin treasury is revalued: coins, stakes, cash and claims, then the premium. */
  function assetShock(cal, sim, p, seed) {
    var n = sim.n, out = new Float64Array(n), f = sim.f, yr = sim.months / 12, cash = cal.cash * yr, rng = new Rng(hash('shock:' + p.s) ^ (seed | 0)), mix = mixTable(5), k, i, o;
    if (p.kind === 'cash') return out.fill(Math.exp(cash));
    var S = sim.size[0] / Math.sqrt(sim.months), own = (p.own || 0) * Math.sqrt(yr) * S;
    function scatter() { return clamp(mix[rng.i() >>> 21], 0, 2.5) * rng.n(); }
    if (p.kind !== 'treasury') {
      for (k = 0; k < n; k++) { o = k * BLOCKS * K; var x = cash - 0.5 * own * own; for (i = 0; i < K; i++) if (p.b[i]) x += i < 2 && p.b[i] < 0 && f[o + i] < 0 ? Math.log(1 + p.b[i] * (Math.exp(f[o + i]) - 1)) : p.b[i] * f[o + i]; out[k] = Math.exp(clamp(x + own * scatter(), -8, 4)); } // a crash fund is paid on the size of the drop, its gain does not compound
      return out;
    }
    var cB = p.coins[0], cE = p.coins[1], net = p.cash - p.claims, oth = p.other || [], soft = 0.12 * (cB + cE + oth.reduce(function (a, x) { return a + x.w; }, 0));
    function pos(v) { return 0.5 * (v + Math.sqrt(v * v + soft * soft)); }
    var lmT = Math.log(p.mT || 1), left = Math.pow(0.5, sim.months / (p.hm || 9)), gap = Math.log(p.m0 * p.nav / pos(p.nav)) - lmT;
    for (k = 0; k < n; k++) {
      o = k * BLOCKS * K; var v = cB * Math.exp(f[o + iB] + cash) + cE * Math.exp(f[o + iE] + cash) + net - p.drag * p.nav * yr;
      for (i = 0; i < oth.length; i++) { var y = cash; for (var j = 0; j < K; j++) y += oth[i].b[j] * f[o + j]; v += oth[i].w * Math.exp(clamp(y + oth[i].own * Math.sqrt(yr) * S * scatter(), -6, 3)); }
      var m = Math.exp(clamp(lmT + gap * left + (p.bm || 0) * (cB >= cE ? f[o + iB] : f[o + iE]) + own * scatter(), -2.3, 1.6));
      out[k] = clamp(m * pos(v), 1e-4, 60);
    }
    return out;
  }

  // ------------------------------------------------------------------ suggested changes
  /* tries each change on the reader's own mix and reports what it does. A: paths by asset, names, w: mix, cash index, hedges: indexes that may be added. */
  function suggest(A, meta, w, opts) {
    opts = opts || {}; var cashG = opts.cashG || 1, base = read(growthAt(blend(A, w), 12), cashG), n = A.length, out = [], c = -1; meta.forEach(function (m, i) { if (m.cash) c = i; });
    var ts = tailShares(A, w, 12, 0.05), step = opts.step || 0.05;
    function test(v, o) { var r = read(growthAt(blend(A, v), 12), cashG); o.w = Array.from(v); o.after = r; o.dAvg = r.avg - base.avg; o.dEs = r.es - base.es; o.dRatio = r.ratio - base.ratio; o.dRr = r.rr - base.rr; o.dMid = r.mid - base.mid; out.push(o); }
    for (var i = 0; i < n; i++) if (w[i] > 0.001 && i !== c) {
      var cut = Math.min(w[i], Math.max(step, w[i] / 2)), v = Float64Array.from(w); if (c >= 0) { v[i] -= cut; v[c] += cut; test(v, { type: 'trim', i: i, to: c, size: cut }); }
    }
    var worst = -1, ws = 0; for (i = 0; i < n; i++) if (i !== c && w[i] > 0.02 && ts.share[i] / 1 > ws) { ws = ts.share[i]; worst = i; }
    (opts.add || []).forEach(function (h) {
      if (h === c) return; v = Float64Array.from(w); var tot = 1; for (var k = 0; k < n; k++) v[k] = w[k] * (1 - 2 * step); v[h] += 2 * step; test(v, { type: 'add', i: h, size: 2 * step, from: 'all' });
      if (worst >= 0 && worst !== h) { var m = Math.min(w[worst], 2 * step); v = Float64Array.from(w); v[worst] -= m; v[h] += m; test(v, { type: 'swap', i: h, to: worst, size: m }); }
    });
    for (i = 0; i < n; i++) if (w[i] > 0.001 && i !== c && c >= 0 && w[c] > step) { v = Float64Array.from(w); v[c] -= step; v[i] += step; test(v, { type: 'more', i: i, to: c, size: step }); }
    return { base: base, tail: ts, tries: out };
  }

  return { VERSION: VERSION, FACTORS: FACTORS, K: K, BLOCKS: BLOCKS, STEPS: STEPS, HZ: HZ, Rng: Rng, hash: hash, mean: mean, sd: sd, q: q, sorted: sortedCopy, tailMean: tailMean, clamp: clamp, chol: chol, cholCorr: cholCorr, solve: solve, eigSym: eigSym,
    weekEnds: weekEnds, weekly: weekly, hmm: hmm, calibrate: calibrate, simulate: simulate, fit: fit, describe: describe, asset: asset, growthAt: growthAt, read: read, Hist: Hist, blend: blend, maxDrop: maxDrop, tailShares: tailShares, covOf: covOf, quad: quad, bets: bets, betsOfList: betsOfList, tailDep: tailDep,
    project: project, limits: limits, columns: columns, port: port, esOf: esOf, lossLimited: lossLimited, families: families, erc: erc, hrp: hrp, meanVar: meanVar, methods: methods, shifter: shifter, toLimit: toLimit, shockDraws: shockDraws, assetShock: assetShock, suggest: suggest };
});
