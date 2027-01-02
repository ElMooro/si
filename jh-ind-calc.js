/* jh-ind-calc.js 1.0.0: the indicators of indicator-screener.html, each with the formula its author published, over packed bars. Pure: no page, no
   network. A bar before an indicator has enough history holds NaN, and nothing ever looks at a later bar.
   Bars: {o, h, l, c, v} (arrays of one length) and m = the S&P 500's closes on the same days. */
(function (root, make) { var api = make(); if (typeof module === 'object' && module.exports) module.exports = api; else root.JHIndCalc = api; })(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  function arr(n) { var a = new Float64Array(n); a.fill(NaN); return a; }
  /* ---------- opening a pack: each close is a step from the one before, in whole cents ---------- */
  function open(x, total) {
    var at = x[0], k = Math.pow(10, x[1]), n = total - at, b = { at: at, n: n, o: new Float64Array(n), h: new Float64Array(n), l: new Float64Array(n), c: new Float64Array(n), v: new Float64Array(n) }, p = 0;
    for (var i = 0; i < n; i++) { var o = p ? p + x[3][i] : x[2][i] + x[3][i], c = p + x[2][i]; b.o[i] = o / k; b.c[i] = c / k; b.h[i] = (Math.max(o, c) + x[4][i]) / k; b.l[i] = (Math.min(o, c) - x[5][i]) / k; b.v[i] = x[6][i] * 1000; p = c; }
    return b;
  }
  /* ---------- building blocks ---------- */
  function sma(x, n) { var a = arr(x.length), s = 0, k = 0; for (var i = 0; i < x.length; i++) { if (x[i] !== x[i]) { s = 0; k = 0; continue; } s += x[i]; k++; if (k > n) { s -= x[i - n]; k = n; } if (k === n) a[i] = s / n; } return a; }
  function smooth(x, n, f) { var a = arr(x.length), s = 0, k = 0, y = NaN; for (var i = 0; i < x.length; i++) { if (x[i] !== x[i]) continue; k++; if (k < n) { s += x[i]; continue; } y = k === n ? (s + x[i]) / n : y + f * (x[i] - y); a[i] = y; } return a; }
  function ema(x, n) { return smooth(x, n, 2 / (n + 1)); }
  function rma(x, n) { return smooth(x, n, 1 / n); }                                            /* Wilder's */
  function wma(x, n) { var a = arr(x.length), d = n * (n + 1) / 2; for (var i = n - 1; i < x.length; i++) { var s = 0; for (var j = 0; j < n; j++) s += x[i - j] * (n - j); a[i] = s / d; } return a; }
  function hma(x, n) { var h = Math.max(1, Math.round(n / 2)), p = wma(x, h), q = wma(x, n), d = arr(x.length); for (var i = 0; i < x.length; i++) d[i] = 2 * p[i] - q[i]; return wma(d, Math.max(1, Math.round(Math.sqrt(n)))); }
  function ma(x, n, t) { return t === 'ema' ? ema(x, n) : t === 'wma' ? wma(x, n) : t === 'hma' ? hma(x, n) : t === 'rma' ? rma(x, n) : sma(x, n); }
  function top(x, n) { var a = arr(x.length); for (var i = n - 1; i < x.length; i++) { var m = -Infinity; for (var j = i - n + 1; j <= i; j++) if (x[j] > m) m = x[j]; a[i] = m; } return a; }
  function low(x, n) { var a = arr(x.length); for (var i = n - 1; i < x.length; i++) { var m = Infinity; for (var j = i - n + 1; j <= i; j++) if (x[j] < m) m = x[j]; a[i] = m; } return a; }
  function back(x, n) { var a = arr(x.length); for (var i = n; i < x.length; i++) a[i] = x[i - n]; return a; }
  function map(n, f) { var a = arr(n); for (var i = 0; i < n; i++) a[i] = f(i); return a; }
  function tr(b) { return map(b.n, function (i) { return i ? Math.max(b.h[i] - b.l[i], Math.abs(b.h[i] - b.c[i - 1]), Math.abs(b.l[i] - b.c[i - 1])) : b.h[i] - b.l[i]; }); }
  function atr(b, n) { return rma(tr(b), n); }
  function dev(x, n, mid) { var a = arr(x.length); for (var i = n - 1; i < x.length; i++) { if (mid[i] !== mid[i]) continue; var s = 0; for (var j = i - n + 1; j <= i; j++) s += (x[j] - mid[i]) * (x[j] - mid[i]); a[i] = Math.sqrt(s / n); } return a; }
  function typical(b) { return map(b.n, function (i) { return (b.h[i] + b.l[i] + b.c[i]) / 3; }); }
  function rsi(x, n) { var u = arr(x.length), d = arr(x.length); for (var i = 1; i < x.length; i++) { var q = x[i] - x[i - 1]; u[i] = q > 0 ? q : 0; d[i] = q < 0 ? -q : 0; } u = rma(u, n); d = rma(d, n); return map(x.length, function (i) { return d[i] === 0 ? (u[i] === 0 ? 50 : 100) : 100 - 100 / (1 + u[i] / d[i]); }); }
  function adx(b, n) {
    var p = arr(b.n), m = arr(b.n); for (var i = 1; i < b.n; i++) { var u = b.h[i] - b.h[i - 1], d = b.l[i - 1] - b.l[i]; p[i] = u > d && u > 0 ? u : 0; m[i] = d > u && d > 0 ? d : 0; } var t = tr(b); t[0] = NaN; t = rma(t, n); p = rma(p, n); m = rma(m, n);
    var P = map(b.n, function (i) { return 100 * p[i] / t[i]; }), M = map(b.n, function (i) { return 100 * m[i] / t[i]; }); return [rma(map(b.n, function (i) { return P[i] + M[i] === 0 ? 0 : 100 * Math.abs(P[i] - M[i]) / (P[i] + M[i]); }), n), P, M];
  }
  function supertrend(b, n, k) { var t = atr(b, n), line = arr(b.n), dir = arr(b.n), U = NaN, L = NaN, d = 1; for (var i = 0; i < b.n; i++) { if (t[i] !== t[i]) continue; var mid = (b.h[i] + b.l[i]) / 2, u = mid + k * t[i], l = mid - k * t[i]; if (U === U) { if (!(u < U || b.c[i - 1] > U)) u = U; if (!(l > L || b.c[i - 1] < L)) l = L; if (d === -1 && b.c[i] > U) d = 1; else if (d === 1 && b.c[i] < L) d = -1; } U = u; L = l; line[i] = d === 1 ? l : u; dir[i] = d; } return [line, dir]; }
  function sar(b, s, mx) {
    var a = arr(b.n), up = true, f = s, ep, x, i; if (b.n < 2) return a; up = b.c[1] >= b.c[0]; x = up ? b.l[0] : b.h[0]; ep = up ? b.h[1] : b.l[1]; a[1] = x;
    for (i = 2; i < b.n; i++) { x = x + f * (ep - x); if (up) { x = Math.min(x, b.l[i - 1], b.l[i - 2]); if (b.l[i] < x) { up = false; x = ep; ep = b.l[i]; f = s; } else if (b.h[i] > ep) { ep = b.h[i]; f = Math.min(mx, f + s); } } else { x = Math.max(x, b.h[i - 1], b.h[i - 2]); if (b.h[i] > x) { up = true; x = ep; ep = b.h[i]; f = s; } else if (b.l[i] < ep) { ep = b.l[i]; f = Math.min(mx, f + s); } } a[i] = x; } return a;
  }
  function since(x, n, hi) { var a = arr(x.length); for (var i = n; i < x.length; i++) { var k = i - n; for (var j = k + 1; j <= i; j++) if (hi ? x[j] >= x[k] : x[j] <= x[k]) k = j; a[i] = 100 * (n - (i - k)) / n; } return a; }
  function middle(b, n) { var h = top(b.h, n), l = low(b.l, n); return map(b.n, function (i) { return (h[i] + l[i]) / 2; }); }

  /* ---------- the list: id, name, group, settings [name, default, least, most], what it gives [id, name, kind] ----------
     kind: p = a price, x = its own scale, v = shares. A price can be held against any other price. */
  var TYPES = [['sma', 'Simple'], ['ema', 'Exponential'], ['wma', 'Weighted'], ['hma', 'Hull']];
  var LIST = [
    { id: 'px', n: 'Price', g: 'Price', s: [], o: [['c', 'Close', 'p'], ['o', 'Open', 'p'], ['h', 'High', 'p'], ['l', 'Low', 'p']], f: function (b) { return [b.c, b.o, b.h, b.l]; } },
    { id: 'chg', n: 'Change, %', g: 'Price', s: [['Bars', 1, 1, 250]], o: [['x', 'Change', 'x']], f: function (b, s) { var q = back(b.c, s[0]); return [map(b.n, function (i) { return 100 * (b.c[i] / q[i] - 1); })]; } },
    { id: 'hilo', n: 'Highest and lowest before today', g: 'Price', s: [['Bars', 250, 2, 400]], o: [['h', 'Highest high', 'p'], ['l', 'Lowest low', 'p']], f: function (b, s) { var n = Math.min(s[0], 400); return [back(top(b.h, n), 1), back(low(b.l, n), 1)]; } },
    { id: 'off', n: 'Under its high, %', g: 'Price', s: [['Bars', 250, 2, 400]], o: [['x', 'Under the high', 'x']], f: function (b, s) { var t = top(b.h, s[0]); return [map(b.n, function (i) { return 100 * (b.c[i] / t[i] - 1); })]; } },
    { id: 'rs', n: 'Against the S&P 500, %', g: 'Price', s: [['Bars', 63, 2, 400]], o: [['x', 'Ahead of it', 'x']], f: function (b, s, m) { var q = back(b.c, s[0]), w = back(m, s[0]); return [map(b.n, function (i) { return 100 * (b.c[i] / q[i] - m[i] / w[i]); })]; } },
    { id: 'ma', n: 'Moving average', g: 'Trend', s: [['Length', 50, 2, 300], ['Type', 'sma', TYPES]], o: [['x', 'Average', 'p']], f: function (b, s) { return [ma(b.c, s[0], s[1])]; } },
    { id: 'dist', n: 'Distance from a moving average, %', g: 'Trend', s: [['Length', 200, 2, 300], ['Type', 'sma', TYPES]], o: [['x', 'Distance', 'x']], f: function (b, s) { var a = ma(b.c, s[0], s[1]); return [map(b.n, function (i) { return 100 * (b.c[i] / a[i] - 1); })]; } },
    { id: 'super', n: 'Supertrend', g: 'Trend', s: [['ATR length', 10, 2, 100], ['Multiplier', 3, 0.5, 10]], o: [['x', 'Line', 'p'], ['d', 'Direction (1 up, -1 down)', 'x']], f: function (b, s) { return supertrend(b, s[0], s[1]); } },
    { id: 'ich', n: 'Ichimoku', g: 'Trend', s: [['Conversion', 9, 2, 100], ['Base', 26, 2, 150], ['Span B', 52, 2, 250]], o: [['t', 'Conversion line', 'p'], ['k', 'Base line', 'p'], ['u', 'Cloud top', 'p'], ['l', 'Cloud bottom', 'p']], f: function (b, s) { var t = middle(b, s[0]), k = middle(b, s[1]), a = back(map(b.n, function (i) { return (t[i] + k[i]) / 2; }), s[1] - 1), z = back(middle(b, s[2]), s[1] - 1); return [t, k, map(b.n, function (i) { return Math.max(a[i], z[i]); }), map(b.n, function (i) { return Math.min(a[i], z[i]); })]; } },
    { id: 'sar', n: 'Parabolic SAR', g: 'Trend', s: [['Step', 0.02, 0.005, 0.2], ['Most', 0.2, 0.05, 1]], o: [['x', 'SAR', 'p']], f: function (b, s) { return [sar(b, s[0], s[1])]; } },
    { id: 'adx', n: 'ADX, strength of trend', g: 'Trend', s: [['Length', 14, 2, 100]], o: [['x', 'ADX', 'x'], ['p', '+DI', 'x'], ['m', '-DI', 'x']], f: function (b, s) { return adx(b, s[0]); } },
    { id: 'aroon', n: 'Aroon', g: 'Trend', s: [['Length', 25, 2, 200]], o: [['u', 'Up', 'x'], ['d', 'Down', 'x']], f: function (b, s) { return [since(b.h, s[0], true), since(b.l, s[0], false)]; } },
    { id: 'rsi', n: 'RSI', g: 'Momentum', s: [['Length', 14, 2, 100]], o: [['x', 'RSI', 'x']], f: function (b, s) { return [rsi(b.c, s[0])]; } },
    { id: 'macd', n: 'MACD', g: 'Momentum', s: [['Fast', 12, 2, 100], ['Slow', 26, 3, 200], ['Signal', 9, 2, 50]], o: [['x', 'MACD line', 'm'], ['s', 'Signal line', 'm'], ['h', 'Histogram', 'x']], f: function (b, s) { var f = ema(b.c, s[0]), q = ema(b.c, s[1]), x = map(b.n, function (i) { return f[i] - q[i]; }), g = ema(x, s[2]); return [x, g, map(b.n, function (i) { return x[i] - g[i]; })]; } },
    { id: 'stoch', n: 'Stochastic', g: 'Momentum', s: [['%K', 14, 2, 100], ['Smooth', 3, 1, 20], ['%D', 3, 1, 20]], o: [['k', '%K', 'x'], ['d', '%D', 'x']], f: function (b, s) { var h = top(b.h, s[0]), l = low(b.l, s[0]), k = sma(map(b.n, function (i) { return h[i] === l[i] ? 50 : 100 * (b.c[i] - l[i]) / (h[i] - l[i]); }), s[1]); return [k, sma(k, s[2])]; } },
    { id: 'cci', n: 'CCI', g: 'Momentum', s: [['Length', 20, 2, 200]], o: [['x', 'CCI', 'x']], f: function (b, s) { var t = typical(b), a = sma(t, s[0]); return [map(b.n, function (i) { if (a[i] !== a[i]) return NaN; var d = 0; for (var j = i - s[0] + 1; j <= i; j++) d += Math.abs(t[j] - a[i]); return d ? (t[i] - a[i]) / (0.015 * d / s[0]) : 0; })]; } },
    { id: 'wr', n: 'Williams %R', g: 'Momentum', s: [['Length', 14, 2, 200]], o: [['x', '%R', 'x']], f: function (b, s) { var h = top(b.h, s[0]), l = low(b.l, s[0]); return [map(b.n, function (i) { return h[i] === l[i] ? -50 : -100 * (h[i] - b.c[i]) / (h[i] - l[i]); })]; } },
    { id: 'bb', n: 'Bollinger Bands', g: 'Volatility', s: [['Length', 20, 2, 200], ['Width', 2, 0.5, 5]], o: [['u', 'Upper band', 'p'], ['m', 'Middle', 'p'], ['l', 'Lower band', 'p'], ['b', '%B', 'x'], ['w', 'Band width, %', 'x']], f: function (b, s) { var m = sma(b.c, s[0]), d = dev(b.c, s[0], m), u = map(b.n, function (i) { return m[i] + s[1] * d[i]; }), l = map(b.n, function (i) { return m[i] - s[1] * d[i]; }); return [u, m, l, map(b.n, function (i) { return u[i] === l[i] ? 50 : 100 * (b.c[i] - l[i]) / (u[i] - l[i]); }), map(b.n, function (i) { return 100 * (u[i] - l[i]) / m[i]; })]; } },
    { id: 'sq', n: 'Squeeze: bands inside the Keltner channel', g: 'Volatility', s: [['Length', 20, 2, 100], ['Bollinger', 2, 0.5, 5], ['Keltner', 1.5, 0.5, 5]], o: [['x', 'Squeezed (1 yes, 0 no)', 'x']], f: function (b, s) { var m = sma(b.c, s[0]), d = dev(b.c, s[0], m), t = sma(tr(b), s[0]); return [map(b.n, function (i) { return d[i] !== d[i] || t[i] !== t[i] ? NaN : s[1] * d[i] < s[2] * t[i] ? 1 : 0; })]; } },
    { id: 'atr', n: 'Average true range, % of price', g: 'Volatility', s: [['Length', 14, 2, 100]], o: [['x', 'ATR', 'x']], f: function (b, s) { var t = atr(b, s[0]); return [map(b.n, function (i) { return 100 * t[i] / b.c[i]; })]; } },
    { id: 'rv', n: 'Volume against its average', g: 'Volume', s: [['Average of', 20, 2, 200]], o: [['x', 'Times the usual', 'x']], f: function (b, s) { var a = back(sma(b.v, s[0]), 1); return [map(b.n, function (i) { return a[i] ? b.v[i] / a[i] : NaN; })]; } },
    { id: 'mfi', n: 'Money flow index', g: 'Volume', s: [['Length', 14, 2, 100]], o: [['x', 'MFI', 'x']], f: function (b, s) { var t = typical(b), n = s[0]; return [map(b.n, function (i) { if (i < n) return NaN; var u = 0, d = 0; for (var j = i - n + 1; j <= i; j++) { var f = t[j] * b.v[j]; if (t[j] > t[j - 1]) u += f; else if (t[j] < t[j - 1]) d += f; } return d ? 100 - 100 / (1 + u / d) : u ? 100 : 50; })]; } },
    { id: 'cmf', n: 'Chaikin money flow', g: 'Volume', s: [['Length', 20, 2, 200]], o: [['x', 'CMF', 'x']], f: function (b, s) { var n = s[0]; return [map(b.n, function (i) { if (i < n - 1) return NaN; var f = 0, v = 0; for (var j = i - n + 1; j <= i; j++) { var r = b.h[j] - b.l[j]; f += r ? ((b.c[j] - b.l[j]) - (b.h[j] - b.c[j])) / r * b.v[j] : 0; v += b.v[j]; } return v ? f / v : NaN; })]; } },
    { id: 'obv', n: 'On-balance volume', g: 'Volume', s: [['Average of', 20, 2, 200]], o: [['x', 'OBV', 'w'], ['a', 'Its average', 'w']], f: function (b, s) { var x = arr(b.n), t = 0; for (var i = 0; i < b.n; i++) { if (i) t += b.c[i] > b.c[i - 1] ? b.v[i] : b.c[i] < b.c[i - 1] ? -b.v[i] : 0; x[i] = t; } return [x, sma(x, s[0])]; } }
  ];
  var BY = {}; LIST.forEach(function (d) { BY[d.id] = d; });
  function part(ref) { var d = BY[ref.k]; for (var i = 0; i < d.o.length; i++) if (d.o[i][0] === ref.o) return i; return 0; }
  function settings(ref) { var d = BY[ref.k]; return d.s.map(function (s, i) { var v = ref.p && ref.p[i]; if (Array.isArray(s[2])) return s[2].some(function (t) { return t[0] === v; }) ? v : s[1]; v = +v; if (!isFinite(v) || v === 0) v = s[1]; v = Math.max(s[2], Math.min(s[3], v)); return Number.isInteger(s[1]) && s[2] >= 1 ? Math.round(v) : v; }); }
  /* one line of an indicator; the same one asked for twice is worked out once */
  function read(ref, b, m, memo) { var s = settings(ref), key = ref.k + ':' + s.join(','); if (!memo[key]) memo[key] = BY[ref.k].f(b, s, m); return memo[key][part(ref)]; }

  /* ---------- conditions ----------  {a: ref, op, b: ref | {v: number}, n: bars} */
  var OPS = [['gt', 'is above'], ['lt', 'is below'], ['xa', 'crossed above'], ['xb', 'crossed below'], ['up', 'is rising'], ['dn', 'is falling']];
  /* true on bar i where the condition holds; a cross holds for n bars from the day it happened */
  function holds(c, b, m, memo) {
    var x = read(c.a, b, m, memo), y = c.b && c.b.k ? read(c.b, b, m, memo) : null, v = c.b && !c.b.k ? +c.b.v : NaN, n = Math.max(1, Math.round(c.n || 1)), a = new Uint8Array(b.n), last = -1e9, when = arr(b.n);
    for (var i = 0; i < b.n; i++) {
      var w = y ? y[i] : v, t = false;
      if (c.op === 'gt') t = x[i] > w; else if (c.op === 'lt') t = x[i] < w;
      else if (c.op === 'up' || c.op === 'dn') t = i >= n && (c.op === 'up' ? x[i] > x[i - n] : x[i] < x[i - n]);
      else if (i) { var w0 = y ? y[i - 1] : v; if (c.op === 'xa' ? x[i] > w && x[i - 1] <= w0 : x[i] < w && x[i - 1] >= w0) last = i; t = i - last < n; if (t) when[i] = i - last; }
      a[i] = t ? 1 : 0;
    }
    return { t: a, x: x, y: y, when: when };
  }
  function scan(conds, any, b, m) {
    var memo = {}, H = conds.map(function (c) { return holds(c, b, m, memo); }), t = new Uint8Array(b.n);
    for (var i = 0; i < b.n; i++) { var k = 0; for (var j = 0; j < H.length; j++) k += H[j].t[i]; t[i] = H.length && (any ? k > 0 : k === H.length) ? 1 : 0; } return { t: t, parts: H };
  }
  /* what came after past matches: from the first close on which everything held (and nothing for `gap` bars before), the next `span` bars against the S&P 500 */
  function after(t, b, m, span, gap) { var out = [], last = -1e9; for (var i = 1; i < b.n; i++) { if (!t[i]) continue; if (i - last > gap && i + span < b.n) out.push([i, 100 * (b.c[i + span] / b.c[i] - 1), 100 * (m[i + span] / m[i] - 1)]); last = i; } return out; }
  return { open: open, LIST: LIST, BY: BY, OPS: OPS, settings: settings, read: read, holds: holds, scan: scan, after: after, sma: sma, ema: ema, rma: rma, wma: wma, hma: hma, rsi: rsi, atr: atr, adx: adx, supertrend: supertrend, sar: sar };
});
