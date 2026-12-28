/* jh-chart-btst.js 1.0.0 (2026-12-28) - strategy ranking on any chart symbol, in the manner of Bloomberg's BTST
   ("rank popular trading strategies based on historical return and risk stats").
   Khalid, Dec 28 2026 14:18 UTC: "Keep adding popular charting features and charting tools from other high end platforms
   such as bloomberg to my platform (whatever it doesnt have)".

   Pure maths on the chart's own daily bars, nothing invented and nothing fetched here. Every rule is long or in cash (no
   shorting, no leverage), decides at a day's close and earns the next day's move, and pays 5 basis points each time the
   position changes. Ranked by return for the risk taken: yearly gain divided by the worst fall (higher is better), the
   measure that fits "biggest gains for the smallest risk". "Held in both halves" says whether a rule beat buying and
   holding on return per unit of risk (Sharpe) in BOTH the first and the second half of the period shown, the plain check
   that a rule is not one lucky stretch.
   1.1.0 (2026-12-28, same ask, next batch): two market breadth rules (McClellan oscillator back up through -80, and the share of
   S&P 500 members above their 200-day average back above 15%; each holds three months), when the chart hands in the breadth
   history (jh-chart-breadth.js); and a scoring model in the manner of Bloomberg's STDY / TSIG / BT: pick any of the studies
   below, each votes +1, 0 or -1 every day, the score is their average (-100 to +100), the model is invested while the score is
   at or above the level picked, and it is tested on history with the same both-halves check plus a luck test: the model's own
   days in and out are slid to 300 random other starting points, and the share of those that did as well is the chance it was luck. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHBtst = factory();
})(typeof window !== "undefined" ? window : this, function () {
  "use strict";
  var VERSION = "1.1.0";
  var FEE = 0.0005;
  function num(x) { return typeof x === "number" && isFinite(x); }

  function sma(a, n) {
    var o = new Array(a.length).fill(NaN), s = 0, k = 0, i;
    for (i = 0; i < a.length; i++) {
      s += a[i]; k++;
      if (k > n) { s -= a[i - n]; k--; }
      if (k === n) o[i] = s / n;
    }
    return o;
  }
  function ema(a, n) {
    var o = new Array(a.length).fill(NaN), al = 2 / (n + 1), v = NaN, i;
    for (i = 0; i < a.length; i++) { v = isNaN(v) ? a[i] : v + al * (a[i] - v); o[i] = v; }
    return o;
  }
  function wilder(a, n) {
    var o = new Array(a.length).fill(NaN), v = NaN, i;
    for (i = 0; i < a.length; i++) { if (!num(a[i])) { o[i] = v; continue; } v = isNaN(v) ? a[i] : v + (a[i] - v) / n; o[i] = v; }
    return o;
  }
  function rsi(c, n) {
    var up = [NaN], dn = [NaN], i;
    for (i = 1; i < c.length; i++) { var d = c[i] - c[i - 1]; up.push(d > 0 ? d : 0); dn.push(d < 0 ? -d : 0); }
    var au = wilder(up, n), ad = wilder(dn, n), o = [];
    for (i = 0; i < c.length; i++) o.push(num(au[i]) && num(ad[i]) ? 100 - 100 / (1 + au[i] / (ad[i] || 1e-12)) : NaN);
    return o;
  }
  function atr(h, l, c, n) {
    var tr = [h[0] - l[0]], i;
    for (i = 1; i < c.length; i++) tr.push(Math.max(h[i] - l[i], Math.abs(h[i] - c[i - 1]), Math.abs(l[i] - c[i - 1])));
    return wilder(tr, n);
  }
  function rollMax(a, n, i) { var m = -Infinity, j; for (j = Math.max(0, i - n + 1); j <= i; j++) if (a[j] > m) m = a[j]; return m; }
  function rollMin(a, n, i) { var m = Infinity, j; for (j = Math.max(0, i - n + 1); j <= i; j++) if (a[j] < m) m = a[j]; return m; }
  function connors(c) {
    var r3 = rsi(c, 3), st = [0], i, j;
    for (i = 1; i < c.length; i++) st.push(c[i] > c[i - 1] ? (st[i - 1] > 0 ? st[i - 1] + 1 : 1) : c[i] < c[i - 1] ? (st[i - 1] < 0 ? st[i - 1] - 1 : -1) : 0);
    var rs = rsi(st, 2), o = new Array(c.length).fill(NaN);
    for (i = 101; i < c.length; i++) {
      var r = c[i] / c[i - 1] - 1, k = 0;
      for (j = i - 100; j < i; j++) if (c[j] / c[j - 1] - 1 < r) k++;
      o[i] = (r3[i] + rs[i] + k) / 3;
    }
    return o;
  }

  /* ---------------------------------------------------------------- rules: position (0..1) at each day's close */
  function hold(c, fn) { var p = [], on = 0, i; for (i = 0; i < c.length; i++) { on = fn(i, on); p.push(on); } return p; }
  var RULES = [
    { id: "bh", n: "Buy and hold", kind: "Reference", why: "Always invested.", fn: function (B) { return B.c.map(function () { return 1; }); } },
    { id: "gx", n: "Golden cross 50/200", kind: "Trend", why: "In while the 50-day average is above the 200-day.",
      fn: function (B) { var a = sma(B.c, 50), b = sma(B.c, 200); return B.c.map(function (_, i) { return a[i] > b[i] ? 1 : 0; }); } },
    { id: "a200", n: "Above the 200-day average", kind: "Trend", why: "In while the close is above its 200-day average.",
      fn: function (B) { var a = sma(B.c, 200); return B.c.map(function (x, i) { return x > a[i] ? 1 : 0; }); } },
    { id: "faber", n: "10-month average (Faber)", kind: "Trend", why: "Checked at each month end: in while the month closed above its 10-month average.",
      fn: function (B) {
        var me = [], i, p = [], on = 0;
        for (i = 0; i < B.t.length; i++) { var m = new Date(B.t[i] * 1000).getUTCMonth(), m2 = i + 1 < B.t.length ? new Date(B.t[i + 1] * 1000).getUTCMonth() : -1; if (m !== m2) me.push(i); }
        var mc = me.map(function (k) { return B.c[k]; }), ms = sma(mc, 10), at = {};
        me.forEach(function (k, j) { at[k] = num(ms[j]) ? (mc[j] > ms[j] ? 1 : 0) : null; });
        for (i = 0; i < B.c.length; i++) { if (at[i] != null) on = at[i]; p.push(on); }
        return p;
      } },
    { id: "don", n: "Donchian 55/20 (Turtle)", kind: "Breakout", why: "Buy a close above the 55-day high, sell a close below the 20-day low.",
      fn: function (B) { return hold(B.c, function (i, on) { if (i < 56) return 0; var hi = rollMax(B.c, 55, i - 1), lo = rollMin(B.c, 20, i - 1); return on ? (B.c[i] < lo ? 0 : 1) : (B.c[i] > hi ? 1 : 0); }); } },
    { id: "st", n: "Supertrend 10, 3", kind: "Trend", why: "In while the close is above the ATR trailing line.",
      fn: function (B) {
        var a = atr(B.h, B.l, B.c, 10), up = NaN, dn = NaN, tr = 1, p = [], i;
        for (i = 0; i < B.c.length; i++) {
          if (!num(a[i])) { p.push(0); continue; }
          var m = (B.h[i] + B.l[i]) / 2, u = m - 3 * a[i], d = m + 3 * a[i];
          up = num(up) && B.c[i - 1] > up ? Math.max(u, up) : u;
          dn = num(dn) && B.c[i - 1] < dn ? Math.min(d, dn) : d;
          if (tr === 1 && B.c[i] < up) tr = -1; else if (tr === -1 && B.c[i] > dn) tr = 1;
          p.push(tr === 1 ? 1 : 0);
        }
        return p;
      } },
    { id: "sar", n: "Parabolic SAR", kind: "Trend", why: "In while price is above the stop-and-reverse dots (0.02, 0.2).",
      fn: function (B) {
        var p = [0], up = true, sar = B.l[0], ep = B.h[0], af = 0.02, i;
        for (i = 1; i < B.c.length; i++) {
          sar = sar + af * (ep - sar);
          if (up) { sar = Math.min(sar, B.l[i - 1], i > 1 ? B.l[i - 2] : B.l[i - 1]); if (B.l[i] < sar) { up = false; sar = ep; ep = B.l[i]; af = 0.02; } else if (B.h[i] > ep) { ep = B.h[i]; af = Math.min(0.2, af + 0.02); } }
          else { sar = Math.max(sar, B.h[i - 1], i > 1 ? B.h[i - 2] : B.h[i - 1]); if (B.h[i] > sar) { up = true; sar = ep; ep = B.h[i]; af = 0.02; } else if (B.l[i] < ep) { ep = B.l[i]; af = Math.min(0.2, af + 0.02); } }
          p.push(up ? 1 : 0);
        }
        return p;
      } },
    { id: "macd", n: "MACD above signal", kind: "Momentum", why: "In while MACD (12, 26) is above its 9-day signal line.",
      fn: function (B) { var f = ema(B.c, 12), s = ema(B.c, 26), m = f.map(function (x, i) { return x - s[i]; }), g = ema(m, 9); return B.c.map(function (_, i) { return i > 35 && m[i] > g[i] ? 1 : 0; }); } },
    { id: "ema", n: "EMA 9/21 cross", kind: "Trend", why: "In while the 9-day average is above the 21-day.",
      fn: function (B) { var a = ema(B.c, 9), b = ema(B.c, 21); return B.c.map(function (_, i) { return i > 21 && a[i] > b[i] ? 1 : 0; }); } },
    { id: "ich", n: "Ichimoku cloud", kind: "Trend", why: "In while the close is above both edges of the cloud (9, 26, 52).",
      fn: function (B) {
        return B.c.map(function (x, i) {
          if (i < 78) return 0; var k = i - 26;
          var tk = (rollMax(B.h, 9, k) + rollMin(B.l, 9, k)) / 2, kj = (rollMax(B.h, 26, k) + rollMin(B.l, 26, k)) / 2, sa = (tk + kj) / 2, sb = (rollMax(B.h, 52, k) + rollMin(B.l, 52, k)) / 2;
          return x > Math.max(sa, sb) ? 1 : 0;
        });
      } },
    { id: "mom", n: "12-1 month momentum", kind: "Momentum", why: "In while the return from 12 months to 1 month ago is positive.",
      fn: function (B) { return B.c.map(function (_, i) { return i >= 252 && B.c[i - 21] / B.c[i - 252] > 1 ? 1 : 0; }); } },
    { id: "rsi2", n: "RSI 2 dip buying (Connors)", kind: "Reversal", why: "Buy when RSI(2) is under 10 above the 200-day average; sell when the close tops its 5-day average.",
      fn: function (B) { var r = rsi(B.c, 2), a = sma(B.c, 200), f = sma(B.c, 5); return hold(B.c, function (i, on) { return on ? (B.c[i] > f[i] ? 0 : 1) : (r[i] < 10 && B.c[i] > a[i] ? 1 : 0); }); } },
    { id: "crsi", n: "Connors RSI washout, hold a month", kind: "Reversal", why: "Buy when Connors RSI is under 10 (the one reversal tool here that beat luck since 1996); hold 21 days.",
      fn: function (B) { var r = connors(B.c), left = 0; return B.c.map(function (_, i) { if (r[i] < 10) left = 21; else if (left > 0) left--; return left > 0 ? 1 : 0; }); } },
    { id: "bbmr", n: "Bollinger dip buying", kind: "Reversal", why: "Buy a close below the lower band (20, 2); sell at the middle line.",
      fn: function (B) {
        var m = sma(B.c, 20), sd = B.c.map(function (_, i) { if (i < 19) return NaN; var s = 0, j; for (j = i - 19; j <= i; j++) s += (B.c[j] - m[i]) * (B.c[j] - m[i]); return Math.sqrt(s / 20); });
        return hold(B.c, function (i, on) { if (!num(sd[i])) return 0; return on ? (B.c[i] > m[i] ? 0 : 1) : (B.c[i] < m[i] - 2 * sd[i] ? 1 : 0); });
      } },
    { id: "vt", n: "Volatility target 15%", kind: "Risk", why: "Always in, sized so the last 20 days' swings come to 15% a year (never above fully invested).",
      fn: function (B) {
        return B.c.map(function (_, i) {
          if (i < 21) return 1; var s = 0, q = 0, j; for (j = i - 19; j <= i; j++) { var r = Math.log(B.c[j] / B.c[j - 1]); s += r; q += r * r; }
          var v = Math.sqrt(Math.max(0, q / 20 - (s / 20) * (s / 20)) * 252); return v > 0 ? Math.min(1, 0.15 / v) : 1;
        });
      } },
    { id: "a200vt", n: "Above 200-day, volatility sized", kind: "Risk", why: "The 200-day rule and the 15% volatility size together.",
      fn: function (B) { var a = RULE.a200.fn(B), v = RULE.vt.fn(B); return a.map(function (x, i) { return x * v[i]; }); } },
    { id: "bmco", n: "McClellan washout, hold 3 months", kind: "Breadth", needs: "breadth", why: "Buy when the S&P 500's McClellan oscillator turns back up through -80 (a tested bottom signal); hold 63 days.",
      fn: function (B, X) { return holdFor(X.sigMco, 63); } },
    { id: "bp200", n: "200-day breadth washout, hold 3 months", kind: "Breadth", needs: "breadth", why: "Buy when the share of S&P 500 members above their 200-day average climbs back above 15% (tested, 10 times since 1998); hold 63 days.",
      fn: function (B, X) { return holdFor(X.sigP200, 63); } }
  ];
  function holdFor(sig, n) { var left = 0; return sig.map(function (x) { if (x) left = n; else if (left > 0) left--; return left > 0 ? 1 : 0; }); }
  var RULE = {}; RULES.forEach(function (r) { RULE[r.id] = r; });

  /* ---------------------------------------------------------------- scoring */
  function toBars(d) {
    var B = { t: [], o: [], h: [], l: [], c: [] };
    (d || []).forEach(function (b) {
      if (!b || !num(b.time) || !num(b.close) || b.close <= 0) return;   /* X (breadth) is built on toBars(d) too, so both stay aligned */
      var hi = num(b.high) ? b.high : b.close, lo = num(b.low) ? b.low : b.close;
      B.t.push(b.time); B.o.push(num(b.open) ? b.open : b.close); B.h.push(hi); B.l.push(lo); B.c.push(b.close);
    });
    return B;
  }
  function stats(B, pos, from, to) {
    var eq = 1, peak = 1, dd = 0, rets = [], i, chg = 0, inmkt = 0, n = 0, years = {}, curve = [];
    var y0 = null;
    for (i = from; i < to; i++) {
      var p = num(pos[i]) ? pos[i] : 0, prev = i > from && num(pos[i - 1]) ? pos[i - 1] : 0;
      var cost = Math.abs(p - prev) * FEE;
      if (p > prev + 1e-9 && prev < 1e-9) chg++;
      var r = p * (B.c[i + 1] / B.c[i] - 1) - cost;
      eq *= 1 + r; rets.push(r); inmkt += p; n++;
      if (eq > peak) peak = eq; var d = eq / peak - 1; if (d < dd) dd = d;
      var y = new Date(B.t[i + 1] * 1000).getUTCFullYear();
      if (y !== y0) { years[y] = years[y] || { start: eq / (1 + r) }; y0 = y; }
      years[y].end = eq;
      if (i % 5 === 0 || i === to - 1) curve.push([B.t[i + 1], eq]);
    }
    if (!n) return null;
    var yrs = (B.t[to] - B.t[from]) / (365.25 * 86400);
    var m = rets.reduce(function (a, b) { return a + b; }, 0) / n, v = Math.sqrt(rets.reduce(function (a, b) { return a + (b - m) * (b - m); }, 0) / Math.max(1, n - 1));
    var cagr = yrs > 0 ? Math.pow(eq, 1 / yrs) - 1 : NaN, worstYear = null;
    Object.keys(years).forEach(function (y) { var g = years[y].end / years[y].start - 1; if (worstYear == null || g < worstYear.g) worstYear = { y: +y, g: g }; });
    return { total: eq - 1, cagr: cagr, vol: v * Math.sqrt(252), sharpe: v > 0 ? m / v * Math.sqrt(252) : NaN, dd: dd,
      mar: dd < 0 ? cagr / -dd : NaN, exposure: inmkt / n, trades: chg, worstYear: worstYear, years: yrs, curve: curve };
  }
  /* years: how far back (0 = all the bars). Returns rows ranked by mar, buy and hold included as a reference row. */
  function rank(d, years, ids, X) {
    var B = toBars(d), L = B.c.length;
    if (L < 300) return { error: "needs at least 300 daily bars, has " + L };
    var warm = 260, from = warm;
    if (years) { var cut = B.t[L - 1] - years * 365.25 * 86400, i; for (i = warm; i < L - 1; i++) if (B.t[i] >= cut) { from = i; break; } }
    var to = L - 1, mid = from + Math.floor((to - from) / 2);
    var rows = (ids ? RULES.filter(function (r) { return ids.indexOf(r.id) >= 0; }) : RULES).map(function (r) {
      if (r.needs === "breadth" && !(X && X.sigMco && X.sigMco.length === L)) return null;
      var pos; try { pos = r.fn(B, X); } catch (e) { return null; }
      /* a breadth rule is judged only where the breadth history exists (from 1998), against holding over the same days */
      var f = r.needs === "breadth" ? Math.max(from, X.from || from) : from, m = f + Math.floor((to - f) / 2);
      var s = stats(B, pos, f, to); if (!s) return null;
      var a = stats(B, pos, f, m), b = stats(B, pos, m, to);
      var row = { id: r.id, n: r.n, kind: r.kind, why: r.why, s: s, h1: a, h2: b, now: num(pos[L - 1]) ? pos[L - 1] : 0 };
      if (f !== from) { var ones = B.c.map(function () { return 1; }); row.since = B.t[f]; row.ref1 = stats(B, ones, f, m); row.ref2 = stats(B, ones, m, to); }
      return row;
    }).filter(Boolean);
    var bh = rows.filter(function (r) { return r.id === "bh"; })[0];
    rows.forEach(function (r) {
      var r1 = r.ref1 || (bh && bh.h1), r2 = r.ref2 || (bh && bh.h2);
      r.beat = bh && r.id !== "bh" && r.h1 && r.h2 && r1 && r2 ? (r.h1.sharpe > r1.sharpe && r.h2.sharpe > r2.sharpe) : null;
    });
    rows.sort(function (x, y) { return (num(y.s.mar) ? y.s.mar : -9) - (num(x.s.mar) ? x.s.mar : -9); });
    return { from: B.t[from], to: B.t[to], mid: B.t[mid], rows: rows, bh: bh };
  }
  /* ---------------------------------------------------------------- scoring model (Bloomberg STDY / TSIG / BT) */
  function sign(x) { return x > 0 ? 1 : x < 0 ? -1 : 0; }
  var STUDIES = [
    { id: "t200", n: "Price vs 200-day average", fn: function (B) { var a = sma(B.c, 200); return B.c.map(function (x, i) { return num(a[i]) ? sign(x - a[i]) : 0; }); } },
    { id: "gx", n: "50-day vs 200-day average", fn: function (B) { var a = sma(B.c, 50), b = sma(B.c, 200); return B.c.map(function (_, i) { return num(b[i]) ? sign(a[i] - b[i]) : 0; }); } },
    { id: "mom", n: "12-1 month momentum", fn: function (B) { return B.c.map(function (_, i) { return i >= 252 ? sign(B.c[i - 21] / B.c[i - 252] - 1) : 0; }); } },
    { id: "macd", n: "MACD vs its signal", fn: function (B) { var f = ema(B.c, 12), s = ema(B.c, 26), m = f.map(function (x, i) { return x - s[i]; }), g = ema(m, 9); return B.c.map(function (_, i) { return i > 35 ? sign(m[i] - g[i]) : 0; }); } },
    { id: "rsi", n: "RSI 14 above or below 50", fn: function (B) { var r = rsi(B.c, 14); return r.map(function (x) { return num(x) ? sign(x - 50) : 0; }); } },
    { id: "st", n: "Supertrend direction", fn: function (B) { return RULE.st.fn(B).map(function (x, i) { return i > 10 ? (x ? 1 : -1) : 0; }); } },
    { id: "ich", n: "Ichimoku cloud", fn: function (B) { return RULE.ich.fn(B).map(function (x, i) { return i >= 78 ? (x ? 1 : -1) : 0; }); } },
    { id: "don", n: "Donchian 55-day channel half", fn: function (B) { return B.c.map(function (x, i) { if (i < 55) return 0; var hi = rollMax(B.c, 55, i), lo = rollMin(B.c, 55, i); return sign(x - (hi + lo) / 2); }); } },
    { id: "crsi", n: "Connors RSI washout (+1 for a month after)", fn: function (B) { return RULE.crsi.fn(B); } },
    { id: "bb", n: "Bollinger stretch (+1 below the band, -1 above)", fn: function (B) {
      var m = sma(B.c, 20); return B.c.map(function (x, i) { if (i < 19) return 0; var s = 0, j; for (j = i - 19; j <= i; j++) s += (B.c[j] - m[i]) * (B.c[j] - m[i]); var sd = Math.sqrt(s / 20); return x < m[i] - 2 * sd ? 1 : x > m[i] + 2 * sd ? -1 : 0; }); } },
    { id: "vol", n: "Calm market (+1 when 20-day swings are under their 1-year median)", fn: function (B) {
      var v = B.c.map(function (_, i) { if (i < 21) return NaN; var s = 0, q = 0, j; for (j = i - 19; j <= i; j++) { var r = Math.log(B.c[j] / B.c[j - 1]); s += r; q += r * r; } return Math.sqrt(Math.max(0, q / 20 - (s / 20) * (s / 20))); });
      return v.map(function (x, i) { if (i < 272 || !num(x)) return 0; var w = v.slice(i - 251, i + 1).filter(num).sort(function (a, b) { return a - b; }); return sign(w[w.length >> 1] - x); }); } },
    { id: "bmco", n: "Breadth: McClellan oscillator above or below 0", needs: "breadth", fn: function (B, X) { return X.mco.map(function (x) { return num(x) ? sign(x) : 0; }); } },
    { id: "bp200", n: "Breadth: S&P 500 members above their 200-day, over or under half", needs: "breadth", fn: function (B, X) { return X.p200.map(function (x) { return num(x) ? sign(x - 50) : 0; }); } },
    { id: "bwash", n: "Breadth washouts (+1 for 3 months after either tested signal)", needs: "breadth", fn: function (B, X) { var a = holdFor(X.sigMco, 63), b = holdFor(X.sigP200, 63); return a.map(function (x, i) { return x || b[i] ? 1 : 0; }); } }
  ];
  var STUDY = {}; STUDIES.forEach(function (s) { STUDY[s.id] = s; });
  function sharpeOf(B, pos, from, to, shift) {
    var n = to - from, s = 0, q = 0, k;
    for (k = 0; k < n; k++) {
      var i = from + k, j = from + ((k + shift) % n), p = num(pos[j]) ? pos[j] : 0, pj = from + ((k + shift - 1 + n) % n), pp = k ? (num(pos[pj]) ? pos[pj] : 0) : 0;
      var r = p * (B.c[i + 1] / B.c[i] - 1) - Math.abs(p - pp) * FEE; s += r; q += r * r;
    }
    var m = s / n, v = Math.sqrt(Math.max(0, q / n - m * m)); return v > 0 ? m / v * Math.sqrt(252) : 0;
  }
  /* picks: study ids; level: invested while score >= level (score -100..100); years: 0 = all. seed makes the luck test repeatable. */
  function model(d, picks, level, years, X, seed) {
    var B = toBars(d), L = B.c.length;
    if (L < 300) return { error: "needs at least 300 daily bars, has " + L };
    var use = (picks || []).map(function (id) { return STUDY[id]; }).filter(function (s) { return s && (!s.needs || (X && X.mco && X.mco.length === L)); });
    if (!use.length) return { error: "pick at least one study" };
    var votes = use.map(function (s) { return s.fn(B, X); }), score = [], pos = [], i, k;
    for (i = 0; i < L; i++) { var t = 0; for (k = 0; k < votes.length; k++) t += votes[k][i] || 0; score.push(t / votes.length * 100); pos.push(score[i] >= level - 1e-9 ? 1 : 0); }
    var warm = 260, from = warm;
    if (years) { var cut = B.t[L - 1] - years * 365.25 * 86400; for (i = warm; i < L - 1; i++) if (B.t[i] >= cut) { from = i; break; } }
    if (use.some(function (x) { return x.needs; }) && X.from) from = Math.max(from, X.from);   /* breadth studies: only where breadth exists */
    if (from >= L - 60) return { error: "too little history for these studies" };
    var to = L - 1, mid = from + Math.floor((to - from) / 2), ones = B.c.map(function () { return 1; });
    var s = stats(B, pos, from, to), bh = stats(B, ones, from, to);
    var h1 = stats(B, pos, from, mid), h2 = stats(B, pos, mid, to), b1 = stats(B, ones, from, mid), b2 = stats(B, ones, mid, to);
    var own = sharpeOf(B, pos, from, to, 0), rs = seed || 7, better = 0, tries = 300, n = to - from;
    function rnd() { rs = (rs * 1103515245 + 12345) % 2147483648; return rs / 2147483648; }
    for (k = 0; k < tries; k++) { var sh = 21 + Math.floor(rnd() * Math.max(1, n - 42)); if (sharpeOf(B, pos, from, to, sh) >= own) better++; }
    return { from: B.t[from], to: B.t[to], studies: use.map(function (x) { return x.id; }), level: level, score: score, pos: pos, t: B.t,
      s: s, bh: bh, h1: h1, h2: h2, b1: b1, b2: b2, beat: !!(h1 && h2 && b1 && b2 && h1.sharpe > b1.sharpe && h2.sharpe > b2.sharpe),
      luck: better / tries, now: score[L - 1], inNow: pos[L - 1] };
  }
  /* breadth arrays on the bars toBars(d) keeps, from jh-chart-breadth.js's calc and mapBars */
  function breadthOn(d, C, mapBars) {
    var B = toBars(d), bars = B.t.map(function (t) { return { time: t }; }), map = mapBars(bars, C), L = bars.length;
    var X = { mco: [], p200: [], sigMco: new Array(L).fill(false), sigP200: new Array(L).fill(false) }, k;
    for (k = 0; k < L; k++) { var j = map[k]; X.mco.push(j >= 0 ? C.xbmco.v[j] : NaN); X.p200.push(j >= 0 ? C.xbp200.v[j] : NaN); }
    function place(list, arr) { var k2 = 0; list.forEach(function (sj) { while (k2 < L && map[k2] < sj) k2++; if (k2 < L && (k2 === 0 || map[k2 - 1] < sj)) arr[k2] = true; }); }
    place(C.sig.xbmco || [], X.sigMco); place(C.sig.xbp200 || [], X.sigP200);
    for (k = 0; k < L; k++) if (map[k] >= 200) { X.from = k; break; }     /* 200 breadth days in: the 200-day share and the oscillator are settled */
    return X;
  }
  return { VERSION: VERSION, RULES: RULES, STUDIES: STUDIES, rank: rank, model: model, breadthOn: breadthOn, stats: stats, toBars: toBars,
    math: { sma: sma, ema: ema, rsi: rsi, atr: atr, connors: connors } };
});
