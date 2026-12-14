/* jh-chart-dock-tech.js -- jh-reskin-skip (keeps the chart's own green and red) -- the Technical tab beside Visuals in the chart's bottom desk.

   Khalid (Dec 14 2026, 16:38 UTC): "Next to visuals you should add : Technical: its should first show trend in 3M , 1M, 1 week, 1 day. Start from
   big time frame to small. 3M is the ebst to Identify trend. Basically whether trend is ascending, descending or sideways. 2 stock on regards to
   its 300 ma, 250ma, 200 ma, 100 ma , 50 ma, 20 ma 9 ma. RS line rollover ... 3M support and resistance. Macd, RSI, volatility, candle spread
   whether big or tight. How much did price run up from its lows or dump from its highs. Different Moving averages slopes. Whther the stock is in
   accumulation , distribution, or sideways. Analyze its volume. Look for double top, double bottom, head and shoulders , inverse head and
   shoulders patterns. In regards to weekly sma 10/40. Fib Retracement and Fib Extension. Analyze technicals for stock according to wyckoff and
   livermore. Identify Climax , spring, upthrust Bollinger bands tightness.Do the same for its industry etf and its industry leaders. All all the
   other important technical for the stocks"

   Everything here is computed from the same full-history daily bars the chart draws (jhKlines), so it covers the whole record. The sections run
   in his order. The RS rollover rule is the one the chart's RS pane uses; the Wyckoff events add the chart's own volume event scan
   (jhVolEventTable) and the bottom engine's board (data/bottom.json) to the springs, upthrusts and climaxes found here. The charts are the
   interactive ones from Visuals (hover, drag to zoom, double-click for full screen); they hold the whole history and open on the last year. */
(function (root) {
  "use strict";
  var doc = root.document;
  var UP = "#089981", DN = "#f23645", AMB = "#F0B429", GREY = "#8a836f", MUT = "#6a6455", BLUE = "#4ea1ff", PXC = "#d1d4dc";
  var DASH = "—", MINUS = "−";
  function fin(v) { return typeof v === "number" && isFinite(v); }

  // ------------------------------------------------------------------ indicator math (pure; exported for the tests)
  function sma(a, n) {
    var out = new Array(a.length).fill(null), s = 0, c = 0;
    for (var i = 0; i < a.length; i++) {
      s += a[i]; c++;
      if (i >= n) s -= a[i - n];
      if (i >= n - 1) out[i] = s / n;
    }
    return out;
  }
  function ema(a, n) {
    var out = new Array(a.length).fill(null), k = 2 / (n + 1), s = 0;
    for (var i = 0; i < a.length; i++) {
      if (i < n - 1) { s += a[i]; continue; }
      if (i === n - 1) { s += a[i]; out[i] = s / n; continue; }
      out[i] = a[i] * k + out[i - 1] * (1 - k);
    }
    return out;
  }
  function emaOf(a, n) { // EMA over a series that starts with nulls
    var start = a.findIndex(function (v) { return v != null; }), out = new Array(a.length).fill(null);
    if (start < 0) return out;
    var e = ema(a.slice(start), n);
    for (var i = 0; i < e.length; i++) out[start + i] = e[i];
    return out;
  }
  function rsi(cl, n) {
    n = n || 14;
    var out = new Array(cl.length).fill(null), g = 0, l = 0;
    for (var i = 1; i < cl.length; i++) {
      var ch = cl[i] - cl[i - 1], up = ch > 0 ? ch : 0, dn = ch < 0 ? -ch : 0;
      if (i <= n) { g += up; l += dn; if (i === n) { g /= n; l /= n; out[i] = l === 0 ? 100 : 100 - 100 / (1 + g / l); } continue; }
      g = (g * (n - 1) + up) / n; l = (l * (n - 1) + dn) / n;
      out[i] = l === 0 ? 100 : 100 - 100 / (1 + g / l);
    }
    return out;
  }
  function trueRange(b, i) { return i ? Math.max(b[i].high - b[i].low, Math.abs(b[i].high - b[i - 1].close), Math.abs(b[i].low - b[i - 1].close)) : b[i].high - b[i].low; }
  function atr(b, n) {
    n = n || 14;
    var out = new Array(b.length).fill(null), s = 0;
    for (var i = 0; i < b.length; i++) {
      var tr = trueRange(b, i);
      if (i < n) { s += tr; if (i === n - 1) out[i] = s / n; continue; }
      out[i] = (out[i - 1] * (n - 1) + tr) / n;
    }
    return out;
  }
  /* Daily bars into weekly (weeks start Monday), monthly or 3-month bars. */
  function resample(b, unit) {
    var out = [], key = null, cur = null;
    b.forEach(function (x) {
      var dt = new Date(x.time * 1000), k;
      if (unit === "W") k = Math.floor((Math.floor(x.time / 86400) + 3) / 7);
      else if (unit === "M") k = dt.getUTCFullYear() * 12 + dt.getUTCMonth();
      else k = dt.getUTCFullYear() * 4 + Math.floor(dt.getUTCMonth() / 3);
      if (k !== key) { key = k; cur = { time: x.time, open: x.open, high: x.high, low: x.low, close: x.close, volume: x.volume || 0, end: x.time }; out.push(cur); return; }
      if (x.high > cur.high) cur.high = x.high;
      if (x.low < cur.low) cur.low = x.low;
      cur.close = x.close; cur.volume += x.volume || 0; cur.end = x.time;
    });
    return out;
  }
  /* Swing highs and lows: a bar whose high (low) is the highest (lowest) of the k bars either side. */
  function pivots(b, k, from) {
    var hi = [], lo = [], i0 = Math.max(k, from || 0);
    for (var i = i0; i < b.length - k; i++) {
      var h = true, l = true;
      for (var j = i - k; j <= i + k; j++) {
        if (j === i) continue;
        if (b[j].high > b[i].high || (j > i && b[j].high === b[i].high)) h = false;
        if (b[j].low < b[i].low || (j > i && b[j].low === b[i].low)) l = false;
      }
      if (h) hi.push({ i: i, v: b[i].high, time: b[i].time });
      if (l) lo.push({ i: i, v: b[i].low, time: b[i].time });
    }
    return { hi: hi, lo: lo };
  }
  /* The trend of the last n bars of one time frame: ascending, descending or sideways.
     The move is measured against the bars' own noise (z = log move / (sd of bar moves x sqrt(bars))), and the swing structure
     (higher highs and higher lows, or lower highs and lower lows) has the casting vote. */
  function trendOf(b, n, k) {
    if (!b || b.length < 4) return null;
    var s = b.slice(-Math.min(n, b.length)), m = s.length;
    var r = [];
    for (var i = 1; i < m; i++) r.push(Math.log(s[i].close / s[i - 1].close));
    var mu = r.reduce(function (a, v) { return a + v; }, 0) / r.length;
    var sd = Math.sqrt(r.reduce(function (a, v) { return a + (v - mu) * (v - mu); }, 0) / Math.max(1, r.length - 1)) || 1e-9;
    var move = Math.log(s[m - 1].close / s[0].close), z = move / (sd * Math.sqrt(m - 1));
    var p = pivots(s, k || 1), struct = "mixed";
    if (p.hi.length >= 2 && p.lo.length >= 2) {
      var hh = p.hi[p.hi.length - 1].v > p.hi[p.hi.length - 2].v, hl = p.lo[p.lo.length - 1].v > p.lo[p.lo.length - 2].v;
      struct = hh && hl ? "up" : !hh && !hl ? "down" : "mixed";
    } else {
      var h = Math.floor(m / 2), a = s.slice(0, h), c = s.slice(h);
      var mx = function (x, f) { return Math.max.apply(null, x.map(f)); }, mn = function (x, f) { return Math.min.apply(null, x.map(f)); };
      var up2 = mx(c, function (x) { return x.high; }) > mx(a, function (x) { return x.high; }) && mn(c, function (x) { return x.low; }) > mn(a, function (x) { return x.low; });
      var dn2 = mx(c, function (x) { return x.high; }) < mx(a, function (x) { return x.high; }) && mn(c, function (x) { return x.low; }) < mn(a, function (x) { return x.low; });
      struct = up2 ? "up" : dn2 ? "down" : "mixed";
    }
    var dir = (z >= 0.6 && struct !== "down") || (struct === "up" && z > 0.2) ? "Ascending" :
      (z <= -0.6 && struct !== "up") || (struct === "down" && z < -0.2) ? "Descending" : "Sideways";
    return { dir: dir, z: z, chg: s[m - 1].close / s[0].close - 1, struct: struct, n: m, from: s[0].time, to: s[m - 1].time };
  }
  /* How long the stock has been in its present trend on one time frame (his Dec 14 17:19 UTC ask: "Pumping for 3 weeks, dumping for 70 days").
     Walk back one bar at a time, reading the trend of the n bars ending there, while it reads the same as now (one odd bar is forgiven).
     The trend started at the extreme that began it: the lowest daily low (ascending) or highest daily high (descending) inside the first window
     that read that way; a sideways stretch starts at the top or bottom that ended the trend before it. */
  function trendAge(b, n, k, d, cap) {
    if (!b || b.length < 4 || !d || !d.length) return null;
    var dir = (trendOf(b, n, k) || {}).dir; if (!dir) return null;
    var e = b.length - 1, first = e, miss = 0, stop = Math.max(3, b.length - (cap || b.length)), prev = null;
    for (var i = e - 1; i >= stop; i--) {
      var t = trendOf(b.slice(Math.max(0, i + 1 - n), i + 1), n, k);
      if (!t) break;
      if (t.dir === dir) { first = i; miss = 0; continue; }
      if (++miss > 1) { prev = t.dir; break; }
    }
    if (prev == null && first - 1 >= stop) { var tp = trendOf(b.slice(Math.max(0, first - n), first), n, k); prev = tp ? tp.dir : null; }
    var a0 = b[Math.max(0, first - n + 1)].time, a1 = b[first].end || b[first].time, want = dir === "Ascending" ? "low" : dir === "Descending" ? "high" : prev === "Ascending" ? "high" : prev === "Descending" ? "low" : null;
    var st = null;
    if (want) {
      for (var j = 0; j < d.length; j++) {
        var x = d[j]; if (x.time < a0 || x.time > a1) continue;
        if (!st || (want === "low" ? x.low < st.low : x.high > st.high)) st = x;
      }
    }
    var t0 = st ? st.time : b[first].time, t1 = d[d.length - 1].time;
    return { dir: dir, from: t0, to: t1, days: Math.max(0, Math.round((t1 - t0) / 86400)), text: spanText(t0, t1), longer: first <= stop && stop > 3, prev: prev };
  }
  /* "2 months 10 days" when it is a month or more, otherwise "12 days" (his wording rule). */
  function spanText(t0, t1) {
    var a = new Date(t0 * 1000), b = new Date(t1 * 1000);
    var mo = (b.getUTCFullYear() - a.getUTCFullYear()) * 12 + b.getUTCMonth() - a.getUTCMonth();
    if (b.getUTCDate() < a.getUTCDate()) mo--;
    var days = Math.max(0, Math.round((t1 - t0) / 86400));
    if (mo < 1) return days + (days === 1 ? " day" : " days");
    var m2 = new Date(Date.UTC(a.getUTCFullYear(), a.getUTCMonth() + mo, 1)), lastDay = new Date(Date.UTC(m2.getUTCFullYear(), m2.getUTCMonth() + 1, 0)).getUTCDate();
    m2.setUTCDate(Math.min(a.getUTCDate(), lastDay));
    var rd = Math.max(0, Math.round((t1 * 1000 - m2.getTime()) / 864e5));
    var y = Math.floor(mo / 12), mm = mo % 12, parts = [];
    if (y) parts.push(y + (y === 1 ? " year" : " years"));
    if (mm) parts.push(mm + (mm === 1 ? " month" : " months"));
    if (rd) parts.push(rd + (rd === 1 ? " day" : " days"));
    return parts.join(" ") || "0 days";
  }
  function last(a) { for (var i = a.length - 1; i >= 0; i--) if (a[i] != null) return a[i]; return null; }
  function at(a, back) { var i = a.length - 1 - back; return i >= 0 ? a[i] : null; }
  function retBack(d, days) { // close now against the close on or before `days` calendar days ago
    var t = d[d.length - 1].time - days * 86400;
    for (var i = d.length - 1; i >= 0; i--) if (d[i].time <= t) return d[d.length - 1].close / d[i].close - 1;
    return null;
  }
  function yearAgo(d, spy) { // the close a year ago (on or before that day) and the change since, his first line
    var n = d.length, t = d[n - 1].time - 365 * 86400, i = n - 1;
    while (i > 0 && d[i].time > t) i--;
    if (d[i].time > t) return { chg: null, short: true, from: d[0].close, time: d[0].time };
    var sp = spy && spy.length > 1 ? retBack(spy, 365) : null, c = d[n - 1].close / d[i].close - 1;
    return { chg: c, from: d[i].close, time: d[i].time, spy: sp, vs: fin(sp) ? (1 + c) / (1 + sp) - 1 : null };
  }
  function ymd(t) { return new Date(t * 1000).toISOString().slice(0, 10); }

  // ------------------------------------------------------------------ the reads
  var MAS = [300, 250, 200, 100, 50, 20, 9];
  function slopeOf(a, back) { var x = last(a), y = at(a, back); return fin(x) && fin(y) && y ? x / y - 1 : null; }
  function slopeWord(s) { return !fin(s) ? DASH : s > 0.0025 ? "rising" : s < -0.0025 ? "falling" : "flat"; }
  function maTable(d) {
    var cl = d.map(function (x) { return x.close; }), c = cl[cl.length - 1];
    var rows = MAS.map(function (n) {
      if (cl.length < n) return { n: n, v: null };
      var a = sma(cl, n), v = last(a), side = c >= v ? 1 : -1, days = 0;
      for (var i = cl.length - 1; i >= n - 1; i--) { if ((cl[i] >= a[i] ? 1 : -1) !== side) break; days++; }
      return { n: n, v: v, dist: c / v - 1, s5: slopeOf(a, 5), s20: slopeOf(a, 20), above: side > 0, days: days, series: a };
    });
    var have = rows.filter(function (r) { return fin(r.v); }), bull = have.length >= 3, bear = have.length >= 3;
    for (var i = 1; i < have.length; i++) { if (!(have[i].v > have[i - 1].v)) bull = false; if (!(have[i].v < have[i - 1].v)) bear = false; }
    // rows run 300 .. 9, so a bullish stack has each shorter average above the longer one
    return { rows: rows, cross: goldenDeath(d, cl), stack: bull ? "bull" : bear ? "bear" : "mixed", above: have.filter(function (r) { return r.above; }).length, of: have.length };
  }
  /* Khalid (Dec 14 2026, 16:52 UTC): "Golden/ Death Cross". The 50-day crossing over (golden) or under (death) the 200-day: the last one, its
     date, how long ago, and every one in the last 5 years. */
  function goldenDeath(d, cl) {
    var n = cl.length;
    if (n < 201) return null;
    var a = sma(cl, 50), b = sma(cl, 200), all = [];
    for (var i = 200; i < n; i++) if ((a[i] > b[i]) !== (a[i - 1] > b[i - 1])) all.push({ golden: a[i] > b[i], time: d[i].time, ago: n - 1 - i, px: cl[i] });
    var lastX = all[all.length - 1] || null, five = d[n - 1].time - 5 * 365.25 * 86400;
    if (lastX) lastX.since = cl[n - 1] / lastX.px - 1;
    return { last: lastX, recent: all.filter(function (x) { return x.time >= five; }).reverse(), golden: a[n - 1] > b[n - 1], gap: a[n - 1] / b[n - 1] - 1, m50: a[n - 1], m200: b[n - 1] };
  }
  /* RS line = price / S&P 500, and the chart's rollover rule: price within 5% of its 63-day high while the RS line is 2% or more under its
     63-day peak, that peak at least 5 days back, and RS below where it was 5 days ago. */
  function rsSeries(d, spy) {
    if (!spy || spy.length < 30) return null;
    var m = {}; spy.forEach(function (x) { m[Math.floor(x.time / 86400)] = x.close; });
    var out = [], lastS = null;
    d.forEach(function (x) { var s = m[Math.floor(x.time / 86400)]; if (fin(s)) lastS = s; out.push(lastS ? x.close / lastS : null); });
    return out;
  }
  function rsRead(d, spy) {
    var rs = rsSeries(d, spy);
    if (!rs) return null;
    var n = d.length, flags = [], armed = true, clear = 0;
    for (var i = 63; i < n; i++) {
      if (rs[i] == null || rs[i - 5] == null) continue;
      var ph = -Infinity, rp = -Infinity, rpi = -1;
      for (var j = i - 62; j <= i; j++) { if (d[j].high > ph) ph = d[j].high; if (rs[j] != null && rs[j] > rp) { rp = rs[j]; rpi = j; } }
      var on = d[i].close >= ph * 0.95 && rs[i] <= rp * 0.98 && i - rpi >= 5 && rs[i] < rs[i - 5];
      if (on) { if (armed) flags.push(i); armed = false; clear = 0; } else if (++clear >= 5) armed = true;
    }
    var lo1 = Infinity; for (var k = Math.max(0, n - 252); k < n; k++) lo1 = Math.min(lo1, d[k].low);
    var p63 = n > 63 ? d[n - 1].close / d[n - 64].close - 1 : null, r63 = n > 63 && rs[n - 64] ? rs[n - 1] / rs[n - 64] - 1 : null;
    var rsHi = -Infinity; for (k = Math.max(0, n - 252); k < n; k++) if (rs[k] != null) rsHi = Math.max(rsHi, rs[k]);
    var yr = d[n - 1].time - 365 * 86400;
    return {
      series: rs, flags: flags, recent: flags.filter(function (i) { return d[i].time >= yr; }).map(function (i) { return d[i].time; }),
      now: flags.length && flags[flags.length - 1] >= n - 5, run: d[n - 1].close / lo1 - 1,
      diverge: fin(p63) && fin(r63) && p63 > 0 && r63 < 0, p63: p63, r63: r63, rsNewHigh: rs[n - 1] >= rsHi * 0.999,
      s20: rs[n - 21] ? rs[n - 1] / rs[n - 21] - 1 : null
    };
  }
  /* Support and resistance in the last 3 months: swing points within 1.5% of each other are one level; more touches, stronger level. */
  function clusterLevels(pts, tol) {
    var lv = [];
    pts.slice().sort(function (a, b) { return a.v - b.v; }).forEach(function (p) {
      var g = lv[lv.length - 1];
      if (g && Math.abs(p.v / g.v - 1) <= tol) { g.pts.push(p); g.v = g.pts.reduce(function (a, x) { return a + x.v; }, 0) / g.pts.length; }
      else lv.push({ v: p.v, pts: [p] });
    });
    return lv.map(function (g) { return { v: g.v, touches: g.pts.length, last: Math.max.apply(null, g.pts.map(function (x) { return x.time; })) }; });
  }
  function srLevels(d) {
    var n = d.length, from = Math.max(0, n - 63), c = d[n - 1].close, p = pivots(d, 3, from);
    var s = d.slice(from), hi = Math.max.apply(null, s.map(function (x) { return x.high; })), lo = Math.min.apply(null, s.map(function (x) { return x.low; }));
    var pts = p.hi.concat(p.lo).concat([{ v: hi, time: s.reduce(function (a, x) { return x.high === hi ? x.time : a; }, 0) }, { v: lo, time: s.reduce(function (a, x) { return x.low === lo && !a ? x.time : a; }, 0) }]);
    var lv = clusterLevels(pts, 0.015);
    var sup = lv.filter(function (l) { return l.v < c * 0.997; }).sort(function (a, b) { return b.v - a.v; });
    var res = lv.filter(function (l) { return l.v > c * 1.003; }).sort(function (a, b) { return a.v - b.v; });
    var near = lv.filter(function (l) { return l.v >= c * 0.997 && l.v <= c * 1.003; });
    return { support: sup.slice(0, 3), resistance: res.slice(0, 3), at: near, hi: hi, lo: lo, pos: hi > lo ? (c - lo) / (hi - lo) : null };
  }
  /* Bearish divergence: price's last swing high above the one before while the indicator's is lower; bullish is the mirror at swing lows. */
  function divergence(d, ind, n) {
    var from = Math.max(0, d.length - (n || 126)), p = pivots(d, 5, from), out = null;
    var h = p.hi.filter(function (x) { return ind[x.i] != null; }), l = p.lo.filter(function (x) { return ind[x.i] != null; });
    if (h.length >= 2) { var a = h[h.length - 2], b = h[h.length - 1]; if (b.v > a.v && ind[b.i] < ind[a.i]) out = { kind: "bearish", time: b.time, i: b.i }; }
    if (l.length >= 2) { var c = l[l.length - 2], e = l[l.length - 1]; if (e.v < c.v && ind[e.i] > ind[c.i] && (!out || e.i > out.i)) out = { kind: "bullish", time: e.time, i: e.i }; }
    return out;
  }
  function macd(d) {
    var cl = d.map(function (x) { return x.close; }), e12 = ema(cl, 12), e26 = ema(cl, 26);
    var line = cl.map(function (_, i) { return e12[i] != null && e26[i] != null ? e12[i] - e26[i] : null; }), sig = emaOf(line, 9);
    var hist = line.map(function (v, i) { return v != null && sig[i] != null ? v - sig[i] : null; });
    var n = d.length, cross = null;
    for (var i = n - 1; i > 0; i--) { if (hist[i] == null || hist[i - 1] == null) break; if ((hist[i] > 0) !== (hist[i - 1] > 0)) { cross = { up: hist[i] > 0, time: d[i].time, ago: n - 1 - i }; break; } }
    return { line: line, signal: sig, hist: hist, m: last(line), s: last(sig), h: last(hist), h3: at(hist, 3), cross: cross, div: divergence(d, line) };
  }
  function rsiRead(d) {
    var r = rsi(d.map(function (x) { return x.close; }), 14), v = last(r);
    var zone = !fin(v) ? DASH : v >= 70 ? "Overbought" : v <= 30 ? "Oversold" : v >= 50 ? "Bullish range (50 to 70)" : "Bearish range (30 to 50)";
    return { series: r, v: v, zone: zone, div: divergence(d, r), v5: at(r, 5) };
  }
  function volOf(r) { var mu = r.reduce(function (a, v) { return a + v; }, 0) / r.length; return Math.sqrt(r.reduce(function (a, v) { return a + (v - mu) * (v - mu); }, 0) / Math.max(1, r.length - 1)) * Math.sqrt(252); }
  function volatility(d) {
    var r = []; for (var i = 1; i < d.length; i++) r.push(Math.log(d[i].close / d[i - 1].close));
    var v20 = r.length >= 20 ? volOf(r.slice(-20)) : null, v60 = r.length >= 60 ? volOf(r.slice(-60)) : null, v252 = r.length >= 252 ? volOf(r.slice(-252)) : null;
    var hist = []; for (var j = Math.max(20, r.length - 756); j <= r.length; j += 5) hist.push(volOf(r.slice(j - 20, j)));
    var pctl = fin(v20) && hist.length > 10 ? hist.filter(function (x) { return x <= v20; }).length / hist.length : null;
    var a = atr(d, 14), A = last(a);
    return { v20: v20, v60: v60, v252: v252, pctl: pctl, atr: A, atrPct: fin(A) ? A / d[d.length - 1].close : null };
  }
  function candleSpread(d) {
    var rg = d.map(function (x) { return x.high - x.low; }), n = d.length;
    var a10 = rg.slice(-10).reduce(function (s, v) { return s + v; }, 0) / Math.min(10, n), a100 = rg.slice(-100).reduce(function (s, v) { return s + v; }, 0) / Math.min(100, n);
    var ratio = a100 ? a10 / a100 : null, nr7 = n >= 7 && rg[n - 1] <= Math.min.apply(null, rg.slice(-7));
    var body = rg[n - 1] ? Math.abs(d[n - 1].close - d[n - 1].open) / rg[n - 1] : null;
    var closePos = rg[n - 1] ? (d[n - 1].close - d[n - 1].low) / rg[n - 1] : null;
    return { ratio: ratio, word: !fin(ratio) ? DASH : ratio >= 1.3 ? "Wide (big candles)" : ratio <= 0.75 ? "Tight (small candles)" : "Normal", nr7: nr7, body: body, closePos: closePos, todayVsAvg: a100 ? rg[n - 1] / a100 : null };
  }
  function runs(d) {
    var n = d.length, c = d[n - 1].close;
    function ext(len) { var s = d.slice(-Math.min(len, n)), lo = Infinity, hi = -Infinity, lt = 0, ht = 0; s.forEach(function (x) { if (x.low < lo) { lo = x.low; lt = x.time; } if (x.high > hi) { hi = x.high; ht = x.time; } }); return { lo: lo, hi: hi, lt: lt, ht: ht }; }
    var y = ext(252), q = ext(63), all = ext(n);
    // the biggest run up and the biggest fall within the last year, low to high and high to low
    var s = d.slice(-Math.min(252, n)), up = { v: 0 }, dn = { v: 0 }, mn = s[0], mx = s[0];
    s.forEach(function (x) {
      if (x.low < mn.low) mn = x; if (x.high > mx.high) mx = x;
      if (x.high / mn.low - 1 > up.v) up = { v: x.high / mn.low - 1, from: mn.time, to: x.time };
      if (x.low / mx.high - 1 < dn.v) dn = { v: x.low / mx.high - 1, from: mx.time, to: x.time };
    });
    return { fromLow52: c / y.lo - 1, fromHigh52: c / y.hi - 1, low52: y.lo, high52: y.hi, lowT: y.lt, highT: y.ht, fromLow3m: c / q.lo - 1, fromHigh3m: c / q.hi - 1,
      fromAth: c / all.hi - 1, ath: all.hi, athT: all.ht, bigUp: up, bigDn: dn };
  }
  /* Accumulation or distribution: up-day volume against down-day volume (3 months), Chaikin money flow (20 days), accumulation and
     distribution days (up or down 0.2% or more on higher volume than the day before, last 25 days) and on-balance volume (3 months). */
  function accDist(d) {
    var n = d.length, uv = 0, dv = 0, from = Math.max(1, n - 63);
    for (var i = from; i < n; i++) { if (d[i].close > d[i - 1].close) uv += d[i].volume || 0; else if (d[i].close < d[i - 1].close) dv += d[i].volume || 0; }
    var ud = dv ? uv / dv : null, mf = 0, vv = 0;
    for (i = Math.max(0, n - 20); i < n; i++) { var r = d[i].high - d[i].low; if (r > 0) { mf += ((d[i].close - d[i].low) - (d[i].high - d[i].close)) / r * (d[i].volume || 0); } vv += d[i].volume || 0; }
    var cmf = vv ? mf / vv : null, acc = 0, dist = 0;
    for (i = Math.max(1, n - 25); i < n; i++) {
      var ch = d[i].close / d[i - 1].close - 1, hv = (d[i].volume || 0) > (d[i - 1].volume || 0);
      if (hv && ch >= 0.002) acc++; else if (hv && ch <= -0.002) dist++;
    }
    var obv = [0]; for (i = 1; i < n; i++) obv.push(obv[i - 1] + (d[i].close > d[i - 1].close ? 1 : d[i].close < d[i - 1].close ? -1 : 0) * (d[i].volume || 0));
    var o63 = n > 63 ? obv[n - 1] - obv[n - 64] : null, vol63 = 0; for (i = from; i < n; i++) vol63 += d[i].volume || 0;
    var obvTrend = fin(o63) && vol63 ? o63 / vol63 : null;
    var score = (fin(ud) ? (ud > 1.25 ? 1 : ud < 0.8 ? -1 : 0) : 0) + (fin(cmf) ? (cmf > 0.05 ? 1 : cmf < -0.05 ? -1 : 0) : 0) + (acc - dist >= 2 ? 1 : dist - acc >= 2 ? -1 : 0) + (fin(obvTrend) ? (obvTrend > 0.1 ? 1 : obvTrend < -0.1 ? -1 : 0) : 0);
    return { ud: ud, cmf: cmf, acc: acc, dist: dist, obv: obv, obvTrend: obvTrend, score: score, word: score >= 2 ? "Accumulation" : score <= -2 ? "Distribution" : "Sideways (neither side in control)" };
  }
  function volumeRead(d) {
    var v = d.map(function (x) { return x.volume || 0; }), n = d.length;
    var a50 = last(sma(v, Math.min(50, n))), a200 = n >= 200 ? last(sma(v, 200)) : null, a5 = v.slice(-5).reduce(function (s, x) { return s + x; }, 0) / Math.min(5, n);
    var rg = d.map(function (x) { return x.high - x.low; }), ar = rg.slice(-50).reduce(function (s, x) { return s + x; }, 0) / Math.min(50, n);
    var top = [];
    for (var i = Math.max(1, n - 63); i < n; i++) top.push({ time: d[i].time, rv: a50 ? v[i] / a50 : null, ch: d[i].close / d[i - 1].close - 1 });
    top.sort(function (a, b) { return (b.rv || 0) - (a.rv || 0); });
    var climax = null;
    for (i = n - 1; i >= Math.max(1, n - 10); i--) if (a50 && v[i] >= 3 * a50 && rg[i] >= 2 * ar) { climax = { time: d[i].time, up: d[i].close >= d[i - 1].close, rv: v[i] / a50 }; break; }
    return { last: v[n - 1], rv: a50 ? v[n - 1] / a50 : null, a50: a50, trend: a50 && a200 ? a50 / a200 : null, dry: a50 ? a5 / a50 : null, top: top.slice(0, 3), climax: climax };
  }
  /* Double top or bottom and head and shoulders, normal or inverse, from swing points (k bars either side) in the last `len` bars. */
  function patterns(d, opt) {
    var n = d.length, len = opt.len, k = opt.k, minSep = opt.sep, depth = opt.depth, from = Math.max(0, n - len), p = pivots(d, k, from), c = d[n - 1].close, out = [];
    function lowBetween(a, b) { var m = Infinity, t = 0; for (var i = a; i <= b; i++) if (d[i].low < m) { m = d[i].low; t = d[i].time; } return { v: m, time: t }; }
    function highBetween(a, b) { var m = -Infinity, t = 0; for (var i = a; i <= b; i++) if (d[i].high > m) { m = d[i].high; t = d[i].time; } return { v: m, time: t }; }
    function maxAfter(i0) { var m = -Infinity; for (var i = i0 + 1; i < n; i++) m = Math.max(m, d[i].high); return m; }
    function minAfter(i0) { var m = Infinity; for (var i = i0 + 1; i < n; i++) m = Math.min(m, d[i].low); return m; }
    var H = p.hi, L = p.lo;
    if (H.length >= 2) {
      var a = H[H.length - 2], b = H[H.length - 1], top = Math.max(a.v, b.v), tr = lowBetween(a.i, b.i);
      if (Math.abs(b.v / a.v - 1) <= 0.03 && b.i - a.i >= minSep && tr.v <= Math.min(a.v, b.v) * (1 - depth) && maxAfter(b.i) <= top * 1.01)
        out.push({ name: "Double top", bear: true, status: c < tr.v ? "Confirmed (closed under the neckline)" : "Forming (neckline not broken)", neck: tr.v, target: tr.v - (top - tr.v), t1: a.time, t2: b.time });
    }
    if (L.length >= 2) {
      var e = L[L.length - 2], f = L[L.length - 1], bot = Math.min(e.v, f.v), pk = highBetween(e.i, f.i);
      if (Math.abs(f.v / e.v - 1) <= 0.03 && f.i - e.i >= minSep && pk.v >= Math.max(e.v, f.v) * (1 + depth) && minAfter(f.i) >= bot * 0.99)
        out.push({ name: "Double bottom", bear: false, status: c > pk.v ? "Confirmed (closed over the neckline)" : "Forming (neckline not broken)", neck: pk.v, target: pk.v + (pk.v - bot), t1: e.time, t2: f.time });
    }
    if (H.length >= 3) {
      var ls = H[H.length - 3], hd = H[H.length - 2], rs = H[H.length - 1];
      if (hd.v > Math.max(ls.v, rs.v) * 1.03 && Math.abs(rs.v / ls.v - 1) <= 0.06 && maxAfter(rs.i) <= hd.v) {
        var n1 = lowBetween(ls.i, hd.i), n2 = lowBetween(hd.i, rs.i), neck = (n1.v + n2.v) / 2;
        out.push({ name: "Head and shoulders", bear: true, status: c < neck ? "Confirmed (closed under the neckline)" : "Forming (neckline not broken)", neck: neck, target: neck - (hd.v - neck), t1: ls.time, t2: rs.time });
      }
    }
    if (L.length >= 3) {
      var ls2 = L[L.length - 3], hd2 = L[L.length - 2], rs2 = L[L.length - 1];
      if (hd2.v < Math.min(ls2.v, rs2.v) * 0.97 && Math.abs(rs2.v / ls2.v - 1) <= 0.06 && minAfter(rs2.i) >= hd2.v) {
        var m1 = highBetween(ls2.i, hd2.i), m2 = highBetween(hd2.i, rs2.i), neck2 = (m1.v + m2.v) / 2;
        out.push({ name: "Inverse head and shoulders", bear: false, status: c > neck2 ? "Confirmed (closed over the neckline)" : "Forming (neckline not broken)", neck: neck2, target: neck2 + (neck2 - hd2.v), t1: ls2.time, t2: rs2.time });
      }
    }
    return out;
  }
  /* Weekly 10 and 40-week averages, and Stan Weinstein's stage from the 30-week line. */
  function weekly10_40(d) {
    var w = resample(d, "W"), cl = w.map(function (x) { return x.close; }), n = w.length;
    if (n < 12) return null;
    var s10 = sma(cl, 10), s40 = n >= 40 ? sma(cl, 40) : null, s30 = n >= 30 ? sma(cl, 30) : null, cross = null;
    if (s40) for (var i = n - 1; i > 40; i--) { if (s10[i] == null || s40[i] == null || s10[i - 1] == null || s40[i - 1] == null) break; if ((s10[i] > s40[i]) !== (s10[i - 1] > s40[i - 1])) { cross = { up: s10[i] > s40[i], time: w[i].time, ago: n - 1 - i }; break; } }
    var stage = null;
    if (s30 && n >= 56) {
      var c = cl[n - 1], v = s30[n - 1], sl = s30[n - 1] / s30[n - 6] - 1, prior = s30[n - 6] / s30[n - 27] - 1;
      stage = c > v && sl > 0.01 ? "Stage 2: advancing (above a rising 30-week line)" :
        c < v && sl < -0.01 ? "Stage 4: declining (below a falling 30-week line)" :
        prior < -0.05 ? "Stage 1: basing (30-week line flattening after a decline)" :
        prior > 0.05 ? "Stage 3: topping (30-week line flattening after an advance)" :
        c > v ? "Stage 1 to 2: line flat, price above it" : "Stage 3 to 4: line flat, price below it";
    }
    return { w: w, c: cl[n - 1], s10: last(s10), s40: s40 ? last(s40) : null, s10slope: n > 4 ? s10[n - 1] / s10[n - 5] - 1 : null, s40slope: s40 && s40[n - 5] ? s40[n - 1] / s40[n - 5] - 1 : null, cross: cross, stage: stage, s10s: s10, s40s: s40 };
  }
  var RET = [0.236, 0.382, 0.5, 0.618, 0.786], EXT = [1.272, 1.618, 2, 2.618];
  function fib(d, len) {
    var s = d.slice(-Math.min(len, d.length)), lo = Infinity, hi = -Infinity, lt = 0, ht = 0;
    s.forEach(function (x) { if (x.low < lo) { lo = x.low; lt = x.time; } if (x.high > hi) { hi = x.high; ht = x.time; } });
    var up = lt < ht, R = hi - lo, c = d[d.length - 1].close;
    var ret = RET.map(function (r) { return { r: r, v: up ? hi - R * r : lo + R * r }; });
    var ext = EXT.map(function (e) { return { r: e, v: up ? lo + R * e : hi - R * e }; });
    var depth = R ? (up ? (hi - c) / R : (c - lo) / R) : null;
    return { up: up, hi: hi, lo: lo, ht: ht, lt: lt, ret: ret, ext: ext, depth: depth };
  }
  function bollinger(d) {
    var cl = d.map(function (x) { return x.close; }), n = cl.length, mid = sma(cl, 20), bw = new Array(n).fill(null), pb = null;
    for (var i = 19; i < n; i++) {
      var m = mid[i], s = 0; for (var j = i - 19; j <= i; j++) s += (cl[j] - m) * (cl[j] - m);
      var sd = Math.sqrt(s / 20); bw[i] = m ? 4 * sd / m : null;
      if (i === n - 1) pb = sd ? (cl[i] - (m - 2 * sd)) / (4 * sd) : null;
    }
    var hist = bw.slice(-Math.min(756, n)).filter(fin), v = last(bw);
    var pctl = fin(v) && hist.length > 20 ? hist.filter(function (x) { return x <= v; }).length / hist.length : null;
    return { bw: bw, v: v, pctl: pctl, pb: pb, squeeze: fin(pctl) && pctl <= 0.1 };
  }
  function adx(d, n) {
    n = n || 14;
    if (d.length < 2 * n + 2) return null;
    var tr = 0, pd = 0, md = 0, dx = [], A = null;
    for (var i = 1; i < d.length; i++) {
      var up = d[i].high - d[i - 1].high, dn = d[i - 1].low - d[i].low, p = up > dn && up > 0 ? up : 0, m = dn > up && dn > 0 ? dn : 0, t = trueRange(d, i);
      if (i <= n) { tr += t; pd += p; md += m; if (i < n) continue; } else { tr = tr - tr / n + t; pd = pd - pd / n + p; md = md - md / n + m; }
      var pdi = tr ? 100 * pd / tr : 0, mdi = tr ? 100 * md / tr : 0, x = pdi + mdi ? 100 * Math.abs(pdi - mdi) / (pdi + mdi) : 0;
      dx.push(x);
      if (dx.length === n) A = dx.reduce(function (s, v) { return s + v; }, 0) / n; else if (dx.length > n) A = (A * (n - 1) + x) / n;
      var PDI = pdi, MDI = mdi;
    }
    return { adx: A, pdi: PDI, mdi: MDI };
  }
  function stoch(d) {
    var n = d.length; if (n < 20) return null;
    var k = [];
    for (var i = 13; i < n; i++) { var hi = -Infinity, lo = Infinity; for (var j = i - 13; j <= i; j++) { hi = Math.max(hi, d[j].high); lo = Math.min(lo, d[j].low); } k.push(hi > lo ? 100 * (d[i].close - lo) / (hi - lo) : 50); }
    var ks = sma(k, 3).filter(function (v) { return v != null; }), dd = sma(ks, 3);
    return { k: last(ks), d: last(dd) };
  }
  /* Mark Minervini's trend template, 8 tests. */
  function minervini(d, rs) {
    var cl = d.map(function (x) { return x.close; }), n = cl.length;
    if (n < 260) return null;
    var c = cl[n - 1], m50 = last(sma(cl, 50)), m150s = sma(cl, 150), m150 = last(m150s), m200s = sma(cl, 200), m200 = last(m200s), r = runs(d);
    var t = [
      ["Price above the 150 and 200-day averages", c > m150 && c > m200],
      ["150-day above the 200-day", m150 > m200],
      ["200-day rising for at least a month", m200 > m200s[n - 22]],
      ["50-day above the 150 and 200-day", m50 > m150 && m50 > m200],
      ["Price above the 50-day", c > m50],
      ["At least 30% above the 52-week low", r.fromLow52 >= 0.3],
      ["Within 25% of the 52-week high", r.fromHigh52 >= -0.25],
      ["Stronger than the S&P 500 over the last year", rs && rs.series && rs.series[n - 253] ? rs.series[n - 1] > rs.series[n - 253] : null]
    ];
    return { tests: t, pass: t.filter(function (x) { return x[1] === true; }).length };
  }
  function gaps(d) {
    var n = d.length, out = [];
    for (var i = Math.max(1, n - 252); i < n; i++) {
      var up = d[i].low > d[i - 1].high * 1.01, dn = d[i].high < d[i - 1].low * 0.99;
      if (!up && !dn) continue;
      var edge = up ? d[i - 1].high : d[i - 1].low, filled = false;
      for (var j = i + 1; j < n; j++) if (up ? d[j].low <= edge : d[j].high >= edge) { filled = true; break; }
      if (!filled) out.push({ up: up, time: d[i].time, from: edge, to: up ? d[i].low : d[i].high });
    }
    return out.slice(-4).reverse();
  }
  /* Wyckoff: the phase from where price sits against its 200-day line and whether it is moving or holding in a range, and the events
     (springs, upthrusts, climaxes) found in the last year. */
  function wyckoff(d, ext) {
    var n = d.length, c = d[n - 1].close, cl = d.map(function (x) { return x.close; });
    var m200s = n >= 200 ? sma(cl, 200) : sma(cl, Math.min(n, 50)), m200 = last(m200s), sl = slopeOf(m200s, 20);
    var s63 = d.slice(-Math.min(63, n)), hi = Math.max.apply(null, s63.map(function (x) { return x.high; })), lo = Math.min.apply(null, s63.map(function (x) { return x.low; }));
    var ret63 = n > 63 ? c / cl[n - 64] - 1 : null, prior = n > 127 ? cl[n - 64] / cl[n - 127] - 1 : null, A = last(atr(d, 14)), atrPct = A ? A / c : 0.02;
    var ranging = (hi - lo) / lo < Math.max(0.15, 7 * atrPct) && fin(ret63) && Math.abs(ret63) < 0.1;
    var phase;
    if (!ranging && fin(ret63) && ret63 > 0.08 && c > m200) phase = "Markup (Phase E of accumulation: price trending up)";
    else if (!ranging && fin(ret63) && ret63 < -0.08 && c < m200) phase = "Markdown (Phase E of distribution: price trending down)";
    else if (fin(prior) && prior < -0.15) phase = "Accumulation (a trading range after a decline)";
    else if (fin(prior) && prior > 0.15) phase = "Distribution (a trading range after an advance)";
    else if (c > m200 && fin(sl) && sl > 0) phase = "Re-accumulation (a pause inside an uptrend)";
    else if (c < m200 && fin(sl) && sl < 0) phase = "Redistribution (a pause inside a downtrend)";
    else phase = ranging ? "Trading range (no clear side yet)" : "Transition (no clear phase)";
    var ev = [], v = d.map(function (x) { return x.volume || 0; }), v50 = sma(v, 50), rg = d.map(function (x) { return x.high - x.low; }), r50 = sma(rg, 50);
    for (var i = Math.max(41, n - 252); i < n; i++) {
      var pl = Infinity, ph = -Infinity; for (var j = i - 40; j < i; j++) { pl = Math.min(pl, d[j].low); ph = Math.max(ph, d[j].high); }
      var rangeOk = (ph - pl) / pl < 0.35, back = function (lvl, below) { for (var q = i; q <= Math.min(n - 1, i + 3); q++) if (below ? d[q].close > lvl : d[q].close < lvl) return true; return false; };
      if (rangeOk && d[i].low < pl && d[i].low > pl * 0.95 && back(pl, true)) ev.push({ time: d[i].time, name: "Spring", why: "dipped under the 40-day range low of " + pl.toFixed(2) + " and closed back above it within 3 days", bull: true });
      if (rangeOk && d[i].high > ph && d[i].high < ph * 1.05 && back(ph, false)) ev.push({ time: d[i].time, name: "Upthrust", why: "poked over the 40-day range high of " + ph.toFixed(2) + " and closed back under it within 3 days", bull: false });
      var rv = v50[i] ? v[i] / v50[i] : 0, wide = r50[i] ? rg[i] / r50[i] : 0, run20 = d[i].close / d[i - 20].close - 1;
      if (rv >= 2.5 && wide >= 1.8 && run20 <= -0.1 && d[i].close < d[i - 1].close) ev.push({ time: d[i].time, name: "Selling climax", why: "heavy volume (" + rv.toFixed(1) + "x the 50-day) and a wide down bar after a " + (run20 * 100).toFixed(0) + "% fall in 20 days", bull: true });
      if (rv >= 2.5 && wide >= 1.8 && run20 >= 0.1 && d[i].close > d[i - 1].close) ev.push({ time: d[i].time, name: "Buying climax", why: "heavy volume (" + rv.toFixed(1) + "x the 50-day) and a wide up bar after a " + (run20 * 100).toFixed(0) + "% run in 20 days", bull: false });
    }
    // one mark per kind per 10 days, newest first
    var seen = {}, keep = [];
    ev.sort(function (a, b) { return b.time - a.time; }).forEach(function (e) { if (seen[e.name] && seen[e.name] - e.time < 10 * 86400) return; seen[e.name] = e.time; keep.push(e); });
    var scan = [];
    if (ext && ext.events) {
      var yr = d[n - 1].time - 365 * 86400;
      scan = ext.events.filter(function (e) { return e && e.time >= yr && SCAN_NAME[e.kind]; }).sort(function (a, b) { return b.time - a.time; }).slice(0, 8)
        .map(function (e) { return { time: e.time, name: SCAN_NAME[e.kind], label: e.label, bull: SCAN_BULL[e.kind] }; });
    }
    return { phase: phase, ranging: ranging, hi: hi, lo: lo, events: keep.slice(0, 8), scan: scan, board: ext && ext.board || null };
  }
  var SCAN_NAME = { capit: "Capitulation", bc: "Buying climax", sv: "Stopping volume", abs: "Absorption", breakout: "Breakout on volume", hugebuy: "Huge buying", hb: "Heavy buying", hs: "Heavy selling",
    evr: "Effort with no result", sc: "Selling climax", bottom: "Bottom", revup: "Reversal up", eoa: "End of accumulation", top: "Top", revdn: "Reversal down", eod: "End of distribution" };
  var SCAN_BULL = { capit: true, sv: true, abs: true, breakout: true, hugebuy: true, hb: true, sc: true, bottom: true, revup: true, eoa: true, bc: false, hs: false, top: false, revdn: false, eod: false, evr: null };
  /* Jesse Livermore: the line of least resistance, pivotal points and danger signals. */
  function livermore(d, tr3m) {
    var n = d.length, c = d[n - 1].close, v = d.map(function (x) { return x.volume || 0; }), v50 = last(sma(v, Math.min(50, n)));
    var base = d.slice(Math.max(0, n - 21), n - 1), bh = Math.max.apply(null, base.map(function (x) { return x.high; })), bl = Math.min.apply(null, base.map(function (x) { return x.low; }));
    var baseTight = (bh - bl) / bl <= 0.15, breakout = c > bh && v50 && v[n - 1] >= 1.5 * v50, breakdown = c < bl && v50 && v[n - 1] >= 1.5 * v50;
    var r = runs(d), atNew = r.fromHigh52 >= -0.005;
    var ma50 = last(sma(d.map(function (x) { return x.close; }), Math.min(50, n)));
    var line = tr3m && tr3m.dir === "Ascending" && c > ma50 ? "Up: the path of least resistance is higher" : tr3m && tr3m.dir === "Descending" && c < ma50 ? "Down: the path of least resistance is lower" : "Not clear: Livermore would wait for the market to show its hand";
    var danger = [];
    for (var i = Math.max(21, n - 15); i < n; i++) {
      var h20 = -Infinity; for (var j = i - 20; j < i; j++) h20 = Math.max(h20, d[j].high);
      var rv = v50 ? v[i] / v50 : 0;
      if (d[i].high > h20 && d[i].close < d[i - 1].close && rv >= 1.5) danger.push({ time: d[i].time, why: "one-day reversal: a new 20-day high, then a lower close on " + rv.toFixed(1) + "x volume" });
      else if (rv >= 2 && Math.abs(d[i].close / d[i - 1].close - 1) < 0.003 && c > ma50) danger.push({ time: d[i].time, why: "heavy volume (" + rv.toFixed(1) + "x) with no price progress" });
    }
    // the natural reaction: today's pullback from the 3-month high against the usual pullbacks of the last year
    var p = pivots(d, 5, Math.max(0, n - 252)), pulls = [];
    p.hi.forEach(function (h) { var m = Infinity; for (var q = h.i + 1; q < Math.min(n, h.i + 40); q++) m = Math.min(m, d[q].low); if (fin(m)) pulls.push(1 - m / h.v); });
    pulls.sort(function (a, b) { return a - b; });
    var typical = pulls.length ? pulls[Math.floor(pulls.length / 2)] : null, now = -r.fromHigh3m;
    return { line: line, pivot: bh, baseTight: baseTight, breakout: breakout, breakdown: breakdown, newHigh: atNew, danger: danger.reverse(), pull: now, typical: typical, abnormal: fin(typical) && now > 2 * typical && now > 0.08 };
  }

  /* All of it for one symbol. ext carries {events: jhVolEventTable output, board: the bottom engine's row}. */
  function analyze(d, spy, ext) {
    if (!d || d.length < 30) return null;
    var q = resample(d, "Q"), m = resample(d, "M"), w = resample(d, "W");
    var tr = [
      { tf: "3M", label: "3-month bars, last 3 years", t: trendOf(q, 12, 1), age: trendAge(q, 12, 1, d, 120) },
      { tf: "1M", label: "Monthly bars, last year", t: trendOf(m, 12, 1), age: trendAge(m, 12, 1, d, 240) },
      { tf: "1W", label: "Weekly bars, last quarter", t: trendOf(w, 13, 1), age: trendAge(w, 13, 1, d, 520) },
      { tf: "1D", label: "Daily bars, last month", t: trendOf(d, 21, 2), age: trendAge(d, 21, 2, d, 1260) }
    ];
    var chg = { "3M": retBack(d, 91), "1M": retBack(d, 30), "1W": retBack(d, 7), "1D": d.length > 1 ? d[d.length - 1].close / d[d.length - 2].close - 1 : null };
    var rs = rsRead(d, spy);
    return {
      d: d, c: d[d.length - 1].close, asOf: d[d.length - 1].time, since: d[0].time, yr: yearAgo(d, spy), trend: tr, chg: chg, ma: maTable(d), rs: rs, sr: srLevels(d), macd: macd(d), rsi: rsiRead(d),
      vol: volatility(d), spread: candleSpread(d), runs: runs(d), ad: accDist(d), volume: volumeRead(d),
      pat: patterns(d, { len: 250, k: 5, sep: 10, depth: 0.06 }).map(function (x) { x.tf = "Daily"; return x; })
        .concat(patterns(w, { len: 156, k: 3, sep: 4, depth: 0.1 }).map(function (x) { x.tf = "Weekly"; return x; })),
      wk: weekly10_40(d), fib3: fib(d, 63), fib1: fib(d, 252), wy: wyckoff(d, ext), lv: livermore(d, tr[0].t), bb: bollinger(d), adx: adx(d), st: stoch(d), mv: minervini(d, rs), gaps: gaps(d)
    };
  }
  /* One line for the comparison table. */
  function brief(a) {
    if (!a) return null;
    var ma200 = a.ma.rows.filter(function (r) { return r.n === 200; })[0];
    return { y1: a.yr.chg, gx: a.ma.cross ? a.ma.cross.golden : null, tr: a.trend.map(function (x) { return x.t ? x.t.dir : null; }), age: a.trend.map(function (x) { return x.age || null; }), ma: a.ma.above + " of " + a.ma.of, ma200: ma200 && fin(ma200.dist) ? ma200.dist : null, rs: a.rs ? (a.rs.now ? "Rolling over" : a.rs.diverge ? "Diverging" : a.rs.rsNewHigh ? "New high" : (a.rs.s20 > 0 ? "Rising" : "Falling")) : null,
      ad: a.ad.word.split(" ")[0], wy: a.wy.phase.split(" (")[0], stage: a.wk && a.wk.stage ? a.wk.stage.split(":")[0] : null, sq: a.bb.squeeze, mv: a.mv ? a.mv.pass : null, rsi: a.rsi.v, hi: a.runs.fromHigh52 };
  }

  // ------------------------------------------------------------------ drawing
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pc(v, d) { if (!fin(v)) return DASH; var s = Math.abs(100 * v).toFixed(d == null ? 1 : d) + "%"; return v > 0 ? "+" + s : v < 0 ? MINUS + s : s; }
  function px(v) { if (!fin(v)) return DASH; return "$" + (Math.abs(v) >= 1000 ? v.toLocaleString("en-US", { maximumFractionDigits: 0 }) : v.toFixed(Math.abs(v) >= 10 ? 2 : 3)); }
  function n1(v, d) { return fin(v) ? v.toFixed(d == null ? 1 : d) : DASH; }
  function kl(v) { return fin(v) ? (v > 0 ? "jup" : v < 0 ? "jdn" : "") : ""; }
  function dirCls(s) { return s === "Ascending" ? "jup" : s === "Descending" ? "jdn" : "dt-side"; }
  function arrow(s) { return s === "Ascending" ? "▲" : s === "Descending" ? "▼" : "▬"; }
  function day(t) { return t ? ymd(t) : DASH; }
  /* "Rising for 2 months 10 days, since 2026-10-03" */
  function shortAge(g) { // "2m 10d" or "12d" for the narrow table
    var m = /(?:(\d+) years?)?\s*(?:(\d+) months?)?\s*(?:(\d+) days?)?/.exec(g.text) || [], y = +m[1] || 0, mo = +m[2] || 0, dd = +m[3] || 0;
    return (g.longer ? ">" : "") + (y ? y + "y" + (mo ? " " + mo + "m" : "") : mo ? mo + "m" + (dd ? " " + dd + "d" : "") : g.days + "d");
  }
  function ageWord(g) {
    if (!g) return DASH;
    var v = g.dir === "Ascending" ? "Rising" : g.dir === "Descending" ? "Falling" : "Sideways";
    return v + " for " + (g.longer ? "more than " : "") + g.text + ", since " + ymd(g.from);
  }
  function tile(label, value, klass, title) { return "<div class=dp-c" + (title ? " title='" + esc(title) + "'" : "") + "><span>" + esc(label) + "</span><i class='" + (klass || "") + "'>" + value + "</i></div>"; }
  function note(s) { return "<div class=note>" + s + "</div>"; }
  function say(s, k) { return "<p class='dt-say " + (k || "") + "'>" + s + "</p>"; }

  var TS = { sym: {} };
  try { var sv = JSON.parse(root.localStorage.getItem("jh-dt-state") || "null"); if (sv && sv.sym) TS.sym = sv.sym; } catch (e) {}
  function saveTS() { try { root.localStorage.setItem("jh-dt-state", JSON.stringify({ sym: TS.sym })); } catch (e) {} }

  /* Daily points of a series (null-free), and every 5th one for the whole-history view. */
  function ptsOf(d, a, step) {
    var out = [];
    for (var i = 0; i < d.length; i++) if (a[i] != null && (i % (step || 1) === 0 || i === d.length - 1)) out.push([d[i].time, a[i]]);
    return out;
  }
  function charts(R, sym, a) {
    if (!R || !R.vcard) return "";
    var d = a.d, cl = d.map(function (x) { return x.close; }), step = d.length > 1800 ? 5 : 1, yr = [d[d.length - 1].time - 365 * 86400, d[d.length - 1].time + 86400];
    function ser(name, color, arr, extra) { return Object.assign({ name: name, color: color, pts: ptsOf(d, arr, step), dense: step > 1 ? ptsOf(d, arr, 1) : null }, extra || {}); }
    var f$ = function (v) { return "$" + (v >= 1000 ? (v / 1000).toFixed(1) + "K" : v >= 10 ? v.toFixed(0) : v.toFixed(2)); };
    var refs = [];
    a.sr.support.slice(0, 2).forEach(function (l) { refs.push({ v: l.v, label: "support " + px(l.v), color: UP }); });
    a.sr.resistance.slice(0, 2).forEach(function (l) { refs.push({ v: l.v, label: "resistance " + px(l.v), color: DN }); });
    var h = "<h4>Charts · the whole record since " + esc(day(a.since)) + ", opened on the last year</h4><div class=dr-vgrid>";
    h += R.vcard(esc(sym) + " price, 20, 50 and 200-day averages, 3-month support and resistance", sym + " price and moving averages", "line",
      [[ser(sym, PXC, cl, { w: 1.6 }), ser("20-day", BLUE, sma(cl, 20), { w: 1 }), ser("50-day", AMB, sma(cl, 50), { w: 1.1 }), ser("200-day", "#ab47bc", sma(cl, 200), { w: 1.2 })],
        { h: 190, log: true, fmt: f$, refs: refs }], "dr-wide", yr);
    var f1 = a.fib1, frefs = f1.ret.map(function (r) { return { v: r.v, label: (100 * r.r).toFixed(1) + "% " + px(r.v), color: GREY }; })
      .concat(f1.ext.filter(function (r) { return r.v > 0; }).slice(0, 2).map(function (r) { return { v: r.v, label: r.r + " ext " + px(r.v), color: AMB }; }));
    h += R.vcard("Fibonacci on the last year's swing (" + (f1.up ? "low " + px(f1.lo) + " to high " + px(f1.hi) : "high " + px(f1.hi) + " to low " + px(f1.lo)) + ")", sym + " Fibonacci levels", "line",
      [[ser(sym, PXC, cl)], { h: 170, fmt: f$, refs: frefs }], "dr-wide", yr);
    if (a.rs) h += R.vcard("RS line against the S&P 500" + (a.rs.now ? " <b class=jdn>rolling over</b>" : ""), sym + " RS line", "line", [[ser("RS line", AMB, a.rs.series.map(function (v) { return v == null ? null : v * 100; }))], { h: 130, fmt: function (v) { return v.toFixed(v < 10 ? 2 : 1); } }], "", yr);
    h += R.vcard("MACD 12, 26, 9", sym + " MACD", "line", [[ser("MACD", BLUE, a.macd.line), ser("Signal", AMB, a.macd.signal, { w: 1 })], { h: 130, refs: [{ v: 0, color: GREY }], fmt: function (v) { return v.toFixed(Math.abs(v) < 1 ? 2 : 1); } }], "", yr);
    h += R.vcard("RSI 14", sym + " RSI", "line", [[ser("RSI", "#ab47bc", a.rsi.series)], { h: 130, refs: [{ v: 70, label: "70", color: DN }, { v: 30, label: "30", color: UP }], fmt: function (v) { return v.toFixed(0); } }], "", yr);
    h += R.vcard("Bollinger bandwidth (low = tight bands)", sym + " Bollinger bandwidth", "line", [[ser("Bandwidth", GREY, a.bb.bw.map(function (v) { return v == null ? null : v * 100; }))], { h: 130, fmt: function (v) { return v.toFixed(0) + "%"; } }], "", yr);
    if (a.wk && a.wk.s40s) {
      var w = a.wk.w, wp = function (arr) { var o = []; w.forEach(function (x, i) { if (arr[i] != null) o.push([x.time, arr[i]]); }); return o; };
      h += R.vcard("Weekly close with the 10 and 40-week averages", sym + " weekly 10 and 40", "line", [[{ name: sym + " weekly", color: PXC, pts: wp(w.map(function (x) { return x.close; })) },
        { name: "10-week", color: BLUE, pts: wp(a.wk.s10s), w: 1 }, { name: "40-week", color: AMB, pts: wp(a.wk.s40s), w: 1.2 }], { h: 160, log: true, fmt: f$ }], "dr-wide", [d[d.length - 1].time - 3 * 365 * 86400, yr[1]]);
    }
    return h + "</div>";
  }
  function fullRead(R, sym, a, role) {
    var h = "", c = a.c, Yr = a.yr;
    // 0. Khalid (Dec 14 2026, 16:52 UTC): "Also add change from a year ago to Technical: it should.bebthe first one"
    h += "<h4>Change from a year ago</h4><div class=dp-grid>" +
      tile("1-year change", fin(Yr.chg) ? pc(Yr.chg) : DASH, kl(Yr.chg) + " dt-big", Yr.short ? "Less than a year of history" : "") +
      tile("Price a year ago", px(Yr.from), "", day(Yr.time)) + tile("Price now", px(c), "", day(a.asOf)) +
      (role !== "spy" && fin(Yr.spy) ? tile("S&P 500, same year", pc(Yr.spy), kl(Yr.spy)) + tile("Against the S&P 500", pc(Yr.vs), kl(Yr.vs), "How much better or worse it did than the S&P 500") : "") + "</div>";
    if (Yr.short) h += note("Less than a year of trading on record (since " + day(a.since) + "), so the change runs from its first day.");
    // 1. trend, big frame to small
    h += "<h4>Trend · biggest time frame first</h4><table class='dr-t dt-tr'><tr><th>Frame</th><th>Trend</th><th>For how long</th><th>Change</th><th>Read from</th><th>Swings</th></tr>";
    a.trend.forEach(function (x) {
      var t = x.t;
      h += "<tr" + (x.tf === "3M" ? " class=b" : "") + "><td>" + x.tf + "</td><td class=" + (t ? dirCls(t.dir) : "") + ">" + (t ? arrow(t.dir) + " " + t.dir : DASH) + "</td><td title='" + esc(x.age ? "Since " + ymd(x.age.from) : "") + "'>" + ageWord(x.age) + "</td><td class=" + kl(a.chg[x.tf]) + ">" + pc(a.chg[x.tf]) +
        "</td><td>" + esc(x.label) + "</td><td>" + (t ? { up: "higher highs and lows", down: "lower highs and lows", mixed: "mixed" }[t.struct] : DASH) + "</td></tr>";
    });
    h += "</table>";
    var t3 = a.trend[0].t, t1 = a.trend[1].t, tw = a.trend[2].t;
    var g3 = a.trend[0].age;
    if (t3) h += say("The 3-month chart, the one that sets the trend, is <b class=" + dirCls(t3.dir) + ">" + t3.dir.toLowerCase() + "</b>" + (g3 ? " (" + ageWord(g3) + ")" : "") +
      (t1 && t1.dir !== t3.dir ? "; the monthly chart is " + t1.dir.toLowerCase() + ", so the shorter trend is " + (t1.dir === "Sideways" ? "pausing" : "against the big one") : "; the monthly chart agrees") +
      (tw ? ", and the weekly is " + tw.dir.toLowerCase() : "") + ".");
    // 2. moving averages
    h += "<h4>Moving averages · price " + px(c) + "</h4><table class=dr-t><tr><th>Average</th><th>Value</th><th>Price vs it</th><th>Days " + "on that side</th><th>Slope 1 week</th><th>Slope 1 month</th></tr>";
    a.ma.rows.forEach(function (r) {
      if (!fin(r.v)) { h += "<tr><td>" + r.n + "-day</td><td colspan=5>Needs " + r.n + " days of history</td></tr>"; return; }
      h += "<tr><td>" + r.n + "-day</td><td>" + px(r.v) + "</td><td class=" + (r.above ? "jup" : "jdn") + ">" + (r.above ? "above " : "below ") + pc(r.dist) + "</td><td>" + r.days +
        "</td><td class=" + kl(r.s5) + ">" + slopeWord(r.s5) + " " + pc(r.s5, 2) + "</td><td class=" + kl(r.s20) + ">" + slopeWord(r.s20) + " " + pc(r.s20, 1) + "</td></tr>";
    });
    var X = a.ma.cross, xh = "";
    if (X) {
      xh = "<h4>Golden cross and death cross · 50-day against the 200-day</h4><div class=dp-grid>" +
        tile("Now", X.golden ? "50 over 200 (golden)" : "50 under 200 (death)", X.golden ? "jup" : "jdn") + tile("Gap 50 vs 200", pc(X.gap), kl(X.gap)) +
        (X.last ? tile("Last cross", (X.last.golden ? "Golden" : "Death") + " · " + day(X.last.time), X.last.golden ? "jup" : "jdn") + tile("Days since", String(X.last.ago), X.last.ago <= 10 ? "dt-blink " + (X.last.golden ? "jup" : "jdn") : "") +
          tile("Price since the cross", pc(X.last.since), kl(X.last.since), "Close on the cross day " + px(X.last.px)) : tile("Last cross", "None on record")) + "</div>" +
        (X.recent.length ? note("Crosses in the last 5 years: " + X.recent.map(function (x) { return (x.golden ? "golden " : "death ") + day(x.time); }).join(", ") + ".") : "");
    }
    h += "</table>" + say("Price is above " + a.ma.above + " of " + a.ma.of + " averages. " + (a.ma.stack === "bull" ? "<b class=jup>The averages are stacked bullishly</b> (each shorter one above the longer one)." : a.ma.stack === "bear" ? "<b class=jdn>The averages are stacked bearishly</b> (each shorter one under the longer one)." : "The averages are not stacked in order, so the trend is not clean.")) + xh;
    // 3. RS line rollover
    if (a.rs && role !== "spy") {
      var rs = a.rs;
      h += "<h4>RS line against the S&P 500 · rollover</h4><div class=dp-grid>" + tile("RS line, 1 month", pc(rs.s20), kl(rs.s20)) + tile("Price, 3 months", pc(rs.p63), kl(rs.p63)) + tile("RS line, 3 months", pc(rs.r63), kl(rs.r63)) +
        tile("Run from the 1-year low", pc(rs.run), kl(rs.run)) + tile("RS line at a 1-year high", rs.rsNewHigh ? "Yes" : "No", rs.rsNewHigh ? "jup" : "") + tile("Rollovers in the last year", String(rs.recent.length), rs.recent.length ? "jdn" : "") + "</div>";
      h += say(rs.now ? "<b class='jdn dt-blink'>RS line rollover now:</b> price is near its 3-month high while the RS line has turned down from its peak. After a big run (" + pc(rs.run) + " from the 1-year low) that is the warning of a top." :
        rs.diverge ? "<b class=jdn>Divergence:</b> price is up " + pc(rs.p63) + " in 3 months while the RS line is down " + pc(rs.r63) + ". The stock is rising less than the market; watch for a rollover." :
        rs.rsNewHigh ? "<b class=jup>The RS line is at a 1-year high</b>, so the stock is leading the market. No rollover." : "No rollover: the RS line is " + (rs.s20 > 0 ? "rising" : "falling") + " and price is not pressing a new high against a falling RS line.") +
        (rs.recent.length ? note("Rollovers flagged in the last year: " + rs.recent.map(day).join(", ") + ". Same rule as the chart's RS pane.") : "");
    }
    // 4. support and resistance
    var lv = function (l) { return "<b>" + px(l.v) + "</b> <small>" + pc(l.v / c - 1) + " · " + l.touches + (l.touches === 1 ? " touch" : " touches") + "</small>"; };
    h += "<h4>3-month support and resistance</h4><div class=dt-sr><div><span class=jdn>Resistance</span>" + (a.sr.resistance.length ? a.sr.resistance.map(lv).join("") : "<b>none overhead</b> <small>at the 3-month high</small>") +
      "</div><div><span class=jup>Support</span>" + (a.sr.support.length ? a.sr.support.map(lv).join("") : "<b>none under price</b> <small>at the 3-month low</small>") + "</div></div>" +
      note("3-month range " + px(a.sr.lo) + " to " + px(a.sr.hi) + "; price sits " + n1(100 * a.sr.pos, 0) + "% of the way up it. Levels are swing highs and lows within 1.5% of each other." + (a.sr.at.length ? " Price is on a level now (" + px(a.sr.at[0].v) + ")." : ""));
    // 5. MACD, RSI
    var M = a.macd;
    h += "<h4>MACD and RSI</h4><div class=dp-grid>" + tile("MACD", n1(M.m, 2), kl(M.m)) + tile("Signal", n1(M.s, 2)) + tile("Histogram", n1(M.h, 2) + (fin(M.h) && fin(M.h3) ? (M.h > M.h3 ? " ↑" : " ↓") : ""), kl(M.h)) +
      tile("Last cross", M.cross ? (M.cross.up ? "Bullish" : "Bearish") + " " + M.cross.ago + "d ago" : DASH, M.cross ? (M.cross.up ? "jup" : "jdn") : "", M.cross ? day(M.cross.time) : "") +
      tile("RSI 14", n1(a.rsi.v, 0), a.rsi.v >= 70 ? "jdn" : a.rsi.v <= 30 ? "jup" : "") + tile("RSI zone", esc(a.rsi.zone)) + "</div>";
    var dv = [];
    if (M.div) dv.push((M.div.kind === "bearish" ? "<b class=jdn>Bearish MACD divergence</b>" : "<b class=jup>Bullish MACD divergence</b>") + " at " + day(M.div.time));
    if (a.rsi.div) dv.push((a.rsi.div.kind === "bearish" ? "<b class=jdn>Bearish RSI divergence</b>" : "<b class=jup>Bullish RSI divergence</b>") + " at " + day(a.rsi.div.time));
    h += say("MACD is " + (M.m > 0 ? "above zero (bull side)" : "below zero (bear side)") + ", the histogram is " + (M.h > M.h3 ? "rising" : "falling") + ". " + (dv.length ? dv.join("; ") + "." : "No divergence between price and MACD or RSI at the last swings."));
    // 6. volatility and candle spread
    var V = a.vol, S = a.spread;
    h += "<h4>Volatility and candle spread</h4><div class=dp-grid>" + tile("Volatility 20d", pc(V.v20, 0).replace("+", "")) + tile("Volatility 60d", pc(V.v60, 0).replace("+", "")) + tile("Volatility 1Y", pc(V.v252, 0).replace("+", "")) +
      tile("20d vs last 3 years", fin(V.pctl) ? n1(100 * V.pctl, 0) + "th pct" : DASH, V.pctl >= 0.8 ? "jdn" : V.pctl <= 0.2 ? "jup" : "") + tile("ATR 14", px(V.atr) + " · " + pc(V.atrPct).replace("+", "")) +
      tile("Candles, last 10 vs 100", n1(S.ratio, 2) + "x", S.ratio >= 1.3 ? "jdn" : S.ratio <= 0.75 ? "jup" : "") + "</div>" +
      say("Candle spread is <b>" + esc(S.word) + "</b>" + (S.nr7 ? "; today is the narrowest bar of the last 7 (NR7), a coiled day" : "") + ". Today's range is " + n1(S.todayVsAvg, 1) + "x the 100-day average and it closed " + n1(100 * S.closePos, 0) + "% of the way up its bar.");
    // 7. runs
    var U = a.runs;
    h += "<h4>Run up from the lows, fall from the highs</h4><div class=dp-grid>" + tile("From 52-week low", pc(U.fromLow52), kl(U.fromLow52), px(U.low52) + " on " + day(U.lowT)) + tile("From 52-week high", pc(U.fromHigh52), kl(U.fromHigh52), px(U.high52) + " on " + day(U.highT)) +
      tile("From 3-month low", pc(U.fromLow3m), kl(U.fromLow3m)) + tile("From 3-month high", pc(U.fromHigh3m), kl(U.fromHigh3m)) + tile("From all-time high", pc(U.fromAth), kl(U.fromAth), px(U.ath) + " on " + day(U.athT)) +
      tile("Biggest run, last year", pc(U.bigUp.v), "jup", day(U.bigUp.from) + " to " + day(U.bigUp.to)) + tile("Biggest fall, last year", pc(U.bigDn.v), "jdn", day(U.bigDn.from) + " to " + day(U.bigDn.to)) + "</div>";
    // 8. accumulation / distribution and volume
    var D = a.ad, VO = a.volume;
    h += "<h4>Accumulation, distribution or sideways</h4>" + say("<b class=" + (D.score >= 2 ? "jup" : D.score <= -2 ? "jdn" : "dt-side") + ">" + esc(D.word) + "</b> · score " + (D.score > 0 ? "+" : "") + D.score + " of ±4") +
      "<div class=dp-grid>" + tile("Up vs down volume, 3M", n1(D.ud, 2) + "x", D.ud > 1.25 ? "jup" : D.ud < 0.8 ? "jdn" : "") + tile("Money flow 20d", n1(D.cmf, 2), kl(D.cmf)) +
      tile("Accumulation days, 25d", String(D.acc), "jup") + tile("Distribution days, 25d", String(D.dist), D.dist >= 5 ? "jdn" : "") + tile("On-balance volume, 3M", D.obvTrend > 0.1 ? "Rising" : D.obvTrend < -0.1 ? "Falling" : "Flat", kl(D.obvTrend)) + "</div>";
    h += "<h4>Volume</h4><div class=dp-grid>" + tile("Today vs 50-day", n1(VO.rv, 2) + "x", VO.rv >= 1.5 ? "jup" : "") + tile("50-day vs 200-day", n1(VO.trend, 2) + "x", kl((VO.trend || 1) - 1)) + tile("Last 5 days vs 50-day", n1(VO.dry, 2) + "x", VO.dry <= 0.6 ? "jup" : "") +
      VO.top.map(function (x, i) { return tile("Top volume day " + (i + 1) + ", 3M", n1(x.rv, 1) + "x · " + pc(x.ch), kl(x.ch), day(x.time)); }).join("") + "</div>" +
      say((VO.dry <= 0.6 ? "Volume has dried up (last 5 days " + n1(VO.dry, 2) + "x the 50-day), which in a base often comes before a move. " : "") + (VO.climax ? "<b class=" + (VO.climax.up ? "jdn" : "jup") + ">Climax volume on " + day(VO.climax.time) + "</b> (" + n1(VO.climax.rv, 1) + "x the 50-day on a wide " + (VO.climax.up ? "up" : "down") + " bar). " : "") +
        (VO.trend > 1.15 ? "Volume is rising over the months." : VO.trend < 0.85 ? "Volume is shrinking over the months." : "Volume is steady over the months."));
    // 9. patterns
    h += "<h4>Chart patterns · double top or bottom, head and shoulders</h4>";
    h += a.pat.length ? "<table class=dr-t><tr><th>Pattern</th><th>Chart</th><th>Status</th><th>Neckline</th><th>Target</th><th>Swings</th></tr>" + a.pat.map(function (p) {
      return "<tr><td class=" + (p.bear ? "jdn" : "jup") + ">" + esc(p.name) + "</td><td>" + p.tf + "</td><td>" + esc(p.status) + "</td><td>" + px(p.neck) + "</td><td>" + px(p.target) + " <small>" + pc(p.target / c - 1) + "</small></td><td>" + day(p.t1) + " · " + day(p.t2) + "</td></tr>";
    }).join("") + "</table>" + note("Targets are the pattern's height measured from the neckline, the classic rule. Forming means the neckline has not broken yet.") :
      say("None on the daily chart (last year) or the weekly chart (last 3 years).");
    // 10. weekly 10/40
    var W = a.wk;
    if (W) {
      h += "<h4>Weekly 10 and 40-week averages</h4><div class=dp-grid>" + tile("10-week", px(W.s10) + " · " + slopeWord(W.s10slope), kl(W.s10slope)) + tile("40-week", fin(W.s40) ? px(W.s40) + " · " + slopeWord(W.s40slope) : DASH, kl(W.s40slope)) +
        tile("Price vs 40-week", fin(W.s40) ? pc(W.c / W.s40 - 1) : DASH, fin(W.s40) ? kl(W.c - W.s40) : "") + tile("Last 10/40 cross", W.cross ? (W.cross.up ? "Golden " : "Death ") + W.cross.ago + " wk ago" : DASH, W.cross ? (W.cross.up ? "jup" : "jdn") : "", W.cross ? day(W.cross.time) : "") + "</div>" +
        (W.stage ? say("Weinstein: <b class=" + (/Stage 2/.test(W.stage) ? "jup" : /Stage 4/.test(W.stage) ? "jdn" : "dt-side") + ">" + esc(W.stage) + "</b>.") : "");
    }
    // 11. Fibonacci
    function fibBlock(F, name) {
      var row = F.ret.map(function (r) { return "<td" + (Math.abs(r.v / c - 1) < 0.01 ? " class=dt-at" : "") + ">" + (100 * r.r).toFixed(1) + "%<br><b>" + px(r.v) + "</b></td>"; }).join("");
      var ex = F.ext.map(function (r) { return "<td>" + r.r + "<br><b>" + (r.v > 0 ? px(r.v) : "<small>below $0</small>") + "</b></td>"; }).join(""); // a down swing's far extensions can fall under zero, which no price can reach
      return "<tr><td>" + name + "<br><small>" + (F.up ? "up: " + px(F.lo) + " → " + px(F.hi) : "down: " + px(F.hi) + " → " + px(F.lo)) + "</small></td>" + row + "<td class=dt-gap></td>" + ex + "<td>" + n1(100 * F.depth, 0) + "%</td></tr>";
    }
    h += "<h4>Fibonacci retracement and extension</h4><table class='dr-t dt-fib'><tr><th>Swing</th><th colspan=5>Retracement</th><th></th><th colspan=4>Extension</th><th>Pulled back</th></tr>" + fibBlock(a.fib3, "3 months") + fibBlock(a.fib1, "1 year") + "</table>" +
      note("In an up swing the retracements count down from the high and the extensions project above it; in a down swing the reverse. Pulled back is how much of the swing price has given back.");
    // 12. Wyckoff
    var Y = a.wy;
    h += "<h4>Wyckoff</h4>" + say("Phase: <b class=" + (/Markup|Accumulation|Re-acc/.test(Y.phase) ? "jup" : /Markdown|Distribution|Redist/.test(Y.phase) ? "jdn" : "dt-side") + ">" + esc(Y.phase) + "</b>. 3-month range " + px(Y.lo) + " to " + px(Y.hi) + ".");
    var evs = Y.events.map(function (e) { return "<li class=" + (e.bull ? "jup" : "jdn") + "><b>" + esc(e.name) + "</b> " + day(e.time) + " · " + esc(e.why) + "</li>"; })
      .concat(Y.scan.map(function (e) { return "<li class=" + (e.bull === true ? "jup" : e.bull === false ? "jdn" : "") + "><b>" + esc(e.name) + "</b> " + day(e.time) + " · the chart's volume scan (" + esc(e.label) + ")</li>"; }));
    h += evs.length ? "<ul class=dr-ul>" + evs.join("") + "</ul>" : say("No spring, upthrust or climax in the last year.");
    if (Y.board) {
      var B = Y.board, bits = [];
      if (B.sc_date) bits.push("selling climax " + esc(B.sc_date)); if (B.st_date) bits.push("secondary test " + esc(B.st_date)); if (B.trigger_date) bits.push("trigger " + esc(B.trigger_date));
      if (bits.length) h += note("The bottom engine's board lists " + esc(sym) + ": " + bits.join(", ") + ".");
    }
    // 13. Livermore
    var Lv = a.lv;
    h += "<h4>Livermore</h4><div class=dp-grid>" + tile("Line of least resistance", esc(Lv.line.split(":")[0]), /^Up/.test(Lv.line) ? "jup" : /^Down/.test(Lv.line) ? "jdn" : "") +
      tile("Pivotal point", px(Lv.pivot) + " · " + pc(Lv.pivot / c - 1), "", "Top of the last 20 days" + (Lv.baseTight ? ", a tight base" : "")) + tile("At a new 52-week high", Lv.newHigh ? "Yes" : "No", Lv.newHigh ? "jup" : "") +
      tile("Reaction from 3M high", pc(-Lv.pull), Lv.abnormal ? "jdn" : "", "Typical pullback in the last year " + pc(-Lv.typical)) + "</div>" +
      say(esc(Lv.line) + ". " + (Lv.breakout ? "<b class=jup>Pivotal breakout today</b>: closed over the 20-day top on 1.5x volume or more. " : Lv.breakdown ? "<b class=jdn>Broke the 20-day bottom on heavy volume.</b> " : "") +
        (Lv.abnormal ? "<b class=jdn>The pullback is more than twice the usual one</b>, which Livermore read as a change in the trend. " : fin(Lv.typical) ? "The pullback is within a natural reaction (usual " + pc(-Lv.typical) + "). " : "") +
        (Lv.danger.length ? "Danger signals: " + Lv.danger.map(function (x) { return "<b class=jdn>" + day(x.time) + "</b> " + esc(x.why); }).join("; ") + "." : "No danger signals in the last 3 weeks."));
    // 14. Bollinger tightness and the rest
    var BB = a.bb;
    h += "<h4>Bollinger bands and more</h4><div class=dp-grid>" + tile("Band width", pc(BB.v, 1).replace("+", ""), BB.squeeze ? "jup" : "") + tile("Width vs last 3 years", fin(BB.pctl) ? n1(100 * BB.pctl, 0) + "th pct" : DASH, BB.squeeze ? "jup dt-blink" : "") +
      tile("%B", n1(BB.pb, 2), BB.pb > 1 ? "jdn" : BB.pb < 0 ? "jup" : "") + (a.adx ? tile("ADX 14", n1(a.adx.adx, 0) + (a.adx.adx >= 25 ? " trending" : " no trend"), "", "+DI " + n1(a.adx.pdi, 0) + ", −DI " + n1(a.adx.mdi, 0)) : "") +
      (a.st ? tile("Stochastic 14,3", n1(a.st.k, 0) + " / " + n1(a.st.d, 0), a.st.k >= 80 ? "jdn" : a.st.k <= 20 ? "jup" : "") : "") + (a.mv ? tile("Minervini template", a.mv.pass + " of 8", a.mv.pass >= 7 ? "jup" : a.mv.pass <= 3 ? "jdn" : "") : "") + "</div>" +
      say(BB.squeeze ? "<b class=jup>Bollinger squeeze:</b> the bands are as tight as they have been in the bottom 10% of the last 3 years, which often comes before a big move." : "Bands are not in a squeeze (" + n1(100 * BB.pctl, 0) + "th percentile of the last 3 years).");
    if (a.mv) h += "<ul class='dr-ul dt-mv'>" + a.mv.tests.map(function (x) { return "<li class=" + (x[1] === true ? "jup" : x[1] === false ? "jdn" : "") + ">" + (x[1] === true ? "✓ " : x[1] === false ? "✗ " : "· ") + esc(x[0]) + "</li>"; }).join("") + "</ul>";
    if (a.gaps.length) h += note("Open gaps in the last year: " + a.gaps.map(function (g) { return (g.up ? "up gap " : "down gap ") + day(g.time) + " (" + px(g.from) + " to " + px(g.to) + ")"; }).join("; ") + ".");
    return h + charts(R, sym, a);
  }
  function table(rows, cur) {
    var h = "<table class='dr-t dt-cmp'><tr><th></th><th>1 year</th><th>3M</th><th>1M</th><th>1W</th><th>1D</th><th>MAs above</th><th>vs 200d</th><th>50/200</th><th>RS line</th><th>Acc / dist</th><th>Wyckoff</th><th>Stage</th><th>RSI</th><th>From 52w high</th><th>Squeeze</th><th>Minervini</th></tr>";
    rows.forEach(function (r) {
      var b = r.b;
      h += "<tr class='" + (r.t === cur ? "dr-me " : "") + (r.role === "me" ? "b" : "") + "'><td><button type=button class=dt-pick data-dt='pick=" + esc(r.t) + "' title='Show the full read for " + esc(r.t) + "'>" + esc(r.t) + "</button> <small>" + esc(r.what) + "</small></td>";
      if (!b) { h += "<td colspan=16>No daily bars</td></tr>"; return; }
      h += "<td class=" + kl(b.y1) + "><b>" + pc(b.y1) + "</b></td>";
      b.tr.forEach(function (x, i) { var g = b.age ? b.age[i] : null; h += "<td class=" + dirCls(x) + " title='" + esc((x || "") + (g ? ", " + ageWord(g) : "")) + "'>" + (x ? arrow(x) : DASH) + (g ? "<small class=dt-age>" + esc(shortAge(g)) + "</small>" : "") + "</td>"; });
      h += "<td>" + b.ma + "</td><td class=" + kl(b.ma200) + ">" + pc(b.ma200) + "</td><td class=" + (b.gx == null ? "" : b.gx ? "jup" : "jdn") + ">" + (b.gx == null ? DASH : b.gx ? "Golden" : "Death") + "</td><td class=" + (/Roll|Diverg|Fall/.test(b.rs || "") ? "jdn" : b.rs ? "jup" : "") + ">" + esc(r.role === "spy" ? DASH : b.rs || DASH) + "</td><td class=" + (b.ad === "Accumulation" ? "jup" : b.ad === "Distribution" ? "jdn" : "") + ">" + esc(b.ad) +
        "</td><td>" + esc(b.wy) + "</td><td>" + esc(b.stage || DASH) + "</td><td>" + n1(b.rsi, 0) + "</td><td class=" + kl(b.hi) + ">" + pc(b.hi) + "</td><td>" + (b.sq ? "<b class=jup>Yes</b>" : "No") + "</td><td>" + (b.mv == null ? DASH : b.mv + "/8") + "</td></tr>";
    });
    return h + "</table>" + note("S&P 500 first, then the stock, its industry fund and the fund's leaders. Arrows: ▲ ascending, ▼ descending, ▬ sideways. Click a name for its full read below.");
  }

  // ------------------------------------------------------------------ tab
  var bottomP = null;
  function bottomRow(t) {
    if (!bottomP) bottomP = (typeof fetch === "function" ? fetch("/data/bottom.json", { cache: "no-cache" }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; }) : Promise.resolve(null));
    return bottomP.then(function (j) {
      var rows = (j && (j.board || j.board_all)) || [];
      for (var i = 0; i < rows.length; i++) if (rows[i] && String(rows[i].ticker || "").toUpperCase() === t) return rows[i];
      return null;
    });
  }
  /* 2026-12-14: the technical read takes its daily bars from the banked daily file (the same one the chart's correlation strip and ETF desk
     read), cleaned to one bar per New York trading day. The chart's live bar feed stamps recent sessions at another time of day, which left
     about 60 of the last 15 months' sessions out of the read (AAPL's golden cross read 247 sessions back instead of 313). The live feed is
     the fallback when the banked file is missing. */
  var bankC = {}, nyF = null;
  function nyDay(t) {
    if (nyF === null) { try { nyF = new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", hourCycle: "h23", year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", weekday: "short" }); } catch (e) { nyF = false; } }
    if (!nyF) { var iso = new Date(t * 1000).toISOString(); return { day: iso.slice(0, 10), tod: iso.slice(11, 16), wd: "" }; }
    var p = {}; nyF.formatToParts(new Date(t * 1000)).forEach(function (x) { p[x.type] = x.value; });
    return { day: p.year + "-" + p.month + "-" + p.day, tod: p.hour + ":" + p.minute, wd: p.weekday };
  }
  function sessions(raw) {
    var rows = [], out = [], i;
    for (i = 0; i < raw.length; i++) { var b = raw[i]; if (!b || !fin(b.time) || !fin(b.close) || !(b.close > 0)) continue; var q = nyDay(b.time); q.b = b; rows.push(q); }
    rows.sort(function (a, b) { return a.b.time - b.b.time; });
    for (i = 0; i < rows.length; i++) {
      var r = rows[i], pv = rows[i - 1], nx = rows[i + 1];
      if (r.wd === "Sat" || r.wd === "Sun") continue;
      if (pv && nx && r.tod !== pv.tod && r.tod !== nx.tod && pv.tod === nx.tod) continue;   // a stray bar (a month bar at midnight on the 1st)
      if (out.length && out[out.length - 1].day === r.day) out[out.length - 1] = r; else out.push(r);
    }
    return out.map(function (r) { return r.b; });
  }
  function bankBars(sym) {
    var k = String(sym || "").toUpperCase();
    if (!/^[A-Z][A-Z0-9.\-]{0,9}$/.test(k) || typeof fetch !== "function" || typeof DecompressionStream !== "function") return Promise.resolve(null);
    if (!bankC[k]) bankC[k] = fetch("/data/warm/tv-bars/universe/US__" + encodeURIComponent(k) + ".json.gz", { credentials: "omit" })
      .then(function (r) { if (!r.ok) throw new Error(String(r.status)); return r.arrayBuffer(); })
      .then(function (buf) { return new Response(new Blob([buf]).stream().pipeThrough(new DecompressionStream("gzip"))).text(); })
      .then(function (txt) {
        var j = JSON.parse(txt), raw = (j && j.bars || []).map(function (a) { return { time: a[0], open: a[1], high: a[2], low: a[3], close: a[4], volume: a[5] }; });
        var d = sessions(raw);
        return d.length >= 30 ? d : null;
      })
      .catch(function () { delete bankC[k]; return null; });
    return bankC[k];
  }
  function dayBars(sym, A) {
    var R = root.JHDockResearch, key = R && R.plain ? R.plain(String(sym || "").toUpperCase()) : String(sym || "");
    return bankBars(key).then(function (d) { return d || A.bars(sym); }, function () { return A.bars(sym); });
  }
  function extFor(t, d) {
    var ev = null;
    try { if (root.jhVolEventTable && d && d.length > 60) ev = root.jhVolEventTable(d); } catch (e) {}
    return bottomRow(t).then(function (row) { return { events: ev, board: row }; });
  }
  function render(sym, A, ok) {
    var R = root.JHDockResearch, t = String(sym || "").toUpperCase();
    if (!R) return Promise.resolve(note("Loading…"));
    var me = R.plain ? R.plain(t) : t;
    return Promise.all([dayBars(sym, A), dayBars("SPY", A), me ? R.etfFor(me, A) : null, R.data.leaders()]).then(function (x) {
      if (!ok()) return null;
      var d = x[0], spy = x[1], etf = x[2], L = x[3] || {};
      if (!d || d.length < 30) return note("Not enough daily bars for " + esc(t) + " to read its technicals.");
      return Promise.resolve(etf ? R.data.etfFund(etf) : null).then(function (F) {
        var lead = etf && F ? R.fundLeaders(F, L, 5).map(function (r) { return String(r[0]).toUpperCase(); }).filter(function (s) { return s !== t && s !== etf; }).slice(0, 5) : [];
        var list = [{ t: "SPY", what: "S&P 500", role: "spy" }].concat(t === "SPY" ? [] : [{ t: t, what: "this stock", role: "me" }]);
        if (etf && etf !== "SPY") list.push({ t: etf, what: "industry fund", role: "etf" });
        lead.forEach(function (s) { list.push({ t: s, what: "fund leader", role: "lead" }); });
        return Promise.all(list.map(function (r) { return r.t === t ? Promise.resolve(d) : r.t === "SPY" ? Promise.resolve(spy) : dayBars(r.t, A).catch(function () { return []; }); })).then(function (bs) {
          if (!ok()) return null;
          var cur = TS.sym[t] && list.some(function (r) { return r.t === TS.sym[t]; }) ? TS.sym[t] : t, curD = null, curRole = "me";
          var rows = list.map(function (r, i) {
            var b = bs[i], a = b && b.length >= 30 ? analyze(b, r.t === "SPY" ? null : spy, null) : null;
            if (r.t === cur) { curD = b; curRole = r.role; }
            return { t: r.t, what: r.what, role: r.role, b: brief(a) };
          });
          if (!curD || curD.length < 30) { cur = t; curD = d; curRole = "me"; }
          return extFor(cur, curD).then(function (ext) {
            if (!ok()) return null;
            var a = analyze(curD, cur === "SPY" ? null : spy, ext);
            var head = "<div class=dt-head><b>" + esc(cur) + "</b> " + px(a.c) + " · technical read to " + esc(day(a.asOf)) + " · daily bars since " + esc(day(a.since)) + (cur !== t ? " <button type=button class=dt-pick data-dt='pick=" + esc(t) + "'>Back to " + esc(t) + "</button>" : "") + "</div>";
            return head + table(rows, cur) + fullRead(R, cur, a, curRole) +
              note("Computed in the browser from the full daily price history the chart uses. Volume events come from the chart's volume scan and the bottom engine's board. None of this is advice.");
          });
        });
      });
    });
  }
  function init(dp) {
    var css = doc.createElement("style");
    css.id = "jh-dock-tech-css";
    css.textContent = "#jh-dp .dt-head{font-size:12px;color:#d1d4dc;margin:0 0 8px;display:flex;gap:8px;align-items:center;flex-wrap:wrap}" +
      "#jh-dp .dt-say{font-size:12px;line-height:1.5;color:#c9c3b2;margin:4px 0 10px}#jh-dp .dt-side{color:" + AMB + "}#jh-dp .dt-age{display:block;font-size:10px;color:#9a9484;font-weight:400}" +
      "#jh-dp .dt-pick{border:1px solid #2B2820;background:#1a1813;color:#e8e0cc;font:inherit;font-size:11px;padding:1px 7px;border-radius:4px;cursor:pointer}#jh-dp .dt-pick:hover{border-color:" + AMB + "}" +
      "#jh-dp table.dt-cmp td,#jh-dp table.dt-cmp th{white-space:nowrap}#jh-dp table.dt-cmp{display:block;overflow-x:auto}" +
      "#jh-dp .dt-sr{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin:2px 0 6px}#jh-dp .dt-sr>div{display:flex;flex-direction:column;gap:3px;font-size:12px}#jh-dp .dt-sr span{font-size:10px;text-transform:uppercase;letter-spacing:.06em}" +
      "#jh-dp .dt-sr small,#jh-dp table.dr-t small{color:" + MUT + "}#jh-dp table.dt-fib td{font-size:11px;text-align:center}#jh-dp table.dt-fib td:first-child{text-align:left}#jh-dp .dt-gap{width:6px}" +
      "#jh-dp .dp-c i.dt-big{font-size:15px;font-weight:600}#jh-dp td.dt-at{background:rgba(240,180,41,.12)}#jh-dp .dt-mv{columns:2;font-size:11px}" +
      "@keyframes dtBlink{50%{opacity:.35}}#jh-dp .dt-blink{animation:dtBlink 1.1s step-start infinite}";
    (doc.head || doc.documentElement).appendChild(css);
    doc.addEventListener("click", function (e) {
      var b = e.target && e.target.closest ? e.target.closest("#jh-dp [data-dt]") : null;
      if (!b) return;
      e.preventDefault();
      var kv = String(b.getAttribute("data-dt")).split("="), sym = String(root.jhActive || "").toUpperCase();
      if (kv[0] === "pick") { if (kv[1] === sym) delete TS.sym[sym]; else TS.sym[sym] = kv[1]; saveTS(); dp.redraw("tech"); }
    });
    dp.add("tech", "Technical", function (sym, api, ok) { return render(sym, api, ok); }, "vis");
  }

  root.JHDockTech = { sma: sma, ema: ema, rsi: rsi, atr: atr, resample: resample, pivots: pivots, trendOf: trendOf, trendAge: trendAge, spanText: spanText, shortAge: shortAge, maTable: maTable, rsRead: rsRead, srLevels: srLevels,
    macd: macd, rsiRead: rsiRead, volatility: volatility, candleSpread: candleSpread, runs: runs, accDist: accDist, volumeRead: volumeRead, patterns: patterns,
    weekly10_40: weekly10_40, fib: fib, bollinger: bollinger, adx: adx, stoch: stoch, minervini: minervini, gaps: gaps, wyckoff: wyckoff, livermore: livermore,
    analyze: analyze, brief: brief, fullRead: fullRead, table: table, sessions: sessions };
  if (!doc) return;
  (function wait(n) {
    if (root.jhDockPlus && root.jhDockPlus.add && root.JHDockResearch && doc.getElementById("jh-dock-research-css")) { init(root.jhDockPlus); return; } // after the research tabs, so Technical lands next to Visuals
    if (n < 120 && typeof root.setTimeout === "function") root.setTimeout(function () { wait(n + 1); }, 250);
  })(0);
})(typeof window !== "undefined" ? window : this);
