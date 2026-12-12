// Price technicals worked out from daily bars: returns over set spans, trend, the 50/200-day averages and their
// crosses, RSI, MACD, early reversal signs, volatility, candle strength, chart patterns and a market fear and
// greed reading. Everything here is arithmetic on the bars it is given; nothing is fetched, guessed or filled in.
// A reading that needs more bars than there are is left out (null). UMD: used by the main process and the tests.
(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else root.JHTech = factory();
}(typeof self !== 'undefined' ? self : this, function () {
  'use strict';

  var DAY = 86400000;
  function num(v) { return typeof v === 'number' && isFinite(v) ? v : (typeof v === 'string' && v.trim() !== '' && isFinite(+v) ? +v : null); }
  function round(v, d) { if (v == null) return null; var p = Math.pow(10, d == null ? 2 : d); return Math.round(v * p) / p; }
  function isoDay(t) { return new Date(t).toISOString().slice(0, 10); }

  // The proxy's bars ({time, open, high, low, close, value}) -> [{t (ms), o, h, l, c, v}], oldest first, one per day.
  function barsOf(doc) {
    var raw = Array.isArray(doc) ? doc : (doc && Array.isArray(doc.bars) ? doc.bars : []);
    var byDay = {};
    raw.forEach(function (b) {
      if (!b) return;
      var t = b.time != null ? b.time : (b.t != null ? b.t : b.date);
      if (typeof t === 'string') t = Date.parse(t.length === 10 ? t + 'T00:00:00Z' : t);
      else if (typeof t === 'number' && t < 1e11) t = t * 1000;
      var c = num(b.close != null ? b.close : b.c);
      if (typeof t !== 'number' || !isFinite(t) || c == null || c <= 0) return;
      var o = num(b.open != null ? b.open : b.o), h = num(b.high != null ? b.high : b.h), l = num(b.low != null ? b.low : b.l);
      byDay[isoDay(t)] = { t: t, o: o != null && o > 0 ? o : c, h: h != null && h > 0 ? h : c, l: l != null && l > 0 ? l : c, c: c, v: num(b.value != null ? b.value : (b.volume != null ? b.volume : b.v)) };
    });
    return Object.keys(byDay).sort().map(function (k) { return byDay[k]; });
  }

  function closes(bars) { return bars.map(function (b) { return b.c; }); }
  function smaAt(xs, n, i) {
    if (i == null) i = xs.length - 1;
    if (i < n - 1) return null;
    var s = 0; for (var k = i - n + 1; k <= i; k++) s += xs[k];
    return s / n;
  }
  function smaSeries(xs, n) {
    var out = new Array(xs.length).fill(null), s = 0;
    for (var i = 0; i < xs.length; i++) { s += xs[i]; if (i >= n) s -= xs[i - n]; if (i >= n - 1) out[i] = s / n; }
    return out;
  }
  function emaSeries(xs, n) {
    var out = new Array(xs.length).fill(null), k = 2 / (n + 1), e = null;
    for (var i = 0; i < xs.length; i++) {
      if (i < n - 1) continue;
      if (e == null) { var s = 0; for (var j = i - n + 1; j <= i; j++) s += xs[j]; e = s / n; }
      else e = xs[i] * k + e * (1 - k);
      out[i] = e;
    }
    return out;
  }
  // Wilder's RSI.
  function rsiSeries(xs, n) {
    n = n || 14;
    var out = new Array(xs.length).fill(null);
    if (xs.length <= n) return out;
    var g = 0, l = 0;
    for (var i = 1; i <= n; i++) { var d = xs[i] - xs[i - 1]; if (d > 0) g += d; else l -= d; }
    g /= n; l /= n;
    out[n] = l === 0 ? 100 : 100 - 100 / (1 + g / l);
    for (var j = n + 1; j < xs.length; j++) {
      var dd = xs[j] - xs[j - 1];
      g = (g * (n - 1) + (dd > 0 ? dd : 0)) / n;
      l = (l * (n - 1) + (dd < 0 ? -dd : 0)) / n;
      out[j] = l === 0 ? 100 : 100 - 100 / (1 + g / l);
    }
    return out;
  }
  function macdSeries(xs) {
    var a = emaSeries(xs, 12), b = emaSeries(xs, 26);
    var line = xs.map(function (_, i) { return a[i] != null && b[i] != null ? a[i] - b[i] : null; });
    var start = line.findIndex(function (v) { return v != null; });
    var sig = new Array(xs.length).fill(null);
    if (start >= 0) { var s = emaSeries(line.slice(start), 9); s.forEach(function (v, i) { sig[start + i] = v; }); }
    return line.map(function (v, i) { return v != null && sig[i] != null ? v - sig[i] : null; });
  }

  // Change over a day, a week, a month, a quarter and a year. The base is the last close on or before that many
  // calendar days back (the day before for 1D). how 'pct' gives percent; 'bp' gives the change in basis points
  // (for yields quoted in percent).
  var SPANS = [{ id: 'd', label: 'Day', days: 0 }, { id: 'w', label: 'Week', days: 7 }, { id: 'm', label: 'Month', days: 30 },
    { id: 'q', label: 'Quarter', days: 91 }, { id: 'y', label: 'Year', days: 365 }];
  function periodChanges(bars, how) {
    var out = {};
    if (bars.length < 2) return out;
    var last = bars[bars.length - 1];
    SPANS.forEach(function (sp) {
      var base = null;
      if (!sp.days) base = bars[bars.length - 2];
      else { var cut = last.t - sp.days * DAY; for (var i = bars.length - 1; i >= 0; i--) if (bars[i].t <= cut) { base = bars[i]; break; } }
      if (!base) return;
      out[sp.id] = how === 'bp' ? round((last.c - base.c) * 100, 0) : round((last.c / base.c - 1) * 100, 2);
    });
    return out;
  }

  // Trend from the 50- and 200-day averages: up when price is over a rising 200-day with the 50-day above it,
  // down when price is under a falling 200-day with the 50-day below it, sideways otherwise.
  function trend(bars) {
    var xs = closes(bars), n = xs.length;
    if (n < 220) return null;
    var c = xs[n - 1], m50 = smaAt(xs, 50), m200 = smaAt(xs, 200), m200ago = smaAt(xs, 200, n - 21);
    var rising = m200 > m200ago, gap = (c / m200 - 1) * 100;
    var label = 'Sideways', tone = 'warn';
    if (c > m200 && m50 > m200 && rising) { label = 'Bullish'; tone = 'good'; }
    else if (c < m200 && m50 < m200 && !rising) { label = 'Bearish'; tone = 'bad'; }
    var why = (c > m200 ? 'above' : 'below') + ' the 200-day average (' + (gap >= 0 ? '+' : '') + gap.toFixed(1) + '%), which is ' + (rising ? 'rising' : 'falling') +
      '; the 50-day is ' + (m50 > m200 ? 'above' : 'below') + ' it';
    return { label: label, tone: tone, why: why, ma50: round(m50), ma200: round(m200), vs200: round(gap, 1), vs50: round((c / m50 - 1) * 100, 1), rising200: rising };
  }

  // The last time the 50-day crossed the 200-day.
  function lastCross(bars) {
    var xs = closes(bars), a = smaSeries(xs, 50), b = smaSeries(xs, 200);
    for (var i = xs.length - 1; i > 0; i--) {
      if (a[i] == null || b[i] == null || a[i - 1] == null || b[i - 1] == null) break;
      var now = a[i] - b[i], was = a[i - 1] - b[i - 1];
      if ((now > 0) !== (was > 0)) return { kind: now > 0 ? 'golden' : 'death', date: isoDay(bars[i].t), barsAgo: xs.length - 1 - i };
    }
    var n = xs.length - 1;
    if (a[n] == null || b[n] == null) return null;
    return { kind: a[n] > b[n] ? 'golden' : 'death', date: '', barsAgo: null, since: 'longer than the bars read' };
  }

  // Swing highs and lows: a bar higher (lower) than the k bars each side.
  function pivots(bars, k, from) {
    k = k || 3; from = from || 0;
    var hi = [], lo = [];
    for (var i = Math.max(k, from); i < bars.length - k; i++) {
      var h = true, l = true;
      for (var j = 1; j <= k; j++) {
        if (!(bars[i].h > bars[i - j].h && bars[i].h >= bars[i + j].h)) h = false;
        if (!(bars[i].l < bars[i - j].l && bars[i].l <= bars[i + j].l)) l = false;
      }
      if (h) hi.push(i);
      if (l) lo.push(i);
    }
    return { hi: hi, lo: lo };
  }

  // Early signs a trend may be turning, each one a plain fact about the bars.
  function reversalSigns(bars) {
    var xs = closes(bars), n = xs.length, out = [];
    if (n < 60) return out;
    var c = xs[n - 1];
    var r = rsiSeries(xs, 14), rn = r[n - 1];
    if (rn != null) out.push({ id: 'rsi', tone: rn >= 70 ? 'bad' : rn <= 30 ? 'good' : '', text: 'RSI ' + rn.toFixed(0) + (rn >= 70 ? ', overbought' : rn <= 30 ? ', oversold' : '') });
    // divergence: the last two swing lows (highs) in the last 60 bars against RSI at the same bars
    var p = pivots(bars, 3, n - 60);
    if (p.lo.length >= 2) {
      var a = p.lo[p.lo.length - 2], b = p.lo[p.lo.length - 1];
      if (bars[b].l < bars[a].l && r[b] != null && r[a] != null && r[b] > r[a] + 1 && n - 1 - b <= 15)
        out.push({ id: 'bulldiv', tone: 'good', text: 'Bullish divergence: a lower low on ' + isoDay(bars[b].t) + ' with a higher RSI low' });
    }
    if (p.hi.length >= 2) {
      var a2 = p.hi[p.hi.length - 2], b2 = p.hi[p.hi.length - 1];
      if (bars[b2].h > bars[a2].h && r[b2] != null && r[a2] != null && r[b2] < r[a2] - 1 && n - 1 - b2 <= 15)
        out.push({ id: 'beardiv', tone: 'bad', text: 'Bearish divergence: a higher high on ' + isoDay(bars[b2].t) + ' with a lower RSI high' });
    }
    var h = macdSeries(xs);
    for (var i = n - 1; i >= n - 5 && i > 0; i--) {
      if (h[i] == null || h[i - 1] == null) break;
      if ((h[i] > 0) !== (h[i - 1] > 0)) { out.push({ id: 'macd', tone: h[i] > 0 ? 'good' : 'bad', text: 'MACD turned ' + (h[i] > 0 ? 'up' : 'down') + (n - 1 - i ? ' ' + (n - 1 - i) + ' day' + (n - 1 - i > 1 ? 's' : '') + ' ago' : ' today') }); break; }
    }
    var m20 = smaSeries(xs, 20);
    if (m20[n - 1] != null) {
      var side = c > m20[n - 1], run = 0;
      for (var j = n - 2; j >= 20 && m20[j] != null && (xs[j] > m20[j]) !== side; j--) run++;
      if (run >= 8 && run < n) out.push({ id: 'ma20', tone: side ? 'good' : 'bad', text: 'Closed ' + (side ? 'above' : 'below') + ' the 20-day average after ' + run + ' days ' + (side ? 'below' : 'above') + ' it' });
    }
    var m50 = smaAt(xs, 50), m200 = smaAt(xs, 200);
    if (m200 != null && Math.abs(c / m200 - 1) < 0.015) out.push({ id: 'test200', tone: 'warn', text: 'Testing the 200-day average (' + ((c / m200 - 1) * 100).toFixed(1) + '%)' });
    if (m50 != null && m200 != null) {
      var gap = (m50 / m200 - 1) * 100, gapAgo = (smaAt(xs, 50, n - 11) / smaAt(xs, 200, n - 11) - 1) * 100;
      if (isFinite(gapAgo) && Math.abs(gap) < 2 && Math.abs(gap) < Math.abs(gapAgo))
        out.push({ id: 'crossnear', tone: gap > 0 ? 'bad' : 'good', text: 'The 50-day is ' + Math.abs(gap).toFixed(1) + '% ' + (gap > 0 ? 'above' : 'below') + ' the 200-day and closing in: a ' + (gap > 0 ? 'death' : 'golden') + ' cross is near' });
    }
    var hi = Math.max.apply(null, xs.slice(-252)), dd = (c / hi - 1) * 100;
    if (dd <= -5) out.push({ id: 'drawdown', tone: dd <= -20 ? 'bad' : 'warn', text: Math.abs(dd).toFixed(1) + '% below its 52-week high' + (dd <= -20 ? ' (bear market territory)' : dd <= -10 ? ' (a correction)' : '') });
    return out;
  }

  // Realised volatility: 20-day, annualised, with where it sits in the last year; ATR(14) as % of price.
  function volatility(bars) {
    var xs = closes(bars), n = xs.length;
    if (n < 40) return null;
    var rets = []; for (var i = 1; i < n; i++) rets.push(Math.log(xs[i] / xs[i - 1]));
    function sd(a) { var m = a.reduce(function (s, v) { return s + v; }, 0) / a.length; return Math.sqrt(a.reduce(function (s, v) { return s + (v - m) * (v - m); }, 0) / (a.length - 1)); }
    var vols = [];
    for (var j = 20; j <= rets.length; j++) vols.push(sd(rets.slice(j - 20, j)) * Math.sqrt(252) * 100);
    var now = vols[vols.length - 1], year = vols.slice(-252);
    var pct = year.filter(function (v) { return v <= now; }).length / year.length * 100;
    var tr = 0, k = 0;
    for (var t = n - 14; t < n; t++) { if (t < 1) continue; tr += Math.max(bars[t].h - bars[t].l, Math.abs(bars[t].h - bars[t - 1].c), Math.abs(bars[t].l - bars[t - 1].c)); k++; }
    return { vol20: round(now, 1), pctOfYear: round(pct, 0), atrPct: k ? round(tr / k / xs[n - 1] * 100, 2) : null, label: pct >= 80 ? 'high for its last year' : pct <= 20 ? 'low for its last year' : 'normal for its last year' };
  }

  // Green against red candles over the last n bars: how many, and how big their bodies are on average.
  function candles(bars, n) {
    n = n || 20;
    var b = bars.slice(-n);
    if (b.length < 10) return null;
    var g = [], r = [];
    b.forEach(function (x) { var body = Math.abs(x.c - x.o) / x.o * 100; if (x.c > x.o) g.push(body); else if (x.c < x.o) r.push(body); });
    var avg = function (a) { return a.length ? a.reduce(function (s, v) { return s + v; }, 0) / a.length : 0; };
    var gs = g.reduce(function (s, v) { return s + v; }, 0), rs = r.reduce(function (s, v) { return s + v; }, 0);
    var winner = gs > rs * 1.15 ? 'green' : rs > gs * 1.15 ? 'red' : 'even';
    return { bars: b.length, green: g.length, red: r.length, avgGreen: round(avg(g), 2), avgRed: round(avg(r), 2), sumGreen: round(gs, 1), sumRed: round(rs, 1), winner: winner };
  }

  // Classic patterns on swing points of the last ~150 bars. Each match says whether price has broken its
  // neckline (confirmed) or not yet (forming). Tolerance: the two tops (bottoms, shoulders) within 3%.
  function patterns(bars) {
    var n = bars.length, out = [];
    if (n < 60) return out;
    var from = Math.max(0, n - 150), p = pivots(bars, 5, from), c = bars[n - 1].c;
    var near = function (a, b, tol) { return Math.abs(a / b - 1) <= (tol || 0.03); };
    var minIn = function (i, j) { var m = Infinity; for (var k = i; k <= j; k++) m = Math.min(m, bars[k].l); return m; };
    var maxIn = function (i, j) { var m = -Infinity; for (var k = i; k <= j; k++) m = Math.max(m, bars[k].h); return m; };
    var H = p.hi, L = p.lo;
    if (H.length >= 2) {
      var a = H[H.length - 2], b = H[H.length - 1], neck = minIn(a, b);
      if (b - a >= 10 && near(bars[a].h, bars[b].h) && neck < Math.min(bars[a].h, bars[b].h) * 0.95)
        out.push({ id: 'dtop', tone: 'bad', name: 'Double top', state: c < neck ? 'confirmed' : 'forming', level: round(neck), text: 'tops ' + isoDay(bars[a].t) + ' and ' + isoDay(bars[b].t) + ', neckline ' + round(neck) });
    }
    if (L.length >= 2) {
      var a2 = L[L.length - 2], b2 = L[L.length - 1], neck2 = maxIn(a2, b2);
      if (b2 - a2 >= 10 && near(bars[a2].l, bars[b2].l) && neck2 > Math.max(bars[a2].l, bars[b2].l) * 1.05)
        out.push({ id: 'dbottom', tone: 'good', name: 'Double bottom', state: c > neck2 ? 'confirmed' : 'forming', level: round(neck2), text: 'bottoms ' + isoDay(bars[a2].t) + ' and ' + isoDay(bars[b2].t) + ', neckline ' + round(neck2) });
    }
    if (H.length >= 3) {
      var s1 = H[H.length - 3], hd = H[H.length - 2], s2 = H[H.length - 1];
      if (bars[hd].h > bars[s1].h * 1.02 && bars[hd].h > bars[s2].h * 1.02 && near(bars[s1].h, bars[s2].h, 0.04)) {
        var nk = Math.min(minIn(s1, hd), minIn(hd, s2));
        out.push({ id: 'hs', tone: 'bad', name: 'Head and shoulders', state: c < nk ? 'confirmed' : 'forming', level: round(nk), text: 'head ' + isoDay(bars[hd].t) + ', neckline ' + round(nk) });
      }
    }
    if (L.length >= 3) {
      var t1 = L[L.length - 3], hd2 = L[L.length - 2], t2 = L[L.length - 1];
      if (bars[hd2].l < bars[t1].l * 0.98 && bars[hd2].l < bars[t2].l * 0.98 && near(bars[t1].l, bars[t2].l, 0.04)) {
        var nk2 = Math.max(maxIn(t1, hd2), maxIn(hd2, t2));
        out.push({ id: 'ihs', tone: 'good', name: 'Inverse head and shoulders', state: c > nk2 ? 'confirmed' : 'forming', level: round(nk2), text: 'head ' + isoDay(bars[hd2].t) + ', neckline ' + round(nk2) });
      }
    }
    return out;
  }

  // ---- fear and greed: five market inputs, each ranked against its own last year (0 = lowest, 100 = highest) ----
  function byDay(bars) { var m = {}; bars.forEach(function (b) { m[isoDay(b.t)] = b.c; }); return m; }
  function retN(xs, i, n) { return i >= n ? xs[i] / xs[i - n] - 1 : null; }
  function rankIn(vals, i, w) {
    var v = vals[i]; if (v == null) return null;
    var win = vals.slice(Math.max(0, i - w + 1), i + 1).filter(function (x) { return x != null; });
    if (win.length < Math.min(w, 120)) return null;
    return win.filter(function (x) { return x <= v; }).length / win.length * 100;
  }
  var FG_INPUTS = [
    { id: 'momentum', short: 'Momentum', label: 'S&P 500 against its 125-day average' },
    { id: 'strength', short: 'Strength (RSI)', label: 'S&P 500 14-day RSI' },
    { id: 'vix', short: 'Volatility (VIX)', label: 'VIX against its 50-day average (low VIX = greed)' },
    { id: 'haven', short: 'Stocks vs bonds', label: 'Stocks against Treasuries, 20 days (SPY vs TLT)' },
    { id: 'junk', short: 'Junk bond demand', label: 'Junk bonds against Treasuries, 20 days (HYG vs IEF)' },
  ];
  function fgLabel(v) { return v == null ? '' : v < 25 ? 'Extreme fear' : v < 45 ? 'Fear' : v <= 55 ? 'Neutral' : v <= 75 ? 'Greed' : 'Extreme greed'; }
  function fearGreed(s) {
    var spx = s.spx || [];
    if (spx.length < 260) return null;
    var days = spx.map(function (b) { return isoDay(b.t); }), xs = closes(spx), n = xs.length;
    var m125 = smaSeries(xs, 125), r14 = rsiSeries(xs, 14);
    var comp = { momentum: xs.map(function (c, i) { return m125[i] != null ? c / m125[i] - 1 : null; }), strength: r14 };
    // Each series on the S&P 500's days; a missing day carries the last close forward (holidays differ a little).
    var align = function (bars) { var m = byDay(bars || []), last = null; return days.map(function (d) { if (m[d] != null) last = m[d]; return last; }); };
    var vix = align(s.vix);
    var vixM = vix.map(function (v, i) { if (i < 49) return null; var t = 0; for (var k = i - 49; k <= i; k++) { if (vix[k] == null) return null; t += vix[k]; } return t / 50; });
    comp.vix = vix.map(function (v, i) { return v != null && vixM[i] != null ? -(v / vixM[i] - 1) : null; });
    var pair = function (a, b) {
      var A = align(a), B = align(b);
      return A.map(function (_, i) { if (i < 20 || A[i] == null || B[i] == null || A[i - 20] == null || B[i - 20] == null) return null; return (A[i] / A[i - 20] - 1) - (B[i] / B[i - 20] - 1); });
    };
    comp.haven = pair(s.spy, s.tlt);
    comp.junk = pair(s.hyg, s.ief);
    var at = function (i) {
      var parts = FG_INPUTS.map(function (f) { var r = rankIn(comp[f.id], i, 252); return { id: f.id, short: f.short, label: f.label, score: r == null ? null : round(r, 0) }; });
      var got = parts.filter(function (p) { return p.score != null; });
      if (got.length < 3) return null;
      var v = got.reduce(function (t, p) { return t + p.score; }, 0) / got.length;
      return { value: round(v, 0), label: fgLabel(v), parts: parts, date: days[i] };
    };
    var now = at(n - 1);
    if (!now) return null;
    var wk = at(n - 6), mo = at(n - 22);
    now.weekAgo = wk ? wk.value : null;
    now.monthAgo = mo ? mo.value : null;
    return now;
  }

  return { barsOf: barsOf, closes: closes, smaAt: smaAt, smaSeries: smaSeries, emaSeries: emaSeries, rsiSeries: rsiSeries, macdSeries: macdSeries,
    SPANS: SPANS, periodChanges: periodChanges, trend: trend, lastCross: lastCross, pivots: pivots, reversalSigns: reversalSigns,
    volatility: volatility, candles: candles, patterns: patterns, fearGreed: fearGreed, fgLabel: fgLabel, FG_INPUTS: FG_INPUTS, isoDay: isoDay };
}));
