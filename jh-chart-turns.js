/* JustHodl top, bottom and trend reversal studies (2026-12-16, Khalid: "Add all the indicators that would help pick a top, bottom
 * and trend reversal"; "Next to indicators add an icon for Top, one for Bottom and one for Trend Reversal").
 *
 * Pure functions on real bars and real series (no network here, no DOM, nothing invented). The chart engine hands in its bars,
 * and for the market-wide studies the S&P 500 daily bars and the FRED / Cboe series it reads through its own loader.
 *
 *   TOP (shown when the backtest beats chance; the others stay in the file and the backtest, with their honest record)
 *     credt  Credit warning: the high-yield spread (ICE BofA US High Yield OAS) widens well off its 6-month low while the
 *            S&P 500 is still near its high (credit usually turns first).                                   SHOWN
 *     ewd    Equal-weight breadth divergence: the S&P 500 near its high while the equal-weight S&P 500 lags it (fewer
 *            stocks carry the index).                                                                         SHOWN
 *     dist   Distribution days (O'Neil), obvd volume divergence at the high (Granville), vixd VIX divergence at the high,
 *     wmacd  weekly MACD divergence, rutd small caps lag at the high, defl defensive (utilities) lead: tested, no better than
 *            chance on the S&P 500 since 1996, so not shown.
 *   BOTTOM
 *     ftd    Follow-through day (O'Neil): after a real decline, a rally attempt that on day 4 or later gains at least the tuned
 *            amount on more volume than the day before, without undercutting the attempt's low.
 *     wrsi   Weekly RSI washout: weekly RSI(14) under 30, then turning up.
 *     vixs   VIX spike reversal: the VIX far above its 50-day mean, then back under it (panic peaked).
 *     vixt   VIX term structure flip: 30-day VIX above 3-month VIX (inverted, fear priced now), then back below it.
 *     credb  Credit relief: after the high-yield spread blows out above its 1-year median, it comes off its 3-month peak.
 *   TREND REVERSAL
 *     faber  10-month trend switch (Mebane Faber): a month closes on the other side of the 10-month average of month-end
 *            closes, with 12-month momentum on the same side.
 *     roct   ROC trend switch (Khalid, Dec 16: "One of the rate of change is supposed to show us trend reversal perfectly",
 *            tested on Bitcoin): the 1-year rate of change, smoothed 30 days, turns 20 points off its extreme while price has
 *            crossed its 100-day average the same way. Tuned on Bitcoin 2014-2020, checked on 2021-2026.
 *
 * stats(...) and the STATS table below come from scripts/turns_backtest.js on the exact bars the chart draws (ops 8011,
 * ops 8120): tuned on 1996-2012, then checked on 2013 to Dec 2026, which the tuning never saw. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHTurns = factory();
})(typeof window === "object" ? window : globalThis, function () {
  "use strict";
  var VERSION = "1.0.0";
  function num(x) { return typeof x === "number" && isFinite(x); }

  /* ---------- helpers ---------- */
  function clean(bars) {
    return (bars || []).filter(function (b) { return b && num(b.close) && b.close > 0 && num(b.time); }).map(function (b) {
      return { time: b.time, open: num(b.open) ? b.open : b.close, high: num(b.high) ? b.high : b.close, low: num(b.low) ? b.low : b.close,
        close: b.close, volume: num(b.volume) && b.volume > 0 ? b.volume : null };
    });
  }
  function dayKey(t) { return Math.floor(t / 86400); }
  /* A daily series [{time,value}] put onto the bars' days: the last known value at or before each bar's day (no look-ahead). */
  function align(bars, ser) {
    var out = new Array(bars.length), m = (ser || []).filter(function (p) { return p && num(p.value) && num(p.time); })
      .map(function (p) { return { d: dayKey(p.time), v: p.value }; }).sort(function (a, b) { return a.d - b.d; });
    var j = 0, last = null, lastD = null;
    for (var i = 0; i < bars.length; i++) {
      var d = dayKey(bars[i].time);
      while (j < m.length && m[j].d <= d) { last = m[j].v; lastD = m[j].d; j++; }
      out[i] = last !== null && d - lastD <= 7 ? last : null;
    }
    return out;
  }
  function rollMax(a, n, i) { var m = -Infinity; for (var k = Math.max(0, i - n + 1); k <= i; k++) if (num(a[k]) && a[k] > m) m = a[k]; return m === -Infinity ? null : m; }
  function rollMin(a, n, i) { var m = Infinity; for (var k = Math.max(0, i - n + 1); k <= i; k++) if (num(a[k]) && a[k] < m) m = a[k]; return m === Infinity ? null : m; }
  function smaAt(a, n, i) { if (i < n - 1) return null; var s = 0; for (var k = i - n + 1; k <= i; k++) { if (!num(a[k])) return null; s += a[k]; } return s / n; }
  function sdAt(a, n, i, m) { var s = 0; for (var k = i - n + 1; k <= i; k++) s += (a[k] - m) * (a[k] - m); return Math.sqrt(s / n); }
  function medianAt(a, n, i) { var w = []; for (var k = Math.max(0, i - n + 1); k <= i; k++) if (num(a[k])) w.push(a[k]); if (w.length < n / 2) return null; w.sort(function (x, y) { return x - y; }); return w[w.length >> 1]; }
  function nearHigh(c, i, n, pct) { var h = rollMax(c, n, i); return h != null && c[i] >= h * (1 - pct); }

  /* ---------- defaults (the tuned values, from scripts/turns_backtest.js) ---------- */
  var P = {"dist":{"k":7,"near":0.08,"gap":30},
    "obvd":{"n":42,"sep":5,"gap":30},
    "vixd":{"rise":0.25,"near":0.04,"gap":30},
    "credt":{"widen":0.3,"near":0.03,"gap":60},
    "ewd":{"near":0.02,"lag":0.01,"gap":30},
    "ftd":{"decl":0.15,"gain":0.017,"maxDay":25},
    "vixs":{"over":1.5,"gap":20},
    "vixt":{"inv":1.05,"back":1,"gap":20},
    "credb":{"stress":1.8,"off":0.1,"gap":60},
    "faber":{"n":10,"mom":1},
    "rutd":{"near":0.04,"lag":0.06,"gap":30},
    "defl":{"near":0.04,"lead":0.12,"gap":30},
    "wrsi":{"lo":30,"up":3},
    "wmacd":{"look":26,"sep":8,"gap":13},
    "roct":{"mode":"swing","p":365,"s":30,"band":20,"conf":1,"cma":100}};
  function opt(id, o) { var p = {}, k, d = P[id] || {}; for (k in d) p[k] = d[k]; if (o) for (k in o) if (o[k] != null) p[k] = o[k]; return p; }
  function gapOk(last, i, gap) { return last == null || i - last >= gap; }

  /* ---------- TOP ---------- */
  function dist(bars, o) {
    o = opt("dist", o); var b = clean(bars), n = b.length, c = b.map(function (x) { return x.close; }), live = [], count = new Array(n), ev = [], last = null, i, k;
    for (i = 0; i < n; i++) {
      if (i && b[i].volume != null && b[i - 1].volume != null && c[i] <= c[i - 1] * (1 - 0.002) && b[i].volume > b[i - 1].volume) live.push({ i: i, px: c[i] });
      live = live.filter(function (x) { return i - x.i < 25 && c[i] < x.px * 1.05; });
      count[i] = b[i].volume != null ? live.length : null;
      if (count[i] != null && count[i] >= o.k && (i === 0 || count[i - 1] == null || count[i - 1] < o.k) && nearHigh(c, i, 252, o.near) && gapOk(last, i, o.gap)) {
        ev.push({ i: i, time: b[i].time, dir: -1, text: "DIST " + count[i] }); last = i;
      }
    }
    var line = []; for (k = 0; k < n; k++) if (count[k] != null) line.push({ time: b[k].time, value: count[k] });
    return { bars: b, events: ev, line: line, level: o.k, last: count[n - 1] };
  }
  function obvd(bars, o) {
    o = opt("obvd", o); var b = clean(bars), n = b.length, c = b.map(function (x) { return x.close; }), obv = new Array(n), ev = [], last = null, prevDiv = null, i;
    if (b.some(function (x) { return x.volume == null; })) {
      var have = b.filter(function (x) { return x.volume != null; }).length; if (have < n * 0.9) return { bars: b, events: [], line: [] };
    }
    obv[0] = 0; for (i = 1; i < n; i++) { var v = b[i].volume || 0; obv[i] = obv[i - 1] + (c[i] > c[i - 1] ? v : c[i] < c[i - 1] ? -v : 0); }
    for (i = o.n; i < n; i++) {
      var hiP = rollMax(c, o.n, i - 1), hiO = rollMax(obv, o.n, i - 1);
      if (c[i] > hiP && obv[i] < hiO) {
        if (prevDiv != null && i - prevDiv >= o.sep && i - prevDiv <= o.n && gapOk(last, i, o.gap)) { ev.push({ i: i, time: b[i].time, dir: -1, text: "OBV DIV" }); last = i; }
        prevDiv = i;
      }
    }
    var line = []; for (i = 0; i < n; i++) line.push({ time: b[i].time, value: obv[i] });
    return { bars: b, events: ev, line: line };
  }
  /* market-wide studies: spx = S&P 500 daily bars, ext = aligned arrays */
  function vixd(spx, vix, o) {
    o = opt("vixd", o); var b = clean(spx), n = b.length, c = b.map(function (x) { return x.close; }), v = align(b, vix), ev = [], last = null, line = [], i;
    for (i = 63; i < n; i++) {
      if (!num(v[i])) continue;
      var lo = rollMin(v, 63, i); var r = lo ? v[i] / lo - 1 : null;
      if (r != null) line.push({ time: b[i].time, value: r * 100 });
      if (r != null && r >= o.rise && nearHigh(c, i, 252, o.near) && gapOk(last, i, o.gap)) { ev.push({ i: i, time: b[i].time, dir: -1, text: "VIX DIV" }); last = i; }
    }
    return { bars: b, events: ev, line: line, level: o.rise * 100 };
  }
  function credt(spx, spread, o) {
    o = opt("credt", o); var b = clean(spx), n = b.length, c = b.map(function (x) { return x.close; }), s = align(b, spread), ev = [], last = null, line = [], i;
    for (i = 126; i < n; i++) {
      if (!num(s[i])) continue;
      var lo = rollMin(s, 126, i); var r = lo ? s[i] / lo - 1 : null;
      if (r != null) line.push({ time: b[i].time, value: r * 100 });
      if (r != null && r >= o.widen && nearHigh(c, i, 252, o.near) && gapOk(last, i, o.gap)) { ev.push({ i: i, time: b[i].time, dir: -1, text: "CREDIT" }); last = i; }
    }
    return { bars: b, events: ev, line: line, level: o.widen * 100 };
  }
  function ewd(spx, ew, o, key, text) {
    o = opt(key || "ewd", o); var b = clean(spx), n = b.length, c = b.map(function (x) { return x.close; }), e = align(b, ew), ratio = new Array(n), ev = [], last = null, line = [], i;
    for (i = 0; i < n; i++) ratio[i] = num(e[i]) ? e[i] / c[i] : null;
    for (i = 126; i < n; i++) {
      if (!num(ratio[i])) continue;
      var hi = rollMax(ratio, 126, i), lo63 = rollMin(ratio, 63, i - 1);
      var lag = hi ? 1 - ratio[i] / hi : null;
      if (lag != null) line.push({ time: b[i].time, value: -lag * 100 });
      if (lag != null && lo63 != null && ratio[i] < lo63 && lag >= o.lag && nearHigh(c, i, 252, o.near) && gapOk(last, i, o.gap)) { ev.push({ i: i, time: b[i].time, dir: -1, text: text || "EW LAG" }); last = i; }
    }
    return { bars: b, events: ev, line: line, level: -o.lag * 100 };
  }

  /* small caps falling behind at the S&P 500 high: same test as ewd on the Russell 2000 */
  function rutd(spx, rut, o) { return ewd(spx, rut, o, "rutd", "SMALL LAG"); }
  /* utilities leading at the S&P 500 high: money hiding in defensives while the index still rises */
  function defl(spx, util, o) {
    o = opt("defl", o); var b = clean(spx), n = b.length, c = b.map(function (x) { return x.close; }), u = align(b, util), ratio = new Array(n), ev = [], last = null, line = [], i;
    for (i = 0; i < n; i++) ratio[i] = num(u[i]) ? u[i] / c[i] : null;
    for (i = 126; i < n; i++) {
      if (!num(ratio[i])) continue;
      var lo = rollMin(ratio, 126, i), hi63 = rollMax(ratio, 63, i - 1);
      var lead = lo ? ratio[i] / lo - 1 : null;
      if (lead != null) line.push({ time: b[i].time, value: lead * 100 });
      if (lead != null && hi63 != null && ratio[i] > hi63 && lead >= o.lead && nearHigh(c, i, 252, o.near) && gapOk(last, i, o.gap)) { ev.push({ i: i, time: b[i].time, dir: -1, text: "DEFENSIVE" }); last = i; }
    }
    return { bars: b, events: ev, line: line, level: o.lead * 100 };
  }

  /* weekly MACD(12,26) divergence: a new 52-week closing high while the weekly MACD line is under its value at the earlier high */
  function weeks(b) { var wk = []; for (var i = 0; i < b.length; i++) { var w = Math.floor((dayKey(b[i].time) + 3) / 7); if (i + 1 >= b.length || Math.floor((dayKey(b[i + 1].time) + 3) / 7) !== w) wk.push(i); } return wk; }
  function wmacd(bars, o) {
    o = opt("wmacd", o); var b = clean(bars), wk = weeks(b), m = wk.length, c = wk.map(function (i) { return b[i].close; }), ev = [], line = [], last = null;
    var e12 = c[0], e26 = c[0], mac = new Array(m), k;
    for (k = 0; k < m; k++) { e12 += (c[k] - e12) * 2 / 13; e26 += (c[k] - e26) * 2 / 27; mac[k] = (e12 - e26) / c[k] * 100; if (k >= 26) line.push({ time: b[wk[k]].time, value: mac[k] }); }
    for (k = 30; k < m; k++) {
      var hi = rollMax(c, o.look, k - 1); if (hi == null || c[k] <= hi) continue;
      /* the earlier high: the highest close from look weeks back to sep weeks back */
      var j = -1, best = -Infinity; for (var q = Math.max(26, k - o.look); q <= k - o.sep; q++) if (c[q] > best) { best = c[q]; j = q; }
      if (j < 0 || best < hi * 0.97) continue;
      if (mac[k] < mac[j] && (last == null || k - last >= o.gap)) { ev.push({ i: wk[k], time: b[wk[k]].time, dir: -1, text: "WEEKLY MACD DIV" }); last = k; }
    }
    return { bars: b, events: ev, line: line, level: 0 };
  }

  /* ---------- BOTTOM ---------- */
  function ftd(bars, o) {
    o = opt("ftd", o); var b = clean(bars), n = b.length, c = b.map(function (x) { return x.close; }), ev = [], i;
    var peak = c[0], peakI = 0, lowI = null, attempt = null, armed = false;
    for (i = 1; i < n; i++) {
      if (c[i] > peak) { peak = c[i]; peakI = i; armed = false; lowI = null; attempt = null; continue; }
      if (c[i] <= peak * (1 - o.decl)) armed = true;
      if (!armed) continue;
      if (lowI == null || b[i].low < b[lowI].low) { lowI = i; attempt = null; continue; }
      if (attempt == null) { if (c[i] > c[i - 1]) attempt = { start: lowI, day1: i, done: false }; continue; }
      if (attempt.done) continue;
      var day = i - attempt.day1 + 1;
      if (day > o.maxDay) { attempt = null; continue; }
      if (day >= 4 && c[i] >= c[i - 1] * (1 + o.gain) && b[i].volume != null && b[i - 1].volume != null && b[i].volume > b[i - 1].volume) {
        ev.push({ i: i, time: b[i].time, dir: 1, text: "FTD d" + day }); attempt.done = true;
        /* one follow-through per decline: wait for a new high or a new low before another */
        armed = false; peak = c[i]; peakI = i; lowI = null; attempt = null;
      }
    }
    return { bars: b, events: ev, line: [] };
  }
  function vixs(spx, vix, o) {
    o = opt("vixs", o); var b = clean(spx), n = b.length, v = align(b, vix), ev = [], last = null, line = [], wasOut = false, i;
    for (i = 50; i < n; i++) {
      if (!num(v[i])) { wasOut = false; continue; }
      var m20 = smaAt(v, 20, i), m50 = smaAt(v, 50, i);
      if (m20 == null || m50 == null) continue;
      var up = m20 + 2 * sdAt(v, 20, i, m20);
      line.push({ time: b[i].time, value: v[i] / m50 });
      var out = v[i] > up && v[i] >= m50 * o.over;
      if (wasOut && v[i] <= up && gapOk(last, i, o.gap)) { ev.push({ i: i, time: b[i].time, dir: 1, text: "VIX SPIKE" }); last = i; }
      wasOut = out || (wasOut && v[i] > up);
    }
    return { bars: b, events: ev, line: line, level: o.over };
  }
  function vixt(spx, vix, vix3m, o) {
    o = opt("vixt", o); var b = clean(spx), n = b.length, v = align(b, vix), w = align(b, vix3m), ev = [], last = null, line = [], inv = false, i;
    for (i = 0; i < n; i++) {
      if (!num(v[i]) || !num(w[i]) || w[i] <= 0) continue;
      var r = v[i] / w[i]; line.push({ time: b[i].time, value: r });
      if (r >= o.inv) inv = true;
      else if (inv && r <= o.back) { if (gapOk(last, i, o.gap)) { ev.push({ i: i, time: b[i].time, dir: 1, text: "VIX CURVE" }); last = i; } inv = false; }
    }
    return { bars: b, events: ev, line: line, level: o.inv };
  }
  function credb(spx, spread, o) {
    o = opt("credb", o); var b = clean(spx), n = b.length, s = align(b, spread), ev = [], last = null, line = [], stressed = false, i;
    for (i = 252; i < n; i++) {
      if (!num(s[i])) continue;
      var med = medianAt(s, 252, i), hi = rollMax(s, 63, i);
      if (med == null || hi == null) continue;
      line.push({ time: b[i].time, value: s[i] / med });
      if (hi >= med * o.stress) stressed = true;
      if (stressed && s[i] <= hi * (1 - o.off) && gapOk(last, i, o.gap)) { ev.push({ i: i, time: b[i].time, dir: 1, text: "CREDIT EASE" }); last = i; stressed = false; }
    }
    return { bars: b, events: ev, line: line, level: o.stress };
  }

  /* weekly RSI(14) washed out under `lo`, then back up by `up` points: the weekly low is in */
  function wrsi(bars, o) {
    o = opt("wrsi", o); var b = clean(bars), n = b.length, ev = [], line = [], i;
    var wk = []; /* index of the last bar of each week */
    for (i = 0; i < n; i++) { var w = Math.floor((dayKey(b[i].time) + 3) / 7); if (i + 1 >= n || Math.floor((dayKey(b[i + 1].time) + 3) / 7) !== w) wk.push(i); }
    var ag = null, al = null, armed = false, minR = 100;
    for (var k = 1; k < wk.length; k++) {
      var ch = b[wk[k]].close - b[wk[k - 1]].close, g = Math.max(ch, 0), l = Math.max(-ch, 0);
      if (k <= 14) { ag = (ag || 0) + g / 14; al = (al || 0) + l / 14; if (k < 14) continue; }
      else { ag = (ag * 13 + g) / 14; al = (al * 13 + l) / 14; }
      var r = al === 0 ? 100 : 100 - 100 / (1 + ag / al);
      line.push({ time: b[wk[k]].time, value: r });
      if (r < o.lo) { armed = true; minR = Math.min(minR, r); continue; }
      if (armed && r >= minR + o.up) { ev.push({ i: wk[k], time: b[wk[k]].time, dir: 1, text: "WEEKLY RSI" }); armed = false; minR = 100; }
      if (r > 50) { armed = false; minR = 100; }
    }
    return { bars: b, events: ev, line: line, level: o.lo };
  }

  /* ---------- TREND REVERSAL ---------- */
  function monthEnds(b) {
    var out = [], i;
    for (i = 0; i < b.length; i++) {
      var d = new Date(b[i].time * 1000), nx = i + 1 < b.length ? new Date(b[i + 1].time * 1000) : null;
      if (!nx || nx.getUTCMonth() !== d.getUTCMonth()) out.push(i);
    }
    return out;
  }
  function faber(bars, o) {
    o = opt("faber", o); var b = clean(bars), me = monthEnds(b), mc = me.map(function (i) { return b[i].close; }), ev = [], state = 0, line = [], j;
    /* the last month on the chart may still be forming: it is judged only once it has closed (a later month exists) */
    var closedTo = me.length && me[me.length - 1] === b.length - 1 && b.length ? me.length - 2 : me.length - 1;
    for (j = o.n - 1; j < me.length; j++) {
      var m = smaAt(mc, o.n, j); if (m == null) continue;
      line.push({ time: b[me[j]].time, value: m });
      if (j > closedTo) break;
      var above = mc[j] > m, mom = j >= 12 ? mc[j] / mc[j - 12] - 1 : null;
      var want = above ? 1 : -1;
      if (o.mom && mom != null && (want > 0 ? mom <= 0 : mom >= 0)) want = state; /* both must agree to switch */
      if (want !== state && state !== 0) ev.push({ i: me[j], time: b[me[j]].time, dir: want, text: want > 0 ? "TREND UP" : "TREND DOWN" });
      if (want !== 0) state = want;
    }
    /* daily line of the 10-month average (steps once a month) */
    var dl = [], k = 0;
    for (var i = 0; i < b.length; i++) { while (k + 1 < line.length && line[k + 1].time <= b[i].time) k++; if (line.length && line[0].time <= b[i].time) dl.push({ time: b[i].time, value: line[k].value }); }
    return { bars: b, events: ev, line: dl, state: state };
  }

  /* ROC trend switch (his Dec 16 ask: "One of the rate of change is supposed to show us trend reversal perfectly ... Test it in
     bitcoin"). One rate-of-change line, chosen by testing on Bitcoin and the S&P 500 (see scripts/turns_backtest.js):
       kst    Pring's Know Sure Thing: 10/15/20/30-bar rate of change, smoothed 10/10/10/15, weighted 1-4, against its own signal line
       ema    rate of change of a smoothed price (EMA f*10) over f*21 bars, against zero
       acc    rate of change of the rate of change: f*21-bar ROC minus its value f*10 bars ago, smoothed, against zero
       multi  1, 3 and 6 month (f*21, f*63, f*126 bars) rates of change all on the same side
     `f` stretches every period (1 = S&P 500 sessions; about 1.45 for a market that trades every day, like Bitcoin).
     A switch needs `conf` closes in a row on the new side and must clear `band` (in the line's own units). */
  function emaArr(a, n) { var o = new Array(a.length), k = 2 / (n + 1), e = null; for (var i = 0; i < a.length; i++) { if (!num(a[i])) { o[i] = e; continue; } e = e == null ? a[i] : e + (a[i] - e) * k; o[i] = e; } return o; }
  function smaArr(a, n) { var o = new Array(a.length), sum = 0, cnt = 0, q = []; for (var i = 0; i < a.length; i++) { q.push(a[i]); if (num(a[i])) { sum += a[i]; cnt++; } if (q.length > n) { var x = q.shift(); if (num(x)) { sum -= x; cnt--; } } o[i] = q.length === n && cnt === n ? sum / n : null; } return o; }
  function rocArr(c, n) { var o = new Array(c.length); for (var i = 0; i < c.length; i++) o[i] = i >= n && c[i - n] > 0 ? (c[i] / c[i - n] - 1) * 100 : null; return o; }
  function roct(bars, o) {
    o = opt("roct", o); var b = clean(bars), n = b.length, c = b.map(function (x) { return x.close; }), f = o.f || 1, R = function (x) { return Math.max(1, Math.round(x * f)); };
    var line, sig = null, i;
    if (o.mode === "kst") {
      var a1 = smaArr(rocArr(c, R(10)), R(10)), a2 = smaArr(rocArr(c, R(15)), R(10)), a3 = smaArr(rocArr(c, R(20)), R(10)), a4 = smaArr(rocArr(c, R(30)), R(15));
      line = c.map(function (_, k) { return num(a1[k]) && num(a2[k]) && num(a3[k]) && num(a4[k]) ? a1[k] + 2 * a2[k] + 3 * a3[k] + 4 * a4[k] : null; });
      sig = smaArr(line, R(o.sig || 9));
    } else if (o.mode === "ema") {
      line = rocArr(emaArr(c, R(10)), R(21));
    } else if (o.mode === "acc") {
      var r1 = rocArr(c, R(21)); line = emaArr(r1.map(function (v, k) { return num(v) && num(r1[k - R(10)]) ? v - r1[k - R(10)] : null; }), R(5));
    } else if (o.mode === "zero") { /* p-bar rate of change, smoothed over s bars, against zero */
      line = emaArr(rocArr(c, R(o.p || 63)), Math.max(1, R(o.s || 1)));
    } else if (o.mode === "swing") { /* the smoothed rate of change turns: it comes `band` points off its own extreme */
      /* band in standard deviations of the line's own past (bandSd) fits every market; band alone is in rate-of-change points */
      var zr = emaArr(rocArr(c, R(o.p || 63)), Math.max(1, R(o.s || 5))), ext = null, dirS = 0, sq = 0, sm = 0, sn = 0, vn = 0, vs = 0, vq = 0; line = new Array(n);
      for (var z = 0; z < n; z++) {
        var zv = zr[z]; if (!num(zv)) { line[z] = null; continue; }
        sn++; sm += zv; sq += zv * zv;
        if (z) { var lr = Math.log(c[z] / c[z - 1]); if (isFinite(lr)) { vn++; vs += lr; vq += lr * lr; } }
        var bd = o.bandVol ? (vn >= 126 ? o.bandVol * Math.sqrt(Math.max(0, vq / vn - (vs / vn) * (vs / vn)) * 252 * f) : null) : o.bandSd ? (sn >= 126 ? o.bandSd * Math.sqrt(Math.max(0, sq / sn - (sm / sn) * (sm / sn))) : null) : (o.band || 5);
        if (ext == null || bd == null) { ext = zv; line[z] = 0; continue; }
        if (dirS >= 0) { if (zv > ext) ext = zv; else if (zv <= ext - bd) { dirS = -1; ext = zv; } }
        else { if (zv < ext) ext = zv; else if (zv >= ext + bd) { dirS = 1; ext = zv; } }
        line[z] = dirS;
      }
    } else { /* multi */
      var m1 = rocArr(c, R(21)), m3 = rocArr(c, R(63)), m6 = rocArr(c, R(126));
      line = c.map(function (_, k) { if (!num(m1[k]) || !num(m3[k]) || !num(m6[k])) return null; var s1 = (m1[k] > 0) + (m3[k] > 0) + (m6[k] > 0); return s1 === 3 ? 1 : s1 === 0 ? -1 : 0; });
    }
    var ev = [], out = [], state = 0, run = 0, cand = 0, cm = o.cma ? emaArr(c, R(o.cma)) : null;
    for (i = 0; i < n; i++) {
      var v = line[i]; if (!num(v)) continue;
      var ref = sig ? sig[i] : 0; if (!num(ref)) continue;
      out.push({ time: b[i].time, value: v });
      var side = v > ref + (o.band || 0) ? 1 : v < ref - (o.band || 0) ? -1 : 0;
      if (o.mode === "multi" || o.mode === "swing") side = v;
      if (side === 0 || side === state) { run = 0; cand = 0; continue; }
      if (side !== cand) { cand = side; run = 0; }
      run++;
      if (cm && num(cm[i]) && (side > 0 ? c[i] <= cm[i] : c[i] >= cm[i])) continue; /* price has not yet crossed its own average the same way */
      if (run >= (o.conf || 1)) {
        if (state !== 0) ev.push({ i: i, time: b[i].time, dir: side, text: side > 0 ? "ROC UP" : "ROC DOWN" });
        state = side; run = 0; cand = 0;
      }
    }
    return { bars: b, events: ev, line: out, signal: sig ? b.map(function (x, k) { return num(sig[k]) ? { time: x.time, value: sig[k] } : null; }).filter(Boolean) : null, state: state };
  }

  /* the ROC switch was tuned on Bitcoin, which trades every day: on a market that trades 5 days a week every period is
     stretched to the same calendar length (f = 252/365), and the band is scaled by how much this market moves vs Bitcoin */
  function sevenDay(bars) { var b = clean(bars), wk = 0, i; for (i = 0; i < b.length; i++) { var dw = new Date(b[i].time * 1000).getUTCDay(); if (dw === 0 || dw === 6) wk++; } return b.length > 0 && wk / b.length > 0.1; }
  function rocAuto(bars, o) {
    var p = opt("roct", o), b = clean(bars); if (o && o.f != null) return p;
    var wk = 0, i; for (i = 0; i < b.length; i++) { var dw = new Date(b[i].time * 1000).getUTCDay(); if (dw === 0 || dw === 6) wk++; }
    var daily7 = b.length && wk / b.length > 0.1;
    p.f = daily7 ? 1 : 252 / 365;
    var s1 = 0, q1 = 0, n1 = 0; for (i = 1; i < b.length; i++) { var r = Math.log(b[i].close / b[i - 1].close); if (isFinite(r)) { s1 += r; q1 += r * r; n1++; } }
    var v = n1 > 100 ? Math.sqrt(Math.max(0, q1 / n1 - (s1 / n1) * (s1 / n1))) : p.refVol;
    if (!daily7 && p.refVol) p.band = p.band * (v * Math.sqrt(252)) / (p.refVol * Math.sqrt(365));
    return p;
  }
  /* ---------- testing: turning points and scoring ---------- */
  /* Zigzag on closes: a top is the highest close before a fall of at least th; a bottom the lowest close before a rise of th. */
  function turns(b, th) {
    var c = b.map(function (x) { return x.close; }), out = [], dir = 0, ext = 0, hiI = 0, loI = 0, i;
    for (i = 1; i < c.length; i++) {
      if (dir === 0) {
        if (c[i] > c[hiI]) hiI = i;
        if (c[i] < c[loI]) loI = i;
        if (c[i] <= c[hiI] * (1 - th)) { out.push({ i: hiI, kind: "top" }); dir = -1; ext = i; }
        else if (c[i] >= c[loI] * (1 + th)) { out.push({ i: loI, kind: "bottom" }); dir = 1; ext = i; }
      } else if (dir > 0) {
        if (c[i] > c[ext]) ext = i;
        else if (c[i] <= c[ext] * (1 - th)) { out.push({ i: ext, kind: "top" }); dir = -1; ext = i; }
      } else {
        if (c[i] < c[ext]) ext = i;
        else if (c[i] >= c[ext] * (1 + th)) { out.push({ i: ext, kind: "bottom" }); dir = 1; ext = i; }
      }
    }
    return out;
  }
  /* Score events against turning points.
     top signal right   = a top (fall of th or more follows) within [i-before, i+after] bars, lead = top index - signal index
     bottom signal right= a bottom within [i-after, i+before] bars, lag = signal index - bottom index
     trend signal right = price after h bars has moved the signal's way. */
  function score(b, events, side, o) {
    o = o || {}; var th = o.th || 0.10, before = o.before == null ? 10 : o.before, after = o.after == null ? 63 : o.after, h = o.h || 126;
    var tp = turns(b, th), tops = tp.filter(function (t) { return t.kind === "top"; }), bots = tp.filter(function (t) { return t.kind === "bottom"; });
    var from = o.from == null ? -Infinity : o.from, to = o.to == null ? Infinity : o.to;
    var evs = events.filter(function (e) { return b[e.i] && b[e.i].time >= from && b[e.i].time <= to && (side === "rev" || (side === "top" ? e.dir < 0 : e.dir > 0)); });
    var right = 0, leads = [], caught = {}, i;
    if (side === "rev") {
      /* a switch is right when price then moves `x` its way before it moves `x` against it (within h2 sessions);
         the same test on every day gives the odds of that move by chance */
      var x = o.x || th * 0.75, h2 = o.h2 || 252;
      var race = function (i0, dir) {
        var c0 = b[i0].close;
        for (var j = i0 + 1; j < b.length && j <= i0 + h2; j++) {
          var r2 = b[j].close / c0 - 1;
          if (dir > 0 ? r2 >= x : r2 <= -x) return 1;
          if (dir > 0 ? r2 <= -x : r2 >= x) return 0;
        }
        return j > i0 + h2 ? 0 : -1; /* -1 = not settled yet */
      };
      var up = { n: 0, r: 0 }, dn = { n: 0, r: 0 };
      evs.forEach(function (e) { var v = race(e.i, e.dir); if (v < 0) return; var g = e.dir > 0 ? up : dn; g.n++; g.r += v; });
      var bu = { n: 0, r: 0 }, bd = { n: 0, r: 0 };
      for (i = 0; i < b.length; i++) {
        if (b[i].time < from || b[i].time > to) continue;
        var vu = race(i, 1); if (vu >= 0) { bu.n++; bu.r += vu; }
        var vd = race(i, -1); if (vd >= 0) { bd.n++; bd.r += vd; }
      }
      var pc = function (g) { return g.n ? Math.round(100 * g.r / g.n) : null; };
      /* how late: sessions from the real low (up switch) or high (down switch) to the switch; caught = turns with a switch its way within `after` */
      var lags = [], cN = 0, tN = 0;
      evs.forEach(function (e) { var want = e.dir > 0 ? "bottom" : "top", best = null; tp.forEach(function (t) { if (t.kind === want && t.i <= e.i && e.i - t.i <= 252 && (best == null || t.i > best)) best = t.i; }); if (best != null) lags.push(e.i - best); });
      tp.forEach(function (t) { if (b[t.i].time < from || b[t.i].time > to) return; tN++; var d2 = t.kind === "bottom" ? 1 : -1; if (evs.some(function (e) { return e.dir === d2 && e.i >= t.i && e.i - t.i <= after; })) cN++; });
      lags.sort(function (p1, p2) { return p1 - p2; });
      return { lag_med: lags.length ? lags[lags.length >> 1] : null, caught: cN, turns: tN, n: up.n + dn.n, right: up.r + dn.r, pct: up.n + dn.n ? Math.round(100 * (up.r + dn.r) / (up.n + dn.n)) : null, move: Math.round(x * 1000) / 10,
        up_n: up.n, up_pct: pc(up), down_n: dn.n, down_pct: pc(dn), base_up: pc(bu), base_down: pc(bd) };
    }
    var pts = side === "top" ? tops : bots;
    evs.forEach(function (e) {
      var best = null;
      pts.forEach(function (t, k) {
        var d = side === "top" ? t.i - e.i : e.i - t.i; /* top: lead >= -before ; bottom: lag in [-before, after] */
        var ok = side === "top" ? (d >= -before && d <= after) : (d >= -before && d <= after);
        if (ok && (best == null || Math.abs(d) < Math.abs(best.d))) best = { d: d, k: k };
      });
      if (best) { right++; leads.push(best.d); caught[best.k] = 1; }
    });
    var inRange = pts.filter(function (t) { return b[t.i].time >= from && b[t.i].time <= to; });
    var caughtN = 0; pts.forEach(function (t, k) { if (caught[k] && b[t.i].time >= from && b[t.i].time <= to) caughtN++; });
    /* base rate: share of all days in range that would count as right */
    var bn2 = 0, bh = 0;
    for (i = 0; i < b.length; i++) {
      if (b[i].time < from || b[i].time > to) continue; bn2++;
      for (var q = 0; q < pts.length; q++) { var dd = side === "top" ? pts[q].i - i : i - pts[q].i; if (dd >= -before && dd <= after) { bh++; break; } }
    }
    leads.sort(function (a, c2) { return a - c2; });
    return { n: evs.length, right: right, pct: evs.length ? Math.round(100 * right / evs.length) : null, turns: inRange.length, caught: caughtN,
      lead_med: leads.length ? leads[leads.length >> 1] : null, base: bn2 ? Math.round(100 * bh / bn2) : null };
  }

  /* ---------- tested record (filled by scripts/turns_backtest.js) ---------- */
  var STATS = {"dist":{"basis":"S&P 500 daily since 1996","ok":false,"train":{"n":35,"right":10,"pct":29,"turns":17,"caught":7,"lead_med":32,"base":27},"test":{"n":34,"right":10,"pct":29,"turns":11,"caught":7,"lead_med":26,"base":23},"all":{"n":69,"right":20,"pct":29,"turns":28,"caught":14,"lead_med":26,"base":25},"basket":{"n":2187,"right":468,"pct":21,"turns":2454,"caught":401,"base":28,"lead_med":29,"symbols":85},"spx":null},"obvd":{"basis":"S&P 500 daily since 1996","ok":false,"train":{"n":48,"right":13,"pct":27,"turns":17,"caught":10,"lead_med":20,"base":27},"test":{"n":52,"right":10,"pct":19,"turns":11,"caught":8,"lead_med":32,"base":23},"all":{"n":100,"right":23,"pct":23,"turns":28,"caught":18,"lead_med":28,"base":25},"basket":{"n":4776,"right":1667,"pct":35,"turns":2454,"caught":1318,"base":29,"lead_med":18,"symbols":85},"spx":null},"vixd":{"basis":"S&P 500 daily since 1996 (series:FRED:VIXCLS)","ok":false,"train":{"n":52,"right":13,"pct":25,"turns":17,"caught":8,"lead_med":15,"base":27},"test":{"n":63,"right":15,"pct":24,"turns":11,"caught":9,"lead_med":18,"base":23},"all":{"n":115,"right":28,"pct":24,"turns":28,"caught":17,"lead_med":18,"base":25},"basket":null,"spx":null},"credt":{"basis":"S&P 500 daily since 1996 (series:FRED:BAMLH0A0HYM2)","ok":true,"train":{"n":6,"right":3,"pct":50,"turns":17,"caught":2,"lead_med":53,"base":27},"test":{"n":6,"right":2,"pct":33,"turns":11,"caught":1,"lead_med":58,"base":23},"all":{"n":12,"right":5,"pct":42,"turns":28,"caught":3,"lead_med":53,"base":25},"basket":null,"spx":null},"ewd":{"basis":"S&P 500 daily since 2006 (yf:^SPXEW)","ok":true,"train":{"n":5,"right":2,"pct":40,"turns":17,"caught":1,"lead_med":62,"base":27},"test":{"n":33,"right":12,"pct":36,"turns":11,"caught":9,"lead_med":40,"base":23},"all":{"n":38,"right":14,"pct":37,"turns":28,"caught":10,"lead_med":40,"base":25},"basket":null,"spx":null},"wmacd":{"basis":"S&P 500 daily since 1996","ok":false,"train":{"n":26,"right":8,"pct":31,"turns":17,"caught":7,"lead_med":12,"base":27},"test":{"n":27,"right":5,"pct":19,"turns":11,"caught":5,"lead_med":33,"base":23},"all":{"n":53,"right":13,"pct":25,"turns":28,"caught":12,"lead_med":17,"base":25},"basket":{"n":2157,"right":795,"pct":37,"turns":2454,"caught":788,"base":29,"lead_med":21,"symbols":85},"spx":null},"rutd":{"basis":"S&P 500 daily since 1996 (yf:^RUT)","ok":false,"train":{"n":18,"right":4,"pct":22,"turns":17,"caught":3,"lead_med":46,"base":27},"test":{"n":30,"right":10,"pct":33,"turns":11,"caught":7,"lead_med":8,"base":23},"all":{"n":48,"right":14,"pct":29,"turns":28,"caught":10,"lead_med":14,"base":25},"basket":null,"spx":null},"defl":{"basis":"S&P 500 daily since 1998 (XLU (8011))","ok":false,"train":{"n":5,"right":1,"pct":20,"turns":17,"caught":1,"lead_med":-4,"base":27},"test":{"n":8,"right":0,"pct":0,"turns":11,"caught":0,"lead_med":null,"base":23},"all":{"n":13,"right":1,"pct":8,"turns":28,"caught":1,"lead_med":-4,"base":25},"basket":null,"spx":null},"ftd":{"basis":"S&P 500 daily since 1996","ok":true,"train":{"n":13,"right":11,"pct":85,"turns":17,"caught":11,"lead_med":7,"base":13},"test":{"n":5,"right":5,"pct":100,"turns":10,"caught":5,"lead_med":7,"base":10},"all":{"n":18,"right":16,"pct":89,"turns":27,"caught":16,"lead_med":7,"base":12},"basket":{"n":4106,"right":1941,"pct":47,"turns":2435,"caught":1841,"base":15,"lead_med":6,"symbols":85},"spx":null},"vixs":{"basis":"S&P 500 daily since 1996 (series:FRED:VIXCLS)","ok":true,"train":{"n":12,"right":4,"pct":33,"turns":17,"caught":4,"lead_med":1,"base":13},"test":{"n":21,"right":4,"pct":19,"turns":10,"caught":4,"lead_med":1,"base":10},"all":{"n":33,"right":8,"pct":24,"turns":27,"caught":8,"lead_med":1,"base":12},"basket":null,"spx":null},"vixt":{"basis":"S&P 500 daily since 2007 (series:FRED:VXVCLS)","ok":true,"train":{"n":10,"right":4,"pct":40,"turns":17,"caught":4,"lead_med":9,"base":13},"test":{"n":19,"right":5,"pct":26,"turns":10,"caught":5,"lead_med":7,"base":10},"all":{"n":29,"right":9,"pct":31,"turns":27,"caught":9,"lead_med":7,"base":12},"basket":null,"spx":null},"credb":{"basis":"S&P 500 daily since 1996 (series:FRED:BAMLH0A0HYM2)","ok":true,"train":{"n":6,"right":4,"pct":67,"turns":17,"caught":4,"lead_med":20,"base":13},"test":{"n":3,"right":1,"pct":33,"turns":10,"caught":1,"lead_med":3,"base":10},"all":{"n":9,"right":5,"pct":56,"turns":27,"caught":5,"lead_med":19,"base":12},"basket":null,"spx":null},"wrsi":{"basis":"S&P 500 daily since 1996","ok":true,"train":{"n":8,"right":7,"pct":88,"turns":17,"caught":7,"lead_med":5,"base":13},"test":{"n":2,"right":2,"pct":100,"turns":10,"caught":2,"lead_med":4,"base":10},"all":{"n":10,"right":9,"pct":90,"turns":27,"caught":9,"lead_med":4,"base":12},"basket":{"n":789,"right":559,"pct":71,"turns":2435,"caught":525,"base":15,"lead_med":6,"symbols":85},"spx":null},"roct":{"basis":"Bitcoin daily since 2014 (tuned 2014-2020, checked 2021-2026)","ok":true,"train":{"lag_med":25,"caught":9,"turns":23,"n":11,"right":9,"pct":82,"move":22.5,"up_n":6,"up_pct":83,"down_n":5,"down_pct":80,"base_up":71,"base_down":29},"test":{"lag_med":23,"caught":4,"turns":9,"n":11,"right":7,"pct":64,"move":22.5,"up_n":5,"up_pct":80,"down_n":6,"down_pct":50,"base_up":59,"base_down":40},"all":{"lag_med":25,"caught":13,"turns":32,"n":22,"right":16,"pct":73,"move":22.5,"up_n":11,"up_pct":82,"down_n":11,"down_pct":64,"base_up":65,"base_down":34},"basket":{"n":4889,"right":2317,"pct":47,"up_n":2438,"up_pct":59,"down_n":2451,"down_pct":36,"base_up":60,"base_down":37,"symbols":84},"spx":{"lag_med":62,"caught":22,"turns":55,"n":64,"right":30,"pct":47,"move":7.5,"up_n":32,"up_pct":69,"down_n":32,"down_pct":25,"base_up":65,"base_down":33}},"faber":{"basis":"S&P 500 daily since 1996","ok":true,"train":{"lag_med":99,"caught":1,"turns":34,"n":6,"right":5,"pct":83,"move":7.5,"up_n":3,"up_pct":100,"down_n":3,"down_pct":67,"base_up":62,"base_down":36},"test":{"lag_med":47,"caught":6,"turns":21,"n":10,"right":6,"pct":60,"move":7.5,"up_n":5,"up_pct":80,"down_n":5,"down_pct":40,"base_up":69,"base_down":30},"all":{"lag_med":70,"caught":7,"turns":55,"n":16,"right":11,"pct":69,"move":7.5,"up_n":8,"up_pct":88,"down_n":8,"down_pct":50,"base_up":65,"base_down":33},"basket":{"n":2111,"right":1038,"pct":49,"up_n":1050,"up_pct":60,"down_n":1061,"down_pct":39,"base_up":59,"base_down":37,"symbols":85},"spx":null}};

  var DEFS = [
    { id: "tdist", key: "dist", side: "top", n: "Distribution days", needs: "own", desc: "Closes down 0.2% or more on higher volume than the day before, counted over 25 sessions. A cluster near the high warns of a top." },
    { id: "tobvd", key: "obvd", side: "top", n: "Volume divergence at the high", needs: "own", desc: "New 3-month closing high twice, while on-balance volume stays under its own high: buyers are not following price." },
    { id: "tvixd", key: "vixd", side: "top", n: "VIX divergence at the high", needs: "vix", desc: "S&P 500 near its 1-year high while the VIX is already well up from its 3-month low." },
    { id: "tcredt", key: "credt", side: "top", n: "Credit warning", needs: "credit", desc: "High-yield credit spread widens well off its 6-month low while the S&P 500 is still near its high." },
    { id: "tewd", key: "ewd", side: "top", n: "Equal-weight breadth divergence", needs: "ew", desc: "S&P 500 near its high while the equal-weight S&P 500 falls behind it to a 3-month low." },
    { id: "twmacd", key: "wmacd", side: "top", n: "Weekly MACD divergence", needs: "own", desc: "A new 52-week closing high while weekly MACD stays under its level at the earlier high: the rise is losing force." },
    { id: "trutd", key: "rutd", side: "top", n: "Small caps lag at the high", needs: "rut", desc: "S&P 500 near its 1-year high while the Russell 2000 falls behind it to a 3-month low." },
    { id: "tdefl", key: "defl", side: "top", n: "Defensives lead at the high", needs: "util", desc: "S&P 500 near its 1-year high while utilities outrun it to a 3-month high: money is hiding." },
    { id: "tftd", key: "ftd", side: "bottom", n: "Follow-through day", needs: "own", desc: "After a 15% decline, a rally attempt gains 1.7% or more on higher volume on day 4 or later, without breaking the low." },
    { id: "tvixs", key: "vixs", side: "bottom", n: "VIX spike reversal", needs: "vix", desc: "VIX closes above its upper Bollinger band and 50% over its 50-day mean, then closes back inside: panic has peaked." },
    { id: "tvixt", key: "vixt", side: "bottom", n: "VIX term structure flip", needs: "vix3m", desc: "30-day VIX 5% above 3-month VIX (inverted, fear priced now), then back below it." },
    { id: "tcredb", key: "credb", side: "bottom", n: "Credit relief", needs: "credit", desc: "After the high-yield spread blows out to 1.8 times its 1-year median, it comes 10% off its 3-month peak." },
    { id: "twrsi", key: "wrsi", side: "bottom", n: "Weekly RSI washout", needs: "own", desc: "Weekly RSI(14) drops under 30, then turns back up 3 points: the selling on the weekly chart is spent." },
    { id: "troct", key: "roct", side: "rev", n: "ROC trend switch", needs: "own", desc: "1-year rate of change, smoothed 30 days, turns 20 points off its extreme while price crosses its 100-day average the same way. Tuned on Bitcoin and drawn on markets that trade every day (crypto); on the S&P 500 it was no better than chance, so it stays off stock charts.", periods: ["Tuned 2014-2020", "Checked 2021-2026", "All since 2014"] },
    { id: "tfaber", key: "faber", side: "rev", n: "10-month trend switch", needs: "own", desc: "A month closes across the 10-month average with 12-month momentum on the same side (Faber)." }
  ];
  function def(id) { for (var i = 0; i < DEFS.length; i++) if (DEFS[i].id === id || DEFS[i].key === id) return DEFS[i]; return null; }
  /* run one study: bars = chart bars (daily); mk = {spx, vix, vix3m, credit, ew} */
  function run(id, bars, mk, o) {
    var d = def(id); if (!d) return null; mk = mk || {};
    var spx = mk.spx && mk.spx.length ? mk.spx : bars;
    switch (d.key) {
      case "dist": return dist(bars, o);
      case "obvd": return obvd(bars, o);
      case "ftd": return ftd(bars, o);
      case "faber": return faber(bars, o);
      case "wrsi": return wrsi(bars, o);
      case "wmacd": return wmacd(bars, o);
      case "roct": return roct(bars, rocAuto(bars, o));
      case "rutd": return mk.rut ? rutd(spx, mk.rut, o) : null;
      case "defl": return mk.util ? defl(spx, mk.util, o) : null;
      case "vixd": return mk.vix ? vixd(spx, mk.vix, o) : null;
      case "vixs": return mk.vix ? vixs(spx, mk.vix, o) : null;
      case "vixt": return mk.vix && mk.vix3m ? vixt(spx, mk.vix, mk.vix3m, o) : null;
      case "credt": return mk.credit ? credt(spx, mk.credit, o) : null;
      case "credb": return mk.credit ? credb(spx, mk.credit, o) : null;
      case "ewd": return mk.ew ? ewd(spx, mk.ew, o) : null;
    }
    return null;
  }
  /* one-line record for a label: "61% right · 9 of 14 tops · ~3 weeks early" */
  function label(id) {
    var d = def(id), s = d && STATS[d.key]; if (!s) return "";
    var t = s.all || s.test; if (!t || t.pct == null) return "";
    var ch = d.side === "rev" ? null : t.base;
    return t.pct + "% right" + (ch != null ? ", chance " + ch + "%" : "") + (/^Bitcoin/.test(s.basis || "") ? " on Bitcoin" : "");
  }
  function detail(id) {
    var d = def(id), s = d && STATS[d.key]; if (!s) return "";
    function one(t, nm) {
      if (!t || t.pct == null) return "";
      if (d.side === "rev") return nm + ": " + t.right + " of " + t.n + " switches right (" + t.pct + "%). Up switches " + (t.up_pct == null ? "-" : t.up_pct + "% of " + t.up_n) +
        " ran " + t.move + "% up before " + t.move + "% down (any day " + t.base_up + "%); down switches " + (t.down_pct == null ? "-" : t.down_pct + "% of " + t.down_n) + " fell first (any day " + t.base_down + "%)";
      var w = d.side === "top" ? "tops" : "bottoms";
      var lead = t.lead_med == null ? "" : d.side === "top" ? (t.lead_med >= 0 ? ", median " + t.lead_med + " sessions before the top" : ", median " + (-t.lead_med) + " sessions after the top") :
        (t.lead_med >= 0 ? ", median " + t.lead_med + " sessions after the low" : ", median " + (-t.lead_med) + " sessions before the low");
      return nm + ": " + t.right + " of " + t.n + " signals at a " + (d.side === "top" ? "top" : "bottom") + " (" + t.pct + "%; any day " + t.base + "%), caught " + t.caught + " of " + t.turns + " " + w + lead;
    }
    var bk = !(s.basket && s.basket.pct != null) ? "" : d.side === "rev" ?
      "Same rule on " + s.basket.symbols + " stocks, funds and indexes: " + s.basket.pct + "% right (up switches " + s.basket.up_pct + "%, any day " + s.basket.base_up + "%; down switches " + s.basket.down_pct + "%, any day " + s.basket.base_down + "%)" :
      "Same rule on " + s.basket.symbols + " stocks, funds and indexes: " + s.basket.pct + "% right (any day " + s.basket.base + "%)";
    var pr = d.periods || ["Tuned 1996-2012", "Checked 2013-2026", "All since 1996"];
    return [s.basis || "", one(s.train, pr[0]), one(s.test, pr[1]), one(s.all, pr[2]), one(s.spx, "S&P 500 since 1996, same rule"), bk].filter(Boolean).join("\n");
  }

  /* ---------- chart side (browser only): marks on the chart and the Top / Bottom / Reversal menus ---------- */
  /* where each market-wide input comes from on the chart: the chart's own loader (window.jhKlines), first name that answers */
  var SRC = { spx: ["^GSPC", "SPX"], vix: ["FRED:VIXCLS", "^VIX"], vix3m: ["FRED:VXVCLS", "^VIX3M"], credit: ["FRED:BAMLH0A0HYM2", "FRED:BAA10Y"],
    ew: ["^SPXEW", "RSP"], rut: ["^RUT", "IWM"], util: ["XLU"] };
  var COL = { top: "#ff1744", bottom: "#39ff14", rev: "#ffd600" };
  var cache = {}, pending = {}, kick = null;
  function shipped(d) { var s = STATS[d.key]; return !!(s && s.ok); }
  function menuItems(side) {
    return DEFS.filter(function (d) { return d.side === side && shipped(d); }).map(function (d) {
      return { id: d.id, label: d.n + " \u00b7 " + label(d.id), note: d.desc + "\n" + detail(d.id), market: d.needs !== "own" };
    });
  }
  function nameOf(id) { var d = def(id); if (!d) return id; var l = label(id); return d.n + (l ? " (" + l + ")" : ""); }
  function load(key, names, ctx) {
    if (cache[key]) return cache[key];
    if (pending[key]) return null;
    var root = typeof window === "object" ? window : null; if (!root || typeof root.jhKlines !== "function") return null;
    pending[key] = 1;
    var k = 0;
    (function next() {
      if (k >= names.length) { cache[key] = []; pending[key] = 0; return; }
      var nm = names[k++];
      Promise.resolve().then(function () { return root.jhKlines(nm, "1d"); }).then(function (b) {
        b = clean(b);
        if (b.length < 200) return next();
        cache[key] = b; pending[key] = 0;
        if (ctx && typeof ctx.repaint === "function") { clearTimeout(kick); kick = setTimeout(ctx.repaint, 60); }
      }, function () { next(); });
    })();
    return null;
  }
  function series(b) { return (b || []).map(function (x) { return { time: x.time, value: x.close }; }); }
  /* ctx: { bars: the bars on screen, sym, tf, ids: studies switched on, repaint() } -> lightweight-charts markers */
  function marks(ctx) {
    var out = [], view = clean(ctx && ctx.bars); if (!view.length || !ctx.ids || !ctx.ids.length) return out;
    if (/^(1s|1m|3m|5m|15m|30m|45m|1h|2h|4h|12h)$/.test(String(ctx.tf || ""))) return out; /* tested on daily bars only */
    var daily = String(ctx.tf || "1d") === "1d" ? view : load("own:" + ctx.sym, [ctx.sym], ctx);
    var times = view.map(function (b) { return b.time; });
    function at(t) { /* the bar on screen that holds day t (same bar on daily, the week or month bar on longer views) */
      var lo = 0, hi = times.length - 1, ans = -1;
      while (lo <= hi) { var m = (lo + hi) >> 1; if (times[m] <= t) { ans = m; lo = m + 1; } else hi = m - 1; }
      if (ans < 0) return null;
      var span = ans + 1 < times.length ? times[ans + 1] - times[ans] : (ans ? times[ans] - times[ans - 1] : 86400);
      return t - times[ans] <= Math.max(span, 86400 * 4) ? times[ans] : null;
    }
    var seen = {};
    ctx.ids.forEach(function (id) {
      var d = def(id); if (!d) return;
      var mk = {}, ok = true;
      if (d.needs !== "own") {
        mk.spx = load("spx", SRC.spx, ctx); if (!mk.spx) ok = false;
        var s = load(d.needs, SRC[d.needs] || [], ctx); if (!s || !s.length) ok = false; else mk[d.needs] = series(s);
        if (ok && d.key === "vixt") { var v3 = load("vix3m", SRC.vix3m, ctx); var vx = load("vix", SRC.vix, ctx); if (!v3 || !vx || !v3.length || !vx.length) ok = false; else { mk.vix = series(vx); mk.vix3m = series(v3); } }
      } else if (!daily || !daily.length) ok = false;
      if (!ok) return;
      if (d.key === "roct" && !sevenDay(daily)) return; /* tested and right on Bitcoin; on stocks it was no better than chance, so it stays off them */
      var r = run(id, d.needs === "own" ? daily : mk.spx, mk);
      if (!r) return;
      r.events.forEach(function (e) {
        if (d.side !== "rev" && (d.side === "top") !== (e.dir < 0)) return;
        var t = at(e.time); if (t == null) return;
        var key = t + "|" + d.key; if (seen[key]) return; seen[key] = 1;
        var up = e.dir > 0;
        out.push({ time: t, position: up ? "belowBar" : "aboveBar", color: d.side === "rev" ? COL.rev : up ? COL.bottom : COL.top,
          shape: up ? "arrowUp" : "arrowDown", text: e.text });
      });
    });
    out.sort(function (a, b) { return a.time - b.time; });
    return out;
  }
  return { VERSION: VERSION, marks: marks, menuItems: menuItems, nameOf: nameOf, shipped: shipped, SRC: SRC, P: P, DEFS: DEFS, STATS: STATS, def: def, run: run, label: label, detail: detail,
    dist: dist, obvd: obvd, rutd: rutd, defl: defl, wrsi: wrsi, wmacd: wmacd, roct: roct, rocAuto: rocAuto, sevenDay: sevenDay, vixd: vixd, credt: credt, ewd: ewd, ftd: ftd, vixs: vixs, vixt: vixt, credb: credb, faber: faber,
    turns: turns, score: score, align: align, clean: clean, monthEnds: monthEnds };
});
