/* JustHodl early trend reversal radar (2026-12-11, Khalid: "add anything that would detect early trend reversal").
 * Pure functions on the chart's own bars (no network, no DOM, nothing invented). Eight early-warning signals are checked on
 * every bar, each one a published, widely used reversal tell:
 *   div      RSI(14) divergence at a confirmed swing (price makes a lower low / higher high, RSI does not)
 *   macd     MACD histogram turns back toward zero from its lowest (highest) reading of the last 20 bars
 *   choch    change of character: in a falling (rising) trend, a close through the last confirmed swing high (low)
 *   climax   selling (buying) climax: volume at least twice its 20-bar mean, wide bar, close in the upper (lower) part after a fall (rise)
 *   spring   spring (upthrust): a new 20-bar low (high) that closes back inside the prior range
 *   bb       close back inside the Bollinger Band (20, 2) after a close outside it
 *   td9      DeMark-style setup 9: nine closes in a row below (above) the close four bars earlier
 *   ema      first close above (below) the 21 EMA after at least ten bars on the other side
 * score(i) = how many different signals fired in the last three bars (0 to 8). A reversal event is marked where the score first
 * reaches the threshold (default 3), at most once per five bars per side. stats() measures, on the same chart, how price moved
 * after past events against all bars, so the reader sees whether the radar has worked on this symbol. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHReversal = factory();
})(typeof window === "object" ? window : globalThis, function () {
  "use strict";
  var NAMES = {
    div: "RSI divergence", macd: "MACD turn", choch: "Change of character", climax: "Volume climax",
    spring: "Spring", bb: "Bollinger re-entry", td9: "Setup 9", ema: "21 EMA reclaim"
  };
  var NAMES_DN = {
    div: "RSI divergence", macd: "MACD turn", choch: "Change of character", climax: "Volume climax",
    spring: "Upthrust", bb: "Bollinger re-entry", td9: "Setup 9", ema: "21 EMA loss"
  };
  var KEYS = ["div", "macd", "choch", "climax", "spring", "bb", "td9", "ema"];
  function num(x) { return typeof x === "number" && isFinite(x); }
  function ema(vals, n) {
    var k = 2 / (n + 1), out = new Array(vals.length), prev = null, i, seed = 0, cnt = 0;
    for (i = 0; i < vals.length; i++) {
      var v = vals[i];
      if (!num(v)) { out[i] = null; continue; }
      if (prev === null) { seed += v; cnt++; if (cnt === n) { prev = seed / n; out[i] = prev; } else out[i] = null; continue; }
      prev = v * k + prev * (1 - k); out[i] = prev;
    }
    return out;
  }
  function rsi(c, n) {
    var out = new Array(c.length), g = 0, l = 0, i;
    for (i = 0; i < c.length; i++) out[i] = null;
    if (c.length <= n) return out;
    for (i = 1; i <= n; i++) { var d = c[i] - c[i - 1]; if (d > 0) g += d; else l -= d; }
    g /= n; l /= n; out[n] = l === 0 ? 100 : 100 - 100 / (1 + g / l);
    for (i = n + 1; i < c.length; i++) {
      var d2 = c[i] - c[i - 1];
      g = (g * (n - 1) + (d2 > 0 ? d2 : 0)) / n; l = (l * (n - 1) + (d2 < 0 ? -d2 : 0)) / n;
      out[i] = l === 0 ? 100 : 100 - 100 / (1 + g / l);
    }
    return out;
  }
  function atr(b, n) {
    var out = new Array(b.length), prev = null, i;
    for (i = 0; i < b.length; i++) {
      var tr = i ? Math.max(b[i].high - b[i].low, Math.abs(b[i].high - b[i - 1].close), Math.abs(b[i].low - b[i - 1].close)) : b[i].high - b[i].low;
      prev = prev === null ? tr : (prev * (n - 1) + tr) / n; out[i] = i >= n - 1 ? prev : null;
    }
    return out;
  }
  function clean(bars) {
    return (bars || []).filter(function (b) { return b && num(b.close) && num(b.time); }).map(function (b) {
      var o = num(b.open) ? b.open : b.close, h = num(b.high) ? b.high : Math.max(o, b.close), l = num(b.low) ? b.low : Math.min(o, b.close);
      return { time: b.time, open: o, high: Math.max(h, o, b.close), low: Math.min(l, o, b.close), close: b.close, volume: num(b.volume) && b.volume > 0 ? b.volume : null };
    });
  }
  /* Raw signals per bar: {up:{key:true}, dn:{key:true}} */
  function signals(bars, o) {
    o = o || {};
    var b = clean(bars), n = b.length, c = b.map(function (x) { return x.close; }), i, j;
    var sig = b.map(function () { return { up: {}, dn: {} }; });
    if (n < 30) return { bars: b, sig: sig };
    var R = rsi(c, 14), e12 = ema(c, 12), e26 = ema(c, 26), e21 = ema(c, 21), e50 = ema(c, 50), A = atr(b, 14);
    var macd = c.map(function (_, k) { return num(e12[k]) && num(e26[k]) ? e12[k] - e26[k] : null; });
    var sigl = ema(macd.map(function (v) { return v; }), 9), hist = macd.map(function (v, k) { return num(v) && num(sigl[k]) ? v - sigl[k] : null; });
    // swings: pivot with L bars left and R bars right (confirmed R bars later; the signal is stamped on the confirming bar)
    var L = 3, RR = 2, lastHigh = null, lastLow = null, lows = [], highs = [];
    for (i = 0; i < n; i++) {
      var p = i - RR;
      if (p >= L) {
        var isH = true, isL = true;
        for (j = p - L; j <= p + RR; j++) { if (j === p) continue; if (b[j].high >= b[p].high) isH = false; if (b[j].low <= b[p].low) isL = false; }
        if (isL) {
          var prevL = lows.length ? lows[lows.length - 1] : null;
          if (prevL && p - prevL.i >= 5 && p - prevL.i <= 60 && num(R[p]) && num(R[prevL.i]) && b[p].low < prevL.low && R[p] > R[prevL.i] + 2) sig[i].up.div = true;
          lows.push({ i: p, low: b[p].low }); lastLow = { i: p, v: b[p].low };
        }
        if (isH) {
          var prevH = highs.length ? highs[highs.length - 1] : null;
          if (prevH && p - prevH.i >= 5 && p - prevH.i <= 60 && num(R[p]) && num(R[prevH.i]) && b[p].high > prevH.high && R[p] < R[prevH.i] - 2) sig[i].dn.div = true;
          highs.push({ i: p, high: b[p].high }); lastHigh = { i: p, v: b[p].high };
        }
      }
      // change of character against the trend (EMA 50 and its slope)
      if (i > 0 && num(e50[i]) && num(e50[i - 5 < 0 ? 0 : i - 5])) {
        var falling = c[i - 1] < e50[i - 1] && e50[i] < e50[i - 5], rising = c[i - 1] > e50[i - 1] && e50[i] > e50[i - 5];
        if (falling && lastHigh && i - lastHigh.i <= 40 && c[i] > lastHigh.v && c[i - 1] <= lastHigh.v) sig[i].up.choch = true;
        if (rising && lastLow && i - lastLow.i <= 40 && c[i] < lastLow.v && c[i - 1] >= lastLow.v) sig[i].dn.choch = true;
      }
      if (i >= 22) {
        // MACD histogram turn from its 20-bar extreme
        if (num(hist[i]) && num(hist[i - 1]) && num(hist[i - 2])) {
          var mn = Infinity, mx = -Infinity;
          for (j = i - 20; j <= i; j++) if (num(hist[j])) { if (hist[j] < mn) mn = hist[j]; if (hist[j] > mx) mx = hist[j]; }
          if (hist[i] < 0 && hist[i] > hist[i - 1] && hist[i - 1] > hist[i - 2] && (hist[i - 2] === mn || hist[i - 3] === mn)) sig[i].up.macd = true;
          if (hist[i] > 0 && hist[i] < hist[i - 1] && hist[i - 1] < hist[i - 2] && (hist[i - 2] === mx || hist[i - 3] === mx)) sig[i].dn.macd = true;
        }
        // spring / upthrust against the prior 20-bar range
        var lo20 = Infinity, hi20 = -Infinity;
        for (j = i - 20; j < i; j++) { if (b[j].low < lo20) lo20 = b[j].low; if (b[j].high > hi20) hi20 = b[j].high; }
        if (b[i].low < lo20 && c[i] > lo20) sig[i].up.spring = true;
        if (b[i].high > hi20 && c[i] < hi20) sig[i].dn.spring = true;
        // volume climax
        if (b[i].volume) {
          var vs = 0, vn = 0;
          for (j = i - 20; j < i; j++) if (b[j].volume) { vs += b[j].volume; vn++; }
          var rng = b[i].high - b[i].low, pos = rng > 0 ? (c[i] - b[i].low) / rng : 0.5;
          if (vn >= 15 && b[i].volume >= 2 * vs / vn && num(A[i - 1]) && rng >= 1.5 * A[i - 1] && i >= 10) {
            if (c[i - 1] < c[i - 10] && pos >= 0.6) sig[i].up.climax = true;
            if (c[i - 1] > c[i - 10] && pos <= 0.4) sig[i].dn.climax = true;
          }
        }
        // Bollinger re-entry
        var s1 = 0, s2 = 0, s1p = 0, s2p = 0;
        for (j = i - 19; j <= i; j++) { s1 += c[j]; s2 += c[j] * c[j]; }
        for (j = i - 20; j <= i - 1; j++) { s1p += c[j]; s2p += c[j] * c[j]; }
        var m = s1 / 20, sd = Math.sqrt(Math.max(0, s2 / 20 - m * m)), mp = s1p / 20, sdp = Math.sqrt(Math.max(0, s2p / 20 - mp * mp));
        if (c[i - 1] < mp - 2 * sdp && c[i] > m - 2 * sd) sig[i].up.bb = true;
        if (c[i - 1] > mp + 2 * sdp && c[i] < m + 2 * sd) sig[i].dn.bb = true;
      }
      // setup 9 (counted once, on the ninth bar of the run)
      if (i >= 12) {
        var dn9 = true, up9 = true;
        for (j = i - 8; j <= i; j++) { if (!(c[j] < c[j - 4])) dn9 = false; if (!(c[j] > c[j - 4])) up9 = false; }
        if (dn9 && !(c[i - 9] < c[i - 13 < 0 ? 0 : i - 13])) sig[i].up.td9 = true;
        if (up9 && !(c[i - 9] > c[i - 13 < 0 ? 0 : i - 13])) sig[i].dn.td9 = true;
      }
      // EMA 21 reclaim / loss after ten bars on the other side
      if (i >= 31 && num(e21[i]) && num(e21[i - 10])) {
        var below = true, above = true;
        for (j = i - 10; j < i; j++) { if (!(c[j] < e21[j])) below = false; if (!(c[j] > e21[j])) above = false; }
        if (below && c[i] > e21[i]) sig[i].up.ema = true;
        if (above && c[i] < e21[i]) sig[i].dn.ema = true;
      }
    }
    return { bars: b, sig: sig };
  }
  function scan(bars, o) {
    o = o || {};
    var win = o.window || 3, thr = o.threshold || 3, gap = o.gap || 5;
    var s = signals(bars, o), b = s.bars, sig = s.sig, n = b.length, i, j, k;
    var score = [], events = [], lastUp = -1e9, lastDn = -1e9;
    for (i = 0; i < n; i++) {
      var up = {}, dn = {};
      for (j = Math.max(0, i - win + 1); j <= i; j++) {
        for (k in sig[j].up) up[k] = true;
        for (k in sig[j].dn) dn[k] = true;
      }
      var ku = KEYS.filter(function (x) { return up[x]; }), kd = KEYS.filter(function (x) { return dn[x]; });
      score.push({ time: b[i].time, bull: ku.length, bear: kd.length, up: ku, dn: kd });
      if (ku.length >= thr && ku.length > kd.length && i - lastUp >= gap) { events.push({ time: b[i].time, i: i, dir: 1, strength: ku.length, signals: ku }); lastUp = i; }
      if (kd.length >= thr && kd.length > ku.length && i - lastDn >= gap) { events.push({ time: b[i].time, i: i, dir: -1, strength: kd.length, signals: kd }); lastDn = i; }
    }
    return { bars: b, score: score, events: events, latest: score.length ? score[score.length - 1] : null, threshold: thr };
  }
  /* forward moves after past events vs all bars, on the same chart */
  function stats(res, h) {
    h = h || 10;
    var b = res.bars, n = b.length, all = [], i;
    for (i = 0; i + h < n; i++) all.push(b[i + h].close / b[i].close - 1);
    function side(dir) {
      var r = res.events.filter(function (e) { return e.dir === dir && e.i + h < n; }).map(function (e) { return b[e.i + h].close / b[e.i].close - 1; });
      var good = r.filter(function (x) { return dir > 0 ? x > 0 : x < 0; }).length;
      return { n: r.length, good: good, avg: r.length ? r.reduce(function (a, x) { return a + x; }, 0) / r.length * 100 : null };
    }
    var base = all.length ? all.reduce(function (a, x) { return a + x; }, 0) / all.length * 100 : null;
    var upRate = all.length ? all.filter(function (x) { return x > 0; }).length / all.length : null;
    return { horizon: h, bull: side(1), bear: side(-1), all_avg: base, all_up_rate: upRate, bars: all.length };
  }
  function label(keys, dir) { var N = dir < 0 ? NAMES_DN : NAMES; return (keys || []).map(function (k) { return N[k] || k; }); }
  return { signals: signals, scan: scan, stats: stats, label: label, KEYS: KEYS, NAMES: NAMES, NAMES_DN: NAMES_DN };
});
