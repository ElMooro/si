/* jh-chart-protools.js - pro charting tools for chart.html (2026-12-16, Khalid: "Add whatever charting tools you deem important and
 * vastly used in bloomberg and top charting platforms to my chart").
 *
 * The chart already had the common studies, the drawing tools, chart types, replay, alerts, compare and volume profile. These are the
 * widely used tools it still lacked:
 *
 *   frvp      Fixed range volume profile (drawing tool): drag across any stretch of bars; volume traded at each price in that stretch,
 *             the point of control (most traded price) and the value area (70% of the volume around it).
 *   regtrend  Regression trend (drawing tool): least-squares line through the closes between two points, with +/-1 and +/-2 standard
 *             deviation lines and the fit (r).
 *   xrng      Expected range, the volatility cone (study): from the last close, the +/-1 and +/-2 standard deviation price range for the
 *             bars ahead, from this chart's own realized volatility of the last year, with how often price really ended inside the range
 *             on this chart's own history (no assumed numbers).
 *   anrt      Analyst price target (study): the analysts' average target from data/analyst-consensus.json (FMP, already in the system)
 *             drawn to the right of the last bar, with the upside and how many analysts cover the name.
 *
 * Pure functions on the chart's own bars (no DOM). The engine maps the shapes to pixels. Nothing here invents a value: with too few
 * bars, no volume or no target, a function returns null and the chart says so. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHProTools = factory();
})(typeof window === "object" ? window : globalThis, function () {
  "use strict";
  var VERSION = "1.0.0";
  function num(x) { return typeof x === "number" && isFinite(x); }

  /* the bars between two times (either order), inclusive */
  function slice(bars, t0, t1) {
    var a = Math.min(t0, t1), b = Math.max(t0, t1), out = [];
    for (var i = 0; i < (bars || []).length; i++) { var x = bars[i]; if (x && num(x.time) && x.time >= a && x.time <= b && num(x.close)) out.push(x); }
    return out;
  }

  /* ---------- fixed range volume profile ---------- */
  function volProfile(bars, t0, t1, nBins) {
    var s = slice(bars, t0, t1), n = nBins || 24;
    if (s.length < 2) return null;
    var lo = Infinity, hi = -Infinity, withVol = 0, i;
    for (i = 0; i < s.length; i++) {
      var h = num(s[i].high) ? s[i].high : s[i].close, l = num(s[i].low) ? s[i].low : s[i].close;
      if (h > hi) hi = h; if (l < lo) lo = l;
      if (num(s[i].volume) && s[i].volume > 0) withVol++;
    }
    if (!withVol || !(hi > lo)) return null;
    var step = (hi - lo) / n, bins = [];
    for (i = 0; i < n; i++) bins.push({ lo: lo + step * i, hi: lo + step * (i + 1), vol: 0, up: 0, down: 0 });
    var total = 0;
    for (i = 0; i < s.length; i++) {
      var v = s[i].volume; if (!num(v) || v <= 0) continue;
      var bh = num(s[i].high) ? s[i].high : s[i].close, bl = num(s[i].low) ? s[i].low : s[i].close;
      var up = !num(s[i].open) || s[i].close >= s[i].open;
      var a = Math.max(0, Math.min(n - 1, Math.floor((bl - lo) / step))), b = Math.max(0, Math.min(n - 1, Math.floor((bh - lo) / step)));
      var span = bh - bl;
      for (var k = a; k <= b; k++) {
        /* the bar's volume spread over its own high-low range, in proportion to the overlap with each price row */
        var share = span > 0 ? (Math.min(bh, bins[k].hi) - Math.max(bl, bins[k].lo)) / span : 1 / (b - a + 1);
        if (!(share > 0)) continue;
        var add = v * share; bins[k].vol += add; if (up) bins[k].up += add; else bins[k].down += add; total += add;
      }
    }
    if (!(total > 0)) return null;
    var poc = 0; for (i = 1; i < n; i++) if (bins[i].vol > bins[poc].vol) poc = i;
    /* value area: grow out from the point of control, the larger neighbour first, until 70% of the volume is inside */
    var inside = bins[poc].vol, L = poc, R = poc;
    while (inside < total * 0.7 && (L > 0 || R < n - 1)) {
      var nl = L > 0 ? bins[L - 1].vol : -1, nr = R < n - 1 ? bins[R + 1].vol : -1;
      if (nr >= nl) { R++; inside += bins[R].vol; } else { L--; inside += bins[L].vol; }
    }
    var max = bins[poc].vol;
    return {
      t0: s[0].time, t1: s[s.length - 1].time, bars: s.length, lo: lo, hi: hi, total: total, bins: bins.map(function (x) { return { lo: x.lo, hi: x.hi, vol: x.vol, up: x.up, down: x.down, w: x.vol / max }; }),
      poc: (bins[poc].lo + bins[poc].hi) / 2, vah: bins[R].hi, val: bins[L].lo, vaPct: Math.round(inside / total * 100)
    };
  }

  /* ---------- regression trend ---------- */
  function regTrend(bars, t0, t1) {
    var s = slice(bars, t0, t1);
    if (s.length < 3) return null;
    var n = s.length, sx = 0, sy = 0, sxx = 0, sxy = 0, syy = 0, i;
    for (i = 0; i < n; i++) { var y = s[i].close; sx += i; sy += y; sxx += i * i; sxy += i * y; syy += y * y; }
    var den = n * sxx - sx * sx; if (!den) return null;
    var b = (n * sxy - sx * sy) / den, a = (sy - b * sx) / n, ss = 0;
    for (i = 0; i < n; i++) { var e = s[i].close - (a + b * i); ss += e * e; }
    var sd = Math.sqrt(ss / Math.max(1, n - 2));
    var vy = n * syy - sy * sy, r = vy > 0 ? (n * sxy - sx * sy) / Math.sqrt(den * vy) : 0;
    var y0 = a, y1 = a + b * (n - 1);
    return {
      t0: s[0].time, t1: s[n - 1].time, bars: n, sd: sd, r: r, slopePctPerBar: y0 ? b / Math.abs(y0) * 100 : null, changePct: y0 ? (y1 / y0 - 1) * 100 : null,
      lines: [0, 1, -1, 2, -2].map(function (k) { return { k: k, p0: y0 + k * sd, p1: y1 + k * sd }; })
    };
  }

  /* ---------- expected range (volatility cone) ---------- */
  var HORIZON = { "1d": [21, 63], "1w": [13, 26], "1M": [3, 12], "1mo": [3, 12] };
  var WINDOW = { "1d": 252, "1w": 52, "1M": 36, "1mo": 36 };
  function horizonLabel(tf, k) {
    if (tf === "1d") return k === 21 ? "1 month" : k === 63 ? "3 months" : k + " days";
    if (tf === "1w") return k === 13 ? "3 months" : k === 26 ? "6 months" : k + " weeks";
    if (tf === "1M" || tf === "1mo") return k === 3 ? "3 months" : k === 12 ? "1 year" : k + " months";
    return k + " bars";
  }
  function logRets(s) { var r = []; for (var i = 1; i < s.length; i++) r.push(num(s[i].close) && num(s[i - 1].close) && s[i - 1].close > 0 && s[i].close > 0 ? Math.log(s[i].close / s[i - 1].close) : null); return r; }
  function stdev(a) { var n = 0, m = 0, q = 0; for (var i = 0; i < a.length; i++) { if (!num(a[i])) continue; n++; var d = a[i] - m; m += d / n; q += d * (a[i] - m); } return n > 1 ? Math.sqrt(q / (n - 1)) : null; }
  /* How often the close k bars later ended inside +/-z sigma of the close at the time, sigma from the w bars before (no look-ahead). */
  function hitRate(s, rets, w, k, z) {
    var inside = 0, tot = 0, sum = 0, sq = 0, cnt = 0, i;
    for (i = 0; i < rets.length; i++) {
      var x = rets[i];
      if (num(x)) { sum += x; sq += x * x; cnt++; }
      if (i >= w) { var o = rets[i - w]; if (num(o)) { sum -= o; sq -= o * o; cnt--; } }
      var at = i + 1; /* rets[i] ends at bar i+1 */
      if (i < w - 1 || at + k >= s.length || cnt < w * 0.8) continue;
      var mean = sum / cnt, v = (sq - cnt * mean * mean) / (cnt - 1); if (!(v > 0)) continue;
      var band = z * Math.sqrt(v) * Math.sqrt(k), move = Math.log(s[at + k].close / s[at].close);
      tot++; if (Math.abs(move) <= band) inside++;
    }
    return tot >= 20 ? { pct: Math.round(inside / tot * 100), n: tot } : null;
  }
  function cone(bars, tf) {
    var s = (bars || []).filter(function (b) { return b && num(b.close) && b.close > 0 && num(b.time); });
    var key = HORIZON[tf] ? tf : null; if (!key) return null; /* intraday bars mix sessions and nights; the cone is for day, week and month bars */
    var w = WINDOW[key], hz = HORIZON[key];
    if (s.length < Math.max(30, Math.round(w / 3))) return null;
    var rets = logRets(s), recent = rets.slice(-w), sig = stdev(recent);
    if (!num(sig) || !(sig > 0)) return null;
    var last = s[s.length - 1].close, H = hz[1], path = [];
    for (var k = 0; k <= H; k++) {
      var e = sig * Math.sqrt(k);
      path.push({ k: k, up1: last * Math.exp(e), dn1: last * Math.exp(-e), up2: last * Math.exp(2 * e), dn2: last * Math.exp(-2 * e) });
    }
    var perYear = key === "1d" ? 252 : key === "1w" ? 52 : 12;
    return {
      tf: key, last: last, lastTime: s[s.length - 1].time, sigma: sig, annualVolPct: sig * Math.sqrt(perYear) * 100, window: Math.min(w, recent.length), path: path,
      marks: hz.map(function (k) {
        var p = path[k];
        return { k: k, label: horizonLabel(key, k), up1: p.up1, dn1: p.dn1, up2: p.up2, dn2: p.dn2,
          movePct1: (Math.exp(sig * Math.sqrt(k)) - 1) * 100, inside1: hitRate(s, rets, w, k, 1), inside2: hitRate(s, rets, w, k, 2) };
      })
    };
  }

  /* ---------- analyst price target ---------- */
  function target(doc, sym, lastClose) {
    var t = String(sym || "").toUpperCase().replace(/^[A-Z]+:/, "");
    var all = doc && doc.all_tickers; var r = all && (all[t] || all[t.replace(/\./g, "-")] || all[t.replace(/-/g, ".")]);
    if (!r) return null;
    var tg = num(r.target_median) ? r.target_median : num(r.target_mean) ? r.target_mean : null;
    if (!num(tg) || !(tg > 0)) return null;
    var px = num(lastClose) && lastClose > 0 ? lastClose : num(r.price) ? r.price : null;
    var c = r.components || {};
    return { symbol: t, target: tg, upsidePct: px ? (tg / px - 1) * 100 : null, analysts: num(c.total_analysts) ? c.total_analysts : null,
      rating: r.rec_consensus || null, asOf: String(doc.generated_at || "").slice(0, 10) || null, basis: r.target_basis || null };
  }

  return { VERSION: VERSION, volProfile: volProfile, regTrend: regTrend, cone: cone, hitRate: hitRate, target: target, slice: slice };
});
