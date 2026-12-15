/* jh-reskin-skip */
/* JustHodl Chart Patterns v3 — only the clear, textbook patterns.
   Khalid, Dec 15 2026: "i dont want a million chart pattern a want the very clear 100% ones".

   The list (and nothing else):
     Darvas box breakout · Wyckoff accumulation · Wyckoff distribution · Wyckoff spring ·
     Wyckoff upthrust · Double top · Double bottom · Head and shoulders ·
     Inverse head and shoulders · Price ceiling · Price floor.

   How a pattern is found (rules from Bulkowski's Encyclopedia of Chart Patterns,
   Darvas's "How I Made $2,000,000 in the Stock Market", and the Wyckoff schematics):
     Turning points come from an ATR zigzag at three sizes (2.5, 4 and 6.5 ATR, with a
     2% / 3.5% / 6% floor), so a pattern is seen at the scale it actually formed on.
     A double top or bottom, or a head and shoulders, only counts once price CLOSES
     through the neckline (Bulkowski's confirmation). Until then it is drawn as
     "forming" with a question mark, and only at the right edge of the chart.
     Nothing is ever placed before the bar where it could be known, except the
     drawing of the shape that led to it.
   v2 (until Dec 15 2026) had switched double tops and head and shoulders off, and
   filtered double bottoms so hard (same low within 2.5% on a 5-bar fractal, quieter
   second low, neckline within 25 bars, last 2 only) that plain doubles were missed.
   v2 is kept at docs/audit/2026-12-15/jh-chart-patterns.v2.before.js. */
(function (root) {
  if (root.__jhChartPatternsV3) return;
  root.__jhChartPatternsV3 = true;
  root.__jhChartPatternsV2 = true;
  root.__jhChartPatternsV1 = true;

  var VERSION = "3.1.0";
  var UP = "#089981", DN = "#f23645", GOLD = "#f0b429", CYAN = "#26c6da", MUTE = "#787b86";
  var VIOLET = "#b388ff";
  var SCALES = [[2.5, 0.02], [4, 0.035], [6.5, 0.06]];
  /* Track record of these exact rules on daily bars, 85 symbols (S&P 500 index first,
     index funds, 40+ large stocks, sectors, gold, oil, bonds, bitcoin), 1996 to Dec 15 2026,
     measured from the confirming bar. "target" = % that reached the measured-move target
     (within 250 bars) before a close back through the pattern's other side; "days" = median
     bars it took when it did; "right20" = price moved the pattern's way 20 bars later.
     The measured move of each pattern (how far price is expected to travel):
       double top / bottom: the height from the peaks to the valley, from the neckline;
       head and shoulders: the head's height over the neckline, from the neckline;
       ceiling / floor break: the range's height (the level to the lowest low while price kept
         testing it), none when that range is deeper than 35% of price;
       Darvas box: the box's height, from the top on a breakout (from the bottom on a break down);
       Wyckoff range: the range's height (climax to automatic reaction), from the reaction;
       spring / upthrust: back across the range, to its other side.
     Re-measured Dec 15 2026 with the same reach rule the chart uses to mark "hit". */
  var STATS = {
    dt: { n: 3527, target: 45, days: 20, right20: 43 }, db: { n: 3360, target: 65, days: 31, right20: 58 },
    hs: { n: 935, target: 28, days: 32, right20: 46 }, ihs: { n: 813, target: 52, days: 48, right20: 56 },
    ceiling: { n: 714, target: 64, days: 49, right20: 61 }, floor: { n: 543, target: 45, days: 28, right20: 42 },
    darvas: { n: 4289, target: 68, days: 11, right20: 55 }, darvasDn: { n: 4303, target: 52, days: 9 },
    spring: { n: 578, target: 52, days: 12, right20: 62 }, upthrust: { n: 586, target: 32, days: 14, right20: 47 },
    wacc: { n: 241, target: 59, days: 54, right20: 55 }, wdist: { n: 295, target: 42, days: 34, right20: 44 }
  };
  var NAMES = {
    dt: "Double top", db: "Double bottom",
    hs: "Head and shoulders", ihs: "Inverse head and shoulders",
    ceiling: "Price ceiling", floor: "Price floor",
    darvas: "Darvas box",
    wdist: "Wyckoff distribution", wacc: "Wyckoff accumulation",
    upthrust: "Wyckoff upthrust", spring: "Wyckoff spring"
  };

  /* ---------- helpers ---------- */
  function okBar(b) {
    return b && isFinite(b.time) && isFinite(b.high) && isFinite(b.low) && isFinite(b.close) && b.high >= b.low;
  }
  function atrSeries(d, n) {
    n = n || 14;
    var a = new Array(d.length), s = 0, i, tr, pc;
    for (i = 0; i < d.length; i++) {
      tr = d[i].high - d[i].low;
      if (i) {
        pc = d[i - 1].close;
        tr = Math.max(tr, Math.abs(d[i].high - pc), Math.abs(d[i].low - pc));
      }
      if (i < n) { s += tr; a[i] = s / (i + 1); }
      else a[i] = (a[i - 1] * (n - 1) + tr) / n;
      if (!(a[i] > 0)) a[i] = Math.abs(d[i].close) * 0.01 || 1e-9;
    }
    return a;
  }
  /* average volume of the 50 bars before each bar (0 when there is no volume) */
  function volAvgSeries(d, n) {
    n = n || 50;
    var a = new Array(d.length), s = 0, c = 0, i, v;
    for (i = 0; i < d.length; i++) {
      a[i] = c ? s / c : 0;
      v = +d[i].volume || 0;
      s += v; c++;
      if (c > n) { s -= (+d[i - n].volume || 0); c--; }
    }
    return a;
  }
  function hasVolume(d) {
    var k = 0, i, from = Math.max(0, d.length - 200);
    for (i = from; i < d.length; i++) if ((+d[i].volume || 0) > 0) k++;
    return k > (d.length - from) * 0.8;
  }
  function barsPerYear(d) {
    var n = d.length;
    if (n < 3) return 252;
    var yrs = (d[n - 1].time - d[0].time) / (365.25 * 86400);
    if (!(yrs > 0)) return 252;
    return Math.max(10, Math.min((n - 1) / yrs, 100000));
  }
  function absPx(b) { return Math.abs(b.close) || Math.abs(b.high) || 1; }

  /* ATR zigzag on highs and lows: a turn needs max(mult*ATR, pct*price) against the leg. */
  function zigzag(d, atr, mult, pct) {
    var n = d.length, piv = [], dir = 0, hiI = 0, loI = 0, i, th;
    function P(j, k, live) {
      var p = { i: j, px: k === "h" ? d[j].high : d[j].low, k: k };
      if (live) p.live = 1;
      return p;
    }
    for (i = 1; i < n; i++) {
      th = Math.max(mult * atr[i], pct * absPx(d[i]));
      if (dir === 0) {
        if (d[i].high >= d[hiI].high) hiI = i;
        if (d[i].low <= d[loI].low) loI = i;
        if (hiI < i && d[hiI].high - d[i].low >= th) { piv.push(P(hiI, "h")); dir = -1; loI = i; }
        else if (loI < i && d[i].high - d[loI].low >= th) { piv.push(P(loI, "l")); dir = 1; hiI = i; }
      } else if (dir === 1) {
        if (d[i].high >= d[hiI].high) hiI = i;
        else if (d[hiI].high - d[i].low >= th) { piv.push(P(hiI, "h")); dir = -1; loI = i; }
      } else {
        if (d[i].low <= d[loI].low) loI = i;
        else if (d[i].high - d[loI].low >= th) { piv.push(P(loI, "l")); dir = 1; hiI = i; }
      }
    }
    if (dir === 1) piv.push(P(hiI, "h", 1));
    else if (dir === -1) piv.push(P(loI, "l", 1));
    return piv;
  }
  /* flip bars upside down so every detector is written once, for the top side */
  function mirrorBars(d) {
    var out = new Array(d.length), i, b;
    for (i = 0; i < d.length; i++) {
      b = d[i];
      out[i] = { time: b.time, open: -b.open, high: -b.low, low: -b.high, close: -b.close, volume: b.volume };
    }
    return out;
  }
  function mirrorPivots(p) {
    return p.map(function (x) {
      var y = { i: x.i, px: -x.px, k: x.k === "h" ? "l" : "h" };
      if (x.live) y.live = 1;
      return y;
    });
  }
  function volAt(d, i) {
    var s = 0, c = 0, j;
    for (j = Math.max(0, i - 1); j <= Math.min(d.length - 1, i + 1); j++) { s += (+d[j].volume || 0); c++; }
    return c ? s / c : 0;
  }

  /* the heaviest volume of the last `look` bars */
  function topVol(d, i, look) {
    var v = +d[i].volume || 0, j;
    if (!v) return false;
    for (j = Math.max(0, i - look); j < i; j++) if ((+d[j].volume || 0) > v) return false;
    return true;
  }

  /* first bar after i0 that reaches tgt before a close back through stop (250 bars) */
  function reach(B, i0, tgt, stop) {
    var up = tgt > stop, j, n = B.length;
    for (j = i0 + 1; j < Math.min(n, i0 + 251); j++) {
      if (up ? B[j].high >= tgt : B[j].low <= tgt) return { hitI: j };
      if (up ? B[j].close < stop : B[j].close > stop) return { bustI: j };
    }
    return {};
  }
  function take(rec, r) { if (r.hitI != null) rec.hitI = r.hitI; if (r.bustI != null) rec.bustI = r.bustI; }

  /* ---------- double top (bottom = the same on flipped bars) ---------- */
  function doubles(B, A, P, volOk) {
    var out = [], n = B.length, k, k2, a, t, b, w, top, H, Av, pr, diff, look, s0, hi, j, win, last, conf, bust, rec, tgt, innerHi, x;
    for (k = 1; k + 2 < P.length; k++) {
      a = P[k];
      if (a.k !== "h" || a.live) continue;
      /* the second peak is the next high that comes back to the first one; any
         smaller highs in between must stay well under both peaks */
      t = null; innerHi = -Infinity;
      for (k2 = k + 2; k2 < P.length && P[k2].i - a.i <= 260; k2 += 2) {
        x = P[k2 - 1];
        if (x.live) break;
        b = P[k2];
        /* the valley is the lowest bar between the peaks, whichever scale found them */
        t = { i: a.i + 1, px: Infinity };
        for (j = a.i + 1; j < b.i; j++) if (B[j].low < t.px) t = { i: j, px: B[j].low };
        if (b.k !== "h") break;
        if (b.px > a.px + Math.max(0.6 * A[b.i], 0.04 * Math.abs(a.px))) break;
        w = b.i - a.i;
        top = Math.max(a.px, b.px);
        H = top - t.px;
        diff = Math.abs(a.px - b.px);
        Av = A[t.i]; pr = absPx(B[t.i]);
        var geo = w >= 8 && t.i - a.i >= 3 && b.i - t.i >= 3 && H >= Math.max(2.5 * Av, 0.025 * pr) &&
          diff <= Math.max(0.6 * Av, 0.25 * H) && diff <= 0.04 * Math.abs(top) && innerHi <= Math.min(a.px, b.px) - 0.2 * H;
        if (b.px > innerHi) innerHi = Math.max(innerHi, b.px);
        if (!geo) continue;
        /* it must be a top: the leg into the first peak rose at least 0.6 of the
           pattern's height, and nothing much higher sits just before it */
        if (a.px - P[k - 1].px < 0.6 * H) break;
        look = Math.max(w, 30); s0 = Math.max(0, a.i - look);
        if (a.i - s0 < 5) break;
        hi = -Infinity;
        for (j = s0; j < a.i; j++) if (B[j].high > hi) hi = B[j].high;
        if (hi > top + 0.25 * H) break;
        win = Math.max(2 * w, 20); last = Math.min(n - 1, b.i + win); conf = -1; bust = -1;
        for (j = b.i + 1; j <= last; j++) {
          if (B[j].close > top) { bust = j; break; }
          if (B[j].close < t.px) { conf = j; break; }
        }
        rec = { kind: "dt", i1: a.i, p1: a.px, iT: t.i, pT: t.px, i2: b.i, p2: b.px, top: top, H: H, score: H / Av, from: t.px };
        if (volOk) rec.quieter2 = volAt(B, b.i) < volAt(B, a.i) ? 1 : 0;
        if (conf >= 0) {
          rec.state = "confirmed"; rec.conf = conf;
          tgt = t.px - H; rec.tgt = tgt;
          for (j = conf + 1; j < Math.min(n, conf + 251); j++) {
            if (B[j].low <= tgt) { rec.hitI = j; break; }
            if (B[j].close > top) { rec.bustI = j; break; }
          }
          out.push(rec);
        } else if (bust < 0 && last === n - 1 && k2 >= P.length - 2) {
          rec.state = "forming"; rec.tgt = t.px - H;
          out.push(rec);
        }
        break;
      }
    }
    return out;
  }

  /* ---------- head and shoulders top (inverse = flipped bars) ---------- */
  function headShoulders(B, A, P) {
    var out = [], n = B.length, k, ls, t1, hd, t2, rs, dl, dr, m, hh, Av, pr, look, s0, lo, hi, j, win, last, conf, bust, rec, tgt, gap;
    function neckAt(i) { return t1.px + m * (i - t1.i); }
    for (k = 0; k + 4 < P.length; k++) {
      ls = P[k]; t1 = P[k + 1]; hd = P[k + 2]; t2 = P[k + 3]; rs = P[k + 4];
      if (ls.k !== "h" || hd.k !== "h" || rs.k !== "h" || t1.k !== "l" || t2.k !== "l") continue;
      if (ls.live || t1.live || hd.live || t2.live) continue;
      dl = hd.i - ls.i; dr = rs.i - hd.i;
      if (dl < 4 || dr < 4 || Math.max(dl, dr) / Math.min(dl, dr) > 2.5 || rs.i - ls.i > 400) continue;
      m = (t2.px - t1.px) / (t2.i - t1.i);
      hh = hd.px - neckAt(hd.i);
      Av = A[hd.i]; pr = absPx(B[hd.i]);
      if (hh < Math.max(3 * Av, 0.03 * pr)) continue;
      gap = Math.max(0.5 * Av, 0.15 * hh);
      if (hd.px - ls.px < gap || hd.px - rs.px < gap) continue;
      if (ls.px - neckAt(ls.i) < 0.35 * hh || rs.px - neckAt(rs.i) < 0.35 * hh) continue;
      if (Math.abs(ls.px - rs.px) > 0.4 * hh || Math.abs(t2.px - t1.px) > 0.5 * hh) continue;
      /* a top: the leg into the left shoulder rose at least half the head's height */
      if (k < 1 || ls.px - P[k - 1].px < 0.5 * hh) continue;
      look = Math.max(dl, 30); s0 = Math.max(0, ls.i - look);
      if (ls.i - s0 < 5) continue;
      hi = -Infinity;
      for (j = s0; j < ls.i; j++) if (B[j].high > hi) hi = B[j].high;
      if (hi > hd.px) continue;
      win = Math.max(Math.round(1.5 * dr), 15); last = Math.min(n - 1, rs.i + win); conf = -1; bust = -1;
      for (j = rs.i + 1; j <= last; j++) {
        if (B[j].close > rs.px) { bust = j; break; }
        if (B[j].close < neckAt(j)) { conf = j; break; }
      }
      rec = { kind: "hs", iLS: ls.i, pLS: ls.px, iT1: t1.i, pT1: t1.px, iH: hd.i, pH: hd.px, iT2: t2.i, pT2: t2.px,
        iRS: rs.i, pRS: rs.px, slope: m, H: hh, score: hh / Av };
      if (conf >= 0) {
        tgt = neckAt(conf) - hh;
        rec.state = "confirmed"; rec.conf = conf; rec.neckConf = neckAt(conf); rec.tgt = tgt; rec.from = rec.neckConf;
        for (j = conf + 1; j < Math.min(n, conf + 251); j++) {
          if (B[j].low <= tgt) { rec.hitI = j; break; }
          if (B[j].close > rs.px) { rec.bustI = j; break; }
        }
        out.push(rec);
      } else if (bust < 0 && last === n - 1 && k + 4 >= P.length - 2) {
        rec.state = "forming"; rec.neckConf = neckAt(n - 1); rec.tgt = rec.neckConf - hh; rec.from = rec.neckConf;
        out.push(rec);
      }
    }
    return out;
  }

  /* ---------- price ceiling + upthrust (floor + spring = flipped bars) ----------
     A ceiling is a level price touched at least 3 times over at least 15 bars,
     with a real pullback between touches, and no close above it.
     It ends ("broken") on the first close above. An upthrust is a push above a level
     touched at least twice that closes back under it within 3 bars and goes no more
     than a quarter of the range (or 1.5 ATR) above it. */
  function levels(B, A, P) {
    var n = B.length, Hs = [], i, out = { lv: [], ut: [] }, used = {}, ai;
    for (i = 0; i < P.length; i++) if (P[i].k === "h") Hs.push(P[i]);
    for (ai = 0; ai < Hs.length; ai++) {
      var a = Hs[ai];
      if (used[a.i]) continue;
      var hw = Math.max(0.3 * A[a.i], 0.006 * absPx(B[a.i]));
      var top = a.px, touches = [a], nextH = ai + 1, end = n - 1, endKind = "active", j, b, lastT;
      for (j = a.i + 1; j < n; j++) {
        if (B[j].close > top) { end = j; endKind = "break"; break; }
        if (nextH < Hs.length && Hs[nextH].i === j) {
          b = Hs[nextH++];
          if (b.px > top + hw) { end = j; endKind = "pierce"; break; }
          if (b.px >= top - 2 * hw) {
            touches.push(b);
            if (b.px > top) top = b.px;
          }
        }
        lastT = touches[touches.length - 1].i;
        if (j - lastT > Math.max(250, 3 * (lastT - a.i))) { end = Math.min(n - 1, lastT + 10); endKind = "faded"; break; }
      }
      if (touches.length < 2) continue;
      var span = touches[touches.length - 1].i - a.i;
      /* the range under the level: the lowest low while price kept coming back to it */
      var rangeLo = Infinity, lastTouch = touches[touches.length - 1].i;
      for (j = a.i; j <= Math.min(lastTouch, n - 1); j++) if (B[j].low < rangeLo) rangeLo = B[j].low;
      var H = top - rangeLo;
      /* measured move: a break above the ceiling projects the range's height above it */
      var rec = { top: top, hw: hw, i0: a.i, touches: touches.map(function (x) { return x.i; }), end: end, endKind: endKind, H: H, lo: rangeLo, from: top, tgt: top + H };
      var isLevel = touches.length >= 3 && span >= 15;
      /* upthrust test at the bar the level ended */
      var ut = null;
      /* upthrusts only count at the top of a real trading range: no deeper than 35%
         of price and no longer than 300 bars */
      if ((endKind === "break" || endKind === "pierce") && span >= 10 && H <= 0.35 * Math.abs(top) && end - a.i <= 300) {
        var maxD = Math.max(0.25 * H, 1.5 * A[end]), ext = -Infinity, extI = -1, back = -1, k2;
        for (k2 = end; k2 <= Math.min(n - 1, end + 2); k2++) {
          if (B[k2].high > ext) { ext = B[k2].high; extI = k2; }
          if (B[k2].close <= top) { back = k2; break; }
        }
        if (back >= 0 && ext - top <= maxD && ext > top) {
          var aboveHw = 0;
          for (k2 = end; k2 < back; k2++) if (B[k2].close > top + hw) aboveHw = 1;
          if (!aboveHw) {
            /* an upthrust projects a move back across the range, to its low */
            ut = { kind: "upthrust", i: extI, ext: ext, back: back, level: top, i0: a.i, touches: rec.touches.slice(), H: H, from: top, tgt: top - H };
            /* follow-through: a close under the upthrust bar's low within 10 bars,
               before price goes above the upthrust high */
            for (k2 = back + 1; k2 < Math.min(n, back + 11); k2++) {
              if (B[k2].high > ext) { ut.failI = k2; break; }
              if (B[k2].close < B[extI].low) { ut.conf = k2; break; }
            }
            ut.state = ut.conf != null ? "confirmed" : (ut.failI != null ? "failed" : (back + 10 >= n - 1 ? "forming" : "unconfirmed"));
            if (ut.conf != null) take(ut, reach(B, ut.conf, ut.tgt, ut.ext));
          }
        }
      }
      if (ut) { rec.endKind = endKind = "upthrust"; rec.end = end = ut.i; out.ut.push(ut); }
      /* a range deeper than 35% of price is not a rectangle; no measured move for it */
      if (H > 0.35 * Math.abs(top)) { rec.tgt = null; rec.wide = 1; }
      if (endKind === "break" && rec.tgt != null) take(rec, reach(B, end, rec.tgt, rangeLo));
      if (isLevel) {
        rec.kind = "ceiling";
        rec.state = endKind === "active" ? "active" : (endKind === "break" ? "broken" : (endKind === "upthrust" ? "upthrust" : "ended"));
        out.lv.push(rec);
      }
      if (isLevel || ut) rec.touches.forEach(function (ti) { used[ti] = 1; });
    }
    return out;
  }

  /* ---------- Darvas box ----------
     Darvas: a stock at a new 52-week high; the box top is a high not exceeded for
     3 days, the box bottom is the lowest low after it not broken for 3 days.
     Buy on a close above the top, out on a close below the bottom. */
  function darvas(d, A, volAvg, volOk) {
    var n = d.length, bpy = Math.round(barsPerYear(d)), out = [], i;
    var look = Math.max(20, bpy);
    /* rolling max of the high over the prior `look` bars (monotonic deque) */
    var priorMax = new Array(n), dq = [], qh = 0;
    for (i = 0; i < n; i++) {
      while (qh < dq.length && dq[qh] < i - look) qh++;
      priorMax[i] = qh < dq.length ? d[dq[qh]].high : Infinity;
      while (dq.length > qh && d[dq[dq.length - 1]].high <= d[i].high) dq.pop();
      dq.push(i);
    }
    var state = 0, top = 0, topI = -1, cnt = 0, bot = 0, botI = -1, bcnt = 0, box = null, b, h;
    for (i = look; i < n; i++) {
      b = d[i];
      if (box) {
        if (b.close > box.top) {
          box.state = "breakout"; box.out = i;
          if (volOk && volAvg[i] > 0) box.volx = (+b.volume || 0) / volAvg[i];
          take(box, reach(d, i, box.tgt, box.bot));
          out.push(box); box = null; state = 0;
        } else if (b.close < box.bot) {
          box.state = "broken"; box.out = i; box.from = box.bot; box.tgt = box.bot - box.H;
          take(box, reach(d, i, box.tgt, box.top));
          out.push(box); box = null; state = 0;
          continue;
        } else continue;
      }
      if (state === 0) {
        if (b.high >= priorMax[i]) { state = 1; top = b.high; topI = i; cnt = 0; }
        continue;
      }
      if (state === 1) {
        /* top: 3 bars that do not exceed the high */
        if (b.high > top) { top = b.high; topI = i; cnt = 0; continue; }
        cnt++;
        if (cnt === 1 || b.low < bot) { bot = b.low; botI = i; bcnt = 0; } else bcnt++;
        if (cnt < 3) continue;
        state = 2;
        if (bcnt < 3) continue;
      } else if (state === 2) {
        /* bottom: the lowest low after the top, not broken for 3 bars */
        if (b.high > top) { state = 1; top = b.high; topI = i; cnt = 0; continue; }
        if (b.low < bot) { bot = b.low; botI = i; bcnt = 0; continue; }
        bcnt++;
        if (bcnt < 3) continue;
      }
      h = top - bot;
      if (h >= A[i] && h <= 0.25 * Math.abs(top)) {
        /* measured move: the box's height added above the top on a breakout (under the bottom on a break down) */
        box = { kind: "darvas", top: top, bot: bot, topI: topI, botI: botI, done: i, state: "active", H: h, from: top, tgt: top + h };
      }
      state = 0;
    }
    if (box) out.push(box);
    return out;
  }

  /* ---------- Wyckoff distribution (accumulation = flipped bars) ----------
     Buying climax: the highest high of 120 bars after a rise of at least 13% (or 8 ATR),
     on a wide bar (1.5 ATR) with 1.5 times the 50-bar volume or the heaviest volume of
     20 bars (2.2 ATR when there is no volume), not exceeded for 3 bars. Automatic reaction: the low 3 to 30 bars
     later, at least 3 ATR and 5% under the climax. Secondary test: a later high in the
     top 35% of the range on less volume than the climax. Upthrust after distribution
     (UTAD): a push above the climax that closes back inside within 3 bars, at least
     15 bars into the range, no more than a quarter of the range above it.
     Sign of weakness: a close under the reaction low after at least 20 bars with a
     secondary test. The range fails on a close a quarter of the range above the
     climax, or 3 closes in a row above it. */
  function wyckoff(B, A, va, volOk) {
    var n = B.length, out = [], i, j, k, skipTo = -1;
    for (i = 30; i < n - 4; i++) {
      if (i <= skipTo) continue;
      var bc = B[i].high, ok = true;
      for (k = Math.max(0, i - 120); k < i; k++) if (B[k].high >= bc) { ok = false; break; }
      if (!ok) continue;
      for (k = i + 1; k <= i + 3; k++) if (B[k].high > bc) { ok = false; break; }
      if (!ok) continue;
      var lo = Infinity;
      for (k = Math.max(0, i - 120); k < i; k++) if (B[k].low < lo) lo = B[k].low;
      if (bc - lo < Math.max(0.13 * absPx(B[i]), 8 * A[i])) continue;
      /* climax bar: this bar or a neighbour, wide and heavy */
      var climax = false, cv = 0, rg, vr;
      for (k = Math.max(0, i - 1); k <= i + 1; k++) {
        rg = B[k].high - B[k].low; vr = volOk && va[k] > 0 ? (+B[k].volume || 0) / va[k] : 0;
        if (volOk ? (rg >= 1.5 * A[k] && (vr >= 1.5 || topVol(B, k, 20))) : rg >= 2.2 * A[k]) climax = true;
        if ((+B[k].volume || 0) > cv) cv = +B[k].volume || 0;
      }
      if (!climax) continue;
      var arI = -1, arLo = Infinity;
      for (k = i + 1; k <= Math.min(n - 1, i + 30); k++) {
        if (B[k].high > bc) break;
        if (B[k].low < arLo) { arLo = B[k].low; arI = k; }
      }
      if (arI < i + 3) continue;
      var H = bc - arLo;
      if (H < Math.max(3 * A[i], 0.05 * absPx(B[i]))) continue;
      var stI = -1, utI = -1, utExt = 0, sow = -1, fail = -1, over = 0, end = -1, c, back;
      for (j = arI + 1; j < Math.min(n, i + 300); j++) {
        c = B[j].close;
        if (c > bc + 0.25 * H) { fail = j; break; }
        if (c > bc) { over++; if (over >= 3) { fail = j; break; } } else over = 0;
        if (stI < 0 && j >= arI + 2 && B[j].high >= bc - 0.35 * H && B[j].high <= bc + 0.25 * H &&
            (!volOk || volAt(B, j) < cv)) stI = j;
        if (utI < 0 && j >= i + 15 && B[j].high > bc && B[j].high - bc <= 0.25 * H) {
          back = -1;
          for (k = j; k <= Math.min(n - 1, j + 2); k++) if (B[k].close <= bc) { back = k; break; }
          if (back >= 0) { utI = j; utExt = B[j].high; }
        }
        if (c < arLo) {
          if (j - i >= 20 && stI >= 0) sow = j; else fail = j;
          break;
        }
      }
      if (fail >= 0) { skipTo = fail; continue; }
      /* measured move: the range's height projected under the reaction low */
      var rec = { kind: "wdist", iC: i, pC: bc, iAR: arI, pAR: arLo, iST: stI, H: H, from: arLo, tgt: arLo - H };
      if (stI >= 0) rec.pST = B[stI].high;
      if (utI >= 0) { rec.iUT = utI; rec.pUT = utExt; }
      if (sow >= 0) {
        rec.state = "confirmed"; rec.conf = sow;
        take(rec, reach(B, sow, rec.tgt, bc));
        end = sow;
      } else if (j >= n - 1) {
        if (n - 1 - i >= 20 && stI >= 0) { rec.state = "forming"; end = n - 1; }
      }
      if (!rec.state) { skipTo = Math.max(skipTo, j); continue; }
      rec.end = end;
      rec.phase = rec.state === "confirmed" ? "D" : (utI >= 0 ? "C" : "B");
      out.push(rec);
      skipTo = end;
    }
    return out;
  }

  /* ---------- run everything ---------- */
  function dedupe(list) {
    list.sort(function (a, b) { return (b.score || 0) - (a.score || 0); });
    var keep = [];
    list.forEach(function (p) {
      var clash = keep.some(function (q) {
        if (p.conf != null && q.conf != null && Math.abs(p.conf - q.conf) <= 3) return true;
        var ps = p.i1 != null ? p.i1 : p.iLS, pe = p.i2 != null ? p.i2 : p.iRS, qs = q.i1 != null ? q.i1 : q.iLS, qe = q.i2 != null ? q.i2 : q.iRS;
        if (p.conf != null && q.conf != null && Math.abs(p.conf - q.conf) <= 15 && ps < qe && qs < pe) return true;
        var pa = p.i1 != null ? [p.i1, p.i2] : [p.iLS, p.iRS], qa = q.i1 != null ? [q.i1, q.i2] : [q.iLS, q.iRS];
        if (Math.abs(pa[0] - qa[0]) <= 3 && Math.abs(pa[1] - qa[1]) <= 3) return true;
        if (p.state === "forming" && q.state === "forming") return true;
        return false;
      });
      if (!clash) keep.push(p);
    });
    return keep;
  }
  function flipRec(r) {
    var o = {}, k;
    for (k in r) if (Object.prototype.hasOwnProperty.call(r, k)) o[k] = r[k];
    ["p1", "pT", "p2", "top", "tgt", "pLS", "pT1", "pH", "pT2", "pRS", "neckConf", "level", "ext", "pC", "pAR", "pST", "pUT", "from", "lo"].forEach(function (f) {
      if (typeof o[f] === "number") o[f] = -o[f];
    });
    if (typeof o.slope === "number") o.slope = -o.slope;
    o.flipped = 1;
    return o;
  }

  function find(d, opt) {
    opt = opt || {};
    var res = { dt: [], db: [], hs: [], ihs: [], ceiling: [], floor: [], darvas: [], wdist: [], wacc: [], upthrust: [], spring: [] };
    if (!d || d.length < 60) return res;
    var A = atrSeries(d, 14), M = mirrorBars(d), va = volAvgSeries(d, 50), volOk = hasVolume(d), si, P, PM, L, LM;
    var dt = [], db = [], hs = [], ihs = [];
    for (si = 0; si < SCALES.length; si++) {
      P = zigzag(d, A, SCALES[si][0], SCALES[si][1]);
      PM = mirrorPivots(P);
      dt = dt.concat(doubles(d, A, P, volOk));
      db = db.concat(doubles(M, A, PM, volOk).map(flipRec));
      hs = hs.concat(headShoulders(d, A, P));
      ihs = ihs.concat(headShoulders(M, A, PM).map(flipRec));
      if (si === 0) {
        L = levels(d, A, P); LM = levels(M, A, PM);
        res.ceiling = L.lv;
        res.upthrust = L.ut;
        res.floor = LM.lv.map(flipRec).map(function (r) { r.kind = "floor"; if (r.state === "upthrust") r.state = "spring"; return r; });
        res.spring = LM.ut.map(flipRec).map(function (r) { r.kind = "spring"; return r; });
      }
    }
    res.dt = dedupe(dt).map(function (r) { r.kind = "dt"; return r; });
    res.db = dedupe(db).map(function (r) { r.kind = "db"; return r; });
    res.hs = dedupe(hs).map(function (r) { r.kind = "hs"; return r; });
    res.ihs = dedupe(ihs).map(function (r) { r.kind = "ihs"; return r; });
    res.darvas = darvas(d, A, va, volOk);
    res.wdist = wyckoff(d, A, va, volOk);
    res.wacc = wyckoff(M, A, va, volOk).map(flipRec).map(function (r) { r.kind = "wacc"; return r; });
    /* a spring or upthrust that is already part of a Wyckoff range is drawn once, in the range */
    function notInRange(list) {
      return function (s) {
        return !list.some(function (w) { return w.iUT != null && Math.abs(w.iUT - s.i) <= 3; });
      };
    }
    res.spring = res.spring.filter(notInRange(res.wacc));
    res.upthrust = res.upthrust.filter(notInRange(res.wdist));
    ["dt", "db", "hs", "ihs"].forEach(function (k) {
      res[k].sort(function (a, b) { return (a.conf != null ? a.conf : 1e9) - (b.conf != null ? b.conf : 1e9); });
    });
    res.volume = volOk;
    return res;
  }

  /* price and percent text for targets */
  function fmtPx(v) {
    var a = Math.abs(v), s;
    if (a >= 1000) {
      s = String(Math.round(a)).replace(/\B(?=(\d{3})+(?!\d))/g, ",");
    } else if (a >= 1) s = a.toFixed(2);
    else s = a.toPrecision(3);
    return (v < 0 ? "-" : "") + s;
  }
  function fmtPct(x) {
    var r = Math.abs(x) >= 10 ? Math.round(x) : Math.round(x * 10) / 10;
    return (r > 0 ? "+" : r < 0 ? "\u2212" : "") + Math.abs(r) + "%";
  }
  function statKey(kind, p) { return kind === "darvas" && p.state === "broken" ? "darvasDn" : kind; }
  /* target block for a pattern record: where it projects, how far, and how often that worked */
  function targetOf(kind, p, lastClose) {
    if (p.tgt == null || !isFinite(p.tgt) || p.from == null || !isFinite(p.from) || !p.from) return null;
    var st = STATS[statKey(kind, p)] || {};
    var t = {
      target: Math.round(p.tgt * 1e4) / 1e4,
      from: Math.round(p.from * 1e4) / 1e4,
      move: Math.round(Math.abs(p.tgt - p.from) * 1e4) / 1e4,
      movePct: Math.round((p.tgt - p.from) / Math.abs(p.from) * 1000) / 10,
      dir: p.tgt >= p.from ? "up" : "down",
      reachPct: st.target != null ? st.target : null,
      medianBars: st.days != null ? st.days : null,
      reached: p.hitI != null ? 1 : 0
    };
    if (lastClose) t.fromNowPct = Math.round((p.tgt - lastClose) / Math.abs(lastClose) * 1000) / 10;
    return t;
  }
  /* the words "if it breaks" go with a target that waits on a break */
  function pending(kind, p) {
    return p.state === "forming" || p.state === "active";
  }
  function trigWord(kind, p) {
    if (kind === "dt" || kind === "hs") return "if it closes under the neckline at " + fmtPx(p.from);
    if (kind === "db" || kind === "ihs") return "if it closes over the neckline at " + fmtPx(p.from);
    if (kind === "ceiling" || kind === "darvas") return "if it breaks above " + fmtPx(p.from);
    if (kind === "floor") return "if it breaks below " + fmtPx(p.from);
    if (kind === "wdist") return "if it closes under " + fmtPx(p.from);
    if (kind === "wacc") return "if it closes over " + fmtPx(p.from);
    return "if it follows through";
  }
  function targetText(kind, p, t) {
    if (!t) return "";
    if (pending(kind, p)) return trigWord(kind, p) + ", target " + fmtPx(t.target) + " (" + fmtPct(t.movePct) + ")";
    var base = (kind === "dt" || kind === "db" || kind === "hs" || kind === "ihs") ? "neckline" : "break";
    var s = "target " + fmtPx(t.target) + " (" + fmtPct(t.movePct) + " from the " + base + " at " + fmtPx(t.from);
    if (t.fromNowPct != null && !t.reached) s += ", " + fmtPct(t.fromNowPct) + " from here";
    return s + ")" + (t.reached ? ", reached" : "");
  }

  /* what is live right now, for the legend and the desktop "This stock" read */
  function summary(d, res) {
    res = res || find(d);
    var n = d ? d.length : 0, out = [];
    if (!n) return out;
    var recent = n - 1 - 20;
    var BEAR = { dt: 1, hs: 1, wdist: 1, upthrust: 1 };
    function lvl(kind, p) {
      var v = (kind === "dt" || kind === "db") ? p.pT : (kind === "hs" || kind === "ihs") ? (p.neckConf != null ? p.neckConf : (p.pT1 + p.pT2) / 2)
        : (kind === "wacc" || kind === "wdist") ? p.pAR : (kind === "spring" || kind === "upthrust") ? p.level
        : kind === "darvas" ? (p.state === "breakout" ? p.top : p.bot) : p.top;
      return v == null || !isFinite(v) ? null : Math.round(Math.abs(v) * 100) / 100;
    }
    function tone(kind, p) {
      if (kind === "ceiling") return p.state === "broken" ? "good" : "bad";
      if (kind === "floor") return p.state === "broken" ? "bad" : "good";
      if (kind === "darvas") return "good";
      return BEAR[kind] ? "bad" : "good";
    }
    var lastClose = d[n - 1].close;
    function add(kind, p, text) {
      var t = targetOf(kind, p, lastClose), tt = targetText(kind, p, t);
      var item = { kind: kind, name: NAMES[kind], head: text, text: tt ? text + " \u2192 " + tt : text, state: p.state, level: lvl(kind, p), tone: tone(kind, p) };
      if (t) {
        item.target = t.target; item.from = t.from; item.move = t.move; item.movePct = t.movePct; item.dir = t.dir;
        item.fromNowPct = t.fromNowPct; item.reachPct = t.reachPct; item.medianBars = t.medianBars; item.reached = t.reached;
        item.ifBreak = pending(kind, p) ? 1 : 0;
      }
      out.push(item);
    }
    ["dt", "db", "hs", "ihs"].forEach(function (k) {
      res[k].forEach(function (p) {
        if (p.state === "forming") add(k, p, NAMES[k] + " forming");
        else if (p.conf >= recent && p.hitI == null && p.bustI == null) add(k, p, NAMES[k] + " confirmed " + (n - 1 - p.conf) + " bars ago");
      });
    });
    [["ceiling", "ceiling"], ["floor", "floor"]].forEach(function (c) {
      res[c[0]].forEach(function (p) {
        if (p.state === "active") add(c[0], p, "Price " + c[1] + " at " + fmtPx(p.top) + ", " + p.touches.length + " touches");
        else if (p.state === "broken" && p.end >= n - 6) add(c[0], p, "Broke a " + p.touches.length + "-touch " + c[1] + " at " + fmtPx(p.top));
      });
    });
    res.darvas.forEach(function (p) {
      if (p.state === "active") add("darvas", p, "Darvas box in place");
      else if (p.state === "breakout" && p.out >= n - 6) add("darvas", p, "Darvas box breakout");
    });
    ["wacc", "wdist"].forEach(function (k) {
      res[k].forEach(function (p) {
        if (p.state === "forming") add(k, p, NAMES[k] + " range, phase " + p.phase);
        else if (p.conf >= recent) add(k, p, NAMES[k] + " confirmed");
      });
    });
    ["spring", "upthrust"].forEach(function (k) {
      res[k].forEach(function (p) {
        if (p.i >= recent && (p.state === "confirmed" || p.state === "forming")) add(k, p, NAMES[k] + (p.state === "confirmed" ? " confirmed" : ", waiting for follow-through"));
      });
    });
    return out;
  }

  /* ---------- drawing pack for jh-chart-engine paintPat ---------- */
  function detect(d, opt) {
    var empty = { markers: [], zones: [], lines: [], shapes: [], found: null, live: [], note: "need more bars", legend: "", version: VERSION };
    if (!d || d.length < 60) return empty;
    var bars = [], i;
    for (i = 0; i < d.length; i++) if (okBar(d[i])) bars.push(d[i]);
    if (bars.length < 60) return empty;
    d = bars;
    var res = find(d, opt), n = d.length, last = d[n - 1];
    function T(j) { return d[Math.max(0, Math.min(n - 1, j))].time; }
    var mk = [], zones = [], lines = [], shapes = [];
    function poly(pts, color, w, dash, lab) { shapes.push({ kind: "poly", pts: pts, color: color, w: w || 1.6, dash: dash || "", lab: lab || "" }); }
    function tgtLine(t0, j1, px, hit, lab, color) {
      lines.push({ t0: t0, t1: T(j1), px: px, color: hit ? MUTE : color, dash: "4 3", lab: hit ? lab + " hit" : lab, kind: "tgt", hit: hit ? 1 : 0 });
    }
    /* "DT target 412.30 (-8.1%) · 45% reach it" */
    function tLab(short, kind, p, cond) {
      var st = STATS[statKey(kind, p)] || {}, mv = (p.tgt - p.from) / Math.abs(p.from) * 100;
      return short + " target " + fmtPx(p.tgt) + " (" + fmtPct(mv) + ")" + (cond ? " if it breaks" : "") + (st.target != null ? " \u00b7 " + st.target + "% reach it" : "");
    }
    /* a target that waits on a break: a short dashed line at the right edge */
    function condLine(kind, p, short) {
      if (p.tgt == null || !isFinite(p.tgt)) return;
      lines.push({ t0: T(Math.max(0, n - 25)), t1: T(n - 1), px: p.tgt, color: CYAN, dash: "2 4", lab: tLab(short, kind, p, 1), kind: "tgt", cond: 1 });
    }
    function endOf(p) {
      if (p.hitI != null) return p.hitI;
      if (p.bustI != null) return p.bustI;
      return Math.min(n - 1, p.conf + 60);
    }

    /* doubles */
    [["dt", DN, "aboveBar", "arrowDown", "DT"], ["db", UP, "belowBar", "arrowUp", "DB"]].forEach(function (cfg) {
      res[cfg[0]].forEach(function (p) {
        var forming = p.state === "forming", col = forming ? CYAN : cfg[1];
        var pts = [{ t: T(p.i1), p: p.p1 }, { t: T(p.iT), p: p.pT }, { t: T(p.i2), p: p.p2 }];
        if (!forming) pts.push({ t: T(p.conf), p: p.pT });
        poly(pts, col, 1.6, forming ? "4 3" : "");
        lines.push({ t0: T(p.iT), t1: T(forming ? n - 1 : p.conf), px: p.pT, color: col, dash: "4 3", lab: forming ? cfg[4] + "? neckline" : "", kind: "neck" });
        if (forming) {
          mk.push({ time: T(p.i2), position: cfg[2], color: CYAN, shape: "circle", text: cfg[4] + "?" });
          condLine(cfg[0], p, cfg[4]);
        } else {
          mk.push({ time: T(p.conf), position: cfg[2], color: cfg[1], shape: cfg[3], text: cfg[4] });
          tgtLine(T(p.conf), endOf(p), p.tgt, p.hitI != null, tLab(cfg[4], cfg[0], p), GOLD);
        }
      });
    });
    /* head and shoulders */
    [["hs", DN, "aboveBar", "arrowDown", "H&S"], ["ihs", UP, "belowBar", "arrowUp", "Inv H&S"]].forEach(function (cfg) {
      res[cfg[0]].forEach(function (p) {
        var forming = p.state === "forming", col = forming ? CYAN : cfg[1];
        var jEnd = forming ? n - 1 : p.conf;
        poly([{ t: T(p.iLS), p: p.pLS }, { t: T(p.iT1), p: p.pT1 }, { t: T(p.iH), p: p.pH }, { t: T(p.iT2), p: p.pT2 }, { t: T(p.iRS), p: p.pRS }], col, 1.6, forming ? "4 3" : "");
        poly([{ t: T(p.iT1), p: p.pT1 }, { t: T(jEnd), p: p.pT1 + p.slope * (jEnd - p.iT1) }], col, 1, "4 3", "");
        var sh = cfg[0] === "hs" ? "aboveBar" : "belowBar";
        mk.push({ time: T(p.iLS), position: sh, color: col, shape: "circle", text: "LS" });
        mk.push({ time: T(p.iH), position: sh, color: col, shape: "circle", text: "H" });
        mk.push({ time: T(p.iRS), position: sh, color: col, shape: "circle", text: forming ? "RS?" : "RS" });
        if (!forming) {
          mk.push({ time: T(p.conf), position: cfg[2], color: cfg[1], shape: cfg[3], text: cfg[4] });
          tgtLine(T(p.conf), endOf(p), p.tgt, p.hitI != null, tLab(cfg[4], cfg[0], p), GOLD);
        } else condLine(cfg[0], p, cfg[4]);
      });
    });
    /* ceilings and floors */
    [["ceiling", DN, "Ceiling", "arrowUp", "belowBar", UP, "Broke ceiling", "aboveBar"],
     ["floor", UP, "Floor", "arrowDown", "aboveBar", DN, "Broke floor", "belowBar"]].forEach(function (cfg) {
      res[cfg[0]].forEach(function (p) {
        var active = p.state === "active";
        lines.push({ t0: T(p.i0), t1: T(p.end), px: p.top, color: active ? cfg[1] : MUTE, dash: active ? "" : "6 4", w: active ? 2 : 1.2,
          lab: cfg[2] + " ×" + p.touches.length + " " + fmtPx(p.top), kind: cfg[0] });
        p.touches.forEach(function (ti) {
          mk.push({ time: T(ti), position: cfg[7], color: active ? cfg[1] : MUTE, shape: "square", text: "" });
        });
        if (p.state === "broken") {
          mk.push({ time: T(p.end), position: cfg[4], color: cfg[5], shape: cfg[3], text: cfg[6] });
          tgtLine(T(p.end), p.hitI != null ? p.hitI : (p.bustI != null ? p.bustI : Math.min(n - 1, p.end + 60)), p.tgt, p.hitI != null, tLab(cfg[2], cfg[0], p), GOLD);
        } else if (active) condLine(cfg[0], p, cfg[2]);
      });
    });
    /* Darvas boxes */
    res.darvas.forEach(function (p, bi) {
      var j1 = p.out != null ? p.out : n - 1;
      var fill = p.state === "breakout" ? "rgba(8,153,129,.13)" : (p.state === "broken" ? "rgba(242,54,69,.10)" : "rgba(38,198,218,.14)");
      zones.push({ t0: T(p.topI), t1: T(j1), hi: p.top, lo: p.bot, color: fill, stroke: p.state === "broken" ? DN : (p.state === "breakout" ? UP : CYAN), lab: bi === res.darvas.length - 1 ? "Darvas box" : "", labc: CYAN });
      if (p.state === "breakout") mk.push({ time: T(p.out), position: "belowBar", color: UP, shape: "arrowUp", text: "Darvas ↑" + (p.volx ? " " + p.volx.toFixed(1) + "× vol" : "") });
      if (p.state === "broken") mk.push({ time: T(p.out), position: "aboveBar", color: DN, shape: "arrowDown", text: "Darvas ↓" });
      /* targets: only for the recent boxes, so a long history is not covered in lines */
      if (p.state === "active") condLine("darvas", p, "Darvas");
      else if (p.out != null && p.out >= n - 260) tgtLine(T(p.out), p.hitI != null ? p.hitI : (p.bustI != null ? p.bustI : Math.min(n - 1, p.out + 40)), p.tgt, p.hitI != null, tLab("Darvas", "darvas", p), GOLD);
    });
    /* Wyckoff ranges */
    [["wacc", UP, "Wyckoff accumulation", ["SC", "AR", "ST", "Spring", "SOS"], "belowBar", "aboveBar", "arrowUp"],
     ["wdist", DN, "Wyckoff distribution", ["BC", "AR", "ST", "UTAD", "SOW"], "aboveBar", "belowBar", "arrowDown"]].forEach(function (cfg) {
      res[cfg[0]].forEach(function (p) {
        var hi = Math.max(p.pC, p.pAR), lo = Math.min(p.pC, p.pAR);
        var fill = cfg[0] === "wacc" ? "rgba(8,153,129,.10)" : "rgba(242,54,69,.10)";
        zones.push({ t0: T(p.iC), t1: T(p.end), hi: hi, lo: lo, color: fill, stroke: cfg[1], lab: cfg[2] + (p.state === "forming" ? ", phase " + p.phase : ""), labc: cfg[1] });
        var L = cfg[3];
        mk.push({ time: T(p.iC), position: cfg[4], color: cfg[1], shape: "circle", text: L[0] });
        mk.push({ time: T(p.iAR), position: cfg[5], color: cfg[1], shape: "circle", text: L[1] });
        if (p.iST >= 0) mk.push({ time: T(p.iST), position: cfg[4], color: cfg[1], shape: "circle", text: L[2] });
        if (p.iUT != null) mk.push({ time: T(p.iUT), position: cfg[4], color: VIOLET, shape: cfg[0] === "wacc" ? "arrowUp" : "arrowDown", text: L[3] });
        if (p.state === "confirmed") {
          mk.push({ time: T(p.conf), position: cfg[5], color: cfg[1], shape: cfg[6], text: L[4] });
          tgtLine(T(p.conf), p.hitI != null ? p.hitI : (p.bustI != null ? p.bustI : Math.min(n - 1, p.conf + 60)), p.tgt, p.hitI != null, tLab("Wyckoff", cfg[0], p), GOLD);
        } else condLine(cfg[0], p, "Wyckoff");
      });
    });
    /* standalone springs and upthrusts */
    [["spring", "belowBar", "arrowUp", "Spring", UP], ["upthrust", "aboveBar", "arrowDown", "Upthrust", DN]].forEach(function (cfg) {
      res[cfg[0]].forEach(function (p) {
        if (p.state !== "confirmed" && p.state !== "forming") return;
        var col = p.state === "confirmed" ? cfg[4] : CYAN;
        lines.push({ t0: T(p.i0), t1: T(Math.min(n - 1, p.i + 5)), px: p.level, color: VIOLET, dash: "3 3", lab: "", kind: cfg[0] });
        mk.push({ time: T(p.i), position: cfg[1], color: col, shape: cfg[2], text: cfg[3] + (p.state === "confirmed" ? "" : "?") });
        if (p.state === "confirmed") tgtLine(T(p.conf), p.hitI != null ? p.hitI : (p.bustI != null ? p.bustI : Math.min(n - 1, p.conf + 40)), p.tgt, p.hitI != null, tLab(cfg[3], cfg[0], p), GOLD);
        else condLine(cfg[0], p, cfg[3]);
      });
    });

    mk.sort(function (a, b) { return a.time - b.time; });
    var live = summary(d, res);
    var bits = live.map(function (x) { return x.text; });
    return {
      version: VERSION,
      markers: mk,
      zones: zones,
      lines: lines,
      shapes: shapes,
      found: res,
      live: live,
      note: bits.join(" · ") || "no live pattern",
      legend: bits.slice(0, 3).join(" · "),
      legendPts: [{ time: last.time, value: last.close }]
    };
  }

  root.jhChartPatterns = detect;
  root.jhChartPatternsFind = find;
  root.jhChartPatternsSummary = summary;
  root.jhChartPatternsStats = STATS;
  if (typeof module !== "undefined" && module.exports) {
    module.exports = { detect: detect, find: find, summary: summary, zigzag: zigzag, atrSeries: atrSeries, NAMES: NAMES, STATS: STATS, VERSION: VERSION, targetOf: targetOf, fmtPx: fmtPx, fmtPct: fmtPct };
  }
})(typeof window !== "undefined" ? window : globalThis);
