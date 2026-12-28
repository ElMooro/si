/* jh-chart-proviews.js 1.0.1 (2026-12-22; 1.0.1: the newest session's profile and label leave the newest bars clear, lighter cells,
   fading rotation tails, regression box shows the benchmark it uses; 1.0.2 adds the Analysis menu buttons as the menu opens)
   Khalid, Dec 22 2026 04:33 UTC: "Any other charting tool that hedge funds and institutional investors , bloomberg terminal
   use that my system dont have add especially the popular ones".
   Five professional chart tools that chart.html did not have, all worked out from the chart's own daily and intraday bars:
     - Relative rotation graph (Bloomberg RRG): RS-Ratio against RS-Momentum, weekly, with tails. JdK-style open replica,
       because the exact JdK formula is not published: RS = 100 x price / benchmark; RS-Ratio = 100 + z-score of RS over 14
       weeks; RS-Momentum = 100 + z-score of RS-Ratio's one-week % change over 14 weeks.
     - Seasonal years (Bloomberg SEAG): every year's path from its first day, the 5 / 10 / 15-year average and this year.
     - Regression (Bloomberg HRA / BETA): returns against a benchmark, raw beta, Bloomberg's adjusted beta
       (0.67 x raw + 0.33), alpha, R squared, correlation, standard error, weekly or daily, 1 to 10 years.
     - Market Profile (TPO, Steidlmayer / CBOT): each session's time at price, point of control, 70% value area by the CBOT
       two-row rule, initial balance on intraday bars.
     - Session volume profile: each session's volume at price, point of control and 70% value area.
   Market Profile and the session volume profile are rows in the Indicators list (Volume). The three views open from the chart's
   Analysis menu (beside Seasonals) and from GO (RRG, SEAG, HRA, TPO, SVP). The maths is pure and exported for tests.
   1.1.0 (2026-12-28, Khalid: "Keep adding popular charting features and charting tools from other high end platforms such as
   bloomberg"): a fourth view, Strategy ranking (Bloomberg BTST): 16 popular long-or-cash rules on this symbol's daily bars,
   ranked by yearly gain per unit of worst fall, the S&P 500's own buy and hold on top for reference, with a check of
   whether each rule beat buying and holding in both halves of the period. Maths in jh-chart-btst.js (window.JHBtst). GO RANK.
   1.2.0 (same day, next batch): a fifth view, Scoring model (Bloomberg STDY / TSIG / BT): tick the studies, pick the score level,
   and the model is tested on this symbol's history with the both-halves check and a luck test; the panel counts the models tried
   on a symbol today, because the more are tried, the more look good by chance. The ranking gains the two breadth rules. GO STDY. */
(function () {
  "use strict";
  var VERSION = "1.2.0";

  /* ------------------------------------------------------------------ maths (pure) */
  function num(x) { return typeof x === "number" && isFinite(x); }
  function dayOf(t) { return Math.floor(t / 86400); }
  /* Monday-to-Sunday weeks: 1970-01-01 was a Thursday, so (day + 3) / 7 turns over on Mondays. */
  function weekKey(t) { return Math.floor((dayOf(t) + 3) / 7); }
  function toWeekly(bars) {
    var out = [], last = null, i;
    for (i = 0; i < (bars || []).length; i++) {
      var b = bars[i]; if (!b || !num(b.close) || !num(b.time)) continue;
      var k = weekKey(b.time);
      if (last && last.k === k) { last.time = b.time; last.close = b.close; }
      else { last = { k: k, time: b.time, close: b.close }; out.push(last); }
    }
    return out;
  }
  function rollMeanSd(a, n, i) {
    var s = 0, j, c = 0;
    for (j = i - n + 1; j <= i; j++) { if (j < 0 || !num(a[j])) return null; s += a[j]; c++; }
    var m = s / c, v = 0;
    for (j = i - n + 1; j <= i; j++) v += (a[j] - m) * (a[j] - m);
    var sd = Math.sqrt(v / (c - 1));
    return { m: m, sd: sd };
  }
  /* p and b: weekly closes on the same weeks. Returns arrays the same length with null before enough weeks. */
  function rrgCalc(p, b, n) {
    n = n || 14;
    var L = Math.min(p.length, b.length), rs = [], rsr = [], roc = [], rsm = [], i;
    for (i = 0; i < L; i++) rs.push(num(p[i]) && num(b[i]) && b[i] ? 100 * p[i] / b[i] : null);
    for (i = 0; i < L; i++) {
      var w = rollMeanSd(rs, n, i);
      rsr.push(w && w.sd > 0 ? 100 + (rs[i] - w.m) / w.sd : null);
    }
    for (i = 0; i < L; i++) roc.push(i > 0 && num(rsr[i]) && num(rsr[i - 1]) ? 100 * (rsr[i] / rsr[i - 1] - 1) : null);
    for (i = 0; i < L; i++) {
      var w2 = rollMeanSd(roc, n, i);
      rsm.push(w2 && w2.sd > 0 ? 100 + (roc[i] - w2.m) / w2.sd : null);
    }
    return { rs: rs, ratio: rsr, mom: rsm };
  }
  function quadrant(r, m) {
    if (!num(r) || !num(m)) return "";
    return r >= 100 ? (m >= 100 ? "Leading" : "Weakening") : (m >= 100 ? "Improving" : "Lagging");
  }
  /* Join a symbol's weekly closes to the benchmark's by week and work out the RRG with tails. */
  function rrgFor(symBars, benchBars, n, tail) {
    var a = toWeekly(symBars), bb = toWeekly(benchBars), map = {}, i, P = [], B = [], T = [];
    for (i = 0; i < bb.length; i++) map[bb[i].k] = bb[i];
    for (i = 0; i < a.length; i++) { var m = map[a[i].k]; if (m) { P.push(a[i].close); B.push(m.close); T.push(a[i].time); } }
    var c = rrgCalc(P, B, n), pts = [];
    for (i = 0; i < T.length; i++) if (num(c.ratio[i]) && num(c.mom[i])) pts.push({ time: T[i], r: c.ratio[i], m: c.mom[i] });
    if (!pts.length) return null;
    var last = pts[pts.length - 1], q = quadrant(last.r, last.m), weeks = 0;
    for (i = pts.length - 1; i >= 0 && quadrant(pts[i].r, pts[i].m) === q; i--) weeks++;
    return { tail: pts.slice(-Math.max(1, tail || 8)), last: last, quadrant: q, weeksIn: weeks, n: pts.length };
  }

  function ymd(t) { var d = new Date(t * 1000); return { y: d.getUTCFullYear(), m: d.getUTCMonth(), d: d.getUTCDate() }; }
  function doyOf(t) {
    var d = new Date(t * 1000), y = d.getUTCFullYear();
    return Math.floor((Date.UTC(y, d.getUTCMonth(), d.getUTCDate()) - Date.UTC(y, 0, 1)) / 86400000) + 1;
  }
  /* Every year's % change from the last close of the year before, by day of the year (1-366). */
  function seasonal(bars, nYears) {
    var years = {}, order = [], i, prevClose = null, prevYear = null;
    for (i = 0; i < (bars || []).length; i++) {
      var b = bars[i]; if (!b || !num(b.close) || !num(b.time)) continue;
      var y = ymd(b.time).y;
      if (y !== prevYear) {
        years[y] = { year: y, base: prevClose, partialStart: prevClose == null, pts: [] };
        order.push(y);
        if (prevClose == null) years[y].base = b.close;
        prevYear = y;
      }
      years[y].pts.push({ doy: doyOf(b.time), time: b.time, v: b.close / years[y].base - 1 });
      prevClose = b.close;
    }
    order.forEach(function (y) { var Y = years[y], p = Y.pts; Y.ret = p.length ? p[p.length - 1].v : null; Y.lastDoy = p.length ? p[p.length - 1].doy : 0; });
    var cur = order.length ? years[order[order.length - 1]] : null;
    var lastBar = bars && bars.length ? bars[bars.length - 1] : null;
    var curComplete = cur && lastBar && ymd(lastBar.time).m === 11 && ymd(lastBar.time).d >= 31;
    var full = order.filter(function (y) { return years[y] !== cur || curComplete; }).filter(function (y) { return !years[y].partialStart; });
    var use = full.slice(-(nYears || 10));
    function carry(Y, d) {
      var v = 0, k; for (k = 0; k < Y.pts.length; k++) { if (Y.pts[k].doy <= d) v = Y.pts[k].v; else break; }
      return v;
    }
    var avg = [], upShare = [], d;
    for (d = 1; d <= 366; d++) {
      var s = 0, up = 0;
      use.forEach(function (y) { var v = carry(years[y], d); s += v; if (v > 0) up++; });
      avg.push({ doy: d, v: use.length ? s / use.length : null });
      upShare.push(use.length ? up / use.length : null);
    }
    var rets = use.map(function (y) { return years[y].ret; });
    var curDoy = cur ? cur.lastDoy : 0;
    return {
      years: years, order: order, used: use, avg: avg, upShare: upShare, current: cur && cur !== years[use[use.length - 1]] ? cur : (curComplete ? null : cur),
      stats: {
        n: use.length,
        avgYear: rets.length ? rets.reduce(function (a, x) { return a + x; }, 0) / rets.length : null,
        upYears: rets.length ? rets.filter(function (x) { return x > 0; }).length / rets.length : null,
        best: use.length ? use.reduce(function (a, y) { return years[y].ret > years[a].ret ? y : a; }, use[0]) : null,
        worst: use.length ? use.reduce(function (a, y) { return years[y].ret < years[a].ret ? y : a; }, use[0]) : null,
        curYtd: cur && !curComplete ? cur.ret : null,
        avgToDate: curDoy && use.length ? avg[curDoy - 1].v : null,
        restOfYear: curDoy && use.length && rets.length ? (1 + rets.reduce(function (a, x) { return a + x; }, 0) / rets.length) / (1 + avg[curDoy - 1].v) - 1 : null,
        curDoy: curDoy
      }
    };
  }

  /* Returns from closes joined on dates; weekly uses Monday-to-Sunday weeks. */
  function joinedReturns(symBars, benchBars, freq, years, nowT) {
    var A = freq === "w" ? toWeekly(symBars) : (symBars || []).filter(function (b) { return b && num(b.close); }).map(function (b) { return { k: dayOf(b.time), time: b.time, close: b.close }; });
    var Bm = freq === "w" ? toWeekly(benchBars) : (benchBars || []).filter(function (b) { return b && num(b.close); }).map(function (b) { return { k: dayOf(b.time), time: b.time, close: b.close }; });
    var map = {}, i, rows = [];
    for (i = 0; i < Bm.length; i++) map[Bm[i].k] = Bm[i];
    var J = [];
    for (i = 0; i < A.length; i++) { var m = map[A[i].k]; if (m) J.push({ time: A[i].time, a: A[i].close, b: m.close }); }
    var end = nowT || (J.length ? J[J.length - 1].time : 0), start = end - (years || 2) * 365.25 * 86400;
    for (i = 1; i < J.length; i++) {
      if (J[i].time <= start) continue;
      if (!(J[i - 1].a > 0 && J[i - 1].b > 0)) continue;
      rows.push({ time: J[i].time, y: J[i].a / J[i - 1].a - 1, x: J[i].b / J[i - 1].b - 1 });
    }
    return rows;
  }
  function regression(rows, perYear) {
    var n = rows.length, i;
    if (n < 10) return null;
    var mx = 0, my = 0;
    for (i = 0; i < n; i++) { mx += rows[i].x; my += rows[i].y; }
    mx /= n; my /= n;
    var sxx = 0, syy = 0, sxy = 0;
    for (i = 0; i < n; i++) { var dx = rows[i].x - mx, dy = rows[i].y - my; sxx += dx * dx; syy += dy * dy; sxy += dx * dy; }
    if (!(sxx > 0) || !(syy > 0)) return null;
    var beta = sxy / sxx, a = my - beta * mx, r = sxy / Math.sqrt(sxx * syy), sse = 0;
    for (i = 0; i < n; i++) { var e = rows[i].y - a - beta * rows[i].x; sse += e * e; }
    var se = Math.sqrt(sse / (n - 2) / sxx);
    return {
      n: n, beta: beta, adjBeta: 0.67 * beta + 0.33, alpha: a, alphaYear: a * perYear, r: r, r2: r * r, seBeta: se,
      t: se > 0 ? beta / se : null, volY: Math.sqrt(syy / (n - 1) * perYear), volX: Math.sqrt(sxx / (n - 1) * perYear),
      from: rows[0].time, to: rows[n - 1].time
    };
  }

  /* Sessions: intraday bars group by New York trading day, daily bars by month, weekly and longer by year. */
  function spacing(bars) {
    var d = [], i;
    for (i = 1; i < bars.length && d.length < 60; i++) d.push(bars[i].time - bars[i - 1].time);
    d.sort(function (a, b) { return a - b; });
    return d.length ? d[Math.floor(d.length / 2)] : 86400;
  }
  var nyFmt = null;
  function nyDay(t) {
    try {
      if (!nyFmt) nyFmt = new Intl.DateTimeFormat("en-CA", { timeZone: "America/New_York", year: "numeric", month: "2-digit", day: "2-digit" });
      return nyFmt.format(new Date(t * 1000));
    } catch (e) { var p = ymd(t - 5 * 3600); return p.y + "-" + (p.m + 1) + "-" + p.d; }
  }
  function sessionKind(bars) {
    var s = spacing(bars);
    return s < 20 * 3600 ? "day" : s <= 4 * 86400 ? "month" : "year";
  }
  function sessions(bars, kind) {
    kind = kind || sessionKind(bars);
    var out = [], cur = null, i;
    for (i = 0; i < bars.length; i++) {
      var b = bars[i]; if (!b || !num(b.high) || !num(b.low)) continue;
      var p = ymd(b.time), k = kind === "day" ? nyDay(b.time) : kind === "month" ? p.y + "-" + (p.m + 1) : String(p.y);
      if (!cur || cur.key !== k) { cur = { key: k, bars: [] }; out.push(cur); }
      cur.bars.push(b);
    }
    return out;
  }
  function niceTick(range, rows) {
    if (!(range > 0)) return 1;
    var raw = range / (rows || 40), p = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), f = raw / p;
    var nice = f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10;
    return nice * p;
  }
  /* CBOT value area: start at the point of control and keep adding the larger of the next two rows above or the next two
     rows below until 70% of the session's count is inside. A tie goes up. */
  function valueArea(counts, poc, share) {
    var total = 0, i;
    for (i = 0; i < counts.length; i++) total += counts[i];
    var target = (share || 0.7) * total, acc = counts[poc], lo = poc, hi = poc, top = counts.length - 1;
    while (acc < target && (lo > 0 || hi < top)) {
      var up = 0, dn = 0, nu = 0, nd = 0;
      for (i = 1; i <= 2 && hi + i <= top; i++) { up += counts[hi + i]; nu++; }
      for (i = 1; i <= 2 && lo - i >= 0; i++) { dn += counts[lo - i]; nd++; }
      if (nu && (!nd || up >= dn)) { hi += nu; acc += up; } else { lo -= nd; acc += dn; }
    }
    return { lo: lo, hi: hi, total: total, inside: acc };
  }
  function pocOf(counts) {
    var best = -1, idx = 0, mid = (counts.length - 1) / 2, i;
    for (i = 0; i < counts.length; i++) {
      if (counts[i] > best || (counts[i] === best && Math.abs(i - mid) < Math.abs(idx - mid))) { best = counts[i]; idx = i; }
    }
    return idx;
  }
  function rowsOf(bars, tick) {
    var lo = Infinity, hi = -Infinity, i;
    for (i = 0; i < bars.length; i++) { if (bars[i].low < lo) lo = bars[i].low; if (bars[i].high > hi) hi = bars[i].high; }
    var base = Math.floor(lo / tick + 1e-9), topI = Math.floor(hi / tick + 1e-9);
    if (hi / tick - topI < 1e-9 && topI > base) topI--; /* a high exactly on a row edge belongs to the row below */
    return { base: base, n: Math.max(1, topI - base + 1) };
  }
  function rowIdx(price, base, n, tick) {
    var k = Math.floor(price / tick + 1e-9) - base;
    if (k >= n) k = n - 1; if (k < 0) k = 0;
    return k;
  }
  function tpoProfile(bars, tick, opts) {
    opts = opts || {};
    if (!bars || !bars.length || !(tick > 0)) return null;
    var R = rowsOf(bars, tick), counts = [], letters = [], i, k;
    for (k = 0; k < R.n; k++) { counts.push(0); letters.push([]); }
    for (i = 0; i < bars.length; i++) {
      var a = rowIdx(bars[i].low, R.base, R.n, tick), c = rowIdx(bars[i].high, R.base, R.n, tick);
      for (k = a; k <= c; k++) { counts[k]++; letters[k].push(i); }
    }
    var poc = pocOf(counts), va = valueArea(counts, poc, 0.7), out = {
      kind: "tpo", tick: tick, base: R.base, counts: counts, letters: letters, poc: poc, vaLo: va.lo, vaHi: va.hi, total: va.total,
      pocPrice: (R.base + poc + 0.5) * tick, val: (R.base + va.lo) * tick, vah: (R.base + va.hi + 1) * tick, periods: bars.length,
      singles: counts.filter(function (x) { return x === 1; }).length
    };
    if (opts.ib && bars.length >= 2) {
      out.ibHi = Math.max(bars[0].high, bars[1].high); out.ibLo = Math.min(bars[0].low, bars[1].low);
    }
    return out;
  }
  function volumeProfile(bars, tick) {
    if (!bars || !bars.length || !(tick > 0)) return null;
    var R = rowsOf(bars, tick), vol = [], i, k, any = false;
    for (k = 0; k < R.n; k++) vol.push(0);
    for (i = 0; i < bars.length; i++) {
      var v = bars[i].volume || 0; if (!(v > 0)) continue; any = true;
      var a = rowIdx(bars[i].low, R.base, R.n, tick), c = rowIdx(bars[i].high, R.base, R.n, tick), share = v / (c - a + 1);
      for (k = a; k <= c; k++) vol[k] += share;
    }
    if (!any) return null;
    var poc = pocOf(vol), va = valueArea(vol, poc, 0.7);
    return { kind: "svp", tick: tick, base: R.base, counts: vol, poc: poc, vaLo: va.lo, vaHi: va.hi, total: va.total,
      pocPrice: (R.base + poc + 0.5) * tick, val: (R.base + va.lo) * tick, vah: (R.base + va.hi + 1) * tick };
  }

  var MATH = { VERSION: VERSION, toWeekly: toWeekly, weekKey: weekKey, rrgCalc: rrgCalc, rrgFor: rrgFor, quadrant: quadrant,
    seasonal: seasonal, doyOf: doyOf, joinedReturns: joinedReturns, regression: regression, sessions: sessions, sessionKind: sessionKind,
    niceTick: niceTick, valueArea: valueArea, pocOf: pocOf, tpoProfile: tpoProfile, volumeProfile: volumeProfile };
  if (typeof module !== "undefined" && module.exports) module.exports = MATH;
  if (typeof window === "undefined" || typeof document === "undefined") return;
  window.JHProViewsMath = MATH;

  /* ------------------------------------------------------------------ tested record (rotation graph) */
  /* Nine S&P sector funds against SPY, weekly RS-Ratio / RS-Momentum (14 weeks), monthly rebalance, equal weight, against holding
     all nine. Rules set 1999-2010, judged 2011-2026 (dividend-adjusted closes, ops 10940 dump). */
  var RRG_RECORD = {
    verdict: "none",
    text: "Tested 1999-2026 on the nine S&P sector funds, rebalanced monthly: buying the Leading quadrant lost to holding all nine " +
      "(-1.0% vs 5.0% a year 1999-2010, 9.0% vs 12.4% from 2011). Lagging sectors beat them in both periods (10.7% vs 5.0%, then " +
      "13.3% vs 12.4%), but weakly after 2011 (t 0.6). Read the graph as a map of where strength is moving, not as a buy signal."
  };

  /* ------------------------------------------------------------------ shared UI bits */
  var C = { bg: "#0b0b0b", panel: "#111", line: "#2a2a2a", grid: "#1e1e1e", text: "#d1d4dc", dim: "#8a8f98", amber: "#f0b429",
    green: "#22c55e", red: "#ef4444", blue: "#3b82f6", yellow: "#eab308", cyan: "#22d3ee" };
  var QCOL = { Leading: C.green, Weakening: C.yellow, Lagging: C.red, Improving: C.blue };
  var PALETTE = ["#22d3ee", "#f472b6", "#a3e635", "#fb923c", "#c084fc", "#facc15", "#60a5fa", "#f87171", "#34d399", "#e879f9", "#fbbf24", "#93c5fd", "#fda4af", "#5eead4"];
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pct(x, d) { return num(x) ? (x >= 0 ? "+" : "") + (x * 100).toFixed(d == null ? 1 : d) + "%" : "-"; }
  function f2(x, d) { return num(x) ? x.toFixed(d == null ? 2 : d) : "-"; }
  function dstr(t) { var d = new Date(t * 1000); return d.toISOString().slice(0, 10); }
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function bare(s) { s = String(s || ""); var i = s.lastIndexOf(":"); return (i >= 0 ? s.slice(i + 1) : s).toUpperCase(); }
  function activeSym() { return String(window.jhActive || window.active || "SPY"); }
  function compareList() {
    var c = window.compare, out = [];
    (Array.isArray(c) ? c : []).forEach(function (x) { var s = typeof x === "string" ? x : x && (x.sym || x.s || x.symbol); if (s) out.push(String(s)); });
    return out;
  }
  var cache = {};
  function loadBars(sym) {
    var key = String(sym).toUpperCase();
    var hit = cache[key];
    if (hit && Date.now() - hit.at < 10 * 60 * 1000) return hit.p;
    var p = Promise.resolve().then(function () {
      if (typeof window.jhKlines !== "function") throw new Error("chart data is not ready yet");
      return window.jhKlines(sym, "1d");
    }).then(function (d) {
      if (!d || !d.length) throw new Error("no daily bars for " + bare(sym));
      return d;
    });
    cache[key] = { at: Date.now(), p: p };
    p.catch(function () { delete cache[key]; });
    return p;
  }
  function loadMany(syms) {
    var out = {}, i = 0;
    function next() {
      if (i >= syms.length) return Promise.resolve();
      var s = syms[i++];
      return loadBars(s).then(function (d) { out[s] = d; }, function (e) { out[s] = { err: e && e.message || "failed" }; }).then(next);
    }
    return Promise.all([next(), next(), next(), next()]).then(function () { return out; });
  }
  function isPhone() { return (window.innerWidth || 1000) < 700; }

  /* ------------------------------------------------------------------ panel */
  var VIEWS = [["rrg", "Rotation (RRG)"], ["seag", "Seasonal years (SEAG)"], ["hra", "Regression (HRA)"], ["rank", "Strategy ranking (BTST)"], ["model", "Scoring model (STDY)"]];
  var state = { view: "rrg", rrg: { uni: "chart", bench: "SPY", tail: 8 }, seag: { years: 10, showYears: 1 }, hra: { bench: "", freq: "w", years: 2 }, rank: { years: 0, sort: "mar" }, model: { years: 0, level: 34, picks: "t200,mom,bwash" } };
  try { var sv = JSON.parse(localStorage.getItem("jh-proviews-v1") || "null"); if (sv && typeof sv === "object") { ["rrg", "seag", "hra", "rank", "model"].forEach(function (k) { if (sv[k]) Object.assign(state[k], sv[k]); }); } } catch (e) {}
  function saveState() { try { localStorage.setItem("jh-proviews-v1", JSON.stringify({ rrg: state.rrg, seag: state.seag, hra: state.hra, rank: state.rank, model: state.model })); } catch (e) {} }
  var UNIVERSES = {
    chart: { n: "Chart symbol + compares", syms: null },
    sectors: { n: "S&P 500 sectors", syms: ["XLK", "XLF", "XLV", "XLY", "XLC", "XLI", "XLP", "XLE", "XLU", "XLB", "XLRE"] },
    assets: { n: "Asset classes", syms: ["QQQ", "IWM", "EFA", "EEM", "TLT", "HYG", "LQD", "GLD", "SLV", "USO", "DBC", "VNQ", "UUP"] },
    world: { n: "World markets", syms: ["EWJ", "EWG", "EWU", "EWQ", "EWC", "EWA", "EWZ", "EWW", "FXI", "INDA", "EWT", "EWY", "EWL"] },
    factors: { n: "Style factors", syms: ["MTUM", "QUAL", "USMV", "VLUE", "SIZE", "SPHB", "SPLV", "RSP", "IWF", "IWD"] }
  };
  var panel = null, seq = 0;
  function css() {
    if (document.getElementById("jh-pv-css")) return;
    var st = document.createElement("style");
    st.id = "jh-pv-css";
    st.textContent =
      "#jh-pv{position:fixed;z-index:9000;left:50%;top:56px;transform:translateX(-50%);width:min(880px,calc(100vw - 16px));max-height:calc(100vh - 72px);" +
      "background:" + C.bg + ";border:1px solid #333;border-radius:8px;box-shadow:0 12px 40px rgba(0,0,0,.6);color:" + C.text + ";font:12px/1.35 'IBM Plex Sans',system-ui,sans-serif;display:flex;flex-direction:column}" +
      "#jh-pv .pvh{display:flex;align-items:center;gap:6px;padding:8px 10px;border-bottom:1px solid " + C.line + ";flex-wrap:wrap}" +
      "#jh-pv .pvh b{font-size:13px;margin-right:6px}" +
      "#jh-pv .pvt{background:#161616;border:1px solid #2c2c2c;color:" + C.text + ";border-radius:4px;padding:3px 8px;cursor:pointer;font:12px system-ui}" +
      "#jh-pv .pvt.on{background:#1f2a1f;border-color:" + C.green + ";color:#fff}" +
      "#jh-pv .pvx{margin-left:auto;background:none;border:0;color:" + C.text + ";font-size:20px;line-height:1;cursor:pointer;padding:0 6px}" +
      "#jh-pv .pvc{display:flex;gap:8px;align-items:center;padding:6px 10px;flex-wrap:wrap;color:" + C.dim + "}" +
      "#jh-pv .pvc select,#jh-pv .pvc input{background:#161616;border:1px solid #2c2c2c;color:" + C.text + ";border-radius:4px;padding:2px 5px;font:12px system-ui}" +
      "#jh-pv .pvc input{width:84px;text-transform:uppercase}" +
      "#jh-pv .pvb{overflow:auto;padding:0 10px 10px}" +
      "#jh-pv canvas{display:block;width:100%;background:" + C.bg + ";border:1px solid " + C.grid + ";border-radius:4px}" +
      "#jh-pv .pvtiles{display:grid;grid-template-columns:repeat(auto-fill,minmax(120px,1fr));gap:6px;margin:8px 0}" +
      "#jh-pv .pvtile{background:" + C.panel + ";border:1px solid " + C.line + ";border-radius:5px;padding:6px 8px}" +
      "#jh-pv .pvtile i{display:block;font-style:normal;color:" + C.dim + ";font-size:11px}" +
      "#jh-pv .pvtile b{font-size:15px}" +
      "#jh-pv table{width:100%;border-collapse:collapse;margin-top:8px;font:12px 'IBM Plex Mono',monospace}" +
      "#jh-pv th{color:" + C.dim + ";font-weight:500;text-align:left;border-bottom:1px solid " + C.line + ";padding:3px 4px}" +
      "#jh-pv td{border-bottom:1px solid " + C.grid + ";padding:3px 4px}" +
      "#jh-pv tr.bench td{color:" + C.amber + "}" +
      "#jh-pv tr.ref td{color:#9ca3af}#jh-pv th[data-rs]{cursor:pointer}#jh-pv th[data-rs].on{color:#fff}#jh-pv td.why{color:" + C.dim + ";font:11px system-ui;white-space:normal;max-width:260px}" +
      "#jh-pv .pvrk{overflow-x:auto}#jh-pv .pvrk td,#jh-pv .pvrk th{white-space:nowrap}" +
      "#jh-pv .pvnote{color:" + C.dim + ";font-size:11px;margin-top:8px}" +
      "#jh-pv .pvtip{position:fixed;z-index:9001;pointer-events:none;background:#151515;border:1px solid #333;border-radius:4px;padding:4px 6px;font:11px 'IBM Plex Mono',monospace;color:" + C.text + ";display:none;white-space:pre}" +
      "#jh-pv .dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:5px;vertical-align:middle}" +
      "@media (max-width:700px){#jh-pv{top:44px;max-height:calc(100vh - 52px)}#jh-pv .pvt{padding:3px 6px;font-size:11px}}";
    document.head.appendChild(st);
  }
  function close() {
    if (!panel) return;
    panel.remove(); panel = null;
    document.removeEventListener("keydown", onKey, true);
  }
  function onKey(e) { if (e.key === "Escape" && panel) { e.stopPropagation(); close(); } }
  function open(view) {
    css();
    if (view) state.view = view;
    if (!panel) {
      panel = document.createElement("div");
      panel.id = "jh-pv";
      panel.setAttribute("data-jh-pv", "1");
      document.body.appendChild(panel);
      document.addEventListener("keydown", onKey, true);
    }
    render();
    return true;
  }
  function header() {
    return "<div class=pvh><b>" + esc(bare(activeSym())) + "</b>" + VIEWS.map(function (v) {
      return "<button type=button class='pvt" + (state.view === v[0] ? " on" : "") + "' data-pvv=" + v[0] + ">" + esc(v[1]) + "</button>";
    }).join("") + "<button type=button class=pvx title=Close aria-label=Close>&times;</button></div>";
  }
  function bindControls() {
    if (!panel) return;
    if (state.view === "model") bindModel();
    panel.querySelectorAll("[data-pvk]").forEach(function (inp) {
      inp.onchange = function () {
        var k = inp.getAttribute("data-pvk").split("."), v = inp.type === "checkbox" ? (inp.checked ? 1 : 0) : inp.value;
        if (/^(tail|years|level)$/.test(k[1])) v = +v;
        if (k[1] === "bench") v = String(v || "").trim().toUpperCase();
        state[k[0]][k[1]] = v; saveState(); render();
      };
    });
  }
  function render() {
    if (!panel) return;
    var my = ++seq;
    panel.setAttribute("data-view", state.view);
    panel.setAttribute("data-ready", "0");
    var ctl = state.view === "rrg" ? rrgControls() : state.view === "seag" ? seagControls() : state.view === "rank" ? rankControls() : state.view === "model" ? modelControls() : hraControls();
    panel.innerHTML = header() + "<div class=pvc>" + ctl + "</div><div class=pvb><div class=pvmsg style='padding:10px;color:" + C.dim + "'>Loading daily bars…</div></div><div class=pvtip></div>";
    panel.querySelector(".pvx").onclick = close;
    panel.querySelectorAll("[data-pvv]").forEach(function (b) { b.onclick = function () { state.view = b.getAttribute("data-pvv"); render(); }; });
    bindControls();
    var body = panel.querySelector(".pvb");
    var job = state.view === "rrg" ? runRrg(body, my) : state.view === "seag" ? runSeag(body, my) : state.view === "rank" ? runRank(body, my) : state.view === "model" ? runModel(body, my) : runHra(body, my);
    Promise.resolve(job).then(function () { if (panel && my === seq) panel.setAttribute("data-ready", "1"); }, function (e) {
      if (!panel || my !== seq) return;
      body.innerHTML = "<div style='padding:10px;color:" + C.red + "'>" + esc(e && e.message || "Could not draw this view") + "</div>";
      panel.setAttribute("data-ready", "err");
    });
  }
  function canvasIn(body, h) {
    var cv = document.createElement("canvas");
    body.appendChild(cv);
    var w = Math.max(280, body.clientWidth || 600), dpr = window.devicePixelRatio || 1;
    cv.style.height = h + "px";
    cv.width = Math.round(w * dpr); cv.height = Math.round(h * dpr);
    var g = cv.getContext("2d"); g.setTransform(dpr, 0, 0, dpr, 0, 0);
    return { cv: cv, g: g, w: w, h: h };
  }
  function tip(e, text) {
    var t = panel && panel.querySelector(".pvtip"); if (!t) return;
    if (!text) { t.style.display = "none"; return; }
    t.textContent = text; t.style.display = "block";
    var x = Math.min(e.clientX + 12, window.innerWidth - t.offsetWidth - 6), y = Math.max(6, e.clientY - t.offsetHeight - 8);
    t.style.left = x + "px"; t.style.top = y + "px";
  }

  /* ------------------------------------------------------------------ RRG view */
  function rrgControls() {
    var s = state.rrg;
    return "Universe <select data-pvk=rrg.uni>" + Object.keys(UNIVERSES).map(function (k) { return "<option value=" + k + (s.uni === k ? " selected" : "") + ">" + esc(UNIVERSES[k].n) + "</option>"; }).join("") + "</select>" +
      "Benchmark <input data-pvk=rrg.bench value='" + esc(s.bench || "SPY") + "'>" +
      "Tail <select data-pvk=rrg.tail>" + [4, 8, 12, 20].map(function (n) { return "<option" + (s.tail === n ? " selected" : "") + ">" + n + "</option>"; }).join("") + "</select> weeks";
  }
  function rrgSyms() {
    var u = UNIVERSES[state.rrg.uni] || UNIVERSES.chart, bench = bare(state.rrg.bench || "SPY");
    var list = u.syms ? u.syms.slice() : [activeSym()].concat(compareList());
    if (!u.syms && list.length < 2) list = list.concat(UNIVERSES.sectors.syms);
    var seen = {}, out = [];
    list.forEach(function (s) { var b = bare(s); if (b && b !== bench && !seen[b]) { seen[b] = 1; out.push(s); } });
    return out.slice(0, 16);
  }
  function runRrg(body, my) {
    var bench = state.rrg.bench || "SPY", syms = rrgSyms();
    return loadMany([bench].concat(syms)).then(function (all) {
      if (my !== seq || !panel) return;
      var B = all[bench];
      if (!B || B.err) throw new Error("Benchmark " + bare(bench) + ": " + (B && B.err || "no bars"));
      var rows = [], fails = [];
      syms.forEach(function (s, i) {
        var d = all[s];
        if (!d || d.err) { fails.push(bare(s)); return; }
        var r = rrgFor(d, B, 14, state.rrg.tail);
        if (!r) { fails.push(bare(s)); return; }
        r.sym = bare(s); r.col = PALETTE[i % PALETTE.length]; rows.push(r);
      });
      if (!rows.length) throw new Error("Not enough weekly history to draw a rotation graph for these symbols.");
      body.innerHTML = "";
      drawRrg(body, rows, bare(bench));
      rows.sort(function (a, b) { return b.last.r - a.last.r; });
      var asOf = rows.reduce(function (m, r) { return Math.max(m, r.last.time); }, 0);
      var html = "<table data-pv-table=rrg><tr><th>Symbol</th><th>Quadrant</th><th>RS-Ratio</th><th>RS-Momentum</th><th>Weeks in quadrant</th></tr>" +
        "<tr class=bench><td>" + esc(bare(bench)) + " (benchmark)</td><td>-</td><td>100.00</td><td>100.00</td><td>-</td></tr>" +
        rows.map(function (r) {
          return "<tr data-sym='" + esc(r.sym) + "'><td><span class=dot style=background:" + r.col + "></span>" + esc(r.sym) + "</td><td style=color:" + QCOL[r.quadrant] + ">" + r.quadrant +
            "</td><td>" + f2(r.last.r) + "</td><td>" + f2(r.last.m) + "</td><td>" + r.weeksIn + "</td></tr>";
        }).join("") + "</table>" +
        "<div class=pvnote>Weekly closes to " + dstr(asOf) + ". RS-Ratio above 100 means stronger than " + esc(bare(bench)) + "; RS-Momentum above 100 means that strength is rising. " +
        "Names usually turn clockwise: Improving, Leading, Weakening, Lagging. JdK-style open replica (14-week windows); the exact JdK formula is not published." +
        (fails.length ? " No weekly history for " + esc(fails.join(", ")) + "." : "") + "</div>" +
        "<div class=pvnote data-pv-record=rrg>" + esc(RRG_RECORD.text) + "</div>";
      body.insertAdjacentHTML("beforeend", html);
    });
  }
  function drawRrg(body, rows, benchName) {
    var H = isPhone() ? 340 : 440, P = canvasIn(body, H), g = P.g, w = P.w, h = P.h, pad = { l: 44, r: 12, t: 12, b: 30 };
    var span = 2, all = [];
    rows.forEach(function (r) { r.tail.forEach(function (p) { all.push(p); span = Math.max(span, Math.abs(p.r - 100) * 1.12, Math.abs(p.m - 100) * 1.12); }); });
    span = Math.min(span, 12);
    function X(v) { return pad.l + (v - (100 - span)) / (2 * span) * (w - pad.l - pad.r); }
    function Y(v) { return pad.t + (1 - (v - (100 - span)) / (2 * span)) * (h - pad.t - pad.b); }
    var cx = X(100), cy = Y(100);
    [["Improving", pad.l, pad.t, cx, cy], ["Leading", cx, pad.t, w - pad.r, cy], ["Lagging", pad.l, cy, cx, h - pad.b], ["Weakening", cx, cy, w - pad.r, h - pad.b]].forEach(function (q) {
      g.fillStyle = QCOL[q[0]]; g.globalAlpha = 0.07; g.fillRect(q[1], q[2], q[3] - q[1], q[4] - q[2]); g.globalAlpha = 1;
      g.fillStyle = QCOL[q[0]]; g.font = "600 11px system-ui";
      var tx = q[0] === "Leading" || q[0] === "Weakening" ? q[3] - 6 - g.measureText(q[0]).width : q[1] + 6, ty = q[0] === "Improving" || q[0] === "Leading" ? q[2] + 14 : q[4] - 6;
      g.fillText(q[0], tx, ty);
    });
    g.strokeStyle = "#444"; g.lineWidth = 1;
    g.beginPath(); g.moveTo(cx, pad.t); g.lineTo(cx, h - pad.b); g.moveTo(pad.l, cy); g.lineTo(w - pad.r, cy); g.stroke();
    g.fillStyle = C.dim; g.font = "10px 'IBM Plex Mono',monospace";
    var step = span > 6 ? 2 : span > 3 ? 1 : 0.5, v;
    if (w < 520) step *= 2;
    for (v = Math.ceil((100 - span) / step) * step; v <= 100 + span + 1e-9; v += step) {
      g.fillText(v.toFixed(step < 1 ? 1 : 0), X(v) - 12, h - pad.b + 14);
      g.fillText(v.toFixed(step < 1 ? 1 : 0), 4, Y(v) + 3);
    }
    g.fillText("RS-Ratio vs " + benchName + " →", w - pad.r - g.measureText("RS-Ratio vs " + benchName + " →").width, h - 2);
    g.fillText("↑ RS-Momentum", cx + 4, pad.t + 28);
    var hits = [];
    rows.forEach(function (r) {
      g.strokeStyle = r.col; g.fillStyle = r.col;
      r.tail.forEach(function (p, i) {
        if (!i) return;
        var q = r.tail[i - 1], f = i / (r.tail.length - 1);
        g.globalAlpha = 0.2 + 0.8 * f; g.lineWidth = 0.8 + 1.4 * f;
        g.beginPath(); g.moveTo(X(q.r), Y(q.m)); g.lineTo(X(p.r), Y(p.m)); g.stroke();
      });
      g.globalAlpha = 1;
      r.tail.forEach(function (p, i) {
        var x = X(p.r), y = Y(p.m), last = i === r.tail.length - 1;
        g.globalAlpha = last ? 1 : 0.35 + 0.65 * i / r.tail.length;
        g.beginPath(); g.arc(x, y, last ? 5 : 2.2, 0, Math.PI * 2); g.fill(); g.globalAlpha = 1;
        hits.push({ x: x, y: y, r: r, p: p });
      });
      var L = r.tail[r.tail.length - 1];
      g.font = "600 11px system-ui"; g.fillText(r.sym, X(L.r) + 7, Y(L.m) - 6);
    });
    P.cv.onmousemove = function (e) {
      var rc = P.cv.getBoundingClientRect(), mx = e.clientX - rc.left, my = e.clientY - rc.top, best = null, bd = 144;
      hits.forEach(function (hh) { var dd = (hh.x - mx) * (hh.x - mx) + (hh.y - my) * (hh.y - my); if (dd < bd) { bd = dd; best = hh; } });
      tip(e, best ? best.r.sym + "  week to " + dstr(best.p.time) + "\nRS-Ratio " + f2(best.p.r) + "  RS-Mom " + f2(best.p.m) + "\n" + quadrant(best.p.r, best.p.m) : "");
    };
    P.cv.onmouseleave = function (e) { tip(e, ""); };
    P.cv.setAttribute("data-pv-points", String(hits.length));
  }

  /* ------------------------------------------------------------------ Seasonal years view */
  function seagControls() {
    var s = state.seag;
    return "Average of the last <select data-pvk=seag.years>" + [5, 10, 15, 20, 30].map(function (n) { return "<option" + (s.years === n ? " selected" : "") + ">" + n + "</option>"; }).join("") + "</select> years" +
      "<label><input type=checkbox data-pvk=seag.showYears" + (s.showYears ? " checked" : "") + "> every year's line</label>";
  }
  function runSeag(body, my) {
    var sym = activeSym();
    return loadBars(sym).then(function (d) {
      if (my !== seq || !panel) return;
      var S = seasonal(d, state.seag.years);
      if (S.stats.n < 2) throw new Error("Seasonal years need at least two full calendar years of daily bars.");
      body.innerHTML = "";
      var st = S.stats, used = S.used;
      body.insertAdjacentHTML("beforeend", "<div class=pvtiles data-pv-tiles=seag>" +
        (st.curYtd != null ? tile("This year so far", pct(st.curYtd)) + tile(used.length + "-year average to this day", pct(st.avgToDate)) + tile("Average rest of the year", pct(st.restOfYear)) : "") +
        tile("Average full year", pct(st.avgYear)) + tile("Years up", num(st.upYears) ? Math.round(st.upYears * 100) + "% of " + used.length : "-") +
        tile("Best year", st.best + " " + pct(S.years[st.best].ret)) + tile("Worst year", st.worst + " " + pct(S.years[st.worst].ret)) + "</div>");
      drawSeag(body, S);
      var yrs = used.slice().reverse();
      body.insertAdjacentHTML("beforeend", "<table data-pv-table=seag><tr><th>Year</th><th>Return</th><th>Year</th><th>Return</th></tr>" +
        (function () {
          var html = "", i;
          for (i = 0; i < yrs.length; i += 2) {
            var a = yrs[i], b = yrs[i + 1];
            html += "<tr><td>" + a + "</td><td style=color:" + (S.years[a].ret >= 0 ? C.green : C.red) + ">" + pct(S.years[a].ret) + "</td><td>" + (b || "") + "</td><td style=color:" + (b && S.years[b].ret >= 0 ? C.green : C.red) + ">" + (b ? pct(S.years[b].ret) : "") + "</td></tr>";
          }
          return html;
        })() + "</table><div class=pvnote>Each line is the % change from the last close of the year before (dividend-adjusted where the chart's bars are). " +
        "The average carries each year's last close forward over holidays. Seasonal tendencies were tested as a stock-picking signal (Heston-Sadka, same month 1-10 years back): " +
        "beat the S&P 500 members 2011-2026 only weakly (t 0.5), so read this as context, not a timing rule.</div>");
    });
  }
  function tile(k, v) { return "<div class=pvtile><i>" + esc(k) + "</i><b>" + v + "</b></div>"; }
  function drawSeag(body, S) {
    var H = isPhone() ? 300 : 380, P = canvasIn(body, H), g = P.g, w = P.w, h = P.h, pad = { l: 46, r: 10, t: 10, b: 24 };
    var lo = 0, hi = 0, lines = [];
    if (state.seag.showYears) S.used.forEach(function (y) { lines.push({ y: y, pts: S.years[y].pts, kind: "year" }); });
    lines.push({ y: "avg", pts: S.avg.filter(function (p) { return num(p.v); }), kind: "avg" });
    if (S.current) lines.push({ y: S.current.year, pts: S.current.pts, kind: "cur" });
    lines.forEach(function (L) { L.pts.forEach(function (p) { if (p.v < lo) lo = p.v; if (p.v > hi) hi = p.v; }); });
    var padv = (hi - lo) * 0.06 || 0.02; lo -= padv; hi += padv;
    function X(d) { return pad.l + (d - 1) / 365 * (w - pad.l - pad.r); }
    function Y(v) { return pad.t + (hi - v) / (hi - lo) * (h - pad.t - pad.b); }
    g.strokeStyle = C.grid; g.fillStyle = C.dim; g.font = "10px 'IBM Plex Mono',monospace"; g.lineWidth = 1;
    var m;
    for (m = 0; m < 12; m++) {
      var d0 = Math.floor((Date.UTC(2023, m, 1) - Date.UTC(2023, 0, 1)) / 86400000) + 1;
      g.beginPath(); g.moveTo(X(d0), pad.t); g.lineTo(X(d0), h - pad.b); g.stroke();
      if (!isPhone() || m % 2 === 0) g.fillText(MONTHS[m], X(d0) + 3, h - 8);
    }
    var stepv = niceTick(hi - lo, 6), v;
    for (v = Math.ceil(lo / stepv) * stepv; v <= hi; v += stepv) {
      g.strokeStyle = Math.abs(v) < 1e-9 ? "#555" : C.grid; g.beginPath(); g.moveTo(pad.l, Y(v)); g.lineTo(w - pad.r, Y(v)); g.stroke();
      g.fillText((v * 100).toFixed(stepv < 0.01 ? 1 : 0) + "%", 2, Y(v) + 3);
    }
    lines.forEach(function (L, i) {
      g.strokeStyle = L.kind === "avg" ? C.amber : L.kind === "cur" ? C.cyan : "rgba(160,170,190," + (0.12 + 0.25 * i / Math.max(1, S.used.length)) + ")";
      g.lineWidth = L.kind === "year" ? 1 : 2.4;
      g.beginPath();
      L.pts.forEach(function (p, k) { var x = X(p.doy), y = Y(p.v); if (k) g.lineTo(x, y); else g.moveTo(x, y); });
      g.stroke();
    });
    g.font = "600 11px system-ui";
    g.fillStyle = C.amber; g.fillText(S.used.length + "-year average", pad.l + 6, pad.t + 12);
    if (S.current) { g.fillStyle = C.cyan; g.fillText(String(S.current.year), pad.l + 130, pad.t + 12); }
    P.cv.onmousemove = function (e) {
      var rc = P.cv.getBoundingClientRect(), mx = e.clientX - rc.left, d = Math.max(1, Math.min(366, Math.round((mx - pad.l) / (w - pad.l - pad.r) * 365 + 1)));
      var date = new Date(Date.UTC(2024, 0, d)), lab = MONTHS[date.getUTCMonth()] + " " + date.getUTCDate();
      var txt = lab + "\naverage " + pct(S.avg[d - 1].v) + "  up in " + Math.round((S.upShare[d - 1] || 0) * 100) + "% of years";
      if (S.current) { var cp = null; S.current.pts.forEach(function (p) { if (p.doy <= d) cp = p; }); if (cp && d <= S.current.lastDoy) txt += "\n" + S.current.year + " " + pct(cp.v); }
      tip(e, txt);
    };
    P.cv.onmouseleave = function (e) { tip(e, ""); };
    P.cv.setAttribute("data-pv-lines", String(lines.length));
  }

  /* ------------------------------------------------------------------ Regression view */
  function hraBench() {
    var sym = activeSym(), bench = state.hra.bench || (compareList()[0] ? bare(compareList()[0]) : "SPY");
    if (bare(bench) === bare(sym)) bench = bare(sym) === "SPY" ? "QQQ" : "SPY";
    return bench;
  }
  function hraControls() {
    var s = state.hra;
    return "Against <input data-pvk=hra.bench value='" + esc(bare(hraBench())) + "'>" +
      "<select data-pvk=hra.freq><option value=w" + (s.freq === "w" ? " selected" : "") + ">Weekly</option><option value=d" + (s.freq === "d" ? " selected" : "") + ">Daily</option></select>" +
      "<select data-pvk=hra.years>" + [1, 2, 3, 5, 10].map(function (n) { return "<option value=" + n + (s.years === n ? " selected" : "") + ">" + n + "Y</option>"; }).join("") + "</select>";
  }
  function runHra(body, my) {
    var sym = activeSym(), bench = hraBench();
    return loadMany([sym, bench]).then(function (all) {
      if (my !== seq || !panel) return;
      if (!all[sym] || all[sym].err) throw new Error(bare(sym) + ": " + (all[sym] && all[sym].err || "no bars"));
      if (!all[bench] || all[bench].err) throw new Error(bare(bench) + ": " + (all[bench] && all[bench].err || "no bars"));
      var rows = joinedReturns(all[sym], all[bench], state.hra.freq, state.hra.years), per = state.hra.freq === "w" ? 52 : 252;
      var R = regression(rows, per);
      if (!R) throw new Error("Not enough shared history for a regression.");
      body.innerHTML = "";
      body.insertAdjacentHTML("beforeend", "<div class=pvtiles data-pv-tiles=hra>" + tile("Raw beta", f2(R.beta)) + tile("Adjusted beta", f2(R.adjBeta)) +
        tile("Alpha a year", pct(R.alphaYear)) + tile("R squared", f2(R.r2)) + tile("Correlation", f2(R.r)) + tile("Std error of beta", f2(R.seBeta, 3)) +
        tile("Observations", String(R.n)) + tile(bare(sym) + " vol / " + bare(bench), pct(R.volY, 0).replace("+", "") + " / " + pct(R.volX, 0).replace("+", "")) + "</div>");
      drawHra(body, rows, R, bare(sym), bare(bench));
      body.insertAdjacentHTML("beforeend", "<div class=pvnote>" + (state.hra.freq === "w" ? "Weekly" : "Daily") + " returns " + dstr(R.from) + " to " + dstr(R.to) +
        ". Ordinary least squares of " + esc(bare(sym)) + " on " + esc(bare(bench)) + ". Adjusted beta is Bloomberg's 0.67 x raw + 0.33. Alpha is the intercept times " + per +
        " (simple, not compounded). A beta's t is " + f2(R.t, 1) + ".</div>");
    });
  }
  function drawHra(body, rows, R, sa, sb) {
    var H = isPhone() ? 320 : 400, P = canvasIn(body, H), g = P.g, w = P.w, h = P.h, pad = { l: 46, r: 12, t: 10, b: 28 };
    var mx = 0.001, my = 0.001;
    rows.forEach(function (r) { mx = Math.max(mx, Math.abs(r.x)); my = Math.max(my, Math.abs(r.y)); });
    mx *= 1.08; my *= 1.08;
    function X(v) { return pad.l + (v + mx) / (2 * mx) * (w - pad.l - pad.r); }
    function Y(v) { return pad.t + (my - v) / (2 * my) * (h - pad.t - pad.b); }
    g.strokeStyle = "#444"; g.beginPath(); g.moveTo(X(0), pad.t); g.lineTo(X(0), h - pad.b); g.moveTo(pad.l, Y(0)); g.lineTo(w - pad.r, Y(0)); g.stroke();
    g.fillStyle = C.dim; g.font = "10px 'IBM Plex Mono',monospace";
    var sx = niceTick(2 * mx, 6), sy = niceTick(2 * my, 6), v;
    for (v = Math.ceil(-mx / sx) * sx; v <= mx; v += sx) g.fillText((v * 100).toFixed(sx < 0.01 ? 1 : 0) + "%", X(v) - 10, h - pad.b + 13);
    for (v = Math.ceil(-my / sy) * sy; v <= my; v += sy) g.fillText((v * 100).toFixed(sy < 0.01 ? 1 : 0) + "%", 2, Y(v) + 3);
    g.fillText(sb + " return →", w - pad.r - 90, h - 3);
    g.save(); g.translate(11, pad.t + 80); g.rotate(-Math.PI / 2); g.fillText(sa + " return →", 0, 0); g.restore();
    rows.forEach(function (r, i) {
      var last = i === rows.length - 1;
      g.fillStyle = last ? C.amber : "rgba(34,211,238,0.55)";
      g.beginPath(); g.arc(X(r.x), Y(r.y), last ? 4.5 : 2.2, 0, Math.PI * 2); g.fill();
    });
    g.strokeStyle = C.green; g.lineWidth = 2; g.beginPath();
    g.moveTo(X(-mx), Y(R.alpha + R.beta * -mx)); g.lineTo(X(mx), Y(R.alpha + R.beta * mx)); g.stroke();
    g.fillStyle = C.green; g.font = "600 11px system-ui";
    g.fillText("y = " + (R.alpha * 100).toFixed(2) + "% + " + R.beta.toFixed(2) + "x   R² " + R.r2.toFixed(2), pad.l + 6, pad.t + 12);
    P.cv.onmousemove = function (e) {
      var rc = P.cv.getBoundingClientRect(), qx = e.clientX - rc.left, qy = e.clientY - rc.top, best = null, bd = 100;
      rows.forEach(function (r) { var dx = X(r.x) - qx, dy = Y(r.y) - qy, dd = dx * dx + dy * dy; if (dd < bd) { bd = dd; best = r; } });
      tip(e, best ? dstr(best.time) + "\n" + sa + " " + pct(best.y, 2) + "  " + sb + " " + pct(best.x, 2) : "");
    };
    P.cv.onmouseleave = function (e) { tip(e, ""); };
    P.cv.setAttribute("data-pv-points", String(rows.length));
  }

  /* ------------------------------------------------------------------ Market Profile + session volume profile on the chart */
  var ROWS = [["tpo", "Market Profile (TPO)", "#a78bfa"], ["svp", "Session volume profile", "#38bdf8"]];
  function layoutOn(id) {
    try {
      var lay = JSON.parse(localStorage.getItem("jh-chart-v12-tv-layout") || "");
      var rows = lay && lay.inds, i;
      if (rows) for (i = 0; i < rows.length; i++) if (rows[i] && rows[i].id === id && rows[i].on != null) return rows[i].on ? 1 : 0;
    } catch (e) {}
    return 0;
  }
  function ensureRows() {
    var INDS = window.INDS;
    if (!INDS || !INDS.push) return false;
    ROWS.forEach(function (r) {
      if (!INDS.some(function (i) { return i && i.id === r[0]; })) INDS.push({ id: r[0], n: r[1], on: layoutOn(r[0]), cat: "Volume", c: r[2] });
    });
    return true;
  }
  function rowShown(id) {
    var INDS = window.INDS, row = INDS && INDS.filter(function (i) { return i && i.id === id; })[0];
    return !!(row && (row.on === 1 || row.on === true) && !row.hide);
  }
  function chartAndSeries() {
    return { chart: window.jhDeskChart || window.chart, series: window.jhDeskSeries || window.mainSeries };
  }
  var lastSig = "", drawQueued = false;
  function queueDraw() { if (drawQueued) return; drawQueued = true; (window.requestAnimationFrame || setTimeout)(function () { drawQueued = false; drawProfiles(); }); }
  function drawProfiles() {
    ensureRows();
    var cs = chartAndSeries(), chart = cs.chart, series = cs.series, d = window.lastBars || [];
    var el = null;
    try { el = chart && chart.chartElement(); } catch (e) {}
    var host = el && el.querySelector(".jh-pv-prof");
    var want = { tpo: rowShown("tpo"), svp: rowShown("svp") };
    if (!el || !series || !d.length || (!want.tpo && !want.svp)) { if (host) host.remove(); window.jhPvProfiles = null; return; }
    if (!host) {
      host = document.createElement("canvas");
      host.className = "jh-pv-prof";
      host.style.cssText = "position:absolute;left:0;top:0;z-index:3;pointer-events:none";
      el.appendChild(host);
    }
    var W = el.clientWidth, H = el.clientHeight, dpr = window.devicePixelRatio || 1;
    if (host.width !== Math.round(W * dpr) || host.height !== Math.round(H * dpr)) { host.width = Math.round(W * dpr); host.height = Math.round(H * dpr); host.style.width = W + "px"; host.style.height = H + "px"; }
    var g = host.getContext("2d"); g.setTransform(dpr, 0, 0, dpr, 0, 0); g.clearRect(0, 0, W, H);
    var ts = chart.timeScale(), range = null;
    try { range = ts.getVisibleRange(); } catch (e) {}
    var vis = range && range.from != null ? d.filter(function (b) { return b.time >= range.from && b.time <= range.to; }) : d.slice(-150);
    if (!vis.length) return;
    var kind = sessionKind(d), ss = sessions(d, kind).filter(function (s) { return s.bars[s.bars.length - 1].time >= vis[0].time && s.bars[0].time <= vis[vis.length - 1].time; }).slice(-40);
    var lo = Infinity, hi = -Infinity;
    vis.forEach(function (b) { if (b.low < lo) lo = b.low; if (b.high > hi) hi = b.high; });
    var tick = niceTick(hi - lo, isPhone() ? 36 : 56);
    var priceW = 0; try { priceW = chart.priceScale("right").width(); } catch (e) {}
    var plotR = W - priceW, spacingPx = 6;
    try { var lr = ts.getVisibleLogicalRange(); if (lr) spacingPx = Math.max(1, (plotR) / Math.max(1, lr.to - lr.from)); } catch (e) {}
    var out = { kind: kind, tick: tick, sessions: [] }, lastBarX = null;
    try { lastBarX = ts.timeToCoordinate(d[d.length - 1].time); } catch (e) {}
    function xOf(t) { try { var x = ts.timeToCoordinate(t); return x == null ? null : x; } catch (e) { return null; } }
    function yOf(p) { try { var y = series.priceToCoordinate(p); return y == null ? null : y; } catch (e) { return null; } }
    ss.forEach(function (s, si) {
      var xa = xOf(s.bars[0].time), xb = xOf(s.bars[s.bars.length - 1].time);
      if (xa == null && xb == null) return;
      if (xa == null) xa = 0; if (xb == null) xb = plotR;
      var x0 = Math.max(0, xa - spacingPx / 2), x1 = Math.min(plotR, xb + spacingPx / 2), width = x1 - x0;
      /* the newest session's histogram stops short of the newest bars so they are never covered (its lines still run across) */
      var isLast = si === ss.length - 1, cellW = width;
      if (isLast && lastBarX != null) cellW = Math.max(0, Math.min(width, lastBarX - 4 * spacingPx - x0));
      if (width < 6) return;
      var rec = { key: s.key, x0: x0, x1: x1 };
      if (want.svp) {
        var V = volumeProfile(s.bars, tick);
        if (V) { drawVol(g, V, x0, width, cellW, yOf); rec.svp = { poc: V.pocPrice, vah: V.vah, val: V.val }; }
      }
      if (want.tpo) {
        var T = tpoProfile(s.bars, tick, { ib: kind === "day" });
        if (T) { drawTpo(g, T, x0, width, cellW, yOf, s.bars.length); rec.tpo = { poc: T.pocPrice, vah: T.vah, val: T.val, ibHi: T.ibHi, ibLo: T.ibLo, periods: T.periods }; }
      }
      rec.cellW = cellW;
      if (isLast) labelLast(g, rec, x0, yOf, want, lastBarX);
      out.sessions.push(rec);
    });
    window.jhPvProfiles = out;
    host.setAttribute("data-sessions", String(out.sessions.length));
  }
  function rowY(P, k, yOf) { var top = yOf((P.base + k + 1) * P.tick), bot = yOf((P.base + k) * P.tick); return top == null || bot == null ? null : { y: Math.min(top, bot), h: Math.max(1, Math.abs(bot - top) - 0.5) }; }
  function drawTpo(g, T, x0, width, cellW, yOf, periods) {
    var maxN = Math.max.apply(null, T.counts), cw = Math.max(0.5, Math.min(12, cellW * 0.85 / maxN)), k, j;
    if (cellW < 4) cw = 0;
    for (k = 0; k < T.counts.length; k++) {
      var r = rowY(T, k, yOf); if (!r) continue;
      var inVA = k >= T.vaLo && k <= T.vaHi;
      for (j = 0; cw > 0 && j < T.letters[k].length; j++) {
        var per = T.letters[k][j], hue = 260 - Math.round(200 * per / Math.max(1, periods - 1));
        g.fillStyle = "hsla(" + hue + ",70%," + (inVA ? 62 : 45) + "%," + (inVA ? 0.3 : 0.16) + ")";
        g.fillRect(x0 + j * cw, r.y, Math.max(1, cw - 0.6), r.h);
        if (cw >= 8 && r.h >= 9) {
          g.fillStyle = "rgba(255,255,255,.7)"; g.font = Math.min(10, r.h) + "px 'IBM Plex Mono',monospace";
          g.fillText(String.fromCharCode(per < 26 ? 65 + per : 97 + (per - 26) % 26), x0 + j * cw + 1, r.y + r.h - 1.5);
        }
      }
    }
    lineAt(g, T.pocPrice, x0, x0 + width, yOf, "#f0b429", false, 1.6);
    lineAt(g, T.vah, x0, x0 + width, yOf, "rgba(167,139,250,.9)", true, 1);
    lineAt(g, T.val, x0, x0 + width, yOf, "rgba(167,139,250,.9)", true, 1);
    if (T.ibHi != null) { var a = yOf(T.ibHi), b = yOf(T.ibLo); if (a != null && b != null) { g.fillStyle = "rgba(240,180,41,.8)"; g.fillRect(x0, Math.min(a, b), 2, Math.abs(b - a)); } }
  }
  function drawVol(g, V, x0, width, cellW, yOf) {
    var maxV = Math.max.apply(null, V.counts) || 1, k;
    for (k = 0; k < V.counts.length; k++) {
      var r = rowY(V, k, yOf); if (!r) continue;
      var inVA = k >= V.vaLo && k <= V.vaHi, len = V.counts[k] / maxV * cellW * 0.85;
      if (len < 1) continue;
      g.fillStyle = k === V.poc ? "rgba(240,180,41,.55)" : inVA ? "rgba(56,189,248,.30)" : "rgba(148,163,184,.16)";
      g.fillRect(x0, r.y, len, r.h);
    }
    lineAt(g, V.pocPrice, x0, x0 + width, yOf, "#f0b429", false, 1.2);
    lineAt(g, V.vah, x0, x0 + width, yOf, "rgba(56,189,248,.85)", true, 1);
    lineAt(g, V.val, x0, x0 + width, yOf, "rgba(56,189,248,.85)", true, 1);
  }
  function lineAt(g, price, xa, xb, yOf, color, dash, lw) {
    var y = yOf(price); if (y == null) return;
    g.save(); g.strokeStyle = color; g.lineWidth = lw || 1; if (dash) g.setLineDash([4, 3]);
    g.beginPath(); g.moveTo(xa, y + 0.5); g.lineTo(xb, y + 0.5); g.stroke(); g.restore();
  }
  function fp(p) { var a = Math.abs(p); return p.toFixed(a >= 1000 ? 0 : a >= 10 ? 2 : a >= 1 ? 3 : 5); }
  /* The newest session's numbers sit at its left edge, above its value area, so they never cover the newest bars. */
  function labelLast(g, rec, x0, yOf, want, lastBarX) {
    var P = want.tpo && rec.tpo ? rec.tpo : rec.svp; if (!P) return;
    var y = yOf(P.vah); if (y == null) return;
    var txt = (want.tpo && rec.tpo ? "TPO" : "VP") + "  POC " + fp(P.poc) + "  VA " + fp(P.val) + "-" + fp(P.vah);
    g.font = "10px 'IBM Plex Mono',monospace";
    var tw = g.measureText(txt).width, lx = x0;
    if (lastBarX != null && lx + tw + 8 > lastBarX - 12) lx = Math.max(0, x0 - tw - 14);
    rec.labelX = lx; rec.labelW = tw + 8;
    g.fillStyle = "rgba(10,10,10,.75)"; g.fillRect(lx, y - 15, tw + 8, 13);
    g.fillStyle = "#e5e7eb"; g.fillText(txt, lx + 4, y - 5);
  }

  function bindChart() {
    var cs = chartAndSeries(), chart = cs.chart;
    if (!chart || chart.__jhPv) return;
    chart.__jhPv = 1;
    try { chart.timeScale().subscribeVisibleLogicalRangeChange(queueDraw); } catch (e) {}
  }
  function poll() {
    ensureRows();
    bindChart();
    var d = window.lastBars || [], L = d.length ? d[d.length - 1] : null, el = null;
    try { var c = chartAndSeries().chart; el = c && c.chartElement(); } catch (e) {}
    var sig = [d.length, L && L.time, L && L.close, rowShown("tpo"), rowShown("svp"), el && el.clientWidth, el && el.clientHeight, activeSym(), window.tf].join("|");
    if (sig !== lastSig) { lastSig = sig; queueDraw(); }
  }
  setInterval(poll, 700);
  window.addEventListener("resize", queueDraw);

  /* ------------------------------------------------------------------ strategy ranking view (Bloomberg BTST) */
  var btstP = null;
  function needBtst() {
    if (window.JHBtst) return Promise.resolve(window.JHBtst);
    if (btstP) return btstP;
    btstP = new Promise(function (res, rej) {
      var s = document.createElement("script"); s.src = "/jh-chart-btst.js?v=20261228b"; s.async = true;
      s.onload = function () { window.JHBtst ? res(window.JHBtst) : rej(new Error("strategy maths did not load")); };
      s.onerror = function () { btstP = null; rej(new Error("strategy maths did not load")); };
      document.head.appendChild(s);
    });
    return btstP;
  }
  var brdP = null;
  function needBreadth() {   /* the S&P 500 breadth history (jh-chart-breadth.js); null when it cannot be read, so rules that need it are left out */
    if (brdP) return brdP;
    brdP = new Promise(function (res) {
      function go() { window.JHBreadth.load().then(function () { res(window.JHBreadth.data()); }, function () { brdP = null; res(null); }); }
      if (window.JHBreadth && window.JHBreadth.data) return go();
      var s = document.createElement("script"); s.src = "/jh-chart-breadth.js?v=20261228b"; s.async = true;
      s.onload = function () { if (window.JHBreadth && window.JHBreadth.data) go(); else { brdP = null; res(null); } };
      s.onerror = function () { brdP = null; res(null); };
      document.head.appendChild(s);
    });
    return brdP;
  }
  var RANK_SORT = [["mar", "Gain per worst fall"], ["cagr", "Yearly gain"], ["sharpe", "Sharpe"], ["dd", "Worst fall"]];
  function rankControls() {
    var s = state.rank;
    return "Period <select data-pvk=rank.years>" + [[0, "All history"], [20, "20Y"], [10, "10Y"], [5, "5Y"]].map(function (o) { return "<option value=" + o[0] + (s.years === o[0] ? " selected" : "") + ">" + o[1] + "</option>"; }).join("") + "</select>" +
      " Rank by <select data-pvk=rank.sort>" + RANK_SORT.map(function (o) { return "<option value=" + o[0] + (s.sort === o[0] ? " selected" : "") + ">" + o[1] + "</option>"; }).join("") + "</select>";
  }
  function sortRows(rows, key) {
    var v = function (r) { var x = r.s[key]; return num(x) ? x : -9e9; };
    return rows.slice().sort(function (a, b) { return v(b) - v(a); });
  }
  function runRank(body, my) {
    var sym = activeSym(), isSpx = /^(\^?GSPC|SPX|SPY|US500)$/.test(bare(sym));
    return needBtst().then(function (J) {
      return Promise.all([loadBars(sym), isSpx ? Promise.resolve(null) : loadBars("^GSPC").catch(function () { return null; }), needBreadth()]).then(function (got) {
        if (!panel || my !== seq) return;
        var X = got[2] && window.JHBreadth ? J.breadthOn(got[0], got[2], window.JHBreadth.mapBars) : null;
        var R = J.rank(got[0], state.rank.years || 0, null, X);
        if (R.error) throw new Error(R.error);
        var spx = got[1] ? J.rank(got[1].filter(function (b) { return b.time >= R.from - 400 * 86400; }), state.rank.years || 0, ["bh"]) : null;
        var spxRow = spx && !spx.error && spx.rows[0] && spx.rows[0].s;
        var rows = sortRows(R.rows, state.rank.sort || "mar");
        var best = rows.filter(function (r) { return r.id !== "bh"; })[0], bh = R.bh;
        var held = rows.filter(function (r) { return r.beat; });
        var pc = function (x) { return pct(x, 1); };
        var html = "<div class=pvtiles>" +
          tile("Period", dstr(R.from) + " to " + dstr(R.to)) +
          tile("Buy and hold", pc(bh.s.cagr) + " a year, worst " + pc(bh.s.dd)) +
          tile("Best by " + (RANK_SORT.filter(function (o) { return o[0] === (state.rank.sort || "mar"); })[0] || RANK_SORT[0])[1].toLowerCase(), esc(best.n)) +
          tile("Beat holding in both halves", held.length ? held.length + " of " + (rows.length - 1) : "none") + "</div>";
        html += "<div class=pvrk><table data-rank=1><thead><tr><th>Rule</th>" +
          [["cagr", "Yearly"], ["dd", "Worst fall"], ["mar", "Gain/fall"], ["sharpe", "Sharpe"]].map(function (h) { return "<th data-rs=" + h[0] + (state.rank.sort === h[0] ? " class=on" : "") + ">" + h[1] + "</th>"; }).join("") +
          "<th>Invested</th><th>Trades</th><th>Worst year</th><th>Both halves</th><th>Now</th><th>How it works</th></tr></thead><tbody>";
        if (spxRow) html += "<tr class=bench data-rule=spx><td>S&amp;P 500, buy and hold</td><td>" + pc(spxRow.cagr) + "</td><td>" + pc(spxRow.dd) + "</td><td>" + f2(spxRow.mar) + "</td><td>" + f2(spxRow.sharpe) + "</td><td>100%</td><td>-</td><td>" + (spxRow.worstYear ? spxRow.worstYear.y + " " + pc(spxRow.worstYear.g) : "-") + "</td><td>-</td><td>In</td><td class=why>The index itself, for reference.</td></tr>";
        rows.forEach(function (r) {
          var s = r.s;
          html += "<tr" + (r.id === "bh" ? " class=ref" : "") + " data-rule=" + r.id + "><td>" + esc(r.n) + "</td><td>" + pc(s.cagr) + "</td><td>" + pc(s.dd) + "</td><td>" + f2(s.mar) + "</td><td>" + f2(s.sharpe) + "</td><td>" + Math.round(s.exposure * 100) + "%</td><td>" + (r.id === "bh" || r.id === "vt" ? "-" : s.trades) + "</td><td>" +
            (s.worstYear ? s.worstYear.y + " " + pc(s.worstYear.g) : "-") + "</td><td>" + (r.id === "bh" ? "-" : r.beat ? "<span style='color:" + C.green + "'>Yes</span>" : "No") + "</td><td>" +
            (r.now >= 0.999 ? "In" : r.now <= 0.001 ? "Out" : Math.round(r.now * 100) + "% in") + "</td><td class=why>" + esc(r.why) + (r.since ? " Judged from " + dstr(r.since) + ", where the breadth history starts." : "") + "</td></tr>";
        });
        html += "</tbody></table></div>";
        body.innerHTML = html;
        var top = rows.filter(function (r) { return r.id !== "bh"; }).slice(0, 3);
        drawRankCurves(body, [bh].concat(top));
        var note = document.createElement("div"); note.className = "pvnote";
        note.textContent = "Long or in cash only, decided at each close, 5 basis points a trade, prices as the chart shows them (dividends only where the source includes them). " +
          "Gain/fall is the yearly gain divided by the worst fall. Both halves: beat buying and holding on Sharpe in the first and in the second half of the period, the plain check that a rule is not one lucky stretch. " +
          rows.length - 1 + " rules are ranked here, so one may look good by luck alone. The two breadth rules use the S&P 500's own breadth on any chart. Past results do not promise future ones.";
        body.appendChild(note);
        body.querySelectorAll("th[data-rs]").forEach(function (th) { th.onclick = function () { state.rank.sort = th.getAttribute("data-rs"); saveState(); render(); }; });
      });
    });
  }
  function drawRankCurves(body, rows) {
    var P = canvasIn(body, isPhone() ? 200 : 240), g = P.g, w = P.w, h = P.h, pad = { l: 46, r: 10, t: 10, b: 22 };
    var lo = Infinity, hi = -Infinity, t0 = Infinity, t1 = -Infinity;
    rows.forEach(function (r) { r.s.curve.forEach(function (p) { if (p[1] > 0) { lo = Math.min(lo, p[1]); hi = Math.max(hi, p[1]); } t0 = Math.min(t0, p[0]); t1 = Math.max(t1, p[0]); }); });
    if (!(hi > lo) || !(t1 > t0)) return;
    var L0 = Math.log(lo), L1 = Math.log(hi);
    function X(t) { return pad.l + (t - t0) / (t1 - t0) * (w - pad.l - pad.r); }
    function Y(v) { return pad.t + (L1 - Math.log(v)) / (L1 - L0) * (h - pad.t - pad.b); }
    g.fillStyle = C.dim; g.font = "10px system-ui"; g.strokeStyle = C.grid; g.lineWidth = 1;
    [1, 2, 5, 10, 20, 50, 100, 0.5].forEach(function (v) { if (v < lo || v > hi) return; var y = Y(v); g.beginPath(); g.moveTo(pad.l, y); g.lineTo(w - pad.r, y); g.stroke(); g.fillText((v >= 1 ? "x" + v : v * 100 + "%"), 4, y + 3); });
    var y0 = new Date(t0 * 1000).getUTCFullYear(), y1 = new Date(t1 * 1000).getUTCFullYear(), step = Math.max(1, Math.ceil((y1 - y0) / 8));
    for (var y = y0 + 1; y <= y1; y += step) { var t = Date.UTC(y, 0, 1) / 1000, x = X(t); g.fillText(String(y), x - 12, h - 6); }
    var cols = [C.amber, C.green, "#22d3ee", "#f472b6"];
    rows.forEach(function (r, i) {
      g.strokeStyle = cols[i % cols.length]; g.lineWidth = i ? 1.6 : 1.2; g.beginPath();
      r.s.curve.forEach(function (p, k) { var x = X(p[0]), yy = Y(Math.max(p[1], lo)); if (k) g.lineTo(x, yy); else g.moveTo(x, yy); });
      g.stroke();
    });
    var lx = pad.l + 6, ly = pad.t + 12;
    rows.forEach(function (r, i) { g.fillStyle = cols[i % cols.length]; g.fillRect(lx, ly - 7, 10, 3); g.fillStyle = C.text; g.fillText(r.n, lx + 14, ly - 3); ly += 13; });
  }

  /* ------------------------------------------------------------------ scoring model view (Bloomberg STDY / TSIG / BT) */
  var LEVELS = [[-34, "-34"], [0, "0"], [20, "+20"], [34, "+34"], [50, "+50"], [67, "+67"], [100, "+100 (all agree)"]];
  function triedKey(sym) { return "jh-stdy-tried:" + new Date().toISOString().slice(0, 10) + ":" + bare(sym); }
  function tried(sym, sig) {
    try { var k = triedKey(sym), t = JSON.parse(sessionStorage.getItem(k) || "[]"); if (sig && t.indexOf(sig) < 0) { t.push(sig); sessionStorage.setItem(k, JSON.stringify(t)); } return t.length; } catch (e) { return 1; }
  }
  function modelControls() {
    var s = state.model, J = window.JHBtst, picks = String(s.picks || "").split(",");
    var boxes = J ? J.STUDIES.map(function (st) { return "<label style='display:flex;align-items:center;gap:6px;margin:0;cursor:pointer'><input type=checkbox style='width:auto;margin:0;flex:none' data-stdy=" + st.id + (picks.indexOf(st.id) >= 0 ? " checked" : "") + "><span>" + esc(st.n) + "</span></label>"; }).join("") : "Loading the studies…";
    return "<div style='width:100%;display:grid;grid-template-columns:repeat(auto-fill,minmax(250px,1fr));gap:4px 14px;margin-bottom:6px'>" + boxes + "</div>" +
      "Invested while the score is at least <select data-pvk=model.level>" + LEVELS.map(function (o) { return "<option value=" + o[0] + (s.level === o[0] ? " selected" : "") + ">" + o[1] + "</option>"; }).join("") + "</select>" +
      " Period <select data-pvk=model.years>" + [[0, "All history"], [20, "20Y"], [10, "10Y"], [5, "5Y"]].map(function (o) { return "<option value=" + o[0] + (s.years === o[0] ? " selected" : "") + ">" + o[1] + "</option>"; }).join("") + "</select>";
  }
  function runModel(body, my) {
    var sym = activeSym();
    return needBtst().then(function (J) {
      if (panel && my === seq && !panel.querySelector("[data-stdy]")) { var c = panel.querySelector(".pvc"); if (c) { c.innerHTML = modelControls(); bindControls(); } }
      return Promise.all([loadBars(sym), needBreadth()]).then(function (got) {
        if (!panel || my !== seq) return;
        var X = got[1] && window.JHBreadth ? J.breadthOn(got[0], got[1], window.JHBreadth.mapBars) : null;
        var picks = String(state.model.picks || "").split(",").filter(Boolean);
        var M = J.model(got[0], picks, state.model.level, state.model.years || 0, X, 7);
        if (M.error) throw new Error(M.error);
        var n = tried(sym, M.studies.join("+") + "@" + M.level + "/" + (state.model.years || 0));
        var pc = function (x) { return pct(x, 1); };
        var verdict = M.beat && M.luck <= 0.05 ? "Beat holding in both halves, and luck did as well only " + Math.round(M.luck * 100) + " times in 100" :
          M.beat ? "Beat holding in both halves, but luck did as well " + Math.round(M.luck * 100) + " times in 100" : "Did not beat holding in both halves";
        if (M.h1 && M.h2 && M.b1 && M.b2) verdict += " (Sharpe " + f2(M.h1.sharpe) + " vs " + f2(M.b1.sharpe) + " to " + dstr(M.t[M.t.indexOf(M.from) + Math.floor((M.t.length - 1 - M.t.indexOf(M.from)) / 2)]) + ", " + f2(M.h2.sharpe) + " vs " + f2(M.b2.sharpe) + " after)";
        var html = "<div class=pvtiles data-model=1>" +
          tile("Score now", (M.now > 0 ? "+" : "") + Math.round(M.now) + (M.inNow ? " · invested" : " · in cash")) +
          tile("Yearly gain", pc(M.s.cagr) + " (holding " + pc(M.bh.cagr) + ")") +
          tile("Worst fall", pc(M.s.dd) + " (holding " + pc(M.bh.dd) + ")") +
          tile("Sharpe", f2(M.s.sharpe) + " (holding " + f2(M.bh.sharpe) + ")") +
          tile("Invested", Math.round(M.s.exposure * 100) + "% of days") +
          tile("Luck test", Math.round(M.luck * 100) + " in 100") + "</div>" +
          "<div class=pvnote data-verdict=1 style='font-size:12px;color:" + (M.beat && M.luck <= 0.05 ? C.green : C.amber) + "'>" + esc(verdict) + ". " + dstr(M.from) + " to " + dstr(M.to) + ", " + M.studies.length + " studies.</div>";
        body.innerHTML = html;
        drawModel(body, M);
        var note = document.createElement("div"); note.className = "pvnote";
        note.textContent = "Each study votes +1, 0 or -1 every day; the score is their average (-100 to +100). Long or in cash, decided at each close, 5 basis points a trade. " +
          "Luck test: the model's own days in and out, slid to 300 random other starting points; the share that did as well is the chance it was luck. " +
          "You have tried " + n + (n === 1 ? " model" : " models") + " on " + bare(sym) + " today" + (n > 1 ? ": with " + n + " tried, about " + Math.max(1, Math.round(n * 0.05)) + " would pass a 5-in-100 luck bar by chance alone, so trust a model you chose before looking more than the best of many." : ".");
        body.appendChild(note);
      });
    });
  }
  function bindModel() {
    if (!panel) return;
    panel.querySelectorAll("[data-stdy]").forEach(function (cb) {
      cb.onchange = function () {
        var on = [].slice.call(panel.querySelectorAll("[data-stdy]")).filter(function (x) { return x.checked; }).map(function (x) { return x.getAttribute("data-stdy"); });
        state.model.picks = on.join(","); saveState(); render();
      };
    });
  }
  function drawModel(body, M) {
    var P = canvasIn(body, isPhone() ? 220 : 260), g = P.g, w = P.w, h = P.h, pad = { l: 46, r: 10, t: 10, b: 22 }, mid = pad.t + (h - pad.t - pad.b) * 0.62;
    var i0 = M.t.indexOf(M.from), i1 = M.t.length - 1; if (i0 < 0) i0 = 0;
    var t0 = M.t[i0], t1 = M.t[i1];
    function X(t) { return pad.l + (t - t0) / (t1 - t0) * (w - pad.l - pad.r); }
    var i, lo = 1, hi = 1;
    var curveM = M.s.curve, curveB = M.bh.curve;
    curveM.concat(curveB).forEach(function (p) { if (p[1] > 0) { lo = Math.min(lo, p[1]); hi = Math.max(hi, p[1]); } });
    var L0 = Math.log(lo), L1 = Math.log(hi || 1.0001);
    function Y(v) { return pad.t + (L1 - Math.log(v)) / ((L1 - L0) || 1) * (mid - pad.t - 6); }
    g.font = "10px system-ui"; g.fillStyle = C.dim;
    [[curveB, C.amber, "Buy and hold"], [curveM, C.green, "Model"]].forEach(function (c, k) {
      g.strokeStyle = c[1]; g.lineWidth = k ? 1.6 : 1.1; g.beginPath();
      c[0].forEach(function (p, j) { var x = X(p[0]), y = Y(Math.max(p[1], lo)); if (j) g.lineTo(x, y); else g.moveTo(x, y); }); g.stroke();
      g.fillStyle = c[1]; g.fillRect(pad.l + 6, pad.t + 6 + k * 13, 10, 3); g.fillStyle = C.text; g.fillText(c[2], pad.l + 20, pad.t + 10 + k * 13);
    });
    var top = mid + 4, bot = h - pad.b;
    function YS(v) { return top + (100 - v) / 200 * (bot - top); }
    g.strokeStyle = C.grid; g.beginPath(); g.moveTo(pad.l, YS(0)); g.lineTo(w - pad.r, YS(0)); g.stroke();
    g.strokeStyle = "rgba(240,180,41,.6)"; g.setLineDash([3, 3]); g.beginPath(); g.moveTo(pad.l, YS(M.level)); g.lineTo(w - pad.r, YS(M.level)); g.stroke(); g.setLineDash([]);
    g.fillStyle = C.dim; g.fillText("Score", 4, YS(0) + 3); g.fillText("+100", 4, YS(100) + 8); g.fillText("-100", 4, YS(-100));
    var step = Math.max(1, Math.floor((i1 - i0) / Math.max(200, w)));
    for (i = i0; i <= i1; i += step) { var v = M.score[i]; g.fillStyle = M.pos[i] ? "rgba(34,197,94,.55)" : "rgba(239,68,68,.35)"; var y0 = YS(0), y = YS(v); g.fillRect(X(M.t[i]), Math.min(y0, y), Math.max(1, (w - pad.l - pad.r) / ((i1 - i0) / step)), Math.abs(y - y0) || 1); }
    var y0b = new Date(t0 * 1000).getUTCFullYear(), y1b = new Date(t1 * 1000).getUTCFullYear(), stp = Math.max(1, Math.ceil((y1b - y0b) / 8));
    g.fillStyle = C.dim; for (var yy = y0b + 1; yy <= y1b; yy += stp) g.fillText(String(yy), X(Date.UTC(yy, 0, 1) / 1000) - 12, h - 6);
    P.cv.setAttribute("data-model-points", String(curveM.length));
  }

  /* ------------------------------------------------------------------ menus */
  var ADD = [["rrg", "Rotation graph (RRG)"], ["seag", "Seasonal years (SEAG)"], ["hra", "Regression (HRA)"], ["rank", "Strategy ranking (BTST)"], ["model", "Scoring model (STDY)"]];
  function addMenuButtons(root) {
    var nodes = root.querySelectorAll ? root.querySelectorAll("button[data-d=season]") : [];
    Array.prototype.forEach.call(nodes, function (sb) {
      var parent = sb.parentNode; if (!parent || parent.querySelector("[data-pv]")) return;
      var after = sb;
      ADD.forEach(function (a) {
        var b = document.createElement("button");
        b.type = "button"; b.textContent = a[1]; b.setAttribute("data-pv", a[0]);
        b.className = sb.className;
        b.addEventListener("click", function (e) {
          e.preventDefault(); e.stopPropagation();
          var menu = b.closest("#chartm"); if (menu) menu.className = "";
          open(a[0]);
        }, true);
        after.parentNode.insertBefore(b, after.nextSibling); after = b;
      });
    });
  }
  try {
    new MutationObserver(function (muts) {
      muts.forEach(function (m) { Array.prototype.forEach.call(m.addedNodes || [], function (n) { if (n.nodeType === 1) addMenuButtons(n.parentNode || n); }); });
    }).observe(document.documentElement, { childList: true, subtree: true });
  } catch (e) {}
  addMenuButtons(document);
  /* the menu's buttons are also added right as the menu opens, so they are there the moment it shows */
  function wrapMenu() {
    var f = window.jhChartMenu;
    if (typeof f !== "function" || f.__jhPv) return;
    var w = function () { var r = f.apply(this, arguments); try { addMenuButtons(document.getElementById("chartm") || document); } catch (e) {} return r; };
    w.__jhPv = 1; window.jhChartMenu = w;
  }
  wrapMenu();
  setInterval(wrapMenu, 1500);

  window.jhProViews = { open: open, close: close, VERSION: VERSION, math: MATH, record: RRG_RECORD, state: function () { return JSON.parse(JSON.stringify(state)); }, redraw: queueDraw };
  if (window.__jhPvPending) { var pend = window.__jhPvPending; window.__jhPvPending = null; setTimeout(function () { open(pend); }, 300); }
})();
