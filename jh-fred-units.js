/* JustHodl FRED units and frequency (2026-12-16).
 * Khalid, Dec 16 17:36 UTC: "On my main chart right next to the ticker name and time frame add: value, yoy%, and all these in units
 * from the picture (make sure they actually work and they actually transform the data just like in fred chart) and below it add
 * frequency just like in the picture and again make sure they work just like in fred. Add them to both my main chart and second chart"
 *
 * Pure math, no DOM, no network. Follows FRED's own rules (fred.stlouisfed.org/docs/api/fred/series_observations.html):
 *   1. frequency first: observations are aggregated to the lower frequency (average by default, or sum, or end of period),
 *   2. then units on the aggregated series, n = observations per year of that frequency:
 *        lin  Levels                                         x(t)
 *        chg  Change                                         x(t) - x(t-1)
 *        ch1  Change from Year Ago                           x(t) - x(t-n)
 *        pch  Percent Change                                 ((x(t)/x(t-1)) - 1) * 100
 *        pc1  Percent Change from Year Ago                   ((x(t)/x(t-n)) - 1) * 100
 *        pca  Compounded Annual Rate of Change               (((x(t)/x(t-1)) ^ n) - 1) * 100
 *        cch  Continuously Compounded Rate of Change         (ln(x(t)) - ln(x(t-1))) * 100
 *        cca  Continuously Compounded Annual Rate of Change  ((ln(x(t)) - ln(x(t-1))) * 100) * n
 *        idx  Index (Scale value to 100 for chosen date)     x(t) / x(base) * 100
 *   Period dates are FRED's: weekly and biweekly periods are dated on their ending day, months/quarters/halves/years on their first day.
 *   "A year ago" is the same period a year earlier on the calendar (for business-daily data 260 observations = 52 weeks), so a missing
 *   observation never shifts the comparison onto the wrong date: if that period has no value, the point is left out, as FRED does.
 * Checked against FRED's own output by ops 8114 (DGS10, CBBTCUSD, WALCL, RESPPALGUONNWW, ICSA, CPIAUCSL, GDP).
 *
 * Pro views (2026-12-17, Khalid: "Also add any popular char features like this that hedge funds and institutions use to my chart").
 * Not FRED units, so they sit in PRO_UNITS beside UNITS (UNITS stays FRED's nine). Same order: frequency first, then the view:
 *        c3a  3-month annualized rate     ((x(t)/x(t-3 months)) ^ 4 - 1) * 100      (the macro desks' "3m ann." read of inflation, payrolls, M2)
 *        c6a  6-month annualized rate     ((x(t)/x(t-6 months)) ^ 2 - 1) * 100
 *        zsc  Z-score vs own history      to date (2026-12-28, Khalid: "Zscore vs own History"): each point against only the points up to it,
 *                                         from 5 years of history on. A series that grows over the years (all values above 0, its log-linear
 *                                         trend rising over 2% a year: prices, CPI, GDP, M2) is read as log(x) against its own long-run trend line
 *                                         (least squares through every point up to t), z = gap / spread of the gaps; anything else (rates,
 *                                         spreads, unemployment, oscillators) as (x(t) - mean) / standard deviation of the points up to t.
 *                                         Was the plain z over every point on the chart until Dec 28 (it let later data into past readings).
 *        pct  Percentile in own history   share of points up to t at or below x(t), * 100 (only the past, so no look-ahead; from the 20th point)
 *        ddh  Drawdown from record high   (x(t) / highest x up to t - 1) * 100
 *   "3 months earlier" is the same day 3 months back on the calendar for monthly and quarterly series; for daily and weekly series it is
 *   the last observation on or before 91 (182) days back, within a week, annualized by 365.25 / days between.
 * YoY turn views (2026-12-18, Khalid: "Add all 4 and put icons for them right below yoy icons for easy access"):
 *        yac  YoY acceleration            YoY(t) - YoY(t - 3 months)                 (0 cross = the year change turns)
 *        cop  Coppock curve (monthly)     weighted average of s(t), s(t-1m) .. s(t-9m), weights 10..1, s = 14-month + 11-month % change
 *        c3y  3M annualized minus YoY     c3a(t) - YoY(t)                             (above 0: recent pace faster than the year)
 *        yzs  YoY z-score to date         (YoY(t) - mean) / sd over YoY up to t, from 5 years of YoY on (no look-ahead)
 *   Months back as for c3a (calendar day for monthly series; 30.44 days a month within 10 days for daily and weekly). */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHFredUnits = factory();
})(typeof window === "object" ? window : globalThis, function () {
  "use strict";
  var DAY = 86400;
  var UNITS = [
    ["lin", "Levels", "Value"],
    ["chg", "Change", "Chg"],
    ["ch1", "Change from Year Ago", "Chg yr ago"],
    ["pch", "Percent Change", "% Chg"],
    ["pc1", "Percent Change from Year Ago", "YoY %"],
    ["pca", "Compounded Annual Rate of Change", "Ann. rate"],
    ["cch", "Continuously Compounded Rate of Change", "Cont. chg"],
    ["cca", "Continuously Compounded Annual Rate of Change", "Cont. ann."],
    ["idx", "Index (Scale value to 100 for chosen date)", "Index =100"]
  ];
  var PRO_UNITS = [
    ["c3a", "3-Month Annualized Rate of Change", "3M ann."],
    ["c6a", "6-Month Annualized Rate of Change", "6M ann."],
    ["zsc", "Z-Score vs Own History (to Date)", "Z-score"],
    ["pct", "Percentile in Own History (to date)", "Percentile"],
    ["ddh", "Drawdown from Record High", "Drawdown"],
    ["yac", "YoY Acceleration (YoY minus YoY 3 Months Earlier)", "YoY accel"],
    ["cop", "Coppock Curve (Monthly: Weighted 10-Month Average of 14- and 11-Month % Change)", "Coppock"],
    ["c3y", "3-Month Annualized Rate minus YoY", "3M \u2212 YoY"],
    ["yzs", "YoY Z-Score vs Its Own History (to Date)", "YoY Z"]
  ];
  var WD = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
  // id -> [label, rank (lower = more frequent), n per year]
  var FREQS = {
    wef: ["Weekly, Ending Friday", 3, 52, 5], weth: ["Weekly, Ending Thursday", 3, 52, 4], wew: ["Weekly, Ending Wednesday", 3, 52, 3],
    wetu: ["Weekly, Ending Tuesday", 3, 52, 2], wem: ["Weekly, Ending Monday", 3, 52, 1], wesu: ["Weekly, Ending Sunday", 3, 52, 0],
    wesa: ["Weekly, Ending Saturday", 3, 52, 6],
    bwew: ["Biweekly, Ending Wednesday", 4, 26, 3], bwem: ["Biweekly, Ending Monday", 4, 26, 1],
    m: ["Monthly", 5, 12], q: ["Quarterly", 6, 4], sa: ["Semiannual", 7, 2], a: ["Annual", 8, 1]
  };
  var FREQ_ORDER = ["wef", "weth", "wew", "wetu", "wem", "wesu", "wesa", "bwew", "bwem", "m", "q", "sa", "a"];
  var METHODS = [["avg", "Average"], ["sum", "Sum"], ["eop", "End of Period"]];
  /* Biweekly periods: a period ends on this day (day number since 1970-01-01) and every 14 days from it. Set from FRED by ops 8114. */
  var BW_ANCHOR = { bwew: 18274 /* Wed 2020-01-15 */, bwem: 18272 /* Mon 2020-01-13 */ }; /* ops 8114: matches FRED on WALCL, RESPPALGUONNWW, DGS10 */

  /* ---------- time: any chart time <-> day number ---------- */
  function kindOf(t) { return typeof t === "number" ? "sec" : typeof t === "string" ? "str" : t && typeof t === "object" ? "obj" : "sec"; }
  function dayOf(t) {
    if (typeof t === "number") return Math.floor(t / DAY);
    if (typeof t === "string") { var m = /^(\d{4})-(\d{2})-(\d{2})/.exec(t); return m ? Math.floor(Date.UTC(+m[1], +m[2] - 1, +m[3]) / 864e5) : NaN; }
    if (t && typeof t === "object") return Math.floor(Date.UTC(t.year, t.month - 1, t.day) / 864e5);
    return NaN;
  }
  function ymd(day) { var d = new Date(day * 864e5); return { y: d.getUTCFullYear(), m: d.getUTCMonth() + 1, d: d.getUTCDate() }; }
  function dayFromYmd(y, m, d) { return Math.floor(Date.UTC(y, m - 1, d) / 864e5); }
  function iso(day) { var a = ymd(day); return a.y + "-" + (a.m < 10 ? "0" : "") + a.m + "-" + (a.d < 10 ? "0" : "") + a.d; }
  function timeOut(day, kind) {
    if (kind === "str") return iso(day);
    if (kind === "obj") { var a = ymd(day); return { year: a.y, month: a.m, day: a.d }; }
    return day * DAY;
  }
  function weekday(day) { return ((day % 7) + 7 + 4) % 7; }

  /* ---------- native frequency ---------- */
  function clean(points) {
    var out = [];
    for (var i = 0; i < (points || []).length; i++) {
      var p = points[i]; if (!p) continue;
      var v = p.value != null ? +p.value : (p.close != null ? +p.close : NaN);
      if (!isFinite(v) || p.time == null) continue;
      out.push({ time: p.time, value: v });
    }
    return out;
  }
  function median(a) { if (!a.length) return 0; var s = a.slice().sort(function (x, y) { return x - y; }); return s[Math.floor(s.length / 2)]; }
  function nativeOf(points) {
    var pts = clean(points), n = pts.length;
    if (n < 2) return { id: "d", label: "Daily", rank: 1, n: 260, intraday: false, lagDays: 364 };
    var secs = pts.map(function (p) { return typeof p.time === "number" ? p.time : dayOf(p.time) * DAY; });
    var gaps = [], wk = [0, 0, 0, 0, 0, 0, 0], days = {};
    for (var i = 1; i < n; i++) gaps.push(secs[i] - secs[i - 1]);
    for (i = Math.max(0, n - 400); i < n; i++) { var dd = Math.floor(secs[i] / DAY); wk[weekday(dd)]++; days[dd] = 1; }
    var g = median(gaps) / DAY;
    if (g < 0.9) {
      var nd = Object.keys(days).length, perDay = Math.min(n, 400) / Math.max(1, nd);
      return { id: "i", label: "Intraday", rank: 0, n: Math.round(260 * perDay), intraday: true, lagDays: 364 };
    }
    if (g < 4) {
      var tot = wk.reduce(function (a, b) { return a + b; }, 0), we = (wk[0] + wk[6]) / Math.max(1, tot);
      return we > 0.1 ? { id: "d7", label: "Daily, 7-Day", rank: 1, n: 365, intraday: false, lagDays: 365 }
        : { id: "d", label: "Daily", rank: 1, n: 260, intraday: false, lagDays: 364 };
    }
    if (g < 10) { var w = wk.indexOf(Math.max.apply(null, wk)); return { id: "w", label: "Weekly, Ending " + WD[w], rank: 3, n: 52, wd: w }; }
    if (g < 20) return { id: "bw", label: "Biweekly", rank: 4, n: 26 };
    if (g < 45) return { id: "m", label: "Monthly", rank: 5, n: 12 };
    if (g < 135) return { id: "q", label: "Quarterly", rank: 6, n: 4 };
    if (g < 270) return { id: "sa", label: "Semiannual", rank: 7, n: 2 };
    return { id: "a", label: "Annual", rank: 8, n: 1 };
  }
  /* Frequencies FRED offers below the native one (FRED only aggregates down). */
  function choices(native) {
    var nat = native && native.rank != null ? native : nativeOf(native);
    return FREQ_ORDER.filter(function (id) {
      var f = FREQS[id];
      if (f[1] <= nat.rank) return false;
      return !(nat.id === "w" && f[1] === 3);
    }).map(function (id) { return { id: id, label: FREQS[id][0] }; });
  }

  /* ---------- period of a day for a target frequency: returns the period's label day ---------- */
  function periodOf(day, freq, anchor) {
    var f = FREQS[freq], a;
    if (!f) return day;
    if (f[1] === 3) return day + ((f[3] - weekday(day) + 7) % 7);
    if (f[1] === 4) {
      var end = day + ((f[3] - weekday(day) + 7) % 7), A = anchor != null ? anchor : BW_ANCHOR[freq];
      var k = Math.round((end - A) / 7);
      return (((k % 2) + 2) % 2) ? end + 7 : end;
    }
    a = ymd(day);
    if (freq === "m") return dayFromYmd(a.y, a.m, 1);
    if (freq === "q") return dayFromYmd(a.y, a.m - ((a.m - 1) % 3), 1);
    if (freq === "sa") return dayFromYmd(a.y, a.m <= 6 ? 1 : 7, 1);
    return dayFromYmd(a.y, 1, 1);
  }
  /* last day of the period labelled `label` */
  function periodEnd(label, freq) {
    var f = FREQS[freq];
    if (f[1] === 3 || f[1] === 4) return label;
    var a = ymd(label), months = freq === "m" ? 1 : freq === "q" ? 3 : freq === "sa" ? 6 : 12;
    return dayFromYmd(a.y, a.m + months, 1) - 1;
  }
  /* the latest native observation date on or before `day` (used to tell a finished period from one still filling) */
  function nativeFloor(day, nat, firstDay) {
    if (!nat) return day;
    if (nat.id === "d") { var w = weekday(day); return w === 0 ? day - 2 : w === 6 ? day - 1 : day; }
    if (nat.id === "d7" || nat.id === "i") return day;
    if (nat.id === "w") return day - ((weekday(day) - nat.wd + 7) % 7);
    if (nat.id === "bw") return day - (((day - firstDay) % 14) + 14) % 14;
    var a = ymd(day);
    if (nat.id === "m") return dayFromYmd(a.y, a.m, 1);
    if (nat.id === "q") return dayFromYmd(a.y, a.m - ((a.m - 1) % 3), 1);
    if (nat.id === "sa") return dayFromYmd(a.y, a.m <= 6 ? 1 : 7, 1);
    return dayFromYmd(a.y, 1, 1);
  }

  /* first day of the period labelled `label` */
  function periodStart(label, freq) {
    var f = FREQS[freq];
    if (f[1] === 3) return label - 6;
    if (f[1] === 4) return label - 13;
    return label;
  }
  var KEEP_COVER = 0.56;
  function periodKept(g, freq, nat, firstDay, which) {
    var start = periodStart(g.lab, freq), end = periodEnd(g.lab, freq);
    var full = which === "last" ? g.lastDay >= nativeFloor(end, nat, firstDay) : g.firstDay <= start || (nat && /^(m|q|sa|a)$/.test(nat.id) && g.firstDay === start);
    if (full) return true;
    /* ops 8881 (Dec 17 2026, against FRED's own output): a biweekly period still filling is kept at the end, even when thin
       (DGS10 with 6 business days of Dec 8-21, WALCL with 1 of its 2 weeks) */
    if (which === "last" && FREQS[freq][1] === 4 && g.n > 0) return true;
    if (!nat || /^(m|q|sa|a)$/.test(nat.id)) return false;
    var step = nat.id === "w" ? 7 : nat.id === "bw" ? 14 : 1;
    return g.days * step / (end - start + 1) >= KEEP_COVER;
  }

  /* ---------- 1. frequency aggregation ---------- */
  function aggregate(points, freq, method, opts) {
    opts = opts || {};
    var pts = clean(points);
    if (!FREQS[freq] || !pts.length) return { points: pts.map(function (p) { return { time: p.time, value: p.value }; }), dropped: 0 };
    var kind = kindOf(pts[0].time), nat = opts.native || nativeOf(pts), groups = [], cur = null, i;
    method = method === "sum" || method === "eop" ? method : "avg";
    for (i = 0; i < pts.length; i++) {
      var day = dayOf(pts[i].time); if (!isFinite(day)) continue;
      var lab = periodOf(day, freq, opts.anchor);
      if (!cur || cur.lab !== lab) { cur = { lab: lab, sum: 0, n: 0, last: null, firstDay: day, lastDay: day, days: 0 }; groups.push(cur); }
      if (day !== cur.lastDay || !cur.n) cur.days++;
      cur.sum += pts[i].value; cur.n++; cur.last = pts[i].value; cur.lastDay = day;
    }
    var dropped = 0;
    if (opts.partial !== "keep" && groups.length) {
      // FRED leaves out a first or last period that is only partly filled (ops 8114 + 8115, Dec 16 2026, against FRED's own output):
      // a daily or weekly series keeps it when its observations cover at least 56% of the period's calendar days (DGS10 Q4 with 50
      // values in 92 days dropped, SP500 with 53 kept, CBBTCUSD's week with 4 of 7 days kept, WALCL's quarter with 10 of 13 weeks
      // kept, its month with 2 weeks dropped); a monthly or quarterly series keeps only a complete period (CPI's 11 of 12 months
      // still dropped).
      var firstDay = dayOf(pts[0].time), last = groups[groups.length - 1];
      if (!periodKept(last, freq, nat, firstDay, "last")) { groups.pop(); dropped++; }
      if (groups.length && !periodKept(groups[0], freq, nat, firstDay, "first")) { groups.shift(); dropped++; }
    }
    var out = groups.map(function (g) {
      var v = method === "sum" ? g.sum : method === "eop" ? g.last : g.sum / g.n;
      return { time: timeOut(g.lab, kind), value: v, count: g.n };
    });
    return { points: out, dropped: dropped };
  }

  /* ---------- 2. units ---------- */
  function lagIndex(pts, days, kindN, nat, freq) {
    /* index of the observation one year before each point, on the calendar (same period a year earlier) */
    var byDay = {}, i, out = new Array(pts.length);
    for (i = 0; i < pts.length; i++) byDay[days[i]] = i;
    for (i = 0; i < pts.length; i++) {
      var d = days[i], j;
      if (freq && FREQS[freq] && FREQS[freq][1] >= 5) { var a = ymd(d); j = byDay[dayFromYmd(a.y - 1, a.m, a.d)]; }
      else if (freq && FREQS[freq]) j = byDay[d - (FREQS[freq][1] === 4 ? 364 : 364)];
      else if (nat.id === "m" || nat.id === "q" || nat.id === "sa" || nat.id === "a") {
        var b = ymd(d); j = byDay[dayFromYmd(b.y - 1, b.m, b.d)];
      } else if (nat.id === "w" || nat.id === "bw" || nat.id === "d") j = byDay[d - 364];
      else if (nat.id === "d7") j = byDay[d - 365];
      else j = undefined;
      out[i] = j;
    }
    return out;
  }
  /* the period just before day d on the series' own grid (FRED leaves a change out when that period has no value, e.g. the day
     after a market holiday or the month after a missed release) */
  function prevDay(d, nat, freq) {
    var f = freq && FREQS[freq], a;
    if (f) {
      if (f[1] === 3) return d - 7;
      if (f[1] === 4) return d - 14;
      a = ymd(d); return dayFromYmd(a.y, a.m - (freq === "m" ? 1 : freq === "q" ? 3 : freq === "sa" ? 6 : 12), a.d);
    }
    if (!nat || nat.id === "i") return null;
    if (nat.id === "d") { var w = weekday(d); return w === 1 ? d - 3 : w === 0 ? d - 2 : d - 1; }
    if (nat.id === "d7") return d - 1;
    if (nat.id === "w") return d - 7;
    if (nat.id === "bw") return d - 14;
    a = ymd(d);
    return dayFromYmd(a.y, a.m - (nat.id === "m" ? 1 : nat.id === "q" ? 3 : nat.id === "sa" ? 6 : 12), a.d);
  }
  function lowerBound(a, v) { var lo = 0, hi = a.length; while (lo < hi) { var m = (lo + hi) >> 1; if (a[m] < v) lo = m + 1; else hi = m; } return lo; }
  function upperBound(a, v) { var lo = 0, hi = a.length; while (lo < hi) { var m = (lo + hi) >> 1; if (a[m] <= v) lo = m + 1; else hi = m; } return lo; }
  /* zsc (2026-12-28): z-score against the series' own history up to each date; trend form for series that grow over the years */
  var Z_MIN_DAYS = 1826;
  function zModeOf(pts) {
    var n = pts.length, i;
    if (n < 3) return "level";
    for (i = 0; i < n; i++) if (!(pts[i].value > 0)) return "level";
    var d0 = dayOf(pts[0].time), yrs = (dayOf(pts[n - 1].time) - d0) / 365.25, sx = 0, sy = 0, sxx = 0, sxy = 0;
    if (yrs < 5) return "level";
    for (i = 0; i < n; i++) { var x = (dayOf(pts[i].time) - d0) / 365.25, y = Math.log(pts[i].value); sx += x; sy += y; sxx += x * x; sxy += x * y; }
    var slope = (sxy - sx * sy / n) / (sxx - sx * sx / n);   /* average growth a year, from the log-linear trend through every point */
    return slope > 0.02 ? "trend" : "level";
  }
  function zToDate(pts) {
    var out = [], n = pts.length, mode = zModeOf(pts), d0 = n ? dayOf(pts[0].time) : 0, i;
    var k = 0, sx = 0, sy = 0, sxx = 0, sxy = 0, syy = 0;
    for (i = 0; i < n; i++) {
      var t = dayOf(pts[i].time) - d0, y = mode === "trend" ? Math.log(pts[i].value) : pts[i].value;
      k++; sx += t; sy += y; sxx += t * t; sxy += t * y; syy += y * y;
      if (t < Z_MIN_DAYS || k < 3) continue;
      var xm = sx / k, ym = sy / k, z = null;
      if (mode === "trend") {
        var vx = sxx - k * xm * xm; if (!(vx > 0)) continue;
        var b = (sxy - k * xm * ym) / vx, a = ym - b * xm, ssr = (syy - k * ym * ym) - b * b * vx;
        if (ssr > 0) z = (y - (a + b * t)) / Math.sqrt(ssr / (k - 2));
      } else {
        var sd = Math.sqrt(Math.max(0, (syy - k * ym * ym) / (k - 1)));
        if (sd > 0) z = (y - ym) / sd;
      }
      if (z != null && isFinite(z)) out.push({ time: pts[i].time, value: z });
    }
    out.mode = mode;
    return out;
  }
  function proTransform(pts, unit, opts) {
    var out = [], i, n = pts.length;
    if (unit === "zsc") return zToDate(pts);
    if (unit === "pct") {
      var sorted = [];
      for (i = 0; i < n; i++) {
        var v = pts[i].value;
        sorted.splice(upperBound(sorted, v), 0, v);
        if (sorted.length >= 20) out.push({ time: pts[i].time, value: upperBound(sorted, v) / sorted.length * 100 });
      }
      return out;
    }
    if (unit === "ddh") {
      var hi = -Infinity;
      for (i = 0; i < n; i++) {
        if (pts[i].value > hi) hi = pts[i].value;
        if (hi > 0 && pts[i].value > 0) out.push({ time: pts[i].time, value: (pts[i].value / hi - 1) * 100 });
      }
      return out;
    }
    if (unit === "yac" || unit === "cop" || unit === "c3y" || unit === "yzs") return yoyTurnView(pts, unit, opts);
    /* c3a / c6a */
    var months = unit === "c6a" ? 6 : 3, f = opts.freq && FREQS[opts.freq], nat = opts.native || nativeOf(pts);
    var monthly = f ? f[1] >= 5 : /^(m|q|sa|a)$/.test(nat.id);
    var days = pts.map(function (p) { return dayOf(p.time); }), byDay = {};
    for (i = 0; i < n; i++) byDay[days[i]] = i;
    for (i = 0; i < n; i++) {
      var j = null, pw;
      if (monthly) { var a = ymd(days[i]); j = byDay[dayFromYmd(a.y, a.m - months, a.d)]; pw = 12 / months; }
      else {
        if (nat.intraday) return out;
        var target = days[i] - (months === 6 ? 182 : 91), k = lowerBound(days, target + 1) - 1;
        if (k >= 0 && target - days[k] <= 7) j = k;
        if (j != null) pw = 365.25 / (days[i] - days[j]);
      }
      if (j == null || j >= i) continue;
      var x = pts[i].value, b = pts[j].value;
      if (!(b > 0) || !(x > 0)) continue;
      var r = (Math.pow(x / b, pw) - 1) * 100;
      if (isFinite(r)) out.push({ time: pts[i].time, value: r, base_time: pts[j].time });
    }
    return out;
  }
  /* YoY turn views (2026-12-18) */
  function yoyTurnView(pts, unit, opts) {
    var out = [], i, nat = opts.native || nativeOf(pts), f = opts.freq && FREQS[opts.freq];
    if (nat.intraday) return out;
    var monthly = f ? f[1] >= 5 : /^(m|q|sa|a)$/.test(nat.id);
    function index(arr) { var d = arr.map(function (p) { return dayOf(p.time); }), by = {}; for (var k = 0; k < d.length; k++) by[d[k]] = k; return { d: d, by: by }; }
    function back(ix, k, months) {
      if (monthly) { var a = ymd(ix.d[k]); var j = ix.by[dayFromYmd(a.y, a.m - months, a.d)]; return j == null || j >= k ? null : j; }
      var target = ix.d[k] - Math.round(months * 30.44), m = lowerBound(ix.d, target + 1) - 1;
      return m >= 0 && target - ix.d[m] <= 10 && m < k ? m : null;
    }
    if (unit === "cop") {
      var P = index(pts), sv = [];
      for (i = 0; i < pts.length; i++) {
        var j14 = back(P, i, 14), j11 = back(P, i, 11), x = pts[i].value;
        if (j14 == null || j11 == null || !(x > 0) || !(pts[j14].value > 0) || !(pts[j11].value > 0)) continue;
        sv.push({ time: pts[i].time, value: (x / pts[j14].value - 1) * 100 + (x / pts[j11].value - 1) * 100 });
      }
      var S = index(sv);
      for (i = 0; i < sv.length; i++) {
        var tot = 0, ok = true, k2 = i;
        for (var w = 10; w >= 1; w--) {
          if (w < 10) { k2 = back(S, i, 10 - w); if (k2 == null) { ok = false; break; } }
          tot += w * sv[k2].value;
        }
        if (ok) out.push({ time: sv[i].time, value: tot / 55 });
      }
      return out;
    }
    var Y = transform(pts, "pc1", opts), YI = index(Y);
    if (unit === "c3y") {
      var c3 = proTransform(pts, "c3a", opts), byT = {};
      for (i = 0; i < Y.length; i++) byT[YI.d[i]] = Y[i].value;
      for (i = 0; i < c3.length; i++) { var yv = byT[dayOf(c3[i].time)]; if (yv != null) out.push({ time: c3[i].time, value: c3[i].value - yv }); }
      return out;
    }
    if (unit === "yac") {
      for (i = 0; i < Y.length; i++) { var j3 = back(YI, i, 3); if (j3 != null) out.push({ time: Y[i].time, value: Y[i].value - Y[j3].value }); }
      return out;
    }
    /* yzs: expanding z-score of YoY, from 5 years of YoY on */
    var sum = 0, sq = 0, n = 0;
    for (i = 0; i < Y.length; i++) {
      var v = Y[i].value; sum += v; sq += v * v; n++;
      if (YI.d[i] - YI.d[0] < 1826 || n < 3) continue;
      var mean = sum / n, sd = Math.sqrt(Math.max(0, (sq - n * mean * mean) / (n - 1)));
      if (sd > 0) out.push({ time: Y[i].time, value: (v - mean) / sd });
    }
    return out;
  }
  function isPro(u) { for (var i = 0; i < PRO_UNITS.length; i++) if (PRO_UNITS[i][0] === u) return true; return false; }
  function transform(points, unit, opts) {
    opts = opts || {};
    var pts = clean(points), n = opts.n || 1, out = [], i;
    if (!pts.length) return out;
    if (isPro(unit)) return proTransform(pts, unit, opts);
    if (unit === "lin" || !unit) return pts.map(function (p) { return { time: p.time, value: p.value }; });
    if (unit === "idx") {
      var bi = 0;
      if (opts.indexTime != null) {
        var bd = dayOf(opts.indexTime);
        for (bi = 0; bi < pts.length && dayOf(pts[bi].time) < bd; bi++);
        if (bi >= pts.length) bi = pts.length - 1;
      }
      var base = pts[bi].value;
      if (!base) return out;
      for (i = 0; i < pts.length; i++) out.push({ time: pts[i].time, value: pts[i].value / base * 100, base_time: pts[bi].time });
      return out;
    }
    var days = pts.map(function (p) { return dayOf(p.time); });
    var natT = opts.native || nativeOf(pts);
    var yr = unit === "ch1" || unit === "pc1" ? lagIndex(pts, days, n, natT, opts.freq) : null;
    var byDayT = {}; for (i = 0; i < pts.length; i++) byDayT[days[i]] = i;
    for (i = 0; i < pts.length; i++) {
      var j;
      if (yr) j = yr[i];
      else { var pd = prevDay(days[i], natT, opts.freq); j = pd == null ? i - 1 : byDayT[pd]; }
      if (j == null || j < 0 || j >= i) continue;
      var x = pts[i].value, b = pts[j].value, v = null;
      if (unit === "chg" || unit === "ch1") v = x - b;
      else if (unit === "pch" || unit === "pc1") v = b === 0 ? null : (x / b - 1) * 100;
      else if (unit === "pca") v = b === 0 || x / b < 0 ? null : (Math.pow(x / b, n) - 1) * 100;
      else if (unit === "cch") v = x > 0 && b > 0 ? (Math.log(x) - Math.log(b)) * 100 : null;
      else if (unit === "cca") v = x > 0 && b > 0 ? (Math.log(x) - Math.log(b)) * 100 * n : null;
      if (v !== null && isFinite(v)) out.push({ time: pts[i].time, value: v, base_time: pts[j].time });
    }
    return out;
  }

  /* ---------- both, FRED's order ---------- */
  function compute(points, sel) {
    sel = sel || {};
    var pts = clean(points), nat = nativeOf(pts), freq = sel.freq && FREQS[sel.freq] && FREQS[sel.freq][1] > nat.rank ? sel.freq : "",
      agg = freq ? aggregate(pts, freq, sel.method, { native: nat, partial: sel.partial, anchor: sel.anchor }) : { points: pts, dropped: 0 },
      n = freq ? FREQS[freq][2] : nat.n, unit = sel.unit || "lin";
    var ixT = sel.indexTime;
    // the chosen index date counts as the period that holds it once the series is rolled up (FRED indexes the period, not the day)
    if (unit === "idx" && freq && ixT != null && isFinite(dayOf(ixT))) ixT = periodStart(periodOf(dayOf(ixT), freq, sel.anchor), freq) * DAY;
    var res = transform(agg.points, unit, { n: n, indexTime: ixT, native: nat, freq: freq });
    return { points: res, native: nat, freq: freq, freqLabel: freq ? FREQS[freq][0] : nat.label, n: n, unit: unit, unitLabel: unitLabel(unit), dropped: agg.dropped };
  }
  var ALL = UNITS.concat(PRO_UNITS);
  function unitLabel(u) { for (var i = 0; i < ALL.length; i++) if (ALL[i][0] === u) return ALL[i][1]; return "Levels"; }
  function shortLabel(u) { for (var i = 0; i < ALL.length; i++) if (ALL[i][0] === u) return ALL[i][2]; return "Value"; }
  function isAbs(u) { return u === "chg" || u === "ch1"; }

  return {
    UNITS: UNITS, PRO_UNITS: PRO_UNITS, isPro: isPro, FREQS: FREQS, FREQ_ORDER: FREQ_ORDER, METHODS: METHODS, BW_ANCHOR: BW_ANCHOR,
    nativeOf: nativeOf, choices: choices, aggregate: aggregate, transform: transform, compute: compute,
    unitLabel: unitLabel, shortLabel: shortLabel, isAbs: isAbs, dayOf: dayOf, iso: iso, periodOf: periodOf, zModeOf: zModeOf
  };
});
