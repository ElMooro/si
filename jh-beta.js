/* jh-beta.js 1.0.0 — one beta method for the chart page (Overview, Industry ETF tab) and the side bar details card.
 *
 * 2026-12-14 (Khalid's 02:41 UTC ask "make sure you have beta"; the chart's Overview read AAPL 0.58 while the side bar read 1.07).
 * The two numbers measured different things: the chart used one year of daily returns, the side bar showed the market-data vendor's
 * profile beta (five years of monthly returns against the S&P 500), labelled "Beta (1Y)". Both places now compute the same two figures
 * from the same daily bars, each labelled with its window and benchmark:
 *   Beta 1Y daily    last 252 paired New York trading days, daily close-to-close returns, vs SPY (the S&P 500 fund)
 *   Beta 5Y monthly  last 60 completed calendar months, month-end close to month-end close, vs SPY
 * Beta = covariance(stock, S&P 500) / variance(S&P 500). The month still running is left out of the monthly figure.
 * Bars are cleaned the way the chart's correlation table cleans them: weekend bars, a stray bar whose time of day differs from both
 * neighbours (a month bar stamped New York midnight on the 1st) and a second bar on the same day are left out.
 */
(function (root) {
  "use strict";
  if (root.JHBeta) return;
  function fin(v) { return typeof v === "number" && isFinite(v); }
  var nyFmt = null;
  function nyParts(t) {
    if (t > 1e12) t = t / 1000;
    if (nyFmt === null) { try { nyFmt = new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", hourCycle: "h23", year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", weekday: "short" }); } catch (e) { nyFmt = false; } }
    if (!nyFmt) { var iso = new Date(t * 1000).toISOString(); return { day: iso.slice(0, 10), tod: iso.slice(11, 16), wd: "" }; }
    var p = {}; nyFmt.formatToParts(new Date(t * 1000)).forEach(function (x) { p[x.type] = x.value; });
    return { day: p.year + "-" + p.month + "-" + p.day, tod: (p.hour === "24" ? "00" : p.hour) + ":" + p.minute, wd: p.weekday };
  }
  function tsOf(b) {
    var t = b.time;
    if (typeof t === "string") t = Date.parse(t.length <= 10 ? t + "T16:00:00-05:00" : t) / 1000;
    else if (t && typeof t === "object" && t.year) t = Date.UTC(t.year, t.month - 1, t.day, 21) / 1000;
    return +t;
  }
  function sessions(bars) {
    var rows = [], out = [];
    (bars || []).forEach(function (b) {
      if (!b || !fin(+b.close) || +b.close <= 0) return;
      var t = tsOf(b); if (!fin(t)) return;
      var q = nyParts(t); q.c = +b.close; rows.push(q);
    });
    for (var i = 0; i < rows.length; i++) {
      var r = rows[i], prev = rows[i - 1], next = rows[i + 1];
      if (r.wd === "Sat" || r.wd === "Sun") continue;
      if (prev && next && r.tod !== prev.tod && r.tod !== next.tod && prev.tod === next.tod) continue;
      if (out.length && out[out.length - 1].day === r.day) out[out.length - 1] = r; else out.push(r);
    }
    return out;
  }
  function dailyRets(bars) {
    var s = sessions(bars), o = {};
    for (var i = 1; i < s.length; i++) o[s[i].day] = s[i].c / s[i - 1].c - 1;
    return o;
  }
  // month-end closes of completed months; nowDay ("YYYY-MM-DD", New York) marks the month still running
  function monthlyRets(bars, nowDay) {
    var s = sessions(bars), m = {}, run = String(nowDay || nyParts(Date.now() / 1000).day).slice(0, 7);
    s.forEach(function (r) { m[r.day.slice(0, 7)] = r.c; });
    var ks = Object.keys(m).sort().filter(function (k) { return k < run; }), o = {};
    for (var i = 1; i < ks.length; i++) o[ks[i]] = m[ks[i]] / m[ks[i - 1]] - 1;
    return o;
  }
  function reg(ra, rb, n, minN) {
    var ks = Object.keys(ra).filter(function (k) { return fin(ra[k]) && fin(rb[k]); }).sort().slice(-n);
    if (ks.length < minN) return null;
    var x = ks.map(function (k) { return rb[k]; }), y = ks.map(function (k) { return ra[k]; }), L = ks.length;
    var mx = 0, my = 0, i; for (i = 0; i < L; i++) { mx += x[i]; my += y[i]; } mx /= L; my /= L;
    var sxy = 0, sxx = 0, syy = 0;
    for (i = 0; i < L; i++) { sxy += (x[i] - mx) * (y[i] - my); sxx += (x[i] - mx) * (x[i] - mx); syy += (y[i] - my) * (y[i] - my); }
    if (!(sxx > 0)) return null;
    return { beta: sxy / sxx, corr: syy > 0 ? sxy / Math.sqrt(sxx * syy) : null, n: L, from: ks[0], to: ks[L - 1] };
  }
  // stock bars and S&P 500 (SPY) bars -> { d1: 1Y daily, m5: 5Y monthly }, each {beta, corr, n, from, to} or null
  function compute(bars, bench, opt) {
    opt = opt || {};
    var now = opt.nowDay, out = { d1: null, m5: null };
    if (!bars || !bench) return out;
    out.d1 = reg(dailyRets(bars), dailyRets(bench), 252, 120);
    out.m5 = reg(monthlyRets(bars, now), monthlyRets(bench, now), 60, 24);
    return out;
  }
  var LABEL = { d1: "Beta 1Y daily", m5: "Beta 5Y monthly", bench: "S&P 500 (SPY)" };
  function note(r) {
    if (!r) return "not enough history";
    return r.n + (r.from.length === 7 ? " months " : " days ") + r.from + " to " + r.to + " vs " + LABEL.bench + (fin(r.corr) ? ", corr " + r.corr.toFixed(2) : "");
  }
  root.JHBeta = { version: "1.0.0", compute: compute, dailyRets: dailyRets, monthlyRets: monthlyRets, sessions: sessions, reg: reg, LABEL: LABEL, note: note, BENCH: "SPY" };
})(typeof window !== "undefined" ? window : globalThis);
