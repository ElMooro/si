/* jh-ftd-visuals.js - the pictures of the Fails to deliver desk (fails-to-deliver.html).   jh-reskin-skip
 *
 * Draws what justhodl-fails-to-deliver already publishes and measures nothing new:
 *  - data/fails-to-deliver/dealers.json: the New York Fed's Primary Dealer Statistics, aggregate fails to deliver and
 *    fails to receive by security type, weekly since July 1990 (millions of dollars). Shown here the way the Office of
 *    Financial Research shows them - a card for each security type, one chart for either side over the whole record,
 *    the mix of security types, and a year by month heat map.
 *  - data/fails-to-deliver/market-history.json: the SEC's record since 2004, as a year by month map of the engine's
 *    alarm levels and a year-over-year view of the month level.
 *  - data/fails-to-deliver.json (the desk): the share of each class of security in the dollars failing, and the
 *    largest fails as bars.
 * The page's own arithmetic: sums of the New York Fed's columns (agency debt and agency MBS make "agency and GSE
 * securities", as the New York Fed and the OFR add them), four-week and month averages, and the change on a year before.
 * jh-reskin-skip: a colour here is a measurement (a side of the trade, an alarm level, a security type). The site's
 * build recolours every other file; these colours stay what they mean.
 * Khalid 2026-12-15: "The fails to deliver engine needs a lot of visuals to process its data and this chart and these
 * data from financial research are missing and they should be one of the corners of this engine".
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHFtdVisuals = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var DEALERS = "data/fails-to-deliver/dealers.json";
  var INK = { txt: "#e8e2d4", mute: "#b5ad99", dim: "#8a836f", faint: "#6a6455", line: "#2B2820", line2: "#3A3628", panel: "#12110C", acc: "#F0B429" };
  var SIDES = [["deliver", "Fails to deliver", "#3987e5"], ["receive", "Fails to receive", "#d95926"]];
  var LEVELS = [["normal", "Normal", "#4a463a"], ["elevated", "Elevated", "#f5c542"], ["high", "High", "#ee6c2c"], ["extreme", "Extreme", "#c81e4a"]];
  var UP = "#c81e4a", DOWN = "#199e70";                 // more fails than a year before / fewer
  // The New York Fed's security types as the OFR lists them. parts: the dealers document's columns that make the series.
  var SERIES = [
    { key: "all", name: "Total, every security type", short: "Total", parts: ["all"], note: "from July 2001, when corporate securities were added" },
    { key: "treasury", name: "U.S. Treasury securities", short: "Treasuries", parts: ["treasury"] },
    { key: "treasury_ex_tips", name: "Treasuries without TIPS", short: "Treasuries ex TIPS", parts: ["treasury_ex_tips"], note: "split out from April 2013" },
    { key: "tips", name: "TIPS (inflation-protected Treasuries)", short: "TIPS", parts: ["tips"], note: "split out from April 2013" },
    { key: "agency_gse", name: "Agency and GSE securities", short: "Agency and GSE", parts: ["agency", "mbs"], note: "agency debt and agency MBS added together" },
    { key: "agency", name: "Agency debt (without MBS)", short: "Agency debt", parts: ["agency"] },
    { key: "mbs", name: "Agency mortgage-backed securities", short: "Agency MBS", parts: ["mbs"] },
    { key: "corporate", name: "Corporate securities", short: "Corporate", parts: ["corporate"], note: "from July 2001; other MBS included" },
    { key: "corporate_only", name: "Corporate without other MBS", short: "Corporate only", parts: ["corporate_only"], note: "split out from April 2013" },
    { key: "other_mbs", name: "Other (non-agency) MBS", short: "Other MBS", parts: ["other_mbs"], note: "split out from April 2013" }
  ];
  var MIX = {
    "1990": { name: "Four types since 1990", parts: [["treasury", "Treasuries", "#3987e5"], ["agency", "Agency debt", "#c98500"], ["mbs", "Agency MBS", "#d55181"], ["corporate", "Corporate (from 2001)", "#199e70"]] },
    "2013": { name: "Six types since 2013", parts: [["treasury_ex_tips", "Treasuries ex TIPS", "#3987e5"], ["tips", "TIPS", "#8fc3f2"], ["agency", "Agency debt", "#c98500"], ["mbs", "Agency MBS", "#d55181"], ["corporate_only", "Corporate only", "#199e70"], ["other_mbs", "Other MBS", "#a77bd8"]] }
  };
  var CLASS_INK = { Fund: "#3987e5", Stock: "#d95926", ADR: "#199e70", Preferred: "#c98500", Other: "#d55181", "Not on the exchange list": "#0ca30c" };
  var CLASSES = ["Fund", "Stock", "ADR", "Preferred", "Other", "Not on the exchange list"];
  var RANGES = [["all", "All"], ["1996", "Since 1996"], ["20y", "20 years"], ["10y", "10 years"], ["5y", "5 years"], ["2y", "2 years"], ["1y", "1 year"]];
  // S&P 500 index funds first in any list of symbols (Khalid: "sp500 at top in every data sorted out")
  var SP500_FUNDS = ["SPY", "IVV", "VOO", "SPLG", "SPYM", "RSP"];
  var BOARDS = [
    ["largest_usd", "Largest in dollars", "usd", "usd"],
    ["largest_of_shares_out", "Largest share of shares out", "pso", "pct"],
    ["largest_days_of_volume", "Most days of volume", "dov", "days"],
    ["rises_usd", "Biggest rises", "chg_usd", "usd"],
    ["dear_to_borrow", "Dearest to borrow", "bf", "pct"]
  ];
  // the engine's named stretches of stress, short enough to sit above a chart (the same names as the dealers view)
  var SHORT = { ye2025: "Year-end 2025", oct2025: "Oct 2025", mar2023: "Mar 2023 banks", aut2022: "Autumn 2022", mar2020: "Mar 2020", sep2019: "Sep 2019 repo", ye2018: "Year-end 2018",
    mar2016: "Mar 2016", jun2014: "Jun 2014", taper2013: "Taper 2013", sum2011: "Summer 2011", mbs2010: "Late 2010 MBS", gfc2008: "Lehman", bear2008: "Bear Stearns", aug2007: "Aug 2007",
    fails2003: "2003 fails", sep2001: "9/11", y2k1999: "Y2K", ltcm1998: "LTCM", spr1996: "Early 1996", aut1992: "Autumn 1992" };
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function group(v) { return String(Math.round(v)).replace(/\B(?=(\d{3})+(?!\d))/g, ","); }
  function day(iso) { if (!iso || String(iso).length < 10) return "–"; var p = String(iso).slice(0, 10).split("-"); return MON[+p[1] - 1] + " " + (+p[2]) + ", " + p[0]; }
  function month(ym) { return MON[+ym.slice(5, 7) - 1] + " " + ym.slice(0, 4); }
  /* millions of dollars written in billions: $2,684bn, $79.1bn, $0.38bn */
  function fmtBn(mn) {
    if (!isNum(mn)) return "–";
    var b = mn / 1000, a = Math.abs(b);
    return (b < 0 ? "−" : "") + "$" + (a >= 100 ? group(a) : a >= 1 ? a.toFixed(1) : a.toFixed(2)) + "bn";
  }
  /* dollars: $537.8m, $1.24bn, $9,300 */
  function fmtUsd(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "−" : "";
    return s + (a >= 1e9 ? "$" + (a / 1e9).toFixed(2) + "bn" : a >= 1e6 ? "$" + (a / 1e6).toFixed(1) + "m" : a >= 1e4 ? "$" + (a / 1e3).toFixed(0) + "k" : "$" + group(a));
  }
  function fmtPct(p, signed) { if (!isNum(p)) return "–"; var a = Math.abs(p), t = (a >= 100 ? group(a) : a >= 10 ? a.toFixed(0) : a.toFixed(1)) + "%"; return (p < 0 ? "−" : signed && p > 0 ? "+" : "") + t; }

  /* ------------------------------------------------------------------------------------------- the dealers' series */
  function seriesDef(key) { return SERIES.filter(function (s) { return s.key === key; })[0] || SERIES[0]; }
  /* one series on one side, week by week, aligned with D.weeks: the sum of its columns (null where any is missing) */
  function seriesOf(D, key, side) {
    var def = seriesDef(key), cols = def.parts.map(function (p) { return (D.cols || {})[p + "." + side] || []; });
    return (D.weeks || []).map(function (w, i) {
      var t = 0;
      for (var k = 0; k < cols.length; k++) { var v = cols[k][i]; if (!isNum(v)) return null; t += v; }
      return t;
    });
  }
  function firstIndex(arr) { for (var i = 0; i < arr.length; i++) if (isNum(arr[i])) return i; return -1; }
  function lastIndex(arr) { for (var i = arr.length - 1; i >= 0; i--) if (isNum(arr[i])) return i; return -1; }
  /* the average of the four weeks to each week (needs all four) */
  function avg4(arr) {
    return arr.map(function (v, i) {
      if (i < 3) return null;
      var t = 0; for (var k = i - 3; k <= i; k++) { if (!isNum(arr[k])) return null; t += arr[k]; }
      return t / 4;
    });
  }
  /* the four-week average against the four weeks a year (52 weeks) before, in per cent, for every week */
  function yoySeries(arr) {
    var a = avg4(arr);
    return a.map(function (v, i) { var b = a[i - 52]; return isNum(v) && isNum(b) && b > 0 ? (v / b - 1) * 100 : null; });
  }
  /* month averages: [{m: "YYYY-MM", v, n}] in order, for any dates/values pair */
  function monthly(dates, arr) {
    var out = [], cur = null;
    for (var i = 0; i < dates.length; i++) {
      var m = String(dates[i]).slice(0, 7), v = arr[i];
      if (!cur || cur.m !== m) { cur = { m: m, t: 0, n: 0, i0: i, i1: i }; out.push(cur); }
      cur.i1 = i;
      if (isNum(v)) { cur.t += v; cur.n++; }
    }
    return out.map(function (c) { return { m: c.m, v: c.n ? c.t / c.n : null, n: c.n, i0: c.i0, i1: c.i1 }; });
  }
  /* where a range starts and ends on a list of dates: all, since a year, or years back from the newest */
  function rangeOf(dates, r) {
    var last = dates.length - 1, i0 = 0, cut;
    if (r === "all") return [0, last];
    if (/^\d{4}$/.test(r)) cut = r + "-01-01";
    else { var m = /^(\d+)y$/.exec(r); if (!m) return [0, last]; var e = String(dates[last]); cut = (+e.slice(0, 4) - (+m[1])) + e.slice(4, 10); }
    while (i0 < last && String(dates[i0]) < cut) i0++;
    return [i0, last];
  }
  /* a card for every security type: latest week, either side, the year's change and a line since the start */
  function cardData(D, key) {
    var out = { key: key, def: seriesDef(key) };
    SIDES.forEach(function (s) {
      var arr = seriesOf(D, key, s[0]), li = lastIndex(arr), yo = yoySeries(arr);
      out[s[0]] = { v: arr[li], week: D.weeks[li], prev: arr[li - 1], yoy: yo[li], first: D.weeks[firstIndex(arr)], arr: arr };
    });
    var cls = (D.classes || []).concat(D.detail || []).filter(function (c) { return c.key === key; })[0];
    out.level = cls && isNum(cls.level) ? cls.level : null;
    return out;
  }
  function chip(n) {
    if (n == null) return "";
    return '<span class="dlf-chip" data-level="' + LEVELS[n][0] + '"><i style="background:' + LEVELS[n][2] + '"></i>' + LEVELS[n][1] + "</span>";
  }
  function sparkSvg(D, c) {
    var W = 260, H = 54, ms = SIDES.map(function (s) { return monthly(D.weeks, c[s[0]].arr); }), f = -1, top = 0;
    ms.forEach(function (m) { m.forEach(function (p, i) { if (isNum(p.v)) { if (f < 0 || i < f) f = f < 0 ? i : Math.min(f, i); top = Math.max(top, p.v); } }); });
    if (f < 0 || !(top > 0)) return "";
    var n = ms[0].length - 1 - f || 1;
    var paths = ms.map(function (m, k) {
      var d = "", pen = false;
      for (var i = f; i < m.length; i++) {
        var v = m[i].v; if (!isNum(v)) { pen = false; continue; }
        var x = (i - f) / n * (W - 2) + 1, y = H - 2 - v / top * (H - 6);
        d += (pen ? "L" : "M") + x.toFixed(1) + " " + y.toFixed(1); pen = true;
      }
      return '<path d="' + d + '" fill="none" stroke="' + SIDES[k][2] + '" stroke-width="1.2" opacity="' + (k ? 0.85 : 1) + '"/>';
    });
    return '<svg class="fv-spark" viewBox="0 0 ' + W + " " + H + '" preserveAspectRatio="none" role="img" aria-label="Monthly averages since ' + esc(month(ms[0][f].m)) + '">' + paths.join("") + "</svg>";
  }
  function cardsHtml(D, on) {
    return SERIES.map(function (s) {
      var c = cardData(D, s.key), side = function (k, name, ink) {
        var x = c[k];
        return '<div class="fv-side"><span class="dlf-sl"><i style="background:' + ink + '"></i>' + name + '</span><b>' + fmtBn(x.v) + "</b>" +
          '<em style="color:' + (isNum(x.yoy) ? (x.yoy > 0 ? UP : DOWN) : INK.dim) + '">' + (isNum(x.yoy) ? fmtPct(x.yoy, true) + " on a year" : "") + "</em></div>";
      };
      return '<button type="button" class="fv-card' + (s.key === on ? " on" : "") + '" data-fvpick="' + s.key + '" aria-pressed="' + (s.key === on) + '">' +
        '<span class="fv-ct">' + esc(s.short) + " " + chip(c.level) + "</span>" +
        side("deliver", "Deliver", SIDES[0][2]) + side("receive", "Receive", SIDES[1][2]) + sparkSvg(D, c) +
        '<span class="fv-cs">' + esc("since " + month(String(c.deliver.first).slice(0, 7))) + (s.note ? " · " + esc(s.note) : "") + "</span></button>";
    }).join("");
  }

  /* ----------------------------------------------------------------------------------------------- the axes */
  function niceStep(span, most) {
    var raw = span / most, p = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), k = raw / p;
    return (k <= 1 ? 1 : k <= 2 ? 2 : k <= 2.5 ? 2.5 : k <= 5 ? 5 : 10) * p;
  }
  /* an axis from zero, or from the lowest value when it can go below zero: {min, max, ticks} */
  function axis(values, log) {
    var v = values.filter(function (x) { return isNum(x) && (!log || x > 0); }), lo, hi, ticks = [], t, step;
    if (!v.length) return { log: !!log, min: log ? 1 : 0, max: 1, ticks: [] };
    hi = Math.max.apply(null, v); lo = Math.min.apply(null, v);
    if (log) {
      lo = Math.pow(10, Math.floor(Math.log(Math.max(lo, 1e-9)) / Math.LN10));
      var p10 = Math.pow(10, Math.floor(Math.log(hi) / Math.LN10)), top = [1, 2, 5, 10].filter(function (k) { return k * p10 >= hi; })[0] || 10;
      hi = top * p10; if (hi <= lo) hi = lo * 10;
      for (t = lo; t <= hi * 1.0001; t *= 10) { ticks.push(t); if (hi / lo <= 1000 && t * 3 < hi) ticks.push(t * 3); }
      ticks.sort(function (a, b) { return a - b; });
      return { log: true, min: lo, max: hi, ticks: ticks };
    }
    lo = Math.min(0, lo); if (hi <= lo) hi = lo + 1;
    step = niceStep(hi - lo, 5);
    lo = Math.floor(lo / step) * step; hi = Math.ceil(hi / step) * step;
    for (t = lo; t <= hi + step / 2; t += step) ticks.push(+t.toFixed(10));
    return { log: false, min: lo, max: hi, ticks: ticks };
  }
  function yOf(ax, top, h) {
    return function (v) {
      if (!isNum(v)) return null;
      var f = ax.log ? (Math.log(Math.max(v, ax.min)) - Math.log(ax.min)) / (Math.log(ax.max) - Math.log(ax.min)) : (v - ax.min) / (ax.max - ax.min);
      return top + h - f * h;
    };
  }
  /* years under a time axis, thinned to fit */
  function yearLabels(dates, i0, i1, xOf, room) {
    var out = [], lastX = -1e9, y0 = +String(dates[i0]).slice(0, 4), y1 = +String(dates[i1]).slice(0, 4), span = y1 - y0 + 1;
    var step = span <= 12 ? 1 : span <= 24 ? 2 : span <= 60 ? 5 : 10;
    for (var i = i0 + 1; i <= i1; i++) {
      var y = +String(dates[i]).slice(0, 4);
      if (y !== +String(dates[i - 1]).slice(0, 4) && y % step === 0) { var x = xOf(i); if (x - lastX >= room) { out.push([x, String(y)]); lastX = x; } }
    }
    if (!out.length || span <= 2) {
      out = []; lastX = -1e9;
      for (var j = i0; j <= i1; j++) {
        var m = String(dates[j]).slice(0, 7);
        if (j === i0 || m !== String(dates[j - 1]).slice(0, 7)) { var xx = xOf(j); if (xx - lastX >= room) { out.push([xx, MON[+m.slice(5) - 1] + (m.slice(5) === "01" || j === i0 ? " " + m.slice(0, 4) : "")]); lastX = xx; } }
      }
    }
    return out;
  }
  function moneyTick(mn) { var b = mn / 1000; return "$" + (Math.abs(b) >= 1 ? group(b) : String(+b.toFixed(2))) + "bn"; }

  /* ------------------------------------------------------------------- the big chart: either side, whole record
     opt {key, range, log, smooth}. Returns {svg, geo} with geo {i0, i1, xOf, L, R, W} for the hover line. */
  var BW = 1180, BL = 66, BR = 14;
  function bigChart(D, opt) {
    var key = opt.key || "all", lines = SIDES.map(function (s) { var a = seriesOf(D, key, s[0]); return opt.smooth ? avg4(a) : a; });
    var r = rangeOf(D.weeks, opt.range || "all"), f = Math.max(firstIndex(lines[0]), firstIndex(lines[1]));
    var i0 = Math.max(r[0], f), i1 = r[1];
    if (f < 0 || i1 <= i0) return { svg: '<p class="ftd-fine">No weeks in this range for this security type.</p>', geo: null };
    var H = 350, T = 30, Bt = 24, h = H - T - Bt, vals = [];
    lines.forEach(function (a) { for (var i = i0; i <= i1; i++) vals.push(a[i]); });
    var ax = axis(vals, !!opt.log), y = yOf(ax, T, h), xOf = function (i) { return BL + (i - i0) / (i1 - i0) * (BW - BL - BR); };
    var out = ['<svg class="ftd-chart fv-big" viewBox="0 0 ' + BW + " " + H + '" role="img" aria-label="' + esc(seriesDef(key).name + ": fails to deliver and to receive, weekly") + '">'];
    // the named stretches of stress, from the engine's episodes: every one shaded; names on two rows, the largest first, none on top of another
    var rows = [[], []], size = function (e) { var x = (e.series || {})["treasury.deliver"] || {}; return x.top_usd_mn || 0; };
    (D.episodes || []).filter(function (e) { return !(e.to < D.weeks[i0] || e.from > D.weeks[i1]); }).sort(function (a, b) { return size(b) - size(a); }).forEach(function (e) {
      var a = D.weeks.indexOf(e.from), b = D.weeks.indexOf(e.to); if (a < 0) a = i0; if (b < 0) b = i1;
      a = Math.max(a, i0); b = Math.min(b, i1);
      var xa = xOf(a), xb = Math.max(xOf(b), xa + 2), name = SHORT[e.id] || e.name || e.id, cx = (xa + xb) / 2, half = name.length * 3.2 + 4;
      out.push('<rect x="' + xa.toFixed(1) + '" y="' + T + '" width="' + (xb - xa).toFixed(1) + '" height="' + h + '" fill="#e8e2d4" opacity="0.07"/>');
      for (var k = 0; k < rows.length; k++) {
        if (cx - half < BL || cx + half > BW - BR) continue;
        if (rows[k].every(function (r) { return cx + half < r[0] || cx - half > r[1]; })) {
          rows[k].push([cx - half, cx + half]);
          out.push('<text class="dlf-ep" x="' + cx.toFixed(1) + '" y="' + (k ? T - 4 : T - 15) + '" text-anchor="middle">' + esc(name) + "</text>");
          break;
        }
      }
    });
    ax.ticks.forEach(function (t) {
      var yy = y(t); out.push('<line x1="' + BL + '" x2="' + (BW - BR) + '" y1="' + yy.toFixed(1) + '" y2="' + yy.toFixed(1) + '" stroke="' + INK.line + '"/><text class="ftd-ax" x="' + (BL - 6) + '" y="' + (yy + 3.5).toFixed(1) + '" text-anchor="end">' + moneyTick(t) + "</text>");
    });
    yearLabels(D.weeks, i0, i1, xOf, 46).forEach(function (l) { out.push('<text class="ftd-ax" x="' + l[0].toFixed(1) + '" y="' + (H - 6) + '" text-anchor="middle">' + esc(l[1]) + "</text>"); });
    lines.forEach(function (a, k) {
      var d = "", pen = false;
      for (var i = i0; i <= i1; i++) { var yy = y(a[i]); if (yy == null) { pen = false; continue; } d += (pen ? "L" : "M") + xOf(i).toFixed(1) + " " + yy.toFixed(1); pen = true; }
      out.push('<path d="' + d + '" fill="none" stroke="' + SIDES[k][2] + '" stroke-width="' + (i1 - i0 > 600 ? 1.1 : 1.6) + '" stroke-linejoin="round"/>');
    });
    out.push('<line class="fv-cross" x1="0" x2="0" y1="' + T + '" y2="' + (T + h) + '" stroke="' + INK.txt + '" opacity="0"/>');
    out.push("</svg>");
    return { svg: out.join(""), geo: { i0: i0, i1: i1, xOf: xOf, L: BL, R: BR, W: BW, lines: lines } };
  }
  /* the year's change as bars under the big chart, on the same weeks */
  function yoyChart(D, opt, geo) {
    if (!geo) return "";
    var side = opt.yside || "deliver", a = yoySeries(seriesOf(D, opt.key || "all", side)), i0 = geo.i0, i1 = geo.i1, vals = [];
    for (var i = i0; i <= i1; i++) if (isNum(a[i])) vals.push(Math.max(-100, Math.min(400, a[i])));
    if (!vals.length) return '<p class="ftd-fine">Not a year of weeks yet in this range.</p>';
    var H = 150, T = 10, Bt = 20, h = H - T - Bt, ax = axis(vals.concat([0]), false), y = yOf(ax, T, h), xOf = geo.xOf;
    var bw = Math.max(1, (BW - BL - BR) / (i1 - i0 + 1)), zero = y(0);
    var out = ['<svg class="ftd-chart fv-yoy" viewBox="0 0 ' + BW + " " + H + '" role="img" aria-label="Change on a year before, four-week average">'];
    ax.ticks.forEach(function (t) { var yy = y(t); out.push('<line x1="' + BL + '" x2="' + (BW - BR) + '" y1="' + yy.toFixed(1) + '" y2="' + yy.toFixed(1) + '" stroke="' + (t === 0 ? INK.line2 : INK.line) + '"/><text class="ftd-ax" x="' + (BL - 6) + '" y="' + (yy + 3.5).toFixed(1) + '" text-anchor="end">' + (t > 0 ? "+" : t < 0 ? "−" : "") + Math.abs(t) + "%</text>"); });
    var up = "", down = "";
    for (var j = i0; j <= i1; j++) {
      var v = a[j]; if (!isNum(v)) continue; v = Math.max(-100, Math.min(400, v));
      var yy = y(v), x = xOf(j) - bw / 2, r = "M" + x.toFixed(1) + " " + Math.min(yy, zero).toFixed(1) + "h" + bw.toFixed(2) + "v" + Math.abs(zero - yy).toFixed(1) + "h-" + bw.toFixed(2) + "z";
      if (v >= 0) up += r; else down += r;
    }
    out.push('<path d="' + up + '" fill="' + UP + '" opacity="0.85"/><path d="' + down + '" fill="' + DOWN + '" opacity="0.85"/>');
    yearLabels(D.weeks, i0, i1, xOf, 46).forEach(function (l) { out.push('<text class="ftd-ax" x="' + l[0].toFixed(1) + '" y="' + (H - 5) + '" text-anchor="middle">' + esc(l[1]) + "</text>"); });
    out.push('<line class="fv-cross" x1="0" x2="0" y1="' + T + '" y2="' + (T + h) + '" stroke="' + INK.txt + '" opacity="0"/></svg>');
    return out.join("");
  }
  function readWeek(D, key, i) {
    var w = D.weeks[i], parts = SIDES.map(function (s) {
      var a = seriesOf(D, key, s[0]), yo = yoySeries(a)[i];
      return '<span><i style="background:' + s[2] + '"></i>' + s[1] + " <b>" + fmtBn(a[i]) + "</b>" + (isNum(yo) ? " (" + fmtPct(yo, true) + " on a year, 4-week average)" : "") + "</span>";
    });
    var ep = (D.episodes || []).filter(function (e) { return w >= e.from && w <= e.to; })[0];
    return "<b>Week to " + day(w) + "</b>" + parts.join("") + (ep ? "<em>" + esc(ep.name) + "</em>" : "");
  }

  /* --------------------------------------------------------------------------- the mix of security types by month */
  function mixData(D, set, side) {
    var def = MIX[set] || MIX["1990"], cols = def.parts.map(function (p) { return monthly(D.weeks, (D.cols || {})[p[0] + "." + side] || []); });
    var from = set === "2013" ? "2013-04" : "1990-07";
    return cols[0].map(function (m, i) {
      return { m: m.m, v: cols.map(function (c) { return isNum(c[i].v) ? c[i].v : 0; }) };
    }).filter(function (r) { return r.m >= from && r.v.some(function (v) { return v > 0; }); });
  }
  function mixChart(D, opt) {
    var set = opt.set || "1990", def = MIX[set], rows = mixData(D, set, opt.side || "deliver"), share = opt.mode === "share";
    if (rows.length < 2) return { svg: "", rows: rows };
    var W = BW, H = 300, L = BL, R = BR, T = 10, Bt = 22, h = H - T - Bt, n = rows.length - 1, xOf = function (i) { return L + i / n * (W - L - R); };
    var tops = rows.map(function (r) { return r.v.reduce(function (a, b) { return a + b; }, 0); }), ax = share ? { min: 0, max: 100, ticks: [0, 25, 50, 75, 100] } : axis(tops, false), y = yOf(ax, T, h);
    var out = ['<svg class="ftd-chart fv-mix" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(def.name) + ', month averages, stacked">'];
    ax.ticks.forEach(function (t) { var yy = y(t); out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + yy.toFixed(1) + '" y2="' + yy.toFixed(1) + '" stroke="' + INK.line + '"/><text class="ftd-ax" x="' + (L - 6) + '" y="' + (yy + 3.5).toFixed(1) + '" text-anchor="end">' + (share ? t + "%" : moneyTick(t)) + "</text>"); });
    var base = rows.map(function () { return 0; });
    def.parts.forEach(function (p, k) {
      var upper = rows.map(function (r, i) { var v = r.v[k]; return base[i] + (share ? (tops[i] > 0 ? v / tops[i] * 100 : 0) : v); });
      var d = "M" + xOf(0).toFixed(1) + " " + y(upper[0]).toFixed(1);
      for (var i = 1; i <= n; i++) d += "L" + xOf(i).toFixed(1) + " " + y(upper[i]).toFixed(1);
      for (var j = n; j >= 0; j--) d += "L" + xOf(j).toFixed(1) + " " + y(base[j]).toFixed(1);
      out.push('<path d="' + d + 'Z" fill="' + p[2] + '" opacity="0.88"/>');
      base = upper;
    });
    yearLabels(rows.map(function (r) { return r.m + "-01"; }), 0, n, xOf, 46).forEach(function (l) { out.push('<text class="ftd-ax" x="' + l[0].toFixed(1) + '" y="' + (H - 6) + '" text-anchor="middle">' + esc(l[1]) + "</text>"); });
    out.push('<line class="fv-cross" x1="0" x2="0" y1="' + T + '" y2="' + (T + h) + '" stroke="' + INK.txt + '" opacity="0"/></svg>');
    return { svg: out.join(""), rows: rows, geo: { i0: 0, i1: n, xOf: xOf, L: L, R: R, W: W } };
  }
  function readMix(set, rows, i) {
    var r = rows[i]; if (!r) return "";
    var tot = r.v.reduce(function (a, b) { return a + b; }, 0);
    return "<b>" + month(r.m) + "</b><span>Total <b>" + fmtBn(tot) + "</b></span>" + MIX[set].parts.map(function (p, k) {
      return '<span><i style="background:' + p[2] + '"></i>' + esc(p[1]) + " <b>" + fmtBn(r.v[k]) + "</b> " + (tot > 0 ? fmtPct(r.v[k] / tot * 100) : "") + "</span>";
    }).join("");
  }

  /* --------------------------------------------------------------------------------- the year by month heat map
     rows: [{year, cells: [{m, v, x}]}], newest year first. mode "size": shade by the month's place in the series'
     own record (its percentile); mode "yoy": the change on the same month a year before. */
  function heatRows(dates, arr, mode) {
    var ms = monthly(dates, arr).filter(function (m) { return isNum(m.v); }), byM = {};
    ms.forEach(function (m) { byM[m.m] = m.v; });
    var sorted = ms.map(function (m) { return m.v; }).sort(function (a, b) { return a - b; });
    var pct = function (v) { var lo = 0, hi = sorted.length; while (lo < hi) { var mid = (lo + hi) >> 1; if (sorted[mid] < v) lo = mid + 1; else hi = mid; } return sorted.length > 1 ? lo / (sorted.length - 1) * 100 : 50; };
    var years = {}, out = [];
    ms.forEach(function (m) {
      var y = m.m.slice(0, 4), prev = byM[(+y - 1) + m.m.slice(4)];
      (years[y] = years[y] || {})[+m.m.slice(5) - 1] = { m: m.m, v: m.v, p: pct(m.v), yoy: isNum(prev) && prev > 0 ? (m.v / prev - 1) * 100 : null };
    });
    Object.keys(years).sort().reverse().forEach(function (y) { var c = []; for (var i = 0; i < 12; i++) c.push(years[y][i] || null); out.push({ year: y, cells: c }); });
    return out;
  }
  function mixInk(a, b, t) {
    var p = function (h, k) { return parseInt(h.slice(1 + 2 * k, 3 + 2 * k), 16); };
    return "#" + [0, 1, 2].map(function (k) { var v = Math.round(p(a, k) + (p(b, k) - p(a, k)) * t); return (v < 16 ? "0" : "") + v.toString(16); }).join("");
  }
  function inkText(hex) {
    var p = function (k) { var v = parseInt(String(hex).slice(1 + 2 * k, 3 + 2 * k), 16) / 255; return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4); };
    var L = 0.2126 * p(0) + 0.7152 * p(1) + 0.0722 * p(2);
    return L > 0.18 ? "#12110C" : INK.txt;
  }
  function heatInk(cell, mode) {
    if (!cell) return null;
    if (mode === "yoy") {
      if (!isNum(cell.yoy)) return INK.line;
      var t = Math.max(-1, Math.min(1, cell.yoy >= 0 ? cell.yoy / 100 : cell.yoy / 50));
      return t >= 0 ? mixInk("#1d1a14", UP, t) : mixInk("#1d1a14", DOWN, -t);
    }
    return mixInk("#1d1a14", INK.acc, Math.pow(cell.p / 100, 1.4));
  }
  function heatTable(rows, mode, fmt, label) {
    var head = '<tr><th class="l">' + esc(label || "Year") + "</th>" + MON.map(function (m) { return "<th>" + m + "</th>"; }).join("") + "</tr>";
    var body = rows.map(function (r) {
      return '<tr><th class="l">' + r.year + "</th>" + r.cells.map(function (c) {
        if (!c) return '<td class="fv-hc fv-none"></td>';
        var ink = heatInk(c, mode);
        var tip = month(c.m) + ": " + fmt(c.v) + (isNum(c.yoy) ? ", " + fmtPct(c.yoy, true) + " on a year" : "") + ", higher than " + Math.round(c.p) + "% of months";
        return '<td class="fv-hc" style="background:' + ink + ";color:" + inkText(ink) + '" title="' + esc(tip) + '">' + (mode === "yoy" ? (isNum(c.yoy) ? fmtPct(c.yoy, true) : "") : fmt(c.v, true)) + "</td>";
      }).join("") + "</tr>";
    }).join("");
    return '<table class="fv-heat"><thead>' + head + "</thead><tbody>" + body + "</tbody></table>";
  }
  function shortBn(mn, bare) { if (!isNum(mn)) return "–"; var b = mn / 1000; return (bare ? "" : "$") + (b >= 100 ? group(b) : b >= 10 ? b.toFixed(0) : b.toFixed(1)) + (bare ? "" : "bn"); }

  /* -------------------------------------------------------------- the SEC's record: a year by month alarm map */
  function stressRows(H, key) {
    var m = (H.measured || {})[key]; if (!m) return [];
    var lv = String(m.level || ""), years = {}, out = [];
    H.dates.forEach(function (d, i) {
      var ch = lv.charAt(i), x = m.x[i]; if (!/[0-3]/.test(ch) && !isNum(x)) return;
      var y = d.slice(0, 4), mo = +d.slice(5, 7) - 1, c = (years[y] = years[y] || [])[mo] || (years[y][mo] = { m: d.slice(0, 7), level: null, x: null, top: null });
      if (/[0-3]/.test(ch) && (c.level == null || +ch > c.level)) c.level = +ch;
      if (isNum(x) && (c.x == null || x > c.x)) { c.x = x; c.top = d; }
    });
    Object.keys(years).sort().reverse().forEach(function (y) { var c = []; for (var i = 0; i < 12; i++) c.push(years[y][i] || null); out.push({ year: y, cells: c }); });
    return out;
  }
  function stressTable(rows) {
    var head = '<tr><th class="l">Year</th>' + MON.map(function (m) { return "<th>" + m + "</th>"; }).join("") + "</tr>";
    return '<table class="fv-heat"><thead>' + head + "</thead><tbody>" + rows.map(function (r) {
      return '<tr><th class="l">' + r.year + "</th>" + r.cells.map(function (c) {
        if (!c || (c.level == null && c.x == null)) return '<td class="fv-hc fv-none"></td>';
        var lv = c.level == null ? 0 : c.level, ink = lv > 0 ? LEVELS[lv][2] : mixInk("#1d1a14", "#4a463a", Math.max(0, Math.min(1, ((c.x || 0) - 0.6) / 0.65)));
        var tip = month(c.m) + ": " + LEVELS[lv][1] + (isNum(c.x) ? ", up to " + c.x.toFixed(2) + "× normal on " + day(c.top) : "");
        return '<td class="fv-hc" style="background:' + ink + ";color:" + inkText(ink) + '" title="' + esc(tip) + '">' + (isNum(c.x) ? c.x.toFixed(2) : "") + "</td>";
      }).join("") + "</tr>";
    }).join("") + "</tbody></table>";
  }
  /* the month level (the engine's own, or the month's mean for dollars) and its change on a year before */
  function stressMonths(H, key) {
    var src = (H.avg || {})[key] || (H.cols || {})[key] || [];
    var ms = monthly(H.dates, src).map(function (m) {
      // the month level is the engine's level on the month's last date (a rolling level); dollars have no level: the mean
      var v = (H.avg || {})[key] ? src[m.i1] : m.v;
      return { m: m.m, v: isNum(v) ? v : null };
    }).filter(function (m) { return isNum(m.v); });
    var byM = {}; ms.forEach(function (m) { byM[m.m] = m.v; });
    ms.forEach(function (m) { var p = byM[(+m.m.slice(0, 4) - 1) + m.m.slice(4)]; m.yoy = isNum(p) && p > 0 ? (m.v / p - 1) * 100 : null; });
    return ms;
  }
  function stressChart(ms, unit) {
    if (ms.length < 13) return { svg: "", geo: null };
    var W = BW, L = BL, R = BR, n = ms.length - 1, xOf = function (i) { return L + i / n * (W - L - R); };
    var H = 330, T1 = 10, h1 = 170, T2 = T1 + h1 + 26, h2 = 100, ax1 = axis(ms.map(function (m) { return m.v; }), false), y1 = yOf(ax1, T1, h1);
    var yv = ms.map(function (m) { return isNum(m.yoy) ? Math.max(-100, Math.min(300, m.yoy)) : null; }), ax2 = axis(yv.filter(isNum).concat([0]), false), y2 = yOf(ax2, T2, h2);
    var fmtV = unit === "usd" ? fmtUsd : function (v) { return group(v); };
    var out = ['<svg class="ftd-chart fv-stress" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Month level and its change on a year before">'];
    ax1.ticks.forEach(function (t) { var yy = y1(t); out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + yy.toFixed(1) + '" y2="' + yy.toFixed(1) + '" stroke="' + INK.line + '"/><text class="ftd-ax" x="' + (L - 6) + '" y="' + (yy + 3.5).toFixed(1) + '" text-anchor="end">' + esc(fmtV(t)) + "</text>"); });
    var d = "", pen = false;
    ms.forEach(function (m, i) { var yy = y1(m.v); d += (pen ? "L" : "M") + xOf(i).toFixed(1) + " " + yy.toFixed(1); pen = true; });
    out.push('<path d="' + d + '" fill="none" stroke="' + INK.acc + '" stroke-width="1.6"/>');
    out.push('<text class="ftd-ax" x="' + L + '" y="' + (T2 - 8) + '">Change on the same month a year before</text>');
    ax2.ticks.forEach(function (t) { var yy = y2(t); out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + yy.toFixed(1) + '" y2="' + yy.toFixed(1) + '" stroke="' + (t === 0 ? INK.line2 : INK.line) + '"/><text class="ftd-ax" x="' + (L - 6) + '" y="' + (yy + 3.5).toFixed(1) + '" text-anchor="end">' + (t > 0 ? "+" : t < 0 ? "−" : "") + Math.abs(t) + "%</text>"); });
    var bw = Math.max(1.5, (W - L - R) / (n + 1) - 0.6), z = y2(0), up = "", down = "";
    yv.forEach(function (v, i) { if (!isNum(v)) return; var yy = y2(v), x = xOf(i) - bw / 2, r = "M" + x.toFixed(1) + " " + Math.min(yy, z).toFixed(1) + "h" + bw.toFixed(2) + "v" + Math.abs(z - yy).toFixed(1) + "h-" + bw.toFixed(2) + "z"; if (v >= 0) up += r; else down += r; });
    out.push('<path d="' + up + '" fill="' + UP + '" opacity="0.85"/><path d="' + down + '" fill="' + DOWN + '" opacity="0.85"/>');
    yearLabels(ms.map(function (m) { return m.m + "-01"; }), 0, n, xOf, 46).forEach(function (l) { out.push('<text class="ftd-ax" x="' + l[0].toFixed(1) + '" y="' + (H - 6) + '" text-anchor="middle">' + esc(l[1]) + "</text>"); });
    out.push('<line class="fv-cross" x1="0" x2="0" y1="' + T1 + '" y2="' + (T2 + h2) + '" stroke="' + INK.txt + '" opacity="0"/></svg>');
    return { svg: out.join(""), geo: { i0: 0, i1: n, xOf: xOf, L: L, R: R, W: W } };
  }

  /* ------------------------------------------------------------------------- the desk: class mix, largest fails */
  function classShares(F) {
    var t = (F && F.totals) || {}, bc = t.by_class || {}, dates = F.dates || [];
    return dates.map(function (d, i) {
      var parts = CLASSES.map(function (c) { return isNum((bc[c] || [])[i]) ? bc[c][i] : 0; }), tot = parts.reduce(function (a, b) { return a + b; }, 0);
      return { d: d, parts: parts, tot: tot };
    }).filter(function (r) { return r.tot > 0; });
  }
  function classChart(rows) {
    if (!rows.length) return { svg: "", geo: null };
    var W = BW, L = 44, R = BR, H = 220, T = 8, Bt = 22, h = H - T - Bt, n = rows.length, bw = (W - L - R) / n, xOf = function (i) { return L + (i + 0.5) * bw; };
    var out = ['<svg class="ftd-chart fv-cls" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Share of each class in the dollars failing, by settlement date">'];
    [0, 25, 50, 75, 100].forEach(function (t) { var yy = T + h - t / 100 * h; out.push('<text class="ftd-ax" x="' + (L - 6) + '" y="' + (yy + 3.5).toFixed(1) + '" text-anchor="end">' + t + "%</text>"); });
    rows.forEach(function (r, i) {
      var base = 0;
      r.parts.forEach(function (v, k) {
        if (!(v > 0)) return; var hh = v / r.tot * h;
        out.push('<rect x="' + (L + i * bw + 0.3).toFixed(1) + '" y="' + (T + h - base - hh).toFixed(1) + '" width="' + Math.max(0.6, bw - 0.6).toFixed(2) + '" height="' + hh.toFixed(1) + '" fill="' + CLASS_INK[CLASSES[k]] + '"/>');
        base += hh;
      });
    });
    var last = -1e9;
    rows.forEach(function (r, i) { var m = r.d.slice(0, 7); if ((i === 0 || m !== rows[i - 1].d.slice(0, 7)) && xOf(i) - last > 60) { out.push('<text class="ftd-ax" x="' + xOf(i).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="middle">' + MON[+m.slice(5) - 1] + (m.slice(5) === "01" || i === 0 ? " " + m.slice(0, 4) : "") + "</text>"); last = xOf(i); } });
    out.push('<line class="fv-cross" x1="0" x2="0" y1="' + T + '" y2="' + (T + h) + '" stroke="' + INK.txt + '" opacity="0"/></svg>');
    return { svg: out.join(""), geo: { i0: 0, i1: n - 1, xOf: xOf, L: L, R: R, W: W, band: true } };
  }
  function readClass(rows, i) {
    var r = rows[i]; if (!r) return "";
    return "<b>" + day(r.d) + "</b><span>All <b>" + fmtUsd(r.tot) + "</b></span>" + CLASSES.map(function (c, k) {
      return r.parts[k] > 0 ? '<span><i style="background:' + CLASS_INK[c] + '"></i>' + esc(c) + " <b>" + fmtPct(r.parts[k] / r.tot * 100) + "</b> " + fmtUsd(r.parts[k]) + "</span>" : "";
    }).join("");
  }
  /* a board as bars: S&P 500 index funds first, then the rest by the board's measure */
  /* the S&P 500 index funds on the latest settlement date, from the whole table (rows as objects; only those with a balance) */
  function spFromTable(table) {
    var cols = (table && table.cols) || [], out = [];
    ((table && table.rows) || []).forEach(function (r) {
      if (!Array.isArray(r) || SP500_FUNDS.indexOf(r[0]) < 0) return;
      var o = {}; for (var i = 0; i < cols.length; i++) if (r[i] != null) o[cols[i]] = r[i];
      if (o.sh > 0) out.push(o);
    });
    return out;
  }
  function boardRows(F, board, most, sp) {
    var b = BOARDS.filter(function (x) { return x[0] === board; })[0] || BOARDS[0], rows = (((F || {}).boards || {})[b[0]] || []).slice();
    (sp || []).forEach(function (r) { if (!rows.some(function (x) { return x.s === r.s; })) rows.push(r); });
    rows = rows.filter(function (r) { return isNum(r[b[2]]); });
    var pinned = rows.filter(function (r) { return SP500_FUNDS.indexOf(r.s) >= 0; }).sort(function (a, c) { return SP500_FUNDS.indexOf(a.s) - SP500_FUNDS.indexOf(c.s); });
    var rest = rows.filter(function (r) { return SP500_FUNDS.indexOf(r.s) < 0; }).sort(function (a, c) { return c[b[2]] - a[b[2]]; });
    return { def: b, rows: pinned.concat(rest).slice(0, most || 20), pinned: pinned.length };
  }
  function fmtMeasure(v, kind) { return kind === "usd" ? fmtUsd(v) : kind === "pct" ? fmtPct(v) : kind === "days" ? (isNum(v) ? (v >= 10 ? v.toFixed(0) : v.toFixed(2)) + " days" : "–") : String(v); }
  function barsHtml(F, board, sp) {
    var br = boardRows(F, board, 20, sp), kind = br.def[3], key = br.def[2];
    if (!br.rows.length) return '<p class="ftd-fine">This board is empty on the latest settlement date.</p>';
    var top = Math.max.apply(null, br.rows.map(function (r) { return Math.abs(r[key]); })) || 1;
    return '<div class="fv-bars">' + br.rows.map(function (r, i) {
      var w = Math.max(0.5, Math.abs(r[key]) / top * 100), sp = SP500_FUNDS.indexOf(r.s) >= 0;
      return '<div class="fv-bar' + (sp ? " fv-sp" : "") + (i === br.pinned - 1 ? " fv-pinend" : "") + '"><button type="button" class="ftd-link" data-sym="' + esc(r.s) + '">' + esc(r.s) + "</button>" +
        '<span class="fv-bn" title="' + esc(r.n || "") + '">' + esc(r.n || "") + (sp ? ' <em class="fv-tag">S&amp;P 500 fund</em>' : "") + "</span>" +
        '<span class="fv-bt"><i style="width:' + w.toFixed(1) + "%;background:" + (CLASS_INK[r.k] || INK.dim) + '"></i></span><b>' + esc(fmtMeasure(r[key], kind)) + "</b></div>";
    }).join("") + "</div>";
  }

  /* ------------------------------------------------------------------------------------------------ the page */
  function mount(win, opt) {
    opt = opt || {};
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var S = { key: "all", range: "all", log: false, smooth: false, yside: "deliver", set: "1990", mside: "deliver", mmode: "usd", hkey: "all", hside: "deliver", hmode: "size", skey: "n10k", board: "largest_usd", D: null, H: null, F: null, geo: {} };
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    /* a chart wider than a phone scrolls sideways: open it on its newest end, and keep the year-change strip under the big chart in step */
    function toEnd(id) { var el = $(id); if (el && el.scrollWidth > el.clientWidth + 4) el.scrollLeft = el.scrollWidth; }
    function seg(id, items, on, attr) {
      var el = $(id); if (!el) return;
      el.innerHTML = items.map(function (it) { return '<button type="button" data-fv' + attr + '="' + esc(it[0]) + '"' + (String(it[0]) === String(on) ? ' class="on"' : "") + ">" + esc(it[1]) + "</button>"; }).join("");
    }
    function legend(id, items) { var el = $(id); if (el) el.innerHTML = items.map(function (it) { return '<span class="dlf-sl"><i style="background:' + it[1] + '"></i>' + esc(it[0]) + "</span>"; }).join(""); }
    function drawCards() { var el = $("fv-cards"); if (el && S.D) el.innerHTML = cardsHtml(S.D, S.key); }
    function drawBig() {
      if (!S.D) return;
      var def = seriesDef(S.key);
      if ($("fv-pd-title")) $("fv-pd-title").textContent = def.name;
      seg("fv-pick", SERIES.map(function (s) { return [s.key, s.short]; }), S.key, "pick");
      seg("fv-range", RANGES, S.range, "range");
      seg("fv-scale", [["even", "Even"], ["log", "Proportional"]], S.log ? "log" : "even", "scale");
      seg("fv-smooth", [["week", "Weekly"], ["avg", "4-week average"]], S.smooth ? "avg" : "week", "smooth");
      seg("fv-yside", [["deliver", "Year change: deliver"], ["receive", "Year change: receive"]], S.yside, "yside");
      legend("fv-legend", SIDES.map(function (s) { return [s[1], s[2]]; }).concat([["Named stress", "rgba(232,226,212,.25)"]]));
      var b = bigChart(S.D, S);
      $("fv-big").innerHTML = b.svg; S.geo.big = b.geo;
      $("fv-yoy").innerHTML = yoyChart(S.D, S, b.geo); S.geo.yoy = b.geo; toEnd("fv-big"); toEnd("fv-yoy");
      $("fv-big-read").innerHTML = b.geo ? readWeek(S.D, S.key, b.geo.i1) : "";
    }
    function drawMix() {
      if (!S.D) return;
      seg("fv-mset", [["1990", MIX["1990"].name], ["2013", MIX["2013"].name]], S.set, "mset");
      seg("fv-mside", [["deliver", "To deliver"], ["receive", "To receive"]], S.mside, "mside");
      seg("fv-mmode", [["usd", "Dollars"], ["share", "Share"]], S.mmode, "mmode");
      legend("fv-mlegend", MIX[S.set].parts.map(function (p) { return [p[1], p[2]]; }));
      var c = mixChart(S.D, { set: S.set, side: S.mside, mode: S.mmode });
      $("fv-mix").innerHTML = c.svg; S.geo.mix = c.geo; S.mixRows = c.rows; toEnd("fv-mix");
      $("fv-mix-read").innerHTML = c.rows && c.rows.length ? readMix(S.set, c.rows, c.rows.length - 1) : "";
    }
    function drawHeat() {
      if (!S.D) return;
      seg("fv-hkey", SERIES.map(function (s) { return [s.key, s.short]; }), S.hkey, "hkey");
      seg("fv-hside", [["deliver", "To deliver"], ["receive", "To receive"]], S.hside, "hside");
      seg("fv-hmode", [["size", "Size"], ["yoy", "Change on a year"]], S.hmode, "hmode");
      var rows = heatRows(S.D.weeks, seriesOf(S.D, S.hkey, S.hside), S.hmode);
      $("fv-heat").innerHTML = rows.length ? heatTable(rows, S.hmode, function (v, bare) { return bare ? shortBn(v, true) : fmtBn(v); }) : "";
      $("fv-heat-note").textContent = S.hmode === "yoy"
        ? "Each month's average against the same month a year before: green fewer fails, red more (full red at double). Hover a month for its figures."
        : "Each month's average for " + seriesDef(S.hkey).short + " (" + (S.hside === "deliver" ? "fails to deliver" : "fails to receive") + "), in billions of dollars, shaded by its place in this series' whole record: the brighter, the higher. Hover a month for its figures.";
    }
    function drawStress() {
      if (!S.H) return;
      var keys = (S.H.series || []).filter(function (s) { return (S.H.measured || {})[s.key]; });
      seg("fv-skey", keys.map(function (s) { return [s.key, s.name]; }), S.skey, "skey");
      legend("fv-slegend", LEVELS.map(function (l) { return [l[1], l[2]]; }));
      $("fv-sheat").innerHTML = stressTable(stressRows(S.H, S.skey));
      var def = keys.filter(function (s) { return s.key === S.skey; })[0] || {}, ms = stressMonths(S.H, S.skey), c = stressChart(ms, def.unit === "usd" ? "usd" : "n");
      $("fv-schart").innerHTML = c.svg; S.geo.stress = c.geo; S.stressMonths = ms; toEnd("fv-schart");
      $("fv-schart-read").innerHTML = ms.length ? readStress(ms, ms.length - 1, def) : "";
    }
    function readStress(ms, i, def) {
      var m = ms[i]; if (!m) return "";
      return "<b>" + month(m.m) + "</b><span>" + esc(def.name || "") + " <b>" + (def.unit === "usd" ? fmtUsd(m.v) : group(m.v)) + "</b></span>" + (isNum(m.yoy) ? '<span style="color:' + (m.yoy > 0 ? UP : DOWN) + '">' + fmtPct(m.yoy, true) + " on a year</span>" : "");
    }
    function drawDesk() {
      if (!S.F) return;
      S.clsRows = classShares(S.F);
      legend("fv-clegend", CLASSES.filter(function (c) { return S.clsRows.some(function (r) { return r.parts[CLASSES.indexOf(c)] > 0; }); }).map(function (c) { return [c, CLASS_INK[c]]; }));
      var c = classChart(S.clsRows); $("fv-cls").innerHTML = c.svg; S.geo.cls = c.geo; toEnd("fv-cls");
      $("fv-cls-read").innerHTML = S.clsRows.length ? readClass(S.clsRows, S.clsRows.length - 1) : "";
      drawBars();
    }
    function drawBars() {
      if (!S.F) return;
      seg("fv-board", BOARDS.map(function (b) { return [b[0], b[1]]; }), S.board, "board");
      legend("fv-blegend", CLASSES.map(function (c) { return [c, CLASS_INK[c]]; }));
      $("fv-bars").innerHTML = barsHtml(S.F, S.board, S.sp);
      if (!S.spP) S.spP = get(((S.F.table || {}).key) || "data/fails-to-deliver/table.json").then(function (t) { S.sp = spFromTable(t); if (S.sp.length) drawBars(); }).catch(function () { S.sp = []; });
    }
    // hover: one handler for every chart that keeps a geo
    var HOVER = { big: ["fv-big", "fv-big-read"], yoy: ["fv-yoy", "fv-big-read"], mix: ["fv-mix", "fv-mix-read"], stress: ["fv-schart", "fv-schart-read"], cls: ["fv-cls", "fv-cls-read"] };
    function move(ev) {
      var t = ev.target; if (!t || !t.closest) return;
      Object.keys(HOVER).forEach(function (k) {
        var host = $(HOVER[k][0]), geo = S.geo[k]; if (!host || !geo || !host.contains(t)) return;
        var svg = host.querySelector("svg"); if (!svg) return;
        var box = svg.getBoundingClientRect(); if (!box.width) return;
        var x = (ev.clientX - box.left) / box.width * geo.W, n = geo.i1 - geo.i0;
        var i = geo.band ? Math.floor((x - geo.L) / ((geo.W - geo.L - geo.R) / (n + 1))) : Math.round(geo.i0 + (x - geo.L) / (geo.W - geo.L - geo.R) * n);
        i = Math.max(geo.i0, Math.min(geo.i1, i));
        Array.prototype.forEach.call(doc.querySelectorAll("#" + HOVER[k][0] + " .fv-cross" + (k === "big" || k === "yoy" ? ",#fv-big .fv-cross,#fv-yoy .fv-cross" : "")), function (l) { var cx = geo.xOf(i).toFixed(1); l.setAttribute("x1", cx); l.setAttribute("x2", cx); l.setAttribute("opacity", "0.5"); });
        var read = $(HOVER[k][1]);
        if (k === "big" || k === "yoy") read.innerHTML = readWeek(S.D, S.key, i);
        else if (k === "mix") read.innerHTML = readMix(S.set, S.mixRows, i);
        else if (k === "stress") read.innerHTML = readStress(S.stressMonths, i, (S.H.series || []).filter(function (s) { return s.key === S.skey; })[0] || {});
        else if (k === "cls") read.innerHTML = readClass(S.clsRows, i);
      });
    }
    doc.addEventListener("pointermove", move);
    (function () {
      var a = $("fv-big"), b = $("fv-yoy"), busy = false;
      if (!a || !b || !a.addEventListener) return;
      var link = function (from, to) { from.addEventListener("scroll", function () { if (busy) return; busy = true; to.scrollLeft = from.scrollLeft; busy = false; }, { passive: true }); };
      link(a, b); link(b, a);
    })();
    doc.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target.closest("button") : null; if (!t) return;
      var d = t.dataset || {};
      if (d.fvpick) { S.key = d.fvpick; S.hkey = d.fvpick; drawCards(); drawBig(); drawHeat(); if (t.classList.contains("fv-card")) { var sec = $("s-fv-pdchart"); if (sec && sec.scrollIntoView) sec.scrollIntoView({ block: "start", behavior: "smooth" }); } }
      else if (d.fvrange) { S.range = d.fvrange; drawBig(); }
      else if (d.fvscale) { S.log = d.fvscale === "log"; drawBig(); }
      else if (d.fvsmooth) { S.smooth = d.fvsmooth === "avg"; drawBig(); }
      else if (d.fvyside) { S.yside = d.fvyside; drawBig(); }
      else if (d.fvmset) { S.set = d.fvmset; drawMix(); }
      else if (d.fvmside) { S.mside = d.fvmside; drawMix(); }
      else if (d.fvmmode) { S.mmode = d.fvmmode; drawMix(); }
      else if (d.fvhkey) { S.hkey = d.fvhkey; drawHeat(); }
      else if (d.fvhside) { S.hside = d.fvhside; drawHeat(); }
      else if (d.fvhmode) { S.hmode = d.fvhmode; drawHeat(); }
      else if (d.fvskey) { S.skey = d.fvskey; drawStress(); }
      else if (d.fvboard) { S.board = d.fvboard; drawBars(); }
    });
    var dealersP = (opt.dealers ? Promise.resolve(opt.dealers) : get(DEALERS));
    var started = dealersP.then(function (D) {
      if (!D || !(D.weeks || []).length || !D.cols) throw new Error("no weeks");
      S.D = D;
      var st = $("fv-pd-status"); if (st) { st.hidden = false; st.innerHTML = "Week to <b>" + day(D.as_of) + "</b> · " + group(D.weeks.length) + " weeks since " + day(D.weeks[0]) + " · source: the New York Fed's Primary Dealer Statistics (form FR 2004), as the OFR also charts them"; }
      drawCards(); drawBig(); drawMix(); drawHeat(); return S;
    }).catch(function (e) {
      var st = $("fv-pd-status"); if (st) { st.hidden = false; st.textContent = "The New York Fed's dealer figures could not be read (" + (e && e.message ? e.message : "no answer") + "). Nothing is shown rather than something stale."; }
      return S;
    });
    return {
      state: S, started: started, dealersP: dealersP.catch(function () { return null; }),
      history: function (H) { if (H && H.dates && H.measured) { S.H = H; drawStress(); } },
      desk: function (F) { if (F && F.dates) { S.F = F; drawDesk(); } }
    };
  }

  return { mount: mount, KEY: DEALERS, SERIES: SERIES, MIX: MIX, SIDES: SIDES, LEVELS: LEVELS, BOARDS: BOARDS, SP500_FUNDS: SP500_FUNDS, spFromTable: spFromTable, RANGES: RANGES,
    seriesOf: seriesOf, avg4: avg4, yoySeries: yoySeries, monthly: monthly, rangeOf: rangeOf, cardData: cardData, cardsHtml: cardsHtml, axis: axis,
    bigChart: bigChart, yoyChart: yoyChart, readWeek: readWeek, mixData: mixData, mixChart: mixChart, heatRows: heatRows, heatTable: heatTable,
    stressRows: stressRows, stressTable: stressTable, stressMonths: stressMonths, stressChart: stressChart, classShares: classShares, classChart: classChart,
    boardRows: boardRows, barsHtml: barsHtml, fmtBn: fmtBn, fmtUsd: fmtUsd, fmtPct: fmtPct };
});
