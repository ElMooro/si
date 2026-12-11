/* jh-ftd-history.js - Stocks and funds since 2004 on the Fails to deliver desk: how many are failing, as a gauge of stress.   jh-reskin-skip
 *
 * Draws what justhodl-fails-to-deliver publishes in data/fails-to-deliver/market-history.json and measures nothing
 * itself: for every settlement date since 22 March 2004 (the SEC's first), how many securities had a balance of shares
 * not delivered - at 10,000 shares or more (the count that means the same thing over the whole record), all of them
 * (listed by the SEC from 16 September 2008), the ones failing five and thirteen dates in a row, the new ones of the
 * day, and the dollars - with the engine's reading of each: the month's level, times normal, the five-year rank and
 * the alarm level they make. The page's own arithmetic is choosing a range, sorting and filtering.
 * jh-reskin-skip: on this page a colour is a measurement (an alarm level). The site's build recolours every other
 * file; the data colours live here so they stay what they mean.
 * Khalid 2026-12-06: "extend the stock and fund to go all the way back ... im more interest in the visual chart on
 * number of them failing more than anything im more in gaging stress".
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHFtdHistory = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var KEY = "data/fails-to-deliver/market-history.json";
  var INK = { txt: "#e8e2d4", mute: "#b5ad99", dim: "#8a836f", faint: "#6a6455", line: "#2B2820", line2: "#3A3628", panel: "#12110C", acc: "#F0B429" };
  var LINE = "#3987e5";                  // the first slot of the charts' dark palette: the one series drawn
  // the alarm levels, the same four as on the dealers view (checked there against this surface for full and colour-blind
  // vision). A level is never colour alone: its word is beside it, and on a strip the higher the level the taller the mark.
  var LEVELS = [["normal", "Normal", "#4a463a"], ["elevated", "Elevated", "#f5c542"], ["high", "High", "#ee6c2c"], ["extreme", "Extreme", "#c81e4a"]];
  var RISE = [0, 0.4, 0.7, 1];
  var RANGES = [["all", "All"], ["2009", "Since 2009"], ["10y", "10 years"], ["5y", "5 years"], ["2y", "2 years"], ["1y", "1 year"]];
  var SCALES = [["log", "Proportional"], ["even", "Even steps"]];     // proportional: the same rise in percent is the same height, before and after 2008
  var SHOWS = [["both", "Each date and the month"], ["avg", "The month's level"], ["day", "Each date"]];
  var SHORT = { apr2025: "Apr 2025", aug2024: "Aug 2024", mar2023: "Mar 2023 banks", jun2022: "Jun 2022", meme2021: "Jan 2021 squeeze", mar2020: "Mar 2020", dec2018: "Dec 2018",
    feb2018: "Feb 2018", aug2015: "Aug 2015", aug2011: "Aug 2011", flash2010: "Flash crash", lehman2008: "Lehman", jul2008: "Jul 2008", bear2008: "Bear Stearns", aug2007: "Aug 2007", may2006: "May 2006" };
  var TILES = ["n10k", "n5", "n13", "new", "n", "usd"];
  // column heads, where the series' full name is too long for a table
  var HEAD = { n10k: "10,000 shares or more", n: "All securities", n5: "5 dates in a row", n13: "13 dates in a row", "new": "New that day", n100k: "100,000 or more", n1m: "A million or more", sh10k: "Shares", usd: "Dollars" };
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function group(v) { return String(Math.round(v)).replace(/\B(?=(\d{3})+(?!\d))/g, ","); }
  function day(iso) { if (!iso || String(iso).length < 10) return "–"; var p = String(iso).slice(0, 10).split("-"); return MON[+p[1] - 1] + " " + (+p[2]) + ", " + p[0]; }
  /* a figure in the unit of its series: a count of securities, shares, or dollars */
  function fmt(v, unit) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), sign = v < 0 ? "−" : "";
    if (unit === "usd") return sign + "$" + (a >= 1e11 ? group(a / 1e9) : a >= 1e9 ? (a / 1e9).toFixed(1) : a >= 1e6 ? (a / 1e9).toFixed(2) : "0") + "bn";
    if (unit === "shares") return sign + (a >= 1e9 ? (a / 1e9).toFixed(2) + "bn" : a >= 1e6 ? (a / 1e6).toFixed(0) + "m" : group(a));
    return sign + group(a);
  }
  function fmtSigned(v, unit) { return !isNum(v) ? "–" : (v > 0 ? "+" : "") + fmt(v, unit); }
  function fmtTimes(x) { return !isNum(x) ? "–" : x.toFixed(2) + "×"; }
  function levelOf(ch) { return ch === "1" || ch === "2" || ch === "3" ? +ch : ch === "0" ? 0 : null; }
  function levelIndex(name) { for (var i = 0; i < LEVELS.length; i++) if (LEVELS[i][0] === name) return i; return null; }
  function chip(n) {
    if (n == null) return '<span class="dlf-chip" data-level="none">not measured</span>';
    return '<span class="dlf-chip" data-level="' + LEVELS[n][0] + '"><i style="background:' + LEVELS[n][2] + '"></i>' + LEVELS[n][1] + "</span>";
  }
  function rankWords(rank) {
    if (!isNum(rank)) return "";
    return rank >= 100 ? "the highest in five years" : "above " + rank + "% of the last five years";
  }
  function meta(doc, key) { var list = doc.series || [], i; for (i = 0; i < list.length; i++) if (list[i].key === key) return list[i]; return { key: key, name: key, unit: "securities" }; }
  function col(doc, key) { return (doc.cols || {})[key] || []; }

  /* [first, last] indexes of a range key over the dates ("all", or a number of years back from the newest date) */
  function rangeOf(dates, key) {
    var n = dates.length - 1, m = /^(\d+)y$/.exec(key || ""), since = /^(\d{4})$/.exec(key || ""), from, i;
    if ((!m && !since) || n < 1) return [0, Math.max(0, n)];
    from = since ? since[1] + "-01-01" : (+dates[n].slice(0, 4) - +m[1]) + dates[n].slice(4);
    for (i = 0; i <= n; i++) if (dates[i] >= from) return [i, n];
    return [0, n];
  }
  /* [first, last] indexes of the dates within from..to (ISO), or null */
  function span(dates, from, to) {
    var a = -1, b = -1, i;
    for (i = 0; i < dates.length; i++) { if (dates[i] >= from && a < 0) a = i; if (dates[i] <= to) b = i; }
    return a < 0 || b < a ? null : [a, b];
  }
  function niceStep(span, most) {
    var raw = span / Math.max(1, most), p = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), f = raw / p;
    return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * p;
  }
  /* the value axis: {log, min, max, ticks}. Even steps start at zero; ratio steps run on 1, 2, 5 times a power of ten */
  function axis(values, log) {
    var v = values.filter(function (x) { return isNum(x) && (!log || x > 0); }), lo, hi, ticks = [], t, step, k, p;
    if (!v.length) return { log: !!log, min: log ? 1 : 0, max: 1, ticks: [] };
    hi = Math.max.apply(null, v); lo = Math.min.apply(null, v);
    if (log) {
      var marks = [];
      for (p = Math.pow(10, Math.floor(Math.log(lo) / Math.LN10) - 1); p <= hi * 10; p *= 10) for (k = 0; k < 3; k++) marks.push([1, 2, 5][k] * p);
      var below = marks.filter(function (m) { return m <= lo * 1.0001; }), above = marks.filter(function (m) { return m >= hi * 1.02; });
      lo = below.length ? below[below.length - 1] : lo; hi = above.length ? above[0] : hi;
      ticks = marks.filter(function (m) { return m >= lo * 0.9999 && m <= hi * 1.0001; });
      return { log: true, min: lo, max: hi, ticks: ticks };
    }
    step = niceStep(hi, 5);
    for (t = 0; t <= hi + step * 0.999; t += step) ticks.push(t);
    return { log: false, min: 0, max: ticks[ticks.length - 1], ticks: ticks };
  }
  function yOf(ax, v, top, height) {
    if (!isNum(v)) return null;
    var f = ax.log ? (Math.log(Math.max(v, ax.min)) - Math.log(ax.min)) / (Math.log(ax.max) - Math.log(ax.min)) : (v - ax.min) / (ax.max - ax.min);
    return top + height * (1 - Math.max(0, Math.min(1, f)));
  }
  function axisLabel(v, unit) {
    if (unit === "usd") return "$" + (v >= 1e9 ? String(+(v / 1e9).toFixed(1)) : String(+(v / 1e9).toFixed(2))) + "bn";
    if (unit === "shares") return v >= 1e9 ? String(+(v / 1e9).toFixed(2)) + "bn" : String(+(v / 1e6).toFixed(0)) + "m";
    return group(v);
  }
  /* year ticks between two indexes, each at the first date of its year: at most `most`, on a 1 / 2 / 5-year step */
  function yearTicks(dates, i0, i1, most) {
    var y0 = +dates[i0].slice(0, 4), y1 = +dates[i1].slice(0, 4), spanY = y1 - y0 + 1, step = spanY <= most ? 1 : spanY <= 2 * most ? 2 : 5, out = [], i, y;
    for (i = Math.max(1, i0); i <= i1; i++) { y = +dates[i].slice(0, 4); if (y % step === 0 && +dates[i - 1].slice(0, 4) !== y) out.push([i, String(y)]); }
    return out;
  }
  /* the labels under the time axis: years, months where the range is short enough to want them, and the range's own
     first month if nothing else names the left edge. No two closer than `room` units: [{i, x, text, anchor}] */
  function timeLabels(dates, i0, i1, most, xOf, room) {
    var n = i1 - i0, kept = [], i, m, every, fits = function (x) { return kept.every(function (k) { return Math.abs(k.x - x) >= room; }); };
    yearTicks(dates, i0, i1, most).forEach(function (t) { kept.push({ i: t[0], x: xOf(t[0]), text: t[1], anchor: "middle", year: true }); });
    if (n <= 780) {
      every = n <= 270 ? 1 : 3;
      for (i = Math.max(1, i0); i <= i1; i++) {
        m = dates[i].slice(5, 7);
        if (m === dates[i - 1].slice(5, 7) || m === "01" || (+m - 1) % every !== 0) continue;
        if (fits(xOf(i))) kept.push({ i: i, x: xOf(i), text: MON[+m - 1], anchor: "middle" });
      }
    }
    if (fits(xOf(i0) + room * 0.4)) kept.push({ i: i0, x: xOf(i0), text: MON[+dates[i0].slice(5, 7) - 1] + " " + dates[i0].slice(0, 4), anchor: "start" });
    kept.sort(function (a, b) { return a.i - b.i; });
    if (kept.length && !kept[0].year && kept[0].anchor !== "start") kept[0].text += " " + dates[kept[0].i].slice(0, 4);
    return kept;
  }
  /* runs of one level in a digit string between two indexes: [[from, to, level], ...] for levels 1..3 */
  function levelRuns(levels, i0, i1) {
    var out = [], i, lv, cur = null;
    for (i = i0; i <= i1; i++) {
      lv = levelOf(String(levels || "").charAt(i));
      if (lv && cur && cur[2] === lv && cur[1] === i - 1) cur[1] = i;
      else if (lv) { cur = [i, i, lv]; out.push(cur); }
    }
    return out;
  }
  /* put labels on up to `rows` lines without overlap; a label that fits nowhere is left out */
  function placeLabels(items, rows, left, right) {
    var ends = [], out = [], r, i, it, x;
    for (r = 0; r < rows; r++) ends.push(-1e9);
    for (i = 0; i < items.length; i++) {
      it = items[i]; x = Math.max(left, Math.min(right - it.w, it.x));
      for (r = 0; r < rows; r++) if (x >= ends[r] + 6) { ends[r] = x + it.w; out.push({ x: x, w: it.w, text: it.text, row: r, id: it.id }); break; }
    }
    return out;
  }
  function pathOf(values, i0, i1, xOf, ax, top, height) {
    var d = "", pen = false, i, y;
    for (i = i0; i <= i1; i++) {
      y = yOf(ax, values[i], top, height);
      if (y == null || (ax.log && !(values[i] > 0))) { pen = false; continue; }
      d += (pen ? "L" : "M") + xOf(i).toFixed(1) + " " + y.toFixed(1);
      pen = true;
    }
    return d;
  }

  /* The dates that stand off an even scale: {cap, at: [indexes], top: index of the largest}, or null. A date is off
     the scale when it is over 1.3 times the cap, the cap being the larger of 1.5 times the highest month's level in
     view and the level only one date in two hundred exceeds. Never on a proportional scale, which has room for them. */
  function offScale(daily, level, i0, i1, skip) {
    if (skip) return null;
    var vals = [], top = 0, i, cap, at = [], best = -1;
    for (i = i0; i <= i1; i++) { if (isNum(daily[i])) vals.push(daily[i]); if (isNum(level[i]) && level[i] > top) top = level[i]; }
    if (vals.length < 40 || !top) return null;
    vals.sort(function (a, b) { return a - b; });
    cap = Math.max(top * 1.5, vals[Math.floor(0.995 * (vals.length - 1))] * 1.1);
    for (i = i0; i <= i1; i++) if (isNum(daily[i]) && daily[i] > cap * 1.3) { at.push(i); if (best < 0 || daily[i] > daily[best]) best = i; }
    return at.length ? { cap: cap, at: at, top: best } : null;
  }

  /* ----------------------------------------------------------------------------------------------- the long view
     opt: {series, range, zoom: [i0, i1] or null, log, show: "both" | "avg" | "day"}. Returns {svg, geo} - geo lets
     the page turn a pointer position back into a date. */
  function longChart(doc, opt) {
    var dates = doc.dates, W = 1180, L = 62, R = 16, T = 54, plotH = 330, stripTop = T + plotH + 10, stripH = 18, H = T + plotH + 64;
    var r = opt.zoom || rangeOf(dates, opt.range), i0 = r[0], i1 = r[1], n = i1 - i0, pw = W - L - R;
    var xOf = function (i) { return L + (n ? (i - i0) / n : 0.5) * pw; };
    var m = meta(doc, opt.series), unit = m.unit, daily = col(doc, opt.series), level = (doc.avg || {})[opt.series] || [], show = opt.show || "both";
    var shown = [], i, off = offScale(daily, level, i0, i1, opt.log || show === "avg");
    for (i = i0; i <= i1; i++) { if (show !== "avg" && isNum(daily[i]) && !(off && daily[i] > off.cap)) shown.push(daily[i]); if (show !== "day" && isNum(level[i])) shown.push(level[i]); }
    if (off) shown.push(off.cap);
    var ax = axis(shown, opt.log), svg = [];
    svg.push('<svg class="ftd-chart dlf-long fh-long" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(m.name) + ' by settlement date">');
    // the named stretches of stress, shaded, with their short names above the plot where they fit
    var bands = (doc.episodes || []).filter(function (e) { return e.in_record && e.to >= dates[i0] && e.from <= dates[i1]; }).sort(function (a, b) { return a.from < b.from ? -1 : 1; });
    var labels = [], mids = {};
    bands.forEach(function (e) {
      var a = span(dates, e.from, e.to); if (!a) return;
      var x0 = xOf(Math.max(i0, a[0])), x1 = xOf(Math.min(i1, a[1])), text = SHORT[e.id] || e.name;
      svg.push('<rect class="dlf-band" data-ep="' + esc(e.id) + '" x="' + (x0 - 1).toFixed(1) + '" y="' + T + '" width="' + Math.max(2, x1 - x0 + 2).toFixed(1) + '" height="' + plotH + '" fill="#e8e2d4" opacity="0.09"><title>' + esc(e.name) + "</title></rect>");
      labels.push({ id: e.id, x: (x0 + x1) / 2 - text.length * 3.1, w: text.length * 6.2, text: text });
      mids[e.id] = (x0 + x1) / 2;
    });
    var placed = placeLabels(labels, 3, L, W - R);
    placed.forEach(function (l) {
      var y = 14 + l.row * 13;
      svg.push('<line x1="' + mids[l.id].toFixed(1) + '" y1="' + (y + 3) + '" x2="' + mids[l.id].toFixed(1) + '" y2="' + T + '" stroke="' + INK.line2 + '" stroke-width="1"/>');
      svg.push('<text class="dlf-ep" x="' + l.x.toFixed(1) + '" y="' + y + '">' + esc(l.text) + "</text>");
    });
    ax.ticks.forEach(function (t) {
      var y = yOf(ax, t, T, plotH);
      svg.push('<line x1="' + L + '" y1="' + y.toFixed(1) + '" x2="' + (W - R) + '" y2="' + y.toFixed(1) + '" stroke="' + INK.line + '" stroke-width="1"/>');
      svg.push('<text class="ftd-ax" x="' + (L - 8) + '" y="' + (y + 3.5).toFixed(1) + '" text-anchor="end">' + axisLabel(t, unit) + "</text>");
    });
    // changes of the rules or of the file
    (doc.marks || []).forEach(function (mk, k) {
      if (mk.date < dates[i0] || mk.date > dates[i1]) return;
      var at = (span(dates, mk.date, "9999") || [i1])[0], x = xOf(at);
      svg.push('<line class="dlf-mark" x1="' + x.toFixed(1) + '" y1="' + T + '" x2="' + x.toFixed(1) + '" y2="' + (T + plotH) + '" stroke="' + INK.acc + '" stroke-width="1" stroke-dasharray="2 4" opacity="0.7"><title>' + esc(mk.text) + "</title></line>");
      svg.push('<text class="dlf-markno" x="' + (x + 3).toFixed(1) + '" y="' + (T + plotH - 5) + '">' + (k + 1) + "</text>");
    });
    // each settlement date as a fine line, the month's level as the line to read
    if (show !== "avg") svg.push('<path class="fh-day" d="' + pathOf(daily, i0, i1, xOf, ax, T, plotH) + '" fill="none" stroke="' + LINE + '" stroke-width="' + (show === "day" ? (n > 900 ? 1.1 : 1.8) : 1) + '" stroke-linejoin="round" opacity="' + (show === "day" ? 1 : 0.5) + '"/>');
    if (show !== "day") svg.push('<path class="fh-month" d="' + pathOf(level, i0, i1, xOf, ax, T, plotH) + '" fill="none" stroke="' + (show === "both" ? INK.txt : LINE) + '" stroke-width="2" stroke-linejoin="round"/>');
    // a date far above its neighbours for a reason of the calendar would flatten every other date: it is drawn to the
    // top edge and its figure is written beside it (the largest of them), so nothing is hidden and the rest stays readable
    if (off) {
      off.at.forEach(function (j) { var x = xOf(j); svg.push('<path class="fh-off" d="M' + (x - 3.5).toFixed(1) + " " + (T + 7) + "L" + x.toFixed(1) + " " + (T + 1) + "L" + (x + 3.5).toFixed(1) + " " + (T + 7) + 'z" fill="' + LINE + '"/>'); });
      var ox = xOf(off.top), right = ox > W - R - 120;
      svg.push('<text class="ftd-off fh-offlabel" x="' + (ox + (right ? -7 : 7)).toFixed(1) + '" y="' + (T + 11) + '" text-anchor="' + (right ? "end" : "start") + '">' + fmt(daily[off.top], unit) + " ↑</text>");
    }
    // the alarm strip under the plot: the series' level date by date, taller the higher
    var lv = ((doc.measured || {})[opt.series] || {}).level;
    svg.push('<rect x="' + L + '" y="' + stripTop + '" width="' + pw + '" height="' + stripH + '" fill="' + LEVELS[0][2] + '" opacity="0.35"/>');
    if (lv) levelRuns(lv, i0, i1).forEach(function (run) {
      var x0 = Math.max(L, xOf(run[0]) - (n ? pw / n / 2 : 0)), x1 = Math.min(W - R, xOf(run[1]) + (n ? pw / n / 2 : 0)), h = stripH * RISE[run[2]];
      svg.push('<rect class="dlf-alarm" data-level="' + run[2] + '" x="' + x0.toFixed(1) + '" y="' + (stripTop + stripH - h).toFixed(1) + '" width="' + Math.max(1.2, x1 - x0).toFixed(1) + '" height="' + h.toFixed(1) + '" fill="' + LEVELS[run[2]][2] + '"/>');
    });
    svg.push('<text class="ftd-ax" x="' + (L - 8) + '" y="' + (stripTop + 12) + '" text-anchor="end">' + (lv ? "alarm" : "") + "</text>");
    var axY = stripTop + stripH + 14;
    timeLabels(dates, i0, i1, 14, xOf, 46).forEach(function (t) {
      svg.push('<line x1="' + t.x.toFixed(1) + '" y1="' + (T + plotH) + '" x2="' + t.x.toFixed(1) + '" y2="' + (T + plotH + 4) + '" stroke="' + INK.line2 + '"/>');
      svg.push('<text class="ftd-ax dlf-time" x="' + t.x.toFixed(1) + '" y="' + axY + '" text-anchor="' + t.anchor + '"' + (t.year || t.anchor === "start" ? "" : ' opacity="0.75"') + ">" + t.text + "</text>");
    });
    svg.push('<line class="dlf-cross" x1="0" y1="' + T + '" x2="0" y2="' + (stripTop + stripH) + '" stroke="' + INK.txt + '" stroke-width="1" opacity="0"/>');
    svg.push('<rect class="ftd-hit fh-hit" x="' + L + '" y="' + T + '" width="' + pw + '" height="' + (stripTop + stripH - T) + '" fill="transparent"/>');
    svg.push("</svg>");
    var ms = [], mn = [], mc = [];
    if (show !== "avg") { ms.push(dates.slice(i0, i1 + 1).map(function (_, k) { return isNum(daily[i0 + k]) ? daily[i0 + k] : null; })); mn.push(m.name); mc.push(LINE); }
    if (show !== "day") { ms.push(dates.slice(i0, i1 + 1).map(function (_, k) { return isNum(level[i0 + k]) ? level[i0 + k] : null; })); mn.push("Month's level"); mc.push(show === "both" ? INK.txt : LINE); }
    return { svg: svg.join(""), geo: { W: W, L: L, pw: pw, i0: i0, i1: i1 }, axis: ax, labels: placed.map(function (l) { return l.id; }), unit: unit, measured: !!lv, off: off ? off.at.length : 0,
      modes: { x: dates.slice(i0, i1 + 1), series: ms, names: mn, colors: mc, label: "SEC fails to deliver" } };
  }
  /* the stretch a date falls in, if any */
  function episodeAt(doc, iso) {
    var list = doc.episodes || [], i;
    for (i = 0; i < list.length; i++) if (iso >= list[i].from && iso <= list[i].to) return list[i];
    return null;
  }
  /* what the line under the chart says of one settlement date */
  function readDay(doc, key, i) {
    var m = meta(doc, key), v = col(doc, key)[i], avg = ((doc.avg || {})[key] || [])[i], me = (doc.measured || {})[key], out, ep = episodeAt(doc, doc.dates[i]);
    out = "<b>" + day(doc.dates[i]) + "</b>";
    out += '<span><i style="background:' + LINE + '"></i>' + esc(m.name.toLowerCase()) + " <b>" + fmt(v, m.unit) + "</b></span>";
    if (isNum(avg)) out += "<span>the month’s level <b>" + fmt(avg, m.unit) + "</b>" + (me && isNum(me.x[i]) ? " · " + fmtTimes(me.x[i]) + " normal" : "") + (me && isNum(me.rank[i]) ? " · rank " + me.rank[i] : "") + "</span>";
    if (me) out += chip(levelOf(me.level.charAt(i)));
    if (ep) out += "<em>" + esc(ep.name) + "</em>";
    return out;
  }
  /* how far above normal the month stands: the dealers view's meter, on the steps of what is counted */
  function meter(x, step) {
    var W = 220, lo = 0.5, hi = step.extreme * 1.3, f = function (v) { return 8 + (W - 16) * Math.max(0, Math.min(1, (v - lo) / (hi - lo))); };
    var s = '<svg class="dlf-meter" viewBox="0 0 ' + W + ' 26" role="img" aria-label="' + (isNum(x) ? fmtTimes(x) + " normal" : "not measured") + '">';
    [[lo, step.elevated, 0], [step.elevated, step.high, 1], [step.high, step.extreme, 2], [step.extreme, hi, 3]].forEach(function (b) {
      s += '<rect x="' + f(b[0]).toFixed(1) + '" y="9" width="' + (f(b[1]) - f(b[0]) - 1.5).toFixed(1) + '" height="6" rx="1.5" fill="' + LEVELS[b[2]][2] + '" opacity="' + (b[2] ? 0.85 : 0.6) + '"/>';
    });
    [1, step.high, step.extreme].forEach(function (t) { s += '<text class="ftd-ax" x="' + f(t).toFixed(1) + '" y="25" text-anchor="middle">' + String(+t.toFixed(2)) + "×</text>"; });
    if (isNum(x)) s += '<path d="M' + f(x).toFixed(1) + " 8l-4.5-7h9z" + '" fill="' + INK.txt + '" stroke="' + INK.panel + '" stroke-width="1"/>';
    return s + "</svg>";
  }
  function stepsOf(doc, unit) { return (((doc.rules || {}).steps || {})[unit === "usd" ? "usd" : "securities"]) || { elevated: 1.25, high: 1.5, extreme: 2 }; }
  /* the gauge: one tile a series, the newest settlement date against its own normal */
  function nowHtml(doc) {
    return TILES.map(function (key) {
      var m = meta(doc, key), now = (doc.now || {})[key] || {}, lv = levelIndex(now.level);
      var why = isNum(now.avg) ? "the month’s level <b>" + fmt(now.avg, m.unit) + "</b> · <b>" + fmtTimes(now.x) + "</b> normal" + (isNum(now.rank) ? " · " + rankWords(now.rank) : "") : "not measured yet";
      return '<div class="ftd-tile dlf-tile fh-tile" data-series="' + key + '" data-level="' + (lv == null ? "none" : LEVELS[lv][0]) + '"><div class="dlf-th"><span class="ftd-tl">' + esc(m.name) + "</span>" + chip(lv) + "</div>" +
        '<div class="ftd-tv">' + fmt(now.value, m.unit) + "</div>" +
        '<div class="ftd-ts">' + (isNum(now.change) ? (now.change > 0 ? "▲ " : now.change < 0 ? "▼ " : "") + fmtSigned(now.change, m.unit) + " on the date before" : "&nbsp;") + "</div>" +
        '<div class="dlf-m">' + meter(now.x, stepsOf(doc, m.unit)) + '<span class="dlf-mt">' + why + "</span></div>" +
        '<button type="button" class="ftd-link dlf-open" data-fhopen="' + key + '">chart since ' + String(m.from || doc.first).slice(0, 4) + "</button></div>";
    }).join("");
  }
  function statusHtml(doc) {
    var h = doc.headline || {}, lv = levelIndex(h.level), up = h.above_normal || [], q = doc.quality || {};
    var s = "The SEC’s newest settlement date is <b>" + day(doc.last) + "</b>" + (q.late ? " — <b>late</b>: " + q.days_old + " days old" : "") + ". " + group(doc.dates.length) + " settlement dates since " + day(doc.first) + ", the SEC’s first. Stress in the count of fails now: " + chip(lv) + ".";
    if (up.length) s += " Above normal: " + up.map(function (u) { return "<b>" + esc(u.name) + "</b> " + chip(levelIndex(u.level)); }).join(", ") + ".";
    return s;
  }
  /* one named stretch, half a year either side: the count each date, the month's level, the stretch shaded */
  function episodeCard(doc, ep, key) {
    var dates = doc.dates, a = span(dates, ep.from, ep.to), m = meta(doc, key), s = (ep.series || {})[key];
    var none = '<div class="dlf-card dlf-none"><div class="dlf-ct">' + esc(ep.name) + '</div><div class="ftd-ts">' + day(ep.from) + " to " + day(ep.to) + '</div><p class="ftd-fine">' + esc(m.name) + " was not published then" + (m.from ? " (it starts on " + day(m.from) + ")" : "") + ".</p></div>";
    if (!a || !s) return none;
    var i0 = Math.max(0, a[0] - 125), i1 = Math.min(dates.length - 1, a[1] + 125), n = i1 - i0, W = 300, H = 120, L = 6, R = 6, T = 14, plotH = 78, pw = W - L - R;
    var xOf = function (i) { return L + (n ? (i - i0) / n : 0.5) * pw; }, daily = col(doc, key), level = (doc.avg || {})[key] || [], all = [], i;
    for (i = i0; i <= i1; i++) { if (isNum(daily[i])) all.push(daily[i]); }
    if (!all.length) return none;
    var lo = Math.min.apply(null, all), hi = Math.max.apply(null, all), pad = (hi - lo) * 0.08 || 1, ax = { log: false, min: Math.max(0, lo - pad), max: hi + pad };
    var svg = ['<svg class="ftd-chart fh-mini" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(ep.name) + '">'];
    svg.push('<rect x="' + xOf(a[0]).toFixed(1) + '" y="' + T + '" width="' + Math.max(2, xOf(a[1]) - xOf(a[0])).toFixed(1) + '" height="' + plotH + '" fill="#e8e2d4" opacity="0.1"/>');
    svg.push('<path d="' + pathOf(daily, i0, i1, xOf, ax, T, plotH) + '" fill="none" stroke="' + LINE + '" stroke-width="1" opacity="0.55"/>');
    svg.push('<path d="' + pathOf(level, i0, i1, xOf, ax, T, plotH) + '" fill="none" stroke="' + INK.txt + '" stroke-width="1.6"/>');
    var at = dates.indexOf(s.peak_date);
    if (at >= i0 && at <= i1) {
      var px = xOf(at), py = yOf(ax, s.peak, T, plotH), right = px > W * 0.62;
      svg.push('<circle cx="' + px.toFixed(1) + '" cy="' + py.toFixed(1) + '" r="3.2" fill="' + LINE + '" stroke="' + INK.panel + '" stroke-width="1.5"/>');
      svg.push('<text class="dlf-peak" x="' + (px + (right ? -7 : 7)).toFixed(1) + '" y="' + Math.max(10, py - 4).toFixed(1) + '" text-anchor="' + (right ? "end" : "start") + '">' + fmt(s.peak, m.unit) + "</text>");
    }
    var lv = ((doc.measured || {})[key] || {}).level, sy = T + plotH + 4;
    svg.push('<rect x="' + L + '" y="' + sy + '" width="' + pw + '" height="6" fill="' + LEVELS[0][2] + '" opacity="0.35"/>');
    if (lv) levelRuns(lv, i0, i1).forEach(function (run) {
      svg.push('<rect x="' + xOf(run[0]).toFixed(1) + '" y="' + (sy + 6 - 6 * RISE[run[2]]).toFixed(1) + '" width="' + Math.max(1.5, xOf(run[1]) - xOf(run[0])).toFixed(1) + '" height="' + (6 * RISE[run[2]]).toFixed(1) + '" fill="' + LEVELS[run[2]][2] + '"/>');
    });
    svg.push('<text class="ftd-ax" x="' + L + '" y="' + (H - 2) + '">' + MON[+dates[i0].slice(5, 7) - 1] + " " + dates[i0].slice(0, 4) + "</text>");
    svg.push('<text class="ftd-ax" x="' + (W - R) + '" y="' + (H - 2) + '" text-anchor="end">' + MON[+dates[i1].slice(5, 7) - 1] + " " + dates[i1].slice(0, 4) + "</text></svg>");
    var words = "Most on one date: <b>" + fmt(s.peak, m.unit) + "</b> on " + day(s.peak_date) + "." + (isNum(s.x) ? " The month’s level reached <b>" + fmtTimes(s.x) + "</b> normal" + (s.level ? "." : ": no alarm on these dates.") : "");
    return '<div class="dlf-card fh-card" data-ep="' + esc(ep.id) + '" data-level="' + LEVELS[s.level || 0][0] + '"><div class="dlf-th"><span class="dlf-ct">' + esc(ep.name) + "</span>" + (lv ? chip(s.level || 0) : "") + '</div><div class="ftd-ts">' + day(ep.from) + " to " + day(ep.to) + "</div>" +
      svg.join("") + '<p class="ftd-fine dlf-cw">' + words + " " + esc(ep.note) + '</p><button type="button" class="ftd-link dlf-zoom" data-fhzoom="' + esc(ep.id) + '">open on the long chart</button></div>';
  }
  /* every named stretch against every measured series: the highest date, and the level the month reached */
  function crisisTable(doc) {
    var keys = TILES, h = '<table class="ftd-table dlf-matrix fh-matrix"><thead><tr><th class="l">Stretch</th><th class="l">Dates</th>';
    keys.forEach(function (k) { h += '<th title="' + esc(meta(doc, k).name) + '">' + esc(HEAD[k] || meta(doc, k).name) + "</th>"; });
    h += "</tr></thead><tbody>";
    (doc.episodes || []).forEach(function (ep) {
      h += '<tr><td class="l"><button type="button" class="ftd-link" data-fhzoom="' + esc(ep.id) + '">' + esc(ep.name) + '</button></td><td class="l">' + day(ep.from) + " – " + day(ep.to) + "</td>";
      keys.forEach(function (k) {
        var s = (ep.series || {})[k], m = meta(doc, k);
        h += "<td>" + (s ? (s.level ? '<span class="dlf-lv"><i style="background:' + LEVELS[s.level][2] + '"></i>' + fmt(s.peak, m.unit) + "</span>" : fmt(s.peak, m.unit)) + (isNum(s.x) ? '<span class="dlf-pk">' + fmtTimes(s.x) + "</span>" : "") : '<span class="dlf-na">–</span>') + "</td>";
      });
      h += "</tr>";
    });
    return h + "</tbody></table>";
  }
  var ALARM_COLS = [["name", "Series", "text"], ["from", "From", "date"], ["to", "To", "date"], ["dates", "Dates", "int"], ["level", "Level", "level"], ["peak_x", "Most times normal", "times"], ["rank", "Five-year rank", "int"], ["peak", "Highest date", "value"], ["peak_date", "On", "date"]];
  function alarmRows(doc, floor, series) {
    return (doc.alarms || []).filter(function (a) { return a.level >= (floor || 1) && (!series || series === "all" || a.series === series); })
      .map(function (a) { var m = meta(doc, a.series); return { series: a.series, name: m.name, unit: m.unit, from: a.from, to: a.to, dates: a.dates, level: a.level, peak_x: a.peak_x, rank: a.rank, peak: a.peak, peak_date: a.peak_date, open: a.open }; });
  }
  function sortRows(rows, key, dir) {
    var out = rows.slice();
    out.sort(function (a, b) { var x = a[key], y = b[key]; if (x == null) return 1; if (y == null) return -1; return (x < y ? -1 : x > y ? 1 : 0) * (dir || 1); });
    return out;
  }
  function alarmsTable(rows, state, limit) {
    var h = '<table class="ftd-table dlf-alarms fh-alarm-table"><thead><tr>';
    ALARM_COLS.forEach(function (c) { h += '<th class="' + (c[2] === "text" || c[2] === "date" ? "l" : "") + (state.sort === c[0] ? " on" : "") + '" data-fhsort="' + c[0] + '"' + (state.sort === c[0] ? ' aria-sort="' + (state.dir > 0 ? "ascending" : "descending") + '"' : "") + ">" + c[1] + (state.sort === c[0] ? (state.dir > 0 ? " ▲" : " ▼") : "") + "</th>"; });
    h += "</tr></thead><tbody>";
    rows.slice(0, limit || rows.length).forEach(function (r) {
      h += '<tr data-series="' + r.series + '"><td class="l">' + esc(r.name) + '</td><td class="l">' + day(r.from) + '</td><td class="l">' + (r.open ? "<b>still open</b>" : day(r.to)) + "</td><td>" + r.dates + "</td><td>" + chip(r.level) + "</td><td>" + fmtTimes(r.peak_x) + "</td><td>" + (isNum(r.rank) ? r.rank : "–") + "</td><td>" + fmt(r.peak, r.unit) + '</td><td class="l">' + day(r.peak_date) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }
  var DAY_FIELDS = ["n10k", "n", "n5", "n13", "new", "n100k", "n1m", "sh10k", "usd"];
  /* indexes of the dates to list, newest first; q filters by the start of the ISO date ("2008", "2008-09") or by words of it */
  function dayRows(doc, q) {
    var out = [], i, want = String(q || "").trim().toLowerCase();
    for (i = doc.dates.length - 1; i >= 0; i--) if (!want || doc.dates[i].indexOf(want) === 0 || day(doc.dates[i]).toLowerCase().indexOf(want) >= 0) out.push(i);
    return out;
  }
  function daysTable(doc, idx, limit) {
    var lv = ((doc.measured || {}).n10k || {}).level || "", h = '<table class="ftd-table dlf-weeks fh-days-table"><thead><tr><th class="l">Settlement date</th>';
    DAY_FIELDS.forEach(function (k) { h += '<th title="' + esc(meta(doc, k).name) + '">' + esc(HEAD[k] || meta(doc, k).name) + "</th>"; });
    h += "<th>Level</th></tr></thead><tbody>";
    idx.slice(0, limit || idx.length).forEach(function (i) {
      h += '<tr><td class="l">' + day(doc.dates[i]) + "</td>";
      DAY_FIELDS.forEach(function (k) { h += "<td>" + fmt(col(doc, k)[i], meta(doc, k).unit) + "</td>"; });
      h += "<td>" + chip(levelOf(lv.charAt(i))) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }
  function csv(doc) {
    var lines = ["settlement_date," + DAY_FIELDS.join(",") + ",month_level_n10k,times_normal_n10k,five_year_rank_n10k,level_n10k"], me = (doc.measured || {}).n10k || { x: [], rank: [], level: "" }, avg = (doc.avg || {}).n10k || [], i;
    for (i = 0; i < doc.dates.length; i++) {
      lines.push([doc.dates[i]].concat(DAY_FIELDS.map(function (k) { var v = col(doc, k)[i]; return v == null ? "" : v; }),
        [avg[i] == null ? "" : avg[i], me.x[i] == null ? "" : me.x[i], me.rank[i] == null ? "" : me.rank[i], (LEVELS[levelOf(me.level.charAt(i))] || [""])[0]]).join(","));
    }
    return lines.join("\n") + "\n";
  }
  /* the few words on the desk's status line and anywhere the whole document is not loaded */
  function teaser(sum) {
    if (!sum || !sum.ok) return "";
    var lv = levelIndex(sum.level);
    return "since " + String(sum.first).slice(0, 4) + " · stress " + chip(lv);
  }

  /* ----------------------------------------------------------------------------------------------- the page */
  function mount(win, opt) {
    opt = opt || {};
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var S = { doc: null, series: "n10k", range: "all", zoom: null, log: true, show: "both", crisis: "n10k", floor: 1, aseries: "all", sort: "from", dir: -1, alimit: 40, dlimit: 60, q: "", geo: null, at: null };
    function buttons(el, attr, items, on) { if (el) el.innerHTML = items.map(function (it) { return '<button type="button" data-' + attr + '="' + it[0] + '"' + (it[0] === on ? ' class="on" aria-pressed="true"' : ' aria-pressed="false"') + ">" + esc(it[1]) + "</button>"; }).join(""); }
    function seriesItems(only) { return (S.doc.series || []).filter(function (s) { return !only || s.measured; }).map(function (s) { return [s.key, s.name]; }); }
    function drawLong() {
      var out = longChart(S.doc, S), el = $("fh-long"), m = meta(S.doc, S.series);
      if (!el) return;
      el.innerHTML = out.svg; S.geo = out.geo;
      try { if (out.modes.x.length >= 6) (win.__jhcmQ = win.__jhcmQ || []).push([el, out.modes]); } catch (e) {}
      buttons($("fh-series"), "fhseries", seriesItems(false), S.series);
      buttons($("fh-range"), "fhrange", RANGES, S.zoom ? "" : S.range);
      buttons($("fh-scale"), "fhscale", SCALES, S.log ? "log" : "even");
      buttons($("fh-show"), "fhshow", SHOWS, S.show);
      if ($("fh-legend")) $("fh-legend").innerHTML =
        (S.show !== "avg" ? '<span class="ftd-cls"><i style="background:' + LINE + ';height:2px;width:16px;opacity:.6"></i>' + esc(m.name) + ", each settlement date</span>" : "") +
        (S.show !== "day" ? '<span class="ftd-cls"><i style="background:' + (S.show === "both" ? INK.txt : LINE) + ';height:3px;width:16px"></i>the month’s level</span>' : "") +
        (out.measured ? LEVELS.slice(1).map(function (l) { return '<span class="ftd-cls"><i style="background:' + l[2] + '"></i>' + l[1] + "</span>"; }).join("") : "") +
        '<span class="ftd-cls dlf-bandkey"><i></i>named stress</span>' +
        (S.zoom ? '<button type="button" class="ftd-link" data-fhrange="' + S.range + '">back to ' + esc((RANGES.filter(function (r) { return r[0] === S.range; })[0] || ["", "all"])[1].toLowerCase()) + "</button>" : "");
      if ($("fh-what")) $("fh-what").textContent = m.what ? m.name + ": " + m.what + "." : "";
      read(S.geo.i1);
    }
    function read(i) { S.at = i; if ($("fh-long-read")) $("fh-long-read").innerHTML = readDay(S.doc, S.series, i); }
    function drawCrises() {
      buttons($("fh-crisis-series"), "fhcrisis", seriesItems(true), S.crisis);
      if ($("fh-crises")) $("fh-crises").innerHTML = (S.doc.episodes || []).map(function (ep) { return episodeCard(S.doc, ep, S.crisis); }).join("");
      if ($("fh-matrix")) $("fh-matrix").innerHTML = crisisTable(S.doc);
    }
    function drawAlarms() {
      var rows = sortRows(alarmRows(S.doc, S.floor, S.aseries), S.sort, S.dir);
      buttons($("fh-floor"), "fhfloor", [["1", "Elevated and above"], ["2", "High and above"], ["3", "Extreme only"]], String(S.floor));
      buttons($("fh-aseries"), "fhaseries", [["all", "Every series"]].concat(seriesItems(true)), S.aseries);
      if ($("fh-alarm-count")) $("fh-alarm-count").textContent = rows.length + (rows.length === 1 ? " stretch" : " stretches") + (rows.length > S.alimit ? ", the first " + S.alimit + " shown" : "");
      if ($("fh-alarm-more")) $("fh-alarm-more").hidden = rows.length <= S.alimit;
      if ($("fh-alarms")) $("fh-alarms").innerHTML = alarmsTable(rows, S, S.alimit);
    }
    function drawDays() {
      var idx = dayRows(S.doc, S.q);
      if ($("fh-day-count")) $("fh-day-count").textContent = (idx.length > S.dlimit ? "the newest " + S.dlimit + " of " : "") + group(idx.length) + " settlement dates" + (S.q ? " matching" : "");
      if ($("fh-day-more")) $("fh-day-more").hidden = idx.length <= S.dlimit;
      if ($("fh-days")) $("fh-days").innerHTML = daysTable(S.doc, idx, S.dlimit);
    }
    function drawAll() {
      var d = S.doc;
      if ($("fh-status")) { $("fh-status").innerHTML = statusHtml(d); $("fh-status").hidden = false; }
      if ($("fh-now")) $("fh-now").innerHTML = nowHtml(d);
      if ($("fh-marks")) $("fh-marks").innerHTML = (d.marks || []).map(function (m, k) { return "<li><b>" + (k + 1) + "</b> " + day(m.date) + ": " + esc(m.text) + "</li>"; }).join("");
      if ($("fh-notes")) $("fh-notes").innerHTML = (d.notes || []).map(function (n) { return "<li>" + esc(n) + "</li>"; }).join("");
      if ($("fh-sources")) $("fh-sources").innerHTML = (d.sources || []).map(function (s) { return '<li><a href="' + esc(s.url) + '" rel="noopener" target="_blank">' + esc(s.name) + "</a> — " + esc(s.note || "") + "</li>"; }).join("");
      drawLong(); drawCrises(); drawAlarms(); drawDays();
    }
    function zoomTo(id) {
      var ep = (S.doc.episodes || []).filter(function (e) { return e.id === id; })[0], a = ep && span(S.doc.dates, ep.from, ep.to);
      if (!a) return;
      S.zoom = [Math.max(0, a[0] - 125), Math.min(S.doc.dates.length - 1, a[1] + 125)];
      if (meta(S.doc, S.crisis).key) S.series = S.crisis;
      drawLong();
      var sec = $("s-fh-long"); if (sec && sec.scrollIntoView) sec.scrollIntoView({ behavior: "smooth", block: "start" });
    }
    function click(ev) {
      var t = ev.target && ev.target.closest ? ev.target.closest("[data-fhseries],[data-fhrange],[data-fhscale],[data-fhshow],[data-fhcrisis],[data-fhfloor],[data-fhaseries],[data-fhsort],[data-fhopen],[data-fhzoom],[data-fhmore],[data-fhsave]") : null, d;
      if (!t || !S.doc) return;
      d = t.dataset;
      if (d.fhseries) { S.series = d.fhseries; drawLong(); }
      else if (d.fhrange) { S.range = d.fhrange; S.zoom = null; drawLong(); }
      else if (d.fhscale) { S.log = d.fhscale === "log"; drawLong(); }
      else if (d.fhshow) { S.show = d.fhshow; drawLong(); }
      else if (d.fhcrisis) { S.crisis = d.fhcrisis; drawCrises(); }
      else if (d.fhfloor) { S.floor = +d.fhfloor; S.alimit = 40; drawAlarms(); }
      else if (d.fhaseries) { S.aseries = d.fhaseries; S.alimit = 40; drawAlarms(); }
      else if (d.fhsort) { if (S.sort === d.fhsort) S.dir = -S.dir; else { S.sort = d.fhsort; S.dir = d.fhsort === "name" ? 1 : -1; } drawAlarms(); }
      else if (d.fhopen) { S.series = d.fhopen; S.zoom = null; S.range = "all"; drawLong(); var sec = $("s-fh-long"); if (sec && sec.scrollIntoView) sec.scrollIntoView({ behavior: "smooth", block: "start" }); }
      else if (d.fhzoom) zoomTo(d.fhzoom);
      else if (d.fhmore === "alarms") { S.alimit = 1e9; drawAlarms(); }
      else if (d.fhmore === "days") { S.dlimit = 1e9; drawDays(); }
      else if (d.fhsave) {
        try {
          var blob = new win.Blob([csv(S.doc)], { type: "text/csv" }), a = doc.createElement("a");
          a.href = win.URL.createObjectURL(blob); a.download = "fails-to-deliver-since-2004.csv"; doc.body.appendChild(a); a.click(); a.remove();
        } catch (e) { /* a browser that cannot save a file still shows the table */ }
      }
    }
    function move(ev) {
      var hit = ev.target && ev.target.closest ? ev.target.closest(".fh-hit") : null, g = S.geo;
      if (!hit || !g) return;
      var svg = hit.ownerSVGElement, box = svg.getBoundingClientRect(), x = (ev.clientX - box.left) / box.width * g.W, f = Math.max(0, Math.min(1, (x - g.L) / g.pw)), i = Math.round(g.i0 + f * (g.i1 - g.i0));
      var cross = svg.querySelector(".dlf-cross"), cx = g.L + (g.i1 > g.i0 ? (i - g.i0) / (g.i1 - g.i0) : 0.5) * g.pw;
      if (cross) { cross.setAttribute("x1", cx.toFixed(1)); cross.setAttribute("x2", cx.toFixed(1)); cross.setAttribute("opacity", "0.5"); }
      if (i !== S.at) read(i);
    }
    doc.addEventListener("click", click);
    doc.addEventListener("pointermove", move);
    doc.addEventListener("input", function (ev) { if (ev.target && ev.target.id === "fh-day-q" && S.doc) { S.q = ev.target.value; S.dlimit = 60; drawDays(); } });
    var get = opt.fetch || function (key) { return win.fetch("/" + key, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }); };
    var started = get(KEY).then(function (d) {
      if (!d || d.layer !== "market-history" || !d.dates || !d.dates.length) throw new Error("not the market history document");
      S.doc = d; drawAll(); return S;
    }).catch(function (e) {
      if ($("fh-status")) { $("fh-status").hidden = false; $("fh-status").textContent = "The record since 2004 could not be loaded (" + (e && e.message ? e.message : "no answer") + "). The desk below is not affected."; }
      return S;
    });
    return { state: S, started: started, zoom: zoomTo, redraw: function () { if (S.doc) drawAll(); } };
  }

  return { mount: mount, KEY: KEY, LEVELS: LEVELS, RANGES: RANGES, SCALES: SCALES, SHORT: SHORT, HEAD: HEAD, TILES: TILES, offScale: offScale, ALARM_COLS: ALARM_COLS, DAY_FIELDS: DAY_FIELDS, fmt: fmt, fmtTimes: fmtTimes, day: day, rankWords: rankWords, rangeOf: rangeOf, span: span,
    axis: axis, yearTicks: yearTicks, timeLabels: timeLabels, levelRuns: levelRuns, placeLabels: placeLabels, longChart: longChart, readDay: readDay, meter: meter, nowHtml: nowHtml, statusHtml: statusHtml,
    episodeCard: episodeCard, crisisTable: crisisTable, alarmRows: alarmRows, sortRows: sortRows, alarmsTable: alarmsTable, dayRows: dayRows, daysTable: daysTable, csv: csv, teaser: teaser, chip: chip };
});
