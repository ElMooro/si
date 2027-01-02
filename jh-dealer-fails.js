/* jh-dealer-fails.js - Treasuries and primary dealers on the Fails to deliver desk (fails-to-deliver.html).   jh-reskin-skip
 *
 * Draws what justhodl-fails-to-deliver publishes in data/fails-to-deliver/dealers.json and measures nothing itself:
 * the New York Fed's weekly fails to deliver and to receive by class since July 1990 (millions of dollars, the fails
 * outstanding on each day of the week added up), and for every week the engine's two measures of how unusual it is -
 * times normal (four weeks against the middle week of the year before) and the five-year rank - with the level they
 * make: normal, elevated, high, extreme. The page's own arithmetic is the four-week average of a column (for the
 * smoothed line) and sorting and filtering of what it was given.
 * jh-reskin-skip: on this page a colour is a measurement (a side of the trade, an alarm level). The site's build
 * recolours every other file; the data colours live here so they stay what they mean.
 * Khalid 2026-12-03: "add also treasuries and primary dealers fails to receive and fails to deliver ... go back with
 * all the data to 1996 so we can clearly see what happen during crisis also implement great visuals for easy data
 * analysis and early detection of anomalies and crisis".
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHDealerFails = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var KEY = "data/fails-to-deliver/dealers.json";
  var INK = { txt: "#e8e2d4", mute: "#b5ad99", dim: "#8a836f", faint: "#6a6455", line: "#2B2820", line2: "#3A3628", panel: "#12110C", acc: "#F0B429" };
  // two slots of the charts' dark palette in its fixed order (blue, orange): the side of the trade. The words beside them carry it too.
  var SIDES = [["deliver", "To deliver", "#3987e5"], ["receive", "To receive", "#d95926"]];
  // the alarm levels: yellow, orange, red, stepped so neighbours stay apart on this page's surface (#12110C) for full and
  // colour-blind vision alike (checked: 15 and over between neighbours either way, 3:1 and over against the surface). A level
  // is never colour alone: its word is written beside it, and on a strip the higher the level the taller the mark.
  var LEVELS = [["normal", "Normal", "#4a463a"], ["elevated", "Elevated", "#f5c542"], ["high", "High", "#ee6c2c"], ["extreme", "Extreme", "#c81e4a"]];
  var RISE = [0, 0.4, 0.7, 1];           // how much of a strip's height each level takes
  var RANGES = [["all", "All"], ["1996", "Since 1996"], ["20y", "20 years"], ["10y", "10 years"], ["5y", "5 years"], ["2y", "2 years"]];
  var SHORT = { ye2025: "Year-end 2025", oct2025: "Oct 2025", mar2023: "Mar 2023 banks", aut2022: "Autumn 2022", mar2020: "Mar 2020", sep2019: "Sep 2019 repo", ye2018: "Year-end 2018",
    mar2016: "Mar 2016", jun2014: "Jun 2014", taper2013: "Taper 2013", sum2011: "Summer 2011", mbs2010: "Late 2010 MBS", gfc2008: "Lehman", bear2008: "Bear Stearns", aug2007: "Aug 2007",
    fails2003: "2003 fails", sep2001: "9/11", y2k1999: "Y2K", ltcm1998: "LTCM", spr1996: "Early 1996", aut1992: "Autumn 1992" };
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function group(v) { return String(Math.round(v)).replace(/\B(?=(\d{3})+(?!\d))/g, ","); }
  function day(iso) { if (!iso || String(iso).length < 10) return "–"; var p = String(iso).slice(0, 10).split("-"); return MON[+p[1] - 1] + " " + (+p[2]) + ", " + p[0]; }
  function shortDay(iso) { if (!iso) return ""; var p = String(iso).slice(0, 10).split("-"); return MON[+p[1] - 1] + " " + (+p[2]); }
  /* millions of dollars written in billions: $2,684bn, $79.1bn, $0.38bn */
  function fmtBn(mn) {
    if (!isNum(mn)) return "–";
    var b = mn / 1000, a = Math.abs(b);
    return (b < 0 ? "−" : "") + "$" + (a >= 100 ? group(a) : a >= 1 ? a.toFixed(1) : a.toFixed(2)) + "bn";
  }
  function fmtSignedBn(mn) { return !isNum(mn) ? "–" : (mn > 0 ? "+" : "") + fmtBn(mn); }
  function fmtTimes(x) { return !isNum(x) ? "–" : (x >= 10 ? x.toFixed(1) : x.toFixed(2)) + "×"; }
  function levelOf(ch) { return ch === "1" || ch === "2" || ch === "3" ? +ch : ch === "0" ? 0 : null; }
  function levelName(n) { return n == null ? "–" : LEVELS[n][1]; }
  function chip(n) {
    if (n == null) return '<span class="dlf-chip" data-level="none">not measured</span>';
    return '<span class="dlf-chip" data-level="' + LEVELS[n][0] + '"><i style="background:' + LEVELS[n][2] + '"></i>' + LEVELS[n][1] + "</span>";
  }
  /* what a five-year rank says in words */
  function rankWords(rank) {
    if (!isNum(rank)) return "no five-year rank yet";
    return rank >= 100 ? "the highest in five years" : "above " + rank + "% of the last five years";
  }
  /* which of the two measures made the level: "×4.2", "5-year high" or "top 3%" */
  function reason(x, rank, level) {
    if (!level) return fmtTimes(x);
    var byX = !isNum(x) ? 0 : x >= 8 ? 3 : x >= 4 ? 2 : x >= 2 ? 1 : 0;
    if (byX >= level) return fmtTimes(x);
    return rank >= 100 ? "5-year high" : "top " + (100 - rank) + "%";
  }

  function classesOf(doc) { return (doc.classes || []).map(function (c) { return [c.key, c.name]; }); }
  function col(doc, cls, side) { return (doc.cols || {})[cls + "." + side] || []; }
  /* the four-week average of a column, as the engine takes it: all four weeks must carry a figure */
  function average4(values) {
    var out = [], i, j, s, ok;
    for (i = 0; i < values.length; i++) {
      if (i < 3) { out.push(null); continue; }
      s = 0; ok = true;
      for (j = i - 3; j <= i; j++) { if (!isNum(values[j])) { ok = false; break; } s += values[j]; }
      out.push(ok ? s / 4 : null);
    }
    return out;
  }
  /* the higher of the two sides' levels in a week, as a digit string like the engine's */
  function classLevels(doc, cls) {
    var a = ((doc.measured || {})[cls + ".deliver"] || {}).level || "", b = ((doc.measured || {})[cls + ".receive"] || {}).level || "", out = "", i, x, y;
    for (i = 0; i < Math.max(a.length, b.length); i++) {
      x = levelOf(a.charAt(i)); y = levelOf(b.charAt(i));
      out += x == null && y == null ? "-" : String(Math.max(x || 0, y || 0));
    }
    return out;
  }
  /* the first week on or after `from` and the last week on or before `to`: [first, last] (null if no week is in it) */
  function span(weeks, from, to) {
    var first = 0, last = weeks.length - 1;
    while (first <= last && weeks[first] < from) first++;
    while (last >= first && weeks[last] > to) last--;
    return first <= last ? [first, last] : null;
  }
  /* first and last index of a range: "all", a year ("1996"), years back ("20y") or two dates ("2008-09-03..2008-12-31") */
  function rangeOf(weeks, key) {
    var last = weeks.length - 1, m, a;
    if (key === "all" || !key) return [0, last];
    if (/^\d{4}$/.test(key)) { a = span(weeks, key + "-01-01", "9999"); return a ? [a[0], last] : [0, last]; }
    m = /^(\d+)y$/.exec(key);
    if (m) return [Math.max(0, last - 52 * (+m[1])), last];
    m = /^(\d{4}-\d{2}-\d{2})\.\.(\d{4}-\d{2}-\d{2})$/.exec(key);
    if (m) { a = span(weeks, m[1], m[2]); return a ? [a[0], Math.max(a[1], Math.min(last, a[0] + 8))] : [0, last]; }
    return [0, last];
  }
  function niceStep(span, most) {
    var raw = span / Math.max(1, most), p = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), f = raw / p;
    return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * p;
  }
  /* ticks for an axis in millions of dollars: {log, min, max, ticks} */
  function axis(values, log) {
    var v = values.filter(function (x) { return isNum(x) && (!log || x > 0); }), lo, hi, ticks = [], t, step;
    if (!v.length) return { log: !!log, min: log ? 1 : 0, max: 1, ticks: [] };
    hi = Math.max.apply(null, v); lo = Math.min.apply(null, v);
    if (log) {
      // from the power of ten under the smallest figure to the first of 1, 2, 3, 5 x a power of ten over the largest
      lo = Math.pow(10, Math.floor(Math.log(Math.max(lo, 1)) / Math.LN10));
      var p10 = Math.pow(10, Math.floor(Math.log(hi) / Math.LN10)), top = [1, 2, 3, 5, 10].filter(function (k) { return k * p10 >= hi * 1.04; })[0] || 10;
      hi = top * p10;
      if (hi <= lo) hi = lo * 10;
      for (t = lo; t <= hi * 1.0001; t *= 10) { ticks.push(t); if (hi / lo <= 300 && t * 3 < hi * 0.8) ticks.push(t * 3); }
      if (ticks[ticks.length - 1] < hi * 0.999 && hi / ticks[ticks.length - 1] >= 1.9) ticks.push(hi);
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
  /* year ticks between two week indexes, each at the first week of its year: at most `most`, on a 1 / 2 / 5 / 10-year step */
  function yearTicks(weeks, i0, i1, most) {
    var y0 = +weeks[i0].slice(0, 4), y1 = +weeks[i1].slice(0, 4), span = y1 - y0 + 1, step = span <= most ? 1 : span <= 2 * most ? 2 : span <= 5 * most ? 5 : 10, out = [], i, y;
    for (i = i0; i <= i1; i++) { y = +weeks[i].slice(0, 4); if (y % step === 0 && (i === 0 ? weeks[i].slice(5, 7) === "01" : +weeks[i - 1].slice(0, 4) !== y)) out.push([i, String(y)]); }
    return out;
  }
  /* the labels under a time axis: years first, months where the range is short enough to want them, and the range's own
     first month if nothing else names the left edge. No two closer than `room` units: [{i, x, text, anchor}] */
  function timeLabels(weeks, i0, i1, most, xOf, room) {
    var n = i1 - i0, kept = [], i, m, fits = function (x) { return kept.every(function (k) { return Math.abs(k.x - x) >= room; }); };
    yearTicks(weeks, i0, i1, most).forEach(function (t) { kept.push({ i: t[0], x: xOf(t[0]), text: t[1], anchor: "middle", year: true }); });
    if (n <= 130) for (i = Math.max(1, i0); i <= i1; i++) {
      m = weeks[i].slice(5, 7);
      if (m === weeks[i - 1].slice(5, 7) || m === "01" || (n > 60 && (+m) % 3 !== 1)) continue;
      if (fits(xOf(i))) kept.push({ i: i, x: xOf(i), text: MON[+m - 1], anchor: "middle" });
    }
    if (fits(xOf(i0) + room * 0.4)) kept.push({ i: i0, x: xOf(i0), text: MON[+weeks[i0].slice(5, 7) - 1] + " " + weeks[i0].slice(0, 4), anchor: "start" });
    kept.sort(function (a, b) { return a.i - b.i; });
    if (kept.length && !kept[0].year && kept[0].anchor !== "start") kept[0].text += " " + weeks[kept[0].i].slice(0, 4);     // a month that opens the axis says its year
    return kept;
  }
  /* runs of one level in a digit string between two indexes: [[from, to, level], ...] for levels 1..3 */
  function levelRuns(levels, i0, i1) {
    var out = [], i, lv, cur = null;
    for (i = i0; i <= i1; i++) {
      lv = levelOf(levels.charAt(i));
      if (lv && cur && cur[2] === lv && cur[1] === i - 1) cur[1] = i;
      else if (lv) { cur = [i, i, lv]; out.push(cur); }
    }
    return out;
  }
  /* put labels on up to `rows` lines without overlap; a label that fits nowhere is left out: [{x, w, text, row}] */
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
  function axisLabel(mn) { var b = mn / 1000; return "$" + (b >= 1 ? group(b) : String(+b.toFixed(2))) + "bn"; }

  /* ----------------------------------------------------------------------------------------------- the long view
     opt: {cls, sides: ["deliver","receive"], range, log, smooth}. Returns {svg, geo} - geo lets the page turn a
     pointer position back into a week. */
  function longChart(doc, opt) {
    var weeks = doc.weeks, W = 1180, L = 62, R = 16, T = 54, plotH = 330, stripTop = T + plotH + 10, B = 34 + 30, H = T + plotH + B;
    var r = rangeOf(weeks, opt.range), i0 = r[0], i1 = r[1], n = i1 - i0, pw = W - L - R;
    var xOf = function (i) { return L + (n ? (i - i0) / n : 0.5) * pw; };
    var sides = SIDES.filter(function (s) { return (opt.sides || ["deliver", "receive"]).indexOf(s[0]) >= 0; });
    var series = sides.map(function (s) { var v = col(doc, opt.cls, s[0]); return { key: s[0], name: s[1], ink: s[2], values: opt.smooth ? average4(v) : v }; });
    var shown = [];
    series.forEach(function (s) { for (var i = i0; i <= i1; i++) if (isNum(s.values[i])) shown.push(s.values[i]); });
    var ax = axis(shown, opt.log), svg = [], i;
    svg.push('<svg class="ftd-chart dlf-long" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Fails by week">');
    // the named weeks, shaded, with their short names above the plot where they fit
    var bands = (doc.episodes || []).filter(function (e) { return e.to >= weeks[i0] && e.from <= weeks[i1]; }).sort(function (a, b) { return a.from < b.from ? -1 : 1; });
    var labels = [];
    bands.forEach(function (e) {
      var a = span(weeks, e.from, e.to); if (!a) return;
      var x0 = xOf(Math.max(i0, a[0])), x1 = xOf(Math.min(i1, a[1]));
      svg.push('<rect class="dlf-band" data-ep="' + esc(e.id) + '" x="' + (x0 - 1).toFixed(1) + '" y="' + T + '" width="' + Math.max(2, x1 - x0 + 2).toFixed(1) + '" height="' + plotH + '" fill="#e8e2d4" opacity="0.09"><title>' + esc(e.name) + "</title></rect>");
      var text = SHORT[e.id] || e.name;
      labels.push({ id: e.id, x: (x0 + x1) / 2 - text.length * 3.1, w: text.length * 6.2, text: text, mid: (x0 + x1) / 2 });
    });
    var placed = placeLabels(labels, 3, L, W - R), mids = {};
    labels.forEach(function (l) { mids[l.id] = l.mid; });
    placed.forEach(function (l) {
      var y = 14 + l.row * 13;
      svg.push('<line x1="' + mids[l.id].toFixed(1) + '" y1="' + (y + 3) + '" x2="' + mids[l.id].toFixed(1) + '" y2="' + T + '" stroke="' + INK.line2 + '" stroke-width="1"/>');
      svg.push('<text class="dlf-ep" x="' + l.x.toFixed(1) + '" y="' + y + '">' + esc(l.text) + "</text>");
    });
    // grid and the money axis
    ax.ticks.forEach(function (t) {
      var y = yOf(ax, t, T, plotH);
      svg.push('<line x1="' + L + '" y1="' + y.toFixed(1) + '" x2="' + (W - R) + '" y2="' + y.toFixed(1) + '" stroke="' + INK.line + '" stroke-width="1"/>');
      svg.push('<text class="ftd-ax" x="' + (L - 8) + '" y="' + (y + 3.5).toFixed(1) + '" text-anchor="end">' + axisLabel(t) + "</text>");
    });
    // changes of the rules or of the report
    (doc.marks || []).forEach(function (m, k) {
      if (m.week < weeks[i0] || m.week > weeks[i1]) return;
      var at = (span(weeks, m.week, "9999") || [i1])[0], x = xOf(at);
      svg.push('<line class="dlf-mark" x1="' + x.toFixed(1) + '" y1="' + T + '" x2="' + x.toFixed(1) + '" y2="' + (T + plotH) + '" stroke="' + INK.acc + '" stroke-width="1" stroke-dasharray="2 4" opacity="0.7"><title>' + esc(m.text) + "</title></line>");
      svg.push('<text class="dlf-markno" x="' + (x + 3).toFixed(1) + '" y="' + (T + plotH - 5) + '">' + (k + 1) + "</text>");
    });
    // the lines
    series.forEach(function (s) {
      svg.push('<path class="dlf-line" data-side="' + s.key + '" d="' + pathOf(s.values, i0, i1, xOf, ax, T, plotH) + '" fill="none" stroke="' + s.ink + '" stroke-width="' + (n > 600 ? 1.3 : 2) + '" stroke-linejoin="round"/>');
    });
    // the alarm strip under the plot: the class's level week by week (the higher of its two sides), taller the higher
    var stripH = 18;
    svg.push('<rect x="' + L + '" y="' + stripTop + '" width="' + pw + '" height="' + stripH + '" fill="' + LEVELS[0][2] + '" opacity="0.35"/>');
    levelRuns(classLevels(doc, opt.cls), i0, i1).forEach(function (run) {
      var x0 = Math.max(L, xOf(run[0]) - (n ? pw / n / 2 : 0)), x1 = Math.min(W - R, xOf(run[1]) + (n ? pw / n / 2 : 0)), h = stripH * RISE[run[2]];
      svg.push('<rect class="dlf-alarm" data-level="' + run[2] + '" x="' + x0.toFixed(1) + '" y="' + (stripTop + stripH - h).toFixed(1) + '" width="' + Math.max(1.2, x1 - x0).toFixed(1) + '" height="' + h.toFixed(1) + '" fill="' + LEVELS[run[2]][2] + '"/>');
    });
    svg.push('<text class="ftd-ax" x="' + (L - 8) + '" y="' + (stripTop + 12) + '" text-anchor="end">alarm</text>');
    // years
    var axY = stripTop + stripH + 14;
    timeLabels(weeks, i0, i1, 14, xOf, 46).forEach(function (t) {
      svg.push('<line x1="' + t.x.toFixed(1) + '" y1="' + (T + plotH) + '" x2="' + t.x.toFixed(1) + '" y2="' + (T + plotH + 4) + '" stroke="' + INK.line2 + '"/>');
      svg.push('<text class="ftd-ax dlf-time" x="' + t.x.toFixed(1) + '" y="' + axY + '" text-anchor="' + t.anchor + '"' + (t.year || t.anchor === "start" ? "" : ' opacity="0.75"') + ">" + t.text + "</text>");
    });
    svg.push('<line class="dlf-cross" x1="0" y1="' + T + '" x2="0" y2="' + (stripTop + stripH) + '" stroke="' + INK.txt + '" stroke-width="1" opacity="0"/>');
    svg.push('<rect class="ftd-hit dlf-hit" x="' + L + '" y="' + T + '" width="' + pw + '" height="' + (stripTop + stripH - T) + '" fill="transparent"/>');
    svg.push("</svg>");
    return { svg: svg.join(""), geo: { W: W, L: L, pw: pw, i0: i0, i1: i1 }, axis: ax, labels: placed.map(function (l) { return l.id; }), series: series.map(function (s) { return s.key; }),
      modes: { x: weeks.slice(i0, i1 + 1), series: series.map(function (s) { return s.values.slice(i0, i1 + 1); }), names: series.map(function (s) { return s.name; }), colors: series.map(function (s) { return s.ink; }), label: "Fails, $mn" } };
  }
  /* what the line under the chart says of one week */
  function readWeek(doc, cls, i) {
    var weeks = doc.weeks, parts = ["<b>Week to " + day(weeks[i]) + "</b>"], lv = null;
    SIDES.forEach(function (s) {
      var v = col(doc, cls, s[0])[i], m = (doc.measured || {})[cls + "." + s[0]] || {}, x = (m.x || [])[i], rank = (m.rank || [])[i], one = levelOf((m.level || "").charAt(i));
      if (one != null) lv = Math.max(lv || 0, one);
      parts.push('<span><i style="background:' + s[2] + '"></i>' + s[1].toLowerCase() + " <b>" + fmtBn(v) + "</b>" + (isNum(x) ? " · 4 weeks " + fmtTimes(x) + " normal" : "") + (isNum(rank) ? " · rank " + rank : "") + "</span>");
    });
    parts.push(chip(lv));
    var ep = (doc.episodes || []).filter(function (e) { return e.from <= weeks[i] && weeks[i] <= e.to; })[0];
    if (ep) parts.push("<em>" + esc(ep.name) + "</em>");
    return parts.join(" ");
  }

  /* ------------------------------------------------------------------------------------------------- the alarm map
     One row a class (the higher of its two sides), every week of the range. */
  function alarmMap(doc, rangeKey) {
    var weeks = doc.weeks, W = 1180, L = 118, R = 16, T = 8, rowH = 22, gap = 6, r = rangeOf(weeks, rangeKey), i0 = r[0], i1 = r[1], n = i1 - i0, pw = W - L - R;
    var rows = classesOf(doc), H = T + rows.length * (rowH + gap) + 22, svg = [], cell = n ? pw / n : pw;
    var xOf = function (i) { return L + (n ? (i - i0) / n : 0.5) * pw; };
    svg.push('<svg class="ftd-chart dlf-map" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Alarm level of every class by week">');
    rows.forEach(function (c, k) {
      var y = T + k * (rowH + gap), lv = classLevels(doc, c[0]), first = 0;
      while (first < lv.length && lv.charAt(first) === "-") first++;
      svg.push('<text class="dlf-rowname" x="' + (L - 10) + '" y="' + (y + rowH / 2 + 4) + '" text-anchor="end">' + esc(c[1]) + "</text>");
      if (first <= i1) svg.push('<rect x="' + xOf(Math.max(i0, first)).toFixed(1) + '" y="' + y + '" width="' + (xOf(i1) - xOf(Math.max(i0, first)) + cell / 2).toFixed(1) + '" height="' + rowH + '" rx="2" fill="' + LEVELS[0][2] + '" opacity="0.38"/>');
      levelRuns(lv, i0, i1).forEach(function (run) {
        var x0 = Math.max(L, xOf(run[0]) - cell / 2), x1 = Math.min(W - R, xOf(run[1]) + cell / 2), h = rowH * RISE[run[2]];
        svg.push('<rect class="dlf-cell" data-class="' + c[0] + '" data-level="' + run[2] + '" x="' + x0.toFixed(1) + '" y="' + (y + rowH - h).toFixed(1) + '" width="' + Math.max(1.2, x1 - x0).toFixed(1) + '" height="' + h.toFixed(1) + '" fill="' + LEVELS[run[2]][2] + '"/>');
      });
    });
    var axY = T + rows.length * (rowH + gap) + 10;
    timeLabels(weeks, i0, i1, 18, xOf, 46).forEach(function (t) {
      if (t.year) svg.push('<line x1="' + t.x.toFixed(1) + '" y1="' + T + '" x2="' + t.x.toFixed(1) + '" y2="' + (axY - 12) + '" stroke="' + INK.panel + '" stroke-width="1" opacity="0.55"/>');
      svg.push('<text class="ftd-ax dlf-time" x="' + t.x.toFixed(1) + '" y="' + axY + '" text-anchor="' + t.anchor + '">' + t.text + "</text>");
    });
    svg.push('<line class="dlf-cross" x1="0" y1="' + T + '" x2="0" y2="' + (axY - 14) + '" stroke="' + INK.txt + '" stroke-width="1" opacity="0"/>');
    svg.push('<rect class="ftd-hit dlf-hit" x="' + L + '" y="' + T + '" width="' + pw + '" height="' + (axY - 14 - T) + '" fill="transparent"/>');
    svg.push("</svg>");
    return { svg: svg.join(""), geo: { W: W, L: L, pw: pw, i0: i0, i1: i1 } };
  }
  function readMap(doc, i) {
    var weeks = doc.weeks, parts = ["<b>Week to " + day(weeks[i]) + "</b>"];
    classesOf(doc).forEach(function (c) {
      var lv = levelOf(classLevels(doc, c[0]).charAt(i));
      if (lv != null) parts.push("<span>" + esc(c[1]) + " " + chip(lv) + "</span>");
    });
    var ep = (doc.episodes || []).filter(function (e) { return e.from <= weeks[i] && weeks[i] <= e.to; })[0];
    if (ep) parts.push("<em>" + esc(ep.name) + "</em>");
    return parts.join(" ");
  }

  /* --------------------------------------------------------------------------------------------- this week's tiles */
  function meter(x) {
    // 0 .. 8 times normal on a scale that gives each doubling the same room; the marks are the levels' lines
    var W = 220, f = function (v) { return 8 + (W - 16) * Math.max(0, Math.min(1, Math.log(Math.max(v, 0.25) / 0.25) / Math.log(16 / 0.25))); };
    var s = '<svg class="dlf-meter" viewBox="0 0 ' + W + ' 26" role="img" aria-label="' + (isNum(x) ? fmtTimes(x) + " normal" : "not measured") + '">';
    [[0.25, 2, 0], [2, 4, 1], [4, 8, 2], [8, 16, 3]].forEach(function (b) { s += '<rect x="' + f(b[0]).toFixed(1) + '" y="9" width="' + (f(b[1]) - f(b[0]) - 1.5).toFixed(1) + '" height="6" rx="1.5" fill="' + LEVELS[b[2]][2] + '" opacity="' + (b[2] ? 0.85 : 0.6) + '"/>'; });
    [[1, "1×"], [2, "2×"], [4, "4×"], [8, "8×"]].forEach(function (t) { s += '<text class="ftd-ax" x="' + f(t[0]).toFixed(1) + '" y="25" text-anchor="middle">' + t[1] + "</text>"; });
    if (isNum(x)) s += '<path d="M' + f(x).toFixed(1) + " 8l-4.5-7h9z" + '" fill="' + INK.txt + '" stroke="' + INK.panel + '" stroke-width="1"/>';
    return s + "</svg>";
  }
  function nowHtml(doc) {
    return (doc.classes || []).map(function (c) {
      var rows = SIDES.map(function (s) {
        var v = c[s[0]];
        if (!v) return "";
        var up = isNum(v.change_usd_mn) && v.change_usd_mn > 0;
        return '<div class="dlf-side" data-side="' + s[0] + '"><span class="dlf-sl"><i style="background:' + s[2] + '"></i>' + s[1] + '</span><span class="dlf-sv">' + fmtBn(v.usd_mn) + '</span><span class="dlf-sc">' +
          (isNum(v.change_usd_mn) ? (up ? "▲ " : v.change_usd_mn < 0 ? "▼ " : "") + fmtSignedBn(v.change_usd_mn) + " on the week" : "") + "</span></div>" +
          '<div class="dlf-m">' + meter(v.x) + '<span class="dlf-mt">four weeks: <b>' + fmtTimes(v.x) + "</b> normal · " + esc(rankWords(v.rank_5y)) + "</span></div>";
      }).join("");
      var worst = SIDES.map(function (s) { return c[s[0]]; }).filter(Boolean).sort(function (a, b) { return (b.level || 0) - (a.level || 0) || (b.pct_5y || 0) - (a.pct_5y || 0); })[0] || {};
      var since = c.level && worst.week ? (worst.highest_on_record ? "This week is the highest on record." : worst.pct_5y >= 90 && worst.not_this_high_since ? "A week this high was last seen on " + day(worst.not_this_high_since) + "." : "") : "";
      return '<div class="ftd-tile dlf-tile" data-class="' + esc(c.key) + '" data-level="' + (c.level == null ? "none" : LEVELS[c.level][0]) + '"><div class="dlf-th"><span class="ftd-tl">' + esc(c.name) + "</span>" + chip(c.level) + "</div>" + rows +
        (c.level ? '<div class="ftd-ts">' + (worst.weeks_at_or_above_elevated > 1 ? "Above normal for " + worst.weeks_at_or_above_elevated + " weeks. " : "") + since + "</div>" : "") +
        '<button type="button" class="ftd-link dlf-open" data-dlopen="' + esc(c.key) + '">chart since ' + esc(String(c.from || "").slice(0, 4)) + "</button></div>";
    }).join("");
  }
  function statusHtml(doc) {
    var h = doc.headline || {}, q = doc.quality || {}, above = (doc.classes || []).filter(function (c) { return c.level; });
    var s = "<b>Week to " + day(doc.as_of) + "</b> is the newest the New York Fed has published" + (q.late ? " <b>(" + q.days_old + " days old: later than usual)</b>" : "") + ". " +
      group(h.weeks || (doc.weeks || []).length) + " weeks since " + day(h.first_week || (doc.weeks || [])[0]) + ". ";
    s += above.length ? "Above normal now: " + above.map(function (c) { return "<b>" + esc(c.name) + "</b> " + chip(c.level); }).join(", ") + "." : "Every class is at its normal level.";
    return s;
  }

  /* --------------------------------------------------------------------------------------------- the named episodes */
  function episodeCard(doc, ep, cls) {
    var weeks = doc.weeks, a = span(weeks, ep.from, ep.to) || [0, 0], end = a[1], W = 340, H = 150, L = 8, R = 8, T = 16, plotH = 96, i;
    var i0 = Math.max(0, a[0] - 26), i1 = Math.min(weeks.length - 1, end + 26), n = i1 - i0, pw = W - L - R, xOf = function (j) { return L + (n ? (j - i0) / n : 0.5) * pw; };
    var all = [], series = SIDES.map(function (s) { var v = col(doc, cls, s[0]); for (i = i0; i <= i1; i++) if (isNum(v[i])) all.push(v[i]); return { key: s[0], ink: s[2], values: v }; });
    var info = (ep.series || {})[cls + ".deliver"], svg = [];
    if (!all.length || !info) return '<div class="dlf-card dlf-none"><div class="dlf-ct">' + esc(ep.name) + '</div><div class="ftd-ts">' + day(ep.from) + " to " + day(ep.to) + '</div><p class="ftd-fine">Not collected for this class in those weeks.</p></div>';
    var ax = axis(all, false);
    svg.push('<svg class="ftd-chart dlf-mini" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(ep.name) + '">');
    svg.push('<rect x="' + (xOf(a[0]) - 1).toFixed(1) + '" y="' + T + '" width="' + Math.max(2, xOf(end) - xOf(a[0]) + 2).toFixed(1) + '" height="' + plotH + '" fill="#e8e2d4" opacity="0.09"/>');
    svg.push('<line x1="' + L + '" y1="' + (T + plotH) + '" x2="' + (W - R) + '" y2="' + (T + plotH) + '" stroke="' + INK.line2 + '"/>');
    series.forEach(function (s) { svg.push('<path d="' + pathOf(s.values, i0, i1, xOf, ax, T, plotH) + '" fill="none" stroke="' + s.ink + '" stroke-width="1.8" stroke-linejoin="round"/>'); });
    var top = (span(weeks, info.top_week, info.top_week) || [a[0]])[0], ty = yOf(ax, info.top_usd_mn, T, plotH), tx = xOf(top), left = tx > W * 0.62;
    svg.push('<circle cx="' + tx.toFixed(1) + '" cy="' + ty.toFixed(1) + '" r="3.6" fill="' + SIDES[0][2] + '" stroke="' + INK.panel + '" stroke-width="2"/>');
    svg.push('<text class="dlf-peak" x="' + (tx + (left ? -8 : 8)).toFixed(1) + '" y="' + Math.max(T + 9, ty + 3).toFixed(1) + '" text-anchor="' + (left ? "end" : "start") + '">' + fmtBn(info.top_usd_mn) + "</text>");
    var lv = classLevels(doc, cls), y = T + plotH + 6, sh = 10;
    svg.push('<rect x="' + L + '" y="' + y + '" width="' + pw + '" height="' + sh + '" fill="' + LEVELS[0][2] + '" opacity="0.35"/>');
    levelRuns(lv, i0, i1).forEach(function (run) {
      var x0 = Math.max(L, xOf(run[0]) - pw / n / 2), x1 = Math.min(W - R, xOf(run[1]) + pw / n / 2), h = sh * RISE[run[2]];
      svg.push('<rect x="' + x0.toFixed(1) + '" y="' + (y + sh - h).toFixed(1) + '" width="' + Math.max(1.2, x1 - x0).toFixed(1) + '" height="' + h.toFixed(1) + '" fill="' + LEVELS[run[2]][2] + '"/>');
    });
    svg.push('<text class="ftd-ax" x="' + L + '" y="' + (H - 4) + '">' + shortDay(weeks[i0]) + " " + weeks[i0].slice(0, 4) + "</text>");
    svg.push('<text class="ftd-ax" x="' + (W - R) + '" y="' + (H - 4) + '" text-anchor="end">' + shortDay(weeks[i1]) + " " + weeks[i1].slice(0, 4) + "</text>");
    svg.push("</svg>");
    var words = "Most not delivered in a week: <b>" + fmtBn(info.top_usd_mn) + "</b> to " + day(info.top_week) + (isNum(info.top_over_normal) ? ", " + info.top_over_normal.toFixed(1) + " times the usual week of the year before" : "") + ". " +
      (info.level ? "The four-week average reached " + fmtTimes(info.x) + " normal" + (info.rank >= 100 ? ", a five-year high" : info.rank >= 95 ? ", above " + info.rank + "% of the five years before" : "") +
        (info.alarm_from ? "; above normal from " + day(info.alarm_from) + " to " + day(info.alarm_to) : "") + "." : "It stayed at its normal level.");
    return '<div class="dlf-card" data-ep="' + esc(ep.id) + '" data-level="' + LEVELS[info.level || 0][0] + '"><div class="dlf-th"><span class="dlf-ct">' + esc(ep.name) + "</span>" + chip(info.level || 0) + '</div><div class="ftd-ts">' + day(ep.from) + " to " + day(ep.to) + "</div>" +
      svg.join("") + '<p class="ftd-fine dlf-cw">' + words + '</p><button type="button" class="ftd-link dlf-zoom" data-dlzoom="' + esc(weeks[i0] + ".." + weeks[i1]) + '" data-dlclass="' + esc(cls) + '">open on the long chart</button></div>';
  }
  /* every episode against every class: which class moved, and how far */
  function crisisTable(doc) {
    var classes = classesOf(doc), h = '<table class="ftd-table dlf-matrix"><thead><tr><th class="l">Named stretch</th><th class="l">Dates</th>' + classes.map(function (c) { return "<th>" + esc(c[1]) + "</th>"; }).join("") + "</tr></thead><tbody>";
    (doc.episodes || []).forEach(function (e) {
      h += '<tr><td class="l"><button type="button" class="ftd-link dlf-zoom" data-dlzoom="' + esc(e.from + ".." + e.to) + '" data-dlpad="26">' + esc(e.name) + '</button></td><td class="l">' + shortDay(e.from) + " – " + day(e.to) + "</td>";
      classes.forEach(function (c) {
        var d = (e.series || {})[c[0] + ".deliver"], r = (e.series || {})[c[0] + ".receive"], pick = !d ? r : !r ? d : (r.level > d.level ? r : d);
        h += !pick ? '<td class="dlf-na">not collected</td>' : '<td data-level="' + LEVELS[pick.level || 0][0] + '"><span class="dlf-lv"><i style="background:' + LEVELS[pick.level || 0][2] + '"></i>' + esc(reason(pick.x, pick.rank, pick.level)) + '</span> <span class="dlf-pk">' + fmtBn(d ? d.top_usd_mn : r.top_usd_mn) + "</span></td>";
      });
      h += "</tr>";
    });
    return h + "</tbody></table>";
  }

  /* ---------------------------------------------------------------------------------------------- every alarm, listed */
  function alarmRows(doc, floor, cls) {
    var names = {}; classesOf(doc).forEach(function (c) { names[c[0]] = c[1]; });
    return (doc.alarms || []).filter(function (a) { return a.level >= floor && (!cls || cls === "any" || a.series.split(".")[0] === cls); })
      .map(function (a) { var p = a.series.split("."); return { cls: p[0], name: names[p[0]] || p[0], side: p[1], from: a.from, to: a.to, weeks: a.weeks, level: a.level, x: a.x, x_week: a.x_week, rank: a.rank, high: a.five_year_high, top: a.top_usd_mn, top_week: a.top_week }; })
      .sort(function (a, b) { return a.from < b.from ? 1 : a.from > b.from ? -1 : a.name < b.name ? -1 : 1; });
  }
  var ALARM_COLS = [["name", "Class", "text"], ["side", "Side", "text"], ["from", "From", "date"], ["to", "To", "date"], ["weeks", "Weeks", "int"], ["level", "Level", "level"], ["x", "Most times normal", "x"],
    ["rank", "Five-year rank", "int"], ["top", "Largest week", "bn"], ["top_week", "Week of it", "date"]];
  function sortRows(rows, key, dir) {
    return rows.slice().sort(function (a, b) {
      var x = a[key], y = b[key], nx = x == null || x === "", ny = y == null || y === "";
      if (nx || ny) return nx && ny ? 0 : nx ? 1 : -1;
      return (x < y ? -1 : x > y ? 1 : 0) * dir;
    });
  }
  function alarmsTable(rows, state, limit) {
    var shown = limit ? rows.slice(0, limit) : rows, h = '<table class="ftd-table dlf-alarms"><thead><tr>' + ALARM_COLS.map(function (c) {
      return '<th class="' + (c[2] === "text" ? "l " : "") + (state.sort === c[0] ? "on" : "") + '" data-dlsort="' + c[0] + '">' + esc(c[1]) + (state.sort === c[0] ? (state.dir > 0 ? " ▲" : " ▼") : "") + "</th>"; }).join("") + "</tr></thead><tbody>";
    shown.forEach(function (r) {
      h += "<tr>" + ALARM_COLS.map(function (c) {
        var v = r[c[0]];
        if (c[0] === "name") return '<td class="l"><button type="button" class="ftd-link dlf-zoom" data-dlzoom="' + esc(r.from + ".." + r.to) + '" data-dlclass="' + esc(r.cls) + '" data-dlpad="26">' + esc(v) + "</button></td>";
        if (c[2] === "text") return '<td class="l">' + esc(c[0] === "side" ? "to " + v : v) + "</td>";
        if (c[2] === "date") return "<td>" + day(v) + "</td>";
        if (c[2] === "level") return "<td>" + chip(v) + "</td>";
        if (c[2] === "x") return "<td>" + fmtTimes(v) + "</td>";
        if (c[2] === "bn") return "<td>" + fmtBn(v) + "</td>";
        return "<td>" + (isNum(v) ? (c[0] === "rank" && v >= 100 ? "100 (five-year high)" : group(v)) : "–") + "</td>";
      }).join("") + "</tr>";
    });
    return h + "</tbody></table>";
  }

  /* --------------------------------------------------------------------------------------------------- every week */
  var WEEK_FIELDS = ["treasury.deliver", "treasury.receive", "agency.deliver", "agency.receive", "mbs.deliver", "mbs.receive", "corporate.deliver", "corporate.receive", "all.deliver", "all.receive"];
  var WEEK_HEADS = ["Treasuries", "Agency debt", "Agency MBS", "Corporate", "All four"];
  var DETAIL_FIELDS = ["treasury_ex_tips.deliver", "treasury_ex_tips.receive", "tips.deliver", "tips.receive", "corporate_only.deliver", "corporate_only.receive", "other_mbs.deliver", "other_mbs.receive"];
  function weekRows(doc, q) {
    var weeks = doc.weeks || [], out = [], i, need = String(q || "").trim();
    for (i = weeks.length - 1; i >= 0; i--) if (!need || weeks[i].indexOf(need) === 0 || day(weeks[i]).toLowerCase().indexOf(need.toLowerCase()) >= 0) out.push(i);
    return out;
  }
  function weeksTable(doc, idx, limit) {
    var shown = limit ? idx.slice(0, limit) : idx, cols = doc.cols || {}, h = '<table class="ftd-table dlf-weeks"><thead><tr><th class="l" rowspan="2">Week to</th>' +
      WEEK_HEADS.map(function (t) { return '<th colspan="2" class="dlf-pair">' + t + "</th>"; }).join("") + "<th rowspan=\"2\">Level</th></tr><tr>" +
      WEEK_HEADS.map(function () { return "<th>deliver</th><th>receive</th>"; }).join("") + "</tr></thead><tbody>";
    var levels = classesOf(doc).map(function (c) { return classLevels(doc, c[0]); });
    shown.forEach(function (i) {
      var lv = null;
      levels.forEach(function (s) { var one = levelOf(s.charAt(i)); if (one != null) lv = Math.max(lv || 0, one); });
      h += '<tr><td class="l">' + day(doc.weeks[i]) + "</td>" + WEEK_FIELDS.map(function (f) { return "<td>" + fmtBn((cols[f] || [])[i]) + "</td>"; }).join("") + "<td>" + chip(lv) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }
  function csv(doc) {
    var have = doc.cols || {}, names = WEEK_FIELDS.concat(DETAIL_FIELDS).filter(function (n) { return have[n]; }).concat(Object.keys(have).filter(function (n) { return WEEK_FIELDS.indexOf(n) < 0 && DETAIL_FIELDS.indexOf(n) < 0; }).sort()), lines = [["week_to"].concat(names.map(function (n) { return n.replace(".", "_") + "_usd_mn"; })).join(",")], i;
    for (i = 0; i < (doc.weeks || []).length; i++) lines.push([doc.weeks[i]].concat(names.map(function (n) { var v = doc.cols[n][i]; return v == null ? "" : v; })).join(","));
    return lines.join("\n") + "\n";
  }

  /* ----------------------------------------------------------------------------------------------- the daily series */
  function dailyChart(daily) {
    if (!daily || !(daily.dates || []).length) return null;
    var dates = daily.dates, values = daily.usd.map(function (v) { return isNum(v) ? v / 1e6 : null; }), n = dates.length - 1, W = 1180, L = 62, R = 16, T = 12, plotH = 190, H = T + plotH + 30, pw = W - L - R, i, s, k, ok;
    var avg = values.map(function (_, j) { if (j < 19) return null; s = 0; ok = true; for (k = j - 19; k <= j; k++) { if (!isNum(values[k])) { ok = false; break; } s += values[k]; } return ok ? s / 20 : null; });
    var ax = axis(values, false), xOf = function (j) { return L + (n ? j / n : 0.5) * pw; }, svg = ['<svg class="ftd-chart dlf-daily" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Daily Treasury fails at the clearing house">'];
    ax.ticks.forEach(function (t) {
      var y = yOf(ax, t, T, plotH);
      svg.push('<line x1="' + L + '" y1="' + y.toFixed(1) + '" x2="' + (W - R) + '" y2="' + y.toFixed(1) + '" stroke="' + INK.line + '"/><text class="ftd-ax" x="' + (L - 8) + '" y="' + (y + 3.5).toFixed(1) + '" text-anchor="end">' + axisLabel(t) + "</text>");
    });
    var bw = Math.max(1, Math.min(6, pw / (n + 1) - 1));
    for (i = 0; i <= n; i++) if (isNum(values[i])) { var y = yOf(ax, values[i], T, plotH); svg.push('<rect class="dlf-day" x="' + (xOf(i) - bw / 2).toFixed(1) + '" y="' + y.toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.max(0.5, T + plotH - y).toFixed(1) + '" fill="#3987e5" opacity="0.55"/>'); }
    svg.push('<path d="' + pathOf(avg, 0, n, xOf, ax, T, plotH) + '" fill="none" stroke="' + INK.txt + '" stroke-width="2" stroke-linejoin="round"/>');
    var last = "";
    for (i = 0; i <= n; i++) if (dates[i].slice(0, 7) !== last) { last = dates[i].slice(0, 7); if (i > 0 || dates[i].slice(8) <= "05") svg.push('<text class="ftd-ax" x="' + xOf(i).toFixed(1) + '" y="' + (T + plotH + 16) + '" text-anchor="middle">' + MON[+dates[i].slice(5, 7) - 1] + (dates[i].slice(5, 7) === "01" ? " " + dates[i].slice(0, 4) : "") + "</text>"); }
    svg.push('<line class="dlf-cross" x1="0" y1="' + T + '" x2="0" y2="' + (T + plotH) + '" stroke="' + INK.txt + '" stroke-width="1" opacity="0"/><rect class="ftd-hit dlf-hit" x="' + L + '" y="' + T + '" width="' + pw + '" height="' + plotH + '" fill="transparent"/></svg>');
    return { svg: svg.join(""), geo: { W: W, L: L, pw: pw, i0: 0, i1: n }, values: values, avg: avg };
  }

  /* -------------------------------------------------------------------------------------------------------- the page */
  function mount(win, opt) {
    opt = opt || {};
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, loading = null;
    var S = { cls: "treasury", sides: ["deliver", "receive"], range: "all", log: true, smooth: false, crisis: "treasury", floor: 2, acls: "any", asort: "from", adir: -1, alimit: 60, wq: "", wlimit: 104 };
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function seg(id, items, on, attr) {
      var el = $(id); if (!el) return;
      el.innerHTML = items.map(function (it) { return '<button type="button" data-dl' + attr + '="' + esc(it[0]) + '"' + (String(it[0]) === String(on) ? ' class="on"' : "") + ">" + esc(it[1]) + "</button>"; }).join("");
    }
    function hover(hostId, readId, geo, text, rest) {
      var host = $(hostId), read = $(readId); if (!host || !read) return;
      var svg = host.querySelector("svg"), hit = host.querySelector(".dlf-hit"), cross = host.querySelector(".dlf-cross"); if (!svg || !hit) return;
      read.innerHTML = rest;
      var at = function (ev) {
        var box = svg.getBoundingClientRect(); if (!box.width) return;
        var x = (ev.clientX - box.left) / box.width * geo.W, f = Math.max(0, Math.min(1, (x - geo.L) / geo.pw)), i = Math.round(geo.i0 + f * (geo.i1 - geo.i0)), cx = geo.L + (geo.i1 > geo.i0 ? (i - geo.i0) / (geo.i1 - geo.i0) : 0.5) * geo.pw;
        cross.setAttribute("x1", cx); cross.setAttribute("x2", cx); cross.setAttribute("opacity", "0.55");
        read.innerHTML = text(i);
      };
      hit.addEventListener("mousemove", at); hit.addEventListener("click", at);
      hit.addEventListener("mouseleave", function () { cross.setAttribute("opacity", "0"); read.innerHTML = rest; });
    }
    function drawLong() {
      var c = longChart(D, S), names = {}; classesOf(D).forEach(function (x) { names[x[0]] = x[1]; });
      $("dlf-long").innerHTML = c.svg;
      try { if (c.modes.x.length >= 6) (win.__jhcmQ = win.__jhcmQ || []).push([$("dlf-long"), c.modes]); } catch (e) {}
      seg("dlf-class", classesOf(D), S.cls, "cls");
      seg("dlf-side", [["both", "Both sides"], ["deliver", "To deliver"], ["receive", "To receive"]], S.sides.length > 1 ? "both" : S.sides[0], "side");
      seg("dlf-range", RANGES.concat(/\.\./.test(S.range) ? [[S.range, shortDay(S.range.slice(0, 10)) + " " + S.range.slice(0, 4) + " – " + shortDay(S.range.slice(12)) + " " + S.range.slice(12, 16)]] : []), S.range, "range");
      seg("dlf-scale", [["log", "Each step ten times"], ["linear", "Even steps"]], S.log ? "log" : "linear", "scale");
      seg("dlf-smooth", [["week", "Week by week"], ["avg", "Four-week average"]], S.smooth ? "avg" : "week", "smooth");
      $("dlf-legend").innerHTML = SIDES.filter(function (s) { return S.sides.indexOf(s[0]) >= 0; }).map(function (s) { return '<span class="ftd-cls"><i style="background:' + s[2] + '"></i>' + esc(names[S.cls] || S.cls) + " " + s[1].toLowerCase() + "</span>"; }).join("") +
        LEVELS.slice(1).map(function (l) { return '<span class="ftd-cls"><i style="background:' + l[2] + '"></i>' + l[1] + "</span>"; }).join("") + '<span class="ftd-cls dlf-bandkey"><i></i>named weeks</span>';
      hover("dlf-long", "dlf-long-read", c.geo, function (i) { return readWeek(D, S.cls, i); }, readWeek(D, S.cls, c.geo.i1));
      $("dlf-marks").innerHTML = (D.marks || []).map(function (m, k) { return "<li><b>" + (k + 1) + "</b> " + day(m.week) + ": " + esc(m.text) + "</li>"; }).join("");
    }
    function drawMap() {
      var m = alarmMap(D, S.range);
      $("dlf-map").innerHTML = m.svg;
      hover("dlf-map", "dlf-map-read", m.geo, function (i) { return readMap(D, i); }, readMap(D, m.geo.i1));
    }
    function drawCrises() {
      seg("dlf-crisis-class", classesOf(D), S.crisis, "crisis");
      $("dlf-crises").innerHTML = (D.episodes || []).map(function (e) { return episodeCard(D, e, S.crisis); }).join("");
      $("dlf-matrix").innerHTML = crisisTable(D);
    }
    function drawAlarms() {
      var rows = sortRows(alarmRows(D, S.floor, S.acls), S.asort, S.adir);
      seg("dlf-floor", [[1, "Elevated and above"], [2, "High and extreme"], [3, "Extreme only"]], S.floor, "floor");
      seg("dlf-acls", [["any", "Every class"]].concat(classesOf(D)), S.acls, "acls");
      $("dlf-alarm-count").textContent = group(rows.length) + " stretches" + (S.alimit && rows.length > S.alimit ? ", the first " + S.alimit + " shown" : "");
      $("dlf-alarm-more").hidden = !(S.alimit && rows.length > S.alimit);
      $("dlf-alarm-more").textContent = "Show all " + group(rows.length);
      $("dlf-alarms").innerHTML = alarmsTable(rows, { sort: S.asort, dir: S.adir }, S.alimit);
    }
    function drawWeeks() {
      var idx = weekRows(D, S.wq);
      $("dlf-week-count").textContent = group(idx.length) + " weeks" + (S.wlimit && idx.length > S.wlimit ? ", the newest " + S.wlimit + " shown" : "");
      $("dlf-week-more").hidden = !(S.wlimit && idx.length > S.wlimit);
      $("dlf-week-more").textContent = "Show all " + group(idx.length);
      $("dlf-weeks").innerHTML = weeksTable(D, idx, S.wlimit);
    }
    function drawDaily() {
      var c = dailyChart(D.daily), host = $("dlf-daily"), sec = $("s-dl-daily");
      if (!c) { if (sec) { sec.setAttribute("data-dl-empty", "1"); sec.hidden = true; } return; }
      host.innerHTML = c.svg;
      try { if (D.daily.dates.length >= 6) (win.__jhcmQ = win.__jhcmQ || []).push([host, { x: D.daily.dates, series: [c.values, c.avg], names: ["Daily", "20-day average"], colors: ["#3987e5", INK.txt], label: "Daily Treasury fails, $mn" }]); } catch (e) {}
      var dates = D.daily.dates, text = function (i) { return "<b>" + day(dates[i]) + "</b> <span>" + fmtBn(c.values[i]) + " failed that day</span>" + (isNum(c.avg[i]) ? " <span>20-day average " + fmtBn(c.avg[i]) + "</span>" : ""); };
      hover("dlf-daily", "dlf-daily-read", c.geo, text, text(dates.length - 1));
    }
    function drawAll() {
      $("dlf-status").innerHTML = statusHtml(D);
      $("dlf-now").innerHTML = nowHtml(D);
      drawLong(); drawMap(); drawCrises(); drawAlarms(); drawDaily(); drawWeeks();
      $("dlf-notes").innerHTML = (D.notes || []).map(function (n) { return "<li>" + esc(n) + "</li>"; }).join("");
      var src = D.sources || {}, f = src.file || {}, sv = src.service || {}, p = src.present || {};
      $("dlf-sources").innerHTML = "<li>July 1990 – January 1998: " + esc(f.title || "the New York Fed's fails file") + ", read from the Internet Archive's copy of " + esc(String(f.archive_copy || "").slice(0, 8).replace(/(\d{4})(\d{2})(\d{2})/, "$1-$2-$3")) + ".</li>" +
        "<li>January 1998 – March 2013: " + esc(sv.title || "the New York Fed's dealer statistics service") + ".</li><li>April 2013 on: " + esc(p.title || "the New York Fed's dealer statistics") + ", as " + esc(p.kept_by || "the research engine") + " keeps it.</li>";
    }
    function zoom(range, cls, pad) {
      if (cls && cls !== "any") S.cls = cls;
      if (pad && /\.\./.test(range)) { var a = span(D.weeks, range.slice(0, 10), range.slice(12)); if (a) range = D.weeks[Math.max(0, a[0] - (+pad))] + ".." + D.weeks[Math.min(D.weeks.length - 1, a[1] + (+pad))]; }
      S.range = range; S.log = false; drawLong(); drawMap();
      var sec = $("s-dl-long"); if (sec && sec.scrollIntoView) sec.scrollIntoView({ block: "start" });
    }
    function show() {
      if (D) return Promise.resolve(D);
      /* the page's pictures read the same document first; their copy is used once, then this view asks for its own */
      var pre = opt.docP; opt.docP = null;
      if (!loading) loading = (opt.doc ? Promise.resolve(opt.doc) : pre ? pre.then(function (d) { return d || get(KEY); }) : get(KEY)).then(function (d) {
        if (!d || !(d.weeks || []).length || !d.cols) throw new Error("no weeks");
        D = d; drawAll(); return d;
      }).catch(function (e) { loading = null; $("dlf-status").innerHTML = "<b>The dealers document could not be read</b> (" + esc(e && e.message || e) + "). Nothing is shown rather than something stale."; throw e; });
      return loading;
    }
    /* the page's two views: the SEC's desk as it was, and this one; the switch keeps either one click away */
    function view(name) {
      var dealers = name === "dealers";
      /* each section is switched by itself: the page's blocks stay side by side under one parent, so the section
         numbers (and the addresses built on them) are the ones the desk always had */
      /* the desk's own six sections are left exactly as written; a section of this view says so itself */
      Array.prototype.forEach.call(doc.querySelectorAll("section[data-jh-sec]"), function (el) {
        el.hidden = (el.getAttribute("data-ftd-view") === "dealers") !== dealers || el.getAttribute("data-dl-empty") === "1";
      });
      [["ftd-status", dealers], ["ftd-subtitle", dealers], ["dlf-status", !dealers], ["dlf-subtitle", !dealers]].forEach(function (p) { var el = $(p[0]); if (el) el.hidden = p[1]; });
      Array.prototype.forEach.call(doc.querySelectorAll("[data-dlview]"), function (btn) { btn.classList.toggle("on", btn.dataset.dlview === name); btn.setAttribute("aria-pressed", btn.dataset.dlview === name ? "true" : "false"); });
      try { if (win.history && win.history.replaceState) win.history.replaceState(null, "", dealers ? "#dealers" : win.location.pathname + win.location.search); } catch (e) {}
      if (dealers) return show().catch(function () { return null; });
      return Promise.resolve(null);
    }
    doc.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target.closest("button,th") : null; if (!t) return;
      var d = t.dataset || {};
      if (d.dlview) return view(d.dlview);
      if (!D) return;
      if (d.dlcls) { S.cls = d.dlcls; drawLong(); }
      else if (d.dlside) { S.sides = d.dlside === "both" ? ["deliver", "receive"] : [d.dlside]; drawLong(); }
      else if (d.dlrange) { S.range = d.dlrange; drawLong(); drawMap(); }
      else if (d.dlscale) { S.log = d.dlscale === "log"; drawLong(); }
      else if (d.dlsmooth) { S.smooth = d.dlsmooth === "avg"; drawLong(); }
      else if (d.dlcrisis) { S.crisis = d.dlcrisis; drawCrises(); }
      else if (d.dlfloor) { S.floor = +d.dlfloor; S.alimit = 60; drawAlarms(); }
      else if (d.dlacls) { S.acls = d.dlacls; S.alimit = 60; drawAlarms(); }
      else if (d.dlopen) { S.cls = d.dlopen; S.range = "all"; S.log = true; drawLong(); drawMap(); var sec = $("s-dl-long"); if (sec && sec.scrollIntoView) sec.scrollIntoView({ block: "start" }); }
      else if (d.dlzoom) zoom(d.dlzoom, d.dlclass, d.dlpad);
      else if (t.id === "dlf-alarm-more") { S.alimit = 0; drawAlarms(); }
      else if (t.id === "dlf-week-more") { S.wlimit = 0; drawWeeks(); }
      else if (t.id === "dlf-save") {
        var blob = new win.Blob([csv(D)], { type: "text/csv" }), a = doc.createElement("a");
        a.href = win.URL.createObjectURL(blob); a.download = "dealer-fails-" + D.as_of + ".csv"; doc.body.appendChild(a); a.click(); a.remove();
      } else if (t.tagName === "TH" && d.dlsort) { S.adir = S.asort === d.dlsort ? -S.adir : (d.dlsort === "name" || d.dlsort === "side" ? 1 : -1); S.asort = d.dlsort; drawAlarms(); }
    });
    doc.addEventListener("input", function (ev) { if (ev.target.id === "dlf-week-q" && D) { S.wq = ev.target.value; S.wlimit = 104; drawWeeks(); } });
    /* one section shown alone on another page (the home page's Add bar asks for "?embed=<section>"): a dealers
       section opens the dealers view, or it would be asked for while still hidden */
    var asked = "";
    try { asked = new win.URLSearchParams(String((win.location || {}).search || "")).get("embed") || ""; } catch (e) {}
    var alone = !!asked && Array.prototype.some.call(doc.querySelectorAll('[data-ftd-view="dealers"]'), function (el) { return el.id === asked || el.getAttribute("data-jh-sec") === asked; });
    var started = /^#dealers/.test(String((win.location || {}).hash || "")) || alone || opt.view === "dealers" ? view("dealers") : Promise.resolve(null);
    /* a link to "#dealers" followed while the page is already open changes the address without loading the page again */
    if (win.addEventListener) win.addEventListener("hashchange", function () { if (/^#dealers/.test(String(win.location.hash || ""))) view("dealers"); });
    return { show: show, view: view, state: S, zoom: zoom, teaser: function (summary) { var el = $("dlf-teaser"); if (el) el.innerHTML = teaser(summary); }, started: started };
  }
  /* what the switch says of the dealers view before it is opened, from the desk's own summary of that layer */
  function teaser(sum) {
    if (!sum || !sum.ok) return "New York Fed, weekly since 1990";
    var above = (sum.classes || []).filter(function (c) { return c.level; });
    return "week to " + day(sum.as_of) + " · " + (above.length ? above.map(function (c) { return esc(c.name) + " " + chip(c.level); }).join(" ") : "every class normal");
  }

  return { mount: mount, KEY: KEY, SIDES: SIDES, LEVELS: LEVELS, RANGES: RANGES, SHORT: SHORT, ALARM_COLS: ALARM_COLS, WEEK_FIELDS: WEEK_FIELDS, fmtBn: fmtBn, fmtTimes: fmtTimes, day: day, rankWords: rankWords, reason: reason,
    average4: average4, classLevels: classLevels, rangeOf: rangeOf, axis: axis, yearTicks: yearTicks, timeLabels: timeLabels, levelRuns: levelRuns, placeLabels: placeLabels, longChart: longChart, readWeek: readWeek, alarmMap: alarmMap, readMap: readMap,
    meter: meter, nowHtml: nowHtml, statusHtml: statusHtml, episodeCard: episodeCard, crisisTable: crisisTable, alarmRows: alarmRows, sortRows: sortRows, alarmsTable: alarmsTable, weekRows: weekRows, weeksTable: weeksTable, csv: csv,
    dailyChart: dailyChart, chip: chip, span: span, teaser: teaser };
});
