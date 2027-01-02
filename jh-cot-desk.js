/* jh-cot-desk.js - the COT desk: who is positioned how, in every futures market the CFTC reports on.
 *
 * Reads the documents justhodl-cot-extremes-scanner publishes (data/cot-desk.json, contract cot-desk.v1, and one
 * data/cot-desk/<id>.json per market for its whole history) and draws them. It measures nothing the engine did not:
 * every position, rank and change shown is the engine's. Three things are worked out here, all from figures the
 * documents carry:
 *   - audit(): each net position and share of open interest is re-derived from the longs, shorts and open interest
 *     beside it, and the engine's own list of extremes is rebuilt from its rows. The page prints the result.
 *   - which markets pass the reader's own choice of trader group, window and class (lists, counts, the class table).
 *   - on a market's sheet, the rank through time (trail()), from the weekly history in the market's own document,
 *     by the engine's rule: where a week stands among the weeks of the window before it.
 *
 * Pure functions are exported for node tests (module.exports) and the browser (window.JHCotDesk).
 *
 * jh-reskin-skip: on this page a colour is a measurement (blue = low in its own range, red = high) or the identity of a
 * trader group. The site build's re-skin (scripts/reskin_site.py) turns cool hues into the site's amber, so every colour
 * that carries meaning is defined in this file, which the re-skin leaves alone; the page's frame takes the site's.
 */
(function (root, factory) {
  var api = factory(root);
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHCotDesk = api;
})(typeof window !== "undefined" ? window : null, function (root) {
  "use strict";

  var DAY = 86400000;
  var C = {
    lowEnd: "#5aa0f0", low: "#2463b8", mid: "#383835", high: "#b0392f", highEnd: "#f0705f", none: "#1d1b14",
    s1: "#3987e5", s2: "#d95926", s3: "#199e70", s4: "#c98500",
    ink: "#e8e2d4", ink2: "#b5ad99", muted: "#8a836f", faint: "#6a6455", grid: "#2B2820", axis: "#3A3628",
    card: "#12110C", surface: "#17150E", accent: "#F0B429"
  };
  /* A trader group's colour follows the group, never its rank on a chart: the speculative side blue, the commercial
   * side orange, the third group aqua, other reportables yellow (validated as a set on the page's dark surface). */
  var GROUP_COLOR = { nc: C.s1, lf: C.s1, mm: C.s1, cm: C.s2, dl: C.s2, pm: C.s2, nr: C.s3, am: C.s3, sw: C.s3, or: C.s4 };
  var SETS = { legacy: ["nc", "cm", "nr"], tff: ["lf", "am", "dl", "or"], disagg: ["mm", "pm", "sw", "or"] };
  var WIN_WORD = { "1y": "a year", "3y": "three years", "5y": "five years", "10y": "ten years", all: "its whole record" };
  var WIN_LABEL = { "1y": "1Y", "3y": "3Y", "5y": "5Y", "10y": "10Y", all: "All" };
  var SPAN_DAYS = { "1y": 366, "3y": 1096, "5y": 1827, "10y": 3653, all: 0 };
  var MOVES = { d1: { label: "This week", scale: 3 }, d4: { label: "Four weeks", scale: 6 }, d13: { label: "Thirteen weeks", scale: 10 } };
  var PRICE_Y = { since_report_pct: "since the report date", chg4w: "over four weeks", chg13w: "over thirteen weeks", chg52w: "over a year" };

  // ------------------------------------------------------------------------------------------------ small helpers
  function esc(v) {
    return String(v === null || v === undefined ? "—" : v).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }
  function num(v) { return typeof v === "number" && isFinite(v); }
  function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }
  // The width a bold label takes in the page's own type, measured (an estimate by character count
  // is right in one font and a letter too long in the next). Outside a browser: the estimate.
  var _pen = null;
  function textWidth(str, px, family) {
    try {
      if (typeof document !== "undefined") {
        if (!_pen) _pen = document.createElement("canvas").getContext("2d");
        _pen.font = "700 " + px + "px " + (family || "sans-serif");
        return _pen.measureText(str).width;
      }
    } catch (e) { /* fall through to the estimate */ }
    return String(str).length * px * 0.62;
  }
  function fitText(str, px, room, family) {
    str = String(str);
    if (textWidth(str, px, family) <= room) return str;
    var lo = 1, hi = str.length;
    while (lo < hi) { var mid = (lo + hi + 1) >> 1; if (textWidth(str.slice(0, mid), px, family) <= room) lo = mid; else hi = mid - 1; }
    return str.slice(0, lo).replace(/[\s.\-_/(]+$/, "");
  }
  function fmtInt(v, sign) {
    if (!num(v)) return "—";
    var s = Math.abs(Math.round(v)).toLocaleString("en-US");
    return (v < 0 ? "−" : sign && v > 0 ? "+" : "") + s;
  }
  function fmtNum(v, d, sign) {
    if (!num(v)) return "—";
    return (v < 0 ? "−" : sign && v > 0 ? "+" : "") + Math.abs(v).toFixed(d === undefined ? 1 : d);
  }
  function fmtPct(v, d, sign) { return num(v) ? fmtNum(v, d === undefined ? 1 : d, sign) + "%" : "—"; }
  function fmtRank(v) { return num(v) ? String(Math.round(v)) : "—"; }
  function fmtK(v, sign) {
    if (!num(v)) return "—";
    var a = Math.abs(v), s = a >= 1e6 ? (a / 1e6).toFixed(a >= 1e7 ? 1 : 2) + "M" : a >= 1e4 ? (a / 1e3).toFixed(0) + "k" : a >= 1e3 ? (a / 1e3).toFixed(1) + "k" : String(Math.round(a));
    return (v < 0 ? "−" : sign && v > 0 ? "+" : "") + s;
  }
  function fmtUsd(v, sign) {
    if (!num(v)) return "—";
    var a = Math.abs(v), s = a >= 1e12 ? (a / 1e12).toFixed(2) + "tn" : a >= 1e9 ? (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + "bn" : a >= 1e6 ? (a / 1e6).toFixed(0) + "m" : (a / 1e3).toFixed(0) + "k";
    return (v < 0 ? "−" : sign && v > 0 ? "+" : "") + "$" + s;
  }
  function fmtPrice(v) {
    if (!num(v)) return "—";
    var a = Math.abs(v);
    return a >= 1000 ? v.toLocaleString("en-US", { maximumFractionDigits: 2 }) : a >= 10 ? v.toFixed(2) : a >= 0.1 ? v.toFixed(4) : v.toFixed(6);
  }
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var DAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
  function dayNo(iso) { return Math.round(Date.UTC(+iso.slice(0, 4), +iso.slice(5, 7) - 1, +iso.slice(8, 10)) / DAY); }
  function isoOf(day) { return new Date(day * DAY).toISOString().slice(0, 10); }
  function fmtDate(iso, withDay) {
    if (!iso) return "—";
    var d = new Date(dayNo(iso) * DAY);
    return (withDay ? DAYS[d.getUTCDay()] + " " : "") + MONTHS[d.getUTCMonth()] + " " + d.getUTCDate() + ", " + d.getUTCFullYear();
  }
  function hexRgb(h) { return [parseInt(h.slice(1, 3), 16), parseInt(h.slice(3, 5), 16), parseInt(h.slice(5, 7), 16)]; }
  function mix(a, b, t) {
    var x = hexRgb(a), y = hexRgb(b);
    return "#" + [0, 1, 2].map(function (i) { return ("0" + Math.round(x[i] + (y[i] - x[i]) * t).toString(16)).slice(-2); }).join("");
  }
  /* The diverging scale: 0 = the low end of a range (blue), 0.5 = the middle (a gray that recedes), 1 = the high end (red). */
  function divColor(t) {
    if (!num(t)) return C.none;
    t = clamp(t, 0, 1);
    var stops = [[0, C.lowEnd], [0.25, C.low], [0.5, C.mid], [0.75, C.high], [1, C.highEnd]];
    for (var i = 1; i < stops.length; i++) {
      if (t <= stops[i][0]) return mix(stops[i - 1][1], stops[i][1], (t - stops[i - 1][0]) / (stops[i][0] - stops[i - 1][0]));
    }
    return C.highEnd;
  }
  function inkOn(hex) {
    var c = hexRgb(hex), l = (0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2]) / 255;
    return l > 0.52 ? "#0b0b0b" : "#ffffff";
  }
  function median(xs) {
    xs = xs.filter(num).sort(function (a, b) { return a - b; });
    if (!xs.length) return null;
    var m = xs.length >> 1;
    return xs.length % 2 ? xs[m] : (xs[m - 1] + xs[m]) / 2;
  }
  /* Midrank, as the engine ranks: the share of earlier weeks below the value plus half the share equal to it. */
  function midrank(prior, value) {
    if (!prior.length || !num(value)) return null;
    var below = 0, equal = 0;
    for (var i = 0; i < prior.length; i++) { if (prior[i] < value) below++; else if (prior[i] === value) equal++; }
    return Math.round(1000 * (below + 0.5 * equal) / prior.length) / 10;
  }
  /* Where each week stood among the weeks of the window before it (weeks = null: everything before it). The engine's
   * rule: at least 26 earlier weeks, and a history that reaches back nine tenths of the window. */
  function trail(days, values, weeks) {
    var out = new Array(days.length), first = -1, start = 0, i, j, prior;
    for (i = 0; i < days.length; i++) {
      out[i] = null;
      if (first < 0 && num(values[i])) first = i;
      if (!num(values[i]) || first < 0 || first === i) continue;
      if (weeks) {
        var floor = days[i] - 7 * weeks;
        if (days[first] > days[i] - Math.floor(7 * weeks * 0.9)) continue;
        while (start < i && days[start] < floor) start++;
      }
      prior = [];
      for (j = weeks ? start : 0; j < i; j++) if (num(values[j])) prior.push(values[j]);
      if (prior.length >= 26) out[i] = midrank(prior, values[i]);
    }
    return out;
  }

  // ------------------------------------------------------------------------------------------------ reading the document
  function groupKey(doc, role, m) {
    var r = null;
    for (var i = 0; i < doc.roles.length; i++) if (doc.roles[i].key === role) r = doc.roles[i];
    if (!r) return null;
    if (r.legacy) return r.legacy;
    return (m.detail && r[m.detail]) || null;
  }
  function reading(doc, role, m) {
    var k = groupKey(doc, role, m);
    return (k && m.g && m.g[k]) || null;
  }
  function rankOf(r, win) { return r && r.p && num(r.p[win]) ? r.p[win] : null; }
  function roleOf(doc, role) { return doc.roles.filter(function (r) { return r.key === role; })[0] || doc.roles[0]; }
  function label(m) { return m.t || m.name; }
  /* What a rank means in words. A rank is where the net position stands in its own range, so a high rank on a
   * position that is still net short is "least short", not "long". */
  function phrase(r, win) {
    var p = rankOf(r, win);
    if (p === null || !r) return "";
    var span = "in " + WIN_WORD[win];
    if (p >= 95) return (r.net >= 0 ? "most long " : "least short ") + span;
    if (p <= 5) return (r.net <= 0 ? "most short " : "least long ") + span;
    if (p >= 80) return "high in its range";
    if (p <= 20) return "low in its range";
    return "mid-range";
  }
  function scopeRows(doc, st) {
    return doc.markets.filter(function (m) { return (st.scope === "all" || m.core) && (!st.cls || m.cls === st.cls); });
  }
  function extremes(doc, rows, st) {
    var hi = doc.thresholds.high, lo = doc.thresholds.low, high = [], low = [], ranked = [];
    rows.forEach(function (m) {
      var p = rankOf(reading(doc, st.role, m), st.win);
      if (p === null) return;
      ranked.push(m);
      if (p >= hi) high.push(m); else if (p <= lo) low.push(m);
    });
    function rk(m) { return rankOf(reading(doc, st.role, m), st.win); }
    high.sort(function (a, b) { return rk(b) - rk(a); });
    low.sort(function (a, b) { return rk(a) - rk(b); });
    ranked.sort(function (a, b) { return rk(b) - rk(a); });
    return { high: high, low: low, ranked: ranked };
  }
  var BINS = [[0, 5], [5, 20], [20, 80], [80, 95], [95, 100.0001]];
  function breadth(doc, rows, st) {
    return doc.classes.map(function (c) {
      var mine = rows.filter(function (m) { return m.cls === c.key; }), ranks = [], bins = [0, 0, 0, 0, 0];
      mine.forEach(function (m) {
        var p = rankOf(reading(doc, st.role, m), st.win);
        if (p === null) return;
        ranks.push(p);
        for (var i = 0; i < BINS.length; i++) if (p >= BINS[i][0] && p < BINS[i][1]) { bins[i]++; break; }
      });
      return { key: c.key, label: c.label, n: mine.length, ranked: ranks.length, bins: bins, median: median(ranks) };
    }).filter(function (c) { return c.n; });
  }
  /* The page's own check of the document: every net position and share re-derived, and the engine's list of extremes
   * rebuilt from its rows. -> {figures, differ: [...]} */
  function audit(doc) {
    var figures = 0, differ = [];
    doc.markets.forEach(function (m) {
      Object.keys(m.g || {}).forEach(function (k) {
        var r = m.g[k];
        figures += 2;
        if (r.net !== r.l - r.s) differ.push(label(m) + " " + k + ": net " + r.net + " is not " + r.l + " less " + r.s);
        if (num(m.oi) && m.oi > 0 && num(r.pct) && Math.abs(r.pct - 100 * r.net / m.oi) > 0.006) differ.push(label(m) + " " + k + ": share of open interest");
      });
    });
    var s = doc.summary || {}, st = { role: s.role || "spec", win: s.window || "3y", scope: "leaders", cls: null };
    var ex = extremes(doc, scopeRows(doc, st), st);
    figures += 2;
    function same(a, b) { return JSON.stringify(a.map(function (m) { return m.t; }).sort()) === JSON.stringify((b || []).slice().sort()); }
    if (!same(ex.high, s.high)) differ.push("the engine's list of high extremes is not what its rows give");
    if (!same(ex.low, s.low)) differ.push("the engine's list of low extremes is not what its rows give");
    return { figures: figures, differ: differ };
  }
  function sortBy(rows, get, dir) {
    var withV = [], without = [];
    rows.forEach(function (r, i) { var v = get(r); (v === null || v === undefined || (typeof v === "number" && !isFinite(v)) ? without : withV).push([v, i, r]); });
    withV.sort(function (a, b) {
      var c = typeof a[0] === "string" || typeof b[0] === "string" ? String(a[0]).localeCompare(String(b[0])) : a[0] - b[0];
      return (dir < 0 ? -c : c) || a[1] - b[1];
    });
    return withV.concat(without).map(function (x) { return x[2]; });                 // blanks last, whichever way
  }
  function csvOf(cols, rows) {
    function cell(v) { v = v === null || v === undefined ? "" : String(v); return /[",\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; }
    return [cols.map(function (c) { return cell(c.csv || c.label); }).join(",")].concat(rows.map(function (r) {
      return cols.map(function (c) { return cell(c.get(r)); }).join(",");
    })).join("\n");
  }
  function niceTicks(lo, hi, n) {
    if (!(hi > lo)) { hi = lo + 1; }
    var raw = (hi - lo) / Math.max(1, n), mag = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), f = raw / mag;
    var step = (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * mag, out = [];
    for (var v = Math.ceil(lo / step) * step; v <= hi + step * 1e-9; v += step) out.push(Math.abs(v) < step * 1e-9 ? 0 : v);
    return out;
  }
  /* Squarified treemap (Bruls, Huizing, van Wijk): rectangles whose areas are in proportion to v, as near square as they go. */
  function squarify(nodes, x, y, w, h) {
    var list = nodes.filter(function (n) { return n.v > 0; }).sort(function (a, b) { return b.v - a.v; });
    var total = list.reduce(function (s, n) { return s + n.v; }, 0), out = [], i = 0;
    if (!list.length || !(w > 0) || !(h > 0)) return out;
    var k = w * h / total;
    while (i < list.length) {
      var side = Math.min(w, h), row = [], sum = 0, best = Infinity;
      while (i < list.length) {
        var a = list[i].v * k, s2 = sum + a, mx = row.length ? row[0] : a;
        var worst = Math.max(side * side * mx / (s2 * s2), s2 * s2 / (side * side * a));
        if (row.length && worst > best) break;
        row.push(a); sum = s2; best = worst; i++;
      }
      var thick = sum / side, off = 0, start = i - row.length, j, len;
      for (j = 0; j < row.length; j++) {
        len = row[j] / thick;
        if (w >= h) out.push({ node: list[start + j], x: x, y: y + off, w: thick, h: len });
        else out.push({ node: list[start + j], x: x + off, y: y, w: len, h: thick });
        off += len;
      }
      if (w >= h) { x += thick; w -= thick; } else { y += thick; h -= thick; }
    }
    return out;
  }
  /* Classes, then their markets. A market's weight is 1, or (sized by open interest) the square root of its open
   * interest against its class's median, held between 0.45 and 3.2 so a small market keeps a readable tile. */
  function layout(doc, rows, opt) {
    var out = { w: opt.w, h: opt.h, classes: [], n: 0 }, HEAD = 20, GAP = 3;
    var cnodes = doc.classes.map(function (c) {
      var mine = rows.filter(function (m) { return m.cls === c.key; });
      var med = median(mine.map(function (m) { return m.oi; }).filter(function (x) { return x > 0; }));
      var nodes = mine.map(function (m) {
        return { m: m, v: opt.size !== "oi" || !(m.oi > 0) || !(med > 0) ? 1 : clamp(Math.sqrt(m.oi / med), 0.45, 3.2) };
      });
      return { c: c, nodes: nodes, v: nodes.reduce(function (s, n) { return s + n.v; }, 0) };
    });
    squarify(cnodes, 0, 0, opt.w, opt.h).forEach(function (cr) {
      var head = cr.h > 46 && cr.w > 70 ? HEAD : 0;
      var box = { key: cr.node.c.key, label: cr.node.c.label, x: cr.x, y: cr.y, w: cr.w, h: cr.h, head: head, tiles: [] };
      squarify(cr.node.nodes, cr.x + GAP, cr.y + GAP + head, cr.w - 2 * GAP, cr.h - 2 * GAP - head).forEach(function (tr) {
        box.tiles.push({ m: tr.node.m, x: tr.x, y: tr.y, w: tr.w, h: tr.h });
        out.n++;
      });
      out.classes.push(box);
    });
    return out;
  }
  function mapHeight(width, n) { return Math.round(clamp(n * 5200 / Math.max(320, width) + 140, 300, 1500)); }
  function tileValue(doc, st, m) {
    var r = reading(doc, st.role, m);
    if (!r) return { t: null, text: "", r: null };
    if (st.color === "rank") { var p = rankOf(r, st.win); return { t: p === null ? null : p / 100, text: p === null ? "" : String(Math.round(p)), r: r }; }
    var v = r[st.color + "_pct"], sc = MOVES[st.color].scale;
    return { t: num(v) ? 0.5 + clamp(v / sc, -1, 1) / 2 : null, text: num(v) ? fmtNum(v, 1, true) : "", r: r };
  }
  // When the next report is due. The engine works it out with the federal holidays (doc.next_report); a document
  // from before it did is read by the ordinary week: next Tuesday's positions, published that Friday.
  function nextDue(doc, todayIso) {
    var rep = dayNo(doc.report_date), today = dayNo(todayIso), nr = doc.next_report || null;
    var nextTue = nr && nr.positions_of ? dayNo(nr.positions_of) : rep + 7, due = nr && nr.due ? dayNo(nr.due) : rep + 10;
    var out = { next_report: isoOf(nextTue), due: isoOf(due), late: today > due, age: today - rep };
    if (nr) { out.known = true; out.moved_by = nr.moved_by || null; }
    return out;
  }

  // ------------------------------------------------------------------------------------------------ svg pieces
  function spark(values, w, h, color) {
    var xs = (values || []).filter(num);
    if (xs.length < 2) return "";
    var lo = Math.min.apply(null, xs), hi = Math.max.apply(null, xs), n = values.length, d = "", pen = false;
    if (hi === lo) { hi += 1; lo -= 1; }
    for (var i = 0; i < n; i++) {
      if (!num(values[i])) { pen = false; continue; }
      d += (pen ? "L" : "M") + (i / (n - 1) * (w - 2) + 1).toFixed(1) + " " + (h - 1 - (values[i] - lo) / (hi - lo) * (h - 2)).toFixed(1);
      pen = true;
    }
    var zero = lo < 0 && hi > 0 ? '<line x1="0" x2="' + w + '" y1="' + (h - 1 - (0 - lo) / (hi - lo) * (h - 2)).toFixed(1) + '" y2="' + (h - 1 - (0 - lo) / (hi - lo) * (h - 2)).toFixed(1) + '" stroke="' + C.axis + '" stroke-width="1"/>' : "";
    return '<svg class="cd-spark" width="' + w + '" height="' + h + '" viewBox="0 0 ' + w + " " + h + '" aria-hidden="true">' + zero + '<path d="' + d + '" fill="none" stroke="' + (color || C.ink2) + '" stroke-width="1.5" stroke-linejoin="round"/></svg>';
  }
  /* A position inside its own three-year range: the range as a track, its median as a tick, zero if it lies inside,
   * where it was thirteen and four weeks ago as small rings, and now as a filled dot in the colour of its rank. */
  function rangeStrip(r, rank, w) {
    if (!r || !num(r.lo3y) || !num(r.hi3y) || !(r.hi3y > r.lo3y)) return '<span class="cd-dim">no three-year range yet</span>';
    var h = 22, pad = 7, x = function (v) { return pad + (clamp(v, r.lo3y, r.hi3y) - r.lo3y) / (r.hi3y - r.lo3y) * (w - 2 * pad); };
    var s = '<svg width="' + w + '" height="' + h + '" viewBox="0 0 ' + w + " " + h + '" aria-hidden="true">';
    s += '<line x1="' + pad + '" x2="' + (w - pad) + '" y1="11" y2="11" stroke="' + C.axis + '" stroke-width="4" stroke-linecap="round"/>';
    if (r.lo3y < 0 && r.hi3y > 0) s += '<line x1="' + x(0).toFixed(1) + '" x2="' + x(0).toFixed(1) + '" y1="3" y2="19" stroke="' + C.muted + '" stroke-width="1" stroke-dasharray="2 2"/>';
    if (num(r.med3y)) s += '<line x1="' + x(r.med3y).toFixed(1) + '" x2="' + x(r.med3y).toFixed(1) + '" y1="6" y2="16" stroke="' + C.ink2 + '" stroke-width="1.5"/>';
    if (num(r.was13)) s += '<circle cx="' + x(r.was13).toFixed(1) + '" cy="11" r="3" fill="' + C.card + '" stroke="' + C.faint + '" stroke-width="1.5"/>';
    if (num(r.was4)) s += '<circle cx="' + x(r.was4).toFixed(1) + '" cy="11" r="4" fill="' + C.card + '" stroke="' + C.ink2 + '" stroke-width="1.5"/>';
    s += '<circle cx="' + x(r.pct).toFixed(1) + '" cy="11" r="5.5" fill="' + divColor(num(rank) ? rank / 100 : 0.5) + '" stroke="' + C.card + '" stroke-width="2"/>';
    return s + "</svg>";
  }
  function rankBar(p, w) {
    if (!num(p)) return '<span class="cd-dim">—</span>';
    w = w || 64;
    return '<span class="cd-rb" style="width:' + w + 'px"><span class="cd-rbf" style="left:' + clamp(p, 0, 100).toFixed(1) + "%;background:" + divColor(p / 100) + '"></span></span><span class="cd-rbn">' + Math.round(p) + "</span>";
  }
  /* Diverging horizontal bars from a zero line. rows = [{label, sub, v, text, tip, id, mark}] */
  function barsSvg(rows, opt) {
    opt = opt || {};
    var rowH = 22, labelW = opt.labelW || 150, valueW = 70, W = opt.w || 640, H = rows.length * rowH + 8;
    var plotW = W - labelW - valueW, max = 0;
    rows.forEach(function (r) { if (num(r.v)) max = Math.max(max, Math.abs(r.v)); });
    if (!(max > 0)) max = 1;
    var both = rows.some(function (r) { return r.v < 0; }) && rows.some(function (r) { return r.v > 0; }) || opt.center;
    var zero = labelW + (both ? plotW / 2 : rows.some(function (r) { return r.v < 0; }) ? plotW : 0), unit = (both ? plotW / 2 : plotW) / max;
    var s = '<svg class="cd-bars" width="100%" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(opt.aria || "bars") + '">';
    s += '<line x1="' + zero + '" x2="' + zero + '" y1="2" y2="' + (H - 2) + '" stroke="' + C.axis + '" stroke-width="1"/>';
    rows.forEach(function (r, i) {
      var y = 4 + i * rowH, len = num(r.v) ? Math.abs(r.v) * unit : 0, x0 = r.v < 0 ? zero - len : zero;
      var fill = opt.color ? opt.color(r) : r.v < 0 ? C.low : C.high;
      s += '<g class="cd-bar"' + (r.id ? ' data-act="open" data-id="' + esc(r.id) + '"' : "") + ' data-tip="' + esc(r.tip || "") + '">';
      s += '<rect x="0" y="' + y + '" width="' + W + '" height="' + (rowH - 2) + '" fill="transparent"/>';
      s += '<text x="' + (labelW - 8) + '" y="' + (y + 14) + '" text-anchor="end" fill="' + C.ink + '" font-size="12" font-weight="600">' + esc(r.label) + (r.sub ? '<tspan fill="' + C.muted + '" font-weight="400"> ' + esc(r.sub) + "</tspan>" : "") + "</text>";
      if (len > 0) s += '<rect x="' + x0.toFixed(1) + '" y="' + (y + 3) + '" width="' + Math.max(1, len).toFixed(1) + '" height="' + (rowH - 8) + '" rx="3" fill="' + fill + '"/>';
      var tx = r.v < 0 ? zero + 6 : zero + len + 6, anchor = "start";                   // a negative bar's figure sits right of the zero line, clear of the name
      s += '<text x="' + tx.toFixed(1) + '" y="' + (y + 14) + '" text-anchor="' + anchor + '" fill="' + C.ink2 + '" font-size="11">' + esc(r.text) + (r.mark ? ' <tspan fill="' + C.accent + '">◆</tspan>' : "") + "</text>";
      s += "</g>";
    });
    return s + "</svg>";
  }
  /* Panels of lines over one time axis. Returns {svg, geom}; geom lets the page run a crosshair over it.
   * panels = [{title, h, series: [{name, color, values, dash, width}], zero, min, max, bands: [{from, to, fill}], fmt}] */
  function timePanels(days, panels, opt) {
    var W = opt.w, padL = 58, padR = 12, gap = 26, top = 6, y = top, n = days.length;
    var x0 = days[0], x1 = days[n - 1] === x0 ? x0 + 1 : days[n - 1], plotW = W - padL - padR;
    function X(d) { return padL + (d - x0) / (x1 - x0) * plotW; }
    var s = "", geom = { padL: padL, plotW: plotW, x0: x0, x1: x1, days: days, panels: [] };
    panels.forEach(function (p) {
      var lo = Infinity, hi = -Infinity;
      p.series.forEach(function (sr) { sr.values.forEach(function (v) { if (num(v)) { if (v < lo) lo = v; if (v > hi) hi = v; } }); });
      if (!(hi >= lo)) { lo = 0; hi = 1; }
      if (p.zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
      if (num(p.min)) lo = p.min;
      if (num(p.max)) hi = p.max;
      if (hi === lo) { hi += Math.abs(hi) * 0.05 + 1; lo -= Math.abs(lo) * 0.05 + 1; }
      if (!num(p.min) && !num(p.max)) { var padv = (hi - lo) * 0.06; hi += padv; if (!(p.zero && lo === 0)) lo -= padv; }
      var ph = p.h, py = y + 16;
      function Y(v) { return py + ph - (v - lo) / (hi - lo) * ph; }
      s += '<text x="' + padL + '" y="' + (y + 11) + '" fill="' + C.ink2 + '" font-size="11" font-weight="600">' + esc(p.title) + "</text>";
      var lx = padL + 14 + String(p.title).length * 7.2;                  // room for the title in the site's own type, which runs wide
      p.series.forEach(function (sr) {
        if (p.series.length < 2 && !sr.forceKey) return;
        s += '<line x1="' + lx + '" x2="' + (lx + 14) + '" y1="' + (y + 7) + '" y2="' + (y + 7) + '" stroke="' + sr.color + '" stroke-width="2"' + (sr.dash ? ' stroke-dasharray="' + sr.dash + '"' : "") + "/>";
        s += '<text x="' + (lx + 18) + '" y="' + (y + 11) + '" fill="' + C.ink2 + '" font-size="11">' + esc(sr.name) + "</text>";
        lx += 36 + String(sr.name).length * 7;
      });
      (p.bands || []).forEach(function (b) {
        s += '<rect x="' + padL + '" y="' + Y(Math.min(hi, b.to)).toFixed(1) + '" width="' + plotW + '" height="' + Math.max(0, Y(Math.max(lo, b.from)) - Y(Math.min(hi, b.to))).toFixed(1) + '" fill="' + b.fill + '"/>';
      });
      niceTicks(lo, hi, Math.max(2, Math.round(ph / 42))).forEach(function (t) {
        var ty = Y(t);
        if (ty < py - 1 || ty > py + ph + 1) return;
        s += '<line x1="' + padL + '" x2="' + (W - padR) + '" y1="' + ty.toFixed(1) + '" y2="' + ty.toFixed(1) + '" stroke="' + (t === 0 ? C.axis : C.grid) + '" stroke-width="1"/>';
        s += '<text x="' + (padL - 6) + '" y="' + (ty + 3.5).toFixed(1) + '" text-anchor="end" fill="' + C.muted + '" font-size="10">' + esc((p.fmt || fmtK)(t)) + "</text>";
      });
      p.series.forEach(function (sr) {
        var d = "", pen = false;
        for (var i = 0; i < n; i++) {
          var v = sr.values[i];
          if (!num(v)) { pen = false; continue; }
          d += (pen ? "L" : "M") + X(days[i]).toFixed(1) + " " + Y(v).toFixed(1);
          pen = true;
        }
        if (d) s += '<path d="' + d + '" fill="none" stroke="' + sr.color + '" stroke-width="' + (sr.width || 2) + '" stroke-linejoin="round"' + (sr.dash ? ' stroke-dasharray="' + sr.dash + '"' : "") + "/>";
      });
      geom.panels.push({ y: py, h: ph, lo: lo, hi: hi, p: p });
      y = py + ph + gap - 16;
    });
    var H = y + 22, axisY = H - 20, years = [], d0 = new Date(x0 * DAY).getUTCFullYear(), d1 = new Date(x1 * DAY).getUTCFullYear(), spanY = d1 - d0;
    var stepY = spanY > 24 ? 5 : spanY > 12 ? 2 : 1, yy, ax = "";
    if (spanY >= 2) {
      for (yy = d0 + 1; yy <= d1; yy++) if (yy % stepY === 0) years.push([Date.UTC(yy, 0, 1) / DAY, String(yy)]);
    } else {
      var dt = new Date(x0 * DAY), mm = dt.getUTCMonth(), yr = dt.getUTCFullYear(), stepM = (x1 - x0) > 500 ? 3 : (x1 - x0) > 250 ? 2 : 1;
      for (var k = 0; k < 40; k++) {
        mm++; if (mm > 11) { mm = 0; yr++; }
        var dd = Date.UTC(yr, mm, 1) / DAY;
        if (dd > x1) break;
        if (mm % stepM === 0) years.push([dd, MONTHS[mm] + (mm === 0 ? " " + yr : "")]);
      }
    }
    years.forEach(function (t) {
      if (t[0] < x0 || t[0] > x1) return;
      ax += '<line x1="' + X(t[0]).toFixed(1) + '" x2="' + X(t[0]).toFixed(1) + '" y1="' + top + '" y2="' + axisY + '" stroke="' + C.grid + '" stroke-width="1" stroke-dasharray="1 4"/>';
      ax += '<text x="' + X(t[0]).toFixed(1) + '" y="' + (axisY + 13) + '" text-anchor="middle" fill="' + C.muted + '" font-size="10">' + esc(t[1]) + "</text>";
    });
    geom.h = H; geom.axisY = axisY; geom.top = top;
    var svg = '<svg class="cd-time" width="100%" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(opt.aria || "history") + '">' + ax + s +
      '<line class="cd-cross" x1="0" x2="0" y1="' + top + '" y2="' + axisY + '" stroke="' + C.ink2 + '" stroke-width="1" visibility="hidden"/>' +
      '<rect class="cd-hit" x="' + padL + '" y="' + top + '" width="' + plotW + '" height="' + (axisY - top) + '" fill="transparent"/></svg>';
    return { svg: svg, geom: geom };
  }

  // ------------------------------------------------------------------------------------------------ the page
  var STORE = "jh-cot-desk-1";
  function mount(el, opt) {
    opt = opt || {};
    var win = root, d = el.ownerDocument;
    var st = { role: "spec", win: "3y", scope: "leaders", cls: null, color: "rank", size: "equal", moves: "d1", movesAll: false,
               scy: "chg13w", dspan: "all", open: null, span: "5y", set: null, usdAll: false, tbl: {}, q: "" };
    try {
      var saved = JSON.parse(win.localStorage.getItem(STORE) || "{}") || {};
      ["role", "win", "scope", "color", "size", "moves", "scy", "dspan", "span"].forEach(function (k) { if (typeof saved[k] === "string") st[k] = saved[k]; });
    } catch (e) { /* a browser that keeps nothing: the defaults stand */ }
    var doc = null, sheet = null, sheetState = "", checks = null, tip = null, timeGeoms = {};
    var today = opt.today || new Date().toISOString().slice(0, 10);
    function save() {
      try { win.localStorage.setItem(STORE, JSON.stringify({ role: st.role, win: st.win, scope: st.scope, color: st.color, size: st.size, moves: st.moves, scy: st.scy, dspan: st.dspan, span: st.span })); } catch (e) { /* nothing kept */ }
    }
    var getJson = opt.getJson || function (path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    };
    function $(id) { return d.getElementById(id); }
    /* The width in pixels a chart is shown at: `share` of the page's width when columns sit side by side (wide screens). */
    function widthOf(share) {
      var cw = Math.max(300, Math.floor(el.clientWidth || 1100));
      return Math.max(280, Math.floor((cw > 920 ? (cw - 12) * (share || 1) : cw) - 30));
    }
    function roleLabel() { return roleOf(doc, st.role).label; }
    function chips(act, items, cur, extra) {
      return '<span class="cd-chips"' + (extra || "") + ">" + items.map(function (it) {
        return '<button type="button" class="cd-chip' + (it[0] === cur ? " on" : "") + '" data-act="' + act + '" data-val="' + esc(it[0] === null ? "" : it[0]) + '"' + (it[2] ? ' data-tip="' + esc(it[2]) + '"' : "") + (it[0] === cur ? ' aria-pressed="true"' : ' aria-pressed="false"') + ">" + esc(it[1]) + "</button>";
      }).join("") + "</span>";
    }
    function mTip(m, r, extra) {
      var lines = [(m.t ? m.t + " · " : "") + m.name];
      if (r) {
        lines.push(roleLabel() + ": net " + fmtInt(r.net, true) + " contracts (" + fmtPct(r.pct, 1, true) + " of open interest)");
        var p = rankOf(r, st.win);
        lines.push(p === null ? "No rank over " + WIN_WORD[st.win] + " (too short a record)" : "Rank " + Math.round(p) + " of 100 over " + WIN_WORD[st.win] + " — " + phrase(r, st.win));
        lines.push("This week " + fmtInt(r.d1, true) + " · four weeks " + fmtInt(r.d4, true));
        if (num(r.usd)) lines.push("Net " + fmtUsd(r.usd, true) + (m.usd && m.usd.basis === "face value" ? " face value" : ""));
      } else lines.push(roleLabel() + ": not a group of this market's report");
      if (m.px) lines.push(m.px.label + " " + fmtPct(m.px.since_report_pct, 1, true) + " since the report date");
      if (extra) lines.push(extra);
      return lines.join("\n");
    }

    // ---- sections
    function renderStatus() {
      var nd = nextDue(doc, today), gen = doc.generated_at ? new Date(doc.generated_at) : null;
      var stale = gen && (Date.now() - gen.getTime()) > 2.5 * DAY && !opt.today;
      var s = '<div class="cd-status' + (nd.late ? " late" : "") + '" data-jh-chrome="1">';
      var moved = nd.moved_by && nd.moved_by.length ? " (" + esc(nd.moved_by.join(" and ")) + " moves it from the Friday)" : "";
      s += "<strong>Positions at the close of " + esc(fmtDate(doc.report_date, true)) + "</strong>, published " + esc(fmtDate(doc.normally_published, true)) + " · " + nd.age + " days old. ";
      if (nd.late) s += "The next report (positions of " + esc(fmtDate(nd.next_report, true)) + ") was due " + esc(fmtDate(nd.due, true)) + moved + " and is not out" + (nd.known ? "." : ": a US federal holiday in the week moves publication later.") + " It appears here the evening the CFTC publishes it.";
      else s += "Next: positions of " + esc(fmtDate(nd.next_report, true)) + ", due " + esc(fmtDate(nd.due, true)) + " at 3:30 pm New York" + moved + ". Until then this is the newest report there is.";
      s += ' <span class="cd-dim">Prices to ' + esc(fmtDate(doc.prices_as_of)) + ".</span>";
      if (stale) s += ' <span class="cd-warn">This page’s document was last built ' + esc(doc.generated_at.slice(0, 16).replace("T", " ")) + " UTC; the engine has not run since.</span>";
      return s + "</div>";
    }
    function renderControls() {
      var rows = scopeRows(doc, { scope: st.scope, cls: null });
      var cls = [[null, "All classes"]].concat(doc.classes.filter(function (c) { return rows.some(function (m) { return m.cls === c.key; }); }).map(function (c) {
        return [c.key, c.label + " " + rows.filter(function (m) { return m.cls === c.key; }).length];
      }));
      var nLead = doc.markets.filter(function (m) { return m.core; }).length;
      return '<div class="cd-controls" data-jh-chrome="1">' +
        '<div class="cd-ctl"><span class="cd-ctl-l">Who</span>' + chips("role", doc.roles.map(function (r) { return [r.key, r.label, r.note]; }), st.role) + "</div>" +
        '<div class="cd-ctl"><span class="cd-ctl-l">Ranked against</span>' + chips("win", doc.windows.map(function (w) { return [w.key, WIN_LABEL[w.key], "Where this week stands among the weeks of " + WIN_WORD[w.key] + " before it"]; }), st.win) +
        '<span class="cd-ctl-l" style="margin-left:14px">Markets</span>' + chips("scope", [["leaders", "Leaders " + nLead, "The best-known market of each kind, largest first"], ["all", "All " + doc.markets.length, "Every market in this week’s report"]], st.scope) + "</div>" +
        '<div class="cd-ctl"><span class="cd-ctl-l">Class</span>' + chips("cls", cls, st.cls) + "</div></div>";
    }
    function renderKpis(rows, ex) {
      var role = roleLabel();
      function names(list) { return list.length ? list.slice(0, 9).map(function (m) { return '<button type="button" class="cd-link" data-act="open" data-id="' + esc(m.id) + '">' + esc(label(m)) + "</button>"; }).join(" ") + (list.length > 9 ? " +" + (list.length - 9) : "") : '<span class="cd-dim">none</span>'; }
      var flips = rows.filter(function (m) { var r = reading(doc, st.role, m); return r && r.flip && r.flip.now; });
      var moves = rows.map(function (m) { var r = reading(doc, st.role, m); return r && num(r.flow_z) ? [Math.abs(r.flow_z), m, r] : null; }).filter(Boolean).sort(function (a, b) { return b[0] - a[0]; });
      var bet = doc.dollar && doc.dollar.available ? doc.dollar[(st.role === "fast" ? "fast" : "spec") + "_now"] : null;
      var s = '<div class="cd-kpis" data-jh-chrome="1">';
      s += '<div class="cd-kpi"><div class="cd-kpi-l">High in their range</div><div class="cd-kpi-v" style="color:' + C.highEnd + '">' + ex.high.length + '</div><div class="cd-kpi-s">' + names(ex.high) + '</div><div class="cd-kpi-n">' + esc(role) + " at or above the 95th percentile of " + WIN_WORD[st.win] + "</div></div>";
      s += '<div class="cd-kpi"><div class="cd-kpi-l">Low in their range</div><div class="cd-kpi-v" style="color:' + C.lowEnd + '">' + ex.low.length + '</div><div class="cd-kpi-s">' + names(ex.low) + '</div><div class="cd-kpi-n">at or below the 5th percentile · ' + ex.ranked.length + " of " + rows.length + " markets ranked</div></div>";
      s += '<div class="cd-kpi"><div class="cd-kpi-l">Changed sides this week</div><div class="cd-kpi-v">' + flips.length + '</div><div class="cd-kpi-s">' + (flips.length ? flips.slice(0, 8).map(function (m) { var r = reading(doc, st.role, m); return '<button type="button" class="cd-link" data-act="open" data-id="' + esc(m.id) + '">' + esc(label(m)) + "</button> to net " + r.flip.to; }).join(", ") : '<span class="cd-dim">none</span>') + '</div><div class="cd-kpi-n">net long to net short, or the other way</div></div>';
      if (moves.length) {
        var mv = moves[0];
        s += '<div class="cd-kpi"><div class="cd-kpi-l">Most unusual move</div><div class="cd-kpi-v"><button type="button" class="cd-link big" data-act="open" data-id="' + esc(mv[1].id) + '">' + esc(label(mv[1])) + '</button></div><div class="cd-kpi-s">' + fmtInt(mv[2].d1, true) + " contracts, " + fmtNum(mv[2].flow_z, 1, true) + ' times its usual weekly swing</div><div class="cd-kpi-n">this week’s change against three years of weekly changes</div></div>';
      }
      if (bet) {
        s += '<div class="cd-kpi"><div class="cd-kpi-l">The bet on the dollar</div><div class="cd-kpi-v">' + esc(fmtUsd(Math.abs(bet.usd))) + " " + (bet.usd >= 0 ? "long" : "short") + '</div><div class="cd-kpi-s">' + fmtNum(bet.d1, 1, true) + "bn this week · rank " + fmtRank(bet.p[st.win]) + " over " + WIN_WORD[st.win] + '</div><div class="cd-kpi-n">' + (st.role === "fast" ? "hedge funds" : "large speculators") + ", eight currencies and the dollar index</div></div>";
      }
      return s + "</div>";
    }
    function renderMap(rows) {
      var w = Math.max(320, Math.floor(el.clientWidth || 1100) - 2), h = mapHeight(w, rows.length), lay = layout(doc, rows, { w: w, h: h, size: st.size });
      var s = '<section class="cd-sec" id="cd-map"><h3>Positioning map <span class="sub">' + esc(roleLabel()) + " · " + (st.color === "rank" ? "where this week stands in " + WIN_WORD[st.win] : MOVES[st.color].label.toLowerCase() + "’ change in net position, in points of open interest") + "</span></h3>";
      s += '<div class="cd-bar2">' + '<span class="cd-ctl-l">Colour</span>' + chips("color", [["rank", "Where it stands"], ["d1", "This week’s move"], ["d4", "Four weeks’ move"]], st.color) +
        '<span class="cd-ctl-l" style="margin-left:14px">Size</span>' + chips("size", [["equal", "Equal"], ["oi", "Open interest", "A market’s open interest against its class’s median (square root, held between 0.45 and 3.2 so small markets stay readable)"]], st.size) +
        '<span class="cd-legend"><span>' + (st.color === "rank" ? "low in its range" : "selling") + '</span><span class="cd-grad" style="background:linear-gradient(90deg,' + [C.lowEnd, C.low, C.mid, C.high, C.highEnd].join(",") + ')"></span><span>' + (st.color === "rank" ? "high in its range" : "buying") + "</span></span></div>";
      var family = null;
      try { family = getComputedStyle(el).fontFamily; } catch (e) { family = null; }
      s += '<div class="cd-map" data-jh-chrome="1" style="height:' + h + 'px" role="list" aria-label="Positioning map">';
      lay.classes.forEach(function (c) {
        s += '<div class="cd-mcls" style="left:' + c.x.toFixed(1) + "px;top:" + c.y.toFixed(1) + "px;width:" + c.w.toFixed(1) + "px;height:" + c.h.toFixed(1) + 'px">' + (c.head ? '<div class="cd-mhead">' + esc(c.label) + "</div>" : "") + "</div>";
        c.tiles.forEach(function (t) {
          var tv = tileValue(doc, st, t.m), bg = divColor(tv.t), ink = tv.t === null ? C.faint : inkOn(bg);
          var big = t.w > 54 && t.h > 34, showName = t.w > 30 && t.h > 15, fs = clamp(Math.min(t.w / 4.2, t.h / 2.4), 9, 17);
          var name = t.m.t;
          if (!name) {                               // a market without a ticker carries the CFTC's own name, in type small enough to fit its tile
            fs = clamp(Math.min(t.w / 9, t.h / 3), 8.5, 11);
            name = fitText(t.m.name, fs, t.w - 8, family);
          } else if (textWidth(name, fs, family) > t.w - 6) {
            fs = Math.max(8, fs * (t.w - 6) / textWidth(name, fs, family));
          }
          s += '<button type="button" role="listitem" class="cd-tile" data-act="open" data-id="' + esc(t.m.id) + '" data-tip="' + esc(mTip(t.m, tv.r)) + '" style="left:' + (t.x + 1).toFixed(1) + "px;top:" + (t.y + 1).toFixed(1) + "px;width:" + Math.max(0, t.w - 2).toFixed(1) + "px;height:" + Math.max(0, t.h - 2).toFixed(1) + "px;background:" + bg + ";color:" + ink + '">';
          if (showName) s += '<span class="cd-tn" style="font-size:' + fs.toFixed(1) + 'px">' + esc(name) + "</span>";
          if (big && tv.text) s += '<span class="cd-tv">' + esc(tv.text) + "</span>";
          s += "</button>";
        });
      });
      s += "</div>";
      s += '<p class="cd-note">Each tile is one market. ' + (st.color === "rank" ? "The number is the rank of this week’s net position among the weeks of " + WIN_WORD[st.win] + " before it: 0 is the lowest it has been, 100 the highest. A gray tile is mid-range; a dark tile has too short a record to rank." : "The number is the change in the group’s net position as points of open interest.") + " Select a tile for the market’s sheet.</p></section>";
      return s;
    }
    function boardRows(list, side) {
      if (!list.length) return "";
      return list.map(function (m) {
        var r = reading(doc, st.role, m), p = rankOf(r, st.win);
        return '<div class="cd-xrow" data-act="open" data-id="' + esc(m.id) + '" data-tip="' + esc(mTip(m, r, "Three-year range of net position, as a share of open interest: " + fmtPct(r.lo3y, 1, true) + " to " + fmtPct(r.hi3y, 1, true) + "; middle " + fmtPct(r.med3y, 1, true))) + '" tabindex="0" role="button">' +
          '<span class="cd-xn"><strong>' + esc(label(m)) + "</strong>" + (m.t ? ' <span class="cd-dim">' + esc(m.name) + "</span>" : "") + "</span>" +
          '<span class="cd-xs">' + rangeStrip(r, p, 150) + "</span>" +
          '<span class="cd-xv">' + fmtPct(r.pct, 1, true) + '<small>of OI</small></span>' +
          '<span class="cd-xp" style="color:' + (side === "high" ? C.highEnd : C.lowEnd) + '">' + fmtRank(p) + "</span>" +
          '<span class="cd-xw">' + esc(phrase(r, st.win)) + (m.px ? ' · price ' + fmtPct(m.px.since_report_pct, 1, true) + " since" : "") + "</span></div>";
      }).join("");
    }
    function renderExtremes(rows, ex) {
      var s = '<section class="cd-sec" id="cd-extremes"><h3>Extremes <span class="sub">' + esc(roleLabel()) + " at the edge of their own range over " + WIN_WORD[st.win] + "</span></h3>";
      s += '<div class="cd-two">';
      [["high", "At the top of their range", ex.high, ex.ranked.slice(0, 5), "Nearest the top"], ["low", "At the bottom of their range", ex.low, ex.ranked.slice(-5).reverse(), "Nearest the bottom"]].forEach(function (b) {
        s += '<div class="cd-card"><h4>' + b[1] + ' <span class="sub">' + (b[0] === "high" ? "rank 95 or more" : "rank 5 or less") + " · " + b[2].length + "</span></h4>";
        if (b[2].length) s += boardRows(b[2], b[0]);
        else s += '<p class="cd-note">None this week. ' + b[4] + ":</p>" + boardRows(b[3], b[0]);
        s += "</div>";
      });
      s += '</div><p class="cd-note">The track is the three-year range of the group’s net position as a share of open interest; the tick is its middle, the dashed line is zero (net long to its right, net short to its left). The rings are where it stood thirteen and four weeks ago, the dot is now. The large number is the rank over ' + WIN_WORD[st.win] + '. <button type="button" class="cd-link" data-act="jump" data-val="cd-table">Every market, ranked →</button></p></section>';
      return s;
    }
    function renderMoves(rows) {
      var key = st.moves, list = rows.map(function (m) { var r = reading(doc, st.role, m); return r && num(r[key + "_pct"]) ? { m: m, r: r, v: r[key + "_pct"] } : null; }).filter(Boolean);
      list.sort(function (a, b) { return b.v - a.v; });
      var shown = st.movesAll || list.length <= 24 ? list : list.slice(0, 12).concat(list.slice(-12));
      var bars = shown.map(function (x) {
        return { id: x.m.id, label: label(x.m), sub: x.m.t && widthOf(1) > 600 ? x.m.name.slice(0, 24) : "", v: x.v, text: fmtNum(x.v, 1, true) + " pts · " + fmtK(x.r[key], true),
                 mark: key === "d1" && num(x.r.flow_z) && Math.abs(x.r.flow_z) >= 2, tip: mTip(x.m, x.r, key === "d1" && num(x.r.flow_z) ? "This week’s move is " + fmtNum(x.r.flow_z, 1, true) + " times its usual weekly swing" + (Math.abs(x.r.streak) > 1 ? "; " + Math.abs(x.r.streak) + " weeks running of " + (x.r.streak > 0 ? "buying" : "selling") : "") : "") };
      });
      var s = '<section class="cd-sec" id="cd-moves"><h3>Who moved <span class="sub">' + esc(roleLabel()) + " · change in net position, in points of open interest</span></h3>";
      s += '<div class="cd-bar2">' + chips("moves", [["d1", "This week"], ["d4", "Four weeks"], ["d13", "Thirteen weeks"]], st.moves) + "</div>";
      s += bars.length ? '<div class="cd-card pad">' + barsSvg(bars, { w: widthOf(1), labelW: widthOf(1) > 600 ? 230 : 120, center: true, aria: "Change in net position by market" }) + "</div>" : '<p class="cd-note">No market in this view has a change over that span.</p>';
      if (list.length > 24) s += '<button type="button" class="cd-more" data-act="movesall">' + (st.movesAll ? "Show the twelve largest each way" : "Show all " + list.length) + "</button>";
      s += '<p class="cd-note">Red bars are buying (the net position rose), blue bars selling. The figure beside each bar is the change in points of open interest and in contracts.' + (key === "d1" ? " ◆ marks a week at least twice the market’s usual weekly swing over three years." : "") + "</p></section>";
      return s;
    }
    function renderBreadth(rows) {
      var b = breadth(doc, rows, st), cols = [C.lowEnd, C.low, C.mid, C.high, C.highEnd], names = ["rank 5 or less", "5 to 20", "20 to 80", "80 to 95", "95 or more"];
      var s = '<section class="cd-sec" id="cd-breadth"><h3>By class <span class="sub">how many markets of each class sit where in their range · ' + esc(roleLabel()) + ", " + WIN_WORD[st.win] + "</span></h3><div class=\"cd-card pad\">";
      s += '<div class="cd-brow head"><span></span><span class="cd-dim">low in range ← share of the class’s ranked markets → high in range</span><span class="cd-dim">middle rank</span><span class="cd-dim">ranked</span></div>';
      b.forEach(function (c) {
        s += '<div class="cd-brow"><button type="button" class="cd-link" data-act="cls" data-val="' + esc(c.key) + '">' + esc(c.label) + '</button><span class="cd-stack">';
        if (c.ranked) c.bins.forEach(function (n, i) {
          if (!n) return;
          s += '<span style="flex:' + n + ";background:" + cols[i] + ";color:" + inkOn(cols[i]) + '" data-tip="' + esc(c.label + ": " + n + " of " + c.ranked + " ranked markets at " + names[i]) + '">' + n + "</span>";
        }); else s += '<span class="cd-dim" style="flex:1;background:transparent">no market with a record long enough</span>';
        s += "</span><span>" + rankBar(c.median, 56) + '</span><span class="cd-dim">' + c.ranked + " of " + c.n + "</span></div>";
      });
      s += '</div><p class="cd-note">Each bar is one class; the segments count its markets by rank. A class whose bar is mostly red has its ' + esc(roleLabel().toLowerCase()) + " high in their range across the board; mostly blue, low.</p></section>";
      return s;
    }
    function renderScatter(rows) {
      var pts = rows.map(function (m) { var r = reading(doc, st.role, m), p = rankOf(r, st.win); return m.px && p !== null && num(m.px[st.scy]) ? { m: m, r: r, x: p, y: m.px[st.scy] } : null; }).filter(Boolean);
      var s = '<section class="cd-sec" id="cd-scatter"><h3>Positioning against price <span class="sub">' + esc(roleLabel()) + "’ rank over " + WIN_WORD[st.win] + " against the price change " + PRICE_Y[st.scy] + "</span></h3>";
      s += '<div class="cd-bar2"><span class="cd-ctl-l">Price change</span>' + chips("scy", [["since_report_pct", "Since the report"], ["chg4w", "4 weeks"], ["chg13w", "13 weeks"], ["chg52w", "1 year"]], st.scy) + "</div>";
      if (pts.length < 3) return s + '<p class="cd-note">Too few markets in this view have both a rank and a banked price.</p></section>';
      var W = widthOf(1), H = W > 600 ? 430 : 360, pl = 46, pr = 16, pt = 16, pb = 38;
      var mags = pts.map(function (p) { return Math.abs(p.y); }).sort(function (x, y) { return x - y; }), p90 = mags[Math.floor((mags.length - 1) * 0.9)];
      var ymax = Math.max(1, Math.min(mags[mags.length - 1], Math.max(p90 * 1.8, 5)) * 1.12);          // a market far beyond the rest is drawn at the edge with its figure
      function X(v) { return pl + v / 100 * (W - pl - pr); }
      function Y(v) { return pt + (ymax - v) / (2 * ymax) * (H - pt - pb); }
      var g = '<svg class="cd-scatter" width="100%" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Rank against price change">';
      g += '<rect x="' + X(95) + '" y="' + pt + '" width="' + (X(100) - X(95)) + '" height="' + (H - pt - pb) + '" fill="' + C.highEnd + '" opacity="0.07"/><rect x="' + X(0) + '" y="' + pt + '" width="' + (X(5) - X(0)) + '" height="' + (H - pt - pb) + '" fill="' + C.lowEnd + '" opacity="0.07"/>';
      niceTicks(-ymax, ymax, 6).forEach(function (t) {
        g += '<line x1="' + pl + '" x2="' + (W - pr) + '" y1="' + Y(t).toFixed(1) + '" y2="' + Y(t).toFixed(1) + '" stroke="' + (t === 0 ? C.axis : C.grid) + '"/><text x="' + (pl - 6) + '" y="' + (Y(t) + 3.5).toFixed(1) + '" text-anchor="end" fill="' + C.muted + '" font-size="10">' + fmtNum(t, 0, true) + "%</text>";
      });
      [0, 20, 40, 50, 60, 80, 100].forEach(function (t) {
        g += '<line x1="' + X(t) + '" x2="' + X(t) + '" y1="' + pt + '" y2="' + (H - pb) + '" stroke="' + (t === 50 ? C.axis : C.grid) + '"' + (t === 50 ? "" : ' stroke-dasharray="1 4"') + '/><text x="' + X(t) + '" y="' + (H - pb + 14) + '" text-anchor="middle" fill="' + C.muted + '" font-size="10">' + t + "</text>";
      });
      g += '<text x="' + ((pl + W - pr) / 2) + '" y="' + (H - 6) + '" text-anchor="middle" fill="' + C.ink2 + '" font-size="11">rank of the net position over ' + WIN_WORD[st.win] + " (0 lowest, 100 highest)</text>";
      [[X(97), Y(ymax) + 14, "end", "High and rising"], [X(97), Y(-ymax) - 6, "end", "High and falling"], [X(3), Y(ymax) + 14, "start", "Low and rising"], [X(3), Y(-ymax) - 6, "start", "Low and falling"]].forEach(function (q) {
        g += '<text x="' + q[0] + '" y="' + q[1] + '" text-anchor="' + q[2] + '" fill="' + C.faint + '" font-size="11" font-weight="600">' + q[3] + "</text>";
      });
      pts.forEach(function (p) {
        var off = Math.abs(p.y) > ymax, cx = X(p.x).toFixed(1), cy = Y(clamp(p.y, -ymax, ymax)).toFixed(1), left = p.x > 88;
        var text = label(p.m) + (off ? " " + fmtPct(p.y, 0, true) + (p.y > 0 ? " ↑" : " ↓") : "");
        g += '<g class="cd-dot" data-act="open" data-id="' + esc(p.m.id) + '" data-tip="' + esc(mTip(p.m, p.r, p.m.px.label + " " + fmtPct(p.y, 1, true) + " " + PRICE_Y[st.scy])) + '"><circle cx="' + cx + '" cy="' + cy + '" r="13" fill="transparent"/><circle cx="' + cx + '" cy="' + cy + '" r="5" fill="' + divColor(p.x / 100) + '" stroke="' + C.card + '" stroke-width="2"/><text x="' + (+cx + (left ? -8 : 8)) + '" y="' + (+cy + 3.5) + '" text-anchor="' + (left ? "end" : "start") + '" fill="' + C.ink2 + '" font-size="10.5">' + esc(text) + "</text></g>";
      });
      return s + '<div class="cd-card pad">' + g + "</svg></div><p class=\"cd-note\">Right of the chart the group is high in its range, left low; above the line the price rose, below it fell. A market high in its range whose price is falling, or low and rising, is one where the position is being tested. Only markets with a banked price are shown (" + pts.length + "). A market whose price moved far more than the rest is drawn at the edge with its figure beside it.</p></section>";
    }
    function renderDollar() {
      var bet = doc.dollar;
      var s = '<section class="cd-sec" id="cd-dollar"><h3>The bet on the dollar <span class="sub">net position in ' + (bet && bet.legs ? bet.legs.length - 1 : 8) + " currencies’ futures, in dollars, turned over, plus the dollar index</span></h3>";
      if (!bet || !bet.available) return s + '<p class="cd-note">Not built this run: a currency’s positions or price could not be read.</p></section>';
      var role = st.role === "fast" ? "fast" : "spec", now = bet[role + "_now"], days = bet.dates.map(dayNo), from = SPAN_DAYS[st.dspan] ? days[days.length - 1] - SPAN_DAYS[st.dspan] : -1, idx = [];
      days.forEach(function (dd, i) { if (dd >= from) idx.push(i); });
      var built = timePanels(idx.map(function (i) { return days[i]; }), [{ title: "Billions of dollars; above zero is a bet on the dollar", h: 230, zero: true, fmt: function (v) { return fmtNum(v, 0, true); },
        series: [{ name: "Large speculators", color: C.s1, values: idx.map(function (i) { return bet.spec[i]; }), forceKey: true }, { name: "Hedge funds", color: C.s2, values: idx.map(function (i) { return bet.fast[i]; }) }] }], { w: widthOf(1.7 / 2.7), aria: "The bet on the dollar through time" });
      timeGeoms["cd-dollar-chart"] = { geom: built.geom, dates: idx.map(function (i) { return bet.dates[i]; }), read: function (k) { return "Large speculators " + fmtNum(bet.spec[idx[k]], 1, true) + "bn · hedge funds " + fmtNum(bet.fast[idx[k]], 1, true) + "bn"; },
        modes: { x: idx.map(function (i) { return bet.dates[i]; }), series: [idx.map(function (i) { return bet.spec[i]; }), idx.map(function (i) { return bet.fast[i]; })], names: ["Large speculators", "Hedge funds"], colors: [C.s1, C.s2], label: "Bet on the dollar, $bn" } };
      s += '<div class="cd-bar2">' + chips("dspan", [["1y", "1Y"], ["3y", "3Y"], ["5y", "5Y"], ["10y", "10Y"], ["all", "All"]], st.dspan) + '<span class="cd-read" id="cd-dollar-read"></span></div>';
      s += '<div class="cd-two wide"><div class="cd-card pad" id="cd-dollar-chart">' + built.svg + "</div><div class=\"cd-card pad\">";
      if (now) {
        s += "<h4>" + (role === "fast" ? "Hedge funds" : "Large speculators") + ' <span class="sub">' + esc(fmtDate(now.date)) + '</span></h4><div class="cd-big">' + esc(fmtUsd(Math.abs(now.usd))) + " " + (now.usd >= 0 ? "long the dollar" : "short the dollar") + '</div><div class="cd-dim">' + fmtNum(now.d1, 1, true) + "bn this week · " + fmtNum(now.d4, 1, true) + "bn in four weeks · rank " + fmtRank(now.p[st.win]) + " over " + WIN_WORD[st.win] + "</div>";
        var legs = now.by.map(function (l) {
          var m = doc.markets.filter(function (x) { return x.t === l.t; })[0];
          return { id: m && m.id, label: l.t, sub: m && widthOf(1 / 2.7) > 380 ? m.name.slice(0, 18) : "", v: l.usd / 1e9, text: fmtUsd(l.usd, true), tip: (m ? m.name : l.t) + ": net " + fmtInt(l.net, true) + " contracts, " + fmtUsd(l.usd, true) + (l.t === "DX" ? " (long the index is long the dollar)" : " (long the currency is short the dollar)") };
        }).sort(function (a, b) { return b.v - a.v; });
        s += barsSvg(legs, { w: widthOf(1 / 2.7), labelW: widthOf(1 / 2.7) > 380 ? 150 : 44, center: true, aria: "Net position by currency, in dollars" });
      }
      s += '</div></div><p class="cd-note">For each currency the net position in its futures is valued in dollars (contracts × contract size × the currency’s price on the report date). Long a currency is short the dollar, so the currencies are added and turned over; the dollar index’s own futures are added as they stand. Legs: ' + esc(bet.legs.join(", ")) + ". Weekly since " + esc(fmtDate(bet.dates[0])) + ", the first week every leg has a position and a banked price. The bars show each currency’s own net position in dollars: red is long that currency.</p></section>";
      return s;
    }
    function renderUsd(rows) {
      var list = rows.map(function (m) { var r = reading(doc, st.role, m); return r && num(r.usd) && m.usd ? { m: m, r: r } : null; }).filter(Boolean);
      var priced = list.filter(function (x) { return x.m.usd.basis !== "face value"; }).sort(function (a, b) { return b.r.usd - a.r.usd; });
      var face = list.filter(function (x) { return x.m.usd.basis === "face value"; }).sort(function (a, b) { return b.r.usd - a.r.usd; });
      var s = '<section class="cd-sec" id="cd-usd"><h3>In dollars <span class="sub">' + esc(roleLabel()) + "’ net position, contracts × contract size × price</span></h3>";
      if (!list.length) return s + '<p class="cd-note">No market in this view has a contract size and a banked price.</p></section>';
      function rowsOf(xs) { return xs.map(function (x) { return { id: x.m.id, label: label(x.m), sub: x.m.t && widthOf(0.5) > 420 ? x.m.name.slice(0, 20) : "", v: x.r.usd / 1e9, text: fmtUsd(x.r.usd, true), tip: mTip(x.m, x.r, "One contract: " + fmtUsd(x.m.usd.each) + " (" + x.m.usd.basis + ")") }; }); }
      var cut = st.usdAll || priced.length <= 24 ? priced : priced.slice(0, 12).concat(priced.slice(-12));
      s += '<div class="cd-two"><div class="cd-card pad"><h4>At market value <span class="sub">' + priced.length + " markets</span></h4>" + (priced.length ? barsSvg(rowsOf(cut), { w: widthOf(0.5), labelW: widthOf(0.5) > 420 ? 190 : 60, center: true, aria: "Net position in dollars at market value" }) : '<p class="cd-note">None in this view.</p>');
      if (priced.length > 24) s += '<button type="button" class="cd-more" data-act="usdall">' + (st.usdAll ? "Show the twelve largest each way" : "Show all " + priced.length) + "</button>";
      s += '</div><div class="cd-card pad"><h4>Treasuries and short rates, at face value <span class="sub">' + face.length + " markets</span></h4>" + (face.length ? barsSvg(rowsOf(face), { w: widthOf(0.5), labelW: widthOf(0.5) > 420 ? 190 : 60, center: true, aria: "Net position at face value" }) : '<p class="cd-note">None in this view.</p>') + "</div></div>";
      s += '<p class="cd-note">Red is net long, blue net short. Rate futures are shown apart because their figure is the face value of the debt the contracts stand for (a $1 million three-month SOFR contract moves $25 for a hundredth of a point), not a market value: the two lists are not to be added together.</p></section>';
      return s;
    }

    // ---- tables
    function tstate(id, col, dir) { if (!st.tbl[id]) st.tbl[id] = { col: col || null, dir: dir || 1, all: false }; return st.tbl[id]; }
    function table(id, cols, rows, opt2) {
      opt2 = opt2 || {};
      var ts = tstate(id, opt2.col, opt2.dir), sorted = rows, limit = opt2.limit || 25;
      if (ts.col) { var c = cols.filter(function (x) { return x.key === ts.col; })[0]; if (c) sorted = sortBy(rows, c.sort || c.get, ts.dir); }
      var shown = ts.all || sorted.length <= limit ? sorted : sorted.slice(0, limit);
      var s = '<div class="cd-tw"><table class="cd-t" id="' + id + '"><thead><tr>' + cols.map(function (c) {
        return '<th' + (c.num ? ' class="r"' : "") + ' aria-sort="' + (ts.col === c.key ? (ts.dir > 0 ? "ascending" : "descending") : "none") + '"><button type="button" data-act="sort" data-tbl="' + id + '" data-col="' + esc(c.key) + '"' + (c.tip ? ' data-tip="' + esc(c.tip) + '"' : "") + ">" + esc(c.label) + (ts.col === c.key ? (ts.dir > 0 ? " ▲" : " ▼") : "") + "</button></th>";
      }).join("") + "</tr></thead><tbody>";
      shown.forEach(function (r) {
        s += "<tr" + (opt2.rowId ? ' data-act="open" data-id="' + esc(opt2.rowId(r)) + '" tabindex="0"' : "") + ">" + cols.map(function (c) {
          return "<td" + (c.num ? ' class="r"' : "") + ">" + (c.html ? c.html(r) : esc((c.fmt || function (v) { return v; })(c.get(r)))) + "</td>";
        }).join("") + "</tr>";
      });
      s += "</tbody></table></div>";
      if (sorted.length > limit) s += '<button type="button" class="cd-more" data-act="tall" data-tbl="' + id + '">' + (ts.all ? "Show the first " + limit : "Show all " + sorted.length) + "</button>";
      return s;
    }
    function allCols() {
      function R(m) { return reading(doc, st.role, m); }
      function g(k) { return function (m) { var r = R(m); return r ? r[k] : null; }; }
      function gp(k) { return function (m) { return rankOf(R(m), k); }; }
      function px(k) { return function (m) { return m.px ? m.px[k] : null; }; }
      var order = {};
      doc.markets.forEach(function (m, i) { order[m.id] = i; });
      return [
        { key: "m", label: "Market", get: function (m) { return label(m); }, sort: function (m) { return label(m).toLowerCase(); }, csv: "Market", html: function (m) { return "<strong>" + esc(label(m)) + "</strong>" + (m.t ? ' <span class="cd-dim">' + esc(m.name) + "</span>" : ""); } },
        { key: "o", label: "Order", get: function (m) { return order[m.id] + 1; }, num: true, tip: "The desk’s own order: by class, leaders first, then by open interest" },
        { key: "cls", label: "Class", get: function (m) { return (doc.classes.filter(function (c) { return c.key === m.cls; })[0] || {}).label; } },
        { key: "oi", label: "Open interest", get: function (m) { return m.oi; }, num: true, fmt: fmtInt },
        { key: "oiw", label: "OI wk", get: function (m) { return m.oi_d1_pct; }, num: true, fmt: function (v) { return fmtPct(v, 1, true); }, tip: "Change in open interest this week" },
        { key: "net", label: "Net", get: g("net"), num: true, fmt: function (v) { return fmtInt(v, true); }, tip: "Longs less shorts, contracts" },
        { key: "pct", label: "% of OI", get: g("pct"), num: true, fmt: function (v) { return fmtPct(v, 1, true); } },
        { key: "rank", label: "Rank " + WIN_LABEL[st.win], get: gp(st.win), num: true, html: function (m) { return rankBar(gp(st.win)(m)); }, tip: "Where this week stands over " + WIN_WORD[st.win] },
        { key: "d1", label: "Wk", get: g("d1"), num: true, fmt: function (v) { return fmtInt(v, true); }, tip: "Change in net position this week, contracts" },
        { key: "d1p", label: "Wk pts", get: g("d1_pct"), num: true, fmt: function (v) { return fmtNum(v, 1, true); }, tip: "This week’s change in points of open interest" },
        { key: "d4p", label: "4w pts", get: g("d4_pct"), num: true, fmt: function (v) { return fmtNum(v, 1, true); } },
        { key: "d13p", label: "13w pts", get: g("d13_pct"), num: true, fmt: function (v) { return fmtNum(v, 1, true); } },
        { key: "p1", label: "1Y", get: gp("1y"), num: true, fmt: fmtRank }, { key: "p3", label: "3Y", get: gp("3y"), num: true, fmt: fmtRank },
        { key: "p5", label: "5Y", get: gp("5y"), num: true, fmt: fmtRank }, { key: "p10", label: "10Y", get: gp("10y"), num: true, fmt: fmtRank },
        { key: "pa", label: "All", get: gp("all"), num: true, fmt: fmtRank, tip: "Rank over the market’s whole record" },
        { key: "z", label: "z 3Y", get: g("z3y"), num: true, fmt: function (v) { return fmtNum(v, 1, true); }, tip: "Standard deviations from its three-year average" },
        { key: "fz", label: "Move z", get: g("flow_z"), num: true, fmt: function (v) { return fmtNum(v, 1, true); }, tip: "This week’s change against three years of weekly changes" },
        { key: "st", label: "Streak", get: g("streak"), num: true, fmt: function (v) { return num(v) && v ? fmtInt(v, true) + "w" : "—"; }, tip: "Weeks running the net position has moved the same way (+ buying, − selling)" },
        { key: "fl", label: "Last flip", get: function (m) { var r = R(m); return r && r.flip ? r.flip.weeks : null; }, num: true, html: function (m) { var r = R(m); return r && r.flip ? r.flip.weeks + "w to " + r.flip.to : "—"; }, tip: "Weeks since the net position last changed sign" },
        { key: "tl", label: "Traders L", get: g("tl"), num: true, fmt: fmtInt }, { key: "ts", label: "Traders S", get: g("ts"), num: true, fmt: fmtInt },
        { key: "lp", label: "Longs 3Y", get: g("lp3y"), num: true, fmt: fmtRank, tip: "Rank of the group’s long positions alone (share of open interest), three years" },
        { key: "sp", label: "Shorts 3Y", get: g("sp3y"), num: true, fmt: fmtRank, tip: "Rank of the group’s short positions alone, three years" },
        { key: "c4l", label: "Top 4 L", get: function (m) { return m.conc ? m.conc.l4 : null; }, num: true, fmt: function (v) { return fmtPct(v, 1); }, tip: "Share of open interest held net long by the four largest traders" },
        { key: "c4s", label: "Top 4 S", get: function (m) { return m.conc ? m.conc.s4 : null; }, num: true, fmt: function (v) { return fmtPct(v, 1); }, tip: "Share of open interest held net short by the four largest traders" },
        { key: "tr", label: "Traders", get: function (m) { return m.traders; }, num: true, fmt: fmtInt, tip: "Reporting traders in the market" },
        { key: "pxs", label: "Price since", get: px("since_report_pct"), num: true, fmt: function (v) { return fmtPct(v, 1, true); }, tip: "Price change since the report date" },
        { key: "px13", label: "Price 13w", get: px("chg13w"), num: true, fmt: function (v) { return fmtPct(v, 1, true); } },
        { key: "usd", label: "Net $", get: g("usd"), num: true, fmt: function (v) { return fmtUsd(v, true); } },
        { key: "wk", label: "Weeks", get: function (m) { return m.weeks; }, num: true, fmt: fmtInt, tip: "Weeks of history held for the market" },
        { key: "sp52", label: "52 weeks", get: function (m) { var k = st.role === "spec" ? "spec" : st.role === "fast" ? "fast" : null, a = k && m.spark && m.spark[k]; if (!a) return null; var xs = a.filter(num); return xs.length > 1 ? Math.round((xs[xs.length - 1] - xs[0]) * 10) / 10 : null; }, num: true,
          html: function (m) { var k = st.role === "fast" ? "fast" : "spec"; return m.spark && m.spark[k] ? spark(m.spark[k], 96, 22, C.s1) : ""; }, tip: "Net position as a share of open interest over 52 weeks (" + (st.role === "fast" ? "hedge funds" : "large speculators") + "); sorts by its change over the year" }
      ];
    }
    function renderTable(rows) {
      var q = st.q.trim().toLowerCase(), list = q ? rows.filter(function (m) { return (label(m) + " " + m.name + " " + (m.full || "") + " " + m.code).toLowerCase().indexOf(q) >= 0; }) : rows;
      var s = '<section class="cd-sec" id="cd-table"><h3>Every market <span class="sub">' + list.length + " of " + rows.length + " in this view · " + esc(roleLabel()) + " · select a heading to sort, again to turn it round</span></h3>";
      s += '<div class="cd-bar2"><input type="search" id="cd-q" class="cd-q" placeholder="Find a market" aria-label="Find a market" value="' + esc(st.q) + '"><button type="button" class="cd-chip" data-act="csv">Download (CSV)</button></div>';
      s += table("cd-t-all", allCols(), list, { limit: 25, rowId: function (m) { return m.id; }, col: "o", dir: 1 });
      return s + "</section>";
    }
    function renderMethod() {
      var b = doc.bank || {}, r = b.reports || {};
      var s = '<section class="cd-sec" id="cd-method"><h3>How to read this, and its limits</h3><div class="cd-card pad cd-method">';
      s += "<p><strong>What it is.</strong> Every week the CFTC publishes who held what in each futures market at Tuesday’s close. This page shows each trader group’s net position (longs less shorts), how it changed, and where it stands in its own past.</p>";
      s += "<p><strong>The groups.</strong> " + doc.roles.map(function (x) { return "<em>" + esc(x.label) + "</em>: " + esc(x.note); }).join(" ") + "</p>";
      s += "<ul>" + doc.notes.map(function (n) { return "<li>" + esc(n) + "</li>"; }).join("") + "</ul>";
      s += "<p><strong>Limits.</strong> A rank describes; it does not forecast. Positions are three days old when published and can be ten or more by the time the next report arrives. The figures are the CFTC’s as they stand today, including any later corrections, not as first published. A group is the CFTC’s classification of a trader, not of a trade: a hedge fund hedging and a hedge fund betting are counted alike.</p>";
      s += '<p class="cd-dim">Read from the warehouse: legacy report ' + esc((r.legacy || {}).first) + " to " + esc((r.legacy || {}).newest) + " (" + fmtInt((r.legacy || {}).rows) + " rows), traders in financial futures " + esc((r.tff || {}).first) + " to " + esc((r.tff || {}).newest) + " (" + fmtInt((r.tff || {}).rows) + "), disaggregated " + esc((r.disagg || {}).first) + " to " + esc((r.disagg || {}).newest) + " (" + fmtInt((r.disagg || {}).rows) + "). Engine " + esc(doc.engine) + " " + esc(doc.version) + ", built " + esc((doc.generated_at || "").slice(0, 16).replace("T", " ")) + " UTC; this report first read " + esc((doc.first_read_at || "").slice(0, 16).replace("T", " ")) + " UTC.</p>";
      s += '<p id="cd-check" class="cd-check' + (checks.differ.length ? " bad" : "") + '">' + (checks.differ.length ? "This page re-derived " + fmtInt(checks.figures) + " figures from the document and " + checks.differ.length + " differ: " + esc(checks.differ.slice(0, 3).join("; ")) : "Checked on this page: " + fmtInt(checks.figures) + " figures re-derived from the document’s own longs, shorts and open interest, and the engine’s list of extremes rebuilt from its rows. None differ.") + "</p>";
      return s + "</div></section>";
    }

    // ---- a market's sheet
    function sheetCols(m) {
      function p(k) { return function (x) { return rankOf(x.r, k); }; }
      function f(k) { return function (x) { return x.r[k]; }; }
      return [
        { key: "g", label: "Group", get: function (x) { return x.label; }, html: function (x) { return '<span class="cd-key" style="background:' + GROUP_COLOR[x.k] + '"></span>' + esc(x.label) + ' <span class="cd-dim">' + esc(x.rep) + "</span>"; } },
        { key: "l", label: "Long", get: f("l"), num: true, fmt: fmtInt }, { key: "s", label: "Short", get: f("s"), num: true, fmt: fmtInt },
        { key: "sp", label: "Spreading", get: f("sp"), num: true, fmt: fmtInt, tip: "Contracts held long and short at once, in different months" },
        { key: "net", label: "Net", get: f("net"), num: true, fmt: function (v) { return fmtInt(v, true); } },
        { key: "pct", label: "% of OI", get: f("pct"), num: true, fmt: function (v) { return fmtPct(v, 1, true); } },
        { key: "d1", label: "Wk", get: f("d1"), num: true, fmt: function (v) { return fmtInt(v, true); } }, { key: "d4", label: "4w", get: f("d4"), num: true, fmt: function (v) { return fmtInt(v, true); } },
        { key: "d13", label: "13w", get: f("d13"), num: true, fmt: function (v) { return fmtInt(v, true); } },
        { key: "p1", label: "1Y", get: p("1y"), num: true, html: function (x) { return rankBar(p("1y")(x), 40); } }, { key: "p3", label: "3Y", get: p("3y"), num: true, html: function (x) { return rankBar(p("3y")(x), 40); } },
        { key: "p5", label: "5Y", get: p("5y"), num: true, html: function (x) { return rankBar(p("5y")(x), 40); } }, { key: "p10", label: "10Y", get: p("10y"), num: true, html: function (x) { return rankBar(p("10y")(x), 40); } },
        { key: "pa", label: "All", get: p("all"), num: true, html: function (x) { return rankBar(p("all")(x), 40); } },
        { key: "z", label: "z 3Y", get: f("z3y"), num: true, fmt: function (v) { return fmtNum(v, 1, true); } }, { key: "fz", label: "Move z", get: f("flow_z"), num: true, fmt: function (v) { return fmtNum(v, 1, true); } },
        { key: "st", label: "Streak", get: f("streak"), num: true, fmt: function (v) { return num(v) && v ? fmtInt(v, true) + "w" : "—"; } },
        { key: "fl", label: "Last flip", get: function (x) { return x.r.flip ? x.r.flip.weeks : null; }, num: true, html: function (x) { return x.r.flip ? x.r.flip.weeks + "w to " + x.r.flip.to : "—"; } },
        { key: "tl", label: "Traders L", get: f("tl"), num: true, fmt: fmtInt }, { key: "ts", label: "Traders S", get: f("ts"), num: true, fmt: fmtInt },
        { key: "lp", label: "Longs 3Y", get: f("lp3y"), num: true, fmt: fmtRank }, { key: "sp3", label: "Shorts 3Y", get: f("sp3y"), num: true, fmt: fmtRank },
        { key: "usd", label: "Net $", get: f("usd"), num: true, fmt: function (v) { return fmtUsd(v, true); } }
      ];
    }
    function renderSheet() {
      var host = $("cd-sheet");
      if (!host) return;
      if (!st.open) { host.innerHTML = ""; host.hidden = true; return; }
      host.hidden = false;
      var m = doc.markets.filter(function (x) { return x.id === st.open; })[0];
      if (!m) { host.innerHTML = ""; host.hidden = true; return; }
      var r = reading(doc, st.role, m), gk = groupKey(doc, st.role, m), cls = (doc.classes.filter(function (c) { return c.key === m.cls; })[0] || {}).label;
      var s = '<section class="cd-sec cd-sheetbox" aria-label="' + esc(m.name) + '"><div class="cd-sh-head"><h3>' + (m.t ? esc(m.t) + " · " : "") + esc(m.name) + ' <span class="sub">' + esc(m.full || "") + " · " + esc(cls) + " · " + esc(m.units || "") + '</span></h3><button type="button" class="cd-chip" data-act="close" aria-label="Close the sheet">Close ✕</button></div>';
      s += '<div class="cd-stats">';
      function stat(l, v, n) { s += '<div class="cd-stat"><div class="cd-kpi-l">' + l + '</div><div class="cd-stat-v">' + v + "</div>" + (n ? '<div class="cd-kpi-n">' + n + "</div>" : "") + "</div>"; }
      if (r) {
        stat(esc(roleLabel()) + ", net", fmtInt(r.net, true), fmtPct(r.pct, 1, true) + " of open interest" + (num(r.usd) ? " · " + fmtUsd(r.usd, true) : ""));
        stat("Rank over " + WIN_WORD[st.win], rankBar(rankOf(r, st.win), 70), esc(phrase(r, st.win)));
        stat("This week", fmtInt(r.d1, true), "4 weeks " + fmtInt(r.d4, true) + " · 13 weeks " + fmtInt(r.d13, true));
        stat("Longs / shorts", fmtK(r.l) + " / " + fmtK(r.s), (num(r.tl) ? r.tl + " traders long, " + r.ts + " short" : "longs rank " + fmtRank(r.lp3y) + ", shorts " + fmtRank(r.sp3y) + " (3Y)"));
        stat("Run", r.streak ? Math.abs(r.streak) + (Math.abs(r.streak) === 1 ? " week " : " weeks ") + (r.streak > 0 ? "buying" : "selling") : "—", r.flip ? "last changed sides " + r.flip.weeks + " weeks ago, to net " + r.flip.to : "never changed sides in its record");
      } else stat(esc(roleLabel()), "—", "not a group of this market’s report; choose another under Who");
      stat("Open interest", fmtInt(m.oi), fmtPct(m.oi_d1_pct, 1, true) + " this week · rank " + fmtRank(m.oi_p3y) + " (3Y) · " + fmtInt(m.traders) + " traders");
      if (m.px) stat(esc(m.px.label), fmtPrice(m.px.last), fmtPct(m.px.since_report_pct, 1, true) + " since the report · 13 weeks " + fmtPct(m.px.chg13w, 1, true) + (m.px.regime_1w ? " · report week: " + m.px.regime_1w : ""));
      if (m.conc && num(m.conc.l4)) stat("Four largest traders", fmtPct(m.conc.l4, 1) + " long / " + fmtPct(m.conc.s4, 1) + " short", "net, of open interest · ranks " + fmtRank(m.conc.l4_p3y) + " / " + fmtRank(m.conc.s4_p3y) + " (3Y)");
      s += "</div>";
      if (m.px && m.px.stand) s += '<p class="cd-note cd-stand"><strong>The price here is ' + esc(m.px.label) + ".</strong> " + esc(m.px.stand) + " It is drawn and counted under its own name, and no dollar figure is taken from it.</p>";
      if (sheetState === "loading") s += '<p class="cd-note">Reading the market’s history…</p>';
      else if (sheetState === "failed") s += '<p class="cd-note cd-warn">The market’s history could not be read. The figures above are this week’s, from the desk’s document.</p>';
      else if (sheet && sheet.id === m.id) s += sheetCharts(m, gk);
      var groups = [];
      ["legacy", m.detail].forEach(function (rep) { if (rep) SETS[rep].forEach(function (k) { if (m.g[k]) groups.push({ k: k, r: m.g[k], label: doc.groups[rep][k], rep: rep === "legacy" ? "legacy" : rep === "tff" ? "financial" : "disaggregated" }); }); });
      s += '<h4>Every group this week</h4>' + table("cd-t-groups", sheetCols(m), groups, { limit: 12 });
      if (sheet && sheet.id === m.id) s += sheetStudy(m) + sheetWeeks(m);
      host.innerHTML = s + "</section>";
      bindTime();
    }
    function activeSet(m, gk) {
      var want = st.set || (gk && SETS.legacy.indexOf(gk) < 0 ? "detail" : "legacy");
      if (want === "detail" && !(sheet.detail && sheet.detail.dates.length)) want = "legacy";
      return want;
    }
    function sheetCharts(m, gk) {
      var setName = activeSet(m, gk), blk = setName === "detail" ? sheet.detail : sheet.legacy, rep = setName === "detail" ? sheet.detail.report : "legacy";
      var keys = SETS[rep].filter(function (k) { return blk.g[k]; }), focus = keys.indexOf(gk) >= 0 ? gk : keys[0];
      var days = blk.dates.map(dayNo), from = SPAN_DAYS[st.span] ? days[days.length - 1] - SPAN_DAYS[st.span] : -1, idx = [];
      days.forEach(function (dd, i) { if (dd >= from) idx.push(i); });
      function cut(a) { return idx.map(function (i) { return a ? a[i] : null; }); }
      function netOf(k) { var g = blk.g[k]; return g.l.map(function (l, i) { return num(l) && num(g.s[i]) ? l - g.s[i] : null; }); }
      var ratio = netOf(focus).map(function (v, i) { return num(v) && blk.oi[i] > 0 ? v / blk.oi[i] : null; });
      var weeks = (doc.windows.filter(function (w) { return w.key === st.win; })[0] || {}).weeks || null, rk = trail(days, ratio, weeks);
      var panels = [], fg = blk.g[focus], fc = GROUP_COLOR[focus], lbl = doc.groups[rep];
      if (sheet.px) {
        var byDate = {};
        sheet.legacy.dates.forEach(function (dt, i) { byDate[dt] = sheet.px.weekly[i]; });
        panels.push({ title: sheet.px.label + ", weekly close on the report date", h: 150, fmt: fmtPrice, series: [{ name: "Price", color: C.ink, values: idx.map(function (i) { return byDate[blk.dates[i]]; }), width: 1.6 }] });
      }
      panels.push({ title: "Net position, contracts", h: 190, zero: true, series: keys.map(function (k) { return { name: lbl[k], color: GROUP_COLOR[k], values: cut(netOf(k)), width: k === focus ? 2.4 : 1.6, forceKey: true }; }) });
      panels.push({ title: lbl[focus] + ": rank against " + WIN_WORD[st.win] + " before each week", h: 100, min: 0, max: 100, fmt: function (v) { return String(Math.round(v)); },
        bands: [{ from: 95, to: 100, fill: "rgba(240,112,95,0.16)" }, { from: 0, to: 5, fill: "rgba(90,160,240,0.16)" }], series: [{ name: "Rank", color: fc, values: cut(rk), width: 1.6 }] });
      panels.push({ title: lbl[focus] + ": longs and shorts, contracts", h: 120, zero: true, series: [{ name: "Long", color: fc, values: cut(fg.l), forceKey: true }, { name: "Short", color: fc, values: cut(fg.s), dash: "4 3" }].concat(fg.sp ? [{ name: "Spreading", color: C.muted, values: cut(fg.sp), width: 1.2 }] : []) });
      panels.push({ title: "Open interest, contracts", h: 90, zero: true, series: [{ name: "Open interest", color: C.ink2, values: cut(blk.oi), width: 1.6 }] });
      if (fg.tl) panels.push({ title: lbl[focus] + ": number of traders", h: 90, zero: true, fmt: function (v) { return String(Math.round(v)); }, series: [{ name: "Long", color: fc, values: cut(fg.tl), forceKey: true, width: 1.6 }, { name: "Short", color: fc, values: cut(fg.ts), dash: "4 3", width: 1.6 }] });
      if (blk.conc && blk.conc.l4.some(num)) panels.push({ title: "Four largest traders, net, % of open interest", h: 90, zero: true, fmt: function (v) { return fmtNum(v, 0); }, series: [{ name: "Long", color: C.high, values: cut(blk.conc.l4), forceKey: true, width: 1.6 }, { name: "Short", color: C.low, values: cut(blk.conc.s4), width: 1.6 }] });
      var W = Math.max(300, Math.floor(el.clientWidth || 1100) - 62), built = timePanels(idx.map(function (i) { return days[i]; }), panels, { w: W, aria: m.name + " through time" });
      var mx = panels[0].fmt === fmtPrice ? [panels[0].series[0].values] : [], mn = mx.length ? [sheet.px.label] : [], mc = mx.length ? [C.ink] : [];
      timeGeoms["cd-sheet-chart"] = { geom: built.geom, dates: idx.map(function (i) { return blk.dates[i]; }), panels: panels,
        modes: { x: idx.map(function (i) { return blk.dates[i]; }), series: mx.concat([cut(blk.oi)]), names: mn.concat(["Open interest"]), colors: mc.concat([C.s1]), label: m.name }, read: function (k) {
        return panels.map(function (p) { return p.series.map(function (sr) { return (p.series.length > 1 || sr.forceKey ? sr.name + " " : p.title.split(",")[0].split(":")[0] + " ") + (p.fmt || fmtInt)(sr.values[k]); }).join(" / "); }).slice(0, 4).join(" · ");
      } };
      var s = '<div class="cd-bar2"><span class="cd-ctl-l">Groups</span>' + chips("set", [["legacy", "Legacy (since " + sheet.legacy.dates[0].slice(0, 4) + ")"]].concat(sheet.detail ? [["detail", (sheet.detail.report === "tff" ? "Financial" : "Disaggregated") + " (since " + sheet.detail.dates[0].slice(0, 4) + ")"]] : []), setName) +
        '<span class="cd-ctl-l" style="margin-left:14px">Span</span>' + chips("span", [["1y", "1Y"], ["3y", "3Y"], ["5y", "5Y"], ["10y", "10Y"], ["all", "All"]], st.span) + "</div>";
      s += '<div class="cd-read" id="cd-sheet-read">Move over the charts to read a week.</div><div class="cd-card pad" id="cd-sheet-chart">' + built.svg + "</div>";
      return s;
    }
    function sheetStudy(m) {
      var roleK = st.role === "fast" ? "fast" : "spec", sd = sheet.study && sheet.study[roleK];
      var who = roleK === "fast" ? "hedge funds" : "large speculators";
      var s = "<h4>What followed past extremes <span class=\"sub\">" + esc(who) + ", ranked each week against the three years before it</span></h4>";
      if (!sd) return s + '<p class="cd-note">Not counted for this market: it has no banked price, or fewer than two years of weeks that can be ranked and priced.</p>';
      var rows = [["After a high extreme (rank 95 or more)", sd.high], ["After a low extreme (rank 5 or less)", sd.low], ["Every week", { after: sd.base, episodes: sd.weeks }]];
      var anyJump = false;
      function after(h) {
        return { key: h, label: h + " weeks", get: function (x) { return x.e.fwd[h]; }, num: true, fmt: function (v) { return fmtPct(v, 1, true); },
                 html: function (x) { var v = x.e.fwd[h]; return esc(fmtPct(v, 1, true)) + (x.e.jump && x.e.jump.indexOf(h) >= 0 ? ' <span class="cd-dag" title="a one-day move of more than 25% falls inside this window">†</span>' : ""); } };
      }
      s += '<div class="cd-tw"><table class="cd-t"><thead><tr><th>Price change after</th><th class="r">Cases</th>' + ["4", "13", "26"].map(function (h) { return '<th class="r">' + h + " weeks: rose</th><th class=\"r\">middle</th><th class=\"r\">worst</th><th class=\"r\">best</th>"; }).join("") + "</tr></thead><tbody>";
      rows.forEach(function (x) {
        s += "<tr><td>" + x[0] + '</td><td class="r">' + fmtInt(x[1].episodes) + "</td>" + ["4", "13", "26"].map(function (h) {
          var a = x[1].after[h];
          if (a.jump) anyJump = true;
          return '<td class="r">' + (a.n ? a.up + " of " + a.n + (a.jump ? ' <span class="cd-dag" title="' + a.jump + (a.jump === 1 ? " of these windows holds" : " of these windows hold") + ' a one-day move of more than 25%">†</span>' : "") : "—") + '</td><td class="r">' + fmtPct(a.median_pct, 1, true) + '</td><td class="r">' + fmtPct(a.worst_pct, 1, true) + '</td><td class="r">' + fmtPct(a.best_pct, 1, true) + "</td>";
        }).join("") + "</tr>";
      });
      s += "</tbody></table></div>";
      var eps = sd.high.list.map(function (e) { return { side: "high", e: e }; }).concat(sd.low.list.map(function (e) { return { side: "low", e: e }; }));
      s += table("cd-t-eps", [
        { key: "d", label: "Week", get: function (x) { return x.e.date; }, fmt: fmtDate, sort: function (x) { return x.e.date; } },
        { key: "s", label: "Extreme", get: function (x) { return x.side; } },
        { key: "r", label: "Rank", get: function (x) { return x.e.rank; }, num: true, fmt: fmtRank },
        after("4"), after("13"), after("26")
      ], eps, { limit: 8, col: "d", dir: -1 });
      if (eps.some(function (x) { return x.e.jump && x.e.jump.length; })) anyJump = true;
      s += '<p class="cd-note">A case is the first week of a run of extreme weeks (runs at least thirteen weeks apart), ' + sd.high.weeks + " high weeks and " + sd.low.weeks + " low weeks since " + esc(fmtDate(sd.from)) + ". The price is " + esc(m.px ? m.px.label : "the banked price") + ", from the first close after the report’s normal publication day. Few cases, and what happened is not a forecast. A blank is a horizon that has not yet passed.</p>";
      var what = m.px && m.px.what;
      if (what === "future" || anyJump || (m.px && m.px.stand)) {
        s += '<p class="cd-note">';
        if (what === "future") s += "This price is the nearest futures contract as banked, not adjusted for the roll from one contract month to the next: it shows what the front price did, not what a position held through the rolls earned. ";
        if (anyJump) s += '<span class="cd-dag">†</span> A one-day move of more than 25% in this futures price falls inside the window — a contract roll, or a dislocation (crude oil in April 2020). The window is counted like any other; the mark says which figures it sits in. ';
        if (m.px && m.px.stand) s += esc(m.px.stand);
        s += "</p>";
      }
      return s;
    }
    function sheetWeeks(m) {
      var gk = groupKey(doc, st.role, m), setName = activeSet(m, gk), blk = setName === "detail" ? sheet.detail : sheet.legacy, rep = setName === "detail" ? sheet.detail.report : "legacy";
      var keys = SETS[rep].filter(function (k) { return blk.g[k]; }), rows = blk.dates.map(function (dt, i) { return i; });
      var cols = [{ key: "d", label: "Week", get: function (i) { return blk.dates[i]; }, fmt: fmtDate, sort: function (i) { return blk.dates[i]; } }, { key: "oi", label: "Open interest", get: function (i) { return blk.oi[i]; }, num: true, fmt: fmtInt }];
      keys.forEach(function (k) {
        var nm = doc.groups[rep][k];
        cols.push({ key: k + "l", label: nm + " long", get: function (i) { return blk.g[k].l[i]; }, num: true, fmt: fmtInt });
        cols.push({ key: k + "s", label: "short", get: function (i) { return blk.g[k].s[i]; }, num: true, fmt: fmtInt });
        cols.push({ key: k + "n", label: "net", get: function (i) { var g = blk.g[k]; return num(g.l[i]) && num(g.s[i]) ? g.l[i] - g.s[i] : null; }, num: true, fmt: function (v) { return fmtInt(v, true); } });
      });
      return "<h4>Every week <span class=\"sub\">" + rows.length + " reports, " + esc(fmtDate(blk.dates[0])) + " to " + esc(fmtDate(blk.dates[blk.dates.length - 1])) + "</span></h4>" + table("cd-t-weeks", cols, rows, { limit: 12, col: "d", dir: -1 });
    }

    // ---- the whole page
    function render() {
      if (!doc) return;
      var rows = scopeRows(doc, st), ex = extremes(doc, rows, st);
      timeGeoms = {};
      el.innerHTML = renderStatus() + '<section class="cd-sec" id="cd-glance"><h3>This week at a glance <span class="sub">' + esc(roleLabel()) + " \u00B7 ranked against " + WIN_WORD[st.win] + " \u00B7 " + rows.length + (st.scope === "all" ? " markets" : " leaders") + "</span></h3>" +
        renderControls() + renderKpis(rows, ex) + "</section>" + renderMap(rows) + '<div id="cd-sheet" hidden></div>' + renderExtremes(rows, ex) + renderMoves(rows) +
        renderBreadth(rows) + renderScatter(rows) + renderDollar() + renderUsd(rows) + renderTable(rows) + renderMethod();
      renderSheet();
      bindTime();
      if (opt.onRender) opt.onRender(api2);
    }
    function bindTime() {
      Object.keys(timeGeoms).forEach(function (id) {
        var box = $(id), tg = timeGeoms[id];
        if (!box || box.getAttribute("data-bound")) return;
        box.setAttribute("data-bound", "1");
        try { if (tg.modes && root) (root.__jhcmQ = root.__jhcmQ || []).push([box, tg.modes]); } catch (e) {}
        var svg = box.querySelector("svg"), cross = box.querySelector(".cd-cross"), readEl = $(id.replace("-chart", "-read"));
        function move(ev) {
          var rect = svg.getBoundingClientRect(), g = tg.geom, vx = (ev.clientX - rect.left) / rect.width * (g.padL + g.plotW + 12), day = g.x0 + (vx - g.padL) / g.plotW * (g.x1 - g.x0);
          var lo = 0, hi = g.days.length - 1;
          while (hi - lo > 1) { var mid = (lo + hi) >> 1; if (g.days[mid] < day) lo = mid; else hi = mid; }
          var k = Math.abs(g.days[lo] - day) <= Math.abs(g.days[hi] - day) ? lo : hi, x = g.padL + (g.days[k] - g.x0) / (g.x1 - g.x0) * g.plotW;
          cross.setAttribute("x1", x.toFixed(1)); cross.setAttribute("x2", x.toFixed(1)); cross.setAttribute("visibility", "visible");
          if (readEl) readEl.textContent = fmtDate(tg.dates[k], true) + " — " + tg.read(k);
        }
        svg.addEventListener("pointermove", move);
        svg.addEventListener("pointerdown", move);
        svg.addEventListener("pointerleave", function () { cross.setAttribute("visibility", "hidden"); });
      });
    }
    function openMarket(id) {
      st.open = id; st.set = null; sheet = null; sheetState = "loading";
      renderSheet();
      var host = $("cd-sheet");
      if (host && host.scrollIntoView && !opt.noScroll) host.scrollIntoView({ behavior: "smooth", block: "start" });
      getJson((doc.market_prefix || "data/cot-desk/") + id + ".json").then(function (x) {
        if (st.open !== id) return;
        sheet = x; sheetState = "ok"; renderSheet();
        if (opt.onRender) opt.onRender(api2);
      }).catch(function () { if (st.open !== id) return; sheetState = "failed"; renderSheet(); if (opt.onRender) opt.onRender(api2); });
    }
    function download(name, text) {
      var a = d.createElement("a");
      a.href = win.URL.createObjectURL(new win.Blob([text], { type: "text/csv" }));
      a.download = name; d.body.appendChild(a); a.click(); a.remove();
    }
    el.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target.closest("[data-act]") : null;
      if (!t || !el.contains(t)) return;
      var act = t.getAttribute("data-act"), val = t.getAttribute("data-val");
      if (tip) tip.style.display = "none";
      if (act === "open") { openMarket(t.getAttribute("data-id")); return; }
      if (act === "close") { st.open = null; sheet = null; renderSheet(); return; }
      if (act === "sort") {
        var ts = tstate(t.getAttribute("data-tbl")), col = t.getAttribute("data-col");
        if (ts.col === col) ts.dir = -ts.dir; else { ts.col = col; ts.dir = col === "m" || col === "cls" || col === "g" || col === "s" ? 1 : -1; }
      } else if (act === "tall") { var t2 = tstate(t.getAttribute("data-tbl")); t2.all = !t2.all; }
      else if (act === "movesall") st.movesAll = !st.movesAll;
      else if (act === "usdall") st.usdAll = !st.usdAll;
      else if (act === "csv") { var rows = scopeRows(doc, st); download("cot-" + doc.report_date + "-" + st.role + ".csv", csvOf(allCols().filter(function (c) { return c.key !== "sp52"; }), rows)); return; }
      else if (act === "jump") { var tgt = $(val); if (tgt && tgt.scrollIntoView) tgt.scrollIntoView({ behavior: "smooth", block: "start" }); return; }
      else if (act === "cls") st.cls = val || null;
      else if (act === "set" || act === "span") { st[act] = val; save(); renderSheet(); return; }
      else if (st.hasOwnProperty(act)) st[act] = val;
      else return;
      save();
      var keepOpen = st.open, sheetWas = sheet, stateWas = sheetState, y = win.pageYOffset;
      render();
      if (keepOpen) { sheet = sheetWas; sheetState = stateWas; renderSheet(); }
      if (act === "sort" || act === "tall" || act === "movesall" || act === "usdall") win.scrollTo(0, y);
    });
    el.addEventListener("keydown", function (ev) {
      if ((ev.key === "Enter" || ev.key === " ") && ev.target.getAttribute && ev.target.getAttribute("data-act") === "open" && ev.target.tagName !== "BUTTON") { ev.preventDefault(); openMarket(ev.target.getAttribute("data-id")); }
    });
    el.addEventListener("input", function (ev) {
      if (ev.target.id !== "cd-q") return;
      st.q = ev.target.value;
      var sec = $("cd-table"), rows = scopeRows(doc, st), tmp = d.createElement("div");
      tmp.innerHTML = renderTable(rows);
      sec.parentNode.replaceChild(tmp.firstChild, sec);
      var q = $("cd-q"); q.focus(); q.setSelectionRange(st.q.length, st.q.length);
    });
    function showTip(ev) {
      var t = ev.target.closest ? ev.target.closest("[data-tip]") : null, text = t && t.getAttribute("data-tip");
      if (!tip) { tip = d.createElement("div"); tip.className = "cd-tip"; tip.setAttribute("role", "tooltip"); d.body.appendChild(tip); }
      if (!text) { tip.style.display = "none"; return; }
      tip.textContent = text; tip.style.display = "block";
      var w = tip.offsetWidth, h = tip.offsetHeight, x = ev.clientX + 14, y = ev.clientY + 16, vw = d.documentElement.clientWidth, vh = d.documentElement.clientHeight;
      if (x + w > vw - 8) x = Math.max(8, ev.clientX - w - 12);
      if (y + h > vh - 8) y = Math.max(8, ev.clientY - h - 12);
      tip.style.left = x + "px"; tip.style.top = y + "px";
    }
    el.addEventListener("pointermove", showTip);
    el.addEventListener("pointerleave", function () { if (tip) tip.style.display = "none"; });
    el.addEventListener("focusin", function (ev) { var t = ev.target.closest ? ev.target.closest("[data-tip]") : null; if (t && tip !== null) { var b = t.getBoundingClientRect(); showTip({ target: t, clientX: b.left, clientY: b.bottom }); } });
    var resizeT = null, lastW = el.clientWidth;
    if (win.addEventListener) win.addEventListener("resize", function () {
      win.clearTimeout(resizeT);
      resizeT = win.setTimeout(function () {
        if (el.clientWidth === lastW || !doc) return;          // a phone hiding its address bar changes the height only: nothing to redraw
        lastW = el.clientWidth;
        var keepOpen = st.open, sheetWas = sheet, stateWas = sheetState;
        render();
        if (keepOpen) { sheet = sheetWas; sheetState = stateWas; renderSheet(); }
      }, 180);
    });

    var api2 = { state: st, doc: function () { return doc; }, sheet: function () { return sheet; }, sheetState: function () { return sheetState; }, checks: function () { return checks; }, open: openMarket, render: render };
    el.innerHTML = '<p class="cd-note">Reading the desk’s document…</p>';
    return getJson("data/cot-desk.json").then(function (x) {
      if (!x || x.schema !== "cot-desk.v1" || !Array.isArray(x.markets) || !x.markets.length) throw new Error("not the desk's document");
      doc = x; checks = audit(doc);
      if (!doc.roles.some(function (r) { return r.key === st.role; })) st.role = "spec";
      if (!doc.windows.some(function (w) { return w.key === st.win; })) st.win = "3y";
      render();
      var want = opt.open || (win.location && /[?&]m=([A-Za-z0-9_]+)/.exec(win.location.search || "") || [])[1];
      if (want) {
        var hit = doc.markets.filter(function (m) { return m.id === want || m.t === want; })[0];
        if (hit) openMarket(hit.id);
      }
      return api2;
    }).catch(function (e) {
      el.innerHTML = '<p class="cd-note cd-warn">The desk’s document could not be read (' + esc(e && e.message) + '). Nothing is shown in its place. The first COT page is one click away: <a href="?view=classic">Previous view</a>.</p>';
      return api2;
    });
  }

  return {
    esc: esc, fmtInt: fmtInt, fmtNum: fmtNum, fmtPct: fmtPct, fmtK: fmtK, fmtUsd: fmtUsd, fmtDate: fmtDate, fmtRank: fmtRank, dayNo: dayNo, isoOf: isoOf,
    divColor: divColor, inkOn: inkOn, median: median, midrank: midrank, trail: trail, groupKey: groupKey, reading: reading, rankOf: rankOf, phrase: phrase,
    scopeRows: scopeRows, extremes: extremes, breadth: breadth, audit: audit, sortBy: sortBy, csvOf: csvOf, niceTicks: niceTicks, squarify: squarify, textWidth: textWidth, fitText: fitText, layout: layout,
    mapHeight: mapHeight, tileValue: tileValue, nextDue: nextDue, spark: spark, rangeStrip: rangeStrip, barsSvg: barsSvg, timePanels: timePanels, mount: mount,
    COLORS: C, GROUP_COLOR: GROUP_COLOR, SETS: SETS
  };
});
