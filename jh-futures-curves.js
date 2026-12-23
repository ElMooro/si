/* jh-futures-curves.js 1.0.0 (2026-12-23) - the futures curve desk (Bloomberg's CTM / FWCV / CCRV screens).
 *
 * Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my system don't have".
 * Reads data/futures-curves.json (justhodl-futures-curves: today's curve of 24 commodities, roll a year, the tested record) and
 * data/futures-curves/history.json (energy curves month by month since the 1980s from the EIA). Most backwardated first. */
(function (root) {
  "use strict";
  var VERSION = "1.1.0";
  var NAMES = { CL: "Crude oil", HO: "Heating oil", RB: "Gasoline", NG: "Natural gas" };
  var GROUPS = ["All", "Energy", "Metals", "Grains", "Softs", "Meats"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function pc(x, nd) { if (!num(x)) return "\u2014"; var v = Math.abs(x * 100).toFixed(nd == null ? 1 : nd); return (+v === 0 ? "" : x > 0 ? "+" : "\u2212") + v + "%"; }
  function px(x) { if (!num(x)) return "\u2014"; var a = Math.abs(x); return x.toLocaleString("en-US", { maximumFractionDigits: a >= 1000 ? 0 : a >= 100 ? 2 : a >= 10 ? 2 : 3 }); }
  function cls(x) { return !num(x) ? "" : x > 0 ? "pos" : x < 0 ? "neg" : ""; }
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + " " + (+d.slice(8, 10)) + ", " + d.slice(0, 4) : ""; }
  function shapeWord(s) { return s === "backwardation" ? "Backwardation" : s === "contango" ? "Contango" : s === "mixed" ? "Mixed" : "\u2014"; }

  /* ---------------------------------------------------------------- pure helpers (tested) */
  function filter(board, group) { return (board || []).filter(function (r) { return group === "All" || r.group === group; }); }
  function counts(board) {
    var o = { backwardation: 0, contango: 0, mixed: 0 };
    (board || []).forEach(function (r) { var s = r.today && r.today.shape; if (o[s] != null) o[s]++; });
    return o;
  }
  /* one curve as an SVG path: today's points (and a month ago's, same contracts) on a shared scale */
  function curveSvg(row, w, h, big) {
    var a = (row.today && row.today.points) || [], b = (row.month_ago && row.month_ago.points) || [];
    if (a.length < 2) return "";
    var vals = a.map(function (p) { return p[1]; }).concat(b.map(function (p) { return p[1]; }));
    var lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals);
    if (hi === lo) { hi += Math.abs(hi) * 0.01 || 1; lo -= Math.abs(lo) * 0.01 || 1; }
    var pad = (hi - lo) * 0.08; lo -= pad; hi += pad;
    var L = big ? 56 : 4, R = big ? 14 : 4, T = big ? 12 : 6, Bm = big ? 34 : 6, n = a.length;
    var xi = {}; a.forEach(function (p, i) { xi[p[0]] = i; });
    function X(i) { return L + (n === 1 ? 0 : i * (w - L - R) / (n - 1)); }
    function Y(v) { return T + (hi - v) / (hi - lo) * (h - T - Bm); }
    function line(pts) { return pts.filter(function (p) { return xi[p[0]] != null; }).map(function (p) { return X(xi[p[0]]).toFixed(1) + "," + Y(p[1]).toFixed(1); }).join(" "); }
    var col = row.today.shape === "backwardation" ? "#22c55e" : row.today.shape === "contango" ? "#ef4444" : "#F0B429";
    var s = "<svg viewBox='0 0 " + w + " " + h + "' preserveAspectRatio='none' role='img' aria-label='" + esc(row.name) + " futures curve'>";
    if (big) {
      for (var k = 0; k <= 4; k++) { var v = lo + (hi - lo) * k / 4, y = Y(v); s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + y.toFixed(1) + "' y2='" + y.toFixed(1) + "' stroke='#1c1c1c'/><text x='" + (L - 6) + "' y='" + (y + 3).toFixed(1) + "' text-anchor='end'>" + esc(px(v)) + "</text>"; }
      a.forEach(function (p, i) { if (n <= 14 || i % 2 === 0) s += "<text x='" + X(i).toFixed(1) + "' y='" + (h - 14) + "' text-anchor='middle'>" + esc(p[0]) + "</text>"; });
    }
    if (b.length > 1) s += "<polyline class='ago' fill='none' stroke='#7c7c7c' stroke-width='" + (big ? 1.5 : 1.2) + "' stroke-dasharray='4 3' points='" + line(b) + "'/>";
    s += "<polyline class='now' fill='none' stroke='" + col + "' stroke-width='" + (big ? 2.4 : 2) + "' points='" + line(a) + "'/>";
    a.forEach(function (p, i) { s += "<circle cx='" + X(i).toFixed(1) + "' cy='" + Y(p[1]).toFixed(1) + "' r='" + (big ? 3 : 1.8) + "' fill='" + col + "'><title>" + esc(p[0] + ": " + px(p[1])) + "</title></circle>"; });
    return s + "</svg>";
  }
  /* the energy history: slope c1/c2-1 by month (or its change on a year), zero line, backwardation above */
  function histSvg(rows, mode, w, h) {
    var k = mode === "yoy" ? 4 : 1;
    var pts = (rows || []).filter(function (r) { return num(r[k]); });
    if (pts.length < 12) return "";
    var vals = pts.map(function (r) { return r[k]; }).sort(function (a, b) { return a - b; });
    var lo = vals[Math.floor(vals.length * 0.01)], hi = vals[Math.ceil(vals.length * 0.99) - 1];
    lo = Math.min(lo, 0); hi = Math.max(hi, 0);
    var L = 52, R = 10, T = 10, B = 26, n = pts.length;
    function X(i) { return L + i * (w - L - R) / (n - 1); }
    function Y(v) { v = Math.max(lo, Math.min(hi, v)); return T + (hi - v) / (hi - lo) * (h - T - B); }
    var s = "<svg viewBox='0 0 " + w + " " + h + "' preserveAspectRatio='none'>";
    s += "<rect x='" + L + "' y='" + T + "' width='" + (w - L - R) + "' height='" + (Y(0) - T).toFixed(1) + "' fill='#22c55e' opacity='.06'/>";
    s += "<rect x='" + L + "' y='" + Y(0).toFixed(1) + "' width='" + (w - L - R) + "' height='" + (h - B - Y(0)).toFixed(1) + "' fill='#ef4444' opacity='.06'/>";
    for (var g = 0; g <= 4; g++) { var v = lo + (hi - lo) * g / 4, y = Y(v); s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + y.toFixed(1) + "' y2='" + y.toFixed(1) + "' stroke='#1c1c1c'/><text x='" + (L - 6) + "' y='" + (y + 3).toFixed(1) + "' text-anchor='end'>" + esc(pc(v, 1)) + "</text>"; }
    s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#555'/>";
    var last = "";
    pts.forEach(function (r, i) { var y = r[0].slice(0, 4); if (y !== last && +y % 5 === 0 && r[0].slice(5) === "01") { s += "<text x='" + X(i).toFixed(1) + "' y='" + (h - 8) + "' text-anchor='middle'>" + y + "</text><line x1='" + X(i).toFixed(1) + "' x2='" + X(i).toFixed(1) + "' y1='" + T + "' y2='" + (h - B) + "' stroke='#161616'/>"; } last = y; });
    s += "<polyline fill='none' stroke='#F0B429' stroke-width='1.4' points='" + pts.map(function (r, i) { return X(i).toFixed(1) + "," + Y(r[k]).toFixed(1); }).join(" ") + "'/>";
    return s + "</svg>";
  }

  /* weekly stocks this year against the 5-year low-high band and the 5-year average of the same week */
  function stocksSvg(st, w, h) {
    var b = (st && st.band) || [];
    if (b.length < 8) return "";
    var div = st.div || 1, vals = [];
    b.forEach(function (r) { [r[1], r[3], r[4]].forEach(function (v) { if (num(v)) vals.push(v / div); }); });
    var lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals), pad = (hi - lo) * 0.08 || 1; lo -= pad; hi += pad;
    var L = 44, R = 6, T = 8, B = 20, n = b.length;
    function X(i) { return L + i * (w - L - R) / (n - 1); }
    function Y(v) { return T + (hi - v / div) / (hi - lo) * (h - T - B); }
    var s = "<svg viewBox='0 0 " + w + " " + h + "' preserveAspectRatio='none'>";
    for (var g = 0; g <= 3; g++) { var v = lo + (hi - lo) * g / 3, y = T + (hi - v) / (hi - lo) * (h - T - B); s += "<text x='" + (L - 4) + "' y='" + (y + 3).toFixed(1) + "' text-anchor='end'>" + esc(v >= 100 ? Math.round(v) : v.toFixed(1)) + "</text>"; }
    var top = b.map(function (r, i) { return X(i).toFixed(1) + "," + Y(r[4]).toFixed(1); }), bot = b.map(function (r, i) { return X(i).toFixed(1) + "," + Y(r[3]).toFixed(1); }).reverse();
    s += "<polygon points='" + top.concat(bot).join(" ") + "' fill='#38bdf8' opacity='.13'/>";
    s += "<polyline fill='none' stroke='#7c7c7c' stroke-dasharray='4 3' stroke-width='1.2' points='" + b.map(function (r, i) { return X(i).toFixed(1) + "," + Y(r[2]).toFixed(1); }).join(" ") + "'/>";
    s += "<polyline class='now' fill='none' stroke='#F0B429' stroke-width='2' points='" + b.map(function (r, i) { return X(i).toFixed(1) + "," + Y(r[1]).toFixed(1); }).join(" ") + "'/>";
    [0, Math.floor(n / 2), n - 1].forEach(function (i) { s += "<text x='" + X(i).toFixed(1) + "' y='" + (h - 5) + "' text-anchor='" + (i === 0 ? "start" : i === n - 1 ? "end" : "middle") + "'>" + esc(b[i][0].slice(5)) + "</text>"; });
    return s + "</svg>";
  }

  /* ---------------------------------------------------------------- page */
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var D = null, H = null, group = "All", sel = null, hm = "CL", hmode = "level";
    function getJSON(u) { return win.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }

    function tiles() {
      var c = counts(D.board), cl = D.board.filter(function (r) { return r.root === "CL"; })[0];
      var top = D.board[0], bot = D.board[D.board.length - 1], rec = ((D.record || {}).markets || {}).CL;
      var t = [
        ["In backwardation", c.backwardation + " of " + D.board.length, "holders earn the roll", "pos"],
        ["In contango", c.contango + " of " + D.board.length, (c.mixed ? c.mixed + " mixed" : "holders pay the roll"), "neg"],
        ["Most backwardated", top ? top.name : "\u2014", top ? pc(top.today.carry_1y) + " a year against the contract a year out" : "", "pos"],
        ["Crude oil rule today", cl ? (cl.signal === "hold" ? "Hold" : "Out") : "\u2014", cl ? (shapeWord(cl.today.shape) + " \u00b7 " + (rec ? rec.label : "record loading")) : "", cl && cl.signal === "hold" ? "pos" : "warn"]
      ];
      $("fc-tiles").innerHTML = t.map(function (x) { return "<div class='fc-tile'><span class='lbl'>" + esc(x[0]) + "</span><span class='big " + x[3] + "'>" + esc(x[1]) + "</span><span class='say'>" + esc(x[2]) + "</span></div>"; }).join("");
      $("fc-say").innerHTML = bot ? ("Deepest contango: <b>" + esc(bot.name) + "</b> (" + esc(pc(bot.today.carry_1y)) + " a year). The one-year carry compares the same month a year apart, so the seasons in gas, heating oil, gasoline and hogs mostly drop out of it.") : "";
    }
    function chips() {
      $("fc-chips").innerHTML = GROUPS.map(function (g) { return "<button type='button' data-g='" + g + "' class='" + (g === group ? "on" : "") + "'>" + g + "</button>"; }).join("");
    }
    function recCell(r) {
      if (!r.tested) return "<span class='fc-v'>no record of its own yet</span>";
      var rec = ((D.record || {}).markets || {})[r.root];
      return rec ? "<span class='fc-v " + esc(rec.verdict) + "'>" + esc(rec.label) + "</span>" : "<span class='fc-v'>record loading</span>";
    }
    function board() {
      var rows = filter(D.board, group), mx = Math.max.apply(null, rows.map(function (r) { return Math.abs(r.today.carry_1y || 0); }).concat([0.01]));
      var h = "<thead><tr><th>Commodity</th><th>Nearest contract</th><th class='num'>Price</th><th class='num'>One-year carry</th><th class='num'>A month ago</th><th class='num'>Roll to the next contract</th><th>Shape</th><th>Rule</th></tr></thead><tbody>";
      rows.forEach(function (r) {
        var t = r.today, a = r.month_ago || {}, w = Math.min(60, Math.abs(t.carry_1y || 0) / mx * 60);
        h += "<tr data-r='" + esc(r.root) + "' class='" + (sel === r.root ? "sel" : "") + "'><td class='nm'><b>" + esc(r.name) + "</b><small>" + esc(r.group + " \u00b7 " + r.unit + (r.seasonal ? " \u00b7 seasonal (" + r.seasonal + ")" : "")) + "</small></td>" +
          "<td data-l='Nearest'>" + esc(t.front_label) + " / " + esc(t.second_label) + "</td><td class='num' data-l='Price'>" + esc(px(t.f1)) + "</td>" +
          "<td class='num " + cls(t.carry_1y) + "' data-l='One-year carry'>" + esc(pc(t.carry_1y)) + (t.far_label ? " <small class='fc-v'>to " + esc(t.far_label) + "</small>" : "") + "<span class='fc-bar' style='width:" + w.toFixed(0) + "px;background:" + (t.carry_1y >= 0 ? "#22c55e" : "#ef4444") + "'></span></td>" +
          "<td class='num " + cls(a.carry_1y) + "' data-l='A month ago'>" + esc(pc(a.carry_1y)) + "</td><td class='num " + cls(t.roll_yield) + "' data-l='Roll to next'>" + esc(pc(t.roll_yield)) + "</td>" +
          "<td data-l='Shape'><span class='fc-shape " + esc(t.shape) + "'>" + esc(shapeWord(t.shape)) + "</span></td><td data-l='Rule'>" + (r.tested ? "<b class='" + (r.signal === "hold" ? "pos" : "warn") + "'>" + (r.signal === "hold" ? "Hold" : "Out") + "</b> \u00b7 " : "") + recCell(r) + "</td></tr>";
      });
      $("fc-board").innerHTML = h + "</tbody>";
    }
    function curves() {
      var rows = filter(D.board, group);
      if (!sel || !rows.some(function (r) { return r.root === sel; })) sel = rows[0] && rows[0].root;
      var r = D.board.filter(function (x) { return x.root === sel; })[0];
      $("fc-big").innerHTML = r ? ("<div class='fc-curve-h'><b>" + esc(r.name) + "</b> <span class='fc-v'>" + esc(r.unit) + " \u00b7 " + r.contracts + " contracts \u00b7 closes of " + esc(day(r.as_of)) + "</span> <span class='fc-shape " + esc(r.today.shape) + "'>" + esc(shapeWord(r.today.shape)) + "</span></div>" + curveSvg(r, 900, 280, true) +
        "<p class='fc-key'><i></i>today<i class='ago'></i>a month ago (" + esc(day(r.month_ago_day)) + "), same contracts \u00b7 one-year carry " + esc(pc(r.today.carry_1y)) + " (a month ago " + esc(pc((r.month_ago || {}).carry_1y)) + ") \u00b7 roll to the next contract " + esc(pc(r.today.roll_yield)) + "</p>") : "";
      $("fc-curves").innerHTML = rows.map(function (x) {
        return "<div class='fc-curve" + (x.root === sel ? " sel" : "") + "' data-r='" + esc(x.root) + "'><div class='t'><b>" + esc(x.name) + "</b><span class='" + cls(x.today.carry_1y) + "'>" + esc(pc(x.today.carry_1y)) + "</span></div>" + curveSvg(x, 230, 90, false) + "</div>";
      }).join("");
    }
    function hist() {
      var e = (H && H.energy) || {};
      $("fc-hchips").innerHTML = ["CL", "HO", "RB", "NG"].map(function (k) { return "<button type='button' data-h='" + k + "' class='" + (k === hm ? "on" : "") + "'>" + NAMES[k] + "</button>"; }).join("") +
        "<span style='width:14px'></span>" + [["level", "Contract 1 over 2"], ["yoy", "Change on a year"]].map(function (m) { return "<button type='button' data-m='" + m[0] + "' class='" + (m[0] === hmode ? "on" : "") + "'>" + m[1] + "</button>"; }).join("");
      var rows = e[hm] || [];
      $("fc-hist").innerHTML = histSvg(rows, hmode, 1000, 300) || "<p class='fc-line'>The history is not published yet.</p>";
      if (rows.length) {
        var vals = rows.filter(function (r) { return num(r[1]); }), back = vals.filter(function (r) { return r[1] > 0; }).length;
        $("fc-hsay").innerHTML = "<b>" + esc(NAMES[hm]) + "</b>: " + vals.length + " months from " + esc(vals[0][0]) + " to " + esc(vals[vals.length - 1][0]) + "; backwardated in " + Math.round(back / vals.length * 100) + "% of them. Above the line the nearest contract cost more than the next. EIA stopped publishing these prices after April 2024; the engine keeps its own daily curves from now on.";
      }
    }
    function stocks() {
      var st = (H && H.stocks) || {}, R = (D && D.record) || {};
      $("fc-stocks").innerHTML = ["CL", "RB", "HO", "NG"].filter(function (k) { return st[k]; }).map(function (k) {
        var x = st[k], rec = (R.stocks || {})[k], div = x.div || 1;
        return "<div class='fc-curve' data-s='" + k + "'><div class='t'><b>" + esc(x.name) + "</b><span class='" + (x.surplus < 0 ? "pos" : "neg") + "'>" + esc(pc(x.surplus)) + " vs 5-year average</span></div>" + stocksSvg(x, 300, 150) +
          "<div class='fc-v'>" + esc((x.value / div).toLocaleString("en-US", { maximumFractionDigits: 1 }) + " " + x.unit + ", week to " + day(x.week) + "; 5-year average " + (x.avg5 / div).toLocaleString("en-US", { maximumFractionDigits: 1 })) + (rec ? " \u00b7 rule: <span class='fc-v " + esc(rec.verdict) + "'>" + esc(rec.label) + "</span>" : "") + "</div></div>";
      }).join("") || "<p class='fc-line'>The stock figures are not published yet.</p>";
    }
    function record() {
      var R = D.record || {}, M = R.markets || {}, h = "<thead><tr><th>Rule</th><th class='num'>2011 on, after costs</th><th class='num'>Always held</th><th class='num'>t</th><th class='num'>Worst fall</th><th class='num'>Up next month when the signal said hold</th><th class='num'>when it said out</th><th>Verdict</th></tr></thead><tbody>";
      function row(k, nm, rec) {
        if (!rec || !rec.late) return "";
        var L = rec.late, hl = (rec.hits || {}).late || {}, b = hl.backwardation || hl.below, c = hl.contango || hl.above;
        return "<tr data-k='" + esc(k) + "'><td class='nm'><b>" + esc(nm) + "</b><small>" + esc(rec.note || "") + (rec.from ? " \u00b7 " + esc(rec.from) + " to " + esc(rec.to) : "") + "</small></td>" +
          "<td class='num " + cls(L.net_ann - L.base_ann) + "' data-l='Rule'>" + esc(pc(L.net_ann)) + " a year</td><td class='num' data-l='Always held'>" + esc(pc(L.base_ann)) + "</td><td class='num' data-l='t'>" + esc(L.t == null ? "\u2014" : L.t) + "</td>" +
          "<td class='num' data-l='Worst fall'>" + esc(pc(L.net_worst)) + " vs " + esc(pc(L.base_worst)) + "</td><td class='num' data-l='After backwardation'>" + (b ? Math.round(b.up * 100) + "% (" + b.n + ")" : "\u2014") + "</td><td class='num' data-l='After contango'>" + (c ? Math.round(c.up * 100) + "% (" + c.n + ")" : "\u2014") + "</td>" +
          "<td data-l='Verdict'><span class='fc-v " + esc(rec.verdict) + "'>" + esc(rec.label) + "</span>" + (rec.cuts_risk ? " <span class='fc-v pass'>cuts risk</span>" : "") + "</td></tr>";
      }
      ["CL", "HO", "RB", "NG"].forEach(function (k) { h += row(k, NAMES[k], M[k]); });
      h += row("equal", "All four, each timed", R.equal) + row("pick", "Most backwardated of the four", R.pick);
      ["CL", "RB", "HO", "NG"].forEach(function (k) { h += row("stk-" + k, NAMES[k] + ": stocks below their 5-year average", (R.stocks || {})[k]); });
      h += row("stk-eq", "Stocks below average, all markets", R.stocks_equal) + row("stkb-eq", "Stocks below average and the curve backwardated, all markets", R.stocks_back_equal);
      $("fc-rec").innerHTML = h + "</tbody>";
      var words = [];
      ["CL", "HO", "RB", "NG"].forEach(function (k) { if (M[k]) words.push("<b>" + NAMES[k] + "</b>: " + esc(M[k].words)); });
      $("fc-rsay").innerHTML = words.join("<br>") + (D.eia && D.eia.ends ? "<br>The record ends " + esc(D.eia.ends) + " because EIA stopped publishing futures prices." : "");
    }
    function how() {
      $("fc-how").innerHTML = [
        "<b>One-year carry</b>: the nearest contract against the one about a year out, as a yearly rate; the list is sorted by it because the same month a year apart leaves the seasons out. Positive means backwardation: a holder of the futures (or of a fund that holds them, such as USO or DBC) earns that gap as the contract rolls. Negative means contango: the holder pays it, which is why oil and gas funds can lose money while the price stands still.",
        "<b>Roll to the next contract</b>: the nearest contract against the next one, as a yearly rate. It moves with the seasons in gas, heating oil, gasoline, hogs and cattle, so a large figure there is often the calendar, not a shortage.",
        "<b>A month ago</b>: the same contracts' prices a month ago, so a curve that flips from contango to backwardation shows up here first.",
        "<b>The rule</b> was set from the reasoning above, with no number fitted: hold while contract 1 is above contract 2, else cash. It is judged only on 2011 on, after trading costs, on prices as they were at the time. Metals, grains, softs and meats have no free contract history before today, so their rows say no record of its own.",
        "Sources: exchange closes of each listed contract (Yahoo Finance); EIA daily prices of contracts 1-4 for the test."
      ].map(function (x) { return "<li>" + x + "</li>"; }).join("");
    }
    function draw() { tiles(); chips(); board(); curves(); record(); how(); }

    doc.addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-g],[data-r],[data-h],[data-m]") : null;
      if (!t || !D) return;
      if (t.hasAttribute("data-g")) { group = t.getAttribute("data-g"); sel = null; chips(); board(); curves(); }
      else if (t.hasAttribute("data-r")) { sel = t.getAttribute("data-r"); board(); curves(); var b = $("s-curve"); if (b && t.tagName === "TR" && b.scrollIntoView) b.scrollIntoView({ behavior: "smooth", block: "start" }); }
      else if (t.hasAttribute("data-h")) { hm = t.getAttribute("data-h"); hist(); }
      else if (t.hasAttribute("data-m")) { hmode = t.getAttribute("data-m"); hist(); }
    });
    getJSON("/data/futures-curves.json").then(function (d) {
      D = d;
      if (!d || !d.board || !d.board.length) { $("fc-status").textContent = "The futures curves are not published yet."; return; }
      $("fc-status").innerHTML = "<b>" + d.board.length + " commodities</b> \u00b7 " + (d.counts || {}).contracts + " contracts \u00b7 closes of " + esc(day(d.as_of)) + " \u00b7 updated daily after U.S. futures settle";
      doc.body.setAttribute("data-fc-ready", "1");
      draw();
    }).catch(function (e) { $("fc-status").textContent = "Could not read the futures curves (" + e.message + ")."; });
    getJSON("/data/futures-curves/history.json").then(function (h) { H = h; hist(); stocks(); }).catch(function () { $("fc-hist").innerHTML = "<p class='fc-line'>The history could not be read.</p>"; });
  }

  var api = { VERSION: VERSION, mount: mount, filter: filter, counts: counts, curveSvg: curveSvg, histSvg: histSvg, stocksSvg: stocksSvg };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHFuturesCurves = api;
})(typeof window !== "undefined" ? window : globalThis);
