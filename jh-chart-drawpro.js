/* jh-reskin-skip */
/*
 * jh-chart-drawpro.js 2.1.0 (2026-12-22)
 *
 * Main chart drawing tools. Khalid, Dec 22 2026 01:51 UTC: his charting site's drawing tools "are much better. Make my drawing
 * tools on the chart just like them". 2.0 rebuilds the feel, the look and the editing in our own code (nothing is copied):
 *  - press, drag, release places a tool in one move (click, click works too); a long or short position lands ready made on one click;
 *  - points keep the exact time and price under the pointer; the magnet is off until it is turned on (weak, strong, or Ctrl held);
 *  - any drawing can be grabbed by its body and moved in one move, selected or not; handles show only on the selected one;
 *  - one clean default look for every tool (orange, 2 px, labels in the drawing's colour); under the pointer a drawing brightens,
 *    selected it glows and shows hollow round handles; rectangles have eight;
 *  - a bar over the selected drawing: move grip, templates, colour (grid, any colour, opacity), fill, thickness, line style,
 *    levels / size / text buttons for the tools that have them, settings, alert, lock, delete, more (clone, copy, order,
 *    visibility, hide, undo, redo); on a phone it docks along the bottom of the chart;
 *  - a settings window with Style, Text, Coordinates and Visibility, applied live, Cancel puts everything back;
 *  - text is typed in place on the chart; a phone gets a sheet with every tool and a Done button;
 *  - new tools: modified Schiff and inside pitchforks, Fib circles, cypher, triangle and three drives patterns, Elliott correction,
 *    time cycles, sine line, bars pattern, arrow marks.
 * Drawings saved before 2.0 (no "v" on them) keep the colours and levels they were saved with.
 * 1.x (Dec 17) added the Bloomberg / MetaStock studies: Speed resistance lines, Percent lines, Quadrant lines, Tirone levels,
 * Raff regression channel; they stay. Volume profile, anchored VWAP, regression trend, arcs and areas are painted by the engine.
 */
(function (root) {
  "use strict";
  var VERSION = "2.1.0";
  var OLD_DEF = "#2962ff", DEF_COL = "#f7931a", ACC = "#f7931a";
  var UPC = "#2bdc5e", DNC = "#ff4d5e";
  var MONO = "'IBM Plex Mono',ui-monospace,Menlo,Consolas,monospace", SANS = "'IBM Plex Sans',Inter,system-ui,sans-serif";
  var FACES = { sans: SANS, serif: "Georgia,'Times New Roman',serif", mono: MONO };
  // 2.1.0 (2026-12-22, Khalid: "i like old Fib extension retracement better. The ones you had before the update but keep every new
  // drawing tool just revert the Fibs back"): the fib tools that were here before 2.0 look, place and select as they did in 1.1.0.
  // Such a drawing carries no "v". On the second chart its own earlier fibs do the painting (core.fib, jh-chart-pro-draw.js).
  var CLASSIC = { fib: 1, fibext: 1, fibch: 1, fibfan: 1, fibtz: 1, fibarc: 1, fibwedge: 1 };
  // the shades the live site showed them in
  var FIB_COL = { "0": "#ffffff", "0.236": "#f23645", "0.382": "#f28c28", "0.5": "#f6c25a", "0.618": "#4cc5ab", "0.786": "#33b5cf",
    "1": "#ffffff", "1.272": "#b9a6f0", "1.414": "#b9a6f0", "1.618": "#f23645", "2": "#f28c28", "2.618": "#6a4fd1", "3.618": "#33b5cf", "4.236": "#f6c25a" };
  var FIB_RET = [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1, 1.618, 2.618];
  var FIB_EXT = [0, 0.382, 0.618, 1, 1.272, 1.618, 2, 2.618];
  var FIB_ON = { fib: [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1], fibch: [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1], fibext: [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1, 1.618, 2.618] };
  var FIB_ALL = [-0.618, -0.382, -0.236, 0, 0.236, 0.382, 0.5, 0.618, 0.65, 0.707, 0.786, 0.886, 1, 1.272, 1.414, 1.618, 2, 2.272, 2.414, 2.618, 3.618, 4.236];
  var FIB_TZ = [0, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89];

  // every tool this module places and edits, with the number of points each takes (99 = as many as you like)
  var OWN = {
    trend: 2, ray: 2, extended: 2, infoline: 2, angle: 2, arrow: 2, hline: 1, hray: 1, vline: 1, crossline: 1,
    channel: 3, disjoint: 3, flattop: 3, regtrend: 2, raff: 2, pitchfork: 3, schiff: 3, mschiff: 3, ipitch: 3,
    fib: 2, fibext: 3, fibch: 3, fibtz: 2, fibfan: 2, fibcirc: 2, fibarc: 2, fibwedge: 2, gannfan: 2, gannbox: 2,
    speedfan: 2, pctlines: 2, quadrant: 2, tirone: 2,
    measure: 2, prange: 2, drange: 2, dprange: 2, longpos: 1, shortpos: 1, barspat: 3, avwap: 1, frvp: 2,
    rect: 2, rrect: 3, ellipse: 2, circle: 2, triangle: 3, arc: 2, curve: 2, path: 99, polyline: 99, brush: 99, highlight: 99,
    rtop: 3, rbot: 3, resz: 2, supz: 2,
    arrowmark: 2, aup: 1, adown: 1, aleft: 1, aright: 1, buy: 1, sell: 1,
    text: 1, note: 1, callout: 2, pricelbl: 1, flag: 1, sticker: 1,
    xabcd: 5, cypher: 5, gartley: 5, abcd: 4, hs: 7, tripat: 4, drives3: 7, elliott: 6, ellcor: 4, cyclic: 2, timecyc: 2, sine: 2
  };
  var ENGINE_PAINTS = { regtrend: 1, frvp: 1 };
  // 2.1.0 (2026-12-22, Khalid: "The support area and resistence area tools draw on the chart but dont stay on the chart. They kinda like
  // vanish"): the engine only finds a point that sits exactly on a bar of the interval on screen, and 2.0 keeps points between bars, so
  // an area, a rounding top or an anchored VWAP was saved but not shown. Everything that hangs on such a point is painted here now.
  var AREA = { resz: "#ff1744", rtop: "#ff1744", supz: "#39ff14", rbot: "#39ff14" };
  // a shape of its own before 2.0: an older drawing of these keeps that shape
  var OLD_SHAPE = { arc: 1, curve: 1, disjoint: 1, flattop: 1, fibwedge: 1 };
  var FREE = { brush: 1, highlight: 1 }, MANY = { path: 1, polyline: 1 };
  var LINEISH = { trend: 1, ray: 1, extended: 1, infoline: 1, angle: 1, arrow: 1 };
  var LEVELISH = { hline: 1, hray: 1, crossline: 1, vline: 1 };
  var TEXTISH = { text: 1, note: 1, callout: 1 };
  var RANGEISH = { quadrant: 1, tirone: 1, raff: 1 };
  var FIBISH = { fib: 1, fibext: 1, fibch: 1 };
  var POSISH = { longpos: 1, shortpos: 1 };
  var FILLABLE = { channel: 1, disjoint: 1, flattop: 1, raff: 1, pitchfork: 1, schiff: 1, mschiff: 1, ipitch: 1, fib: 1, fibext: 1, fibch: 1, fibcirc: 1, gannbox: 1,
    prange: 1, drange: 1, dprange: 1, measure: 1, rect: 1, rrect: 1, ellipse: 1, circle: 1, triangle: 1, arc: 1, path: 1, xabcd: 1, cypher: 1, gartley: 1, abcd: 1, hs: 1, tripat: 1, drives3: 1 };
  var LABELS = { xabcd: ["X", "A", "B", "C", "D"], cypher: ["X", "A", "B", "C", "D"], gartley: ["X", "A", "B", "C", "D"], abcd: ["A", "B", "C", "D"],
    hs: ["", "Left shoulder", "", "Head", "", "Right shoulder", ""], tripat: ["A", "B", "C", "D"], drives3: ["", "1", "", "2", "", "3", ""],
    elliott: ["0", "1", "2", "3", "4", "5"], ellcor: ["0", "A", "B", "C"] };
  var EMOJI = ["🙂", "😀", "😎", "🤔", "😱", "😡", "🚀", "🔥", "💎", "🎯", "✅", "❌", "⚠️", "❓", "❗", "⭐", "👍", "👎", "👀", "💰", "📈", "📉", "🐂", "🐻", "🐳", "🟢", "🔴", "🟡", "⚡", "🧨", "🏦", "🛑", "⏰", "📌", "💡", "🎉", "☺", "❤️", "🌙", "☀️"];

  function svgi(b) { return '<svg viewBox="0 0 18 18" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round">' + b + "</svg>"; }
  // tools the engine's own list lacks: [group, id, mark, name, icon key, icon body]; the first five came on Dec 17
  var NEW_TOOLS = [
    ["fib", "speedfan", "⟋", "Speed resistance lines", "spdl", '<path d="M2 16L16 3M2 16L16 8M2 16L16 12"/><circle cx="2" cy="16" r="1.3"/>'],
    ["fib", "pctlines", "%", "Percent lines", "pctl", '<path d="M2 3h14M2 6.5h14M2 9h14M2 11.5h14M2 15h14" /><path d="M12 4.5l3 3" stroke-width="1"/>'],
    ["fib", "quadrant", "Q", "Quadrant lines", "quad", '<rect x="2" y="2" width="14" height="14"/><path d="M2 5.5h14M2 9h14M2 12.5h14" stroke-dasharray="2 2"/>'],
    ["fib", "tirone", "T", "Tirone levels", "tir", '<path d="M2 4h14M2 9h14M2 14h14"/><path d="M2 6.5h14" stroke-dasharray="1.5 2"/>'],
    ["tr", "raff", "≡", "Raff regression channel", "raff", '<path d="M2 12L16 4"/><path d="M2 15L16 7M2 9L16 1" stroke-dasharray="2 2"/>'],
    ["tr", "mschiff", "⋔", "Modified Schiff pitchfork", "mschiff", '<path d="M3 13l4-2M7 11l9-7M7 11l9 0M7 11l9 5"/><circle cx="3" cy="13" r="1.2"/>'],
    ["tr", "ipitch", "⋔", "Inside pitchfork", "ipitch", '<path d="M2 9l5 0M7 4v10M7 4l9-2M7 9l9-2M7 14l9-2"/>'],
    ["fib", "fibcirc", "◎", "Fib circles", "fibcirc", '<circle cx="9" cy="9" r="2.2"/><circle cx="9" cy="9" r="4.6"/><circle cx="9" cy="9" r="7"/>'],
    ["pt", "cypher", "C", "Cypher pattern", "cypher", '<path d="M2 14l3-9 4 5 4-8 3 9"/><circle cx="2" cy="14" r="1"/><circle cx="16" cy="11" r="1"/>'],
    ["pt", "tripat", "△", "Triangle pattern", "tripat", '<path d="M2 3l14 5M2 15l14-5"/><path d="M4 14l3-9 4 7 2-4"/>'],
    ["pt", "drives3", "3", "Three drives pattern", "drives3", '<path d="M1 15l3-4 2 2 3-5 2 2 3-6 3 4"/>'],
    ["pt", "ellcor", "e", "Elliott correction wave", "ellcor", '<path d="M2 4l4 8 4-5 5 9"/><circle cx="2" cy="4" r="1"/><circle cx="15" cy="16" r="1"/>'],
    ["pt", "timecyc", "∩", "Time cycles", "timecyc", '<path d="M1 14a4 4 0 018 0M9 14a4 4 0 018 0M1 14h16"/>'],
    ["pt", "sine", "∿", "Sine line", "sine", '<path d="M1 9c2-8 4-8 6 0s4 8 6 0 3-6 4-4"/>'],
    ["pos", "barspat", "‖", "Bars pattern", "barspat", '<path d="M4 4v9M4 6h-1.6M4 11h1.6M9 2v9M9 4H7.4M9 9h1.6M14 6v9M14 8h-1.6M14 13h1.6"/>'],
    ["arr", "aup", "↑", "Arrow mark up", "aup", '<path d="M9 2l5.5 6.5H11V16H7V8.5H3.5z"/>'],
    ["arr", "adown", "↓", "Arrow mark down", "adown", '<path d="M9 16l5.5-6.5H11V2H7v7.5H3.5z"/>'],
    ["arr", "aleft", "←", "Arrow mark left", "aleft", '<path d="M2 9l6.5-5.5V7H16v4H8.5v3.5z"/>'],
    ["arr", "aright", "→", "Arrow mark right", "aright", '<path d="M16 9L9.5 3.5V7H2v4h7.5v3.5z"/>']
  ];
  // the rail's groups, in the order they show: [id, name, mark, [[heading, [tool ids]], ...]]
  var RAIL = [
    ["cur", "Cursors", "+", [["Cursors", ["cursor", "cross", "dot", "eraser"]]]],
    ["tr", "Lines", "/", [["Lines", ["trend", "ray", "infoline", "extended", "angle", "hline", "hray", "vline", "crossline"]],
      ["Channels", ["channel", "regtrend", "flattop", "disjoint", "raff"]], ["Pitchforks", ["pitchfork", "schiff", "mschiff", "ipitch"]]]],
    ["fib", "Fib and Gann", "Fib", [["Fibonacci", ["fib", "fibext", "fibch", "fibtz", "fibfan", "fibcirc", "fibarc", "fibwedge"]],
      ["Gann", ["gannbox", "gannfan"]], ["Levels", ["speedfan", "pctlines", "quadrant", "tirone"]]]],
    ["pt", "Patterns", "X", [["Chart patterns", ["xabcd", "cypher", "hs", "abcd", "tripat", "drives3", "gartley"]],
      ["Elliott waves", ["elliott", "ellcor"]], ["Cycles", ["cyclic", "timecyc", "sine"]]]],
    ["pos", "Forecasting and positions", "L", [["Positions", ["longpos", "shortpos"]], ["Projection", ["barspat"]], ["Volume", ["avwap", "frvp"]]]],
    ["geo", "Shapes and brushes", "▢", [["Brushes", ["brush", "highlight"]],
      ["Shapes", ["rect", "rrect", "path", "polyline", "circle", "ellipse", "triangle", "arc", "curve"]], ["Areas", ["resz", "supz", "rtop", "rbot"]]]],
    ["arr", "Arrows", "→", [["Arrows", ["arrow", "arrowmark", "aup", "adown", "aleft", "aright"]], ["Marks", ["buy", "sell"]]]],
    ["ann", "Text and notes", "T", [["Text and notes", ["text", "note", "callout", "pricelbl", "flag"]]]],
    ["ic", "Icons", "☺", [["Icons", ["sticker"]]]],
    ["ms", "Measure", "Δ", [["Measurers", ["prange", "drange", "dprange", "measure"]]]],
    ["zm", "Zoom", "▣", [["Zoom", ["zoom"]]]]
  ];
  var KEYS = { trend: "Alt+T", hline: "Alt+H", hray: "Alt+J", vline: "Alt+V", crossline: "Alt+C", fib: "Alt+F", rect: "Alt+R", eraser: "Alt+E" };
  // colour grid: greys, ten strong colours, then lighter and darker steps of the same ten
  var HUES = [[0, 84], [28, 100], [48, 98], [96, 62], [142, 70], [174, 78], [190, 90], [217, 91], [262, 83], [322, 82]];
  function hsl(h, s, l) {
    s /= 100; l /= 100;
    var k = function (n) { return (n + h / 30) % 12; }, a = s * Math.min(l, 1 - l), f = function (n) { return l - a * Math.max(-1, Math.min(k(n) - 3, Math.min(9 - k(n), 1))); };
    return "#" + [f(0), f(8), f(4)].map(function (v) { var x = Math.round(v * 255).toString(16); return x.length < 2 ? "0" + x : x; }).join("");
  }
  var PALETTE = (function () {
    var out = [], i;
    for (i = 0; i < 10; i++) out.push(hsl(220, i === 0 || i === 9 ? 0 : 8, [100, 89, 78, 67, 56, 45, 34, 24, 14, 0][i]));
    [54, 84, 74, 64, 42, 30].forEach(function (l) { HUES.forEach(function (h) { out.push(h[0] === 28 && l === 54 ? DEF_COL : hsl(h[0], h[1], l)); }); });
    return out;
  })();

  /* ---------------- pure math (exported for tests) ---------------- */
  function pctLevels(p0, p1) {
    return [0, 0.25, 1 / 3, 0.5, 2 / 3, 0.75, 1].map(function (r) { return { r: r, price: p0 + (p1 - p0) * r }; });
  }
  function rangeBars(bars, t0, t1) {
    var a = Math.min(t0, t1), b = Math.max(t0, t1), out = [], i;
    for (i = 0; i < (bars || []).length; i++) if (bars[i].time >= a && bars[i].time <= b) out.push(bars[i]);
    return out;
  }
  function rangeStats(bars, t0, t1) {
    var r = rangeBars(bars, t0, t1);
    if (!r.length) return null;
    var hi = -Infinity, lo = Infinity, vol = 0, i;
    for (i = 0; i < r.length; i++) {
      if (r[i].high > hi) hi = r[i].high;
      if (r[i].low < lo) lo = r[i].low;
      vol += +r[i].volume || 0;
    }
    return { high: hi, low: lo, open: r[0].open, close: r[r.length - 1].close, n: r.length, volume: vol, first: r[0].time, last: r[r.length - 1].time };
  }
  function quadrantLevels(hi, lo) {
    var d = hi - lo;
    return [{ n: "High", price: hi }, { n: "75%", price: lo + d * 0.75 }, { n: "50%", price: lo + d * 0.5 }, { n: "25%", price: lo + d * 0.25 }, { n: "Low", price: lo }];
  }
  // Tirone levels (John Tirone): midpoint method plus the adjusted-mean method
  function tironeLevels(hi, lo, close) {
    var d = hi - lo, am = (hi + lo + close) / 3;
    return {
      top: hi - d / 3, center: lo + d / 2, bottom: lo + d / 3,
      mean: am, extremeHigh: am + d, regularHigh: 2 * am - lo, regularLow: 2 * am - hi, extremeLow: am - d
    };
  }
  // Raff regression channel: least-squares line through the closes; parallels at the largest distance of a high above it or a
  // low below it (one width both sides, as Gilbert Raff drew it)
  function raffChannel(bars) {
    var n = (bars || []).length, i, sx = 0, sy = 0, sxx = 0, sxy = 0;
    if (n < 2) return null;
    for (i = 0; i < n; i++) { sx += i; sy += bars[i].close; sxx += i * i; sxy += i * bars[i].close; }
    var den = n * sxx - sx * sx, b = den ? (n * sxy - sx * sy) / den : 0, a = (sy - b * sx) / n, dev = 0, f;
    for (i = 0; i < n; i++) {
      f = a + b * i;
      dev = Math.max(dev, bars[i].high - f, f - bars[i].low);
    }
    return { a: a, b: b, dev: dev, n: n, start: a, end: a + b * (n - 1) };
  }
  // speed resistance lines: from the start, through 1/3 and 2/3 of the move at the end's date, and the move itself
  function speedPrices(p0, p1) { return [{ n: "1/3", price: p0 + (p1 - p0) / 3 }, { n: "2/3", price: p0 + (p1 - p0) * 2 / 3 }, { n: "1", price: p1 }]; }
  function fibPrices(kind, pts, levels, reverse, log) {
    var A = pts[0], B = pts[1], Cp = pts[2], from, to;
    if (kind === "fibext") { from = Cp ? Cp.price : A.price; to = from + (B.price - A.price); }
    else if (reverse) { from = A.price; to = B.price; }
    else { from = B.price; to = A.price; }
    var useLog = log && from > 0 && to > 0;
    return (levels || (kind === "fibext" ? FIB_EXT : FIB_RET)).map(function (r) {
      return { r: r, price: useLog ? Math.exp(Math.log(from) + (Math.log(to) - Math.log(from)) * r) : from + (to - from) * r };
    });
  }
  function change(p0, p1) { var d = p1 - p0; return { d: d, pct: p0 ? d / Math.abs(p0) * 100 : 0 }; }
  function riskReward(entry, target, stop) {
    var rw = Math.abs(target - entry), rk = Math.abs(entry - stop);
    return rk ? rw / rk : 0;
  }
  // units to buy so that a stop costs the chosen share of the account
  function posSize(acct, riskPct, entry, stop) {
    var rk = Math.abs(entry - stop), cash = acct * riskPct / 100;
    return rk > 0 && isFinite(cash) ? { qty: cash / rk, risk: cash } : { qty: 0, risk: 0 };
  }
  function medianStep(bars) {
    var n = (bars || []).length, d = [], i;
    for (i = Math.max(1, n - 40); i < n; i++) { var s = bars[i].time - bars[i - 1].time; if (s > 0) d.push(s); }
    if (!d.length) return 86400;
    d.sort(function (a, b) { return a - b; });
    return d[Math.floor(d.length / 2)];
  }
  // which visibility row a bar step belongs to, and how many of that unit one bar is
  function unitOf(stepSec) {
    if (stepSec < 60) return { u: "sec", n: Math.max(1, Math.round(stepSec)) };
    if (stepSec < 3600) return { u: "min", n: Math.round(stepSec / 60) };
    if (stepSec < 86400) return { u: "hour", n: Math.round(stepSec / 3600) };
    if (stepSec < 6 * 86400) return { u: "day", n: Math.round(stepSec / 86400) };
    if (stepSec < 27 * 86400) return { u: "week", n: Math.round(stepSec / 604800) || 1 };
    return { u: "mon", n: Math.round(stepSec / 2629800) || 1 };
  }
  var UNITS = [["sec", "Seconds", 59], ["min", "Minutes", 59], ["hour", "Hours", 24], ["day", "Days", 366], ["week", "Weeks", 52], ["mon", "Months", 12]];
  function visibleAt(d, stepSec) {
    var v = d && d.vis; if (!v) return true;
    var q = unitOf(stepSec), r = v[q.u]; if (!r) return true;
    return !!r[0] && q.n >= r[1] && q.n <= r[2];
  }
  function lowerIdx(bars, t) {
    var lo = 0, hi = bars.length - 1;
    while (lo < hi) { var m = (lo + hi + 1) >> 1; if (bars[m].time <= t) lo = m; else hi = m - 1; }
    return lo;
  }
  function segDist(px, py, x1, y1, x2, y2) {
    var dx = x2 - x1, dy = y2 - y1, L = dx * dx + dy * dy, t = L ? ((px - x1) * dx + (py - y1) * dy) / L : 0;
    t = Math.max(0, Math.min(1, t));
    var qx = x1 + t * dx, qy = y1 + t * dy;
    return Math.hypot(px - qx, py - qy);
  }
  function lineAt(A, B, x) { if (B.x === A.x) return null; return A.y + (B.y - A.y) * (x - A.x) / (B.x - A.x); }
  function fmtNum(v) {
    if (v == null || !isFinite(v)) return "";
    var a = Math.abs(v);
    if (a >= 1e12) return (v / 1e12).toFixed(2) + "T";
    if (a >= 1e9) return (v / 1e9).toFixed(2) + "B";
    if (a >= 1e6) return (v / 1e6).toFixed(2) + "M";
    if (a >= 1e3) return (v / 1e3).toFixed(1) + "K";
    return String(Math.round(v));
  }
  function spanText(sec) {
    var d = Math.abs(sec) / 86400;
    if (d >= 365) return (d / 365.25).toFixed(1) + "y";
    if (d >= 1) return Math.round(d) + "d";
    var h = Math.abs(sec) / 3600;
    if (h >= 1) return Math.round(h) + "h";
    return Math.round(Math.abs(sec) / 60) + "m";
  }
  function toRgb(c) {
    var s = String(c || ""), m = /^#([0-9a-f]{3})$/i.exec(s);
    if (m) s = "#" + m[1].split("").map(function (x) { return x + x; }).join("");
    m = /^#([0-9a-f]{6})/i.exec(s);
    if (m) { var n = parseInt(m[1], 16); return [n >> 16, (n >> 8) & 255, n & 255]; }
    m = /^rgba?\(\s*(\d+)[ ,]+(\d+)[ ,]+(\d+)/i.exec(s);
    return m ? [+m[1], +m[2], +m[3]] : null;
  }
  function hex(r, g, b) { return "#" + [r, g, b].map(function (v) { v = Math.max(0, Math.min(255, Math.round(v))).toString(16); return v.length < 2 ? "0" + v : v; }).join(""); }
  function alpha(c, a) {
    var q = toRgb(c); if (!q) return "rgba(255,255,255," + a + ")";
    return a >= 1 ? hex(q[0], q[1], q[2]) : "rgba(" + q[0] + "," + q[1] + "," + q[2] + "," + (+a).toFixed(3) + ")";
  }
  // the colour a drawing takes under the pointer: clearly brighter, same family (orange goes to gold)
  function brighten(c) {
    var q = toRgb(c); if (!q) return c;
    var r = q[0], g = q[1], b = q[2], mx = Math.max(r, g, b), mn = Math.min(r, g, b);
    if (mx - mn < 14) return mx > 200 ? "#ffffff" : hex(r + 50, g + 50, b + 50);
    if (r === mx && g > b) return hex(255, g + (255 - g) * 0.45, b + 14);          // orange and yellow family
    return hex(r + (255 - r) * 0.36, g + (255 - g) * 0.36, b + (255 - b) * 0.36);
  }
  // how far each leg of a pattern runs against another, as a plain ratio
  function legRatio(a, b, c) { var m = Math.abs(b.price - a.price); return m ? (Math.abs(c.price - b.price) / m).toFixed(3) : ""; }
  // put an item of an array first, last or one step over; returns true when the order changed
  function reorder(arr, item, how) {
    var i = arr.indexOf(item); if (i < 0) return false;
    var j = how === "front" ? arr.length - 1 : how === "back" ? 0 : how === "up" ? Math.min(arr.length - 1, i + 1) : Math.max(0, i - 1);
    if (j === i) return false;
    arr.splice(i, 1); arr.splice(j, 0, item);
    return true;
  }
  var STYLE_KEYS = ["color", "cpick", "w", "wpick", "style", "op", "fill", "fillOp", "glow", "glowS", "ext", "al", "ar", "mid", "plab", "stats", "fib", "tsz", "tb", "ti", "tf", "ta", "pos", "cl"];
  function styleOf(d) { var o = {}; STYLE_KEYS.forEach(function (k) { if (d[k] !== undefined) o[k] = JSON.parse(JSON.stringify(d[k])); }); return o; }
  function putStyle(d, s) {
    var old = CLASSIC[d.kind] && !d.v;
    STYLE_KEYS.forEach(function (k) { if (s && s[k] !== undefined) d[k] = JSON.parse(JSON.stringify(s[k])); else delete d[k]; });
    d.v = 2;
    if (old) toClassic(d);
    return d;
  }
  // a fib drawn with 2.0 goes back to the earlier look; one whose levels were set by hand, or a channel with a third point, stays as made
  function toClassic(d) {
    if (!d.v || !CLASSIC[d.kind] || d.fib || (d.kind === "fibch" && (d.points || []).length > 2)) return d;
    var c = String(d.color || "").toLowerCase();
    if (!d.cpick && (!c || c === DEF_COL)) { delete d.color; delete d.cpick; } else d.cpick = true;
    if (!d.wpick && (d.w == null || +d.w === 2)) delete d.w; else d.wpick = true;
    if (d.style === "solid") delete d.style;
    delete d.v;
    return d;
  }
  // the engine's flat tool list put into the rail's groups; a tool nobody placed goes to the last matching group, none is lost
  function railGroups(tools) {
    var by = {}, used = {}, out = [];
    tools.forEach(function (t) { by[t[0]] = t; });
    NEW_TOOLS.forEach(function (n) { if (!by[n[1]]) by[n[1]] = [n[1], n[2], n[3]]; });
    RAIL.forEach(function (g) {
      var list = [], sec = [];
      g[3].forEach(function (s) {
        var ids = s[1].filter(function (id) { return by[id] && !used[id]; });
        ids.forEach(function (id) { used[id] = 1; list.push(by[id]); });
        if (ids.length) sec.push([s[0], ids]);
      });
      if (list.length) out.push({ id: g[0], n: g[1], g: g[2], tools: list, sec: sec });
    });
    var rest = Object.keys(by).filter(function (id) { return !used[id]; });
    if (rest.length) out.push({ id: "ex", n: "More", g: "★", tools: rest.map(function (id) { return by[id]; }), sec: [["More", rest]] });
    return out;
  }

  var api = {
    VERSION: VERSION, OWN: OWN, NEW_TOOLS: NEW_TOOLS, RAIL: RAIL, PALETTE: PALETTE, FIB_COL: FIB_COL, FIB_ALL: FIB_ALL, FIB_ON: FIB_ON, KEYS: KEYS, DEF_COL: DEF_COL,
    pctLevels: pctLevels, rangeStats: rangeStats, quadrantLevels: quadrantLevels, tironeLevels: tironeLevels,
    raffChannel: raffChannel, speedPrices: speedPrices, fibPrices: fibPrices, change: change, riskReward: riskReward, posSize: posSize,
    medianStep: medianStep, segDist: segDist, fmtNum: fmtNum, spanText: spanText, unitOf: unitOf, visibleAt: visibleAt, brighten: brighten,
    CLASSIC: CLASSIC, toClassic: toClassic, reorder: reorder, railGroups: railGroups, styleOf: styleOf, putStyle: putStyle, legRatio: legRatio
  };
  if (typeof module === "object" && module.exports) { module.exports = api; if (!root.__jhdpTest) return; }
  root.JHDrawPro = api;

  /* ---------------- browser side ---------------- */
  var doc = root.document;
  var C = null, chartEl = null;
  var geo = {};           // last painted geometry per drawing id, for hit tests
  var place = null;       // {kind, pts:[], need, cur, free}
  var press = null;       // {x, y, count, moved}
  var drag = null;        // {d, key, sx, sy, origin, stop, moved}
  var hoverId = null, snapDot = null, swallowClick = 0, swallowDown = false, rafOn = false, editor = null, lastXY = null;
  var coarse = false;
  try { coarse = !!(root.matchMedia && root.matchMedia("(pointer:coarse)").matches); } catch (e) {}
  function narrow() { try { return (root.innerWidth || 1200) <= 720; } catch (e) { return false; } }

  function esc(s) { return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;"); }
  function lsGet(k, f) { try { var v = JSON.parse(root.localStorage.getItem(k) || "null"); return v == null ? f : v; } catch (e) { return f; } }
  function lsSet(k, v) { try { root.localStorage.setItem(k, JSON.stringify(v)); } catch (e) {} }
  function opts() { try { return C.opts() || {}; } catch (e) { return {}; } }
  function dark() { return opts().dark !== false; }
  function themeDef() { return dark() ? "#ffffff" : "#131722"; }
  function baseCol(d) {
    var c = d.color;
    if (AREA[d.kind] && !d.cpick && (d.v ? !c || c === DEF_COL : !!(C && C.fib))) return AREA[d.kind];     // resistance red, support green
    if (d.v) return c || DEF_COL;
    if (!c) return themeDef();
    var lc = String(c).toLowerCase();
    if (!d.cpick && (lc === OLD_DEF || lc === "#ffffff" || lc === "#131722" || lc === "#d1d4dc")) return themeDef();
    return c;
  }
  function wOf(d) { return d.v || d.wpick ? (+d.w || 2) : ownFib(d.kind) ? 1 : 2; }
  function classic(d) { return !!(d && CLASSIC[d.kind] && !d.v); }
  function ownFib(k) { return !!(C && C.fib && C.fib.kinds[k]); }                           // the second chart's own earlier fib
  function classicKind(k) { return !!CLASSIC[k] && (!(C && C.fib) || ownFib(k)); }          // what this chart had before 2.0
  function needOf(k) { return k === "fibch" && classicKind(k) ? 2 : OWN[k]; }
  // the fib in hand: being placed, dragged, or picked on the bar
  function classicNow() { return drag ? classic(drag.d) : classicKind(place ? place.kind : isOwnTool() ? C.tool() : ""); }
  // level colours: the white ones turn black on the light theme
  function lvCol(col) { return (!dark() && String(col).toLowerCase() === "#ffffff") ? themeDef() : col; }
  function dashOf(d) { return d.style === "dash" ? "7 5" : d.style === "dot" ? "1.5 4.5" : ""; }
  function inkOn(bg) { var q = toRgb(bg); if (!q) return "#000"; return (0.299 * q[0] + 0.587 * q[1] + 0.114 * q[2]) > 140 ? "#000" : "#fff"; }
  function fmtP(p) { try { return C.fmt(p); } catch (e) { return (+p).toFixed(2); } }
  function sgn(v) { return v >= 0 ? "+" : ""; }
  function toast(s) { try { C.toast(s); } catch (e) {} }

  /* coordinates */
  function ts() { return C.chart().timeScale(); }
  function bars() { try { return C.bars() || []; } catch (e) { return []; } }
  function step() { return medianStep(bars()); }
  function spacing() { try { return ts().options().barSpacing || 6; } catch (e) { return 6; } }
  function plotW(w) { try { var tw = ts().width(); if (tw > 40) return tw; } catch (e) {} return w; }
  function X(t) { try { return ts().timeToCoordinate(t); } catch (e) { return null; } }
  function tToX(t) {
    var x = X(t);
    if (x != null) return x;
    var B = bars(), n = B.length;
    if (!n || t == null || !isFinite(t)) return null;
    var sp = spacing(), iv = step();
    if (t > B[n - 1].time) { var xl = X(B[n - 1].time); return xl == null ? null : xl + (t - B[n - 1].time) / iv * sp; }
    if (t < B[0].time) { var xf = X(B[0].time); return xf == null ? null : xf - (B[0].time - t) / iv * sp; }
    var i = lowerIdx(B, t), a = B[i], b = B[Math.min(n - 1, i + 1)], xa = X(a.time), xb = X(b.time);
    if (xa == null) return null;
    if (xb == null || b.time === a.time) return xa;
    return xa + (t - a.time) / (b.time - a.time) * (xb - xa);
  }
  // time under a pixel, kept exact between two bars (a point stays where it was put, it does not jump to a bar); an earlier fib's goes on a bar
  function xToT(x) {
    var B = bars(), n = B.length, t = null;
    if (!n) return null;
    if (classicNow()) {
      try { t = ts().coordinateToTime(x); } catch (e) {}
      if (typeof t === "number") return t;
      var q = X(B[n - 1].time), z = X(B[0].time);
      if (q != null && x > q) return B[n - 1].time + Math.round((x - q) / spacing()) * step();
      return z != null && x < z ? B[0].time - Math.round((z - x) / spacing()) * step() : null;
    }
    var sp = spacing(), iv = step(), xl = X(B[n - 1].time), xf = X(B[0].time);
    if (xl != null && x >= xl) return Math.round(B[n - 1].time + (x - xl) / sp * iv);
    if (xf != null && x <= xf) return Math.round(B[0].time - (xf - x) / sp * iv);
    try { t = ts().coordinateToTime(x); } catch (e) {}
    if (typeof t !== "number") return null;
    var i = lowerIdx(B, t), xi = X(B[i].time);
    if (xi == null) return t;
    if (x < xi && i > 0) { i--; xi = X(B[i].time); if (xi == null) return t; }
    var j = Math.min(n - 1, i + 1), xj = X(B[j].time);
    if (xj == null || xj <= xi) return t;
    return Math.round(B[i].time + Math.min(1, (x - xi) / (xj - xi)) * (B[j].time - B[i].time));
  }
  function pToY(p) { try { var y = C.series().priceToCoordinate(p); return y == null ? null : y; } catch (e) { return null; } }
  function yToP(y) { try { var p = C.series().coordinateToPrice(y); return p == null ? null : +p; } catch (e) { return null; } }
  function P(pt) {
    if (!pt) return null;
    var x = tToX(+pt.time), y = pToY(+pt.price);
    if (x == null || y == null || !isFinite(x) || !isFinite(y)) return null;
    return { x: x, y: y };
  }
  function U(x, y) { var t = xToT(x), p = yToP(y); return t == null || p == null ? null : { time: t, price: p }; }
  function nearestBar(t) {
    var B = bars(); if (!B.length) return null;
    var i = lowerIdx(B, t);
    if (i + 1 < B.length && Math.abs(B[i + 1].time - t) < Math.abs(B[i].time - t)) i++;
    return B[i];
  }
  // the magnet: 0 off (the start), 1 weak (only close to a bar's open, high, low or close), 2 strong; Ctrl or Cmd held turns it round
  function magnet() { return Math.max(0, Math.min(2, +lsGet("jh-dp-magnet", 0) || 0)); }
  // the earlier fibs snap to a price close by unless the magnet was switched off by hand
  function fibMagnet() { var m = lsGet("jh-dp-magnet", null); return m != null || (C && C.fib) ? magnet() : opts().magnetMode ? 1 : 0; }
  function ptAt(x, y, ev) {
    var t = xToT(x), p = yToP(y);
    snapDot = null;
    if (t == null || p == null) return null;
    var old = classicNow(), mm = old ? fibMagnet() : magnet(), key = !!(ev && (ev.ctrlKey || ev.metaKey));
    var mode = old ? (ev && ev.altKey ? 0 : key ? 2 : mm) : key ? (mm ? 0 : 2) : mm;
    if (mode && !(place && FREE[place.kind])) {
      var b = nearestBar(t);
      if (b && Math.abs(b.time - t) <= step() * 0.75) {
        var best = null, bd = Infinity;
        [b.open, b.high, b.low, b.close].forEach(function (v) {
          var yy = pToY(v); if (yy == null) return;
          var dd = Math.abs(yy - y); if (dd < bd) { bd = dd; best = v; }
        });
        if (best != null && (mode === 2 || bd <= (old ? (coarse ? 22 : 14) : coarse ? 26 : 18))) { p = best; t = b.time; snapDot = { time: t, price: p }; }
      }
    }
    return { time: Number(t), price: Number(p) };
  }

  /* svg helpers */
  function n1(v) { return (+v).toFixed(1); }
  function L(x1, y1, x2, y2, c, w, dash, extra) {
    return '<line x1="' + n1(x1) + '" y1="' + n1(y1) + '" x2="' + n1(x2) + '" y2="' + n1(y2) + '" stroke="' + c + '" stroke-width="' + w + '"' +
      (dash ? ' stroke-dasharray="' + dash + '"' : "") + ' style="stroke-linecap:round"' + (extra || "") + "/>";
  }
  function both(a, b) { return a && a !== "none" && b && b !== "none"; }                    // filled and outlined: two shapes, so only the outline glows
  function R(x, y, w, h, stroke, fill, sw, rx, dash) {
    if (both(stroke, fill)) return R(x, y, w, h, "none", fill, 0, rx) + R(x, y, w, h, stroke, "none", sw, rx, dash);
    return '<rect x="' + n1(Math.min(x, x + w)) + '" y="' + n1(Math.min(y, y + h)) + '" width="' + n1(Math.abs(w)) + '" height="' + n1(Math.abs(h)) + '"' +
      (rx ? ' rx="' + rx + '"' : "") + ' fill="' + (fill || "none") + '" stroke="' + (stroke || "none") + '" stroke-width="' + (sw || 0) + '"' + (dash ? ' stroke-dasharray="' + dash + '"' : "") + "/>";
  }
  function PG(ps, fill, stroke, sw, dash) {
    if (both(stroke, fill)) return PG(ps, fill, "none", 0) + PG(ps, "none", stroke, sw, dash);
    return '<polygon points="' + ps.map(function (q) { return n1(q.x) + "," + n1(q.y); }).join(" ") + '" fill="' + (fill || "none") + '" stroke="' + (stroke || "none") + '" stroke-width="' + (sw || 0) + '" stroke-linejoin="round"' + (dash ? ' stroke-dasharray="' + dash + '"' : "") + "/>";
  }
  function PH(d, stroke, sw, fill, dash, extra) {
    if (both(stroke, fill)) return PH(d, "none", 0, fill, "", extra) + PH(d, stroke, sw, "none", dash, extra);
    return '<path d="' + d + '" fill="' + (fill || "none") + '" stroke="' + (stroke || "none") + '" stroke-width="' + (sw || 0) + '" stroke-linejoin="round" stroke-linecap="round"' + (dash ? ' stroke-dasharray="' + dash + '"' : "") + (extra || "") + "/>";
  }
  // a label in the drawing's own colour, with a thin dark edge so it reads over candles
  function T(x, y, s, c, size, anchor, weight, face, ital) {
    return '<text x="' + n1(x) + '" y="' + n1(y) + '" fill="' + c + '" font-size="' + (size || 12) + '" font-weight="' + (weight || 400) + '"' + (ital ? ' font-style="italic"' : "") + ' font-family="' + (face || MONO).replace(/"/g, "'") + '"' +
      (anchor ? ' text-anchor="' + anchor + '"' : "") + ' stroke="' + (dark() ? "rgba(5,8,12,.8)" : "rgba(255,255,255,.85)") + '" stroke-width="2.5" paint-order="stroke" style="pointer-events:none">' + esc(s) + "</text>";
  }
  function textW(s, size, face) { return String(s).length * size * (face === "sans" || face === "serif" ? 0.54 : 0.602); }
  // a rounded label box; returns {svg, box}
  function pill(x, y, s, bg, fg, anchor, size, bold) {
    size = size || 12;
    var lines = String(s).split("\n"), wd = 0, i;
    for (i = 0; i < lines.length; i++) wd = Math.max(wd, lines[i].length * size * 0.605 + 14);
    var ht = lines.length * (size + 4) + 5, bx = anchor === "mid" ? x - wd / 2 : anchor === "end" ? x - wd : x, by = y - ht / 2;
    var out = R(bx, by, wd, ht, "none", bg, 0, 3);
    for (i = 0; i < lines.length; i++) {
      out += '<text x="' + n1(bx + wd / 2) + '" y="' + n1(by + (i + 1) * (size + 4) - 0.5) + '" fill="' + (fg || inkOn(bg)) + '" font-size="' + size + '" font-weight="' + (bold ? 600 : 500) + '" font-family="' + MONO.replace(/"/g, "'") + '" text-anchor="middle" style="pointer-events:none">' + esc(lines[i]) + "</text>";
    }
    return { svg: out, box: [bx, by, wd, ht] };
  }
  function extendPt(a, b, far) {
    var dx = b.x - a.x, dy = b.y - a.y, len = Math.hypot(dx, dy) || 1;
    return { x: b.x + dx / len * far, y: b.y + dy / len * far };
  }
  function mid(a, b) { return { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 }; }
  function arrowHead(a, b, c, w) {
    var ang = Math.atan2(b.y - a.y, b.x - a.x), s = 7 + w * 2;
    return PH("M" + n1(b.x) + " " + n1(b.y) + " L" + n1(b.x - s * Math.cos(ang - 0.45)) + " " + n1(b.y - s * Math.sin(ang - 0.45)) +
      " L" + n1(b.x - s * Math.cos(ang + 0.45)) + " " + n1(b.y - s * Math.sin(ang + 0.45)) + " Z", "none", 0, c);
  }
  function smooth(ps) {
    if (ps.length < 3) return ps.map(function (q, i) { return (i ? "L" : "M") + n1(q.x) + " " + n1(q.y); }).join(" ");
    var s = "M" + n1(ps[0].x) + " " + n1(ps[0].y), i;
    for (i = 1; i < ps.length - 1; i++) { var m = mid(ps[i], ps[i + 1]); s += " Q" + n1(ps[i].x) + " " + n1(ps[i].y) + " " + n1(m.x) + " " + n1(m.y); }
    return s + " L" + n1(ps[ps.length - 1].x) + " " + n1(ps[ps.length - 1].y);
  }
  // levels of a fib tool: the drawing's own list, else the tool's usual ones
  function fibLevels(d) {
    var f = d.fib || {}, on = FIB_ON[d.kind] || FIB_ON.fib;
    if (f.lv && f.lv.length) return f.lv;
    var all = FIB_ALL.slice(); on.forEach(function (r) { if (all.indexOf(r) < 0) all.push(r); });
    return all.map(function (r) { return { r: r, on: on.indexOf(r) >= 0 }; });
  }
  function fibText(f, r, price) {
    var s = f.fmt === "pct" ? +(r * 100).toFixed(2) + "%" : String(r);
    return f.prices === false ? s : s + " (" + fmtP(price) + ")";
  }

  /* ---------------- painters ---------------- */
  // paint one drawing: returns {svg, segs, boxes, hp (handle points, each {x, y, k})} or null when it cannot be placed on screen
  // hot = under the pointer or selected
  function paint(d, w, h, hot) {
    var k = d.kind, raw = d.points || [], pts = raw.map(P), old = !d.v;
    var base = baseCol(d), op = d.op != null ? +d.op : 1, line = alpha(hot ? brighten(base) : base, op), solid = hot ? brighten(base) : base, c = line, tc = solid;
    var sw = wOf(d) + (hot ? 0.4 : 0), ds = dashOf(d), pw = plotW(w), far = (w + h) * 3;
    var fc = d.fill || base, fa = function (dflt) { var a = d.fillOp != null ? +d.fillOp : dflt; return alpha(hot ? brighten(fc) : fc, Math.min(1, a * (hot ? 1.7 : 1))); };
    var g = { svg: "", segs: [], boxes: [], hp: [] }, s = [];
    var A = pts[0], B = pts[1], Cc = pts[2];
    if (!A) return null;
    if (classic(d) && k !== "fibwedge") { g = ownFib(k) ? C.fib.paint(d) : paintClassic(d, w, h); if (g && d.glow) g.glow = [baseCol(d), +d.glowS || 5]; return g; }
    function seg(a, b, col, wid, dash) { s.push(L(a.x, a.y, b.x, b.y, col || c, wid || sw, dash === undefined ? ds : dash)); g.segs.push([a.x, a.y, b.x, b.y]); }
    function hline(y, x0, x1, col, wid, dash) { seg({ x: x0, y: y }, { x: x1, y: y }, col, wid, dash); }
    function box(x0, y0, x1, y1) { g.boxes.push([Math.min(x0, x1), Math.min(y0, y1), Math.abs(x1 - x0), Math.abs(y1 - y0)]); }
    function label(p) { s.push(p.svg); g.boxes.push(p.box); }
    function hp(p, key) { if (p) g.hp.push({ x: p.x, y: p.y, k: key }); }
    function hpAll() { pts.forEach(function (p, i) { hp(p, i); }); }
    function guide(a, b) { if (hot || old) s.push(L(a.x, a.y, b.x, b.y, c, 1, "4 4")); }
    // text written along a line, above its middle
    function along(a, b) {
      if (!d.label) return;
      var l = a.x <= b.x ? a : b, r = l === a ? b : a, m = mid(l, r), ang = Math.atan2(r.y - l.y, r.x - l.x) * 180 / Math.PI, z = +d.tsz || 14;
      s.push('<g transform="translate(' + n1(m.x) + " " + n1(m.y) + ") rotate(" + n1(ang) + ')">' + T(0, -7 - sw / 2, d.label, tc, z, "middle", d.tb ? 700 : 400, FACES[d.tf || "sans"], d.ti) + "</g>");
    }
    var pA = raw[0], pB = raw[1];

    if (AREA[k]) return paintArea(d, w, h, hot);
    if (k === "avwap") return paintAvwap(d, w, h, line, sw, ds);
    if (old && OLD_SHAPE[k]) return paintOldShape(d, w, h);
    if (LEVELISH[k]) {
      if (k !== "vline") {
        hline(A.y, k === "hray" ? A.x : 0, pw);
        label(pill(pw - 2, A.y, fmtP(pA.price), solid, null, "end", 11));
        if (d.label) s.push(T((k === "hray" ? A.x : 0) + 10, A.y - 7, d.label, tc, +d.tsz || 13, null, d.tb ? 700 : 400, FACES[d.tf || "sans"], d.ti));
      }
      if (k !== "hline" && k !== "hray") seg({ x: A.x, y: 0 }, { x: A.x, y: h });
      if (k === "vline" && d.label) s.push(T(A.x + 7, 26, d.label, tc, +d.tsz || 13, null, d.tb ? 700 : 400, FACES[d.tf || "sans"], d.ti));
      hp(k === "hline" ? { x: Math.max(20, Math.min(pw - 90, A.x)), y: A.y } : k === "vline" ? { x: A.x, y: h / 2 } : A, 0);
    } else if (LINEISH[k]) {
      if (B) {
        var ext = d.ext != null ? d.ext : (k === "ray" ? "right" : k === "extended" ? "both" : "none");
        var a2 = ext === "both" || ext === "left" ? extendPt(B, A, far) : A, b2 = (ext === "right" || ext === "both") ? extendPt(A, B, far) : B;
        seg(a2, b2);
        if (d.ar != null ? d.ar : k === "arrow") s.push(arrowHead(A, B, c, sw));
        if (d.al) s.push(arrowHead(B, A, c, sw));
        if (d.mid) { var mm = mid(A, B); s.push('<circle cx="' + n1(mm.x) + '" cy="' + n1(mm.y) + '" r="4" fill="' + solid + '"/>'); }
        if (d.plab) { label(pill(A.x, A.y + (A.y > B.y ? 16 : -16), fmtP(pA.price), solid, null, "mid", 11)); label(pill(B.x, B.y + (B.y > A.y ? 16 : -16), fmtP(pB.price), solid, null, "mid", 11)); }
        if (k === "infoline" || k === "angle" || d.stats) {
          var ch = change(pA.price, pB.price), nb = rangeBars(bars(), pA.time, pB.time).length;
          var txt = sgn(ch.d) + fmtP(ch.d) + " (" + sgn(ch.pct) + ch.pct.toFixed(2) + "%)\n" + Math.max(0, nb - 1) + " bars, " + spanText(pB.time - pA.time);
          if (k === "angle") {
            var deg = -Math.atan2(B.y - A.y, B.x - A.x) * 180 / Math.PI, rr = Math.min(34, Math.hypot(B.x - A.x, B.y - A.y) * 0.5);
            s.push(L(A.x, A.y, A.x + 56, A.y, c, 1, "3 3"));
            s.push(PH("M" + n1(A.x + rr) + " " + n1(A.y) + " A" + n1(rr) + " " + n1(rr) + " 0 0 " + (deg >= 0 ? 0 : 1) + " " + n1(A.x + rr * Math.cos(deg * Math.PI / 180)) + " " + n1(A.y - rr * Math.sin(deg * Math.PI / 180)), c, 1));
            txt = deg.toFixed(1) + "°" + (d.stats ? "  " + txt.split("\n")[0] : "");
            s.push(T(A.x + 62, A.y + 4, txt, tc, 12));
          } else label(pill(B.x + 12, B.y, txt, dark() ? "rgba(13,17,23,.94)" : "rgba(255,255,255,.95)", tc, "start", 11));
        }
        if (d.xalert) s.push(T(B.x + 6, B.y + 18, "⏰", c, 12));
        along(A, B);
      }
      hpAll();
    } else if (k === "measure" || k === "prange" || k === "drange" || k === "dprange") {
      if (B) {
        var up = pB.price >= pA.price, fwd = pB.time >= pA.time;
        var tone = k === "measure" ? (up ? UPC : DNC) : c, tpill = k === "drange" ? solid : (up ? UPC : DNC);
        var x0r = Math.min(A.x, B.x), x1r = Math.max(A.x, B.x);
        s.push(R(A.x, A.y, B.x - A.x, B.y - A.y, "none", k === "measure" && !d.fill ? alpha(tone, hot ? 0.24 : 0.15) : fa(0.15), 0));
        box(A.x, A.y, B.x, B.y);
        var mx = (A.x + B.x) / 2, my = (A.y + B.y) / 2, chg = change(pA.price, pB.price), st = rangeStats(bars(), pA.time, pB.time);
        var nbars = st ? Math.max(0, st.n - 1) : 0, lines = [];
        if (k !== "drange") {
          hline(A.y, x0r, x1r, tone, sw); hline(B.y, x0r, x1r, tone, sw);
          seg({ x: mx, y: A.y }, { x: mx, y: B.y }, tone, sw);
          s.push(arrowHead({ x: mx, y: A.y }, { x: mx, y: B.y }, tone, sw));
          lines.push(sgn(chg.pct) + chg.pct.toFixed(2) + "% (" + sgn(chg.d) + fmtP(chg.d) + ")");
        }
        if (k !== "prange") {
          if (k === "drange") { seg({ x: A.x, y: A.y }, { x: A.x, y: B.y }, tone, sw); seg({ x: B.x, y: A.y }, { x: B.x, y: B.y }, tone, sw); }
          seg({ x: A.x, y: my }, { x: B.x, y: my }, tone, sw);
          s.push(arrowHead({ x: A.x, y: my }, { x: B.x, y: my }, tone, sw));
          lines.push(nbars + " bars, " + spanText(pB.time - pA.time) + (fwd ? "" : " back"));
          if (st && st.volume) lines.push("Vol " + fmtNum(st.volume));
        }
        var tmp = pill(mx, 0, lines.join("\n"), tpill, "#000", "mid", 12, true), lh = tmp.box[3];
        var ly = up ? Math.min(A.y, B.y) - 6 - lh / 2 : Math.max(A.y, B.y) + 6 + lh / 2;
        if (ly - lh / 2 < 2) ly = Math.max(A.y, B.y) + 6 + lh / 2;
        if (ly + lh / 2 > h - 2) ly = Math.min(A.y, B.y) - 6 - lh / 2;
        label(pill(mx, ly, lines.join("\n"), tpill, "#000", "mid", 12, true));
      }
      hpAll();
    } else if (POSISH[k]) {
      if (B) {
        var entry = pA.price, target = pB.price, stop = d.stop != null ? +d.stop : entry - (target - entry) / 2;
        var yE = A.y, yT = B.y, yS = pToY(stop); if (yS == null) yS = A.y + (A.y - B.y) / 2;
        var xl2 = Math.min(A.x, B.x), wd2 = Math.max(Math.abs(B.x - A.x), 24), z = hot ? 0.34 : 0.24, up2 = yT < yE;
        s.push(R(xl2, yE, wd2, yT - yE, "none", alpha("#17a34a", z + 0.04), 0));
        s.push(R(xl2, yE, wd2, yS - yE, "none", alpha("#dc2638", z), 0));
        box(xl2, Math.min(yT, yS), xl2 + wd2, Math.max(yT, yS));
        hline(yE, xl2, xl2 + wd2, c, sw); hline(yT, xl2, xl2 + wd2, c, Math.max(1, sw - 0.8), "4 3"); hline(yS, xl2, xl2 + wd2, c, Math.max(1, sw - 0.8), "4 3");
        var ct = change(entry, target), cs = change(entry, stop), rr2 = riskReward(entry, target, stop), ps = d.pos || {}, q = ps.on ? posSize(+ps.acct || 0, +ps.risk || 0, entry, stop) : null;
        s.push(T(xl2 + 4, yT + (up2 ? -5 : 14), "Target " + fmtP(target) + " (" + sgn(ct.pct) + ct.pct.toFixed(2) + "%)" + (q ? "  " + sgn(1) + fmtNum(q.qty * Math.abs(target - entry)) : ""), tc, 12));
        s.push(T(xl2 + 4, yS + (up2 ? 14 : -5), "Stop " + fmtP(stop) + " (" + sgn(cs.pct) + cs.pct.toFixed(2) + "%)" + (q ? "  -" + fmtNum(q.risk) : ""), tc, 12));
        s.push(T(xl2 + 4, yE + (up2 ? -5 : 14), "R:R " + rr2.toFixed(2) + (q ? "  Qty " + (q.qty >= 100 ? Math.floor(q.qty) : +q.qty.toFixed(3)) : ""), tc, 12));
        hp({ x: xl2 + wd2, y: yT }, "tgt"); hp({ x: xl2, y: yE }, "ent"); hp({ x: xl2, y: yS }, "stp");
      } else hpAll();
    } else if (k === "rect" || (k === "rrect" && (old || raw.length < 3)) || k === "ellipse" || k === "circle") {
      if (B && k === "circle") {
        var rad = Math.hypot(B.x - A.x, B.y - A.y);
        s.push('<circle cx="' + n1(A.x) + '" cy="' + n1(A.y) + '" r="' + n1(rad) + '" fill="' + fa(0.15) + '" stroke="' + c + '" stroke-width="' + sw + '"' + (ds ? ' stroke-dasharray="' + ds + '"' : "") + "/>");
        box(A.x - rad * 0.7, A.y - rad * 0.7, A.x + rad * 0.7, A.y + rad * 0.7);
        g.ring = [A.x, A.y, rad];
        hp(A, 0); hp(B, 1);
      } else if (B && k === "ellipse") {
        var cx = (A.x + B.x) / 2, cy = (A.y + B.y) / 2, rx = Math.abs(B.x - A.x) / 2, ry = Math.abs(B.y - A.y) / 2;
        s.push('<ellipse cx="' + n1(cx) + '" cy="' + n1(cy) + '" rx="' + n1(rx) + '" ry="' + n1(ry) + '" fill="' + fa(0.15) + '" stroke="' + c + '" stroke-width="' + sw + '"' + (ds ? ' stroke-dasharray="' + ds + '"' : "") + "/>");
        box(cx - rx * 0.7, cy - ry * 0.7, cx + rx * 0.7, cy + ry * 0.7);
        var ei; for (ei = 0; ei < 24; ei++) g.segs.push([cx + rx * Math.cos(ei * Math.PI / 12), cy + ry * Math.sin(ei * Math.PI / 12), cx + rx * Math.cos((ei + 1) * Math.PI / 12), cy + ry * Math.sin((ei + 1) * Math.PI / 12)]);
        hp({ x: A.x, y: cy }, "r0-"); hp({ x: B.x, y: cy }, "r1-"); hp({ x: cx, y: A.y }, "r-0"); hp({ x: cx, y: B.y }, "r-1");
      } else if (B && k === "rrect" && !old) {
        seg(A, B); hpAll();
      } else if (B) {
        s.push(R(A.x, A.y, B.x - A.x, B.y - A.y, c, fa(0.15), sw, k === "rrect" ? 10 : 0, ds));
        box(A.x, A.y, B.x, B.y);
        [[A.x, A.y, B.x, A.y], [B.x, A.y, B.x, B.y], [B.x, B.y, A.x, B.y], [A.x, B.y, A.x, A.y]].forEach(function (q) { g.segs.push(q); });
        if (d.label) s.push(T((A.x + B.x) / 2, (A.y + B.y) / 2 + 5, d.label, tc, +d.tsz || 14, "middle", d.tb ? 700 : 400, FACES[d.tf || "sans"], d.ti));
        var cmx = (A.x + B.x) / 2, cmy = (A.y + B.y) / 2;
        hp({ x: A.x, y: A.y }, "r00"); hp({ x: B.x, y: A.y }, "r10"); hp({ x: A.x, y: B.y }, "r01"); hp({ x: B.x, y: B.y }, "r11");
        hp({ x: cmx, y: A.y }, "r-0"); hp({ x: cmx, y: B.y }, "r-1"); hp({ x: A.x, y: cmy }, "r0-"); hp({ x: B.x, y: cmy }, "r1-");
      } else hpAll();
    } else if (k === "rrect") {
      // a box turned along its first side: two points give the side, the third the depth
      var nx = -(B.y - A.y), ny = B.x - A.x, nl = Math.hypot(nx, ny) || 1, dep = ((Cc.x - A.x) * nx + (Cc.y - A.y) * ny) / nl;
      nx = nx / nl * dep; ny = ny / nl * dep;
      var q4 = [A, B, { x: B.x + nx, y: B.y + ny }, { x: A.x + nx, y: A.y + ny }];
      s.push(PG(q4, fa(0.15), c, sw, ds));
      q4.forEach(function (p, i) { var z2 = q4[(i + 1) % 4]; g.segs.push([p.x, p.y, z2.x, z2.y]); });
      g.poly = q4;
      hp(A, 0); hp(B, 1); hp({ x: (q4[2].x + q4[3].x) / 2, y: (q4[2].y + q4[3].y) / 2 }, 2);
    } else if (k === "triangle") {
      var tp = [A, B || A, Cc || B || A];
      s.push(PG(tp, fa(0.15), c, sw, ds));
      g.segs.push([tp[0].x, tp[0].y, tp[1].x, tp[1].y], [tp[1].x, tp[1].y, tp[2].x, tp[2].y], [tp[2].x, tp[2].y, tp[0].x, tp[0].y]);
      if (Cc) g.poly = tp;
      hpAll();
    } else if (k === "arc" || k === "curve") {
      if (B) {
        // the bend: a third point when there is one, else a soft default above the line
        var bend = Cc || { x: (A.x + B.x) / 2 + (B.y - A.y) * 0.28, y: (A.y + B.y) / 2 - (B.x - A.x) * 0.28 };
        var ctl = { x: 2 * bend.x - (A.x + B.x) / 2, y: 2 * bend.y - (A.y + B.y) / 2 }, pv = A, bi;
        s.push(PH("M" + n1(A.x) + " " + n1(A.y) + " Q" + n1(ctl.x) + " " + n1(ctl.y) + " " + n1(B.x) + " " + n1(B.y), c, sw, k === "arc" ? fa(0.15) : "none", ds));
        for (bi = 1; bi <= 14; bi++) { var u = bi / 14, pq = { x: (1 - u) * (1 - u) * A.x + 2 * u * (1 - u) * ctl.x + u * u * B.x, y: (1 - u) * (1 - u) * A.y + 2 * u * (1 - u) * ctl.y + u * u * B.y }; g.segs.push([pv.x, pv.y, pq.x, pq.y]); pv = pq; }
        hp(A, 0); hp(B, 1); hp(bend, 2);
      } else hpAll();
    } else if (FREE[k] || MANY[k]) {
      var fr = pts.filter(Boolean), hw = k === "highlight" ? Math.max(12, wOf(d) * 7) : sw;
      if (fr.length === 1) s.push('<circle cx="' + n1(fr[0].x) + '" cy="' + n1(fr[0].y) + '" r="' + hw / 2 + '" fill="' + c + '"/>');
      else s.push(PH(FREE[k] ? smooth(fr) : fr.map(function (q, i) { return (i ? "L" : "M") + n1(q.x) + " " + n1(q.y); }).join(" ") + (d.closed ? " Z" : ""), k === "highlight" ? alpha(hot ? brighten(base) : base, 0.34 * op) : c, hw, d.closed ? fa(0.15) : "none", ds));
      fr.forEach(function (q, i) { if (i) g.segs.push([fr[i - 1].x, fr[i - 1].y, q.x, q.y]); });
      if (d.closed && fr.length > 2) { g.segs.push([fr[fr.length - 1].x, fr[fr.length - 1].y, fr[0].x, fr[0].y]); g.poly = fr; }
      if (k === "path" && d.ar && fr.length > 1) s.push(arrowHead(fr[fr.length - 2], fr[fr.length - 1], c, sw));
      g.wide = k === "highlight" ? hw / 2 : 0;
      if (MANY[k]) hpAll(); else { hp(fr[0], "none"); if (fr.length > 1) hp(fr[fr.length - 1], "none"); }
    } else if (k === "channel" || k === "disjoint" || k === "flattop") {
      if (B) {
        var A2, B2;
        if (!Cc) { A2 = A; B2 = B; }
        else if (k === "flattop") { A2 = { x: A.x, y: Cc.y }; B2 = { x: B.x, y: Cc.y }; }
        else {
          var off = lineAt(A, B, Cc.x); off = off == null || !isFinite(off) ? 0 : Cc.y - off;
          A2 = { x: A.x, y: A.y + off }; B2 = { x: B.x, y: B.y + off };
          if (k === "disjoint") { A2 = { x: A.x, y: B.y + off }; B2 = { x: B.x, y: A.y + off }; }   // the second side leans the other way
        }
        if (Cc) s.push(PG([A, B, B2, A2], fa(old ? 0.08 : 0.12), "none", 0));
        seg(A, B);
        if (Cc) {
          seg(A2, B2);
          if (k === "channel") seg(mid(A, A2), mid(B, B2), c, 1, "5 5");
          g.poly = [A, B, B2, A2];
        }
        hp(A, 0); hp(B, 1);
        if (Cc) hp(mid(A2, B2), "wid");
        along(A, B);
      } else hpAll();
    } else if (k === "pitchfork" || k === "schiff" || k === "mschiff" || k === "ipitch") {
      if (B) {
        var C2 = Cc || B, M = mid(B, C2), piv = A;
        if (k === "schiff") piv = { x: A.x, y: (A.y + B.y) / 2 };
        else if (k === "mschiff" || k === "ipitch") piv = mid(A, B);
        var from = k === "ipitch" ? M : piv, dx = M.x - piv.x, dy = M.y - piv.y;
        if (k === "ipitch") { dx = M.x - mid(A, B).x; dy = M.y - mid(A, B).y; }
        var len = Math.hypot(dx, dy) || 1, ux = dx / len * far, uy = dy / len * far;
        var hb = mid(M, B), hc = mid(M, C2), ray = function (p, wid, dash) { seg(p, { x: p.x + ux, y: p.y + uy }, c, wid, dash); };
        if (Cc) {
          s.push(PG([B, { x: B.x + ux, y: B.y + uy }, { x: C2.x + ux, y: C2.y + uy }, C2], fa(old ? 0.07 : 0.1), "none", 0));
          seg(from, { x: M.x + ux, y: M.y + uy }); ray(B); ray(C2);
          if (!old) { ray(hb, 1, "5 5"); ray(hc, 1, "5 5"); }
          seg(B, C2, c, old ? 1 : sw, old ? "4 4" : ds);
        }
        if (!Cc || from !== A) s.push(L(A.x, A.y, B.x, B.y, c, 1, "4 4"));
      }
      hpAll();
    } else if (FIBISH[k]) {
      if (!B) hpAll();
      else {
        var f = d.fib || {}, lvA = fibLevels(d).filter(function (q) { return q.on; }).sort(function (p, q) { return p.r - q.r; }), size = +f.size || 12, fw = f.bold ? 700 : 400;
        if (k === "fibch") {
          // lines parallel to the first side, spaced by the third point
          var co = Cc ? lineAt(A, B, Cc.x) : null; co = co == null || !isFinite(co) ? 0 : Cc.y - co;
          if (!Cc) seg(A, B);
          else lvA.forEach(function (q, i) {
            var o0 = co * q.r, col = q.c ? alpha(q.c, op) : c, pa = { x: A.x, y: A.y + o0 }, pb = { x: B.x, y: B.y + o0 };
            if (i && f.shade !== false) { var o1 = co * lvA[i - 1].r; s.push(PG([{ x: A.x, y: A.y + o1 }, { x: B.x, y: B.y + o1 }, pb, pa], q.c && !d.fill ? alpha(q.c, 0.1) : fa(0.15 - 0.012 * Math.min(i, 8)), "none", 0)); }
            seg(pa, pb, col);
            if (f.pos !== "none") s.push(T(Math.min(A.x, B.x) + 4, (A.x <= B.x ? pa.y : pb.y) - 5, f.fmt === "pct" ? +(q.r * 100).toFixed(2) + "%" : String(q.r), q.c || tc, size, null, fw));
          });
          hp(A, 0); hp(B, 1); if (Cc) hp(Cc, 2);
        } else {
          var lv = fibPrices(k, raw, lvA.map(function (q) { return q.r; }), !!f.rev, !!f.log);
          var xL = Math.min(A.x, B.x), xR = Math.max(A.x, B.x);
          if (k === "fibext") { if (Cc) { xL = Math.min(B.x, Cc.x); xR = Math.max(Cc.x + Math.abs(B.x - A.x), xL + 80); } else { seg(A, B); xL = xR; } }
          var labL = xL, labR = xR;
          if (f.ext === "left" || f.ext === "both") xL = 0;
          if (f.ext === "right" || f.ext === "both") xR = pw;
          var ys = lv.map(function (q) { return pToY(q.price); }), li;
          if (k !== "fibext" || Cc) {
            for (li = 0; li + 1 < lv.length; li++) {
              if (ys[li] == null || ys[li + 1] == null || f.shade === false) continue;
              s.push(R(xL, ys[li], xR - xL, ys[li + 1] - ys[li], "none", lvA[li + 1].c && !d.fill ? alpha(lvA[li + 1].c, hot ? 0.16 : 0.1) : fa(0.17 - 0.014 * Math.min(li, 8)), 0));
            }
            if (f.hl) {
              var hi2 = f.hl === "ote" ? 0.786 : 0.65, hq = fibPrices(k, raw, [0.618, hi2], !!f.rev, !!f.log).map(function (q) { return pToY(q.price); });
              if (hq[0] != null && hq[1] != null) s.push(R(xL, hq[0], xR - xL, hq[1] - hq[0], "none", alpha(f.hlc || "#ffd54a", 0.3), 0));
            }
            var used = [];
            for (li = 0; li < lv.length; li++) {
              var yy = ys[li]; if (yy == null) continue;
              var col = lvA[li].c ? alpha(hot ? brighten(lvA[li].c) : lvA[li].c, op) : c;
              hline(yy, xL, xR, col, sw, ds);
              if (f.pos === "none") continue;
              var ty = yy - 5, gi;
              for (gi = 0; gi < used.length; gi++) if (Math.abs(used[gi] - ty) < size) ty = 1e9;
              if (ty > 1e8) continue;                                                   // no room: the line stays, its label waits for a closer look
              used.push(ty);
              var ft = fibText(f, lv[li].r, lv[li].price), lc = lvA[li].c || tc;
              if (f.pos === "left") s.push(T(labL - 6, yy + 4, ft, lc, size, "end", fw)); else if (f.pos === "right") s.push(T(labR + 6, yy + 4, ft, lc, size, null, fw)); else s.push(T(labL + 5, ty, ft, lc, size, null, fw));
            }
            g.span = [labL, Math.min.apply(null, ys.filter(function (v) { return v != null; })), labR, Math.max.apply(null, ys.filter(function (v) { return v != null; }))];
          }
          if (k === "fibext" && Cc) { s.push(L(A.x, A.y, B.x, B.y, c, 1, "4 4")); s.push(L(B.x, B.y, Cc.x, Cc.y, c, 1, "4 4")); g.segs.push([A.x, A.y, B.x, B.y], [B.x, B.y, Cc.x, Cc.y]); }
          else guide(A, B);
          hpAll();
        }
      }
    } else if (k === "fibfan" || k === "speedfan" || k === "gannfan" || k === "fibwedge") {
      if (B) {
        var dxF = B.x - A.x, dyF = B.y - A.y, rays = [];
        var one = !old || d.cpick;
        if (k === "fibfan") [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1].forEach(function (r) { rays.push({ n: String(r), x: B.x, y: A.y + dyF * r, col: c }); });
        else if (k === "fibwedge") [0.382, 0.5, 0.618, 1, 1.618].forEach(function (r) { rays.push({ n: String(r), x: B.x, y: A.y + dyF * r, col: c }); });
        else if (k === "speedfan") [[1 / 3, "1/3"], [2 / 3, "2/3"], [1, "1"]].forEach(function (r) { rays.push({ n: r[1] + " speed", x: B.x, y: A.y + dyF * r[0], col: r[0] === 1 ? c : (r[0] < 0.5 ? "#ffeb3b" : "#22d3ee") }); });
        else [[1, 8], [1, 4], [1, 3], [1, 2], [1, 1], [2, 1], [3, 1], [4, 1], [8, 1]].forEach(function (r) {
          // r = [price units, time units]: the 1x1 runs to the second click; steeper rays end higher, flatter ones end lower
          var fx = r[0] >= r[1] ? r[1] / r[0] : 1, fy = r[0] >= r[1] ? 1 : r[0] / r[1];
          rays.push({ n: r[0] + "x" + r[1], x: A.x + dxF * fx, y: A.y + dyF * fy, col: r[0] === 1 && r[1] === 1 ? "#ffeb3b" : c });
        });
        rays.forEach(function (r) {
          var e = extendPt(A, r, far), cl = one ? c : r.col;
          seg(A, e, cl, sw);
          var lx = Math.min(pw - 50, Math.max(A.x, r.x) + 6), ly2 = lineAt(A, r, lx);
          if (ly2 != null && isFinite(ly2)) s.push(T(lx, ly2 - 4, r.n, one ? tc : r.col, 11));
        });
        if (k === "speedfan") guide(A, B);
      }
      hpAll();
    } else if (k === "fibtz" || k === "cyclic") {
      if (B) {
        var dt = pB.time - pA.time, dpx = B.x - A.x, list = FIB_TZ, ci;
        if (k === "cyclic") { list = []; if (Math.abs(dpx) >= 3) for (ci = 0; ci * Math.abs(dpx) <= w + Math.abs(A.x) + 40 && ci < 600; ci++) list.push(ci); }
        list.forEach(function (n, i) {
          var xx = k === "cyclic" ? A.x + dpx * n : tToX(pA.time + dt * n); if (xx == null || xx > pw || xx < -5) return;
          seg({ x: xx, y: 0 }, { x: xx, y: h }, c, sw, k === "cyclic" && old ? "3 5" : ds);
          if (k === "fibtz") s.push(T(xx + 4, h - 32, String(n), tc, 11));
        });
        guide(A, B);
      }
      hpAll();
    } else if (k === "timecyc") {
      if (B) {
        var dia = Math.abs(B.x - A.x), xs0 = Math.min(A.x, B.x), i3;
        if (dia >= 3) for (i3 = 0; xs0 + dia * i3 < pw && i3 < 400; i3++) {
          var xa3 = xs0 + dia * i3;
          s.push(PH("M" + n1(xa3) + " " + n1(A.y) + " A" + n1(dia / 2) + " " + n1(dia / 2) + " 0 0 1 " + n1(xa3 + dia) + " " + n1(A.y), c, sw, i3 % 2 ? "none" : fa(0.08), ds));
          var h3; for (h3 = 0; h3 < 8; h3++) g.segs.push([xa3 + dia / 2 - dia / 2 * Math.cos(h3 * Math.PI / 8), A.y - dia / 2 * Math.sin(h3 * Math.PI / 8), xa3 + dia / 2 - dia / 2 * Math.cos((h3 + 1) * Math.PI / 8), A.y - dia / 2 * Math.sin((h3 + 1) * Math.PI / 8)]);
        }
        hp(A, 0); hp({ x: B.x, y: A.y }, 1);
      } else hpAll();
    } else if (k === "sine") {
      if (B) {
        var half = B.x - A.x, amp = (B.y - A.y) / 2, cy4 = (A.y + B.y) / 2, path4 = "", x4, py4 = null, px4 = 0, st4 = Math.max(2, Math.abs(half) / 24);
        if (Math.abs(half) >= 3) {
          for (x4 = 0; x4 <= pw + st4; x4 += st4) { var y4 = cy4 - amp * Math.cos((x4 - A.x) / half * Math.PI); path4 += (path4 ? "L" : "M") + n1(x4) + " " + n1(y4) + " "; if (py4 != null) g.segs.push([px4, py4, x4, y4]); px4 = x4; py4 = y4; }
          s.push(PH(path4, c, sw, "none", ds));
        }
      }
      hpAll();
    } else if (k === "fibarc" || k === "fibcirc") {
      if (B) {
        var rr0 = Math.hypot(B.x - A.x, B.y - A.y), upArc = A.y < B.y, ctr = k === "fibcirc" ? A : B;
        guide(A, B);
        (k === "fibcirc" ? [0.236, 0.382, 0.5, 0.618, 0.786, 1, 1.618] : [0.382, 0.5, 0.618, 1]).forEach(function (r) {
          var rad2 = rr0 * r, col = c, q5;
          if (k === "fibcirc") s.push('<circle cx="' + n1(ctr.x) + '" cy="' + n1(ctr.y) + '" r="' + n1(rad2) + '" fill="' + (d.fillOp ? fa(0.05) : "none") + '" stroke="' + col + '" stroke-width="' + sw + '"' + (ds ? ' stroke-dasharray="' + ds + '"' : "") + "/>");
          else s.push(PH("M" + n1(B.x - rad2) + " " + n1(B.y) + " A" + n1(rad2) + " " + n1(rad2) + " 0 0 " + (upArc ? 1 : 0) + " " + n1(B.x + rad2) + " " + n1(B.y), col, sw, "none", ds));
          for (q5 = 0; q5 < 24; q5++) {
            var a5 = q5 * Math.PI / 12, b5 = (q5 + 1) * Math.PI / 12;
            if (k === "fibarc" && (upArc ? Math.sin(a5 + 0.01) > 0 : Math.sin(a5 + 0.01) < 0)) continue;
            g.segs.push([ctr.x + rad2 * Math.cos(a5), ctr.y + rad2 * Math.sin(a5), ctr.x + rad2 * Math.cos(b5), ctr.y + rad2 * Math.sin(b5)]);
          }
          s.push(T(ctr.x + 4, ctr.y + (k === "fibcirc" || upArc ? -rad2 - 4 : rad2 + 14), String(r), tc, 11));
        });
      }
      hpAll();
    } else if (k === "gannbox") {
      if (B) {
        s.push(R(A.x, A.y, B.x - A.x, B.y - A.y, c, fa(old ? 0.05 : 0.1), sw, 0, ds));
        box(A.x, A.y, B.x, B.y);
        [0.25, 0.382, 0.5, 0.618, 0.75].forEach(function (r) {
          var col = old && r === 0.5 ? "#ffeb3b" : alpha(solid, 0.75);
          s.push(L(A.x + (B.x - A.x) * r, A.y, A.x + (B.x - A.x) * r, B.y, col, 1, old ? "3 3" : ""));
          s.push(L(A.x, A.y + (B.y - A.y) * r, B.x, A.y + (B.y - A.y) * r, col, 1, old ? "3 3" : ""));
          if (!old) { s.push(T(Math.min(A.x, B.x) - 5, A.y + (B.y - A.y) * r + 4, String(r), tc, 11, "end")); s.push(T(A.x + (B.x - A.x) * r, Math.min(A.y, B.y) - 5, String(r), tc, 11, "middle")); }
        });
        s.push(L(A.x, A.y, B.x, B.y, old ? "#22d3ee" : c, 1)); s.push(L(A.x, B.y, B.x, A.y, old ? "#22d3ee" : c, 1));
        hp({ x: A.x, y: A.y }, "r00"); hp({ x: B.x, y: A.y }, "r10"); hp({ x: A.x, y: B.y }, "r01"); hp({ x: B.x, y: B.y }, "r11");
      } else hpAll();
    } else if (k === "pctlines") {
      if (B) {
        var xL2 = Math.min(A.x, B.x), mono1 = !old || d.cpick;
        pctLevels(pA.price, pB.price).forEach(function (q) {
          var yq = pToY(q.price); if (yq == null) return;
          var strong = q.r === 0 || q.r === 0.5 || q.r === 1, col = mono1 ? c : (q.r === 0.5 ? "#ffeb3b" : strong ? c : "#22d3ee");
          hline(yq, xL2, pw, col, strong ? sw : 1.5, strong ? ds : "4 3");
          s.push(T(xL2 + 5, yq - 5, (q.r === 1 / 3 ? "33.3" : q.r === 2 / 3 ? "66.7" : String(Math.round(q.r * 100))) + "% (" + fmtP(q.price) + ")", mono1 ? tc : col, 12));
        });
        guide(A, B);
      }
      hpAll();
    } else if (RANGEISH[k]) {
      if (B) {
        var xa = Math.min(A.x, B.x), xb = Math.max(A.x, B.x), stt = rangeStats(bars(), pA.time, pB.time), many = (old || k === "raff" || k === "quadrant" || k === "tirone") && !d.cpick;
        s.push(L(xa, 0, xa, h, alpha(solid, 0.45), 1, "2 4")); s.push(L(xb, 0, xb, h, alpha(solid, 0.45), 1, "2 4"));
        if (!stt) {
          s.push(T(xa + 6, 20, (k === "raff" ? "Raff channel" : k === "tirone" ? "Tirone levels" : "Quadrant lines") + ": no bars in range", tc, 12));
        } else if (k === "quadrant") {
          var ql = quadrantLevels(stt.high, stt.low), qy = ql.map(function (q) { return pToY(q.price); });
          if (qy[0] != null && qy[1] != null) s.push(R(xa, qy[0], xb - xa, qy[1] - qy[0], "none", "rgba(57,255,20,.10)", 0));
          if (qy[3] != null && qy[4] != null) s.push(R(xa, qy[3], xb - xa, qy[4] - qy[3], "none", "rgba(255,23,68,.10)", 0));
          ql.forEach(function (q, i) {
            if (qy[i] == null) return;
            var col = !many ? c : (i === 2 ? "#ffeb3b" : i === 0 ? "#39ff14" : i === 4 ? "#ff1744" : c);
            hline(qy[i], xa, xb, col, i === 2 ? sw : 1.5, i === 1 || i === 3 ? "4 3" : "");
            s.push(T(xb + 4, qy[i] + 4, q.n + " " + fmtP(q.price), !many ? tc : col, 11));
          });
        } else if (k === "tirone") {
          var tl = tironeLevels(stt.high, stt.low, stt.close);
          [["Top", tl.top, "#39ff14", ""], ["Center", tl.center, "#ffeb3b", ""], ["Bottom", tl.bottom, "#ff1744", ""],
            ["Mean", tl.mean, "#22d3ee", "4 3"], ["Regular high", tl.regularHigh, "#b388ff", "2 3"], ["Regular low", tl.regularLow, "#b388ff", "2 3"]].forEach(function (r) {
            var yr = pToY(r[1]); if (yr == null) return;
            hline(yr, xa, pw, !many ? c : r[2], r[3] ? 1.5 : sw, r[3]);
            s.push(T(Math.min(pw - 4, xb + 4), yr - 4, r[0] + " " + fmtP(r[1]), !many ? tc : r[2], 11, xb + 140 > pw ? "end" : null));
          });
        } else {
          var rb = rangeBars(bars(), pA.time, pB.time), rc = raffChannel(rb);
          if (rc) {
            var x1 = tToX(rb[0].time), x2 = tToX(rb[rb.length - 1].time);
            var ym = [pToY(rc.start), pToY(rc.end)], yu = [pToY(rc.start + rc.dev), pToY(rc.end + rc.dev)], yl = [pToY(rc.start - rc.dev), pToY(rc.end - rc.dev)];
            if (x1 != null && x2 != null && ym[0] != null && yu[0] != null && yl[0] != null && ym[1] != null && yu[1] != null && yl[1] != null) {
              s.push(PG([{ x: x1, y: yu[0] }, { x: x2, y: yu[1] }, { x: x2, y: yl[1] }, { x: x1, y: yl[0] }], fa(old ? 0.07 : 0.1), "none", 0));
              seg({ x: x1, y: yu[0] }, { x: x2, y: yu[1] }, !many ? c : "#39ff14", sw, "");
              seg({ x: x1, y: ym[0] }, { x: x2, y: ym[1] }, !many ? c : "#ffeb3b", sw, "6 4");
              seg({ x: x1, y: yl[0] }, { x: x2, y: yl[1] }, !many ? c : "#ff1744", sw, "");
              s.push(T(x2 + 4, yu[1] - 4, "Raff +" + fmtP(rc.dev), !many ? tc : "#39ff14", 11));
              s.push(T(x2 + 4, yl[1] + 14, "Raff -" + fmtP(rc.dev), !many ? tc : "#ff1744", 11));
            }
          }
        }
      }
      hpAll();
    } else if (k === "barspat") {
      if (B && !Cc) { s.push(R(A.x, 0, B.x - A.x, h, "none", fa(0.12), 0)); s.push(L(A.x, 0, A.x, h, c, 1, "3 4")); s.push(L(B.x, 0, B.x, h, c, 1, "3 4")); hpAll(); }
      else if (Cc) {
        // the bars between the first two points, laid down again from the third
        var src = rangeBars(bars(), pA.time, pB.time).slice(0, 400), sp6 = spacing(), hw6 = Math.max(1, sp6 * 0.32), p0 = src.length ? src[0].close : 0, ymn = Infinity, ymx = -Infinity;
        src.forEach(function (b, i) {
          var x6 = Cc.x + i * sp6, sh = raw[2].price - p0, yo = pToY(b.open + sh), yh = pToY(b.high + sh), yl6 = pToY(b.low + sh), yc = pToY(b.close + sh);
          if (yo == null || yh == null || yl6 == null || yc == null) return;
          ymn = Math.min(ymn, yh); ymx = Math.max(ymx, yl6);
          s.push(L(x6, yh, x6, yl6, c, 1)); s.push(R(x6 - hw6, yo, hw6 * 2, (yc - yo) || 1, c, b.close >= b.open ? alpha(solid, 0.18) : alpha(solid, 0.75), 1));
        });
        if (src.length) box(Cc.x - hw6, ymn, Cc.x + (src.length - 1) * sp6 + hw6, ymx); else s.push(T(Cc.x, Cc.y, "No bars in range", tc, 12));
        hp(Cc, 2);
      } else hpAll();
    } else if (LABELS[k]) {
      var fp = pts.filter(Boolean), done = raw.length >= OWN[k], names = LABELS[k];
      if (done && FILLABLE[k] && !(old && k !== "gartley" && k !== "abcd")) {
        if (k === "xabcd" || k === "cypher" || k === "gartley") { s.push(PG([fp[0], fp[1], fp[2]], fa(0.15), "none", 0)); s.push(PG([fp[2], fp[3], fp[4]], fa(0.15), "none", 0)); }
        else if (k === "abcd") { /* two legs, no body */ }
        else if (k === "hs") {
          s.push(PG([fp[0], fp[1], fp[2]], fa(0.15), "none", 0)); s.push(PG([fp[2], fp[3], fp[4]], fa(0.15), "none", 0)); s.push(PG([fp[4], fp[5], fp[6]], fa(0.15), "none", 0));
        } else if (k === "tripat") {
          s.push(PG([fp[0], fp[1], fp[2], fp[3]], fa(0.12), "none", 0));
        }
      }
      fp.forEach(function (q, i) { if (i) seg(fp[i - 1], q); });
      if (k === "hs" && done) { var ne = extendPt(fp[2], fp[4], Math.abs(fp[6].x - fp[4].x) * 1.3), nb2 = extendPt(fp[4], fp[2], Math.abs(fp[2].x - fp[0].x) * 1.1); s.push(L(nb2.x, nb2.y, ne.x, ne.y, c, 1, "5 5")); }
      if (k === "tripat" && done) {
        // the two sides run on until they meet
        var s1 = [fp[0], fp[2]], s2 = [fp[1], fp[3]], xe = Math.max(fp[2].x, fp[3].x) + Math.abs(fp[3].x - fp[0].x) * 0.8, m1 = (s1[1].y - s1[0].y) / ((s1[1].x - s1[0].x) || 1), m2 = (s2[1].y - s2[0].y) / ((s2[1].x - s2[0].x) || 1);
        var xi = m1 === m2 ? xe : s1[0].x + ((s2[0].y - s1[0].y) + m2 * (s1[0].x - s2[0].x)) / (m1 - m2);
        if (xi > fp[3].x) xe = Math.min(xe, xi);
        seg(s1[0], { x: xe, y: s1[0].y + m1 * (xe - s1[0].x) }); seg(s2[0], { x: xe, y: s2[0].y + m2 * (xe - s2[0].x) });
      }
      function ratio(i, j, l) {
        if (!(raw[i] && raw[j] && raw[l]) || !pts[i] || !pts[l]) return;
        s.push(L(pts[i].x, pts[i].y, pts[l].x, pts[l].y, c, 1, "4 4"));
        var m6 = mid(pts[i], pts[l]); label(pill(m6.x, m6.y, legRatio(raw[i], raw[j], raw[l]), solid, null, "mid", 11));
      }
      if (!old || k === "abcd") {
        if (k === "xabcd" || k === "cypher" || k === "gartley") {
          ratio(0, 1, 2); ratio(1, 2, 3); ratio(2, 3, 4);
          if (raw[4] && pts[0] && pts[4]) { var xb7 = Math.abs(raw[1].price - raw[0].price), rx7 = k === "cypher" ? Math.abs(raw[3].price - raw[0].price) : xb7, vv = rx7 ? (Math.abs(raw[4].price - (k === "cypher" ? raw[3].price : raw[1].price)) / rx7).toFixed(3) : ""; s.push(L(pts[0].x, pts[0].y, pts[4].x, pts[4].y, c, 1, "4 4")); var m7 = mid(pts[0], pts[4]); label(pill(m7.x, m7.y, vv, solid, null, "mid", 11)); }
        } else if (k === "abcd" && !old) { ratio(0, 1, 2); ratio(1, 2, 3); }
        else if (k === "drives3") { ratio(1, 2, 3); ratio(3, 4, 5); }
      }
      fp.forEach(function (q, i) {
        var nm = names[i]; if (!nm) return;
        var pr = fp[i - 1] || fp[i + 1], upL = !pr || q.y <= pr.y;
        s.push(T(q.x, q.y + (upL ? -10 : 20), nm, tc, k === "hs" ? 12 : 13, "middle", 600));
      });
      hpAll();
    } else if (k === "text") {
      var fz = +d.tsz || (old ? 14 : 16), face = d.tf || "sans", tl2 = String(d.label || "Text").split("\n"), tw = 0, wt = d.tb ? 700 : (old ? 600 : 400);
      tl2.forEach(function (q) { tw = Math.max(tw, textW(q, fz, face)); });
      var lh2 = Math.round(fz * 1.3), th2 = tl2.length * lh2, an = d.ta === "center" ? "middle" : d.ta === "right" ? "end" : null, ax = d.ta === "center" ? A.x + tw / 2 : d.ta === "right" ? A.x + tw : A.x;
      if (old) label(pill(A.x, A.y, d.label || "Text", dark() ? "rgba(19,23,34,.9)" : "rgba(255,255,255,.92)", d.cpick ? solid : themeDef(), "start", fz));
      else {
        if (d.fillOp) s.push(R(A.x - 6, A.y - 5, tw + 12, th2 + 8, "none", fa(0.15), 0, 4));
        tl2.forEach(function (q, i) { s.push(T(ax, A.y + (i + 0.8) * lh2, q, c, fz, an, wt, FACES[face], d.ti)); });
        box(A.x - 4, A.y - 4, A.x + tw + 4, A.y + th2 + 4);
        if (hot) s.push(R(A.x - 6, A.y - 5, tw + 12, th2 + 8, alpha(solid, 0.5), "none", 1, 3, "3 3"));
      }
      hp(old ? A : { x: A.x - 6, y: A.y - 5 }, 0);
    } else if (k === "note" || k === "callout" || k === "pricelbl" || k === "flag" || k === "sticker" || k === "buy" || k === "sell") {
      var lab = d.label || (k === "pricelbl" ? fmtP(pA.price) : k === "buy" ? "Buy" : k === "sell" ? "Sell" : k === "sticker" ? "☺" : "Text");
      if (k === "buy" || k === "sell") {
        var bc = k === "buy" ? UPC : DNC, dir = k === "buy" ? 1 : -1;
        s.push(PH("M" + n1(A.x) + " " + n1(A.y) + " l-7 " + (11 * dir) + " h14 z", "none", 0, bc));
        label(pill(A.x, A.y + dir * 24, lab, bc, "#000", "mid", 12, true)); hp(A, 0);
      } else if (k === "sticker") {
        var es = +d.tsz || (old ? 26 : 30);
        s.push('<text x="' + n1(A.x) + '" y="' + n1(A.y) + '" font-size="' + es + '" text-anchor="middle" dominant-baseline="central" fill="' + c + '" style="pointer-events:none">' + esc(lab) + "</text>");
        box(A.x - es / 2, A.y - es / 2, A.x + es / 2, A.y + es / 2);
        hp({ x: A.x + es / 2 + 4, y: A.y + es / 2 + 4 }, "size");
      } else if (k === "flag") {
        s.push(L(A.x, A.y, A.x, A.y - 26, c, 2, "")); s.push(PH("M" + n1(A.x) + " " + n1(A.y - 26) + " h16 l-4 6 l4 6 h-16 z", "none", 0, c));
        box(A.x - 2, A.y - 28, A.x + 18, A.y); hp(A, 0);
      } else if (k === "pricelbl") {
        s.push(PH("M" + n1(A.x) + " " + n1(A.y) + " l10 -12 h8 z", "none", 0, solid));
        label(pill(A.x + 8, A.y - 20, fmtP(pA.price), solid, null, "start", 12, true)); hp(A, 0);
      } else {
        // note and callout: a box with the text; the callout points at its first point
        var fz2 = +d.tsz || 13, at = k === "callout" ? (B || A) : A, bg = old ? (k === "note" ? "#ffeb3b" : solid) : (d.fill ? fa(0.9) : dark() ? "rgba(13,17,23,.94)" : "rgba(255,255,255,.96)"), ink = old ? (k === "note" ? "#000" : null) : tc;
        var pl = pill(at.x, at.y, lab, bg, ink, k === "callout" ? "mid" : "start", fz2, d.tb);
        if (k === "callout" && B) { s.push(L(A.x, A.y, B.x, B.y, c, 1.5, "")); s.push('<circle cx="' + n1(A.x) + '" cy="' + n1(A.y) + '" r="3" fill="' + solid + '"/>'); g.segs.push([A.x, A.y, B.x, B.y]); }
        label(pl);
        if (!old) s.push(R(pl.box[0], pl.box[1], pl.box[2], pl.box[3], c, "none", 1, 3));
        hpAll();
      }
    } else if (k === "arrowmark" || k === "aup" || k === "adown" || k === "aleft" || k === "aright") {
      if (k === "arrowmark" && raw.length > 1 && B) {
        // a solid arrow that widens toward its head
        var L8 = Math.hypot(B.x - A.x, B.y - A.y) || 1, ex = (B.x - A.x) / L8, ey = (B.y - A.y) / L8, hd = Math.min(26, L8 * 0.45), b8 = Math.min(5, hd * 0.24), m8 = { x: B.x - ex * hd, y: B.y - ey * hd }, W = function (p, a) { return { x: p.x - ey * a, y: p.y + ex * a }; };
        s.push(PG([W(A, 1.2), W(m8, b8), W(m8, hd * 0.55), B, W(m8, -hd * 0.55), W(m8, -b8), W(A, -1.2)], c, "none", 0));
        g.segs.push([A.x, A.y, B.x, B.y]); hpAll();
      } else {
        var rot = { arrowmark: 0, aup: 0, aright: 90, adown: 180, aleft: 270 }[k];
        s.push('<g transform="translate(' + n1(A.x) + " " + n1(A.y) + ") rotate(" + rot + ')">' + PH("M0 0 l-9 11 h5 v11 h8 v-11 h5 z", "none", 0, c) + "</g>");
        var bx8 = { 0: [-9, 0, 9, 22], 90: [-22, -9, 0, 9], 180: [-9, -22, 9, 0], 270: [0, -9, 22, 9] }[rot];
        box(A.x + bx8[0], A.y + bx8[1], A.x + bx8[2], A.y + bx8[3]);
        if (d.label) s.push(T(A.x + (rot === 90 ? -28 : rot === 270 ? 28 : 0), A.y + (rot === 0 ? 38 : rot === 180 ? -28 : 4), d.label, tc, +d.tsz || 13, rot === 90 ? "end" : rot === 270 ? null : "middle", d.tb ? 700 : 400, SANS));
        hp(A, 0);
      }
    } else {
      return null;
    }
    g.svg = s.join("");
    if (d.glow && !hot) g.glow = [base, +d.glowS || 5];
    return g;
  }
  // support / resistance areas and rounding tops / bottoms: jh-chart-arcs.js draws them, here with points that may sit between two bars
  function paintArea(d, w, h, hot) {
    var A = root.JHArcAreas, raw = d.points || [], ps = [], pw = plotW(w), g = { svg: "", segs: [], boxes: [], hp: [] }, i;
    raw.forEach(function (q, j) { var s = P(q); if (s) { ps.push({ x: s.x, y: s.y, t: q.time, p: q.price }); g.hp.push({ x: s.x, y: s.y, k: j }); } });
    if (!ps.length) return null;
    var col = hot ? brighten(baseCol(d)) : baseCol(d), ds = dashOf(d);
    if (A) g.svg = A.paint(d.kind, ps, { w: pw, h: h, color: col, bars: bars(), xy: function (t, p) { var x = tToX(+t), y = pToY(+p); return x == null || y == null ? null : { x: x, y: y }; } });
    else if (ps.length > 1) g.svg = R(ps[0].x, ps[0].y, pw - ps[0].x, ps[1].y - ps[0].y, col, alpha(col, 0.15), 1.2);
    if (d.wpick) g.svg = g.svg.replace(/(<(?:line|path) [^>]*stroke-width=")[^"]*/g, "$1" + d.w);
    if (ds) g.svg = g.svg.replace(/(<(?:line|path) [^>]*stroke-width="[^"]*")(?![^>]*stroke-dasharray)/g, '$1 stroke-dasharray="' + ds + '"');
    if (d.op != null && d.op < 1) g.svg = '<g opacity="' + d.op + '">' + g.svg + "</g>";
    if (d.kind === "resz" || d.kind === "supz") {
      if (ps.length < 2) return g;
      var x0 = Math.min(ps[0].x, ps[1].x), y0 = Math.min(ps[0].y, ps[1].y), y1 = Math.max(ps[0].y, ps[1].y);
      g.segs.push([x0, y0, pw, y0], [x0, y1, pw, y1]); g.boxes.push([x0, y0, Math.max(0, pw - x0), y1 - y0]);
    } else if (ps.length === 3 && A) {
      var L3 = ps[0], M3 = ps[1], R3 = ps[2], px, py; if (R3.x < L3.x) { L3 = ps[2]; R3 = ps[0]; }
      for (i = 0; i <= 24; i++) { var ax = L3.x + (R3.x - L3.x) * i / 24, ay = A.arcY(L3, M3, R3, ax); if (i) g.segs.push([px, py, ax, ay]); px = ax; py = ay; }
      g.segs.push([R3.x, R3.y, pw, R3.y]);
    } else for (i = 1; i < ps.length; i++) g.segs.push([ps[i - 1].x, ps[i - 1].y, ps[i].x, ps[i].y]);
    return g;
  }
  // average price paid since the anchor, weighted by volume
  function paintAvwap(d, w, h, c, sw, ds) {
    var q = d.points[0], A = P(q), g = { svg: "", segs: [], boxes: [], hp: [{ x: A.x, y: A.y, k: 0 }] }, pv = 0, vv = 0, path = "", lx, ly;
    bars().forEach(function (b) {
      if (b.time < q.time && b.time + step() <= q.time) return;
      var v = +b.volume || 0; pv += (b.high + b.low + b.close) / 3 * v; vv += v; if (!vv) return;
      var x = X(b.time), y = pToY(pv / vv); if (x == null || y == null) return;
      path += (path ? "L" : "M") + n1(x) + " " + n1(y) + " "; if (lx != null) g.segs.push([lx, ly, x, y]); lx = x; ly = y;
    });
    g.svg = (path ? PH(path, c, sw, "none", ds) : "") + T(A.x + 5, A.y - 7, path ? "AVWAP" : "AVWAP: no volume here", baseCol(d), 11);
    return g;
  }
  // arcs, curves, channels and wedges saved before 2.0, in the engine's shapes
  function paintOldShape(d, w, h) {
    var k = d.kind, ps = (d.points || []).map(P).filter(Boolean), c = baseCol(d), sw = +d.w || 2, g = { svg: "", segs: [], boxes: [], hp: [] }, s = [], i, a = ps[0], b = ps[1], e = ps[2];
    ps.forEach(function (p, j) { g.hp.push({ x: p.x, y: p.y, k: j }); });
    function seg(p, q, wid, dash) { s.push(L(p.x, p.y, q.x, q.y, c, wid, dash)); g.segs.push([p.x, p.y, q.x, q.y]); }
    if (k === "curve") { s.push(PH(ps.map(function (p, j) { return (j ? "L" : "M") + n1(p.x) + " " + n1(p.y); }).join(" "), c, sw)); for (i = 1; i < ps.length; i++) g.segs.push([ps[i - 1].x, ps[i - 1].y, ps[i].x, ps[i].y]); }
    else if (!b) return g;
    else if (k === "arc") {
      var r = Math.hypot(b.x - a.x, b.y - a.y);
      s.push(PH("M" + n1(a.x - r) + " " + n1(a.y) + " A" + n1(r) + " " + n1(r) + " 0 0 1 " + n1(a.x + r) + " " + n1(a.y), c, 1));
      for (i = 0; i < 16; i++) g.segs.push([a.x - r * Math.cos(i * Math.PI / 16), a.y - r * Math.sin(i * Math.PI / 16), a.x - r * Math.cos((i + 1) * Math.PI / 16), a.y - r * Math.sin((i + 1) * Math.PI / 16)]);
    } else if (k === "fibwedge") [0.382, 0.5, 0.618, 1, 1.618].forEach(function (q) { seg(a, extendPt(a, { x: b.x, y: a.y + (b.y - a.y) * q }, w), 1, "4 3"); });
    else {
      seg(a, b, sw, "");
      if (e) { var dy = e.y - a.y, dx = k === "disjoint" ? (e.x - a.x) * 0.15 : 0; seg({ x: a.x + dx, y: a.y + dy }, { x: b.x + dx, y: b.y + dy }, sw, "4 3"); }
    }
    g.svg = s.join("");
    return g;
  }
  // the fib tools of 1.1.0, line for line; colour, thickness, dash, opacity and background only change them once picked on the bar
  function paintClassic(d, w, h) {
    var k = d.kind, pts = (d.points || []).map(P), op = d.op != null ? +d.op : 1, c = baseCol(d), sw = wOf(d), ds = dashOf(d), pw = plotW(w), far = (w + h) * 3;
    var g = { svg: "", segs: [], boxes: [], hp: [], old: true }, s = [], A = pts[0], B = pts[1], Cc = pts[2];
    function sh(col) { return col === "#131722" ? "#15181f" : col; }
    function ink(col) { return op < 1 ? alpha(sh(col), op) : sh(col); }
    function seg(a, b, col, wid, dash) { s.push(L(a.x, a.y, b.x, b.y, ink(col), wid, dash)); g.segs.push([a.x, a.y, b.x, b.y]); }
    function box(x0, y0, x1, y1) { g.boxes.push([Math.min(x0, x1), Math.min(y0, y1), Math.abs(x1 - x0), Math.abs(y1 - y0)]); }
    // bold labels with a dark edge
    function txt(x, y, str, col, size, weight) {
      s.push('<text x="' + n1(x) + '" y="' + n1(y) + '" fill="' + ink(col) + '" font-size="' + size + '" font-weight="' + (weight || 600) + '" font-family="Inter,Segoe UI,Arial,sans-serif" stroke="' + (dark() ? "#000" : "#fff") +
        '" stroke-width="3" paint-order="stroke" style="pointer-events:none">' + esc(str) + "</text>");
    }
    function lv1(r) { return d.cpick ? c : lvCol(FIB_COL[String(r)] || c); }
    pts.forEach(function (p, i) { if (p) g.hp.push({ x: p.x, y: p.y, k: i }); });
    if (!B) return g;
    if (k === "fib" || k === "fibch" || k === "fibext") {
      var lv = fibPrices(k, d.points), xL = Math.min(A.x, B.x, Cc ? Cc.x : Infinity), xR = k === "fibch" ? Math.max(A.x, B.x) : pw;
      if (k === "fibext" && Cc) xL = Cc.x;
      seg(A, B, c, 1, "5 4");
      if (k === "fibext" && Cc) seg(B, Cc, c, 1, "5 4");
      var ys = lv.map(function (q) { return pToY(q.price); }), li, used = [], seen = ys.filter(function (v) { return v != null; });
      for (li = 0; li + 1 < lv.length; li++) {
        if (ys[li] == null || ys[li + 1] == null) continue;
        s.push(R(xL, ys[li], xR - xL, ys[li + 1] - ys[li], "none", alpha(sh(d.fill || lvCol(FIB_COL[String(lv[li + 1].r)] || c)), d.fillOp != null ? +d.fillOp : 0.07), 0));
      }
      for (li = 0; li < lv.length; li++) {
        var yy = ys[li]; if (yy == null) continue;
        var r = lv[li].r, col = lv1(r);
        seg({ x: xL, y: yy }, { x: xR, y: yy }, col, r === 0.618 || r === 0.5 ? Math.max(sw, 2) : Math.max(1.5, sw - 0.5), ds);
        var ty = yy - 4, gi;
        for (gi = 0; gi < used.length; gi++) if (Math.abs(used[gi] - ty) < 13) ty = used[gi] + 13;
        used.push(ty);
        txt(xL + 4, ty, String(r) + "  (" + fmtP(lv[li].price) + ")", col, 12, 700);
      }
      if (seen.length) box(xL, Math.min.apply(null, seen), xR, Math.max.apply(null, seen));
    } else if (k === "fibfan") {
      var dyF = B.y - A.y;
      [0.236, 0.382, 0.5, 0.618, 0.786, 1].forEach(function (q) {
        var to = { x: B.x, y: A.y + dyF * q }, cl = lv1(q);
        seg(A, extendPt(A, to, far), cl, sw, ds);
        var lx = Math.min(pw - 50, Math.max(A.x, to.x) + 6), ly = lineAt(A, to, lx);
        if (ly != null && isFinite(ly)) txt(lx, ly - 4, String(q), cl, 11);
      });
    } else if (k === "fibtz") {
      var t0 = d.points[0].time, dt = d.points[1].time - t0;
      FIB_TZ.forEach(function (n, i) {
        var xx = tToX(t0 + dt * n); if (xx == null || xx > pw) return;
        var cl = d.cpick ? c : i % 2 ? "#33b5cf" : "#f6c25a";
        seg({ x: xx, y: 0 }, { x: xx, y: h }, cl, Math.max(1.5, sw - 0.5), ds);
        txt(xx + 4, h - 26, String(n), cl, 11);
      });
    } else if (k === "fibarc") {
      var rr = Math.hypot(B.x - A.x, B.y - A.y), up = A.y < B.y;
      seg(A, B, c, 1, "5 4");
      [0.382, 0.5, 0.618, 1].forEach(function (q) {
        var ra = rr * q, cl = lv1(q), i, a0 = up ? Math.PI : 0;
        s.push('<path d="M' + n1(B.x - ra) + " " + n1(B.y) + " A" + n1(ra) + " " + n1(ra) + " 0 0 " + (up ? 1 : 0) + " " + n1(B.x + ra) + " " + n1(B.y) + '" fill="none" stroke="' + ink(cl) + '" stroke-width="' + Math.max(1.5, sw - 0.5) + '"' + (ds ? ' stroke-dasharray="' + ds + '"' : "") + "/>");
        for (i = 0; i < 12; i++) { var a = a0 + i * Math.PI / 12, b = a + Math.PI / 12; g.segs.push([B.x + ra * Math.cos(a), B.y + ra * Math.sin(a), B.x + ra * Math.cos(b), B.y + ra * Math.sin(b)]); }
        txt(B.x + 4, B.y + (up ? -ra - 4 : ra + 14), String(q), cl, 11);
      });
    }
    g.svg = s.join("");
    return g;
  }
  // white dots with a blue ring; faint ones while the pointer is over an unselected fib
  function classicHandles(g, c, faint) {
    if (g.handles) return faint ? "" : g.handles;
    return g.hp.map(function (p) { return '<circle cx="' + n1(p.x) + '" cy="' + n1(p.y) + '" r="' + (coarse ? 7 : 5.5) + '" fill="' + (faint ? "rgba(0,0,0,.6)" : "#fff") + '" stroke="' + (faint ? c : "#2962ff") + '" stroke-width="2"/>'; }).join("");
  }
  function handlesSvg(g, c) {
    var r = coarse ? 7 : 5, col = brighten(c);
    return g.hp.map(function (p) {
      return '<circle class="jhdp-h" cx="' + n1(p.x) + '" cy="' + n1(p.y) + '" r="' + r + '" fill="' + (dark() ? "#0b0e13" : "#ffffff") + '" stroke="' + c + '" stroke-width="2" data-c="' + col + '"/>';
    }).join("");
  }

  /* ---------------- engine hooks ---------------- */
  // geometry of a drawing the engine paints itself: its points, and the box they span
  function looseGeo(d) {
    var ps = (d.points || []).map(P).filter(Boolean), g = { svg: null, segs: [], boxes: [], hp: [], loose: true };
    ps.forEach(function (p, i) { g.hp.push({ x: p.x, y: p.y, k: i }); if (i) g.segs.push([ps[i - 1].x, ps[i - 1].y, p.x, p.y]); });
    if (ps.length > 1 && (d.kind === "resz" || d.kind === "supz" || d.kind === "frvp")) {
      var xs = ps.map(function (p) { return p.x; }), ys = ps.map(function (p) { return p.y; }), x0 = Math.min.apply(null, xs), y0 = Math.min.apply(null, ys);
      g.boxes.push([x0, y0, Math.max.apply(null, xs) - x0, Math.max.apply(null, ys) - y0]);
    }
    return g;
  }
  function engineOwned(d) { return !OWN[d.kind] || ENGINE_PAINTS[d.kind]; }
  function onPaint(d, info) {
    if (!d) return null;
    if (d.v && classicKind(d.kind)) toClassic(d);
    if (!visibleAt(d, step())) { delete geo[d.id]; return ""; }
    if (engineOwned(d)) {
      // engine-painted tools: their old blue default turns into the theme's bright colour
      if (!d.v && !d.cpick && (!d.color || String(d.color).toLowerCase() === OLD_DEF)) d.color = themeDef();
      if (OWN[d.kind]) geo[d.id] = looseGeo(d); else delete geo[d.id];
      return null;
    }
    if (editor && editor.d === d) return "";
    var sel = !!info.sel, hot = sel || hoverId === d.id, g = null;
    try { g = paint(d, info.w, info.h, hot); } catch (e) { g = null; }
    if (!g) { delete geo[d.id]; return ""; }
    geo[d.id] = g;
    if (classic(d)) {
      var gf = g.glow ? "drop-shadow(0 0 " + g.glow[1] + "px " + g.glow[0] + ")" : "";
      return '<g data-dp="' + esc(d.id) + '"><g' + (gf ? ' style="--jg:' + gf + '">' + glowing(g.svg) : ">" + g.svg) + "</g>" + (hot ? classicHandles(g, baseCol(d), !sel) : "") + "</g>";
    }
    var gl = sel ? "drop-shadow(0 0 3px " + alpha(brighten(baseCol(d)), 0.85) + ")" : g.glow ? "drop-shadow(0 0 " + g.glow[1] + "px " + g.glow[0] + ")" : "";
    return '<g data-dp="' + esc(d.id) + '"><g' + (gl ? ' style="--jg:' + gl + '"' : "") + ">" + (gl ? glowing(g.svg) : g.svg) + "</g>" + (sel ? handlesSvg(g, baseCol(d)) : "") + "</g>";
  }
  // the glow goes on lines and outlines, never on a fill or a label (it would thicken the fill and blur the words)
  function glowing(svg) {
    return svg.replace(/<(line|path|rect|polygon|ellipse|circle)( [^>]*)\/>/g, function (m, tag, at) {
      if ((tag === "circle" || tag === "ellipse") && !/ fill="none"/.test(at) && / stroke="[^n]/.test(at)) return "<" + tag + at.replace(/ stroke="[^"]*"/, ' stroke="none"') + "/><" + tag + ' class="jg"' + at.replace(/ fill="[^"]*"/, ' fill="none"') + "/>";
      return (tag === "line" || / fill="none"/.test(at)) && !/ stroke="none"/.test(at) ? "<" + tag + ' class="jg"' + at + "/>" : m;
    });
  }
  function onOverlay(w, h) {
    doc.documentElement.classList.toggle("jhdp-placing", !!(place && place.pts.length));
    var out = "";
    if (place && place.pts.length) {
      var pts = place.pts.slice();
      if (place.cur && !FREE[place.kind]) pts.push(place.cur);
      var tmp = fresh(place.kind); tmp.id = "_pv"; tmp.points = pts;
      var g = null;
      if (ENGINE_PAINTS[place.kind]) { g = looseGeo(tmp); g.svg = g.segs.map(function (q) { return L(q[0], q[1], q[2], q[3], DEF_COL, 1.5, "5 4"); }).join("") + g.boxes.map(function (b) { return R(b[0], b[1], b[2], b[3], DEF_COL, alpha(DEF_COL, 0.1), 1); }).join(""); }
      else { try { g = paint(tmp, w, h, false); } catch (e) {} }
      if (g && classic(tmp)) out += '<g opacity="' + (ownFib(tmp.kind) ? ".85" : ".9") + '">' + g.svg + (ownFib(tmp.kind) ? "" : classicHandles({ hp: g.hp.slice(0, place.pts.length) }, "", false)) + "</g>";
      else if (g) out += "<g>" + g.svg + "</g>";
    }
    if (snapDot && (place || drag || isOwnTool())) {
      var q = P(snapDot);
      if (q) out += '<circle cx="' + n1(q.x) + '" cy="' + n1(q.y) + '" r="4" ' + (classicNow() ? 'fill="#f6c25a" stroke="#000" stroke-width="1"/>' : 'fill="none" stroke="' + DEF_COL + '" stroke-width="1.5"/>');
    }
    // the engine shows no ends for the two it paints when they sit between two bars
    var pick = !opts().hide && selected();
    if (pick && OWN[pick.kind] && engineOwned(pick) && !pick.hide && geo[pick.id]) out += handlesSvg(geo[pick.id], baseCol(pick));
    try { layoutBar(); } catch (e) {}
    return out;
  }
  function inPoly(ps, x, y) {
    var c = false, i, j;
    for (i = 0, j = ps.length - 1; i < ps.length; j = i++) if ((ps[i].y > y) !== (ps[j].y > y) && x < (ps[j].x - ps[i].x) * (y - ps[i].y) / (ps[j].y - ps[i].y) + ps[i].x) c = !c;
    return c;
  }
  // what is under the pointer: a handle of the selected drawing first, then a line, then a body, topmost drawing first
  function hitTest(x, y) {
    var tol = coarse ? 16 : 7, ds = C.drawings() || [], sel = C.sel(), i, j, W = chartEl ? chartEl.clientWidth || 1000 : 1000;
    function byLine(d) {
      var g = geo[d.id]; if (!g || d.hide) return false;
      var t2 = tol + (g.wide || 0);
      for (j = 0; j < g.segs.length; j++) { var q = g.segs[j]; if (segDist(x, y, q[0], q[1], q[2], q[3]) <= t2) return true; }
      return !!(g.ring && Math.abs(Math.hypot(x - g.ring[0], y - g.ring[1]) - g.ring[2]) <= tol);
    }
    function byBody(d) {
      var g = geo[d.id]; if (!g || d.hide) return false;
      for (j = 0; j < g.boxes.length; j++) {
        var b = g.boxes[j];
        if (b[2] > W * 0.72 && d.id !== sel) continue;                                  // a body as wide as the chart must not stop the chart being moved
        if (x >= b[0] - 2 && x <= b[0] + b[2] + 2 && y >= b[1] - 2 && y <= b[1] + b[3] + 2) return true;
      }
      return !!(g.poly && inPoly(g.poly, x, y));
    }
    var sd = sel && ds.filter(function (z) { return z.id === sel; })[0], sg = sd && geo[sd.id];
    if (sg && !sd.hide) for (j = 0; j < sg.hp.length; j++) if (Math.hypot(sg.hp[j].x - x, sg.hp[j].y - y) <= tol + 4) return { d: sd, key: sg.hp[j].k === "none" ? null : sg.hp[j].k };
    // an earlier fib's ends can be taken hold of without selecting it first
    for (i = ds.length - 1; i >= 0; i--) { var gc = classic(ds[i]) && !ds[i].hide && geo[ds[i].id]; if (gc && gc.old) for (j = 0; j < gc.hp.length; j++) if (Math.hypot(gc.hp[j].x - x, gc.hp[j].y - y) <= tol + 3) return { d: ds[i], key: gc.hp[j].k }; }
    if (sd && byLine(sd)) return { d: sd, key: null };
    for (i = ds.length - 1; i >= 0; i--) if (byLine(ds[i])) return { d: ds[i], key: null };
    if (sd && byBody(sd)) return { d: sd, key: null };
    for (i = ds.length - 1; i >= 0; i--) if (byBody(ds[i])) return { d: ds[i], key: null };
    return null;
  }
  function onHit(x, y) { var hh = hitTest(x, y); return hh ? hh.d : null; }

  /* ---------------- new drawings and styles ---------------- */
  function factory(kind) {
    if (classicKind(kind)) return { kind: kind };
    var d = { kind: kind, v: 2, color: DEF_COL, w: 2, style: "solid" };
    if (kind === "path") d.ar = true;
    if (TEXTISH[kind]) d.tsz = kind === "text" ? 16 : 13;
    return d;
  }
  // a new drawing: the tool's usual look, then the last colour, width and line style used with it, then your own default for it
  function fresh(kind) {
    var d = factory(kind), def = (lsGet("jh-dp-def", {}) || {})[kind], last = (lsGet("jh-dp-last", {}) || {})[kind], k;
    if (classicKind(kind)) {
      if (def && def.old) return putStyle(d, def.old);
      var ls1 = ownFib(kind) ? {} : lsGet("jh-dp-style", {}) || {};                          // the colour and width last picked, as 1.1.0 kept them
      if (ls1.color) { d.color = ls1.color; d.cpick = true; }
      if (ls1.w) { d.w = ls1.w; d.wpick = true; }
      return d;
    }
    if (def) { for (k in def) d[k] = JSON.parse(JSON.stringify(def[k])); }
    else if (last) { for (k in last) d[k] = last[k]; }
    d.v = 2;
    return d;
  }
  function keepLast(d) {
    if (classic(d)) {
      if (ownFib(d.kind)) return;
      var o1 = lsGet("jh-dp-style", {}) || {};
      if (d.cpick) o1.color = d.color; if (d.wpick) o1.w = d.w;
      lsSet("jh-dp-style", o1); return;
    }
    var o = lsGet("jh-dp-last", {}) || {}, s = {};
    ["color", "w", "style", "op", "fill", "fillOp", "tsz", "tb", "ti", "tf"].forEach(function (k) { if (d[k] !== undefined) s[k] = d[k]; });
    o[d.kind] = s; lsSet("jh-dp-last", o);
  }
  function save() { try { C.save(); } catch (e) {} }
  function selected() {
    var id = C.sel(); if (!id) return null;
    return (C.drawings() || []).filter(function (z) { return z.id === id; })[0] || null;
  }

  /* ---------------- pointer handling ---------------- */
  function isOwnTool() { try { return !!OWN[C.tool()]; } catch (e) { return false; } }
  function isCursor() { var t = C.tool(); return t === "cursor" || t === "cross" || t === "dot"; }
  function local(ev) {
    var r = chartEl.getBoundingClientRect(), src = ev.touches && ev.touches[0] ? ev.touches[0] : (ev.changedTouches && ev.changedTouches[0]) || ev;
    return { x: src.clientX - r.left, y: src.clientY - r.top, r: r };
  }
  function inPlot(p) { return p.x >= 0 && p.y >= 0 && p.x <= plotW(p.r.width) && p.y <= p.r.height - 26; }
  function stop(ev) { ev.stopPropagation(); if (ev.cancelable) ev.preventDefault(); }
  function redraw() {
    if (rafOn) return;
    rafOn = true;
    (root.requestAnimationFrame || setTimeout)(function () { rafOn = false; try { C.redraw(); } catch (e) {} });
  }
  // Shift keeps a line flat, upright or at 45 degrees
  function square(from, p, ev) {
    if (!ev || !ev.shiftKey || !from) return p;
    var dx = p.x - from.x, dy = p.y - from.y, a = Math.round(Math.atan2(dy, dx) / (Math.PI / 4)) * Math.PI / 4, len = Math.hypot(dx, dy);
    return { x: from.x + Math.cos(a) * len, y: from.y + Math.sin(a) * len, r: p.r };
  }
  function pointAt(p, ev) {
    if (place && place.pts.length && !FREE[place.kind] && !classicKind(place.kind)) p = square(P(place.pts[place.pts.length - 1]), p, ev);
    return ptAt(p.x, p.y, ev);
  }
  function capture(ev) { try { if (chartEl.setPointerCapture) chartEl.setPointerCapture(ev.pointerId); } catch (e) {} }
  // the icons and buttons written over the chart keep working with a tool in hand; once a drawing is begun, and on a phone where
  // they cover half the chart, a press there is the drawing's
  function chartButton(ev) { return !!(!place && !docked() && ev.target && ev.target.closest && ev.target.closest("#legend button,#legend [data-q],#legend [data-act],#legend select")); }
  function onDown(ev) {
    if (!C || chartButton(ev)) return;
    if (ev.target && ev.target.closest && ev.target.closest("#jhdp-text")) return;
    if (ev.type !== "pointerdown") { if (swallowDown) stop(ev); return; }
    swallowDown = false;
    if (ev.button !== 0 && ev.pointerType === "mouse") return;
    closePop();
    var p = local(ev);
    if (editor) { closeEditor(true); if (inPlot(p)) { stop(ev); swallowDown = true; swallowClick = Date.now(); } return; }
    if (!inPlot(p)) return;
    lastXY = p;
    var o = opts();
    if (isOwnTool()) {
      if (o.lock) { toast("Drawings locked"); return; }
      stop(ev); swallowDown = true; swallowClick = Date.now(); capture(ev);
      var kind = C.tool();
      if (!place || place.kind !== kind) place = { kind: kind, pts: [], need: needOf(kind) };
      var pt = pointAt(p, ev);
      if (!pt) return;
      if (FREE[kind]) { place.pts = [pt]; place.px = [{ x: p.x, y: p.y }]; press = { x: p.x, y: p.y, count: 1, moved: false }; redraw(); return; }
      if (MANY[kind] && place.pts.length > 1) {
        var last = P(place.pts[place.pts.length - 1]), first = P(place.pts[0]), near = coarse ? 18 : 9;
        if (last && Math.hypot(last.x - p.x, last.y - p.y) <= near) { commit(); redraw(); return; }                     // the last point again ends it
        if (place.pts.length > 2 && first && Math.hypot(first.x - p.x, first.y - p.y) <= near) { place.closed = true; commit(); redraw(); return; }
      }
      place.pts.push(pt); place.cur = null;
      press = { x: p.x, y: p.y, count: place.pts.length, moved: false };
      if (place.pts.length >= place.need) commit();
      redraw();
      return;
    }
    if (isCursor() && !ev.shiftKey) {
      var hit = hitTest(p.x, p.y);
      if (!hit) { hoverId = null; return; }
      stop(ev); swallowDown = true; swallowClick = Date.now(); capture(ev);
      if (C.sel() !== hit.d.id) { barOff = null; C.sel(hit.d.id); }
      hoverId = hit.d.id;
      if (!hit.d.lock && !o.lock) drag = { d: hit.d, key: hit.key, sx: p.x, sy: p.y, origin: JSON.parse(JSON.stringify(hit.d.points)), stop: hit.d.stop, tsz: +hit.d.tsz || 30, moved: false };
      redraw();
    }
  }
  function moveKey(d, key, p, ev) {
    var o = drag.origin, pt;
    if (typeof key === "number") {
      if (LINEISH[d.kind] && o.length > 1) p = square(P(o[key ? 0 : 1]), p, ev);
      pt = ptAt(p.x, p.y, ev); if (!pt) return;
      d.points[key] = pt;
      if (d.kind === "arc" || d.kind === "curve") while (d.points.length < key + 1) d.points.push(pt);
      return;
    }
    if (key === "size") { var c0 = P(o[0]); if (c0) d.tsz = Math.max(12, Math.min(200, Math.round((Math.max(p.x - c0.x, p.y - c0.y) - 4) * 2))); return; }
    pt = ptAt(p.x, p.y, ev); if (!pt) return;
    if (key === "wid") d.points[2] = pt;
    else if (key === "tgt") d.points[1] = pt;
    else if (key === "ent") d.points[0] = pt;
    else if (key === "stp") { d.stop = pt.price; d.points[0] = { time: pt.time, price: d.points[0].price }; }
    else if (/^r[01-][01-]$/.test(key)) {
      var tx = key.charAt(1), py = key.charAt(2);
      if (tx !== "-") d.points[+tx] = { time: pt.time, price: d.points[+tx].price };
      if (py !== "-") d.points[+py] = { time: d.points[+py].time, price: pt.price };
    }
  }
  function onMove(ev) {
    if (!C || !chartEl) return;
    var p = local(ev);
    if (drag) {
      var dx = p.x - drag.sx, dy = p.y - drag.sy;
      if (!drag.moved && Math.hypot(dx, dy) < (coarse ? 5 : 3)) return;
      drag.moved = true;
      var d = drag.d;
      if (drag.key != null) {
        if ((d.kind === "arc" || d.kind === "curve") && drag.key === 2 && d.points.length < 3) d.points.push(ptAt(p.x, p.y, ev));
        moveKey(d, drag.key, p, ev);
      } else {
        if (ev.shiftKey) { if (Math.abs(dx) > Math.abs(dy)) dy = 0; else dx = 0; }
        d.points = drag.origin.map(function (q) {
          var s0 = P(q); if (!s0) return q;
          return U(s0.x + dx, s0.y + dy) || q;
        });
        if (drag.stop != null) { var ys = pToY(+drag.stop), ns = ys == null ? null : yToP(ys + dy); if (ns != null) d.stop = ns; }
      }
      stop(ev);
      redraw();
      return;
    }
    if (place) {
      if (press && !press.moved && Math.hypot(p.x - press.x, p.y - press.y) > 8) press.moved = true;
      if (FREE[place.kind]) {
        if (!press) return;
        var evs = ev.getCoalescedEvents ? ev.getCoalescedEvents() : null;
        (evs && evs.length ? evs : [ev]).forEach(function (e2) {
          var q = local(e2), l = place.px[place.px.length - 1];
          if (Math.hypot(q.x - l.x, q.y - l.y) < 2.5) return;
          var pt = U(Math.max(0, q.x), q.y); if (pt) { place.pts.push(pt); place.px.push({ x: q.x, y: q.y }); }
        });
        stop(ev); redraw(); return;
      }
      place.cur = pointAt(p, ev);
      redraw();
      return;
    }
    if (isOwnTool()) { if ((classicNow() ? fibMagnet() : magnet()) || ev.ctrlKey || ev.metaKey) { ptAt(p.x, p.y, ev); redraw(); } else if (snapDot) { snapDot = null; redraw(); } return; }
    if (isCursor() && !(ev.buttons & 1) && ev.pointerType !== "touch") {
      var hit = inPlot(p) ? hitTest(p.x, p.y) : null, nid = hit ? hit.d.id : null;
      chartEl.classList.toggle("jhdp-grab", !!hit && hit.key == null);
      chartEl.classList.toggle("jhdp-handle", !!hit && hit.key != null);
      if (nid !== hoverId) { hoverId = nid; redraw(); }
    }
  }
  function onUp(ev) {
    if (!C) return;
    if (drag) {
      if (drag.moved) save();
      drag = null; snapDot = null; redraw();
      return;
    }
    if (place && FREE[place.kind]) { if (press) { press = null; commit(); redraw(); } return; }
    if (place && press) {
      // press, drag, release: the release is the next point
      if (press.moved && place.pts.length === press.count && place.pts.length < place.need) {
        var pt = pointAt(local(ev), ev);
        if (pt) {
          place.pts.push(pt); place.cur = null;
          if (place.pts.length >= place.need) commit();
          redraw();
        }
      }
      press = null;
    }
  }
  function onClick(ev) {
    if (ev.target && ev.target.closest && ev.target.closest("#jhdp-text")) return;
    if (chartButton(ev)) return;
    // the engine never sees a click while one of these tools is placing, or right after a press this module handled
    if (isOwnTool() || (swallowClick && Date.now() - swallowClick < 1500)) { ev.stopPropagation(); ev.preventDefault(); swallowClick = 0; }
  }
  function onDbl(ev) {
    if (!C) return;
    if (place && MANY[place.kind]) { stop(ev); if (place.pts.length > 1) commit(); redraw(); return; }
    if (!isCursor()) return;
    var p = local(ev), hit = inPlot(p) && hitTest(p.x, p.y);
    if (!hit) return;
    stop(ev);
    if (TEXTISH[hit.d.kind]) openEditor(hit.d); else openDialog(hit.d);
  }
  function onCtx(ev) {
    if (!C || !isCursor()) { if (place) { ev.preventDefault(); ev.stopPropagation(); if (MANY[place.kind] && place.pts.length > 1) commit(); else cancelPlace(); redraw(); } return; }
    var p = local(ev), hit = inPlot(p) && hitTest(p.x, p.y);
    if (!hit) return;
    stop(ev);
    if (C.sel() !== hit.d.id) C.sel(hit.d.id);
    openPop("more", { left: ev.clientX, right: ev.clientX, top: ev.clientY, bottom: ev.clientY });
  }
  function typing(e) { var t = e.target; return !!(t && (/^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName || "") || t.isContentEditable)); }
  function cancelPlace() { place = null; press = null; snapDot = null; }
  function onKey(ev) {
    if (!C) return;
    if (ev.key === "Escape") {
      if (editor) { closeEditor(true); ev.stopPropagation(); return; }
      if (pop) { closePop(); ev.stopPropagation(); return; }
      if (dlg) { closeDialog(false); ev.stopPropagation(); return; }
      if (sheet) { closeSheet(); ev.stopPropagation(); return; }
      if (place) { cancelPlace(); redraw(); }
      return;
    }
    if (typing(ev)) return;
    if (ev.key === "Enter" && place && MANY[place.kind] && place.pts.length > 1) { stop(ev); commit(); redraw(); return; }
    if (ev.altKey && !ev.ctrlKey && !ev.metaKey) {
      var t = { KeyJ: "hray", KeyC: "crossline" }[ev.code];
      if (t) { stop(ev); C.setTool(t); }
      return;
    }
    if (!(ev.ctrlKey || ev.metaKey) || ev.shiftKey) return;
    var d = selected(), key = String(ev.key || "").toLowerCase();
    if (key === "d" && d) { stop(ev); clone(d); }
    else if (key === "c" && d && !String(root.getSelection ? root.getSelection() : "")) { stop(ev); copy(d); }
    else if (key === "v" && lsGet("jh-dp-clip", null)) { stop(ev); paste(); }
  }
  // drop the points of a freehand line that do not change its shape (under one pixel)
  function thin(px, pts) {
    if (px.length < 4) return pts;
    var keep = px.map(function () { return false; }), st = [[0, px.length - 1]];
    keep[0] = keep[px.length - 1] = true;
    while (st.length) {
      var q = st.pop(), a = px[q[0]], b = px[q[1]], bi = -1, bd = 0.9, i;
      for (i = q[0] + 1; i < q[1]; i++) { var dd = segDist(px[i].x, px[i].y, a.x, a.y, b.x, b.y); if (dd > bd) { bd = dd; bi = i; } }
      if (bi > 0) { keep[bi] = true; st.push([q[0], bi], [bi, q[1]]); }
    }
    return pts.filter(function (_, i) { return keep[i]; });
  }
  function commit() {
    if (!place) return;
    var kind = place.kind, pts = place.need === 99 ? place.pts.slice() : place.pts.slice(0, place.need), px = place.px, closed = place.closed;
    cancelPlace();
    if (FREE[kind] && pts.length < 2) return;
    if (FREE[kind]) pts = thin(px, pts);
    var d = fresh(kind); d.id = C.uid(); d.points = pts;
    if (closed) d.closed = true;
    if (POSISH[kind]) {
      // one click lands the whole position: 80 px wide, reward twice the risk
      var a = P(pts[0]), up = kind === "longpos" ? -1 : 1, k = Math.min(1, (chartEl.clientHeight || 400) / 420);
      var tg = a && U(a.x + 80, a.y + up * 80 * k), sp = a && yToP(a.y - up * 40 * k);
      if (!tg || sp == null) { var e0 = pts[0].price; tg = { time: pts[0].time + step() * 15, price: e0 * (kind === "longpos" ? 1.1 : 0.9) }; sp = e0 * (kind === "longpos" ? 0.95 : 1.05); }
      d.points = [pts[0], tg]; d.stop = sp;
    }
    if (kind === "sticker") d.label = lsGet("jh-dp-emoji", "🚀");
    C.add(d);
    // a browser whose storage is full keeps nothing: say so, a drawing must not go missing in silence
    var kept = d.id; try { kept = root.localStorage.getItem("jh-chart-drawings") || ""; } catch (e) {}
    if (!C.fib && kept.indexOf(d.id) < 0) toast("This browser's storage is full: this drawing will be gone after a reload");
    try { C.finish(); } catch (e) {}
    barOff = null;
    var staying = isOwnTool();
    if (!FREE[kind] || !staying) C.sel(d.id);
    if (TEXTISH[kind]) setTimeout(function () { openEditor(d, true); }, 20);
  }
  function clone(d) {
    var n = JSON.parse(JSON.stringify(d)), dx = 24, dy = 24;
    n.id = C.uid(); n.lock = false; delete n.xside; delete n.xfired; delete n.xalert;
    n.points = n.points.map(function (q) { var s = P(q); return (s && U(s.x + dx, s.y + dy)) || { time: q.time + step() * 4, price: q.price }; });
    if (n.stop != null) { var y = pToY(+n.stop), ns = y == null ? null : yToP(y + dy); if (ns != null) n.stop = ns; }
    C.add(n); C.sel(n.id);
  }
  function copy(d) { var n = JSON.parse(JSON.stringify(d)); delete n.xside; delete n.xfired; delete n.xalert; lsSet("jh-dp-clip", n); toast("Drawing copied"); }
  function paste() {
    var n = lsGet("jh-dp-clip", null); if (!n || !n.kind) return;
    var B = bars(), last = B[B.length - 1], s = P((n.points || [])[0]), w = chartEl.clientWidth, h = chartEl.clientHeight;
    n.id = C.uid(); n.lock = false; n.hide = false;
    if (s && s.x > 0 && s.x < w && s.y > 0 && s.y < h) { C.add(n); C.sel(n.id); clone(n); C.remove(n.id); var c = C.drawings(); C.sel(c[c.length - 1].id); return; }
    // copied from another symbol: keep the dates, move the price level to where this chart trades
    if (last && n.points && n.points.length) {
      var k = last.close / (n.points[0].price || last.close);
      n.points = n.points.map(function (q) { return { time: q.time, price: q.price * k }; });
      if (n.stop != null) n.stop *= k;
    }
    C.add(n); C.sel(n.id);
  }

  /* ---------------- typing text on the chart ---------------- */
  function openEditor(d, isNew) {
    closeEditor(true);
    if (d.lock || opts().lock) return;
    if (C.sel() !== d.id) C.sel(d.id);
    var ta = doc.createElement("textarea");
    ta.id = "jhdp-text"; ta.value = d.label && !(isNew && !d.label) ? d.label : ""; ta.placeholder = "Type…"; ta.rows = 1; ta.spellcheck = false;
    ta.setAttribute("aria-label", "Text on the chart");
    doc.body.appendChild(ta);
    editor = { el: ta, d: d, isNew: !!isNew, was: d.label };
    ta.addEventListener("input", fitEditor);
    ta.addEventListener("keydown", function (e) {
      e.stopPropagation();
      if (e.key === "Escape" || (e.key === "Enter" && !e.shiftKey)) { e.preventDefault(); closeEditor(true); }
    });
    ta.addEventListener("pointerdown", function (e) { e.stopPropagation(); });
    fitEditor(); redraw();
    setTimeout(function () { try { ta.focus(); ta.select(); } catch (e) {} }, 0);
  }
  function fitEditor() {
    if (!editor) return;
    var d = editor.d, ta = editor.el, at = P(d.points[d.kind === "callout" ? 1 : 0]) || { x: 40, y: 40 }, r = chartEl.getBoundingClientRect(), z = +d.tsz || 16, col = baseCol(d);
    ta.style.cssText = "left:" + Math.round(r.left + at.x - 5) + "px;top:" + Math.round(r.top + at.y - (d.kind === "text" ? 5 : z)) + "px;font:" + (d.ti ? "italic " : "") + (d.tb ? 700 : 400) + " " + z + "px/1.3 " + FACES[d.tf || "sans"] + ";color:" + col + ";caret-color:" + col + ";text-align:" + (d.ta || "left") + ";border-color:" + alpha(col, 0.6);
    ta.style.width = "0px"; ta.style.height = "0px";
    ta.style.width = Math.min(r.right - 20 - (r.left + at.x), Math.max(z * 4.2, ta.scrollWidth + z)) + "px";
    ta.style.height = Math.max(z * 1.3 + 8, ta.scrollHeight + 2) + "px";
  }
  function closeEditor(keep) {
    if (!editor) return;
    var ed = editor; editor = null;
    var v = ed.el.value.replace(/\s+$/, "");
    if (ed.el.parentNode) ed.el.parentNode.removeChild(ed.el);
    if (keep && v.trim()) { ed.d.label = v; save(); }
    else if (!v.trim() && (ed.isNew || keep)) { if (ed.isNew) { C.remove(ed.d.id); try { C.dropHistory && C.dropHistory(); } catch (e) {} } else ed.d.label = ed.was; }
    redraw();
  }

  /* ---------------- the bar, its menus, the settings window ---------------- */
  var bar = null, barOff = null, barKey = "", pop = null, dlg = null, sheet = null, favBar = null;
  function sv(b, w) { return '<svg width="20" height="20" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="' + (w || 1.4) + '" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + b + "</svg>"; }
  var ICO = {
    grip: '<svg width="8" height="16" viewBox="0 0 8 16" fill="currentColor" aria-hidden="true"><circle cx="2" cy="4" r="1"/><circle cx="6" cy="4" r="1"/><circle cx="2" cy="8" r="1"/><circle cx="6" cy="8" r="1"/><circle cx="2" cy="12" r="1"/><circle cx="6" cy="12" r="1"/></svg>',
    tpl: sv('<rect x="3" y="3" width="6" height="6" rx="1.2"/><rect x="11.5" y="3" width="5.5" height="6" rx="1.2"/><rect x="3" y="11.5" width="6" height="5.5" rx="1.2"/><path d="M14.2 11.6v5.2M11.6 14.2h5.2"/>'),
    pen: sv('<path d="M4 13.5L12.7 4.8a1.7 1.7 0 012.4 2.4L6.5 15.9 3.5 16.5z"/>'),
    fill: sv('<path d="M8.5 4L15 10.5l-5.3 5.3a1.2 1.2 0 01-1.7 0L3.9 11.7a1.2 1.2 0 010-1.7z"/><path d="M4 11h10.5M16.8 13.5c.8 1.2 1 1.8 1 2.2a1 1 0 01-2 0c0-.4.2-1 1-2.2z"/>'),
    text: sv('<path d="M4 5V4h12v1M10 4v12M8 16h4"/>'), gear: sv('<circle cx="10" cy="10" r="2.5"/><path d="M10 2.8v2M10 15.2v2M2.8 10h2M15.2 10h2M4.9 4.9l1.4 1.4M13.7 13.7l1.4 1.4M15.1 4.9l-1.4 1.4M6.3 13.7l-1.4 1.4"/>'),
    bell: sv('<path d="M5.5 14V9.2a4.5 4.5 0 019 0V14l1.3 1.5H4.2zM8.5 17.3h3"/>'), lock: sv('<rect x="4.5" y="9" width="11" height="7.5" rx="1.5"/><path d="M7 9V6.5a3 3 0 016 0V9"/>'),
    unlock: sv('<rect x="4.5" y="9" width="11" height="7.5" rx="1.5"/><path d="M7 9V6.3a3 3 0 015.7-1.3"/>'),
    trash: sv('<path d="M3.5 5.5h13M8 5.5V3.5h4v2M5.2 5.5l.8 11h8l.8-11M8.5 8.5v5M11.5 8.5v5"/>'),
    more: '<svg width="20" height="20" viewBox="0 0 20 20" fill="currentColor" aria-hidden="true"><circle cx="4.5" cy="10" r="1.5"/><circle cx="10" cy="10" r="1.5"/><circle cx="15.5" cy="10" r="1.5"/></svg>',
    x: sv('<path d="M5 5l10 10M15 5L5 15"/>'), star: sv('<path d="M10 3l2.2 4.5 5 .7-3.6 3.5.9 4.9L10 14.3l-4.5 2.3.9-4.9L2.8 8.2l5-.7z"/>'),
    al: { left: sv('<path d="M3 5h14M3 10h9M3 15h12"/>'), center: sv('<path d="M3 5h14M5.5 10h9M4 15h12"/>'), right: sv('<path d="M3 5h14M8 10h9M5 15h12"/>') },
    down: '<svg width="9" height="9" viewBox="0 0 10 10" fill="none" stroke="currentColor" stroke-width="1.5" aria-hidden="true"><path d="M2 3.5l3 3 3-3"/></svg>',
    line: function (w, st) { return '<svg width="22" height="14" viewBox="0 0 22 14" aria-hidden="true"><line x1="2" y1="7" x2="20" y2="7" stroke="currentColor" stroke-width="' + w + '" stroke-linecap="round"' + (st === "dash" ? ' stroke-dasharray="4.5 4"' : st === "dot" ? ' stroke-dasharray="0.5 4"' : "") + "/></svg>"; }
  };
  var ST_NAMES = { solid: "Solid", dash: "Dashed", dot: "Dotted" };
  function hist() { try { return (C.history && C.history()) || { undo: 0, redo: 0 }; } catch (e) { return { undo: 0, redo: 0 }; } }
  function nameOf(k) { var n = ""; NEW_TOOLS.forEach(function (t) { if (t[1] === k) n = t[3]; }); if (!n && root.JHChartQuickbar) (root.JHChartQuickbar.TOOLS || []).forEach(function (t) { if (t[0] === k) n = t[1]; }); if (!n) try { n = C.name(k); } catch (e) {} return String(n || k).replace(/\s*Alt\+.$/, ""); }
  function docked() { return coarse && narrow() || narrow(); }
  function btn(a, title, html, cls) { return '<button type="button" data-a="' + a + '" title="' + esc(title) + '" aria-label="' + esc(title) + '"' + (cls ? ' class="' + cls + '"' : "") + ">" + html + "</button>"; }
  function under(ico, col) { return '<span class="uc">' + ico + '<i style="background:' + col + '"></i></span>'; }
  function hasLine(d) { return !TEXTISH[d.kind] && d.kind !== "sticker" && d.kind !== "buy" && d.kind !== "sell" && d.kind !== "pricelbl" && d.kind !== "flag"; }
  function canAlert(d) { return !!LINEISH[d.kind] || (!!C.alert && (d.kind === "hline" || d.kind === "hray" || d.kind === "crossline")); }
  function barHtml(d) {
    var sep = '<span class="sep"></span>', st = d.style || "solid", h = docked() ? "" : '<span class="grip" data-a="grip" title="Move this bar">' + ICO.grip + "</span>";
    if (!docked()) h += btn("tpl", "Templates", ICO.tpl + ICO.down, "wide") + sep;
    if (d.kind === "sticker") h += btn("emoji", "Pick another icon", '<span class="em">' + esc(d.label || "☺") + "</span>" + ICO.down, "wide");
    else if (d.kind !== "buy" && d.kind !== "sell") h += btn("color", "Colour", under(ICO.pen, baseCol(d)));
    if (FILLABLE[d.kind] && !(d.kind === "path" && !d.closed)) h += btn("fill", "Background colour", under(ICO.fill, alpha(d.fill || baseCol(d), d.fillOp != null ? Math.max(0.15, d.fillOp) : 0.3)));
    if (TEXTISH[d.kind]) {
      h += btn("tminus", "Smaller text", "A−") + '<input data-tsz type="number" min="8" max="96" value="' + (+d.tsz || 16) + '" aria-label="Text size">' + btn("tplus", "Bigger text", "A+") + sep +
        btn("tb", "Bold", "<b>B</b>", d.tb ? "on" : "") + btn("ti", "Italic", "<em>I</em>", d.ti ? "on" : "") +
        btn("face", "Typeface", ({ sans: "Sans", serif: "Serif", mono: "Mono" })[d.tf || "sans"] + ICO.down, "wide") + (d.kind === "text" ? btn("ta", "Text alignment", ICO.al[d.ta || "left"]) : "");
    } else if (hasLine(d)) {
      h += btn("width", "Thickness " + wOf(d) + " px", ICO.line(Math.min(4, wOf(d))) + "<span>" + wOf(d) + "px</span>", "wide") + btn("style", "Line style: " + ST_NAMES[st], ICO.line(2, st));
    }
    if (FIBISH[d.kind] && d.v) h += btn("levels", "Levels", "Levels", "wide");
    if (POSISH[d.kind]) h += btn("size", "Position size", "Size", "wide");
    h += sep + btn("set", "Settings", ICO.gear);
    if (canAlert(d)) h += btn("alert", LINEISH[d.kind] ? "Alert when price crosses this line" : "Price alert at this level", ICO.bell, d.xalert ? "on" : "");
    if (!docked() || d.lock) h += btn("lock", d.lock ? "Unlock" : "Lock", d.lock ? ICO.lock : ICO.unlock, d.lock ? "on" : "");
    h += btn("del", "Delete (Del)", ICO.trash) + btn("more", "More", ICO.more, "mo");
    return h;
  }
  function ensureBar() {
    if (bar) return bar;
    bar = doc.createElement("div");
    bar.id = "jhdp-bar"; bar.setAttribute("role", "toolbar"); bar.setAttribute("aria-label", "Drawing options");
    ["pointerdown", "mousedown", "touchstart"].forEach(function (t) { bar.addEventListener(t, function (e) { e.stopPropagation(); if (t === "pointerdown") gripDown(e); }); });
    bar.addEventListener("click", onBarClick);
    bar.addEventListener("change", function (e) { var d = selected(); if (d && e.target.hasAttribute("data-tsz")) { d.tsz = Math.max(8, Math.min(96, +e.target.value || 16)); done(d); } });
    bar.addEventListener("keydown", function (e) { e.stopPropagation(); });
    doc.body.appendChild(bar);
    return bar;
  }
  function gripDown(e) {
    var g = e.target.closest && e.target.closest('[data-a="grip"]'); if (!g) return;
    e.preventDefault();
    var r = bar.getBoundingClientRect(), ox = e.clientX - r.left, oy = e.clientY - r.top;
    function mv(ev) { barOff = { x: ev.clientX - ox, y: ev.clientY - oy }; layoutBar(); }
    function up() { root.removeEventListener("pointermove", mv, true); root.removeEventListener("pointerup", up, true); }
    root.addEventListener("pointermove", mv, true); root.addEventListener("pointerup", up, true);
  }
  function layoutBar() {
    var d = selected();
    if (editor) fitEditor();
    // no bar while a new drawing is being placed, so a tap never lands on it
    if (!d || !chartEl || opts().hide || place || (isOwnTool() && !editor) || d.hide || !visibleAt(d, step())) { if (bar) bar.style.display = "none"; doc.documentElement.classList.remove("jhdp-docked"); barKey = ""; if (pop && pop.forBar) closePop(); doneBtn(); return; }
    ensureBar();
    var hk = hist(), key = [d.id, JSON.stringify(styleOf(d)), !!d.lock, !!d.xalert, d.label, docked(), hk.undo, hk.redo].join("|");
    if (key !== barKey) { bar.innerHTML = barHtml(d); barKey = key; }
    doc.documentElement.classList.toggle("jhdp-docked", docked());
    bar.classList.toggle("dock", docked()); bar.classList.toggle("lt", !dark());
    bar.style.display = "flex";
    var r = chartEl.getBoundingClientRect();
    if (docked()) { bar.style.left = Math.round(r.left + 6) + "px"; bar.style.width = Math.round(r.width - 12) + "px"; bar.style.top = Math.round(Math.min(r.bottom, root.innerHeight) - 26 - 52) + "px"; doneBtn(); return; }
    bar.style.width = "";
    var g = geo[d.id], top = Infinity, bot = -Infinity, xs = [], bw = bar.offsetWidth || 340, bh = bar.offsetHeight || 40, W = plotW(r.width);
    if (g) {
      g.hp.forEach(function (p) { top = Math.min(top, p.y); bot = Math.max(bot, p.y); xs.push(p.x); });
      g.boxes.forEach(function (b) { if (b[2] > W * 0.9) return; top = Math.min(top, b[1]); bot = Math.max(bot, b[1] + b[3]); xs.push(b[0], b[0] + b[2]); });
      if (g.span) { top = Math.min(top, g.span[1]); bot = Math.max(bot, g.span[3]); }
    }
    if (editor) { var er = editor.el.getBoundingClientRect(); top = er.top - r.top; bot = er.bottom - r.top; xs = [er.left - r.left, er.left - r.left + bw]; }
    if (!isFinite(top)) { top = 60; bot = 60; }
    var cx = xs.length ? (Math.max(0, Math.min.apply(null, xs)) + Math.min(W, Math.max.apply(null, xs))) / 2 : W / 2;
    var left = Math.max(r.left + 6, Math.min(r.left + W - bw - 6, r.left + cx - bw / 2));
    var y = r.top + top - bh - (editor ? 6 : 30);
    if (y < r.top + 6) { y = r.top + bot + (editor ? 6 : 30); if (y + bh > r.bottom - 30) y = r.top + 6; }   // no room above: under it
    if (y + bh > r.bottom - 30) y = r.bottom - 30 - bh;
    if (barOff) { left = Math.max(4, Math.min(root.innerWidth - bw - 4, barOff.x)); y = Math.max(4, Math.min(root.innerHeight - bh - 4, barOff.y)); }
    bar.style.left = Math.round(left) + "px"; bar.style.top = Math.round(y) + "px";
    doneBtn();
  }
  // a style change is finished: one undo step, remembered for the next drawing of this tool
  function done(d, noKeep) { save(); if (!noKeep && (d.v || classic(d))) keepLast(d); barKey = ""; fitEditor(); redraw(); }
  function onBarClick(e) {
    var d = selected(); if (!d) return;
    var b = e.target.closest && e.target.closest("button[data-a]"); if (!b) return;
    act(b.getAttribute("data-a"), d, b);
  }
  function act(a, d, b) {
    if (/^(tpl|color|fill|width|style|levels|size|more|face|emoji)$/.test(a)) { if (pop && pop.what === a) closePop(); else openPop(a, b); return; }
    if (a === "set") { closePop(); openDialog(d); return; }
    if (a === "tminus" || a === "tplus") { d.tsz = Math.max(8, Math.min(96, (+d.tsz || 16) + (a === "tplus" ? 2 : -2))); done(d); return; }
    if (a === "tb" || a === "ti") { d[a] = !d[a]; done(d); return; }
    if (a === "ta") { d.ta = ({ left: "center", center: "right", right: "left" })[d.ta || "left"]; done(d); return; }
    if (a === "alert") {
      if (LINEISH[d.kind]) { d.xalert = !d.xalert; delete d.xside; toast(d.xalert ? "Alert set: price crossing this line" : "Line alert off"); done(d, true); }
      else { try { C.alert(d.points[0].price); } catch (er) {} }
      return;
    }
    if (a === "lock") { d.lock = !d.lock; done(d, true); return; }
    if (a === "del") { closePop(); if (editor) { var ed = editor; editor = null; ed.el.remove(); } C.remove(d.id); if (bar) bar.style.display = "none"; return; }
    if (a === "clone") { closePop(); clone(d); return; }
    if (a === "copy") { closePop(); copy(d); return; }
    if (a === "hide") { closePop(); d.hide = true; save(); C.sel(null); redraw(); toast("Hidden. Show it again from the object tree"); return; }
    if (a === "undo" || a === "redo") { try { C[a](); } catch (er) {} closePop(); barKey = ""; redraw(); return; }
    if (/^z-/.test(a)) { reorder(C.drawings(), d, a.slice(2)); closePop(); save(); redraw(); return; }
    if (a === "vis") { closePop(); openDialog(d, "vis"); return; }
    if (a === "edit") { closePop(); openEditor(d); }
  }

  /* one small menu at a time, opened from the bar, the settings window or a right click */
  function openPop(what, anchor, target) {
    closePop();
    var d = dlg ? dlg.d : selected(); if (!d && what !== "magnet") return;
    var el = doc.createElement("div"); el.id = "jhdp-pop"; el.className = "p-" + what + (dark() ? "" : " lt");
    pop = { el: el, what: what, anchor: anchor, target: target, forBar: !dlg };
    el.innerHTML = popHtml(what, d, target);
    ["pointerdown", "mousedown", "touchstart"].forEach(function (t) { el.addEventListener(t, function (e) { e.stopPropagation(); }); });
    el.addEventListener("click", onPopClick); el.addEventListener("input", onPopInput); el.addEventListener("change", onPopChange);
    el.addEventListener("keydown", function (e) { e.stopPropagation(); if (e.key === "Escape") closePop(); if (e.key === "Enter" && e.target.id === "jhdp-tname") saveTpl(e.target.value); });
    doc.body.appendChild(el);
    var r = anchor.getBoundingClientRect ? anchor.getBoundingClientRect() : anchor, w = el.offsetWidth, h = el.offsetHeight;
    var x = Math.max(6, Math.min(root.innerWidth - w - 6, r.left)), y = r.bottom + 6;
    if (y + h > root.innerHeight - 6) y = r.top - h - 6;
    if (y < 6) y = Math.max(6, root.innerHeight - h - 6);
    el.style.left = Math.round(x) + "px"; el.style.top = Math.round(y) + "px";
  }
  function closePop() { if (!pop) return; var p = pop; pop = null; if (p.el.parentNode) p.el.parentNode.removeChild(p.el); }
  function row(a, label, key, on) { return '<button type="button" class="row' + (on ? " on" : "") + '" data-a="' + a + '"><span>' + label + "</span>" + (key ? "<kbd>" + key + "</kbd>" : "") + "</button>"; }
  function getPath(d, p) {
    if (p === "color") return baseCol(d);
    if (p === "fill") return d.fill || baseCol(d);
    var m = /^fib\.lv\.(\d+)\.c$/.exec(p);
    if (m) return (fibLevels(d)[+m[1]] || {}).c || baseCol(d);
    var o = d; p.split(".").forEach(function (k) { o = o == null ? o : o[k]; });
    return o;
  }
  function setPath(d, p, v) {
    if (/^fib\./.test(p)) { d.fib = d.fib || {}; if (/^fib\.lv\./.test(p) && !d.fib.lv) d.fib.lv = JSON.parse(JSON.stringify(fibLevels(d))); }
    if (/^pos\./.test(p)) d.pos = d.pos || { on: true, acct: 10000, risk: 1 };
    var ks = p.split("."), o = d, i;
    for (i = 0; i < ks.length - 1; i++) { if (o[ks[i]] == null) o[ks[i]] = {}; o = o[ks[i]]; }
    if (v === undefined || v === null) delete o[ks[ks.length - 1]]; else o[ks[ks.length - 1]] = v;
    if (p === "color") { d.cpick = true; if (classic(d)) d.cl = 1; }
    if (p === "w") d.wpick = true;
  }
  function opPath(t) { return t === "color" ? "op" : t === "fill" ? "fillOp" : null; }
  function dfltFill(d) { return classic(d) ? 0.07 : d.kind === "xabcd" || /^(rect|rrect|ellipse|circle|triangle|arc|prange|drange|dprange|measure)$/.test(d.kind) ? 0.15 : 0.12; }
  function popHtml(what, d, target) {
    var h = "";
    if (what === "color" || what === "fill" || what === "path") {
      var t = target || what, cur = String(getPath(d, t) || "").toLowerCase(), op = opPath(t), ov = op ? (d[op] != null ? +d[op] : t === "fill" ? dfltFill(d) : 1) : 1;
      h = '<div class="grid">' + PALETTE.map(function (c) { return '<i data-c="' + c + '" class="' + (c === cur ? "on" : "") + '" style="background:' + c + '" title="' + c + '"></i>'; }).join("") + "</div>" +
        '<label class="any"><input type="color" data-any value="' + (/^#[0-9a-f]{6}$/i.test(cur) ? cur : DEF_COL) + '"><span>Any colour</span></label>';
      if (op) h += '<div class="op"><span>Opacity</span><input type="range" min="0" max="100" value="' + Math.round(ov * 100) + '" data-op aria-label="Opacity"><b>' + Math.round(ov * 100) + "%</b></div>";
      return h;
    }
    if (what === "width") return [1, 2, 3, 4].map(function (n) { return '<button type="button" class="row' + (wOf(d) === n ? " on" : "") + '" data-w="' + n + '">' + ICO.line(n) + "<span>" + n + "px</span></button>"; }).join("");
    if (what === "style") return ["solid", "dash", "dot"].map(function (s) { return '<button type="button" class="row' + ((d.style || "solid") === s ? " on" : "") + '" data-s="' + s + '">' + ICO.line(2, s) + "<span>" + ST_NAMES[s] + "</span></button>"; }).join("");
    if (what === "face") return ["sans", "serif", "mono"].map(function (s) { return '<button type="button" class="row' + ((d.tf || "sans") === s ? " on" : "") + '" data-face="' + s + '" style="font-family:' + FACES[s].replace(/"/g, "'") + '"><span>' + s.charAt(0).toUpperCase() + s.slice(1) + "</span></button>"; }).join("");
    if (what === "emoji") return '<div class="ems">' + EMOJI.map(function (m) { return '<button type="button" data-em="' + m + '">' + m + "</button>"; }).join("") + "</div>";
    if (what === "levels") return '<div class="hd">Levels</div><div class="chips">' + fibLevels(d).map(function (q, i) { return '<button type="button" data-lv="' + i + '" class="' + (q.on ? "on" : "") + '">' + q.r + "</button>"; }).join("") + "</div>" + row("set", "All level settings…");
    if (what === "size") {
      var ps = d.pos || {}, acct = ps.acct != null ? ps.acct : 10000, rk = ps.risk != null ? ps.risk : 1, q = posSize(+acct || 0, +rk || 0, d.points[0].price, +d.stop), rw = q.qty * Math.abs(d.points[1].price - d.points[0].price);
      return '<div class="hd">Position size</div><label class="f"><span>Account</span><input type="number" min="0" step="any" data-pos="acct" value="' + acct + '"></label><label class="f"><span>Risk, %</span><input type="number" min="0" step="any" data-pos="risk" value="' + rk + '"></label>' +
        '<div class="res"><div><span>Quantity</span><b>' + (q.qty >= 100 ? fmtInt(q.qty) : +q.qty.toFixed(4)) + "</b></div><div><span>Lost at the stop</span><b>" + fmtInt(q.risk) + "</b></div><div><span>Made at the target</span><b>" + fmtInt(rw) + "</b></div></div>" +
        '<label class="ck"><input type="checkbox" data-poson' + (ps.on ? " checked" : "") + "> Show it on the chart</label>";
    }
    if (what === "tpl") {
      var all = (lsGet("jh-dp-tpl", {}) || {})[d.kind] || {}, names = Object.keys(all);
      return (names.length ? '<div class="hd">Templates</div>' + names.map(function (n) { return '<div class="tp"><button type="button" class="row" data-tpl="' + esc(n) + '"><span>' + esc(n) + '</span></button><button type="button" class="tx" data-tdel="' + esc(n) + '" title="Remove this template" aria-label="Remove template ' + esc(n) + '">' + ICO.x + "</button></div>"; }).join("") + '<div class="ln"></div>' : "") +
        '<div class="sv"><input id="jhdp-tname" type="text" maxlength="40" placeholder="Save this look as…" aria-label="Template name"><button type="button" data-tsave>Save</button></div>' +
        '<div class="ln"></div>' + row("t-def", "Use this look for every new one") + row("t-reset", "Back to the usual look");
    }
    if (what === "magnet") return [["Off", 0], ["Weak: snaps when close", 1], ["Strong: always snaps", 2]].map(function (m) { return '<button type="button" class="row' + (magnet() === m[1] ? " on" : "") + '" data-mag="' + m[1] + '"><span>' + m[0] + "</span></button>"; }).join("");
    // more: everything else a drawing can do
    var hk = hist();
    return (TEXTISH[d.kind] ? row("edit", "Edit text") + '<div class="ln"></div>' : "") + row("clone", "Clone", "Ctrl+D") + row("copy", "Copy", "Ctrl+C") + '<div class="ln"></div>' +
      row("z-front", "Bring to front") + row("z-up", "Bring forward") + row("z-down", "Send backward") + row("z-back", "Send to back") + '<div class="ln"></div>' + row("vis", "Visibility on intervals…") + '<div class="ln"></div>' +
      row("lock", d.lock ? "Unlock" : "Lock") + row("hide", "Hide") + row("del", "Remove", "Del") + '<div class="ln"></div>' +
      (hk.undo ? row("undo", "Undo", "Ctrl+Z") : "") + (hk.redo ? row("redo", "Redo", "Ctrl+Y") : "") + row("tpl", "Template…") + row("set", "Settings…");
  }
  function fmtInt(v) { try { return Math.round(v).toLocaleString("en-US"); } catch (e) { return String(Math.round(v)); } }
  function popD() { return dlg ? dlg.d : selected(); }
  function applied(d) { if (dlg) { if (dlg.d.v || classic(dlg.d)) dlg.keep = true; dlgPaint(); redraw(); } else done(d); }
  function onPopClick(e) {
    var d = popD(), t = e.target, q = function (s) { return t.closest ? t.closest(s) : null; }, b;
    if ((b = q("[data-mag]"))) { setMagnet(+b.getAttribute("data-mag")); closePop(); return; }
    if (!d || !pop) return;
    if ((b = q("[data-c]"))) { setPath(d, pop.target || pop.what, b.getAttribute("data-c")); if ((pop.target || pop.what) === "fill" && d.fillOp === 0) delete d.fillOp; closePop(); applied(d); return; }
    if ((b = q("[data-w]"))) { setPath(d, "w", +b.getAttribute("data-w")); closePop(); applied(d); return; }
    if ((b = q("[data-s]"))) { d.style = b.getAttribute("data-s"); closePop(); applied(d); return; }
    if ((b = q("[data-face]"))) { d.tf = b.getAttribute("data-face"); closePop(); applied(d); return; }
    if ((b = q("[data-em]"))) { d.label = b.getAttribute("data-em"); lsSet("jh-dp-emoji", d.label); closePop(); applied(d); return; }
    if ((b = q("[data-lv]"))) { var i = +b.getAttribute("data-lv"), on = !fibLevels(d)[i].on; setPath(d, "fib.lv." + i + ".on", on); b.classList.toggle("on", on); applied(d); return; }
    if ((b = q("[data-tdel]"))) { var all = lsGet("jh-dp-tpl", {}) || {}; if (all[d.kind]) delete all[d.kind][b.getAttribute("data-tdel")]; lsSet("jh-dp-tpl", all); b.parentNode.remove(); return; }
    if ((b = q("[data-tpl]"))) { putStyle(d, ((lsGet("jh-dp-tpl", {}) || {})[d.kind] || {})[b.getAttribute("data-tpl")]); closePop(); applied(d); return; }
    if (q("[data-tsave]")) { saveTpl((doc.getElementById("jhdp-tname") || {}).value); return; }
    if ((b = q("button[data-a]"))) {
      var a = b.getAttribute("data-a");
      if (a === "t-def") { var o = lsGet("jh-dp-def", {}) || {}; o[d.kind] = classic(d) ? { old: styleOf(d) } : styleOf(d); lsSet("jh-dp-def", o); closePop(); toast("New " + nameOf(d.kind).toLowerCase() + " drawings will look like this one"); return; }
      if (a === "t-reset") {
        var o2 = lsGet("jh-dp-def", {}) || {}, o3 = lsGet("jh-dp-last", {}) || {}; delete o2[d.kind]; delete o3[d.kind]; lsSet("jh-dp-def", o2); lsSet("jh-dp-last", o3);
        if (classic(d) && !ownFib(d.kind)) { var o4 = lsGet("jh-dp-style", {}) || {}; delete o4.color; delete o4.w; lsSet("jh-dp-style", o4); }
        putStyle(d, styleOf(factory(d.kind))); closePop();
        if (dlg) applied(d); else { save(); barKey = ""; redraw(); }
        return;
      }
      if (a === "tpl") { var an = pop.anchor; openPop("tpl", an); return; }
      act(a, d, b);
    }
  }
  function saveTpl(name) {
    var d = popD(); name = String(name || "").trim(); if (!d || !name) return;
    var all = lsGet("jh-dp-tpl", {}) || {}; all[d.kind] = all[d.kind] || {}; all[d.kind][name] = styleOf(d); lsSet("jh-dp-tpl", all);
    closePop(); toast("Template saved: " + name);
  }
  function onPopInput(e) {
    var d = popD(); if (!d || !pop) return;
    var t = pop.target || pop.what;
    if (e.target.hasAttribute("data-any")) { setPath(d, t, e.target.value); if (dlg) dlgPaint(); redraw(); }
    if (e.target.hasAttribute("data-op")) { d[opPath(t)] = +e.target.value / 100; pop.el.querySelector(".op b").textContent = e.target.value + "%"; redraw(); }
    if (e.target.hasAttribute("data-pos")) {
      setPath(d, "pos." + e.target.getAttribute("data-pos"), +e.target.value || 0);
      var tmp = doc.createElement("div"); tmp.innerHTML = popHtml("size", d); pop.el.querySelector(".res").innerHTML = tmp.querySelector(".res").innerHTML; redraw();
    }
  }
  function onPopChange(e) {
    var d = popD(); if (!d || !pop) return;
    if (e.target.hasAttribute("data-poson")) setPath(d, "pos.on", e.target.checked);
    else if (!e.target.hasAttribute("data-any") && !e.target.hasAttribute("data-op") && !e.target.hasAttribute("data-pos")) return;
    applied(d);
  }

  /* settings: Style, Text, Coordinates, Visibility; changes show at once, Cancel puts the drawing back */
  function hasText(d) { return !!(LINEISH[d.kind] || LEVELISH[d.kind] || TEXTISH[d.kind] || d.kind === "rect" || d.kind === "channel" || /^a(up|down|left|right)$/.test(d.kind)); }
  function openDialog(d, tab) {
    if (!d) return;
    closePop(); if (editor) closeEditor(true); if (dlg) closeDialog(false);
    var w = doc.createElement("div"); w.id = "jhdp-dlg"; if (!dark()) w.className = "lt";
    dlg = { el: w, d: d, tab: tab || (TEXTISH[d.kind] ? "text" : "style"), was: JSON.stringify(d) };
    ["pointerdown", "mousedown", "touchstart"].forEach(function (t) { w.addEventListener(t, function (e) { e.stopPropagation(); if (t === "pointerdown" && pop && !(e.target.closest && e.target.closest("[data-col],[data-tplb]"))) closePop(); if (t === "pointerdown") dlgGrab(e); }); });
    w.addEventListener("click", onDlgClick); w.addEventListener("input", onDlgField); w.addEventListener("change", onDlgField);
    w.addEventListener("keydown", function (e) { if (e.key === "Escape") { e.stopPropagation(); if (pop) closePop(); else closeDialog(false); return; } e.stopPropagation(); if (e.key === "Enter" && e.target.tagName === "INPUT") closeDialog(true); });
    doc.body.appendChild(w);
    dlgPaint(true);
  }
  function dlgGrab(e) {
    if (!(e.target.closest && e.target.closest(".dh")) || e.target.closest("button")) return;
    var box = dlg.el.firstChild, r = box.getBoundingClientRect(), ox = e.clientX - r.left, oy = e.clientY - r.top;
    function mv(ev) { if (!dlg) return up(); dlg.at = [Math.max(4 - r.width / 2, Math.min(root.innerWidth - r.width / 2, ev.clientX - ox)), Math.max(4, Math.min(root.innerHeight - 60, ev.clientY - oy))]; place2(); }
    function up() { root.removeEventListener("pointermove", mv, true); root.removeEventListener("pointerup", up, true); }
    root.addEventListener("pointermove", mv, true); root.addEventListener("pointerup", up, true);
  }
  function place2() { if (dlg && dlg.at) { var b = dlg.el.firstChild; b.style.position = "fixed"; b.style.left = Math.round(dlg.at[0]) + "px"; b.style.top = Math.round(dlg.at[1]) + "px"; b.style.margin = "0"; } }
  function closeDialog(ok) {
    if (!dlg) return;
    var g = dlg; dlg = null; closePop();
    if (g.el.parentNode) g.el.parentNode.removeChild(g.el);
    if (!ok) { var o = JSON.parse(g.was); Object.keys(g.d).forEach(function (k) { if (k !== "xside" && k !== "xfired") delete g.d[k]; }); Object.keys(o).forEach(function (k) { g.d[k] = o[k]; }); }
    else { save(); if ((g.d.v || classic(g.d)) && g.keep) keepLast(g.d); }
    barKey = ""; redraw();
  }
  function ck(f, on, label) { return '<label class="ck"><input type="checkbox" data-f="' + f + '"' + (on ? " checked" : "") + "><span>" + label + "</span></label>"; }
  function sel(f, v, list) { return '<select data-f="' + f + '">' + list.map(function (o) { return '<option value="' + o[0] + '"' + (String(v) === String(o[0]) ? " selected" : "") + ">" + o[1] + "</option>"; }).join("") + "</select>"; }
  function sw2(path, c) { return '<button type="button" class="swb" data-col="' + path + '" aria-label="Colour"><i style="background:' + c + '"></i></button>'; }
  function fr(label, body) { return '<div class="fr"><span class="lb">' + label + '</span><div class="fb">' + body + "</div></div>"; }
  function num(f, v, step2, min) { return '<input type="number" data-f="' + f + '" value="' + v + '" step="' + (step2 || "any") + '"' + (min != null ? ' min="' + min + '"' : "") + ">"; }
  function tabStyle(d) {
    var h = "", f = d.fib || {};
    if (d.kind !== "buy" && d.kind !== "sell") h += fr(hasLine(d) ? "Line" : "Colour", sw2("color", baseCol(d)) + (hasLine(d) ? sel("w", wOf(d), [[1, "1 px"], [2, "2 px"], [3, "3 px"], [4, "4 px"]]) + sel("style", d.style || "solid", [["solid", "Solid"], ["dash", "Dashed"], ["dot", "Dotted"]]) : "") +
      '<input type="range" min="10" max="100" data-f="op%" value="' + Math.round((d.op != null ? d.op : 1) * 100) + '" title="Opacity" aria-label="Line opacity">');
    if (FILLABLE[d.kind]) h += fr("Background", sw2("fill", d.fill || baseCol(d)) + '<input type="range" min="0" max="100" data-f="fillOp%" value="' + Math.round((d.fillOp != null ? d.fillOp : dfltFill(d)) * 100) + '" title="Opacity" aria-label="Background opacity">');
    if (LINEISH[d.kind]) {
      var ext = d.ext != null ? d.ext : (d.kind === "ray" ? "right" : d.kind === "extended" ? "both" : "none");
      h += fr("Extend", sel("ext", ext, [["none", "Not extended"], ["left", "To the left"], ["right", "To the right"], ["both", "Both ways"]]));
      h += fr("Arrows", ck("al", d.al, "Left end") + ck("ar", d.ar != null ? d.ar : d.kind === "arrow", "Right end"));
      h += fr("Show", ck("mid", d.mid, "Middle point") + ck("plab", d.plab, "Price labels") + ck("stats", d.stats || d.kind === "infoline", "Change, bars and days"));
    }
    if (hasLine(d)) h += fr("Glow", ck("glow", d.glow, "On") + '<input type="range" min="2" max="14" data-f="glowS" value="' + (+d.glowS || 5) + '" title="Strength" aria-label="Glow strength">');
    if (POSISH[d.kind]) {
      var ps = d.pos || {};
      h += fr("Position size", ck("pos.on", ps.on, "Show")) + fr("Account", num("pos.acct", ps.acct != null ? ps.acct : 10000, "any", 0)) + fr("Risk, %", num("pos.risk", ps.risk != null ? ps.risk : 1, "any", 0));
    }
    if (FIBISH[d.kind] && d.v) {
      h += '<div class="sh">Levels</div><div class="lvs">' + fibLevels(d).map(function (q, i) { return '<div class="lv">' + ck("fib.lv." + i + ".on", q.on, "") + num("fib.lv." + i + ".r", q.r, "0.001") + sw2("fib.lv." + i + ".c", q.c || baseCol(d)) + "</div>"; }).join("") + "</div>" +
        '<div class="fb act"><button type="button" class="lk" data-add>Add a level</button><button type="button" class="lk" data-lvreset>Usual levels</button></div>';
      h += fr("Options", ck("fib.shade", f.shade !== false, "Shade between levels") + (d.kind === "fib" ? ck("fib.rev", f.rev, "Reverse") : "") + (d.kind !== "fibch" ? ck("fib.log", f.log, "Log scale levels") : ""));
      if (d.kind !== "fibch") {
        h += fr("Highlight", sel("fib.hl", f.hl || "", [["", "None"], ["gp", "0.618 to 0.65"], ["ote", "0.618 to 0.786"]]) + sw2("fib.hlc", f.hlc || "#ffd54a"));
        h += fr("Extend lines", sel("fib.ext", f.ext || "no", [["no", "No"], ["left", "Left"], ["right", "Right"], ["both", "Both"]]));
      }
      h += fr("Labels", (d.kind !== "fibch" ? sel("fib.pos", f.pos || "in", [["in", "Inside, left"], ["left", "Left"], ["right", "Right"], ["none", "Hidden"]]) : sel("fib.pos", f.pos || "in", [["in", "Shown"], ["none", "Hidden"]])) + sel("fib.fmt", f.fmt || "r", [["r", "0.618"], ["pct", "61.8%"]]));
      h += fr("Label text", num("fib.size", +f.size || 12, 1, 8) + ck("fib.bold", f.bold, "Bold") + (d.kind !== "fibch" ? ck("fib.prices", f.prices !== false, "Prices") : ""));
    }
    if (d.kind === "sticker") h += fr("Size", num("tsz", +d.tsz || 30, 1, 12));
    return h;
  }
  function tabText(d) {
    return '<textarea data-f="label" rows="3" placeholder="' + (TEXTISH[d.kind] ? "Your text" : "Text along the line") + '">' + esc(d.label || "") + "</textarea>" +
      fr("Text", num("tsz", +d.tsz || (LEVELISH[d.kind] ? 13 : TEXTISH[d.kind] && d.kind === "text" ? 16 : TEXTISH[d.kind] ? 13 : 14), 1, 8) + sel("tf", d.tf || "sans", [["sans", "Sans"], ["serif", "Serif"], ["mono", "Mono"]]) + ck("tb", d.tb, "Bold") + ck("ti", d.ti, "Italic")) +
      (d.kind === "text" ? fr("Align", sel("ta", d.ta || "left", [["left", "Left"], ["center", "Centre"], ["right", "Right"]])) + fr("Box behind", '<input type="range" min="0" max="100" data-f="fillOp%" value="' + Math.round((d.fillOp || 0) * 100) + '">') : "") +
      (TEXTISH[d.kind] ? fr("Colour", sw2("color", baseCol(d))) : "");
  }
  function when(t) { try { return new Date(t * 1000).toISOString().slice(0, 16); } catch (e) { return ""; } }
  function tabCoord(d) {
    if (FREE[d.kind]) return '<p class="nt">A brush line has no single points to type in. Drag it to move it.</p>';
    var names = POSISH[d.kind] ? ["Entry", "Target"] : null, h = d.points.map(function (q, i) {
      return fr(names ? names[i] : "Point " + (i + 1), num("points." + i + ".price", +(+q.price).toPrecision(9)) + '<input type="datetime-local" data-f="points.' + i + '.time" value="' + when(q.time) + '" aria-label="Date and time, UTC">');
    }).join("");
    if (POSISH[d.kind] && d.stop != null) h += fr("Stop", num("stop", +(+d.stop).toPrecision(9)));
    return h + '<p class="nt">Times are UTC.</p>';
  }
  function tabVis(d) {
    var v = d.vis || {};
    return '<p class="nt">Show this drawing on these chart intervals only.</p>' + UNITS.map(function (u) {
      var r = v[u[0]] || [true, 1, u[2]];
      return '<div class="fr vs">' + ck("vis." + u[0] + ".0", r[0], u[1]) + '<div class="fb">' + num("vis." + u[0] + ".1", r[1], 1, 1) + "<span>to</span>" + num("vis." + u[0] + ".2", r[2], 1, 1) + "</div></div>";
    }).join("");
  }
  function dlgPaint(first) {
    if (!dlg) return;
    var d = dlg.d, tabs = [["style", "Style"]], act2 = doc.activeElement && dlg.el.contains(doc.activeElement) ? doc.activeElement.getAttribute("data-f") : null, sc = dlg.el.querySelector(".db"), st = sc ? sc.scrollTop : 0;
    if (hasText(d)) tabs.push(["text", "Text"]);
    tabs.push(["coord", "Coordinates"], ["vis", "Visibility"]);
    if (!tabs.some(function (t) { return t[0] === dlg.tab; })) dlg.tab = "style";
    dlg.el.innerHTML = '<div class="dx" role="dialog" aria-label="' + esc(nameOf(d.kind)) + ' settings"><div class="dh"><b>' + esc(nameOf(d.kind)) + '</b><button type="button" data-x aria-label="Close">' + ICO.x + '</button></div><div class="dt" role="tablist">' +
      tabs.map(function (t) { return '<button type="button" role="tab" data-tab="' + t[0] + '" class="' + (dlg.tab === t[0] ? "on" : "") + '">' + t[1] + "</button>"; }).join("") + '</div><div class="db">' +
      ({ style: tabStyle, text: tabText, coord: tabCoord, vis: tabVis })[dlg.tab](d) + '</div><div class="df"><button type="button" data-tplb>Template ' + ICO.down + '</button><span></span><button type="button" data-x>Cancel</button><button type="button" class="ok" data-ok>Ok</button></div></div>';
    place2();
    sc = dlg.el.querySelector(".db"); if (sc) sc.scrollTop = st;
    if (act2 && !first) { var el = dlg.el.querySelector('[data-f="' + act2 + '"]'); if (el) try { el.focus(); } catch (e) {} }
  }
  function onDlgClick(e) {
    var t = e.target, q = function (s) { return t.closest ? t.closest(s) : null; }, b, d = dlg.d;
    if (t === dlg.el) { closeDialog(true); return; }
    if (q("[data-x]")) return closeDialog(false);
    if (q("[data-ok]")) return closeDialog(true);
    if ((b = q("[data-tab]"))) { dlg.tab = b.getAttribute("data-tab"); closePop(); dlgPaint(true); return; }
    if ((b = q("[data-col]"))) { openPop("path", b, b.getAttribute("data-col")); return; }
    if ((b = q("[data-tplb]"))) { openPop("tpl", b); return; }
    if (q("[data-add]")) { var lv = JSON.parse(JSON.stringify(fibLevels(d))); lv.push({ r: 5, on: true }); d.fib = d.fib || {}; d.fib.lv = lv; dlgPaint(); redraw(); return; }
    if (q("[data-lvreset]")) { if (d.fib) delete d.fib.lv; dlgPaint(); redraw(); }
  }
  function onDlgField(e) {
    var f = e.target.getAttribute && e.target.getAttribute("data-f"); if (!f || !dlg) return;
    var d = dlg.d, el = e.target, v = el.type === "checkbox" ? el.checked : el.value;
    if (d.v || classic(d)) dlg.keep = true;
    if (/%$/.test(f)) { d[f.slice(0, -1)] = +v / 100; redraw(); return; }
    if (/\.time$/.test(f)) { var ms = Date.parse(v + "Z"); if (isFinite(ms)) setPath(d, f, Math.round(ms / 1000)); redraw(); return; }
    if (/^vis\./.test(f)) {
      var u = f.split(".")[1], lim = UNITS.filter(function (x) { return x[0] === u; })[0][2], i = +f.split(".")[2];
      d.vis = d.vis || {}; var r = d.vis[u] || [true, 1, lim]; r[i] = i ? Math.max(1, Math.round(+v || 1)) : v; d.vis[u] = r; redraw(); return;
    }
    if (el.type === "number" || el.type === "range") { if (v === "" || !isFinite(+v)) return; v = +v; }
    if (f === "w") v = +v;
    setPath(d, f, f === "fib.hl" && !v ? null : v);
    redraw();
  }

  /* ---------------- the rail, its lists, the magnet, favourites, the phone sheet ---------------- */
  function setMagnet(m) { lsSet("jh-dp-magnet", m); toast(["Magnet off", "Magnet: weak", "Magnet: strong"][m]); dressRail(); }
  function iconOf(id) {
    var K = root.JHDrawKit && root.JHDrawKit.ICONS, i, s = root.JHChartRailkit && root.JHChartRailkit.iconFor && root.JHChartRailkit.iconFor(id);
    if (s) return s;
    for (i = 0; i < NEW_TOOLS.length; i++) if (NEW_TOOLS[i][1] === id) return svgi(NEW_TOOLS[i][5]);
    var Q = root.JHChartQuickbar && root.JHChartQuickbar.TOOLS, t = Q && Q.filter(function (q) { return q[0] === id; })[0];
    return (K && (K[t && t[2]] || K[id])) || svgi('<circle cx="9" cy="9" r="4"/>');
  }
  function favs() { var Q = root.JHChartQuickbar; return Q && Q.favs ? Q.favs() : []; }
  function toggleFav(id) { var Q = root.JHChartQuickbar; if (!Q || !Q.favs) return false; var a = Q.favs(), i = a.indexOf(id); if (i >= 0) a.splice(i, 1); else a.push(id); Q.setFavs(a); paintFavs(); return i < 0; }
  // the engine's groups, put in the new order; its rail, lists and keys keep running on them
  function regroup() {
    var G = C.groups(), K = root.JHDrawKit && root.JHDrawKit.ICONS, Q = root.JHChartQuickbar && root.JHChartQuickbar.TOOLS, flat = [];
    NEW_TOOLS.forEach(function (n) {
      if (K && !K[n[4]]) K[n[4]] = svgi(n[5]);
      if (Q && !Q.some(function (t) { return t[0] === n[1]; })) Q.push([n[1], n[3], n[4]]);
    });
    G.forEach(function (g) { flat = flat.concat(g.tools); });
    var out = railGroups(flat);
    G.length = 0; out.forEach(function (g) { G.push(g); });
    try { C.rail(); } catch (e) {}
  }
  function dressRail() {
    var rail = doc.getElementById("rail"); if (!rail || !C) return;
    var m = doc.getElementById("mag"), mm = magnet(), K = (root.JHDrawKit && root.JHDrawKit.ICONS) || {};
    if (m) {
      m.classList.toggle("on", mm > 0);
      var t = ["Magnet off", "Magnet: weak", "Magnet: strong"][mm] + " (right click lists the three)";
      if (m.title !== t) { m.title = t; m.setAttribute("aria-label", t); }
      if (K.magnet && m.getAttribute("data-dpm") !== String(mm)) { m.setAttribute("data-dpm", String(mm)); m.setAttribute("data-rk", mm === 2 ? "mplus" : "magnet"); m.innerHTML = mm === 2 && K.mplus ? K.mplus : K.magnet; }
    }
    if (!doc.getElementById("jhdp-favb")) {
      var ob = doc.getElementById("objb"), b = doc.createElement("button");
      b.id = "jhdp-favb"; b.type = "button"; b.className = "gbtn" + (lsGet("jh-dp-favbar", false) ? " on" : ""); b.title = "Favourites bar: the tools you pinned"; b.setAttribute("aria-label", b.title); b.innerHTML = '<svg width="18" height="18" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linejoin="round"><path d="M10 3l2.2 4.5 5 .7-3.6 3.5.9 4.9L10 14.3l-4.5 2.3.9-4.9L2.8 8.2l5-.7z"/></svg>';
      b.onclick = function (e) { e.stopPropagation(); lsSet("jh-dp-favbar", !lsGet("jh-dp-favbar", false)); b.classList.toggle("on", !!lsGet("jh-dp-favbar", false)); paintFavs(); };
      if (ob && ob.parentNode === rail) rail.insertBefore(b, ob); else rail.appendChild(b);
    }
  }
  // headings and keys in a group's list
  function dressFly() {
    var fly = doc.getElementById("fly"); if (!fly || !C) return;
    var lab = fly.querySelector(".lab"); if (!lab || lab.getAttribute("data-dp")) return;
    var g = C.groups().filter(function (x) { return x.n === lab.textContent; })[0]; if (!g || !g.sec) return;
    lab.setAttribute("data-dp", "1"); lab.textContent = g.sec[0][0];
    g.sec.forEach(function (s, i) {
      if (!i) return;
      var b = fly.querySelector('button[data-t="' + s[1][0] + '"]'); if (!b) return;
      var h = doc.createElement("div"); h.className = "lab sec"; h.textContent = s[0]; fly.insertBefore(h, b);
    });
    fly.querySelectorAll("button[data-t]").forEach(function (b) {
      var key = KEYS[b.getAttribute("data-t")]; if (!key) return;
      var k = doc.createElement("kbd"); k.textContent = key;
      var st = b.querySelector(".st"); if (st) b.insertBefore(k, st); else b.appendChild(k);
    });
    // a long list near the bottom of the screen moves up instead of running off it
    var r = fly.getBoundingClientRect(); if (r.bottom > root.innerHeight - 8) fly.style.top = Math.max(8, root.innerHeight - 8 - r.height) + "px";
  }
  function onRail(e) {
    var m = e.target.closest && e.target.closest("#mag"); if (!m) return;
    e.stopPropagation(); e.preventDefault();
    if (e.type === "contextmenu") openPop("magnet", m); else setMagnet((magnet() + 1) % 3);
  }
  // the pinned tools on a small bar that can be moved anywhere on the chart
  function paintFavs() {
    var on = !!lsGet("jh-dp-favbar", false), f = favs();
    if (!on) { if (favBar) { favBar.remove(); favBar = null; } return; }
    if (!favBar) {
      favBar = doc.createElement("div"); favBar.id = "jhdp-fav"; favBar.setAttribute("role", "toolbar"); favBar.setAttribute("aria-label", "Favourite drawing tools");
      doc.body.appendChild(favBar);
      favBar.addEventListener("click", function (e) { var b = e.target.closest("[data-ft]"); if (b) { C.setTool(b.getAttribute("data-ft")); } });
      favBar.addEventListener("pointerdown", function (e) {
        e.stopPropagation(); if (!e.target.closest(".grip")) return; e.preventDefault();
        var r = favBar.getBoundingClientRect(), ox = e.clientX - r.left, oy = e.clientY - r.top;
        function mv(ev) { var at = [Math.max(2, Math.min(root.innerWidth - r.width - 2, ev.clientX - ox)), Math.max(2, Math.min(root.innerHeight - r.height - 2, ev.clientY - oy))]; favBar.style.left = at[0] + "px"; favBar.style.top = at[1] + "px"; favBar.__at = at; }
        function up() { root.removeEventListener("pointermove", mv, true); root.removeEventListener("pointerup", up, true); if (favBar && favBar.__at) lsSet("jh-dp-favat", favBar.__at); }
        root.addEventListener("pointermove", mv, true); root.addEventListener("pointerup", up, true);
      });
    }
    var cur = ""; try { cur = C.tool(); } catch (e) {}
    favBar.className = dark() ? "" : "lt";
    favBar.innerHTML = '<span class="grip" title="Move this bar">' + ICO.grip + "</span>" + (f.length ? f.map(function (id) { return '<button type="button" data-ft="' + id + '" class="' + (cur === id ? "on" : "") + '" title="' + esc(nameOf(id)) + '" aria-label="' + esc(nameOf(id)) + '">' + iconOf(id) + "</button>"; }).join("") : '<span class="nt">Pin tools from a group’s list</span>');
    var r = chartEl.getBoundingClientRect(), at = lsGet("jh-dp-favat", null) || [r.left + Math.max(8, r.width / 2 - 200), r.top + 44];
    favBar.style.left = Math.max(2, Math.min(root.innerWidth - 60, at[0])) + "px"; favBar.style.top = Math.max(2, Math.min(root.innerHeight - 44, at[1])) + "px";
  }
  /* phone: every tool in one sheet, four to a row, opened from the pencil tab */
  function closeSheet() { if (!sheet) return; var s = sheet; sheet = null; if (s.parentNode) s.parentNode.removeChild(s); }
  function openSheet() {
    closePop(); if (sheet) { closeSheet(); return; }
    var o = opts(), cur = C.tool(), f = favs(), tile = function (id, star) {
      return '<div class="ti' + (cur === id ? " on" : "") + '"><button type="button" class="tb" data-t="' + id + '">' + iconOf(id) + "<span>" + esc(nameOf(id)) + "</span></button>" + (star ? '<button type="button" class="stb' + (f.indexOf(id) >= 0 ? " on" : "") + '" data-fav="' + id + '" aria-label="Pin ' + esc(nameOf(id)) + '">' + ICO.star + "</button>" : "") + "</div>";
    }, opt = function (a, l, on) { return '<button type="button" class="op1' + (on ? " on" : "") + '" data-o="' + a + '">' + l + "</button>"; };
    var tools = {}; C.groups().forEach(function (g) { g.tools.forEach(function (t) { tools[t[0]] = 1; }); });
    sheet = doc.createElement("div"); sheet.id = "jhdp-sheet"; if (!dark()) sheet.className = "lt";
    sheet.innerHTML = '<div class="sx" role="dialog" aria-label="Drawing tools"><div class="hb"></div><div class="sh1"><b>Drawing tools</b><button type="button" data-o="x" aria-label="Close">' + ICO.x + '</button></div><div class="sb">' +
      (C.act ? "" : '<button type="button" class="wide1" data-o="side">' + (doc.documentElement.classList.contains("jhrk-tools") ? "Hide the side bar and the ranges row" : "Show the side bar and the ranges row") + "</button>") +
      (f.length ? "<h4>Favourites</h4><div class=\"gr\">" + f.filter(function (id) { return tools[id]; }).map(function (id) { return tile(id, true); }).join("") + "</div>" : "") +
      C.groups().map(function (g) { return (g.sec || [[g.n, g.tools.map(function (t) { return t[0]; })]]).map(function (s) { return "<h4>" + s[0] + '</h4><div class="gr">' + s[1].map(function (id) { return tile(id, g.id !== "cur" && g.id !== "zm"); }).join("") + "</div>"; }).join(""); }).join("") +
      '<h4>Options</h4><div class="ops">' + opt("undo", "Undo") + opt("redo", "Redo") + opt("mag", ["Magnet off", "Magnet weak", "Magnet strong"][magnet()], magnet() > 0) + opt("stay", "Stay in drawing", o.stay) + opt("lock", "Lock all", o.lock) + opt("hide", "Hide drawings", o.hide) + (C.act ? "" : opt("objb", "Object tree")) + opt("clr", "Remove drawings") + "</div></div></div>";
    doc.body.appendChild(sheet);
    sheet.addEventListener("click", function (e) {
      var q = function (s) { return e.target.closest ? e.target.closest(s) : null; }, b;
      if (e.target === sheet) return closeSheet();
      if ((b = q("[data-fav]"))) { b.classList.toggle("on", toggleFav(b.getAttribute("data-fav"))); return; }
      if ((b = q("[data-t]"))) { var id = b.getAttribute("data-t"); closeSheet(); C.sel(null); C.setTool(id); tick(); return; }
      if ((b = q("[data-o]"))) {
        var a = b.getAttribute("data-o");
        if (a === "x") return closeSheet();
        if (a === "side") { var h = doc.documentElement; h.classList.toggle("jhrk-tools"); closeSheet(); try { root.dispatchEvent(new Event("resize")); } catch (er) {} return; }
        if (a === "mag") { setMagnet((magnet() + 1) % 3); b.textContent = ["Magnet off", "Magnet weak", "Magnet strong"][magnet()]; b.classList.toggle("on", magnet() > 0); return; }
        if (a === "undo" || a === "redo") { try { C[a](); } catch (er) {} return; }
        if (C.act) C.act(a); else { var eb = doc.getElementById(a); if (eb) eb.click(); }
        if (a === "stay" || a === "lock" || a === "hide") { b.classList.toggle("on", !!opts()[a]); return; }
        closeSheet();
      }
    });
  }
  // while a tool is in hand on a phone, one button ends it
  var doneB = null;
  function doneBtn() {
    var show = !!C && docked() && isOwnTool() && !editor;
    if (!show) { if (doneB) doneB.style.display = "none"; return; }
    if (!doneB) {
      doneB = doc.createElement("button"); doneB.id = "jhdp-done"; doneB.type = "button"; doneB.textContent = "Done"; doneB.setAttribute("aria-label", "Done drawing");
      doneB.addEventListener("click", function () { if (place && MANY[place.kind] && place.pts.length > 1) commit(); cancelPlace(); C.setTool("cursor"); tick(); redraw(); });
      doc.body.appendChild(doneB);
    }
    var r = chartEl.getBoundingClientRect();
    doneB.style.display = "block"; doneB.style.left = Math.round(r.left + plotW(r.width) - 78) + "px"; doneB.style.top = Math.round(Math.min(r.bottom, root.innerHeight) - 84) + "px";
  }

  /* ---------------- trend line alerts ---------------- */
  function checkLineAlerts() {
    if (!C) return;
    var B = bars(); if (!B.length) return;
    var last = B[B.length - 1], changed = false;
    (C.drawings() || []).forEach(function (d) {
      if (!d.xalert || !LINEISH[d.kind] || !d.points || d.points.length < 2) return;
      var a = P(d.points[0]), b = P(d.points[1]), xl = tToX(last.time), yc = pToY(last.close);
      if (!a || !b || xl == null || yc == null || a.x === b.x) return;
      var ext = d.ext != null ? d.ext : (d.kind === "ray" ? "right" : d.kind === "extended" ? "both" : "none"), lo = Math.min(a.x, b.x), hi = Math.max(a.x, b.x);
      if ((xl < lo && ext !== "left" && ext !== "both") || (xl > hi && ext !== "right" && ext !== "both")) return;
      var yl = lineAt(a, b, xl), side = yc < yl ? 1 : -1; // screen y: smaller = higher price
      if (d.xside != null && d.xside !== side) {
        var lv = yToP(yl), msg = (opts().symbol || "") + " crossed your trend line " + (side > 0 ? "upward" : "downward") + " at " + fmtP(last.close) + (lv != null ? " (line " + fmtP(lv) + ")" : "");
        toast(msg);
        try { if (root.Notification && Notification.permission === "granted") new Notification("JustHodl chart", { body: msg }); } catch (e) {}
        d.xfired = Date.now();
      }
      if (d.xside !== side) { d.xside = side; changed = true; }
    });
    if (changed) save();
  }

  /* ---------------- setup ---------------- */
  function css() {
    if (doc.getElementById("jhdp-css")) return;
    var st = doc.createElement("style"), BG = "#0d1117", LN = "#262c36", IN = "#151b23", TX = "#d7dce3", MU = "#8b95a3", F = SANS;
    var P0 = "#jhdp-bar,#jhdp-pop,#jhdp-dlg .dx,#jhdp-fav";
    st.id = "jhdp-css";
    st.textContent =
      "#props{display:none!important}.jg{filter:var(--jg)}" +
      ".jhdp-tool,.jhdp-tool *{cursor:crosshair!important}.jhdp-tool{touch-action:none}" +
      ".jhdp-grab *{cursor:move!important}.jhdp-handle *{cursor:pointer!important}" +
      P0 + "{background:" + BG + ";border:1px solid " + LN + ";border-radius:10px;box-shadow:0 10px 30px rgba(0,0,0,.6);color:" + TX + ";font:13px " + F + ";user-select:none;-webkit-user-select:none}" +
      "#jhdp-bar button,#jhdp-pop button,#jhdp-dlg button,#jhdp-fav button,#jhdp-sheet button{all:unset;box-sizing:border-box;cursor:pointer;-webkit-tap-highlight-color:transparent}" +
      "#jhdp-bar button:focus-visible,#jhdp-pop button:focus-visible,#jhdp-dlg button:focus-visible,#jhdp-fav button:focus-visible,#jhdp-sheet button:focus-visible{outline:2px solid " + ACC + ";outline-offset:-2px}" +
      // the bar
      "#jhdp-bar{position:fixed;z-index:60;display:none;align-items:center;gap:1px;height:40px;padding:0 4px;box-sizing:border-box;white-space:nowrap}" +
      "#jhdp-bar button{min-width:30px;height:32px;padding:0 5px;display:inline-flex;align-items:center;justify-content:center;gap:4px;border-radius:7px;color:" + TX + "}" +
      "#jhdp-bar button:hover{background:#1c232d;color:#fff}#jhdp-bar button.on{background:rgba(247,147,26,.16);color:" + ACC + "}" +
      "#jhdp-bar .grip,#jhdp-fav .grip{display:inline-flex;align-items:center;justify-content:center;width:18px;height:32px;color:#56606e;cursor:grab;touch-action:none}" +
      "#jhdp-bar .sep{width:1px;height:20px;background:" + LN + ";margin:0 4px;flex:none}" +
      "#jhdp-bar .uc{position:relative;display:inline-flex;padding-bottom:4px}#jhdp-bar .uc i{position:absolute;left:2px;right:2px;bottom:0;height:3px;border-radius:2px}" +
      "#jhdp-bar .em{font-size:17px}#jhdp-bar input[data-tsz]{width:44px;height:26px;box-sizing:border-box;text-align:center;background:" + IN + ";border:1px solid " + LN + ";border-radius:6px;color:" + TX + ";font:13px " + F + ";-moz-appearance:textfield}" +
      "#jhdp-bar input::-webkit-inner-spin-button{display:none}" +
      "#jhdp-bar.dock{height:52px;gap:0;overflow-x:auto;scrollbar-width:none;justify-content:flex-start;padding:0 6px}#jhdp-bar.dock::-webkit-scrollbar{display:none}#jhdp-bar.dock button{min-width:42px;height:44px;flex:none}#jhdp-bar.dock .mo{position:sticky;right:-6px;margin-left:auto;background:" + BG + "}#jhdp-bar.dock.lt .mo{background:#fff}" +
      "body:has(#jhdp-dlg) #jhpai-fab,body:has(#jhdp-sheet) #jhpai-fab{display:none}" +                   // that button sat on the window's Cancel and Ok
      "html.jhdp-draw #toast,html.jhdp-draw #jhwl-toast,html.jhdp-draw #jhdk-toast{pointer-events:none!important}html.jhdp-docked #toast,html.jhdp-docked #jhdk-toast{bottom:104px!important}html.jhdp-placing #legend,html.jhdp-placing #legend *{pointer-events:none!important}@media(max-width:720px){html.jhdp-draw .jhb-box *{pointer-events:none!important}html.jhdp-draw #legend,html.jhdp-draw #legend *,html.jhdp-draw .jhfu-u,html.jhdp-draw .jhfu-q,html.jhdp-draw .jhfu-f,html.jhdp-draw .jhfu-u *,html.jhdp-draw .jhfu-q *,html.jhdp-draw .jhfu-f *{pointer-events:none!important}html.jhdp-draw #toast,html.jhdp-draw #jhdk-toast{bottom:104px!important}html.jhdp-draw #legend,html.jhdp-docked #legend{opacity:.3}html.jhdp-docked #legend,html.jhdp-docked #legend *{pointer-events:none!important}html.jhdp-docked .jhfu-u,html.jhdp-docked .jhfu-q,html.jhdp-docked .jhfu-f,html.jhdp-docked .jhfu-u *,html.jhdp-docked .jhfu-q *,html.jhdp-docked .jhfu-f *,html.jhdp-docked .jhb-box *{pointer-events:none!important}html.jhdp-draw [id^=tv-container] .jhfu-q,html.jhdp-docked [id^=tv-container] .jhfu-q,html.jhdp-draw [id^=tv-container] .jhfu-f,html.jhdp-docked [id^=tv-container] .jhfu-f{opacity:.3}}" +
      // menus
      "#jhdp-pop{position:fixed;z-index:10020;padding:6px;min-width:150px;max-height:80vh;overflow:auto;box-sizing:border-box}" +
      "#jhdp-pop .row{display:flex;align-items:center;gap:10px;width:100%;min-height:32px;padding:0 10px;border-radius:7px;color:" + TX + "}#jhdp-pop .row:hover{background:#1c232d;color:#fff}#jhdp-pop .row.on{color:" + ACC + ";background:rgba(247,147,26,.12)}" +
      "#jhdp-pop kbd,#fly kbd{margin-left:auto;padding-left:18px;font:11px " + F + ";color:" + MU + ";background:none;border:0;box-shadow:none}" +
      "#jhdp-pop .ln{height:1px;background:" + LN + ";margin:5px 4px}#jhdp-pop .hd{padding:5px 10px 6px;font-size:11px;letter-spacing:.06em;text-transform:uppercase;color:" + MU + "}" +
      "#jhdp-pop.p-color,#jhdp-pop.p-fill,#jhdp-pop.p-path{padding:12px;width:262px}" +
      "#jhdp-pop .grid{display:grid;grid-template-columns:repeat(10,1fr);gap:5px}#jhdp-pop .grid i{aspect-ratio:1;border-radius:4px;cursor:pointer;box-shadow:inset 0 0 0 1px rgba(255,255,255,.1)}#jhdp-pop .grid i:hover{transform:scale(1.14)}#jhdp-pop .grid i.on{box-shadow:0 0 0 2px " + BG + ",0 0 0 4px " + ACC + "}" +
      "#jhdp-pop .any{display:flex;align-items:center;gap:10px;margin-top:12px;cursor:pointer;color:" + TX + "}#jhdp-pop .any input{width:30px;height:24px;padding:0;border:1px solid " + LN + ";border-radius:6px;background:none;cursor:pointer}" +
      "#jhdp-pop .op{display:flex;align-items:center;gap:10px;margin-top:12px;color:" + MU + "}#jhdp-pop .op input{flex:1;min-width:0}#jhdp-pop .op b{width:40px;text-align:right;font-weight:500;color:" + TX + "}" +
      "#jhdp-pop input[type=range],#jhdp-dlg input[type=range]{accent-color:" + ACC + "}#jhdp-pop input[type=checkbox],#jhdp-dlg input[type=checkbox]{accent-color:" + ACC + ";width:16px;height:16px;margin:0}" +
      "#jhdp-pop.p-levels{width:250px}#jhdp-pop .chips{display:flex;flex-wrap:wrap;gap:5px;padding:2px 8px 8px}#jhdp-pop .chips button{min-width:44px;height:28px;padding:0 6px;text-align:center;border-radius:6px;background:" + IN + ";color:" + MU + ";font:12px " + MONO + "}#jhdp-pop .chips button.on{background:rgba(247,147,26,.18);color:" + ACC + "}" +
      "#jhdp-pop .ems{display:grid;grid-template-columns:repeat(8,34px);gap:2px}#jhdp-pop .ems button{width:34px;height:34px;text-align:center;font-size:20px;line-height:34px;border-radius:7px}#jhdp-pop .ems button:hover{background:#1c232d}" +
      "#jhdp-pop .f{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:4px 10px}#jhdp-pop .f input,#jhdp-pop .sv input{width:120px;height:30px;box-sizing:border-box;padding:0 8px;background:" + IN + ";border:1px solid " + LN + ";border-radius:7px;color:" + TX + ";font:13px " + F + "}" +
      "#jhdp-pop .res{margin:6px 10px;padding:8px 10px;border-radius:8px;background:" + IN + "}#jhdp-pop .res div{display:flex;justify-content:space-between;gap:16px;line-height:22px;color:" + MU + "}#jhdp-pop .res b{font:500 13px " + MONO + ";color:" + TX + "}" +
      "#jhdp-pop .ck{display:flex;align-items:center;gap:8px;padding:6px 10px;cursor:pointer}#jhdp-pop .sv{display:flex;gap:6px;padding:4px 6px}#jhdp-pop .sv input{flex:1;width:150px}#jhdp-pop .sv button{height:30px;padding:0 12px;border-radius:7px;background:" + ACC + ";color:#111;font-weight:600;display:inline-flex;align-items:center}" +
      "#jhdp-pop .tp{display:flex;align-items:center}#jhdp-pop .tp .tx{padding:4px;color:" + MU + ";display:inline-flex}#jhdp-pop .tp .tx svg{width:14px;height:14px}" +
      // settings
      "#jhdp-dlg{position:fixed;inset:0;z-index:10010;display:flex;align-items:center;justify-content:center;background:rgba(0,0,0,.28)}#jhdp-dlg .dx{width:540px;max-width:calc(100vw - 16px);max-height:calc(100vh - 32px);display:flex;flex-direction:column;box-sizing:border-box}" +
      "#jhdp-dlg .dh{display:flex;align-items:center;justify-content:space-between;padding:14px 18px 6px;cursor:move;touch-action:none}#jhdp-dlg .dh b{font-size:17px;font-weight:600;color:#fff}#jhdp-dlg .dh button{padding:4px;border-radius:7px;color:" + MU + ";display:inline-flex}#jhdp-dlg .dh button:hover{color:#fff;background:#1c232d}" +
      "#jhdp-dlg .dt{display:flex;gap:20px;padding:0 18px;border-bottom:1px solid " + LN + ";overflow-x:auto;flex:none}#jhdp-dlg .dt button{padding:9px 0;color:" + MU + ";border-bottom:2px solid transparent}#jhdp-dlg .dt button.on{color:" + ACC + ";border-color:" + ACC + "}" +
      "#jhdp-dlg .db{padding:14px 18px;overflow:auto;flex:1;min-height:150px}#jhdp-dlg .fr{display:flex;align-items:center;gap:12px;min-height:40px}#jhdp-dlg .lb{width:112px;flex:none;color:" + MU + "}#jhdp-dlg .fb{display:flex;flex-wrap:wrap;align-items:center;gap:8px 12px;flex:1}" +
      "#jhdp-dlg select,#jhdp-dlg input[type=number],#jhdp-dlg input[type=datetime-local]{height:32px;box-sizing:border-box;padding:0 8px;background:" + IN + ";border:1px solid " + LN + ";border-radius:7px;color:" + TX + ";font:13px " + F + ";color-scheme:dark}#jhdp-dlg input[type=number]{width:104px}#jhdp-dlg textarea{width:100%;box-sizing:border-box;padding:9px 10px;background:" + IN + ";border:1px solid " + LN + ";border-radius:8px;color:" + TX + ";font:14px " + F + ";resize:vertical;margin-bottom:8px}" +
      "#jhdp-dlg select:focus,#jhdp-dlg input:focus,#jhdp-dlg textarea:focus,#jhdp-pop input:focus{outline:none;border-color:" + ACC + "}" +
      "#jhdp-dlg .swb{padding:3px;border:1px solid " + LN + ";border-radius:7px;display:inline-flex}#jhdp-dlg .swb i{width:28px;height:24px;border-radius:5px;display:block}" +
      "#jhdp-dlg .ck{display:inline-flex;align-items:center;gap:7px;cursor:pointer}#jhdp-dlg .sh{margin:12px 0 6px;font-size:11px;letter-spacing:.06em;text-transform:uppercase;color:" + MU + "}#jhdp-dlg .lvs{display:grid;grid-template-columns:1fr 1fr;gap:6px 18px}#jhdp-dlg .lv{display:flex;align-items:center;gap:8px}#jhdp-dlg .lv input[type=number]{width:auto;flex:1;min-width:0}" +
      "#jhdp-dlg .act{margin:8px 0 4px;gap:18px}#jhdp-dlg .lk{color:" + ACC + "}#jhdp-dlg .nt{color:" + MU + ";margin:4px 0 8px}#jhdp-dlg .vs .ck{width:112px;flex:none}#jhdp-dlg .vs span{color:" + MU + "}#jhdp-dlg .vs .ck span{color:" + TX + "}" +
      "#jhdp-dlg .df{display:flex;align-items:center;gap:8px;padding:12px 18px;border-top:1px solid " + LN + "}#jhdp-dlg .df>span{flex:1}#jhdp-dlg .df button{height:34px;padding:0 16px;border:1px solid " + LN + ";border-radius:8px;display:inline-flex;align-items:center;gap:6px}#jhdp-dlg .df button:hover{background:#1c232d}#jhdp-dlg .df .ok{background:" + ACC + ";border-color:" + ACC + ";color:#111;font-weight:600}#jhdp-dlg .df .ok:hover{background:#ffab40}" +
      // text typed on the chart
      "#jhdp-text{position:fixed;z-index:59;box-sizing:border-box;padding:3px 4px;margin:0;background:transparent;border:1px dashed;border-radius:3px;outline:none;resize:none;overflow:hidden;white-space:pre}#jhdp-text::placeholder{color:#7d8794}" +
      // favourites
      "#jhdp-fav{position:fixed;z-index:58;display:flex;align-items:center;gap:1px;padding:3px;max-width:calc(100vw - 8px);overflow-x:auto;scrollbar-width:none}#jhdp-fav button{width:34px;height:34px;display:inline-flex;align-items:center;justify-content:center;border-radius:7px;color:" + TX + ";flex:none}#jhdp-fav button:hover{background:#1c232d}#jhdp-fav button.on{background:rgba(247,147,26,.16);color:" + ACC + "}#jhdp-fav .nt{padding:0 10px;color:" + MU + "}" +
      // rail and lists
      "@media(min-width:721px){#rail.rail{width:52px;flex-basis:52px}#rail.rail .gbtn{width:40px;height:36px}#rail.rail .gbtn svg{width:20px;height:20px}}" +
      "html:not([data-theme=light]) #rail.rail .gbtn.on{color:" + ACC + ";background:rgba(247,147,26,.16)}" +
      "#fly{min-width:258px;padding:6px!important;max-height:calc(100vh - 16px)!important;border-radius:10px!important}#fly .lab{padding:8px 10px 6px!important;font:11px " + F + "!important;letter-spacing:.06em!important;text-transform:uppercase;color:" + MU + "!important}#fly .lab.sec{border-top:1px solid " + LN + ";margin-top:5px}" +
      "#fly button[data-rk]{min-height:32px;padding:0 10px!important;border-radius:7px;font:13px " + F + "!important}#fly button[data-rk] kbd+.st{margin-left:0}" +
      "html:not([data-theme=light]) #fly{background:" + BG + ";border-color:" + LN + "}html:not([data-theme=light]) #fly button[data-rk]{color:" + TX + "}html:not([data-theme=light]) #fly button[data-rk]:hover{background:#1c232d!important;color:#fff}html:not([data-theme=light]) #fly button[data-rk].on{background:rgba(247,147,26,.14);color:" + ACC + "}#fly button[data-rk].on .i{color:" + ACC + "!important}" +
      // phone
      "#jhdp-done{position:fixed;z-index:57;width:68px;height:44px;border:1px solid " + ACC + ";border-radius:9px;background:rgba(13,17,23,.92);color:" + ACC + ";font:600 14px " + F + "}" +
      "#jhdp-sheet{position:fixed;inset:0;z-index:10000;background:rgba(0,0,0,.5);display:flex;align-items:flex-end}#jhdp-sheet .sx{width:100%;max-height:66vh;height:66vh;display:flex;flex-direction:column;background:#11161d;border-radius:16px 16px 0 0;color:" + TX + ";font:13px " + F + ";padding:0 12px;box-sizing:border-box}" +
      "#jhdp-sheet .hb{width:36px;height:4px;border-radius:2px;background:#4a5361;margin:9px auto 4px}#jhdp-sheet .sh1{display:flex;align-items:center;justify-content:space-between;padding:8px 4px 10px}#jhdp-sheet .sh1 b{font-size:16px;font-weight:600}#jhdp-sheet .sh1 button{padding:6px}" +
      "#jhdp-sheet .sb{overflow:auto;flex:1;padding-bottom:22px;-webkit-overflow-scrolling:touch}#jhdp-sheet .wide1{display:block;width:100%;padding:12px;border-radius:8px;background:rgba(247,147,26,.14);color:" + ACC + ";font-weight:600}" +
      "#jhdp-sheet h4{margin:14px 4px 7px;font:12px " + F + ";letter-spacing:.06em;text-transform:uppercase;color:" + MU + "}#jhdp-sheet .gr{display:grid;grid-template-columns:repeat(4,1fr);gap:6px}#jhdp-sheet .ti{position:relative;border-radius:8px;background:#1a212b}#jhdp-sheet .ti.on{background:rgba(247,147,26,.2);color:" + ACC + "}" +
      "#jhdp-sheet .tb{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:5px;width:100%;min-height:60px;padding:8px 2px 6px;text-align:center;font-size:11px;line-height:13px}#jhdp-sheet .stb{position:absolute;right:1px;top:1px;padding:5px;color:#586374}#jhdp-sheet .stb svg{width:14px;height:14px}#jhdp-sheet .stb.on{color:" + ACC + "}#jhdp-sheet .stb.on svg{fill:currentColor}" +
      "#jhdp-sheet .ops{display:grid;grid-template-columns:1fr 1fr;gap:6px}#jhdp-sheet .op1{padding:12px;border-radius:8px;background:#1a212b;text-align:center}#jhdp-sheet .op1.on{background:rgba(247,147,26,.2);color:" + ACC + "}" +
      "@media(max-width:720px){#jhdp-dlg{align-items:flex-end}#jhdp-dlg .dx{width:100%;max-width:100%;max-height:82vh;border-radius:16px 16px 0 0}#jhdp-dlg .lb,#jhdp-dlg .vs .ck{width:92px}#jhdp-dlg select,#jhdp-dlg input,#jhdp-dlg textarea,#jhdp-pop input,#jhdp-text{font-size:16px}#jhdp-pop .row{min-height:40px}}" +
      // light theme
      "#jhdp-bar.lt,#jhdp-pop.lt,#jhdp-dlg.lt .dx,#jhdp-fav.lt,#jhdp-sheet.lt .sx{background:#fff;border-color:#d9dee6;color:#1b2230;box-shadow:0 8px 24px rgba(20,30,50,.2)}#jhdp-bar.lt button,#jhdp-pop.lt .row,#jhdp-fav.lt button,#jhdp-pop.lt .any,#jhdp-pop.lt .res b,#jhdp-pop.lt .op b,#jhdp-dlg.lt .vs .ck span{color:#1b2230}#jhdp-dlg.lt .dh b{color:#111}" +
      "#jhdp-bar.lt button:hover,#jhdp-pop.lt .row:hover,#jhdp-fav.lt button:hover,#jhdp-dlg.lt .df button:hover,#jhdp-pop.lt .ems button:hover{background:#eef1f5;color:#111}#jhdp-bar.lt button.on,#jhdp-pop.lt .row.on{color:#b86200}#jhdp-pop.lt input,#jhdp-dlg.lt select,#jhdp-dlg.lt input,#jhdp-dlg.lt textarea,#jhdp-bar.lt input,#jhdp-pop.lt .res,#jhdp-pop.lt .chips button{background:#f4f6f9;border-color:#d9dee6;color:#1b2230;color-scheme:light}" +
      "#jhdp-bar.lt .sep,#jhdp-pop.lt .ln{background:#d9dee6}#jhdp-sheet.lt .ti,#jhdp-sheet.lt .op1{background:#eef1f5}#jhdp-dlg.lt .df .ok{color:#111;background:" + ACC + "}";
    (doc.head || doc.documentElement).appendChild(st);
  }
  var lastTool = "";
  function tick() {
    if (!C || !chartEl) return;
    if (C.el) { var now = C.el(); if (now && now !== chartEl) bindEl(now); }
    var t = ""; try { t = C.tool(); } catch (e) {}
    if (t !== lastTool) {
      lastTool = t;
      chartEl.classList.toggle("jhdp-tool", !!OWN[t]);
      doc.documentElement.classList.toggle("jhdp-draw", !!OWN[t]);                          // the chart's own buttons don't take a press meant for a drawing
      if (place && place.kind !== t) cancelPlace();
      if (OWN[t]) { hoverId = null; if (C.sel() && !editor) C.sel(null); } else { snapDot = null; }
      redraw(); paintFavs();
      try { layoutBar(); } catch (e) {}
    }
  }
  function watch(id, fn) { var el = doc.getElementById(id); if (el && root.MutationObserver) new MutationObserver(fn).observe(el, { childList: true }); }
  // the box the chart is drawn in; the second chart makes a new one for every symbol and interval, so the listeners move with it
  var EVS = [["pointerdown", onDown], ["mousedown", onDown], ["touchstart", onDown], ["pointermove", onMove], ["click", onClick], ["dblclick", onDbl], ["contextmenu", onCtx]];
  function onLeave() { if (hoverId && !drag) { hoverId = null; redraw(); } }
  function bindEl(el) {
    if (chartEl) {
      EVS.forEach(function (q) { chartEl.removeEventListener(q[0], q[1], true); });
      chartEl.removeEventListener("pointerleave", onLeave);
      chartEl.classList.remove("jhdp-tool", "jhdp-grab", "jhdp-handle");
      cancelPlace(); drag = null; hoverId = null; Object.keys(geo).forEach(function (k) { delete geo[k]; }); lastTool = ""; barKey = "";
      if (editor) closeEditor(true);
      closePop();
    }
    chartEl = el;
    EVS.forEach(function (q) { el.addEventListener(q[0], q[1], { capture: true, passive: false }); });
    el.addEventListener("pointerleave", onLeave);
  }
  function boot() {
    C = root.jhDrawCore;
    var el = C && (C.el ? C.el() : doc.getElementById("chart"));
    if (!C || !el || !C.chart || !C.chart()) return false;
    css();
    root.jhDrawPaint = onPaint;
    root.jhDrawOverlay = onOverlay;
    root.jhDrawHit = onHit;
    bindEl(el);
    root.addEventListener("pointerup", onUp, true);
    root.addEventListener("pointercancel", function () { if (drag && drag.moved) save(); drag = null; press = null; if (place && FREE[place.kind]) cancelPlace(); redraw(); }, true);
    doc.addEventListener("keydown", onKey, true);
    doc.addEventListener("pointerdown", function (e) {
      if (pop && !(e.target.closest && e.target.closest("#jhdp-pop,#jhdp-bar,#jhdp-dlg"))) closePop();
      if (editor && !(e.target.closest && (e.target.closest("#jhdp-text,#jhdp-bar,#jhdp-pop") || chartEl.contains(e.target)))) closeEditor(true);
    }, true);
    root.addEventListener("resize", function () { closePop(); barKey = ""; try { layoutBar(); } catch (e) {} });
    var rail = doc.getElementById("rail");
    if (rail) { rail.addEventListener("click", onRail, true); rail.addEventListener("contextmenu", onRail, true); }
    regroup();
    watch("rail", function () { setTimeout(dressRail, 0); }); watch("fly", function () { setTimeout(dressFly, 0); });
    dressRail(); paintFavs();
    doc.addEventListener("click", function (e) {
      if (!(e.target.closest && e.target.closest("#jhrk-tab"))) return;
      stop(e);
      var h = doc.documentElement;
      if (h.classList.contains("jhrk-tools")) { h.classList.remove("jhrk-tools"); try { root.dispatchEvent(new Event("resize")); } catch (er) {} }
      openSheet();
    }, true);
    setInterval(tick, 120);
    setInterval(checkLineAlerts, 15000);
    try { C.redraw(); } catch (e) {}
    api.ready = true; api.openSheet = openSheet; api.setMagnet = setMagnet; api.magnet = magnet;
    api.openSettings = function (id) { var d = (C.drawings() || []).filter(function (z) { return z.id === id; })[0]; if (d) { C.sel(id); openDialog(d); } };
    api.debug = { geo: geo, setPath: setPath, hitTest: hitTest, tToX: tToX, xToT: xToT, P: P, paint: paint, fresh: fresh, state: function () { return { place: place, drag: !!drag, hover: hoverId, tool: C.tool(), sel: C.sel(), pop: pop && pop.what, dlg: !!dlg, editing: !!editor, sheet: !!sheet, magnet: magnet() }; } };
    return true;
  }
  (function wait(n) {
    if (boot()) return;
    if (n > 600) return;
    setTimeout(function () { wait(n + 1); }, 100);
  })(0);
})(typeof window !== "undefined" ? window : globalThis);
