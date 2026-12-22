/*
 * jh-chart-drawpro.js 1.1.0 (2026-12-17)
 *
 * Main chart drawing tools, rebuilt to work like TradingView (Khalid, Dec 17 18:02-18:04 UTC: "the fib, price range and date range,
 * price and date range, measure tools aren't great and aren't easy to use. Make them like TradingView ... make them in white ...
 * they should be very easy to place on chart. Research how Bloomberg do theirs and add all the missing tools"; "all the current
 * tools you have in my chart aren't easy to use, they aren't professional").
 *
 * What it does, through the engine's small hook layer (window.jhDrawCore, jhDrawPaint, jhDrawOverlay, jhDrawHit):
 *  - places its tools with click, click (or press, drag, release), with a live preview of the real shape, on mouse and touch;
 *  - a weak magnet snaps to a bar's open / high / low / close only when the pointer is close to it (Ctrl or Cmd held = always);
 *  - points can sit in the empty space right of the last bar;
 *  - in cursor mode any drawing can be grabbed by its line or body and moved, or by a handle and reshaped;
 *  - paints in bright colours that read on the near-black chart (white by default, black on the light theme), with bold labels
 *    on dark boxes, TradingView-style range boxes and pills, risk/reward boxes for long and short positions;
 *  - a small toolbar floats above the selected drawing: colour (white first), line width, line style, extend, text, alert,
 *    clone, lock, delete. Trend lines can raise an alert when price crosses them;
 *  - adds the Bloomberg / MetaStock studies the chart lacked: Speed resistance lines, Percent lines, Quadrant lines,
 *    Tirone levels and the Raff regression channel.
 * Tools it does not own (vertical line, freehand, patterns, anchored VWAP, volume profile, arcs, zoom, eraser) stay with the
 * engine; their old blue default is shown in the theme's bright colour too.
 */
(function (root) {
  "use strict";
  var VERSION = "1.1.0";
  var OLD_DEF = "#2962ff";
  var PALETTE = ["#ffffff", "#f6c25a", "#4cc5ab", "#f23645", "#33b5cf", "#f28c28", "#f23645", "#2962ff", "#b9a6f0", "#a9adb7"];
  var FIB_COL = { "0": "#ffffff", "0.236": "#f23645", "0.382": "#f28c28", "0.5": "#f6c25a", "0.618": "#4cc5ab", "0.786": "#33b5cf",
    "1": "#ffffff", "1.272": "#b9a6f0", "1.414": "#b9a6f0", "1.618": "#f23645", "2": "#f28c28", "2.618": "#6a4fd1", "3.618": "#33b5cf", "4.236": "#f6c25a" };
  var FIB_RET = [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1, 1.618, 2.618];
  var FIB_EXT = [0, 0.382, 0.618, 1, 1.272, 1.618, 2, 2.618];
  var FIB_TZ = [0, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89];

  // kinds this module places, paints and hit-tests, with the number of clicks each takes
  var OWN = {
    trend: 2, ray: 2, extended: 2, infoline: 2, angle: 2, arrow: 2, hline: 1, hray: 1, crossline: 1,
    measure: 2, prange: 2, drange: 2, dprange: 2, longpos: 2, shortpos: 2,
    rect: 2, rrect: 2, ellipse: 2, circle: 2, triangle: 3,
    channel: 3, pitchfork: 3, schiff: 3,
    fib: 2, fibext: 3, fibfan: 2, fibtz: 2, fibarc: 2, fibch: 2, gannfan: 2, gannbox: 2,
    text: 1, note: 1, callout: 2, pricelbl: 1, flag: 1, arrowmark: 1, buy: 1, sell: 1,
    speedfan: 2, pctlines: 2, quadrant: 2, tirone: 2, raff: 2
  };
  var LINEISH = { trend: 1, ray: 1, extended: 1, infoline: 1, angle: 1, arrow: 1 };
  var TEXTISH = { text: 1, note: 1, callout: 1 };
  var RANGEISH = { quadrant: 1, tirone: 1, raff: 1 };
  // Bloomberg / MetaStock studies added to the rail: [group, id, glyph, name, icon key, icon svg body]
  var NEW_TOOLS = [
    ["fib", "speedfan", "⟋", "Speed resistance lines", "spdl", '<path d="M2 16L16 3M2 16L16 8M2 16L16 12"/><circle cx="2" cy="16" r="1.3"/>'],
    ["fib", "pctlines", "%", "Percent lines", "pctl", '<path d="M2 3h14M2 6.5h14M2 9h14M2 11.5h14M2 15h14" /><path d="M12 4.5l3 3" stroke-width="1"/>'],
    ["fib", "quadrant", "Q", "Quadrant lines", "quad", '<rect x="2" y="2" width="14" height="14"/><path d="M2 5.5h14M2 9h14M2 12.5h14" stroke-dasharray="2 2"/>'],
    ["fib", "tirone", "T", "Tirone levels", "tir", '<path d="M2 4h14M2 9h14M2 14h14"/><path d="M2 6.5h14" stroke-dasharray="1.5 2"/>'],
    ["ch", "raff", "≡", "Raff regression channel", "raff", '<path d="M2 12L16 4"/><path d="M2 15L16 7M2 9L16 1" stroke-dasharray="2 2"/>']
  ];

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
  function fibPrices(kind, pts) {
    var A = pts[0], B = pts[1], Cp = pts[2];
    if (kind === "fibext") {
      var base = Cp ? Cp.price : A.price, mv = B.price - A.price;
      return FIB_EXT.map(function (r) { return { r: r, price: base + mv * r }; });
    }
    return FIB_RET.map(function (r) { return { r: r, price: B.price + (A.price - B.price) * r }; });
  }
  function change(p0, p1) { var d = p1 - p0; return { d: d, pct: p0 ? d / Math.abs(p0) * 100 : 0 }; }
  function riskReward(entry, target, stop) {
    var rw = Math.abs(target - entry), rk = Math.abs(entry - stop);
    return rk ? rw / rk : 0;
  }
  function medianStep(bars) {
    var n = (bars || []).length, d = [], i;
    for (i = Math.max(1, n - 40); i < n; i++) { var s = bars[i].time - bars[i - 1].time; if (s > 0) d.push(s); }
    if (!d.length) return 86400;
    d.sort(function (a, b) { return a - b; });
    return d[Math.floor(d.length / 2)];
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

  var api = {
    VERSION: VERSION, OWN: OWN, NEW_TOOLS: NEW_TOOLS, PALETTE: PALETTE, FIB_COL: FIB_COL,
    pctLevels: pctLevels, rangeStats: rangeStats, quadrantLevels: quadrantLevels, tironeLevels: tironeLevels,
    raffChannel: raffChannel, speedPrices: speedPrices, fibPrices: fibPrices, change: change, riskReward: riskReward,
    medianStep: medianStep, segDist: segDist, fmtNum: fmtNum, spanText: spanText
  };
  if (typeof module === "object" && module.exports) { module.exports = api; return; }
  root.JHDrawPro = api;

  /* ---------------- browser side ---------------- */
  var doc = root.document;
  var C = null, chartEl = null;
  var geo = {};           // last painted geometry per drawing id, for hit tests
  var place = null;       // {kind, pts:[], need, cur}
  var press = null;       // {x, y, count, moved}
  var drag = null;        // {d, idx, sx, sy, origin, stop, moved}
  var hoverId = null, snapDot = null, swallowClick = 0, swallowDown = false, rafOn = false, bar = null, palOpen = false, editor = null;
  var coarse = false;
  try { coarse = root.matchMedia && root.matchMedia("(pointer:coarse)").matches; } catch (e) {}

  function esc(s) { return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;"); }
  function opts() { try { return C.opts() || {}; } catch (e) { return {}; } }
  function dark() { return opts().dark !== false; }
  function themeDef() { return dark() ? "#ffffff" : "#15181f"; }
  function colOf(d) {
    var c = d.color;
    if (!c) return themeDef();
    var lc = String(c).toLowerCase();
    if (!d.cpick && (lc === OLD_DEF || lc === "#ffffff" || lc === "#15181f" || lc === "#c8cbd3")) return themeDef();
    return c;
  }
  function wOf(d) { return d.wpick ? (+d.w || 2) : 2; }
  // fib and level colours: the white ones turn black on the light theme
  function lvCol(col) { return (!dark() && String(col).toLowerCase() === "#ffffff") ? themeDef() : col; }
  function dashOf(d) { return d.style === "dash" ? "7 5" : d.style === "dot" ? "1.5 4" : ""; }
  function alpha(c, a) {
    var m = /^#([0-9a-f]{6})$/i.exec(String(c || ""));
    if (!m) return "rgba(255,255,255," + a + ")";
    var n = parseInt(m[1], 16);
    return "rgba(" + (n >> 16) + "," + ((n >> 8) & 255) + "," + (n & 255) + "," + a + ")";
  }
  function inkOn(bg) {
    var m = /^#([0-9a-f]{6})$/i.exec(String(bg || ""));
    if (!m) return "#000";
    var n = parseInt(m[1], 16), r = n >> 16, g = (n >> 8) & 255, b = n & 255;
    return (0.299 * r + 0.587 * g + 0.114 * b) > 150 ? "#000" : "#fff";
  }
  function fmtP(p) { try { return C.fmt(p); } catch (e) { return (+p).toFixed(2); } }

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
  function xToT(x) {
    var t = null;
    try { t = ts().coordinateToTime(x); } catch (e) {}
    if (t != null && typeof t === "number") return t;
    var B = bars(), n = B.length;
    if (!n) return null;
    var sp = spacing(), iv = step(), xl = X(B[n - 1].time), xf = X(B[0].time);
    if (xl != null && x > xl) return B[n - 1].time + Math.round((x - xl) / sp) * iv;
    if (xf != null && x < xf) return B[0].time - Math.round((xf - x) / sp) * iv;
    return null;
  }
  function pToY(p) { try { var y = C.series().priceToCoordinate(p); return y == null ? null : y; } catch (e) { return null; } }
  function yToP(y) { try { var p = C.series().coordinateToPrice(y); return p == null ? null : +p; } catch (e) { return null; } }
  function P(pt) {
    if (!pt) return null;
    var x = tToX(+pt.time), y = pToY(+pt.price);
    if (x == null || y == null || !isFinite(x) || !isFinite(y)) return null;
    return { x: x, y: y };
  }
  function nearestBar(t) {
    var B = bars(); if (!B.length) return null;
    var i = lowerIdx(B, t);
    if (i + 1 < B.length && Math.abs(B[i + 1].time - t) < Math.abs(B[i].time - t)) i++;
    return B[i];
  }
  // point from screen with the magnet: weak = only within 14 px of a bar's O/H/L/C, strong (Ctrl/Cmd) = always
  function ptAt(x, y, ev) {
    var t = xToT(x), p = yToP(y);
    snapDot = null;
    if (t == null || p == null) return null;
    var mm = opts().magnetMode || 0, strong = ev && (ev.ctrlKey || ev.metaKey);
    if ((mm > 0 || strong) && !(ev && ev.altKey)) {
      var b = nearestBar(t);
      if (b && Math.abs(b.time - t) <= step() * 0.6) {
        var best = null, bd = Infinity;
        [b.open, b.high, b.low, b.close].forEach(function (v) {
          var yy = pToY(v); if (yy == null) return;
          var dd = Math.abs(yy - y); if (dd < bd) { bd = dd; best = v; }
        });
        if (best != null && (strong || bd <= (coarse ? 22 : 14))) { p = best; t = b.time; snapDot = { time: t, price: p }; }
      }
    }
    return { time: Number(t), price: Number(p) };
  }

  /* svg helpers */
  function L(x1, y1, x2, y2, c, w, dash, extra) {
    return '<line x1="' + x1.toFixed(1) + '" y1="' + y1.toFixed(1) + '" x2="' + x2.toFixed(1) + '" y2="' + y2.toFixed(1) + '" stroke="' + c + '" stroke-width="' + w + '"' +
      (dash ? ' stroke-dasharray="' + dash + '"' : "") + ' stroke-linecap="round" vector-effect="non-scaling-stroke"' + (extra || "") + "/>";
  }
  function R(x, y, w, h, stroke, fill, sw, rx, dash) {
    return '<rect x="' + Math.min(x, x + w).toFixed(1) + '" y="' + Math.min(y, y + h).toFixed(1) + '" width="' + Math.abs(w).toFixed(1) + '" height="' + Math.abs(h).toFixed(1) + '"' +
      (rx ? ' rx="' + rx + '"' : "") + ' fill="' + (fill || "none") + '" stroke="' + (stroke || "none") + '" stroke-width="' + (sw || 0) + '"' + (dash ? ' stroke-dasharray="' + dash + '"' : "") + "/>";
  }
  // text with a dark halo so it reads on any background
  function T(x, y, s, c, size, anchor, weight) {
    return '<text x="' + x.toFixed(1) + '" y="' + y.toFixed(1) + '" fill="' + c + '" font-size="' + (size || 12) + '" font-weight="' + (weight || 600) + '" font-family="Inter,Segoe UI,Arial,sans-serif"' +
      (anchor ? ' text-anchor="' + anchor + '"' : "") + ' stroke="' + (dark() ? "#000" : "#fff") + '" stroke-width="3" paint-order="stroke" style="pointer-events:none">' + esc(s) + "</text>";
  }
  // a rounded label box; returns {svg, box}
  function pill(x, y, s, bg, fg, anchor, size) {
    size = size || 12;
    var lines = String(s).split("\n"), wd = 0, i;
    for (i = 0; i < lines.length; i++) wd = Math.max(wd, lines[i].length * size * 0.6 + 14);
    var ht = lines.length * (size + 4) + 6, bx = anchor === "mid" ? x - wd / 2 : anchor === "end" ? x - wd : x, by = y - ht / 2;
    var out = R(bx, by, wd, ht, "none", bg, 0, 4);
    for (i = 0; i < lines.length; i++) {
      out += '<text x="' + (bx + wd / 2).toFixed(1) + '" y="' + (by + 4 + (i + 1) * (size + 4) - 4).toFixed(1) + '" fill="' + (fg || inkOn(bg)) + '" font-size="' + size + '" font-weight="600" font-family="Inter,Segoe UI,Arial,sans-serif" text-anchor="middle" style="pointer-events:none">' + esc(lines[i]) + "</text>";
    }
    return { svg: out, box: [bx, by, wd, ht] };
  }
  function extendPt(a, b, far) {
    var dx = b.x - a.x, dy = b.y - a.y, len = Math.hypot(dx, dy) || 1;
    return { x: b.x + dx / len * far, y: b.y + dy / len * far };
  }
  function arrowHead(a, b, c, w) {
    var ang = Math.atan2(b.y - a.y, b.x - a.x), s = 7 + w * 2;
    return '<path d="M' + b.x.toFixed(1) + " " + b.y.toFixed(1) + " L" + (b.x - s * Math.cos(ang - 0.45)).toFixed(1) + " " + (b.y - s * Math.sin(ang - 0.45)).toFixed(1) +
      " L" + (b.x - s * Math.cos(ang + 0.45)).toFixed(1) + " " + (b.y - s * Math.sin(ang + 0.45)).toFixed(1) + ' Z" fill="' + c + '" stroke="none"/>';
  }

  /* ---------------- painters ---------------- */
  // paint one drawing: returns {svg, segs, boxes, hp (handle points)} or null when it cannot be placed on screen
  function paint(d, w, h, preview) {
    var k = d.kind, pts = (d.points || []).map(P), c = colOf(d), sw = wOf(d), ds = dashOf(d), pw = plotW(w), far = (w + h) * 3;
    var g = { svg: "", segs: [], boxes: [], hp: [] }, s = [];
    var A = pts[0], B = pts[1], Cc = pts[2];
    if (!A) return null;
    function seg(a, b, col, wid, dash) { s.push(L(a.x, a.y, b.x, b.y, col || c, wid || sw, dash === undefined ? ds : dash)); g.segs.push([a.x, a.y, b.x, b.y]); }
    function hline(y, x0, x1, col, wid, dash) { seg({ x: x0, y: y }, { x: x1, y: y }, col, wid, dash); }
    function box(x0, y0, x1, y1) { g.boxes.push([Math.min(x0, x1), Math.min(y0, y1), Math.abs(x1 - x0), Math.abs(y1 - y0)]); }
    function label(p) { s.push(p.svg); g.boxes.push(p.box); }
    var pA = d.points[0], pB = d.points[1];

    if (k === "hline" || k === "hray" || k === "crossline") {
      var x0 = k === "hray" ? A.x : 0;
      hline(A.y, x0, pw);
      label(pill(pw - 2, A.y, fmtP(pA.price), c, null, "end", 11));
      if (k === "crossline") { seg({ x: A.x, y: 0 }, { x: A.x, y: h }); }
      if (d.label) s.push(T(x0 + 8, A.y - 6, d.label, c, 12));
      g.hp = [A];
    } else if (LINEISH[k]) {
      if (!B) { g.hp = [A]; }
      else {
        var ext = d.ext != null ? d.ext : (k === "ray" ? "right" : k === "extended" ? "both" : "none");
        var a2 = ext === "both" ? extendPt(B, A, far) : A, b2 = (ext === "right" || ext === "both") ? extendPt(A, B, far) : B;
        seg(a2, b2);
        if (k === "arrow") s.push(arrowHead(A, B, c, sw));
        if (k === "infoline" || k === "angle") {
          var ch = change(pA.price, pB.price), nb = rangeBars(bars(), pA.time, pB.time).length;
          var txt = (ch.d >= 0 ? "+" : "") + fmtP(ch.d) + " (" + (ch.pct >= 0 ? "+" : "") + ch.pct.toFixed(2) + "%)\n" + Math.max(0, nb - 1) + " bars, " + spanText(pB.time - pA.time);
          if (k === "angle") {
            var deg = -Math.atan2(B.y - A.y, B.x - A.x) * 180 / Math.PI;
            s.push(L(A.x, A.y, A.x + 60, A.y, c, 1, "3 3"));
            txt = deg.toFixed(1) + "°  " + txt.split("\n")[0];
          }
          label(pill(B.x + 10, B.y, txt, "rgba(21,24,31,.92)", "#fff", "start", 11));
        }
        if (d.xalert) s.push(T(B.x + 6, B.y + 18, "⏰", c, 12));
        g.hp = [A, B];
      }
    } else if (k === "measure" || k === "prange" || k === "drange" || k === "dprange") {
      if (!B) { g.hp = [A]; }
      else {
        var up = pB.price >= pA.price, fwd = pB.time >= pA.time;
        var tone = k === "measure" ? (up ? "#4cc5ab" : "#f23645") : c;
        var fillA = k === "measure" ? 0.16 : 0.12;
        s.push(R(A.x, A.y, B.x - A.x, B.y - A.y, "none", alpha(tone, fillA), 0));
        box(A.x, A.y, B.x, B.y);
        var mx = (A.x + B.x) / 2, my = (A.y + B.y) / 2, chg = change(pA.price, pB.price), st = rangeStats(bars(), pA.time, pB.time);
        var nbars = st ? Math.max(0, st.n - 1) : 0, lines = [];
        if (k !== "drange") {
          hline(A.y, Math.min(A.x, B.x), Math.max(A.x, B.x), tone, sw, "");
          hline(B.y, Math.min(A.x, B.x), Math.max(A.x, B.x), tone, sw, "");
          seg({ x: mx, y: A.y }, { x: mx, y: B.y }, tone, sw, "");
          s.push(arrowHead({ x: mx, y: A.y }, { x: mx, y: B.y }, tone, sw));
          lines.push((chg.d >= 0 ? "+" : "") + fmtP(chg.d) + " (" + (chg.pct >= 0 ? "+" : "") + chg.pct.toFixed(2) + "%)");
        }
        if (k !== "prange") {
          if (k === "drange") {
            seg({ x: A.x, y: A.y }, { x: A.x, y: B.y }, tone, sw, "");
            seg({ x: B.x, y: A.y }, { x: B.x, y: B.y }, tone, sw, "");
          }
          seg({ x: A.x, y: my }, { x: B.x, y: my }, tone, sw, "");
          s.push(arrowHead({ x: A.x, y: my }, { x: B.x, y: my }, tone, sw));
          lines.push(nbars + " bars, " + spanText(pB.time - pA.time) + (fwd ? "" : " back"));
          if (st && st.volume) lines.push("Vol " + fmtNum(st.volume));
        }
        var below = up ? Math.max(A.y, B.y) + 8 : Math.min(A.y, B.y) - 8;
        var lbl = pill(mx, 0, lines.join("\n"), k === "measure" ? tone : (dark() ? "#ffffff" : "#15181f"), null, "mid", 12);
        var lh = lbl.box[3];
        var ly = up ? Math.min(A.y, B.y) - 8 - lh / 2 : Math.max(A.y, B.y) + 8 + lh / 2;
        if (ly - lh / 2 < 2) ly = below + lh / 2;
        if (ly + lh / 2 > h - 2) ly = Math.min(A.y, B.y) - 8 - lh / 2;
        label(pill(mx, ly, lines.join("\n"), k === "measure" ? tone : (dark() ? "#ffffff" : "#15181f"), null, "mid", 12));
        g.hp = [A, B];
      }
    } else if (k === "longpos" || k === "shortpos") {
      if (!B) { g.hp = [A]; }
      else {
        var entry = pA.price, target = pB.price, stop = d.stop != null ? +d.stop : entry - (target - entry) / 2;
        var yE = A.y, yT = B.y, yS = pToY(stop); if (yS == null) yS = A.y + (A.y - B.y) / 2;
        var xl2 = Math.min(A.x, B.x), xr2 = Math.max(A.x, B.x), wd2 = Math.max(xr2 - xl2, 40);
        s.push(R(xl2, yE, wd2, yT - yE, "none", "rgba(76,197,171,.18)", 0));
        s.push(R(xl2, yE, wd2, yS - yE, "none", "rgba(242,54,69,.18)", 0));
        box(xl2, Math.min(yT, yS), xl2 + wd2, Math.max(yT, yS));
        hline(yE, xl2, xl2 + wd2, c, sw, "");
        hline(yT, xl2, xl2 + wd2, "#4cc5ab", 1.5, "");
        hline(yS, xl2, xl2 + wd2, "#f23645", 1.5, "");
        var ct = change(entry, target), cs = change(entry, stop), rr = riskReward(entry, target, stop);
        label(pill(xl2 + wd2 / 2, yT + (yT < yE ? -14 : 14), "Target " + fmtP(target) + "  " + (ct.pct >= 0 ? "+" : "") + ct.pct.toFixed(2) + "%", "#4cc5ab", "#000", "mid", 11));
        label(pill(xl2 + wd2 / 2, yS + (yS > yE ? 14 : -14), "Stop " + fmtP(stop) + "  " + (cs.pct >= 0 ? "+" : "") + cs.pct.toFixed(2) + "%", "#f23645", "#fff", "mid", 11));
        label(pill(xl2 + wd2 + 6, yE, "Entry " + fmtP(entry) + "\nReward/risk " + rr.toFixed(2), "rgba(21,24,31,.92)", "#fff", "start", 11));
        g.hp = [A, B, { x: xl2 + wd2 / 2, y: yS }];
      }
    } else if (k === "rect" || k === "rrect" || k === "ellipse" || k === "circle") {
      if (!B) { g.hp = [A]; }
      else if (k === "circle") {
        var rad = Math.hypot(B.x - A.x, B.y - A.y);
        s.push('<circle cx="' + A.x.toFixed(1) + '" cy="' + A.y.toFixed(1) + '" r="' + rad.toFixed(1) + '" fill="' + alpha(c, 0.1) + '" stroke="' + c + '" stroke-width="' + sw + '"' + (ds ? ' stroke-dasharray="' + ds + '"' : "") + "/>");
        box(A.x - rad * 0.7, A.y - rad * 0.7, A.x + rad * 0.7, A.y + rad * 0.7);
        g.ring = [A.x, A.y, rad];
        g.hp = [A, B];
      } else if (k === "ellipse") {
        var cx = (A.x + B.x) / 2, cy = (A.y + B.y) / 2, rx = Math.abs(B.x - A.x) / 2, ry = Math.abs(B.y - A.y) / 2;
        s.push('<ellipse cx="' + cx.toFixed(1) + '" cy="' + cy.toFixed(1) + '" rx="' + rx.toFixed(1) + '" ry="' + ry.toFixed(1) + '" fill="' + alpha(c, 0.1) + '" stroke="' + c + '" stroke-width="' + sw + '"' + (ds ? ' stroke-dasharray="' + ds + '"' : "") + "/>");
        box(cx - rx * 0.7, cy - ry * 0.7, cx + rx * 0.7, cy + ry * 0.7);
        g.hp = [A, B];
      } else {
        s.push(R(A.x, A.y, B.x - A.x, B.y - A.y, c, alpha(c, 0.1), sw, k === "rrect" ? 10 : 0, ds));
        box(A.x, A.y, B.x, B.y);
        g.hp = [A, B];
      }
    } else if (k === "triangle") {
      var tp = [A, B || A, Cc || B || A];
      s.push('<polygon points="' + tp.map(function (q) { return q.x.toFixed(1) + "," + q.y.toFixed(1); }).join(" ") + '" fill="' + alpha(c, 0.1) + '" stroke="' + c + '" stroke-width="' + sw + '"/>');
      g.segs.push([tp[0].x, tp[0].y, tp[1].x, tp[1].y], [tp[1].x, tp[1].y, tp[2].x, tp[2].y], [tp[2].x, tp[2].y, tp[0].x, tp[0].y]);
      g.hp = pts.filter(Boolean);
    } else if (k === "channel") {
      if (!B) { g.hp = [A]; }
      else {
        var off = Cc ? Cc.y - lineAt(A, B, Cc.x) : 0; if (off == null || !isFinite(off)) off = 0;
        var A2 = { x: A.x, y: A.y + off }, B2 = { x: B.x, y: B.y + off };
        s.push('<polygon points="' + [A, B, B2, A2].map(function (q) { return q.x.toFixed(1) + "," + q.y.toFixed(1); }).join(" ") + '" fill="' + alpha(c, 0.08) + '" stroke="none"/>');
        seg(A, B); seg(A2, B2);
        seg({ x: A.x, y: A.y + off / 2 }, { x: B.x, y: B.y + off / 2 }, c, 1, "4 4");
        g.hp = [A, B, Cc ? { x: (A2.x + B2.x) / 2, y: (A2.y + B2.y) / 2 } : B];
        if (Cc) g.chHandle = true;
      }
    } else if (k === "pitchfork" || k === "schiff") {
      if (!B) { g.hp = [A]; }
      else {
        var C2 = Cc || B, M = { x: (B.x + C2.x) / 2, y: (B.y + C2.y) / 2 };
        var piv = k === "schiff" ? { x: A.x, y: (A.y + B.y) / 2 } : A;
        var dx = M.x - piv.x, dy = M.y - piv.y, len = Math.hypot(dx, dy) || 1, ux = dx / len * far, uy = dy / len * far;
        seg(piv, { x: M.x + ux, y: M.y + uy });
        seg({ x: B.x, y: B.y }, { x: B.x + ux, y: B.y + uy });
        seg({ x: C2.x, y: C2.y }, { x: C2.x + ux, y: C2.y + uy });
        seg(B, C2, c, 1, "4 4");
        s.push('<polygon points="' + [B, { x: B.x + ux, y: B.y + uy }, { x: C2.x + ux, y: C2.y + uy }, C2].map(function (q) { return q.x.toFixed(1) + "," + q.y.toFixed(1); }).join(" ") + '" fill="' + alpha(c, 0.07) + '" stroke="none"/>');
        g.hp = pts.filter(Boolean);
      }
    } else if (k === "fib" || k === "fibch" || k === "fibext") {
      if (!B) { g.hp = [A]; }
      else {
        var lv = fibPrices(k, d.points), xL = Math.min(A.x, B.x, Cc ? Cc.x : Infinity), xR = k === "fibch" ? Math.max(A.x, B.x) : pw;
        if (k === "fibext" && Cc) xL = Cc.x;
        seg(A, B, c, 1, "5 4");
        if (k === "fibext" && Cc) seg(B, Cc, c, 1, "5 4");
        var ys = lv.map(function (q) { return pToY(q.price); }), li;
        for (li = 0; li + 1 < lv.length; li++) {
          if (ys[li] == null || ys[li + 1] == null) continue;
          var fc = lvCol(FIB_COL[String(lv[li + 1].r)] || c);
          s.push(R(xL, ys[li], xR - xL, ys[li + 1] - ys[li], "none", alpha(fc, 0.07), 0));
        }
        var used = [];
        for (li = 0; li < lv.length; li++) {
          var yy = ys[li]; if (yy == null) continue;
          var col = d.cpick ? c : lvCol(FIB_COL[String(lv[li].r)] || c);
          hline(yy, xL, xR, col, lv[li].r === 0.618 || lv[li].r === 0.5 ? Math.max(sw, 2) : Math.max(1.5, sw - 0.5), "");
          var ty = yy - 4, gi;
          for (gi = 0; gi < used.length; gi++) if (Math.abs(used[gi] - ty) < 13) ty = used[gi] + 13;
          used.push(ty);
          s.push(T(xL + 4, ty, (lv[li].r === 0.5 ? "0.5" : String(lv[li].r)) + "  (" + fmtP(lv[li].price) + ")", col, 12, null, 700));
        }
        g.hp = pts.filter(Boolean);
        box(xL, Math.min.apply(null, ys.filter(function (v) { return v != null; })), xR, Math.max.apply(null, ys.filter(function (v) { return v != null; })));
      }
    } else if (k === "fibfan" || k === "speedfan" || k === "gannfan") {
      if (!B) { g.hp = [A]; }
      else {
        var dxF = B.x - A.x, dyF = B.y - A.y, rays = [];
        if (k === "fibfan") [0.236, 0.382, 0.5, 0.618, 0.786, 1].forEach(function (r) { rays.push({ n: String(r), x: B.x, y: A.y + dyF * r, col: lvCol(FIB_COL[String(r)]) }); });
        else if (k === "speedfan") [[1 / 3, "1/3"], [2 / 3, "2/3"], [1, "1"]].forEach(function (r) { rays.push({ n: r[1] + " speed", x: B.x, y: A.y + dyF * r[0], col: r[0] === 1 ? c : (r[0] < 0.5 ? "#f6c25a" : "#33b5cf") }); });
        else [[1, 8], [1, 4], [1, 3], [1, 2], [1, 1], [2, 1], [3, 1], [4, 1], [8, 1]].forEach(function (r) {
          // r = [price units, time units]: the 1x1 runs to the second click; steeper rays end higher, flatter ones end lower
          var fx = r[0] >= r[1] ? r[1] / r[0] : 1, fy = r[0] >= r[1] ? 1 : r[0] / r[1];
          rays.push({ n: r[0] + "x" + r[1], x: A.x + dxF * fx, y: A.y + dyF * fy, col: r[0] === 1 && r[1] === 1 ? "#f6c25a" : c });
        });
        rays.forEach(function (r) {
          var e = extendPt(A, r, far);
          seg(A, e, d.cpick ? c : r.col, sw, "");
          var lx = Math.min(pw - 50, Math.max(A.x, r.x) + 6), ly2 = lineAt(A, r, lx);
          if (ly2 != null && isFinite(ly2)) s.push(T(lx, ly2 - 4, r.n, d.cpick ? c : r.col, 11));
        });
        if (k === "speedfan") s.push(L(A.x, A.y, B.x, B.y, c, 1, "3 3"));
        g.hp = [A, B];
      }
    } else if (k === "fibtz") {
      if (!B) { g.hp = [A]; }
      else {
        var dt = pB.time - pA.time;
        FIB_TZ.forEach(function (n, i) {
          var xx = tToX(pA.time + dt * n); if (xx == null || xx > pw) return;
          var col = i % 2 ? "#33b5cf" : "#f6c25a";
          seg({ x: xx, y: 0 }, { x: xx, y: h }, d.cpick ? c : col, Math.max(1.5, sw - 0.5), "");
          s.push(T(xx + 4, h - 26, String(n), d.cpick ? c : col, 11));
        });
        g.hp = [A, B];
      }
    } else if (k === "fibarc") {
      if (!B) { g.hp = [A]; }
      else {
        var rr0 = Math.hypot(B.x - A.x, B.y - A.y), upArc = A.y < B.y;
        seg(A, B, c, 1, "5 4");
        [0.382, 0.5, 0.618, 1].forEach(function (r) {
          var rad2 = rr0 * r, col = d.cpick ? c : lvCol(FIB_COL[String(r)]);
          s.push('<path d="M' + (B.x - rad2).toFixed(1) + " " + B.y.toFixed(1) + " A" + rad2.toFixed(1) + " " + rad2.toFixed(1) + " 0 0 " + (upArc ? 1 : 0) + " " + (B.x + rad2).toFixed(1) + " " + B.y.toFixed(1) + '" fill="none" stroke="' + col + '" stroke-width="' + Math.max(1.5, sw - 0.5) + '"/>');
          s.push(T(B.x + 4, B.y + (upArc ? -rad2 - 4 : rad2 + 14), String(r), col, 11));
        });
        g.ring = [B.x, B.y, rr0];
        g.hp = [A, B];
      }
    } else if (k === "gannbox") {
      if (!B) { g.hp = [A]; }
      else {
        var gl = [0, 0.25, 0.382, 0.5, 0.618, 0.75, 1];
        s.push(R(A.x, A.y, B.x - A.x, B.y - A.y, c, alpha(c, 0.05), sw));
        box(A.x, A.y, B.x, B.y);
        gl.forEach(function (r) {
          var col = r === 0.5 ? "#f6c25a" : alpha(c, 0.7);
          s.push(L(A.x + (B.x - A.x) * r, A.y, A.x + (B.x - A.x) * r, B.y, col, 1, r === 0 || r === 1 ? "" : "3 3"));
          s.push(L(A.x, A.y + (B.y - A.y) * r, B.x, A.y + (B.y - A.y) * r, col, 1, r === 0 || r === 1 ? "" : "3 3"));
        });
        s.push(L(A.x, A.y, B.x, B.y, "#33b5cf", 1)); s.push(L(A.x, B.y, B.x, A.y, "#33b5cf", 1));
        g.hp = [A, B];
      }
    } else if (k === "pctlines") {
      if (!B) { g.hp = [A]; }
      else {
        var xL2 = Math.min(A.x, B.x);
        pctLevels(pA.price, pB.price).forEach(function (q) {
          var yq = pToY(q.price); if (yq == null) return;
          var strong = q.r === 0 || q.r === 0.5 || q.r === 1, col = d.cpick ? c : (q.r === 0.5 ? "#f6c25a" : strong ? c : "#33b5cf");
          hline(yq, xL2, pw, col, strong ? sw : 1.5, strong ? "" : "4 3");
          s.push(T(xL2 + 4, yq - 4, (q.r === 1 / 3 ? "33.3" : q.r === 2 / 3 ? "66.7" : String(Math.round(q.r * 100))) + "%  (" + fmtP(q.price) + ")", col, 12, null, 700));
        });
        s.push(L(A.x, A.y, B.x, B.y, c, 1, "5 4"));
        g.hp = [A, B];
      }
    } else if (RANGEISH[k]) {
      if (!B) { g.hp = [A]; }
      else {
        var xa = Math.min(A.x, B.x), xb = Math.max(A.x, B.x), stt = rangeStats(bars(), pA.time, pB.time);
        s.push(L(xa, 0, xa, h, alpha(c, 0.45), 1, "2 4")); s.push(L(xb, 0, xb, h, alpha(c, 0.45), 1, "2 4"));
        box(xa, 0, xb, h * 0.02);
        if (!stt) {
          s.push(T(xa + 6, 20, (k === "raff" ? "Raff channel" : k === "tirone" ? "Tirone levels" : "Quadrant lines") + ": no bars in range", c, 12));
        } else if (k === "quadrant") {
          var ql = quadrantLevels(stt.high, stt.low), qy = ql.map(function (q) { return pToY(q.price); });
          if (qy[0] != null && qy[1] != null) s.push(R(xa, qy[0], xb - xa, qy[1] - qy[0], "none", "rgba(76,197,171,.10)", 0));
          if (qy[3] != null && qy[4] != null) s.push(R(xa, qy[3], xb - xa, qy[4] - qy[3], "none", "rgba(242,54,69,.10)", 0));
          ql.forEach(function (q, i) {
            if (qy[i] == null) return;
            var col = d.cpick ? c : (i === 2 ? "#f6c25a" : i === 0 ? "#4cc5ab" : i === 4 ? "#f23645" : c);
            hline(qy[i], xa, xb, col, i === 2 ? Math.max(sw, 2) : 1.5, i === 1 || i === 3 ? "4 3" : "");
            s.push(T(xb + 4, qy[i] + 4, q.n + " " + fmtP(q.price), col, 11));
          });
          box(xa, qy[0] || 0, xb, qy[4] || h);
        } else if (k === "tirone") {
          var tl = tironeLevels(stt.high, stt.low, stt.close), rows = [
            ["Top", tl.top, "#4cc5ab", ""], ["Center", tl.center, "#f6c25a", ""], ["Bottom", tl.bottom, "#f23645", ""],
            ["Mean", tl.mean, "#33b5cf", "4 3"], ["Regular high", tl.regularHigh, "#b9a6f0", "2 3"], ["Regular low", tl.regularLow, "#b9a6f0", "2 3"]
          ], ty0 = [];
          rows.forEach(function (r) {
            var yr = pToY(r[1]); if (yr == null) return;
            ty0.push(yr);
            hline(yr, xa, pw, d.cpick ? c : r[2], r[3] ? 1.5 : Math.max(sw, 2), r[3]);
            s.push(T(Math.min(pw - 4, xb + 4), yr - 4, r[0] + " " + fmtP(r[1]), d.cpick ? c : r[2], 11, xb + 140 > pw ? "end" : null));
          });
          if (ty0.length) box(xa, Math.min.apply(null, ty0), xb, Math.max.apply(null, ty0));
        } else {
          var rb = rangeBars(bars(), pA.time, pB.time), rc = raffChannel(rb);
          if (rc) {
            var x1 = tToX(rb[0].time), x2 = tToX(rb[rb.length - 1].time);
            var ym = [pToY(rc.start), pToY(rc.end)], yu = [pToY(rc.start + rc.dev), pToY(rc.end + rc.dev)], yl = [pToY(rc.start - rc.dev), pToY(rc.end - rc.dev)];
            if (x1 != null && x2 != null && ym[0] != null && yu[0] != null && yl[0] != null && ym[1] != null && yu[1] != null && yl[1] != null) {
              s.push('<polygon points="' + [[x1, yu[0]], [x2, yu[1]], [x2, yl[1]], [x1, yl[0]]].map(function (q) { return q[0].toFixed(1) + "," + q[1].toFixed(1); }).join(" ") + '" fill="' + alpha(c, 0.07) + '" stroke="none"/>');
              seg({ x: x1, y: yu[0] }, { x: x2, y: yu[1] }, d.cpick ? c : "#4cc5ab", sw, "");
              seg({ x: x1, y: ym[0] }, { x: x2, y: ym[1] }, d.cpick ? c : "#f6c25a", sw, "6 4");
              seg({ x: x1, y: yl[0] }, { x: x2, y: yl[1] }, d.cpick ? c : "#f23645", sw, "");
              s.push(T(x2 + 4, yu[1] - 4, "Raff +" + fmtP(rc.dev), d.cpick ? c : "#4cc5ab", 11));
              s.push(T(x2 + 4, yl[1] + 14, "Raff -" + fmtP(rc.dev), d.cpick ? c : "#f23645", 11));
            }
          }
        }
        g.hp = [A, B];
      }
    } else if (k === "text" || k === "note" || k === "pricelbl" || k === "flag" || k === "arrowmark" || k === "buy" || k === "sell" || k === "callout") {
      var lab = d.label || (k === "pricelbl" ? fmtP(pA.price) : k === "flag" ? "⚑" : k === "buy" ? "Buy" : k === "sell" ? "Sell" : "Text");
      if (k === "buy" || k === "sell") {
        var bc = k === "buy" ? "#4cc5ab" : "#f23645", dir = k === "buy" ? 1 : -1;
        s.push('<path d="M' + A.x + " " + A.y + " l-8 " + (12 * dir) + " h16 z" + '" fill="' + bc + '"/>');
        label(pill(A.x, A.y + dir * 26, lab, bc, null, "mid", 12));
      } else if (k === "arrowmark") {
        s.push('<path d="M' + A.x + " " + A.y + " l-9 14 h6 v12 h6 v-12 h6 z" + '" fill="' + c + '"/>');
        box(A.x - 9, A.y, A.x + 9, A.y + 26);
      } else if (k === "flag") {
        s.push(L(A.x, A.y, A.x, A.y - 26, c, 2, ""));
        s.push('<path d="M' + A.x + " " + (A.y - 26) + " h16 l-4 6 l4 6 h-16 z" + '" fill="' + c + '"/>');
        box(A.x - 2, A.y - 28, A.x + 18, A.y);
      } else if (k === "pricelbl") {
        var pp = pill(A.x + 12, A.y - 16, fmtP(pA.price), c, null, "start", 12);
        s.push(L(A.x, A.y, A.x + 12, A.y - 16, c, 1.5, "")); label(pp);
      } else if (k === "callout" && B) {
        s.push(L(A.x, A.y, B.x, B.y, c, 1.5, "")); s.push('<circle cx="' + A.x + '" cy="' + A.y + '" r="3" fill="' + c + '"/>');
        label(pill(B.x, B.y, lab, c, null, "mid", 13));
      } else if (k === "note") {
        label(pill(A.x, A.y, lab, "#f6c25a", "#000", "start", 13));
      } else {
        label(pill(A.x, A.y, lab, "rgba(21,24,31,.9)", d.cpick ? c : "#ffffff", "start", 14));
      }
      g.hp = pts.filter(Boolean);
    } else {
      return null;
    }
    g.svg = s.join("");
    return g;
  }
  function handlesSvg(g, c, faint) {
    var r = coarse ? 7 : 5.5;
    return g.hp.map(function (p) {
      return '<circle cx="' + p.x.toFixed(1) + '" cy="' + p.y.toFixed(1) + '" r="' + r + '" fill="' + (faint ? "rgba(0,0,0,.6)" : "#fff") + '" stroke="' + (faint ? c : "#2962ff") + '" stroke-width="2"/>';
    }).join("");
  }

  /* ---------------- engine hooks ---------------- */
  function onPaint(d, info) {
    if (!d || !OWN[d.kind]) {
      // engine-painted tools: their old blue default turns into the theme's bright colour
      if (d && !d.cpick && (!d.color || String(d.color).toLowerCase() === OLD_DEF)) d.color = themeDef();
      return null;
    }
    var g = null;
    try { g = paint(d, info.w, info.h, false); } catch (e) { g = null; }
    if (!g) { delete geo[d.id]; return ""; }
    geo[d.id] = g;
    var out = g.svg;
    if (info.sel) out += handlesSvg(g, colOf(d), false);
    else if (hoverId === d.id) out += handlesSvg(g, colOf(d), true);
    return '<g data-dp="' + esc(d.id) + '">' + out + "</g>";
  }
  function onOverlay(w, h) {
    var out = "";
    if (place && place.pts.length) {
      var pts = place.pts.slice();
      if (place.cur) pts.push(place.cur);
      var tmp = { id: "_pv", kind: place.kind, points: pts, color: place.color, cpick: !!place.color };
      if (place.kind === "longpos" || place.kind === "shortpos") tmp.stop = null;
      var g = null;
      try { g = paint(tmp, w, h, true); } catch (e) {}
      if (g) out += '<g opacity=".9">' + g.svg + handlesSvg({ hp: g.hp.slice(0, place.pts.length) }, colOf(tmp), false) + "</g>";
    }
    if (snapDot && (place || drag || isOwnTool())) {
      var q = P(snapDot);
      if (q) out += '<circle cx="' + q.x.toFixed(1) + '" cy="' + q.y.toFixed(1) + '" r="4" fill="#f6c25a" stroke="#000" stroke-width="1"/>';
    }
    try { layoutBar(); } catch (e) {}
    return out;
  }
  function hitTest(x, y) {
    var tol = coarse ? 14 : 7, ds = C.drawings() || [], i, best = null;
    var sel = C.sel();
    for (i = ds.length - 1; i >= 0; i--) {
      var d = ds[i], g = geo[d.id];
      if (!g || d.hide || !OWN[d.kind]) continue;
      var j;
      for (j = 0; j < g.hp.length; j++) if (Math.hypot(g.hp[j].x - x, g.hp[j].y - y) <= tol + 3) return { d: d, idx: j };
      if (best) continue;
      for (j = 0; j < g.segs.length; j++) { var sg = g.segs[j]; if (segDist(x, y, sg[0], sg[1], sg[2], sg[3]) <= tol) { best = { d: d, idx: -1 }; break; } }
      if (best) continue;
      for (j = 0; j < g.boxes.length; j++) { var b = g.boxes[j]; if (x >= b[0] - 2 && x <= b[0] + b[2] + 2 && y >= b[1] - 2 && y <= b[1] + b[3] + 2) { best = { d: d, idx: -1 }; break; } }
      if (!best && g.ring && Math.abs(Math.hypot(x - g.ring[0], y - g.ring[1]) - g.ring[2]) <= tol) best = { d: d, idx: -1 };
    }
    if (best && sel && best.d.id !== sel) {
      // a selected drawing under the pointer wins over one painted above it
      var sd = ds.filter(function (z) { return z.id === sel; })[0], sg2 = sd && geo[sd.id];
      if (sg2) for (var m = 0; m < sg2.segs.length; m++) { var q = sg2.segs[m]; if (segDist(x, y, q[0], q[1], q[2], q[3]) <= tol) return { d: sd, idx: -1 }; }
    }
    return best;
  }
  function onHit(x, y) { var hh = hitTest(x, y); return hh ? hh.d : undefined; }

  /* ---------------- pointer handling ---------------- */
  function isOwnTool() { try { var t = C.tool(); return !!OWN[t]; } catch (e) { return false; } }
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
  function onDown(ev) {
    if (!C) return;
    if (ev.type !== "pointerdown") { if (swallowDown) stop(ev); return; }
    swallowDown = false;
    if (ev.button !== 0 && ev.pointerType === "mouse") return;
    if (editor) closeEditor(true);
    var p = local(ev);
    if (!inPlot(p)) return;
    var o = opts();
    if (isOwnTool()) {
      if (o.lock) { try { C.toast("Drawings locked"); } catch (e) {} return; }
      stop(ev); swallowDown = true; swallowClick = Date.now();
      try { chartEl.setPointerCapture && chartEl.setPointerCapture(ev.pointerId); } catch (e) {}
      var pt = ptAt(p.x, p.y, ev);
      if (!pt) return;
      var kind = C.tool();
      if (!place || place.kind !== kind) place = { kind: kind, pts: [], need: OWN[kind] };
      if (place.pts.length && ev.shiftKey && LINEISH[kind]) pt.price = place.pts[0].price;
      place.pts.push(pt); place.cur = null;
      press = { x: p.x, y: p.y, count: place.pts.length, moved: false };
      if (place.pts.length >= place.need) commit();
      redraw();
      return;
    }
    if (isCursor() && !ev.shiftKey) {
      var hit = hitTest(p.x, p.y);
      if (!hit) { hoverId = null; return; }
      stop(ev); swallowDown = true; swallowClick = Date.now();
      try { chartEl.setPointerCapture && chartEl.setPointerCapture(ev.pointerId); } catch (e) {}
      if (C.sel() !== hit.d.id) C.sel(hit.d.id);
      if (!hit.d.lock && !o.lock) drag = { d: hit.d, idx: hit.idx, sx: p.x, sy: p.y, origin: JSON.parse(JSON.stringify(hit.d.points)), stop: hit.d.stop, moved: false };
      else if (hit.d.lock) { try { C.toast("This drawing is locked"); } catch (e) {} }
      redraw();
    }
  }
  function onMove(ev) {
    if (!C || !chartEl) return;
    var p = local(ev);
    if (drag) {
      var dx = p.x - drag.sx, dy = p.y - drag.sy;
      if (!drag.moved && Math.hypot(dx, dy) < 3) return;
      drag.moved = true;
      var d = drag.d;
      if (drag.idx >= 0) {
        var pt = ptAt(p.x, p.y, ev); if (!pt) return;
        if ((d.kind === "longpos" || d.kind === "shortpos") && drag.idx === 2) d.stop = pt.price;
        else if (d.kind === "channel" && drag.idx === 2) d.points[2] = pt;
        else d.points[drag.idx] = pt;
      } else {
        var moved = drag.origin.map(function (q) {
          var s0 = P(q); if (!s0) return q;
          var nt = xToT(s0.x + dx), np = yToP(s0.y + dy);
          return nt == null || np == null ? q : { time: nt, price: np };
        });
        if (drag.stop != null && drag.origin[0] && moved[0]) d.stop = +drag.stop + (moved[0].price - drag.origin[0].price);
        d.points = moved;
      }
      stop(ev);
      redraw();
      return;
    }
    if (place) {
      if (press && !press.moved && Math.hypot(p.x - press.x, p.y - press.y) > 8) press.moved = true;
      var cp = ptAt(p.x, p.y, ev);
      if (cp && ev.shiftKey && LINEISH[place.kind] && place.pts.length) cp.price = place.pts[0].price;
      place.cur = cp;
      redraw();
      return;
    }
    if (isOwnTool()) { ptAt(p.x, p.y, ev); redraw(); return; }
    if (isCursor() && !(ev.buttons & 1)) {
      var hit = inPlot(p) ? hitTest(p.x, p.y) : null, nid = hit ? hit.d.id : null;
      chartEl.classList.toggle("jhdp-grab", !!hit && hit.idx < 0);
      chartEl.classList.toggle("jhdp-handle", !!hit && hit.idx >= 0);
      if (nid !== hoverId) { hoverId = nid; redraw(); }
    }
  }
  function onUp(ev) {
    if (!C) return;
    if (drag) {
      if (drag.moved) { try { C.save(); } catch (e) {} }
      drag = null; snapDot = null; redraw();
      return;
    }
    if (place && press) {
      // press, drag, release: the release is the next point
      if (press.moved && place.pts.length === press.count && place.pts.length < place.need) {
        var p = local(ev), pt = ptAt(p.x, p.y, ev);
        if (pt) {
          if (ev.shiftKey && LINEISH[place.kind]) pt.price = place.pts[0].price;
          place.pts.push(pt); place.cur = null;
          if (place.pts.length >= place.need) commit();
          redraw();
        }
      }
      press = null;
    }
  }
  function onClick(ev) {
    // the engine never sees a click while one of these tools is placing, or right after a press this module handled
    if (isOwnTool() || (swallowClick && Date.now() - swallowClick < 1500)) { ev.stopPropagation(); ev.preventDefault(); swallowClick = 0; }
  }
  function onDbl(ev) {
    if (!C || !isCursor()) return;
    var p = local(ev), hit = hitTest(p.x, p.y);
    if (hit && TEXTISH[hit.d.kind]) { stop(ev); openEditor(hit.d); }
  }
  function onKey(ev) {
    if (ev.key === "Escape") {
      if (editor) { closeEditor(false); ev.stopPropagation(); return; }
      if (place) { place = null; press = null; redraw(); }
      palOpen = false;
    }
  }
  function commit() {
    var kind = place.kind, pts = place.pts.slice(0, place.need);
    var d = { id: C.uid(), kind: kind, points: pts };
    var last = lastStyle();
    if (last.color) { d.color = last.color; d.cpick = true; }
    if (last.w) { d.w = last.w; d.wpick = true; }
    if (kind === "longpos" || kind === "shortpos") {
      var e0 = pts[0].price, t0 = pts[1].price;
      if (kind === "longpos" && t0 < e0) t0 = e0 + (e0 - t0);
      if (kind === "shortpos" && t0 > e0) t0 = e0 - (t0 - e0);
      pts[1].price = t0;
      d.stop = e0 - (t0 - e0) / 2;
    }
    if (kind === "pricelbl") d.label = fmtP(pts[0].price);
    if (TEXTISH[kind]) d.label = "Text";
    place = null; press = null; snapDot = null;
    C.add(d);
    try { C.finish(); } catch (e) {}
    C.sel(d.id);
    if (TEXTISH[kind]) setTimeout(function () { openEditor(d); }, 30);
  }
  function lastStyle() { try { return JSON.parse(root.localStorage.getItem("jh-dp-style") || "{}") || {}; } catch (e) { return {}; } }
  function keepStyle(patch) {
    var o = lastStyle(), k;
    for (k in patch) if (Object.prototype.hasOwnProperty.call(patch, k)) o[k] = patch[k];
    try { root.localStorage.setItem("jh-dp-style", JSON.stringify(o)); } catch (e) {}
  }

  /* ---------------- text editor ---------------- */
  function openEditor(d) {
    closeEditor(true);
    var g = geo[d.id], r = chartEl.getBoundingClientRect(), at = g && g.boxes[0] ? { x: g.boxes[0][0], y: g.boxes[0][1] } : (P(d.points[d.kind === "callout" ? 1 : 0]) || { x: 40, y: 40 });
    var inp = doc.createElement("input");
    inp.type = "text"; inp.value = d.label && d.label !== "Text" ? d.label : ""; inp.placeholder = "Type, then Enter";
    inp.className = "jhdp-edit";
    inp.style.left = Math.round(r.left + at.x) + "px"; inp.style.top = Math.round(r.top + at.y - 2) + "px";
    doc.body.appendChild(inp);
    editor = { el: inp, d: d };
    inp.addEventListener("keydown", function (e) {
      e.stopPropagation();
      if (e.key === "Enter") closeEditor(true);
      if (e.key === "Escape") closeEditor(false);
    });
    inp.addEventListener("blur", function () { setTimeout(function () { closeEditor(true); }, 0); });
    setTimeout(function () { try { inp.focus(); inp.select(); } catch (e) {} }, 0);
  }
  function closeEditor(keep) {
    if (!editor) return;
    var ed = editor; editor = null;
    if (keep) { var v = ed.el.value.trim(); if (v) ed.d.label = v; else if (!ed.d.label) ed.d.label = "Text"; try { C.save(); } catch (e) {} }
    if (ed.el.parentNode) ed.el.parentNode.removeChild(ed.el);
    redraw();
  }

  /* ---------------- floating toolbar ---------------- */
  var ICO = {
    w: function (n) { return '<svg width="18" height="18" viewBox="0 0 18 18"><line x1="3" y1="9" x2="15" y2="9" stroke="currentColor" stroke-width="' + n + '" stroke-linecap="round"/></svg>'; },
    style: function (s) { return '<svg width="18" height="18" viewBox="0 0 18 18"><line x1="2" y1="9" x2="16" y2="9" stroke="currentColor" stroke-width="2" stroke-linecap="round"' + (s === "dash" ? ' stroke-dasharray="4 3"' : s === "dot" ? ' stroke-dasharray="0.5 3.5"' : "") + "/></svg>"; },
    ext: '<svg width="18" height="18" viewBox="0 0 18 18" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"><path d="M2 15L16 3"/><circle cx="6" cy="11.6" r="1.6" fill="currentColor"/><circle cx="12" cy="6.4" r="1.6" fill="currentColor"/></svg>',
    text: '<svg width="18" height="18" viewBox="0 0 18 18" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"><path d="M3 4h12M9 4v11"/></svg>',
    alert: '<svg width="18" height="18" viewBox="0 0 18 18" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><circle cx="9" cy="10" r="5.5"/><path d="M9 7.5V10l1.8 1.4M3 3.5l2-1.5M15 3.5l-2-1.5"/></svg>',
    clone: '<svg width="18" height="18" viewBox="0 0 18 18" fill="none" stroke="currentColor" stroke-width="1.5"><rect x="6" y="6" width="9" height="9" rx="1.5"/><path d="M12 6V4.5A1.5 1.5 0 0 0 10.5 3h-6A1.5 1.5 0 0 0 3 4.5v6A1.5 1.5 0 0 0 4.5 12H6"/></svg>',
    lock: '<svg width="18" height="18" viewBox="0 0 18 18" fill="none" stroke="currentColor" stroke-width="1.5"><rect x="4" y="8" width="10" height="7" rx="1.5"/><path d="M6 8V5.5a3 3 0 0 1 6 0V8"/></svg>',
    unlock: '<svg width="18" height="18" viewBox="0 0 18 18" fill="none" stroke="currentColor" stroke-width="1.5"><rect x="4" y="8" width="10" height="7" rx="1.5"/><path d="M6 8V5.5a3 3 0 0 1 5.8-1"/></svg>',
    del: '<svg width="18" height="18" viewBox="0 0 18 18" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"><path d="M3 5h12M7 5V3h4v2M5 5l1 10h6l1-10M8 8v5M10 8v5"/></svg>',
    undo: '<svg width="18" height="18" viewBox="0 0 18 18" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M6 4L3 7l3 3"/><path d="M3 7h7.5a4 4 0 0 1 0 8H7"/></svg>',
    redo: '<svg width="18" height="18" viewBox="0 0 18 18" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M12 4l3 3-3 3"/><path d="M15 7H7.5a4 4 0 0 0 0 8H11"/></svg>'
  };
  // 2026-12-17: undo / redo on the bar too (the engine's stack now holds moves, drags and style edits)
  function hist() { try { return (C.history && C.history()) || { undo: 0, redo: 0 }; } catch (e) { return { undo: 0, redo: 0 }; } }
  function selected() {
    var id = C.sel(); if (!id) return null;
    return (C.drawings() || []).filter(function (z) { return z.id === id; })[0] || null;
  }
  function ensureBar() {
    if (bar) return bar;
    bar = doc.createElement("div");
    bar.id = "jhdp-bar";
    bar.addEventListener("pointerdown", function (e) { e.stopPropagation(); });
    bar.addEventListener("click", onBarClick);
    doc.body.appendChild(bar);
    return bar;
  }
  function barHtml(d) {
    var c = colOf(d), st = d.style || "solid", ext = d.ext != null ? d.ext : (d.kind === "ray" ? "right" : d.kind === "extended" ? "both" : "none");
    var hs = hist();
    var h = '<button data-a="undo" title="Undo (Ctrl+Z)"' + (hs.undo ? "" : " disabled") + ">" + ICO.undo + "</button>" +
      '<button data-a="redo" title="Redo (Ctrl+Y)"' + (hs.redo ? "" : " disabled") + ">" + ICO.redo + '</button><span class="sep"></span>' +
      '<button data-a="color" title="Colour"><i style="background:' + c + '"></i></button>' +
      '<button data-a="width" title="Line width ' + wOf(d) + '">' + ICO.w(Math.min(4, wOf(d))) + "<b>" + wOf(d) + "</b></button>";
    if (OWN[d.kind]) h += '<button data-a="style" title="Line style: ' + st + '">' + ICO.style(st) + "</button>";
    if (LINEISH[d.kind]) h += '<button data-a="ext" class="' + (ext !== "none" ? "on" : "") + '" title="Extend: ' + ext + '">' + ICO.ext + "</button>";
    if (TEXTISH[d.kind]) h += '<button data-a="text" title="Edit text">' + ICO.text + "</button>";
    if (LINEISH[d.kind] || d.kind === "hline" || d.kind === "hray" || d.kind === "pricelbl" || d.kind === "crossline")
      h += '<button data-a="alert" class="' + (d.xalert ? "on" : "") + '" title="' + (LINEISH[d.kind] ? "Alert when price crosses this line" : "Price alert at this level") + '">' + ICO.alert + "</button>";
    h += '<button data-a="clone" title="Clone">' + ICO.clone + "</button>" +
      '<button data-a="lock" class="' + (d.lock ? "on" : "") + '" title="' + (d.lock ? "Unlock" : "Lock") + '">' + (d.lock ? ICO.lock : ICO.unlock) + "</button>" +
      '<button data-a="del" class="del" title="Delete (Del)">' + ICO.del + "</button>";
    if (palOpen) h += '<div class="pal">' + PALETTE.map(function (pc) { return '<i data-c="' + pc + '" class="' + (pc === c ? "on" : "") + '" style="background:' + pc + '"></i>'; }).join("") + "</div>";
    return h;
  }
  var lastBarKey = "";
  function layoutBar() {
    var d = selected();
    // 2026-12-17: no bar while a new drawing is being placed (taps near the top of the chart went to the bar on a phone)
    if (!d || !chartEl || opts().hide || place || isOwnTool()) { if (bar) bar.style.display = "none"; palOpen = false; lastBarKey = ""; return; }
    ensureBar();
    var hk = hist(), key = hk.undo + "/" + hk.redo + "|" + d.id + "|" + colOf(d) + "|" + wOf(d) + "|" + (d.style || "") + "|" + (d.ext || "") + "|" + !!d.lock + "|" + !!d.xalert + "|" + palOpen;
    if (key !== lastBarKey) { bar.innerHTML = barHtml(d); lastBarKey = key; }
    var g = geo[d.id], r = chartEl.getBoundingClientRect(), top = Infinity, bot = -Infinity, xs = [];
    if (!OWN[d.kind]) g = { hp: (d.points || []).map(P).filter(Boolean), boxes: [] };
    if (g) {
      g.hp.forEach(function (p) { top = Math.min(top, p.y); bot = Math.max(bot, p.y); xs.push(p.x); });
      g.boxes.forEach(function (b) { top = Math.min(top, b[1]); bot = Math.max(bot, b[1] + b[3]); xs.push(b[0], b[0] + b[2]); });
    }
    if (!isFinite(top)) top = 40;
    bar.style.display = "flex";
    var bw = bar.offsetWidth || 300, bh = bar.offsetHeight || 34;
    var cx = xs.length ? (Math.min.apply(null, xs) + Math.max.apply(null, xs)) / 2 : r.width / 2;
    var left = Math.max(r.left + 4, Math.min(r.left + plotW(r.width) - bw - 4, r.left + cx - bw / 2));
    var y = r.top + top - bh - 14;
    if (y < r.top + 4) {
      // no room above the drawing: sit under it, so the bar never covers the drawing it edits
      y = isFinite(bot) ? r.top + bot + 14 : r.top + 4;
      if (y + bh > r.top + r.height - 30) y = r.top + 4;
    }
    bar.style.left = Math.round(left) + "px"; bar.style.top = Math.round(y) + "px";
  }
  function onBarClick(e) {
    var d = selected(); if (!d) return;
    var sw = e.target.closest && e.target.closest("[data-c]");
    if (sw) { d.color = sw.getAttribute("data-c"); d.cpick = true; keepStyle({ color: d.color }); palOpen = false; C.save(); redraw(); return; }
    var b = e.target.closest && e.target.closest("button[data-a]"); if (!b) return;
    var a = b.getAttribute("data-a");
    if (a === "undo" || a === "redo") { palOpen = false; try { C[a](); } catch (er) {} lastBarKey = ""; redraw(); return; }
    if (a === "color") { palOpen = !palOpen; lastBarKey = ""; layoutBar(); return; }
    if (a === "width") { var n = wOf(d) >= 4 ? 1 : Math.floor(wOf(d)) + 1; d.w = n; d.wpick = true; if (OWN[d.kind]) keepStyle({ w: n }); }
    else if (a === "style") { d.style = d.style === "dash" ? "dot" : d.style === "dot" ? "solid" : "dash"; }
    else if (a === "ext") { var cur = d.ext != null ? d.ext : (d.kind === "ray" ? "right" : d.kind === "extended" ? "both" : "none"); d.ext = cur === "none" ? "right" : cur === "right" ? "both" : "none"; }
    else if (a === "text") { openEditor(d); return; }
    else if (a === "alert") {
      if (LINEISH[d.kind]) { d.xalert = !d.xalert; delete d.xside; try { C.toast(d.xalert ? "Alert set: price crossing this line" : "Line alert off"); } catch (er) {} }
      else { try { C.alert(d.points[0].price); } catch (er) {} }
    }
    else if (a === "clone") {
      var n2 = JSON.parse(JSON.stringify(d)), shift = step() * 5;
      n2.id = C.uid(); n2.lock = false; n2.points = n2.points.map(function (q) { return { time: q.time + shift, price: q.price }; });
      C.add(n2); C.sel(n2.id); return;
    }
    else if (a === "lock") { d.lock = !d.lock; }
    else if (a === "del") { C.remove(d.id); if (bar) bar.style.display = "none"; return; }
    C.save(); redraw();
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
      var ext = d.ext != null ? d.ext : (d.kind === "ray" ? "right" : d.kind === "extended" ? "both" : "none");
      if (ext === "none" && (xl < Math.min(a.x, b.x) || xl > Math.max(a.x, b.x))) return;
      var yl = lineAt(a, b, xl), side = yc < yl ? 1 : -1; // screen y: smaller = higher price
      if (d.xside != null && d.xside !== side) {
        var lv = yToP(yl), msg = (opts().symbol || "") + " crossed your trend line " + (side > 0 ? "upward" : "downward") + " at " + fmtP(last.close) + (lv != null ? " (line " + fmtP(lv) + ")" : "");
        try { C.toast(msg); } catch (e) {}
        try { if (root.Notification && Notification.permission === "granted") new Notification("JustHodl chart", { body: msg }); } catch (e) {}
        d.xfired = Date.now();
      }
      if (d.xside !== side) { d.xside = side; changed = true; }
    });
    if (changed) { try { C.save(); } catch (e) {} }
  }

  /* ---------------- setup ---------------- */
  function css() {
    if (doc.getElementById("jhdp-css")) return;
    var st = doc.createElement("style");
    st.id = "jhdp-css";
    st.textContent =
      "#props{display:none!important}" +
      "#chart.jhdp-tool,#chart.jhdp-tool *{cursor:crosshair!important}" +
      "#chart.jhdp-tool{touch-action:none}" +
      "#chart.jhdp-grab *{cursor:move!important}#chart.jhdp-handle *{cursor:pointer!important}" +
      "#jhdp-bar{position:fixed;z-index:60;display:none;align-items:center;gap:2px;flex-wrap:wrap;max-width:360px;padding:3px;background:#1c2029;border:1px solid #4a4e5a;border-radius:8px;box-shadow:0 6px 18px rgba(0,0,0,.55);font:12px Inter,Segoe UI,Arial,sans-serif;color:#c8cbd3;user-select:none}" +
      "#jhdp-bar button{all:unset;box-sizing:border-box;min-width:30px;height:30px;padding:0 6px;display:inline-flex;align-items:center;justify-content:center;gap:3px;border-radius:5px;cursor:pointer;color:#c8cbd3}" +
      "#jhdp-bar button:hover{background:#262a35;color:#fff}#jhdp-bar button.on{background:#2962ff33;color:#fff}#jhdp-bar button.del:hover{background:#f2364533;color:#f6646f}" +
      "#jhdp-bar button[disabled]{opacity:.35;cursor:default;background:none}#jhdp-bar .sep{width:1px;align-self:stretch;margin:4px 2px;background:#323642}" +
      "#jhdp-bar button b{font-weight:600;font-size:11px}#jhdp-bar button i{display:block;width:16px;height:16px;border-radius:50%;border:2px solid #fff3}" +
      "#jhdp-bar .pal{flex-basis:100%;display:flex;gap:6px;padding:6px 4px 3px}#jhdp-bar .pal i{width:20px;height:20px;border-radius:50%;cursor:pointer;border:2px solid #fff2}#jhdp-bar .pal i.on{border-color:#fff;box-shadow:0 0 0 2px #2962ff}" +
      "@media (pointer:coarse){#jhdp-bar button{min-width:38px;height:38px}#jhdp-bar .pal i{width:28px;height:28px}}" +
      ".jhdp-edit{position:fixed;z-index:61;min-width:160px;padding:4px 8px;font:600 14px Inter,Segoe UI,Arial,sans-serif;color:#fff;background:#15181f;border:1px solid #2962ff;border-radius:4px;outline:none}";
    (doc.head || doc.documentElement).appendChild(st);
  }
  function addTools() {
    var G = C.groups(), K = root.JHDrawKit && root.JHDrawKit.ICONS, Q = root.JHChartQuickbar && root.JHChartQuickbar.TOOLS;
    NEW_TOOLS.forEach(function (n) {
      var grp = G.filter(function (g) { return g.id === n[0]; })[0];
      if (grp && !grp.tools.some(function (t) { return t[0] === n[1]; })) grp.tools.push([n[1], n[2], n[3]]);
      if (K && !K[n[4]]) K[n[4]] = '<svg viewBox="0 0 18 18" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round">' + n[5] + "</svg>";
      if (Q && !Q.some(function (t) { return t[0] === n[1]; })) Q.push([n[1], n[3], n[4]]);
    });
    try { C.rail(); } catch (e) {}
  }
  var lastTool = "";
  function tick() {
    if (!C || !chartEl) return;
    var t = ""; try { t = C.tool(); } catch (e) {}
    if (t !== lastTool) {
      lastTool = t;
      chartEl.classList.toggle("jhdp-tool", !!OWN[t]);
      if (place && place.kind !== t) { place = null; press = null; }
      if (!OWN[t]) { snapDot = null; redraw(); }
      try { layoutBar(); } catch (e) {}
    }
  }
  function boot() {
    C = root.jhDrawCore; chartEl = doc.getElementById("chart");
    if (!C || !chartEl || !C.chart || !C.chart()) return false;
    css();
    root.jhDrawPaint = onPaint;
    root.jhDrawOverlay = onOverlay;
    root.jhDrawHit = onHit;
    addTools();
    ["pointerdown", "mousedown", "touchstart"].forEach(function (t) { chartEl.addEventListener(t, onDown, { capture: true, passive: false }); });
    chartEl.addEventListener("pointermove", onMove, { capture: true, passive: false });
    root.addEventListener("pointerup", onUp, true);
    root.addEventListener("pointercancel", function () { drag = null; press = null; }, true);
    chartEl.addEventListener("click", onClick, true);
    chartEl.addEventListener("dblclick", onDbl, true);
    doc.addEventListener("keydown", onKey, true);
    setInterval(tick, 200);
    setInterval(checkLineAlerts, 15000);
    try { C.redraw(); } catch (e) {}
    root.JHDrawPro.ready = true;
    root.JHDrawPro.debug = { geo: geo, hitTest: hitTest, tToX: tToX, xToT: xToT, P: P, state: function () { return { place: place, drag: !!drag, hover: hoverId, tool: C.tool(), sel: C.sel() }; } };
    return true;
  }
  (function wait(n) {
    if (boot()) return;
    if (n > 600) return;
    setTimeout(function () { wait(n + 1); }, 100);
  })(0);
})(typeof window !== "undefined" ? window : globalThis);
