/* jh-reskin-skip */
/* jh-chart-arcs.js 1.0.0 -- rounding top / rounding bottom arcs and support / resistance AREAS for both charts.
 *
 * Khalid, 2026-12-16 18:09 UTC (photo: SPY weekly rolling over from its high): "add a tool for me to draw over these half a
 * circle kind of shape in chart so i can clearly see it breaking down instead of braking up. Also in indicator create for me
 * indicators call them resistance area and support area respectively. Which would allow to put a whole area instead of a
 * single line".
 *
 * Drawing tools (left tool bar, Shapes group, on the main chart and the second chart):
 *   - Rounding top: click the left foot, the top, the right foot. A half-ellipse dome goes through the three clicks, shaded.
 *     The first close BELOW the right side of the dome (or below the right foot after it) is marked "Broke down" with its
 *     date and close; until then the label says it is holding. A dashed base runs right from the right foot.
 *   - Rounding bottom: the same upside down; the first close ABOVE the right side (or above the right foot) is "Broke up".
 *   - Resistance area / Support area: click the two edges of the zone. A shaded band runs from the first click to the right
 *     edge, with its prices and where the last close sits (below, testing inside it, or through it).
 * Indicators (Indicators > LEVELS, main chart): "Resistance area" and "Support area" find zones from the chart's own bars:
 *   swing highs and lows (5 bars each side, last 500 bars) whose prices sit within max(0.75 x ATR 14, 0.6%) of each other
 *   are one zone; a zone needs 2 or more touches. The 2 nearest zones above the last close are resistance areas, the 2
 *   nearest below are support areas. Nothing is invented: every edge is a real swing price.
 *
 * Breaks are judged on screen against the arc you drew (what you see is what is tested), so they follow your drawing.
 * window.JHArcAreas = { VERSION, paint(kind, P, ctx), arcY(L, Pk, R, x), findBreak(kind, L, Pk, R, bars), zones(bars),
 *   last }; window.jhArcDraw (main chart's drawing layer), window.jhSrAreas (main chart's indicator pack).
 */
(function (root) {
  "use strict";
  if (root.JHArcAreas) return;
  var VERSION = "1.0.0";
  var RED = "#ff1744", GRN = "#39ff14", AMB = "#ffb000", MUT = "#8a8f98";
  var KINDS = { rtop: 1, rbot: 1, resz: 1, supz: 1 };

  function num(v) { return typeof v === "number" && isFinite(v); }
  function f1(v) { return (+v).toFixed(1); }
  function esc(s) { return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;"); }
  function fmtP(p) {
    if (!num(p)) return "";
    try { if (root.jhFmt) return String(root.jhFmt(p)); } catch (e) {}
    var a = Math.abs(p);
    return a >= 1000 ? p.toFixed(1) : a >= 1 ? p.toFixed(2) : p.toPrecision(4);
  }
  function toSec(t) {
    if (t == null) return NaN;
    if (typeof t === "number") return t > 1e11 ? t / 1000 : t;
    if (typeof t === "string") { var d = Date.parse(t.length <= 10 ? t + "T00:00:00Z" : t); return isNaN(d) ? NaN : d / 1000; }
    if (typeof t === "object" && t.year) return Date.UTC(t.year, (t.month || 1) - 1, t.day || 1) / 1000;
    return NaN;
  }
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function fmtD(t) {
    var s = toSec(t);
    if (!num(s)) return "";
    var d = new Date(s * 1000);
    return MON[d.getUTCMonth()] + " " + d.getUTCDate() + " '" + String(d.getUTCFullYear()).slice(2);
  }
  function closeOf(b) { return b ? (num(b.close) ? b.close : num(b.value) ? b.value : NaN) : NaN; }

  /* the three clicks -> left foot, top (or bottom), right foot, sorted left to right */
  function order3(P) {
    var a = P[0], m = P[1], b = P[2];
    if (b && b.x < a.x) { var t = a; a = b; b = t; }
    return [a, m, b];
  }
  /* y of the arc's right half at screen x (a quarter ellipse centred under / over the top at the right foot's height) */
  function arcY(L, Pk, R, x) {
    var right = x >= Pk.x, F = right ? R : L;
    var rx = Math.abs(F.x - Pk.x), ry = F.y - Pk.y;
    if (rx < 1e-6) return F.y;
    var u = (x - Pk.x) / rx;
    if (u > 1 || u < -1) return F.y;
    return F.y - ry * Math.sqrt(Math.max(0, 1 - u * u));
  }
  /* the first bar after the top whose close crosses the right side of the arc, then the right foot's level.
     bars: [{x, y, t, c}] on screen, any order. kind "rtop" breaks down (close below), "rbot" breaks up (close above). */
  function findBreak(kind, L, Pk, R, bars) {
    var top = kind === "rtop", list = (bars || []).filter(function (b) { return b && num(b.x) && num(b.y) && b.x > Pk.x + 0.5; });
    list.sort(function (a, b) { return a.x - b.x; });
    for (var i = 0; i < list.length; i++) {
      var b = list[i], edge = b.x <= R.x ? arcY(L, Pk, R, b.x) : R.y;
      if (top ? b.y > edge + 1 : b.y < edge - 1) return b;
    }
    return null;
  }
  function label(x, y, s, c, anchor) {
    var w = s.length * 6.4 + 10, x0 = anchor === "end" ? x - w : x;
    return '<rect x="' + f1(x0) + '" y="' + f1(y - 11) + '" width="' + f1(w) + '" height="16" rx="3" fill="rgba(0,0,0,.78)" stroke="' + c + '" stroke-opacity=".5"/>' +
      '<text x="' + f1(x0 + 5) + '" y="' + f1(y + 1) + '" fill="' + c + '" font-size="11" font-family="IBM Plex Mono,ui-monospace,monospace">' + esc(s) + "</text>";
  }

  /* P: the drawing's points on screen [{x, y, t, p}]; ctx: {w, h, color (the user's colour or ""), bars: [{t, close}],
     xy(t, price) -> {x, y} | null}. Returns SVG markup. */
  function paint(kind, P, ctx) {
    P = (P || []).filter(function (q) { return q && num(q.x) && num(q.y); });
    if (!P.length || !KINDS[kind]) return "";
    ctx = ctx || {};
    var W = ctx.w || 800, out = [];
    if (kind === "rtop" || kind === "rbot") {
      var top = kind === "rtop", c = ctx.color || (top ? RED : GRN), sweep = top ? 1 : 0;
      if (P.length < 2) return '<circle cx="' + f1(P[0].x) + '" cy="' + f1(P[0].y) + '" r="3" fill="' + c + '"/>';
      if (P.length === 2) {
        var a2 = P[0], b2 = P[1];
        return '<path d="M' + f1(a2.x) + " " + f1(a2.y) + " A" + f1(Math.abs(b2.x - a2.x)) + " " + f1(Math.abs(b2.y - a2.y)) + " 0 0 " + (b2.x >= a2.x ? sweep : 1 - sweep) + " " + f1(b2.x) + " " + f1(b2.y) +
          '" fill="none" stroke="' + c + '" stroke-width="2"/>';
      }
      var o = order3(P), L = o[0], Pk = o[1], R = o[2];
      var d = "M" + f1(L.x) + " " + f1(L.y) + " A" + f1(Math.abs(Pk.x - L.x)) + " " + f1(Math.abs(Pk.y - L.y)) + " 0 0 " + sweep + " " + f1(Pk.x) + " " + f1(Pk.y) +
        " A" + f1(Math.abs(R.x - Pk.x)) + " " + f1(Math.abs(R.y - Pk.y)) + " 0 0 " + sweep + " " + f1(R.x) + " " + f1(R.y);
      out.push('<path d="' + d + ' Z" fill="' + c + '" fill-opacity=".10" stroke="none"/>');
      out.push('<path d="' + d + '" fill="none" stroke="' + c + '" stroke-width="2.2" stroke-linecap="round"/>');
      out.push('<line x1="' + f1(R.x) + '" y1="' + f1(R.y) + '" x2="' + f1(W) + '" y2="' + f1(R.y) + '" stroke="' + c + '" stroke-width="1.2" stroke-dasharray="5 4" stroke-opacity=".8"/>');
      var bars = [];
      (ctx.bars || []).forEach(function (b) {
        var t = b.time != null ? b.time : b.t, cl = closeOf(b);
        if (!num(cl) || !ctx.xy) return;
        var q = ctx.xy(t, cl);
        if (q && num(q.x) && num(q.y)) bars.push({ x: q.x, y: q.y, t: t, c: cl });
      });
      var br = findBreak(kind, L, Pk, R, bars), name = top ? "Rounding top" : "Rounding bottom";
      var ly = top ? Pk.y - 14 : Pk.y + 22, txt;
      if (br) {
        txt = name + " · " + (top ? "broke down " : "broke up ") + fmtD(br.t) + " at " + fmtP(br.c);
        out.push('<circle cx="' + f1(br.x) + '" cy="' + f1(br.y) + '" r="6" fill="none" stroke="' + (top ? RED : GRN) + '" stroke-width="2"/>');
        out.push('<circle cx="' + f1(br.x) + '" cy="' + f1(br.y) + '" r="2.4" fill="' + (top ? RED : GRN) + '"/>');
        out.push(label(br.x + 9, br.y + (top ? 16 : -12), top ? "Broke down" : "Broke up", top ? RED : GRN));
      } else txt = name + " · " + (top ? "holding, no close below it yet" : "no close above it yet");
      out.push(label(Math.max(4, Pk.x - txt.length * 3.2), Math.max(14, ly), txt, br ? (top ? RED : GRN) : AMB));
      return out.join("");
    }
    /* support / resistance area drawn by hand */
    var res = kind === "resz", col = ctx.color || (res ? RED : GRN);
    var A = P[0], B = P[1] || P[0];
    var y0 = Math.min(A.y, B.y), y1 = Math.max(A.y, B.y), x0 = Math.min(A.x, B.x);
    if (y1 - y0 < 2) { y0 -= 1; y1 += 1; }
    out.push('<rect x="' + f1(x0) + '" y="' + f1(y0) + '" width="' + f1(Math.max(2, W - x0)) + '" height="' + f1(y1 - y0) + '" fill="' + col + '" fill-opacity=".15" stroke="none"/>');
    out.push('<line x1="' + f1(x0) + '" y1="' + f1(y0) + '" x2="' + f1(W) + '" y2="' + f1(y0) + '" stroke="' + col + '" stroke-width="1.2"/>');
    out.push('<line x1="' + f1(x0) + '" y1="' + f1(y1) + '" x2="' + f1(W) + '" y2="' + f1(y1) + '" stroke="' + col + '" stroke-width="1.2"/>');
    var pa = num(A.p) ? A.p : NaN, pb = num(B.p) ? B.p : NaN, hi = Math.max(pa, pb), lo = Math.min(pa, pb), s = res ? "Resistance area" : "Support area";
    if (num(hi) && num(lo)) {
      s += " " + fmtP(lo) + " – " + fmtP(hi);
      var bl = ctx.bars || [], last = bl.length ? closeOf(bl[bl.length - 1]) : NaN;
      if (num(last)) {
        if (res) s += last > hi ? " · broken above" : last >= lo ? " · testing it" : " · " + ((lo / last - 1) * 100).toFixed(1) + "% above price";
        else s += last < lo ? " · broken below" : last <= hi ? " · testing it" : " · " + ((1 - hi / last) * 100).toFixed(1) + "% below price";
      }
    }
    out.push(label(x0 + 4, y0 + 13 > y1 ? y0 - 6 : y0 + 13, s, col));
    return out.join("");
  }

  /* ---------------------------------------------------------------- the indicators: zones from real swing prices */
  function atr(b, n) {
    var s = 0, c = 0;
    for (var i = Math.max(1, b.length - n); i < b.length; i++) {
      var h = b[i].high, l = b[i].low, pc = b[i - 1].close;
      if (!num(h) || !num(l) || !num(pc)) continue;
      s += Math.max(h - l, Math.abs(h - pc), Math.abs(l - pc)); c++;
    }
    return c ? s / c : NaN;
  }
  function zones(bars, opt) {
    opt = opt || {};
    var b = (bars || []).filter(function (x) { return x && num(x.high) && num(x.low) && num(x.close); });
    if (b.length < 40) return { res: [], sup: [], last: NaN, tol: NaN };
    b = b.slice(-(opt.look || 500));
    var K = opt.side || 5, n = b.length, last = b[n - 1].close, a = atr(b, 14);
    var tol = Math.max(num(a) ? 0.75 * a : 0, last * 0.006), pad = num(a) ? 0.25 * a : last * 0.002;
    var lv = [];
    for (var i = K; i < n - K; i++) {
      var hiP = true, loP = true;
      for (var j = i - K; j <= i + K; j++) {
        if (j === i) continue;
        if (b[j].high > b[i].high) hiP = false;
        if (b[j].low < b[i].low) loP = false;
      }
      if (hiP) lv.push({ p: b[i].high, t: b[i].time, i: i });
      if (loP) lv.push({ p: b[i].low, t: b[i].time, i: i });
    }
    lv.sort(function (x, y) { return x.p - y.p; });
    var groups = [], g = null;
    lv.forEach(function (v) {
      if (g && v.p - g.lo <= tol) { g.m.push(v); g.hi = v.p; }
      else { g = { lo: v.p, hi: v.p, m: [v] }; groups.push(g); }
    });
    var zs = groups.filter(function (z) { return z.m.length >= 2; }).map(function (z) {
      var lo = z.lo, hi = z.hi;
      if (hi - lo < pad) { var mid = (hi + lo) / 2; lo = mid - pad / 2; hi = mid + pad / 2; }
      var first = z.m.reduce(function (m, v) { return v.i < m.i ? v : m; }, z.m[0]);
      var lastT = z.m.reduce(function (m, v) { return v.i > m.i ? v : m; }, z.m[0]);
      return { lo: lo, hi: hi, mid: (lo + hi) / 2, touches: z.m.length, t0: first.t, tl: lastT.t };
    });
    var res = zs.filter(function (z) { return z.mid >= last; }).sort(function (x, y) { return x.mid - y.mid; }).slice(0, opt.keep || 2);
    var sup = zs.filter(function (z) { return z.mid < last; }).sort(function (x, y) { return y.mid - x.mid; }).slice(0, opt.keep || 2);
    return { res: res, sup: sup, last: last, tol: tol, t1: b[n - 1].time };
  }

  var cache = { key: "", pack: null };
  /* main chart indicator pack for its overlay layer (zones: {t0, t1, hi, lo, color, stroke, lab, labc}) */
  function srAreas(bars, inds) {
    var on = function (id) { return (inds || []).some(function (x) { return x && x.id === id && x.on && !x.hide; }); };
    var wantR = on("resarea"), wantS = on("suparea");
    if (!wantR && !wantS) return null;
    var b = bars || [];
    if (!b.length) return null;
    var lb = b[b.length - 1], key = b.length + "|" + toSec(lb.time) + "|" + lb.close + "|" + wantR + wantS;
    if (cache.key === key) return cache.pack;
    var z = zones(b), pack = { zones: [], lines: [], shapes: [], markers: [], src: "jh-chart-arcs" };
    function add(list, res) {
      list.forEach(function (q, k) {
        var inside = z.last >= q.lo && z.last <= q.hi;
        pack.zones.push({ t0: q.t0, t1: z.t1, hi: q.hi, lo: q.lo, kind: res ? "sup" : "dem",
          color: res ? "rgba(255,23,68,.15)" : "rgba(57,255,20,.12)", stroke: res ? RED : GRN, labc: res ? "#ff6e86" : "#8dff6e",
          lab: (res ? "Resistance area" : "Support area") + (k ? " 2" : "") + " " + fmtP(q.lo) + "–" + fmtP(q.hi) + " · " + q.touches + " touches" + (inside ? " · price inside" : "") });
      });
    }
    if (wantR) add(z.res, true);
    if (wantS) add(z.sup, false);
    api.last = { res: wantR ? z.res : [], sup: wantS ? z.sup : [], close: z.last, tol: z.tol };
    cache = { key: key, pack: pack };
    return pack;
  }

  /* main chart: the indicators drawn on its pattern layer; ctx {w, h, xy(t, price)} */
  function srAreasSvg(bars, inds, ctx) {
    try {
      var pack = srAreas(bars, inds);
      if (!pack || !ctx || !ctx.xy) return "";
      var W = ctx.w || 800, out = [], used = [];
      pack.zones.forEach(function (z) {
        var a = ctx.xy(z.t0, z.hi), b = ctx.xy(z.t0, z.lo), e = ctx.xy(z.t1, z.lo);
        if (!a || !b || !num(a.y) || !num(b.y)) return;
        var x0 = Math.max(0, num(a.x) ? a.x : 0), x1 = W, y0 = Math.min(a.y, b.y), y1 = Math.max(a.y, b.y);
        if (e && num(e.x) && e.x < x0) return;
        if (y1 < -20 || y0 > (ctx.h || 2000) + 20) return;
        if (y1 - y0 < 2) { y0 -= 1; y1 += 1; }
        out.push('<rect x="' + f1(x0) + '" y="' + f1(y0) + '" width="' + f1(Math.max(2, x1 - x0)) + '" height="' + f1(y1 - y0) + '" fill="' + z.color + '" stroke="none"/>');
        out.push('<line x1="' + f1(x0) + '" y1="' + f1(y0) + '" x2="' + f1(x1) + '" y2="' + f1(y0) + '" stroke="' + z.stroke + '" stroke-width="1" stroke-opacity=".8"/>');
        out.push('<line x1="' + f1(x0) + '" y1="' + f1(y1) + '" x2="' + f1(x1) + '" y2="' + f1(y1) + '" stroke="' + z.stroke + '" stroke-width="1" stroke-opacity=".8"/>');
        var ly = Math.max(14, Math.min((ctx.h || 2000) - 6, y0 + 13 > y1 ? y0 - 5 : y0 + 13));
        for (var g = 0; g < 6 && used.some(function (u) { return Math.abs(u - ly) < 17; }); g++) ly += 17;
        used.push(ly);
        out.push(label(Math.min(x0 + 6, Math.max(4, W - z.lab.length * 6.4 - 70)), ly, z.lab, z.labc));
      });
      return out.join("");
    } catch (e) { return ""; }
  }

  /* main chart drawing layer: pts on screen (already mapped), d.points = [{time, price}] */
  function arcDraw(k, pts, d, ctx) {
    try {
      var dp = (d && d.points) || [], P = [];
      dp.forEach(function (q) {
        var s = ctx.xy ? ctx.xy(q.time, q.price) : null;
        if (s) P.push({ x: s.x, y: s.y, t: q.time, p: q.price });
      });
      if (!P.length) P = (pts || []).map(function (q) { return { x: q.x, y: q.y }; });
      /* the main chart gives every new drawing its default blue (#2962ff): keep red / green then, a colour you pick wins */
      var col = d && d.color && String(d.color).toLowerCase() !== "#2962ff" ? d.color : "";
      return paint(k, P, { w: ctx.w, h: ctx.h, color: col, bars: ctx.bars, xy: ctx.xy });
    } catch (e) { return ""; }
  }

  var api = { VERSION: VERSION, KINDS: KINDS, paint: paint, arcY: arcY, findBreak: findBreak, zones: zones, srAreas: srAreas, arcDraw: arcDraw, srAreasSvg: srAreasSvg, fmtD: fmtD, last: null };
  root.JHArcAreas = api;
  root.jhArcDraw = arcDraw;
  root.jhSrAreas = srAreas;
  root.jhSrAreasSvg = srAreasSvg;
})(typeof window !== "undefined" ? window : this);
