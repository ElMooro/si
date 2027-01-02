/* jh-reskin-skip */
/* jh-chart-pro-draw.js 1.1.0 (2026-12-22) -- the main chart's drawing tools on the second chart (chart-pro.html).
 *
 * Khalid, 2026-12-22 01:51 UTC, on his charting site's drawing tools: "are much better. Make my drawing tools on the chart just like them".
 * jh-chart-drawpro.js holds the tools; on the main chart it runs on the chart engine through window.jhDrawCore. This file gives it the
 * same window.jhDrawCore over the second chart's active pane, so both charts place, edit and look the same. The rail on the left and
 * the bar at the bottom stay jh-draw-kit.js's own, with the main chart's groups in them.
 *
 * Drawings made here before (localStorage "jh-dk-v1:<SYMBOL>") are read once into the new form ("jh-dk-v2:<SYMBOL>"), with the colours
 * they had; the old copy is left as it was. Left out here: anchored VWAP and the fixed range volume profile (this chart's bars carry
 * no volume of their own), price alerts on a level.
 *
 * 1.1.0 (2026-12-22, Khalid: "i like old Fib extension retracement better ... just revert the Fibs back"): this chart's own earlier Fib
 * retracement, extension, time zone and speed fan are painted by jh-draw-kit.js again, exactly as before; the bar still edits them.
 */
(function (root) {
  "use strict";
  var doc = root.document, VERSION = "1.1.0";
  // the names jh-draw-kit.js used -> the main chart's
  var KIND = { cross: "cross", dot: "dot", arrowc: "cursor", eraser: "eraser", trend: "trend", ray: "ray", ext: "extended", info: "infoline", arrow: "arrow", hline: "hline",
    hray: "hray", vline: "vline", crossl: "crossline", chan: "channel", reg: "regtrend", fork: "pitchfork", schiff: "schiff", fib: "fib", fibx: "fibext", ftz: "fibtz",
    ffan: "fibfan", gbox: "gannbox", rect: "rect", ell: "ellipse", circ: "circle", rtop: "rtop", rbot: "rbot", resz: "resz", supz: "supz", tri: "triangle", path: "polyline",
    text: "text", note: "note", plabel: "pricelbl", flag: "flag", callout: "callout", sticker: "sticker", xabcd: "xabcd", abcd: "abcd", hs: "hs", ell5: "elliott",
    longp: "longpos", shortp: "shortpos", prange: "prange", drange: "drange", dprange: "dprange", measure: "measure", brush: "brush", hl: "highlight", zoomt: "zoom" };
  var LEFT_OUT = { avwap: 1, frvp: 1 };
  var FIBK = { fib: "fib", fibext: "fibx", fibtz: "ftz", fibfan: "ffan" };
  function convert(d) {
    if (!d || d.kind) return d || null;
    var kind = KIND[d.k]; if (!kind || !d.pts || !d.pts.length) return null;
    var n = { id: d.id, kind: kind, points: d.pts.map(function (q) { return { time: Math.round(q.t), price: q.p }; }) };
    if (d.color) { n.color = d.color; if (!FIBK[kind]) n.cpick = true; }
    if (d.text) n.label = d.text;
    if (d.stop != null) n.stop = d.stop;
    return n.points.every(function (q) { return isFinite(q.time) && isFinite(q.price); }) ? n : null;
  }
  if (typeof module === "object" && module.exports) { module.exports = { KIND: KIND, convert: convert, LEFT_OUT: LEFT_OUT }; return; }
  if (root.JHProDraw || !/chart-pro(\.html)?$/i.test((root.location && root.location.pathname) || "")) return;

  var K, Q, D, N, S, groups = [], barsOf = { sig: "", out: [] }, last = "[]", zoomBox = null;
  function lay() { return N.layer(); }
  function key(sym) { return "jh-dk-v2:" + String(sym || "").toUpperCase(); }
  function load(sym) {
    var k = key(sym); if (k === S.key) return;
    S.key = k; S.sel = null; S.undo = []; S.redo = [];
    var raw = N.ls(k), a = null;
    try { a = JSON.parse(raw || "null"); } catch (e) {}
    if (!Array.isArray(a)) {
      try { a = (JSON.parse(N.ls("jh-dk-v1:" + String(sym || "").toUpperCase()) || "[]") || []).map(convert).filter(Boolean); } catch (e) { a = []; }
      if (a.length) N.ls(k, JSON.stringify(a));
    }
    S.drawings = a; last = JSON.stringify(a);
  }
  // an emptied list is kept as "[]", so the old copy does not come back
  function persist() { last = JSON.stringify(S.drawings); if (S.key) N.ls(S.key, last); }
  function changed() { var j = JSON.stringify(S.drawings); if (j === last) return; S.undo.push(last); if (S.undo.length > 80) S.undo.shift(); S.redo = []; persist(); }
  // lightweight-charts takes this chart's times as dates or seconds; the tools want seconds, exact between two bars
  function bars() {
    var L = lay(); if (!L.H) return [];
    var T = geom().T, n = T.bars.length, z = n && T.bars[n - 1], sig = T.sig + "|" + (z ? [z.close, z.high, z.low, z.value].join() : "");
    if (barsOf.sig === sig) return barsOf.out;
    barsOf = { sig: sig, out: T.bars.map(function (b, i) {
      var c = b.close != null ? b.close : b.value;
      return { time: T.arr[i], open: b.open != null ? b.open : c, high: b.high != null ? b.high : c, low: b.low != null ? b.low : c, close: c, volume: +b.volume || 0 };
    }).filter(function (b) { return b.close != null; }) };
    return barsOf.out;
  }
  // reading every bar is slow, and one paint asks for hundreds of places: the bars read once serve until this piece of work is done
  var memo = null;
  function geom() {
    var H = lay().H;
    if (!memo || memo.H !== H) { memo = { H: H, g: N.geom(H) }; Promise.resolve().then(function () { memo = null; }); }
    return memo.g;
  }
  var scale = {
    width: function () { var g = geom(); return g.W + g.left; },
    options: function () { return lay().H.chart.timeScale().options(); },
    timeToCoordinate: function (t) { var x = geom().x(+t); return isFinite(x) ? x : null; },
    coordinateToTime: function (x) { var t = geom().t(x); return isFinite(t) ? t : null; }
  };
  function setTool(t) { closeZoom(); return K.setTool(t); }
  function home() { setTool("cursor"); }
  function select(id) { if (S.sel === (id || null)) return; S.sel = id || null; K._render(); }

  var core = {
    el: function () { return lay().el || null; },
    chart: function () { return lay().H ? { timeScale: function () { return scale; } } : null; },
    series: function () { return lay().H.series; }, bars: bars,
    drawings: function () { return S.drawings; }, tool: function () { return S.tool; }, setTool: setTool,
    finish: function () { if (!S.stay) home(); },
    sel: function (id) { if (arguments.length) select(id); return S.sel; },
    add: function (d) { S.drawings.push(d); changed(); K._render(); return d; },
    remove: function (id) {
      var n = S.drawings.length; S.drawings = S.drawings.filter(function (d) { return d.id !== id; });
      if (S.drawings.length === n) return false;
      if (S.sel === id) S.sel = null;
      changed(); K._render(); return true;
    },
    save: changed, redraw: function () { K._render(); },
    opts: function () { return { dark: true, lock: S.lock, hide: S.hide, stay: S.stay, symbol: lay().H ? lay().H.sym : "" }; },
    name: function (k) { return K.TOOLS[k] ? K.TOOLS[k][0] : k; }, fmt: N_fmt, uid: function () { return N.newId(); }, toast: function (s) { N.toast(s); },
    groups: function () { return groups; }, rail: railGroups,
    fib: { kinds: FIBK, paint: oldFib },
    undo: function () { K.undo(); }, redo: function () { K.redo(); }, history: function () { return { undo: S.undo.length, redo: S.redo.length }; },
    act: function (a) { if (a === "clr") K.clear(); else K.toggle(a); }
  };
  // one of this chart's earlier fibs, painted by the kit; a colour, thickness, dash or background picked on the bar goes over it
  function oldFib(d) {
    var H = lay().H, g = geom(), MUTED = "#8a8f98", pts = (d.points || []).map(function (q) { return { t: q.time, p: q.price }; }), out = { svg: "", segs: [], boxes: [], hp: [] };
    if (pts.length < 2) { pts.forEach(function (q) { out.hp.push({ x: g.x(q.t), y: g.y(q.p), k: 0 }); }); return out.hp.length && isFinite(out.hp[0].x) && isFinite(out.hp[0].y) ? out : null; }
    var s = N.paint({ id: "", k: FIBK[d.kind], pts: pts, color: d.cl ? d.color : "" }, g, H, true); if (!s) return null;
    s = s.replace(/^<g data-k="[a-z]+" opacity="\.85">/, "").replace(/<\/g>$/, "");
    var dash = d.style === "dash" ? "7 5" : d.style === "dot" ? "1.5 4.5" : "", guide = 'stroke="' + MUTED + '" stroke-width="1" stroke-dasharray';
    s = s.replace(/<line [^>]*>/g, function (m) {
      var xy = /x1="([^"]+)" y1="([^"]+)" x2="([^"]+)" y2="([^"]+)"/.exec(m); out.segs.push([+xy[1], +xy[2], +xy[3], +xy[4]]);
      if (m.indexOf(guide) >= 0) return m;
      if (d.cl && d.color) m = m.replace(/stroke="[^"]*"/, 'stroke="' + d.color + '"');
      if (d.wpick) m = m.replace(/stroke-width="[^"]*"/, 'stroke-width="' + d.w + '"');
      return dash ? m.replace(/\/>$/, ' stroke-dasharray="' + dash + '"/>') : m;
    });
    if (d.cl && d.color) s = s.replace(/(<text [^>]*fill=")[^"]*/g, "$1" + d.color);
    if (d.fill) s = s.replace(/(<rect [^>]*fill=")[^"]*/g, "$1" + d.fill);
    if (d.fillOp != null) s = s.replace(/ opacity="\.07"/g, ' opacity="' + d.fillOp + '"');
    out.svg = d.op != null && d.op < 1 ? '<g opacity="' + d.op + '">' + s + "</g>" : s;
    pts.forEach(function (q, i) { out.hp.push({ x: g.x(q.t), y: g.y(q.p), k: i }); });
    out.handles = out.hp.map(function (q) { return '<circle cx="' + q.x.toFixed(1) + '" cy="' + q.y.toFixed(1) + '" r="5" fill="#000" stroke="#39ff14" stroke-width="1.6"/>'; }).join("");
    return out;
  }
  function N_fmt(p) { return N.fmtP(p); }
  // the groups jh-chart-drawpro.js worked out, in the shape the kit's rail and lists read
  function railGroups() {
    Object.keys(K.TOOLS).forEach(function (k) { delete K.TOOLS[k]; });
    var icon = {}; Q.TOOLS.forEach(function (t) { icon[t[0]] = t; });
    K.GROUPS.length = 0;
    groups.forEach(function (g) {
      var ids = g.tools.map(function (t) { return t[0]; }).filter(function (id) { return icon[id] && !LEFT_OUT[id]; });
      ids.forEach(function (id) { K.TOOLS[id] = [icon[id][1], icon[id][2], 1]; });
      if (ids.length) K.GROUPS.push([g.id, g.n, ids]);
    });
    N.renderRail(); N.renderBottom();
  }

  /* the eraser and the zoom box are the chart's own, not drawings */
  function closeZoom() { if (zoomBox) { zoomBox = null; } }
  var host = {
    load: load, persist: persist,
    addOld: function (d) { var n = convert(d); if (!n) return null; n.id = n.id || N.newId(); core.add(n); return n.id; },
    render: function (L, g) {
      var w = L.el.clientWidth, h = L.el.clientHeight, out = "";
      L.svg.setAttribute("width", w); L.svg.setAttribute("height", h); L.svg.setAttribute("viewBox", "0 0 " + w + " " + h);
      if (!root.jhDrawPaint) return;
      if (!S.hide) S.drawings.forEach(function (d) {
        var s = root.jhDrawPaint(d, { w: g.W + g.left, h: g.H, sel: S.sel === d.id });
        out += s == null ? shape(d, g, L.H) : s;
      });
      out += root.jhDrawOverlay(g.W + g.left, g.H) || "";
      if (zoomBox && zoomBox.b) out += '<rect x="' + Math.min(zoomBox.a.x, zoomBox.b.x) + '" y="0" width="' + Math.abs(zoomBox.b.x - zoomBox.a.x) + '" height="' + g.H + '" fill="rgba(247,147,26,.12)" stroke="#f7931a"/>';
      L.svg.innerHTML = '<defs><clipPath id="jhdk-clip"><rect x="0" y="0" width="' + Math.max(0, g.W + g.left) + '" height="' + Math.max(0, g.H) + '"/></clipPath></defs><g clip-path="url(#jhdk-clip)">' +
        '<rect class="jhdk-catch" x="0" y="0" width="' + Math.max(0, g.W + g.left) + '" height="' + Math.max(0, g.H) + '" fill="rgba(0,0,0,0.001)"/>' + out + "</g>";
    },
    mode: function (L) {
      var z = S.tool === "zoom" || S.tool === "eraser";
      L.svg.classList.toggle("on", z); L.svg.classList.toggle("erase", S.tool === "eraser");
      L.svg.style.cursor = S.tool === "eraser" ? "not-allowed" : z ? "crosshair" : "";
      try { L.H.chart.applyOptions({ crosshair: { vertLine: { visible: S.tool !== "dot" }, horzLine: { visible: S.tool !== "dot" } } }); } catch (e) {}
    },
    down: function (e, xy) {
      if (e.button) return;
      if (S.tool === "eraser") { var hit = D.debug && D.debug.hitTest(xy.x, xy.y); if (hit && !S.lock) { e.preventDefault(); core.remove(hit.d.id); } return; }
      if (S.tool === "zoom") { e.preventDefault(); zoomBox = { a: xy, b: null }; try { lay().svg.setPointerCapture(e.pointerId); } catch (er) {} }
    },
    move: function (e, xy) { if (zoomBox) { zoomBox.b = xy; K._render(); } },
    up: function () {
      if (!zoomBox) return;
      var a = zoomBox.a, b = zoomBox.b, L = lay(); zoomBox = null;
      if (b && Math.abs(b.x - a.x) > 8) {
        var g = N.geom(L.H), f = g.L(Math.min(a.x, b.x)), t = g.L(Math.max(a.x, b.x));
        if (f != null && t != null && t - f >= 2) L.H.chart.timeScale().setVisibleLogicalRange({ from: f, to: t });
      }
      if (!S.stay) home(); else K._render();
    },
    magnet: function () { D.setMagnet((D.magnet() + 1) % 3); S.magnet = D.magnet(); },
    // headings and keys in a group's list
    list: function (f, gr) {
      var g = groups.filter(function (x) { return x.id === gr[0]; })[0]; if (!g || !g.sec) return;
      g.sec.forEach(function (s, i) {
        var first = f.querySelector('[data-tool="' + s[1].filter(function (id) { return !LEFT_OUT[id]; })[0] + '"]');
        if (!i) { f.querySelector(".h").textContent = s[0]; return; }
        if (first) { var h = doc.createElement("div"); h.className = "h sec"; h.textContent = s[0]; f.insertBefore(h, first); }
      });
      f.querySelectorAll("[data-tool]").forEach(function (r) {
        var k = D.KEYS[r.getAttribute("data-tool")]; if (!k) return;
        var b = doc.createElement("kbd"); b.textContent = k; r.insertBefore(b, r.querySelector(".st"));
      });
    },
    lead: function () { return '<button type="button" class="shb" data-act="sheet" title="Every drawing tool">' + K.ICONS.brush + "<span>Draw</span></button>"; },
    sheet: function () { if (D.openSheet) D.openSheet(); },
    key: function (e) {
      var k = String(e.key || "").toLowerCase(), cm = e.ctrlKey || e.metaKey;
      if (e.key === "Escape") {
        if (doc.querySelector("#jhdp-pop,#jhdp-dlg,#jhdp-text,#jhdp-sheet")) return;
        N.closeFly();
        if (S.tool !== "cursor") { home(); e.stopPropagation(); } else if (S.sel) select(null);
        return;
      }
      if ((e.key === "Delete" || e.key === "Backspace") && S.sel) {
        e.preventDefault(); e.stopPropagation();
        var d = S.drawings.filter(function (x) { return x.id === S.sel; })[0];
        if (S.lock || (d && d.lock)) N.toast("This drawing is locked"); else core.remove(S.sel);
        return;
      }
      if (cm && k === "z" && !e.shiftKey && S.undo.length) { e.preventDefault(); e.stopPropagation(); K.undo(); return; }
      if (cm && (k === "y" || (k === "z" && e.shiftKey)) && S.redo.length) { e.preventDefault(); e.stopPropagation(); K.redo(); return; }
      if (e.altKey && !cm) {
        var t = { KeyT: "trend", KeyH: "hline", KeyV: "vline", KeyF: "fib", KeyR: "rect", KeyE: "eraser" }[e.code];
        if (t) { e.preventDefault(); e.stopPropagation(); setTool(t); }
      }
    }
  };
  // the few shapes the main chart's engine draws itself: regression trend, arcs and areas
  function shape(d, g, H) {
    var P = d.points.map(function (q) { return { x: g.x(q.time), y: g.y(q.price), t: q.time, p: q.price }; }), c = d.color || "#ffffff", s = "";
    if (P.some(function (q) { return !isFinite(q.x) || !isFinite(q.y); })) return "";
    if (d.kind === "regtrend") s = N.paintReg(d, g, H, P, c);
    else if (root.JHArcAreas) s = root.JHArcAreas.paint(d.kind, P, { w: g.W + g.left, h: g.H, color: d.cpick ? d.color : "", bars: g.T.bars, xy: function (t, p) { return { x: g.x(K._geom.toNum(t)), y: g.y(p) }; } });
    if (S.sel === d.id) P.forEach(function (q) { s += '<circle cx="' + q.x.toFixed(1) + '" cy="' + q.y.toFixed(1) + '" r="5.5" fill="#0b0e13" stroke="' + c + '" stroke-width="2"/>'; });
    return '<g data-dp="' + d.id + '">' + s + "</g>";
  }
  function css() {
    var st = doc.createElement("style"); st.id = "jhpd-css";
    st.textContent = "#jhdk-rail button.on{color:#f7931a;background:rgba(247,147,26,.16)}#jhdk-rail button.tog.on{color:#111;background:#f7931a}#jhdk-bar button.on{color:#f7931a;background:rgba(247,147,26,.16)}" +
      "#jhdk-fly{min-width:264px;background:#0d1117;border-color:#262c36;border-radius:10px;font:13px 'IBM Plex Sans',system-ui,sans-serif;max-height:calc(100vh - 16px);overflow-y:auto}#jhdk-fly .h{font:11px 'IBM Plex Sans',system-ui,sans-serif;letter-spacing:.06em;color:#8b95a3;padding:8px 10px 6px}#jhdk-fly .h.sec{border-top:1px solid #262c36;margin-top:5px}" +
      "#jhdk-fly .it{padding:7px 10px;border-radius:7px}#jhdk-fly .it:hover{background:#1c232d}#jhdk-fly .it.on{color:#f7931a;background:rgba(247,147,26,.14)}#jhdk-fly kbd{font:11px 'IBM Plex Sans',system-ui,sans-serif;color:#8b95a3;background:none;border:0;box-shadow:none}#jhdk-props{display:none!important}" +
      "#jhdk-bar .shb{display:none;gap:5px;padding:0 10px;color:#f7931a}@media(max-width:700px){#jhdk-bar .shb{display:flex}}";
    (doc.head || doc.documentElement).appendChild(st);
  }
  function take() {
    K = root.JHDrawKit; Q = root.JHChartQuickbar; D = root.JHDrawPro;
    if (!K || !K._takeover || !Q || !D || !doc.getElementById("jhdk-rail")) return false;
    N = K._in; S = K._state;
    if (!N.ensureLayer()) return false;
    var had = null; try { had = JSON.parse(N.ls("jh-dk-favs") || "null"); } catch (e) {}
    var fk = "jh-dk-favs-v2";
    if (!N.ls(fk) && Array.isArray(had)) N.ls(fk, JSON.stringify(had.map(function (t) { return KIND[t]; }).filter(Boolean)));
    for (var i = 0; i < K.DEF_FAVS.length; i++) K.DEF_FAVS[i] = KIND[K.DEF_FAVS[i]] || K.DEF_FAVS[i];
    css();
    K._takeover(host, "cursor", fk);
    S.magnet = Math.max(0, Math.min(2, +(N.ls("jh-dp-magnet") || 0) || 0));
    Q.favs = K.favs; Q.setFavs = K.setFavs;
    groups = [{ id: "all", n: "All", tools: Q.TOOLS.filter(function (t) { return !LEFT_OUT[t[0]]; }).map(function (t) { return [t[0], "", t[1]]; }) }];
    railGroups();
    load(lay().H.sym);
    root.jhDrawCore = core; root.jhSetTool = setTool;
    // a press on the empty chart lets go of the selected drawing (a press on a drawing never gets here)
    var at = null;
    doc.addEventListener("pointerdown", function (e) { var el = core.el(); at = el && el.contains(e.target) ? { x: e.clientX, y: e.clientY } : null; });
    doc.addEventListener("click", function (e) { if (at && S.sel && Math.hypot(e.clientX - at.x, e.clientY - at.y) < 4) select(null); at = null; });
    N.applyMode(); K._render();
    root.JHProDraw = { VERSION: VERSION, convert: convert, core: core };
    return true;
  }
  var n = 0;
  (function wait() { if (take()) return; if (++n < 600) setTimeout(wait, 200); })();
})(typeof window !== "undefined" ? window : this);
