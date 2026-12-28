/* jh-watch-rail.js 3.0.0 -- an icon for each of Khalid's TradingView watchlists, on the right side, opposite GO.
 *
 * Khalid, 2026-12-26 01:33 UTC: "My tradingview watchlists such as blackswan and others have great barometers to predict all kind of
 * stuff. Make sure you materialize them and create an icon for each one on the right hand side the opposite from where go.icon is".
 *
 * Khalid, 2026-12-27 23:57 UTC: "Also add a design for my tradingview watchlist just like GO Design also sort tradingview by color tag and
 * that should be the first icons in there". So the bar opens with WL (as the left one opens with GO), then one icon for each of TradingView's
 * seven colors, then the lists and the kinds of list. WL opens the same icons as named tiles, two beside each other, as under GO. Any icon
 * goes anywhere. A color opens its own list with live prices. On the site every page has the menu at its right edge, opposite GO (menu()).
 *
 * One file, two places, byte for byte (tests/watch-rail.test.js checks they match):
 *   - the site:        /jh-watch-rail.js, the chart's right rail and the tiles on barometers.html
 *   - the Windows app: desktop/src/shared/watchrail.js, the app's right bar, on every page (desktop/src/renderer/shell.js)
 *
 * 14:36 UTC the same day: "with the watchlists that say predict at the top of the icons and also i should move icons".
 *
 * 499 icons do not fit one screen, so the bar holds: WL, the colors, the lists with "predict" in their name, the lists whose record holds, his
 * main warning lists, then one icon for each kind of list. An icon moves where he drags it (on a touch screen: hold it first; with keys: Alt and
 * an arrow), and the order is kept on that computer. A kind opens a panel with every one of its lists, each with its own icon (its letters, its kind's sign, its reading).
 * The pin beside a list puts its icon on the bar itself, or takes it off. The icons under GO are not touched.
 * Reads data/watch-barometers.json (scripts/watch_barometers, once a day). Every click opens /barometers.html#l=<list>.
 */
(function (root) {
  "use strict";
  var DOC = "/data/watch-barometers.json", PAGE = "/barometers.html", PINS = "jh-watch-pins";
  /* kind of list: colour and sign, 24 x 24 strokes like the icons under GO */
  var G = {
    CR: ["248,113,113", '<path d="M4 13c1.5-6 6-9 9-8 2.6.9 1.5 4-.5 4.5-2 .6-2 3 0 4.5 3 2 7 1.5 7.5 6H7c-2 0-3.5-3-3-7z"/><circle cx="12.5" cy="7" r=".6"/>'],
    TB: ["250,204,21", '<path d="M3 18l5-9 4 6 4-10 5 9"/><path d="M14 5h4M6 20h4"/>'],
    GL: ["56,189,248", '<path d="M12 3c4 5 6 8 6 11a6 6 0 0 1-12 0c0-3 2-6 6-11z"/><path d="M9 14.5a3 3 0 0 0 3 3"/>'],
    FD: ["134,239,172", '<path d="M3 9l9-5 9 5zM5 9v8M9.5 9v8M14.5 9v8M19 9v8M3 20h18"/>'],
    DX: ["74,222,128", '<path d="M16 8c-.6-1.5-2.2-2.3-4-2.3-2.4 0-4 1.2-4 3 0 4 8 2 8 6 0 1.9-1.7 3.2-4 3.2-2 0-3.6-.9-4.2-2.5M12 3v18"/>'],
    FX: ["192,132,252", '<path d="M4 8h13l-3-3M20 16H7l3 3"/>'],
    CD: ["251,146,60", '<rect x="3" y="6" width="18" height="12" rx="2"/><path d="M3 10h18M7 15h4"/>'],
    BD: ["147,197,253", '<path d="M6 3h9l4 4v14H6zM15 3v4h4"/><path d="M9 12h7M9 16h5"/>'],
    RT: ["96,165,250", '<path d="M4 4v16h16"/><path d="M7 17c2-7 6-10 13-11"/>'],
    RO: ["244,114,182", '<path d="M12 4v16M8 20h8M4 8l8-2 8 2"/><path d="M4 8l-2 5h4zM20 8l-2 5h4z"/>'],
    US: ["129,140,248", '<path d="M6 21V4M6 5h12l-2.5 3.5L18 12H6"/>'],
    WE: ["45,212,191", '<circle cx="12" cy="12" r="8.5"/><path d="M3.5 12h17M12 3.5c3 3 3 14 0 17M12 3.5c-3 3-3 14 0 17"/>'],
    IN: ["253,164,175", '<path d="M12 20v-9M12 11c0-4 3-6 7-6 0 4-3 6-7 6zM12 14c0-3-2.5-5-6-5 0 3 2.5 5 6 5z"/>'],
    JB: ["165,180,252", '<circle cx="9" cy="8" r="3"/><path d="M3.5 19c.5-4 2.5-6 5.5-6s5 2 5.5 6"/><path d="M16 6.5a2.5 2.5 0 0 1 0 5M17 14c2 .6 3.2 2.2 3.5 5"/>'],
    MF: ["203,213,225", '<path d="M3 20V9l5 4V9l5 4V5h4l1 15zM3 20h18"/>'],
    HS: ["252,211,77", '<path d="M4 11l8-7 8 7M6 10v10h12V10M10 20v-5h4v5"/>'],
    CM: ["217,119,6", '<path d="M7 9l2-4h6l2 4zM3 19l2-5h6l2 5zM11 19l2-5h6l2 5z"/>'],
    CY: ["251,191,36", '<path d="M8 5h6a3 3 0 0 1 0 6.5H8zM8 11.5h7a3.3 3.3 0 0 1 0 6.5H8zM8 5v13M10.5 3v2M13.5 3v2M10.5 18v2.5M13.5 18v2.5"/>'],
    BS: ["34,211,238", '<path d="M4 20v-6M8 20V9M12 20v-9M16 20V5M20 20V8"/>'],
    CT: ["110,231,183", '<path d="M12 21c-4-5-6-8-6-11a6 6 0 0 1 12 0c0 3-2 6-6 11z"/><circle cx="12" cy="10" r="2.2"/>'],
    IX: ["125,211,252", '<path d="M3 17l5-5 4 3 8-9"/><path d="M15 6h5v5"/>'],
    ET: ["216,180,254", '<path d="M12 3l9 5-9 5-9-5zM3 12l9 5 9-5M3 16l9 5 9-5"/>'],
    ST: ["190,242,100", '<rect x="4" y="8" width="16" height="11" rx="2"/><path d="M9 8V5h6v3M4 13h16"/>'],
    MX: ["148,163,184", '<circle cx="6" cy="12" r="1.5"/><circle cx="12" cy="12" r="1.5"/><circle cx="18" cy="12" r="1.5"/>'],
    CO: ["226,232,240", '<path d="M4 6h9v12H4l3-6zM16 6h4v12h-4"/>'],
    ALL: ["77,163,255", '<path d="M4 17a8 8 0 1 1 16 0"/><path d="M12 17l4-6"/><circle cx="12" cy="17" r="1"/>'],
    REC: ["252,211,77", '<circle cx="12" cy="14.5" r="6"/><path d="M8.5 9.600L5.5 3h4l2.5 5.400L14.5 3h4l-3 6.6"/><path d="M9.8 14.600l1.6 1.6 3-3.2"/>']
  };
  /* TradingView's seven color flags, in TradingView's order; a ticker has one color at most */
  var COLORS = [["red", "242,54,69", "RED"], ["blue", "71,122,255", "BLUE"], ["green", "24,176,148", "GREEN"], ["orange", "255,152,0", "ORNG"], ["purple", "186,85,211", "PURP"], ["cyan", "0,188,212", "CYAN"], ["pink", "255,92,150", "PINK"]], CO = {};
  COLORS.forEach(function (c) { CO[c[0]] = c; G["c:" + c[0]] = [c[1], '<path fill="currentColor" d="M5 5.5h14l-4 6.5 4 6.500H5z"/>']; });
  function color(x) { var m = x.co ? [0, x.co] : /^(red|blue|green|orange|purple|cyan|pink) list$/i.exec(x.n0 || x.n || ""); m = m && m[1].toLowerCase(); return m && CO[m] ? m : ""; }
  function sign(x) { var c = color(x); return c ? "c:" + c : x.g; }
  /* the name he gave a list (jh-names.js), else its own; what a list is about is always read from its own name */
  function lid(x) { var c = color(x); return c ? "c:" + c : String(x.id); }
  function nm(x) { var N = root.JHNames, u = x.n0 || x.n || ""; return N && N.l && N.l(lid(x)) || u; }
  function code(x) { var c = color(x); return c ? CO[c][2] : x.t; }
  function cap(w) { return w.charAt(0).toUpperCase() + w.slice(1); }
  /* his main warning lists, on the bar from the first day */
  var MAIN = ["SWAN", "RED", "TOPI", "BOT", "CRIS", "LEVR", "SPPR", "RORO", "GLPR", "RALY"];
  var LEVEL = { dxy: 1, eur: 1, jpy: 1, us2y: 1, us10y: 1, gold: 1, oil: 1, cpi: 1, credit: 1 };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"]/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]; }); }
  function rgb(g) { return (G[g] || G.MX)[0]; }
  function svg(g) { return '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + (G[g] || G.MX)[1] + "</svg>"; }
  /* what a reading says, and its colour: orange to red at the end that is bad news, blue at the other */
  function state(x) {
    var v = x.v;
    if (typeof v !== "number") return { w: x.e ? "Stopped " + ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"][+x.e[1].slice(5, 7) - 1] + " " + x.e[1].slice(0, 4) : "No live rows", c: "#7b8290" };
    var i = v >= 80 ? 4 : v >= 60 ? 3 : v > 40 ? 2 : v > 20 ? 1 : 0;
    if (x.f === "a") return { w: ["Calm", "Low", "Middle", "High", "Alarm"][i], c: ["#338ced", "#6fb2ff", "#a6acb8", "#ff9458", "#ff5d5d"][i] };
    if (x.k === "w" || LEVEL[x.s]) return { w: ["Very low", "Low", "Middle", "High", "Very high"][i], c: ["#e76624", "#ff9458", "#a6acb8", "#6fb2ff", "#338ced"][i] };
    return { w: ["Weak", "Soft", "Middle", "Firm", "Strong"][i], c: ["#ff5d5d", "#ff9458", "#a6acb8", "#6fb2ff", "#338ced"][i] };
  }
  var VERDICT = { before: "Came before", "with": "Moves with it", none: "No steady signal", short: "Too short to judge", blank: "No live rows" };
  var ABOUT = { spx: "S&P 500", world: "World stocks", em: "Emerging markets", china: "Shanghai stocks", hsi: "Hong Kong stocks", nikkei: "Nikkei", btc: "Bitcoin", gold: "Gold", oil: "Oil", copper: "Copper", dxy: "Dollar", eur: "Euro", jpy: "Dollar-yen", us2y: "US 2-year yield", us10y: "US 10-year yield", credit: "Credit spreads", cpi: "US inflation", housing: "US home building", rec: "US business activity" };
  /* the call of the whole list, in two or three words: what all its tickers together point to. w: words, d: 1 up, -1 down, 0 no side */
  function call(x) {
    var c = x.c;
    if (!Array.isArray(c) || c[0] == null) return null;
    /* a list whose record holds is called on what it held for, and only on a side that did better than usual in both periods */
    if (c[4]) { var f = c[4] === "fall" || c[4] === "recession", w = f ? (c[4] === "fall" ? "S&P 500 falls" : "recessions") : ABOUT[c[4]] || c[4]; return !c[5] ? { d: 0, held: 1, w: (f && c[4] === "fall" ? "S&P 500" : w) + ": no side" } : { d: f ? -c[5] : c[5], held: 1, proven: 1, w: f ? (c[5] > 0 ? "more " : "fewer ") + w + " ahead" : w + (c[5] > 0 ? " up next" : " down next") }; }
    if (x.k !== "b") return { d: c[0], w: c[0] > 0 ? "rising" : c[0] < 0 ? "falling" : "mixed" };
    return { d: c[0], w: (ABOUT[x.s] || "S&P 500") + (c[0] > 0 ? " up" : c[0] < 0 ? " down" : ": no side") };
  }
  /* the list's own question answered in words; empty for a document written before it had them */
  function said(x) { return x.ans && x.ans[2] || ""; }
  function votes(x) { var c = x.c || []; return c[1] + c[2] + c[3] ? c[1] + " up, " + c[2] + " down" : ""; }
  function tile(x, big) {
    return '<span class="wb-tag' + (big ? " big" : "") + '" style="color:rgb(' + rgb(sign(x)) + ");border-color:rgba(" + rgb(sign(x)) + ',.45)">' + svg(sign(x)) + "<b>" + esc(code(x)) + "</b></span>";
  }
  function tip(x) {
    var s = state(x), c = call(x);
    return nm(x) + (nm(x) !== (x.n0 || x.n) ? "\n" + (x.n0 || x.n) : "") + "\n" + (said(x) ? (x.ask ? x.ask + "\n" : "") + said(x) + (votes(x) ? " (" + votes(x) + " of " + x.r + " tickers)" : "") + "\n" + (x.dp ? x.dp[0].split(". ").slice(1).join(". ") + "\n" : "") : c ? "The call: " + c.w + " (" + votes(x) + " of " + x.r + " tickers)\n" : "") + (x.v == null ? s.w : s.w + ", " + x.v + " of 100" + (x.a != null ? " (" + x.a + " a month ago)" : "")) + (x.vd && VERDICT[x.vd] ? "\nRecord: " + VERDICT[x.vd].toLowerCase() : "");
  }
  function href(x) { return PAGE + "#l=" + encodeURIComponent(x.id); }

  /* ---------- the pins: his own choice of icons and their order ---------- */
  /* on, off: lists he put on or took off the bar. all: every icon in his order (version 3); order and kinds: what versions 1 and 2 kept. ts: when. */
  function tidy(p) { var a = function (x, n) { return (Array.isArray(x) ? x : []).filter(function (y) { return typeof y === "string" && y.length < 60; }).slice(0, n); }; p = p && typeof p === "object" ? p : {}; return { on: a(p.on, 60), off: a(p.off, 200), order: a(p.order, 200), kinds: a(p.kinds, 60), all: a(p.all, 300), ts: Math.max(0, Math.round(+p.ts || 0)) }; }
  function pins() { try { return tidy(JSON.parse(root.localStorage.getItem(PINS) || "{}")); } catch (e) { return tidy({}); } }
  var heard = [];
  function write(p) { try { root.localStorage.setItem(PINS, JSON.stringify(p)); } catch (e) {} }
  function keep(p) { p = tidy(p); p.ts = Date.now(); write(p); heard.forEach(function (f) { f(p); }); }
  /* the same order from his other computer, his phone or his account: the newer one stays */
  function take(rec) { var p = tidy(rec); if (p.ts <= pins().ts) return false; write(p); return true; }
  function predicts(x) { return /predict/i.test(x.n0 || x.n || ""); }
  /* his own order first; what he never moved keeps its usual place after the icon it usually follows */
  function ordered(usual, his) {
    var out = his.filter(function (id, i) { return usual.indexOf(id) >= 0 && his.indexOf(id) === i; });
    if (!out.length) return usual.slice();
    usual.forEach(function (id, i) { if (out.indexOf(id) < 0) { var j = i; while (j > 0 && out.indexOf(usual[j - 1]) < 0) j--; out.splice(j > 0 ? out.indexOf(usual[j - 1]) + 1 : 0, 0, id); } });
    return out;
  }
  function colors(doc) { var by = {}; (doc.lists || []).forEach(function (x) { var c = color(x); if (c) by[c] = x; }); return COLORS.map(function (c) { return by[c[0]]; }).filter(Boolean); }
  /* the lists on the bar; a color has its own icon, so it is not here a second time */
  function onBar(doc) {
    var p = pins(), by = {}, out = [], seen = {};
    (doc.lists || []).forEach(function (x) { by[x.id] = x; });
    function add(x) { if (x && !seen[x.id] && !color(x) && p.off.indexOf(x.id) < 0) { seen[x.id] = 1; out.push(x); } }
    p.on.forEach(function (id) { add(by[id]); });
    (doc.lists || []).filter(predicts).sort(function (a, b) { return (a.vd === "before" ? 0 : 1) - (b.vd === "before" ? 0 : 1) || (a.n.toLowerCase() < b.n.toLowerCase() ? -1 : 1); }).forEach(add);
    (doc.lists || []).filter(function (x) { return x.vd === "before"; }).forEach(add);
    MAIN.forEach(function (t) { add((doc.lists || []).filter(function (x) { return x.t === t; })[0]); });
    return ordered(out.map(function (x) { return x.id; }), p.order).map(function (id) { return by[id]; });
  }
  /* a color without a kind of its own is not an unnamed list any more */
  function inKind(x, k) { return x.g === k && !(color(x) && (k === "MX" || k === "CO")); }
  function kinds(doc) {
    var n = {};
    (doc.lists || []).forEach(function (x) { if (inKind(x, x.g)) n[x.g] = (n[x.g] || 0) + 1; });
    var by = {}, L = (doc.groups || []).filter(function (g) { by[g[0]] = g; return n[g[0]]; }).map(function (g) { return g[0]; });
    return ordered(L, pins().kinds).map(function (k) { return [k, by[k][1], n[k]]; });
  }
  /* every icon in the order it is shown: the colors first, his lists, then the kinds, unless he moved them */
  function icons(doc) {
    var by = {}, usual = [];
    function add(o) { by[o.id] = o; usual.push(o.id); }
    colors(doc).forEach(function (x) { var c = color(x); add({ id: "c:" + c, g: "c:" + c, x: x, b: CO[c][2], label: root.JHNames && root.JHNames.l && root.JHNames.l("c:" + c) || cap(c), n: x.m || x.r, tip: cap(c) + " color tag, " + (x.m || x.r) + " tickers\n" + tip(x).split("\n").slice(1).join("\n") }); });
    onBar(doc).forEach(function (x) { add({ id: "l:" + x.id, g: x.g, x: x, b: x.t, label: nm(x), tip: tip(x) }); });
    kinds(doc).forEach(function (k) { add({ id: "k:" + k[0], g: k[0], k: k[0], b: String(k[2]), label: k[1], n: k[2], tip: k[1] + ", " + k[2] + " lists" }); });
    return ordered(usual, pins().all).map(function (id) { return by[id]; });
  }
  /* the order the first two versions kept: lists among lists, kinds among kinds */
  function arrange(lists, groups) { var p = pins(); if (lists) p.order = lists; if (groups) p.kinds = groups; keep(p); }
  function settle(all) { var p = pins(); p.all = all; keep(p); }
  function moved() { var p = pins(); return !!(p.order.length || p.kinds.length || p.on.length || p.off.length || p.all.length); }
  function usual() { keep({}); }
  function pin(doc, id) {
    var p = pins(), on = onBar(doc).some(function (x) { return x.id === id; }), not = function (x) { return x !== id && x !== "l:" + id; };
    p.on = p.on.filter(not); p.off = p.off.filter(not); p.order = p.order.filter(not); p.all = p.all.filter(not);
    if (on) p.off.push(id); else { p.on.unshift(id); if (p.order.length) p.order.unshift(id); }
    keep(p);
    return !on;
  }

  /* ---------- drawing ---------- */
  function attr(o, open) { return ' data-wr-i="' + esc(o.id) + '"' + (o.k ? ' data-wr-g="' + o.k + '"' : ' data-wr-l="' + esc(o.x.id) + '"') + ' style="--qc:' + rgb(o.g) + '" title="' + esc(o.tip) + '"' + (o.k && o.k === open ? ' aria-expanded="true"' : ""); }
  function mark(o) { return o.x && !color(o.x) ? '<i style="background:' + state(o.x).c + '"></i>' + (o.x.vd === "before" ? '<u title="Its record holds"></u>' : "") : ""; }
  function railHtml(doc, open) {
    return '<button type="button" class="wr-go' + (open === "WL" || open === "ALL" ? " on" : "") + '" data-wr-g="WL" title="' + esc("Your " + (doc.lists || []).length + " watchlists, by color and by kind") + '" aria-label="All your watchlists"><b>WL</b></button>' +
      icons(doc).map(function (o) { return '<button type="button" class="' + (o.k ? "wr-k" : "wr-l") + (o.k && o.k === open ? " on" : "") + '"' + attr(o, open) + ' aria-label="' + esc(o.x ? o.label + ", " + state(o.x).w : o.tip) + '">' + svg(o.g) + "<b>" + esc(o.b) + "</b>" + mark(o) + "</button>"; }).join("");
  }
  /* the same icons with their names, two beside each other, as the ones under GO */
  function tilesHtml(doc, open) {
    return '<div class="wr-tiles">' + icons(doc).map(function (o) { return '<button type="button" class="wr-tile"' + attr(o, open) + ">" + svg(o.g) + "<span>" + esc(o.label) + "</span>" + (o.n ? "<em>" + o.n + "</em>" : "") + mark(o) + "</button>"; }).join("") + "</div>" +
      '<button type="button" class="wr-every" data-wr-g="ALL">Every list, by name (' + (doc.lists || []).length + ")</button>" + (moved() ? '<button type="button" class="wr-every dash" data-wr-usual="1">&#8634; Default icon order</button>' : "") +
      '<p class="wr-t">A color holds the tickers you flagged with it in TradingView. Drag an icon to move it. On a touch screen, hold it first.</p>';
  }
  function rank(x) { return (color(x) ? -9000 + COLORS.indexOf(CO[color(x)]) * 100 : 0) + (predicts(x) ? -5000 : 0) + (x.vd === "before" ? 0 : x.vd === "with" ? 1 : x.vd === "blank" ? 3 : 2) * 1000 * (color(x) ? 0 : 1) - Math.abs((x.v == null ? 50 : x.v) - 50); }
  function panelRows(doc, open, q) {
    var p = {}, words = String(q || "").toLowerCase().split(/\s+/).filter(Boolean);
    onBar(doc).forEach(function (x) { p[x.id] = 1; });
    var L = (doc.lists || []).filter(function (x) {
      if (open !== "ALL" && open !== "WL" && open !== "REC" && !inKind(x, open) && !words.length) return false;
      var t = (nm(x) + " " + (x.n0 || x.n) + " " + x.l + " " + x.t).toLowerCase();
      return words.every(function (w) { return t.indexOf(w) >= 0; });
    }).sort(function (a, b) { return rank(a) - rank(b) || (a.n < b.n ? -1 : 1); });
    return L.map(function (x) {
      var s = state(x);
      return '<div class="wr-r"><button type="button" class="wr-o" data-wr-l="' + esc(x.id) + '" title="' + esc(tip(x)) + '">' + tile(x) + '<span class="wr-n">' + esc(nm(x)) + "<em>" + (x.vd === "before" ? '<strong>Came before</strong> · ' : "") + esc(said(x) || (call(x) ? call(x).w : s.w)) + '</em></span><span class="wr-v" style="color:' + s.c + '">' + (x.v == null ? "–" : x.v) + "</span></button>" +
        (color(x) ? '<span class="wr-p"></span></div>' : '<button type="button" class="wr-p' + (p[x.id] ? " on" : "") + '" data-wr-pin="' + esc(x.id) + '" title="' + (p[x.id] ? "Take its icon off the bar" : "Put its icon on the bar") + '" aria-label="' + (p[x.id] ? "Unpin" : "Pin") + '"><svg viewBox="0 0 24 24" width="14" height="14" fill="' + (p[x.id] ? "currentColor" : "none") + '" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round"><path d="M9 3h6l-1 6 4 4H6l4-4zM12 13v8"/></svg></button></div>');
    }).join("") || '<div class="wr-none">No list by that name.</div>';
  }
  function body(doc, open, q) { return open === "WL" && !String(q || "").trim() ? tilesHtml(doc, open) : panelRows(doc, open, q); }
  function title(doc, open) { var g = (doc.groups || []).filter(function (x) { return x[0] === open; })[0]; return g ? g[1] : open === "WL" ? "Your watchlists" : "Every list"; }
  function panelHtml(doc, open, q) {
    return '<div class="wr-h" style="--qc:' + rgb(open === "WL" ? "ALL" : open) + '">' + (open === "WL" ? "<b>WL</b>" : '<button type="button" class="wr-x" data-wr-g="WL" title="Back to all icons" aria-label="Back to all icons">&#8249;</button>' + svg(open)) + "<span>" + esc(title(doc, open)) + '</span><a href="' + PAGE + '" data-wr-page="1">Full page</a><button type="button" class="wr-x" data-wr-close="1" title="Close" aria-label="Close">&#10005;</button></div>' +
      '<input class="wr-q" type="search" placeholder="Find one of ' + (doc.lists || []).length + ' lists" aria-label="Find a list" autocomplete="off" value="' + esc(q || "") + '"><div class="wr-b">' + body(doc, open, q) + "</div>";
  }
  var CSS = ".wr-bar{display:flex;flex-direction:column;align-items:center;gap:4px;overflow-y:auto;overflow-x:hidden;scrollbar-width:none;padding:5px 0 10px;min-height:0;flex:1 1 0;width:100%}.wr-bar::-webkit-scrollbar{display:none}" +
    ".wr-bar button{flex:none;position:relative;width:38px!important;height:38px!important;border:1px solid rgba(var(--qc),.35)!important;border-radius:8px;background:linear-gradient(90deg,rgba(var(--qc),.17),rgba(var(--qc),.05))!important;color:rgb(var(--qc));cursor:pointer;display:flex!important;flex-direction:column;align-items:center;justify-content:center;gap:1px;padding:0;box-sizing:border-box;touch-action:manipulation}.wr-bar button:hover{border-color:rgba(var(--qc),.8)!important}.wr-bar button.on{border-color:rgba(var(--qc),.95)!important;box-shadow:inset -3px 0 0 rgb(var(--qc))}" +
    ".wr-bar svg{width:17px;height:17px}.wr-bar b{font:700 9px/1.1 'IBM Plex Mono',Consolas,monospace;color:#d5d9e2}.wr-l i{position:absolute;left:2px;top:7px;bottom:7px;width:3px;border-radius:2px}.wr-l u,.wr-tile u{position:absolute;right:3px;top:3px;width:6px;height:6px;border-radius:50%;background:#fcd34d}" +
    ".wr-bar button.wr-go{--qc:77,163,255}.wr-go b,.wr-h>b{font:800 11px/1 'IBM Plex Mono',Consolas,monospace!important;letter-spacing:.06em;color:#08111f!important;background:#4da3ff;padding:4px 5px;border-radius:4px}" +
    ".wr-panel{background:#0f1218;color:#d1d4dc;display:flex;flex-direction:column;font:13px/1.35 Inter,'Segoe UI',system-ui,sans-serif}.wr-panel *{box-sizing:border-box}.wr-h{display:flex;align-items:center;gap:8px;min-height:46px;padding:6px 10px 6px 12px;border-bottom:1px solid #232733;color:rgb(var(--qc));background:linear-gradient(90deg,rgba(var(--qc),.18),rgba(var(--qc),.03))}.wr-h span{flex:1;font-weight:700;color:#e8ebf1}.wr-h a{color:#4da3ff;font-size:12px;text-decoration:none}.wr-x{border:0;background:transparent;color:#a6acb8;cursor:pointer;font-size:14px;min-width:30px;height:32px;padding:0}.wr-h>.wr-x:first-child{font-size:22px;margin-left:-8px}" +
    ".wr-q{margin:10px 12px 8px;padding:8px 10px;border:1px solid #2a2e39;border-radius:8px;background:#0b0c0f;color:#e8ebf1;font:inherit;font-size:14px}.wr-b{overflow-y:auto;flex:1;padding:0 6px 14px;min-height:0;overscroll-behavior:contain}.wr-r{display:flex;align-items:center}.wr-o{flex:1;min-width:0;display:flex;align-items:center;gap:10px;text-align:left;border:0;background:transparent;color:inherit;font:inherit;padding:5px 6px;border-radius:8px;cursor:pointer}.wr-o:hover{background:#1a1f2a}" +
    ".wr-n{flex:1;min-width:0;font-size:12.5px;overflow:hidden;display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow-wrap:anywhere}.wr-n em{display:block;font-style:normal;color:#8a91a0;font-size:11px}.wr-n strong{color:#fcd34d;font-weight:600}.wr-v{font-weight:700;font-size:15px}.wr-p{border:0;background:transparent;color:#5b6270;cursor:pointer;padding:6px;width:26px;flex:none}.wr-p:hover,.wr-p.on{color:#fcd34d}.wr-none{padding:14px;color:#8a91a0}.wr-t{margin:10px 6px 0;color:#8a91a0;font-size:11.5px;line-height:1.45}" +
    ".wr-tiles{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:5px;padding:0 6px}.wr-tile{position:relative;display:flex;align-items:center;gap:7px;min-width:0;min-height:40px;padding:4px 8px 4px 9px;border:1px solid rgba(var(--qc),.35);border-radius:8px;background:linear-gradient(90deg,rgba(var(--qc),.17),rgba(var(--qc),.04));color:#e8e2d4;font:600 11.5px/1.2 Inter,'Segoe UI',system-ui,sans-serif;text-align:left;cursor:pointer;user-select:none;-webkit-user-select:none;-webkit-touch-callout:none;touch-action:manipulation}.wr-tile:hover,.wr-tile:focus-visible{border-color:rgba(var(--qc),.85)}.wr-tile svg{flex:none;width:17px;height:17px;color:rgb(var(--qc))}.wr-tile span{flex:1;min-width:0;overflow:hidden;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow-wrap:anywhere}.wr-tile em{font:500 11px/1 'IBM Plex Mono',Consolas,monospace;color:#a6acb8}.wr-tile i{position:absolute;left:2px;top:8px;bottom:8px;width:3px;border-radius:2px}" +
    ".wr-every{display:block;width:calc(100% - 12px);margin:8px 6px 0;min-height:34px;padding:6px;border:1px solid #2a2e39;border-radius:8px;background:#12161e;color:#c3c8d2;font:600 12px/1.2 Inter,'Segoe UI',system-ui,sans-serif;cursor:pointer}.wr-every:hover{border-color:#4da3ff;color:#fff}.wr-every.dash{background:none;border-style:dashed;color:#8a91a0;font-weight:500}" +
    ".wr-drag{opacity:.95!important;box-shadow:0 0 0 1px #4da3ff,0 6px 16px rgba(0,0,0,.55)!important;z-index:2;cursor:grabbing!important}.wr-moving{touch-action:none!important;user-select:none}" +
    ".wr-panel .wb-tag{width:44px;height:40px;border-radius:9px;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:1px;border:1px solid;background:#0b0c0f;flex:none}.wr-panel .wb-tag svg{width:17px;height:17px}.wr-panel .wb-tag b{font:700 9.5px/1 'IBM Plex Mono',Consolas,monospace}" +
    ".wr-handle{position:fixed;top:50%;right:0;transform:translateY(-50%);width:24px;height:64px;padding:0;border:1px solid #24415f;border-right:0;border-radius:10px 0 0 10px;background:#0b1420;color:#4da3ff;font:800 10.5px/1 'IBM Plex Mono',Consolas,monospace;writing-mode:vertical-rl;letter-spacing:.12em;text-align:center;cursor:pointer;z-index:999995;box-shadow:-2px 0 10px rgba(0,0,0,.25)}.wr-handle:hover{border-color:#4da3ff;color:#fff}" +
    ".wr-back{position:fixed;inset:0;background:rgba(6,8,12,.55);opacity:0;pointer-events:none;transition:opacity .2s;z-index:999996}.wr-back.on{opacity:1;pointer-events:auto}.wr-drawer{position:fixed;right:0;top:0;bottom:0;width:min(330px,88vw);transform:translateX(102%);visibility:hidden;transition:transform .22s cubic-bezier(.4,0,.2,1),visibility 0s .22s;z-index:999998;border-left:1px solid #1c2330;box-shadow:-12px 0 34px rgba(0,0,0,.45);padding-bottom:env(safe-area-inset-bottom)}.wr-drawer.on{transform:none;visibility:visible;transition:transform .22s cubic-bezier(.4,0,.2,1)}@media print{.wr-handle,.wr-drawer,.wr-back{display:none!important}}";

  function style(d) { if (!d.getElementById("wr-css")) { var st = d.createElement("style"); st.id = "wr-css"; st.textContent = CSS; d.head.appendChild(st); } }
  /* one bar and its panel, wired. o: bar, panel (elements), load (→ Promise of the document), open(href, name), width(px of the panel or 0), lazy: read the document at the first opening only */
  function mount(o) {
    var d = o.bar.ownerDocument, S = { doc: null, open: null, q: "" }, M = null;
    style(d);
    function draw() { if (S.doc && !(M && M.up)) { var y = o.bar.scrollTop; o.bar.innerHTML = railHtml(S.doc, S.open); o.bar.scrollTop = y; } }
    function inside() { var b = o.panel.querySelector(".wr-b"); if (b && !(M && M.up)) { var y = b.scrollTop; b.innerHTML = body(S.doc, S.open, S.q); b.scrollTop = y; } }
    function panel(k) {
      S.open = k && k !== S.open ? k : null; S.q = "";
      o.panel.hidden = !S.open; if (S.open) o.panel.innerHTML = panelHtml(S.doc, S.open, "");
      draw(); if (o.width) o.width(S.open ? 340 : 0);
    }
    function go(id) { var x = S.doc.lists.filter(function (l) { return l.id === id; })[0]; if (x) o.open(href(x), nm(x)); }
    /* ---- moving an icon, on the bar or among the tiles: press and drag it, on a touch screen hold it first. The click that ends a drag opens nothing. */
    function mates(b) { return [].filter.call(b.parentNode.children, function (x) { return x.hasAttribute && x.hasAttribute("data-wr-i"); }); }
    function save(b) { settle(mates(b).map(function (x) { return x.getAttribute("data-wr-i"); })); }
    function pane() { return o.bar.contains(M.b) ? o.bar : o.panel.querySelector(".wr-b"); }
    function lift() { if (!M || M.up) return; M.up = true; M.b.classList.add("wr-drag"); M.box = pane(); M.box.classList.add("wr-moving"); try { M.b.setPointerCapture(M.id); } catch (e) {} }
    function place(x, y) {
      var L = mates(M.b), me = L.indexOf(M.b), best = null, bd = 1e9;
      L.forEach(function (it, i) {
        if (i === me) return;
        var q = it.getBoundingClientRect(), inn = x >= q.left && x <= q.right && y >= q.top && y <= q.bottom, far = inn ? -1 : Math.abs(x - q.left - q.width / 2) + Math.abs(y - q.top - q.height / 2) * 1.5;
        if (far < bd) { bd = far; best = { i: i, el: it, q: q }; }
      });
      if (!best || bd > 120) return;
      var mine = M.b.getBoundingClientRect(), row = Math.abs(mine.top - best.q.top) < 4, after = row ? x > best.q.left + best.q.width / 2 : y > best.q.top + best.q.height / 2;
      var ref = after ? best.el.nextSibling : best.el;
      if (ref === M.b || ref === M.b.nextSibling && ref) return;
      if (!ref && !M.b.nextSibling) return;
      M.b.parentNode.insertBefore(M.b, ref); M.changed = true;
    }
    function edge() {
      if (!M || !M.up) return;
      var q = M.box.getBoundingClientRect(), s = M.y < q.top + 34 ? -9 : M.y > q.bottom - 34 ? 9 : 0;
      if (s) { M.box.scrollTop += s; place(M.x, M.y); }
      M.f = root.requestAnimationFrame ? root.requestAnimationFrame(edge) : 0;
    }
    function drop(cancel) {
      if (!M) return;
      clearTimeout(M.t); if (M.f && root.cancelAnimationFrame) root.cancelAnimationFrame(M.f);
      var m = M; M = null;
      m.b.classList.remove("wr-drag"); if (m.box) m.box.classList.remove("wr-moving");
      if (m.up) { S.quiet = Date.now(); if (!cancel && m.changed) save(m.b); if (cancel || m.changed) { draw(); if (S.open === "WL") inside(); } }
    }
    function drags(el) {
      el.addEventListener("pointerdown", function (e) {
        var b = e.target.closest ? e.target.closest("[data-wr-i]") : null;
        if (!b || e.button) return;
        M = { b: b, id: e.pointerId, x0: e.clientX, y0: e.clientY, x: e.clientX, y: e.clientY, touch: e.pointerType === "touch" };
        if (M.touch) M.t = setTimeout(function () { lift(); edge(); }, 380);
      });
      el.addEventListener("pointermove", function (e) {
        if (!M || e.pointerId !== M.id) return;
        M.x = e.clientX; M.y = e.clientY;
        if (!M.up) { if (Math.abs(e.clientY - M.y0) + Math.abs(e.clientX - M.x0) < 6) return; if (M.touch) { drop(true); return; } lift(); edge(); }
        e.preventDefault(); place(e.clientX, e.clientY);
      });
      el.addEventListener("pointerup", function () { drop(false); });
      el.addEventListener("pointercancel", function () { drop(true); });
      el.addEventListener("touchmove", function (e) { if (M && M.up) e.preventDefault(); }, { passive: false });
      el.addEventListener("contextmenu", function (e) { if (M && M.touch) e.preventDefault(); });
      el.addEventListener("dragstart", function (e) { e.preventDefault(); });
      el.addEventListener("keydown", function (e) {
        var b = e.target, up = e.key === "ArrowUp" || e.key === "ArrowLeft";
        if (!e.altKey || !/^Arrow/.test(e.key) || !b.hasAttribute || !b.hasAttribute("data-wr-i")) return;
        var L = mates(b), n = L[L.indexOf(b) + (up ? -1 : 1)];
        e.preventDefault(); e.stopPropagation();
        if (!n) return;
        b.parentNode.insertBefore(b, up ? n : n.nextSibling); save(b); b.focus(); if (el === o.panel) draw(); else if (S.open === "WL") inside();
      });
    }
    drags(o.bar); drags(o.panel);
    function click(e) {
      if (S.quiet && Date.now() - S.quiet < 350) { S.quiet = 0; e.preventDefault(); e.stopPropagation(); return; }
      var t = e.target.closest ? e.target.closest("[data-wr-l],[data-wr-g],[data-wr-pin],[data-wr-close],[data-wr-page],[data-wr-usual]") : null;
      if (!t) return;
      e.preventDefault(); e.stopPropagation();
      if (t.hasAttribute("data-wr-g")) panel(t.getAttribute("data-wr-g"));
      else if (t.hasAttribute("data-wr-l")) go(t.getAttribute("data-wr-l"));
      else if (t.hasAttribute("data-wr-pin")) { pin(S.doc, t.getAttribute("data-wr-pin")); inside(); draw(); }
      else if (t.hasAttribute("data-wr-usual")) { usual(); draw(); inside(); }
      else if (t.hasAttribute("data-wr-close")) panel(null);
      else o.open(PAGE, "Watchlist barometers");
    }
    o.bar.addEventListener("click", click); o.panel.addEventListener("click", click);
    o.panel.addEventListener("input", function (e) { if (e.target.classList.contains("wr-q")) { S.q = e.target.value; o.panel.querySelector(".wr-b").innerHTML = body(S.doc, S.open, S.q); } });
    o.panel.addEventListener("keydown", function (e) { if (e.key === "Escape") { e.stopPropagation(); if (M) drop(true); else panel(null); } });
    function load() {
      return o.load().then(function (doc) { if (doc && Array.isArray(doc.lists) && doc.lists.length) { S.doc = doc; draw(); if (S.open && !S.q) inside(); } return !!S.doc; }).catch(function () { return false; });
    }
    function again(all) { draw(); if (S.doc && S.open && (all || S.open === "WL" && !S.q)) inside(); }
    var tries = 0;
    if (!o.lazy) { (function more() { load().then(function (ok) { if (!ok && ++tries < 6) setTimeout(more, 5000 * tries); }); })(); setInterval(load, 3600000); }
    return { close: function () { if (S.open) panel(null); }, show: function (k) { if (S.doc && S.open !== k) panel(k); }, reload: load, redraw: again, state: S };
  }
  function read() { return root.fetch(DOC).then(function (r) { return r.ok ? r.json() : null; }); }
  /* the chart on the site: the bar goes under the four buttons of the right rail. The Windows app has its own bar, beside every page. */
  function chart() {
    var d = root.document, rail = d.getElementById("rrail");
    if (!rail || root.jhDesktop || d.getElementById("wr-chart")) return;
    var bar = d.createElement("div"), pn = d.createElement("div");
    bar.id = "wr-chart"; bar.className = "wr-bar"; pn.id = "wr-chart-panel"; pn.className = "wr-panel"; pn.hidden = true;
    pn.style.cssText = "position:fixed;right:44px;top:0;bottom:0;width:340px;z-index:60;border-left:1px solid #2a2e39;box-shadow:-8px 0 24px rgba(0,0,0,.4)";
    var st = d.createElement("style"); st.textContent = "#rrail{width:44px}.wr-panel[hidden]{display:none!important}"; d.head.appendChild(st);
    rail.appendChild(bar); d.body.appendChild(pn);
    var m = mount({ bar: bar, panel: pn, load: read,
      open: function (h, n) { m.close(); var f = root.jhBbGo && root.jhBbGo.openPage; if (f) f(h, n); else root.location.href = h; } });
    d.addEventListener("pointerdown", function (e) { if (!pn.hidden && !pn.contains(e.target) && !bar.contains(e.target)) m.close(); });
    listen(m);
  }
  function listen(m) { if (root.JHNames && root.JHNames.on) root.JHNames.on(function () { m.redraw(true); }); try { root.addEventListener("jh-usersync", function (e) { if (e.detail && e.detail.key === "watchicons") m.redraw(); }); } catch (e) {} }
  /* every other page of the site, phone too: the same menu behind a handle at the right edge, as GO's is at the left. jh-nav-drawer.js starts it. */
  var side = null;
  function menu() {
    var d = root.document;
    if (side || !d || !d.body) return side;
    try { if (root.jhDesktop || root.top !== root) return null; } catch (e) { return null; }
    if (d.getElementById("rrail") || d.querySelector("[data-jh-no-chrome]")) return null;
    style(d);
    var h = d.createElement("button"), b = d.createElement("div"), p = d.createElement("div"), was = null, busy = false;
    h.type = "button"; h.className = "wr-handle"; h.id = "wr-handle"; h.textContent = "WL"; h.title = "Your watchlists, by color and by kind"; h.setAttribute("aria-label", "Open your watchlists"); h.setAttribute("aria-expanded", "false"); h.setAttribute("aria-controls", "wr-drawer");
    b.className = "wr-back"; p.className = "wr-panel wr-drawer"; p.id = "wr-drawer"; p.setAttribute("role", "navigation"); p.setAttribute("aria-label", "Your watchlists"); p.inert = true; p.tabIndex = -1;
    d.body.appendChild(b); d.body.appendChild(h); d.body.appendChild(p);
    function shown(on) {
      p.hidden = false; p.inert = !on; p.classList.toggle("on", on); b.classList.toggle("on", on); h.setAttribute("aria-expanded", String(on));
      if (on) { was = d.activeElement; p.focus({ preventScroll: true }); } else { if (p.contains(d.activeElement)) d.activeElement.blur(); if (was && was.focus && was !== d.body) try { was.focus({ preventScroll: true }); } catch (e) {} was = null; }
    }
    var m = mount({ bar: d.createElement("div"), panel: p, load: read, lazy: true, width: function (w) { if (!!w !== p.classList.contains("on")) shown(!!w); },
      open: function (u) { m.close(); root.location.href = u; } });
    function open() {
      if (m.state.open) { m.close(); return; }
      if (m.state.doc) { m.show("WL"); return; }
      if (busy) return; busy = true;
      p.innerHTML = '<div class="wr-h" style="--qc:' + rgb("ALL") + '"><b>WL</b><span>Your watchlists</span><button type="button" class="wr-x" data-wr-close="1" aria-label="Close">&#10005;</button></div><div class="wr-none">Loading your lists…</div>'; shown(true);
      m.reload().then(function (ok) { busy = false; if (!p.classList.contains("on")) return; if (ok) m.show("WL"); else p.querySelector(".wr-none").textContent = "Your lists could not be read just now. Try again in a minute."; });
    }
    function shut() { if (m.state.open) m.close(); else shown(false); }
    h.addEventListener("click", open); b.addEventListener("click", shut);
    p.addEventListener("click", function (e) { if (!m.state.open && e.target.closest("[data-wr-close]")) shut(); });
    d.addEventListener("keydown", function (e) { if (e.key === "Escape" && p.classList.contains("on")) shut(); });
    listen(m);
    side = { open: open, close: shut, isOpen: function () { return p.classList.contains("on"); } };
    if (/[#&]wl\b/.test(root.location.hash)) open();
    return side;
  }
  var api = { version: "3.1.0", lid: lid, nm: nm, DOC: DOC, PAGE: PAGE, PINS: PINS, MAIN: MAIN, GROUPS: G, COLORS: COLORS, CSS: CSS, VERDICT: VERDICT, esc: esc, svg: svg, rgb: rgb, color: color, colors: colors, sign: sign, code: code, state: state, call: call, said: said, votes: votes, ABOUT: ABOUT, tile: tile, tip: tip, href: href, icons: icons, onBar: onBar, kinds: kinds, inKind: inKind, arrange: arrange, settle: settle, usual: usual, pins: pins, tidy: tidy, take: take, onKeep: function (f) { heard.push(f); }, predicts: predicts, ordered: ordered, pin: pin, railHtml: railHtml, tilesHtml: tilesHtml, panelHtml: panelHtml, panelRows: panelRows, mount: mount, menu: menu };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHWatchRail = api;
  if (root.document && root.document.addEventListener) { if (root.document.readyState === "loading") root.document.addEventListener("DOMContentLoaded", chart); else chart(); }
})(typeof window !== "undefined" ? window : globalThis);
