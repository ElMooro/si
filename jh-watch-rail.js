/* jh-watch-rail.js 2.1.0 -- an icon for each of Khalid's TradingView watchlists, on the right side, opposite GO.
 *
 * Khalid, 2026-12-26 01:33 UTC: "My tradingview watchlists such as blackswan and others have great barometers to predict all kind of
 * stuff. Make sure you materialize them and create an icon for each one on the right hand side the opposite from where go.icon is".
 *
 * One file, two places, byte for byte (tests/watch-rail.test.js checks they match):
 *   - the site:        /jh-watch-rail.js, the chart's right rail and the tiles on barometers.html
 *   - the Windows app: desktop/src/shared/watchrail.js, the app's right bar, on every page (desktop/src/renderer/shell.js)
 *
 * 14:36 UTC the same day: "with the watchlists that say predict at the top of the icons and also i should move icons".
 *
 * 499 icons do not fit one screen, so the bar holds: "All", the lists with "predict" in their name, the lists whose record holds, his main
 * warning lists, then one icon for each kind of list. An icon moves where he drags it (on a touch screen: hold it first; with keys: Alt and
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
    ALL: ["77,163,255", '<path d="M4 17a8 8 0 1 1 16 0"/><path d="M12 17l4-6"/><circle cx="12" cy="17" r="1"/>'],
    REC: ["252,211,77", '<circle cx="12" cy="14.5" r="6"/><path d="M8.5 9.600L5.5 3h4l2.5 5.400L14.5 3h4l-3 6.6"/><path d="M9.8 14.600l1.6 1.6 3-3.2"/>']
  };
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
    return '<span class="wb-tag' + (big ? " big" : "") + '" style="color:rgb(' + rgb(x.g) + ");border-color:rgba(" + rgb(x.g) + ',.45)">' + svg(x.g) + "<b>" + esc(x.t) + "</b></span>";
  }
  function tip(x) {
    var s = state(x), c = call(x);
    return x.n + "\n" + (said(x) ? (x.ask ? x.ask + "\n" : "") + said(x) + (votes(x) ? " (" + votes(x) + " of " + x.r + " tickers)" : "") + "\n" + (x.dp ? x.dp[0].split(". ").slice(1).join(". ") + "\n" : "") : c ? "The call: " + c.w + " (" + votes(x) + " of " + x.r + " tickers)\n" : "") + (x.v == null ? s.w : s.w + ", " + x.v + " of 100" + (x.a != null ? " (" + x.a + " a month ago)" : "")) + (x.vd && VERDICT[x.vd] ? "\nRecord: " + VERDICT[x.vd].toLowerCase() : "");
  }
  function href(x) { return PAGE + "#l=" + encodeURIComponent(x.id); }

  /* ---------- the pins: his own choice of icons on the bar ---------- */
  function pins() { try { var p = JSON.parse(root.localStorage.getItem(PINS) || "{}"); var a = function (x) { return Array.isArray(x) ? x : []; }; return { on: a(p.on), off: a(p.off), order: a(p.order), kinds: a(p.kinds) }; } catch (e) { return { on: [], off: [], order: [], kinds: [] }; } }
  function keep(p) { try { root.localStorage.setItem(PINS, JSON.stringify({ on: p.on.slice(0, 60), off: p.off.slice(0, 200), order: p.order.slice(0, 200), kinds: p.kinds.slice(0, 60) })); } catch (e) {} }
  function predicts(x) { return /predict/i.test(x.n || ""); }
  /* his own order first; what he never moved keeps its usual place after the icon it usually follows */
  function ordered(usual, his) {
    var out = his.filter(function (id) { return usual.indexOf(id) >= 0; });
    if (!out.length) return usual.slice();
    usual.forEach(function (id, i) { if (out.indexOf(id) < 0) { var j = i; while (j > 0 && out.indexOf(usual[j - 1]) < 0) j--; out.splice(j > 0 ? out.indexOf(usual[j - 1]) + 1 : 0, 0, id); } });
    return out;
  }
  function onBar(doc) {
    var p = pins(), by = {}, out = [], seen = {};
    (doc.lists || []).forEach(function (x) { by[x.id] = x; });
    function add(x) { if (x && !seen[x.id] && p.off.indexOf(x.id) < 0) { seen[x.id] = 1; out.push(x); } }
    p.on.forEach(function (id) { add(by[id]); });
    (doc.lists || []).filter(predicts).sort(function (a, b) { return (a.vd === "before" ? 0 : 1) - (b.vd === "before" ? 0 : 1) || (a.n.toLowerCase() < b.n.toLowerCase() ? -1 : 1); }).forEach(add);
    (doc.lists || []).filter(function (x) { return x.vd === "before"; }).forEach(add);
    MAIN.forEach(function (t) { add((doc.lists || []).filter(function (x) { return x.t === t; })[0]); });
    return ordered(out.map(function (x) { return x.id; }), p.order).map(function (id) { return by[id]; });
  }
  function kinds(doc) {
    var n = {};
    (doc.lists || []).forEach(function (x) { n[x.g] = (n[x.g] || 0) + 1; });
    var by = {}, L = (doc.groups || []).filter(function (g) { by[g[0]] = g; return n[g[0]]; }).map(function (g) { return g[0]; });
    return ordered(L, pins().kinds).map(function (k) { return [k, by[k][1], n[k]]; });
  }
  /* the icons as they stand on the bar now, kept as his order */
  function arrange(lists, groups) { var p = pins(); if (lists) p.order = lists; if (groups) p.kinds = groups; keep(p); }
  function moved() { var p = pins(); return !!(p.order.length || p.kinds.length || p.on.length || p.off.length); }
  function usual() { try { root.localStorage.removeItem(PINS); } catch (e) {} }
  function pin(doc, id) {
    var p = pins(), on = onBar(doc).some(function (x) { return x.id === id; });
    p.on = p.on.filter(function (x) { return x !== id; }); p.off = p.off.filter(function (x) { return x !== id; });
    p.order = p.order.filter(function (x) { return x !== id; });
    if (on) p.off.push(id); else { p.on.unshift(id); if (p.order.length) p.order.unshift(id); }
    keep(p);
    return !on;
  }

  /* ---------- drawing ---------- */
  function railHtml(doc, open) {
    var bar = onBar(doc);
    function kind(k, label, title) {
      return '<button type="button" class="wr-k' + (open === k ? " on" : "") + '" data-wr-g="' + k + '" title="' + esc(title) + '" aria-label="' + esc(title) + '" style="color:rgb(' + rgb(k) + ')">' + svg(k) + "<b>" + esc(label) + "</b></button>";
    }
    return kind("ALL", "ALL", "All " + (doc.lists || []).length + " watchlists") +
      bar.map(function (x) {
        var s = state(x);
        return '<button type="button" class="wr-l" data-wr-l="' + esc(x.id) + '" title="' + esc(tip(x)) + '" aria-label="' + esc(x.n + ", " + s.w) + '" style="color:rgb(' + rgb(x.g) + ')">' + svg(x.g) + "<b>" + esc(x.t) + '</b><i style="background:' + s.c + '"></i>' + (x.vd === "before" ? '<u title="Its record holds"></u>' : "") + "</button>";
      }).join("") + '<span class="wr-sep"></span>' +
      kinds(doc).map(function (g) { return kind(g[0], String(g[2]), g[1] + ", " + g[2] + " lists"); }).join("");
  }
  function rank(x) { return (predicts(x) ? -5000 : 0) + (x.vd === "before" ? 0 : x.vd === "with" ? 1 : x.vd === "blank" ? 3 : 2) * 1000 - Math.abs((x.v == null ? 50 : x.v) - 50); }
  function panelRows(doc, open, q) {
    var p = {}, words = String(q || "").toLowerCase().split(/\s+/).filter(Boolean);
    onBar(doc).forEach(function (x) { p[x.id] = 1; });
    var L = (doc.lists || []).filter(function (x) {
      if (open !== "ALL" && open !== "REC" && x.g !== open && !words.length) return false;
      var t = (x.n + " " + x.l + " " + x.t).toLowerCase();
      return words.every(function (w) { return t.indexOf(w) >= 0; });
    }).sort(function (a, b) { return rank(a) - rank(b) || (a.n < b.n ? -1 : 1); });
    return L.map(function (x) {
      var s = state(x);
      return '<div class="wr-r"><button type="button" class="wr-o" data-wr-l="' + esc(x.id) + '" title="' + esc(tip(x)) + '">' + tile(x) + '<span class="wr-n">' + esc(x.n) + "<em>" + (x.vd === "before" ? '<strong>Came before</strong> · ' : "") + esc(said(x) || (call(x) ? call(x).w : s.w)) + '</em></span><span class="wr-v" style="color:' + s.c + '">' + (x.v == null ? "–" : x.v) + "</span></button>" +
        '<button type="button" class="wr-p' + (p[x.id] ? " on" : "") + '" data-wr-pin="' + esc(x.id) + '" title="' + (p[x.id] ? "Take its icon off the bar" : "Put its icon on the bar") + '" aria-label="' + (p[x.id] ? "Unpin" : "Pin") + '"><svg viewBox="0 0 24 24" width="14" height="14" fill="' + (p[x.id] ? "currentColor" : "none") + '" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round"><path d="M9 3h6l-1 6 4 4H6l4-4zM12 13v8"/></svg></button></div>';
    }).join("") || '<div class="wr-none">No list by that name.</div>';
  }
  function title(doc, open) { var g = (doc.groups || []).filter(function (x) { return x[0] === open; })[0]; return g ? g[1] : "All watchlists"; }
  function panelHtml(doc, open, q) {
    return '<div class="wr-h" style="color:rgb(' + rgb(open) + ')">' + svg(open) + "<span>" + esc(title(doc, open)) + '</span><a href="' + PAGE + '" data-wr-page="1">Full page</a><button type="button" class="wr-x" data-wr-close="1" title="Close" aria-label="Close">&#10005;</button></div>' +
      (open === "ALL" ? '<div class="wr-t">Drag an icon on the bar to move it. On a touch screen, hold it first.' + (moved() ? ' <button type="button" data-wr-usual="1">Back to the usual order</button>' : "") + "</div>" : "") +
      '<input class="wr-q" type="search" placeholder="Find one of ' + (doc.lists || []).length + ' lists" aria-label="Find a list" autocomplete="off" value="' + esc(q || "") + '"><div class="wr-b">' + panelRows(doc, open, q) + "</div>";
  }
  var CSS = ".wr-bar{display:flex;flex-direction:column;align-items:center;gap:3px;overflow-y:auto;overflow-x:hidden;scrollbar-width:none;padding:4px 0 10px;min-height:0;flex:1 1 0;width:100%}.wr-bar::-webkit-scrollbar{display:none}" +
    ".wr-bar button{flex:none;position:relative;width:38px!important;height:38px!important;border:0;border-radius:8px;background:transparent;cursor:pointer;display:flex!important;flex-direction:column;align-items:center;justify-content:center;gap:1px;padding:0}.wr-bar button:hover,.wr-bar button.on{background:#232a38}" +
    ".wr-bar svg{width:17px;height:17px}.wr-bar b{font:700 9px/1.1 'IBM Plex Mono',Consolas,monospace;color:#c3c8d2}.wr-l i{position:absolute;left:3px;top:7px;bottom:7px;width:3px;border-radius:2px}.wr-l u{position:absolute;right:3px;top:3px;width:6px;height:6px;border-radius:50%;background:#fcd34d}.wr-sep{flex:none;width:24px;height:1px;background:#2a2e39;margin:4px 0}" +
    ".wr-panel{background:#0f1218;color:#d1d4dc;display:flex;flex-direction:column;font:13px/1.35 Inter,'Segoe UI',system-ui,sans-serif}.wr-h{display:flex;align-items:center;gap:8px;padding:11px 12px;border-bottom:1px solid #232733}.wr-h span{flex:1;font-weight:700;color:#e8ebf1}.wr-h a{color:#4da3ff;font-size:12px;text-decoration:none}.wr-x{border:0;background:transparent;color:#a6acb8;cursor:pointer;font-size:13px;padding:4px 6px}" +
    ".wr-q{margin:10px 12px 6px;padding:8px 10px;border:1px solid #2a2e39;border-radius:8px;background:#0b0c0f;color:#e8ebf1;font:inherit}.wr-b{overflow-y:auto;flex:1;padding:0 6px 14px;min-height:0}.wr-r{display:flex;align-items:center}.wr-o{flex:1;min-width:0;display:flex;align-items:center;gap:10px;text-align:left;border:0;background:transparent;color:inherit;font:inherit;padding:5px 6px;border-radius:8px;cursor:pointer}.wr-o:hover{background:#1a1f2a}" +
    ".wr-n{flex:1;min-width:0;font-size:12.5px;overflow:hidden;display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow-wrap:anywhere}.wr-n em{display:block;font-style:normal;color:#8a91a0;font-size:11px}.wr-n strong{color:#fcd34d;font-weight:600}.wr-v{font-weight:700;font-size:15px}.wr-p{border:0;background:transparent;color:#5b6270;cursor:pointer;padding:6px}.wr-p:hover,.wr-p.on{color:#fcd34d}.wr-none{padding:14px;color:#8a91a0}.wr-t{padding:9px 14px 0;color:#8a91a0;font-size:11.5px}.wr-t button{border:0;background:transparent;color:#4da3ff;font:inherit;padding:0;cursor:pointer}.wr-bar button.wr-drag{background:#2b3550;box-shadow:0 0 0 1px #4da3ff,0 6px 16px rgba(0,0,0,.5);z-index:2;cursor:grabbing}.wr-bar.wr-moving{touch-action:none;user-select:none}" +
    ".wr-panel .wb-tag{width:44px;height:40px;border-radius:9px;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:1px;border:1px solid;background:#0b0c0f;flex:none}.wr-panel .wb-tag svg{width:17px;height:17px}.wr-panel .wb-tag b{font:700 9.5px/1 'IBM Plex Mono',Consolas,monospace}";

  /* one bar and its panel, wired. o: bar (element), panel (element), load (→ Promise of the document), open(href, name), width(px of the panel or 0) */
  function mount(o) {
    var d = o.bar.ownerDocument, S = { doc: null, open: null, q: "" };
    if (!d.getElementById("wr-css")) { var st = d.createElement("style"); st.id = "wr-css"; st.textContent = CSS; d.head.appendChild(st); }
    function draw() { if (S.doc && !(M && M.up)) { var y = o.bar.scrollTop; o.bar.innerHTML = railHtml(S.doc, S.open); o.bar.scrollTop = y; } }
    function panel(k) {
      S.open = k && k !== S.open ? k : null; S.q = "";
      o.panel.hidden = !S.open; if (S.open) o.panel.innerHTML = panelHtml(S.doc, S.open, "");
      draw(); if (o.width) o.width(S.open ? 340 : 0);
    }
    function go(id) { var x = S.doc.lists.filter(function (l) { return l.id === id; })[0]; if (x) o.open(href(x), x.n); }
    /* ---- moving an icon: drag it up or down. Lists stay with lists and kinds with kinds; the click that ends a drag opens nothing. */
    var M = null;
    function mates(b) { var k = b.classList.contains("wr-l") ? "wr-l" : "wr-k"; return [].filter.call(o.bar.children, function (x) { return x.classList && x.classList.contains(k) && x.getAttribute("data-wr-g") !== "ALL"; }); }
    function kept() {
      var a = [], k = [];
      [].forEach.call(o.bar.children, function (x) { if (x.hasAttribute("data-wr-l")) a.push(x.getAttribute("data-wr-l")); else if (x.hasAttribute("data-wr-g") && x.getAttribute("data-wr-g") !== "ALL") k.push(x.getAttribute("data-wr-g")); });
      return [a, k];
    }
    function save(b) { var k = kept(); if (b.classList.contains("wr-l")) arrange(k[0], null); else arrange(null, k[1]); }
    function lift() { if (!M || M.up) return; M.up = true; M.b.classList.add("wr-drag"); o.bar.classList.add("wr-moving"); try { M.b.setPointerCapture(M.id); } catch (e) {} }
    function place(y) {
      var L = mates(M.b), i = L.indexOf(M.b);
      for (var j = 0; j < L.length; j++) {
        var q = L[j].getBoundingClientRect(), mid = q.top + q.height / 2;
        if (j < i && y < mid) { o.bar.insertBefore(M.b, L[j]); M.changed = true; return; }
        if (j > i && y > mid && (j === L.length - 1 || y < L[j + 1].getBoundingClientRect().top + q.height / 2)) { o.bar.insertBefore(M.b, L[j].nextSibling); M.changed = true; return; }
      }
    }
    function edge() {
      if (!M || !M.up) return;
      var q = o.bar.getBoundingClientRect(), s = M.y < q.top + 34 ? -9 : M.y > q.bottom - 34 ? 9 : 0;
      if (s) { o.bar.scrollTop += s; place(M.y); }
      M.f = root.requestAnimationFrame ? root.requestAnimationFrame(edge) : 0;
    }
    function drop(cancel) {
      if (!M) return;
      clearTimeout(M.t); if (M.f && root.cancelAnimationFrame) root.cancelAnimationFrame(M.f);
      var m = M; M = null;
      m.b.classList.remove("wr-drag"); o.bar.classList.remove("wr-moving");
      if (m.up) { S.quiet = Date.now(); if (cancel) draw(); else if (m.changed) save(m.b); }
    }
    o.bar.addEventListener("pointerdown", function (e) {
      var b = e.target.closest ? e.target.closest("button") : null;
      if (!b || e.button || b.getAttribute("data-wr-g") === "ALL") return;
      M = { b: b, id: e.pointerId, y0: e.clientY, y: e.clientY, touch: e.pointerType === "touch" };
      if (M.touch) M.t = setTimeout(function () { lift(); edge(); }, 380);
    });
    o.bar.addEventListener("pointermove", function (e) {
      if (!M || e.pointerId !== M.id) return;
      M.y = e.clientY;
      if (!M.up) { if (Math.abs(e.clientY - M.y0) < 6) return; if (M.touch) { drop(true); return; } lift(); edge(); }
      e.preventDefault(); place(e.clientY);
    });
    o.bar.addEventListener("pointerup", function () { drop(false); });
    o.bar.addEventListener("pointercancel", function () { drop(true); });
    o.bar.addEventListener("touchmove", function (e) { if (M && M.up) e.preventDefault(); }, { passive: false });
    o.bar.addEventListener("contextmenu", function (e) { if (M && M.touch) e.preventDefault(); });
    o.bar.addEventListener("dragstart", function (e) { e.preventDefault(); });
    o.bar.addEventListener("keydown", function (e) {
      var b = e.target, up = e.key === "ArrowUp";
      if (!e.altKey || !(up || e.key === "ArrowDown") || !b.closest || !b.closest("button") || b.getAttribute("data-wr-g") === "ALL") return;
      var L = mates(b), i = L.indexOf(b), n = L[i + (up ? -1 : 1)];
      e.preventDefault(); e.stopPropagation();
      if (!n) return;
      o.bar.insertBefore(b, up ? n : n.nextSibling); save(b); b.focus();
    });
    function click(e) {
      if (S.quiet && Date.now() - S.quiet < 350 && o.bar.contains(e.target)) { S.quiet = 0; e.preventDefault(); e.stopPropagation(); return; }
      var t = e.target.closest ? e.target.closest("[data-wr-l],[data-wr-g],[data-wr-pin],[data-wr-close],[data-wr-page],[data-wr-usual]") : null;
      if (!t) return;
      e.preventDefault(); e.stopPropagation();
      if (t.hasAttribute("data-wr-g")) panel(t.getAttribute("data-wr-g"));
      else if (t.hasAttribute("data-wr-l")) go(t.getAttribute("data-wr-l"));
      else if (t.hasAttribute("data-wr-pin")) { pin(S.doc, t.getAttribute("data-wr-pin")); var b = o.panel.querySelector(".wr-b"), y = b.scrollTop; b.innerHTML = panelRows(S.doc, S.open, S.q); b.scrollTop = y; draw(); }
      else if (t.hasAttribute("data-wr-usual")) { usual(); draw(); o.panel.innerHTML = panelHtml(S.doc, S.open, ""); }
      else if (t.hasAttribute("data-wr-close")) panel(null);
      else o.open(PAGE, "Watchlist barometers");
    }
    o.bar.addEventListener("click", click); o.panel.addEventListener("click", click);
    o.panel.addEventListener("input", function (e) { if (e.target.classList.contains("wr-q")) { S.q = e.target.value; o.panel.querySelector(".wr-b").innerHTML = panelRows(S.doc, S.open, S.q); } });
    o.panel.addEventListener("keydown", function (e) { if (e.key === "Escape") { e.stopPropagation(); panel(null); } });
    function load() {
      return o.load().then(function (doc) { if (doc && Array.isArray(doc.lists) && doc.lists.length) { S.doc = doc; draw(); if (S.open && !S.q) o.panel.querySelector(".wr-b").innerHTML = panelRows(doc, S.open, ""); } return !!S.doc; }).catch(function () { return false; });
    }
    var tries = 0;
    (function again() { load().then(function (ok) { if (!ok && ++tries < 6) setTimeout(again, 5000 * tries); }); })();
    setInterval(load, 3600000);
    return { close: function () { if (S.open) panel(null); }, reload: load, state: S };
  }
  /* the chart on the site: the bar goes under the four buttons of the right rail. The Windows app has its own bar, beside every page. */
  function chart() {
    var d = root.document, rail = d.getElementById("rrail");
    if (!rail || root.jhDesktop || d.getElementById("wr-chart")) return;
    var bar = d.createElement("div"), pn = d.createElement("div");
    bar.id = "wr-chart"; bar.className = "wr-bar"; pn.id = "wr-chart-panel"; pn.className = "wr-panel"; pn.hidden = true;
    pn.style.cssText = "position:fixed;right:44px;top:0;bottom:0;width:340px;z-index:60;border-left:1px solid #2a2e39;box-shadow:-8px 0 24px rgba(0,0,0,.4)";
    var st = d.createElement("style"); st.textContent = "#rrail{width:44px}.wr-panel[hidden]{display:none!important}"; d.head.appendChild(st);
    rail.appendChild(bar); d.body.appendChild(pn);
    var m = mount({ bar: bar, panel: pn, load: function () { return root.fetch(DOC).then(function (r) { return r.ok ? r.json() : null; }); },
      open: function (h, n) { m.close(); var f = root.jhBbGo && root.jhBbGo.openPage; if (f) f(h, n); else root.location.href = h; } });
    d.addEventListener("pointerdown", function (e) { if (!pn.hidden && !pn.contains(e.target) && !bar.contains(e.target)) m.close(); });
  }
  var api = { DOC: DOC, PAGE: PAGE, MAIN: MAIN, GROUPS: G, CSS: CSS, VERDICT: VERDICT, esc: esc, svg: svg, rgb: rgb, state: state, call: call, said: said, votes: votes, ABOUT: ABOUT, tile: tile, tip: tip, href: href, onBar: onBar, kinds: kinds, arrange: arrange, usual: usual, predicts: predicts, ordered: ordered, pin: pin, railHtml: railHtml, panelHtml: panelHtml, panelRows: panelRows, mount: mount };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHWatchRail = api;
  if (root.document && root.document.addEventListener) { if (root.document.readyState === "loading") root.document.addEventListener("DOMContentLoaded", chart); else chart(); }
})(typeof window !== "undefined" ? window : globalThis);
