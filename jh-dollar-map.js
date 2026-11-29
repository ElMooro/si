/* jh-dollar-map.js - the Dollar desk's world map (dollar-indexes.html, the chart's Dollar button, tab "World map").   jh-reskin-skip
 *
 * Draws what justhodl-dollar-desk publishes and computes nothing of its own beyond sorting, colouring and one check:
 *   data/dollar-desk.json          one row per currency, every country pointing at its currency: moves over seven windows
 *                                  against the dollar and against gold, and a state for each (pumping ... dumping)
 *   data/dollar-desk/<CCY>.json    that currency's own history (read when a country is opened)
 *   /assets/cds-world.json         country outlines (Natural Earth 110m, already projected), keyed by ISO3
 * It ADDS a tab bar and a second view to the Dollar desk. The desk Khalid built (the DXY rebuilt from FRED and every FRED
 * dollar index) is not renamed, moved or changed: it is the other tab, and stays the one the page opens on.
 * jh-reskin-skip: on this map a colour is a measurement (a currency up or down). The site's build recolours every other
 * file; the data colours live here so they stay what they mean.
 * Every list is whole, sorts both ways on every column and saves as a file.
 * Khalid 2026-11-29: "i like your global map visual add the same to track how is every country worldwide doing against the
 * dollar and gold which one is pumping, which are dumping, which are holding steady, same for gold. this is should be under
 * my dollar dxy icon and engine".
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHDollarMap = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var PALETTES = {
    rg: { name: "Red and green", neg: "#f23645", pos: "#089981", mid: "#363a45", none: "#1b1a15", steady: "#7d7663", up: "#2bb89f", dn: "#f7525f" },
    cb: { name: "Orange and blue", neg: "#e8623a", pos: "#3b82f6", mid: "#363a45", none: "#1b1a15", steady: "#7d7663", up: "#6aa8ff", dn: "#f08c5a" }
  };
  var INK = { txt: "#e8e2d4", mute: "#b5ad99", dim: "#8a836f", line: "#2B2820", sea: "#0C0B09", edge: "#0C0B09", usd: "#F0B429", gold: "#d9a441", quote: "#b5ad99" };
  var WINDOWS = ["1D", "1W", "1M", "3M", "6M", "YTD", "1Y"];
  var WINDOW_NAME = { "1D": "last session", "1W": "one week", "1M": "one month", "3M": "three months", "6M": "six months", "YTD": "this year", "1Y": "one year" };
  var LAYERS = [["usd", "Against the dollar"], ["gold", "Against gold"]];
  var LAYER_WORD = { usd: "against the dollar", gold: "against gold" };
  var SPAN = {                                              // the move at which a colour is full, by window
    usd: { "1D": 1, "1W": 2, "1M": 4, "3M": 8, "6M": 12, "YTD": 16, "1Y": 16 },
    gold: { "1D": 3, "1W": 6, "1M": 12, "3M": 24, "6M": 30, "YTD": 36, "1Y": 36 }
  };
  var STATES = ["PUMPING", "RISING", "STEADY", "MIXED", "FALLING", "DUMPING"];
  var PLAIN = { PUMPING: "Pumping", RISING: "Rising", STEADY: "Holding steady", MIXED: "Mixed", FALLING: "Falling", DUMPING: "Dumping" };
  var STATE_TONE = { PUMPING: 1, RISING: 0.45, STEADY: 0, MIXED: 0, FALLING: -0.45, DUMPING: -1 };
  var REGION = { na: "North America", latam: "Latin America", eur: "Europe", apac: "Asia Pacific", mea: "Middle East and Africa" };
  var VIEWS = { world: ["World", [0, 0, 960, 415]], europe: ["Europe", [450, 27, 144, 110]], asia: ["Asia Pacific", [616, 74, 300, 215]], americas: ["Americas", [133, 54, 282, 361]],
                mea: ["Middle East and Africa", [427, 119, 219, 235]] };
  var HOW = { own: "", euro: "a member of the euro area", union: "a member of a currency union", uses: "uses it as its own currency", par: "fixed at par to it", none: "" };
  var KEYS = { desk: "data/dollar-desk.json", ccy: "data/dollar-desk/", world: "assets/cds-world.json" };
  var STORE = "jh.dollar-map.v1", VIEW_STORE = "jh.dollar-desk.view";

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function clamp(v, lo, hi) { return Math.max(lo, Math.min(hi, v)); }
  function sign(v, d) { return (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(d); }
  function fmtPct(v, d) { return isNum(v) ? sign(v, d == null ? (Math.abs(v) < 10 ? 2 : 1) : d) + "%" : "–"; }
  function group(v, d) { var s = Math.abs(v).toFixed(d || 0).split("."); s[0] = s[0].replace(/\B(?=(\d{3})+(?!\d))/g, ","); return (v < 0 ? "−" : "") + s.join("."); }
  /* a quote in as many decimals as it needs: 25,825 / 159.57 / 1.0935 / 0.006267 */
  function fmtQuote(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v);
    if (a >= 1000) return group(v, a >= 100000 ? 0 : 1);
    if (a >= 100) return v.toFixed(2);
    if (a >= 1) return v.toFixed(4);
    return v.toPrecision(4);
  }
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function day(iso) { if (!iso || String(iso).length < 10) return "–"; var p = String(iso).slice(0, 10).split("-"); return MON[+p[1] - 1] + " " + (+p[2]) + ", " + p[0]; }
  function hex(c) { return [parseInt(c.slice(1, 3), 16), parseInt(c.slice(3, 5), 16), parseInt(c.slice(5, 7), 16)]; }
  function mix(a, b, t) { var x = hex(a), y = hex(b); t = clamp(t, 0, 1); return "#" + [0, 1, 2].map(function (i) { return ("0" + Math.round(x[i] + (y[i] - x[i]) * t).toString(16)).slice(-2); }).join(""); }

  /* Natural Earth I, as the outlines were drawn: 960 wide, latitude 84 north at the top edge. */
  var NE_SCALE = 960 / (2 * Math.PI * 0.8707);
  function neRaw(lon, lat) {
    var l = lon * Math.PI / 180, p = lat * Math.PI / 180, p2 = p * p, p4 = p2 * p2;
    return [l * (0.8707 - 0.131979 * p2 + p4 * (-0.013791 + p4 * (0.003971 * p2 - 0.001529 * p4))), p * (1.007226 + p2 * (0.015085 + p4 * (-0.044475 + 0.028874 * p2 - 0.005916 * p4)))];
  }
  function project(lon, lat) { var a = neRaw(lon, lat), top = neRaw(0, 84)[1]; return [480 + NE_SCALE * a[0], NE_SCALE * (top - a[1])]; }

  /* ------------------------------------------------------------------------------------------------ what a layer shows */
  /* the currency row a country is drawn by, or null when its currency has no quote */
  function rowOf(c, by) { return c && by && by[c.ccy] && !c.why_blank ? by[c.ccy] : null; }
  /* gold priced in a currency moves the other way to the currency priced in gold */
  function goldIn(chg) { return isNum(chg) ? (1 / (1 + chg / 100) - 1) * 100 : null; }
  function valueOf(c, row, S) {
    var m = row && row[S.layer];
    if (!m) return { t: null, text: "", note: c && c.why_blank ? c.why_blank : "nothing held" };
    if (S.smode === "state") {
      if (!m.state) return { t: null, text: "", note: m.why || "not rated" };
      return { t: STATE_TONE[m.state], kind: "state", state: m.state, text: PLAIN[m.state], note: m.why || "" };
    }
    var v = (m.chg || {})[S.win];
    if (!isNum(v)) return { t: null, text: "", note: "no close " + WINDOW_NAME[S.win] + " back" };
    return { t: clamp(v / SPAN[S.layer][S.win], -1, 1), kind: "div", v: v, text: fmtPct(v, Math.abs(v) < 10 ? 1 : 0), note: LAYER_WORD[S.layer] + ", " + WINDOW_NAME[S.win] };
  }
  function fill(val, palette) {
    var p = PALETTES[palette] || PALETTES.rg;
    if (!val || val.t == null) return p.none;
    if (val.kind === "state" && val.state === "STEADY") return p.steady;
    if (val.t === 0) return p.mid;
    return val.t > 0 ? mix(p.mid, p.pos, Math.pow(val.t, 0.8)) : mix(p.mid, p.neg, Math.pow(-val.t, 0.8));
  }
  function layerTitle(S) {
    var who = S.layer === "gold" ? "Every currency against gold" : "Every currency against the dollar";
    return S.smode === "state" ? who + ": pumping, holding steady, dumping" : who + ", " + WINDOW_NAME[S.win];
  }
  function legendStops(S) {
    if (S.smode === "state") return STATES.map(function (s) { return { t: STATE_TONE[s], kind: "state", state: s, label: PLAIN[s] }; });
    var span = SPAN[S.layer][S.win], out = [], k;
    for (k = -2; k <= 2; k++) {
      var v = span * k / 2;
      out.push({ t: k / 2, kind: "div", label: (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v) + "%" + (Math.abs(k) === 2 ? (k < 0 ? " or less" : " or more") : "") });
    }
    return out;
  }

  /* ------------------------------------------------------------------------------------------------------- the table */
  function stateRank(m) { return m && m.state ? STATES.length - STATES.indexOf(m.state) : null; }
  /* one line per country (each carrying its currency's row as .row) or one line per currency */
  function tableRows(doc, by, unit) {
    if (unit === "ccy") return (doc.currencies || []).map(function (r) { return { name: r.name, code: r.ccy, row: r, n: (r.countries || []).length, region: null, key: r.ccy }; });
    return (doc.countries || []).map(function (c) { return { name: c.name, code: c.ccy, row: rowOf(c, by), c: c, n: 1, region: c.region, key: c.iso3 }; });
  }
  function columns(S) {
    var L = S.layer, O = L === "usd" ? "gold" : "usd";
    var mv = function (layer, w) { return function (x) { var m = x.row && x.row[layer]; return m && isNum((m.chg || {})[w]) ? m.chg[w] : null; }; };
    var cols = [
      { k: "name", t: S.unit === "ccy" ? "Currency" : "Country", text: true, get: function (x) { return x.name; } },
      { k: "code", t: S.unit === "ccy" ? "Code" : "Currency", text: true, get: function (x) { return x.code; } },
      { k: "quote", t: "For one dollar", tip: "units of the currency for one dollar, at the last close", kind: "quote", get: function (x) { return x.row && !x.row.is_dollar ? x.row.per_usd : null; } }
    ];
    WINDOWS.forEach(function (w) { cols.push({ k: "m" + w, t: w, tip: LAYER_WORD[L] + ", " + WINDOW_NAME[w], kind: "pct", get: mv(L, w) }); });
    cols.push({ k: "state", t: "State", tip: "pumping to dumping, " + LAYER_WORD[L], kind: "state", layer: L, get: function (x) { return stateRank(x.row && x.row[L]); } });
    cols.push({ k: "pos", t: "52-wk place", tip: "where the last close stands between its lowest (0) and highest (100) of the last year, " + LAYER_WORD[L], kind: "pos", get: function (x) { var m = x.row && x.row[L]; return m && isNum(m.pos52) ? m.pos52 : null; } });
    cols.push({ k: "o" + S.win, t: (O === "gold" ? "Gold " : "Dollar ") + S.win, tip: LAYER_WORD[O] + ", " + WINDOW_NAME[S.win], kind: "pct", get: mv(O, S.win) });
    cols.push({ k: "ostate", t: O === "gold" ? "State, gold" : "State, dollar", tip: "pumping to dumping, " + LAYER_WORD[O], kind: "state", layer: O, get: function (x) { return stateRank(x.row && x.row[O]); } });
    if (S.unit === "ccy") cols.push({ k: "n", t: "Countries", tip: "countries drawn by this currency", kind: "int", get: function (x) { return x.n; } });
    return cols;
  }
  function sortRows(rows, col, dir) {
    var have = [], none = [];
    rows.forEach(function (r) { var v = col.get(r); (v == null || v === "" ? none : have).push([v, r]); });
    have.sort(function (a, b) { var c = col.text ? String(a[0]).localeCompare(String(b[0])) : a[0] - b[0]; return (dir === "asc" ? c : -c) || String(a[1].name).localeCompare(String(b[1].name)); });
    return have.map(function (x) { return x[1]; }).concat(none.sort(function (a, b) { return String(a[1].name).localeCompare(String(b[1].name)); }).map(function (x) { return x[1]; }));
  }
  function nextSort(sort, key, text) { return sort.key === key ? { key: key, dir: sort.dir === "desc" ? "asc" : "desc" } : { key: key, dir: text ? "asc" : "desc" }; }
  function toCsv(rows, cols) {
    var q = function (v) { v = v == null ? "" : String(v); return /[",\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; };
    return [cols.map(function (c) { return q(c.t); }).join(",")].concat(rows.map(function (r) {
      return cols.map(function (c) { var v = c.get(r); return q(c.kind === "state" ? ((r.row && r.row[c.layer] && r.row[c.layer].state) ? PLAIN[r.row[c.layer].state] : "") : v); }).join(",");
    })).join("\n");
  }
  /* the page's own check of the engine: gold priced in a currency = gold in dollars times that currency's quote */
  function checkGold(doc) {
    var spot = doc && doc.gold && doc.gold.spot, n = 0, ok = 0, worst = 0, who = "";
    if (!spot || !isNum(spot.last)) return { n: 0, ok: 0, worst: 0, who: "" };
    (doc.currencies || []).forEach(function (r) {
      if (r.is_dollar || !r.gold || !isNum(r.gold.px) || !isNum(r.per_usd) || r.date !== spot.date) return;
      var gap = Math.abs(r.gold.px / (spot.last * r.per_usd) - 1) * 100;
      n++; if (gap <= 0.2) ok++; if (gap > worst) { worst = gap; who = r.ccy; }
    });
    return { n: n, ok: ok, worst: worst, who: who };
  }
  function statusLine(doc) {
    var c = doc.counts || {}, g = (doc.gold || {}).spot || {};
    return "<b>" + (c.currencies || 0) + " currencies</b> for <b>" + (c.countries_with_a_quote || 0) + "</b> of " + (c.countries || 0) + " countries · closes of " + esc(day((doc.as_of || {}).currencies)) +
      " · gold $" + (isNum(g.last) ? group(g.last, 0) : "–") + " an ounce · run " + esc(String(doc.generated_at || "").replace("T", " ").slice(0, 16)) + " UTC";
  }
  /* the three boards he asked for: pumping, holding steady, dumping */
  function boards(doc, by, layer) {
    var L = (doc.lists || {})[layer] || {};
    var take = function (k) { return (L[k] || []).map(function (code) { return by[code]; }).filter(Boolean); };
    return { pumping: take("pumping"), steady: take("steady"), dumping: take("dumping"), rising: take("rising"), falling: take("falling"), mixed: take("mixed") };
  }

  var CSS = "" +
    "#dw-tabs{display:flex;flex-wrap:wrap;align-items:center;gap:8px 10px;padding:8px 18px;border-bottom:1px solid var(--border,#2B2820);background:var(--bg-1,#12110C)}" +
    "#dw-tabs .dw-tab{font:700 12px/1 var(--font-mono,ui-monospace,monospace);letter-spacing:.3px;padding:9px 14px;border-radius:7px;border:1px solid var(--border,#2B2820);background:transparent;color:var(--fg-2,#b5ad99);cursor:pointer}" +
    "#dw-tabs .dw-tab:hover{color:#F0B429;border-color:#F0B429}#dw-tabs .dw-tab.on{background:#F0B429;border-color:#F0B429;color:#12110C}" +
    "#dw-tabs .dw-chips{display:flex;flex-wrap:wrap;gap:6px 14px;margin-left:6px;font:11px/1.3 var(--font-mono,ui-monospace,monospace);color:var(--fg-2,#8a836f)}#dw-tabs .dw-chips b{color:var(--fg-0,#e8e2d4);font-weight:700}" +
    ".heatmap-content.dw-on-map{width:100%!important;max-width:none!important}" +
    ".dw-on-map .heatmap-header input,.dw-on-map .heatmap-header button{display:none!important}" +
    "#dw-view{flex:1;min-height:0;overflow-y:auto;padding:16px 22px 40px 30px;background:#0C0B09;color:#e8e2d4;font:13px/1.45 Inter,-apple-system,system-ui,sans-serif;position:relative}" +
    "#dw-view>*{max-width:1480px;margin-left:auto;margin-right:auto}#dw-view[hidden]{display:none}#dw-view h2{font:700 13px/1.2 var(--font-mono,ui-monospace,monospace);letter-spacing:.6px;text-transform:uppercase;color:#F0B429;margin:26px auto 10px}" +
    "#dw-view h3{font:700 12px/1.3 var(--font-mono,ui-monospace,monospace);color:#b5ad99;margin:14px 0 6px;letter-spacing:.3px}" +
    "#dw-view .dm-sh-h h3{font:700 20px/1.2 Inter,-apple-system,system-ui,sans-serif;color:#e8e2d4;margin:0;letter-spacing:0}#dw-view .dm-board h3{margin:0 0 8px;color:#e8e2d4}" +
    ".dm-dim{color:#8a836f}.dm-fine{color:#8a836f;font-size:11.5px;margin:6px 0 0}#dm-status{font-size:12.5px;color:#b5ad99;margin-bottom:10px}#dm-status b{color:#e8e2d4}" +
    ".dm-tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:10px}.dm-tile{border:1px solid #2B2820;border-radius:8px;background:#12110C;padding:10px 12px;min-width:0}" +
    ".dm-tile small{display:block;font:700 10px/1.2 var(--font-mono,ui-monospace,monospace);letter-spacing:.7px;text-transform:uppercase;color:#8a836f}.dm-tile b{display:block;font:700 19px/1.25 var(--font-mono,ui-monospace,monospace);margin:4px 0 2px}" +
    ".dm-tile em{font-style:normal;font-size:11.5px;color:#b5ad99;overflow-wrap:anywhere}" +
    ".dm-row{display:flex;flex-wrap:wrap;align-items:center;gap:6px 10px;margin:8px 0}.dm-lbl{font:700 10px/1 var(--font-mono,ui-monospace,monospace);letter-spacing:.7px;text-transform:uppercase;color:#8a836f}" +
    ".dm-seg{display:inline-flex;flex-wrap:wrap;border:1px solid #2B2820;border-radius:7px;overflow:hidden}.dm-seg button{font:600 11.5px/1 var(--font-mono,ui-monospace,monospace);padding:7px 10px;background:#12110C;color:#b5ad99;border:0;border-right:1px solid #2B2820;cursor:pointer}" +
    ".dm-seg button:last-child{border-right:0}.dm-seg button:hover{color:#e8e2d4}.dm-seg button.on{background:#F0B429;color:#12110C}" +
    ".dm-mapwrap{border:1px solid #2B2820;border-radius:10px;background:#0C0B09;padding:10px 12px 12px;margin-top:8px;position:relative}#dm-map-title{font-size:12.5px;margin-bottom:6px}" +
    "#dm-map svg{display:block;width:100%;height:auto}.dm-land{cursor:default;transition:opacity .12s}.dm-land.has{cursor:pointer}.dm-land.has:hover{opacity:.78}.dm-land.sel{stroke:#F0B429!important;stroke-width:1.6px!important;vector-effect:non-scaling-stroke}" +
    ".dm-map-lbl{fill:#e8e2d4;font-family:var(--font-mono,ui-monospace,monospace);font-weight:700;pointer-events:none;paint-order:stroke;stroke:#0C0B09;stroke-width:.35em;stroke-linejoin:round}" +
    "#dm-legend{display:flex;flex-wrap:wrap;gap:6px 14px;margin-top:8px;font-size:11.5px;color:#b5ad99}#dm-legend i,.dm-key i{display:inline-block;width:12px;height:12px;border-radius:3px;margin-right:5px;vertical-align:-2px}" +
    "#dm-map-note{font-size:11.5px;color:#8a836f;margin-top:6px;min-height:1em}" +
    "#dm-tip{position:fixed;display:none;z-index:500;max-width:310px;background:#17150E;border:1px solid #3A3628;border-radius:8px;padding:9px 11px;font-size:12px;line-height:1.45;color:#e8e2d4;pointer-events:none;box-shadow:0 8px 24px rgba(0,0,0,.5)}" +
    "#dm-tip b{font-size:13px}#dm-tip span{color:#8a836f}#dm-tip .dm-tip-main{font:700 15px/1.3 var(--font-mono,ui-monospace,monospace);margin:3px 0}" +
    ".dm-badge{display:inline-block;font:700 10.5px/1 var(--font-mono,ui-monospace,monospace);padding:4px 7px;border-radius:5px;color:#fff;white-space:nowrap}.dm-badge-none{background:#1b1a15;color:#8a836f;border:1px solid #2B2820}" +
    ".dm-boards{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px}.dm-board{border:1px solid #2B2820;border-radius:10px;background:#12110C;padding:10px 12px;min-width:0}" +
    ".dm-board h3{display:flex;align-items:center;gap:8px}.dm-board h3 span.dm-n{color:#8a836f;font-weight:600}" +
    ".dm-item{display:grid;grid-template-columns:minmax(0,1fr) auto auto;gap:4px 10px;align-items:baseline;padding:6px 0;border-top:1px solid #2B2820;cursor:pointer}.dm-item:hover b{color:#F0B429}" +
    ".dm-item b{font-weight:600;overflow-wrap:anywhere}.dm-item small{grid-column:1/-1;color:#8a836f;font-size:11px;overflow-wrap:anywhere}.dm-item span{font:600 12px/1 var(--font-mono,ui-monospace,monospace);white-space:nowrap}" +
    ".dm-more{margin-top:8px;font:600 11.5px/1 var(--font-mono,ui-monospace,monospace);padding:7px 10px;border-radius:6px;border:1px solid #2B2820;background:transparent;color:#b5ad99;cursor:pointer}.dm-more:hover{color:#F0B429;border-color:#F0B429}" +
    ".dm-x{overflow-x:auto;max-width:100%;-webkit-overflow-scrolling:touch;border:1px solid #2B2820;border-radius:8px}" +
    "table.dm-t{border-collapse:collapse;width:100%;font-size:12px}table.dm-t th,table.dm-t td{padding:6px 9px;text-align:right;white-space:nowrap;border-bottom:1px solid #2B2820}" +
    "table.dm-t th{position:sticky;top:0;background:#17150E;color:#8a836f;font:700 10.5px/1.2 var(--font-mono,ui-monospace,monospace);letter-spacing:.4px;text-transform:uppercase;cursor:pointer;user-select:none}" +
    "table.dm-t th.on{color:#F0B429}table.dm-t td.l,table.dm-t th.l{text-align:left}table.dm-t td{font-family:var(--font-mono,ui-monospace,monospace)}table.dm-t td.l{font-family:inherit}table.dm-t tr[data-iso],table.dm-t tr[data-ccy]{cursor:pointer}" +
    "table.dm-t tr[data-iso]:hover td,table.dm-t tr[data-ccy]:hover td{background:#17150E}table.dm-t tr.sel td{background:#221d10}" +
    ".dm-tools{display:flex;flex-wrap:wrap;gap:8px 10px;align-items:center;margin:8px 0}#dm-find{background:#12110C;border:1px solid #2B2820;border-radius:7px;color:#e8e2d4;padding:8px 10px;font-size:12.5px;min-width:210px}" +
    "#dm-csv{font:600 11.5px/1 var(--font-mono,ui-monospace,monospace);padding:8px 10px;border-radius:7px;border:1px solid #2B2820;background:#12110C;color:#b5ad99;cursor:pointer}#dm-csv:hover{color:#F0B429;border-color:#F0B429}" +
    ".dm-pos{display:inline-block;width:54px;height:6px;border-radius:3px;background:#2B2820;position:relative;vertical-align:middle;margin-right:6px}.dm-pos i{position:absolute;top:-2px;width:3px;height:10px;border-radius:1px;background:#F0B429}" +
    "#dm-sheet{border:1px solid #3A3628;border-radius:10px;background:#12110C;padding:14px 16px;margin-top:12px}#dm-sheet:empty{display:none}.dm-sh-h{display:flex;flex-wrap:wrap;gap:8px 12px;align-items:baseline}" +
    ".dm-sh-h button{margin-left:auto;font:600 11.5px/1 var(--font-mono,ui-monospace,monospace);padding:7px 10px;border-radius:6px;border:1px solid #2B2820;background:transparent;color:#b5ad99;cursor:pointer}" +
    ".dm-quote{font-size:13px;color:#b5ad99;margin:6px 0 10px;overflow-wrap:anywhere}.dm-quote b{color:#e8e2d4}.dm-who{font-size:12px;color:#8a836f;margin:0 0 10px;overflow-wrap:anywhere}.dm-who b{color:#b5ad99;font-weight:600}" +
    ".dm-cols{display:grid;grid-template-columns:1fr 1fr;gap:16px}.dm-cols>div{min-width:0}.dm-chart{display:block;width:100%;height:auto}.dm-ax{fill:#8a836f;font:10px var(--font-mono,ui-monospace,monospace)}" +
    ".dm-read{display:flex;flex-wrap:wrap;gap:4px 12px;font-size:11.5px;color:#b5ad99;margin-top:2px;min-height:17px}.dm-read i{display:inline-block;width:10px;height:3px;border-radius:2px;margin-right:5px;vertical-align:middle}.dm-read em{font-style:normal;color:#e8e2d4;margin-left:auto}" +
    ".dm-rules{margin:6px 0;padding-left:18px;color:#b5ad99;font-size:12.5px}.dm-rules li{margin:4px 0}.dm-key{font-family:var(--font-mono,ui-monospace,monospace);font-size:11px;overflow-wrap:anywhere;white-space:normal!important}" +
    "@media (max-width:820px){#dw-tabs{padding:8px 10px;gap:6px 8px}#dw-tabs .dw-chips{margin-left:0;font-size:10.5px;gap:3px 10px}#dw-tabs .dw-long{display:none}#dw-tabs .dw-tab{padding:8px 10px}" +
    ".dm-tiles{grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}.dm-tile{padding:8px 9px}.dm-tile b{font-size:15px}#dw-view{padding:12px 10px 40px}.dm-boards,.dm-cols{grid-template-columns:minmax(0,1fr)}#dw-view .dm-sh-h h3{font-size:17px}#dm-find{min-width:0;flex:1}}";

  function mount(win, opt) {
    opt = opt || {};
    var doc0 = win.document;
    var content = opt.content || doc0.querySelector("#macro-modal .heatmap-content"), header = content && content.querySelector(".heatmap-header"), macroBody = doc0.getElementById("macro-body");
    if (!content) return null;
    if (!doc0.getElementById("dw-style")) { var st = doc0.createElement("style"); st.id = "dw-style"; st.textContent = CSS; doc0.head.appendChild(st); }
    var tabs = doc0.createElement("div"); tabs.id = "dw-tabs"; tabs.setAttribute("data-jh-chrome", "1");
    var host = doc0.createElement("div"); host.id = "dw-view"; host.hidden = true;
    if (header && header.nextSibling) content.insertBefore(tabs, header.nextSibling); else content.insertBefore(tabs, content.firstChild);
    content.appendChild(host);
    host.innerHTML = "<div id='dm-status' class='dm-dim'>Reading the desk's document…</div><div id='dm-glance' class='dm-tiles'></div>" +
      "<h2 id='dm-h-map'>The world map</h2><div id='dm-bar'></div><div class='dm-mapwrap'><div id='dm-map-title'></div><div id='dm-map'></div><div id='dm-legend'></div><div id='dm-map-note'></div></div><div id='dm-sheet'></div>" +
      "<h2 id='dm-h-boards'>Pumping, holding steady, dumping</h2><div id='dm-boards'></div>" +
      "<h2 id='dm-h-table'>Every country</h2><div id='dm-tools' class='dm-tools'></div><div id='dm-table'></div>" +
      "<h2 id='dm-h-method'>How it is measured, and where it is read</h2><div id='dm-method'></div><div id='dm-tip'></div>";
    var q = function (sel) { return host.querySelector(sel); };
    var saved = {};
    try { saved = JSON.parse(win.localStorage.getItem(STORE) || "{}") || {}; } catch (e) { saved = {}; }
    var params = new win.URLSearchParams(win.location.search || "");
    function pick(v, list, d) { return list.indexOf(v) >= 0 ? v : d; }
    var S = {
      layer: pick(params.get("layer"), ["usd", "gold"], saved.layer || "usd"), win: pick(params.get("w"), WINDOWS, saved.win || "1M"), smode: saved.smode === "state" ? "state" : "move",
      palette: saved.palette === "cb" ? "cb" : "rg", view: pick(saved.view, Object.keys(VIEWS), "world"), unit: saved.unit === "ccy" ? "ccy" : "country",
      sort: null, find: "", region: "", sel: params.get("c") || null, range: "1Y", open: {}
    };
    S.sort = { key: "m" + S.win, dir: "desc" };
    var storedView = null;
    try { storedView = win.localStorage.getItem(VIEW_STORE); } catch (e2) { storedView = null; }
    var view = pick(params.get("view"), ["map", "indexes"], pick(storedView, ["map", "indexes"], S.sel ? "map" : "indexes"));
    var doc = null, world = null, by = {}, cby = {}, ccyDocs = {}, worldAsked = false;

    function save() { try { win.localStorage.setItem(STORE, JSON.stringify({ layer: S.layer, win: S.win, smode: S.smode, palette: S.palette, view: S.view, unit: S.unit })); } catch (e) {} }
    function getJson(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function colour(v) { var p = PALETTES[S.palette]; return !isNum(v) || v === 0 ? "" : (v > 0 ? p.up : p.dn); }
    function pct(v, d) { return isNum(v) ? "<span style='color:" + colour(v) + "'>" + fmtPct(v, d) + "</span>" : "<span class='dm-dim'>–</span>"; }
    function badge(m) {
      if (!m) return "<span class='dm-dim'>–</span>";
      return m.state ? "<span class='dm-badge' title='" + esc(m.why || "") + "' style='background:" + fill({ t: STATE_TONE[m.state], kind: "state", state: m.state }, S.palette) + "'>" + PLAIN[m.state] + "</span>" :
        "<span class='dm-badge dm-badge-none' title='" + esc(m.why || "") + "'>not rated</span>";
    }
    function seg(name, items, cur, attr) {
      return "<div class='dm-seg' role='group' aria-label='" + esc(name) + "'>" + items.map(function (it) {
        return "<button type='button' data-" + attr + "='" + it[0] + "' class='" + (String(cur) === String(it[0]) ? "on" : "") + "'" + (it[2] ? " title='" + esc(it[2]) + "'" : "") + ">" + esc(it[1]) + "</button>";
      }).join("") + "</div>";
    }

    /* ---- the two tabs: his desk, and the map */
    function drawTabs() {
      var chips = "";
      if (doc) {
        var b = ((doc.breadth || {}).usd || {})["1W"] || {}, g = (doc.gold || {}).spot || {}, dx = (doc.dollar || {}).dxy, st = (((doc.counts || {}).states || {}).usd || {}).currencies || {};
        chips = "<span>Against the dollar, one week: <b>" + (b.up || 0) + " up</b> · <b>" + (b.down || 0) + " down</b> · " + (b.flat || 0) + " flat</span>" +
          "<span><b>" + (st.pumping || 0) + "</b> pumping · <b>" + (st.dumping || 0) + "</b> dumping · <b>" + (st.steady || 0) + "</b> steady</span>" +
          (dx ? "<span>Dollar index <b>" + dx.last.toFixed(2) + "</b> " + pct((dx.chg || {})["1W"]) + " 1W</span>" : "") +
          "<span>Gold <b>$" + (isNum(g.last) ? group(g.last, 0) : "–") + "</b> " + pct((g.chg || {})["1M"]) + " 1M</span>";
      }
      tabs.innerHTML = "<button type='button' class='dw-tab" + (view === "indexes" ? " on" : "") + "' data-dwview='indexes' title='The DXY rebuilt from FRED and every FRED dollar index'>💵 Dollar indexes</button>" +
        "<button type='button' class='dw-tab" + (view === "map" ? " on" : "") + "' data-dwview='map' title='Every currency against the dollar and against gold: pumping, holding steady, dumping'>🌍 World map<span class='dw-long'> · currencies against the dollar and gold</span></button>" +
        "<div class='dw-chips'>" + chips + "</div>";
    }
    function setView(v, keep) {
      view = v === "map" ? "map" : "indexes";
      if (!keep) { try { win.localStorage.setItem(VIEW_STORE, view); } catch (e) {} }
      host.hidden = view !== "map";
      if (macroBody) macroBody.style.display = view === "map" ? "none" : "";
      content.classList.toggle("dw-on-map", view === "map");
      drawTabs();
      if (view === "map") {
        if (!worldAsked) { worldAsked = true; getJson(KEYS.world).then(function (w) { world = w; if (doc) drawMap(); }).catch(function () { world = { failed: true }; if (doc) drawMap(); }); }
        if (doc) render();
      }
    }

    /* ---- the bar above the map */
    function bar() {
      var h = "<div class='dm-row'><span class='dm-lbl'>Show</span>" + seg("Layer", LAYERS, S.layer, "layer") +
        "<span class='dm-lbl'>Colour by</span>" + seg("Colour", [["move", "The move"], ["state", "Pumping to dumping"]], S.smode, "smode") + "</div>";
      h += "<div class='dm-row'>" + (S.smode === "move" ? "<span class='dm-lbl'>Over</span>" + seg("Window", WINDOWS.map(function (w) { return [w, w, WINDOW_NAME[w]]; }), S.win, "win") : "") +
        "<span class='dm-lbl'>Look at</span>" + seg("View", Object.keys(VIEWS).map(function (k) { return [k, VIEWS[k][0]]; }), S.view, "view") +
        "<span class='dm-lbl'>Colours</span>" + seg("Colours", [["rg", "Red / green"], ["cb", "Orange / blue", "for red-green colour blindness"]], S.palette, "pal") + "</div>";
      q("#dm-bar").innerHTML = h;
    }

    /* ---- the map */
    function drawMap() {
      var mapEl = q("#dm-map");
      q("#dm-map-title").innerHTML = "<b>" + esc(layerTitle(S)) + "</b>";
      if (!world) { mapEl.innerHTML = "<div class='dm-dim'>Reading the outlines…</div>"; return; }
      if (!world.paths) { mapEl.innerHTML = "<div class='dm-dim'>The map's outlines could not be read; every figure is in the table below.</div>"; return; }
      var vb = VIEWS[S.view][1], k = 960 / vb[2], h = "", labels = [], iso, c, val, n = 0, blank = 0;
      h += "<svg viewBox='" + vb.join(" ") + "' role='img' aria-label='" + esc(layerTitle(S)) + "' preserveAspectRatio='xMidYMid meet'><rect x='0' y='0' width='960' height='415' fill='" + INK.sea + "'/>";
      for (iso in world.paths) {
        c = cby[iso];
        val = valueOf(c, rowOf(c, by), S);
        if (val.t != null) n++; else if (c) blank++;
        h += "<path d='" + world.paths[iso] + "' data-iso='" + iso + "' class='dm-land" + (c && rowOf(c, by) ? " has" : "") + (S.sel === iso ? " sel" : "") + "' fill='" + (c && c.why_blank ? "url(#dm-hatch)" : fill(val, S.palette)) +
          "' stroke='" + INK.edge + "' stroke-width='" + (0.5 / k).toFixed(3) + "'/>";
        if (c && val.text && S.smode === "move" && world.centroids && world.centroids[iso]) labels.push({ x: world.centroids[iso][0], y: world.centroids[iso][1], text: val.text, iso: iso, w: Math.abs(val.t == null ? 0 : val.t) });
      }
      (doc.countries || []).forEach(function (c2) {
        if (world.paths[c2.iso3] || !c2.dot) return;
        var val2 = valueOf(c2, rowOf(c2, by), S), p = project(c2.dot[0], c2.dot[1]);
        if (val2.t != null) n++;
        h += "<circle cx='" + p[0].toFixed(1) + "' cy='" + p[1].toFixed(1) + "' r='" + (4.2 / Math.sqrt(k)).toFixed(2) + "' data-iso='" + c2.iso3 + "' class='dm-land has" + (S.sel === c2.iso3 ? " sel" : "") + "' fill='" + fill(val2, S.palette) +
          "' stroke='" + INK.txt + "' stroke-width='" + (0.8 / k).toFixed(3) + "'/>";
      });
      h += "<defs><pattern id='dm-hatch' width='3' height='3' patternUnits='userSpaceOnUse' patternTransform='rotate(45)'><rect width='3' height='3' fill='" + PALETTES[S.palette].none + "'/><line x1='0' y1='0' x2='0' y2='3' stroke='" + INK.dim + "' stroke-width='0.8'/></pattern></defs>";
      var fs = 9.5 / k, placed = [];
      labels.sort(function (a, b) { return b.w - a.w; }).forEach(function (L) {            // the largest moves are labelled first; a label that would sit on another is left to the pointer
        if (L.x < vb[0] || L.x > vb[0] + vb[2] || L.y < vb[1] || L.y > vb[1] + vb[3]) return;
        var w = L.text.length * fs * 0.56, box = [L.x - w / 2, L.y - fs * 0.6, L.x + w / 2, L.y + fs * 0.6], i;
        for (i = 0; i < placed.length; i++) if (box[0] < placed[i][2] && box[2] > placed[i][0] && box[1] < placed[i][3] && box[3] > placed[i][1]) return;
        placed.push(box);
        h += "<text x='" + L.x.toFixed(1) + "' y='" + (L.y + fs * 0.35).toFixed(1) + "' font-size='" + fs.toFixed(2) + "' text-anchor='middle' class='dm-map-lbl' data-iso='" + L.iso + "'>" + esc(L.text) + "</text>";
      });
      h += "</svg>";
      mapEl.innerHTML = h;
      mapEl.setAttribute("data-coloured", n);
      q("#dm-map-title").innerHTML = "<b>" + esc(layerTitle(S)) + "</b><span class='dm-dim'> · " + n + " countries coloured · click a country for its currency</span>";
      q("#dm-legend").innerHTML = legendStops(S).map(function (st) { return "<span><i style='background:" + fill(st, S.palette) + "'></i>" + esc(st.label) + "</span>"; }).join("") +
        "<span><i style='background:repeating-linear-gradient(45deg," + PALETTES[S.palette].none + " 0 2px," + INK.dim + " 2px 3px)'></i>no quote in the warehouse (" + (doc.counts || {}).countries_blank + ")</span>";
      var note = S.layer === "gold" ? "A plus is the currency gaining on gold; gold priced in that currency moves the other way. The United States is the dollar itself against gold." :
        "A plus is the currency gaining on the dollar. The United States and the countries that use the dollar are drawn by the dollar index, rebuilt from six pairs: a plus there is the dollar gaining.";
      q("#dm-map-note").textContent = note + " Countries that share a currency share its colour.";
    }
    function tipHtml(c) {
      if (!c) return "";
      var row = rowOf(c, by), v = valueOf(c, row, S), h = "<b>" + esc(c.name) + "</b> <span>" + esc(c.ccy_name || c.ccy) + " · " + esc(c.ccy) + "</span>";
      if (!row) return h + "<div><span>" + esc(c.why_blank || "nothing held") + "</span></div>";
      h += "<div class='dm-tip-main'>" + (v.text ? esc(v.text) + " <span>" + esc(v.note || "") + "</span>" : "<span>" + esc(v.note || "") + "</span>") + "</div>";
      if (HOW[c.how]) h += "<div><span>" + esc(c.note || (c.name + " " + (c.how === "uses" ? "uses the " + (c.ccy_name || c.ccy).toLowerCase() : "is " + HOW[c.how]))) + "</span></div>";
      if (!row.is_dollar) h += "<div>" + fmtQuote(row.per_usd) + " <span>for one dollar · " + esc(day(row.date)) + "</span></div>";
      ["usd", "gold"].forEach(function (L) {
        var m = row[L]; if (!m) return;
        h += "<div><span>" + (L === "usd" ? (row.is_dollar ? "Dollar index" : "Dollar") : "Gold") + "</span> 1W " + fmtPct((m.chg || {})["1W"], 1) + " · 1M " + fmtPct((m.chg || {})["1M"], 1) + " · 3M " + fmtPct((m.chg || {})["3M"], 1) + " · <b>" + esc(m.state ? PLAIN[m.state] : "not rated") + "</b></div>";
      });
      return h;
    }

    /* ---- tiles */
    function glance() {
      var g = (doc.gold || {}).spot || {}, dx = (doc.dollar || {}).dxy, b = ((doc.breadth || {})[S.layer] || {})[S.win] || {}, st = (((doc.counts || {}).states || {})[S.layer] || {}).currencies || {}, all = (doc.dollar || {}).against_all || {};
      var have = (doc.currencies || []).filter(function (r) { return r[S.layer] && isNum((r[S.layer].chg || {})[S.win]) && !(S.layer === "usd" && r.is_dollar) && !(r.usd && r.usd.fixed && S.layer === "usd"); });
      have.sort(function (a, x) { return x[S.layer].chg[S.win] - a[S.layer].chg[S.win]; });
      var top = have[0], bot = have[have.length - 1];
      var t = function (small, big, em) { return "<div class='dm-tile'><small>" + small + "</small><b>" + big + "</b><em>" + em + "</em></div>"; };
      q("#dm-glance").innerHTML =
        t("The dollar index", dx ? dx.last.toFixed(2) : "–", dx ? "1W " + pct((dx.chg || {})["1W"]) + " · 1M " + pct((dx.chg || {})["1M"]) + " · " + esc(dx.state ? PLAIN[dx.state] : "not rated") + " · against the median currency " + pct(all[S.win]) + " " + S.win : esc((doc.dollar || {}).dxy_missing || "")) +
        t("Gold, dollars an ounce", isNum(g.last) ? "$" + group(g.last, 0) : "–", "1W " + pct((g.chg || {})["1W"]) + " · 1M " + pct((g.chg || {})["1M"]) + " · 1Y " + pct((g.chg || {})["1Y"]) + " · " + esc(g.state ? PLAIN[g.state] : "")) +
        t("Currencies " + LAYER_WORD[S.layer] + ", " + S.win, "<span style='color:" + PALETTES[S.palette].up + "'>" + (b.up || 0) + " up</span> · <span style='color:" + PALETTES[S.palette].dn + "'>" + (b.down || 0) + " down</span>", (b.flat || 0) + " flat of " + (b.n || 0) + " · the median moved " + pct(b.median)) +
        t("By the rule, " + LAYER_WORD[S.layer], (st.pumping || 0) + " pumping · " + (st.dumping || 0) + " dumping", (st.steady || 0) + " holding steady · " + (st.rising || 0) + " rising · " + (st.falling || 0) + " falling · " + (st.mixed || 0) + " mixed") +
        (top ? t("Strongest, " + S.win, esc(top.ccy) + " " + pct(top[S.layer].chg[S.win]), esc(top.name)) : "") + (bot && bot !== top ? t("Weakest, " + S.win, esc(bot.ccy) + " " + pct(bot[S.layer].chg[S.win]), esc(bot.name)) : "");
    }

    /* ---- pumping, holding steady, dumping */
    function boardList(key, title, rows) {
      var openAll = !!S.open[key], show = openAll ? rows : rows.slice(0, 8), tone = { pumping: 1, steady: 0, dumping: -1 }[key];
      var h = "<div class='dm-board' data-board='" + key + "'><h3><span class='dm-badge' style='background:" + fill({ t: tone, kind: "state", state: key === "steady" ? "STEADY" : null }, S.palette) + "'>" + title + "</span><span class='dm-n'>" + rows.length + (rows.length === 1 ? " currency" : " currencies") + "</span></h3>";
      if (!rows.length) h += "<div class='dm-dim'>None today.</div>";
      show.forEach(function (r) {
        var m = r[S.layer], who = (r.countries || []).map(function (i) { return cby[i] ? cby[i].name : i; });
        h += "<div class='dm-item' data-ccy='" + esc(r.ccy) + "'><b>" + esc(r.name) + " <span class='dm-dim'>" + esc(r.ccy) + "</span></b><span>1M " + pct((m.chg || {})["1M"], 1) + "</span><span>3M " + pct((m.chg || {})["3M"], 1) + "</span>" +
          "<small>" + esc(who.length > 3 ? who.slice(0, 3).join(", ") + " and " + (who.length - 3) + " more" : who.join(", ")) + (m.fixed ? " · " + esc(m.why) : "") + (m.record ? " · at a record " + m.record + " in the bank's history" : "") + "</small></div>";
      });
      if (rows.length > 8) h += "<button type='button' class='dm-more' data-open='" + key + "'>" + (openAll ? "Show the first 8" : "Show all " + rows.length) + "</button>";
      return h + "</div>";
    }
    function drawBoards() {
      var b = boards(doc, by, S.layer);
      q("#dm-h-boards").textContent = "Pumping, holding steady, dumping · " + LAYER_WORD[S.layer];
      q("#dm-boards").innerHTML = "<div class='dm-boards'>" + boardList("pumping", "Pumping", b.pumping) + boardList("steady", "Holding steady", b.steady) + boardList("dumping", "Dumping", b.dumping) + "</div>" +
        "<p class='dm-fine'>In between: " + b.rising.length + " rising, " + b.falling.length + " falling, " + b.mixed.length + " mixed (all in the table below). " + esc(((doc.rules || {})[S.layer === "gold" ? "gold_bands" : "pumping"]) || "") + " " + esc((doc.rules || {}).steady || "") + "</p>";
    }

    /* ---- every country */
    function tableBar() {
      q("#dm-tools").innerHTML = "<input id='dm-find' type='search' placeholder='Find a country or a currency' value='" + esc(S.find) + "' aria-label='Find a country or a currency'>" +
        seg("Rows", [["country", "Countries"], ["ccy", "Currencies"]], S.unit, "unit") +
        (S.unit === "country" ? seg("Region", [["", "All"]].concat(Object.keys(REGION).map(function (k) { return [k, REGION[k]]; })), S.region, "region") : "") +
        "<button type='button' id='dm-csv'>Save as a file</button><span class='dm-dim' id='dm-count'></span>";
    }
    function table() {
      var cols = columns(S), col = cols.filter(function (c) { return c.k === S.sort.key; })[0] || cols[3 + WINDOWS.indexOf(S.win)];
      var rows = tableRows(doc, by, S.unit).filter(function (x) {
        if (S.unit === "country" && S.region && x.region !== S.region) return false;
        if (!S.find) return true;
        var hay = (x.name + " " + x.code + " " + (x.row ? x.row.name : "") + " " + (x.c && x.c.ccy_name ? x.c.ccy_name : "")).toLowerCase();
        return hay.indexOf(S.find) >= 0;
      });
      rows = sortRows(rows, col, S.sort.dir);
      var h = "<div class='dm-x'><table class='dm-t' id='dm-t'><thead><tr>" + cols.map(function (c) {
        return "<th class='" + (c.text ? "l " : "") + (c.k === col.k ? "on" : "") + "' data-sort='" + c.k + "'" + (c.text ? " data-text='1'" : "") + (c.tip ? " title='" + esc(c.tip) + "'" : "") + ">" + esc(c.t) + (c.k === col.k ? (S.sort.dir === "asc" ? " ▲" : " ▼") : "") + "</th>";
      }).join("") + "</tr></thead><tbody>";
      rows.forEach(function (x) {
        var selected = S.unit === "country" ? S.sel === x.key : (S.sel && cby[S.sel] && cby[S.sel].ccy === x.key);
        h += "<tr " + (S.unit === "country" ? "data-iso='" + x.key + "'" : "data-ccy='" + x.key + "'") + (selected ? " class='sel'" : "") + ">" + cols.map(function (c) {
          var v = c.get(x);
          if (c.k === "name") return "<td class='l'>" + esc(x.name) + (x.c && x.c.why_blank ? " <span class='dm-dim' title='" + esc(x.c.why_blank) + "'>· no quote</span>" : "") + "</td>";
          if (c.k === "code") return "<td class='l'>" + esc(x.code) + (S.unit === "country" && x.c && HOW[x.c.how] ? " <span class='dm-dim' title='" + esc(x.c.note || HOW[x.c.how]) + "'>· " + (x.c.how === "euro" ? "euro" : x.c.how === "union" ? "union" : x.c.how === "uses" ? "uses" : "at par") + "</span>" : "") + "</td>";
          if (c.kind === "quote") return "<td>" + (v == null ? "<span class='dm-dim'>–</span>" : fmtQuote(v)) + "</td>";
          if (c.kind === "pct") return "<td>" + pct(v) + "</td>";
          if (c.kind === "state") return "<td>" + badge(x.row && x.row[c.layer]) + "</td>";
          if (c.kind === "pos") return "<td>" + (v == null ? "<span class='dm-dim'>–</span>" : "<span class='dm-pos'><i style='left:" + clamp(v, 0, 100) * 0.51 + "px'></i></span>" + Math.round(v)) + "</td>";
          return "<td>" + (v == null ? "–" : v) + "</td>";
        }).join("") + "</tr>";
      });
      q("#dm-table").innerHTML = h + "</tbody></table></div>";
      q("#dm-count").textContent = rows.length + (S.unit === "country" ? " countries" : " currencies");
      q("#dm-h-table").textContent = S.unit === "country" ? "Every country" : "Every currency";
    }

    /* ---- one currency's sheet */
    function lineChart(lines, o) {
      var W = o.w || 760, H = o.h || 230, L = 52, R = 10, T = 10, B = 22, xs = [], lo = Infinity, hi = -Infinity, i, j;
      lines.forEach(function (ln) { ln.d.forEach(function (d, k) { if (isNum(ln.v[k])) { xs.push(d); lo = Math.min(lo, ln.v[k]); hi = Math.max(hi, ln.v[k]); } }); });
      if (!xs.length) return "<div class='dm-dim'>No history is held.</div>";
      xs = xs.sort().filter(function (d, k, a) { return !k || d !== a[k - 1]; });
      if (o.zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
      var pad = (hi - lo) * 0.06 || Math.abs(hi) * 0.05 || 1;
      lo -= pad; hi += pad;
      var t0 = Date.parse(xs[0]), t1 = Date.parse(xs[xs.length - 1]), X = function (d) { return L + (W - L - R) * (t1 === t0 ? 0.5 : (Date.parse(d) - t0) / (t1 - t0)); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
      var h = "<svg viewBox='0 0 " + W + " " + H + "' class='dm-chart'>";
      for (i = 0; i <= 4; i++) { var gv = lo + (hi - lo) * i / 4; h += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='" + INK.line + "' stroke-width='1'/><text x='" + (L - 6) + "' y='" + (Y(gv) + 3.5).toFixed(1) + "' text-anchor='end' class='dm-ax'>" + esc(o.fmt(gv)) + "</text>"; }
      if (o.zero) h += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='" + INK.dim + "' stroke-width='1' stroke-dasharray='3 3'/>";
      [0, 0.5, 1].forEach(function (f) { var d = xs[Math.round((xs.length - 1) * f)]; h += "<text x='" + X(d).toFixed(1) + "' y='" + (H - 6) + "' text-anchor='" + (f === 0 ? "start" : f === 1 ? "end" : "middle") + "' class='dm-ax'>" + esc(day(d)) + "</text>"; });
      lines.forEach(function (ln) {
        var p = "", pen = false;
        for (j = 0; j < ln.d.length; j++) { if (!isNum(ln.v[j])) { pen = false; continue; } p += (pen ? "L" : "M") + X(ln.d[j]).toFixed(1) + "," + Y(ln.v[j]).toFixed(1); pen = true; }
        h += "<path d='" + p + "' fill='none' stroke='" + ln.color + "' stroke-width='2' stroke-linejoin='round'/>";
      });
      h += "<line class='dm-cross' x1='0' x2='0' y1='" + T + "' y2='" + (H - B) + "' stroke='" + INK.dim + "' stroke-width='1' visibility='hidden'/><rect class='dm-hit' x='" + L + "' y='" + T + "' width='" + (W - L - R) + "' height='" + (H - T - B) + "' fill='transparent'/></svg>";
      return "<div class='dm-chartbox' data-lines='" + esc(JSON.stringify(lines.map(function (ln) { return { n: ln.name, c: ln.color, d: ln.d, v: ln.v }; }))) + "' data-x0='" + t0 + "' data-x1='" + t1 + "' data-l='" + L + "' data-r='" + R + "' data-w='" + W + "' data-unit='" + esc(o.unit || "") + "'>" + h +
        "<div class='dm-read'>" + lines.map(function (ln) { return "<span><i style='background:" + ln.color + "'></i>" + esc(ln.name) + "</span>"; }).join("") + "<em></em></div></div>";
    }
    function wireCharts(scope) {
      Array.prototype.forEach.call(scope.querySelectorAll(".dm-chartbox"), function (box) {
        var lines = JSON.parse(box.getAttribute("data-lines")), t0 = +box.getAttribute("data-x0"), t1 = +box.getAttribute("data-x1"), L = +box.getAttribute("data-l"), R = +box.getAttribute("data-r"), W = +box.getAttribute("data-w");
        var svg = box.querySelector("svg"), cross = box.querySelector(".dm-cross"), out = box.querySelector(".dm-read em"), unit = box.getAttribute("data-unit");
        var move = function (ev) {
          var r = svg.getBoundingClientRect(), x = (ev.clientX - r.left) / r.width * W, f = clamp((x - L) / (W - L - R), 0, 1), t = t0 + (t1 - t0) * f, best = null;
          lines[0].d.forEach(function (d) { var g = Math.abs(Date.parse(d) - t); if (best == null || g < best[0]) best = [g, d]; });
          if (!best) return;
          var xx = L + (W - L - R) * (t1 === t0 ? 0.5 : (Date.parse(best[1]) - t0) / (t1 - t0));
          cross.setAttribute("x1", xx); cross.setAttribute("x2", xx); cross.setAttribute("visibility", "visible");
          out.textContent = day(best[1]) + ": " + lines.map(function (ln) { var i = ln.d.indexOf(best[1]); return ln.n + " " + (i >= 0 && isNum(ln.v[i]) ? (unit === "%" ? fmtPct(ln.v[i], 1) : fmtQuote(ln.v[i])) : "–"); }).join(" · ");
        };
        svg.addEventListener("mousemove", move);
        svg.addEventListener("mouseleave", function () { cross.setAttribute("visibility", "hidden"); out.textContent = ""; });
      });
    }
    function cut(hist, range) {
      var d = hist.d || [], n = d.length, i = 0;
      if (range !== "ALL" && n) { var floor = new Date(Date.parse(d[n - 1]) - (range === "3Y" ? 1096 : 366) * 864e5).toISOString().slice(0, 10); while (i < n && d[i] < floor) i++; }
      return { d: d.slice(i), usd: (hist.usd_per || []).slice(i), oz: (hist.oz_per || []).slice(i) };
    }
    function rebase(v) { var b = null, i; for (i = 0; i < v.length; i++) if (isNum(v[i])) { b = v[i]; break; } return v.map(function (x) { return isNum(x) && b ? (x / b - 1) * 100 : null; }); }
    function sheet() {
      var el = q("#dm-sheet"), c = S.sel && cby[S.sel], row = rowOf(c, by);
      if (!c) { el.innerHTML = ""; return; }
      if (!row) { el.innerHTML = "<div class='dm-sh-h'><h3>" + esc(c.name) + "</h3><span class='dm-dim'>" + esc(c.ccy_name || c.ccy) + " · " + esc(c.ccy) + "</span><button type='button' data-close='1'>Close</button></div><p class='dm-quote'>" + esc(c.why_blank || "Nothing is held for it.") + "</p>"; return; }
      var u = row.usd, g = row.gold, who = (row.countries || []).map(function (i) { return cby[i] ? cby[i].name : i; });
      var h = "<div class='dm-sh-h'><h3>" + esc(row.name) + "</h3><span class='dm-dim'>" + esc(row.ccy) + (c.ccy === row.ccy && c.name !== row.name ? " · opened from " + esc(c.name) : "") + "</span><button type='button' data-close='1'>Close</button></div>";
      h += "<p class='dm-quote'>" + (row.is_dollar ? "The dollar index, rebuilt on the bank's closes: <b>" + (u && isNum(u.index) ? u.index.toFixed(2) : "–") + "</b>" :
        "<b>" + fmtQuote(row.per_usd) + "</b> for one dollar · one unit is <b>$" + fmtQuote(row.usd_per) + "</b> <span class='dm-dim'>(the bank's " + esc(row.pair) + ")</span>") +
        (g && isNum(g.px) ? " · gold is <b>" + fmtQuote(g.px) + "</b> an ounce in it" : "") + " · " + esc(day(row.date)) + "</p>";
      h += "<p class='dm-who'>" + (who.length > 1 ? "<b>" + who.length + " countries are drawn by it:</b> " : "<b>Country:</b> ") + esc(who.join(", ")) + (c.note ? " · " + esc(c.note) : "") + (row.quoted_as ? " · " + esc(row.quoted_as) : "") + "</p>";
      h += "<div class='dm-x'><table class='dm-t dm-win'><thead><tr><th class='l'></th>" + WINDOWS.map(function (w) { return "<th title='" + esc(WINDOW_NAME[w]) + "'>" + w + "</th>"; }).join("") + "<th>State</th></tr></thead><tbody>" +
        (u ? "<tr><td class='l'>" + (row.is_dollar ? "The dollar index" : "Against the dollar") + "</td>" + WINDOWS.map(function (w) { return "<td>" + pct((u.chg || {})[w]) + "</td>"; }).join("") + "<td>" + badge(u) + "</td></tr>" : "") +
        (g ? "<tr><td class='l'>Against gold</td>" + WINDOWS.map(function (w) { return "<td>" + pct((g.chg || {})[w]) + "</td>"; }).join("") + "<td>" + badge(g) + "</td></tr>" +
          "<tr><td class='l dm-dim'>Gold priced in it</td>" + WINDOWS.map(function (w) { return "<td>" + pct(goldIn((g.chg || {})[w])) + "</td>"; }).join("") + "<td></td></tr>" : "") + "</tbody></table></div>";
      var tile = function (small, big, em) { return "<div class='dm-tile'><small>" + small + "</small><b>" + big + "</b><em>" + em + "</em></div>"; };
      h += "<div class='dm-tiles' style='margin-top:12px'>";
      if (u) h += tile(row.is_dollar ? "The dollar index, by the rule" : "Against the dollar, by the rule", badge(u), esc(u.why || "")) ;
      if (g) h += tile("Against gold, by the rule", badge(g), esc(g.why || ""));
      if (u && isNum(u.pos52)) h += tile("Its last year, against the dollar", Math.round(u.pos52) + " of 100", pct(u.from_high) + " from the high · " + pct(u.from_low) + " from the low · the whole range " + (isNum(u.width52) ? u.width52.toFixed(1) + "%" : "–"));
      if (u && isNum(u.sigma)) h += tile("An ordinary day", "±" + u.sigma.toFixed(2) + "%", "the last session was " + (isNum(u.z1d) ? Math.abs(u.z1d).toFixed(1) + " of those" : "–") + (u.big_day ? " · largest day of the year " + fmtPct(u.big_day[1]) + " on " + esc(day(u.big_day[0])) : ""));
      if (u && u.record) h += tile("A record", "Record " + u.record, "the " + (u.record === "low" ? "lowest" : "highest") + " close against the dollar the bank holds, since " + esc(day(row.history_from)));
      if (row.bad_prints_dropped) h += tile("Bad prints left out", String(row.bad_prints_dropped.length), esc(row.bad_prints_dropped.slice(-4).map(day).join(", ")) + ": a jump the next close took back");
      if (row.held_back) h += tile("Its last close is held back", fmtPct(row.held_back[1]), "on " + esc(day(row.held_back[0])) + ": this quote has printed badly before, so the jump waits for the next close to confirm it");
      h += "</div><div id='dm-sheet-more'></div>";
      el.innerHTML = h;
      more(row);
    }
    function more(row) {
      var m = q("#dm-sheet-more"), cd = ccyDocs[row.ccy];
      if (!m) return;
      if (!cd) { m.innerHTML = "<p class='dm-dim'>Reading its history…</p>"; return; }
      if (cd.failed) { m.innerHTML = "<p class='dm-dim'>Its own document could not be read; the figures above are from the desk's document.</p>"; return; }
      var hist = S.range === "ALL" ? cd.monthly : cd.daily, x = cut(hist || {}, S.range), per = x.usd.map(function (v) { return isNum(v) && v ? 1 / v : null; }), gpx = x.oz.map(function (v) { return isNum(v) && v ? 1e6 / v : null; });
      var h = "<div class='dm-row' style='margin-top:14px'><span class='dm-lbl'>History</span>" + seg("Range", [["1Y", "One year"], ["3Y", "Three years"], ["ALL", "Everything held, month by month"]], S.range, "range") + "<span class='dm-dim'>since " + esc(day(x.d[0])) + "</span></div>";
      h += "<h3>" + (row.is_dollar ? "The dollar index and the dollar against gold" : esc(row.name) + " against the dollar and against gold") + ", percent since the start of the range</h3>" +
        lineChart([{ name: row.is_dollar ? "Dollar index" : "Against the dollar", color: INK.usd, d: x.d, v: rebase(x.usd) }, { name: "Against gold", color: PALETTES[S.palette].up, d: x.d, v: rebase(x.oz) }], { w: 900, h: 250, zero: true, unit: "%", fmt: function (v) { return sign(v, 0) + "%"; } });
      h += "<div class='dm-cols'>" + (row.is_dollar ? "" : "<div><h3>" + esc(row.ccy) + " for one dollar</h3>" + lineChart([{ name: esc(row.ccy) + " for one dollar", color: INK.quote, d: x.d, v: per }], { w: 440, h: 190, fmt: fmtQuote }) + "</div>") +
        "<div><h3>Gold, an ounce, in " + esc(row.ccy) + "</h3>" + lineChart([{ name: "Gold in " + esc(row.ccy), color: INK.gold, d: x.d, v: gpx }], { w: 440, h: 190, fmt: fmtQuote }) + "</div></div>";
      h += "<p class='dm-fine'>History in the bank since " + esc(day(cd.history_from)) + ". Its own document: <a href='/" + KEYS.ccy + esc(row.ccy) + ".json' target='_blank' rel='noopener' style='color:#b5ad99'>" + KEYS.ccy + esc(row.ccy) + ".json</a></p>";
      m.innerHTML = h;
      wireCharts(m);
    }
    /* bring a block to the top of the view by scrolling the view itself: the page around the desk does not move */
    function bring(el, smooth) {
      if (!el) return;
      var top = el.getBoundingClientRect().top - host.getBoundingClientRect().top + host.scrollTop - 8;
      if (host.scrollTo) host.scrollTo({ top: Math.max(0, top), behavior: smooth === false ? "auto" : "smooth" }); else host.scrollTop = Math.max(0, top);
    }
    function open(iso, scroll) {
      S.sel = iso; tip.style.display = "none";
      drawMap(); table(); sheet();
      var c = cby[iso], row = rowOf(c, by);
      if (scroll !== false) bring(q("#dm-sheet"));
      if (row && !ccyDocs[row.ccy]) {
        getJson(KEYS.ccy + row.ccy + ".json").then(function (d) { ccyDocs[row.ccy] = d; }).catch(function () { ccyDocs[row.ccy] = { failed: true }; })
          .then(function () { var now = S.sel && rowOf(cby[S.sel], by); if (now && now.ccy === row.ccy) more(now); });
      }
    }
    function openCcy(code) { var r = by[code]; if (!r) return; var iso = (r.countries || [])[0]; if (S.sel && cby[S.sel] && cby[S.sel].ccy === code) iso = S.sel; if (iso) open(iso); }
    function method() {
      var r = doc.rules || {}, chk = checkGold(doc), gf = (doc.gold || {}).future, gs = (doc.gold || {}).spot || {};
      var h = "<div class='dm-cols'><div><h3>How it is measured</h3><ul class='dm-rules'>" + ["measure", "windows", "sessions", "pumping", "steady", "between", "gold_bands", "gold_days", "fixed", "bad_prints", "dollar", "shared", "blank"].map(function (k) { return r[k] ? "<li>" + esc(r[k]) + "</li>" : ""; }).join("") + "</ul>" +
        "<p class='dm-fine' id='dm-check'>" + (chk.n ? "Checked on this page: for " + chk.ok + " of " + chk.n + " currencies, gold priced in the currency equals gold in dollars times the currency's quote, within 0.2%" + (chk.worst > 0.2 ? " (widest gap " + chk.worst.toFixed(2) + "%, " + esc(chk.who) + ")" : "") + "." : "") + "</p>" +
        "<p class='dm-fine'>" + esc((doc.gold || {}).note || "") + (gf ? " Spot " + fmtPct((gs.chg || {})["1M"]) + " over a month, the future " + fmtPct((gf.chg || {})["1M"]) + "." : "") + "</p></div>" +
        "<div><h3>Where it is read</h3><div class='dm-x'><table class='dm-t'><tbody>" + (doc.sources || []).map(function (s) { return "<tr><td class='l'>" + esc(s.what) + "</td><td class='l dm-dim dm-key'>" + esc(s.key) + "</td><td class='l dm-dim'>" + esc(s.engine) + "</td></tr>"; }).join("") + "</tbody></table></div>" +
        "<p class='dm-fine'>Everything comes from the site's own warehouse; the engine asks no provider. Run " + esc(String(doc.generated_at || "").replace("T", " ").slice(0, 16)) + " UTC, engine justhodl-dollar-desk " + esc(doc.version) + ". The desk's own document: <a href='/" + KEYS.desk + "' target='_blank' rel='noopener' style='color:#b5ad99'>" + KEYS.desk + "</a></p>" +
        ((doc.blank || []).length ? "<h3>No quote in the warehouse (" + doc.blank.length + ")</h3><p class='dm-fine' id='dm-blank'>" + doc.blank.map(function (x) { return esc(x.name) + " (" + esc(x.ccy) + ")"; }).join(", ") + ". They are named, never estimated.</p>" : "") +
        ((doc.left_out || []).length ? "<h3>Left out this run</h3><ul class='dm-rules'>" + doc.left_out.map(function (x) { return "<li><b>" + esc(x.name) + "</b> (" + esc(x.ccy) + "): " + esc(x.why) + "</li>"; }).join("") + "</ul>" : "") +
        ((doc.notes || []).length ? "<h3>Notes of this run</h3><ul class='dm-rules'>" + doc.notes.map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul>" : "") + "</div></div>";
      q("#dm-method").innerHTML = h;
    }
    function render() { q("#dm-status").innerHTML = statusLine(doc); glance(); bar(); drawMap(); drawBoards(); tableBar(); table(); sheet(); method(); host.setAttribute("data-drawn", "1"); }

    tabs.addEventListener("click", function (ev) { var el = ev.target.closest("[data-dwview]"); if (el) setView(el.getAttribute("data-dwview")); });
    host.addEventListener("click", function (ev) {
      var t = ev.target, el;
      if ((el = t.closest("[data-layer]"))) { S.layer = el.getAttribute("data-layer"); S.sort = { key: "m" + S.win, dir: "desc" }; save(); render(); return; }
      if ((el = t.closest("[data-win]"))) { var was = "m" + S.win; S.win = el.getAttribute("data-win"); if (S.sort.key === was || /^o/.test(S.sort.key)) S.sort = { key: "m" + S.win, dir: S.sort.dir }; save(); bar(); drawMap(); glance(); table(); return; }
      if ((el = t.closest("[data-smode]"))) { S.smode = el.getAttribute("data-smode"); save(); bar(); drawMap(); return; }
      if ((el = t.closest("[data-view]"))) { S.view = el.getAttribute("data-view"); save(); bar(); drawMap(); return; }
      if ((el = t.closest("[data-pal]"))) { S.palette = el.getAttribute("data-pal"); save(); render(); return; }
      if ((el = t.closest("[data-unit]"))) { S.unit = el.getAttribute("data-unit"); save(); tableBar(); table(); return; }
      if ((el = t.closest("[data-region]"))) { S.region = el.getAttribute("data-region"); tableBar(); table(); return; }
      if ((el = t.closest("[data-range]"))) { S.range = el.getAttribute("data-range"); var rw = S.sel && rowOf(cby[S.sel], by); if (rw) more(rw); return; }
      if ((el = t.closest("[data-open]"))) { var k = el.getAttribute("data-open"); S.open[k] = !S.open[k]; drawBoards(); return; }
      if ((el = t.closest("[data-close]"))) { S.sel = null; drawMap(); table(); sheet(); return; }
      if ((el = t.closest("th[data-sort]"))) { S.sort = nextSort(S.sort, el.getAttribute("data-sort"), !!el.getAttribute("data-text")); table(); return; }
      if (t.id === "dm-csv") {
        var cols = columns(S), col = cols.filter(function (c) { return c.k === S.sort.key; })[0] || cols[3], csv = toCsv(sortRows(tableRows(doc, by, S.unit), col, S.sort.dir), cols);
        var a = doc0.createElement("a"); a.href = win.URL.createObjectURL(new win.Blob([csv], { type: "text/csv" })); a.download = "currencies-" + (S.layer === "gold" ? "against-gold-" : "against-the-dollar-") + ((doc.as_of || {}).currencies || "") + ".csv"; doc0.body.appendChild(a); a.click(); a.remove(); return;
      }
      if ((el = t.closest("[data-ccy]"))) { openCcy(el.getAttribute("data-ccy")); return; }
      if ((el = t.closest("[data-iso]")) && cby[el.getAttribute("data-iso")]) { open(el.getAttribute("data-iso")); return; }
    });
    host.addEventListener("input", function (ev) { if (ev.target.id === "dm-find") { S.find = ev.target.value.trim().toLowerCase(); table(); } });
    var tip = q("#dm-tip");
    host.addEventListener("mousemove", function (ev) {
      var el = ev.target.closest && ev.target.closest("#dm-map [data-iso]");
      if (!el || !cby[el.getAttribute("data-iso")]) { tip.style.display = "none"; return; }
      tip.innerHTML = tipHtml(cby[el.getAttribute("data-iso")]);
      tip.style.display = "block";
      var x = ev.clientX + 14, y = ev.clientY + 14, vw = win.innerWidth || 1200, vh = win.innerHeight || 800;
      if (x + 320 > vw) x = Math.max(4, ev.clientX - 324);
      if (y + tip.offsetHeight + 8 > vh) y = Math.max(4, ev.clientY - tip.offsetHeight - 14);
      tip.style.left = x + "px"; tip.style.top = y + "px";
    });
    host.addEventListener("mouseleave", function () { tip.style.display = "none"; });
    host.addEventListener("scroll", function () { tip.style.display = "none"; });

    var api2 = { setView: setView, state: S, host: host, tabs: tabs, bring: bring };
    win.JHDollarMapView = api2;
    setView(view, true);
    return getJson(KEYS.desk).then(function (d) {
      doc = d;
      (doc.currencies || []).forEach(function (r) { by[r.ccy] = r; });
      (doc.countries || []).forEach(function (c) { cby[c.iso3] = c; });
      if (S.sel && !cby[S.sel]) S.sel = null;
      host.setAttribute("data-ready", "1"); tabs.setAttribute("data-ready", "1");
      drawTabs();
      if (view === "map") { render(); if (S.sel) open(S.sel, false); }
      return api2;
    }).catch(function (e) {
      q("#dm-status").innerHTML = "<b>The desk's document could not be read</b> <span class='dm-dim'>(" + esc(e && e.message) + "). It is written once a day by justhodl-dollar-desk.</span>";
      host.setAttribute("data-ready", "0"); tabs.setAttribute("data-ready", "0");
      return api2;
    });
  }

  var api = {
    mount: mount, PALETTES: PALETTES, WINDOWS: WINDOWS, LAYERS: LAYERS, SPAN: SPAN, STATES: STATES, PLAIN: PLAIN, STATE_TONE: STATE_TONE, VIEWS: VIEWS, KEYS: KEYS, CSS: CSS,
    project: project, rowOf: rowOf, valueOf: valueOf, goldIn: goldIn, fill: fill, layerTitle: layerTitle, legendStops: legendStops, tableRows: tableRows, columns: columns, sortRows: sortRows, nextSort: nextSort, toCsv: toCsv,
    checkGold: checkGold, statusLine: statusLine, boards: boards, fmtPct: fmtPct, fmtQuote: fmtQuote, group: group, day: day, mix: mix
  };
  return api;
});
