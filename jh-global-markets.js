/* jh-global-markets.js - the Global Markets desk (global-markets.html).   jh-reskin-skip
 *
 * Draws what justhodl-global-markets publishes and computes nothing of its own beyond sorting, colouring and one check:
 *   data/global-markets-desk.json     one row per country: its stock market in dollars and in its own currency, its state,
 *                                     its currency, 10-year yield, sovereign CDS, SovCISS / CISS, who led it, what was behind it
 *   data/global-markets/<ISO3>.json   the country's own document: daily series, every company of its basket, sectors,
 *                                     dated releases, headlines (read when a country is opened)
 *   /assets/cds-world.json            country outlines (Natural Earth 110m, already projected), keyed by ISO3
 * jh-reskin-skip: on this page a colour is a measurement (a market up or down, a spread wide or tight). The site's
 * build recolours every other file; the data colours live here so they stay what they mean.
 * Every list is whole, sorts both ways on every column and saves as a file.
 * Khalid 2026-11-28: "track different global stock market performances and their bonds also ... identify the catalyst
 * behind the boom or dump and the major stocks leading the boom or the bust ... a global map visual ... call it global markets".
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHGlobalMarkets = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var PALETTES = {
    rg: { name: "Red and green", neg: "#f23645", pos: "#089981", mid: "#363a45", none: "#1b1a15", up: "#2bb89f", dn: "#f7525f" },
    cb: { name: "Orange and blue", neg: "#e8623a", pos: "#3b82f6", mid: "#363a45", none: "#1b1a15", up: "#6aa8ff", dn: "#f08c5a" }
  };
  var INK = { txt: "#e8e2d4", mute: "#b5ad99", dim: "#8a836f", line: "#2B2820", sea: "#0C0B09", edge: "#0C0B09", local: "#F0B429", world: "#8a836f" };
  var WINDOWS = ["1D", "1W", "1M", "3M", "6M", "YTD", "1Y"];
  var WINDOW_NAME = { "1D": "last session", "1W": "one week", "1M": "one month", "3M": "three months", "6M": "six months", "YTD": "this year", "1Y": "one year" };
  var WHY_WINDOWS = ["1D", "1W", "1M"];
  var LAYERS = [["stocks", "Stocks"], ["bonds", "Bonds"], ["cds", "Sovereign CDS"], ["ciss", "Sovereign CISS"]];
  var SPAN = {                                              // the move at which a colour is full, by window
    stocks: { "1D": 3, "1W": 6, "1M": 12, "3M": 20, "6M": 30, "YTD": 40, "1Y": 40 },
    bonds: { "1D": 15, "1W": 30, "1M": 60, "3M": 100, "6M": 150, "YTD": 150, "1Y": 150 },
    cds: { "1D": 10, "1W": 25, "1M": 50, "3M": 100, "6M": 150, "YTD": 150, "1Y": 150 }
  };
  var STATES = ["BOOMING", "RISING", "MIXED", "FALLING", "DUMPING"];
  var PLAIN = { BOOMING: "Booming", RISING: "Rising", MIXED: "Mixed", FALLING: "Falling", DUMPING: "Dumping" };
  var STATE_TONE = { BOOMING: 1, RISING: 0.45, MIXED: 0, FALLING: -0.45, DUMPING: -1 };
  var REGION = { na: "North America", latam: "Latin America", eur: "Europe", apac: "Asia Pacific", mea: "Middle East and Africa" };
  var VIEWS = { world: ["World", [0, 0, 960, 415]], europe: ["Europe", [450, 27, 144, 110]], asia: ["Asia Pacific", [616, 74, 300, 215]], americas: ["Americas", [133, 54, 282, 361]],
                mea: ["Middle East and Africa", [427, 119, 219, 235]] };
  var DOTS = { HKG: [114.17, 22.32], SGP: [103.82, 1.35], BHR: [50.56, 26.07], MLT: [14.4, 35.9], MUS: [57.55, -20.3] };   // markets the outlines are too coarse to draw
  var RATING = ["AAA", "AA+", "AA", "AA-", "A+", "A", "A-", "BBB+", "BBB", "BBB-", "BB+", "BB", "BB-", "B+", "B", "B-", "CCC+", "CCC", "CCC-", "CC", "C", "SD", "D", "NR"];
  var KEYS = { desk: "data/global-markets-desk.json", country: "data/global-markets/", world: "assets/cds-world.json" };
  var STORE = "jh.global-markets.v1";

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function clamp(v, lo, hi) { return Math.max(lo, Math.min(hi, v)); }
  function sign(v, d) { return (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(d); }
  function fmtPct(v, d) { return isNum(v) ? sign(v, d == null ? 1 : d) + "%" : "–"; }
  function fmtBp(v) { return isNum(v) ? sign(v, Math.abs(v) < 10 ? 1 : 0) + " bp" : "–"; }
  function fmtNum(v, d) { return isNum(v) ? v.toFixed(d == null ? 2 : d) : "–"; }
  function group(v) { return String(Math.round(v)).replace(/\B(?=(\d{3})+(?!\d))/g, ","); }
  /* The spread to the Bund is worked out here from the two 10-year yields the document holds. The sovereign table's field
     of that name is not that spread (Germany's own reads 19 bp), so a figure a document carries under that name is not shown. */
  function bundSpread(c, de) {
    var a = c && c.bond, b = de && de.bond;
    if (!a || !b || !isNum(a.y10) || !isNum(b.y10) || c.iso3 === "DEU") return null;
    return Math.round((a.y10 - b.y10) * 1000) / 10;
  }
  function fmtSpread(v) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + group(Math.abs(v)) + " bp" : "–"; }
  function fmtUsd(v) { return !isNum(v) ? "–" : v >= 1e12 ? "$" + (v / 1e12).toFixed(2) + "tn" : v >= 1e9 ? "$" + (v / 1e9).toFixed(1) + "bn" : "$" + (v / 1e6).toFixed(0) + "m"; }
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
  function stockMoves(c, basis) {
    var s = c.stock;
    if (!s) return null;
    if (basis === "loc") return s.loc || (s.index_ccy === "USD" || c.ccy === "USD" || s.basis === "fund" ? s.usd : null);
    return s.usd || null;
  }
  function stockBasisNote(c, basis) {
    var s = c.stock;
    if (!s) return "";
    if (basis === "loc" && !s.loc && s.basis === "fund") return "in dollars (a US-listed fund; no local index held)";
    if (basis === "loc" && !s.loc) return "in dollars";
    return basis === "loc" ? "in " + (s.index_ccy || c.ccy) : "in dollars";
  }
  /* {v: the number, t: tone (-1..1 for a move, 0..1 for a level, null = nothing to show), kind, text, note} for a country under the state S */
  function valueOf(c, S) {
    var none = { v: null, t: null, kind: "none", text: "", note: "" };
    if (!c) return none;
    var w = S.win, v, m;
    if (S.layer === "stocks") {
      if (!c.stock) return none;
      if (S.smode === "state") {
        var st = c.stock.state;
        return st ? { v: STATE_TONE[st], t: STATE_TONE[st], kind: "state", text: PLAIN[st], note: c.stock.state_why || "" } : { v: null, t: null, kind: "none", text: "not rated", note: c.stock.state_why || "" };
      }
      m = stockMoves(c, S.basis);
      v = m ? m[w] : null;
      return isNum(v) ? { v: v, t: clamp(v / SPAN.stocks[w], -1, 1), kind: "div", text: fmtPct(v), note: stockBasisNote(c, S.basis) } : none;
    }
    if (S.layer === "bonds") {
      if (!c.bond) return none;
      if (S.bmode === "lvl") { v = c.bond.y10; return isNum(v) ? { v: v, t: clamp(v / 12, 0, 1), kind: "seq", text: v.toFixed(2) + "%", note: "10-year yield" } : none; }
      v = (c.bond.chg || {})[w];
      return isNum(v) ? { v: v, t: -clamp(v / SPAN.bonds[w], -1, 1), kind: "div", text: fmtBp(v), note: v < 0 ? "yield down: bonds rallied" : v > 0 ? "yield up: bonds sold" : "unchanged" } : none;
    }
    if (S.layer === "cds") {
      if (!c.cds) return none;
      if (S.cmode === "lvl") { v = c.cds.bp; return isNum(v) ? { v: v, t: clamp(Math.log(1 + v / 25) / Math.log(1 + 600 / 25), 0, 1), kind: "seq", text: group(v) + " bp", note: c.cds.src } : none; }
      v = (c.cds.chg || {})[w];
      return isNum(v) ? { v: v, t: -clamp(v / SPAN.cds[w], -1, 1), kind: "div", text: fmtBp(v), note: v > 0 ? "wider" : v < 0 ? "tighter" : "unchanged" } : none;
    }
    m = c.ciss ? (S.imode === "sys" ? c.ciss.sys : c.ciss.sov) : null;
    if (!m || !isNum(m.v)) return none;
    if (m.ended) return { v: null, t: null, kind: "ended", text: "ended " + String(m.date || "").slice(0, 7), note: "the ECB stopped this series" };
    if (S.ipct) { v = m.pctile; return isNum(v) ? { v: v, t: clamp(v / 100, 0, 1), kind: "seq", text: Math.round(v) + "th pct", note: "of its own history" } : none; }
    return { v: m.v, t: clamp(m.v / 0.4, 0, 1), kind: "seq", text: m.v.toFixed(3), note: S.imode === "sys" ? "CISS" : "SovCISS" };
  }
  function fill(val, palette) {
    var p = PALETTES[palette] || PALETTES.rg;
    if (!val || val.t == null) return p.none;
    if (val.kind === "seq") return mix(p.mid, p.neg, Math.pow(val.t, 0.75));
    return val.t >= 0 ? mix(p.mid, p.pos, Math.pow(val.t, 0.8)) : mix(p.mid, p.neg, Math.pow(-val.t, 0.8));
  }
  function layerTitle(S) {
    if (S.layer === "stocks") return S.smode === "state" ? "Stock markets: booming to dumping" : "Stock markets, " + WINDOW_NAME[S.win] + ", " + (S.basis === "loc" ? "in their own currency" : "in dollars");
    if (S.layer === "bonds") return S.bmode === "lvl" ? "10-year government yields" : "10-year yields, change over " + WINDOW_NAME[S.win] + " (basis points)";
    if (S.layer === "cds") return S.cmode === "lvl" ? "5-year sovereign CDS (basis points)" : "Sovereign CDS, change over " + WINDOW_NAME[S.win] + " (basis points)";
    return (S.imode === "sys" ? "CISS, the ECB's systemic stress index" : "SovCISS, the ECB's sovereign stress index") + (S.ipct ? ", against its own history" : "");
  }
  function legendStops(S) {
    var out = [], w = S.win, k;
    if (S.layer === "stocks" && S.smode === "state") return STATES.slice().reverse().map(function (s) { return { t: STATE_TONE[s], kind: "state", label: PLAIN[s] }; });
    if ((S.layer === "bonds" && S.bmode === "lvl")) return [0, 2, 4, 6, 9, 12].map(function (v) { return { t: v / 12, kind: "seq", label: v + (v === 12 ? "%+" : "%") }; });
    if ((S.layer === "cds" && S.cmode === "lvl")) return [10, 50, 100, 200, 400, 600].map(function (v) { return { t: clamp(Math.log(1 + v / 25) / Math.log(1 + 600 / 25), 0, 1), kind: "seq", label: v + (v === 600 ? "+" : "") }; });
    if (S.layer === "ciss") return S.ipct ? [0, 25, 50, 75, 100].map(function (v) { return { t: v / 100, kind: "seq", label: v + "th" }; }) : [0, 0.05, 0.1, 0.2, 0.4].map(function (v) { return { t: v / 0.4, kind: "seq", label: v + (v === 0.4 ? "+" : "") }; });
    var span = SPAN[S.layer][w], flip = S.layer !== "stocks", unit = S.layer === "stocks" ? "%" : " bp";
    for (k = -2; k <= 2; k++) {
      var v = span * k / 2;
      out.push({ t: (flip ? -1 : 1) * k / 2, kind: "div", label: (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v) + unit + (Math.abs(k) === 2 ? (k < 0 ? " or less" : " or more") : "") });
    }
    return out;
  }

  /* ------------------------------------------------------------------------------------------------------- the table */
  function ratingRank(r) { var i = RATING.indexOf(String(r || "").toUpperCase()); return i < 0 ? null : RATING.length - i; }
  function stateRank(c) { var s = c.stock && c.stock.state; return s ? STATE_TONE[s] : null; }
  function columns(S) {
    var cols = [{ k: "name", t: "Country", text: true, get: function (c) { return c.name; } },
                { k: "region", t: "Region", text: true, get: function (c) { return REGION[c.region] || ""; } },
                { k: "state", t: "State", get: stateRank, kind: "state" }];
    WINDOWS.forEach(function (w) { cols.push({ k: "s" + w, t: w, kind: "pct", tip: "stocks, " + WINDOW_NAME[w] + (S.basis === "loc" ? ", own currency" : ", in dollars"), get: function (c) { var m = stockMoves(c, S.basis); return m && isNum(m[w]) ? m[w] : null; } }); });
    cols.push({ k: "fx", t: "Currency " + S.win, kind: "pct", tip: "its currency against the dollar over " + WINDOW_NAME[S.win], get: function (c) { return c.fx && isNum(c.fx.chg[S.win]) ? c.fx.chg[S.win] : null; } });
    cols.push({ k: "y10", t: "10y yield", kind: "lvl2", tip: "10-year government yield, percent", get: function (c) { return c.bond && isNum(c.bond.y10) ? c.bond.y10 : null; } });
    cols.push({ k: "dy", t: "Δ yield " + S.win, kind: "bp", inv: true, tip: "change in the 10-year yield over " + WINDOW_NAME[S.win] + ", basis points", get: function (c) { return c.bond && isNum((c.bond.chg || {})[S.win]) ? c.bond.chg[S.win] : null; } });
    cols.push({ k: "cb", t: "Policy rate", kind: "lvl2", get: function (c) { return c.bond && isNum(c.bond.cb_rate) ? c.bond.cb_rate : null; } });
    cols.push({ k: "rating", t: "Rating", kind: "rating", get: function (c) { return c.bond ? ratingRank(c.bond.rating) : null; } });
    cols.push({ k: "cds", t: "CDS", kind: "lvl0", tip: "5-year sovereign CDS, basis points", get: function (c) { return c.cds && isNum(c.cds.bp) ? c.cds.bp : null; } });
    cols.push({ k: "dcds", t: "Δ CDS " + S.win, kind: "bp", inv: true, get: function (c) { return c.cds && isNum((c.cds.chg || {})[S.win]) ? c.cds.chg[S.win] : null; } });
    cols.push({ k: "sov", t: "SovCISS", kind: "lvl3", get: function (c) { var m = c.ciss && c.ciss.sov; return m && !m.ended && isNum(m.v) ? m.v : null; } });
    cols.push({ k: "sys", t: "CISS", kind: "lvl3", get: function (c) { var m = c.ciss && c.ciss.sys; return m && isNum(m.v) ? m.v : null; } });
    cols.push({ k: "lead", t: "Behind the " + S.why + " move", text: true, get: function (c) { var y = c.why && c.why[S.why]; return y ? (y.quiet ? "hardly moved" : y.lead ? leadName(y.lead) : "no single cause") : ""; } });
    return cols;
  }
  function leadName(k) { return { policy: "central bank", world: "the world's move", currency: "its currency", companies: "a few companies", sector: "one sector", rates: "its bonds", credit: "its sovereign credit", data: "economic releases", headlines: "headlines" }[k] || k; }
  /* rows in the order asked for; a row with nothing in the column goes last whichever way the column runs */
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
      return cols.map(function (c) { var v = c.get(r); return q(c.kind === "state" ? (r.stock && r.stock.state) || "" : c.kind === "rating" ? (r.bond && r.bond.rating) || "" : v); }).join(",");
    })).join("\n");
  }
  /* the page's own check of the engine: an index in dollars = the index in its own currency carried by the currency */
  function checkDollars(doc) {
    var n = 0, ok = 0, worst = 0, who = null;
    (doc.countries || []).forEach(function (c) {
      var s = c.stock;
      if (!s || s.basis !== "index" || !s.loc || !c.fx) return;
      ["1W", "1M", "3M", "1Y"].forEach(function (w) {
        if (!isNum(s.loc[w]) || !isNum(c.fx.chg[w]) || !isNum(s.usd[w])) return;
        var want = ((1 + s.loc[w] / 100) * (1 + c.fx.chg[w] / 100) - 1) * 100, gap = Math.abs(want - s.usd[w]);
        n++; if (gap <= 0.6) ok++;
        if (gap > worst) { worst = gap; who = c.name + " " + w; }
      });
    });
    return { n: n, ok: ok, worst: worst, who: who };
  }
  function statusLine(doc) {
    var c = doc.coverage || {}, a = doc.as_of || {};
    var ended = (doc.countries || []).filter(function (x) { return x.ciss && x.ciss.sov && x.ciss.sov.ended; }).length;
    return "<b>Closes to " + day(a.stocks) + ".</b> " + c.with_stocks + " stock markets (" + c.by_index + " by their own index, " + c.by_fund + " by a US-listed fund, " + c.by_companies +
      " by their listed companies) · " + c.with_bond + " bond markets · " + c.with_cds + " sovereign CDS · " + (c.with_sovciss - ended) + " SovCISS" + (ended ? " (" + ended + " more ended)" : "") + " and " + c.with_ciss + " CISS readings. " +
      "<span class='gm-dim'>Companies as filed " + day(a.companies) + "; sovereign figures " + day(a.sovereign) + ".</span>";
  }

  /* ------------------------------------------------------------------------------------------------------------ mount */
  function mount(win, opt) {
    opt = opt || {};
    var doc0 = win.document, host = doc0.getElementById(opt.host || "gm-host");
    if (!host) return null;
    var q = function (sel) { return host.querySelector(sel); };
    var saved = {};
    try { saved = JSON.parse(win.localStorage.getItem(STORE) || "{}") || {}; } catch (e) { saved = {}; }
    var params = new win.URLSearchParams(win.location.search || "");
    var S = {
      layer: pick(params.get("layer"), LAYERS.map(function (l) { return l[0]; }), saved.layer || "stocks"), win: pick(params.get("w"), WINDOWS, saved.win || "1W"),
      basis: saved.basis === "loc" ? "loc" : "usd", smode: saved.smode === "state" ? "state" : "move", bmode: saved.bmode === "lvl" ? "lvl" : "chg", cmode: saved.cmode === "chg" ? "chg" : "lvl",
      imode: saved.imode === "sys" ? "sys" : "sov", ipct: !!saved.ipct, palette: saved.palette === "cb" ? "cb" : "rg", view: pick(saved.view, Object.keys(VIEWS), "world"),
      why: pick(saved.why, WHY_WINDOWS, "1W"), sort: { key: "s1W", dir: "desc" }, find: "", region: "", onlyStocks: false, sel: params.get("c") || null, range: 365, all: false, csort: { key: "w", dir: "desc" }
    };
    var doc = null, world = null, by = {}, countryDocs = {};
    function pick(v, list, d) { return list.indexOf(v) >= 0 ? v : d; }
    function save() { try { win.localStorage.setItem(STORE, JSON.stringify({ layer: S.layer, win: S.win, basis: S.basis, smode: S.smode, bmode: S.bmode, cmode: S.cmode, imode: S.imode, ipct: S.ipct, palette: S.palette, view: S.view, why: S.why })); } catch (e) {} }
    function getJson(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function colour(v, inv) { var p = PALETTES[S.palette]; return !isNum(v) || v === 0 ? "" : ((v > 0) !== !!inv ? p.up : p.dn); }
    function num(v, kind, inv) {
      if (!isNum(v)) return "<span class='gm-dim'>–</span>";
      if (kind === "pct") return "<span style='color:" + colour(v) + "'>" + fmtPct(v) + "</span>";
      if (kind === "bp") return "<span style='color:" + colour(v, inv) + "'>" + fmtBp(v) + "</span>";
      return kind === "lvl0" ? group(v) : kind === "lvl3" ? v.toFixed(3) : v.toFixed(2);
    }
    function badge(c) {
      var st = c.stock && c.stock.state;
      if (!c.stock) return "<span class='gm-dim'>no stock market held</span>";
      return st ? "<span class='gm-badge' style='background:" + fill({ t: STATE_TONE[st], kind: "state" }, S.palette) + "'>" + PLAIN[st] + "</span>" : "<span class='gm-badge gm-badge-none' title='" + esc(c.stock.state_why || "") + "'>not rated</span>";
    }

    /* ---- the bar above the map */
    function seg(name, items, cur, attr) {
      return "<div class='gm-seg' role='group' aria-label='" + esc(name) + "'>" + items.map(function (it) {
        return "<button type='button' data-" + attr + "='" + it[0] + "' class='" + (String(cur) === String(it[0]) ? "on" : "") + "'" + (it[2] ? " title='" + esc(it[2]) + "'" : "") + ">" + esc(it[1]) + "</button>";
      }).join("") + "</div>";
    }
    function bar() {
      var h = "<div class='gm-row'><span class='gm-lbl'>Show</span>" + seg("Layer", LAYERS, S.layer, "layer") + "</div>";
      var needsWin = (S.layer === "stocks" && S.smode === "move") || (S.layer === "bonds" && S.bmode === "chg") || (S.layer === "cds" && S.cmode === "chg");
      h += "<div class='gm-row'>";
      if (S.layer === "stocks") h += "<span class='gm-lbl'>Colour by</span>" + seg("Colour", [["move", "The move"], ["state", "Boom to dump"]], S.smode, "smode") + "<span class='gm-lbl'>Measured</span>" + seg("Basis", [["usd", "In dollars"], ["loc", "Own currency"]], S.basis, "basis");
      if (S.layer === "bonds") h += "<span class='gm-lbl'>Colour by</span>" + seg("Bonds", [["chg", "Change in yield"], ["lvl", "Yield level"]], S.bmode, "bmode");
      if (S.layer === "cds") h += "<span class='gm-lbl'>Colour by</span>" + seg("CDS", [["lvl", "Spread level"], ["chg", "Change"]], S.cmode, "cmode");
      if (S.layer === "ciss") h += "<span class='gm-lbl'>Index</span>" + seg("CISS", [["sov", "SovCISS", "sovereign stress, eleven euro-area governments"], ["sys", "CISS", "systemic stress: euro members, United States, United Kingdom, China"]], S.imode, "imode") +
        "<span class='gm-lbl'>Read as</span>" + seg("Reading", [["0", "Level"], ["1", "Against its own history"]], S.ipct ? 1 : 0, "ipct");
      if (needsWin) h += "<span class='gm-lbl'>Over</span>" + seg("Window", WINDOWS.map(function (w) { return [w, w, WINDOW_NAME[w]]; }), S.win, "win");
      h += "</div><div class='gm-row'><span class='gm-lbl'>Look at</span>" + seg("View", Object.keys(VIEWS).map(function (k) { return [k, VIEWS[k][0]]; }), S.view, "view") +
        "<span class='gm-lbl'>Colours</span>" + seg("Colours", [["rg", "Red / green"], ["cb", "Orange / blue", "for red-green colour blindness"]], S.palette, "pal") + "</div>";
      q("#gm-bar").innerHTML = h;
    }

    /* ---- the map */
    function drawMap() {
      var mapEl = q("#gm-map");
      if (!world || !world.paths) { mapEl.innerHTML = "<div class='gm-dim'>The map's outlines could not be read; every figure is in the table below.</div>"; return; }
      var vb = VIEWS[S.view][1], k = 960 / vb[2], h = "", labels = [], iso, c, val, n = 0, off = [];
      h += "<svg viewBox='" + vb.join(" ") + "' role='img' aria-label='" + esc(layerTitle(S)) + "' preserveAspectRatio='xMidYMid meet'><rect x='0' y='0' width='960' height='415' fill='" + INK.sea + "'/>";
      for (iso in world.paths) {
        c = by[iso];
        val = valueOf(c, S);
        if (val.t != null) n++;
        h += "<path d='" + world.paths[iso] + "' data-iso='" + iso + "' class='gm-land" + (c ? " has" : "") + (S.sel === iso ? " sel" : "") + "' fill='" + (val.kind === "ended" ? "url(#gm-hatch)" : fill(val, S.palette)) +
          "' stroke='" + INK.edge + "' stroke-width='" + (0.5 / k).toFixed(3) + "'/>";
        if (c && val.text && world.centroids && world.centroids[iso]) labels.push({ x: world.centroids[iso][0], y: world.centroids[iso][1], text: val.text, iso: iso, w: Math.abs(val.t == null ? 0 : val.t) });
      }
      (doc.countries || []).forEach(function (c2) {
        if (world.paths[c2.iso3]) return;
        var val2 = valueOf(c2, S), at = DOTS[c2.iso3];
        if (!at) { if (val2.t != null || val2.text) off.push(c2); return; }
        if (val2.t == null && val2.kind !== "ended" && S.sel !== c2.iso3) return;      // a market too small to outline is drawn only where the layer holds something for it
        var p = project(at[0], at[1]);
        if (val2.t != null) n++;
        h += "<circle cx='" + p[0].toFixed(1) + "' cy='" + p[1].toFixed(1) + "' r='" + (4.2 / Math.sqrt(k)).toFixed(2) + "' data-iso='" + c2.iso3 + "' class='gm-land has" + (S.sel === c2.iso3 ? " sel" : "") + "' fill='" + fill(val2, S.palette) +
          "' stroke='" + INK.txt + "' stroke-width='" + (0.8 / k).toFixed(3) + "'/>";
        if (val2.text) labels.push({ x: p[0], y: p[1] - 6 / Math.sqrt(k), text: val2.text, iso: c2.iso3, w: Math.abs(val2.t == null ? 0 : val2.t) });
      });
      h += "<defs><pattern id='gm-hatch' width='3' height='3' patternUnits='userSpaceOnUse' patternTransform='rotate(45)'><rect width='3' height='3' fill='" + PALETTES[S.palette].none + "'/><line x1='0' y1='0' x2='0' y2='3' stroke='" + INK.dim + "' stroke-width='0.8'/></pattern></defs>";
      var fs = 9.5 / k, placed = [];
      labels.sort(function (a, b) { return b.w - a.w; }).forEach(function (L) {            // the largest moves are labelled first; a label that would sit on another is left to the pointer
        if (L.x < vb[0] || L.x > vb[0] + vb[2] || L.y < vb[1] || L.y > vb[1] + vb[3]) return;
        var w = L.text.length * fs * 0.56, box = [L.x - w / 2, L.y - fs * 0.6, L.x + w / 2, L.y + fs * 0.6], i;
        for (i = 0; i < placed.length; i++) if (box[0] < placed[i][2] && box[2] > placed[i][0] && box[1] < placed[i][3] && box[3] > placed[i][1]) return;
        placed.push(box);
        h += "<text x='" + L.x.toFixed(1) + "' y='" + (L.y + fs * 0.35).toFixed(1) + "' font-size='" + fs.toFixed(2) + "' text-anchor='middle' class='gm-map-lbl' data-iso='" + L.iso + "'>" + esc(L.text) + "</text>";
      });
      h += "</svg>";
      mapEl.innerHTML = h;
      q("#gm-map-title").innerHTML = "<b>" + esc(layerTitle(S)) + "</b><span class='gm-dim'> · " + n + " countries coloured · click a country for its sheet</span>";
      q("#gm-legend").innerHTML = legendStops(S).map(function (st) { return "<span><i style='background:" + fill(st, S.palette) + "'></i>" + esc(st.label) + "</span>"; }).join("") +
        "<span><i style='background:" + PALETTES[S.palette].none + "'></i>nothing held</span>" + (S.layer === "ciss" && S.imode === "sov" ? "<span><i class='gm-hatch-key'></i>series ended at the ECB</span>" : "");
      q("#gm-off").innerHTML = off.length ? "<span class='gm-dim'>Too small to draw:</span> " + off.map(function (c3) { return "<button type='button' class='gm-chip' data-iso='" + c3.iso3 + "'><i style='background:" + fill(valueOf(c3, S), S.palette) + "'></i>" + esc(c3.name) + " " + esc(valueOf(c3, S).text) + "</button>"; }).join("") : "";
      var note = "";
      if (S.layer === "ciss" && S.imode === "sov") note = "The ECB publishes a daily SovCISS for eleven euro-area governments only. Six more (Czechia, Denmark, Hungary, Poland, Sweden, United Kingdom) ended in April 2025 and are hatched. For the United States, the United Kingdom and China see CISS.";
      if (S.layer === "cds" && S.cmode === "chg") note = "A change is given where a spread is kept day by day (the reported quote) or where the CDS desk measured one from trade prints; a wider spread is drawn in the colour of a falling market.";
      if (S.layer === "bonds" && S.bmode === "chg") note = "A falling yield is a bond rally and is drawn in the colour of a rising market; a rising yield is a sell-off.";
      if (S.layer === "stocks" && S.basis === "loc" && S.smode === "move") note = "Countries priced by a US-listed fund have no local index in the warehouse; they are shown in dollars.";
      q("#gm-map-note").textContent = note;
    }
    function tipHtml(c) {
      if (!c) return "";
      var v = valueOf(c, S), s = c.stock, h = "<b>" + esc(c.name) + "</b>";
      h += "<div class='gm-tip-main'>" + (v.text ? esc(v.text) + " <span>" + esc(v.note || "") + "</span>" : "<span>nothing held for this layer</span>") + "</div>";
      if (s) h += "<div>Stocks " + esc(s.state ? PLAIN[s.state] : "not rated") + " · 1W " + fmtPct((s.usd || {})["1W"]) + " · 1M " + fmtPct((s.usd || {})["1M"]) + " · YTD " + fmtPct((s.usd || {}).YTD) + " <span>in dollars</span></div>";
      if (c.bond && isNum(c.bond.y10)) h += "<div>10-year " + c.bond.y10.toFixed(2) + "% · 1W " + fmtBp((c.bond.chg || {})["1W"]) + (c.bond.rating ? " · " + esc(c.bond.rating) : "") + "</div>";
      if (c.cds) h += "<div>CDS " + group(c.cds.bp) + " bp · 1M " + fmtBp((c.cds.chg || {})["1M"]) + "</div>";
      if (c.ciss && c.ciss.sov && !c.ciss.sov.ended) h += "<div>SovCISS " + c.ciss.sov.v.toFixed(3) + "</div>";
      else if (c.ciss && c.ciss.sys) h += "<div>CISS " + c.ciss.sys.v.toFixed(3) + "</div>";
      var y = c.why && c.why[S.why];
      if (y) h += "<div class='gm-tip-why'>" + esc(S.why) + ": " + esc(y.first) + "</div>";
      return h;
    }

    /* ---- tiles, boards, regions */
    function glance() {
      var rows = (doc.countries || []).filter(function (c) { return c.stock && isNum((stockMoves(c, S.basis) || {})[S.win]); });
      var sorted = rows.slice().sort(function (a, b) { return stockMoves(b, S.basis)[S.win] - stockMoves(a, S.basis)[S.win]; });
      var w = doc.world, h = "";
      var names = function (list, n) { return list.slice(0, n).map(function (c) { return "<button type='button' class='gm-link' data-iso='" + c.iso3 + "'>" + esc(c.name) + "</button> " + num(stockMoves(c, S.basis)[S.win], "pct"); }).join("<br>"); };
      if (w) h += "<div class='gm-tile'><div class='gm-tl'>The world</div><div class='gm-tv'>" + num(w.usd[S.win], "pct") + "</div><div class='gm-ts'>" + esc(w.sym) + ", " + WINDOW_NAME[S.win] + " · 1M " + fmtPct(w.usd["1M"]) + " · YTD " + fmtPct(w.usd.YTD) + "<br>" + (w.state ? PLAIN[w.state] : "not rated") + "</div></div>";
      h += "<div class='gm-tile'><div class='gm-tl'>Booming</div><div class='gm-tv'>" + doc.lists.booming.length + "</div><div class='gm-ts'>" + (doc.lists.booming.map(function (i) { return "<button type='button' class='gm-link' data-iso='" + i + "'>" + esc(by[i].name) + "</button>"; }).join(", ") || "none today") + "</div></div>";
      h += "<div class='gm-tile'><div class='gm-tl'>Dumping</div><div class='gm-tv'>" + doc.lists.dumping.length + "</div><div class='gm-ts'>of " + doc.coverage.with_stocks + " stock markets · <a href='#gm-board'>see why</a></div></div>";
      h += "<div class='gm-tile'><div class='gm-tl'>Best, " + esc(S.win) + "</div><div class='gm-ts gm-list'>" + names(sorted, 4) + "</div></div>";
      h += "<div class='gm-tile'><div class='gm-tl'>Worst, " + esc(S.win) + "</div><div class='gm-ts gm-list'>" + names(sorted.slice().reverse(), 4) + "</div></div>";
      var bonds = (doc.countries || []).filter(function (c) { return c.bond && isNum((c.bond.chg || {})["1W"]); }).sort(function (a, b) { return b.bond.chg["1W"] - a.bond.chg["1W"]; });
      if (bonds.length) h += "<div class='gm-tile'><div class='gm-tl'>Bonds, one week</div><div class='gm-ts gm-list'>sold: " + bonds.slice(0, 2).map(function (c) { return "<button type='button' class='gm-link' data-iso='" + c.iso3 + "'>" + esc(c.name) + "</button> " + num(c.bond.chg["1W"], "bp", true); }).join(", ") +
        "<br>bought: " + bonds.slice(-2).reverse().map(function (c) { return "<button type='button' class='gm-link' data-iso='" + c.iso3 + "'>" + esc(c.name) + "</button> " + num(c.bond.chg["1W"], "bp", true); }).join(", ") + "</div></div>";
      var cds = (doc.countries || []).filter(function (c) { return c.cds && isNum((c.cds.chg || {})["1M"]); }).sort(function (a, b) { return b.cds.chg["1M"] - a.cds.chg["1M"]; });
      if (cds.length) h += "<div class='gm-tile'><div class='gm-tl'>Sovereign CDS, one month</div><div class='gm-ts gm-list'>wider: " + cds.slice(0, 2).map(function (c) { return "<button type='button' class='gm-link' data-iso='" + c.iso3 + "'>" + esc(c.name) + "</button> " + num(c.cds.chg["1M"], "bp", true); }).join(", ") +
        "<br>tighter: " + cds.slice(-2).reverse().map(function (c) { return "<button type='button' class='gm-link' data-iso='" + c.iso3 + "'>" + esc(c.name) + "</button> " + num(c.cds.chg["1M"], "bp", true); }).join(", ") + "</div></div>";
      var sov = (doc.countries || []).filter(function (c) { return c.ciss && c.ciss.sov && !c.ciss.sov.ended; }).sort(function (a, b) { return b.ciss.sov.v - a.ciss.sov.v; });
      if (sov.length) h += "<div class='gm-tile'><div class='gm-tl'>Highest SovCISS</div><div class='gm-ts gm-list'>" + sov.slice(0, 3).map(function (c) { return "<button type='button' class='gm-link' data-iso='" + c.iso3 + "'>" + esc(c.name) + "</button> " + c.ciss.sov.v.toFixed(3); }).join("<br>") + "</div></div>";
      q("#gm-glance").innerHTML = h;
    }
    function leadChips(c, w, side, n) {
      var L = c.leaders && c.leaders.lead && c.leaders.lead[w];
      return L && L[side] && L[side].length ? L[side].slice(0, n).map(function (x) { return esc(x.n) + " " + num(x.r, "pct"); }).join(" · ") : "";
    }
    function board() {
      var card = function (c, up) {
        var s = c.stock, y = c.why && (c.why["1M"] || c.why["1W"]), L = leadChips(c, c.leaders && c.leaders.lead["1M"] ? "1M" : "1W", up ? "up" : "down", 3);
        return "<button type='button' class='gm-card' data-iso='" + c.iso3 + "'><div class='gm-card-h'><b>" + esc(c.name) + "</b>" + badge(c) + "</div><div class='gm-card-n'>1M " + num(s.usd["1M"], "pct") + " · 3M " + num(s.usd["3M"], "pct") +
          " · YTD " + num(s.usd.YTD, "pct") + (isNum(s.under_high) ? " · " + s.under_high.toFixed(0) + "% under its high" : "") + "</div>" + (y ? "<div class='gm-card-w'>" + esc(y.first) + "</div>" : "") +
          (L ? "<div class='gm-card-l'>" + (up ? "Led by " : "Dragged by ") + L + "</div>" : "") + "</button>";
      };
      var list = function (ids, up) { return ids.map(function (i) { return by[i]; }).sort(function (a, b) { return (up ? -1 : 1) * ((a.stock.usd["1M"] || 0) - (b.stock.usd["1M"] || 0)); }).map(function (c) { return card(c, up); }).join(""); };
      var t = doc.lists;
      var today = function (ids, word) { return ids.length ? "<span class='gm-dim'>" + word + " in the last session:</span> " + ids.map(function (i) { return "<button type='button' class='gm-link' data-iso='" + i + "'>" + esc(by[i].name) + "</button> " + num(by[i].stock.usd["1D"], "pct"); }).join(", ") : ""; };
      q("#gm-board-body").innerHTML = "<div class='gm-today'>" + [today(t.jumped, "Jumped"), today(t.dumped, "Dumped")].filter(Boolean).join(" &nbsp; ") + "</div>" +
        "<div class='gm-cols'><div><h3>Booming <span class='gm-dim'>" + t.booming.length + "</span></h3>" + (list(t.booming, true) || "<div class='gm-dim'>No market meets every condition of a boom today.</div>") +
        "</div><div><h3>Dumping <span class='gm-dim'>" + t.dumping.length + "</span></h3>" + (list(t.dumping, false) || "<div class='gm-dim'>No market meets every condition of a dump today.</div>") + "</div></div>" +
        "<p class='gm-fine'>" + esc(doc.rules.state) + " The line under each market is what the data held says was behind its month; things that moved together are not proof of a cause.</p>";
    }
    function regions() {
      var h = "<table class='gm-t'><thead><tr><th class='l'>Region</th><th>Markets</th>" + WINDOWS.map(function (w) { return "<th>" + w + "</th>"; }).join("") + "<th>Booming</th><th>Dumping</th></tr></thead><tbody>";
      (doc.regions || []).forEach(function (r) { h += "<tr><td class='l'>" + esc(r.name) + "</td><td>" + r.n + "</td>" + WINDOWS.map(function (w) { return "<td>" + num(r.avg[w], "pct") + "</td>"; }).join("") + "<td>" + r.booming.length + "</td><td>" + r.dumping.length + "</td></tr>"; });
      (doc.benchmarks || []).forEach(function (b, i) { h += "<tr" + (i === 0 ? " class='gm-sep'" : "") + "><td class='l'>" + esc(b.name) + " <span class='gm-dim'>" + esc(b.sym) + "</span></td><td class='gm-dim'>fund</td>" + WINDOWS.map(function (w) { return "<td>" + num(b.usd[w], "pct") + "</td>"; }).join("") + "<td colspan='2' class='gm-dim'>" + (b.state ? PLAIN[b.state] : "not rated") + "</td></tr>"; });
      q("#gm-regions-body").innerHTML = h + "</tbody></table><p class='gm-fine'>A region's figure is the plain average of its markets, in dollars. The funds under the line are US-listed funds that follow each area.</p>";
    }

    /* ---- the table of every country */
    function table() {
      var cols = columns(S), col = cols.filter(function (c) { return c.k === S.sort.key; })[0] || cols[3];
      var rows = (doc.countries || []).filter(function (c) {
        return (!S.region || c.region === S.region) && (!S.onlyStocks || c.stock) && (!S.find || (c.name + " " + c.iso3 + " " + (c.iso2 || "")).toLowerCase().indexOf(S.find) >= 0);
      });
      rows = sortRows(rows, col, S.sort.dir);
      var h = "<table class='gm-t gm-big'><thead><tr>" + cols.map(function (c) {
        return "<th class='" + (c.text ? "l " : "") + (c.k === S.sort.key ? "on" : "") + "' data-sort='" + c.k + "'" + (c.text ? " data-text='1'" : "") + (c.tip ? " title='" + esc(c.tip) + "'" : "") + ">" + esc(c.t) + (c.k === S.sort.key ? (S.sort.dir === "desc" ? " ▾" : " ▴") : "") + "</th>";
      }).join("") + "</tr></thead><tbody>";
      rows.forEach(function (c) {
        h += "<tr data-iso='" + c.iso3 + "' class='" + (S.sel === c.iso3 ? "sel" : "") + "'>" + cols.map(function (k) {
          var v = k.get(c);
          if (k.k === "name") return "<td class='l'><button type='button' class='gm-link' data-iso='" + c.iso3 + "'>" + esc(c.name) + "</button>" + (c.sovereign_only ? " <span class='gm-dim' title='no stock market held for it'>sovereign only</span>" : "") + "</td>";
          if (k.kind === "state") return "<td>" + badge(c) + "</td>";
          if (k.kind === "rating") return "<td>" + esc((c.bond && c.bond.rating) || "–") + "</td>";
          if (k.text) return "<td class='l gm-dim'>" + esc(v || "") + "</td>";
          return "<td>" + num(v, k.kind, k.inv) + "</td>";
        }).join("") + "</tr>";
      });
      q("#gm-table-body").innerHTML = h + "</tbody></table>";
      q("#gm-count").textContent = rows.length + " of " + (doc.countries || []).length + " countries";
    }
    function tableBar() {
      q("#gm-tools").innerHTML = "<input type='search' id='gm-find' placeholder='Find a country' value='" + esc(S.find) + "' aria-label='Find a country'>" +
        seg("Region", [["", "All regions"]].concat(Object.keys(REGION).map(function (k) { return [k, REGION[k]]; })), S.region, "region") +
        seg("Rows", [["0", "Every country"], ["1", "With a stock market"]], S.onlyStocks ? 1 : 0, "only") + seg("Behind the move", WHY_WINDOWS.map(function (w) { return [w, "Why " + w]; }), S.why, "why") +
        "<button type='button' class='gm-btn' id='gm-csv'>Save as a file</button><span class='gm-dim' id='gm-count'></span>";
    }

    /* a table wider than a phone scrolls inside its own box; the page never scrolls sideways */
    function wrapTables(h) { return h.replace(/<table class='gm-t/g, "<div class='gm-x'><table class='gm-t").replace(/<\/table>/g, "</table></div>"); }

    /* ---- one country's sheet */
    function lineChart(lines, o) {
      var W = o.w || 760, H = o.h || 220, L = 46, R = 10, T = 10, B = 22, xs = [], lo = Infinity, hi = -Infinity, i, j;
      lines.forEach(function (ln) { ln.d.forEach(function (d, k) { if (isNum(ln.v[k])) { xs.push(d); lo = Math.min(lo, ln.v[k]); hi = Math.max(hi, ln.v[k]); } }); });
      if (!xs.length) return "<div class='gm-dim'>No history is held.</div>";
      xs = xs.sort().filter(function (d, k, a) { return !k || d !== a[k - 1]; });
      if (o.zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
      var pad = (hi - lo) * 0.06 || Math.abs(hi) * 0.05 || 1;
      lo -= pad; hi += pad;
      var t0 = Date.parse(xs[0]), t1 = Date.parse(xs[xs.length - 1]), X = function (d) { return L + (W - L - R) * (t1 === t0 ? 0.5 : (Date.parse(d) - t0) / (t1 - t0)); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
      var h = "<svg viewBox='0 0 " + W + " " + H + "' class='gm-chart' data-chart='1'>";
      for (i = 0; i <= 4; i++) { var gv = lo + (hi - lo) * i / 4; h += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='" + INK.line + "' stroke-width='1'/><text x='" + (L - 6) + "' y='" + (Y(gv) + 3.5).toFixed(1) + "' text-anchor='end' class='gm-ax'>" + esc(o.fmt(gv)) + "</text>"; }
      [0, 0.5, 1].forEach(function (f) { var d = xs[Math.round((xs.length - 1) * f)]; h += "<text x='" + X(d).toFixed(1) + "' y='" + (H - 6) + "' text-anchor='" + (f === 0 ? "start" : f === 1 ? "end" : "middle") + "' class='gm-ax'>" + esc(day(d)) + "</text>"; });
      lines.forEach(function (ln) {
        var p = "", pen = false;
        for (j = 0; j < ln.d.length; j++) { if (!isNum(ln.v[j])) { pen = false; continue; } p += (pen ? "L" : "M") + X(ln.d[j]).toFixed(1) + "," + Y(ln.v[j]).toFixed(1); pen = true; }
        h += "<path d='" + p + "' fill='none' stroke='" + ln.color + "' stroke-width='2'" + (ln.dash ? " stroke-dasharray='5 4'" : "") + " stroke-linejoin='round'/>";
      });
      h += "<line class='gm-cross' x1='0' x2='0' y1='" + T + "' y2='" + (H - B) + "' stroke='" + INK.dim + "' stroke-width='1' visibility='hidden'/><rect class='gm-hit' x='" + L + "' y='" + T + "' width='" + (W - L - R) + "' height='" + (H - T - B) + "' fill='transparent'/></svg>";
      return "<div class='gm-chartbox' data-lines='" + esc(JSON.stringify(lines.map(function (ln) { return { n: ln.name, c: ln.color, d: ln.d, v: ln.v, rb: ln.rb }; }))) + "' data-x0='" + t0 + "' data-x1='" + t1 + "' data-l='" + L + "' data-r='" + R + "' data-w='" + W + "' data-unit='" + esc(o.unit || "") + "'>" + h +
        "<div class='gm-read'>" + lines.map(function (ln) { return "<span><i style='background:" + ln.color + "'></i>" + esc(ln.name) + "</span>"; }).join("") + "<em></em></div></div>";
    }
    function since(d, v, days) {
      if (!d || !d.length) return { d: [], v: [] };
      var floor = new Date(Date.parse(d[d.length - 1]) - days * 864e5).toISOString().slice(0, 10), i = 0;
      while (i < d.length && d[i] < floor) i++;
      return { d: d.slice(i), v: v.slice(i) };
    }
    function rebased(d, v) { var b = null, i; for (i = 0; i < v.length; i++) if (isNum(v[i])) { b = v[i]; break; } return { d: d, v: v.map(function (x) { return isNum(x) && b ? (x / b - 1) * 100 : null; }) }; }
    function sheet() {
      var el = q("#gm-sheet");
      if (!S.sel || !by[S.sel]) { el.innerHTML = "<div class='gm-dim gm-empty'>Click a country on the map, on a card or in the table to open its sheet: its stock market, its bonds and sovereign credit, the companies leading it and what was behind its move.</div>"; return; }
      var c = by[S.sel], s = c.stock, cd = countryDocs[c.iso3], h = "";
      h += "<div class='gm-sh-h'><h3>" + esc(c.name) + "</h3>" + (s ? badge(c) : "") + "<span class='gm-dim'>" + esc([REGION[c.region], c.tier === "DM" ? "developed" : c.tier === "EM" ? "emerging" : c.tier === "FM" ? "frontier" : ""].filter(Boolean).join(" · ")) + "</span>" +
        "<button type='button' class='gm-btn' data-close='1'>Close</button></div>";
      if (s) {
        h += "<p class='gm-basis'>" + (s.basis === "index" ? "Priced by its own index, the <b>" + esc(s.name) + "</b> (" + esc(s.sym) + ")" + (s.index_ccy !== "USD" ? ", turned into dollars with its currency day by day" : ", which is quoted in dollars") :
          s.basis === "fund" ? "No national index is held for it in the warehouse: priced by <b>" + esc(s.sym) + "</b>, the US-listed fund that follows it, in dollars" : "Neither an index nor a fund is held for it: priced by <b>" + esc(s.name) + "</b>") +
          ". Last close " + day(s.date) + "." + (s.state_why ? " <span class='gm-dim'>" + esc(s.state ? PLAIN[s.state] + ": " : "") + esc(s.state_why) + ".</span>" : "") + "</p>";
        h += "<table class='gm-t gm-win'><thead><tr><th class='l'></th>" + WINDOWS.map(function (w) { return "<th>" + w + "</th>"; }).join("") + "</tr></thead><tbody><tr><td class='l'>Stocks, in dollars</td>" + WINDOWS.map(function (w) { return "<td>" + num((s.usd || {})[w], "pct") + "</td>"; }).join("") + "</tr>";
        if (s.loc) h += "<tr><td class='l'>Stocks, in " + esc(s.index_ccy || c.ccy) + "</td>" + WINDOWS.map(function (w) { return "<td>" + num(s.loc[w], "pct") + "</td>"; }).join("") + "</tr>";
        if (c.fx) h += "<tr><td class='l'>" + esc(c.ccy) + " against the dollar</td>" + WINDOWS.map(function (w) { return "<td>" + num(c.fx.chg[w], "pct") + "</td>"; }).join("") + "</tr>";
        if (s.fund) h += "<tr><td class='l'>Its US-listed fund, " + esc(s.fund.sym) + "</td>" + WINDOWS.map(function (w) { return "<td>" + num(s.fund.usd[w], "pct") + "</td>"; }).join("") + "</tr>";
        if (c.bond && c.bond.chg && Object.keys(c.bond.chg).length) h += "<tr><td class='l'>10-year yield, change</td>" + WINDOWS.map(function (w) { return "<td>" + num(c.bond.chg[w], "bp", true) + "</td>"; }).join("") + "</tr>";
        if (c.cds && c.cds.chg && Object.keys(c.cds.chg).length) h += "<tr><td class='l'>Sovereign CDS, change</td>" + WINDOWS.map(function (w) { return "<td>" + num(c.cds.chg[w], "bp", true) + "</td>"; }).join("") + "</tr>";
        h += "</tbody></table>";
      }
      h += "<div class='gm-stats'>";
      if (s && isNum(s.last_loc)) h += "<div><span>" + esc(s.name) + "</span><b>" + group(s.last_loc) + "</b><em>" + (isNum(s.under_high) ? s.under_high.toFixed(1) + "% under its 52-week high (in dollars)" : "") + "</em></div>";
      if (s && isNum(s.beta)) h += "<div><span>Sensitivity to the world</span><b>" + s.beta.toFixed(2) + "</b><em>weekly moves against " + esc((doc.world || {}).sym || "the world") + ", one year</em></div>";
      if (c.bond && isNum(c.bond.y10)) h += "<div><span>10-year yield</span><b>" + c.bond.y10.toFixed(2) + "%</b><em>" + esc(c.bond.date ? day(c.bond.date) : "as reported") + (c.bond.late ? " · late" : "") + "</em></div>";
      if (c.bond && isNum(c.bond.cb_rate)) h += "<div><span>Policy rate</span><b>" + c.bond.cb_rate.toFixed(2) + "%</b><em>" + (isNum(c.bond.y10) ? "10-year less policy rate " + fmtBp((c.bond.y10 - c.bond.cb_rate) * 100) : "") + "</em></div>";
      if (c.bond && c.bond.rating) h += "<div><span>Rating</span><b>" + esc(c.bond.rating) + "</b><em>" + (isNum(bundSpread(c, by.DEU)) ? "10-year " + fmtSpread(bundSpread(c, by.DEU)) + " against the Bund" : "") + "</em></div>";
      if (c.cds) h += "<div><span>Sovereign CDS, 5-year</span><b>" + group(c.cds.bp) + " bp</b><em>" + esc(c.cds.src === "measured" ? "measured from trade prints" : "as reported") + (c.cds.date ? " " + day(c.cds.date) : "") +
        (c.cds.measured && c.cds.src !== "measured" ? " · prints " + group(c.cds.measured.bp) + " bp on " + day(c.cds.measured.date) : "") + "</em></div>";
      if (c.ciss && c.ciss.sov) h += "<div><span>SovCISS</span><b>" + c.ciss.sov.v.toFixed(3) + "</b><em>" + (c.ciss.sov.ended ? "ended at the ECB, last " + day(c.ciss.sov.date) : day(c.ciss.sov.date) + (isNum(c.ciss.sov.pctile) ? " · higher than " + Math.round(c.ciss.sov.pctile) + "% of its history" : "")) + "</em></div>";
      if (c.ciss && c.ciss.sys) h += "<div><span>CISS (systemic)</span><b>" + c.ciss.sys.v.toFixed(3) + "</b><em>" + day(c.ciss.sys.date) + (isNum(c.ciss.sys.pctile) ? " · higher than " + Math.round(c.ciss.sys.pctile) + "% of its history" : "") + "</em></div>";
      h += "</div>";

      /* what was behind the move */
      if (c.why && Object.keys(c.why).length) {
        var ww = c.why[S.why] ? S.why : Object.keys(c.why)[0], y = c.why[ww];
        h += "<div class='gm-block'><div class='gm-bh'><h4>What was behind the move</h4>" + seg("Why window", WHY_WINDOWS.filter(function (w) { return c.why[w]; }).map(function (w) { return [w, w + " " + fmtPct(c.why[w].r)]; }), ww, "why") + "</div>";
        h += "<p class='gm-first'>" + esc(y.first) + "</p><div class='gm-drivers'>";
        y.drivers.forEach(function (d) { h += "<div class='gm-drv'><span class='gm-drv-l'>" + esc(d.label) + "</span><span class='gm-drv-b'><i style='width:" + Math.round(d.s * 100) + "%'></i></span><span class='gm-drv-t'>" + esc(d.text) + "</span></div>"; });
        h += "</div>";
        if (y.events && y.events.length) h += "<table class='gm-t gm-ev'><thead><tr><th class='l'>Released</th><th class='l'>Release</th><th>Actual</th><th>Estimate</th><th>Before</th></tr></thead><tbody>" + y.events.map(function (e) {
          return "<tr><td class='l'>" + day(e.d) + "</td><td class='l'>" + esc(e.ev) + (e.ea ? " <span class='gm-dim'>euro area</span>" : "") + (e.imp ? " <span class='gm-dim'>" + esc(e.imp.toLowerCase()) + "</span>" : "") + "</td><td>" + fmtNum(e.a) + "</td><td>" + fmtNum(e.e) + "</td><td>" + fmtNum(e.p) + "</td></tr>"; }).join("") + "</tbody></table>";
        if (y.headlines && y.headlines.length) h += "<ul class='gm-heads'>" + y.headlines.map(function (x) { return "<li><span class='gm-dim'>" + day(x.d) + "</span> " + (x.u ? "<a href='" + esc(x.u) + "' target='_blank' rel='noopener noreferrer'>" + esc(x.t) + "</a>" : esc(x.t)) + (x.p ? " <span class='gm-dim'>" + esc(x.p) + "</span>" : "") + "</li>"; }).join("") +
          "</ul>" + (y.n_headlines > y.headlines.length ? "<p class='gm-fine'>" + y.n_headlines + " banked headlines named " + esc(c.name) + " in this window; all of them are listed further down.</p>" : "");
        h += "<p class='gm-fine'>Evidence, not proof: the bar is how strongly each line stood beside the move (from 0 to 1). From " + day(y.from) + " to " + day(s ? s.date : null) + ".</p></div>";
      }
      /* who led */
      if (c.leaders) {
        var lw = c.leaders.lead[S.why] ? S.why : "1D", ld = c.leaders.lead[lw] || { up: [], down: [] };
        var lst = function (items) { return items.length ? items.map(function (x) { return "<div class='gm-ld'><span>" + esc(x.n) + " <em>" + esc(x.sec) + "</em></span><b>" + num(x.r, "pct") + "</b><i>" + sign(x.c, 2) + " pts</i></div>"; }).join("") : "<div class='gm-dim'>none</div>"; };
        h += "<div class='gm-block'><div class='gm-bh'><h4>The companies leading it</h4><span class='gm-dim'>" + c.leaders.n + " largest of " + c.leaders.listed + " home-listed companies · basket " + WHY_WINDOWS.map(function (w) { return w + " " + fmtPct(c.leaders.basket[w]); }).join(" · ") + "</span></div>" +
          "<div class='gm-cols'><div><h5>Lifted it, " + esc(lw) + "</h5>" + lst(ld.up) + "</div><div><h5>Dragged it, " + esc(lw) + "</h5>" + lst(ld.down) + "</div></div></div>";
      }
      h += "<div id='gm-sheet-more'>" + (cd ? more(c, cd) : "<div class='gm-dim'>Reading " + esc(c.name) + "'s own document…</div>") + "</div>";
      el.innerHTML = wrapTables(h);
      wireCharts(el);
    }
    function more(c, cd) {
      var h = "", st = cd.stock, pal = PALETTES[S.palette];
      if (st && st.d && st.d.length) {
        var u = since(st.d, st.usd, S.range), lines = [{ name: "in dollars", color: INK.txt, d: u.d, v: rebased(u.d, u.v).v }];
        if (st.loc) { var l = since(st.d, st.loc, S.range); lines.push({ name: "in " + (st.index_ccy || c.ccy), color: INK.local, d: l.d, v: rebased(l.d, l.v).v, dash: true }); }
        h += "<div class='gm-block'><div class='gm-bh'><h4>" + esc(st.name) + "</h4>" + seg("Range", [[92, "3M"], [183, "6M"], [365, "1Y"], [760, "2Y"]], S.range, "range") + "</div>" +
          lineChart(lines, { h: 240, zero: true, unit: "%", fmt: function (v) { return (v > 0 ? "+" : "") + v.toFixed(0) + "%"; } }) + "<p class='gm-fine'>Percent change since the first day shown. The gap between the two lines is the currency.</p></div>";
      }
      var small = [];
      if (cd.bond && cd.bond.d.length > 1) { var b = since(cd.bond.d, cd.bond.v, S.range); small.push(["10-year yield, percent", [{ name: "10-year yield", color: pal.dn, d: b.d, v: b.v }], function (v) { return v.toFixed(2); }, cd.bond.src]); }
      if (cd.cds && cd.cds.d.length > 1) { var k = since(cd.cds.d, cd.cds.v, S.range); small.push(["Sovereign CDS, basis points", [{ name: "5-year CDS", color: pal.dn, d: k.d, v: k.v }], function (v) { return v.toFixed(0); }, cd.cds.src]); }
      if (cd.fx && cd.fx.d.length > 1) { var f = since(cd.fx.d, cd.fx.v, S.range); small.push([c.ccy + " against the dollar, percent change", [{ name: c.ccy + " in dollars", color: INK.local, d: f.d, v: rebased(f.d, f.v).v, rb: 1 }], function (v) { return (v > 0 ? "+" : "") + v.toFixed(1) + "%"; }, cd.fx.pair]); }
      var ci = cd.ciss && (cd.ciss.sov || cd.ciss.sys);
      if (ci && ci.spark && ci.spark.length > 1) {
        var d0 = Date.parse(ci.spark_from), d1 = Date.parse(ci.date), dd = ci.spark.map(function (_, i) { return new Date(d0 + (d1 - d0) * i / (ci.spark.length - 1)).toISOString().slice(0, 10); });
        small.push([esc(ci.label || "CISS") + ", one year", [{ name: ci.label || "CISS", color: pal.dn, d: dd, v: ci.spark }], function (v) { return v.toFixed(3); },
                    "ECB, " + ci.id + ": " + ci.spark.length + " readings from " + day(ci.spark_from) + " to " + day(ci.date) + ", spaced evenly on this chart"]);
      }
      if (small.length) h += "<div class='gm-smalls'>" + small.map(function (x) { return "<div class='gm-block'><h4>" + x[0] + "</h4>" + lineChart(x[1], { w: 400, h: 170, fmt: x[2] }) + "<p class='gm-fine'>" + esc(x[3] || "") + "</p></div>"; }).join("") + "</div>";
      var L = cd.leaders;
      if (L && L.rows && L.rows.length) {
        var cols = [["n", "Company", true], ["sec", "Sector", true], ["w", "Weight %"], ["cap_usd", "Market value"], ["r1D", "1D"], ["r1W", "1W"], ["r1M", "1M"], ["c" + S.why, "Points, " + S.why], ["pos52", "In its 52-week range"]];
        var get = function (x, key) { return key === "r1D" ? x.r["1D"] : key === "r1W" ? x.r["1W"] : key === "r1M" ? x.r["1M"] : key.charAt(0) === "c" && key.length > 1 && key !== "cap_usd" ? x.c[key.slice(1)] : x[key]; };
        var col = cols.filter(function (k) { return k[0] === S.csort.key; })[0] || cols[2];
        var rows = sortRows(L.rows, { text: !!col[2], get: function (x) { var v = get(x, col[0]); return v == null ? null : v; } }, S.csort.dir).map(function (x) { return x; });
        var shown = S.all ? rows : rows.slice(0, 12);
        h += "<div class='gm-block'><div class='gm-bh'><h4>Every company of the basket</h4><span class='gm-dim'>as filed " + day(L.day) + "; one week against " + day((L.earlier || {})["1W"]) + ", one month against " + day((L.earlier || {})["1M"]) + "</span></div>" +
          "<table class='gm-t gm-co'><thead><tr>" + cols.map(function (k) { return "<th class='" + (k[2] ? "l " : "") + (k[0] === S.csort.key ? "on" : "") + "' data-csort='" + k[0] + "'" + (k[2] ? " data-text='1'" : "") + ">" + esc(k[1]) + (k[0] === S.csort.key ? (S.csort.dir === "desc" ? " ▾" : " ▴") : "") + "</th>"; }).join("") + "</tr></thead><tbody>" +
          shown.map(function (x) {
            return "<tr><td class='l'>" + esc(x.n) + " <span class='gm-dim'>" + esc(x.s) + "</span>" + (x.adj ? " <span class='gm-dim' title='its price and its market value disagreed (a split or a change of unit): the market value was used'>†</span>" : "") + "</td><td class='l gm-dim'>" + esc(x.sec) + "</td><td>" + fmtNum(x.w, 2) + "</td><td>" + fmtUsd(x.cap_usd) + "</td><td>" +
              num(x.r["1D"], "pct") + "</td><td>" + num(x.r["1W"], "pct") + "</td><td>" + num(x.r["1M"], "pct") + "</td><td>" + (isNum(x.c[S.why]) ? "<span style='color:" + colour(x.c[S.why]) + "'>" + sign(x.c[S.why], 2) + "</span>" : "<span class='gm-dim'>–</span>") + "</td><td>" + (isNum(x.pos52) ? "<span class='gm-pos'><i style='left:" + x.pos52 + "%'></i></span>" : "<span class='gm-dim'>–</span>") + "</td></tr>";
          }).join("") + "</tbody></table>" + (rows.length > 12 ? "<button type='button' class='gm-btn' data-all='1'>" + (S.all ? "Show the first twelve" : "Show all " + rows.length + " companies") + "</button>" : "") +
          (L.refused ? "<p class='gm-fine'>Left out, its market value as filed is not believed: " + esc(L.refused.join(", ")) + ".</p>" : "") +
          "<p class='gm-fine'>Weight = its share of the basket's market value. Points = weight × move: what it added to or took from the basket. Moves are in its own currency, from the profile file banked each day.</p>";
        h += "<h4 class='gm-h4'>Sectors</h4><table class='gm-t'><thead><tr><th class='l'>Sector</th><th>Companies</th><th>Weight %</th><th>1D</th><th>1W</th><th>1M</th><th>Points, " + esc(S.why) + "</th></tr></thead><tbody>" + L.sectors.map(function (x) {
          return "<tr><td class='l'>" + esc(x.sec) + "</td><td>" + x.n + "</td><td>" + fmtNum(x.w, 1) + "</td><td>" + num(x.r["1D"], "pct") + "</td><td>" + num(x.r["1W"], "pct") + "</td><td>" + num(x.r["1M"], "pct") + "</td><td>" + (isNum(x.c[S.why]) ? "<span style='color:" + colour(x.c[S.why]) + "'>" + sign(x.c[S.why], 2) + "</span>" : "–") + "</td></tr>"; }).join("") + "</tbody></table></div>";
      }
      var ev = cd.events;
      if (ev && ((ev.released || []).length || (ev.ahead || []).length)) {
        var rowsOf = function (list) { return list.map(function (e) { return "<tr><td class='l'>" + day(e.d) + " <span class='gm-dim'>" + esc(e.t || "") + "</span></td><td class='l'>" + esc(e.ev) + (e.ea ? " <span class='gm-dim'>euro area</span>" : "") + "</td><td class='l gm-dim'>" + esc((e.imp || "").toLowerCase()) + "</td><td>" + fmtNum(e.a) + "</td><td>" + fmtNum(e.e) + "</td><td>" + fmtNum(e.p) + "</td></tr>"; }).join(""); };
        h += "<div class='gm-block'><h4>Economic releases</h4><table class='gm-t gm-ev'><thead><tr><th class='l'>Day (UTC)</th><th class='l'>Release</th><th class='l'>Impact</th><th>Actual</th><th>Estimate</th><th>Before</th></tr></thead><tbody>" +
          ((ev.ahead || []).length ? "<tr class='gm-grp'><td class='l' colspan='6'>Ahead</td></tr>" + rowsOf(ev.ahead) : "") + ((ev.released || []).length ? "<tr class='gm-grp'><td class='l' colspan='6'>Released, the last 45 days</td></tr>" + rowsOf(ev.released) : "") + "</tbody></table></div>";
      }
      if (cd.headlines && cd.headlines.length) h += "<div class='gm-block'><h4>Headlines naming " + esc(c.name) + ", the last month <span class='gm-dim'>" + cd.headlines.length + "</span></h4><ul class='gm-heads'>" + cd.headlines.map(function (x) {
        return "<li><span class='gm-dim'>" + day(x.d) + "</span> " + (x.u ? "<a href='" + esc(x.u) + "' target='_blank' rel='noopener noreferrer'>" + esc(x.t) + "</a>" : esc(x.t)) + (x.p ? " <span class='gm-dim'>" + esc(x.p) + "</span>" : "") + "</li>"; }).join("") + "</ul></div>";
      h += "<p class='gm-fine'>This country's own document: <a href='/" + KEYS.country + esc(c.iso3) + ".json' target='_blank' rel='noopener'>" + KEYS.country + esc(c.iso3) + ".json</a></p>";
      return h;
    }
    function wireCharts(scope) {
      Array.prototype.forEach.call(scope.querySelectorAll(".gm-chartbox"), function (box) {
        var lines = JSON.parse(box.getAttribute("data-lines")), t0 = +box.getAttribute("data-x0"), t1 = +box.getAttribute("data-x1"), L = +box.getAttribute("data-l"), R = +box.getAttribute("data-r"), W = +box.getAttribute("data-w");
        var svg = box.querySelector("svg"), cross = box.querySelector(".gm-cross"), out = box.querySelector(".gm-read em"), unit = box.getAttribute("data-unit");
        var move = function (ev) {
          var r = svg.getBoundingClientRect(), x = (ev.clientX - r.left) / r.width * W, f = clamp((x - L) / (W - L - R), 0, 1), t = t0 + (t1 - t0) * f, best = null;
          lines[0].d.forEach(function (d) { var g = Math.abs(Date.parse(d) - t); if (best == null || g < best[0]) best = [g, d]; });
          if (!best) return;
          var xx = L + (W - L - R) * (t1 === t0 ? 0.5 : (Date.parse(best[1]) - t0) / (t1 - t0));
          cross.setAttribute("x1", xx); cross.setAttribute("x2", xx); cross.setAttribute("visibility", "visible");
          out.textContent = day(best[1]) + ": " + lines.map(function (ln) { var i = ln.d.indexOf(best[1]); return ln.n + " " + (i >= 0 && isNum(ln.v[i]) ? (unit === "%" ? fmtPct(ln.v[i]) : ln.v[i].toFixed(Math.abs(ln.v[i]) < 10 ? 3 : 1)) : "–"); }).join(" · ");
        };
        svg.addEventListener("mousemove", move);
        svg.addEventListener("mouseleave", function () { cross.setAttribute("visibility", "hidden"); out.textContent = ""; });
        /* Hand the chart to the Value / % chg / YoY % switch: the lines on one union of dates. A line drawn as a move
           from its first day (unit %) goes over as an index of 100 at that day, so its % change is the market's own. */
        try {
          var seen = {}, xs = [];
          lines.forEach(function (ln) { ln.d.forEach(function (d) { if (!seen[d]) { seen[d] = 1; xs.push(d); } }); });
          xs.sort();
          if (xs.length >= 6) (win.__jhcmQ = win.__jhcmQ || []).push([box, { svg: svg, x: xs, series: lines.map(function (ln) {
            var m = {}; ln.d.forEach(function (d, k) { if (isNum(ln.v[k])) m[d] = unit === "%" || ln.rb ? 100 + ln.v[k] : ln.v[k]; });
            return xs.map(function (d) { return d in m ? m[d] : null; });
          }), names: lines.map(function (ln) { return ln.n; }), colors: lines.map(function (ln) { return ln.c; }) }]);
        } catch (e) {}
      });
    }
    function open(iso, scroll) {
      S.sel = iso; S.all = false;
      drawMap(); table(); sheet();
      if (scroll !== false) { var el = q("#gm-sheet"); if (el && el.scrollIntoView) el.scrollIntoView({ behavior: "smooth", block: "start" }); }
      if (iso && by[iso] && !by[iso].sovereign_only && !countryDocs[iso]) {
        getJson(KEYS.country + iso + ".json").then(function (d) { countryDocs[iso] = d; if (S.sel === iso) sheet(); })
          .catch(function () { var m = q("#gm-sheet-more"); if (m && S.sel === iso) m.innerHTML = "<div class='gm-dim'>" + esc(by[iso].name) + "'s own document could not be read; the figures above are from the desk's document.</div>"; });
      } else if (iso && by[iso] && by[iso].sovereign_only) { var m = q("#gm-sheet-more"); if (m) m.innerHTML = "<div class='gm-dim'>Only its sovereign figures are held: no stock market, no companies.</div>"; }
    }
    function method() {
      var chk = checkDollars(doc), r = doc.rules || {};
      var h = "<div class='gm-cols'><div><h3>How it is measured</h3><ul class='gm-rules'>" + ["windows", "dollars", "state", "today", "bonds", "cds", "ciss", "leaders", "why", "stale"].map(function (k) { return r[k] ? "<li>" + esc(r[k]) + "</li>" : ""; }).join("") + "</ul>" +
        "<p class='gm-check' id='gm-check'>" + (chk.n ? "Checked on this page: for " + chk.ok + " of " + chk.n + " index markets and windows, the move in dollars equals the move in its own currency carried by the currency, within 0.6 of a point" + (chk.worst > 0.6 ? " (widest gap " + chk.worst.toFixed(2) + ", " + esc(chk.who) + ")" : "") + "." : "") + "</p></div>" +
        "<div><h3>Where it is read</h3><table class='gm-t'><tbody>" + (doc.sources || []).map(function (s) { return "<tr><td class='l'>" + esc(s.what) + "</td><td class='l gm-dim gm-key'>" + esc(s.key) + "</td><td class='l gm-dim'>" + esc(s.engine) + "</td></tr>"; }).join("") + "</tbody></table>" +
        "<p class='gm-fine'>Everything comes from the site's own warehouse; the engine asks no provider. Run " + esc(String(doc.generated_at || "").replace("T", " ").slice(0, 16)) + " UTC, engine " + esc(doc.version) + ". The desk's own document: <a href='/" + KEYS.desk + "' target='_blank' rel='noopener'>" + KEYS.desk + "</a></p>" +
        ((doc.left_out || []).length ? "<h3>Left out, and why</h3><ul class='gm-rules'>" + doc.left_out.map(function (x) { return "<li><b>" + esc(x.name) + "</b> (" + esc(x.what) + "): " + esc(x.why) + "</li>"; }).join("") + "</ul>" : "") +
        ((doc.notes || []).length ? "<h3>Notes of this run</h3><ul class='gm-rules'>" + doc.notes.map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul>" : "") + "</div></div>";
      q("#gm-method-body").innerHTML = wrapTables(h);
    }
    function render() { q("#gm-status").innerHTML = statusLine(doc); bar(); drawMap(); glance(); board(); regions(); tableBar(); table(); sheet(); method(); }

    host.addEventListener("click", function (ev) {
      var t = ev.target, el;
      if ((el = t.closest("[data-layer]"))) { S.layer = el.getAttribute("data-layer"); save(); bar(); drawMap(); return; }
      if ((el = t.closest("[data-win]"))) { S.win = el.getAttribute("data-win"); save(); bar(); drawMap(); glance(); tableBar(); table(); return; }
      if ((el = t.closest("[data-smode]"))) { S.smode = el.getAttribute("data-smode"); save(); bar(); drawMap(); return; }
      if ((el = t.closest("[data-basis]"))) { S.basis = el.getAttribute("data-basis"); save(); bar(); drawMap(); glance(); table(); return; }
      if ((el = t.closest("[data-bmode]"))) { S.bmode = el.getAttribute("data-bmode"); save(); bar(); drawMap(); return; }
      if ((el = t.closest("[data-cmode]"))) { S.cmode = el.getAttribute("data-cmode"); save(); bar(); drawMap(); return; }
      if ((el = t.closest("[data-imode]"))) { S.imode = el.getAttribute("data-imode"); save(); bar(); drawMap(); return; }
      if ((el = t.closest("[data-ipct]"))) { S.ipct = el.getAttribute("data-ipct") === "1"; save(); bar(); drawMap(); return; }
      if ((el = t.closest("[data-view]"))) { S.view = el.getAttribute("data-view"); save(); bar(); drawMap(); return; }
      if ((el = t.closest("[data-pal]"))) { S.palette = el.getAttribute("data-pal"); save(); render(); return; }
      if ((el = t.closest("[data-why]"))) { S.why = el.getAttribute("data-why"); save(); tableBar(); table(); sheet(); return; }
      if ((el = t.closest("[data-region]"))) { S.region = el.getAttribute("data-region"); tableBar(); table(); return; }
      if ((el = t.closest("[data-only]"))) { S.onlyStocks = el.getAttribute("data-only") === "1"; tableBar(); table(); return; }
      if ((el = t.closest("[data-range]"))) { S.range = +el.getAttribute("data-range"); sheet(); return; }
      if ((el = t.closest("[data-all]"))) { S.all = !S.all; sheet(); return; }
      if ((el = t.closest("[data-close]"))) { S.sel = null; drawMap(); table(); sheet(); return; }
      if ((el = t.closest("th[data-sort]"))) { S.sort = nextSort(S.sort, el.getAttribute("data-sort"), !!el.getAttribute("data-text")); table(); return; }
      if ((el = t.closest("th[data-csort]"))) { S.csort = nextSort(S.csort, el.getAttribute("data-csort"), !!el.getAttribute("data-text")); sheet(); return; }
      if (t.id === "gm-csv") {
        var cols = columns(S), col = cols.filter(function (c) { return c.k === S.sort.key; })[0] || cols[3], csv = toCsv(sortRows(doc.countries || [], col, S.sort.dir), cols);
        var a = doc0.createElement("a"); a.href = win.URL.createObjectURL(new win.Blob([csv], { type: "text/csv" })); a.download = "global-markets-" + ((doc.as_of || {}).stocks || "") + ".csv"; doc0.body.appendChild(a); a.click(); a.remove(); return;
      }
      if ((el = t.closest("[data-iso]")) && by[el.getAttribute("data-iso")]) { open(el.getAttribute("data-iso")); return; }
    });
    host.addEventListener("input", function (ev) { if (ev.target.id === "gm-find") { S.find = ev.target.value.trim().toLowerCase(); table(); } });
    var tip = q("#gm-tip");
    host.addEventListener("mousemove", function (ev) {
      var el = ev.target.closest && ev.target.closest("#gm-map [data-iso]");
      if (!el || !by[el.getAttribute("data-iso")]) { tip.style.display = "none"; return; }
      tip.innerHTML = tipHtml(by[el.getAttribute("data-iso")]);
      tip.style.display = "block";
      var r = host.getBoundingClientRect(), x = ev.clientX - r.left + 14, y = ev.clientY - r.top + 14;
      if (x + 300 > r.width) x = Math.max(4, ev.clientX - r.left - 310);
      tip.style.left = x + "px"; tip.style.top = y + "px";
    });
    host.addEventListener("mouseleave", function () { tip.style.display = "none"; });

    return Promise.all([getJson(KEYS.desk), getJson(KEYS.world).catch(function () { return null; })]).then(function (got) {
      doc = got[0]; world = got[1];
      (doc.countries || []).forEach(function (c) { by[c.iso3] = c; });
      host.setAttribute("data-ready", "1");
      render();
      if (S.sel && by[S.sel]) open(S.sel, false); else S.sel = null;
      return api;
    }).catch(function (e) {
      q("#gm-status").innerHTML = "<b>The desk's document could not be read</b> <span class='gm-dim'>(" + esc(e && e.message) + "). It is written once a day by justhodl-global-markets.</span>";
      host.setAttribute("data-ready", "0");
      return api;
    });
  }

  var api = {
    mount: mount, PALETTES: PALETTES, WINDOWS: WINDOWS, LAYERS: LAYERS, SPAN: SPAN, STATES: STATES, PLAIN: PLAIN, VIEWS: VIEWS, DOTS: DOTS, KEYS: KEYS,
    project: project, valueOf: valueOf, fill: fill, layerTitle: layerTitle, legendStops: legendStops, columns: columns, sortRows: sortRows, nextSort: nextSort, toCsv: toCsv,
    checkDollars: checkDollars, statusLine: statusLine, bundSpread: bundSpread, fmtSpread: fmtSpread, stockMoves: stockMoves, fmtPct: fmtPct, fmtBp: fmtBp, fmtUsd: fmtUsd, day: day, mix: mix, ratingRank: ratingRank, leadName: leadName
  };
  return api;
});
