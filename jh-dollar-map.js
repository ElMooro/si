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
 * Khalid, 2026-11-29, later: "the Dollar icon should open on the map first with my indexes. map on top, index below it. also map
 * should show dollar shortage and also all the different dollar index and data in fred should show up on the map".
 * So: one page. The map is the first thing inside the desk's own scroll box (#macro-body stays the scroll box and the root that
 * lazy-loads his cards' strips); his cards follow it, untouched. Layers: against the dollar, against gold, the dollar indexes
 * (what each is made of), the dollar shortage (swap lines by central bank, Treasuries by country).
 * Khalid, 2026-11-29, later still: "Yes" to "refresh the BIS exchange-rate file so the 16 countries with no quote can be shown
 * monthly". A currency no price bank quotes is read from the BIS's month-ends (row.monthly): it has a month, a quarter, a half
 * and a year, no day and no week, and stands at its own last month, which the page names wherever it shows the figure.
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
  var LAYERS = [["usd", "Against the dollar"], ["gold", "Against gold"], ["idx", "Dollar indexes"], ["short", "Dollar shortage"], ["cot", "Positioning"]];
  var LAYER_WORD = { usd: "against the dollar", gold: "against gold", idx: "against the dollar", short: "against the dollar", cot: "against the dollar" };
  /* Positioning: the currency futures of the CFTC's Commitments of Traders report, as the COT desk's engine publishes them (Khalid, 2026-11-29).
     The CFTC's own contract codes name the currency; the United States is drawn by the US Dollar Index future. */
  var COT_DOC = "data/cot-desk.json";
  var COT_CCY = { "099741": "EUR", "097741": "JPY", "096742": "GBP", "090741": "CAD", "092741": "CHF", "232741": "AUD", "112741": "NZD", "095741": "MXN", "102741": "BRL", "122741": "ZAR", "098662": "USD" };
  var COT_HOME = { EUR: "DEU", JPY: "JPN", GBP: "GBR", CAD: "CAN", CHF: "CHE", AUD: "AUS", NZD: "NZL", MXN: "MEX", BRL: "BRA", ZAR: "ZAF", USD: "USA" };
  var COT_WHO = [["nc", "Large speculators", "non-commercial traders, the CFTC's legacy report"], ["lf", "Hedge funds", "leveraged funds"], ["am", "Asset managers", "pension funds, insurers, mutual funds"], ["dl", "Dealers", "dealers and intermediaries"]];
  var COT_M = [["pct", "Net position"], ["rank", "Three-year rank"], ["d4", "Change in four weeks"]];
  var COT_SPAN = { pct: 40, d4: 10 };
  function cotCut(d) {                                      // of the COT desk's document, the currency futures the map can place
    if (!d || !d.markets) return null;
    var rows = {}, n = 0;
    d.markets.forEach(function (m) { var ccy = COT_CCY[m.code]; if (ccy && m.g && !rows[ccy]) { rows[ccy] = m; n++; } });
    return n ? { date: d.report_date, due: (d.next_report || {}).due || null, rows: rows, n: n, dollar: d.dollar || null, generated_at: d.generated_at } : null;
  }
  function cotWho(k) { for (var i = 0; i < COT_WHO.length; i++) if (COT_WHO[i][0] === k) return COT_WHO[i]; return COT_WHO[0]; }
  function cotGroup(doc, ccy, who) { var K = doc && doc.cot, m = K && K.rows[ccy]; return m && m.g ? m.g[who] || null : null; }
  function cotValue(c, S, doc) {
    var K = doc && doc.cot, who = cotWho(S.cotWho)[1];
    if (!K) return { t: null, off: true, text: "", note: S.cotErr ? "the COT desk's document could not be read" : "reading the COT desk's document" };
    if (!c) return { t: null, off: true, text: "", note: "" };
    var m = K.rows[c.ccy], g = m && m.g ? m.g[S.cotWho] : null, one = COT_HOME[c.ccy], what = c.ccy === "USD" ? "the US Dollar Index future" : "the " + m_name(m) + " future";
    if (!g) return { t: null, off: true, text: "", note: "no future on its currency in the CFTC's report" };
    if (S.cotM === "rank") {
      var r = g.p ? g.p["3y"] : null;
      if (!isNum(r)) return { t: null, member: true, text: "", note: who + ", " + what + ": too little history for a three-year rank" };
      return { t: clamp((r - 50) / 50, -1, 1), kind: "div", v: r, member: true, one: one, text: r.toFixed(0), note: who + ", " + what + ": net position ranked against its own last three years (0 lowest, 100 highest)" };
    }
    if (S.cotM === "d4") {
      if (!isNum(g.d4_pct)) return { t: null, member: true, text: "", note: who + ", " + what + ": no report four weeks back" };
      return { t: clamp(g.d4_pct / COT_SPAN.d4, -1, 1), kind: "div", v: g.d4_pct, member: true, one: one, text: sign(g.d4_pct, 1), note: who + ", " + what + ": change in net position over four weeks, in points of open interest" + (isNum(g.d4) ? " (" + sg(g.d4) + group(Math.abs(g.d4), 0) + " contracts)" : "") };
    }
    if (!isNum(g.pct)) return { t: null, member: true, text: "", note: who + ", " + what + ": no position reported" };
    return { t: clamp(g.pct / COT_SPAN.pct, -1, 1), kind: "div", v: g.pct, member: true, one: one, text: fmtPct(g.pct, 0),
      note: who + ", " + what + ": net " + (g.net >= 0 ? "long " : "short ") + group(Math.abs(g.net), 0) + " contracts, " + fmtPct(g.pct, 1) + " of open interest" };
  }
  function m_name(m) { return m && m.name ? m.name : "currency"; }
  function sg(v) { return v > 0 ? "+" : v < 0 ? "−" : ""; }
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
  var STORE = "jh.dollar-map.v1", MAP_STORE = "jh.dollar-desk.map", AMBER = "#F0B429", LINE_TONE = "#4a422f";
  var MAIN_IDX = [["calc:dxy", "DXY"], ["DTWEXBGS", "Fed broad"], ["DTWEXAFEGS", "Fed advanced"], ["DTWEXEMEGS", "Fed emerging"]];
  var SHORT_MODES = [["swaps", "Fed swap lines, drawn now"], ["peak", "Largest draw since 2010"], ["holders", "Treasuries held, 12 months"]];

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
  function mlayer(S) { return S.layer === "gold" ? "gold" : "usd"; }
  /* "2026-09" -> "Sep 2026": the month a currency read from the BIS's month-ends stands at */
  function monthOf(period) { var p = String(period || ""); return p.length >= 7 ? MON[+p.slice(5, 7) - 1] + " " + p.slice(0, 4) : ""; }
  /* the basket a series of the desk stands for: an index's currencies, or the one currency of a single rate */
  function basketFor(doc, sid) {
    var s = doc && doc.fred && doc.fred.series && doc.fred.series[sid];
    if (!s) return null;
    if (s.basket && doc.baskets && doc.baskets[s.basket]) return doc.baskets[s.basket];
    if (s.ccy) {
      var iso = [];
      (doc.countries || []).forEach(function (c) { if (c.ccy === s.ccy && (c.how === "own" || c.how === "euro")) iso.push(c.iso3); });
      return { name: s.ccy, single: true, long: "One currency against the dollar: " + s.ccy, members: [{ ccy: s.ccy, iso: iso }] };
    }
    return null;
  }
  function memberMap(basket) { var m = {}; ((basket && basket.members) || []).forEach(function (x) { (x.iso || []).forEach(function (i) { m[i] = x; }); }); return m; }
  /* an index its publisher ended has no move today: its members are coloured by their weight */
  function byWeight(doc, S) { var s = doc && doc.fred && doc.fred.series && doc.fred.series[S.idx], b = basketFor(doc, S.idx); return !!((s && s.ended) || (b && b.ended)); }
  function bankOf(doc, iso) { var b = (((doc || {}).shortage || {}).swaps || {}).banks || [], i; for (i = 0; i < b.length; i++) if ((b[i].iso || []).indexOf(iso) >= 0) return b[i]; return null; }
  function holderOf(doc, iso) { var r = (((doc || {}).shortage || {}).holders || {}).rows || [], i; for (i = 0; i < r.length; i++) if (r[i].iso3 === iso) return r[i]; return null; }
  /* a million dollars is faint, a hundred billion is full: each step of the scale is ten times the one before */
  function usdTone(v) { return v > 0 ? clamp(Math.log(v / 1e6) / Math.log(1e5), 0.1, 1) : 0; }
  function fmtUsd(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "−" : "";
    if (a >= 1e9) return s + "$" + (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + " bn";
    if (a >= 1e6) return s + "$" + (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + " m";
    return s + "$" + group(a / 1e3, 0) + " k";
  }
  function fmtW(w) { return isNum(w) ? w.toFixed(w >= 1 ? 1 : 2) + "%" : ""; }
  function idxValue(c, row, S, doc) {
    var bk = basketFor(doc, S.idx), mem = c && bk ? memberMap(bk)[c.iso3] : null;
    if (!bk) return { t: null, off: true, text: "", note: "this series has no basket of currencies to draw" };
    if (!mem) return { t: null, off: true, text: "", note: "not in " + bk.name };
    var share = isNum(mem.w) ? fmtW(mem.w) + " of " + bk.name : "in " + bk.name;
    if (byWeight(doc, S)) return isNum(mem.w) ? { t: clamp(Math.sqrt(mem.w / 25), 0.12, 1), kind: "seq", w: mem.w, member: true, text: fmtW(mem.w), note: share } : { t: 0.5, kind: "seq", member: true, text: "", note: share };
    var m = row && row.usd, v = m && (m.chg || {})[S.win];
    if (!isNum(v)) return { t: null, member: true, w: mem.w, text: "", note: share + ", no close " + WINDOW_NAME[S.win] + " back" };
    return { t: clamp(v / SPAN.usd[S.win], -1, 1), kind: "div", v: v, w: mem.w, member: true, text: fmtPct(v, Math.abs(v) < 10 ? 1 : 0), note: share + " · against the dollar, " + WINDOW_NAME[S.win] };
  }
  function shortValue(c, S, doc) {
    if (!c) return { t: null, off: true, text: "", note: "" };
    if (S.short === "holders") {
      var h = holderOf(doc, c.iso3);
      if (!h || !isNum(h.pct_12m)) return { t: null, off: true, text: "", note: "not one of the holders Treasury lists by name" };
      return { t: clamp(h.pct_12m / 20, -1, 1), kind: "div", v: h.pct_12m, text: fmtPct(h.pct_12m, 0), note: "Treasuries held, change over twelve months" };
    }
    var b = bankOf(doc, c.iso3);
    if (!b) return { t: null, off: true, text: "", note: "no operation on the Federal Reserve's swap lines since 2010" };
    var v = S.short === "peak" ? (b.peak || {}).usd : b.now;
    if (!(v > 0)) return { t: 0, kind: "line", text: "", note: (b.standing ? "a standing swap line" : "a swap line opened in a crisis, since lapsed") + ", nothing drawn now" };
    /* one figure for one central bank: the euro area's is written once, on Germany, not on every member */
    return { t: usdTone(v), kind: "seq", v: v, text: fmtUsd(v), one: (b.iso || []).indexOf("DEU") >= 0 ? "DEU" : (b.iso || [])[0], bank: b.short,
      note: (b.short ? b.short + ": " : "") + (S.short === "peak" ? "the largest book since 2010, on " + day(b.peak.date) : "drawn on the Federal Reserve's swap line now") };
  }
  function valueOf(c, row, S, doc) {
    if (S.layer === "idx") return idxValue(c, row, S, doc);
    if (S.layer === "short") return shortValue(c, S, doc);
    if (S.layer === "cot") return cotValue(c, S, doc);
    var L = mlayer(S), m = row && row[L];
    if (!m) return { t: null, text: "", note: c && c.why_blank ? c.why_blank : "nothing held" };
    if (S.smode === "state") {
      if (!m.state) return { t: null, text: "", note: m.why || "not rated" };
      return { t: STATE_TONE[m.state], kind: "state", state: m.state, text: PLAIN[m.state], note: m.why || "" };
    }
    var v = (m.chg || {})[S.win];
    /* a currency read from the BIS's month-ends has no day and no week: it says so, it is never filled in */
    if (!isNum(v) && row.monthly && (S.win === "1D" || S.win === "1W")) return { t: null, text: "", monthlyOnly: true, note: "monthly prints only, from the BIS: no figure for " + WINDOW_NAME[S.win] };
    if (!isNum(v)) return { t: null, text: "", note: "no " + (row.monthly ? "month-end " : "close ") + WINDOW_NAME[S.win] + " back" };
    return { t: clamp(v / SPAN[L][S.win], -1, 1), kind: "div", v: v, text: fmtPct(v, Math.abs(v) < 10 ? 1 : 0), monthly: !!row.monthly,
      note: LAYER_WORD[L] + ", " + WINDOW_NAME[S.win] + (row.monthly ? ", month-end to month-end to " + monthOf(row.period) + " (BIS)" : "") };
  }
  function fill(val, palette) {
    var p = PALETTES[palette] || PALETTES.rg;
    if (!val || val.t == null) return p.none;
    if (val.kind === "seq") return mix(p.none, AMBER, 0.2 + 0.8 * clamp(val.t, 0, 1));
    if (val.kind === "line") return LINE_TONE;
    if (val.kind === "state" && val.state === "STEADY") return p.steady;
    if (val.t === 0) return p.mid;
    return val.t > 0 ? mix(p.mid, p.pos, Math.pow(val.t, 0.8)) : mix(p.mid, p.neg, Math.pow(-val.t, 0.8));
  }
  function layerTitle(S, doc) {
    if (S.layer === "idx") {
      var s = doc && doc.fred && doc.fred.series && doc.fred.series[S.idx], b = basketFor(doc, S.idx), nm = s ? s.title : "A dollar index";
      if (!b) return nm + ": no basket of currencies to draw";
      return nm + (byWeight(doc, S) ? ": what it was made of" : ": its currencies against the dollar, " + WINDOW_NAME[S.win]);
    }
    if (S.layer === "short") {
      return S.short === "holders" ? "Dollar shortage: Treasuries held by country, change over twelve months" :
        S.short === "peak" ? "Dollar shortage: the largest book each central bank has had on the Federal Reserve's swap lines since 2010" : "Dollar shortage: dollars drawn on the Federal Reserve's swap lines now";
    }
    if (S.layer === "cot") {
      var cw = cotWho(S.cotWho)[1], K = doc && doc.cot;
      return "Positioning in currency futures: " + cw.toLowerCase() + ", " + (S.cotM === "rank" ? "net position ranked against three years" : S.cotM === "d4" ? "change in net position over four weeks" : "net position as a share of open interest") +
        (K ? " · positions of " + day(K.date) : "");
    }
    var who = S.layer === "gold" ? "Every currency against gold" : "Every currency against the dollar";
    return S.smode === "state" ? who + ": pumping, holding steady, dumping" : who + ", " + WINDOW_NAME[S.win];
  }
  function legendStops(S, doc) {
    if (S.layer === "cot") {
      if (S.cotM === "rank") return [0, 25, 50, 75, 100].map(function (v) { return { t: (v - 50) / 50, kind: "div", label: v + (v === 0 ? " (lowest in three years)" : v === 100 ? " (highest)" : "") }; });
      var sp = COT_SPAN[S.cotM === "d4" ? "d4" : "pct"], unit = S.cotM === "d4" ? " pts" : "%";
      return [-1, -0.5, 0, 0.5, 1].map(function (k2) { var v2 = sp * k2; return { t: k2, kind: "div", label: (v2 > 0 ? "+" : v2 < 0 ? "−" : "") + Math.abs(v2) + unit + (Math.abs(k2) === 1 ? (k2 < 0 ? " or less" : " or more") : "") + (k2 === -1 && S.cotM !== "d4" ? " (net short)" : k2 === 1 && S.cotM !== "d4" ? " (net long)" : "") }; });
    }
    if (S.layer === "short") {
      if (S.short === "holders") return [-20, -10, 0, 10, 20].map(function (v) { return { t: v / 20, kind: "div", label: (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v) + "%" + (Math.abs(v) === 20 ? (v < 0 ? " or less" : " or more") : "") }; });
      return [[1e6, "$1 m"], [1e8, "$100 m"], [1e10, "$10 bn"], [1e11, "$100 bn or more"]].map(function (x) { return { t: usdTone(x[0]), kind: "seq", label: x[1] }; })
        .concat([{ t: 0, kind: "line", label: S.short === "peak" ? "a line, never drawn since 2010" : "has a line, nothing drawn now" }]);
    }
    if (S.layer === "idx" && byWeight(doc, S)) return [[1, "1%"], [5, "5%"], [15, "15%"], [25, "25% or more"]].map(function (x) { return { t: clamp(Math.sqrt(x[0] / 25), 0.12, 1), kind: "seq", label: x[1] + " of the index" }; });
    if (S.smode === "state" && S.layer !== "idx") return STATES.map(function (s) { return { t: STATE_TONE[s], kind: "state", state: s, label: PLAIN[s] }; });
    var span = SPAN[mlayer(S)][S.win], out = [], k;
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
    var L = mlayer(S), O = L === "usd" ? "gold" : "usd";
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
    var c = doc.counts || {}, g = (doc.gold || {}).spot || {}, f = doc.fred, sh = (doc.shortage || {}).gauges;
    return "<b>" + (c.currencies || 0) + " currencies</b> for <b>" + (c.countries_with_a_quote || 0) + "</b> of " + (c.countries || 0) + " countries · closes of " + esc(day((doc.as_of || {}).currencies)) +
      " · gold $" + (isNum(g.last) ? group(g.last, 0) : "–") + " an ounce" + (c.countries_monthly ? " · <b>" + c.countries_monthly + "</b> of the countries from the BIS's month-ends" : "") + (f ? " · <b>" + f.cards + "</b> dollar series of your desk" : "") + (sh ? " · dollar-shortage measures of " + esc(day(sh.generated_at)) : "") +
      " · run " + esc(String(doc.generated_at || "").replace("T", " ").slice(0, 16)) + " UTC";
  }
  /* the three boards he asked for: pumping, holding steady, dumping */
  function boards(doc, by, layer) {
    var L = (doc.lists || {})[layer] || {};
    var take = function (k) { return (L[k] || []).map(function (code) { return by[code]; }).filter(Boolean); };
    return { pumping: take("pumping"), steady: take("steady"), dumping: take("dumping"), rising: take("rising"), falling: take("falling"), mixed: take("mixed") };
  }

  /* ------------------------------------------------------------------------- the indexes and the shortage, as lists */
  var CARD_WIN = { "1W": "W", "1M": "M", "3M": "Q", "1Y": "Y" };
  var HNAME = { D: "a day", W: "a week", M: "a month", Q: "a quarter", Y: "a year" };
  var NO_BASKET = {
    BIS: "The BIS weighs 64 economies in its broad index and 27 in its narrow one by its own trade weights; they are not carried here, so no basket is drawn. The reading is the card's.",
    OECD: "The OECD weighs its own set of trading partners; they are not carried here, so no basket is drawn. The reading is the card's.",
    state: "One series for each of the fifty states, weighted by that state's exports: a map of the states, not of the world. The reading is the card's."
  };
  /* what each member did to the index: a currency that falls against the dollar lifts a dollar index by its weight */
  function contrib(basket, by, win) {
    var rows = [], total = 0, whole = true;
    ((basket && basket.members) || []).forEach(function (m) {
      var r = by[m.ccy], u = r && r.usd, mv = u && isNum((u.chg || {})[win]) ? u.chg[win] : null, part = isNum(m.w) && mv != null ? -m.w / 100 * mv : null;
      if (part == null) whole = false; else total += part;
      rows.push({ ccy: m.ccy, name: r ? r.name : m.ccy, w: isNum(m.w) ? m.w : null, iso: m.iso || [], row: r || null, move: mv, part: part });
    });
    return { rows: rows, total: whole && rows.length ? total : null };
  }
  /* his three ECB measures lead, under the ECB's own titles; then the Federal Reserve's, part by part */
  function gaugeGroups(g) {
    if (!g || !g.measures) return [];
    var ecb = (g.ecb || []).filter(function (i) { return g.measures[i]; }), out = [];
    if (ecb.length) out.push({ id: "ecb", name: "The three ECB measures", note: "The euro side: the ECB's daily fixing and two lines of the Eurosystem's weekly statement.", ids: ecb });
    (g.parts || []).forEach(function (p) {
      var ids = (p.ids || []).filter(function (i) { return g.measures[i] && ecb.indexOf(i) < 0; });
      if (ids.length) out.push({ id: p.id, name: p.name, note: p.note, ids: ids });
    });
    return out;
  }
  function gaugeName(g, id) { var m = (g.measures || {})[id] || {}; return (g.ecb || []).indexOf(id) >= 0 ? m.label : (m.short || m.label); }
  function gfmt(unit, v, change) {
    if (!isNum(v)) return "–";
    var s = v < 0 ? "−" : (change && v > 0 ? "+" : ""), a = Math.abs(v);
    if (unit === "usd_bn" || unit === "eur_bn") return s + (unit === "usd_bn" ? "$" : "€") + (a >= 100 ? group(a, 1) : a >= 10 ? a.toFixed(1) : a.toFixed(3)) + " bn";
    if (unit === "bp") return s + a.toFixed(0) + " bp";
    if (unit === "idx") return s + a.toFixed(2);
    return s + a.toFixed(4);
  }
  /* where a measure stands, in words; a lending line is placed by its share of its record (an idle line ranks high among its own idle weeks) */
  function gaugePlace(m) {
    if (!m) return { text: "", hot: false };
    if (m.status === "ended") return { text: "ended " + day(m.date), hot: false };
    var since = m.start ? " since " + String(m.start).slice(0, 4) : "";
    if (m.part === "backstop" && m.high && isNum(m.high[0]) && m.high[0] > 0) {
      var share = m.value / m.high[0] * 100;
      return { text: (share < 0.1 ? "under 0.1%" : share.toFixed(1) + "%") + " of its record, " + gfmt(m.unit, m.high[0]) + " on " + day(m.high[1]), hot: share >= 10 };
    }
    if (!isNum(m.pctile)) return { text: "", hot: false };
    if (m.worse === "lower") return { text: "lower than " + Math.round(100 - m.pctile) + "% of its readings" + since, hot: m.pctile <= 10 };
    return { text: "higher than " + Math.round(m.pctile) + "% of its readings" + since, hot: m.worse === "higher" && m.pctile >= 90 };
  }
  /* one family of the desk's cards, in the desk's order or sorted both ways on any column */
  function fredRows(f, fam, sort) {
    var rows = (fam.ids || []).map(function (id, i) { return { id: id, s: (f.series || {})[id] || {}, i: i }; });
    if (!sort || !sort.key) return rows;
    var get = function (x) { var s = x.s; return sort.key === "title" ? s.title : sort.key === "last" ? s.last : sort.key === "date" ? s.date : (s.chg || {})[sort.key]; };
    var have = rows.filter(function (x) { var v = get(x); return v != null && v !== ""; }), none = rows.filter(function (x) { var v = get(x); return v == null || v === ""; });
    have.sort(function (a, b) { var x = get(a), y = get(b), c = typeof x === "string" ? x.localeCompare(y) : x - y; return (sort.dir === "asc" ? c : -c) || a.i - b.i; });
    return have.concat(none);
  }
  function sortMini(rows, get, dir) {
    var have = rows.filter(function (x) { var v = get(x); return v != null && v !== ""; }), none = rows.filter(function (x) { var v = get(x); return v == null || v === ""; });
    have.sort(function (a, b) { var x = get(a), y = get(b), c = typeof x === "string" ? x.localeCompare(y) : x - y; return dir === "asc" ? c : -c; });
    return have.concat(none);
  }
  function bnChange(v) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + "$" + Math.abs(v).toFixed(1) + " bn" : "–"; }
  /* what the dollar side of the desk knows about one country: tiles for its sheet */
  function dollarFacts(doc, c) {
    var out = [], iso = c && c.iso3, f = doc && doc.fred, bk = (doc && doc.baskets) || {}, parts = [];
    if (!iso) return out;
    ["dxy", "broad", "afe", "eme"].forEach(function (k) { var m = bk[k] && memberMap(bk[k])[iso]; if (m) parts.push(bk[k].name + (isNum(m.w) ? " " + fmtW(m.w) : "")); });
    if (parts.length) out.push({ small: "In the dollar indexes", big: parts[0], em: (parts.length > 1 ? parts.slice(1).join(" · ") + " · " : "") + "the weight of its currency in each" });
    var b = bankOf(doc, iso);
    if (b) out.push({ small: "Fed swap line · " + b.short, big: b.now > 0 ? fmtUsd(b.now) + " drawn" : "Nothing drawn", em: (b.standing ? "a standing line" : "opened in a crisis, since lapsed") + " · largest since 2010 " + fmtUsd(b.peak.usd) + " on " + day(b.peak.date) +
      " · last operation " + day(b.last.traded) + ", " + fmtUsd(b.last.usd) + " for " + b.last.days + " days" + (isNum(b.last.rate) ? " at " + b.last.rate + "%" : "") });
    var cg = cotGroup(doc, c.ccy, "nc"), cl = cotGroup(doc, c.ccy, "lf");
    if (cg && isNum(cg.pct)) out.push({ small: "Positioning · " + (c.ccy === "USD" ? "US Dollar Index future" : c.ccy + " future") + " · " + day(doc.cot.date), big: "Large speculators " + fmtPct(cg.pct, 0) + " of open interest",
      em: "net " + (cg.net >= 0 ? "long " : "short ") + group(Math.abs(cg.net), 0) + " contracts" + (cg.p && isNum(cg.p["3y"]) ? " · three-year rank " + cg.p["3y"].toFixed(0) : "") + (cl && isNum(cl.pct) ? " · hedge funds " + fmtPct(cl.pct, 0) : "") + " · from your COT desk" });
    var h = holderOf(doc, iso);
    if (h) out.push({ small: "Treasuries held · " + (((doc.shortage || {}).holders || {}).as_of || ""), big: "$" + group(h.bn, h.bn < 100 ? 1 : 0) + " bn", em: "12 months " + bnChange(h.chg_12m) + " (" + fmtPct(h.pct_12m, 1) + ") · 3 months " + bnChange(h.chg_3m) + " · booked there, whoever owns them" });
    if (f && f.series) Object.keys(f.series).forEach(function (sid) {
      var s = f.series[sid];
      if (s.ccy && s.ccy === c.ccy && !s.missing && sid.indexOf(":") < 0) out.push({ small: "FRED · " + sid, big: fmtQuote(s.last) + " " + (s.unit || ""), em: day(s.date) + " · a week " + fmtPct((s.chg || {}).W) + " · a year " + fmtPct((s.chg || {}).Y) + " · the Fed's noon rate, a card of your desk below", card: sid });
    });
    return out;
  }

  var CSS = "" +
    "#dw-tabs{display:flex;flex-wrap:wrap;align-items:center;gap:8px 10px;padding:8px 18px;border-bottom:1px solid var(--border,#2B2820);background:var(--bg-1,#12110C)}" +
    "#dw-tabs .dw-tab{font:700 12px/1 var(--font-mono,ui-monospace,monospace);letter-spacing:.3px;padding:9px 14px;border-radius:7px;border:1px solid var(--border,#2B2820);background:transparent;color:var(--fg-2,#b5ad99);cursor:pointer}" +
    "#dw-tabs .dw-tab:hover{color:#F0B429;border-color:#F0B429}#dw-tabs .dw-tab.on{background:#F0B429;border-color:#F0B429;color:#12110C}" +
    "#dw-tabs .dw-chips{display:flex;flex-wrap:wrap;gap:6px 14px;margin-left:6px;font:11px/1.3 var(--font-mono,ui-monospace,monospace);color:var(--fg-2,#8a836f)}#dw-tabs .dw-chips b{color:var(--fg-0,#e8e2d4);font-weight:700}" +
    "#dw-view{padding:14px 18px 18px;margin:0 0 20px;border:1px solid #2B2820;border-radius:12px;background:#0C0B09;color:#e8e2d4;font:13px/1.45 Inter,-apple-system,system-ui,sans-serif;position:relative;min-height:420px}" +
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
    ".heatmap-content.dw-has-map{width:100%!important;max-width:none!important}#macro-body.dw-has-map>:not(#dw-view){max-width:min(964px,calc(80vw - 36px));margin-left:auto;margin-right:auto}" +
    "#dw-tabs .dw-tab.dw-ghost{border-style:dashed;margin-left:4px}#dm-desk-h{margin:22px auto 0;padding:10px 0 2px;border-top:1px solid #2B2820;font:700 12px/1.3 var(--font-mono,ui-monospace,monospace);color:#b5ad99;letter-spacing:.3px}" +
    ".dm-ix{display:flex;flex-wrap:wrap;gap:8px 22px;align-items:center;margin:4px 0 6px;padding:10px 12px;border:1px solid #2B2820;border-radius:8px;background:#12110C}.dm-ix-main{min-width:0;flex:1 1 260px}" +
    ".dm-ix-main small{display:block;font:700 10px/1.2 var(--font-mono,ui-monospace,monospace);letter-spacing:.7px;text-transform:uppercase;color:#8a836f}.dm-ix-main b{font-size:14.5px;overflow-wrap:anywhere}" +
    ".dm-ix-val{font:700 20px/1.2 var(--font-mono,ui-monospace,monospace)}.dm-ix-val i{font:400 11.5px/1 Inter,-apple-system,system-ui,sans-serif;color:#8a836f;font-style:normal}" +
    ".dm-ix-chg{display:flex;gap:14px;font:600 12.5px/1.2 var(--font-mono,ui-monospace,monospace)}.dm-ix-chg small{display:block;font:700 9.5px/1.2 var(--font-mono,ui-monospace,monospace);letter-spacing:.6px;text-transform:uppercase;color:#8a836f;margin-bottom:3px}" +
    ".dm-ix .dm-more{margin:0}.dm-short-head{margin:4px 0 8px}.dm-spark{display:inline-block;vertical-align:middle}#dm-idx-more{background:#12110C;border:1px solid #2B2820;border-radius:7px;color:#e8e2d4;padding:7px 8px;font-size:12px;max-width:min(360px,100%)}" +
    "a.dm-gauge{display:block;text-decoration:none;color:inherit}a.dm-gauge:hover{border-color:#F0B429}.dm-gauges{grid-template-columns:repeat(auto-fill,minmax(205px,1fr))}.dm-gauge b{font-size:17px;display:inline-block;margin-right:10px}" +
    ".dm-gauge em{display:block}.dm-gtag{display:block;font:700 9px/1.2 var(--font-mono,ui-monospace,monospace);letter-spacing:.6px;text-transform:uppercase;color:#6a6455;margin-bottom:5px}.dm-gauge[data-part=ecb] .dm-gtag{color:#b5ad99}.dm-gauge .dm-place{color:#8a836f;margin-top:2px}.dm-gauge .dm-place.dm-hot{color:#F0B429}#dw-view h3{margin-top:16px}" +
    ".dm-fam{border:1px solid #2B2820;border-radius:8px;margin:8px auto;background:#12110C;overflow:hidden}.dm-fam-h{display:flex;flex-wrap:wrap;gap:6px 12px;align-items:center;padding:9px 12px}.dm-fam-h b{overflow-wrap:anywhere}" +
    ".dm-fam-h .dm-more{margin:0 0 0 auto}.dm-fam .dm-x{border:0;border-top:1px solid #2B2820;border-radius:0}.dm-onmap{margin:0;padding:5px 8px}.dm-link{cursor:pointer;border-bottom:1px dotted #6a6455}.dm-link:hover{color:#F0B429}" +
    "table.dm-t tr.dm-total td{border-top:1px solid #3A3628;font-weight:700}table.dm-t tr[data-bank],table.dm-t tr[data-holder]{cursor:pointer}table.dm-t tr[data-bank]:hover td,table.dm-t tr[data-holder]:hover td{background:#17150E}" +
    ".dm-foldbar{margin:4px auto 8px}.dm-foldbar .dm-more{margin:0}#dm-fold-table[hidden],#dm-method[hidden]{display:none}.macro-item.dw-flash{outline:2px solid #F0B429;outline-offset:2px;transition:outline-color .3s}" +
    "@media (max-width:820px){#macro-body.dw-has-map>:not(#dw-view){max-width:none}#dw-view{padding:10px 9px 16px;border-radius:9px}.dm-ix-chg{gap:10px}.dm-gauges{grid-template-columns:repeat(2,minmax(0,1fr))}#dw-tabs .dw-tab.dw-ghost{margin-left:0}#dw-tabs{flex-wrap:nowrap;overflow-x:auto;-webkit-overflow-scrolling:touch;scrollbar-width:none}#dw-tabs .dw-tab{flex:0 0 auto;white-space:nowrap}#dw-tabs .dw-chips{display:none}.dm-ix-val{font-size:17px}}" +
    "@media (max-width:820px){#dw-tabs{padding:8px 10px;gap:6px 8px}#dw-tabs .dw-chips{margin-left:0;font-size:10.5px;gap:3px 10px}#dw-tabs .dw-long{display:none}#dw-tabs .dw-tab{padding:8px 10px}" +
    ".dm-tiles{grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}.dm-tile{padding:8px 9px}.dm-tile b{font-size:15px}#dw-view{padding:12px 10px 40px}.dm-boards,.dm-cols{grid-template-columns:minmax(0,1fr)}#dw-view .dm-sh-h h3{font-size:17px}#dm-find{min-width:0;flex:1}}";

  function mount(win, opt) {
    opt = opt || {};
    var doc0 = win.document;
    var content = opt.content || doc0.querySelector("#macro-modal .heatmap-content"), header = content && content.querySelector(".heatmap-header"), macroBody = doc0.getElementById("macro-body");
    if (!content) return null;
    if (!doc0.getElementById("dw-style")) { var st = doc0.createElement("style"); st.id = "dw-style"; st.textContent = CSS; doc0.head.appendChild(st); }
    var tabs = doc0.createElement("div"); tabs.id = "dw-tabs"; tabs.setAttribute("data-jh-chrome", "1");
    var host = doc0.createElement("div"); host.id = "dw-view";
    if (header && header.nextSibling) content.insertBefore(tabs, header.nextSibling); else content.insertBefore(tabs, content.firstChild);
    /* the map is the first thing inside his desk's own scroll box: one page, the map on top, his indexes under it */
    if (macroBody) macroBody.insertBefore(host, macroBody.firstChild); else content.appendChild(host);
    host.innerHTML = "<div id='dm-status' class='dm-dim'>Reading the desk's document…</div>" +
      "<div id='dm-bar'></div><div class='dm-mapwrap'><div id='dm-map-title'></div><div id='dm-idx'></div><div id='dm-map'></div><div id='dm-legend'></div><div id='dm-map-note'></div></div><div id='dm-sheet'></div><div id='dm-under'></div>" +
      "<div id='dm-glance' class='dm-tiles'></div>" +
      "<h2 id='dm-h-boards'>Pumping, holding steady, dumping</h2><div id='dm-boards'></div>" +
      "<h2 id='dm-h-short'>Dollar shortage</h2><div id='dm-short'></div>" +
      "<h2 id='dm-h-fred'>Every dollar index and series from FRED, on the map</h2><div id='dm-fred'></div>" +
      "<h2 id='dm-h-table'>Every country</h2><div class='dm-foldbar'><button type='button' class='dm-more' data-fold='table'></button></div><div id='dm-fold-table'><div id='dm-tools' class='dm-tools'></div><div id='dm-table'></div></div>" +
      "<h2 id='dm-h-method'>How it is measured, and where it is read</h2><div class='dm-foldbar'><button type='button' class='dm-more' data-fold='method'></button></div><div id='dm-method'></div>" +
      "<div id='dm-desk-h'></div><div id='dm-tip'></div>";
    var q = function (sel) { return host.querySelector(sel); };
    var saved = {};
    try { saved = JSON.parse(win.localStorage.getItem(STORE) || "{}") || {}; } catch (e) { saved = {}; }
    var params = new win.URLSearchParams(win.location.search || "");
    function pick(v, list, d) { return list.indexOf(v) >= 0 ? v : d; }
    var LAYER_KEYS = LAYERS.map(function (l) { return l[0]; }), SHORT_KEYS = SHORT_MODES.map(function (l) { return l[0]; }), WHO_KEYS = COT_WHO.map(function (l) { return l[0]; }), COTM_KEYS = COT_M.map(function (l) { return l[0]; });
    var S = {
      layer: pick(params.get("layer"), LAYER_KEYS, pick(saved.layer, LAYER_KEYS, "usd")), win: pick(params.get("w"), WINDOWS, saved.win || "1M"), smode: saved.smode === "state" ? "state" : "move",
      palette: saved.palette === "cb" ? "cb" : "rg", view: pick(saved.view, Object.keys(VIEWS), "world"), unit: saved.unit === "ccy" ? "ccy" : "country",
      idx: params.get("i") || saved.idx || "calc:dxy", short: pick(params.get("m"), SHORT_KEYS, pick(saved.short, SHORT_KEYS, "swaps")),
      fold: { table: !(saved.fold && saved.fold.table === false), method: !(saved.fold && saved.fold.method === false), short: !(saved.fold && saved.fold.short === false) }, ffold: {}, fsort: null, ssort: { swaps: null, holders: null },
      sort: null, find: "", region: "", sel: params.get("c") || null, range: "1Y", open: {},
      cotWho: pick(params.get("cw"), WHO_KEYS, pick(saved.cotWho, WHO_KEYS, "nc")), cotM: pick(params.get("cm"), COTM_KEYS, pick(saved.cotM, COTM_KEYS, "pct")), cotErr: false, cotBusy: false
    };
    S.sort = { key: "m" + S.win, dir: "desc" };
    var hidden = false;
    try { hidden = win.localStorage.getItem(MAP_STORE) === "hidden"; } catch (e2) { hidden = false; }
    if (params.get("view") === "map" || S.sel) hidden = false;
    var doc = null, world = null, by = {}, cby = {}, ccyDocs = {}, lastTop = 0;
    function ML() { return mlayer(S); }
    function fs() { return (doc && doc.fred && doc.fred.series) || {}; }
    function sh() { return (doc && doc.shortage) || {}; }
    function has(layer) { return layer === "idx" ? !!(doc && doc.fred && doc.baskets) : layer === "short" ? !!(sh().swaps || sh().holders) : true; }

    function save() { try { win.localStorage.setItem(STORE, JSON.stringify({ layer: S.layer, win: S.win, smode: S.smode, palette: S.palette, view: S.view, unit: S.unit, idx: S.idx, short: S.short, fold: S.fold, cotWho: S.cotWho, cotM: S.cotM })); } catch (e) {} }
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

    /* ---- one page: the map on top, his indexes under it.  The bar above both jumps between them */
    function searching() { var i = doc0.getElementById("macro-search-input"); return !!(i && i.value && i.value.trim().length >= 2); }
    function deskTop() { return macroBody ? macroBody.querySelector(".macro-cat") : null; }
    function drawTabs() {
      var chips = "", n = doc && doc.fred ? doc.fred.cards : 103;
      if (doc) {
        var b = ((doc.breadth || {}).usd || {})["1W"] || {}, g = (doc.gold || {}).spot || {}, dx = (doc.dollar || {}).dxy, st = (((doc.counts || {}).states || {}).usd || {}).currencies || {};
        chips = "<span>Against the dollar, one week: <b>" + (b.up || 0) + " up</b> · <b>" + (b.down || 0) + " down</b> · " + (b.flat || 0) + " flat</span>" +
          "<span><b>" + (st.pumping || 0) + "</b> pumping · <b>" + (st.dumping || 0) + "</b> dumping · <b>" + (st.steady || 0) + "</b> steady</span>" +
          (dx ? "<span>Dollar index <b>" + dx.last.toFixed(2) + "</b> " + pct((dx.chg || {})["1W"]) + " 1W</span>" : "") +
          "<span>Gold <b>$" + (isNum(g.last) ? group(g.last, 0) : "–") + "</b> " + pct((g.chg || {})["1M"]) + " 1M</span>";
      }
      tabs.innerHTML = "<button type='button' class='dw-tab' data-dwgo='map' title='Every currency against the dollar and against gold, the dollar indexes and the dollar shortage, on a map'>🌍 World map</button>" +
        "<button type='button' class='dw-tab' data-dwgo='short' title='Central-bank lending, the price of the dollar, official dollars, swap lines by central bank, Treasuries by country'>Dollar shortage</button>" +
        "<button type='button' class='dw-tab' data-dwgo='fred' title='Every series of your desk with its figures, and each index on the map'>FRED on the map</button>" +
        "<button type='button' class='dw-tab' data-dwgo='indexes' title='The DXY rebuilt from FRED and every FRED dollar index: your " + n + " cards'>💵 Dollar indexes ↓</button>" +
        "<button type='button' class='dw-tab dw-ghost' data-dwhide='1' title='The map takes the top of the page; this folds it away and brings it back'>" + (hidden ? "Show the map" : "Hide the map") + "</button>" +
        "<div class='dw-chips'>" + chips + "</div>";
      syncNav();
    }
    function syncNav() {
      var top = deskTop(), on = "map";
      if (hidden || searching()) on = "indexes";
      else if (top && macroBody && top.getBoundingClientRect().top - macroBody.getBoundingClientRect().top < 120) on = "indexes";
      Array.prototype.forEach.call(tabs.querySelectorAll("[data-dwgo]"), function (b) { b.classList.toggle("on", b.getAttribute("data-dwgo") === on); });
      tabs.setAttribute("data-at", on);
    }
    /* keep the map where it belongs: his desk rewrites its own box when a card is added, moved or searched for */
    function place() {
      if (!macroBody) return;
      var show = !hidden && !searching();
      if (host.hidden === show) host.hidden = !show;
      if (host.parentNode !== macroBody || macroBody.firstChild !== host) {
        macroBody.insertBefore(host, macroBody.firstChild);
        if (show && lastTop) macroBody.scrollTop = lastTop;
      }
      macroBody.classList.add("dw-has-map"); content.classList.add("dw-has-map");
      var dh = q("#dm-desk-h");
      if (dh && !dh.firstChild) dh.innerHTML = "<span>💵 Your Dollar indexes are right below: the cards, as you arranged them</span>";
    }
    function setHidden(v) {
      hidden = !!v;
      try { win.localStorage.setItem(MAP_STORE, hidden ? "hidden" : "shown"); } catch (e) {}
      place(); drawTabs();
      if (!hidden && macroBody) macroBody.scrollTop = 0;
    }
    function goDesk(smooth) { var el = deskTop(); if (el) bring(el, smooth); }
    function setView(v, smooth) {
      if (v === "indexes") { goDesk(smooth); return; }
      if (hidden) setHidden(false);
      if (v === "short") bring(q("#dm-h-short"), smooth); else if (v === "fred") bring(q("#dm-h-fred"), smooth);
      else if (macroBody) { if (macroBody.scrollTo && smooth !== false) macroBody.scrollTo({ top: 0, behavior: "smooth" }); else macroBody.scrollTop = 0; }
    }
    /* one of his cards, by the id the catalog gives it */
    function cardOf(sid) {
      if (!macroBody) return null;
      var want = [sid, "FRED:" + sid, "fred:" + sid], items = macroBody.querySelectorAll(".macro-item[data-symbol]"), i;
      for (i = 0; i < items.length; i++) if (want.indexOf(items[i].getAttribute("data-symbol")) >= 0) return items[i];
      return null;
    }
    function goCard(sid) {
      var el = cardOf(sid);
      if (!el) { goDesk(); return; }
      bring(el, true, 90);
      el.classList.add("dw-flash");
      win.setTimeout(function () { el.classList.remove("dw-flash"); }, 2600);
    }

    /* ---- the bar above the map */
    function bar() {
      var layers = LAYERS.filter(function (l) { return has(l[0]); }), main = S.layer === "usd" || S.layer === "gold";
      var h = "<div class='dm-row'><span class='dm-lbl'>Show on the map</span>" + seg("Layer", layers, S.layer, "layer") +
        (main ? "<span class='dm-lbl'>Colour by</span>" + seg("Colour", [["move", "The move"], ["state", "Pumping to dumping"]], S.smode, "smode") : "") + "</div>";
      if (S.layer === "idx") {
        var f = doc.fred, opts = "";
        f.families.forEach(function (fam) {
          opts += "<optgroup label='" + esc(fam.name) + "'>" + fam.ids.map(function (id) { var s = f.series[id] || {}; return "<option value='" + esc(id) + "'" + (id === S.idx ? " selected" : "") + ">" + esc(s.title || id) + "</option>"; }).join("") + "</optgroup>";
        });
        h += "<div class='dm-row'><span class='dm-lbl'>Index</span>" + seg("Index", MAIN_IDX.filter(function (x) { return f.series[x[0]]; }), S.idx, "idx") +
          "<span class='dm-lbl'>or any of the " + f.cards + "</span><select id='dm-idx-more' aria-label='Every dollar series of the desk'>" + opts + "</select></div>";
      }
      if (S.layer === "short") h += "<div class='dm-row'><span class='dm-lbl'>Measure</span>" + seg("Measure", SHORT_MODES.filter(function (m) { return m[0] === "holders" ? !!sh().holders : !!sh().swaps; }), S.short, "short") + "</div>";
      if (S.layer === "cot") h += "<div class='dm-row'><span class='dm-lbl'>Who</span>" + seg("Who", COT_WHO, S.cotWho, "cotwho") + "<span class='dm-lbl'>Measure</span>" + seg("Measure", COT_M, S.cotM, "cotm") + "</div>";
      var over = main ? S.smode === "move" : S.layer === "idx" && !byWeight(doc, S) && !!basketFor(doc, S.idx);
      h += "<div class='dm-row'>" + (over ? "<span class='dm-lbl'>Over</span>" + seg("Window", WINDOWS.map(function (w) { return [w, w, WINDOW_NAME[w]]; }), S.win, "win") : "") +
        "<span class='dm-lbl'>Look at</span>" + seg("View", Object.keys(VIEWS).map(function (k) { return [k, VIEWS[k][0]]; }), S.view, "view") +
        "<span class='dm-lbl'>Colours</span>" + seg("Colours", [["rg", "Red / green"], ["cb", "Orange / blue", "for red-green colour blindness"]], S.palette, "pal") + "</div>";
      q("#dm-bar").innerHTML = h;
    }
    function spark(values, w, h2, color) {
      var v = (values || []).filter(isNum), lo, hi, i, p = "";
      if (v.length < 2) return "";
      lo = Math.min.apply(null, v); hi = Math.max.apply(null, v);
      for (i = 0; i < v.length; i++) p += (i ? "L" : "M") + (1 + (w - 2) * i / (v.length - 1)).toFixed(1) + "," + (1 + (h2 - 2) * (hi === lo ? 0.5 : 1 - (v[i] - lo) / (hi - lo))).toFixed(1);
      return "<svg class='dm-spark' viewBox='0 0 " + w + " " + h2 + "' width='" + w + "' height='" + h2 + "' aria-hidden='true'><path d='" + p + "' fill='none' stroke='" + (color || INK.usd) + "' stroke-width='1.5' stroke-linejoin='round'/></svg>";
    }
    /* ---- what the chosen index reads, or how the shortage stands: above the map */
    function idxHead() {
      var el = q("#dm-idx"), t = function (small, big, em) { return "<div class='dm-tile'><small>" + small + "</small><b>" + big + "</b><em>" + em + "</em></div>"; };
      if (S.layer === "idx") {
        var s = fs()[S.idx], bk = basketFor(doc, S.idx);
        if (!s) { el.innerHTML = ""; return; }
        el.innerHTML = "<div class='dm-ix' data-ix='" + esc(S.idx) + "'><div class='dm-ix-main'><small>" + esc(S.idx.replace(/^flows:ecb-dollar\//, "")) + (s.ended ? " · ended" : "") + "</small><b>" + esc(s.title) + "</b></div>" +
          (s.missing ? "<span class='dm-dim'>not read this run</span>" : "<span class='dm-ix-val'>" + fmtQuote(s.last) + " <i>" + esc(s.unit || "") + " · " + esc(day(s.date)) + "</i></span>" +
            "<span class='dm-ix-chg'>" + ["W", "M", "Q", "Y"].map(function (k) { return "<span data-h='" + k + "'><small>" + HNAME[k] + "</small>" + pct((s.chg || {})[k]) + "</span>"; }).join("") + "</span>" + spark(s.spark, 150, 34)) +
          "<button type='button' class='dm-more' data-card='" + esc(S.idx) + "'>Its card on your desk ↓</button></div>" +
          "<p class='dm-fine'>" + esc(bk ? bk.long + "." + (bk.source ? " Weights: " + bk.source + "." : "") : (NO_BASKET[s.no_basket] || "This series has no basket of currencies to draw.")) +
          " The reading and its changes are the card's own figures, from FRED through the site's warehouse.</p>";
        return;
      }
      if (S.layer === "short") {
        var sw = sh().swaps, ho = sh().holders, g = ((sh().gauges || {}).measures) || {}, h = "";
        if (S.short === "holders" && ho) {
          var rows = (ho.rows || []).filter(function (x) { return isNum(x.pct_12m); }).slice().sort(function (a, b) { return a.pct_12m - b.pct_12m; }), lo = rows[0], hi = rows[rows.length - 1];
          h = t("All foreign holders, " + esc(ho.as_of), "$" + group(ho.total.bn, 0) + " bn", "12 months " + bnChange(ho.total.chg_12m) + " · 3 months " + bnChange(ho.total.chg_3m)) +
            (lo ? t("Largest fall over 12 months", esc(lo.name) + " " + pct(lo.pct_12m, 1), "$" + group(lo.bn, 0) + " bn held · " + bnChange(lo.chg_12m)) : "") +
            (hi && hi !== lo ? t("Largest rise over 12 months", esc(hi.name) + " " + pct(hi.pct_12m, 1), "$" + group(hi.bn, 0) + " bn held · " + bnChange(hi.chg_12m)) : "") +
            (g.FED_CUSTODY_UST ? t("In custody at the Fed for central banks", gfmt("usd_bn", g.FED_CUSTODY_UST.value), "12 months " + gfmt("usd_bn", (g.FED_CUSTODY_UST.change || {})["12m"], true) + " · " + esc(day(g.FED_CUSTODY_UST.date))) : "");
        } else if (sw) {
          var live = (sw.banks || []).filter(function (b) { return b.now > 0; }), top = (sw.banks || []).slice().sort(function (a, b) { return b.peak.usd - a.peak.usd; })[0], fsw = g.FED_SWAPS;
          h = t("Drawn on the Fed's swap lines now", fmtUsd(sw.now), live.length ? live.map(function (b) { return esc(b.short) + " " + fmtUsd(b.now); }).join(" · ") : "no central bank has dollars drawn") +
            (fsw ? t("The Fed's own balance sheet", gfmt("usd_bn", fsw.value), esc(day(fsw.date)) + " · record " + gfmt("usd_bn", fsw.high[0]) + " on " + esc(day(fsw.high[1]))) : "") +
            (top ? t("Largest book since 2010", esc(top.short) + " " + fmtUsd(top.peak.usd), "on " + esc(day(top.peak.date)) + " · the list of operations begins in May 2010") : "") +
            t("Operations", group(sw.operations, 0), "from " + esc(day(sw.from)) + " to " + esc(day(sw.as_of)) + " · " + (sw.banks || []).length + " central banks have drawn");
        }
        el.innerHTML = h ? "<div class='dm-tiles dm-short-head'>" + h + "</div>" : "";
        return;
      }
      if (S.layer === "cot") {
        var K = doc.cot, wl = cotWho(S.cotWho), bet = K && K.dollar ? (S.cotWho === "lf" ? K.dollar.fast_now : S.cotWho === "nc" ? K.dollar.spec_now : null) : null, list, hiC, loC;
        if (!K) { el.innerHTML = "<p class='dm-fine' id='dm-cot-wait'>" + (S.cotErr ? "The COT desk's document could not be read just now; the other layers are unaffected." : "Reading the COT desk's document…") + "</p>"; return; }
        list = Object.keys(K.rows).map(function (ccy) { return { ccy: ccy, m: K.rows[ccy], g: K.rows[ccy].g[S.cotWho] }; }).filter(function (x) { return x.g && isNum(x.g.pct); }).sort(function (a, b) { return b.g.pct - a.g.pct; });
        hiC = list[0]; loC = list[list.length - 1];
        el.innerHTML = "<div class='dm-tiles dm-cot-head'>" +
          t("The CFTC's report", "Positions of " + esc(day(K.date)), (K.due ? "the next is due " + esc(day(K.due)) + " · " : "") + K.n + " currency futures, from your COT desk") +
          (bet && isNum(bet.usd) ? t("The dollar bet, " + esc(wl[1].toLowerCase()), fmtUsd(Math.abs(bet.usd)) + (bet.usd >= 0 ? " long the dollar" : " short the dollar"),
            (bet.p && isNum(bet.p["3y"]) ? "higher than " + bet.p["3y"].toFixed(0) + "% of the last three years · " : "") + "eight currencies turned over, plus the dollar index") : "") +
          (hiC ? t("Most long, " + esc(wl[1].toLowerCase()), esc(hiC.m.name) + " " + pct(hiC.g.pct, 0), "net " + group(Math.abs(hiC.g.net), 0) + " contracts " + (hiC.g.net >= 0 ? "long" : "short") + (hiC.g.p && isNum(hiC.g.p["3y"]) ? " · three-year rank " + hiC.g.p["3y"].toFixed(0) : "")) : "") +
          (loC && loC !== hiC ? t("Most short, " + esc(wl[1].toLowerCase()), esc(loC.m.name) + " " + pct(loC.g.pct, 0), "net " + group(Math.abs(loC.g.net), 0) + " contracts " + (loC.g.net >= 0 ? "long" : "short") + (loC.g.p && isNum(loC.g.p["3y"]) ? " · three-year rank " + loC.g.p["3y"].toFixed(0) : "")) : "") +
          "</div>";
        return;
      }
      el.innerHTML = "";
    }
    /* ---- what the chosen index is made of: under the map */
    function under() {
      var el = q("#dm-under");
      if (S.layer === "cot") {
        var K = doc.cot, wl = cotWho(S.cotWho);
        if (!K) { el.innerHTML = ""; return; }
        el.innerHTML = "<h3>Every currency future in the report: " + esc(wl[1].toLowerCase()) + " <a class='dm-link' href='/cot-extremes.html' target='_blank' rel='noopener'>Open the COT desk ↗</a></h3>" +
          "<div class='dm-x'><table class='dm-t' id='dm-cot'><thead><tr><th class='l'>Future</th><th class='l'>Drawn on</th><th title='long minus short contracts'>Net contracts</th><th title='net position as a share of all open contracts'>% of open interest</th>" +
          "<th title='the net position ranked against its own last three years: 0 lowest, 100 highest'>3-year rank</th><th title='change in net position, points of open interest'>1 week</th><th>4 weeks</th><th>13 weeks</th><th title='net position at the price on the report date'>In dollars</th><th class='l'>Last changed sides</th></tr></thead><tbody>" +
          Object.keys(K.rows).map(function (ccy) { return { ccy: ccy, m: K.rows[ccy], g: K.rows[ccy].g[S.cotWho] }; }).filter(function (x) { return x.g; }).sort(function (a, b) { return (isNum(b.g.pct) ? b.g.pct : -1e9) - (isNum(a.g.pct) ? a.g.pct : -1e9); }).map(function (x) {
            var g = x.g, home = COT_HOME[x.ccy], rk = g.p ? g.p["3y"] : null, f = g.flip;
            return "<tr data-cot='" + esc(x.ccy) + "' data-iso='" + esc(home || "") + "'><td class='l'><b>" + esc(x.m.name) + "</b> <span class='dm-dim'>" + esc(x.m.t || "") + "</span></td><td class='l dm-dim'>" + esc(x.ccy === "EUR" ? "the euro area" : x.ccy === "USD" ? "the United States" : (cby[home] || {}).name || x.ccy) + "</td>" +
              "<td>" + (isNum(g.net) ? "<span style='color:" + colour(g.net) + "'>" + sg(g.net) + group(Math.abs(g.net), 0) + "</span>" : "–") + "</td><td>" + pct(g.pct, 1) + "</td><td>" + (isNum(rk) ? rk.toFixed(0) : "<span class='dm-dim'>–</span>") + "</td>" +
              [g.d1_pct, g.d4_pct, g.d13_pct].map(function (v) { return "<td>" + (isNum(v) ? "<span style='color:" + colour(v) + "'>" + sign(v, 1) + "</span>" : "<span class='dm-dim'>–</span>") + "</td>"; }).join("") +
              "<td>" + (isNum(g.usd) ? "<span style='color:" + colour(g.usd) + "'>" + (g.usd < 0 ? "−" : "+") + fmtUsd(Math.abs(g.usd)) + "</span>" : "<span class='dm-dim'>–</span>") + "</td>" +
              "<td class='l dm-dim'>" + (f && f.date ? "to " + esc(f.to) + " on " + esc(day(f.date)) : "–") + "</td></tr>";
          }).join("") + "</tbody></table></div><p class='dm-fine'>" + esc(wl[1]) + ": " + esc(wl[2]) + ". A plus is a net bet on that currency rising against the dollar; for the US Dollar Index, on the dollar itself. " +
          "The figures are the COT desk's own, from the CFTC's weekly report; they describe positions, they are not a forecast.</p>";
        return;
      }
      if (S.layer !== "idx" || !doc.fred) { el.innerHTML = ""; return; }
      var bk = basketFor(doc, S.idx), s = fs()[S.idx];
      if (!bk) { el.innerHTML = ""; return; }
      var c = contrib(bk, by, S.win), weigh = byWeight(doc, S), h = "<h3>" + esc(bk.name) + ": what it is made of" + (bk.as_of ? " · weights of " + esc(day(bk.as_of)) : "") + "</h3>" +
        "<div class='dm-x'><table class='dm-t' id='dm-members'><thead><tr><th class='l'>Currency</th><th class='l'>Drawn on</th><th>Weight</th>" + ["1W", "1M", "3M", "1Y"].map(function (w) { return "<th title='against the dollar, " + esc(WINDOW_NAME[w]) + "'>" + w + "</th>"; }).join("") +
        "<th>State</th>" + (weigh ? "" : "<th title='its weight times its move, the other way: a currency that falls against the dollar lifts the index'>Adds to the index, " + S.win + "</th>") + "</tr></thead><tbody>";
      c.rows.forEach(function (x) {
        var u = x.row && x.row.usd, who = x.iso.map(function (i) { return cby[i] ? cby[i].name : i; });
        h += "<tr data-ccy='" + esc(x.ccy) + "'><td class='l'>" + esc(x.name) + " <span class='dm-dim'>" + esc(x.ccy) + "</span></td><td class='l dm-dim'>" + esc(who.length > 2 ? who.length + " countries" : who.join(", ")) + "</td><td>" + (x.w == null ? "<span class='dm-dim'>–</span>" : fmtW(x.w)) + "</td>" +
          ["1W", "1M", "3M", "1Y"].map(function (w) { return "<td>" + pct(u ? (u.chg || {})[w] : null) + "</td>"; }).join("") + "<td>" + badge(u) + "</td>" + (weigh ? "" : "<td>" + (x.part == null ? "<span class='dm-dim'>–</span>" : pct(x.part)) + "</td>") + "</tr>";
      });
      h += "</tbody></table></div>";
      var card = s && CARD_WIN[S.win] ? (s.chg || {})[CARD_WIN[S.win]] : null;
      if (!weigh) h += "<p class='dm-fine' id='dm-members-sum'>" + (c.total != null ? "Weight by weight, the members' moves come to " + fmtPct(c.total) + " for the dollar over " + WINDOW_NAME[S.win] + ", on the bank's closes of " + esc(day((doc.as_of || {}).currencies)) + ". " : "") +
        (isNum(card) && s ? "The index itself, on FRED, moved " + fmtPct(card) + " over " + HNAME[CARD_WIN[S.win]] + " to " + esc(day(s.date)) + ": the two end on different days, and the index compounds its weights. " : "") + "Click a currency for its sheet.</p>";
      else h += "<p class='dm-fine'>" + esc(s && s.ended ? "This series ended " + day(s.date) + "; its members are coloured by weight where the weights are known, and the moves in the table are today's." : "") + "</p>";
      el.innerHTML = h;
    }

    /* ---- the map */
    function drawMap() {
      var mapEl = q("#dm-map"), title = layerTitle(S, doc), wide = S.layer === "idx" || S.layer === "short" || S.layer === "cot";
      q("#dm-map-title").innerHTML = "<b>" + esc(title) + "</b>";
      if (!world) { mapEl.innerHTML = "<div class='dm-dim'>Reading the outlines…</div>"; return; }
      if (!world.paths) { mapEl.innerHTML = "<div class='dm-dim'>The map's outlines could not be read; every figure is in the tables below.</div>"; return; }
      var vb = VIEWS[S.view][1], k = 960 / vb[2], h = "", labels = [], iso, c, val, n = 0;
      h += "<svg viewBox='" + vb.join(" ") + "' role='img' aria-label='" + esc(title) + "' preserveAspectRatio='xMidYMid meet'><rect x='0' y='0' width='960' height='415' fill='" + INK.sea + "'/>";
      for (iso in world.paths) {
        c = cby[iso];
        val = valueOf(c, rowOf(c, by), S, doc);
        if (val.t != null && val.kind !== "line") n++;
        h += "<path d='" + world.paths[iso] + "' data-iso='" + iso + "' class='dm-land" + (c && rowOf(c, by) ? " has" : "") + (S.sel === iso ? " sel" : "") + (val.member || val.kind === "seq" || val.kind === "line" ? " in" : "") + "' fill='" +
          ((c && c.why_blank && !val.off && !(wide && val.t != null)) || val.monthlyOnly ? "url(#dm-hatch)" : fill(val, S.palette)) + "' stroke='" + INK.edge + "' stroke-width='" + (0.5 / k).toFixed(3) + "'/>";
        if (c && val.text && (S.smode === "move" || wide) && !(val.one && val.one !== iso) && world.centroids && world.centroids[iso]) labels.push({ x: world.centroids[iso][0], y: world.centroids[iso][1], text: val.text, iso: iso, w: Math.abs(val.t == null ? 0 : val.t) });
      }
      (doc.countries || []).forEach(function (c2) {
        if (world.paths[c2.iso3] || !c2.dot) return;
        var val2 = valueOf(c2, rowOf(c2, by), S, doc), p = project(c2.dot[0], c2.dot[1]);
        if (wide && val2.off) return;                                                             // a dot that is not part of the picture would only be noise
        if (val2.t != null && val2.kind !== "line") n++;
        h += "<circle cx='" + p[0].toFixed(1) + "' cy='" + p[1].toFixed(1) + "' r='" + (4.2 / Math.sqrt(k)).toFixed(2) + "' data-iso='" + c2.iso3 + "' class='dm-land has" + (S.sel === c2.iso3 ? " sel" : "") + (wide ? " in" : "") + "' fill='" + fill(val2, S.palette) +
          "' stroke='" + INK.txt + "' stroke-width='" + (0.8 / k).toFixed(3) + "'/>";
      });
      h += "<defs><pattern id='dm-hatch' width='3' height='3' patternUnits='userSpaceOnUse' patternTransform='rotate(45)'><rect width='3' height='3' fill='" + PALETTES[S.palette].none + "'/><line x1='0' y1='0' x2='0' y2='3' stroke='" + INK.dim + "' stroke-width='0.8'/></pattern></defs>";
      var fs2 = 9.5 / k, placed = [];
      labels.sort(function (a, b) { return b.w - a.w; }).forEach(function (L) {            // the largest are labelled first; a label that would sit on another is left to the pointer
        if (L.x < vb[0] || L.x > vb[0] + vb[2] || L.y < vb[1] || L.y > vb[1] + vb[3]) return;
        var w = L.text.length * fs2 * 0.56, box = [L.x - w / 2, L.y - fs2 * 0.6, L.x + w / 2, L.y + fs2 * 0.6], i;
        for (i = 0; i < placed.length; i++) if (box[0] < placed[i][2] && box[2] > placed[i][0] && box[1] < placed[i][3] && box[3] > placed[i][1]) return;
        placed.push(box);
        h += "<text x='" + L.x.toFixed(1) + "' y='" + (L.y + fs2 * 0.35).toFixed(1) + "' font-size='" + fs2.toFixed(2) + "' text-anchor='middle' class='dm-map-lbl' data-iso='" + L.iso + "'>" + esc(L.text) + "</text>";
      });
      h += "</svg>";
      mapEl.innerHTML = h;
      mapEl.setAttribute("data-coloured", n); mapEl.setAttribute("data-maplayer", S.layer);
      var sw0 = sh().swaps, said = n + " countries coloured";
      if (S.layer === "short" && S.short !== "holders" && sw0) said = S.short === "peak" ? (sw0.banks || []).length + " central banks have drawn since 2010" : sw0.drawing + (sw0.drawing === 1 ? " central bank has" : " central banks have") + " dollars drawn";
      else if (S.layer === "short") said = n + " countries Treasury lists by name";
      else if (S.layer === "idx") said = n + " countries in it";
      else if (S.layer === "cot") said = doc.cot ? n + " countries, by " + doc.cot.n + " currency futures" : (S.cotErr ? "the COT desk's document could not be read" : "reading the COT desk's document");
      q("#dm-map-title").innerHTML = "<b>" + esc(title) + "</b><span class='dm-dim'> · " + said + " · click a country for its sheet</span>";
      q("#dm-legend").innerHTML = legendStops(S, doc).map(function (st) { return "<span><i style='background:" + fill(st, S.palette) + "'></i>" + esc(st.label) + "</span>"; }).join("") +
        (wide ? "<span><i style='background:" + PALETTES[S.palette].none + "'></i>" + (S.layer === "idx" ? "not in it" : S.layer === "cot" ? "no future on its currency in the report" : S.short === "holders" ? "not listed by Treasury" : "no swap operation since 2010") + "</span>" :
          "<span><i style='background:repeating-linear-gradient(45deg," + PALETTES[S.palette].none + " 0 2px," + INK.dim + " 2px 3px)'></i>no quote in the warehouse (" + (doc.counts || {}).countries_blank + ")</span>");
      var note;
      if (S.layer === "idx") note = byWeight(doc, S) ? "The deeper the colour, the larger the currency's weight in the index." : "A minus is that currency falling against the dollar, which lifts the index by its weight. Countries that share a currency share its colour.";
      else if (S.layer === "short") note = S.short === "holders" ? ((sh().holders || {}).note || "") : ((sh().swaps || {}).note || "");
      else if (S.layer === "cot") note = "Net position is long minus short contracts; as a share of open interest it can be compared across currencies. A plus is a net bet on the currency rising against the dollar; the United States is drawn by the US Dollar Index future, " +
        "where a plus is a bet on the dollar. Countries that share a currency share its colour, and the figure is written once. From the CFTC's weekly Commitments of Traders report, as your COT desk reads it: positions, not a forecast.";
      else note = (S.layer === "gold" ? "A plus is the currency gaining on gold; gold priced in that currency moves the other way. The United States is the dollar itself against gold." :
        "A plus is the currency gaining on the dollar. The United States and the countries that use the dollar are drawn by the dollar index, rebuilt from six pairs: a plus there is the dollar gaining.") + " Countries that share a currency share its colour.";
      var mo = !wide && doc.monthly && doc.monthly.drawn && doc.monthly.drawn.length ? doc.monthly.drawn : null;
      if (mo) note += " " + mo.length + " currencies have no daily quote and are read from the BIS's month-ends, each at its own last month: " +
        mo.map(function (x) { return (cby[x.countries[0]] ? cby[x.countries[0]].name : x.ccy) + " (" + monthOf(x.period) + ")"; }).join(", ") + ". They have no day and no week.";
      q("#dm-map-note").textContent = note;
    }
    function tipHtml(c) {
      if (!c) return "";
      var row = rowOf(c, by), v = valueOf(c, row, S, doc), h = "<b>" + esc(c.name) + "</b> <span>" + esc(c.ccy_name || c.ccy) + " · " + esc(c.ccy) + "</span>";
      if (S.layer === "idx" || S.layer === "short" || S.layer === "cot") {
        h += "<div class='dm-tip-main'>" + (v.text ? esc(v.text) + " " : "") + "<span>" + esc(v.note || "") + "</span></div>";
        dollarFacts(doc, c).slice(0, 3).forEach(function (f) { h += "<div><span>" + esc(f.small) + "</span> " + esc(f.big) + "</div>"; });
        return h;
      }
      if (!row) return h + "<div><span>" + esc(c.why_blank || "nothing held") + "</span></div>";
      h += "<div class='dm-tip-main'>" + (v.text ? esc(v.text) + " <span>" + esc(v.note || "") + "</span>" : "<span>" + esc(v.note || "") + "</span>") + "</div>";
      if (HOW[c.how]) h += "<div><span>" + esc(c.note || (c.name + " " + (c.how === "uses" ? "uses the " + (c.ccy_name || c.ccy).toLowerCase() : "is " + HOW[c.how]))) + "</span></div>";
      if (!row.is_dollar) h += "<div>" + fmtQuote(row.per_usd) + " <span>for one dollar · " + (row.monthly ? "the BIS's month-end of " + esc(monthOf(row.period)) + ", monthly prints only" : esc(day(row.date))) + "</span></div>";
      ["usd", "gold"].forEach(function (L) {
        var m = row[L]; if (!m) return;
        h += "<div><span>" + (L === "usd" ? (row.is_dollar ? "Dollar index" : "Dollar") : "Gold") + "</span> 1W " + fmtPct((m.chg || {})["1W"], 1) + " · 1M " + fmtPct((m.chg || {})["1M"], 1) + " · 3M " + fmtPct((m.chg || {})["3M"], 1) + " · <b>" + esc(m.state ? PLAIN[m.state] : "not rated") + "</b></div>";
      });
      return h;
    }

    /* ---- tiles */
    function glance() {
      var g = (doc.gold || {}).spot || {}, dx = (doc.dollar || {}).dxy, b = ((doc.breadth || {})[ML()] || {})[S.win] || {}, st = (((doc.counts || {}).states || {})[ML()] || {}).currencies || {}, all = (doc.dollar || {}).against_all || {};
      var have = (doc.currencies || []).filter(function (r) { return r[ML()] && isNum((r[ML()].chg || {})[S.win]) && !(ML() === "usd" && r.is_dollar) && !(r.usd && r.usd.fixed && ML() === "usd") && !r.monthly; });
      have.sort(function (a, x) { return x[ML()].chg[S.win] - a[ML()].chg[S.win]; });
      var top = have[0], bot = have[have.length - 1];
      var t = function (small, big, em) { return "<div class='dm-tile'><small>" + small + "</small><b>" + big + "</b><em>" + em + "</em></div>"; };
      q("#dm-glance").innerHTML =
        t("The dollar index", dx ? dx.last.toFixed(2) : "–", dx ? "1W " + pct((dx.chg || {})["1W"]) + " · 1M " + pct((dx.chg || {})["1M"]) + " · " + esc(dx.state ? PLAIN[dx.state] : "not rated") + " · against the median currency " + pct(all[S.win]) + " " + S.win : esc((doc.dollar || {}).dxy_missing || "")) +
        t("Gold, dollars an ounce", isNum(g.last) ? "$" + group(g.last, 0) : "–", "1W " + pct((g.chg || {})["1W"]) + " · 1M " + pct((g.chg || {})["1M"]) + " · 1Y " + pct((g.chg || {})["1Y"]) + " · " + esc(g.state ? PLAIN[g.state] : "")) +
        t("Currencies " + LAYER_WORD[ML()] + ", " + S.win, "<span style='color:" + PALETTES[S.palette].up + "'>" + (b.up || 0) + " up</span> · <span style='color:" + PALETTES[S.palette].dn + "'>" + (b.down || 0) + " down</span>", (b.flat || 0) + " flat of " + (b.n || 0) + " · the median moved " + pct(b.median)) +
        t("By the rule, " + LAYER_WORD[ML()], (st.pumping || 0) + " pumping · " + (st.dumping || 0) + " dumping", (st.steady || 0) + " holding steady · " + (st.rising || 0) + " rising · " + (st.falling || 0) + " falling · " + (st.mixed || 0) + " mixed") +
        (top ? t("Strongest, " + S.win, esc(top.ccy) + " " + pct(top[ML()].chg[S.win]), esc(top.name)) : "") + (bot && bot !== top ? t("Weakest, " + S.win, esc(bot.ccy) + " " + pct(bot[ML()].chg[S.win]), esc(bot.name)) : "");
    }

    /* ---- pumping, holding steady, dumping */
    function boardList(key, title, rows) {
      var openAll = !!S.open[key], show = openAll ? rows : rows.slice(0, 5), tone = { pumping: 1, steady: 0, dumping: -1 }[key];
      var h = "<div class='dm-board' data-board='" + key + "'><h3><span class='dm-badge' style='background:" + fill({ t: tone, kind: "state", state: key === "steady" ? "STEADY" : null }, S.palette) + "'>" + title + "</span><span class='dm-n'>" + rows.length + (rows.length === 1 ? " currency" : " currencies") + "</span></h3>";
      if (!rows.length) h += "<div class='dm-dim'>None today.</div>";
      show.forEach(function (r) {
        var m = r[ML()], who = (r.countries || []).map(function (i) { return cby[i] ? cby[i].name : i; });
        h += "<div class='dm-item' data-ccy='" + esc(r.ccy) + "'><b>" + esc(r.name) + " <span class='dm-dim'>" + esc(r.ccy) + "</span></b><span>1M " + pct((m.chg || {})["1M"], 1) + "</span><span>3M " + pct((m.chg || {})["3M"], 1) + "</span>" +
          "<small>" + esc(who.length > 3 ? who.slice(0, 3).join(", ") + " and " + (who.length - 3) + " more" : who.join(", ")) + (r.monthly ? " · monthly, to the end of " + esc(monthOf(r.period)) + " (BIS)" : "") + (m.fixed ? " · " + esc(m.why) : "") + (m.record ? " · at a record " + m.record + " in the bank's history" : "") + "</small></div>";
      });
      if (rows.length > 5) h += "<button type='button' class='dm-more' data-open='" + key + "'>" + (openAll ? "Show the first 5" : "Show all " + rows.length) + "</button>";
      return h + "</div>";
    }
    function drawBoards() {
      var b = boards(doc, by, ML());
      q("#dm-h-boards").textContent = "Pumping, holding steady, dumping · " + LAYER_WORD[ML()];
      q("#dm-boards").innerHTML = "<div class='dm-boards'>" + boardList("pumping", "Pumping", b.pumping) + boardList("steady", "Holding steady", b.steady) + boardList("dumping", "Dumping", b.dumping) + "</div>" +
        "<p class='dm-fine'>In between: " + b.rising.length + " rising, " + b.falling.length + " falling, " + b.mixed.length + " mixed (all in the table below). " + esc(((doc.rules || {})[ML() === "gold" ? "gold_bands" : "pumping"]) || "") + " " + esc((doc.rules || {}).steady || "") + "</p>";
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
          if (c.k === "name") return "<td class='l'>" + esc(x.name) + (x.c && x.c.why_blank ? " <span class='dm-dim' title='" + esc(x.c.why_blank) + "'>· no quote</span>" : "") +
            (x.row && x.row.monthly ? " <span class='dm-dim dm-monthly' title='No daily quote in any price bank: read from the BIS, month-end to month-end'>· monthly, " + esc(monthOf(x.row.period)) + "</span>" : "") + "</td>";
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
        /* Hand the chart to the Value / % chg / YoY % switch: the lines on one union of dates. A line drawn as a move
           from its first day (unit %) goes over as an index of 100 at that day, so its % change is the currency's own. */
        try {
          var seen = {}, xs = [];
          lines.forEach(function (ln) { ln.d.forEach(function (d) { if (!seen[d]) { seen[d] = 1; xs.push(d); } }); });
          xs.sort();
          if (xs.length >= 6) (win.__jhcmQ = win.__jhcmQ || []).push([box, { svg: svg, x: xs, series: lines.map(function (ln) {
            var m = {}; ln.d.forEach(function (d, k) { if (isNum(ln.v[k])) m[d] = unit === "%" ? 100 + ln.v[k] : ln.v[k]; });
            return xs.map(function (d) { return d in m ? m[d] : null; });
          }), names: lines.map(function (ln) { return ln.n; }), colors: lines.map(function (ln) { return ln.c; }) }]);
        } catch (e) {}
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
        "<b>" + fmtQuote(row.per_usd) + "</b> for one dollar · one unit is <b>$" + fmtQuote(row.usd_per) + "</b> <span class='dm-dim'>(" + (row.monthly ? "the BIS's month-end of " + esc(monthOf(row.period)) : "the bank's " + esc(row.pair)) + ")</span>") +
        (g && isNum(g.px) ? " · gold is <b>" + fmtQuote(g.px) + "</b> an ounce in it" : "") + " · " + esc(day(row.date)) + "</p>";
      h += "<p class='dm-who'>" + (who.length > 1 ? "<b>" + who.length + " countries are drawn by it:</b> " : "<b>Country:</b> ") + esc(who.join(", ")) + (c.note ? " · " + esc(c.note) : "") + (row.quoted_as ? " · " + esc(row.quoted_as) : "") + "</p>";
      h += "<div class='dm-x'><table class='dm-t dm-win'><thead><tr><th class='l'></th>" + WINDOWS.map(function (w) { return "<th title='" + esc(WINDOW_NAME[w]) + "'>" + w + "</th>"; }).join("") + "<th>State</th></tr></thead><tbody>" +
        (u ? "<tr><td class='l'>" + (row.is_dollar ? "The dollar index" : "Against the dollar") + "</td>" + WINDOWS.map(function (w) { return "<td>" + pct((u.chg || {})[w]) + "</td>"; }).join("") + "<td>" + badge(u) + "</td></tr>" : "") +
        (g ? "<tr><td class='l'>Against gold</td>" + WINDOWS.map(function (w) { return "<td>" + pct((g.chg || {})[w]) + "</td>"; }).join("") + "<td>" + badge(g) + "</td></tr>" +
          "<tr><td class='l dm-dim'>Gold priced in it</td>" + WINDOWS.map(function (w) { return "<td>" + pct(goldIn((g.chg || {})[w])) + "</td>"; }).join("") + "<td></td></tr>" : "") + "</tbody></table></div>";
      var tile = function (small, big, em) { return "<div class='dm-tile'><small>" + small + "</small><b>" + big + "</b><em>" + em + "</em></div>"; };
      h += "<div class='dm-tiles' style='margin-top:12px'>";
      if (row.monthly) h += "<div class='dm-tile dm-monthly-tile'><small>Monthly, from the BIS</small><b>End of " + esc(monthOf(row.period)) + "</b><em>No price bank quotes it by the day. The BIS publishes its rate at each month's end, here " +
        (row.lag_months === 1 ? "one month" : row.lag_months + " months") + " behind; every move is month-end to month-end, and there is no day and no week.</em></div>";
      if (u) h += tile(row.is_dollar ? "The dollar index, by the rule" : "Against the dollar, by the rule", badge(u), esc(u.why || "")) ;
      if (g) h += tile("Against gold, by the rule", badge(g), esc(g.why || ""));
      if (u && isNum(u.pos52)) h += tile("Its last year, against the dollar", Math.round(u.pos52) + " of 100", pct(u.from_high) + " from the high · " + pct(u.from_low) + " from the low · the whole range " + (isNum(u.width52) ? u.width52.toFixed(1) + "%" : "–"));
      if (u && isNum(u.sigma)) h += tile("An ordinary day", "±" + u.sigma.toFixed(2) + "%", "the last session was " + (isNum(u.z1d) ? Math.abs(u.z1d).toFixed(1) + " of those" : "–") + (u.big_day ? " · largest day of the year " + fmtPct(u.big_day[1]) + " on " + esc(day(u.big_day[0])) : ""));
      if (u && u.record) h += tile("A record", "Record " + u.record, "the " + (u.record === "low" ? "lowest" : "highest") + " close against the dollar the bank holds, since " + esc(day(row.history_from)));
      if (row.bad_prints_dropped) h += tile("Bad prints left out", String(row.bad_prints_dropped.length), esc(row.bad_prints_dropped.slice(-4).map(day).join(", ")) + ": a jump the next close took back");
      if (row.held_back) h += tile("Its last close is held back", fmtPct(row.held_back[1]), "on " + esc(day(row.held_back[0])) + ": this quote has printed badly before, so the jump waits for the next close to confirm it");
      dollarFacts(doc, c).forEach(function (f) { h += "<div class='dm-tile dm-fact'" + (f.card ? " data-card='" + esc(f.card) + "' style='cursor:pointer' title='Jump to its card on your desk'" : "") + "><small>" + esc(f.small) + "</small><b>" + esc(f.big) + "</b><em>" + esc(f.em) + "</em></div>"; });
      h += "</div><div id='dm-sheet-more'></div>";
      el.innerHTML = h;
      more(row);
    }
    function more(row) {
      var m = q("#dm-sheet-more"), cd = ccyDocs[row.ccy];
      if (!m) return;
      if (!cd) { m.innerHTML = "<p class='dm-dim'>Reading its history…</p>"; return; }
      if (cd.failed) { m.innerHTML = "<p class='dm-dim'>Its own document could not be read; the figures above are from the desk's document.</p>"; return; }
      var hist = (S.range === "ALL" || cd.monthly_only) ? cd.monthly : cd.daily, x = cut(hist || {}, S.range), per = x.usd.map(function (v) { return isNum(v) && v ? 1 / v : null; }), gpx = x.oz.map(function (v) { return isNum(v) && v ? 1e6 / v : null; });
      var h = "<div class='dm-row' style='margin-top:14px'><span class='dm-lbl'>History</span>" + seg("Range", [["1Y", "One year"], ["3Y", "Three years"], ["ALL", "Everything held, month by month"]], S.range, "range") + "<span class='dm-dim'>since " + esc(day(x.d[0])) + (cd.monthly_only ? " · month-ends only" : "") + "</span></div>";
      h += "<h3>" + (row.is_dollar ? "The dollar index and the dollar against gold" : esc(row.name) + " against the dollar and against gold") + ", percent since the start of the range</h3>" +
        lineChart([{ name: row.is_dollar ? "Dollar index" : "Against the dollar", color: INK.usd, d: x.d, v: rebase(x.usd) }, { name: "Against gold", color: PALETTES[S.palette].up, d: x.d, v: rebase(x.oz) }], { w: 900, h: 250, zero: true, unit: "%", fmt: function (v) { return sign(v, 0) + "%"; } });
      h += "<div class='dm-cols'>" + (row.is_dollar ? "" : "<div><h3>" + esc(row.ccy) + " for one dollar</h3>" + lineChart([{ name: esc(row.ccy) + " for one dollar", color: INK.quote, d: x.d, v: per }], { w: 440, h: 190, fmt: fmtQuote }) + "</div>") +
        "<div><h3>Gold, an ounce, in " + esc(row.ccy) + "</h3>" + lineChart([{ name: "Gold in " + esc(row.ccy), color: INK.gold, d: x.d, v: gpx }], { w: 440, h: 190, fmt: fmtQuote }) + "</div></div>";
      h += "<p class='dm-fine'>History in the bank since " + esc(day(cd.history_from)) + ". Its own document: <a href='/" + KEYS.ccy + esc(row.ccy) + ".json' target='_blank' rel='noopener' style='color:#b5ad99'>" + KEYS.ccy + esc(row.ccy) + ".json</a></p>";
      m.innerHTML = h;
      wireCharts(m);
    }
    /* bring a block to the top of his desk's scroll box: the page around the desk does not move */
    function bring(el, smooth, gap) {
      if (!el || !macroBody) return;
      var top = el.getBoundingClientRect().top - macroBody.getBoundingClientRect().top + macroBody.scrollTop - (gap || 8);
      if (macroBody.scrollTo) macroBody.scrollTo({ top: Math.max(0, top), behavior: smooth === false ? "auto" : "smooth" }); else macroBody.scrollTop = Math.max(0, top);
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
      var h = "<div class='dm-cols'><div><h3>How it is measured</h3><ul class='dm-rules'>" + ["measure", "windows", "sessions", "pumping", "steady", "between", "gold_bands", "gold_days", "fixed", "bad_prints", "dollar", "shared", "blank", "monthly"].map(function (k) { return r[k] ? "<li>" + esc(r[k]) + "</li>" : ""; }).join("") + (doc.fred && doc.fred.rule ? "<li>" + esc(doc.fred.rule) + "</li>" : "") + "</ul>" +
        "<p class='dm-fine' id='dm-check'>" + (chk.n ? "Checked on this page: for " + chk.ok + " of " + chk.n + " currencies, gold priced in the currency equals gold in dollars times the currency's quote, within 0.2%" + (chk.worst > 0.2 ? " (widest gap " + chk.worst.toFixed(2) + "%, " + esc(chk.who) + ")" : "") + "." : "") + "</p>" +
        "<p class='dm-fine'>" + esc((doc.gold || {}).note || "") + (gf ? " Spot " + fmtPct((gs.chg || {})["1M"]) + " over a month, the future " + fmtPct((gf.chg || {})["1M"]) + "." : "") + "</p></div>" +
        "<div><h3>Where it is read</h3><div class='dm-x'><table class='dm-t'><tbody>" + (doc.sources || []).map(function (s) { return "<tr><td class='l'>" + esc(s.what) + "</td><td class='l dm-dim dm-key'>" + esc(s.key) + "</td><td class='l dm-dim'>" + esc(s.engine) + "</td></tr>"; }).join("") + "</tbody></table></div>" +
        "<p class='dm-fine'>Everything comes from the site's own warehouse; the engine asks no provider. Run " + esc(String(doc.generated_at || "").replace("T", " ").slice(0, 16)) + " UTC, engine justhodl-dollar-desk " + esc(doc.version) + ". The desk's own document: <a href='/" + KEYS.desk + "' target='_blank' rel='noopener' style='color:#b5ad99'>" + KEYS.desk + "</a></p>" +
        ((doc.blank || []).length ? "<h3>Left blank (" + doc.blank.length + ")</h3><ul class='dm-rules' id='dm-blank'>" + doc.blank.map(function (x) { return "<li><b>" + esc(x.name) + "</b> (" + esc(x.ccy) + "): " + esc(x.why || "no quote") + "</li>"; }).join("") + "</ul><p class='dm-fine'>They are named, never estimated.</p>" : "") +
        ((doc.left_out || []).length ? "<h3>Left out this run</h3><ul class='dm-rules'>" + doc.left_out.map(function (x) { return "<li><b>" + esc(x.name) + "</b> (" + esc(x.ccy) + "): " + esc(x.why) + "</li>"; }).join("") + "</ul>" : "") +
        ((doc.notes || []).length ? "<h3>Notes of this run</h3><ul class='dm-rules'>" + doc.notes.map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul>" : "") + "</div></div>";
      q("#dm-method").innerHTML = h;
    }
    /* ---- dollar shortage: the measures, the swap lines by central bank, Treasuries by country */
    function miniHead(table, cols) {
      var st = S.ssort[table];
      return "<thead><tr>" + cols.map(function (c) { return "<th class='" + (c.text ? "l " : "") + (st && st.key === c.k ? "on" : "") + "' data-ssort='" + table + ":" + c.k + "'" + (c.text ? " data-text='1'" : "") + (c.tip ? " title='" + esc(c.tip) + "'" : "") + ">" + esc(c.t) + (st && st.key === c.k ? (st.dir === "asc" ? " ▲" : " ▼") : "") + "</th>"; }).join("") + "</tr></thead>";
    }
    var SWAP_COLS = [
      { k: "bank", t: "Central bank", text: true, get: function (b) { return b.bank; } },
      { k: "now", t: "Drawn now", tip: "operations that have settled and not yet matured", get: function (b) { return b.now; } },
      { k: "last", t: "Last operation", tip: "the day it was traded", get: function (b) { return b.last.traded; } },
      { k: "lastusd", t: "Its size", get: function (b) { return b.last.usd; } },
      { k: "peak", t: "Largest since 2010", tip: "the largest book the operations add up to, since the list begins in May 2010", get: function (b) { return b.peak.usd; } },
      { k: "peakday", t: "On", get: function (b) { return b.peak.date; } },
      { k: "year", t: "12 months", tip: "operations in the last twelve months", get: function (b) { return b.year.ops; } }
    ];
    var HOLD_COLS = [
      { k: "name", t: "Country", text: true, get: function (x) { return x.name; } },
      { k: "bn", t: "Held, $ bn", get: function (x) { return x.bn; } },
      { k: "c3", t: "3 months", tip: "change, $ bn", get: function (x) { return x.chg_3m; } },
      { k: "c12", t: "12 months", tip: "change, $ bn", get: function (x) { return x.chg_12m; } },
      { k: "p12", t: "12 months, %", get: function (x) { return x.pct_12m; } }
    ];
    function sorted(table, cols, rows) { var st = S.ssort[table], col = st && cols.filter(function (c) { return c.k === st.key; })[0]; return col ? sortMini(rows, col.get, st.dir) : rows; }
    function shortage() {
      var el = q("#dm-short"), g = sh().gauges, sw = sh().swaps, ho = sh().holders, h = "";
      if (!g && !sw && !ho) { el.innerHTML = "<p class='dm-dim' id='dm-short-wait'>The dollar-shortage measures, the swap lines by central bank and Treasuries by country are added by the engine's run (once a day, 23:52 UTC). The eight dollar-shortage cards of your desk are below as always.</p>"; return; }
      if (g) {
        var hot = [];
        h += "<div class='dm-tiles dm-gauges' id='dm-gauges'>";
        gaugeGroups(g).forEach(function (grp) {
          grp.ids.forEach(function (id) {
            var m = g.measures[id], pl = gaugePlace(m), ch = m.change || {};
            if (pl.hot) hot.push(gaugeName(g, id));
            h += "<a class='dm-tile dm-gauge' data-gauge='" + esc(id) + "' data-part='" + esc(grp.id) + "' href='/sovereign-desk.html?view=dollar&m=" + encodeURIComponent(id) + "' target='_blank' rel='noopener' title='" +
              esc((m.what || m.label || "") + (m.worse ? " A shortage shows as " + m.worse + "." : "") + " Opens its whole history on the Sovereign desk.") + "'>" +
              "<span class='dm-gtag'>" + esc(grp.name) + "</span><small>" + esc(gaugeName(g, id)) + "</small><b>" + gfmt(m.unit, m.value) + "</b>" + spark(m.spark, 96, 24, pl.hot ? AMBER : INK.mute) +
              "<em>" + esc(day(m.date)) + " · 1m " + gfmt(m.unit, ch["1m"], true) + " · 12m " + gfmt(m.unit, ch["12m"], true) + "</em>" +
              "<em class='dm-place" + (pl.hot ? " dm-hot" : "") + "'>" + esc(pl.text) + (pl.hot ? " · the side a shortage shows on" : "") + "</em></a>";
          });
        });
        h += "</div>";
        h = "<p class='dm-quote' id='dm-short-read'>" + (hot.length ? "<b>" + hot.length + " of the measures stand on the side a dollar shortage shows on:</b> " + esc(hot.join(", ")) + "." : "<b>None of the measures stands on the side a dollar shortage shows on.</b>") +
          " The lending lines are almost idle: " + (g.measures.FED_SWAPS ? "the Fed's swap lines " + gfmt("usd_bn", g.measures.FED_SWAPS.value) : "") + (g.measures.AUX_FX_EA ? ", the Eurosystem's foreign-currency lending " + gfmt("eur_bn", g.measures.AUX_FX_EA.value) : "") +
          ". <span class='dm-dim'>Measures of " + esc(day(g.generated_at)) + ", from the Sovereign desk's dollar-shortage document; each opens its whole history there.</span></p>" + h;
      }
      var nrows = ((sw && sw.banks) || []).length + ((ho && ho.rows) || []).length;
      h += "<div class='dm-foldbar' style='margin-top:12px'><button type='button' class='dm-more' data-fold='short'>" + (S.fold.short ? "Show the swap lines by central bank and Treasuries by country · " + nrows + " rows" : "Hide the two tables") + "</button></div>";
      if (S.fold.short) { el.innerHTML = h; return; }
      h += "<div class='dm-cols' id='dm-short-tables'>";
      if (sw) {
        h += "<div><h3>The Federal Reserve's swap lines, by central bank</h3><div class='dm-x'><table class='dm-t' id='dm-swaps'>" + miniHead("swaps", SWAP_COLS) + "<tbody>" + sorted("swaps", SWAP_COLS, sw.banks || []).map(function (b) {
          return "<tr data-bank='" + esc(b.ccy || "") + "'><td class='l'>" + esc(b.bank) + (b.standing ? " <span class='dm-dim'>· standing</span>" : "") + "</td><td>" + (b.now > 0 ? "<b style='color:" + AMBER + "'>" + fmtUsd(b.now) + "</b>" : "<span class='dm-dim'>nothing</span>") + "</td><td>" + esc(day(b.last.traded)) + "</td><td>" + fmtUsd(b.last.usd) + "</td><td>" + fmtUsd(b.peak.usd) + "</td><td>" + esc(day(b.peak.date)) + "</td><td>" + b.year.ops + "</td></tr>";
        }).join("") + "</tbody></table></div><p class='dm-fine'>" + esc(sw.note || "") + " Click a row to see it on the map.</p></div>";
      }
      if (ho) {
        h += "<div><h3>Treasuries held, by country · " + esc(ho.as_of) + "</h3><div class='dm-x'><table class='dm-t' id='dm-holders'>" + miniHead("holders", HOLD_COLS) + "<tbody>" + sorted("holders", HOLD_COLS, ho.rows || []).map(function (x) {
          return "<tr data-holder='" + esc(x.iso3 || "") + "'><td class='l'>" + esc(x.name) + (x.iso3 && cby[x.iso3] ? "" : " <span class='dm-dim'>· not on the map</span>") + "</td><td>" + group(x.bn, 1) + "</td><td>" + pctBn(x.chg_3m) + "</td><td>" + pctBn(x.chg_12m) + "</td><td>" + pct(x.pct_12m, 1) + "</td></tr>";
        }).join("") + "<tr class='dm-total'><td class='l'>All foreign holders</td><td>" + group(ho.total.bn, 1) + "</td><td>" + pctBn(ho.total.chg_3m) + "</td><td>" + pctBn(ho.total.chg_12m) + "</td><td>" + pct(ho.total.pct_12m, 1) + "</td></tr></tbody></table></div><p class='dm-fine'>" + esc(ho.note || "") + " Click a row to see it on the map.</p></div>";
      }
      el.innerHTML = h + "</div>";
    }
    function pctBn(v) { return isNum(v) ? "<span style='color:" + colour(v) + "'>" + (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(1) + "</span>" : "<span class='dm-dim'>–</span>"; }

    /* ---- every series of his desk, with the cards' own figures */
    var FRED_COLS = [["title", "Series", true], ["last", "Last"], ["date", "As of"], ["W", "Week"], ["M", "Month"], ["Q", "Quarter"], ["Y", "Year"]];
    function famOpen(i) { return S.ffold[i] != null ? S.ffold[i] : (i === 0 || i === 2); }      /* the DXY with its six currencies and the Fed's daily indexes open; the rest one click away */
    function fred() {
      var el = q("#dm-fred"), f = doc.fred;
      if (!f) { el.innerHTML = "<p class='dm-dim' id='dm-fred-wait'>Every series of your desk is put on the map by the engine's run (once a day, 23:52 UTC). The cards themselves are below as always.</p>"; return; }
      q("#dm-h-fred").textContent = "Every dollar index and series from FRED, on the map · " + f.cards + " series in " + f.families.length + " families";
      var h = "<p class='dm-fine'>The same " + f.cards + " series as the cards of your desk below, family by family, with the cards' own figures. <b>On the map</b> draws what an index is made of; a title jumps to its card.</p>";
      f.families.forEach(function (fam, i) {
        var open = famOpen(i), rows = fredRows(f, fam, S.fsort);
        h += "<div class='dm-fam' data-fam='" + i + "'><div class='dm-fam-h'><b>" + esc(fam.name) + "</b><span class='dm-dim'>" + fam.ids.length + " series</span><button type='button' class='dm-more' data-ffold='" + i + "'>" + (open ? "Hide" : "Show all " + fam.ids.length) + "</button></div>";
        if (!open) { h += "</div>"; return; }
        h += "<div class='dm-x'><table class='dm-t dm-fred-t'><thead><tr>" + FRED_COLS.map(function (c) {
          var on = S.fsort && S.fsort.key === c[0];
          return "<th class='" + (c[2] ? "l " : "") + (on ? "on" : "") + "' data-fsort='" + c[0] + "'" + (c[2] ? " data-text='1'" : "") + ">" + c[1] + (on ? (S.fsort.dir === "asc" ? " ▲" : " ▼") : "") + "</th>";
        }).join("") + "<th>Trend</th><th></th></tr></thead><tbody>";
        rows.forEach(function (x) {
          var s = x.s, can = !!(s.basket || s.ccy), chg = s.chg || {};
          h += "<tr data-fid='" + esc(x.id) + "'" + (S.layer === "idx" && S.idx === x.id ? " class='sel'" : "") + "><td class='l'><span class='dm-link' data-card='" + esc(x.id) + "' title='Jump to its card on your desk'>" + esc(s.title || x.id) + "</span> <span class='dm-dim'>" + esc(x.id.replace(/^flows:ecb-dollar\//, "")) + "</span></td>" +
            (s.missing ? "<td colspan='7' class='dm-dim'>not read this run</td>" : "<td>" + fmtQuote(s.last) + "</td><td>" + esc(day(s.date)) + "</td>" + ["W", "M", "Q", "Y"].map(function (k) { return "<td data-h='" + k + "'>" + pct(chg[k]) + "</td>"; }).join("") + "<td>" + spark(s.spark, 84, 20, s.ended ? INK.dim : INK.usd) + "</td>") +
            "<td>" + (can ? "<button type='button' class='dm-more dm-onmap' data-onmap='" + esc(x.id) + "'>On the map</button>" : "") + "</td></tr>";
        });
        h += "</tbody></table></div></div>";
      });
      el.innerHTML = h;
    }
    function folds() {
      var n = (doc && doc.countries || []).length;
      q("[data-fold='table']").textContent = S.fold.table ? "Show the table of all " + n + " countries" : "Hide the table";
      q("[data-fold='method']").textContent = S.fold.method ? "Show how it is measured and where it is read" : "Hide";
      q("#dm-fold-table").hidden = !!S.fold.table; q("#dm-method").hidden = !!S.fold.method;
    }
    function needCot() {
      if (S.layer !== "cot" || doc.cot || S.cotBusy || S.cotErr) return;
      S.cotBusy = true;
      getJson(COT_DOC).then(function (d) { doc.cot = cotCut(d); S.cotErr = !doc.cot; }, function () { S.cotErr = true; }).then(function () { S.cotBusy = false; if (S.layer === "cot") { bar(); idxHead(); drawMap(); under(); sheet(); } });
    }
    function render() {
      if (!has(S.layer)) S.layer = "usd";
      needCot();
      if (S.layer === "idx" && !fs()[S.idx]) S.idx = "calc:dxy";
      if (S.layer === "short" && ((S.short === "holders" && !sh().holders) || (S.short !== "holders" && !sh().swaps))) S.short = sh().swaps ? "swaps" : "holders";
      q("#dm-status").innerHTML = statusLine(doc); bar(); idxHead(); drawMap(); under(); glance(); drawBoards(); shortage(); fred(); tableBar(); table(); sheet(); method(); folds();
      host.setAttribute("data-drawn", "1"); host.setAttribute("data-maplayer", S.layer);
    }

    tabs.addEventListener("click", function (ev) {
      var el = ev.target.closest("[data-dwgo]");
      if (el) { setView(el.getAttribute("data-dwgo")); return; }
      if (ev.target.closest("[data-dwhide]")) setHidden(!hidden);
    });
    host.addEventListener("click", function (ev) {
      var t = ev.target, el;
      if ((el = t.closest("[data-layer]"))) { S.layer = el.getAttribute("data-layer"); S.sort = { key: "m" + S.win, dir: "desc" }; save(); render(); return; }
      if ((el = t.closest("[data-idx]"))) { S.idx = el.getAttribute("data-idx"); save(); bar(); idxHead(); drawMap(); under(); fred(); return; }
      if ((el = t.closest("[data-short]"))) { S.short = el.getAttribute("data-short"); save(); bar(); idxHead(); drawMap(); return; }
      if ((el = t.closest("[data-cotwho]"))) { S.cotWho = el.getAttribute("data-cotwho"); save(); bar(); idxHead(); drawMap(); under(); return; }
      if ((el = t.closest("[data-cotm]"))) { S.cotM = el.getAttribute("data-cotm"); save(); bar(); drawMap(); return; }
      if ((el = t.closest("tr[data-cot]"))) { var ci = el.getAttribute("data-iso"); if (ci && cby[ci] && !t.closest("a")) open(ci, false); return; }
      if ((el = t.closest("[data-onmap]"))) { S.layer = "idx"; S.idx = el.getAttribute("data-onmap"); save(); render(); bring(host); return; }
      if ((el = t.closest("[data-card]"))) { goCard(el.getAttribute("data-card")); return; }
      if ((el = t.closest("[data-ffold]"))) { var fi = +el.getAttribute("data-ffold"); S.ffold[fi] = !famOpen(fi); fred(); return; }
      if ((el = t.closest("th[data-fsort]"))) { S.fsort = nextSort(S.fsort || { key: null }, el.getAttribute("data-fsort"), !!el.getAttribute("data-text")); fred(); return; }
      if ((el = t.closest("th[data-ssort]"))) { var sp = el.getAttribute("data-ssort").split(":"); S.ssort[sp[0]] = nextSort(S.ssort[sp[0]] || { key: null }, sp[1], !!el.getAttribute("data-text")); shortage(); return; }
      if ((el = t.closest("[data-fold]"))) { var fk = el.getAttribute("data-fold"); S.fold[fk] = !S.fold[fk]; save(); if (fk === "short") shortage(); else folds(); return; }
      if ((el = t.closest("tr[data-bank]"))) { S.layer = "short"; if (S.short === "holders") S.short = "swaps"; save(); render(); bring(host); return; }
      if ((el = t.closest("tr[data-holder]"))) { S.layer = "short"; S.short = "holders"; save(); render(); var hi = el.getAttribute("data-holder"); if (hi && cby[hi]) open(hi, false); bring(host); return; }
      if ((el = t.closest("[data-win]"))) { var was = "m" + S.win; S.win = el.getAttribute("data-win"); if (S.sort.key === was || /^o/.test(S.sort.key)) S.sort = { key: "m" + S.win, dir: S.sort.dir }; save(); bar(); drawMap(); under(); glance(); table(); return; }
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
    host.addEventListener("change", function (ev) { if (ev.target.id === "dm-idx-more") { S.idx = ev.target.value; save(); bar(); idxHead(); drawMap(); under(); fred(); } });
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
    if (macroBody) {
      var ticking = false;
      macroBody.addEventListener("scroll", function () {
        if (host.parentNode === macroBody) lastTop = macroBody.scrollTop;
        tip.style.display = "none";
        if (!ticking) { ticking = true; (win.requestAnimationFrame || win.setTimeout)(function () { ticking = false; syncNav(); }, 60); }
      });
      if (win.MutationObserver) new win.MutationObserver(function () { if (host.parentNode !== macroBody || macroBody.firstChild !== host || host.hidden === (!hidden && !searching())) { place(); syncNav(); } }).observe(macroBody, { childList: true });
      var box = doc0.getElementById("macro-search-input");
      if (box) box.addEventListener("input", function () { if (searching()) lastTop = 0; win.setTimeout(function () { place(); syncNav(); }, 0); });
    }

    var api2 = { setView: setView, setHidden: setHidden, state: S, host: host, tabs: tabs, bring: bring, body: macroBody, cardOf: cardOf, isHidden: function () { return hidden; } };
    win.JHDollarMapView = api2;
    place(); drawTabs();
    getJson(KEYS.world).then(function (w) { world = w; if (doc) drawMap(); }).catch(function () { world = { failed: true }; if (doc) drawMap(); });
    return getJson(KEYS.desk).then(function (d) {
      doc = d;
      (doc.currencies || []).forEach(function (r) { by[r.ccy] = r; });
      (doc.countries || []).forEach(function (c) { cby[c.iso3] = c; });
      if (S.sel && !cby[S.sel]) S.sel = null;
      host.setAttribute("data-ready", "1"); tabs.setAttribute("data-ready", "1");
      drawTabs(); render();
      if (S.sel) open(S.sel, false);
      if (params.get("view") === "indexes") win.setTimeout(function () { goDesk(false); }, 0);
      else if (params.get("view") === "short" || params.get("view") === "fred") win.setTimeout(function () { setView(params.get("view"), false); }, 0);
      return api2;
    }).catch(function (e) {
      q("#dm-status").innerHTML = "<b>The desk's document could not be read</b> <span class='dm-dim'>(" + esc(e && e.message) + "). It is written once a day by justhodl-dollar-desk.</span>";
      host.setAttribute("data-ready", "0"); tabs.setAttribute("data-ready", "0");
      return api2;
    });
  }

  var api = {
    mount: mount, cotCut: cotCut, cotValue: cotValue, COT_CCY: COT_CCY, COT_HOME: COT_HOME, COT_WHO: COT_WHO, COT_M: COT_M, PALETTES: PALETTES, WINDOWS: WINDOWS, LAYERS: LAYERS, SPAN: SPAN, STATES: STATES, PLAIN: PLAIN, STATE_TONE: STATE_TONE, VIEWS: VIEWS, KEYS: KEYS, CSS: CSS,
    project: project, rowOf: rowOf, valueOf: valueOf, goldIn: goldIn, fill: fill, layerTitle: layerTitle, legendStops: legendStops, tableRows: tableRows, columns: columns, sortRows: sortRows, nextSort: nextSort, toCsv: toCsv,
    checkGold: checkGold, statusLine: statusLine, boards: boards, mlayer: mlayer, basketFor: basketFor, memberMap: memberMap, byWeight: byWeight, bankOf: bankOf, holderOf: holderOf,
    usdTone: usdTone, fmtUsd: fmtUsd, fmtW: fmtW, contrib: contrib, gaugeGroups: gaugeGroups, gaugeName: gaugeName, gfmt: gfmt, gaugePlace: gaugePlace, fredRows: fredRows, sortMini: sortMini, dollarFacts: dollarFacts,
    monthOf: monthOf, MAIN_IDX: MAIN_IDX, SHORT_MODES: SHORT_MODES, CARD_WIN: CARD_WIN, NO_BASKET: NO_BASKET, fmtPct: fmtPct, fmtQuote: fmtQuote, group: group, day: day, mix: mix
  };
  return api;
});
