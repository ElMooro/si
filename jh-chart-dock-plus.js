/* jh-chart-dock-plus.js -- jh-reskin-skip (keeps the chart's own green and red, like the candles) -- the row under the chart keeps Screen, the ranges, Overview, Season and Corr; the three panels open beside
 * the chart with much more in them.
 *
 * Khalid (Dec 14 2026, 00:22 UTC): "I like the bar that say : screen, 1D, 5D, 1M, 3M, 6M, UTD, 1Y, 5Y, All. But i think we should
 * should change: stock screener, trading panel, startegy tester, pine editor, hotkeys we should keep screen, 1D, 5D, 1M, 3M, 6M, UTD,
 * 1Y, 5Y, , overview, season , Corr . Overview , season, corr should be improved to contain more data and when i click on them they
 * should.opne of a new page next to the chart not refer me to the righ."
 *
 *   - Stock Screener, Trading Panel, Strategy Tester, Financials, Pine Editor (notes) and Hotkeys leave the row (hidden, not deleted,
 *     so their keys and the right-hand panel still reach them). Financials was not in the list to keep; it stays one click away in
 *     the chart menu (the diamond beside the symbol in the legend).
 *   - Overview, Season and Corr open a panel to the right of the chart, inside the chart row, so the chart narrows instead of being
 *     covered. A second click on the same button, the x, or Esc closes it. The panel follows the symbol on the chart.
 *   - Everything is worked out from real bars the engine loads (window.jhKlines, daily bars) and from the smart money footprints
 *     document the site already publishes (/data/smart-money-footprints/t/<TICKER>.json). Nothing is made up; a number that cannot be
 *     worked out shows a dash.
 *   - Khalid (same message): "on the top bars where ages open..if any tab is a chart it should show price and performance". Chart tabs
 *     already carry price and today's change; each also gets 1M and YTD, with 1W, 3M and 1Y on hover.
 *   - Khalid (Dec 14 2026, 02:41 UTC): "At the bottom bar next to Overview you should add financials ... another tab called visuals
 *     ... Institutional ... industry etf and add whatever other tab you deem necessary". Financials comes back on the row, and
 *     jh-chart-dock-research.js (loaded from here) adds Financials, Visuals, Valuation, Institutional, Industry ETF and Peers as tabs of
 *     this same panel through root.jhDockPlus.add(). The panel is wider and its left edge drags to resize (saved in jh-dp-width).
 * No change to chart.html or the engine's dock code. Loaded by jh-chart-ai-desk.js.
 */
(function (root) {
  "use strict";
  if (!root || !root.document || root.__jhDockPlus) return;
  root.__jhDockPlus = true;
  var doc = root.document;
  var UP = "#089981", DN = "#f23645";
  var DROP = ["screen", "trade", "test", "notes", "keys"]; // "fin" (Financials) came back on Dec 14
  var MINE = { over: "Overview", season: "Season", corr: "Corr" };
  var ORDER = ["over", "season", "corr"], EXTRA = {}; // tabs other scripts add: EXTRA[key] = { label, render(sym, api) -> html or Promise }
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri"];
  var SECTOR_ETF = { "Technology": "XLK", "Information Technology": "XLK", "Financial Services": "XLF", "Financials": "XLF", "Healthcare": "XLV",
    "Health Care": "XLV", "Energy": "XLE", "Industrials": "XLI", "Consumer Cyclical": "XLY", "Consumer Discretionary": "XLY",
    "Consumer Defensive": "XLP", "Consumer Staples": "XLP", "Utilities": "XLU", "Real Estate": "XLRE", "Basic Materials": "XLB",
    "Materials": "XLB", "Communication Services": "XLC" };
  var PEERS = [["SPY", "S&P 500"], ["QQQ", "Nasdaq 100"], ["IWM", "Russell 2000"], ["RSP", "Equal weight S&P"], ["TLT", "Long Treasuries"],
    ["HYG", "High yield bonds"], ["GLD", "Gold"], ["SLV", "Silver"], ["USO", "Oil"], ["UUP", "US dollar"], ["BTC-USD", "Bitcoin"], ["^VIX", "VIX"]];

  var css = doc.createElement("style");
  css.id = "jh-dock-plus-css";
  css.textContent =
    DROP.map(function (d) { return "#dtabs>button[data-d=" + d + "]"; }).join(",") + "{display:none!important}" +
    "#jh-dp{flex:none;width:560px;min-width:340px;max-width:75vw;display:none;flex-direction:column;min-height:0;border-left:1px solid var(--line,#12110C);position:relative;" +
      "background:var(--bg,#000);color:var(--fg,#b5ad99);font-size:12px}" +
    "#jh-dp .dp-grip{position:absolute;left:-3px;top:0;bottom:0;width:6px;cursor:col-resize;z-index:3}#jh-dp .dp-grip:hover{background:rgba(240,180,41,.25)}" +
    "#jh-dp .dp-hd{flex-wrap:wrap}" +
    "#jh-dp.on{display:flex}" +
    "#jh-dp .dp-hd{display:flex;align-items:center;gap:4px;padding:6px 8px;border-bottom:1px solid var(--line,#12110C)}" +
    "#jh-dp .dp-hd button{height:26px;padding:0 10px;border-radius:4px;background:none;border:0;color:var(--mut,#6a6455);cursor:pointer;font:inherit;font-size:12px}" +
    "#jh-dp .dp-hd button.on{background:var(--raised,#0C0B09);color:var(--fg,#b5ad99);box-shadow:inset 0 -2px 0 #F0B429}" +
    "#jh-dp .dp-hd b{flex:1;text-align:right;font-weight:600;padding-right:6px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}" +
    "#jh-dp .dp-hd .dp-x{font-size:17px;padding:0 8px}" +
    "#jh-dp .dp-body{flex:1;overflow:auto;padding:8px 10px 18px}" +
    "#jh-dp h4{margin:14px 0 6px;font-size:10px;letter-spacing:.07em;text-transform:uppercase;color:var(--mut,#6a6455);font-weight:700}" +
    "#jh-dp h4:first-child{margin-top:2px}" +
    "#jh-dp .dp-grid{display:grid;grid-template-columns:repeat(4,1fr);gap:4px}" +
    "#jh-dp .dp-c{background:var(--raised,#0C0B09);border-radius:4px;padding:5px 6px;min-width:0}" +
    "#jh-dp .dp-c span{display:block;font-size:10px;color:var(--mut,#6a6455);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}" +
    "#jh-dp .dp-c i{display:block;font-style:normal;font-variant-numeric:tabular-nums;font-size:13px;white-space:nowrap}" +
    "#jh-dp table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}" +
    "#jh-dp td,#jh-dp th{padding:3px 4px;text-align:right;white-space:nowrap}" +
    "#jh-dp th{font-weight:500;color:var(--mut,#6a6455);font-size:10px}" +
    "#jh-dp td:first-child,#jh-dp th:first-child{text-align:left}" +
    "#jh-dp tr+tr td{border-top:1px solid var(--line,#12110C)}" +
    "#jh-dp table.hm{table-layout:fixed}#jh-dp .hm td,#jh-dp .hm th{font-size:9px;padding:2px 1px;border:1px solid var(--bg,#000);text-align:center}" +
    "#jh-dp .hm td:first-child,#jh-dp .hm th:first-child{width:30px;text-align:left}#jh-dp .hm td:last-child,#jh-dp .hm th:last-child{width:44px;text-align:right}" +
    "#jh-dp .note{color:var(--mut,#6a6455);font-size:11px;margin:6px 0}" +
    "#jh-dp .dp-bar{position:relative;height:6px;border-radius:3px;background:var(--raised,#0C0B09);margin:6px 0 2px}" +
    "#jh-dp .dp-bar b{position:absolute;top:-3px;width:3px;height:12px;border-radius:1px;background:#b5ad99}" +
    "#jh-dp .row2{display:flex;justify-content:space-between;font-size:10px;color:var(--mut,#6a6455)}" +
    "#jh-dp .jup{color:" + UP + "!important}#jh-dp .jdn{color:" + DN + "!important}" +
    "#jh-dp svg{display:block;width:100%}" +
    "@media(max-width:900px){#jh-dp{position:fixed;inset:auto 0 0 0;width:auto;max-width:none;height:60vh;z-index:46;border-left:0;border-top:1px solid var(--line,#12110C)}}";
  (doc.head || doc.documentElement).appendChild(css);

  // ------------------------------------------------------------------ helpers
  function esc(v) { return String(v == null ? "" : v).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;"); }
  function fin(v) { return typeof v === "number" && isFinite(v); }
  function pct(v, d) { return fin(v) ? (v >= 0 ? "+" : "") + (v * 100).toFixed(d == null ? 2 : d) + "%" : "—"; }
  function cls(v) { return fin(v) ? (v >= 0 ? "jup" : "jdn") : ""; }
  function px(v) {
    if (!fin(v)) return "—";
    var a = Math.abs(v);
    return v.toLocaleString("en-US", { minimumFractionDigits: a >= 1000 ? 0 : a >= 1 ? 2 : 4, maximumFractionDigits: a >= 1000 ? 2 : a >= 1 ? 2 : 6 });
  }
  function big(v) {
    if (!fin(v)) return "—";
    var a = Math.abs(v), u = [[1e12, "T"], [1e9, "B"], [1e6, "M"], [1e3, "K"]];
    for (var i = 0; i < u.length; i++) if (a >= u[i][0]) return (v / u[i][0]).toFixed(2) + u[i][1];
    return v.toFixed(0);
  }
  function day(t) { return new Date(t * 1000).toISOString().slice(0, 10); }
  function cell(label, value, klass, title) {
    return "<div class=dp-c" + (title ? " title='" + esc(title) + "'" : "") + "><span>" + esc(label) + "</span><i class='" + (klass || "") + "'>" + value + "</i></div>";
  }
  function heat(v, scale) {
    if (!fin(v)) return "";
    var a = Math.min(0.75, 0.1 + Math.abs(v) * (scale || 6));
    return "background:" + (v >= 0 ? "rgba(8,153,129," : "rgba(242,54,69,") + a.toFixed(2) + ")";
  }
  function clean(d) {
    var sorted = (d || []).filter(function (b) { return b && fin(b.time) && fin(b.close) && b.close > 0; })
      .sort(function (a, b) { return a.time - b.time; });
    var sess = sessionBars(sorted), out = sess.map(function (r) { return r.b; });   // one bar per New York trading day (see sessionBars)
    if (sessCache) sessCache.set(out, sess);
    return out;
  }
  function closeOn(d, t) { // last close at or before t
    var lo = 0, hi = d.length - 1, ans = -1;
    while (lo <= hi) { var m = (lo + hi) >> 1; if (d[m].time <= t) { ans = m; lo = m + 1; } else hi = m - 1; }
    return ans < 0 ? null : d[ans].close;
  }
  function retSince(d, t) { var c0 = closeOn(d, t), c = d[d.length - 1].close; return c0 ? c / c0 - 1 : null; }
  /* 2026-12-14: beta and correlation pair returns by the New York trading day. Banked daily files can carry a stray bar stamped at another
     time of day (a month bar at New York midnight on the 1st, a Sunday), which made AAPL's one-year beta to SPY read 0.58. A bar whose
     time of day differs from both neighbours, a weekend bar, and a second bar on the same day are left out of the returns. */
  var nyFmt = null, sessCache = typeof WeakMap === "function" ? new WeakMap() : null;
  function nyParts(t) {
    if (nyFmt === null) { try { nyFmt = new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", hourCycle: "h23", year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", weekday: "short" }); } catch (e) { nyFmt = false; } }
    if (!nyFmt) { var iso = new Date(t * 1000).toISOString(); return { day: iso.slice(0, 10), tod: iso.slice(11, 16), wd: "" }; }
    var p = {}; nyFmt.formatToParts(new Date(t * 1000)).forEach(function (x) { p[x.type] = x.value; });
    return { day: p.year + "-" + p.month + "-" + p.day, tod: p.hour + ":" + p.minute, wd: p.weekday };
  }
  function sessionBars(d) {
    if (sessCache && sessCache.has(d)) return sessCache.get(d);
    var rows = d.map(function (b) { var q = nyParts(b.time); q.b = b; return q; }), out = [];
    for (var i = 0; i < rows.length; i++) {
      var r = rows[i], prev = rows[i - 1], next = rows[i + 1];
      if (r.wd === "Sat" || r.wd === "Sun") continue;
      if (prev && next && r.tod !== prev.tod && r.tod !== next.tod && prev.tod === next.tod) continue;
      if (out.length && out[out.length - 1].day === r.day) out[out.length - 1] = r; else out.push(r);
    }
    if (sessCache) sessCache.set(d, out);
    return out;
  }
  function dailyRets(d) {
    var s = sessionBars(d), o = {};
    for (var i = 1; i < s.length; i++) o[s[i].day] = s[i].b.close / s[i - 1].b.close - 1;
    return o;
  }
  function stdev(a) { if (a.length < 2) return null; var m = a.reduce(function (s, x) { return s + x; }, 0) / a.length; return Math.sqrt(a.reduce(function (s, x) { return s + (x - m) * (x - m); }, 0) / (a.length - 1)); }
  function mean(a) { return a.length ? a.reduce(function (s, x) { return s + x; }, 0) / a.length : null; }
  function sma(d, n) { if (d.length < n) return null; var s = 0; for (var i = d.length - n; i < d.length; i++) s += d[i].close; return s / n; }
  function pearson(x, y) {
    var n = x.length; if (n < 20) return null;
    var mx = mean(x), my = mean(y), sxy = 0, sxx = 0, syy = 0;
    for (var i = 0; i < n; i++) { var a = x[i] - mx, b = y[i] - my; sxy += a * b; sxx += a * a; syy += b * b; }
    return sxx && syy ? sxy / Math.sqrt(sxx * syy) : null;
  }
  function paired(ra, rb, keys) {
    var x = [], y = [];
    keys.forEach(function (k) { if (fin(ra[k]) && fin(rb[k])) { x.push(ra[k]); y.push(rb[k]); } });
    return [x, y];
  }
  function maxDD(d) {
    var peak = -Infinity, dd = 0, at = null;
    d.forEach(function (b) { if (b.close > peak) peak = b.close; var x = b.close / peak - 1; if (x < dd) { dd = x; at = b.time; } });
    return { dd: dd, at: at };
  }
  /* Wilder's, as on the chart (2027-01-01): a mean of the first n true ranges, then one n-th of each new one */
  function atr(d, n) {
    if (d.length < n + 1) return null;
    var s = 0, a = null;
    for (var i = 1; i < d.length; i++) {
      var b = d[i], p = d[i - 1].close, h = fin(b.high) ? b.high : b.close, l = fin(b.low) ? b.low : b.close, t = Math.max(h - l, Math.abs(h - p), Math.abs(l - p));
      if (i < n) s += t; else if (i === n) a = (s + t) / n; else a += (t - a) / n;
    }
    return a;
  }
  function rsi(d, n) {
    if (d.length < n + 1) return null;
    var g = 0, l = 0, i;
    for (i = 1; i <= n; i++) { var c = d[i].close - d[i - 1].close; if (c > 0) g += c; else l -= c; }
    g /= n; l /= n;
    for (i = n + 1; i < d.length; i++) { var x = d[i].close - d[i - 1].close; g = (g * (n - 1) + Math.max(x, 0)) / n; l = (l * (n - 1) + Math.max(-x, 0)) / n; }
    return l === 0 ? 100 : 100 - 100 / (1 + g / l);
  }
  function lastCross(d) { // last time SMA50 crossed SMA200
    if (d.length < 210) return null;
    var s50 = 0, s200 = 0, i, prev = null, at = null, kind = null;
    for (i = 0; i < d.length; i++) {
      s50 += d[i].close; s200 += d[i].close;
      if (i >= 50) s50 -= d[i - 50].close;
      if (i >= 200) s200 -= d[i - 200].close;
      if (i >= 199) { var above = s50 / 50 > s200 / 200; if (prev !== null && above !== prev) { at = d[i].time; kind = above ? "Golden cross" : "Death cross"; } prev = above; }
    }
    return at ? { at: at, kind: kind } : null;
  }
  function spark(values, opts) {
    opts = opts || {};
    var pts = values.filter(function (v) { return fin(v[1]); });
    if (pts.length < 3) return "";
    var W = 420, H = opts.h || 90, lo = opts.lo != null ? opts.lo : Math.min.apply(null, pts.map(function (p) { return p[1]; })),
      hi = opts.hi != null ? opts.hi : Math.max.apply(null, pts.map(function (p) { return p[1]; }));
    if (hi === lo) { hi += 1; lo -= 1; }
    var x0 = pts[0][0], x1 = pts[pts.length - 1][0] || 1;
    function X(x) { return ((x - x0) / ((x1 - x0) || 1) * (W - 4) + 2).toFixed(1); }
    function Y(y) { return (H - 2 - (y - lo) / (hi - lo) * (H - 4)).toFixed(1); }
    var lines = (opts.series || [{ pts: pts, color: opts.color || "#F0B429" }]).map(function (s) {
      var p = s.pts.filter(function (v) { return fin(v[1]); });
      return "<polyline fill=none style='stroke:" + s.color + ";stroke-width:" + (s.w || 1.5) + "px' points='" + p.map(function (v) { return X(v[0]) + "," + Y(v[1]); }).join(" ") + "'/>";
    }).join("");
    var zero = lo < 0 && hi > 0 ? "<line x1=0 x2=" + W + " y1=" + Y(0) + " y2=" + Y(0) + " style='stroke:#2B2820;stroke-dasharray:3 3'/>" : "";
    return "<svg viewBox='0 0 " + W + " " + H + "' preserveAspectRatio=none style='height:" + H + "px'>" + zero + lines + "</svg>";
  }

  // ------------------------------------------------------------------ data
  var cache = {};
  function bars(sym) {
    if (!root.jhKlines) return Promise.resolve([]);
    var k = String(sym);
    if (!cache[k] || cache[k].at < Date.now() - 10 * 60 * 1000) {
      cache[k] = { at: Date.now(), p: Promise.resolve(root.jhKlines(sym, "1d")).then(clean, function () { return []; }) };
    }
    return cache[k].p;
  }
  var docs = {};
  function engineDoc(sym) {
    var t = String(sym || "").toUpperCase();
    if (!/^[A-Z][A-Z.\-]{0,6}$/.test(t)) return Promise.resolve(null);
    if (!docs[t]) docs[t] = fetch("/data/smart-money-footprints/t/" + encodeURIComponent(t) + ".json", { cache: "no-cache" })
      .then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; });
    return docs[t];
  }
  function activeSym() { return String(root.jhActive || ""); }

  // ------------------------------------------------------------------ Overview
  function overview(sym, d, spy, ed) {
    var last = d[d.length - 1], now = last.time, Y = 365 * 86400, h = "";
    var jan1 = Date.UTC(new Date(now * 1000).getUTCFullYear(), 0, 1) / 1000 - 1;
    var prev = d.length > 1 ? d[d.length - 2].close : null;
    h += "<h4>Performance · to " + esc(day(now)) + "</h4><div class=dp-grid>";
    [["1D", prev ? last.close / prev - 1 : null], ["1W", retSince(d, now - 7 * 86400)], ["1M", retSince(d, now - 30.4 * 86400)], ["3M", retSince(d, now - 91 * 86400)],
      ["6M", retSince(d, now - 182 * 86400)], ["YTD", retSince(d, jan1)], ["1Y", d[0].time <= now - Y ? retSince(d, now - Y) : null],
      ["3Y", d[0].time <= now - 3 * Y ? retSince(d, now - 3 * Y) : null], ["5Y", d[0].time <= now - 5 * Y ? retSince(d, now - 5 * Y) : null],
      ["10Y", d[0].time <= now - 10 * Y ? retSince(d, now - 10 * Y) : null], ["All", last.close / d[0].close - 1]].forEach(function (r) {
      h += cell(r[0], pct(r[1]), cls(r[1]));
    });
    var cagr3 = d[0].time <= now - 3 * Y ? Math.pow(1 + retSince(d, now - 3 * Y), 1 / 3) - 1 : null;
    var cagr5 = d[0].time <= now - 5 * Y ? Math.pow(1 + retSince(d, now - 5 * Y), 1 / 5) - 1 : null;
    h += cell("3Y a year", pct(cagr3), cls(cagr3), "Compound yearly return over 3 years");
    h += cell("5Y a year", pct(cagr5), cls(cagr5), "Compound yearly return over 5 years");
    h += "</div>";

    var y1 = d.filter(function (b) { return b.time > now - Y; });
    var hi52 = Math.max.apply(null, y1.map(function (b) { return fin(b.high) ? b.high : b.close; }));
    var lo52 = Math.min.apply(null, y1.map(function (b) { return fin(b.low) ? b.low : b.close; }));
    var ath = d.reduce(function (m, b) { var v = fin(b.high) ? b.high : b.close; return v > m.v ? { v: v, t: b.time } : m; }, { v: -Infinity, t: 0 });
    var pos = hi52 > lo52 ? (last.close - lo52) / (hi52 - lo52) : null;
    h += "<h4>Range</h4><div class=dp-bar><b style='left:calc(" + (fin(pos) ? (pos * 100).toFixed(1) : 0) + "% - 1px)'></b></div>" +
      "<div class=row2><span>52-week low " + px(lo52) + "</span><span>" + (fin(pos) ? (pos * 100).toFixed(0) + "% of the range" : "") + "</span><span>high " + px(hi52) + "</span></div><div class=dp-grid>";
    h += cell("From 52w high", pct(last.close / hi52 - 1), "jdn");
    h += cell("From 52w low", pct(last.close / lo52 - 1), "jup");
    h += cell("All-time high", px(ath.v), "", "Set " + day(ath.t));
    h += cell("From ATH", pct(last.close / ath.v - 1), "jdn", "All-time high on " + day(ath.t));
    h += "</div>";

    var r = [], i; for (i = 1; i < d.length; i++) r.push(d[i].close / d[i - 1].close - 1);
    var r1y = r.slice(-252), v20 = stdev(r.slice(-20)), v60 = stdev(r.slice(-60)), v1y = stdev(r1y);
    var dd1 = maxDD(y1), ddAll = maxDD(d), a14 = atr(d, 14);
    var best = null, worst = null;
    for (i = Math.max(1, d.length - 252); i < d.length; i++) {
      var x = d[i].close / d[i - 1].close - 1;
      if (!best || x > best.x) best = { x: x, t: d[i].time };
      if (!worst || x < worst.x) worst = { x: x, t: d[i].time };
    }
    /* 2026-12-14: beta comes from jh-beta.js, the same method the side bar card uses: 1Y daily and 5Y monthly against the S&P 500 (SPY). */
    var B = root.JHBeta && spy && spy.length > 60 ? root.JHBeta.compute(d, spy) : { d1: null, m5: null }, corr = B.d1 ? B.d1.corr : null;
    var ret1y = d[0].time <= now - Y ? retSince(d, now - Y) : null;
    h += "<h4>Risk · daily bars</h4><div class=dp-grid>";
    h += cell("Vol 20d", fin(v20) ? (v20 * Math.sqrt(252) * 100).toFixed(1) + "%" : "—", "", "Annualised volatility of daily returns");
    h += cell("Vol 60d", fin(v60) ? (v60 * Math.sqrt(252) * 100).toFixed(1) + "%" : "—");
    h += cell("Vol 1Y", fin(v1y) ? (v1y * Math.sqrt(252) * 100).toFixed(1) + "%" : "—");
    h += cell("ATR 14", fin(a14) ? px(a14) + " · " + (a14 / last.close * 100).toFixed(2) + "%" : "—");
    h += cell("Max DD 1Y", pct(dd1.dd), "jdn", dd1.at ? "Deepest on " + day(dd1.at) : "");
    h += cell("Max DD all", pct(ddAll.dd), "jdn", ddAll.at ? "Deepest on " + day(ddAll.at) : "");
    h += cell("Now off peak", pct(last.close / ath.v - 1), "jdn");
    h += cell("Return / vol 1Y", fin(ret1y) && v1y ? (ret1y / (v1y * Math.sqrt(252))).toFixed(2) : "—", "", "1-year return divided by 1-year volatility");
    h += cell("Beta 1Y daily", B.d1 ? B.d1.beta.toFixed(2) : "—", "", "vs S&P 500 (SPY) · " + (root.JHBeta ? root.JHBeta.note(B.d1) : ""));
    h += cell("Beta 5Y monthly", B.m5 ? B.m5.beta.toFixed(2) : "—", "", "vs S&P 500 (SPY) · " + (root.JHBeta ? root.JHBeta.note(B.m5) : ""));
    h += cell("Corr to SPY", fin(corr) ? corr.toFixed(2) : "—", "", "1 year of daily returns");
    h += cell("Up days 1Y", r1y.length ? (r1y.filter(function (x) { return x > 0; }).length / r1y.length * 100).toFixed(0) + "%" : "—");
    h += cell("Best / worst day", (best ? pct(best.x, 1) : "—") + " / " + (worst ? pct(worst.x, 1) : "—"), "", best && worst ? "Best " + day(best.t) + ", worst " + day(worst.t) + " (last year)" : "");
    h += "</div>";

    var s20 = sma(d, 20), s50 = sma(d, 50), s200 = sma(d, 200), x = lastCross(d), rs = rsi(d, 14);
    h += "<h4>Trend</h4><div class=dp-grid>";
    h += cell("vs SMA 20", s20 ? pct(last.close / s20 - 1) : "—", s20 ? cls(last.close / s20 - 1) : "");
    h += cell("vs SMA 50", s50 ? pct(last.close / s50 - 1) : "—", s50 ? cls(last.close / s50 - 1) : "");
    h += cell("vs SMA 200", s200 ? pct(last.close / s200 - 1) : "—", s200 ? cls(last.close / s200 - 1) : "");
    h += cell("RSI 14", fin(rs) ? rs.toFixed(1) : "—", fin(rs) ? (rs >= 70 ? "jdn" : rs <= 30 ? "jup" : "") : "");
    h += cell("50 vs 200", s50 && s200 ? (s50 > s200 ? "Above" : "Below") : "—", s50 && s200 ? (s50 > s200 ? "jup" : "jdn") : "");
    h += cell("Last cross", x ? x.kind : "—", x ? (x.kind === "Golden cross" ? "jup" : "jdn") : "", x ? day(x.at) : "");
    h += cell("50 vs 200 gap", s50 && s200 ? pct(s50 / s200 - 1) : "—", s50 && s200 ? cls(s50 / s200 - 1) : "", "How far the 50-day average sits above or below the 200-day");
    var streak = 0;
    for (i = d.length - 1; i > 0; i--) { var u = d[i].close >= d[i - 1].close; if (!streak) streak = u ? 1 : -1; else if ((streak > 0) === u) streak += u ? 1 : -1; else break; }
    h += cell("Streak", streak ? Math.abs(streak) + (streak > 0 ? " up" : " down") + (Math.abs(streak) === 1 ? " day" : " days") : "—", streak > 0 ? "jup" : "jdn");
    h += "</div>";

    var vols = d.map(function (b) { return fin(b.volume) ? b.volume : null; });
    var vv = vols.slice(-50).filter(fin);
    if (vv.length >= 20) {
      var a20 = mean(vols.slice(-21, -1).filter(fin)), a50 = mean(vv), lv = vols[vols.length - 1];
      var dollar = mean(d.slice(-20).map(function (b) { return fin(b.volume) ? b.volume * b.close : null; }).filter(fin));
      h += "<h4>Volume</h4><div class=dp-grid>";
      h += cell("Last", big(lv));
      h += cell("Avg 20d", big(a20));
      h += cell("Avg 50d", big(a50));
      h += cell("Vs 20d avg", fin(lv) && a20 ? (lv / a20).toFixed(2) + "x" : "—", "", "Last session's volume divided by the 20 sessions before it");
      h += cell("Avg $ volume", "$" + big(dollar), "", "Average of close times volume, 20 sessions");
      h += "</div>";
    }
    if (ed) {
      var legs = ed.legs || {}, sh = ed.short || {}, bo = ed.borrow || {}, dp = ed.dark_pool || {}, tp = ed.tape_detail || {};
      h += "<h4>Company and smart money · " + esc(ed.as_of || "") + "</h4>";
      h += "<div class=note>" + esc(ed.n || ed.t || "") + (ed.sec ? " · " + esc(ed.sec) : "") + (ed.ind ? " · " + esc(ed.ind) : "") + "</div><div class=dp-grid>";
      h += cell("Market value", fin(ed.mcap) ? "$" + big(ed.mcap) : "—");
      h += cell("Smart money", (fin(ed.score) ? ed.score.toFixed(1) : "—") + (ed.verdict ? " · " + esc(ed.verdict) : ""), fin(ed.score) ? cls(ed.score) : "", "Smart money footprints score, from -100 to +100");
      h += cell("Tape", tp.grade ? esc(tp.grade) + " · " + esc(String(tp.label || "").toLowerCase()) : "—", fin(tp.score) ? cls(tp.score) : "");
      h += cell("Short % float", fin(sh.pct_float) ? sh.pct_float.toFixed(2) + "%" : "—", "", fin(sh.days_to_cover) ? sh.days_to_cover.toFixed(1) + " days to cover" : "");
      h += cell("Days to cover", fin(sh.days_to_cover) ? sh.days_to_cover.toFixed(1) : "—");
      h += cell("Borrow fee", fin(bo.fee) ? bo.fee.toFixed(2) + "%" : "—", "", "Indicative yearly borrow fee");
      h += cell("Dark pool", fin(dp.ats_pct) ? dp.ats_pct.toFixed(1) + "%" : "—", "", "Share of volume on alternative trading systems, week of " + (dp.wk || ""));
      h += cell("Off exchange", fin(dp.off_pct) ? dp.off_pct.toFixed(1) + "%" : "—");
      h += "</div><table style='margin-top:6px'>";
      Object.keys(legs).forEach(function (k) {
        var g = legs[k] || {};
        h += "<tr><td>" + esc(g.label || k) + "</td><td class='" + cls(g.s) + "'>" + (fin(g.s) ? (g.s >= 0 ? "+" : "") + g.s.toFixed(2) : "—") + "</td></tr>" +
          "<tr><td colspan=2 class=note style='text-align:left;white-space:normal;border-top:0;padding-top:0'>" + esc(g.why || "") + "</td></tr>";
      });
      h += "</table><div class=note>Source: JustHodl smart money footprints (13F, Form 4, N-PORT, FINRA short interest, ATS and tape).</div>";
    }
    h += "<div class=note>" + d.length + " daily bars · " + esc(day(d[0].time)) + " to " + esc(day(now)) + ". Hover a box for what it measures.</div>";
    return h;
  }

  // ------------------------------------------------------------------ Season
  function season(sym, d) {
    var last = d[d.length - 1], h = "";
    var monthEnd = {}, keys = [];
    d.forEach(function (b) { var k = day(b.time).slice(0, 7); if (!(k in monthEnd)) keys.push(k); monthEnd[k] = b.close; });
    var mret = {};
    for (var i = 1; i < keys.length; i++) mret[keys[i]] = monthEnd[keys[i]] / monthEnd[keys[i - 1]] - 1;
    var byM = MONTHS.map(function () { return []; });
    var curKey = day(last.time).slice(0, 7), curM = +curKey.slice(5, 7) - 1;
    // the month still running is shown as "so far" and in the grid, but kept out of the averages
    Object.keys(mret).forEach(function (k) { if (k !== curKey) byM[+k.slice(5, 7) - 1].push({ y: +k.slice(0, 4), r: mret[k] }); });
    function stat(a) {
      var rs = a.map(function (x) { return x.r; }).sort(function (p, q) { return p - q; });
      return { n: rs.length, avg: mean(rs), med: rs.length ? rs[rs.length >> 1] : null, win: rs.length ? rs.filter(function (x) { return x > 0; }).length / rs.length : null,
        best: a.reduce(function (m, x) { return !m || x.r > m.r ? x : m; }, null), worst: a.reduce(function (m, x) { return !m || x.r < m.r ? x : m; }, null) };
    }
    var curY = +curKey.slice(0, 4);
    var thisMonth = mret[curKey], cm = stat(byM[curM].filter(function (x) { return x.y !== curY; })), nm = stat(byM[(curM + 1) % 12]);
    h += "<h4>Now</h4><div class=dp-grid>";
    h += cell(MONTHS[curM] + " so far", pct(thisMonth), cls(thisMonth));
    h += cell(MONTHS[curM] + " average", pct(cm.avg), cls(cm.avg), cm.n + " years");
    h += cell(MONTHS[curM] + " up years", fin(cm.win) ? (cm.win * 100).toFixed(0) + "%" : "—");
    h += cell(MONTHS[(curM + 1) % 12] + " next", pct(nm.avg), cls(nm.avg), "Average of the coming month, " + nm.n + " years, up " + (fin(nm.win) ? (nm.win * 100).toFixed(0) : "—") + "% of them");
    h += "</div>";
    h += "<h4>By month · every year in the data</h4><table><tr><th>Month</th><th>Average</th><th>Median</th><th>Up years</th><th>Best</th><th>Worst</th></tr>";
    byM.forEach(function (a, m) {
      var s = stat(a);
      h += "<tr" + (m === curM ? " style='outline:1px solid #F0B429'" : "") + "><td>" + MONTHS[m] + "</td><td class='" + cls(s.avg) + "' style='" + heat(s.avg, 8) + "'>" + pct(s.avg) + "</td><td class='" + cls(s.med) + "'>" + pct(s.med) +
        "</td><td>" + (fin(s.win) ? (s.win * 100).toFixed(0) + "% of " + s.n : "—") + "</td><td class=jup>" + (s.best ? pct(s.best.r, 1) + " '" + String(s.best.y).slice(2) : "—") +
        "</td><td class=jdn>" + (s.worst ? pct(s.worst.r, 1) + " '" + String(s.worst.y).slice(2) : "—") + "</td></tr>";
    });
    h += "</table>";
    // year x month grid, last 15 years
    var years = {}; Object.keys(mret).forEach(function (k) { years[k.slice(0, 4)] = 1; });
    var ys = Object.keys(years).sort().slice(-15).reverse();
    h += "<h4>Year by month</h4><table class=hm><tr><th>Year</th>" + MONTHS.map(function (m) { return "<th>" + m.charAt(0) + "</th>"; }).join("") + "<th>Year</th></tr>";
    ys.forEach(function (y) {
      var row = "<tr><td>" + y + "</td>", tot = 1, any = false;
      for (var m = 0; m < 12; m++) {
        var k = y + "-" + String(m + 1).padStart(2, "0"), v = mret[k];
        if (fin(v)) { tot *= 1 + v; any = true; }
        row += "<td style='" + heat(v, 6) + "' title='" + esc(MONTHS[m] + " " + y + " " + pct(v)) + "'>" + (fin(v) ? (v * 100).toFixed(1) : "") + "</td>";
      }
      h += row + "<td class='" + (any ? cls(tot - 1) : "") + "'>" + (any ? pct(tot - 1, 1) : "") + "</td></tr>";
    });
    h += "</table>";
    // average path through the year vs this year
    var byYear = {};
    d.forEach(function (b) { var dt = new Date(b.time * 1000), y = dt.getUTCFullYear(); (byYear[y] = byYear[y] || []).push({ doy: Math.floor((Date.UTC(y, dt.getUTCMonth(), dt.getUTCDate()) - Date.UTC(y, 0, 1)) / 864e5), c: b.close }); });
    var thisY = new Date(last.time * 1000).getUTCFullYear(), prevClose = {}, avgPath = [], counts = [], cur = [];
    Object.keys(byYear).sort().forEach(function (y, i, arr) {
      var pc = i ? byYear[arr[i - 1]][byYear[arr[i - 1]].length - 1].c : null; prevClose[y] = pc;
    });
    for (var w = 0; w < 53; w++) { avgPath.push(0); counts.push(0); }
    Object.keys(byYear).forEach(function (y) {
      var base = prevClose[y]; if (!base) return;
      var pts = byYear[y], wk = {};
      pts.forEach(function (p) { wk[Math.min(52, Math.floor(p.doy / 7))] = p.c / base - 1; });
      if (+y === thisY) { Object.keys(wk).forEach(function (k) { cur.push([+k, wk[k]]); }); return; }
      if (pts.length < 200) return;
      Object.keys(wk).forEach(function (k) { avgPath[+k] += wk[k]; counts[+k]++; });
    });
    var avgPts = avgPath.map(function (s, k) { return [k, counts[k] ? s / counts[k] : null]; });
    var all = avgPts.concat(cur).filter(function (p) { return fin(p[1]); }).map(function (p) { return p[1]; });
    if (all.length > 5) {
      h += "<h4>Average year (grey) vs " + thisY + " (orange) · % from last year's close</h4>" +
        spark(avgPts, { h: 110, lo: Math.min.apply(null, all.concat([0])), hi: Math.max.apply(null, all.concat([0])),
          series: [{ pts: avgPts, color: "#8a836f" }, { pts: cur, color: "#F0B429", w: 2 }] }) +
        "<div class=row2><span>Jan</span><span>Apr</span><span>Jul</span><span>Oct</span><span>Dec</span></div>";
    }
    // weekday
    var wd = DAYS.map(function () { return []; });
    for (i = Math.max(1, d.length - 252 * 5); i < d.length; i++) { var g = new Date(d[i].time * 1000).getUTCDay(); if (g >= 1 && g <= 5) wd[g - 1].push(d[i].close / d[i - 1].close - 1); }
    if (wd.some(function (a) { return a.length > 20; })) {
      h += "<h4>By weekday · last 5 years</h4><table><tr><th>Day</th><th>Average</th><th>Up days</th></tr>";
      wd.forEach(function (a, k) {
        var m = mean(a);
        h += "<tr><td>" + DAYS[k] + "</td><td class='" + cls(m) + "' style='" + heat(m, 60) + "'>" + pct(m, 3) + "</td><td>" + (a.length ? (a.filter(function (x) { return x > 0; }).length / a.length * 100).toFixed(0) + "%" : "—") + "</td></tr>";
      });
      h += "</table>";
    }
    h += "<div class=note>Month returns are month-end close to month-end close, from " + d.length + " daily bars. Past seasons do not promise the next one.</div>";
    return h;
  }

  // ------------------------------------------------------------------ Corr
  function corrHtml(sym, d, peers, ed) {
    var ra = dailyRets(d), keys = Object.keys(ra).sort(), k1 = keys.slice(-252), k3 = keys.slice(-63), h = "";
    var rows = peers.map(function (p) {
      var rb = dailyRets(p.d), a = paired(ra, rb, k1), b = paired(ra, rb, k3);
      var c1 = pearson(a[0], a[1]), c3 = pearson(b[0], b[1]), vb = stdev(a[1]), va = stdev(a[0]);
      return { s: p.s, n: p.n, c1: c1, c3: c3, beta: fin(c1) && vb ? c1 * va / vb : null, rb: rb };
    }).filter(function (r) { return fin(r.c1) || fin(r.c3); });
    if (!rows.length) return "<div class=note>No comparison bars loaded for " + esc(sym) + ".</div>";
    var sorted = rows.slice().sort(function (p, q) { return (q.c1 || -2) - (p.c1 || -2); });
    h += "<h4>Moves most with</h4><div class=dp-grid>" + sorted.slice(0, 4).map(function (r) { return cell(r.n, fin(r.c1) ? r.c1.toFixed(2) : "—", "jup", r.s + ", 1 year"); }).join("") + "</div>";
    h += "<h4>Moves least with or against</h4><div class=dp-grid>" + sorted.slice(-4).reverse().map(function (r) { return cell(r.n, fin(r.c1) ? r.c1.toFixed(2) : "—", fin(r.c1) && r.c1 < 0 ? "jdn" : "", r.s + ", 1 year"); }).join("") + "</div>";
    h += "<h4>Correlation of daily returns</h4><table><tr><th>Against</th><th>1 year</th><th>3 months</th><th>Change</th><th>Beta 1Y</th></tr>";
    rows.forEach(function (r) {
      var ch = fin(r.c1) && fin(r.c3) ? r.c3 - r.c1 : null;
      h += "<tr><td title='" + esc(r.s) + "'>" + esc(r.n) + "</td><td style='" + heat(r.c1, 0.9) + "'>" + (fin(r.c1) ? r.c1.toFixed(2) : "—") + "</td><td style='" + heat(r.c3, 0.9) + "'>" +
        (fin(r.c3) ? r.c3.toFixed(2) : "—") + "</td><td class='" + cls(ch) + "'>" + (fin(ch) ? (ch >= 0 ? "+" : "") + ch.toFixed(2) : "—") + "</td><td>" + (fin(r.beta) ? r.beta.toFixed(2) : "—") + "</td></tr>";
    });
    h += "</table>";
    var spy = rows.filter(function (r) { return r.s === "SPY"; })[0];
    if (spy) {
      var roll = [], i;
      var ks = keys.slice(-756);
      for (i = 60; i <= ks.length; i += 5) { var w = paired(ra, spy.rb, ks.slice(i - 60, i)); roll.push([i, pearson(w[0], w[1])]); }
      if (roll.length > 5) h += "<h4>60-day correlation to the S&P 500 · last 3 years</h4>" + spark(roll, { h: 90, lo: -1, hi: 1, color: "#F0B429" }) +
        "<div class=row2><span>3 years ago</span><span>+1 top, 0 dashed, -1 bottom</span><span>now</span></div>";
    }
    h += "<div class=note>Daily close-to-close returns on the days both have a bar. Change is the 3-month figure minus the 1-year one: a big move means the link is shifting." +
      (ed && SECTOR_ETF[ed.sec] ? " Sector fund " + esc(SECTOR_ETF[ed.sec]) + " added for " + esc(ed.sec) + "." : "") + "</div>";
    return h;
  }

  // ------------------------------------------------------------------ panel
  var panel = null, body = null, title = null, tab = "", drawnFor = "", gen = 0;
  function build() {
    if (panel && doc.body.contains(panel)) return panel;
    var main = doc.querySelector(".row>.main");
    if (!main) return null;
    panel = doc.createElement("section");
    panel.id = "jh-dp";
    panel.setAttribute("aria-label", "Overview, season and correlation");
    panel.innerHTML = "<div class=dp-grip title='Drag to resize'></div><div class=dp-hd>" + ORDER.map(function (k) { return "<button type=button data-t=" + k + ">" + esc(MINE[k]) + "</button>"; }).join("") +
      "<b></b><button type=button class=dp-x title='Close (Esc)' aria-label=Close>×</button></div><div class=dp-body></div>";
    try { var w0 = +root.localStorage.getItem("jh-dp-width"); if (w0 >= 340) panel.style.width = w0 + "px"; } catch (e) {}
    grip(panel.querySelector(".dp-grip"));
    body = panel.querySelector(".dp-body");
    title = panel.querySelector(".dp-hd b");
    panel.querySelectorAll("[data-t]").forEach(function (b) { b.onclick = function () { open(b.getAttribute("data-t")); }; });
    panel.querySelector(".dp-x").onclick = function () { close(); };
    main.parentNode.insertBefore(panel, main.nextSibling);
    return panel;
  }
  function resize() { try { root.dispatchEvent(new Event("resize")); } catch (e) {} }
  function grip(g) {
    if (!g) return;
    g.addEventListener("mousedown", function (e) {
      e.preventDefault();
      var x0 = e.clientX, w0 = panel.getBoundingClientRect().width;
      function mv(ev) { var w = Math.max(340, Math.min(root.innerWidth * 0.75, w0 + (x0 - ev.clientX))); panel.style.width = Math.round(w) + "px"; resize(); }
      function up() { doc.removeEventListener("mousemove", mv); doc.removeEventListener("mouseup", up); try { root.localStorage.setItem("jh-dp-width", String(parseInt(panel.style.width, 10))); } catch (e2) {} }
      doc.addEventListener("mousemove", mv); doc.addEventListener("mouseup", up);
    });
  }
  // Buttons for added tabs sit on the row under the chart right after Overview, in ORDER; the engine redraws that row, so they are
  // put back whenever they go missing. Financials is the engine's own button (data-d=fin), shown again and caught here.
  function ensureButtons() {
    var row = doc.getElementById("dtabs");
    if (!row) return;
    var prev = row.querySelector("button[data-d=over]");
    if (!prev) return;
    ORDER.forEach(function (k) {
      if (!EXTRA[k]) { if (k === "over") return; var own = row.querySelector("button[data-d=" + k + "]"); if (own) prev = own; return; }
      var b = row.querySelector("button[data-d=" + k + "]");
      if (!b) { b = doc.createElement("button"); b.setAttribute("data-d", k); b.setAttribute("data-dp-extra", "1"); b.textContent = EXTRA[k].label; }
      if (b.previousElementSibling !== prev) prev.parentNode.insertBefore(b, prev.nextSibling);
      prev = b;
    });
  }
  function add(key, label, render, after) {
    if (!key || typeof render !== "function") return;
    MINE[key] = label;
    EXTRA[key] = { label: label, render: render };
    var i = ORDER.indexOf(key);
    if (i >= 0) ORDER.splice(i, 1);
    var at = ORDER.indexOf(after || "over");
    ORDER.splice(at < 0 ? ORDER.length : at + 1, 0, key);
    if (panel) { var hd = panel.querySelector(".dp-hd"); if (hd) { var old = hd.querySelectorAll("[data-t]"); old.forEach(function (b) { b.remove(); });
      var ref = hd.querySelector("b"); ORDER.forEach(function (k) { var b = doc.createElement("button"); b.type = "button"; b.setAttribute("data-t", k); b.textContent = MINE[k];
        b.onclick = function () { open(k); }; hd.insertBefore(b, ref); }); } mark(); }
    ensureButtons();
  }
  function mark() {
    doc.querySelectorAll("#dtabs>button[data-d]").forEach(function (b) {
      var d = b.getAttribute("data-d");
      if (MINE[d]) b.classList.toggle("on", panel && panel.classList.contains("on") && tab === d);
    });
    if (panel) panel.querySelectorAll("[data-t]").forEach(function (b) { b.classList.toggle("on", b.getAttribute("data-t") === tab); });
  }
  function open(which) {
    if (!build()) return;
    tab = which;
    panel.classList.add("on");
    mark();
    draw(true);
    resize();
  }
  function close() {
    if (!panel) return;
    panel.classList.remove("on");
    tab = "";
    mark();
    resize();
  }
  function draw(force) {
    if (!panel || !panel.classList.contains("on")) return;
    var sym = activeSym(), key = tab + "|" + sym + "|" + (EXTRA[tab] ? EXTRA[tab].v || 0 : 0);
    if (!force && key === drawnFor) return;
    drawnFor = key;
    var my = ++gen;
    title.textContent = sym;
    if (EXTRA[tab]) { // an added tab: when only a toggle changed, keep the old view (dimmed) and the scroll until the new one is ready
      var keep = body.scrollTop, same = EXTRA[tab].lastSym === sym && EXTRA[tab].lastTab === true && body.getAttribute("data-dp-tab") === tab;
      if (same) Array.prototype.forEach.call(body.children, function (c) { c.style.opacity = ".55"; });
      else body.innerHTML = "<div class=note>Loading " + esc(EXTRA[tab].label) + " for " + esc(sym) + "…</div>";
      body.setAttribute("data-dp-tab", tab);
      Object.keys(EXTRA).forEach(function (k) { EXTRA[k].lastTab = k === tab; });
      EXTRA[tab].lastSym = sym;
      Promise.resolve().then(function () { return EXTRA[tab].render(sym, api, function () { return my === gen; }); }).then(function (html) {
        if (my !== gen || html == null) return;
        body.innerHTML = html;
        if (same) body.scrollTop = keep;
      }).catch(function (e) { if (my === gen) body.innerHTML = "<div class=note>Could not draw this for " + esc(sym) + ": " + esc(e && e.message || e) + "</div>"; });
      return;
    }
    body.removeAttribute("data-dp-tab");
    body.innerHTML = "<div class=note>Loading daily bars for " + esc(sym) + "…</div>";
    if (!root.jhKlines) { body.innerHTML = "<div class=note>The chart engine has not finished loading. Try again in a moment.</div>"; return; }
    bars(sym).then(function (d) {
      if (my !== gen) return;
      if (!d || d.length < 30) { body.innerHTML = "<div class=note>Not enough daily bars for " + esc(sym) + " to work this out.</div>"; return; }
      if (tab === "season") { body.innerHTML = season(sym, d); return; }
      return engineDoc(sym).then(function (ed) {
        if (my !== gen) return;
        if (tab === "over") {
          /* 2026-12-14 14:31 UTC ask: key metrics (P/E, P/S, PEG, growth, price and share count over each span) at the top, from jh-chart-dock-research.js. */
          return Promise.all([bars("SPY"), needBeta()]).then(function (a) {
            if (my !== gen) return;
            body.innerHTML = (root.jhKeyMetrics ? "<div id=dp-km><div class=note>Loading key metrics for " + esc(sym) + "…</div></div>" : "") + overview(sym, d, sym === "SPY" ? null : a[0], ed);
            if (root.jhKeyMetrics) root.jhKeyMetrics(sym, d, a[0]).then(function (km) {
              var box = my === gen && doc.getElementById("dp-km");
              if (box) { if (km) box.innerHTML = km; else box.parentNode.removeChild(box); }
            });
          });
        }
        var list = PEERS.slice();
        var se = ed && SECTOR_ETF[ed.sec];
        if (se) list.splice(4, 0, [se, ed.sec + " sector"]);
        if (ed && /semiconductor/i.test(ed.ind || "")) list.splice(5, 0, ["SMH", "Semiconductors"]);
        list = list.filter(function (p) { return p[0] !== sym; });
        body.innerHTML = "<div class=note>Loading " + list.length + " markets to compare with " + esc(sym) + "…</div>";
        return Promise.all(list.map(function (p) { return bars(p[0]).then(function (x) { return { s: p[0], n: p[1], d: x }; }); })).then(function (peers) {
          if (my === gen) body.innerHTML = corrHtml(sym, d, peers.filter(function (p) { return p.d && p.d.length > 30; }), ed);
        });
      });
    }).catch(function () { if (my === gen) body.innerHTML = "<div class=note>Could not load bars for " + esc(sym) + ".</div>"; });
  }

  // Overview / Season / Corr on the row under the chart open this panel instead of the old dock pane.
  doc.addEventListener("click", function (e) {
    var b = e.target && e.target.closest ? e.target.closest("#dtabs>button[data-d]") : null;
    if (!b) return;
    var d = b.getAttribute("data-d");
    if (!MINE[d]) return;
    e.stopPropagation();
    e.preventDefault();
    if (panel && panel.classList.contains("on") && tab === d) close(); else open(d);
  }, true);
  doc.addEventListener("keydown", function (e) {
    if (e.key === "Escape" && panel && panel.classList.contains("on")) {
      var t = e.target;
      if (t && (t.tagName === "INPUT" || t.tagName === "TEXTAREA")) return;
      close();
    }
  });
  // Chart tabs at the top: each already shows its price and today's change; add how it has done over the month and the year, with
  // 1W / 1M / 3M / YTD / 1Y on hover. Worked out from the same daily bars; the engine's own price span is left alone.
  var perf = {};
  function tabPerf() {
    var strip = doc.getElementById("tabs");
    if (!strip) return;
    strip.querySelectorAll(".tab[data-id]").forEach(function (t) {
      var sym = t.getAttribute("data-id"), p = perf[sym];
      if (!p) {
        perf[sym] = { pending: true };
        bars(sym).then(function (d) {
          if (!d || d.length < 25) { perf[sym] = { none: true }; return; }
          var now = d[d.length - 1].time, jan1 = Date.UTC(new Date(now * 1000).getUTCFullYear(), 0, 1) / 1000 - 1;
          perf[sym] = { w: retSince(d, now - 7 * 86400), m: retSince(d, now - 30.4 * 86400), q: retSince(d, now - 91 * 86400), ytd: retSince(d, jan1),
            y: d[0].time <= now - 365 * 86400 ? retSince(d, now - 365 * 86400) : null, at: now };
          perf[sym].html = "<em class=tperf title='" + esc(sym + " · 1W " + pct(perf[sym].w) + " · 1M " + pct(perf[sym].m) + " · 3M " + pct(perf[sym].q) + " · YTD " +
            pct(perf[sym].ytd) + " · 1Y " + pct(perf[sym].y) + " · to " + day(now)) + "'><i class='" + cls(perf[sym].m) + "'>1M " + pct(perf[sym].m, 1) +
            "</i> <i class='" + cls(perf[sym].ytd) + "'>YTD " + pct(perf[sym].ytd, 1) + "</i></em>";
          tabPerf();
        });
        return;
      }
      if (!p.html || t.querySelector("em.tperf")) return;
      var x = t.querySelector("span[data-x]");
      var holder = doc.createElement("span");
      holder.innerHTML = p.html;
      t.insertBefore(holder.firstChild, x || null);
    });
  }
  var tcss = doc.createElement("style");
  tcss.textContent = "#tabs .tab em.tperf{font-style:normal;font-size:10px;margin-left:4px;opacity:.9}#tabs .tab em.tperf i{font-style:normal}" +
    "#tabs .tab em.tperf i.jup{color:" + UP + "!important}#tabs .tab em.tperf i.jdn{color:" + DN + "!important}";
  (doc.head || doc.documentElement).appendChild(tcss);
  setInterval(function () { draw(false); mark(); tabPerf(); ensureButtons(); }, 1000);
  try { new root.MutationObserver(function () { ensureButtons(); }).observe(doc.getElementById("dock") || doc.body, { childList: true, subtree: true }); } catch (e) {}
  // redraw(): an added tab changed its own view (a toggle) and wants to be drawn again, keeping the scroll place.
  function redraw(key) { if (EXTRA[key]) EXTRA[key].v = (EXTRA[key].v || 0) + 1; draw(false); }
  var betaP = null;
  function needBeta() { // jh-beta.js: one beta method for this panel and the side bar card
    if (root.JHBeta) return Promise.resolve(root.JHBeta);
    if (!betaP) betaP = new Promise(function (res) {
      var s = doc.createElement("script"); s.src = "/jh-beta.js?v=1"; s.async = true;
      s.onload = s.onerror = function () { res(root.JHBeta || null); };
      doc.head.appendChild(s); setTimeout(function () { res(root.JHBeta || null); }, 6000);
    });
    return betaP;
  }
  /* 2026-12-14: chart.html loads the watchlist under a URL the deploy cannot re-stamp, so a browser can keep an
     older watchlist that pulls an older side bar card (beta shown as "Beta (1Y)" from the vendor's 5Y monthly figure).
     If the card on the page is not the current one (no beta: 2 marker), load the current card once; the watchlist
     draws it on its next refresh. */
  (function freshDetails(n) {
    var D0 = root.JHTvDetails;
    if (D0 && D0.beta === 2) return;
    if (!D0) { if (n < 40 && typeof root.setTimeout === "function") root.setTimeout(function () { freshDetails(n + 1); }, 500); return; }
    if (root.__jhTvdFresh || !doc || !doc.head) return; root.__jhTvdFresh = true;
    var s = doc.createElement("script"); s.src = "/jh-tv-details.js?v=20261214b"; s.async = true;
    s.onload = function () { try { var t = doc.querySelector(".tvd"), d0 = t && t.parentElement; if (d0) d0._sig = null; } catch (e) {} };
    doc.head.appendChild(s);
  })(0);
  var api = { needBeta: needBeta, bars: bars, engineDoc: engineDoc, esc: esc, fin: fin, pct: pct, cls: cls, px: px, big: big, day: day, cell: cell, heat: heat, spark: spark,
    dailyRets: dailyRets, paired: paired, pearson: pearson, stdev: stdev, mean: mean, retSince: retSince, closeOn: closeOn, maxDD: maxDD,
    redraw: redraw, body: function () { return body; }, UP: UP, DN: DN };
  root.jhDockPlus = { open: open, close: close, add: add, redraw: redraw, api: api, current: function () { return panel && panel.classList.contains("on") ? tab : ""; } };
  // The research tabs (Financials, Visuals, Valuation, Institutional, Industry ETF, Peers).
  (function () {
    if (doc.querySelector('script[src*="jh-chart-dock-research.js"]')) return;
    var s = doc.createElement("script");
    s.src = "/jh-chart-dock-research.js?v=9"; /* bump with each change of jh-chart-dock-research.js */
    s.async = true;
    (doc.head || doc.documentElement).appendChild(s);
  })();
  // The Technical tab next to Visuals (trend by time frame, moving averages, RS rollover, patterns, Wyckoff, Livermore).
  (function () {
    if (doc.querySelector('script[src*="jh-chart-dock-tech.js"]')) return;
    var s = doc.createElement("script");
    s.src = "/jh-chart-dock-tech.js?v=5"; /* bump with each change of jh-chart-dock-tech.js */
    s.async = true;
    (doc.head || doc.documentElement).appendChild(s);
  })();
  // The data menu at the end of the search bar, and the Smart money, Filings and Watch tabs.
  (function () {
    if (doc.querySelector('script[src*="jh-chart-dock-more.js"]')) return;
    var s = doc.createElement("script");
    s.src = "/jh-chart-dock-more.js?v=9"; /* bump with each change of jh-chart-dock-more.js */
    s.async = true;
    (doc.head || doc.documentElement).appendChild(s);
  })();
})(typeof window !== "undefined" ? window : this);
