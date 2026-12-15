/* jh-chart-dock-more.js -- jh-reskin-skip (keeps the chart's own green and red) -- the data menu at the end of the search bar,
 * and the Smart money, Filings and Watch tabs of the panel beside the chart.
 *
 * Khalid (Dec 14 2026, 03:32 UTC): "Next to the time frames you shoild have the search bar and at the end of it you should have 2
 * candles that clickingnkn it would pull chart, fundamentlas which jncludes financials , filings,. Smart money : dollar inflows and
 * outflows, funds buying and selling, accumulating , wtf. Its concentration in professional portfolios, are they bullish or bearish
 * etc. Think of everythjng related to smart  money. Industry etf which would have all the info about its industry etf. Watch which
 * would.bring everything feom my side bar related to that stock and its industry etf and add whatever you see necessary so i can access
 * all the info fornthat stock and its industry etf from there" (with two pictures of TradingView's "Switch data type" menu).
 *
 * What this file does:
 *   - the search box stays open in the top bar beside the time frames, with a two-candle button at its end (the old table icon,
 *     #btn-dtype, gets the new picture; the engine still calls window.jhOpenDataType when it is pressed);
 *   - window.jhOpenDataType becomes a sectioned menu like TradingView's: Chart / Fundamentals / Smart money / Industry ETF /
 *     Watch / Analysis / More data. Items with a tab in the side panel (jh-chart-dock-plus.js) open it; the others open the older
 *     data sheet (window.jhOpenDataTypePanel, jh-chart-tvsearch.js), so nothing that was in the old list is lost;
 *   - three tabs, added through root.jhDockPlus.add():
 *       Smart money  the footprint score and verdict, every footprint with what it saw, money in and out (ETF look-through,
 *                    13F managers, funds, insiders, buyback), accumulation or distribution on the tape, concentration in
 *                    professional portfolios, the short side, Congress, and the same read for its industry fund.
 *       Filings      every 10-K and 10-Q the company filed (date, period, revenue, net income), insider Form 4 trades, filing
 *                    events the SEC search engine found, and the company's EDGAR page.
 *       Watch        the side bar's details card (price, ranges, moving averages, insiders, ownership, industry funds and their
 *                    flows, leaders, key stats, technicals, earnings, dividends, seasonals) for the stock and for its industry
 *                    fund, side by side under one smart money line for each.
 *
 * Data, all already published by the system (nothing paid, nothing made up; a figure that cannot be worked out is a dash):
 *   /data/smart-money-footprints/t/<T>.json   justhodl-smart-money-footprints (stock and ETF)
 *   /data/institutions/t/<T>.json             13F managers (justhodl-institutions)
 *   /data/etf-universe/s/<T>.json             ETFs holding the stock and their flows (justhodl-etf-universe)
 *   /data/stock-compare/t/<T>.json            the stock's industry fund (justhodl-stock-compare)
 *   /data/warm/fundamentals-history/t/<T>.json.gz   the company's SEC filings, period by period (justhodl-fundamentals-history)
 *   /data/sec-filings-intel.json              filing events found by the SEC full-text search (justhodl-sec-filings-intel)
 *   the data proxy's /edgar-insiders/<T>.json Form 4 trades (justhodl-edgar-insiders), as the side bar reads them
 */
(function (root) {
  "use strict";
  if (!root || !root.document || root.__jhDockMore) return;
  root.__jhDockMore = true;
  var doc = root.document;
  var PROXY = "https://justhodl-data-proxy.raafouis.workers.dev";
  var UP = "#089981", DN = "#f23645", AMB = "#F0B429", MUT = "#6a6455", DASH = "—", MINUS = "−";
  var SECTOR_ETF = { "Technology": "XLK", "Information Technology": "XLK", "Financial Services": "XLF", "Financials": "XLF", "Healthcare": "XLV",
    "Health Care": "XLV", "Energy": "XLE", "Industrials": "XLI", "Consumer Cyclical": "XLY", "Consumer Discretionary": "XLY",
    "Consumer Defensive": "XLP", "Consumer Staples": "XLP", "Utilities": "XLU", "Real Estate": "XLRE", "Basic Materials": "XLB",
    "Materials": "XLB", "Communication Services": "XLC" };

  // ---------------------------------------------------------------- small pure helpers (exported for the tests)
  function fin(v) { return typeof v === "number" && isFinite(v); }
  function esc(v) { return String(v == null ? "" : v).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;"); }
  function sign(v, s) { return (v < 0 ? MINUS : v > 0 ? "+" : "") + s; }
  function money(v, signed) {
    if (!fin(v)) return DASH;
    var a = Math.abs(v), u = [[1e12, "T"], [1e9, "B"], [1e6, "M"], [1e3, "K"]], s = null;
    for (var i = 0; i < u.length && s == null; i++) if (a >= u[i][0]) s = "$" + (a / u[i][0]).toFixed(a / u[i][0] >= 100 ? 0 : a / u[i][0] >= 10 ? 1 : 2) + u[i][1];
    if (s == null) s = "$" + a.toFixed(0);
    return signed ? sign(v, s) : (v < 0 ? MINUS : "") + s;
  }
  function count(v) {
    if (!fin(v)) return DASH;
    var a = Math.abs(v), u = [[1e12, "T"], [1e9, "B"], [1e6, "M"], [1e3, "K"]];
    for (var i = 0; i < u.length; i++) if (a >= u[i][0]) return (v < 0 ? MINUS : "") + (a / u[i][0]).toFixed(a / u[i][0] >= 100 ? 0 : 1) + u[i][1];
    return (v < 0 ? MINUS : "") + Math.round(a).toLocaleString("en-US");
  }
  function pc(v, d) { return fin(v) ? sign(v, Math.abs(v).toFixed(d == null ? 1 : d) + "%") : DASH; }
  function pl(v, d) { return fin(v) ? v.toFixed(d == null ? 1 : d) + "%" : DASH; }
  function ud(v) { return fin(v) ? (v > 0 ? "jup" : v < 0 ? "jdn" : "") : ""; }
  function plain(sym) { var t = String(sym || "").trim().toUpperCase(); return /^[A-Z][A-Z0-9]{0,6}([.\-][A-Z0-9]{1,3})?$/.test(t) ? t : null; }
  function note(s) { return "<div class=note>" + s + "</div>"; }
  function tile(label, value, klass, title) {
    return "<div class=dp-c" + (title ? " title='" + esc(title) + "'" : "") + "><span>" + esc(label) + "</span><i class='" + (klass || "") + "'>" + value + "</i></div>";
  }
  function symLink(t, label) { return "<a href='#' data-dr-sym='" + esc(t) + "' title='Open " + esc(t) + " on the chart'>" + esc(label || t) + "</a>"; }
  // a -100..+100 read as a bar: red on the left, green on the right, a tick where the read is
  function readBar(s) {
    if (!fin(s)) return "<span class=dm-rb></span>";
    var x = Math.max(0, Math.min(100, 50 + s / 2));
    return "<span class=dm-rb><b style='left:calc(" + x.toFixed(1) + "% - 1px);background:" + (s > 0 ? UP : s < 0 ? DN : MUT) + "'></b></span>";
  }
  function verdictOf(score) {
    if (!fin(score)) return "no read";
    return score >= 40 ? "strongly bullish" : score >= 15 ? "bullish" : score > -15 ? "mixed" : score > -40 ? "bearish" : "strongly bearish";
  }

  // 13F concentration: how much of the managers' holding sits with the largest few
  function concentration(T) {
    var s = T && T.summary, cols = (T && T.columns) || [], cv = cols.indexOf("value_usd"), rows = (T && T.holders) || [];
    if (!s || !fin(s.value) || s.value <= 0 || cv < 0 || !rows.length) return null;
    var vals = rows.map(function (r) { return r[cv]; }).filter(fin).sort(function (a, b) { return b - a; });
    var sum = function (n) { return vals.slice(0, n).reduce(function (a, b) { return a + b; }, 0); };
    return { n: s.holders, top1: 100 * sum(1) / s.value, top5: 100 * sum(5) / s.value, top10: 100 * sum(10) / s.value, of: Math.min(10, vals.length) };
  }
  // ETF money into the stock: each fund's money in or out times the stock's weight in it, added up
  function etfLookThrough(S, col) {
    if (!S || !S.funds) return null;
    var c = S.columns || [], cf = c.indexOf(col || "fund_flow_5d_usd"), cw = c.indexOf("weight_pct"), tot = 0, n = 0;
    if (cf < 0 || cw < 0) return null;
    S.funds.forEach(function (r) { var f = r[cf], w = r[cw]; if (fin(f) && fin(w)) { tot += f * w / 100; n++; } });
    return n ? { usd: tot, n: n } : null;
  }
  // every periodic report, newest first: {date, form, period, rev, ni}
  function periodicReports(F) {
    if (!F) return [];
    var line = function (key, ax) {
      var it = F.items && F.items[key], a = (it && it[ax]) || [];
      return a.map(function (c) { if (Array.isArray(c)) { var v = c.length >= 4 ? c[2] : c[0]; return fin(v) ? v : null; } return fin(c) ? c : null; });
    };
    var out = [], ry = line("revenue", "y"), ny = line("net_income", "y"), rq = line("revenue", "q"), nq = line("net_income", "q");
    (F.years || []).forEach(function (y, i) {
      if (!y || !y.filed || y.comparative) return;
      out.push({ date: y.filed, form: y.form || "10-K", period: "FY" + y.fy + " to " + y.end, rev: ry[i], ni: ny[i] });
    });
    (F.quarters || []).forEach(function (q, i) {
      if (!q || !q.filed || q.q === 4 || q.comparative) return; // the fourth quarter is reported in the 10-K
      out.push({ date: q.filed, form: "10-Q", period: "Q" + q.q + " FY" + q.fy + " to " + q.end, rev: rq[i], ni: nq[i] });
    });
    return out.sort(function (a, b) { return a.date < b.date ? 1 : a.date > b.date ? -1 : 0; });
  }
  function secUrl(u) {
    try { var x = new URL(String(u)); return x.protocol === "https:" && (x.hostname === "www.sec.gov" || x.hostname === "sec.gov") && !x.username && !x.password && !x.port ? x.href : null; } catch (e) { return null; }
  }
  // a quote for the details card made from the daily bars: the last close and its change from the close before
  function quoteFromBars(d) {
    if (!d || d.length < 2) return null;
    var a = d[d.length - 1], b = d[d.length - 2];
    if (!fin(a.close) || !fin(b.close) || !b.close) return null;
    return { ok: true, last: a.close, chg: a.close - b.close, chg_pct: 100 * (a.close / b.close - 1), last_date: new Date(a.time * 1000).toISOString().slice(0, 10), unit: "USD" };
  }

  // ---------------------------------------------------------------- the menu
  // [key, label, where]: where "dp" = a tab of the side panel, "dt" = the older data sheet, "chart" = close both
  var MENU = [
    ["CHART", [["chart", "Chart", "chart"]]],
    ["FUNDAMENTALS", [["fin", "Financials", "dp"], ["vis", "Visuals", "dp"], ["val", "Valuation", "dp"], ["filings", "Filings", "dp"], ["est", "Estimates", "dt"], ["div", "Dividends", "dt"]]],
    ["SMART MONEY", [["smart", "Smart money", "dp"], ["inst", "Institutional (13F and ETFs)", "dp"], ["ivol", "Institutional volume", "dt"], ["short", "Short interest", "dt"], ["sqz", "Squeeze and crowding", "dt"]]],
    ["INDUSTRY ETF", [["ietf", "Industry ETF", "dp"], ["peers", "Peers", "dp"]]],
    ["WATCH", [["watch", "Watch (stock and its industry ETF)", "dp"]]],
    ["ANALYSIS", [["over", "Overview", "dp"], ["tech", "Technicals", "dt"], ["season", "Seasonals", "dp"], ["corr", "Correlation", "dp"], ["news", "News", "dt"], ["opt", "Options", "dt"]]],
    ["MORE DATA", [["stats", "Statistics", "dt"], ["revx", "Revisions", "dt"], ["qual", "Cash-flow quality", "dt"], ["pead", "Surprise vs reaction", "dt"], ["priced", "Growth already priced", "dt"],
      ["boom", "Boom radar stack", "dt"], ["press", "ETF look-through pressure", "dt"], ["hold", "Holders", "dt"], ["etf", "Holdings (ETF book)", "dt"], ["ident", "Identity (OpenFIGI)", "dt"], ["chain", "On-chain", "dt"]]]
  ];
  var CANDLES = "<svg viewBox='0 0 18 18' width='17' height='17' aria-hidden='true'><path d='M5 1.8v3.4M5 13.2v3M13 3.6v2.6M13 12v3.4' stroke='currentColor' stroke-width='1.4' stroke-linecap='round'/>" +
    "<rect x='2.9' y='5.2' width='4.2' height='8' rx='.7' fill='none' stroke='currentColor' stroke-width='1.4'/><rect x='10.9' y='6.2' width='4.2' height='5.8' rx='.7' fill='currentColor'/></svg>";
  var menu = null;
  function current() {
    var dp = root.jhDockPlus, t = dp && dp.current ? dp.current() : "";
    if (t) return t;
    var ov = doc.getElementById("dtype");
    return ov && ov.classList.contains("on") ? "" : "chart";
  }
  function closeMenu() { if (menu) menu.classList.remove("on"); doc.removeEventListener("mousedown", outside, true); }
  function outside(e) { if (menu && !menu.contains(e.target) && !(e.target.closest && e.target.closest("#btn-dtype"))) closeMenu(); }
  function pick(key, where) {
    closeMenu();
    var dp = root.jhDockPlus, ov = doc.getElementById("dtype");
    if (where === "chart") { if (dp && dp.close) dp.close(); if (ov) ov.className = ""; return; }
    if (where === "dp" && dp && dp.open) { if (ov) ov.className = ""; dp.open(key); return; }
    if (root.jhOpenDataTypePanel) root.jhOpenDataTypePanel(key);
  }
  function openMenu(at) {
    if (!menu) {
      menu = doc.createElement("div");
      menu.id = "jh-dtm";
      menu.setAttribute("role", "menu");
      menu.setAttribute("aria-label", "Switch data");
      doc.body.appendChild(menu);
      menu.addEventListener("click", function (e) { var b = e.target.closest && e.target.closest("[data-dtm]"); if (b) pick(b.getAttribute("data-dtm"), b.getAttribute("data-w")); });
    }
    var cur = current(), sym = String(root.jhActive || "");
    menu.innerHTML = "<div class=dtm-h>" + esc(sym || "Data") + "</div>" + MENU.map(function (sec) {
      return "<div class=dtm-l>" + esc(sec[0]) + "</div>" + sec[1].map(function (it) {
        return "<button type=button role=menuitem data-dtm='" + it[0] + "' data-w='" + it[2] + "' class='" + (it[0] === cur ? "on" : "") + "'>" + esc(it[1]) + "</button>";
      }).join("");
    }).join("");
    var b = at && at.getBoundingClientRect ? at : doc.getElementById("btn-dtype");
    var r = b && b.getBoundingClientRect ? b.getBoundingClientRect() : { left: 80, bottom: 50 };
    menu.style.left = Math.max(4, Math.min(r.left, root.innerWidth - 260)) + "px";
    menu.style.top = (r.bottom + 4) + "px";
    menu.style.maxHeight = Math.max(240, root.innerHeight - r.bottom - 16) + "px";
    menu.classList.add("on");
    doc.addEventListener("mousedown", outside, true);
  }
  function mine(at) { if (menu && menu.classList.contains("on")) { closeMenu(); return; } openMenu(at); }
  mine.__jhDockMore = true;
  function claim() { if (!root.jhOpenDataType || !root.jhOpenDataType.__jhDockMore) { root.jhLegacyOpenDataType = root.jhOpenDataType || null; root.jhOpenDataType = mine; } }
  doc.addEventListener("keydown", function (e) { if (e.key === "Escape" && menu && menu.classList.contains("on")) closeMenu(); });

  // ---------------------------------------------------------------- the top bar: search box always open, two candles at its end
  function dressButton() {
    var b = doc.getElementById("btn-dtype");
    if (!b || b.getAttribute("data-dm") === "1") return;
    b.setAttribute("data-dm", "1");
    b.innerHTML = CANDLES;
    b.title = "Switch data: chart, fundamentals, filings, smart money, industry ETF, watch";
    b.setAttribute("aria-label", "Switch data");
    b.setAttribute("aria-haspopup", "menu");
    var s = doc.getElementById("symin");
    if (s && !s.getAttribute("data-dm")) { s.setAttribute("data-dm", "1"); s.placeholder = "Search"; }
  }
  var css = doc.createElement("style");
  css.id = "jh-dock-more-css";
  css.textContent =
    "#legend .leg-sym{pointer-events:auto;cursor:pointer;width:fit-content}" +
    "#tv-symwrap>.tv-symchip{order:0}#tv-symwrap>label.tab-search{order:1}#tv-symwrap>#btn-dtype{order:2}#tv-symwrap>*{order:3}" +
    // Dec 15 2026 (Khalid, 20:08 UTC): "remove the search symbol, ISIN, CUSIP from chart. And leave the ability to switch and search by clicking the name".
    // The box stays in the page (other scripts read its value) but is never shown; the ticker name in the top bar and over the chart opens the search.
    "#tfbar #tv-symwrap>label.tab-search,#tv-symwrap>label.tab-search,#tfbar #tv-symwrap.searching>label.tab-search,#tfbar #tv-symwrap>#tab-search{display:none!important}" +
    "#tfbar #tv-symwrap.searching>.tv-symchip,#tv-symwrap.searching>.tv-symchip{display:inline-flex!important}" +
    "#tv-symwrap>.tv-symchip{cursor:pointer}" +
    "#tfbar #tv-symwrap>#btn-dtype,#tv-symwrap>#btn-dtype{width:34px;height:34px;margin:0 6px 0 4px;border:1px solid #2a2e39;border-radius:4px;background:#0c0d10;color:#d1d4dc;display:inline-flex;align-items:center;justify-content:center}" +
    "#tv-symwrap>#btn-dtype:hover{background:#1e222d;color:" + AMB + "}" +
    "#tfbar #tv-symwrap.searching,#tfbar #tv-symwrap.tv-symwrap.searching{min-width:0}" +
    "#jh-dtm{position:fixed;z-index:9999;display:none;min-width:240px;max-width:300px;overflow:auto;background:#0b0c0f;border:1px solid #2a2e39;border-radius:6px;padding:4px 0 6px;box-shadow:0 10px 28px rgba(0,0,0,.6);font-size:13px}" +
    "#jh-dtm.on{display:block}" +
    "#jh-dtm .dtm-h{padding:6px 14px 4px;font-weight:700;color:#d1d4dc}" +
    "#jh-dtm .dtm-l{padding:9px 14px 3px;font-size:10px;letter-spacing:.08em;color:#787b86;font-weight:700}" +
    "#jh-dtm button{display:block;width:100%;text-align:left;border:0;background:none;color:#d1d4dc;font:inherit;padding:6px 14px 6px 22px;cursor:pointer}" +
    "#jh-dtm button:hover{background:#1e222d}" +
    "#jh-dtm button.on{color:" + AMB + ";box-shadow:inset 3px 0 0 " + AMB + "}" +
    "#jh-dp .dm-rb{display:inline-block;position:relative;width:80px;height:6px;border-radius:3px;background:linear-gradient(90deg,rgba(242,54,69,.5),rgba(106,100,85,.35),rgba(8,153,129,.5));vertical-align:middle}" +
    "#jh-dp .dm-rb b{position:absolute;top:-3px;width:3px;height:12px;border-radius:1px}" +
    "#jh-dp .dm-big{display:flex;align-items:center;gap:12px;margin:2px 0 8px}#jh-dp .dm-big b{font-size:26px;font-variant-numeric:tabular-nums}#jh-dp .dm-big span{font-size:13px;color:#e8e0cc}" +
    "#jh-dp .dm-big .dm-rb{width:160px;height:8px}" +
    "#jh-dp td.wrap{white-space:normal;color:#b5ad99;font-size:11px;text-align:left}" +
    "#jh-dp .dm-two{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:10px;align-items:start}" +
    "#jh-dp .dm-card{background:var(--raised,#0C0B09);border-radius:6px;padding:6px 8px;min-width:0}" +
    "#jh-dp .dm-card>h4:first-child{margin-top:2px}" +
    "#jh-dp .dm-line{display:flex;flex-wrap:wrap;gap:4px 14px;align-items:center;margin:2px 0 8px;font-size:12px}#jh-dp .dm-line b{color:#e8e0cc}";
  (doc.head || doc.documentElement).appendChild(css);

  // ---------------------------------------------------------------- data
  var J = {};
  function getJSON(path) {
    if (!(path in J)) J[path] = root.fetch(path.charAt(0) === "/" || /^https:/.test(path) ? path : "/" + path, { cache: "no-cache" }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; });
    return J[path];
  }
  function unpack(buf) {
    var b = new Uint8Array(buf);
    if (b.length > 2 && b[0] === 0x1f && b[1] === 0x8b) {
      if (!root.DecompressionStream) return Promise.resolve(null);
      return new root.Response(new root.Blob([b]).stream().pipeThrough(new root.DecompressionStream("gzip"))).text().then(JSON.parse);
    }
    return Promise.resolve(JSON.parse(new root.TextDecoder("utf-8").decode(b)));
  }
  function getGz(path) {
    if (!(path in J)) J[path] = root.fetch("/" + path, { cache: "no-cache" }).then(function (r) { return r.ok ? r.arrayBuffer().then(unpack) : null; }).catch(function () { return null; });
    return J[path];
  }
  function variants(t) { var v = [t]; if (t.indexOf(".") > 0) v.push(t.replace(".", "-")); if (t.indexOf("-") > 0) v.push(t.replace("-", ".")); return v; }
  function firstOf(t, make, gz) {
    var v = variants(t), i = 0;
    function next() { if (i >= v.length) return Promise.resolve(null); var p = make(v[i++]); return (gz ? getGz(p) : getJSON(p)).then(function (d) { return d || next(); }); }
    return next();
  }
  function smart(t) { return firstOf(t, function (x) { return "data/smart-money-footprints/t/" + encodeURIComponent(x) + ".json"; }); }
  function inst(t) { return firstOf(t, function (x) { return "data/institutions/t/" + encodeURIComponent(x) + ".json"; }); }
  function etfStock(t) { return firstOf(t, function (x) { return "data/etf-universe/s/" + encodeURIComponent(x) + ".json"; }); }
  function compare(t) { return firstOf(t, function (x) { return "data/stock-compare/t/" + encodeURIComponent(x) + ".json"; }); }
  function fundamentals(t) { return firstOf(t, function (x) { return "data/warm/fundamentals-history/t/" + encodeURIComponent(x) + ".json.gz"; }, true); }
  function insiders(t) { return getJSON(PROXY + "/edgar-insiders/" + encodeURIComponent(t) + ".json"); }
  var intelP = null;
  function intel() { if (!intelP) intelP = getJSON("data/sec-filings-intel.json"); return intelP; }
  // the stock's industry fund: the one picked in the Industry ETF tab, else the fund stock-compare names, else the sector fund
  function fundFor(t, C, sm) {
    var R = root.JHDockResearch, pickd = R && R.ST && R.ST.etfPick && R.ST.etfPick[t];
    if (pickd) return pickd;
    if (C && C.fund && C.fund.t && C.fund.t !== t) return C.fund.t;
    var sec = (C && C.sector) || (sm && sm.sec);
    return SECTOR_ETF[sec] || null;
  }

  // ---------------------------------------------------------------- Smart money
  function legsTable(x) {
    var legs = (x && x.legs) || {}, keys = Object.keys(legs);
    if (!keys.length) return "";
    keys.sort(function (a, b) { return (legs[b].weight || 0) - (legs[a].weight || 0); });
    return "<table class=dr-t><tr><th>Footprint</th><th>Weight</th><th>Read</th><th>Score</th><th>What it saw</th></tr>" + keys.map(function (k) {
      var g = legs[k], s = fin(g.s) ? 100 * g.s : null;
      return "<tr><td>" + esc(g.label || k) + "</td><td>" + Math.round((g.weight || 0) * 100) + "%</td><td>" + readBar(s) + "</td><td class='" + ud(s) + "'>" + (fin(s) ? sign(s, Math.abs(s).toFixed(0)) : DASH) + "</td><td class=wrap>" + esc(g.why || "") + "</td></tr>";
    }).join("") + "</table>";
  }
  function smartTab(t, x, T, S, fundT, fx, lead) {
    var h = "";
    if (!x && !T && !S) return note("No smart money footprints, 13F managers or ETF holdings are published for " + esc(t) + ".");
    if (x) {
      var labels = function (list) { return (list || []).map(function (k) { return ((x.legs || {})[k] || {}).label || k; }).join(", ") || "none"; };
      h += "<h4>Smart money footprint · " + esc(x.as_of || "") + "</h4><div class=dm-big><b class='" + ud(x.score) + "'>" + (fin(x.score) ? sign(x.score, Math.abs(x.score).toFixed(0)) : DASH) + "</b>" + readBar(x.score) +
        "<span>" + esc(x.verdict || verdictOf(x.score)) + (fin(x.prev_score) ? " <small style='color:" + MUT + "'>· previous run " + sign(x.prev_score, Math.abs(x.prev_score).toFixed(0)) + "</small>" : "") + "</span></div>" +
        "<div class=dp-grid>" + tile("Bullish or bearish", esc(verdictOf(x.score)), ud(x.score), "From the weighted footprints below, -100 to +100") +
        tile("Footprints buying", String((x.buying || []).length), "jup", labels(x.buying)) + tile("Footprints selling", String((x.selling || []).length), "jdn", labels(x.selling)) +
        tile("Market value", money(x.mcap)) + "</div>";
      h += "<h4>Every footprint</h4><div class=dr-scroll>" + legsTable(x) + "</div>";
    }
    // money in and out
    var e5 = etfLookThrough(S, "fund_flow_5d_usd"), s = T && T.summary, legs = (x && x.legs) || {};
    var rows = [];
    if (e5) rows.push(["ETFs holding it", "5 days", money(e5.usd, true), e5.usd, "each fund's money in or out times " + esc(t) + "'s weight in it, " + e5.n + " funds"]);
    if (legs.etf) rows.push(["ETF creations (footprint)", "20 days", DASH, null, esc(legs.etf.why || "")]);
    if (s) rows.push(["13F managers", esc(T.period || "last quarter"), money(s.net_usd, true), s.net_usd, "bought " + money(s.bought_usd) + ", sold " + money(s.sold_usd) + "; " + count(s.added) + " added, " + count(s.cut) + " cut, " + count(s.new) + " new, " + count(s.closed) + " sold all"]);
    if (legs.funds) rows.push(["Mutual funds (N-PORT)", "last quarter", DASH, null, esc(legs.funds.why || "")]);
    if (legs.insiders) rows.push(["Insiders (Form 4)", "45 days", DASH, null, esc(legs.insiders.why || "")]);
    if (legs.activist || legs.holders13dg || legs["13dg"]) { var a = legs.activist || legs.holders13dg || legs["13dg"]; rows.push(["5% holders (13D/G)", "45 days", DASH, null, esc(a.why || "")]); }
    if (legs.buyback) rows.push(["Company buyback", "1 year", DASH, null, esc(legs.buyback.why || "")]);
    if (x && x.dark_pool && fin(x.dark_pool.ats)) rows.push(["Dark pool trading", "week of " + esc(x.dark_pool.wk || ""), money(x.dark_pool.ats), null, pl(x.dark_pool.ats_pct) + " of volume (4-week " + pl(x.dark_pool.ats_pct_4w) + "), " + pc(x.dark_pool.ats_chg) + " on the week before"]);
    if (rows.length) h += "<h4>Money in and out</h4><table class=dr-t><tr><th>Who</th><th>Over</th><th>Net</th><th>Detail</th></tr>" + rows.map(function (r) {
      return "<tr><td>" + r[0] + "</td><td>" + r[1] + "</td><td class='" + ud(r[3]) + "'>" + r[2] + "</td><td class=wrap>" + r[4] + "</td></tr>";
    }).join("") + "</table>";
    // accumulation and distribution on the tape
    var td = x && x.tape_detail;
    if (td) h += "<h4>Accumulating or distributing · tape " + esc(td.date || "") + "</h4><div class=dp-grid>" +
      tile("Tape read", fin(td.score) ? sign(td.score, Math.abs(td.score).toFixed(0)) : DASH, ud(td.score), (td.label || "") + (td.grade ? ", grade " + td.grade : "")) +
      tile("Reads as", esc(String(td.label || DASH).toLowerCase())) +
      tile("Money flow 21d", fin(td.cmf21) ? pc(100 * td.cmf21, 1) : DASH, ud(td.cmf21), "Chaikin money flow over 21 sessions") +
      tile("Money flow 63d", fin(td.cmf63) ? pc(100 * td.cmf63, 1) : DASH, ud(td.cmf63)) +
      tile("Up/down volume 50d", fin(td.ud50) ? td.ud50.toFixed(2) : DASH, fin(td.ud50) ? (td.ud50 >= 1 ? "jup" : "jdn") : "") +
      tile("Accumulation days", fin(td.acc_days) ? String(td.acc_days) : DASH, "jup") + tile("Distribution days", fin(td.dist_days) ? String(td.dist_days) : DASH, "jdn") +
      tile("Change in 21 days", fin(td.delta_21) ? sign(td.delta_21, Math.abs(td.delta_21).toFixed(0)) : DASH, ud(td.delta_21)) + "</div>" +
      (legs.marks ? note("Campaign marks: " + esc(String(legs.marks.why || "").replace(/^marks:\s*/i, ""))) : "");
    // concentration in professional portfolios
    var con = concentration(T);
    if (s || S) {
      h += "<h4>Concentration in professional portfolios</h4><div class=dp-grid>" +
        (s ? tile("13F managers holding", count(s.holders), ud(s.holders - s.holders_before), "Quarter before: " + count(s.holders_before)) + tile("Of shares out (13F)", pl(s.pct_out, 1)) +
          tile("Held, value (13F)", money(s.value)) + tile("Put / call holders", count(s.put_holders) + " / " + count(s.call_holders), "", "Put shares " + count(s.put_sh) + ", call shares " + count(s.call_sh)) : "") +
        (con ? tile("Largest manager", pl(con.top1, 1), "", "Share of all 13F value held by the largest manager") + tile("Largest 5", pl(con.top5, 1)) + tile("Largest 10", pl(con.top10, 1), "", "Share of all 13F value held by the 10 largest managers") : "") +
        (S ? tile("ETFs holding it", count(S.n_funds), "", money(S.etf_value_usd) + " held") + tile("Of shares out (ETFs)", pl(S.pct_of_shares_out, 2)) : "") + "</div>";
      if (T && T.holders && T.columns) {
        var ci = function (n) { return T.columns.indexOf(n); };
        h += "<table class=dr-t><tr><th>Largest holders</th><th>Value</th><th>Of 13F total</th><th>Change</th></tr>" + T.holders.slice(0, 8).map(function (r) {
          var v = r[ci("value_usd")], chg = r[ci("change_usd")], st = r[ci("status")];
          return "<tr><td title='" + esc(r[ci("manager")]) + "'>" + esc(String(r[ci("manager")]).slice(0, 32)) + "</td><td>" + money(v) + "</td><td>" + (s && fin(v) && s.value ? pl(100 * v / s.value, 2) : DASH) + "</td><td class='" + ud(chg) + "'>" + (st === "new" ? "new" : st === "closed" ? "sold all" : money(chg, true)) + "</td></tr>";
        }).join("") + "</table>";
      }
    }
    // the short side
    if (x && (x.short || x.borrow || x.ftd)) {
      var sh = x.short || {}, br = x.borrow || {}, fd = x.ftd || {};
      h += "<h4>The short side</h4><div class=dp-grid>" + tile("Shares short", count(sh.shares), "", sh.settlement ? "Settled " + sh.settlement : "") + tile("Of the float", pl(sh.pct_float, 2)) +
        tile("Days to cover", fin(sh.days_to_cover) ? sh.days_to_cover.toFixed(1) : DASH) + tile("Borrow fee", fin(br.fee) ? br.fee.toFixed(2) + "%" : DASH, "", fin(br.available) ? count(br.available) + " shares on offer" : "") +
        tile("Fails to deliver", money(fd.usd), "", fd.sh ? count(fd.sh) + " shares" : "") + "</div>";
    }
    if (x && x.congress && x.congress.length) h += "<h4>Congress</h4><table class=dr-t><tr><th>Who</th><th>Trade</th><th>Amount</th><th>Date</th></tr>" + x.congress.slice(0, 8).map(function (c) {
      return "<tr><td>" + esc(c.who || c.filer || "") + "</td><td>" + esc(c.type || "") + "</td><td>" + esc(c.amount || "") + "</td><td>" + esc(c.date || c.tx_date || "") + "</td></tr>";
    }).join("") + "</table>";
    // its industry fund
    if (fundT) {
      h += "<h4>Industry fund " + symLink(fundT) + "</h4>";
      if (!fx) h += note("No smart money read is published for " + esc(fundT) + ".");
      else {
        var f = fx.fund || {};
        h += "<div class=dm-line><b class='" + ud(fx.score) + "'>" + (fin(fx.score) ? sign(fx.score, Math.abs(fx.score).toFixed(0)) : DASH) + "</b>" + readBar(fx.score) + "<span>" + esc(fx.verdict || verdictOf(fx.score)) + "</span></div>" +
          (f.as_of ? "<div class=dp-grid>" + tile("Money in, 1 day", money(f.w1, true), ud(f.w1)) + tile("5 days", money(f.w5, true), ud(f.w5), pc(f.p5, 2) + " of the fund") +
            tile("20 days", money(f.w20, true), ud(f.w20), pc(f.p20, 2) + " of the fund") + tile("60 days", money(f.w60, true), ud(f.w60)) + "</div>" +
            note("Creations and redemptions to " + esc(f.as_of) + "; assets " + money(f.aum) + (f.issuer ? ", " + esc(f.issuer) : "") + (f.run ? "; " + (f.run > 0 ? "money in" : "money out") + " " + Math.abs(f.run) + " days running" : "") + ".") : "") +
          "<div class=dr-scroll>" + legsTable(fx) + "</div>" + leadersLine(fundT, lead) + note("More on the fund, its leaders and beta in the <a href='#' data-dr='etf=" + esc(fundT) + "'>Industry ETF</a> tab.");
      }
    }
    return h + note("Each footprint keeps its own clock: the tape and ETF flows are daily, insiders and 5% holders cover 45 days, 13F and fund holdings are the last reported quarter (filed up to 45 days after it). <a href='/smart-money-footprints.html?t=" + encodeURIComponent(t) + "' target=_blank rel=noopener>Smart money footprints page</a>.");
  }

  // the fund's leaders: its largest holdings that are market leaders (amber), largest first; else its largest holdings
  function leadersLine(fundT, lead) {
    if (!lead || !lead.length) return "";
    return "<div class=dm-line><span>Leaders of " + esc(fundT) + ":</span>" + lead.map(function (r) {
      return "<span class=dr-ld>" + symLink(r[0]) + " " + (fin(r[2]) ? r[2].toFixed(1) + "%" : "") + "</span>";
    }).join("") + "</div>";
  }
  function fundLeadersOf(fundT) {
    var R = root.JHDockResearch;
    if (!fundT || !R || !R.fundLeaders) return Promise.resolve(null);
    return Promise.all([getJSON("data/etf-universe/f/" + encodeURIComponent(fundT) + ".json"), getJSON("data/stock-order.json")]).then(function (x) {
      var L = {}; ((x[1] && x[1].leaders) || []).forEach(function (k) { L[String(k).toUpperCase()] = true; });
      return x[0] ? R.fundLeaders(x[0], L, 6) : null;
    }).catch(function () { return null; });
  }

  // ---------------------------------------------------------------- Filings
  function filingsTab(t, F, ins, I) {
    var h = "", reps = periodicReports(F);
    h += "<div class=dm-line><b>" + esc((F && F.name) || t) + "</b><a href='https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&amp;CIK=" + encodeURIComponent(t) + "&amp;owner=include&amp;count=40' target=_blank rel=noopener>Every filing on SEC EDGAR ↗</a></div>";
    if (reps.length) {
      h += "<h4>Annual and quarterly reports · " + reps.length + "</h4><div class=dr-scroll><table class=dr-t><tr><th>Filed</th><th>Form</th><th>Period</th><th>Revenue</th><th>Net income</th></tr>" + reps.slice(0, 24).map(function (r) {
        return "<tr><td>" + esc(r.date) + "</td><td>" + esc(r.form) + "</td><td>" + esc(r.period) + "</td><td>" + money(r.rev) + "</td><td class='" + ud(r.ni) + "'>" + money(r.ni) + "</td></tr>";
      }).join("") + "</table></div>" + (reps.length > 24 ? note("The " + (reps.length - 24) + " older reports are in the Financials tab, period by period.") : "");
    } else h += note("No 10-K or 10-Q figures are published for " + esc(t) + " (funds and foreign companies file other forms).");
    if (ins && !ins.error) {
      var tx = (ins.transactions || []).slice().sort(function (a, b) { return a.date < b.date ? 1 : -1; });
      var net = (+ins.total_dollars_buy || 0) - (+ins.total_dollars_sell || 0);
      h += "<h4>Insider trades · SEC Form 4 · last 90 days</h4><div class=dp-grid>" + tile("Buys", String(+ins.n_buys || 0), "jup", money(+ins.total_dollars_buy || 0)) +
        tile("Sales", String(+ins.n_sells || 0), "jdn", money(+ins.total_dollars_sell || 0)) + tile("Net", money(net, true), ud(net)) + tile("Checked", esc(String(ins.generated_at || "").slice(0, 10) || DASH)) + "</div>";
      if (tx.length) h += "<table class=dr-t><tr><th>Date</th><th>Insider</th><th>Role</th><th>Type</th><th>Shares</th><th>Value</th></tr>" + tx.slice(0, 15).map(function (x) {
        var b = x.direction === "BUY", v = fin(+x.value) ? +x.value : fin(+x.shares) && fin(+x.price) ? +x.shares * +x.price : null;
        return "<tr><td>" + esc(String(x.date || "").slice(0, 10)) + "</td><td title='" + esc(x.filer) + "'>" + esc(String(x.filer || "").slice(0, 22)) + "</td><td title='" + esc(x.role) + "'>" + esc(String(x.role || "").replace(/^Officer · /, "").slice(0, 16)) + "</td><td class='" + (b ? "jup" : "jdn") + "'>" + (b ? "Buy" : x.direction === "TAX_SELL" ? "Tax sale" : "Sale") + "</td><td>" + count(+x.shares) + "</td><td class='" + (b ? "jup" : "jdn") + "'>" + money(fin(v) ? (b ? v : -v) : null) + "</td></tr>";
      }).join("") + "</table>";
      else h += note("No open-market insider buys or sales filed in the last 90 days.");
    } else h += "<h4>Insider trades · SEC Form 4</h4>" + note("No Form 4 data for " + esc(t) + ".");
    var row = I && (I.all_tickers || []).filter(function (r) { return String(r.ticker || "").toUpperCase() === t; })[0];
    h += "<h4>Filing events found by the SEC search" + (I && I.lookback_days ? " · last " + esc(I.lookback_days) + " days" : "") + "</h4>";
    if (row && row.events && row.events.length) {
      h += "<table class=dr-t><tr><th>Filed</th><th>Form</th><th>What</th><th>Read</th></tr>" + row.events.slice(0, 12).map(function (e) {
        var u = secUrl(e.filing_url), what = e.signal_label || e.label || e.signal || e.desc || "";
        return "<tr><td>" + esc(e.filed_at || "") + "</td><td>" + (u ? "<a href='" + esc(u) + "' target=_blank rel=noopener>" + esc(e.form || "filing") + " ↗</a>" : esc(e.form || "")) + "</td><td class=wrap>" + esc(String(what).slice(0, 120)) + "</td><td class='" + (e.direction === "bullish" || e.bullish ? "jup" : e.direction === "bearish" || e.bearish ? "jdn" : "") + "'>" + esc(e.direction || e.severity || "") + "</td></tr>";
      }).join("") + "</table>" + note("Matches from the SEC full-text search; the engine marks each as a candidate it has not verified.");
    } else h += note(I ? "None for " + esc(t) + " in the search window." : "The SEC search results could not be read just now.");
    return h + note("Report dates and figures from the company's own XBRL filings with the SEC; Form 4 trades from EDGAR (grants, option exercises and gifts left out).");
  }

  // ---------------------------------------------------------------- Watch
  function watchHtml(t, x, fundT, fx) {
    var line = function (sym, d) {
      return "<div class=dm-line><b>" + symLink(sym) + "</b>" + (d ? "<span class='" + ud(d.score) + "'>smart money " + (fin(d.score) ? sign(d.score, Math.abs(d.score).toFixed(0)) : DASH) + "</span>" + readBar(d.score) + "<span>" + esc(d.verdict || verdictOf(d.score)) + "</span>" +
        (d.tape_detail ? "<span>tape " + esc(String(d.tape_detail.label || "").toLowerCase()) + "</span>" : "") : "<span style='color:" + MUT + "'>no smart money read</span>") + "</div>";
    };
    return "<div class=dm-two><div class=dm-card>" + line(t, x) + "<div class=dm-watchc data-dm-watch='" + esc(t) + "'>" + note("Loading the details for " + esc(t) + "…") + "</div></div>" +
      (fundT ? "<div class=dm-card>" + line(fundT, fx) + "<div class=dm-watchc data-dm-watch='" + esc(fundT) + "'>" + note("Loading the details for " + esc(fundT) + "…") + "</div></div>" : "") + "</div>" +
      note("The same details as the side bar, for " + esc(t) + (fundT ? " and its industry fund " + esc(fundT) + " (change the fund in the Industry ETF tab)" : "") + ".");
  }
  var sigP = null;
  function signalsReady() {
    if (root.JHTvSignals) return Promise.resolve(root.JHTvSignals);
    if (!sigP) sigP = new Promise(function (res) {
      if (doc.querySelector('script[src*="jh-tv-signals.js"]')) { var n = 0, iv = setInterval(function () { if (root.JHTvSignals || ++n > 40) { clearInterval(iv); res(root.JHTvSignals || null); } }, 150); return; }
      var s = doc.createElement("script"); s.src = "/jh-tv-signals.js?v=20261214l"; s.async = true;
      s.onload = function () { res(root.JHTvSignals || null); }; s.onerror = function () { res(null); };
      doc.head.appendChild(s);
    });
    return sigP;
  }
  function detailsReady() {
    if (root.JHTvDetails) return Promise.resolve(root.JHTvDetails);
    return new Promise(function (res) {
      if (!doc.querySelector('script[src*="jh-tv-details.js"]')) { var s = doc.createElement("script"); s.src = "/jh-tv-details.js?v=20261006e"; s.async = true; doc.head.appendChild(s); }
      var n = 0, iv = setInterval(function () { if (root.JHTvDetails || ++n > 60) { clearInterval(iv); res(root.JHTvDetails || null); } }, 150);
    });
  }
  // the details card's look is written for the watchlist (#jhwl); the same rules, scoped to the Watch tab's cards
  // Rule by rule: only selectors that start at the watchlist root (#jhwl) are copied, so a rule written for
  // the page around the watchlist (e.g. "#watch.jhwl-on>:not(#jhwl)") is never rewritten into one that hides it.
  var DM_SCOPE = "#jh-dp .dm-watchc";
  function splitTop(str, ch) {
    var out = [], depth = 0, cur = "";
    for (var i = 0; i < str.length; i++) {
      var c = str[i];
      if (c === "(" || c === "[") depth++;
      else if (c === ")" || c === "]") depth--;
      if (c === ch && depth === 0) { out.push(cur); cur = ""; } else cur += c;
    }
    out.push(cur);
    return out;
  }
  function scopeSel(sel) {
    var t = sel.trim(), m = /^#jhwl(?![\w-])/.exec(t);
    if (!m) return null;
    var rest = t.slice(5);
    if (/^ \.wl-det(?![\w-])/.test(rest)) rest = rest.slice(8);
    return DM_SCOPE + rest;
  }
  function scopeCss(text) {
    var src = String(text), out = "", i = 0;
    while (i < src.length) {
      var open = src.indexOf("{", i);
      if (open < 0) break;
      var head = src.slice(i, open).trim(), depth = 1, j = open + 1;
      while (j < src.length && depth) { if (src[j] === "{") depth++; else if (src[j] === "}") depth--; j++; }
      var body = src.slice(open + 1, j - 1);
      i = j;
      if (!head) continue;
      if (head[0] === "@") {
        if (/^@(container|media|supports)/.test(head)) { var inner = scopeCss(body); if (inner) out += head + "{" + inner + "}"; }
        continue;
      }
      var sels = splitTop(head, ","), kept = [], root = false;
      sels.forEach(function (x) {
        if (/^#jhwl$/.test(x.trim())) { root = true; return; }
        var y = scopeSel(x); if (y) kept.push(y);
      });
      if (kept.length) out += kept.join(",") + "{" + body + "}";
      if (root) { // only the colour variables of the root rule
        var vars = splitTop(body, ";").filter(function (d) { return /^\s*--/.test(d); });
        if (vars.length) out += DM_SCOPE + "{" + vars.join(";") + "}";
      }
    }
    return out;
  }
  function watchCss() {
    var src = Array.prototype.filter.call(doc.querySelectorAll("style"), function (st) { return st.id !== "jh-dm-tvd-css" && st.textContent.indexOf("#jhwl") >= 0; });
    var text = src.map(function (st) { return st.textContent; }).join("\n"), have = doc.getElementById("jh-dm-tvd-css");
    if (have && have.getAttribute("data-n") === String(text.length)) return;
    if (!have) { have = doc.createElement("style"); have.id = "jh-dm-tvd-css"; (doc.head || doc.documentElement).appendChild(have); }
    have.setAttribute("data-n", String(text.length));
    have.textContent = scopeCss(text) + DM_SCOPE + "{display:block;max-height:none;overflow:visible;padding:4px 0;background:transparent}";
  }
  function mountWatch(A, ok) {
    var body = A.body && A.body();
    if (!body || !ok()) return;
    detailsReady().then(function (D) {
      if (!ok() || !D) return;
      watchCss();
      Array.prototype.forEach.call(body.querySelectorAll("[data-dm-watch]"), function (host) {
        var sym = host.getAttribute("data-dm-watch");
        var barsP = A.bars(sym);
        barsP.then(function (d) {
          if (!ok() || !host.isConnected) return;
          try {
            D.render(host, { id: sym, sym: sym, info: sym, q: quoteFromBars(d) || {}, color: "#2a2e39", name: sym,
              bars: function () { return barsP; }, barsFor: function (s2) { return A.bars(s2); }, sigReady: signalsReady(),
              act: { chart: function () { if (root.jhOpenSymbol) root.jhOpenSymbol(sym); }, goto: function (s2) { if (root.jhOpenSymbol) root.jhOpenSymbol(s2); },
                compare: function () { if (root.jhAddCompare) root.jhAddCompare(sym); } } });
          } catch (e) { host.innerHTML = note("Could not draw the details for " + esc(sym) + "."); }
          watchCss(); // the card adds its own style sheet on first use
        });
      });
    });
  }

  // ---------------------------------------------------------------- wiring
  function init(dp) {
    var A = dp.api;
    dp.add("smart", "Smart money", function (sym, api, ok) {
      var t = plain(sym);
      if (!t) return note("Smart money reads fund and filing data, so it needs a stock or fund ticker. " + esc(sym) + " is not one.");
      return Promise.all([smart(t), inst(t), etfStock(t), compare(t)]).then(function (x) {
        if (!ok()) return null;
        var fundT = x[0] && x[0].kind === "etf" ? null : fundFor(t, x[3], x[0]);
        return Promise.all([fundT ? smart(fundT) : Promise.resolve(null), fundLeadersOf(fundT)]).then(function (y) { return ok() ? smartTab(t, x[0], x[1], x[2], fundT, y[0], y[1]) : null; });
      });
    }, "inst");
    dp.add("filings", "Filings", function (sym, api, ok) {
      var t = plain(sym);
      if (!t) return note("Filings need a company ticker. " + esc(sym) + " is not one.");
      return Promise.all([fundamentals(t), insiders(t), intel()]).then(function (x) { return ok() ? filingsTab(t, x[0], x[1], x[2]) : null; });
    }, "val");
    dp.add("watch", "Watch", function (sym, api, ok) {
      var t = plain(sym);
      if (!t) return note("Watch needs a stock or fund ticker. " + esc(sym) + " is not one.");
      return Promise.all([smart(t), compare(t)]).then(function (x) {
        if (!ok()) return null;
        var fundT = x[0] && x[0].kind === "etf" ? null : fundFor(t, x[1], x[0]);
        return (fundT ? smart(fundT) : Promise.resolve(null)).then(function (fx) {
          if (!ok()) return null;
          setTimeout(function () { mountWatch(A, ok); }, 0);
          return watchHtml(t, x[0], fundT, fx);
        });
      });
    }, "peers");
  }
  // ---------------------------------------------------------------- double-click the ticker name to search another one
  // Khalid (Dec 14 2026, 14:31 UTC): "on the chart on top after a name is pulled if i doublt click on the name.it should pull the search bar so i can
  // search other names". The name over the chart ("AAPL · D") and the name in the top bar both open the search box, emptied and ready to type in.
  // Dec 15: the top search box is gone, so the name opens the search window itself (the same one the top-bar name opens).
  function openSearch(e) {
    var chip = doc.getElementById("symchip");
    var s = doc.getElementById("symin");
    if (!chip && !s) return false;
    if (e) { e.preventDefault(); e.stopPropagation(); }
    if (s) s.value = "";
    if (chip && typeof chip.onclick === "function") chip.onclick({ preventDefault: function () {} });
    else if (s && typeof s.onclick === "function") s.onclick();
    var box = doc.getElementById("symsearch"), inp = doc.getElementById("ssin");
    if (box && /\bon\b/.test(box.className || "") && inp) { try { inp.focus(); inp.select(); } catch (x) {} }
    return true;
  }
  // one click on the name over the chart ("MSTR · D") opens the search too; its small buttons (◆ info, × hide) keep their own jobs.
  // The legend is redrawn while the mouse moves, so a "click" on it can land on its parent; act on the press and release instead.
  var legDown = null, lastOpen = 0;
  function openOnce(e) { if (Date.now() - lastOpen < 450) return; lastOpen = Date.now(); openSearch(e); }
  doc.addEventListener("mousedown", function (e) {
    legDown = null;
    if (e.button !== 0 || !(e.detail <= 1)) return;
    var t = e.target && e.target.closest ? e.target.closest("#legend .leg-sym") : null;
    if (t && !(e.target.closest && e.target.closest("button"))) legDown = { x: e.clientX, y: e.clientY, t: Date.now() };
  }, true);
  doc.addEventListener("mouseup", function (e) {
    var d = legDown; legDown = null;
    if (!d || e.button !== 0 || Date.now() - d.t > 800 || Math.abs(e.clientX - d.x) > 6 || Math.abs(e.clientY - d.y) > 6) return;
    openOnce(e);
  }, true);
  doc.addEventListener("click", function (e) {
    // the search window just opened under the pointer: the click that ends the same press (or a quick second press) must not close it
    var ss = doc.getElementById("symsearch");
    if (ss && e.target === ss && Date.now() - lastOpen < 700) { e.preventDefault(); e.stopImmediatePropagation(); return; }
    if (e.target && e.target.closest && e.target.closest("#symchip")) { lastOpen = Date.now(); return; }
    var t = e.target && e.target.closest ? e.target.closest("#legend .leg-sym") : null;
    if (!t || (e.target.closest && e.target.closest("button"))) return;
    openOnce(e);
  }, true);
  doc.addEventListener("dblclick", function (e) {
    var t = e.target && e.target.closest ? e.target.closest("#legend .leg-sym,#symchip") : null;
    if (t) openOnce(e);
  }, true);
  // Dec 14 15:41 UTC (his photo from the app showed the name highlighted, no search): also act on the second press itself, so a legend redrawn
  // between the two clicks, or text selection, cannot swallow the double-click.
  doc.addEventListener("mousedown", function (e) {
    if (!(e.detail >= 2) || e.button !== 0) return;
    var t = e.target && e.target.closest ? e.target.closest("#legend .leg-sym,#symchip") : null;
    if (t && !(e.target.closest && e.target.closest("button"))) openOnce(e);
  }, true);
  function boot(n) {
    claim();
    dressButton();
    var dp = root.jhDockPlus;
    if (dp && dp.add && dp.api && root.JHDockResearch) { init(dp); after(0); return; }
    if ((n || 0) < 120) setTimeout(function () { boot((n || 0) + 1); }, 300);
  }
  // keep the button dressed and the menu ours while the page settles (other scripts load after this one)
  function after(n) { claim(); dressButton(); if (n < 40) setTimeout(function () { after(n + 1); }, 750); }
  root.JHDockMore = { MENU: MENU, concentration: concentration, etfLookThrough: etfLookThrough, periodicReports: periodicReports, quoteFromBars: quoteFromBars,
    secUrl: secUrl, scopeCss: scopeCss, verdictOf: verdictOf, smartTab: smartTab, filingsTab: filingsTab, watchHtml: watchHtml, fundFor: fundFor, openMenu: openMenu, pick: pick, openSearch: openSearch };
  boot(0);
})(typeof window !== "undefined" ? window : this);
