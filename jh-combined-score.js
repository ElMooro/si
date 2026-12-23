/* jh-combined-score.js 1.0.0 (2026-12-19) - the page behind /combined-score.html.
   Khalid, 2026-12-19 14:02 UTC, on a list of six (combined score, risk parity and hierarchical risk parity, Black-Litterman,
   trend-following fund replica, earnings surprise drift, alerts when a tested signal fires): "Build all six".
   Reads /data/combined-score.json, /data/combined-score/history.json, /data/combined-score/trend.json,
   /data/combined-score/earnings.json, /data/combined-score/stocks.json, /data/signal-alerts.json (engine
   justhodl-combined-score, daily 04:05 UTC) and /data/portfolio-builder.json (risk parity and the score portfolio).
   Draws today's read for the S&P 500 and every market (S&P 500 first, leaders next), the tools and their weights, the tested
   record (1996-2010 where the weights were set, 2011 onward untouched) with growth of $1 and a change-on-a-year view, the
   S&P 500's score since 1996, stocks, the trend-fund replica, the earnings drift test, the signal alerts and the allocation
   methods. Pure helpers are exported for tests/combined-score-page.test.js. */
(function () {
  "use strict";
  var VERSION = "1.0.0";
  var COL = { up: "#22c55e", dn: "#ef4444", amber: "#f59e0b", blue: "#42a5f5", grey: "#8c8c8c", acc: "#F0B429", cyan: "#00e5ff" };
  var TOOL_SHORT = { mom: "12-1 momentum", tsm: "1/3/12-month trend", trend: "10-month average", high: "12-month high", rev: "reversal",
    lowvol: "calm", carry: "carry", vrp: "VRP", credit: "credit trend", vts: "VIX curve", liq: "net liquidity", blead: "beta vs leaders", rai: "risk appetite" };

  function num(x) { return typeof x === "number" && isFinite(x); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pc(x, nd) { return num(x) ? (x >= 0 ? "+" : "\u2212") + Math.abs(x * 100).toFixed(nd == null ? 1 : nd) + "%" : "\u2014"; }
  function pp(x) { return num(x) ? (x * 100).toFixed(1) + "%" : "\u2014"; }
  function f1(x) { return num(x) ? x.toFixed(1) : "\u2014"; }
  function f2(x) { return num(x) ? x.toFixed(2) : "\u2014"; }
  function sg(x) { return num(x) ? (x >= 0 ? "+" : "\u2212") + Math.abs(x).toFixed(0) : "\u2014"; }
  function cls(x) { return num(x) ? (x >= 0 ? "pos" : "neg") : ""; }
  function readCls(r) { return r === "buy" ? "pos" : (r === "sell" ? "neg" : ""); }
  function readWord(r) { return r === "buy" ? "BUY" : (r === "sell" ? "SELL" : (r === "hold" ? "hold" : "\u2014")); }
  function verdictTag(v) {
    return v === "edge" ? "<span class='pm-v edge'>TESTED EDGE</span>" : (v === "risk" ? "<span class='pm-v risk'>CUTS RISK</span>" :
      (v === "faded" ? "<span class='pm-v risk'>FADED AFTER 2010</span>" : "<span class='pm-v none'>NO EDGE</span>"));
  }

  /* S&P 500 pinned first, then leaders (highest score) first */
  function boardOrder(board) {
    var spx = (board || []).filter(function (b) { return b.id === "SPY"; });
    var rest = (board || []).filter(function (b) { return b.id !== "SPY"; }).sort(function (a, b) {
      var x = a.score, y = b.score; if (!num(x) && !num(y)) return 0; if (!num(x)) return 1; if (!num(y)) return -1; return y - x; });
    return spx.concat(rest);
  }
  function partsText(parts) {
    return (parts || []).slice(0, 3).map(function (p) { return (TOOL_SHORT[p.t] || p.t) + " " + (p.c >= 0 ? "+" : "\u2212") + Math.abs(p.c).toFixed(2); }).join(", ");
  }
  function rowTip(b, tools) {
    var w = {}; (tools || []).forEach(function (t) { w[t.id] = t; });
    var lines = [b.n + ": combined score " + f1(b.score) + " of 100 (" + readWord(b.read) + ") " + (b.live ? "this month so far" : "at the end of " + b.month)];
    if (num(b.chg_1m) || num(b.chg_1y)) lines.push("Change: " + sg(b.chg_1m) + " on the month, " + sg(b.chg_1y) + " on a year");
    (b.parts || []).forEach(function (p) { lines.push("  " + ((w[p.t] || {}).n || p.t) + ": " + (p.c >= 0 ? "+" : "\u2212") + Math.abs(p.c).toFixed(3)); });
    lines.push("Prices to " + (b.as_of || "?") + ". 70 and up = buy, 30 and under = sell, against 1996-2010.");
    return lines.join("\n");
  }
  function boardHtml(doc) {
    var tools = doc.tools || [];
    var h = "<div class='pm-scroll'><table class='pm-tbl pm-board'><thead><tr><th>#</th><th>Market</th><th>Kind</th><th class='num'>Score</th><th>Read</th>" +
      "<th class='num'>Month</th><th class='num'>Year</th><th>Biggest pulls</th></tr></thead><tbody>";
    boardOrder(doc.board).forEach(function (b, i) {
      h += "<tr data-sym='" + esc(chartSym(b.id)) + "' class='" + (b.id === "SPY" ? "bench" : (b.read === "buy" ? "pick" : "")) + "' title='" + esc(rowTip(b, tools)) + "'><td>" + (b.id === "SPY" ? "\u2014" : i) +
        "</td><td class='nm'><b>" + esc(b.n) + "</b> <span class='pm-dim'>" + esc(b.id) + "</span></td><td>" + esc(b.c) + "</td><td class='num " + readCls(b.read) + "'>" + f1(b.score) +
        "</td><td class='" + readCls(b.read) + "'>" + readWord(b.read) + "</td><td class='num " + cls(b.chg_1m) + "'>" + sg(b.chg_1m) + "</td><td class='num " + cls(b.chg_1y) + "'>" + sg(b.chg_1y) +
        "</td><td class='note'>" + esc(partsText(b.parts)) + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  // Press a heading to sort; press again to turn it round. The S&P 500 keeps the first line.
  function sortBoard(th) {
    var tb = th.closest("table").tBodies[0], i = Array.prototype.indexOf.call(th.parentNode.children, th), num = th.classList.contains("num") || i === 0;
    var down = th.getAttribute("aria-sort") !== "descending"; if (i <= 2 && !th.getAttribute("aria-sort")) down = false;
    function val(tr) { var t = tr.cells[i].textContent.trim(); if (!num) return t.toLowerCase(); var v = parseFloat(t.replace("\u2212", "-").replace(/[^0-9.\-]/g, "")); return isFinite(v) ? v : null; }
    Array.prototype.slice.call(tb.rows).sort(function (a, b) {
      var pa = a.classList.contains("bench") ? 1 : 0, pb = b.classList.contains("bench") ? 1 : 0; if (pa !== pb) return pb - pa;
      var x = val(a), y = val(b); if (x === null || y === null) return x === y ? 0 : x === null ? 1 : -1;
      return (x < y ? -1 : x > y ? 1 : 0) * (down ? -1 : 1);
    }).forEach(function (tr) { tb.appendChild(tr); });
    Array.prototype.forEach.call(th.parentNode.children, function (h) { h.removeAttribute("aria-sort"); });
    th.setAttribute("aria-sort", down ? "descending" : "ascending");
  }
  function chartSym(id) {
    var m = { "UST10Y": "US10Y", "UST30Y": "US30Y", "FX:EUR": "EURUSD", "FX:JPY": "USDJPY", "FX:GBP": "GBPUSD", "FX:CHF": "USDCHF", "FX:AUD": "AUDUSD", "FX:CAD": "USDCAD", "FX:MXN": "USDMXN", "DX-Y.NYB": "DXY" };
    return m[id] || id;
  }
  function toolsHtml(doc) {
    var h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Tool</th><th>Reaches</th><th class='num'>Weight</th><th class='num'>t 1996-2010</th><th class='num'>t 2011+</th><th>Verdict</th></tr></thead><tbody>";
    (doc.tools || []).forEach(function (t) {
      h += "<tr" + (t.w > 0 ? " class='pick'" : "") + "><td class='nm'>" + esc(t.n) + "</td><td>" + (t.kind === "own" ? "each market's own prices" : "stocks, credit, commodities, crypto") +
        "</td><td class='num'>" + (t.w > 0 ? Math.round(t.w * 100) + "%" : "0") + "</td><td class='num " + cls(t.t_train) + "'>" + f2(t.t_train) + "</td><td class='num " + cls(t.t_test) + "'>" + f2(t.t_test) +
        "</td><td>" + verdictTag(t.verdict) + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function recordHtml(rec) {
    var rows = [["1996-2010 (weights set here)", rec.train || {}], ["2011 onward (never seen)", rec.test || {}]];
    var h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Period</th><th class='num'>Buy reads</th><th class='num'>Hold</th><th class='num'>Sell</th><th class='num'>Rank corr.</th><th class='num'>t</th>" +
      "<th class='num'>Top third</th><th class='num'>All markets</th><th class='num'>Sharpe top / all</th><th class='num'>Worst fall top / all</th></tr></thead><tbody>";
    rows.forEach(function (r) {
      var x = r[1], b = x.buckets || {}, tt = x.top_third || {}, al = x.all_equal || {};
      h += "<tr><td class='nm'>" + r[0] + "</td><td class='num pos'>" + pc((b.buy || {}).yearly) + "</td><td class='num'>" + pc((b.hold || {}).yearly) + "</td><td class='num neg'>" + pc((b.sell || {}).yearly) +
        "</td><td class='num'>" + f2(x.ic) + "</td><td class='num'>" + f2(x.ic_t) + "</td><td class='num'>" + pp(tt.cagr) + "</td><td class='num'>" + pp(al.cagr) + "</td><td class='num'>" + f2(tt.sharpe) + " / " + f2(al.sharpe) +
        "</td><td class='num'>" + pp(tt.mdd) + " / " + pp(al.mdd) + "</td></tr>";
    });
    return h + "</tbody></table></div><p class='pm-note'>Buy, hold and sell columns: average return over cash in the month after each read, a year, pooled over every market. Rank corr.: how well the score ordered next month's risk-adjusted returns across markets, averaged over months.</p>";
  }
  function timingHtml(rec) {
    var rows = [];
    ["train", "test"].forEach(function (k) {
      var x = (rec[k] || {}), lf = x.long_or_cash || {}, sp = x.spx || {};
      rows.push("<tr><td class='nm'>" + (k === "train" ? "1996-2010" : "2011 onward") + "</td><td class='num'>" + f2((lf.sharpe || [])[0]) + " / " + f2((lf.sharpe || [])[1]) +
        "</td><td class='num'>" + pp((lf.mdd || [])[0]) + " / " + pp((lf.mdd || [])[1]) + "</td><td class='num'>" + pp((sp.hold || {}).cagr) + " / " + pp((sp.rule || {}).cagr) +
        "</td><td class='num'>" + pp((sp.hold || {}).mdd) + " / " + pp((sp.rule || {}).mdd) + "</td></tr>");
    });
    return "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Cash on a sell read</th><th class='num'>Median Sharpe hold / rule</th><th class='num'>Median worst fall</th><th class='num'>S&amp;P 500 a year hold / rule</th><th class='num'>S&amp;P 500 worst fall</th></tr></thead><tbody>" +
      rows.join("") + "</tbody></table></div>";
  }
  function spxRecord(sp) {
    var h = (sp || {}).hold, r = (sp || {}).rule;
    if (!h || !r || !num(h.sharpe) || !num(r.sharpe)) return "";
    return " Selling the S&amp;P 500 on its sell reads since 2011 made " + pp(r.cagr) + " a year against " + pp(h.cagr) + " held, Sharpe " + f2(r.sharpe) + " against " + f2(h.sharpe) + ".";
  }
  function todayHtml(doc, alerts) {
    var s = doc.spx || {}, rc = doc.record || {}, te = rc.test || {}, bk = te.buckets || {};
    var counts = { buy: 0, hold: 0, sell: 0 };
    (doc.board || []).forEach(function (b) { if (counts[b.read] != null) counts[b.read]++; });
    var tile = function (lbl, big, say, v, c) { return "<div class='pm-tile'><div class='lbl'>" + lbl + " " + (v ? verdictTag(v) : "") + "</div><div class='big " + (c || "") + "'>" + big + "</div><div class='say'>" + say + "</div></div>"; };
    var edgeOn = ((alerts && alerts.states) || []).filter(function (x) { return x.verdict === "edge"; }).map(function (x) { return "<b>" + esc(x.n) + "</b>: " + esc(x.text); }).slice(0, 3).join("<br>");
    var buys = boardOrder(doc.board).filter(function (b) { return b.read === "buy" && b.id !== "SPY"; }).slice(0, 5).map(function (b) { return "<b>" + esc(b.n) + "</b>"; }).join(", ");
    return "<div class='pm-tiles'>" +
      tile("S&amp;P 500 combined score", f1(s.score) + " <span style='font-size:13px'>" + readWord(s.read) + "</span>", "Change " + sg(s.chg_1m) + " on the month, " + sg(s.chg_1y) + " on a year. Biggest pulls: " + esc(partsText(s.parts)) + "." + spxRecord(te.spx), rc.spx_verdict || null, readCls(s.read)) +
      tile("Markets today", counts.buy + " buy \u00b7 " + counts.hold + " hold \u00b7 " + counts.sell + " sell", "Highest scores: " + (buys || "none at buy") + ".") +
      tile("Tested record after 2010", pc((bk.buy || {}).yearly) + " vs " + pc((bk.sell || {}).yearly), "A year over cash in the month after a buy read against a sell read, 2011 onward, on weights frozen at the end of 2010.", rc.verdict) +
      tile("Signals with a tested edge", "", edgeOn || "\u2014") +
      "</div>";
  }
  function statusHtml(doc) {
    var tl = (doc.tools || []).filter(function (t) { return t.w > 0; }).length;
    return "<b>One read per market from " + (doc.tools || []).length + " tested tools</b> (" + tl + " carry weight). Prices to " + esc(doc.prices_to || doc.as_of) + ", tests to the end of " + esc(doc.last_full_month) +
      ". Engine justhodl-combined-score " + esc(doc.version || "") + ", daily.";
  }
  function stocksHtml(doc, rows) {
    var st = doc.stocks || {}, r = st.record || {}, te = r.test || {}, tr = r.train || {};
    var h = "<p class='pm-note'>For S&amp;P 500 stocks the read is the picking models' value + momentum + quality rank (buy = top fifth, sell = bottom fifth). The same blend of tools was tried on the members too, weighted the same way on 1996-2010: from 2011 its top fifth made <b>" +
      pp((te.top_fifth || {}).cagr) + "</b> a year against <b>" + pp((te.vmq_top_fifth || {}).cagr) + "</b> for the value + momentum + quality top fifth and <b>" + pp((te.all_equal || {}).cagr) + "</b> for all members, so it adds nothing and is kept as a record. Members are today's, so the early years carry survivorship.</p>";
    h += "<div class='pm-scroll'><table class='pm-tbl pm-stocks'><thead><tr><th>#</th><th>Stock</th><th>Sector</th><th class='num'>Score</th><th>Read</th><th class='num'>Defensive</th><th class='num'>Latest surprise (SUE)</th></tr></thead><tbody>";
    h += "<tr class='bench' data-sym='SPY'><td>\u2014</td><td class='nm'>S&amp;P 500</td><td></td><td class='num'>" + f1((doc.spx || {}).score) + "</td><td>" + readWord((doc.spx || {}).read) + "</td><td></td><td class='pm-dim'>market score above</td></tr>";
    (rows || []).forEach(function (x, i) {
      h += "<tr data-sym='" + esc(x.t) + "'><td>" + (i + 1) + "</td><td class='nm'><b>" + esc(x.t) + "</b> <span class='pm-dim'>" + esc(x.n || "") + "</span></td><td>" + esc(x.sector || "") +
        "</td><td class='num " + readCls(x.read) + "'>" + f1(x.score) + "</td><td class='" + readCls(x.read) + "'>" + readWord(x.read) + "</td><td class='num'>" + f1(x.def) + "</td><td class='num'>" +
        (num(x.sue) ? f2(x.sue) + " <span class='pm-dim'>" + esc(x.sue_date || "") + "</span>" : "\u2014") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function trendHtml(t) {
    if (!t || !t.replica) return "<div class='pm-empty'>no trend record yet</div>";
    var rows = [["Trend-fund replica (long and short)", t.replica, t.verdict], ["Same, up-trends only", t.long_only], ["10-month trend, eight funds", t.faber], ["Eight funds, always held", t.faber_equal], ["S&P 500", t.spx]];
    var h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Strategy</th><th class='num'>1996-2010 a year</th><th class='num'>Sharpe</th><th class='num'>2011+ a year</th><th class='num'>Sharpe</th><th class='num'>Worst fall 2011+</th><th class='num'>Link to S&amp;P 500</th></tr></thead><tbody>";
    rows.forEach(function (r) {
      var x = r[1] || {}, a = x.train || {}, b = x.test || {};
      h += "<tr" + (r[0] === "S&P 500" ? " class='bench'" : "") + "><td class='nm'>" + esc(r[0]) + (r[2] ? " " + verdictTag(r[2]) : "") + "</td><td class='num'>" + pp(a.cagr) + "</td><td class='num'>" + f2(a.sharpe) + "</td><td class='num'>" + pp(b.cagr) +
        "</td><td class='num'>" + f2(b.sharpe) + "</td><td class='num'>" + pp(b.mdd) + "</td><td class='num'>" + f2(x.corr_spx) + "</td></tr>";
    });
    h += "</tbody></table></div>";
    var cr = (t.replica.crises || []).map(function (c, i) {
      var fb = ((t.faber || {}).crises || [])[i] || {};
      return "<tr><td class='nm'>" + esc(c.n) + "</td><td>" + esc(c.from) + " to " + esc(c.to) + "</td><td class='num " + cls(c.book) + "'>" + pc(c.book) + "</td><td class='num " + cls(fb.book) + "'>" + pc(fb.book) + "</td><td class='num neg'>" + pc(c.spx) + "</td></tr>";
    }).join("");
    h += "<h3 class='pm-sub'>In the big falls</h3><div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Fall</th><th>When</th><th class='num'>Replica</th><th class='num'>10-month trend funds</th><th class='num'>S&amp;P 500</th></tr></thead><tbody>" + cr + "</tbody></table></div>";
    var pos = (t.positions || []).slice(0, 12).map(function (p) { return "<span class='pm-chip " + (p.side === "long" ? "pos" : (p.side === "short" ? "neg" : "")) + "'>" + esc(p.m) + " " + p.side + " " + (num(p.pos) ? Math.abs(p.pos * 100).toFixed(0) + "%" : "") + "</span>"; }).join(" ");
    var fn = Object.keys(t.faber_now || {}).map(function (k) { var v = t.faber_now[k]; return "<span class='pm-chip " + (v.up ? "pos" : "neg") + "'>" + esc(k) + " " + (v.up ? "hold" : "bills") + " " + pc(v.vs_avg) + "</span>"; }).join(" ");
    h += "<h3 class='pm-sub'>Replica positions at the end of " + esc(t.positions_month || "") + " (share of the book, largest first)</h3><div class='pm-chips'>" + pos + "</div>";
    h += "<h3 class='pm-sub'>10-month trend today (fund against its 10-month average)</h3><div class='pm-chips'>" + fn + "</div>";
    return h;
  }
  function earningsHtml(e) {
    if (!e || !e.record) return "<div class='pm-empty'>no earnings record yet</div>";
    var r = e.record, ps = e.pct_surprise || {};
    var row = function (lab, x) {
      var f = x.fifths_yearly || [];
      return "<tr><td class='nm'>" + lab + "</td>" + [0, 1, 2, 3, 4].map(function (q) { return "<td class='num'>" + pp(f[q]) + "</td>"; }).join("") + "<td class='num " + cls(x.top_minus_all_yearly) + "'>" + pc(x.top_minus_all_yearly) + "</td><td class='num'>" + f2(x.top_minus_all_t) + "</td></tr>";
    };
    var h = "<p class='pm-note'>Verdict " + verdictTag(r.verdict) + " on " + (e.reports || 0).toLocaleString() + " reports since 1994. Companies are ranked each month by how far their earnings beat or missed the analysts' estimate (scaled by their own past surprises), and each fifth is held for the 3 months after the report month. The move happens in the days around the report; by the following month end it is mostly priced. A daily test would need daily prices for a thousand stocks, which the system banks for 41.</p>";
    h += "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Next 3 months, a year</th><th class='num'>Biggest misses</th><th class='num'>2</th><th class='num'>3</th><th class='num'>4</th><th class='num'>Biggest beats</th><th class='num'>Beats minus all</th><th class='num'>t</th></tr></thead><tbody>" +
      row("1996-2010, SUE", r.train || {}) + row("2011 onward, SUE", r.test || {}) + row("1996-2010, % surprise", ps.train || {}) + row("2011 onward, % surprise", ps.test || {}) + "</tbody></table></div>";
    var rec = (e.recent || []).slice(0, 20).map(function (x) { return "<tr data-sym='" + esc(x.t) + "'><td class='nm'><b>" + esc(x.t) + "</b> <span class='pm-dim'>" + esc(x.n || "") + "</span></td><td>" + esc(x.date) + "</td><td class='num'>" + f2(x.sue) + "</td><td class='num'>" + pc(x.surprise_pct) + "</td></tr>"; }).join("");
    h += "<h3 class='pm-sub'>Strongest surprises in the last 3 months (S&amp;P 500 members; reference only)</h3><div class='pm-scroll'><table class='pm-tbl pm-stocks'><thead><tr><th>Stock</th><th>Reported</th><th class='num'>SUE</th><th class='num'>vs estimate</th></tr></thead><tbody>" + rec + "</tbody></table></div>";
    return h;
  }
  function alertsHtml(a) {
    if (!a || !a.states) return "<div class='pm-empty'>no signal states yet</div>";
    var h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Signal</th><th>Test</th><th>Now</th><th>Since</th></tr></thead><tbody>";
    a.states.forEach(function (s) { h += "<tr><td class='nm'>" + esc(s.n) + "</td><td>" + verdictTag(s.verdict) + "</td><td>" + esc(s.text) + "</td><td>" + esc(s.since || "") + "</td></tr>"; });
    h += "</tbody></table></div>";
    var ev = (a.events || []).slice(0, 15).map(function (e) { return "<li><b>" + esc(e.date) + "</b> " + esc(e.n) + ": " + esc(e.text) + (e.from_text ? " <span class='pm-dim'>(was: " + esc(e.from_text) + ")</span>" : "") + "</li>"; }).join("");
    h += "<h3 class='pm-sub'>Recent flips</h3>" + (ev ? "<ul class='pm-list'>" + ev + "</ul>" : "<p class='pm-note'>" + (a.first_reading ? "First reading taken " + esc(a.as_of) + "; flips are listed and e-mailed from the next daily run." : "No flips yet.") + "</p>");
    h += "<p class='pm-note'>A flip is e-mailed once, to the system's notice address (the same one as the morning freshness notice), with every signal's state and a link here. Checked daily at 04:05 UTC after the tools update.</p>";
    return h;
  }
  function allocHtml(pb) {
    if (!pb || !pb.backtest) return "<div class='pm-empty'>portfolio builder not loaded</div>";
    var want = ["spx", "sixty40", "bl_balanced", "bl_score", "erc", "hrp", "invvol"];
    var by = {}; (pb.backtest.methods || []).forEach(function (m) { by[m.id] = m; });
    var h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Portfolio</th><th class='num'>1996-2010 a year</th><th class='num'>Sharpe</th><th class='num'>2011+ a year</th><th class='num'>Sharpe</th><th class='num'>Worst fall 2011+</th></tr></thead><tbody>";
    want.forEach(function (id) {
      var m = by[id]; if (!m) return; var st = m.stats || {}, a = st.first_half || {}, b = st.second_half || {};
      h += "<tr" + (id === "spx" ? " class='bench'" : (id === "bl_score" || id === "erc" ? " class='pick'" : "")) + "><td class='nm'>" + esc(m.n) + "</td><td class='num'>" + pp(a.cagr) + "</td><td class='num'>" + f2(a.sharpe) +
        "</td><td class='num'>" + pp(b.cagr) + "</td><td class='num'>" + f2(b.sharpe) + "</td><td class='num'>" + pp(b.max_dd) + "</td></tr>";
    });
    return h + "</tbody></table></div><p class='pm-note'>From the <a href='/portfolio-builder.html'>portfolio builder</a>: the score version takes each fund's view from this page's score; risk parity sizes each fund to add the same share of risk. Judge the score version on 2011 onward, because the score's weights were set on 1996-2010.</p>";
  }

  /* change on a year of a growth curve [[m, top, all]]: top's 12-month return minus all's */
  function yoyGap(curve) {
    var out = [];
    for (var i = 12; i < (curve || []).length; i++) { var a = curve[i], b = curve[i - 12]; out.push([a[0], (a[1] / b[1] - 1) - (a[2] / b[2] - 1)]); }
    return out;
  }
  function scoreYoY(rows) {
    var out = [];
    for (var i = 12; i < (rows || []).length; i++) if (num(rows[i][1]) && num(rows[i - 12][1])) out.push([rows[i][0], rows[i][1] - rows[i - 12][1]]);
    return out;
  }

  /* ---------------------------------------------------------------- canvas chart (same as the picking models page) */
  function toTime(s) { s = String(s); return Date.parse((s.length === 7 ? s + "-15" : s.slice(0, 10)) + "T00:00:00Z"); }
  function lineChart(host, opt) {
    host.innerHTML = "";
    var W = host.clientWidth || 800, H = opt.h || 260, dpr = (typeof window !== "undefined" && window.devicePixelRatio) || 1;
    var cv = document.createElement("canvas"); cv.width = W * dpr; cv.height = H * dpr; cv.style.width = W + "px"; cv.style.height = H + "px"; cv.style.display = "block";
    var tip = document.createElement("div"); tip.className = "pm-tip"; tip.style.display = "none";
    host.style.position = "relative"; host.appendChild(cv); host.appendChild(tip);
    var g = cv.getContext("2d"); if (!g) return;
    g.scale(dpr, dpr);
    var all = []; opt.series.forEach(function (s) { s.pts.forEach(function (p) { if (num(p[1])) all.push(p); }); });
    if (!all.length) { host.innerHTML = "<div class='pm-empty'>no data</div>"; return; }
    var t0 = Infinity, t1 = -Infinity, lo = Infinity, hi = -Infinity;
    all.forEach(function (p) { t0 = Math.min(t0, p[0]); t1 = Math.max(t1, p[0]); var v = opt.log ? Math.log(p[1]) : p[1]; lo = Math.min(lo, v); hi = Math.max(hi, v); });
    if (opt.zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (opt.lo != null) lo = Math.min(lo, opt.lo); if (opt.hi != null) hi = Math.max(hi, opt.hi);
    if (hi === lo) { hi += 1; lo -= 1; }
    var pad = (hi - lo) * 0.06; hi += pad; lo -= pad;
    var L = 54, R = 10, T = 10, B = 22;
    function X(t) { return L + (t - t0) / (t1 - t0 || 1) * (W - L - R); }
    function Y(v) { v = opt.log ? Math.log(v) : v; return T + (hi - v) / (hi - lo) * (H - T - B); }
    g.fillStyle = "#000"; g.fillRect(0, 0, W, H);
    g.strokeStyle = "#1c1c1c"; g.fillStyle = "#8c8c8c"; g.font = "10px IBM Plex Mono, monospace"; g.lineWidth = 1;
    for (var k = 0; k <= 4; k++) {
      var vv = lo + (hi - lo) * k / 4, yy = T + (H - T - B) * (1 - k / 4), lab = opt.log ? Math.exp(vv) : vv;
      g.beginPath(); g.moveTo(L, yy); g.lineTo(W - R, yy); g.stroke();
      g.fillText(opt.fmt ? opt.fmt(lab) : lab.toFixed(1), 4, yy + 3);
    }
    var y0 = new Date(t0).getUTCFullYear(), y1 = new Date(t1).getUTCFullYear(), step = Math.max(1, Math.ceil((y1 - y0) / Math.max(4, Math.floor(W / 90))));
    for (var yr = y0 + 1; yr <= y1; yr += step) { var tx = X(Date.UTC(yr, 0, 1)); g.fillText(String(yr), tx - 12, H - 6); g.beginPath(); g.moveTo(tx, T); g.lineTo(tx, H - B); g.stroke(); }
    (opt.bands || []).forEach(function (bd) { g.strokeStyle = bd.c; g.setLineDash([3, 3]); g.beginPath(); g.moveTo(L, Y(bd.v)); g.lineTo(W - R, Y(bd.v)); g.stroke(); g.setLineDash([]); g.fillStyle = bd.c; g.fillText(bd.t, W - R - 60, Y(bd.v) - 3); });
    if (opt.split) { var sx = X(toTime(opt.split)); g.strokeStyle = "#F0B42966"; g.setLineDash([2, 4]); g.beginPath(); g.moveTo(sx, T); g.lineTo(sx, H - B); g.stroke(); g.setLineDash([]); g.fillStyle = "#F0B429"; g.fillText("tested from here", sx + 4, T + 10); }
    if (opt.zero) { g.strokeStyle = "#555"; g.setLineDash([3, 3]); g.beginPath(); g.moveTo(L, Y(0)); g.lineTo(W - R, Y(0)); g.stroke(); g.setLineDash([]); }
    opt.series.forEach(function (s) {
      g.strokeStyle = s.color; g.lineWidth = s.w || 1.6; g.setLineDash(s.dash ? [4, 3] : []);
      g.beginPath(); var on = false;
      s.pts.forEach(function (p) { if (!num(p[1]) || (opt.log && p[1] <= 0)) { on = false; return; } var x = X(p[0]), y = Y(p[1]); if (on) g.lineTo(x, y); else { g.moveTo(x, y); on = true; } });
      g.stroke(); g.setLineDash([]);
    });
    cv.addEventListener("mousemove", function (e) {
      var rc = cv.getBoundingClientRect(), x = e.clientX - rc.left, t = t0 + (x - L) / (W - L - R) * (t1 - t0);
      var lines = [new Date(t).toISOString().slice(0, 7)];
      opt.series.forEach(function (s) {
        var best = null; for (var i = 0; i < s.pts.length; i++) { if (s.pts[i][0] <= t) best = s.pts[i]; else break; }
        if (best && num(best[1])) lines.push("<span style='color:" + s.color + "'>\u25cf</span> " + esc(s.name) + " " + (opt.fmt ? opt.fmt(best[1]) : best[1].toFixed(2)));
      });
      tip.innerHTML = lines.join("<br>"); tip.style.display = "block"; tip.style.left = Math.min(W - 230, Math.max(0, x + 12)) + "px"; tip.style.top = "8px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }
  function yearBars(rows) {
    var mx = 0; rows.forEach(function (r) { mx = Math.max(mx, Math.abs(r[1] - r[2])); });
    return "<div class='pm-years'>" + rows.map(function (r) {
      var gap = r[1] - r[2], w = mx ? Math.round(Math.abs(gap) / mx * 100) : 0;
      return "<div class='pm-yr' title='" + esc(r[0] + ": top third " + pc(r[1]) + ", all " + pc(r[2])) + "'><span class='y'>" + r[0] + "</span><span class='bar'><i style='width:" + w + "%;background:" + (gap >= 0 ? COL.up : COL.dn) + "'></i></span><span class='v " + (gap >= 0 ? "pos" : "neg") + "'>" + pc(gap) + "</span></div>";
    }).join("") + "</div>";
  }

  /* ---------------------------------------------------------------- mount */
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var st = { doc: null, hist: null, view: "lvl", sview: "lvl", sym: "SPY" };
    function get(u) { return win.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }); }
    function drawCurve() {
      var c = (st.doc.record || {}).curve || [];
      if (st.view === "yoy") lineChart($("cs-curve"), { series: [{ name: "top third minus all, last 12 months", color: COL.acc, pts: yoyGap(c).map(function (p) { return [toTime(p[0]), p[1]]; }) }], fmt: function (v) { return pc(v); }, zero: true, split: "2011-01" });
      else lineChart($("cs-curve"), { log: true, split: "2011-01", fmt: function (v) { return "$" + v.toFixed(2); },
        series: [{ name: "top third by score", color: COL.up, w: 2, pts: c.map(function (p) { return [toTime(p[0]), p[1]]; }) }, { name: "all markets", color: COL.grey, pts: c.map(function (p) { return [toTime(p[0]), p[2]]; }) }] });
      $("cs-years").innerHTML = yearBars((st.doc.record || {}).years || []);
    }
    function drawScoreHist() {
      if (!st.hist) return;
      var id = st.sym, rows = (st.hist.assets || {})[id] || [], nm = (st.hist.names || {})[id] || id;
      $("cs-hist-title").textContent = nm + ": combined score since 1996";
      if (st.sview === "yoy") lineChart($("cs-hist"), { series: [{ name: "score change on a year", color: COL.acc, pts: scoreYoY(rows).map(function (p) { return [toTime(p[0]), p[1]]; }) }], fmt: function (v) { return v.toFixed(0); }, zero: true });
      else lineChart($("cs-hist"), { series: [{ name: "score", color: COL.cyan, w: 2, pts: rows.map(function (p) { return [toTime(p[0]), p[1]]; }) }], fmt: function (v) { return v.toFixed(0); }, lo: 0, hi: 100,
        bands: [{ v: 70, c: "#22c55e88", t: "buy 70" }, { v: 30, c: "#ef444488", t: "sell 30" }], split: "2011-01" });
      var sel = $("cs-sym");
      if (sel && !sel.options.length) {
        boardOrder(st.doc.board).forEach(function (b) { var o = d.createElement("option"); o.value = b.id; o.textContent = b.n; sel.appendChild(o); });
        sel.value = st.sym;
      }
    }
    function render() {
      var doc = st.doc;
      $("cs-status").innerHTML = statusHtml(doc);
      $("cs-board").innerHTML = boardHtml(doc);
      $("cs-tools").innerHTML = toolsHtml(doc);
      $("cs-record").innerHTML = recordHtml(doc.record || {}) + (win.JHStrictNote ? win.JHStrictNote.html((doc.record || {}).strict, "Top third of markets each month") : "") + "<h3 class='pm-sub'>Used for timing each market on its own</h3>" + timingHtml(doc.record || {});
      $("cs-stocks").innerHTML = stocksHtml(doc, (doc.stocks || {}).top || []);
      drawCurve();
      d.body.setAttribute("data-cs-ready", "1");
    }
    d.addEventListener("click", function (e) {
      var th = e.target.closest && e.target.closest(".pm-board th");
      if (th) { sortBoard(th); return; }
      var sr = e.target.closest && e.target.closest("tr[data-sym]");
      if (sr) { win.location.href = "/chart.html?symbol=" + encodeURIComponent(sr.getAttribute("data-sym")); return; }
      var vb = e.target.closest && e.target.closest("button[data-cs-view]");
      if (vb) { st.view = vb.getAttribute("data-cs-view"); Array.prototype.forEach.call(d.querySelectorAll("button[data-cs-view]"), function (b) { b.classList.toggle("on", b === vb); }); drawCurve(); return; }
      var sb = e.target.closest && e.target.closest("button[data-cs-sview]");
      if (sb) { st.sview = sb.getAttribute("data-cs-sview"); Array.prototype.forEach.call(d.querySelectorAll("button[data-cs-sview]"), function (b) { b.classList.toggle("on", b === sb); }); drawScoreHist(); return; }
      if (e.target.id === "cs-all") {
        e.target.textContent = "Loading all members\u2026";
        get("/data/combined-score/stocks.json").then(function (j) { $("cs-stocks").innerHTML = stocksHtml(st.doc, j.rows || []); e.target.textContent = "Showing all " + (j.rows || []).length + " members"; })
          .catch(function () { e.target.textContent = "Could not load the full list"; });
      }
    });
    d.addEventListener("change", function (e) { if (e.target.id === "cs-sym") { st.sym = e.target.value; drawScoreHist(); } });
    get("/data/combined-score.json").then(function (doc) {
      st.doc = doc; render();
      get("/data/signal-alerts.json").then(function (a) { $("cs-alerts").innerHTML = alertsHtml(a); $("cs-today").innerHTML = todayHtml(doc, a); }).catch(function () { $("cs-today").innerHTML = todayHtml(doc, null); $("cs-alerts").innerHTML = alertsHtml(null); });
      get("/data/combined-score/history.json").then(function (h) { st.hist = h; drawScoreHist(); }).catch(function () {});
      get("/data/combined-score/trend.json").then(function (t) { $("cs-trend").innerHTML = trendHtml(t); }).catch(function () { $("cs-trend").innerHTML = trendHtml(null); });
      get("/data/combined-score/earnings.json").then(function (x) { $("cs-earn").innerHTML = earningsHtml(x); }).catch(function () { $("cs-earn").innerHTML = earningsHtml(null); });
      get("/data/portfolio-builder.json").then(function (p) { $("cs-alloc").innerHTML = allocHtml(p); }).catch(function () { $("cs-alloc").innerHTML = allocHtml(null); });
    }).catch(function (e) { $("cs-status").innerHTML = "Could not load the combined score (" + esc(e && e.message) + ")."; });
  }

  var API = { VERSION: VERSION, mount: mount, boardOrder: boardOrder, boardHtml: boardHtml, toolsHtml: toolsHtml, recordHtml: recordHtml, timingHtml: timingHtml,
    todayHtml: todayHtml, statusHtml: statusHtml, stocksHtml: stocksHtml, trendHtml: trendHtml, earningsHtml: earningsHtml, alertsHtml: alertsHtml, allocHtml: allocHtml,
    yoyGap: yoyGap, scoreYoY: scoreYoY, partsText: partsText, chartSym: chartSym };
  if (typeof module !== "undefined" && module.exports) module.exports = API;
  if (typeof window !== "undefined") window.JHCombinedScore = API;
})();
