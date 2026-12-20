/* jh-earnings-growth.js 1.1.0 (2026-12-20; 1.1.0 adds the change from a year ago to every chart, table and gauge, and the
   tested record of each change on a year: Khalid, 2026-12-20 15:04 UTC, "Add change from a year ago to sp500 earning breadth and
   growth and all the indicators") - the page behind /earnings-growth.html.
   Khalid, 2026-12-19 15:37 UTC: "Add an icon under go that tracks different companies sp500 earnings growth or flat or dump.
   Also add a historical chart for also add there whatever tools hedge funds and institutional investors use to track that",
   then "Also add Dxy as indicator".
   Reads /data/earnings-growth.json, /data/earnings-growth/history.json and /data/earnings-growth/q.json (engine
   justhodl-earnings-growth, daily 00:12 UTC). Draws today's read (S&P 500 first), how many members grow, hold flat or fall
   every month since 1996 (with a change-on-a-year view), S&P 500 earnings growth and its acceleration, sectors and companies
   (leaders first, S&P 500 pinned on top), the gauges funds watch with their tested record, the dollar index against earnings
   growth, margins and the earnings yield against the 10-year. Pure helpers are exported for tests/earnings-growth-page.test.js. */
(function () {
  "use strict";
  var VERSION = "1.1.0";
  var COL = { up: "#22c55e", dn: "#ef4444", flat: "#8c8c8c", amber: "#f59e0b", blue: "#42a5f5", acc: "#F0B429", cyan: "#00e5ff", violet: "#a78bfa" };
  var CLS_WORD = { growing: "GROWING", flat: "FLAT", falling: "FALLING" };

  function num(x) { return typeof x === "number" && isFinite(x); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function sp(x, nd) { return num(x) ? (x >= 0 ? "+" : "\u2212") + Math.abs(x).toFixed(nd == null ? 1 : nd) : "\u2014"; }
  function pct(x, nd) { if (!num(x)) return "\u2014"; if (x >= 500) return ">+500%"; if (x <= -500) return "<\u2212500%"; return sp(x, nd) + "%"; }
  function f1(x) { return num(x) ? x.toFixed(1) : "\u2014"; }
  function f2(x) { return num(x) ? x.toFixed(2) : "\u2014"; }
  function cls(x) { return num(x) ? (x >= 0 ? "pos" : "neg") : ""; }
  function clsOf(c) { return c === "growing" ? "pos" : (c === "falling" ? "neg" : ""); }
  function money(x) { if (!num(x)) return "\u2014"; var a = Math.abs(x); return a >= 1e12 ? "$" + (x / 1e12).toFixed(2) + "T" : (a >= 1e9 ? "$" + (x / 1e9).toFixed(0) + "B" : "$" + (x / 1e6).toFixed(0) + "M"); }
  function monthWord(k) { if (!k) return ""; var m = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return m[+k.slice(5, 7) - 1] + " " + k.slice(0, 4); }
  function verdictTag(v) {
    return v === "edge" ? "<span class='pm-v edge'>TESTED EDGE</span>" : (v === "risk" ? "<span class='pm-v risk'>CUTS RISK</span>" :
      (v === "leads" ? "<span class='pm-v edge'>LEADS EARNINGS</span>" : (v === "no lead" ? "<span class='pm-v none'>NO LEAD</span>" : "<span class='pm-v none'>NO EDGE</span>")));
  }

  /* companies in display order: S&P 500 aggregate first, then the engine's order (growing first, fastest first) unless sorted */
  function sortRows(rows, key, dir) {
    var out = (rows || []).slice();
    if (!key) return out;
    var sgn = dir === "asc" ? 1 : -1;
    out.sort(function (a, b) {
      var x = a[key], y = b[key];
      if (typeof x === "string" || typeof y === "string") return sgn * String(x || "").localeCompare(String(y || ""));
      var nx = num(x), ny = num(y);
      if (!nx && !ny) return 0; if (!nx) return 1; if (!ny) return -1;
      return sgn * (x - y);
    });
    return out;
  }
  function filterRows(rows, f) {
    if (!f || f === "all") return rows || [];
    return (rows || []).filter(function (r) {
      if (f === "up") return r.cls === "growing" && r.cls_ago === "falling";
      if (f === "down") return r.cls === "falling" && r.cls_ago === "growing";
      if (f === "accel") return num(r.acc) && r.acc > 0 && r.cls === "growing";
      if (f === "faster") return num(r.dg) && r.dg > 0;
      if (f === "slower") return num(r.dg) && r.dg < 0;
      return r.cls === f;
    });
  }
  function yoyDiff(months, vals) {
    var out = [];
    for (var i = 12; i < (months || []).length; i++) out.push([months[i], num(vals[i]) && num(vals[i - 12]) ? vals[i] - vals[i - 12] : null]);
    return out;
  }
  /* change from a year ago as [month, change]: "pts" = value minus a year earlier, "%" = % change from a year earlier */
  function yoyPct(months, vals) {
    var out = [];
    for (var i = 12; i < (months || []).length; i++) out.push([months[i], num(vals[i]) && num(vals[i - 12]) && vals[i - 12] !== 0 ? (vals[i] / vals[i - 12] - 1) * 100 : null]);
    return out;
  }
  function since(pts, from) { return (pts || []).filter(function (p) { return !from || p[0] >= from; }); }
  function clip(pts, lim) { return (pts || []).map(function (p) { return [p[0], num(p[1]) ? Math.max(-lim, Math.min(lim, p[1])) : null]; }); }
  function pairs(months, vals, from) {
    var out = [];
    for (var i = 0; i < (months || []).length; i++) if (!from || months[i] >= from) out.push([months[i], vals[i]]);
    return out;
  }

  function statusHtml(doc) {
    var c = doc.counts || {}, s = doc.spx || {};
    return "<b>" + (c.growing || 0) + "</b> of " + (c.n || 0) + " S&amp;P 500 companies have growing earnings, <b>" + (c.flat || 0) + "</b> flat, <b>" + (c.falling || 0) +
      "</b> falling (trailing four quarters against the four before). S&amp;P 500 earnings per share " + pct(s.g) + " on a year (" + monthWord(s.month) + ", S&amp;P's reported earnings). Data as of " +
      esc(doc.as_of) + (doc.notes && doc.notes.length ? " \u00b7 <span class='stale'>" + esc(doc.notes.join("; ")) + "</span>" : "") + ".";
  }
  function gaugeOf(doc, id) { var g = (doc.gauges || []).filter(function (x) { return x.id === id; })[0]; return g || {}; }
  function todayHtml(doc) {
    var c = doc.counts || {}, ms = c.mc_share || {}, s = doc.spx || {};
    var net = gaugeOf(doc, "net"), beat = gaugeOf(doc, "beat"), acc = gaugeOf(doc, "eps_acc"), dx = gaugeOf(doc, "dxy_yoy"), erp = gaugeOf(doc, "erp");
    var tile = function (lbl, big, say, c2) { return "<div class='pm-tile'><div class='lbl'>" + lbl + "</div><div class='big " + (c2 || "") + "'>" + big + "</div><div class='say'>" + say + "</div></div>"; };
    var h = "<div class='pm-tiles'>";
    var eg = gaugeOf(doc, "eps_yoy"), mg = gaugeOf(doc, "med_g"), ago = c.ago || {}, gr = gaugeOf(doc, "grow"), fa = gaugeOf(doc, "fall");
    var onYr = function (g, nd, u) { return num(g.change) ? sp(g.change, nd == null ? 1 : nd) + (u == null ? " pts" : u) + " on a year" : "no year-ago figure yet"; };
    h += tile("S&amp;P 500 earnings growth", pct(s.g), "Index earnings per share over 12 months against a year earlier (" + monthWord(s.month) + "); " + onYr(eg) + " (" + pct(eg.year_ago) + " a year ago). Median company " + pct(s.med_g) + ", " + onYr(mg) + ".", cls(s.g));
    h += tile("Growing \u00b7 flat \u00b7 falling", "<span class='pos'>" + (c.growing || 0) + "</span> \u00b7 " + (c.flat || 0) + " \u00b7 <span class='neg'>" + (c.falling || 0) + "</span>",
      "By market value: <b class='pos'>" + f1(ms.growing) + "%</b> growing, " + f1(ms.flat) + "% flat, <b class='neg'>" + f1(ms.falling) + "%</b> falling. A year ago the same companies read " + (ago.growing || 0) + " \u00b7 " + (ago.flat || 0) + " \u00b7 " + (ago.falling || 0) + "; share growing " + onYr(gr) + ", falling " + onYr(fa) + ". " + (c.no_read || 0) + " without a current read.");
    h += tile("Net earnings breadth", sp(net.value, 0), "Growing minus falling, share of members. " + (num(net.change) ? sp(net.change, 0) + " pts on a year." : ""), cls(net.value));
    h += tile("Turned this year", "<span class='pos'>" + (c.turned_up || 0) + "</span> up \u00b7 <span class='neg'>" + (c.turned_down || 0) + "</span> down", "Companies whose earnings went from falling to growing, or growing to falling, since a year ago.");
    h += tile("Earnings acceleration", sp(acc.value) + " pts", "Change in S&amp;P 500 earnings growth over 3 months (" + monthWord(acc.month) + "). Over 12 months: " + onYr(eg) + ".", cls(acc.value));
    h += tile("Beat rate", f1(beat.value) + "%", "Members beating the EPS estimate in the last 3 months, " + onYr(beat) + ". Average surprise " + pct(gaugeOf(doc, "sur").value) + ", " + onYr(gaugeOf(doc, "sur")) + ".");
    h += tile("Dollar index", f1(gaugeOf(doc, "dxy").value), "Change on a year " + pct(dx.value) + " (a year ago " + f1(gaugeOf(doc, "dxy").year_ago) + "). A rising dollar trims earnings S&amp;P 500 companies make abroad.", num(dx.value) ? (dx.value > 0 ? "warn" : "pos") : "");
    h += tile("Earnings yield vs 10-year", sp(erp.value, 2) + " pts", "Earnings yield " + f2(gaugeOf(doc, "ey").value) + "% against the 10-year Treasury's " + f2(((doc.gauges || []).filter(function (g) { return g.id === "ey"; })[0] || {}).value - (num(erp.value) ? erp.value : NaN)) + "%; gap " + onYr(erp, 2) + ".", cls(erp.value));
    return h + "</div>";
  }
  function gaugesHtml(doc) {
    var h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Gauge</th><th class='num'>Now</th><th class='num'>A year ago</th><th class='num'>Change on a year</th><th>Month</th><th>What it is</th></tr></thead><tbody>";
    (doc.gauges || []).forEach(function (g) {
      var u = g.unit === "%" ? "%" : (g.unit === "pts" ? " pts" : (g.unit ? " " + g.unit : ""));
      h += "<tr><td class='nm'>" + esc(g.label) + "</td><td class='num " + (/yoy|net|acc|erp|med_g|eps_yoy/.test(g.id) ? cls(g.value) : "") + "'>" + f1(g.value) + esc(u) + "</td><td class='num'>" + f1(g.year_ago) + esc(u) + "</td><td class='num " + cls(g.change) + "'>" + sp(g.change) + (g.unit === "$" || g.unit === "" ? (num(g.change_pct) ? " (" + pct(g.change_pct) + ")" : "") : (g.unit === "%" || g.unit === "% of GDP" ? " pts" : (g.unit === "pts" ? " pts" : ""))) + "</td><td>" + esc(monthWord(g.month)) + "</td><td class='note'>" + esc(g.note) + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function perfCell(p) { return p ? f1(p.cagr) + "% \u00b7 " + f2(p.sharpe) + " \u00b7 " + f1(p.worst) + "%" : "\u2014"; }
  function recordHtml(doc) {
    var rec = doc.record || {}, bh = rec.buy_hold || {};
    var h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Rule</th><th>Setting (picked on 1996-2010)</th><th class='num'>1996-2010: a year \u00b7 Sharpe \u00b7 worst</th><th class='num'>2011 on: a year \u00b7 Sharpe \u00b7 worst</th><th class='num'>In market</th><th class='num'>Next 6 months on / off (2011 on)</th><th>Verdict</th><th>Now</th></tr></thead><tbody>";
    h += "<tr class='bench'><td class='nm'>Hold the S&amp;P 500 all the time</td><td>\u2014</td><td class='num'>" + perfCell(bh.train) + "</td><td class='num'>" + perfCell(bh.test) + "</td><td class='num'>100%</td><td></td><td></td><td></td></tr>";
    (rec.gauges || []).forEach(function (g) {
      var sp6 = g.spread_test;
      h += "<tr title='" + esc(g.rule) + "'><td class='nm'>" + esc(g.name) + "</td><td>" + esc(g.p == null ? "\u2014" : String(g.p)) + "</td><td class='num'>" + perfCell(g.train) + "</td><td class='num'>" + perfCell(g.test) +
        "</td><td class='num'>" + (g.test && num(g.test.in_market) ? g.test.in_market + "%" : "\u2014") + "</td><td class='num'>" + (sp6 ? pct(sp6.on) + " / " + pct(sp6.off) : "\u2014") + "</td><td>" + verdictTag(g.verdict) +
        "</td><td class='" + (g.now === true ? "pos" : (g.now === false ? "neg" : "")) + "'>" + (g.now === true ? "hold" : (g.now === false ? "cash" : "\u2014")) + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function dxyLeadHtml(doc) {
    var dl = doc.dxy_lead || {}, h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Horizon</th><th class='num'>Correlation 1996-2010</th><th class='num'>2011 on</th><th class='num'>Growth slowed after a strong dollar (2011 on)</th><th class='num'>Slowed in any month (2011 on)</th><th>Verdict</th></tr></thead><tbody>";
    ["h6", "h12"].forEach(function (k) {
      var x = dl[k]; if (!x) return; var tr = x.train || {}, te = x.test || {};
      h += "<tr><td class='nm'>Next " + (k === "h6" ? "6" : "12") + " months</td><td class='num'>" + f2(tr.corr) + "</td><td class='num'>" + f2(te.corr) + "</td><td class='num'>" + (num(te.hit_slower) ? te.hit_slower + "% of " + te.n_strong + " months (dollar up more than " + te.thr + "%)" : "\u2014") + "</td><td class='num'>" + (num(te.base_slower) ? te.base_slower + "%" : "\u2014") + "</td><td>" + verdictTag(x.verdict) + "</td></tr>";
    });
    return h + "</tbody></table></div><p class='pm-note'>Correlation of the dollar index's change on a year with how much S&amp;P 500 earnings growth changes over the next 6 or 12 months; a negative number means a stronger dollar came before slower earnings growth. The dollar threshold was picked on 1996-2010.</p>";
  }
  /* 1.1.0: each indicator's change from a year ago, and whether it marked turns (doc.yoy_record) */
  var MARKS = { "price and earnings": "MARKS TURNS: PRICE AND EARNINGS", price: "MARKS TURNS: PRICE", earnings: "LEADS EARNINGS", reverts: "EARNINGS TURN BACK", contrarian: "CONTRARIAN", none: "NO EDGE" };
  function marksTag(x) {
    var m = x.marks || "none", c = m === "none" ? "none" : (m === "contrarian" || m === "reverts" ? "risk" : (x.verdict === "risk" && m === "price" ? "risk" : "edge"));
    if (m === "price" && x.verdict === "risk") return "<span class='pm-v risk'>CUTS RISK</span>";
    return "<span class='pm-v " + c + "'>" + MARKS[m] + "</span>";
  }
  function chgTxt(x) { return num(x.change) ? sp(x.change) + (x.unit === "%" ? "%" : " pts") : "\u2014"; }
  function yoyRecordHtml(doc) {
    var yr = doc.yoy_record || {}, items = yr.items || [];
    if (!items.length) return "<div class='pm-empty'>the record arrives with the next engine run</div>";
    var h = "<div class='pm-scroll'><table class='pm-tbl pm-yoy'><thead><tr><th>Indicator</th><th class='num'>Now</th><th class='num'>A year ago</th><th class='num'>Change on a year</th><th>Points</th><th class='num'>Rule 1996-2010 vs holding</th><th class='num'>Rule 2011 on vs holding</th><th class='num'>S&amp;P 500 next 6 months after it turned up / down (2011 on)</th><th class='num'>Earnings moved the same way after turns (2011 on)</th><th class='num'>Lead on earnings (correlation 1996-2010 / 2011 on)</th><th>Verdict</th><th>Last turn</th></tr></thead><tbody>";
    items.forEach(function (x) {
      var tr = x.train || {}, te = x.test || {}, good = x.now === true, bad = x.now === false;
      var pv = function (r) { return r && r.rule ? perfCell(r.rule) + "<br><span class='pm-dim'>hold " + perfCell(r.hold) + "</span>" : "\u2014"; };
      var unitV = x.unit === "%" ? (x.id === "eps" ? "$" : "") : "";
      h += "<tr data-yoy='" + esc(x.id) + "'><td class='nm'>" + esc(x.label) + "</td><td class='num'>" + (unitV === "$" ? "$" + f2(x.value) : f2(x.value)) + "</td><td class='num'>" + (unitV === "$" ? "$" + f2(x.year_ago) : f2(x.year_ago)) +
        "</td><td class='num " + (good ? "pos" : (bad ? "neg" : "")) + "'>" + chgTxt(x) + "</td><td class='" + (good ? "pos" : (bad ? "neg" : "")) + "'>" + (good ? "good for stocks" : (bad ? "bad for stocks" : "\u2014")) + (x.dir < 0 ? " <span class='pm-dim'>(a rise is bad news)</span>" : "") +
        "</td><td class='num'>" + pv(tr) + "</td><td class='num'>" + pv(te) + "</td><td class='num'>" + (te.n_up != null ? pct(te.fwd_up) + " (" + te.n_up + ") / " + pct(te.fwd_down) + " (" + te.n_down + ")<br><span class='pm-dim'>any month " + pct(te.fwd_all) + "</span>" : "\u2014") +
        "</td><td class='num'>" + (num(te.earn_hit) ? te.earn_hit + "% vs " + te.earn_base + "% base" : "\u2014") + "</td><td class='num'>" + f2(tr.corr) + " / " + f2(te.corr) + "</td><td>" + marksTag(x) + "</td><td>" + (x.last_turn ? esc(monthWord(x.last_turn.month)) + " " + (x.last_turn.dir === "up" ? "<span class='pos'>up</span>" : "<span class='neg'>down</span>") : "\u2014") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function sectorsHtml(doc) {
    var s = doc.spx || {}, c = doc.counts || {}, gn = gaugeOf(doc, "net"), gm = gaugeOf(doc, "med_g");
    var h = "<div class='pm-scroll'><table class='pm-tbl pm-sec'><thead><tr><th>Sector</th><th class='num'>Companies</th><th class='num'>Growing</th><th class='num'>Flat</th><th class='num'>Falling</th><th class='num'>Net breadth</th><th class='num'>Net a year ago</th><th class='num'>Net change on a year</th><th class='num'>Median growth</th><th class='num'>Median growth a year ago</th><th class='num'>Growth change on a year</th><th class='num'>Value-weighted growth</th><th class='num'>Median acceleration</th><th class='num'>Revenue growth</th><th class='num'>Beat rate</th></tr></thead><tbody>";
    h += "<tr class='bench' data-sec='all'><td class='nm'>S&amp;P 500</td><td class='num'>" + (c.n || 0) + "</td><td class='num pos'>" + (c.growing || 0) + "</td><td class='num'>" + (c.flat || 0) + "</td><td class='num neg'>" + (c.falling || 0) + "</td><td class='num " + cls(s.net) + "'>" + sp(s.net, 0) + "</td><td class='num'>" + sp(gn.year_ago, 0) + "</td><td class='num " + cls(gn.change) + "'>" + sp(gn.change, 0) + "</td><td class='num " + cls(s.med_g) + "'>" + pct(s.med_g) + "</td><td class='num'>" + pct(gm.year_ago) + "</td><td class='num " + cls(gm.change) + "'>" + sp(gm.change) + "</td><td class='num " + cls(s.g) + "'>" + pct(s.g) + " (index)</td><td></td><td></td><td></td></tr>";
    (doc.sectors || []).forEach(function (x) {
      var dn = num(x.net) && num(x.net_ago) ? x.net - x.net_ago : null, dm = num(x.med_g) && num(x.med_g_ago) ? x.med_g - x.med_g_ago : null;
      h += "<tr data-sec='" + esc(x.sector) + "'><td class='nm'>" + esc(x.sector) + "</td><td class='num'>" + x.n + "</td><td class='num pos'>" + x.growing + "</td><td class='num'>" + x.flat + "</td><td class='num neg'>" + x.falling + "</td><td class='num " + cls(x.net) + "'>" + sp(x.net, 0) + "</td><td class='num'>" + sp(x.net_ago, 0) +
        "</td><td class='num " + cls(dn) + "'>" + sp(dn, 0) + "</td><td class='num " + cls(x.med_g) + "'>" + pct(x.med_g) + "</td><td class='num'>" + pct(x.med_g_ago) + "</td><td class='num " + cls(dm) + "'>" + sp(dm) + "</td><td class='num " + cls(x.w_g) + "'>" + pct(x.w_g) + "</td><td class='num " + cls(x.med_acc) + "'>" + sp(x.med_acc) + "</td><td class='num " + cls(x.med_rev_g) + "'>" + pct(x.med_rev_g) + "</td><td class='num'>" + (num(x.beat) ? x.beat + "%" : "\u2014") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  var COLS = [["rank", "#"], ["t", "Company"], ["sector", "Sector"], ["cls", "Earnings"], ["g", "Growth on a year"], ["g_ago", "Growth a year ago"], ["dg", "Change in growth on a year"], ["ttm", "EPS, last 4 quarters"], ["prev", "EPS, 4 before"], ["q_yoy", "Latest quarter on a year"], ["acc", "Acceleration"], ["rev_g", "Revenue growth"], ["sur", "Last surprise"], ["mc", "Market value"], ["last", "Last report"]];
  function companiesHtml(doc, rows, sortKey, sortDir) {
    var s = doc.spx || {}, ge = gaugeOf(doc, "eps_yoy");
    var h = "<div class='pm-scroll'><table class='pm-tbl pm-co'><thead><tr>" + COLS.map(function (c) { return "<th data-sort='" + c[0] + "' class='" + (/^(g|g_ago|dg|ttm|prev|q_yoy|acc|rev_g|sur|mc|rank)$/.test(c[0]) ? "num" : "") + "'>" + c[1] + (sortKey === c[0] ? (sortDir === "asc" ? " \u25b2" : " \u25bc") : "") + "</th>"; }).join("") + "</tr></thead><tbody>";
    h += "<tr class='bench'><td class='num'></td><td class='nm'><b>S&amp;P 500</b> <span class='pm-dim'>index</span></td><td>All</td><td class='" + clsOf(s.cls) + "'>" + (CLS_WORD[s.cls] || "\u2014") + "</td><td class='num " + cls(s.g) + "'>" + pct(s.g) + "</td><td class='num'>" + pct(ge.year_ago) + "</td><td class='num " + cls(ge.change) + "'>" + sp(ge.change) + "</td><td class='num'>" + f2(s.ttm) + "</td><td></td><td></td><td></td><td></td><td></td><td></td><td>" + esc(monthWord(s.month)) + "</td></tr>";
    (rows || []).forEach(function (r) {
      var turned = r.cls === "growing" && r.cls_ago === "falling" ? " <span class='pm-chip pos'>turned up</span>" : (r.cls === "falling" && r.cls_ago === "growing" ? " <span class='pm-chip neg'>turned down</span>" : "");
      h += "<tr data-t='" + esc(r.t) + "'><td class='num'>" + (r.rank || "") + "</td><td class='nm'><b>" + esc(r.t) + "</b> <span class='pm-dim'>" + esc(r.name || "") + "</span></td><td>" + esc(r.sector || "") + "</td><td class='" + clsOf(r.cls) + "'>" + (CLS_WORD[r.cls] || "<span class='pm-dim'>" + esc(r.why || "no read") + "</span>") + turned +
        "</td><td class='num " + cls(r.g) + "'>" + pct(r.g) + "</td><td class='num'>" + pct(r.g_ago) + "</td><td class='num " + cls(r.dg) + "'>" + sp(r.dg) + "</td><td class='num'>" + f2(r.ttm) + "</td><td class='num'>" + f2(r.prev) + "</td><td class='num " + cls(r.q_yoy) + "'>" + pct(r.q_yoy) + "</td><td class='num " + cls(r.acc) + "'>" + sp(r.acc) + "</td><td class='num " + cls(r.rev_g) + "'>" + pct(r.rev_g) + "</td><td class='num " + cls(r.sur) + "'>" + pct(r.sur) + "</td><td class='num'>" + money(r.mc) + "</td><td>" + esc(r.last || "") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  /* a company's quarters [[date, eps, est, rev $M]] -> rows of [date, eps, same quarter a year earlier, growth %] */
  function quarterYoY(q) {
    var out = [];
    for (var i = 0; i < (q || []).length; i++) {
      var a = q[i][1], b = i >= 4 ? q[i - 4][1] : null;
      out.push([q[i][0], a, b, num(a) && num(b) && Math.abs(b) >= 0.05 ? (a - b) / Math.abs(b) * 100 : null, q[i][2], q[i][3]]);
    }
    return out;
  }
  function detailHtml(t, r, q) {
    var rows = quarterYoY(q).slice(-12).reverse();
    var h = "<div class='pm-det'><h3 class='pm-sub'>" + esc(t) + " \u00b7 " + esc((r && r.name) || "") + " <a href='/chart.html?symbol=" + encodeURIComponent(t) + "'>chart</a></h3>";
    h += "<div id='eg-det-chart' class='pm-chart' style='min-height:180px'></div>";
    h += "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Reported</th><th class='num'>EPS</th><th class='num'>Estimate</th><th class='num'>A year earlier</th><th class='num'>Growth on a year</th><th class='num'>Revenue</th></tr></thead><tbody>";
    rows.forEach(function (x) { h += "<tr><td>" + esc(x[0]) + "</td><td class='num'>" + f2(x[1]) + "</td><td class='num'>" + f2(x[4]) + "</td><td class='num'>" + f2(x[2]) + "</td><td class='num " + cls(x[3]) + "'>" + pct(x[3]) + "</td><td class='num'>" + (num(x[5]) ? money(x[5] * 1e6) : "\u2014") + "</td></tr>"; });
    return h + "</tbody></table></div></div>";
  }

  /* ---------------------------------------------------------------- canvas chart: lines, stacked areas, a second axis */
  function toTime(s) { s = String(s); return Date.parse((s.length === 7 ? s + "-15" : s.slice(0, 10)) + "T00:00:00Z"); }
  function chart(host, opt) {
    if (!host) return;
    host.innerHTML = "";
    var W = host.clientWidth || 800, H = opt.h || 260, dpr = (typeof window !== "undefined" && window.devicePixelRatio) || 1;
    var cv = document.createElement("canvas"); cv.width = W * dpr; cv.height = H * dpr; cv.style.width = W + "px"; cv.style.height = H + "px"; cv.style.display = "block";
    var tip = document.createElement("div"); tip.className = "pm-tip"; tip.style.display = "none";
    host.style.position = "relative"; host.appendChild(cv); host.appendChild(tip);
    var g = cv.getContext("2d"); if (!g) return;
    g.scale(dpr, dpr);
    var series = opt.series.map(function (s) { return { s: s, pts: s.pts.map(function (p) { return [toTime(p[0]), p[1], p[0]]; }) }; });
    var t0 = Infinity, t1 = -Infinity, rng = { l: [Infinity, -Infinity], r: [Infinity, -Infinity] };
    series.forEach(function (S) {
      var ax = S.s.right ? "r" : "l";
      S.pts.forEach(function (p) { if (!num(p[1])) return; t0 = Math.min(t0, p[0]); t1 = Math.max(t1, p[0]); var v = S.s.stackTop != null ? S.s.stackTop(p) : p[1]; rng[ax][0] = Math.min(rng[ax][0], v); rng[ax][1] = Math.max(rng[ax][1], v); });
    });
    if (t0 === Infinity) { host.innerHTML = "<div class='pm-empty'>no data</div>"; return; }
    ["l", "r"].forEach(function (ax) {
      var R = rng[ax]; if (R[0] === Infinity) return;
      if (opt.zero) { R[0] = Math.min(R[0], 0); R[1] = Math.max(R[1], 0); }
      if (ax === "l" && opt.lo != null) R[0] = opt.lo; if (ax === "l" && opt.hi != null) R[1] = opt.hi;
      if (R[1] === R[0]) { R[1] += 1; R[0] -= 1; }
      if (!(ax === "l" && opt.lo != null)) { var pad = (R[1] - R[0]) * 0.06; R[1] += pad; R[0] -= pad; }
    });
    var hasR = rng.r[0] !== Infinity;
    var L = 50, Rm = hasR ? 50 : 10, T = 10, B = 22;
    function X(t) { return L + (t - t0) / (t1 - t0 || 1) * (W - L - Rm); }
    function Y(v, ax) { var R = rng[ax || "l"]; return T + (R[1] - v) / (R[1] - R[0]) * (H - T - B); }
    g.fillStyle = "#000"; g.fillRect(0, 0, W, H);
    g.strokeStyle = "#1c1c1c"; g.fillStyle = "#8c8c8c"; g.font = "10px IBM Plex Mono, monospace"; g.lineWidth = 1;
    for (var k = 0; k <= 4; k++) {
      var yy = T + (H - T - B) * (1 - k / 4), vl = rng.l[0] + (rng.l[1] - rng.l[0]) * k / 4;
      g.beginPath(); g.moveTo(L, yy); g.lineTo(W - Rm, yy); g.stroke();
      g.fillText(opt.fmt ? opt.fmt(vl) : vl.toFixed(0), 4, yy + 3);
      if (hasR) { var vr = rng.r[0] + (rng.r[1] - rng.r[0]) * k / 4; g.fillText(opt.fmtR ? opt.fmtR(vr) : vr.toFixed(0), W - Rm + 4, yy + 3); }
    }
    var y0 = new Date(t0).getUTCFullYear(), y1 = new Date(t1).getUTCFullYear(), step = Math.max(1, Math.ceil((y1 - y0) / Math.max(4, Math.floor(W / 80))));
    for (var yr = y0 + 1; yr <= y1; yr += step) { var tx = X(Date.UTC(yr, 0, 1)); g.fillText(String(yr), tx - 12, H - 6); g.beginPath(); g.moveTo(tx, T); g.lineTo(tx, H - B); g.stroke(); }
    if (opt.split) { var sx = X(toTime(opt.split)); g.strokeStyle = "#F0B42966"; g.setLineDash([2, 4]); g.beginPath(); g.moveTo(sx, T); g.lineTo(sx, H - B); g.stroke(); g.setLineDash([]); g.fillStyle = "#F0B429"; g.fillText("tested from here", sx + 4, H - B - 6); }
    if (opt.zero && rng.l[0] < 0) { g.strokeStyle = "#555"; g.setLineDash([3, 3]); g.beginPath(); g.moveTo(L, Y(0)); g.lineTo(W - Rm, Y(0)); g.stroke(); g.setLineDash([]); }
    series.forEach(function (S) {
      var s = S.s, ax = s.right ? "r" : "l";
      if (s.area) {
        g.fillStyle = s.fill || s.color; g.beginPath(); var st = false, lastX = null;
        S.pts.forEach(function (p) { if (!num(p[1])) return; var x = X(p[0]), top = s.stackTop ? s.stackTop(p) : p[1]; if (!st) { g.moveTo(x, Y(s.base ? s.base(p) : 0, ax)); st = true; } g.lineTo(x, Y(top, ax)); lastX = x; });
        for (var i = S.pts.length - 1; i >= 0; i--) { var p = S.pts[i]; if (!num(p[1])) continue; g.lineTo(X(p[0]), Y(s.base ? s.base(p) : 0, ax)); }
        g.closePath(); g.fill();
        return;
      }
      if (s.bars) {
        var bw = Math.max(1, (W - L - Rm) / S.pts.length * 0.8);
        S.pts.forEach(function (p) { if (!num(p[1])) return; g.fillStyle = p[1] >= 0 ? (s.color || COL.up) : (s.colorDn || COL.dn); var y = Y(p[1], ax), yz = Y(0, ax); g.fillRect(X(p[0]) - bw / 2, Math.min(y, yz), bw, Math.abs(yz - y)); });
        return;
      }
      g.strokeStyle = s.color; g.lineWidth = s.w || 1.6; g.setLineDash(s.dash ? [4, 3] : []);
      g.beginPath(); var on = false;
      S.pts.forEach(function (p) { if (!num(p[1])) { on = false; return; } var x = X(p[0]), y = Y(p[1], ax); if (on) g.lineTo(x, y); else { g.moveTo(x, y); on = true; } });
      g.stroke(); g.setLineDash([]);
    });
    var lg = opt.series.filter(function (s) { return s.name; }), lx = L + 6;
    g.font = "10.5px IBM Plex Mono, monospace";
    lg.forEach(function (s) { g.fillStyle = s.color; g.fillRect(lx, T + 4, 9, 9); g.fillStyle = "#cfcfcf"; var t = s.name + (s.right ? " (right)" : ""); g.fillText(t, lx + 13, T + 12); lx += 22 + g.measureText(t).width; });
    cv.addEventListener("mousemove", function (e) {
      var rc = cv.getBoundingClientRect(), x = e.clientX - rc.left, t = t0 + (x - L) / (W - L - Rm) * (t1 - t0);
      var lines = [];
      series.forEach(function (S) {
        var best = null; for (var i = 0; i < S.pts.length; i++) { if (S.pts[i][0] <= t) best = S.pts[i]; else break; }
        if (best && num(best[1]) && S.s.name) { if (!lines.length) lines.push(monthWord(String(best[2]).slice(0, 7))); lines.push("<span style='color:" + S.s.color + "'>\u25cf</span> " + esc(S.s.name) + " " + ((S.s.right ? opt.fmtR : opt.fmt) ? (S.s.right ? opt.fmtR : opt.fmt)(best[1]) : best[1].toFixed(1))); }
      });
      if (!lines.length) return;
      tip.innerHTML = lines.join("<br>"); tip.style.display = "block"; tip.style.left = Math.min(W - 260, Math.max(0, x + 12)) + "px"; tip.style.top = "8px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }

  /* ---------------------------------------------------------------- mount */
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var st = { doc: null, hist: null, q: null, filter: "all", sort: null, dir: "desc", all: false, bview: "mix", eview: "growth", sec: "all", dview: "yoy", sview: "level", gview: "level", open: null };
    function get(u) { return win.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }); }
    function F(name) { return ((st.hist || {}).fields || {})[name] || []; }
    function M() { return (st.hist || {}).months || []; }
    function drawBreadth() {
      if (!st.hist) return;
      var ms = M(), from = "1996-01";
      if (st.bview === "yoy") {
        chart($("eg-breadth"), { zero: true, fmt: function (v) { return sp(v, 0); }, split: "2011-01", series: [
          { name: "net breadth, change on a year (pts)", color: COL.acc, bars: true, pts: since(yoyDiff(ms, F("net")), "1997-01") },
          { name: "share growing, change (pts)", color: COL.up, w: 1.6, pts: since(yoyDiff(ms, F("grow")), "1997-01") },
          { name: "share falling, change (pts)", color: COL.dn, w: 1.6, dash: true, pts: since(yoyDiff(ms, F("fall")), "1997-01") }] });
      } else if (st.bview === "net") {
        chart($("eg-breadth"), { zero: true, fmt: function (v) { return sp(v, 0); }, fmtR: function (v) { return sp(v, 0) + "%"; }, series: [
          { name: "net breadth (growing minus falling)", color: COL.cyan, w: 2, pts: pairs(ms, F("net"), from) },
          { name: "S&P 500 earnings growth", color: COL.amber, right: true, pts: pairs(ms, F("eps_yoy"), from).map(function (p) { return [p[0], num(p[1]) ? Math.max(-80, Math.min(80, p[1])) : null]; }) }] });
      } else {
        var gw = F("grow"), fl = F("flat"), fa = F("fall"), idx = {}; ms.forEach(function (m, i) { idx[m] = i; });
        chart($("eg-breadth"), { lo: 0, hi: 100, fmt: function (v) { return v.toFixed(0) + "%"; }, series: [
          { name: "falling", color: COL.dn, fill: "rgba(239,68,68,.55)", area: true, pts: pairs(ms, fa, from), stackTop: function (p) { return 100; }, base: function (p) { var i = idx[p[2]]; return 100 - fa[i]; } },
          { name: "flat", color: COL.flat, fill: "rgba(140,140,140,.45)", area: true, pts: pairs(ms, fl, from), stackTop: function (p) { var i = idx[p[2]]; return gw[i] + fl[i]; }, base: function (p) { var i = idx[p[2]]; return gw[i]; } },
          { name: "growing", color: COL.up, fill: "rgba(34,197,94,.6)", area: true, pts: pairs(ms, gw, from), stackTop: function (p) { return p[1]; } }] });
      }
    }
    function drawEps() {
      if (!st.hist) return;
      var ms = M();
      if (st.eview === "level") chart($("eg-eps"), { fmt: function (v) { return "$" + v.toFixed(0); }, series: [{ name: "S&P 500 earnings per share, 12 months ($)", color: COL.amber, w: 2, pts: pairs(ms, F("eps"), "1990-01") }] });
      else if (st.eview === "yoy") chart($("eg-eps"), { zero: true, fmt: function (v) { return sp(v, 0); }, split: "2011-01", series: [
        { name: "S&P 500 earnings growth, change on a year (pts)", color: COL.amber, bars: true, colorDn: COL.dn, pts: clip(since(yoyDiff(ms, F("eps_yoy")), "1991-01"), 100) },
        { name: "median company growth, change (pts)", color: COL.cyan, w: 1.6, pts: clip(since(yoyDiff(ms, F("med_g")), "1997-01"), 100) },
        { name: "median revenue growth, change (pts)", color: COL.violet, dash: true, pts: clip(since(yoyDiff(ms, F("med_rev_g")), "1997-01"), 100) }] });
      else if (st.eview === "acc") chart($("eg-eps"), { zero: true, fmt: function (v) { return sp(v, 0); }, series: [{ name: "acceleration: growth now minus 3 months before (pts)", color: COL.violet, bars: true, pts: pairs(ms, F("eps_acc"), "1990-01").map(function (p) { return [p[0], num(p[1]) ? Math.max(-60, Math.min(60, p[1])) : null]; }) }] });
      else chart($("eg-eps"), { zero: true, fmt: function (v) { return sp(v, 0) + "%"; }, series: [
        { name: "S&P 500 earnings growth on a year", color: COL.amber, w: 2, pts: pairs(ms, F("eps_yoy"), "1990-01").map(function (p) { return [p[0], num(p[1]) ? Math.max(-80, Math.min(120, p[1])) : null]; }) },
        { name: "median company", color: COL.cyan, pts: pairs(ms, F("med_g"), "1996-01") },
        { name: "median revenue growth", color: COL.violet, dash: true, pts: pairs(ms, F("med_rev_g"), "1996-01") }] });
    }
    function drawSectorHist() {
      if (!st.hist) return;
      var ms = M(), name = st.sec, vals = name === "all" ? F("net") : ((st.hist.sectors || {})[name] || []);
      var nm = name === "all" ? "S&P 500" : name;
      if (st.sview === "yoy") {
        $("eg-sec-title").textContent = nm + ": net earnings breadth, change from a year ago";
        chart($("eg-sechist"), { zero: true, fmt: function (v) { return sp(v, 0); }, split: "2011-01", series: [
          { name: nm + " net breadth, change on a year (pts)", color: COL.acc, bars: true, pts: since(yoyDiff(ms, vals), "1997-01") }] });
      } else {
        $("eg-sec-title").textContent = nm + ": net earnings breadth since 1996";
        chart($("eg-sechist"), { zero: true, fmt: function (v) { return sp(v, 0); }, series: [
          { name: nm + " net breadth", color: COL.cyan, w: 2, pts: pairs(ms, vals, "1996-01") },
          { name: "change on a year", color: COL.acc, dash: true, pts: since(yoyDiff(ms, vals), "1997-01") }] });
      }
    }
    function drawDxy() {
      if (!st.hist) return;
      var ms = M();
      if (st.dview === "level") chart($("eg-dxy"), { fmt: function (v) { return v.toFixed(0); }, fmtR: function (v) { return "$" + v.toFixed(0); }, series: [
        { name: "dollar index (DXY)", color: COL.blue, w: 2, pts: pairs(ms, F("dxy"), "1990-01") },
        { name: "S&P 500 earnings per share", color: COL.amber, right: true, pts: pairs(ms, F("eps"), "1990-01") }] });
      else chart($("eg-dxy"), { zero: true, fmt: function (v) { return sp(v, 0) + "%"; }, fmtR: function (v) { return sp(v, 0) + "%"; }, split: "2011-01", series: [
        { name: "dollar index, change on a year", color: COL.blue, w: 2, pts: pairs(ms, F("dxy_yoy"), "1990-01") },
        { name: "S&P 500 earnings growth", color: COL.amber, right: true, pts: pairs(ms, F("eps_yoy"), "1990-01").map(function (p) { return [p[0], num(p[1]) ? Math.max(-80, Math.min(120, p[1])) : null]; }) }] });
    }
    function drawMacro() {
      if (!st.hist) return;
      var ms = M();
      if (st.gview === "yoy") {
        var ptsf = function (v) { return sp(v, 1); };
        chart($("eg-erp"), { zero: true, fmt: ptsf, split: "2011-01", series: [
          { name: "earnings yield, change on a year (pts)", color: COL.amber, w: 2, pts: since(yoyDiff(ms, F("ey")), "1991-01") },
          { name: "10-year Treasury, change (pts)", color: COL.blue, pts: since(yoyDiff(ms, F("y10")), "1991-01") },
          { name: "gap, change (pts)", color: COL.cyan, bars: true, pts: since(yoyDiff(ms, F("erp")), "1991-01") }] });
        chart($("eg-margin"), { zero: true, fmt: function (v) { return sp(v, 1); }, split: "2011-01", series: [
          { name: "profit margin, change on a year (pts of GDP)", color: COL.up, bars: true, pts: since(yoyDiff(ms, F("margin")), "1991-01") }] });
        chart($("eg-beat"), { zero: true, fmt: function (v) { return sp(v, 0); }, fmtR: function (v) { return sp(v, 0); }, split: "2011-01", series: [
          { name: "beat rate, change on a year (pts)", color: COL.up, bars: true, pts: since(yoyDiff(ms, F("beat")), "1997-01") },
          { name: "average surprise, change (pts)", color: COL.acc, right: true, pts: since(yoyDiff(ms, F("sur")), "1997-01") }] });
        return;
      }
      chart($("eg-erp"), { zero: true, fmt: function (v) { return v.toFixed(1) + "%"; }, series: [
        { name: "earnings yield", color: COL.amber, w: 2, pts: pairs(ms, F("ey"), "1990-01") },
        { name: "10-year Treasury", color: COL.blue, pts: pairs(ms, F("y10"), "1990-01") },
        { name: "gap (earnings yield minus 10-year)", color: COL.cyan, dash: true, pts: pairs(ms, F("erp"), "1990-01") }] });
      chart($("eg-margin"), { fmt: function (v) { return v.toFixed(1) + "%"; }, series: [
        { name: "US corporate profits after tax, % of GDP", color: COL.up, w: 2, pts: pairs(ms, F("margin"), "1990-01") }] });
      chart($("eg-beat"), { fmt: function (v) { return v.toFixed(0) + "%"; }, fmtR: function (v) { return sp(v, 0) + "%"; }, series: [
        { name: "beat rate, last 3 months", color: COL.up, w: 2, pts: pairs(ms, F("beat"), "1996-01") },
        { name: "average surprise", color: COL.acc, right: true, pts: pairs(ms, F("sur"), "1996-01") }] });
    }
    function drawCompanies() {
      var rows = filterRows(st.doc.companies || [], st.filter);
      rows = sortRows(rows, st.sort, st.dir);
      var shown = st.all ? rows : rows.slice(0, 60);
      $("eg-companies").innerHTML = companiesHtml(st.doc, shown, st.sort, st.dir);
      $("eg-all").textContent = st.all || rows.length <= 60 ? "Showing all " + rows.length : "Show all " + rows.length;
      Array.prototype.forEach.call(d.querySelectorAll("button[data-eg-f]"), function (b) { b.classList.toggle("on", b.getAttribute("data-eg-f") === st.filter); });
    }
    function openDetail(t) {
      var r = (st.doc.companies || []).filter(function (x) { return x.t === t; })[0];
      var box = $("eg-detail");
      function show() {
        var q = ((st.q || {}).q || {})[t] || [];
        box.innerHTML = detailHtml(t, r, q);
        var yy = quarterYoY(q);
        chart($("eg-det-chart"), { h: 180, zero: true, fmt: function (v) { return "$" + v.toFixed(2); }, fmtR: function (v) { return sp(v, 0) + "%"; }, series: [
          { name: "quarterly EPS", color: COL.amber, w: 2, pts: yy.map(function (x) { return [x[0], x[1]]; }) },
          { name: "growth on a year", color: COL.cyan, right: true, dash: true, pts: yy.map(function (x) { return [x[0], num(x[3]) ? Math.max(-150, Math.min(150, x[3])) : null]; }) }] });
        box.scrollIntoView({ block: "nearest" });
      }
      if (st.q) show();
      else { box.innerHTML = "<div class='pm-empty'>loading quarters\u2026</div>"; get("/data/earnings-growth/q.json").then(function (j) { st.q = j; show(); }).catch(function () { box.innerHTML = "<div class='pm-empty'>could not load the quarters</div>"; }); }
    }
    function setSeg(attr, val) { Array.prototype.forEach.call(d.querySelectorAll("button[" + attr + "]"), function (b) { b.classList.toggle("on", b.getAttribute(attr) === val); }); }
    d.addEventListener("click", function (e) {
      var tgt = e.target, b;
      if ((b = tgt.closest && tgt.closest("button[data-eg-b]"))) { st.bview = b.getAttribute("data-eg-b"); setSeg("data-eg-b", st.bview); drawBreadth(); return; }
      if ((b = tgt.closest && tgt.closest("button[data-eg-e]"))) { st.eview = b.getAttribute("data-eg-e"); setSeg("data-eg-e", st.eview); drawEps(); return; }
      if ((b = tgt.closest && tgt.closest("button[data-eg-s]"))) { st.sview = b.getAttribute("data-eg-s"); setSeg("data-eg-s", st.sview); drawSectorHist(); return; }
      if ((b = tgt.closest && tgt.closest("button[data-eg-g]"))) { st.gview = b.getAttribute("data-eg-g"); setSeg("data-eg-g", st.gview); drawMacro(); return; }
      if ((b = tgt.closest && tgt.closest("button[data-eg-d]"))) { st.dview = b.getAttribute("data-eg-d"); setSeg("data-eg-d", st.dview); drawDxy(); return; }
      if ((b = tgt.closest && tgt.closest("button[data-eg-f]"))) { st.filter = b.getAttribute("data-eg-f"); drawCompanies(); return; }
      if (tgt.id === "eg-all") { st.all = !st.all; drawCompanies(); return; }
      var th = tgt.closest && tgt.closest(".pm-co th[data-sort]");
      if (th) { var k = th.getAttribute("data-sort"); if (st.sort === k) st.dir = st.dir === "desc" ? "asc" : "desc"; else { st.sort = k; st.dir = /^(t|sector|rank)$/.test(k) ? "asc" : "desc"; } drawCompanies(); return; }
      var tr = tgt.closest && tgt.closest(".pm-co tr[data-t]");
      if (tr) { openDetail(tr.getAttribute("data-t")); return; }
      var sr = tgt.closest && tgt.closest(".pm-sec tr[data-sec]");
      if (sr) { st.sec = sr.getAttribute("data-sec"); var sel = $("eg-sec"); if (sel) sel.value = st.sec; drawSectorHist(); return; }
    });
    d.addEventListener("change", function (e) { if (e.target.id === "eg-sec") { st.sec = e.target.value; drawSectorHist(); } });
    get("/data/earnings-growth.json").then(function (doc) {
      st.doc = doc;
      $("eg-status").innerHTML = statusHtml(doc);
      $("eg-today").innerHTML = todayHtml(doc);
      $("eg-sectors").innerHTML = sectorsHtml(doc);
      $("eg-gauges").innerHTML = gaugesHtml(doc);
      $("eg-record").innerHTML = recordHtml(doc);
      $("eg-dxylead").innerHTML = dxyLeadHtml(doc);
      if ($("eg-yoyrec")) $("eg-yoyrec").innerHTML = yoyRecordHtml(doc);
      var sel = $("eg-sec");
      if (sel) { sel.innerHTML = "<option value='all'>S&amp;P 500</option>" + (doc.sectors || []).map(function (s) { return "<option>" + esc(s.sector) + "</option>"; }).join(""); }
      drawCompanies();
      d.body.setAttribute("data-eg-ready", "1");
      get("/data/earnings-growth/history.json").then(function (h) { st.hist = h; drawBreadth(); drawEps(); drawSectorHist(); drawDxy(); drawMacro(); d.body.setAttribute("data-eg-hist", "1"); })
        .catch(function (e) { $("eg-breadth").innerHTML = "<div class='pm-empty'>could not load the history (" + esc(e && e.message) + ")</div>"; });
    }).catch(function (e) { $("eg-status").innerHTML = "Could not load the earnings growth desk (" + esc(e && e.message) + ")."; });
    var rt = null;
    win.addEventListener("resize", function () { clearTimeout(rt); rt = setTimeout(function () { drawBreadth(); drawEps(); drawSectorHist(); drawDxy(); drawMacro(); }, 250); });
  }

  var API = { VERSION: VERSION, mount: mount, sortRows: sortRows, filterRows: filterRows, yoyDiff: yoyDiff, pairs: pairs, quarterYoY: quarterYoY, pct: pct,
    statusHtml: statusHtml, todayHtml: todayHtml, gaugesHtml: gaugesHtml, recordHtml: recordHtml, dxyLeadHtml: dxyLeadHtml, sectorsHtml: sectorsHtml,
    companiesHtml: companiesHtml, detailHtml: detailHtml, yoyPct: yoyPct, yoyRecordHtml: yoyRecordHtml };
  if (typeof module !== "undefined" && module.exports) module.exports = API;
  if (typeof window !== "undefined") window.JHEarningsGrowth = API;
})();
