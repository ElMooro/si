/* jh-pick-models.js 1.0.0 (2026-12-19; 1.2.0 2026-12-23 adds the strict test column) - the page behind /pick-models.html.
   Khalid, 2026-12-19 06:27 UTC: "Next batch is hedge funds and institutional investors tools to pick up stock and etfs and
   different asset classes".
   Reads /data/pick-models.json, /data/pick-models/record.json and (on "show all") /data/pick-models/stocks.json from engine
   justhodl-pick-models (daily 01:25 UTC). Draws today's picks (S&P 500 first), the tested scorecard of 17 picking models
   (rules picked on 1996-2010, judged on 2011-2026), growth of $1 since 1996 for the chosen model with a change-on-a-year view
   and year-by-year bars, the S&P 500 stock ranking (leaders first), and the ETF, country, commodity and government bond
   rankings. Pure helpers are exported for tests/pick-models-page.test.js. */
(function () {
  "use strict";
  var VERSION = "1.2.0";
  var COL = { up: "#22c55e", dn: "#ef4444", amber: "#f59e0b", blue: "#42a5f5", grey: "#8c8c8c", acc: "#F0B429" };
  var STOCK_COLS = [["vmq", "V+M+Q"], ["def", "Defensive"], ["resmom", "Resid mom"], ["high52", "52w high"], ["indmom", "Industry mom"],
    ["lowbeta", "Low beta"], ["nsi", "Buybacks"], ["agr", "Asset growth"], ["magic", "Magic"], ["qmj", "QMJ"],
    ["annprem", "Earnings month"], ["season", "Seasonal"], ["dd", "Default safety"], ["lowvol", "Low vol"], ["lowcorr", "Low corr"]];
  var TRAP = { altman: "Altman Z", beneish: "Beneish M", dd: "Default risk" };
  var ORDER = { edge: 0, weak: 1, risk: 2, none: 3 };

  function num(x) { return typeof x === "number" && isFinite(x); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pc(x, nd) { return num(x) ? (x >= 0 ? "+" : "\u2212") + Math.abs(x * 100).toFixed(nd == null ? 1 : nd) + "%" : "\u2014"; }
  function pp(x) { return num(x) ? (x * 100).toFixed(1) + "%" : "\u2014"; }
  function f1(x) { return num(x) ? x.toFixed(1) : "\u2014"; }
  function f2(x) { return num(x) ? x.toFixed(2) : "\u2014"; }
  /* one bar with Proven tools: an edge whose lead since 2011 has a t under 2 is a weak edge, under 1 no edge */
  function graded(m) { var t = ((m.record || {}).late || {}).t; return m.verdict === "edge" && num(t) && t < 2 ? (t < 1 ? "none" : "weak") : m.verdict; }
  function verdictTag(v) { if (v === "weak") return "<span class='pm-v weak'>WEAK EDGE</span>"; return v === "edge" ? "<span class='pm-v edge'>TESTED EDGE</span>" : (v === "risk" ? "<span class='pm-v risk'>CUTS RISK</span>" : "<span class='pm-v none'>NO EDGE</span>"); }
  function cls(x) { return num(x) ? (x >= 0 ? "pos" : "neg") : ""; }
  function pctCls(p) { return !num(p) ? "" : (p >= 80 ? "pos" : (p <= 20 ? "neg" : "")); }

  /* S&P 500 pinned first, then by a column (leaders first by default) */
  function sortWithBench(rows, key, dir, benchKey) {
    var bench = rows.filter(function (r) { return benchKey && r[benchKey.k] === benchKey.v; });
    var rest = rows.filter(function (r) { return !(benchKey && r[benchKey.k] === benchKey.v); });
    if (key) {
      rest = rest.slice().sort(function (a, b) {
        var x = key(a), y = key(b);
        if (!num(x) && !num(y)) return 0; if (!num(x)) return 1; if (!num(y)) return -1;
        return dir * (x - y);
      });
    }
    return bench.concat(rest);
  }
  /* models: edge first, then cuts risk, then none; inside each the larger 2011-2026 gain first */
  function modelOrder(models) {
    return models.slice().sort(function (a, b) {
      var d = ORDER[graded(a)] - ORDER[graded(b)];
      if (d) return d;
      var la = (a.record.late || {}), lb = (b.record.late || {});
      return ((lb.cagr || 0) - (lb.cagr_all || 0)) - ((la.cagr || 0) - (la.cagr_all || 0));
    });
  }
  function recordTip(m) {
    var e = m.record.early || {}, l = m.record.late || {}, a = m.record.all || {}, hz = m.record.horizons || {};
    var vs = m.vs || "all";
    var lines = [m.name + " (" + m.who + ")", "Ranks on: " + m.how, "Universe: " + m.universe,
      "1996-2010: picks " + pp(e.cagr) + " a year vs " + vs + " " + pp(e.cagr_all) + ", beat in " + pp(e.hit_rate) + " of months, t " + f2(e.t),
      "2011-2026: picks " + pp(l.cagr) + " a year vs " + vs + " " + pp(l.cagr_all) + ", beat in " + pp(l.hit_rate) + " of months, t " + f2(l.t),
      "Worst fall from 2011: picks " + pp(l.mdd) + " vs " + vs + " " + pp(l.mdd_all) + "; swings " + pp(l.vol) + " vs " + pp(l.vol_all),
      "Whole record " + (a.from || "") + " to " + (a.to || "") + ": Sharpe " + f2(a.sharpe) + " vs " + f2(a.sharpe_all)];
    if (hz.f12) lines.push("Held 12 months: picks ahead in " + pp(hz.f12.hit_rate) + " of starts, " + pc(hz.f12.excess) + " on average");
    lines.push(m.note);
    return lines.join("\n");
  }
  /* 2026-12-23 strict test (aws/shared/strict_test.py): after trading costs, survivors and the luck bar */
  var SW = { pass: "PASSES STRICT", after_costs: "HOLDS AFTER COSTS", weak: "WEAK AFTER COSTS", fails: "GONE AFTER COSTS", untested: "NOT CHECKED" };
  function strictCell(m) {
    var st = (m.record || {}).strict, l = st && st.late;
    if (!st || !st.verdict) return "<span class='pm-dim'>\u2014</span>";
    var v = st.verdict, risk = graded(m) === "risk";
    var word = risk ? (st.cuts_risk ? "STILL CUTS RISK" : "NO SMALLER FALL") : (SW[v] || v), cl = risk ? (st.cuts_risk ? "pass" : "fails") : v;
    return "<span class='pm-st " + esc(cl) + "' title='" + esc(st.words || "") + "'>" + word + "</span>" + (l ? "<div class='pm-dim'>" + pp(l.net_ann) + " vs " + pp(l.base_ann) + ", t " + f2(l.t) + "</div>" : "");
  }
  function scorecard(doc) {
    var ms = modelOrder(doc.models || []);
    var b = ((doc.models || [])[0] || { record: {} }).record || {};
    var be = b.early || {}, bl = b.late || {};
    var h = "<div class='pm-scroll'><table class='pm-tbl pm-score'><thead><tr><th>Model</th><th>Picks from</th><th>Verdict</th>" +
      "<th class='num'>1996-2010 picks</th><th class='num'>vs all</th><th class='num'>t</th><th class='num'>2011-2026 picks</th><th class='num'>vs all</th>" +
      "<th class='num'>Worst fall since 2011</th><th class='num'>vs all</th><th class='num'>Sharpe</th><th title='The stricter bar a fund applies: trading costs from the names replaced each month, survivors, and the luck bar (t 2 from 2011, t 3 on the whole record)'>After costs, from 2011</th><th>What it says</th></tr></thead><tbody>";
    h += "<tr class='bench'><td class='nm'>S&amp;P 500 members, all held equally</td><td>S&amp;P 500</td><td>benchmark</td><td class='num'>" + pp(be.cagr_all) +
      "</td><td class='num'>\u2014</td><td class='num'>\u2014</td><td class='num'>" + pp(bl.cagr_all) + "</td><td class='num'>\u2014</td><td class='num'>" + pp(bl.mdd_all) +
      "</td><td class='num'>\u2014</td><td class='num'>" + f2((b.all || {}).sharpe_all) + "</td><td>\u2014</td><td class='note'>What every stock model is measured against.</td></tr>";
    var fam = null;
    ms.forEach(function (m) {
      if (graded(m) !== fam) { fam = graded(m); h += "<tr class='grp'><td colspan='13'>" + (fam === "edge" ? "Tested edge" : fam === "weak" ? "Weak edge: ahead after 2010 too, but by little enough to be partly luck" : (fam === "risk" ? "Cuts risk" : "No edge")) + "</td></tr>"; }
      var e = m.record.early || {}, l = m.record.late || {}, a = m.record.all || {};
      h += "<tr data-id='" + esc(m.id) + "' title='" + esc(recordTip(m)) + "'><td class='nm'>" + esc(m.name) + "<div class='pm-dim'>" + esc(m.who) + "</div></td><td>" + esc(m.universe) +
        "</td><td>" + verdictTag(graded(m)) + "</td><td class='num " + cls((e.cagr || 0) - (e.cagr_all || 0)) + "'>" + pp(e.cagr) + "</td><td class='num'>" + pp(e.cagr_all) +
        "</td><td class='num'>" + f2(e.t) + "</td><td class='num " + cls((l.cagr || 0) - (l.cagr_all || 0)) + "'>" + pp(l.cagr) + "</td><td class='num'>" + pp(l.cagr_all) +
        "</td><td class='num'>" + pp(l.mdd) + "</td><td class='num'>" + pp(l.mdd_all) + "</td><td class='num'>" + f2(a.sharpe) + "</td><td>" + strictCell(m) + "</td><td class='note'>" + esc(m.note) + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function stockTip(r) {
    var v = r.v || {};
    return [r.t + " " + (r.name || ""), "Value + momentum + quality rank " + f1(r.vmq) + " of 100; defensive " + f1(r.def),
      "Residual momentum " + f2(v.resmom) + " (swing-scaled), 12-1 momentum " + pc(v.mom), "Price vs 52-week high " + pp(v.high52) + ", beta " + f2(v.beta),
      "Shares over a year " + pc(num(v.nsi) ? -v.nsi : null) + ", assets " + pc(num(v.agr) ? -v.agr : null),
      "Earnings yield " + pp(v.ey) + ", book to price " + f2(v.bp) + ", operating profit / EV " + pp(v.m_ey) + ", return on capital " + pp(v.m_roc),
      "Altman Z " + f2(v.altman) + (r.traps.indexOf("altman") >= 0 ? " (distress zone)" : "") + ", Beneish M " + f2(v.beneish) + (r.traps.indexOf("beneish") >= 0 ? " (earnings may be managed)" : ""),
      "Distance to default " + f2(v.dd) + (r.traps.indexOf("dd") >= 0 ? " (riskiest fifth: default-risk warning)" : "") + ", swing over a year " + pp(v.vol)].join("\n");
  }
  function stockValue(r, k) { return k === "vmq" ? r.vmq : (k === "def" ? r.def : (r.p || {})[k]); }
  function stocksHtml(rows, bench, sortKey, dir) {
    var list = sortKey ? sortWithBench(rows, function (r) { return stockValue(r, sortKey); }, dir || -1) : rows;
    var h = "<div class='pm-scroll'><table class='pm-tbl pm-stocks'><thead><tr><th>#</th><th>Stock</th><th>Sector</th>" +
      STOCK_COLS.map(function (c) { return "<th class='num' data-sort='" + c[0] + "'>" + c[1] + "</th>"; }).join("") + "<th>Traps</th></tr></thead><tbody>";
    h += "<tr class='bench' data-sym='SPY'><td>\u2014</td><td class='nm'>S&amp;P 500</td><td>12 months " + pc(bench.r12) + "</td><td class='num' colspan='" + STOCK_COLS.length +
      "'>12-1 momentum " + pc(bench.mom) + " \u00b7 each stock below is ranked 0-100 against the other members (100 = best)</td><td></td></tr>";
    list.forEach(function (r) {
      h += "<tr data-sym='" + esc(r.t) + "' title='" + esc(stockTip(r)) + "'><td>" + r.rank + "</td><td class='nm'><b>" + esc(r.t) + "</b> <span class='pm-dim'>" + esc(r.name || "") +
        "</span></td><td>" + esc(r.sector || "") + "</td>" + STOCK_COLS.map(function (c) { var v = stockValue(r, c[0]); return "<td class='num " + pctCls(v) + "'>" + (num(v) ? Math.round(v) : "\u2014") + "</td>"; }).join("") +
        "<td>" + (r.traps || []).map(function (t) { return "<span class='pm-chip neg'>" + esc(TRAP[t] || t) + "</span>"; }).join(" ") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function riskHtml(doc, sort) {
    var dr = doc.default_risk;
    if (!dr || !dr.record) return "<p class='pm-note'>The default-risk warning appears after the next run.</p>";
    var e = dr.record.early || {}, l = dr.record.late || {};
    function x(a, b) { return num(a) && num(b) && b > 0 ? (a / b).toFixed(1) + "x" : "\u2014"; }
    function tile(lbl, big, say) { return "<div class='pm-tile'><div class='lbl'>" + lbl + "</div><div class='big'>" + big + "</div><div class='say'>" + say + "</div></div>"; }
    var h = "<div class='pm-tiles'>" + tile("Flagged today", String(dr.flagged_today || 0), "S&amp;P 500 members in the riskiest fifth by distance to default. It is always a fifth of the index, so a flag is a rank, not a sign the company is about to fail") +
      tile("Crash odds 2011-2026", x(l.fall_share, l.fall_share_all), "fell 15%+ the next month " + pp(l.fall_share) + " of the time vs " + pp(l.fall_share_all) + " for all members") +
      tile("Crash odds 1996-2010", x(e.fall_share, e.fall_share_all), "when the rule was set: " + pp(e.fall_share) + " vs " + pp(e.fall_share_all)) +
      tile("Verdict", verdictTag(dr.record.verdict), "average month " + pc(l.excess_m, 2) + " vs all members since 2011 (t " + f2(l.t) + "): a crash warning, not a return signal") + "</div>";
    var rows = (dr.flagged || []).slice(), near = sort === "dd";
    if (near) rows.sort(function (a, b) { return (num(a[3]) ? a[3] : 1e9) - (num(b[3]) ? b[3] : 1e9); });
    h += "<div class='pm-sorts'>Order: <button type='button' class='pm-btn' data-risk-sort='size' aria-pressed='" + !near + "'>Largest companies first</button> " +
      "<button type='button' class='pm-btn' data-risk-sort='dd' aria-pressed='" + near + "'>Closest to default first</button></div>";
    h += "<div class='pm-scroll'><table class='pm-tbl pm-dd'><thead><tr><th>#</th><th>Stock</th><th>Sector</th><th class='num'>Distance to default</th><th class='num'>Swing (1 year)</th><th class='num'>Market value</th></tr></thead><tbody>";
    var b = doc.bench || {};
    h += "<tr class='bench' data-sym='SPY'><td>\u2014</td><td class='nm'>S&amp;P 500</td><td>12 months " + pc(b.r12) + "</td><td class='num' colspan='3'>flagged = bottom fifth of the members by distance to default this month, " + (near ? "closest to default first" : "largest companies first") + "</td></tr>";
    rows.forEach(function (r, i) {
      h += "<tr data-sym='" + esc(r[0]) + "'><td>" + (i + 1) + "</td><td class='nm'><b>" + esc(r[0]) + "</b> <span class='pm-dim'>" + esc(r[1] || "") + "</span></td><td>" + esc(r[2] || "") +
        "</td><td class='num neg'>" + f2(r[3]) + "</td><td class='num'>" + pp(r[4]) + "</td><td class='num'>" + (num(r[5]) ? "$" + (r[5] / 1e9).toFixed(0) + "bn" : "\u2014") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function assetTable(rows, bench, cols, opt) {
    opt = opt || {};
    var h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>#</th><th>" + esc(opt.what || "Market") + "</th>" +
      cols.map(function (c) { return "<th class='num'>" + esc(c[1]) + "</th>"; }).join("") + "</tr></thead><tbody>";
    h += "<tr class='bench'><td>\u2014</td><td class='nm'>S&amp;P 500</td>" + cols.map(function (c) { var v = c[2] ? c[2](bench, true) : bench[c[0]]; return "<td class='num'>" + (v == null ? "\u2014" : v) + "</td>"; }).join("") + "</tr>";
    rows.forEach(function (r, i) {
      h += "<tr" + (opt.top && i < opt.top ? " class='pick'" : "") + "><td>" + (i + 1) + "</td><td class='nm'>" + esc(r.name) + (opt.sym ? " <span class='pm-dim'>" + esc(r.k) + "</span>" : "") + "</td>" +
        cols.map(function (c) { var v = c[2] ? c[2](r, false) : r[c[0]]; return "<td class='num'>" + (v == null ? "\u2014" : v) + "</td>"; }).join("") + "</tr>";
    });
    return h + "</tbody></table></div>";
  }
  function sig(k, f) { return function (r, isBench) { return isBench ? (k === "mom" ? pc(r.mom) : (k === "rev" ? pc(r.rev) : null)) : f((r.sig || {})[k]); }; }
  function tables(doc) {
    var b = doc.bench || {};
    var out = {};
    out.sector = assetTable(doc.sector || [], b, [["mom", "12-1 momentum", sig("mom", pc)], ["r12", "12 months", function (r) { return pc(r.r12); }], ["r1", "This month", function (r) { return pc(r.r1); }]], { what: "Sector fund", sym: true, top: 3 });
    out.country = assetTable(doc.country || [], b, [["score", "Score", function (r, bb) { return bb ? null : f1(r.score); }], ["mom", "12-1 momentum", sig("mom", pc)], ["rev", "Value (5-year fall)", sig("rev", pc)], ["r12", "12 months (dollars)", function (r) { return pc(r.r12); }]], { what: "Stock market", top: 6 });
    out.commodity = assetTable(doc.commodity || [], b, [["rev", "Value (5-year fall)", sig("rev", pc)], ["mom", "12-1 momentum", sig("mom", pc)], ["r12", "12 months", function (r) { return pc(r.r12); }]], { what: "Commodity", top: 6 });
    out.bond = assetTable(doc.bond || [], b, [["score", "Score", function (r, bb) { return bb ? null : f1(r.score); }], ["carry", "Carry (10y \u2212 3m)", function (r, bb) { return bb ? null : f2((r.sig || {}).carry); }],
      ["value", "Value (vs 5-year avg)", function (r, bb) { return bb ? null : f2((r.sig || {}).value); }], ["mom", "12 months over cash", function (r, bb) { return bb ? pc(r.r12) : pc((r.sig || {}).mom); }],
      ["y10", "10-year yield", function (r, bb) { return bb ? null : (num(r.y10) ? r.y10.toFixed(2) + "%" : null); }]], { what: "Government bond", top: 6 });
    return out;
  }
  function gemHtml(g) {
    if (!g) return "";
    var name = { us: "US stocks (S&P 500)", intl: "Non-US stocks (EAFE)", bonds: "US bonds" }[g.hold] || "\u2014";
    var hist = (g.history || []).slice(-12).map(function (x) { return "<span class='pm-chip'>" + esc(x[0].slice(0, 7)) + " " + esc(x[1]) + "</span>"; }).join(" ");
    return "<div class='pm-tiles'><div class='pm-tile'><div class='lbl'>Dual momentum holds</div><div class='big'>" + esc(name) + "</div><div class='say'>S&amp;P 500 12 months <b>" + pc(g.us_12m) +
      "</b>, non-US <b>" + pc(g.intl_12m) + "</b>, bills <b>" + pc(g.bills_12m) + "</b>, bonds <b>" + pc(g.bonds_12m) + "</b>.</div></div></div><div class='pm-chips'>" + hist + "</div>";
  }
  function find(doc, id) { return (doc.models || []).filter(function (m) { return m.id === id; })[0]; }
  function todayHtml(doc) {
    var b = doc.bench || {}, vmq = find(doc, "vmq") || {}, def = find(doc, "def") || {}, bond = find(doc, "bond") || {}, cv = find(doc, "com_val") || {};
    var st = (doc.stocks || []).slice(0, 5).map(function (r) { return "<b>" + esc(r.t) + "</b>"; }).join(", ");
    var ds = (doc.top_def || (doc.stocks || []).slice().sort(function (x, y) { return (y.def || 0) - (x.def || 0); })).slice(0, 5).map(function (r) { return "<b>" + esc(r.t) + "</b>"; }).join(", ");
    var bd = (doc.bond || []).slice(0, 3).map(function (r) { return "<b>" + esc(r.name) + "</b>"; }).join(", ");
    var cm = (doc.commodity || []).slice(0, 3).map(function (r) { return "<b>" + esc(r.name) + "</b>"; }).join(", ");
    var g = doc.gem || {};
    var tile = function (lbl, big, say, v) { return "<div class='pm-tile'><div class='lbl'>" + lbl + " " + (v ? verdictTag(v) : "") + "</div><div class='big'>" + big + "</div><div class='say'>" + say + "</div></div>"; };
    return "<div class='pm-tiles'>" +
      tile("S&amp;P 500", pc(b.r12), "Last 12 months, dividends in. 12-1 momentum " + pc(b.mom) + ".") +
      tile("Stocks: value + momentum + quality", st || "\u2014", "Top of the blend among S&amp;P 500 members today. 2011-2026: " + pp((vmq.record && vmq.record.late || {}).cagr) + " a year vs " + pp((vmq.record && vmq.record.late || {}).cagr_all) + " for all.", graded(vmq)) +
      tile("Stocks: defensive blend", ds || "\u2014", "Value, momentum, quality and low beta. Worst fall since 2011 " + pp((def.record && def.record.late || {}).mdd) + " vs " + pp((def.record && def.record.late || {}).mdd_all) + ".", graded(def)) +
      tile("Government bonds", bd || "\u2014", "Best carry, value and momentum among 18 countries, currency hedged.", graded(bond)) +
      tile("Commodities: value", cm || "\u2014", "Furthest below where they were 5 years earlier.", graded(cv)) +
      tile("Dual momentum", esc({ us: "US stocks", intl: "Non-US stocks", bonds: "Bonds" }[g.hold] || "\u2014"), "US " + pc(g.us_12m) + " vs non-US " + pc(g.intl_12m) + " vs bills " + pc(g.bills_12m) + " over 12 months.", (find(doc, "gem") || {}).verdict) +
      "</div>";
  }
  function statusHtml(doc) {
    var c = doc.counts || {};
    return "<b>" + (doc.models || []).length + " picking models</b> tested since 1996: <b class='pos'>" + (c.edge || 0) + " with a tested edge</b>, <b class='warn'>" + (c.risk || 0) +
      " that only cut risk</b>, " + (c.none || 0) + " with no edge. Prices to " + esc(doc.as_of) + ", tests to the month end of " + esc(doc.month_end) + ". Engine justhodl-pick-models " + esc(doc.version || "") + ".";
  }
  function blendsHtml(doc) {
    var names = { vmq: "Value + momentum + quality", def: "Defensive", vm: "Value + momentum", early3: "Earnings yield + book to price + accruals", all8: "All eight new stock models" };
    var t = doc.blends_tried || {};
    var h = "<table class='pm-tbl'><thead><tr><th>Blend tried</th><th>Inputs</th><th>Verdict</th><th class='num'>2011-2026</th><th class='num'>vs all</th><th class='num'>Sharpe</th></tr></thead><tbody>";
    Object.keys(t).forEach(function (k) { var x = t[k]; h += "<tr><td class='nm'>" + esc(names[k] || k) + "</td><td>" + esc((x.inputs || []).join(", ")) + "</td><td>" + verdictTag(x.verdict) + "</td><td class='num'>" + pp(x.late_cagr) + "</td><td class='num'>" + pp(x.late_cagr_all) + "</td><td class='num'>" + f2(x.sharpe) + "</td></tr>"; });
    return h + "</tbody></table>";
  }
  function coverageHtml(doc) {
    var src = doc.test_source && doc.test_source.text ? "<p class='pm-note' data-pm-src='" + esc(doc.test_source.source || "") + "'>" + esc(doc.test_source.text) + "</p>" : "";
    return src + "<div class='pm-chips'>" + (doc.coverage || []).filter(function (c) { return +c[0] % 2 === 0 || +c[0] >= 2024; }).map(function (c) {
      return "<span class='pm-chip'>" + esc(c[0]) + " " + c[1] + " of " + c[2] + "</span>"; }).join(" ") + "</div>";
  }
  /* rolling 12-month return of picks minus all, from a growth curve [[d, picks, all]] */
  function yoyGap(curve) {
    var out = [];
    for (var i = 12; i < (curve || []).length; i++) {
      var a = curve[i], b = curve[i - 12];
      out.push([a[0], (a[1] / b[1] - 1) - (a[2] / b[2] - 1)]);
    }
    return out;
  }
  function yearGaps(years) { return (years || []).map(function (y) { return [y[0], y[1] - y[2], y[1], y[2]]; }); }

  /* ---------------------------------------------------------------- canvas chart */
  function toTime(s) { return Date.parse(String(s).slice(0, 10) + "T00:00:00Z"); }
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
      if (opt.extra) lines.push(opt.extra);
      tip.innerHTML = lines.join("<br>"); tip.style.display = "block"; tip.style.left = Math.min(W - 230, Math.max(0, x + 12)) + "px"; tip.style.top = "8px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }
  function yearBars(rows) {
    var mx = 0; rows.forEach(function (r) { mx = Math.max(mx, Math.abs(r[1])); });
    return "<div class='pm-years'>" + rows.map(function (r) {
      var w = mx ? Math.round(Math.abs(r[1]) / mx * 100) : 0;
      return "<div class='pm-yr' title='" + esc(r[0] + ": picks " + pc(r[2]) + ", all " + pc(r[3])) + "'><span class='y'>" + r[0] + "</span><span class='bar'><i style='width:" + w + "%;background:" + (r[1] >= 0 ? COL.up : COL.dn) + "'></i></span><span class='v " + (r[1] >= 0 ? "pos" : "neg") + "'>" + pc(r[1]) + "</span></div>";
    }).join("") + "</div>";
  }

  /* ---------------------------------------------------------------- mount */
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var st = { doc: null, rec: null, model: "vmq", view: "lvl", sort: null, dir: -1, rows: null, all: false };
    function drawModel() {
      var m = find(st.doc, st.model), c = st.rec && st.rec.curves && st.rec.curves[st.model];
      if (!m || !c) return;
      var vs = m.vs || (m.universe.indexOf("S&P 500") === 0 ? "all S&P 500 members" : "all " + m.universe);
      $("pm-chart-title").innerHTML = esc(m.name) + " " + verdictTag(graded(m)) + " <span class='pm-dim'>" + esc(m.how) + "</span>";
      if (st.view === "yoy") {
        lineChart($("pm-chart"), { series: [{ name: "picks minus " + vs + ", last 12 months", color: COL.acc, pts: yoyGap(c.curve).map(function (p) { return [toTime(p[0]), p[1]]; }) }], fmt: function (v) { return pc(v); }, zero: true, split: "2011-01-01" });
      } else {
        lineChart($("pm-chart"), { log: true, split: "2011-01-01", fmt: function (v) { return "$" + v.toFixed(2); },
          series: [{ name: "picks", color: COL.up, w: 2, pts: c.curve.map(function (p) { return [toTime(p[0]), p[1]]; }) }, { name: vs, color: COL.grey, pts: c.curve.map(function (p) { return [toTime(p[0]), p[2]]; }) }],
          extra: "<span class='pm-dim'>" + esc(m.note) + "</span>" });
      }
      $("pm-years").innerHTML = yearBars(yearGaps(c.years));
      $("pm-chart-note").textContent = recordTip(m);
    }
    function drawStocks() {
      var rows = st.rows || st.doc.stocks || [];
      $("pm-stocks").innerHTML = stocksHtml(rows, st.doc.bench || {}, st.sort, st.dir);
    }
    function render() {
      var doc = st.doc;
      $("pm-status").innerHTML = statusHtml(doc);
      $("pm-today").innerHTML = todayHtml(doc);
      $("pm-score").innerHTML = scorecard(doc);
      drawStocks();
      var t = tables(doc);
      $("pm-sector").innerHTML = t.sector;
      $("pm-gem").innerHTML = gemHtml(doc.gem);
      $("pm-country").innerHTML = t.country;
      $("pm-commodity").innerHTML = t.commodity;
      $("pm-bond").innerHTML = t.bond;
      $("pm-blends").innerHTML = blendsHtml(doc);
      $("pm-coverage").innerHTML = coverageHtml(doc);
      $("pm-notbuilt").innerHTML = (doc.not_built || []).map(function (x) { return "<li><b>" + esc(x[0]) + ":</b> " + esc(x[1]) + "</li>"; }).join("");
      if ($("pm-risk")) $("pm-risk").innerHTML = riskHtml(doc);
      if ($("pm-leftout")) $("pm-leftout").innerHTML = (doc.tested_left_out || []).map(function (x) { return "<li><b>" + esc(x[0]) + ":</b> " + esc(x[1]) + "</li>"; }).join("");
      $("pm-method").innerHTML = (doc.method || []).map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("");
      if (st.rec) drawModel();
      d.body.setAttribute("data-pm-ready", "1");
    }
    d.addEventListener("click", function (e) {
      var tr = e.target.closest && e.target.closest("tr[data-id]");
      if (tr && tr.closest(".pm-score")) { st.model = tr.getAttribute("data-id"); drawModel(); var s = $("s-chart"); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: "smooth", block: "start" }); return; }
      var rs = e.target.closest && e.target.closest("[data-risk-sort]");
      if (rs) { st.riskSort = rs.getAttribute("data-risk-sort"); if (st.doc && $("pm-risk")) $("pm-risk").innerHTML = riskHtml(st.doc, st.riskSort); return; }
      var th = e.target.closest && e.target.closest("th[data-sort]");
      if (th) { var k = th.getAttribute("data-sort"); st.dir = st.sort === k ? -st.dir : -1; st.sort = k; drawStocks(); return; }
      var sr = e.target.closest && e.target.closest("tr[data-sym]");
      if (sr) { win.location.href = "/chart.html?symbol=" + encodeURIComponent(sr.getAttribute("data-sym")); return; }
      var vb = e.target.closest && e.target.closest("button[data-pm-view]");
      if (vb) { st.view = vb.getAttribute("data-pm-view"); Array.prototype.forEach.call(d.querySelectorAll("button[data-pm-view]"), function (b) { b.classList.toggle("on", b === vb); }); drawModel(); return; }
      if (e.target.id === "pm-all" && !st.all) {
        st.all = true; e.target.textContent = "Loading all members\u2026";
        win.fetch("/data/pick-models/stocks.json", { cache: "no-cache" }).then(function (r) { return r.json(); }).then(function (j) { st.rows = j.rows || []; e.target.textContent = "Showing all " + st.rows.length + " members"; drawStocks(); })
          .catch(function () { e.target.textContent = "Could not load the full list"; st.all = false; });
      }
    });
    win.fetch("/data/pick-models.json", { cache: "no-cache" }).then(function (r) { return r.json(); }).then(function (doc) {
      st.doc = doc; render();
      return win.fetch("/data/pick-models/record.json", { cache: "no-cache" }).then(function (r) { return r.json(); }).then(function (rec) { st.rec = rec; drawModel(); });
    }).catch(function (e) { $("pm-status").innerHTML = "Could not load the picking models (" + esc(e && e.message) + ")."; });
  }

  var API = { VERSION: VERSION, mount: mount, scorecard: scorecard, strictCell: strictCell, stocksHtml: stocksHtml, sortWithBench: sortWithBench, modelOrder: modelOrder, tables: tables,
    todayHtml: todayHtml, statusHtml: statusHtml, riskHtml: riskHtml, gemHtml: gemHtml, blendsHtml: blendsHtml, yoyGap: yoyGap, yearGaps: yearGaps, recordTip: recordTip };
  if (typeof module !== "undefined" && module.exports) module.exports = API;
  if (typeof window !== "undefined") window.JHPickModels = API;
})();
