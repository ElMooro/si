/* jh-manufacturing.js - the manufacturing, capacity use and industrial output page (manufacturing.html).
 *
 * Reads data/manufacturing.json and data/manufacturing/history.json (justhodl-manufacturing) and draws: the S&P 500
 * and the industrials fund on top, the factory cycle-ahead score and strength now with their parts, output and
 * capacity use by group (totals first, then strongest first), orders, the regional Fed surveys, jobs, freight, metals
 * and weekly steel, other countries' factory output (United States first), month-by-month charts (jh-month-charts.js),
 * the test of the score, the metals finding and whose figures these are. It sends nothing anywhere.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory(require("./jh-month-charts.js"));
  else root.JHManufacturing = factory(root.JHMonthCharts);
})(typeof self !== "undefined" ? self : this, function (MC) {
  "use strict";
  var KEY = "data/manufacturing.json", HIST = "data/manufacturing/history.json";
  var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fix(v, n) { return isNum(v) ? Math.abs(v).toFixed(n == null ? 1 : n) : "–"; }
  function pct(v, n) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + fix(v, n) + "%" : "–"; }
  function pts(v, n) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + fix(v, n) + " pts" : "–"; }
  function num(v, n) { return isNum(v) ? (v < 0 ? "−" : "") + fix(v, n) : "–"; }
  function big(v) { return !isNum(v) ? "–" : Math.abs(v) >= 1e6 ? "$" + num(v / 1e6, 2) + "tn" : Math.abs(v) >= 1e3 ? "$" + num(v / 1e3, 1) + "bn" : "$" + num(v, 0) + "m"; }
  function monthName(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1] + " " + x[1] : "–"; }
  function monthShort(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1].slice(0, 3) + " " + x[1] : "–"; }
  function tone(score) { return !isNum(score) ? "" : score >= 65 ? "ic-up" : score <= 35 ? "ic-down" : score >= 55 ? "ic-lean-up" : score <= 45 ? "ic-lean-down" : ""; }
  function signTone(v) { return !isNum(v) ? "" : v > 0 ? "ic-up" : v < 0 ? "ic-down" : ""; }
  function stageTone(s) { s = String(s || ""); return /Booming|About to boom/.test(s) ? "ic-up" : /Busting|About to bust/.test(s) ? "ic-down" : /up/.test(s) ? "ic-lean-up" : /down/.test(s) ? "ic-lean-down" : ""; }
  function arrow(now, before) {
    if (!isNum(now) || !isNum(before)) return "";
    var d = now - before;
    return '<span class="ic-chg ' + (d >= 0 ? "ic-up" : "ic-down") + '" title="3 months ago: ' + num(before, 1) + '">' + (d >= 0 ? "▲" : "▼") + fix(d, 0) + "</span>";
  }
  function mkt(D, key) { return (D.market || []).filter(function (m) { return m.key === key; })[0] || {}; }
  function row(rows, key) { return (rows || []).filter(function (r) { return r.key === key; })[0] || {}; }

  function statusHtml(D) {
    if (!D || !D.headline) return "<b>The reading could not be read.</b> The engine writes it once a day.";
    var h = D.headline, built = String(D.generated_at || "").slice(0, 16).replace("T", " ");
    return "<b>" + esc(h.sentence || "") + "</b> Output, capacity use and orders are for " + esc(monthName(D.data_month)) +
      ", the newest month the Federal Reserve and Census have published; the regional surveys and payrolls run a month later. Built " + esc(built) + " UTC.";
  }

  function tile(label, value, sub, cls) {
    return '<div class="ws-tile"><div class="ws-tl">' + esc(label) + '</div><div class="ws-tv ' + (cls || "") + '">' + value + '</div><div class="ws-ts">' + sub + "</div></div>";
  }
  function fundTile(label, m) {
    if (!m || !isNum(m.close)) return tile(label, "–", "Not in the price bank on this run.");
    return tile(label, "$" + num(m.close, 2), "1 month " + pct(m.r1m) + " · 3 months " + pct(m.r3m) + " · 12 months " + pct(m.r12m) +
      (isNum(m.r12m_vs_spy) ? " · " + pts(m.r12m_vs_spy) + " vs SPY over 12 months" : "") + " · close of " + esc(m.date), signTone(m.r3m));
  }
  function tilesHtml(D) {
    var h = D.headline || {}, out = [];
    out.push(fundTile("S&P 500 (SPY)", mkt(D, "sp500")));
    out.push(fundTile("Industrials fund (XLI)", mkt(D, "industrials")));
    out.push(tile("Factory cycle ahead", num(h.forward_score, 1) + ' <span class="ic-of">/ 100</span>', "Next 12 months · " + arrow(h.forward_score, h.forward_score_3m_ago) +
      " · <b class=\"" + stageTone(h.stage) + "\">" + esc(h.stage || "–") + "</b> · 65 or more reads growth ahead, 35 or less contraction", tone(h.forward_score)));
    out.push(tile("Strength now", num(h.strength_score, 1) + ' <span class="ic-of">/ 100</span>', "Output, capacity use, payrolls and the surveys against their own past · " + esc(monthName(h.strength_month)), tone(h.strength_score)));
    var ip = row(D.output, "manufacturing"), cu = row(D.capacity, "manufacturing"), tcu = row(D.capacity, "total");
    out.push(tile("Factory output", pct(ip.yoy_pct), "On the year · 3 months annualised " + pct(ip.ann_3m_pct) + " · " + esc(monthName(ip.month)), signTone(ip.yoy_pct)));
    out.push(tile("Capacity use, manufacturing", num(cu.value, 1) + "%", "Long-run average " + num(cu.long_run_avg, 1) + "% (" + pts(cu.vs_long_run) + ") · total industry " + num(tcu.value, 1) + "%", signTone(cu.vs_long_run)));
    var rg = D.regional_now || {};
    out.push(tile("Regional Fed surveys", num(rg.value, 1), "Average of New York, Philadelphia and Dallas activity, 3-month average · " + esc(monthName(rg.month)) + " · above zero: more factories say business is better", signTone(rg.value)));
    var core = row(D.orders, "core_capital_goods");
    out.push(tile("Core capital goods orders", pct(core.yoy_pct), "On the year · 3 months annualised " + pct(core.ann_3m_pct) + " · business spending on equipment", signTone(core.yoy_pct)));
    var s = D.steel_week;
    if (s) out.push(tile("Raw steel, week to " + esc(s.week), num(s.utilization, 1) + "% used", num(s.tons / 1e6, 2) + " million tons · " + pct(s.yoy_pct) + " on the year · American Iron and Steel Institute", signTone(s.yoy_pct)));
    return out.join("");
  }

  function partsHtml(parts) {
    return '<table class="ws-table"><thead><tr><th class="l">Part</th><th>Reading</th><th>Against its own past</th><th>Score</th></tr></thead><tbody>' +
      (parts || []).map(function (p) {
        return '<tr><td class="l">' + esc(p.label) + "</td><td>" + num(p.raw, 2) + '</td><td class="' + signTone(p.sign * (p.z || 0)) + '">' + (isNum(p.z) ? num(p.z, 2) + " sd" : "–") +
          '</td><td class="' + tone(p.score) + '">' + num(p.score, 0) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function idxCells(r) {
    return "<td>" + num(r.value, 1) + '</td><td class="' + signTone(r.chg_1m_pct) + '">' + pct(r.chg_1m_pct, 2) + '</td><td class="' + signTone(r.ann_3m_pct) + '">' + pct(r.ann_3m_pct) +
      '</td><td class="' + signTone(r.yoy_pct) + '"><b>' + pct(r.yoy_pct) + "</b></td><td>" + pct(r.vs_10y_high_pct) + "</td>";
  }
  function spyRow(D, cols) {
    var m = mkt(D, "sp500");
    return '<tr class="ic-pin"><td class="l"><b>S&amp;P 500 (SPY)</b></td><td colspan="' + (cols - 1) + '" class="l">' + (isNum(m.close) ? "Close $" + num(m.close, 2) + " · 3 months " + pct(m.r3m) +
      " · 12 months " + pct(m.r12m) + " · industrials fund (XLI) " + pct(mkt(D, "industrials").r12m) + " over 12 months · " + esc(m.date) : "Not in the price bank on this run.") + "</td></tr>";
  }
  function outputHtml(D) {
    var head = ["Group", "Index (2017 = 100)", "1 month", "3 months annualised", "On the year", "Vs 10-year high", "Month"];
    return '<table class="ws-table"><thead><tr>' + head.map(function (h, i) { return '<th class="' + (i === 0 ? "l" : "") + '">' + esc(h) + "</th>"; }).join("") + "</tr></thead><tbody>" + spyRow(D, head.length) +
      (D.output || []).map(function (r, i) {
        return '<tr class="' + (i < 2 ? "ic-pin" : "") + '"><td class="l">' + (i < 2 ? "<b>" + esc(r.name) + "</b>" : esc(r.name)) + "</td>" + idxCells(r) + "<td>" + esc(monthShort(r.month)) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function capacityHtml(D) {
    var head = ["Group", "Capacity use", "1 month", "On the year", "Long-run average", "Vs average", "Percentile", "Since"];
    var rows = (D.capacity || []).map(function (r, i) {
      return '<tr class="' + (i < 2 ? "ic-pin" : "") + '"><td class="l">' + (i < 2 ? "<b>" + esc(r.name) + "</b>" : esc(r.name)) + "</td><td><b>" + num(r.value, 1) + "%</b></td><td>" + pts(r.chg_1m, 2) +
        '</td><td class="' + signTone(r.chg_12m) + '">' + pts(r.chg_12m, 1) + "</td><td>" + num(r.long_run_avg, 1) + '%</td><td class="' + signTone(r.vs_long_run) + '">' + pts(r.vs_long_run, 1) +
        "</td><td>" + num(r.percentile, 0) + "</td><td>" + esc(r.since || "") + "</td></tr>";
    }).join("");
    var g = (D.capacity_growth || []).map(function (r) { return esc(r.name) + " " + pct(r.yoy_pct) + " on the year"; }).join(" · ");
    return '<table class="ws-table"><thead><tr>' + head.map(function (h, i) { return '<th class="' + (i === 0 ? "l" : "") + '">' + esc(h) + "</th>"; }).join("") + "</tr></thead><tbody>" + rows + "</tbody></table>" +
      (g ? '<p class="ws-fine">Capacity itself: ' + g + ". Use above about 80% has tended to push prices and investment up; well below it means room to grow without strain.</p>" : "");
  }
  function ordersHtml(D) {
    return '<table class="ws-table"><thead><tr><th class="l">Series</th><th>Latest</th><th>1 month</th><th>3 months annualised</th><th>On the year</th><th>Month</th></tr></thead><tbody>' +
      (D.orders || []).map(function (r) {
        if (r.kind === "ratio") return '<tr><td class="l">' + esc(r.name) + "</td><td>" + num(r.value, 2) + "</td><td>" + num(r.chg_1m, 2) + "</td><td>–</td><td class=\"" + signTone(-(r.chg_12m || 0)) + "\">" +
          num(r.chg_12m, 2) + "</td><td>" + esc(monthShort(r.month)) + "</td></tr>";
        return '<tr><td class="l">' + esc(r.name) + "</td><td>" + big(r.value) + '</td><td class="' + signTone(r.chg_1m_pct) + '">' + pct(r.chg_1m_pct, 1) + '</td><td class="' + signTone(r.ann_3m_pct) + '">' +
          pct(r.ann_3m_pct) + '</td><td class="' + signTone(r.yoy_pct) + '"><b>' + pct(r.yoy_pct) + "</b></td><td>" + esc(monthShort(r.month)) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  var SURVEY_FIELDS = [["activity", "Activity"], ["new_orders", "New orders"], ["shipments", "Shipments"], ["employment", "Employment"], ["prices_paid", "Prices paid"], ["future", "Six months ahead"]];
  function surveysHtml(D) {
    function cell(x) { return x ? '<td class="' + signTone(x.avg_3m) + '">' + num(x.value, 1) + ' <span class="ic-dim">(' + num(x.avg_3m, 1) + ")</span></td>" : '<td class="ic-dim">–</td>'; }
    return '<table class="ws-table"><thead><tr><th class="l">Survey</th>' + SURVEY_FIELDS.map(function (f) { return "<th>" + esc(f[1]) + "</th>"; }).join("") + "<th>Month</th></tr></thead><tbody>" +
      (D.surveys || []).map(function (s) {
        var m = ((s.activity || {}).month) || "";
        return '<tr><td class="l">' + esc(s.name) + "</td>" + SURVEY_FIELDS.map(function (f) { return cell(s[f[0]]); }).join("") + "<td>" + esc(monthShort(m)) + "</td></tr>";
      }).join("") + "</tbody></table><p class=\"ws-fine\">Each cell: the latest reading and, in brackets, the 3-month average. Above zero means more firms reported a rise than a fall. Strongest survey first.</p>";
  }
  function simpleHtml(rows) {
    return '<table class="ws-table"><thead><tr><th class="l">Series</th><th>Latest</th><th>Change</th><th>On the year</th><th>Month</th></tr></thead><tbody>' +
      (rows || []).map(function (r) {
        var lvl = r.kind === "pct";
        return '<tr><td class="l">' + esc(r.name) + "</td><td>" + num(r.value, lvl ? 1 : r.value > 1000 ? 0 : 2) + "</td><td>" + (lvl ? pts(r.chg_1m, 1) : pct(r.chg_1m_pct, 1)) +
          '</td><td class="' + signTone(lvl ? r.chg_12m : r.yoy_pct) + '"><b>' + (lvl ? pts(r.chg_12m, 1) : pct(r.yoy_pct)) + "</b></td><td>" + esc(monthShort(r.month)) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function metalsHtml(D) {
    var out = [];
    var s = D.steel_week;
    if (s) {
      out.push('<h3 class="ws-h4 ic-gap">Weekly raw steel output (American Iron and Steel Institute)</h3><p class="ws-note">Week to ' + esc(s.week) + ": " + num(s.tons / 1e6, 3) + " million net tons, " +
        num(s.utilization, 1) + "% of capability used" + (isNum(s.yoy_pct) ? "; a year earlier " + num(s.year_ago_tons / 1e6, 3) + " million tons at " + num(s.year_ago_utilization, 1) + "% (" + pct(s.yoy_pct) + ")" : "") +
        ". The institute posts only the latest week, so this page keeps each week as it comes (" + esc(s.weeks_banked) + " kept so far).</p>");
    }
    var t = D.metals_test || {};
    out.push('<div class="ws-verdict ic-gap"><div class="ws-tl">Does metals demand predict which industries boom or bust?</div><div class="ws-vv">Not well enough to add</div><div class="ws-ts">' + esc(t.verdict || "") + "</div></div>");
    var b = t.baseline || {};
    out.push('<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Industry ranking</th><th>1996-2009 (fitted)</th><th>2010 onward (checked)</th><th>2010-2017</th><th>2018 onward</th></tr></thead><tbody>' +
      '<tr class="ic-pin"><td class="l"><b>Existing ranking, no metals</b></td><td>' + num(b.in_sample_ic, 3) + "</td><td>" + num(b.out_of_sample_ic, 3) + "</td><td>" + num(b.out_2010_2017, 3) + "</td><td>" + num(b.out_2018_on, 3) + "</td></tr>" +
      (t.rows || []).map(function (r) {
        return '<tr><td class="l ic-why">' + esc(r.variant) + "</td><td>" + num(r.in_sample_ic, 3) + '</td><td class="' + signTone((r.out_of_sample_ic || 0) - (b.out_of_sample_ic || 0)) + '">' + num(r.out_of_sample_ic, 3) +
          "</td><td>" + num(r.out_2010_2017, 3) + "</td><td>" + num(r.out_2018_on, 3) + "</td></tr>";
      }).join("") + "</tbody></table></div><p class=\"ws-fine\">Rank correlation between each month's industry ranking and each industry's output over the following year against all manufacturing (24 industries). " + esc(t.method || "") + " Run " + esc(t.run || "") + ".</p>");
    var lc = D.metals_live_check || [];
    if (lc.length) out.push('<h3 class="ws-h4 ic-gap">Rerun on every build: metals against next-year factory output</h3><div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">6-month change in</th><th>1996-2009</th><th>2010 onward</th></tr></thead><tbody>' +
      lc.map(function (r) { return '<tr><td class="l">' + esc(r.name) + '</td><td class="' + signTone(r.in_sample_correlation) + '">' + num(r.in_sample_correlation, 3) + '</td><td class="' + signTone(r.out_of_sample_correlation) + '">' + num(r.out_of_sample_correlation, 3) + "</td></tr>"; }).join("") +
      "</tbody></table></div><p class=\"ws-fine\">Correlation with manufacturing output growth over the 12 months after the next. For comparison, the cycle-ahead score: " + num(((D.test || {}).out_of_sample || {}).correlation, 3) + " on 2010 onward.</p>");
    return out.join("");
  }
  function worldHtml(D) {
    return '<table class="ws-table"><thead><tr><th class="l">Country</th><th>On the year</th><th>Six months earlier</th><th>3 months annualised</th><th>Month</th></tr></thead><tbody>' +
      (D.world || []).map(function (r, i) {
        return '<tr class="' + (i === 0 ? "ic-pin" : r.stale ? "ue-stale" : "") + '"><td class="l">' + (i === 0 ? "<b>" + esc(r.name) + "</b>" : esc(r.name)) + '</td><td class="' + signTone(r.yoy_pct) + '"><b>' + pct(r.yoy_pct) +
          "</b></td><td>" + pct(r.yoy_6m_ago) + '</td><td class="' + signTone(r.ann_3m_pct) + '">' + pct(r.ann_3m_pct) + "</td><td>" + esc(monthShort(r.month)) + "</td></tr>";
      }).join("") + "</tbody></table><p class=\"ws-fine\">OECD Key Economic Indicators, manufacturing production. United States first, then fastest growth first; dimmed rows are more than six months old.</p>";
  }
  function testHtml(D) {
    var t = D.test || {}, out = [];
    out.push('<p class="ws-note">' + esc(t.rule || "") + " Target: " + esc(t.target || "") + ". " + esc(t.in_sample_years || "") + " and " + esc(t.out_of_sample_years || "") + " are shown separately.</p>");
    function line(label, x) {
      x = x || {};
      var bo = x.after_boom_readings || {}, bu = x.after_bust_readings || {};
      return '<tr><td class="l">' + esc(label) + "</td><td>" + num(x.correlation, 3) + "</td><td>" + esc(x.months) + "</td><td>" + pct(x.avg_next_year_output_pct, 1) + "</td><td>" + esc(bo.n) + " · " +
        pct(bo.avg_next_year_output_pct, 1) + (isNum(bo.output_grew_share) ? " · grew " + fix(bo.output_grew_share * 100, 0) + "%" : "") + "</td><td>" + esc(bu.n) + " · " + pct(bu.avg_next_year_output_pct, 1) +
        (isNum(bu.output_fell_share) ? " · fell " + fix(bu.output_fell_share * 100, 0) + "%" : "") + "</td></tr>";
    }
    out.push('<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Years</th><th>Correlation</th><th>Months</th><th>Average next-year output</th><th>After 65 or more: readings · output · share that grew</th><th>After 35 or less: readings · output · share that fell</th></tr></thead><tbody>' +
      line(t.in_sample_years, t.in_sample) + line(t.out_of_sample_years, t.out_of_sample) + "</tbody></table></div>");
    var a = t.parts_in_sample || {}, b = t.parts_out_of_sample || {};
    out.push('<h3 class="ws-h4 ic-gap">Each part on its own</h3><div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Part</th><th>' + esc(t.in_sample_years || "") + "</th><th>" + esc(t.out_of_sample_years || "") + "</th></tr></thead><tbody>" +
      Object.keys(a).map(function (k) { return '<tr><td class="l">' + esc(a[k].label) + '</td><td class="' + signTone(a[k].correlation) + '">' + num(a[k].correlation, 3) + '</td><td class="' + signTone((b[k] || {}).correlation) + '">' + num((b[k] || {}).correlation, 3) + "</td></tr>"; }).join("") +
      "</tbody></table></div>");
    if ((t.caveats || []).length) out.push('<ul class="ws-rules ic-gap">' + t.caveats.map(function (c) { return "<li>" + esc(c) + "</li>"; }).join("") + "</ul>");
    return out.join("");
  }
  function sourcesHtml(D) {
    return '<ul class="ws-rules">' + (D.sources || []).map(function (s) { return '<li><a href="' + esc(s.link) + '" rel="noopener" target="_blank">' + esc(s.name) + "</a></li>"; }).join("") + "</ul>" +
      '<p class="ws-fine">Which industries are strong or weak, one by one (24 factory industries and 14 others, with orders, backlog, capacity, payrolls, layoffs and trade): <a href="/industry-cycle.html">strong vs weak industries</a>.</p>' +
      ((D.missing || []).length ? '<p class="ws-fine">Missing on this run: ' + esc(D.missing.join("; ")) + "</p>" : "");
  }

  function bandsOf(H) {
    var out = [], cur = null;
    ((H || {}).months || []).forEach(function (r) {
      if (r.rec) { if (!cur) cur = { start: r.m, end: r.m }; else cur.end = r.m; }
      else if (cur) { out.push(cur); cur = null; }
    });
    if (cur) out.push(cur);
    return out;
  }
  function worldRows(H, area) {
    return (((H || {}).world || {})[area] || []).map(function (p) { return { m: p[0], y: p[1] }; });
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, H = null, span = "10", area = null;
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function wide(el) { return Math.floor(el.clientWidth || 640); }
    var specs = {
      out: { title: "Factory output and total industry, on the year", series: [["ip_yoy", "Manufacturing output, on the year"]], unit: "%", zero: true, digits: 1 },
      cu: { title: "Capacity use", series: [["cu", "Manufacturing"], ["tcu", "Total industry"]], unit: "pc", digits: 1 },
      score: { title: "Cycle ahead and strength now", series: [["score", "Cycle ahead"], ["strength", "Strength now"]], ref: 50, digits: 1 },
      orders: { title: "Orders, on the year", series: [["orders_yoy", "All new orders"], ["capital_orders_yoy", "Capital goods orders"]], unit: "%", zero: true, digits: 1 },
      reg: { title: "Regional Fed surveys", series: [["regional", "New York, Philadelphia, Dallas average"]], zero: true, digits: 1 },
      metals: { title: "Metals and factory output, on the year", series: [["metals_yoy", "Metal prices (IMF)"], ["steel_price_yoy", "Steel mill prices"], ["ip_yoy", "Factory output"]], unit: "%", zero: true, digits: 1 },
      jobs: { title: "Factory payrolls (thousands)", series: [["payrolls", "Manufacturing payrolls"]], digits: 0 },
      hours: { title: "Factory weekly hours", series: [["hours", "Average weekly hours"]], digits: 1 },
      world: { title: "Factory output on the year", series: [["y", "On the year"]], unit: "%", zero: true, digits: 1 }
    };
    function rowsFor(id) { return id === "world" ? worldRows(H, area) : (H || {}).months || []; }
    function charts() {
      if (!MC || !D) return;
      var bands = bandsOf(H);
      Object.keys(specs).forEach(function (id) {
        var el = $("mf-chart-" + id);
        if (!el) return;
        if (id === "world") {
          var w = (D.world || []).filter(function (r) { return r.area === area; })[0] || {};
          specs.world.title = (w.name || area || "") + ": factory output on the year";
          var t = $("mf-chart-world-title"); if (t) t.textContent = specs.world.title;
        }
        el.innerHTML = (H ? MC.lineSvg(id, rowsFor(id), specs[id], span, wide(el), id === "world" ? null : bands) : "") || '<p class="ws-note">' + (H ? "Not in this reading." : "Reading the history…") + "</p>";
      });
    }
    function draw() {
      $("mf-status").innerHTML = statusHtml(D);
      if (!D || !D.headline) return;
      area = area || "USA";
      $("mf-tiles").innerHTML = tilesHtml(D);
      $("mf-forward").innerHTML = partsHtml(D.forward_parts);
      $("mf-strength").innerHTML = partsHtml(D.strength_parts);
      $("mf-output").innerHTML = outputHtml(D);
      $("mf-capacity").innerHTML = capacityHtml(D);
      $("mf-orders").innerHTML = ordersHtml(D);
      $("mf-surveys").innerHTML = surveysHtml(D);
      $("mf-jobs").innerHTML = simpleHtml(D.jobs);
      $("mf-freight").innerHTML = simpleHtml(D.freight);
      $("mf-metals-table").innerHTML = simpleHtml(D.metals);
      $("mf-metals").innerHTML = metalsHtml(D);
      $("mf-world").innerHTML = worldHtml(D);
      var sel = $("mf-pick-area");
      if (sel) sel.innerHTML = (D.world || []).map(function (r) { return '<option value="' + esc(r.area) + '"' + (r.area === area ? " selected" : "") + ">" + esc(r.name) + "</option>"; }).join("");
      $("mf-test").innerHTML = testHtml(D);
      $("mf-sources").innerHTML = sourcesHtml(D);
      charts();
    }
    if (MC) {
      MC.style(doc);
      MC.wire(win, function (id) { return D && H ? MC.chartData(rowsFor(id), specs[id], span) : null; }, function (s) { span = s; charts(); });
    }
    var again = null;
    win.addEventListener("resize", function () { if (!D) return; win.clearTimeout(again); again = win.setTimeout(charts, 150); });
    doc.addEventListener("change", function (ev) { if (ev.target && ev.target.id === "mf-pick-area") { area = ev.target.value; charts(); } });
    return get(KEY).then(function (d) {
      D = d; draw();
      return get(HIST).then(function (h) { H = h; charts(); }).catch(function () { charts(); }).then(function () { return d; });
    }).catch(function (e) {
      $("mf-status").innerHTML = "<b>The reading could not be read</b> (" + esc(e && e.message) + "). The engine writes it once a day.";
    });
  }

  return { KEY: KEY, HIST: HIST, statusHtml: statusHtml, tilesHtml: tilesHtml, partsHtml: partsHtml, outputHtml: outputHtml, capacityHtml: capacityHtml,
    ordersHtml: ordersHtml, surveysHtml: surveysHtml, simpleHtml: simpleHtml, metalsHtml: metalsHtml, worldHtml: worldHtml, testHtml: testHtml,
    sourcesHtml: sourcesHtml, bandsOf: bandsOf, worldRows: worldRows, mount: mount };
});
