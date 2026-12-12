/* jh-industry-cycle.js - the strong vs weak industries page (industry-cycle.html).
 *
 * Reads data/industry-cycle.json and data/industry-cycle/history.json (justhodl-industry-cycle) and draws:
 * the S&P 500 and all manufacturing on top, each US industry ordered by its boom or bust score (leaders first), the
 * strength-by-group grid, month-by-month charts (jh-month-charts.js), how the score did on past booms and busts, and
 * whose figures these are. It sends nothing anywhere.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory(require("./jh-month-charts.js"));
  else root.JHIndustryCycle = factory(root.JHMonthCharts);
})(typeof self !== "undefined" ? self : this, function (MC) {
  "use strict";
  var KEY = "data/industry-cycle.json", HIST = "data/industry-cycle/history.json";
  var GROUPS = ["orders", "inventories", "capacity", "output", "jobs", "prices", "trade"];
  var GROUP_SHORT = { orders: "Orders", inventories: "Stock", capacity: "Capacity", output: "Output", jobs: "Jobs", prices: "Prices", trade: "Trade" };
  var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fix(v, n) { return isNum(v) ? Math.abs(v).toFixed(n == null ? 1 : n) : "–"; }
  function pct(v, n) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + fix(v, n) + "%" : "–"; }
  function pts(v, n) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + fix(v, n) + " pts" : "–"; }
  function num(v, n) { return isNum(v) ? (v < 0 ? "−" : "") + fix(v, n) : "–"; }
  function monthName(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1] + " " + x[1] : "–"; }
  function monthShort(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1].slice(0, 3) + " " + x[1] : "–"; }

  function tone(score) { return !isNum(score) ? "" : score >= 65 ? "ic-up" : score <= 35 ? "ic-down" : score >= 55 ? "ic-lean-up" : score <= 45 ? "ic-lean-down" : ""; }
  function stageTone(stage) {
    var s = String(stage || "");
    return /^Booming|About to boom/.test(s) ? "ic-up" : /^Busting|About to bust/.test(s) ? "ic-down" : /up/.test(s) ? "ic-lean-up" : /down/.test(s) ? "ic-lean-down" : "";
  }
  function arrow(now, before) {
    if (!isNum(now) || !isNum(before)) return "";
    var d = now - before;
    return '<span class="ic-chg ' + (d >= 0 ? "ic-up" : "ic-down") + '" title="3 months ago: ' + num(before, 1) + '">' + (d >= 0 ? "▲" : "▼") + fix(d, 0) + "</span>";
  }

  // leaders first: the boom or bust score, highest at the top; rows with no score go last
  function ordered(rows) {
    return (rows || []).slice().sort(function (a, b) {
      var x = isNum(a.forward_score) ? a.forward_score : -1, y = isNum(b.forward_score) ? b.forward_score : -1;
      return y - x || String(a.name).localeCompare(String(b.name));
    });
  }
  function bench(D, key) { return (D.bench || []).filter(function (b) { return b.key === key; })[0] || null; }

  function statusHtml(D) {
    if (!D || !D.manufacturing) return "<b>The reading could not be read.</b> The engine writes it once a day.";
    var h = D.headline || {}, built = String(D.generated_at || "").slice(0, 16).replace("T", " ");
    var up = (h.about_to_boom_or_booming || []), down = (h.about_to_bust_or_busting || []);
    return "<b>" + esc(up.length ? up.join(", ") : "No industry") + "</b> " + (up.length === 1 ? "reads" : "read") + " as booming or about to boom; <b>" +
      esc(down.length ? down.join(", ") : "none") + "</b> as busting or about to bust. Orders and capacity are for " + esc(monthName(D.data_month)) +
      ", the newest month Census and the Federal Reserve have published; payrolls run a month later. Built " + esc(built) + " UTC.";
  }

  function tile(label, value, sub, cls) {
    return '<div class="ws-tile"><div class="ws-tl">' + esc(label) + '</div><div class="ws-tv ' + (cls || "") + '">' + value + '</div><div class="ws-ts">' + sub + "</div></div>";
  }
  function tilesHtml(D) {
    var out = [], spy = bench(D, "sp500") || {}, mk = spy.market || null, mfg = bench(D, "all_manufacturing") || {};
    out.push(tile("S&P 500 (SPY)", mk ? "$" + num(mk.close, 2) : "–", mk ? "1 month " + pct(mk.r1m) + " · 3 months " + pct(mk.r3m) + " · 12 months " + pct(mk.r12m) + " · close of " + esc(mk.date) :
      esc(spy.note || "Not in this reading."), mk ? tone(50 + (mk.r3m || 0) * 3) : ""));
    out.push(tile("All manufacturing", num(mfg.forward_score, 1) + ' <span class="ic-of">/ 100</span>', "Boom or bust score " + arrow(mfg.forward_score, mfg.forward_score_3m_ago) +
      " · strength now " + num(mfg.strength_score, 1) + " · <b>" + esc(mfg.stage || "–") + "</b>", tone(mfg.forward_score)));
    var m = ordered(D.manufacturing), first = m[0], last = m[m.length - 1];
    if (first) out.push(tile("Most likely to boom", esc(first.name), "Score " + num(first.forward_score, 1) + " · " + esc(first.stage) + (first.etf ? " · fund " + esc(first.etf) : ""), "ic-up"));
    if (last) out.push(tile("Most likely to bust", esc(last.name), "Score " + num(last.forward_score, 1) + " · " + esc(last.stage) + (last.etf ? " · fund " + esc(last.etf) : ""), "ic-down"));
    (D.tide || []).forEach(function (t) {
      out.push(tile(t.name, num(t.value, 1), "3-month average " + num(t.three_month_avg, 1) + " · " + esc(monthName(t.month)) + " · above zero means more factories saw orders rise than fall",
        isNum(t.three_month_avg) ? (t.three_month_avg > 0 ? "ic-up" : "ic-down") : ""));
    });
    return out.join("");
  }

  function why(row) {
    return (row.why || []).map(function (w) { return esc(w.label) + " (" + (w.push >= 0 ? "pushes up" : "pushes down") + ")"; }).join("; ");
  }
  function fund(row) {
    var mk = row.market;
    if (!row.etf) return "–";
    if (!mk) return esc(row.etf);
    return esc(row.etf) + " " + '<span class="' + (isNum(mk.r3m_vs_spy) ? (mk.r3m_vs_spy >= 0 ? "ic-up" : "ic-down") : "") + '">' + pts(mk.r3m_vs_spy) + "</span>";
  }
  function cap(n) {
    if (!isNum(n.capacity_use_pct)) return "–";
    var gap = isNum(n.capacity_use_10y_avg) ? n.capacity_use_pct - n.capacity_use_10y_avg : null;
    return num(n.capacity_use_pct, 1) + "%" + (isNum(gap) ? ' <span class="ic-dim">(' + pts(gap) + " vs 10y)</span>" : "");
  }
  function layoffs(n) {
    if (!isNum(n.layoff_rate_pct)) return "–";
    var d = isNum(n.layoff_rate_year_ago) ? n.layoff_rate_pct - n.layoff_rate_year_ago : null;
    return num(n.layoff_rate_pct, 1) + "%" + (isNum(d) ? ' <span class="' + (d > 0 ? "ic-down" : "ic-up") + '">(' + pts(d) + " y/y)</span>" : "");
  }
  function money(bn, yoy) { return isNum(bn) ? "$" + num(bn, 1) + "bn " + '<span class="ic-dim">' + pct(yoy) + "</span>" : "–"; }

  var MFG_HEAD = ["#", "Industry", "Boom or bust score", "Strength now", "Stage", "Capacity use", "New orders", "Backlog", "Payrolls", "Layoff rate", "Exports (3m)", "Imports (3m)", "Prices y/y", "Fund vs SPY (3m)", "Why"];
  var OTHER_HEAD = ["#", "Industry", "Boom or bust score", "Strength now", "Stage", "Payrolls", "6-month change", "Layoff rate", "Openings rate", "Output y/y", "Capacity use", "Fund vs SPY (3m)", "Why"];

  function benchRows(D, cols, kind) {
    var spy = bench(D, "sp500") || { name: "S&P 500 (SPY)" }, mk = spy.market, mfg = bench(D, "all_manufacturing");
    var out = ['<tr class="ic-pin" data-ic-key="sp500"><td></td><td class="l"><b>S&amp;P 500 (SPY)</b></td><td colspan="' + (cols - 2) + '" class="l">' +
      (mk ? "Close $" + num(mk.close, 2) + " · 1 month " + pct(mk.r1m) + " · 3 months " + pct(mk.r3m) + " · 12 months " + pct(mk.r12m) + " · " + esc(mk.date) : esc(spy.note || "Not in this reading.")) + "</td></tr>"];
    if (mfg && kind === "mfg") out.push(rowHtml(mfg, "mfg", true));
    return out.join("");
  }
  function rowHtml(r, kind, pin) {
    var n = r.now || {};
    var head = '<tr class="' + (pin ? "ic-pin" : "") + '" data-ic-key="' + esc(r.key) + '"><td>' + (pin ? "" : esc(r.rank)) + '</td><td class="l"><button type="button" class="ic-name" data-ic-pick="' + esc(r.key) + '">' +
      (pin ? "<b>" + esc(r.name) + "</b>" : esc(r.name)) + "</button>" + ((r.notes || []).length ? ' <span class="ic-note" title="' + esc(r.notes.join(" · ")) + '">i</span>' : "") + "</td>" +
      '<td class="' + tone(r.forward_score) + '"><b>' + num(r.forward_score, 1) + "</b> " + arrow(r.forward_score, r.forward_score_3m_ago) + "</td>" +
      '<td class="' + tone(r.strength_score) + '">' + num(r.strength_score, 1) + " " + arrow(r.strength_score, r.strength_score_3m_ago) + "</td>" +
      '<td class="l ' + stageTone(r.stage) + '">' + esc(r.stage || "–") + "</td>";
    if (kind === "mfg") {
      return head + "<td>" + cap(n) + "</td><td>" + money(n.orders_bn, n.orders_yoy_pct) + "</td><td>" + money(n.backlog_bn, n.backlog_yoy_pct) + "</td>" +
        "<td>" + (isNum(n.payrolls_thousands) ? num(n.payrolls_thousands, 0) + 'k <span class="ic-dim">' + pct(n.payrolls_yoy_pct) + "</span>" : "–") + "</td>" +
        "<td>" + layoffs(n) + "</td><td>" + money(n.exports_3m_bn, n.exports_yoy_pct) + "</td><td>" + money(n.imports_3m_bn, n.imports_yoy_pct) + "</td>" +
        "<td>" + pct(n.ppi_yoy_pct) + "</td><td>" + fund(r) + '</td><td class="l ic-why">' + why(r) + "</td></tr>";
    }
    return head + "<td>" + (isNum(n.payrolls_thousands) ? num(n.payrolls_thousands, 0) + 'k <span class="ic-dim">' + pct(n.payrolls_yoy_pct) + "</span>" : "–") + "</td>" +
      "<td>" + (isNum(n.payrolls_6m_change_thousands) ? (n.payrolls_6m_change_thousands >= 0 ? "+" : "−") + fix(n.payrolls_6m_change_thousands, 1) + "k" : "–") + "</td>" +
      "<td>" + layoffs(n) + "</td><td>" + (isNum(n.openings_rate_pct) ? num(n.openings_rate_pct, 1) + "%" : "–") + "</td>" +
      "<td>" + pct(isNum(n.output_yoy_pct) ? n.output_yoy_pct : n.activity_yoy_pct) + "</td><td>" + cap(n) + "</td><td>" + fund(r) + '</td><td class="l ic-why">' + why(r) + "</td></tr>";
  }
  function tableHtml(D, kind) {
    var rows = ordered(kind === "mfg" ? D.manufacturing : D.other), head = kind === "mfg" ? MFG_HEAD : OTHER_HEAD;
    return '<table class="ws-table ic-table"><thead><tr>' + head.map(function (h, i) { return '<th class="' + (i === 1 || i === 4 || i === head.length - 1 ? "l" : "") + '">' + esc(h) + "</th>"; }).join("") +
      "</tr></thead><tbody>" + benchRows(D, head.length, kind) + rows.map(function (r) { return rowHtml(r, kind, false); }).join("") + "</tbody></table>";
  }

  // strength by group: one cell per group, coloured by how far it sits from that industry's own history
  function heat(z) {
    if (!isNum(z)) return '<td class="ic-heat ic-dim">–</td>';
    var a = Math.min(1, Math.abs(z) / 2), c = z >= 0 ? "57,163,154" : "217,89,38";
    return '<td class="ic-heat" style="background:rgba(' + c + "," + (0.12 + a * 0.55).toFixed(2) + ')" title="' + num(z, 2) + ' standard deviations from its own history">' + num(z, 1) + "</td>";
  }
  function gridHtml(D) {
    var rows = [bench(D, "all_manufacturing")].filter(Boolean).concat(ordered(D.manufacturing), ordered(D.other));
    return '<table class="ws-table ic-grid"><thead><tr><th class="l">Industry</th>' + GROUPS.map(function (g) { return "<th>" + esc(GROUP_SHORT[g]) + "</th>"; }).join("") + "</tr></thead><tbody>" +
      rows.map(function (r) {
        var g = r.groups || {};
        return '<tr class="' + (r.kind === "bench" ? "ic-pin" : "") + '"><td class="l">' + (r.kind === "bench" ? "<b>" + esc(r.name) + "</b>" : esc(r.name)) + "</td>" +
          GROUPS.map(function (k) { return heat(g[k] ? g[k].z : null); }).join("") + "</tr>";
      }).join("") + "</tbody></table>";
  }

  function historyRows(H, key) {
    var s = H && H.series ? H.series[key] : null;
    return (s || []).map(function (p) { return { m: p[0], forward: p[1], strength: p[2] }; });
  }
  function tideRows(D) {
    var by = {};
    (D.tide || []).forEach(function (t, k) { (t.history || []).forEach(function (p) { (by[p[0]] = by[p[0]] || { m: p[0] })["t" + k] = p[1]; }); });
    return Object.keys(by).sort().map(function (m) { return by[m]; });
  }
  function pickOptions(D, on) {
    var all = [bench(D, "all_manufacturing")].filter(Boolean).concat(ordered(D.manufacturing), ordered(D.other));
    return all.map(function (r) { return '<option value="' + esc(r.key) + '"' + (r.key === on ? " selected" : "") + ">" + esc(r.name) + (isNum(r.forward_score) ? " · " + num(r.forward_score, 0) : "") + "</option>"; }).join("");
  }

  function pctRow(label, x) {
    if (!x) return "";
    return "<tr><td class=\"l\">" + esc(label) + "</td><td>" + num(x.mean_ic, 3) + "</td><td>" + (isNum(x.ic_positive_share) ? fix(x.ic_positive_share * 100, 0) + "%" : "–") +
      "</td><td>" + num(x.t_stat_overlap_adjusted, 2) + "</td><td>" + pts(x.top_minus_bottom_pts) + "</td><td>" + (isNum(x.top_beats_bottom_share) ? fix(x.top_beats_bottom_share * 100, 0) + "%" : "–") + "</td><td>" + esc(x.months) + "</td></tr>";
  }
  function testHtml(D) {
    var t = D.test || {}, out = [];
    out.push('<p class="ws-note">' + esc(t.target || "") + ". Years " + esc(t.in_sample_years || "") + " picked the rule; years " + esc(t.out_of_sample_years || "") +
      " checked it unchanged. " + esc(t.chosen_rule || "") + "</p>");
    var head = '<tr><th class="l">Rule</th><th>Rank correlation</th><th>Months right way</th><th>t (overlap-adjusted)</th><th>Top fifth minus bottom fifth</th><th>Top beat bottom</th><th>Months</th></tr>';
    out.push('<div class="ws-scroll"><table class="ws-table"><thead>' + head + "</thead><tbody>" + (t.variants || []).map(function (v) {
      return '<tr class="ic-sub"><td class="l" colspan="7">' + (v.chosen ? "<b>" + esc(v.variant) + " (chosen)</b>" : esc(v.variant)) + "</td></tr>" +
        pctRow("  " + (t.in_sample_years || "picking years"), v.in_sample) + pctRow("  " + (t.out_of_sample_years || "checking years"), v.out_of_sample);
    }).join("") + (t.outside_manufacturing ? '<tr class="ic-sub"><td class="l" colspan="7"><b>Outside manufacturing: payrolls and layoffs</b> (' + esc(t.outside_manufacturing.target || "") + ")</td></tr>" +
      pctRow("  " + (t.in_sample_years || ""), t.outside_manufacturing.in_sample) + pctRow("  " + (t.out_of_sample_years || ""), t.outside_manufacturing.out_of_sample) : "") + "</tbody></table></div>");
    var hr = t.hit_rates || {};
    function hit(label, x) {
      return x ? "<tr><td class=\"l\">" + esc(label) + "</td><td>" + esc(x.n) + "</td><td>" + (isNum(x.output_fell_share) ? fix(x.output_fell_share * 100, 0) + "%" : "–") + "</td><td>" +
        (isNum(x.lagged_mfg_share) ? fix(x.lagged_mfg_share * 100, 0) + "%" : "–") + "</td><td>" + pts(x.avg_vs_mfg_pts) + "</td></tr>" : "";
    }
    out.push('<h3 class="ws-h4 ic-gap">What happened in the next year after each reading</h3><div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Reading</th><th>Readings</th><th>Output fell</th><th>Lagged all manufacturing</th><th>Average vs all manufacturing</th></tr></thead><tbody>' +
      ["in_sample", "out_of_sample"].map(function (p) {
        var x = hr[p] || {}, y = p === "in_sample" ? t.in_sample_years : t.out_of_sample_years;
        return '<tr class="ic-sub"><td class="l" colspan="5"><b>' + esc(y || p) + "</b></td></tr>" + hit("Every reading", x.all) + hit("Boom reading (65 or more)", x.boom_reading) + hit("Bust reading (35 or less)", x.bust_reading);
      }).join("") + "</tbody></table></div>");
    var sm = t.single_measures || {}, names = (D.method || {}).measures || {};
    var keys = Object.keys(sm.in_sample || {});
    if (keys.length) {
      out.push('<h3 class="ws-h4 ic-gap">Each measure on its own</h3><div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Measure</th><th>Rank correlation, picking years</th><th>Rank correlation, checking years</th></tr></thead><tbody>' +
        keys.map(function (k) {
          var a = sm.in_sample[k] || {}, b = (sm.out_of_sample || {})[k] || {};
          return '<tr><td class="l">' + esc((names[k] || {}).label || k) + '</td><td class="' + (a.mean_ic > 0.05 ? "ic-up" : a.mean_ic < -0.05 ? "ic-down" : "") + '">' + num(a.mean_ic, 3) +
            '</td><td class="' + (b.mean_ic > 0.05 ? "ic-up" : b.mean_ic < -0.05 ? "ic-down" : "") + '">' + num(b.mean_ic, 3) + "</td></tr>";
        }).join("") + "</tbody></table></div>");
    }
    if ((t.episodes || []).length) {
      out.push('<h3 class="ws-h4 ic-gap">Past turning points: what the score said, and what came next</h3><div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Month</th><th class="l">Weakest three (score · next year vs all manufacturing)</th><th class="l">Strongest three</th></tr></thead><tbody>' +
        t.episodes.map(function (e) {
          function list(xs) { return (xs || []).map(function (x) { return esc(x.name) + " " + num(x.score, 0) + ' · <span class="' + (x.next_year_vs_mfg_pts >= 0 ? "ic-up" : "ic-down") + '">' + pts(x.next_year_vs_mfg_pts) + "</span>"; }).join("<br>"); }
          return '<tr><td class="l">' + esc(monthShort(e.month)) + '<br><span class="ic-dim">' + esc(e.label) + '</span></td><td class="l">' + list(e.weakest) + '</td><td class="l">' + list(e.strongest) + "</td></tr>";
        }).join("") + "</tbody></table></div>");
    }
    if ((t.caveats || []).length) out.push('<ul class="ws-rules ic-gap">' + t.caveats.map(function (c) { return "<li>" + esc(c) + "</li>"; }).join("") + "</ul>");
    return out.join("");
  }

  function methodHtml(D) {
    var m = D.method || {}, names = m.measures || {}, f = m.forward_manufacturing || {}, o = m.forward_other || {};
    function parts(spec) { return Object.keys(spec).map(function (k) { return (spec[k] < 0 ? "minus " : "") + esc(((names[k] || {}).label || k).toLowerCase()) + (Math.abs(spec[k]) !== 1 ? " (weight " + fix(Math.abs(spec[k]), 1) + ")" : ""); }).join(", "); }
    var thr = D.thresholds || {};
    return '<ul class="ws-rules"><li><b>Boom or bust score (manufacturing)</b>: ' + parts(f) + ". Each measure is compared only with that industry's own past, so a slow-moving industry is not punished for being slow.</li>" +
      "<li><b>Boom or bust score (other industries)</b>: " + parts(o) + ". Census publishes orders only for factories, so outside manufacturing payrolls and layoffs carry the score.</li>" +
      "<li><b>Strength now</b>: every group (orders, inventories, capacity use, output, jobs, prices, trade) weighted " + Object.keys(m.strength_group_weights || {}).map(function (k) { return esc(GROUP_SHORT[k] || k) + " " + fix(m.strength_group_weights[k] * 100, 0) + "%"; }).join(", ") + ".</li>" +
      "<li><b>Stages</b>: a score of " + esc(thr.boom) + " or more with strength at 50 or more is Booming; with weaker strength, About to boom. " + esc(thr.bust) + " or less with strength at 50 or more is About to bust; with weak strength, Busting. Between them: Leaning up (55+), Leaning down (45 or less), Neutral.</li>" +
      "<li>Scores run 0 to 100; 50 is that industry's normal.</li></ul>";
  }
  function sourcesHtml(D) {
    return '<ul class="ws-rules">' + (D.sources || []).map(function (s) { return '<li><a href="' + esc(s.link) + '" rel="noopener" target="_blank">' + esc(s.name) + "</a></li>"; }).join("") + "</ul>" +
      ((D.not_covered || []).length ? '<h3 class="ws-h4 ic-gap">What this does not cover</h3><ul class="ws-rules">' + D.not_covered.map(function (s) { return "<li>" + esc(s) + "</li>"; }).join("") + "</ul>" : "") +
      (D.missing && Object.keys(D.missing).length ? '<p class="ws-fine">Missing on this run: ' + esc(Object.keys(D.missing).join(", ")) + "</p>" : "");
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, H = null, span = "10", pick = null;
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function wide(el) { return Math.floor(el.clientWidth || 640); }
    var specs = {};
    function charts() {
      if (!MC || !D) return;
      var el = $("ic-chart-one"), row = (bench(D, pick) || (D.manufacturing || []).concat(D.other || []).filter(function (r) { return r.key === pick; })[0]) || {};
      specs.one = { title: row.name || "", series: [["forward", "Boom or bust score"], ["strength", "Strength now"]], ref: 50, digits: 1 };
      if (el) el.innerHTML = (H ? MC.lineSvg("one", historyRows(H, pick), specs.one, span, wide(el)) : "") || '<p class="ws-note">The history is not in this reading.</p>';
      var t = $("ic-chart-tide");
      specs.tide = { title: "Regional Fed new orders", series: (D.tide || []).map(function (x, k) { return ["t" + k, x.name]; }), zero: true, digits: 1, thin: true };
      if (t) t.innerHTML = MC.lineSvg("tide", tideRows(D), specs.tide, span, wide(t)) || '<p class="ws-note">Not in this reading.</p>';
      var m = $("ic-chart-mfg");
      specs.mfg = { title: "All manufacturing", series: [["forward", "Boom or bust score"], ["strength", "Strength now"]], ref: 50, digits: 1 };
      if (m) m.innerHTML = (H ? MC.lineSvg("mfg", historyRows(H, "all_manufacturing"), specs.mfg, span, wide(m)) : "") || '<p class="ws-note">Not in this reading.</p>';
      var h4 = $("ic-chart-one-title");
      if (h4) h4.textContent = (row.name || "") + ": score month by month";
    }
    function draw() {
      $("ic-status").innerHTML = statusHtml(D);
      if (!D || !D.manufacturing) return;
      pick = pick || ((ordered(D.manufacturing)[0] || {}).key);
      $("ic-tiles").innerHTML = tilesHtml(D);
      $("ic-mfg").innerHTML = tableHtml(D, "mfg");
      $("ic-other").innerHTML = tableHtml(D, "other");
      $("ic-grid").innerHTML = gridHtml(D);
      $("ic-pick").innerHTML = pickOptions(D, pick);
      charts();
      $("ic-test").innerHTML = testHtml(D);
      $("ic-method").innerHTML = methodHtml(D);
      $("ic-sources").innerHTML = sourcesHtml(D);
    }
    if (MC) {
      MC.style(doc);
      MC.wire(win, function (id) {
        if (!D) return null;
        var rows = id === "one" ? historyRows(H, pick) : id === "mfg" ? historyRows(H, "all_manufacturing") : tideRows(D);
        return MC.chartData(rows, specs[id], span);
      }, function (s) { span = s; charts(); });
    }
    var again = null;
    win.addEventListener("resize", function () { if (!D) return; win.clearTimeout(again); again = win.setTimeout(charts, 150); });
    doc.addEventListener("change", function (ev) { if (ev.target && ev.target.id === "ic-pick") { pick = ev.target.value; charts(); } });
    doc.addEventListener("click", function (ev) {
      var b = ev.target && ev.target.closest ? ev.target.closest("[data-ic-pick]") : null;
      if (!b || !D) return;
      pick = b.getAttribute("data-ic-pick");
      var sel = $("ic-pick"); if (sel) sel.value = pick;
      charts();
      var sec = $("s-charts"); if (sec && sec.scrollIntoView) sec.scrollIntoView({ behavior: "smooth", block: "start" });
    });
    return get(KEY).then(function (d) {
      D = d; draw();
      return get(HIST).then(function (h) { H = h; charts(); }).catch(function () { charts(); }).then(function () { return d; });
    }).catch(function (e) {
      $("ic-status").innerHTML = "<b>The reading could not be read</b> (" + esc(e && e.message) + "). The engine writes it once a day.";
    });
  }

  return { KEY: KEY, HIST: HIST, ordered: ordered, bench: bench, statusHtml: statusHtml, tilesHtml: tilesHtml, tableHtml: tableHtml, gridHtml: gridHtml, testHtml: testHtml,
    methodHtml: methodHtml, sourcesHtml: sourcesHtml, historyRows: historyRows, tideRows: tideRows, tone: tone, mount: mount };
});
