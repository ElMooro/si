/* jh-private-markets.js - the Private markets page: SEC Form D raise notices and how BDCs mark private credit.
 *
 * Reads data/private-markets.json (justhodl-private-markets, from the SEC Form D and BDC data sets banked by
 * justhodl-sec-datasets). Draws with jh-month-charts.js. It sends nothing anywhere.
 */
(function () {
  "use strict";
  var MC = window.JHMonthCharts, $ = function (id) { return document.getElementById(id); };
  var D = null, FROWS = [], QROWS = [], span = "all";
  function esc(s) { return MC.esc(s); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function usd(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "−$" : "$";
    return a >= 1e12 ? s + (a / 1e12).toFixed(2) + "T" : a >= 1e9 ? s + (a / 1e9).toFixed(1) + "B" : a >= 1e6 ? s + (a / 1e6).toFixed(1) + "M" : s + Math.round(a).toLocaleString("en-US");
  }
  function int(v) { return isNum(v) ? Math.round(v).toLocaleString("en-US") : "–"; }
  function chg(v) { return isNum(v) ? '<span class="' + (v >= 0 ? "ff-up" : "ff-dn") + '">' + (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(1) + "%</span>" : "–"; }
  function p1(v, d) { return isNum(v) ? v.toFixed(d == null ? 1 : d) + "%" : "–"; }
  function mark(v) { return isNum(v) ? '<span class="' + (v >= 0.97 ? "ff-up" : v < 0.9 ? "ff-dn" : "") + '">' + (100 * v).toFixed(1) + "%</span>" : "–"; }
  function get(url) { return fetch(url + "?exact=1&nogen=1", { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error(url + " " + r.status); return r.json(); }); }
  function card(label, val, sub) { return '<div class="ff-card"><div class="ff-l">' + esc(label) + '</div><div class="ff-v">' + val + '</div><div class="ff-s">' + (sub || "") + "</div></div>"; }
  function table(head, rows) {
    if (!rows.length) return '<p class="mc-note">None in this reading.</p>';
    return '<table class="ff-t"><thead><tr>' + head.map(function (h) { return "<th>" + esc(h) + "</th>"; }).join("") + "</tr></thead><tbody>" +
      rows.map(function (r) { return "<tr>" + r.map(function (c) { return "<td>" + c + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody></table>";
  }
  function zip(cols, row) { var o = {}; cols.forEach(function (c, i) { o[c] = row[i]; }); return o; }
  function credit(which) {
    var s = (D.sources || [])[which] || {};
    return '<p class="mc-credit">Source: ' + esc(s.name || "SEC") + (s.url ? ' · <a href="' + esc(s.url) + '" rel="noopener">sec.gov</a>' : "") + " · justhodl-private-markets " + esc(D.version || "") + "</p>";
  }

  // ---------------------------------------------------------------- Form D
  function fdRows() {
    var f = D.formd || {}, cols = f.columns || [], raw = (f.monthly || []).map(function (r) { return zip(cols, r); });
    var out = raw.map(function (r, i) {
      function roll(k) { var s = 0, n = 0; for (var j = Math.max(0, i - 2); j <= i; j++) { s += raw[j][k] || 0; n++; } return n === 3 ? s : null; }
      return { m: r.month, notices: r.new_notices, co: r.company_notices, fund: r.fund_notices, sold: r.sold_usd / 1e9, co_sold: r.company_sold_usd / 1e9, fund_sold: r.fund_sold_usd / 1e9,
        r3: roll("new_notices"), r3c: roll("company_notices"), r3f: roll("fund_notices"),
        hedge: r["Hedge funds_n"], pe: r["Private equity funds_n"], vc: r["Venture capital funds_n"], amend: r.amendments, raw: r };
    });
    var by = {}; out.forEach(function (r) { by[r.m] = r; });
    out.forEach(function (r) {
      var p = by[(Number(r.m.slice(0, 4)) - 1) + r.m.slice(4)];
      function y(k) { return p && isNum(p[k]) && p[k] && isNum(r[k]) ? 100 * (r[k] - p[k]) / p[k] : null; }
      r.yoy = y("r3"); r.yoy_c = y("r3c"); r.yoy_f = y("r3f");
    });
    return out;
  }
  function bAxis(v) { return "$" + v.toFixed(0) + "B"; }
  function bVal(v) { return usd(v * 1e9); }
  var FCH = {
    notices: { title: "New private raise notices each month", unit: "n", digits: 0, zero: true, series: [["notices", "All new notices"], ["co", "Companies"], ["fund", "Funds"]],
      value: function (v) { return int(v); }, axis: function (v) { return int(v); },
      note: "New Form D notices (amendments left out) filed each month. Companies and funds file within 15 days of their first private sale." },
    yoy: { title: "Year change in new notices (3-month total)", unit: "%", digits: 1, zero: true, series: [["yoy", "All"], ["yoy_c", "Companies"], ["yoy_f", "Funds"]],
      note: "The last three months of notices against the same three months a year before. Falling notices mean private money is harder to raise." },
    sold: { title: "Dollars sold in new private raises", unit: "n", digits: 0, zero: true, series: [["sold", "All"], ["co_sold", "Companies"], ["fund_sold", "Funds"]], value: bVal, axis: bAxis,
      note: "The amount sold so far as each new notice states it. Funds keep selling after the first notice, so fund dollars here are only the start of a raise." },
    funds: { title: "New fund notices by kind", unit: "n", digits: 0, zero: true, series: [["hedge", "Hedge funds"], ["pe", "Private equity"], ["vc", "Venture capital"]],
      value: function (v) { return int(v); }, axis: function (v) { return int(v); },
      note: "Pooled investment funds by the fund type they tick on Form D." }
  };
  function fdHead() {
    var f = D.formd || {}, yc = f.year_change || {}, last = FROWS[FROWS.length - 1] || {}, s12 = f.sectors_12m || [];
    var n12 = s12.reduce(function (a, x) { return a + (x.notices_12m || 0); }, 0), p12 = s12.reduce(function (a, x) { return a + (x.notices_prior_12m || 0); }, 0);
    var d12 = s12.reduce(function (a, x) { return a + (x.sold_12m || 0); }, 0);
    $("pm-fd-cards").innerHTML =
      card("New notices, " + MC.monthName(last.m || ""), int(last.notices), "year change " + chg(yc.notices_pct) + " · companies " + int(last.co) + ", funds " + int(last.fund)) +
      card("New notices, last 12 months", int(n12), "against " + int(p12) + " the 12 before (" + chg(p12 ? 100 * (n12 - p12) / p12 : null) + ")") +
      card("Sold in new raises, last 12 months", usd(d12), "as stated on the first notice") +
      card("Months read", int(f.months), esc(MC.monthName(f.first_month || "")) + " to " + esc(MC.monthName(f.last_month || "")));
    var c = D.coverage || {};
    $("pm-fd-status").textContent = int(c.formd_files_read) + " of " + int(c.formd_files_listed) + " SEC quarterly files read. The newest month fills as late notices arrive; the SEC posts Form D once a quarter.";
  }
  function noticeRows(list) {
    return (list || []).map(function (n) {
      return [esc(n[0]), "<b>" + esc(n[1]) + "</b>", esc(n[6]), esc(n[5] || n[4] || ""), esc(n[3] || ""), usd(n[8]), usd(n[7]), int(n[9])];
    });
  }
  function fdTables() {
    var f = D.formd || {};
    $("pm-fd-sectors").innerHTML = table(["Kind", "New notices, 12 months", "Change", "Sold, 12 months", "Change", "Notices, 12 before", "Sold, 12 before"],
      (f.sectors_12m || []).map(function (x) { return [esc(x.sector), int(x.notices_12m), chg(x.notices_change_pct), usd(x.sold_12m), chg(x.sold_change_pct), int(x.notices_prior_12m), usd(x.sold_prior_12m)]; }));
    var h = ["Filed", "Issuer", "Kind", "Industry or fund type", "State", "Sold", "Offered", "Investors"];
    $("pm-fd-co").innerHTML = table(h, noticeRows(f.largest_company_raises_90d));
    $("pm-fd-fund").innerHTML = table(h, noticeRows(f.largest_fund_raises_90d));
    $("pm-fd-latest").innerHTML = table(h, noticeRows(f.latest_notices)) + '<p class="mc-fine">Offered is blank where the filer wrote "indefinite". A notice is not a registration: these are the amounts the filer stated.</p>';
    $("pm-fd-months").innerHTML = table(["Month", "New notices", "Companies", "Funds", "Year change (3-month)", "Sold", "Hedge", "Private equity", "Venture", "Amendments"],
      FROWS.slice().reverse().map(function (r) { return [esc(MC.monthName(r.m)), int(r.notices), int(r.co), int(r.fund), chg(r.yoy), bVal(r.sold), int(r.hedge), int(r.pe), int(r.vc), int(r.amend)]; }));
  }

  // ---------------------------------------------------------------- BDC
  function bdcRows() {
    var b = D.bdc || {}, cols = b.quarter_columns || [];
    var out = (b.quarters || []).map(function (r) {
      var o = zip(cols, r);
      return { m: o.quarter, bdcs: o.bdcs, loans: o.loans, cost: o.cost_usd / 1e9, fv: o.fair_value_usd / 1e9, mark: isNum(o.value_to_cost) ? 100 * o.value_to_cost : null,
        b90: o.below_90_pct, b80: o.below_80_pct, b50: o.below_50_pct, spread: o.avg_spread_pct };
    });
    return out;
  }
  var BCH = {
    mark: { title: "Private credit marked against cost", unit: "pc", digits: 1, series: [["mark", "Fair value ÷ cost, all BDC holdings"]],
      note: "Every loan and stake BDCs hold, valued by the funds themselves. Below 100% means the loans are worth less than was lent." },
    below: { title: "Share of private loans marked down", unit: "pc", digits: 1, zero: true, series: [["b90", "Below 90% of cost"], ["b80", "Below 80% of cost"], ["b50", "Below 50% of cost"]],
      note: "Cost-weighted share of holdings marked under each line. A rising share below 80% is the first sign of private credit losses." },
    size: { title: "Private credit held by BDCs", unit: "n", digits: 0, zero: true, series: [["cost", "At cost"], ["fv", "At fair value"]], value: bVal, axis: bAxis,
      note: "Holdings at the quarter end of each BDC that filed." },
    spread: { title: "Average spread over the floating base rate", unit: "pc", digits: 2, zero: true, series: [["spread", "Cost-weighted spread"]],
      note: "The margin floating-rate loans pay over SOFR. Falling spreads mean lenders compete harder for loans." }
  };
  function bdcHead() {
    var b = D.bdc || {}, last = QROWS[QROWS.length - 1] || {}, prev = null;
    QROWS.forEach(function (r) { if (r.m === (Number((last.m || "0").slice(0, 4)) - 1) + (last.m || "").slice(4)) prev = r; });
    $("pm-bdc-cards").innerHTML =
      card("Marked at, " + esc(last.m || ""), isNum(last.mark) ? last.mark.toFixed(1) + "%" : "–", "of cost" + (prev && isNum(prev.mark) ? " · " + prev.mark.toFixed(1) + "% a year before" : "")) +
      card("Below 80% of cost", p1(last.b80), (prev ? p1(prev.b80) + " a year before · " : "") + "below 50%: " + p1(last.b50)) +
      card("Held at cost", bVal(last.cost), int(last.loans) + " holdings · " + int(last.bdcs) + " BDCs") +
      card("Average spread", p1(last.spread, 2), "over the floating base rate");
    var c = D.coverage || {};
    $("pm-bdc-status").textContent = int(c.bdc_files_read) + " of " + int(c.bdc_files_listed) + " SEC BDC files read (from late 2022). Quarters with fewer than five BDCs are left out. " + int(b.bdc_count) + " BDCs in the newest filings.";
  }
  function bdcTables() {
    var b = D.bdc || {};
    var inds = (b.industries || []).filter(function (x) { return x[0] !== "(not stated)"; });
    $("pm-bdc-ind").innerHTML = inds.length ? table(["Industry", "Cost", "Fair value", "Marked at", "Below 80% of cost", "BDCs"],
      inds.map(function (x) { return [esc(x[0]), usd(x[1]), usd(x[2]), mark(x[3]), p1(x[4]), int(x[5])]; })) +
      '<p class="mc-fine">Industries as each BDC names them, so the same industry can show under two names.</p>' :
      '<p class="mc-fine">The SEC BDC files read so far do not name an industry for each loan, so no industry split is shown.</p>';
    $("pm-bdc-q").innerHTML = table(["Quarter", "BDCs", "Holdings", "Cost", "Fair value", "Marked at", "Below 90%", "Below 80%", "Below 50%", "Spread"],
      QROWS.slice().reverse().map(function (r) { return [esc(r.m), int(r.bdcs), int(r.loans), bVal(r.cost), bVal(r.fv), isNum(r.mark) ? r.mark.toFixed(1) + "%" : "–", p1(r.b90), p1(r.b80), p1(r.b50), p1(r.spread, 2)]; }));
    $("pm-bdc-list").innerHTML = table(["BDC", "Period", "Form", "Holdings", "Cost", "Fair value", "Marked at", "A year before", "Below 90%", "Below 80%", "Spread"],
      (b.bdcs || []).map(function (x) { return ["<b>" + esc(x[0]) + "</b>", esc(x[2]), esc(x[3]), int(x[4]), usd(x[5]), usd(x[6]), mark(x[7]), mark(x[11]), p1(x[8]), p1(x[9]), p1(x[10], 2)]; })) +
      '<p class="mc-fine">Each BDC\'s newest filing, largest by fair value first. Marked at is fair value ÷ cost across all its holdings.</p>';
  }

  function charts() {
    [["pm-fd-", FCH, FROWS, 0], ["pm-bdc-", BCH, QROWS, 1]].forEach(function (g) {
      Object.keys(g[1]).forEach(function (id) {
        var el = $(g[0] + "c-" + id); if (!el) return;
        var svg = MC.lineSvg(g[0] + id, g[2], g[1][id], span, Math.floor(el.clientWidth || 640));
        el.innerHTML = (svg || '<p class="mc-note">Not enough points yet.</p>') + '<p class="mc-fine">' + esc(g[1][id].note) + "</p>" + credit(g[3]);
      });
    });
  }
  function spans() {
    var first = FROWS[0] ? FROWS[0].m : null;
    $("pm-spans").innerHTML = MC.spansHtml([["3", "3 years"], ["5", "5 years"], ["10", "10 years"], ["all", first ? "Since " + first.slice(0, 4) : "All"]], span);
  }
  function dataFor(id) {
    var g = id.indexOf("pm-fd-") === 0 ? [FCH, FROWS, 6] : id.indexOf("pm-bdc-") === 0 ? [BCH, QROWS, 7] : null;
    if (!g) return null;
    var k = id.slice(g[2]);
    return g[0][k] ? MC.chartData(g[1], g[0][k], span) : null;
  }
  function init() {
    if (!MC) return;
    MC.style(document);
    MC.wire(window, dataFor, function (s) { span = s; spans(); charts(); });
    get("/data/private-markets.json").then(function (d) {
      D = d;
      $("pm-reading").textContent = d.reading || "";
      FROWS = fdRows(); QROWS = bdcRows();
      fdHead(); fdTables(); bdcHead(); bdcTables(); spans(); charts();
      var t; window.addEventListener("resize", function () { clearTimeout(t); t = setTimeout(charts, 200); });
    }).catch(function () {
      $("pm-fd-status").textContent = "The private markets reading is not available right now.";
      $("pm-bdc-status").textContent = "";
    });
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init); else init();
})();
