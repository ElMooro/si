/* jh-filing-activity.js - the Filing activity page: every SEC filing counted by kind each month since 1994.
 *
 * Reads data/filing-activity.json (justhodl-filing-activity, from the SEC EDGAR full index banked by
 * justhodl-edgar-full-index). Draws with jh-month-charts.js. It sends nothing anywhere.
 */
(function () {
  "use strict";
  var MC = window.JHMonthCharts, $ = function (id) { return document.getElementById(id); };
  var D = null, ROWS = [], span = "all", watchOn = null;
  function esc(s) { return MC.esc(s); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function int(v) { return isNum(v) ? Math.round(v).toLocaleString("en-US") : "–"; }
  function chg(v) { return isNum(v) ? '<span class="' + (v >= 0 ? "ff-up" : "ff-dn") + '">' + (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(1) + "%</span>" : "–"; }
  function get(url) { return fetch(url + "?exact=1&nogen=1", { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error(url + " " + r.status); return r.json(); }); }
  function card(label, val, sub) { return '<div class="ff-card"><div class="ff-l">' + esc(label) + '</div><div class="ff-v">' + val + '</div><div class="ff-s">' + (sub || "") + "</div></div>"; }
  function table(head, rows) {
    if (!rows.length) return '<p class="mc-note">None in this reading.</p>';
    return '<table class="ff-t"><thead><tr>' + head.map(function (h) { return "<th>" + esc(h) + "</th>"; }).join("") + "</tr></thead><tbody>" +
      rows.map(function (r) { return "<tr>" + r.map(function (c) { return "<td>" + c + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody></table>";
  }
  function groupName(k) { var g = (D.groups || []).filter(function (x) { return x.key === k; })[0]; return g ? g.name : k; }

  // each chart line is the 3-month average, since single months swing with the filing calendar
  function rows() {
    var cols = D.columns || [], raw = (D.monthly || []).map(function (r) { var o = {}; cols.forEach(function (c, i) { o[c] = r[i]; }); return o; });
    var partial = D.partial_month;
    var keys = cols.slice(1);
    return raw.map(function (r, i) {
      var o = { m: r.month, raw: r, partial: r.month === partial };
      keys.forEach(function (k) {
        if (k === "late_per_100_reports") { o[k] = r[k]; return; }
        if (i < 2 || o.partial) { o[k] = null; return; }
        o[k] = (raw[i][k] + raw[i - 1][k] + raw[i - 2][k]) / 3;
      });
      return o;
    }).map(function (o, i, arr) {
      var p = arr[i - 12];
      ["events", "ipo_reg", "late_annual", "planned_sales", "mergers"].forEach(function (k) {
        o[k + "_yoy"] = p && isNum(p[k]) && p[k] && isNum(o[k]) ? 100 * (o[k] - p[k]) / p[k] : null;
      });
      o.late_sum = isNum(o.late_annual) && isNum(o.late_quarterly) ? o.late_annual + o.late_quarterly : null;
      return o;
    });
  }
  function nAxis(v) { return int(v); }
  var CH = {
    events: { title: "Company event filings (8-K)", unit: "n", digits: 0, zero: true, series: [["events", "8-K filings"], ["filers_8k", "Companies filing an 8-K"]], value: int, axis: nAxis,
      note: "Companies must file an 8-K within four business days of a material event. The count rises with deal activity and with trouble." },
    stress: { title: "Leaving the public market", unit: "n", digits: 0, zero: true, series: [["dereg", "Deregistrations (Form 15)"], ["delist", "Exchange delistings (25-NSE)"], ["going_private", "Going-private deals"]], value: int, axis: nAxis,
      note: "Companies ending SEC reporting, securities removed from exchanges, and insiders buying out the public." },
    late: { title: "Late report notices for every 100 reports", unit: "n", digits: 2, zero: true, series: [["late_per_100_reports", "NT 10-K and NT 10-Q per 100 10-Ks and 10-Qs, last 12 months"]],
      value: function (v) { return isNum(v) ? v.toFixed(2) : "–"; }, axis: function (v) { return v.toFixed(1); },
      note: "A company that can't file on time must say so. More late notices per report means more companies with trouble in their books, audits or lenders." },
    money: { title: "Raising money in public markets", unit: "n", digits: 0, zero: true, series: [["ipo_reg", "IPO registrations (S-1, F-1)"], ["ipo_priced", "Offerings priced (424B4)"], ["shelf", "Shelf registrations"]], value: int, axis: nAxis,
      note: "New registrations to sell shares to the public. They rise when markets are open to new issues." },
    deals: { title: "Deals", unit: "n", digits: 0, zero: true, series: [["mergers", "Merger filings"], ["tenders", "Tender offer filings"]], value: int, axis: nAxis,
      note: "Merger communications, share-swap registrations and proxies, and tender offers with the targets' replies." },
    stakes: { title: "Pressure on boards", unit: "n", digits: 0, zero: true, series: [["activist", "Activist stakes (13D)"], ["proxy_fights", "Proxy fight filings"]], value: int, axis: nAxis,
      note: "New stakes by holders who may push for change, and material filed against management in proxy fights." },
    insiders: { title: "Insiders", unit: "n", digits: 0, zero: true, series: [["planned_sales", "Planned insider sales (Form 144)"], ["insider", "Insider trades (Form 4)"]], value: int, axis: nAxis,
      note: "Form 144 is filed before an insider sells restricted or control shares; Form 4 after any insider trade. Full detail: the Insiders page." },
    yoy: { title: "Year change (3-month average)", unit: "%", digits: 1, zero: true, series: [["events_yoy", "8-K filings"], ["ipo_reg_yoy", "IPO registrations"], ["planned_sales_yoy", "Planned insider sales"], ["mergers_yoy", "Merger filings"]],
      note: "Each month's 3-month average against the same months a year before." }
  };
  function head() {
    var yc = D.year_change || {}, c = D.coverage || {}, last = ROWS.filter(function (r) { return !r.partial; }).slice(-1)[0] || {};
    function y(k) { return yc[k] || {}; }
    $("fa-cards").innerHTML =
      card("8-K filings, 3 months to " + MC.monthName(yc.through || ""), int(y("events").last_3m), "year change " + chg(y("events").change_pct)) +
      card("Late report notices, 3 months", int((y("late_annual").last_3m || 0) + (y("late_quarterly").last_3m || 0)), "annual " + chg(y("late_annual").change_pct) + " · quarterly " + chg(y("late_quarterly").change_pct) + " · per 100 reports " + (isNum(last.late_per_100_reports) ? last.late_per_100_reports.toFixed(2) : "–")) +
      card("IPO registrations, 3 months", int(y("ipo_reg").last_3m), "year change " + chg(y("ipo_reg").change_pct) + " · priced " + int(y("ipo_priced").last_3m)) +
      card("Planned insider sales, 3 months", int(y("planned_sales").last_3m), "year change " + chg(y("planned_sales").change_pct)) +
      card("Leaving the market, 3 months", int((y("dereg").last_3m || 0) + (y("delist").last_3m || 0)), "deregistrations " + chg(y("dereg").change_pct) + " · delistings " + chg(y("delist").change_pct));
    $("fa-status").textContent = int(c.quarters_read) + " of " + int(c.quarters_listed) + " quarters of the SEC index read, " + MC.monthName(D.first_month || "") + " to " + MC.monthName(D.last_month || "") +
      (D.partial_month ? " (" + MC.monthName(D.partial_month) + " so far, left out of the charts)" : "") + ".";
    $("fa-reading").textContent = D.reading || "";
  }
  function tables() {
    var yc = D.year_change || {};
    $("fa-yoy-t").innerHTML = table(["Kind of filing", "Last 3 months", "Same 3 a year before", "Change", "Forms", "What it tells"],
      (D.groups || []).map(function (g) { var x = yc[g.key] || {}; return [esc(g.name), int(x.last_3m), int(x.year_before_3m), chg(x.change_pct), esc(g.forms.join(", ")), esc(g.about)]; }));
    var cols = D.columns || [], keys = cols.slice(1);
    $("fa-months-t").innerHTML = table(["Month"].concat(keys.map(function (k) { return k === "all_filings" ? "All filings" : k === "filers_8k" ? "8-K filers" : k === "late_per_100_reports" ? "Late per 100 reports" : groupName(k); })),
      (D.monthly || []).slice().reverse().map(function (r) { return [esc(MC.monthName(r[0]))].concat(r.slice(1).map(function (v, i) { return keys[i] === "late_per_100_reports" ? (isNum(v) ? v.toFixed(2) : "–") : int(v); })); }));
  }
  function watch() {
    var w = D.watch || {}, cnt = D.watch_counts_92d || {}, keys = Object.keys(w);
    if (!watchOn || !w[watchOn]) watchOn = keys[0];
    $("fa-watch-chips").innerHTML = keys.map(function (k) { return '<span class="fa-chip' + (k === watchOn ? " on" : "") + '" data-k="' + esc(k) + '">' + esc(groupName(k)) + " · " + int(cnt[k]) + "</span>"; }).join("");
    Array.prototype.forEach.call($("fa-watch-chips").querySelectorAll(".fa-chip"), function (el) { el.addEventListener("click", function () { watchOn = el.getAttribute("data-k"); watch(); }); });
    $("fa-watch-t").innerHTML = table(["Filed", "Company", "Ticker", "Form"], (w[watchOn] || []).map(function (r) {
      return [esc(r[0]), esc(r[1]), r[2] ? "<b>" + esc(r[2]) + "</b>" + (r[5] ? '<span class="fa-sp">S&amp;P 500</span>' : "") : "–", esc(r[4])];
    })) + '<p class="mc-fine">Companies with a ticker in the S&amp;P 500 first, then other listed companies, newest first. Up to 300 shown.</p>';
  }
  function charts() {
    var rs = ROWS.filter(function (r) { return !r.partial; });
    Object.keys(CH).forEach(function (id) {
      var el = $("fa-c-" + id); if (!el) return;
      var svg = MC.lineSvg("fa-" + id, rs, CH[id], span, Math.floor(el.clientWidth || 640));
      el.innerHTML = (svg || '<p class="mc-note">Not enough points yet.</p>') + '<p class="mc-fine">' + esc(CH[id].note) + '</p><p class="mc-credit">Source: SEC EDGAR full index · <a href="https://www.sec.gov/Archives/edgar/full-index/" rel="noopener">sec.gov</a> · justhodl-filing-activity ' + esc(D.version || "") + "</p>";
    });
  }
  function spans() {
    var first = ROWS[0] ? ROWS[0].m : null;
    $("fa-spans").innerHTML = MC.spansHtml([["3", "3 years"], ["5", "5 years"], ["10", "10 years"], ["all", first ? "Since " + first.slice(0, 4) : "All"]], span);
  }
  function dataFor(id) {
    if (id.indexOf("fa-") !== 0) return null;
    var k = id.slice(3);
    return CH[k] ? MC.chartData(ROWS.filter(function (r) { return !r.partial; }), CH[k], span) : null;
  }
  function init() {
    if (!MC) return;
    MC.style(document);
    MC.wire(window, dataFor, function (s) { span = s; spans(); charts(); });
    get("/data/filing-activity.json").then(function (d) {
      D = d; ROWS = rows();
      head(); tables(); watch(); spans(); charts();
      var t; window.addEventListener("resize", function () { clearTimeout(t); t = setTimeout(charts, 200); });
    }).catch(function () { $("fa-status").textContent = "The filing activity reading is not available right now."; });
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init); else init();
})();
