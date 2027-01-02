/* jh-insider-hub.js - the Insiders page: every insider purchase and sale filed with the SEC since 2006.
 *
 * Reads data/insider-history.json (justhodl-insider-history: the SEC's Forms 3/4/5 data sets since 2006 plus the
 * Form 4 feed after the newest quarter) and, when a company is looked up, data/insider-history/t/<TICKER>.json.
 * Draws with jh-month-charts.js. It sends nothing anywhere.
 */
(function () {
  "use strict";
  var MC = window.JHMonthCharts, KEY = "data/insider-history.json", $ = function (id) { return document.getElementById(id); };
  var D = null, ROWS = [], span = "all", shownMonths = 36;
  function esc(s) { return MC.esc(s); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function usd(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "−$" : "$";
    return a >= 1e9 ? s + (a / 1e9).toFixed(2) + "B" : a >= 1e6 ? s + (a / 1e6).toFixed(1) + "M" : a >= 1e3 ? s + (a / 1e3).toFixed(0) + "K" : s + a.toFixed(0);
  }
  function int(v) { return isNum(v) ? Math.round(v).toLocaleString("en-US") : "–"; }
  function pc(v, d) { return isNum(v) ? (v * 100).toFixed(d == null ? 1 : d) + "%" : "–"; }
  function chg(v) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(1) + "%" : "–"; }
  function col(doc, name, key) { return (doc[name] || []).indexOf(key); }

  function rows(d) {
    var c = d.monthly_columns || [], ix = {}; c.forEach(function (k, i) { ix[k] = i; });
    var roll = {}; (d.rolling_3m_buyer_share || []).forEach(function (r) { roll[r[0]] = r[1]; });
    var out = (d.monthly || []).map(function (r) {
      return { m: r[ix.month], buyers: r[ix.buyers], sellers: r[ix.sellers], b_usd: r[ix.buy_usd] / 1e6, s_usd: r[ix.sell_usd] / 1e6,
        share: isNum(r[ix.buyer_share]) ? r[ix.buyer_share] * 100 : null, roll: isNum(roll[r[ix.month]]) ? roll[r[ix.month]] * 100 : null,
        ceo: r[ix.ceo_cfo_buyers], dir: r[ix.director_buyers], own: r[ix.owner10_buyers], ceo_s: r[ix.ceo_cfo_sellers],
        plan: isNum(r[ix.plan_sale_share]) ? r[ix.plan_sale_share] * 100 : null, b_iss: r[ix.companies_bought], s_iss: r[ix.companies_sold],
        b_tx: r[ix.buy_lines], s_tx: r[ix.sell_lines] };
    });
    var by = {}; out.forEach(function (r) { by[r.m] = r; });
    out.forEach(function (r) {         // the year-change view: each month against the same month a year before
      var p = by[(Number(r.m.slice(0, 4)) - 1) + r.m.slice(4)];
      function yc(a, b) { return isNum(a) && isNum(b) && b > 0 ? 100 * (a - b) / b : null; }
      r.buyers_yoy = p ? yc(r.buyers, p.buyers) : null; r.sellers_yoy = p ? yc(r.sellers, p.sellers) : null;
      r.busd_yoy = p ? yc(r.b_usd, p.b_usd) : null; r.share_yoy = p && isNum(r.roll) && isNum(p.roll) ? r.roll - p.roll : null;
    });
    return out;
  }
  function moneyAxis(v) { return v >= 1000 ? "$" + (v / 1000).toFixed(0) + "B" : "$" + v.toFixed(0) + "M"; }
  function moneyVal(v) { return usd(v * 1e6); }
  var CHARTS = {
    share: { title: "Buyer share, three months rolling", unit: "pc", digits: 1, series: [["roll", "Buyers ÷ (buyers + sellers), 3 months"], ["share", "One month"]],
      note: "Insiders who bought their own company's shares as a share of all insiders who bought or sold, counted as one person in one company. High readings came near market lows (early 2009, March 2020); low readings near highs." },
    people: { title: "How many insiders bought and sold each month", unit: "n", digits: 0, zero: true, series: [["buyers", "Buyers"], ["sellers", "Sellers"]], value: function (v) { return int(v); },
      note: "One insider buying (or selling) one company in the month counts once, however many lines the filing has." },
    dollars: { title: "Dollars bought and sold each month", unit: "n", digits: 0, zero: true, series: [["b_usd", "Bought"], ["s_usd", "Sold"]], value: moneyVal, axis: moneyAxis,
      note: "Shares times the price each insider reported. Sales include planned 10b5-1 sales and sales by 10% owners and funds." },
    yoy: { title: "Year change: this month against the same month a year earlier", unit: "%", digits: 1, zero: true, series: [["buyers_yoy", "Buyers"], ["sellers_yoy", "Sellers"], ["busd_yoy", "Dollars bought"]],
      note: "Change against the same month of the year before, which takes out the calendar: insiders mostly trade in the weeks after earnings." },
    roles: { title: "Who bought: CEOs and CFOs, directors, 10% owners", unit: "n", digits: 0, zero: true, series: [["ceo", "CEO or CFO"], ["dir", "Director"], ["own", "10% owner"]], value: function (v) { return int(v); },
      note: "Buyers by role. A chief executive or finance chief buying with their own money is the role studies weigh most." },
    plan: { title: "Share of sales made under a 10b5-1 plan", unit: "pc", digits: 1, zero: true, series: [["plan", "Planned sales, share of dollars sold"]],
      note: "Filings have carried a box for sales under a pre-arranged 10b5-1 plan since April 2023. Planned sales were set up months ahead and say less about today's view." }
  };
  function spanList() { return [["5", "5 years"], ["10", "10 years"], ["all", ROWS.length ? "Since " + ROWS[0].m.slice(0, 4) : "All"]]; }
  function credit() {
    return '<p class="mc-credit">Source: SEC Insider Transactions Data Sets (Forms 3, 4 and 5) and Form 4 filings since the newest quarter · justhodl-insider-history ' +
      esc(D.version || "") + " · " + esc(String(D.generated_at || "").slice(0, 16).replace("T", " ")) + " UTC</p>";
  }
  function charts() {
    Object.keys(CHARTS).forEach(function (id) {
      var el = $("ih-" + id); if (!el) return;
      var list = id === "plan" ? ROWS.filter(function (r) { return r.m >= "2023-04"; }) : ROWS;
      var svg = MC.lineSvg(id, list, CHARTS[id], id === "plan" ? "all" : span, Math.floor(el.clientWidth || 640));
      el.innerHTML = (svg || '<p class="mc-note">Not enough months yet.</p>') + '<p class="mc-fine">' + esc(CHARTS[id].note) + "</p>" + credit();
    });
  }
  function card(label, val, sub) { return '<div class="ih-card"><div class="ih-l">' + esc(label) + '</div><div class="ih-v">' + val + '</div><div class="ih-s">' + esc(sub || "") + "</div></div>"; }
  function head(d) {
    var a = d.last_30_days || {}, b = d.last_90_days || {}, y = d.year_change || {};
    $("ih-reading").textContent = d.reading || "";
    $("ih-cards").innerHTML =
      card("Last 90 days: buyer share", pc(b.buyer_share), "rank " + (isNum(b.buyer_share_pct_rank_since_2006) ? Math.round(b.buyer_share_pct_rank_since_2006) : "–") + " of 100 since 2006 · usual " + pc(b.buyer_share_median_since_2006)) +
      card("Last 90 days: buyers / sellers", int(b.buyers) + " / " + int(b.sellers), usd(b.buy_usd) + " bought · " + usd(b.sell_usd) + " sold") +
      card("Last 30 days: buyers / sellers", int(a.buyers) + " / " + int(a.sellers), usd(a.buy_usd) + " bought · " + usd(a.sell_usd) + " sold") +
      card("Year change, " + (y.month ? MC.monthName(y.month) : "–"), chg(y.buyers_pct) + " buyers", chg(y.sellers_pct) + " sellers · " + chg(y.buy_usd_pct) + " dollars bought");
    var c = d.coverage || {}, f = c.feed || {};
    $("ih-status").textContent = int((d.monthly || []).length) + " months, " + (ROWS[0] ? MC.monthName(ROWS[0].m) : "–") + " to " + (ROWS.length ? MC.monthName(ROWS[ROWS.length - 1].m) : "–") +
      " · " + int(c.quarters_read) + " SEC quarters read (" + (c.first_quarter || "–") + " to " + (c.last_quarter || "–") + ")" +
      (f.days_banked ? " · " + f.days_banked + " days of Form 4 filings after " + (c.last_quarter_end || "") : "") + " · " + int(c.companies) + " companies";
  }
  function stockTable(list, kind) {
    if (!list || !list.length) return '<p class="mc-note">None in this window.</p>';
    var h = "<table class=\"ih-t\"><thead><tr><th>Company</th><th>Bought</th><th>Buyers</th><th>CEO/CFO buyers</th><th>Sold</th><th>Sellers</th><th>Net</th><th>Last buy</th><th>Last sale</th></tr></thead><tbody>";
    return h + list.map(function (r) {
      var name = r.aggregate ? "<b>S&amp;P 500</b> <span class=\"ih-dim\">" + esc(r.name) + " · " + int(r.companies) + " companies</span>"
        : (r.ticker ? '<a href="#" data-ih-t="' + esc(r.ticker) + '"><b>' + esc(r.ticker) + "</b></a> " : "") + '<span class="ih-dim">' + esc(r.name) + (r.sp500 ? " · S&amp;P 500" : "") + "</span>";
      return "<tr" + (r.aggregate ? ' class="ih-agg" data-jh-benchmark="1"' : "") + "><td>" + name + "</td><td>" + usd(r.buy_usd) + "</td><td>" + int(r.buyers) + "</td><td>" + int(r.ceo_cfo_buyers) +
        "</td><td>" + usd(r.sell_usd) + "</td><td>" + int(r.sellers) + '</td><td class="' + (r.net_usd >= 0 ? "ih-up" : "ih-dn") + '">' + usd(r.net_usd) + "</td><td>" + esc(r.last_buy || "") + "</td><td>" + esc(r.last_sell || "") + "</td></tr>";
    }).join("") + "</tbody></table>";
  }
  function qTable(d, key, cols) {
    var c = d[cols] || [], list = (d[key] || []).slice().reverse();
    if (!list.length) return '<p class="mc-note">Not in this reading.</p>';
    return '<table class="ih-t"><thead><tr><th>Quarter</th><th>Bought</th><th>Sold</th><th>Buyers</th><th>Sellers</th><th>Buyer share</th></tr></thead><tbody>' +
      list.map(function (r) { return "<tr><td>" + esc(r[0]) + "</td><td>" + usd(r[1]) + "</td><td>" + usd(r[2]) + "</td><td>" + int(r[3]) + "</td><td>" + int(r[4]) + "</td><td>" + pc(r[5]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }
  function monthsTable() {
    var list = ROWS.slice().reverse(), shown = list.slice(0, shownMonths);
    $("ih-months").innerHTML = '<table class="ih-t"><thead><tr><th>Month</th><th>Buyers</th><th>Sellers</th><th>Buyer share</th><th>3-month share</th><th>Bought</th><th>Sold</th><th>Companies bought</th><th>Companies sold</th><th>CEO/CFO buyers</th><th>Director buyers</th><th>10% owner buyers</th><th>CEO/CFO sellers</th><th>Buyers vs a year ago</th><th>Planned sales</th></tr></thead><tbody>' +
      shown.map(function (r) {
        return "<tr><td>" + esc(MC.monthName(r.m)) + "</td><td>" + int(r.buyers) + "</td><td>" + int(r.sellers) + "</td><td>" + MC.share(r.share, 1) + "</td><td>" + MC.share(r.roll, 1) + "</td><td>" + usd(r.b_usd * 1e6) + "</td><td>" + usd(r.s_usd * 1e6) +
          "</td><td>" + int(r.b_iss) + "</td><td>" + int(r.s_iss) + "</td><td>" + int(r.ceo) + "</td><td>" + int(r.dir) + "</td><td>" + int(r.own) + "</td><td>" + int(r.ceo_s) + "</td><td>" + chg(r.buyers_yoy) + "</td><td>" + MC.share(r.plan, 1) + "</td></tr>";
      }).join("") + "</tbody></table>";
    $("ih-months-count").textContent = Math.min(shownMonths, list.length) + " of " + list.length + " months";
    $("ih-months-open").hidden = shownMonths >= list.length;
  }
  function extremes(d) {
    function li(list) { return (list || []).map(function (x) { return "<li>" + esc(MC.monthName(x[0])) + ": " + pc(x[1]) + "</li>"; }).join(""); }
    $("ih-extremes").innerHTML = '<div class="ih-two"><div><h4>Most buying (3-month buyer share)</h4><ol>' + li(d.most_buying_months) + '</ol></div><div><h4>Most selling</h4><ol>' + li(d.most_selling_months) + "</ol></div></div>";
  }
  function company(t) {
    t = String(t || "").trim().toUpperCase().replace("/", ".");
    if (!/^[A-Z0-9][A-Z0-9.\-]{0,9}$/.test(t)) { $("ih-co").innerHTML = '<p class="mc-note">Type a ticker, for example AAPL.</p>'; return; }
    $("ih-co").innerHTML = '<p class="mc-note">Reading ' + esc(t) + "…</p>";
    fetch("/data/insider-history/t/" + encodeURIComponent(t) + ".json?exact=1&nogen=1", { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error(r.status === 404 || r.status === 403 ? "no insider purchase or sale on file for " + t : "status " + r.status); return r.json(); }).then(function (c) {
      var y = c.last_12_months || {}, s = c.since_first || {};
      var qs = (c.quarterly || []).slice().reverse(), tx = c.transactions || [];
      $("ih-co").innerHTML = "<h3>" + esc(c.ticker) + " · " + esc(c.name) + (c.sp500 ? " · S&amp;P 500" : "") + "</h3>" +
        '<div class="ih-cards">' + card("Last 12 months bought", usd(y.buy_usd), int(y.buyers) + " buyers") + card("Last 12 months sold", usd(y.sell_usd), int(y.sellers) + " sellers") +
        card("Since " + (s.first_quarter || "–"), usd(s.buy_usd) + " bought", usd(s.sell_usd) + " sold") + "</div>" +
        "<h4>Latest transactions</h4>" + (tx.length ? '<div class="ih-scroll"><table class="ih-t"><thead><tr><th>Date</th><th>Side</th><th>Insider</th><th>Role</th><th>Shares</th><th>Price</th><th>Value</th><th>10b5-1 plan</th><th>Filed</th></tr></thead><tbody>' +
          tx.map(function (r) { return "<tr><td>" + esc(r[0]) + '</td><td class="' + (r[1] === "buy" ? "ih-up" : "ih-dn") + '">' + esc(r[1]) + "</td><td>" + esc(r[5]) + "</td><td>" + esc(r[6]) + "</td><td>" + int(r[3]) + "</td><td>" + (isNum(r[4]) ? "$" + r[4].toFixed(2) : "–") + "</td><td>" + usd(r[2]) + "</td><td>" + (r[7] === 1 ? "yes" : r[7] === 0 ? "no" : "–") + "</td><td>" + esc(r[8] || "") + "</td></tr>"; }).join("") + "</tbody></table></div>" : '<p class="mc-note">No purchase or sale in the last 13 months.</p>') +
        "<h4>Every quarter since " + esc(s.first_quarter || "") + '</h4><div class="ih-scroll"><table class="ih-t"><thead><tr><th>Quarter</th><th>Bought</th><th>Sold</th><th>Shares bought</th><th>Shares sold</th><th>Buyers</th><th>Sellers</th><th>CEO/CFO buyers</th></tr></thead><tbody>' +
        qs.map(function (r) { return "<tr><td>" + esc(r[0]) + "</td><td>" + usd(r[1]) + "</td><td>" + usd(r[2]) + "</td><td>" + int(r[3]) + "</td><td>" + int(r[4]) + "</td><td>" + int(r[5]) + "</td><td>" + int(r[6]) + "</td><td>" + int(r[7]) + "</td></tr>"; }).join("") + "</tbody></table></div>" +
        '<p class="mc-credit">Source: SEC Forms 3/4/5 data sets and Form 4 filings · <a href="/chart.html?symbol=' + encodeURIComponent(c.ticker) + '">open ' + esc(c.ticker) + " on the chart</a></p>";
    }).catch(function (e) { $("ih-co").innerHTML = '<p class="mc-note">' + esc(e.message) + ".</p>"; });
  }
  function mount() {
    if (!MC || !$("ih-share")) return;
    MC.style(document);
    MC.wire(window, function (id) { return D ? MC.chartData(id === "plan" ? ROWS.filter(function (r) { return r.m >= "2023-04"; }) : ROWS, CHARTS[id], id === "plan" ? "all" : span) : null; }, function (s) { span = s; if (D) charts(); });
    var again = null;
    window.addEventListener("resize", function () { if (!D) return; clearTimeout(again); again = setTimeout(charts, 150); });
    document.addEventListener("click", function (ev) {
      var a = ev.target.closest && ev.target.closest("[data-ih-t]");
      if (a) { ev.preventDefault(); $("ih-q").value = a.getAttribute("data-ih-t"); company(a.getAttribute("data-ih-t")); $("ih-lookup").scrollIntoView({ behavior: "smooth" }); return; }
      if (ev.target.closest && ev.target.closest("#ih-months-open")) { shownMonths = 100000; monthsTable(); }
    });
    $("ih-form").addEventListener("submit", function (ev) { ev.preventDefault(); company($("ih-q").value); });
    fetch("/" + KEY + "?exact=1&nogen=1", { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }).then(function (d) {
      D = d; ROWS = rows(d);
      head(d);
      $("ih-spans").innerHTML = MC.spansHtml(spanList(), span);
      charts(); monthsTable(); extremes(d);
      $("ih-buys").innerHTML = stockTable(d.top_buys_90d, "buy");
      $("ih-sales").innerHTML = stockTable(d.top_sales_90d, "sell");
      $("ih-clusters").innerHTML = stockTable(d.buying_clusters_30d, "buy");
      $("ih-ceo").innerHTML = stockTable(d.ceo_cfo_buys_90d, "buy");
      $("ih-sp500").innerHTML = qTable(d, "sp500_quarterly", "sp500_quarterly_columns");
      $("ih-quarters").innerHTML = qTable(d, "quarterly", "quarterly_columns");
      $("ih-method").textContent = (d.method || "") + " " + (d.limitations || []).join(" ");
      var q = (location.hash.match(/t=([A-Za-z0-9.\-]+)/) || [])[1]; if (q) { $("ih-q").value = q; company(q); }
    }).catch(function (e) { $("ih-status").textContent = "The insider history could not be read (" + e.message + "). The engine writes it once a day."; });
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", mount); else mount();
})();
