/* jh-treasury-buyers.js - who is buying US Treasuries (treasury-buyers.html).
 *
 * Reads data/treasury-buyers.json (justhodl-treasury-buyers): the Federal Reserve's Treasury holdings week by week with
 * the change split into its own purchases, its add-ons at auctions and what matured; every Fed Treasury operation;
 * who took the auctions over the last year (dealers, direct, indirect bidders, the Fed's add-on); Treasury's investor
 * class allotments (investment funds, foreign buyers, dealers, pension funds, banks, individuals, the Fed); and the
 * overnight GCF repo rate against the New York Fed's TGCR. Month-by-month charts use jh-month-charts.js. Totals sit on
 * top of every table. It sends nothing anywhere.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory(require("./jh-month-charts.js"));
  else root.JHTreasuryBuyers = factory(root.JHMonthCharts);
})(typeof self !== "undefined" ? self : this, function (MC) {
  "use strict";
  var KEY = "data/treasury-buyers.json";

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fix(v, n) { return isNum(v) ? Math.abs(v).toFixed(n == null ? 1 : n) : "–"; }
  function sgn(v) { return v > 0 ? "+" : v < 0 ? "−" : ""; }
  function bn(v, n) { return isNum(v) ? (v < 0 ? "−" : "") + "$" + fix(v, n == null ? 1 : n) + "bn" : "–"; }
  function dbn(v, n) { return isNum(v) ? (v === 0 ? "$0" : sgn(v) + "$" + fix(v, n == null ? 1 : n) + "bn") : "–"; }
  function pc(v, n) { return isNum(v) ? fix(v, n == null ? 1 : n) + "%" : "–"; }
  function bp(v) { return isNum(v) ? sgn(v) + fix(v, 1) + " bp" : "–"; }
  function rate(v) { return isNum(v) ? v.toFixed(3) + "%" : "–"; }
  function tone(v) { return !isNum(v) || v === 0 ? "" : v > 0 ? "ic-up" : "ic-down"; }
  function head(cols) { return "<thead><tr>" + cols.map(function (c, i) { return '<th class="' + (i === 0 ? "l" : "") + '">' + esc(c) + "</th>"; }).join("") + "</tr></thead>"; }

  function statusHtml(D) {
    if (!D || !D.fed) return "<b>The reading could not be read.</b> The engine writes it once a day.";
    var f = D.freshness || {};
    return "<b>" + esc(D.fed.headline || "") + "</b> SOMA holdings are measured each Wednesday; Fed operations through " + esc(f.newest_operation) +
      "; auctions through " + esc(f.newest_auction) + "; investor classes through " + esc((D.investor_class || {}).as_of || "–") + "; GCF repo through " + esc(f.gcf_day) +
      ". Built " + esc(String(D.generated_at || "").slice(0, 16).replace("T", " ")) + " UTC.";
  }

  function tile(label, value, sub, cls) {
    return '<div class="ws-tile"><div class="ws-tl">' + esc(label) + '</div><div class="ws-tv ' + (cls || "") + '">' + value + '</div><div class="ws-ts">' + sub + "</div></div>";
  }
  function tilesHtml(D) {
    var f = D.fed || {}, h = f.holdings_bn || {}, rp = D.repo || {}, w = (D.fed_weekly || [])[0] || {}, out = [];
    out.push(tile("Fed Treasury holdings", bn(f.treasury_bn, 0), "Week to " + esc(f.as_of) + " · bills " + bn(h.bills, 0) + " · notes and bonds " + bn(h.notesbonds, 0) + " · TIPS " + bn(h.tips, 0)));
    out.push(tile("Change this week", dbn(f.change_1w_bn), "Bought in operations " + bn(w.bought_in_operations_bn) + " · added at auctions " + bn(w.auction_addons_bn) + " · matured " + bn(-(w.matured_not_replaced_bn || 0)), tone(f.change_1w_bn)));
    out.push(tile("Fed purchases, 4 weeks", bn(f.bought_4w_bn), "13 weeks " + bn(f.bought_13w_bn) + " · 52 weeks " + bn(f.bought_52w_bn, 0) + " · this year " + bn(f.bought_ytd_bn, 0), tone(f.bought_4w_bn)));
    out.push(tile("Holdings change, 52 weeks", dbn(f.change_52w_bn, 0), "13 weeks " + dbn(f.change_13w_bn) + " · 4 weeks " + dbn(f.change_4w_bn) + " · mortgage securities " + bn(h.mbs, 0), tone(f.change_52w_bn)));
    if (rp.available) {
      out.push(tile("Overnight GCF repo, Treasury", rate(rp.tsy_rate), esc(rp.date) + " · $" + fix(rp.tsy_volume_bn, 0) + "bn traded · TGCR " + rate(rp.tgcr) + " (" + bp(rp.tsy_vs_tgcr_bp) + ") · 20-day gap " + bp(rp.tsy_vs_tgcr_20d_avg_bp)));
    }
    var a = (D.auction_buyers_last_year || [])[0];
    if (a) out.push(tile("Auction buyers, last 12 months", pc(a.indirect_pct) + " indirect", "Dealers " + pc(a.dealers_pct) + " · direct " + pc(a.direct_pct) + " · " + esc(a.auctions) + " auctions, " + bn(a.sold_bn, 0) + " sold · Fed add-ons " + bn(a.fed_addon_bn, 0)));
    var ic = D.investor_class || {}, c = ((ic.windows || {}).coupons || {}).last_year;
    if (c) out.push(tile("Notes and bonds, who got them", pc(c.investment_funds.share_pct) + " funds", "Foreign " + pc(c.foreign.share_pct) + " · dealers " + pc(c.dealers.share_pct) + " · Fed " + pc(c.fed.share_pct) + " · pensions and insurers " + pc(c.pension_insurance.share_pct) + " · last 12 months"));
    return out.join("");
  }

  function weeklyHtml(D) {
    return "<table class=\"ws-table\">" + head(["Week to", "Treasury holdings", "Change", "Bought in operations", "of which bills", "Added at auctions", "Matured, not replaced", "TIPS inflation", "Mortgage securities"]) + "<tbody>" +
      (D.fed_weekly || []).map(function (w, i) {
        return '<tr class="' + (i === 0 ? "ic-pin" : "") + '"><td class="l">' + esc(w.week) + "</td><td>" + bn(w.treasury_bn, 1) + '</td><td class="' + tone(w.change_bn) + '"><b>' + dbn(w.change_bn, 2) + "</b></td><td>" + bn(w.bought_in_operations_bn, 2) +
          "</td><td>" + bn(w.bill_purchases_bn, 2) + "</td><td>" + bn(w.auction_addons_bn, 2) + "</td><td>" + dbn(w.matured_not_replaced_bn, 2) + "</td><td>" + dbn(w.inflation_comp_change_bn, 2) + "</td><td>" + dbn(w.mbs_change_bn, 2) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function opsHtml(D) {
    return "<table class=\"ws-table\">" + head(["Operation date", "Settles", "Type", "Bought", "Offered by dealers", "Cover", "Maturities"]) + "<tbody>" +
      (D.fed_operations || []).map(function (o) {
        return '<tr><td class="l">' + esc(o.date) + "</td><td>" + esc(o.settle) + '</td><td class="l">' + esc(o.type) + (o.direction === "sale" ? " (sale)" : "") + "</td><td><b>" + bn(o.accepted_bn, 3) + "</b></td><td>" + bn(o.submitted_bn, 1) +
          "</td><td>" + (isNum(o.cover) ? fix(o.cover, 2) + "×" : "–") + "</td><td>" + esc(o.maturity_from || "") + (o.maturity_to ? " to " + esc(o.maturity_to) : "") + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function buyersHtml(D) {
    return "<table class=\"ws-table\">" + head(["Securities", "Auctions", "Sold to the public", "Indirect bidders", "Direct bidders", "Primary dealers", "Non-competitive", "Fed add-on", "Add-on vs sold"]) + "<tbody>" +
      (D.auction_buyers_last_year || []).map(function (a, i) {
        return '<tr class="' + (i === 0 ? "ic-pin" : "") + '"><td class="l">' + (i === 0 ? "<b>All auctions</b>" : esc(a.class)) + "</td><td>" + esc(a.auctions) + "</td><td>" + bn(a.sold_bn, 0) + "</td><td><b>" + pc(a.indirect_pct) + "</b></td><td>" + pc(a.direct_pct) +
          "</td><td>" + pc(a.dealers_pct) + "</td><td>" + pc(a.noncompetitive_pct) + "</td><td>" + bn(a.fed_addon_bn, 0) + "</td><td>" + pc(a.fed_addon_pct_of_sold) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function recentAuctionsHtml(D) {
    return "<table class=\"ws-table\">" + head(["Auction", "Issue", "Security", "Sold", "Indirect", "Direct", "Dealers", "Fed add-on"]) + "<tbody>" +
      (D.recent_auctions || []).map(function (a) {
        return '<tr><td class="l">' + esc(a.auction_date) + "</td><td>" + esc(a.issue_date) + '</td><td class="l">' + esc(a.term + " " + a.class) + "</td><td>" + bn(a.sold_bn) + "</td><td>" + pc(a.indirect_pct) + "</td><td>" + pc(a.direct_pct) +
          "</td><td>" + pc(a.dealers_pct) + "</td><td>" + bn(a.fed_addon_bn, 2) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function icHtml(D) {
    var ic = D.investor_class || {};
    if (!ic.available) return '<p class="ws-note">' + esc(ic.note || "Treasury's investor class workbooks were not read on this run.") + "</p>";
    var classes = ic.classes || [], W = ic.windows || {}, out = [];
    var order = classes.slice().sort(function (a, b) { var x = (W.all.last_year || {})[a.key], y = (W.all.last_year || {})[b.key]; return ((y && y.share_pct) || 0) - ((x && x.share_pct) || 0); });
    out.push("<div class=\"ws-scroll\"><table class=\"ws-table\">" + head(["Investor class", "All auctions, last 12 months", "Year before", "Bills", "Notes and bonds", "Notes and bonds, year before", "Amount, last 12 months"]) + "<tbody>" +
      '<tr class="ic-pin"><td class="l"><b>Total issued</b></td><td>' + bn(W.all.issued_bn, 0) + " · " + esc(W.all.auctions) + " auctions</td><td>–</td><td>" + bn(W.bills.issued_bn, 0) + "</td><td>" + bn(W.coupons.issued_bn, 0) + "</td><td>–</td><td>–</td></tr>" +
      order.map(function (c) {
        function cell(w, y) { var x = ((W[w] || {})[y] || {})[c.key]; return x ? pc(x.share_pct) : "–"; }
        var now = (W.coupons.last_year || {})[c.key], was = (W.coupons.prior_year || {})[c.key], d = now && was ? now.share_pct - was.share_pct : null;
        return '<tr><td class="l">' + esc(c.name) + "</td><td><b>" + cell("all", "last_year") + "</b></td><td>" + cell("all", "prior_year") + "</td><td>" + cell("bills", "last_year") + '</td><td><b>' + cell("coupons", "last_year") +
          '</b></td><td>' + cell("coupons", "prior_year") + (isNum(d) ? ' <span class="' + tone(d) + '">(' + sgn(d) + fix(d, 1) + ")</span>" : "") + "</td><td>" + bn(((W.all.last_year || {})[c.key] || {}).bn, 0) + "</td></tr>";
      }).join("") + "</tbody></table></div>");
    out.push('<p class="ws-fine">' + esc(ic.note || "") + " Largest buyers first. " + esc(ic.auctions) + " auctions since " + esc(ic.first_issue) + "; newest issue " + esc(ic.as_of) + ".</p>");
    out.push('<h3 class="ws-h4 ic-gap">Newest note and bond auctions, share of each issue</h3><div class="ws-scroll"><table class="ws-table">' +
      head(["Issue", "Security", "Issued"].concat(order.map(function (c) { return c.name; }))) + "<tbody>" +
      (ic.recent_coupons || []).map(function (r) {
        return '<tr><td class="l">' + esc(r.issue) + '</td><td class="l">' + esc(r.term) + "</td><td>" + bn(r.total_bn, 1) + "</td>" + order.map(function (c) { return "<td>" + pc(r[c.key]) + "</td>"; }).join("") + "</tr>";
      }).join("") + "</tbody></table></div>");
    return out.join("");
  }
  function repoHtml(D) {
    var rp = D.repo || {};
    if (!rp.available) return '<p class="ws-note">DTCC\'s GCF Repo Index was not read on this run.</p>';
    var out = ['<p class="ws-note">Treasury GCF ' + rate(rp.tsy_rate) + " on " + esc(rp.date) + " ($" + fix(rp.tsy_volume_bn, 1) + "bn), mortgage-collateral GCF " + rate(rp.mbs_rate) + " ($" + fix(rp.mbs_volume_bn, 1) +
      "bn). 20-day averages: Treasury GCF " + rate(rp.tsy_rate_20d_avg) + ", gap to TGCR " + bp(rp.tsy_vs_tgcr_20d_avg_bp) + ", volume $" + fix(rp.tsy_volume_20d_avg_bn, 1) + "bn" +
      (isNum(rp.spread_percentile) ? "; the latest gap ranks at the " + fix(rp.spread_percentile, 0) + "th percentile of the " + esc(rp.days_banked) + " days banked" : "") + ".</p>"];
    out.push('<div class="ws-scroll"><table class="ws-table">' + head(["Day", "Treasury GCF", "Volume", "TGCR", "SOFR", "GCF vs TGCR", "Mortgage GCF", "Mortgage vs Treasury"]) + "<tbody>" +
      (D.repo_days || []).map(function (d, i) {
        return '<tr class="' + (i === 0 ? "ic-pin" : "") + '"><td class="l">' + esc(d.date) + "</td><td><b>" + rate(d.tsy_rate) + "</b></td><td>" + (isNum(d.tsy_par) ? "$" + fix(d.tsy_par / 1e9, 1) + "bn" : "–") + "</td><td>" + rate(d.tgcr) + "</td><td>" + rate(d.sofr) +
          '</td><td class="' + (isNum(d.tsy_vs_tgcr_bp) && d.tsy_vs_tgcr_bp >= 5 ? "ic-down" : "") + '">' + bp(d.tsy_vs_tgcr_bp) + "</td><td>" + rate(d.mbs_rate) + "</td><td>" + bp(d.mbs_vs_tsy_bp) + "</td></tr>";
      }).join("") + "</tbody></table></div>");
    out.push('<p class="ws-fine">TGCR and SOFR for a day are published the next morning, so the newest day can show GCF alone. A gap of 5 basis points or more is shaded: dealers are paying up to finance Treasuries.</p>');
    return out.join("");
  }
  function readHtml(D) {
    return '<ul class="ws-rules">' + (D.how_to_read || []).map(function (t) { return "<li>" + esc(t) + "</li>"; }).join("") + "</ul>" +
      '<ul class="ws-rules ic-gap">' + (D.sources || []).map(function (s) { return '<li><a href="' + esc(s.link) + '" rel="noopener" target="_blank">' + esc(s.name) + "</a></li>"; }).join("") + "</ul>" +
      '<p class="ws-fine">Related desks: <a href="/auctions.html">auctions</a> · <a href="/repo.html">repo market</a> · <a href="/securities-held-outright.html">Fed securities held outright</a>.</p>' +
      ((D.missing || []).length ? '<p class="ws-fine ws-warn">Missing on this run: ' + esc(D.missing.join("; ")) + "</p>" : "");
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, span = "10";
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    var specs = {
      hold: { title: "Fed Treasury holdings ($bn)", series: [["treasury", "All Treasuries"], ["notesbonds", "Notes and bonds"], ["bills", "Bills"]], digits: 0, src: "history" },
      buy: { title: "Fed buying by month ($bn)", series: [["bill_purchases", "Bill purchases"], ["coupon_purchases", "Note and bond purchases"], ["auction_addons", "Added at auctions"], ["change", "Change in holdings"]], zero: true, digits: 1, src: "history" },
      gcf: { title: "Overnight GCF repo rates, monthly average (%)", series: [["gcf_tsy", "Treasury collateral"], ["gcf_mbs", "Mortgage collateral"]], digits: 2, src: "history" },
      gap: { title: "Treasury GCF minus TGCR, monthly average (bp)", series: [["gcf_spread", "Gap to TGCR"]], zero: true, digits: 1, src: "history" },
      auc: { title: "Who takes note and bond auctions", series: [["indirect_pct", "Indirect bidders"], ["direct_pct", "Direct bidders"], ["dealers_pct", "Primary dealers"]], unit: "pc", digits: 1, src: "auction_share_history" },
      ic: { title: "Notes and bonds by investor class", series: [["investment_funds", "Investment funds"], ["foreign", "Foreign and international"], ["dealers", "Dealers and brokers"], ["fed", "Federal Reserve"]], unit: "pc", digits: 1, src: "ic" }
    };
    function rowsFor(id) { var s = specs[id].src; return s === "ic" ? (((D.investor_class || {}).history || {}).coupons || []) : (D[s] || []); }
    function charts() {
      if (!MC || !D) return;
      Object.keys(specs).forEach(function (id) {
        var el = $("tb-chart-" + id);
        if (el) el.innerHTML = MC.lineSvg(id, rowsFor(id), specs[id], span, Math.floor(el.clientWidth || 640), null) || '<p class="ws-note">Not in this reading.</p>';
      });
    }
    function draw() {
      $("tb-status").innerHTML = statusHtml(D);
      if (!D || !D.fed) return;
      $("tb-tiles").innerHTML = tilesHtml(D);
      $("tb-weekly").innerHTML = weeklyHtml(D);
      $("tb-ops").innerHTML = opsHtml(D);
      $("tb-buyers").innerHTML = buyersHtml(D);
      $("tb-recent").innerHTML = recentAuctionsHtml(D);
      $("tb-ic").innerHTML = icHtml(D);
      $("tb-repo").innerHTML = repoHtml(D);
      $("tb-read").innerHTML = readHtml(D);
      charts();
    }
    if (MC) {
      MC.style(doc);
      MC.wire(win, function (id) { return D ? MC.chartData(rowsFor(id), specs[id], span) : null; }, function (s) { span = s; charts(); });
    }
    var again = null;
    win.addEventListener("resize", function () { if (!D) return; win.clearTimeout(again); again = win.setTimeout(charts, 150); });
    return get(KEY).then(function (d) { D = d; draw(); return d; }).catch(function (e) {
      $("tb-status").innerHTML = "<b>The reading could not be read</b> (" + esc(e && e.message) + "). The engine writes it once a day.";
    });
  }

  return { KEY: KEY, statusHtml: statusHtml, tilesHtml: tilesHtml, weeklyHtml: weeklyHtml, opsHtml: opsHtml, buyersHtml: buyersHtml,
    recentAuctionsHtml: recentAuctionsHtml, icHtml: icHtml, repoHtml: repoHtml, readHtml: readHtml, mount: mount };
});
