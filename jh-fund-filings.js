/* jh-fund-filings.js - the Fund filings page: what the SEC's money-fund and fund-portfolio filings show.
 *
 * Reads data/sec-money-funds.json (Form N-MFP: every money market fund's month-end portfolio) and
 * data/sec-fund-holdings.json (Form N-PORT: every registered fund's quarter-end portfolio, credit swaps, lent shares),
 * both written by justhodl-sec-datasets, and data/fund-owners.json (justhodl-fund-owners: money in and out of funds).
 * Draws with jh-month-charts.js. It sends nothing anywhere.
 */
(function () {
  "use strict";
  var MC = window.JHMonthCharts, $ = function (id) { return document.getElementById(id); };
  var MM = null, FH = null, FO = null, MROWS = [], QROWS = [], span = "all";
  function esc(s) { return MC.esc(s); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function usd(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "−$" : "$";
    return a >= 1e12 ? s + (a / 1e12).toFixed(2) + "T" : a >= 1e9 ? s + (a / 1e9).toFixed(1) + "B" : a >= 1e6 ? s + (a / 1e6).toFixed(1) + "M" : s + Math.round(a).toLocaleString("en-US");
  }
  function int(v) { return isNum(v) ? Math.round(v).toLocaleString("en-US") : "–"; }
  function pc(v, d) { return isNum(v) ? (v * 100).toFixed(d == null ? 1 : d) + "%" : "–"; }
  function chg(v) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(1) + "%" : "–"; }
  function get(url) { return fetch(url + (url.indexOf("?") < 0 ? "?" : "&") + "exact=1&nogen=1", { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error(url + " " + r.status); return r.json(); }); }
  function card(label, val, sub) { return '<div class="ff-card"><div class="ff-l">' + esc(label) + '</div><div class="ff-v">' + val + '</div><div class="ff-s">' + esc(sub || "") + "</div></div>"; }
  function table(head, rows, cls) {
    if (!rows.length) return '<p class="mc-note">None in this reading.</p>';
    return '<table class="ff-t' + (cls ? " " + cls : "") + '"><thead><tr>' + head.map(function (h) { return "<th>" + esc(h) + "</th>"; }).join("") + "</tr></thead><tbody>" +
      rows.map(function (r) { return "<tr>" + r.map(function (c) { return "<td>" + c + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody></table>";
  }
  function credit(src, eng) {
    return '<p class="mc-credit">Source: ' + esc(src.name || "SEC") + (src.url ? ' · <a href="' + esc(src.url) + '" rel="noopener">sec.gov</a>' : "") + " · file " + esc(src.file || "") + " · " + esc(eng) + "</p>";
  }
  function yearBefore(by, m) { return by[(Number(m.slice(0, 4)) - 1) + m.slice(4)]; }

  // ---------------------------------------------------------------- money funds (N-MFP)
  function govOf(t) { var g = 0; Object.keys(t || {}).forEach(function (k) { if (/gov|treasury/i.test(k)) g += t[k] || 0; }); return g; }
  function primeOf(t) { var g = 0; Object.keys(t || {}).forEach(function (k) { if (/prime/i.test(k)) g += t[k] || 0; }); return g; }
  function mmRows(d) {
    var out = (d.history || []).slice().sort(function (a, b) { return a.month < b.month ? -1 : 1; }).map(function (h) {
      var bt = h.by_type || {}, tot = h.net_assets_ex_feeders || h.net_assets, gov = govOf(bt), prime = primeOf(bt);
      return { m: h.month, total: tot / 1e9, gov: gov / 1e9, prime: prime / 1e9, other: Math.max(0, tot - gov - prime) / 1e9,
        repo: (h.repo || 0) / 1e9, repo_fed: (h.repo_fed || 0) / 1e9, ficc: (h.repo_via_ficc || 0) / 1e9, unsecured: (h.unsecured || 0) / 1e9,
        gov_share: tot ? 100 * gov / tot : null, net_flow: isNum(h.net_flow) ? h.net_flow / 1e9 : null, funds: h.funds, top_repo: h.top_repo || [] };
    });
    var by = {}; out.forEach(function (r) { by[r.m] = r; });
    out.forEach(function (r) {
      var p = yearBefore(by, r.m);
      r.total_yoy = p && p.total ? 100 * (r.total - p.total) / p.total : null;
      r.gov_yoy = p && p.gov ? 100 * (r.gov - p.gov) / p.gov : null;
      r.prime_yoy = p && p.prime ? 100 * (r.prime - p.prime) / p.prime : null;
    });
    return out;
  }
  // the charts draw only the unbroken run of months up to the newest; months read out of order wait in the table
  function unbroken(rows) {
    function idx(m) { return Number(m.slice(0, 4)) * 12 + Number(m.slice(5, 7)); }
    var start = 0;
    for (var i = 1; i < rows.length; i++) if (idx(rows[i].m) - idx(rows[i - 1].m) > 3) start = i;
    return rows.slice(start);
  }
  function bAxis(v) { return Math.abs(v) >= 1000 ? "$" + (v / 1000).toFixed(1) + "T" : "$" + v.toFixed(0) + "B"; }
  function bVal(v) { return usd(v * 1e9); }
  var MMCH = {
    assets: { title: "Money market fund assets by kind", unit: "n", digits: 0, zero: true, series: [["total", "All funds"], ["gov", "Government and Treasury"], ["prime", "Prime"], ["other", "Tax-exempt and other"]], value: bVal, axis: bAxis,
      note: "Net assets of every US money market fund at month-end, feeder funds taken out so money is not counted twice. Government funds hold Treasury bills, agency debt and repo; prime funds also lend to banks and companies." },
    yoy: { title: "Year change in money fund assets", unit: "%", digits: 1, zero: true, series: [["total_yoy", "All funds"], ["gov_yoy", "Government"], ["prime_yoy", "Prime"]],
      note: "Each month against the same month a year before. Fast growth in government funds is cash leaving banks and riskier assets for safety." },
    funding: { title: "What money funds lend: repo and bank paper", unit: "n", digits: 0, zero: true, series: [["repo", "Repo (loans against bonds)"], ["ficc", "Repo cleared through FICC"], ["repo_fed", "Repo with the Federal Reserve"], ["unsecured", "Bank and company paper, CDs, deposits"]], value: bVal, axis: bAxis,
      note: "Repo lent to dealers and the Federal Reserve's reverse repo facility, against unsecured lending to banks. Money moving from the Fed's facility to dealers means private demand for cash is rising." },
    gshare: { title: "Government funds' share of all money fund assets", unit: "pc", digits: 1, series: [["gov_share", "Government and Treasury share"]],
      note: "Since the 2016 reform most money sits in government funds. A rising share means investors want the safest cash." }
  };
  function mmHead() {
    var m = MM.month || {}, last = MROWS[MROWS.length - 1] || {}, bt = m.by_type || [];
    var gov = bt.filter(function (x) { return /gov|treasury/i.test(x.type); })[0] || {}, prime = bt.filter(function (x) { return /prime/i.test(x.type); })[0] || {};
    var flows = (m.flows && m.flows.days) || [], net = flows.reduce(function (s, r) { return s + (r[3] || 0); }, 0);
    $("ff-mm-cards").innerHTML =
      card("Money fund assets, " + MC.monthName(m.month || last.m || ""), usd(m.net_assets_ex_feeders || m.net_assets), int(m.funds) + " funds · year change " + chg(last.total_yoy)) +
      card("Government funds", usd(gov.net_assets), "7-day yield " + pc(gov.gross_yield_7d, 2) + " · weekly liquid " + pc(gov.weekly_liquid_pct, 0)) +
      card("Prime funds", usd(prime.net_assets), "7-day yield " + pc(prime.gross_yield_7d, 2) + " · weekly liquid " + pc(prime.weekly_liquid_pct, 0)) +
      card("Repo lent", usd((m.repo || {}).total), "with the Fed " + usd((m.repo || {}).federal_reserve) + " · via FICC " + usd((m.repo || {}).via_ficc)) +
      card("Money in and out, " + flows.length + " days", usd(net), "subscriptions less redemptions reported daily");
    $("ff-mm-status").textContent = MROWS.length + " months read" + (MROWS.length ? " (" + MC.monthName(MROWS[0].m) + " to " + MC.monthName(MROWS[MROWS.length - 1].m) + ")" : "") +
      ". " + (MM.history_note || "") + " Data sets from SEC Form N-MFP, posted about five weeks after month-end.";
  }
  function mmTables() {
    var m = MM.month || {};
    $("ff-mm-types").innerHTML = table(["Kind", "Funds", "Net assets", "7-day gross yield", "Average maturity (days)", "Average life (days)", "Daily liquid", "Weekly liquid"],
      (m.by_type || []).map(function (x) { return [esc(x.type), int(x.funds), usd(x.net_assets), pc(x.gross_yield_7d, 2), isNum(x.wam_days) ? x.wam_days.toFixed(0) : "–", isNum(x.wal_days) ? x.wal_days.toFixed(0) : "–", pc(x.daily_liquid_pct, 0), pc(x.weekly_liquid_pct, 0)]; }));
    var tot = (m.holdings || []).reduce(function (s, x) { return s + (x.value || 0); }, 0);
    $("ff-mm-hold").innerHTML = table(["What they hold", "Lines", "Value", "Share"], (m.holdings || []).map(function (x) { return [esc(x.category), int(x.rows), usd(x.value), tot ? pc(x.value / tot) : "–"]; }));
    var rp = m.repo || {};
    $("ff-mm-repo").innerHTML = table(["Repo counterparty", "Cleared via", "Lent", "Funds"], (rp.counterparties || []).slice(0, 25).map(function (c) { return [esc(c[0]), esc(c[1] || "–"), usd(c[2]), int(c[3])]; })) +
      '<p class="mc-fine">' + int(rp.n_counterparties) + " counterparties. Triparty " + usd(rp.triparty) + ", cleared " + usd(rp.cleared) + ", Treasury collateral " + usd(rp.treasury) + ", agency " + usd(rp.agency) + ", other " + usd(rp.other) + ".</p>";
    var un = m.unsecured || {};
    $("ff-mm-banks").innerHTML = table(["Bank or issuer", "Total", "CDs", "Commercial paper", "Time deposits", "Funds"], (un.issuers || []).slice(0, 25).map(function (b) { return [esc(b[0]), usd(b[1]), usd(b[2]), usd(b[3]), usd(b[4]), int(b[5])]; })) +
      '<p class="mc-fine">' + int(un.n_issuers) + " issuers, " + usd(un.total) + " in all. Which banks borrow most from money funds, and how.</p>";
    var days = ((m.flows || {}).days || []).slice().reverse();
    $("ff-mm-flows").innerHTML = table(["Day", "Money in", "Money out", "Net"], days.map(function (r) { return [esc(r[0]), usd(r[1]), usd(r[2]), '<span class="' + (r[3] >= 0 ? "ff-up" : "ff-dn") + '">' + usd(r[3]) + "</span>"]; }));
    var hist = MROWS.slice().reverse();
    $("ff-mm-months").innerHTML = table(["Month", "Funds", "Assets", "Government", "Prime", "Year change", "Repo", "Fed repo", "Bank paper", "Largest repo counterparty"],
      hist.map(function (r) { var t = r.top_repo[0]; return [esc(MC.monthName(r.m)), int(r.funds), bVal(r.total), bVal(r.gov), bVal(r.prime), chg(r.total_yoy), bVal(r.repo), bVal(r.repo_fed), bVal(r.unsecured), t ? esc(t[0]) + " " + usd(t[2]) : "–"]; }));
  }

  // ---------------------------------------------------------------- fund portfolios (N-PORT)
  function qRows(d) {
    return (d.history || []).slice().sort(function (a, b) { return a.as_of < b.as_of ? -1 : 1; }).map(function (h, i, arr) {
      var p = arr[i - 4] && arr[i - 4].as_of.slice(5, 7) === h.as_of.slice(5, 7) ? arr[i - 4] : null;
      return { m: h.as_of.slice(0, 7), na: h.net_assets / 1e12, stock: (h.stock_held || 0) / 1e12, loan_pct: h.stock_held ? 100 * h.stock_on_loan / h.stock_held : null,
        cds: (h.cds_notional_usd || 0) / 1e9, cds_names: h.cds_names, def: h.flag_default, funds: h.funds, secs: h.securities, rows: h.holding_rows, on_loan: h.stock_on_loan,
        na_yoy: p && p.net_assets ? 100 * (h.net_assets - p.net_assets) / p.net_assets : null, stock_yoy: p && p.stock_held ? 100 * (h.stock_held - p.stock_held) / p.stock_held : null };
    });
  }
  function tAxis(v) { return "$" + v.toFixed(1) + "T"; }
  var QCH = {
    assets: { title: "Registered fund assets and the stocks they hold", unit: "n", digits: 1, zero: true, series: [["na", "All fund net assets"], ["stock", "Stocks held"]], value: function (v) { return usd(v * 1e12); }, axis: tAxis,
      note: "Every mutual fund, ETF and closed-end fund that files Form N-PORT, at each quarter-end month." },
    yoy: { title: "Year change in fund assets", unit: "%", digits: 1, zero: true, series: [["na_yoy", "Net assets"], ["stock_yoy", "Stocks held"]], note: "Each quarter against the same quarter a year before." },
    loan: { title: "Share of funds' stocks lent out", unit: "pc", digits: 2, zero: true, series: [["loan_pct", "Lent out ÷ held"]],
      note: "Funds lend shares to short sellers through their custodians. More lent out means more shares borrowed to sell short." },
    cds: { title: "Credit swaps held by funds (notional)", unit: "n", digits: 0, zero: true, series: [["cds", "Notional"]], value: bVal, axis: bAxis,
      note: "Credit default swaps on companies, countries and indices that funds reported. Selling protection is taking on credit risk." }
  };
  function fhHead() {
    var s = FH.summary || {}, c = (FH.cds || {}).totals || {}, l = (FH.stock_loan || {}).totals || {};
    $("ff-np-cards").innerHTML =
      card("Fund assets, as of " + esc(s.as_of || ""), usd(s.net_assets), int(s.funds) + " funds · " + int(s.holding_rows) + " holdings") +
      card("Stocks held by funds", usd(l.held), int(l.stocks_listed) + " stocks over $25M") +
      card("Lent out to short sellers", usd(l.on_loan), l.held ? pc(l.on_loan / l.held, 2) + " of stocks held" : "") +
      card("Credit swaps", usd(c.notional_usd), int(c.positions) + " positions · " + int(c.reference_names) + " names · " + int(c.indices) + " indices");
    $("ff-np-status").textContent = QROWS.length + " quarters (" + (QROWS[0] ? QROWS[0].m : "–") + " to " + (QROWS.length ? QROWS[QROWS.length - 1].m : "–") + "). " + ((FH.source || {}).note || "");
  }
  function fhTables() {
    var s = FH.summary || {}, cl = s.classes || [], tot = cl.reduce(function (a, x) { return a + (x.value || 0); }, 0);
    $("ff-np-classes").innerHTML = table(["Asset class", "Lines", "Value", "Share", "Hard to value (level 3)"], cl.map(function (x) { return [esc(x.name), int(x.rows), usd(x.value), tot ? pc(x.value / tot) : "–", usd(x.level3_value)]; })) +
      '<p class="mc-fine">Level 3 means the fund valued the holding with its own model because no market price exists, most of all in loans and private credit.</p>';
    var fl = s.flows_by_month || {};
    $("ff-np-flows").innerHTML = table(["Month", "Funds", "Sold to investors", "Reinvested", "Redeemed", "Net"], Object.keys(fl).sort().reverse().map(function (k) { var x = fl[k]; return [esc(MC.monthName(k)), int(x.funds), usd(x.sales), usd(x.reinvested), usd(x.redemptions), '<span class="' + (x.net >= 0 ? "ff-up" : "ff-dn") + '">' + usd(x.net) + "</span>"]; }));
    var L = FH.stock_loan || {};
    function loanRows(list) { return (list || []).map(function (r) { return [r[0] ? "<b>" + esc(r[0]) + "</b>" : "–", esc(r[1]), esc(r[2] || ""), usd(r[3]), usd(r[5]), isNum(r[6]) ? r[6].toFixed(2) + "%" : "–", int(r[7]), int(r[8])]; }); }
    var lh = ["Ticker", "Company", "Country", "Funds hold", "Lent out", "Share lent", "Funds holding", "Funds lending"];
    $("ff-np-lent").innerHTML = table(lh, loanRows(L.most_lent)) + '<p class="mc-fine">' + esc(L.most_lent_rule || "") + ". " + esc(L.reading || "") + "</p>";
    $("ff-np-largest").innerHTML = table(lh, loanRows(L.largest));
    var C = FH.cds || {};
    function cdsRows(list) { return (list || []).map(function (r) { return [esc(r[0]), int(r[1]), int(r[2]), usd(r[3]), usd(r[4]), '<span class="' + (r[6] >= 0 ? "ff-dn" : "ff-up") + '">' + usd(r[6]) + "</span>", esc(r[8] || "")]; }); }
    var ch = ["Reference", "Positions", "Funds", "Protection sold", "Protection bought", "Net sold", "Usual end year"];
    $("ff-np-cds-idx").innerHTML = table(ch, cdsRows(C.indices));
    $("ff-np-cds-names").innerHTML = table(ch, cdsRows(C.names)) + '<p class="mc-fine">' + esc(C.reading || "") + "</p>";
    $("ff-np-cds-cp").innerHTML = table(["Counterparty", "Swaps"], (C.counterparties || []).map(function (r) { return [esc(r[0]), int(r[1])]; }));
    $("ff-np-quarters").innerHTML = table(["Quarter", "Funds", "Net assets", "Year change", "Stocks held", "Lent out", "Share lent", "Credit swaps", "Swap names", "Holdings flagged in default"],
      QROWS.slice().reverse().map(function (r) { return [esc(r.m), int(r.funds), usd(r.na * 1e12), chg(r.na_yoy), usd(r.stock * 1e12), usd(r.on_loan), isNum(r.loan_pct) ? r.loan_pct.toFixed(2) + "%" : "–", bVal(r.cds), int(r.cds_names), int(r.def)]; }));
  }

  // ---------------------------------------------------------------- money in and out of funds (fund-owners)
  function foBlock() {
    if (!FO) { $("ff-fo").innerHTML = '<p class="mc-note">The fund flow reading is not available right now.</p>'; return; }
    var t = FO.totals || {};
    var kinds = (FO.by_kind || []).map(function (x) { return [esc(x.name), int(x.funds), usd(x.net), usd(x.sales), usd(x.redeem), '<span class="' + (x.flow >= 0 ? "ff-up" : "ff-dn") + '">' + usd(x.flow) + "</span>"]; });
    function fundRows(list) { return (list || []).slice(0, 15).map(function (x) { return [esc(x.name), esc(x.family || ""), x.etf ? "ETF" : "Fund", esc(x.kind || ""), usd(x.net), '<span class="' + (x.flow >= 0 ? "ff-up" : "ff-dn") + '">' + usd(x.flow) + "</span>"]; }); }
    $("ff-fo").innerHTML = '<div class="ff-cards">' + card("Money into funds", usd(t.sales), "sold to investors over the quarter") + card("Money out", usd(t.redeem), "redeemed") + card("Net", usd(t.flow), int(t.funds) + " funds") + "</div>" +
      "<h4>By kind of fund</h4>" + table(["Kind", "Funds", "Net assets", "In", "Out", "Net"], kinds) +
      '<div class="ff-two"><div><h4>Largest inflows</h4>' + table(["Fund", "Family", "Type", "Kind", "Assets", "Net flow"], fundRows(FO.funds_in)) + "</div><div><h4>Largest outflows</h4>" + table(["Fund", "Family", "Type", "Kind", "Assets", "Net flow"], fundRows(FO.funds_out)) + "</div></div>" +
      '<p class="mc-fine">Which funds own each stock, and what they bought and sold: <a href="/institutional-money.html">Institutional money</a>. Source: SEC Form N-PORT · justhodl-fund-owners ' + esc(FO.version || "") + " · " + esc(String(FO.generated_at || "").slice(0, 10)) + "</p>";
  }

  function charts() {
    [["ff-mm-", MMCH, unbroken(MROWS), MM], ["ff-np-", QCH, QROWS, FH]].forEach(function (g) {
      Object.keys(g[1]).forEach(function (id) {
        var el = $(g[0] + "c-" + id); if (!el || !g[3]) return;
        var svg = MC.lineSvg(g[0] + id, g[2], g[1][id], span, Math.floor(el.clientWidth || 640));
        el.innerHTML = (svg || '<p class="mc-note">Not enough points yet.</p>') + '<p class="mc-fine">' + esc(g[1][id].note) + "</p>" + credit(g[3].source || {}, "justhodl-sec-datasets " + (g[3].version || ""));
      });
    });
  }
  function spans() {
    var first = [MROWS[0], QROWS[0]].filter(Boolean).map(function (r) { return r.m; }).sort()[0];
    $("ff-spans").innerHTML = MC.spansHtml([["3", "3 years"], ["5", "5 years"], ["all", first ? "Since " + first.slice(0, 4) : "All"]], span);
  }
  function dataFor(id) {
    var g = id.indexOf("ff-mm-") === 0 ? [MMCH, MROWS] : id.indexOf("ff-np-") === 0 ? [QCH, QROWS] : null, k = id.slice(6);
    return g && g[0][k] ? MC.chartData(g[0] === MMCH ? unbroken(g[1]) : g[1], g[0][k], span) : null;
  }
  function init() {
    if (!MC) return;
    MC.style(document);
    MC.wire(window, dataFor, function (s) { span = s; spans(); charts(); });
    Promise.all([get("/data/sec-money-funds.json").catch(function () { return null; }), get("/data/sec-fund-holdings.json").catch(function () { return null; }), get("/data/fund-owners.json").catch(function () { return null; })]).then(function (r) {
      MM = r[0]; FH = r[1]; FO = r[2];
      if (MM) { MROWS = mmRows(MM); mmHead(); mmTables(); } else $("ff-mm-status").textContent = "The money fund reading is not available right now.";
      if (FH) { QROWS = qRows(FH); fhHead(); fhTables(); } else $("ff-np-status").textContent = "The fund portfolio reading is not available right now.";
      foBlock(); spans(); charts();
      var t; window.addEventListener("resize", function () { clearTimeout(t); t = setTimeout(charts, 200); });
    });
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init); else init();
})();
