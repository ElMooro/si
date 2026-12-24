/* jh-proven-buybacks.js 1.0.0 (2026-12-24) - the one stock rule that holds after costs on S&P 500 members as they were.
 * Picking models 1.3.0 judge every stock model on members of each month, companies that later left included, with
 * statements as first reported (Khalid's Sharadar bank, from 1997). Net share issuance (companies shrinking their
 * share count, Pontiff and Woodgate 2008) holds after trading costs since 2011. This block puts its record and today's
 * leaders on the buyback desk (buybacks.html):
 *   data/pick-models.json          the model's record (record.strict: after costs, the luck bar) and the test source
 *   data/pick-models/stocks.json   today's S&P 500 members with each model's rank (p.nsi) and value (v.nsi = minus the
 *                                  yearly log change of diluted shares; positive = fewer shares)
 * Today's ranks come from the asset picker's FMP bank; only the record comes from the Sharadar test. No new engine. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHProvenBuybacks = factory();
}(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var DOC = "/data/pick-models.json", STOCKS = "/data/pick-models/stocks.json";
  var TOP = 0.8;          // the model holds the top fifth
  var SHOW = 20;

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pct(x, d) { return x == null || !isFinite(x) ? "–" : (x * 100).toFixed(d == null ? 1 : d) + "%"; }

  function model(doc) {
    return ((doc && doc.models) || []).filter(function (m) { return m && m.id === "nsi"; })[0] || null;
  }

  /* minus the yearly log change -> the plain change in shares on a year (negative = fewer shares) */
  function shareChange(v) { return v == null || !isFinite(v) ? null : Math.exp(-v) - 1; }

  function leaders(stocks) {
    var rows = ((stocks && stocks.rows) || []).filter(function (r) { return r && r.p && r.p.nsi != null && r.p.nsi >= TOP * 100; });
    rows.sort(function (a, b) { return (b.p.nsi - a.p.nsi) || ((b.v && b.v.nsi || 0) - (a.v && a.v.nsi || 0)); });
    return rows;
  }

  function recordHtml(doc) {
    var m = model(doc);
    if (!m) return "<p class='pb-note'>The picking models have not published the share count record yet.</p>";
    var rec = m.record || {}, st = rec.strict || {}, late = st.late || {}, src = (doc && doc.test_source) || {};
    var label = st.verdict === "pass" ? "Passes the strict test" : st.verdict === "after_costs" ? "Holds after costs" :
      st.verdict === "weak" ? "Weak after costs" : "Does not hold after costs";
    var h = "<div class='pb-tiles'>";
    h += "<div class='pb-tile'><b>" + esc(label) + "</b><span>the risk officer's bar</span></div>";
    h += "<div class='pb-tile'><b>" + pct(late.net_ann) + " vs " + pct(late.base_ann) + "</b><span>a year after costs since 2011, top fifth vs every member</span></div>";
    h += "<div class='pb-tile'><b>" + pct(late.net_worst) + " vs " + pct(late.base_worst) + "</b><span>worst fall since 2011</span></div>";
    h += "</div>";
    if (st.words) h += "<p class='pb-note'>" + esc(st.words) + "</p>";
    if (src.text) h += "<p class='pb-note' data-pb-src='" + esc(src.source || "") + "'>" + esc(src.text) + "</p>";
    return h;
  }

  function tableHtml(doc, stocks, all) {
    var m = model(doc), rows = leaders(stocks), late = ((m && m.record && m.record.strict) || {}).late || {};
    var h = "<table class='pb-tbl'><thead><tr><th>Company</th><th>Sector</th><th class='num'>Shares on a year</th><th class='num'>Rank of 100</th></tr></thead><tbody>";
    h += "<tr class='pb-bench' data-pb-t='SP500'><td>S&amp;P 500 (every member, equal parts)</td><td>All</td><td class='num'>–</td><td class='num'>" +
      (late.base_ann == null ? "–" : pct(late.base_ann) + " a year") + "</td></tr>";
    (all ? rows : rows.slice(0, SHOW)).forEach(function (r) {
      var c = shareChange(r.v && r.v.nsi);
      h += "<tr data-pb-t='" + esc(r.t) + "'><td><b>" + esc(r.t) + "</b> " + esc(r.name || "") + "</td><td>" + esc(r.sector || "") +
        "</td><td class='num'>" + (c == null ? "–" : (c > 0 ? "+" : "") + pct(c)) + "</td><td class='num'>" + Math.round(r.p.nsi) + "</td></tr>";
    });
    h += "</tbody></table>";
    if (!all && rows.length > SHOW) h += "<button type='button' class='pb-more' data-pb-more='1'>Show all " + rows.length + "</button>";
    return h;
  }

  function headline(doc, stocks) {
    var n = leaders(stocks).length, as = (stocks && stocks.as_of) || (doc && doc.as_of) || "";
    return n + " S&P 500 members are in the top fifth for shrinking their share count" + (as ? " (closes of " + as + ")" : "") +
      ". The rule holds them in equal parts and changes the list once a month.";
  }

  var CSS = ".pb{margin:18px 0;padding:14px;border:1px solid #2a2f3a;border-radius:8px;background:#05070a}.pb h2{margin:0 0 6px;font-size:18px}" +
    ".pb-tiles{display:flex;flex-wrap:wrap;gap:10px;margin:10px 0}.pb-tile{flex:1 1 180px;padding:10px;border:1px solid #2a2f3a;border-radius:6px}" +
    ".pb-tile b{display:block;font-size:16px;color:#39ff14}.pb-tile span{font-size:12px;color:#9aa4b2}.pb-note{font-size:12px;color:#9aa4b2;margin:6px 0}" +
    ".pb-scroll{overflow-x:auto}.pb-tbl{border-collapse:collapse;width:100%;font-size:13px}.pb-tbl th,.pb-tbl td{padding:5px 8px;border-bottom:1px solid #1c212b;text-align:left;white-space:nowrap}" +
    ".pb-tbl .num{text-align:right}.pb-bench td{color:#ffd166;font-weight:600}.pb-more{margin-top:8px;background:#11151c;color:#e6edf3;border:1px solid #2a2f3a;border-radius:6px;padding:6px 10px;cursor:pointer}";

  function mount(win) {
    var d = win.document, host = d.getElementById("pb");
    if (!host) return;
    if (!d.getElementById("pb-css")) { var st = d.createElement("style"); st.id = "pb-css"; st.textContent = CSS; d.head.appendChild(st); }
    function get(u) { return win.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    Promise.all([get(DOC), get(STOCKS)]).then(function (x) {
      var doc = x[0], stocks = x[1], all = false;
      d.getElementById("pb-read").textContent = headline(doc, stocks);
      d.getElementById("pb-record").innerHTML = recordHtml(doc);
      var t = d.getElementById("pb-list");
      function draw() { t.innerHTML = tableHtml(doc, stocks, all); }
      draw();
      t.addEventListener("click", function (e) { if (e.target && e.target.getAttribute("data-pb-more")) { all = true; draw(); } });
      d.body.setAttribute("data-pb-ready", "1");
    }).catch(function (e) {
      d.getElementById("pb-read").textContent = "The share count record could not be read just now (" + e.message + ").";
      d.body.setAttribute("data-pb-ready", "error");
    });
  }

  return { VERSION: "1.0.0", TOP: TOP, model: model, leaders: leaders, shareChange: shareChange, recordHtml: recordHtml,
           tableHtml: tableHtml, headline: headline, mount: mount };
}));
