/* jh-stopped-files.js 1.0.0 (2026-12-22)
 * Some pages still draw a file whose engine was retired, so its last figures sit there looking current: stock setups priced on
 * Aug 4, a paper portfolio saying "reduce all risk" since Jun 1. This says so at the top of any page that loaded one, with the
 * day it stopped and the live page that took over. It reads the browser's own list of loaded files; it changes no figure.
 * A file that is written again drops out by itself: its Last-Modified is checked before anything is shown. */
(function (root, make) {
  var api = make();
  if (typeof module === "object" && module.exports) { module.exports = api; return; }
  root.JHStoppedFiles = api;
  api.start(root);
})(typeof window !== "undefined" ? window : globalThis, function () {
  "use strict";
  // file: [last day written, what it is, live page, that page's name]
  var FILES = {
    "opportunities/asymmetric-equity.json": ["2026-08-04", "Stock setups", "/pick-models.html", "Picking models"],
    "data/asymmetric-scorer.json": ["2026-08-04", "Stock setups", "/pick-models.html", "Picking models"],
    "portfolio/pnl-daily.json": ["2026-06-01", "The old paper portfolio", "/proven-portfolio.html", "Proven portfolio"],
    "portfolio/pnl-history.json": ["2026-06-01", "The old paper portfolio", "/proven-portfolio.html", "Proven portfolio"],
    "portfolio/state.json": ["2026-04-25", "The old paper portfolio", "/proven-portfolio.html", "Proven portfolio"],
    "analytics/backtest_results.json": ["2026-10-12", "The research desk's track record", "/accuracy.html", "Accuracy"],
    "data/share-flows.json": ["2026-09-26", "Share counts and buybacks", "/share-flows-desk.html", "Share flows desk"],
    "data/dark-pool.json": ["2026-10-16", "Off-exchange trading", "/offexchange-research.html", "Off-exchange research"],
    "data/trade-tickets-ai-rationale.json": ["2026-09-28", "Written reasons for trade tickets", null, null],
    "data/alert-history.json": ["2026-09-09", "Alert history", "/alarm-board.html", "Alarm board"],
    "data/finviz-insider.json": ["2026-09-12", "Finviz insider trades", "/insider.html", "Insiders"],
    "data/finviz-inst-flow.json": ["2026-09-12", "Finviz institutional flow", "/institutional-money.html", "Institutional money"],
    "data/cryptoquant-onchain.json": ["2026-11-24", "CryptoQuant readings", "/crypto-pressure.html", "Crypto pressure"],
    "data/cryptoquant-series.json": ["2026-11-24", "CryptoQuant series", "/crypto-pressure.html", "Crypto pressure"],
    "data/cq-feed.json": ["2026-12-03", "CryptoQuant readings", "/crypto-pressure.html", "Crypto pressure"],
    "data/tape-truth.json": ["2026-08-18", "Tape Truth", null, null],
    "data/alpha-atlas.json": ["2026-08-02", "Alpha atlas", "/proven-tools.html", "Proven tools"],
    "data/alpha-triage.json": ["2026-08-04", "Signal triage", "/proven-tools.html", "Proven tools"],
    "data/catalyst-clusters.json": ["2026-09-27", "Catalyst clusters", "/catalyst-calendar.html", "Catalyst calendar"],
    "investor-debate/_index.json": ["2026-07-14", "Investor debates on single names", null, null],
    "data/auction-tenor-signals.json": ["2026-09-18", "Treasury auction measurements by maturity", "/auctions.html", "Treasury auctions"],
    "data/polygon-options-flow.json": ["2026-12-10", "Options flow", "/options.html", "Options desk"],
    "data/option-flow-research.json": ["2026-12-10", "Option chains", "/options.html", "Options desk"]
  };
  var DAY = 864e5, GRACE = 10;

  function keyOf(url) {
    var path;
    try { path = decodeURIComponent(new URL(url, "https://justhodl.ai/").pathname).replace(/^\/+/, ""); } catch (e) { return null; }
    return Object.prototype.hasOwnProperty.call(FILES, path) ? path : null;
  }
  function stopped(key, modified, now) {
    // modified: the file's own Last-Modified when the server gives one, else the day this list holds
    var t = modified ? Date.parse(modified) : Date.parse(FILES[key][0] + "T00:00:00Z");
    return isFinite(t) && (now - t) / DAY > GRACE ? new Date(t) : null;
  }
  function rows(found) {
    // several files of one retired engine are one line, under the latest day any of them was written
    var by = {};
    found.forEach(function (f) {
      var d = FILES[f.key], r = by[d[1]];
      if (!r) by[d[1]] = { what: d[1], day: f.day, href: d[2], name: d[3] };
      else if (f.day > r.day) r.day = f.day;
    });
    return Object.keys(by).map(function (k) { return by[k]; }).sort(function (a, b) { return a.day - b.day; });
  }
  function start(w) {
    var doc = w.document, seen = {}, found = [], box = null;
    if (/\/khalid/i.test(w.location.pathname)) return;      // that engine's pages are left as they are
    if (!doc || !w.performance || !w.performance.getEntriesByType) return;
    var date = function (d) { return d.toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" }); };
    function draw() {
      if (!doc.body) return;
      if (!box) {
        box = doc.createElement("div");
        box.id = "jh-stopped-files";
        box.setAttribute("role", "note");
        box.style.cssText = "margin:10px auto;padding:10px 14px;max-width:1400px;box-sizing:border-box;border:1px solid #8a5a00;border-left:4px solid #ffb020;border-radius:8px;background:#1a1407;color:#ffe2ad;font:13px/1.5 system-ui,sans-serif;position:relative";
        var host = doc.querySelector("main") || doc.body;
        host.insertBefore(box, host.firstChild);
      }
      box.textContent = "";
      var b = doc.createElement("b");
      b.textContent = "Part of this page is old. ";
      box.appendChild(b);
      rows(found).forEach(function (r, i) {
        box.appendChild(doc.createTextNode((i ? " " : "") + r.what + ": last updated " + date(r.day) + (r.href && r.href !== w.location.pathname ? ", now on " : ".")));
        if (r.href && r.href !== w.location.pathname) {
          var a = doc.createElement("a");
          a.href = r.href; a.textContent = r.name; a.style.cssText = "color:#ffd27a;text-decoration:underline";
          box.appendChild(a); box.appendChild(doc.createTextNode("."));
        }
      });
    }
    function look(url) {
      var key = keyOf(url);
      if (!key || seen[key]) return;
      seen[key] = 1;
      w.fetch("/" + key, { method: "HEAD", cache: "no-store" })
        .then(function (r) { return r.ok ? r.headers.get("Last-Modified") : null; }, function () { return null; })
        .then(function (m) {
          var day = stopped(key, m, Date.now());
          if (day) { found.push({ key: key, day: day }); draw(); }
        });
    }
    w.performance.getEntriesByType("resource").forEach(function (e) { look(e.name); });
    if (w.PerformanceObserver) try {
      new w.PerformanceObserver(function (l) { l.getEntries().forEach(function (e) { look(e.name); }); }).observe({ type: "resource", buffered: true });
    } catch (e) { /* an old browser: what had loaded by now is still covered */ }
  }
  return { FILES: FILES, keyOf: keyOf, stopped: stopped, rows: rows, start: start };
});
