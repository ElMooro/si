/* jh-chart-pro-search.js 1.0.0 -- the second chart's search box opens the same "search everything" dialog as the main chart.
 *
 * Khalid (Dec 16 2026, 15:40 UTC): "I sant my search bar to be designed like this search everything. Color tabs etc".
 *   - Pressing or focusing the header search box (#search-input), or "/", opens the dialog from jh-uni-search.js with
 *     category tabs (All, Stocks, Funds, Futures, Forex, Crypto, Indices, Bonds, Economy, Options, Datasets, Stored files),
 *     coloured letter icons, type badges and the source on the right; the search library ranks the S&P 500 and the
 *     largest names first. jh-uni-search-look.js gives it JustHodl's black look with coloured tabs.
 *   - A pick loads on the second chart when the second chart can draw it (tickers, EXCHANGE:TICKER, FRED and the other
 *     series providers chart-pro draws natively). Anything else (library series, stored files, datasets, formulas) opens on
 *     the main chart in a new tab, so nothing is lost. Compare adds to chart-pro's compare list; "+" adds to its watchlist.
 *   - chart-pro.html's own search code is not changed; its old dropdown just stays closed.
 */
(function (root) {
  "use strict";
  var doc = root.document;
  if (!doc || root.JHChartProSearch) return;
  var isPro = /chart-pro(\.html)?$/i.test(String((root.location && root.location.pathname) || ""));
  var PROVIDERS = ["fred", "te", "eurostat", "ecb", "nyfed", "ofr", "ofr-fsi", "ofr-hfm", "ofr-bsrm", "boj", "statcan", "worldbank",
    "treasury", "boe", "census", "bls", "oecd", "bis", "imf", "cboe"];

  // Can the second chart draw this id itself?
  function canPro(id) {
    id = String(id || "").trim();
    if (!id || id.length > 80) return false;
    if (/^[A-Za-z0-9.^=_\-]{1,24}$/.test(id)) return true;                         // AAPL, BRK.B, ^GSPC, BTC-USD, ES=F
    var m = /^([A-Za-z][A-Za-z0-9_\-]*):(.+)$/.exec(id);
    if (!m) return false;
    if (PROVIDERS.indexOf(m[1].toLowerCase()) >= 0) return true;                    // fred:DGS10, eurostat:..., boj:...
    if (/^(FRED|DBN|BASKET)$/.test(m[1])) return true;
    return /^[A-Z][A-Z0-9_]*$/.test(m[1]) && /^[A-Z0-9.!_\-]{1,30}$/.test(m[2]);  // NASDAQ:BTBT, NYSE:BRK.B
  }
  function mainUrl(id) { return "/chart.html?s=" + encodeURIComponent(id); }
  // chart-pro declares its controllers with top-level "class X", which are global names but not window properties
  /* global ChartController, CompareController, SymDir, WatchlistManager */
  function get(name) {
    if (root[name]) return root[name];
    try {
      if (name === "ChartController") return typeof ChartController !== "undefined" ? ChartController : null;
      if (name === "CompareController") return typeof CompareController !== "undefined" ? CompareController : null;
      if (name === "SymDir") return typeof SymDir !== "undefined" ? SymDir : null;
      if (name === "WatchlistManager") return typeof WatchlistManager !== "undefined" ? WatchlistManager : null;
    } catch (e) {}
    return null;
  }
  function has(name) { return !!get(name); }
  function toast(m) { try { if (root.jhToast) root.jhToast(m); } catch (e) {} }

  function go(id, dest) {
    id = String(id || "").trim(); if (!id) return false;
    dest = dest || "chart";
    if (!canPro(id)) {
      if (dest === "add") { toast("That one lives on the main chart"); return false; }
      /* inside the main chart's second chart window: show it on the main chart underneath */
      try {
        var P = root.parent;
        if (P && P !== root && P.jhSecondChart && typeof P.jhGoSymbol === "function") {
          P.jhGoSymbol(id, "chart"); P.jhSecondChart.close();
          return true;
        }
      } catch (e) {}
      root.open(mainUrl(id), "_blank", "noopener");
      toast("Opened " + id + " on the main chart");
      return true;
    }
    if (dest === "compare" && has("CompareController")) { try { get("CompareController").add(id); return true; } catch (e) {} }
    if (dest === "add") {
      try { var SD = get("SymDir"); if (SD && SD.addToWatchlist) return SD.addToWatchlist(id, { id: id }) === "ok"; } catch (e) {}
      try { var WM = get("WatchlistManager"); if (WM && WM.rememberSymbol) { WM.rememberSymbol(id, "symbol"); return true; } } catch (e) {}
      return false;
    }
    if (has("ChartController")) { try { get("ChartController").loadTicker(id); return true; } catch (e) {} }
    root.location.href = "/chart-pro.html?s=" + encodeURIComponent(id);
    return true;
  }

  function load(src) {
    return new Promise(function (res) {
      var s = doc.createElement("script"); s.src = src; s.async = true;
      s.onload = function () { res(true); }; s.onerror = function () { res(false); };
      (doc.head || doc.documentElement).appendChild(s);
    });
  }
  var ready = null;
  function ensure() {
    if (root.JHUniSearch) return Promise.resolve(true);
    if (ready) return ready;
    var v = "?v=" + Date.now();
    ready = Promise.all([root.JHUniSearchLook ? true : load("/jh-uni-search-look.js" + v), load("/jh-uni-search.js" + v)])
      .then(function () { return !!root.JHUniSearch; });
    return ready;
  }
  function open(q) {
    return ensure().then(function (ok) {
      if (!ok) return false;
      root.JHUniSearch.open({ q: q || "", dest: "chart" });
      return true;
    });
  }

  function hook() {
    var inp = doc.getElementById("search-input");
    if (!inp) return false;
    if (inp.__jhps) return true;
    inp.__jhps = 1;
    inp.setAttribute("placeholder", "Search everything: stocks, funds, crypto, bonds, economy…");
    function take(e) {
      e.preventDefault(); e.stopPropagation(); if (e.stopImmediatePropagation) e.stopImmediatePropagation();
      var q = inp.value; inp.value = ""; try { inp.blur(); } catch (x) {}
      var dd = doc.getElementById("hsearch-dropdown"); if (dd) dd.classList.remove("open", "show", "on");
      open(q);
    }
    // capture phase on the document runs before chart-pro's own listeners on the box
    doc.addEventListener("mousedown", function (e) { if (e.target === inp) take(e); }, true);
    doc.addEventListener("focusin", function (e) { if (e.target === inp) take(e); }, true);
    doc.addEventListener("keydown", function (e) { if (e.target === inp && e.key !== "Tab") take(e); }, true);
    var st = doc.createElement("style"); st.id = "jhps-css";
    st.textContent = "#hsearch-dropdown{display:none!important}#universe-search{cursor:pointer}#search-input{cursor:pointer}";
    (doc.head || doc.documentElement).appendChild(st);
    return true;
  }

  root.JHChartProSearch = { VERSION: "1.0.0", canPro: canPro, go: go, open: open, mainUrl: mainUrl, hook: hook };
  if (!isPro) return;
  // the dialog calls window.jhGoSymbol(id, dest) for every pick; on chart-pro nothing else defines it
  if (typeof root.jhGoSymbol !== "function") root.jhGoSymbol = go;
  function boot() {
    var n = 0;
    (function wait() { if (hook() || ++n > 80) return; setTimeout(wait, 250); })();
    setTimeout(ensure, 2500); // load the dialog quietly so the first press is instant
  }
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", boot); else boot();
})(typeof window !== "undefined" ? window : this);
