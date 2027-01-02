/* jh-chart-look.js -- the chart page's near-black dark theme and the bottom-left range row.
 *
 * Khalid (Dec 13 2026): "make the background in my system very very dark black and make the candles very dark green and very dark red
 * and theur wick should be viewable". The plot itself (background, grid, candles) is set in jh-chart-engine.js (pal, cnd). This file
 * turns the page around the plot to the same black: the colour variables every panel reads, and the panels that carry a fixed colour.
 * Light theme is untouched.
 *
 * Khalid (Dec 13 2026): "This is tradingview organization ... Learn from it and improve my system organization". The range buttons
 * (1D 5D 1M 3M 6M YTD 1Y 5Y All) now sit at the bottom left, at the start of the panel tabs under the chart (#rngbar, drawn by the
 * engine); this file styles that row.
 *
 * Loaded by jh-chart-ai-desk.js, so the byte-ledgered chart.html stays as it is.
 */
(function (root) {
  "use strict";
  if (!root || !root.document || root.__jhChartLook) return;
  root.__jhChartLook = true;
  var doc = root.document;
  var D = "html[data-theme=dark] ";
  function all(list, rule) { return list.map(function (s) { return D + s; }).join(",") + "{" + rule + "}"; }
  var CSS =
    D.trim() + "{--bg:#000000;--raised:#0a0b0e;--chip:#15171c;--line:#1c1f26;--hud:rgba(0,0,0,.92);--wm:rgba(209,212,220,.04)}" +
    all(["body", "#tfbar", ".tv-symwrap", "#favs", "#chgbar", "#stage", ".main", "#dtype .dtbox", "#toast"], "background:#000000!important") +
    all(["#tabbar", ".tabs", "#tabs", ".rail", "#rrail", "#watch", "#dock", "#dock .dtabs", ".listbtn", "#dtype .dthd", "#dtype .dttabs"], "background:#0a0b0e!important") +
    all([".tv-symchip", ".tv-iconbtn", "#listdrop", "#dtype .kpi .k", "#dtype .hold-q", ".tv-symwrap.searching .tab-search", "#menu", "#fly"], "background:#111318!important") +
    all([".rail", "#rrail", ".tv-symwrap", ".tv-iconbtn", ".tv-symchip", ".listbtn", "#listdrop", "#tfbar", "#dock", "#watch"], "border-color:#1c1f26!important") +
    /* the range row at the bottom left */
    "#rngbar{display:inline-flex;align-items:stretch;flex:none;margin-right:6px;padding-right:6px;border-right:1px solid var(--line,#1c1f26)}" +
    "#rngbar .sep{display:none}" +
    "#dock .dtabs #rngbar button{padding:0 8px;font-variant-numeric:tabular-nums}";
  function css() {
    if (doc.getElementById("jh-look-css")) return;
    var st = doc.createElement("style");
    st.id = "jh-look-css";
    st.textContent = CSS;
    (doc.head || doc.documentElement).appendChild(st);
  }
  css();
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", css);
})(typeof window !== "undefined" ? window : this);
