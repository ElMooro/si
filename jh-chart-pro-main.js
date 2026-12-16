/* jh-chart-pro-main.js 1.0.0 -- the second chart in the main chart's design.
 *
 * Khalid (Dec 16 2026, 21:25 UTC): "On the 2nd chst you should add date at the bottom and add time frame remove all lines from
 * there and that big bioc dod etc should be removed. 2nd chart should have the same design as main chart. I m talking design
 * inly keep 2nd chart chart and volume as they are until we test them"
 *
 * In the VIP "Second chart" window (chart-pro.html inside #jh-second on the main chart), or with ?look=main for a test:
 *   - one slim black bar on top: symbol, price, change, the time frame buttons (5m 1H 1D 5Y 1W 1M MAX), a search button and
 *     the "Second chart" menu. Gone: chart-pro's header, chart tabs, the DoD / WoW / MoM change row and its style buttons,
 *     the row of tool buttons, the engine switch, the signal strips, the pane title, the drag hint, the stats strip and the
 *     big Last Price / High / Average / Low / Change box with its recession bands.
 *   - no lines on the price: no grid, no DMA / signal / support-resistance / 52-week / phase / trade-ticket price lines,
 *     no auto AVWAP, moving average or RS lines, no dashed last-price line. Kept: the candles, the price axis with its
 *     last price, the H / L axis labels, price alerts (bell), compare lines, his own drawings and measures.
 *   - the dates sit at the very bottom under the volume panel, like the main chart (jh-chart-pro-vol.js reads the
 *     html.jh-look-main class); a symbol without volume keeps its dates under the price.
 *   - the price chart and the volume (columns, modes, volume at price, anchored VWAP) are not changed.
 * chart-pro.html opened on its own ("New tab ↗") keeps its full tool page. chart.html, the main chart, is not touched.
 * Loaded by jh-chart-pro-dock.js, so chart-pro.html keeps its bytes.
 */
(function (root) {
  "use strict";
  if (!root || !root.document || root.__jhProMain) return;
  if (!/chart-pro\.html$/i.test((root.location && root.location.pathname) || "")) return;
  var doc = root.document;

  function inSecondWindow() {
    try { var f = root.frameElement; return !!(f && f.closest && f.closest("#jh-second")); } catch (e) { return false; }
  }
  function asked() {
    try { return /(?:^|[?&])look=main(?:&|$)/.test(String(root.location.search || "")); } catch (e) { return false; }
  }
  var on = inSecondWindow() || asked();
  root.jhProMain = { on: on, VERSION: "1.0.1" };
  if (!on) return;
  root.__jhProMain = true;
  doc.documentElement.classList.add("jh-look-main");

  var M = "html.jh-look-main ";
  var HIDE = [
    ".header", "#chart-tabs", ".chart-tabs", "#chg-bar", "#cst-bar", ".chart-toolbar .tool-btn", ".chart-toolbar .ind-wrap",
    "#chart-engine-toggle", ".signal-strip", ".ai-index-strip", ".pane-header", ".compare-strip", ".compare-hint",
    ".native-chart-head", ".jhf-stats", ".nch-quickstats", ".jhb-box", ".jhb-recs", ".chg-statblock",
    "#tf-zoom-in", "#tf-zoom-out", "#tf-fit", "#tf-bar .ct-btn", "#tf-bar > span", "#symbol-header .symbol-name",
    /* the site's banners and floating panels, as the VIP window hides them (jh-chart-vip.js TIDY), also for ?look=main */
    "#jh-chrome", ".jh-topbar", ".jhnav-handle", ".jh-inv-v2", ".jh-inv-v2-ticker", "#jh-chart-dock", "#jhpai-fab", "#jhpai-panel",
    "#jh-capital-structure-status", ".rr-bar", ".aff-bar", "#search-coverage",
    /* the site menu button sits on top of the ticker inside the window */
    "#sb_btn"
  ].map(function (s) { return M + s; }).join(",") + "{display:none!important}";
  var CSS = HIDE +
    M + "body{background:#000!important}" +
    M + ".app{height:100vh!important}" +
    M + ".chart-toolbar{display:flex!important;align-items:center;flex-wrap:nowrap;gap:6px;height:36px;min-height:36px;max-height:36px;padding:0 8px!important;" +
    "background:#000!important;border-bottom:1px solid #1a1d22!important;overflow-x:auto;overflow-y:hidden;scrollbar-width:none;font-family:'IBM Plex Mono',monospace}" +
    M + ".chart-toolbar::-webkit-scrollbar{display:none}" +
    M + "#symbol-header{display:flex!important;align-items:baseline;gap:8px;flex:0 0 auto;margin:0 6px 0 0;padding:0;border:0;background:none}" +
    M + "#active-ticker{cursor:pointer;color:#fff;font-weight:700;font-size:14px}" +
    M + "#active-ticker:hover{text-decoration:underline}" +
    M + "#active-price{color:#fff;font-size:13px}" +
    M + "#active-change{font-size:12px}" +
    M + "#tf-bar{display:flex!important;align-items:center;gap:2px;flex:0 0 auto;margin:0;padding:0;border:0;background:none}" +
    M + "#tf-bar .tf-btn{height:26px;padding:0 9px;border:0;border-radius:4px;background:transparent;color:#b2b5be;font:600 12px/26px 'IBM Plex Mono',monospace}" +
    M + "#tf-bar .tf-btn:hover{background:#15181d;color:#fff}" +
    M + "#tf-bar .tf-btn.active{background:#1e222d;color:#fff;box-shadow:inset 0 -2px 0 #2962ff}" +
    M + "#jhpm-find{flex:0 0 auto;height:26px;padding:0 9px;border:1px solid #2a2e39;border-radius:4px;background:#000;color:#b2b5be;cursor:pointer;font:12px 'IBM Plex Mono',monospace}" +
    M + "#jhpm-find:hover{color:#fff;border-color:#434651}" +
    M + "#jhpm-tf{flex:0 0 auto;color:#787b86;font-size:11px;margin:0 2px 0 0}" +
    M + ".chart-toolbar #jhcs{margin-left:auto!important;flex:0 0 auto}" +
    M + ".chart-pane,html.jh-look-main .native-chart-wrap,html.jh-look-main .tv-container{background:#000!important;border-color:#000!important}" +
    M + ".layout-grid{gap:0!important;padding:0!important;background:#000!important}" +
    M + ".nch-legend{background:transparent!important;font-size:11px}" +
    "@media (max-width:640px){" + M + ".nch-legend{white-space:normal!important;max-width:calc(100% - 200px);line-height:1.35}" + M + "#tf-bar .tf-btn{padding:0 7px;font-size:11.5px}" + M + "#active-change{display:none}" + M + "#jhpm-tf{display:none}}";

  function css() {
    if (doc.getElementById("jhpm-css")) return;
    var st = doc.createElement("style"); st.id = "jhpm-css"; st.textContent = CSS;
    (doc.head || doc.documentElement).appendChild(st);
  }
  css();

  /* ---- lines: which ones stay ---- */
  var KEEP_TITLE = /^(Hi|Lo)$|^🔔/;   // the H / L axis labels and price alerts (bell)
  function keepLine(o) { return !!(o && KEEP_TITLE.test(String(o.title || ""))); }
  function keepSeries(o) {
    o = o || {};
    if (o.priceScaleId === "left") return true;                                  // compare lines
    var c = String(o.color || "").toLowerCase();
    if (c === "#e0b341") return true;                                             // his saved trend lines
    if (c === "#e8c86a" && o.lineStyle === 2) return true;                        // his measure
    return false;
  }
  function hideLine(o) { return Object.assign({}, o || {}, { lineVisible: false, axisLabelVisible: false, title: "" }); }

  function wrapSeries(s) {
    if (!s || s.__jhpm || typeof s.createPriceLine !== "function") return s;
    s.__jhpm = true;
    var cpl = s.createPriceLine;
    s.createPriceLine = function (o) { return cpl.call(s, keepLine(o) ? o : hideLine(o)); };
    return s;
  }
  function isPricePane(el) { return !!(el && /^nch-chart-\d+$/.test(el.id || "")); }

  var patched = false;
  function native() { try { return typeof NativeChart !== "undefined" ? NativeChart : null; } catch (e) { return null; } }   // eslint-disable-line no-undef
  function patch() {
    var N = native();
    if (!N || !N.createChart) return false;
    if (patched) return true;
    patched = true;
    var make = N.createChart;
    var wrapped = function (el, opts) {
      var ch = make.apply(this, arguments);
      if (!ch || !isPricePane(el)) return ch;
      try { ch.applyOptions({ grid: { vertLines: { visible: false }, horzLines: { visible: false } } }); } catch (e) {}
      var first = true;
      ["addCandlestickSeries", "addBarSeries", "addLineSeries", "addAreaSeries", "addBaselineSeries"].forEach(function (m) {
        var f = ch[m]; if (typeof f !== "function") return;
        ch[m] = function (o) {
          if (first) {                                                             // the price itself (or a change view's line)
            first = false;
            var s0 = f.call(ch, Object.assign({}, o || {}, { priceLineVisible: false }));
            return wrapSeries(s0);
          }
          if (keepSeries(o)) return wrapSeries(f.call(ch, o));
          return wrapSeries(f.call(ch, Object.assign({}, o || {}, { visible: false, lastValueVisible: false, priceLineVisible: false, title: "" })));
        };
      });
      /* a histogram made before the price (none today) must not count as the price */
      var h = ch.addHistogramSeries;
      if (typeof h === "function") ch.addHistogramSeries = function (o) { return wrapSeries(h.call(ch, o)); };
      ch.__jhpmMain = true;
      return ch;
    };
    /* keep whatever static fields other modules hung on the wrapper (jh-draw-kit marks its own with __jhdk) */
    Object.keys(make).forEach(function (k) { try { wrapped[k] = make[k]; } catch (e) {} });
    N.createChart = wrapped;
    /* the DoD / WoW / ... row is gone here, so a change view saved earlier would leave no way back to the price */
    try { if (typeof State !== "undefined" && State.changeMode && State.changeMode !== "price") State.changeMode = "price"; } catch (e) {}   // eslint-disable-line no-undef
    redraw();
    return true;
  }
  function redraw() {
    try {
      var a = typeof State !== "undefined" && State.activeTicker;   // eslint-disable-line no-undef
      if (a && a !== "__r" && typeof ChartController !== "undefined") { State.activeTicker = "__r"; ChartController.loadTicker(a); }   // eslint-disable-line no-undef
    } catch (e) {}
  }

  /* ---- the slim bar: time frame label, search button, the chart menu moved in from the hidden header ---- */
  function tfLabel() {
    var b = doc.querySelector("#tf-bar .tf-btn.active");
    var t = b ? b.textContent.trim() : "";
    return /^(5m|1H|1D|5Y|1W|1M|MAX)$/.test(t) ? t : "";
  }
  function openSearch() {
    try { if (root.JHChartProSearch && root.JHChartProSearch.open) { root.JHChartProSearch.open(""); return; } } catch (e) {}
    try { var i = doc.getElementById("search-input"); if (i) i.focus(); } catch (e) {}
  }
  function bar() {
    var tb = doc.querySelector(".chart-toolbar");
    if (!tb) return;
    var tf = doc.getElementById("tf-bar");
    if (tf && !doc.getElementById("jhpm-find")) {
      var b = doc.createElement("button");
      b.type = "button"; b.id = "jhpm-find"; b.title = "Search any symbol (/)"; b.textContent = "⌕ Search";
      b.addEventListener("click", openSearch);
      tf.parentNode.insertBefore(b, tf.nextSibling);
    }
    var tk = doc.getElementById("active-ticker");
    if (tk && !tk.__jhpm) { tk.__jhpm = true; tk.title = "Change symbol"; tk.addEventListener("click", openSearch); }
    var cs = doc.getElementById("jhcs");
    if (cs && cs.parentNode !== tb) tb.appendChild(cs);
    var lab = doc.getElementById("jhpm-tf");
    if (!lab && tf) { lab = doc.createElement("span"); lab.id = "jhpm-tf"; tf.parentNode.insertBefore(lab, tf); }
    if (lab) { var t = tfLabel(); lab.textContent = t ? "Time frame" : ""; }
    fillPrice();
  }
  /* The header price can stay blank ("—") inside the window; show the last close and its change from the loaded bars. */
  function fillPrice() {
    try {
      var pe = doc.getElementById("active-price");
      if (!pe || !/^\s*(—|-|–)?\s*$/.test(pe.textContent)) return;
      var S = typeof State !== "undefined" ? State : null, c = S && S._charts && S._charts[0];   // eslint-disable-line no-undef
      var bars = c && c.bars;
      if (!bars || bars.length < 2) return;
      var a = bars[bars.length - 1], b = bars[bars.length - 2];
      var last = +(a.close != null ? a.close : a.value), prev = +(b.close != null ? b.close : b.value);
      if (!isFinite(last) || !isFinite(prev) || !prev) return;
      var dp = last >= 1 ? 2 : 4;
      pe.textContent = "$" + last.toFixed(dp);
      var ce = doc.getElementById("active-change");
      if (ce && /^\s*(—|-|–)?\s*$/.test(ce.textContent)) {
        var ch = (last / prev - 1) * 100;
        ce.textContent = (ch >= 0 ? "+" : "") + ch.toFixed(2) + "%";
        ce.style.color = ch >= 0 ? "#39ff14" : "#ff1744";
      }
    } catch (e) {}
  }
  doc.addEventListener("keydown", function (e) {
    if (e.key !== "/" || e.ctrlKey || e.metaKey || e.altKey) return;
    var t = e.target, tag = t && t.tagName;
    if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || (t && t.isContentEditable)) return;
    e.preventDefault(); e.stopPropagation(); openSearch();
  }, true);

  function state() {
    var tf = doc.getElementById("tf-bar"), tb = doc.querySelector(".chart-toolbar");
    function shown(sel) { var n = doc.querySelector(sel); return !!(n && n.getClientRects().length && getComputedStyle(n).display !== "none"); }
    return { on: on, patched: patched, tf: tfLabel(), tfShown: shown("#tf-bar"), header: shown(".header"), chg: shown("#chg-bar"),
      box: shown(".jhb-box"), toolbarH: tb ? Math.round(tb.getBoundingClientRect().height) : 0, menu: !!(tb && doc.getElementById("jhcs") && tb.contains(doc.getElementById("jhcs"))),
      frames: tf ? [].map.call(tf.querySelectorAll(".tf-btn:not(.ct-btn):not([id])"), function (b) { return b.textContent.trim(); }) : [] };
  }
  root.jhProMain = { on: on, VERSION: "1.0.1", state: state, keepLine: keepLine, keepSeries: keepSeries };

  function boot() {
    css();
    bar();
    if (!patch()) { var n = 0, iv = setInterval(function () { if (patch() || ++n > 120) clearInterval(iv); }, 250); }
    var k = 0, t = setInterval(function () { bar(); if (++k > 240) clearInterval(t); }, 500);
    doc.addEventListener("click", function (e) { if (e.target && e.target.closest && e.target.closest("#tf-bar")) setTimeout(bar, 50); }, true);
  }
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", boot); else boot();
})(typeof window !== "undefined" ? window : this);
