/* jh-chart-pro-look.js -- chart-pro's look as the second chart. (jh-reskin-skip: the deploy-time reskin must not calm the
 * fluorescent candles; ops 7993 caught #39ff14 turned into #4cc5ab)
 *
 * Khalid (Dec 15 2026), looking at chart-pro in the desktop app: "On the chart pro remove this side bar. Also it should comr in
 * super dark black and numbers super dark white and candles super florescent green and red and wicks . Also the watch lit only
 * pulls up once i hover on the top.just like my left side bar".
 *
 *   - Near-black everywhere (the chart, its sub-panes and the page around it), numbers in bright white.
 *   - Candles, their borders and their wicks in fluorescent green and red.
 *   - The watchlist rail on the right (and its icon strip) stays out of the way and slides in over the chart when the mouse reaches
 *     the right edge, and slides back out when the mouse leaves it, like the app's left bar. The chart takes the full width.
 *   - The floating Plumbing / Internals box is gone (jh-chart-pro-dock.js no longer draws it).
 * Dark is the default; the page's own light/dark switch still works and is remembered (localStorage jh_chart_theme).
 * Loaded by jh-chart-pro-dock.js, so chart-pro.html keeps its bytes. chart.html, the main chart, is not touched.
 */
(function (root) {
  "use strict";
  if (!root || !root.document || root.__jhProLook) return;
  if (!/chart-pro\.html/i.test(root.location && root.location.pathname || "")) return;
  root.__jhProLook = true;
  var doc = root.document;
  var BLACK = "#000000", WHITE = "#ffffff", UP = "#39ff14", DN = "#ff1744";
  var DARK = { bg: BLACK, text: WHITE, grid: "#12141a", border: "#2a2d35", up: UP, dn: DN, line: "#00e5ff",
    areaTop: "rgba(0,229,255,0.25)", areaBot: "rgba(0,229,255,0.02)" };
  var D = 'body:not([data-chart-theme="light"])';
  var CSS =
    D + "{--bg:#000000;--bg-1:#050608;--bg-2:#0a0b0e;--bg-3:#111318;--bg-hover:#16181f;--border:#1c1f26;--border-bright:#2a2d35;" +
    "--fg-0:#ffffff;--fg-1:#ffffff;--fg-2:#e6e9ef;--fg-3:#b4bac6;--green:" + UP + ";--red:" + DN + ";background:#000000!important;color:#ffffff}" +
    D + " .main-area," + D + " .native-chart-wrap," + D + " .header{background:#000000!important}" +
    /* the floating Plumbing / Internals box and its WH button, in case an older copy of the dock script is cached */
    "#jh-chart-dock{display:none!important}" +
    /* watchlist rail: out of the way until the mouse reaches the right edge */
    "@media (min-width:769px){" +
    "body.tv-shell.jhpro-auto .main-area{right:0!important}" +
    "body.tv-shell.jhpro-auto .tv-rail,body.tv-shell.jhpro-auto .tv-iconrail{transition:transform .18s ease,box-shadow .18s ease;will-change:transform}" +
    "body.tv-shell.jhpro-auto:not(.jhpro-peek) .tv-rail{transform:translateX(calc(100% + 44px))}" +
    "body.tv-shell.jhpro-auto:not(.jhpro-peek) .tv-iconrail{transform:translateX(100%)}" +
    "body.tv-shell.jhpro-auto.jhpro-peek .tv-rail{box-shadow:-12px 0 28px rgba(0,0,0,.65)}" +
    "#jhpro-edge{position:fixed;top:0;right:0;bottom:0;width:10px;z-index:60;display:none}" +
    "body.tv-shell.jhpro-auto:not(.jhpro-peek) #jhpro-edge{display:block}" +
    "}";

  function css() {
    if (doc.getElementById("jhpro-look-css")) return;
    var st = doc.createElement("style");
    st.id = "jhpro-look-css";
    st.textContent = CSS;
    (doc.head || doc.documentElement).appendChild(st);
  }

  /* chart-pro's classes are top-level `class` declarations: reachable by name from here, not as window properties */
  function shell() { try { return typeof TVShell !== "undefined" ? TVShell : null; } catch (e) { return null; } }   // eslint-disable-line no-undef
  function native() { try { return typeof NativeChart !== "undefined" ? NativeChart : null; } catch (e) { return null; } }   // eslint-disable-line no-undef
  function isDark() { return doc.body && doc.body.dataset.chartTheme !== "light"; }

  var patched = false;
  function patch() {
    var T = shell(), N = native();
    if (!T || !N || !doc.body) return false;
    if (patched) return true;
    patched = true;
    /* dark unless he has picked light with the page's own switch since this change */
    var saved = null;
    try { saved = root.localStorage.getItem("jh_chart_theme"); } catch (e) {}
    var picked = null;
    try { picked = root.localStorage.getItem("jh_chart_theme_by"); } catch (e) {}
    var want = picked === "him" && saved === "light" ? "light" : "dark";
    var lightPal = T.palette;
    T.palette = function () { return isDark() ? DARK : lightPal.call(T); };
    var setTheme = T.setTheme;
    T.setTheme = function (t, persist) {
      if (persist) { try { root.localStorage.setItem("jh_chart_theme_by", "him"); } catch (e) {} }
      return setTheme.call(T, t, persist);
    };
    var make = N.createChart;
    N.createChart = function (el, opts) {
      if (isDark()) {
        opts = opts || {};
        var lay = opts.layout || {};
        opts.layout = Object.assign({}, lay, { background: { type: "solid", color: BLACK }, textColor: WHITE });
        var g = opts.grid || {};
        opts.grid = { vertLines: Object.assign({}, g.vertLines, { color: DARK.grid }), horzLines: Object.assign({}, g.horzLines, { color: DARK.grid }) };
      }
      var ch = make.call(N, el, opts);
      if (isDark() && ch && typeof ch.addCandlestickSeries === "function") {
        var add = ch.addCandlestickSeries;
        ch.addCandlestickSeries = function (o) {
          o = Object.assign({}, o || {}, { upColor: UP, downColor: DN, borderVisible: true, borderUpColor: UP, borderDownColor: DN, wickVisible: true, wickUpColor: UP, wickDownColor: DN });
          return add.call(ch, o);
        };
        var addBar = ch.addBarSeries;
        if (typeof addBar === "function") ch.addBarSeries = function (o) { return addBar.call(ch, Object.assign({}, o || {}, { upColor: UP, downColor: DN })); };
      }
      return ch;
    };
    /* redraw what is on screen with the new look: setTheme(..., true) reloads the active symbol */
    if (doc.body.dataset.chartTheme !== want || !saved) {
      try { root.localStorage.setItem("jh_chart_theme", want); } catch (e) {}
      try { setTheme.call(T, want, false); } catch (e) {}
    }
    redraw();
    return true;
  }
  function redraw() {
    var T = shell();
    try {
      var a = typeof State !== "undefined" && State.activeTicker;   // eslint-disable-line no-undef
      if (a && a !== "__r" && typeof ChartController !== "undefined") { State.activeTicker = "__r"; ChartController.loadTicker(a); }   // eslint-disable-line no-undef
    } catch (e) {}
    return T;
  }

  /* watchlist rail: slide in at the right edge, slide out when the mouse leaves it */
  var hideT = 0;
  function peek(on) {
    clearTimeout(hideT);
    if (on) { doc.body.classList.add("jhpro-peek"); return; }
    hideT = setTimeout(function () { doc.body.classList.remove("jhpro-peek"); }, 350);
  }
  function inRail(n) { return !!(n && n.closest && n.closest(".tv-rail,.tv-iconrail,#jhpro-edge")); }
  function autoHide() {
    if (!doc.body || doc.getElementById("jhpro-edge")) return;
    doc.body.classList.add("jhpro-auto");
    var edge = doc.createElement("div");
    edge.id = "jhpro-edge";
    edge.title = "Watchlist";
    doc.body.appendChild(edge);
    edge.addEventListener("mouseenter", function () { peek(true); });
    doc.addEventListener("mouseover", function (e) { if (inRail(e.target)) peek(true); });
    doc.addEventListener("mouseout", function (e) {
      if (!doc.body.classList.contains("jhpro-peek")) return;
      if (inRail(e.target) && !inRail(e.relatedTarget)) {
        /* a drop-down opened from the rail keeps it out while it is open */
        var ae = doc.activeElement;
        if (ae && inRail(ae) && /^(SELECT|INPUT|TEXTAREA)$/.test(ae.tagName)) return;
        peek(false);
      }
    });
    doc.addEventListener("focusout", function (e) { if (inRail(e.target) && !inRail(e.relatedTarget)) peek(false); });
    /* the chart takes the width the rail used to take */
    setTimeout(function () { try { root.dispatchEvent(new Event("resize")); } catch (e) {} }, 80);
  }

  function boot() {
    css();
    autoHide();
    if (!patch()) {
      var n = 0, iv = setInterval(function () { if (patch() || ++n > 120) clearInterval(iv); }, 250);
    }
  }
  css();
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", boot); else boot();
  root.jhProLook = { palette: DARK, peek: peek };
})(typeof window !== "undefined" ? window : this);
