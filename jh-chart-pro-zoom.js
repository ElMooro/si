/* jh-chart-pro-zoom.js -- real + and - zoom on chart-pro's chart (jh-reskin-skip: keeps its own greys).
   Khalid, 2026-12-15 21:30 UTC: "Keep its chart for now add the + - to zoom in and out in chart and improve it ... Keep the chart as is".
   The toolbar's old + and - buttons changed the interval (1D -> 1H ...) rather than zooming; they now zoom the chart on screen, the way
   TradingView's do. A small floating bar sits at the bottom middle of every chart pane: zoom out, zoom in, show all, jump to the latest bar.
   Keys (outside text boxes): + or = zooms in, - zooms out, 0 shows all, End jumps to the latest bar, left/right arrows pan.
   The chart's look, data and series are not touched; only its visible range changes. */
(function () {
  "use strict";
  if (window.jhProZoom) return;
  var STEP = 0.8, MIN_BARS = 8;

  function paneIdx() { try { return State.activeChartPane || 0; } catch (e) { return 0; } }
  function handle(p) {
    try {
      var H = (State._charts || {})[p];
      var c = ChartSync.charts.get(p);
      if (H && H.chart && (!c || c === H.chart)) return H;
      if (c) return { chart: c };
      if (State.nativeChart) return { chart: State.nativeChart };
    } catch (e) {}
    return null;
  }
  function barCount(H) {
    try { if (H.series && typeof H.series.data === "function") return H.series.data().length; } catch (e) {}
    return 0;
  }
  /* zoom by a factor around the right edge when the newest bar is in view (as TradingView does), else around the middle */
  function zoom(factor, p) {
    var H = handle(p == null ? paneIdx() : p);
    if (!H) return false;
    var ts = H.chart.timeScale();
    var r = ts.getVisibleLogicalRange();
    if (!r) return false;
    var n = barCount(H);
    var width = r.to - r.from;
    var next = Math.max(MIN_BARS, width * factor);
    var maxWidth = n ? n * 1.05 + 5 : Infinity;
    if (factor > 1 && next >= maxWidth) { ts.fitContent(); return true; }
    var atRight = false;
    try { atRight = typeof ts.scrollPosition === "function" ? ts.scrollPosition() > -2 : (n ? r.to >= n - 2 : false); } catch (e) {}
    var from, to;
    if (atRight) { to = r.to; from = to - next; }
    else { var mid = (r.from + r.to) / 2; from = mid - next / 2; to = mid + next / 2; }
    ts.setVisibleLogicalRange({ from: from, to: to });
    return true;
  }
  function pan(frac, p) {
    var H = handle(p == null ? paneIdx() : p);
    if (!H) return false;
    var ts = H.chart.timeScale(), r = ts.getVisibleLogicalRange();
    if (!r) return false;
    var d = (r.to - r.from) * frac;
    ts.setVisibleLogicalRange({ from: r.from + d, to: r.to + d });
    return true;
  }
  function fit(p) { var H = handle(p == null ? paneIdx() : p); if (!H) return false; H.chart.timeScale().fitContent(); return true; }
  function latest(p) { var H = handle(p == null ? paneIdx() : p); if (!H) return false; H.chart.timeScale().scrollToRealTime(); return true; }

  var css = document.createElement("style");
  css.textContent =
    ".jhz-bar{position:absolute;left:50%;bottom:34px;transform:translateX(-50%);z-index:6;display:flex;gap:2px;padding:3px;" +
    "border-radius:8px;background:rgba(20,22,27,.78);border:1px solid #2a2e39;opacity:.35;transition:opacity .15s}" +
    ".jhz-bar:hover,.jhz-host:hover .jhz-bar{opacity:1}" +
    ".jhz-bar button{all:unset;cursor:pointer;width:28px;height:26px;display:flex;align-items:center;justify-content:center;border-radius:6px;" +
    "color:#d1d4dc;font:600 16px/1 'IBM Plex Mono',monospace}" +
    ".jhz-bar button:hover{background:#2a2e39;color:#ffffff}" +
    ".jhz-bar .jhz-sep{width:1px;margin:4px 2px;background:#2a2e39}" +
    /* Khalid 2026-12-15: "Remove this from chart -pro" -- the Related research side panel (jh-right-rail) stays off chart-pro */
    ".jhr-wrap,.jhr-tab{display:none!important}" +
    "@media (max-width:640px){.jhz-bar{bottom:30px;opacity:.8}.jhz-bar button{width:34px;height:32px}}";
  (document.head || document.documentElement).appendChild(css);

  function mount(host) {
    if (!host || host.querySelector(":scope > .jhz-bar")) return;
    var m = /nch-chart-(\d+)/.exec(host.id || "");
    if (!m) return;
    var p = +m[1];
    if (getComputedStyle(host).position === "static") host.style.position = "relative";
    host.classList.add("jhz-host");
    var bar = document.createElement("div");
    bar.className = "jhz-bar";
    bar.setAttribute("role", "toolbar");
    bar.setAttribute("aria-label", "Zoom");
    bar.innerHTML =
      '<button type="button" data-z="out" title="Zoom out (- key)" aria-label="Zoom out">−</button>' +
      '<button type="button" data-z="in" title="Zoom in (+ key)" aria-label="Zoom in">+</button>' +
      '<span class="jhz-sep"></span>' +
      '<button type="button" data-z="fit" title="Show all (0 key)" aria-label="Show all">⤢</button>' +
      '<button type="button" data-z="latest" title="Jump to the latest bar (End key)" aria-label="Jump to the latest bar">⇥</button>';
    bar.addEventListener("mousedown", function (e) { e.stopPropagation(); });
    bar.addEventListener("click", function (e) {
      var b = e.target.closest("button[data-z]");
      if (!b) return;
      e.preventDefault(); e.stopPropagation();
      try { State.activeChartPane = p; } catch (x) {}
      var z = b.getAttribute("data-z");
      if (z === "in") zoom(STEP, p); else if (z === "out") zoom(1 / STEP, p); else if (z === "fit") fit(p); else latest(p);
    });
    host.appendChild(bar);
  }
  function scan() {
    var list = document.querySelectorAll('[id^="nch-chart-"]');
    for (var i = 0; i < list.length; i++) mount(list[i]);
  }

  /* the toolbar's + and - (they used to step the interval) now zoom; capture phase runs before the page's own handler */
  function retitle() {
    var zi = document.getElementById("tf-zoom-in"), zo = document.getElementById("tf-zoom-out");
    if (zi && !zi.dataset.jhz) { zi.dataset.jhz = "1"; zi.title = "Zoom in (+ key)"; }
    if (zo && !zo.dataset.jhz) { zo.dataset.jhz = "1"; zo.title = "Zoom out (- key)"; }
  }
  document.addEventListener("click", function (e) {
    var t = e.target && e.target.closest ? e.target.closest("#tf-zoom-in,#tf-zoom-out") : null;
    if (!t) return;
    e.preventDefault(); e.stopImmediatePropagation();
    zoom(t.id === "tf-zoom-in" ? STEP : 1 / STEP);
  }, true);
  document.addEventListener("keydown", function (e) {
    var t = e.target || {};
    if (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.tagName === "SELECT" || t.isContentEditable || e.metaKey || e.ctrlKey || e.altKey) return;
    var k = e.key, done = false;
    /* arrows and End only when nothing else has focus or the chart itself does (lists and chips use arrows too) */
    var free = t === document.body || t === document.documentElement || !!(t.closest && t.closest('[id^="nch-chart-"]'));
    if (k === "+" || k === "=") done = zoom(STEP);
    else if (k === "-" || k === "_") done = zoom(1 / STEP);
    else if (!free) return;
    else if (k === "End") done = latest();
    else if (k === "ArrowLeft" && !e.shiftKey) done = pan(-0.15);
    else if (k === "ArrowRight" && !e.shiftKey) done = pan(0.15);
    if (done) { e.preventDefault(); e.stopImmediatePropagation(); }
  }, true);

  function boot() {
    scan(); retitle();
    try { new MutationObserver(function () { scan(); retitle(); }).observe(document.body, { childList: true, subtree: true }); } catch (e) {}
  }
  if (document.body) boot(); else document.addEventListener("DOMContentLoaded", boot);

  window.jhProZoom = { zoom: zoom, pan: pan, fit: fit, latest: latest, version: 1 };
})();
