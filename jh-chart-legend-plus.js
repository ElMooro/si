/* jh-chart-legend-plus.js -- everything added to the chart is listed under Volume, each with hide and close.
 *
 * Khalid (Dec 14 2026, with a photo of TSM weekly): "Remove that line tahat says 2026-06-15 etc also when i add any indicator it
 * should pull under volume so i can close it if i want like now i open fib but u cant figure out how to close it."
 *
 *   - The crosshair readout line across the top of the plot (#hud: date, O H L C, Vol, ATR, RVOL, VWAP, POC, ADR) is hidden.
 *     The same numbers stay in the legend, the details panel and the bar under the cursor.
 *   - The legend (top left of the plot) lists, in this order: the symbol, compare symbols, Volume, then every indicator on the
 *     price pane, every indicator in its own pane, and every drawing (Fib retracement, trend lines, boxes...). Each row has a
 *     hide/show eye and a close (x). Indicators keep their ? and settings buttons.
 *   - Drawings come from the engine through window.jhDrawApi (list / toggle / remove), which saves and redraws as the
 *     engine's own object tree does. The legend is drawn again when a drawing or a pane indicator is added or removed.
 * No change to chart.html or jh-chart-indux.js; this file wraps window.jhInduxLegend. Loaded by jh-chart-ai-desk.js.
 */
(function (root) {
  "use strict";
  if (!root || !root.document || root.__jhLegendPlus) return;
  root.__jhLegendPlus = true;
  var doc = root.document;

  var css = doc.createElement("style");
  css.id = "jh-legend-plus-css";
  css.textContent =
    "html body #hud{display:none!important}" +
    "#legend .leg-row[data-kind=draw] .leg-v,#legend .leg-row[data-kind=pane] .leg-v{opacity:.7}" +
    "#legend .leg-row.dim .leg-n{opacity:.45;text-decoration:line-through}" +
    "#legend .leg-row[data-kind=draw] .leg-sw{border-radius:1px;transform:rotate(45deg) scale(.8)}";
  (doc.head || doc.documentElement).appendChild(css);

  function esc(v) {
    return String(v == null ? "" : v).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }
  function safeColor(c, dflt) {
    c = String(c || "");
    return /^(#[0-9a-fA-F]{3,8}|rgba?\([0-9.,\s%]+\)|[a-z]+)$/.test(c) ? c : dflt;
  }
  function paintNow() {
    if (root.lastBars && root.lastBars.length && root.paint) root.paint(root.lastBars);
    try { if (root.jhSaveLay) root.jhSaveLay(); } catch (e) {}
  }
  function drawList() {
    try { return root.jhDrawApi ? root.jhDrawApi.list() : []; } catch (e) { return []; }
  }
  function paneList() {
    return (root.OSC || []).filter(function (o) { return o && o.on; });
  }

  function row(kind, id, color, name, value, hidden, extra) {
    color = safeColor(color, "#d1d4dc");
    return "<div class='leg-row" + (hidden ? " dim" : "") + "' data-kind=" + kind + " data-id='" + esc(id) + "'>" +
      "<i class=leg-sw style=background:" + color + "></i>" +
      "<span class=leg-n style=color:" + color + ">" + esc(name) + "</span>" +
      "<span class=leg-v>" + esc(value || "") + "</span>" +
      "<span class=leg-ops>" + (extra || "") +
        "<button type=button data-act=eye title='" + (hidden ? "Show" : "Hide") + "'>" + (hidden ? "○" : "◉") + "</button>" +
        "<button type=button data-act=x title=Remove>×</button></span></div>";
  }

  function arrange(host) {
    if (!host) return;
    // Volume right under the symbol (and any compare symbols), so everything added sits under it.
    var vol = host.querySelector(".leg-row[data-kind=vol]");
    var after = host.querySelector(".leg-sym");
    var cmps = host.querySelectorAll(".leg-row[data-kind=cmp]");
    if (cmps.length) after = cmps[cmps.length - 1];
    if (vol && after && after.nextSibling !== vol) after.parentNode.insertBefore(vol, after.nextSibling);
    // 2026-12-16: a second paint (an indicator whose data arrives later, like RS Line) used to leave the earlier pane and drawing rows
    // in place on the phone, so each showed twice. Take the old rows off before adding the current ones.
    Array.prototype.slice.call(host.querySelectorAll(".leg-row[data-kind=pane],.leg-row[data-kind=draw]")).forEach(function (n) { if (n.parentNode) n.parentNode.removeChild(n); });
    var html = "";
    paneList().forEach(function (o) {
      html += row("pane", o.id, o.c || "#2962ff", o.n || o.id, "own pane", !!o.hide);
    });
    drawList().forEach(function (d) {
      html += row("draw", d.id, d.color || "#d1d4dc", d.name, "drawing", d.hide);
    });
    if (!html) return;
    var box = doc.createElement("div");
    box.innerHTML = html;
    var timing = host.querySelector(".annotation-timing");
    while (box.firstChild) {
      var n = box.firstChild;
      if (timing) host.insertBefore(n, timing); else host.appendChild(n);
      n.onclick = onRow;
    }
  }

  function onRow(e) {
    e.stopPropagation();
    var rowEl = e.currentTarget, btn = e.target.closest ? e.target.closest("[data-act]") : null;
    var act = btn ? btn.getAttribute("data-act") : "", id = rowEl.getAttribute("data-id"), kind = rowEl.getAttribute("data-kind");
    if (!act) return;
    if (kind === "draw" && root.jhDrawApi) {
      if (act === "eye") root.jhDrawApi.toggle(id);
      else if (act === "x") root.jhDrawApi.remove(id);
      redraw();
      return;
    }
    if (kind === "pane") {
      var o = (root.OSC || []).filter(function (x) { return x.id === id; })[0];
      if (!o) return;
      if (act === "eye") o.hide = !o.hide;
      else if (act === "x") { o.on = false; o.hide = false; }
      paintNow();
      redraw();
    }
  }

  function redraw() {
    if (root.jhRenderLegend) root.jhRenderLegend();
  }

  function wrap() {
    var cur = root.jhInduxLegend;
    if (!cur || cur.__plus) return;
    var w = function () {
      var out = cur.apply(this, arguments);
      try { arrange(doc.getElementById("legend")); } catch (e) {}
      return out;
    };
    w.__plus = 1;
    if (cur.__symx) w.__symx = cur.__symx; // jh-chart-bbfix.js wraps once on its own flag; keep it so the two do not wrap each other forever
    root.jhInduxLegend = w;
    redraw();
  }

  // Redraw the legend when a drawing or a pane indicator comes or goes (the engine redraws it only on crosshair moves and repaints).
  var lastSig = "";
  function sig() {
    return drawList().map(function (d) { return d.id + (d.hide ? "h" : ""); }).join(",") + "|" +
      paneList().map(function (o) { return o.id + (o.hide ? "h" : ""); }).join(",");
  }
  setInterval(function () {
    wrap();
    var s = sig();
    if (s !== lastSig) { lastSig = s; redraw(); }
  }, 400);
  wrap();
})(typeof window !== "undefined" ? window : this);
