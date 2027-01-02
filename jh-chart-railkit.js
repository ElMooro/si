/* JustHodl main chart · icon tool rail (2026-12-17).
 * Khalid (Dec 17): "You added all chart tools to.the second chart but you havent add them to.the main chart".
 * The main chart already draws every tool (jh-chart-engine.js GROUPS), but its left bar used text marks and hid at the
 * screen edge. This module gives the engine's own #rail the second chart's look: black, 44 px, our line icons
 * (JHDrawKit.ICONS), each group showing its last used tool, a click picks that tool, hover or right click lists the rest,
 * and Zoom in / Zoom out under the toggles. The flyout lists each tool with its icon and a pin that puts it on the
 * bottom row's quick tools (jh-chart-quickbar.js, same favourites). The rail and the bottom row hide until hover at the
 * screen edge (jh-chart-autohide.js); on a phone the ✎ tab on the left edge shows them (Khalid 2026-12-17 "Hide until hover").
 * The engine rewrites #rail and #fly on every tool change, so an observer decorates them again; no engine handler is
 * replaced, every button still runs the engine's own code. */
(function (root) {
  "use strict";
  if (root.JHChartRailkit) return;
  var doc = root.document, LKEY = "jh-rail-last";
  var BOTTOM = { mag: "magnet", stay: "stay", lock: "lock", hide: "eye", und: "undo", red: "redo", clr: "trash", objb: "tree", vpb: "vp", csv: "csv" };
  var NAMES = { mag: "Magnet", stay: "Stay in drawing mode", lock: "Lock drawings", hide: "Hide drawings", und: "Undo (Ctrl+Z)", red: "Redo (Ctrl+Y)",
    clr: "Delete every drawing", objb: "Object tree", vpb: "Volume profile", csv: "Export CSV" };
  var FALLBACK = { cursor: "arrowc", cross: "cross", dot: "dot", eraser: "eraser", zoom: "zoomt" };

  function icons() { return (root.JHDrawKit && root.JHDrawKit.ICONS) || null; }
  function toolList() {
    var Q = root.JHChartQuickbar; return (Q && Q.TOOLS) || [];
  }
  function iconFor(toolId) {
    var I = icons(), T = toolList(), id = FALLBACK[toolId];
    for (var i = 0; i < T.length && !id; i++) if (T[i][0] === toolId) id = T[i][2];
    return (I && id && I[id]) || null;
  }
  function nameFor(toolId, fallback) {
    var T = toolList();
    for (var i = 0; i < T.length; i++) if (T[i][0] === toolId) return T[i][1];
    return fallback || toolId;
  }
  function groups() { try { return typeof root.jhChartTools === "function" ? root.jhChartTools() : []; } catch (e) { return []; } }
  function groupById(id) { var g = groups(); for (var i = 0; i < g.length; i++) if (g[i].id === id) return g[i]; return null; }
  function groupByName(n) { var g = groups(); for (var i = 0; i < g.length; i++) if (g[i].n === n) return g[i]; return null; }
  function current() { try { return typeof root.jhGetTool === "function" ? root.jhGetTool() : ""; } catch (e) { return ""; } }
  function lastMap() { try { var o = JSON.parse(root.localStorage.getItem(LKEY) || "{}"); return o && typeof o === "object" ? o : {}; } catch (e) { return {}; } }
  function remember(gid, t) { var o = lastMap(); o[gid] = t; try { root.localStorage.setItem(LKEY, JSON.stringify(o)); } catch (e) {} }
  // the tool a group button shows: the one in use, else the last one used in that group, else its first
  // the bottom-row pin is a small bar, not a star: the star beside it is the Khalid menu's (jh-chart-khalid.js)
  var PIN = '<svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true"><rect x="2" y="10.5" width="12" height="3" rx="1" fill="currentColor"/><path d="M8 2.5v6M5.5 6 8 8.5 10.5 6" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/></svg>';
  function shownTool(g) {
    if (!g || !g.tools.length) return "";
    var cur = current(), has = function (t) { return g.tools.some(function (x) { return x[0] === t; }); };
    if (cur && has(cur)) { if (lastMap()[g.id] !== cur) remember(g.id, cur); return cur; }
    var l = lastMap()[g.id]; if (l && has(l)) return l;
    return g.tools[0][0];
  }
  function canHover() { try { return root.matchMedia("(hover:hover) and (pointer:fine)").matches; } catch (e) { return true; } }

  var CSS =
    "#rail.rail{width:44px;flex:0 0 44px;padding:4px 0;gap:1px;overflow-y:auto;overflow-x:hidden;scrollbar-width:none}" +
    "#rail.rail::-webkit-scrollbar{display:none}" +
    "#rail.rail .gbtn{width:36px;height:32px;display:flex;align-items:center;justify-content:center;border-radius:6px;padding:0;line-height:normal;overflow:visible;flex:none;font-size:11px}" +
    "#rail.rail .gbtn svg{display:block;pointer-events:none}" +
    "#rail.rail .gbtn .more{position:absolute;right:2px;bottom:3px;width:5px;height:5px;border-right:1.5px solid #555;border-bottom:1.5px solid #555;pointer-events:none}" +
    "#rail.rail .sep{width:26px;margin:4px 0}" +
    "html:not([data-theme=light]) #rail.rail{background:#000;border-right:1px solid #1a1d22}" +
    "html:not([data-theme=light]) #rail.rail .gbtn{color:#c9ccd1;background:transparent}" +
    "html:not([data-theme=light]) #rail.rail .gbtn:hover{background:#15181d;color:#fff}" +
    "html:not([data-theme=light]) #rail.rail .gbtn.on{color:#39ff14;background:rgba(57,255,20,.10)}" +
    "html:not([data-theme=light]) #rail.rail .sep{background:#1f232a}" +
    "html:not([data-theme=light]) #fly{background:#050505;border-color:#1f2a1f;box-shadow:0 14px 34px rgba(0,0,0,.75)}" +
    "#fly button[data-rk]{display:flex!important;align-items:center;gap:10px;padding:6px 12px!important;font:12px 'IBM Plex Sans',system-ui,sans-serif}" +
    "#fly button[data-rk] .i{display:inline-flex;width:18px;flex:none;color:#9aa39a}" +
    "#fly button[data-rk].on .i{color:#39ff14}" +
    "#fly button[data-rk] .st{margin-left:auto;padding-left:14px;color:#4a524a;font-size:14px;cursor:pointer}" +
    "#fly button[data-rk] .st.on{color:#39ff14}" +
    "#fly button[data-rk] .st:hover{color:#fff}" +
    "html:not([data-theme=light]) #fly button[data-rk]{color:#d8e8d8}" +
    "html:not([data-theme=light]) #fly button[data-rk]:hover,html:not([data-theme=light]) #fly button[data-rk].on{background:#0d1a0d;color:#39ff14}" +
    // the phone keeps the tools: a slimmer rail on the left and the bottom row (ranges, quick tools) without the panels
    // phone: the tool rail and the bottom row stay hidden until the ✎ tab on the left edge is tapped (Khalid 2026-12-17 "Hide until hover")
    "#jhrk-tab{display:none}" +
    "@media(max-width:720px){" +
    "#app:not(.chart-only) #rail.rail{width:38px;flex-basis:38px}" +
    "html.jhrk-tools #app:not(.chart-only) #rail.rail{display:flex!important}" +
    "#rail.rail .gbtn{width:32px;height:30px}" +
    "#rail.rail #btn-desks-rail{width:32px;font-size:9px}" +
    "html.jhrk-tools #app #dock{display:block!important}" +
    "#app #dock #dockbody{display:none!important}" +
    "#app #dock #dtabs>button[data-d]{display:none}" +
    "#jhqb .clk{display:none}" +
    "#jhrk-tab{display:flex;position:fixed;left:0;top:46%;z-index:40;width:20px;height:44px;align-items:center;justify-content:center;padding:0;border:1px solid #2a2f36;border-left:0;border-radius:0 8px 8px 0;background:#000;color:#9aa3ad;font-size:13px;cursor:pointer}" +
    "html.jhrk-tools #jhrk-tab{left:38px;color:#39ff14}" +
    "}";

  function css() {
    if (doc.getElementById("jhrk-css")) return;
    var st = doc.createElement("style"); st.id = "jhrk-css"; st.textContent = CSS;
    (doc.head || doc.documentElement).appendChild(st);
  }

  var busy = false;
  function decorateRail() {
    var rail = doc.getElementById("rail"); if (!rail || busy) return false;
    var I = icons(); if (!I) return false;
    busy = true;
    try {
      rail.querySelectorAll("[data-g]").forEach(function (b) {
        var g = groupById(b.getAttribute("data-g")); if (!g) return;
        var t = shownTool(g), svg = iconFor(t); if (!svg) return;
        if (b.querySelector("svg")) return;   // the engine redraws the rail with text marks on every change; ours are done
        b.setAttribute("data-rk", t);
        b.innerHTML = svg + '<i class="more"></i>';
        var nm = nameFor(t, t);
        b.title = nm + " · " + g.n + (canHover() ? " (click picks it; hover or right click for the rest)" : "");
        b.setAttribute("aria-label", nm + ", " + g.n);
      });
      Object.keys(BOTTOM).forEach(function (id) {
        var b = doc.getElementById(id); if (!b || b.parentNode !== rail) return;
        if (b.querySelector("svg")) return;
        var on = /\bon\b/.test(b.className), key = BOTTOM[id];
        if (id === "lock") key = on ? "lock" : "unlock";
        if (id === "hide") key = on ? "eyeoff" : "eye";
        if (id === "mag" && /M\+/.test(b.textContent || "")) key = "mplus";
        if (!I[key]) return;
        var magTxt = id === "mag" ? (b.textContent || "") : "";
        b.setAttribute("data-rk", key);
        b.innerHTML = I[key];
        b.title = id === "mag" ? (magTxt === "M+" ? "Magnet: open, high, low, close" : on ? "Magnet: close" : "Magnet off") + " (click to cycle)" : NAMES[id];
        b.setAttribute("aria-label", b.title);
      });
      // Zoom in and Zoom out under the toggles, as on the second chart (they press the engine's own + and - buttons)
      if (!rail.querySelector('[data-rk-zoom="in"]')) {
        var anchor = doc.getElementById("hide");
        [["in", "zin", "Zoom in", "btn-zp"], ["out", "zout", "Zoom out", "btn-zm"]].forEach(function (z) {
          var zb = doc.createElement("button"); zb.type = "button"; zb.className = "gbtn"; zb.setAttribute("data-rk-zoom", z[0]);
          zb.title = z[2]; zb.setAttribute("aria-label", z[2]); zb.innerHTML = I[z[1]];
          zb.onclick = function (e) { e.stopPropagation(); var t = doc.getElementById(z[3]); if (t) t.click(); };
          if (anchor && anchor.parentNode === rail) { rail.insertBefore(zb, anchor.nextSibling); anchor = zb; } else rail.appendChild(zb);
        });
      }
    } finally { busy = false; }
    try { if (root.JHChartQuickbar && root.JHChartQuickbar.sync) root.JHChartQuickbar.sync(); } catch (e) {}
    return true;
  }

  function decorateFly() {
    var fly = doc.getElementById("fly"); if (!fly) return;
    var lab = fly.querySelector(".lab"); if (!lab) return;
    var g = groupByName(lab.textContent || ""); if (!g) return;
    var Q = root.JHChartQuickbar, favs = Q && Q.favs ? Q.favs() : [];
    fly.querySelectorAll("button[data-t]").forEach(function (b) {
      if (b.hasAttribute("data-rk")) return;
      var t = b.getAttribute("data-t"), svg = iconFor(t), nm = nameFor(t, (b.textContent || "").replace(/^\S+\s+/, ""));
      b.setAttribute("data-rk", t);
      b.setAttribute("data-rk-g", g.id);
      b.innerHTML = '<span class="i">' + (svg || "") + "</span><span>" + nm + "</span>" +
        (Q ? '<span class="st' + (favs.indexOf(t) >= 0 ? " on" : "") + '" data-star="' + t + '" title="Pin to the bottom row" role="button" aria-label="Pin to the bottom row">' + PIN + "</span>" : "");
    });
  }

  function bind() {
    var rail = doc.getElementById("rail"), fly = doc.getElementById("fly");
    if (!rail || !fly) return false;
    // a click on a group picks the tool it shows (hover or right click lists the rest); a touch screen keeps the list on tap
    rail.addEventListener("click", function (e) {
      var b = e.target.closest && e.target.closest("[data-g]");
      if (!b || !canHover() || typeof root.jhSetTool !== "function") return;
      var t = b.getAttribute("data-rk"); if (!t) return;
      e.stopPropagation(); e.preventDefault();
      root.jhSetTool(t);
    }, true);
    rail.addEventListener("contextmenu", function (e) {
      var b = e.target.closest && e.target.closest("[data-g]"); if (!b) return;
      e.preventDefault(); if (typeof b.onclick === "function") b.onclick.call(b, e);
    });
    fly.addEventListener("click", function (e) {
      var s = e.target.closest && e.target.closest("[data-star]");
      if (s) {
        e.stopPropagation(); e.preventDefault();
        var Q = root.JHChartQuickbar; if (!Q) return;
        var id = s.getAttribute("data-star"), a = Q.favs(), i = a.indexOf(id);
        if (i >= 0) a.splice(i, 1); else a.push(id);
        Q.setFavs(a); s.classList.toggle("on", i < 0); if (Q.repaint) Q.repaint();
        return;
      }
      var b = e.target.closest && e.target.closest("button[data-t]");
      if (b && b.getAttribute("data-rk-g")) remember(b.getAttribute("data-rk-g"), b.getAttribute("data-t"));
    }, true);
    new MutationObserver(function () { decorateRail(); }).observe(rail, { childList: true });
    new MutationObserver(function () { decorateFly(); }).observe(fly, { childList: true });
    return true;
  }

  // a tool picked from anywhere (rail, quick row, flyout, code) becomes its group's shown tool
  function rememberTool(t) {
    try {
      (root.jhChartTools() || []).forEach(function (g) {
        if ((g.tools || []).some(function (x) { return x[0] === t; })) remember(g.id, t);
      });
    } catch (e) {}
  }
  function wrapSet() {
    var f = root.jhSetTool;
    if (typeof f !== "function" || f.__jhrk) return;
    var w = function (t) { var r = f.apply(this, arguments); if (typeof t === "string") rememberTool(t); return r; };
    w.__jhrk = 1;
    root.jhSetTool = w;
  }

  // phone: one tap on the ✎ tab shows the tool rail and the bottom row, a second tap hides them
  function phoneTab() {
    if (doc.getElementById("jhrk-tab") || !doc.body) return;
    var b = doc.createElement("button");
    b.id = "jhrk-tab"; b.type = "button"; b.textContent = "\u270E";
    b.title = "Drawing tools"; b.setAttribute("aria-label", "Show drawing tools");
    b.onclick = function () {
      var h = doc.documentElement, on = !h.classList.contains("jhrk-tools");
      h.classList.toggle("jhrk-tools", on);
      b.setAttribute("aria-label", on ? "Hide drawing tools" : "Show drawing tools");
      try { root.dispatchEvent(new Event("resize")); } catch (e) {}
    };
    doc.body.appendChild(b);
  }

  function boot() {
    if (!/\/chart(\.html)?$/i.test(String(root.location.pathname || ""))) return;
    css();
    phoneTab();
    var n = 0;
    (function wait() {
      var rail = doc.getElementById("rail");
      if (rail && rail.querySelector("[data-g]") && icons() && typeof root.jhChartTools === "function") {
        if (!rail.__jhrk) { rail.__jhrk = 1; bind(); wrapSet(); }
        decorateRail();
        // the chart sizes itself to the room the rail and the bottom row leave
        try { root.dispatchEvent(new Event("resize")); } catch (e) {}
        return;
      }
      if (++n < 160) setTimeout(wait, 250);
    })();
  }

  root.JHChartRailkit = { VERSION: "1.0.3", decorate: decorateRail, rememberTool: rememberTool, decorateFly: decorateFly, shownTool: shownTool, iconFor: iconFor, BOTTOM: BOTTOM };
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", boot); else boot();
})(typeof window !== "undefined" ? window : this);
