/* jh-chart-switch.js -- a layout menu in the top bar of both charts: "Main chart ▾" / "Second chart ▾".
 *
 * Khalid (Dec 16 2026, 15:40 UTC, with a photo of a layout name and "Save" under it): "Where it says simple i want a drop
 * down menu like thag where i can switch betwen my main chart and 2nd chart."
 *
 *   - chart.html shows "Main chart ▾", chart-pro.html shows "Second chart ▾"; the small line under the name says the
 *     choice is saved. The menu switches to the other chart and keeps the symbol on screen (chart.html?s=SYM <->
 *     chart-pro.html?s=SYM), can open the other chart in a new tab, and marks which chart opens first.
 *   - On the main chart, "Second chart" opens the second chart window that VIP > Second chart already opens (jh-chart-vip.js,
 *     window.jhSecondChart): chart-pro over the main chart on the same symbol, so the main chart stays loaded underneath
 *     (this also keeps the desktop app's home tab on chart.html). Inside that window, "Main chart" closes it.
 *     Opened on its own (chart-pro.html in a tab), "Main chart" goes to chart.html?s=SYM.
 *   - The last chart picked is remembered (localStorage "jh-chart-layout"). A bare /chart.html (no ?query, no #hash) whose
 *     saved pick is the second chart opens the second chart window as soon as the main chart is ready; links that name a
 *     symbol and chart-pro itself never jump.
 *   - Look: black, fluorescent green; nothing copied from any other product.
 */
(function (root) {
  "use strict";
  var doc = root.document;
  if (!doc || root.JHChartSwitch) return;
  var KEY = "jh-chart-layout";
  var CH = { main: { name: "Main chart", path: "/chart.html" }, pro: { name: "Second chart", path: "/chart-pro.html" } };

  function here() {
    var p = String((root.location && root.location.pathname) || "");
    if (/chart-pro(\.html)?$/i.test(p)) return "pro";
    if (/\/chart(\.html)?$/i.test(p)) return "main";
    return "";
  }
  function saved() { try { var v = root.localStorage.getItem(KEY); return v === "pro" || v === "main" ? v : ""; } catch (e) { return ""; } }
  function save(v) { try { root.localStorage.setItem(KEY, v); } catch (e) {} }

  // the main chart page holding this chart-pro in its second chart window, or null
  function host() {
    try { var p = root.parent; if (p && p !== root && p.jhSecondChart && typeof p.jhSecondChart.close === "function") return p; } catch (e) {}
    return null;
  }
  function symbol() {
    try {
      if (here() === "pro") {
        /* chart-pro declares "const State": a global name but not a window property */
        var S = typeof State !== "undefined" ? State : root.State; // eslint-disable-line no-undef
        var t = S && (S.activeTicker || (S._charts && S._charts[S.activeChartPane || 0] && S._charts[S.activeChartPane || 0].ticker));
        if (t) return String(t);
      } else {
        if (typeof root.jhGetView === "function") { var v = root.jhGetView(); if (v && (v.sym || v.symbol || v.active)) return String(v.sym || v.symbol || v.active); }
        var chip = doc.getElementById("symchip-id"); if (chip && chip.textContent.trim()) return chip.textContent.trim();
      }
    } catch (e) {}
    try { var q = new URLSearchParams(root.location.search); return q.get("s") || q.get("symbol") || q.get("ticker") || ""; } catch (e) { return ""; }
  }
  function urlFor(which, sym) {
    var u = CH[which].path;
    return sym ? u + "?s=" + encodeURIComponent(sym) : u;
  }
  // A bare /chart.html whose saved pick is the second chart opens the second chart window once the main chart is ready.
  function startsOnSecond(loc, pick) {
    if (!loc || pick !== "pro") return false;
    if (!/\/chart(\.html)?$/i.test(String(loc.pathname || ""))) return false;
    if (loc.search || (loc.hash && loc.hash !== "#")) return false;
    return true;
  }
  // switch to a chart: returns what was done ("window", "close", "go", "")
  function go(to) {
    var cur = here();
    if (!to || to === cur) return "";
    if (cur === "main" && to === "pro" && root.jhSecondChart && typeof root.jhSecondChart.open === "function") { root.jhSecondChart.open(); return "window"; }
    var h = cur === "pro" && to === "main" ? host() : null;
    if (h) { h.jhSecondChart.close(); return "close"; }
    root.location.href = urlFor(to, symbol());
    return "go";
  }

  var CSS =
    "#jhcs{position:relative;display:inline-flex;align-items:center;flex:none;margin:0 6px;font-family:'IBM Plex Sans',system-ui,sans-serif;z-index:60}" +
    "#jhcs>button{display:flex;align-items:center;gap:6px;background:#000;border:1px solid #1f2a1f;border-radius:6px;color:#e8ffe8;cursor:pointer;padding:2px 9px 2px 10px;height:34px;min-width:118px}" +
    "#jhcs>button:hover,#jhcs.on>button{border-color:#39ff14}" +
    "#jhcs .n{display:flex;flex-direction:column;align-items:flex-start;line-height:1.05}" +
    "#jhcs .n b{font-size:13px;font-weight:600;white-space:nowrap}" +
    "#jhcs .n small{font-size:10px;color:#39ff14;letter-spacing:.02em}" +
    "#jhcs .c{color:#8a968a;font-size:11px;margin-left:auto}" +
    "#jhcs-m{display:none;position:fixed;z-index:2147483000;min-width:240px;background:#050505;border:1px solid #1f2a1f;border-radius:8px;box-shadow:0 12px 30px rgba(0,0,0,.7);padding:6px 0}" +
    "#jhcs-m.on{display:block}" +
    "#jhcs-m button{display:flex;align-items:center;gap:10px;width:100%;background:none;border:0;color:#d8e8d8;cursor:pointer;font:13px 'IBM Plex Sans',system-ui,sans-serif;padding:8px 14px;text-align:left}" +
    "#jhcs-m button:hover{background:#0d1a0d;color:#fff}" +
    "#jhcs-m button .k{width:14px;color:#39ff14}" +
    "#jhcs-m button small{margin-left:auto;color:#6f7b6f;font-size:11px}" +
    "#jhcs-m hr{border:0;border-top:1px solid #1a1f1a;margin:5px 0}" +
    "#jhcs-m .h{padding:4px 14px 6px;color:#6f7b6f;font:600 10px 'IBM Plex Mono',monospace;letter-spacing:.08em;text-transform:uppercase}" +
    "@media(max-width:700px){#jhcs>button{min-width:0;padding:2px 7px}#jhcs .n small{display:none}}";

  var box = null;
  function build() {
    var cur = here(); if (!cur) return null;
    var other = cur === "main" ? "pro" : "main";
    var st = doc.createElement("style"); st.id = "jhcs-css"; st.textContent = CSS; (doc.head || doc.documentElement).appendChild(st);
    box = doc.createElement("div"); box.id = "jhcs";
    box.innerHTML =
      '<button type="button" aria-haspopup="menu" aria-expanded="false" title="Switch between the main chart and the second chart">' +
      '<span class="n"><b>' + CH[cur].name + '</b><small>Saved</small></span><span class="c">▾</span></button>' +
      '<div class="m" id="jhcs-m" role="menu">' +
      '<div class="h">Charts</div>' +
      '<button type="button" role="menuitem" data-go="main"><span class="k">' + (cur === "main" ? "✓" : "") + '</span>Main chart<small>chart</small></button>' +
      '<button type="button" role="menuitem" data-go="pro"><span class="k">' + (cur === "pro" ? "✓" : "") + '</span>Second chart<small>chart pro</small></button>' +
      '<hr><button type="button" role="menuitem" data-tab="' + other + '"><span class="k">↗</span>Open ' + CH[other].name.toLowerCase() + ' in a new tab</button>' +
      '<button type="button" role="menuitem" data-start="1"><span class="k"></span><span class="st"></span></button>' +
      "</div>";
    var btn = box.querySelector("button"), menu = box.querySelector(".m");
    function paintStart() {
      var s = saved() || "main", el = menu.querySelector("[data-start] .st"), k = menu.querySelector("[data-start] .k");
      el.textContent = s === cur ? CH[cur].name + " opens first" : "Open " + CH[cur].name.toLowerCase() + " first";
      k.textContent = s === cur ? "★" : "☆";
      box.querySelector(".n small").textContent = s === cur ? "Saved" : "Save";
    }
    paintStart();
    /* the menu lives on <body> with a fixed position: the chart's top bars make their own layers, and a menu inside them
       would sit under the chart tab row */
    if (doc.body) doc.body.appendChild(menu);
    function toggle(on) {
      box.classList.toggle("on", on); menu.classList.toggle("on", on); btn.setAttribute("aria-expanded", on ? "true" : "false");
      if (on) {
        try {
          var r = btn.getBoundingClientRect(), w = root.innerWidth || 1200;
          menu.style.top = Math.round(r.bottom + 4) + "px";
          menu.style.left = Math.round(Math.max(4, Math.min(r.left, w - 250))) + "px";
        } catch (e) {}
      }
    }
    btn.addEventListener("click", function (e) { e.stopPropagation(); toggle(!box.classList.contains("on")); });
    menu.addEventListener("click", function (e) {
      var b = e.target.closest("button"); if (!b) return;
      e.stopPropagation();
      if (b.hasAttribute("data-go")) {
        var to = b.getAttribute("data-go"); save(to); toggle(false); paintStart();
        go(to);
      } else if (b.hasAttribute("data-tab")) {
        toggle(false); root.open(urlFor(b.getAttribute("data-tab"), symbol()), "_blank", "noopener");
      } else if (b.hasAttribute("data-start")) {
        save(cur); paintStart();
      }
    });
    doc.addEventListener("click", function (e) { if (box.classList.contains("on") && !box.contains(e.target) && !menu.contains(e.target)) toggle(false); });
    doc.addEventListener("keydown", function (e) { if (e.key === "Escape" && box.classList.contains("on")) toggle(false); });
    return box;
  }

  function place() {
    if (doc.getElementById("jhcs")) return true;
    var cur = here(); if (!cur) return true;
    var anchor, before = null;
    if (cur === "main") {
      // after the symbol block (symbol, compare, data), before the chart tabs
      anchor = doc.getElementById("tv-symwrap");
      if (!anchor) return false;
      var el = build(); if (!el) return true;
      anchor.appendChild(el);
    } else {
      anchor = doc.getElementById("layout-switcher");
      if (!anchor || !anchor.parentNode) return false;
      var el2 = build(); if (!el2) return true;
      anchor.parentNode.insertBefore(el2, anchor);
    }
    return true;
  }

  var api = { here: here, saved: saved, save: save, urlFor: urlFor, startsOnSecond: startsOnSecond, go: go, host: host, symbol: symbol, place: place, CH: CH };
  root.JHChartSwitch = api;

  // a bare /chart.html whose saved pick is the second chart: open the second chart window once the main chart has a symbol
  function startSecond() {
    var n = 0, t = setInterval(function () {
      var a = root.jhActive;
      if (root.jhSecondChart && typeof root.jhSecondChart.open === "function" && typeof a === "string" && a.trim()) { clearInterval(t); root.jhSecondChart.open(); }
      else if (++n > 240) clearInterval(t);
    }, 250);
  }
  function boot() {
    if (!place()) { var n = 0, t = setInterval(function () { if (place() || ++n > 60) clearInterval(t); }, 250); }
    try { if (here() === "main" && startsOnSecond(root.location, saved())) startSecond(); } catch (e) {}
  }
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", boot); else boot();
})(typeof window !== "undefined" ? window : this);
