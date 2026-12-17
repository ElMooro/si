/* jh-reskin-skip */
/* jh-chart-quickbar.js 1.2.0 -- the main chart's bottom bar: go to date, your quick drawing tools, local time.
 *
 * 1.2.0 (Khalid, Dec 17 2026 21:27 UTC, photo of the range row): "remove the chart tools and the time from that lower band".
 * The strip is no longer put in the range row (#dtabs) on the main chart, and any copy left there is removed.
 * Go to date stays in the top bar (the calendar box, #goto); every drawing tool stays on the left rail (#rail).
 * The tools list and pick / goToDate stay for other pages and tests.
 *
 * Khalid (Dec 16 2026, 15:40 UTC, with photos of a bottom bar: ranges, a go-to-date button, a row of drawing tools and
 * the time with its UTC offset): "add all tools and bottom and left to my chart and chart pro".
 * The main chart already has the ranges at the bottom left (#rngbar) and every drawing tool on the left rail (#rail).
 * This puts, right after the ranges in the bottom bar (#dtabs):
 *   - a calendar button that opens a date picker and moves the chart there (uses the engine's own #goto handler)
 *   - your quick tools, one press each (window.jhSetTool); "⋯" lists every tool, the star adds or removes a quick tool
 *     (kept in this browser, localStorage "jh-qb-favs")
 *   - the time where you are, with its UTC offset (e.g. 10:38:02 UTC-6)
 * Icons come from jh-draw-kit.js (JHDrawKit.ICONS, our own line drawings). The engine redraws #dtabs on every tab press,
 * so an observer puts the strip back. Look: black, fluorescent green.
 */
(function (root) {
  "use strict";
  var doc = root.document;
  if (!doc || root.JHChartQuickbar) return;
  var KEY = "jh-qb-favs";
  // [engine tool id, name, icon id in JHDrawKit.ICONS] -- ids are the engine's (jh-chart-engine.js GROUPS)
  // every tool the main chart's engine has, in its groups' order (2026-12-17: the full set, as on the second chart)
  var TOOLS = [
    ["cursor", "Cursor", "arrowc"], ["cross", "Crosshair", "cross"], ["dot", "Dot", "dot"], ["eraser", "Eraser", "eraser"], ["zoom", "Zoom", "zoomt"],
    ["trend", "Trend line", "trend"], ["ray", "Ray", "ray"], ["infoline", "Info line", "info"], ["extended", "Extended line", "ext"],
    ["hline", "Horizontal line", "hline"], ["hray", "Horizontal ray", "hray"], ["vline", "Vertical line", "vline"],
    ["crossline", "Cross line", "crossl"], ["angle", "Trend angle", "angle"],
    ["channel", "Parallel channel", "chan"], ["disjoint", "Disjoint channel", "disj"], ["flattop", "Flat top/bottom", "flat"], ["regtrend", "Regression trend", "reg"],
    ["pitchfork", "Pitchfork", "fork"], ["schiff", "Schiff pitchfork", "schiff"],
    ["fib", "Fib retracement", "fib"], ["fibext", "Fib extension", "fibx"], ["fibfan", "Fib fan", "ffan"], ["fibtz", "Fib time zones", "ftz"],
    ["fibarc", "Fib arcs", "farc"], ["fibch", "Fib channel", "fch"], ["gannfan", "Gann fan", "gfan"], ["gannbox", "Gann box", "gbox"],
    ["rect", "Rectangle", "rect"], ["rrect", "Rotated rectangle", "rrect"], ["ellipse", "Ellipse", "ell"], ["circle", "Circle", "circ"],
    ["triangle", "Triangle", "tri"], ["polyline", "Polyline", "path"], ["arc", "Arc", "arc"],
    ["rtop", "Rounding top", "rtop"], ["rbot", "Rounding bottom", "rbot"], ["resz", "Resistance area", "resz"], ["supz", "Support area", "supz"],
    ["text", "Text", "text"], ["callout", "Callout", "callout"], ["pricelbl", "Price label", "plabel"], ["note", "Note", "note"],
    ["flag", "Flag", "flag"], ["arrow", "Arrow", "arrow"], ["arrowmark", "Arrow marker", "amark"], ["sticker", "Smile sticker", "sticker"],
    ["measure", "Measure", "measure"], ["prange", "Price range", "prange"], ["drange", "Date range", "drange"], ["dprange", "Date and price range", "dprange"],
    ["longpos", "Long position", "longp"], ["shortpos", "Short position", "shortp"], ["frvp", "Fixed range volume profile", "frvp"],
    ["brush", "Brush", "brush"], ["highlight", "Highlighter", "hl"],
    ["xabcd", "XABCD pattern", "xabcd"], ["hs", "Head and shoulders", "hs"], ["elliott", "Elliott impulse", "ell5"], ["gartley", "Gartley", "gart"], ["abcd", "ABCD pattern", "abcd"],
    ["avwap", "Anchored VWAP", "avwap"], ["cyclic", "Cyclic lines", "cyc"], ["path", "Path", "path"], ["curve", "Curve", "curve"],
    ["buy", "Buy mark", "buy"], ["sell", "Sell mark", "sell"], ["fibwedge", "Fib wedge", "fwedge"]
  ];

  var DEF = ["longpos", "shortpos", "prange", "drange", "fib", "fibext", "measure", "cross", "channel", "rect", "vline", "hline",
    "trend", "ray", "pitchfork", "xabcd", "brush", "text"];
  var BY = {}; TOOLS.forEach(function (t) { BY[t[0]] = t; });

  function favs() {
    try { var a = JSON.parse(root.localStorage.getItem(KEY) || "null"); if (Array.isArray(a)) return a.filter(function (x) { return BY[x]; }); } catch (e) {}
    return DEF.slice();
  }
  function setFavs(a) { try { root.localStorage.setItem(KEY, JSON.stringify(a)); } catch (e) {} }
  function pad(n) { return (n < 10 ? "0" : "") + n; }
  function clockText(d) {
    d = d || new Date();
    var off = -d.getTimezoneOffset(), h = Math.trunc(off / 60), m = Math.abs(off % 60);
    var tz = "UTC" + (off === 0 ? "" : (off > 0 ? "+" : "-") + Math.abs(h) + (m ? ":" + pad(m) : ""));
    return pad(d.getHours()) + ":" + pad(d.getMinutes()) + ":" + pad(d.getSeconds()) + " " + tz;
  }
  function icon(id) {
    var K = root.JHDrawKit && root.JHDrawKit.ICONS;
    return (K && K[id]) || '<b style="font:600 10px IBM Plex Mono,monospace">' + String(id).slice(0, 2).toUpperCase() + "</b>";
  }

  var CSS =
    "#jhqb{display:inline-flex;align-items:stretch;flex:none;gap:0;margin-right:6px;padding-right:6px;border-right:1px solid var(--line,#1c1f26)}" +
    "#jhqb button{display:inline-flex;align-items:center;justify-content:center;min-width:28px;padding:0 4px!important;color:#9aa39a!important;background:none;border:0;cursor:pointer}" +
    "#jhqb button:hover{color:#fff!important;background:#0d1a0d}" +
    "#jhqb button.on{color:#39ff14!important;background:#071407;border-top:0!important;box-shadow:inset 0 -2px 0 #39ff14}" +
    "#jhqb .sep{width:1px;background:var(--line,#1c1f26);margin:5px 4px}" +
    "#jhqb .clk{display:inline-flex;align-items:center;padding:0 8px;color:#cfd8cf;font:12px 'IBM Plex Mono',monospace;white-space:nowrap;font-variant-numeric:tabular-nums}" +
    "#jhqb input[type=date]{position:absolute;opacity:0;pointer-events:none;width:1px;height:1px}" +
    "#jhqb-pick{position:fixed;z-index:9990;background:#050505;border:1px solid #1f2a1f;border-radius:8px;box-shadow:0 14px 34px rgba(0,0,0,.75);padding:8px;width:300px;max-height:60vh;overflow:auto;font:12px 'IBM Plex Sans',system-ui,sans-serif;color:#d8e8d8}" +
    "#jhqb-pick .h{display:flex;align-items:center;justify-content:space-between;padding:2px 6px 8px;color:#6f7b6f;font:600 10px 'IBM Plex Mono',monospace;letter-spacing:.08em;text-transform:uppercase}" +
    "#jhqb-pick .h button{background:none;border:0;color:#39ff14;cursor:pointer;font:11px 'IBM Plex Sans',sans-serif}" +
    "#jhqb-pick .r{display:flex;align-items:center;gap:8px;padding:5px 6px;border-radius:5px;cursor:pointer}" +
    "#jhqb-pick .r:hover{background:#0d1a0d}" +
    "#jhqb-pick .r .i{color:#9aa39a;display:inline-flex}" +
    "#jhqb-pick .r .s{margin-left:auto;background:none;border:0;cursor:pointer;color:#4a524a;font-size:14px}" +
    "#jhqb-pick .r .s.on{color:#39ff14}";

  var strip = null, cur = "", clockTimer = null;
  function paintTools() {
    if (!strip) return;
    var box = strip.querySelector(".tools");
    box.innerHTML = favs().map(function (id) {
      var t = BY[id];
      return '<button type="button" data-qt="' + id + '" title="' + t[1] + '" aria-label="' + t[1] + '"' + (cur === id ? ' class="on"' : "") + ">" + icon(t[2]) + "</button>";
    }).join("");
  }
  function pick(id) {
    if (typeof root.jhSetTool !== "function") return false;
    var ok = root.jhSetTool(id);
    cur = ok ? (id === "cross" || id === "cursor" || id === "dot" ? "" : id) : cur;
    paintTools();
    return ok;
  }
  // the engine's own tool (picked on the left bar or a key) lights the same quick button
  function sync() {
    var t = typeof root.jhGetTool === "function" ? root.jhGetTool() : cur;
    t = (t === "cross" || t === "cursor" || t === "dot") ? "" : (t || "");
    if (t !== cur) { cur = t; paintTools(); }
  }
  function goToDate(iso) {
    var g = doc.getElementById("goto");
    if (!g || !iso) return false;
    g.value = iso;
    if (typeof g.onchange === "function") g.onchange.call(g, { type: "change" });
    else g.dispatchEvent(new Event("change"));
    return true;
  }
  function closePick() { var p = doc.getElementById("jhqb-pick"); if (p) p.remove(); }
  function openPick(anchor) {
    closePick();
    var f = favs(), p = doc.createElement("div"); p.id = "jhqb-pick";
    p.innerHTML = '<div class="h"><span>Every tool · star = quick bar</span><button type="button" data-reset="1">Usual set</button></div>' +
      TOOLS.map(function (t) {
        return '<div class="r" data-qt="' + t[0] + '"><span class="i">' + icon(t[2]) + "</span>" + t[1] +
          '<button type="button" class="s' + (f.indexOf(t[0]) >= 0 ? " on" : "") + '" data-star="' + t[0] + '" aria-label="Quick tool">★</button></div>';
      }).join("");
    doc.body.appendChild(p);
    var r = anchor.getBoundingClientRect();
    p.style.left = Math.max(6, Math.min(r.left, root.innerWidth - 310)) + "px";
    p.style.bottom = Math.max(6, root.innerHeight - r.top + 6) + "px";
    p.addEventListener("click", function (e) {
      e.stopPropagation();
      var s = e.target.closest("[data-star]"), rs = e.target.closest("[data-reset]"), row = e.target.closest("[data-qt]");
      if (rs) { setFavs(DEF.slice()); paintTools(); closePick(); return; }
      if (s) {
        var id = s.getAttribute("data-star"), a = favs(), i = a.indexOf(id);
        if (i >= 0) a.splice(i, 1); else a.push(id);
        setFavs(a); s.classList.toggle("on", i < 0); paintTools(); return;
      }
      if (row) { pick(row.getAttribute("data-qt")); closePick(); }
    });
  }

  function build() {
    if (!doc.getElementById("jhqb-css")) { var st = doc.createElement("style"); st.id = "jhqb-css"; st.textContent = CSS; (doc.head || doc.documentElement).appendChild(st); }
    strip = doc.createElement("span"); strip.id = "jhqb";
    strip.innerHTML =
      '<button type="button" data-cal="1" title="Go to a date" aria-label="Go to a date">' + icon("cal") + '</button><input type="date" tabindex="-1" aria-hidden="true">' +
      '<span class="sep"></span><span class="tools" style="display:inline-flex"></span>' +
      '<button type="button" data-more="1" title="Every drawing tool" aria-label="Every drawing tool">' + icon("dots") + "</button>" +
      '<span class="sep"></span><span class="clk" title="Your local time"></span>';
    strip.addEventListener("click", function (e) {
      var b = e.target.closest("button"); if (!b) return;
      e.stopPropagation();
      if (b.hasAttribute("data-qt")) pick(b.getAttribute("data-qt"));
      else if (b.hasAttribute("data-more")) { if (doc.getElementById("jhqb-pick")) closePick(); else openPick(b); }
      else if (b.hasAttribute("data-cal")) {
        var inp = strip.querySelector("input[type=date]");
        try { if (inp.showPicker) inp.showPicker(); else inp.click(); } catch (err) { inp.click(); }
      }
    });
    strip.querySelector("input[type=date]").addEventListener("change", function () { goToDate(this.value); });
    paintTools();
    return strip;
  }
  function tickClock() { if (strip) { var c = strip.querySelector(".clk"); if (c) c.textContent = clockText(); } }

  function place() {
    var tabs = doc.getElementById("dtabs"), rb = doc.getElementById("rngbar");
    if (!tabs || !rb) return false;
    if (!strip) build();
    if (strip.parentNode !== tabs || strip.previousSibling !== rb) tabs.insertBefore(strip, rb.nextSibling);
    tickClock();
    return true;
  }
  function boot() {
    if (!/\/chart(\.html)?$/i.test(String(root.location.pathname || ""))) return;
    var gone = doc.getElementById("jhqb"); if (gone && gone.remove) gone.remove();
    return;   // 1.2.0: the range row stays plain (no tools, no clock)
    var n = 0;
    (function wait() {
      if (place()) {
        var tabs = doc.getElementById("dtabs");
        new MutationObserver(function () { if (!doc.getElementById("jhqb") || strip.previousSibling !== doc.getElementById("rngbar")) place(); })
          .observe(tabs, { childList: true });
        if (!clockTimer) clockTimer = setInterval(tickClock, 1000);
        // the kit may load after us: repaint once its icons exist
        if (!(root.JHDrawKit && root.JHDrawKit.ICONS)) { var k = 0, t = setInterval(function () { if ((root.JHDrawKit && root.JHDrawKit.ICONS) || ++k > 40) { clearInterval(t); paintTools(); } }, 250); }
        return;
      }
      if (++n < 120) setTimeout(wait, 250);
    })();
    doc.addEventListener("click", function (e) { var p = doc.getElementById("jhqb-pick"); if (p && !p.contains(e.target)) closePick(); });
    doc.addEventListener("keydown", function (e) { if (e.key === "Escape") { closePick(); if (cur) { cur = ""; paintTools(); } } });
  }

  root.JHChartQuickbar = { VERSION: "1.2.0", TOOLS: TOOLS, DEF: DEF, favs: favs, setFavs: setFavs, pick: pick, goToDate: goToDate, clockText: clockText, place: place, sync: sync, repaint: function () { paintTools(); } };
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", boot); else boot();
})(typeof window !== "undefined" ? window : this);
