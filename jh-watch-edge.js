/* jh-watch-edge.js 1.0.0 (2026-12-26) jh-reskin-skip - on an engine's own page: what his watchlists add to its reading.
 * Khalid, 2026-12-26 14:48 UTC: "make sure you implement those finding into all my different engines where needed to enehance them".
 * Every day scripts/watch_barometers/edge.py tests each engine's published history with and without the lists whose record held; this line
 * shows only where they helped in both test periods. The engine's own score stays as it is. jh-nav-drawer.js loads it on these pages. */
(function (root) {
  "use strict";
  var URL = "/data/watch-barometers/edge.json", BLUE = "#6fb2ff", ORANGE = "#ff9458";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function page(p) { return String(p || "").replace(/^\/+/, "").replace(/\.html$/, "").toLowerCase(); }
  function pct(v) { return Math.round(v * 100) + "%"; }
  function move(v) { var x = (Math.exp(v) - 1) * 100; return (x >= 0 ? "+" : "−") + Math.abs(x).toFixed(1) + "%"; }
  function names(d) { var a = (d.lists || []).map(function (x) { return "<a href='/barometers.html#l=" + encodeURIComponent(x[0]) + "' style='color:" + BLUE + "'>" + esc(x[2] || x[1]) + "</a>"; }); return a.length > 1 ? a.slice(0, -1).join(", ") + " and " + a[a.length - 1] : a.join(""); }
  /* two bars a question: the engine alone and with the lists, the usual odds as a line */
  function bars(q, d, fall) {
    var hi = fall ? 1 : .1, row = function (w, v, c) {
      var a = fall ? 0 : 50, x = fall ? v / hi * 100 : Math.min(50, Math.abs(v) / hi * 50), l = fall ? 0 : v < 0 ? a - x : a;
      return "<div style='display:grid;grid-template-columns:150px minmax(80px,1fr) 56px;gap:10px;align-items:center;font-size:12.5px;margin:3px 0'><span style='color:#a7adba'>" + w + "</span><span style='position:relative;height:9px;border-radius:3px;background:rgba(127,140,165,.14)'><i style='position:absolute;top:0;bottom:0;border-radius:3px;left:" + l.toFixed(1) + "%;width:" + Math.max(.8, x).toFixed(1) + "%;background:" + c + "'></i><i title='usual' style='position:absolute;top:-3px;bottom:-3px;width:2px;background:#e8ebf1;left:" + (fall ? d.usual * 100 : 50 + d.usual / hi * 50).toFixed(1) + "%'></i></span><b style='text-align:right'>" + (fall ? pct(v) : move(v)) + "</b></div>";
    };
    return row("This engine alone", q.alone, "#6b7280") + row("With your lists", q.both, (fall ? q.both > d.usual : q.both < d.usual) ? ORANGE : BLUE);
  }
  function html(doc, at) {
    var e = (doc && doc.engines || []).filter(function (x) { return x.page === at; })[0]; if (!e) return "";
    var part = function (k) {
      var q = e[k], d = doc[k]; if (!q || !d || !q.adds || q.both == null) return "";
      var fall = k === "fall", say = fall ? "An S&amp;P 500 fall of 10% or more within 26 weeks" : "S&amp;P 500 over the next 13 weeks";
      return "<div style='min-width:0'><div style='font-weight:650;margin-bottom:4px'>" + say + " <span style='color:#8a91a0;font-weight:400'>usual " + (fall ? pct(d.usual) : move(d.usual)) + "</span></div>" + bars(q, d, fall) +
        "<div style='color:#8a91a0;font-size:12px;margin-top:4px'>Lists: " + names(d) + ". Held beside this engine's " + esc(e.what) + " in both periods (t " + q.t[0].toFixed(1).replace("-", "−") + " before " + q.cut + ", " + q.t[1].toFixed(1).replace("-", "−") + " since). The lists were picked on these same years, so expect a weaker link ahead.</div></div>";
    }, a = part("fall"), b = part("up");
    if (!a && !b) return "";
    return "<div class='jh-we' data-jh-chrome='1' style='margin:14px 0;padding:12px 16px;border:1px solid rgba(127,140,165,.28);border-left:3px solid " + BLUE + ";border-radius:10px;font:14px/1.5 Inter,system-ui,sans-serif;color:#e8ebf1'><div style='font-size:12px;color:#a7adba;margin-bottom:8px'>What your watchlists add here</div><div style='display:grid;grid-template-columns:repeat(auto-fit,minmax(290px,1fr));gap:16px 28px'>" + a + b + "</div></div>";
  }
  var api = { version: "1.0.0", html: html, page: page };
  root.JHWatchEdge = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  if (!root.document) return;
  function mount() {
    var at = page(location.pathname);
    fetch(URL).then(function (r) { if (!r.ok) throw 0; return r.json(); }).then(function (doc) {
      var h = html(doc, at); if (!h || document.querySelector(".jh-we")) return;
      var h1 = document.querySelector(".container h1, main h1, h1"); if (!h1) return;
      var box = h1.closest(".container") || h1.closest("main") || document.body, first = box.querySelector("section"), d = document.createElement("div"); d.innerHTML = h; d = d.firstChild;
      if (first && first.parentNode) first.parentNode.insertBefore(d, first.nextSibling); else { var p = h1; while (p.parentNode && p.parentNode !== box) p = p.parentNode; box.insertBefore(d, p.nextSibling); }
      document.body.setAttribute("data-jh-we", at);
    }).catch(function () {});
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", mount); else mount();
})(typeof window !== "undefined" ? window : this);
