/* jh-chart-topband.js 1.0.0 - the moving market band across the top of the chart (Khalid, 2026-12-16 18:02 UTC).
   One small line that scrolls like the app's bottom ticker: S&P 500 first, world indexes, emerging and frontier markets,
   industry indexes (KBW banks, regional banks, semis ...), dollar, US yields, 4-week bill, SOFR, BTP-Bund, ICE BofA high
   yield yield to worst, the Fed's balance sheet and Treasury buying, auction grades, fails to deliver/receive, biggest
   ETF inflows/outflows and the day's biggest stock and ETF movers. Indexes moving far more than usual flash green or red.
   Data: /data/top-band.json, written by justhodl-top-band every 5 minutes in US market hours (once a day after the
   close); read again every 60 seconds. Hover pauses, a click opens the symbol on this chart (or its page). Real data
   only: if the file is missing the band stays hidden. */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.JHTopBand = api;
}(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var VERSION = "1.0.0";
  var DOC = "/data/top-band.json";
  var PX_PER_S = 40, REFRESH_MS = 60000;

  function esc(s) {
    return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }

  function age(iso, now) {
    if (!iso) return "";
    var t = Date.parse(iso);
    if (!isFinite(t)) return "";
    var m = Math.round(((now || Date.now()) - t) / 60000);
    if (m < 1) return "just now";
    if (m < 60) return m + " min ago";
    if (m < 48 * 60) return Math.round(m / 60) + " h ago";
    return Math.round(m / 1440) + " days ago";
  }

  /* S&P 500 always first, whatever order the file comes in. */
  function ordered(items) {
    var a = (items || []).filter(function (x) { return x && x.label; });
    var spx = a.filter(function (x) { return x.id === "spx"; });
    return spx.concat(a.filter(function (x) { return x.id !== "spx"; }));
  }

  function itemHtml(x) {
    var cls = "tbi d-" + (x.dir || "flat") + (x.flash ? " tbf tbf-" + x.flash : "") + (x.grp === "movers" || x.grp === "flows" ? " tbm" : "");
    var tip = [x.tip || (x.label + " " + x.val), x.as_of ? ("As of " + x.as_of) : "", x.src ? ("Source: " + x.src) : "",
      x.flash ? (x.flash === "up" ? "Flashing green: moving up far more than it usually does." : "Flashing red: moving down far more than it usually does.") : ""]
      .filter(Boolean).join("\n");
    return '<button type="button" class="' + cls + '" data-id="' + esc(x.id) + '"' +
      (x.sym ? ' data-sym="' + esc(x.sym) + '"' : "") + (x.href ? ' data-href="' + esc(x.href) + '"' : "") +
      ' title="' + esc(tip) + '"><span class="tbl">' + esc(x.label) + '</span><b>' + esc(x.val) + "</b>" +
      (x.chg_txt ? "<i>" + esc(x.chg_txt) + "</i>" : "") + "</button>";
  }

  function rowHtml(doc) {
    return ordered(doc && doc.items).map(itemHtml).join('<span class="tbsep">·</span>');
  }

  var CSS = [
    "#jh-topband{flex:none;height:22px;min-height:22px;display:flex;align-items:center;overflow:hidden;white-space:nowrap;background:#000;",
    "border-bottom:1px solid var(--line,#1f2630);font:11px/22px 'IBM Plex Mono',ui-monospace,Menlo,Consolas,monospace;position:relative;",
    "-webkit-mask-image:linear-gradient(90deg,transparent,#000 1.5%,#000 97%,transparent);mask-image:linear-gradient(90deg,transparent,#000 1.5%,#000 97%,transparent)}",
    "#jh-topband[hidden]{display:none}",
    "#jh-topband .tbtrack{display:flex;flex:none;will-change:transform}",
    "#jh-topband .tbrow{display:flex;flex:none;align-items:center;gap:1px}",
    "#jh-topband .tbsep{color:#3a4250;padding:0 3px;flex:none}",
    "#jh-topband .tbi{all:unset;display:inline-flex;align-items:baseline;gap:5px;flex:none;padding:0 6px;border-radius:3px;cursor:pointer;color:#9aa4b2;line-height:20px}",
    "#jh-topband .tbi:hover{background:#121821}",
    "#jh-topband .tbi b{color:#e6edf3;font-weight:600}",
    "#jh-topband .tbi i{font-style:normal}",
    "#jh-topband .d-up i{color:#39ff14}#jh-topband .d-down i{color:#ff1744}#jh-topband .d-flat i{color:#8a94a6}",
    "#jh-topband .tbm .tbl{color:#c9d1d9}",
    "#jh-topband .tbf-up{animation:jhTbUp 1s ease-in-out infinite}#jh-topband .tbf-down{animation:jhTbDn 1s ease-in-out infinite}",
    "#jh-topband .tbf-up b,#jh-topband .tbf-up .tbl{color:#7dff6a}#jh-topband .tbf-down b,#jh-topband .tbf-down .tbl{color:#ff6b81}",
    "@keyframes jhTbUp{0%,100%{background:rgba(57,255,20,.05);box-shadow:inset 2px 0 0 #1f9e0c}50%{background:rgba(57,255,20,.32);box-shadow:inset 2px 0 0 #39ff14,0 0 9px rgba(57,255,20,.45)}}",
    "@keyframes jhTbDn{0%,100%{background:rgba(255,23,68,.05);box-shadow:inset 2px 0 0 #a3122f}50%{background:rgba(255,23,68,.32);box-shadow:inset 2px 0 0 #ff1744,0 0 9px rgba(255,23,68,.45)}}",
    "@media (prefers-reduced-motion:reduce){#jh-topband{overflow-x:auto}#jh-topband .tbf-up{animation:none;background:rgba(57,255,20,.22)}#jh-topband .tbf-down{animation:none;background:rgba(255,23,68,.22)}}"
  ].join("");

  var S = { anim: null, paused: false, html: "", el: null, timer: null, doc: null };

  function mount() {
    if (typeof document === "undefined") return null;
    var el = document.getElementById("jh-topband");
    if (el) return el;
    var st = document.createElement("style");
    st.id = "jh-topband-css";
    st.textContent = CSS;
    document.head.appendChild(st);
    el = document.createElement("div");
    el.id = "jh-topband";
    el.setAttribute("role", "marquee");
    el.setAttribute("aria-label", "Market band");
    el.hidden = true;
    var stage = document.getElementById("stage");
    var main = stage && stage.parentNode;
    if (main) main.insertBefore(el, stage);
    else document.body.insertBefore(el, document.body.firstChild);
    el.addEventListener("mouseenter", function () { S.paused = true; if (S.anim) S.anim.pause(); });
    el.addEventListener("mouseleave", function () { S.paused = false; if (S.anim) S.anim.play(); });
    el.addEventListener("click", onClick);
    return el;
  }

  function onClick(e) {
    var b = e.target && e.target.closest ? e.target.closest(".tbi") : null;
    if (!b) return;
    var sym = b.getAttribute("data-sym"), href = b.getAttribute("data-href");
    if (sym && typeof window.jhGoSymbol === "function") { try { window.jhGoSymbol(sym); return; } catch (err) {} }
    if (href) {
      if (/^\/chart\.html/.test(href)) location.href = href;
      else window.open(href, "_blank", "noopener");
    }
  }

  function render(doc) {
    var el = S.el || (S.el = mount());
    if (!el) return;
    var one = rowHtml(doc);
    if (!one) { el.hidden = true; return; }
    var wasHidden = el.hidden;
    el.hidden = false;
    el.setAttribute("data-generated", (doc && doc.generated_at) || "");
    el.setAttribute("data-items", String(((doc && doc.items) || []).length));
    el.title = "Market band, updated " + age(doc && doc.generated_at) + ". Hover to pause, click an item to open it.";
    if (one === S.html) return;
    S.html = one;
    var frac = 0;
    if (S.anim && S.anim.effect) {
      var d0 = S.anim.effect.getTiming().duration;
      frac = d0 ? ((S.anim.currentTime || 0) % d0) / d0 : 0;
      S.anim.cancel();
    }
    el.innerHTML = '<div class="tbtrack"><div class="tbrow">' + one + '<span class="tbsep">·</span></div>' +
      '<div class="tbrow" aria-hidden="true">' + one + '<span class="tbsep">·</span></div></div>';
    var track = el.firstElementChild, row = track.firstElementChild;
    var w = row.getBoundingClientRect().width;
    var still = window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    if (wasHidden) { try { window.dispatchEvent(new Event("resize")); } catch (err) {} }
    if (!w || still || !track.animate) { S.anim = null; return; }
    var duration = Math.max(30000, (w / PX_PER_S) * 1000);
    S.anim = track.animate([{ transform: "translateX(0)" }, { transform: "translateX(-" + w + "px)" }], { duration: duration, iterations: Infinity });
    S.anim.currentTime = frac * duration;
    if (S.paused) S.anim.pause();
  }

  function load() {
    var url = DOC + "?t=" + Math.floor(Date.now() / 60000);
    return fetch(url, { cache: "no-store" }).then(function (r) { return r.ok ? r.json() : null; }).then(function (doc) {
      if (doc && doc.items && doc.items.length) { S.doc = doc; render(doc); }
      else if (!S.doc && S.el) S.el.hidden = true;
    }).catch(function () {});
  }

  function start() {
    if (typeof document === "undefined" || S.timer) return;
    S.el = mount();
    load();
    S.timer = setInterval(function () { if (!document.hidden) load(); }, REFRESH_MS);
    document.addEventListener("visibilitychange", function () { if (!document.hidden) load(); });
  }

  if (typeof document !== "undefined" && typeof module === "undefined") {
    if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
    else start();
  }

  return { VERSION: VERSION, DOC: DOC, ordered: ordered, itemHtml: itemHtml, rowHtml: rowHtml, age: age, esc: esc, render: render, state: S };
}));
