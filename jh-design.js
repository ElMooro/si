/* jh-design.js — JustHodl shared page design kit, runtime part (jh-reskin-skip).
   Khalid, 2026-12-14: "All heatmaps and almost all pages of engines need major iux design improvements bcs they
   look like crap".
   1. Turns the kit on (html.jhds) on dark pages that are not excluded; follows the light/dark theme switch.
   2. Puts a sideways-scroll wrapper round any table that is wider than its box, so nothing runs off a phone.
   3. window.JHDesign: the shared colours and the heat map colour scale every heat map uses
      (graded red / neutral / green steps like the pro platforms, with a readable label colour for each cell).
   ES5, no deps, safe to load twice. */
(function () {
  "use strict";
  if (window.JHDesign && window.JHDesign.__v) return;

  var EXCLUDE = ["/khalid.html", "/khalidrisk.html", "/chart.html", "/jh-chart.html", "/", "/index.html"];
  var COLORS = {
    bg: "#0b0c0e", s1: "#111318", s2: "#15181f", s3: "#1c2029", line: "#262a35", line2: "#323642",
    tx: "#dfe2e8", tx2: "#a9adb7", tx3: "#6a6e7a", acc: "#5b8cff", acc2: "#2962ff",
    up: "#22ab94", dn: "#f23645", amber: "#f0a92c",
    series: ["#5b8cff", "#c98a1c", "#22ab94", "#f23645", "#9277e6", "#1f9fb8", "#a9adb7"]
  };
  /* diverging steps, strongest down -> neutral -> strongest up (pro heat map style, value labels in cells
     carry the number so colour is never the only cue) */
  var DOWN = ["#f23645", "#c22a38", "#8f222e", "#5c1d25"];
  var MID = "#2a2e39";
  var UP = ["#1b4a3f", "#0b6e5b", "#089981", "#3fc2a5"];
  /* sequential (one hue, dark -> light) for "how much" maps */
  var SEQ = ["#141a2e", "#1c3a8f", "#2962ff", "#5b8cff", "#93b4ff"];

  function hexToRgb(h) {
    h = String(h).replace("#", "");
    if (h.length === 3) h = h[0] + h[0] + h[1] + h[1] + h[2] + h[2];
    return [parseInt(h.slice(0, 2), 16), parseInt(h.slice(2, 4), 16), parseInt(h.slice(4, 6), 16)];
  }
  function rgbToHex(c) {
    return "#" + c.map(function (v) { v = Math.max(0, Math.min(255, Math.round(v))); return (v < 16 ? "0" : "") + v.toString(16); }).join("");
  }
  function mix(a, b, t) {
    var x = hexToRgb(a), y = hexToRgb(b);
    return rgbToHex([x[0] + (y[0] - x[0]) * t, x[1] + (y[1] - x[1]) * t, x[2] + (y[2] - x[2]) * t]);
  }
  function lum(hex) {
    var c = hexToRgb(hex).map(function (v) { v /= 255; return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4); });
    return 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2];
  }
  /* label colour that reads on a cell colour */
  function ink(bg) { return lum(bg) > 0.32 ? "#0b0c0e" : "#f2f4f7"; }
  /* true for the bright heat steps, where red or green text on the cell would vanish */
  function vivid(bg) { return /^#[0-9a-f]{6}$/i.test(bg || "") && lum(bg) > 0.10; }
  /* v in [-1, 1] -> colour; smooth between the steps */
  function diverging(v) {
    if (v == null || isNaN(v)) return MID;
    v = Math.max(-1, Math.min(1, v));
    var steps = v < 0 ? DOWN.slice().reverse() : UP;   /* both arrays now run from near-neutral to strongest */
    var a = Math.abs(v);
    if (a < 0.02) return MID;
    var pos = a * steps.length;                       /* 0..4 */
    var i = Math.min(steps.length - 1, Math.floor(pos));
    var from = i === 0 ? MID : steps[i - 1];
    return mix(from, steps[i], Math.min(1, pos - i));
  }
  function sequential(t) {
    if (t == null || isNaN(t)) return MID;
    t = Math.max(0, Math.min(1, t));
    var pos = t * (SEQ.length - 1), i = Math.min(SEQ.length - 2, Math.floor(pos));
    return mix(SEQ[i], SEQ[i + 1], pos - i);
  }
  /* value -> colour with a symmetric scale: heat(pct, 3) maps -3%..+3% */
  function heat(value, span) {
    span = span || 1;
    return diverging(value / span);
  }
  function legend(span, unit) {
    var el = document.createElement("div");
    el.className = "jhds-legend";
    var vals = [-1, -0.66, -0.33, 0, 0.33, 0.66, 1];
    var ramp = vals.map(function (v) { return '<i style="background:' + diverging(v) + '"></i>'; }).join("");
    unit = unit == null ? "" : unit;
    el.innerHTML = "<span>" + (-span) + unit + '</span><span class="jhds-ramp">' + ramp + "</span><span>+" + span + unit + "</span>";
    return el;
  }
  /* a canvas sized for the screen's pixel density; returns the 2d context in CSS pixels */
  function crisp(canvas, w, h) {
    var dpr = Math.max(1, Math.min(3, window.devicePixelRatio || 1));
    w = w || canvas.clientWidth || canvas.width; h = h || canvas.clientHeight || canvas.height;
    canvas.style.width = w + "px"; canvas.style.height = h + "px";
    canvas.width = Math.round(w * dpr); canvas.height = Math.round(h * dpr);
    var ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return ctx;
  }

  function optedOut() {
    try {
      if (/(?:^|[?&])jhds=0(?:&|$)/.test(location.search)) return true;
      if (localStorage.getItem("jh_design") === "off") return true;
    } catch (e) {}
    var p = location.pathname;
    if (EXCLUDE.indexOf(p) >= 0 || p.indexOf("/screener") === 0) return true;
    var d = document.documentElement;
    if (d.hasAttribute("data-jh-no-design") || (document.body && document.body.hasAttribute("data-jh-no-design"))) return true;
    if (d.getAttribute("data-theme") === "light") return true;
    return false;
  }
  function pageIsDark() {
    var el = document.body || document.documentElement;
    var c = getComputedStyle(el).backgroundColor;
    if (!c || c === "transparent" || /rgba\(0, 0, 0, 0\)/.test(c)) c = getComputedStyle(document.documentElement).backgroundColor;
    var m = c && c.match(/\d+(\.\d+)?/g);
    if (!m) return true;
    if (m.length === 4 && +m[3] === 0) return true;      /* nothing painted: the dark theme base shows */
    var l = (0.2126 * m[0] + 0.7152 * m[1] + 0.0722 * m[2]) / 255;
    return l < 0.35;
  }
  function apply() {
    var d = document.documentElement;
    var on = !optedOut() && pageIsDark();
    if (on) d.classList.add("jhds"); else d.classList.remove("jhds");
    return on;
  }

  /* tables wider than their box get a sideways-scroll wrapper (only when they would push the page sideways) */
  function wrapWide() {
    if (!document.documentElement.classList.contains("jhds")) return;
    var vw = document.documentElement.clientWidth;
    var tables = document.querySelectorAll("table");
    for (var i = 0; i < tables.length; i++) {
      var t = tables[i];
      if (t.__jhdsChecked && t.__jhdsW === vw) continue;
      t.__jhdsChecked = 1; t.__jhdsW = vw;
      var par = t.parentNode;
      if (!par || par.nodeType !== 1 || (par.className && /\bjhds-scroll\b/.test(par.className))) continue;
      var r = t.getBoundingClientRect();
      if (r.width < 1 || r.right <= vw + 1) continue;
      var cs = getComputedStyle(par);
      if (/auto|scroll/.test(cs.overflowX)) continue;     /* the page already scrolls it */
      var w = document.createElement("div");
      w.className = "jhds-scroll";
      par.insertBefore(w, t);
      w.appendChild(t);
    }
  }
  var wrapTimer = 0;
  function soonWrap() { clearTimeout(wrapTimer); wrapTimer = setTimeout(wrapWide, 400); }

  window.JHDesign = {
    __v: "1.0.1", colors: COLORS, down: DOWN, mid: MID, up: UP, seq: SEQ,
    diverging: diverging, sequential: sequential, heat: heat, ink: ink, vivid: vivid, mix: mix, legend: legend, crisp: crisp,
    on: function () { return document.documentElement.classList.contains("jhds"); },
    apply: apply, wrapWide: wrapWide
  };

  function start() {
    apply();
    soonWrap();
    try {
      new MutationObserver(function (muts) {
        for (var i = 0; i < muts.length; i++) {
          if (muts[i].type === "attributes") { apply(); continue; }
          if (muts[i].addedNodes && muts[i].addedNodes.length) { soonWrap(); return; }
        }
      }).observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme", "data-jh-no-design"], childList: true, subtree: true });
    } catch (e) {}
    window.addEventListener("resize", soonWrap);
    setTimeout(wrapWide, 2500);
    setTimeout(wrapWide, 7000);
  }
  if (document.body) start(); else document.addEventListener("DOMContentLoaded", start);
})();
