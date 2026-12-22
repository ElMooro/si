/* Keeps a page inside a phone's screen (2026-12-22, Khalid: "check my entire system for bugs").
   Measured on all 652 pages at 412 px: about 1 in 13 ran past the right edge, most because of one wide table, and the
   whole page then slid sideways or shrank. On a screen up to 720 px wide, and only when the page really is wider than
   the screen, the part that sticks out gets its own sideways scroll and rows of links wrap. Wider screens are untouched. */
(function (root) {
  "use strict";
  var MAX = 720, SLACK = 2;
  function width(doc) { return Math.min(doc.documentElement.clientWidth || MAX, (root.screen && root.screen.width) || MAX); }
  function tooWide(doc) { return doc.documentElement.scrollWidth > width(doc) + SLACK; }
  function css(e) { return root.getComputedStyle(e); }
  // Parts past the edge that nothing above them already scrolls or cuts.
  function sticking(doc, W) {
    var out = [], all = doc.body.querySelectorAll("*");
    for (var i = 0; i < all.length; i++) {
      var e = all[i], b = e.getBoundingClientRect();
      if (!(b.width > 0) || b.right + root.scrollX <= W + SLACK) continue;
      var held = false, fixed = false;
      for (var p = e; p && p !== doc.body; p = p.parentElement) {
        var s = css(p);
        if (s.position === "fixed") { fixed = true; break; }
        if (p !== e && s.overflowX !== "visible") { held = true; break; }
      }
      if (!held && !fixed) out.push(e);
    }
    return out;
  }
  function set(e, k, v) { e.style.setProperty(k, v, "important"); e.setAttribute("data-jh-fit", "1"); }
  function scrollBox(doc, e) {
    var p = e.parentElement;
    if (!p || p === doc.body || /^(MAIN|ARTICLE|HEADER)$/.test(p.tagName) || p.children.length > 3) { // a box of its own, so that the rest of the page does not slide with it
      var w = doc.createElement("div"); w.className = "jh-fit-box"; p.insertBefore(w, e); w.appendChild(e); p = w;
    }
    set(p, "overflow-x", "auto"); set(p, "max-width", "100%"); set(p, "min-width", "0"); p.style.setProperty("-webkit-overflow-scrolling", "touch");
  }
  function wrapRow(e, s) {
    if (!/flex/.test(s.display) || s.flexDirection.indexOf("row") !== 0 || s.flexWrap !== "nowrap" || s.overflowX !== "visible") return;
    set(e, "flex-wrap", "wrap");
  }
  // A page's top bar with a fixed height, whose links wrap on a phone and hang over the text below it, grows instead.
  function bars(doc) {
    var list = doc.querySelectorAll("header,nav,.nav,.topbar,.header,.nav-inner,.top"), n = 0;
    for (var i = 0; i < list.length; i++) {
      var e = list[i], s = css(e);
      if (s.position === "fixed" || s.position === "absolute" || s.overflowY !== "visible" || s.display === "none" || s.display === "inline") continue;
      if (e.clientHeight > 0 && e.scrollHeight > e.clientHeight + 8) { set(e, "height", "auto"); set(e, "max-height", "none"); if (/flex/.test(s.display)) set(e, "flex-wrap", "wrap"); n++; }
    }
    return n;
  }
  var steps = [
    function (doc, list) { list.forEach(function (e) { if (/^(TABLE|PRE)$/.test(e.tagName)) scrollBox(doc, e); }); },
    function (doc, list, W) {
      list.forEach(function (e) {
        var s = css(e), up = e.parentElement && css(e.parentElement);
        if (/grid/.test(s.display) && s.gridTemplateColumns.split(" ").some(function (c) { return parseFloat(c) > W - e.getBoundingClientRect().left; })) set(e, "grid-template-columns", "minmax(0,1fr)");
        wrapRow(e, s);
        for (var p = e.parentElement, n = 0; p && p !== doc.body && n < 3; p = p.parentElement, n++) wrapRow(p, css(p)); // the row itself can end at the edge while its last button runs past it
        if (up && /flex|grid/.test(up.display)) set(e, "min-width", "0");
      });
    },
    function (doc, list) {
      list.forEach(function (e) {
        if (/^(TR|TD|TH|TBODY|THEAD|TABLE|OPTION|BR|SCRIPT|STYLE)$/.test(e.tagName) || e.ownerSVGElement) return;
        set(e, "max-width", "100%"); set(e, "min-width", "0");
        if (/^(IMG|SVG|CANVAS|IFRAME)$/i.test(e.tagName)) return;
        if (!e.children.length) { set(e, "white-space", "normal"); set(e, "overflow-wrap", "anywhere"); }
      });
    },
    function (doc, list) { // what still sticks out is a drawing with its own width: it slides inside its own box
      list.filter(function (e) { return !e.ownerSVGElement && !list.some(function (o) { return o !== e && e.contains(o); }); })
        .forEach(function (e) { if (/^(SVG|CANVAS|DIV|TABLE|PRE|UL|OL|FORM|NAV)$/i.test(e.tagName)) scrollBox(doc, e); });
    }
  ];
  // Words that may not break run past the edge while their own box ends inside it: let them break.
  function words(doc, W) {
    var all = doc.body.querySelectorAll("*"), r = doc.createRange();
    for (var i = 0; i < all.length; i++) {
      var e = all[i], own = false;
      if (e.ownerSVGElement || /^(SCRIPT|STYLE|OPTION|TD|TH)$/.test(e.tagName)) continue;
      for (var c = e.firstChild; c; c = c.nextSibling) if (c.nodeType === 3 && c.nodeValue.trim()) { own = true; break; }
      if (!own) continue;
      r.selectNodeContents(e); if (r.getBoundingClientRect().right + root.scrollX <= W + SLACK) continue;
      var cut = false; for (var p = e.parentElement; p && p !== doc.body; p = p.parentElement) if (css(p).overflowX !== "visible" || css(p).position === "fixed") { cut = true; break; }
      if (!cut) { set(e, "white-space", "normal"); set(e, "overflow-wrap", "anywhere"); }
    }
  }
  function fit(doc) {
    if (!doc.body || root.innerWidth > MAX && width(doc) > MAX) return 0;
    var done = 0;
    for (var i = 0; i < steps.length && tooWide(doc); i++) { var W = width(doc); steps[i](doc, sticking(doc, W), W); done = i + 1; }
    if (tooWide(doc)) { words(doc, width(doc)); done = steps.length + 1; }
    return done;
  }
  root.jhPhoneFit = { fit: fit, bars: bars, tooWide: tooWide, MAX: MAX };
  if (!root.document || !root.document.documentElement) return;
  var doc = root.document;
  if (width(doc) > MAX) return;
  var due = 0, runs = 0;
  function soon(ms) { if (due || runs > 40) return; due = root.setTimeout(function () { due = 0; if (!tooWide(doc)) return; runs++; try { fit(doc); } catch (e) { /* the page stays as it was */ } }, ms); }
  function begin() {
    root.setTimeout(function () { try { bars(doc); } catch (e) {} }, 900); root.setTimeout(function () { try { bars(doc); } catch (e) {} }, 3500);
    soon(60);
    if (root.MutationObserver) new root.MutationObserver(function () { soon(700); }).observe(doc.body, { childList: true, subtree: true });
    root.addEventListener("load", function () { soon(60); });
  }
  if (doc.body && doc.readyState !== "loading") begin(); else doc.addEventListener("DOMContentLoaded", begin);
})(typeof window !== "undefined" ? window : this);
