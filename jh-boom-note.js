/* jh-boom-note.js 1.1.2 (2026-12-30) jh-reskin-skip - one line on the pages that pick stocks and funds: which names shown there sit in industries with the
 * worst and the best signs today (scripts/boom_signs, data/boom-signs/stocks.json). Khalid, 2026-12-30: "engines and pages that would give us and edge and
 * intel to predict which stocks would.boom". It reads the page and changes none of its numbers. The warning side is the one that held up in the test. */
(function (root) {
  "use strict";
  var PAGES = /^\/(pick-models|asset-picker|best-trades|katlin|fortress|buy-check|buy-screener|opportunity-finder|investor-styles|leaders|explosive|theme-heat|who-buys)(\.html)?$/;
  /* pages that show the raw signs themselves: what they add up to for stocks */
  var RAW = /^\/(industry-cycle|port-cargo|manufacturing|commodity-monitor|import-canary|korea-trade|grid-queue)(\.html)?$/;
  var BAD = 20, GOOD = 80, WORDS = { ALL: 1, NOW: 1, ON: 1, LOW: 1, IT: 1, KEY: 1, SO: 1, ARE: 1, CAN: 1, HAS: 1, BE: 1, A: 1, C: 1, D: 1, F: 1, V: 1, T: 1, MA: 1, BILL: 1, CASH: 1, OPEN: 1, FAST: 1, REAL: 1, GOOD: 1, COST: 1, PE: 1, EPS: 1, ETF: 1, ROE: 1, FCF: 1, EV: 1, AI: 1, US: 1, HIGH: 1 };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"]/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]; }); }
  function of(d, t) {
    var k = d.t[t] != null ? [d.t[t]] : (d.funds || {})[t] || [], r = k.map(function (i) { return d.industries[i]; }).filter(Boolean);
    return r.length ? { t: t, i: r[0][0], s: Math.round(r.reduce(function (a, x) { return a + x[1]; }, 0) / r.length) } : null;
  }
  /* the tickers a page shows: links to a chart, and cells that hold nothing but a ticker */
  function names(doc) {
    var seen = {}, out = [], put = function (t, sure) { t = String(t || "").trim().toUpperCase(); if (/^[A-Z][A-Z.\-]{0,5}$/.test(t) && !seen[t] && (sure || !WORDS[t])) { seen[t] = 1; out.push(t); } };
    [].forEach.call(doc.querySelectorAll("a[href*='chart.html?'],a[href*='why.html?'],a[href*='buy-check.html?']"), function (a) { if (a.closest && a.closest("#jh-boom-note")) return; var m = /[?&](?:s|t|symbol|ticker)=([A-Za-z.\-]{1,6})(?:&|#|$)/.exec(a.getAttribute("href") || ""); if (m) put(m[1], true); });
    [].forEach.call(doc.querySelectorAll("tr[data-s],tr[data-sym],tr[data-t]"), function (e) { put(e.getAttribute("data-s") || e.getAttribute("data-sym") || e.getAttribute("data-t"), true); });
    [].forEach.call(doc.querySelectorAll("td,td b,td strong,th[scope=row],.tk,[data-t],[data-sym],[data-ticker]"), function (e) {
      var x = e.children.length ? "" : (e.textContent || "").trim(), a = e.getAttribute("data-t") || e.getAttribute("data-sym") || e.getAttribute("data-ticker");
      if (a && a === x) put(a, true); else if (x.length > 1 && x.length < 7 && x === x.toUpperCase()) put(x, false);
    });
    return out;
  }
  function html(d, list) {
    var r = list.map(function (t) { return of(d, t); }).filter(Boolean), bad = r.filter(function (x) { return x.s < BAD; }).sort(function (a, b) { return a.s - b.s; }), good = r.filter(function (x) { return x.s > GOOD; }).sort(function (a, b) { return b.s - a.s; });
    if (!bad.length && !good.length) return "";
    var most = root.innerWidth && root.innerWidth < 600 ? 4 : 8, say = function (l) { return l.slice(0, most).map(function (x) { return "<b>" + esc(x.t) + "</b> (" + esc(x.i) + " " + x.s + ")"; }).join(", ") + (l.length > most ? " and " + (l.length - most) + " more" : ""); };
    return "<b>Industry signs</b> of the " + r.length + (r.length === 1 ? " name" : " names") + " scored on this page, 0 worst to 100 best. " + (bad.length ? "<span class='bn-bad'>Worst, a reason to be careful:</span> " + say(bad) + ". " : "None sits in an industry with the worst signs. ") + (good.length ? "<span class='bn-good'>Best:</span> " + say(good) + ". " : "") + "<a href='/boom-signs.html'>Booms and busts ahead</a>";
  }
  function sum(d) {
    var a = d.industries, w = function (l) { return l.map(function (x) { return "<b>" + esc(x[0]) + "</b> " + x[1]; }).join(", "); };
    return "<b>What the signs add up to for stocks today</b>, 0 worst to 100 best. <span class='bn-good'>Best:</span> " + w(a.slice(0, 4)) + ". <span class='bn-bad'>Worst, a reason to be careful:</span> " + w(a.slice(-4).reverse()) + ". <a href='/boom-signs.html'>Booms and busts ahead</a>";
  }
  function draw(d) {
    var doc = root.document, el = doc.getElementById("jh-boom-note"), h = RAW.test(root.location.pathname) ? sum(d) : html(d, names(doc));
    if (!h) { if (el) el.hidden = true; return; }
    if (!el) {
      var at = doc.querySelector(".subtitle") || doc.querySelector("h1"); if (!at || !at.parentNode) return;
      el = doc.createElement("p"); el.id = "jh-boom-note"; el.setAttribute("data-jh-own-order", "");
      el.style.cssText = "margin:10px 0;padding:9px 12px;border:1px solid #2a2a2a;border-left:3px solid #ff7a59;border-radius:6px;background:#0b0c0f;color:#c4c8d0;font-size:13px;line-height:1.55;max-width:1100px;clear:both;flex-basis:100%";
      var st = doc.createElement("style"); st.textContent = "#jh-boom-note b{color:#eceff4;font-weight:600}#jh-boom-note a{color:#6fb1ff}#jh-boom-note .bn-bad{color:#ff9a6b}#jh-boom-note .bn-good{color:#6fb1ff}"; doc.head.appendChild(st);
      at.parentNode.insertBefore(el, at.nextSibling);
    }
    el.hidden = false; if (el.getAttribute("data-h") !== h) { el.innerHTML = h; el.setAttribute("data-h", h); }
  }
  function start() {
    if (!PAGES.test(root.location.pathname) && !RAW.test(root.location.pathname)) return;
    root.fetch("/data/boom-signs/stocks.json?t=" + Math.floor(Date.now() / 36e5)).then(function (r) { return r.ok ? r.json() : null; }).then(function (d) {
      if (!d || !d.t || !d.industries || Date.now() - Date.parse(d.generated_at) > 7 * 864e5) return;
      var n = 0, go = function () { draw(d); if (++n < 6) root.setTimeout(go, n < 3 ? 2500 : 9000); };          /* the lists come in after the page: look again a few times, then stop */
      root.setTimeout(go, 1200);
    }, function () {});
  }
  var api = { version: "1.1.2", of: of, names: names, html: html, sum: sum, pages: PAGES, raw: RAW };
  root.JHBoomNote = api;
  if (typeof module !== "undefined" && module.exports) { module.exports = api; return; }
  if (root.document.readyState === "loading") root.document.addEventListener("DOMContentLoaded", start); else start();
})(typeof window !== "undefined" ? window : this);
