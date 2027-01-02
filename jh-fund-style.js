/* jh-fund-style.js 1.1.1 - Fund style analysis page (fund-style.html): every liquid fund's and S&P 500 stock's returns-based style mix,
   look-up, your saved portfolio's mix, the most traded funds, drift over ten years and the out-of-sample check. Reads /data/fund-style.json
   from justhodl-fund-style (weights and fit statistics only). 2026-12-31. jh-reskin-skip */
(function (root) {
  "use strict";
  var COLORS = ["#4da3ff", "#2fbf71", "#7cc4ff", "#8fe0b0", "#b07cff", "#ff8a5c", "#8a93a6", "#3b5b8c", "#f0b429", "#ff5c6c", "#ffd700", "#c76fb0", "#a0522d"];
  var STORE = "jh-portfolio-mix";
  var ALIAS = { BILL: "SHY", VOO: "SPY", IVV: "SPY" };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pc(v) { return v == null ? "–" : Math.round(100 * v) + "%"; }
  function k(doc) { return (doc.factors || []).length; }
  function mixLabel(doc, w) {
    var p = w.slice(0, k(doc)).map(function (x, i) { return [x, doc.factors[i].n]; }).sort(function (a, b) { return b[0] - a[0]; });
    return p.filter(function (x) { return x[0] >= 0.1; }).slice(0, 3).map(function (x) { return x[1] + " " + Math.round(100 * x[0]) + "%"; }).join(", ") || "spread thin";
  }
  function bar(doc, w) {
    return "<div class='fs-bar'>" + w.slice(0, k(doc)).map(function (x, i) { return x >= 0.005 ? "<i style='width:" + (100 * x).toFixed(1) + "%;background:" + COLORS[i] + "' data-tip='" + esc(doc.factors[i].n + " " + Math.round(100 * x) + "%") + "'></i>" : ""; }).join("") + "</div>";
  }
  function key(doc) { return (doc.factors || []).map(function (f, i) { return "<span><i style='background:" + COLORS[i] + "'></i>" + esc(f.n) + "</span>"; }).join(""); }

  function tiles(doc) {
    var spy = (doc.rows || {}).SPY, t = doc.test || {};
    function tile(kk, v, x) { return "<div class='fs-tile'><div class='k'>" + kk + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("S&P 500 fund, fit", spy ? pc(spy[k(doc)]) : "–", spy ? esc(mixLabel(doc, spy)) : "") +
      tile("Funds fitted", String((doc.counts || {}).funds || "–"), "and " + ((doc.counts || {}).stocks || 0) + " S&P 500 stocks") +
      tile("Mix held the next year", t.next_year == null ? "–" : pc(t.next_year), "median fit, " + (t.funds || "–") + " most traded funds") +
      tile("Three years to", esc(doc.month || "–"), "monthly returns");
  }

  function oneHtml(doc, t) {
    var r = (doc.rows || {})[t];
    if (!r) return "<p class='mut'>No fit for " + esc(t) + " (it may be too new, too thin or not an S&amp;P 500 stock).</p>";
    var n = k(doc), rows = doc.factors.map(function (f, i) { return [r[i], f.n, i]; }).filter(function (x) { return x[0] >= 0.005; }).sort(function (a, b) { return b[0] - a[0]; });
    var h = "<div data-fs-one='" + esc(t) + "'><p><b>" + esc(t) + "</b> (" + (r[n + 2] === "s" ? "stock" : "fund") + ") behaves like <b>" + esc(mixLabel(doc, r)) + "</b>. Fit " + pc(r[n]) + ", tracking " + (r[n + 1] == null ? "–" : r[n + 1].toFixed(1) + "% a year") + ".</p>" + bar(doc, r);
    h += "<table class='fs-t' data-jh-own-order='1' data-jh-nosort='1' style='margin-top:8px'><tbody>" + rows.map(function (x) { return "<tr><th class='l'><i style='display:inline-block;width:10px;height:10px;border-radius:2px;background:" + COLORS[x[2]] + "'></i> " + esc(x[1]) + "</th><td>" + Math.round(100 * x[0]) + "%</td></tr>"; }).join("") + "</tbody></table></div>";
    return h + perfOne(doc, t);
  }

  function f(v, d, suf) { return v == null ? "–" : (+v).toFixed(d) + (suf || ""); }
  function perfOne(doc, t) {
    var p = (doc.perf || {})[t]; if (!p) return "";
    return "<p style='margin-top:10px'><b>Against the S&amp;P 500</b> over the same three years: beta " + f(p[0], 2) + ", it caught " + f(p[1], 0, "%") + " of the S&amp;P's up months and " + f(p[2], 0, "%") + " of its down months.</p>" +
      "<div class='fs-scroll'><table class='fs-t' data-jh-own-order='1' data-jh-nosort='1' data-fs-perf='" + esc(t) + "'><thead><tr><th>Beta</th><th>Up capture</th><th>Down capture</th><th>Alpha a year</th><th>Information ratio</th><th>Sortino</th><th>Deepest fall</th><th>Longest under a high</th></tr></thead><tbody><tr>" +
      "<td>" + f(p[0], 2) + "</td><td>" + f(p[1], 0, "%") + "</td><td>" + f(p[2], 0, "%") + "</td><td>" + f(p[3], 1, "%") + "</td><td>" + f(p[4], 2) + "</td><td>" + f(p[5], 2) + "</td><td>" + f(p[6], 1, "%") + "</td><td>" + (p[7] == null ? "–" : p[7] + " months") + "</td></tr></tbody></table></div>";
  }

  function perfHtml(doc) {
    var list = (doc.active || []).slice();
    if (list.indexOf("SPY") > 0) list = ["SPY"].concat(list.filter(function (x) { return x !== "SPY"; }));
    var h = "<table class='fs-t' id='fs-perf-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Fund</th><th>Beta</th><th>Up capture</th><th>Down capture</th><th>Alpha a year</th><th>Information ratio</th><th>Sortino</th><th>Deepest fall</th><th>Longest under a high, months</th></tr></thead><tbody>";
    list.forEach(function (t) { var p = (doc.perf || {})[t]; if (!p) return; h += "<tr class='pick" + (t === "SPY" ? " bench" : "") + "' data-fs-a='" + esc(t) + "'><th class='l'>" + esc(t) + "</th><td>" + f(p[0], 2) + "</td><td>" + f(p[1], 0, "%") + "</td><td>" + f(p[2], 0, "%") + "</td><td>" + f(p[3], 1, "%") + "</td><td>" + f(p[4], 2) + "</td><td>" + f(p[5], 2) + "</td><td>" + f(p[6], 1, "%") + "</td><td>" + (p[7] == null ? "–" : p[7]) + "</td></tr>"; });
    return h + "</tbody></table>";
  }

  function perfTestHtml(doc) {
    var t = doc.perf_test; if (!t || !t.capture) return "";
    var names = { capture: "Best capture ratio (up capture over down capture)", ir: "Best information ratio" };
    var h = "<div class='fs-scroll fs-pt-wrap'><table class='fs-t' data-jh-own-order='1' data-jh-nosort='1' style='margin-top:10px'><thead><tr><th class='l'>Top fifth of funds by</th><th>Before 2011: top fifth</th><th>rest</th><th>Since 2011: top fifth</th><th>rest</th><th class='l'>Verdict</th></tr></thead><tbody>";
    ["capture", "ir"].forEach(function (k2) { var v = t[k2] || {}, e = v.early || {}, l = v.late || {};
      h += "<tr data-fs-pt='" + k2 + "'><th class='l'>" + names[k2] + "</th><td>" + f(e.hi, 1, "%") + "</td><td>" + f(e.rest, 1, "%") + "</td><td>" + f(l.hi, 1, "%") + "</td><td>" + f(l.rest, 1, "%") + "</td><td class='l'>" + esc(v.verdict || "–") + "</td></tr>"; });
    return "<p class='fs-note' style='font-size:13px;color:var(--tx);margin-top:12px'>Did funds that looked best against the S&amp;P 500 over three years keep beating it the next year? Each December since 2000, funds trading at least $2 million a day were ranked; the table shows the median fund's return over the next 12 months against the S&amp;P 500 fund, averaged over the years.</p>" + h + "</tbody></table></div>";
  }

  function fundsHtml(doc) {
    var n = k(doc), list = doc.active || [];
    if (list.indexOf("SPY") > 0) list = ["SPY"].concat(list.filter(function (x) { return x !== "SPY"; }));
    var h = "<table class='fs-t' id='fs-funds-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Fund</th><th class='l'>Behaves like</th><th class='l'>Mix</th><th>Fit</th><th>Tracking a year</th></tr></thead><tbody>";
    list.forEach(function (t) { var r = doc.rows[t]; if (!r) return; h += "<tr class='pick" + (t === "SPY" ? " bench" : "") + "' data-fs-a='" + esc(t) + "'><th class='l'>" + esc(t) + "</th><td class='l'>" + esc(mixLabel(doc, r)) + "</td><td class='l'>" + bar(doc, r) + "</td><td>" + pc(r[n]) + "</td><td>" + (r[n + 1] == null ? "–" : r[n + 1].toFixed(1) + "%") + "</td></tr>"; });
    return h + "</tbody></table>";
  }

  function bookMix(doc, raw) {
    var o = null; try { o = JSON.parse(raw || "null"); } catch (e) { o = null; }
    var h = o && o.books && o.books[o.name] ? o.books[o.name] : null;
    if (!h || !h.length) return null;
    var n = k(doc), w = [], miss = [], cov = 0, tot = 0;
    for (var i = 0; i < n; i++) w.push(0);
    h.forEach(function (x) {
      var s = String(x[0] || "").toUpperCase(), p = +x[1] || 0; tot += p;
      var r = doc.rows[ALIAS[s] || s];
      if (!r) { if (p > 0) miss.push(s); return; }
      cov += p; for (var j = 0; j < n; j++) w[j] += p * r[j];
    });
    if (cov <= 0) return { name: o.name, miss: miss, cov: 0 };
    return { name: o.name, w: w.map(function (x) { return x / cov; }), cov: cov / (tot || 1), miss: miss };
  }

  function bookHtml(doc, raw) {
    var b = bookMix(doc, raw);
    if (!b) return "<p class='mut'>No saved portfolio on this device. Save one on the Portfolio page and its mix shows here.</p>";
    if (!b.w) return "<p class='mut'>None of the holdings in " + esc(b.name) + " has a fit here (" + esc(b.miss.join(", ")) + ").</p>";
    return "<div data-fs-book='1'><p><b>" + esc(b.name) + "</b> behaves like <b>" + esc(mixLabel(doc, b.w)) + "</b> (" + Math.round(100 * b.cov) + "% of it covered" + (b.miss.length ? "; no fit for " + esc(b.miss.join(", ")) + ", such as coins or very new listings" : "") + ").</p>" + bar(doc, b.w) + "</div>";
  }

  function driftSvg(doc, t, w) {
    var d = (doc.drift || {})[t];
    if (!d || d.length < 2) return "<p class='mut'>Drift is kept for the 150 most traded funds; " + esc(t) + " is not one of them.</p>";
    w = w || 900;
    var n = k(doc), H = 230, L = 40, R = 12, T = 10, B = 26, cw = (w - L - R) / d.length;
    var s = "<svg class='fs-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='mix drift'>";
    [0, 25, 50, 75, 100].forEach(function (g) { var y = T + (H - T - B) * (1 - g / 100); s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + y.toFixed(1) + "' y2='" + y.toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (y + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + g + "%</text>"; });
    d.forEach(function (row, i) {
      var x = L + i * cw + 2, acc = 0;
      for (var j = 0; j < n; j++) {
        var v = row[1 + j]; if (v < 0.005) continue;
        var y1 = T + (H - T - B) * (1 - acc - v), hh = (H - T - B) * v;
        s += "<rect data-fs-d='" + row[0] + "' x='" + x.toFixed(1) + "' y='" + y1.toFixed(1) + "' width='" + Math.max(1, cw - 4).toFixed(1) + "' height='" + hh.toFixed(1) + "' fill='" + COLORS[j] + "' data-tip='" + esc(row[0] + ": " + doc.factors[j].n + " " + Math.round(100 * v) + "%") + "'/>";
        acc += v;
      }
      s += "<text x='" + (x + cw / 2 - 2).toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle' class='ax'>" + row[0].slice(0, 4) + "</text>";
    });
    return s + "</svg>";
  }

  function testHtml(doc) {
    var t = doc.test; if (!t) return "<p class='mut'>No check yet.</p>";
    return "<p class='fs-note' style='font-size:13px;color:var(--tx)'>Across the " + t.funds + " most traded funds, the mix fitted on the three years to " + esc(t.fitted_to) + " explained a median <b>" + pc(t.fit_in) + "</b> of their monthly moves in those years and <b>" + pc(t.next_year) + "</b> in the following year, held fixed. " + t.held_80 + "% of the funds kept a fit of 80% or more out of sample. Style analysis describes; it does not forecast returns.</p>" + perfTestHtml(doc);
  }

  function mount(win) {
    var d = win.document, doc = null, pick = "SPY";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    function show(t) {
      pick = t; $("fs-one").innerHTML = oneHtml(doc, t);
      $("fs-drift-h").firstChild.nodeValue = t + ": how the mix drifted ";
      $("fs-drift").innerHTML = driftSvg(doc, t, wd("fs-drift"));
      d.body.setAttribute("data-fs-pick", t);
    }
    d.addEventListener("click", function (e) {
      if (!doc) return;
      var el = e.target.closest && e.target.closest("[data-fs-a]");
      if (!el) return;
      show(el.getAttribute("data-fs-a"));
      if ($("s-look")) $("s-look").scrollIntoView({ behavior: "smooth", block: "start" });
    });
    var tip = $("fs-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/fund-style.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("fund style " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("fs-status").textContent = "Three years of monthly returns to " + (j.month || "–") + " · " + ((j.counts || {}).funds || 0) + " funds and " + ((j.counts || {}).stocks || 0) + " stocks · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("fs-read").textContent = j.read || "";
      $("fs-tiles").innerHTML = tiles(j);
      $("fs-key").innerHTML = key(j);
      $("fs-funds").innerHTML = fundsHtml(j);
      if ($("fs-perf")) $("fs-perf").innerHTML = perfHtml(j);
      $("fs-test").innerHTML = testHtml(j);
      var raw = null; try { raw = win.localStorage.getItem(STORE); } catch (e) { raw = null; }
      $("fs-book").innerHTML = bookHtml(j, raw);
      var q = $("fs-q");
      q.addEventListener("input", function () { var t = q.value.trim().toUpperCase(); if (t && j.rows[t]) show(t); $("fs-q-note").textContent = t && !j.rows[t] ? "no fit for " + t + " yet" : ""; });
      show("SPY");
      d.body.setAttribute("data-fs-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-fs-ready", "error"); $("fs-status").textContent = "Could not read fund style analysis (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, oneHtml: oneHtml, fundsHtml: fundsHtml, bookMix: bookMix, bookHtml: bookHtml, driftSvg: driftSvg, testHtml: testHtml, mixLabel: mixLabel, perfHtml: perfHtml, perfOne: perfOne, perfTestHtml: perfTestHtml };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHFundStyle = api;
})(typeof window !== "undefined" ? window : globalThis);
