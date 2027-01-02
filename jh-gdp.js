/* jh-gdp.js 1.0.0 - GDP breakdown page (gdp.html): what drove US growth each quarter from the BEA's contributions, quarter by quarter
   stacks, each part's history, growth measures (GDP, core demand, income), every year since 1930, and a test of core demand. Reads
   /data/gdp-breakdown.json from justhodl-gdp-breakdown. 2026-12-30. jh-reskin-skip */
(function (root) {
  "use strict";
  var COLORS = { DPCERY2Q224SBEA: "#4da3ff", A007RY2Q224SBEA: "#2fbf71", A014RY2Q224SBEA: "#d28e05", A019RY2Q224SBEA: "#b07cff", A822RY2Q224SBEA: "#8a91a0" };
  var NAMES = { DPCERY2Q224SBEA: "Consumer spending", A007RY2Q224SBEA: "Fixed investment", A014RY2Q224SBEA: "Inventories", A019RY2Q224SBEA: "Net exports", A822RY2Q224SBEA: "Government" };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pp(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(2) + "</span>"; }
  function pc(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + v.toFixed(1) + "%</span>"; }
  function t1(v) { return v == null || !isFinite(v) ? "–" : v.toFixed(1) + "%"; }
  function qt(q) { return +q.slice(0, 4) + (+q.slice(6, 7) - 0.5) / 4; }

  function tiles(doc) {
    var g = doc.gdp || {}, gr = {}; (doc.growth || []).forEach(function (x) { gr[x.c] = x; });
    var nw = (doc.now || []).slice(-1)[0];
    function tile(k, v, x) { return "<div class='gd-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    var core = gr.PB0000031Q225SBEA || {}, gdi = gr.A261RL1Q225SBEA || {};
    return tile("Real GDP, " + esc(String(g.q || "").replace("-", " ")), t1(g.v), "annual rate; " + t1(g.yoy) + " on a year; average since 1996 " + t1(g.long)) +
      tile("Core demand", t1(core.v), "final sales to private domestic buyers; last 4 quarters " + t1(core.avg4)) +
      tile("Income side (GDI)", t1(gdi.v), "GDP less GDI " + (g.v != null && gdi.v != null ? (g.v - gdi.v).toFixed(1) + " points" : "–")) +
      tile("Nowcast", nw && nw[0] > (g.q || "") ? t1(nw[1]) : "–", nw && nw[0] > (g.q || "") ? "Atlanta Fed GDPNow for " + esc(nw[0].replace("-", " ")) : "no newer quarter yet") +
      tile("Quarters shrinking", String(g.neg_last8 == null ? "–" : g.neg_last8) + " of 8", "the last two years");
  }

  function partsHtml(doc) {
    var h = "<table class='gd-t' id='gd-parts-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Part</th><th>Latest quarter</th><th>Quarter before</th><th>Last 4 quarters, average</th><th>The 4 before</th><th>Average since 1996</th><th>Share of growth</th></tr></thead><tbody>";
    var g = doc.gdp || {};
    h += "<tr class='bench'><th class='l'>Real GDP growth, % annual rate</th><td>" + pc(g.v) + "</td><td>" + pc(g.prev) + "</td><td>–</td><td>–</td><td>" + pc(g.long) + "</td><td>100%</td></tr>";
    (doc.rows || []).forEach(function (r) {
      h += "<tr class='pick' data-gd-c='" + esc(r.c) + "'><th class='l l" + r.lv + "'>" + (COLORS[r.c] ? "<i style='display:inline-block;width:9px;height:9px;border-radius:2px;margin-right:6px;background:" + COLORS[r.c] + "'></i>" : "") + esc(r.n) + "</th><td>" + pp(r.v) + "</td><td>" + pp(r.prev) + "</td><td>" + pp(r.avg4) + "</td><td>" + pp(r.avg4_y) + "</td><td>" + pp(r.long) + "</td><td>" + (r.share == null ? "–" : r.share + "%") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function stackSvg(doc, span, w) {
    var keys = Object.keys(COLORS).filter(function (k) { return (doc.stack || {})[k]; });
    var gl = {}; ((doc.growth || [])[0] || { line: [] }).line.forEach(function (q) { gl[q[0]] = q[1]; });
    var qs = Object.keys(gl).sort(); if (span !== "all") qs = qs.slice(-span);
    if (qs.length < 4) return "<p class='mut'>Too few quarters.</p>";
    var by = {}; keys.forEach(function (k) { by[k] = {}; doc.stack[k].forEach(function (q) { by[k][q[0]] = q[1]; }); });
    var hi = 0, lo = 0;
    qs.forEach(function (q) { var p = 0, n = 0; keys.forEach(function (k) { var v = by[k][q] || 0; if (v > 0) p += v; else n += v; }); hi = Math.max(hi, p, gl[q]); lo = Math.min(lo, n, gl[q]); });
    if (span === "all") { hi = Math.min(hi, 20); lo = Math.max(lo, -20); }
    w = w || 900;
    var H = 300, L = 40, R = 10, T = 12, B = 26, bw = (w - L - R) / qs.length;
    var Y = function (v) { return T + (H - T - B) * (1 - (Math.max(lo, Math.min(hi, v)) - lo) / ((hi - lo) || 1)); };
    var s = "<svg class='gd-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='contributions to growth'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(0) + "</text>"; }
    var path = "", lastY = null;
    qs.forEach(function (q, i) {
      var x = L + i * bw, up = 0, dn = 0, tip = q.replace("-", " ") + ": GDP " + (gl[q] == null ? "–" : gl[q].toFixed(1) + "%");
      keys.forEach(function (k) {
        var v = by[k][q]; if (v == null) return;
        tip += "; " + NAMES[k] + " " + (v > 0 ? "+" : "") + v.toFixed(2);
        var a = v >= 0 ? up : dn, b = a + v;
        if (v >= 0) up = b; else dn = b;
        var y1 = Y(Math.max(a, b)), y2 = Y(Math.min(a, b));
        s += "<rect x='" + (x + 0.5).toFixed(1) + "' y='" + y1.toFixed(1) + "' width='" + Math.max(0.6, bw - 1).toFixed(1) + "' height='" + Math.max(0.4, y2 - y1).toFixed(1) + "' fill='" + COLORS[k] + "'/>";
      });
      s += "<rect data-gd-q='" + esc(q) + "' x='" + x.toFixed(1) + "' y='" + T + "' width='" + bw.toFixed(1) + "' height='" + (H - T - B) + "' fill='transparent' data-tip='" + esc(tip) + "'/>";
      if (gl[q] != null) { path += (path ? "L" : "M") + (x + bw / 2).toFixed(1) + " " + Y(gl[q]).toFixed(1); }
      var yr = +q.slice(0, 4), every = qs.length > 200 ? 10 : qs.length > 60 ? 5 : 1;
      if (q.slice(5) === "Q1" && yr % every === 0) s += "<text x='" + x.toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + yr + "</text>";
    });
    s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#59606e'/>";
    s += "<path data-gd-line='gdp' d='" + path + "' fill='none' stroke='#e8ebf1' stroke-width='1.4'/>";
    return s + "</svg>";
  }

  function lineSvg(pts, w, opts) {
    opts = opts || {}; w = w || 900;
    if (!pts || pts.length < 4) return "<p class='mut'>Too few quarters.</p>";
    var H = 260, L = 44, R = 12, T = 14, B = 26;
    var x0 = qt(pts[0][0]), x1 = qt(pts[pts.length - 1][0]);
    var vs = pts.map(function (q) { return q[1]; }).concat([0]); var lo = Math.min.apply(null, vs), hi = Math.max.apply(null, vs);
    if (opts.clip) { lo = Math.max(lo, -opts.clip); hi = Math.min(hi, opts.clip); } if (hi - lo < 1) hi = lo + 1;
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (Math.max(lo, Math.min(hi, v)) - lo) / (hi - lo)); };
    var s = "<svg class='gd-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(opts.label || "history") + "'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(1) + "</text>"; }
    var step = (x1 - x0) > 40 ? 10 : (x1 - x0) > 12 ? 5 : 1;
    for (var y = Math.ceil(x0 / step) * step; y <= x1; y += step) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#59606e'/>";
    var bw = Math.max(0.8, (w - L - R) / pts.length - 0.6);
    pts.forEach(function (q) { var x = X(qt(q[0])), y = Y(q[1]), y0 = Y(0); s += "<rect x='" + (x - bw / 2).toFixed(1) + "' y='" + Math.min(y, y0).toFixed(1) + "' width='" + bw.toFixed(1) + "' height='" + Math.max(0.5, Math.abs(y0 - y)).toFixed(1) + "' fill='" + (q[1] >= 0 ? "#2fbf71" : "#ff5c6c") + "' opacity='0.8' data-tip='" + esc(q[0].replace("-", " ") + ": " + q[1].toFixed(2)) + "'/>"; });
    var avg = []; for (var i = 3; i < pts.length; i++) avg.push([pts[i][0], (pts[i][1] + pts[i - 1][1] + pts[i - 2][1] + pts[i - 3][1]) / 4]);
    s += "<path data-gd-line='" + esc(opts.k || "one") + "' d='" + avg.map(function (q, i) { return (i ? "L" : "M") + X(qt(q[0])).toFixed(1) + " " + Y(q[1]).toFixed(1); }).join("") + "' fill='none' stroke='#ff9f43' stroke-width='1.6'/>";
    return s + "</svg>";
  }

  function growthHtml(doc) {
    var h = "<table class='gd-t' id='gd-g-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Measure</th><th>Latest quarter</th><th>Quarter before</th><th>Last 4 quarters</th><th>Average since 1996</th><th class='l'>Quarter</th></tr></thead><tbody>";
    (doc.growth || []).forEach(function (g, i) { h += "<tr class='pick" + (i ? "" : " bench") + "' data-gd-g='" + esc(g.c) + "'><th class='l'>" + esc(g.n) + "</th><td>" + pc(g.v) + "</td><td>" + pc(g.prev) + "</td><td>" + pc(g.avg4) + "</td><td>" + pc(g.long) + "</td><td class='l mut'>" + esc(String(g.q).replace("-", " ")) + "</td></tr>"; });
    return h + "</tbody></table>";
  }

  function yearsSvg(rows, w) {
    if (!rows || rows.length < 5) return "<p class='mut'>Too few years.</p>";
    w = w || 900;
    var H = 240, L = 40, R = 10, T = 12, B = 26, bw = (w - L - R) / rows.length;
    var vs = rows.map(function (r) { return r[1]; }), lo = Math.min(0, Math.min.apply(null, vs)), hi = Math.max.apply(null, vs);
    var Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='gd-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='GDP growth each year'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(0) + "</text>"; }
    rows.forEach(function (r, i) {
      var x = L + i * bw, y = Y(Math.max(r[1], 0)), y0 = Y(Math.min(r[1], 0));
      s += "<rect data-gd-y='" + r[0] + "' x='" + (x + 0.5).toFixed(1) + "' y='" + y.toFixed(1) + "' width='" + Math.max(1, bw - 1).toFixed(1) + "' height='" + Math.max(0.8, y0 - y).toFixed(1) + "' fill='" + (r[1] < 0 ? "#ff5c6c" : "#2fbf71") + "' data-tip='" + r[0] + ": " + r[1].toFixed(1) + "%'/>";
      if (r[0] % 10 === 0) s += "<text x='" + (x + bw / 2).toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle' class='ax'>" + r[0] + "</text>";
    });
    return s + "</svg>";
  }

  function testHtml(doc) {
    var t = doc.test; if (!t || !t.early) return "<p class='mut'>No test yet.</p>";
    var h = "<table class='gd-t' id='gd-test-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Period</th><th>Quarters</th><th>GDP growth then next quarter's GDP (correlation)</th><th>Core demand then next quarter's GDP</th></tr></thead><tbody>";
    [["early", "Looked at"], ["late", "Judged on"]].forEach(function (k) { var x = t[k[0]] || {}; h += "<tr data-gd-t='" + k[0] + "'><th class='l'>" + k[1] + " (from " + esc(x.from || "?") + ")</th><td>" + (x.n || 0) + "</td><td>" + (x.gdp_then_gdp == null ? "–" : x.gdp_then_gdp.toFixed(2)) + "</td><td>" + (x.core_then_gdp == null ? "–" : x.core_then_gdp.toFixed(2)) + "</td></tr>"; });
    h += "</tbody></table>";
    var v = t.verdict === "held up in both periods" ? "<b class='up'>Held up in both periods.</b> This quarter's core demand lined up with next quarter's GDP better than GDP's own last reading did, before and after 1996; the swings in inventories, trade and government mostly wash out." :
      "<b class='am'>No edge.</b> Core demand did not line up with next quarter's GDP clearly and positively in both periods (it needs a correlation of 0.15 or more and 0.05 above GDP's own); since 1996 neither reading said much about the next quarter.";
    return "<p class='gd-note' style='font-size:13px;color:var(--tx)'>" + v + "</p>" + h;
  }

  function mount(win) {
    var d = win.document, doc = null, pick = "DPCERY2Q224SBEA", span = 40, gpick = "A191RL1Q225SBEA";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    function drawOne() {
      var r = (doc.rows || []).filter(function (x) { return x.c === pick; })[0] || {};
      var pts = (doc.stack || {})[pick];
      if (!pts) { pts = null; }
      $("gd-one-h").textContent = (r.n || pick) + ": contribution to growth each quarter, points (line: 4-quarter average)";
      $("gd-one").innerHTML = pts ? lineSvg(pts, wd("gd-one"), { k: "one", clip: 12, label: r.n }) : "<p class='mut'>Quarter by quarter history is kept for the five main parts; the table shows this part's latest figures.</p>";
      d.body.setAttribute("data-gd-pick", pick);
    }
    function drawStack() {
      $("gd-stack").innerHTML = stackSvg(doc, span, wd("gd-stack"));
      [].slice.call(d.querySelectorAll("[data-gd-span]")).forEach(function (b) { b.className = String(b.getAttribute("data-gd-span")) === String(span) ? "on" : ""; });
    }
    function drawGrowth() {
      var g = (doc.growth || []).filter(function (x) { return x.c === gpick; })[0];
      $("gd-gline").innerHTML = g ? lineSvg(g.line, wd("gd-gline"), { k: "g", clip: 15, label: g.n }) : "";
    }
    d.addEventListener("click", function (e) {
      if (!doc) return;
      var sp = e.target.closest && e.target.closest("[data-gd-span]");
      if (sp) { var v = sp.getAttribute("data-gd-span"); span = v === "all" ? "all" : +v; drawStack(); return; }
      var g = e.target.closest && e.target.closest("[data-gd-g]");
      if (g) { gpick = g.getAttribute("data-gd-g"); drawGrowth(); return; }
      var el = e.target.closest && e.target.closest("[data-gd-c]");
      if (!el) return;
      pick = el.getAttribute("data-gd-c"); drawOne();
      if ($("s-one")) $("s-one").scrollIntoView({ behavior: "smooth", block: "start" });
    });
    var tip = $("gd-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/gdp-breakdown.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("gdp " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("gd-status").textContent = "BEA figures to " + String(j.newest || "?").replace("-", " ") + " · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("gd-read").textContent = j.read || "";
      $("gd-tiles").innerHTML = tiles(j);
      $("gd-parts").innerHTML = partsHtml(j);
      $("gd-lg").innerHTML = Object.keys(COLORS).map(function (k) { return "<span><i style='background:" + COLORS[k] + "'></i>" + NAMES[k] + "</span>"; }).join("") + "<span><i style='background:#e8ebf1;height:2px'></i>GDP growth</span>";
      drawStack();
      $("gd-growth").innerHTML = growthHtml(j);
      drawGrowth();
      $("gd-years").innerHTML = yearsSvg(j.years, wd("gd-years"));
      $("gd-test").innerHTML = testHtml(j);
      drawOne();
      d.body.setAttribute("data-gd-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-gd-ready", "error"); $("gd-status").textContent = "Could not read the GDP breakdown (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, partsHtml: partsHtml, stackSvg: stackSvg, lineSvg: lineSvg, growthHtml: growthHtml, yearsSvg: yearsSvg, testHtml: testHtml };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHGdp = api;
})(typeof window !== "undefined" ? window : globalThis);
