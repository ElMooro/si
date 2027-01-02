/* jh-credit-cycle.js 1.0.0 - Credit cycle page (credit-cycle.html): every country's private credit against its long-run trend (the BIS
   credit-to-GDP gap, the Basel warning gauge), debt service, real house prices and household and company debt; a country's history with
   a Level / Change on a year switch; the gap by year; and how often a gap above 10 came before a house price slump or a credit squeeze.
   Reads /data/credit-cycle.json from justhodl-credit-cycle. 2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function f1(v, plus) { return v == null || !isFinite(v) ? "–" : (plus && v > 0 ? "+" : "") + v.toFixed(1); }
  function col(v, warn, mid) { if (v == null) return "mut"; return v > warn ? "dn" : v > mid ? "am" : "up"; }
  var ZONE = { warn: "Above 10: warning", build: "2 to 10: building", calm: "Below 2" };
  function qadd(p, n) { var y = +p.slice(0, 4), q = +p.slice(-1), k = y * 4 + q - 1 + n; return Math.floor(k / 4) + "-Q" + (k % 4 + 1); }
  function unpack(pk) { if (!pk) return []; var out = [], p = pk[0]; for (var i = 0; i < pk[1].length; i++) { if (pk[1][i] != null) out.push([p, pk[1][i]]); p = qadd(p, 1); } return out; }
  function qt(p) { var y = +p.slice(0, 4), q = +p.slice(-1); return y + (q - 0.5) / 4; }

  function tiles(doc) {
    var us = (doc.rows || []).filter(function (r) { return r.a === "US"; })[0] || {}, c = doc.counts || {};
    var AG = { XW: 1, XM: 1, "5R": 1, "4T": 1, G2: 1, "5A": 1 };
    var top = (doc.rows || []).filter(function (r) { return r.a !== "US" && !AG[r.a] && r.gap != null; })[0] || {};
    function tile(k, v, x) { return "<div class='cc-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("US credit gap", f1(us.gap, true) + " pts", esc(us.q || "") + ", " + (ZONE[us.zone] || "")) + tile("US debt service", us.dsr == null ? "–" : f1(us.dsr) + "%", "of income; average " + f1(us.dsr_avg) + "%") +
      tile("Countries above 10", (c.warn || 0) + " of " + (c.countries || 0), (c.build || 0) + " more between 2 and 10") + tile("Most stretched", esc(top.n || "–"), f1(top.gap, true) + " pts, " + esc(top.q || "")) +
      tile("Newest quarter", esc(doc.newest || "–"), "BIS releases each quarter");
  }

  function rowsHtml(doc) {
    var h = "<table class='cc-t' id='cc-rows-t'><thead><tr><th class='l'>Country</th><th>Credit gap, pts</th><th>Change on a year</th><th class='l'>Zone</th><th>Quarters above 10</th><th>Highest gap (when)</th>" +
      "<th>Credit to GDP %</th><th>Household debt % GDP</th><th>Company debt % GDP</th><th>Debt service % income</th><th>vs its average</th><th>Real house prices, yoy %</th><th>From peak %</th><th class='l'>Quarter</th></tr></thead><tbody>";
    (doc.rows || []).forEach(function (r) {
      h += "<tr class='pick" + (r.a === "US" || /^(XW|XM|5R|4T|G2|5A)$/.test(r.a) ? " bench" : "") + "' data-cc-a='" + esc(r.a) + "'><th class='l'>" + esc(r.n) + "</th><td class='" + col(r.gap, 10, 2) + "'>" + f1(r.gap, true) + "</td><td>" + f1(r.gap_c4, true) +
        "</td><td class='l'>" + (ZONE[r.zone] || "<span class='mut'>–</span>") + "</td><td>" + (r.warn_q == null ? "–" : r.warn_q) + "</td><td>" + (r.gap_max == null ? "–" : f1(r.gap_max, true) + " <span class='mut'>" + esc(r.gap_max_q) + "</span>") +
        "</td><td>" + f1(r.ratio) + "</td><td>" + f1(r.credit_h) + "</td><td>" + f1(r.credit_n) + "</td><td>" + f1(r.dsr) + "</td><td class='" + col(r.dsr_dev, 2, 0) + "'>" + f1(r.dsr_dev, true) +
        "</td><td>" + f1(r.house_yoy, true) + "</td><td>" + f1(r.house_dd) + "</td><td class='l mut'>" + esc(r.q || r.house_q || "") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  /* one country's lines: gap with the 2 and 10 lines, or credit-to-GDP against its trend, debt service, real house prices; mode 'chg' = change on a year */
  function chartSvg(doc, a, mode, w) {
    w = w || 900;
    var hs = (doc.hist || {})[a] || {};
    var defs = [["gap", "Credit gap, pts", "#ff9f43"], ["dsr", "Debt service, % of income", "#4da3ff"], ["house_yoy", "Real house prices, yoy %", "#2fbf71"]];
    if (mode === "ratio") defs = [["ratio", "Credit to GDP %", "#ff9f43"], ["trend", "Long-run trend", "#8a91a0"], ["credit_h", "Households", "#4da3ff"], ["credit_n", "Companies", "#c77dff"]];
    var lines = defs.map(function (d) {
      var pts = unpack(hs[d[0]]);
      if (mode === "chg") { var m = {}; pts.forEach(function (p) { m[p[0]] = p[1]; }); pts = pts.map(function (p) { var b = m[qadd(p[0], -4)]; return b == null ? null : [p[0], p[1] - b]; }).filter(Boolean); }
      return { k: d[0], n: d[1] + (mode === "chg" ? ", change on a year" : ""), c: d[2], pts: pts };
    }).filter(function (l) { return l.pts.length > 3; });
    if (!lines.length) return "<p class='mut'>No BIS history for this country.</p>";
    var all = [].concat.apply([], lines.map(function (l) { return l.pts; }));
    var x0 = Math.min.apply(null, all.map(function (p) { return qt(p[0]); })), x1 = Math.max.apply(null, all.map(function (p) { return qt(p[0]); }));
    var vs = all.map(function (p) { return p[1]; }).concat(mode === "gap" ? [10, 2, 0] : [0]);
    var lo = Math.min.apply(null, vs), hi = Math.max.apply(null, vs), pad = (hi - lo) * 0.06 || 1; lo -= pad; hi += pad;
    var H = 300, L = 46, R = 12, T = 14, B = 26;
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='cc-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='credit cycle history'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(0) + "</text>"; }
    var step = (x1 - x0) > 40 ? 10 : 5;
    for (var y = Math.ceil(x0 / step) * step; y <= x1; y += step) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    if (mode === "gap") {
      s += "<rect x='" + L + "' width='" + (w - L - R) + "' y='" + Y(hi).toFixed(1) + "' height='" + Math.max(0, Y(10) - Y(hi)).toFixed(1) + "' fill='#ff5c6c' fill-opacity='.08'/>";
      [[10, "#ff5c6c", "10: Basel warning"], [2, "#d28e05", "2"], [0, "#59606e", ""]].forEach(function (z) { s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(z[0]).toFixed(1) + "' y2='" + Y(z[0]).toFixed(1) + "' stroke='" + z[1] + "' stroke-dasharray='4 3'/>" + (z[2] ? "<text x='" + (w - R - 4) + "' y='" + (Y(z[0]) - 4).toFixed(1) + "' text-anchor='end' class='ax'>" + z[2] + "</text>" : ""); });
    } else s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#59606e'/>";
    lines.forEach(function (l) {
      s += "<path data-cc-line='" + l.k + "' d='" + l.pts.map(function (p, i) { return (i ? "L" : "M") + X(qt(p[0])).toFixed(1) + " " + Y(p[1]).toFixed(1); }).join("") + "' fill='none' stroke='" + l.c + "' stroke-width='1.6'/>";
      var lp = l.pts[l.pts.length - 1];
      s += "<circle cx='" + X(qt(lp[0])).toFixed(1) + "' cy='" + Y(lp[1]).toFixed(1) + "' r='3' fill='" + l.c + "' data-tip='" + esc(l.n) + ": " + lp[1].toFixed(1) + " (" + lp[0] + ")'/>";
    });
    s += "</svg><div class='cc-key'>" + lines.map(function (l) { return "<span><i style='background:" + l.c + "'></i>" + esc(l.n) + "</span>"; }).join("") + "</div>";
    return s;
  }

  function heatHtml(doc) {
    var ys = {}, rows = doc.rows || [], yrs = doc.years || {};
    rows.forEach(function (r) { Object.keys(yrs[r.a] || {}).forEach(function (y) { ys[y] = 1; }); });
    var list = Object.keys(ys).map(Number).sort(function (a, b) { return a - b; });
    if (!list.length) return "";
    var h = "<table class='cc-t cc-heat' id='cc-heat-t'><thead><tr><th class='l'>Country</th>" + list.map(function (y) { return "<th>" + String(y).slice(2) + "</th>"; }).join("") + "</tr></thead><tbody>";
    rows.forEach(function (r) {
      var row = yrs[r.a]; if (!row) return;
      h += "<tr data-cc-hy='" + esc(r.a) + "'><th class='l'>" + esc(r.n) + "</th>" + list.map(function (y) {
        var v = row[y]; if (v == null) return "<td></td>";
        var a = Math.min(1, Math.abs(v) / 20), bg = v > 0 ? "rgba(255,92,108," + (0.12 + 0.75 * a).toFixed(2) + ")" : "rgba(77,163,255," + (0.12 + 0.6 * a).toFixed(2) + ")";
        return "<td style='background:" + bg + "' data-tip='" + esc(r.n) + " " + y + ": " + v.toFixed(1) + " pts'>" + Math.round(v) + "</td>";
      }).join("") + "</tr>";
    });
    return h + "</tbody></table>";
  }

  function testHtml(doc) {
    var t = doc.test || {}, h = "<table class='cc-t' id='cc-test-t'><thead><tr><th class='l'>What followed within 3 years</th><th class='l'>Period</th><th>Quarters with a gap above 10</th><th>Followed by it</th><th>Any quarter</th><th>Countries</th></tr></thead><tbody>";
    [["slump", "Real house prices fell 10% or more"], ["crunch", "Credit to GDP fell 5 points or more"]].forEach(function (w) {
      [["early", "before 2000"], ["late", "2000 on"]].forEach(function (p, i) {
        var x = t[w[0] + "_" + p[0]] || {};
        h += "<tr data-cc-t='" + w[0] + "_" + p[0] + "'><th class='l'>" + (i ? "" : w[1]) + "</th><td class='l'>" + p[1] + "</td><td>" + (x.n_warn || 0) + "</td><td>" + (x.share_warn == null ? "–" : x.share_warn + "%") + "</td><td>" + (x.share_all == null ? "–" : x.share_all + "%") + "</td><td>" + (x.countries || 0) + "</td></tr>";
      });
    });
    return h + "</tbody></table>";
  }

  function episodesHtml(doc) {
    var nm = {}; (doc.rows || []).forEach(function (r) { nm[r.a] = r.n; });
    var h = "<table class='cc-t' id='cc-ep-t'><thead><tr><th class='l'>Country</th><th class='l'>Went above 10</th><th>Gap then</th><th>Highest in 6 years</th><th>Real house prices, deepest fall in 3 years</th><th class='l'>House price slump</th><th class='l'>Credit squeeze</th></tr></thead><tbody>";
    (doc.episodes || []).forEach(function (e) {
      function yn(v) { return v == null ? "<span class='mut'>not yet known</span>" : v ? "<span class='dn'>yes</span>" : "no"; }
      h += "<tr data-cc-ep='" + esc(e.a + e.q) + "'><th class='l'>" + esc(nm[e.a] || e.a) + "</th><td class='l'>" + esc(e.q) + "</td><td>" + f1(e.gap, true) + "</td><td>" + f1(e.peak, true) + "</td><td>" + f1(e.house_low) + "</td><td class='l'>" + yn(e.slump) + "</td><td class='l'>" + yn(e.crunch) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function mount(win) {
    var d = win.document, doc = null, pick = "US", mode = "gap";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    var tip = $("cc-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 260) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    function drawOne() {
      var r = (doc.rows || []).filter(function (x) { return x.a === pick; })[0] || {};
      $("cc-one-h").textContent = (r.n || pick) + (mode === "ratio" ? ": credit to GDP against its trend" : ": credit gap, debt service and real house prices");
      $("cc-one").innerHTML = chartSvg(doc, pick, mode, wd("cc-one"));
      d.body.setAttribute("data-cc-pick", pick); d.body.setAttribute("data-cc-mode", mode);
      Array.prototype.forEach.call(d.querySelectorAll("[data-cc-mode-b]"), function (b) { b.classList.toggle("on", b.getAttribute("data-cc-mode-b") === mode); });
    }
    d.addEventListener("click", function (e) {
      var tr = e.target.closest && e.target.closest("tr[data-cc-a]");
      if (tr) { pick = tr.getAttribute("data-cc-a"); drawOne(); $("s-one").scrollIntoView({ behavior: "smooth", block: "start" }); return; }
      var b = e.target.closest && e.target.closest("[data-cc-mode-b]");
      if (b) { mode = b.getAttribute("data-cc-mode-b"); drawOne(); }
    });
    win.fetch("/data/credit-cycle.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("credit cycle " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("cc-status").textContent = "BIS figures to " + (j.newest || "?") + " · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("cc-read").textContent = j.read || "";
      $("cc-tiles").innerHTML = tiles(j);
      $("cc-rows").innerHTML = rowsHtml(j);
      $("cc-heat").innerHTML = heatHtml(j);
      $("cc-test").innerHTML = testHtml(j);
      $("cc-ep").innerHTML = episodesHtml(j);
      $("cc-credit").textContent = j.credit || "";
      drawOne();
      d.body.setAttribute("data-cc-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-cc-ready", "error"); $("cc-status").textContent = "Could not read the credit cycle book (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, rowsHtml: rowsHtml, chartSvg: chartSvg, heatHtml: heatHtml, testHtml: testHtml, episodesHtml: episodesHtml, unpack: unpack };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHCreditCycle = api;
})(typeof window !== "undefined" ? window : globalThis);
