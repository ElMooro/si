/* jh-drought.js 1.0.0 - Drought page (drought.html): the US Drought Monitor's weekly shares since 2000 for the lower 48, each state
   and four farm belts (corn, soybeans, wheat, cattle), with the change on a year, every year since 2000, and a test of whether a
   belt newly in drought moved its crop's price. Reads /data/drought-book.json from justhodl-drought-book. The drought part of
   Bloomberg WETR for JustHodl, 2026-12-30. */
(function (root) {
  "use strict";
  var TILES = [["ME", 11, 0], ["WI", 6, 1], ["VT", 10, 1], ["NH", 11, 1], ["WA", 1, 2], ["ID", 2, 2], ["MT", 3, 2], ["ND", 4, 2], ["MN", 5, 2], ["IL", 6, 2], ["MI", 7, 2],
    ["NY", 9, 2], ["MA", 10, 2], ["OR", 1, 3], ["NV", 2, 3], ["WY", 3, 3], ["SD", 4, 3], ["IA", 5, 3], ["IN", 6, 3], ["OH", 7, 3], ["PA", 8, 3], ["NJ", 9, 3], ["CT", 10, 3],
    ["RI", 11, 3], ["CA", 1, 4], ["UT", 2, 4], ["CO", 3, 4], ["NE", 4, 4], ["MO", 5, 4], ["KY", 6, 4], ["WV", 7, 4], ["VA", 8, 4], ["MD", 9, 4], ["DE", 10, 4],
    ["AZ", 2, 5], ["NM", 3, 5], ["KS", 4, 5], ["AR", 5, 5], ["TN", 6, 5], ["NC", 7, 5], ["SC", 8, 5], ["OK", 4, 6], ["LA", 5, 6], ["MS", 6, 6], ["AL", 7, 6], ["GA", 8, 6],
    ["TX", 4, 7], ["FL", 9, 7]];
  var BELT_COL = { corn: "#e0b53a", soybeans: "#2fbf71", wheat: "#d28e05", cattle: "#ff5c6c" };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function p0(v) { return v == null || !isFinite(v) ? "–" : v.toFixed(v >= 10 ? 0 : 1) + "%"; }
  function ch(v) { if (v == null || !isFinite(v)) return "<span class='mut'>–</span>"; return "<span class='" + (v > 0 ? "dn" : v < 0 ? "up" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(1) + "</span>"; }
  function ord(n) { n = Math.round(n); var s = ["th", "st", "nd", "rd"], v = n % 100; return n + (s[(v - 20) % 10] || s[v] || s[0]); }
  /* colour of a share in drought: grey none, amber to deep red */
  function col(v) {
    if (v == null) return "#14161c";
    if (v < 1) return "#1b2230";
    var t = Math.min(1, v / 100), r = Math.round(150 + 105 * t), g = Math.round(120 - 95 * t), b = Math.round(40 - 20 * t);
    return "rgb(" + r + "," + g + "," + b + ")";
  }

  function mapSvg(doc, w) {
    w = w || 760;
    var by = {};
    (doc.states || []).forEach(function (r) { by[r.s] = r; });
    var cw = (w - 20) / 12, chh = cw * 0.82, H = Math.round(chh * 8 + 12);
    var s = "<svg class='dr-svg' id='dr-map-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='share of each state in drought'>";
    TILES.forEach(function (t) {
      var r = by[t[0]], x = 10 + t[1] * cw - cw * 0.5, y = 6 + t[2] * chh, v = r ? r.d1 : null;
      s += "<g class='dr-tile' data-dr-s='" + t[0] + "' data-tip='" + esc((r ? r.n : t[0]) + ": " + p0(v) + " in drought, " + p0(r && r.d2) + " severe or worse" + (r && r.c52 != null ? ", " + (r.c52 > 0 ? "+" : "") + r.c52.toFixed(0) + " points on a year" : "")) + "'>" +
        "<rect x='" + (x + 2).toFixed(1) + "' y='" + (y + 2).toFixed(1) + "' width='" + (cw - 4).toFixed(1) + "' height='" + (chh - 4).toFixed(1) + "' rx='5' fill='" + col(v) + "'/>" +
        "<text x='" + (x + cw / 2).toFixed(1) + "' y='" + (y + chh / 2 - 1).toFixed(1) + "' text-anchor='middle' class='dr-tl'>" + t[0] + "</text>" +
        "<text x='" + (x + cw / 2).toFixed(1) + "' y='" + (y + chh / 2 + 12).toFixed(1) + "' text-anchor='middle' class='dr-tv'>" + (v == null ? "" : Math.round(v) + "%") + "</text></g>";
    });
    return s + "</svg>";
  }

  /* weekly lines since 2000; mode level (share) or yoy (change against 52 weeks before) */
  function linesSvg(weeks, lines, w, mode, label) {
    w = w || 900;
    var H = 250, L = 42, R = 12, T = 12, B = 24, n = weeks.length;
    if (n < 60) return "<p class='mut'>Too few weeks.</p>";
    var ser = lines.map(function (ln) {
      var v = ln.v;
      if (mode === "yoy") v = v.map(function (x, i) { return i >= 52 && x != null && v[i - 52] != null ? x - v[i - 52] : null; });
      return { v: v, c: ln.c, n: ln.n };
    });
    var all = [];
    ser.forEach(function (sr) { sr.v.forEach(function (x) { if (x != null) all.push(x); }); });
    var lo = mode === "yoy" ? Math.min.apply(null, all) : 0, hi = Math.max.apply(null, all);
    if (hi === lo) hi = lo + 1;
    var X = function (i) { return L + (w - L - R) * i / (n - 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='dr-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(label || "drought since 2000") + "'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + Math.round(gv) + "</text>"; }
    if (mode === "yoy") s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#59606e'/>";
    var lastY = "";
    weeks.forEach(function (k, i) { var y = k.slice(0, 4); if (y !== lastY && +y % 2 === 0) { s += "<text x='" + X(i).toFixed(1) + "' y='" + (H - 6) + "' class='ax'>" + y + "</text>"; } lastY = y; });
    ser.forEach(function (sr) {
      var d = "", pen = false;
      sr.v.forEach(function (x, i) { if (x == null) { pen = false; return; } d += (pen ? "L" : "M") + X(i).toFixed(1) + " " + Y(x).toFixed(1); pen = true; });
      s += "<path d='" + d + "' fill='none' stroke='" + sr.c + "' stroke-width='1.6'/>";
    });
    return s + "</svg>";
  }

  function beltsHtml(doc) {
    var h = "<table class='dr-t' id='dr-belts-t'><thead><tr><th class='l'>Farm belt</th><th>In drought now</th><th>Change on a year</th><th>Against its own past</th><th class='l'>Its ten states</th></tr></thead><tbody>";
    (doc.belts || []).forEach(function (b) {
      h += "<tr data-dr-b='" + esc(b.b) + "'><th class='l'><span class='dot' style='background:" + (BELT_COL[b.b] || "#888") + "'></span>" + esc(b.name) + "</th><td>" + p0(b.d1) + "</td><td>" + ch(b.c52) +
        "</td><td>" + (b.pct == null ? "–" : "drier than " + Math.round(b.pct) + "% of weeks") + "</td><td class='l mut'>" + esc((b.states || []).join(" ")) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function statesHtml(doc) {
    var h = "<table class='dr-t' id='dr-states-t'><thead><tr><th class='l'>State</th><th>Abnormally dry or worse</th><th>In drought (D1+)</th><th>Severe (D2+)</th><th>Extreme (D3+)</th><th>Exceptional (D4)</th>" +
      "<th>Index (0 to 500)</th><th>Drought change, 4 weeks</th><th>Change on a year</th><th>Weeks in a row in drought</th></tr></thead><tbody>";
    var rows = [doc.national].concat(doc.states || []);
    rows.forEach(function (r, i) {
      if (!r) return;
      h += "<tr class='" + (i === 0 ? "bench" : "pick") + "' data-dr-s='" + esc(r.s) + "'><th class='l'>" + esc(r.n) + "</th><td>" + p0(r.d0) + "</td><td>" + p0(r.d1) + "</td><td>" + p0(r.d2) + "</td><td>" + p0(r.d3) + "</td><td>" + p0(r.d4) +
        "</td><td>" + (r.dsci == null ? "–" : Math.round(r.dsci)) + "</td><td>" + ch(r.c4) + "</td><td>" + ch(r.c52) + "</td><td>" + (r.streak || 0) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function yearsHtml(doc) {
    var ys = (doc.years || []).slice().reverse();
    var h = "<table class='dr-t' id='dr-years-t'><thead><tr><th class='l'>Year</th><th>Average in drought</th><th>Change on a year</th><th>Driest week</th><th>Share then</th><th>Extreme at worst</th><th>Corn belt at worst</th><th>Wheat states at worst</th><th>Cattle states at worst</th></tr></thead><tbody>";
    ys.forEach(function (y) {
      h += "<tr><th class='l'>" + y.y + (y.weeks < 50 ? " <span class='mut'>(" + y.weeks + " weeks)</span>" : "") + "</th><td>" + p0(y.avg_d1) + "</td><td>" + ch(y.chg) + "</td><td>" + esc(y.peak_week) + "</td><td>" + p0(y.peak_d1) +
        "</td><td>" + p0(y.peak_d3) + "</td><td>" + p0(y.corn) + "</td><td>" + p0(y.wheat) + "</td><td>" + p0(y.cattle) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function testHtml(doc) {
    var r = doc.rules || {};
    var h = "<table class='dr-t' id='dr-test-t'><thead><tr><th class='l'>Belt and price</th><th>Period</th><th>Times</th><th>Price 3 months on</th><th>Higher</th><th>Any growing-season month</th><th>Higher</th><th class='l'>Verdict</th></tr></thead><tbody>";
    (doc.belts || []).forEach(function (b) {
      var t = (doc.tests || {})[b.b];
      if (!t) return;
      [["early", "2000 to 2012"], ["late", "2013 on"]].forEach(function (p, i) {
        var x = t[p[0]] || {};
        h += "<tr data-dr-t='" + esc(b.b) + "'><th class='l'>" + (i ? "" : esc(b.name)) + "</th><td>" + p[1] + "</td><td>" + (x.n || 0) + "</td><td>" + (x.avg3m == null ? "–" : (x.avg3m > 0 ? "+" : "") + x.avg3m.toFixed(1) + "%") +
          "</td><td>" + (x.up == null ? "–" : x.up + "%") + "</td><td>" + (x.all_avg3m == null ? "–" : (x.all_avg3m > 0 ? "+" : "") + x.all_avg3m.toFixed(1) + "%") + "</td><td>" + (x.all_up == null ? "–" : x.all_up + "%") +
          "</td><td class='l'>" + (i ? "" : esc(t.verdict)) + "</td></tr>";
      });
    });
    return h + "</tbody></table><p class='dr-note'>A case is a growing-season month (May to September) when the belt's share in drought had risen " + (r.rise || 15) + " points or more over the two months before. Prices are the IMF's monthly world prices.</p>";
  }

  function mount(win) {
    var d = win.document, doc = null, mode = "level", pick = "US";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    function drawHist() {
      var S = doc.series || {}, wk = (S.d1 || {}).w || [];
      var lines = [{ v: (S.d1 || {}).v || [], c: "#ff8a3d", n: "In drought" }, { v: (S.d3 || {}).v || [], c: "#ff3b4e", n: "Extreme or worse" }];
      $("dr-hist").innerHTML = linesSvg(wk, lines, wd("dr-hist"), mode, "lower 48 in drought since 2000");
      var bl = Object.keys(S.belts || {}).map(function (b) {
        var sb = S.belts[b], at = {}; sb.w.forEach(function (k, i) { at[k] = sb.v[i]; });
        return { v: wk.map(function (k) { return at[k] == null ? null : at[k]; }), c: BELT_COL[b] || "#888", n: b };
      });
      $("dr-belt-lines").innerHTML = linesSvg(wk, bl, wd("dr-belt-lines"), mode, "farm belts in drought since 2000");
      var sv = (S.states || {})[pick];
      $("dr-one").innerHTML = pick === "US" ? "<p class='mut'>Press a state on the map or in the table to see its weeks since 2000.</p>" :
        "<h3 id='dr-one-h'>" + esc(((doc.states || []).filter(function (r) { return r.s === pick; })[0] || {}).n || pick) + " in drought</h3>" + linesSvg(wk, [{ v: sv || [], c: "#ff8a3d", n: pick }], wd("dr-one"), mode, pick + " in drought since 2000");
      d.body.setAttribute("data-dr-mode", mode);
      d.body.setAttribute("data-dr-state", pick);
      Array.prototype.forEach.call(d.querySelectorAll("[data-dr-mode-b]"), function (b) { b.classList.toggle("on", b.getAttribute("data-dr-mode-b") === mode); });
    }
    Array.prototype.forEach.call(d.querySelectorAll("[data-dr-mode-b]"), function (b) { b.addEventListener("click", function () { mode = b.getAttribute("data-dr-mode-b"); if (doc) drawHist(); }); });
    d.addEventListener("click", function (e) {
      var el = e.target.closest && e.target.closest("[data-dr-s]");
      if (!el || !doc) return;
      pick = el.getAttribute("data-dr-s");
      drawHist();
      if (pick !== "US" && $("s-one")) $("s-one").scrollIntoView({ behavior: "smooth", block: "start" });
    });
    var tip = $("dr-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 300) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/drought-book.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("drought " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      var nat = j.national || {};
      $("dr-status").textContent = "Drought Monitor week of " + (j.as_of || "?") + " · weekly since " + (j.first_week || "2000") + " · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("dr-read").textContent = (j.read || "") + (nat.pct != null ? " That is more than in " + ord(nat.pct) + " percent of weeks since 2000." : "");
      $("dr-map").innerHTML = mapSvg(j, Math.max(340, Math.min(900, $("dr-map").clientWidth || 760)));
      $("dr-belts").innerHTML = beltsHtml(j);
      $("dr-states").innerHTML = statesHtml(j);
      $("dr-years").innerHTML = yearsHtml(j);
      $("dr-test").innerHTML = testHtml(j);
      drawHist();
      d.body.setAttribute("data-dr-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-dr-ready", "error"); $("dr-status").textContent = "Could not read the drought book (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, mapSvg: mapSvg, linesSvg: linesSvg, beltsHtml: beltsHtml, statesHtml: statesHtml, yearsHtml: yearsHtml, testHtml: testHtml, col: col, TILES: TILES };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHDrought = api;
})(typeof window !== "undefined" ? window : globalThis);
