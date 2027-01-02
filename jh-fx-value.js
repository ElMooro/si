/* jh-fx-value.js 1.1.0 - Currency valuation monitor page (fx-value.html): every currency's BIS real effective exchange rate against its own
   averages, its history, the world month by month and a test of cheap against dear currencies. Reads /data/fx-value.json from
   justhodl-fx-value (BIS effective exchange rates). 2026-12-31. jh-reskin-skip */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function gp(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v >= 10 ? "dn" : v <= -10 ? "up" : v > 0 ? "am" : "") + "'>" + (v > 0 ? "+" : "") + v.toFixed(1) + "%</span>"; }
  function sg(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(1) + "%</span>"; }
  function rk(v) { return v == null ? "<span class='mut'>–</span>" : "<span class='" + (v >= 80 ? "dn" : v <= 20 ? "up" : "") + "'>" + v + "</span>"; }
  function mon(m) { if (!m) return "–"; var n = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return n[+m.slice(5, 7) - 1] + " " + m.slice(0, 4); }
  function madd(m, n) { var y = +m.slice(0, 4), mo = +m.slice(5, 7) + n; while (mo > 12) { y++; mo -= 12; } while (mo < 1) { y--; mo += 12; } return y + "-" + (mo < 10 ? "0" : "") + mo; }
  function mt(m) { return +m.slice(0, 4) + (+m.slice(5, 7) - 0.5) / 12; }
  function unpack(p) { if (!p) return []; var out = [], m = p[0]; p[1].forEach(function (v) { if (v != null) out.push([m, v]); m = madd(m, 1); }); return out; }
  function trail(pts, n) { var out = []; for (var i = n - 1; i < pts.length; i++) { var s = 0; for (var j = i - n + 1; j <= i; j++) s += pts[j][1]; out.push([pts[i][0], s / n]); } return out; }
  function side(g) { return g == null ? "–" : g >= 0 ? g.toFixed(0) + "% dear" : (-g).toFixed(0) + "% cheap"; }

  function tiles(doc) {
    var r = doc.rows || [], us = r.filter(function (x) { return x.c === "US"; })[0] || {}, xm = r.filter(function (x) { return x.c === "XM"; })[0] || {}, w = (doc.world || []).slice(-1)[0];
    function tile(k, v, x) { return "<div class='fv-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("US dollar, " + esc(mon(us.m)), side(us.gap10), "against its ten-year average; rank " + (us.pct == null ? "–" : us.pct) + " of 100") +
      tile("Euro", side(xm.gap10), "rank " + (xm.pct == null ? "–" : xm.pct) + " of 100") +
      tile("10% or more dear", w ? w[3] + "%" : "–", "of currencies") +
      tile("10% or more cheap", w ? w[4] + "%" : "–", "of currencies") +
      tile("Currencies", String((doc.counts || {}).currencies || "–"), ((doc.counts || {}).long || 0) + " with history since 1964");
  }

  function currenciesHtml(doc) {
    var h = "<table class='fv-t' id='fv-co-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Currency</th><th class='l'>Month</th><th>Against 10-year average</th><th>A year ago</th><th>Against average since start</th><th>Rank in own history</th><th>Real, 12 months</th><th>Against partners, 12 months</th><th>Against partners, 3 years</th></tr></thead><tbody>";
    (doc.rows || []).forEach(function (r) {
      h += "<tr class='pick" + (r.c === "US" ? " bench" : "") + "' data-fv-a='" + esc(r.c) + "'><th class='l'>" + esc(r.n) + "</th><td class='l mut'>" + esc(mon(r.m)) + "</td><td>" + gp(r.gap10) + "</td><td>" + gp(r.gap10_1y) + "</td><td>" + gp(r.gap_all) + "</td><td>" + rk(r.pct) + "</td><td>" + sg(r.real12) + "</td><td>" + sg(r.nom12) + "</td><td>" + sg(r.nom36) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function lineSvg(series, w, label) {
    w = w || 900;
    var all = []; series.forEach(function (s) { all = all.concat(s.pts); });
    if (all.length < 12) return "<p class='mut'>Too few months.</p>";
    var x0 = Math.min.apply(null, all.map(function (p) { return mt(p[0]); })), x1 = Math.max.apply(null, all.map(function (p) { return mt(p[0]); }));
    var lo = Math.min.apply(null, all.map(function (p) { return p[1]; })), hi = Math.max.apply(null, all.map(function (p) { return p[1]; }));
    var pad = (hi - lo) * 0.06 || 1; lo -= pad; hi += pad;
    var H = 260, L = 44, R = 12, T = 12, B = 26;
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='fv-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(label || "history") + "'>";
    for (var g = 0; g <= 4; g++) { var v = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(v).toFixed(1) + "' y2='" + Y(v).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(v) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + v.toFixed(0) + "</text>"; }
    var step = x1 - x0 > 40 ? 10 : 5;
    for (var y = Math.ceil(x0 / step) * step; y <= x1; y += step) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    series.forEach(function (sr) {
      if (!sr.pts.length) return;
      s += "<path data-fv-line='" + esc(sr.k) + "' d='" + sr.pts.map(function (p, i) { return (i ? "L" : "M") + X(mt(p[0])).toFixed(1) + " " + Y(p[1]).toFixed(1); }).join("") + "' fill='none' stroke='" + sr.c + "' stroke-width='" + (sr.wd || 1.6) + "'" + (sr.dash ? " stroke-dasharray='4 3'" : "") + "/>";
      var l = sr.pts[sr.pts.length - 1];
      s += "<circle cx='" + X(mt(l[0])).toFixed(1) + "' cy='" + Y(l[1]).toFixed(1) + "' r='3.2' fill='" + sr.c + "' data-tip='" + esc(sr.n + ", " + mon(l[0]) + ": " + l[1].toFixed(1)) + "'/>";
    });
    return s + "</svg>";
  }

  function oneSeries(doc, c) {
    var ln = (doc.lines || {})[c] || {};
    var real = unpack(ln.real), long = unpack(ln.real_long);
    var base = long.length > real.length ? long : real;
    return [{ k: "real", n: "real effective rate", c: "#f0b429", pts: base }, { k: "avg", n: "ten-year average", c: "#4da3ff", pts: trail(base, 120), dash: 1 }, { k: "nom", n: "nominal effective rate", c: "#8a93a6", pts: base === real ? unpack(ln.nom) : [], wd: 1.1 }];
  }

  function worldSvg(rows, w) {
    rows = rows || [];
    if (rows.length < 24) return "<p class='mut'>Too few months.</p>";
    w = w || 900;
    var H = 250, L = 40, R = 12, T = 12, B = 26, x0 = mt(rows[0][0]), x1 = mt(rows[rows.length - 1][0]);
    var gv = []; rows.forEach(function (r) { gv.push(r[1]); if (r[2] != null) gv.push(r[2]); });
    var lim = Math.max(40, Math.ceil(Math.max.apply(null, gv.map(Math.abs)) / 10) * 10);
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v + lim) / (2 * lim)); };
    var s = "<svg class='fv-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='world currency valuation'>";
    [-lim, -lim / 2, 0, lim / 2, lim].forEach(function (g) { s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(g).toFixed(1) + "' y2='" + Y(g).toFixed(1) + "' stroke='" + (g === 0 ? "#3a4150" : "#1f232c") + "'/><text x='" + (L - 5) + "' y='" + (Y(g) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + g + "</text>"; });
    for (var y = Math.ceil(x0 / 5) * 5; y <= x1; y += 5) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    var bw = Math.max(0.8, (w - L - R) / rows.length - 0.4), d1 = "", d2 = "";
    rows.forEach(function (r) {
      var x = X(mt(r[0])), tip = esc(mon(r[0]) + ": middle currency " + (r[1] > 0 ? "+" : "") + r[1] + "%, dollar " + (r[2] == null ? "–" : (r[2] > 0 ? "+" : "") + r[2] + "%") + "; " + r[3] + "% dear, " + r[4] + "% cheap");
      s += "<rect data-fv-w='" + r[0] + "' x='" + (x - bw / 2).toFixed(1) + "' y='" + Y(r[3] * lim / 100).toFixed(1) + "' width='" + bw.toFixed(1) + "' height='" + (Y(0) - Y(r[3] * lim / 100)).toFixed(1) + "' fill='#ff5c6c' opacity='0.28' data-tip='" + tip + "'/>";
      s += "<rect x='" + (x - bw / 2).toFixed(1) + "' y='" + Y(0).toFixed(1) + "' width='" + bw.toFixed(1) + "' height='" + (Y(-r[4] * lim / 100) - Y(0)).toFixed(1) + "' fill='#2fbf71' opacity='0.28' data-tip='" + tip + "'/>";
      d1 += (d1 ? "L" : "M") + x.toFixed(1) + " " + Y(r[1]).toFixed(1);
      if (r[2] != null) d2 += (d2 ? "L" : "M") + x.toFixed(1) + " " + Y(r[2]).toFixed(1);
    });
    s += "<path data-fv-line='wmid' d='" + d1 + "' fill='none' stroke='#f0b429' stroke-width='1.6'/><path data-fv-line='wusd' d='" + d2 + "' fill='none' stroke='#4da3ff' stroke-width='1.4'/>";
    return s + "</svg>";
  }

  function testHtml(doc) {
    var t = doc.test; if (!t || !t.early) return "<p class='mut'>No test yet.</p>";
    var h = "<table class='fv-t' id='fv-test-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Period</th><th>Months</th><th>Currencies a month</th><th>Cheapest fifth: next 2 years</th><th>Dearest fifth</th><th>Gap</th><th>Months the cheap did better</th></tr></thead><tbody>";
    [["early", "Looked at"], ["late", "Judged on"]].forEach(function (k) { var x = t[k[0]] || {}; h += "<tr data-fv-t='" + k[0] + "'><th class='l'>" + k[1] + " (" + esc(mon(x.from)) + " to " + esc(mon(x.to)) + ")</th><td>" + (x.n || 0) + "</td><td>" + (x.per_month || "–") + "</td><td>" + sg(x.cheap) + "</td><td>" + sg(x.dear) + "</td><td>" + sg(x.gap).replace("%", " pts") + "</td><td>" + (x.cheap_beat == null ? "–" : x.cheap_beat + "%") + "</td></tr>"; });
    h += "</tbody></table>";
    var e = t.early || {}, l = t.late || {};
    var v = t.verdict === "held up in both periods" ? "<b class='up'>Held up in both periods.</b> The cheapest currencies gained at least 2 points more than the dearest over the next two years, before and after 2011." :
      t.verdict === "the dear currencies did better in both periods" ? "<b class='am'>The opposite held.</b> Dear currencies kept gaining in both periods." :
      "<b class='am'>No edge.</b> Cheap currencies did not clearly beat dear ones in both periods" + ((e.gap > 0 && l.gap > 0) ? ": they leaned that way (" + e.gap.toFixed(1) + " and " + l.gap.toFixed(1) + " points over two years), too little to count, and in 2011 onward the cheap ones did better in only " + l.cheap_beat + "% of months." : ".");
    return "<p class='fv-note' style='font-size:13px;color:var(--tx)'>" + v + " Valuation tells you where a currency stands, not when it turns.</p><div class='fv-scroll'>" + h + "</div>";
  }


  function z(v) { return v == null ? "<span class='mut'>–</span>" : "<span class='" + (v >= 1 ? "up" : v <= -1 ? "dn" : "") + "'>" + (v > 0 ? "+" : "") + v.toFixed(1) + "</span>"; }
  function stylesHtml(doc) {
    var st = doc.styles, t = doc.style_test;
    if (!st || !st.rows || !st.rows.length) return "<p class='mut'>No style scores yet.</p>";
    var h = "<div class='fv-scroll'><table class='fv-t' id='fv-sty-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Currency, " + esc(mon(st.m)) + "</th><th>Combined score</th><th>Carry: rate gap</th><th>Score</th><th>Value: below 10-year average</th><th>Score</th><th>Momentum: 12 months</th><th>Score</th></tr></thead><tbody>";
    st.rows.forEach(function (r) { h += "<tr class='pick" + (r.c === "US" ? " bench" : "") + "' data-fv-a='" + esc(r.c) + "' data-fv-s='" + esc(r.c) + "'><th class='l'>" + esc(r.n) + "</th><td>" + z(r.score) + "</td><td>" + (r.carry > 0 ? "+" : "") + r.carry.toFixed(2) + "</td><td>" + z(r.zc) + "</td><td>" + (r.value > 0 ? "+" : "") + r.value.toFixed(1) + "%</td><td>" + z(r.zv) + "</td><td>" + sg(r.momentum) + "</td><td>" + z(r.zm) + "</td></tr>"; });
    h += "</tbody></table></div>";
    if (t && t.all) {
      h += "<table class='fv-t' id='fv-sty-test' data-jh-own-order='1' data-jh-nosort='1' style='margin-top:12px'><thead><tr><th class='l'>Style</th><th>Top fifth less bottom fifth a year, 1990-2010</th><th>2011 on</th><th>Months top did better, 2011 on</th><th>Verdict</th></tr></thead><tbody>";
      [["all", "All three together"], ["carry", "Carry"], ["value", "Value"], ["momentum", "Momentum"]].forEach(function (k) {
        var x = t[k[0]] || {}, e = x.early || {}, l = x.late || {};
        h += "<tr data-fv-st='" + k[0] + "'><th class='l'>" + k[1] + "</th><td>" + sg(e.gap).replace("%", " pts") + "</td><td>" + sg(l.gap).replace("%", " pts") + "</td><td>" + (l.top_beat == null ? "–" : l.top_beat + "%") + "</td><td>" + esc(x.verdict || "–") + "</td></tr>";
      });
      h += "</tbody></table><p class='fv-note'>Earned = the currency's move against its trading partners plus the policy rate gap over 12 months, before costs. Carry held because high-rate currencies paid their rate gap and, on average, did not fall by as much; its losses come in sudden unwinds (see the carry unwind warning, GO UNWND). One currency with a very high rate (Türkiye today) can top the carry column on its own.</p>";
    }
    return h;
  }

  function mount(win) {
    var d = win.document, doc = null, pick = "US";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    function drawOne() {
      var r = (doc.rows || []).filter(function (x) { return x.c === pick; })[0] || {};
      $("fv-one-h").textContent = (r.n || pick) + ": real effective exchange rate against its ten-year average (" + side(r.gap10) + ")";
      $("fv-one").innerHTML = lineSvg(oneSeries(doc, pick), wd("fv-one"), r.n);
      d.body.setAttribute("data-fv-pick", pick);
    }
    d.addEventListener("click", function (e) {
      if (!doc) return;
      var el = e.target.closest && e.target.closest("[data-fv-a]");
      if (!el) return;
      pick = el.getAttribute("data-fv-a"); drawOne();
      if ($("s-one")) $("s-one").scrollIntoView({ behavior: "smooth", block: "start" });
    });
    var tip = $("fv-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/fx-value.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("currency valuation " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("fv-status").textContent = "BIS exchange rates to " + mon(j.newest) + " · " + ((j.counts || {}).currencies || 0) + " currencies · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("fv-read").textContent = j.read || "";
      $("fv-tiles").innerHTML = tiles(j);
      $("fv-co").innerHTML = currenciesHtml(j);
      $("fv-world").innerHTML = worldSvg(j.world_long && j.world_long.length > (j.world || []).length ? j.world_long : j.world, wd("fv-world"));
      $("fv-test").innerHTML = testHtml(j);
      if ($("fv-styles")) $("fv-styles").innerHTML = stylesHtml(j);
      drawOne();
      d.body.setAttribute("data-fv-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-fv-ready", "error"); $("fv-status").textContent = "Could not read the currency valuation monitor (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, stylesHtml: stylesHtml, tiles: tiles, currenciesHtml: currenciesHtml, lineSvg: lineSvg, oneSeries: oneSeries, worldSvg: worldSvg, testHtml: testHtml, unpack: unpack, trail: trail };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHFxValue = api;
})(typeof window !== "undefined" ? window : globalThis);
