/* jh-world-growth.js 1.0.0 - World growth monitor page (world-growth.html): every country's real GDP growth each quarter beside its
   inflation, real policy rate and stock market, each country's history, growth against inflation, the world year by year and a test of
   growth against stock markets. Reads /data/world-growth.json from justhodl-world-growth (OECD figures). 2026-12-31. jh-reskin-skip */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pc(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : v.toFixed(1) + "%"; }
  function gr(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v < 0 ? "dn" : v >= 3 ? "up" : "") + "'>" + v.toFixed(1) + "%</span>"; }
  function sg(v, d) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(d == null ? 1 : d) + "</span>"; }
  function qn(q) { return q ? String(q).replace("-", " ") : "–"; }
  function qt(q) { return +q.slice(0, 4) + (+q.slice(6, 7) - 0.5) / 4; }
  function qadd(q, n) { var y = +q.slice(0, 4), k = +q.slice(6, 7) - 1 + n; return (y + Math.floor(k / 4)) + "-Q" + (((k % 4) + 4) % 4 + 1); }
  function unpack(p) { if (!p) return []; var out = [], q = p[0]; p[1].forEach(function (v) { if (v != null) out.push([q, v]); q = qadd(q, 1); }); return out; }

  function tiles(doc) {
    var r = doc.rows || [], f = function (a) { return r.filter(function (x) { return x.a === a; })[0] || {}; };
    var us = f("USA"), w = f("G20"), ea = r.filter(function (x) { return x.a === "EA" || x.a === "EA20"; })[0] || {};
    var c = doc.counts || {};
    function tile(k, v, x) { return "<div class='wg-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("US growth on a year, " + esc(qn(us.q)), pc(us.yy), "quarter at an annual rate " + pc(us.qq_ann) + "; average since 1996 " + pc(us.avg)) +
      tile("G20 (world)", pc(w.yy), "a year ago " + pc(w.yy_1y)) +
      tile("Euro area", pc(ea.yy), "quarter at an annual rate " + pc(ea.qq_ann)) +
      tile("Shrinking two quarters in a row", (c.recession == null ? "–" : c.recession) + " of " + (c.countries || "–"), "countries in the latest figures") +
      tile("US real policy rate", us.real == null ? "–" : sg(us.real), "inflation " + pc(us.cpi));
  }

  function countriesHtml(doc) {
    var h = "<table class='wg-t' id='wg-co-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Country</th><th class='l'>Quarter</th><th>Quarter</th><th>Annual rate</th><th>Growth on a year</th><th>A quarter ago</th><th>A year ago</th><th>Average since 1996</th><th>Rank in own history</th><th>Shrinking quarters of the last 4</th><th>Inflation</th><th>Real rate</th><th>Stock market, 12 months</th></tr></thead><tbody>";
    (doc.rows || []).forEach(function (r) {
      h += "<tr class='pick" + (r.group || r.a === "USA" ? " bench" : "") + "' data-wg-a='" + esc(r.a) + "'><th class='l'>" + esc(r.n) + (r.recession ? " <span class='dn' title='shrank two quarters in a row'>▼▼</span>" : r.speeding ? " <span class='up' title='growing faster than a year ago'>▲</span>" : "") + "</th><td class='l mut'>" + esc(qn(r.q)) + "</td><td>" + sg(r.qq, 2) + "</td><td>" + gr(r.qq_ann) + "</td><td>" + gr(r.yy) + "</td><td>" + pc(r.yy_1q) + "</td><td>" + pc(r.yy_1y) + "</td><td>" + pc(r.avg) + "</td><td>" + (r.pct == null ? "–" : r.pct) + "</td><td>" + (r.neg4 ? "<span class='dn'>" + r.neg4 + "</span>" : "0") + "</td><td>" + pc(r.cpi) + "</td><td>" + sg(r.real) + "</td><td>" + (r.stock12 == null ? "<span class='mut'>–</span>" : sg(r.stock12) + "%") + "</td></tr>";
    });
    h += "</tbody></table>";
    if ((doc.stale || []).length) h += "<p class='wg-note'>Left out because the OECD has no figure for over a year: " + doc.stale.map(esc).join(", ") + ".</p>";
    return h;
  }

  function lineSvg(series, w, opts) {
    opts = opts || {}; w = w || 900;
    var all = []; series.forEach(function (s) { all = all.concat(s.pts); });
    if (all.length < 6) return "<p class='mut'>Too few quarters.</p>";
    var x0 = Math.min.apply(null, all.map(function (p) { return qt(p[0]); })), x1 = Math.max.apply(null, all.map(function (p) { return qt(p[0]); }));
    var vs = all.map(function (p) { return p[1]; }).concat([0]), lo = Math.max(-15, Math.min.apply(null, vs)), hi = Math.min(20, Math.max.apply(null, vs));
    if (hi - lo < 1) hi = lo + 1;
    var H = 280, L = 44, R = 12, T = 14, B = 26;
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (Math.max(lo, Math.min(hi, v)) - lo) / (hi - lo)); };
    var s = "<svg class='wg-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(opts.label || "history") + "'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(0) + "</text>"; }
    var step = (x1 - x0) > 20 ? 5 : 1;
    for (var y = Math.ceil(x0 / step) * step; y <= x1; y += step) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#59606e'/>";
    var bars = series[1], bw = Math.max(0.8, (w - L - R) / Math.max(1, bars.pts.length) - 0.8);
    bars.pts.forEach(function (p) { var x = X(qt(p[0])), yv = Y(p[1]), y0 = Y(0); s += "<rect x='" + (x - bw / 2).toFixed(1) + "' y='" + Math.min(yv, y0).toFixed(1) + "' width='" + bw.toFixed(1) + "' height='" + Math.max(0.5, Math.abs(y0 - yv)).toFixed(1) + "' fill='" + (p[1] >= 0 ? "#4da3ff" : "#ff5c6c") + "' opacity='0.55' data-tip='" + esc(qn(p[0]) + ": quarter at an annual rate " + p[1].toFixed(1) + "%") + "'/>"; });
    var main = series[0], d = "";
    main.pts.forEach(function (p, i) { d += (i ? "L" : "M") + X(qt(p[0])).toFixed(1) + " " + Y(p[1]).toFixed(1); });
    s += "<path data-wg-line='yy' d='" + d + "' fill='none' stroke='#2fbf71' stroke-width='1.8'/>";
    return s + "</svg>";
  }

  function oneSeries(doc, a, since) {
    var ln = (doc.lines || {})[a] || {};
    var yy = unpack(ln.yy).filter(function (x) { return !since || x[0] >= since; });
    var qq = unpack(ln.qq).filter(function (x) { return !since || x[0] >= since; }).map(function (x) { return [x[0], (Math.pow(1 + x[1] / 100, 4) - 1) * 100]; });
    return [{ k: "yy", pts: yy }, { k: "qq", pts: qq }];
  }

  function mapSvg(doc, w) {
    var r = (doc.rows || []).filter(function (x) { return !x.group && x.yy != null && x.cpi != null; });
    if (r.length < 3) return "<p class='mut'>The inflation figures are not in yet.</p>";
    w = w || 900;
    var H = 360, L = 44, R = 16, T = 14, B = 30;
    var xs = r.map(function (x) { return x.yy; }), ys = r.map(function (x) { return Math.min(x.cpi, 15); });
    var x0 = Math.min(-1, Math.min.apply(null, xs)), x1 = Math.max(4, Math.max.apply(null, xs)), y0 = Math.min(0, Math.min.apply(null, ys)), y1 = Math.max(5, Math.max.apply(null, ys));
    var X = function (v) { return L + (w - L - R) * (v - x0) / (x1 - x0); }, Y = function (v) { return T + (H - T - B) * (1 - (Math.min(v, 15) - y0) / (y1 - y0)); };
    var s = "<svg class='wg-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='growth against inflation'>";
    s += "<line x1='" + X(0).toFixed(1) + "' x2='" + X(0).toFixed(1) + "' y1='" + T + "' y2='" + (H - B) + "' stroke='#59606e'/><line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(2).toFixed(1) + "' y2='" + Y(2).toFixed(1) + "' stroke='#59606e' stroke-dasharray='3 3'/>";
    s += "<text x='" + (w - R) + "' y='" + (H - 8) + "' text-anchor='end' class='ax'>growth on a year, % →</text><text x='" + (L + 4) + "' y='" + (T + 10) + "' class='ax'>↑ inflation, % (dashed: 2%)</text>";
    r.forEach(function (x) {
      var cx = X(x.yy), cy = Y(x.cpi), col = x.a === "USA" ? "#ff9f43" : x.yy < 0 ? "#ff5c6c" : x.cpi > 5 ? "#d28e05" : "#4da3ff";
      s += "<circle data-wg-dot='" + esc(x.a) + "' data-wg-a='" + esc(x.a) + "' cx='" + cx.toFixed(1) + "' cy='" + cy.toFixed(1) + "' r='" + (x.a === "USA" ? 6 : 4.5) + "' fill='" + col + "' opacity='0.85' style='cursor:pointer' data-tip='" + esc(x.n + ": growth " + x.yy.toFixed(1) + "%, inflation " + x.cpi.toFixed(1) + "%") + "'/>";
      s += "<text x='" + (cx + 6).toFixed(1) + "' y='" + (cy + 3).toFixed(1) + "' class='ax' style='font-size:9.5px'>" + esc(x.n.length > 12 ? x.a : x.n) + "</text>";
    });
    return s + "</svg>";
  }

  function yearsSvg(rows, w) {
    rows = rows || [];
    if (rows.length < 5) return "<p class='mut'>Too few years.</p>";
    w = w || 900;
    var H = 250, L = 40, R = 40, T = 12, B = 26, bw = (w - L - R) / rows.length;
    var vs = rows.map(function (r) { return r.mid; }).concat(rows.map(function (r) { return r.g20 == null ? 0 : r.g20; }));
    var hi = Math.max.apply(null, vs), lo = Math.min(0, Math.min.apply(null, vs));
    var Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / ((hi - lo) || 1)); }, Yp = function (p) { return T + (H - T - B) * (1 - p / 100); };
    var s = "<svg class='wg-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='world growth each year'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(0) + "%</text><text x='" + (w - R + 4) + "' y='" + (Yp(25 * g) + 4).toFixed(1) + "' class='ax'>" + (25 * g) + "%</text>"; }
    var d = "";
    rows.forEach(function (r, i) {
      var x = L + i * bw, y = Y(Math.max(r.mid, 0)), y0 = Y(Math.min(r.mid, 0));
      var tip = r.y + ": middle country " + r.mid.toFixed(1) + "%" + (r.g20 == null ? "" : ", G20 " + r.g20.toFixed(1) + "%") + ", " + r.rec + "% of " + r.n + " countries shrank two quarters in a row";
      s += "<rect data-wg-y='" + r.y + "' x='" + (x + 0.5).toFixed(1) + "' y='" + y.toFixed(1) + "' width='" + Math.max(1, bw - 1).toFixed(1) + "' height='" + Math.max(0.8, y0 - y).toFixed(1) + "' fill='" + (r.mid < 0 ? "#ff5c6c" : "#2fbf71") + "' opacity='0.7' data-tip='" + esc(tip) + "'/>";
      s += "<circle cx='" + (x + bw / 2).toFixed(1) + "' cy='" + Yp(r.rec).toFixed(1) + "' r='2.4' fill='#ff5c6c'/>";
      if (r.g20 != null) d += (d ? "L" : "M") + (x + bw / 2).toFixed(1) + " " + Y(r.g20).toFixed(1);
      if (r.y % 5 === 0) s += "<text x='" + (x + bw / 2).toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle' class='ax'>" + r.y + "</text>";
    });
    if (d) s += "<path data-wg-line='g20' d='" + d + "' fill='none' stroke='#e8ebf1' stroke-width='1.5'/>";
    return s + "</svg>";
  }

  function testHtml(doc) {
    var t = doc.test; if (!t || !t.early) return "<p class='mut'>No test yet.</p>";
    var h = "<table class='wg-t' id='wg-test-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Period</th><th>Quarters</th><th>Countries a quarter</th><th>Speeding-up third: stock market next 6 months</th><th>Slowing third</th><th>Gap</th><th>Quarters the speeding-up third did better</th></tr></thead><tbody>";
    [["early", "Looked at"], ["late", "Judged on"]].forEach(function (k) { var x = t[k[0]] || {}; h += "<tr data-wg-t='" + k[0] + "'><th class='l'>" + k[1] + " (" + esc(qn(x.from)) + " to " + esc(qn(x.to)) + ")</th><td>" + (x.n || 0) + "</td><td>" + (x.areas || "–") + "</td><td>" + sg(x.fast, 2) + "%</td><td>" + sg(x.slow, 2) + "%</td><td>" + sg(x.gap, 2) + "</td><td>" + (x.fast_beat == null ? "–" : x.fast_beat + "%") + "</td></tr>"; });
    h += "</tbody></table>";
    var e = t.early || {}, l = t.late || {};
    var v = t.verdict === "held up in both periods" ? "<b class='up'>Held up in both periods.</b> Stock markets of countries whose growth sped up the most did at least a point better over the next 6 months than those slowing the most, before and after 2016." :
      t.verdict === "the slowing third did better in both periods" ? "<b class='am'>The opposite held.</b> Markets of countries slowing the most did better in both periods: by the time a GDP figure is out, prices have already moved." :
      "<b class='am'>No edge.</b> Speeding-up growth did not come before better stock markets in both periods" + ((e.gap < 0 && l.gap < 0) ? "; if anything the slowing third did better (" + (e.gap || 0).toFixed(1) + " and " + (l.gap || 0).toFixed(1) + " points), a sign that markets move before the GDP figure is out." : ".");
    return "<p class='wg-note' style='font-size:13px;color:var(--tx)'>" + v + "</p>" + "<div class='wg-scroll'>" + h + "</div>";
  }

  function mount(win) {
    var d = win.document, doc = null, pick = "USA", since = "1996-Q1";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    function drawOne() {
      var r = (doc.rows || []).filter(function (x) { return x.a === pick; })[0] || {};
      $("wg-one-h").innerHTML = esc(r.n || pick) + ": real GDP growth, % <span class='wg-btns'>" + [["1996-Q1", "since 1996"], ["2016-Q1", "10 years"], ["", "all"]].map(function (b) { return "<button data-wg-since='" + b[0] + "' class='" + (b[0] === since ? "on" : "") + "'>" + b[1] + "</button>"; }).join("") + "</span>";
      $("wg-one").innerHTML = lineSvg(oneSeries(doc, pick, since), wd("wg-one"), { label: r.n });
      d.body.setAttribute("data-wg-pick", pick);
    }
    d.addEventListener("click", function (e) {
      if (!doc) return;
      var sn = e.target.closest && e.target.closest("[data-wg-since]");
      if (sn) { since = sn.getAttribute("data-wg-since"); drawOne(); return; }
      var el = e.target.closest && e.target.closest("[data-wg-a]");
      if (!el) return;
      pick = el.getAttribute("data-wg-a"); drawOne();
      if ($("s-one")) $("s-one").scrollIntoView({ behavior: "smooth", block: "start" });
    });
    var tip = $("wg-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/world-growth.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("world growth " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("wg-status").textContent = "OECD figures to " + qn(j.newest) + " · " + ((j.counts || {}).countries || 0) + " countries · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("wg-read").textContent = j.read || "";
      $("wg-tiles").innerHTML = tiles(j);
      $("wg-co").innerHTML = countriesHtml(j);
      $("wg-map").innerHTML = mapSvg(j, wd("wg-map"));
      $("wg-years").innerHTML = yearsSvg(j.years, wd("wg-years"));
      $("wg-test").innerHTML = testHtml(j);
      drawOne();
      d.body.setAttribute("data-wg-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-wg-ready", "error"); $("wg-status").textContent = "Could not read the world growth monitor (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, countriesHtml: countriesHtml, lineSvg: lineSvg, oneSeries: oneSeries, mapSvg: mapSvg, yearsSvg: yearsSvg, testHtml: testHtml, unpack: unpack };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHWorldGrowth = api;
})(typeof window !== "undefined" ? window : globalThis);
