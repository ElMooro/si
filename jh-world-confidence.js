/* jh-world-confidence.js 1.0.0 - World confidence monitor page (world-confidence.html): consumer and business confidence by country, each
   ranked in its own history since 2001, each country's history, the world month by month and a test of gloomy consumers against stock
   markets. Reads /data/world-confidence.json from justhodl-world-confidence (OECD figures kept by the cycle feature store). 2026-12-31.
   jh-reskin-skip */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function rk(v) { return v == null ? "<span class='mut'>–</span>" : "<span class='" + (v <= 20 ? "dn" : v >= 80 ? "up" : "") + "'>" + v + "</span>"; }
  function sg(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(1) + "</span>"; }
  function mon(m) { if (!m) return "–"; var n = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return n[+m.slice(5, 7) - 1] + " " + m.slice(0, 4); }
  function madd(m, n) { var y = +m.slice(0, 4), mo = +m.slice(5, 7) + n; while (mo > 12) { y++; mo -= 12; } while (mo < 1) { y--; mo += 12; } return y + "-" + (mo < 10 ? "0" : "") + mo; }
  function mt(m) { return +m.slice(0, 4) + (+m.slice(5, 7) - 0.5) / 12; }
  function unpack(p) { if (!p) return []; var out = [], m = p[0]; p[1].forEach(function (v) { if (v != null) out.push([m, v]); m = madd(m, 1); }); return out; }
  function ranks(pts) { var out = [], seen = []; pts.forEach(function (p) { seen.push(p[1]); if (seen.length >= 36) { var below = 0; seen.forEach(function (x) { if (x < p[1]) below++; }); out.push([p[0], 100 * below / seen.length]); } }); return out; }

  function tiles(doc) {
    var r = doc.rows || [], us = r.filter(function (x) { return x.c === "USA"; })[0] || {}, w = (doc.world || []).slice(-1)[0];
    var c = (us.cons || {}), b = (us.bus || {});
    function tile(k, v, x) { return "<div class='cf-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("US consumers, " + esc(mon(c.m)), c.pct == null ? "–" : c.pct + " of 100", "a year ago " + (c.pct_1y == null ? "–" : c.pct_1y) + "; reading " + (c.v == null ? "–" : c.v)) +
      tile("US business", b.pct == null ? "–" : b.pct + " of 100", "a year ago " + (b.pct_1y == null ? "–" : b.pct_1y)) +
      tile("Middle country's consumers", w ? w[1] + " of 100" : "–", w && w[2] != null ? "business " + w[2] : "") +
      tile("In their gloomiest fifth", w ? w[3] + "%" : "–", "of countries, consumers") +
      tile("Countries", String((doc.counts || {}).countries || "–"), ((doc.counts || {}).consumer || 0) + " consumer and " + ((doc.counts || {}).business || 0) + " business surveys");
  }

  function countriesHtml(doc) {
    var h = "<table class='cf-t' id='cf-co-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Country</th><th class='l'>Month</th><th>Consumers, rank</th><th>A year ago</th><th>Change, 3 months</th><th>Change, 12 months</th><th>Business, rank</th><th>A year ago</th><th>Change, 12 months</th><th>Business less consumers</th><th>Stock market, 12 months</th></tr></thead><tbody>";
    (doc.rows || []).forEach(function (r) {
      var c = r.cons || {}, b = r.bus || {};
      h += "<tr class='pick" + (r.c === "USA" ? " bench" : "") + "' data-cf-a='" + esc(r.c) + "'><th class='l'>" + esc(r.n) + "</th><td class='l mut'>" + esc(mon(c.m || b.m)) + "</td><td>" + rk(c.pct) + "</td><td>" + rk(c.pct_1y) + "</td><td>" + sg(c.c3) + "</td><td>" + sg(c.c12) + "</td><td>" + rk(b.pct) + "</td><td>" + rk(b.pct_1y) + "</td><td>" + sg(b.c12) + "</td><td>" + (r.gap == null ? "<span class='mut'>–</span>" : sg(r.gap).replace(".0<", "<")) + "</td><td>" + (r.stock12 == null ? "<span class='mut'>–</span>" : sg(r.stock12) + "%") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function lineSvg(series, w, label) {
    w = w || 900;
    var all = []; series.forEach(function (s) { all = all.concat(s.pts); });
    if (all.length < 12) return "<p class='mut'>Too few months.</p>";
    var x0 = Math.min.apply(null, all.map(function (p) { return mt(p[0]); })), x1 = Math.max.apply(null, all.map(function (p) { return mt(p[0]); }));
    var H = 260, L = 40, R = 12, T = 12, B = 26;
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - v / 100); };
    var s = "<svg class='cf-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(label || "history") + "'>";
    s += "<rect x='" + L + "' y='" + Y(20).toFixed(1) + "' width='" + (w - L - R) + "' height='" + (Y(0) - Y(20)).toFixed(1) + "' fill='#ff5c6c' opacity='0.08'/><rect x='" + L + "' y='" + Y(100).toFixed(1) + "' width='" + (w - L - R) + "' height='" + (Y(80) - Y(100)).toFixed(1) + "' fill='#2fbf71' opacity='0.08'/>";
    [0, 20, 50, 80, 100].forEach(function (g) { s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(g).toFixed(1) + "' y2='" + Y(g).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(g) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + g + "</text>"; });
    for (var y = Math.ceil(x0 / 5) * 5; y <= x1; y += 5) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    series.forEach(function (sr) {
      if (!sr.pts.length) return;
      s += "<path data-cf-line='" + esc(sr.k) + "' d='" + sr.pts.map(function (p, i) { return (i ? "L" : "M") + X(mt(p[0])).toFixed(1) + " " + Y(p[1]).toFixed(1); }).join("") + "' fill='none' stroke='" + sr.c + "' stroke-width='1.6'/>";
      var l = sr.pts[sr.pts.length - 1];
      s += "<circle cx='" + X(mt(l[0])).toFixed(1) + "' cy='" + Y(l[1]).toFixed(1) + "' r='3.2' fill='" + sr.c + "' data-tip='" + esc(sr.n + ", " + mon(l[0]) + ": " + Math.round(l[1]) + " of 100") + "'/>";
    });
    return s + "</svg>";
  }

  function oneSeries(doc, c) {
    var ln = (doc.lines || {})[c] || {};
    return [{ k: "cons", n: "consumers", c: "#b07cff", pts: ranks(unpack(ln.cons)) }, { k: "bus", n: "business", c: "#4da3ff", pts: ranks(unpack(ln.bus)) }];
  }

  function worldSvg(rows, w) {
    rows = rows || [];
    if (rows.length < 24) return "<p class='mut'>Too few months.</p>";
    w = w || 900;
    var H = 250, L = 40, R = 12, T = 12, B = 26, x0 = mt(rows[0][0]), x1 = mt(rows[rows.length - 1][0]);
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - v / 100); };
    var s = "<svg class='cf-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='world confidence'>";
    [0, 25, 50, 75, 100].forEach(function (g) { s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(g).toFixed(1) + "' y2='" + Y(g).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(g) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + g + "</text>"; });
    for (var y = Math.ceil(x0 / 5) * 5; y <= x1; y += 5) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    var bw = Math.max(0.8, (w - L - R) / rows.length - 0.4), d1 = "", d2 = "";
    rows.forEach(function (r, i) {
      var x = X(mt(r[0]));
      s += "<rect data-cf-w='" + r[0] + "' x='" + (x - bw / 2).toFixed(1) + "' y='" + Y(r[3]).toFixed(1) + "' width='" + bw.toFixed(1) + "' height='" + (Y(0) - Y(r[3])).toFixed(1) + "' fill='#ff5c6c' opacity='0.3' data-tip='" + esc(mon(r[0]) + ": middle country's consumers " + r[1] + ", business " + (r[2] == null ? "–" : r[2]) + "; " + r[3] + "% of countries in their gloomiest fifth") + "'/>";
      d1 += (d1 ? "L" : "M") + x.toFixed(1) + " " + Y(r[1]).toFixed(1);
      if (r[2] != null) d2 += (d2 ? "L" : "M") + x.toFixed(1) + " " + Y(r[2]).toFixed(1);
    });
    s += "<path data-cf-line='wcons' d='" + d1 + "' fill='none' stroke='#b07cff' stroke-width='1.6'/><path data-cf-line='wbus' d='" + d2 + "' fill='none' stroke='#4da3ff' stroke-width='1.4'/>";
    return s + "</svg>";
  }

  function testHtml(doc) {
    var t = doc.test; if (!t || !t.early) return "<p class='mut'>No test yet.</p>";
    var h = "<table class='cf-t' id='cf-test-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Period</th><th>Months</th><th>Countries a month</th><th>Gloomiest fifth: stock market next 12 months</th><th>Most cheerful fifth</th><th>Gap</th><th>Months the gloomy did better</th></tr></thead><tbody>";
    [["early", "Looked at"], ["late", "Judged on"]].forEach(function (k) { var x = t[k[0]] || {}; h += "<tr data-cf-t='" + k[0] + "'><th class='l'>" + k[1] + " (" + esc(mon(x.from)) + " to " + esc(mon(x.to)) + ")</th><td>" + (x.n || 0) + "</td><td>" + (x.per_month || "–") + "</td><td>" + sg(x.gloomy) + "%</td><td>" + sg(x.cheerful) + "%</td><td>" + sg(x.gap) + "</td><td>" + (x.gloomy_beat == null ? "–" : x.gloomy_beat + "%") + "</td></tr>"; });
    h += "</tbody></table>";
    var e = t.early || {}, l = t.late || {};
    var v = t.verdict === "held up in both periods" ? "<b class='up'>Held up in both periods.</b> Stock markets of countries with the gloomiest consumers did at least 2 points better over the next year than those with the most cheerful ones, before and after 2016." :
      t.verdict === "the cheerful countries did better in both periods" ? "<b class='am'>The opposite held.</b> Cheerful countries' markets did better in both periods." :
      "<b class='am'>No edge.</b> Gloomy consumers did not come before clearly better stock markets in both periods" + ((e.gap > 0 && l.gap > 0) ? "; they did lean that way (" + e.gap.toFixed(1) + " and " + l.gap.toFixed(1) + " points), but the earlier period is too small a gap to count." : ".");
    return "<p class='cf-note' style='font-size:13px;color:var(--tx)'>" + v + "</p><div class='cf-scroll'>" + h + "</div>";
  }

  function mount(win) {
    var d = win.document, doc = null, pick = "USA";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    function drawOne() {
      var r = (doc.rows || []).filter(function (x) { return x.c === pick; })[0] || {};
      $("cf-one-h").textContent = (r.n || pick) + ": confidence ranked in its own history so far (0 gloomiest, 100 most cheerful)";
      $("cf-one").innerHTML = lineSvg(oneSeries(doc, pick), wd("cf-one"), r.n);
      d.body.setAttribute("data-cf-pick", pick);
    }
    d.addEventListener("click", function (e) {
      if (!doc) return;
      var el = e.target.closest && e.target.closest("[data-cf-a]");
      if (!el) return;
      pick = el.getAttribute("data-cf-a"); drawOne();
      if ($("s-one")) $("s-one").scrollIntoView({ behavior: "smooth", block: "start" });
    });
    var tip = $("cf-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/world-confidence.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("world confidence " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("cf-status").textContent = "OECD surveys to " + mon(j.newest) + " · " + ((j.counts || {}).countries || 0) + " countries · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("cf-read").textContent = j.read || "";
      $("cf-tiles").innerHTML = tiles(j);
      $("cf-co").innerHTML = countriesHtml(j);
      $("cf-world").innerHTML = worldSvg(j.world, wd("cf-world"));
      $("cf-test").innerHTML = testHtml(j);
      drawOne();
      d.body.setAttribute("data-cf-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-cf-ready", "error"); $("cf-status").textContent = "Could not read the world confidence monitor (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, countriesHtml: countriesHtml, lineSvg: lineSvg, oneSeries: oneSeries, worldSvg: worldSvg, testHtml: testHtml, ranks: ranks, unpack: unpack };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHWorldConfidence = api;
})(typeof window !== "undefined" ? window : globalThis);
