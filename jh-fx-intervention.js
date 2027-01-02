/* jh-fx-intervention.js 1.0.0 - Yen intervention page (fx-intervention.html): every day Japan's Ministry of Finance stepped into
   the currency market since April 1991, on the dollar-yen line; episodes with what the rate did after 1 week to 6 months; yearly
   totals; and how often an episode moved the rate the way Japan wanted. Reads /data/fx-intervention.json from
   justhodl-fx-intervention. 2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function bn(v) { return v == null || !isFinite(v) ? "–" : Math.round(v).toLocaleString("en-US"); }
  function pct(v) { if (v == null || !isFinite(v)) return "<span class='mut'>–</span>"; return "<span class='" + (v < 0 ? "dn" : v > 0 ? "up" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(1) + "%</span>"; }
  function side(e) { return e.yen === "bought" ? "Buying yen" : e.yen === "sold" ? "Selling yen" : esc(e.pair || "Other"); }

  function tiles(doc) {
    var l = doc.last || {}, t = doc.totals || {};
    function tile(k, v, x) { return "<div class='fi-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("Last intervention", esc(l.end || "–"), side(l) + ", " + bn(l.bn) + " bn yen") + tile("Dollar-yen now", doc.rate ? doc.rate.toFixed(2) : "–", esc(doc.rate_day || "")) +
      tile("Dollar-yen at the last one", l.chg && l.chg.on_end ? l.chg.on_end.toFixed(2) : "–", "since then " + (l.chg && l.chg.on_end && doc.rate ? ((doc.rate / l.chg.on_end - 1) * 100).toFixed(1) + "%" : "–")) +
      tile("Days since April 1991", bn(t.days), bn(t.episodes) + " episodes") + tile("Yen bought in all", bn(t.bought_bn) + " bn", "yen sold " + bn(t.sold_bn) + " bn");
  }

  /* weekly dollar-yen since 1990 with a dot on every intervention day, sized by amount */
  function lineSvg(doc, w) {
    w = w || 900;
    var pts = doc.line || [];
    if (pts.length < 20) return "<p class='mut'>Too few weeks.</p>";
    var H = 260, L = 44, R = 12, T = 12, B = 24;
    var vals = pts.map(function (p) { return p[1]; }), lo = Math.min.apply(null, vals) * 0.95, hi = Math.max.apply(null, vals) * 1.03;
    var t0 = Date.parse(pts[0][0]), t1 = Date.parse(pts[pts.length - 1][0]);
    var X = function (d) { return L + (w - L - R) * (Date.parse(d) - t0) / (t1 - t0); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='fi-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='dollar-yen with interventions'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + Math.round(gv) + "</text>"; }
    for (var y = 1990; y <= +pts[pts.length - 1][0].slice(0, 4); y += 5) s += "<text x='" + X(y + "-01-01").toFixed(1) + "' y='" + (H - 6) + "' class='ax'>" + y + "</text>";
    s += "<path d='" + pts.map(function (p, i) { return (i ? "L" : "M") + X(p[0]).toFixed(1) + " " + Y(p[1]).toFixed(1); }).join("") + "' fill='none' stroke='#8a91a0' stroke-width='1.2'/>";
    var at = function (d) { var best = null; for (var i = 0; i < pts.length; i++) { if (pts[i][0] >= d) { best = pts[i][1]; break; } } return best == null ? pts[pts.length - 1][1] : best; };
    var mx = Math.max.apply(null, (doc.days || []).map(function (r) { return r.bn; })) || 1;
    (doc.days || []).forEach(function (r) {
      if (r.d < pts[0][0]) return;
      var rr = 2 + 7 * Math.sqrt(r.bn / mx);
      s += "<circle data-fi-day='" + r.d + "' cx='" + X(r.d).toFixed(1) + "' cy='" + Y(at(r.d)).toFixed(1) + "' r='" + rr.toFixed(1) + "' fill='" + (r.yen === "bought" ? "#ff5c6c" : r.yen === "sold" ? "#4da3ff" : "#d28e05") + "' fill-opacity='.75' data-tip='" + r.d + ": " + (r.yen === "bought" ? "bought yen" : r.yen === "sold" ? "sold yen" : esc(r.pair)) + ", " + bn(r.bn) + " bn yen'/>";
    });
    return s + "</svg>";
  }

  function episodesHtml(doc) {
    var h = "<table class='fi-t' id='fi-ep-t'><thead><tr><th class='l'>Began</th><th class='l'>Ended</th><th class='l'>What Japan did</th><th>Days</th><th>Billion yen</th><th>Dollar-yen before</th>" +
      "<th>1 week on</th><th>1 month on</th><th>3 months on</th><th>6 months on</th><th class='l'>Moved the way Japan wanted after 3 months</th></tr></thead><tbody>";
    (doc.episodes || []).slice().reverse().forEach(function (e) {
      var c = e.chg || {};
      h += "<tr data-fi-ep='" + esc(e.start) + "'><th class='l'>" + esc(e.start) + "</th><td class='l'>" + esc(e.end) + "</td><td class='l'>" + side(e) + "</td><td>" + e.days + "</td><td>" + bn(e.bn) + "</td><td>" + (c.before ? c.before.toFixed(2) : "–") +
        "</td><td>" + pct(c["1w"]) + "</td><td>" + pct(c["1m"]) + "</td><td>" + pct(c["3m"]) + "</td><td>" + pct(c["6m"]) + "</td><td class='l'>" + (e.worked == null ? "<span class='mut'>not yet / no aim</span>" : e.worked ? "yes" : "no") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function yearsSvg(doc, w) {
    w = w || 900;
    var ys = doc.years || [];
    if (!ys.length) return "";
    var y0 = ys[0].y, y1 = +String(doc.today || "2026").slice(0, 4), n = y1 - y0 + 1, by = {};
    ys.forEach(function (r) { by[r.y] = r; });
    var H = 220, L = 54, R = 10, T = 12, B = 24, bw = (w - L - R) / n;
    var mx = Math.max.apply(null, ys.map(function (r) { return Math.max(r.bought, r.sold); })) || 1, Y = function (v) { return T + (H - T - B) * (0.5 - v / (2 * mx)); };
    var s = "<svg class='fi-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='yen bought and sold each year'>";
    [-mx, 0, mx].forEach(function (v) { s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(v).toFixed(1) + "' y2='" + Y(v).toFixed(1) + "' stroke='" + (v === 0 ? "#59606e" : "#1f232c") + "'/><text x='" + (L - 5) + "' y='" + (Y(v) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + bn(Math.abs(v)) + "</text>"; });
    for (var y = y0; y <= y1; y++) {
      var r = by[y] || { bought: 0, sold: 0 }, x = L + (y - y0) * bw;
      if (r.bought) s += "<rect data-fi-y='" + y + "' x='" + (x + 1).toFixed(1) + "' y='" + Y(r.bought).toFixed(1) + "' width='" + Math.max(1, bw - 2).toFixed(1) + "' height='" + (Y(0) - Y(r.bought)).toFixed(1) + "' fill='#ff5c6c' data-tip='" + y + ": bought " + bn(r.bought) + " bn yen'/>";
      if (r.sold) s += "<rect data-fi-y='" + y + "' x='" + (x + 1).toFixed(1) + "' y='" + Y(0).toFixed(1) + "' width='" + Math.max(1, bw - 2).toFixed(1) + "' height='" + (Y(-r.sold) - Y(0)).toFixed(1) + "' fill='#4da3ff' data-tip='" + y + ": sold " + bn(r.sold) + " bn yen'/>";
      if (y % 5 === 0) s += "<text x='" + x.toFixed(1) + "' y='" + (H - 6) + "' class='ax'>" + y + "</text>";
    }
    return s + "</svg>";
  }

  function testHtml(doc) {
    var t = doc.test || {}, h = "<table class='fi-t' id='fi-test-t'><thead><tr><th class='l'>Episodes</th><th class='l'>Period</th><th>How many</th><th>Moved the way Japan wanted, 3 months on</th><th>Any day, same way</th></tr></thead><tbody>";
    [["bought", "Buying yen"], ["sold", "Selling yen"]].forEach(function (sd) {
      [["early", "1991 to 2008"], ["late", "2009 on"]].forEach(function (p, i) {
        var x = t[sd[0] + "_" + p[0]] || {};
        h += "<tr data-fi-t='" + sd[0] + "_" + p[0] + "'><th class='l'>" + (i ? "" : sd[1]) + "</th><td class='l'>" + p[1] + "</td><td>" + (x.n || 0) + "</td><td>" + (x.share == null ? "–" : x.worked + " of " + x.n + " (" + x.share + "%)") + "</td><td>" + (x.any_day == null ? "–" : x.any_day + "%") + "</td></tr>";
      });
    });
    return h + "</tbody></table>";
  }

  function mount(win) {
    var d = win.document;
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    var tip = $("fi-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 260) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/fx-intervention.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("intervention " + r.status); return r.json(); }).then(function (j) {
      $("fi-status").textContent = "Ministry of Finance record to " + ((j.last || {}).end || "?") + " · dollar-yen to " + (j.rate_day || "?") + " · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("fi-read").textContent = j.read || "";
      $("fi-tiles").innerHTML = tiles(j);
      $("fi-line").innerHTML = lineSvg(j, wd("fi-line"));
      $("fi-years").innerHTML = yearsSvg(j, wd("fi-years"));
      $("fi-ep").innerHTML = episodesHtml(j);
      $("fi-test").innerHTML = testHtml(j);
      $("fi-credit").textContent = j.credit || "";
      d.body.setAttribute("data-fi-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-fi-ready", "error"); $("fi-status").textContent = "Could not read the intervention book (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, lineSvg: lineSvg, episodesHtml: episodesHtml, yearsSvg: yearsSvg, testHtml: testHtml };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHFxIntervention = api;
})(typeof window !== "undefined" ? window : globalThis);
