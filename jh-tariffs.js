/* jh-tariffs.js 1.0.0 - US tariff tracker page (tariffs.html): the effective tariff rate overall, by country and by product month by month,
   the long view since 1947, customs cash each day from the Treasury, and the biggest movers. Reads /data/tariffs.json from justhodl-tariffs.
   2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function p(v, d) { return v == null || !isFinite(v) ? "–" : v.toFixed(d == null ? 1 : d) + "%"; }
  function pc(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "dn" : v < 0 ? "up" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(1) + "</span>"; }
  function b(v) { return v == null || !isFinite(v) ? "–" : "$" + (v >= 100 ? Math.round(v).toLocaleString("en-US") : v.toFixed(1)) + "B"; }
  function title(s) { return String(s || "").toLowerCase().replace(/\b([a-z])/g, function (m) { return m.toUpperCase(); }).replace(/\bAnd\b/g, "and").replace(/\bOf\b/g, "of").replace(/\bThe\b/g, "the"); }
  function madd(m, n) { var y = +m.slice(0, 4), mo = +m.slice(5, 7), k = y * 12 + mo - 1 + n; return Math.floor(k / 12) + "-" + ("0" + (k % 12 + 1)).slice(-2); }
  function unpack(pk) { if (!pk) return []; var out = [], m = pk[0]; for (var i = 0; i < pk[1].length; i++) { if (pk[1][i] != null) out.push([m, pk[1][i]]); m = madd(m, 1); } return out; }
  function mt(m) { return +m.slice(0, 4) + (+m.slice(5, 7) - 0.5) / 12; }

  function tiles(doc) {
    var t = (doc.rows || [])[0] || {}, d = doc.dts || {}, up = ((doc.movers || {}).up || [])[0] || {};
    function tile(k, v, x) { return "<div class='tf-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("US effective tariff rate", p(t.rate3), "3 months to " + esc(t.month || "") + "; " + p(t.rate3_y) + " a year earlier") +
      tile("In 2017", p(t.rate2017), "before the 2018 tariffs") +
      tile("Duty in the last 12 months", b(t.duty12), "on " + b(t.imports12) + " of goods") +
      tile("Customs cash, last 30 days", d.d30 == null ? "–" : "$" + d.d30.toFixed(1) + "B", "a year earlier $" + (d.d30_y == null ? "–" : d.d30_y.toFixed(1)) + "B; Treasury to " + esc(d.last || "")) +
      tile("Biggest rise on a year", esc(title(up.n) || "–"), up.chg == null ? "" : "+" + up.chg.toFixed(1) + " points, now " + p(up.rate3));
  }

  function tableHtml(rows, kind, id) {
    var h = "<table class='tf-t' id='" + id + "'><thead><tr><th class='l'>" + (kind === "p" ? "Product (HS chapter)" : "Country") + "</th><th>Rate, last 3 months</th><th>A year earlier</th><th>Change, points</th><th>Last 12 months</th><th>2017</th>" +
      "<th>Imports, 12 months</th><th>Share of US imports</th><th>Imports change on a year</th><th>Duty, 12 months</th></tr></thead><tbody>";
    (rows || []).forEach(function (r) {
      h += "<tr class='pick" + (r.k === "-" ? " bench" : "") + "' data-tf-" + kind + "='" + esc(r.k) + "'><th class='l'>" + esc(r.k === "-" ? "All countries" : title(r.n)) + "</th><td>" + p(r.rate3) + "</td><td>" + p(r.rate3_y) + "</td><td>" + pc(r.chg) +
        "</td><td>" + p(r.rate12) + "</td><td>" + p(r.rate2017) + "</td><td>" + b(r.imports12) + "</td><td>" + p(r.share, 1) + "</td><td>" + pc(r.imports_chg) + "</td><td>" + b(r.duty12) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  /* effective rate line for a country or product; mode 'chg' = change on a year in points */
  function lineSvg(pts, w, opts) {
    w = w || 900; opts = opts || {};
    if (opts.chg) { var m = {}; pts.forEach(function (q) { m[q[0]] = q[1]; }); pts = pts.map(function (q) { var o = m[madd(q[0], -12)]; return o == null ? null : [q[0], q[1] - o]; }).filter(Boolean); }
    if (pts.length < 4) return "<p class='mut'>Too few months.</p>";
    var H = 280, L = 44, R = 12, T = 14, B = 26, tx = opts.tx || mt;
    var x0 = tx(pts[0][0]), x1 = tx(pts[pts.length - 1][0]), vs = pts.map(function (q) { return q[1]; }).concat([0]);
    var lo = Math.min.apply(null, vs), hi = Math.max.apply(null, vs); if (hi - lo < 1) hi = lo + 1; hi += (hi - lo) * 0.05;
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='tf-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='effective tariff rate'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(1) + "</text>"; }
    var step = (x1 - x0) > 40 ? 10 : (x1 - x0) > 12 ? 2 : 1;
    for (var y = Math.ceil(x0 / step) * step; y <= x1; y += step) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#59606e'/>";
    s += "<path data-tf-line='" + (opts.k || "rate") + "' d='" + pts.map(function (q, i) { return (i ? "L" : "M") + X(tx(q[0])).toFixed(1) + " " + Y(q[1]).toFixed(1); }).join("") + "' fill='none' stroke='#ff9f43' stroke-width='1.8'/>";
    var lp = pts[pts.length - 1];
    s += "<circle cx='" + X(tx(lp[0])).toFixed(1) + "' cy='" + Y(lp[1]).toFixed(1) + "' r='3.5' fill='#ff9f43' data-tip='" + esc(lp[0]) + ": " + lp[1].toFixed(2) + (opts.chg ? " points" : "%") + "'/>";
    return s + "</svg>";
  }

  function dtsSvg(doc, w) {
    var ms = ((doc.dts || {}).months || []).filter(function (q) { return q[0] >= "2015-01"; });
    if (ms.length < 6) return "<p class='mut'>No Treasury customs figures yet.</p>";
    w = w || 900;
    var H = 220, L = 44, R = 10, T = 12, B = 24, bw = (w - L - R) / ms.length, hi = Math.max.apply(null, ms.map(function (q) { return q[1]; })) * 1.05;
    var Y = function (v) { return T + (H - T - B) * (1 - v / hi); };
    var s = "<svg class='tf-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='customs deposits by month'>";
    [0, hi / 2, hi].forEach(function (v) { s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(v).toFixed(1) + "' y2='" + Y(v).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(v) + 4).toFixed(1) + "' text-anchor='end' class='ax'>$" + v.toFixed(0) + "B</text>"; });
    ms.forEach(function (q, i) {
      var x = L + i * bw;
      s += "<rect data-tf-dm='" + q[0] + "' x='" + (x + 0.5).toFixed(1) + "' y='" + Y(q[1]).toFixed(1) + "' width='" + Math.max(1, bw - 1).toFixed(1) + "' height='" + (Y(0) - Y(q[1])).toFixed(1) + "' fill='#4da3ff' data-tip='" + q[0] + ": $" + q[1].toFixed(2) + "B'/>";
      if (q[0].slice(5) === "01" && +q[0].slice(0, 4) % 2 === 0) s += "<text x='" + x.toFixed(1) + "' y='" + (H - 6) + "' class='ax'>" + q[0].slice(0, 4) + "</text>";
    });
    return s + "</svg>";
  }

  function moversHtml(doc) {
    function list(rows, cls) { return (rows || []).map(function (r) { return "<div class='tf-mv " + cls + "' data-tf-c='" + esc(r.k) + "'><span class='nm'>" + esc(title(r.n)) + "</span><span>" + p(r.rate3_y) + " → " + p(r.rate3) + "</span><span class='vl'>" + (r.chg > 0 ? "+" : "") + r.chg.toFixed(1) + "</span></div>"; }).join("") || "<p class='mut'>None.</p>"; }
    var m = doc.movers || {};
    return "<div class='tf-two'><div><h3>Rates up most on a year</h3>" + list(m.up, "upm") + "</div><div><h3>Rates down most</h3>" + list(m.down, "dnm") + "</div></div>";
  }

  function mount(win) {
    var d = win.document, doc = null, pick = { kind: "c", k: "-" }, mode = "lvl";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    var tip = $("tf-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 260) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    function drawOne() {
      var src = pick.kind === "p" ? doc.phist : doc.hist, rows = pick.kind === "p" ? doc.products : doc.rows;
      var r = (rows || []).filter(function (x) { return x.k === pick.k; })[0] || {};
      $("tf-one-h").textContent = (pick.k === "-" ? "All countries" : title(r.n || pick.k)) + ": effective tariff rate, 3-month window";
      var pts = unpack((src || {})[pick.k]);
      $("tf-one").innerHTML = pts.length ? lineSvg(pts, wd("tf-one"), { chg: mode === "chg", k: "rate" }) : "<p class='mut'>History is kept for the 40 largest import partners and 25 largest products.</p>";
      d.body.setAttribute("data-tf-pick", pick.kind + ":" + pick.k); d.body.setAttribute("data-tf-mode", mode);
      Array.prototype.forEach.call(d.querySelectorAll("[data-tf-mode-b]"), function (b2) { b2.classList.toggle("on", b2.getAttribute("data-tf-mode-b") === mode); });
    }
    d.addEventListener("click", function (e) {
      var tr = e.target.closest && e.target.closest("[data-tf-c],[data-tf-p]");
      if (tr) { pick = tr.hasAttribute("data-tf-p") ? { kind: "p", k: tr.getAttribute("data-tf-p") } : { kind: "c", k: tr.getAttribute("data-tf-c") }; drawOne(); $("s-one").scrollIntoView({ behavior: "smooth", block: "start" }); return; }
      var b2 = e.target.closest && e.target.closest("[data-tf-mode-b]");
      if (b2) { mode = b2.getAttribute("data-tf-mode-b"); drawOne(); }
    });
    win.fetch("/data/tariffs.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("tariffs " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("tf-status").textContent = "Census trade figures to " + (j.newest || "?") + " · Treasury customs to " + ((j.dts || {}).last || "?") + " · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("tf-read").textContent = j.read || "";
      $("tf-tiles").innerHTML = tiles(j);
      $("tf-co").innerHTML = tableHtml((j.rows || []).map(function (r) { return r; }), "c", "tf-co-t");
      $("tf-pr").innerHTML = tableHtml(j.products, "p", "tf-pr-t");
      $("tf-gr").innerHTML = tableHtml(j.groups, "g", "tf-gr-t");
      $("tf-mv").innerHTML = moversHtml(j);
      $("tf-long").innerHTML = lineSvg((j.long || []).map(function (q) { return [q[0], q[1]]; }), wd("tf-long"), { k: "long", tx: function (s) { return +s.slice(0, 4) + (+s.slice(5, 7) - 1) / 12; } });
      $("tf-dts").innerHTML = dtsSvg(j, wd("tf-dts"));
      drawOne();
      d.body.setAttribute("data-tf-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-tf-ready", "error"); $("tf-status").textContent = "Could not read the tariff tracker (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, tableHtml: tableHtml, lineSvg: lineSvg, dtsSvg: dtsSvg, moversHtml: moversHtml, unpack: unpack, title: title };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHTariffs = api;
})(typeof window !== "undefined" ? window : globalThis);
