/* jh-forwards.js 1.0.0 (2026-12-30) - forward rates and currency forwards (Bloomberg FWCV / FXFA, built for JustHodl).
 * Reads only data/world-curves.json (justhodl-world-curves, daily): every country's curve today and a year ago
 * (doc.curves), the currency pairs with their rate gaps (doc.carry) and the lines with today's price of each pair
 * (doc.lines[].fx.v). No new engine, nothing fetched elsewhere.
 * Forward rates: the rate for L years starting S years from now that makes holding the long bond and rolling the short one
 * pay the same, from the yields published (par yields; close to zero-coupon yields for reading the shape, not for pricing).
 * Currency forwards: the price today for delivery in 3 or 12 months follows from the gap between the two overnight rates
 * (covered interest parity, gap taken as simple interest). What forwards foretold is set against what currencies did. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHForwards = factory();
}(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var DOC = "/data/world-curves.json";
  var PAIRS = [[1, 1], [2, 1], [1, 2], [2, 3], [5, 5], [10, 10]];   // [start in years, length in years]
  var LEAD = ["US", "DE", "GB", "JP", "CA", "AU", "FR", "IT", "CH", "CN"];
  var COLORS = { now: "#4da3ff", ago: "#8a91a0", f1: "#e76624", f5: "#d28e05" };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function f2(x) { return x == null || !isFinite(x) ? "–" : x.toFixed(2); }
  function sg(x, d) { return x == null || !isFinite(x) ? "–" : (x > 0 ? "+" : "") + x.toFixed(d == null ? 2 : d); }

  /* yield at maturity t (years) by straight lines between published points; none outside the curve */
  function at(curve, t) {
    var c = (curve || []).slice().sort(function (a, b) { return a[0] - b[0]; });
    if (!c.length || t < c[0][0] - 1e-9 || t > c[c.length - 1][0] + 1e-9) return null;
    for (var i = 0; i < c.length; i++) {
      if (Math.abs(c[i][0] - t) < 1e-9) return c[i][1];
      if (c[i][0] > t) { var a = c[i - 1], b = c[i]; return a[1] + (b[1] - a[1]) * (t - a[0]) / (b[0] - a[0]); }
    }
    return null;
  }

  /* the rate for `len` years starting in `start` years, in percent a year */
  function forward(curve, start, len) {
    var y1 = start === 0 ? at(curve, len) : at(curve, start), y2 = at(curve, start + len);
    if (start === 0) return y1;
    if (y1 == null || y2 == null) return null;
    var g = Math.pow(1 + y2 / 100, start + len) / Math.pow(1 + y1 / 100, start);
    if (!(g > 0)) return null;
    return (Math.pow(g, 1 / len) - 1) * 100;
  }

  /* the whole curve as the market prices it `start` years from now, at the maturities published */
  function forwardCurve(curve, start) {
    var out = [];
    (curve || []).forEach(function (p) { var f = forward(curve, start, p[0]); if (f != null) out.push([p[0], f]); });
    return out;
  }

  function sortCountries(curves) {
    var c = (curves || []).slice();
    c.sort(function (a, b) {
      var ia = LEAD.indexOf(a.cc), ib = LEAD.indexOf(b.cc);
      if (ia < 0) ia = 99; if (ib < 0) ib = 99;
      return ia - ib || String(a.n).localeCompare(String(b.n));
    });
    return c;
  }

  /* one row per country: forwards today, and how last year's 1-year-in-1-year forecast compares with today's 1-year rate */
  function rows(doc) {
    return sortCountries(doc && doc.curves).map(function (c) {
      var f = PAIRS.map(function (p) { return forward(c.now, p[0], p[1]); });
      var y1 = at(c.now, 1), y2 = at(c.now, 2), y10 = at(c.now, 10);
      var told = c.ago && c.ago.length ? forward(c.ago, 1, 1) : null;
      return { cc: c.cc, n: c.n, f: f, y1: y1, y2: y2, y10: y10, told: told, miss: told != null && y1 != null ? y1 - told : null,
               ahead: f[0] != null && y1 != null ? f[0] - y1 : null, src: c.src || [] };
    });
  }

  function headline(rs) {
    var us = rs.filter(function (r) { return r.cc === "US"; })[0];
    var withF = rs.filter(function (r) { return r.ahead != null; });
    var up = withF.filter(function (r) { return r.ahead > 0.05; }).length, down = withF.filter(function (r) { return r.ahead < -0.05; }).length;
    var h = "";
    if (us && us.ahead != null) h += "US: the curve prices the 1-year rate " + (us.ahead > 0 ? "up " : "down ") + Math.abs(us.ahead).toFixed(2) +
      " points a year from now (" + f2(us.y1) + "% now, " + f2(us.f[0]) + "% then). ";
    h += "Across " + withF.length + " countries the curves price higher short rates in " + up + " and lower in " + down + ".";
    return h;
  }

  function tableHtml(rs) {
    var h = "<table class='fw-t'><thead><tr><th class='l'>Country</th><th>1Y now</th>";
    PAIRS.forEach(function (p) { h += "<th title='the " + p[1] + "-year rate starting in " + p[0] + " year" + (p[0] > 1 ? "s" : "") + "'>" + p[1] + "Y in " + p[0] + "Y</th>"; });
    h += "<th title='1-year rate in a year minus 1-year rate now'>Priced change</th><th title='what last year&#39;s curve said the 1-year rate would be today'>Told a year ago</th><th>Off by</th></tr></thead><tbody>";
    rs.forEach(function (r) {
      h += "<tr class='pick' data-fw-cc='" + esc(r.cc) + "'><th class='l'>" + esc(r.n) + "</th><td>" + f2(r.y1) + "</td>";
      r.f.forEach(function (x) { h += "<td>" + f2(x) + "</td>"; });
      h += "<td class='" + (r.ahead > 0 ? "up" : r.ahead < 0 ? "dn" : "") + "'>" + sg(r.ahead) + "</td><td>" + f2(r.told) + "</td><td>" + sg(r.miss) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function chartSvg(c, w) {
    w = w || 900;
    var H = 300, L = 48, R = 16, T = 16, B = 34;
    var lines = [["now", c.now, "today"], ["ago", c.ago || [], "a year ago"], ["f1", forwardCurve(c.now, 1), "priced 1 year ahead"], ["f5", forwardCurve(c.now, 5), "priced 5 years ahead"]];
    var xs = [], ys = [];
    lines.forEach(function (l) { l[1].forEach(function (p) { xs.push(p[0]); ys.push(p[1]); }); });
    if (!xs.length) return "<svg class='fw-svg' viewBox='0 0 " + w + " " + H + "'></svg>";
    var x0 = 0, x1 = Math.max.apply(null, xs), y0 = Math.min.apply(null, ys), y1 = Math.max.apply(null, ys);
    var pad = Math.max(0.15, (y1 - y0) * 0.1); y0 -= pad; y1 += pad;
    function X(t) { return L + (Math.sqrt(t) - Math.sqrt(x0)) / (Math.sqrt(x1) - Math.sqrt(x0)) * (w - L - R); }   // square-root axis keeps short maturities readable
    function Y(v) { return T + (y1 - v) / (y1 - y0) * (H - T - B); }
    var s = "<svg class='fw-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(c.n) + " yield curve today, a year ago and priced ahead'>";
    for (var k = 0; k <= 4; k++) { var v = y0 + (y1 - y0) * k / 4; s += "<line class='g' x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(v).toFixed(1) + "' y2='" + Y(v).toFixed(1) + "'/><text x='4' y='" + (Y(v) + 4).toFixed(1) + "'>" + v.toFixed(2) + "</text>"; }
    [0.25, 1, 2, 5, 10, 20, 30].forEach(function (t) { if (t <= x1) s += "<text x='" + (X(t) - 8).toFixed(1) + "' y='" + (H - 12) + "'>" + (t < 1 ? "3M" : t + "Y") + "</text>"; });
    lines.forEach(function (l) {
      if (l[1].length < 2) return;
      var d = l[1].map(function (p, i) { return (i ? "L" : "M") + X(p[0]).toFixed(1) + " " + Y(p[1]).toFixed(1); }).join(" ");
      s += "<path data-fw-line='" + l[0] + "' d='" + d + "' fill='none' stroke='" + COLORS[l[0]] + "' stroke-width='" + (l[0] === "now" ? 2.6 : 1.8) + "'" + (l[0] === "ago" ? " stroke-dasharray='4 4'" : "") + "/>";
      l[1].forEach(function (p) { s += "<circle cx='" + X(p[0]).toFixed(1) + "' cy='" + Y(p[1]).toFixed(1) + "' r='3' fill='" + COLORS[l[0]] + "' data-tip='" + esc(l[2] + ": " + (p[0] < 1 ? Math.round(p[0] * 12) + " months" : p[0] + " years") + " " + p[1].toFixed(2) + "%") + "'/>"; });
    });
    return s + "</svg>";
  }

  /* currency forwards from the overnight gap (simple interest) and what the past year did instead */
  function fxRows(doc) {
    var lines = {};
    ((doc && doc.lines) || []).forEach(function (l) { lines[l.id] = l; });
    var out = [];
    ((doc && doc.carry) || []).forEach(function (c) {
      var g = c.gaps && (c.gaps.on || c.gaps.y2);
      if (!g) return;
      var line = lines[g[0]] || {}, spot = line.fx && line.fx.v, gap = g[1];
      var f3 = spot == null ? null : spot * (1 - gap / 100 * 0.25), f12 = spot == null ? null : spot * (1 - gap / 100);
      out.push({ k: c.a + c.b, n: c.n, pair: c.pair, spot: spot, gap: gap, gapKind: c.gaps.on ? "overnight" : "2-year", f3: f3, f12: f12,
                 said: -gap, did: c.y1, won: c.paid ? c.paid.won : null, paid: c.paid });
    });
    out.sort(function (a, b) { return Math.abs(b.gap) - Math.abs(a.gap); });
    return out;
  }

  function dp(v) { if (v == null) return "–"; var a = Math.abs(v); return v.toFixed(a >= 100 ? 2 : a >= 10 ? 3 : 4); }

  function fxHtml(fr) {
    var h = "<table class='fw-t'><thead><tr><th class='l'>Pair</th><th>Today</th><th title='gap of the two overnight rates (2-year where no overnight rate is kept), percent a year'>Rate gap</th><th>3-month forward</th><th>12-month forward</th>" +
      "<th title='forwards price the higher-yield currency to lose the gap'>Forward says, a year</th><th>Did, last 12 months</th><th title='share of 12-month stretches since the record starts in which holding the higher-yield side paid, gap plus currency move'>Holding the gap paid</th></tr></thead><tbody>";
    fr.forEach(function (r) {
      h += "<tr data-fw-fx='" + esc(r.k) + "'><th class='l'>" + esc(r.n) + "<br><span class='mut'>" + esc(r.pair || "") + "</span></th><td>" + dp(r.spot) + "</td><td>" + sg(r.gap) + "</td><td>" + dp(r.f3) + "</td><td>" + dp(r.f12) +
        "</td><td>" + sg(r.said, 1) + "%</td><td>" + (r.did == null ? "–" : sg(r.did, 1) + "%") + "</td><td>" + (r.won == null ? "–" : r.won + "% of " + (r.paid.n) + " stretches") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  var CSS = ".fw-t{border-collapse:separate;border-spacing:0;font-size:12.5px;min-width:100%}.fw-t th,.fw-t td{padding:7px 10px;text-align:right;white-space:nowrap;border-bottom:1px solid #14171d}" +
    ".fw-t td{font-family:var(--mono,ui-monospace,monospace);font-size:12px}.fw-t thead th{font-size:11px;color:#8a91a0;font-weight:600;background:#000;position:sticky;top:0}.fw-t .l{text-align:left}.fw-t tbody th{font-weight:600}" +
    ".fw-t tr.pick{cursor:pointer}.fw-t tr.pick:hover th,.fw-t tr.pick:hover td,.fw-t tr.on th,.fw-t tr.on td{background:#14161c}.fw-t .up{color:#ff9458}.fw-t .dn{color:#6fb2ff}.mut{color:#8a91a0;font-size:11px}" +
    ".fw-svg{width:100%;display:block;background:#0b0c0f;border:1px solid #1f232c;border-radius:10px}.fw-svg text{fill:#8a91a0;font-size:11px;font-family:ui-monospace,monospace}.fw-svg .g{stroke:#1a1d24}";

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    if (!$("fw-rates")) return;
    if (!$("fw-css")) { var st = d.createElement("style"); st.id = "fw-css"; st.textContent = CSS; d.head.appendChild(st); }
    win.fetch(DOC, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }).then(function (doc) {
      var rs = rows(doc), by = {}, cur = rs[0] && rs[0].cc;
      (doc.curves || []).forEach(function (c) { by[c.cc] = c; });
      $("fw-read").textContent = headline(rs);
      $("fw-status").textContent = "Curves of " + (doc.as_of || "") + " from " + rs.length + " countries; currency pairs " + ((doc.carry || []).length) + ".";
      $("fw-rates").innerHTML = tableHtml(rs);
      function draw(cc) {
        cur = cc;
        var c = by[cc]; if (!c) return;
        $("fw-chart-h").textContent = c.n;
        $("fw-chart").innerHTML = chartSvg(c, Math.max(360, Math.min(1100, ($("fw-chart").clientWidth || 900))));
        [].forEach.call(d.querySelectorAll("#fw-rates tr[data-fw-cc]"), function (tr) { tr.classList.toggle("on", tr.getAttribute("data-fw-cc") === cc); });
      }
      $("fw-rates").addEventListener("click", function (e) { var tr = e.target.closest && e.target.closest("tr[data-fw-cc]"); if (tr) draw(tr.getAttribute("data-fw-cc")); });
      draw(cur);
      $("fw-fx").innerHTML = fxHtml(fxRows(doc));
      var tip = $("fw-tip");
      d.addEventListener("mousemove", function (e) {
        var t = e.target && e.target.getAttribute && e.target.getAttribute("data-tip");
        if (!tip) return;
        if (!t) { tip.hidden = true; return; }
        tip.textContent = t; tip.hidden = false; tip.style.left = (e.clientX + 12) + "px"; tip.style.top = (e.clientY + 12) + "px";
      });
      d.body.setAttribute("data-fw-ready", "1");
    }).catch(function (e) {
      $("fw-read").textContent = "The curves could not be read just now (" + e.message + ").";
      d.body.setAttribute("data-fw-ready", "error");
    });
  }

  return { VERSION: "1.0.0", PAIRS: PAIRS, at: at, forward: forward, forwardCurve: forwardCurve, rows: rows, headline: headline, tableHtml: tableHtml,
           chartSvg: chartSvg, fxRows: fxRows, fxHtml: fxHtml, mount: mount };
}));
