/* jh-munis.js 1.0.0 - Munis page (munis.html): US municipal bond yields by maturity, against Treasuries, since 2007, by state and
   by sector, from the iShares National Muni Bond fund's published holdings (about 8,000 tax-exempt bonds). Reads /data/muni-book.json
   from justhodl-muni-book. Bloomberg MUNI for JustHodl, 2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function f2(v) { return v == null || !isFinite(v) ? "–" : v.toFixed(2) + "%"; }
  function n0(v) { return v == null || !isFinite(v) ? "–" : Math.round(v).toLocaleString("en-US"); }
  function bp(v) { if (v == null || !isFinite(v)) return "<span class='mut'>–</span>"; return "<span class='" + (v > 0 ? "dn" : "up") + "'>" + (v > 0 ? "+" : "") + v + " bp</span>"; }
  function chg(v) { if (v == null || !isFinite(v)) return "<span class='mut'>–</span>"; return "<span class='" + (v > 0 ? "dn" : "up") + "'>" + (v > 0 ? "+" : "") + v.toFixed(2) + "</span>"; }

  function tiles(doc) {
    var cv = doc.curve || [], p10 = (cv.filter(function (c) { return c[0] === 10; })[0]) || [], r = doc.ratios || {}, h = doc.history || [], last = h[h.length - 1] || [];
    var t = [["10-year muni yield", f2(p10[1])], ["Taxable-equivalent at the top rate", f2(p10[4])], ["10-year muni / Treasury", r["10"] == null ? "–" : r["10"].toFixed(0) + "%"],
      ["30-year muni / Treasury", r["30"] == null ? "–" : r["30"].toFixed(0) + "%"], ["30 years minus 1 year", last[10] == null ? "–" : last[10] + " bp"]];
    return t.map(function (x) { return "<div class='mu-tile'><div class='mu-k'>" + esc(x[0]) + "</div><div class='mu-v'>" + x[1] + "</div></div>"; }).join("");
  }

  /* the curve now: muni yield, its taxable-equivalent and Treasuries by maturity */
  function curveSvg(doc, w) {
    w = w || 900;
    var cv = (doc.curve || []).filter(function (c) { return c[1] != null; });
    if (cv.length < 3) return "<p class='mut'>Too few maturities.</p>";
    var H = 260, L = 44, R = 14, T = 14, B = 28;
    var vals = []; cv.forEach(function (c) { [c[1], c[4], c[5]].forEach(function (v) { if (v != null) vals.push(v); }); });
    var lo = Math.max(0, Math.floor(Math.min.apply(null, vals) - 0.3)), hi = Math.ceil(Math.max.apply(null, vals) + 0.3);
    var X = function (y) { return L + (w - L - R) * Math.log(y + 0.5) / Math.log(30.5); };
    var Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='mu-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='muni yield curve'>";
    for (var g = lo; g <= hi; g += 0.5) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(g).toFixed(1) + "' y2='" + Y(g).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(g) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + g.toFixed(1) + "</text>";
    [[1, "#4da3ff", "muni"], [4, "#e76624", "taxable-equivalent"], [5, "#a6acb8", "Treasury"]].forEach(function (k) {
      var pts = cv.filter(function (c) { return c[k[0]] != null; }).map(function (c) { return X(c[0]).toFixed(1) + "," + Y(c[k[0]]).toFixed(1); });
      if (pts.length > 1) s += "<polyline points='" + pts.join(" ") + "' fill='none' stroke='" + k[1] + "' stroke-width='2'" + (k[0] === 5 ? " stroke-dasharray='5 3'" : "") + " data-mu-line='" + k[2] + "'/>";
      cv.forEach(function (c) { if (c[k[0]] != null) s += "<circle cx='" + X(c[0]).toFixed(1) + "' cy='" + Y(c[k[0]]).toFixed(1) + "' r='3.5' fill='" + k[1] + "' data-mu-pt='" + c[0] + "' data-tip='" + esc(c[0] + " years, " + k[2] + ": " + c[k[0]].toFixed(2) + "%" + (k[0] === 1 ? " (" + c[2] + " bonds)" : "")) + "'/>"; });
    });
    cv.forEach(function (c) { s += "<text x='" + X(c[0]).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + c[0] + "y</text>"; });
    return s + "</svg>";
  }

  function curveTable(doc) {
    return "<table class='mu-t' data-mu-curve='1'><thead><tr><th class='l'>Maturity</th><th>Muni yield</th><th>Taxable-equivalent</th><th>Treasury</th><th>Muni / Treasury</th><th>Bonds</th></tr></thead><tbody>" +
      (doc.curve || []).map(function (c) { return "<tr><td class='l'>" + c[0] + " years</td><td>" + f2(c[1]) + "</td><td>" + f2(c[4]) + "</td><td>" + f2(c[5]) + "</td><td>" + (c[1] != null && c[5] ? (100 * c[1] / c[5]).toFixed(0) + "%" : "–") + "</td><td>" + n0(c[2]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  /* history: lines of several columns of doc.history */
  function histSvg(doc, cols, w, unit) {
    w = w || 1000;
    var h = doc.history || [];
    if (h.length < 12) return "<p class='mut'>Too few months.</p>";
    var H = 240, L = 44, R = 10, T = 12, B = 26, n = h.length;
    var vals = []; h.forEach(function (r) { cols.forEach(function (c) { if (r[c[0]] != null) vals.push(r[c[0]]); }); });
    if (!vals.length) return "<p class='mut'>No values.</p>";
    var lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals), pad = (hi - lo) * 0.08 || 1; lo -= pad; hi += pad;
    var X = function (i) { return L + (w - L - R) * i / (n - 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='mu-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='muni history'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(unit === "%" ? 1 : 0) + "</text>"; }
    cols.forEach(function (c) {
      var pts = [];
      h.forEach(function (r, i) { if (r[c[0]] != null) pts.push(X(i).toFixed(1) + "," + Y(r[c[0]]).toFixed(1)); });
      if (pts.length > 1) s += "<polyline points='" + pts.join(" ") + "' fill='none' stroke='" + c[1] + "' stroke-width='1.6' data-mu-hist='" + c[0] + "'/>";
    });
    h.forEach(function (r, i) {
      if (r[0].slice(5, 7) === "01" && parseInt(r[0].slice(0, 4), 10) % 2 === 0) s += "<text x='" + X(i).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + r[0].slice(0, 4) + "</text>";
      var tip = r[0] + ": " + cols.map(function (c) { return c[2] + " " + (r[c[0]] == null ? "–" : r[c[0]].toFixed(unit === "%" ? 2 : 0) + "%"); }).join(", ");
      s += "<rect x='" + (X(i) - (w - L - R) / n / 2).toFixed(1) + "' y='" + T + "' width='" + Math.max(1, (w - L - R) / n).toFixed(1) + "' height='" + (H - T - B) + "' fill='transparent' data-mu-m='" + r[0] + "' data-tip='" + esc(tip) + "'/>";
    });
    return s + "</svg>";
  }

  function yearsHtml(doc) {
    var h = doc.history || [], by = {};
    h.forEach(function (r) { by[r[0].slice(0, 4)] = r; });
    var ys = Object.keys(by).sort().reverse();
    return "<table class='mu-t' data-mu-years='1'><thead><tr><th class='l'>Year end</th><th>10-year muni</th><th>Change on a year</th><th>30-year muni</th><th>10-year / Treasury</th><th>30-year / Treasury</th><th>Bonds</th></tr></thead><tbody>" +
      ys.map(function (y) {
        var r = by[y], p = by[String(parseInt(y, 10) - 1)];
        return "<tr><td class='l'>" + esc(r[0]) + "</td><td>" + f2(r[5]) + "</td><td>" + chg(r[5] != null && p && p[5] != null ? r[5] - p[5] : null) + "</td><td>" + f2(r[7]) + "</td><td>" + (r[8] == null ? "–" : r[8].toFixed(0) + "%") + "</td><td>" + (r[9] == null ? "–" : r[9].toFixed(0) + "%") + "</td><td>" + n0(r[1]) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function groupsHtml(rows, kind) {
    return "<table class='mu-t' data-mu-" + kind + "='1'><thead><tr><th class='l'>" + (kind === "states" ? "State" : "Sector") + "</th><th>Bonds</th><th>Share of the fund</th><th>Yield</th><th>Average years</th><th>8-12 year yield</th><th>Against all munis</th></tr></thead><tbody>" +
      (rows || []).map(function (r) { return "<tr data-mu-g='" + esc(r[0]) + "'><td class='l'>" + esc(kind === "states" ? (r[7] || r[0]) : r[0]) + "</td><td>" + n0(r[1]) + "</td><td>" + r[2].toFixed(1) + "%</td><td>" + f2(r[3]) + "</td><td>" + (r[4] == null ? "–" : r[4].toFixed(1)) + "</td><td>" + f2(r[5]) + "</td><td>" + bp(r[6]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var tip = $("mu-tip");
    d.addEventListener("mousemove", function (e) {
      var t = e.target && e.target.getAttribute && e.target.getAttribute("data-tip");
      if (!tip) return;
      if (!t) { tip.hidden = true; return; }
      tip.textContent = t; tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 300) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/muni-book.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("munis " + r.status); return r.json(); }).then(function (j) {
      var w = function (id) { return Math.max(600, Math.min(1500, $(id).clientWidth || 1000)); };
      $("mu-status").textContent = n0(j.bonds) + " bonds held on " + (j.as_of || "?") + " · month ends since " + ((j.coverage || {}).first_month || "?") + " · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("mu-read").textContent = j.read || "";
      $("mu-tiles").innerHTML = tiles(j);
      $("mu-curve").innerHTML = curveSvg(j, w("mu-curve")) + "<div class='mu-keys'><span class='mu-key'><i style='background:#4da3ff'></i>muni</span><span class='mu-key'><i style='background:#e76624'></i>taxable-equivalent</span><span class='mu-key'><i style='background:#a6acb8'></i>Treasury</span></div>";
      $("mu-curve-t").innerHTML = curveTable(j);
      $("mu-hist").innerHTML = histSvg(j, [[3, "#2fbf71", "1-year"], [5, "#4da3ff", "10-year"], [7, "#e76624", "30-year"]], w("mu-hist"), "%") +
        "<div class='mu-keys'><span class='mu-key'><i style='background:#2fbf71'></i>1 year</span><span class='mu-key'><i style='background:#4da3ff'></i>10 years</span><span class='mu-key'><i style='background:#e76624'></i>30 years</span></div>";
      $("mu-ratio").innerHTML = histSvg(j, [[8, "#4da3ff", "10-year"], [9, "#e76624", "30-year"]], w("mu-ratio"), "ratio") +
        "<div class='mu-keys'><span class='mu-key'><i style='background:#4da3ff'></i>10-year muni / Treasury %</span><span class='mu-key'><i style='background:#e76624'></i>30-year muni / Treasury %</span></div>";
      $("mu-years").innerHTML = yearsHtml(j);
      $("mu-states").innerHTML = groupsHtml(j.states, "states");
      $("mu-sectors").innerHTML = groupsHtml(j.sectors, "sectors");
      d.body.setAttribute("data-mu-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-mu-ready", "error"); $("mu-status").textContent = "Could not read the muni book (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, curveSvg: curveSvg, curveTable: curveTable, histSvg: histSvg, yearsHtml: yearsHtml, groupsHtml: groupsHtml };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHMunis = api;
})(typeof window !== "undefined" ? window : globalThis);
