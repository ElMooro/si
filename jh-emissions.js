/* jh-emissions.js 1.0.0 - Emissions page (emissions.html): US greenhouse gas emissions of large sites since 2010 by sector (EPA's
   reporting program), S&P 500 companies' reported emissions with the change on a year and since the first year, the largest owners
   and sites. Reads /data/emissions-book.json from justhodl-emissions-book. Bloomberg ESG emissions for JustHodl, 2026-12-30. */
(function (root) {
  "use strict";
  var PAL = ["#4da3ff", "#e76624", "#2fbf71", "#b36bff", "#ffd23f", "#22c3c3", "#ff7ac6", "#9acd32", "#ff5c6c", "#8a6d55", "#a6acb8", "#5a6170"];
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function mt(v) { return v == null || !isFinite(v) ? "–" : (v / 1e6).toFixed(v >= 1e8 ? 0 : 1) + " Mt"; }
  function pct(v) { if (v == null || !isFinite(v)) return "<span class='mut'>–</span>"; return "<span class='" + (v > 0 ? "dn" : "up") + "'>" + (v > 0 ? "+" : "") + v.toFixed(1) + "%</span>"; }

  function tiles(doc) {
    var h = doc.history || [], last = h[h.length - 1] || [], first = h[0] || [], co = doc.companies || [];
    var sp = co.reduce(function (a, c) { return a + (c[3] || 0); }, 0);
    var t = [["Large US sites, " + (last[0] || ""), mt(last[1])], ["Change on the year before", pct(last[2])],
      ["Since " + (first[0] || ""), pct(first[1] ? 100 * (last[1] / first[1] - 1) : null)], ["S&P 500 companies' share", last[1] ? (100 * sp / last[1]).toFixed(0) + "%" : "–"],
      ["Largest S&P 500 emitter", co[0] ? esc(co[0][1]) + " <small>" + mt(co[0][3]) + "</small>" : "–"]];
    return t.map(function (x) { return "<div class='es-tile'><div class='es-k'>" + esc(x[0]) + "</div><div class='es-v'>" + x[1] + "</div></div>"; }).join("");
  }

  function sectorSvg(doc, w) {
    w = w || 1000;
    var sx = doc.sectors || {}, rows = sx.rows || [], names = sx.names || [];
    if (rows.length < 2) return "<p class='mut'>Too few years.</p>";
    var H = 260, L = 50, R = 10, T = 12, B = 26, n = rows.length, bw = (w - L - R) / n;
    var top = Math.max.apply(null, rows.map(function (r) { return r.slice(1).reduce(function (a, b) { return a + b; }, 0); })) * 1.08 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = "<svg class='es-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='emissions by sector'>";
    for (var g = 0; g <= 4; g++) { var gv = top * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + Math.round(gv / 1e6) + "</text>"; }
    rows.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.12, acc = 0;
      r.slice(1).forEach(function (v, k) {
        if (!v) return;
        s += "<rect x='" + x.toFixed(1) + "' y='" + Y(acc + v).toFixed(1) + "' width='" + (bw * 0.76).toFixed(1) + "' height='" + Math.max(0.5, Y(acc) - Y(acc + v)).toFixed(1) + "' fill='" + PAL[k % PAL.length] + "' data-es-y='" + r[0] + "' data-tip='" + esc(r[0] + ", " + (names[k] || "") + ": " + mt(v)) + "'/>";
        acc += v;
      });
      s += "<text x='" + (x + bw * 0.38).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + r[0] + "</text>";
    });
    return s + "</svg><div class='es-keys'>" + names.map(function (nm, k) { return "<span class='es-key'><i style='background:" + PAL[k % PAL.length] + "'></i>" + esc(nm) + "</span>"; }).join("") + "</div>";
  }

  function yearsHtml(doc) {
    return "<table class='es-t' data-es-years='1'><thead><tr><th class='l'>Year</th><th>Emissions</th><th>Change on a year</th></tr></thead><tbody>" +
      (doc.history || []).slice().reverse().map(function (r) { return "<tr><td class='l'>" + r[0] + "</td><td>" + mt(r[1]) + "</td><td>" + pct(r[2]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function spark(pts) {
    var v = (pts || []).filter(function (p) { return p[1] != null; });
    if (v.length < 2) return "";
    var hi = Math.max.apply(null, v.map(function (p) { return p[1]; })) || 1, w = 90, h = 22;
    return "<svg width='" + w + "' height='" + h + "' class='es-spark'><polyline points='" + v.map(function (p, i) { return (i * (w - 2) / (v.length - 1) + 1).toFixed(1) + "," + (h - 2 - (h - 4) * p[1] / hi).toFixed(1); }).join(" ") + "' fill='none' stroke='#4da3ff' stroke-width='1.4'/></svg>";
  }

  function companiesHtml(doc) {
    var cy = doc.company_years || {};
    return "<table class='es-t' data-es-co='1'><thead><tr><th class='l'>Company</th><th class='l'>Sector</th><th>Reported emissions</th><th>Change on a year</th><th>Sites</th><th>Since " + ((doc.coverage || {}).years || [""])[0] + "</th><th>Trend</th></tr></thead><tbody>" +
      (doc.companies || []).map(function (r) {
        return "<tr data-es-t='" + esc(r[0]) + "'><td class='l'><a href='/chart.html?symbol=" + encodeURIComponent(r[0]) + "'><b>" + esc(r[0]) + "</b></a> " + esc(r[1]) + "</td><td class='l mut'>" + esc(r[2]) + "</td><td>" + mt(r[3]) + "</td><td>" + pct(r[4]) + "</td><td>" + r[5] + "</td><td>" + pct(r[7]) + "</td><td>" + spark(cy[r[0]]) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function ownersHtml(doc) {
    return "<table class='es-t' data-es-owners='1'><thead><tr><th class='l'>Owner as EPA lists it</th><th>Emissions</th></tr></thead><tbody>" +
      (doc.owners || []).map(function (r) { return "<tr><td class='l'>" + esc(r[0]) + "</td><td>" + mt(r[1]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function sitesHtml(doc) {
    return "<table class='es-t' data-es-sites='1'><thead><tr><th class='l'>Site</th><th class='l'>State</th><th class='l'>Owner</th><th class='l'>Sector</th><th>Emissions</th></tr></thead><tbody>" +
      (doc.sites || []).map(function (r) { return "<tr><td class='l'>" + esc(r[0]) + "</td><td class='l'>" + esc(r[1]) + "</td><td class='l mut'>" + esc(r[2]) + "</td><td class='l'>" + esc(r[4]) + "</td><td>" + mt(r[3]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var tip = $("es-tip");
    d.addEventListener("mousemove", function (e) {
      var t = e.target && e.target.getAttribute && e.target.getAttribute("data-tip");
      if (!tip) return;
      if (!t) { tip.hidden = true; return; }
      tip.textContent = t; tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 300) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/emissions-book.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("emissions " + r.status); return r.json(); }).then(function (j) {
      var c = j.coverage || {};
      $("es-status").textContent = "EPA reporting years " + ((c.years || [])[0] || "?") + " to " + (j.latest_year || "?") + " · " + (c.sites_latest || 0).toLocaleString("en-US") + " sites · " + (c.sp500_matched || 0) + " S&P 500 companies matched · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("es-read").textContent = j.read || "";
      $("es-tiles").innerHTML = tiles(j);
      $("es-sectors").innerHTML = sectorSvg(j, Math.max(600, Math.min(1500, $("es-sectors").clientWidth || 1000)));
      $("es-years").innerHTML = yearsHtml(j);
      $("es-co").innerHTML = companiesHtml(j);
      $("es-owners").innerHTML = ownersHtml(j);
      $("es-sites").innerHTML = sitesHtml(j);
      d.body.setAttribute("data-es-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-es-ready", "error"); $("es-status").textContent = "Could not read the emissions book (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, sectorSvg: sectorSvg, yearsHtml: yearsHtml, companiesHtml: companiesHtml, ownersHtml: ownersHtml, sitesHtml: sitesHtml, spark: spark };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHEmissions = api;
})(typeof window !== "undefined" ? window : globalThis);
