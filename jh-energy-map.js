/* jh-energy-map.js 1.0.1 - Energy map page (energy-map.html): every US power plant of 2 MW or more on a map of the lower 48, colored
   by fuel and sized by capacity, with capacity by fuel since 2008 and its change on a year, what started in the last year, what is
   planned to retire, by state and the largest plants. Reads /data/energy-map.json from justhodl-energy-map (EIA-860M). Bloomberg BMAP
   for JustHodl, 2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function gw(v) { return v == null || !isFinite(v) ? "–" : (v / 1000).toFixed(v >= 100000 ? 0 : 1) + " GW"; }
  function n0(v) { return v == null || !isFinite(v) ? "–" : Math.round(v).toLocaleString("en-US"); }
  function sum(o) { var t = 0; Object.keys(o || {}).forEach(function (k) { t += o[k] || 0; }); return t; }

  function tiles(doc) {
    var bf = doc.by_fuel || {}, tot = doc.total_mw || 0;
    var t = [["US power plant capacity", gw(tot)], ["Gas share", tot ? (100 * (bf.gas || 0) / tot).toFixed(0) + "%" : "–"],
      ["Started in the last 12 months", gw(sum(doc.added_12m))], ["Planned to retire within 2 years", gw(sum(doc.retiring_24m))]];
    if (sum(doc.planned_24m) > 0) t.push(["Being built or planned within 2 years", gw(sum(doc.planned_24m))]);
    return t.map(function (x) { return "<div class='em-tile'><div class='em-k'>" + esc(x[0]) + "</div><div class='em-v'>" + x[1] + "</div></div>"; }).join("");
  }

  function mapSvg(doc, only) {
    var o = doc.outline || {}, W = o.w || 960, H = o.h || 600, col = doc.colors || {};
    var s = "<svg class='em-map' viewBox='0 0 " + W + " " + H + "' role='img' aria-label='US power plants'>";
    Object.keys(o.paths || {}).forEach(function (st) { s += "<path d='" + o.paths[st] + "' fill='#0e1117' stroke='#2a2f3a' stroke-width='0.8' data-em-state='" + esc(st) + "'/>"; });
    (doc.points || []).forEach(function (p) {
      if (only && p[3] !== only) return;
      var r = Math.max(1.2, Math.min(14, Math.sqrt(p[2]) * 0.28));
      s += "<circle cx='" + p[0] + "' cy='" + p[1] + "' r='" + r.toFixed(1) + "' fill='" + (col[p[3]] || "#8a91a0") + "' fill-opacity='0.72' stroke='#000' stroke-width='0.3' data-em-p='" + esc(p[6]) +
        "' data-tip='" + esc(p[4] + " (" + p[5] + "): " + n0(p[2]) + " MW, " + p[3]) + "'/>";
    });
    return s + "</svg>";
  }

  function keysHtml(doc, only) {
    var bf = doc.by_fuel || {};
    return "<button class='em-btn" + (only ? "" : " on") + "' data-em-fuel=''>All</button>" + (doc.fuels || []).filter(function (f) { return bf[f]; }).map(function (f) {
      return "<button class='em-btn" + (only === f ? " on" : "") + "' data-em-fuel='" + f + "'><i style='background:" + (doc.colors || {})[f] + "'></i>" + f + " " + gw(bf[f]) + "</button>";
    }).join("");
  }

  /* capacity by fuel each year, stacked */
  function historySvg(doc, w) {
    w = w || 1000;
    var h = doc.history || [], fuels = doc.fuels || [], col = doc.colors || {};
    if (h.length < 3) return "<p class='mut'>Too few years.</p>";
    var H = 260, L = 50, R = 10, T = 12, B = 26, n = h.length, bw = (w - L - R) / n;
    var top = Math.max.apply(null, h.map(function (r) { return r[1]; })) * 1.08 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = "<svg class='em-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='capacity by fuel'>";
    for (var g = 0; g <= 4; g++) { var gv = top * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + Math.round(gv / 1000) + "</text>"; }
    h.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.12, acc = 0;
      fuels.forEach(function (f, k) {
        var v = r[2 + k] || 0;
        if (!v) return;
        s += "<rect x='" + x.toFixed(1) + "' y='" + Y(acc + v).toFixed(1) + "' width='" + (bw * 0.76).toFixed(1) + "' height='" + Math.max(0.5, Y(acc) - Y(acc + v)).toFixed(1) + "' fill='" + col[f] + "' data-em-y='" + r[0] + "' data-tip='" + esc(r[0] + ", " + f + ": " + gw(v)) + "'/>";
        acc += v;
      });
      if (i % 2 === 0 || i === n - 1) s += "<text x='" + (x + bw * 0.38).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + esc(r[0].slice(0, 4)) + "</text>";
    });
    return s + "</svg>";
  }

  function yearsHtml(doc) {
    var h = (doc.history || []).slice().reverse(), fuels = doc.fuels || [];
    var show = ["gas", "coal", "nuclear", "wind", "solar", "battery"];
    return "<table class='em-t' data-em-years='1'><thead><tr><th class='l'>Year</th><th>Total</th><th>Change on a year</th>" + show.map(function (f) { return "<th>" + f + "</th>"; }).join("") + "</tr></thead><tbody>" +
      h.map(function (r, i) {
        var p = h[i + 1], ch = p ? r[1] - p[1] : null;
        return "<tr><td class='l'>" + esc(r[0]) + "</td><td>" + gw(r[1]) + "</td><td>" + (ch == null ? "<span class='mut'>–</span>" : "<span class='" + (ch >= 0 ? "up" : "dn") + "'>" + (ch >= 0 ? "+" : "") + (ch / 1000).toFixed(1) + " GW</span>") + "</td>" +
          show.map(function (f) { return "<td>" + gw(r[2 + fuels.indexOf(f)]) + "</td>"; }).join("") + "</tr>";
      }).join("") + "</tbody></table>";
  }

  function flowsHtml(doc) {
    var fuels = (doc.fuels || []).filter(function (f) { return (doc.added_12m || {})[f] || (doc.retiring_24m || {})[f] || (doc.planned_24m || {})[f]; });
    fuels.sort(function (a, b) { return ((doc.added_12m || {})[b] || 0) - ((doc.added_12m || {})[a] || 0); });
    var pl = sum(doc.planned_24m) > 0;
    return "<table class='em-t' data-em-flows='1'><thead><tr><th class='l'>Fuel</th><th>Started, last 12 months</th>" + (pl ? "<th>Being built or planned, next 24 months</th>" : "") + "<th>Planned to retire, next 24 months</th><th>Net</th></tr></thead><tbody>" +
      fuels.map(function (f) {
        var a = (doc.added_12m || {})[f] || 0, r = (doc.retiring_24m || {})[f] || 0;
        return "<tr><td class='l'><i class='dot' style='background:" + (doc.colors || {})[f] + "'></i>" + f + "</td><td>" + gw(a) + "</td>" + (pl ? "<td>" + gw((doc.planned_24m || {})[f]) + "</td>" : "") + "<td>" + gw(r) + "</td><td>" + "<span class='" + (a - r >= 0 ? "up" : "dn") + "'>" + (a - r >= 0 ? "+" : "") + ((a - r) / 1000).toFixed(1) + " GW</span></td></tr>";
      }).join("") + "</tbody></table>";
  }

  function statesHtml(doc) {
    var col = doc.colors || {};
    return "<table class='em-t' data-em-states='1'><thead><tr><th class='l'>State</th><th>Plants</th><th>Capacity</th><th class='l'>Fuel mix</th><th class='l'>Main fuel</th></tr></thead><tbody>" +
      (doc.states || []).map(function (r) {
        var bar = (doc.fuels || []).filter(function (f) { return r[3][f]; }).map(function (f) { return "<i style='width:" + r[3][f] + "%;background:" + col[f] + "' title='" + esc(f + " " + r[3][f] + "%") + "'></i>"; }).join("");
        return "<tr data-em-st='" + esc(r[0]) + "'><td class='l'>" + esc(r[0]) + "</td><td>" + n0(r[1]) + "</td><td>" + gw(r[2]) + "</td><td class='l'><span class='em-mix'>" + bar + "</span></td><td class='l'>" + esc(r[4]) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function topHtml(doc) {
    return "<table class='em-t' data-em-top='1'><thead><tr><th class='l'>Plant</th><th class='l'>State</th><th class='l'>Fuel</th><th>Capacity</th><th>Generators</th><th class='l'>First planned retirement</th></tr></thead><tbody>" +
      (doc.top || []).map(function (r) { return "<tr><td class='l'>" + esc(r[0]) + "</td><td class='l'>" + esc(r[1]) + "</td><td class='l'><i class='dot' style='background:" + (doc.colors || {})[r[2]] + "'></i>" + esc(r[2]) + "</td><td>" + n0(r[3]) + " MW</td><td>" + n0(r[4]) + "</td><td class='l'>" + (esc(r[5]) || "<span class='mut'>none planned</span>") + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }, doc = null, only = "";
    var tip = $("em-tip");
    d.addEventListener("mousemove", function (e) {
      var t = e.target && e.target.getAttribute && e.target.getAttribute("data-tip");
      if (!tip) return;
      if (!t) { tip.hidden = true; return; }
      tip.textContent = t; tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 300) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    function drawMap() { $("em-map").innerHTML = mapSvg(doc, only); $("em-keys").innerHTML = keysHtml(doc, only); d.body.setAttribute("data-em-fuel", only || "all"); }
    d.addEventListener("click", function (e) {
      var b = e.target && e.target.closest && e.target.closest("[data-em-fuel]");
      if (!b || !doc) return;
      only = b.getAttribute("data-em-fuel");
      drawMap();
    });
    win.fetch("/data/energy-map.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("energy map " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      var c = j.coverage || {};
      $("em-status").textContent = "EIA generator list for " + (j.period || "?") + " · " + n0(c.plants) + " plants, " + n0(c.mapped) + " on the map · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("em-read").textContent = j.read || "";
      $("em-tiles").innerHTML = tiles(j);
      drawMap();
      $("em-hist").innerHTML = historySvg(j, Math.max(600, Math.min(1500, $("em-hist").clientWidth || 1000)));
      $("em-years").innerHTML = yearsHtml(j);
      $("em-flows").innerHTML = flowsHtml(j);
      $("em-states").innerHTML = statesHtml(j);
      $("em-top").innerHTML = topHtml(j);
      d.body.setAttribute("data-em-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-em-ready", "error"); $("em-status").textContent = "Could not read the energy map (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, mapSvg: mapSvg, keysHtml: keysHtml, historySvg: historySvg, yearsHtml: yearsHtml, flowsHtml: flowsHtml, statesHtml: statesHtml, topHtml: topHtml };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHEnergyMap = api;
})(typeof window !== "undefined" ? window : globalThis);
