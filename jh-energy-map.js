/* jh-energy-map.js 1.2.0 - Energy map page (energy-map.html): every US power plant of 2 MW or more on a map of the lower 48, colored
   by fuel and sized by capacity, with capacity by fuel since 2008 and its change on a year, what started in the last year, what is
   planned to retire, by state and the largest plants; 1.1.0 adds every oil refinery (EIA-820, each January since 1994); 1.2.0 gas export plants, pipelines between states and LNG exports. Reads /data/energy-map.json from justhodl-energy-map (EIA-860M). Bloomberg BMAP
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

  var REF = "#ff6b3d", GAS = "#22d3ee";
  function bcf(v) { return v == null || !isFinite(v) ? "–" : v.toFixed(1) + " Bcf/d"; }
  function mbd(v) { return v == null || !isFinite(v) ? "–" : (v / 1e6).toFixed(2) + " mb/d"; }
  function kbd(v) { return v == null || !isFinite(v) ? "–" : n0(v / 1000) + "k b/d"; }

  function mapSvg(doc, only, layer) {
    var o = doc.outline || {}, W = o.w || 960, H = o.h || 600, col = doc.colors || {};
    var s = "<svg class='em-map' viewBox='0 0 " + W + " " + H + "' role='img' aria-label='" + (layer === "ref" ? "US oil refineries" : "US power plants") + "'>";
    Object.keys(o.paths || {}).forEach(function (st) { s += "<path d='" + o.paths[st] + "' fill='#0e1117' stroke='#2a2f3a' stroke-width='0.8' data-em-state='" + esc(st) + "'/>"; });
    if (layer === "gas") {
      var g = doc.gas || {}, lt = Math.max.apply(null, (g.pipe_links || []).map(function (l) { return l[4]; }).concat([1]));
      (g.pipe_links || []).forEach(function (l) {
        s += "<line x1='" + l[0] + "' y1='" + l[1] + "' x2='" + l[2] + "' y2='" + l[3] + "' stroke='#4da3ff' stroke-opacity='0.55' stroke-linecap='round' stroke-width='" + Math.max(0.6, 7 * l[4] / lt).toFixed(1) + "' data-em-l='" + esc(l[5] + "-" + l[6]) + "' data-tip='" + esc(l[5] + " to " + l[6] + ": " + n0(l[4]) + " million cubic feet a day of pipeline capacity") + "'/>";
      });
      (g.points || []).forEach(function (p) {
        var r = Math.max(3, Math.min(18, Math.sqrt(p[2]) * 9));
        s += "<circle cx='" + p[0] + "' cy='" + p[1] + "' r='" + r.toFixed(1) + "' fill='" + (p[5] ? GAS : "none") + "' fill-opacity='0.8' stroke='" + GAS + "' stroke-width='1.4' data-em-g='" + esc(p[3]) +
          "' data-tip='" + esc(p[3] + " (" + p[4] + "): " + bcf(p[5]) + " exporting" + (p[6] ? ", " + bcf(p[6]) + " being built" : "")) + "'/>";
      });
      return s + "</svg>";
    }
    if (layer === "ref") {
      ((doc.refineries || {}).points || []).forEach(function (p) {
        var r = Math.max(2, Math.min(16, Math.sqrt(p[2]) * 0.022));
        s += "<circle cx='" + p[0] + "' cy='" + p[1] + "' r='" + r.toFixed(1) + "' fill='" + REF + "' fill-opacity='0.75' stroke='#000' stroke-width='0.4' data-em-r='" + esc(p[4]) +
          "' data-tip='" + esc(p[3] + (p[6] ? " (" + p[6] + ")" : "") + ", " + p[4] + ", " + p[5] + ": " + kbd(p[2]) + " of crude") + "'/>";
      });
      return s + "</svg>";
    }
    (doc.points || []).forEach(function (p) {
      if (only && p[3] !== only) return;
      var r = Math.max(1.2, Math.min(14, Math.sqrt(p[2]) * 0.28));
      s += "<circle cx='" + p[0] + "' cy='" + p[1] + "' r='" + r.toFixed(1) + "' fill='" + (col[p[3]] || "#8a91a0") + "' fill-opacity='0.72' stroke='#000' stroke-width='0.3' data-em-p='" + esc(p[6]) +
        "' data-tip='" + esc(p[4] + " (" + p[5] + "): " + n0(p[2]) + " MW, " + p[3]) + "'/>";
    });
    return s + "</svg>";
  }

  function keysHtml(doc, only, layer) {
    var bf = doc.by_fuel || {}, rf = doc.refineries;
    var gs = doc.gas;
    var lay = rf || gs ? "<button class='em-btn" + (layer === "ref" || layer === "gas" ? "" : " on") + "' data-em-layer='power'>Power plants</button>" +
      (rf ? "<button class='em-btn" + (layer === "ref" ? " on" : "") + "' data-em-layer='ref'><i style='background:" + REF + "'></i>Oil refineries " + mbd(rf.total_bpd) + "</button>" : "") +
      (gs ? "<button class='em-btn" + (layer === "gas" ? " on" : "") + "' data-em-layer='gas'><i style='background:" + GAS + "'></i>Gas exports and pipelines " + bcf(gs.operating_bcfd) + "</button>" : "") + "<span class='em-sep'></span>" : "";
    if (layer === "ref" || layer === "gas") return lay;
    return lay + "<button class='em-btn" + (only ? "" : " on") + "' data-em-fuel=''>All</button>" + (doc.fuels || []).filter(function (f) { return bf[f]; }).map(function (f) {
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

  /* refineries: tiles, crude capacity each January since 1994, owners, every refinery, what closed */
  function refTiles(rf) {
    var h = rf.history || [], last = h[h.length - 1] || [], first = h[0] || [];
    var t = [["Oil refineries, January " + rf.year, n0(rf.count)], ["Crude they can run", mbd(rf.total_bpd)],
      ["Change on the year before", last[4] == null ? "–" : "<span class='" + (last[4] >= 0 ? "up" : "dn") + "'>" + (last[4] >= 0 ? "+" : "") + kbd(last[4]) + "</span>"],
      ["Refineries in " + (first[0] || "?"), n0(first[1])]];
    if (rf.idle_bpd) t.push(["Idle", kbd(rf.idle_bpd)]);
    return t.map(function (x) { return "<div class='em-tile'><div class='em-k'>" + esc(x[0]) + "</div><div class='em-v'>" + x[1] + "</div></div>"; }).join("");
  }

  function refHistSvg(rf, w) {
    w = w || 1000;
    var h = rf.history || [];
    if (h.length < 3) return "<p class='mut'>Too few years.</p>";
    var H = 240, L = 50, R = 46, T = 12, B = 26, n = h.length, bw = (w - L - R) / n;
    var top = Math.max.apply(null, h.map(function (r) { return r[2]; })) * 1.08 || 1, ct = Math.max.apply(null, h.map(function (r) { return r[1]; })) * 1.1 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); }, Yc = function (v) { return T + (H - T - B) * (1 - v / ct); };
    var s = "<svg class='em-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='refinery capacity by year'>";
    for (var g = 0; g <= 4; g++) { var gv = top * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + (gv / 1e6).toFixed(1) + "</text><text x='" + (w - R + 5) + "' y='" + (Yc(ct * g / 4) + 4).toFixed(1) + "' class='ax'>" + Math.round(ct * g / 4) + "</text>"; }
    var line = [];
    h.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.14;
      s += "<rect x='" + x.toFixed(1) + "' y='" + Y(r[2]).toFixed(1) + "' width='" + (bw * 0.72).toFixed(1) + "' height='" + Math.max(0.5, Y(0) - Y(r[2])).toFixed(1) + "' fill='" + REF + "' fill-opacity='0.8' data-em-ry='" + r[0] + "' data-tip='" + esc("January " + r[0] + ": " + mbd(r[2]) + ", " + r[1] + " refineries" + (r[4] == null ? "" : ", " + (r[4] >= 0 ? "+" : "") + kbd(r[4]) + " on the year")) + "'/>";
      line.push((x + bw * 0.36).toFixed(1) + "," + Yc(r[1]).toFixed(1));
      if (i % 2 === 0 || i === n - 1) s += "<text x='" + (x + bw * 0.36).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + r[0] + "</text>";
    });
    s += "<polyline points='" + line.join(" ") + "' fill='none' stroke='#e8eaf0' stroke-width='1.6'/>";
    return s + "</svg><div class='em-keys'><span class='em-key'><i style='background:" + REF + "'></i>crude capacity, million barrels a day (left)</span><span class='em-key'><i style='background:#e8eaf0'></i>number of refineries (right)</span></div>";
  }

  function refYearsHtml(rf) {
    var h = (rf.history || []).slice().reverse();
    return "<table class='em-t' data-em-ryears='1'><thead><tr><th class='l'>January</th><th>Refineries</th><th>Crude capacity</th><th>Change on a year</th><th>Operating</th></tr></thead><tbody>" +
      h.map(function (r) { return "<tr><td class='l'>" + r[0] + "</td><td>" + n0(r[1]) + "</td><td>" + mbd(r[2]) + "</td><td>" + (r[4] == null ? "<span class='mut'>–</span>" : "<span class='" + (r[4] >= 0 ? "up" : "dn") + "'>" + (r[4] >= 0 ? "+" : "") + kbd(r[4]) + "</span>") + "</td><td>" + mbd(r[3]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function refCompaniesHtml(rf) {
    var tot = rf.total_bpd || 1;
    return "<table class='em-t' data-em-rco='1'><thead><tr><th class='l'>Owner</th><th class='l'>S&amp;P 500</th><th>Refineries</th><th>Crude capacity</th><th>Share of US</th></tr></thead><tbody>" +
      (rf.by_company || []).map(function (r) { return "<tr" + (r[1] ? " class='bench'" : "") + "><td class='l'>" + esc(r[0]) + "</td><td class='l'>" + (r[1] ? esc(r[1]) : "<span class='mut'>–</span>") + "</td><td>" + n0(r[2]) + "</td><td>" + kbd(r[3]) + "</td><td>" + (100 * r[3] / tot).toFixed(1) + "%</td></tr>"; }).join("") + "</tbody></table>";
  }

  function refListHtml(rf) {
    return "<table class='em-t' data-em-rlist='1'><thead><tr><th class='l'>Refinery</th><th class='l'>State</th><th class='l'>Owner</th><th>Crude capacity</th><th>Idle</th></tr></thead><tbody>" +
      (rf.list || []).map(function (r) { return "<tr><td class='l'>" + esc(r[2]) + "</td><td class='l'>" + esc(r[3]) + "</td><td class='l'>" + esc(r[0]) + (r[1] ? " <span class='mut'>" + esc(r[1]) + "</span>" : "") + "</td><td>" + kbd(r[5]) + "</td><td>" + (r[7] ? kbd(r[7]) : "<span class='mut'>–</span>") + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function refChangesHtml(rf) {
    var c = rf.changes || {}, rows = [];
    (c.closed || []).forEach(function (r) { rows.push(["Closed", r[2], r[1], r[0], -r[3]]); });
    (c.opened || []).forEach(function (r) { rows.push(["New", r[2], r[1], r[0], r[3]]); });
    (c.changed || []).forEach(function (r) { rows.push([r[4] >= 0 ? "Bigger" : "Smaller", r[2], r[1], r[0], r[4]]); });
    if (!rows.length) return "<p class='mut'>No refinery closed, opened or changed by 15,000 barrels a day since January " + (rf.year - 1) + ".</p>";
    return "<table class='em-t' data-em-rch='1'><thead><tr><th class='l'>What</th><th class='l'>Refinery</th><th class='l'>State</th><th class='l'>Owner</th><th>Crude capacity change</th></tr></thead><tbody>" +
      rows.map(function (r) { return "<tr><td class='l'>" + r[0] + "</td><td class='l'>" + esc(String(r[1]).replace(/\w\S*/g, function (w) { return w.charAt(0) + w.slice(1).toLowerCase(); })) + "</td><td class='l'>" + esc(r[2]) + "</td><td class='l'>" + esc(r[3]) + "</td><td><span class='" + (r[4] >= 0 ? "up" : "dn") + "'>" + (r[4] >= 0 ? "+" : "") + kbd(r[4]) + "</span></td></tr>"; }).join("") + "</tbody></table>";
  }

  /* gas: export plants, export capacity by year, exports by month and country, pipelines between states */
  function gasTiles(g) {
    var m = g.exports_months || [], a = 0, b = 0;
    m.slice(-12).forEach(function (x) { a += x[1]; }); m.slice(-24, -12).forEach(function (x) { b += x[1]; });
    var py = (g.pipe_years || [])[(g.pipe_years || []).length - 1] || [];
    var t = [["LNG export capacity", bcf(g.operating_bcfd)], ["Being built", bcf(g.building_bcfd)],
      ["LNG exports, last 12 months", m.length >= 12 ? n0(a) + " Bcf" + (b ? " <small class='" + (a >= b ? "up" : "dn") + "'>" + (a >= b ? "+" : "") + (100 * (a / b - 1)).toFixed(0) + "%</small>" : "") : "–"],
      ["Pipeline capacity across state lines, " + (py[0] || "?"), py[1] ? (py[1] / 1000).toFixed(0) + " Bcf/d" : "–"]];
    return t.map(function (x) { return "<div class='em-tile'><div class='em-k'>" + esc(x[0]) + "</div><div class='em-v'>" + x[1] + "</div></div>"; }).join("");
  }

  function gasCapSvg(g, w) {
    w = w || 1000;
    var h = g.capacity_years || [];
    if (h.length < 2) return "";
    var H = 220, L = 40, R = 10, T = 12, B = 26, bw = (w - L - R) / h.length;
    var top = Math.max.apply(null, h.map(function (r) { return r[1] + r[3]; })) * 1.1 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = "<svg class='em-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='LNG export capacity by year'>";
    for (var q = 0; q <= 4; q++) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(top * q / 4).toFixed(1) + "' y2='" + Y(top * q / 4).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(top * q / 4) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + (top * q / 4).toFixed(0) + "</text>";
    h.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.15;
      s += "<rect x='" + x.toFixed(1) + "' y='" + Y(r[1]).toFixed(1) + "' width='" + (bw * 0.7).toFixed(1) + "' height='" + Math.max(0, Y(0) - Y(r[1])).toFixed(1) + "' fill='" + GAS + "' data-em-gy='" + r[0] + "' data-tip='" + esc(r[0] + ": " + bcf(r[1]) + " exporting at year end" + (r[2] ? ", " + bcf(r[2]) + " started that year" : "") + (r[3] ? ", " + bcf(r[3]) + " due from plants being built" : "")) + "'/>";
      if (r[3]) s += "<rect x='" + x.toFixed(1) + "' y='" + Y(r[1] + r[3]).toFixed(1) + "' width='" + (bw * 0.7).toFixed(1) + "' height='" + Math.max(0, Y(r[1]) - Y(r[1] + r[3])).toFixed(1) + "' fill='none' stroke='" + GAS + "' stroke-dasharray='3,2'/>";
      s += "<text x='" + (x + bw * 0.35).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + r[0] + "</text>";
    });
    return s + "</svg><div class='em-keys'><span class='em-key'><i style='background:" + GAS + "'></i>exporting at year end, billion cubic feet a day</span><span class='em-key'><i style='border:1px dashed " + GAS + "'></i>due from plants being built</span></div>";
  }

  function gasExportsSvg(g, w) {
    w = w || 1000;
    var m = g.exports_months || [];
    if (m.length < 3) return "<p class='mut'>EIA's export figures are not read yet.</p>";
    var H = 180, L = 40, R = 10, T = 10, B = 24, bw = (w - L - R) / m.length;
    var top = Math.max.apply(null, m.map(function (r) { return r[1]; })) * 1.1 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = "<svg class='em-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='LNG exports a month'>";
    m.forEach(function (r, i) {
      s += "<rect x='" + (L + i * bw).toFixed(1) + "' y='" + Y(r[1]).toFixed(1) + "' width='" + Math.max(1, bw * 0.8).toFixed(1) + "' height='" + Math.max(0, Y(0) - Y(r[1])).toFixed(1) + "' fill='" + GAS + "' data-em-gm='" + r[0] + "' data-tip='" + esc(r[0] + ": " + n0(r[1]) + " billion cubic feet exported") + "'/>";
      if (r[0].slice(5) === "01") s += "<text x='" + (L + i * bw).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + r[0].slice(0, 4) + "</text>";
    });
    return s + "</svg>";
  }

  function gasPlantsHtml(g) {
    return "<table class='em-t' data-em-gp='1'><thead><tr><th class='l'>Export plant</th><th class='l'>State</th><th>Exporting</th><th>Being built</th><th>Trains</th><th class='l'>First train</th></tr></thead><tbody>" +
      (g.plants || []).map(function (p) { return "<tr><td class='l'>" + esc(p.project) + "</td><td class='l'>" + esc(p.state) + "</td><td>" + bcf(p.operating_bcfd) + "</td><td>" + (p.building_bcfd ? bcf(p.building_bcfd) : "<span class='mut'>–</span>") + "</td><td>" + n0(p.trains) + "</td><td class='l'>" + esc(p.first || "") + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function gasCountriesHtml(g) {
    var c = g.exports_countries || [], top = c.length ? c[0][1] : 1;
    if (!c.length) return "";
    return "<table class='em-t' data-em-gc='1'><thead><tr><th class='l'>Where US LNG went, last 12 months</th><th>Billion cubic feet</th><th class='l'></th></tr></thead><tbody>" +
      c.map(function (r) { return "<tr><td class='l'>" + esc(r[0]) + "</td><td>" + n0(r[1]) + "</td><td class='l'><span style='display:inline-block;height:9px;border-radius:2px;background:" + GAS + ";width:" + Math.round(200 * r[1] / top) + "px'></span></td></tr>"; }).join("") + "</tbody></table>";
  }

  function gasPipesHtml(g) {
    var h = (g.pipe_years || []).slice().reverse();
    return "<table class='em-t' data-em-gpy='1'><thead><tr><th class='l'>Year</th><th>Capacity between states</th><th>Change on a year</th><th>State pairs</th></tr></thead><tbody>" +
      h.map(function (r) { return "<tr><td class='l'>" + r[0] + "</td><td>" + n0(r[1]) + " MMcf/d</td><td>" + (r[3] == null ? "<span class='mut'>–</span>" : "<span class='" + (r[3] >= 0 ? "up" : "dn") + "'>" + (r[3] >= 0 ? "+" : "") + n0(r[3]) + "</span>") + "</td><td>" + n0(r[2]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function gasFlowsHtml(g) {
    return "<table class='em-t' data-em-gf='1'><thead><tr><th class='l'>State</th><th>Pipeline capacity in</th><th>Out</th><th>Net</th></tr></thead><tbody>" +
      (g.state_flows || []).map(function (r) { return "<tr><td class='l'>" + esc(r[0]) + "</td><td>" + n0(r[1]) + "</td><td>" + n0(r[2]) + "</td><td><span class='" + (r[3] >= 0 ? "up" : "dn") + "'>" + (r[3] >= 0 ? "+" : "") + n0(r[3]) + "</span></td></tr>"; }).join("") + "</tbody></table>";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }, doc = null, only = "", layer = "power";
    var tip = $("em-tip");
    d.addEventListener("mousemove", function (e) {
      var t = e.target && e.target.getAttribute && e.target.getAttribute("data-tip");
      if (!tip) return;
      if (!t) { tip.hidden = true; return; }
      tip.textContent = t; tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 300) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    function drawMap() { $("em-map").innerHTML = mapSvg(doc, only, layer); $("em-keys").innerHTML = keysHtml(doc, only, layer); d.body.setAttribute("data-em-fuel", only || "all"); d.body.setAttribute("data-em-view", layer); }
    d.addEventListener("click", function (e) {
      var l = e.target && e.target.closest && e.target.closest("button[data-em-layer]");
      if (l && doc) { layer = l.getAttribute("data-em-layer"); only = ""; drawMap(); return; }
      var b = e.target && e.target.closest && e.target.closest("button[data-em-fuel]");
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
      var gs = j.gas;
      if (gs && (gs.plants || []).length) {
        $("s-gas").hidden = false;
        $("em-gas-read").textContent = gs.read || "";
        $("em-gas-tiles").innerHTML = gasTiles(gs);
        $("em-gas-cap").innerHTML = gasCapSvg(gs, Math.max(600, Math.min(1500, $("em-gas-cap").clientWidth || 1000)));
        $("em-gas-plants").innerHTML = gasPlantsHtml(gs);
        $("em-gas-exp").innerHTML = gasExportsSvg(gs, Math.max(600, Math.min(1500, $("em-gas-exp").clientWidth || 1000)));
        $("em-gas-ctry").innerHTML = gasCountriesHtml(gs);
        $("em-gas-pipes").innerHTML = gasPipesHtml(gs);
        $("em-gas-flows").innerHTML = gasFlowsHtml(gs);
      }
      var rf = j.refineries;
      if (rf && rf.count) {
        $("s-ref").hidden = false;
        $("em-ref-read").textContent = rf.read || "";
        $("em-ref-tiles").innerHTML = refTiles(rf);
        $("em-ref-hist").innerHTML = refHistSvg(rf, Math.max(600, Math.min(1500, $("em-ref-hist").clientWidth || 1000)));
        $("em-ref-years").innerHTML = refYearsHtml(rf);
        $("em-ref-co").innerHTML = refCompaniesHtml(rf);
        $("em-ref-ch").innerHTML = refChangesHtml(rf);
        $("em-ref-list").innerHTML = refListHtml(rf);
      }
      d.body.setAttribute("data-em-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-em-ready", "error"); $("em-status").textContent = "Could not read the energy map (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, mapSvg: mapSvg, keysHtml: keysHtml, historySvg: historySvg, yearsHtml: yearsHtml, flowsHtml: flowsHtml, statesHtml: statesHtml, topHtml: topHtml,
    gasTiles: gasTiles, gasCapSvg: gasCapSvg, gasExportsSvg: gasExportsSvg, gasPlantsHtml: gasPlantsHtml, gasCountriesHtml: gasCountriesHtml, gasPipesHtml: gasPipesHtml, gasFlowsHtml: gasFlowsHtml,
    refTiles: refTiles, refHistSvg: refHistSvg, refYearsHtml: refYearsHtml, refCompaniesHtml: refCompaniesHtml, refListHtml: refListHtml, refChangesHtml: refChangesHtml };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHEnergyMap = api;
})(typeof window !== "undefined" ? window : globalThis);
