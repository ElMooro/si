/* jh-power-world.js 1.0.0 - World electricity and electric cars (power-world.html): electricity by country and fuel since 1985,
   demand growth, clean / coal / gas / wind and solar shares, carbon intensity; electric car share of new cars by country since 2005.
   Reads /data/power-world.json and /data/power-world/a/<area>.json from justhodl-power-world (Ember, CC BY 4.0). Bloomberg's
   BloombergNEF power and EV data for JustHodl, 2026-12-30. */
(function (root) {
  "use strict";
  var FUEL_COL = ["#5a6170", "#e76624", "#8a6d55", "#b36bff", "#4da3ff", "#22c3c3", "#ffd23f", "#9acd32", "#2fbf71"];
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function slug(a) { return String(a).toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, ""); }
  function f0(v) { return v == null || !isFinite(v) ? "–" : Math.round(v).toLocaleString("en-US"); }
  function f1(v, u) { return v == null || !isFinite(v) ? "–" : v.toFixed(1) + (u || ""); }
  function chg(v, u, good) {
    if (v == null || !isFinite(v)) return "<span class='mut'>–</span>";
    var cls = v === 0 ? "mut" : ((v > 0) === (good !== false) ? "up" : "dn");
    return "<span class='" + cls + "'>" + (v > 0 ? "+" : "") + v.toFixed(1) + (u || "") + "</span>";
  }
  function cars(v) { return v == null || !isFinite(v) ? "–" : v >= 1e6 ? (v / 1e6).toFixed(2) + "M" : v >= 1e3 ? (v / 1e3).toFixed(0) + "k" : String(Math.round(v)); }

  function tiles(doc) {
    var w = (doc.countries || [])[0] || [], e = (doc.ev || [])[0] || [], us = (doc.countries || []).filter(function (r) { return r[0] === "United States"; })[0] || [];
    var t = [["World electricity, 12 months to " + (w[3] || ""), f0(w[4]) + " <small>TWh</small>"], ["World demand on a year", chg(w[6], "%")],
      ["Clean share", f1(w[7], "%") + " <small>wind + solar " + f1(w[11], "%") + "</small>"], ["Coal share", f1(w[8], "%") + " <small>" + (w[13] == null ? "" : (w[13] > 0 ? "+" : "") + w[13].toFixed(1) + " pts") + "</small>"],
      ["US demand on a year", chg(us[6], "%")], ["Electric cars, share of new cars", f1(e[5], "%") + " <small>" + (e[6] == null ? "" : (e[6] > 0 ? "+" : "") + e[6].toFixed(1) + " pts") + "</small>"]];
    return t.map(function (x) { return "<div class='pw-tile'><div class='pw-k'>" + esc(x[0]) + "</div><div class='pw-v'>" + x[1] + "</div></div>"; }).join("");
  }

  function mixSvg(rows, fuels, w) {
    w = w || 1000;
    if (!rows || rows.length < 2) return "<p class='mut'>Too few years.</p>";
    var H = 280, L = 54, R = 10, T = 12, B = 26, n = rows.length, bw = (w - L - R) / n;
    var top = Math.max.apply(null, rows.map(function (r) { return r.slice(1).reduce(function (a, b) { return a + (b || 0); }, 0); })) * 1.06 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = "<svg class='pw-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='electricity by fuel'>";
    for (var g = 0; g <= 4; g++) { var gv = top * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + f0(gv) + "</text>"; }
    rows.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.1, acc = 0;
      r.slice(1).forEach(function (v, k) {
        if (!v) return;
        s += "<rect x='" + x.toFixed(1) + "' y='" + Y(acc + v).toFixed(1) + "' width='" + (bw * 0.8).toFixed(1) + "' height='" + Math.max(0.4, Y(acc) - Y(acc + v)).toFixed(1) + "' fill='" + FUEL_COL[k % FUEL_COL.length] + "' data-pw-y='" + r[0] + "' data-tip='" + esc(r[0] + ", " + (fuels[k] || "") + ": " + f0(v) + " TWh") + "'/>";
        acc += v;
      });
      if (i % Math.ceil(n / 14) === 0 || i === n - 1) s += "<text x='" + (x + bw * 0.4).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + r[0] + "</text>";
    });
    return s + "</svg><div class='pw-keys'>" + fuels.map(function (nm, k) { return "<span class='pw-key'><i style='background:" + FUEL_COL[k % FUEL_COL.length] + "'></i>" + esc(nm) + "</span>"; }).join("") + "</div>";
  }

  function yearsHtml(rows, attr) {
    // yearly rows: year, twh, demand, coal, gas, nuclear, hydro, wind, solar, clean, g/kWh, solar GW, wind GW, coal GW
    var out = [], prev = null;
    rows.forEach(function (r) { out.push([r, prev]); prev = r; });
    return "<table class='pw-t' " + attr + "><thead><tr><th class='l'>Year</th><th>TWh</th><th>Change on a year</th><th>Clean</th><th>Clean change</th><th>Coal</th><th>Coal change</th><th>Gas</th><th>Nuclear</th><th>Wind</th><th>Solar</th><th>gCO2/kWh</th><th>Solar GW</th><th>Wind GW</th></tr></thead><tbody>" +
      out.reverse().map(function (p) {
        var r = p[0], b = p[1] || [];
        return "<tr><td class='l'>" + r[0] + "</td><td>" + f0(r[1]) + "</td><td>" + chg(b[1] ? 100 * (r[1] / b[1] - 1) : null, "%") + "</td><td>" + f1(r[9], "%") + "</td><td>" + chg(b[9] != null && r[9] != null ? r[9] - b[9] : null, "") +
          "</td><td>" + f1(r[3], "%") + "</td><td>" + chg(b[3] != null && r[3] != null ? r[3] - b[3] : null, "", false) + "</td><td>" + f1(r[4], "%") + "</td><td>" + f1(r[5], "%") + "</td><td>" + f1(r[7], "%") + "</td><td>" + f1(r[8], "%") +
          "</td><td>" + f0(r[10]) + "</td><td>" + f1(r[11]) + "</td><td>" + f1(r[12]) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function countriesHtml(doc) {
    return "<table class='pw-t' data-pw-co='1'><thead><tr><th class='l'>Country</th><th class='l'>To</th><th>TWh, 12 months</th><th>Demand on a year</th><th>Clean</th><th>Coal</th><th>Coal change</th><th>Gas</th><th>Nuclear</th><th>Wind + solar</th><th>Wind + solar change</th><th>gCO2/kWh</th></tr></thead><tbody>" +
      (doc.countries || []).map(function (r) {
        return "<tr data-pw-a='" + esc(r[0]) + "'" + (r[0] === "World" ? " class='bench'" : "") + " style='cursor:pointer'><td class='l'><b>" + esc(r[0]) + "</b></td><td class='l mut'>" + esc(r[3]) + "</td><td>" + f0(r[4]) + "</td><td>" + chg(r[6], "%") +
          "</td><td>" + f1(r[7], "%") + "</td><td>" + f1(r[8], "%") + "</td><td>" + chg(r[13], " pts", false) + "</td><td>" + f1(r[9], "%") + "</td><td>" + f1(r[10], "%") + "</td><td>" + f1(r[11], "%") + "</td><td>" + chg(r[12], " pts") + "</td><td>" + f0(r[14]) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function lines(rows, series, w, H, unit, attr) {
    // rows [[label, v1, v2...]], series [[index, name, colour]]
    w = w || 1000; H = H || 240;
    var pts = rows.filter(function (r) { return series.some(function (s) { return r[s[0]] != null; }); });
    if (pts.length < 2) return "<p class='mut'>Too few months.</p>";
    var L = 46, R = 10, T = 10, B = 24, all = [];
    pts.forEach(function (r) { series.forEach(function (s) { if (r[s[0]] != null) all.push(r[s[0]]); }); });
    var hi = Math.max.apply(null, all), lo = Math.min(0, Math.min.apply(null, all)); if (hi === lo) hi = lo + 1;
    var X = function (i) { return L + (w - L - R) * i / (pts.length - 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='pw-svg' viewBox='0 0 " + w + " " + H + "' role='img' " + (attr || "") + ">";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(0) + unit + "</text>"; }
    var step = Math.ceil(pts.length / 10);
    pts.forEach(function (r, i) { if (i % step === 0) s += "<text x='" + X(i).toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle' class='ax'>" + esc(String(r[0]).slice(0, 4)) + "</text>"; });
    series.forEach(function (sr) {
      var d = "", pen = false;
      pts.forEach(function (r, i) { var v = r[sr[0]]; if (v == null) { pen = false; return; } d += (pen ? "L" : "M") + X(i).toFixed(1) + " " + Y(v).toFixed(1); pen = true; });
      s += "<path d='" + d + "' fill='none' stroke='" + sr[2] + "' stroke-width='1.6' data-pw-line='" + esc(sr[1]) + "'/>";
    });
    pts.forEach(function (r, i) {
      if (i % Math.max(1, Math.floor(pts.length / 120)) !== 0 && i !== pts.length - 1) return;
      s += "<rect x='" + (X(i) - 3).toFixed(1) + "' y='" + T + "' width='6' height='" + (H - T - B) + "' fill='transparent' data-tip='" + esc(r[0] + ": " + series.map(function (sr) { return sr[1] + " " + (r[sr[0]] == null ? "–" : r[sr[0]].toFixed(1) + unit); }).join(", ")) + "'/>";
    });
    return s + "</svg><div class='pw-keys'>" + series.map(function (sr) { return "<span class='pw-key'><i style='background:" + sr[2] + "'></i>" + esc(sr[1]) + "</span>"; }).join("") + "</div>";
  }

  function evHtml(doc) {
    return "<table class='pw-t' data-pw-ev='1'><thead><tr><th class='l'>Country</th><th class='l'>To</th><th>Electric, 12 months</th><th>Change on a year</th><th>Share of new cars</th><th>Share change</th><th>Latest month share</th><th>Battery-only part</th><th>All new cars, 12 months</th><th>Car market on a year</th><th>Electric cars on the road</th></tr></thead><tbody>" +
      (doc.ev || []).map(function (r) {
        return "<tr data-pw-e='" + esc(r[0]) + "'" + (r[0] === "World" ? " class='bench'" : "") + " style='cursor:pointer'><td class='l'><b>" + esc(r[0] === "World" ? "All tracked countries" : r[0]) + "</b></td><td class='l mut'>" + esc(r[2]) + "</td><td>" + cars(r[4]) + "</td><td>" + chg(r[7], "%") +
          "</td><td>" + f1(r[5], "%") + "</td><td>" + chg(r[6], " pts") + "</td><td>" + f1(r[3], "%") + "</td><td>" + f1(r[8], "%") + "</td><td>" + cars(r[9]) + "</td><td>" + chg(r[10], "%") + "</td><td>" + cars(r[11]) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }, body = d.body, cache = {};
    var tip = $("pw-tip");
    d.addEventListener("mousemove", function (e) {
      var t = e.target && e.target.getAttribute && e.target.getAttribute("data-tip");
      if (!tip) return;
      if (!t) { tip.hidden = true; return; }
      tip.textContent = t; tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    function area(name) {
      if (cache[name]) return Promise.resolve(cache[name]);
      return win.fetch("/data/power-world/a/" + slug(name) + ".json", { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); })
        .then(function (a) { cache[name] = a; return a; });
    }
    function showCountry(name) {
      body.setAttribute("data-pw-sel", "");
      $("pw-ct-h").innerHTML = esc(name) + " <span>loading…</span>";
      return area(name).then(function (a) {
        var m = a.monthly || [];
        $("pw-ct-h").innerHTML = esc(name) + " <span>share of electricity made, month by month" + (m.length ? " since " + esc(m[0][0]) : "") + "; years below with the change on a year</span>";
        $("pw-ct-svg").innerHTML = (m.length ? lines(m, [[3, "Clean", "#2fbf71"], [4, "Coal", "#5a6170"], [5, "Gas", "#e76624"], [6, "Wind + solar", "#ffd23f"]], 1000, 240, "%", "data-pw-ct='1' aria-label='country shares'") : "<p class='mut'>No monthly figures for this area; years below.</p>") +
          ((a.fuels_yearly || []).length > 1 ? mixSvg(a.fuels_yearly, a.fuels || []) : "");
        $("pw-ct-years").innerHTML = yearsHtml(a.yearly || [], "data-pw-ct-years='1'");
        body.setAttribute("data-pw-sel", name);
      }).catch(function (e) { $("pw-ct-h").innerHTML = esc(name) + " <span>could not be read (" + esc(e.message) + ")</span>"; });
    }
    function showCars(name, label) {
      return area(name).then(function (a) {
        var s = (a.ev || []).map(function (r) { return [r[0], r[2], r[3]]; });
        $("pw-ev-svg").innerHTML = "<p class='pw-note' style='margin:0'>" + esc(label) + ": electric share of new cars</p>" + lines(s, [[1, "Month", "#4da3ff"], [2, "12 months", "#2fbf71"]], 1000, 220, "%", "data-pw-evline='1' aria-label='electric car share'");
        body.setAttribute("data-pw-evsel", name);
      }).catch(function () { $("pw-ev-svg").innerHTML = "<p class='mut'>Months for " + esc(label) + " could not be read.</p>"; });
    }
    win.fetch("/data/power-world.json", { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }).then(function (doc) {
      $("pw-status").textContent = "Ember data as of " + String(doc.generated_at || "").slice(0, 16).replace("T", " ") + " UTC · " + (doc.coverage || {}).monthly_areas + " areas monthly, " + (doc.coverage || {}).yearly_areas + " yearly, " + (doc.coverage || {}).car_areas + " for cars";
      $("pw-read").textContent = doc.read || "";
      $("pw-tiles").innerHTML = tiles(doc);
      $("pw-mix").innerHTML = mixSvg(doc.world_fuels || [], doc.fuels || []);
      $("pw-wyears").innerHTML = yearsHtml(doc.world_yearly || [], "data-pw-wyears='1'");
      $("pw-co").innerHTML = countriesHtml(doc);
      $("pw-ev").innerHTML = evHtml(doc);
      var ew = (doc.ev_world || []).map(function (r) { return [r[0], r[2], r[3]]; });
      $("pw-ev-svg").innerHTML = "<p class='pw-note' style='margin:0'>All tracked countries: electric share of new cars</p>" + lines(ew, [[1, "Month", "#4da3ff"], [2, "12 months", "#2fbf71"]], 1000, 220, "%", "data-pw-evline='1' aria-label='electric car share'");
      $("pw-method").innerHTML = (doc.method || []).concat(doc.limitations || []).map(function (x) { return "<p style='margin:4px 0'>" + esc(x) + "</p>"; }).join("");
      d.addEventListener("click", function (e) {
        var tr = e.target.closest && e.target.closest("tr[data-pw-a]");
        if (tr) { showCountry(tr.getAttribute("data-pw-a")); var sec = $("s-country"); if (sec && sec.scrollIntoView) sec.scrollIntoView({ behavior: "smooth" }); return; }
        var te = e.target.closest && e.target.closest("tr[data-pw-e]");
        if (te) { var n = te.getAttribute("data-pw-e"); showCars(n, n === "World" ? "All tracked countries" : n); }
      });
      body.setAttribute("data-pw-ready", "1");
      showCountry("United States");
    }).catch(function (e) { $("pw-status").textContent = "Could not read the data (" + e.message + ")."; body.setAttribute("data-pw-ready", "error"); });
  }

  var api = { mount: mount, tiles: tiles, mixSvg: mixSvg, yearsHtml: yearsHtml, countriesHtml: countriesHtml, evHtml: evHtml, lines: lines, slug: slug };
  root.JHPowerWorld = api;
  if (typeof module === "object" && module.exports) module.exports = api;
})(typeof window !== "undefined" ? window : this);
