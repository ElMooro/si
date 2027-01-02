/* jh-weather.js 1.0.0 - Weather page (weather.html): US heating and cooling demand against normal from NOAA's weighted degree
   days, the lower 48 first, nine regions, the winter so far against every winter since 1996, months since 1996 with the change on a
   year, the next week's forecast, and how cold winter months went with the natural gas price. Reads /data/weather-book.json from
   justhodl-weather-book. Bloomberg WETR for JustHodl, 2026-12-30. */
(function (root) {
  "use strict";
  var KIND = { gas: "Gas heating days", hdd: "Heating days", cdd: "Cooling days" };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function n0(v) { return v == null || !isFinite(v) ? "–" : Math.round(v).toLocaleString("en-US"); }
  function sg(v, u) { if (v == null || !isFinite(v)) return "<span class='mut'>–</span>"; return "<span class='" + (v >= 0 ? "cold" : "warm") + "'>" + (v >= 0 ? "+" : "") + v.toFixed(1) + (u || "%") + "</span>"; }
  function sgc(v) { if (v == null || !isFinite(v)) return "<span class='mut'>–</span>"; return "<span class='" + (v >= 0 ? "hot" : "warm") + "'>" + (v >= 0 ? "+" : "") + v.toFixed(1) + "%</span>"; }

  function boardHtml(doc, kind) {
    var col = kind === "cdd" ? sgc : sg;
    var h = "<table class='wx-t' data-wx-board='" + kind + "'><thead><tr><th class='l'>Region</th><th>Last 7 days</th><th>Against normal</th><th>Against a year ago</th><th>Last 30 days</th>" +
      "<th>Season so far</th><th>Against normal</th><th>Next days (forecast)</th></tr></thead><tbody>";
    (doc.regions || []).forEach(function (r) {
      var k = r[kind];
      if (!k) return;
      var w = k.week || {}, m = k.month || {}, s = k.season || {}, f = k.next;
      h += "<tr" + (r.r === "CONUS" ? " class='bench'" : "") + " data-wx-r='" + esc(r.r) + "'><th class='l'>" + esc(r.n) + "</th><td>" + n0(w.actual) + "</td><td>" + col(w.vs_normal) + "</td><td>" + col(w.vs_last_year) +
        "</td><td>" + col(m.vs_normal) + "</td><td>" + n0(s.actual) + "</td><td>" + col(s.vs_normal) + "</td><td>" + (f ? n0(f.forecast) + " " + col(f.vs_normal) : "<span class='mut'>–</span>") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  /* the last 120 days: actual bars against the normal line */
  function dailySvg(k, kind, w) {
    w = w || 900;
    var rows = (k && k.daily) || [];
    if (rows.length < 10) return "<p class='mut'>Too few days.</p>";
    var H = 230, L = 40, R = 10, T = 12, B = 26, n = rows.length, bw = (w - L - R) / n;
    var top = Math.max.apply(null, rows.map(function (r) { return Math.max(r[1] || 0, r[2] || 0); })) * 1.1 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = "<svg class='wx-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='daily degree days against normal'>";
    for (var g = 0; g <= 4; g++) { var gv = top * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + Math.round(gv) + "</text>"; }
    var line = [];
    rows.forEach(function (r, i) {
      var x = L + i * bw;
      if (r[1] != null) {
        var above = r[2] != null && r[1] > r[2];
        s += "<rect x='" + x.toFixed(1) + "' y='" + Y(r[1]).toFixed(1) + "' width='" + Math.max(1, bw * 0.8).toFixed(1) + "' height='" + (H - B - Y(r[1])).toFixed(1) + "' fill='" + (kind === "cdd" ? (above ? "#ff5c6c" : "#d28e05") : (above ? "#4da3ff" : "#7f8cff")) +
          "' opacity='0.85' data-wx-day='" + r[0] + "' data-tip='" + esc(r[0] + ": " + r[1] + (r[2] != null ? " against a normal of " + r[2] : "")) + "'/>";
      }
      if (r[2] != null) line.push((x + bw * 0.4).toFixed(1) + "," + Y(r[2]).toFixed(1));
      if (r[0].slice(8) === "01") s += "<text x='" + x.toFixed(1) + "' y='" + (H - 8) + "' class='ax'>" + r[0].slice(0, 7) + "</text>";
    });
    if (line.length > 1) s += "<polyline points='" + line.join(" ") + "' fill='none' stroke='#e8ebf1' stroke-width='1.5' stroke-dasharray='4 3' data-wx-normal='1'/>";
    return s + "</svg>";
  }

  /* every winter since 1996 against its normal, this one last */
  function wintersSvg(k, w) {
    w = w || 900;
    var rows = (k && k.winters) || [];
    if (rows.length < 3) return "<p class='mut'>Too few winters.</p>";
    var H = 220, L = 40, R = 10, T = 12, B = 26, n = rows.length, bw = (w - L - R) / n, mid = T + (H - T - B) / 2;
    var span = Math.max.apply(null, rows.map(function (r) { return Math.abs(r[3] || 0); })) * 1.15 || 10;
    var Y = function (v) { return mid - (H - T - B) / 2 * v / span; };
    var s = "<svg class='wx-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='winters against normal'>";
    [-span, 0, span].forEach(function (g) { s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(g).toFixed(1) + "' y2='" + Y(g).toFixed(1) + "' stroke='" + (g ? "#1f232c" : "#3a404c") + "'/><text x='" + (L - 5) + "' y='" + (Y(g) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + (g > 0 ? "+" : "") + Math.round(g) + "%</text>"; });
    rows.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.15, bwi = bw * 0.7, v = r[3] || 0, y = Math.min(Y(v), mid), hh = Math.abs(Y(v) - mid);
      s += "<rect x='" + x.toFixed(1) + "' y='" + y.toFixed(1) + "' width='" + bwi.toFixed(1) + "' height='" + Math.max(1, hh).toFixed(1) + "' fill='" + (r[4] ? "#e76624" : (v >= 0 ? "#4da3ff" : "#d28e05")) +
        "' data-wx-winter='" + esc(r[0]) + "' data-tip='" + esc(r[0] + ": " + n0(r[1]) + " gas heating days, " + (v >= 0 ? "+" : "") + v.toFixed(1) + "% against normal" + (r[4] ? " (so far, to " + r[4] + ")" : "")) + "'/>";
      if (i % Math.ceil(n / 10) === 0 || i === n - 1) s += "<text x='" + (x + bwi / 2).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + esc(r[0].slice(2)) + "</text>";
    });
    return s + "</svg>";
  }

  function monthsHtml(k, kind) {
    var rows = ((k && k.months) || []).slice(-36).reverse();
    var col = kind === "cdd" ? sgc : sg;
    return "<table class='wx-t' data-wx-months='" + kind + "'><thead><tr><th class='l'>Month</th><th>" + esc(KIND[kind]) + "</th><th>Normal</th><th>Against normal</th><th>Against a year before</th></tr></thead><tbody>" +
      rows.map(function (r) { return "<tr><td class='l'>" + esc(r[0]) + "</td><td>" + n0(r[1]) + "</td><td>" + n0(r[2]) + "</td><td>" + col(r[3]) + "</td><td>" + col(r[4]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function readLine(doc) {
    var us = (doc.regions || [])[0] || {}, g = us.gas || {}, c = us.cdd || {}, link = doc.gas_price_link;
    var s = "";
    if (g.week) s += "Across the lower 48, the last 7 days had " + n0(g.week.actual) + " gas heating days, " + Math.abs(g.week.vs_normal || 0).toFixed(1) + "% " + ((g.week.vs_normal || 0) >= 0 ? "colder" : "warmer") + " than normal. ";
    if (g.season) s += "Since July 1 the winter runs " + Math.abs(g.season.vs_normal || 0).toFixed(1) + "% " + ((g.season.vs_normal || 0) >= 0 ? "colder" : "warmer") + " than normal and " + Math.abs(g.season.vs_last_year || 0).toFixed(1) + "% " + ((g.season.vs_last_year || 0) >= 0 ? "colder" : "warmer") + " than last year. ";
    if (g.next) s += "NOAA's forecast for " + g.next.from + " to " + g.next.to + " is " + Math.abs(g.next.vs_normal || 0).toFixed(1) + "% " + ((g.next.vs_normal || 0) >= 0 ? "colder" : "warmer") + " than normal. ";
    if (link && link.cold_n) s += "Since 1997, winter months 10% or more colder than normal saw the Henry Hub gas price rise " + link.cold_up + "% of the time (" + (link.cold_avg >= 0 ? "+" : "") + link.cold_avg + "% on average), against " + link.all_up + "% for all winter months.";
    return s;
  }

  function linkHtml(link) {
    if (!link) return "<p class='mut'>Not enough months with a gas price yet.</p>";
    return "<table class='wx-t' data-wx-link='1'><thead><tr><th class='l'>Winter months since 1997 (November to March)</th><th>Months</th><th>Gas price rose that month</th><th>Average change</th></tr></thead><tbody>" +
      "<tr><th class='l'>10% or more colder than normal</th><td>" + link.cold_n + "</td><td>" + link.cold_up + "%</td><td>" + sg(link.cold_avg) + "</td></tr>" +
      "<tr><th class='l'>10% or more warmer than normal</th><td>" + link.warm_n + "</td><td>" + link.warm_up + "%</td><td>" + sg(link.warm_avg) + "</td></tr>" +
      "<tr class='tot'><th class='l'>All winter months</th><td>" + link.n + "</td><td>" + link.all_up + "%</td><td>" + sg(link.all_avg) + "</td></tr></tbody></table>" +
      "<p class='wx-note'>Correlation of how cold the month was with that month's price change: " + (link.corr == null ? "–" : link.corr.toFixed(2)) + ". This happens in the same month, so it describes the link; it isn't a forecast.</p>";
  }

  function mount(win) {
    win = win || root;
    var d = win.document, $ = function (id) { return d.getElementById(id); }, doc = null, kind = "gas";
    function draw() {
      var us = (doc.regions || [])[0] || {}, k = us[kind] || {}, wd = Math.max(360, Math.min(1100, $("wx-daily").clientWidth || 900));
      $("wx-board").innerHTML = boardHtml(doc, kind);
      $("wx-daily").innerHTML = dailySvg(k, kind, wd);
      $("wx-months").innerHTML = monthsHtml(k, kind);
      $("wx-winters").innerHTML = kind === "cdd" ? "<p class='mut'>Winters apply to heating days; pick gas or heating days to see them.</p>" : wintersSvg(us[kind] || {}, wd);
      d.body.setAttribute("data-wx-kind", kind);
      Array.prototype.forEach.call(d.querySelectorAll("[data-wx-pick]"), function (b) { b.classList.toggle("on", b.getAttribute("data-wx-pick") === kind); });
    }
    Array.prototype.forEach.call(d.querySelectorAll("[data-wx-pick]"), function (b) { b.addEventListener("click", function () { kind = b.getAttribute("data-wx-pick"); if (doc) draw(); }); });
    var tip = $("wx-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 280) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/weather-book.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("weather " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      var us = (j.regions || [])[0] || {};
      $("wx-status").textContent = "NOAA days to " + ((us.gas || {}).last || "?") + " · " + (j.forecast_read ? "with NOAA's forecast" : "forecast not read today") + " · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("wx-read").textContent = readLine(j);
      $("wx-link").innerHTML = linkHtml(j.gas_price_link);
      draw();
      d.body.setAttribute("data-wx-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-wx-ready", "error"); $("wx-status").textContent = "Could not read the weather (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, boardHtml: boardHtml, dailySvg: dailySvg, wintersSvg: wintersSvg, monthsHtml: monthsHtml, readLine: readLine, linkHtml: linkHtml };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHWeather = api;
})(typeof window !== "undefined" ? window : globalThis);
