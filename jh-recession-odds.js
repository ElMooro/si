/* jh-recession-odds.js 1.0.0 - US recession odds page (recession-odds.html): New York Fed yield-curve model, Sahm rule and JustHodl's
   re-fitted model every month since 1960, recessions shaded, leads before each recession and scores. Reads /data/recession-odds.json from
   justhodl-recession-odds (FRED). 2026-12-31. jh-reskin-skip */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function mon(m) { if (!m) return "–"; var n = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return n[+m.slice(5, 7) - 1] + " " + m.slice(0, 4); }
  function mt(m) { return +m.slice(0, 4) + (+m.slice(5, 7) - 0.5) / 12; }
  function pct(v) { return v == null ? "–" : Math.round(v) + "%"; }

  function tiles(doc) {
    var n = doc.now || {};
    function tile(k, v, x) { return "<div class='ro-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("New York Fed model, " + esc(mon(n.month)), pct(n.nyfed), "chance within 12 months") +
      tile("JustHodl's model", pct(n.own), "yield curve and jobless rate") +
      tile("Yield curve", n.spread == null ? "–" : (n.spread > 0 ? "+" : "") + n.spread.toFixed(2) + " pts", "10-year less 3-month") +
      tile("Sahm gap", n.sahm == null ? "–" : n.sahm.toFixed(2) + " pts", n.sahm >= 0.5 ? "signal on" : "signal at 0.50");
  }

  function frame(rows, w, H, lo, hi, recs) {
    var L = 40, R = 12, T = 12, B = 26, x0 = mt(rows[0][0]), x1 = mt(rows[rows.length - 1][0]);
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / ((hi - lo) || 1)); };
    var s = "<svg class='ro-svg' viewBox='0 0 " + w + " " + H + "' role='img'>";
    (recs || []).forEach(function (r) { if (mt(r[1]) < x0) return; s += "<rect data-ro-rec='" + r[0] + "' x='" + X(Math.max(x0, mt(r[0]))).toFixed(1) + "' y='" + T + "' width='" + Math.max(2, X(mt(r[1]) + 1 / 12) - X(Math.max(x0, mt(r[0])))).toFixed(1) + "' height='" + (H - T - B) + "' fill='#ff5c6c' opacity='0.13' data-tip='" + esc("Recession " + mon(r[0]) + " to " + mon(r[1])) + "'/>"; });
    for (var y = Math.ceil(x0 / 10) * 10; y <= x1; y += 10) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    return { s: s, X: X, Y: Y, L: L, R: R };
  }

  function path(rows, i, X, Y) { var d = ""; rows.forEach(function (r) { if (r[i] != null) d += (d ? "L" : "M") + X(mt(r[0])).toFixed(1) + " " + Y(r[i]).toFixed(1); }); return d; }

  function oddsSvg(doc, w) {
    var rows = doc.rows || []; if (rows.length < 24) return "<p class='mut'>Too few months.</p>";
    w = w || 900; var H = 260, f = frame(rows, w, H, 0, 100, doc.recessions), s = f.s;
    [0, 30, 50, 75, 100].forEach(function (g) { s += "<line x1='" + f.L + "' x2='" + (w - f.R) + "' y1='" + f.Y(g).toFixed(1) + "' y2='" + f.Y(g).toFixed(1) + "' stroke='" + (g === 30 ? "#ff5c6c" : "#1f232c") + "'" + (g === 30 ? " stroke-dasharray='4 3' opacity='0.7'" : "") + "/><text x='" + (f.L - 5) + "' y='" + (f.Y(g) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + g + "%</text>"; });
    s += "<path data-ro-line='nyfed' d='" + path(rows, 3, f.X, f.Y) + "' fill='none' stroke='#f0b429' stroke-width='1.5'/>";
    s += "<path data-ro-line='own' d='" + path(rows, 4, f.X, f.Y) + "' fill='none' stroke='#4da3ff' stroke-width='1.5'/>";
    return s + "</svg><div class='ro-lg'><span><i style='background:#f0b429'></i>New York Fed model</span><span><i style='background:#4da3ff'></i>JustHodl's model (from 1975)</span><span>dashed: 30%, the warning level</span></div>";
  }

  function inputsSvg(doc, w) {
    var rows = doc.rows || []; if (rows.length < 24) return "<p class='mut'>Too few months.</p>";
    w = w || 900;
    var all = []; rows.forEach(function (r) { all.push(r[1], r[2]); });
    var lo = Math.floor(Math.min.apply(null, all)), hi = Math.ceil(Math.max.apply(null, all));
    var H = 240, f = frame(rows, w, H, lo, hi, doc.recessions), s = f.s;
    for (var g = lo; g <= hi; g++) s += "<line x1='" + f.L + "' x2='" + (w - f.R) + "' y1='" + f.Y(g).toFixed(1) + "' y2='" + f.Y(g).toFixed(1) + "' stroke='" + (g === 0 ? "#3a4150" : "#1f232c") + "'/><text x='" + (f.L - 5) + "' y='" + (f.Y(g) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + g + "</text>";
    s += "<line x1='" + f.L + "' x2='" + (w - f.R) + "' y1='" + f.Y(0.5).toFixed(1) + "' y2='" + f.Y(0.5).toFixed(1) + "' stroke='#ff5c6c' stroke-dasharray='4 3' opacity='0.6'/>";
    s += "<path data-ro-line='spread' d='" + path(rows, 1, f.X, f.Y) + "' fill='none' stroke='#2fbf71' stroke-width='1.3'/>";
    s += "<path data-ro-line='sahm' d='" + path(rows, 2, f.X, f.Y) + "' fill='none' stroke='#ff8a5c' stroke-width='1.3'/>";
    return s + "</svg><div class='ro-lg'><span><i style='background:#2fbf71'></i>10-year less 3-month spread</span><span><i style='background:#ff8a5c'></i>Sahm gap (dashed: 0.50)</span></div>";
  }

  function lead(v) { return v == null ? "<span class='mut'>never</span>" : v > 0 ? v + " months before" : v === 0 ? "the month it began" : (-v) + " months after"; }
  function leadsHtml(doc) {
    var h = "<table class='ro-t' id='ro-leads-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Recession</th><th>New York Fed model at 30%</th><th>JustHodl's model at 30%</th><th>Sahm rule</th></tr></thead><tbody>";
    (doc.leads || []).slice().reverse().forEach(function (x) { h += "<tr data-ro-l='" + x.start + "'><th class='l'>" + esc(mon(x.start) + " to " + mon(x.end)) + "</th><td>" + lead(x.nyfed) + "</td><td>" + (x.start < "1976-01" ? "<span class='mut'>not fitted yet</span>" : lead(x.own)) + "</td><td>" + lead(x.sahm) + "</td></tr>"; });
    return h + "</tbody></table>";
  }

  function scoreHtml(doc) {
    var sc = doc.score || {}, h = "<table class='ro-t' id='ro-score-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Model and period</th><th>Months</th><th>Brier score</th><th>Always the average</th><th>Skill</th><th>Warning months</th><th>False alarm months</th></tr></thead><tbody>";
    [["nyfed", "New York Fed model"], ["own", "JustHodl's model"], ["sahm", "Sahm rule"]].forEach(function (k) {
      [["early", "1975-1999"], ["late", "2000 on"]].forEach(function (p) {
        var x = (sc[k[0]] || {})[p[0]]; if (!x) return;
        h += "<tr data-ro-s='" + k[0] + "-" + p[0] + "'><th class='l'>" + k[1] + ", " + p[1] + "</th><td>" + x.months + "</td><td>" + x.brier.toFixed(3) + "</td><td>" + x.brier_base.toFixed(3) + "</td><td><span class='" + (x.skill > 0 ? "up" : "dn") + "'>" + (x.skill > 0 ? "+" : "") + x.skill + "</span></td><td>" + x.warned + "</td><td>" + x.false + "</td></tr>";
      });
    });
    return h + "</tbody></table><p class='ro-note'>The Sahm rule usually fires after a recession has begun: it confirms rather than forecasts. The yield curve speaks a year or more ahead but has also stayed inverted for long spells with no recession following.</p>";
  }

  function mount(win) {
    var d = win.document;
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    var tip = $("ro-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/recession-odds.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("recession odds " + r.status); return r.json(); }).then(function (j) {
      $("ro-status").textContent = "Monthly to " + mon((j.now || {}).month) + " · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("ro-read").textContent = j.read || "";
      $("ro-tiles").innerHTML = tiles(j);
      $("ro-odds").innerHTML = oddsSvg(j, wd("ro-odds"));
      $("ro-inputs").innerHTML = inputsSvg(j, wd("ro-inputs"));
      $("ro-leads").innerHTML = leadsHtml(j);
      $("ro-score").innerHTML = scoreHtml(j);
      d.body.setAttribute("data-ro-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-ro-ready", "error"); $("ro-status").textContent = "Could not read the recession odds (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, oddsSvg: oddsSvg, inputsSvg: inputsSvg, leadsHtml: leadsHtml, scoreHtml: scoreHtml };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHRecessionOdds = api;
})(typeof window !== "undefined" ? window : globalThis);
