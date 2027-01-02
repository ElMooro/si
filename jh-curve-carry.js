/* jh-curve-carry.js 1.0.0 - Treasury carry and roll-down section on yield-curve.html (#s-carry): what each maturity earns over three-month
   money in three months if the curve holds still, its breakeven, the 2- and 10-year lines since 1972 and the test. Reads
   /data/curve-carry.json from justhodl-curve-carry (Federal Reserve Board fitted curve, Gurkaynak, Sack and Wright). 2026-12-31. jh-reskin-skip */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function mt(m) { return +m.slice(0, 4) + (+m.slice(5, 7) - 0.5) / 12; }
  function sg(v, d, u) { return v == null || !isFinite(v) ? "–" : "<span style='color:" + (v > 0 ? "#2fbf71" : v < 0 ? "#ff5c6c" : "inherit") + "'>" + (v > 0 ? "+" : "") + v.toFixed(d) + (u || "") + "</span>"; }
  var T = "style='width:100%;border-collapse:collapse;font-size:13px'";
  function th(x, l) { return "<th style='text-align:" + (l ? "left" : "right") + ";padding:5px 8px;border-bottom:1px solid #2a2f3a;color:#8a93a6;font-weight:600;white-space:nowrap'>" + x + "</th>"; }
  function td(x, l) { return "<td style='text-align:" + (l ? "left" : "right") + ";padding:5px 8px;border-bottom:1px solid #1f232c;white-space:nowrap'>" + x + "</td>"; }

  function nowHtml(doc) {
    var ya = doc.year_ago || {}, rows = doc.now || [];
    if (!rows.length) return "<p>No curve yet.</p>";
    var best = null; rows.forEach(function (r) { if (r.n >= 2 && r.n <= 10 && (!best || r.per_duration > best.per_duration)) best = r; });
    var h = "<table data-jh-own-order='1' data-jh-nosort='1' data-cc-now='1' " + T + "><thead><tr>" + th("Maturity", 1) + th("Yield") + th("Carry and roll-down a year") + th("A year ago") + th("Per year of duration") + th("Yields can rise, in 3 months") + "</tr></thead><tbody>";
    rows.forEach(function (r) {
      h += "<tr data-cc-n='" + r.n + "'" + (best && r.n === best.n ? " style='background:rgba(47,191,113,.08)'" : "") + ">" + td(r.n + " year" + (r.n > 1 ? "s" : "") + (best && r.n === best.n ? " ★" : ""), 1) + td(r.yield.toFixed(2) + "%") + td(sg(r.carry_roll, 2, "%")) + td(sg(ya[String(r.n)], 2, "%")) + td(sg(r.per_duration, 3, "%")) + td(r.breakeven_bp == null ? "–" : r.breakeven_bp.toFixed(0) + " bp") + "</tr>";
    });
    return h + "</tbody></table>";
  }

  function histSvg(doc, w) {
    var rows = doc.hist || [];
    if (rows.length < 24) return "<p>Too few months.</p>";
    w = w || 900;
    var L = 44, R = 12, Tp = 12, B = 26, H = 260, lines = [[1, "2-year", "#4da3ff"], [2, "10-year", "#f0b429"], [3, "30-year", "#ff8a5c"]];
    var all = []; rows.forEach(function (r) { lines.forEach(function (l) { if (r[l[0]] != null) all.push(r[l[0]]); }); });
    var lo = Math.floor(Math.min.apply(null, all)), hi = Math.ceil(Math.max.apply(null, all)), x0 = mt(rows[0][0]), x1 = mt(rows[rows.length - 1][0]);
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return Tp + (H - Tp - B) * (1 - (v - lo) / ((hi - lo) || 1)); };
    var s = "<svg viewBox='0 0 " + w + " " + H + "' style='width:100%;height:auto' role='img' aria-label='carry and roll-down since 1972'>";
    var st = Math.max(1, Math.round((hi - lo) / 6));
    for (var g = lo; g <= hi; g += st) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(g).toFixed(1) + "' y2='" + Y(g).toFixed(1) + "' stroke='" + (g === 0 ? "#3a4150" : "#1f232c") + "'/><text x='" + (L - 5) + "' y='" + (Y(g) + 4).toFixed(1) + "' text-anchor='end' font-size='11' fill='#8a93a6'>" + g + "%</text>";
    for (var y = Math.ceil(x0 / 5) * 5; y <= x1; y += 5) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' font-size='11' fill='#8a93a6'>" + y + "</text>";
    lines.forEach(function (l) {
      var d = "", pen = false;
      rows.forEach(function (r) { var v = r[l[0]]; if (v == null) { pen = false; return; } d += (pen ? "L" : "M") + X(mt(r[0])).toFixed(1) + " " + Y(v).toFixed(1); pen = true; });
      s += "<path data-cc-line='" + l[1] + "' d='" + d + "' fill='none' stroke='" + l[2] + "' stroke-width='1.3'/>";
    });
    return s + "</svg><div style='display:flex;flex-wrap:wrap;gap:6px 14px;font-size:12px;color:#8a93a6;margin-top:4px'>" + lines.map(function (l) { return "<span><i style='display:inline-block;width:12px;height:3px;background:" + l[2] + ";vertical-align:middle;margin-right:5px'></i>" + l[1] + " carry and roll-down, % a year</span>"; }).join("") + "</div>";
  }

  function testHtml(doc) {
    var t = doc.test || {}, m = t.maturity || {}, p = t.pick || {};
    var h = "<table data-jh-own-order='1' data-jh-nosort='1' " + T + "><thead><tr>" + th("Maturity", 1) + th("Before 2011: high carry") + th("rest") + th("Since 2011: high carry") + th("rest") + th("Verdict", 1) + "</tr></thead><tbody>";
    ["2", "3", "5", "7", "10", "20", "30"].forEach(function (n) { var v = m[n] || {}, e = v.early || {}, l = v.late || {};
      h += "<tr data-cc-t='" + n + "'>" + td(n + " years", 1) + td(sg(e.hi, 2, "%")) + td(sg(e.rest, 2, "%")) + td(sg(l.hi, 2, "%")) + td(sg(l.rest, 2, "%")) + td(esc(v.verdict || "–"), 1) + "</tr>"; });
    h += "</tbody></table>";
    var e = p.early || {}, l = p.late || {};
    var line = "<p style='font-size:13px;margin:10px 0 0'>Each month since 1972, buying the 2- to 10-year maturity with the most carry and roll-down per year of duration earned " + (e.best == null ? "–" : e.best + " bp") + " a quarter per year of duration before 2011 against " + (e.mix == null ? "–" : e.mix + " bp") + " for an equal mix, and " + (l.best == null ? "–" : l.best + " bp") + " against " + (l.mix == null ? "–" : l.mix + " bp") + " since. Verdict: " + esc(p.verdict || "–") + ". Returns over three-month money, % a year, for months when a maturity's carry and roll-down sat in the top fifth of its own past.</p>";
    return "<div style='overflow-x:auto'>" + h + "</div>" + line;
  }

  function mount(win) {
    var d = win.document, host = d.getElementById("cc-host");
    if (!host) return;
    win.fetch("/data/curve-carry.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("curve carry " + r.status); return r.json(); }).then(function (j) {
      var w = Math.max(340, Math.min(1100, host.clientWidth || 900));
      host.innerHTML = "<p id='cc-read' style='font-size:14px'>" + esc(j.read || "") + "</p><p style='font-size:12px;color:#8a93a6'>Curve of " + esc(j.day || "–") + " · ★ the most per year of duration</p><div style='overflow-x:auto'>" + nowHtml(j) + "</div>" +
        "<h3 style='margin:16px 0 6px;font-size:14px'>Carry and roll-down since 1972</h3><div id='cc-hist'>" + histSvg(j, w) + "</div>" +
        "<h3 style='margin:16px 0 6px;font-size:14px'>Did more carry and roll-down earn more?</h3>" + testHtml(j) +
        "<p style='font-size:12px;color:#8a93a6;margin-top:10px'>" + esc(j.note || "") + " " + esc(j.credit || "") + " (Gurkaynak, Sack and Wright; justhodl-curve-carry)</p>";
      d.body.setAttribute("data-cc-ready", "1");
    }).catch(function (e) { host.innerHTML = "<p>Could not read Treasury carry and roll-down (" + esc(e && e.message || e) + ").</p>"; d.body.setAttribute("data-cc-ready", "error"); });
  }

  var api = { mount: mount, nowHtml: nowHtml, histSvg: histSvg, testHtml: testHtml };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHCurveCarry = api;
  if (typeof window !== "undefined" && window.document) {
    if (window.document.readyState === "loading") window.document.addEventListener("DOMContentLoaded", function () { mount(window); }); else mount(window);
  }
})(typeof window !== "undefined" ? window : globalThis);
