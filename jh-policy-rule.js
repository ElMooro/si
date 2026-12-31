/* jh-policy-rule.js 1.0.0 - the Fed policy rule section on central-banks.html (#s-rule): the Fed's rate against the Taylor (1993), balanced
   and inertial rules every month since 1990, the gap year by year and a test of whether a rate far from the rule came before the Fed moving
   that way. Reads /data/policy-rule.json from justhodl-policy-rule (FRED). 2026-12-31. jh-reskin-skip */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function mon(m) { if (!m) return "–"; var n = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return n[+m.slice(5, 7) - 1] + " " + m.slice(0, 4); }
  function mt(m) { return +m.slice(0, 4) + (+m.slice(5, 7) - 0.5) / 12; }
  function sg(v, u) { return v == null || !isFinite(v) ? "–" : "<span style='color:" + (v > 0 ? "#2fbf71" : v < 0 ? "#ff5c6c" : "inherit") + "'>" + (v > 0 ? "+" : "") + v.toFixed(u === "%" ? 1 : 2) + (u || "") + "</span>"; }
  var LINES = [["fed", "Fed funds rate", "#e6e9ef", 2], ["taylor", "Taylor rule (1993)", "#f0b429", 1.6], ["balanced", "Balanced approach", "#ff8a5c", 1.2], ["inertial", "Slow-moving rule", "#4da3ff", 1.2]];

  function chartSvg(doc, w) {
    var rows = doc.rows || [], cols = doc.cols || [];
    if (rows.length < 24) return "<p class='ps-note'>Too few months.</p>";
    w = w || 900;
    var idx = {}; cols.forEach(function (c, i) { idx[c] = i; });
    var all = []; rows.forEach(function (r) { LINES.forEach(function (l) { if (r[idx[l[0]]] != null) all.push(r[idx[l[0]]]); }); });
    var lo = Math.min(0, Math.floor(Math.min.apply(null, all))), hi = Math.ceil(Math.max.apply(null, all));
    var H = 280, L = 40, R = 12, T = 12, B = 26, x0 = mt(rows[0][0]), x1 = mt(rows[rows.length - 1][0]);
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / ((hi - lo) || 1)); };
    var s = "<svg viewBox='0 0 " + w + " " + H + "' style='width:100%;height:auto' role='img' aria-label='Fed rate against policy rules'>";
    for (var g = lo; g <= hi; g += Math.max(1, Math.round((hi - lo) / 6))) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(g).toFixed(1) + "' y2='" + Y(g).toFixed(1) + "' stroke='" + (g === 0 ? "#3a4150" : "#1f232c") + "'/><text x='" + (L - 5) + "' y='" + (Y(g) + 4).toFixed(1) + "' text-anchor='end' font-size='11' fill='#8a93a6'>" + g + "%</text>";
    for (var y = Math.ceil(x0 / 5) * 5; y <= x1; y += 5) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' font-size='11' fill='#8a93a6'>" + y + "</text>";
    LINES.forEach(function (l) {
      var d = "";
      rows.forEach(function (r) { var v = r[idx[l[0]]]; if (v != null) d += (d ? "L" : "M") + X(mt(r[0])).toFixed(1) + " " + Y(v).toFixed(1); });
      s += "<path data-pr-line='" + l[0] + "' d='" + d + "' fill='none' stroke='" + l[2] + "' stroke-width='" + l[3] + "'/>";
    });
    var last = rows[rows.length - 1];
    s += "<circle cx='" + X(mt(last[0])).toFixed(1) + "' cy='" + Y(last[idx.fed]).toFixed(1) + "' r='3.4' fill='#e6e9ef'><title>" + esc(mon(last[0]) + ": Fed " + last[idx.fed] + "%, Taylor rule " + last[idx.taylor] + "%") + "</title></circle>";
    return s + "</svg><div style='display:flex;flex-wrap:wrap;gap:6px 14px;font-size:12px;color:#8a93a6;margin-top:4px'>" + LINES.map(function (l) { return "<span><i style='display:inline-block;width:12px;height:3px;background:" + l[2] + ";vertical-align:middle;margin-right:5px'></i>" + l[1] + "</span>"; }).join("") + "</div>";
  }

  function yearsHtml(doc) {
    var ys = (doc.years || []).slice().reverse();
    return "<table class='ps-table' id='pr-years' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th>Year</th><th>Fed less the Taylor rule, average</th></tr></thead><tbody>" +
      ys.map(function (y) { return "<tr data-pr-y='" + y[0] + "'><td>" + y[0] + "</td><td>" + sg(y[1], " pts") + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function testHtml(doc) {
    var t = doc.test || {};
    var h = "<table class='ps-table' id='pr-test' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th>When the Fed's rate was</th><th>Period</th><th>Months</th><th>Fed moved that way within a year</th><th>Other months</th><th>S&amp;P 500 next 12 months</th><th>Other months</th></tr></thead><tbody>";
    [["loose", "1 point or more below the rule (moved = raised)"], ["tight", "1 point or more above the rule (moved = cut)"]].forEach(function (k) {
      [["early", "1990-2010"], ["late", "2011 on"]].forEach(function (p) {
        var x = (t[k[0]] || {})[p[0]]; if (!x) return;
        h += "<tr data-pr-t='" + k[0] + "-" + p[0] + "'><td>" + k[1] + "</td><td>" + p[1] + "</td><td>" + x.n_in + "</td><td>" + x.moved_in + "%</td><td>" + x.moved_rest + "%</td><td>" + sg(x.spx_in, "%") + "</td><td>" + sg(x.spx_rest, "%") + "</td></tr>";
      });
    });
    h += "</tbody></table>";
    var l = t.loose || {}, ti = t.tight || {};
    function say(x, held, none) { return x.verdict === "held up in both periods" ? held : x.verdict === "too few months to judge" ? "too few months on one side to judge" : none; }
    var v = "<b>Rate far below the rule: " + say(l, "it came before hikes in both periods", "it did not reliably come before hikes") + ".</b> Rate far above it: " + say(ti, "it came before cuts in both periods", "it did not reliably come before cuts") + "." + (l.late && l.late.n_in + l.late.n_rest ? " Since 2011 the Fed's rate sat 1 point or more below the rule in " + Math.round(100 * l.late.n_in / (l.late.n_in + l.late.n_rest)) + "% of months." : "");
    return "<p class='ps-note' style='color:inherit'>" + v + " The rule is a yardstick the Fed watches, not a forecast of its next move.</p>" + h;
  }

  function mount(win) {
    var d = win.document, host = d.getElementById("pr-host");
    if (!host) return;
    win.fetch("/data/policy-rule.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("policy rule " + r.status); return r.json(); }).then(function (j) {
      host.innerHTML = "<p class='ps-note' id='pr-read' style='color:inherit;font-size:14px'>" + esc(j.read || "") + "</p><div id='pr-chart'>" + chartSvg(j, Math.max(340, Math.min(1100, host.clientWidth || 900))) + "</div>" +
        "<h3 class='ps-h4' style='margin-top:14px'>Did the Fed move toward the rule?</h3><div style='overflow-x:auto'>" + testHtml(j) + "</div>" +
        "<h3 class='ps-h4' style='margin-top:14px'>Year by year</h3><div style='overflow-x:auto;max-height:340px'>" + yearsHtml(j) + "</div>" +
        "<p class='ps-note' style='margin-top:8px'>" + esc(j.note || "") + " " + esc(j.credit || "") + "</p>";
      d.body.setAttribute("data-pr-ready", "1");
    }).catch(function (e) { host.innerHTML = "<p class='ps-note'>Could not read the policy rule (" + esc(e && e.message || e) + ").</p>"; d.body.setAttribute("data-pr-ready", "error"); });
  }

  var api = { mount: mount, chartSvg: chartSvg, yearsHtml: yearsHtml, testHtml: testHtml };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHPolicyRule = api;
  if (typeof window !== "undefined" && window.document) {
    if (window.document.readyState === "loading") window.document.addEventListener("DOMContentLoaded", function () { mount(window); }); else mount(window);
  }
})(typeof window !== "undefined" ? window : globalThis);
