/* jh-dispersion.js 1.2.1 - Dispersion and correlation monitor page (dispersion.html): S&P 500 members' average correlation and return
   spread every day since 1998, year by year and tested. Reads /data/dispersion.json from justhodl-dispersion (counted from the private
   Sharadar bank; statistics only). 2026-12-31. jh-reskin-skip */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function f2(v) { return v == null || !isFinite(v) ? "–" : v.toFixed(2); }
  function sg(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(1) + "%</span>"; }
  function dt(d) { if (!d) return "–"; var n = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return n[+d.slice(5, 7) - 1] + " " + (+d.slice(8, 10) || "") + (d.length > 7 ? ", " : " ") + d.slice(0, 4); }
  function tt(d) { return +d.slice(0, 4) + ((+d.slice(5, 7) - 1) + ((+d.slice(8, 10) || 15) - 1) / 31) / 12; }

  function tiles(doc) {
    var n = doc.now || {};
    function tile(k, v, x) { return "<div class='dp-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("Average correlation, " + esc(dt(n.day)), f2(n.corr), "rank " + (n.corr_pct == null ? "–" : n.corr_pct) + " of 100 since 1998") +
      tile("Dispersion, one month", n.disp21 == null ? "–" : n.disp21.toFixed(1) + "%", "rank " + (n.disp_pct == null ? "–" : n.disp_pct) + " of 100") +
      tile("Spread of the day's returns", n.disp1 == null ? "–" : n.disp1.toFixed(2) + "%", "across " + (n.n || "–") + " members") +
      tile("Illiquidity", n.illiq == null ? "–" : n.illiq.toFixed(2) + " bp", "per $1M traded; " + (n.illiq_x == null ? "" : n.illiq_x.toFixed(2) + "x its past year") ) +
      tile("Trading spread", n.hl == null ? "–" : n.hl.toFixed(1) + " bp", "estimated; " + (n.hl_x == null ? "" : n.hl_x.toFixed(2) + "x its past year")) +
      tile("Reading", n.corr_pct == null ? "–" : n.corr_pct >= 80 ? "Moving as one" : n.corr_pct <= 20 ? "Each its own way" : "In between", n.disp_pct >= 80 ? "a stock picker's market" : n.disp_pct <= 20 ? "little gap between winners and losers" : "");
  }

  function lineSvg(rows, col, w, opt) {
    opt = opt || {};
    var i = doc_cols.indexOf(col), pts = [];
    rows.forEach(function (r) { if (r[i] != null) pts.push([r[0], r[i]]); });
    if (pts.length < 50) return "<p class='mut'>Too few days.</p>";
    var step = Math.max(1, Math.floor(pts.length / 1500)), thin = [];
    for (var k = 0; k < pts.length; k += step) thin.push(pts[k]);
    if (thin[thin.length - 1] !== pts[pts.length - 1]) thin.push(pts[pts.length - 1]);
    w = w || 900;
    var H = 250, L = 44, R = 12, T = 12, B = 26, x0 = tt(thin[0][0]), x1 = tt(thin[thin.length - 1][0]);
    var lo = opt.lo != null ? opt.lo : Math.min.apply(null, thin.map(function (p) { return p[1]; })), hi = Math.max.apply(null, thin.map(function (p) { return p[1]; }));
    hi += (hi - lo) * 0.05;
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / ((hi - lo) || 1)); };
    var s = "<svg class='dp-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(col) + "'>";
    for (var g = 0; g <= 4; g++) { var v = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(v).toFixed(1) + "' y2='" + Y(v).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(v) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + (opt.pct ? v.toFixed(0) + "%" : opt.unit ? v.toFixed(v < 10 ? 1 : 0) : v.toFixed(2)) + "</text>"; }
    for (var y = Math.ceil(x0 / 2) * 2; y <= x1; y += 2) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    (opt.marks || []).forEach(function (m) { s += "<line x1='" + X(tt(m[0])).toFixed(1) + "' x2='" + X(tt(m[1])).toFixed(1) + "' y1='" + (T + 2) + "' y2='" + (T + 2) + "' stroke='#ff5c6c' stroke-width='4' opacity='0.5'/>"; });
    s += "<path data-dp-line='" + esc(col) + "' d='" + thin.map(function (p, j) { return (j ? "L" : "M") + X(tt(p[0])).toFixed(1) + " " + Y(p[1]).toFixed(1); }).join("") + "' fill='none' stroke='" + (opt.color || "#2fbf71") + "' stroke-width='1.3'/>";
    var l = pts[pts.length - 1];
    s += "<circle cx='" + X(tt(l[0])).toFixed(1) + "' cy='" + Y(l[1]).toFixed(1) + "' r='3.4' fill='" + (opt.color || "#2fbf71") + "' data-tip='" + esc(dt(l[0]) + ": " + (opt.pct ? l[1].toFixed(1) + "%" : l[1].toFixed(2) + (opt.unit || ""))) + "'/>";
    return s + "</svg>";
  }
  var doc_cols = ["day", "n", "corr", "disp21", "disp1", "ew", "illiq", "hl", "on", "id"];

  function nightSvg(nd, w) {
    var ms = (nd && nd.months) || [];
    if (ms.length < 24) return "<p class='mut'>Too few months.</p>";
    w = w || 900;
    var H = 260, L = 48, R = 12, T = 12, B = 26;
    var vals = []; ms.forEach(function (m) { vals.push(m[1], m[2]); });
    var lo = Math.log(Math.min.apply(null, vals) * 0.9), hi = Math.log(Math.max.apply(null, vals) * 1.1);
    var X = function (i) { return L + (w - L - R) * i / (ms.length - 1); }, Y = function (v) { return T + (H - T - B) * (1 - (Math.log(v) - lo) / ((hi - lo) || 1)); };
    var s = "<svg class='dp-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='night and day'>";
    [0.25, 0.5, 1, 2, 4, 8, 16, 32, 64].forEach(function (g) { if (Math.log(g) < lo || Math.log(g) > hi) return; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(g).toFixed(1) + "' y2='" + Y(g).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(g) + 4).toFixed(1) + "' text-anchor='end' class='ax'>$" + g + "</text>"; });
    ms.forEach(function (m, i) { if (m[0].slice(5) === "01" && +m[0].slice(0, 4) % 4 === 0) s += "<text x='" + X(i).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + m[0].slice(0, 4) + "</text>"; });
    [[1, "#4da3ff", "night"], [2, "#ff8a5c", "day"]].forEach(function (c) {
      s += "<path data-dp-nd='" + c[2] + "' d='" + ms.map(function (m, i) { return (i ? "L" : "M") + X(i).toFixed(1) + " " + Y(m[c[0]]).toFixed(1); }).join("") + "' fill='none' stroke='" + c[1] + "' stroke-width='1.5'/>";
      var l = ms[ms.length - 1];
      s += "<circle cx='" + X(ms.length - 1).toFixed(1) + "' cy='" + Y(l[c[0]]).toFixed(1) + "' r='3.4' fill='" + c[1] + "' data-tip='" + esc((c[2] === "night" ? "Held only overnight" : "Held only by day") + ": $1 became $" + l[c[0]].toFixed(2)) + "'/>";
    });
    return s + "</svg>";
  }

  function nightHtml(doc) {
    var nd = doc.night_day; if (!nd || !nd.periods) return "<p class='mut'>Night and day returns come with the next full count.</p>";
    var p = nd.periods, e = p.early || {}, l = p.late || {};
    function pc(v) { return v == null ? "–" : (v > 0 ? "+" : "") + v.toFixed(Math.abs(v) < 1 ? 3 : 1) + "%"; }
    var last = (nd.months || [])[(nd.months || []).length - 1] || [];
    var h = "<p class='dp-note' style='font-size:13px;color:var(--tx)'>$1 in the average S&amp;P 500 member held only overnight (bought at the close, sold at the next open) became <b>$" + (last[1] == null ? "–" : last[1].toFixed(2)) + "</b> since 1998; held only by day (bought at the open, sold at the close) it became <b>$" + (last[2] == null ? "–" : last[2].toFixed(2)) + "</b>. Before costs: trading twice a day would cost more than either earns. Verdict: " + esc(nd.verdict || "–") + ".</p>";
    h += "<div class='dp-key'><span><i style='background:#4da3ff'></i>Held only overnight</span><span><i style='background:#ff8a5c'></i>Held only by day</span></div>";
    h += "<table class='dp-t' data-jh-own-order='1' data-jh-nosort='1' style='margin-top:10px'><thead><tr><th class='l'>Return a year, equal weight</th><th>1998 to 2010</th><th>2011 on</th></tr></thead><tbody>" +
      "<tr data-dp-ndr='all'><th class='l'>Held all the time</th><td>" + pc(e.all) + "</td><td>" + pc(l.all) + "</td></tr>" +
      "<tr data-dp-ndr='night'><th class='l'>Only overnight (close to open, dividends in)</th><td>" + pc(e.night) + "</td><td>" + pc(l.night) + "</td></tr>" +
      "<tr data-dp-ndr='day'><th class='l'>Only by day (open to close)</th><td>" + pc(e.day) + "</td><td>" + pc(l.day) + "</td></tr></tbody></table>";
    var tm = nd.tom || {}, te = tm.early, tl = tm.late;
    if (te && tl) {
      h += "<h3 style='margin:16px 0 6px;font-size:14px'>Turn of the month</h3><p class='dp-note' style='font-size:13px;color:var(--tx)'>The last trading day of each month and the first three of the next are about " + tl.share_of_days + "% of trading days. Verdict: " + esc(nd.tom_verdict || "–") + ".</p>";
      h += "<div class='dp-scroll'><table class='dp-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Average member, a day</th><th>1998 to 2010</th><th>2011 on</th></tr></thead><tbody>" +
        "<tr data-dp-tom='tom'><th class='l'>Turn of the month</th><td>" + pc(te.tom_avg) + "</td><td>" + pc(tl.tom_avg) + "</td></tr>" +
        "<tr data-dp-tom='other'><th class='l'>Every other day</th><td>" + pc(te.other_avg) + "</td><td>" + pc(tl.other_avg) + "</td></tr>" +
        "<tr data-dp-tom='share'><th class='l'>Share of all gains made on those days</th><td>" + (te.share_of_gain == null ? "–" : te.share_of_gain + "%") + "</td><td>" + (tl.share_of_gain == null ? "–" : tl.share_of_gain + "%") + "</td></tr></tbody></table></div>";
    }
    return h;
  }

  function yearsHtml(doc) {
    var ys = (doc.years || []).slice().reverse();
    var h = "<table class='dp-t' id='dp-years-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Year</th><th>Average correlation</th><th>Average one-month spread</th><th>Illiquidity, bp per $1M</th><th>Trading spread, bp</th><th>Change in correlation on the year</th></tr></thead><tbody>";
    ys.forEach(function (y, i) { var prev = ys[i + 1]; h += "<tr data-dp-y='" + y[0] + "'><th class='l'>" + y[0] + "</th><td>" + f2(y[1]) + "</td><td>" + (y[2] == null ? "–" : y[2].toFixed(1) + "%") + "</td><td>" + (y[3] == null ? "–" : y[3].toFixed(2)) + "</td><td>" + (y[4] == null ? "–" : y[4].toFixed(1)) + "</td><td>" + (prev && y[1] != null && prev[1] != null ? (y[1] - prev[1] > 0 ? "+" : "") + (y[1] - prev[1]).toFixed(2) : "–") + "</td></tr>"; });
    return h + "</tbody></table>";
  }

  function testHtml(doc) {
    var t = doc.test; if (!t || !t.corr) return "<p class='mut'>No test yet.</p>";
    var h = "<table class='dp-t' id='dp-test-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Reading and period</th><th>Months high</th><th>Fell 10%+ within 6 months, after high</th><th>After the rest</th><th>6-month move after high</th><th>After the rest</th></tr></thead><tbody>";
    [["corr", "Correlation"], ["disp21", "Dispersion"], ["illiq", "Illiquidity"], ["hl", "Trading spread"]].forEach(function (c) {
      [["early", "1998-2010"], ["late", "2011 on"]].forEach(function (p) {
        var x = (t[c[0]] || {})[p[0]]; if (!x) return;
        h += "<tr data-dp-t='" + c[0] + "-" + p[0] + "'><th class='l'>" + c[1] + ", " + p[1] + "</th><td>" + x.n_hi + "</td><td>" + x.fall_hi + "%</td><td>" + x.fall_rest + "%</td><td>" + sg(x.ret_hi) + "</td><td>" + sg(x.ret_rest) + "</td></tr>";
      });
    });
    h += "</tbody></table>";
    var c = t.corr || {}, ce = c.early || {}, cl = c.late || {};
    var better = ce.ret_hi > ce.ret_rest && cl.ret_hi > cl.ret_rest;
    var v = "<b class='" + (c.verdict === "warned in both periods" ? "up" : "am") + "'>" + (c.verdict === "warned in both periods" ? "High correlation warned of falls in both periods." : "No edge as a warning.") + "</b> High correlation came with more falls before 2011 (" + ce.fall_hi + "% against " + ce.fall_rest + "%) but fewer since (" + cl.fall_hi + "% against " + cl.fall_rest + "%)" +
      (better ? ", and in both periods the S&P 500 did better over the next 6 months after high correlation, because it is high near the end of scares." : ".");
    var il = t.illiq || {};
    if (il.early) v += " Illiquidity (judged against its own past year, as trading costs have fallen for decades): " + (il.verdict === "warned in both periods" ? "high readings warned of falls in both periods (" + il.early.fall_hi + "% against " + il.early.fall_rest + "%, then " + il.late.fall_hi + "% against " + il.late.fall_rest + "%)." : "no edge as a warning.");
    return "<p class='dp-note' style='font-size:13px;color:var(--tx)'>" + v + "</p><div class='dp-scroll'>" + h + "</div>";
  }

  function mount(win) {
    var d = win.document;
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    var tip = $("dp-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/dispersion.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("dispersion " + r.status); return r.json(); }).then(function (j) {
      $("dp-status").textContent = "S&P 500 members of each day, " + dt(j.first) + " to " + dt(j.last) + " · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("dp-read").textContent = j.read || "";
      $("dp-tiles").innerHTML = tiles(j);
      $("dp-corr").innerHTML = lineSvg(j.rows || [], "corr", wd("dp-corr"), { lo: 0 });
      $("dp-disp").innerHTML = lineSvg(j.rows || [], "disp21", wd("dp-disp"), { lo: 0, pct: 1, color: "#f0b429" });
      if ($("dp-illiq")) $("dp-illiq").innerHTML = lineSvg(j.rows || [], "illiq", wd("dp-illiq"), { lo: 0, color: "#4da3ff", unit: " bp" });
      if ($("dp-hl")) $("dp-hl").innerHTML = lineSvg(j.rows || [], "hl", wd("dp-hl"), { lo: 0, color: "#ff8a5c", unit: " bp" });
      if ($("dp-night")) $("dp-night").innerHTML = nightSvg(j.night_day, wd("dp-night")) + nightHtml(j);
      $("dp-years").innerHTML = yearsHtml(j);
      $("dp-test").innerHTML = testHtml(j);
      d.body.setAttribute("data-dp-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-dp-ready", "error"); $("dp-status").textContent = "Could not read the dispersion monitor (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, lineSvg: lineSvg, yearsHtml: yearsHtml, testHtml: testHtml, nightSvg: nightSvg, nightHtml: nightHtml };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHDispersion = api;
})(typeof window !== "undefined" ? window : globalThis);
