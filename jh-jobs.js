/* jh-jobs.js 1.0.0 - Jobs breakdown page (jobs.html): US payroll jobs industry by industry, each industry's history, the breadth of hiring,
   pay, hours and the household survey, every year since 1940 and a test of narrow hiring. Reads /data/jobs-breakdown.json from
   justhodl-jobs-breakdown (BLS figures). 2026-12-31. jh-reskin-skip */
(function (root) {
  "use strict";
  var TOTAL = "CES0000000001";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function k(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + (v > 0 ? "+" : "") + Math.round(v).toLocaleString("en-US") + "k</span>"; }
  function pc(v, s) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : (s ? "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + (v > 0 ? "+" : "") : "<span>") + v.toFixed(1) + "%</span>"; }
  function mon(m) { if (!m) return "–"; var n = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return n[+m.slice(5, 7) - 1] + " " + m.slice(0, 4); }
  function madd(m, n) { var y = +m.slice(0, 4), mo = +m.slice(5, 7) + n; while (mo > 12) { y++; mo -= 12; } while (mo < 1) { y--; mo += 12; } return y + "-" + (mo < 10 ? "0" : "") + mo; }
  function mt(m) { return +m.slice(0, 4) + (+m.slice(5, 7) - 0.5) / 12; }
  function unpack(p) { if (!p) return []; var out = [], m = p[0]; p[1].forEach(function (v) { if (v != null) out.push([m, v]); m = madd(m, 1); }); return out; }
  function row(doc, c) { return (doc.rows || []).filter(function (r) { return r.c === c; })[0]; }
  function oth(doc, c) { return (doc.other || []).filter(function (r) { return r.c === c; })[0] || {}; }

  function tiles(doc) {
    var t = row(doc, TOTAL) || {}, u = oth(doc, "LNS14000000"), w = oth(doc, "CES0500000003"), b = (doc.breadth || []).slice(-1)[0];
    var rv = (doc.revisions || []).reduce(function (a, r) { return a + r.by; }, 0);
    function tile(kk, v, x) { return "<div class='jb-tile'><div class='k'>" + kk + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("Jobs added, " + esc(mon(t.m)), k(t.m1), "3-month average " + k(t.m3) + (doc.revisions && doc.revisions.length ? "; earlier months revised " + k(rv) : "")) +
      tile("Unemployment rate", u.v == null ? "–" : u.v.toFixed(1) + "%", "a year ago " + (u.y1 == null ? "–" : u.y1.toFixed(1) + "%") + (u.rise == null ? "" : "; 3-month average " + (u.rise >= 0 ? "+" : "") + u.rise.toFixed(2) + " above its 12-month low")) +
      tile("Hourly pay, on a year", pc(w.yoy), "last 3 months at an annual rate " + pc(w.ann3)) +
      tile("Industries hiring", b ? b[1].toFixed(0) + "%" : "–", "with more jobs than 3 months before") +
      tile("Jobs added in a year", k(t.y1), (t.y1p == null ? "" : t.y1p.toFixed(1) + "%; a year ago " + (t.y1p_prev == null ? "–" : t.y1p_prev.toFixed(1) + "%")));
  }

  function itemsHtml(doc) {
    var h = "<table class='jb-t' id='jb-items-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Industry</th><th>Jobs, thousands</th><th>Month's change</th><th>3-month average</th><th>Change on a year</th><th>On a year, %</th><th>A year ago, %</th><th>Rank in own history</th><th>From its record</th></tr></thead><tbody>";
    (doc.rows || []).forEach(function (r) {
      h += "<tr class='pick" + (r.lv === 0 ? " bench" : "") + "' data-jb-c='" + esc(r.c) + "'><th class='l l" + r.lv + "'>" + esc(r.n) + (r.losing && r.lv > 0 ? " <span class='dn' title='fewer jobs than 3 months before'>▼</span>" : "") + "</th><td>" + (r.v == null ? "–" : Math.round(r.v).toLocaleString("en-US")) + "</td><td>" + k(r.m1) + "</td><td>" + k(r.m3) + "</td><td>" + k(r.y1) + "</td><td>" + pc(r.y1p, true) + "</td><td>" + pc(r.y1p_prev) + "</td><td>" + (r.pct == null ? "–" : r.pct) + "</td><td>" + (r.off_peak >= -0.05 ? "<span class='up'>at a record</span>" : pc(r.off_peak, true)) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function oneSvg(doc, c, since, w) {
    var pts = unpack((doc.lines || {})[c]);
    if (since) pts = pts.filter(function (p) { return p[0] >= since; });
    if (pts.length < 14) return "<p class='mut'>Too few months.</p>";
    w = w || 900;
    var ch = [], yy = [], by = {};
    pts.forEach(function (p) { by[p[0]] = p[1]; });
    pts.forEach(function (p) { var a = by[madd(p[0], -1)], b = by[madd(p[0], -12)]; if (a != null) ch.push([p[0], p[1] - a]); if (b) yy.push([p[0], (p[1] / b - 1) * 100]); });
    var H = 280, L = 52, R = 44, T = 14, B = 26;
    var x0 = mt(pts[0][0]), x1 = mt(pts[pts.length - 1][0]);
    var cv = ch.map(function (p) { return p[1]; }).sort(function (a, b) { return a - b; });
    var clip = Math.max(Math.abs(cv[Math.floor(cv.length * 0.02)] || 1), Math.abs(cv[Math.floor(cv.length * 0.98)] || 1)) * 1.3;
    var lo = -clip, hi = clip, yv = yy.map(function (p) { return p[1]; }), ylo = Math.min(-1, Math.min.apply(null, yv)), yhi = Math.max(1, Math.max.apply(null, yv));
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (Math.max(lo, Math.min(hi, v)) - lo) / (hi - lo)); }, Y2 = function (v) { return T + (H - T - B) * (1 - (v - ylo) / (yhi - ylo)); };
    var s = "<svg class='jb-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='jobs history'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + Math.round(gv) + "k</text><text x='" + (w - R + 4) + "' y='" + (Y2(ylo + (yhi - ylo) * g / 4) + 4).toFixed(1) + "' class='ax'>" + (ylo + (yhi - ylo) * g / 4).toFixed(1) + "%</text>"; }
    var step = (x1 - x0) > 40 ? 10 : (x1 - x0) > 12 ? 5 : 1;
    for (var y = Math.ceil(x0 / step) * step; y <= x1; y += step) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    var bw = Math.max(0.6, (w - L - R) / ch.length - 0.3);
    ch.forEach(function (p) { var x = X(mt(p[0])), yv0 = Y(p[1]), y0 = Y(0); s += "<rect x='" + (x - bw / 2).toFixed(1) + "' y='" + Math.min(yv0, y0).toFixed(1) + "' width='" + bw.toFixed(1) + "' height='" + Math.max(0.4, Math.abs(y0 - yv0)).toFixed(1) + "' fill='" + (p[1] >= 0 ? "#2fbf71" : "#ff5c6c") + "' opacity='0.7' data-tip='" + esc(mon(p[0]) + ": " + (p[1] >= 0 ? "+" : "") + Math.round(p[1]) + "k jobs") + "'/>"; });
    s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#59606e'/>";
    s += "<path data-jb-line='yoy' d='" + yy.map(function (p, i) { return (i ? "L" : "M") + X(mt(p[0])).toFixed(1) + " " + Y2(p[1]).toFixed(1); }).join("") + "' fill='none' stroke='#ff9f43' stroke-width='1.5'/>";
    return s + "</svg>";
  }

  function breadthSvg(rows, w) {
    rows = rows || [];
    if (rows.length < 24) return "<p class='mut'>Too few months.</p>";
    w = w || 900;
    var H = 240, L = 40, R = 12, T = 12, B = 26, x0 = mt(rows[0][0]), x1 = mt(rows[rows.length - 1][0]);
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - v / 100); };
    var s = "<svg class='jb-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='breadth of hiring'>";
    [0, 25, 50, 75, 100].forEach(function (g) { s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(g).toFixed(1) + "' y2='" + Y(g).toFixed(1) + "' stroke='" + (g === 50 ? "#59606e" : "#1f232c") + "'" + (g === 50 ? " stroke-dasharray='4 3'" : "") + "/><text x='" + (L - 5) + "' y='" + (Y(g) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + g + "%</text>"; });
    for (var y = Math.ceil(x0 / 5) * 5; y <= x1; y += 5) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    var d = "";
    rows.forEach(function (r, i) { d += (i ? "L" : "M") + X(mt(r[0])).toFixed(1) + " " + Y(r[1]).toFixed(1); if (r[1] < 50) s += "<rect x='" + (X(mt(r[0])) - 1).toFixed(1) + "' y='" + Y(50).toFixed(1) + "' width='2' height='" + (Y(r[1]) - Y(50)).toFixed(1) + "' fill='#ff5c6c' opacity='0.35'/>"; });
    s += "<path data-jb-line='breadth' d='" + d + "' fill='none' stroke='#4da3ff' stroke-width='1.5'/>";
    var l = rows[rows.length - 1];
    s += "<circle cx='" + X(mt(l[0])).toFixed(1) + "' cy='" + Y(l[1]).toFixed(1) + "' r='3.5' fill='#4da3ff' data-tip='" + esc(mon(l[0]) + ": " + l[1].toFixed(0) + "% of industries hiring") + "'/>";
    return s + "</svg>";
  }

  function payHtml(doc) {
    var h = "<table class='jb-t' id='jb-pay-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Measure</th><th class='l'>Month</th><th>Latest</th><th>Month before</th><th>A year before</th><th>On a year</th></tr></thead><tbody>";
    (doc.other || []).forEach(function (r) {
      var f = function (v) { return v == null ? "–" : r.k === "pay" ? "$" + v.toFixed(2) : r.k === "hours" ? v.toFixed(1) + " h" : v.toFixed(1) + "%"; };
      var yr = r.k === "pay" ? pc(r.yoy, true) : (r.y1 == null ? "–" : "<span class='" + ((r.v - r.y1) > 0 ? (r.k === "rate" && /Unemployment/.test(r.n) ? "dn" : "up") : (r.k === "rate" && /Unemployment/.test(r.n) ? "up" : "dn")) + "'>" + (r.v - r.y1 >= 0 ? "+" : "") + (r.v - r.y1).toFixed(1) + (r.k === "hours" ? " h" : " pts") + "</span>");
      h += "<tr data-jb-o='" + esc(r.c) + "'><th class='l'>" + esc(r.n) + "</th><td class='l mut'>" + esc(mon(r.m)) + "</td><td>" + f(r.v) + "</td><td>" + f(r.prev) + "</td><td>" + f(r.y1) + "</td><td>" + yr + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function yearsSvg(rows, w) {
    rows = rows || [];
    if (rows.length < 10) return "<p class='mut'>Too few years.</p>";
    w = w || 900;
    var H = 240, L = 52, R = 10, T = 12, B = 26, bw = (w - L - R) / rows.length;
    var vs = rows.map(function (r) { return r.jobs; }), hi = Math.max.apply(null, vs), lo = Math.min(0, Math.min.apply(null, vs));
    var Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / ((hi - lo) || 1)); };
    var s = "<svg class='jb-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='jobs added each year'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + Math.round(gv).toLocaleString("en-US") + "k</text>"; }
    rows.forEach(function (r, i) {
      var x = L + i * bw, y = Y(Math.max(r.jobs, 0)), y0 = Y(Math.min(r.jobs, 0));
      s += "<rect data-jb-y='" + r.y + "' x='" + (x + 0.5).toFixed(1) + "' y='" + y.toFixed(1) + "' width='" + Math.max(1, bw - 1).toFixed(1) + "' height='" + Math.max(0.8, y0 - y).toFixed(1) + "' fill='" + (r.jobs < 0 ? "#ff5c6c" : "#2fbf71") + "' data-tip='" + esc(r.y + ": " + (r.jobs >= 0 ? "+" : "") + r.jobs.toLocaleString("en-US") + "k jobs" + (r.b3 == null ? "" : ", " + r.b3.toFixed(0) + "% of industries hiring on average")) + "'/>";
      if (r.y % 10 === 0) s += "<text x='" + (x + bw / 2).toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle' class='ax'>" + r.y + "</text>";
    });
    return s + "</svg>";
  }

  function testHtml(doc) {
    var t = doc.test; if (!t || !t.early) return "<p class='mut'>No test yet.</p>";
    var h = "<table class='jb-t' id='jb-test-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Period</th><th>Narrow months</th><th>Recession began within a year</th><th>Other months</th><th>Recession began within a year</th><th>S&amp;P 500 fell 10% within a year: narrow</th><th>Other</th></tr></thead><tbody>";
    [["early", "Looked at"], ["late", "Judged on"]].forEach(function (kk) { var x = t[kk[0]] || {}; h += "<tr data-jb-t='" + kk[0] + "'><th class='l'>" + kk[1] + " (" + esc(mon(x.from)) + " to " + esc(mon(x.to)) + ")</th><td>" + (x.on_n || 0) + "</td><td>" + (x.on_rec == null ? "–" : x.on_rec + "%") + "</td><td>" + (x.off_n || 0) + "</td><td>" + (x.off_rec == null ? "–" : x.off_rec + "%") + "</td><td>" + (x.on_fall == null ? "–" : x.on_fall + "%") + "</td><td>" + (x.off_fall == null ? "–" : x.off_fall + "%") + "</td></tr>"; });
    h += "</tbody></table>";
    var rec = t.verdict === "held up in both periods" ? "<b class='up'>Recessions: held up in both periods.</b> A recession began within a year at least 15 points more often after months when fewer than half of industries were hiring, before and after 2008." :
      t.verdict === "too few narrow months to judge" ? "<b class='am'>Recessions: too few narrow months to judge.</b>" : "<b class='am'>Recessions: no edge.</b> Narrow hiring did not come before recessions clearly more often in both periods; often it came once a recession had already begun.";
    var fall = t.verdict_fall === "held up in both periods" ? " <b class='up'>Falls: held up in both periods.</b> S&amp;P 500 falls of 10% followed narrow months at least 10 points more often." : " <b class='am'>Falls: no edge</b> for S&amp;P 500 falls of 10% within a year.";
    return "<p class='jb-note' style='font-size:13px;color:var(--tx)'>" + rec + fall + "</p>" + "<div class='jb-scroll'>" + h + "</div>";
  }

  function mount(win) {
    var d = win.document, doc = null, pick = TOTAL, since = "1996-01";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    function drawOne() {
      var r = row(doc, pick) || {};
      $("jb-one-h").innerHTML = esc(r.n || pick) + " <span class='jb-btns'>" + [["1996-01", "since 1996"], ["2016-01", "10 years"], ["", "all"]].map(function (b) { return "<button data-jb-since='" + b[0] + "' class='" + (b[0] === since ? "on" : "") + "'>" + b[1] + "</button>"; }).join("") + "</span>";
      $("jb-one").innerHTML = oneSvg(doc, pick, since, wd("jb-one"));
      d.body.setAttribute("data-jb-pick", pick);
    }
    d.addEventListener("click", function (e) {
      if (!doc) return;
      var sn = e.target.closest && e.target.closest("[data-jb-since]");
      if (sn) { since = sn.getAttribute("data-jb-since"); drawOne(); return; }
      var el = e.target.closest && e.target.closest("[data-jb-c]");
      if (!el) return;
      pick = el.getAttribute("data-jb-c"); drawOne();
      if ($("s-one")) $("s-one").scrollIntoView({ behavior: "smooth", block: "start" });
    });
    var tip = $("jb-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/jobs-breakdown.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("jobs " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("jb-status").textContent = "BLS figures to " + mon(j.newest) + " · " + ((j.counts || {}).items || 0) + " industries · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("jb-read").textContent = j.read || "";
      $("jb-tiles").innerHTML = tiles(j);
      $("jb-items").innerHTML = itemsHtml(j);
      $("jb-breadth").innerHTML = breadthSvg(j.breadth, wd("jb-breadth"));
      $("jb-pay").innerHTML = payHtml(j);
      $("jb-years").innerHTML = yearsSvg(j.years, wd("jb-years"));
      $("jb-test").innerHTML = testHtml(j);
      drawOne();
      d.body.setAttribute("data-jb-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-jb-ready", "error"); $("jb-status").textContent = "Could not read the jobs breakdown (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, itemsHtml: itemsHtml, oneSvg: oneSvg, breadthSvg: breadthSvg, payHtml: payHtml, yearsSvg: yearsSvg, testHtml: testHtml, unpack: unpack };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHJobs = api;
})(typeof window !== "undefined" ? window : globalThis);
