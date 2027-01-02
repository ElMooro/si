/* jh-bankruptcy.js 1.0.0 - Bankruptcy monitor page (bankruptcy.html): public companies that told the SEC they filed for bankruptcy
   (form 8-K Item 1.03) since 2004, the newest cases, month by month with the 12-month count, industries, every year and a warning test.
   Reads /data/bankruptcy-monitor.json from justhodl-bankruptcy-monitor. 2026-12-31. jh-reskin-skip */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function sg(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "dn" : v < 0 ? "up" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(0) + "%</span>"; }
  function mon(m) { if (!m) return "–"; var n = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return n[+m.slice(5, 7) - 1] + " " + m.slice(0, 4); }
  function day(d) { return d ? mon(d.slice(0, 7)).replace(" ", " " + (+d.slice(8, 10)) + ", ") : "–"; }
  function filing(f) { return "https://www.sec.gov/Archives/edgar/data/" + encodeURIComponent(f.cik || "") + "/" + String(f.adsh || "").replace(/-/g, "") + "/"; }
  function last12(doc) { var m = (doc.months || []).filter(function (x) { return x.s12 != null; }); return m[m.length - 1] || {}; }

  function tiles(doc) {
    var r = last12(doc), ms = doc.months || [], y = (doc.years || []), peak = y.reduce(function (a, b) { return b.n > (a.n || 0) ? b : a; }, {});
    var cur = ms[ms.length - 1] || {}, prev = ms[ms.length - 2] || {};
    var s = (doc.sectors || [])[0] || {};
    function tile(k, v, x) { return "<div class='bk-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("Last 12 months", r.s12 == null ? "–" : String(r.s12), "public companies; " + (r.yoy == null ? "–" : (r.yoy > 0 ? "+" : "") + r.yoy.toFixed(0) + "%") + " on a year") +
      tile(esc(mon(cur.m)) + " so far", String(cur.n == null ? "–" : cur.n), esc(mon(prev.m)) + ": " + (prev.n == null ? "–" : prev.n)) +
      tile("Most cases, last 12 months", esc(s.sec || "–"), s.n == null ? "" : s.n + " cases, " + s.prev + " the year before") +
      tile("Worst year", String(peak.y || "–"), peak.n ? peak.n + " cases" : "") +
      tile("Since 2004", String((doc.counts || {}).cases || "–"), "cases in all");
  }

  function recentHtml(doc) {
    var r = doc.recent || [];
    if (!r.length) return "<p class='mut'>No case in the last four months.</p>";
    var h = "<table class='bk-t' id='bk-recent-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Filed</th><th class='l'>Company</th><th class='l'>Ticker</th><th class='l'>Industry</th><th class='l'>State</th></tr></thead><tbody>";
    r.forEach(function (f) { h += "<tr data-bk-c='" + esc(f.cik) + "'><td class='l'>" + esc(day(f.d)) + "</td><th class='l'><a href='" + esc(filing(f)) + "' target='_blank' rel='noopener'>" + esc(f.n) + "</a></th><td class='l'>" + esc(f.t || "–") + "</td><td class='l'>" + esc(f.sec) + "</td><td class='l mut'>" + esc(f.st || "") + "</td></tr>"; });
    return h + "</tbody></table>";
  }

  function monthsSvg(rows, w) {
    rows = rows || [];
    if (rows.length < 24) return "<p class='mut'>Too few months.</p>";
    w = w || 900;
    var H = 260, L = 40, R = 44, T = 12, B = 26, bw = (w - L - R) / rows.length;
    var hi = Math.max.apply(null, rows.map(function (r) { return r.n; })) || 1, hs = Math.max.apply(null, rows.map(function (r) { return r.s12 || 0; })) || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / hi); }, Ys = function (v) { return T + (H - T - B) * (1 - v / hs); };
    var s = "<svg class='bk-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='bankruptcy cases each month'>";
    for (var g = 0; g <= 4; g++) { s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(hi * g / 4).toFixed(1) + "' y2='" + Y(hi * g / 4).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(hi * g / 4) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + Math.round(hi * g / 4) + "</text><text x='" + (w - R + 4) + "' y='" + (Ys(hs * g / 4) + 4).toFixed(1) + "' class='ax'>" + Math.round(hs * g / 4) + "</text>"; }
    var d = "";
    rows.forEach(function (r, i) {
      var x = L + i * bw;
      s += "<rect data-bk-m='" + r.m + "' x='" + x.toFixed(1) + "' y='" + Y(r.n).toFixed(1) + "' width='" + Math.max(0.6, bw - 0.4).toFixed(1) + "' height='" + Math.max(0, H - B - Y(r.n)).toFixed(1) + "' fill='#ff5c6c' opacity='0.6' data-tip='" + esc(mon(r.m) + ": " + r.n + " new cases" + (r.s12 == null ? "" : "; " + r.s12 + " in 12 months") + (r.yoy == null ? "" : ", " + (r.yoy > 0 ? "+" : "") + r.yoy + "% on a year")) + "'/>";
      if (r.s12 != null) d += (d ? "L" : "M") + (x + bw / 2).toFixed(1) + " " + Ys(r.s12).toFixed(1);
      if (r.m.slice(5) === "01" && +r.m.slice(0, 4) % 2 === 0) s += "<text x='" + x.toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + r.m.slice(0, 4) + "</text>";
    });
    s += "<path data-bk-line='s12' d='" + d + "' fill='none' stroke='#e8ebf1' stroke-width='1.6'/>";
    return s + "</svg>";
  }

  function sectorsHtml(doc) {
    var r = doc.sectors || [];
    if (!r.length) return "<p class='mut'>No cases in the last two years.</p>";
    var mx = Math.max.apply(null, r.map(function (x) { return Math.max(x.n, x.prev); })) || 1;
    var h = "<table class='bk-t' id='bk-sec-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Industry</th><th>Last 12 months</th><th>The 12 before</th><th class='l' style='width:45%'></th></tr></thead><tbody>";
    r.forEach(function (x) { h += "<tr data-bk-s='" + esc(x.sec) + "'><th class='l'>" + esc(x.sec) + "</th><td>" + x.n + "</td><td class='mut'>" + x.prev + "</td><td class='l'><span style='display:inline-block;height:9px;border-radius:2px;background:#ff5c6c;width:" + (100 * x.n / mx).toFixed(1) + "%'></span><br><span style='display:inline-block;height:5px;border-radius:2px;background:#59606e;width:" + (100 * x.prev / mx).toFixed(1) + "%'></span></td></tr>"; });
    return h + "</tbody></table>";
  }

  function yearsSvg(rows, w) {
    rows = rows || [];
    if (rows.length < 5) return "<p class='mut'>Too few years.</p>";
    w = w || 900;
    var H = 220, L = 40, R = 10, T = 12, B = 26, bw = (w - L - R) / rows.length, hi = Math.max.apply(null, rows.map(function (r) { return r.n; })) || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / hi); };
    var s = "<svg class='bk-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='bankruptcy cases each year'>";
    rows.forEach(function (r, i) {
      var x = L + i * bw;
      s += "<rect data-bk-y='" + r.y + "' x='" + (x + 1).toFixed(1) + "' y='" + Y(r.n).toFixed(1) + "' width='" + Math.max(1, bw - 2).toFixed(1) + "' height='" + Math.max(0.5, H - B - Y(r.n)).toFixed(1) + "' fill='#ff5c6c' opacity='0.75' data-tip='" + r.y + ": " + r.n + " cases'/>";
      s += "<text x='" + (x + bw / 2).toFixed(1) + "' y='" + (Y(r.n) - 3).toFixed(1) + "' text-anchor='middle' class='ax'>" + r.n + "</text>";
      if (r.y % 2 === 0) s += "<text x='" + (x + bw / 2).toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle' class='ax'>" + r.y + "</text>";
    });
    return s + "</svg>";
  }

  function testHtml(doc) {
    var t = doc.test; if (!t || !t.early) return "<p class='mut'>No test yet.</p>";
    var h = "<table class='bk-t' id='bk-test-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Period</th><th>Months with a rising count</th><th>S&amp;P 500 fell 10% within a year after them</th><th>Other months</th><th>Fell 10% after them</th></tr></thead><tbody>";
    [["early", "Looked at"], ["late", "Judged on"]].forEach(function (k) { var x = t[k[0]] || {}; h += "<tr data-bk-t='" + k[0] + "'><th class='l'>" + k[1] + " (" + esc(mon(x.from)) + " to " + esc(mon(x.to)) + ")</th><td>" + (x.on || 0) + "</td><td>" + (x.on_hit == null ? "–" : x.on_hit + "%") + "</td><td>" + (x.off || 0) + "</td><td>" + (x.off_hit == null ? "–" : x.off_hit + "%") + "</td></tr>"; });
    h += "</tbody></table>";
    var v = t.verdict === "held up in both periods" ? "<b class='up'>Held up in both periods.</b> Falls of 10% came at least 10 points more often after a rising count than after other months, before and after 2015." :
      t.verdict === "too few rising months to judge" ? "<b class='am'>Too few months to judge.</b> The count rose fast too rarely to test it fairly." :
      "<b class='am'>No edge.</b> A rising count did not come before S&amp;P 500 falls more often than other months. Bankruptcies mostly follow a downturn: they peak after the market has already fallen, so the count tells you how deep the damage went, not what comes next.";
    return "<p class='bk-note' style='font-size:13px;color:var(--tx)'>" + v + "</p>" + "<div class='bk-scroll'>" + h + "</div>";
  }

  function mount(win) {
    var d = win.document;
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    var tip = $("bk-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/bankruptcy-monitor.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("bankruptcy monitor " + r.status); return r.json(); }).then(function (j) {
      $("bk-status").textContent = "SEC filings to " + day(j.newest) + " · " + ((j.counts || {}).cases || 0) + " cases since 2004 · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("bk-read").textContent = j.read || "";
      $("bk-tiles").innerHTML = tiles(j);
      $("bk-recent").innerHTML = recentHtml(j);
      $("bk-months").innerHTML = monthsSvg(j.months, wd("bk-months"));
      $("bk-sectors").innerHTML = sectorsHtml(j);
      $("bk-years").innerHTML = yearsSvg(j.years, wd("bk-years"));
      $("bk-test").innerHTML = testHtml(j);
      d.body.setAttribute("data-bk-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-bk-ready", "error"); $("bk-status").textContent = "Could not read the bankruptcy monitor (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, recentHtml: recentHtml, monthsSvg: monthsSvg, sectorsHtml: sectorsHtml, yearsSvg: yearsSvg, testHtml: testHtml };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHBankruptcy = api;
})(typeof window !== "undefined" ? window : globalThis);
