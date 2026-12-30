/* jh-cb-gold.js 1.1.0 - Central bank gold page (cb-gold.html): every central bank's gold from the IMF, monthly since 1950, in tonnes;
   who bought and sold over the last year, gold's share of each country's reserves, world holdings with net buying each year, and a
   test of whether heavy central bank buying came before gold rising. Reads /data/cb-gold.json from justhodl-cb-gold. 2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function t0(v) { return v == null || !isFinite(v) ? "–" : Math.round(v).toLocaleString("en-US"); }
  function sg(v) { if (v == null || !isFinite(v)) return "<span class='mut'>–</span>"; var r = Math.round(v * 10) / 10; return "<span class='" + (r > 0 ? "up" : r < 0 ? "dn" : "mut") + "'>" + (r > 0 ? "+" : "") + (Math.abs(r) >= 10 ? Math.round(r).toLocaleString("en-US") : r.toFixed(1)) + "</span>"; }
  function pc(v) { return v == null || !isFinite(v) ? "–" : v.toFixed(v >= 10 ? 0 : 1) + "%"; }

  function tiles(doc) {
    var w = doc.world || {}, b = (doc.buyers || [])[0], s = (doc.sellers || [])[0], p = (doc.price || []).slice(-1)[0];
    function tile(k, v, x) { return "<div class='cg-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("Central banks hold", t0(w.t) + " t", esc(w.month || "")) + tile("Change on a year", sg(w.c12) + " t", "five years " + sg(w.c60).replace(/<[^>]+>/g, "") + " t") +
      tile("Biggest buyer, 12 months", b ? esc(b.n) + " " + sg(b.c12) + " t" : "–", b ? esc(b.month) : "") + tile("Biggest seller, 12 months", s ? esc(s.n) + " " + sg(s.c12) + " t" : "none", s ? esc(s.month) : "") +
      tile("Gold price (from reserves)", p ? "$" + t0(p[1]) : "–", p ? esc(p[0]) + ", an ounce" : "");
  }

  function countriesHtml(doc) {
    var h = "<table class='cg-t' id='cg-co-t'><thead><tr><th class='l'>Country</th><th>Tonnes</th><th>Month</th><th>Change, 1 month</th><th>Change, 12 months</th><th>Change, 5 years</th><th>Since 2000</th>" +
      "<th>Share of world</th><th>Share of its reserves</th><th>Months buying in a row</th><th>Most ever (month)</th></tr></thead><tbody>";
    var rows = [doc.world].concat(doc.countries || []);
    rows.forEach(function (r, i) {
      if (!r) return;
      h += "<tr class='" + (i === 0 ? "bench" : "pick") + "' data-cg-c='" + esc(r.c) + "'><th class='l'>" + esc(r.n) + "</th><td>" + t0(r.t) + "</td><td class='mut'>" + esc(r.month) + "</td><td>" + sg(r.c1) + "</td><td>" + sg(r.c12) +
        "</td><td>" + sg(r.c60) + "</td><td>" + sg(r.since2000) + "</td><td>" + (i === 0 ? "100%" : pc(r.share_world)) + "</td><td>" + pc(r.share_res) + "</td><td>" + (r.streak || 0) + "</td><td>" + t0(r.peak_t) + " <span class='mut'>(" + esc(r.peak_m) + ")</span></td></tr>";
    });
    return h + "</tbody></table>";
  }

  function flowHtml(list, cls) {
    if (!list || !list.length) return "<p class='mut'>None in the last year.</p>";
    var mx = Math.max.apply(null, list.map(function (r) { return Math.abs(r.c12); })) || 1;
    return "<div class='cg-bars " + cls + "'>" + list.map(function (r) {
      return "<div class='cg-bar' data-cg-c='" + esc(r.c) + "'><span class='nm'>" + esc(r.n) + "</span><span class='bk'><i style='width:" + (100 * Math.abs(r.c12) / mx).toFixed(1) + "%'></i></span><span class='vl'>" + sg(r.c12) + " t</span></div>";
    }).join("") + "</div>";
  }

  /* line of tonnes by month; years marked; optional second axis line (price) */
  function lineSvg(pts, w, opt) {
    opt = opt || {};
    w = w || 900;
    var H = 240, L = 54, R = opt.price ? 54 : 12, T = 12, B = 24;
    pts = (pts || []).filter(function (p) { return p[1] != null; });
    if (pts.length < 12) return "<p class='mut'>Too few months.</p>";
    var lo = 0, hi = Math.max.apply(null, pts.map(function (p) { return p[1]; })) * 1.05 || 1, n = pts.length;
    var X = function (i) { return L + (w - L - R) * i / (n - 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='cg-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(opt.label || "gold held") + "'>";
    for (var g = 0; g <= 4; g++) { var gv = hi * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + t0(gv) + "</text>"; }
    var step = n > 600 ? 10 : n > 240 ? 5 : n > 60 ? 2 : 1, ly = "";
    pts.forEach(function (p, i) { var y = p[0].slice(0, 4); if (y !== ly && +y % step === 0) s += "<text x='" + X(i).toFixed(1) + "' y='" + (H - 6) + "' class='ax'>" + y + "</text>"; ly = y; });
    s += "<path data-cg-line='t' d='" + pts.map(function (p, i) { return (i ? "L" : "M") + X(i).toFixed(1) + " " + Y(p[1]).toFixed(1); }).join("") + "' fill='none' stroke='#e0b53a' stroke-width='1.8'/>";
    if (opt.price) {
      var at = {}; opt.price.forEach(function (p) { at[p[0]] = p[1]; });
      var pv = pts.map(function (p) { return at[p[0]] == null ? null : at[p[0]]; }), vals = pv.filter(function (v) { return v != null; });
      if (vals.length > 12) {
        var phi = Math.max.apply(null, vals) * 1.05, PY = function (v) { return T + (H - T - B) * (1 - v / phi); }, d = "", pen = false;
        pv.forEach(function (v, i) { if (v == null) { pen = false; return; } d += (pen ? "L" : "M") + X(i).toFixed(1) + " " + PY(v).toFixed(1); pen = true; });
        s += "<path data-cg-line='p' d='" + d + "' fill='none' stroke='#59606e' stroke-width='1.2' stroke-dasharray='4 3'/>";
        for (var q = 1; q <= 4; q++) s += "<text x='" + (w - R + 5) + "' y='" + (PY(phi * q / 4) + 4).toFixed(1) + "' class='ax'>$" + t0(phi * q / 4) + "</text>";
      }
    }
    return s + "</svg>";
  }

  /* net buying each year: bars, buying above the line, selling below */
  function yearsSvg(rows, w) {
    w = w || 900;
    rows = (rows || []).filter(function (r) { return r[1] != null; });
    if (rows.length < 5) return "<p class='mut'>Too few years.</p>";
    var H = 230, L = 50, R = 10, T = 12, B = 24, n = rows.length, bw = (w - L - R) / n;
    var mx = Math.max.apply(null, rows.map(function (r) { return Math.abs(r[1]); })) || 1, Y = function (v) { return T + (H - T - B) * (0.5 - v / (2 * mx)); };
    var s = "<svg class='cg-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='net buying each year'>";
    [-mx, -mx / 2, 0, mx / 2, mx].forEach(function (v) { s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(v).toFixed(1) + "' y2='" + Y(v).toFixed(1) + "' stroke='" + (v === 0 ? "#59606e" : "#1f232c") + "'/><text x='" + (L - 5) + "' y='" + (Y(v) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + t0(v) + "</text>"; });
    rows.forEach(function (r, i) {
      var x = L + i * bw, y0 = Y(0), y1 = Y(r[1]);
      s += "<rect data-cg-y='" + r[0] + "' x='" + (x + 0.5).toFixed(1) + "' y='" + Math.min(y0, y1).toFixed(1) + "' width='" + Math.max(1, bw - 1).toFixed(1) + "' height='" + Math.max(0.5, Math.abs(y1 - y0)).toFixed(1) + "' fill='" + (r[1] >= 0 ? "#2fbf71" : "#ff5c6c") + "' data-tip='" + r[0] + ": " + (r[1] > 0 ? "+" : "") + t0(r[1]) + " tonnes'/>";
      if (r[0] % 10 === 0) s += "<text x='" + x.toFixed(1) + "' y='" + (H - 6) + "' class='ax'>" + r[0] + "</text>";
    });
    return s + "</svg>";
  }

  function testHtml(doc) {
    var t = doc.test;
    if (!t) return "<p class='mut'>No gold price to test with.</p>";
    var h = "<table class='cg-t' id='cg-test-t'><thead><tr><th class='l'>Period</th><th>Months of heavy buying</th><th>Gold 12 months on</th><th>Higher</th><th>Any month</th><th>Higher</th></tr></thead><tbody>";
    [["early", "Rule set"], ["late", "Checked"]].forEach(function (p) {
      var x = t[p[0]] || {};
      h += "<tr data-cg-t='" + p[0] + "'><th class='l'>" + p[1] + ": " + esc(x.from || "") + " to " + esc(x.to || "") + "</th><td>" + (x.n || 0) + "</td><td>" + (x.avg12m == null ? "–" : (x.avg12m > 0 ? "+" : "") + x.avg12m.toFixed(1) + "%") + "</td><td>" + (x.up == null ? "–" : x.up + "%") +
        "</td><td>" + (x.all_avg12m == null ? "–" : (x.all_avg12m > 0 ? "+" : "") + x.all_avg12m.toFixed(1) + "%") + "</td><td>" + (x.all_up == null ? "–" : x.all_up + "%") + "</td></tr>";
    });
    return h + "</tbody></table><p class='cg-note'>Verdict: <b>" + esc(t.verdict) + "</b>. Heavy buying means central banks' net buying over the last 12 months was in the top fifth of all months up to then, so nothing later is used.</p>";
  }

  /* 1.1.0: reserves without gold by country (US dollars), world and groups first, then the largest; and the fastest falls over 6 months */
  function reservesHtml(doc) {
    var rs = doc.reserves || {};
    if (!rs.countries || !rs.countries.length) return "<p class='mut'>Reserves arrive with the next run.</p>";
    function bn(v) { return v == null || !isFinite(v) ? "–" : "$" + (Math.abs(v) >= 100 ? Math.round(v).toLocaleString("en-US") : v.toFixed(1)) + "B"; }
    function p1(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(1) + "%</span>"; }
    var h = "<table class='cg-t' id='cg-res-t'><thead><tr><th class='l'>Country</th><th>Reserves without gold</th><th>Change, 1 month</th><th>Change, 12 months</th><th>6 months</th><th>12 months</th><th>5 years</th><th>Below 12-month high</th><th class='l'>Month</th></tr></thead><tbody>";
    (rs.groups || []).concat(rs.countries).forEach(function (r) {
      h += "<tr class='" + (r.group ? "bench" : "") + "' data-cg-r='" + esc(r.c) + "'><th class='l'>" + esc(r.n) + (r.falling ? " <span class='dn'>falling</span>" : "") + "</th><td>" + bn(r.bn) + "</td><td>" + bn(r.c1) + "</td><td>" + bn(r.c12) + "</td><td>" + p1(r.p6) + "</td><td>" + p1(r.p12) + "</td><td>" + p1(r.p60) + "</td><td>" + p1(r.dd) + "</td><td class='l mut'>" + esc(r.month) + "</td></tr>";
    });
    h += "</tbody></table>";
    var f = (rs.falling || []).filter(function (r) { return r.p6 < 0; });
    var fl = f.length ? f.map(function (r) { return "<div class='cg-bar sell' data-cg-rf='" + esc(r.c) + "'><span class='nm'>" + esc(r.n) + "</span><span class='bk'><i style='width:" + Math.min(100, Math.abs(r.p6) * 3).toFixed(0) + "%'></i></span><span class='vl'>" + r.p6.toFixed(1) + "%</span></div>"; }).join("") : "<p class='mut'>No country of $5B or more lost reserves over 6 months.</p>";
    return "<h3>Falling fastest over 6 months <span class='mut'>countries holding $5B or more; a fall can mean selling dollars to hold up the currency</span></h3>" + fl + "<div class='cg-scroll' style='margin-top:10px'>" + h + "</div>";
  }

  function mount(win) {
    var d = win.document, doc = null, pick = "G001";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    function drawOne() {
      var r = pick === "G001" ? doc.world : (doc.countries || []).filter(function (x) { return x.c === pick; })[0];
      var pts = pick === "G001" ? doc.world_line : (doc.lines || {})[pick];
      $("cg-one-h").textContent = (r ? r.n : pick) + ": gold held, tonnes" + (pick === "G001" ? " (dashed: gold price an ounce, right)" : "");
      $("cg-one").innerHTML = pts ? lineSvg(pts, wd("cg-one"), { price: pick === "G001" ? doc.price : null, label: (r ? r.n : pick) + " gold held" }) : "<p class='mut'>This country's monthly line is kept only for the 40 largest holders.</p>";
      d.body.setAttribute("data-cg-pick", pick);
    }
    d.addEventListener("click", function (e) {
      var el = e.target.closest && e.target.closest("[data-cg-c]");
      if (!el || !doc) return;
      pick = el.getAttribute("data-cg-c");
      drawOne();
      if ($("s-one")) $("s-one").scrollIntoView({ behavior: "smooth", block: "start" });
    });
    var tip = $("cg-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 260) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/cb-gold.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("gold " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("cg-status").textContent = "IMF figures to " + ((j.world || {}).month || "?") + " · " + (j.countries || []).length + " countries · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("cg-read").textContent = j.read || "";
      $("cg-tiles").innerHTML = tiles(j);
      $("cg-buy").innerHTML = flowHtml(j.buyers, "buy");
      $("cg-sell").innerHTML = flowHtml(j.sellers, "sell");
      $("cg-years").innerHTML = yearsSvg(j.world_years, wd("cg-years"));
      $("cg-co").innerHTML = countriesHtml(j);
      $("cg-test").innerHTML = testHtml(j);
      if ($("cg-res")) $("cg-res").innerHTML = reservesHtml(j);
      drawOne();
      d.body.setAttribute("data-cg-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-cg-ready", "error"); $("cg-status").textContent = "Could not read the central bank gold book (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, reservesHtml: reservesHtml, tiles: tiles, countriesHtml: countriesHtml, flowHtml: flowHtml, lineSvg: lineSvg, yearsSvg: yearsSvg, testHtml: testHtml };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHCbGold = api;
})(typeof window !== "undefined" ? window : globalThis);
