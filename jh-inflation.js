/* jh-inflation.js 1.0.0 - Inflation breakdown page (inflation.html): US consumer prices by component from the BLS, the hottest and
   coolest items, how wide inflation is (breadth), the Fed's price gauges, every year since 1977, and a test of breadth against core
   inflation. Reads /data/inflation-breakdown.json from justhodl-inflation-breakdown. 2026-12-30. jh-reskin-skip */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function p(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v >= 4 ? "dn" : v < 0 ? "up" : v >= 2.5 ? "am" : "") + "'>" + v.toFixed(1) + "%</span>"; }
  function pt(v) { return v == null || !isFinite(v) ? "–" : v.toFixed(1) + "%"; }
  function mt(m) { return +m.slice(0, 4) + (+m.slice(5, 7) - 0.5) / 12; }
  function SECNAME(s) { return s; }

  function tiles(doc) {
    var by = {}; (doc.rows || []).forEach(function (r) { by[r.c] = r; });
    var br = (doc.breadth || []).slice(-1)[0] || {}, g = {}; (doc.gauges || []).forEach(function (x) { g[x.id] = x; });
    function tile(k, v, x) { return "<div class='ib-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    function one(c, k) { var r = by[c] || {}; return tile(k, pt(r.yoy), "on a year to " + esc(r.month || "?") + "; 3 months at an annual rate " + pt(r.m3) + "; a year earlier " + pt(r.yoy_1y_ago)); }
    return one("SA0", "All items") + one("SA0L1E", "Core (less food and energy)") + one("SASL2RS", "Services less shelter") + one("SAH1", "Shelter") +
      tile("Items rising faster than 4%", br.hot == null ? "–" : br.hot.toFixed(0) + "%", (br.acc == null ? "" : br.acc.toFixed(0) + "% speeding up; ") + "middle item " + pt(br.mid)) +
      tile("Core PCE (the Fed's target)", pt((g.PCEPILFE || {}).yoy), "to " + esc((g.PCEPILFE || {}).month || "?") + "; target 2%");
  }

  function itemsHtml(doc) {
    var h = "<table class='ib-t' id='ib-items-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Item</th><th>On a year</th><th>3 months ago</th><th>A year ago</th><th>1 month</th><th>3 months</th><th>6 months</th><th class='l'>Where in its history since 1996</th><th>Average since 1996</th><th class='l'>Month</th></tr></thead><tbody>";
    var sec = null;
    (doc.rows || []).forEach(function (r) {
      if (r.sec !== sec) { sec = r.sec; h += "<tr class='sec'><th class='l' colspan='10'>" + esc(SECNAME(sec)) + "</th></tr>"; }
      h += "<tr class='pick" + (r.c === "SA0" ? " bench" : "") + "' data-ib-c='" + esc(r.c) + "'><th class='l l" + r.lv + "'>" + esc(r.n) + "</th><td>" + p(r.yoy) + "</td><td>" + p(r.yoy_3m_ago) + "</td><td>" + p(r.yoy_1y_ago) +
        "</td><td>" + p(r.m1) + "</td><td>" + p(r.m3) + "</td><td>" + p(r.m6) + "</td><td class='l'>" + (r.pct == null ? "–" : "<span class='ib-pct'><i style='width:" + r.pct + "%'></i></span>" + r.pct + " of 100") +
        "</td><td>" + pt(r.avg) + "</td><td class='l mut'>" + esc(r.month) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function lineSvg(series, w, opts) {
    w = w || 900; opts = opts || {};
    var all = []; series.forEach(function (s) { (s.pts || []).forEach(function (q) { all.push(q); }); });
    if (all.length < 6) return "<p class='mut'>Too few months.</p>";
    var H = opts.h || 280, L = 44, R = 12, T = 14, B = 26;
    var x0 = Math.min.apply(null, all.map(function (q) { return mt(q[0]); })), x1 = Math.max.apply(null, all.map(function (q) { return mt(q[0]); }));
    var vs = all.map(function (q) { return q[1]; }).concat(opts.zero === false ? [] : [0]);
    var lo = Math.min.apply(null, vs), hi = Math.max.apply(null, vs); if (opts.lo != null) lo = opts.lo; if (opts.hi != null) hi = opts.hi; if (hi - lo < 1) hi = lo + 1;
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='ib-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(opts.label || "price changes") + "'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(gv === Math.round(gv) ? 0 : 1) + "</text>"; }
    var step = (x1 - x0) > 30 ? 5 : (x1 - x0) > 10 ? 2 : 1;
    for (var y = Math.ceil(x0 / step) * step; y <= x1; y += step) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    if (lo < 0 && hi > 0) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#59606e'/>";
    if (opts.flat != null) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(opts.flat).toFixed(1) + "' y2='" + Y(opts.flat).toFixed(1) + "' stroke='#59606e' stroke-dasharray='5 4'/>";
    series.forEach(function (sr) {
      var pts = sr.pts || []; if (pts.length < 2) return;
      s += "<path data-ib-line='" + esc(sr.k) + "' d='" + pts.map(function (q, i) { return (i ? "L" : "M") + X(mt(q[0])).toFixed(1) + " " + Y(q[1]).toFixed(1); }).join("") + "' fill='none' stroke='" + sr.c + "' stroke-width='" + (sr.w || 1.6) + "'/>";
      var lp = pts[pts.length - 1];
      s += "<circle cx='" + X(mt(lp[0])).toFixed(1) + "' cy='" + Y(lp[1]).toFixed(1) + "' r='3.5' fill='" + sr.c + "' data-tip='" + esc(sr.n + ", " + lp[0] + ": " + lp[1].toFixed(1) + "%") + "'/>";
    });
    return s + "</svg>";
  }

  function barsHtml(rows, kind) {
    var mx = Math.max.apply(null, (rows || []).map(function (r) { return Math.abs(r.yoy || 0); }).concat([1]));
    return (rows || []).map(function (r) {
      return "<div class='ib-bar " + kind + "' data-ib-c='" + esc(r.c) + "'><span class='nm'>" + esc(r.n) + "</span><span class='bk'><i style='width:" + (100 * Math.abs(r.yoy || 0) / mx).toFixed(0) + "%'></i></span><span class='vl'>" + (r.yoy == null ? "–" : r.yoy.toFixed(1) + "%") + "</span></div>";
    }).join("") || "<p class='mut'>None.</p>";
  }

  function gaugesHtml(doc) {
    var h = "<table class='ib-t' id='ib-g-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Gauge</th><th>Over a year</th><th>Last 3 months, annual rate</th><th>A year ago</th><th class='l'>Month</th></tr></thead><tbody>";
    (doc.gauges || []).forEach(function (g) { h += "<tr class='pick' data-ib-g='" + esc(g.id) + "'><th class='l'>" + esc(g.n) + "</th><td>" + p(g.yoy) + "</td><td>" + p(g.m3) + "</td><td>" + p(g.yoy_1y_ago) + "</td><td class='l mut'>" + esc(g.month) + "</td></tr>"; });
    return h + "</tbody></table>";
  }

  function yearsSvg(rows, w) {
    rows = (rows || []).filter(function (r) { return r.y >= 1977; });
    if (rows.length < 5) return "<p class='mut'>Too few years.</p>";
    w = w || 900;
    var H = 260, L = 40, R = 10, T = 12, B = 26, bw = (w - L - R) / rows.length;
    var vs = []; rows.forEach(function (r) { vs.push(r.SA0); if (r.SA0L1E != null) vs.push(r.SA0L1E); });
    var lo = Math.min(0, Math.min.apply(null, vs)), hi = Math.max.apply(null, vs) * 1.08;
    var Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var s = "<svg class='ib-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='consumer prices each year'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(0) + "</text>"; }
    var path = "";
    rows.forEach(function (r, i) {
      var x = L + i * bw, y = Y(Math.max(r.SA0, 0)), y0 = Y(Math.min(r.SA0, 0));
      s += "<rect data-ib-y='" + r.y + "' x='" + (x + 1).toFixed(1) + "' y='" + y.toFixed(1) + "' width='" + Math.max(1, bw - 2).toFixed(1) + "' height='" + Math.max(1, y0 - y).toFixed(1) + "' fill='" + (r.SA0 >= 4 ? "#ff5c6c" : r.SA0 < 0 ? "#2fbf71" : "#7a8194") + "' data-tip='" + esc(r.y + ": all items " + pt(r.SA0) + ", core " + pt(r.SA0L1E) + ", shelter " + pt(r.SAH1) + ", services less shelter " + pt(r.SASL2RS)) + "'/>";
      if (r.SA0L1E != null) path += (path ? "L" : "M") + (x + bw / 2).toFixed(1) + " " + Y(r.SA0L1E).toFixed(1);
      if (r.y % 5 === 0) s += "<text x='" + (x + bw / 2).toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle' class='ax'>" + r.y + "</text>";
    });
    s += "<path d='" + path + "' fill='none' stroke='#ff9f43' stroke-width='1.8'/>";
    return s + "</svg>";
  }

  function testHtml(doc) {
    var t = doc.test;
    if (!t || !t.early) return "<p class='mut'>No test yet.</p>";
    var h = "<table class='ib-t' id='ib-test-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Period</th><th>Months</th><th>Core higher 6 months on, any month</th><th>Months with wide speeding up</th><th>Core higher after them</th><th>Months with narrow</th><th>Core lower after them</th></tr></thead><tbody>";
    [["early", "Rule looked at"], ["late", "Judged on"]].forEach(function (k) {
      var x = t[k[0]] || {};
      h += "<tr data-ib-t='" + k[0] + "'><th class='l'>" + k[1] + " (" + esc(x.from || "?") + " to " + esc(x.to || "?") + ")</th><td>" + (x.n || 0) + "</td><td>" + (x.base_up == null ? "–" : x.base_up + "%") + "</td><td>" + (x.n_wide || 0) + "</td><td>" + (x.up_after_wide == null ? "–" : x.up_after_wide + "%") +
        "</td><td>" + (x.n_narrow || 0) + "</td><td>" + (x.down_after_narrow == null ? "–" : x.down_after_narrow + "%") + "</td></tr>";
    });
    h += "</tbody></table>";
    function side(x, yes, no) { return x === "held up in both periods" ? "<b class='up'>" + yes + "</b>" : x === "no edge" ? "<b class='am'>" + no + "</b>" : "<b class='mut'>Too few months to judge.</b>"; }
    var v = side(t.wide, "Wide speeding up came before higher core inflation more often than any month, before and after 2000.", "Wide speeding up did not call higher core inflation 6 months later better than any month.") + " " +
      side(t.narrow, "Narrow speeding up (under 40% of items) came before lower core inflation more often than any month, before and after 2000.", "Narrow speeding up did not call lower core inflation better than any month.") +
      " A test on the past; read it as a lean, not a promise.";
    return "<p class='ib-note' style='font-size:13px;color:var(--tx)'>" + v + "</p>" + h;
  }

  function mount(win) {
    var d = win.document, doc = null, pick = "SA0", gpick = "PCEPILFE";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    function drawOne() {
      var r = (doc.rows || []).filter(function (x) { return x.c === pick; })[0] || {};
      var yo = (doc.lines || {})[pick] || [], m3 = (doc.m3 || {})[pick] || [];
      $("ib-one-h").textContent = (r.n || pick) + ": change on a year since " + ((yo[0] || [""])[0].slice(0, 4) || "?");
      var ser = [{ k: "yoy", n: "On a year", c: "#ff9f43", pts: yo, w: 1.8 }];
      if (m3.length) ser.push({ k: "m3", n: "3 months, annual rate", c: "#4da3ff", pts: m3, w: 1.1 });
      $("ib-one").innerHTML = lineSvg(ser, wd("ib-one"), { flat: r.avg, label: (r.n || pick) + " price changes" });
      d.body.setAttribute("data-ib-pick", pick);
    }
    function drawGauge() {
      var g = (doc.gauges || []).filter(function (x) { return x.id === gpick; })[0];
      $("ib-gbtn").innerHTML = (doc.gauges || []).map(function (x) { return "<button data-ib-g='" + esc(x.id) + "' class='" + (x.id === gpick ? "on" : "") + "'>" + esc(x.n.replace(/ \(.*\)$/, "")) + "</button>"; }).join("");
      $("ib-gline").innerHTML = g ? lineSvg([{ k: "g", n: g.n, c: "#ff9f43", pts: g.line, w: 1.7 }], wd("ib-gline"), { flat: 2, label: g.n }) : "";
    }
    d.addEventListener("click", function (e) {
      if (!doc) return;
      var g = e.target.closest && e.target.closest("[data-ib-g]");
      if (g) { gpick = g.getAttribute("data-ib-g"); drawGauge(); return; }
      var el = e.target.closest && e.target.closest("[data-ib-c]");
      if (!el) return;
      pick = el.getAttribute("data-ib-c"); drawOne();
      if ($("s-one")) $("s-one").scrollIntoView({ behavior: "smooth", block: "start" });
    });
    var tip = $("ib-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 300) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/inflation-breakdown.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("inflation " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("ib-status").textContent = "BLS figures to " + (j.newest || "?") + " · " + ((j.counts || {}).items || 0) + " items · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("ib-read").textContent = j.read || "";
      $("ib-tiles").innerHTML = tiles(j);
      $("ib-items").innerHTML = itemsHtml(j);
      $("ib-hot").innerHTML = barsHtml(j.hottest, "sell");
      $("ib-cool").innerHTML = barsHtml(j.coolest, "buy");
      var br = (j.breadth || []).filter(function (x) { return x.m >= "1978-01"; });
      $("ib-breadth").innerHTML = lineSvg([{ k: "hot", n: "Rising faster than 4%", c: "#ff5c6c", pts: br.map(function (x) { return [x.m, x.hot]; }) },
        { k: "acc", n: "Speeding up", c: "#4da3ff", pts: br.filter(function (x) { return x.acc != null; }).map(function (x) { return [x.m, x.acc]; }), w: 1 }], wd("ib-breadth"), { lo: 0, hi: 100, label: "breadth of inflation" });
      $("ib-gauges").innerHTML = gaugesHtml(j);
      drawGauge();
      $("ib-years").innerHTML = yearsSvg(j.years, wd("ib-years"));
      $("ib-test").innerHTML = testHtml(j);
      drawOne();
      d.body.setAttribute("data-ib-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-ib-ready", "error"); $("ib-status").textContent = "Could not read the inflation breakdown (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, itemsHtml: itemsHtml, lineSvg: lineSvg, barsHtml: barsHtml, gaugesHtml: gaugesHtml, yearsSvg: yearsSvg, testHtml: testHtml };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHInflation = api;
})(typeof window !== "undefined" ? window : globalThis);
