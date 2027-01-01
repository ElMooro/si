/* jh-filing-words.js 1.1.0 - Filing word trends page (filing-words.html): how often US public companies bring up 22 words and phrases
   (recession, layoffs, tariffs, supply chain, material weakness, artificial intelligence ...) in their 10-K, 10-Q and 8-K filings, month by
   month since 2001, up to three words on one chart beside the S&P 500, who uses each word most, a search of every filing and a test.
   Reads /data/filing-words.json from justhodl-filing-words. 2027-01-01. jh-reskin-skip */
(function (root) {
  "use strict";
  var COLORS = ["#4da3ff", "#ff9f43", "#c77dff"];
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function f(v, d) { return v == null || !isFinite(v) ? "–" : Number(v).toFixed(d == null ? 1 : d); }
  function mon(m) { if (!m) return "–"; var n = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return n[+m.slice(5, 7) - 1] + " " + m.slice(0, 4); }
  function yoy(v, kind) {
    if (v == null || !isFinite(v)) return "<span class='mut'>–</span>";
    var bad = kind === "warn" ? v > 0 : kind === "good" ? v < 0 : false, good = kind === "warn" ? v < 0 : kind === "good" ? v > 0 : false;
    return "<span class='" + (bad ? "dn" : good ? "up" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(0) + "%</span>";
  }
  function roll(a, k) { var o = []; for (var i = 0; i < a.length; i++) { var w = a.slice(Math.max(0, i - k + 1), i + 1).filter(function (x) { return x != null; }); o.push(w.length === k ? w.reduce(function (p, q) { return p + q; }, 0) / k : null); } return o; }
  function verdictHtml(v) {
    var c = /held up/.test(v) ? "up" : /one period/.test(v) ? "am" : "mut";
    return "<span class='" + c + "'>" + esc(v) + "</span>";
  }

  function spark(vals, w, h, col) {
    var v = roll(vals || [], 3), pts = [], hi = -Infinity, lo = Infinity;
    v.forEach(function (x) { if (x != null) { hi = Math.max(hi, x); lo = Math.min(lo, x); } });
    if (!isFinite(hi)) return "";
    if (hi === lo) hi = lo + 1;
    v.forEach(function (x, i) { if (x != null) pts.push((i / (v.length - 1) * w).toFixed(1) + "," + (h - 1 - (x - lo) / (hi - lo) * (h - 2)).toFixed(1)); });
    return "<svg width='" + w + "' height='" + h + "' viewBox='0 0 " + w + " " + h + "' style='vertical-align:middle'><polyline fill='none' stroke='" + (col || "#8a91a0") + "' stroke-width='1.2' points='" + pts.join(" ") + "'/></svg>";
  }

  function tiles(doc) {
    var rows = doc.rows || [], warn = rows.filter(function (r) { return r.kind === "warn"; });
    var up = warn.filter(function (r) { return r.rising; }), most = warn.filter(function (r) { return r.yoy != null; }).sort(function (a, b) { return b.yoy - a.yoy; })[0] || {};
    var ai = rows.filter(function (r) { return r.id === "ai"; })[0] || {};
    var held = rows.filter(function (r) { return /both periods/.test((r.test || {}).verdict || ""); });
    function tile(k, v, x) { return "<div class='fw-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("Warning words rising", up.length + " of " + warn.length, "used 25% more than a year ago") +
      tile("Most up on a year", esc(most.name || "–"), most.yoy == null ? "" : (most.yoy > 0 ? "+" : "") + most.yoy.toFixed(0) + "%, " + f(most.now) + " per 1,000 filings") +
      tile("Artificial intelligence", f(ai.now) + " per 1,000", ai.rank == null ? "" : "higher than in " + ai.rank + "% of months since 2001") +
      tile("Signals that held up", String(held.length), held.length ? held.map(function (r) { return esc(r.name); }).join(", ") : "none in both periods") +
      tile("Counted through", esc(mon(doc.through)), (doc.base || []).slice(-1)[0] ? (doc.base || []).slice(-1)[0].toLocaleString("en-US") + " filings that month" : "");
  }

  function tableHtml(doc, picked) {
    var h = "<table class='fw-t' data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1'><thead><tr><th class='l'>Word or phrase</th><th>Per 1,000 filings</th><th>On a year</th><th>Rank since 2001</th><th class='l'>Since 2001</th><th class='l'>Test against the S&amp;P 500</th></tr></thead><tbody>";
    (doc.groups || []).forEach(function (g) {
      h += "<tr class='grp'><th colspan='6' class='l'>" + esc(g) + "</th></tr>";
      (doc.rows || []).filter(function (r) { return r.group === g; }).forEach(function (r) {
        var on = picked.indexOf(r.id), col = on >= 0 ? COLORS[on] : null;
        h += "<tr class='pick" + (on >= 0 ? " on" : "") + "' data-fw='" + esc(r.id) + "'><th class='l'>" + (col ? "<i class='dot' style='background:" + col + "'></i>" : "<i class='dot'></i>") + esc(r.name) + "</th><td>" + f(r.now) + "</td><td>" + yoy(r.yoy, r.kind) + "</td><td><span class='fw-pct'><i style='width:" + (r.rank || 0) + "%'></i></span>" + (r.rank == null ? "–" : r.rank) + "</td><td class='l'>" + spark((doc.series || {})[r.id], 120, 22, col) + "</td><td class='l'>" + verdictHtml((r.test || {}).verdict || "") + "</td></tr>";
      });
    });
    return h + "</tbody></table>";
  }

  function chartSvg(doc, picked, w) {
    var ms = doc.months || [], n = ms.length;
    if (n < 24 || !picked.length) return "<p class='mut'>Press up to three words in the table to draw them here.</p>";
    w = w || 1000;
    var H = 320, L = 46, R = 56, T = 14, B = 26;
    var lines = picked.map(function (id) { return roll((doc.series || {})[id] || [], 3); });
    var hi = 0; lines.forEach(function (v) { v.forEach(function (x) { if (x != null && x > hi) hi = x; }); });
    hi = hi || 1;
    var sp = doc.spx || [], lg = sp.map(function (x) { return x ? Math.log(x) : null; }), smin = Infinity, smax = -Infinity;
    lg.forEach(function (x) { if (x != null) { smin = Math.min(smin, x); smax = Math.max(smax, x); } });
    var X = function (i) { return L + (w - L - R) * i / (n - 1); }, Y = function (v) { return T + (H - T - B) * (1 - v / hi); }, Ys = function (v) { return T + (H - T - B) * (1 - (v - smin) / ((smax - smin) || 1)); };
    var s = "<svg class='fw-svg' id='fw-chart-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='word share since 2001 against the S&P 500'>";
    for (var y = 2001; y <= +ms[n - 1].slice(0, 4); y += (w < 600 ? 5 : 2)) { var i = ms.indexOf(y + "-01"); if (i >= 0) s += "<line x1='" + X(i) + "' x2='" + X(i) + "' y1='" + T + "' y2='" + (H - B) + "' stroke='#1f232c'/><text class='ax' x='" + X(i) + "' y='" + (H - 8) + "' text-anchor='middle'>" + y + "</text>"; }
    for (var k = 0; k <= 4; k++) { var v = hi * k / 4; s += "<text class='ax' x='" + (L - 6) + "' y='" + (Y(v) + 4) + "' text-anchor='end'>" + f(v, v < 10 ? 1 : 0) + "</text>"; }
    if (isFinite(smin)) {
      var p = []; lg.forEach(function (x, i) { if (x != null) p.push(X(i).toFixed(1) + "," + Ys(x).toFixed(1)); });
      s += "<polyline fill='none' stroke='#5b6170' stroke-width='1.2' stroke-dasharray='3 3' points='" + p.join(" ") + "' data-fw-line='spx'/>";
      s += "<text class='ax' x='" + (w - R + 6) + "' y='" + (T + 10) + "'>S&amp;P 500</text><text class='ax' x='" + (w - R + 6) + "' y='" + (T + 22) + "'>(log, dashed)</text>";
    }
    lines.forEach(function (v, j) {
      var p = []; v.forEach(function (x, i) { if (x != null) p.push(X(i).toFixed(1) + "," + Y(x).toFixed(1)); });
      s += "<polyline fill='none' stroke='" + COLORS[j] + "' stroke-width='1.8' points='" + p.join(" ") + "' data-fw-line='" + esc(picked[j]) + "'/>";
    });
    s += "<rect x='" + L + "' y='" + T + "' width='" + (w - L - R) + "' height='" + (H - T - B) + "' fill='transparent' data-fw-hover='1'/>";
    return s + "</svg>";
  }

  function keyHtml(doc, picked) {
    var by = {}; (doc.rows || []).forEach(function (r) { by[r.id] = r; });
    return picked.map(function (id, j) { var r = by[id] || {}; return "<span><i style='background:" + COLORS[j] + "'></i>" + esc(r.name || id) + " · " + f(r.now) + " per 1,000 filings (three months)</span>"; }).join("") + "<span><i style='background:#5b6170'></i>S&amp;P 500</span>";
  }

  function whoHtml(doc, id) {
    var r = (doc.rows || []).filter(function (x) { return x.id === id; })[0];
    if (!r) return "";
    var secs = r.sectors || [], cos = r.companies || [], top = secs.length ? secs[0][1] : 1;
    var h = "<h3>" + esc(r.name) + " in " + esc(mon(r.who_month)) + "</h3><div class='fw-two'><div><p class='fw-note'>Industries with the most filings using it (of the 30 industry codes the SEC's search lists first)</p>";
    secs.forEach(function (s) { h += "<div class='fw-bar'><span class='nm'>" + esc(s[0]) + "</span><span class='bk'><i style='width:" + Math.round(100 * s[1] / top) + "%'></i></span><span class='vl'>" + s[1] + "</span></div>"; });
    if (!secs.length) h += "<p class='mut'>No industry list for this month.</p>";
    h += "</div><div><p class='fw-note'>Companies that used it in the most filings</p><table class='fw-t' data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1'><thead><tr><th class='l'>Company</th><th class='l'>Ticker</th><th>Filings</th></tr></thead><tbody>";
    cos.forEach(function (c) { h += "<tr" + (c[1] ? " class='pick' data-fw-t='" + esc(c[1]) + "'" : "") + "><th class='l'>" + esc(c[0]) + "</th><td class='l'>" + (c[1] ? "<a href='/symbol.html?s=" + encodeURIComponent(c[1]) + "'>" + esc(c[1]) + "</a>" : "–") + "</td><td>" + c[2] + "</td></tr>"; });
    if (!cos.length) h += "<tr><td colspan='3' class='mut l'>No company list for this month.</td></tr>";
    return h + "</tbody></table></div></div>";
  }

  function qs(q) { return q ? q.slice(0, 4) + " Q" + q.slice(5) : "–"; }
  function callsHtml(doc) {
    var c = doc.calls;
    if (!c || !c.quarters || !c.quarters.length) return "<p class='mut'>The S&amp;P 500's earnings calls are still being read.</p>";
    var last = c.n[c.n.length - 1] || 0;
    var h = "<p class='fw-note'>" + last + " S&amp;P 500 calls read for " + esc(qs(c.through)) + " (calls held in that calendar quarter)" + (c.left ? "; " + c.left + " older calls still to read" : "") + (c.stop ? "; " + esc(c.stop) : "") + ". Counted apart from filings.</p>";
    h += "<table class='fw-t' data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1'><thead><tr><th class='l'>Word or phrase</th><th>Share of calls</th><th>A year before</th><th>Change, points</th><th class='l'>Since 2022</th><th class='l'>Said most by</th></tr></thead><tbody>";
    (doc.groups || []).forEach(function (g) {
      h += "<tr class='grp'><th colspan='6' class='l'>" + esc(g) + "</th></tr>";
      (doc.rows || []).filter(function (r) { return r.group === g; }).forEach(function (r) {
        var x = (c.rows || {})[r.id] || {}, ch = x.chg;
        var cc = ch == null ? "mut" : (r.kind === "warn" ? (ch > 0 ? "dn" : "up") : r.kind === "good" ? (ch > 0 ? "up" : "dn") : "mut");
        var sp = (x.series || []).map(function (v) { return v; });
        h += "<tr data-fwc='" + esc(r.id) + "'><th class='l'>" + esc(r.name) + "</th><td>" + (x.now == null ? "–" : f(x.now) + "%") + "</td><td>" + (x.yago == null ? "–" : f(x.yago) + "%") + "</td><td><span class='" + cc + "'>" + (ch == null ? "–" : (ch > 0 ? "+" : "") + f(ch)) + "</span></td><td class='l'>" + sparkRaw(sp, 90, 20) + "</td><td class='l fw-names'>" +
          (x.top || []).slice(0, 5).map(function (t) { return "<a href='/symbol.html?s=" + encodeURIComponent(t[0]) + "'>" + esc(t[0]) + "</a><span class='mut'>×" + t[1] + "</span>"; }).join(" ") + "</td></tr>";
      });
    });
    return h + "</tbody></table>";
  }
  function sparkRaw(v, w, h) {
    var pts = [], hi = -Infinity, lo = Infinity;
    v.forEach(function (x) { if (x != null) { hi = Math.max(hi, x); lo = Math.min(lo, x); } });
    if (!isFinite(hi)) return "";
    if (hi === lo) { hi = lo + 1; }
    v.forEach(function (x, i) { if (x != null) pts.push((v.length < 2 ? 0 : i / (v.length - 1) * w).toFixed(1) + "," + (h - 1 - (x - lo) / (hi - lo) * (h - 2)).toFixed(1)); });
    return "<svg width='" + w + "' height='" + h + "' viewBox='0 0 " + w + " " + h + "' style='vertical-align:middle'><polyline fill='none' stroke='#ff9f43' stroke-width='1.2' points='" + pts.join(" ") + "'/></svg>";
  }

  function testHtml(doc) {
    var h = "<table class='fw-t' data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1'><thead><tr><th class='l'>Word</th><th>Rising months 2001-10</th><th>Fell 10%, rising / other</th><th>12-month move, rising / other</th><th>Rising months since 2011</th><th>Fell 10%, rising / other</th><th>12-month move, rising / other</th><th class='l'>Verdict</th></tr></thead><tbody>";
    (doc.rows || []).forEach(function (r) {
      var t = r.test || {}, e = t.early || {}, l = t.late || {};
      var pc = function (a, b) { return (a == null ? "–" : a + "%") + " / " + (b == null ? "–" : b + "%"); };
      h += "<tr><th class='l'>" + esc(r.name) + "</th><td>" + (e.on || 0) + "</td><td>" + pc(e.on_fall, e.off_fall) + "</td><td>" + pc(e.on_ret, e.off_ret) + "</td><td>" + (l.on || 0) + "</td><td>" + pc(l.on_fall, l.off_fall) + "</td><td>" + pc(l.on_ret, l.off_ret) + "</td><td class='l'>" + verdictHtml(t.verdict || "") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function secPage(q) {
    var t = String(q || "").trim();
    if (!t) return null;
    if (!/"/.test(t) && /\s/.test(t)) t = '"' + t + '"';
    return "https://www.sec.gov/edgar/search/#/q=" + encodeURIComponent(t) + "&forms=10-K%252C10-Q%252C8-K";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var picked = ["recession", "tariffs", "ai"], doc = null;
    try { var sv = JSON.parse(win.localStorage.getItem("jh-fw-picked") || "null"); if (Array.isArray(sv) && sv.length) picked = sv.slice(0, 3); } catch (e) { /* keep */ }
    function draw() {
      if (!doc) return;
      $("fw-table").innerHTML = tableHtml(doc, picked);
      var w = Math.max(360, Math.min(1200, ($("fw-chart").clientWidth || 1000)));
      $("fw-chart").innerHTML = chartSvg(doc, picked, w);
      $("fw-key").innerHTML = keyHtml(doc, picked);
      $("fw-who").innerHTML = whoHtml(doc, picked[picked.length - 1] || "recession");
      try { win.localStorage.setItem("jh-fw-picked", JSON.stringify(picked)); } catch (e) { /* ignore */ }
    }
    $("fw-table").addEventListener("click", function (e) {
      var tr = e.target.closest && e.target.closest("tr[data-fw]"); if (!tr) return;
      var id = tr.getAttribute("data-fw"), i = picked.indexOf(id);
      if (i >= 0) { if (picked.length > 1) picked.splice(i, 1); } else { picked.push(id); if (picked.length > 3) picked.shift(); }
      draw();
    });
    var tip = $("fw-tip");
    $("fw-chart").addEventListener("mousemove", function (e) {
      var svg = $("fw-chart-svg"); if (!svg || !doc) return;
      var b = svg.getBoundingClientRect(), vb = svg.viewBox.baseVal, x = (e.clientX - b.left) * vb.width / b.width, ms = doc.months, L = 46, R = 56;
      var i = Math.round((x - L) / (vb.width - L - R) * (ms.length - 1)); if (i < 0 || i >= ms.length) { tip.hidden = true; return; }
      var by = {}; doc.rows.forEach(function (r) { by[r.id] = r; });
      var h = "<b>" + esc(mon(ms[i])) + "</b>";
      picked.forEach(function (id, j) { var v = roll(doc.series[id] || [], 3)[i]; h += "<br><span style='color:" + COLORS[j] + "'>" + esc((by[id] || {}).name || id) + "</span> " + f(v) + " per 1,000"; });
      if (doc.spx && doc.spx[i]) h += "<br>S&amp;P 500 " + Math.round(doc.spx[i]).toLocaleString("en-US");
      tip.innerHTML = h; tip.hidden = false; tip.style.left = Math.min(e.clientX + 14, win.innerWidth - 240) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    $("fw-chart").addEventListener("mouseleave", function () { tip.hidden = true; });
    $("fw-search").addEventListener("submit", function (e) {
      e.preventDefault(); var u = secPage($("fw-q").value); if (u) win.open(u, "_blank", "noopener");
    });
    win.addEventListener("resize", function () { if (doc) { var w = Math.max(360, Math.min(1200, $("fw-chart").clientWidth || 1000)); $("fw-chart").innerHTML = chartSvg(doc, picked, w); } });
    win.fetch("/data/filing-words.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("filing words " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      var ids = (j.rows || []).map(function (r) { return r.id; });
      picked = picked.filter(function (id) { return ids.indexOf(id) >= 0; }); if (!picked.length) picked = ["recession"];
      $("fw-status").textContent = "Counted through " + mon(j.through) + " · updated " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC" + (j.filling ? " · still filling " + j.filling + " older months" : "");
      $("fw-read").textContent = j.read || "";
      $("fw-tiles").innerHTML = tiles(j);
      $("fw-test").innerHTML = testHtml(j);
      if ($("fw-calls")) $("fw-calls").innerHTML = callsHtml(j);
      $("fw-credit").textContent = j.credit || "";
      draw();
      d.body.setAttribute("data-fw-ready", "1");
    }).catch(function (e) {
      $("fw-status").textContent = "Could not read the word counts yet (" + (e && e.message || e) + "). The first count runs once the engine is out.";
      d.body.setAttribute("data-fw-ready", "error");
    });
  }

  var api = { mount: mount, callsHtml: callsHtml, tableHtml: tableHtml, chartSvg: chartSvg, whoHtml: whoHtml, testHtml: testHtml, tiles: tiles, secPage: secPage, roll: roll };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHFilingWords = api;
})(typeof window !== "undefined" ? window : this);
