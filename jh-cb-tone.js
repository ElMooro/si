/* jh-cb-tone.js 1.0.0 - Central bank tone page (cb-tone.html): every central banker's speech the BIS republished since 1996, scored
   hawkish or dovish; each bank's tone month by month beside its policy rate (Level / Change on a year), the global tone, tone by year,
   the newest speeches, and whether tone came before rate moves. Reads /data/cb-tone.json from justhodl-cb-tone. 2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function t2(v) { return v == null || !isFinite(v) ? "–" : (v > 0 ? "+" : "") + v.toFixed(2); }
  function cls(v) { return v == null ? "mut" : v > 0.05 ? "dn" : v < -0.05 ? "up" : "mut"; }
  function word(v) { return v == null ? "–" : v > 0.15 ? "hawkish" : v > 0.05 ? "leans hawkish" : v < -0.15 ? "dovish" : v < -0.05 ? "leans dovish" : "neutral"; }
  function madd(m, n) { var y = +m.slice(0, 4), mo = +m.slice(5, 7), k = y * 12 + mo - 1 + n; return Math.floor(k / 12) + "-" + ("0" + (k % 12 + 1)).slice(-2); }
  function unpack(pk) { if (!pk) return []; var out = [], m = pk[0]; for (var i = 0; i < pk[1].length; i++) { if (pk[1][i] != null) out.push([m, pk[1][i]]); m = madd(m, 1); } return out; }
  function mt(m) { return +m.slice(0, 4) + (+m.slice(5, 7) - 0.5) / 12; }
  function smooth(pts, k) { var out = []; for (var i = 0; i < pts.length; i++) { var a = pts.slice(Math.max(0, i - k + 1), i + 1); out.push([pts[i][0], a.reduce(function (s, p) { return s + p[1]; }, 0) / a.length]); } return out; }

  function tiles(doc) {
    var fed = (doc.rows || []).filter(function (r) { return r.b === "FED"; })[0] || {}, ecb = (doc.rows || []).filter(function (r) { return r.b === "ECB"; })[0] || {};
    var c = doc.counts || {}, t = doc.test || {};
    function tile(k, v, x) { return "<div class='ct-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("Fed, last 3 months", "<span class='" + cls(fed.tone3) + "'>" + t2(fed.tone3) + "</span>", word(fed.tone3) + ", to " + esc(fed.month || "")) +
      tile("ECB, last 3 months", "<span class='" + cls(ecb.tone3) + "'>" + t2(ecb.tone3) + "</span>", word(ecb.tone3) + ", to " + esc(ecb.month || "")) +
      tile("Speeches read", (c.speeches || 0).toLocaleString("en-US"), (c.banks || 0) + " central banks since 1996") +
      tile("Newest speech", esc(doc.newest || "–"), "the BIS republishes them, often weeks later") +
      tile("Tone before rate moves", t.verdict ? esc(t.verdict) : "–", t.late && t.late.share != null ? "from 2011: right " + t.late.share + "% against " + t.late.guess_share + "% by guessing" : "");
  }

  function rowsHtml(doc) {
    var h = "<table class='ct-t' id='ct-rows-t'><thead><tr><th class='l'>Central bank</th><th class='l'>Group</th><th>Tone, last 3 months</th><th class='l'>Reads</th><th>A year earlier</th><th>Change</th><th>Last 12 months</th>" +
      "<th>Policy rate %</th><th>Rate change on a year</th><th>Speeches</th><th class='l'>Newest</th></tr></thead><tbody>";
    (doc.rows || []).forEach(function (r) {
      h += "<tr class='pick" + (r.b === "FED" ? " bench" : "") + (r.stale ? " old" : "") + "' data-ct-b='" + esc(r.b) + "'><th class='l'>" + esc(r.n) + "</th><td class='l mut'>" + esc(r.group) + "</td><td class='" + cls(r.tone3) + "'>" + t2(r.tone3) +
        "</td><td class='l'>" + word(r.tone3) + "</td><td>" + t2(r.tone3_y) + "</td><td class='" + cls(r.chg) + "'>" + t2(r.chg) + "</td><td>" + t2(r.tone12) + "</td><td>" + (r.rate == null ? "–" : r.rate.toFixed(2)) +
        "</td><td>" + (r.rate_chg == null ? "–" : (r.rate_chg > 0 ? "+" : "") + r.rate_chg.toFixed(2)) + "</td><td>" + (r.speeches || 0) + "</td><td class='l mut'>" + esc(r.last || "") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  /* a bank's monthly tone (dots) with a 6-month line, its policy rate on the right axis; mode 'chg' = change on a year of both */
  function chartSvg(doc, b, mode, w) {
    w = w || 900;
    var row = (doc.rows || []).filter(function (r) { return r.b === b; })[0] || { area: null };
    var tone = unpack((doc.hist || {})[b]), rate = unpack(row.area ? (doc.rates || {})[row.area] : null);
    if (b === "global") tone = unpack((doc.hist || {}).global);
    if (tone.length < 6) return "<p class='mut'>Too few scored months for this bank.</p>";
    var line = smooth(tone, 6);
    function chg(pts) { var m = {}; pts.forEach(function (p) { m[p[0]] = p[1]; }); return pts.map(function (p) { var o = m[madd(p[0], -12)]; return o == null ? null : [p[0], p[1] - o]; }).filter(Boolean); }
    if (mode === "chg") { line = chg(line); rate = chg(rate); tone = []; }
    if (!line.length) return "<p class='mut'>Not enough history for the change on a year.</p>";
    var H = 300, L = 44, R = 46, T = 14, B = 26;
    var xs = line.map(function (p) { return mt(p[0]); }).concat(tone.map(function (p) { return mt(p[0]); }));
    var x0 = Math.min.apply(null, xs), x1 = Math.max.apply(null, xs);
    var tv = line.map(function (p) { return p[1]; }).concat(tone.map(function (p) { return p[1]; })).concat([0]);
    var lo = Math.min.apply(null, tv), hi = Math.max.apply(null, tv); if (hi - lo < 0.2) { hi += 0.1; lo -= 0.1; }
    var rv = rate.filter(function (p) { return mt(p[0]) >= x0; }).map(function (p) { return p[1]; });
    var rlo = rv.length ? Math.min.apply(null, rv.concat([0])) : 0, rhi = rv.length ? Math.max.apply(null, rv) : 1; if (rhi - rlo < 0.5) rhi = rlo + 0.5;
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); }, YR = function (v) { return T + (H - T - B) * (1 - (v - rlo) / (rhi - rlo)); };
    var s = "<svg class='ct-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='central bank tone and policy rate'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4, gr = rlo + (rhi - rlo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(2) + "</text>" + (rv.length ? "<text x='" + (w - R + 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' class='ax'>" + gr.toFixed(1) + "%</text>" : ""); }
    s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#59606e'/><text x='" + (L + 4) + "' y='" + (T + 10) + "' class='ax'>hawkish ↑</text><text x='" + (L + 4) + "' y='" + (H - B - 4) + "' class='ax'>dovish ↓</text>";
    for (var y = Math.ceil(x0 / 5) * 5; y <= x1; y += 5) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    if (rv.length) s += "<path data-ct-line='rate' d='" + rate.filter(function (p) { return mt(p[0]) >= x0; }).map(function (p, i) { return (i ? "L" : "M") + X(mt(p[0])).toFixed(1) + " " + YR(p[1]).toFixed(1); }).join("") + "' fill='none' stroke='#8a91a0' stroke-width='1.2' stroke-dasharray='5 3'/>";
    tone.forEach(function (p) { s += "<circle data-ct-m='" + p[0] + "' cx='" + X(mt(p[0])).toFixed(1) + "' cy='" + Y(p[1]).toFixed(1) + "' r='2' fill='" + (p[1] > 0 ? "#ff5c6c" : "#2fbf71") + "' fill-opacity='.45' data-tip='" + p[0] + ": " + t2(p[1]) + "'/>"; });
    s += "<path data-ct-line='tone' d='" + line.map(function (p, i) { return (i ? "L" : "M") + X(mt(p[0])).toFixed(1) + " " + Y(p[1]).toFixed(1); }).join("") + "' fill='none' stroke='#ff9f43' stroke-width='1.8'/>";
    return s + "</svg><div class='ct-key'><span><i style='background:#ff9f43'></i>Tone, 6-month average" + (mode === "chg" ? ", change on a year" : "") + "</span>" + (mode === "chg" ? "" : "<span><i style='background:#ff5c6c'></i>A month's speeches</span>") + (rv.length ? "<span><i style='background:#8a91a0'></i>Policy rate (right)" + (mode === "chg" ? ", change on a year" : "") + "</span>" : "") + "</div>";
  }

  function yearsHtml(doc) {
    var yrs = doc.years || {}, rows = [{ b: "global", n: "All central banks" }].concat(doc.rows || []), ys = {};
    rows.forEach(function (r) { Object.keys(yrs[r.b] || {}).forEach(function (y) { ys[y] = 1; }); });
    var list = Object.keys(ys).sort();
    var h = "<table class='ct-t ct-heat' id='ct-years-t'><thead><tr><th class='l'>Central bank</th>" + list.map(function (y) { return "<th>" + y.slice(2) + "</th>"; }).join("") + "</tr></thead><tbody>";
    rows.forEach(function (r) {
      var row = yrs[r.b]; if (!row || Object.keys(row).length < 3) return;
      h += "<tr data-ct-y='" + esc(r.b) + "'><th class='l'>" + esc(r.n) + "</th>" + list.map(function (y) {
        var v = row[y]; if (v == null) return "<td></td>";
        var a = Math.min(1, Math.abs(v) / 0.6), bg = v > 0 ? "rgba(255,92,108," + (0.1 + 0.7 * a).toFixed(2) + ")" : "rgba(47,191,113," + (0.1 + 0.6 * a).toFixed(2) + ")";
        return "<td style='background:" + bg + "' data-tip='" + esc(r.n) + " " + y + ": " + t2(v) + "'>" + Math.round(v * 100) + "</td>";
      }).join("") + "</tr>";
    });
    return h + "</tbody></table>";
  }

  function testHtml(doc) {
    var t = doc.test || {}, h = "<table class='ct-t' id='ct-test-t'><thead><tr><th class='l'>Period</th><th>Months tested</th><th>Tone pointed the right way</th><th>Always guessing the commoner move</th><th>Central banks</th></tr></thead><tbody>";
    [["early", "1997 to 2010"], ["late", "2011 on"]].forEach(function (p) {
      var x = t[p[0]] || {};
      h += "<tr data-ct-t='" + p[0] + "'><th class='l'>" + p[1] + "</th><td>" + (x.n || 0) + "</td><td>" + (x.share == null ? "–" : x.right + " (" + x.share + "%)") + "</td><td>" + (x.guess_share == null ? "–" : x.guess_share + "%") + "</td><td>" + (x.banks || 0) + "</td></tr>";
    });
    return h + "</tbody></table><p class='ct-note'>Verdict: " + esc(t.verdict || "–") + ".</p>";
  }

  function recentHtml(doc) {
    var nm = {}; (doc.rows || []).forEach(function (r) { nm[r.b] = r.n; });
    var h = "<table class='ct-t' id='ct-recent-t'><thead><tr><th class='l'>Date</th><th class='l'>Central bank</th><th class='l'>Speaker</th><th class='l'>Speech</th><th>Tone</th></tr></thead><tbody>";
    (doc.recent || []).forEach(function (s) {
      var link = /^https:\/\/www\.bis\.org\//.test(s.u || "") ? "<a href='" + esc(s.u) + "' target='_blank' rel='noopener'>" + esc(s.t) + "</a>" : esc(s.t);
      h += "<tr data-ct-s='1'><td class='l'>" + esc(s.d) + "</td><td class='l'>" + esc(nm[s.b] || s.b) + "</td><td class='l'>" + esc(s.a) + "</td><td class='l wrap'>" + link + "</td><td class='" + cls(s.s) + "'>" + (s.s == null ? "<span class='mut'>too little policy talk</span>" : t2(s.s)) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function mount(win) {
    var d = win.document, doc = null, pick = "FED", mode = "lvl";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    var tip = $("ct-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 260) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    function drawOne() {
      var r = (doc.rows || []).filter(function (x) { return x.b === pick; })[0] || {};
      $("ct-one-h").textContent = (pick === "global" ? "All central banks" : r.n || pick) + ": tone of its speeches" + (r.area ? " and its policy rate" : "");
      $("ct-one").innerHTML = chartSvg(doc, pick, mode, wd("ct-one"));
      d.body.setAttribute("data-ct-pick", pick); d.body.setAttribute("data-ct-mode", mode);
      Array.prototype.forEach.call(d.querySelectorAll("[data-ct-mode-b]"), function (b) { b.classList.toggle("on", b.getAttribute("data-ct-mode-b") === mode); });
    }
    d.addEventListener("click", function (e) {
      var tr = e.target.closest && e.target.closest("tr[data-ct-b]");
      if (tr) { pick = tr.getAttribute("data-ct-b"); drawOne(); $("s-one").scrollIntoView({ behavior: "smooth", block: "start" }); return; }
      var b = e.target.closest && e.target.closest("[data-ct-mode-b]");
      if (b) { mode = b.getAttribute("data-ct-mode-b"); drawOne(); return; }
      var g = e.target.closest && e.target.closest("[data-ct-global]");
      if (g) { pick = "global"; drawOne(); }
    });
    win.fetch("/data/cb-tone.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("tone " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("ct-status").textContent = (j.counts ? j.counts.speeches.toLocaleString("en-US") + " speeches" : "") + " to " + (j.newest || "?") + " · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("ct-read").textContent = j.read || "";
      $("ct-tiles").innerHTML = tiles(j);
      $("ct-rows").innerHTML = rowsHtml(j);
      $("ct-years").innerHTML = yearsHtml(j);
      $("ct-test").innerHTML = testHtml(j);
      $("ct-recent").innerHTML = recentHtml(j);
      $("ct-words").textContent = "Hawkish: " + ((j.words || {}).hawkish || []).join(", ") + ". Dovish: " + ((j.words || {}).dovish || []).join(", ") + ".";
      $("ct-credit").textContent = j.credit || "";
      drawOne();
      d.body.setAttribute("data-ct-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-ct-ready", "error"); $("ct-status").textContent = "Could not read the central bank tone book (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, rowsHtml: rowsHtml, chartSvg: chartSvg, yearsHtml: yearsHtml, testHtml: testHtml, recentHtml: recentHtml, unpack: unpack };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHCbTone = api;
})(typeof window !== "undefined" ? window : globalThis);
