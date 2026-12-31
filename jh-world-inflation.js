/* jh-world-inflation.js 1.0.0 - World inflation and real rates page (world-inflation.html): every country's consumer price inflation beside
   its central bank's rate, the real policy rate, the currency against the dollar, each country's history, the world year by year and a test
   of real rates against currencies. Reads /data/world-inflation.json from justhodl-world-inflation (BIS figures). 2026-12-31. jh-reskin-skip */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pc(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : v.toFixed(1) + "%"; }
  function hot(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 5 ? "dn" : v < 0 ? "am" : v <= 3 ? "up" : "") + "'>" + v.toFixed(1) + "%</span>"; }
  function sg(v, d) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + (v > 0 ? "+" : "") + v.toFixed(d == null ? 1 : d) + "</span>"; }
  function mon(m) { if (!m) return "–"; var n = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return n[+m.slice(5, 7) - 1] + " " + m.slice(0, 4); }
  function mt(m) { return +m.slice(0, 4) + (+m.slice(5, 7) - 0.5) / 12; }
  function madd(m, n) { var y = +m.slice(0, 4), mo = +m.slice(5, 7) + n; while (mo > 12) { y++; mo -= 12; } while (mo < 1) { y--; mo += 12; } return y + "-" + (mo < 10 ? "0" : "") + mo; }
  function unpack(p) { if (!p) return []; var out = [], m = p[0]; p[1].forEach(function (v) { if (v != null) out.push([m, v]); m = madd(m, 1); }); return out; }

  function tiles(doc) {
    var r = doc.rows || [], us = r.filter(function (x) { return x.a === "US"; })[0] || {}, xm = r.filter(function (x) { return x.a === "XM"; })[0] || {};
    var cur = r.filter(function (x) { return !x.euro && x.a !== "US" && x.a !== "XM" && x.m >= madd(us.m || "2000-01", -3); });
    var withR = cur.filter(function (x) { return x.real != null; });
    var neg = withR.filter(function (x) { return x.real < 0; }).length;
    var y = (doc.years || []).slice(-1)[0] || {};
    function tile(k, v, x) { return "<div class='wc-tile'><div class='k'>" + k + "</div><div class='v'>" + v + "</div><div class='x'>" + (x || "") + "</div></div>"; }
    return tile("US inflation, " + esc(mon(us.m)), pc(us.cpi), "a year ago " + pc(us.cpi_1y) + "; average since 1996 " + pc(us.avg)) +
      tile("US real policy rate", us.real == null ? "–" : (us.real > 0 ? "+" : "") + us.real.toFixed(1), "Fed rate " + (us.rate == null ? "–" : us.rate.toFixed(2) + "%") + " less inflation; a year ago " + (us.real_1y == null ? "–" : us.real_1y.toFixed(1))) +
      tile("Euro area inflation", pc(xm.cpi), "ECB rate " + (xm.rate == null ? "–" : xm.rate.toFixed(2) + "%") + "; real " + (xm.real == null ? "–" : xm.real.toFixed(1))) +
      tile("Real rates below zero", withR.length ? neg + " of " + withR.length : "–", "countries with a policy rate (euro counted once)") +
      tile("Middle country, Dec " + (y.y || "–"), pc(y.mid), (y.hot == null ? "" : y.hot + "% of countries above 5%"));
  }

  function countriesHtml(doc) {
    var h = "<table class='wc-t' id='wc-co-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Country</th><th class='l'>Month</th><th>Inflation</th><th>3 months ago</th><th>A year ago</th><th>Average since 1996</th><th>Rank in own history</th><th>Policy rate</th><th>Real rate</th><th>Real rate a year ago</th><th>Currency vs $, 12 months</th></tr></thead><tbody>";
    (doc.rows || []).forEach(function (r, i) {
      h += "<tr class='pick" + (i < 2 ? " bench" : "") + "' data-wc-a='" + esc(r.a) + "'><th class='l'>" + esc(r.n) + (r.rising ? " <span class='dn' title='higher than 3 months and a year ago'>▲</span>" : "") + "</th><td class='l mut'>" + esc(mon(r.m)) + "</td><td>" + hot(r.cpi) + "</td><td>" + pc(r.cpi_3m) + "</td><td>" + pc(r.cpi_1y) + "</td><td>" + pc(r.avg) + "</td><td>" + (r.pct == null ? "–" : "<span class='wc-pct'>" + r.pct + "</span>") + "</td><td>" + (r.rate == null ? "<span class='mut'>–</span>" : r.rate.toFixed(2) + "%") + "</td><td>" + sg(r.real) + "</td><td>" + sg(r.real_1y) + "</td><td>" + sg(r.fx12) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function lineSvg(series, w, opts) {
    opts = opts || {}; w = w || 900;
    var all = []; series.forEach(function (s) { all = all.concat(s.pts); });
    if (all.length < 6) return "<p class='mut'>Too few months.</p>";
    var x0 = Math.min.apply(null, all.map(function (p) { return mt(p[0]); })), x1 = Math.max.apply(null, all.map(function (p) { return mt(p[0]); }));
    var vs = all.map(function (p) { return p[1]; }).concat([0]), lo = Math.min.apply(null, vs), hi = Math.max.apply(null, vs);
    var cl = opts.clip || 40; lo = Math.max(lo, -cl); hi = Math.min(hi, cl); if (hi - lo < 1) hi = lo + 1;
    var H = 280, L = 44, R = 12, T = 14, B = 26;
    var X = function (t) { return L + (w - L - R) * (t - x0) / ((x1 - x0) || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (Math.max(lo, Math.min(hi, v)) - lo) / (hi - lo)); };
    var s = "<svg class='wc-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(opts.label || "history") + "'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(0) + "</text>"; }
    var step = (x1 - x0) > 40 ? 10 : (x1 - x0) > 12 ? 5 : 1;
    for (var y = Math.ceil(x0 / step) * step; y <= x1; y += step) s += "<text x='" + X(y).toFixed(1) + "' y='" + (H - 7) + "' class='ax'>" + y + "</text>";
    s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#59606e'/>";
    series.forEach(function (sr) {
      var d = "", prev = null;
      sr.pts.forEach(function (p) { var gap = prev && madd(prev, 1) !== p[0]; d += (d && !gap ? "L" : "M") + X(mt(p[0])).toFixed(1) + " " + Y(p[1]).toFixed(1); prev = p[0]; });
      s += "<path data-wc-line='" + esc(sr.k) + "' d='" + d + "' fill='none' stroke='" + sr.c + "' stroke-width='1.5'/>";
    });
    var last = series[0].pts.slice(-1)[0];
    if (last) s += "<circle cx='" + X(mt(last[0])).toFixed(1) + "' cy='" + Y(last[1]).toFixed(1) + "' r='3' fill='" + series[0].c + "' data-tip='" + esc(mon(last[0]) + ": " + last[1].toFixed(1) + "%") + "'/>";
    return s + "</svg>";
  }

  function oneSeries(doc, a, since) {
    var ln = (doc.lines || {})[a] || {};
    function cut(p) { return unpack(p).filter(function (x) { return !since || x[0] >= since; }); }
    return [{ k: "cpi", c: "#ff9f43", pts: cut(ln.cpi) }, { k: "rate", c: "#4da3ff", pts: cut(ln.rate) }, { k: "real", c: "#2fbf71", pts: cut(ln.real) }];
  }

  function realHtml(doc) {
    var r = (doc.rows || []).filter(function (x) { return x.real != null && !x.euro; }).sort(function (a, b) { return b.real - a.real; });
    if (!r.length) return "<p class='mut'>No policy rates yet.</p>";
    var mx = Math.max.apply(null, r.map(function (x) { return Math.abs(x.real); })) || 1;
    return "<div id='wc-real-l'>" + r.map(function (x) {
      var wv = Math.min(50, 50 * Math.abs(x.real) / mx);
      return "<div class='wc-bar " + (x.real >= 0 ? "pos" : "neg") + "' data-wc-r='" + esc(x.a) + "' data-wc-a='" + esc(x.a) + "' style='display:grid;grid-template-columns:150px 1fr 60px;gap:8px;align-items:center;font-size:12.5px;padding:2px 0;cursor:pointer'><span>" + esc(x.n) + "</span><span class='bk' style='position:relative;height:10px;background:#151821;border-radius:2px'><i style='position:absolute;top:0;bottom:0;" + (x.real >= 0 ? "left:50%" : "right:50%") + ";width:" + wv.toFixed(1) + "%;border-radius:2px'></i><b style='position:absolute;left:50%;top:-2px;bottom:-2px;width:1px;background:#59606e'></b></span><span style='text-align:right'>" + sg(x.real) + "</span></div>";
    }).join("") + "</div>";
  }

  function yearsSvg(rows, w) {
    rows = (rows || []).filter(function (r) { return r.y >= 1960; });
    if (rows.length < 5) return "<p class='mut'>Too few years.</p>";
    w = w || 900;
    var H = 250, L = 40, R = 40, T = 12, B = 26, bw = (w - L - R) / rows.length;
    var hi = Math.max.apply(null, rows.map(function (r) { return r.mid; })), lo = Math.min(0, Math.min.apply(null, rows.map(function (r) { return r.mid; })));
    var Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / ((hi - lo) || 1)); }, Yp = function (p) { return T + (H - T - B) * (1 - p / 100); };
    var s = "<svg class='wc-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='world inflation each year'>";
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(0) + "%</text><text x='" + (w - R + 4) + "' y='" + (Yp(25 * g) + 4).toFixed(1) + "' class='ax'>" + (25 * g) + "%</text>"; }
    rows.forEach(function (r, i) {
      var x = L + i * bw, y = Y(Math.max(r.mid, 0)), y0 = Y(Math.min(r.mid, 0));
      var tip = r.y + ": middle country " + r.mid.toFixed(1) + "%, " + r.hot + "% of " + r.n + " countries above 5%" + (r.neg_real == null ? "" : ", real rate below zero in " + r.neg_real + "% of those with a rate");
      s += "<rect data-wc-y='" + r.y + "' x='" + (x + 0.5).toFixed(1) + "' y='" + y.toFixed(1) + "' width='" + Math.max(1, bw - 1).toFixed(1) + "' height='" + Math.max(0.8, y0 - y).toFixed(1) + "' fill='#ff9f43' opacity='0.75' data-tip='" + esc(tip) + "'/>";
      s += "<circle cx='" + (x + bw / 2).toFixed(1) + "' cy='" + Yp(r.hot).toFixed(1) + "' r='2.2' fill='#ff5c6c'/>";
      if (r.y % 10 === 0) s += "<text x='" + (x + bw / 2).toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle' class='ax'>" + r.y + "</text>";
    });
    return s + "</svg>";
  }

  function testHtml(doc) {
    var t = doc.test; if (!t || !t.early) return "<p class='mut'>No test yet.</p>";
    var h = "<table class='wc-t' id='wc-test-t' data-jh-own-order='1' data-jh-nosort='1'><thead><tr><th class='l'>Period</th><th>Months</th><th>Countries a month</th><th>Highest third: currency vs $ next 12 months</th><th>Lowest third</th><th>Gap</th><th>Months the highest third did better</th></tr></thead><tbody>";
    [["early", "Looked at"], ["late", "Judged on"]].forEach(function (k) { var x = t[k[0]] || {}; h += "<tr data-wc-t='" + k[0] + "'><th class='l'>" + k[1] + " (" + esc(mon(x.from)) + " to " + esc(mon(x.to)) + ")</th><td>" + (x.n || 0) + "</td><td>" + (x.areas || "–") + "</td><td>" + sg(x.high, 2) + "%</td><td>" + sg(x.low, 2) + "%</td><td>" + sg(x.gap, 2) + "</td><td>" + (x.high_beat == null ? "–" : x.high_beat + "%") + "</td></tr>"; });
    h += "</tbody></table>";
    var v = t.verdict === "held up in both periods" ? "<b class='up'>Held up in both periods.</b> Currencies of countries with the highest real policy rates rose against the dollar by at least a point a year more than those with the lowest, before and after 2009." :
      "<b class='am'>No edge.</b> A high real policy rate did not come before a stronger currency in both periods (it needs a gap of a point or more and the highest third ahead in 55% of months). Counting the spot move only, high real rates often mark currencies already under pressure; the interest earned is left out.";
    return "<p class='wc-note' style='font-size:13px;color:var(--tx)'>" + v + "</p>" + "<div class='wc-scroll'>" + h + "</div>";
  }

  function mount(win) {
    var d = win.document, doc = null, pick = "US", since = "1996-01";
    function $(id) { return d.getElementById(id); }
    function wd(id) { return Math.max(340, Math.min(1100, ($(id) && $(id).clientWidth) || 900)); }
    function drawOne() {
      var r = (doc.rows || []).filter(function (x) { return x.a === pick; })[0] || {};
      $("wc-one-h").innerHTML = esc(r.n || pick) + ": inflation, policy rate and real rate, % <span class='wc-btns'>" + [["1996-01", "since 1996"], ["2016-01", "10 years"], ["", "all"]].map(function (b) { return "<button data-wc-since='" + b[0] + "' class='" + (b[0] === since ? "on" : "") + "'>" + b[1] + "</button>"; }).join("") + "</span>";
      $("wc-one").innerHTML = lineSvg(oneSeries(doc, pick, since), wd("wc-one"), { label: r.n, clip: 60 });
      d.body.setAttribute("data-wc-pick", pick);
    }
    d.addEventListener("click", function (e) {
      if (!doc) return;
      var sn = e.target.closest && e.target.closest("[data-wc-since]");
      if (sn) { since = sn.getAttribute("data-wc-since"); drawOne(); return; }
      var el = e.target.closest && e.target.closest("[data-wc-a]");
      if (!el) return;
      pick = el.getAttribute("data-wc-a"); drawOne();
      if ($("s-one")) $("s-one").scrollIntoView({ behavior: "smooth", block: "start" });
    });
    var tip = $("wc-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/world-inflation.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("world inflation " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("wc-status").textContent = "BIS figures to " + mon(j.newest) + " · " + ((j.counts || {}).areas || 0) + " countries · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("wc-read").textContent = j.read || "";
      $("wc-tiles").innerHTML = tiles(j);
      $("wc-co").innerHTML = countriesHtml(j);
      $("wc-real").innerHTML = realHtml(j);
      $("wc-years").innerHTML = yearsSvg(j.years, wd("wc-years"));
      $("wc-test").innerHTML = testHtml(j);
      drawOne();
      d.body.setAttribute("data-wc-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-wc-ready", "error"); $("wc-status").textContent = "Could not read the world inflation book (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, countriesHtml: countriesHtml, lineSvg: lineSvg, oneSeries: oneSeries, realHtml: realHtml, yearsSvg: yearsSvg, testHtml: testHtml, unpack: unpack };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHWorldInflation = api;
})(typeof window !== "undefined" ? window : globalThis);
