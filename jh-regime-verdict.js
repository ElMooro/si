/* jh-regime-verdict.js 1.0.0 (2026-12-19) - the page behind /regime-verdict.html.
   Khalid, 2026-12-19 17:48 UTC: "consolidate all my engines to be able to come up with one unified decision that takes all the
   info from various engines and process them and analyze them to come up with one single decision for ex: risk on , risk off,
   inflation, deflation etc".
   Reads /data/regime-verdict.json and /data/regime-verdict/history.json (engine justhodl-regime-verdict, daily 04:47 UTC).
   Draws the one decision (risk on or off plus the growth and inflation call), the seven axes with their odds and tested record,
   every reading behind each axis with its weight, each axis's score since 1996 against what actually happened (with a change on
   a year view), every other engine's reading today, and the tested record. Pure helpers are exported for
   tests/regime-verdict-page.test.js. */
(function () {
  "use strict";
  var VERSION = "1.0.0";
  var COL = { up: "#22c55e", dn: "#ef4444", flat: "#8c8c8c", amber: "#f59e0b", blue: "#42a5f5", acc: "#F0B429", cyan: "#00e5ff", violet: "#a78bfa" };
  var TRUTH = { risk: ["spx", "S&P 500", false], growth: ["ip_yoy", "Industrial production, 12 months %", false], inflation: ["cpi_yoy", "CPI inflation, 12 months %", false],
    liquidity: ["nfci", "Financial conditions index (higher = tighter)", false], credit: ["hy", "High yield spread %", false], rates: ["y10", "10-year yield %", false], dollar: ["dxy", "Dollar index", false] };

  function num(x) { return typeof x === "number" && isFinite(x); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function sp(x, nd) { return num(x) ? (x >= 0 ? "+" : "\u2212") + Math.abs(x).toFixed(nd == null ? 2 : nd) : "\u2014"; }
  function f1(x) { return num(x) ? x.toFixed(1) : "\u2014"; }
  function monthWord(k) { if (!k) return ""; var m = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return m[+k.slice(5, 7) - 1] + " " + k.slice(0, 4); }
  function callCls(c) { return c === "up" ? "pos" : (c === "down" ? "neg" : "warn"); }
  /* risk axis: "up" means risk on (green); for credit "down" means stress rising (red); growth/inflation/rates/dollar up/down are not good or bad */
  function tone(ax, c) {
    if (c !== "up" && c !== "down") return "warn";
    if (ax === "risk" || ax === "credit" || ax === "liquidity" || ax === "growth") return c === "up" ? "pos" : "neg";
    return c === "up" ? "hot" : "cool";
  }
  function verdictTag(v) {
    if (v === "edge") return "<span class='pm-v edge'>TESTED EDGE</span>";
    if (v === "weak edge") return "<span class='pm-v risk'>WEAK EDGE</span>";
    if (v === "cuts risk") return "<span class='pm-v risk'>CUTS RISK</span>";
    if (v === "no edge") return "<span class='pm-v none'>NO EDGE SINCE 2011</span>";
    return "<span class='pm-v none'>NOT TESTED</span>";
  }
  function axisOrder(axes) {
    var rank = { "edge": 0, "cuts risk": 1, "weak edge": 2, "no edge": 3 };
    var out = (axes || []).slice();
    out.sort(function (a, b) { if (a.id === "risk") return -1; if (b.id === "risk") return 1; return (rank[a.verdict] == null ? 9 : rank[a.verdict]) - (rank[b.verdict] == null ? 9 : rank[b.verdict]); });
    return out;
  }
  /* engines today: rows that bear on the S&P 500 first, then risk, growth, inflation, liquidity, credit */
  function engineOrder(rows) {
    var ax = ["risk", "growth", "inflation", "liquidity", "credit"];
    function key(r) { if (/S&P 500/.test(r.engine)) return -1; var ls = Object.keys(r.lean || {}); var k = 9; ls.forEach(function (a) { var i = ax.indexOf(a); if (i >= 0 && i < k) k = i; }); return k; }
    return (rows || []).map(function (r, i) { return [key(r), i, r]; }).sort(function (a, b) { return a[0] - b[0] || a[1] - b[1]; }).map(function (x) { return x[2]; });
  }
  function yoyDiff(months, vals) {
    var out = [];
    for (var i = 12; i < (months || []).length; i++) out.push([months[i], num(vals[i]) && num(vals[i - 12]) ? vals[i] - vals[i - 12] : null]);
    return out;
  }
  function pairs(months, vals, from) {
    var out = [];
    for (var i = 0; i < (months || []).length; i++) if (!from || months[i] >= from) out.push([months[i], num(vals[i]) ? vals[i] : null]);
    return out;
  }
  function pctTxt(x) { return num(x) ? Math.round(x) + "%" : "\u2014"; }

  function statusHtml(doc) {
    if (!doc) return "Loading&hellip;";
    var c = doc.counts || {};
    return "<b>" + esc(doc.headline && doc.headline.text) + "</b> Read " + esc(doc.as_of || "") + " from " + (c.readings || 0) + " readings across 7 axes (" + (c.tested || 0) +
      " carry weight after testing) and " + ((doc.engines || []).length) + " more engines shown for context. Weights set on 1996-2010, judged on 2011 onward.";
  }
  function headlineHtml(doc) {
    var h = doc.headline || {}, A = {};
    (doc.axes || []).forEach(function (a) { A[a.id] = a; });
    var r = A.risk || {}, inf = A.inflation || {}, g = A.growth || {};
    var big = "<div class='rv-head'><div class='rv-call " + callCls(h.risk_call) + "'>" + esc((h.risk || "").toUpperCase()) + "</div>" +
      "<div class='rv-call2'>" + esc(h.macro || "") + "</div>" +
      "<div class='rv-why'>Risk score " + sp(r.score) + (num(r.p_up) ? " (after this call the S&amp;P 500 beat bills over 3 months " + pctTxt(r.p_up) + " of the time since 2011" + (num(r.p_any) ? ", any month " + pctTxt(r.p_any) : "") + ") " : " ") + verdictTag(r.verdict) +
      " \u00b7 Inflation " + esc(inf.label || "") + " " + verdictTag(inf.verdict) + " \u00b7 Growth " + esc(g.label || "") + " " + verdictTag(g.verdict) + "</div>";
    if (r.by) big += "<div class='rv-why'>The risk call is the one of <a href='/risk-on-off.html'>Risk on, risk off</a>: " + r.by.on + " of " + r.by.of + " metrics say risk on, and it has stood since " + esc(r.by.since) + ".</div>";
    var co = ((doc.record || {}).crash_odds || {}).test || {};
    if (co.down && co.up) big += "<div class='rv-why'>Since 2011, months called risk off were followed by an S&amp;P 500 fall of 7% or more within 3 months " + f1(co.down.fall_pct) + "% of the time, against " + f1(co.up.fall_pct) + "% after risk on calls.</div>";
    var f = h.fall || {};
    if (num(f.odds)) big += "<div class='rv-why'>Chance of a 10% fall in the S&amp;P 500 within 26 weeks: <b>" + Math.round(f.odds * 100) + "%</b> with <a href='/barometers.html'>your watchlists</a> in the risk reading, " +
      Math.round(f.own_odds * 100) + "% without them, " + Math.round(f.usual * 100) + "% usually.</div>";
    big += "<div class='rv-why'>Nearest growth and inflation quadrant: <b>" + esc(h.nearest_quadrant || "") + "</b>" + (h.quadrant_firm ? "" : " (one of the two calls is steady, so this is a lean, not a call)") + ".</div></div>";
    return big;
  }
  function axisTilesHtml(doc) {
    var h = "<div class='pm-tiles rv-tiles'>";
    axisOrder(doc.axes).forEach(function (a) {
      var tn = tone(a.id, a.call);
      h += "<div class='pm-tile rv-tile' data-ax='" + esc(a.id) + "'><div class='lbl'>" + esc(a.name) + " \u00b7 next " + a.h + " months</div>" +
        "<div class='big " + (tn === "hot" ? "warn" : (tn === "cool" ? "rv-cool" : tn)) + "'>" + esc(a.label) + "</div>" +
        "<div class='say'>Score <b>" + sp(a.score) + "</b>" + (num(a.confidence) ? " \u00b7 right " + pctTxt(a.confidence) + " of the time it was made since 2011" : "") +
        (num(a.agreement) ? " \u00b7 " + pctTxt(a.agreement) + " of the weighted readings agree" : "") + "</div>" +
        "<div class='say'>" + verdictTag(a.verdict) + (a.test && num(a.test.hit) ? " right " + f1(a.test.hit) + "% of called months since 2011 (base " + f1(a.test.best_guess) + "%)" : "") + "</div>" +
        "<div class='say'>Change on a year: <b>" + sp(a.year_change) + "</b>" + (a.drivers && a.drivers.length ? " \u00b7 driven by " + a.drivers.slice(0, 2).map(function (d) { return esc(d.name.toLowerCase()) + " (" + (d.lean === "up" ? "\u25b2" : "\u25bc") + ")"; }).join(", ") : "") + "</div>" +
        (doc.state && doc.state[a.id] && doc.state[a.id].text ? "<div class='say pm-dim'>Now: " + esc(doc.state[a.id].text) + "</div>" : "") + "</div>";
    });
    return h + "</div>";
  }
  /* the risk call comes from the risk on, risk off engine: its metrics vote once each, and what counts is how often the S&P 500 fell after each side */
  function votesHtml(axis) {
    var by = axis.by, b = axis.before || {}, fall = function (x) { return x && num(x[0]) && num(x[1]) ? f1(x[0]) + "% / " + f1(x[1]) + "%" : "\u2014"; };
    var h = "<p class='pm-note'>This call is made by <a href='/risk-on-off.html'>Risk on, risk off</a>: <b>" + by.on + " of " + by.of + "</b> metrics say risk on. It put more months in the right order ahead of a fall of 7% than this page's own " + (b.n_legs || 16) +
      " readings, before 2011 and since, so the site gives one answer." + (num(b.score) ? " Those readings score " + sp(b.score) + " today" + (b.call === "up" ? " (risk on)" : b.call === "down" ? " (risk off)" : " (mixed)") + "." : "") + "</p>";
    h += "<div class='pm-scroll'><table class='pm-tbl rv-legs'><thead><tr><th>Metric</th><th>Kind</th><th>Says</th><th class='num'>Falls of 7% after on / off, to 2010</th><th class='num'>Since 2011</th></tr></thead><tbody>";
    (axis.legs || []).forEach(function (g) {
      h += "<tr class='" + (g.tested ? "pick" : "") + "'><td class='nm'>" + esc(g.name) + "</td><td class='pm-dim'>" + esc(g.source) + (g.tested ? "" : ", no vote") + "</td><td>" + (g.lean === "up" ? "\u25b2 on" : g.lean === "down" ? "\u25bc off" : "on its line") +
        "</td><td class='num'>" + fall((g.falls || {}).early) + "</td><td class='num'>" + fall((g.falls || {}).late) + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function legsHtml(axis) {
    if (!axis) return "";
    if (axis.by) return votesHtml(axis);
    var h = "<p class='pm-note'><b>" + esc(axis.name) + "</b> forecasts: " + esc(axis.outcome) + ". " + (axis.n_tested || 0) + " of " + (axis.n_legs || 0) +
      " readings earned a weight on 1996-2010; the rest are shown and carry none.</p>";
    h += "<div class='pm-scroll'><table class='pm-tbl rv-legs'><thead><tr><th>Reading</th><th>From</th><th class='num'>Weight</th><th class='num'>Now (z)</th><th>Leans</th><th class='num'>Pull</th>" +
      "<th class='num'>1996-2010 t</th><th class='num'>Since 2011 t</th><th class='num'>Since 2011 hit</th></tr></thead><tbody>";
    (axis.legs || []).forEach(function (g) {
      var te = g.test || {}, tr = g.train || {};
      h += "<tr class='" + (g.tested ? "pick" : "") + "'><td class='nm'>" + esc(g.name) + "</td><td class='pm-dim'>" + esc(g.source) + "</td><td class='num'>" + (g.w > 0 ? g.w.toFixed(2) : "0") +
        "</td><td class='num " + (num(g.z) ? (g.z >= 0 ? "pos" : "neg") : "") + "'>" + sp(num(g.z) ? g.z * 2.5 : null) + "</td><td>" + (g.lean === "up" ? "\u25b2 up" : (g.lean === "down" ? "\u25bc down" : (g.lean || "\u2014"))) +
        "</td><td class='num'>" + (g.tested ? sp(g.pull) : "\u2014") + "</td><td class='num'>" + (num(tr.t) ? tr.t.toFixed(1) : "\u2014") + "</td><td class='num " + (num(te.t) ? (te.t >= 1 ? "pos" : (te.t <= -1 ? "neg" : "")) : "") + "'>" +
        (num(te.t) ? te.t.toFixed(1) : "\u2014") + "</td><td class='num'>" + (num(te.hit) ? f1(te.hit) + "%" : "\u2014") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function enginesHtml(doc) {
    var rows = engineOrder(doc.engines || []);
    if (!rows.length) return "<div class='pm-empty'>no engine readings today</div>";
    var t = doc.engines_tally || {}, chips = "";
    ["risk", "growth", "inflation", "liquidity", "credit"].forEach(function (ax) { var x = t[ax]; if (!x) return; chips += "<span class='pm-chip'>" + ax + ": " + x.up + " up \u00b7 " + x.down + " down \u00b7 " + x.flat + " flat</span>"; });
    var h = "<div class='pm-chips'>" + chips + "</div><div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Engine</th><th>Reading today</th><th>Leans</th><th>As of</th></tr></thead><tbody>";
    rows.forEach(function (r) {
      var ls = Object.keys(r.lean || {}).map(function (ax) { var l = r.lean[ax]; return "<span class='" + (l === "up" ? "pos" : (l === "down" ? "neg" : "")) + "'>" + esc(ax) + " " + (l === "up" ? "\u25b2" : (l === "down" ? "\u25bc" : "\u25cf")) + "</span>"; }).join(" ");
      h += "<tr><td class='nm'><a href='" + esc(r.page) + "'>" + esc(r.engine) + "</a></td><td class='note'>" + esc(r.read) + "</td><td>" + (ls || "<span class='pm-dim'>context</span>") + "</td><td class='pm-dim'>" + esc(String(r.as_of || "").slice(0, 10)) + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function recordHtml(doc) {
    var h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Axis</th><th>Verdict</th><th class='num'>1996-2010 hit</th><th class='num'>Since 2011 hit</th><th class='num'>Since 2011 base</th>" +
      "<th class='num'>Called months</th><th class='num'>Since 2011 IC t</th><th class='num'>Avg after up call</th><th class='num'>Avg after down call</th></tr></thead><tbody>";
    axisOrder(doc.axes).forEach(function (a) {
      var tr = a.train || {}, te = a.test || {};
      h += "<tr><td class='nm'>" + esc(a.name) + "</td><td>" + verdictTag(a.verdict) + "</td><td class='num'>" + (num(tr.hit) ? f1(tr.hit) + "%" : "\u2014") + "</td><td class='num'>" + (num(te.hit) ? f1(te.hit) + "%" : "\u2014") +
        "</td><td class='num'>" + (num(te.best_guess) ? f1(te.best_guess) + "%" : "\u2014") + "</td><td class='num'>" + (te.called != null ? te.called + " of " + te.n : "\u2014") + "</td><td class='num'>" + (num(te.t) ? te.t.toFixed(1) : "\u2014") +
        "</td><td class='num'>" + sp(te.avg_when_up) + "</td><td class='num'>" + sp(te.avg_when_down) + "</td></tr>";
    });
    h += "</tbody></table></div>";
    var rt = (doc.record || {}).risk_timing || {}, co = (doc.record || {}).crash_odds || {};
    function row(nm, x) { x = x || {}; var r = x.rule || {}, hd = x.hold || {}; return "<tr><td class='nm'>" + nm + "</td><td class='num'>" + f1(r.cagr) + "%</td><td class='num'>" + f1(r.vol) + "%</td><td class='num'>" + (num(x.sharpe_rule) ? x.sharpe_rule.toFixed(2) : "\u2014") + "</td><td class='num neg'>" + f1(r.worst) + "%</td><td class='num'>" + f1(hd.cagr) + "%</td><td class='num'>" + f1(hd.vol) + "%</td><td class='num'>" + (num(x.sharpe_hold) ? x.sharpe_hold.toFixed(2) : "\u2014") + "</td><td class='num neg'>" + f1(hd.worst) + "%</td></tr>"; }
    h += "<h3 class='pm-sub'>The risk call as a rule: S&amp;P 500 when risk on, half when mixed, 3-month bills when risk off (monthly)</h3><div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Years</th><th class='num'>Rule a year</th><th class='num'>Rule vol</th><th class='num'>Rule Sharpe</th><th class='num'>Rule worst fall</th><th class='num'>Hold a year</th><th class='num'>Hold vol</th><th class='num'>Hold Sharpe</th><th class='num'>Hold worst fall</th></tr></thead><tbody>" +
      row("1996-2010 (weights set here)", rt.train) + row("2011 onward (never seen)", rt.test) + "</tbody></table></div>";
    function crow(nm, x) { x = x || {}; return "<tr><td class='nm'>" + nm + "</td>" + ["up", "mixed", "down"].map(function (c) { var v = x[c]; return "<td class='num'>" + (v ? f1(v.fall_pct) + "% <span class='pm-dim'>(" + v.n + " months, avg worst " + f1(v.avg_worst) + "%)</span>" : "\u2014") + "</td>"; }).join("") + "</tr>"; }
    h += "<h3 class='pm-sub'>How often the S&amp;P 500 fell 7% or more within the next 3 months, by risk call</h3><div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Years</th><th class='num'>After risk on</th><th class='num'>After mixed</th><th class='num'>After risk off</th></tr></thead><tbody>" +
      crow("1996-2010", co.train) + crow("2011 onward", co.test) + "</tbody></table></div>";
    return h;
  }
  /* ---------------------------------------------------------------- canvas chart: lines, stacked areas, a second axis */
  function toTime(s) { s = String(s); return Date.parse((s.length === 7 ? s + "-15" : s.slice(0, 10)) + "T00:00:00Z"); }
  function chart(host, opt) {
    if (!host) return;
    host.innerHTML = "";
    var W = host.clientWidth || 800, H = opt.h || 260, dpr = (typeof window !== "undefined" && window.devicePixelRatio) || 1;
    var cv = document.createElement("canvas"); cv.width = W * dpr; cv.height = H * dpr; cv.style.width = W + "px"; cv.style.height = H + "px"; cv.style.display = "block";
    var tip = document.createElement("div"); tip.className = "pm-tip"; tip.style.display = "none";
    host.style.position = "relative"; host.appendChild(cv); host.appendChild(tip);
    var g = cv.getContext("2d"); if (!g) return;
    g.scale(dpr, dpr);
    var series = opt.series.map(function (s) { return { s: s, pts: s.pts.map(function (p) { return [toTime(p[0]), p[1], p[0]]; }) }; });
    var t0 = Infinity, t1 = -Infinity, rng = { l: [Infinity, -Infinity], r: [Infinity, -Infinity] };
    series.forEach(function (S) {
      var ax = S.s.right ? "r" : "l";
      S.pts.forEach(function (p) { if (!num(p[1])) return; t0 = Math.min(t0, p[0]); t1 = Math.max(t1, p[0]); var v = S.s.stackTop != null ? S.s.stackTop(p) : p[1]; rng[ax][0] = Math.min(rng[ax][0], v); rng[ax][1] = Math.max(rng[ax][1], v); });
    });
    if (t0 === Infinity) { host.innerHTML = "<div class='pm-empty'>no data</div>"; return; }
    ["l", "r"].forEach(function (ax) {
      var R = rng[ax]; if (R[0] === Infinity) return;
      if (opt.zero) { R[0] = Math.min(R[0], 0); R[1] = Math.max(R[1], 0); }
      if (ax === "l" && opt.lo != null) R[0] = opt.lo; if (ax === "l" && opt.hi != null) R[1] = opt.hi;
      if (R[1] === R[0]) { R[1] += 1; R[0] -= 1; }
      if (!(ax === "l" && opt.lo != null)) { var pad = (R[1] - R[0]) * 0.06; R[1] += pad; R[0] -= pad; }
    });
    var hasR = rng.r[0] !== Infinity;
    var L = 50, Rm = hasR ? 50 : 10, T = 10, B = 22;
    function X(t) { return L + (t - t0) / (t1 - t0 || 1) * (W - L - Rm); }
    function Y(v, ax) { var R = rng[ax || "l"]; return T + (R[1] - v) / (R[1] - R[0]) * (H - T - B); }
    g.fillStyle = "#000"; g.fillRect(0, 0, W, H);
    g.strokeStyle = "#1c1c1c"; g.fillStyle = "#8c8c8c"; g.font = "10px IBM Plex Mono, monospace"; g.lineWidth = 1;
    for (var k = 0; k <= 4; k++) {
      var yy = T + (H - T - B) * (1 - k / 4), vl = rng.l[0] + (rng.l[1] - rng.l[0]) * k / 4;
      g.beginPath(); g.moveTo(L, yy); g.lineTo(W - Rm, yy); g.stroke();
      g.fillText(opt.fmt ? opt.fmt(vl) : vl.toFixed(0), 4, yy + 3);
      if (hasR) { var vr = rng.r[0] + (rng.r[1] - rng.r[0]) * k / 4; g.fillText(opt.fmtR ? opt.fmtR(vr) : vr.toFixed(0), W - Rm + 4, yy + 3); }
    }
    var y0 = new Date(t0).getUTCFullYear(), y1 = new Date(t1).getUTCFullYear(), step = Math.max(1, Math.ceil((y1 - y0) / Math.max(4, Math.floor(W / 80))));
    for (var yr = y0 + 1; yr <= y1; yr += step) { var tx = X(Date.UTC(yr, 0, 1)); g.fillText(String(yr), tx - 12, H - 6); g.beginPath(); g.moveTo(tx, T); g.lineTo(tx, H - B); g.stroke(); }
    if (opt.split) { var sx = X(toTime(opt.split)); g.strokeStyle = "#F0B42966"; g.setLineDash([2, 4]); g.beginPath(); g.moveTo(sx, T); g.lineTo(sx, H - B); g.stroke(); g.setLineDash([]); g.fillStyle = "#F0B429"; g.fillText("tested from here", sx + 4, H - B - 6); }
    if (opt.zero && rng.l[0] < 0) { g.strokeStyle = "#555"; g.setLineDash([3, 3]); g.beginPath(); g.moveTo(L, Y(0)); g.lineTo(W - Rm, Y(0)); g.stroke(); g.setLineDash([]); }
    series.forEach(function (S) {
      var s = S.s, ax = s.right ? "r" : "l";
      if (s.area) {
        g.fillStyle = s.fill || s.color; g.beginPath(); var st = false, lastX = null;
        S.pts.forEach(function (p) { if (!num(p[1])) return; var x = X(p[0]), top = s.stackTop ? s.stackTop(p) : p[1]; if (!st) { g.moveTo(x, Y(s.base ? s.base(p) : 0, ax)); st = true; } g.lineTo(x, Y(top, ax)); lastX = x; });
        for (var i = S.pts.length - 1; i >= 0; i--) { var p = S.pts[i]; if (!num(p[1])) continue; g.lineTo(X(p[0]), Y(s.base ? s.base(p) : 0, ax)); }
        g.closePath(); g.fill();
        return;
      }
      if (s.bars) {
        var bw = Math.max(1, (W - L - Rm) / S.pts.length * 0.8);
        S.pts.forEach(function (p) { if (!num(p[1])) return; g.fillStyle = p[1] >= 0 ? (s.color || COL.up) : (s.colorDn || COL.dn); var y = Y(p[1], ax), yz = Y(0, ax); g.fillRect(X(p[0]) - bw / 2, Math.min(y, yz), bw, Math.abs(yz - y)); });
        return;
      }
      g.strokeStyle = s.color; g.lineWidth = s.w || 1.6; g.setLineDash(s.dash ? [4, 3] : []);
      g.beginPath(); var on = false;
      S.pts.forEach(function (p) { if (!num(p[1])) { on = false; return; } var x = X(p[0]), y = Y(p[1], ax); if (on) g.lineTo(x, y); else { g.moveTo(x, y); on = true; } });
      g.stroke(); g.setLineDash([]);
    });
    var lg = opt.series.filter(function (s) { return s.name; }), lx = L + 6;
    g.font = "10.5px IBM Plex Mono, monospace";
    lg.forEach(function (s) { g.fillStyle = s.color; g.fillRect(lx, T + 4, 9, 9); g.fillStyle = "#cfcfcf"; var t = s.name + (s.right ? " (right)" : ""); g.fillText(t, lx + 13, T + 12); lx += 22 + g.measureText(t).width; });
    cv.addEventListener("mousemove", function (e) {
      var rc = cv.getBoundingClientRect(), x = e.clientX - rc.left, t = t0 + (x - L) / (W - L - Rm) * (t1 - t0);
      var lines = [];
      series.forEach(function (S) {
        var best = null; for (var i = 0; i < S.pts.length; i++) { if (S.pts[i][0] <= t) best = S.pts[i]; else break; }
        if (best && num(best[1]) && S.s.name) { if (!lines.length) lines.push(monthWord(String(best[2]).slice(0, 7))); lines.push("<span style='color:" + S.s.color + "'>\u25cf</span> " + esc(S.s.name) + " " + ((S.s.right ? opt.fmtR : opt.fmt) ? (S.s.right ? opt.fmtR : opt.fmt)(best[1]) : best[1].toFixed(1))); }
      });
      if (!lines.length) return;
      tip.innerHTML = lines.join("<br>"); tip.style.display = "block"; tip.style.left = Math.min(W - 260, Math.max(0, x + 12)) + "px"; tip.style.top = "8px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }

  /* ---------------------------------------------------------------- mount */
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var st = { doc: null, hist: null, ax: "risk", hview: "score", hax: "risk" };
    function get(u) { return win.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }); }
    function axisById(id) { return ((st.doc || {}).axes || []).filter(function (a) { return a.id === id; })[0]; }
    function drawLegs() {
      var a = axisById(st.ax); $("rv-legs").innerHTML = legsHtml(a);
      Array.prototype.forEach.call(d.querySelectorAll("[data-rv-ax]"), function (b) { b.classList.toggle("on", b.getAttribute("data-rv-ax") === st.ax); });
    }
    function drawHist() {
      if (!st.hist) return;
      var ms = st.hist.months || [], ax = st.hax, sc = (st.hist.axes || {})[ax] || [], band = st.hist.band || 0.1;
      Array.prototype.forEach.call(d.querySelectorAll("[data-rv-hax]"), function (b) { b.classList.toggle("on", b.getAttribute("data-rv-hax") === ax); });
      Array.prototype.forEach.call(d.querySelectorAll("[data-rv-hv]"), function (b) { b.classList.toggle("on", b.getAttribute("data-rv-hv") === st.hview); });
      var tr = TRUTH[ax], truth = ((st.hist.truth || {})[tr[0]] || []);
      if (st.hview === "yoy") {
        chart($("rv-hist"), { zero: true, split: "2011-01", fmt: function (v) { return sp(v, 2); }, series: [
          { name: "score change on a year", color: COL.acc, bars: true, pts: yoyDiff(ms, sc).filter(function (p) { return p[0] >= "1997-01"; }) }] });
      } else {
        chart($("rv-hist"), { zero: true, split: "2011-01", fmt: function (v) { return sp(v, 2); }, fmtR: function (v) { return v.toFixed(ax === "risk" || ax === "dollar" ? 0 : 1); }, series: [
          { name: "score (above +" + band + " = up call, below \u2212" + band + " = down call)", color: COL.cyan, bars: true, colorDn: COL.dn, pts: pairs(ms, sc, "1996-01") },
          { name: tr[1], color: COL.amber, right: true, w: 1.4, pts: pairs(ms, truth, "1996-01") }] });
      }
    }
    get("/data/regime-verdict.json").then(function (doc) {
      st.doc = doc;
      $("rv-status").innerHTML = statusHtml(doc);
      $("rv-head").innerHTML = headlineHtml(doc);
      $("rv-tiles").innerHTML = axisTilesHtml(doc);
      $("rv-engines").innerHTML = enginesHtml(doc);
      $("rv-record").innerHTML = recordHtml(doc);
      var bar = $("rv-axbar"); if (bar) bar.innerHTML = axisOrder(doc.axes).map(function (a) { return "<button data-rv-ax='" + esc(a.id) + "'>" + esc(a.name) + "</button>"; }).join("");
      var hb = $("rv-haxbar"); if (hb) hb.innerHTML = axisOrder(doc.axes).map(function (a) { return "<button data-rv-hax='" + esc(a.id) + "'>" + esc(a.name) + "</button>"; }).join("");
      drawLegs();
      d.body.setAttribute("data-rv-ready", "1");
      get("/data/regime-verdict/history.json").then(function (h) { st.hist = h; drawHist(); d.body.setAttribute("data-rv-hist", "1"); })
        .catch(function (e) { $("rv-hist").innerHTML = "<div class='pm-empty'>could not load the history (" + esc(e && e.message) + ")</div>"; });
    }).catch(function (e) { $("rv-status").innerHTML = "Could not load the regime verdict (" + esc(e && e.message) + ")."; });
    d.addEventListener("click", function (e) {
      var t = e.target && e.target.closest ? e.target.closest("[data-rv-ax],[data-rv-hax],[data-rv-hv],.rv-tile") : null;
      if (!t) return;
      if (t.hasAttribute("data-rv-ax")) { st.ax = t.getAttribute("data-rv-ax"); drawLegs(); }
      else if (t.hasAttribute("data-rv-hax")) { st.hax = t.getAttribute("data-rv-hax"); drawHist(); }
      else if (t.hasAttribute("data-rv-hv")) { st.hview = t.getAttribute("data-rv-hv"); drawHist(); }
      else if (t.classList.contains("rv-tile")) { st.ax = st.hax = t.getAttribute("data-ax"); drawLegs(); drawHist(); var s = $("s-axes"); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: "smooth", block: "start" }); }
    });
    var rt = null;
    win.addEventListener("resize", function () { clearTimeout(rt); rt = setTimeout(drawHist, 250); });
  }

  var API = { VERSION: VERSION, mount: mount, axisOrder: axisOrder, engineOrder: engineOrder, yoyDiff: yoyDiff, pairs: pairs, tone: tone, verdictTag: verdictTag,
    statusHtml: statusHtml, headlineHtml: headlineHtml, axisTilesHtml: axisTilesHtml, legsHtml: legsHtml, enginesHtml: enginesHtml, recordHtml: recordHtml };
  if (typeof module !== "undefined" && module.exports) module.exports = API;
  if (typeof window !== "undefined") window.JHRegimeVerdict = API;
})();
