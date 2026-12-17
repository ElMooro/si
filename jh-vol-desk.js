/* jh-vol-desk.js - the Volatility Desk page (vol-desk.html), drawn from data/vol-desk.json and data/vol-desk/history.json.
 *
 * Khalid, 2026-12-17, "build all of them" (item 7): implied vol by strike and expiry, skew, term structure, implied vs
 * realised vol and the variance risk premium, and the VIX term structure.
 *
 * VIX first, then the S&P 500 surface, every market's skew, the VIX history weekly since 1990 with the change on a year,
 * the premium earned month by month since 1990, and what the S&P 500 did next at each level of the VIX.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHVolDesk = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function num(v, d) { return isNum(v) ? v.toFixed(d == null ? 1 : d) : "–"; }
  function sg(v, d) { return isNum(v) ? (v > 0 ? "+" : "") + v.toFixed(d == null ? 1 : d) : "–"; }
  function tone(v) { return !isNum(v) ? "dim" : v > 0 ? "up" : v < 0 ? "down" : ""; }
  function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }
  function px(v) { return !isNum(v) ? "–" : Math.abs(v) >= 1000 ? v.toLocaleString("en-US", { maximumFractionDigits: 0 }) : Math.abs(v) >= 100 ? v.toFixed(1) : v.toFixed(2); }
  function heat(v, span) {
    if (!isNum(v)) return "#111";
    var t = clamp(v / span, -1, 1), a = Math.abs(t);
    var base = t >= 0 ? [21, 128, 61] : [185, 28, 28], z = [26, 26, 26];
    return "rgb(" + [0, 1, 2].map(function (i) { return Math.round(z[i] + (base[i] - z[i]) * Math.pow(a, 0.75)); }).join(",") + ")";
  }
  function volHeat(v, lo, hi) {   // low vol dark blue .. high vol hot red
    if (!isNum(v)) return "#111";
    var t = clamp((v - lo) / (hi - lo || 1), 0, 1);
    var a = [20, 40, 90], m = [120, 90, 20], b = [200, 30, 30];
    var c = t < 0.5 ? a.map(function (x, i) { return x + (m[i] - x) * t * 2; }) : m.map(function (x, i) { return x + (b[i] - x) * (t - 0.5) * 2; });
    return "rgb(" + c.map(Math.round).join(",") + ")";
  }
  function pctTag(p) { return isNum(p) ? "<span class='dim'>" + num(p, 0) + "th pct</span>" : ""; }

  /* ------------------------------------------------------------------ top: VIX now */
  function tilesHtml(D) {
    var n = D.now || {}, f = D.futures_read || {};
    var T = [
      ["VIX", num(n.vix, 2), pctTag(n.vix_pct) + " of every day since 1990 · " + sg(n.vix_yoy, 1) + " pts on a year", n.vix_pct >= 80 ? "down" : n.vix_pct <= 20 ? "up" : ""],
      ["S&P 500 realised, 21 days", num(n.rv21, 1), "how much the index actually moved, yearly terms", ""],
      ["Variance risk premium", sg(n.vrp, 1), "VIX minus realised · " + pctTag(n.vrp_pct) + " · options " + (isNum(n.vrp) && n.vrp < 0 ? "cheaper than the moves" : "pricing more than the moves"), tone(n.vrp)],
      ["VIX / VIX3M", num(n.ratio, 3), (n.term === "BACKWARDATION" ? "<b class='down'>BACKWARDATION</b>: near-term fear above three-month" : "<b class='up'>CONTANGO</b>: the usual calm shape") + " · " + pctTag(n.ratio_pct), n.term === "BACKWARDATION" ? "down" : "up"],
      ["VIX futures", f.shape ? esc(f.shape) : "–", isNum(f.m1) ? "front " + num(f.m1, 2) + ", next " + num(f.m2, 2) + " (" + sg(f.m1_m2_pct, 1) + "%), front vs spot " + sg(f.spot_m1_pct, 1) + "%" : "settlements not read", f.shape === "BACKWARDATION" ? "down" : "up"],
      ["SKEW", num(n.skew, 1), "price of far out-of-the-money S&P puts · " + pctTag(n.skew_pct), ""],
      ["VVIX", num(n.vvix, 1), "volatility of the VIX itself · " + pctTag(n.vvix_pct), ""]];
    return T.map(function (t) {
      return "<div class='vd-tile'><div class='vd-lbl'>" + esc(t[0]) + "</div><div class='vd-tv " + t[3] + "'>" + t[1] + "</div><div class='vd-ts'>" + t[2] + "</div></div>";
    }).join("") + "<p class='vd-fine'>As of the Cboe close on " + esc(n.date || "") + ". Percentiles rank today against every day each index has a record.</p>";
  }

  /* ------------------------------------------------------------------ VIX curve: spot indexes now / a week / a month / a year ago, and futures */
  function curveSvg(D) {
    var C = D.curves || {}, F = (D.futures || []).filter(function (f) { return isNum(f.px) && isNum(f.days); });
    var sets = [["now", "#F0B429", "today"], ["week", "#a3a3a3", "a week ago"], ["month", "#60a5fa", "a month ago"], ["year", "#a78bfa", "a year ago"]];
    var all = [];
    sets.forEach(function (s) { (C[s[0]] || []).forEach(function (p) { all.push(p); }); });
    F.forEach(function (f) { all.push([f.days, f.sym, f.px]); });
    if (!all.length) return "<p class='vd-fine'>No curve today.</p>";
    var W = 760, H = 280, L = 44, R = 16, T = 14, B = 34;
    var xs = all.map(function (p) { return Math.log(Math.max(1, p[0])); }), ys = all.map(function (p) { return p[2]; });
    var x0 = Math.min.apply(null, xs), x1 = Math.max.apply(null, xs), lo = Math.floor(Math.min.apply(null, ys) - 1), hi = Math.ceil(Math.max.apply(null, ys) + 1);
    function X(d) { return L + (Math.log(Math.max(1, d)) - x0) / (x1 - x0 || 1) * (W - L - R); }
    function Y(v) { return T + (1 - (v - lo) / (hi - lo || 1)) * (H - T - B); }
    var s = "<svg class='vd-svg' viewBox='0 0 " + W + " " + H + "' data-chart='curve'>";
    for (var g = 0; g <= 4; g++) { var v = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(v) + "' y2='" + Y(v) + "' stroke='#1f1f1f'/><text class='vd-ax' x='" + (L - 5) + "' y='" + (Y(v) + 3) + "' text-anchor='end'>" + num(v, 0) + "</text>"; }
    sets.slice().reverse().forEach(function (st) {
      var P = (C[st[0]] || []).slice().sort(function (a, b) { return a[0] - b[0]; });
      if (!P.length) return;
      s += "<path d='" + P.map(function (p, i) { return (i ? "L" : "M") + X(p[0]).toFixed(1) + "," + Y(p[2]).toFixed(1); }).join("") + "' fill='none' stroke='" + st[1] + "' stroke-width='" + (st[0] === "now" ? 2.4 : 1.3) + "'/>";
      P.forEach(function (p) { s += "<circle cx='" + X(p[0]).toFixed(1) + "' cy='" + Y(p[2]).toFixed(1) + "' r='" + (st[0] === "now" ? 3.5 : 2.2) + "' fill='" + st[1] + "'><title>" + esc(p[1] + " " + st[2] + ": " + p[2]) + "</title></circle>"; });
    });
    if (F.length) {
      s += "<path d='" + F.map(function (f, i) { return (i ? "L" : "M") + X(f.days).toFixed(1) + "," + Y(f.px).toFixed(1); }).join("") + "' fill='none' stroke='#22c55e' stroke-width='1.8' stroke-dasharray='5 3'/>";
      F.forEach(function (f) { s += "<rect x='" + (X(f.days) - 3) + "' y='" + (Y(f.px) - 3) + "' width='6' height='6' fill='#22c55e'><title>" + esc(f.sym + " (" + f.exp + "): " + f.px) + "</title></rect>"; });
    }
    var labs = (C.now || []).slice().sort(function (a, b) { return a[0] - b[0]; });
    labs.forEach(function (p) { s += "<text class='vd-ax' x='" + X(p[0]) + "' y='" + (H - 18) + "' text-anchor='middle'>" + esc(p[1]) + "</text>"; });
    [1, 9, 30, 90, 180, 365].forEach(function (d) { if (Math.log(d) >= x0 && Math.log(d) <= x1) s += "<text class='vd-ax' x='" + X(d) + "' y='" + (H - 5) + "' text-anchor='middle' fill='#555'>" + d + "d</text>"; });
    return s + "</svg>";
  }

  /* ------------------------------------------------------------------ every vol index */
  function indexesHtml(D) {
    var I = D.indexes || [];
    return "<table class='vd-t'><thead><tr><th class='l'>Index</th><th>Last</th><th>Day</th><th>Month</th><th>Year</th><th>Year %</th><th>Rank, all days</th><th>Rank, 5 years</th><th>Range since</th><th class='l'>Where it sits</th></tr></thead><tbody>" +
      I.map(function (r, i) {
        var w = isNum(r.last) && isNum(r.lo) && isNum(r.hi) ? clamp((r.last - r.lo) / (r.hi - r.lo || 1), 0, 1) * 100 : null;
        return "<tr class='" + (i === 0 ? "pin" : "") + "'><td class='l'><b>" + esc(r.sym) + "</b> <span class='dim'>" + esc(r.name) + "</span></td><td>" + num(r.last, 2) + "</td>" +
          "<td class='" + tone(-r.d1) + "'>" + sg(r.d1, 2) + "</td><td class='" + tone(-r.m1) + "'>" + sg(r.m1, 2) + "</td><td class='" + tone(-r.yoy) + "'>" + sg(r.yoy, 2) + "</td><td class='" + tone(-r.yoy_pct) + "'>" + sg(r.yoy_pct, 1) + "%</td>" +
          "<td class='c' style='background:" + volHeat(r.pct, 0, 100) + "'>" + num(r.pct, 0) + "</td><td class='c' style='background:" + volHeat(r.pct_5y, 0, 100) + "'>" + num(r.pct_5y, 0) + "</td>" +
          "<td>" + esc(r.since || "") + "</td><td class='l'>" + (w == null ? "–" : "<span class='vd-range'><i style='left:" + w.toFixed(0) + "%'></i></span> <span class='dim'>" + num(r.lo, 1) + "–" + num(r.hi, 1) + " (middle 98%)</span>") + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  /* ------------------------------------------------------------------ the surface: tenor x moneyness */
  function surfaceHtml(S) {
    var s = (S || {}).surface || {}, G = s.grid || [], M = s.moneyness || [], T = s.tenors || [];
    if (!G.length) return "<p class='vd-fine'>No surface for this market today.</p>";
    var flat = [].concat.apply([], G).filter(isNum), lo = Math.min.apply(null, flat), hi = Math.max.apply(null, flat);
    return "<table class='vd-t vd-heat'><thead><tr><th class='l'>Days \\ strike vs spot</th>" + M.map(function (m) { return "<th>" + num(m * 100, m === 0.975 || m === 1.025 ? 1 : 0) + "%</th>"; }).join("") + "</tr></thead><tbody>" +
      G.map(function (row, i) {
        return "<tr><td class='l'><b>" + T[i] + "</b></td>" + row.map(function (v, j) { return "<td class='c' style='background:" + volHeat(v, lo, hi) + "' title='" + T[i] + " days, strike " + num(M[j] * 100, 1) + "% of spot: " + num(v, 1) + "'>" + num(v, 1) + "</td>"; }).join("") + "</tr>";
      }).join("") + "</tbody></table>";
  }
  function deltasHtml(S) {
    var s = (S || {}).surface || {}, Dl = s.deltas || [], T = s.tenors || [];
    if (!Dl.length) return "";
    var K = ["10P", "25P", "ATM", "25C", "10C"];
    return "<table class='vd-t'><thead><tr><th class='l'>Days</th>" + K.map(function (k) { return "<th>" + k + "</th>"; }).join("") + "<th>25Δ risk reversal</th><th>25Δ butterfly</th></tr></thead><tbody>" +
      Dl.map(function (d, i) {
        var rr = isNum(d["25C"]) && isNum(d["25P"]) ? d["25C"] - d["25P"] : null, bf = isNum(d["25C"]) && isNum(d["25P"]) && isNum(d.ATM) ? (d["25C"] + d["25P"]) / 2 - d.ATM : null;
        return "<tr><td class='l'><b>" + T[i] + "</b></td>" + K.map(function (k) { return "<td>" + num(d[k], 1) + "</td>"; }).join("") + "<td class='" + tone(rr) + "'>" + sg(rr, 2) + "</td><td>" + sg(bf, 2) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function termSvg(S) {
    var P = (((S || {}).surface || {}).term || []).filter(function (p) { return isNum(p[1]); });
    if (P.length < 2) return "<p class='vd-fine'>Not enough expiries for a term structure.</p>";
    var W = 360, H = 170, L = 36, R = 10, T = 10, B = 24, lo = Math.floor(Math.min.apply(null, P.map(function (p) { return p[1]; })) - 1), hi = Math.ceil(Math.max.apply(null, P.map(function (p) { return p[1]; })) + 1);
    function X(d) { return L + (Math.log(d) - Math.log(P[0][0])) / (Math.log(P[P.length - 1][0]) - Math.log(P[0][0]) || 1) * (W - L - R); }
    function Y(v) { return T + (1 - (v - lo) / (hi - lo || 1)) * (H - T - B); }
    var s = "<svg class='vd-svg' viewBox='0 0 " + W + " " + H + "'><path d='" + P.map(function (p, i) { return (i ? "L" : "M") + X(p[0]).toFixed(1) + "," + Y(p[1]).toFixed(1); }).join("") + "' fill='none' stroke='#F0B429' stroke-width='2'/>";
    P.forEach(function (p) { s += "<circle cx='" + X(p[0]) + "' cy='" + Y(p[1]) + "' r='3' fill='#F0B429'/><text class='vd-ax' x='" + X(p[0]) + "' y='" + (H - 8) + "' text-anchor='middle'>" + p[0] + "d</text>"; });
    s += "<text class='vd-ax' x='" + (L - 4) + "' y='" + (Y(hi) + 4) + "' text-anchor='end'>" + hi + "</text><text class='vd-ax' x='" + (L - 4) + "' y='" + (Y(lo) + 4) + "' text-anchor='end'>" + lo + "</text>";
    return s + "</svg>";
  }
  function smileSvg(S) {
    var s = (S || {}).surface || {}, G = s.grid || [], M = s.moneyness || [], T = s.tenors || [];
    if (!G.length) return "";
    var cols = ["#F0B429", "#60a5fa", "#a78bfa", "#22c55e", "#f472b6", "#e5e5e5", "#94a3b8"];
    var flat = [].concat.apply([], G).filter(isNum), lo = Math.floor(Math.min.apply(null, flat) - 1), hi = Math.ceil(Math.max.apply(null, flat) + 1);
    var W = 360, H = 170, L = 36, R = 10, Tp = 10, B = 24;
    function X(m) { return L + (m - M[0]) / (M[M.length - 1] - M[0] || 1) * (W - L - R); }
    function Y(v) { return Tp + (1 - (v - lo) / (hi - lo || 1)) * (H - Tp - B); }
    var out = "<svg class='vd-svg' viewBox='0 0 " + W + " " + H + "'>";
    G.forEach(function (row, i) {
      var d = ""; row.forEach(function (v, j) { if (isNum(v)) d += (d ? "L" : "M") + X(M[j]).toFixed(1) + "," + Y(v).toFixed(1); });
      out += "<path d='" + d + "' fill='none' stroke='" + cols[i % cols.length] + "' stroke-width='1.6'><title>" + T[i] + " days</title></path>";
    });
    [M[0], 1, M[M.length - 1]].forEach(function (m) { out += "<text class='vd-ax' x='" + X(m) + "' y='" + (H - 8) + "' text-anchor='middle'>" + num(m * 100, 0) + "%</text>"; });
    out += "<text class='vd-ax' x='" + (L - 4) + "' y='" + (Y(hi) + 4) + "' text-anchor='end'>" + hi + "</text><text class='vd-ax' x='" + (L - 4) + "' y='" + (Y(lo) + 4) + "' text-anchor='end'>" + lo + "</text></svg>";
    out += "<div class='vd-legend'>" + T.map(function (t, i) { return "<span><i style='background:" + cols[i % cols.length] + "'></i>" + t + " days</span>"; }).join("") + "</div>";
    return out;
  }
  function pickerHtml(D, pick) {
    return (D.surfaces || []).map(function (s) { return "<button class='vd-btn' data-surf='" + esc(s.key) + "' aria-pressed='" + (s.key === pick) + "'>" + esc(s.key === "SP500" ? "S&P 500" : s.key) + "</button>"; }).join("");
  }

  /* ------------------------------------------------------------------ every market's skew and premium */
  var SK = [["name", "Market", "l"], ["atm30", "IV 30d"], ["rv21", "Realised 21d"], ["vrp", "IV − RV"], ["rr25", "25Δ risk rev."], ["bf25", "25Δ fly"],
    ["skew90_110", "90% − 110% vol"], ["term_7_30", "7d − 30d"], ["term_90_30", "90d − 30d"], ["move_day", "Move ±1 day"], ["vi", "Vol index"]];
  function skewHtml(D, sortKey, desc) {
    var rows = (D.surfaces || []).map(function (s) { var x = {}; SK.forEach(function (c) { x[c[0]] = s[c[0]]; }); x.key = s.key; x.vi = s.vol_index; x.spot = s.spot; return x; });
    if (sortKey && sortKey !== "default") {
      var head = rows[0] && rows[0].key === "SP500" ? [rows.shift()] : [];
      rows.sort(function (a, b) { var x = sortKey === "vi" ? (a.vi || {}).pct : a[sortKey], y = sortKey === "vi" ? (b.vi || {}).pct : b[sortKey]; if (sortKey === "name") return String(x).localeCompare(String(y)) * (desc ? -1 : 1); if (!isNum(x)) return 1; if (!isNum(y)) return -1; return desc ? y - x : x - y; });
      rows = head.concat(rows);
    }
    return "<table class='vd-t' id='vd-skew-t'><thead><tr>" + SK.map(function (c) { return "<th class='" + (c[2] || "") + "' data-sk='" + c[0] + "'>" + esc(c[1]) + (sortKey === c[0] ? (desc ? " ▾" : " ▴") : "") + "</th>"; }).join("") + "</tr></thead><tbody>" +
      rows.map(function (r) {
        var vi = r.vi || {};
        return "<tr data-surf='" + esc(r.key) + "' class='" + (r.key === "SP500" ? "pin" : "") + "'><td class='l'><b>" + esc(r.name) + "</b></td><td>" + num(r.atm30, 1) + "</td><td>" + num(r.rv21, 1) + "</td>" +
          "<td class='c' style='background:" + heat(r.vrp, 8) + "'>" + sg(r.vrp, 1) + "</td><td class='c' style='background:" + heat(r.rr25, 6) + "'>" + sg(r.rr25, 2) + "</td><td>" + sg(r.bf25, 2) + "</td>" +
          "<td class='c' style='background:" + heat(-(r.skew90_110 || 0), 12) + "'>" + sg(r.skew90_110, 1) + "</td><td class='" + tone(-r.term_7_30) + "'>" + sg(r.term_7_30, 1) + "</td><td class='" + tone(r.term_90_30) + "'>" + sg(r.term_90_30, 1) + "</td>" +
          "<td>±" + px(r.move_day) + "</td><td>" + (vi.code ? esc(vi.code) + " " + num(vi.last, 1) + " <span class='dim'>" + num(vi.pct, 0) + "th</span>" : "–") + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  /* ------------------------------------------------------------------ history since 1990 */
  function spanRows(H, span) {
    var W = (H || {}).weekly || [];
    if (span === "max" || !W.length) return W;
    var yrs = { "1y": 1, "5y": 5, "10y": 10, "20y": 20 }[span] || 100, last = new Date(W[W.length - 1][0]);
    var cut = new Date(last.getTime() - yrs * 365.25 * 864e5).toISOString().slice(0, 10);
    return W.filter(function (r) { return r[0] >= cut; });
  }
  function lineSvg(rows, series, opt) {
    opt = opt || {};
    var W = 560, H = 220, L = 44, R = 10, T = 10, B = 24;
    var pts = rows.filter(function (r) { return series.some(function (s) { return isNum(r[s[0]]); }); });
    if (pts.length < 2) return "<p class='vd-fine'>No history in this span.</p>";
    var ys = []; pts.forEach(function (r) { series.forEach(function (s) { if (isNum(r[s[0]])) ys.push(r[s[0]]); }); });
    var lo = opt.zero ? Math.min(0, Math.min.apply(null, ys)) : Math.min.apply(null, ys), hi = Math.max.apply(null, ys);
    if (opt.cap) hi = Math.min(hi, opt.cap);
    function X(i) { return L + i / (pts.length - 1) * (W - L - R); }
    function Y(v) { return T + (1 - (clamp(v, lo, hi) - lo) / (hi - lo || 1)) * (H - T - B); }
    var s = "<svg class='vd-svg' viewBox='0 0 " + W + " " + H + "' data-n='" + pts.length + "'>";
    for (var g = 0; g <= 4; g++) { var v = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(v) + "' y2='" + Y(v) + "' stroke='#1a1a1a'/><text class='vd-ax' x='" + (L - 4) + "' y='" + (Y(v) + 3) + "' text-anchor='end'>" + num(v, 0) + "</text>"; }
    if (lo < 0 && hi > 0) s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(0) + "' y2='" + Y(0) + "' stroke='#555'/>";
    series.forEach(function (sr) {
      var d = "", up = true;
      pts.forEach(function (r, i) { var v = r[sr[0]]; if (!isNum(v)) { up = true; return; } d += (up ? "M" : "L") + X(i).toFixed(1) + "," + Y(v).toFixed(1); up = false; });
      s += "<path d='" + d + "' fill='none' stroke='" + sr[1] + "' stroke-width='" + (sr[2] || 1.3) + "'/>";
    });
    var n = pts.length, step = Math.max(1, Math.floor(n / 5));
    for (var i = 0; i < n; i += step) s += "<text class='vd-ax' x='" + X(i) + "' y='" + (H - 6) + "' text-anchor='middle'>" + esc(pts[i][0].slice(0, 4)) + "</text>";
    s += "<rect x='" + L + "' y='" + T + "' width='" + (W - L - R) + "' height='" + (H - T - B) + "' fill='transparent' data-hover='1'/>";
    return s + "</svg>";
  }
  function histCharts(H, span) {
    var f = (H || {}).fields || [], ix = function (k) { return f.indexOf(k); };
    var rows = spanRows(H, span);
    return {
      vix: lineSvg(rows, [[ix("vix"), "#F0B429", 1.5], [ix("rv"), "#60a5fa", 1.1]], { cap: 90 }),
      vrp: lineSvg(rows, [[ix("vrp"), "#22c55e", 1.3]], { zero: true }),
      ratio: lineSvg(rows, [[ix("ratio"), "#a78bfa", 1.3]], {}),
      yoy: lineSvg(rows, [[ix("vix_yoy"), "#f472b6", 1.3]], { zero: true }),
      skew: lineSvg(rows, [[ix("skew"), "#e5e5e5", 1.1]], {}),
      vvix: lineSvg(rows, [[ix("vvix"), "#94a3b8", 1.1]], {})
    };
  }

  /* ------------------------------------------------------------------ month by month since 1990 */
  function yearsHtml(rows, kind) {
    var span = kind === "vix" ? null : 8;
    var all = []; (rows || []).forEach(function (y) { (y.m || []).forEach(function (v) { if (isNum(v)) all.push(v); }); });
    var lo = all.length ? Math.min.apply(null, all) : 0, hi = all.length ? Math.max.apply(null, all) : 1;
    return "<table class='vd-t vd-heat'><thead><tr><th class='l'>Year</th>" + MON.map(function (m) { return "<th>" + m + "</th>"; }).join("") + "<th>Avg</th><th>vs year before</th></tr></thead><tbody>" +
      (rows || []).map(function (y, i) {
        var prev = (rows || [])[i + 1], ch = prev && isNum(y.avg) && isNum(prev.avg) ? y.avg - prev.avg : null;
        return "<tr><td class='l'><b>" + y.y + "</b></td>" + (y.m || []).map(function (v) {
          return "<td class='c' style='background:" + (kind === "vix" ? volHeat(v, 10, 40) : heat(v, span)) + "'>" + (isNum(v) ? (kind === "vix" ? num(v, 1) : sg(v, 1)) : "") + "</td>";
        }).join("") + "<td><b>" + (kind === "vix" ? num(y.avg, 1) : sg(y.avg, 1)) + "</b></td><td class='" + tone(kind === "vix" ? -ch : ch) + "'>" + sg(ch, 1) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  /* ------------------------------------------------------------------ what the S&P 500 did next */
  function testsHtml(D) {
    var t = D.tests || {}, dz = t.deciles || [];
    var h = "<table class='vd-t'><thead><tr><th class='l'>VIX level</th><th>Days</th><th>S&amp;P 500 next month</th><th>Share up</th><th>Realised vol next month</th></tr></thead><tbody>";
    var n = D.now || {};
    dz.forEach(function (d) {
      var here = isNum(n.vix) && n.vix >= d.lo && n.vix <= d.hi + 0.05;
      h += "<tr class='" + (here ? "pin" : "") + "'><td class='l'>" + num(d.lo, 1) + " – " + num(d.hi, 1) + (here ? " <b class='warn'>← today</b>" : "") + "</td><td>" + d.n + "</td><td class='c' style='background:" + heat(d.ret, 3) + "'>" + sg(d.ret, 2) + "%</td><td>" + num(d.up, 0) + "%</td><td>" + num(d.rvf, 1) + "</td></tr>";
    });
    h += "</tbody></table>";
    var b = t.backwardation || {}, c = t.contango || {};
    h += "<table class='vd-t' style='margin-top:12px'><thead><tr><th class='l'>VIX term shape</th><th>Days</th><th>S&amp;P 500 next month</th><th>Share up</th><th>Realised vol next month</th></tr></thead><tbody>" +
      [["Backwardation (VIX at or above VIX3M)", b], ["Contango (VIX below VIX3M)", c]].map(function (r) {
        return "<tr><td class='l'>" + esc(r[0]) + "</td><td>" + (r[1].n || "–") + "</td><td class='c' style='background:" + heat(r[1].ret, 3) + "'>" + sg(r[1].ret, 2) + "%</td><td>" + num(r[1].up, 0) + "%</td><td>" + num(r[1].rvf, 1) + "</td></tr>";
      }).join("") + "</tbody></table>";
    return h;
  }
  function rulesHtml(D) {
    var so = D.sources || {};
    return "<ul class='vd-rules'>" + (D.notes || []).map(function (n) { return "<li>" + esc(n) + "</li>"; }).join("") +
      "<li><b>Surface</b>: each market's implied vol by strike (as % of spot) and days to expiry, built from out-of-the-money option mid prices and interpolated in total variance between expiries. <b>Risk reversal</b> = 25-delta call vol minus 25-delta put vol (negative means puts cost more); <b>butterfly</b> = the wings' average minus at-the-money.</li>" +
      "<li><b>Sources</b>: " + esc([so.indexes, so.futures, so.spx, so.chains].filter(Boolean).join("; ")) + ".</li>" +
      "<li><b>Paid data not used</b>: OptionMetrics or Cboe DataShop surfaces would give daily surfaces back to 1996; free chains give today's surface only, so the per-market record starts on December 17, 2026, while the VIX family has its full Cboe history.</li></ul>";
  }

  /* ------------------------------------------------------------------ mount */
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var S = { surf: "SP500", span: "max", sk: "default", desc: true, D: null, H: null, years: "vrp" };
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function show(id) { var e = $(id); if (e) e.hidden = false; }
    function surf() { return (S.D.surfaces || []).filter(function (s) { return s.key === S.surf; })[0] || (S.D.surfaces || [])[0]; }
    function drawSurface() {
      var s = surf(); if (!s) return;
      $("vd-surf-pick").innerHTML = pickerHtml(S.D, s.key);
      $("vd-surface").innerHTML = surfaceHtml(s);
      $("vd-deltas").innerHTML = deltasHtml(s);
      $("vd-term").innerHTML = termSvg(s);
      $("vd-smile").innerHTML = smileSvg(s);
      $("vd-surf-say").innerHTML = "<b>" + esc(s.name) + "</b> · spot " + px(s.spot) + " · 30-day at-the-money vol " + num(s.atm30, 1) + " against " + num(s.rv21, 1) + " realised (" + sg(s.vrp, 1) + ") · 25Δ risk reversal " + sg(s.rr25, 2) + " · expected move ±" + px(s.move_day) + " a day";
    }
    function drawHist() {
      var c = histCharts(S.H, S.span);
      Object.keys(c).forEach(function (k) { var e = $("vd-ch-" + k); if (e) e.innerHTML = c[k]; });
      Array.prototype.forEach.call(doc.querySelectorAll("[data-span]"), function (b) { b.setAttribute("aria-pressed", b.getAttribute("data-span") === S.span ? "true" : "false"); });
      hoverHist();
    }
    function hoverHist() {
      var rows = spanRows(S.H, S.span), f = (S.H || {}).fields || [];
      ["vix", "vrp", "ratio", "yoy", "skew", "vvix"].forEach(function (k) {
        var svg = $("vd-ch-" + k) && $("vd-ch-" + k).querySelector("svg"), tip = doc.querySelector("[data-tip='" + k + "']");
        if (!svg || !tip) return;
        var pts = rows;
        svg.addEventListener("mousemove", function (ev) {
          var b = svg.getBoundingClientRect(), x = (ev.clientX - b.left) / b.width * 560, i = Math.round(clamp((x - 44) / (560 - 54), 0, 1) * (pts.length - 1)), r = pts[i];
          if (!r) return;
          var g = function (n) { return r[f.indexOf(n)]; };
          tip.innerHTML = "<b>" + esc(r[0]) + "</b> · VIX " + num(g("vix"), 2) + " · realised " + num(g("rv"), 1) + " · premium " + sg(g("vrp"), 1) + " · VIX/VIX3M " + num(g("ratio"), 2) + " · VIX on a year " + sg(g("vix_yoy"), 1) + " · S&amp;P 500 " + px(g("spx"));
        });
      });
    }
    doc.addEventListener("click", function (ev) {
      var t = ev.target;
      var sb = t.closest && t.closest("[data-surf]");
      if (sb) { S.surf = sb.getAttribute("data-surf"); drawSurface(); if (sb.tagName === "TR" && $("s-surface").scrollIntoView) $("s-surface").scrollIntoView({ behavior: "smooth", block: "start" }); return; }
      var sp = t.closest && t.closest("[data-span]");
      if (sp) { S.span = sp.getAttribute("data-span"); drawHist(); return; }
      var th = t.closest && t.closest("#vd-skew-t th[data-sk]");
      if (th) { var k = th.getAttribute("data-sk"); if (S.sk === k) S.desc = !S.desc; else { S.sk = k; S.desc = k !== "name"; } $("vd-skew").innerHTML = skewHtml(S.D, S.sk, S.desc); return; }
      var yb = t.closest && t.closest("[data-years]");
      if (yb) { S.years = yb.getAttribute("data-years"); $("vd-years").innerHTML = yearsHtml(S.years === "vix" ? S.D.years_vix : S.D.years, S.years); Array.prototype.forEach.call(doc.querySelectorAll("[data-years]"), function (b) { b.setAttribute("aria-pressed", b === yb ? "true" : "false"); }); }
    });
    return Promise.all([get("data/vol-desk.json"), get("data/vol-desk/history.json").catch(function () { return null; })]).then(function (got) {
      S.D = got[0]; S.H = got[1];
      var n = S.D.now || {};
      $("vd-status").innerHTML = "VIX family from Cboe's daily files (the VIX since 1990), VIX futures settlements, and today's option surfaces for " + (S.D.surfaces || []).length + " markets. Read " + esc(S.D.as_of) + ". VIX close " + esc(n.date || "") + ".";
      $("vd-tiles").innerHTML = tilesHtml(S.D);
      $("vd-curve").innerHTML = curveSvg(S.D);
      $("vd-indexes").innerHTML = indexesHtml(S.D);
      drawSurface();
      $("vd-skew").innerHTML = skewHtml(S.D, S.sk, S.desc);
      if (S.H) drawHist(); else $("vd-ch-vix").innerHTML = "<p class='vd-fine'>The weekly record could not be read.</p>";
      $("vd-years").innerHTML = yearsHtml(S.D.years, "vrp");
      $("vd-tests").innerHTML = testsHtml(S.D);
      $("vd-rules").innerHTML = rulesHtml(S.D);
      ["s-now", "s-curve", "s-indexes", "s-surface", "s-skew", "s-history", "s-years", "s-tests"].forEach(show);
      if ($("vd-host")) $("vd-host").setAttribute("data-vd-ready", "1");
      var hs = (win.location.hash || "").slice(1); if (/^s-/.test(hs) && $(hs) && $(hs).scrollIntoView) setTimeout(function () { $(hs).scrollIntoView({ block: "start" }); }, 60);
      return S;
    }).catch(function (e) { $("vd-status").textContent = "The volatility file could not be read: " + e.message; });
  }

  return { mount: mount, tilesHtml: tilesHtml, curveSvg: curveSvg, indexesHtml: indexesHtml, surfaceHtml: surfaceHtml, deltasHtml: deltasHtml,
    termSvg: termSvg, smileSvg: smileSvg, skewHtml: skewHtml, histCharts: histCharts, yearsHtml: yearsHtml, testsHtml: testsHtml, rulesHtml: rulesHtml, spanRows: spanRows };
});
