/* jh-dealer-gamma.js - the Dealer Gamma page (dealer-gamma.html), drawn from data/dealer-gamma.json and its daily history.
 *
 * Khalid, 2026-12-17, "build all of them" (item 4): dealer gamma, vanna and charm, where options dealers must buy or sell
 * as price and time move, with the key levels (zero-gamma flip, call wall, put wall) for the S&P 500, SPY, QQQ and big stocks.
 *
 * Every number here is an estimate: dealer books are not published, so the engine takes the usual convention (dealers long
 * the calls and short the puts the public holds). The S&P 500 is first in every list, then the other indexes, then stocks
 * by size. Click a row of the levels table to see that market's profile, strikes and expiries.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHDealerGamma = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var REG = { POSITIVE: ["Long gamma", "#22c55e", "dealers buy dips and sell rips: moves tend to be damped"],
              NEGATIVE: ["Short gamma", "#ef4444", "dealers sell into falls and buy into rises: moves tend to grow"] };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function num(v, d) { return isNum(v) ? v.toFixed(d == null ? 1 : d) : "–"; }
  function sg(v, d) { return isNum(v) ? (v > 0 ? "+" : "") + v.toFixed(d == null ? 1 : d) : "–"; }
  function tone(v) { return !isNum(v) ? "dim" : v > 0 ? "up" : v < 0 ? "down" : ""; }
  function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }
  function money(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "−$" : "$";
    if (a >= 1e9) return s + (a / 1e9).toFixed(a >= 1e10 ? 1 : 2) + "bn";
    if (a >= 1e6) return s + (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "M";
    if (a >= 1e3) return s + (a / 1e3).toFixed(0) + "k";
    return s + a.toFixed(0);
  }
  function smoney(v) { return isNum(v) && v > 0 ? "+" + money(v) : money(v); }
  function px(v) { return !isNum(v) ? "–" : Math.abs(v) >= 1000 ? v.toLocaleString("en-US", { maximumFractionDigits: 0 }) : Math.abs(v) >= 100 ? v.toFixed(1) : v.toFixed(2); }
  function away(level, spot) { return isNum(level) && isNum(spot) && spot ? (level / spot - 1) * 100 : null; }
  function heat(v, span) {
    if (!isNum(v)) return "#111";
    var t = clamp(v / span, -1, 1), a = Math.abs(t);
    var base = t >= 0 ? [21, 128, 61] : [185, 28, 28], z = [26, 26, 26];
    return "rgb(" + [0, 1, 2].map(function (i) { return Math.round(z[i] + (base[i] - z[i]) * Math.pow(a, 0.75)); }).join(",") + ")";
  }
  function regime(u) { return REG[(u.gex || {}).regime] || ["–", "#888", ""]; }
  function day(ts) { var d = new Date(ts * 1000); return d.toISOString().slice(0, 10); }

  /* ------------------------------------------------------------------ top: the S&P 500 read */
  function leadHtml(D) {
    var u = (D.underlyings || [])[0];
    if (!u) return "<p class='dg-fine'>No market could be read today.</p>";
    var g = u.gex || {}, r = regime(u), fa = away(g.flip, u.spot);
    var cls = g.regime === "POSITIVE" ? "lo" : "hi";
    var left = "<div><div class='dg-lbl'>" + esc(u.name) + " · dealer gamma · " + esc(D.as_of) + "</div>" +
      "<div class='dg-big' style='color:" + r[1] + "'>" + esc(r[0]) + " <span style='font-size:15px'>" + smoney(g.net) + " per 1% move</span></div>" +
      "<div class='dg-say'>" + esc(u.says || "") + "</div>" +
      "<div class='dg-say'>When dealers are " + esc(r[0].toLowerCase()) + ", " + esc(r[2]) + ".</div></div>";
    var lv = [["Spot", px(u.spot), ""], ["Zero-gamma flip", px(g.flip), sg(fa, 1) + "% from spot"],
      ["Call wall", px(g.call_wall), sg(away(g.call_wall, u.spot), 1) + "% · often a ceiling"],
      ["Put wall", px(g.put_wall), sg(away(g.put_wall, u.spot), 1) + "% · often a floor"],
      ["Max pain", px(u.max_pain), sg(away(u.max_pain, u.spot), 1) + "%"],
      ["Expected move", "±" + px(u.move_day) + " a day", "±" + px(u.move_week) + " a week, from option prices"],
      ["Vanna", smoney(g.vanna), "delta dealers gain per 1 vol point rise"],
      ["Charm", smoney(g.charm), "delta dealers gain per day that passes"]];
    var right = "<table class='dg-lv'>" + lv.map(function (x) { return "<tr><td class='n'>" + esc(x[0]) + "</td><td class='v'>" + esc(x[1]) + "</td><td class='t'>" + esc(x[2]) + "</td></tr>"; }).join("") + "</table>";
    return "<div class='dg-alarm " + cls + "'>" + left + right + "</div>";
  }

  /* ------------------------------------------------------------------ the levels table, every market */
  var COLS = [
    ["name", "Market", "l"], ["spot", "Spot"], ["regime", "Dealers"], ["net", "Gamma $ / 1%"], ["netpct", "Gamma vs cap"],
    ["flip", "Flip"], ["flipaway", "Flip vs spot"], ["call_wall", "Call wall"], ["put_wall", "Put wall"], ["max_pain", "Max pain"],
    ["vanna", "Vanna $ / vol pt"], ["charm", "Charm $ / day"], ["move_day", "Move ±1 day"], ["atm30", "IV 30d"], ["rv21", "Realised 21d"],
    ["vrp", "IV − RV"], ["pc_oi", "Put/call OI"], ["expiring", "Gamma expiring next"]];
  function rowVals(u) {
    var g = u.gex || {}, s = u.surface || {}, ex = g.expiring || {}, ek = Object.keys(ex).sort()[0];
    return { name: u.name, key: u.key, group: u.group, spot: u.spot, regime: g.regime, net: g.net,
      netpct: isNum(g.net) && isNum(g.call) && isNum(g.put) && (g.call - g.put) ? g.net / (g.call - g.put) * 100 : null,
      flip: g.flip, flipaway: away(g.flip, u.spot), call_wall: g.call_wall, put_wall: g.put_wall, max_pain: u.max_pain,
      vanna: g.vanna, charm: g.charm, move_day: u.move_day, atm30: s.atm30, rv21: u.rv21, vrp: u.vrp, pc_oi: u.pc_oi,
      expiring: ek ? ex[ek] * 100 : null, expiring_day: ek || null, source: u.source };
  }
  function boardHtml(D, sortKey, desc, pick) {
    var rows = (D.underlyings || []).map(rowVals);
    if (sortKey && sortKey !== "default") {
      var head = rows[0] && rows[0].key === "SP500" ? [rows.shift()] : [];   // the S&P 500 stays on top
      rows.sort(function (a, b) {
        var x = a[sortKey], y = b[sortKey];
        if (typeof x === "string" || typeof y === "string") return String(x || "").localeCompare(String(y || "")) * (desc ? -1 : 1);
        if (!isNum(x)) return 1; if (!isNum(y)) return -1;
        return desc ? y - x : x - y;
      });
      rows = head.concat(rows);
    }
    var h = "<table class='dg-t' id='dg-board-t'><thead><tr>" + COLS.map(function (c) {
      return "<th class='" + (c[2] || "") + "' data-sort='" + c[0] + "'>" + esc(c[1]) + (sortKey === c[0] ? (desc ? " ▾" : " ▴") : "") + "</th>";
    }).join("") + "</tr></thead><tbody>";
    rows.forEach(function (r) {
      var rg = REG[r.regime] || ["–", "#888"];
      h += "<tr data-k='" + esc(r.key) + "' class='" + (r.key === "SP500" ? "pin " : "") + (r.key === pick ? "sel" : "") + "'>" +
        "<td class='l'><b>" + esc(r.name) + "</b> <span class='dim'>" + esc(r.group || "") + (r.source === "bank" ? " · yesterday's chain" : "") + "</span></td>" +
        "<td>" + px(r.spot) + "</td>" +
        "<td><span class='dg-tag' style='color:" + rg[1] + ";border-color:" + rg[1] + "'>" + esc(rg[0]) + "</span></td>" +
        "<td class='" + tone(r.net) + "'>" + smoney(r.net) + "</td>" +
        "<td class='c' style='background:" + heat(r.netpct, 60) + "'>" + sg(r.netpct, 0) + "%</td>" +
        "<td>" + px(r.flip) + "</td>" +
        "<td class='c' style='background:" + heat(r.flipaway == null ? null : -r.flipaway, 8) + "'>" + sg(r.flipaway, 1) + "%</td>" +
        "<td>" + px(r.call_wall) + "</td><td>" + px(r.put_wall) + "</td><td>" + px(r.max_pain) + "</td>" +
        "<td class='" + tone(r.vanna) + "'>" + smoney(r.vanna) + "</td><td class='" + tone(r.charm) + "'>" + smoney(r.charm) + "</td>" +
        "<td>±" + px(r.move_day) + "</td><td>" + num(r.atm30, 1) + "</td><td>" + num(r.rv21, 1) + "</td>" +
        "<td class='" + tone(r.vrp) + "'>" + sg(r.vrp, 1) + "</td><td>" + num(r.pc_oi, 2) + "</td>" +
        "<td>" + (r.expiring_day ? num(r.expiring, 0) + "% on " + esc(r.expiring_day.slice(5)) : "–") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  /* ------------------------------------------------------------------ tiles: every market at a glance */
  function tilesHtml(D, pick) {
    return (D.underlyings || []).map(function (u) {
      var g = u.gex || {}, rg = regime(u), fa = away(g.flip, u.spot);
      var t = isNum(fa) ? clamp(-fa / 6, -1, 1) : 0;
      return "<button class='dg-tile" + (u.key === pick ? " sel" : "") + "' data-k='" + esc(u.key) + "' style='border-color:" + rg[1] + ";background:" + heat(t, 1) + "'>" +
        "<b>" + esc(u.key === "SP500" ? "S&P 500" : u.key) + "</b><span>" + esc(rg[0]) + "</span><span>flip " + sg(fa, 1) + "%</span></button>";
    }).join("");
  }

  /* ------------------------------------------------------------------ charts */
  function profileSvg(u) {
    var P = (u.profile || []).filter(function (p) { return isNum(p[0]) && isNum(p[1]); });
    if (P.length < 3) return "<p class='dg-fine'>No profile for this market.</p>";
    var W = 760, H = 300, L = 70, R = 14, T = 16, B = 30;
    var xs = P.map(function (p) { return p[0]; }), ys = P.map(function (p) { return p[1]; });
    var x0 = Math.min.apply(null, xs), x1 = Math.max.apply(null, xs);
    var ya = Math.max(Math.abs(Math.min.apply(null, ys)), Math.abs(Math.max.apply(null, ys))) || 1;
    function X(v) { return L + (v - x0) / (x1 - x0 || 1) * (W - L - R); }
    function Y(v) { return T + (1 - (v + ya) / (2 * ya)) * (H - T - B); }
    var g = u.gex || {}, line = "", pos = "", neg = "";
    P.forEach(function (p, i) { line += (i ? "L" : "M") + X(p[0]).toFixed(1) + "," + Y(p[1]).toFixed(1); });
    pos = "M" + X(xs[0]) + "," + Y(0) + P.map(function (p) { return "L" + X(p[0]).toFixed(1) + "," + Y(Math.max(0, p[1])).toFixed(1); }).join("") + "L" + X(xs[xs.length - 1]) + "," + Y(0) + "Z";
    neg = "M" + X(xs[0]) + "," + Y(0) + P.map(function (p) { return "L" + X(p[0]).toFixed(1) + "," + Y(Math.min(0, p[1])).toFixed(1); }).join("") + "L" + X(xs[xs.length - 1]) + "," + Y(0) + "Z";
    var s = "<svg class='dg-svg' viewBox='0 0 " + W + " " + H + "' data-chart='profile'>";
    s += "<path d='" + pos + "' fill='rgba(34,197,94,.22)'/><path d='" + neg + "' fill='rgba(239,68,68,.22)'/>";
    s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(0) + "' y2='" + Y(0) + "' stroke='#555'/>";
    s += "<path d='" + line + "' fill='none' stroke='#e5e5e5' stroke-width='1.8'/>";
    function vline(v, col, lab, dy) {
      if (!isNum(v) || v < x0 || v > x1) return "";
      return "<line x1='" + X(v) + "' x2='" + X(v) + "' y1='" + T + "' y2='" + (H - B) + "' stroke='" + col + "' stroke-dasharray='4 3'/>" +
        "<text class='dg-ax' x='" + (X(v) + 4) + "' y='" + (T + 10 + (dy || 0)) + "' fill='" + col + "'>" + esc(lab) + "</text>";
    }
    s += vline(u.spot, "#F0B429", "spot " + px(u.spot), 0) + vline(g.flip, "#e5e5e5", "flip " + px(g.flip), 14) +
      vline(g.call_wall, "#22c55e", "call wall", 28) + vline(g.put_wall, "#ef4444", "put wall", 42);
    [-ya, -ya / 2, 0, ya / 2, ya].forEach(function (v) { s += "<text class='dg-ax' x='" + (L - 6) + "' y='" + (Y(v) + 3) + "' text-anchor='end'>" + smoney(v) + "</text>"; });
    for (var i = 0; i <= 4; i++) { var v = x0 + (x1 - x0) * i / 4; s += "<text class='dg-ax' x='" + X(v) + "' y='" + (H - 10) + "' text-anchor='middle'>" + px(v) + "</text>"; }
    s += "<rect x='" + L + "' y='" + T + "' width='" + (W - L - R) + "' height='" + (H - T - B) + "' fill='transparent' data-hover='1'/>";
    return s + "</svg>";
  }
  function profileAt(u, x) {
    var P = u.profile || [], best = null;
    P.forEach(function (p) { if (!best || Math.abs(p[0] - x) < Math.abs(best[0] - x)) best = p; });
    return best;
  }
  function strikesSvg(u, view) {
    var S = (u.by_strike || []).filter(function (r) { return isNum(r[0]); });
    if (!S.length) return "<p class='dg-fine'>No strikes for this market.</p>";
    var W = 760, H = 300, L = 70, R = 14, T = 14, B = 30;
    var vals = S.map(function (r) { return view === "oi" ? [r[3] || 0, -(r[4] || 0)] : [r[1] || 0, r[2] || 0]; });
    var ya = Math.max.apply(null, vals.map(function (v) { return Math.max(Math.abs(v[0]), Math.abs(v[1]), Math.abs(v[0] + v[1])); })) || 1;
    var x0 = S[0][0], x1 = S[S.length - 1][0], bw = Math.max(1.5, (W - L - R) / S.length * 0.8);
    function X(v) { return L + (v - x0) / (x1 - x0 || 1) * (W - L - R - bw) + bw / 2; }
    function Y(v) { return T + (1 - (v + ya) / (2 * ya)) * (H - T - B); }
    var s = "<svg class='dg-svg' viewBox='0 0 " + W + " " + H + "' data-chart='strikes'>";
    s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(0) + "' y2='" + Y(0) + "' stroke='#555'/>";
    S.forEach(function (r, i) {
      var c = vals[i][0], p = vals[i][1], x = X(r[0]) - bw / 2;
      s += "<rect x='" + x.toFixed(1) + "' y='" + Y(Math.max(c, 0)).toFixed(1) + "' width='" + bw.toFixed(1) + "' height='" + Math.abs(Y(c) - Y(0)).toFixed(1) + "' fill='#16a34a'><title>" + esc(px(r[0])) + "</title></rect>";
      s += "<rect x='" + x.toFixed(1) + "' y='" + Y(0).toFixed(1) + "' width='" + bw.toFixed(1) + "' height='" + Math.abs(Y(p) - Y(0)).toFixed(1) + "' fill='#dc2626'/>";
      if (view !== "oi") s += "<circle cx='" + X(r[0]).toFixed(1) + "' cy='" + Y(c + p).toFixed(1) + "' r='1.8' fill='#e5e5e5'/>";
    });
    var g = u.gex || {};
    [[u.spot, "#F0B429", "spot"], [g.flip, "#e5e5e5", "flip"]].forEach(function (m, k) {
      if (isNum(m[0]) && m[0] >= x0 && m[0] <= x1) s += "<line x1='" + X(m[0]) + "' x2='" + X(m[0]) + "' y1='" + T + "' y2='" + (H - B) + "' stroke='" + m[1] + "' stroke-dasharray='4 3'/><text class='dg-ax' x='" + (X(m[0]) + 4) + "' y='" + (T + 10 + k * 14) + "' fill='" + m[1] + "'>" + m[2] + "</text>";
    });
    [-ya, 0, ya].forEach(function (v) { s += "<text class='dg-ax' x='" + (L - 6) + "' y='" + (Y(v) + 3) + "' text-anchor='end'>" + (view === "oi" ? Math.round(Math.abs(v)).toLocaleString("en-US") : smoney(v)) + "</text>"; });
    for (var i = 0; i <= 4; i++) { var v = x0 + (x1 - x0) * i / 4; s += "<text class='dg-ax' x='" + X(v) + "' y='" + (H - 10) + "' text-anchor='middle'>" + px(v) + "</text>"; }
    s += "<rect x='" + L + "' y='" + T + "' width='" + (W - L - R) + "' height='" + (H - T - B) + "' fill='transparent' data-hover='1'/>";
    return s + "</svg>";
  }
  function strikeAt(u, x) {
    var best = null;
    (u.by_strike || []).forEach(function (r) { if (!best || Math.abs(r[0] - x) < Math.abs(best[0] - x)) best = r; });
    return best;
  }
  function expiriesHtml(u) {
    var E = u.by_expiry || [];
    if (!E.length) return "<p class='dg-fine'>" + (u.combined ? "Pick the S&amp;P 500 index or SPY to see expiries." : "No expiries for this market.") + "</p>";
    var mx = Math.max.apply(null, E.map(function (e) { return Math.abs(e[1]) || 0; })) || 1;
    var tot = E.reduce(function (a, e) { return a + Math.abs(e[1] || 0); }, 0) || 1;
    return "<table class='dg-t'><thead><tr><th class='l'>Expiry</th><th class='l'>Net gamma $ / 1%</th><th>Share of gamma</th><th>Call OI</th><th>Put OI</th></tr></thead><tbody>" +
      E.slice(0, 24).map(function (e) {
        var w = Math.abs(e[1] || 0) / mx * 100;
        return "<tr><td class='l'>" + esc(day(e[0])) + "</td><td class='l'><span class='dg-bar' style='width:" + w.toFixed(0) + "px;background:" + (e[1] >= 0 ? "#16a34a" : "#dc2626") + "'></span> " + smoney(e[1]) + "</td>" +
          "<td>" + num(Math.abs(e[1] || 0) / tot * 100, 0) + "%</td><td>" + (e[2] || 0).toLocaleString("en-US") + "</td><td>" + (e[3] || 0).toLocaleString("en-US") + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function histSvg(rows, idx, label, fmt) {
    var pts = (rows || []).filter(function (r) { return isNum(r[idx]); });
    if (pts.length < 2) return "<p class='dg-fine'>" + esc(label) + ": the record starts " + esc((pts[0] || [""])[0] || "today") + " and grows one day at a time.</p>";
    var W = 360, H = 150, L = 52, R = 8, T = 10, B = 22;
    var ys = pts.map(function (r) { return r[idx]; }), lo = Math.min.apply(null, ys.concat([0])), hi = Math.max.apply(null, ys.concat([0]));
    function X(i) { return L + i / (pts.length - 1) * (W - L - R); }
    function Y(v) { return T + (1 - (v - lo) / (hi - lo || 1)) * (H - T - B); }
    var d = pts.map(function (r, i) { return (i ? "L" : "M") + X(i).toFixed(1) + "," + Y(r[idx]).toFixed(1); }).join("");
    return "<svg class='dg-svg' viewBox='0 0 " + W + " " + H + "'><line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(0) + "' y2='" + Y(0) + "' stroke='#444'/>" +
      "<path d='" + d + "' fill='none' stroke='#F0B429' stroke-width='1.6'/>" +
      "<text class='dg-ax' x='" + (L - 4) + "' y='" + (Y(hi) + 4) + "' text-anchor='end'>" + fmt(hi) + "</text><text class='dg-ax' x='" + (L - 4) + "' y='" + (Y(lo) + 4) + "' text-anchor='end'>" + fmt(lo) + "</text>" +
      "<text class='dg-ax' x='" + L + "' y='" + (H - 6) + "'>" + esc(pts[0][0]) + "</text><text class='dg-ax' x='" + (W - R) + "' y='" + (H - 6) + "' text-anchor='end'>" + esc(pts[pts.length - 1][0]) + "</text></svg>";
  }
  function historyHtml(H, key) {
    var rows = ((H || {}).series || {})[key] || [];   // [date, spot, net, flip, call_wall, put_wall, vanna, charm, atm30, rv21, rr25]
    var flipGap = rows.map(function (r) { return [r[0], isNum(r[3]) && r[1] ? (r[3] / r[1] - 1) * 100 : null]; });
    return "<div class='dg-two3'>" +
      "<div class='dg-card'><h3 class='dg-h4'>Net dealer gamma ($ per 1%)</h3>" + histSvg(rows, 2, "Net gamma", money) + "</div>" +
      "<div class='dg-card'><h3 class='dg-h4'>Flip against spot (%)</h3>" + histSvg(flipGap, 1, "Flip", function (v) { return sg(v, 1) + "%"; }) + "</div>" +
      "<div class='dg-card'><h3 class='dg-h4'>Implied vol, 30 days</h3>" + histSvg(rows, 8, "Implied vol", function (v) { return num(v, 1); }) + "</div></div>";
  }
  function detailHead(u) {
    var g = u.gex || {}, rg = regime(u);
    return "<div class='dg-dh'><b>" + esc(u.name) + "</b> <span class='dg-tag' style='color:" + rg[1] + ";border-color:" + rg[1] + "'>" + esc(rg[0]) + "</span> " +
      "<span class='dim'>spot " + px(u.spot) + " · flip " + px(g.flip) + " · call wall " + px(g.call_wall) + " · put wall " + px(g.put_wall) +
      " · " + (u.expiries || 0) + " expiries, " + (u.contracts || 0).toLocaleString("en-US") + " contracts" + (u.source === "bank" ? " · yesterday's chain (today's could not be read)" : "") + "</span>" +
      "<p class='dg-say'>" + esc(u.says || "") + "</p></div>";
  }
  function rulesHtml(D) {
    var errs = Object.keys(D.errors || {});
    return "<ul class='dg-rules'><li><b>All of this is an estimate.</b> " + esc(D.method || "") + "</li>" +
      "<li><b>Gamma $ per 1%</b>: the stock or futures dealers would buy (+) or sell (−) to stay hedged if the market fell 1%; the opposite if it rose 1%. Long gamma damps moves, short gamma feeds them.</li>" +
      "<li><b>Zero-gamma flip</b>: the price where the dealers' gamma changes sign if the market moved there today (strike vols held). Above it dealers are usually long gamma, below it short.</li>" +
      "<li><b>Call wall / put wall</b>: the strikes near spot with the most call gamma and the most put gamma. Markets often stall at the call wall and find support at the put wall while they hold.</li>" +
      "<li><b>Vanna</b>: delta dealers gain if implied vol rises 1 point (a vol drop forces the opposite trade). <b>Charm</b>: delta dealers gain from one day passing, which matters most into big expiries.</li>" +
      "<li><b>Sources</b>: " + esc((D.sources || {}).chains || "") + ". Risk-free rate: 3-month Treasury bill (FRED). The S&amp;P 500 row joins the index options and SPY (SPY scaled to index points).</li>" +
      "<li><b>Not read today</b>: " + (errs.length ? esc(errs.join(", ")) : "none") + ". " + esc(D.alpaca || "") + "</li>" +
      "<li><b>Paid data not used</b>: real-time chains and dealer-positioning feeds (for example SpotGamma, OPRA through a broker or vendor) would give intraday levels; the free chains here are about 15 minutes delayed, read once each weekday half an hour after the US open.</li></ul>";
  }

  /* ------------------------------------------------------------------ mount */
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var S = { pick: "SP500", sort: "default", desc: true, view: "gex", D: null, H: null };
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function show(id) { var e = $(id); if (e) e.hidden = false; }
    function cur() { return (S.D.underlyings || []).filter(function (u) { return u.key === S.pick; })[0] || S.D.underlyings[0]; }
    function drawBoard() { $("dg-board").innerHTML = boardHtml(S.D, S.sort, S.desc, S.pick); }
    function drawDetail() {
      var u = cur();
      $("dg-tiles").innerHTML = tilesHtml(S.D, S.pick);
      $("dg-dhead").innerHTML = detailHead(u);
      $("dg-profile").innerHTML = profileSvg(u);
      $("dg-strikes").innerHTML = strikesSvg(u, S.view);
      $("dg-expiries").innerHTML = expiriesHtml(u);
      $("dg-hist").innerHTML = historyHtml(S.H, u.key);
      hover("dg-profile", "profile", function (x) { var p = profileAt(u, x); return p ? "If the market were at <b>" + px(p[0]) + "</b>, dealers' gamma would be <b>" + smoney(p[1]) + "</b> per 1%." : ""; }, u);
      hover("dg-strikes", "strikes", function (x) { var r = strikeAt(u, x); return r ? "Strike <b>" + px(r[0]) + "</b>: call gamma " + smoney(r[1]) + ", put gamma " + smoney(r[2]) + ", call OI " + (r[3] || 0).toLocaleString("en-US") + ", put OI " + (r[4] || 0).toLocaleString("en-US") : ""; }, u);
      Array.prototype.forEach.call(doc.querySelectorAll("#dg-board tr[data-k]"), function (tr) { tr.classList.toggle("sel", tr.getAttribute("data-k") === S.pick); });
    }
    function hover(hostId, which, say, u) {
      var host = $(hostId), svg = host && host.querySelector("svg"), tip = doc.querySelector("[data-tip='" + which + "']");
      if (!svg || !tip) return;
      var P = which === "profile" ? (u.profile || []).map(function (p) { return p[0]; }) : (u.by_strike || []).map(function (r) { return r[0]; });
      if (!P.length) return;
      var x0 = P[0], x1 = P[P.length - 1];
      svg.addEventListener("mousemove", function (ev) {
        var b = svg.getBoundingClientRect(), f = (ev.clientX - b.left) / b.width * 760;
        var x = x0 + clamp((f - 70) / (760 - 84), 0, 1) * (x1 - x0);
        tip.innerHTML = say(x);
      });
    }
    function pick(k) { if (!k) return; S.pick = k; drawDetail(); try { win.history.replaceState(null, "", "#" + k); } catch (e) {} }
    doc.addEventListener("click", function (ev) {
      var t = ev.target, th = t.closest && t.closest("#dg-board th[data-sort]");
      if (th) { var k = th.getAttribute("data-sort"); if (S.sort === k) S.desc = !S.desc; else { S.sort = k; S.desc = k !== "name"; } drawBoard(); return; }
      var tr = t.closest && (t.closest("#dg-board tr[data-k]") || t.closest(".dg-tile[data-k]"));
      if (tr) { pick(tr.getAttribute("data-k")); var d = $("s-detail"); if (d && t.closest(".dg-tile") == null && d.scrollIntoView) d.scrollIntoView({ behavior: "smooth", block: "start" }); return; }
      var vb = t.closest && t.closest("[data-view]");
      if (vb) { S.view = vb.getAttribute("data-view"); Array.prototype.forEach.call(doc.querySelectorAll("[data-view]"), function (b) { b.setAttribute("aria-pressed", b === vb ? "true" : "false"); }); drawDetail(); }
    });
    return Promise.all([get("data/dealer-gamma.json"), get("data/dealer-gamma/history.json").catch(function () { return null; })]).then(function (got) {
      S.D = got[0]; S.H = got[1];
      var h = (win.location.hash || "").replace("#", "");
      if (h && (S.D.underlyings || []).some(function (u) { return u.key === h; })) S.pick = h;
      var n = (S.D.underlyings || []).length, miss = Object.keys(S.D.errors || {}).length;
      $("dg-status").innerHTML = "<b>Estimates</b> from free option chains read " + esc(S.D.as_of) + " (" + esc((S.D.generated || "").slice(11, 16)) + " UTC): " + n + " markets" + (miss ? ", " + miss + " could not be read today" : "") + ". The S&amp;P 500 first.";
      $("dg-lead").innerHTML = leadHtml(S.D);
      drawBoard(); drawDetail();
      $("dg-rules").innerHTML = rulesHtml(S.D);
      ["s-lead", "s-board", "s-detail", "s-hist"].forEach(show);
      if ($("dg-host")) $("dg-host").setAttribute("data-dg-ready", "1");
      var hs = (win.location.hash || "").slice(1); if (/^s-/.test(hs) && $(hs) && $(hs).scrollIntoView) setTimeout(function () { $(hs).scrollIntoView({ block: "start" }); }, 60);
      return S;
    }).catch(function (e) { $("dg-status").textContent = "The dealer gamma file could not be read: " + e.message; });
  }

  return { mount: mount, leadHtml: leadHtml, boardHtml: boardHtml, tilesHtml: tilesHtml, profileSvg: profileSvg, strikesSvg: strikesSvg,
    expiriesHtml: expiriesHtml, historyHtml: historyHtml, rulesHtml: rulesHtml, money: money, rowVals: rowVals };
});
