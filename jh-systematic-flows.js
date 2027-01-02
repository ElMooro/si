/* jh-systematic-flows.js - the Systematic Flows desk (systematic-flows.html), drawn from data/systematic-flows.json and
 * data/systematic-flows/history.json (engine justhodl-systematic-flows).
 *
 * Khalid, 2026-12-17: "I like these build all of them" (items 2, 3 and 5 of the institutional list: where trend-following
 * funds are long or short in each market and the prices that make them buy or sell; how much stock and bond the
 * volatility-control and risk-parity funds hold and how much they would sell if volatility jumps; the systematic flow
 * calendar of buyback blackouts, pension month- and quarter-end rebalancing, index changes and options expiry, with
 * estimated dollar sizes).
 *
 * Everything here is a model estimate of what rule-based funds hold and must trade, not reported positions; the page
 * says so at the top and beside every dollar figure. The S&P 500 is first in every list; history runs from 1996 with a
 * year-over-year change view on every chart and heat map.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHSystematicFlows = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var CLS = [["all", "All markets"], ["eq", "Stock indexes"], ["bd", "Government bonds"], ["fx", "Currencies"], ["cm", "Commodities"]];
  var STATE_COL = { "max long": "#16a34a", long: "#22c55e", "leaning long": "#86efac", flat: "#9ca3af", "leaning short": "#fca5a5", short: "#ef4444", "max short": "#dc2626" };
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var KIND_COL = { opex: "#a78bfa", index: "#38bdf8", pension: "#F0B429", buyback: "#f472b6" };
  var KIND_SAY = { opex: "Options expiry", index: "Index change", pension: "Pension rebalance", buyback: "Buybacks" };
  var UND_SAY = { SPX: "S&P 500 index (SPX)", _SPX: "S&P 500 index (SPX)", SPY: "SPY", QQQ: "QQQ", IWM: "IWM" };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function num(v, d) { return isNum(v) ? v.toFixed(d == null ? 1 : d) : "–"; }
  function sg(v, d) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(d == null ? 1 : d) : "–"; }
  function pc(v, d) { return isNum(v) ? sg(v, d) + "%" : "–"; }
  function bn(v, d) { return isNum(v) ? (v < 0 ? "−" : "") + "$" + Math.abs(v).toFixed(d == null ? 1 : d) + "bn" : "–"; }
  function sbn(v, d) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + "$" + Math.abs(v).toFixed(d == null ? 1 : d) + "bn" : "–"; }
  function tone(v) { return !isNum(v) ? "dim" : v > 0 ? "up" : v < 0 ? "down" : ""; }
  function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }
  function lvl(v) { if (!isNum(v)) return "–"; var a = Math.abs(v); return a >= 1000 ? v.toFixed(0) : a >= 100 ? v.toFixed(1) : a >= 1 ? v.toFixed(2) : v.toFixed(4); }
  function heat(v, span) {
    if (!isNum(v)) return "#0d0d0d";
    var t = clamp(v / span, -1, 1), a = Math.abs(t);
    var base = t >= 0 ? [21, 128, 61] : [185, 28, 28], z = [26, 26, 26];
    return "rgb(" + [0, 1, 2].map(function (i) { return Math.round(z[i] + (base[i] - z[i]) * Math.pow(a, 0.8)); }).join(",") + ")";
  }
  function stateTag(s) { return s ? "<span class='sf-state' style='color:" + (STATE_COL[s] || "#aaa") + ";border-color:" + (STATE_COL[s] || "#555") + "'>" + esc(s) + "</span>" : "–"; }
  function posBar(p) {
    if (!isNum(p)) return "<span class='dim'>–</span>";
    var w = clamp(Math.abs(p), 0, 100) / 2;
    return "<span class='sf-pbar'><i style='" + (p >= 0 ? "left:50%" : "right:50%") + ";width:" + w.toFixed(1) + "%;background:" + (p >= 0 ? "#16a34a" : "#dc2626") + "'></i><b></b></span> <span class='" + tone(p) + "'>" + sg(p, 0) + "%</span>";
  }
  function bisect(a, x) { var lo = 0, hi = a.length; while (lo < hi) { var m = (lo + hi) >> 1; if (a[m] < x) lo = m + 1; else hi = m; } return lo; }
  function weekBack(dates, vals, i, weeks) {   // value about `weeks` weeks before index i on a weekly grid
    var j = i - weeks;
    return j >= 0 && isNum(vals[j]) ? vals[j] : null;
  }
  function yoyOf(dates, vals) {   // change in own units against 52 weeks before
    return vals.map(function (v, i) { var b = weekBack(dates, vals, i, 52); return isNum(v) && isNum(b) ? Math.round((v - b) * 10) / 10 : null; });
  }
  function marketName(D, id) { var m = ((D.cta || {}).markets || []).filter(function (x) { return x.id === id; })[0]; return m ? m.name : id; }

  /* ------------------------------------------------------------------ lead tiles */
  function leadHtml(D) {
    var L = D.lead || {}, vc = D.vol_control || {}, rp = D.risk_parity || {}, bb = (D.calendar || {}).buyback || {};
    var flip = L.cta_spx_flip || {}, f1 = L.cta_spx_flows_1d || {};
    var ne = L.next_event;
    function tile(lbl, big, cls, sub) { return "<div class='sf-tile'><div class='sf-lbl'>" + lbl + "</div><div class='sf-tv " + (cls || "") + "'>" + big + "</div><div class='sf-ts'>" + sub + "</div></div>"; }
    var t = [];
    t.push(tile("Trend funds (CTAs) in the S&amp;P 500 · estimate", sg(L.cta_spx_pos, 0) + "% <span style='font-size:13px'>" + esc(L.cta_spx_state || "") + "</span>", tone(L.cta_spx_pos),
      "About <b>" + bn(L.cta_spx_bn, 0) + "</b> of S&amp;P 500 futures. " + (isNum(flip.level) ? "They turn " + (L.cta_spx_pos >= 0 ? "short" : "long") + " below/above <b>" + lvl(flip.level) + "</b> (" + pc(flip.dist_pct) + " from here)." : "No flip level within reach.")));
    t.push(tile("If the S&amp;P 500 moves tomorrow · CTAs", "<span class='down'>" + sbn(f1["-3"], 1) + "</span> / <span class='up'>" + sbn(f1["3"], 1) + "</span>", "",
      "What trend funds would trade on a 3% fall / 3% rise. On a 1% move: " + sbn(f1["-1"], 1) + " / " + sbn(f1["1"], 1) + "."));
    t.push(tile("Trend funds across all markets · estimate", bn(L.cta_gross_bn, 0), "",
      "Gross positions in 30 futures markets. Stock indexes net " + sbn(L.cta_equity_bn, 0) + "."));
    t.push(tile("Volatility-control funds hold · estimate", num(L.vc_exposure_pct, 0) + "% <span style='font-size:13px'>of the most they hold</span>", L.vc_exposure_pct >= 100 ? "up" : L.vc_exposure_pct < 60 ? "down" : "",
      "About " + bn(L.vc_equity_bn, 0) + " of stocks at S&amp;P 500 volatility " + num(vc.vol_pct, 1) + "%. A 3% down day makes them sell <b>" + sbn(L.vc_down3_bn, 1) + "</b>."));
    t.push(tile("Risk-parity leverage · estimate", num(L.rp_leverage, 2) + "×", "",
      "Stocks " + num((rp.exposure_pct || {}).stocks, 0) + "%, Treasuries " + num((rp.exposure_pct || {}).bonds, 0) + "%, commodities " + num((rp.exposure_pct || {}).commodities, 0) + "% of capital. Stocks and bonds move together at " + num(rp.stock_bond_corr, 2) + "."));
    t.push(tile("Buyback blackout now · estimate", num(L.buyback_blackout_pct, 0) + "%", L.buyback_blackout_pct >= 50 ? "down" : "",
      "Share of S&amp;P 500 buyback dollars out of the market today; about " + bn((bb.now || {}).bn_per_day, 1) + " a day still buying."));
    if (ne) t.push(tile("Next flow event", esc(ne.date), "", "<b>" + esc(ne.title) + "</b>" + (isNum(ne.size_bn) ? ", " + (ne.aum ? "index funds tracking " : "") + (ne.kind === "pension" ? sbn(ne.size_bn, 0) : bn(ne.size_bn, 0)) + (ne.est ? " (estimate)" : "") : "") + "."));
    return t.join("");
  }

  /* ------------------------------------------------------------------ CTA board */
  function boardHtml(D, cls) {
    var M = ((D.cta || {}).markets || []).filter(function (m) { return cls === "all" || m.cls === cls; });
    var head = "<tr><th class='l'>Market</th><th class='l'>Position</th><th>1 week</th><th>1 month</th><th>1 year</th><th class='l'>State</th><th>Dollars (est.)</th>" +
      "<th>Flip level</th><th>From here</th><th>−3% day</th><th>−1% day</th><th>+1% day</th><th>+3% day</th><th>Last</th><th>Hedge funds, % of OI (CFTC)</th><th>4 wk chg</th><th>Fits model</th></tr>";
    var body = M.map(function (m) {
      var f = m.flows_1d || {}, c = m.cftc || {}, fl = m.flip || {};
      var near = isNum(fl.dist_pct) && Math.abs(fl.dist_pct) < 3;
      return "<tr" + (m.id === "SPX" ? " class='pin'" : "") + " data-mk='" + esc(m.id) + "'><td class='l'><b>" + esc(m.name) + "</b></td><td class='l'>" + posBar(m.pos) + "</td>" +
        "<td class='" + tone(isNum(m.pos) && isNum(m.pos_1w) ? m.pos - m.pos_1w : null) + "'>" + (isNum(m.pos_1w) ? sg(m.pos - m.pos_1w, 0) : "–") + "</td>" +
        "<td class='" + tone(isNum(m.pos) && isNum(m.pos_1m) ? m.pos - m.pos_1m : null) + "'>" + (isNum(m.pos_1m) ? sg(m.pos - m.pos_1m, 0) : "–") + "</td>" +
        "<td class='" + tone(isNum(m.pos) && isNum(m.pos_1y) ? m.pos - m.pos_1y : null) + "'>" + (isNum(m.pos_1y) ? sg(m.pos - m.pos_1y, 0) : "–") + "</td>" +
        "<td class='l'>" + stateTag(m.state) + "</td><td class='" + tone(m.notional_bn) + "'>" + sbn(m.notional_bn, 1) + "</td>" +
        "<td>" + (isNum(fl.level) ? lvl(fl.level) : "–") + "</td><td class='" + (near ? "warn" : "dim") + "'>" + (isNum(fl.dist_pct) ? pc(fl.dist_pct) : "–") + "</td>" +
        ["-3", "-1", "1", "3"].map(function (k) { return "<td class='" + tone(f[k]) + "'>" + sbn(f[k], 1) + "</td>"; }).join("") +
        "<td class='dim'>" + lvl(m.last) + "</td>" +
        "<td class='" + tone(c.net_pct_oi) + "'>" + (isNum(c.net_pct_oi) ? sg(c.net_pct_oi, 1) + "%" + (c.group ? " <span class='dim'>" + esc(c.group === "Leveraged funds" ? "LF" : c.group === "Managed money" ? "MM" : "spec") + "</span>" : "") : "<span class='dim'>–</span>") + "</td>" +
        "<td class='" + tone(c.chg_4w) + "'>" + (isNum(c.chg_4w) ? sg(c.chg_4w, 1) : "–") + "</td><td class='dim'>" + (isNum(c.corr_52w) ? num(c.corr_52w, 2) : "–") + "</td></tr>";
    }).join("");
    return "<table class='ct-t'><thead>" + head + "</thead><tbody>" + body + "</tbody></table>";
  }
  function classesHtml(D) {
    return ((D.cta || {}).classes || []).map(function (c) {
      return "<div class='sf-tile'><div class='sf-lbl'>" + esc(c.label) + " · " + c.markets + " markets</div><div class='sf-tv'>" + posBar(c.pos) + "</div><div class='sf-ts'>" + stateTag(c.state) +
        " · week ago " + sg(c.pos_1w, 0) + "% · net " + sbn(c.notional_bn, 0) + ", gross " + bn(c.gross_bn, 0) + " (estimate)</div></div>";
    }).join("");
  }

  /* ------------------------------------------------------------------ S&P 500 flow ladder */
  function ladderHtml(D) {
    var L = (D.cta || {}).ladder || [];
    if (!L.length) return "<p class='ct-fine'>No ladder today.</p>";
    var mx = 0; L.forEach(function (r) { mx = Math.max(mx, Math.abs(r.flow_1d_bn || 0), Math.abs(r.flow_1w_bn || 0)); });
    mx = mx || 1;
    function bar(v) { var w = Math.abs(v || 0) / mx * 50; return "<span class='sf-lbar'><i style='" + (v >= 0 ? "left:50%" : "right:50%") + ";width:" + w.toFixed(1) + "%;background:" + (v >= 0 ? "#16a34a" : "#dc2626") + "'></i><b></b></span>"; }
    var rows = L.slice().reverse().map(function (r) {
      return "<tr" + (r.move === 0 ? " class='pin'" : "") + "><td><b class='" + tone(r.move) + "'>" + (r.move > 0 ? "+" : "") + r.move + "%</b></td><td>" + lvl(r.level) + "</td>" +
        "<td>" + sg(r.pos_1d, 0) + "%</td><td class='l'>" + bar(r.flow_1d_bn) + " <span class='" + tone(r.flow_1d_bn) + "'>" + sbn(r.flow_1d_bn, 1) + "</span></td>" +
        "<td>" + sg(r.pos_1w, 0) + "%</td><td class='l'>" + bar(r.flow_1w_bn) + " <span class='" + tone(r.flow_1w_bn) + "'>" + sbn(r.flow_1w_bn, 1) + "</span></td></tr>";
    }).join("");
    return "<table class='ct-t'><thead><tr><th>S&amp;P 500 move</th><th>Level</th><th>CTA position after 1 day</th><th class='l'>They buy (+) or sell (−) in 1 day · estimate</th><th>Position if spread over a week</th><th class='l'>Over a week · estimate</th></tr></thead><tbody>" + rows + "</tbody></table>";
  }
  function pivotsHtml(D) {
    var m = ((D.cta || {}).markets || []).filter(function (x) { return x.id === "SPX"; })[0];
    if (!m) return "";
    var say = { 21: "1 month", 63: "3 months", 126: "6 months", 252: "12 months" };
    return "<div class='ct-row' style='margin-top:10px'><small>The four trend windows</small>" + (m.pivots || []).map(function (p) {
      var s = (m.signals || {})[String(p.lookback)];
      return "<span class='sf-chip'>" + esc(say[p.lookback] || p.lookback + " days") + ": price " + (p.now === "above" ? "above" : "below") + " " + lvl(p.level) + " (" + pc(p.dist_pct) + ") · signal <b class='" + tone(s) + "'>" + sg(s, 0) + "%</b></span>";
    }).join("") + "</div>";
  }

  /* ------------------------------------------------------------------ heat maps from the weekly history */
  function nowStripHtml(D, H, cls, mode) {
    var h = (H || {}).cta || {}, dates = h.dates || [], cols = h.cols || {};
    if (!dates.length) return "<p class='ct-fine'>Reading the history…</p>";
    var n = dates.length, a = Math.max(0, n - 52), ds = dates.slice(a);
    var ids = ((D.cta || {}).markets || []).filter(function (m) { return cls === "all" || m.cls === cls; }).map(function (m) { return m.id; });
    var head = "<tr><th class='l'>Market</th>" + ds.map(function (d, i) { return "<th title='" + esc(d) + "'>" + (i % 4 === 0 ? esc(d.slice(5)) : "") + "</th>"; }).join("") + "</tr>";
    var body = ids.map(function (id) {
      var v = cols[id] || [], y = mode === "yoy" ? yoyOf(dates, v) : v;
      return "<tr" + (id === "SPX" ? " class='pin'" : "") + "><td class='l'><b>" + esc(marketName(D, id)) + "</b></td>" + ds.map(function (d, i) {
        var x = y[a + i];
        return "<td class='c' style='background:" + heat(x, mode === "yoy" ? 120 : 100) + "' title='" + esc(d + " " + (isNum(x) ? (mode === "yoy" ? sg(x, 0) + " pts on a year" : sg(x, 0) + "%") : "")) + "'></td>";
      }).join("") + "</tr>";
    }).join("");
    return "<table class='ct-t ct-heat sf-strip'><thead>" + head + "</thead><tbody>" + body + "</tbody></table>";
  }
  function yearsGridHtml(D, H, id, mode) {
    var h = (H || {}).cta || {}, dates = h.dates || [], v = (h.cols || {})[id] || [];
    if (!dates.length || !v.length) return "<p class='ct-fine'>No history for this market yet.</p>";
    var y = mode === "yoy" ? yoyOf(dates, v) : v, by = {};
    dates.forEach(function (d, i) { if (isNum(y[i])) { var k = d.slice(0, 4), m = +d.slice(5, 7) - 1; (by[k] = by[k] || [])[m] = y[i]; } });
    var years = Object.keys(by).sort().reverse();
    var avg = {};
    years.forEach(function (yr) { var s = 0, c = 0; (by[yr] || []).forEach(function (x) { if (isNum(x)) { s += x; c++; } }); avg[yr] = c ? s / c : null; });
    var head = "<tr><th class='l'>Year</th>" + MON.map(function (m) { return "<th>" + m + "</th>"; }).join("") + "<th>Year avg</th><th>vs year before</th></tr>";
    var body = years.map(function (yr) {
      var prev = avg[String(+yr - 1)];
      return "<tr><td class='l'><b>" + esc(yr) + "</b></td>" + MON.map(function (_, m) { var x = (by[yr] || [])[m]; return "<td class='c' style='background:" + heat(x, mode === "yoy" ? 120 : 100) + "'>" + (isNum(x) ? sg(x, 0) : "") + "</td>"; }).join("") +
        "<td class='c' style='background:" + heat(avg[yr], 100) + "'>" + (isNum(avg[yr]) ? sg(avg[yr], 0) : "") + "</td><td class='" + tone(isNum(avg[yr]) && isNum(prev) ? avg[yr] - prev : null) + "'>" + (isNum(avg[yr]) && isNum(prev) ? sg(avg[yr] - prev, 0) + " pts" : "–") + "</td></tr>";
    }).join("");
    return "<table class='ct-t ct-heat'><thead>" + head + "</thead><tbody>" + body + "</tbody></table><p class='ct-fine'>Each cell is the model position at the month's last week" +
      (mode === "yoy" ? ", shown as the change in points against the same week a year before (a swing from −80% to +60% is +140)." : ", from −100% (fully short) to +100% (fully long).") + " Estimate.</p>";
  }

  /* ------------------------------------------------------------------ line chart (SVG) with hover */
  function lineSvg(dates, series, opt) {
    var W = 640, Hh = opt.h || 220, L = 46, R = 10, T = 10, Bm = 22, n = dates.length, lo = Infinity, hi = -Infinity;
    series.forEach(function (s) { s.vals.forEach(function (v) { if (isNum(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } }); });
    if (!isFinite(lo) || n < 2) return "<p class='ct-fine'>No history.</p>";
    if (opt.lo != null) lo = Math.min(lo, opt.lo);
    if (opt.hi != null) hi = Math.max(hi, opt.hi);
    if (hi === lo) hi = lo + 1;
    var pad = (hi - lo) * 0.05; lo -= pad; hi += pad;
    function Y(v) { return T + (Hh - T - Bm) * (1 - (v - lo) / (hi - lo)); }
    function X(i) { return L + (W - L - R) * i / (n - 1); }
    var s = "<svg class='ct-svg' viewBox='0 0 " + W + " " + Hh + "' data-n='" + n + "'>";
    for (var g = 0; g <= 4; g++) {
      var v = lo + (hi - lo) * g / 4, y = Y(v);
      s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + y.toFixed(1) + "' y2='" + y.toFixed(1) + "' stroke='#1f1f1f'/><text class='ct-ax' x='" + (L - 4) + "' y='" + (y + 3).toFixed(1) + "' text-anchor='end'>" + (Math.abs(hi - lo) < 5 ? v.toFixed(1) : v.toFixed(0)) + "</text>";
    }
    (opt.refs || []).forEach(function (r) { if (r[0] > lo && r[0] < hi) s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(r[0]).toFixed(1) + "' y2='" + Y(r[0]).toFixed(1) + "' stroke='" + r[1] + "' stroke-dasharray='4 3'/>"; });
    var lastYear = null, step = n > 600 ? 5 : n > 250 ? 2 : 1;
    for (var i = 0; i < n; i++) {
      var yr = String(dates[i]).slice(0, 4);
      if (yr !== lastYear && (+yr % step === 0)) s += "<text class='ct-ax' x='" + X(i).toFixed(1) + "' y='" + (Hh - 6) + "' text-anchor='middle'>" + yr + "</text>";
      lastYear = yr;
    }
    series.forEach(function (sr) {
      if (sr.bars) {
        var bw = Math.max(1, (W - L - R) / n * 0.7), z = Y(clamp(0, lo, hi));
        sr.vals.forEach(function (v, k) { if (isNum(v)) s += "<rect x='" + (X(k) - bw / 2).toFixed(1) + "' y='" + Math.min(z, Y(v)).toFixed(1) + "' width='" + bw.toFixed(1) + "' height='" + Math.max(0.5, Math.abs(Y(v) - z)).toFixed(1) + "' fill='" + (v >= 0 ? "#16a34a" : "#dc2626") + "'/>"; });
        return;
      }
      var d = "", pen = false;
      sr.vals.forEach(function (v, k) { if (!isNum(v)) { pen = false; return; } d += (pen ? "L" : "M") + X(k).toFixed(1) + " " + Y(v).toFixed(1); pen = true; });
      s += "<path d='" + d + "' fill='none' stroke='" + sr.color + "' stroke-width='1.4'/>";
    });
    s += "<line class='ct-cross' x1='0' x2='0' y1='" + T + "' y2='" + (Hh - Bm) + "' stroke='#666' visibility='hidden'/>";
    return s + "</svg>";
  }
  function legendHtml(series) {
    return series.length > 1 ? "<div class='ct-legend'>" + series.map(function (s) { return "<span><i style='background:" + s.color + "'></i>" + esc(s.name) + "</span>"; }).join("") + "</div>" : "";
  }
  function spanCut(dates, span) {
    if (span === "all" || !dates.length) return 0;
    var last = String(dates[dates.length - 1]), cut = (+last.slice(0, 4) - +span) + last.slice(4);
    return bisect(dates, cut);
  }

  /* ------------------------------------------------------------------ vol control and risk parity tables */
  function vcHtml(D) {
    var v = D.vol_control;
    if (!v) return "<p class='ct-fine'>Vol-control model not available today.</p>";
    var sh = "<table class='ct-t'><thead><tr><th>S&amp;P 500 tomorrow</th><th>Volatility after</th><th>Exposure after</th><th>They buy (+) or sell (−) · estimate</th></tr></thead><tbody>" +
      (v.shocks || []).map(function (s) { return "<tr" + (s.move === 0 ? " class='pin'" : "") + "><td class='" + tone(s.move) + "'><b>" + (s.move > 0 ? "+" : "") + s.move + "%</b></td><td>" + num(s.vol_pct, 1) + "%</td><td>" + num(s.exposure_pct, 0) + "%</td><td class='" + tone(s.change_bn) + "'>" + sbn(s.change_bn, 1) + "</td></tr>"; }).join("") + "</tbody></table>";
    var fl = "<table class='ct-t'><thead><tr><th>If the market goes quiet for</th><th>Volatility after</th><th>Exposure after</th><th>They buy · estimate</th></tr></thead><tbody>" +
      (v.flat || []).map(function (s) { return "<tr><td>" + s.days + " trading days</td><td>" + num(s.vol_pct, 1) + "%</td><td>" + num(s.exposure_pct, 0) + "%</td><td class='" + tone(s.change_bn) + "'>" + sbn(s.change_bn, 1) + "</td></tr>"; }).join("") + "</tbody></table>";
    var lv = "<p class='ct-fine'>Days leaving the one-month window next (a big move leaving lowers volatility and brings buying): " +
      (v.leaving || []).map(function (x) { return esc(x.date) + " <span class='" + tone(x.move_pct) + "'>" + pc(x.move_pct, 2) + "</span>"; }).join(", ") + ".</p>";
    return "<div class='ct-two'><div class='ct-card'><h3 class='ct-h4'>One day's move and what it forces</h3>" + sh + "</div><div class='ct-card'><h3 class='ct-h4'>Quiet days bring buying</h3>" + fl + lv + "</div></div>";
  }
  function vcTiles(D) {
    var v = D.vol_control || {};
    return "<div class='sf-tile'><div class='sf-lbl'>Exposure now · " + esc(v.date || "") + "</div><div class='sf-tv'>" + num(v.exposure_pct, 0) + "%</div><div class='sf-ts'>" + bn(v.equity_bn, 0) + " of stocks (estimate). Higher than " + num(v.rank, 0) + "% of days since 1996.</div></div>" +
      "<div class='sf-tile'><div class='sf-lbl'>Change</div><div class='sf-tv " + tone(v.exposure_pct - v.exposure_1w) + "'>" + sg(v.exposure_pct - v.exposure_1w, 0) + " pts <span style='font-size:12px'>on a week</span></div><div class='sf-ts'>A month ago " + num(v.exposure_1m, 0) + "%, a year ago " + num(v.exposure_1y, 0) + "%.</div></div>" +
      "<div class='sf-tile'><div class='sf-lbl'>S&amp;P 500 volatility</div><div class='sf-tv'>" + num(v.vol_pct, 1) + "%</div><div class='sf-ts'>One month " + num(v.vol21_pct, 1) + "%, three months " + num(v.vol63_pct, 1) + "% a year. The funds use the larger.</div></div>";
  }
  function rpHtml(D) {
    var r = D.risk_parity;
    if (!r) return "<p class='ct-fine'>Risk-parity model not available today.</p>";
    var names = { stocks: "US stocks (S&P 500)", bonds: "10-year Treasuries", commodities: "Commodities" };
    var keys = r.assets || Object.keys(r.exposure_pct || {});
    var mix = "<table class='ct-t'><thead><tr><th class='l'>Asset</th><th>Share of capital</th><th>Dollars · estimate</th><th>Volatility</th></tr></thead><tbody>" +
      keys.map(function (k) { return "<tr" + (k === "stocks" ? " class='pin'" : "") + "><td class='l'><b>" + esc(names[k] || k) + "</b></td><td>" + num(r.exposure_pct[k], 0) + "%</td><td>" + bn((r.holdings_bn || {})[k], 0) + "</td><td>" + num((r.vol_pct || {})[k], 1) + "%</td></tr>"; }).join("") + "</tbody></table>";
    var sc = "<table class='ct-t'><thead><tr><th class='l'>If this happens</th><th>Leverage after</th>" + keys.map(function (k) { return "<th>" + esc((names[k] || k).split(" (")[0]) + "</th>"; }).join("") + "<th>All · estimate</th></tr></thead><tbody>" +
      (r.scenarios || []).map(function (s) { return "<tr><td class='l'>" + esc(s.name) + "</td><td>" + num(s.leverage, 2) + "×</td>" + keys.map(function (k) { return "<td class='" + tone((s.change_bn || {})[k]) + "'>" + sbn((s.change_bn || {})[k], 1) + "</td>"; }).join("") + "<td class='" + tone(s.total_bn) + "'><b>" + sbn(s.total_bn, 1) + "</b></td></tr>"; }).join("") + "</tbody></table>";
    return "<div class='ct-two'><div class='ct-card'><h3 class='ct-h4'>The mix now · leverage " + num(r.leverage, 2) + "× (a month ago " + num(r.leverage_1m, 2) + "×, a year ago " + num(r.leverage_1y, 2) + "×)</h3>" + mix +
      "<p class='ct-fine'>Mix volatility " + num(r.mix_vol_pct, 1) + "% before leverage. Leverage higher than " + num(r.rank, 0) + "% of weeks since 1996.</p></div><div class='ct-card'><h3 class='ct-h4'>What they would sell</h3>" + sc + "</div></div>";
  }
  function checkHtml(D, chk, label) {
    var names = D.fund_names || {}, ks = Object.keys(chk || {});
    if (!ks.length) return "";
    return "<table class='ct-t'><thead><tr><th class='l'>Real fund</th><th>Weeks compared</th><th>From</th><th>Weekly correlation, all</th><th>Last 52 weeks</th></tr></thead><tbody>" +
      ks.map(function (k) { var c = chk[k] || {}; return "<tr><td class='l'><b>" + esc(k) + "</b> <span class='dim'>" + esc(names[k] || "") + "</span></td><td>" + esc(c.weeks == null ? "–" : c.weeks) + "</td><td>" + esc(c.from || "–") + "</td><td>" + num(c.corr, 2) + "</td><td>" + num(c.corr_52w, 2) + "</td></tr>"; }).join("") +
      "</tbody></table><p class='ct-fine'>" + esc(label) + " A correlation near 1 means the model's weekly ups and downs match the real fund's.</p>";
  }
  function modelYearsHtml(D) {
    var y = (((D.cta || {}).model || {}).years || []).slice().reverse();
    if (!y.length) return "";
    return "<div class='ct-row'><small>Model trend book, return by year (estimate, before fees)</small>" + y.map(function (r, i) {
      var prev = y[i + 1];
      return "<span class='sf-yr' style='background:" + heat(r.ret_pct, 25) + "' title='" + esc(prev ? "vs year before " + sg(r.ret_pct - prev.ret_pct, 1) + " pts" : "") + "'>" + r.year + " " + sg(r.ret_pct, 0) + "%</span>";
    }).join("") + "</div>";
  }

  /* ------------------------------------------------------------------ calendar */
  function eventsHtml(D, kind) {
    var E = ((D.calendar || {}).events || []).filter(function (e) { return kind === "all" || e.kind === kind; });
    if (!E.length) return "<p class='ct-fine'>Nothing scheduled in this group.</p>";
    var mx = 0; E.forEach(function (e) { if (isNum(e.size_bn) && e.kind !== "buyback" && !e.aum) mx = Math.max(mx, Math.abs(e.size_bn)); });
    return "<table class='ct-t'><thead><tr><th class='l'>Date</th><th class='l'>What</th><th class='l'>Kind</th><th>Size</th><th class='l'></th><th class='l'>How it is sized</th></tr></thead><tbody>" +
      E.map(function (e) {
        var w = isNum(e.size_bn) && mx && e.kind !== "buyback" && !e.aum ? Math.min(Math.abs(e.size_bn) / mx * 100, 100) : 0;
        var size = !isNum(e.size_bn) ? "–" : e.aum ? "<span class='dim'>tracking " + bn(e.size_bn, 0) + "</span>" : e.kind === "pension" ? sbn(e.size_bn, 0) : e.kind === "buyback" ? bn(e.size_bn, 1) + "/day" : bn(e.size_bn, 0);
        return "<tr><td class='l'><b>" + esc(e.date) + "</b></td><td class='l'>" + esc(e.title) + "</td><td class='l'><span class='sf-kind' style='border-color:" + (KIND_COL[e.kind] || "#555") + ";color:" + (KIND_COL[e.kind] || "#aaa") + "'>" + esc(KIND_SAY[e.kind] || e.kind) + "</span></td>" +
          "<td class='" + (e.kind === "pension" ? tone(e.size_bn) : "") + "'>" + size + (e.est ? " <span class='dim'>est.</span>" : "") + "</td><td class='l'><span class='sf-ebar'><i style='width:" + w.toFixed(1) + "%;background:" + (KIND_COL[e.kind] || "#666") + "'></i></span></td>" +
          "<td class='l dim sf-note'>" + esc(e.note || "") + (isNum(e.delta_bn) ? " · delta-weighted " + bn(e.delta_bn, 0) : "") + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function buybackTopHtml(D) {
    var b = (D.calendar || {}).buyback;
    if (!b || !(b.top || []).length) return "<p class='ct-fine'>Buyback list not available today.</p>";
    return "<table class='ct-t'><thead><tr><th class='l'>Company</th><th>Buybacks, last 12 months</th><th class='l'>Now</th><th>Next report</th><th>Blackout from</th><th>Buys again from</th></tr></thead><tbody>" +
      b.top.slice(0, 25).map(function (r) {
        return "<tr><td class='l'><b>" + esc(r.t) + "</b> <span class='dim'>" + esc(r.name || "") + "</span></td><td>" + bn(r.bb_bn, 1) + "</td><td class='l " + (r.state === "blackout" ? "down" : "up") + "'>" + (r.state === "blackout" ? "in blackout" : "can buy") + "</td><td>" + esc(r.next_report || "–") + (r.guessed ? " <span class='dim'>guess</span>" : "") + "</td><td>" + esc(r.blackout_from) + "</td><td>" + esc(r.reopens) + "</td></tr>";
      }).join("") + "</tbody></table><p class='ct-fine'>" + esc(b.companies) + " S&amp;P 500 companies, " + bn(b.total_bn, 0) + " of buybacks over the last 12 months (through " + esc((D.calendar || {}).buyback_through || "–") +
      "). A date marked guess is the last report plus 91 days because the company has not set one. Blackout is the usual " + esc((b.rule || {}).before_days) + " days before to " + esc((b.rule || {}).after_days) + " days after a report; each company's own window is not public.</p>";
  }
  function srcSay(D) {
    var S = ((D.sources || {}).options) || {}, seen = {};
    Object.keys(S).forEach(function (u) { if (S[u] && S[u].source) seen[S[u].source] = 1; });
    var k = Object.keys(seen);
    return "from " + (k.length ? k.join("; ") : "Cboe, 15 minutes delayed");
  }

  function optionsHtml(D) {
    var O = (D.calendar || {}).options || {}, und = ["SPX", "_SPX", "SPY", "QQQ", "IWM"].filter(function (u) { return O[u]; });
    if (!und.length) return "<p class='ct-fine'>Option chains not available today.</p>";
    var dates = {};
    und.forEach(function (u) { Object.keys(O[u]).forEach(function (d) { dates[d] = 1; }); });
    var ds = Object.keys(dates).sort(), tot = {};
    ds.forEach(function (d) { tot[d] = und.reduce(function (s, u) { return s + (((O[u] || {})[d] || {}).total_bn || 0); }, 0); });
    var mx = Math.max.apply(null, ds.map(function (d) { return tot[d]; }).concat([1]));
    var big = ds.filter(function (d) { return tot[d] >= mx * 0.04; });
    return "<table class='ct-t'><thead><tr><th class='l'>Expiry</th>" + und.map(function (u) { return "<th>" + esc(UND_SAY[u] || u) + "</th>"; }).join("") + "<th>All</th><th class='l'></th><th>Calls / puts (all)</th></tr></thead><tbody>" +
      big.map(function (d) {
        var c = und.reduce(function (s, u) { return s + (((O[u] || {})[d] || {}).calls_bn || 0); }, 0), p = und.reduce(function (s, u) { return s + (((O[u] || {})[d] || {}).puts_bn || 0); }, 0);
        return "<tr><td class='l'><b>" + esc(d) + "</b></td>" + und.map(function (u) { var x = (O[u] || {})[d]; return "<td>" + (x ? bn(x.total_bn, 0) : "–") + "</td>"; }).join("") +
          "<td><b>" + bn(tot[d], 0) + "</b></td><td class='l'><span class='sf-ebar'><i style='width:" + (tot[d] / mx * 100).toFixed(1) + "%;background:#a78bfa'></i></span></td><td class='dim'>" + bn(c, 0) + " / " + bn(p, 0) + "</td></tr>";
      }).join("") + "</tbody></table><p class='ct-fine'>Open interest times 100 times today's price, " + esc(srcSay(D)) + ". Expiries under 4% of the biggest are left out.</p>";
  }
  function indexFundsHtml(D) {
    var I = (D.calendar || {}).index_funds || {}, order = ["sp500", "ndx", "russell", "msci"];
    return "<div class='ct-tiles'>" + order.filter(function (k) { return I[k]; }).map(function (k) {
      var x = I[k];
      return "<div class='sf-tile'><div class='sf-lbl'>ETF money tracking " + esc(x.label) + "</div><div class='sf-tv'>" + bn(x.aum_bn, 0) + "</div><div class='sf-ts'>" + esc(x.funds) + " funds. Largest: " + (x.top || []).map(function (f) { return esc(f.t) + " " + bn(f.aum_bn, 0); }).join(", ") + ".</div></div>";
    }).join("") + "</div>";
  }
  function penSrc(x) {
    if (!x) return "Fed financial accounts";
    if (typeof x !== "object") return String(x);
    return (x.source || "") + (x.as_of ? ", " + x.as_of : "") + (x.assumed ? ", assumed" : "");
  }

  function pensionTiles(D) {
    var p = (D.calendar || {}).pension;
    if (!p) return "";
    var a = D.assumptions || {};
    function card(c) {
      if (!c) return "";
      return "<div class='sf-tile'><div class='sf-lbl'>Coming " + esc(c.kind) + "-end · " + esc(c.date) + " · estimate</div><div class='sf-tv " + tone(c.flow_bn) + "'>" + sbn(c.flow_bn, 0) + " <span style='font-size:12px'>of stocks</span></div><div class='sf-ts'>Stocks " + pc(c.stocks_pct) + " vs Treasuries " + pc(c.bonds_pct) + " since the last " + esc(c.kind) + "-end, through " + esc(c.through) + "." + (isNum(c.usual_bn) ? " That is all the way back; plans usually trade about " + sbn(c.usual_bn, 0) + " of it." : "") + "</div></div>";
    }
    return card(p.coming_quarter) + card(p.coming_month) +
      "<div class='sf-tile'><div class='sf-lbl'>Money sized</div><div class='sf-tv'>" + bn(p.assets_bn / 1000, 1).replace("bn", "tn") + "</div><div class='sf-ts'>US private and state and local defined-benefit pension plans, " + num(p.eq_share_pct, 0) + "% in stocks (" + esc(penSrc(a.pension_source)) + "). The sizes assume every plan goes all the way back to its mix; many rebalance only part of the gap, so read them as the most that could trade. <a href='/flow-dates.html#s-plans'>What they should have traded, and did</a>.</div></div>";
  }

  function methodHtml(D) {
    var m = D.method || {}, a = D.assumptions || {}, src = D.sources || {};
    var out = "<ul class='ct-rules'>";
    [["cta", "Trend funds (CTAs)"], ["vol_control", "Volatility control"], ["risk_parity", "Risk parity"], ["calendar", "Flow calendar"]].forEach(function (k) { if (m[k[0]]) out += "<li><b>" + k[1] + "</b>: " + esc(m[k[0]]) + "</li>"; });
    out += "<li><b>Read this as an estimate</b>: " + esc(m.note || "") + " The dollar sizes rest on assumed amounts of money (below); the direction and the trigger levels come from prices alone.</li></ul>";
    out += "<p class='ct-fine'><b>Assumptions</b>: trend money " + bn(a.cta_aum_bn, 0) + " at " + num(a.cta_target_vol_pct, 0) + "% volatility; volatility-control money " + bn(a.vc_capital_bn, 0) + " (target " + num(a.vc_target_vol_pct, 0) + "%, at most " + num(a.vc_cap_pct, 0) + "% in stocks); risk-parity money " + bn(a.rp_capital_bn, 0) +
      " (target " + num(a.rp_target_vol_pct, 0) + "%, at most " + esc(a.rp_max_leverage) + "×); pensions " + bn(a.pension_assets_bn, 0) + ", " + num(a.pension_eq_share_pct, 0) + "% stocks" + (a.pension_source ? " (" + esc(penSrc(a.pension_source)) + ")" : "") + ".</p>";
    var P = src.prices || {};
    out += "<p class='ct-fine'><b>Sources</b> (free): " + Object.keys(P).map(function (k) { var p = P[k] || {}; return esc(marketName(D, k)) + " " + (typeof p === "object" ? "from " + esc(p.first || "–") + (p.src ? " (" + esc(p.src) + ")" : "") : esc(p)); }).join("; ") +
      ". Hedge-fund positions: CFTC Commitments of Traders (report of " + esc(D.cot_report || "–") + "). Buybacks: company filings via the buyback desk; report dates: earnings calendars. Option open interest: Cboe's delayed chains, or the Yahoo chains the dealer gamma engine keeps when Cboe can't be reached. Pensions: Federal Reserve financial accounts (Z.1).</p>";
    return out;
  }

  /* ------------------------------------------------------------------ mount */
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var D = null, H = null, cls = "all", hmCls = "all", hmMode = "level", gridId = "SPX", gridMode = "level", span = "all", calKind = "all", chMode = "level";
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function seg(el, label, items, cur, attr) {
      if (!el) return;
      el.innerHTML = "<small>" + esc(label) + "</small>" + items.map(function (x) { return "<button type='button' class='ct-btn' data-" + attr + "='" + esc(x[0]) + "' aria-pressed='" + (x[0] === cur) + "'>" + esc(x[1]) + "</button>"; }).join("");
    }
    function show(id) { var s = $(id); if (s) s.hidden = false; }
    function chart(id, dates, series, opt, fmt) {
      var el = $(id); if (!el) return;
      el.innerHTML = lineSvg(dates, series, opt || {}) + legendHtml(series);
      var svg = el.querySelector("svg"), tip = el.parentNode.querySelector(".ct-tip");
      if (!svg || !tip) return;
      function at(ev) {
        var r = svg.getBoundingClientRect(), x = (ev.touches ? ev.touches[0].clientX : ev.clientX) - r.left, W = 640, L = 46, R = 10;
        var i = clamp(Math.round(((x / r.width) * W - L) / (W - L - R) * (dates.length - 1)), 0, dates.length - 1);
        var ln = svg.querySelector(".ct-cross"), px = L + (W - L - R) * i / Math.max(1, dates.length - 1);
        ln.setAttribute("x1", px); ln.setAttribute("x2", px); ln.setAttribute("visibility", "visible");
        tip.innerHTML = "<b>" + esc(dates[i]) + "</b> " + series.map(function (s) { return esc(s.name) + " " + (fmt ? fmt(s.vals[i]) : num(s.vals[i], 1)); }).join(" · ");
      }
      svg.addEventListener("mousemove", at); svg.addEventListener("touchmove", at, { passive: true });
    }
    function drawBoard() { seg($("sf-cls"), "Show", CLS, cls, "cl"); $("sf-board").innerHTML = boardHtml(D, cls); }
    function drawHeat() {
      seg($("sf-hm-cls"), "Show", CLS, hmCls, "hc");
      seg($("sf-hm-mode"), "View", [["level", "Position"], ["yoy", "Change on a year"]], hmMode, "hm");
      $("sf-hm").innerHTML = nowStripHtml(D, H, hmCls, hmMode);
      $("sf-hm").scrollLeft = $("sf-hm").scrollWidth;      // newest weeks in view
      seg($("sf-grid-pick"), "Market", ((D.cta || {}).markets || []).map(function (m) { return [m.id, m.name]; }).concat(CLS.slice(1).map(function (c) { return ["cls:" + c[0], c[1] + " (all)"]; })), gridId, "gm");
      seg($("sf-grid-mode"), "View", [["level", "Position"], ["yoy", "Change on a year"]], gridMode, "gv");
      $("sf-grid").innerHTML = H ? yearsGridHtml(D, H, gridId, gridMode) : "<p class='ct-fine'>Reading the history…</p>";
    }
    function drawCharts() {
      seg($("sf-span"), "Show", [["5", "5 years"], ["10", "10 years"], ["all", "Since 1996"]], span, "sp");
      seg($("sf-chmode"), "View", [["level", "Level"], ["yoy", "Change on a year"]], chMode, "cm");
      if (!H) return;
      var yo = chMode === "yoy";
      function cut(d) { return spanCut(d, span); }
      var h = H.cta || {}, cd = h.dates || [], a = cut(cd), cc = h.cols || {};
      function v(arr) { arr = arr || []; return yo ? yoyOf(cd, arr).slice(a) : arr.slice(a); }
      chart("sf-ch-cta", cd.slice(a), [{ name: "S&P 500", vals: v(cc.SPX), color: "#F0B429" }, { name: "Stock indexes", vals: v(cc["cls:eq"]), color: "#38bdf8" }, { name: "Bonds", vals: v(cc["cls:bd"]), color: "#a78bfa" }],
        { lo: yo ? null : -100, hi: yo ? null : 100, refs: [[0, "#555"]] }, function (x) { return isNum(x) ? sg(x, 0) + (yo ? " pts" : "%") : "–"; });
      chart("sf-ch-ctb", cd.slice(a), [{ name: "Currencies", vals: v(cc["cls:fx"]), color: "#22c55e" }, { name: "Commodities", vals: v(cc["cls:cm"]), color: "#f472b6" }],
        { lo: yo ? null : -100, hi: yo ? null : 100, refs: [[0, "#555"]] }, function (x) { return isNum(x) ? sg(x, 0) + (yo ? " pts" : "%") : "–"; });
      var mc = ((H.cta_model || {}).curve || []), md = mc.map(function (x) { return x[0]; }), ma = cut(md), mv = mc.map(function (x) { return x[1]; });
      if (yo) mv = mv.map(function (x, i) { var b = i >= 52 ? mv[i - 52] : null; return isNum(x) && isNum(b) ? Math.round((x / b - 1) * 1000) / 10 : null; });
      chart("sf-ch-model", md.slice(ma), [{ name: yo ? "Return over the past year, %" : "Growth of $1", vals: mv.slice(ma), color: "#F0B429" }], { refs: yo ? [[0, "#555"]] : [[1, "#555"]] }, function (x) { return yo ? pc(x) : num(x, 2); });
      var vc = H.vol_control || {}, vd = vc.dates || [], va = cut(vd);
      function vv(arr) { arr = arr || []; return yo ? yoyOf(vd, arr).slice(va) : arr.slice(va); }
      chart("sf-ch-vc", vd.slice(va), [{ name: "Exposure %", vals: vv(vc.exposure), color: "#F0B429" }, { name: "Volatility %", vals: vv(vc.vol), color: "#ef4444" }],
        { lo: yo ? null : 0, refs: yo ? [[0, "#555"]] : [[100, "#555"]] }, function (x) { return isNum(x) ? (yo ? sg(x, 0) + " pts" : num(x, 0) + "%") : "–"; });
      var rp = H.risk_parity || {}, rd = rp.dates || [], ra = cut(rd);
      function rv(arr, k) { arr = arr || []; if (!yo) return arr.slice(ra); var y = yoyOf(rd, arr); return y.slice(ra); }
      chart("sf-ch-rp", rd.slice(ra), [{ name: "Leverage ×", vals: rv(rp.leverage), color: "#F0B429" }],
        { lo: yo ? null : 0, refs: [[yo ? 0 : 1, "#555"]] }, function (x) { return isNum(x) ? (yo ? sg(x, 2) : num(x, 2) + "×") : "–"; });
      chart("sf-ch-rpc", rd.slice(ra), [{ name: "Stock-bond correlation", vals: rv(rp.stock_bond_corr), color: "#38bdf8" }],
        { lo: yo ? null : -1, hi: yo ? null : 1, refs: [[0, "#555"]] }, function (x) { return isNum(x) ? sg(x, 2) : "–"; });
      chart("sf-ch-rpw", rd.slice(ra), [{ name: "Stocks %", vals: rv(rp.stocks), color: "#F0B429" }, { name: "Treasuries %", vals: rv(rp.bonds), color: "#a78bfa" }, { name: "Commodities %", vals: rv(rp.commodities), color: "#f472b6" }],
        { lo: yo ? null : 0, refs: yo ? [[0, "#555"]] : [] }, function (x) { return isNum(x) ? (yo ? sg(x, 0) + " pts" : num(x, 0) + "%") : "–"; });
      var pe = (H.pension || []).filter(function (r) { return r[1] === "q"; }), pd = pe.map(function (r) { return r[0]; }), pa = cut(pd);
      chart("sf-ch-pen", pd.slice(pa), [{ name: "Quarter-end stock flow $bn", vals: pe.map(function (r) { return r[2]; }).slice(pa), bars: true, color: "#16a34a" }], { refs: [[0, "#555"]] }, function (x) { return sbn(x, 0); });
      $("sf-pen-years").innerHTML = penYearsHtml(H);
    }
    function penYearsHtml(H) {
      var by = {};
      (H.pension || []).forEach(function (r) { if (r[1] === "m") { var y = r[0].slice(0, 4); by[y] = (by[y] || 0) + (r[2] || 0); } });
      var ys = Object.keys(by).sort().reverse();
      return "<div class='ct-row'><small>Month-end flows added up by year (estimate)</small>" + ys.map(function (y, i) {
        var prev = by[ys[i + 1]];
        return "<span class='sf-yr' style='background:" + heat(by[y], 300) + "' title='" + esc(isNum(prev) ? "vs year before " + sbn(by[y] - prev, 0) : "") + "'>" + y + " " + sbn(by[y], 0) + "</span>";
      }).join("") + "</div>";
    }
    function drawBuyback() {
      var days = ((D.calendar || {}).buyback || {}).days || [];
      if (!days.length) { $("sf-ch-bb").innerHTML = "<p class='ct-fine'>No buyback calendar today.</p>"; return; }
      chart("sf-ch-bb", days.map(function (x) { return x.date; }), [{ name: "Blackout %", vals: days.map(function (x) { return x.blackout_pct; }), color: "#f472b6" }, { name: "$bn a day buying", vals: days.map(function (x) { return isNum(x.bn_per_day) ? x.bn_per_day * 10 : null; }), color: "#22c55e" }],
        { lo: 0, hi: 100 }, function (x) { return num(x, 1); });
    }
    function drawCal() { seg($("sf-cal-pick"), "Show", [["all", "Everything"], ["opex", "Options expiry"], ["index", "Index changes"], ["pension", "Pension rebalancing"], ["buyback", "Buybacks"]], calKind, "ck"); $("sf-cal").innerHTML = eventsHtml(D, calKind); }
    function drawAll() {
      var L = D.lead || {};
      $("sf-status").innerHTML = "Prices through <b>" + esc(D.as_of) + "</b> (built " + esc((D.generated_at || "").replace("T", " ").slice(0, 16)) + " UTC). " + ((D.cta || {}).markets || []).length + " futures markets, CFTC report of " + esc(D.cot_report || "–") +
        ". <b>Every position and dollar figure here is a model estimate</b> of what rule-based funds hold, from prices and their published rules, not reported holdings.";
      $("sf-lead").innerHTML = leadHtml(D);
      $("sf-classes").innerHTML = classesHtml(D);
      drawBoard();
      $("sf-ladder").innerHTML = ladderHtml(D) + pivotsHtml(D);
      drawHeat();
      $("sf-model-years").innerHTML = modelYearsHtml(D);
      $("sf-cta-check").innerHTML = checkHtml(D, (D.cta || {}).fund_check, "The trend model's weekly returns against real trend ETFs.");
      $("sf-vc-tiles").innerHTML = vcTiles(D);
      $("sf-vc").innerHTML = vcHtml(D);
      $("sf-rp").innerHTML = rpHtml(D);
      $("sf-rp-check").innerHTML = checkHtml(D, D.rp_check, "The risk-parity model's weekly returns against real risk-parity ETFs.");
      drawCal();
      $("sf-pen-tiles").innerHTML = pensionTiles(D);
      $("sf-idx").innerHTML = indexFundsHtml(D);
      $("sf-opt").innerHTML = optionsHtml(D);
      $("sf-bb-top").innerHTML = buybackTopHtml(D);
      drawBuyback();
      $("sf-method").innerHTML = methodHtml(D);
      ["s-lead", "s-cta", "s-ladder", "s-heat", "s-history", "s-vc", "s-rp", "s-cal", "s-buyback", "s-pension", "s-options"].forEach(show);
      drawCharts();
      var host = $("sf-host"); if (host) host.setAttribute("data-sf-ready", "1");
    }
    doc.addEventListener("click", function (ev) {
      var b = ev.target.closest && ev.target.closest("button");
      if (!b || !D) return;
      var ds = b.dataset;
      if (ds.cl) { cls = ds.cl; drawBoard(); }
      else if (ds.hc) { hmCls = ds.hc; drawHeat(); }
      else if (ds.hm) { hmMode = ds.hm; drawHeat(); }
      else if (ds.gm) { gridId = ds.gm; drawHeat(); }
      else if (ds.gv) { gridMode = ds.gv; drawHeat(); }
      else if (ds.sp) { span = ds.sp; drawCharts(); }
      else if (ds.cm) { chMode = ds.cm; drawCharts(); }
      else if (ds.ck) { calKind = ds.ck; drawCal(); }
    });
    doc.addEventListener("click", function (ev) {   // a market row opens that market's history grid
      var tr = ev.target.closest && ev.target.closest("tr[data-mk]");
      if (!tr || !D) return;
      gridId = tr.getAttribute("data-mk"); drawHeat();
      var s = $("s-heat"); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: "smooth", block: "start" });
    });
    get("data/systematic-flows.json").then(function (d) {
      D = d; drawAll();
      return get("data/systematic-flows/history.json").then(function (h) { H = h; drawHeat(); drawCharts(); }).catch(function () { H = null; });
    }).catch(function (e) { $("sf-status").innerHTML = "<span class='down'>The systematic flows document could not be read (" + esc(e.message) + ").</span>"; });
    return { data: function () { return D; }, history: function () { return H; } };
  }

  return { mount: mount, leadHtml: leadHtml, boardHtml: boardHtml, classesHtml: classesHtml, ladderHtml: ladderHtml, nowStripHtml: nowStripHtml, yearsGridHtml: yearsGridHtml,
    vcHtml: vcHtml, rpHtml: rpHtml, eventsHtml: eventsHtml, buybackTopHtml: buybackTopHtml, optionsHtml: optionsHtml, indexFundsHtml: indexFundsHtml, pensionTiles: pensionTiles,
    methodHtml: methodHtml, checkHtml: checkHtml, lineSvg: lineSvg, yoyOf: yoyOf };
});
