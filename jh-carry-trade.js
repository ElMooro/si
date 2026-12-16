/* jh-carry-trade.js - the Carry Trade page (carry-trade.html), drawn from data/carry-trade.json and its weekly history.
 *
 * Khalid, 2026-12-16: "Creat an engine and a page and a heatmap that tracks carry trade world wide and also it should
 * track carry trade fueling liquidity into global markets or unwinding sucking liquidity outnof global markets. Pay
 * close attention to factors that lead to unwind of carry trade".
 *
 * The unwind warning is on top, then the heat map of every pair, the world map, the factors week by week, history
 * since 1995 with the change against a year ago, every past unwind and the warning's tested record. The S&P 500 is
 * first wherever markets are listed; the dollar and the biggest carry currencies are first in every table.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHCarryTrade = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var FUNDER_NAME = { JPY: "yen", CHF: "Swiss franc", EUR: "euro", USD: "US dollar" };
  var STATE_COL = { BUILDING: "#15803d", HOLDING: "#4d7c0f", "UNDER PRESSURE": "#b45309", UNWINDING: "#b91c1c", "NO CARRY": "#3f3f46" };
  var STATE_SAY = { BUILDING: "Building", HOLDING: "Holding", "UNDER PRESSURE": "Under pressure", UNWINDING: "Unwinding", "NO CARRY": "No carry" };
  var LEVEL_SAY = { HIGH: "HIGH: unwind warning on", ELEVATED: "ELEVATED", NORMAL: "NORMAL", LOW: "LOW" };
  var LIQ_SAY = { ADDING: "ADDING liquidity", NEUTRAL: "NEUTRAL", DRAINING: "DRAINING liquidity" };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function num(v, d) { return isNum(v) ? v.toFixed(d == null ? 1 : d) : "–"; }
  function sg(v, d) { return isNum(v) ? (v > 0 ? "+" : "") + v.toFixed(d == null ? 1 : d) : "–"; }
  function pc(v, d) { return isNum(v) ? sg(v, d) + "%" : "–"; }
  function tone(v) { return !isNum(v) ? "dim" : v > 0 ? "up" : v < 0 ? "down" : ""; }
  function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }
  function heat(v, span) {
    if (!isNum(v)) return "#111";
    var t = clamp(v / span, -1, 1), a = Math.abs(t);
    var base = t >= 0 ? [21, 128, 61] : [185, 28, 28], z = [26, 26, 26];
    return "rgb(" + [0, 1, 2].map(function (i) { return Math.round(z[i] + (base[i] - z[i]) * Math.pow(a, 0.8)); }).join(",") + ")";
  }
  function riskHeat(rank) {   // 0 calm (green) .. 100 hot (red)
    if (!isNum(rank)) return "#111";
    return heat((rank - 50) / 50 * -1, 1);
  }
  function horizonWords(t) { var h = (t || {}).horizon_days; return h === 21 ? "a month" : h === 63 ? "three months" : (h || 21) + " trading days"; }
  function stateTag(s) { return s ? "<span class='ct-state' style='color:" + (STATE_COL[s] || "#888") + ";border-color:" + (STATE_COL[s] || "#555") + "'>" + esc(STATE_SAY[s] || s) + "</span>" : "–"; }
  function ccyName(D, c) { var x = (D.currencies || []).filter(function (r) { return r.code === c; })[0]; return x ? x.name : c; }

  /* ------------------------------------------------------------------ top: the unwind warning */
  function alarmHtml(D) {
    var n = D.now, t = D.test || {}, cls = n.level === "HIGH" ? "hi" : n.level === "ELEVATED" ? "el" : "lo";
    var col = n.level === "HIGH" ? "#ef4444" : n.level === "ELEVATED" ? "#f59e0b" : "#22c55e";
    var lcol = n.liquidity_state === "ADDING" ? "#22c55e" : n.liquidity_state === "DRAINING" ? "#ef4444" : "#b8b8b8";
    var top = (D.triggers || []).slice(0, 10);
    var te = t.test || {}, tr = t.train || {};
    var say = n.warning
      ? "<b>The unwind warning is on.</b> The factors that came before past unwinds are as high as they were in the run-up to most of them. "
      : n.level === "ELEVATED" ? "<b>Not a warning yet, but close.</b> Several factors that came before past unwinds are rising. " : "<b>No unwind warning.</b> ";
    say += "In years the rules never saw (" + esc(te.years || "") + "), the odds of a 6% carry fall within " + horizonWords(t) + " were <b>" + num(te.fall_odds_when_on_pct, 0) + "%</b> on warning days against <b>" + num(te.fall_odds_any_day_pct, 0) + "%</b> on any day" +
      (isNum(te.lift) ? " (" + num(te.lift, 1) + "× the usual)" : "") + ". It was on in the month before " + esc(te.caught) + " of " + esc(te.unwinds) + " unwinds (" + num(te.caught_pct, 0) + "%; a warning on as often at random would have been " + num(te.caught_by_chance_pct, 0) + "%), with " + esc(te.false_alarms) + " warnings that came to nothing.";
    var left = "<div><div class='ct-lbl'>Unwind risk gauge · " + esc(n.date) + "</div>" +
      "<div class='ct-big' style='color:" + col + "'>" + num(n.gauge, 0) + " <span style='font-size:15px'>/ 100 · " + esc(LEVEL_SAY[n.level] || n.level) + "</span></div>" +
      "<div class='ct-gbar'><s style='left:" + clamp(n.threshold, 0, 100) + "%' title='warning line'></s><i style='left:" + clamp(n.gauge || 0, 0, 100) + "%'></i></div>" +
      "<div class='ct-gl'><span>0 calm</span><span>warning line " + esc(n.threshold) + "</span><span>100</span></div>" +
      "<div class='ct-say'>A week ago " + num(n.gauge_1w, 0) + ", a month ago " + num(n.gauge_1m, 0) + ", a year ago " + num(n.gauge_1y, 0) + ".</div>" +
      "<div class='ct-lbl' style='margin-top:14px'>Carry liquidity</div>" +
      "<div class='ct-big' style='color:" + lcol + ";font-size:26px'>" + sg(n.liquidity, 0) + " <span style='font-size:14px'>" + esc(LIQ_SAY[n.liquidity_state] || "") + "</span></div>" +
      "<div class='ct-say'>A month ago " + sg(n.liquidity_1m, 0) + ", three months ago " + sg(n.liquidity_3m, 0) + ", a year ago " + sg(n.liquidity_1y, 0) + ". " +
      (n.liquidity_state === "ADDING" ? "Carry positions are growing: borrowed yen and francs are being sold and spent on higher-yielding markets." :
       n.liquidity_state === "DRAINING" ? "Carry positions are shrinking: borrowed money is being bought back and pulled out of higher-yielding markets." :
       "Carry is neither clearly growing nor shrinking.") + "</div>" +
      "<p class='ct-say'>" + say + "</p></div>";
    var rows = top.map(function (x) {
      var r = isNum(x.rank) ? x.rank : null, c = r == null ? "#333" : r >= 80 ? "#ef4444" : r >= 60 ? "#f59e0b" : "#22c55e";
      return "<tr><td class='n'>" + esc(x.name) + (x.weight ? "" : " <span class='dim' title='No weight: it did not raise the odds of an unwind in 1996-2010'>·</span>") + "</td>" +
        "<td style='width:38%'><span class='ct-tb' style='width:" + (r == null ? 0 : Math.max(2, r)) + "%;background:" + c + "'></span></td><td class='ct-rk'>" + (r == null ? "–" : r.toFixed(0)) + "</td></tr>" +
        "<tr><td class='t' colspan='3'>" + esc(x.text) + (isNum(x.rank_1m) ? " · a month ago " + x.rank_1m.toFixed(0) : "") + "</td></tr>";
    }).join("");
    var right = "<div><div class='ct-lbl'>What leads to unwinds, now (0 calm … 100 most extreme of the last five years)</div><table class='ct-trig'>" + rows + "</table></div>";
    return "<div class='ct-alarm " + cls + "'>" + left + right + "</div>";
  }

  function tilesHtml(D) {
    var n = D.now, yb = n.yen_basket || {}, B = {};
    (D.baskets || []).forEach(function (b) { B[b.id] = b; });
    var cot = D.cot_now || {}, j = cot.JPY || {};
    function tile(label, val, cls, sub) { return "<div class='ct-tile'><div class='ct-lbl'>" + esc(label) + "</div><div class='ct-tv " + (cls || "") + "'>" + val + "</div><div class='ct-ts'>" + sub + "</div></div>"; }
    var out = [];
    out.push(tile("Yen-funded carry", pc(yb.r1m_pct), tone(yb.r1m_pct), "1 month · 3 months " + pc(yb.r3m_pct) + " · a year " + pc(yb.r1y_pct) + "<br>holding " + esc((yb.members || []).join(", ")) + " against the yen, rate gap " + num(yb.gap_pct, 2) + " points"));
    ["em", "g10", "franc", "usdjpy"].forEach(function (k) {
      var b = B[k];
      if (b) out.push(tile(b.name, pc(b.r1m_pct), tone(b.r1m_pct), "1 month · 3 months " + pc(b.r3m_pct) + " · a year " + pc(b.r1y_pct) + "<br>carry " + num(b.carry_pct, 2) + " points a year, volatility " + num(b.vol_pct, 1) + "%"));
    });
    if (isNum(j.net_pct)) out.push(tile("Speculators in yen futures", sg(j.net_pct, 1) + "%", j.net_pct < 0 ? "warn" : "", "net " + (j.net < 0 ? "short" : "long") + " " + Math.abs(j.net).toLocaleString("en-US") + " contracts of " + (j.oi || 0).toLocaleString("en-US") + " open (" + esc(j.date) + "). Short yen = carry positions; large shorts have more to buy back."));
    return out.join("");
  }

  /* ------------------------------------------------------------------ heat map of pairs */
  var HEAT_VIEWS = [["carry_pct", "Carry (rate gap)", 8], ["carry_vol", "Carry per unit of risk", 1], ["r1m_pct", "1 month return", 5], ["r3m_pct", "3 months", 8], ["r1y_pct", "1 year", 15], ["dd_pct", "Off 3-month high", 8], ["state", "State", 0]];
  function heatHtml(D, view) {
    var V = HEAT_VIEWS.filter(function (x) { return x[0] === view; })[0] || HEAT_VIEWS[0];
    var by = {}, targets = [];
    (D.pairs || []).forEach(function (p) { by[p.target + "/" + p.funder] = p; if (targets.indexOf(p.target) < 0) targets.push(p.target); });
    var F = D.funders || ["JPY", "CHF", "EUR", "USD"];
    var h = "<table class='ct-t ct-heat'><thead><tr><th class='l'>Hold \\ borrow</th>" + F.map(function (f) { return "<th>" + esc(f) + "<br><span class='dim'>" + esc(FUNDER_NAME[f] || f) + "</span></th>"; }).join("") + "<th class='l'>Spec position</th></tr></thead><tbody>";
    targets.forEach(function (t) {
      var spec = null;
      h += "<tr" + (t === "USD" ? " class='pin'" : "") + "><td class='l'><b>" + esc(t) + "</b> <span class='dim'>" + esc(ccyName(D, t)) + "</span></td>";
      F.forEach(function (f) {
        var p = by[t + "/" + f];
        if (!p) { h += "<td class='c' style='background:#050505;color:#444'>·</td>"; return; }
        if (spec == null && isNum(p.spec_target_pct)) spec = p.spec_target_pct;
        var v = p[V[0]], bg, txt;
        if (V[0] === "state") { bg = STATE_COL[p.state] || "#222"; txt = STATE_SAY[p.state] || "–"; }
        else { bg = heat(V[0] === "dd_pct" ? v : v, V[2]); txt = V[0] === "carry_vol" ? num(v, 2) : sg(v, 1); }
        h += "<td class='c' style='background:" + bg + "' title='" + esc(p.pair + ": carry " + num(p.carry_pct, 2) + " pts, 1m " + pc(p.r1m_pct) + ", 3m " + pc(p.r3m_pct) + ", 1y " + pc(p.r1y_pct) + ", " + (STATE_SAY[p.state] || "")) + "'>" + esc(txt) + "</td>";
      });
      h += "<td class='l " + (isNum(spec) ? (spec > 0 ? "up" : "down") : "dim") + "'>" + (isNum(spec) ? sg(spec, 1) + "% net " + (spec > 0 ? "long" : "short") : "–") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }
  function heatLegend(view) {
    if (view === "state") return Object.keys(STATE_COL).map(function (k) { return "<span><i style='background:" + STATE_COL[k] + "'></i>" + esc(STATE_SAY[k]) + "</span>"; }).join("") +
      "<span class='dim'>Building: making money and calm · Unwinding: down 4% in a month or 8% off its 3-month high</span>";
    var V = HEAT_VIEWS.filter(function (x) { return x[0] === view; })[0];
    return "<span><i class='bar'></i></span><span>" + (view === "carry_vol" ? "−" + V[2] + " … +" + V[2] : "−" + V[2] + " … +" + V[2] + (view === "carry_pct" ? " points" : "%")) + "</span><span class='dim'>Green pays the carry trader; red costs them.</span>";
  }

  /* ------------------------------------------------------------------ the world map */
  function mapModel(D) {
    var byIso = {};
    (D.currencies || []).forEach(function (c) { (c.iso3 || []).forEach(function (iso) { byIso[iso] = c; }); });
    function pair(c, f) { return (D.pairs || []).filter(function (p) { return p.target === c && p.funder === f; })[0] || null; }
    function lay(key, label, f, field, span, title, fmt) {
      return { key: key, label: label, kind: "div", span: span, title: title,
        legend: function (v) { return fmt(v); },
        note: "Each country takes its currency's figure; euro area members share the euro's.",
        value: function (iso) {
          var c = byIso[iso];
          if (!c) return null;
          if (c.code === f) return { v: 0, text: "funder", note: "· the funding currency" };
          var p = pair(c.code, f);
          return p && isNum(p[field]) ? { v: p[field], text: fmt(p[field]), note: "· " + c.code + "/" + f + " · " + (STATE_SAY[p.state] || "") } : null;
        } };
    }
    var layers = [
      lay("cj", "Carry vs yen", "JPY", "carry_pct", 8, "Carry against the yen: rate gap, points a year", function (v) { return sg(v, 1); }),
      lay("cu", "Carry vs dollar", "USD", "carry_pct", 8, "Carry against the US dollar: rate gap, points a year", function (v) { return sg(v, 1); }),
      lay("rj", "1 month vs yen", "JPY", "r1m_pct", 5, "Carry trade return against the yen over a month (%)", function (v) { return pc(v); }),
      lay("ry", "1 year vs yen", "JPY", "r1y_pct", 15, "Carry trade return against the yen over a year (%)", function (v) { return pc(v); }),
      { key: "st", label: "State vs yen", kind: "cat", title: "Where each carry trade against the yen stands",
        cats: [{ k: "BUILDING", label: "Building", t: 1 }, { k: "HOLDING", label: "Holding", t: 0.4 }, { k: "UNDER PRESSURE", label: "Under pressure", t: -0.4 }, { k: "UNWINDING", label: "Unwinding", t: -1 }, { k: "FUND", label: "Funding currency", t: 0, flat: true }],
        value: function (iso) {
          var c = byIso[iso];
          if (!c) return null;
          if (D.funders.indexOf(c.code) >= 0 && c.code !== "USD") return { cat: "FUND" };
          var p = pair(c.code, "JPY");
          return p && p.state ? { cat: p.state === "NO CARRY" ? "UNDER PRESSURE" : p.state } : null;
        } }
    ];
    return {
      key: "carry-trade", title: "Carry trade around the world", noneWord: "not covered",
      source: "FRED H.10 + OECD rates · Yahoo Finance · CFTC",
      layers: layers,
      status: function () { return "Rate gaps and returns for " + Object.keys(byIso).length + " countries' currencies as of " + esc(D.as_of) + "."; },
      countries: function () { return Object.keys(byIso); },
      columns: function () {
        return [
          { k: "ccy", label: "Currency", left: true, get: function (iso) { return byIso[iso].code; } },
          { k: "cj", label: "Carry vs yen", get: function (iso) { var p = pair(byIso[iso].code, "JPY"); return p ? p.carry_pct : null; }, text: function (v) { return sg(v, 2); } },
          { k: "cu", label: "Carry vs dollar", get: function (iso) { var p = pair(byIso[iso].code, "USD"); return p ? p.carry_pct : null; }, text: function (v) { return sg(v, 2); } },
          { k: "rj", label: "1m vs yen", get: function (iso) { var p = pair(byIso[iso].code, "JPY"); return p ? p.r1m_pct : null; }, text: function (v) { return pc(v); } },
          { k: "ry", label: "1y vs yen", get: function (iso) { var p = pair(byIso[iso].code, "JPY"); return p ? p.r1y_pct : null; }, text: function (v) { return pc(v); } }
        ];
      },
      tip: function (iso) {
        var c = byIso[iso]; if (!c) return [];
        var p = pair(c.code, "JPY"), u = pair(c.code, "USD");
        return [["Currency", c.code + " · " + c.name]].concat(p ? [["Carry vs yen", sg(p.carry_pct, 2) + " points"], ["vs yen, 1 month", pc(p.r1m_pct)], ["State", STATE_SAY[p.state] || "–"]] : [])
          .concat(u ? [["Carry vs dollar", sg(u.carry_pct, 2) + " points"]] : []);
      },
      sheet: function (iso) {
        var c = byIso[iso]; if (!c) return "";
        var rows = (D.pairs || []).filter(function (p) { return p.target === c.code || p.funder === c.code; });
        return "<p><b>" + esc(c.name) + "</b> (" + esc(c.code) + ")</p><table class='ct-t'><thead><tr><th class='l'>Pair</th><th>Carry</th><th>1m</th><th>3m</th><th>1y</th><th class='l'>State</th></tr></thead><tbody>" +
          rows.map(function (p) { return "<tr><td class='l'>" + esc(p.pair) + "</td><td>" + sg(p.carry_pct, 2) + "</td><td class='" + tone(p.r1m_pct) + "'>" + pc(p.r1m_pct) + "</td><td class='" + tone(p.r3m_pct) + "'>" + pc(p.r3m_pct) + "</td><td class='" + tone(p.r1y_pct) + "'>" + pc(p.r1y_pct) + "</td><td class='l'>" + stateTag(p.state) + "</td></tr>"; }).join("") + "</tbody></table>";
      },
      boards: function () {
        var j = (D.pairs || []).filter(function (p) { return p.funder === "JPY"; });
        function rowsOf(list, f) { return list.map(function (p) { var iso = (byIso && Object.keys(byIso).filter(function (k) { return byIso[k].code === p.target; })[0]) || null; return { iso: iso, name: p.target + " · " + p.name, text: f(p), sub: STATE_SAY[p.state] || "", tone: isNum(p.r1m_pct) ? (p.r1m_pct >= 0 ? 1 : -1) : 0 }; }).filter(function (r) { return r.iso; }); }
        return [
          { title: "Highest carry vs yen", sub: "rate gap", rows: rowsOf(j.slice().sort(function (a, b) { return (b.carry_pct || -99) - (a.carry_pct || -99); }).slice(0, 10), function (p) { return sg(p.carry_pct, 2); }) },
          { title: "Unwinding hardest", sub: "1 month vs yen", rows: rowsOf(j.slice().sort(function (a, b) { return (a.r1m_pct || 0) - (b.r1m_pct || 0); }).slice(0, 10), function (p) { return pc(p.r1m_pct); }) }
        ];
      }
    };
  }

  /* ------------------------------------------------------------------ factor strip */
  function stripHtml(D) {
    var S = D.strip || {}, dates = S.dates || [], defs = D.trigger_defs || [];
    var h = "<table class='ct-t ct-strip'><thead><tr><th class='l'>Factor</th>" + dates.map(function (d, i) { return "<th>" + (i % 4 === 0 || i === dates.length - 1 ? esc(d.slice(5)) : "") + "</th>"; }).join("") + "<th>Now</th></tr></thead><tbody>";
    h += "<tr class='pin'><td class='l'><b>Unwind gauge</b></td>" + (S.gauge || []).map(function (v, i) { return "<td class='c' style='background:" + riskHeat(v) + "' title='" + esc(dates[i] + ": " + num(v, 0)) + "'></td>"; }).join("") + "<td><b>" + num((S.gauge || []).slice(-1)[0], 0) + "</b></td></tr>";
    defs.forEach(function (d) {
      var row = (S.rows || {})[d.id] || [];
      h += "<tr><td class='l'>" + esc(d.name) + "</td>" + row.map(function (v, i) { return "<td class='c' style='background:" + riskHeat(v) + "' title='" + esc(dates[i] + ": " + num(v, 0)) + "'></td>"; }).join("") + "<td>" + num(row.slice(-1)[0], 0) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  /* ------------------------------------------------------------------ line charts */
  function lineSvg(dates, vals, opt) {
    var W = opt.w || 640, Hh = opt.h || 220, L = 44, R = 10, T = 10, Bm = 22, n = dates.length;
    var xs = [], ys = [], lo = Infinity, hi = -Infinity;
    for (var i = 0; i < n; i++) if (isNum(vals[i])) { lo = Math.min(lo, vals[i]); hi = Math.max(hi, vals[i]); }
    if (!isFinite(lo)) return "<p class='ct-fine'>No history.</p>";
    if (opt.lo != null) lo = Math.min(lo, opt.lo);
    if (opt.hi != null) hi = Math.max(hi, opt.hi);
    if (hi === lo) hi = lo + 1;
    var pad = (hi - lo) * 0.05; lo -= pad; hi += pad;
    var log = opt.log && lo > 0;
    function Y(v) { var a = log ? Math.log(v) : v, l = log ? Math.log(lo) : lo, h2 = log ? Math.log(hi) : hi; return T + (Hh - T - Bm) * (1 - (a - l) / (h2 - l)); }
    function X(i) { return L + (W - L - R) * (n <= 1 ? 0 : i / (n - 1)); }
    var s = "<svg class='ct-svg' viewBox='0 0 " + W + " " + Hh + "' data-n='" + n + "'>";
    (opt.bands || []).forEach(function (b) {
      var a = dates.indexOf(b[0]), z = dates.indexOf(b[1]);
      if (a < 0) a = bisect(dates, b[0]); if (z < 0) z = bisect(dates, b[1]);
      if (z >= 0 && a <= n - 1 && z > 0) s += "<rect x='" + X(Math.max(0, a)).toFixed(1) + "' y='" + T + "' width='" + Math.max(1.5, X(Math.min(n - 1, z)) - X(Math.max(0, a))).toFixed(1) + "' height='" + (Hh - T - Bm) + "' fill='#ffffff' opacity='0.08'/>";
    });
    for (var g = 0; g <= 4; g++) {
      var v = lo + (hi - lo) * g / 4, y = Y(log ? Math.exp(Math.log(lo) + (Math.log(hi) - Math.log(lo)) * g / 4) : v);
      var lab = log ? Math.exp(Math.log(lo) + (Math.log(hi) - Math.log(lo)) * g / 4) : v;
      s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + y.toFixed(1) + "' y2='" + y.toFixed(1) + "' stroke='#1f1f1f'/><text class='ct-ax' x='" + (L - 4) + "' y='" + (y + 3).toFixed(1) + "' text-anchor='end'>" + lab.toFixed(Math.abs(hi - lo) < 5 ? 1 : 0) + "</text>";
    }
    (opt.refs || []).forEach(function (r) { if (r[0] > lo && r[0] < hi) s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(r[0]).toFixed(1) + "' y2='" + Y(r[0]).toFixed(1) + "' stroke='" + r[1] + "' stroke-dasharray='4 3'/>"; });
    var lastYear = null;
    for (i = 0; i < n; i++) {
      var yr = dates[i].slice(0, 4);
      if (yr !== lastYear && (+yr % (n > 600 ? 5 : n > 250 ? 2 : 1) === 0)) { s += "<text class='ct-ax' x='" + X(i).toFixed(1) + "' y='" + (Hh - 6) + "' text-anchor='middle'>" + yr + "</text>"; }
      lastYear = yr;
    }
    var d = "", pen = false;
    for (i = 0; i < n; i++) {
      if (!isNum(vals[i])) { pen = false; continue; }
      d += (pen ? "L" : "M") + X(i).toFixed(1) + " " + Y(vals[i]).toFixed(1); pen = true;
    }
    s += "<path d='" + d + "' fill='none' stroke='" + (opt.color || "#F0B429") + "' stroke-width='1.4'/>";
    s += "<line class='ct-cross' x1='0' x2='0' y1='" + T + "' y2='" + (Hh - Bm) + "' stroke='#666' visibility='hidden'/>";
    return s + "</svg>";
  }
  function bisect(a, x) { var lo = 0, hi = a.length; while (lo < hi) { var m = (lo + hi) >> 1; if (a[m] < x) lo = m + 1; else hi = m; } return lo; }

  function yearsHtml(D, id) {
    var b = (D.baskets || []).filter(function (x) { return x.id === id; })[0];
    if (!b) return "";
    var M = b.months || {}, years = Object.keys(M).sort().reverse(), mon = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    var h = "<table class='ct-t ct-heat'><thead><tr><th class='l'>Year</th>" + mon.map(function (m) { return "<th>" + m + "</th>"; }).join("") + "<th>Year</th><th>vs year before</th></tr></thead><tbody>";
    var tot = {};
    years.forEach(function (y) { var p = 1, any = false; (M[y] || []).forEach(function (v) { if (isNum(v)) { p *= 1 + v / 100; any = true; } }); tot[y] = any ? (p - 1) * 100 : null; });
    years.forEach(function (y) {
      var prev = tot[String(+y - 1)];
      h += "<tr><td class='l'><b>" + esc(y) + "</b></td>" + (M[y] || []).map(function (v) { return "<td class='c' style='background:" + heat(v, 6) + "'>" + (isNum(v) ? sg(v, 1) : "") + "</td>"; }).join("") +
        "<td class='c' style='background:" + heat(tot[y], 20) + "'>" + pc(tot[y], 1) + "</td><td class='" + tone(isNum(tot[y]) && isNum(prev) ? tot[y] - prev : null) + "'>" + (isNum(tot[y]) && isNum(prev) ? sg(tot[y] - prev, 1) + " pts" : "–") + "</td></tr>";
    });
    return h + "</tbody></table><p class='ct-fine'>" + esc(b.desc) + ". Now holding " + esc((b.longs || []).join(", ")) + " against " + esc((b.shorts || []).join(", ")) + ".</p>";
  }

  function regionsHtml(D, f) {
    var rows = (D.regions || []).filter(function (r) { return r.funder === f; });
    return "<table class='ct-t'><thead><tr><th class='l'>Region</th><th>Currencies</th><th>Carry</th><th>Carry / risk</th><th>1 month</th><th>3 months</th><th>1 year</th><th class='l'>Mostly</th><th class='l'>States</th></tr></thead><tbody>" +
      rows.map(function (r) {
        return "<tr" + (r.region === "usd" ? " class='pin'" : "") + "><td class='l'><b>" + esc(r.label) + "</b></td><td>" + r.n + "</td><td>" + sg(r.carry_pct, 2) + "</td><td>" + num(r.carry_vol, 2) + "</td><td class='" + tone(r.r1m_pct) + "'>" + pc(r.r1m_pct) + "</td><td class='" + tone(r.r3m_pct) + "'>" + pc(r.r3m_pct) + "</td><td class='" + tone(r.r1y_pct) + "'>" + pc(r.r1y_pct) + "</td><td class='l'>" + stateTag(r.state) + "</td><td class='l dim'>" +
          Object.keys(r.states || {}).map(function (k) { return esc((STATE_SAY[k] || k) + " " + r.states[k]); }).join(", ") + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function pairsHtml(D, f) {
    var rows = (D.pairs || []).filter(function (p) { return p.funder === f; });
    return "<table class='ct-t'><thead><tr><th class='l'>Pair</th><th class='l'>Currency held</th><th>Carry</th><th>Risk (vol)</th><th>Carry / risk</th><th>vs its 5 years</th><th>1 month</th><th>3 months</th><th>1 year</th><th>Off high</th><th class='l'>State</th><th>Spec held</th><th>Spec funder</th><th class='l'>Last 24 months</th></tr></thead><tbody>" +
      rows.map(function (p) {
        var spark = (p.months || []).map(function (v) { return "<i style='display:inline-block;width:5px;height:12px;margin-right:1px;background:" + heat(v, 4) + "' title='" + esc(pc(v)) + "'></i>"; }).join("");
        return "<tr" + (p.target === "USD" ? " class='pin'" : "") + "><td class='l'><b>" + esc(p.pair) + "</b></td><td class='l dim'>" + esc(p.name) + "</td><td>" + sg(p.carry_pct, 2) + "</td><td>" + num(p.vol_pct, 1) + "%</td><td>" + num(p.carry_vol, 2) + "</td><td>" + (isNum(p.carry_vol_rank) ? p.carry_vol_rank.toFixed(0) : "–") + "</td>" +
          "<td class='" + tone(p.r1m_pct) + "'>" + pc(p.r1m_pct) + "</td><td class='" + tone(p.r3m_pct) + "'>" + pc(p.r3m_pct) + "</td><td class='" + tone(p.r1y_pct) + "'>" + pc(p.r1y_pct) + "</td><td class='" + tone(p.dd_pct) + "'>" + pc(p.dd_pct) + "</td><td class='l'>" + stateTag(p.state) + "</td>" +
          "<td>" + (isNum(p.spec_target_pct) ? sg(p.spec_target_pct, 1) + "%" : "–") + "</td><td>" + (isNum(p.spec_funder_pct) ? sg(p.spec_funder_pct, 1) + "%" : "–") + "</td><td class='l'>" + spark + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function episodesHtml(D) {
    var E = (D.episodes || []).slice().reverse();
    return "<table class='ct-t'><thead><tr><th class='l'>High before</th><th class='l'>What happened</th><th>Fell 6% by</th><th>Low</th><th>Loss</th><th>Days to low</th><th>Gauge before</th><th class='l'>Warned?</th></tr></thead><tbody>" +
      E.map(function (e) {
        return "<tr><td class='l'><b>" + esc(e.peak) + "</b></td><td class='l'>" + esc(e.name || "") + "</td><td>" + esc(e.cross) + "</td><td>" + esc(e.trough) + "</td><td class='down'>" + pc(e.loss_pct) + "</td><td>" + esc(e.days_to_trough) + "</td><td>" + num(e.gauge_max_before, 0) + "</td><td class='l " + (e.warned ? "up" : "dim") + "'>" +
          (e.warned ? "yes, from " + esc(e.warned_on) + " (" + esc(e.warned_days_before_drop) + " trading days before the 6% fall)" : "no") + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function recordHtml(D) {
    var t = D.test || {};
    function card(lbl, e) {
      if (!e) return "";
      return "<div class='ct-tile'><div class='ct-lbl'>" + esc(lbl) + " · " + esc(e.years || "") + "</div><div class='ct-tv'>" + esc(e.caught) + " of " + esc(e.unwinds) + " <span style='font-size:13px'>unwinds warned (" + num(e.caught_pct, 0) + "%, chance " + num(e.caught_by_chance_pct, 0) + "%)</span></div><div class='ct-ts'>" +
        "Odds of a 6% fall within " + horizonWords(t) + ": <b>" + num(e.fall_odds_when_on_pct, 0) + "%</b> on warning days vs " + num(e.fall_odds_any_day_pct, 0) + "% on any day (" + num(e.lift, 2) + "×).<br>" +
        esc(e.warnings) + " warnings, " + esc(e.warnings_followed) + " followed by an unwind, " + esc(e.false_alarms) + " false alarms. Warning on " + num(e.on_share_pct, 0) + "% of days. Median warning " + esc(e.median_lead_days == null ? "–" : e.median_lead_days) + " trading days before the 6% line was crossed." +
        (e.missed_list && e.missed_list.length ? "<br><span class='dim'>Missed: " + esc(e.missed_list.join(", ")) + "</span>" : "") + "</div></div>";
    }
    return card("Set on (in sample)", t.train) + card("Checked on (out of sample)", t.test);
  }
  function liftsHtml(D) {
    return "<table class='ct-t'><thead><tr><th class='l'>Factor</th><th>Weight</th><th>Odds of a 6% fall within a month when in its top 20%, 1996-2010</th><th>× usual</th><th>Odds when in its top 20%, 2011 on</th><th>× usual</th><th class='l'>Kind</th></tr></thead><tbody>" +
      (D.triggers || []).slice().sort(function (a, b) { return (b.weight || 0) - (a.weight || 0); }).map(function (x) {
        var a = x.train || {}, b = x.test || {};
        return "<tr><td class='l'>" + esc(x.name) + "</td><td>" + (x.weight ? (100 * x.weight).toFixed(0) + "%" : "0") + "</td><td>" + num(a.fall_odds_pct, 0) + "%</td><td class='" + tone((a.lift || 1) - 1) + "'>" + num(a.lift, 2) + "</td><td>" + num(b.fall_odds_pct, 0) + "%</td><td class='" + tone((b.lift || 1) - 1) + "'>" + num(b.lift, 2) + "</td><td class='l dim'>" + esc(x.family) + "</td></tr>";
      }).join("") + "</tbody></table><p class='ct-fine'>" + esc(((D.triggers || [])[0] || {}).means ? "" : "") + "Usual odds: " + num((D.test.train || {}).base, 0) + "% (1996-2010), " + num((D.test.test || {}).base, 0) + "% (2011 on). A factor gets weight only if it raised the odds in 1996-2010.</p>";
  }

  function marketsHtml(D) {
    var M = D.market_test || [];
    function cell(x) { return x && x.n ? "<td class='" + tone(x.avg_pct) + "'>" + pc(x.avg_pct) + " <span class='dim'>" + num(x.up_pct, 0) + "% up</span></td>" : "<td class='dim'>–</td>"; }
    return "<table class='ct-t'><thead><tr><th class='l'>Market</th><th>Liquidity ADDING<br>1m · 3m</th><th></th><th>DRAINING<br>1m · 3m</th><th></th><th>All days<br>1m · 3m</th><th></th><th>Warning on<br>1m · 3m</th><th></th><th>Warning off<br>1m · 3m</th><th></th></tr></thead><tbody>" +
      M.map(function (m, i) {
        var s = m.by_state || {}, w = m.warning || {};
        function two(o) { return cell((o || {})["21"]) + cell((o || {})["63"]); }
        return "<tr" + (i === 0 ? " class='pin'" : "") + "><td class='l'><b>" + esc(m.market) + "</b></td>" + two(s.ADDING) + two(s.DRAINING) + two(s.ALL) + two(w.on) + two(w.off) + "</tr>";
      }).join("") + "</tbody></table>";
  }

  function rulesHtml(D) {
    var m = D.method || {}, src = D.sources || {}, out = "<ul class='ct-rules'>";
    ["carry", "unwind", "gauge", "liquidity", "note"].forEach(function (k) { if (m[k]) out += "<li>" + esc(m[k]) + "</li>"; });
    out += "<li><b>The factors</b>: " + (D.trigger_defs || []).map(function (t) { return "<b>" + esc(t.name) + "</b>: " + esc(t.means); }).join(" ") + "</li></ul>";
    var fx = src.fx || {}, r = src.rates || {};
    out += "<p class='ct-fine'><b>Sources</b> (free): exchange rates " + Object.keys(fx).map(function (k) { return esc(k) + " " + esc((fx[k] || {}).first) + "–" + esc((fx[k] || {}).last); }).join(", ") +
      ". Short rates (OECD via FRED): " + Object.keys(r).map(function (k) { return esc(k) + " " + esc(((r[k] || {}).first || "").slice(0, 7)); }).join(", ") +
      ". Futures positioning: CFTC Commitments of Traders (large speculators). Stress: VIX, Moody's Baa spread, US 2-year (FRED); Japan 2-year JGB (Ministry of Finance).</p>";
    out += "<p class='ct-fine'><b>Paid data that would add to this (not bought):</b></p><ul class='ct-rules'>" + (D.paid_not_used || []).map(function (p) { return "<li><b>" + esc(p.name) + "</b> — " + esc(p.who) + ", " + esc(p.price) + ". " + esc(p.why) + "</li>"; }).join("") + "</ul>";
    return out;
  }

  /* ------------------------------------------------------------------ mount */
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var D = null, H = null, heatView = "carry_pct", fPairs = "JPY", fReg = "JPY", yearsId = "yen", span = "all";
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function seg(el, label, items, cur, attr) {
      el.innerHTML = "<small>" + esc(label) + "</small>" + items.map(function (x) { return "<button type='button' class='ct-btn' data-" + attr + "='" + esc(x[0]) + "' aria-pressed='" + (x[0] === cur) + "'>" + esc(x[1]) + "</button>"; }).join("");
    }
    function show(id) { var s = $(id); if (s) s.hidden = false; }
    function drawHeat() {
      seg($("ct-heat-pick"), "Colour by", HEAT_VIEWS.map(function (x) { return [x[0], x[1]]; }), heatView, "hv");
      $("ct-heat").innerHTML = heatHtml(D, heatView);
      $("ct-heat-legend").innerHTML = heatLegend(heatView);
    }
    var FUND = [["JPY", "Yen"], ["CHF", "Swiss franc"], ["EUR", "Euro"], ["USD", "US dollar"]];
    function drawPairs() { seg($("ct-pairs-pick"), "Borrowed in", FUND, fPairs, "pf"); $("ct-pairs").innerHTML = pairsHtml(D, fPairs); }
    function drawRegions() { $("ct-regions").innerHTML = "<div class='ct-row' style='padding:8px 8px 0' id='ct-reg-pick'></div>" + regionsHtml(D, fReg); seg($("ct-reg-pick"), "Borrowed in", FUND, fReg, "rf"); }
    function drawYears() { seg($("ct-years-pick"), "Basket", (D.baskets || []).map(function (b) { return [b.id, b.name]; }), yearsId, "yb"); $("ct-years").innerHTML = yearsHtml(D, yearsId); }
    function drawHistory() {
      if (!H) { ["yen", "gauge", "liq", "yoy"].forEach(function (k) { $("ct-ch-" + k).innerHTML = "<p class='ct-fine'>Reading the history…</p>"; }); return; }
      seg($("ct-span"), "Show", [["5", "5 years"], ["10", "10 years"], ["all", "Since 1995"]], span, "sp");
      var dates = H.dates || [], cols = H.cols || {}, a = 0;
      if (span !== "all") { var cut = (+dates[dates.length - 1].slice(0, 4) - +span) + dates[dates.length - 1].slice(4); a = bisect(dates, cut); }
      var d = dates.slice(a), bands = (D.episodes || []).map(function (e) { return [e.peak, e.trough]; });
      function sl(k) { return (cols[k] || []).slice(a); }
      var thr = D.now.threshold;
      var specs = {
        yen: [sl("yen"), { color: "#F0B429", log: true, bands: bands }],
        gauge: [sl("gauge"), { color: "#ef4444", lo: 0, hi: 100, refs: [[thr, "#fca5a5"]], bands: bands }],
        liq: [sl("liq"), { color: "#38bdf8", lo: -100, hi: 100, refs: [[20, "#22c55e"], [-20, "#ef4444"], [0, "#555"]], bands: bands }],
        yoy: [sl("yen_yoy"), { color: "#a3e635", refs: [[0, "#555"]], bands: bands }]
      };
      Object.keys(specs).forEach(function (k) {
        var el = $("ct-ch-" + k);
        el.innerHTML = lineSvg(d, specs[k][0], specs[k][1]);
        var svg = el.querySelector("svg"), tip = doc.querySelector("[data-tip='" + k + "']"), vals = specs[k][0];
        if (!svg) return;
        function at(ev) {
          var r = svg.getBoundingClientRect(), x = (ev.touches ? ev.touches[0].clientX : ev.clientX) - r.left, W = 640, L = 44, R = 10;
          var i = Math.round(((x / r.width) * W - L) / (W - L - R) * (d.length - 1));
          i = clamp(i, 0, d.length - 1);
          var ln = svg.querySelector(".ct-cross"), px = L + (W - L - R) * i / Math.max(1, d.length - 1);
          ln.setAttribute("x1", px); ln.setAttribute("x2", px); ln.setAttribute("visibility", "visible");
          var ep = (D.episodes || []).filter(function (e) { return d[i] >= e.peak && d[i] <= e.trough; })[0];
          tip.innerHTML = "<b>" + esc(d[i]) + "</b> " + (k === "yen" ? num(vals[i], 1) : k === "yoy" ? pc(vals[i]) : sg(vals[i], 0)) + (ep ? " · <span class='down'>" + esc(ep.name || "unwind") + "</span>" : "");
        }
        svg.addEventListener("mousemove", at); svg.addEventListener("touchmove", at, { passive: true });
      });
    }
    function drawAll() {
      var n = D.now;
      $("ct-status").innerHTML = "Read <b>" + esc(n.date) + "</b> (" + esc((D.generated_at || "").replace("T", " ").slice(0, 16)) + " UTC). Unwind gauge <b>" + num(n.gauge, 0) + "</b> (" + esc(LEVEL_SAY[n.level] || n.level) + "), carry liquidity <b>" + sg(n.liquidity, 0) + "</b> (" + esc(LIQ_SAY[n.liquidity_state] || "") + "). " +
        (D.pairs || []).length + " pairs, " + ((D.episodes || []).length) + " unwinds since 1996.";
      $("ct-alarm").innerHTML = alarmHtml(D);
      $("ct-tiles").innerHTML = tilesHtml(D);
      drawHeat();
      $("ct-strip").innerHTML = stripHtml(D);
      drawYears(); drawRegions(); drawPairs();
      $("ct-episodes").innerHTML = episodesHtml(D);
      $("ct-record").innerHTML = recordHtml(D);
      $("ct-lifts").innerHTML = liftsHtml(D);
      $("ct-markets").innerHTML = marketsHtml(D);
      $("ct-rules").innerHTML = rulesHtml(D);
      ["s-unwind", "s-glance", "s-heat", "s-map", "s-triggers", "s-history", "s-years", "s-regions", "s-pairs", "s-episodes", "s-record", "s-markets"].forEach(show);
      drawHistory();
      if (win.JHWorldMap && $("ct-map") && !$("ct-map").getAttribute("data-jwm-key")) { try { win.JHWorldMap.mount($("ct-map"), mapModel(D)); } catch (e) { $("ct-map").innerHTML = "<p class='ct-fine'>The map could not be drawn: " + esc(e.message) + "</p>"; } }
    }
    doc.addEventListener("click", function (ev) {
      var b = ev.target.closest && ev.target.closest("button");
      if (!b || !D) return;
      if (b.dataset.hv) { heatView = b.dataset.hv; drawHeat(); }
      else if (b.dataset.pf) { fPairs = b.dataset.pf; drawPairs(); }
      else if (b.dataset.rf) { fReg = b.dataset.rf; drawRegions(); }
      else if (b.dataset.yb) { yearsId = b.dataset.yb; drawYears(); }
      else if (b.dataset.sp) { span = b.dataset.sp; drawHistory(); }
    });
    get("data/carry-trade.json").then(function (d) {
      D = d; drawAll();
      return get("data/carry-trade/history.json").then(function (h) { H = h; drawHistory(); }).catch(function () { H = null; });
    }).catch(function (e) { $("ct-status").innerHTML = "<span class='down'>The carry trade document could not be read (" + esc(e.message) + ").</span>"; });
    return { data: function () { return D; } };
  }

  return { mount: mount, heatHtml: heatHtml, alarmHtml: alarmHtml, pairsHtml: pairsHtml, regionsHtml: regionsHtml, episodesHtml: episodesHtml, yearsHtml: yearsHtml, stripHtml: stripHtml, marketsHtml: marketsHtml, mapModel: mapModel, lineSvg: lineSvg };
});
