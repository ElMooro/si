/* jh-liquidity-visuals.js - visuals at the top of liquidity.html (Khalid, 2026-12-16: "This one too needs improvement and
   you need to implement visuals for easy data processing and analysis").   jh-reskin-skip

   Reads data/liquidity-history.json (engine justhodl-liquidity-history, daily): US net liquidity (Fed balance sheet less
   the Treasury's account less the Fed's overnight reverse repo) week by week since December 2002, its legs, bank
   reserves, the monetary base from 1996, Fed + ECB + BoJ in dollars, the dollar, repo pressure, dealers' Treasury fails
   since 1990, the S&P 500 and Bitcoin, and plain counts of what stocks did after weeks like this one.

   Draws, into <section id="liquidity-visuals">:
     1. the read: rising / draining / flat, the changes and what the S&P 500 and Bitcoin did after weeks like this
     2. a heat map of every driver over 1, 4, 13, 26 and 52 weeks, each ranked against its own record
     3. net liquidity (or any leg) beside the S&P 500 and Bitcoin, as values, yearly % change or 13-week % change,
        back to 1996 through the monetary base
     4. where the Fed's balance sheet sits (net liquidity + Treasury account + reverse repo), and bank reserves
     5. correlation by lead and lag, and forward returns by liquidity third
     6. the Fed, ECB and BoJ in dollars; the dollar and repo pressure
     7. dealers' Treasury fails since 1990
   ECharts is already on the page. Each chart carries its own Value / YoY % / 13w switch, so the site-wide switch is
   told to leave these charts alone (el.__jhcm). Real data only: where the document is missing nothing is drawn. */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.JHLiqVisuals = api;
}(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var VERSION = "1.0.1";
  var DOC = "/data/liquidity-history.json";
  var GREEN = "#39ff14", RED = "#ff1744", AMBER = "#ffb300", BLUE = "#4fc3f7", PURPLE = "#b388ff", GREY = "#8a94a6", WHITE = "#e6edf3";
  var LEGS = [
    { key: "net", label: "Net liquidity", color: GREEN },
    { key: "walcl", label: "Fed balance sheet", color: BLUE },
    { key: "tga", label: "Treasury account", color: AMBER },
    { key: "rrp", label: "Reverse repo", color: PURPLE },
    { key: "reserves", label: "Bank reserves", color: "#00e5ff" },
    { key: "global_usd", label: "Fed + ECB + BoJ ($)", color: "#ff80ab" },
    { key: "m2", label: "M2", color: "#ffd740" }
  ];
  var RANGES = [["1Y", 1], ["2Y", 2], ["5Y", 5], ["10Y", 10], ["All", 0]];

  // ---------- numbers ----------
  function num(v) { return typeof v === "number" && isFinite(v); }
  function comma(v, d) {
    if (!num(v)) return "n/a";
    var s = Math.abs(v).toFixed(d == null ? 0 : d), p = s.split(".");
    p[0] = p[0].replace(/\B(?=(\d{3})+(?!\d))/g, ",");
    return (v < 0 ? "-" : "") + p.join(".");
  }
  function bn(v, signed) {
    if (!num(v)) return "n/a";
    var a = Math.abs(v), s = a >= 1000 ? "$" + comma(a / 1000, 2) + "T" : "$" + comma(a, a < 10 ? 2 : 0) + "bn";
    return (v < 0 ? "-" : signed && v > 0 ? "+" : "") + s;
  }
  function pc(v, d, signed) {
    if (!num(v)) return "n/a";
    return (signed !== false && v > 0 ? "+" : "") + v.toFixed(d == null ? 1 : d) + "%";
  }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function longDate(iso) {
    if (!iso) return "";
    var m = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"], p = String(iso).split("-");
    return m[(+p[1] || 1) - 1] + " " + (p[2] ? +p[2] + ", " : "") + p[0];
  }

  // change over k steps: "pct" (%) or "diff"
  function change(vals, k, mode) {
    var out = [];
    for (var i = 0; i < vals.length; i++) {
      var a = vals[i], b = i >= k ? vals[i - k] : null;
      if (!num(a) || !num(b)) { out.push(null); continue; }
      if (mode === "diff") out.push(a - b);
      else out.push(b === 0 ? null : (a / b - 1) * 100);
    }
    return out;
  }

  // the series a chart draws for one leg, in one view; weekly from 2002, monthly before (monetary base / reserves proxy)
  function legSeries(doc, key, view) {
    var W = doc.weekly, out = [];
    var k = view === "yoy" ? 52 : 13;
    var vals = W[key] || [];
    var ser = view === "value" ? vals : change(vals, k, "pct");
    for (var i = 0; i < W.weeks.length; i++) if (num(ser[i])) out.push([W.weeks[i], round(ser[i], view === "value" ? 1 : 2)]);
    return out;
  }
  function longSeries(doc, key, view) {
    // monthly monetary base (or reserves) before the weekly record starts
    var L = doc.long || {}, vals = L[key] || [], months = L.months || [], out = [];
    var ser = view === "value" ? vals : change(vals, view === "yoy" ? 12 : 3, "pct");
    for (var i = 0; i < months.length; i++) {
      var d = months[i] + "-01";
      if (num(ser[i])) out.push([d, round(ser[i], 2)]);
    }
    return out;
  }
  function round(v, d) { var f = Math.pow(10, d); return Math.round(v * f) / f; }

  // ---------- the read ----------
  function readModel(doc) {
    var n = doc.now || {}, st = (doc.studies || {}).spx || {}, b = (doc.studies || {}).btc || {}, s3 = (doc.studies || {}).spx_since_2003 || {};
    var g = n.group || "flat";
    var tone = g === "rising" ? GREEN : g === "draining" ? RED : AMBER;
    var drivers = (doc.heat || []).filter(function (r) { return r.key !== "net"; });
    var adding = [], draining = [];
    drivers.forEach(function (r) {
      var c = r.cells && (r.cells["13w"] || r.cells["4w"]);
      if (!c || !num(c.adds)) return;
      if (c.adds >= 67) adding.push(r.label); else if (c.adds <= 33) draining.push(r.label);
    });
    var after = n.spx_after && n.spx_after.fwd_13w, all = n.spx_all && n.spx_all.fwd_13w;
    var bAfter = n.btc_after && n.btc_after.fwd_13w;
    var rising = st.groups && st.groups.rising && st.groups.rising.fwd_13w, drain = st.groups && st.groups.draining && st.groups.draining.fwd_13w;
    var lines = [];
    var verb = g === "rising" ? "is rising" : g === "draining" ? "is draining" : "is flat";
    lines.push("US net liquidity " + verb + ": " + bn(n.chg_13w_bn, true) + " (" + pc(n.chg_13w_pct, 2) + ") over 13 weeks, " + bn(n.chg_4w_bn, true) + " over 4 weeks, " + pc(n.yoy_pct, 1) + " on the year." +
      (n.turning === "up" ? " The last 4 weeks turned up against a falling 13-week trend." : n.turning === "down" ? " The last 4 weeks turned down against a rising 13-week trend." : ""));
    if (after && all) lines.push("In weeks like this since " + (st.from || "2013").slice(0, 4) + ", the S&P 500 rose " + pc(after.mean_pct, 1, false) + " on average over the next 13 weeks and was higher " + Math.round(after.up_pct) + "% of the time (all weeks: " + pc(all.mean_pct, 1, false) + ", " + Math.round(all.up_pct) + "%).");
    if (rising && drain) lines.push("When liquidity was rising it rose " + pc(rising.mean_pct, 1, false) + " (" + Math.round(rising.up_pct) + "% up); when it was draining, " + pc(drain.mean_pct, 1, false) + " (" + Math.round(drain.up_pct) + "% up).");
    if (bAfter) lines.push("Bitcoin after weeks like this: " + pc(bAfter.mean_pct, 1) + " on average over 13 weeks (median " + pc(bAfter.median_pct, 1) + "), higher " + Math.round(bAfter.up_pct) + "% of the time.");
    return { n: n, tone: tone, word: n.word || "FLAT", lines: lines, adding: adding, draining: draining, st: st, s3: s3, b: b };
  }

  function rankWord(r) {
    if (!num(r)) return "";
    if (r >= 90) return "top 10% of weeks";
    if (r >= 67) return "upper third";
    if (r <= 10) return "bottom 10% of weeks";
    if (r <= 33) return "lower third";
    return "middle third";
  }

  function readHTML(doc) {
    var M = readModel(doc), n = M.n;
    var fromHigh = num(n.net_bn) && num(n.high_bn) ? (n.net_bn / n.high_bn - 1) * 100 : null;
    var tiles = [
      ["Net liquidity", bn(n.net_bn), "week of " + longDate(n.as_of)],
      ["4-week change", bn(n.chg_4w_bn, true), rankWord(n.chg_4w_rank)],
      ["13-week change", bn(n.chg_13w_bn, true), pc(n.chg_13w_pct, 2) + ", " + rankWord(n.chg_13w_rank)],
      ["Year on year", pc(n.yoy_pct, 1), "vs the same week last year"],
      ["From the high", pc(fromHigh, 1), bn(n.high_bn) + " on " + longDate(n.high_date)],
      ["Drivers adding", num(n.breadth_adds) ? Math.round(n.breadth_adds) + " / 100" : "n/a", num(n.breadth_adds) ? (n.breadth_adds >= 55 ? "most drivers add liquidity" : n.breadth_adds <= 45 ? "most drivers drain it" : "drivers split") : ""]
    ];
    var h = '<div class="lqv-read" style="border-left:4px solid ' + M.tone + '">';
    h += '<div class="lqv-word" style="color:' + M.tone + '">' + esc(M.word) + '</div>';
    h += '<div class="lqv-lines">' + M.lines.map(function (l) { return "<p>" + esc(l) + "</p>"; }).join("") + "</div></div>";
    h += '<div class="lqv-tiles">' + tiles.map(function (t, i) {
      var col = i === 0 ? M.tone : /^-/.test(t[1]) ? RED : /^\+/.test(t[1]) ? GREEN : WHITE;
      return '<div class="lqv-tile"><div class="lqv-tl">' + esc(t[0]) + '</div><div class="lqv-tv" style="color:' + col + '">' + esc(t[1]) + '</div><div class="lqv-ts">' + esc(t[2]) + "</div></div>";
    }).join("") + "</div>";
    if (M.adding.length || M.draining.length) {
      h += '<p class="lqv-small">Over 13 weeks, adding liquidity: <b style="color:' + GREEN + '">' + esc(M.adding.join(", ") || "none") + '</b>. Draining it: <b style="color:' + RED + '">' + esc(M.draining.join(", ") || "none") + "</b>.</p>";
    }
    return h;
  }

  // ---------- heat map ----------
  function heatColor(adds) {
    if (!num(adds)) return "#111";
    var t = Math.max(0, Math.min(100, adds)) / 100, r, g, b;
    if (t < 0.5) { var u = t / 0.5; r = 200 - 120 * u; g = 20 + 40 * u; b = 40 + 20 * u; }
    else { var v = (t - 0.5) / 0.5; r = 80 - 70 * v; g = 60 + 140 * v; b = 60 - 30 * v; }
    return "rgb(" + Math.round(r) + "," + Math.round(g) + "," + Math.round(b) + ")";
  }
  function cellText(row, c) {
    if (!c || !num(c.change)) return "";
    if (row.unit === "bp") return (c.change > 0 ? "+" : "") + c.change.toFixed(0) + " bp";
    if (row.unit === "pct") return pc(c.change, 2);
    return bn(c.change, true);
  }
  function levelText(row) {
    if (!num(row.level)) return "";
    if (row.key === "dollar") return row.level.toFixed(2);
    if (row.unit === "bp") return row.level.toFixed(0) + " bp";
    return bn(row.level);
  }
  function heatHTML(doc) {
    var wins = doc.heat_windows || ["1w", "4w", "13w", "26w", "52w"];
    var h = '<div class="lqv-scroll"><table class="lqv-heat"><thead><tr><th>Driver</th><th>Level</th>' + wins.map(function (w) { return "<th>" + esc(w.replace("w", " wk")) + "</th>"; }).join("") + "</tr></thead><tbody>";
    (doc.heat || []).forEach(function (row) {
      h += '<tr data-key="' + esc(row.key) + '"><td class="lqv-hl">' + esc(row.label) + (row.direction < 0 ? ' <span class="lqv-inv" title="Higher drains liquidity">(less is more)</span>' : "") + '<div class="lqv-asof">' + esc(longDate(row.as_of)) + "</div></td><td class=\"lqv-lv\">" + esc(levelText(row)) + "</td>";
      wins.forEach(function (w) {
        var c = row.cells[w];
        if (!c) { h += '<td class="lqv-na">-</td>'; return; }
        h += '<td style="background:' + heatColor(c.adds) + '" title="' + esc(row.label + ", " + w + ": " + cellText(row, c) + "; rank " + (num(c.rank) ? Math.round(c.rank) : "n/a") + " of 100 in its record; " + (num(c.adds) ? Math.round(c.adds) : "n/a") + " on the liquidity scale") + '">' + esc(cellText(row, c)) + "</td>";
      });
      h += "</tr>";
    });
    h += "</tbody></table></div>";
    h += '<div class="lqv-legend"><span style="background:' + heatColor(0) + '"></span>drains most<span style="background:' + heatColor(50) + '"></span>usual<span style="background:' + heatColor(100) + '"></span>adds most</div>';
    h += '<p class="lqv-small">Each cell is the change over that window, coloured by where it ranks among every change of that length in the driver\'s own record, turned so green always means more liquidity (a smaller Treasury account, less reverse repo, a weaker dollar, calmer repo, fewer fails and less emergency lending score green).</p>';
    return h;
  }

  // ---------- charts ----------
  function baseOpt(compact) {
    return {
      backgroundColor: "transparent", animation: false,
      textStyle: { color: WHITE, fontFamily: "system-ui, sans-serif" },
      grid: { left: compact ? 46 : 64, right: compact ? 46 : 70, top: 48, bottom: 52, containLabel: false },
      tooltip: { trigger: "axis", backgroundColor: "#0b0f14", borderColor: "#2a3442", textStyle: { color: WHITE, fontSize: 12 }, axisPointer: { type: "line", lineStyle: { color: "#556" } } },
      legend: { top: 2, left: 0, textStyle: { color: GREY, fontSize: 11 }, itemWidth: 14, itemHeight: 8, type: "scroll" },
      dataZoom: [{ type: "inside" }, { type: "slider", height: 18, bottom: 6, borderColor: "#222", backgroundColor: "#050505", fillerColor: "rgba(79,195,247,0.12)", textStyle: { color: GREY, fontSize: 10 }, dataBackground: { lineStyle: { color: "#333" }, areaStyle: { color: "#111" } } }],
      xAxis: { type: "time", axisLine: { lineStyle: { color: "#333" } }, axisLabel: { color: GREY, hideOverlap: true }, splitLine: { show: false } }
    };
  }
  function yAx(name, pos, fmt, extra) {
    var a = { type: "value", name: name, position: pos, nameTextStyle: { color: GREY, fontSize: 10 }, axisLabel: { color: GREY, formatter: fmt }, splitLine: { lineStyle: { color: "#151a22" } }, scale: true, axisLine: { show: false } };
    if (extra) for (var k in extra) a[k] = extra[k];
    return a;
  }
  function fmtBn(v) { return Math.abs(v) >= 1000 ? "$" + (v / 1000).toFixed(1) + "T" : "$" + Math.round(v) + "bn"; }
  function fmtPct(v) { return (Math.abs(v) < 10 && Math.round(v) !== v ? v.toFixed(1) : v.toFixed(0)) + "%"; }
  function fmtBig(v) { return v >= 10000 ? (v / 1000).toFixed(0) + "k" : Math.round(v); }

  function rangeStart(lastIso, years) {
    if (!years) return null;
    var d = new Date(lastIso + "T00:00:00Z"); d.setUTCFullYear(d.getUTCFullYear() - years);
    return d.toISOString().slice(0, 10);
  }
  function clip(pts, from) { return from ? pts.filter(function (p) { return p[0] >= from; }) : pts; }

  // chart A: a leg beside the S&P 500 and Bitcoin
  function optMain(doc, st, compact) {
    var W = doc.weekly, last = W.weeks[W.weeks.length - 1], from = rangeStart(last, st.range);
    var leg = LEGS.filter(function (l) { return l.key === st.leg; })[0] || LEGS[0], view = st.view;
    var o = baseOpt(compact), series = [];
    var unitName = view === "value" ? (leg.key === "m2" ? "$bn" : "$bn") : (view === "yoy" ? "YoY %" : "13-wk %");
    series.push({ name: leg.label, type: "line", showSymbol: false, sampling: "lttb", lineStyle: { width: 2, color: leg.color }, itemStyle: { color: leg.color }, yAxisIndex: 0, data: clip(legSeries(doc, leg.key, view), from), z: 5 });
    if ((leg.key === "net" || leg.key === "reserves") && (!from || from < W.weeks[0])) {
      var lk = leg.key === "net" ? "base" : "reserves";
      var pts = longSeries(doc, lk, view).filter(function (p) { return p[0] < W.weeks[0] || view === "value"; });
      series.push({ name: (lk === "base" ? "Monetary base" : "Reserves, monthly") + " (from 1996)", type: "line", showSymbol: false, lineStyle: { width: 1.4, type: "dashed", color: "#9ccc65" }, itemStyle: { color: "#9ccc65" }, yAxisIndex: 0, data: clip(pts, from) });
    }
    var axes = [yAx(unitName, "left", view === "value" ? fmtBn : fmtPct)];
    if (st.spx) {
      series.push({ name: "S&P 500", type: "line", showSymbol: false, sampling: "lttb", lineStyle: { width: 1.5, color: WHITE }, itemStyle: { color: WHITE }, yAxisIndex: view === "value" ? 1 : 0, data: clip(legSeries(doc, "spx", view), from) });
    }
    if (st.btc) {
      series.push({ name: "Bitcoin", type: "line", showSymbol: false, sampling: "lttb", lineStyle: { width: 1.3, color: AMBER }, itemStyle: { color: AMBER }, yAxisIndex: view === "value" ? 2 : (st.spx ? 1 : 1), data: clip(legSeries(doc, "btc", view), from) });
    }
    if (view === "value") {
      axes.push(yAx("S&P 500", "right", fmtBig, { splitLine: { show: false } }));
      axes.push(yAx("Bitcoin", "right", fmtBig, { splitLine: { show: false }, offset: compact ? 0 : 52, type: "log", show: !!st.btc && !compact, scale: false }));
    } else {
      axes.push(yAx("Bitcoin %", "right", fmtPct, { splitLine: { show: false }, show: !!st.btc }));
    }
    o.yAxis = axes;
    if (view === "value" && st.btc && st.spx && !compact) o.grid.right = 124;
    o.series = series;
    o.tooltip.valueFormatter = function (v) { return v == null ? "n/a" : view === "value" ? (Math.abs(v) > 50000 ? comma(v, 0) : comma(v, v < 100 ? 2 : 0)) : pc(v, 1); };
    if (view !== "value") series[0].markLine = { silent: true, symbol: "none", lineStyle: { color: "#444", type: "solid" }, label: { show: false }, data: [{ yAxis: 0 }] };
    return o;
  }

  // chart B: the Fed's balance sheet split into net liquidity + Treasury account + reverse repo
  function optStack(doc, st, compact) {
    var W = doc.weekly, last = W.weeks[W.weeks.length - 1], from = rangeStart(last, st.range), o = baseOpt(compact);
    function pts(k) { var out = []; for (var i = 0; i < W.weeks.length; i++) if (num(W[k][i])) out.push([W.weeks[i], W[k][i]]); return clip(out, from); }
    o.yAxis = [yAx("$bn", "left", fmtBn)];
    o.series = [
      { name: "Net liquidity", type: "line", stack: "bs", showSymbol: false, lineStyle: { width: 0 }, areaStyle: { color: "rgba(57,255,20,0.45)" }, itemStyle: { color: GREEN }, data: pts("net") },
      { name: "Treasury account", type: "line", stack: "bs", showSymbol: false, lineStyle: { width: 0 }, areaStyle: { color: "rgba(255,179,0,0.55)" }, itemStyle: { color: AMBER }, data: pts("tga") },
      { name: "Reverse repo", type: "line", stack: "bs", showSymbol: false, lineStyle: { width: 0 }, areaStyle: { color: "rgba(179,136,255,0.55)" }, itemStyle: { color: PURPLE }, data: pts("rrp") },
      { name: "Bank reserves", type: "line", showSymbol: false, lineStyle: { width: 1.6, color: "#00e5ff" }, itemStyle: { color: "#00e5ff" }, data: pts("reserves") },
      { name: "Fed balance sheet", type: "line", showSymbol: false, lineStyle: { width: 1.2, color: BLUE, type: "dashed" }, itemStyle: { color: BLUE }, data: pts("walcl") }
    ];
    o.tooltip.valueFormatter = function (v) { return bn(v); };
    return o;
  }

  // chart C: correlation of 13-week % changes by lead and lag
  function optLag(doc, compact) {
    var rs = (doc.relation || {}).spx || {}, rb = (doc.relation || {}).btc || {}, o = baseOpt(compact);
    delete o.dataZoom;
    o.grid.bottom = 40;
    o.xAxis = { type: "category", name: "weeks liquidity leads (+) or lags (-)", nameLocation: "middle", nameGap: 26, nameTextStyle: { color: GREY, fontSize: 10 }, data: (rs.lead_lag || []).map(function (r) { return r.lag_weeks; }), axisLabel: { color: GREY, interval: compact ? 5 : 1 }, axisLine: { lineStyle: { color: "#333" } } };
    o.yAxis = [yAx("correlation", "left", function (v) { return v.toFixed(1); }, { min: -0.6, max: 0.6, scale: false })];
    o.tooltip = { trigger: "axis", backgroundColor: "#0b0f14", borderColor: "#2a3442", textStyle: { color: WHITE, fontSize: 12 }, valueFormatter: function (v) { return v == null ? "n/a" : v.toFixed(2); } };
    function bars(rel, col) { return (rel.lead_lag || []).map(function (r) { return r.corr == null ? null : { value: r.corr, itemStyle: { color: r.lag_weeks === rel.best_lag_weeks ? col : col + "88" } }; }); }
    o.series = [
      { name: "S&P 500 (since " + String(rs.from || "").slice(0, 4) + ")", type: "bar", barGap: "0%", data: bars(rs, "#e6edf3") },
      { name: "Bitcoin (since " + String(rb.from || "").slice(0, 4) + ")", type: "bar", data: bars(rb, AMBER) }
    ];
    return o;
  }

  // chart D: what the S&P 500 and Bitcoin did after rising / flat / draining weeks
  function optRegime(doc, st, compact) {
    var studies = doc.studies || {}, keys = ["spx", "spx_since_2003", "btc"], o = baseOpt(compact);
    delete o.dataZoom;
    o.grid.bottom = 30;
    var span = st.horizon || "fwd_13w";
    var cats = ["Draining", "Flat", "Rising"], gk = ["draining", "flat", "rising"];
    o.xAxis = { type: "category", data: cats, axisLabel: { color: WHITE }, axisLine: { lineStyle: { color: "#333" } } };
    o.yAxis = [yAx("avg % after", "left", fmtPct, { scale: false }), yAx("Bitcoin %", "right", fmtPct, { splitLine: { show: false }, scale: false })];
    o.tooltip = { trigger: "axis", backgroundColor: "#0b0f14", borderColor: "#2a3442", textStyle: { color: WHITE, fontSize: 12 },
      formatter: function (ps) {
        return ps.map(function (p) {
          var d = p.data && p.data.raw;
          return esc(p.seriesName) + " " + esc(p.name) + ": " + (d ? pc(d.mean_pct, 2) + " avg, median " + pc(d.median_pct, 2) + ", up " + Math.round(d.up_pct) + "% of " + d.n + " weeks" : "n/a");
        }).join("<br>");
      } };
    var names = { spx: "S&P 500, since 2013", spx_since_2003: "S&P 500, since 2003", btc: "Bitcoin" };
    var cols = { spx: WHITE, spx_since_2003: "#78909c", btc: AMBER };
    o.series = keys.filter(function (k) { return studies[k]; }).map(function (k) {
      var s = studies[k];
      names[k] = k === "btc" ? "Bitcoin, since " + String(s.from || "").slice(0, 4) : k === "spx" ? "S&P 500, since " + String(s.from || "").slice(0, 4) : "S&P 500, since " + String(s.from || "").slice(0, 4);
      return { name: names[k], type: "bar", yAxisIndex: k === "btc" ? 1 : 0, itemStyle: { color: cols[k] },
        label: { show: !compact, position: "top", color: GREY, fontSize: 10, formatter: function (p) { return p.data && p.data.raw ? Math.round(p.data.raw.up_pct) + "% up" : ""; } },
        data: gk.map(function (g) { var r = s.groups[g] && s.groups[g][span]; return r ? { value: r.mean_pct, raw: r } : null; }) };
    });
    return o;
  }

  // chart E: Fed, ECB, BoJ in dollars
  function optGlobal(doc, st, compact) {
    var W = doc.weekly, last = W.weeks[W.weeks.length - 1], from = rangeStart(last, st.range), o = baseOpt(compact);
    function pts(k) { var out = []; for (var i = 0; i < W.weeks.length; i++) if (num(W[k][i])) out.push([W.weeks[i], W[k][i]]); return clip(out, from); }
    o.yAxis = [yAx("$bn", "left", fmtBn), yAx("Broad dollar", "right", function (v) { return v.toFixed(0); }, { splitLine: { show: false } })];
    o.series = [
      { name: "Fed", type: "line", stack: "g", showSymbol: false, lineStyle: { width: 0 }, areaStyle: { color: "rgba(79,195,247,0.5)" }, itemStyle: { color: BLUE }, data: pts("fed_usd") },
      { name: "ECB", type: "line", stack: "g", showSymbol: false, lineStyle: { width: 0 }, areaStyle: { color: "rgba(255,128,171,0.5)" }, itemStyle: { color: "#ff80ab" }, data: pts("ecb_usd") },
      { name: "Bank of Japan", type: "line", stack: "g", showSymbol: false, lineStyle: { width: 0 }, areaStyle: { color: "rgba(255,215,64,0.45)" }, itemStyle: { color: "#ffd740" }, data: pts("boj_usd") },
      { name: "Broad dollar index", type: "line", yAxisIndex: 1, showSymbol: false, lineStyle: { width: 1.5, color: WHITE }, itemStyle: { color: WHITE }, data: pts("dollar") }
    ];
    o.tooltip.valueFormatter = function (v) { return v == null ? "n/a" : v > 400 ? bn(v) : v.toFixed(2); };
    return o;
  }

  // chart F: repo pressure and dealers' fails since 1990
  function optFails(doc, st, compact) {
    var F = doc.fails_since_1990, W = doc.weekly, o = baseOpt(compact);
    var lastF = F && F.weeks.length ? F.weeks[F.weeks.length - 1] : W.weeks[W.weeks.length - 1], from = rangeStart(lastF, st.range);
    var tot = [];
    if (F) for (var i = 0; i < F.weeks.length; i++) { var a = F.deliver_bn[i], b = F.receive_bn[i]; if (num(a) && num(b)) tot.push([F.weeks[i], round(a + b, 1)]); }
    var repo = [];
    for (var j = 0; j < W.weeks.length; j++) if (num(W.sofr_iorb_bp[j])) repo.push([W.weeks[j], W.sofr_iorb_bp[j]]);
    o.yAxis = [yAx("fails $bn", "left", fmtBn), yAx("SOFR - IORB, bp", "right", function (v) { return v.toFixed(0); }, { splitLine: { show: false } })];
    o.series = [
      { name: "Dealers' Treasury fails (deliver + receive)", type: "bar", barCategoryGap: "0%", large: true, itemStyle: { color: "rgba(255,23,68,0.75)" }, data: clip(tot, from) },
      { name: "Repo pressure: SOFR less IORB", type: "line", yAxisIndex: 1, showSymbol: false, lineStyle: { width: 1.5, color: "#00e5ff" }, itemStyle: { color: "#00e5ff" }, data: clip(repo, from) }
    ];
    o.tooltip.valueFormatter = function (v) { return v == null ? "n/a" : comma(v, 1); };
    return o;
  }

  // ---------- page ----------
  var CSS = [
    "#liquidity-visuals{background:#000;color:#e6edf3;padding:18px 16px 8px;margin:0 0 14px;border-bottom:1px solid #1b2028;font:14px/1.5 system-ui,-apple-system,'Segoe UI',sans-serif}",
    "#liquidity-visuals h2{font-size:20px;margin:0 0 4px;color:#fff;font-weight:700;letter-spacing:.2px}",
    "#liquidity-visuals h3{font-size:15px;margin:0 0 6px;color:#fff;font-weight:600}",
    "#liquidity-visuals .lqv-sub{color:#8a94a6;font-size:12px;margin:0 0 12px}",
    ".lqv-card{background:#05070a;border:1px solid #1b2028;border-radius:10px;padding:12px;margin:0 0 14px}",
    ".lqv-read{background:#05070a;border:1px solid #1b2028;border-radius:10px;padding:12px 14px;margin:0 0 12px;display:flex;gap:16px;align-items:flex-start}",
    ".lqv-word{font:800 30px/1.05 system-ui,sans-serif;letter-spacing:1px;min-width:150px}",
    ".lqv-lines p{margin:0 0 6px;color:#d0d7de}",
    ".lqv-tiles{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:8px;margin:0 0 10px}",
    ".lqv-tile{background:#05070a;border:1px solid #1b2028;border-radius:8px;padding:8px 10px}",
    ".lqv-tl{color:#8a94a6;font-size:11px;text-transform:uppercase;letter-spacing:.5px}",
    ".lqv-tv{font:700 20px/1.2 'IBM Plex Mono',ui-monospace,monospace;margin:2px 0}",
    ".lqv-ts{color:#8a94a6;font-size:11px}",
    ".lqv-small{color:#8a94a6;font-size:12px;margin:6px 0 0}",
    ".lqv-scroll{overflow-x:auto;-webkit-overflow-scrolling:touch}",
    ".lqv-heat{border-collapse:separate;border-spacing:2px;width:100%;min-width:560px;font:12px/1.3 'IBM Plex Mono',ui-monospace,monospace}",
    ".lqv-heat th{color:#8a94a6;font-weight:600;text-align:center;padding:4px;font-family:system-ui,sans-serif}",
    ".lqv-heat th:first-child{text-align:left}",
    ".lqv-heat td{text-align:center;padding:6px 4px;color:#fff;border-radius:3px;white-space:nowrap}",
    ".lqv-heat td.lqv-hl{text-align:left;background:#0b0f14;font-family:system-ui,sans-serif;white-space:normal;min-width:150px;position:sticky;left:0;z-index:1}",
    ".lqv-heat th:first-child{position:sticky;left:0;z-index:1;background:#000}",
    ".lqv-heat td.lqv-lv{background:#0b0f14;color:#d0d7de}",
    ".lqv-heat td.lqv-na{background:#0b0f14;color:#444}",
    ".lqv-heat tr[data-key=net] td.lqv-hl{color:#39ff14;font-weight:700}",
    ".lqv-inv{color:#8a94a6;font-size:10px}",
    ".lqv-asof{color:#5b6573;font-size:10px}",
    ".lqv-legend{display:flex;align-items:center;gap:6px;color:#8a94a6;font-size:11px;margin:6px 0 0}",
    ".lqv-legend span{display:inline-block;width:22px;height:10px;border-radius:2px;margin-left:8px}",
    ".lqv-bar{display:flex;flex-wrap:wrap;gap:6px;margin:0 0 8px;align-items:center}",
    ".lqv-bar button{background:#0b0f14;color:#c9d1d9;border:1px solid #263040;border-radius:6px;padding:4px 9px;font:12px system-ui,sans-serif;cursor:pointer}",
    ".lqv-bar button.on{background:#39ff14;color:#000;border-color:#39ff14;font-weight:700}",
    ".lqv-bar .lqv-sep{width:1px;height:18px;background:#263040;margin:0 4px}",
    ".lqv-bar select{background:#0b0f14;color:#c9d1d9;border:1px solid #263040;border-radius:6px;padding:4px 6px;font:12px system-ui,sans-serif}",
    ".lqv-chart{width:100%;height:380px}",
    ".lqv-chart.lqv-short{height:300px}",
    ".lqv-grid2{display:grid;grid-template-columns:1fr 1fr;gap:14px}",
    ".lqv-stats{display:flex;flex-wrap:wrap;gap:14px;margin:4px 0 6px;font-size:12px;color:#c9d1d9}",
    ".lqv-stats b{font-family:'IBM Plex Mono',ui-monospace,monospace;color:#fff}",
    "@media (max-width:900px){.lqv-tiles{grid-template-columns:repeat(3,minmax(0,1fr))}.lqv-grid2{grid-template-columns:1fr}}",
    "@media (max-width:560px){#liquidity-visuals{padding:14px 10px 6px}.lqv-tiles{grid-template-columns:repeat(2,minmax(0,1fr))}.lqv-read{flex-direction:column;gap:6px}.lqv-word{font-size:26px}.lqv-chart{height:320px}.lqv-chart.lqv-short{height:270px}.lqv-tv{font-size:17px}}"
  ].join("\n");

  function buttons(group, items, on) {
    return items.map(function (it) { return '<button type="button" data-' + group + '="' + esc(it[1]) + '"' + (String(it[1]) === String(on) ? ' class="on"' : "") + ">" + esc(it[0]) + "</button>"; }).join("");
  }

  function shellHTML(doc, st) {
    var rel = doc.relation || {}, rs = rel.spx || {}, rb = rel.btc || {};
    var h = '<h2>Liquidity, drawn</h2><p class="lqv-sub">Net liquidity = Fed balance sheet - Treasury account - reverse repo. Weekly since ' + esc(longDate(doc.weekly.weeks[0])) + ", monetary base since 1996. Updated " + esc(longDate(String(doc.generated_at || "").slice(0, 10))) + ", data to " + esc(longDate(doc.as_of)) + ".</p>";
    h += '<div id="lqv-read" data-jh-key="liquidity-visuals/read">' + readHTML(doc) + "</div>";
    h += '<div class="lqv-card" id="lqv-heat-card" data-jh-key="liquidity-visuals/heat"><h3>What is adding and draining liquidity</h3>' + heatHTML(doc) + "</div>";
    h += '<div class="lqv-card" id="lqv-main-card" data-jh-key="liquidity-visuals/history"><h3>Net liquidity beside the S&amp;P 500 and Bitcoin</h3><div class="lqv-bar" id="lqv-main-bar">' +
      '<select id="lqv-leg" aria-label="Series">' + LEGS.map(function (l) { return '<option value="' + l.key + '"' + (l.key === st.main.leg ? " selected" : "") + ">" + esc(l.label) + "</option>"; }).join("") + "</select>" +
      '<span class="lqv-sep"></span>' + buttons("view", [["Value", "value"], ["YoY %", "yoy"], ["13-week %", "13w"]], st.main.view) +
      '<span class="lqv-sep"></span>' + buttons("range", RANGES.map(function (r) { return [r[0], r[1]]; }), st.main.range) +
      '<span class="lqv-sep"></span><button type="button" data-tog="spx" class="' + (st.main.spx ? "on" : "") + '">S&amp;P 500</button><button type="button" data-tog="btc" class="' + (st.main.btc ? "on" : "") + '">Bitcoin</button></div>' +
      '<div class="lqv-chart" id="lqv-main"></div><p class="lqv-small">Before December 2002 the line is the monthly monetary base (currency plus bank reserves), which tracks net liquidity closely: correlation ' + esc(num((doc.long || {}).base_vs_net && doc.long.base_vs_net.level_corr) ? doc.long.base_vs_net.level_corr.toFixed(3) : "n/a") + " in levels over " + esc((doc.long || {}).base_vs_net ? doc.long.base_vs_net.level_months : "") + " months. Drag the slider or pinch to zoom.</p></div>";
    h += '<div class="lqv-card" id="lqv-stack-card" data-jh-key="liquidity-visuals/balance-sheet"><h3>Where the Fed\'s balance sheet sits</h3><div class="lqv-bar" id="lqv-stack-bar">' + buttons("range", RANGES, st.stack.range) + '</div><div class="lqv-chart" id="lqv-stack"></div><p class="lqv-small">The three bands add up to the Fed\'s balance sheet. Money parked in the Treasury\'s account or in reverse repo is out of the market; the green band is what is left.</p></div>';
    h += '<div class="lqv-grid2"><div class="lqv-card" id="lqv-lag-card" data-jh-key="liquidity-visuals/lead-lag"><h3>Does liquidity lead stocks?</h3>' +
      '<div class="lqv-stats"><span>S&amp;P 500, 13-week changes: <b>' + esc(num(rs.corr_13w) ? rs.corr_13w.toFixed(2) : "n/a") + "</b></span><span>yearly: <b>" + esc(num(rs.corr_52w) ? rs.corr_52w.toFixed(2) : "n/a") + "</b></span><span>last 5 years: <b>" + esc(num(rs.corr_13w_last5y) ? rs.corr_13w_last5y.toFixed(2) : "n/a") + "</b></span><span>best lead: <b>" + esc(num(rs.best_lag_weeks) ? rs.best_lag_weeks + " wk (" + rs.best_corr.toFixed(2) + ")" : "n/a") + "</b></span><span>Bitcoin best lead: <b>" + esc(num(rb.best_lag_weeks) ? rb.best_lag_weeks + " wk (" + rb.best_corr.toFixed(2) + ")" : "n/a") + "</b></span></div>" +
      '<div class="lqv-chart lqv-short" id="lqv-lag"></div><p class="lqv-small">Bars are the correlation of 13-week % changes when liquidity is shifted by that many weeks; the bright bar is the strongest. Since ' + esc(String(rs.from || "").slice(0, 4)) + ". Across 2003-2013 (S&amp;P 500 13-week correlation " + esc(rs.since_2003 && num(rs.since_2003.corr_13w) ? rs.since_2003.corr_13w.toFixed(2) : "n/a") + ") the Fed's balance sheet jumped during the 2008 crash, so the link ran the other way.</p></div>" +
      '<div class="lqv-card" id="lqv-reg-card" data-jh-key="liquidity-visuals/after"><h3>What stocks did after rising, flat and draining weeks</h3><div class="lqv-bar" id="lqv-reg-bar">' + buttons("hz", [["Next 4 weeks", "fwd_4w"], ["13 weeks", "fwd_13w"], ["26 weeks", "fwd_26w"]], st.reg.horizon) + "</div>" +
      '<div class="lqv-chart lqv-short" id="lqv-reg"></div><p class="lqv-small">Every week sorted into thirds by net liquidity\'s 13-week % change, then the average move that followed. Counts of the past, not a forecast; weeks overlap.</p></div></div>';
    h += '<div class="lqv-grid2"><div class="lqv-card" id="lqv-glob-card" data-jh-key="liquidity-visuals/global"><h3>Fed, ECB and Bank of Japan, in dollars</h3><div class="lqv-bar" id="lqv-glob-bar">' + buttons("range", RANGES, st.glob.range) + '</div><div class="lqv-chart lqv-short" id="lqv-glob"></div><p class="lqv-small">Each balance sheet turned into dollars at that week\'s exchange rate; a stronger dollar shrinks the ECB and BoJ bands. White line: the Fed\'s broad dollar index.</p></div>' +
      '<div class="lqv-card" id="lqv-fails-card" data-jh-key="liquidity-visuals/fails"><h3>Funding stress: dealers\' fails and repo pressure</h3><div class="lqv-bar" id="lqv-fails-bar">' + buttons("range", RANGES.concat([["Since 1990", 99]]), st.fails.range) + '</div><div class="lqv-chart lqv-short" id="lqv-fails"></div><p class="lqv-small">Primary dealers\' Treasury fails to deliver plus fails to receive each week (New York Fed, since 1990), and SOFR less the Fed\'s interest on reserves (above zero means repo cash is tight).</p></div></div>';
    if (doc.inputs_missing && doc.inputs_missing.length) h += '<p class="lqv-small">Not read on the last run: ' + esc(doc.inputs_missing.join(", ")) + ".</p>";
    return h;
  }

  function mount(host, doc, win) {
    win = win || window;
    var E = win.echarts;
    var compact = (win.innerWidth || 1200) < 600;
    var st = { main: { leg: "net", view: "value", range: 10, spx: true, btc: false }, stack: { range: 0 }, reg: { horizon: "fwd_13w" }, glob: { range: 0 }, fails: { range: 99 } };
    if (!win.document.getElementById("lqv-css")) { var s = win.document.createElement("style"); s.id = "lqv-css"; s.textContent = CSS; win.document.head.appendChild(s); }
    host.innerHTML = shellHTML(doc, st);
    if (!E) return { charts: {} };
    var charts = {};
    function chart(id) {
      var el = host.querySelector("#" + id);
      el.__jhcm = true; // this chart has its own value / change switch; the site-wide one leaves it alone
      if (!charts[id]) charts[id] = E.init(el, null, { renderer: "canvas" });
      return charts[id];
    }
    function drawMain() { chart("lqv-main").setOption(optMain(doc, st.main, compact), true); }
    function drawStack() { chart("lqv-stack").setOption(optStack(doc, st.stack, compact), true); }
    function drawReg() { chart("lqv-reg").setOption(optRegime(doc, st.reg, compact), true); }
    function drawGlob() { chart("lqv-glob").setOption(optGlobal(doc, st.glob, compact), true); }
    function drawFails() { var s2 = { range: st.fails.range === 99 ? 0 : st.fails.range }; chart("lqv-fails").setOption(optFails(doc, s2, compact), true); }
    drawMain(); drawStack(); chart("lqv-lag").setOption(optLag(doc, compact), true); drawReg(); drawGlob(); drawFails();
    function wire(barId, onClick) {
      var bar = host.querySelector("#" + barId);
      if (!bar) return;
      bar.addEventListener("click", function (e) {
        var b = e.target.closest("button");
        if (!b) return;
        onClick(b, bar);
      });
    }
    function mark(bar, attr, b) { [].forEach.call(bar.querySelectorAll("button[data-" + attr + "]"), function (x) { x.classList.toggle("on", x === b); }); }
    wire("lqv-main-bar", function (b, bar) {
      if (b.hasAttribute("data-view")) { st.main.view = b.getAttribute("data-view"); mark(bar, "view", b); }
      else if (b.hasAttribute("data-range")) { st.main.range = +b.getAttribute("data-range"); mark(bar, "range", b); }
      else if (b.hasAttribute("data-tog")) { var k = b.getAttribute("data-tog"); st.main[k] = !st.main[k]; b.classList.toggle("on", st.main[k]); }
      drawMain();
    });
    var sel = host.querySelector("#lqv-leg");
    if (sel) sel.addEventListener("change", function () { st.main.leg = sel.value; drawMain(); });
    wire("lqv-stack-bar", function (b, bar) { st.stack.range = +b.getAttribute("data-range"); mark(bar, "range", b); drawStack(); });
    wire("lqv-reg-bar", function (b, bar) { st.reg.horizon = b.getAttribute("data-hz"); mark(bar, "hz", b); drawReg(); });
    wire("lqv-glob-bar", function (b, bar) { st.glob.range = +b.getAttribute("data-range"); mark(bar, "range", b); drawGlob(); });
    wire("lqv-fails-bar", function (b, bar) { st.fails.range = +b.getAttribute("data-range"); mark(bar, "range", b); drawFails(); });
    var t = null;
    win.addEventListener("resize", function () { clearTimeout(t); t = setTimeout(function () { for (var k in charts) charts[k].resize(); }, 150); });
    return { charts: charts, state: st };
  }

  function start(win) {
    win = win || window;
    var host = win.document.getElementById("liquidity-visuals");
    if (!host || host.getAttribute("data-lqv") === "on") return;
    host.setAttribute("data-lqv", "on");
    host.innerHTML = '<p class="lqv-sub" style="padding:12px 0">Loading the liquidity history...</p>';
    win.fetch(DOC, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }).then(function (doc) {
      if (!doc || doc.contract !== "liquidity-history.v1" || !doc.weekly || !doc.weekly.weeks) throw new Error("not the liquidity history document");
      var go = function () { win.JHLiqVisualsLast = mount(host, doc, win); };
      if (win.echarts) go(); else { var n = 0, iv = setInterval(function () { if (win.echarts || ++n > 40) { clearInterval(iv); go(); } }, 150); }
    }).catch(function (e) {
      host.innerHTML = '<p class="lqv-sub" style="padding:12px 0">The liquidity history could not be read just now (' + esc(e && e.message) + "). The sections below still work.</p>";
    });
  }

  if (typeof window !== "undefined" && window.document) {
    if (window.document.readyState === "loading") window.document.addEventListener("DOMContentLoaded", function () { start(window); });
    else start(window);
  }

  return { VERSION: VERSION, DOC: DOC, readModel: readModel, readHTML: readHTML, heatHTML: heatHTML, heatColor: heatColor, change: change,
           legSeries: legSeries, longSeries: longSeries, optMain: optMain, optStack: optStack, optLag: optLag, optRegime: optRegime,
           optGlobal: optGlobal, optFails: optFails, shellHTML: shellHTML, bn: bn, pc: pc };
}));
