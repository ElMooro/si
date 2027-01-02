/* jh-world-map-desks.js - what each desk puts on the shared world map (jh-world-map.js).  jh-reskin-skip
 *
 * Khalid, 2026-11-29: "add it to all these" - the business cycle and recession desks, the money-flow engine, capital
 * inflows, trade and shipping, the World Bank and IMF data, and later geopolitical risk, cross-border banking, global macro.
 *
 * A desk here is a list of the documents its page already reads and a function that turns them into a model for the kit.
 * Nothing is computed that the engine did not publish: a layer shows a field of the document under the name the page gives
 * it.  Where an engine withholds a figure (the recession engine publishes no qualified probability) the map withholds it
 * too and says what it shows instead.
 *
 * A page asks for its map with <section data-jwm-desk="cycle"></section>; the rest of the page is not touched.
 */
(function (root, factory) {
  var api = factory(root && root.JHWorldMap ? root.JHWorldMap : (typeof require === "function" ? require("./jh-world-map.js") : null));
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) { root.JHWorldMapDesks = api; if (root.document) api.boot(root.document); }
})(typeof window !== "undefined" ? window : null, function (M) {
  "use strict";
  var isNum = M.isNum, esc = M.esc, DESKS = {};
  function num(v) { return isNum(v) ? v : null; }
  function tile(label, big, small, tone) { return "<div class='jwm-tile'><small>" + esc(label) + "</small><b" + (tone > 0 ? " class='jwm-pos'" : tone < 0 ? " class='jwm-neg'" : "") + ">" + esc(big) + "</b>" + (small ? "<em>" + esc(small) + "</em>" : "") + "</div>"; }
  function day(s) { return M.dayOf(String(s || "").slice(0, 10)); }

  /* ================================================================================================================
     1. The global business cycle and the global recession research (global-cycle.html, global-recession.html)
     ================================================================================================================ */
  var PHASES = [{ k: "EXPANSION", label: "Expanding", t: 1 }, { k: "RECOVERY", label: "Recovering", t: 0.45 }, { k: "AT_RISK", label: "Slowing", t: -0.45 }, { k: "RECESSION", label: "Contracting", t: -1 }];
  var PHASE_NAME = { EXPANSION: "Expanding", RECOVERY: "Recovering", AT_RISK: "Slowing", RECESSION: "Contracting" };
  var ARROW = { rising: "\u2191", falling: "\u2193" };
  /* Plain words for a reading: 100 is the economy's own normal, the scale runs 80 to 120. */
  function readWords(cli, trend) {
    if (!isNum(cli)) return "no reading";
    var d = cli - 100, a = Math.abs(d), side = d >= 0 ? "above" : "below";
    var size = a < 1 ? "about at its normal (100)" : (a < 4 ? "a little " : a < 9 ? "clearly " : "far ") + side + " its normal (100)";
    return size + (trend === "rising" ? ", improving over 3 months" : trend === "falling" ? ", weakening over 3 months" : trend === "flat" ? ", steady over 3 months" : "");
  }
  var PILLARS = [["survey", "Surveys"], ["financial", "Financial"], ["activity", "Activity"], ["trade", "Trade"], ["equity", "Equity"]];
  var CHANGE = { "1M": "mom_change", "3M": "three_month_change", "6M": "six_month_change", "1Y": "yoy_change" };
  var CHANGE_WORD = { "1M": "one month", "3M": "three months", "6M": "six months", "1Y": "one year" };
  var AGREE = [{ k: "CONFIRMED", label: "Other evidence agrees", t: 0.8 }, { k: "UNCONFIRMED", label: "Not checked by other evidence", t: 0, flat: true }, { k: "DIVERGENT", label: "Other evidence disagrees", t: -0.8 }];
  function cycleModel(cyc, rec, cli, opts) {
    if (!cyc || !cyc.by_country) return null;
    opts = opts || {};
    var by = cyc.by_country, isos = Object.keys(by).sort(), recBy = {}, legacy = {}, oecd = (cli && cli.by_country) || {};
    ((rec && rec.countries) || []).forEach(function (r) { recBy[r.iso3] = r; });
    (((rec && rec.unqualified_legacy_calculation) || {}).countries || []).forEach(function (r) { legacy[r.iso3] = r; });
    function pillar(iso, p) { var c = by[iso] && by[iso].composite, x = c && c.pillars && c.pillars[p]; return x && isNum(x.z) ? x.z : null; }
    var counts = {};
    isos.forEach(function (iso) { counts[by[iso].phase] = (counts[by[iso].phase] || 0) + 1; });
    var layers = [
      { key: "phase", label: "Model classification", kind: "cat", cats: PHASES,
        title: "Where the model places each economy in the cycle",
        note: "The number on a country is its reading against its own normal: 100 is normal, above 100 stronger, below 100 weaker (the scale runs 80 to 120; about 109 is one standard deviation above normal). The arrow is the direction over the last three months. Expanding = 100 or above and rising, Slowing = 100 or above and falling, Contracting = below 100 and falling, Recovering = below 100 and rising. Built from five groups of data (surveys, financial conditions, activity, trade, stocks); the site's own model: not an official determination of any country's cycle, not a recession call and not a forecast.",
        value: function (iso) { var r = by[iso]; return r && r.phase ? { cat: r.phase, text: isNum(r.cli_level) ? r.cli_level.toFixed(1) + (ARROW[r.trend] || "") : "", note: "· " + (PHASE_NAME[r.phase] || "") + ": " + readWords(r.cli_level, r.trend) } : null; } },
      { key: "level", label: "Synthetic index", kind: "div", span: 4, legend: function (v) { return (100 + v).toFixed(0); },
        title: "Each economy against its own normal (100)",
        note: "The model's reading for each economy: 100 is its own normal, above is stronger, below is weaker, bounded at 80 and 120. A synthetic model, not the official OECD indicator (that is its own layer).",
        value: function (iso) { var r = by[iso]; return r && isNum(r.cli_level) ? { v: r.cli_level - 100, text: r.cli_level.toFixed(1), note: readWords(r.cli_level, r.trend) } : null; } },
      { key: "year", label: "Change on a year", kind: "div", span: 8, legend: function (v) { return M.fmtSigned(v, 0); },
        title: "How far each reading moved over the last twelve months",
        note: "This month's reading minus the reading twelve months ago, in index points. Plus means the economy is stronger against its own normal than a year ago, minus weaker.",
        value: function (iso) { var r = by[iso]; return r && isNum(r.cli_change_12m) ? { v: r.cli_change_12m, text: M.fmtSigned(r.cli_change_12m, 1), note: "points since " + (isNum(r.cli_level_12m_ago) ? r.cli_level_12m_ago.toFixed(1) : "a year ago") } : null; } },
      { key: "change", label: "Stock market change", kind: "div", windows: [["1M", "1M"], ["3M", "3M"], ["6M", "6M"], ["1Y", "1Y"]], window: "6M", span: { "1M": 5, "3M": 8, "6M": 10, "1Y": 20 }, unit: "%",
        title: function (S) { return "Stock market change over " + CHANGE_WORD[S.win] + ", percent (the country's equity index, not the cycle model)"; },
        note: "The change of each country's stock market index over the window, in percent. It is one of the model's inputs, not the synthetic cycle index, so a country can be in recovery while its stocks fall.",
        value: function (iso, S) { var r = by[iso], v = r ? r[CHANGE[S.win]] : null; return isNum(v) ? { v: v, text: M.fmtPct(v, Math.abs(v) < 10 ? 1 : 0), note: "over " + CHANGE_WORD[S.win] } : null; } },
      { key: "pillar", label: "The five pillars", kind: "div", windows: PILLARS, windowLabel: "Pillar", window: "survey", span: 2,
        legend: function (v) { return M.fmtSigned(v, 1) + " z"; },
        title: function (S) { return "The model's " + PILLARS.filter(function (p) { return p[0] === S.win; })[0][1].toLowerCase() + " pillar, in standard deviations from each economy's own history"; },
        note: "Each pillar is the average of its features, each measured against its own history (a z-score). Plus is stronger than usual for that economy, minus weaker.",
        value: function (iso, S) { var z = pillar(iso, S.win); return isNum(z) ? { v: z, text: M.fmtSigned(z, 1), note: "standard deviations" } : null; } },
      { key: "oecd", label: "OECD leading indicator", kind: "div", span: 2, legend: function (v) { return (100 + v).toFixed(1); },
        title: "The OECD's own composite leading indicator" + (cli && cli.as_of_period ? ", " + M.monthOf(cli.as_of_period) : ""),
        note: "The OECD's amplitude-adjusted composite leading indicator (100 is the long-term trend), for the economies the OECD publishes one for. It is the official series, shown beside the model, and arrives about a month late.",
        value: function (iso) { var r = oecd[iso]; return r && !r.aggregate && isNum(r.cli) ? { v: r.cli - 100, text: r.cli.toFixed(1), note: "OECD CLI" } : null; } }
    ];
    if (!isos.some(function (iso) { return isNum(by[iso].cli_change_12m); })) layers = layers.filter(function (l) { return l.key !== "year"; });
    if (rec && rec.countries) {
      layers.push({ key: "agree", label: "Agreement", kind: "cat", cats: AGREE, labels: false,
        title: "Does other evidence agree with the model's label?",
        note: "The recession research's legacy agreement rules: the OECD indicator, port throughput and China's credit impulse set beside the model's label. The engine marks these rules unvalidated; they are diagnostics.",
        value: function (iso) { var r = recBy[iso]; return r && r.confirmation ? { cat: r.confirmation, text: "", note: r.confirmation_detail && r.confirmation_detail.note ? "· " + r.confirmation_detail.note : "" } : null; } });
      if (Object.keys(legacy).length) layers.push({ key: "legacy", label: "Legacy score", kind: "seq", span: 80, legend: function (v) { return v.toFixed(0); },
        title: "The legacy model score (diagnostic output, not a probability)",
        note: "The recession engine publishes no qualified recession probability: its decision is to abstain (WAIT), because the inherited mapping from cycle labels to a score was never validated. This layer shows that legacy score exactly as the engine keeps it under “unqualified legacy calculation”. Read it as a diagnostic, not as the chance of a recession.",
        value: function (iso) { var r = legacy[iso]; return r && isNum(r.recession_prob_pct) ? { v: r.recession_prob_pct, text: r.recession_prob_pct.toFixed(0), note: "legacy score, unvalidated" } : null; } });
    }
    var cols = [
      { k: "phase", label: "Model classification", left: true, get: function (iso) { return by[iso].phase || null; }, text: function (v) { return PHASE_NAME[v] || "–"; } },
      { k: "cli", label: "Reading (100 = normal)", get: function (iso) { return num(by[iso].cli_level); }, text: function (v) { return isNum(v) ? v.toFixed(2) : "–"; } },
      { k: "cli12", label: "Reading change on a year", tone: true, get: function (iso) { return num(by[iso].cli_change_12m); }, text: function (v) { return M.fmtSigned(v, 2); } },
      { k: "m1", label: "Stocks 1M %", tone: true, get: function (iso) { return num(by[iso].mom_change); }, text: function (v) { return M.fmtPct(v, 2); } },
      { k: "m3", label: "Stocks 3M %", tone: true, get: function (iso) { return num(by[iso].three_month_change); }, text: function (v) { return M.fmtPct(v, 2); } },
      { k: "m6", label: "Stocks 6M %", tone: true, get: function (iso) { return num(by[iso].six_month_change); }, text: function (v) { return M.fmtPct(v, 2); } },
      { k: "y1", label: "Stocks 1Y %", tone: true, get: function (iso) { return num(by[iso].yoy_change); }, text: function (v) { return M.fmtPct(v, 2); } },
      { k: "z", label: "z, 5 years", tone: true, get: function (iso) { return num(by[iso].z_5y); }, text: function (v) { return M.fmtSigned(v, 2); } }
    ].concat(PILLARS.map(function (p) { return { k: "p_" + p[0], label: p[1] + " z", tone: true, get: function (iso) { return pillar(iso, p[0]); }, text: function (v) { return M.fmtSigned(v, 2); } }; })).concat([
      { k: "oecd", label: "OECD CLI", get: function (iso) { var r = oecd[iso]; return r && isNum(r.cli) ? r.cli : null; }, text: function (v) { return isNum(v) ? v.toFixed(2) : "–"; } },
      { k: "agree", label: "Other evidence", left: true, get: function (iso) { return recBy[iso] ? recBy[iso].confirmation : null; }, text: function (v) { return v ? v.charAt(0) + v.slice(1).toLowerCase() : "–"; } },
      { k: "legacy", label: "Legacy score", get: function (iso) { return legacy[iso] ? num(legacy[iso].recession_prob_pct) : null; }, text: function (v) { return isNum(v) ? v.toFixed(1) : "–"; } },
      { k: "w", label: "Configured weight", get: function (iso) { return num(by[iso].gdp_weight); }, text: function (v) { return isNum(v) ? v.toFixed(1) : "–"; } },
      { k: "date", label: "Last observation", left: true, get: function (iso) { return by[iso].latest_date || null; } }
    ]);
    return {
      key: opts.key || "cycle", title: opts.title || "The cycle on a map", layers: layers, noneWord: "not one of the model's " + isos.length + " economies",
      source: "from the page's own documents · model built " + esc(day(cyc.generated_at)) + (rec && rec.generated_at ? " · recession research " + esc(day(rec.generated_at)) : ""),
      status: function () {
        return "<b>" + isos.length + "</b> economies · " + PHASES.map(function (p) { return "<b>" + (counts[p.k] || 0) + "</b> " + p.label.toLowerCase(); }).join(" · ") +
          " · model labels, not official cycle determinations" + (cyc.portfolio_action === "WAIT" ? " · the research holds no qualified forecast (WAIT)" : "");
      },
      countries: function () { return isos; },
      columns: function () { return cols; },
      tip: function (iso) {
        var r = by[iso], o = oecd[iso], out = [];
        if (!r) return out;
        out.push(["Reading", (isNum(r.cli_level) ? r.cli_level.toFixed(1) + " · " : "") + (PHASE_NAME[r.phase] || "–")]);
        out.push(["What it says", readWords(r.cli_level, r.trend)]);
        if (isNum(r.cli_change_12m)) out.push(["A year ago", (isNum(r.cli_level_12m_ago) ? r.cli_level_12m_ago.toFixed(1) + " · " : "") + M.fmtSigned(r.cli_change_12m, 1) + " since"]);
        out.push(["Based on", r.phase_basis === "multi-pillar" ? "five groups of economic data" : "the stock market alone (" + (r.phase_basis || "thin") + ")"]);
        out.push(["Stock market change", "1M " + M.fmtPct(r.mom_change, 1) + " · 6M " + M.fmtPct(r.six_month_change, 1) + " · 1Y " + M.fmtPct(r.yoy_change, 1)]);
        if (o && isNum(o.cli)) out.push(["OECD indicator", o.cli.toFixed(2)]);
        return out;
      },
      sheet: function (iso) {
        var r = by[iso], o = oecd[iso], g = recBy[iso], lg = legacy[iso], c = r && r.composite, h = "";
        if (!r) return null;
        h += "<div class='jwm-tiles'>" + tile("Status", PHASE_NAME[r.phase] || "–", "basis: " + (r.phase_basis || "–") + " · 3-month direction " + (r.trend || "–") + " · not an official cycle call", r.phase === "EXPANSION" || r.phase === "RECOVERY" ? 1 : -1) +
          tile("Reading", isNum(r.cli_level) ? r.cli_level.toFixed(2) : "–", readWords(r.cli_level, r.trend) + " · 80 to 120 scale") +
          (isNum(r.cli_change_12m) ? tile("Change on a year", M.fmtSigned(r.cli_change_12m, 2), "reading a year ago " + (isNum(r.cli_level_12m_ago) ? r.cli_level_12m_ago.toFixed(2) : "–"), r.cli_change_12m) : "") +
          tile("Stock market change", M.fmtPct(r.six_month_change, 2), "six months · 1M " + M.fmtPct(r.mom_change, 1) + " · 3M " + M.fmtPct(r.three_month_change, 1) + " · 1Y " + M.fmtPct(r.yoy_change, 1), r.six_month_change) +
          tile("Distance to its 200-day trend", M.fmtPct(r.dist_200ma_pct, 2), "equity source " + (r.source || "–") + " · " + day(r.latest_date), r.dist_200ma_pct) +
          (o && isNum(o.cli) ? tile("OECD leading indicator", o.cli.toFixed(2), "the official series" + (cli.as_of_period ? ", " + M.monthOf(cli.as_of_period) : "") + (isNum(o.composite_cli) ? " · model " + o.composite_cli.toFixed(2) : ""), o.cli - 100) : "") +
          (g ? tile("Other evidence", g.confirmation ? g.confirmation.charAt(0) + g.confirmation.slice(1).toLowerCase() : "–", (g.confirmation_detail && g.confirmation_detail.note) || "legacy agreement rules, unvalidated") : "") +
          (r.physical && r.physical.state ? tile("Physical trade", String(r.physical.state).charAt(0) + String(r.physical.state).slice(1).toLowerCase(), (isNum(r.physical.n_ports) ? r.physical.n_ports + " ports · median " + M.fmtPct(r.physical.median_yoy_pct, 1) + " on a year" : "") + (r.physical.worst_port ? " · weakest " + r.physical.worst_port : "")) : "") +
          (lg && isNum(lg.recession_prob_pct) ? tile("Legacy score", lg.recession_prob_pct.toFixed(1), "diagnostic output, not a probability: the engine abstains") : "") +
          tile("Configured weight", isNum(r.gdp_weight) ? r.gdp_weight.toFixed(1) : "–", "the model's nominal country weight") + "</div>";
        if (c && c.pillars) {
          h += "<table class='jwm-t' style='margin-top:6px'><thead><tr><th class='l'>Pillar</th><th>z-score</th><th>Weight</th><th>Features</th><th class='l'>What is in it</th></tr></thead><tbody>" + PILLARS.map(function (p) {
            var x = c.pillars[p[0]];
            return x ? "<tr><td class='l'>" + esc(p[1]) + "</td><td class='" + (x.z > 0 ? "jwm-pos" : x.z < 0 ? "jwm-neg" : "") + "'>" + esc(M.fmtSigned(x.z, 2)) + "</td><td>" + esc(isNum(x.weight) ? (x.weight * 100).toFixed(0) + "%" : "–") + "</td><td>" + esc(x.n) + "</td><td class='l jwm-dim'>" + esc((x.features || []).join(", ")) + "</td></tr>" : "";
          }).join("") + "</tbody></table>" +
            "<p class='jwm-note'>Composite as of " + esc(c.as_of || "–") + ": z " + esc(M.fmtSigned(c.composite_z, 2)) + " from " + esc(c.n_features) + " features · coverage/agreement heuristic " + esc(isNum(c.confidence) ? c.confidence.toFixed(2) : "–") + " (not a probability).</p>";
        }
        h += "<p style='margin:10px 0 0'><button type='button' class='jwm-hide' data-jwm-go='" + iso + "'>Every row behind it, on this page ↓</button></p>";
        return h;
      },
      boards: function () {
        return PHASES.map(function (p) {
          var rows = isos.filter(function (iso) { return by[iso].phase === p.k; }).sort(function (a, b) { return (by[b].cli_level || 0) - (by[a].cli_level || 0); });
          return { title: p.label, sub: rows.length + (rows.length === 1 ? " economy" : " economies"), rows: rows.map(function (iso) {
            return { iso: iso, name: M.nameOf(iso), text: isNum(by[iso].cli_level) ? by[iso].cli_level.toFixed(1) + (ARROW[by[iso].trend] || "") : "–", sub: (isNum(by[iso].cli_change_12m) ? "1Y " + M.fmtSigned(by[iso].cli_change_12m, 1) + " · " : "") + "stocks 6M " + M.fmtPct(by[iso].six_month_change, 1), tone: p.t };
          }) };
        });
      }
    };
  }
  DESKS.cycle = { docs: ["data/global-business-cycle.json", "data/global-recession.json", "data/oecd-cli.json"], need: 0, select: ["component-country", "recession-country"],
    model: function (cyc, rec, cli) { return cycleModel(cyc, rec, cli, { key: "cycle", title: "The business cycle on a map" }); } };
  DESKS.recession = { docs: ["data/global-business-cycle.json", "data/global-recession.json", "data/oecd-cli.json"], need: 0, select: ["recession-country", "component-country"],
    model: function (cyc, rec, cli) { return cycleModel(cyc, rec, cli, { key: "recession", title: "The recession research on a map" }); } };


  /* ================================================================================================================
     2. The money-flow engine (global-flow-desk.html): where the money in US-listed funds is going, by country
     ================================================================================================================ */
  var FLOW_PCT = { d1: 0.5, w1: 1.5, m1: 4, m3: 8, ytd: 20, y1: 25 }, FLOW_USD = { d1: 2e8, w1: 6e8, m1: 2e9, m3: 5e9, ytd: 1.2e10, y1: 1.5e10 };
  function flowsModel(doc) {
    var G = doc && doc.groups;
    if (!G || !G.countries || !G.countries.length) return null;
    var rows = {}, unknown = [], W = (doc.windows || []).map(function (w) { return [w.key, w.label]; }), WBY = {};
    (doc.windows || []).forEach(function (w) { WBY[w.key] = w; });
    G.countries.forEach(function (r) { var iso = M.iso3Of(r.id); if (iso) rows[iso] = r; else unknown.push(r.id); });
    var us = (G.segments || []).filter(function (r) { return /^Equity\b.*United States$/.test(r.id); })[0];
    if (us) rows.USA = us;
    var isos = Object.keys(rows).sort(function (a, b) { return M.nameOf(a).localeCompare(M.nameOf(b)); });
    function cell(iso, win) { var r = rows[iso]; return r && r.w ? r.w[win] : null; }
    function span(w) { var x = WBY[w]; return x ? M.dayOf(x.start) + " to " + M.dayOf(x.end) : ""; }
    function label(w) { return (WBY[w] || {}).label || w; }
    var usNote = us ? " The United States is the segment the engine calls “" + us.id + "” (" + M.fmtNum(us.n) + " funds); every other country is the equity funds with 60% or more in that country." : "";
    var about = "Shares created and redeemed in US-listed funds, valued at net asset value. It is where the money in those funds is going, not a country's whole capital account." + usNote;
    var layers = [
      { key: "pct", label: "Net flow, % of assets", kind: "div", windows: W, window: "m1", span: FLOW_PCT, unit: "%",
        title: function (S) { return "Money into and out of each country's funds over " + label(S.win) + ", as a share of their assets"; },
        note: about, value: function (iso, S) { var c = cell(iso, S.win); return c && isNum(c.pct) ? { v: c.pct, text: M.fmtPct(c.pct, Math.abs(c.pct) < 10 ? 1 : 0), note: "of assets, " + label(S.win) + " · " + M.fmtUsd(c.net, true) } : null; } },
      { key: "usd", label: "Net flow, dollars", kind: "div", scale: "sqrt", windows: W, window: "m1", span: FLOW_USD, legend: function (v) { return M.fmtUsd(v, true); },
        title: function (S) { return "Money into and out of each country's funds over " + label(S.win) + ", in dollars"; },
        note: about + " Colour deepens with the square root of the dollars, so a small market's flow still shows beside a large one's.",
        value: function (iso, S) { var c = cell(iso, S.win); return c && isNum(c.net) ? { v: c.net, text: M.fmtUsd(c.net, true).replace(" ", ""), note: "net, " + label(S.win) + " · " + M.fmtPct(c.pct, 1) + " of assets" } : null; } },
      { key: "assets", label: "Fund assets", kind: "seq", scale: "sqrt", span: 5e10, legend: function (v) { return M.fmtUsd(v); },
        title: "How much money US-listed funds hold in each country", note: about,
        value: function (iso) { var r = rows[iso]; return r && isNum(r.assets) ? { v: r.assets, text: M.fmtUsd(r.assets).replace(" ", ""), note: "in " + M.fmtNum(r.n) + (r.n === 1 ? " fund" : " funds") } : null; } }
    ];
    var cols = [{ k: "assets", label: "Fund assets", get: function (iso) { return num(rows[iso].assets); }, text: function (v) { return M.fmtUsd(v); } },
                { k: "n", label: "Funds", get: function (iso) { return num(rows[iso].n); }, text: function (v) { return M.fmtNum(v); } }];
    W.forEach(function (w) {
      cols.push({ k: "usd_" + w[0], label: w[1] + " $", tone: true, get: function (iso) { var c = cell(iso, w[0]); return c ? num(c.net) : null; }, text: function (v) { return M.fmtUsd(v, true); } });
      cols.push({ k: "pct_" + w[0], label: w[1] + " %", tone: true, get: function (iso) { var c = cell(iso, w[0]); return c ? num(c.pct) : null; }, text: function (v) { return M.fmtPct(v, 2); } });
    });
    function funds(list) {
      return list && list.length ? "<ol style='list-style:none;margin:4px 0 0;padding:0'>" + list.map(function (x) {
        return "<li style='display:flex;justify-content:space-between;gap:10px;padding:2px 0'><b style='font:600 12px ui-monospace,Menlo,monospace'>" + esc(x[0]) + "</b><span class='" + (x[1] > 0 ? "jwm-pos" : "jwm-neg") + "' style='font:12px ui-monospace,Menlo,monospace'>" + esc(M.fmtUsd(x[1], true)) + "</span></li>";
      }).join("") + "</ol>" : "<p class='jwm-dim' style='margin:4px 0 0'>None</p>";
    }
    return {
      key: "flows", title: "Where the money is going, on a map", layers: layers, noneWord: "no US-listed fund is 60% or more in it", unknown: unknown,
      source: "from the money map's own document · orders through " + esc(M.dayOf(doc.orders_through || doc.as_of)),
      status: function (S) {
        var up = 0, dn = 0, net = 0;
        isos.forEach(function (iso) { var c = cell(iso, S.win); if (c && isNum(c.net)) { if (c.net > 0) up++; else if (c.net < 0) dn++; if (iso !== "USA") net += c.net; } });
        return "<b>" + isos.length + "</b> countries · over " + esc(label(S.win)) + " (" + esc(span(S.win)) + "): <b>" + up + "</b> taking money in, <b>" + dn + "</b> losing it · net into the single-country funds outside the United States <b>" + esc(M.fmtUsd(net, true)) + "</b>";
      },
      countries: function () { return isos; },
      columns: function () { return cols; },
      tip: function (iso, S) {
        var r = rows[iso], c = cell(iso, S.win), out = [];
        if (!r) return out;
        if (c) { out.push(["In / out", M.fmtUsd(c["in"]) + " in · " + M.fmtUsd(Math.abs(c.out)) + " out"]); if (c.top_in && c.top_in[0]) out.push(["Most in", c.top_in[0][0] + " " + M.fmtUsd(c.top_in[0][1], true)]); if (c.top_out && c.top_out[0]) out.push(["Most out", c.top_out[0][0] + " " + M.fmtUsd(c.top_out[0][1], true)]); }
        out.push(["Funds", M.fmtNum(r.n) + " holding " + M.fmtUsd(r.assets)]);
        return out;
      },
      sheet: function (iso, S) {
        var r = rows[iso], c = cell(iso, S.win), h = "";
        if (!r) return null;
        h += "<p class='jwm-note' style='margin:0 0 8px'>" + esc(iso === "USA" ? "The engine's segment “" + r.id + "”: funds 70% or more in United States shares." : "Equity funds with 60% or more in " + M.nameOf(iso) + " (the engine's row “" + r.id + "”).") + " " +
          esc(M.fmtNum(r.n)) + (r.n === 1 ? " fund" : " funds") + " holding " + esc(M.fmtUsd(r.assets)) + ".</p>";
        h += "<table class='jwm-t'><thead><tr><th class='l'>Over</th><th>Net flow</th><th>% of assets</th><th>In</th><th>Out</th><th>Funds in / out</th><th>The period before</th></tr></thead><tbody>" + W.map(function (w) {
          var x = cell(iso, w[0]);
          return x ? "<tr" + (w[0] === S.win ? " style='background:#17150E'" : "") + "><td class='l'>" + esc(w[1]) + " <span class='jwm-dim'>" + esc(span(w[0])) + "</span></td><td class='" + (x.net > 0 ? "jwm-pos" : x.net < 0 ? "jwm-neg" : "") + "'>" + esc(M.fmtUsd(x.net, true)) +
            "</td><td class='" + (x.pct > 0 ? "jwm-pos" : x.pct < 0 ? "jwm-neg" : "") + "'>" + esc(M.fmtPct(x.pct, 2)) + "</td><td>" + esc(M.fmtUsd(x["in"])) + "</td><td>" + esc(M.fmtUsd(Math.abs(x.out))) + "</td><td>" + esc(x.n_in + " / " + x.n_out) +
            "</td><td class='jwm-dim'>" + esc(M.fmtUsd(x.prior, true)) + "</td></tr>" : "";
        }).join("") + "</tbody></table>";
        if (c) h += "<div class='jwm-tiles' style='grid-template-columns:repeat(auto-fit,minmax(240px,1fr))'><div class='jwm-tile'><small>Funds taking the most in, " + esc(label(S.win)) + "</small>" + funds(c.top_in) + "</div><div class='jwm-tile'><small>Funds losing the most, " + esc(label(S.win)) + "</small>" + funds(c.top_out) + "</div></div>";
        h += "<p style='margin:10px 0 0'><button type='button' class='jwm-hide' data-jwm-row='" + esc(iso === "USA" ? "segments|" + r.id : "countries|" + r.id) + "'>All of its funds, in the money map ↓</button></p>";
        return h;
      },
      boards: function (S) {
        var have = isos.filter(function (iso) { var c = cell(iso, S.win); return c && isNum(c.pct) && c.net !== 0; });
        function row(iso) { var c = cell(iso, S.win); return { iso: iso, name: M.nameOf(iso), text: M.fmtPct(c.pct, 2), sub: M.fmtUsd(c.net, true) + " · " + M.fmtNum(rows[iso].n) + (rows[iso].n === 1 ? " fund" : " funds"), tone: c.net }; }
        var inn = have.filter(function (iso) { return cell(iso, S.win).net > 0; }).sort(function (a, b) { return cell(b, S.win).pct - cell(a, S.win).pct; });
        var out = have.filter(function (iso) { return cell(iso, S.win).net < 0; }).sort(function (a, b) { return cell(a, S.win).pct - cell(b, S.win).pct; });
        var big = have.slice().sort(function (a, b) { return Math.abs(cell(b, S.win).net) - Math.abs(cell(a, S.win).net); });
        return [{ title: "Money going in", sub: inn.length + " countries, by share of assets, " + label(S.win), rows: inn.map(row) }, { title: "Money coming out", sub: out.length + " countries, " + label(S.win), rows: out.map(row) },
                { title: "The largest flows in dollars", sub: label(S.win), rows: big.map(function (iso) { var c = cell(iso, S.win); return { iso: iso, name: M.nameOf(iso), text: M.fmtUsd(c.net, true), sub: M.fmtPct(c.pct, 2) + " of assets", tone: c.net }; }) }];
      }
    };
  }
  DESKS.flows = { docs: ["data/global-flow-map.json"], model: flowsModel, first: true, hostStyle: "max-width:1900px;margin:12px auto 0;width:calc(100% - 28px)",
    hideWhen: function (doc) { var r = doc.getElementById("research-view"); return !!(r && !r.hidden); }, watch: "research-view",
    row: function (doc, key) {                                                                 // from a country's sheet to its row in the money map, which opens its funds
      var root = doc.getElementById("mm-root"), find = function () { return root && Array.prototype.filter.call(root.querySelectorAll("[data-g]"), function (e) { return e.getAttribute("data-g") === key && !e.hasAttribute("data-w"); })[0]; }, el = find();
      if (!el && root) { var more = root.querySelector("[data-open='" + key.split("|")[0] + "']"); if (more) { more.click(); el = find(); } }
      if (el) { el.scrollIntoView({ block: "center" }); el.click(); } else if (root) root.scrollIntoView({ block: "start" });
    } };


  /* ================================================================================================================
     3. Capital inflows (capital-inflows.html): who buys and sells US securities, country by country
     ================================================================================================================ */
  var CAP_SEC = [["total", "All long-term"], ["treas", "Treasury bonds"], ["bills", "Treasury bills"], ["agcy", "Agencies"], ["corp", "Corporates"], ["eqty", "Stocks"]];
  var CAP_HOLD = [["total", "All long-term"], ["all_treas", "All Treasuries"], ["treas", "Treasury bonds"], ["bills", "Treasury bills"], ["agcy", "Agencies"], ["corp", "Corporates"], ["eqty", "Stocks"]];
  var CAP_US = [["us_total", "All long-term"], ["us_bond", "Bonds"], ["us_eqty", "Stocks"]];
  var CAP_WIN = [["last", "Last month"], ["m3", "3 months"], ["m12", "12 months"]], CAP_WORD = { last: "the last month", m3: "three months", m12: "twelve months" };
  var CAP_SAY = { total: "all US long-term securities", treas: "US Treasury bonds and notes", bills: "US Treasury bills", agcy: "US agency bonds", corp: "US corporate bonds", eqty: "US stocks", all_treas: "all US Treasuries, bills and bonds",
                  us_total: "long-term securities", us_bond: "bonds", us_eqty: "stocks" };
  var CAP_SPAN = { last: 1.2e10, m3: 3e10, m12: 1e11 }, CAP_HELD = { total: 3e12, all_treas: 1e12, treas: 1e12, bills: 2e11, agcy: 2.5e11, corp: 5e11, eqty: 2e12 };
  function spark(values, months, opts) {                                                     // one bar a month; what is missing is a gap, never a zero
    opts = opts || {};
    var W = 560, H = 96, n = values.length, have = values.filter(isNum), max = Math.max.apply(null, have.map(Math.abs).concat([1e-9])), lo = opts.line ? Math.min.apply(null, have) : 0, hi = opts.line ? Math.max.apply(null, have) : 0, h = "", i, v, x, y, pts = [];
    if (!have.length) return "";
    h += "<svg viewBox='0 0 " + W + " " + H + "' preserveAspectRatio='none' style='width:100%;height:96px;display:block' role='img' aria-label='" + esc(opts.label || "") + "'>";
    if (opts.line) {
      for (i = 0; i < n; i++) if (isNum(values[i])) pts.push((i / (n - 1) * W).toFixed(1) + "," + (H - 6 - (values[i] - lo) / ((hi - lo) || 1) * (H - 12)).toFixed(1));
      h += "<polyline fill='none' stroke='#F0B429' stroke-width='1.6' vector-effect='non-scaling-stroke' points='" + pts.join(" ") + "'/>";
    } else {
      h += "<line x1='0' y1='" + H / 2 + "' x2='" + W + "' y2='" + H / 2 + "' stroke='#3A3628' stroke-width='1' vector-effect='non-scaling-stroke'/>";
      for (i = 0; i < n; i++) {
        v = values[i];
        if (!isNum(v)) continue;
        x = i * (W / n) + 1; y = Math.abs(v) / max * (H / 2 - 4);
        h += "<rect x='" + x.toFixed(1) + "' y='" + (v >= 0 ? H / 2 - y : H / 2).toFixed(1) + "' width='" + (W / n - 2).toFixed(1) + "' height='" + Math.max(0.6, y).toFixed(1) + "' fill='" + (v >= 0 ? "#089981" : "#f23645") + "'><title>" + esc(M.monthOf(months[i]) + ": " + (opts.fmt ? opts.fmt(v) : v)) + "</title></rect>";
      }
    }
    return h + "</svg><div class='jwm-dim' style='display:flex;justify-content:space-between;font-size:11px'><span>" + esc(M.monthOf(months[0])) + "</span><span>" + esc(M.monthOf(months[n - 1])) + "</span></div>";
  }
  function capitalModel(doc) {
    if (!doc || !doc.countries || !doc.countries.length) return null;
    var by = {}, U = 1e6, groups = doc.groups || [];
    doc.countries.forEach(function (c) { if (c.iso3 && !c.late) by[c.iso3] = c; });
    var lateBy = {};
    (doc.late || []).forEach(function (x) { if (x.iso3) lateBy[x.iso3] = x; });
    var isos = Object.keys(by).sort(function (a, b) { return M.nameOf(a).localeCompare(M.nameOf(b)); });
    function flow(iso, key, win) { var f = by[iso] && by[iso].flows[key], v = f ? f[win] : null; return isNum(v) ? v * U : null; }
    function held(iso, key, field) { var h = by[iso] && by[iso].holdings[key], v = h ? h[field] : null; return isNum(v) ? (field === "pct12" ? v : v * U) : null; }
    function word(list, key) { var i; for (i = 0; i < list.length; i++) if (list[i][0] === key) return list[i][1]; return key; }
    var month = M.monthOf(doc.as_of), residence = " The Treasury records a purchase against the country where the buyer is legally resident, so money managed in the Cayman Islands, Luxembourg, Ireland, Belgium or London appears there and not where its owner lives.";
    function usdText(v) { return M.fmtUsd(v, true).replace(" ", ""); }
    var layers = [
      { key: "buy", label: "Foreign buying of US securities", kind: "div", scale: "sqrt", modes: CAP_SEC, modeLabel: "Of", mode: "total", windows: CAP_WIN, window: "m12",
        span: function (w, md) { return CAP_SPAN[w] * (md === "total" ? 1 : 0.6); }, legend: function (v) { return M.fmtUsd(v, true); },
        title: function (S) { return "Net buying of " + CAP_SAY[S.mode] + " by each country's investors, " + CAP_WORD[S.win] + " to " + month; },
        note: "Green is net buying, red net selling, at market value. Colour deepens with the square root of the dollars." + residence,
        value: function (iso, S) { var v = flow(iso, S.mode, S.win); return isNum(v) ? { v: v, text: usdText(v), note: "net, " + CAP_WORD[S.win] } : null; } },
      { key: "hold", label: "What they hold", kind: "seq", scale: "sqrt", modes: CAP_HOLD, modeLabel: "Of", mode: "all_treas", span: function (w, md) { return CAP_HELD[md] || 1e12; }, legend: function (v) { return M.fmtUsd(v); },
        title: function (S) { var p = CAP_SAY[S.mode]; return p.charAt(0).toUpperCase() + p.slice(1) + " held by each country's investors at the end of " + month; },
        note: "Holdings at market value." + residence,
        value: function (iso, S) { var v = held(iso, S.mode, "last"); return isNum(v) ? { v: v, text: M.fmtUsd(v).replace(" ", ""), note: "held" } : null; } },
      { key: "holdchg", label: "Holdings, 12-month change", kind: "div", modes: CAP_HOLD, modeLabel: "Of", mode: "all_treas", span: 25, unit: "%",
        title: function (S) { return "Change in each country's holdings of " + CAP_SAY[S.mode] + " over twelve months to " + month; },
        note: "The change in what is held includes price changes as well as buying and selling." + residence,
        value: function (iso, S) { var v = held(iso, S.mode, "pct12"); return isNum(v) ? { v: v, text: M.fmtPct(v, Math.abs(v) < 10 ? 1 : 0), note: "over twelve months · " + M.fmtUsd(held(iso, S.mode, "chg12"), true) } : null; } },
      { key: "us", label: "US buying abroad", kind: "div", scale: "sqrt", modes: CAP_US, modeLabel: "Of", mode: "us_total", windows: CAP_WIN, window: "m12", span: function (w) { return CAP_SPAN[w] * 0.5; }, legend: function (v) { return M.fmtUsd(v, true); },
        title: function (S) { return "US investors' net buying of each country's " + CAP_SAY[S.mode] + ", " + CAP_WORD[S.win] + " to " + month; },
        note: "The other direction: money leaving the United States for each country's securities. Green is US investors buying there, red selling.",
        value: function (iso, S) { var v = flow(iso, S.mode, S.win); return isNum(v) ? { v: v, text: usdText(v), note: "net, " + CAP_WORD[S.win] } : null; } }
    ];
    function cols(S) {
      var out = [], sec = S.layer === "us" ? CAP_US : S.layer === "buy" ? CAP_SEC : null;
      if (sec) {
        CAP_WIN.forEach(function (w) { out.push({ k: S.mode + "_" + w[0], label: word(sec, S.mode) + ", " + w[1].toLowerCase(), tone: true, get: function (iso) { return flow(iso, S.mode, w[0]); }, text: function (v) { return M.fmtUsd(v, true); } }); });
        out.push({ k: S.mode + "_prior", label: "The 12 months before", tone: true, get: function (iso) { return flow(iso, S.mode, "prior12"); }, text: function (v) { return M.fmtUsd(v, true); } });
        sec.forEach(function (x) { if (x[0] !== S.mode) out.push({ k: x[0] + "_m12", label: x[1] + ", 12 months", tone: true, get: function (iso) { return flow(iso, x[0], "m12"); }, text: function (v) { return M.fmtUsd(v, true); } }); });
      } else {
        out.push({ k: "h_" + S.mode, label: word(CAP_HOLD, S.mode) + " held", get: function (iso) { return held(iso, S.mode, "last"); }, text: function (v) { return M.fmtUsd(v); } });
        out.push({ k: "h3_" + S.mode, label: "Change, 3 months", tone: true, get: function (iso) { return held(iso, S.mode, "chg3"); }, text: function (v) { return M.fmtUsd(v, true); } });
        out.push({ k: "h12_" + S.mode, label: "Change, 12 months", tone: true, get: function (iso) { return held(iso, S.mode, "chg12"); }, text: function (v) { return M.fmtUsd(v, true); } });
        out.push({ k: "hp_" + S.mode, label: "Change, 12 months %", tone: true, get: function (iso) { return held(iso, S.mode, "pct12"); }, text: function (v) { return M.fmtPct(v, 1); } });
        CAP_HOLD.forEach(function (x) { if (x[0] !== S.mode) out.push({ k: "h_" + x[0], label: x[1] + " held", get: function (iso) { return held(iso, x[0], "last"); }, text: function (v) { return M.fmtUsd(v); } }); });
      }
      return out;
    }
    function grid(head, rows) {
      return "<table class='jwm-t'><thead><tr>" + head.map(function (x, i) { return "<th" + (i ? "" : " class='l'") + ">" + esc(x) + "</th>"; }).join("") + "</tr></thead><tbody>" + rows.map(function (r) {
        return "<tr>" + r.map(function (c, i) { return i ? "<td class='" + (c[1] > 0 ? "jwm-pos" : c[1] < 0 ? "jwm-neg" : "") + "'>" + esc(c[0]) + "</td>" : "<td class='l'>" + esc(c) + "</td>"; }).join("") + "</tr>";
      }).join("") + "</tbody></table>";
    }
    function money(v, signed) { return [M.fmtUsd(v, signed), signed ? v : 0]; }
    return {
      key: "capital", title: "Who is buying and selling US securities, on a map", layers: layers, noneWord: "the Treasury publishes no current series for it", blankWord: "its last month is older than " + month,
      source: "the Treasury's by-country series, from the file your capital-inflows engine keeps · data for " + esc(month) + (doc.source && doc.source.sent ? " · sent by the Treasury " + esc(M.dayOf(String(doc.source.sent).slice(0, 10))) : ""),
      blank: function (iso) { return lateBy[iso] ? "the Treasury's last month for it is " + M.monthOf(lateBy[iso].last) : ""; },
      status: function (S) {
        var up = 0, dn = 0, key = S.layer === "us" ? S.mode : S.layer === "buy" ? S.mode : "total", win = S.win || "m12";
        isos.forEach(function (iso) { var v = flow(iso, key, win); if (isNum(v)) { if (v > 0) up++; else if (v < 0) dn++; } });
        var g = groups.filter(function (x) { return x.name === "Grand Total"; })[0], gt = g && g.flows && g.flows.total;
        return "<b>" + isos.length + "</b> countries · data for <b>" + esc(month) + "</b> · over " + esc(CAP_WORD[win]) + ": <b>" + up + "</b> net buyers, <b>" + dn + "</b> net sellers" +
          (gt && isNum(gt.m12) ? " · all foreign investors, all long-term securities, twelve months: <b>" + esc(M.fmtUsd(gt.m12 * U, true)) + "</b>" : "") +
          (doc.checks && doc.checks.grand_total_matches_research ? " · the grand total agrees with your research engine's" : "");
      },
      countries: function () { return isos; },
      columns: cols,
      tip: function (iso, S) {
        var out = [], key = S.layer === "us" ? "us_total" : S.layer === "buy" ? S.mode : "total";
        if (!by[iso]) return out;
        out.push([S.layer === "us" ? "US buying there" : "Net buying", "month " + M.fmtUsd(flow(iso, key, "last"), true) + " · 3M " + M.fmtUsd(flow(iso, key, "m3"), true) + " · 12M " + M.fmtUsd(flow(iso, key, "m12"), true)]);
        if (isNum(held(iso, "all_treas", "last"))) out.push(["Treasuries held", M.fmtUsd(held(iso, "all_treas", "last")) + " (" + M.fmtPct(held(iso, "all_treas", "pct12"), 1) + " on a year)"]);
        if (isNum(held(iso, "total", "last"))) out.push(["All long-term held", M.fmtUsd(held(iso, "total", "last"))]);
        return out;
      },
      sheet: function (iso) {
        var c = by[iso], h = "";
        if (!c) return null;
        h += "<p class='jwm-note' style='margin:0 0 8px'>The Treasury's row “" + esc(c.name) + "” (code " + esc(c.code) + "), " + esc(month) + ". Net purchases and holdings at market value.</p>";
        h += "<div class='jwm-tiles'>" + tile("Net buying of US securities, 12 months", M.fmtUsd(flow(iso, "total", "m12"), true), "the 12 months before " + M.fmtUsd(flow(iso, "total", "prior12"), true) + " · last month " + M.fmtUsd(flow(iso, "total", "last"), true), flow(iso, "total", "m12")) +
          tile("All Treasuries held", M.fmtUsd(held(iso, "all_treas", "last") != null ? held(iso, "all_treas", "last") : held(iso, "treas", "last")), held(iso, "all_treas", "last") != null ? "12 months " + M.fmtUsd(held(iso, "all_treas", "chg12"), true) + " (" + M.fmtPct(held(iso, "all_treas", "pct12"), 1) + ")" : "bonds and notes only: the Treasury gives no bills figure for it") +
          tile("US stocks, 12 months", M.fmtUsd(flow(iso, "eqty", "m12"), true), "held " + M.fmtUsd(held(iso, "eqty", "last")), flow(iso, "eqty", "m12")) +
          tile("US investors buying there, 12 months", M.fmtUsd(flow(iso, "us_total", "m12"), true), "they hold " + M.fmtUsd(held(iso, "us_total", "last")) + " of its securities", flow(iso, "us_total", "m12")) + "</div>";
        h += "<h4 style='margin:10px 0 4px;font:700 13px Inter,system-ui,sans-serif'>Its investors' net buying of US securities</h4>" + grid(["", "Last month", "3 months", "12 months", "The 12 before", "Held now", "Held, 12-month change"], CAP_SEC.map(function (x) {
          return [x[1], money(flow(iso, x[0], "last"), true), money(flow(iso, x[0], "m3"), true), money(flow(iso, x[0], "m12"), true), money(flow(iso, x[0], "prior12"), true), money(held(iso, x[0], "last")), money(held(iso, x[0], "chg12"), true)];
        }));
        h += "<h4 style='margin:12px 0 4px;font:700 13px Inter,system-ui,sans-serif'>US investors' net buying of its securities</h4>" + grid(["", "Last month", "3 months", "12 months", "The 12 before"], CAP_US.map(function (x) {
          return [x[1], money(flow(iso, x[0], "last"), true), money(flow(iso, x[0], "m3"), true), money(flow(iso, x[0], "m12"), true), money(flow(iso, x[0], "prior12"), true)];
        }));
        if (c.hist && c.hist.f_total) h += "<div class='jwm-tiles' style='grid-template-columns:repeat(auto-fit,minmax(300px,1fr));margin-top:10px'><div class='jwm-tile'><small>Net buying of all US long-term securities, month by month</small>" +
          spark(c.hist.f_total.map(function (v) { return isNum(v) ? v * U : null; }), doc.months, { fmt: function (v) { return M.fmtUsd(v, true); }, label: "monthly net buying" }) + "</div>" +
          (c.hist.h_all_treas || c.hist.h_total ? "<div class='jwm-tile'><small>" + (c.hist.h_all_treas ? "All Treasuries held" : "All US long-term securities held") + ", month by month</small>" + spark((c.hist.h_all_treas || c.hist.h_total).map(function (v) { return isNum(v) ? v * U : null; }), doc.months, { line: true, label: "holdings" }) + "</div>" : "") + "</div>";
        h += "<p style='margin:10px 0 0'><button type='button' class='jwm-hide' data-jwm-scroll='cards'>The grand totals and their evidence, on this page ↓</button></p>";
        return h;
      },
      boards: function (S) {
        var key = S.mode, list, name = S.layer === "us" ? word(CAP_US, key) : S.layer === "buy" ? word(CAP_SEC, key) : word(CAP_HOLD, key);
        function rowsOf(get, fmt, sub) { return isos.map(function (iso) { return [iso, get(iso)]; }).filter(function (x) { return isNum(x[1]); }).map(function (x) { return { iso: x[0], name: M.nameOf(x[0]), v: x[1], text: fmt(x[1]), sub: sub ? sub(x[0]) : "", tone: x[1] }; }); }
        if (S.layer === "buy" || S.layer === "us") {
          list = rowsOf(function (iso) { return flow(iso, key, S.win); }, function (v) { return M.fmtUsd(v, true); }, function (iso) { return "the 12 months before " + M.fmtUsd(flow(iso, key, "prior12"), true); });
          return [{ title: S.layer === "us" ? "Where US investors bought most" : "Largest net buyers", sub: name + ", " + CAP_WORD[S.win], rows: list.filter(function (r) { return r.v > 0; }).sort(function (a, b) { return b.v - a.v; }) },
                  { title: S.layer === "us" ? "Where US investors sold most" : "Largest net sellers", sub: name + ", " + CAP_WORD[S.win], rows: list.filter(function (r) { return r.v < 0; }).sort(function (a, b) { return a.v - b.v; }) }];
        }
        list = rowsOf(function (iso) { return held(iso, key, "last"); }, function (v) { return M.fmtUsd(v); }, function (iso) { return "12 months " + M.fmtUsd(held(iso, key, "chg12"), true) + " (" + M.fmtPct(held(iso, key, "pct12"), 1) + ")"; }).map(function (r) { r.tone = 0; return r; });
        var chg = rowsOf(function (iso) { return held(iso, key, "chg12"); }, function (v) { return M.fmtUsd(v, true); }, function (iso) { return M.fmtPct(held(iso, key, "pct12"), 1) + " · holds " + M.fmtUsd(held(iso, key, "last")); });
        return [{ title: "Largest holders", sub: name, rows: list.sort(function (a, b) { return b.v - a.v; }) }, { title: "Holdings up most, 12 months", sub: name, rows: chg.filter(function (r) { return r.v > 0; }).sort(function (a, b) { return b.v - a.v; }) },
                { title: "Holdings down most, 12 months", sub: name, rows: chg.filter(function (r) { return r.v < 0; }).sort(function (a, b) { return a.v - b.v; }) }];
      },
      extra: function (S) {
        var key = S.layer === "us" ? S.mode : S.layer === "buy" ? S.mode : "total", rows = groups.filter(function (g) { return g.flows && g.flows[key] && !/^(Held by|Issued by|U\.S\. |Fund Shares|Asset-Backed)/.test(g.name); });
        if (!rows.length) return "";
        return "<h4>The Treasury's own totals and groups <span>" + esc(S.layer === "us" ? word(CAP_US, key) : word(CAP_SEC, key)) + " · never added to the countries above</span></h4><div class='jwm-scroll' style='max-height:300px'>" +
          grid(["", "Last month", "3 months", "12 months", "The 12 before"], rows.map(function (g) { var f = g.flows[key]; function u(v) { return isNum(v) ? v * U : null; } return [g.name, money(u(f.last), true), money(u(f.m3), true), money(u(f.m12), true), money(u(f.prior12), true)]; })) + "</div>";
      }
    };
  }
  DESKS.capital = { docs: ["data/capital-inflows-countries.json"], model: capitalModel, scroll: true };


  /* ================================================================================================================
     4. Trade and shipping (port-cargo.html, physical-trade.html): ports, chokepoints, countries
     ================================================================================================================ */
  var DIR = [["export", "Exports"], ["import", "Imports"]], DIR_WORD = { export: "exports", import: "imports" };
  var CALL_WIN = [["yoy", "Against a year ago"], ["pre", "Against the 358 days before"]], CALL_WORD = { yoy: "the same seven days a year ago", pre: "the 358 days before" };
  function tons(v) { return isNum(v) ? (v >= 1e6 ? M.fmtNum(v / 1e6, 2) + " m t" : v >= 1e3 ? M.fmtNum(v / 1e3, v >= 1e5 ? 0 : 1) + " k t" : M.fmtNum(v, 0) + " t") : "–"; }
  function tradeModel(doc, opts) {
    if (!doc || !doc.cargo || !doc.calls || !(doc.cargo.ports || []).length) return null;
    opts = opts || {};
    var C = doc.cargo, K = doc.calls, by = {}, other = [], PORT = {}, ports = [], STR = {}, CALL = {}, maxE = 1, maxI = 1, maxS = 1, maxC = 1;
    (C.countries || []).forEach(function (c) { if (M.COUNTRIES[c.iso3]) by[c.iso3] = c; else other.push(c.iso3); });
    var isos = Object.keys(by).sort(function (a, b) { return M.nameOf(a).localeCompare(M.nameOf(b)); });
    (C.ports || []).forEach(function (r) {
      var o = { id: r[0], name: r[1], iso3: r[2], lon: r[3], lat: r[4], export: { now: r[5], before: r[6], pct: r[7] }, import: { now: r[8], before: r[9], pct: r[10] }, last: r[11] };
      PORT[o.id] = o; ports.push(o);
      if (o.export.now > maxE) maxE = o.export.now;
      if (o.import.now > maxI) maxI = o.import.now;
    });
    (K.chokepoints || []).forEach(function (x) { STR[x.id] = x; if (x.now > maxS) maxS = x.now; });
    (K.ports || []).forEach(function (x) { CALL["c:" + x.id] = x; if (x.now > maxC) maxC = x.now; });
    var day = M.dayOf(doc.as_of.cargo), W = C.window || {}, span7 = W.now ? M.dayOf(W.now[0]) + " to " + M.dayOf(W.now[1]) : "", world = C.world || {};
    function callVal(x, win) { var v = win === "pre" ? x.vs_preceding : x.yoy; return isNum(v) ? { v: v, text: M.fmtPct(v, Math.abs(v) < 10 ? 1 : 0) } : null; }
    var cargoNote = "Estimated shipment weight from ship tracking (IMF PortWatch): the mean of the seven days " + span7 + " against the mean of the 28 days before. It is not customs trade value, and it is not adjusted for season or holidays.";
    var layers = [
      { key: "country", label: "Cargo by country", kind: "div", span: 30, unit: "%", modes: DIR, modeLabel: "Direction", mode: "export",
        title: function (S) { return "Change in each country's estimated " + DIR_WORD[S.mode] + " by sea, the last seven days against the 28 before"; }, note: cargoNote + " A country with one or two ports can swing a long way on a single ship.",
        value: function (iso, S) { var c = by[iso], l = c && c[S.mode]; return l && isNum(l.pct) ? { v: l.pct, text: M.fmtPct(l.pct, Math.abs(l.pct) < 10 ? 1 : 0), note: DIR_WORD[S.mode] + " · " + tons(l.now) + " a day · " + (l.ports || c.ports) + " ports" } : null; } },
      { key: "ports", label: "Every port", kind: "div", dotsOnly: true, span: 50, unit: "%", modes: DIR, modeLabel: "Direction", mode: "export", labels: false,
        title: function (S) { return "Every port's estimated " + DIR_WORD[S.mode] + ": size is tons a day, colour the change against the 28 days before"; }, note: cargoNote + " A grey dot is a port where the earlier window was zero, so no change is defined.",
        counts: function (P) { return M.fmtNum(P.dots) + " ports with cargo"; }, value: function () { return null; } },
      { key: "straits", label: "Chokepoints", kind: "div", dotsOnly: true, span: 30, unit: "%", windows: CALL_WIN, windowLabel: "Compare", window: "yoy", labels: false,
        title: function (S) { return "Vessel calls at the world's chokepoints, the last seven days against " + CALL_WORD[S.win]; },
        note: "Ships passing each strait or canal a day (IMF PortWatch), seven days to " + M.dayOf(doc.as_of.calls_chokepoints) + ". Size is calls a day. A change in vessel calls is not a change in tons or in trade value.",
        counts: function (P) { return P.dots + " chokepoints"; }, value: function () { return null; } },
      { key: "calls", label: "Vessel calls at ports", kind: "div", dotsOnly: true, span: 40, unit: "%", windows: CALL_WIN, windowLabel: "Compare", window: "yoy", labels: false,
        title: function (S) { return "Vessel calls at the ports the PortWatch engine follows, the last seven days against " + CALL_WORD[S.win]; },
        note: "Port calls a day at " + (K.ports || []).length + " ports, seven days to " + M.dayOf(doc.as_of.calls_ports) + ". The engine follows a list of named ports, not every port in the world.",
        counts: function (P) { return P.dots + " ports"; }, value: function () { return null; } }
    ];
    if (opts.first) layers.sort(function (a, b) { return (a.key === opts.first ? -1 : 0) - (b.key === opts.first ? -1 : 0); });
    function portRows(list, mode, n) {
      return list.slice(0, n || list.length).map(function (o) { return { dot: o.id, name: o.name, text: M.fmtPct(o[mode].pct, 1), sub: M.nameOf(o.iso3) + " · " + tons(o[mode].now) + " a day", tone: o[mode].pct }; });
    }
    function callRows(list, win) { return list.map(function (x) { var v = win === "pre" ? x.vs_preceding : x.yoy; return { dot: x.lon == null ? null : (STR[x.id] ? x.id : "c:" + x.id), name: x.name, text: M.fmtPct(v, 1), sub: M.fmtNum(x.now, 1) + " calls a day" + (x.country ? " · " + x.country : ""), tone: v }; }); }
    function callsSheet(x, what) {
      return "<p class='jwm-note' style='margin:0 0 8px'>" + esc(what) + ", vessel calls a day. Last observation " + esc(M.dayOf(x.last)) + ".</p><div class='jwm-tiles'>" +
        tile("The last seven days", isNum(x.now) ? M.fmtNum(x.now, 1) : "–", "calls a day") + tile("The same seven days a year ago", isNum(x.prior_year) ? M.fmtNum(x.prior_year, 1) : "–", isNum(x.yoy) ? M.fmtPct(x.yoy, 1) + " on a year" : "no change is defined (" + (x.yoy_status || "") + ")", x.yoy) +
        tile("The 358 days before", isNum(x.preceding) ? M.fmtNum(x.preceding, 1) : "–", isNum(x.vs_preceding) ? M.fmtPct(x.vs_preceding, 1) + " against them" : "", x.vs_preceding) + tile("The 30 days before", isNum(x.previous_30d) ? M.fmtNum(x.previous_30d, 1) : "–", "calls a day") + "</div>";
    }
    return {
      key: opts.key || "trade", title: opts.title || "Trade and shipping on a map", layers: layers, dotWord: "ports", noneWord: "no port in PortWatch's catalogue", blankWord: "no change defined",
      blank: function (iso, S) { var c = by[iso], l = c && c[S.mode || "export"]; return l && !isNum(l.pct) ? "no change is defined: its " + DIR_WORD[S.mode || "export"] + " were zero in the 28 days before" : ""; },
      source: "from your port-cargo and PortWatch engines' documents · cargo to " + esc(day) + " · chokepoints to " + esc(M.dayOf(doc.as_of.calls_chokepoints)),
      status: function () {
        return "<b>" + M.fmtNum(ports.length) + "</b> ports in <b>" + isos.length + "</b> countries · seven days to <b>" + esc(day) + "</b> against the 28 before: world exports <b>" + esc(M.fmtPct((world.export || {}).pct, 2)) +
          "</b>, imports <b>" + esc(M.fmtPct((world.import || {}).pct, 2)) + "</b> · <b>" + (K.chokepoints || []).length + "</b> chokepoints · research measurements, not a forecast";
      },
      countries: function () { return isos; },
      columns: function () {
        return [{ k: "ep", label: "Exports, change %", tone: true, get: function (iso) { return num(by[iso].export.pct); }, text: function (v) { return M.fmtPct(v, 1); } },
                { k: "en", label: "Exports, t/day", get: function (iso) { return num(by[iso].export.now); }, text: function (v) { return isNum(v) ? M.fmtNum(v) : "–"; } },
                { k: "ip", label: "Imports, change %", tone: true, get: function (iso) { return num(by[iso].import.pct); }, text: function (v) { return M.fmtPct(v, 1); } },
                { k: "in", label: "Imports, t/day", get: function (iso) { return num(by[iso].import.now); }, text: function (v) { return isNum(v) ? M.fmtNum(v) : "–"; } },
                { k: "n", label: "Ports", get: function (iso) { return num(by[iso].ports); }, text: function (v) { return isNum(v) ? String(v) : "–"; } }];
      },
      tip: function (iso) {
        var c = by[iso];
        return c ? [["Exports", M.fmtPct(c.export.pct, 1) + " · " + tons(c.export.now) + " a day"], ["Imports", M.fmtPct(c.import.pct, 1) + " · " + tons(c.import.now) + " a day"], ["Ports", String(c.ports)]] : [];
      },
      dots: function (S) {
        if (S.layer === "ports") {
          var mx = S.mode === "import" ? maxI : maxE;
          return ports.filter(function (o) { return o[S.mode].now > 0 || o[S.mode].before > 0; }).map(function (o) { return { id: o.id, lon: o.lon, lat: o.lat, size: o[S.mode].now / mx, kind: "div", span: 50, val: isNum(o[S.mode].pct) ? { v: o[S.mode].pct } : null }; });
        }
        if (S.layer === "straits") return (K.chokepoints || []).filter(function (x) { return x.lon != null; }).map(function (x) { return { id: x.id, lon: x.lon, lat: x.lat, size: 0.25 + 0.75 * (x.now || 0) / maxS, kind: "div", span: 30, val: callVal(x, S.win), ring: true, label: x.name.replace(/ (Strait|Canal|Channel|Passage)$/, "") }; });
        if (S.layer === "calls") return (K.ports || []).filter(function (x) { return x.lon != null; }).map(function (x) { return { id: "c:" + x.id, lon: x.lon, lat: x.lat, size: 0.15 + 0.85 * (x.now || 0) / maxC, kind: "div", span: 40, val: callVal(x, S.win) }; });
        return [];
      },
      dotName: function (id) { return STR[id] ? STR[id].name : CALL[id] ? CALL[id].name : PORT[id] ? PORT[id].name : id; },
      dotTip: function (id, S) {
        var x = STR[id] || CALL[id], o = PORT[id];
        if (x) return { name: x.name, lines: [["Calls a day", M.fmtNum(x.now, 1) + " · a year ago " + (isNum(x.prior_year) ? M.fmtNum(x.prior_year, 1) : "–")], ["On a year", M.fmtPct(x.yoy, 1)], ["Against the 358 days before", M.fmtPct(x.vs_preceding, 1)]].concat(x.country ? [["Country", x.country]] : []) };
        if (o) return { name: o.name, lines: [["Country", M.nameOf(o.iso3)], ["Exports", tons(o.export.now) + " a day · " + (isNum(o.export.pct) ? M.fmtPct(o.export.pct, 1) : "no change defined")], ["Imports", tons(o.import.now) + " a day · " + (isNum(o.import.pct) ? M.fmtPct(o.import.pct, 1) : "no change defined")]] };
        return null;
      },
      dotSheet: function (id) {
        var x = STR[id] || CALL[id], o = PORT[id];
        if (x) return callsSheet(x, STR[id] ? "A chokepoint" : "A port" + (x.country ? " in " + x.country : ""));
        if (!o) return null;
        return "<p class='jwm-note' style='margin:0 0 8px'>A port in " + esc(M.nameOf(o.iso3)) + " (PortWatch " + esc(o.id) + "). Estimated shipment weight, last observation " + esc(M.dayOf(o.last)) + ".</p><div class='jwm-tiles'>" +
          tile("Exports, last seven days", tons(o.export.now) + " a day", "the 28 days before " + tons(o.export.before) + " · " + (isNum(o.export.pct) ? M.fmtPct(o.export.pct, 1) : "no change defined"), o.export.pct) +
          tile("Imports, last seven days", tons(o.import.now) + " a day", "the 28 days before " + tons(o.import.before) + " · " + (isNum(o.import.pct) ? M.fmtPct(o.import.pct, 1) : "no change defined"), o.import.pct) + "</div>";
      },
      sheet: function (iso) {
        var c = by[iso], mine;
        if (!c) return null;
        mine = ports.filter(function (o) { return o.iso3 === iso; }).sort(function (a, b) { return (b.export.now + b.import.now) - (a.export.now + a.import.now); });
        return "<div class='jwm-tiles'>" + tile("Exports by sea, last seven days", M.fmtPct(c.export.pct, 1), tons(c.export.now) + " a day · the 28 days before " + tons(c.export.before) + " · " + (c.export.ports || c.ports) + " ports", c.export.pct) +
          tile("Imports by sea, last seven days", M.fmtPct(c.import.pct, 1), tons(c.import.now) + " a day · the 28 days before " + tons(c.import.before) + " · " + (c.import.ports || c.ports) + " ports", c.import.pct) + "</div>" +
          "<h4 style='margin:10px 0 4px;font:700 13px Inter,system-ui,sans-serif'>Its " + mine.length + " ports, largest first</h4><div class='jwm-scroll' style='max-height:320px'><table class='jwm-t'><thead><tr><th class='l'>Port</th><th>Exports, t/day</th><th>Change</th><th>Imports, t/day</th><th>Change</th></tr></thead><tbody>" +
          mine.map(function (o) { function pc(v) { return "<td class='" + (v > 0 ? "jwm-pos" : v < 0 ? "jwm-neg" : "") + "'>" + esc(isNum(v) ? M.fmtPct(v, 1) : "–") + "</td>"; }
            return "<tr data-dot='" + esc(o.id) + "'><td class='l'>" + esc(o.name) + "</td><td>" + esc(M.fmtNum(o.export.now)) + "</td>" + pc(o.export.pct) + "<td>" + esc(M.fmtNum(o.import.now)) + "</td>" + pc(o.import.pct) + "</tr>"; }).join("") + "</tbody></table></div>";
      },
      boards: function (S) {
        var list, mode = S.mode || "export";
        if (S.layer === "country") {
          list = isos.filter(function (iso) { var l = by[iso][mode]; return isNum(l.pct) && (l.ports || by[iso].ports) >= 5; }).map(function (iso) { var l = by[iso][mode]; return { iso: iso, name: M.nameOf(iso), v: l.pct, text: M.fmtPct(l.pct, 1), sub: tons(l.now) + " a day · " + (l.ports || by[iso].ports) + " ports", tone: l.pct }; });
          return [{ title: "Cargo rising most", sub: DIR_WORD[mode] + ", countries with five ports or more", rows: list.filter(function (r) { return r.v > 0; }).sort(function (a, b) { return b.v - a.v; }) },
                  { title: "Cargo falling most", sub: DIR_WORD[mode] + ", countries with five ports or more", rows: list.filter(function (r) { return r.v < 0; }).sort(function (a, b) { return a.v - b.v; }) },
                  { title: "The largest by weight", sub: DIR_WORD[mode] + ", tons a day", rows: isos.filter(function (iso) { return by[iso][mode].now > 0; }).sort(function (a, b) { return by[b][mode].now - by[a][mode].now; }).map(function (iso) { var l = by[iso][mode]; return { iso: iso, name: M.nameOf(iso), text: tons(l.now), sub: M.fmtPct(l.pct, 1) + " against the 28 days before", tone: 0 }; }) }];
        }
        if (S.layer === "ports") {
          var big = ports.filter(function (o) { return o[mode].now > 0; }).sort(function (a, b) { return b[mode].now - a[mode].now; }), moved = big.slice(0, 300).filter(function (o) { return isNum(o[mode].pct); });
          return [{ title: "The largest ports", sub: DIR_WORD[mode] + ", tons a day", rows: big.slice(0, 60).map(function (o) { return { dot: o.id, name: o.name, text: tons(o[mode].now), sub: M.nameOf(o.iso3) + " · " + (isNum(o[mode].pct) ? M.fmtPct(o[mode].pct, 1) : "no change defined"), tone: 0 }; }) },
                  { title: "Rising most among the 300 largest", sub: DIR_WORD[mode], rows: portRows(moved.filter(function (o) { return o[mode].pct > 0; }).sort(function (a, b) { return b[mode].pct - a[mode].pct; }), mode, 60) },
                  { title: "Falling most among the 300 largest", sub: DIR_WORD[mode], rows: portRows(moved.filter(function (o) { return o[mode].pct < 0; }).sort(function (a, b) { return a[mode].pct - b[mode].pct; }), mode, 60) }];
        }
        var src = S.layer === "straits" ? (K.chokepoints || []) : (K.ports || []), f = S.win === "pre" ? "vs_preceding" : "yoy", have = src.filter(function (x) { return isNum(x[f]); });
        return [{ title: "Busier", sub: "against " + CALL_WORD[S.win || "yoy"], rows: callRows(have.filter(function (x) { return x[f] > 0; }).sort(function (a, b) { return b[f] - a[f]; }), S.win) },
                { title: "Quieter", sub: "against " + CALL_WORD[S.win || "yoy"], rows: callRows(have.filter(function (x) { return x[f] < 0; }).sort(function (a, b) { return a[f] - b[f]; }), S.win) },
                { title: "The busiest", sub: "calls a day", rows: src.filter(function (x) { return isNum(x.now); }).sort(function (a, b) { return b.now - a.now; }).map(function (x) { return { dot: x.lon == null ? null : (STR[x.id] ? x.id : "c:" + x.id), name: x.name, text: M.fmtNum(x.now, 1), sub: isNum(x[f]) ? M.fmtPct(x[f], 1) : "no change defined", tone: 0 }; }) }];
      },
      extra: function () {
        var N = doc.notices || [];
        if (!N.length) return "";
        return "<h4>PortWatch's own disruption notices <span>newest first · as PortWatch words them; your research engine marks these labels unvalidated</span></h4><div class='jwm-scroll' style='max-height:260px'><table class='jwm-t'><thead><tr><th class='l'>Notice</th><th class='l'>Where</th><th class='l'>From</th><th class='l'>To</th><th>Ports named</th></tr></thead><tbody>" +
          N.map(function (n) { return "<tr><td class='l'>" + esc(n.title || n.name) + "</td><td class='l jwm-dim'>" + esc(n.country || "–") + "</td><td class='l'>" + esc(M.dayOf(n.from)) + "</td><td class='l'>" + esc(n.to ? M.dayOf(n.to) : "still open") + "</td><td>" + esc(n.ports == null ? "–" : n.ports) + "</td></tr>"; }).join("") + "</tbody></table></div>";
      }
    };
  }
  DESKS.trade = { docs: ["data/trade-map.json"], model: function (d) { return tradeModel(d, { key: "trade", title: "Cargo, ports and chokepoints on a map", first: "country" }); } };
  DESKS.physical = { docs: ["data/trade-map.json"], model: function (d) { return tradeModel(d, { key: "physical", title: "Shipping on a map: chokepoints, ports, cargo", first: "straits" }); } };


  /* ================================================================================================================
     5. World Bank and IMF data (data.html): pick any indicator and see the world
     ================================================================================================================ */
  var WD = "data/world-data/", WD_RECENT = 6;
  var WD_CSS = ".jwm-pick:empty{display:none}.jwd{display:flex;flex-wrap:wrap;gap:10px 14px;align-items:flex-end;margin:0 0 12px}.jwd-f{display:flex;flex-direction:column;gap:5px;min-width:0;flex:0 1 420px}" +
    ".jwd-f small{font:600 10px/1 ui-monospace,Menlo,monospace;letter-spacing:.12em;text-transform:uppercase;color:#8d8672}.jwd select,.jwd input{background:#17150E;color:#e8e2d4;border:1px solid #3A3628;border-radius:8px;" +
    "padding:8px 10px;font:13px Inter,system-ui,sans-serif;max-width:100%;width:100%;box-sizing:border-box}.jwd select:focus,.jwd input:focus{outline:2px solid #F0B429;outline-offset:1px}.jwd-grow{flex:1 1 300px}" +
    ".jwd-hits{flex:1 1 100%;max-height:320px;overflow:auto;border:1px solid #3A3628;border-radius:8px;background:#12100B}.jwd-hits button{display:block;width:100%;text-align:left;background:none;border:0;" +
    "border-bottom:1px solid #26231a;color:#e8e2d4;padding:8px 10px;cursor:pointer;font:13px Inter,system-ui,sans-serif}.jwd-hits button:hover,.jwd-hits button:focus{background:#1d1a12}" +
    ".jwd-hits small{display:block;color:#8d8672;font-size:11px;margin-top:2px}.jwd-hits p{margin:0;padding:8px 10px;color:#8d8672;font-size:12px}.jwd-say{flex:1 1 100%;margin:0;color:#b5ad99;font-size:12px}.jwd-say:empty{display:none}";
  function wdKey(src, id) { return WD + src + "/" + String(id).replace(/[^A-Za-z0-9._-]/g, function (c) { var h = c.charCodeAt(0).toString(16); return "~" + (h.length < 2 ? "0" + h : h); }) + ".json"; }
  function quant(sorted, p) { if (!sorted.length) return null; var i = (sorted.length - 1) * p, lo = Math.floor(i), hi = Math.ceil(i); return sorted[lo] + (sorted[hi] - sorted[lo]) * (i - lo); }
  function yearOf(p) { return +String(p).slice(0, 4); }
  /* hand the drawn line to the chart-view switch (Value / % chg / YoY %) once the sheet is in the page */
  var wdSeq = 0;
  function wdHand(key, periods, vals) {
    try {
      if (typeof document === "undefined" || typeof setTimeout !== "function" || periods.length < 6) return;
      var x = periods.map(function (p) { var s = String(p), m = /^(\d{4})-?M(\d{2})$/.exec(s); return m ? m[1] + "-" + m[2] : s; }), y = vals.map(function (v) { return isNum(v) ? v : null; });
      setTimeout(function () { try { var box = document.querySelector("div[data-jhcm-k='" + key + "']"), W = typeof window !== "undefined" ? window : null; if (W && box && box.querySelector("svg")) (W.__jhcmQ = W.__jhcmQ || []).push([box, { x: x, series: [y], colors: ["#F0B429"] }]); } catch (e) {} }, 0);
    } catch (e) {}
  }
  /* one line over every period a figure exists for; a gap stays a gap; projections are drawn dashed */
  function wdLine(periods, vals, from, fig) {
    var W = 1000, H = 190, L = 64, R = 10, T = 12, B = 22, pts = [], lo = Infinity, hi = -Infinity, i, n = periods.length, d = "", dp = "", open = false, x, y;
    for (i = 0; i < n; i++) if (isNum(vals[i])) { pts.push(i); if (vals[i] < lo) lo = vals[i]; if (vals[i] > hi) hi = vals[i]; }
    if (pts.length < 2) return "";
    if (hi === lo) { hi += 1; lo -= 1; }
    function X(k) { return L + (W - L - R) * (n === 1 ? 0.5 : k / (n - 1)); }
    function Y(v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); }
    for (i = 0; i < n; i++) {
      if (!isNum(vals[i])) { open = false; continue; }
      x = X(i).toFixed(1); y = Y(vals[i]).toFixed(1);
      if (from != null && i > from) dp += (dp ? "L" : "M" + X(from).toFixed(1) + " " + Y(vals[from]).toFixed(1) + "L") + x + " " + y;
      else { d += (open ? "L" : "M") + x + " " + y; open = true; }
    }
    var key = "wd" + (++wdSeq); wdHand(key, periods, vals);
    return "<div data-jhcm-k='" + key + "'><svg viewBox='0 0 " + W + " " + H + "' class='jwd-line' role='img' aria-label='History' style='width:100%;height:auto;display:block;margin:8px 0 2px'>" +
      (lo < 0 && hi > 0 ? "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#3A3628' stroke-width='1'/>" : "") +
      "<path d='" + d + "' fill='none' stroke='#F0B429' stroke-width='2' stroke-linejoin='round'/>" + (dp ? "<path d='" + dp + "' fill='none' stroke='#F0B429' stroke-width='2' stroke-dasharray='4 4' stroke-linejoin='round'/>" : "") +
      "<text x='" + (L - 8) + "' y='" + (T + 4) + "' font-size='11' fill='#8d8672' text-anchor='end'>" + esc(fig(hi)) + "</text><text x='" + (L - 8) + "' y='" + (H - B + 3) + "' font-size='11' fill='#8d8672' text-anchor='end'>" + esc(fig(lo)) + "</text>" +
      "<text x='" + X(pts[0]).toFixed(1) + "' y='" + (H - 5) + "' font-size='11' fill='#8d8672'>" + esc(periods[pts[0]]) + "</text><text x='" + X(pts[pts.length - 1]).toFixed(1) + "' y='" + (H - 5) + "' font-size='11' fill='#8d8672' text-anchor='end'>" + esc(periods[pts[pts.length - 1]]) + "</text></svg></div>";
  }
  function worldModel(doc, ctx) {
    if (!doc || !doc.periods || !doc.periods.length || !doc.rows) return null;
    ctx = ctx || {};
    var P = doc.periods, n = P.length, name = doc.name || doc.id, imf = doc.src === "imf", mult = 1, R = {}, off = [], code, i;
    var pct = /%|percent/i.test(name) && !/\bindex\b/i.test(name), usd = !pct && !/ per US\$/i.test(name) && /US\$|U\.S\. dollars|international \$|international dollars/i.test(name);
    var perYear = doc.freq === "Q" ? 4 : doc.freq === "M" ? 12 : 1, places = ctx.places || {};
    // the IMF's SCALE attribute says how it displays a series (9: in billions); the figures in its file are in units, and are shown as they are
    for (code in doc.rows) { if (M.COUNTRIES[code]) R[code] = doc.rows[code]; else off.push(code); }
    var isos = Object.keys(R).sort(function (a, b) { return M.nameOf(a).localeCompare(M.nameOf(b)); });
    if (!isos.length) return null;
    function any(k) { for (var j = 0; j < isos.length; j++) if (isNum(R[isos[j]][k])) return true; return false; }
    var nowYear = doc.projection_from ? +doc.projection_from - 1 : (yearOf(doc.updated || "") || ctx.year || new Date().getFullYear()), base = -1;
    for (i = n - 1; i >= 0; i--) if (yearOf(P[i]) <= nowYear && any(i)) { base = i; break; }
    if (base < 0) for (i = n - 1; i >= 0; i--) if (any(i)) { base = i; break; }
    if (base < 0) return null;
    var from = Math.max(0, base - WD_RECENT + 1), proj = imf && doc.projection_from ? P.indexOf(String(doc.projection_from)) : -1;
    function val(iso, k) { var v = R[iso] ? R[iso][k] : null; return isNum(v) ? v * mult : null; }
    function latest(iso) { for (var k = base; k >= from; k--) if (isNum(val(iso, k))) return { i: k, v: val(iso, k) }; return null; }
    function at(iso, win) { if (win === "latest" || !win) return latest(iso); var k = P.indexOf(win), v = k < 0 ? null : val(iso, k); return isNum(v) ? { i: k, v: v } : null; }
    function fig(v) {
      if (!isNum(v)) return "–";
      var a = Math.abs(v), s = v < 0 ? "−" : "";
      if (pct) return s + M.fmtNum(a, a < 10 ? 2 : 1) + "%";
      if (a >= 1e12) return s + (usd ? "$" : "") + M.fmtNum(a / 1e12, 2) + " tn";
      if (a >= 1e9) return s + (usd ? "$" : "") + M.fmtNum(a / 1e9, a >= 1e11 ? 0 : 1) + " bn";
      if (a >= 1e6) return s + (usd ? "$" : "") + M.fmtNum(a / 1e6, a >= 1e8 ? 0 : 1) + " m";
      return s + (usd ? "$" : "") + M.fmtNum(a, a >= 1e4 ? 0 : a >= 100 ? (usd ? 0 : 1) : a >= 1 ? 2 : 3);
    }
    function chgText(d) { return !isNum(d) ? "–" : pct ? (d > 0 ? "+" : d < 0 ? "−" : "") + M.fmtNum(d, Math.abs(d) < 10 ? 2 : 1) + " pts" : M.fmtPct(d, Math.abs(d) < 10 ? 1 : 0); }
    function change(iso, years) {
      var cur = latest(iso), j, prev, d;
      if (!cur) return null;
      j = cur.i - years * perYear; prev = j >= 0 ? val(iso, j) : null;
      if (!isNum(prev)) return null;
      d = pct ? cur.v - prev : (prev > 0 ? (cur.v / prev - 1) * 100 : null);
      return isNum(d) ? { v: d, i: cur.i, j: j } : null;
    }
    var newest = isos.map(function (iso) { var x = latest(iso); return x ? x.v : null; }).filter(isNum).sort(function (a, b) { return a - b; });
    var neg = newest.filter(function (v) { return v < 0; }).length, div = newest.length > 0 && neg / newest.length >= 0.08, lo = 0, hi = 1, root = false, span;
    if (div) span = quant(newest.map(Math.abs).sort(function (a, b) { return a - b; }), 0.92) || 1;
    else {
      lo = quant(newest, 0.04); hi = quant(newest, 0.96);
      if (!isNum(lo)) { lo = 0; hi = 1; }
      if (lo >= 0 && lo < 0.3 * hi) lo = 0;
      if (hi <= lo) hi = lo + (Math.abs(lo) || 1);
      root = lo === 0 && quant(newest, 0.5) < 0.12 * hi;
      span = hi - lo;
    }
    var wins = [["latest", "Newest each has"]], k, spans = {};
    for (k = base; k >= from; k--) wins.push([P[k], P[k]]);
    [10, 20].forEach(function (y) { var j = base - y * perYear; if (j >= 0 && j < from && any(j)) wins.push([P[j], P[j]]); });
    for (k = base + 1; k < n && k <= base + 6; k++) if (any(k)) wins.push([P[k], P[k] + (proj >= 0 && k >= proj ? " proj." : "")]);
    if (n - 1 > base + 6 && any(n - 1)) wins.push([P[n - 1], P[n - 1] + (proj >= 0 ? " proj." : "")]);
    var yrs = perYear === 1 ? [[1, "1 year"], [5, "5 years"], [10, "10 years"]] : [[1, "1 year"], [5, "5 years"]];
    function chgSpan(win) {
      if (spans[win] == null) { var a = isos.map(function (iso) { var c = change(iso, +win); return c ? Math.abs(c.v) : null; }).filter(isNum).sort(function (x, y) { return x - y; }); spans[win] = quant(a, 0.9) || 1; }
      return spans[win];
    }
    function period(win) { return win === "latest" || !win ? "each economy's newest figure, " + (from === base ? P[base] : P[from] + " to " + P[base]) : win + (proj >= 0 && P.indexOf(win) >= proj ? " (IMF projection)" : ""); }
    var note = (doc.note ? String(doc.note).slice(0, 460) + (String(doc.note).length > 460 ? "…" : "") : "") + (doc.org && !imf ? " Source: " + String(doc.org).slice(0, 170) + (String(doc.org).length > 170 ? "…" : "") : "");
    var who = imf ? "IMF World Economic Outlook" : "World Bank" + (doc.database ? ", " + doc.database : ""), others = doc.others || {}, onames = doc.names || {};
    function oname(c) { return onames[c] || (places[c] && places[c][0]) || c; }
    function rankOf(iso) { var x = latest(iso), above = 0; if (!x) return null; isos.forEach(function (o) { var y = latest(o); if (y && y.v > x.v) above++; }); return [above + 1, newest.length]; }
    function ord(k) { var s = ["th", "st", "nd", "rd"], v = k % 100; return k + (s[(v - 20) % 10] || s[v] || s[0]); }
    var layers = [
      { key: "level", label: "The figure", kind: div ? "div" : "seq", scale: root ? "sqrt" : null, span: span, windows: wins, window: "latest", windowLabel: "Period",
        legend: function (v) { return div ? (v > 0 ? "+" : "") + fig(v) : fig(lo + v); },
        title: function (S) { return name + " · " + period(S.win); }, note: note,
        value: function (iso, S) { var x = at(iso, S.win); return x ? { v: div ? x.v : x.v - lo, text: fig(x.v), note: S.win === "latest" || !S.win ? "for " + P[x.i] : "" } : null; } },
      { key: "change", label: "Change", kind: "div", span: function (win) { return chgSpan(win || "5"); }, windows: yrs.map(function (y) { return [String(y[0]), y[1]]; }), window: perYear === 1 ? "5" : "1", windowLabel: "Over",
        legend: function (v) { return chgText(v); },
        title: function (S) { return "Change in " + name + " over " + (S.win === "1" ? "one year" : S.win + " years") + ", to each economy's newest figure"; },
        note: (pct ? "In percentage points: the newest figure less the figure that many years before." : "In percent of the figure that many years before. Where that figure is zero or negative no percent is defined.") + " Each economy is measured to its own newest figure, " + P[from] + " to " + P[base] + ".",
        value: function (iso, S) { var c = change(iso, +(S.win || 5)); return c ? { v: c.v, text: chgText(c.v), note: P[c.j] + " to " + P[c.i] } : null; } }
    ];
    return {
      key: "worlddata", title: "World Bank and IMF data on a map", layers: layers, noneWord: "not in this data set", blankWord: "no figure for this period", doc: { src: doc.src, id: doc.id, name: name },
      source: "from your World Bank and IMF banks · " + esc(who) + (doc.updated ? " · " + (imf ? "published " : "the file of ") + esc(M.dayOf(doc.updated)) : ""),
      status: function () {
        var nb = isos.filter(function (iso) { return isNum(val(iso, base)); }).length;
        return "<b>" + esc(name) + "</b> · <b>" + isos.length + "</b> economies on the map · " + esc(P[0]) + " to " + esc(P[n - 1]) + " · <b>" + nb + "</b> have a figure for " + esc(P[base]) +
          (proj >= 0 ? " · from <b>" + esc(doc.projection_from) + "</b> on, the IMF's projections" : "") + (doc.freq === "Q" ? " · quarterly" : doc.freq === "M" ? " · monthly" : "");
      },
      countries: function () { return isos; },
      blank: function (iso, S) { return S.layer === "level" && R[iso] && !at(iso, S.win) ? "no figure for " + (S.win === "latest" || !S.win ? P[from] + " to " + P[base] : S.win) : ""; },
      columns: function () {
        return [{ k: "v", label: "Newest", get: function (iso) { var x = latest(iso); return x ? x.v : null; }, text: fig, tone: div },
                { k: "p", label: "Period", get: function (iso) { var x = latest(iso); return x ? x.i : null; }, text: function (v) { return isNum(v) ? P[v] : "–"; } }].concat(yrs.map(function (y) {
                  return { k: "c" + y[0], label: "Change, " + y[1], tone: true, get: function (iso) { var c = change(iso, y[0]); return c ? c.v : null; }, text: chgText };
                }));
      },
      tip: function (iso) {
        var x = latest(iso), out = [];
        if (x) out.push(["Newest", fig(x.v) + " (" + P[x.i] + ")"]);
        yrs.forEach(function (y) { var c = change(iso, y[0]); if (c) out.push([y[1], chgText(c.v)]); });
        return out;
      },
      sheet: function (iso) {
        if (!R[iso]) return null;
        var x = latest(iso), rk = rankOf(iso), w = others.WLD || others.G001, h, rows = [], vals = R[iso].map(function (v) { return isNum(v) ? v * mult : null; }), shown = 0, kk;
        h = "<p class='jwm-note' style='margin:0 0 8px'>" + esc(name) + " · " + esc(who) + ".</p><div class='jwm-tiles'>" +
          tile("Newest figure", x ? fig(x.v) : "–", x ? "for " + P[x.i] + (rk ? " · " + ord(rk[0]) + " highest of " + rk[1] : "") : "none for " + P[from] + " to " + P[base], div && x ? x.v : 0) +
          yrs.map(function (y) { var c = change(iso, y[0]); return tile("Change over " + y[1], c ? chgText(c.v) : "–", c ? P[c.j] + " to " + P[c.i] : "no figure that far back", c ? c.v : 0); }).join("") +
          (w && x && isNum(w[x.i]) ? tile(others.WLD ? "World" : "World (IMF)", fig(w[x.i] * mult), "for " + P[x.i]) : "") + "</div>" +
          wdLine(P, vals, proj > 0 ? Math.max(0, proj - 1) : null, fig) + (proj >= 0 ? "<p class='jwm-note' style='margin:0 0 6px'>Dashed from " + esc(doc.projection_from) + ": the IMF's projections.</p>" : "");
        for (kk = n - 1; kk >= 0 && shown < 14; kk--) if (isNum(vals[kk])) { rows.push("<tr><td class='l'>" + esc(P[kk]) + (proj >= 0 && kk >= proj ? " <span class='jwm-dim'>proj.</span>" : "") + "</td><td>" + esc(fig(vals[kk])) + "</td></tr>"); shown++; }
        return h + "<div class='jwm-scroll' style='max-height:240px'><table class='jwm-t'><thead><tr><th class='l'>Period</th><th>Figure</th></tr></thead><tbody>" + rows.join("") + "</tbody></table></div>";
      },
      boards: function (S) {
        var list;
        if (S.layer === "change") {
          list = isos.map(function (iso) { var c = change(iso, +(S.win || 5)); return c ? { iso: iso, name: M.nameOf(iso), v: c.v, text: chgText(c.v), sub: P[c.j] + " to " + P[c.i], tone: c.v } : null; }).filter(Boolean);
          return [{ title: "Rising most", sub: "over " + (S.win === "1" ? "one year" : (S.win || 5) + " years"), rows: list.filter(function (r) { return r.v > 0; }).sort(function (a, b) { return b.v - a.v; }) },
                  { title: "Falling most", sub: "over " + (S.win === "1" ? "one year" : (S.win || 5) + " years"), rows: list.filter(function (r) { return r.v < 0; }).sort(function (a, b) { return a.v - b.v; }) }];
        }
        list = isos.map(function (iso) { var x = at(iso, S.win); return x ? { iso: iso, name: M.nameOf(iso), v: x.v, text: fig(x.v), sub: S.win === "latest" || !S.win ? "for " + P[x.i] : "", tone: div ? x.v : 0 } : null; }).filter(Boolean);
        return [{ title: "Highest", sub: period(S.win), rows: list.slice().sort(function (a, b) { return b.v - a.v; }) }, { title: "Lowest", sub: period(S.win), rows: list.slice().sort(function (a, b) { return a.v - b.v; }) }];
      },
      extra: function () {
        var keys = Object.keys(others).sort(function (a, b) { return oname(a).localeCompare(oname(b)); }), rows;
        function newestOf(v) { for (var q = base; q >= from; q--) if (isNum(v[q])) return q; return -1; }
        rows = keys.map(function (c) { var q = newestOf(others[c]); return q < 0 ? "" : "<tr><td class='l'>" + esc(oname(c)) + "</td><td class='l jwm-dim'>" + esc(c) + "</td><td>" + esc(fig(others[c][q] * mult)) + "</td><td class='l'>" + esc(P[q]) + "</td></tr>"; })
          .concat(off.map(function (c) { var q = newestOf(doc.rows[c]); return q < 0 ? "" : "<tr><td class='l'>" + esc(oname(c)) + " <span class='jwm-dim'>(an economy the map has no place for)</span></td><td class='l jwm-dim'>" + esc(c) + "</td><td>" + esc(fig(doc.rows[c][q] * mult)) + "</td><td class='l'>" + esc(P[q]) + "</td></tr>"; })).filter(Boolean);
        if (!rows.length) return "";
        return "<h4>" + (imf ? "The IMF's country groups" : "The World Bank's aggregates and other rows") + " <span>as the source prints them · kept apart: never coloured, never added to the economies</span></h4><div class='jwm-scroll' style='max-height:260px'>" +
          "<table class='jwm-t'><thead><tr><th class='l'>Row</th><th class='l'>Code</th><th>Newest</th><th class='l'>Period</th></tr></thead><tbody>" + rows.join("") + "</tbody></table></div>";
      }
    };
  }
  /* the chooser: a short list to open with, and a search over every indicator that has a document */
  function worldStart(docs, win) {
    var idx = docs[0], doc = win.document, ctx, ctl = null, cur = null, list = null, listP = null, timer = null, box = null;
    if (!idx || !idx.featured || !idx.featured.length) return Promise.resolve(null);
    ctx = { places: idx.places || {}, year: new Date().getFullYear() };
    if (!doc.getElementById("jwd-css")) { var st = doc.createElement("style"); st.id = "jwd-css"; st.textContent = WD_CSS; doc.head.appendChild(st); }
    function fetchJson(key) { return win.fetch("/" + key, { cache: "no-cache" }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; }); }
    function featured(src, id) { var hit = null; idx.featured.forEach(function (g) { g.items.forEach(function (it) { if (it[0] === src && it[1] === id) hit = it; }); }); return hit; }
    function first() {
      var want = null, m, pref = null;
      try { m = /[?&]ind=([^&#]+)/.exec(win.location.search || ""); if (m) want = decodeURIComponent(m[1]); } catch (e) { want = null; }
      try { pref = win.localStorage.getItem("jh.world-map.worlddata.ind"); } catch (e2) { pref = null; }
      want = want || pref;
      if (want && want.indexOf(":") > 0) return { src: want.slice(0, want.indexOf(":")) === "imf" ? "imf" : "wb", id: want.slice(want.indexOf(":") + 1) };
      return featured("imf", "PCPIPCH") ? { src: "imf", id: "PCPIPCH" } : { src: idx.featured[0].items[0][0], id: idx.featured[0].items[0][1] };
    }
    function load(src, id, file) { return fetchJson(file ? WD + file : wdKey(src, id)).then(function (d) { var m = d ? worldModel(d, ctx) : null; if (m) m.pick = pick; return m; }); }
    function say(text) { var p = box && box.querySelector("[data-jwd-say]"); if (p) p.textContent = text || ""; }
    function options() {
      var h = idx.featured.map(function (g) {
        return "<optgroup label='" + esc(g.title) + "'>" + g.items.map(function (it) { return "<option value='" + esc(it[0] + ":" + it[1]) + "'" + (cur && cur.src === it[0] && cur.id === it[1] ? " selected" : "") + ">" + esc(it[2]) + "</option>"; }).join("") + "</optgroup>";
      }).join("");
      if (cur && !featured(cur.src, cur.id)) h = "<optgroup label='From the full list'><option value='" + esc(cur.src + ":" + cur.id) + "' selected>" + esc(cur.name) + "</option></optgroup>" + h;
      return h;
    }
    function show(src, id, file) {
      say("Reading " + id + "…");
      return load(src, id, file).then(function (m) {
        if (!m) { say("That indicator's figures could not be read just now."); return false; }
        cur = m.doc; say("");
        if (ctl) ctl.setModel(m);
        if (box) box.querySelector("[data-jwd-sel]").innerHTML = options();
        try { win.localStorage.setItem("jh.world-map.worlddata.ind", src + ":" + id); } catch (e) { /* private mode: the choice simply is not kept */ }
        try { var u = new win.URL(win.location.href); u.searchParams.set("ind", src + ":" + id); win.history.replaceState(null, "", u.toString()); } catch (e2) { /* the address stays as it was */ }
        return true;
      });
    }
    function hits(q) {
      var el = box.querySelector("[data-jwd-hits]"), words = q.toLowerCase().split(/\s+/).filter(Boolean), found, more;
      if (!words.length) { el.hidden = true; el.innerHTML = ""; return; }
      el.hidden = false;
      if (!list) { el.innerHTML = "<p>Reading the list of indicators…</p>"; return; }
      found = list.filter(function (r) { var t = r.t; for (var j = 0; j < words.length; j++) if (t.indexOf(words[j]) < 0) return false; return true; }).sort(function (a, b) { return b.r[6] - a.r[6] || a.r[2].localeCompare(b.r[2]); });
      more = found.length - 40;
      el.innerHTML = found.length ? found.slice(0, 40).map(function (x) {
        var r = x.r;
        return "<button type='button' data-jwd-go='" + esc(r[0] + ":" + r[1]) + "' data-jwd-file='" + esc(r[9]) + "'>" + esc(r[2]) + "<small>" + (r[0] === "imf" ? "IMF World Economic Outlook" : "World Bank") + " · " + esc(r[1]) + " · " + esc(r[4]) + " to " + esc(r[5]) +
          " · " + r[6] + " economies" + (r[3] === "Q" ? " · quarterly" : "") + "</small></button>";
      }).join("") + (more > 0 ? "<p>" + M.fmtNum(more) + " more match: add a word to narrow them.</p>" : "") : "<p>No indicator's name or code has all of those words.</p>";
    }
    function needList() {
      if (!listP) listP = fetchJson((idx.list && idx.list.key) || WD + "list.json").then(function (d) {
        list = d && d.rows ? d.rows.map(function (r) { return { r: r, t: (r[2] + " " + r[1]).toLowerCase() }; }) : [];
        var f = box && box.querySelector("[data-jwd-find]"); if (f && f.value) hits(f.value);
      });
      return listP;
    }
    function pick(el, c) {
      ctl = c; box = el;
      el.innerHTML = "<div class='jwd'><label class='jwd-f'><small>Indicator</small><select data-jwd-sel aria-label='Indicator'>" + options() + "</select></label>" +
        "<label class='jwd-f jwd-grow'><small>Or search all " + M.fmtNum((idx.counts || {}).indicators || 0) + " indicators</small><input type='search' data-jwd-find placeholder='reserves, life expectancy, external debt, a code…' autocomplete='off' aria-label='Search every indicator'></label>" +
        "<div class='jwd-hits' data-jwd-hits hidden></div><p class='jwd-say' data-jwd-say role='status'></p></div>";
      el.addEventListener("change", function (e) { if (e.target.matches && e.target.matches("[data-jwd-sel]")) { var v = e.target.value, at = v.indexOf(":"); show(v.slice(0, at), v.slice(at + 1)); } });
      el.addEventListener("input", function (e) {
        if (!e.target.matches || !e.target.matches("[data-jwd-find]")) return;
        var q = e.target.value; needList(); win.clearTimeout(timer); timer = win.setTimeout(function () { hits(q); }, 120);
      });
      el.addEventListener("focusin", function (e) { if (e.target.matches && e.target.matches("[data-jwd-find]")) needList(); });
      el.addEventListener("click", function (e) {
        var b = e.target.closest ? e.target.closest("[data-jwd-go]") : null, v, at;
        if (!b) return;
        e.stopPropagation(); v = b.getAttribute("data-jwd-go"); at = v.indexOf(":");
        show(v.slice(0, at), v.slice(at + 1), b.getAttribute("data-jwd-file")).then(function (ok) { if (ok) { var f = box.querySelector("[data-jwd-find]"); f.value = ""; hits(""); } });
      });
    }
    var f0 = first();
    return load(f0.src, f0.id).then(function (m) {
      if (m) { cur = m.doc; return m; }
      var d = featured("imf", "PCPIPCH") ? ["imf", "PCPIPCH"] : idx.featured[0].items[0];                 // a remembered indicator that is gone: open the default
      return load(d[0], d[1]).then(function (m2) { if (m2) cur = m2.doc; return m2; });
    });
  }
  DESKS.worlddata = { docs: [WD + "index.json"], start: worldStart, model: function () { return null; } };


  /* ================================================================================================================
     6. Geopolitical news research (geo-risk.html): the page's own table of country observations, drawn
     The research engine's document is 8 MB and the page reads it uncached; the map does not download it a second
     time.  It draws the table the page itself has validated and rendered, under that table's own column names.
     ================================================================================================================ */
  function cellNum(t) { var s = String(t == null ? "" : t).replace(/,/g, "").replace(/%$/, "").trim(); return s !== "" && isFinite(+s) ? +s : null; }
  function geoPage(doc) {
    var t = doc.querySelector("#geo-countries table"), count = doc.getElementById("geo-country-count"), m, wait = doc.querySelector("#geo-authority ~ p"), status = doc.getElementById("geo-status");
    if (!t || !t.tHead || !t.tBodies[0] || !t.tBodies[0].rows.length) return null;
    m = /^(\d+) of (\d+) countries/.exec(count ? count.textContent : "");
    if (!m || m[1] !== m[2]) return null;                                                      // a filtered table is not the whole table
    return { head: Array.prototype.map.call(t.tHead.rows[0].cells, function (c) { return c.textContent.trim(); }),
             rows: Array.prototype.map.call(t.tBodies[0].rows, function (r) { return Array.prototype.map.call(r.cells, function (c) { return c.textContent.trim(); }); }),
             limits: wait ? wait.textContent.trim() : "", status: status ? status.textContent.trim() : "", said: count.textContent.trim() };
  }
  function geoModel(pg) {
    if (!pg || !pg.head || pg.head.length < 6 || !pg.rows.length) return null;
    var H = pg.head, by = {}, names = {}, isos, max = {}, COLS = [1, 2, 3, 4, 5];
    pg.rows.forEach(function (r) { var iso = M.iso3Of(r[0]); if (iso) { by[iso] = r; names[iso] = r[0]; } });
    isos = Object.keys(by).sort(function (a, b) { return M.nameOf(a).localeCompare(M.nameOf(b)); });
    if (!isos.length) return null;
    COLS.forEach(function (c) { max[c] = 0; isos.forEach(function (iso) { var v = cellNum(by[iso][c]); if (v > max[c]) max[c] = v; }); });
    function cell(iso, c) { var v = by[iso] ? cellNum(by[iso][c]) : null; return isNum(v) ? { v: v, text: by[iso][c] } : null; }
    var note = (pg.limits ? pg.limits + " " : "") + "The map draws the table on this page, under its own column names: counts of headlines, never a measure of risk.";
    return {
      key: "georisk", title: "Country mentions in the news corpus on a map", noneWord: "not one of the countries the engine follows", blankWord: "no figure in the page's table", names: names,
      source: "the table on this page, from your geopolitical news research engine · research abstention",
      layers: [
        { key: "groups", label: "Title groups", kind: "seq", scale: "sqrt", windows: [["24", H[1]], ["48", H[2]]], window: "24", windowLabel: "Window", span: function (win) { return max[win === "48" ? 2 : 1] || 1; },
          legend: function (v) { return M.fmtNum(v, 0); }, title: function (S) { return H[S.win === "48" ? 2 : 1] + " naming each country"; }, note: note,
          value: function (iso, S) { return cell(iso, S.win === "48" ? 2 : 1); } },
        { key: "terms", label: H[4], kind: "seq", scale: "sqrt", span: max[4] || 1, legend: function (v) { return M.fmtNum(v, 0); }, title: H[4] + " for each country", note: note, value: function (iso) { return cell(iso, 4); } },
        { key: "share", label: H[5], kind: "seq", span: Math.max(10, max[5] || 0), legend: function (v) { return M.fmtNum(v, 0) + "%"; }, title: H[5] + ": " + H[4].toLowerCase() + " as a share of " + H[2].toLowerCase(), note: note, value: function (iso) { return cell(iso, 5); } }
      ],
      status: function () { return "<b>" + isos.length + "</b> countries the engine follows · " + esc(pg.said) + (pg.status ? " · " + esc(pg.status.split(" · ")[0]) : "") + " · <b>WAIT</b>: no stress ranking, no forecast"; },
      countries: function () { return isos; },
      blank: function (iso, S) { return by[iso] && !this.layers.filter(function (l) { return l.key === S.layer; })[0].value(iso, S) ? "the page's table has no figure here" : ""; },
      columns: function () { return COLS.map(function (c) { return { k: "c" + c, label: H[c], get: function (iso) { return cellNum(by[iso][c]); }, text: function (v) { return isNum(v) ? M.fmtNum(v, c === 5 ? 1 : 0) + (c === 5 ? "%" : "") : "–"; } }; }); },
      tip: function (iso) { return by[iso] ? COLS.slice(0, 4).map(function (c) { return [H[c], by[iso][c]]; }) : []; },
      sheet: function (iso) {
        var r = by[iso];
        if (!r) return null;
        return "<p class='jwm-note' style='margin:0 0 8px'>As the page's table prints it for " + esc(r[0]) + ". " + esc(H[6] || "") + ": " + esc(r[6] || "–") + ".</p><div class='jwm-tiles'>" +
          COLS.map(function (c) { return tile(H[c], r[c], ""); }).join("") + "</div><p style='margin:10px 0 0'><button type='button' class='jwm-btn' data-jwm-go='" + esc(iso) + "'>Its dated headlines, on this page</button></p>";
      }
    };
  }
  DESKS.georisk = { docs: [], page: geoPage, model: geoModel, select: ["geo-country"], goValue: function (iso, model) { return (model.names || {})[iso] || iso; } };

  /* ================================================================================================================
     7. BIS cross-border claims (bis-crossborder.html, eurodollar.html): international banks' claims on each country
     ================================================================================================================ */
  function bisModel(doc, opts) {
    if (!doc || !doc.by_counterparty || !doc.by_counterparty.length) return null;
    opts = opts || {};
    var by = {}, isos, tot = doc.total || {}, max = 1, period = "";
    doc.by_counterparty.forEach(function (r) { var iso = M.iso3Of(r.code); if (iso && isNum(r.latest_bn)) { by[iso] = r; if (r.latest_bn > max) max = r.latest_bn; period = period || r.period; } });
    isos = Object.keys(by).sort(function (a, b) { return M.nameOf(a).localeCompare(M.nameOf(b)); });
    if (!isos.length) return null;
    function bn(v) { return M.fmtUsd(v * 1e9); }
    var note = (doc.source || "BIS consolidated banking statistics") + ". Claims in all currencies on borrowers in each country; the engine follows " + isos.length + " counterparties of " + (doc.counterparties_in_response || "the") + " in the BIS response. Quarterly.";
    function pctLayer(key, label, f, span, word) {
      return { key: key, label: label, kind: "div", span: span, unit: "%", title: "International banks' claims on each country, change " + word + " (" + period + ")", note: note,
               value: function (iso) { var r = by[iso]; return r && isNum(r[f]) ? { v: r[f], text: M.fmtPct(r[f], 1), note: bn(r.latest_bn) + " outstanding" } : null; } };
    }
    return {
      key: opts.key || "bis", title: opts.title || "International banks' claims on each country", noneWord: "not one of the counterparties the engine follows",
      source: "from your BIS cross-border engine's document · " + esc(period) + " · written " + esc(M.dayOf(doc.generated_at)),
      layers: [pctLayer("yoy", "Change on a year", "yoy_pct", 12, "on a year"), pctLayer("qoq", "Change on the quarter", "qoq_pct", 5, "on the quarter"),
               { key: "size", label: "Claims outstanding", kind: "seq", scale: "sqrt", span: max * 1e9, legend: function (v) { return M.fmtUsd(v); }, title: "International banks' claims on each country, outstanding (" + period + ")", note: note,
                 value: function (iso) { var r = by[iso]; return r ? { v: r.latest_bn * 1e9, text: bn(r.latest_bn) } : null; } }],
      status: function () {
        return "<b>" + isos.length + "</b> counterparties · " + esc(period) + (isNum(tot.latest_bn) ? " · on all countries <b>" + esc(bn(tot.latest_bn)) + "</b>, " + esc(M.fmtPct(tot.yoy_pct, 1)) + " on a year" : "") +
          (doc.offshore_centres && isNum(doc.offshore_centres.yoy_pct) ? " · offshore centres " + esc(M.fmtPct(doc.offshore_centres.yoy_pct, 1)) : "") + (doc.em_asia && isNum(doc.em_asia.yoy_pct) ? " · EM Asia " + esc(M.fmtPct(doc.em_asia.yoy_pct, 1)) : "");
      },
      countries: function () { return isos; },
      columns: function () {
        return [{ k: "bn", label: "Claims", get: function (iso) { return by[iso].latest_bn; }, text: function (v) { return isNum(v) ? bn(v) : "–"; } },
                { k: "yoy", label: "On a year", tone: true, get: function (iso) { return num(by[iso].yoy_pct); }, text: function (v) { return M.fmtPct(v, 1); } },
                { k: "qoq", label: "On the quarter", tone: true, get: function (iso) { return num(by[iso].qoq_pct); }, text: function (v) { return M.fmtPct(v, 1); } }];
      },
      tip: function (iso) { var r = by[iso]; return r ? [["Claims", bn(r.latest_bn)], ["On a year", M.fmtPct(r.yoy_pct, 1)], ["On the quarter", M.fmtPct(r.qoq_pct, 1)]] : []; },
      sheet: function (iso) {
        var r = by[iso];
        if (!r) return null;
        return "<p class='jwm-note' style='margin:0 0 8px'>Claims of all BIS-reporting banks on borrowers in " + esc(r.name) + ", " + esc(r.period) + ".</p><div class='jwm-tiles'>" +
          tile("Claims outstanding", bn(r.latest_bn), isNum(tot.latest_bn) && tot.latest_bn > 0 ? M.fmtNum(100 * r.latest_bn / tot.latest_bn, 1) + "% of the claims on all countries" : "") +
          tile("Change on a year", M.fmtPct(r.yoy_pct, 1), "all countries " + M.fmtPct(tot.yoy_pct, 1), r.yoy_pct) + tile("Change on the quarter", M.fmtPct(r.qoq_pct, 1), "all countries " + M.fmtPct(tot.qoq_pct, 1), r.qoq_pct) + "</div>";
      },
      boards: function () {
        var list = isos.map(function (iso) { var r = by[iso]; return { iso: iso, name: M.nameOf(iso), v: r.yoy_pct, text: M.fmtPct(r.yoy_pct, 1), sub: bn(r.latest_bn) + " outstanding", tone: r.yoy_pct }; }).filter(function (r) { return isNum(r.v); });
        return [{ title: "Growing fastest", sub: "claims, on a year", rows: list.filter(function (r) { return r.v > 0; }).sort(function (a, b) { return b.v - a.v; }) },
                { title: "Shrinking", sub: "claims, on a year", rows: list.filter(function (r) { return r.v < 0; }).sort(function (a, b) { return a.v - b.v; }) },
                { title: "The largest", sub: "claims outstanding", rows: isos.slice().sort(function (a, b) { return by[b].latest_bn - by[a].latest_bn; }).map(function (iso) { return { iso: iso, name: M.nameOf(iso), text: bn(by[iso].latest_bn), sub: M.fmtPct(by[iso].yoy_pct, 1) + " on a year", tone: 0 }; }) }];
      }
    };
  }
  DESKS.bis = { docs: ["data/bis-crossborder.json"], model: function (d) { return bisModel(d, { key: "bis" }); } };
  DESKS.eurodollar = { docs: ["data/bis-crossborder.json"], model: function (d) { return bisModel(d, { key: "eurodollar", title: "Where international banks' claims sit: the offshore system on a map" }); } };

  /* ================================================================================================================
     8. Global macro heatmap (global-macro.html): each country's composite, regime and components
     ================================================================================================================ */
  var MACRO = [["unemployment", "Unemployment", "value", "%", "Unemployment rate"], ["pmi", "Manufacturing output", "value", "%", "Manufacturing output, year on year (OECD production index)"], ["ip_yoy", "Industrial production", "value", "%", "Industrial production, year on year"],
               ["equity_3m", "Country ETF, 3 months", "return_pct", "%", "The country's ETF, three months"], ["currency_3m", "Currency, 3 months", "change_pct", "%", "The currency pair against the dollar, three months"]];
  function macroModel(doc) {
    if (!doc || !doc.countries || !doc.countries.length) return null;
    var by = {}, isos;
    doc.countries.forEach(function (c) { var iso = M.iso3Of(c.code); if (iso) by[iso] = c; });
    isos = Object.keys(by).sort(function (a, b) { return M.nameOf(a).localeCompare(M.nameOf(b)); });
    if (!isos.length) return null;
    function shown(rec, f, suf) { if (!rec || !isNum(rec[f])) return "–"; return f === "value" ? (rec[f] < 0 ? "−" : "") + M.fmtNum(rec[f], 1) + suf : M.fmtPct(rec[f], 1); }
    var scoreNote = "Coloured by the engine's own 0 to 100 score for this component (50 is neutral, higher is hotter); the figure printed is the component itself.";
    var layers = [
      { key: "composite", label: "Composite", kind: "div", span: 25, legend: function (v) { return M.fmtNum(50 + v, 0); }, title: "Composite score: 0 is cold contraction, 100 is hot expansion",
        note: "The engine's composite of the components it has for each country (" + esc(doc.method || "") + "). Hot is 65 or more, cold under 45. A country with two components is scored on two.",
        value: function (iso) { var c = by[iso]; return c && isNum(c.composite_score) ? { v: c.composite_score - 50, text: M.fmtNum(c.composite_score, 0), note: c.regime + " · " + c.n_components + " components" } : null; } },
      { key: "regime", label: "Regime", kind: "cat", cats: [{ k: "HOT", label: "Hot (65 or more)", t: 1 }, { k: "MIXED", label: "Mixed", t: 0, flat: true }, { k: "COLD", label: "Cold (under 45)", t: -1 }],
        title: "Each country's regime, as the engine names it", note: "From the composite score: hot at 65 or more, cold under 45, mixed between.",
        value: function (iso) { var c = by[iso]; return c && c.regime && c.regime !== "UNKNOWN" ? { cat: c.regime, text: isNum(c.composite_score) ? M.fmtNum(c.composite_score, 0) : "" } : null; } }
    ].concat(MACRO.map(function (m) {
      return { key: m[0], label: m[1], kind: "div", span: 50, legend: function (v) { return "score " + M.fmtNum(50 + v, 0); }, title: m[4], note: scoreNote + (m[0] === "pmi" ? " Five countries have the series." : ""),
               value: function (iso) { var r = by[iso] && by[iso][m[0]]; return r && isNum(r[m[2]]) && isNum(r.score_0_100) ? { v: r.score_0_100 - 50, text: shown(r, m[2], m[3]), note: "score " + M.fmtNum(r.score_0_100, 0) + (r.ticker ? " · " + r.ticker : "") + (r.pair ? " · " + r.pair : "") } : null; } };
    }));
    return {
      key: "macro", title: "Global macro on a map", layers: layers, noneWord: "not one of the countries the engine scores", blankWord: "no such component for this country",
      source: "from your global macro engine's document · as of " + esc(M.dayOf(doc.as_of)),
      status: function () {
        var rc = doc.regime_counts || {};
        return "<b>" + isos.length + "</b> countries · <b>" + esc(doc.global_regime || "") + "</b>, average composite <b>" + esc(M.fmtNum(doc.global_avg_composite, 1)) + "</b> · hot " + (rc.hot || 0) + ", mixed " + (rc.mixed || 0) + ", cold " + (rc.cold || 0);
      },
      countries: function () { return isos; },
      blank: function (iso, S) { var c = by[iso]; return c && S.layer !== "composite" && S.layer !== "regime" && !c[S.layer] ? "the engine has no " + S.layer.replace(/_/g, " ") + " component for it" : ""; },
      columns: function () {
        return [{ k: "c", label: "Composite", get: function (iso) { return num(by[iso].composite_score); }, text: function (v) { return isNum(v) ? M.fmtNum(v, 0) : "–"; } }].concat(MACRO.map(function (m) {
          return { k: m[0], label: m[1], tone: m[2] !== "value", get: function (iso) { var r = by[iso][m[0]]; return r ? num(r[m[2]]) : null; }, text: function (v) { return isNum(v) ? (m[2] === "value" ? (v < 0 ? "−" : "") + M.fmtNum(v, 1) + m[3] : M.fmtPct(v, 1)) : "–"; } };
        }));
      },
      tip: function (iso) { var c = by[iso]; return c ? [["Composite", M.fmtNum(c.composite_score, 0) + " · " + c.regime]].concat(MACRO.filter(function (m) { return c[m[0]]; }).map(function (m) { return [m[1], shown(c[m[0]], m[2], m[3])]; })) : []; },
      sheet: function (iso) {
        var c = by[iso];
        if (!c) return null;
        return "<p class='jwm-note' style='margin:0 0 8px'>As the engine names it: " + esc(c.name) + ". Scored on " + esc(c.n_components) + " components.</p><div class='jwm-tiles'>" +
          tile("Composite", M.fmtNum(c.composite_score, 0), c.regime, c.composite_score - 50) +
          MACRO.map(function (m) { var r = c[m[0]]; return r ? tile(m[1], shown(r, m[2], m[3]), "score " + M.fmtNum(r.score_0_100, 0) + (r.ticker ? " · " + r.ticker : "") + (r.pair ? " · " + r.pair : "") + (isNum(r.delta_3m) ? " · " + M.fmtSigned(r.delta_3m, 1) + " pts in 3 months" : ""), r.score_0_100 - 50) : ""; }).join("") + "</div>";
      },
      boards: function () {
        var list = isos.filter(function (iso) { return isNum(by[iso].composite_score); }).map(function (iso) { var c = by[iso]; return { iso: iso, name: M.nameOf(iso), v: c.composite_score, text: M.fmtNum(c.composite_score, 0), sub: c.regime + " · " + c.n_components + " components", tone: c.composite_score - 50 }; });
        return [{ title: "Hottest", sub: "composite score", rows: list.slice().sort(function (a, b) { return b.v - a.v; }) }, { title: "Coldest", sub: "composite score", rows: list.slice().sort(function (a, b) { return a.v - b.v; }) }];
      }
    };
  }
  DESKS.macro = { docs: ["data/global-macro.json"], model: macroModel };

  /* ---------------------------------------------------------------------------------------------------------------- */
  function notice(host, text) {
    host.classList.add("jwm");
    host.textContent = "";
    var p = host.ownerDocument.createElement("p");
    p.className = "jwm-dim"; p.style.margin = "0"; p.textContent = text;
    host.appendChild(p);
  }
  function boot(doc) {
    function go() {
      Array.prototype.forEach.call(doc.querySelectorAll("[data-jwm-desk]"), function (host) {
        var name = host.getAttribute("data-jwm-desk"), desk = DESKS[name], win = doc.defaultView;
        if (!desk || host.getAttribute("data-jwm-on")) return;
        host.setAttribute("data-jwm-on", "1");
        if (!doc.getElementById("jwm-css")) { var st = doc.createElement("style"); st.id = "jwm-css"; st.textContent = M.CSS; doc.head.appendChild(st); }
        notice(host, "Reading the map’s figures…");
        var seen = !desk.page ? null : new Promise(function (done) {                           // the page's own table, once its script has drawn it whole
          var tries = 0, timer = win.setInterval(function () { var got = null; try { got = desk.page(doc); } catch (e) { got = null; } if (got || ++tries > 300) { win.clearInterval(timer); done(got); } }, 400);
        });
        (seen ? seen.then(function (pg) { return [pg]; }) : Promise.all(desk.docs.map(function (k) {
          return win.fetch("/" + k, { cache: "no-cache" }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; });
        }))).then(function (docs) {
          try { return desk.start ? desk.start(docs, win) : desk.model.apply(null, docs); } catch (e) { if (win.console) win.console.warn("world map", name, e); return null; }
        }).then(function (model) {
          if (!model) { notice(host, "The map could not read its figures just now. Everything below on this page is unaffected."); host.setAttribute("data-jwm-on", "failed"); return; }
          host.textContent = "";
          if (desk.hostStyle) host.setAttribute("style", desk.hostStyle);
          if (desk.first) host.setAttribute("data-jwm-first", "1");
          var ctl = M.mount(host, model);
          if (desk.hideWhen) {                                                                 // a view of the page that was there before the map keeps the page to itself
            var sync = function () { host.style.display = desk.hideWhen(doc) ? "none" : ""; }, seen = desk.watch && doc.getElementById(desk.watch);
            sync();
            if (seen && win.MutationObserver) new win.MutationObserver(sync).observe(seen, { attributes: true, attributeFilter: ["hidden", "style", "class"] });
          }
          host.setAttribute("data-jwm-on", "ready");
          win.JHWorldMapOn = win.JHWorldMapOn || {};
          win.JHWorldMapOn[name] = ctl;
          host.addEventListener("click", function (e) {                                        // from a country's sheet to the page's own rows for it
            var down = e.target.closest ? e.target.closest("[data-jwm-scroll]") : null;                // from a sheet down to a part of the page itself
            if (down) { var part = doc.getElementById(down.getAttribute("data-jwm-scroll")); if (part && part.scrollIntoView) part.scrollIntoView({ block: "start", behavior: "smooth" }); return; }
            var rowBtn = e.target.closest ? e.target.closest("[data-jwm-row]") : null;
            if (rowBtn && desk.row) { desk.row(doc, rowBtn.getAttribute("data-jwm-row")); return; }
            var b = e.target.closest ? e.target.closest("[data-jwm-go]") : null;
            if (!b) return;
            var iso = b.getAttribute("data-jwm-go"), i, sel = null;
            for (i = 0; i < (desk.select || []).length && !sel; i++) sel = doc.getElementById(desk.select[i]);
            if (!sel) return;
            sel.value = desk.goValue ? desk.goValue(iso, ctl.model ? ctl.model() : {}) : iso;
            if (typeof sel.onchange === "function") sel.onchange({ target: sel }); else sel.dispatchEvent(new win.Event("change", { bubbles: true }));
            if (sel.scrollIntoView) sel.scrollIntoView({ block: "center", behavior: "smooth" });
          });
        });
      });
    }
    if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", go); else go();
  }

  return { DESKS: DESKS, boot: boot, cycleModel: cycleModel, flowsModel: flowsModel, capitalModel: capitalModel, tradeModel: tradeModel, worldModel: worldModel, wdKey: wdKey, geoModel: geoModel, geoPage: geoPage, bisModel: bisModel, macroModel: macroModel, PHASES: PHASES, PILLARS: PILLARS };
});
