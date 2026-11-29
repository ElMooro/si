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
  var PHASES = [{ k: "EXPANSION", label: "Expansion", t: 1 }, { k: "RECOVERY", label: "Recovery", t: 0.45 }, { k: "AT_RISK", label: "At risk", t: -0.45 }, { k: "RECESSION", label: "Recession", t: -1 }];
  var PHASE_NAME = { EXPANSION: "Expansion", RECOVERY: "Recovery", AT_RISK: "At risk", RECESSION: "Recession" };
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
        note: "A synthetic model's label for each economy, built from five pillars (surveys, financial conditions, activity, trade, equity); it is not an official determination of any country's cycle and not a forecast. The figure on a country is its synthetic index: 100 is its own long-run trend.",
        value: function (iso) { var r = by[iso]; return r && r.phase ? { cat: r.phase, text: isNum(r.cli_level) ? r.cli_level.toFixed(1) : "", note: "· synthetic index " + (isNum(r.cli_level) ? r.cli_level.toFixed(2) : "–") + ", " + (r.trend || "") } : null; } },
      { key: "level", label: "Synthetic index", kind: "div", span: 4, legend: function (v) { return (100 + v).toFixed(0); },
        title: "Synthetic index points: above or below each economy's own trend (100)",
        note: "The model's index for each economy, where 100 is its long-run trend. A synthetic model, not the official OECD indicator (that is its own layer).",
        value: function (iso) { var r = by[iso]; return r && isNum(r.cli_level) ? { v: r.cli_level - 100, text: r.cli_level.toFixed(1), note: "synthetic index points" } : null; } },
      { key: "change", label: "Index change", kind: "div", windows: [["1M", "1M"], ["3M", "3M"], ["6M", "6M"], ["1Y", "1Y"]], window: "6M", span: { "1M": 5, "3M": 8, "6M": 10, "1Y": 20 }, unit: "%",
        title: function (S) { return "Index change over " + CHANGE_WORD[S.win] + ", percent"; },
        note: "The change the engine publishes for each economy's index over the window, already in percent.",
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
      { k: "cli", label: "Synthetic index", get: function (iso) { return num(by[iso].cli_level); }, text: function (v) { return isNum(v) ? v.toFixed(2) : "–"; } },
      { k: "m1", label: "1M %", tone: true, get: function (iso) { return num(by[iso].mom_change); }, text: function (v) { return M.fmtPct(v, 2); } },
      { k: "m3", label: "3M %", tone: true, get: function (iso) { return num(by[iso].three_month_change); }, text: function (v) { return M.fmtPct(v, 2); } },
      { k: "m6", label: "6M %", tone: true, get: function (iso) { return num(by[iso].six_month_change); }, text: function (v) { return M.fmtPct(v, 2); } },
      { k: "y1", label: "1Y %", tone: true, get: function (iso) { return num(by[iso].yoy_change); }, text: function (v) { return M.fmtPct(v, 2); } },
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
        out.push(["Model classification", (PHASE_NAME[r.phase] || "–") + " (" + (r.phase_basis || "") + ")"]);
        out.push(["Index change", "1M " + M.fmtPct(r.mom_change, 1) + " · 6M " + M.fmtPct(r.six_month_change, 1) + " · 1Y " + M.fmtPct(r.yoy_change, 1)]);
        if (o && isNum(o.cli)) out.push(["OECD indicator", o.cli.toFixed(2)]);
        return out;
      },
      sheet: function (iso) {
        var r = by[iso], o = oecd[iso], g = recBy[iso], lg = legacy[iso], c = r && r.composite, h = "";
        if (!r) return null;
        h += "<div class='jwm-tiles'>" + tile("Model classification", PHASE_NAME[r.phase] || "–", "basis: " + (r.phase_basis || "–") + " · trend " + (r.trend || "–") + " · not an official cycle call", r.phase === "EXPANSION" || r.phase === "RECOVERY" ? 1 : -1) +
          tile("Synthetic index", isNum(r.cli_level) ? r.cli_level.toFixed(2) : "–", "100 is its own trend · z over five years " + M.fmtSigned(r.z_5y, 2)) +
          tile("Index change", M.fmtPct(r.six_month_change, 2), "six months · 1M " + M.fmtPct(r.mom_change, 1) + " · 3M " + M.fmtPct(r.three_month_change, 1) + " · 1Y " + M.fmtPct(r.yoy_change, 1), r.six_month_change) +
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
            return { iso: iso, name: M.nameOf(iso), text: isNum(by[iso].cli_level) ? by[iso].cli_level.toFixed(1) : "–", sub: "6M " + M.fmtPct(by[iso].six_month_change, 1), tone: p.t };
          }) };
        });
      }
    };
  }
  DESKS.cycle = { docs: ["data/global-business-cycle.json", "data/global-recession.json", "data/oecd-cli.json"], need: 0, select: ["component-country", "recession-country"],
    model: function (cyc, rec, cli) { return cycleModel(cyc, rec, cli, { key: "cycle", title: "The business cycle on a map" }); } };
  DESKS.recession = { docs: ["data/global-business-cycle.json", "data/global-recession.json", "data/oecd-cli.json"], need: 0, select: ["recession-country", "component-country"],
    model: function (cyc, rec, cli) { return cycleModel(cyc, rec, cli, { key: "recession", title: "The recession research on a map" }); } };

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
        Promise.all(desk.docs.map(function (k) {
          return win.fetch("/" + k, { cache: "no-cache" }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; });
        })).then(function (docs) {
          var model = null;
          try { model = desk.model.apply(null, docs); } catch (e) { model = null; if (win.console) win.console.warn("world map", name, e); }
          if (!model) { notice(host, "The map could not read its figures just now. Everything below on this page is unaffected."); host.setAttribute("data-jwm-on", "failed"); return; }
          host.textContent = "";
          var ctl = M.mount(host, model);
          host.setAttribute("data-jwm-on", "ready");
          win.JHWorldMapOn = win.JHWorldMapOn || {};
          win.JHWorldMapOn[name] = ctl;
          host.addEventListener("click", function (e) {                                        // from a country's sheet to the page's own rows for it
            var b = e.target.closest ? e.target.closest("[data-jwm-go]") : null;
            if (!b) return;
            var iso = b.getAttribute("data-jwm-go"), i, sel = null;
            for (i = 0; i < (desk.select || []).length && !sel; i++) sel = doc.getElementById(desk.select[i]);
            if (!sel) return;
            sel.value = iso;
            if (typeof sel.onchange === "function") sel.onchange({ target: sel }); else sel.dispatchEvent(new win.Event("change", { bubbles: true }));
            if (sel.scrollIntoView) sel.scrollIntoView({ block: "center", behavior: "smooth" });
          });
        });
      });
    }
    if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", go); else go();
  }

  return { DESKS: DESKS, boot: boot, cycleModel: cycleModel, PHASES: PHASES, PILLARS: PILLARS };
});
