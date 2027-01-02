/* jh-reskin-skip
 * jh-global-cycle-charts.js - month-by-month charts on the global business cycle page (global-cycle.html).
 *
 * One reading, data/global-business-cycle-composite-history.json, written once a day by
 * justhodl-global-business-cycle: for 61 economies (34 before Dec 2026), every month since 2004, the model's synthetic leading index
 * (100 = each economy's own long-run norm), its phase label, and the GDP-weighted world figures built from them.
 * These charts draw that history the way the world chip sales page draws its own (jh-month-charts.js): the world
 * index, how much of the world is expanding, the regions, and where the economies stand.
 *
 * What it is not: the OECD's official leading indicator, an official cycle dating or a forecast. The phase labels are
 * the model's own thresholds. No figure here votes, sizes or trades anything. This module only draws.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory(require("./jh-month-charts.js"));
  else root.JHGlobalCycleCharts = factory(root.JHMonthCharts);
})(typeof self !== "undefined" ? self : this, function (MC) {
  "use strict";
  var KEY = "data/global-business-cycle-composite-history.json";
  var REGIONS = [["North America", "na"], ["Europe", "eu"], ["Asia-Pacific", "ap"], ["Latin America", "la"]];
  var PHASES = [["EXPANSION", "Expansion"], ["AT_RISK", "At risk"], ["RECESSION", "Recession"], ["RECOVERY", "Recovery"]];

  function esc(s) { return MC.esc(s); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function round(v, n) { var k = Math.pow(10, n); return Math.round(v * k) / k; }

  // one row a month: the world figures the engine wrote, and, from the countries' own rows, each region's
  // GDP-weighted index and the share of world output (of the countries covered) in each of the model's phases
  function rows(doc) {
    var g = ((doc || {}).global || []).filter(function (r) { return r && /^\d{4}-\d{2}$/.test(r.period); }), by = {}, out = [];
    g.forEach(function (r) {
      by[r.period] = { m: r.period, world: isNum(r.cli) ? r.cli : null, expansion: isNum(r.expansion_breadth_pct) ? r.expansion_breadth_pct : null,
        countries_up: isNum(r.breadth_unweighted_pct) ? r.breadth_unweighted_pct : null, n: isNum(r.n) ? r.n : null, _r: {}, _p: {}, _w: 0 };
    });
    var cs = (doc || {}).by_country || {};
    Object.keys(cs).forEach(function (iso) {
      var c = cs[iso] || {}, w = c.gdp_weight, reg = null;
      if (!isNum(w) || w <= 0) return;
      REGIONS.forEach(function (x) { if (x[0] === c.region) reg = x[1]; });
      (c.history || []).forEach(function (h) {
        var row = by[h && h.period];
        if (!row) return;
        if (reg && isNum(h.cli)) { var a = row._r[reg] || (row._r[reg] = [0, 0]); a[0] += w * h.cli; a[1] += w; }
        if (h.phase) { row._p[h.phase] = (row._p[h.phase] || 0) + w; row._w += w; }
      });
    });
    Object.keys(by).sort().forEach(function (m) {
      var r = by[m];
      REGIONS.forEach(function (x) { var a = r._r[x[1]]; r[x[1]] = a && a[1] > 0 ? round(a[0] / a[1], 2) : null; });
      PHASES.forEach(function (p) { r["ph_" + p[0].toLowerCase()] = r._w > 0 ? round(100 * (r._p[p[0]] || 0) / r._w, 1) : null; });
      delete r._r; delete r._p; delete r._w;
      out.push(r);
    });
    out.forEach(function (r, i) { var b = out[i - 3]; r.world_3m = b && isNum(r.world) && isNum(b.world) ? round(r.world - b.world, 2) : null; });
    return out;
  }
  function below(list) {            // stretches when the world index was under 100, its long-run norm
    var out = [], run = null;
    list.forEach(function (r) {
      var low = isNum(r.world) && r.world < 100;
      if (low) { if (!run) run = { start: r.m, end: r.m }; else run.end = r.m; }
      else if (run) { out.push(run); run = null; }
    });
    if (run) out.push(run);
    return out;
  }

  function idx(v, d) { return isNum(v) ? v.toFixed(d == null ? 1 : d) : "–"; }
  var CHARTS = {
    world: { title: "World leading index (synthetic)", unit: "pts", digits: 2, endDigits: 1, ref: 100, bands: true, value: idx, axis: function (v) { return v.toFixed(0); },
      series: [["world", "World, GDP-weighted"]],
      note: "The model's synthetic leading index for the economies it covers, weighted by the size of each economy. 100 is each economy's own long-run norm: above it, conditions are better than usual. Shaded stretches are months the world index was under 100." },
    breadth: { title: "How much of the world is expanding", unit: "pc", digits: 1, zero: true, ref: 50, series: [["expansion", "Share of world output"], ["countries_up", "Share of countries"]],
      note: "Share of the economies it covers in the model's Expansion or Recovery phase, weighted by output and counted one country to one vote. Above the dotted line, more than half." },
    regions: { title: "By region", unit: "pts", digits: 2, endDigits: 1, ref: 100, value: idx, axis: function (v) { return v.toFixed(0); },
      series: [["na", "North America"], ["eu", "Europe"], ["ap", "Asia-Pacific"], ["la", "Latin America"]],
      note: "Each region's countries, weighted by output. North America is the United States and Canada; Asia-Pacific includes China, Japan, India and Korea." },
    phases: { title: "Where the world's economies are", unit: "pc", digits: 1, zero: true, series: PHASES.map(function (p) { return ["ph_" + p[0].toLowerCase(), p[1]]; }),
      note: "Share of the covered economies' output in each of the model's four phases. The phases are the model's own thresholds, not official recession dates." }
  };

  function credit(doc) {
    return '<p class="mc-credit">Source: JustHodl global business cycle model, engine version ' + esc((doc && doc.engine_version) || "–") +
      ", synthetic, from public survey, activity, financial, trade and equity series · " + esc(String((doc && doc.generated_at) || "").slice(0, 10)) + "</p>";
  }
  function chartHtml(doc, list, id, span, width) {
    var spec = CHARTS[id], svg = MC.lineSvg(id, list, spec, span, width, spec.bands ? below(list) : null);
    return (svg || '<p class="mc-note">Not in this reading.</p>') + '<p class="mc-fine">' + esc(spec.note) + "</p>" + credit(doc);
  }
  function spanList(list) { return [["5", "5 years"], ["10", "10 years"], ["all", list.length ? "Since " + list[0].m.slice(0, 4) : "All"]]; }
  function pts(v) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(2) : "–"; }
  function figuresHtml(list, most) {
    var all = list.slice().reverse(), shown = all.slice(0, most || all.length);
    if (!all.length) return '<p class="mc-note">No month is in this reading.</p>';
    return '<table class="gc-table"><thead><tr><th>Month</th><th>World index</th><th>Change in three months</th><th>Output expanding</th><th>Countries expanding</th><th>North America</th><th>Europe</th>' +
      "<th>Asia-Pacific</th><th>Latin America</th><th>Output in recession</th></tr></thead><tbody>" +
      shown.map(function (r) {
        return "<tr><td>" + esc(MC.monthName(r.m)) + "</td><td>" + esc(idx(r.world, 2)) + "</td><td>" + esc(pts(r.world_3m)) + "</td><td>" + esc(MC.share(r.expansion, 1)) + "</td><td>" +
          esc(MC.share(r.countries_up, 1)) + "</td><td>" + esc(idx(r.na, 2)) + "</td><td>" + esc(idx(r.eu, 2)) + "</td><td>" + esc(idx(r.ap, 2)) + "</td><td>" + esc(idx(r.la, 2)) + "</td><td>" +
          esc(MC.share(r.ph_recession, 1)) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function statusText(doc, list) {
    if (!list.length) return "No month is in this reading.";
    var last = list[list.length - 1];
    return list.length + " months, " + MC.monthName(list[0].m) + " to " + MC.monthName(last.m) + " · world index " + idx(last.world, 2) + " in " + MC.monthName(last.m) +
      (isNum(last.world_3m) ? ", " + pts(last.world_3m) + " in three months" : "") + " · written " + String(doc.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
  }
  // the page's own blue set, for the chart kit
  var CSS = ".gc-charts{--mc-panel:#111b2e;--mc-line:#29364f;--mc-zero:#4a5a78;--mc-txt:#e6edfc;--mc-mute:#b2c0d9;--mc-dim:#8b9ab6;--mc-acc:#9dbafa}" +
    ".gc-charts .mc-wrap{background:#0d1528}.gc-row{display:flex;flex-wrap:wrap;align-items:center;gap:10px;margin:14px 0 8px}" +
    ".gc-count{font-size:12px;color:var(--mc-mute)}.gc-scroll{overflow-x:auto;border:1px solid var(--mc-line);border-radius:8px;max-height:640px;overflow-y:auto}" +
    "table.gc-table{border-collapse:collapse;width:100%;font-size:12px;font-variant-numeric:tabular-nums}" +
    "table.gc-table th,table.gc-table td{padding:6px 9px;text-align:right;border-bottom:1px solid var(--mc-line);white-space:nowrap}" +
    "table.gc-table th{color:var(--mc-mute);font-weight:600;background:#111b2e;position:sticky;top:0}table.gc-table th:first-child,table.gc-table td:first-child{text-align:left}";

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, L = [], span = "10", shown = 24;
    if (!$("gc-world")) return null;
    MC.style(doc);
    if (!doc.getElementById("jh-gc-style")) { var st = doc.createElement("style"); st.id = "jh-gc-style"; st.textContent = CSS; doc.head.appendChild(st); }
    function wide(el) { return Math.floor(el.clientWidth || 640); }
    function charts() { Object.keys(CHARTS).forEach(function (id) { var el = $("gc-" + id); if (el) el.innerHTML = chartHtml(D, L, id, span, wide(el)); }); }
    function figures() {
      $("gc-figures").innerHTML = figuresHtml(L, shown) + credit(D);
      $("gc-figures-count").textContent = Math.min(shown, L.length) + " of " + L.length + " months";
      $("gc-figures-open").hidden = shown >= L.length;
    }
    MC.wire(win, function (id) { return D ? MC.chartData(L, CHARTS[id], span) : null; }, function (s) { span = s; if (D) charts(); });
    var again = null;
    win.addEventListener("resize", function () { if (!D) return; win.clearTimeout(again); again = win.setTimeout(charts, 150); });
    doc.addEventListener("click", function (ev) {
      var t = ev.target && ev.target.closest ? ev.target.closest("#gc-figures-open") : null;
      if (t && D) { shown = 100000; figures(); }
    });
    return win.fetch("/" + KEY + "?exact=1&nogen=1", { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }).then(function (d) {
      D = d; L = rows(d);
      $("gc-status").textContent = statusText(d, L);
      $("gc-spans").innerHTML = MC.spansHtml(spanList(L), span);
      charts(); figures();
      return d;
    }).catch(function (e) { $("gc-status").textContent = "The monthly history could not be read (" + (e && e.message) + "). The engine writes it once a day."; });
  }

  var api = { KEY: KEY, REGIONS: REGIONS, PHASES: PHASES, CHARTS: CHARTS, rows: rows, below: below, chartHtml: chartHtml, spanList: spanList, figuresHtml: figuresHtml, statusText: statusText, credit: credit, mount: mount };
  if (typeof window !== "undefined" && window.document && !(typeof module === "object" && module.exports)) {
    if (window.document.readyState === "loading") window.document.addEventListener("DOMContentLoaded", function () { mount(window); });
    else mount(window);
  }
  return api;
});
