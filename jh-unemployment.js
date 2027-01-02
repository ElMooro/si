/* jh-unemployment.js - the unemployment page (unemployment.html).
 *
 * Khalid, 2026-12-12: "I want you to create an unemployment engine that tracks unemployment worldwide and put them on a
 * map and also track unemployment by state and display it and all sort of unemployment data feom fred and european
 * database in my system and also hong kong, chile, peru, korea".
 *
 * Reads data/unemployment.json, data/unemployment/history.json and data/unemployment/world-history.json
 * (justhodl-unemployment) and assets/us-states.json (state outlines from the US Census Bureau's cartographic boundary
 * files, through us-atlas). It draws the world map (jh-world-map.js), every country in one table (the United States and
 * the aggregates on top, then the lowest rate first), the US state map and table, every US measure by group, weekly
 * claims, Hong Kong, Chile, Peru and Korea, the European table and month-by-month charts (jh-month-charts.js).
 * It sends nothing anywhere.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory(require("./jh-month-charts.js"), require("./jh-world-map.js"));
  else root.JHUnemployment = factory(root.JHMonthCharts, root.JHWorldMap);
})(typeof self !== "undefined" ? self : this, function (MC, WM) {
  "use strict";
  var KEY = "data/unemployment.json", HIST = "data/unemployment/history.json", WHIST = "data/unemployment/world-history.json", GEO = "assets/us-states.json";
  var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
  var AGG_NAMES = { EU: "European Union", EA: "Euro area", OECD: "OECD", G7: "G7" };
  var FREQ = { M: "monthly", Q: "quarterly", A: "yearly", W: "weekly" };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fix(v, n) { return isNum(v) ? Math.abs(v).toFixed(n == null ? 1 : n) : "–"; }
  function num(v, n) { return isNum(v) ? (v < 0 ? "−" : "") + fix(v, n) : "–"; }
  function rate(v, n) { return isNum(v) ? num(v, n == null ? 1 : n) + "%" : "–"; }
  function pts(v, n) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + fix(v, n == null ? 1 : n) : "–"; }
  function pct(v, n) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + fix(v, n == null ? 1 : n) + "%" : "–"; }
  function count(v) { return isNum(v) ? Math.round(v).toLocaleString("en-US") : "–"; }
  function thousands(v) { return isNum(v) ? (Math.abs(v) >= 1e6 ? num(v / 1e6, 2) + "m" : Math.round(v / 1000).toLocaleString("en-US") + "k") : "–"; }
  function period(p) {
    var s = String(p || ""), x;
    if ((x = /^(\d{4})-(\d{2})-(\d{2})$/.exec(s))) return MONTHS[+x[2] - 1].slice(0, 3) + " " + (+x[3]) + ", " + x[1];
    if ((x = /^(\d{4})-(\d{2})$/.exec(s))) return MONTHS[+x[2] - 1].slice(0, 3) + " " + x[1];
    if ((x = /^(\d{4})-Q(\d)$/.exec(s))) return "Q" + x[2] + " " + x[1];
    return s || "–";
  }
  function monthName(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[+x[2] - 1] + " " + x[1] : "–"; }
  // unemployment going up is bad news: red; going down green. For measures where up is good the page flips it.
  function moveTone(v, good) {
    if (!isNum(v) || Math.abs(v) < 0.05) return "";
    var bad = good === "up" ? v < 0 : v > 0;
    return bad ? "ue-bad" : "ue-good";
  }
  function gapTone(g) { return !isNum(g) ? "" : g >= 0.5 ? "ue-bad ue-strong" : g >= 0.3 ? "ue-warn" : ""; }
  function trendTone(t) { return /fast/.test(t || "") ? "ue-bad ue-strong" : /Rising/.test(t || "") ? "ue-bad" : /Falling/.test(t || "") ? "ue-good" : ""; }

  function world(D) { return (D && D.world) || []; }
  function row(D, iso) { return world(D).filter(function (r) { return r.iso === iso; })[0] || null; }
  function us(D) { return ((D || {}).headline || {}).us || {}; }

  // leaders first: the United States, then the aggregates, then every country ranked lowest rate first, then readings
  // too old to rank (shown with their date)
  function ordered(rows) {
    function tier(r) { return r.iso === "USA" ? 0 : r.aggregate ? 1 : r.stale ? 3 : 2; }
    var aggOrder = { EA: 0, EU: 1, OECD: 2, G7: 3 };
    return (rows || []).slice().sort(function (a, b) {
      var t = tier(a) - tier(b);
      if (t) return t;
      if (tier(a) === 1) return (a.iso in aggOrder ? aggOrder[a.iso] : 9) - (b.iso in aggOrder ? aggOrder[b.iso] : 9);
      var x = isNum(a.value) ? a.value : 999, y = isNum(b.value) ? b.value : 999;
      return x - y || String(a.name).localeCompare(String(b.name));
    });
  }
  function orderedStates(rows) {
    return (rows || []).slice().sort(function (a, b) { return (isNum(a.value) ? a.value : 999) - (isNum(b.value) ? b.value : 999) || String(a.name).localeCompare(String(b.name)); });
  }

  /* ------------------------------------------------------------------------------------------------ the top */
  function statusHtml(D) {
    if (!D || !D.world) return "<b>The reading could not be read.</b> The engine writes it once a day.";
    var u = us(D), r = u.rate || {}, h = D.headline || {}, c = D.counts || {}, built = String(D.generated_at || "").slice(0, 16).replace("T", " ");
    var rising = h.countries_rising || [], alert = h.states_sahm_alert || [];
    return "US unemployment is <b>" + rate(r.value) + "</b> in " + esc(monthName(r.period)) + " (" + pts(r.chg_12m) + " points on the year, <b>" + esc(u.trend || "–").toLowerCase() + "</b>). " +
      "<b>" + esc(c.countries) + "</b> countries (" + esc(c.monthly) + " monthly, " + esc(c.quarterly) + " quarterly, " + esc(c.yearly) + " yearly) and <b>" + esc(c.states) + "</b> states. " +
      (rising.length ? "Rising on the year: " + esc(rising.slice(0, 8).join(", ")) + (rising.length > 8 ? " and " + (rising.length - 8) + " more" : "") + ". " : "") +
      (alert.length ? "<span class=\"ue-bad\">States past the Sahm-style 0.50 line: " + esc(alert.join(", ")) + ".</span> " : "No state is past the Sahm-style 0.50 line. ") +
      "Built " + esc(built) + " UTC.";
  }
  function tile(label, value, sub, cls) {
    return '<div class="ws-tile"><div class="ws-tl">' + esc(label) + '</div><div class="ws-tv ' + (cls || "") + '">' + value + '</div><div class="ws-ts">' + sub + "</div></div>";
  }
  function tilesHtml(D) {
    var u = us(D), r = u.rate || {}, out = [];
    out.push(tile("United States", rate(r.value), esc(period(r.period)) + " · " + pts(r.chg_1) + " on the month · " + pts(r.chg_12m) + " on the year · <b>" + esc(u.trend || "–") + "</b>", trendTone(u.trend)));
    var s = u.sahm_realtime || {};
    out.push(tile("Sahm rule, real time", num(s.value, 2), esc(period(s.month)) + " · 0.50 or more has marked every US recession since 1970", gapTone(s.value)));
    var u6 = u.U6RATE || {};
    out.push(tile("U-6, the broadest rate", rate(u6.value), "Adds discouraged workers and part-timers who want full time · " + pts(u6.chg_12m) + " on the year", moveTone(u6.chg_12m)));
    var o = u.openings_per_unemployed || {};
    out.push(tile("Job openings per unemployed", num(o.value, 2), esc(period(o.month)) + " · above 1 means more openings than people looking", isNum(o.value) ? (o.value >= 1 ? "ue-good" : "ue-bad") : ""));
    var ic = u.ICSA || {}, cc = u.CCSA || {};
    out.push(tile("Initial jobless claims", thousands(ic.value), "Week to " + esc(period(ic.date)) + " · 4-week average " + thousands(ic.avg4) + " · " + pct(ic.yoy_pct) + " on a year ago", moveTone(ic.yoy_pct)));
    out.push(tile("Continuing claims", thousands(cc.value), "Week to " + esc(period(cc.date)) + " · 4-week average " + thousands(cc.avg4) + " · " + pct(cc.yoy_pct) + " on a year ago", moveTone(cc.yoy_pct)));
    ["EA", "EU", "OECD", "G7", "HKG", "CHL", "PER", "KOR"].forEach(function (iso) {
      var w = row(D, iso);
      if (!w) return;
      out.push(tile(w.name + (iso === "PER" && w.src === "bcrp" ? " (Lima)" : ""), rate(w.value), esc(period(w.period)) + " · " + pts(w.chg_12m) + " on the year · " + esc(w.trend || "–") + " · " + esc(w.source), trendTone(w.trend)));
    });
    return out.join("");
  }

  /* ------------------------------------------------------------------------------------------------ the world map */
  function rateText(r) { return r ? rate(r.value) + " · " + period(r.period) + (r.stale ? " (old reading)" : "") : ""; }
  function worldModel(D, WH, open) {
    var by = {};
    world(D).forEach(function (r) { if (!r.aggregate) by[r.iso] = r; });
    function has(iso) { return by[iso] || null; }
    function rising(r) { return isNum(r.chg_12m) ? r.chg_12m : null; }
    var layers = [
      { key: "rate", label: "Unemployment rate", kind: "seq", span: 15, unit: "%", title: "Unemployment rate, latest reading",
        legend: function (v) { return num(v, 0) + "%"; },
        note: "Each country's freshest source; quarterly and yearly figures are labelled in the sheet and the table. Hatched: an old reading (more than two years).",
        value: function (iso) { var r = has(iso); return r && isNum(r.value) && !r.stale ? { v: r.value, text: num(r.value, 1), note: "· " + period(r.period) + " · " + r.source } : null; } },
      { key: "chg", label: "Change on the year", kind: "div", span: 1.5, title: "Change in the rate over 12 months (points; red is rising)",
        legend: function (v) { return pts(-v, 1); },
        note: "A month against the same month a year before, a quarter against the same quarter, a year against the year before.",
        value: function (iso) { var r = has(iso), c = r ? rising(r) : null; return isNum(c) && !r.stale ? { v: -c, text: pts(c, 1), note: "points · " + period(r.period) } : null; } },
      { key: "youth", label: "Youth rate", kind: "seq", span: 35, title: "Youth unemployment (ages as each source counts them)",
        legend: function (v) { return num(v, 0) + "%"; },
        note: "Mostly ages 15 to 24; Europe counts under 25, the US 20 to 24, Hong Kong 15 to 19, Peru 14 to 24 in Lima.",
        value: function (iso) { var r = has(iso), y = r && r.youth; return y && isNum(y.value) ? { v: y.value, text: num(y.value, 1), note: "· ages " + y.ages + " · " + period(y.period) } : null; } },
      { key: "gap", label: "Sahm-style gap", kind: "div", span: 0.8, title: "Sahm-style gap: 3-month average against its low of the past year (monthly countries)",
        legend: function (v) { return pts(-v, 2); },
        note: "0.50 or more (deep red) has marked every US recession since 1970; shown here for every country with a monthly series, as a gauge, not a forecast.",
        value: function (iso) { var r = has(iso); return r && r.freq === "M" && isNum(r.sahm_gap) && !r.stale ? { v: -r.sahm_gap, text: num(r.sahm_gap, 2), note: "· " + period(r.period) } : null; } }
    ];
    function board(title, sub, rows, text, tone) {
      return { title: title, sub: sub, rows: rows.map(function (r) { return { iso: r.iso, name: r.name, text: text(r), sub: r.source + " · " + period(r.period), tone: tone(r) }; }) };
    }
    var ranked = ordered(world(D)).filter(function (r) { return r.rank; });
    var chg = ranked.filter(function (r) { return isNum(r.chg_12m); });
    return {
      key: "unemployment", title: "Unemployment around the world", noneWord: "no figure", blankWord: "old reading only",
      source: "Eurostat · OECD · ILO · BLS through FRED · Hong Kong C&SD · BCRP · IMF · World Bank",
      layers: layers,
      status: function () { return statusHtml(D); },
      countries: function () { return Object.keys(by); },
      blank: function (iso) { var r = by[iso]; return r && r.stale ? "Newest reading " + rate(r.value) + " in " + period(r.period) + " (" + r.source + ")" : ""; },
      columns: function () {
        return [
          { k: "rate", label: "Rate", get: function (iso) { return by[iso].value; }, text: function (v) { return rate(v); } },
          { k: "period", label: "Period", get: function (iso) { return by[iso].period; }, text: function (v) { return period(v); } },
          { k: "chg", label: "12-month change", get: function (iso) { return by[iso].chg_12m; }, text: function (v) { return pts(v); } },
          { k: "gap", label: "Sahm-style gap", get: function (iso) { return by[iso].freq === "M" ? by[iso].sahm_gap : null; }, text: function (v) { return num(v, 2); } },
          { k: "youth", label: "Youth", get: function (iso) { return by[iso].youth ? by[iso].youth.value : null; }, text: function (v) { return rate(v); } },
          { k: "src", label: "Source", left: true, get: function (iso) { return by[iso].source; } }
        ];
      },
      tip: function (iso) {
        var r = by[iso];
        if (!r) return [];
        return [["Rate", rateText(r)], ["On the year", pts(r.chg_12m) + " points"], ["Trend", r.trend || "–"], ["Source", r.source]].concat(r.youth ? [["Youth (" + r.youth.ages + ")", rate(r.youth.value)]] : []);
      },
      sheet: function (iso) { return countrySheet(D, WH, iso); },
      boards: function () {
        return [
          board("Lowest unemployment", "leaders, fresh readings", ranked.slice(0, 15), function (r) { return rate(r.value); }, function () { return 1; }),
          board("Highest unemployment", "fresh readings", ranked.slice().reverse().slice(0, 15), function (r) { return rate(r.value); }, function () { return -1; }),
          board("Rising fastest", "points over 12 months", chg.slice().sort(function (a, b) { return b.chg_12m - a.chg_12m; }).filter(function (r) { return r.chg_12m > 0; }).slice(0, 15), function (r) { return pts(r.chg_12m); }, function () { return -1; }),
          board("Falling fastest", "points over 12 months", chg.slice().sort(function (a, b) { return a.chg_12m - b.chg_12m; }).filter(function (r) { return r.chg_12m < 0; }).slice(0, 15), function (r) { return pts(r.chg_12m); }, function () { return 1; })
        ];
      },
      pick: open ? function (el, ctl) { open(ctl); } : null
    };
  }
  function toMonth(p) {
    var s = String(p), x;
    if (/^\d{4}-\d{2}$/.test(s)) return s;
    if ((x = /^(\d{4})-Q(\d)$/.exec(s))) return x[1] + "-" + ("0" + (+x[2] * 3)).slice(-2);
    if (/^\d{4}$/.test(s)) return s + "-12";
    return null;
  }
  function countryRows(WH, iso) {
    if (!WH || !WH.countries || !WH.countries[iso]) return [];
    var by = {};
    (WH.countries[iso].rate || []).forEach(function (p) { var m = toMonth(p[0]); if (m) (by[m] = by[m] || { m: m }).rate = p[1]; });
    var y = (WH.youth || {})[iso];
    (y ? y.rate : []).forEach(function (p) { var m = toMonth(p[0]); if (m) (by[m] = by[m] || { m: m }).youth = p[1]; });
    return Object.keys(by).sort().map(function (m) { return by[m]; });
  }
  function countrySheet(D, WH, iso) {
    var r = (world(D).filter(function (x) { return x.iso === iso; })[0]);
    if (!r) return "<p class='jwm-dim'>No figure for this country in this reading.</p>";
    function t(label, value, sub) { return "<div class='jwm-tile'><small>" + esc(label) + "</small><b>" + value + "</b><em>" + sub + "</em></div>"; }
    var h = "<div class='jwm-tiles'>" + t("Unemployment rate", rate(r.value), esc(period(r.period)) + " · " + esc(FREQ[r.freq] || "") + (r.stale ? " · old reading" : "")) +
      t("On the year", pts(r.chg_12m), "points · on the month " + pts(r.chg_1)) +
      t("Trend", esc(r.trend || "–"), r.freq === "M" ? "Sahm-style gap " + num(r.sahm_gap, 2) : "from the year-on-year change") +
      (r.youth ? t("Youth, ages " + esc(r.youth.ages), rate(r.youth.value), esc(period(r.youth.period)) + " · " + pts(r.youth.chg_12m) + " on the year") : "") +
      t("10-year range", rate(r.low_10y) + " to " + rate(r.high_10y), "in this series") +
      (r.annual ? t("Yearly figure (" + esc(r.annual.src === "imf" ? "IMF" : "World Bank") + ")", rate(r.annual.value), esc(r.annual.year)) : "") +
      (r.rank ? t("Rank", "#" + r.rank, "lowest rate first") : "") + "</div>" +
      "<p class='jwm-dim'>Source: " + esc(r.source) + (r.fund ? " · country fund " + esc(r.fund) : "") + "</p>";
    var rows = countryRows(WH, iso);
    if (MC && rows.length > 2) h += "<div class='ue-sheetchart'>" + MC.lineSvg("sheet-" + iso, rows, { title: r.name, series: [["rate", "Unemployment rate"], ["youth", "Youth"]], unit: "pc", digits: 1 }, "all", 640) + "</div>";
    else if (!WH) h += "<p class='jwm-dim'>Reading the history…</p>";
    return h;
  }

  /* ------------------------------------------------------------------------------------------------ every country */
  var WORLD_HEAD = ["#", "Country", "Rate", "Period", "On the month", "On the year", "Sahm-style gap", "Trend", "Youth", "Yearly (IMF / WB)", "Source"];
  function worldRowHtml(r) {
    var pin = r.iso === "USA" || r.aggregate, y = r.youth;
    return '<tr class="' + (pin ? "ic-pin" : r.stale ? "ue-stale" : "") + '" data-ue-iso="' + esc(r.iso) + '"><td>' + esc(r.rank || "") + '</td><td class="l"><button type="button" class="ic-name" data-ue-country="' + esc(r.iso) + '">' +
      (pin ? "<b>" + esc(r.name) + "</b>" : esc(r.name)) + "</button>" + (r.focus ? ' <span class="ue-tag">focus</span>' : "") + "</td>" +
      "<td><b>" + rate(r.value) + "</b></td><td>" + esc(period(r.period)) + (r.stale ? ' <span class="ic-note" title="Older than two years: shown, not ranked">i</span>' : "") + "</td>" +
      '<td class="' + moveTone(r.chg_1) + '">' + pts(r.chg_1) + '</td><td class="' + moveTone(r.chg_12m) + '">' + pts(r.chg_12m) + "</td>" +
      '<td class="' + (r.freq === "M" ? gapTone(r.sahm_gap) : "") + '">' + (r.freq === "M" ? num(r.sahm_gap, 2) : "–") + '</td><td class="l ' + trendTone(r.trend) + '">' + esc(r.trend || "–") + "</td>" +
      "<td>" + (y ? rate(y.value) + ' <span class="ic-dim">' + esc(y.ages) + "</span>" : "–") + "</td>" +
      "<td>" + (r.annual ? rate(r.annual.value) + ' <span class="ic-dim">' + esc(r.annual.year) + "</span>" : "–") + '</td><td class="l ic-dim">' + esc(r.source) + "</td></tr>";
  }
  function worldTableHtml(D, filter) {
    var f = String(filter || "").toLowerCase().trim();
    var rows = ordered(world(D)).filter(function (r) { return !f || String(r.name).toLowerCase().indexOf(f) >= 0 || r.iso.toLowerCase() === f; });
    return '<table class="ws-table ue-world"><thead><tr>' + WORLD_HEAD.map(function (h, i) { return '<th class="' + (i === 1 || i === 7 || i === 10 ? "l" : "") + '">' + esc(h) + "</th>"; }).join("") + "</tr></thead><tbody>" +
      rows.map(worldRowHtml).join("") + "</tbody></table>";
  }

  /* ------------------------------------------------------------------------------------------------ the states */
  var STATE_LAYERS = [["rate", "Rate"], ["chg", "Change on the year"], ["gap", "Sahm-style gap"], ["claims", "Initial claims vs a year ago"]];
  function stateValue(s, layer) {
    if (!s) return null;
    if (layer === "chg") return s.chg_12m;
    if (layer === "gap") return s.sahm_gap;
    if (layer === "claims") return s.claims ? s.claims.yoy_pct : null;
    return s.value;
  }
  function stateFill(v, layer) {
    if (!isNum(v)) return "#1b1a15";
    if (layer === "rate") { var t = Math.max(0, Math.min(1, (v - 1.5) / 5)); return WM ? WM.mix("#1b1a15", "#F0B429", 0.18 + 0.82 * t) : "#806010"; }
    var span = layer === "gap" ? 0.8 : layer === "claims" ? 30 : 1.2, x = Math.max(-1, Math.min(1, v / span));
    if (!WM) return x > 0 ? "#a03030" : "#208070";
    return Math.abs(x) < 0.02 ? "#363a45" : x > 0 ? WM.mix("#363a45", "#f23645", Math.pow(x, 0.8)) : WM.mix("#363a45", "#089981", Math.pow(-x, 0.8));
  }
  function stateText(v, layer) { return !isNum(v) ? "" : layer === "rate" ? num(v, 1) : layer === "claims" ? pct(v, 0) : layer === "gap" ? num(v, 2) : pts(v, 1); }
  function stateLegend(layer) {
    if (layer === "rate") return [[2, "2%"], [4, "4%"], [6.5, "6.5% or more"]];
    if (layer === "gap") return [[-0.8, "−0.8"], [0, "0"], [0.3, "0.30 watch"], [0.5, "0.50 alert"], [0.8, "0.80 or more"]];
    if (layer === "claims") return [[-30, "−30%"], [0, "0"], [30, "+30% or more"]];
    return [[-1.2, "−1.2 pts"], [0, "0"], [1.2, "+1.2 pts or more"]];
  }
  function statesMapSvg(D, G, layer, sel) {
    if (!G || !G.states) return '<p class="ws-note">Reading the state outlines…</p>';
    var by = {};
    (D.states || []).forEach(function (s) { by[s.st] = s; });
    var out = ['<svg class="ue-states" viewBox="' + esc(G.viewBox || "0 0 975 610") + '" role="img" aria-label="US unemployment by state">'], labels = [];
    Object.keys(G.states).forEach(function (st) {
      var g = G.states[st], s = by[st], v = stateValue(s, layer);
      out.push('<path d="' + g.d + '" data-ue-state="' + esc(st) + '" class="ue-st' + (sel === st ? " sel" : "") + '" fill="' + stateFill(v, layer) + '"><title>' + esc(g.name) + ": " + esc(stateText(v, layer) || "no figure") + "</title></path>");
      if (g.c && isNum(v)) labels.push('<text x="' + g.c[0].toFixed(1) + '" y="' + (g.c[1] + 4).toFixed(1) + '" class="ue-stl" text-anchor="middle">' + esc(st) + " " + esc(stateText(v, layer)) + "</text>");
    });
    out.push(labels.join(""), "</svg>");
    out.push('<div class="ws-legend">' + stateLegend(layer).map(function (x) { return '<span><i style="background:' + stateFill(x[0], layer) + ';height:10px"></i>' + esc(x[1]) + "</span>"; }).join("") + "</div>");
    var pr = by.PR;
    if (pr) out.push('<p class="ws-fine">Puerto Rico (not drawn): ' + esc(rate(pr.value)) + " in " + esc(period(pr.period)) + ", " + pts(pr.chg_12m) + " on the year.</p>");
    return out.join("");
  }
  var STATE_HEAD = ["#", "State", "Rate", "Month", "On the month", "On the year", "vs US", "Sahm-style gap", "Trend", "10-year range", "Initial claims (week)", "4-week avg", "vs a year ago"];
  function statesTableHtml(D) {
    var u = us(D).rate || {};
    var usRow = '<tr class="ic-pin"><td></td><td class="l"><b>United States</b></td><td><b>' + rate(u.value) + "</b></td><td>" + esc(period(u.period)) + '</td><td class="' + moveTone(u.chg_1) + '">' + pts(u.chg_1) +
      '</td><td class="' + moveTone(u.chg_12m) + '">' + pts(u.chg_12m) + '</td><td>–</td><td class="' + gapTone(u.sahm_gap) + '">' + num(u.sahm_gap, 2) + '</td><td class="l ' + trendTone(us(D).trend) + '">' + esc(us(D).trend || "–") +
      "</td><td>" + rate(u.low_10y) + " to " + rate(u.high_10y) + "</td><td>" + thousands((us(D).ICSA || {}).value) + "</td><td>" + thousands((us(D).ICSA || {}).avg4) + '</td><td class="' + moveTone((us(D).ICSA || {}).yoy_pct) + '">' + pct((us(D).ICSA || {}).yoy_pct) + "</td></tr>";
    return '<table class="ws-table ue-statet"><thead><tr>' + STATE_HEAD.map(function (h, i) { return '<th class="' + (i === 1 || i === 8 ? "l" : "") + '">' + esc(h) + "</th>"; }).join("") + "</tr></thead><tbody>" + usRow +
      orderedStates(D.states).map(function (s, i) {
        var c = s.claims || {};
        return '<tr data-ue-st="' + esc(s.st) + '"><td>' + (i + 1) + '</td><td class="l"><button type="button" class="ic-name" data-ue-state="' + esc(s.st) + '">' + esc(s.name) + "</button></td><td><b>" + rate(s.value) + "</b></td><td>" + esc(period(s.period)) + "</td>" +
          '<td class="' + moveTone(s.chg_1) + '">' + pts(s.chg_1) + '</td><td class="' + moveTone(s.chg_12m) + '"' + (s.yago_note ? ' title="' + esc(s.yago_note) + '"' : "") + ">" + pts(s.chg_12m, 2) + '</td><td class="' + moveTone(s.vs_us) + '">' + pts(s.vs_us) + "</td>" +
          '<td class="' + gapTone(s.sahm_gap) + '">' + num(s.sahm_gap, 2) + '</td><td class="l ' + trendTone(s.trend) + '">' + esc(s.trend || "–") + "</td><td>" + rate(s.low_10y) + " to " + rate(s.high_10y) + "</td>" +
          "<td>" + (isNum(c.value) ? count(c.value) + ' <span class="ic-dim">' + esc(period(c.date)) + "</span>" : "–") + "</td><td>" + count(c.avg4) + '</td><td class="' + moveTone(c.yoy_pct) + '">' + pct(c.yoy_pct) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  /* ------------------------------------------------------------------------------------------------ the US measures */
  function digitsOf(m) { return m.unit === "%" ? 1 : m.unit === "thousands" ? 0 : 2; }
  function measureValue(m) { return m.unit === "%" ? rate(m.value) : m.unit === "thousands" ? count(m.value) + "k" : num(m.value, 2); }
  function usTablesHtml(D) {
    var U = D.us || {}, groups = U.groups || [], ms = U.measures || [];
    return groups.map(function (g) {
      var rows = ms.filter(function (m) { return m.group === g; });
      if (!rows.length) return "";
      return '<h3 class="ws-h4 ic-gap">' + esc(g) + '</h3><div class="ws-scroll"><table class="ws-table ue-us"><thead><tr><th class="l">Measure</th><th>Latest</th><th>Month</th><th>On the month</th><th>On the year</th><th>10-year low</th><th>10-year high</th><th class="l">Series</th></tr></thead><tbody>' +
        rows.map(function (m) {
          return '<tr><td class="l"><button type="button" class="ic-name" data-ue-us="' + esc(m.key) + '">' + esc(m.name) + "</button></td><td><b>" + measureValue(m) + "</b></td><td>" + esc(period(m.period)) + "</td>" +
            '<td class="' + moveTone(m.chg_1, m.good) + '">' + pts(m.chg_1, digitsOf(m)) + '</td><td class="' + moveTone(m.chg_12m, m.good) + '">' + pts(m.chg_12m, digitsOf(m)) + "</td>" +
            "<td>" + num(m.low_10y, digitsOf(m)) + "</td><td>" + num(m.high_10y, digitsOf(m)) + '</td><td class="l ws-ids"><a href="https://fred.stlouisfed.org/series/' + esc(m.key) + '" target="_blank" rel="noopener">' + esc(m.key) + "</a></td></tr>";
        }).join("") + "</tbody></table></div>";
    }).join("");
  }
  function claimsHtml(D) {
    var w = (D.us || {}).weekly || [];
    return '<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Weekly series</th><th>Latest</th><th>Week to</th><th>4-week average</th><th>vs a year ago (4 weeks)</th><th>52-week low</th><th>52-week high</th></tr></thead><tbody>' +
      w.map(function (m) {
        var big = m.unit === "number", f = big ? count : function (v) { return rate(v, 1); };
        return '<tr><td class="l">' + esc(m.name) + ' <span class="ws-ids">' + esc(m.key) + "</span></td><td><b>" + f(m.value) + "</b></td><td>" + esc(period(m.date)) + "</td><td>" + f(m.avg4) + '</td><td class="' + moveTone(m.yoy_pct) + '">' + pct(m.yoy_pct) + "</td><td>" + f(m.low_52w) + "</td><td>" + f(m.high_52w) + "</td></tr>";
      }).join("") + "</tbody></table></div>";
  }

  /* ------------------------------------------------------------------------------------------------ focus economies */
  function focusHtml(D) {
    return '<div class="ue-focus">' + ((D || {}).focus || []).map(function (f) {
      var r = f.row || {};
      return '<div class="ws-chartwrap ue-card" data-ue-focus="' + esc(f.iso) + '"><h3 class="ws-h4">' + esc(f.name) + ' <span class="ic-dim">' + rate(r.value) + " · " + esc(period(r.period)) + (r.rank ? " · rank #" + r.rank : "") + "</span></h3>" +
        '<p class="ws-note">' + esc(f.note || "") + "</p>" +
        '<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Measure</th><th>Latest</th><th>Period</th><th>On the year</th><th>10-year range</th></tr></thead><tbody>' +
        (f.measures || []).map(function (m) {
          var good = /participation|adequately/i.test(m.name) ? "up" : "down", th = /thousands/i.test(m.name), f = th ? count : function (v) { return rate(v); };
          return '<tr><td class="l">' + esc(m.name) + "</td><td><b>" + f(m.value) + "</b></td><td>" + esc(period(m.period)) + '</td><td class="' + moveTone(th ? m.chg_12m / 50 : m.chg_12m, good) + '">' + (th ? (isNum(m.chg_12m) ? (m.chg_12m > 0 ? "+" : m.chg_12m < 0 ? "−" : "") + count(Math.abs(m.chg_12m)) : "–") : pts(m.chg_12m)) + "</td><td>" + f(m.low_10y) + " to " + f(m.high_10y) + "</td></tr>";
        }).join("") + (f.national ? '<tr class="ic-sub"><td class="l">National, yearly (' + esc(f.national.src === "imf" ? "IMF" : "World Bank") + ")</td><td>" + rate(f.national.value) + "</td><td>" + esc(f.national.year) + "</td><td></td><td></td></tr>" : "") +
        '</tbody></table></div><div class="ue-fchart" id="ue-fchart-' + esc(f.iso) + '"></div><p class="ws-credit">Source: <a href="' + esc(f.link) + '" target="_blank" rel="noopener">' + esc(f.source) + "</a></p></div>";
    }).join("") + "</div>";
  }
  function focusRows(WH, iso) {
    var F = (WH && WH.focus) || {}, by = {};
    function add(pts2, field) { (pts2 || []).forEach(function (p) { var m = toMonth(p[0]); if (m) (by[m] = by[m] || { m: m })[field] = p[1]; }); }
    if (iso === "HKG" && F.HKG) { add(F.HKG.SAUR, "a"); add(F.HKG.UDR, "b"); add(F.HKG["UR_15-19"], "c"); }
    else if (iso === "PER" && F.PER) { add(F.PER.PN38063GM, "a"); add(F.PER.PN38066GM, "c"); }
    else return countryRows(WH, iso).map(function (r) { return { m: r.m, a: r.rate, c: r.youth }; });
    return Object.keys(by).sort().map(function (m) { return by[m]; });
  }
  function focusSpec(iso) {
    if (iso === "HKG") return { title: "Hong Kong", series: [["a", "Unemployment (seasonally adjusted)"], ["b", "Underemployment"], ["c", "Ages 15 to 19"]], unit: "pc", digits: 1 };
    if (iso === "PER") return { title: "Lima", series: [["a", "Unemployment, Lima"], ["c", "Ages 14 to 24"]], unit: "pc", digits: 1 };
    return { title: iso === "CHL" ? "Chile" : "South Korea", series: [["a", "Unemployment"], ["c", "Youth, 15 to 24"]], unit: "pc", digits: 1 };
  }

  /* ------------------------------------------------------------------------------------------------ Europe */
  function europeHtml(D) {
    var rows = ((D || {}).europe || []).slice();
    rows.sort(function (a, b) { return (b.aggregate ? 1 : 0) - (a.aggregate ? 1 : 0) || (a.aggregate ? 0 : (isNum(a.value) ? a.value : 99) - (isNum(b.value) ? b.value : 99)); });
    var rank = 0;
    return '<table class="ws-table"><thead><tr><th>#</th><th class="l">Country</th><th>Rate</th><th>Month</th><th>On the month</th><th>On the year</th><th>Sahm-style gap</th><th class="l">Trend</th><th>Under 25</th><th>Under 25, on the year</th><th>25 to 74</th></tr></thead><tbody>' +
      rows.map(function (r) {
        var y = r.youth || {}, a = r.adults || {};
        if (!r.aggregate) rank++;
        return '<tr class="' + (r.aggregate ? "ic-pin" : "") + '"><td>' + (r.aggregate ? "" : rank) + '</td><td class="l">' + (r.aggregate ? "<b>" + esc(r.name) + "</b>" : esc(r.name)) + "</td><td><b>" + rate(r.value) + "</b></td><td>" + esc(period(r.period)) + "</td>" +
          '<td class="' + moveTone(r.chg_1) + '">' + pts(r.chg_1) + '</td><td class="' + moveTone(r.chg_12m) + '">' + pts(r.chg_12m) + '</td><td class="' + gapTone(r.sahm_gap) + '">' + num(r.sahm_gap, 2) + '</td><td class="l ' + trendTone(r.trend) + '">' + esc(r.trend || "–") + "</td>" +
          "<td>" + rate(y.value) + '</td><td class="' + moveTone(y.chg_12m) + '">' + pts(y.chg_12m) + "</td><td>" + rate(a.value) + "</td></tr>";
      }).join("") + "</tbody></table>" + (D.europe_updated ? '<p class="ws-fine">Eurostat updated its table ' + esc(String(D.europe_updated).slice(0, 10)) + ".</p>" : "");
  }

  /* ------------------------------------------------------------------------------------------------ charts */
  function bandsOf(H) {
    var ms = ((H || {}).recessions || []).slice().sort(), out = [], cur = null;
    function idx(m) { return +m.slice(0, 4) * 12 + +m.slice(5, 7); }
    ms.forEach(function (m) {
      if (cur && idx(m) === idx(cur.end) + 1) cur.end = m;
      else { cur = { start: m, end: m }; out.push(cur); }
    });
    return out;
  }
  function usRows(H, keys) {
    var by = {};
    keys.forEach(function (k) { (((H || {}).us || {})[k] || []).forEach(function (p) { (by[p[0]] = by[p[0]] || { m: p[0] })[k] = p[1]; }); });
    return Object.keys(by).sort().map(function (m) { return by[m]; });
  }
  function weeklyRows(H, keys, scale) {
    var by = {}, n = {};
    keys.forEach(function (k) {
      (((H || {}).us_weekly || {})[k] || []).forEach(function (p) {
        var m = p[0].slice(0, 7), r = by[m] = by[m] || { m: m }, c = n[m + k] = (n[m + k] || 0) + 1;
        r[k] = ((r[k] || 0) * (c - 1) + p[1] / scale) / c;
      });
    });
    return Object.keys(by).sort().map(function (m) { return by[m]; });
  }
  function stateRows(H, st) {
    var by = {};
    (((H || {}).states || {})[st] || []).forEach(function (p) { (by[p[0]] = by[p[0]] || { m: p[0] }).s = p[1]; });
    (((H || {}).us || {}).UNRATE || []).forEach(function (p) { if (by[p[0]] || p[0] >= "2000-01") (by[p[0]] = by[p[0]] || { m: p[0] }).u = p[1]; });
    return Object.keys(by).sort().map(function (m) { return by[m]; });
  }
  function stateOptions(D, on) {
    return orderedStates(D.states).map(function (s) { return '<option value="' + esc(s.st) + '"' + (s.st === on ? " selected" : "") + ">" + esc(s.name) + " · " + rate(s.value) + "</option>"; }).join("");
  }
  function countryOptions(D, on) {
    return ordered(world(D)).map(function (r) { return '<option value="' + esc(r.iso) + '"' + (r.iso === on ? " selected" : "") + ">" + esc(r.name) + " · " + rate(r.value) + "</option>"; }).join("");
  }
  function usOptions(D, on) {
    var ms = (D.us || {}).measures || [];
    return ms.map(function (m) { return '<option value="' + esc(m.key) + '"' + (m.key === on ? " selected" : "") + ">" + esc(m.group) + ": " + esc(m.name) + "</option>"; }).join("");
  }

  /* ------------------------------------------------------------------------------------------------ the rest */
  function methodHtml(D) {
    var m = D.method || {};
    return '<ul class="ws-rules">' + ["change", "sahm_gap", "trend", "map_source", "order", "signal"].filter(function (k) { return m[k]; }).map(function (k) {
      var label = { change: "Changes", sahm_gap: "Sahm-style gap", trend: "Trend words", map_source: "Which source stands for a country", order: "Order of the tables", signal: "Graded signal" }[k];
      return "<li><b>" + esc(label) + "</b>: " + esc(m[k]) + "</li>";
    }).join("") + "</ul>";
  }
  function sourcesHtml(D) {
    var miss = D.missing || {}, missText = Object.keys(miss).filter(function (k) { return (miss[k] || []).length; }).map(function (k) { return k + ": " + miss[k].slice(0, 12).join(", ") + (miss[k].length > 12 ? " …" : ""); });
    return '<ul class="ws-rules">' + (D.sources || []).map(function (s) { return '<li><a href="' + esc(s.link) + '" rel="noopener" target="_blank">' + esc(s.name) + "</a></li>"; }).join("") + "</ul>" +
      ((D.not_covered || []).length ? '<h3 class="ws-h4 ic-gap">What this does not cover</h3><ul class="ws-rules">' + D.not_covered.map(function (s) { return "<li>" + esc(s) + "</li>"; }).join("") + "</ul>" : "") +
      (missText.length ? '<p class="ws-fine">Not answered on this run: ' + esc(missText.join(" · ")) + "</p>" : "");
  }

  /* ------------------------------------------------------------------------------------------------ the page */
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, H = null, WH = null, G = null;
    var span = "10", stLayer = "rate", stSel = null, stPick = null, cPick = "USA", usPick = "UNRATE", filter = "", map = null;
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function wide(el) { return Math.floor(el.clientWidth || 640); }
    var specs = {}, data = {};
    function chart(id, rows, spec, bands) {
      var el = $("ue-chart-" + id);
      specs[id] = spec; data[id] = rows;
      if (!el || !MC) return;
      el.innerHTML = (rows && rows.length > 2 ? MC.lineSvg(id, rows, spec, span, wide(el), bands) : "") || '<p class="ws-note">' + (H || WH ? "Not in this reading." : "Reading the history…") + "</p>";
    }
    function charts() {
      if (!D || !MC) return;
      var bands = bandsOf(H);
      chart("us", usRows(H, ["UNRATE", "U6RATE"]), { title: "US unemployment", series: [["UNRATE", "Unemployment rate (U-3)"], ["U6RATE", "U-6"]], unit: "pc", digits: 1 }, bands);
      chart("sahm", usRows(H, ["SAHMREALTIME"]), { title: "Sahm rule, real time", series: [["SAHMREALTIME", "Sahm rule"]], ref: 0.5, digits: 2 }, bands);
      chart("claims", weeklyRows(H, ["ICSA", "CCSA"], 1000), { title: "Jobless claims (thousands, monthly average of the weeks)", series: [["ICSA", "Initial claims"], ["CCSA", "Continuing claims"]], digits: 0 });
      var m = ((D.us || {}).measures || []).filter(function (x) { return x.key === usPick; })[0] || {};
      chart("pick", usRows(H, [usPick]), { title: m.name || usPick, series: [[usPick, m.name || usPick]], unit: m.unit === "%" ? "pc" : null, digits: m.unit === "%" ? 1 : m.unit === "thousands" ? 0 : 2 }, bands);
      var st = (D.states || []).filter(function (s) { return s.st === stPick; })[0] || {};
      chart("state", stateRows(H, stPick), { title: (st.name || stPick) + " against the US", series: [["s", st.name || stPick], ["u", "United States"]], unit: "pc", digits: 1 }, bands);
      var c = row(D, cPick) || {};
      chart("country", countryRows(WH, cPick), { title: c.name || cPick, series: [["rate", "Unemployment rate"], ["youth", "Youth" + (c.youth ? " (" + c.youth.ages + ")" : "")]], unit: "pc", digits: 1 });
      (D.focus || []).forEach(function (f) {
        var el = $("ue-fchart-" + f.iso), rows = focusRows(WH, f.iso), id = "f" + f.iso;
        specs[id] = focusSpec(f.iso); data[id] = rows;
        if (el) el.innerHTML = rows.length > 2 ? MC.lineSvg(id, rows, specs[id], span, wide(el)) : '<p class="ws-note">' + (WH ? "No history in this reading." : "Reading the history…") + "</p>";
      });
      var h = $("ue-chart-country-title"); if (h) h.textContent = (c.name || cPick) + ": month by month";
      var hs = $("ue-chart-state-title"); if (hs) hs.textContent = (st.name || stPick) + " against the US";
      var hp = $("ue-chart-pick-title"); if (hp) hp.textContent = m.name || usPick;
    }
    function states() {
      var el = $("ue-statemap");
      if (el) el.innerHTML = statesMapSvg(D, G, stLayer, stSel);
      var bar = $("ue-stlayers");
      if (bar) bar.innerHTML = STATE_LAYERS.map(function (l) { return '<button type="button" class="ws-btn" data-ue-stlayer="' + l[0] + '" aria-pressed="' + (l[0] === stLayer) + '">' + esc(l[1]) + "</button>"; }).join("");
    }
    function worldTable() { var el = $("ue-world"); if (el) el.innerHTML = worldTableHtml(D, filter); var c = $("ue-world-count"); if (c) c.textContent = world(D).length + " countries and aggregates"; }
    function draw() {
      $("ue-status").innerHTML = statusHtml(D);
      if (!D || !D.world) return;
      stPick = stPick || ((orderedStates(D.states).slice(-1)[0] || {}).st) || "CA";
      $("ue-tiles").innerHTML = tilesHtml(D);
      worldTable();
      states();
      $("ue-states").innerHTML = statesTableHtml(D);
      $("ue-us").innerHTML = usTablesHtml(D);
      $("ue-claims").innerHTML = claimsHtml(D);
      $("ue-focus").innerHTML = focusHtml(D);
      $("ue-europe").innerHTML = europeHtml(D);
      $("ue-pick-state").innerHTML = stateOptions(D, stPick);
      $("ue-pick-country").innerHTML = countryOptions(D, cPick);
      $("ue-pick-us").innerHTML = usOptions(D, usPick);
      $("ue-method").innerHTML = methodHtml(D);
      $("ue-sources").innerHTML = sourcesHtml(D);
      if (WM && $("ue-map")) {
        if (!map) map = WM.mount($("ue-map"), worldModel(D, WH));
        else map.setModel(worldModel(D, WH));
      }
      charts();
    }
    if (MC) {
      MC.style(doc);
      MC.wire(win, function (id) {
        if (!D) return null;
        if (id.indexOf("sheet-") === 0) { var iso = id.slice(6); return MC.chartData(countryRows(WH, iso), { title: iso, series: [["rate", "Unemployment rate"], ["youth", "Youth"]], unit: "pc", digits: 1 }, "all"); }
        return specs[id] ? MC.chartData(data[id], specs[id], span) : null;
      }, function (s) { span = s; charts(); });
    }
    var again = null;
    win.addEventListener("resize", function () { if (!D) return; win.clearTimeout(again); again = win.setTimeout(charts, 150); });
    doc.addEventListener("change", function (ev) {
      var t = ev.target || {};
      if (t.id === "ue-pick-state") { stPick = t.value; charts(); }
      else if (t.id === "ue-pick-country") { cPick = t.value; charts(); }
      else if (t.id === "ue-pick-us") { usPick = t.value; charts(); }
    });
    doc.addEventListener("input", function (ev) { if (ev.target && ev.target.id === "ue-find") { filter = ev.target.value; worldTable(); } });
    function go(id) { var sec = $(id); if (sec && sec.scrollIntoView) sec.scrollIntoView({ behavior: "smooth", block: "start" }); }
    doc.addEventListener("click", function (ev) {
      var t = ev.target, b;
      if (!t || !t.closest || !D) return;
      if ((b = t.closest("[data-ue-stlayer]"))) { stLayer = b.getAttribute("data-ue-stlayer"); states(); return; }
      if ((b = t.closest("[data-ue-state]"))) {
        stPick = stSel = b.getAttribute("data-ue-state");
        var sel = $("ue-pick-state"); if (sel) sel.value = stPick;
        states(); charts();
        if (b.tagName.toLowerCase() === "button") go("s-charts");
        return;
      }
      if ((b = t.closest("[data-ue-country]"))) {
        cPick = b.getAttribute("data-ue-country");
        var cs = $("ue-pick-country"); if (cs) cs.value = cPick;
        charts();
        if (map && cPick.length === 3 && !row(D, cPick).aggregate) map.open(cPick, false);
        go("s-charts");
        return;
      }
      if ((b = t.closest("[data-ue-us]"))) { usPick = b.getAttribute("data-ue-us"); var us2 = $("ue-pick-us"); if (us2) us2.value = usPick; charts(); go("s-charts"); }
    });
    get(GEO).then(function (g) { G = g; if (D) states(); }).catch(function () { G = { states: null }; if (D) { var el = $("ue-statemap"); if (el) el.innerHTML = '<p class="ws-note">The state outlines could not be read; every state is in the table.</p>'; } });
    return get(KEY).then(function (d) {
      D = d; draw();
      return Promise.all([
        get(HIST).then(function (h) { H = h; }).catch(function () { H = H || {}; }),
        get(WHIST).then(function (w) { WH = w; }).catch(function () { WH = WH || {}; })
      ]).then(function () { if (map) map.setModel(worldModel(D, WH)); charts(); return d; });
    }).catch(function (e) {
      $("ue-status").innerHTML = "<b>The reading could not be read</b> (" + esc(e && e.message) + "). The engine writes it once a day.";
    });
  }

  return { KEY: KEY, HIST: HIST, WHIST: WHIST, GEO: GEO, ordered: ordered, orderedStates: orderedStates, statusHtml: statusHtml, tilesHtml: tilesHtml, worldModel: worldModel,
    worldTableHtml: worldTableHtml, statesMapSvg: statesMapSvg, statesTableHtml: statesTableHtml, usTablesHtml: usTablesHtml, claimsHtml: claimsHtml, focusHtml: focusHtml,
    europeHtml: europeHtml, methodHtml: methodHtml, sourcesHtml: sourcesHtml, countryRows: countryRows, focusRows: focusRows, bandsOf: bandsOf, usRows: usRows, weeklyRows: weeklyRows,
    stateRows: stateRows, toMonth: toMonth, mount: mount };
});
