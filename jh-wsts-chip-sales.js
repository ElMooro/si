/* jh-reskin-skip
 * jh-wsts-chip-sales.js - the world chip sales page (wsts-chip-sales.html).
 *
 * One reading, data/wsts-chip-sales.json, written once a day by justhodl-wsts-chip-sales from World Semiconductor
 * Trade Statistics' (WSTS) free Historical Billings Report: worldwide semiconductor sales by region, month by month
 * since 1986, and the chip cycle reading built on them. WSTS is named as the source and linked on the page, under
 * every chart and under every table (WSTS's terms, 2026-12-11).
 *
 * NO AI ON THIS PAGE. WSTS's figures may not be sent to or processed by any online AI service, so this page loads no
 * AI panel (no jh-page-ai.js) and this module sends the reading nowhere: it only draws it.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHWstsChipSales = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var KEY = "data/wsts-chip-sales.json";
  var WSTS_PAGE = "https://www.wsts.org/67/Historical-Billings-Report";
  var INK = ["#c98500", "#3987e5", "#d95926", "#2fa39a"], GRID = "#2B2820", ZERO = "#4a463a", SURFACE = "#12110C", DOWN = "rgba(217,89,38,0.10)";
  var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
  var SPANS = { "5": 60, "10": 120, "all": 100000 };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fix(v, n) { return isNum(v) ? Math.abs(v).toFixed(n == null ? 1 : n) : "–"; }
  function sign(v) { return !isNum(v) ? "" : v > 0 ? "+" : v < 0 ? "−" : ""; }
  function pct(v, n) { return isNum(v) ? sign(v) + fix(v, n) + "%" : "–"; }
  function share(v, n) { return isNum(v) ? fix(v, n) + "%" : "–"; }
  function bn(v, n) { return !isNum(v) ? "–" : Math.abs(v) >= 1000 ? (v < 0 ? "−" : "") + "$" + fix(v / 1000, 2) + "tn" : (v < 0 ? "−" : "") + "$" + fix(v, n == null ? 1 : n) + "bn"; }
  function monthName(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1] + " " + x[1] : "–"; }
  function monthShort(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1].slice(0, 3) + " " + x[1].slice(2) : "–"; }
  function day(s) { var x = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(s || "")); return x ? Number(x[3]) + " " + MONTHS[Number(x[2]) - 1] + " " + x[1] : null; }
  function safeWsts(u) { return /^https:\/\/www\.wsts\.org\//.test(String(u || "")) ? String(u) : null; }
  function credit(doc) {
    var s = (doc && doc.source) || {}, link = safeWsts(s.page) || WSTS_PAGE;
    return '<p class="ws-credit">Source: <a href="' + esc(link) + '" rel="noopener" target="_blank">' + esc(s.publisher || "World Semiconductor Trade Statistics (WSTS)") +
      ", Historical Billings Report</a>" + (s.published ? " · published " + esc(day(s.published)) : "") + "</p>";
  }

  function rows(doc, span) {
    var all = ((doc || {}).rows || []).filter(function (r) { return r && /^\d{4}-\d{2}$/.test(r.m); });
    return all.slice(Math.max(0, all.length - (SPANS[span] || all.length)));
  }

  var CHARTS = {
    world: { title: "World chip sales", unit: "bn", digits: 1, zero: true, series: [["worldwide", "Each month"], ["worldwide_3mma", "Three-month average"]],
      note: "Billions of dollars a month, all regions together, as WSTS publishes them." },
    growth: { title: "The chip cycle", unit: "%", digits: 1, zero: true, bands: true, series: [["worldwide_3mma_yoy", "Three-month average, on the year"]],
      note: "Percent on the same three months a year earlier. Shaded stretches are downturns: months when world sales were below a year earlier." },
    regions: { title: "By region", unit: "bn", digits: 1, zero: true, series: [["asia_pacific_3mma", "Asia Pacific"], ["americas_3mma", "Americas"], ["europe_3mma", "Europe"], ["japan_3mma", "Japan"]],
      note: "Three-month averages, billions of dollars a month. WSTS counts a sale where the chip is delivered, not where its maker is based." }
  };

  function stageWord(c) { return c && c.stage ? c.stage : "–"; }
  function tiles(doc) {
    var L = doc.latest || {}, c = doc.cycle || {}, ph = c.phase || {}, out = [];
    out.push({ id: "month", label: "World chip sales · " + monthName(L.month), value: bn(L.worldwide_bn), sub: pct(L.worldwide_yoy_pct) + " on the same month a year earlier" });
    out.push({ id: "mma", label: "Three-month average", value: bn(L.worldwide_3mma_bn), sub: pct(L.worldwide_3mma_yoy_pct) + " on the year" });
    out.push({ id: "twelve", label: "Last twelve months", value: bn(L.worldwide_12m_bn, 0), sub: pct(L.worldwide_12m_yoy_pct) + " on the twelve months before" });
    out.push({ id: "ytd", label: "This year so far", value: bn(L.ytd_bn, 0), sub: (L.ytd_months || 0) + " months · " + pct(L.ytd_yoy_pct) + " on the same months last year" });
    out.push({ id: "stage", label: "Where the cycle is", value: stageWord(c),
      sub: isNum(c.move_pp) ? "growth " + pct(c.growth_3mma_yoy_pct) + ", " + (c.move_pp >= 0 ? "up " : "down ") + fix(c.move_pp, 1) + " points in three months" : "" });
    if (ph.kind) out.push({ id: "phase", label: "This " + ph.kind, value: ph.months + " months",
      sub: "since " + monthName(ph.since) + (isNum(ph.past_median_months) ? " · past " + ph.kind + "s ran " + ph.past_median_months + " months at the median, " + ph.past_longest_months + " at the longest" : "") });
    return out;
  }
  function tilesHtml(doc) {
    return tiles(doc).map(function (t) {
      return '<div class="ws-tile" data-ws-tile="' + esc(t.id) + '"><div class="ws-tl">' + esc(t.label) + '</div><div class="ws-tv">' + esc(t.value) + '</div><div class="ws-ts">' + esc(t.sub) + "</div></div>";
    }).join("");
  }
  function statusHtml(doc) {
    if (!doc || !doc.ok) return "<b>No reading yet.</b> " + esc((doc && doc.why) || "The engine has not written one.");
    var parts = ["<b>" + esc(monthName(doc.month)) + "</b> is the newest month WSTS has published", esc(doc.headline || "")];
    if (doc.stale) parts.push('<span class="ws-warn">That month is ' + esc(doc.months_behind) + " months back: WSTS's newer workbook has not been read.</span>");
    if (doc.generated_at) parts.push("Checked " + esc(day(doc.generated_at)) + ".");
    return parts.join(" · ");
  }

  function cycleHtml(doc) {
    var cc = doc.chip_cycle || {}, a = cc.agreement || {};
    if (!cc.ok) return '<p class="ws-note">The chip cycle reading could not be built: ' + esc(cc.why || "no input") + ".</p>";
    var body = (cc.inputs || []).map(function (i) {
      var page = /^\/[a-z0-9-]+\.html$/.test(i.page || "") ? i.page : null;
      return '<tr><td class="l">' + (page ? '<a href="' + esc(page) + '">' + esc(i.name) + "</a>" : esc(i.name)) + "</td><td>" + esc(monthName(i.month)) + "</td><td>" + esc(pct(i.yoy_pct, 1)) +
        '</td><td class="l">' + esc(i.level || "–") + '</td><td class="l">' + esc(i.direction || "not known yet") + '</td><td class="l">' +
        (i.id === "wsts" ? '<a href="' + esc(safeWsts(i.link) || WSTS_PAGE) + '" rel="noopener" target="_blank">' + esc(i.source) + "</a>" : esc(i.source || "")) + "</td></tr>";
    }).join("");
    return '<div class="ws-verdict" data-ws-verdict="1"><div class="ws-tl">Chip cycle reading</div><div class="ws-vv">' + esc(cc.verdict) + '</div><div class="ws-ts">' +
      esc((a.growing || 0) + " of " + (a.inputs || 0) + " reads growing on the year · " + (a.quickening || 0) + " quickening, " + (a.slowing || 0) + " slowing, " + (a.steady_or_unknown || 0) + " steady or not known") + "</div></div>" +
      '<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Input</th><th>Month</th><th>On the year</th><th class="l">Level</th><th class="l">Direction</th><th class="l">Whose figures</th></tr></thead><tbody>' + body + "</tbody></table></div>" +
      '<p class="ws-fine">' + esc(cc.rule || "") + " Arithmetic on published figures, not a forecast.</p>";
  }
  function phasesHtml(doc, most) {
    var ph = ((doc.cycle || {}).phases || []).slice().reverse().slice(0, most || 12);
    if (!ph.length) return "";
    return '<table class="ws-table"><thead><tr><th class="l">Stretch</th><th class="l">From</th><th class="l">To</th><th>Months</th><th>Strongest growth, or deepest fall</th></tr></thead><tbody>' +
      ph.map(function (p, i) {
        return '<tr class="' + (p.kind === "downturn" ? "ws-down" : "") + '"><td class="l">' + esc(p.kind) + (i === 0 ? " (now)" : "") + '</td><td class="l">' + esc(monthName(p.start)) + '</td><td class="l">' +
          esc(i === 0 ? "running" : monthName(p.end)) + "</td><td>" + esc(p.months) + "</td><td>" + esc(pct(p.extreme_pct, 1) + " in " + monthShort(p.extreme_month)) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function regionsHtml(doc) {
    var regs = ((doc.latest || {}).regions || []);
    if (!regs.length) return "";
    return '<table class="ws-table"><thead><tr><th class="l">Region</th><th>The month</th><th>Three-month average</th><th>On the year</th><th>Share of world</th></tr></thead><tbody>' +
      regs.map(function (r) {
        return '<tr class="' + (r.key === "worldwide" ? "ws-total" : "") + '"><td class="l">' + esc(r.name) + "</td><td>" + esc(bn(r.month_bn, 1)) + "</td><td>" + esc(bn(r.mma3_bn, 1)) + "</td><td>" + esc(pct(r.mma3_yoy_pct, 1)) +
          "</td><td>" + esc(share(r.share_pct, 1)) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function figuresHtml(doc, most) {
    var all = rows(doc, "all").slice().reverse(), shown = all.slice(0, most || all.length);
    if (!all.length) return '<p class="ws-note">No month has been read.</p>';
    return '<table class="ws-table"><thead><tr><th class="l">Month</th><th>World</th><th>On the year</th><th>Three-month average</th><th>On the year</th><th>Americas</th><th>Europe</th><th>Japan</th><th>Asia Pacific</th></tr></thead><tbody>' +
      shown.map(function (r) {
        return '<tr><td class="l">' + esc(monthName(r.m)) + "</td><td>" + esc(bn(r.worldwide, 1)) + "</td><td>" + esc(pct(r.worldwide_yoy, 1)) + "</td><td>" + esc(bn(r.worldwide_3mma, 1)) + "</td><td>" +
          esc(pct(r.worldwide_3mma_yoy, 1)) + "</td><td>" + esc(bn(r.americas, 1)) + "</td><td>" + esc(bn(r.europe, 1)) + "</td><td>" + esc(bn(r.japan, 1)) + "</td><td>" + esc(bn(r.asia_pacific, 1)) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function sourcesHtml(doc) {
    var s = doc.source || {}, page = safeWsts(s.page) || WSTS_PAGE, book = safeWsts(s.workbook), out = ['<ul class="ws-rules">'];
    out.push("<li><b>Whose figures:</b> " + esc(s.publisher || "World Semiconductor Trade Statistics (WSTS)") + ", " + esc(s.publication || "Historical Billings Report") + '. <a href="' + esc(page) +
      '" rel="noopener" target="_blank">WSTS\'s Historical Billings Report page</a>' + (book ? ' · <a href="' + esc(book) + '" rel="noopener" target="_blank">the workbook this reading was built from</a>' : "") +
      (s.published ? ", published " + esc(day(s.published)) : "") + ".</li>");
    out.push("<li><b>How they are used:</b> " + esc(s.terms || "") + " Units: " + esc(s.units || "") + ".</li>");
    out.push("<li><b>No AI:</b> " + esc(doc.ai_use || "") + " This page has no AI panel for that reason.</li>");
    out.push("<li><b>The chip cycle reading</b> is arithmetic on published figures: WSTS's world sales are one input, with Korea's chip exports (Korea's trade ministry) and Taiwan's hardware chain sales (Taiwan-listed companies' filings).</li>");
    out.push("<li><b>What this is not:</b> a forecast, a score or advice. WSTS revises recent months as its members report; this page shows the workbook as last published.</li>");
    out.push("</ul>");
    var probs = doc.problems || [];
    if (probs.length) out.push('<details class="ws-fine"><summary>' + probs.length + " note" + (probs.length === 1 ? "" : "s") + " from the last run</summary><ul>" + probs.map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul></details>");
    return out.join("");
  }

  // ---------------------------------------------------------------------------------------------------- the charts
  function chartData(doc, id, span) {
    var spec = CHARTS[id], rs = rows(doc, span);
    if (!spec || rs.length < 2) return null;
    var first = rs.length, last = -1;
    rs.forEach(function (row, i) { spec.series.forEach(function (s) { if (isNum(row[s[0]])) { if (i < first) first = i; if (i > last) last = i; } }); });
    if (last - first < 1) return null;
    var cut = rs.slice(first, last + 1);
    return { id: id, keys: cut.map(function (r) { return r.m; }), unit: spec.unit, digits: spec.digits,
      series: spec.series.map(function (s, k) { return { field: s[0], name: s[1], ink: INK[k], values: cut.map(function (r) { return isNum(r[s[0]]) ? r[s[0]] : null; }) }; }) };
  }
  function scale(values, zero) {
    var lo = Infinity, hi = -Infinity;
    values.forEach(function (v) { if (isNum(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } });
    if (lo === Infinity) return null;
    if (zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    var pad = ((hi - lo) || 1) * 0.08;
    return [zero && lo === 0 ? 0 : lo - pad, hi + pad];
  }
  function ticks(lo, hi) {
    var span = hi - lo, step = Math.pow(10, Math.floor(Math.log(span / 4) / Math.LN10)), out = [];
    [5, 2, 1].forEach(function (k) { if (span / (step * k) >= 3 && !out.length) step = step * k; });
    for (var v = Math.ceil(lo / step) * step; v <= hi + 1e-9; v += step) out.push(Math.round(v / step) * step);
    return out;
  }
  function value(v, unit, digits) { return !isNum(v) ? "–" : unit === "%" ? pct(v, digits) : bn(v, digits); }
  function axis(v, unit) { return unit === "%" ? pct(v, 0) : "$" + fix(v, 0) + "bn"; }
  function lineSvg(doc, id, span, width) {
    var spec = CHARTS[id], cd = chartData(doc, id, span);
    if (!cd) return "";
    var all = [].concat.apply([], cd.series.map(function (s) { return s.values; })), sc = scale(all, spec.zero);
    if (!sc) return "";
    var w = Math.max(300, Math.min(1100, Math.round(width || 640))), narrow = w < 480, h = narrow ? 230 : 260, l = 58, r = 130, t = 14, b = 28, n = cd.keys.length, lo = sc[0], hi = sc[1];
    function X(i) { return l + (w - l - r) * (n > 1 ? i / (n - 1) : 0.5); }
    function Y(v) { return t + (h - t - b) * (1 - (v - lo) / (hi - lo)); }
    var perMonth = (w - l - r) / Math.max(1, n - 1), years = perMonth >= 46 ? 0 : perMonth >= 8 ? 1 : perMonth >= 3 ? 2 : perMonth >= 1.2 ? 5 : 10;
    var out = ['<svg class="ws-chart" viewBox="0 0 ' + w + " " + h + '" role="img" aria-label="' + esc(spec.title + ", month by month, from WSTS") + '" data-ws-chart="' + esc(id) +
      '" data-w="' + w + '" data-l="' + l + '" data-r="' + r + '" data-n="' + n + '">'];
    if (spec.bands) {
      var idx = {}; cd.keys.forEach(function (k, i) { idx[k] = i; });
      (((doc.cycle || {}).phases) || []).forEach(function (p) {
        if (p.kind !== "downturn") return;
        var a = idx[p.start], z = idx[p.end];
        if (a == null && z == null) return;
        a = a == null ? 0 : a; z = z == null ? n - 1 : z;
        out.push('<rect class="ws-band" x="' + (X(a) - perMonth / 2).toFixed(1) + '" y="' + t + '" width="' + Math.max(1, X(z) - X(a) + perMonth).toFixed(1) + '" height="' + (h - t - b) + '" fill="' + DOWN + '"/>');
      });
    }
    ticks(lo, hi).forEach(function (v) {
      out.push('<line x1="' + l + '" x2="' + (w - r) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="' + (v === 0 ? ZERO : GRID) + '" stroke-width="1"/>');
      out.push('<text class="ws-ax" x="' + (l - 8) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + esc(axis(v, spec.unit)) + "</text>");
    });
    cd.keys.forEach(function (k, i) {
      var mo = Number(k.slice(5, 7)), yr = Number(k.slice(0, 4));
      var show = years === 0 ? true : mo === 1 && yr % years === 0;
      if (show) out.push('<text class="ws-ax" x="' + X(i).toFixed(1) + '" y="' + (h - 8) + '" text-anchor="middle">' + esc(years === 0 ? monthShort(k) : String(yr)) + "</text>");
    });
    var ends = [];
    cd.series.forEach(function (s, k) {
      var runs = [], run = [];
      s.values.forEach(function (v, i) { if (isNum(v)) run.push([X(i), Y(v)]); else if (run.length) { runs.push(run); run = []; } });
      if (run.length) runs.push(run);
      runs.forEach(function (p) {
        if (p.length > 1) out.push('<polyline fill="none" stroke="' + s.ink + '" stroke-width="' + (k === 0 && id === "world" ? 1.2 : 2) + '" stroke-linejoin="round" stroke-linecap="round" points="' +
          p.map(function (q) { return q[0].toFixed(1) + "," + q[1].toFixed(1); }).join(" ") + '"/>');
      });
      for (var i = s.values.length - 1; i >= 0; i--) if (isNum(s.values[i])) { ends.push([k, i, s.values[i]]); break; }
    });
    ends.sort(function (a, b2) { return Y(a[2]) - Y(b2[2]); });
    var lastY = -99;
    ends.forEach(function (e) {
      var y = Math.max(Y(e[2]) + 4, lastY + 14), dot = cd.series.length > 1; lastY = y;
      out.push('<circle cx="' + X(e[1]).toFixed(1) + '" cy="' + Y(e[2]).toFixed(1) + '" r="4" fill="' + cd.series[e[0]].ink + '" stroke="' + SURFACE + '" stroke-width="2"/>');
      if (dot) out.push('<circle class="ws-key" cx="' + (w - r + 12) + '" cy="' + (y - 4).toFixed(1) + '" r="3" fill="' + cd.series[e[0]].ink + '"/>');
      out.push('<text class="ws-val" x="' + (w - r + (dot ? 20 : 9)) + '" y="' + y.toFixed(1) + '">' + esc(value(e[2], spec.unit, 1) + " " + monthShort(cd.keys[e[1]])) + "</text>");
    });
    out.push('<line class="ws-cross" x1="0" x2="0" y1="' + t + '" y2="' + (h - b) + '" stroke="#8a836f" stroke-width="1" visibility="hidden"/>');
    var legend = cd.series.length > 1 ? '<div class="ws-legend">' + cd.series.map(function (s) { return '<span><i style="background:' + s.ink + '"></i>' + esc(s.name) + "</span>"; }).join("") + "</div>" : "";
    return legend + out.join("") + "</svg>" + '<div class="ws-tip" data-ws-tip="' + esc(id) + '">Move over the chart, or touch it, for one month\'s figures.</div>';
  }
  function tipText(data, i) {
    if (!data || i < 0 || i >= data.keys.length) return "";
    return "<b>" + esc(monthName(data.keys[i])) + "</b> " + data.series.map(function (s) {
      return '<span><i style="background:' + s.ink + '"></i>' + esc(s.name) + " " + esc(value(s.values[i], data.unit, data.digits)) + "</span>";
    }).join("");
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, shown = 24, span = "10";
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function wide(el) { return Math.floor(el.clientWidth || 640); }
    function charts() {
      Object.keys(CHARTS).forEach(function (id) {
        var el = $("ws-" + id);
        if (el) el.innerHTML = (lineSvg(D, id, span, wide(el)) || '<p class="ws-note">Not in this reading.</p>') + '<p class="ws-fine">' + esc(CHARTS[id].note) + "</p>" + credit(D);
      });
      Array.prototype.forEach.call(doc.querySelectorAll("[data-ws-span]"), function (b) { b.setAttribute("aria-pressed", b.getAttribute("data-ws-span") === span ? "true" : "false"); });
    }
    function figures() {
      var n = rows(D, "all").length;
      $("ws-figures").innerHTML = figuresHtml(D, shown) + credit(D);
      $("ws-figures-count").textContent = Math.min(shown, n) + " of " + n + " months";
      $("ws-figures-open").hidden = shown >= n;
    }
    function draw() {
      $("ws-status").innerHTML = statusHtml(D) + credit(D);
      if (!D.ok) return;
      $("ws-tiles").innerHTML = tilesHtml(D);
      $("ws-cycle").innerHTML = cycleHtml(D);
      charts();
      $("ws-phases").innerHTML = phasesHtml(D, 12) + credit(D);
      $("ws-regions-table").innerHTML = regionsHtml(D) + credit(D);
      figures();
      $("ws-sources").innerHTML = sourcesHtml(D);
    }
    function hover(ev) {
      var svg = ev.target.closest ? ev.target.closest("svg[data-ws-chart]") : null;
      if (!svg) return;
      var id = svg.getAttribute("data-ws-chart"), box = svg.getBoundingClientRect(), holder = svg.parentNode;
      var data = D ? chartData(D, id, span) : null, tip = holder.querySelector('[data-ws-tip="' + id + '"]'), cross = svg.querySelector(".ws-cross");
      if (!data || !tip || !box.width) return;
      var l = Number(svg.getAttribute("data-l")), r = Number(svg.getAttribute("data-r")), n = data.keys.length;
      var w = Number(svg.getAttribute("data-w")), x = (ev.clientX - box.left) / box.width * w, i = Math.max(0, Math.min(n - 1, Math.round((x - l) / (w - l - r) * (n - 1))));
      var cx = l + (w - l - r) * (n > 1 ? i / (n - 1) : 0.5);
      if (cross) { cross.setAttribute("x1", cx.toFixed(1)); cross.setAttribute("x2", cx.toFixed(1)); cross.setAttribute("visibility", "visible"); }
      tip.innerHTML = tipText(data, i);
    }
    doc.addEventListener("mousemove", hover);
    doc.addEventListener("touchstart", function (ev) { if (ev.touches && ev.touches[0]) hover({ target: ev.target, clientX: ev.touches[0].clientX }); }, { passive: true });
    var again = null;
    win.addEventListener("resize", function () { if (!D || !D.ok) return; win.clearTimeout(again); again = win.setTimeout(charts, 150); });
    doc.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target.closest("#ws-figures-open,[data-ws-span]") : null;
      if (!t || !D) return;
      if (t.id === "ws-figures-open") { shown = 100000; figures(); return; }
      span = t.getAttribute("data-ws-span"); charts();
    });
    return get(KEY).then(function (d) { D = d; draw(); return d; }).catch(function (e) {
      $("ws-status").innerHTML = "<b>The reading could not be read</b> (" + esc(e && e.message) + "). The engine writes it once a day." + credit(null);
    });
  }

  return { KEY: KEY, WSTS_PAGE: WSTS_PAGE, INK: INK, CHARTS: CHARTS, SPANS: SPANS, rows: rows, chartData: chartData, tiles: tiles, tilesHtml: tilesHtml, statusHtml: statusHtml, cycleHtml: cycleHtml,
    phasesHtml: phasesHtml, regionsHtml: regionsHtml, figuresHtml: figuresHtml, sourcesHtml: sourcesHtml, credit: credit, lineSvg: lineSvg, tipText: tipText, mount: mount,
    pct: pct, share: share, bn: bn, monthName: monthName };
});
