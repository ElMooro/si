/* jh-reskin-skip
 * jh-korea-trade.js - the Korea trade page (korea-trade.html).
 *
 * One reading, data/korea-trade.json, written once a day by justhodl-korea-trade from the monthly "exports and
 * imports" releases of Korea's Ministry of Trade, Industry and Resources (free use with the source named). The page
 * shows the newest month - exports, semiconductors and their share, products, regions, memory contract prices - and
 * the months before it. Amounts are billions of US dollars; changes are on the same month a year earlier. A month
 * the bank could not read is left empty and said so: nothing is filled in.
 *
 * Colours are the validated three-series set on this page's surface (#12110c); text never wears a series colour.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHKoreaTrade = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var KEY = "data/korea-trade.json";
  var INK = ["#c98500", "#3987e5", "#d95926"], GRID = "#2B2820", ZERO = "#4a463a", SURFACE = "#12110C";
  var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fix(v, n) { return isNum(v) ? Math.abs(v).toFixed(n == null ? 1 : n) : "–"; }
  function sign(v) { return !isNum(v) ? "" : v > 0 ? "+" : v < 0 ? "−" : ""; }
  function pct(v, n) { return isNum(v) ? sign(v) + fix(v, n) + "%" : "–"; }
  function share(v, n) { return isNum(v) ? (v < 0 ? "−" : "") + fix(v, n) + "%" : "–"; }
  function bn(v, n) { return isNum(v) ? (v < 0 ? "−" : "") + "$" + fix(v, n == null ? 1 : n) + "bn" : "–"; }
  function usd(v, n) { return isNum(v) ? "$" + fix(v, n == null ? 2 : n) : "–"; }
  function monthName(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1] + " " + x[1] : "–"; }
  function monthShort(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1].slice(0, 3) + " " + x[1].slice(2) : "–"; }
  function day(s) { var x = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(s || "")); return x ? Number(x[3]) + " " + MONTHS[Number(x[2]) - 1] + " " + x[1] : null; }
  function next(m) { var y = Number(m.slice(0, 4)), k = Number(m.slice(5, 7)); return k === 12 ? (y + 1) + "-01" : y + "-" + (k < 9 ? "0" : "") + (k + 1); }
  function join(parts) { return parts.filter(function (p) { return p; }).join(" · "); }

  // every month from the first the record has to the last, the missing ones as empty rows: time is drawn true
  function months(doc) {
    var rows = (doc || {}).history || [], by = {}, out = [];
    rows.forEach(function (r) { if (r && /^\d{4}-\d{2}$/.test(r.m)) by[r.m] = r; });
    var keys = Object.keys(by).sort();
    if (!keys.length) return out;
    for (var m = keys[0], guard = 0; m <= keys[keys.length - 1] && guard < 600; m = next(m), guard++) {
      var r = by[m] || { m: m, missing: true };
      out.push({ m: m, missing: !!r.missing, exact: !!r.exact, from: r.from, exports: r.exports, exports_yoy: r.exports_yoy, imports: r.imports, balance: r.balance,
        chips: r.chips, chips_yoy: r.chips_yoy, share: r.share, rest: isNum(r.exports) && isNum(r.chips) ? Math.round((r.exports - r.chips) * 100) / 100 : null });
    }
    return out;
  }
  function memoryRows(doc) {
    var mem = (doc || {}).memory || {}, d = mem.dram || {}, n = mem.nand || {}, keys = d.months || n.months || [];
    return keys.map(function (m, i) { return { m: m, dram: (d.usd || [])[i], nand: (n.usd || [])[i] }; });
  }

  var CHARTS = {
    chips: { title: "Semiconductors and everything else", rows: months, unit: "bn", digits: 1, zero: true, series: [["chips", "Semiconductor exports"], ["rest", "All other exports"]],
      note: "Billions of dollars a month, as first released. A gap is a month whose release the bank could not read; nothing is filled in." },
    growth: { title: "On the year", rows: months, unit: "%", digits: 1, zero: true, series: [["chips_yoy", "Semiconductor exports"], ["exports_yoy", "All exports"]],
      note: "Percent on the same month a year earlier. When the two lines part, semiconductors are carrying the total." },
    share: { title: "Semiconductors' share of exports", rows: months, unit: "pc", digits: 1, zero: false, series: [["share", "Semiconductors as a share of all exports"]],
      note: "Semiconductor exports divided by all exports of the month, percent." },
    memory: { title: "Memory contract prices", rows: memoryRows, unit: "$", digits: 1, zero: false, series: [["dram", "DRAM"], ["nand", "NAND flash"]],
      note: "The fixed (contract) prices the ministry quotes in its release, US dollars: the months it gives, no more." }
  };

  function tiles(doc) {
    var e = doc.exports || {}, c = doc.chips || {}, b = doc.balance || {}, mem = doc.memory || {}, d = mem.dram || {}, out = [];
    out.push({ id: "exports", label: "All exports", value: bn(e.usd_bn), sub: join([pct(e.yoy_pct) + " on the year", e.trend ? "growth " + e.trend : null]) });
    out.push({ id: "chips", label: "Semiconductor exports", value: bn(c.usd_bn), sub: join([pct(c.yoy_pct) + " on the year", isNum(c.usd_bn_year_ago) ? bn(c.usd_bn_year_ago) + " a year earlier" : null, c.rounded ? "whole numbers in the release" : null]) });
    out.push({ id: "share", label: "Semiconductors' share of exports", value: share(c.share_pct), sub: isNum(c.share_year_ago_pct) ? share(c.share_year_ago_pct) + " a year earlier" : "",
      meter: isNum(c.share_pct) ? { at: Math.max(0, Math.min(100, c.share_pct)), text: "of every $100 exported, $" + fix(c.share_pct, 0) + " were semiconductors" } : null });
    out.push({ id: "rest", label: "Everything but semiconductors", value: pct(c.less_chips_yoy_pct), sub: "on the year, all other exports together" });
    out.push({ id: "balance", label: "Trade balance", value: bn(b.usd_bn), sub: join(["imports " + bn((doc.imports || {}).usd_bn), pct((doc.imports || {}).yoy_pct) + " on the year"]) });
    if (d.usd && d.usd.length) out.push({ id: "memory", label: "Memory contract price · " + (d.label || "DRAM"), value: usd(d.usd[d.usd.length - 1], 1),
      sub: join([usd(d.usd[0], 1) + " in " + monthName(d.months[0]), mem.nand && mem.nand.usd ? (mem.nand.label || "NAND") + " " + usd(mem.nand.usd[mem.nand.usd.length - 1], 1) : null]) });
    return out;
  }
  function meterHtml(at, text) {
    return '<div class="kt-meter" role="img" aria-label="' + esc(text) + '"><i style="left:' + at.toFixed(1) + '%"></i></div><div class="kt-ml">' + esc(text) + "</div>";
  }
  function tilesHtml(doc) {
    return tiles(doc).map(function (t) {
      return '<div class="kt-tile" data-kt-tile="' + esc(t.id) + '"><div class="kt-tl">' + esc(t.label) + '</div><div class="kt-tv">' + esc(t.value) + '</div><div class="kt-ts">' + esc(t.sub) + "</div>" +
        (t.meter ? meterHtml(t.meter.at, t.meter.text) : "") + "</div>";
    }).join("");
  }
  function statusHtml(doc) {
    if (!doc || !doc.ok) return '<b>No reading yet.</b> ' + esc((doc && doc.why) || "The engine has not written one.");
    var rel = doc.release || {}, parts = ["<b>" + esc(monthName(doc.month)) + "</b> is the newest month released" + (rel.registered ? ", on " + esc(day(rel.registered)) : "")];
    parts.push(esc(doc.headline || ""));
    if (doc.stale) parts.push('<span class="kt-warn">That month is ' + esc(doc.months_behind) + " months back: the ministry's newer release has not been read.</span>");
    if (doc.generated_at) parts.push("Checked " + esc(day(doc.generated_at)) + ".");
    return parts.join(" · ");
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
  function chartData(doc, id) {
    var spec = CHARTS[id], rows = spec ? spec.rows(doc) : [];
    if (!spec || rows.length < 2) return null;
    var first = rows.length, last = -1;
    rows.forEach(function (row, i) { spec.series.forEach(function (s) { if (isNum(row[s[0]])) { if (i < first) first = i; if (i > last) last = i; } }); });
    if (last - first < 1) return null;
    var cut = rows.slice(first, last + 1);
    return { id: id, keys: cut.map(function (row) { return row.m; }), unit: spec.unit, digits: spec.digits,
      series: spec.series.map(function (s, k) { return { field: s[0], name: s[1], ink: INK[k], values: cut.map(function (row) { return isNum(row[s[0]]) ? row[s[0]] : null; }) }; }) };
  }
  function value(v, unit, digits) { return !isNum(v) ? "not read" : unit === "%" ? pct(v, digits) : unit === "bn" ? bn(v, digits) : unit === "$" ? usd(v, digits) : share(v, digits); }
  function axis(v, unit) { return unit === "%" ? pct(v, 0) : unit === "bn" ? "$" + fix(v, 0) + "bn" : unit === "$" ? "$" + fix(v, 0) : fix(v, 0) + "%"; }
  // the drawing is as wide, in its own units, as the box it sits in on the screen: a figure is the same size on a desk and on a phone
  function lineSvg(doc, id, width) {
    var spec = CHARTS[id], cd = chartData(doc, id);
    if (!cd) return "";
    var all = [].concat.apply([], cd.series.map(function (s) { return s.values; })), sc = scale(all, spec.zero);
    if (!sc) return "";
    var w = Math.max(300, Math.min(1000, Math.round(width || 640))), narrow = w < 480, h = narrow ? 230 : 250, l = 58, r = 120, t = 14, b = 28, n = cd.keys.length, lo = sc[0], hi = sc[1];
    function X(i) { return l + (w - l - r) * (n > 1 ? i / (n - 1) : 0.5); }
    function Y(v) { return t + (h - t - b) * (1 - (v - lo) / (hi - lo)); }
    var perMonth = (w - l - r) / Math.max(1, n - 1), every = perMonth >= 46 ? 1 : perMonth >= 24 ? 2 : perMonth >= 16 ? 3 : perMonth >= 8 ? 6 : 12;
    var out = ['<svg class="kt-chart" viewBox="0 0 ' + w + " " + h + '" role="img" aria-label="' + esc(spec.title + ", month by month") + '" data-kt-chart="' + esc(id) +
      '" data-w="' + w + '" data-l="' + l + '" data-r="' + r + '" data-n="' + n + '">'];
    ticks(lo, hi).forEach(function (v) {
      out.push('<line x1="' + l + '" x2="' + (w - r) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="' + (v === 0 ? ZERO : GRID) + '" stroke-width="1"/>');
      out.push('<text class="kt-ax" x="' + (l - 8) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + esc(axis(v, spec.unit)) + "</text>");
    });
    cd.keys.forEach(function (k, i) { if ((Number(k.slice(5, 7)) - 1) % every === 0) out.push('<text class="kt-ax" x="' + X(i).toFixed(1) + '" y="' + (h - 8) + '" text-anchor="middle">' + esc(monthShort(k)) + "</text>"); });
    var ends = [];
    cd.series.forEach(function (s, k) {
      var runs = [], run = [];
      s.values.forEach(function (v, i) { if (isNum(v)) run.push([X(i), Y(v)]); else if (run.length) { runs.push(run); run = []; } });
      if (run.length) runs.push(run);
      runs.forEach(function (p) {
        if (p.length === 1) out.push('<circle class="kt-lone" cx="' + p[0][0].toFixed(1) + '" cy="' + p[0][1].toFixed(1) + '" r="4" fill="' + s.ink + '" stroke="' + SURFACE + '" stroke-width="2"/>');
        else out.push('<polyline fill="none" stroke="' + s.ink + '" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" points="' + p.map(function (q) { return q[0].toFixed(1) + "," + q[1].toFixed(1); }).join(" ") + '"/>');
      });
      for (var i = s.values.length - 1; i >= 0; i--) if (isNum(s.values[i])) { ends.push([k, i, s.values[i]]); break; }
    });
    ends.sort(function (a, b2) { return Y(a[2]) - Y(b2[2]); });
    var lastY = -99;
    ends.forEach(function (e) {
      var y = Math.max(Y(e[2]) + 4, lastY + 14), dot = cd.series.length > 1; lastY = y;
      out.push('<circle cx="' + X(e[1]).toFixed(1) + '" cy="' + Y(e[2]).toFixed(1) + '" r="4" fill="' + cd.series[e[0]].ink + '" stroke="' + SURFACE + '" stroke-width="2"/>');
      if (dot) out.push('<circle class="kt-key" cx="' + (w - r + 12) + '" cy="' + (y - 4).toFixed(1) + '" r="3" fill="' + cd.series[e[0]].ink + '"/>');
      out.push('<text class="kt-val" x="' + (w - r + (dot ? 20 : 9)) + '" y="' + y.toFixed(1) + '">' + esc(value(e[2], spec.unit, 1) + " " + monthShort(cd.keys[e[1]])) + "</text>");
    });
    out.push('<line class="kt-cross" x1="0" x2="0" y1="' + t + '" y2="' + (h - b) + '" stroke="#8a836f" stroke-width="1" visibility="hidden"/>');
    var legend = cd.series.length > 1 ? '<div class="kt-legend">' + cd.series.map(function (s) { return '<span><i style="background:' + s.ink + '"></i>' + esc(s.name) + "</span>"; }).join("") + "</div>" : "";
    return legend + out.join("") + "</svg>" + '<div class="kt-tip" data-kt-tip="' + esc(id) + '">Move over the chart, or touch it, for one month\'s figures.</div>';
  }
  function tipText(data, i) {
    if (!data || i < 0 || i >= data.keys.length) return "";
    return "<b>" + esc(monthName(data.keys[i])) + "</b> " + data.series.map(function (s) {
      return '<span><i style="background:' + s.ink + '"></i>' + esc(s.name) + " " + esc(value(s.values[i], data.unit, data.digits)) + "</span>";
    }).join("");
  }

  // a table of the newest month: products or regions, largest first, each with its share of all exports as a bar
  function partsHtml(rows, total, what) {
    rows = (rows || []).filter(function (r) { return r && isNum(r.usd_bn); }).slice().sort(function (a, b) { return b.usd_bn - a.usd_bn; });
    if (!rows.length) return '<p class="kt-note">The newest release gives no table of ' + esc(what) + ".</p>";
    var most = rows[0].usd_bn, sum = 0;
    var body = rows.map(function (r) {
      var sh = isNum(total) && total > 0 ? 100 * r.usd_bn / total : null; sum += r.usd_bn;
      return '<tr><td class="l">' + esc(r.name) + ' <span class="kt-ko">' + esc(r.ko || "") + "</span></td><td>" + esc(bn(r.usd_bn, r.rounded === false ? 2 : 1)) + "</td><td>" + esc(pct(r.yoy_pct, 1)) +
        "</td><td>" + esc(share(sh, 1)) + '</td><td class="l kt-barcell"><span class="kt-bar" style="width:' + Math.max(1, 100 * r.usd_bn / most).toFixed(1) + '%"></span></td></tr>';
    }).join("");
    return '<table class="kt-table"><thead><tr><th class="l">' + esc(what === "products" ? "Product" : "Region") + "</th><th>Exports</th><th>On the year</th><th>Share of all exports</th><th class=\"l\">Size</th></tr></thead><tbody>" + body +
      (isNum(total) ? '<tr class="kt-total"><td class="l">' + esc(what === "products" ? "These products together" : "These regions together") + "</td><td>" + esc(bn(sum, 1)) + "</td><td></td><td>" + esc(share(100 * sum / total, 1)) + "</td><td></td></tr>" : "") + "</tbody></table>";
  }
  function figuresHtml(doc, most) {
    var rows = months(doc).slice().reverse(), shown = rows.slice(0, most || rows.length);
    if (!rows.length) return '<p class="kt-note">No month has been read.</p>';
    return '<table class="kt-table"><thead><tr><th class="l">Month</th><th>All exports</th><th>On the year</th><th>Semiconductors</th><th>On the year</th><th>Share</th><th>Balance</th><th class="l">Read from</th></tr></thead><tbody>' +
      shown.map(function (r) {
        if (r.missing) return '<tr class="kt-missing"><td class="l">' + esc(monthName(r.m)) + '</td><td colspan="6" class="l">not read: the bank could not read this month\'s release</td><td></td></tr>';
        return '<tr><td class="l">' + esc(monthName(r.m)) + "</td><td>" + esc(bn(r.exports, 1)) + "</td><td>" + esc(pct(r.exports_yoy, 1)) + "</td><td>" + esc(bn(r.chips, r.exact ? 2 : 1)) + (r.exact ? "" : "*") +
          "</td><td>" + esc(pct(r.chips_yoy, 1)) + "</td><td>" + esc(share(r.share, 1)) + "</td><td>" + esc(bn(r.balance, 1)) + '</td><td class="l">' + esc(r.from || "") + "</td></tr>";
      }).join("") + "</tbody></table>" + (rows.some(function (r) { return !r.missing && !r.exact; }) ? '<p class="kt-fine">* a whole number of 억 달러 (a hundred million dollars), from a later release\'s month-by-month line or a table without decimals.</p>' : "");
  }
  var LINK = /^https:\/\/www\.motir\.go\.kr\//;
  function sourcesHtml(doc) {
    var p = doc.publisher || {}, rel = doc.release || {}, out = ['<ul class="kt-rules">'];
    out.push("<li><b>" + esc(p.name || "Korea's trade ministry") + "</b>: " + esc(p.what || "") + ". " + esc(p.licence || "") + "." +
      (LINK.test(p.link || "") ? ' <a href="' + esc(p.link) + '" rel="noopener" target="_blank">Its press board</a>.' : "") + "</li>");
    if (rel.month) out.push("<li>The newest month, " + esc(monthName(rel.month)) + ", was read from " + esc(rel.read_from || "the release") + (rel.registered ? ", posted " + esc(day(rel.registered)) : "") + "." +
      (LINK.test(rel.link || "") ? ' <a href="' + esc(rel.link) + '" rel="noopener" target="_blank">The release</a>.' : "") + "</li>");
    (doc.notes || []).forEach(function (n) { out.push("<li>" + esc(n) + "</li>"); });
    out.push("<li><b>What this is not:</b> a forecast, a score or advice. It is what the ministry published, read by a machine; where a release could not be read the month is left empty.</li>");
    out.push("</ul>");
    var not = doc.months_listed_not_read || [], probs = doc.problems || [];
    if (not.length) out.push('<p class="kt-fine">Months the board lists whose release has not been read yet (' + not.length + "): " + esc(not.map(monthShort).join(", ")) + ". The bank works back through them, ten a day.</p>");
    if (probs.length) out.push('<details class="kt-fine"><summary>' + probs.length + " note" + (probs.length === 1 ? "" : "s") + " from the last run</summary><ul>" + probs.map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul></details>");
    return out.join("");
  }

  // under every chart, like the world chip sales page: who published the figures, and where
  function creditHtml(doc) {
    var p = (doc && doc.publisher) || {}, name = String(p.name || "Korea's Ministry of Trade, Industry and Resources").replace(/\s*\([^)]*\)/, "");
    return '<p class="kt-credit">Source: ' + esc(name) + ", monthly exports and imports releases" + (doc && doc.month ? ", through " + esc(monthName(doc.month)) : "") +
      (LINK.test(p.link || "") ? ' · <a href="' + esc(p.link) + '" rel="noopener" target="_blank">the ministry\'s press board</a>' : "") + "</p>";
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, shown = 18;
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function figures() {
      var n = months(D).length;
      $("kt-figures").innerHTML = figuresHtml(D, shown);
      $("kt-figures-count").textContent = Math.min(shown, n) + " of " + n + " months";
      $("kt-figures-open").hidden = shown >= n;
    }
    function wide(el) { return Math.floor(el.clientWidth || 640); }
    function charts() {
      Object.keys(CHARTS).forEach(function (id) {
        var el = $("kt-" + id);
        if (el) el.innerHTML = (lineSvg(D, id, wide(el)) || '<p class="kt-note">Not in this reading.</p>') + '<p class="kt-fine">' + esc(CHARTS[id].note) + "</p>" + creditHtml(D);
      });
    }
    function draw() {
      $("kt-status").innerHTML = statusHtml(D);
      if (!D.ok) return;
      $("kt-tiles").innerHTML = tilesHtml(D);
      charts();
      $("kt-items").innerHTML = partsHtml(D.items, (D.exports || {}).usd_bn, "products") + (D.items_listed_only ? '<p class="kt-fine">This release lists only the products it comments on, not the whole table.</p>' : "");
      $("kt-regions").innerHTML = partsHtml(D.regions, (D.exports || {}).usd_bn, "regions");
      figures();
      $("kt-sources").innerHTML = sourcesHtml(D);
    }
    function hover(ev) {
      var svg = ev.target.closest ? ev.target.closest("svg[data-kt-chart]") : null;
      if (!svg) return;
      var id = svg.getAttribute("data-kt-chart"), box = svg.getBoundingClientRect(), holder = svg.parentNode;
      var data = D ? chartData(D, id) : null, tip = holder.querySelector('[data-kt-tip="' + id + '"]'), cross = svg.querySelector(".kt-cross");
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
      var t = ev.target.closest ? ev.target.closest("#kt-figures-open") : null;
      if (t && D) { shown = 100000; figures(); }
    });
    return get(KEY).then(function (d) { D = d; draw(); return d; }).catch(function (e) {
      $("kt-status").innerHTML = "<b>The reading could not be read</b> (" + esc(e && e.message) + "). The engine writes it once a day.";
    });
  }

  return { KEY: KEY, INK: INK, CHARTS: CHARTS, months: months, chartData: chartData, tiles: tiles, tilesHtml: tilesHtml, meterHtml: meterHtml, statusHtml: statusHtml, lineSvg: lineSvg, tipText: tipText,
    partsHtml: partsHtml, figuresHtml: figuresHtml, sourcesHtml: sourcesHtml, creditHtml: creditHtml, mount: mount, pct: pct, share: share, bn: bn, usd: usd, monthName: monthName };
});
