/* jh-china-money.js - China money and credit (china-money.html).   jh-reskin-skip
 *
 * The figures are the People's Bank of China's own monthly tables (Money Supply; Aggregate Financing to the Real
 * Economy, flow and stock), banked by justhodl-china-money and published as data/china-money.json. Money and financing
 * are in trillion yuan, growth in percent on the year, the credit impulse in percentage points.
 * jh-reskin-skip: on this page a colour is a series (the first always the amber, the second always the blue) or a sign
 * (blue above zero, orange below). The site's build recolours every other file; the data colours live here.
 * Every function that turns the document into markup is pure, so tests read the same markup the page shows.
 * Khalid 2026-12-06: "Continue with these: What I'd add, in order" - 3. China money and credit.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHChinaMoney = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var KEY = "data/china-money.json";
  // two series, checked on this page's surface for colour-blind separation and contrast; fixed order, never by rank
  var INK = ["#c98500", "#3987e5"], ABOVE = "#3987e5", BELOW = "#d95926", GRID = "#2B2820", ZERO = "#4a463a", SURFACE = "#12110C";
  var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
  var CHARTS = {
    money: { title: "Money growth", unit: "%", digits: 1, series: [["m2_yoy", "Broad money (M2)"], ["m1_yoy", "Narrow money (M1)"]],
      note: "Percent on the year, from the published balances. Narrow money follows the bank's new definition from 2024 on (its own restated figures); earlier years are on the old one." },
    financing: { title: "Financing outstanding", unit: "%", digits: 1, series: [["financing_stock_yoy", "All financing (the bank's own growth)"], ["financing_other_than_government_bonds_yoy", "Other than government bonds"]],
      note: "Aggregate financing to the real economy, percent on the year. The second line leaves government bonds out and is worked from the balances (from 2020, when the bank's coverage of them settled)." },
    flow: { title: "New financing, twelve months", unit: "trn", digits: 1, series: [["financing_flow_12m_trn", "New financing over the last twelve months"]],
      note: "Trillion yuan. Each point is the sum of the last twelve monthly flows; a point is drawn only when all twelve are published." }
  };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fix(v, n) { return isNum(v) ? Math.abs(v).toFixed(n == null ? 1 : n) : "–"; }
  function sign(v) { return !isNum(v) ? "" : v > 0 ? "+" : v < 0 ? "−" : ""; }
  function pct(v, n) { return isNum(v) ? sign(v) + fix(v, n) + "%" : "–"; }
  function pts(v, n) { return isNum(v) ? sign(v) + fix(v, n == null ? 2 : n) : "–"; }
  // a figure too small for the places it is written to is "about nothing", not a signed zero
  function trn(v, n) { n = n == null ? 1 : n; return !isNum(v) ? "–" : v !== 0 && Math.abs(v) < 0.5 * Math.pow(10, -n) ? "≈ 0" : (v < 0 ? "−" : "") + "¥" + fix(v, n) + " trn"; }
  function monthName(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1] + " " + x[1] : "–"; }
  function monthShort(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1].slice(0, 3) + " " + x[1] : "–"; }
  function monthEnd(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1].slice(0, 3) + " " + x[1].slice(2) : "–"; }
  function day(s) { var x = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(s || "")); return x ? Number(x[3]) + " " + MONTHS[Number(x[2]) - 1] + " " + x[1] : null; }
  function trendWord(t) { return t === "quickening" || t === "slowing" || t === "steady" ? t : "trend not yet known"; }

  // [label, figure, line under it]
  function tiles(doc) {
    var m = doc.money || {}, f = doc.financing || {}, c = doc.credit_impulse || {};
    function was(v, n) { return isNum(v) ? pct(v, n) : "not held"; }
    return [
      ["Broad money (M2)", pct((m.m2 || {}).yoy_pct, 2), trn((m.m2 || {}).level_trn) + " · " + trendWord((m.m2 || {}).trend) + " · a year ago " + was((m.m2 || {}).yoy_pct_12m_ago, 2)],
      ["Narrow money (M1)", pct((m.m1 || {}).yoy_pct, 2), trn((m.m1 || {}).level_trn) + " · " + trendWord((m.m1 || {}).trend) + " · a year ago " + was((m.m1 || {}).yoy_pct_12m_ago, 2)],
      ["Narrow less broad", pts(doc.m1_less_m2_pp) + " pts", "M1 growth less M2 growth: below zero, money is being parked rather than made ready to spend"],
      ["Financing outstanding", pct(f.stock_yoy_pct, 1), trn(f.stock_trn) + " · " + trendWord(f.trend) + " · a year ago " + was(f.stock_yoy_pct_12m_ago, 1)],
      ["New financing, 12 months", trn(f.flow_12m_trn), (isNum(f.flow_12m_yoy_pct) ? pct(f.flow_12m_yoy_pct, 1) + " on the twelve months before" : "no earlier twelve months held") + " · this month " + trn(f.flow_month_trn, 2)],
      ["Credit impulse", isNum(c.pp) ? pts(c.pp) + " pts" : "–", isNum(c.pp) ? "three months ago " + pts(c.pp_3m_ago) + " · a year ago " + pts(c.pp_12m_ago) : "needs two years of flows and a balance two years back"],
      ["Government bonds' share", isNum(f.government_bonds_share_of_12m_flow_pct) ? fix(f.government_bonds_share_of_12m_flow_pct, 1) + "%" : "–", "of the last twelve months' new financing"],
      ["Other than government bonds", pct(f.other_than_government_bonds_yoy_pct, 1), "financing outstanding without government bonds, on the year"]
    ];
  }
  function tilesHtml(doc) {
    return tiles(doc).map(function (t) { return '<div class="cm-tile"><div class="cm-tl">' + esc(t[0]) + '</div><div class="cm-tv">' + esc(t[1]) + '</div><div class="cm-ts">' + esc(t[2]) + "</div></div>"; }).join("");
  }

  function statusHtml(doc) {
    if (!doc || !doc.ok) return "<b>No reading yet.</b> " + esc((doc && doc.why) || "The bank has not published its first document.");
    var seen = day(doc.seen_on_or_before), out = "<b>" + esc(monthName(doc.month)) + "</b> is the newest month the People's Bank of China has published" +
      (seen ? " (first seen here on " + esc(seen) + ")" : "") + ". " + esc(String(doc.headline || "").replace(/^China, \d{4}-\d{2}: /, "").replace(/ STALE:.*$/, "").replace(/^[a-z]/, function (c) { return c.toUpperCase(); }));
    if (doc.stale) out += ' <b class="cm-warn">Stale: the newest month is ' + esc(doc.months_behind) + " months old.</b>";
    else out += " The bank publishes a month about the 10th to the 15th of the next.";
    if ((doc.problems || []).length) out += ' <span class="cm-warn">At the last check: ' + esc(doc.problems[0]) + "</span>";
    return out;
  }

  // ---- charts: one axis, thin lines, a legend when there are two series, the last figure written at the line's end
  function scale(values, zero) {
    var lo = Infinity, hi = -Infinity;
    values.forEach(function (v) { if (isNum(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } });
    if (lo === Infinity) return null;
    if (zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    var pad = ((hi - lo) || 1) * 0.08;
    return [lo - pad, hi + pad];
  }
  function ticks(lo, hi) {
    var span = hi - lo, step = Math.pow(10, Math.floor(Math.log(span / 4) / Math.LN10)), out = [];
    [5, 2, 1].forEach(function (k) { if (span / (step * k) >= 3 && !out.length) step = step * k; });
    for (var v = Math.ceil(lo / step) * step; v <= hi + 1e-9; v += step) out.push(Math.round(v / step) * step);
    return out;
  }
  // the drawing is as wide, in its own units, as the box it sits in on the screen: a figure is the same size on a desk and on a phone
  function frame(months, lo, hi, opts) {
    var w = Math.max(300, Math.min(1000, Math.round(opts.w || 640))), narrow = w < 480, h = narrow ? 230 : 250, l = 46, r = 120, t = 14, b = 28, n = months.length;   // r: room for "−2.79 pts Oct 26" at the line's end
    var perYear = (w - l - r) * 12 / Math.max(1, n - 1), every = perYear >= 36 ? 1 : perYear >= 18 ? 2 : 5;
    function X(i) { return l + (w - l - r) * (n > 1 ? i / (n - 1) : 0.5); }
    function Y(v) { return t + (h - t - b) * (1 - (v - lo) / (hi - lo)); }
    var out = ['<svg class="cm-chart" viewBox="0 0 ' + w + " " + h + '" role="img" aria-label="' + esc(opts.label) + '" data-cm-chart="' + esc(opts.id) + '" data-w="' + w + '" data-l="' + l + '" data-r="' + r + '" data-n="' + n + '">'];
    ticks(lo, hi).forEach(function (v) {
      out.push('<line x1="' + l + '" x2="' + (w - r) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="' + (v === 0 ? ZERO : GRID) + '" stroke-width="1"/>');
      out.push('<text class="cm-ax" x="' + (l - 8) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + esc(opts.fmt(v)) + "</text>");
    });
    months.forEach(function (m, i) { if (/-01$/.test(m) && Number(m.slice(0, 4)) % every === 0) out.push('<text class="cm-ax" x="' + X(i).toFixed(1) + '" y="' + (h - 8) + '" text-anchor="middle">' + m.slice(0, 4) + "</text>"); });
    return { out: out, X: X, Y: Y, w: w, h: h, l: l, r: r, t: t, b: b };
  }
  // what a chart draws: the months from the first one any of its series has, and each series' figures (null where not published)
  function chartData(history, id) {
    var months = (history || {}).months || [];
    var spec = id === "impulse" ? { unit: "pts", digits: 2, series: [["credit_impulse_pp", "Credit impulse"]] } : CHARTS[id];
    if (!spec || months.length < 2) return null;
    var data = spec.series.map(function (s) { return (history[s[0]] || []).slice(0, months.length); });
    var first = months.length;
    data.forEach(function (ys) { ys.forEach(function (v, i) { if (isNum(v) && i < first) first = i; }); });
    if (first >= months.length - 1) return null;
    return { months: months.slice(first), unit: spec.unit, digits: spec.digits,
      series: spec.series.map(function (s, k) { var ys = data[k].slice(first); while (ys.length < months.length - first) ys.push(null); return { name: s[1], ink: INK[k], values: ys }; }) };
  }
  function lineSvg(history, id, width) {
    var spec = CHARTS[id], cd = spec ? chartData(history, id) : null;
    if (!cd) return "";
    var months = cd.months, data = cd.series.map(function (s) { return s.values; });
    var sc = scale([].concat.apply([], data), spec.unit === "%" && id !== "flow");
    if (!sc) return "";
    var fmt = spec.unit === "%" ? function (v) { return pct(v, 0); } : function (v) { return fix(v, 0); };
    var f = frame(months, sc[0], sc[1], { id: id, label: spec.title + ", month by month", fmt: fmt, w: width });
    var ends = [];
    data.forEach(function (ys, k) {
      var runs = [], run = [];
      ys.forEach(function (v, i) { if (isNum(v)) run.push(f.X(i).toFixed(1) + "," + f.Y(v).toFixed(1)); else if (run.length) { runs.push(run); run = []; } });
      if (run.length) runs.push(run);
      runs.forEach(function (p) { f.out.push('<polyline fill="none" stroke="' + INK[k] + '" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" points="' + p.join(" ") + '"/>'); });
      for (var i = ys.length - 1; i >= 0; i--) if (isNum(ys[i])) { ends.push([k, i, ys[i]]); break; }
    });
    ends.sort(function (a, b) { return f.Y(a[2]) - f.Y(b[2]); });
    var lastY = -99;
    ends.forEach(function (e) {
      var y = Math.max(f.Y(e[2]) + 4, lastY + 14); lastY = y;
      f.out.push('<circle cx="' + f.X(e[1]).toFixed(1) + '" cy="' + f.Y(e[2]).toFixed(1) + '" r="4" fill="' + INK[e[0]] + '" stroke="' + SURFACE + '" stroke-width="2"/>');
      f.out.push('<text class="cm-val" x="' + (f.X(e[1]) + 9).toFixed(1) + '" y="' + y.toFixed(1) + '">' + esc((spec.unit === "%" ? pct(e[2], spec.digits) : "¥" + fix(e[2], spec.digits) + " trn") + " " + monthEnd(months[e[1]])) + "</text>");
    });
    f.out.push('<line class="cm-cross" x1="0" x2="0" y1="' + f.t + '" y2="' + (f.h - f.b) + '" stroke="#8a836f" stroke-width="1" visibility="hidden"/>');
    var legend = spec.series.length > 1 ? '<div class="cm-legend">' + spec.series.map(function (s, k) { return '<span><i style="background:' + INK[k] + '"></i>' + esc(s[1]) + "</span>"; }).join("") + "</div>" : "";
    return legend + f.out.join("") + "</svg>" + '<div class="cm-tip" data-cm-tip="' + esc(id) + '">Move over the chart, or touch it, for a month\'s figures.</div>';
  }
  function impulseSvg(history, width) {
    var cd = chartData(history, "impulse");
    if (!cd) return "";
    var months = cd.months, ys = cd.series[0].values;
    var sc = scale(ys, true), f = frame(months, sc[0], sc[1], { id: "impulse", label: "Credit impulse, month by month", fmt: function (v) { return pts(v, 0); }, w: width });
    var bw = Math.max(1.5, (f.w - f.l - f.r) / months.length - 2), last = -1;
    ys.forEach(function (v, i) {
      if (!isNum(v)) return;
      var y0 = f.Y(0), y1 = f.Y(v);
      f.out.push('<rect x="' + (f.X(i) - bw / 2).toFixed(1) + '" y="' + Math.min(y0, y1).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.max(1, Math.abs(y1 - y0)).toFixed(1) + '" fill="' + (v >= 0 ? ABOVE : BELOW) + '"/>');
      last = i;
    });
    if (last >= 0) f.out.push('<text class="cm-val" x="' + (f.X(last) + 9).toFixed(1) + '" y="' + (f.Y(ys[last]) + 4).toFixed(1) + '">' + esc(pts(ys[last]) + " pts " + monthEnd(months[last])) + "</text>");
    f.out.push('<line class="cm-cross" x1="0" x2="0" y1="' + f.t + '" y2="' + (f.h - f.b) + '" stroke="#8a836f" stroke-width="1" visibility="hidden"/>');
    return '<div class="cm-legend"><span><i style="background:' + ABOVE + '"></i>above zero: credit is quickening</span><span><i style="background:' + BELOW + '"></i>below zero: it is slowing</span></div>' +
      f.out.join("") + "</svg>" + '<div class="cm-tip" data-cm-tip="impulse">Move over the chart, or touch it, for a month\'s figure.</div>';
  }
  function tipText(data, i) {
    if (!data || i < 0 || i >= data.months.length) return "";
    return "<b>" + esc(monthName(data.months[i])) + "</b> " + data.series.map(function (s) {
      var v = s.values[i], text = !isNum(v) ? "not published" : data.unit === "%" ? pct(v, 2) : data.unit === "pts" ? pts(v) + " pts" : "¥" + fix(v, 2) + " trn";
      return '<span><i style="background:' + (data.unit === "pts" && isNum(v) ? (v >= 0 ? ABOVE : BELOW) : s.ink) + '"></i>' + esc(s.name) + " " + esc(text) + "</span>";
    }).join("");
  }

  function componentsHtml(doc) {
    var rows = doc.components || [];
    if (!rows.length) return '<p class="cm-note">The components are not in this document.</p>';
    var head = "<tr><th class=\"l\">Component</th><th title=\"balance outstanding at the month's end\">Balance</th><th>Share</th><th title=\"the bank's own growth on the year\">On the year</th>" +
      "<th>This month</th><th>Twelve months</th><th title=\"against the twelve months before\">Change</th></tr>";
    var body = rows.map(function (c) {
      return '<tr><td class="l">' + esc(c.name) + "</td><td>" + esc(trn(c.stock_trn, 2)) + "</td><td>" + (isNum(c.share_of_stock_pct) ? fix(c.share_of_stock_pct, 1) + "%" : "–") + "</td><td>" + esc(pct(c.stock_yoy_pct, 1)) +
        "</td><td>" + esc(trn(c.flow_month_trn, 2)) + "</td><td>" + esc(trn(c.flow_12m_trn, 2)) + "</td><td>" + (isNum(c.flow_12m_change_trn) ? esc(sign(c.flow_12m_change_trn) + "¥" + fix(c.flow_12m_change_trn, 2) + " trn") : "–") + "</td></tr>";
    }).join("");
    var f = doc.financing || {};
    var foot = '<tr class="cm-total"><td class="l">All financing (the bank\'s total)</td><td>' + esc(trn(f.stock_trn, 2)) + "</td><td>100.0%</td><td>" + esc(pct(f.stock_yoy_pct, 1)) + "</td><td>" + esc(trn(f.flow_month_trn, 2)) +
      "</td><td>" + esc(trn(f.flow_12m_trn, 2)) + "</td><td>–</td></tr>";
    return '<table class="cm-table"><thead>' + head + "</thead><tbody>" + body + foot + "</tbody></table>";
  }
  function figuresHtml(doc, most) {
    var h = doc.history || {}, months = h.months || [], n = months.length, from = Math.max(0, n - (most || n));
    var cols = [["m2_yoy", "M2", 2, "%"], ["m1_yoy", "M1", 2, "%"], ["m0_yoy", "Cash (M0)", 2, "%"], ["financing_stock_yoy", "Financing", 1, "%"], ["financing_other_than_government_bonds_yoy", "Without gov. bonds", 1, "%"],
      ["financing_flow_trn", "New, month", 2, "trn"], ["financing_flow_12m_trn", "New, 12 months", 2, "trn"], ["credit_impulse_pp", "Impulse", 2, "pts"]];
    var head = '<tr><th class="l">Month</th>' + cols.map(function (c) { return "<th>" + esc(c[1]) + "</th>"; }).join("") + "</tr>", body = [];
    for (var i = n - 1; i >= from; i--) {
      body.push('<tr><td class="l">' + esc(monthShort(months[i])) + "</td>" + cols.map(function (c) {
        var v = (h[c[0]] || [])[i];
        return "<td>" + esc(!isNum(v) ? "–" : c[3] === "%" ? pct(v, c[2]) : c[3] === "pts" ? pts(v, c[2]) : fix(v, c[2]) === "–" ? "–" : (v < 0 ? "−" : "") + fix(v, c[2])) + "</td>";
      }).join("") + "</tr>");
    }
    return '<table class="cm-table"><thead>' + head + "</thead><tbody>" + body.join("") + "</tbody></table>";
  }
  function notesHtml(doc) {
    var src = doc.source || {}, tables = doc.tables || {}, names = { money: "Money Supply", afre_flow: "Aggregate Financing to the Real Economy (Flow)", afre_stock: "Aggregate Financing to the Real Economy (Stock)" };
    var links = Object.keys(names).filter(function (k) { return tables[k] && /^https:\/\/www\.pbc\.gov\.cn\//.test(String(tables[k].address || "")); }).map(function (k) {
      return '<a href="' + esc(tables[k].address) + '" target="_blank" rel="noopener">' + esc(names[k]) + "</a>";
    });
    return '<ul class="cm-rules">' + (doc.notes || []).map(function (t) { return "<li>" + esc(t) + "</li>"; }).join("") +
      "<li><b>Source:</b> " + esc(src.publisher || "The People's Bank of China") + (/^https:\/\/www\.pbc\.gov\.cn\//.test(String(src.page || "")) ? ' - <a href="' + esc(src.page) + '" target="_blank" rel="noopener">its statistics pages</a>' : "") +
      (links.length ? ". This year's tables as read: " + links.join(", ") : "") + ". The words on this page are a description of what the bank published, not advice.</li></ul>";
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, shown = 24;
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function figures() {
      var n = ((D.history || {}).months || []).length;
      $("cm-figures").innerHTML = figuresHtml(D, shown);
      $("cm-figures-count").textContent = Math.min(shown, n) + " of " + n + " months";
      $("cm-figures-open").hidden = shown >= n;
    }
    function wide(el) { return Math.floor(el.clientWidth || 640); }
    function charts() {
      ["money", "financing", "flow"].forEach(function (id) { var el = $("cm-" + id); el.innerHTML = lineSvg(D.history, id, wide(el)) + '<p class="cm-fine">' + esc(CHARTS[id].note) + "</p>"; });
      var el = $("cm-impulse");
      el.innerHTML = (impulseSvg(D.history, wide(el)) || '<p class="cm-note">No impulse yet: it needs two years of flows and a balance two years back.</p>') +
        '<p class="cm-fine">' + esc((D.credit_impulse || {}).definition || "") + ". In percentage points; a description of the credit cycle's turn, not a forecast.</p>";
      try {
        ["money", "financing", "flow", "impulse"].forEach(function (id) {
          var box = $("cm-" + id), cd = box && box.querySelector("svg") ? chartData(D.history, id) : null;
          if (cd) (win.__jhcmQ = win.__jhcmQ || []).push([box, { x: cd.months, series: cd.series.map(function (s) { return s.values; }), names: cd.series.map(function (s) { return s.name; }), colors: cd.series.map(function (s) { return s.ink; }), label: id === "impulse" ? "Credit impulse" : CHARTS[id].title }]);
        });
      } catch (e) {}
    }
    function draw() {
      $("cm-status").innerHTML = statusHtml(D);
      if (!D.ok) return;
      $("cm-tiles").innerHTML = tilesHtml(D);
      charts();
      $("cm-components").innerHTML = componentsHtml(D);
      figures();
      $("cm-notes").innerHTML = notesHtml(D);
    }
    function hover(ev) {
      var svg = ev.target.closest ? ev.target.closest("svg[data-cm-chart]") : null;
      if (!svg) return;
      var id = svg.getAttribute("data-cm-chart"), box = svg.getBoundingClientRect(), holder = svg.parentNode;
      var data = D ? chartData(D.history, id) : null, tip = holder.querySelector('[data-cm-tip="' + id + '"]'), cross = svg.querySelector(".cm-cross");
      if (!data || !tip || !box.width) return;
      var l = Number(svg.getAttribute("data-l")), r = Number(svg.getAttribute("data-r")), n = data.months.length;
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
      var t = ev.target.closest ? ev.target.closest("#cm-figures-open") : null;
      if (t && D) { shown = 100000; figures(); }
    });
    return get(KEY).then(function (d) { D = d; draw(); return d; }).catch(function (e) {
      $("cm-status").innerHTML = "<b>The reading could not be read</b> (" + esc(e && e.message) + "). The bank writes it once a day.";
    });
  }

  return { KEY: KEY, INK: INK, CHARTS: CHARTS, chartData: chartData, tiles: tiles, tilesHtml: tilesHtml, statusHtml: statusHtml, lineSvg: lineSvg, impulseSvg: impulseSvg, tipText: tipText,
    componentsHtml: componentsHtml, figuresHtml: figuresHtml, notesHtml: notesHtml, mount: mount, pct: pct, pts: pts, trn: trn, monthName: monthName };
});
