/* jh-reskin-skip
 * jh-month-charts.js - month-by-month line charts, drawn the way the world chip sales page draws them.
 *
 * One drawing for every page that charts monthly figures: a line for each series, the newest value labelled at the
 * right end, gridlines and a zero (or reference) line, optional shaded stretches (downturns), a span switch
 * (5 years / 10 years / all), and a tip line under the chart that gives one month's figures when the pointer or a
 * finger is on it. The page supplies its own rows ({m: "YYYY-MM", field: number, ...}, oldest first), its chart
 * specs and its source line; this module only draws. It sends nothing anywhere.
 *
 * Every chart carries a Level / YoY switch (2026-12-17).
 *
 * Used by taiwan-revenue.html (jh-taiwan-revenue.js) and global-cycle.html (jh-global-cycle-charts.js).
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHMonthCharts = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  // the validated four-series set on a dark surface (#12110c); text never wears a series colour
  var INK = ["#c98500", "#3987e5", "#d95926", "#2fa39a"], GRID = "#2B2820", ZERO = "#4a463a", SURFACE = "#12110C", DOWN = "rgba(217,89,38,0.10)";
  var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
  var SPANS = { "5": 60, "10": 120, "all": 100000 };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fix(v, n) { return isNum(v) ? Math.abs(v).toFixed(n == null ? 1 : n) : "–"; }
  function sign(v) { return !isNum(v) ? "" : v > 0 ? "+" : v < 0 ? "−" : ""; }
  function pct(v, n) { return isNum(v) ? sign(v) + fix(v, n) + "%" : "–"; }
  function share(v, n) { return isNum(v) ? (v < 0 ? "−" : "") + fix(v, n) + "%" : "–"; }
  function plain(v, n) { return isNum(v) ? (v < 0 ? "−" : "") + fix(v, n) : "–"; }
  function monthName(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1] + " " + x[1] : "–"; }
  function monthShort(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1].slice(0, 3) + " " + x[1].slice(2) : "–"; }

  // how a spec's numbers read: "%" a change, "pc" a share, "pts" index points; a spec may bring its own value/axis
  function value(spec, v, digits) {
    if (!isNum(v)) return "–";
    if (spec.value) return spec.value(v, digits);
    return spec.unit === "%" ? pct(v, digits) : spec.unit === "pc" ? share(v, digits) : plain(v, digits);
  }
  function axis(spec, v) {
    if (spec.axis) return spec.axis(v);
    return spec.unit === "%" ? pct(v, 0) : spec.unit === "pc" ? share(v, 0) : plain(v, Math.abs(v) < 10 && v % 1 ? 1 : 0);
  }

  function cut(rows, span) {
    var all = (rows || []).filter(function (r) { return r && /^\d{4}-\d{2}$/.test(r.m); });
    return all.slice(Math.max(0, all.length - (SPANS[span] || all.length)));
  }
  function chartData(rows, spec, span) {
    var rs = cut(rows, span);
    if (!spec || rs.length < 2) return null;
    var first = rs.length, last = -1;
    rs.forEach(function (row, i) { spec.series.forEach(function (s) { if (isNum(row[s[0]])) { if (i < first) first = i; if (i > last) last = i; } }); });
    if (last - first < 1) return null;
    var part = rs.slice(first, last + 1);
    return { keys: part.map(function (r) { return r.m; }), spec: spec, digits: spec.digits,
      series: spec.series.map(function (s, k) { return { field: s[0], name: s[1], ink: INK[k % INK.length], values: part.map(function (r) { return isNum(r[s[0]]) ? r[s[0]] : null; }) }; }) };
  }
  // 2026-12-17 (Khalid: "Add percent change from a year ago to all charts in my system"): every chart this kit draws
  // gets its own Level / YoY switch. YoY % where a series is a level that stays above zero; where it is already a rate,
  // a share or a change, or crosses zero, the change from the same month a year earlier in its own units (points).
  var VIEWS = {}, LAST = {}, LASTSPAN = {};
  function monthIndex(m) { return Number(m.slice(0, 4)) * 12 + Number(m.slice(5, 7)) - 1; }
  function alreadyYearly(spec) {
    if (spec.noYoy) return true;
    var words = [spec.title].concat(spec.series.map(function (s) { return s[1]; })).join(" ");
    return /year[- ]over[- ]year|from a year|on a year|y\/y|\byoy\b|12[- ]month change|annual change|vs\.? a year/i.test(words);
  }
  function yoyKind(rows, spec) {
    if (alreadyYearly(spec)) return "";
    if (spec.unit === "%" || spec.unit === "pc") return "pts";
    var pos = true;
    (rows || []).forEach(function (r) { spec.series.forEach(function (s) { if (isNum(r[s[0]]) && r[s[0]] <= 0) pos = false; }); });
    return pos ? "pct" : "pts";
  }
  function yoyRows(rows, spec, kind) {
    var at = {};
    (rows || []).forEach(function (r) { if (r && /^\d{4}-\d{2}$/.test(r.m)) at[monthIndex(r.m)] = r; });
    return (rows || []).filter(function (r) { return r && /^\d{4}-\d{2}$/.test(r.m); }).map(function (r) {
      var was = at[monthIndex(r.m) - 12], o = { m: r.m };
      spec.series.forEach(function (s) {
        var v = r[s[0]], b = was ? was[s[0]] : null;
        o[s[0]] = isNum(v) && isNum(b) ? (kind === "pct" ? (b > 0 ? (v / b - 1) * 100 : null) : v - b) : null;
      });
      return o;
    });
  }
  function yoySpec(spec, kind) {
    var unitWord = spec.unit === "%" || spec.unit === "pc" ? " pts" : "";
    var o = {}; Object.keys(spec).forEach(function (k) { o[k] = spec[k]; });
    o.title = spec.title + (kind === "pct" ? ", percent change from a year ago" : ", change from a year ago");
    o.zero = true; o.ref = null; o.value = null; o.axis = null; o.thin = spec.thin;
    if (kind === "pct") o.unit = "%";
    else {
      o.unit = "chg";
      o.value = function (v, digits) { return isNum(v) ? sign(v) + fix(v, digits == null ? 1 : digits) + unitWord : "–"; };
      o.axis = function (v) { return isNum(v) ? sign(v) + fix(v, Math.abs(v) < 10 && v % 1 ? 1 : 0) : "–"; };
    }
    return o;
  }
  function viewHtml(id, kind, on) {
    var label = kind === "pct" ? "YoY %" : "YoY chg";
    var tip = kind === "pct" ? "Percent change from the same month a year earlier" : "Change from the same month a year earlier, in the chart's own units";
    return '<div class="mc-views" role="group" aria-label="Level or change from a year ago">' +
      '<button type="button" class="mc-vbtn" data-mc-view="' + esc(id) + ':lvl" aria-pressed="' + (on === "yoy" ? "false" : "true") + '" title="The figures as published">Level</button>' +
      '<button type="button" class="mc-vbtn" data-mc-view="' + esc(id) + ':yoy" aria-pressed="' + (on === "yoy" ? "true" : "false") + '" title="' + esc(tip) + '">' + label + "</button></div>";
  }
  function scale(values, zero, ref) {
    var lo = Infinity, hi = -Infinity;
    values.forEach(function (v) { if (isNum(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } });
    if (lo === Infinity) return null;
    if (zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (isNum(ref)) { lo = Math.min(lo, ref); hi = Math.max(hi, ref); }
    var pad = ((hi - lo) || 1) * 0.08;
    return [zero && lo === 0 ? 0 : lo - pad, hi + pad];
  }
  function ticks(lo, hi) {
    var span = hi - lo, step = Math.pow(10, Math.floor(Math.log(span / 4) / Math.LN10)), out = [];
    [5, 2, 1].forEach(function (k) { if (span / (step * k) >= 3 && !out.length) step = step * k; });
    for (var v = Math.ceil(lo / step) * step; v <= hi + 1e-9; v += step) out.push(Math.round(v / step) * step);
    return out;
  }

  // the drawing is as wide, in its own units, as the box it sits in: a figure is the same size on a desk and on a phone
  // bands: [{start: "YYYY-MM", end: "YYYY-MM"}] stretches to shade (a downturn, a contraction)
  function lineSvg(id, rows, spec, span, width, bands) {
    var kind = spec ? yoyKind(rows, spec) : "", view = kind && VIEWS[id] === "yoy" ? "yoy" : "lvl", switcher = kind ? viewHtml(id, kind, view) : "";
    LASTSPAN[id] = span;
    if (view === "yoy") { rows = yoyRows(rows, spec, kind); spec = yoySpec(spec, kind); }
    var cd = chartData(rows, spec, span);
    LAST[id] = cd;
    if (!cd) return view === "yoy" ? switcher + '<div class="mc-note">Under a year of history in this span, so no change from a year ago yet.</div>' : "";
    var all = [].concat.apply([], cd.series.map(function (s) { return s.values; })), sc = scale(all, spec.zero, spec.ref);
    if (!sc) return "";
    var w = Math.max(300, Math.min(1100, Math.round(width || 640))), narrow = w < 480, h = narrow ? 230 : 260, l = narrow ? 50 : 62, r = narrow ? 78 : 132, t = 14, b = 28, n = cd.keys.length, lo = sc[0], hi = sc[1];
    function X(i) { return l + (w - l - r) * (n > 1 ? i / (n - 1) : 0.5); }
    function Y(v) { return t + (h - t - b) * (1 - (v - lo) / (hi - lo)); }
    var perMonth = (w - l - r) / Math.max(1, n - 1), years = perMonth >= 46 ? 0 : perMonth >= 8 ? 1 : perMonth >= 3 ? 2 : perMonth >= 1.2 ? 5 : 10;
    var out = ['<svg class="mc-chart" viewBox="0 0 ' + w + " " + h + '" role="img" aria-label="' + esc(spec.title + ", month by month") + '" data-mc-chart="' + esc(id) +
      '" data-w="' + w + '" data-l="' + l + '" data-r="' + r + '" data-n="' + n + '">'];
    if (bands && bands.length) {
      var idx = {}; cd.keys.forEach(function (k, i) { idx[k] = i; });
      var firstKey = cd.keys[0], lastKey = cd.keys[n - 1];
      bands.forEach(function (p) {
        if (!p || p.end < firstKey || p.start > lastKey) return;
        var a = idx[p.start], z = idx[p.end];
        a = a == null ? 0 : a; z = z == null ? n - 1 : z;
        out.push('<rect class="mc-band" x="' + Math.max(l, X(a) - perMonth / 2).toFixed(1) + '" y="' + t + '" width="' + Math.max(1, Math.min(w - r, X(z) + perMonth / 2) - Math.max(l, X(a) - perMonth / 2)).toFixed(1) +
          '" height="' + (h - t - b) + '" fill="' + DOWN + '"/>');
      });
    }
    ticks(lo, hi).forEach(function (v) {
      var line = v === 0 || (isNum(spec.ref) && Math.abs(v - spec.ref) < 1e-9);
      out.push('<line class="' + (line ? "mc-zl" : "mc-gl") + '" x1="' + l + '" x2="' + (w - r) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="' + (line ? ZERO : GRID) + '" stroke-width="1"/>');
      out.push('<text class="mc-ax" x="' + (l - 8) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + esc(axis(spec, v)) + "</text>");
    });
    if (isNum(spec.ref)) out.push('<line class="mc-ref" x1="' + l + '" x2="' + (w - r) + '" y1="' + Y(spec.ref).toFixed(1) + '" y2="' + Y(spec.ref).toFixed(1) + '" stroke="#6a6455" stroke-width="1" stroke-dasharray="4 3"/>');
    cd.keys.forEach(function (k, i) {
      var mo = Number(k.slice(5, 7)), yr = Number(k.slice(0, 4));
      var show = years === 0 ? true : mo === 1 && yr % years === 0;
      if (show) out.push('<text class="mc-ax" x="' + X(i).toFixed(1) + '" y="' + (h - 8) + '" text-anchor="middle">' + esc(years === 0 ? monthShort(k) : String(yr)) + "</text>");
    });
    var ends = [];
    cd.series.forEach(function (s, k) {
      var runs = [], run = [];
      s.values.forEach(function (v, i) { if (isNum(v)) run.push([X(i), Y(v)]); else if (run.length) { runs.push(run); run = []; } });
      if (run.length) runs.push(run);
      runs.forEach(function (p) {
        if (p.length === 1) out.push('<circle class="mc-lone" cx="' + p[0][0].toFixed(1) + '" cy="' + p[0][1].toFixed(1) + '" r="3" fill="' + s.ink + '"/>');
        else out.push('<polyline fill="none" stroke="' + s.ink + '" stroke-width="' + (k === 0 && spec.thin ? 1.2 : 2) + '" stroke-linejoin="round" stroke-linecap="round" points="' +
          p.map(function (q) { return q[0].toFixed(1) + "," + q[1].toFixed(1); }).join(" ") + '"/>');
      });
      for (var i = s.values.length - 1; i >= 0; i--) if (isNum(s.values[i])) { ends.push([k, i, s.values[i]]); break; }
    });
    ends.sort(function (a, b2) { return Y(a[2]) - Y(b2[2]); });
    var lastY = -99;
    ends.forEach(function (e) {
      var y = Math.max(Y(e[2]) + 4, lastY + 14), dot = cd.series.length > 1; lastY = y;
      out.push('<circle class="mc-dot" cx="' + X(e[1]).toFixed(1) + '" cy="' + Y(e[2]).toFixed(1) + '" r="4" fill="' + cd.series[e[0]].ink + '" stroke="' + SURFACE + '" stroke-width="2"/>');
      if (dot) out.push('<circle class="mc-key" cx="' + (w - r + 12) + '" cy="' + (y - 4).toFixed(1) + '" r="3" fill="' + cd.series[e[0]].ink + '"/>');
      out.push('<text class="mc-val" x="' + (w - r + (dot ? 20 : 9)) + '" y="' + y.toFixed(1) + '">' + esc(value(spec, e[2], spec.endDigits == null ? 1 : spec.endDigits) + (narrow ? "" : " " + monthShort(cd.keys[e[1]]))) + "</text>");
    });
    out.push('<line class="mc-cross" x1="0" x2="0" y1="' + t + '" y2="' + (h - b) + '" stroke="#8a836f" stroke-width="1" visibility="hidden"/>');
    var legend = cd.series.length > 1 ? '<div class="mc-legend">' + cd.series.map(function (s) { return '<span><i style="background:' + s.ink + '"></i>' + esc(s.name) + "</span>"; }).join("") + "</div>" : "";
    return switcher + legend + out.join("") + "</svg>" + '<div class="mc-tip" data-mc-tip="' + esc(id) + '">Move over the chart, or touch it, for one month\'s figures.</div>';
  }
  function tipText(cd, i) {
    if (!cd || i < 0 || i >= cd.keys.length) return "";
    return "<b>" + esc(monthName(cd.keys[i])) + "</b> " + cd.series.map(function (s) {
      return '<span><i style="background:' + s.ink + '"></i>' + esc(s.name) + " " + esc(value(cd.spec, s.values[i], cd.digits)) + "</span>";
    }).join("");
  }
  // the span switch: [["5", "5 years"], ["10", "10 years"], ["all", "Since 2014"]]
  function spansHtml(list, on) {
    return '<div class="mc-spans" role="group" aria-label="How much history the charts show">' + list.map(function (s) {
      return '<button type="button" class="mc-btn" data-mc-span="' + esc(s[0]) + '" aria-pressed="' + (s[0] === on ? "true" : "false") + '">' + esc(s[1]) + "</button>";
    }).join("") + "</div>";
  }

  // colours come from the page where it sets them (--mc-panel, --mc-line, --mc-zero, --mc-txt, --mc-mute, --mc-dim, --mc-acc); the
  // defaults are the site's dark gold set
  var MONO = "'IBM Plex Mono',ui-monospace,Menlo,Consolas,monospace";
  var CSS = ".mc-chart{display:block;width:100%;height:auto;touch-action:pan-y}" +
    ".mc-gl{stroke:var(--mc-line,#2B2820)}.mc-zl{stroke:var(--mc-zero,#4a463a)}.mc-dot{stroke:var(--mc-panel,#12110C)}" +
    ".mc-ax{fill:var(--mc-dim,#8a836f);font-family:" + MONO + ";font-size:11px}" +
    ".mc-val{fill:var(--mc-txt,#e8e2d4);font-family:" + MONO + ";font-size:11px}" +
    ".mc-legend{display:flex;flex-wrap:wrap;gap:6px 16px;font-size:11.5px;color:var(--mc-mute,#b5ad99);margin:0 0 6px}" +
    ".mc-legend span,.mc-tip span{display:inline-flex;align-items:center;gap:6px}" +
    ".mc-legend i,.mc-tip i{display:inline-block;width:14px;height:3px;border-radius:2px}" +
    ".mc-tip{font-family:" + MONO + ";font-size:11.5px;color:var(--mc-mute,#b5ad99);min-height:20px;margin-top:6px;display:flex;flex-wrap:wrap;gap:4px 16px}" +
    ".mc-tip b{color:var(--mc-txt,#e8e2d4);font-weight:600}" +
    ".mc-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(520px,100%),1fr));gap:14px}" +
    ".mc-wrap{background:var(--mc-panel,#12110C);border:1px solid var(--mc-line,#2B2820);border-radius:8px;padding:12px 14px;min-width:0;color:var(--mc-txt,#e8e2d4)}" +
    ".mc-wrap.mc-wide{grid-column:1/-1}" +
    ".mc-h{font-family:" + MONO + ";font-size:11px;letter-spacing:1.2px;text-transform:uppercase;color:var(--mc-mute,#b5ad99);margin:0 0 8px}" +
    ".mc-fine{color:var(--mc-dim,#8a836f);font-size:11.5px;margin:8px 0 0;line-height:1.6}" +
    ".mc-credit{color:var(--mc-dim,#8a836f);font-size:11px;margin:6px 0 0;font-family:" + MONO + "}" +
    ".mc-credit a{color:var(--mc-mute,#b5ad99)}" +
    ".mc-spans{display:flex;gap:6px;margin:0 0 10px;flex-wrap:wrap}" +
    ".mc-btn{background:var(--mc-panel,#12110C);color:var(--mc-txt,#e8e2d4);border:1px solid var(--mc-line,#3A3628);border-radius:6px;padding:5px 11px;font-family:" + MONO + ";font-size:11px;cursor:pointer}" +
    ".mc-btn:hover,.mc-btn[aria-pressed=true]{border-color:var(--mc-acc,#F0B429);color:var(--mc-acc,#F0B429)}" +
    ".mc-note{color:var(--mc-mute,#b5ad99);font-size:12px;margin:0 0 8px}" +
    ".mc-views{display:flex;gap:4px;justify-content:flex-end;margin:0 0 4px}" +
    ".mc-vbtn{background:transparent;color:var(--mc-dim,#8a836f);border:1px solid var(--mc-line,#3A3628);border-radius:5px;padding:2px 8px;font-family:" + MONO + ";font-size:10.5px;cursor:pointer}" +
    ".mc-vbtn:hover,.mc-vbtn[aria-pressed=true]{border-color:var(--mc-acc,#F0B429);color:var(--mc-acc,#F0B429)}";
  function style(doc) {
    if (!doc || !doc.head || doc.getElementById("jh-mc-style")) return;
    var el = doc.createElement("style");
    el.id = "jh-mc-style";
    el.textContent = CSS;
    doc.head.appendChild(el);
  }

  // hover, touch and the span switch for every chart this module drew in the page. dataFor(id) gives the chart's
  // current data (chartData), onSpan(span) redraws; both belong to the page.
  function wire(win, dataFor, onSpan) {
    var doc = win.document;
    function hover(ev) {
      var svg = ev.target && ev.target.closest ? ev.target.closest("svg[data-mc-chart]") : null;
      if (!svg) return;
      var id = svg.getAttribute("data-mc-chart"), box = svg.getBoundingClientRect(), holder = svg.parentNode;
      var cd = LAST[id] || dataFor(id), tip = holder.querySelector('[data-mc-tip="' + id + '"]'), cross = svg.querySelector(".mc-cross");
      if (!cd || !tip || !box.width) return;
      var l = Number(svg.getAttribute("data-l")), r = Number(svg.getAttribute("data-r")), n = cd.keys.length;
      var w = Number(svg.getAttribute("data-w")), x = (ev.clientX - box.left) / box.width * w, i = Math.max(0, Math.min(n - 1, Math.round((x - l) / (w - l - r) * (n - 1))));
      var cx = l + (w - l - r) * (n > 1 ? i / (n - 1) : 0.5);
      if (cross) { cross.setAttribute("x1", cx.toFixed(1)); cross.setAttribute("x2", cx.toFixed(1)); cross.setAttribute("visibility", "visible"); }
      tip.innerHTML = tipText(cd, i);
    }
    doc.addEventListener("mousemove", hover);
    doc.addEventListener("touchstart", function (ev) { if (ev.touches && ev.touches[0]) hover({ target: ev.target, clientX: ev.touches[0].clientX }); }, { passive: true });
    doc.addEventListener("click", function (ev) {
      var vb = ev.target && ev.target.closest ? ev.target.closest("[data-mc-view]") : null;
      if (vb) {
        var pv = vb.getAttribute("data-mc-view"), cut2 = pv.lastIndexOf(":"), vid = pv.slice(0, cut2);
        VIEWS[vid] = pv.slice(cut2 + 1);
        if (onSpan) onSpan(LASTSPAN[vid]);
        return;
      }
      var b = ev.target && ev.target.closest ? ev.target.closest("[data-mc-span]") : null;
      if (!b) return;
      var span = b.getAttribute("data-mc-span");
      Array.prototype.forEach.call(doc.querySelectorAll("[data-mc-span]"), function (x) { x.setAttribute("aria-pressed", x.getAttribute("data-mc-span") === span ? "true" : "false"); });
      if (onSpan) onSpan(span);
    });
  }

  return { INK: INK, SPANS: SPANS, CSS: CSS, esc: esc, isNum: isNum, pct: pct, share: share, plain: plain, monthName: monthName, monthShort: monthShort,
    cut: cut, chartData: chartData, scale: scale, ticks: ticks, lineSvg: lineSvg, yoyKind: yoyKind, yoyRows: yoyRows, views: VIEWS, tipText: tipText, spansHtml: spansHtml, style: style, wire: wire };
});
