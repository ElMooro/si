/* jh-reskin-skip · Plumbing gauges: thirteen gauges read against their own record (data/plumbing-gauges.json, engine justhodl-plumbing-gauges).
   A page opts in with <section id="plumbing-gauges" data-plumbing-gauges></section> and this script. Every figure drawn comes from the document. */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.JHPlumbingGauges = api;
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var KEY = "data/plumbing-gauges.json";
  var INK = { txt: "#e8e2d4", mute: "#b5ad99", dim: "#8a836f", faint: "#6a6455", line: "#2B2820", line2: "#3A3628", panel: "#12110C", acc: "#F0B429" };
  var LINE = "#3987e5";
  var LEVELS = [["normal", "Normal", "#4a463a"], ["elevated", "Elevated", "#f5c542"], ["high", "High", "#ee6c2c"], ["extreme", "Extreme", "#c81e4a"]];
  var RISE = [0, 0.4, 0.7, 1];
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var RANGES = [["all", "All"], ["10y", "10 years"], ["5y", "5 years"], ["2y", "2 years"]];
  var EVERY = { d: "daily", w: "weekly", b: "every two weeks", q: "quarterly" };
  var CSS = [
    ".pg-root{margin:22px 0 26px;padding:18px 18px 14px;background:#0d0c08;border:1px solid #2B2820;border-radius:10px;color:#e8e2d4;font-family:inherit;overflow-wrap:anywhere}",
    ".pg-root *{box-sizing:border-box}",
    ".pg-head{display:flex;flex-wrap:wrap;align-items:baseline;gap:8px 14px;margin:0 0 4px}",
    ".pg-title{font:700 15px/1.2 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.14em;text-transform:uppercase;color:#F0B429;margin:0}",
    ".pg-sub{font-size:12.5px;color:#b5ad99}",
    ".pg-status{margin:10px 0 14px;padding:10px 12px;border-left:3px solid #F0B429;background:#14130d;border-radius:4px;font-size:13.5px;line-height:1.55}",
    ".pg-chip{display:inline-flex;align-items:center;gap:6px;padding:2px 9px;border:1px solid #3A3628;border-radius:999px;font:600 10.5px/1.5 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.08em;text-transform:uppercase;color:#b5ad99;white-space:nowrap;vertical-align:middle}",
    ".pg-chip i{width:7px;height:7px;border-radius:50%;display:inline-block}",
    ".pg-group{margin:16px 0 0}",
    ".pg-gname{font:600 11px/1.3 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.14em;text-transform:uppercase;color:#8a836f;margin:0 0 8px}",
    ".pg-tiles{display:grid;grid-template-columns:repeat(auto-fill,minmax(228px,1fr));gap:10px}",
    ".pg-tile{display:block;width:100%;text-align:left;background:#12110C;border:1px solid #2B2820;border-radius:8px;padding:11px 12px 9px;color:inherit;font:inherit;cursor:pointer;position:relative}",
    ".pg-tile:hover{border-color:#5a5440}.pg-tile[aria-pressed=true]{border-color:#F0B429;box-shadow:0 0 0 1px #F0B429 inset}",
    ".pg-tile[data-level=elevated]{border-top:2px solid #f5c542}.pg-tile[data-level=high]{border-top:2px solid #ee6c2c}.pg-tile[data-level=extreme]{border-top:2px solid #c81e4a}",
    ".pg-th{display:flex;justify-content:space-between;align-items:flex-start;gap:8px;min-height:30px}",
    ".pg-tl{font:600 10.5px/1.35 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.09em;text-transform:uppercase;color:#b5ad99;overflow-wrap:normal;word-break:normal;min-width:0}",
    ".pg-tv{font:700 24px/1.15 ui-monospace,Menlo,Consolas,monospace;margin:6px 0 2px;color:#f3eee0}",
    ".pg-ts{font-size:12px;color:#b5ad99;line-height:1.45}.pg-ts b{color:#e8e2d4}",
    ".pg-late{color:#f5c542}",
    ".pg-spark{display:block;width:100%;height:34px;margin:6px 0 2px}",
    ".pg-detail{margin:16px 0 0;padding:14px 14px 10px;background:#12110C;border:1px solid #2B2820;border-radius:8px}",
    ".pg-dh{display:flex;flex-wrap:wrap;align-items:center;gap:8px 12px;margin:0 0 6px}",
    ".pg-dn{font-weight:700;font-size:15.5px;color:#f3eee0}",
    ".pg-seg{display:inline-flex;border:1px solid #3A3628;border-radius:6px;overflow:hidden}",
    ".pg-seg button{background:transparent;border:0;border-right:1px solid #3A3628;color:#b5ad99;font:600 11.5px/1 ui-monospace,Menlo,Consolas,monospace;padding:7px 10px;cursor:pointer}",
    ".pg-seg button:last-child{border-right:0}.pg-seg button[aria-pressed=true]{background:#F0B429;color:#14130d}",
    ".pg-frame{overflow-x:auto;margin:8px 0 2px}.pg-chart{display:block;width:100%;min-width:640px;height:auto}",
    ".pg-ax{font:10.5px ui-monospace,Menlo,Consolas,monospace;fill:#8a836f}.pg-ep{font:10.5px ui-monospace,Menlo,Consolas,monospace;fill:#b5ad99}",
    ".pg-read{font:12.5px/1.6 ui-monospace,Menlo,Consolas,monospace;color:#b5ad99;margin:4px 0 8px;min-height:20px}.pg-read b{color:#f3eee0}",
    ".pg-legend{display:flex;flex-wrap:wrap;gap:4px 14px;font-size:12px;color:#b5ad99;margin:2px 0 0}.pg-legend i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:5px;vertical-align:-1px}",
    ".pg-fine{font-size:12.5px;line-height:1.55;color:#b5ad99;margin:6px 0}.pg-fine b{color:#e8e2d4}.pg-fine a{color:#F0B429}",
    ".pg-cols{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:14px;margin-top:10px}",
    ".pg-scroll{overflow-x:auto}",
    ".pg-table{width:100%;border-collapse:collapse;font-size:12.5px}.pg-table th{font:600 10px/1.3 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.08em;text-transform:uppercase;color:#8a836f;text-align:right;padding:6px 8px;border-bottom:1px solid #2B2820;white-space:nowrap}",
    ".pg-table td{padding:6px 8px;border-bottom:1px solid #1f1d16;text-align:right;white-space:nowrap;font-family:ui-monospace,Menlo,Consolas,monospace}.pg-table .l{text-align:left}.pg-table td.l{font-family:inherit;white-space:normal}",
    ".pg-link{background:none;border:0;border-bottom:1px dotted #8a836f;color:#e8e2d4;font:inherit;font-weight:600;padding:0;cursor:pointer}",
    ".pg-notes{margin:14px 0 0;padding:0 0 0 18px;font-size:12.5px;line-height:1.55;color:#b5ad99}",
    "\x40media (max-width:560px){.pg-root{padding:14px 12px}.pg-tiles{grid-template-columns:1fr 1fr}.pg-tv{font-size:20px}.pg-th{flex-direction:column;gap:6px;min-height:0}.pg-seg button{padding:7px 8px}}"
  ].join("\n");

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function day(iso) { if (!iso || String(iso).length < 10) return "–"; var p = String(iso).slice(0, 10).split("-"); return MON[+p[1] - 1] + " " + (+p[2]) + ", " + p[0]; }
  function levelIndex(name) { for (var i = 0; i < LEVELS.length; i++) if (LEVELS[i][0] === name) return i; return 0; }
  function chip(level) { var n = typeof level === "number" ? level : levelIndex(level); return '<span class="pg-chip" data-level="' + LEVELS[n][0] + '"><i style="background:' + LEVELS[n][2] + '"></i>' + LEVELS[n][1] + "</span>"; }
  function group(n, places) { return Math.abs(n).toLocaleString("en-US", { minimumFractionDigits: places, maximumFractionDigits: places }); }
  /* a gauge's value in its own unit, as the document rounds it */
  function fmt(v, g, signed) {
    if (!isNum(v)) return "–";
    var p = g.places, neg = v < 0 ? "−" : (signed && v > 0 ? "+" : ""), body = group(v, p);
    if (g.unit === "$bn") return neg + "$" + body + "bn";
    if (g.unit === "bp") return neg + body + " bp";
    if (g.unit === "x") return neg + body + "×";
    if (g.unit === "%") return neg + body + "%";
    if (g.unit === "net %") return (v > 0 ? "+" : neg) + body + "%";
    return neg + body;
  }
  function gaugeOf(doc, id) { var gs = doc.gauges || []; for (var i = 0; i < gs.length; i++) if (gs[i].id === id) return gs[i]; return null; }
  function rangeOf(g, key) {
    var n = g.dates.length, last = g.dates[n - 1];
    if (key === "all") return [0, n - 1];
    var years = parseInt(key, 10), from = (parseInt(last.slice(0, 4), 10) - years) + last.slice(4), i = 0;
    while (i < n - 1 && g.dates[i] < from) i++;
    return [i, n - 1];
  }
  function nice(lo, hi) {
    if (hi === lo) { hi = lo + 1; }
    var span = hi - lo, raw = span / 4, mag = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), unit = raw / mag;
    var step = (unit < 1.5 ? 1 : unit < 3.5 ? 2 : unit < 7.5 ? 5 : 10) * mag, a = Math.floor(lo / step) * step, b = Math.ceil(hi / step) * step, ticks = [];
    for (var t = a; t <= b + step / 2; t += step) ticks.push(Math.abs(t) < step / 1e6 ? 0 : t);
    return { min: a, max: b, ticks: ticks, step: step };
  }
  function yearTicks(dates, i0, i1, most) {
    var y0 = +dates[i0].slice(0, 4), y1 = +dates[i1].slice(0, 4), span = y1 - y0, every = span <= most ? 1 : span <= 2 * most ? 2 : span <= 5 * most ? 5 : 10, out = [], seen = {};
    if (span < 3) {
      for (var j = i0; j <= i1; j++) { var k = dates[j].slice(0, 7), m = +dates[j].slice(5, 7); if (!seen[k] && (m - 1) % 3 === 0) { seen[k] = 1; out.push([j, MON[m - 1] + (m === 1 ? " " + dates[j].slice(0, 4) : "")]); } }
      return out;
    }
    for (var i = i0; i <= i1; i++) { var y = +dates[i].slice(0, 4); if (!seen[y] && y % every === 0) { seen[y] = 1; out.push([i, String(y)]); } }
    return out;
  }
  function levelRuns(grade, i0, i1) {
    var runs = [], cur = null;
    for (var i = i0; i <= i1; i++) {
      var g = grade[i] || 0;
      if (g) { if (cur && cur[2] === g) cur[1] = i; else { cur = [i, i, g]; runs.push(cur); } } else cur = null;
    }
    return runs;
  }
  var SHORT = { ltcm1998: "LTCM", y2k1999: "Y2K", sep2001: "Sep 11", aug2007: "Aug 2007", bear2008: "Bear Stearns", lehman2008: "Lehman", aug2011: "Aug 2011", taper2013: "Taper tantrum",
    repo2019: "Repo spike", mar2020: "Mar 2020", gilt2022: "Gilts 2022", mar2023: "Mar 2023", aug2024: "Aug 2024", apr2025: "Apr 2025" };
  function shortName(name) { return String(name).replace(/ and .*$/, "").slice(0, 22); }
  function indexAt(dates, iso) { var lo = 0, hi = dates.length; while (lo < hi) { var mid = (lo + hi) >> 1; if (dates[mid] < iso) lo = mid + 1; else hi = mid; } return lo; }

  /* the whole record of one gauge: the line (and the New York Fed's bands), named stretches shaded, the level strip */
  function chart(doc, g, opt) {
    opt = opt || {};
    var r = rangeOf(g, opt.range || "all"), i0 = r[0], i1 = r[1], n = Math.max(1, i1 - i0);
    var W = 1180, H = 392, L = 62, R = 16, T = 44, plotH = 268, pw = W - L - R, stripY = T + plotH + 10;
    var lo = Infinity, hi = -Infinity, i, b = g.bands || null, keys = b ? ["p2_5", "p97_5"] : [];
    for (i = i0; i <= i1; i++) {
      if (isNum(g.values[i])) { lo = Math.min(lo, g.values[i]); hi = Math.max(hi, g.values[i]); }
      for (var k = 0; k < keys.length; k++) { var bv = b[keys[k]][i]; if (isNum(bv)) { lo = Math.min(lo, bv); hi = Math.max(hi, bv); } }
    }
    var signed = g.stress === "lower" || g.unit === "net %";
    if (signed || g.unit === "$bn" || g.unit === "bp") lo = Math.min(lo, 0);          /* amounts start at zero; ratios and shares keep their own floor */
    if (signed) hi = Math.max(hi, 0);
    var ax = nice(lo, hi), xOf = function (j) { return L + (j - i0) / n * pw; }, yOf = function (v) { return T + plotH - (v - ax.min) / (ax.max - ax.min) * plotH; };
    var s = ['<svg class="pg-chart" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(g.name) + '">'];
    var rows = [-1e9, -1e9, -1e9];
    (doc.episodes || []).forEach(function (ep) {
      if (ep.to < g.dates[i0] || ep.from > g.dates[i1]) return;
      var a = Math.max(i0, indexAt(g.dates, ep.from)), z = Math.min(i1, Math.max(a, indexAt(g.dates, ep.to)));
      var x0 = xOf(a), x1 = Math.max(x0 + 3, xOf(z)), mid = (x0 + x1) / 2, name = SHORT[ep.id] || shortName(ep.name), half = name.length * 3.3 + 5, row = 0;
      s.push('<rect class="pg-band" x="' + x0.toFixed(1) + '" y="' + T + '" width="' + (x1 - x0).toFixed(1) + '" height="' + plotH + '" fill="#e8e2d4" opacity="0.09"/>');
      mid = Math.max(L + half, Math.min(W - R - half, mid));
      while (row < 2 && mid - half < rows[row]) row++;
      if (mid - half < rows[row]) return;                       /* no room left on three lines: the band stays, the table below names it */
      rows[row] = mid + half;
      s.push('<text class="pg-ep" x="' + mid.toFixed(1) + '" y="' + (11 + row * 12) + '" text-anchor="middle">' + esc(name) + "</text>");
      s.push('<line x1="' + ((x0 + x1) / 2).toFixed(1) + '" y1="' + (14 + row * 12) + '" x2="' + ((x0 + x1) / 2).toFixed(1) + '" y2="' + T + '" stroke="' + INK.line2 + '" stroke-width="1"/>');
    });
    ax.ticks.forEach(function (t) {
      var y = yOf(t);
      s.push('<line x1="' + L + '" y1="' + y.toFixed(1) + '" x2="' + (W - R) + '" y2="' + y.toFixed(1) + '" stroke="' + (t === 0 ? INK.dim : INK.line) + '" stroke-width="1"' + (t === 0 ? ' stroke-dasharray="3 3"' : "") + "/>");
      s.push('<text class="pg-ax" x="' + (L - 8) + '" y="' + (y + 3.5).toFixed(1) + '" text-anchor="end">' + esc(fmt(t, { unit: g.unit === "$bn" ? "$bn" : g.unit, places: ax.step >= 1 ? 0 : ax.step >= 0.1 ? 1 : 2 })) + "</text>");
    });
    if (b) {
      [["p2_5", "p97_5", 0.13], ["p16", "p84", 0.22]].forEach(function (pair) {
        var up = [], down = [];
        for (i = i0; i <= i1; i++) { up.push(xOf(i).toFixed(1) + "," + yOf(b[pair[1]][i]).toFixed(1)); down.unshift(xOf(i).toFixed(1) + "," + yOf(b[pair[0]][i]).toFixed(1)); }
        s.push('<polygon class="pg-bandfill" points="' + up.concat(down).join(" ") + '" fill="' + LINE + '" opacity="' + pair[2] + '"/>');
      });
    }
    var d = "", pen = false;
    for (i = i0; i <= i1; i++) { if (!isNum(g.values[i])) { pen = false; continue; } d += (pen ? "L" : "M") + xOf(i).toFixed(1) + " " + yOf(g.values[i]).toFixed(1); pen = true; }
    s.push('<path class="pg-line" d="' + d + '" fill="none" stroke="' + (g.level ? LINE : INK.txt) + '" stroke-width="' + (g.level ? 1 : 1.7) + '" opacity="' + (g.level ? 0.6 : 1) + '"/>');
    if (g.level) {
      d = ""; pen = false;
      for (i = i0; i <= i1; i++) { if (!isNum(g.level[i])) { pen = false; continue; } d += (pen ? "L" : "M") + xOf(i).toFixed(1) + " " + yOf(g.level[i]).toFixed(1); pen = true; }
      s.push('<path class="pg-level" d="' + d + '" fill="none" stroke="' + INK.txt + '" stroke-width="1.8"/>');
    }
    if (g.normal) {
      d = ""; pen = false;
      for (i = i0; i <= i1; i++) { if (!isNum(g.normal[i])) { pen = false; continue; } d += (pen ? "L" : "M") + xOf(i).toFixed(1) + " " + yOf(g.normal[i]).toFixed(1); pen = true; }
      s.push('<path class="pg-normal" d="' + d + '" fill="none" stroke="' + INK.dim + '" stroke-width="1.1" stroke-dasharray="4 4"/>');
    }
    s.push('<rect x="' + L + '" y="' + stripY + '" width="' + pw + '" height="14" fill="' + LEVELS[0][2] + '" opacity="0.35"/>');
    levelRuns(g.grade, i0, i1).forEach(function (run) {
      var x0 = xOf(run[0]), x1 = Math.max(x0 + 2, xOf(run[1]) + (n > 400 ? 0 : pw / n * 0.5)), h = 14 * RISE[run[2]];
      s.push('<rect class="pg-alarm" data-level="' + LEVELS[run[2]][0] + '" x="' + x0.toFixed(1) + '" y="' + (stripY + 14 - h).toFixed(1) + '" width="' + (x1 - x0).toFixed(1) + '" height="' + h.toFixed(1) + '" fill="' + LEVELS[run[2]][2] + '"/>');
    });
    s.push('<text class="pg-ax" x="' + (L - 8) + '" y="' + (stripY + 11) + '" text-anchor="end">alarm</text>');
    yearTicks(g.dates, i0, i1, 16).forEach(function (t) {
      s.push('<text class="pg-ax" x="' + xOf(t[0]).toFixed(1) + '" y="' + (stripY + 30) + '" text-anchor="middle">' + t[1] + "</text>");
    });
    s.push('<line class="pg-cross" x1="0" y1="' + T + '" x2="0" y2="' + (T + plotH) + '" stroke="' + INK.acc + '" stroke-width="1" visibility="hidden"/></svg>');
    return { svg: s.join(""), geo: { W: W, L: L, pw: pw, i0: i0, i1: i1 } };
  }
  /* one observation in words: the line under the chart */
  function readOne(g, i) {
    if (i < 0 || i >= g.dates.length) return "";
    var parts = ["<b>" + day(g.dates[i]) + "</b>", esc(g.short.toLowerCase()) + " <b>" + fmt(g.values[i], g, g.unit === "%" && g.id === "basis_unwind") + "</b>"];
    if (g.bands) parts.push("two thirds of estimates " + fmt(g.bands.p16[i], g) + " to " + fmt(g.bands.p84[i], g) + " · nineteen twentieths " + fmt(g.bands.p2_5[i], g) + " to " + fmt(g.bands.p97_5[i], g));
    if (g.level && isNum(g.level[i]) && g.level[i] !== g.values[i]) parts.push("smoothed " + fmt(g.level[i], g));
    if (g.x && isNum(g.x[i])) parts.push(g.x[i].toFixed(2) + "× normal (" + fmt(g.normal[i], g) + ")");
    if (g.rank && isNum(g.rank[i])) parts.push(g.x ? "above " + g.rank[i] + "% of the five years before" : "above " + g.rank[i] + "% of its record to then");
    return parts.join(" · ") + " " + chip(g.grade[i] || 0);
  }
  function spark(g) {
    var W = 220, H = 34, n = g.dates.length, step = Math.max(1, Math.floor(n / 220)), lo = Infinity, hi = -Infinity, i, src = g.level || g.values;
    for (i = 0; i < n; i += step) { if (isNum(src[i])) { lo = Math.min(lo, src[i]); hi = Math.max(hi, src[i]); } }
    if (g.stress === "lower" || g.unit === "net %") { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (hi === lo) hi = lo + 1;
    var d = "", pen = false, y = function (v) { return 2 + (H - 8) - (v - lo) / (hi - lo) * (H - 8); };
    for (i = 0; i < n; i += step) { if (!isNum(src[i])) { pen = false; continue; } d += (pen ? "L" : "M") + (i / (n - 1) * W).toFixed(1) + " " + y(src[i]).toFixed(1); pen = true; }
    d += "L" + W + " " + y(src[n - 1]).toFixed(1);
    var s = '<svg class="pg-spark" viewBox="0 0 ' + W + " " + H + '" preserveAspectRatio="none" aria-hidden="true">';
    if (lo < 0 && hi > 0) s += '<line x1="0" y1="' + y(0).toFixed(1) + '" x2="' + W + '" y2="' + y(0).toFixed(1) + '" stroke="' + INK.line2 + '" stroke-width="1"/>';
    s += '<path d="' + d + '" fill="none" stroke="' + INK.mute + '" stroke-width="1.2" vector-effect="non-scaling-stroke"/>';
    levelRuns(g.grade, 0, n - 1).forEach(function (run) {
      s += '<rect x="' + (run[0] / (n - 1) * W).toFixed(1) + '" y="' + (H - 3) + '" width="' + Math.max(1.2, (run[1] - run[0]) / (n - 1) * W).toFixed(1) + '" height="3" fill="' + LEVELS[run[2]][2] + '"/>';
    });
    return s + "</svg>";
  }
  function tileLine(g) {
    var now = g.now, bits = [];
    if (isNum(now.x)) bits.push("<b>" + now.x.toFixed(2) + "×</b> normal");
    else if (g.bands) { var last = g.dates.length - 1; bits.push("two thirds of estimates <b>" + fmt(g.bands.p16[last], g) + " to " + fmt(g.bands.p84[last], g) + "</b>"); }
    else if (isNum(now.rank)) bits.push("above <b>" + now.rank + "%</b> of its record");
    else bits.push("above <b>" + now.record_rank + "%</b> of its record" + (g.stress === "lower" ? " (lower is strain)" : ""));
    bits.push(day(now.date) + (now.late ? ' <span class="pg-late">· late</span>' : ""));
    return bits.join(" · ");
  }
  function tile(g, open) {
    var now = g.now, moved = isNum(now.previous) ? now.value - now.previous : null;
    var arrow = moved == null || moved === 0 ? "" : (moved > 0 ? "▲ " : "▼ ") + fmt(Math.abs(moved), g) + " since " + day(now.previous_date).replace(/, \d{4}$/, "");
    return '<button type="button" class="pg-tile" data-pg-gauge="' + esc(g.id) + '" data-level="' + esc(now.level) + '" aria-pressed="' + (open ? "true" : "false") + '">' +
      '<div class="pg-th"><span class="pg-tl">' + esc(g.short) + "</span>" + chip(now.level) + "</div>" +
      '<div class="pg-tv">' + fmt(now.value, g, g.id === "basis_unwind") + "</div>" +
      '<div class="pg-ts">' + esc(arrow || "unchanged") + "</div>" + spark(g) +
      '<div class="pg-ts">' + tileLine(g) + "</div></button>";
  }
  function statusHtml(doc) {
    var h = doc.headline || {}, above = h.above_normal || [], c = h.counts || {};
    var lead = above.length ? above.length + " of " + doc.n + " gauges stand above their normal: " + above.map(function (a) { return '<button type="button" class="pg-link" data-pg-gauge="' + esc(a.id) + '">' + esc(a.name) + "</button> " + chip(a.level); }).join(", ") + "."
      : "All " + doc.n + " gauges stand at their normal.";
    var late = (h.late || []).length ? ' <span class="pg-late">' + h.late.length + " read an input older than its publisher’s rhythm allows.</span>" : "";
    return lead + " " + (c.normal || 0) + " normal." + late + ' <span style="color:' + INK.dim + '">Built ' + esc(String(doc.generated_at || "").slice(0, 16).replace("T", " ")) + " UTC.</span>";
  }
  function episodesTable(doc, g) {
    var rows = (doc.episodes || []).filter(function (ep) { return (g.episodes || {})[ep.id]; });
    if (!rows.length) return '<p class="pg-fine">The record starts after the named stretches.</p>';
    var h = '<div class="pg-scroll"><table class="pg-table pg-episodes"><thead><tr><th class="l">Named stretch</th><th>Furthest</th><th>On</th><th>Level</th></tr></thead><tbody>';
    rows.slice().reverse().forEach(function (ep) {
      var e = g.episodes[ep.id];
      h += '<tr><td class="l">' + esc(ep.name) + "</td><td>" + fmt(e.value, g, g.id === "basis_unwind") + "</td><td>" + day(e.date) + "</td><td>" + chip(e.level) + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function alarmsTable(g, all) {
    var rows = (g.alarms || []).slice().reverse(), shown = all ? rows : rows.slice(0, 8);
    if (!rows.length) return '<p class="pg-fine">No stretch above normal in this gauge’s record.</p>';
    var h = '<div class="pg-scroll"><table class="pg-table pg-alarms"><thead><tr><th class="l">Above normal from</th><th class="l">To</th><th>Readings</th><th>Level</th><th>Furthest</th><th>On</th></tr></thead><tbody>';
    shown.forEach(function (a) {
      h += '<tr><td class="l">' + day(a.from) + '</td><td class="l">' + day(a.to) + "</td><td>" + a.n + "</td><td>" + chip(a.level) + "</td><td>" + fmt(a.peak, g, g.id === "basis_unwind") + "</td><td>" + day(a.peak_date) + "</td></tr>";
    });
    h += "</tbody></table></div>";
    if (rows.length > shown.length) h += '<p class="pg-fine"><button type="button" class="pg-link" data-pg-all="1">Show all ' + rows.length + " stretches</button></p>";
    return h;
  }
  function detail(doc, g, state) {
    var c = chart(doc, g, { range: state.range });
    var seg = '<span class="pg-seg" role="group" aria-label="Range">' + RANGES.map(function (r) { return '<button type="button" data-pg-range="' + r[0] + '" aria-pressed="' + (state.range === r[0] ? "true" : "false") + '">' + r[1] + "</button>"; }).join("") + "</span>";
    var legend = '<div class="pg-legend"><span><i style="background:' + (g.level ? LINE : INK.txt) + '"></i>' + esc(g.short) + (g.level ? ", each reading" : "") + "</span>" +
      (g.level ? '<span><i style="background:' + INK.txt + '"></i>smoothed</span>' : "") + (g.normal ? '<span><i style="background:' + INK.dim + '"></i>its normal (the year before)</span>' : "") +
      (g.bands ? '<span><i style="background:' + LINE + ';opacity:.5"></i>the New York Fed’s bands (two thirds, nineteen twentieths)</span>' : "") +
      LEVELS.slice(1).map(function (l) { return '<span><i style="background:' + l[2] + '"></i>' + l[1] + "</span>"; }).join("") + '<span><i style="background:#4a463a"></i>named stress</span></div>';
    return '<div class="pg-dh"><span class="pg-dn">' + esc(g.name) + "</span>" + chip(g.now.level) + seg + "</div>" + legend +
      '<div class="pg-frame" data-pg-frame="1">' + c.svg + '</div><div class="pg-read" data-pg-read="1">' + readOne(g, g.dates.length - 1) + "</div>" +
      '<p class="pg-fine"><b>What it is.</b> ' + esc(g.what) + '</p><p class="pg-fine"><b>How it is graded.</b> ' + esc(g.how) + "</p>" +
      '<p class="pg-fine">' + g.n.toLocaleString("en-US") + " readings, " + day(g.first) + " to " + day(g.last) + " · " + esc(EVERY[g.freq] || "") + " · published " + esc(g.published) +
      " · furthest on record " + fmt(g.record.value, g, g.id === "basis_unwind") + " on " + day(g.record.date) + ' · source: <a href="' + esc(g.url) + '" target="_blank" rel="noopener">' + esc(g.publisher) + "</a>. " + esc(g.attribution || "") + "</p>" +
      '<div class="pg-cols"><div><div class="pg-gname">In each named stress</div>' + episodesTable(doc, g) + '</div><div><div class="pg-gname">Every stretch above normal</div><div data-pg-alarms="1">' + alarmsTable(g, state.all) + "</div></div></div>";
  }
  /* the block's heading is written once and never redrawn: the site's section number lives in it */
  function head() {
    return '<div class="pg-head"><h2 class="pg-title">More plumbing gauges</h2><span class="pg-sub">reserves, payments, the Treasury basis trade, hedge funds’ borrowing, dealers’ terms · each read against its own record</span></div>';
  }
  function render(doc, state) { return head() + body(doc, state); }
  function body(doc, state) {
    var open = gaugeOf(doc, state.open) || doc.gauges[0];
    var h = '<div class="pg-status" data-pg-status="1">' + statusHtml(doc) + "</div>";
    (doc.groups || []).forEach(function (grp) {
      h += '<div class="pg-group" data-pg-group="' + esc(grp.id) + '"><div class="pg-gname">' + esc(grp.name) + '</div><div class="pg-tiles">' +
        grp.gauges.map(function (id) { var g = gaugeOf(doc, id); return g ? tile(g, g.id === open.id) : ""; }).join("") + "</div></div>";
    });
    h += '<div class="pg-detail" data-pg-detail="' + esc(open.id) + '">' + detail(doc, open, state) + "</div>";
    h += '<ul class="pg-notes">' + (doc.notes || []).map(function (n) { return "<li>" + esc(n) + "</li>"; }).join("") + "</ul>";
    return h;
  }
  function firstOpen(doc) {
    var above = (doc.headline || {}).above_normal || [];
    return above.length ? above[0].id : (doc.gauges[0] || {}).id;
  }
  function mount(win, opt) {
    opt = opt || {};
    var docu = win.document, host = opt.host || docu.querySelector("[data-plumbing-gauges]");
    if (!host) return null;
    if (!docu.getElementById("pg-style")) { var st = docu.createElement("style"); st.id = "pg-style"; st.textContent = CSS; docu.head.appendChild(st); }
    host.classList.add("pg-root");
    host.innerHTML = head() + '<div data-pg-body="1"></div>';
    var slot = host.querySelector("[data-pg-body]");
    var S = { doc: null, state: { open: null, range: "all", all: false } };
    function draw() {
      slot.innerHTML = body(S.doc, S.state);
      var frame = host.querySelector("[data-pg-frame]"), read = host.querySelector("[data-pg-read]"), g = gaugeOf(S.doc, S.state.open), svg = frame && frame.querySelector("svg");
      if (!svg || !g) return;
      var r = rangeOf(g, S.state.range), cross = svg.querySelector(".pg-cross");
      function at(ev) {
        var box = svg.getBoundingClientRect(), x = (ev.clientX - box.left) / box.width * 1180, i = Math.round(r[0] + (x - 62) / (1180 - 62 - 16) * (r[1] - r[0]));
        i = Math.max(r[0], Math.min(r[1], i));
        var px = 62 + (i - r[0]) / Math.max(1, r[1] - r[0]) * (1180 - 62 - 16);
        cross.setAttribute("x1", px.toFixed(1)); cross.setAttribute("x2", px.toFixed(1)); cross.setAttribute("visibility", "visible");
        read.innerHTML = readOne(g, i);
      }
      svg.addEventListener("mousemove", at);
      svg.addEventListener("touchstart", function (ev) { if (ev.touches && ev.touches[0]) at(ev.touches[0]); }, { passive: true });
      svg.addEventListener("mouseleave", function () { cross.setAttribute("visibility", "hidden"); read.innerHTML = readOne(g, g.dates.length - 1); });
    }
    host.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target.closest("[data-pg-gauge],[data-pg-range],[data-pg-all]") : null;
      if (!t || !S.doc) return;
      if (t.hasAttribute("data-pg-gauge")) { S.state.open = t.getAttribute("data-pg-gauge"); S.state.all = false; draw(); var d = host.querySelector("[data-pg-detail]"); if (d && d.scrollIntoView && t.classList.contains("pg-link")) d.scrollIntoView({ block: "nearest" }); }
      else if (t.hasAttribute("data-pg-range")) { S.state.range = t.getAttribute("data-pg-range"); draw(); }
      else { S.state.all = true; draw(); }
    });
    function start(doc) {
      if (!doc || !doc.gauges || !doc.gauges.length) { slot.innerHTML = '<div class="pg-status">The plumbing gauges’ document has no gauges in it.</div>'; return; }
      S.doc = doc; S.state.open = firstOpen(doc); draw();
    }
    if (opt.doc) start(opt.doc);
    else {
      slot.innerHTML = '<div class="pg-status">Loading the plumbing gauges…</div>';
      var get = opt.fetch || win.fetch.bind(win);
      get("/" + KEY, { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }).then(start)
        .catch(function (e) { slot.innerHTML = '<div class="pg-status">The plumbing gauges could not be read (' + esc(e && e.message) + ").</div>"; });
    }
    return S;
  }
  var api = { KEY: KEY, LEVELS: LEVELS, RANGES: RANGES, fmt: fmt, day: day, chip: chip, rangeOf: rangeOf, nice: nice, levelRuns: levelRuns, chart: chart, readOne: readOne, tile: tile, statusHtml: statusHtml,
    episodesTable: episodesTable, alarmsTable: alarmsTable, detail: detail, head: head, body: body, render: render, firstOpen: firstOpen, gaugeOf: gaugeOf, mount: mount };
  if (typeof window !== "undefined" && window.document) {
    var go = function () { if (window.document.querySelector("[data-plumbing-gauges]")) mount(window); };
    if (window.document.readyState === "loading") window.document.addEventListener("DOMContentLoaded", go); else go();
  }
  return api;
});
