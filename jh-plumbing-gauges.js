/* jh-reskin-skip · Plumbing gauges: every gauge read against its own record (data/plumbing-gauges.json, engine justhodl-plumbing-gauges).
   A page opts in with <section id="plumbing-gauges" data-plumbing-gauges></section> and this script. Every figure drawn comes from the document.
   The block: what stands above normal today, a chart of every gauge over its whole record, all gauges together month by month, one gauge in full. */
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
  var MIXES = [["count", "How many gauges"], ["share", "Share of gauges"]];
  var HEATS = [["level", "Alarm level"], ["rank", "Place in its own record"]];
  var EVERY = { d: "daily", w: "weekly", b: "every two weeks", q: "quarterly" };
  var FEW = 5;                                  /* a share of fewer gauges than this is not drawn */
  var CSS = [
    ".pg-root{margin:14px 0 26px;padding:18px 18px 14px;background:#0d0c08;border:1px solid #2B2820;border-radius:10px;color:#e8e2d4;font-family:inherit;overflow-wrap:anywhere}",
    ".pg-root *{box-sizing:border-box}",
    ".pg-head{display:flex;flex-wrap:wrap;align-items:baseline;gap:8px 14px;margin:0 0 4px}",
    ".pg-title{font:700 15px/1.2 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.14em;text-transform:uppercase;color:#F0B429;margin:0}",
    ".pg-sub{font-size:12.5px;color:#b5ad99}",
    ".pg-status{margin:10px 0 12px;padding:10px 12px;border-left:3px solid #F0B429;background:#14130d;border-radius:4px;font-size:13.5px;line-height:1.55}",
    ".pg-chip{display:inline-flex;align-items:center;gap:6px;padding:2px 9px;border:1px solid #3A3628;border-radius:999px;font:600 10.5px/1.5 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.08em;text-transform:uppercase;color:#b5ad99;white-space:nowrap;vertical-align:middle}",
    ".pg-chip i{width:7px;height:7px;border-radius:50%;display:inline-block}",
    ".pg-sum{display:grid;grid-template-columns:auto 1fr;gap:10px 22px;align-items:center;margin:0 0 6px}",
    ".pg-stats{display:flex;gap:8px}",
    ".pg-stat{min-width:76px;padding:8px 12px 7px;background:#12110C;border:1px solid #2B2820;border-top:3px solid #4a463a;border-radius:8px}",
    ".pg-stat b{display:block;font:700 26px/1 ui-monospace,Menlo,Consolas,monospace;color:#f3eee0}",
    ".pg-stat span{display:block;margin-top:5px;font:600 10px/1.2 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.1em;text-transform:uppercase;color:#b5ad99}",
    ".pg-stat[data-zero=true] b{color:#6a6455}",
    ".pg-cellwrap{min-width:0}",
    ".pg-cells{display:flex;gap:2px;height:26px}",
    ".pg-cell{flex:1 1 0;min-width:0;border:0;border-radius:3px;padding:0;cursor:pointer;opacity:.95}.pg-cell:hover,.pg-cell:focus-visible{outline:2px solid #e8e2d4;outline-offset:1px}",
    ".pg-cellnote{display:flex;flex-wrap:wrap;justify-content:space-between;gap:4px 10px;margin-top:5px;font-size:11.5px;color:#8a836f}.pg-cellnote .pg-link{white-space:nowrap}",
    ".pg-sec{display:flex;flex-wrap:wrap;align-items:baseline;gap:6px 14px;margin:20px 0 2px;padding-top:14px;border-top:1px solid #2B2820}",
    ".pg-sech{font:700 12.5px/1.3 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.14em;text-transform:uppercase;color:#e8e2d4;margin:0}",
    ".pg-secs{font-size:12.5px;color:#b5ad99}",
    ".pg-gname{font:600 11px/1.3 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.14em;text-transform:uppercase;color:#8a836f;margin:0 0 8px}",
    ".pg-tiles{display:grid;grid-template-columns:repeat(auto-fill,minmax(292px,1fr));gap:10px;margin:12px 0 0}",
    ".pg-tg{display:block;font-weight:500;font-size:9px;letter-spacing:.12em;color:#6a6455;margin:0 0 3px}",
    ".pg-tile{display:block;width:100%;text-align:left;background:#12110C;border:1px solid #2B2820;border-radius:8px;padding:11px 12px 9px;color:inherit;font:inherit;cursor:pointer;position:relative}",
    ".pg-tile:hover{border-color:#5a5440}.pg-tile[aria-pressed=true]{border-color:#F0B429;box-shadow:0 0 0 1px #F0B429 inset}",
    ".pg-tile[data-level=elevated]{border-top:2px solid #f5c542}.pg-tile[data-level=high]{border-top:2px solid #ee6c2c}.pg-tile[data-level=extreme]{border-top:2px solid #c81e4a}",
    ".pg-th{display:flex;justify-content:space-between;align-items:flex-start;gap:8px;min-height:34px}",
    ".pg-tl{font:600 10.5px/1.35 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.09em;text-transform:uppercase;color:#b5ad99;overflow-wrap:normal;word-break:normal;min-width:0}",
    ".pg-tvr{display:flex;flex-wrap:wrap;align-items:baseline;gap:2px 10px;margin:4px 0 4px}",
    ".pg-tv{font:700 22px/1.15 ui-monospace,Menlo,Consolas,monospace;color:#f3eee0}",
    ".pg-ts{font-size:12px;color:#b5ad99;line-height:1.45}.pg-ts b{color:#e8e2d4}",
    ".pg-tread{min-height:35px;margin-top:3px}",
    ".pg-late{color:#f5c542}",
    ".pg-mini{display:block;width:100%;height:auto;margin:2px 0 0;cursor:crosshair}",
    ".pg-mt{font:9.5px ui-monospace,Menlo,Consolas,monospace;fill:#8a836f}.pg-mv{font:9.5px ui-monospace,Menlo,Consolas,monospace;fill:#b5ad99;paint-order:stroke;stroke:#12110C;stroke-width:3px}",
    ".pg-mix{margin:0}",
    ".pg-mixsw{display:flex;flex-wrap:wrap;align-items:center;gap:8px 12px;margin:10px 0 6px}",
    ".pg-mixfig{position:relative;--pg-lab:178px;margin:8px 0 2px;cursor:crosshair}",
    ".pg-mix .pg-read{min-height:42px}",
    ".pg-mrow{display:grid;grid-template-columns:var(--pg-lab) minmax(0,1fr);column-gap:8px;align-items:center}",
    ".pg-my{position:relative;height:176px}.pg-my span{position:absolute;right:0;transform:translateY(50%);font:10.5px ui-monospace,Menlo,Consolas,monospace;color:#8a836f;white-space:nowrap}",
    ".pg-my em{position:absolute;left:0;top:0;font:normal 10.5px/1.3 ui-monospace,Menlo,Consolas,monospace;color:#8a836f;max-width:calc(100% - 34px)}",
    ".pg-mtop{display:block;width:100%;height:176px}",
    ".pg-mxa{position:relative;height:20px}.pg-mxa span{position:absolute;top:4px;transform:translateX(-50%);font:10.5px ui-monospace,Menlo,Consolas,monospace;color:#8a836f;white-space:nowrap;overflow-wrap:normal}",
    ".pg-hg{font:600 9.5px/1.3 ui-monospace,Menlo,Consolas,monospace;letter-spacing:.08em;text-transform:uppercase;color:#6a6455;text-align:right;padding:7px 0 2px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}",
    ".pg-hl{display:block;width:100%;background:none;border:0;padding:0;color:#b5ad99;font:inherit;font-size:11.5px;line-height:15px;text-align:right;cursor:pointer;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}",
    ".pg-hl:hover,.pg-hl[aria-pressed=true]{color:#F0B429}",
    ".pg-hs{display:block;width:100%;height:12px;background:#0a0906;border-radius:2px}",
    ".pg-hrow{margin:0 0 2px}",
    ".pg-mcx{position:absolute;top:0;bottom:0;width:1px;background:#F0B429;pointer-events:none;display:none}",
    ".pg-detail{margin:20px 0 0;padding:14px 14px 10px;background:#12110C;border:1px solid #2B2820;border-radius:8px;scroll-margin-top:12px}",
    ".pg-dh{display:flex;flex-wrap:wrap;align-items:center;gap:8px 12px;margin:0 0 6px}",
    ".pg-dn{font-weight:700;font-size:15.5px;color:#f3eee0}",
    ".pg-dh .pg-link{font-size:12.5px;margin-left:auto}",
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
    "\x40media (max-width:760px){.pg-sum{grid-template-columns:1fr}.pg-stats{flex-wrap:wrap}.pg-stat{flex:1 1 0;min-width:64px;padding:7px 7px 6px}.pg-stat b{font-size:22px}.pg-stat span{letter-spacing:.03em;white-space:nowrap;overflow-wrap:normal;font-size:9.5px}}",
    "\x40media (max-width:560px){.pg-root{padding:14px 12px}.pg-tiles{grid-template-columns:1fr}.pg-seg button{padding:7px 8px}.pg-mixfig{--pg-lab:118px}.pg-hl{font-size:10.5px}.pg-my em{display:none}.pg-mxa .pg-y5{display:none}}"
  ].join("\n");

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function day(iso) { if (!iso || String(iso).length < 10) return "–"; var p = String(iso).slice(0, 10).split("-"); return MON[+p[1] - 1] + " " + (+p[2]) + ", " + p[0]; }
  function monthName(ym) { if (!ym || String(ym).length < 7) return "–"; return MON[+String(ym).slice(5, 7) - 1] + " " + String(ym).slice(0, 4); }
  function levelIndex(name) { for (var i = 0; i < LEVELS.length; i++) if (LEVELS[i][0] === name) return i; return 0; }
  function chip(level) { var n = typeof level === "number" ? level : levelIndex(level); return '<span class="pg-chip" data-level="' + LEVELS[n][0] + '"><i style="background:' + LEVELS[n][2] + '"></i>' + LEVELS[n][1] + "</span>"; }
  function group(n, places) { return Math.abs(n).toLocaleString("en-US", { minimumFractionDigits: places, maximumFractionDigits: places }); }
  /* a gauge's value in its own unit, as the document rounds it */
  function fmt(v, g, signed) {
    if (!isNum(v)) return "–";
    var p = g.places, neg = v < 0 ? "−" : (signed && v > 0 ? "+" : ""), body = group(v, p);
    if (g.unit === "$bn") return neg + "$" + body + "bn";
    if (g.unit === "EUR bn") return neg + "€" + body + "bn";
    if (g.unit === "bp") return neg + body + " bp";
    if (g.unit === "x") return neg + body + "×";
    if (g.unit === "%") return neg + body + "%";
    if (g.unit === "net %") return (v > 0 ? "+" : neg) + body + "%";
    return neg + body;
  }
  /* gauges whose figure is a distance from something (a change, a rate over the target) are written with their sign */
  function sg(g) { return !!g.signed || g.id === "basis_unwind"; }
  function twoWay(g) { return g.stress !== "higher" || g.unit === "net %" || sg(g); }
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
  /* a long record drawn in a few hundred columns: the lowest and the highest reading of each column are kept, in the order they came, so a one-day spike is still there */
  function thin(values, i0, i1, cols) {
    var n = i1 - i0 + 1, out = [], i;
    if (n <= cols * 2) { for (i = i0; i <= i1; i++) if (isNum(values[i])) out.push([i, values[i]]); return out; }
    for (var c = 0; c < cols; c++) {
      var a = i0 + Math.floor(c * n / cols), b = i0 + Math.floor((c + 1) * n / cols) - 1, lo = -1, hi = -1;
      for (i = a; i <= b; i++) { if (!isNum(values[i])) continue; if (lo < 0 || values[i] < values[lo]) lo = i; if (hi < 0 || values[i] > values[hi]) hi = i; }
      if (lo < 0) continue;
      if (lo === hi) out.push([lo, values[lo]]);
      else if (lo < hi) { out.push([lo, values[lo]]); out.push([hi, values[hi]]); }
      else { out.push([hi, values[hi]]); out.push([lo, values[lo]]); }
    }
    if (isNum(values[i1]) && (!out.length || out[out.length - 1][0] !== i1)) out.push([i1, values[i1]]);
    return out;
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
    var signed = twoWay(g);
    if (signed || g.unit === "$bn" || g.unit === "EUR bn" || g.unit === "bp") lo = Math.min(lo, 0);          /* amounts start at zero; ratios, shares and indexes keep their own floor */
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
      s.push('<text class="pg-ax" x="' + (L - 8) + '" y="' + (y + 3.5).toFixed(1) + '" text-anchor="end">' + esc(fmt(t, { unit: g.unit, places: ax.step >= 1 ? 0 : ax.step >= 0.1 ? 1 : 2 })) + "</text>");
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
  /* how many times its normal a reading stands: the smoothed line over its normal, as the engine grades it */
  function timesNormal(g, i) {
    if (!g.normal || !isNum(g.normal[i]) || g.normal[i] === 0) return null;
    var level = g.level && isNum(g.level[i]) ? g.level[i] : g.values[i];
    return isNum(level) ? level / g.normal[i] : null;
  }
  /* one observation in words: the line under the chart */
  function readOne(g, i) {
    if (i < 0 || i >= g.dates.length) return "";
    var parts = ["<b>" + day(g.dates[i]) + "</b>", esc(g.short.toLowerCase()) + " <b>" + fmt(g.values[i], g, sg(g)) + "</b>"], x = timesNormal(g, i);
    if (g.bands) parts.push("two thirds of estimates " + fmt(g.bands.p16[i], g) + " to " + fmt(g.bands.p84[i], g) + " · nineteen twentieths " + fmt(g.bands.p2_5[i], g) + " to " + fmt(g.bands.p97_5[i], g));
    if (g.level && isNum(g.level[i]) && g.level[i] !== g.values[i]) parts.push("smoothed " + fmt(g.level[i], g));
    if (x != null) parts.push(x.toFixed(2) + "× normal (" + fmt(g.normal[i], g) + ")");
    if (g.pace && isNum(g.pace[i])) parts.push(fmt(g.pace[i], { unit: "%", places: 1 }, true) + " in " + esc(g.pace_over || "the window it is graded on"));
    if (g.rank && isNum(g.rank[i])) parts.push("above " + g.rank[i] + "% of its record to then");
    return parts.join(" · ") + " " + chip(g.grade[i] || 0);
  }
  /* a gauge's whole record in a card: every reading since its first, the named stresses shaded, the alarm strip under it */
  var MINI = { W: 360, H: 134, L: 5, R: 7, T: 9, ph: 92 };
  function mini(doc, g) {
    var W = MINI.W, H = MINI.H, L = MINI.L, T = MINI.T, ph = MINI.ph, pw = W - L - MINI.R, n = g.dates.length, last = n - 1, span = Math.max(1, last), stripY = T + ph + 5;
    var pts = thin(g.values, 0, last, 176), lo = Infinity, hi = -Infinity, k;
    for (k = 0; k < pts.length; k++) { lo = Math.min(lo, pts[k][1]); hi = Math.max(hi, pts[k][1]); }
    var top = hi, bottom = lo, two = twoWay(g);
    if (two || g.unit === "$bn" || g.unit === "EUR bn") lo = Math.min(lo, 0);
    if (two) hi = Math.max(hi, 0);
    if (hi === lo) hi = lo + 1;
    var xOf = function (j) { return L + j / span * pw; }, yOf = function (v) { return T + ph - (v - lo) / (hi - lo) * ph; };
    var s = ['<svg class="pg-mini" data-pg-mini="' + esc(g.id) + '" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(g.short) + ", " + day(g.first) + " to " + day(g.last) + '">'];
    (doc.episodes || []).forEach(function (ep) {
      if (ep.to < g.dates[0] || ep.from > g.dates[last]) return;
      var a = indexAt(g.dates, ep.from), z = Math.min(last, Math.max(a, indexAt(g.dates, ep.to))), x0 = xOf(a), x1 = Math.max(x0 + 1.5, xOf(z));
      s.push('<rect class="pg-mband" x="' + x0.toFixed(1) + '" y="' + T + '" width="' + (x1 - x0).toFixed(1) + '" height="' + ph + '" fill="#e8e2d4" opacity="0.08"/>');
    });
    if (lo < 0 && hi > 0) s.push('<line x1="' + L + '" y1="' + yOf(0).toFixed(1) + '" x2="' + (W - MINI.R) + '" y2="' + yOf(0).toFixed(1) + '" stroke="' + INK.line2 + '" stroke-width="1" stroke-dasharray="3 3"/>');
    var d = "";
    for (k = 0; k < pts.length; k++) d += (k ? "L" : "M") + xOf(pts[k][0]).toFixed(1) + " " + yOf(pts[k][1]).toFixed(1);
    s.push('<path class="pg-mline" d="' + d + '" fill="none" stroke="' + INK.txt + '" stroke-width="1.3" stroke-linejoin="round"/>');
    s.push('<rect x="' + L + '" y="' + stripY + '" width="' + pw + '" height="6" fill="' + LEVELS[0][2] + '" opacity="0.35"/>');
    levelRuns(g.grade, 0, last).forEach(function (run) {
      var x0 = xOf(run[0]), x1 = Math.max(x0 + 1.2, xOf(run[1]));
      s.push('<rect class="pg-malarm" x="' + x0.toFixed(1) + '" y="' + stripY + '" width="' + (x1 - x0).toFixed(1) + '" height="6" fill="' + LEVELS[run[2]][2] + '"/>');
    });
    var edge = 34, firstLabel = monthName(g.first), lastLabel = g.last.slice(0, 4);
    s.push('<text class="pg-mt" x="' + L + '" y="' + (H - 3) + '">' + firstLabel + "</text>");
    s.push('<text class="pg-mt" x="' + (W - MINI.R) + '" y="' + (H - 3) + '" text-anchor="end">' + lastLabel + "</text>");
    yearTicks(g.dates, 0, last, 5).forEach(function (t) {
      var x = xOf(t[0]);
      if (x < L + firstLabel.length * 5.8 + 16 || x > W - MINI.R - edge) return;
      s.push('<line x1="' + x.toFixed(1) + '" y1="' + (stripY + 6) + '" x2="' + x.toFixed(1) + '" y2="' + (stripY + 9) + '" stroke="' + INK.faint + '" stroke-width="1"/>');
      s.push('<text class="pg-mt" x="' + x.toFixed(1) + '" y="' + (H - 3) + '" text-anchor="middle">' + t[1] + "</text>");
    });
    s.push('<text class="pg-mv" x="' + (L + 2) + '" y="' + (T + 8) + '">' + esc(fmt(top, g, sg(g))) + "</text>");
    if (yOf(bottom) - (T + 8) > 26) s.push('<text class="pg-mv" x="' + (L + 2) + '" y="' + (T + ph - 3) + '">' + esc(fmt(bottom, g, sg(g))) + "</text>");
    var lv = g.grade[last] || 0;
    s.push('<circle class="pg-mdot" cx="' + xOf(last).toFixed(1) + '" cy="' + yOf(g.values[last]).toFixed(1) + '" r="4" fill="' + (lv ? LEVELS[lv][2] : INK.txt) + '" stroke="' + INK.panel + '" stroke-width="2"/>');
    s.push('<line class="pg-mcross" x1="0" y1="' + T + '" x2="0" y2="' + (stripY + 6) + '" stroke="' + INK.acc + '" stroke-width="1" visibility="hidden"/></svg>');
    return s.join("");
  }
  /* the reading under the pointer on a card */
  function miniRead(g, i) {
    var x = timesNormal(g, i), bits = ["<b>" + day(g.dates[i]) + "</b>", "<b>" + fmt(g.values[i], g, sg(g)) + "</b>"];
    if (x != null) bits.push((g.level && isNum(g.level[i]) && g.level[i] !== g.values[i] ? "smoothed, " : "") + x.toFixed(2) + "× normal");
    else if (g.pace && isNum(g.pace[i])) bits.push(fmt(g.pace[i], { unit: "%", places: 1 }, true) + " in " + esc(g.pace_over || "its window"));
    return bits.join(" · ") + " " + chip(g.grade[i] || 0);
  }
  function tileLine(g) {
    var now = g.now, bits = [];
    if (isNum(now.x)) bits.push("<b>" + now.x.toFixed(2) + "×</b> normal");
    else if (g.bands) { var last = g.dates.length - 1; bits.push("two thirds of estimates <b>" + fmt(g.bands.p16[last], g) + " to " + fmt(g.bands.p84[last], g) + "</b>"); }
    else if (isNum(now.pace)) bits.push("<b>" + fmt(now.pace, { unit: "%", places: 1 }, true) + "</b> in " + esc(g.pace_over || "its window"));
    else if (isNum(now.rank)) bits.push("above <b>" + now.rank + "%</b> of its record");
    else bits.push((g.stress === "either" ? "further from zero than <b>" : "above <b>") + now.record_rank + "%</b> of its record" + (g.stress === "lower" ? " (lower is strain)" : g.stress === "either" ? " (either way is strain)" : ""));
    bits.push(day(now.date) + (now.late ? ' <span class="pg-late">· late</span>' : ""));
    return bits.join(" · ");
  }
  function groupName(doc, g) { var gs = doc.groups || []; for (var i = 0; i < gs.length; i++) if (gs[i].id === g.group) return gs[i].name; return ""; }
  function tile(doc, g, open) {
    var now = g.now, moved = isNum(now.previous) ? now.value - now.previous : null;
    var arrow = moved == null || moved === 0 ? "" : (moved > 0 ? "▲ " : "▼ ") + fmt(Math.abs(moved), g) + " since " + day(now.previous_date).replace(/, \d{4}$/, "");
    return '<button type="button" class="pg-tile" data-pg-gauge="' + esc(g.id) + '" data-level="' + esc(now.level) + '" aria-pressed="' + (open ? "true" : "false") + '">' +
      '<div class="pg-th"><span class="pg-tl"><span class="pg-tg">' + esc(groupName(doc, g)) + "</span>" + esc(g.short) + "</span>" + chip(now.level) + "</div>" +
      '<div class="pg-tvr"><span class="pg-tv">' + fmt(now.value, g, sg(g)) + '</span> <span class="pg-ts">' + esc(arrow || "unchanged") + "</span></div>" + mini(doc, g) +
      '<div class="pg-ts pg-tread" data-pg-mread="1">' + tileLine(g) + "</div></button>";
  }
  function statusHtml(doc) {
    var h = doc.headline || {}, above = h.above_normal || [], c = h.counts || {};
    var lead = above.length ? above.length + " of " + doc.n + " gauges stand above their normal: " + above.map(function (a) { return '<button type="button" class="pg-link" data-pg-gauge="' + esc(a.id) + '">' + esc(a.name) + "</button> " + chip(a.level); }).join(", ") + "."
      : "All " + doc.n + " gauges stand at their normal.";
    var late = (h.late || []).length ? ' <span class="pg-late">' + h.late.length + " read an input older than its publisher’s rhythm allows.</span>" : "";
    return lead + " " + (c.normal || 0) + " normal." + late + ' <span style="color:' + INK.dim + '">Built ' + esc(String(doc.generated_at || "").slice(0, 16).replace("T", " ")) + " UTC.</span>";
  }
  /* today at a glance: how many gauges stand at each level, and one cell for each gauge, the most strained first */
  function levelBar(doc) {
    var c = (doc.headline || {}).counts || {}, order = (doc.gauges || []).slice().sort(function (a, b) { return (b.now.grade || 0) - (a.now.grade || 0); });
    var stats = LEVELS.slice().reverse().map(function (l) {
      var n = c[l[0]] || 0;
      return '<div class="pg-stat" data-level="' + l[0] + '" data-zero="' + (n ? "false" : "true") + '" style="border-top-color:' + l[2] + '"><b>' + n + "</b><span>" + l[1] + "</span></div>";
    }).join("");
    var cells = order.map(function (g) {
      var lv = levelIndex(g.now.level), label = g.short + ": " + LEVELS[lv][1] + ", " + fmt(g.now.value, g, sg(g));
      return '<button type="button" class="pg-cell" data-pg-gauge="' + esc(g.id) + '" data-level="' + LEVELS[lv][0] + '" title="' + esc(label) + '" aria-label="' + esc(label) + '" style="background:' + LEVELS[lv][2] + '"></button>';
    }).join("");
    return '<div class="pg-sum" data-pg-sum="1"><div class="pg-stats">' + stats + '</div><div class="pg-cellwrap"><div class="pg-cells" role="group" aria-label="Every gauge, the most strained first">' + cells +
      '</div><div class="pg-cellnote"><span>one cell for each of the ' + doc.n + " gauges, the most strained first · point at one for its name, click to open it</span>" +
      (doc.combined ? '<button type="button" class="pg-link" data-pg-jump="mix">All gauges together ↓</button>' : "") + "</div></div></div>";
  }
  /* runs of equal characters in a month-by-month row */
  function runsOf(row) {
    var out = [], cur = null;
    for (var i = 0; i < row.length; i++) { var ch = row[i]; if (cur && cur[2] === ch) cur[1] = i; else { cur = [i, i, ch]; out.push(cur); } }
    return out;
  }
  function ramp(q) {
    var a = [20, 26, 36], b = [150, 200, 255], t = Math.max(0, Math.min(9, q)) / 9;
    return "rgb(" + Math.round(a[0] + (b[0] - a[0]) * t) + "," + Math.round(a[1] + (b[1] - a[1]) * t) + "," + Math.round(a[2] + (b[2] - a[2]) * t) + ")";
  }
  function firstFull(c) { for (var i = 0; i < c.have.length; i++) if (c.have[i] >= FEW) return i; return c.have.length; }
  /* one month of all gauges, in words */
  function mixRead(doc, i) {
    var c = doc.combined, m = c.months[i], by = [[], [], [], []], parts = ["<b>" + monthName(m) + "</b>"];
    (doc.gauges || []).forEach(function (g) { var ch = (c.grade[g.id] || "")[i]; if (ch === "1" || ch === "2" || ch === "3") by[+ch].push(g.short); });
    var above = by[1].length + by[2].length + by[3].length;
    parts.push(above + " of " + c.have[i] + " gauges with a record above normal");
    for (var lv = 3; lv >= 1; lv--) if (by[lv].length) parts.push('<span style="color:' + LEVELS[lv][2] + '">' + LEVELS[lv][1] + "</span> " + esc(by[lv].join(", ")));
    var named = (doc.episodes || []).filter(function (ep) { return ep.from.slice(0, 7) <= m && m <= ep.to.slice(0, 7); }).map(function (ep) { return ep.name; });
    if (named.length) parts.push("<i>" + esc(named.join("; ")) + "</i>");
    return parts.join(" · ");
  }
  /* all gauges together: how many stood above normal in each month, and each gauge's own row under the same months */
  function mix(doc, state) {
    var c = doc.combined;
    if (!c || !c.months || !c.months.length) return "";
    var N = c.months.length, share = state.mix === "share", start = share ? firstFull(c) : 0, top = share ? 100 : Math.max(1, doc.n), i, lv;
    var ticks = share ? [0, 25, 50, 75, 100] : nice(0, top).ticks.filter(function (t) { return t <= top; });
    var s = ['<svg class="pg-mtop" data-pg-mixplot="1" viewBox="0 0 ' + N + ' 100" preserveAspectRatio="none" role="img" aria-label="Gauges above normal in each month, ' + monthName(c.months[0]) + " to " + monthName(c.months[N - 1]) + '">'];
    (doc.episodes || []).forEach(function (ep) {
      var a = c.months.indexOf(ep.from.slice(0, 7)), z = c.months.indexOf(ep.to.slice(0, 7));
      if (a < 0 || z < 0) return;
      s.push('<rect class="pg-mixband" x="' + a + '" y="0" width="' + (z - a + 1) + '" height="100" fill="#e8e2d4" opacity="0.07"/>');
    });
    ticks.forEach(function (t) { var y = 100 - t / top * 100; s.push('<line x1="0" y1="' + y.toFixed(2) + '" x2="' + N + '" y2="' + y.toFixed(2) + '" stroke="' + INK.line + '" stroke-width="1" vector-effect="non-scaling-stroke"/>'); });
    if (start > 0) s.push('<rect class="pg-mixfew" x="0" y="0" width="' + start + '" height="100" fill="#0a0906" opacity="0.7"/>');
    for (i = start; i < N; i++) {
      var base = 100, have = c.have[i] || 0;
      if (!have) continue;
      for (lv = 3; lv >= 1; lv--) {
        var count = c[LEVELS[lv][0]][i] || 0, h = (share ? count / have * 100 : count) / top * 100;
        if (!count) continue;
        base -= h;
        s.push('<rect class="pg-mixbar" data-level="' + LEVELS[lv][0] + '" x="' + (i + 0.06) + '" y="' + base.toFixed(2) + '" width="0.88" height="' + h.toFixed(2) + '" fill="' + LEVELS[lv][2] + '"/>');
      }
    }
    if (!share) {
      var d = "";
      for (i = 0; i < N; i++) d += (i ? "L" : "M") + i + " " + (100 - c.have[i] / top * 100).toFixed(2) + "L" + (i + 1) + " " + (100 - c.have[i] / top * 100).toFixed(2);
      s.push('<path class="pg-mixhave" d="' + d + '" fill="none" stroke="' + INK.dim + '" stroke-width="1.2" stroke-dasharray="4 3" vector-effect="non-scaling-stroke"/>');
    }
    s.push("</svg>");
    var yl = ticks.map(function (t) { return '<span style="bottom:' + (t / top * 100).toFixed(2) + '%">' + t + (share ? "%" : "") + "</span>"; }).join("");
    var xl = "", seen = {};
    for (i = 0; i < N; i++) { var y = +c.months[i].slice(0, 4); if (!seen[y] && y % 5 === 0) { seen[y] = 1; if (i / N > 0.015 && i / N < 0.985) xl += '<span' + (y % 10 ? ' class="pg-y5"' : "") + ' style="left:' + ((i + 0.5) / N * 100).toFixed(2) + '%">' + y + "</span>"; } }
    var seg = function (list, attr, cur, label) {
      return '<span class="pg-seg" role="group" aria-label="' + label + '">' + list.map(function (r) { return '<button type="button" ' + attr + '="' + r[0] + '" aria-pressed="' + (cur === r[0] ? "true" : "false") + '">' + r[1] + "</button>"; }).join("") + "</span>";
    };
    var rank = state.heat === "rank", rows = "";
    (doc.groups || []).forEach(function (grp) {
      var ids = grp.gauges.filter(function (id) { return c.grade[id]; });
      if (!ids.length) return;
      rows += '<div class="pg-mrow"><div class="pg-hg">' + esc(grp.name) + "</div><div></div></div>";
      ids.forEach(function (id) {
        var g = gaugeOf(doc, id), cells = "";
        if (rank) {
          var q = (c.rank[id] || []).map(function (v) { return isNum(v) ? String(Math.min(9, Math.floor(v / 10))) : "-"; }).join("");
          runsOf(q).forEach(function (run) { if (run[2] !== "-") cells += '<rect x="' + run[0] + '" y="0" width="' + (run[1] - run[0] + 1) + '" height="1" fill="' + ramp(+run[2]) + '"/>'; });
        } else {
          runsOf(c.grade[id]).forEach(function (run) { if (run[2] !== "-") cells += '<rect x="' + run[0] + '" y="0" width="' + (run[1] - run[0] + 1) + '" height="1" fill="' + (run[2] === "0" ? "#25221a" : LEVELS[+run[2]][2]) + '"/>'; });
        }
        rows += '<div class="pg-mrow pg-hrow" data-pg-row="' + esc(id) + '"><button type="button" class="pg-hl" data-pg-gauge="' + esc(id) + '" aria-pressed="' + (state.open === id ? "true" : "false") + '" title="' + esc(g ? g.name : id) + '">' +
          esc(g ? g.short : id) + '</button><svg class="pg-hs" viewBox="0 0 ' + N + ' 1" preserveAspectRatio="none" aria-hidden="true">' + cells + "</svg></div>";
      });
    });
    var legend = '<div class="pg-legend">' + (rank
      ? [0, 3, 6, 9].map(function (q) { return '<span><i style="background:' + ramp(q) + '"></i>' + ["lowest tenth of its own record", "", "", "highest tenth"][[0, 3, 6, 9].indexOf(q)] + "</span>"; }).join("") +
        "<span>where lower is strain the scale is turned, so bright is always the strained end</span>"
      : '<span><i style="background:#25221a"></i>Normal</span>' + LEVELS.slice(1).map(function (l) { return '<span><i style="background:' + l[2] + '"></i>' + l[1] + "</span>"; }).join("")) +
      '<span><i style="background:#0a0906;border:1px solid #2B2820"></i>no record yet</span>' + (share ? "" : '<span><i style="background:none;border-top:2px dashed ' + INK.dim + ';height:0;vertical-align:3px"></i>gauges with a record</span>') +
      '<span><i style="background:#4a463a"></i>named stress</span></div>';
    var few = share && start > 0 ? " Before " + monthName(c.months[start]) + " fewer than " + FEW + " gauges had a record, so no share is drawn." : "";
    return '<div class="pg-sec" data-pg-anchor="mix"><h3 class="pg-sech">All gauges together</h3><span class="pg-secs">' + (share ? "the share" : "how many") + " of the gauges stood above their normal in each month since " + monthName(c.months[0]) +
      ", and every gauge’s own row under the same months." + few + "</span></div>" +
      '<div class="pg-mixsw">' + seg(MIXES, "data-pg-mixmode", state.mix || "count", "The bars show") + seg(HEATS, "data-pg-heat", state.heat || "level", "The rows show") + "</div>" + legend +
      '<div class="pg-read" data-pg-mixread="1">' + mixRead(doc, N - 1) + "</div>" +
      '<div class="pg-mixfig" data-pg-mixfig="1"><div class="pg-mrow"><div class="pg-my"><em>' + (share ? "share of gauges above normal" : "gauges above normal") + "</em>" + yl + "</div>" + s.join("") + "</div>" +
      '<div class="pg-mrow"><div></div><div class="pg-mxa">' + xl + "</div></div>" + rows + '<div class="pg-mcx" data-pg-mcx="1"></div></div>';
  }
  function episodesTable(doc, g) {
    var rows = (doc.episodes || []).filter(function (ep) { return (g.episodes || {})[ep.id]; });
    if (!rows.length) return '<p class="pg-fine">The record starts after the named stretches.</p>';
    var h = '<div class="pg-scroll"><table class="pg-table pg-episodes"><thead><tr><th class="l">Named stretch</th><th>Furthest</th><th>On</th><th>Level</th></tr></thead><tbody>';
    rows.slice().reverse().forEach(function (ep) {
      var e = g.episodes[ep.id];
      h += '<tr><td class="l">' + esc(ep.name) + "</td><td>" + fmt(e.value, g, sg(g)) + "</td><td>" + day(e.date) + "</td><td>" + chip(e.level) + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function alarmsTable(g, all) {
    var rows = (g.alarms || []).slice().reverse(), shown = all ? rows : rows.slice(0, 8);
    if (!rows.length) return '<p class="pg-fine">No stretch above normal in this gauge’s record.</p>';
    var h = '<div class="pg-scroll"><table class="pg-table pg-alarms"><thead><tr><th class="l">Above normal from</th><th class="l">To</th><th>Readings</th><th>Level</th><th>Furthest</th><th>On</th></tr></thead><tbody>';
    shown.forEach(function (a) {
      h += '<tr><td class="l">' + day(a.from) + '</td><td class="l">' + day(a.to) + "</td><td>" + a.n + "</td><td>" + chip(a.level) + "</td><td>" + fmt(a.peak, g, sg(g)) + "</td><td>" + day(a.peak_date) + "</td></tr>";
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
    return '<div class="pg-dh"><span class="pg-dn">' + esc(g.name) + "</span>" + chip(g.now.level) + seg + '<button type="button" class="pg-link" data-pg-jump="top">↑ every gauge</button></div>' + legend +
      '<div class="pg-frame" data-pg-frame="1">' + c.svg + '</div><div class="pg-read" data-pg-read="1">' + readOne(g, g.dates.length - 1) + "</div>" +
      '<p class="pg-fine"><b>What it is.</b> ' + esc(g.what) + '</p><p class="pg-fine"><b>How it is graded.</b> ' + esc(g.how) + "</p>" +
      '<p class="pg-fine">' + g.n.toLocaleString("en-US") + " readings, " + day(g.first) + " to " + day(g.last) + " · " + esc(EVERY[g.freq] || "") + " · published " + esc(g.published) +
      " · furthest on record " + fmt(g.record.value, g, sg(g)) + " on " + day(g.record.date) + ' · source: <a href="' + esc(g.url) + '" target="_blank" rel="noopener">' + esc(g.publisher) + "</a>. " + esc(g.attribution || "") + "</p>" +
      '<div class="pg-cols"><div><div class="pg-gname">In each named stress</div>' + episodesTable(doc, g) + '</div><div><div class="pg-gname">Every stretch above normal</div><div data-pg-alarms="1">' + alarmsTable(g, state.all) + "</div></div></div>";
  }
  /* the block's heading is written once and never redrawn: the site's section number lives in it */
  function head() {
    return '<div class="pg-head"><h2 class="pg-title">More plumbing gauges</h2><span class="pg-sub">reserves, payments, money-market rates, the Treasury market, the dollar, credit, Europe, hedge funds’ borrowing, dealers’ terms · each read against its own record</span></div>';
  }
  function oldest(doc) { var f = null; (doc.gauges || []).forEach(function (g) { if (!f || g.first < f) f = g.first; }); return f; }
  /* every gauge's chart, group by group */
  function grid(doc, open) {
    var h = '<div class="pg-sec" data-pg-anchor="top"><h3 class="pg-sech">Every gauge, its whole record</h3><span class="pg-secs">' + doc.n + " charts, each from its first reading (the oldest starts in " + monthName(oldest(doc)) +
      ") to its newest · grey bands are the named stresses, the strip under each line is its alarm level · point at a chart to read a date, click to open the gauge in full</span></div>";
    h += '<div class="pg-tiles">';
    (doc.groups || []).forEach(function (grp) { grp.gauges.forEach(function (id) { var g = gaugeOf(doc, id); if (g) h += tile(doc, g, g.id === open); }); });
    return h + "</div>";
  }
  function detailBox(doc, state) {
    var open = gaugeOf(doc, state.open) || doc.gauges[0];
    return '<div class="pg-detail" data-pg-detail="' + esc(open.id) + '">' + detail(doc, open, state) + "</div>";
  }
  function render(doc, state) { return head() + body(doc, state); }
  function body(doc, state) {
    var open = gaugeOf(doc, state.open) || doc.gauges[0];
    return '<div class="pg-status" data-pg-status="1">' + statusHtml(doc) + "</div>" + levelBar(doc) + grid(doc, open.id) +
      '<div class="pg-mix" data-pg-slot="mix">' + mix(doc, state) + '</div><div data-pg-slot="detail">' + detailBox(doc, state) + "</div>" +
      '<ul class="pg-notes">' + (doc.notes || []).map(function (n) { return "<li>" + esc(n) + "</li>"; }).join("") + "</ul>";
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
    /* one wrapper: the site's numbering splits a block that has two tall children into two numbered panels (seen on a phone, where the heading wraps tall) */
    host.innerHTML = '<div class="pg-wrap">' + head() + '<div data-pg-body="1"></div></div>';
    var slot = host.querySelector("[data-pg-body]");
    var S = { doc: null, state: { open: null, range: "all", all: false, mix: "count", heat: "level" } };
    function touch(node, at) { node.addEventListener("touchstart", function (ev) { if (ev.touches && ev.touches[0]) at(ev.touches[0]); }, { passive: true }); }
    /* the open gauge's chart: the reading under the pointer */
    function wireDetail() {
      var frame = host.querySelector("[data-pg-frame]"), read = host.querySelector("[data-pg-read]"), g = gaugeOf(S.doc, S.state.open) || S.doc.gauges[0], svg = frame && frame.querySelector("svg");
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
      touch(svg, at);
      svg.addEventListener("mouseleave", function () { cross.setAttribute("visibility", "hidden"); read.innerHTML = readOne(g, g.dates.length - 1); });
      try {
        var cutv = function (a) { var o = []; for (var j = r[0]; j <= r[1]; j++) o.push(a && isNum(a[j]) ? a[j] : null); return o; };
        if (r[1] - r[0] >= 5) (win.__jhcmQ = win.__jhcmQ || []).push([frame, { svg: svg, x: g.dates.slice(r[0], r[1] + 1), series: [cutv(g.values)].concat(g.level ? [cutv(g.level)] : []),
          names: [g.short || g.name].concat(g.level ? ["smoothed"] : []), colors: [g.level ? LINE : INK.txt].concat(g.level ? [INK.txt] : []), label: g.short || g.name }]);
      } catch (e) {}
    }
    /* every card: the reading under the pointer */
    function wireCards() {
      Array.prototype.forEach.call(host.querySelectorAll("svg[data-pg-mini]"), function (svg) {
        var g = gaugeOf(S.doc, svg.getAttribute("data-pg-mini")), card = svg.parentNode, read = card && card.querySelector("[data-pg-mread]"), cross = svg.querySelector(".pg-mcross");
        if (!g || !read || !cross) return;
        var last = g.dates.length - 1, pw = MINI.W - MINI.L - MINI.R;
        function at(ev) {
          var box = svg.getBoundingClientRect(), x = (ev.clientX - box.left) / box.width * MINI.W, i = Math.max(0, Math.min(last, Math.round((x - MINI.L) / pw * last))), px = MINI.L + i / Math.max(1, last) * pw;
          cross.setAttribute("x1", px.toFixed(1)); cross.setAttribute("x2", px.toFixed(1)); cross.setAttribute("visibility", "visible");
          read.innerHTML = miniRead(g, i);
        }
        svg.addEventListener("mousemove", at);
        touch(svg, at);
        svg.addEventListener("mouseleave", function () { cross.setAttribute("visibility", "hidden"); read.innerHTML = tileLine(g); });
      });
    }
    /* all gauges together: the month under the pointer, across the bars and every row */
    function wireMix() {
      var fig = host.querySelector("[data-pg-mixfig]"), plot = host.querySelector("[data-pg-mixplot]"), read = host.querySelector("[data-pg-mixread]"), cx = host.querySelector("[data-pg-mcx]");
      if (!fig || !plot || !read || !cx) return;
      var N = S.doc.combined.months.length;
      function at(ev) {
        var box = plot.getBoundingClientRect(), outer = fig.getBoundingClientRect();
        if (!box.width || ev.clientX < box.left - 2) { leave(); return; }
        var i = Math.max(0, Math.min(N - 1, Math.floor((ev.clientX - box.left) / box.width * N)));
        cx.style.left = (box.left - outer.left + (i + 0.5) / N * box.width).toFixed(1) + "px"; cx.style.display = "block";
        read.innerHTML = mixRead(S.doc, i);
      }
      function leave() { cx.style.display = "none"; read.innerHTML = mixRead(S.doc, N - 1); }
      fig.addEventListener("mousemove", at);
      touch(fig, at);
      fig.addEventListener("mouseleave", leave);
    }
    function drawDetail() { var d = host.querySelector('[data-pg-slot="detail"]'); if (d) { d.innerHTML = detailBox(S.doc, S.state); wireDetail(); } }
    function drawMix() { var m = host.querySelector('[data-pg-slot="mix"]'); if (m) { m.innerHTML = mix(S.doc, S.state); wireMix(); } }
    function draw() { slot.innerHTML = body(S.doc, S.state); wireCards(); wireMix(); wireDetail(); }
    function press() {
      Array.prototype.forEach.call(host.querySelectorAll(".pg-tile,.pg-hl"), function (b) { b.setAttribute("aria-pressed", b.getAttribute("data-pg-gauge") === S.state.open ? "true" : "false"); });
    }
    function show(node) { if (node && node.scrollIntoView) node.scrollIntoView({ block: "start", behavior: "smooth" }); }
    host.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target.closest("[data-pg-gauge],[data-pg-range],[data-pg-all],[data-pg-mixmode],[data-pg-heat],[data-pg-jump]") : null;
      if (!t || !S.doc) return;
      if (t.hasAttribute("data-pg-gauge")) { S.state.open = t.getAttribute("data-pg-gauge"); S.state.all = false; press(); drawDetail(); show(host.querySelector("[data-pg-detail]")); }
      else if (t.hasAttribute("data-pg-range")) { S.state.range = t.getAttribute("data-pg-range"); drawDetail(); }
      else if (t.hasAttribute("data-pg-mixmode")) { S.state.mix = t.getAttribute("data-pg-mixmode"); drawMix(); }
      else if (t.hasAttribute("data-pg-heat")) { S.state.heat = t.getAttribute("data-pg-heat"); drawMix(); }
      else if (t.hasAttribute("data-pg-jump")) { show(host.querySelector('[data-pg-anchor="' + t.getAttribute("data-pg-jump") + '"]')); }
      else { S.state.all = true; drawDetail(); }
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
  var api = { KEY: KEY, LEVELS: LEVELS, RANGES: RANGES, MIXES: MIXES, HEATS: HEATS, MINI: MINI, fmt: fmt, day: day, monthName: monthName, chip: chip, rangeOf: rangeOf, nice: nice, levelRuns: levelRuns, thin: thin, runsOf: runsOf,
    chart: chart, timesNormal: timesNormal, readOne: readOne, mini: mini, miniRead: miniRead, tileLine: tileLine, tile: tile, statusHtml: statusHtml, levelBar: levelBar, mix: mix, mixRead: mixRead, grid: grid,
    episodesTable: episodesTable, alarmsTable: alarmsTable, detail: detail, head: head, body: body, render: render, firstOpen: firstOpen, gaugeOf: gaugeOf, mount: mount };
  if (typeof window !== "undefined" && window.document) {
    var go = function () { if (window.document.querySelector("[data-plumbing-gauges]")) mount(window); };
    if (window.document.readyState === "loading") window.document.addEventListener("DOMContentLoaded", go); else go();
  }
  return api;
});
