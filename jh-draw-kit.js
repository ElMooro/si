/* jh-reskin-skip */
/* jh-draw-kit.js 1.1.0 -- drawing and analysis tools for the second chart (chart-pro.html).
 *
 * Khalid, 2026-12-16 15:40 UTC: "add all tools and bottom and left to my chart and chart pro".
 * The second chart had one trend line button. This adds, without touching chart-pro.html's own code:
 *   - a left tool bar (cursors, lines, channels, pitchforks, Fibonacci and Gann, shapes, text and notes, chart patterns,
 *     long and short positions, price and date ranges, brushes), each group opens a list of its tools
 *   - under the groups: magnet, stay in drawing mode, lock, hide, zoom in, zoom out, undo, redo, delete all
 *   - a bottom bar: your quick tools (pick them with the star in any list), go to date, the time with the UTC offset
 *   - a drawing layer (SVG) over the active pane of window.State._charts[p] (a lightweight-charts chart + its main series).
 * Drawings are kept per symbol in this browser (localStorage "jh-dk-v1:<SYMBOL>"); points are stored as (time, price),
 * so they stay on the right bars when the interval or the zoom changes. Select a drawing to move its points or the whole
 * drawing, Delete removes it, Esc drops the tool. The look is JustHodl's: black, fluorescent green accents.
 *
 * 1.1.0 (2026-12-22, Khalid: "Make my drawing tools on the chart just like them"): jh-chart-pro-draw.js hands the drawing itself to
 * jh-chart-drawpro.js, so the second chart draws, edits and looks exactly like the main one. This file then only keeps its bars,
 * its layer and its storage; without that script it still draws by itself as before.
 *
 * window.JHDrawKit = { VERSION, TOOLS, GROUPS, setTool(id), tool(), list(), clear(), undo(), redo(), favs(), setFavs(a),
 *   _geom: {toNum, timeAt, logicalAt}, _render() }   (tests use TOOLS/GROUPS/_geom)
 */
(function (root) {
  "use strict";
  if (root.JHDrawKit) return;
  var VERSION = "1.1.0";
  var doc = root.document;
  var NS = "http://www.w3.org/2000/svg";
  var ACC = "#39ff14", RED = "#ff1744", AMB = "#ffb000", CYA = "#22d3ee", MUT = "#8a8f98", LINE = "#2962ff";
  var FIBS = [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1, 1.618, 2.618];
  var FIB_COL = ["#8a8f98", "#ff1744", "#ff9100", "#39ff14", "#22d3ee", "#2962ff", "#8a8f98", "#d500f9", "#ff4081"];
  var EXT = [0, 0.618, 1, 1.272, 1.618, 2, 2.618];
  var FTZ = [0, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89];

  /* ------------------------------------------------------------------ icons (18 x 18, drawn in our own lines) */
  function ic(d, extra) { return '<svg viewBox="0 0 18 18" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round">' + d + (extra || "") + "</svg>"; }
  var I = {
    cross: ic('<path d="M9 2v14M2 9h14"/>'), dot: ic('<circle cx="9" cy="9" r="2.2" fill="currentColor"/>'),
    arrowc: ic('<path d="M4 3l9 5-4 1.2L7 13z"/>'), eraser: ic('<path d="M3 12l6-7 6 5-4 5H6z M7 15h8"/>'),
    trend: ic('<path d="M3 14L15 4"/><circle cx="3" cy="14" r="1.4"/><circle cx="15" cy="4" r="1.4"/>'),
    ray: ic('<path d="M3 14l13-11"/><circle cx="3" cy="14" r="1.4"/>'), ext: ic('<path d="M1 16L17 2"/>'),
    info: ic('<path d="M3 14L15 4"/><path d="M10 13h6"/>'), arrow: ic('<path d="M3 15L15 3M9 3h6v6"/>'),
    hline: ic('<path d="M1 9h16"/><circle cx="9" cy="9" r="1.4"/>'), hray: ic('<path d="M5 9h12"/><circle cx="5" cy="9" r="1.4"/>'),
    vline: ic('<path d="M9 1v16"/>'), crossl: ic('<path d="M9 1v16M1 9h16"/>'),
    chan: ic('<path d="M2 12L12 3M6 15L16 6"/>'), reg: ic('<path d="M2 11L16 5M2 14L16 8M2 8L16 2" stroke-dasharray="2 2"/>'),
    fork: ic('<path d="M2 9h6M8 9l8-6M8 9l8 6M8 9h8"/>'), schiff: ic('<path d="M2 12h5M7 12l9-8M7 12l9 3M7 12l9-3"/>'),
    fib: ic('<path d="M2 3h14M2 7h14M2 10h14M2 15h14"/>'), fibx: ic('<path d="M2 15l5-9 4 5M9 3h7M9 7h7M9 10h7"/>'),
    ftz: ic('<path d="M2 2v14M5 2v14M8 2v14M13 2v14"/>'), ffan: ic('<path d="M2 16L16 2M2 16L16 7M2 16L16 11M2 16L16 15"/>'),
    gbox: ic('<rect x="2" y="3" width="14" height="12"/><path d="M2 3l14 12M2 9h14M9 3v12"/>'),
    rect: ic('<rect x="3" y="4" width="12" height="10"/>'), ell: ic('<ellipse cx="9" cy="9" rx="7" ry="5"/>'),
    circ: ic('<circle cx="9" cy="9" r="6"/>'),
    rtop: ic('<path d="M2 15 A7 9 0 0 1 9 5 A7 9 0 0 1 16 15"/><path d="M16 15h2" stroke-dasharray="1 1"/>'),
    rbot: ic('<path d="M2 3 A7 9 0 0 0 9 13 A7 9 0 0 0 16 3"/>'),
    resz: ic('<rect x="2" y="3" width="14" height="5" fill="rgba(255,23,68,.35)"/><path d="M2 14l4-3 3 2 4-4 3 2"/>'),
    supz: ic('<rect x="2" y="11" width="14" height="5" fill="rgba(57,255,20,.30)"/><path d="M2 4l4 3 3-2 4 4 3-2"/>'), tri: ic('<path d="M9 3l7 12H2z"/>'), path: ic('<path d="M2 14l4-6 4 3 6-8"/>'),
    text: ic('<path d="M4 4h10M9 4v11"/>'), note: ic('<path d="M3 3h12v9l-3 3H3z M12 15v-3h3"/>'),
    plabel: ic('<path d="M2 9l4-4h10v8H6z"/>'), flag: ic('<path d="M4 16V2M4 3h10l-2 3 2 3H4"/>'),
    callout: ic('<path d="M3 3h12v8H8l-4 4v-4H3z"/>'), sticker: ic('<circle cx="9" cy="9" r="6.5"/><path d="M6.3 10.8c1.4 1.6 4 1.6 5.4 0M6.6 7h.1M11.3 7h.1"/>'),
    xabcd: ic('<path d="M2 13l3-8 4 6 3-9 4 11"/>'), abcd: ic('<path d="M2 14l5-10 4 6 5-8"/>'),
    hs: ic('<path d="M1 13l3-5 3 3 2-8 2 8 3-3 3 5"/>'), ell5: ic('<path d="M1 14l3-6 2 3 4-8 2 4 5-6"/>'),
    longp: ic('<rect x="3" y="3" width="12" height="6" fill="rgba(57,255,20,.25)"/><rect x="3" y="9" width="12" height="5" fill="rgba(255,23,68,.25)"/><path d="M3 9h12"/>'),
    shortp: ic('<rect x="3" y="3" width="12" height="5" fill="rgba(255,23,68,.25)"/><rect x="3" y="8" width="12" height="6" fill="rgba(57,255,20,.25)"/><path d="M3 8h12"/>'),
    prange: ic('<path d="M3 3h12M3 15h12M9 4v10M7 6l2-2 2 2M7 12l2 2 2-2"/>'), drange: ic('<path d="M3 3v12M15 3v12M4 9h10M6 7L4 9l2 2M12 7l2 2-2 2"/>'),
    dprange: ic('<rect x="3" y="3" width="12" height="12"/><path d="M9 5v8M5 9h8"/>'), measure: ic('<path d="M2 12l10-10 4 4-10 10z M5 9l2 2M8 6l2 2M11 3l2 2"/>'),
    brush: ic('<path d="M2 15c3 0 3-3 5-3s2-6 9-9"/>'), hl: ic('<path d="M2 14c4-1 8-8 14-10" stroke-width="3.5" opacity=".6"/>'),
    zoomt: ic('<circle cx="8" cy="8" r="5"/><path d="M12 12l4 4M6 8h4M8 6v4"/>'),
    magnet: ic('<path d="M4 3v6a5 5 0 0010 0V3h-3v6a2 2 0 01-4 0V3z"/>'), stay: ic('<path d="M3 14L13 4M11 3l4 4M3 14l1-3 2 2z"/><path d="M14 13v3M12.5 14.5h3"/>'),
    lock: ic('<rect x="4" y="8" width="10" height="8" rx="1"/><path d="M6 8V5a3 3 0 016 0v3"/>'),
    unlock: ic('<rect x="4" y="8" width="10" height="8" rx="1"/><path d="M6 8V5a3 3 0 015.6-1.5"/>'),
    eye: ic('<path d="M1 9s3-5 8-5 8 5 8 5-3 5-8 5-8-5-8-5z"/><circle cx="9" cy="9" r="2"/>'),
    eyeoff: ic('<path d="M1 9s3-5 8-5 8 5 8 5-3 5-8 5-8-5-8-5z M2 2l14 14"/>'),
    zin: ic('<circle cx="8" cy="8" r="5"/><path d="M12 12l4 4M6 8h4M8 6v4"/>'), zout: ic('<circle cx="8" cy="8" r="5"/><path d="M12 12l4 4M6 8h4"/>'),
    undo: ic('<path d="M6 4L2 8l4 4M2 8h9a4 4 0 010 8H8"/>'), redo: ic('<path d="M12 4l4 4-4 4M16 8H7a4 4 0 000 8h3"/>'),
    trash: ic('<path d="M3 5h12M7 5V3h4v2M5 5l1 11h6l1-11"/>'), star: ic('<path d="M9 2l2.1 4.5 4.9.5-3.7 3.3 1.1 4.8L9 12.6 4.6 15.1l1.1-4.8L2 7l4.9-.5z"/>'),
    cal: ic('<rect x="2" y="3" width="14" height="13" rx="1"/><path d="M2 7h14M6 1v4M12 1v4"/>'), dots: ic('<circle cx="4" cy="9" r="1" fill="currentColor"/><circle cx="9" cy="9" r="1" fill="currentColor"/><circle cx="14" cy="9" r="1" fill="currentColor"/>')
  };
  /* 2026-12-17 icons for the main chart's own tools that this kit does not draw (main chart icon rail, jh-chart-railkit.js) */
  var I2 = {
    angle: '<path d="M2 15h14M2 15L14 4"/><path d="M8 15a6 6 0 00-1.8-4.3"/>', disj: '<path d="M2 13L12 4M5 16l11-7"/>',
    flat: '<path d="M2 4h14M2 15L16 8"/>', farc: '<path d="M3 15a12 12 0 0112-12M6 15a9 9 0 019-9M9 15a6 6 0 016-6"/><circle cx="15" cy="15" r="1"/>',
    fch: '<path d="M2 12L12 2M5 15L15 5M8 16L16 8" stroke-dasharray="3 2"/>', gfan: '<path d="M2 16L16 2M2 16L16 9M2 16L9 2M2 16h14"/>',
    rrect: '<path d="M6 2l10 5-4 9-10-5z"/>', arc: '<path d="M2 14A7 7 0 0116 14"/>', amark: '<path d="M2 9h10M9 5l5 4-5 4z" fill="currentColor"/>',
    frvp: '<path d="M2 3v12M2 4h6M2 7h10M2 10h13M2 13h7"/>', gart: '<path d="M2 14l3-10 4 7 3-5 4 8"/><path d="M2 14L9 11 16 14" stroke-dasharray="2 2"/>',
    avwap: '<path d="M2 13c3-1 4-6 7-6s4 4 7 2"/><circle cx="2" cy="13" r="1.4" fill="currentColor"/>', cyc: '<path d="M3 3v12M8 3v12M13 3v12"/><path d="M3 15a2.5 2.5 0 015 0 2.5 2.5 0 015 0"/>',
    curve: '<path d="M2 14C5 2 13 16 16 4"/>', buy: '<path d="M9 15V4M5 8l4-4 4 4"/>', sell: '<path d="M9 3v11M5 10l4 4 4-4"/>',
    fwedge: '<path d="M2 15L16 3M2 15L16 9M2 15h14"/><path d="M12 6a8 8 0 011.5 6"/>', tree: '<path d="M3 3h5M3 3v12M3 8h5M3 13h5M10 3h5M10 8h5M10 13h5"/>',
    vp: '<path d="M16 3v12M16 4h-5M16 7h-9M16 10h-12M16 13h-6"/>', csv: '<path d="M4 2h7l4 4v10H4z M11 2v4h4"/><path d="M7 10v4M5 12l2 2 2-2"/>',
    mplus: '<path d="M3 3v6a5 5 0 0010 0V3h-3v6a2 2 0 01-4 0V3z"/><path d="M15 12v4M13 14h4"/>'
  };
  Object.keys(I2).forEach(function (k) { I[k] = ic(I2[k]); });

  /* ------------------------------------------------------------------ tools: id, name, icon, points (0 = freehand, -1 = many) */
  var TOOLS = {
    cross: ["Crosshair", "cross", 0], dot: ["Dot", "dot", 0], arrowc: ["Arrow", "arrowc", 0], eraser: ["Eraser", "eraser", 0],
    trend: ["Trend line", "trend", 2], ray: ["Ray", "ray", 2], ext: ["Extended line", "ext", 2], info: ["Info line", "info", 2], arrow: ["Arrow line", "arrow", 2],
    hline: ["Horizontal line", "hline", 1], hray: ["Horizontal ray", "hray", 1], vline: ["Vertical line", "vline", 1], crossl: ["Cross line", "crossl", 1],
    chan: ["Parallel channel", "chan", 3], reg: ["Regression trend", "reg", 2],
    fork: ["Pitchfork", "fork", 3], schiff: ["Schiff pitchfork", "schiff", 3],
    fib: ["Fib retracement", "fib", 2], fibx: ["Trend-based Fib extension", "fibx", 3], ftz: ["Fib time zone", "ftz", 2], ffan: ["Fib speed fan", "ffan", 2], gbox: ["Gann box", "gbox", 2],
    rect: ["Rectangle", "rect", 2], ell: ["Ellipse", "ell", 2], circ: ["Circle", "circ", 2],
    rtop: ["Rounding top", "rtop", 3], rbot: ["Rounding bottom", "rbot", 3], resz: ["Resistance area", "resz", 2], supz: ["Support area", "supz", 2], tri: ["Triangle", "tri", 3], path: ["Path", "path", -1],
    text: ["Text", "text", 1], note: ["Note", "note", 1], plabel: ["Price label", "plabel", 1], flag: ["Flag", "flag", 1], callout: ["Callout", "callout", 2], sticker: ["Smile sticker", "sticker", 1],
    xabcd: ["XABCD pattern", "xabcd", 5], abcd: ["ABCD pattern", "abcd", 4], hs: ["Head and shoulders", "hs", 7], ell5: ["Elliott impulse wave", "ell5", 6],
    longp: ["Long position", "longp", 2], shortp: ["Short position", "shortp", 2], prange: ["Price range", "prange", 2], drange: ["Date range", "drange", 2],
    dprange: ["Date and price range", "dprange", 2], measure: ["Measure (Shift+click)", "measure", 2],
    brush: ["Brush", "brush", 0], hl: ["Highlighter", "hl", 0], zoomt: ["Zoom in on an area", "zoomt", 2]
  };
  var GROUPS = [
    ["cur", "Cursors", ["cross", "dot", "arrowc", "eraser"]],
    ["lines", "Lines", ["trend", "ray", "ext", "info", "arrow", "hline", "hray", "vline", "crossl"]],
    ["chan", "Channels", ["chan", "reg"]],
    ["fork", "Pitchforks", ["fork", "schiff"]],
    ["fib", "Fibonacci and Gann", ["fib", "fibx", "ftz", "ffan", "gbox"]],
    ["geo", "Shapes", ["rect", "ell", "circ", "tri", "path", "rtop", "rbot", "resz", "supz"]],
    ["ann", "Text and notes", ["text", "note", "plabel", "callout", "flag", "sticker"]],
    ["pat", "Patterns", ["xabcd", "abcd", "hs", "ell5"]],
    ["pos", "Positions and measure", ["longp", "shortp", "prange", "drange", "dprange", "measure"]],
    ["br", "Brushes", ["brush", "hl"]],
    ["zm", "Zoom", ["zoomt"]]
  ];
  var DEF_FAVS = ["longp", "shortp", "prange", "drange", "fib", "measure", "cross", "chan", "rect", "vline", "hline", "trend", "brush", "text"];
  var LABELS = { xabcd: ["X", "A", "B", "C", "D"], abcd: ["A", "B", "C", "D"], hs: ["", "LS", "", "H", "", "RS", ""], ell5: ["0", "1", "2", "3", "4", "5"] };

  /* ------------------------------------------------------------------ state */
  var HOST = null, HOME = "cross", FAVK = "jh-dk-favs";      // jh-chart-pro-draw.js, once it has taken over, and the tool the pointer goes back to
  var S = {
    tool: "cross", lastIn: {}, magnet: 0, stay: false, lock: false, hide: false,
    drawings: [], key: "", sel: null, pending: null, hover: null, undo: [], redo: [], drag: null, measureTmp: null
  };
  function ls(k, v) {
    try { if (v === undefined) return root.localStorage.getItem(k); if (v === null) root.localStorage.removeItem(k); else root.localStorage.setItem(k, v); } catch (e) {}
    return null;
  }
  function favs() { try { var a = JSON.parse(ls(FAVK) || "null"); if (Array.isArray(a)) return a.filter(function (t) { return TOOLS[t]; }); } catch (e) {} return DEF_FAVS.slice(); }
  function setFavs(a) { ls(FAVK, JSON.stringify(a)); renderBottom(); renderFly(); }
  (function () { try { var p = JSON.parse(ls("jh-dk-prefs") || "{}"); S.magnet = p.magnet || 0; S.stay = !!p.stay; S.lock = !!p.lock; S.hide = !!p.hide; S.lastIn = p.lastIn || {}; } catch (e) {} })();
  function savePrefs() { ls("jh-dk-prefs", JSON.stringify({ magnet: S.magnet, stay: S.stay, lock: S.lock, hide: S.hide, lastIn: S.lastIn })); }

  /* ------------------------------------------------------------------ the chart (chart-pro's active pane) */
  /* chart-pro declares "const State" and "class ChartSync / NativeChart": global names, not window properties */
  /* global State, ChartSync, NativeChart */
  function ST() { try { return typeof State !== "undefined" ? State : root.State; } catch (e) { return root.State; } }
  function CS() { try { return typeof ChartSync !== "undefined" ? ChartSync : null; } catch (e) { return null; } }
  function paneIdx() { try { return ST().activeChartPane || 0; } catch (e) { return 0; } }
  function handle() {
    try {
      var st = ST(), p = paneIdx(), H = (st._charts || {})[p], cs = CS(), c = cs && cs.charts && cs.charts.get(p);
      var sym = String(st.activeTicker || (H && H.ticker) || "");
      if (H && H.chart && H.series && (!c || c === H.chart)) return { chart: H.chart, series: H.series, p: p, sym: sym };
      if (c && c.__jhMain) return { chart: c, series: c.__jhMain, p: p, sym: sym };
      if (st.nativeChart && st.nativeChart.__jhMain) return { chart: st.nativeChart, series: st.nativeChart.__jhMain, p: p, sym: sym };
      if (H && H.chart && H.series) return { chart: H.chart, series: H.series, p: p, sym: sym };
    } catch (e) {}
    return null;
  }
  /* charts the second chart draws itself (macro series, change views) are made by NativeChart.createChart: remember the
     first series each one gets, so drawings work there too */
  function patchNative() {
    try {
      if (typeof NativeChart === "undefined" || !NativeChart.createChart || NativeChart.createChart.__jhdk) return false;
      var orig = NativeChart.createChart;
      var wrapped = function () {
        var ch = orig.apply(this, arguments);
        try {
          ["addCandlestickSeries", "addBarSeries", "addLineSeries", "addAreaSeries", "addBaselineSeries", "addHistogramSeries"].forEach(function (m) {
            var f = ch[m]; if (typeof f !== "function") return;
            ch[m] = function () { var s = f.apply(ch, arguments); if (!ch.__jhMain) ch.__jhMain = s; return s; };
          });
        } catch (e) {}
        return ch;
      };
      wrapped.__jhdk = 1;
      NativeChart.createChart = wrapped;
      return true;
    } catch (e) { return false; }
  }
  /* a time in any lightweight-charts form -> seconds */
  function toNum(t) {
    if (t == null) return NaN;
    if (typeof t === "number") return t;
    if (typeof t === "string") { var d = Date.parse(t.length <= 10 ? t + "T00:00:00Z" : t); return isNaN(d) ? NaN : d / 1000; }
    if (typeof t === "object" && t.year) return Date.UTC(t.year, (t.month || 1) - 1, t.day || 1) / 1000;
    return NaN;
  }
  var TIMES = { sig: "", n: 0, arr: [], step: 86400, bars: [] };
  function times(H) {
    var data = [];
    try { data = H.series.data() || []; } catch (e) {}
    var sig = data.length ? data.length + "|" + toNum(data[0].time) + "|" + toNum(data[data.length - 1].time) : "0";
    if (TIMES.sig === sig) { TIMES.bars = data; return TIMES; }
    var arr = new Array(data.length);
    for (var i = 0; i < data.length; i++) arr[i] = toNum(data[i].time);
    var gaps = [];
    for (var j = Math.max(1, arr.length - 40); j < arr.length; j++) gaps.push(arr[j] - arr[j - 1]);
    gaps.sort(function (a, b) { return a - b; });
    TIMES = { sig: sig, n: data.length, arr: arr, step: gaps.length ? gaps[gaps.length >> 1] || 86400 : 86400, bars: data };
    return TIMES;
  }
  /* time -> fractional bar index (logical); past the ends it carries on at the usual bar spacing */
  function logicalAt(T, t) {
    var a = T.arr, n = a.length;
    if (!n) return NaN;
    if (t <= a[0]) return (t - a[0]) / T.step;
    if (t >= a[n - 1]) return n - 1 + (t - a[n - 1]) / T.step;
    var lo = 0, hi = n - 1;
    while (hi - lo > 1) { var m = (lo + hi) >> 1; if (a[m] <= t) lo = m; else hi = m; }
    var span = a[hi] - a[lo];
    return lo + (span > 0 ? (t - a[lo]) / span : 0);
  }
  /* fractional bar index -> time */
  function timeAt(T, L) {
    var a = T.arr, n = a.length;
    if (!n || L == null || isNaN(L)) return NaN;
    if (L <= 0) return a[0] + L * T.step;
    if (L >= n - 1) return a[n - 1] + (L - (n - 1)) * T.step;
    var i = Math.floor(L), f = L - i;
    return a[i] + f * (a[i + 1] - a[i]);
  }
  function geom(H) {
    var ts = H.chart.timeScale(), el = H.chart.chartElement(), T = times(H);
    var W = 0, Hh = 0;
    try { W = ts.width(); } catch (e) {}
    var left = 0;
    try { var lp = H.chart.priceScale("left"); if (lp && lp.width) left = lp.width(); } catch (e) {}
    try { Hh = el.clientHeight - ts.height(); } catch (e) { Hh = el.clientHeight - 28; }
    return {
      T: T, W: W, H: Hh, left: left,
      // the chart answers for whole bars only (0 for anything between two), so a point between two bars is worked out from both
      x: function (t) {
        var L = logicalAt(T, t); if (!isFinite(L)) return NaN;
        var f = Math.floor(L), a = ts.logicalToCoordinate(f), b = L > f ? ts.logicalToCoordinate(f + 1) : a;
        return a == null || b == null ? NaN : a + (b - a) * (L - f) + left;
      },
      y: function (p) { var y = H.series.priceToCoordinate(p); return y == null ? NaN : y; },
      t: function (x) { var L = ts.coordinateToLogical(x - left); return timeAt(T, L); },
      p: function (y) { var v = H.series.coordinateToPrice(y); return v == null ? NaN : v; },
      L: function (x) { return ts.coordinateToLogical(x - left); }
    };
  }

  /* ------------------------------------------------------------------ storage per symbol */
  function keyFor(sym) { return "jh-dk-v1:" + String(sym || "").toUpperCase(); }
  function loadFor(sym) {
    if (HOST) return HOST.load(sym);
    var k = keyFor(sym);
    if (k === S.key) return;
    S.key = k; S.sel = null; S.pending = null; S.undo = []; S.redo = [];
    try { S.drawings = JSON.parse(ls(k) || "[]") || []; } catch (e) { S.drawings = []; }
  }
  function save() { if (HOST) return HOST.persist(); if (S.key) { if (S.drawings.length) ls(S.key, JSON.stringify(S.drawings)); else ls(S.key, null); } }
  function snapshot() { S.undo.push(JSON.stringify(S.drawings)); if (S.undo.length > 80) S.undo.shift(); S.redo = []; }
  function undo() { if (!S.undo.length) return toast("Nothing to undo"); S.redo.push(JSON.stringify(S.drawings)); S.drawings = JSON.parse(S.undo.pop()); S.sel = null; save(); render(); }
  function redo() { if (!S.redo.length) return toast("Nothing to redo"); S.undo.push(JSON.stringify(S.drawings)); S.drawings = JSON.parse(S.redo.pop()); S.sel = null; save(); render(); }
  function clearAll() {
    if (!S.drawings.length) return toast("No drawings on this symbol");
    if (S.lock) return toast("Drawings are locked");
    snapshot(); S.drawings = []; S.sel = null; save(); render(); toast("Removed every drawing on this symbol (Ctrl+Z brings them back)");
  }

  /* ------------------------------------------------------------------ helpers */
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function fmtP(p) {
    if (p == null || isNaN(p)) return "";
    var a = Math.abs(p), d = a >= 1000 ? 2 : a >= 10 ? 2 : a >= 1 ? 3 : a >= 0.01 ? 4 : 6;
    return p.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
  }
  function fmtPct(v) { return (v >= 0 ? "+" : "") + v.toFixed(2) + "%"; }
  function fmtDate(t) { if (isNaN(t)) return ""; var d = new Date(t * 1000); return d.toISOString().slice(0, 10); }
  function days(t0, t1) { return Math.round(Math.abs(t1 - t0) / 86400); }
  var toastT = null;
  function toast(msg) {
    var el = doc.getElementById("jhdk-toast");
    if (!el) { el = doc.createElement("div"); el.id = "jhdk-toast"; doc.body.appendChild(el); }
    el.textContent = msg; el.style.display = "block";
    clearTimeout(toastT); toastT = setTimeout(function () { el.style.display = "none"; }, 2600);
    return false;
  }
  /* the line from a to b carried to the edges of the box (for rays and extended lines) */
  function extendTo(a, b, W, Hh, both) {
    var dx = b.x - a.x, dy = b.y - a.y;
    if (!dx && !dy) return [a, b];
    var ts = [];
    function add(t) { if (isFinite(t)) ts.push(t); }
    if (dx) { add((0 - a.x) / dx); add((W - a.x) / dx); }
    if (dy) { add((0 - a.y) / dy); add((Hh - a.y) / dy); }
    var lo = both ? Math.min(0, Math.min.apply(null, ts.filter(function (t) { return t <= 0; }).concat([0]))) : 0;
    var hiList = ts.filter(function (t) { return t >= 1; });
    var hi = hiList.length ? Math.min.apply(null, hiList) : 1;
    if (both) { var loList = ts.filter(function (t) { return t <= 0; }); lo = loList.length ? Math.max.apply(null, loList) : 0; }
    return [{ x: a.x + dx * lo, y: a.y + dy * lo }, { x: a.x + dx * hi, y: a.y + dy * hi }];
  }
  function ln(a, b, c, w, dash, extra) {
    return '<line x1="' + a.x.toFixed(1) + '" y1="' + a.y.toFixed(1) + '" x2="' + b.x.toFixed(1) + '" y2="' + b.y.toFixed(1) + '" stroke="' + c + '" stroke-width="' + (w || 1.6) + '"' + (dash ? ' stroke-dasharray="' + dash + '"' : "") + (extra || "") + "/>";
  }
  function tx(x, y, s, c, anchor, size, bg) {
    var t = '<text x="' + x.toFixed(1) + '" y="' + y.toFixed(1) + '" fill="' + (c || "#e6e6e6") + '" font-size="' + (size || 11) + '" font-family="IBM Plex Mono,ui-monospace,monospace" text-anchor="' + (anchor || "start") + '" dominant-baseline="middle">' + esc(s) + "</text>";
    if (!bg) return t;
    var w = String(s).length * (size || 11) * 0.62 + 8, h = (size || 11) + 6, x0 = anchor === "end" ? x - w + 4 : anchor === "middle" ? x - w / 2 : x - 4;
    return '<rect x="' + x0.toFixed(1) + '" y="' + (y - h / 2).toFixed(1) + '" width="' + w.toFixed(1) + '" height="' + h + '" rx="3" fill="' + bg + '"/>' + t;
  }
  function poly(pts, c, w, fill, close) {
    return '<path d="' + pts.map(function (p, i) { return (i ? "L" : "M") + p.x.toFixed(1) + " " + p.y.toFixed(1); }).join(" ") + (close ? " Z" : "") + '" stroke="' + c + '" stroke-width="' + (w || 1.6) + '" fill="' + (fill || "none") + '"/>';
  }

  /* ------------------------------------------------------------------ painting one drawing; returns svg markup */
  function paint(d, g, H, preview) {
    var P = d.pts.map(function (q) { return { x: g.x(q.t), y: g.y(q.p), t: q.t, p: q.p }; });
    if (P.some(function (q) { return !isFinite(q.x) || !isFinite(q.y); })) return "";
    var c = d.color || LINE, W = g.W + g.left, Hh = g.H, s = "", a = P[0], b = P[1];
    switch (d.k) {
      case "trend": s = ln(a, b, c); break;
      case "arrow": s = ln(a, b, c, 1.8, "", ' marker-end="url(#jhdk-ah)"'); break;
      case "ray": var r = extendTo(a, b, W, Hh, false); s = ln(r[0], r[1], c); break;
      case "ext": var e2 = extendTo(a, b, W, Hh, true); s = ln(e2[0], e2[1], c); break;
      case "info":
        s = ln(a, b, c);
        var dp = b.p - a.p, pc = a.p ? dp / a.p * 100 : 0, nb = Math.round(g.L(b.x) - g.L(a.x));
        s += tx((a.x + b.x) / 2, Math.min(a.y, b.y) - 14, fmtP(dp) + " (" + fmtPct(pc) + ") · " + nb + " bars · " + days(a.t, b.t) + " days", "#fff", "middle", 11, "rgba(0,0,0,.85)");
        break;
      case "hline": s = ln({ x: 0, y: a.y }, { x: W, y: a.y }, c) + tx(W - 4, a.y - 9, fmtP(a.p), c, "end", 10); break;
      case "hray": s = ln(a, { x: W, y: a.y }, c) + tx(W - 4, a.y - 9, fmtP(a.p), c, "end", 10); break;
      case "vline": s = ln({ x: a.x, y: 0 }, { x: a.x, y: Hh }, c) + tx(a.x + 4, Hh - 10, fmtDate(a.t), c, "start", 10); break;
      case "crossl": s = ln({ x: 0, y: a.y }, { x: W, y: a.y }, c) + ln({ x: a.x, y: 0 }, { x: a.x, y: Hh }, c); break;
      case "chan":
        if (P.length < 3) { s = ln(a, b, c); break; }
        var off = P[2].y - (a.y + (b.y - a.y) * ((P[2].x - a.x) / ((b.x - a.x) || 1)));
        var a2 = { x: a.x, y: a.y + off }, b2 = { x: b.x, y: b.y + off };
        s = poly([a, b, b2, a2], "none", 0, "rgba(41,98,255,.12)", true) + ln(a, b, c) + ln(a2, b2, c) + ln({ x: a.x, y: a.y + off / 2 }, { x: b.x, y: b.y + off / 2 }, c, 1, "4 4");
        break;
      case "reg": s = paintReg(d, g, H, P, c); break;
      case "fork": case "schiff":
        if (P.length < 3) { s = ln(a, b, c); break; }
        var o = d.k === "schiff" ? { x: a.x, y: (a.y + b.y) / 2 } : a;
        var m = { x: (b.x + P[2].x) / 2, y: (b.y + P[2].y) / 2 };
        var med = extendTo(o, m, W, Hh, false);
        var dx = m.x - o.x, dy = m.y - o.y;
        var r1 = extendTo(b, { x: b.x + dx, y: b.y + dy }, W, Hh, false), r2 = extendTo(P[2], { x: P[2].x + dx, y: P[2].y + dy }, W, Hh, false);
        s = poly([b, r1[1], r2[1], P[2]], "none", 0, "rgba(41,98,255,.08)", true) + ln(med[0], med[1], AMB) + ln(r1[0], r1[1], c) + ln(r2[0], r2[1], c) + ln(b, P[2], c, 1, "3 3") + (d.k === "schiff" ? ln(a, o, c, 1, "3 3") : "");
        break;
      case "fib":
        var x0 = Math.min(a.x, b.x), x1 = W;
        FIBS.forEach(function (lv, i) {
          var p = b.p + (a.p - b.p) * lv, y = g.y(p);
          if (!isFinite(y)) return;
          if (i < FIBS.length - 1) { var y2 = g.y(b.p + (a.p - b.p) * FIBS[i + 1]); if (isFinite(y2)) s += '<rect x="' + x0.toFixed(1) + '" y="' + Math.min(y, y2).toFixed(1) + '" width="' + Math.max(0, x1 - x0).toFixed(1) + '" height="' + Math.abs(y2 - y).toFixed(1) + '" fill="' + FIB_COL[i] + '" opacity=".07"/>'; }
          s += ln({ x: x0, y: y }, { x: x1, y: y }, FIB_COL[i], 1.1) + tx(x0 + 4, y - 7, lv + " (" + fmtP(p) + ")", FIB_COL[i], "start", 10);
        });
        s += ln(a, b, MUT, 1, "4 4");
        break;
      case "fibx":
        if (P.length < 3) { s = ln(a, b, c); break; }
        var move = b.p - a.p, x2 = P[2].x;
        s = ln(a, b, MUT, 1, "4 4") + ln(b, P[2], MUT, 1, "4 4");
        EXT.forEach(function (lv, i) {
          var p = P[2].p + move * lv, y = g.y(p);
          if (isFinite(y)) s += ln({ x: x2, y: y }, { x: W, y: y }, FIB_COL[(i + 2) % FIB_COL.length], 1.1) + tx(x2 + 4, y - 7, lv + " (" + fmtP(p) + ")", FIB_COL[(i + 2) % FIB_COL.length], "start", 10);
        });
        break;
      case "ftz":
        var unit = g.L(b.x) - g.L(a.x), L0 = g.L(a.x);
        FTZ.forEach(function (k, i) {
          var x = H.chart.timeScale().logicalToCoordinate(L0 + unit * k);
          if (x == null) return; x += g.left;
          s += ln({ x: x, y: 0 }, { x: x, y: Hh }, FIB_COL[i % FIB_COL.length], 1) + tx(x + 3, 12, String(k), FIB_COL[i % FIB_COL.length], "start", 10);
        });
        break;
      case "ffan":
        [0.236, 0.382, 0.5, 0.618, 0.786, 1].forEach(function (lv, i) {
          var t = { x: b.x, y: a.y + (b.y - a.y) * lv }, e3 = extendTo(a, t, W, Hh, false);
          s += ln(e3[0], e3[1], FIB_COL[i + 1], 1.1) + tx(b.x + 4, t.y, String(lv), FIB_COL[i + 1], "start", 10);
        });
        break;
      case "gbox":
        var gx = Math.min(a.x, b.x), gy = Math.min(a.y, b.y), gw = Math.abs(b.x - a.x), gh = Math.abs(b.y - a.y);
        s = '<rect x="' + gx + '" y="' + gy + '" width="' + gw + '" height="' + gh + '" fill="rgba(255,176,0,.06)" stroke="' + AMB + '" stroke-width="1.2"/>';
        [0.25, 0.382, 0.5, 0.618, 0.75].forEach(function (lv) {
          s += ln({ x: gx + gw * lv, y: gy }, { x: gx + gw * lv, y: gy + gh }, AMB, 0.7, "2 3") + ln({ x: gx, y: gy + gh * lv }, { x: gx + gw, y: gy + gh * lv }, AMB, 0.7, "2 3");
        });
        s += ln(a, b, AMB, 1) + ln({ x: a.x, y: b.y }, { x: b.x, y: a.y }, AMB, 1);
        break;
      case "rect": case "zoomt":
        s = '<rect x="' + Math.min(a.x, b.x).toFixed(1) + '" y="' + Math.min(a.y, b.y).toFixed(1) + '" width="' + Math.abs(b.x - a.x).toFixed(1) + '" height="' + Math.abs(b.y - a.y).toFixed(1) + '" fill="' + (d.k === "zoomt" ? "rgba(34,211,238,.12)" : "rgba(41,98,255,.14)") + '" stroke="' + (d.k === "zoomt" ? CYA : c) + '" stroke-width="1.4"' + (d.k === "zoomt" ? ' stroke-dasharray="4 3"' : "") + "/>";
        break;
      case "ell": s = '<ellipse cx="' + ((a.x + b.x) / 2).toFixed(1) + '" cy="' + ((a.y + b.y) / 2).toFixed(1) + '" rx="' + (Math.abs(b.x - a.x) / 2).toFixed(1) + '" ry="' + (Math.abs(b.y - a.y) / 2).toFixed(1) + '" fill="rgba(213,0,249,.10)" stroke="#d500f9" stroke-width="1.4"/>'; break;
      case "circ": var rr = Math.hypot(b.x - a.x, b.y - a.y); s = '<circle cx="' + a.x.toFixed(1) + '" cy="' + a.y.toFixed(1) + '" r="' + rr.toFixed(1) + '" fill="rgba(34,211,238,.08)" stroke="' + CYA + '" stroke-width="1.4"/>'; break;
      case "tri": s = poly(P, "#ff9100", 1.4, P.length === 3 ? "rgba(255,145,0,.12)" : "none", P.length === 3); break;
      case "path": s = poly(P, c, 1.6); break;
      case "rtop": case "rbot": case "resz": case "supz":
        /* Khalid 2026-12-16 18:09 UTC: a half circle to see a top break down, and support / resistance AREAS (jh-chart-arcs.js) */
        s = root.JHArcAreas ? root.JHArcAreas.paint(d.k, P, { w: W, h: Hh, color: d.color || "", bars: g.T.bars, xy: function (t, p) { return { x: g.x(toNum(t)), y: g.y(p) }; } }) : poly(P, c, 1.6);
        break;
      case "xabcd": case "abcd": case "hs": case "ell5":
        s = poly(P, d.k === "ell5" ? CYA : d.k === "hs" ? AMB : "#d500f9", 1.6, "none");
        if (d.k === "xabcd" && P.length >= 3) s = poly(P.slice(0, 3), "none", 0, "rgba(213,0,249,.10)", true) + (P.length >= 5 ? poly(P.slice(2, 5), "none", 0, "rgba(213,0,249,.10)", true) : "") + s;
        if (d.k === "hs" && P.length >= 7) s += ln(P[2], P[4], AMB, 1, "4 3");
        P.forEach(function (q, i) {
          var lab = (LABELS[d.k] || [])[i];
          if (lab) { var up = i > 0 ? q.y < P[i - 1].y : (P[1] ? q.y < P[1].y : true); s += tx(q.x, q.y + (up ? -12 : 12), lab, "#fff", "middle", 11, "rgba(0,0,0,.75)"); }
        });
        if (d.k === "xabcd" && P.length >= 3) s += tx((P[1].x + P[2].x) / 2, (P[1].y + P[2].y) / 2, ratio(P[0], P[1], P[2]), MUT, "middle", 10);
        if ((d.k === "xabcd" && P.length >= 4) || (d.k === "abcd" && P.length >= 3)) { var k0 = d.k === "xabcd" ? 1 : 0; s += tx((P[k0 + 1].x + P[k0 + 2].x) / 2, (P[k0 + 1].y + P[k0 + 2].y) / 2, ratio(P[k0], P[k0 + 1], P[k0 + 2]), MUT, "middle", 10); }
        break;
      case "text": s = tx(a.x, a.y, d.text || "Text", d.color || "#fff", "start", d.size || 14); break;
      case "note": s = tx(a.x + 8, a.y, d.text || "Note", "#000", "start", 11, AMB) + '<circle cx="' + a.x + '" cy="' + a.y + '" r="3" fill="' + AMB + '"/>'; break;
      case "plabel": s = tx(a.x + 8, a.y, fmtP(a.p), "#000", "start", 11, ACC) + '<circle cx="' + a.x + '" cy="' + a.y + '" r="3" fill="' + ACC + '"/>'; break;
      case "flag": s = ln(a, { x: a.x, y: a.y - 26 }, RED, 1.6) + '<path d="M' + a.x + " " + (a.y - 26) + " h14 l-4 5 l4 5 h-14 z" + '" fill="' + RED + '"/>' + (d.text ? tx(a.x + 18, a.y - 21, d.text, RED, "start", 10) : ""); break;
      case "sticker": s = '<circle cx="' + a.x + '" cy="' + a.y + '" r="11" fill="' + AMB + '"/><path d="M' + (a.x - 5) + " " + (a.y + 2) + " q5 6 10 0" + '" stroke="#000" stroke-width="1.6" fill="none"/><circle cx="' + (a.x - 4) + '" cy="' + (a.y - 3) + '" r="1.4" fill="#000"/><circle cx="' + (a.x + 4) + '" cy="' + (a.y - 3) + '" r="1.4" fill="#000"/>'; break;
      case "callout":
        s = ln(a, b, AMB, 1.2) + tx(b.x, b.y, d.text || "Callout", "#000", "start", 11, AMB);
        break;
      case "longp": case "shortp": s = paintPos(d, g, P); break;
      case "prange": case "drange": case "dprange": case "measure": s = paintRange(d, g, P); break;
      case "brush": case "hl":
        s = poly(P, d.k === "hl" ? "rgba(255,234,0,.35)" : (d.color || ACC), d.k === "hl" ? 12 : 2, "none");
        break;
    }
    var sel = !preview && S.sel === d.id;
    var hit = "";
    if (!preview && P.length && TOOLS[d.k] && d.k !== "zoomt") {
      /* a wide invisible stroke so the drawing can be picked with the cursor */
      var hp = (d.k === "hline" || d.k === "hray") ? [{ x: d.k === "hray" ? a.x : 0, y: a.y }, { x: W, y: a.y }] : d.k === "vline" ? [{ x: a.x, y: 0 }, { x: a.x, y: Hh }] : P;
      hit = '<path class="jhdk-hit" data-id="' + d.id + '" d="' + hp.map(function (q, i) { return (i ? "L" : "M") + q.x.toFixed(1) + " " + q.y.toFixed(1); }).join(" ") + (["rect", "tri", "longp", "shortp", "prange", "drange", "dprange", "gbox", "ell", "fib", "resz", "supz"].indexOf(d.k) >= 0 && P.length === 2 ? " L" + P[1].x.toFixed(1) + " " + P[0].y.toFixed(1) + " L" + P[0].x.toFixed(1) + " " + P[1].y.toFixed(1) + " Z" : "") + '" stroke="transparent" stroke-width="12" fill="' + (["rect", "longp", "shortp", "prange", "drange", "dprange", "gbox", "ell", "note", "text", "plabel", "callout", "resz", "supz"].indexOf(d.k) >= 0 ? "rgba(0,0,0,0.001)" : "none") + '"/>';
      if (d.k === "crossl") hit = '<path class="jhdk-hit" data-id="' + d.id + '" d="M0 ' + a.y.toFixed(1) + " L" + W.toFixed(1) + " " + a.y.toFixed(1) + " M" + a.x.toFixed(1) + " 0 L" + a.x.toFixed(1) + " " + Hh.toFixed(1) + '" stroke="transparent" stroke-width="12" fill="none"/>';
      else if (P.length === 1 && d.k !== "hline" && d.k !== "hray" && d.k !== "vline") hit = '<circle class="jhdk-hit" data-id="' + d.id + '" cx="' + a.x.toFixed(1) + '" cy="' + a.y.toFixed(1) + '" r="12" fill="rgba(0,0,0,0.001)"/>';
    }
    var handles = "";
    if (sel && d.k !== "brush" && d.k !== "hl") {
      P.forEach(function (q, i) { handles += '<circle class="jhdk-h" data-id="' + d.id + '" data-i="' + i + '" cx="' + q.x.toFixed(1) + '" cy="' + q.y.toFixed(1) + '" r="5" fill="#000" stroke="' + ACC + '" stroke-width="1.6"/>'; });
      if ((d.k === "longp" || d.k === "shortp") && d.stop != null) { var sy = g.y(d.stop); handles += '<circle class="jhdk-h" data-id="' + d.id + '" data-i="stop" cx="' + ((a.x + b.x) / 2).toFixed(1) + '" cy="' + sy.toFixed(1) + '" r="5" fill="#000" stroke="' + RED + '" stroke-width="1.6"/>'; }
    }
    return '<g data-k="' + d.k + '"' + (preview ? ' opacity=".85"' : "") + ">" + s + hit + handles + "</g>";
  }
  function ratio(a, b, c) { var m1 = Math.abs(b.p - a.p); return m1 ? (Math.abs(c.p - b.p) / m1).toFixed(3) : ""; }
  function paintPos(d, g, P) {
    var a = P[0], b = P[1], up = d.k === "longp";
    var entry = a.p, target = b.p, stop = d.stop != null ? d.stop : entry - (target - entry) / 2;
    var x0 = Math.min(a.x, b.x), x1 = Math.max(a.x, b.x); if (x1 - x0 < 30) x1 = x0 + 120;
    var ye = g.y(entry), yt = g.y(target), ys = g.y(stop);
    if (![ye, yt, ys].every(isFinite)) return "";
    var gain = entry ? (target - entry) / entry * 100 : 0, loss = entry ? (stop - entry) / entry * 100 : 0;
    var rr = Math.abs(stop - entry) > 0 ? Math.abs(target - entry) / Math.abs(stop - entry) : 0;
    var s = '<rect x="' + x0 + '" y="' + Math.min(ye, yt) + '" width="' + (x1 - x0) + '" height="' + Math.abs(yt - ye) + '" fill="rgba(57,255,20,.16)" stroke="rgba(57,255,20,.6)"/>';
    s += '<rect x="' + x0 + '" y="' + Math.min(ye, ys) + '" width="' + (x1 - x0) + '" height="' + Math.abs(ys - ye) + '" fill="rgba(255,23,68,.16)" stroke="rgba(255,23,68,.6)"/>';
    s += ln({ x: x0, y: ye }, { x: x1, y: ye }, "#e6e6e6", 1.2);
    var cx = (x0 + x1) / 2;
    s += tx(cx, yt + (yt < ye ? -11 : 11), "Target " + fmtP(target) + " (" + fmtPct(up ? gain : -gain) + ")", "#000", "middle", 10, ACC);
    s += tx(cx, ys + (ys > ye ? 11 : -11), "Stop " + fmtP(stop) + " (" + fmtPct(up ? loss : -loss) + ")", "#fff", "middle", 10, RED);
    s += tx(cx, ye + (up ? 10 : -10), (up ? "Long" : "Short") + " " + fmtP(entry) + " · risk/reward " + rr.toFixed(2), "#fff", "middle", 10, "rgba(0,0,0,.8)");
    return s;
  }
  function paintRange(d, g, P) {
    var a = P[0], b = P[1], s = "", dp = b.p - a.p, pc = a.p ? dp / a.p * 100 : 0, nb = Math.round(g.L(b.x) - g.L(a.x));
    var good = dp >= 0, col = good ? "rgba(57,255,20," : "rgba(255,23,68,";
    var x0 = Math.min(a.x, b.x), y0 = Math.min(a.y, b.y), w = Math.abs(b.x - a.x), h = Math.abs(b.y - a.y);
    if (d.k === "prange") { s = '<rect x="' + x0 + '" y="' + y0 + '" width="' + Math.max(w, 2) + '" height="' + h + '" fill="' + col + '.12)"/>' + ln({ x: x0, y: a.y }, { x: x0 + w, y: a.y }, MUT, 1) + ln({ x: x0, y: b.y }, { x: x0 + w, y: b.y }, MUT, 1) + ln({ x: x0 + w / 2, y: a.y }, { x: x0 + w / 2, y: b.y }, col + "1)", 1.4); s += tx(x0 + w / 2, b.y + (good ? -12 : 12), fmtP(dp) + " (" + fmtPct(pc) + ")", "#fff", "middle", 11, col + ".85)"); return s; }
    if (d.k === "drange") { s = '<rect x="' + x0 + '" y="' + y0 + '" width="' + w + '" height="' + Math.max(h, 2) + '" fill="rgba(41,98,255,.12)"/>' + ln({ x: a.x, y: y0 }, { x: a.x, y: y0 + h }, MUT, 1) + ln({ x: b.x, y: y0 }, { x: b.x, y: y0 + h }, MUT, 1) + ln({ x: a.x, y: y0 + h / 2 }, { x: b.x, y: y0 + h / 2 }, LINE, 1.4); s += tx(x0 + w / 2, y0 + h + 12, Math.abs(nb) + " bars · " + days(a.t, b.t) + " days", "#fff", "middle", 11, "rgba(41,98,255,.85)"); return s; }
    s = '<rect x="' + x0 + '" y="' + y0 + '" width="' + w + '" height="' + h + '" fill="' + col + '.12)" stroke="' + col + '.5)"/>' + ln(a, b, col + "1)", 1.2, "4 3");
    s += tx(x0 + w / 2, (good ? y0 - 12 : y0 + h + 12), fmtP(dp) + " (" + fmtPct(pc) + ") · " + Math.abs(nb) + " bars · " + days(a.t, b.t) + " days", "#fff", "middle", 11, col + ".85)");
    return s;
  }
  function paintReg(d, g, H, P, c) {
    if (P.length < 2) return "";
    var T = g.T, i0 = Math.max(0, Math.round(logicalAt(T, Math.min(P[0].t, P[1].t)))), i1 = Math.min(T.n - 1, Math.round(logicalAt(T, Math.max(P[0].t, P[1].t))));
    var xs = [], ys = [];
    for (var i = i0; i <= i1; i++) { var b = T.bars[i]; var v = b && (b.close != null ? b.close : b.value); if (v != null) { xs.push(i); ys.push(v); } }
    if (xs.length < 3) return ln(P[0], P[1], c);
    var n = xs.length, mx = xs.reduce(function (s, v) { return s + v; }, 0) / n, my = ys.reduce(function (s, v) { return s + v; }, 0) / n, sxy = 0, sxx = 0;
    for (var k = 0; k < n; k++) { sxy += (xs[k] - mx) * (ys[k] - my); sxx += (xs[k] - mx) * (xs[k] - mx); }
    var slope = sxx ? sxy / sxx : 0, icpt = my - slope * mx, sd = 0;
    for (var j = 0; j < n; j++) { var e = ys[j] - (icpt + slope * xs[j]); sd += e * e; }
    sd = Math.sqrt(sd / n);
    var ts = H.chart.timeScale(), xa = ts.logicalToCoordinate(i0), xb = ts.logicalToCoordinate(i1);
    if (xa == null || xb == null) return "";
    xa += g.left; xb += g.left;
    var s = "";
    [[0, c, 1.6, ""], [2, c, 1, "4 3"], [-2, c, 1, "4 3"]].forEach(function (q) {
      var ya = g.y(icpt + slope * i0 + q[0] * sd), yb = g.y(icpt + slope * i1 + q[0] * sd);
      if (isFinite(ya) && isFinite(yb)) s += ln({ x: xa, y: ya }, { x: xb, y: yb }, q[1], q[2], q[3]);
    });
    var u0 = g.y(icpt + slope * i0 + 2 * sd), u1 = g.y(icpt + slope * i1 + 2 * sd), l0 = g.y(icpt + slope * i0 - 2 * sd), l1 = g.y(icpt + slope * i1 - 2 * sd);
    if ([u0, u1, l0, l1].every(isFinite)) s = poly([{ x: xa, y: u0 }, { x: xb, y: u1 }, { x: xb, y: l1 }, { x: xa, y: l0 }], "none", 0, "rgba(41,98,255,.08)", true) + s;
    return s;
  }

  /* ------------------------------------------------------------------ the layer over the chart */
  var L = { H: null, el: null, svg: null, sig: "", raf: 0 };
  function ensureLayer() {
    var H = handle();
    if (!H) return null;
    var host = null;
    try { host = H.chart.chartElement().parentElement; } catch (e) {}
    if (!host) return null;
    if (L.H && L.H.chart === H.chart && L.svg && L.svg.isConnected) { L.H = H; loadFor(H.sym); return L; }
    if (L.svg && L.svg.parentNode) L.svg.parentNode.removeChild(L.svg);
    if (getComputedStyle(host).position === "static") host.style.position = "relative";
    var svg = doc.createElementNS(NS, "svg");
    svg.setAttribute("class", "jhdk-svg");
    svg.innerHTML = "";
    host.appendChild(svg);
    L.H = H; L.el = host; L.svg = svg; L.sig = "";
    loadFor(H.sym);
    svg.addEventListener("pointerdown", onDown);
    svg.addEventListener("pointermove", onMove);
    svg.addEventListener("pointerup", onUp);
    svg.addEventListener("dblclick", onDbl);
    svg.addEventListener("contextmenu", function (e) { if (S.pending) { e.preventDefault(); finishPending(true); } });
    try { H.chart.timeScale().subscribeVisibleLogicalRangeChange(function () { L.sig = ""; }); } catch (e) {}
    applyMode();
    return L;
  }
  function drawing() { return TOOLS[S.tool] && TOOLS[S.tool][2] !== 0 || S.tool === "brush" || S.tool === "hl" || S.tool === "eraser"; }
  function applyMode() {
    if (!L.svg) return;
    if (HOST) return HOST.mode(L);
    var on = S.tool !== "cross" && S.tool !== "dot" && S.tool !== "arrowc";
    L.svg.classList.toggle("on", on && S.tool !== "eraser");
    L.svg.classList.toggle("erase", S.tool === "eraser");
    L.svg.style.cursor = on ? (S.tool === "eraser" ? "not-allowed" : "crosshair") : "";
  }
  function render() {
    var lay = ensureLayer();
    if (!lay) return;
    var H = lay.H, g = geom(H);
    if (HOST) { HOST.render(lay, g); lay.sig = sigOf(H, g); return; }
    var w = lay.el.clientWidth, h = lay.el.clientHeight;
    lay.svg.setAttribute("width", w); lay.svg.setAttribute("height", h);
    lay.svg.setAttribute("viewBox", "0 0 " + w + " " + h);
    var out = '<defs><marker id="jhdk-ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0L10 5L0 10z" fill="' + LINE + '"/></marker>' +
      '<clipPath id="jhdk-clip"><rect x="' + g.left + '" y="0" width="' + Math.max(0, g.W) + '" height="' + Math.max(0, g.H) + '"/></clipPath></defs><g clip-path="url(#jhdk-clip)">';
    out += '<rect class="jhdk-catch" x="' + g.left + '" y="0" width="' + Math.max(0, g.W) + '" height="' + Math.max(0, g.H) + '" fill="rgba(0,0,0,0.001)"/>';
    if (!S.hide) S.drawings.forEach(function (d) { out += paint(d, g, H, false); });
    if (S.pending) out += paint(S.pending, g, H, true);
    if (S.measureTmp) out += paint(S.measureTmp, g, H, true);
    if (S.hover && S.tool !== "cross") {
      out += ln({ x: g.left, y: S.hover.y }, { x: g.left + g.W, y: S.hover.y }, "rgba(255,255,255,.35)", 1, "3 3") + ln({ x: S.hover.x, y: 0 }, { x: S.hover.x, y: g.H }, "rgba(255,255,255,.35)", 1, "3 3");
      out += tx(g.left + g.W - 2, S.hover.y, fmtP(g.p(S.hover.y)), "#000", "end", 10, "#e6e6e6");
    }
    lay.svg.innerHTML = out + "</g>";
    lay.sig = sigOf(H, g);
  }
  function sigOf(H, g) {
    var r = null;
    try { r = H.chart.timeScale().getVisibleLogicalRange(); } catch (e) {}
    var y = g.y(TIMES.bars.length ? (TIMES.bars[TIMES.bars.length - 1].close || TIMES.bars[TIMES.bars.length - 1].value || 1) : 1);
    return [r && r.from.toFixed(3), r && r.to.toFixed(3), g.W, g.H, y && y.toFixed(2), S.drawings.length, S.hide].join("|");
  }
  function tick() {
    try {
      var H = handle();
      if (H) {
        if (!L.H || L.H.chart !== H.chart || !L.svg || !L.svg.isConnected || keyFor(H.sym) !== S.key) { render(); }
        else { var g = geom(H); if (sigOf(H, g) !== L.sig) render(); }
      }
    } catch (e) {}
    L.raf = setTimeout(tick, S.pending || S.drag ? 60 : 120);
  }

  /* ------------------------------------------------------------------ mouse */
  function local(e) { var r = L.svg.getBoundingClientRect(); return { x: e.clientX - r.left, y: e.clientY - r.top }; }
  function snap(pt, g) {
    if (!S.magnet) return pt;
    var Lg = Math.round(g.L(pt.x)), b = TIMES.bars[Lg];
    if (!b) return pt;
    var x = L.H.chart.timeScale().logicalToCoordinate(Lg);
    var cands = [b.open, b.high, b.low, b.close, b.value].filter(function (v) { return v != null; });
    var best = null, bd = 1e9;
    cands.forEach(function (v) { var y = g.y(v); var dd = Math.abs(y - pt.y); if (dd < bd) { bd = dd; best = y; } });
    if (best == null || (S.magnet === 1 && bd > 14)) return pt;
    return { x: x == null ? pt.x : x + g.left, y: best };
  }
  function ptAt(xy, g) { return { t: g.t(xy.x), p: g.p(xy.y) }; }
  var seq = 0;
  function newId() { return "d" + Date.now().toString(36) + (seq++).toString(36); }
  function onDown(e) {
    if (!L.H) return;
    if (HOST) return HOST.down(e, local(e), geom(L.H));
    var g = geom(L.H), xy = local(e), t = e.target;
    if (e.button === 2) return;
    /* the cursor tools pick and move drawings */
    if (!drawing() || S.tool === "eraser") {
      var id = t && t.getAttribute && t.getAttribute("data-id");
      if (S.tool === "eraser") { if (id && !S.lock) { snapshot(); S.drawings = S.drawings.filter(function (d) { return d.id !== id; }); save(); render(); } return; }
      if (id) {
        e.preventDefault(); e.stopPropagation();
        S.sel = id; renderProps();
        if (!S.lock) { var d = byId(id); S.drag = { id: id, i: t.getAttribute("data-i"), start: xy, orig: JSON.stringify(d), moved: false }; L.svg.setPointerCapture && L.svg.setPointerCapture(e.pointerId); L.svg.classList.add("on"); }
        render();
        return;
      }
      if (S.sel) { S.sel = null; renderProps(); render(); }
      return;
    }
    e.preventDefault(); e.stopPropagation();
    var k = S.tool, need = TOOLS[k][2];
    var pt = ptAt(snap(xy, g), g);
    if (k === "brush" || k === "hl") { S.pending = { id: newId(), k: k, pts: [pt] }; S.drag = { brush: true }; L.svg.setPointerCapture && L.svg.setPointerCapture(e.pointerId); return; }
    if (!S.pending) {
      S.pending = { id: newId(), k: k, pts: [pt, pt] };
      if (k === "longp" || k === "shortp") S.pending.stop = null;
      if (need === 1) { S.pending.pts = [pt]; finishPending(); }
      else render();
      return;
    }
    S.pending.pts[S.pending.pts.length - 1] = pt;
    if (need === -1) { S.pending.pts.push(pt); render(); return; }
    if (S.pending.pts.length >= need) { finishPending(); return; }
    S.pending.pts.push(pt); render();
  }
  function onMove(e) {
    if (!L.H) return;
    if (HOST) return HOST.move(e, local(e), geom(L.H));
    var g = geom(L.H), xy = local(e);
    if (S.drag && S.drag.brush && S.pending) { S.pending.pts.push(ptAt(xy, g)); render(); return; }
    if (S.drag && S.drag.id) {
      var d = byId(S.drag.id); if (!d) return;
      var o = JSON.parse(S.drag.orig);
      if (!S.drag.moved && Math.hypot(xy.x - S.drag.start.x, xy.y - S.drag.start.y) < 3) return;
      if (!S.drag.moved) { S.drag.moved = true; snapshot(); S.undo[S.undo.length - 1] = S.drag.orig ? JSON.stringify(S.drawings.map(function (x) { return x.id === d.id ? o : x; })) : S.undo[S.undo.length - 1]; }
      if (S.drag.i === "stop") { d.stop = g.p(xy.y); }
      else if (S.drag.i != null) { d.pts[+S.drag.i] = ptAt(snap(xy, g), g); }
      else {
        var dx = xy.x - S.drag.start.x, dy = xy.y - S.drag.start.y;
        d.pts = o.pts.map(function (q) { return { t: g.t(g.x(q.t) + dx), p: g.p(g.y(q.p) + dy) }; });
        if (o.stop != null) d.stop = g.p(g.y(o.stop) + dy);
      }
      render(); return;
    }
    S.hover = drawing() ? snap(xy, g) : null;
    if (S.pending && TOOLS[S.pending.k][2] !== 0) { S.pending.pts[S.pending.pts.length - 1] = ptAt(snap(xy, g), g); }
    if (S.pending || S.hover) render();
  }
  function onUp(e) {
    if (HOST) return HOST.up(e);
    if (S.drag && S.drag.brush) { S.drag = null; if (S.pending && S.pending.pts.length > 1) { var pts = S.pending.pts; S.pending.pts = pts.filter(function (q, i) { return i % 2 === 0 || i === pts.length - 1; }); finishPending(); } else { S.pending = null; render(); } return; }
    if (S.drag && S.drag.id) { var moved = S.drag.moved; S.drag = null; applyMode(); if (moved) save(); render(); }
  }
  function onDbl(e) {
    if (HOST) return;
    if (S.pending && TOOLS[S.pending.k][2] === -1) { e.preventDefault(); S.pending.pts.pop(); finishPending(); return; }
    var id = e.target && e.target.getAttribute && e.target.getAttribute("data-id"), d = id && byId(id);
    if (d && /^(text|note|callout|flag)$/.test(d.k)) editText(d);
  }
  function byId(id) { for (var i = 0; i < S.drawings.length; i++) if (S.drawings[i].id === id) return S.drawings[i]; return null; }
  function finishPending(cancelLast) {
    var d = S.pending; S.pending = null; S.hover = null;
    if (!d) return render();
    if (cancelLast && TOOLS[d.k][2] === -1) d.pts.pop();
    var need = TOOLS[d.k][2];
    if ((need > 0 && d.pts.length < Math.min(need, 2)) || (need === -1 && d.pts.length < 2)) return render();
    if (d.k === "zoomt") {
      var g = geom(L.H), x0 = g.L(g.x(d.pts[0].t)), x1 = g.L(g.x(d.pts[1].t));
      if (isFinite(x0) && isFinite(x1) && Math.abs(x1 - x0) >= 2) L.H.chart.timeScale().setVisibleLogicalRange({ from: Math.min(x0, x1), to: Math.max(x0, x1) });
      if (!S.stay) setTool("cross");
      return render();
    }
    if (d.k === "measure") { S.measureTmp = d; if (!S.stay) setTool("cross"); return render(); }
    if (d.k === "longp" || d.k === "shortp") { var e0 = d.pts[0].p, t0 = d.pts[1].p; if (d.k === "shortp" && t0 > e0) d.pts[1].p = e0 - (t0 - e0); if (d.k === "longp" && t0 < e0) d.pts[1].p = e0 + (e0 - t0); d.stop = d.pts[0].p - (d.pts[1].p - d.pts[0].p) / 2; }
    snapshot();
    S.drawings.push(d); S.sel = d.id; save();
    if (/^(text|note|callout|flag)$/.test(d.k)) editText(d);
    if (!S.stay) setTool("cross"); else render();
    renderProps();
  }
  function editText(d) {
    var v = root.prompt ? root.prompt("Text for this " + TOOLS[d.k][0].toLowerCase(), d.text || "") : null;
    if (v == null) { render(); return; }
    snapshot(); d.text = String(v).slice(0, 200); save(); render();
  }

  /* ------------------------------------------------------------------ the selected drawing's small bar (colour, delete) */
  var COLORS = ["#2962ff", "#39ff14", "#ff1744", "#ffb000", "#22d3ee", "#d500f9", "#ffffff"];
  function renderProps() {
    var bar = doc.getElementById("jhdk-props");
    if (!bar) return;
    var d = S.sel && byId(S.sel);
    if (!d) { bar.style.display = "none"; return; }
    bar.style.display = "flex";
    bar.innerHTML = "<span>" + esc(TOOLS[d.k] ? TOOLS[d.k][0] : d.k) + "</span>" + COLORS.map(function (c) { return '<button type="button" data-col="' + c + '" style="background:' + c + '" title="Colour"></button>'; }).join("") +
      (/^(text|note|callout|flag)$/.test(d.k) ? '<button type="button" data-act="edit" class="w">Edit text</button>' : "") +
      '<button type="button" data-act="del" class="w" title="Delete (Del)">' + I.trash + "</button>";
  }
  function onProps(e) {
    var b = e.target.closest("button"); if (!b) return;
    var d = S.sel && byId(S.sel); if (!d) return;
    if (b.dataset.col) { snapshot(); d.color = b.dataset.col; save(); render(); return; }
    if (b.dataset.act === "edit") editText(d);
    if (b.dataset.act === "del") delSel();
  }
  function delSel() {
    if (!S.sel) return false;
    if (S.lock) return toast("Drawings are locked");
    snapshot(); S.drawings = S.drawings.filter(function (d) { return d.id !== S.sel; }); S.sel = null; save(); render(); renderProps();
    return true;
  }

  /* ------------------------------------------------------------------ tools and toggles */
  function groupOf(t) { for (var i = 0; i < GROUPS.length; i++) if (GROUPS[i][2].indexOf(t) >= 0) return GROUPS[i]; return null; }
  function setTool(t) {
    if (!TOOLS[t]) return false;
    if (S.pending) S.pending = null;
    if (t !== "measure") S.measureTmp = null;
    S.tool = t;
    var gr = groupOf(t); if (gr) { S.lastIn[gr[0]] = t; savePrefs(); }
    applyMode(); renderRail(); renderBottom(); render();
    return true;
  }
  function toggle(what) {
    if (what === "magnet" && HOST) HOST.magnet();
    else if (what === "magnet") { S.magnet = (S.magnet + 1) % 3; toast(["Magnet off", "Magnet: weak (snaps near a price)", "Magnet: strong (snaps to open, high, low or close)"][S.magnet]); }
    if (what === "stay") { S.stay = !S.stay; toast(S.stay ? "Stays in drawing mode after each drawing" : "Goes back to the cursor after each drawing"); }
    if (what === "lock") { S.lock = !S.lock; toast(S.lock ? "Drawings locked" : "Drawings unlocked"); }
    if (what === "hide") { S.hide = !S.hide; toast(S.hide ? "Drawings hidden" : "Drawings shown"); }
    savePrefs(); renderRail(); render();
  }
  function zoom(f) {
    var H = handle(); if (!H) return;
    if (root.jhProZoom && typeof root.jhProZoom.zoom === "function") { root.jhProZoom.zoom(f); return; }
    var ts = H.chart.timeScale(), r = ts.getVisibleLogicalRange(); if (!r) return;
    var w = (r.to - r.from) * f, to = r.to; ts.setVisibleLogicalRange({ from: to - Math.max(8, w), to: to });
  }
  function goToDate(v) {
    var H = handle(); if (!H || !v) return;
    var T = times(H), t = toNum(v), Lg = logicalAt(T, t);
    if (!isFinite(Lg)) return;
    var ts = H.chart.timeScale(), r = ts.getVisibleLogicalRange(), w = r ? r.to - r.from : 120;
    ts.setVisibleLogicalRange({ from: Lg - w / 2, to: Lg + w / 2 });
    toast("Centred on " + v);
  }

  /* ------------------------------------------------------------------ the left bar */
  var css = doc.createElement("style");
  css.id = "jhdk-css";
  css.textContent = [
    ".jhdk-row{display:flex;flex:1;min-height:0;min-width:0}",
    ".jhdk-row>#layout-grid{flex:1;min-width:0}",
    "#jhdk-rail{width:44px;flex:0 0 44px;background:#000;border-right:1px solid #1a1d22;display:flex;flex-direction:column;align-items:center;padding:4px 0;gap:1px;overflow-y:auto;overflow-x:hidden;scrollbar-width:none;z-index:30}",
    "#jhdk-rail::-webkit-scrollbar{display:none}",
    "#jhdk-rail .g{position:relative;display:flex}",
    "#jhdk-rail button{width:36px;height:32px;display:flex;align-items:center;justify-content:center;border:0;border-radius:6px;background:transparent;color:#c9ccd1;cursor:pointer;padding:0}",
    "#jhdk-rail button:hover{background:#15181d;color:#fff}",
    "#jhdk-rail button.on{color:#39ff14;background:rgba(57,255,20,.10)}",
    "#jhdk-rail button.tog.on{color:#000;background:#39ff14}",
    "#jhdk-rail .more{position:absolute;right:0;bottom:3px;width:5px;height:5px;border-right:1.5px solid #555;border-bottom:1.5px solid #555}",
    "#jhdk-rail hr{width:26px;border:0;border-top:1px solid #1f232a;margin:4px 0}",
    "#jhdk-fly{position:fixed;z-index:99990;background:#050607;border:1px solid #23272e;border-radius:8px;box-shadow:0 10px 30px rgba(0,0,0,.7);padding:6px;min-width:240px;display:none;font:12px 'IBM Plex Sans',system-ui,sans-serif;color:#e6e6e6}",
    "#jhdk-fly .h{font:600 10px 'IBM Plex Mono',monospace;letter-spacing:.08em;color:#6b7280;text-transform:uppercase;padding:4px 8px 6px}",
    "#jhdk-fly .it{display:flex;align-items:center;gap:10px;padding:6px 8px;border-radius:6px;cursor:pointer}",
    "#jhdk-fly .it:hover{background:#11151a}#jhdk-fly .it.on{color:#39ff14}",
    "#jhdk-fly .it .nm{flex:1}#jhdk-fly .it .st{opacity:.35;display:flex}#jhdk-fly .it .st.on{opacity:1;color:#ffb000}",
    "#jhdk-bar{display:flex;align-items:center;gap:2px;height:32px;flex:0 0 32px;background:#000;border-top:1px solid #1a1d22;padding:0 64px 0 50px;font:12px 'IBM Plex Mono',monospace;color:#9aa0a6;overflow:hidden}",
    "#jhdk-bar .fv{display:flex;align-items:center;gap:1px;overflow-x:auto;scrollbar-width:none;flex:1;min-width:0}",
    "#jhdk-bar .fv::-webkit-scrollbar{display:none}",
    "#jhdk-bar button{height:26px;min-width:28px;display:flex;align-items:center;justify-content:center;border:0;border-radius:5px;background:transparent;color:#c9ccd1;cursor:pointer;padding:0 4px;font:inherit}",
    "#jhdk-bar button:hover{background:#15181d;color:#fff}#jhdk-bar button.on{color:#39ff14;background:rgba(57,255,20,.10)}",
    "#jhdk-bar .sep{width:1px;height:18px;background:#23272e;margin:0 6px;flex:0 0 1px}",
    "#jhdk-bar input[type=date]{background:#0b0d10;border:1px solid #23272e;border-radius:5px;color:#c9ccd1;height:24px;padding:0 4px;font:11px 'IBM Plex Mono',monospace;color-scheme:dark}",
    "#jhdk-bar .clk{color:#e6e6e6;white-space:nowrap;padding-left:8px}",
    "#jhdk-bar.fix{position:fixed;left:0;right:0;bottom:0;z-index:40;padding-right:200px}",
    ".jhdk-svg{position:absolute;left:0;top:0;z-index:6;pointer-events:none;overflow:visible}",
    ".jhdk-svg .jhdk-catch{pointer-events:none}",
    ".jhdk-svg.on .jhdk-catch{pointer-events:all}",
    ".jhdk-svg .jhdk-hit,.jhdk-svg .jhdk-h{pointer-events:all;cursor:move}",
    ".jhdk-svg.erase .jhdk-hit{cursor:not-allowed}",
    "#jhdk-props{position:fixed;z-index:99989;display:none;align-items:center;gap:4px;background:#050607;border:1px solid #23272e;border-radius:8px;padding:4px 6px;font:11px 'IBM Plex Mono',monospace;color:#c9ccd1;top:150px;left:50%;transform:translateX(-50%)}",
    "#jhdk-props button{width:16px;height:16px;border-radius:50%;border:1px solid #333;cursor:pointer;padding:0}",
    "#jhdk-props button.w{width:auto;height:22px;border-radius:5px;background:#11151a;color:#c9ccd1;padding:0 6px;display:flex;align-items:center}",
    "#jhdk-toast{position:fixed;z-index:99991;left:50%;bottom:48px;transform:translateX(-50%);background:#050607;border:1px solid #39ff14;color:#e6e6e6;padding:6px 12px;border-radius:6px;font:12px 'IBM Plex Sans',system-ui,sans-serif;display:none}",
    "@media (max-width:700px){#jhdk-rail{width:38px;flex-basis:38px}#jhdk-rail button{width:32px;height:30px}#jhdk-bar{padding-left:6px}#jhdk-bar .clk{display:none}}"
  ].join("\n");

  var RAIL_TOGGLES = [["magnet", "Magnet: snaps to open, high, low or close (click to change)"], ["stay", "Stay in drawing mode"], ["lock", "Lock all drawings"], ["hide", "Hide all drawings"]];
  var RAIL_ACTS = [["zin", "Zoom in (+)"], ["zout", "Zoom out (-)"], ["undo", "Undo (Ctrl+Z)"], ["redo", "Redo (Ctrl+Y)"], ["trash", "Delete every drawing on this symbol"]];
  function renderRail() {
    var r = doc.getElementById("jhdk-rail"); if (!r) return;
    var h = "";
    GROUPS.forEach(function (gr) {
      var cur = gr[2].indexOf(S.tool) >= 0 ? S.tool : (S.lastIn[gr[0]] && gr[2].indexOf(S.lastIn[gr[0]]) >= 0 ? S.lastIn[gr[0]] : gr[2][0]);
      var on = gr[2].indexOf(S.tool) >= 0;
      h += '<div class="g"><button type="button" class="' + (on ? "on" : "") + '" data-tool="' + cur + '" data-grp="' + gr[0] + '" title="' + esc(TOOLS[cur][0] + " · " + gr[1] + " (right-click or hold for the list)") + '" aria-label="' + esc(gr[1]) + '">' + I[TOOLS[cur][1]] + (gr[2].length > 1 ? '<span class="more" data-fly="' + gr[0] + '"></span>' : "") + "</button></div>";
      if (gr[0] === "cur" || gr[0] === "br") h += "<hr>";
    });
    h += "<hr>";
    RAIL_TOGGLES.forEach(function (t) {
      var on = t[0] === "magnet" ? S.magnet > 0 : S[t[0]];
      var icon = t[0] === "lock" ? (S.lock ? I.lock : I.unlock) : t[0] === "hide" ? (S.hide ? I.eyeoff : I.eye) : I[t[0]];
      h += '<button type="button" class="tog' + (on ? " on" : "") + '" data-tog="' + t[0] + '" title="' + esc(t[1]) + '" aria-label="' + esc(t[1]) + '">' + icon + "</button>";
    });
    h += "<hr>";
    RAIL_ACTS.forEach(function (t) { h += '<button type="button" data-act="' + t[0] + '" title="' + esc(t[1]) + '" aria-label="' + esc(t[1]) + '">' + I[t[0]] + "</button>"; });
    r.innerHTML = h;
  }
  var flyFor = null;
  function openFly(gid, anchor) {
    var f = doc.getElementById("jhdk-fly"), gr = GROUPS.filter(function (g) { return g[0] === gid; })[0];
    if (!f || !gr) return;
    flyFor = gid;
    var fv = favs();
    f.innerHTML = '<div class="h">' + esc(gr[1]) + "</div>" + gr[2].map(function (t) {
      return '<div class="it' + (S.tool === t ? " on" : "") + '" data-tool="' + t + '">' + I[TOOLS[t][1]] + '<span class="nm">' + esc(TOOLS[t][0]) + '</span><span class="st' + (fv.indexOf(t) >= 0 ? " on" : "") + '" data-star="' + t + '" title="Show on the bottom bar">' + I.star + "</span></div>";
    }).join("");
    var b = anchor.getBoundingClientRect();
    f.style.display = "block";
    if (HOST) HOST.list(f, gr);
    f.style.left = (b.right + 6) + "px";
    f.style.top = Math.max(8, Math.min(b.top, (root.innerHeight || 800) - f.offsetHeight - 8)) + "px";
  }
  function renderFly() { if (flyFor) { var a = doc.querySelector('#jhdk-rail [data-grp="' + flyFor + '"]'); if (a) openFly(flyFor, a); } }
  function closeFly() { var f = doc.getElementById("jhdk-fly"); if (f) f.style.display = "none"; flyFor = null; }
  function onRail(e) {
    var b = e.target.closest("button"); if (!b) return;
    if (e.target.closest("[data-fly]")) { e.stopPropagation(); openFly(e.target.closest("[data-fly]").getAttribute("data-fly"), b); return; }
    if (b.dataset.tool) { closeFly(); setTool(S.tool === b.dataset.tool && b.dataset.tool !== HOME ? HOME : b.dataset.tool); return; }
    if (b.dataset.tog) { toggle(b.dataset.tog); return; }
    var a = b.dataset.act;
    if (a === "zin") zoom(0.8); else if (a === "zout") zoom(1.25); else if (a === "undo") undo(); else if (a === "redo") redo(); else if (a === "trash") clearAll();
  }
  function onFly(e) {
    var st = e.target.closest("[data-star]");
    if (st) { e.stopPropagation(); var t = st.getAttribute("data-star"), fv = favs(), i = fv.indexOf(t); if (i >= 0) fv.splice(i, 1); else fv.push(t); setFavs(fv); return; }
    var it = e.target.closest("[data-tool]");
    if (it) { setTool(it.getAttribute("data-tool")); closeFly(); }
  }

  /* ------------------------------------------------------------------ the bottom bar */
  function clockText() {
    var d = new Date(), off = -d.getTimezoneOffset(), h = Math.floor(Math.abs(off) / 60), m = Math.abs(off) % 60;
    function p2(n) { return (n < 10 ? "0" : "") + n; }
    return p2(d.getHours()) + ":" + p2(d.getMinutes()) + ":" + p2(d.getSeconds()) + " UTC" + (off === 0 ? "" : (off > 0 ? "+" : "-") + h + (m ? ":" + p2(m) : ""));
  }
  function renderBottom() {
    var b = doc.getElementById("jhdk-bar"); if (!b) return;
    var fv = favs();
    var dateV = (b.querySelector("input[type=date]") || {}).value || "";
    b.innerHTML = (HOST ? HOST.lead() : "") + '<span class="fv">' + fv.map(function (t) { return '<button type="button" class="' + (S.tool === t ? "on" : "") + '" data-tool="' + t + '" title="' + esc(TOOLS[t][0]) + '" aria-label="' + esc(TOOLS[t][0]) + '">' + I[TOOLS[t][1]] + "</button>"; }).join("") +
      '<button type="button" data-act="pick" title="Choose the quick tools on this bar">' + I.dots + "</button></span>" +
      '<span class="sep"></span><button type="button" data-act="date" title="Go to a date">' + I.cal + '</button><input type="date" title="Go to a date" value="' + esc(dateV) + '">' +
      '<span class="clk" title="Your computer\'s time and its offset from UTC">' + clockText() + "</span>";
  }
  function onBottom(e) {
    var b = e.target.closest("button"); if (!b) return;
    if (b.dataset.tool) { setTool(S.tool === b.dataset.tool && b.dataset.tool !== HOME ? HOME : b.dataset.tool); return; }
    if (b.dataset.act === "date") { var inp = doc.querySelector("#jhdk-bar input[type=date]"); if (inp) { if (inp.value) goToDate(inp.value); else if (inp.showPicker) { try { inp.showPicker(); } catch (x) { inp.focus(); } } else inp.focus(); } }
    if (b.dataset.act === "pick") openPicker(b);
    if (b.dataset.act === "sheet" && HOST) HOST.sheet();
  }
  function openPicker(anchor) {
    var f = doc.getElementById("jhdk-fly"); if (!f) return;
    flyFor = null;
    var fv = favs();
    f.innerHTML = '<div class="h">Quick tools on the bottom bar</div>' + GROUPS.map(function (gr) {
      return gr[2].map(function (t) { return '<div class="it" data-pick="' + t + '">' + I[TOOLS[t][1]] + '<span class="nm">' + esc(TOOLS[t][0]) + '</span><span class="st' + (fv.indexOf(t) >= 0 ? " on" : "") + '">' + I.star + "</span></div>"; }).join("");
    }).join("") + '<div class="it" data-pick="__reset"><span class="nm" style="color:#6b7280">Back to the usual set</span></div>';
    f.style.display = "block"; f.style.maxHeight = "70vh"; f.style.overflowY = "auto";
    var r = anchor.getBoundingClientRect();
    f.style.left = Math.max(8, r.left - 120) + "px";
    f.style.top = Math.max(8, r.top - Math.min(f.scrollHeight, (root.innerHeight || 800) * 0.7) - 8) + "px";
  }

  /* ------------------------------------------------------------------ mounting on chart-pro */
  /* chart-pro opened on its own carries the site's banners above the chart, so the page runs past the window and the bar
     would sit under the fold: pin it to the bottom of the window then. In the main chart's second chart window the chart
     fits and the bar stays in its place. */
  function pinBar() {
    var b = doc.getElementById("jhdk-bar"); if (!b) return false;
    var framed = false; try { framed = root.parent && root.parent !== root; } catch (e) { framed = true; }
    b.classList.remove("fix");
    var r = b.getBoundingClientRect(), y = root.scrollY || root.pageYOffset || 0, need = !framed && r.bottom + y > (root.innerHeight || 0) + 2;
    b.classList.toggle("fix", need);
    if (doc.body) doc.body.style.paddingBottom = need ? "32px" : "";
    return need;
  }
  function mount() {
    patchNative();
    if (doc.getElementById("jhdk-rail")) return true;
    var grid = doc.getElementById("layout-grid");
    if (!grid || !grid.parentNode) return false;
    if (!doc.getElementById("jhdk-css")) (doc.head || doc.documentElement).appendChild(css);
    var row = doc.createElement("div"); row.className = "jhdk-row";
    grid.parentNode.insertBefore(row, grid);
    var rail = doc.createElement("div"); rail.id = "jhdk-rail"; rail.setAttribute("role", "toolbar"); rail.setAttribute("aria-label", "Drawing tools");
    row.appendChild(rail); row.appendChild(grid);
    var bar = doc.createElement("div"); bar.id = "jhdk-bar"; bar.setAttribute("role", "toolbar"); bar.setAttribute("aria-label", "Quick tools");
    row.parentNode.insertBefore(bar, row.nextSibling);
    var fly = doc.createElement("div"); fly.id = "jhdk-fly"; doc.body.appendChild(fly);
    var props = doc.createElement("div"); props.id = "jhdk-props"; doc.body.appendChild(props);
    rail.addEventListener("click", onRail);
    rail.addEventListener("contextmenu", function (e) { var b = e.target.closest("[data-grp]"); if (b) { e.preventDefault(); openFly(b.dataset.grp, b); } });
    var holdT = null;
    rail.addEventListener("pointerdown", function (e) { var b = e.target.closest("[data-grp]"); if (!b) return; clearTimeout(holdT); holdT = setTimeout(function () { openFly(b.dataset.grp, b); }, 420); });
    rail.addEventListener("pointerup", function () { clearTimeout(holdT); });
    fly.addEventListener("click", function (e) {
      var pk = e.target.closest("[data-pick]");
      if (pk) { e.stopPropagation(); var t = pk.getAttribute("data-pick"); if (t === "__reset") { ls(FAVK, null); renderBottom(); closeFly(); return; } var fv = favs(), i = fv.indexOf(t); if (i >= 0) fv.splice(i, 1); else fv.push(t); setFavs(fv); pk.querySelector(".st").classList.toggle("on", i < 0); return; }
      onFly(e);
    });
    bar.addEventListener("click", onBottom);
    bar.addEventListener("change", function (e) { if (e.target.matches("input[type=date]")) goToDate(e.target.value); });
    props.addEventListener("click", onProps);
    doc.addEventListener("click", function (e) { if (!e.target.closest("#jhdk-fly") && !e.target.closest("#jhdk-rail") && !e.target.closest("#jhdk-bar")) closeFly(); }, true);
    doc.addEventListener("keydown", onKey, true);
    doc.addEventListener("pointerdown", function (e) { if (!HOST && S.sel && !(e.target.closest && e.target.closest(".jhdk-svg,#jhdk-props,#jhdk-rail,#jhdk-bar"))) { S.sel = null; renderProps(); render(); } }, true);
    renderRail(); renderBottom();
    setInterval(function () { var c = doc.querySelector("#jhdk-bar .clk"); if (c) c.textContent = clockText(); }, 1000);
    pinBar(); setTimeout(pinBar, 1500); setTimeout(pinBar, 5000);
    root.addEventListener("resize", function () { setTimeout(pinBar, 120); });
    try { root.dispatchEvent(new Event("resize")); } catch (e) {}
    tick();
    return true;
  }
  function typing(e) { var t = e.target; return t && (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.tagName === "SELECT" || t.isContentEditable); }
  function onKey(e) {
    if (typing(e)) return;
    if (HOST) return HOST.key(e);
    if (e.key === "Escape") { if (S.pending || S.measureTmp || (S.tool !== "cross")) { S.pending = null; S.measureTmp = null; setTool("cross"); closeFly(); e.stopPropagation(); } else if (S.sel) { S.sel = null; renderProps(); render(); } return; }
    if ((e.key === "Delete" || e.key === "Backspace") && S.sel) { if (delSel()) { e.preventDefault(); e.stopPropagation(); } return; }
    if ((e.ctrlKey || e.metaKey) && !e.shiftKey && (e.key === "z" || e.key === "Z") && S.undo.length) { e.preventDefault(); e.stopPropagation(); undo(); return; }
    if ((e.ctrlKey || e.metaKey) && (e.key === "y" || e.key === "Y" || (e.shiftKey && (e.key === "z" || e.key === "Z"))) && S.redo.length) { e.preventDefault(); e.stopPropagation(); redo(); return; }
    if (e.altKey && !e.ctrlKey) {
      var map = { t: "trend", h: "hline", v: "vline", f: "fib", r: "rect", c: "crossl", p: "path" }, k = map[String(e.key).toLowerCase()];
      if (k) { e.preventDefault(); setTool(k); }
    }
  }

  root.JHDrawKit = {
    VERSION: VERSION, TOOLS: TOOLS, GROUPS: GROUPS, DEF_FAVS: DEF_FAVS, ICONS: I,
    setTool: setTool, tool: function () { return S.tool; }, toggle: toggle,
    list: function () { return S.drawings.map(function (d) { var k = d.kind || d.k; return { id: d.id, kind: k, name: TOOLS[k] ? TOOLS[k][0] : k, points: (d.points || d.pts).length }; }); },
    add: function (d) { ensureLayer(); if (HOST) return HOST.addOld(d); snapshot(); d.id = d.id || newId(); S.drawings.push(d); save(); render(); return d.id; },
    clear: clearAll, pinBar: pinBar, undo: undo, redo: redo, favs: favs, setFavs: setFavs, goToDate: goToDate, mount: mount, handle: handle,
    _geom: { toNum: toNum, times: times, timeAt: timeAt, logicalAt: logicalAt, extendTo: extendTo, clockText: clockText }, _render: render, _state: S,
    // for jh-chart-pro-draw.js
    _takeover: function (h, home, favKey) { HOST = h; HOME = home; FAVK = favKey; S.tool = home; S.sel = S.pending = S.measureTmp = null; S.undo = []; S.redo = []; S.key = ""; },
    _in: { layer: function () { return L; }, ensureLayer: ensureLayer, geom: geom, ls: ls, toast: toast, renderRail: renderRail, renderBottom: renderBottom, closeFly: closeFly, applyMode: applyMode, savePrefs: savePrefs, newId: newId, fmtP: fmtP, paintReg: paintReg, paint: paint }
  };

  /* rounding top / bottom and support / resistance areas live in jh-chart-arcs.js, shared with the main chart */
  if (doc && !root.JHArcAreas && !doc.querySelector('script[src*="jh-chart-arcs.js"]')) {
    try {
      var arcs = doc.createElement("script");
      arcs.src = "/jh-chart-arcs.js?v=20261216a";
      arcs.onload = function () { try { if (L && L.svg) render(); } catch (e) {} try { root.dispatchEvent(new Event("resize")); } catch (e2) {} };
      (doc.head || doc.documentElement).appendChild(arcs);
    } catch (e) {}
  }

  if (/chart-pro(\.html)?$/i.test((root.location && root.location.pathname) || "")) {
    var tries = 0;
    (function wait() { if (mount()) return; if (++tries < 120) setTimeout(wait, 250); })();
  }
})(typeof window !== "undefined" ? window : this);
