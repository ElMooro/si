/* jh-chart-pro-bbg.js -- Bloomberg-style range read, range buttons and recession shading on chart-pro (jh-reskin-skip: own colours).
   Khalid, 2026-12-16 03:46 UTC: "Do deep research and improve chart-pro chart, my second chart bloomberg quality".
   What a Bloomberg GP / TradingView chart shows that chart-pro did not:
     1. A legend that reads the visible range: Last Price, High on <date>, Average, Low on <date>, and the change over the range,
        with the range's high and low marked on the price axis. It follows the range as the user zooms or pans.
     2. Range buttons (1M 3M 6M YTD 1Y 3Y 5Y 10Y 20Y MAX) that move the visible range without changing the bar interval.
        When the loaded history is too short, the chart reloads the longer history first (daily 5 years, or full history weekly).
     3. Grey recession bands (NBER dates, from FRED USREC through the data proxy; the NBER list below if the proxy is down).
     4. Hover read: the bar's date, close and its change against the start of the visible range.
   The chart's look stays as Khalid set it: black background, fluorescent candles and wicks, the + and - zoom bar. Only overlays are added. */
(function () {
  "use strict";
  if (window.jhProBbg) return;

  var PRESETS = [["1M", 30], ["3M", 91], ["6M", 182], ["YTD", "ytd"], ["1Y", 365], ["3Y", 1096], ["5Y", 1826], ["10Y", 3653], ["20Y", 7305], ["MAX", "max"]];
  var PHONE_PRESETS = { "1M": 1, "6M": 1, "YTD": 1, "1Y": 1, "5Y": 1, "MAX": 1 };
  var DAY = 86400, SLACK = 12 * DAY;
  /* NBER US business cycle peaks and troughs since 1948 (month after the peak .. trough month), used when USREC cannot be read */
  var NBER = [["1948-12", "1949-10"], ["1953-08", "1954-05"], ["1957-09", "1958-04"], ["1960-05", "1961-02"], ["1970-01", "1970-11"],
    ["1973-12", "1975-03"], ["1980-02", "1980-07"], ["1981-08", "1982-11"], ["1990-08", "1991-03"], ["2001-04", "2001-11"],
    ["2008-01", "2009-06"], ["2020-03", "2020-04"]];
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

  function store(k, v) { try { if (v === undefined) return localStorage.getItem(k); localStorage.setItem(k, v); } catch (e) {} return null; }
  var recOn = store("jh-pro-rec") !== "0";
  var recPeriods = monthsToPeriods(NBER), recSource = "NBER list";

  function toSec(t) {
    if (t == null) return null;
    if (typeof t === "object") { if (t.year) return Date.UTC(t.year, (t.month || 1) - 1, t.day || 1) / 1000; return null; }
    if (typeof t === "string") { var ms = Date.parse(t.length <= 10 ? t + "T00:00:00Z" : t); return isNaN(ms) ? null : ms / 1000; }
    var n = +t; if (!isFinite(n)) return null;
    return n > 1e12 ? n / 1000 : n;
  }
  function monthStart(ym) { var p = String(ym).split("-"); return Date.UTC(+p[0], (+p[1] || 1) - 1, 1) / 1000; }
  function monthAfter(ym) { var p = String(ym).split("-"); return Date.UTC(+p[0], +p[1] || 1, 1) / 1000; }
  function monthsToPeriods(list) { return list.map(function (x) { return [monthStart(x[0]), monthAfter(x[1])]; }); }
  /* USREC rows -> [start, end) periods in seconds: a run of months valued 1 */
  function periodsFromObs(obs) {
    var out = [], cur = null;
    (obs || []).forEach(function (o) {
      var d = Array.isArray(o) ? o[0] : (o && (o.date || o.d)), v = Array.isArray(o) ? o[1] : (o && (o.value != null ? o.value : o.v));
      if (!d) return;
      var ym = String(d).slice(0, 7), on = +v >= 0.5;
      if (on && !cur) cur = [monthStart(ym), monthAfter(ym)];
      else if (on && cur) cur[1] = monthAfter(ym);
      else if (!on && cur) { out.push(cur); cur = null; }
    });
    if (cur) out.push(cur);
    return out;
  }
  function fmtDate(sec, intraday) {
    var d = new Date(sec * 1000), s = MON[d.getUTCMonth()] + " " + d.getUTCDate() + " " + d.getUTCFullYear();
    if (intraday) s += " " + String(d.getUTCHours()).padStart(2, "0") + ":" + String(d.getUTCMinutes()).padStart(2, "0");
    return s;
  }
  function fmtNum(v) {
    if (v == null || !isFinite(v)) return "—";
    var a = Math.abs(v), dp = a >= 1000 ? 2 : a >= 1 ? 2 : a >= 0.01 ? 4 : 6;
    return v.toLocaleString("en-US", { minimumFractionDigits: dp, maximumFractionDigits: dp });
  }
  function closeOf(b) { return b == null ? null : (b.close != null ? +b.close : b.value != null ? +b.value : null); }
  function highOf(b) { return b.high != null ? +b.high : closeOf(b); }
  function lowOf(b) { return b.low != null ? +b.low : closeOf(b); }

  /* the visible-range read: pure, so the tests can check it */
  function rangeStats(bars, from, to) {
    var n = bars.length; if (!n) return null;
    var i0 = Math.max(0, Math.ceil(from)), i1 = Math.min(n - 1, Math.floor(to));
    if (i1 < i0) return null;
    var hi = -Infinity, lo = Infinity, hiI = i0, loI = i0, sum = 0, cnt = 0, first = null, firstI = i0;
    for (var i = i0; i <= i1; i++) {
      var b = bars[i], c = closeOf(b); if (c == null || !isFinite(c)) continue;
      if (first == null) { first = c; firstI = i; }
      var h = highOf(b), l = lowOf(b);
      if (h > hi) { hi = h; hiI = i; }
      if (l < lo) { lo = l; loI = i; }
      sum += c; cnt++;
    }
    if (!cnt) return null;
    var lastI = i1; while (lastI > i0 && closeOf(bars[lastI]) == null) lastI--;
    var last = closeOf(bars[lastI]);
    return { i0: i0, i1: i1, last: last, lastT: toSec(bars[lastI].time), high: hi, highT: toSec(bars[hiI].time), low: lo, lowT: toSec(bars[loI].time),
      avg: sum / cnt, first: first, firstT: toSec(bars[firstI].time), chg: last - first, pct: first ? (last / first - 1) * 100 : null, bars: cnt };
  }
  /* index of the first bar at or after sec (binary search over bar times) */
  function indexAt(bars, sec) {
    var lo = 0, hi = bars.length - 1, ans = bars.length;
    while (lo <= hi) { var mid = (lo + hi) >> 1; if (toSec(bars[mid].time) >= sec) { ans = mid; hi = mid - 1; } else lo = mid + 1; }
    return ans;
  }
  /* where a preset starts, in seconds, given the last bar's time; null for MAX */
  function presetStart(key, lastSec) {
    var p = PRESETS.filter(function (x) { return x[0] === key; })[0]; if (!p) return null;
    if (p[1] === "max") return null;
    if (p[1] === "ytd") return Date.UTC(new Date(lastSec * 1000).getUTCFullYear(), 0, 1) / 1000;
    return lastSec - p[1] * DAY;
  }
  function intradaySpan() { try { var s = State.tf && State.tf.span; return s === "minute" || s === "hour"; } catch (e) { return false; } }

  function handle(p) {
    try {
      var H = (State._charts || {})[p], c = ChartSync.charts.get(p);
      if (H && H.chart && (!c || c === H.chart)) return H;
      if (c) return { chart: c };
    } catch (e) {}
    return null;
  }
  function barsOf(H) {
    try { if (H.series && typeof H.series.data === "function") { var d = H.series.data(); if (d && d.length) return d; } } catch (e) {}
    return (H && H.bars) || [];
  }

  var css = document.createElement("style");
  css.textContent =
    ".jhb-box{position:absolute;top:28px;left:26px;z-index:7;display:flex;flex-direction:column;align-items:flex-start;gap:4px;pointer-events:none;" +
    "font:500 10.5px/1.35 'IBM Plex Mono',monospace;color:#d1d4dc}" +
    ".jhb-leg{background:rgba(0,0,0,.92);border:1px solid #2a2e39;border-radius:6px;padding:4px 8px;display:grid;grid-template-columns:auto auto auto;column-gap:8px;white-space:nowrap}" +
    ".jhb-leg .k{color:#8a8f98}.jhb-leg .v{color:#ffffff;text-align:right;font-weight:600}.jhb-leg .d{color:#8a8f98}" +
    ".jhb-leg .ls{display:none}.jhb-leg .up{color:#39ff14}.jhb-leg .dn{color:#ff1744}.jhb-leg .hdr{grid-column:1/4;color:#f5a623;font-weight:600;letter-spacing:.02em}" +
    ".jhb-cur{grid-column:1/4;color:#d1d4dc;border-top:1px solid #2a2e39;margin-top:2px;padding-top:2px}" +
    ".jhb-rng{display:flex;gap:1px;pointer-events:auto;background:rgba(0,0,0,.92);border:1px solid #2a2e39;border-radius:6px;padding:2px}" +
    ".jhb-rng button{all:unset;cursor:pointer;padding:2px 6px;border-radius:4px;color:#b2b5be;font:600 10.5px/1.4 'IBM Plex Mono',monospace}" +
    ".jhb-rng button:hover{background:#2a2e39;color:#fff}.jhb-rng button.on{background:#f5a623;color:#000}" +
    ".jhb-rng button.rec{color:#8a8f98}.jhb-rng button.rec.on{background:#3a3f4b;color:#fff}" +
    ".jhb-rng button.inv{color:#8a8f98}.jhb-rng button.inv.on{background:#ffb300;color:#000;font-weight:700}" +
    ".jhb-recs{position:absolute;left:0;top:0;z-index:2;pointer-events:none;overflow:hidden}" +
    ".jhb-recs i{position:absolute;top:0;bottom:0;background:rgba(160,170,190,.13);border-left:1px solid rgba(160,170,190,.18);border-right:1px solid rgba(160,170,190,.18)}" +
    /* on a phone the read folds into two short lines so the candles stay in view: last, high, low, change % */
    "@media (max-width:640px){.jhb-leg{display:flex;flex-wrap:wrap;column-gap:5px;row-gap:0;max-width:230px;font-size:10px;padding:3px 6px}" +
    ".jhb-leg .d,.jhb-leg .avg,.jhb-leg .chg,.jhb-leg .lf{display:none}.jhb-leg .ls{display:inline}.jhb-leg .d.pc{display:inline}.jhb-leg .hdr,.jhb-cur{flex-basis:100%}" +
    ".jhb-rng button{padding:4px 7px;font-size:11px}.jhb-rng button.ph-x{display:none}}";
  (document.head || document.documentElement).appendChild(css);

  var panes = {};
  function isPhone() { try { return window.matchMedia("(max-width:640px)").matches; } catch (e) { return false; } }

  function ensureUi(p, host) {
    var S = panes[p];
    if (S.box && S.box.isConnected && S.box.parentNode === host) return;
    if (getComputedStyle(host).position === "static") host.style.position = "relative";
    var box = document.createElement("div"); box.className = "jhb-box";
    var leg = document.createElement("div"); leg.className = "jhb-leg";
    var rng = document.createElement("div"); rng.className = "jhb-rng";
    PRESETS.forEach(function (x) {
      var b = document.createElement("button"); b.type = "button"; b.textContent = x[0]; b.dataset.r = x[0];
      if (!PHONE_PRESETS[x[0]]) b.className = "ph-x";
      b.title = x[0] === "MAX" ? "Show all the history" : x[0] === "YTD" ? "Since January 1" : "Show the last " + x[0];
      b.addEventListener("click", function (e) { e.preventDefault(); e.stopPropagation(); applyPreset(p, x[0]); });
      rng.appendChild(b);
    });
    var rb = document.createElement("button"); rb.type = "button"; rb.textContent = "Rec"; rb.className = "rec" + (recOn ? " on" : "");
    rb.title = "Grey bands for US recessions (NBER dates, FRED USREC)";
    rb.addEventListener("click", function (e) {
      e.preventDefault(); e.stopPropagation(); recOn = !recOn; store("jh-pro-rec", recOn ? "1" : "0");
      Object.keys(panes).forEach(function (k) { var B = panes[k].box && panes[k].box.querySelector(".rec"); if (B) B.classList.toggle("on", recOn); drawRec(+k); });
    });
    rng.appendChild(rb);
    /* 2026-12-28 (Khalid: "Also add invert chart tool to my chart"): flip this pane's price axis; lit amber while inverted; a new symbol opens upright */
    var ib = document.createElement("button"); ib.type = "button"; ib.textContent = "Inv"; ib.className = "inv";
    ib.title = "Invert the price scale: the chart reads upside down, so a fall looks like a rise. Press again to turn it back.";
    ib.addEventListener("click", function (e) {
      e.preventDefault(); e.stopPropagation(); var S = panes[p]; if (!S || !S.chart) return;
      S.inv = !S.inv; invertPane(S);
    });
    rng.appendChild(ib);
    box.appendChild(rng); box.appendChild(leg);
    var recs = document.createElement("div"); recs.className = "jhb-recs";
    host.appendChild(recs); host.appendChild(box);
    S.box = box; S.leg = leg; S.rng = rng; S.recs = recs; S.host = host;
  }

  function place(p) {
    var S = panes[p]; if (!S || !S.box) return;
    S.box.style.top = clearTop(S) + "px";
    var size = paneSize(S);
    S.recs.style.width = size.w + "px"; S.recs.style.height = size.h + "px";
  }
  /* sit below whatever chart-pro already floats at the top left (its OHLC line, its source note, its Changes block) */
  function clearTop(S) {
    var hr = S.host.getBoundingClientRect(), top = 28, els = [];
    Array.prototype.forEach.call(S.host.children, function (el) { els.push(el); });
    if (S.host.parentElement) Array.prototype.forEach.call(S.host.parentElement.querySelectorAll(".chg-statblock"), function (el) { els.push(el); });
    els.forEach(function (el) {
      if (el === S.box || el === S.recs || el.querySelector("canvas") || el.tagName === "CANVAS" || /jhz-bar/.test(el.className || "")) return;
      if (!el.offsetParent || !el.offsetHeight) return;
      var r = el.getBoundingClientRect();
      if (r.height > 90 && !/chg-statblock/.test(el.className || "")) return;
      if (r.left - hr.left > 320 || r.top - hr.top > 140 || r.bottom < hr.top) return;
      top = Math.max(top, Math.round(r.bottom - hr.top + 4));
    });
    return Math.min(top, Math.max(28, hr.height - 120));
  }
  function paneSize(S) {
    try { if (typeof S.chart.paneSize === "function") { var z = S.chart.paneSize(); if (z && z.width) return { w: z.width, h: z.height }; } } catch (e) {}
    var w = 0; try { w = S.chart.timeScale().width(); } catch (e) {}
    return { w: w || Math.max(0, S.host.clientWidth - 60), h: Math.max(0, S.host.clientHeight - 28) };
  }

  function update(p) {
    var S = panes[p]; if (!S || !S.chart) return;
    S.raf = 0;
    var H = handle(p); if (!H || H.chart !== S.chart) return;
    var bars = barsOf(H); S.bars = bars;
    place(p);
    var r = null; try { r = S.chart.timeScale().getVisibleLogicalRange(); } catch (e) {}
    var st = r && bars.length ? rangeStats(bars, r.from, r.to) : null;
    S.stats = st;
    var intr = intradaySpan();
    if (!st) { S.leg.style.display = "none"; clearLines(S); drawRec(p); return; }
    S.leg.style.display = "";
    var cls = st.chg >= 0 ? "up" : "dn", sign = st.chg >= 0 ? "+" : "";
    S.leg.innerHTML =
      '<span class="hdr">' + fmtDate(st.firstT, intr) + " – " + fmtDate(st.lastT, intr) + "</span>" +
      '<span class="k"><span class="lf">Last Price</span><span class="ls">Last</span></span><span class="v">' + fmtNum(st.last) + '</span><span class="d"></span>' +
      '<span class="k"><span class="lf">High on</span><span class="ls">High</span></span><span class="v">' + fmtNum(st.high) + '</span><span class="d">' + fmtDate(st.highT, intr) + "</span>" +
      '<span class="k avg">Average</span><span class="v avg">' + fmtNum(st.avg) + '</span><span class="d"></span>' +
      '<span class="k"><span class="lf">Low on</span><span class="ls">Low</span></span><span class="v">' + fmtNum(st.low) + '</span><span class="d">' + fmtDate(st.lowT, intr) + "</span>" +
      '<span class="k">Change</span><span class="v chg ' + cls + '">' + sign + fmtNum(st.chg) + '</span><span class="d pc ' + cls + '">' +
      (st.pct == null ? "" : sign + st.pct.toFixed(2) + "%") + "</span>" +
      '<span class="jhb-cur" style="display:none"></span>';
    S.cur = S.leg.querySelector(".jhb-cur");
    if (S.lastHover) hover(p, S.lastHover);
    lines(S, st);
    drawRec(p);
  }
  function clearLines(S) {
    (S.pl || []).forEach(function (l) { try { S.lineSeries.removePriceLine(l); } catch (e) {} });
    S.pl = [];
  }
  /* the range's high and low on the price axis, as Bloomberg marks them */
  function lines(S, st) {
    clearLines(S);
    var H = handle(S.p); if (!H || !H.series || typeof H.series.createPriceLine !== "function") return;
    S.lineSeries = H.series;
    try {
      S.pl.push(H.series.createPriceLine({ price: st.high, color: "#39ff14", lineVisible: false, axisLabelVisible: true, title: "Hi" }));
      S.pl.push(H.series.createPriceLine({ price: st.low, color: "#ff1744", lineVisible: false, axisLabelVisible: true, title: "Lo" }));
    } catch (e) {}
  }
  function hover(p, param) {
    var S = panes[p]; if (!S || !S.cur || !S.stats) return;
    S.lastHover = param;
    var i = param && param.logical != null ? Math.round(param.logical) : null;
    if (i == null && param && param.time != null) { var t = toSec(param.time), k = indexAt(S.bars || [], t); if (S.bars && S.bars[k] && toSec(S.bars[k].time) === t) i = k; }
    var b = i != null ? (S.bars || [])[i] : null;
    var c = closeOf(b);
    if (!b || c == null || !param.point) { S.cur.style.display = "none"; return; }
    var pct = S.stats.first ? (c / S.stats.first - 1) * 100 : null;
    S.cur.style.display = "";
    S.cur.innerHTML = fmtDate(toSec(b.time), intradaySpan()) + "  " + fmtNum(c) +
      (pct == null ? "" : '  <span class="' + (pct >= 0 ? "up" : "dn") + '">' + (pct >= 0 ? "+" : "") + pct.toFixed(2) + "% vs range start</span>");
  }

  function invertPane(S) {
    try { S.chart.priceScale("right").applyOptions({ invertScaledValues: !!S.inv }); } catch (e) {}
    var B = S.box && S.box.querySelector(".inv"); if (B) { B.classList.toggle("on", !!S.inv); B.textContent = S.inv ? "\u21c5 Inverted" : "Inv"; }
    try { var ts = S.chart.timeScale(), r = ts.getVisibleLogicalRange(); if (r) ts.setVisibleLogicalRange({ from: r.from, to: r.to }); } catch (e) {}
  }
  function drawRec(p) {
    var S = panes[p]; if (!S || !S.recs) return;
    var bars = S.bars || [];
    if (!recOn || intradaySpan() || bars.length < 2) { S.recs.innerHTML = ""; return; }
    var ts = S.chart.timeScale(), n = bars.length, t0 = toSec(bars[0].time), t1 = toSec(bars[n - 1].time);
    var r = null; try { r = ts.getVisibleLogicalRange(); } catch (e) {}
    var spacing = 6; try { spacing = (ts.logicalToCoordinate(1) - ts.logicalToCoordinate(0)) || 6; } catch (e) {}
    var html = "", W = paneSize(S).w;
    recPeriods.forEach(function (per) {
      if (per[1] <= t0 || per[0] > t1) return;
      var a = indexAt(bars, per[0]), z = indexAt(bars, per[1]) - 1;
      if (z < a) return;
      if (r && (z < r.from - 1 || a > r.to + 1)) return;
      var x0, x1;
      try { x0 = ts.logicalToCoordinate(a) - spacing / 2; x1 = ts.logicalToCoordinate(z) + spacing / 2; } catch (e) { return; }
      if (x0 == null || x1 == null || !isFinite(x0) || !isFinite(x1)) return;
      x0 = Math.max(0, x0); x1 = Math.min(W, x1);
      if (x1 - x0 < 1) return;
      html += '<i data-from="' + new Date(per[0] * 1000).toISOString().slice(0, 7) + '" data-to="' + new Date((per[1] - DAY) * 1000).toISOString().slice(0, 7) +
        '" style="left:' + x0.toFixed(1) + "px;width:" + (x1 - x0).toFixed(1) + 'px"></i>';
    });
    S.recs.innerHTML = html;
    S.recs.title = "US recessions (" + recSource + ")";
  }

  function schedule(p) { var S = panes[p]; if (S && !S.raf) S.raf = requestAnimationFrame(function () { update(p); }); }

  /* range buttons: move the visible range; load a longer history first when the chart holds too little */
  function applyPreset(p, key, retried) {
    var S = panes[p]; if (!S || !S.chart) return false;
    var bars = barsOf(handle(p) || {}); if (!bars.length) return false;
    var ts = S.chart.timeScale(), n = bars.length, lastSec = toSec(bars[n - 1].time), firstSec = toSec(bars[0].time);
    if (!retried) pending = null;
    markPreset(p, key);
    if (key === "MAX") {
      if (!retried && !intradaySpan() && wantsLonger(9999)) { reload(p, key, "MAX"); return true; }
      ts.fitContent(); return true;
    }
    var start = presetStart(key, lastSec);
    if (firstSec > start + SLACK && !retried) {
      var span = (lastSec - start) / DAY;
      var target = span <= 1830 ? "5Y" : "MAX";
      if (intradaySpan() || wantsLonger(span <= 1830 ? 1825 : 9999)) { reload(p, key, target); return true; }
    }
    var i = Math.min(indexAt(bars, start), n - 1);
    ts.setVisibleLogicalRange({ from: i - 0.5, to: n - 1 + 2 });
    return true;
  }
  function wantsLonger(days) { try { return !State.tf || (+State.tf.days || 0) < days; } catch (e) { return true; } }
  function reload(p, key, btn) {
    var b = Array.prototype.filter.call(document.querySelectorAll("#tf-bar .tf-btn[data-span]"), function (x) { return x.textContent.trim() === btn; })[0];
    if (!b) { var S = panes[p]; if (S) S.chart.timeScale().fitContent(); return; }
    pending = { p: p, key: key, until: Date.now() + 25000, chart: panes[p] && panes[p].chart };
    b.click();
  }
  var pending = null;
  function markPreset(p, key) {
    var S = panes[p]; if (!S || !S.rng) return;
    Array.prototype.forEach.call(S.rng.querySelectorAll("button[data-r]"), function (b) { b.classList.toggle("on", b.dataset.r === key); });
    S.preset = key;
  }

  function attach(p, host, H) {
    var S = panes[p] = panes[p] || { p: p };
    if (S.chart === H.chart && S.box && S.box.isConnected) return;
    S.chart = H.chart; S.pl = []; S.bars = barsOf(H); S.inv = false; var IB = S.box && S.box.querySelector(".inv"); if (IB) { IB.classList.remove("on"); IB.textContent = "Inv"; }
    ensureUi(p, host);
    try { H.chart.timeScale().subscribeVisibleLogicalRangeChange(function () { if (S.chart === H.chart) schedule(p); }); } catch (e) {}
    try { H.chart.subscribeCrosshairMove(function (param) { if (S.chart === H.chart) hover(p, param); }); } catch (e) {}
    if (S.preset) markPreset(p, null);
    schedule(p);
    if (pending && pending.p === p && pending.chart !== H.chart && Date.now() < pending.until) {
      /* the longer history can arrive in more than one render; apply the range to each new chart while the reload settles */
      var key = pending.key; pending.chart = H.chart;
      setTimeout(function () { applyPreset(p, key, true); }, 60);
    }
  }

  function scan() {
    Array.prototype.forEach.call(document.querySelectorAll('[id^="nch-chart-"]'), function (host) {
      var m = /nch-chart-(\d+)$/.exec(host.id || ""); if (!m) return;
      var p = +m[1], H = handle(p);
      if (!H || !H.chart) return;
      attach(p, host, H);
      var S = panes[p], bars = barsOf(H), sig = bars.length + ":" + (bars.length ? bars[bars.length - 1].time : "");
      if (S.sig !== sig) { S.sig = sig; schedule(p); }
    });
  }
  setInterval(scan, 700);
  window.addEventListener("resize", function () { Object.keys(panes).forEach(function (k) { schedule(+k); }); });

  function loadRec() {
    var get = null;
    try { if (typeof SymDir !== "undefined" && SymDir.series) get = SymDir.series("FRED:USREC"); } catch (e) {}
    if (!get) get = fetch("https://justhodl-data-proxy.raafouis.workers.dev/series?id=FRED%3AUSREC").then(function (r) { return r.json(); });
    Promise.resolve(get).then(function (d) {
      var per = periodsFromObs(d && d.obs);
      if (per.length >= 5) { recPeriods = per; recSource = "FRED USREC"; Object.keys(panes).forEach(function (k) { drawRec(+k); }); }
    }).catch(function () {});
  }
  setTimeout(loadRec, 400);

  window.jhProBbg = {
    rangeStats: rangeStats, presetStart: presetStart, periodsFromObs: periodsFromObs, indexAt: indexAt, toSec: toSec,
    applyPreset: function (key, p) { return applyPreset(p == null ? (function () { try { return State.activeChartPane || 0; } catch (e) { return 0; } })() : p, key); },
    state: function (p) { var S = panes[p == null ? 0 : p]; return S ? { stats: S.stats, preset: S.preset, bands: S.recs ? S.recs.children.length : 0, recSource: recSource, recPeriods: recPeriods.length } : null; },
  };
})();
