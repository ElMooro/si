/* jh-chart-indyoy.js -- change from a year ago and year-over-year % on every indicator window of the main chart.
 *
 * Khalid, 2026-12-21: "Add change from a year ago and year over year percentage change to Rs line vs SPy (rollover) indicator and all
 * the other indicators".
 *
 * Every indicator that the main chart draws in its own window below the price (RS line vs SPY (rollover), RS Line, RSI, MACD, the core
 * six, beta vs leaders, the quant tools, ...) gets two buttons in its window header, the same words as the ticker line icons:
 *   ΔYoY  each line becomes its value minus its value on the same date a year earlier (in the indicator's own units)
 *   %YoY  each line becomes the percent change from that year-ago value
 * A second click on a lit button goes back to the indicator as it was. The pick is kept per indicator (localStorage jh-ind-yoy).
 *
 * How: every indicator window is its own lightweight-charts chart inside #oscwrap .osc[data-oid]. This file patches the chart class's
 * add*Series methods once (through the main chart's prototype, so the engine's code is untouched) and, for series whose chart sits in an
 * indicator window, passes setData/update through the transform below. Fixed guide lines (overbought/oversold bands, 0/50/100 lines,
 * support/resistance rails: every value the same) are hidden in a year-ago view and one zero line is drawn instead. Histogram bars are
 * coloured by the sign of the change.
 *
 * Year ago = the last point on or before the same calendar date one year earlier (Feb 29 -> Feb 28). No point within 31 days of that
 * date (a hole in the data, or the record is younger than a year) leaves the point blank. %YoY needs a year-ago value above zero: a line
 * that is ever at or below zero a year back (MACD, CCI, ROC ...) is shown as the change from a year ago instead, and the header says so,
 * the same rule the site's other year-ago views follow.
 *
 * Indicators drawn on the price chart itself (moving averages, bands) follow the price, so the ticker line's own ΔYoY / %YoY icons cover
 * them; turn marks are dates, not lines, and stay as they are.
 */
(function () {
  "use strict";
  var W = typeof window !== "undefined" ? window : this;
  if (W.JHIndYoY && W.JHIndYoY.version) return;
  var VERSION = "1.0.0", KEY = "jh-ind-yoy", DAY = 86400, GAP_DAYS = 31;

  /* ---------- pure math (tested in tests/chart-ind-yoy.test.js) ---------- */
  function tsec(t) {
    if (typeof t === "number") return t;
    if (typeof t === "string") { var ms = Date.parse(t.length <= 10 ? t + "T00:00:00Z" : t); return isFinite(ms) ? ms / 1000 : NaN; }
    if (t && typeof t === "object" && t.year) return Date.UTC(t.year, (t.month || 1) - 1, t.day || 1) / 1000;
    return NaN;
  }
  function yearBack(sec) {
    var d = new Date(sec * 1000), y = d.getUTCFullYear(), m = d.getUTCMonth(), dd = d.getUTCDate();
    var last = new Date(Date.UTC(y - 1, m + 1, 0)).getUTCDate();
    return Date.UTC(y - 1, m, Math.min(dd, last), d.getUTCHours(), d.getUTCMinutes(), d.getUTCSeconds()) / 1000;
  }
  function num(v) { return typeof v === "number" && isFinite(v); }
  function isConstant(pts) {
    var first = null, n = 0;
    for (var i = 0; i < pts.length; i++) {
      var v = pts[i] && pts[i].value; if (!num(v)) continue;
      if (first === null) first = v; else if (Math.abs(v - first) > 1e-12 * Math.max(1, Math.abs(first))) return false;
      n++;
    }
    return n > 0;
  }
  /* -> {pts:[{time,value?}...], mode:"chg"|"pct", fell:bool}; pts keep every input time (blank where no year-ago value) */
  function yoy(pts, mode) {
    pts = pts || [];
    var T = [], V = [], i;
    for (i = 0; i < pts.length; i++) { var p = pts[i]; if (p && num(p.value)) { var s = tsec(p.time); if (isFinite(s)) { T.push(s); V.push(p.value); } } }
    function back(s) {
      var target = yearBack(s), lo = 0, hi = T.length - 1, k = -1;
      while (lo <= hi) { var mid = (lo + hi) >> 1; if (T[mid] <= target) { k = mid; lo = mid + 1; } else hi = mid - 1; }
      if (k < 0 || T[k] < target - GAP_DAYS * DAY) return -1;
      return k;
    }
    var fell = false;
    if (mode === "pct") {
      for (i = 0; i < T.length; i++) { var kk = back(T[i]); if (kk >= 0 && !(V[kk] > 0)) { fell = true; break; } }
    }
    var m = fell ? "chg" : mode, out = [], base = null;
    for (i = 0; i < pts.length; i++) {
      var q = pts[i]; if (!q) continue;
      var o = { time: q.time };
      if (num(q.value)) {
        var k2 = back(tsec(q.time));
        if (k2 >= 0) { o.value = m === "pct" ? (q.value / V[k2] - 1) * 100 : q.value - V[k2]; base = { raw: q.value, rawTime: q.time, ago: V[k2], agoTime: T[k2] }; }
      }
      if (q.color && o.value != null) o.color = o.value >= 0 ? "#089981" : "#f23645";
      out.push(o);
    }
    return { pts: out, mode: m, fell: fell, base: base };
  }

  /* ---------- page side ---------- */
  function modes() { try { var m = JSON.parse(localStorage.getItem(KEY) || "{}"); return m && typeof m === "object" ? m : {}; } catch (e) { return {}; } }
  function modeOf(id) { var m = modes()[id]; return m === "chg" || m === "pct" ? m : ""; }
  function setMode(id, m) {
    var all = modes(); if (m) all[id] = m; else delete all[id];
    try { localStorage.setItem(KEY, JSON.stringify(all)); } catch (e) {}
  }
  function fmtV(v, m) { if (!num(v)) return "n/a"; var a = Math.abs(v), s = v >= 0 ? "+" : "\u2212"; var t = a >= 1e9 ? (a / 1e9).toFixed(2) + "B" : a >= 1e6 ? (a / 1e6).toFixed(2) + "M" : a >= 1e4 ? (a / 1e3).toFixed(1) + "K" : a >= 100 ? a.toFixed(1) : a.toFixed(a >= 1 ? 2 : 3); return s + t + (m === "pct" ? "%" : ""); }

  var paneOfChart = typeof WeakMap === "function" ? new WeakMap() : null;
  var state = {}; /* oid -> {mode, fell, main:{raw last, value, yearAgoTime}} for checks */
  function paneOf(api) {
    if (paneOfChart && paneOfChart.has(api)) return paneOfChart.get(api);
    var el = null; try { el = api.chartElement && api.chartElement(); } catch (e) {}
    var pane = el && el.closest ? el.closest("#oscwrap .osc[data-oid]") : null;
    if (paneOfChart && el) paneOfChart.set(api, pane || null);
    return pane || null;
  }
  function repaint(id) { try { if (typeof W.jhToggleIndicator === "function") W.jhToggleIndicator(id, true); } catch (e) {} }

  function css() {
    if (document.getElementById("jhiy-css")) return;
    var st = document.createElement("style"); st.id = "jhiy-css";
    st.textContent = ".osc-head .jhiy-b{font:700 10px/16px ui-monospace,SFMono-Regular,Menlo,monospace;color:#9598a1;background:transparent;border:1px solid #2a2e39;border-radius:3px;padding:0 5px;margin:0 0 0 4px;cursor:pointer;white-space:nowrap}" +
      ".osc-head .jhiy-b:hover{color:#e0e3eb;border-color:#5d606b}.osc-head .jhiy-b.on{color:#000;background:#f0b429;border-color:#f0b429}" +
      ".osc-head .jhiy-v{font:600 11px ui-monospace,SFMono-Regular,Menlo,monospace;color:#f0b429;margin-left:6px;white-space:nowrap}" +
      "@media (max-width:760px){.osc-head .jhiy-b{padding:0 3px;font-size:9px;margin-left:2px}.osc-head .jhiy-v{font-size:10px;margin-left:3px}}";
    (document.head || document.documentElement).appendChild(st);
  }
  function headFor(pane) {
    if (pane.__jhiyHead) return pane.__jhiyHead;
    var head = pane.querySelector(".osc-head"); if (!head) return null;
    var id = pane.getAttribute("data-oid"), cur = modeOf(id);
    css();
    var tag = document.createElement("span"); tag.className = "jhiy-v";
    var nm = head.querySelector(".osc-n");
    if (nm && nm.nextSibling) head.insertBefore(tag, nm.nextSibling); else head.appendChild(tag);
    var anchor = head.querySelector("[data-act]");
    [["chg", "\u0394YoY", "Change from a year ago, in this indicator's own units. Click again for the indicator as it was."],
     ["pct", "%YoY", "Percent change from a year ago. Click again for the indicator as it was."]].forEach(function (b) {
      var btn = document.createElement("button"); btn.type = "button"; btn.className = "jhiy-b" + (cur === b[0] ? " on" : "");
      btn.setAttribute("data-jhiy", b[0]); btn.textContent = b[1]; btn.title = b[2];
      btn.addEventListener("mousedown", function (ev) { ev.stopPropagation(); });
      btn.addEventListener("click", function (ev) {
        ev.preventDefault(); ev.stopPropagation();
        setMode(id, modeOf(id) === b[0] ? "" : b[0]);
        repaint(id);
      });
      if (anchor) head.insertBefore(btn, anchor); else head.appendChild(btn);
    });
    pane.__jhiyHead = { head: head, tag: tag, id: id };
    return pane.__jhiyHead;
  }
  function note(pane, mode, res, origAdd, api) {
    var h = headFor(pane); if (!h) return;
    var pts = res.pts, last = null;
    for (var i = pts.length - 1; i >= 0; i--) if (num(pts[i].value)) { last = pts[i]; break; }
    if (!pane.__jhiyMain) {
      pane.__jhiyMain = true;
      h.tag.textContent = (res.mode === "pct" ? "%YoY " : "\u0394YoY ") + (last ? fmtV(last.value, res.mode) : "n/a");
      h.tag.title = res.fell ? "This line is at or below zero a year back, so a percent change has no meaning: shown as the change from a year ago." :
        res.mode === "pct" ? "Percent change from the same date a year earlier." : "Change from the same date a year earlier, in this indicator's own units.";
      if (res.fell) h.tag.textContent += " (change: line goes below zero)";
      var b = res.base || {};
      state[h.id] = { mode: res.mode, asked: mode, fell: res.fell, value: last ? last.value : null, time: last ? last.time : null,
        raw: b.raw != null ? b.raw : null, agoValue: b.ago != null ? b.ago : null, agoTime: b.agoTime != null ? b.agoTime : null };
    }
    if (!pane.__jhiyZero && origAdd) {
      pane.__jhiyZero = true;
      try {
        var z = origAdd.call(api, { color: "rgba(120,123,134,.55)", lineWidth: 1, lineStyle: 2, lastValueVisible: false, priceLineVisible: false, crosshairMarkerVisible: false, autoscaleInfoProvider: function () { return null; } });
        z.setData(pts.filter(function (p) { return p.time != null; }).map(function (p) { return { time: p.time, value: 0 }; }));
      } catch (e) {}
    }
  }
  function wrapSeries(api, s, origAdd) {
    var pane = paneOf(api); if (!pane || !s || s.__jhiy) return s;
    var id = pane.getAttribute("data-oid"), mode = modeOf(id);
    headFor(pane);
    if (!mode) { delete state[id]; return s; }
    s.__jhiy = true;
    var setRaw = s.setData.bind(s), updRaw = s.update ? s.update.bind(s) : null, raw = [], pctFmt = false;
    function draw() {
      if (!raw.length || !raw.some(function (p) { return p && num(p.value); })) return setRaw(raw);
      if (isConstant(raw)) return setRaw(raw.map(function (p) { return { time: p.time }; }));
      var res = yoy(raw, mode);
      if (res.mode === "pct" && !pctFmt) { pctFmt = true; try { s.applyOptions({ priceFormat: { type: "custom", minMove: 0.01, formatter: function (v) { return (v >= 0 ? "+" : "") + v.toFixed(1) + "%"; } } }); } catch (e) {} }
      setRaw(res.pts);
      note(pane, mode, res, origAdd, api);
    }
    s.setData = function (data) { raw = Array.isArray(data) ? data.slice() : []; return draw(); };
    if (updRaw) s.update = function (pt) {
      if (!pt) return;
      var t = tsec(pt.time), n = raw.length, lt = n ? tsec(raw[n - 1].time) : NaN;
      if (n && t === lt) raw[n - 1] = pt; else raw.push(pt);
      return draw();
    };
    return s;
  }
  var patched = false;
  function patch(proto) {
    if (patched || !proto) return false;
    var names = ["addLineSeries", "addHistogramSeries", "addAreaSeries", "addBaselineSeries"], n = 0;
    names.forEach(function (nm) {
      var orig = proto[nm]; if (typeof orig !== "function" || orig.__jhiy) return;
      var f = function (opts) { var s = orig.apply(this, arguments); try { return wrapSeries(this, s, orig); } catch (e) { return s; } };
      f.__jhiy = true;
      try { proto[nm] = f; n++; } catch (e) {}
    });
    patched = n > 0;
    return patched;
  }
  function boot() {
    var ch = W.jhDeskChart; if (!ch) return false;
    var proto = Object.getPrototypeOf(ch);
    if (!patch(proto)) return false;
    /* indicator windows painted before this file loaded: draw again the ones with a year-ago pick */
    var m = modes();
    var on = Array.prototype.slice.call(document.querySelectorAll("#oscwrap .osc[data-oid]")).map(function (p) { return p.getAttribute("data-oid"); });
    var need = on.filter(function (id) { return m[id]; });
    if (need.length) repaint(need[0]);
    else on.forEach(function (id) { var p = document.querySelector('#oscwrap .osc[data-oid="' + id + '"]'); if (p) headFor(p); });
    return true;
  }

  W.JHIndYoY = { version: VERSION, yoy: yoy, yearBack: yearBack, isConstant: isConstant, modes: modes, setMode: function (id, m) { setMode(id, m); repaint(id); },
    state: function (id) { return id ? state[id] || null : JSON.parse(JSON.stringify(state)); }, patched: function () { return patched; } };
  if (typeof document === "undefined" || !document.getElementById) return;
  if (!boot()) { var tries = 0, iv = setInterval(function () { if (boot() || ++tries > 240) clearInterval(iv); }, 250); }
})();
