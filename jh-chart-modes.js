/* JustHodl chart views on every page (2026-12-11, Khalid: "add the functions percent change, yearly percentage
 * change to every chart on my system").
 * Puts a small "Value · % chg · YoY % · YoY chg" switch on each chart that plots values over dates, whatever library draws it:
 * Chart.js, ECharts, Plotly and lightweight-charts. chart.html has its own change views and is left alone.
 *   % chg  = change from the previous point, in percent
 *   YoY %  = change from the same date a year earlier (calendar-correct, from jh-chart-transforms.js)
 *   YoY chg = change from the same date a year earlier in the chart's own units (2026-12-17, Khalid: "Add percent
 *            change from a year ago to all charts"): for rates, spreads and series that cross zero, where a percent
 *            of a percent misleads. YoY % on a series with a value at or below zero switches itself to YoY chg.
 * A point with no honest base (the first point, or no value a year earlier) is left out, never filled in.
 * Charts that don't plot over dates (sectors, pies, scatter of two measures) get no switch. Values come from the
 * chart itself; nothing is fetched. */
(function () {
  "use strict";
  if (typeof window === "undefined" || window.__jhChartModes) return;
  window.__jhChartModes = { version: "1.2.0", charts: [] };
  var W = window, D = document, REG = W.__jhChartModes;
  var path = (location.pathname || "").toLowerCase();
  if (/(^|\/)chart\.html$/.test(path) || W.__jhNoChartModes) return;

  var MODES = [["v", "Value", "The values as the page shows them"], ["pch", "% chg", "Percent change from the previous point"], ["yoy", "YoY %", "Percent change from the same date a year earlier"], ["yoyd", "YoY chg", "Change from the same date a year earlier, in the chart's own units (rates, spreads, values that cross zero)"]];
  var T = W.JHChartTransforms || null;
  function needT(cb) {
    if (T) return cb();
    if (W.JHChartTransforms) { T = W.JHChartTransforms; return cb(); }
    var s = D.querySelector('script[data-jhcm-t]');
    if (!s) { s = D.createElement("script"); s.src = "/jh-chart-transforms.js?v=20261211"; s.setAttribute("data-jhcm-t", "1"); (D.head || D.documentElement).appendChild(s); }
    s.addEventListener("load", function () { T = W.JHChartTransforms; if (T) cb(); });
  }

  // ---------- dates ----------
  var MON = { jan: 0, feb: 1, mar: 2, apr: 3, may: 4, jun: 5, jul: 6, aug: 7, sep: 8, oct: 9, nov: 10, dec: 11 };
  function toSec(x) {
    if (x == null || x === "") return null;
    if (x instanceof Date) return isFinite(x.getTime()) ? x.getTime() / 1000 : null;
    if (typeof x === "object") { if (isFinite(x.year)) return Date.UTC(x.year, (x.month || 1) - 1, x.day || 1) / 1000; return null; }
    if (typeof x === "number") {
      if (!isFinite(x)) return null;
      if (x > 1e11) return x / 1000;            // milliseconds
      if (x > 3e8 && x < 5e9) return x;          // seconds
      if (x >= 1900 && x <= 2100 && Math.floor(x) === x) return Date.UTC(x, 0, 1) / 1000;
      return null;
    }
    var s = String(x).trim(), m;
    if (!/(19|20)\d\d/.test(s)) return null;    // a date label always carries a four-digit year
    if ((m = /^((?:19|20)\d\d)$/.exec(s))) return Date.UTC(+m[1], 0, 1) / 1000;
    if ((m = /^((?:19|20)\d\d)[-\/.](\d{1,2})$/.exec(s))) return Date.UTC(+m[1], +m[2] - 1, 1) / 1000;
    if ((m = /^((?:19|20)\d\d)[-\/.](\d{1,2})[-\/.](\d{1,2})(?:[T ].*)?$/.exec(s))) return Date.UTC(+m[1], +m[2] - 1, +m[3]) / 1000;
    if ((m = /^((?:19|20)\d\d)\s*[-\/ ]?\s*Q([1-4])$/i.exec(s)) || (m = /^Q([1-4])\s*[-\/ ]?\s*((?:19|20)\d\d)$/i.exec(s))) {
      var y = +(m[1].length === 4 ? m[1] : m[2]), q = +(m[1].length === 4 ? m[2] : m[1]);
      return Date.UTC(y, (q - 1) * 3, 1) / 1000;
    }
    if ((m = /^([A-Za-z]{3})[a-z]*\.?[\s\-']+((?:19|20)\d\d)$/.exec(s)) && MON[m[1].toLowerCase()] !== undefined) return Date.UTC(+m[2], MON[m[1].toLowerCase()], 1) / 1000;
    var t = Date.parse(s);
    return isFinite(t) ? t / 1000 : null;
  }
  // times for a series of x values, or null when it isn't a date series
  function timesOf(xs) {
    if (!xs || xs.length < 6) return null;
    var out = new Array(xs.length), ok = 0, i, t, up = 0, down = 0, prev = null;
    for (i = 0; i < xs.length; i++) {
      t = toSec(xs[i]); out[i] = t;
      if (t !== null) { ok++; if (prev !== null) { if (t > prev) up++; else if (t < prev) down++; } prev = t; }
    }
    if (ok < 6 || ok < xs.length * 0.9) return null;
    if (up < (up + down) * 0.9 && down < (up + down) * 0.9) return null;
    return out;
  }

  // ---------- the maths ----------
  var KEPT = 0;   // most points one series kept in the last redraw
  var ZX = false;   // set when YoY % met a value at or below zero in the last redraw
  var MIN_KEPT = 6;   // fewer than this (e.g. YoY on a one-year window) reads as a dot, not a line: show the values
  function num(v) { return v === null || v === undefined || v === "" ? NaN : +v; }
  // values aligned to times -> transformed values aligned the same way (null where there's no base)
  function changed(times, vals, mode) {
    var out = new Array(vals.length).fill(null), pts = [], byT = {}, i;
    for (i = 0; i < vals.length; i++) { var v = num(vals[i]); if (times[i] !== null && isFinite(v)) pts.push({ time: times[i], value: v, i: i }); }
    pts.sort(function (a, b) { return a.time - b.time; });
    if (mode === "yoy") pts.forEach(function (p) { if (p.value <= 0) ZX = true; });   // a percent of a base at or below zero means nothing
    T.change(pts, mode).forEach(function (p) { byT[p.time] = p; });
    var k = 0; pts.forEach(function (p) { var c = byT[p.time]; if (c) { out[p.i] = c.value; k++; } });
    if (k > KEPT) KEPT = k;
    return out;
  }
  function bases(times, closes, mode) {   // index -> base close (for OHLC series)
    var pts = [], byT = {}, out = {}, at = {}, i;
    for (i = 0; i < closes.length; i++) { var v = num(closes[i]); if (times[i] !== null && isFinite(v)) { pts.push({ time: times[i], value: v }); at[times[i]] = v; } }
    pts.sort(function (a, b) { return a.time - b.time; });
    T.change(pts, mode).forEach(function (p) { byT[p.time] = at[p.base_time]; });
    var k = 0; for (i = 0; i < closes.length; i++) if (times[i] !== null && byT[times[i]] !== undefined) { out[i] = byT[times[i]]; k++; }
    if (k > KEPT) KEPT = k;
    return out;
  }
  function pct(v, b) { return isFinite(v) && isFinite(b) && b !== 0 ? (v - b) / Math.abs(b) * 100 : null; }
  function fmtPct(v) { if (v === null || v === undefined || !isFinite(v)) return "–"; var a = Math.abs(v); return (v > 0 ? "+" : "") + v.toFixed(a >= 100 ? 0 : a >= 10 ? 1 : 2) + "%"; }
  function axisPct(v) { v = +v; if (!isFinite(v)) return ""; var a = Math.abs(v); return v.toFixed(a >= 100 || a === 0 ? 0 : a >= 10 ? 1 : 2).replace(/\.0+$/, "") + "%"; }
  function chgNum(v, axis) {
    var a = Math.abs(v), u = "", d;
    if (a >= 1e12) { v /= 1e12; u = "T"; } else if (a >= 1e9) { v /= 1e9; u = "B"; } else if (a >= 1e6) { v /= 1e6; u = "M"; } else if (a >= 1e4) { v /= 1e3; u = "K"; }
    a = Math.abs(v); d = a >= 100 || (axis && a === 0) ? 0 : a >= 10 ? 1 : 2;
    var t = v.toFixed(d); if (axis && t.indexOf(".") >= 0) t = t.replace(/0+$/, "").replace(/\.$/, ""); return t + u;
  }
  function fmtChg(v) { if (v === null || v === undefined || !isFinite(v)) return "–"; return (v > 0 ? "+" : "") + chgNum(+v, false); }
  function axisChg(v) { v = +v; return isFinite(v) ? chgNum(v, true) : ""; }
  // formats for a view: percent for % chg and YoY %, the chart's own units for YoY chg
  function FM(m) { return m === "yoyd" ? { pct: fmtChg, axis: axisChg, unit: "", label: "YoY chg" } : { pct: fmtPct, axis: axisPct, unit: "%", label: m === "yoy" ? "YoY %" : "% chg" }; }
  function plainNum(v) { v = +v; return isFinite(v) ? v.toLocaleString("en-US", { maximumFractionDigits: 2 }) : ""; }

  // ---------- the switch ----------
  var css = ".jhcm{position:absolute;z-index:6;display:flex;font:600 10.5px/1 system-ui,-apple-system,'Segoe UI',sans-serif;background:rgba(9,13,20,.78);border:1px solid rgba(148,163,184,.28);border-radius:6px;overflow:hidden;opacity:.55;transition:opacity .12s;user-select:none}" +
    ".jhcm:hover,.jhcm.act{opacity:1}.jhcm button{all:unset;cursor:pointer;padding:4px 7px;color:#9fb0c6;white-space:nowrap}.jhcm button:hover{color:#e6edf6;background:rgba(148,163,184,.14)}" +
    ".jhcm button.on{color:#06110a;background:#22c55e}.jhcm .jhcm-n{padding:4px 6px;color:#fbbf24;display:none}.jhcm.act .jhcm-n,.jhcm .jhcm-n.show{display:block}";
  function style() { if (!D.getElementById("jhcm-css")) { var st = D.createElement("style"); st.id = "jhcm-css"; st.textContent = css; (D.head || D.documentElement).appendChild(st); } }

  function Entry(kind, el, api) {
    // A page that rebuilds a chart in the same box (a pop-up opened again) gets one switch, not one per open.
    REG.charts = REG.charts.filter(function (c) { if (c.el === el && c.kind === kind) { if (c.ui) c.ui.remove(); c.ui = null; return false; } return true; });
    this.kind = kind; this.el = el; this.api = api; this.mode = "v"; this.ui = null; this.note = ""; REG.charts.push(this);
  }
  Entry.prototype.place = function () {
    var el = this.el, host = el.parentElement;
    if (!host || !el.isConnected) { if (this.ui) this.ui.remove(); this.ui = null; return; }
    if (!this.ui || this.ui.parentElement !== host) {
      style();
      if (W.getComputedStyle(host).position === "static") host.style.position = "relative";
      var ui = D.createElement("div"), self = this;
      ui.className = "jhcm"; ui.setAttribute("data-jhcm", this.kind);
      ui.innerHTML = MODES.map(function (m) { return '<button type="button" data-m="' + m[0] + '" title="' + m[2] + '">' + m[1] + "</button>"; }).join("") + '<span class="jhcm-n"></span>';
      ui.addEventListener("click", function (e) { var b = e.target.closest("button[data-m]"); if (b) { e.preventDefault(); e.stopPropagation(); self.set(b.getAttribute("data-m")); } });
      ["mousedown", "pointerdown", "touchstart", "wheel"].forEach(function (ev) { ui.addEventListener(ev, function (e) { e.stopPropagation(); }, { passive: true }); });
      if (this.ui) this.ui.remove();
      host.appendChild(ui); this.ui = ui; this.paint();
    }
    var top = el.offsetTop + (this.kind === "plotly" ? 30 : 4), right = host.clientWidth - (el.offsetLeft + el.offsetWidth) + 6;
    this.ui.style.top = Math.max(0, top) + "px"; this.ui.style.right = Math.max(0, right) + "px";
  };
  Entry.prototype.paint = function () {
    if (!this.ui) return;
    var m = this.mode;
    [].forEach.call(this.ui.querySelectorAll("button"), function (b) { b.classList.toggle("on", b.getAttribute("data-m") === m); });
    this.ui.classList.toggle("act", m !== "v");
    var n = this.ui.querySelector(".jhcm-n"); n.textContent = this.note; n.classList.toggle("show", !!this.note); n.title = this.note ? "Points with no value to compare with are left out" : "";
  };
  Entry.prototype.set = function (m) {
    var self = this;
    needT(function () {
      try {
        KEPT = 0; ZX = false;
        var note = self.api.apply(m) || "", zx = "";
        if (m === "yoy" && ZX) { KEPT = 0; note = self.api.apply("yoyd") || ""; m = "yoyd"; zx = "Has values at or below zero: change in its own units"; }
        if (m !== "v" && KEPT < MIN_KEPT) {   // e.g. YoY on a chart with less than a year of history: show the values again
          self.api.apply("v"); self.mode = "v";
          self.note = m === "yoy" || m === "yoyd" ? "Under a year of history" : "Not enough points";
          self.paint(); var me = self; clearTimeout(self._nt); self._nt = setTimeout(function () { me.note = ""; me.paint(); }, 4000);
          return;
        }
        self.note = zx; self.mode = m; void note;
        if (zx) { var me2 = self; clearTimeout(self._nt); self._nt = setTimeout(function () { me2.note = ""; me2.paint(); }, 5000); }
      } catch (e) { self.note = ""; self.mode = "v"; try { self.api.apply("v"); } catch (e2) {} }
      self.paint();
    });
  };
  Entry.prototype.tick = function () {
    if (!this.el.isConnected) { if (this.ui) this.ui.remove(); this.ui = null; return false; }
    this.place();
    if (this.mode !== "v" && this.api.stale && this.api.stale()) this.set(this.mode);   // the page redrew the chart with new data
    return true;
  };
  function big(el) { return el && el.offsetWidth >= 180 && el.offsetHeight >= 110; }

  // ---------- Chart.js ----------
  function chartjsAdapter(c) {
    var st = { orig: new Map(), ours: new Map(), fmt: null };
    function list() {
      var labels = c.data && c.data.labels, out = [];
      (c.data && c.data.datasets || []).forEach(function (ds) {
        var d = ds.data;
        if (!Array.isArray(d) || ds.type === "pie" || ds.type === "doughnut") return;
        if (st.ours.get(ds) !== d) st.orig.set(ds, d);   // the page set new data since we last touched it
        var o = st.orig.get(ds), xy = o.length && o[0] !== null && typeof o[0] === "object" && !Array.isArray(o[0]);
        var times = xy ? timesOf(o.map(function (p) { return p && (p.x !== undefined ? p.x : p.t); })) : timesOf(labels || []);
        if (times && (!xy && labels && labels.length >= o.length)) out.push({ ds: ds, o: o, times: times, xy: false });
        else if (times && xy) out.push({ ds: ds, o: o, times: times, xy: true });
      });
      return out;
    }
    function yScales(o) {
      var s = o && o.scales || {}, out = [];
      Object.keys(s).forEach(function (k) { var a = s[k]; if (a && (a.axis === "y" || /^y/i.test(k)) && a.type !== "category") out.push(a); });
      return out;
    }
    return {
      ok: function () { var t = c.config && c.config.type; return !/^(pie|doughnut|polarArea|radar|bubble)$/.test(t || "") && list().length > 0; },
      stale: function () { return (c.data.datasets || []).some(function (ds) { return st.ours.has(ds) && st.ours.get(ds) !== ds.data; }); },
      apply: function (m) {
        var L = list(), dropped = 0, total = 0;
        L.forEach(function (x) {
          if (m === "v") { x.ds.data = x.o; st.ours.delete(x.ds); return; }
          var vals = x.xy ? x.o.map(function (p) { return p && p.y; }) : x.o, nv = changed(x.times, vals, m), nd;
          nv.forEach(function (v, i) { if (isFinite(num(vals[i]))) { total++; if (v === null) dropped++; } });
          nd = x.xy ? x.o.map(function (p, i) { var q = Object.assign({}, p); q.y = nv[i]; return q; }) : nv;
          x.ds.data = nd; st.ours.set(x.ds, nd);
        });
        // Formatters go on the chart's own options (c.config.options), never on the resolved
        // c.options proxy: writing a proxy value back into it recurses without end.
        var o = (c.config && c.config.options) || {}, ys = yScales(o);
        if (m !== "v") {
          if (!st.fmt) {
            var pl = o.plugins = o.plugins || {}, tp = pl.tooltip = pl.tooltip || {}, cb = tp.callbacks = tp.callbacks || {};
            st.fmt = { ys: ys.map(function (a) { a.ticks = a.ticks || {}; return [a, a.ticks.callback]; }), cb: cb, tip: cb.label };
          }
          var fm = FM(m);
          st.fmt.ys.forEach(function (p) { p[0].ticks.callback = function (v) { return fm.axis(v); }; });
          st.fmt.cb.label = function (ctx) { return (ctx.dataset.label ? ctx.dataset.label + ": " : "") + fm.pct(ctx.parsed && ctx.parsed.y); };
        } else if (st.fmt) {
          st.fmt.ys.forEach(function (p) { if (p[1]) p[0].ticks.callback = p[1]; else delete p[0].ticks.callback; });
          if (st.fmt.tip) st.fmt.cb.label = st.fmt.tip; else delete st.fmt.cb.label;
          st.fmt = null;
        }
        c.update("none");
        return m !== "v" && dropped ? dropped + " left out" : "";
      }
    };
  }
  function scanChartjs() {
    var C = W.Chart; if (!C || !C.instances) return;
    var all = Array.isArray(C.instances) ? C.instances : Object.keys(C.instances).map(function (k) { return C.instances[k]; });
    all.forEach(function (c) {
      if (!c || c.__jhcm || !c.canvas || !c.canvas.isConnected || !big(c.canvas) || !c.options || !c.options.scales) return;
      var a = chartjsAdapter(c);
      try { if (!a.ok()) return; } catch (e) { return; }
      c.__jhcm = new Entry("chartjs", c.canvas, a);
    });
  }

  // ---------- ECharts ----------
  function echartsAdapter(inst) {
    var st = { orig: {}, fp: {}, fmt: null };
    function fp(d) { return d ? d.length + ":" + JSON.stringify(d[0]) + ":" + JSON.stringify(d[d.length - 1]) : ""; }
    function pair(p) { if (Array.isArray(p)) return p; if (p && typeof p === "object" && Array.isArray(p.value)) return p.value; return null; }
    function list() {
      var o = inst.getOption() || {}, xs = o.xAxis || [], out = [];
      (o.series || []).forEach(function (s, i) {
        if (!s || (s.type !== "line" && s.type !== "bar") || !Array.isArray(s.data) || s.data.length < 6) return;
        if (st.fp[i] !== fp(s.data)) { st.orig[i] = s.data; delete st.fp[i]; }
        var d = st.orig[i], ax = xs[s.xAxisIndex || 0] || {}, first = d.find(function (p) { return p != null; });
        if (pair(first) && pair(first).length >= 2) {
          var times = timesOf(d.map(function (p) { var q = pair(p); return q ? q[0] : null; }));
          if (times) out.push({ i: i, d: d, times: times, form: "pair" });
        } else if (Array.isArray(ax.data)) {
          var t2 = timesOf(ax.data.map(function (c) { return c && typeof c === "object" ? c.value : c; }));
          if (t2 && d.length <= t2.length) out.push({ i: i, d: d, times: t2, form: "cat" });
        }
      });
      return { o: o, L: out };
    }
    return {
      ok: function () { return list().L.length > 0; },
      stale: function () { var o = inst.getOption() || {}; return Object.keys(st.fp).some(function (i) { return st.fp[i] !== fp((o.series[i] || {}).data); }); },
      apply: function (m) {
        var r = list(), series = (r.o.series || []).map(function () { return {}; }), dropped = 0;
        r.L.forEach(function (x) {
          if (m === "v") { series[x.i] = { data: x.d }; delete st.fp[x.i]; return; }
          var vals = x.form === "pair" ? x.d.map(function (p) { var q = pair(p); return q ? q[1] : null; }) : x.d.map(function (p) { return p && typeof p === "object" ? p.value : p; });
          var nv = changed(x.times, vals, m);
          nv.forEach(function (v, i) { if (v === null && isFinite(num(vals[i]))) dropped++; });
          var nd = x.form === "pair" ? x.d.map(function (p, i) { var q = pair(p); return q ? [q[0], nv[i]] : p; }) : nv;
          series[x.i] = { data: nd }; st.fp[x.i] = fp(nd);
        });
        var ys = r.o.yAxis || [], tt = r.o.tooltip && r.o.tooltip[0];
        var opt = { series: series };
        if (m !== "v") {
          if (!st.fmt) st.fmt = { y: ys.map(function (a) { return a.axisLabel ? a.axisLabel.formatter : undefined; }), t: tt ? tt.valueFormatter : undefined };
          opt.yAxis = ys.map(function (a) { return a.type === "category" ? {} : { axisLabel: { formatter: FM(m).axis } }; });
          if (tt) opt.tooltip = { valueFormatter: FM(m).pct };
        } else if (st.fmt) {
          opt.yAxis = ys.map(function (a, i) { return a.type === "category" ? {} : { axisLabel: { formatter: st.fmt.y[i] || plainNum } }; });
          if (tt) opt.tooltip = { valueFormatter: st.fmt.t || plainNum };
          st.fmt = null;
        }
        inst.setOption(opt);
        r = null;
        return m !== "v" && dropped ? dropped + " left out" : "";
      }
    };
  }
  function scanEcharts() {
    var E = W.echarts; if (!E || !E.getInstanceByDom) return;
    [].forEach.call(D.querySelectorAll("[_echarts_instance_]"), function (el) {
      if (el.__jhcm || !big(el)) return;
      var inst = E.getInstanceByDom(el); if (!inst || inst.isDisposed && inst.isDisposed()) return;
      var a = echartsAdapter(inst);
      try { if (!a.ok()) return; } catch (e) { return; }
      el.__jhcm = new Entry("echarts", el, a);
    });
  }

  // ---------- Plotly ----------
  function plotlyAdapter(gd) {
    var st = { orig: {}, ours: {}, fmt: null };
    function list() {
      var out = [];
      (gd.data || []).forEach(function (tr, i) {
        var ty = tr.type || "scatter";
        if ((ty !== "scatter" && ty !== "bar" && ty !== "scattergl") || !tr.x || !tr.y || tr.orientation === "h") return;
        if (st.ours[i] !== tr.y) st.orig[i] = tr.y;
        var times = timesOf(Array.prototype.slice.call(tr.x));
        if (times) out.push({ i: i, y: Array.prototype.slice.call(st.orig[i]), times: times });
      });
      return out;
    }
    return {
      ok: function () { return list().length > 0; },
      stale: function () { return Object.keys(st.ours).some(function (i) { return gd.data[i] && gd.data[i].y !== st.ours[i]; }); },
      apply: function (m) {
        var L = list(), ys = [], idx = [], dropped = 0, P = W.Plotly;
        L.forEach(function (x) {
          var nv = m === "v" ? st.orig[x.i] : changed(x.times, x.y, m);
          if (m !== "v") nv.forEach(function (v, i) { if (v === null && isFinite(num(x.y[i]))) dropped++; });
          ys.push(nv); idx.push(x.i);
        });
        if (!idx.length) return "";
        P.restyle(gd, { y: ys }, idx);
        idx.forEach(function (i, k) { if (m === "v") delete st.ours[i]; else st.ours[i] = gd.data[i].y; });
        var lay = gd.layout || {}, axes = Object.keys(lay).filter(function (k) { return /^yaxis\d*$/.test(k); });
        if (!axes.length) axes = ["yaxis"];
        var rl = {};
        if (m !== "v") {
          if (!st.fmt) { st.fmt = {}; axes.forEach(function (k) { st.fmt[k] = lay[k] ? lay[k].ticksuffix || "" : ""; }); }
          axes.forEach(function (k) { rl[k + ".ticksuffix"] = FM(m).unit; });
        } else if (st.fmt) { axes.forEach(function (k) { rl[k + ".ticksuffix"] = st.fmt[k] || ""; }); st.fmt = null; }
        P.relayout(gd, rl);
        return m !== "v" && dropped ? dropped + " left out" : "";
      }
    };
  }
  function scanPlotly() {
    if (!W.Plotly || !W.Plotly.restyle) return;
    [].forEach.call(D.querySelectorAll(".js-plotly-plot"), function (gd) {
      if (gd.__jhcm || !big(gd)) return;
      var a = plotlyAdapter(gd);
      try { if (!a.ok()) return; } catch (e) { return; }
      gd.__jhcm = new Entry("plotly", gd, a);
    });
  }

  // ---------- lightweight-charts (needs this file loaded right after the library, before the page draws) ----------
  function lwTime(t) {
    if (typeof t === "number") return t;
    if (typeof t === "string") return toSec(t);
    if (t && typeof t === "object" && isFinite(t.year)) return Date.UTC(t.year, t.month - 1, t.day) / 1000;
    return null;
  }
  // The library's namespace can be frozen (its module build), so wrapped namespaces are tracked
  // here, never marked on the object, and a frozen one is swapped for a copy whose createChart is ours.
  var LW_DONE = typeof WeakSet === "function" ? new WeakSet() : null, LW_LIST = [];
  function lwSeen(o) { return LW_DONE ? LW_DONE.has(o) : LW_LIST.indexOf(o) >= 0; }
  function lwMark(o) { if (LW_DONE) LW_DONE.add(o); else LW_LIST.push(o); }
  function wrapLW(LW) {
    if (!LW || (typeof LW !== "object" && typeof LW !== "function") || lwSeen(LW) || typeof LW.createChart !== "function") return;
    lwMark(LW);
    var make = LW.createChart;
    function created(container) {
      var chart = make.apply(this, arguments), el = typeof container === "string" ? D.getElementById(container) : container;
      try { hookLW(chart, el); } catch (e) {}
      return chart;
    }
    try { LW.createChart = created; } catch (e) {}
    if (LW.createChart === created) return;
    var copy = {};
    for (var k in LW) { try { copy[k] = LW[k]; } catch (e) {} }
    Object.getOwnPropertyNames(LW).forEach(function (k) { if (!(k in copy)) { try { copy[k] = LW[k]; } catch (e) {} } });
    copy.createChart = created;
    lwMark(copy);
    try { W.LightweightCharts = copy; } catch (e) {}
  }
  function hookLW(chart, el) {
    var series = [], entry = null;
    function track(s, kind) {
      var rec = { s: s, kind: kind, orig: null, ours: null, fmt: undefined };
      var set = s.setData.bind(s), upd = s.update && s.update.bind(s);
      rec.set = set;
      s.setData = function (d) { rec.orig = d; rec.ours = null; set(d); if (entry && entry.mode !== "v") entry.set(entry.mode); else soon(); };
      if (upd) s.update = function (b) { if (rec.orig && b && b.time !== undefined) { var o = rec.orig.slice(), last = o[o.length - 1]; if (last && last.time === b.time) o[o.length - 1] = b; else o.push(b); rec.orig = o; } if (entry && entry.mode !== "v") { entry.set(entry.mode); } else upd(b); };
      series.push(rec);
      return s;
    }
    function soon() { if (!entry && el && rec0()) setTimeout(function () { if (!entry && big(el) && rec0()) entry = el.__jhcm = new Entry("lightweight", el, api); }, 0); }
    function rec0() { return series.some(function (r) { return r.kind !== "hist" && r.orig && r.orig.length >= 6; }); }
    ["addLineSeries", "addAreaSeries", "addBaselineSeries", "addCandlestickSeries", "addBarSeries", "addHistogramSeries"].forEach(function (fn) {
      if (typeof chart[fn] !== "function") return;
      var orig = chart[fn].bind(chart), kind = /Candle|Bar/.test(fn) && fn !== "addBarSeries" ? "ohlc" : fn === "addBarSeries" ? "ohlc" : fn === "addHistogramSeries" ? "hist" : "line";
      chart[fn] = function () { return track(orig.apply(null, arguments), kind); };
    });
    if (typeof chart.addSeries === "function") {   // lightweight-charts 5
      var add = chart.addSeries.bind(chart);
      chart.addSeries = function (def) { var nm = def && (def.type || def.name || "") + ""; var k = /Candle|Bar/i.test(nm) ? "ohlc" : /Hist/i.test(nm) ? "hist" : "line"; return track(add.apply(null, arguments), k); };
    }
    var api = {
      ok: rec0,
      apply: function (m) {
        var dropped = 0, onlyHist = !series.some(function (r) { return r.kind !== "hist"; });
        series.forEach(function (r) {
          if (!r.orig || (r.kind === "hist" && !onlyHist)) return;     // volume bars stay as they are
          var d = r.orig, times = d.map(function (b) { return lwTime(b.time); }), nd;
          if (m === "v") { r.set(d); r.ours = null; if (r.fmt !== undefined) { r.s.applyOptions({ priceFormat: r.fmt }); r.fmt = undefined; } return; }
          if (r.kind === "ohlc") {
            var b = bases(times, d.map(function (x) { return x.close; }), m);
            nd = [];
            d.forEach(function (x, i) { if (b[i] === undefined) { if (isFinite(num(x.close))) dropped++; return; } var dv = m === "yoyd" ? function (v, q) { return isFinite(v) && isFinite(q) ? v - q : null; } : pct; nd.push({ time: x.time, open: dv(x.open, b[i]), high: dv(x.high, b[i]), low: dv(x.low, b[i]), close: dv(x.close, b[i]) }); });
            nd = nd.filter(function (x) { return x.close !== null && x.open !== null && x.high !== null && x.low !== null; });
          } else {
            var vals = d.map(function (x) { return x.value; }), nv = changed(times, vals, m);
            nd = [];
            d.forEach(function (x, i) { if (nv[i] === null) { if (isFinite(num(x.value))) dropped++; return; } var q = Object.assign({}, x); q.value = nv[i]; nd.push(q); });
          }
          if (r.fmt === undefined) { try { r.fmt = r.s.options().priceFormat; } catch (e) { r.fmt = { type: "price" }; } }
          r.s.applyOptions({ priceFormat: { type: "custom", formatter: FM(m).axis, minMove: 0.01 } });
          r.set(nd); r.ours = nd;
        });
        return m !== "v" && dropped ? dropped + " left out" : "";
      }
    };
  }
  wrapLW(W.LightweightCharts);

  // ---------- charts the site draws itself ----------
  // A page's own renderer hands a chart over with
  //   (window.__jhcmQ = window.__jhcmQ || []).push([element, { x: [dates], series: [[values], ...], draw: function (ys, mode) {...} }]);
  // draw gets the series to show (aligned with x, null where a point has no base) and the mode ("v", "pch", "yoy"),
  // and redraws the chart in place. Pushing again for the same element (a refresh) keeps the chosen view.
  function specAdapter(el) {
    return {
      apply: function (m) {
        var sp = el.__jhcmSpec, dropped = 0;
        if (!sp) return "";
        var times = timesOf(sp.x);
        if (!times) return "";
        var ys = m === "v" ? sp.series : sp.series.map(function (y) {
          var nv = changed(times, y, m);
          nv.forEach(function (v, i) { if (v === null && isFinite(num(y[i]))) dropped++; });
          return nv;
        });
        el.__jhcmDrawing = true;
        try {
          if (typeof sp.draw === "function") sp.draw(ys, m, FM(m));
          else ownDraw(el, sp, times, ys, m);
        } finally { el.__jhcmDrawing = false; }
        return m !== "v" && dropped ? dropped + " left out" : "";
      }
    };
  }
  // A renderer that hands over only { x, series } (no draw) keeps its own chart for Value; for % chg and YoY % the
  // page's chart (the first svg in the element, or spec.svg) is set aside and this standard line chart takes its
  // place, at the same size, until Value is chosen again. The page's own chart and its handlers stay untouched.
  var PAL = ["#22d3ee", "#f59e0b", "#a78bfa", "#34d399", "#f472b6", "#60a5fa", "#f87171"];
  function esc(t) { return String(t).replace(/[&<>"]/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]; }); }
  function iso(t) { return new Date(t * 1000).toISOString().slice(0, 10); }
  function ownDraw(el, sp, times, ys, m) {
    var fm = FM(m), fmtPct = fm.pct, axisPct = fm.axis;
    var tgt = sp.svg && sp.svg.isConnected ? sp.svg : null, old = el.querySelector(":scope > .jhcm-own");
    if (!tgt) { var c = el.querySelectorAll("svg"); for (var k = 0; k < c.length; k++) if (!c[k].closest(".jhcm-own") && !c[k].closest(".jhcm")) { tgt = c[k]; break; } }
    if (old) old.remove();
    if (m === "v") { if (tgt && tgt.__jhcmHid) { tgt.style.display = tgt.__jhcmHid === "-" ? "" : tgt.__jhcmHid; tgt.__jhcmHid = null; } return; }
    if (!tgt) return;
    var vb = tgt.viewBox && tgt.viewBox.baseVal, Wd = vb && vb.width ? vb.width : (tgt.clientWidth || 800), Ht = vb && vb.height ? vb.height : (tgt.clientHeight || 240);
    var shownH = tgt.getBoundingClientRect().height || Ht;
    if (!tgt.__jhcmHid) tgt.__jhcmHid = tgt.style.display || "-";
    var names = sp.names || [], cols = sp.colors || [], small = Ht < 140;
    var fs = Math.max(9, Math.min(13, Wd / 90)), pl = fs * 4.6, pr = fs * 1.2, pt = small ? fs * 1.6 : fs * 2.2, pb = fs * 2.1;
    var lo = Infinity, hi = -Infinity, t0 = Infinity, t1 = -Infinity, i, j;
    ys.forEach(function (y) { y.forEach(function (v, i) { if (v !== null && isFinite(v) && times[i] !== null) { lo = Math.min(lo, v); hi = Math.max(hi, v); t0 = Math.min(t0, times[i]); t1 = Math.max(t1, times[i]); } }); });
    if (!isFinite(lo)) return;
    lo = Math.min(lo, 0); hi = Math.max(hi, 0); if (hi === lo) { hi += 1; lo -= 1; }
    var nt = small ? 2 : 4, raw = (hi - lo) / nt, mag = Math.pow(10, Math.floor(Math.log10(raw))), stp = [1, 2, 2.5, 5, 10].map(function (f) { return f * mag; }).filter(function (f) { return f >= raw; })[0];
    lo = Math.floor(lo / stp) * stp; hi = Math.ceil(hi / stp) * stp; nt = Math.round((hi - lo) / stp);
    if (t1 === t0) t1 = t0 + 86400;
    var pw = Wd - pl - pr, ph = Ht - pt - pb;
    var X = function (t) { return pl + (t - t0) / (t1 - t0) * pw; }, Y = function (v) { return pt + ph - (v - lo) / (hi - lo) * ph; };
    var g = [], tx = 'font-size="' + fs.toFixed(1) + '" font-family="ui-monospace,Menlo,Consolas,monospace" fill="#8b98a9"';
    for (i = 0; i <= nt; i++) { var v = lo + stp * i, yy = Y(v).toFixed(1); g.push('<line x1="' + pl + '" x2="' + (Wd - pr) + '" y1="' + yy + '" y2="' + yy + '" stroke="rgba(148,163,184,.10)"/><text x="' + (pl - 5) + '" y="' + yy + '" ' + tx + ' text-anchor="end" dominant-baseline="middle">' + axisPct(v) + "</text>"); }
    var y0 = new Date(t0 * 1000).getUTCFullYear(), y1 = new Date(t1 * 1000).getUTCFullYear(), span = y1 - y0, step = span > 40 ? 10 : span > 16 ? 5 : span > 7 ? 2 : 1;
    if (span >= 1) { for (var yr = y0 + 1; yr <= y1; yr++) { if (yr % step) continue; var xx = X(Date.UTC(yr, 0, 1) / 1000); if (xx < pl + 8 || xx > Wd - pr - 8) continue; g.push('<line x1="' + xx.toFixed(1) + '" x2="' + xx.toFixed(1) + '" y1="' + pt + '" y2="' + (pt + ph) + '" stroke="rgba(148,163,184,.07)"/><text x="' + xx.toFixed(1) + '" y="' + (Ht - fs * 0.6).toFixed(1) + '" ' + tx + ' text-anchor="middle">' + yr + "</text>"); } }
    else { g.push('<text x="' + pl + '" y="' + (Ht - fs * 0.6).toFixed(1) + '" ' + tx + '>' + iso(t0) + '</text><text x="' + (Wd - pr) + '" y="' + (Ht - fs * 0.6).toFixed(1) + '" ' + tx + ' text-anchor="end">' + iso(t1) + "</text>"); }
    g.push('<line x1="' + pl + '" x2="' + (Wd - pr) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="rgba(148,163,184,.45)" stroke-dasharray="3,3"/>');
    var order = times.map(function (t, i) { return i; }).filter(function (i) { return times[i] !== null; }).sort(function (a, b) { return times[a] - times[b]; });
    var lastTxt = [];
    ys.forEach(function (y, si) {
      var d = "", pen = false, col = cols[si] || PAL[si % PAL.length], last = null;
      order.forEach(function (i) { var v = y[i]; if (v === null || !isFinite(v)) { pen = false; return; } d += (pen ? "L" : "M") + X(times[i]).toFixed(1) + " " + Y(v).toFixed(1); pen = true; last = i; });
      if (!d) return;
      g.push('<path d="' + d + '" fill="none" stroke="' + col + '" stroke-width="' + (small ? 1.3 : 1.7) + '" stroke-linejoin="round"/>');
      g.push('<circle cx="' + X(times[last]).toFixed(1) + '" cy="' + Y(y[last]).toFixed(1) + '" r="' + (small ? 2.2 : 3) + '" fill="' + col + '"/>');
      lastTxt.push('<tspan fill="' + col + '">' + esc((names[si] ? names[si] + " " : "") + fmtPct(y[last])) + "</tspan>");
    });
    var label = fm.label + (sp.label ? " · " + sp.label : "");
    g.push('<text x="' + pl + '" y="' + (fs * 1.2).toFixed(1) + '" ' + tx + '>' + esc(label) + "  " + lastTxt.join("  ") + "</text>");
    g.push('<line class="jhcm-cx" y1="' + pt + '" y2="' + (pt + ph) + '" stroke="rgba(226,232,240,.35)" style="display:none"/><rect class="jhcm-ov" x="' + pl + '" y="' + pt + '" width="' + pw + '" height="' + ph + '" fill="transparent"/>');
    var box = D.createElement("div");
    box.className = "jhcm-own"; box.style.cssText = "position:relative;width:100%";
    box.innerHTML = '<svg viewBox="0 0 ' + Wd + " " + Ht + '" width="100%" preserveAspectRatio="none" style="display:block;width:100%;height:' + Math.round(shownH) + 'px">' + g.join("") + '</svg><div class="jhcm-tip" style="position:absolute;display:none;pointer-events:none;background:rgba(9,13,20,.92);border:1px solid rgba(148,163,184,.35);border-radius:5px;padding:4px 7px;font:11px ui-monospace,Menlo,Consolas,monospace;color:#e6edf6;white-space:nowrap;z-index:7"></div>';
    tgt.parentNode.insertBefore(box, tgt.nextSibling);
    tgt.style.display = "none";
    var svg = box.firstChild, ov = svg.querySelector(".jhcm-ov"), cx = svg.querySelector(".jhcm-cx"), tip = box.lastChild;
    ov.addEventListener("mousemove", function (ev) {
      var r = svg.getBoundingClientRect(), sx = (ev.clientX - r.left) / r.width * Wd, t = t0 + (sx - pl) / pw * (t1 - t0), best = -1, bd = Infinity;
      order.forEach(function (i) { var dd = Math.abs(times[i] - t); if (dd < bd) { bd = dd; best = i; } });
      if (best < 0) return;
      var px = X(times[best]); cx.setAttribute("x1", px); cx.setAttribute("x2", px); cx.style.display = "";
      tip.innerHTML = "<b>" + iso(times[best]) + "</b> " + ys.map(function (y, si) { return '<span style="color:' + (cols[si] || PAL[si % PAL.length]) + '">' + esc(names[si] ? names[si] + " " : "") + fmtPct(y[best]) + "</span>"; }).join(" ");
      tip.style.display = "block"; tip.style.left = Math.min(r.width - tip.offsetWidth - 4, Math.max(0, px / Wd * r.width + 10)) + "px"; tip.style.top = (fs * 1.6 / Ht * r.height) + "px";
    });
    ov.addEventListener("mouseleave", function () { cx.style.display = "none"; tip.style.display = "none"; });
  }
  function takeSpecs() {
    var q = W.__jhcmQ;
    if (!q || !q.length) return;
    W.__jhcmQ = [];
    q.forEach(function (it) {
      var el = it && it[0], sp = it && it[1];
      if (!el || !sp || !Array.isArray(sp.x) || !Array.isArray(sp.series) || el.__jhcmDrawing) return;
      if (!timesOf(sp.x)) return;
      el.__jhcmSpec = sp;
      if (!el.__jhcm) el.__jhcm = new Entry("site", el, specAdapter(el));
      else if (el.__jhcm.mode !== "v") el.__jhcm.set(el.__jhcm.mode);
    });
  }
  W.JHChartModes = { register: function (el, spec) { (W.__jhcmQ = W.__jhcmQ || []).push([el, spec]); takeSpecs(); }, toSec: toSec };

  // ---------- keep looking: pages draw and redraw charts at any time ----------
  function scan() {
    try { takeSpecs(); } catch (e) {}
    try { scanChartjs(); } catch (e) {}
    try { scanEcharts(); } catch (e) {}
    try { scanPlotly(); } catch (e) {}
    try { wrapLW(W.LightweightCharts); } catch (e) {}
    REG.charts = REG.charts.filter(function (c) { try { return c.tick(); } catch (e) { return false; } });
  }
  REG.scan = scan;
  REG.toSec = toSec; REG.timesOf = timesOf;
  if (D.readyState === "loading") D.addEventListener("DOMContentLoaded", function () { setTimeout(scan, 300); });
  else setTimeout(scan, 300);
  setInterval(function () { if (!D.hidden) scan(); }, 2500);
  W.addEventListener("resize", function () { REG.charts.forEach(function (c) { try { c.place(); } catch (e) {} }); });
})();
