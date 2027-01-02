// The chart itself: lightweight-charts underneath, our own ink (drawings, zones, pattern lines) on top.
import { createChart, CandlestickSeries, BarSeries, LineSeries, AreaSeries, BaselineSeries, HistogramSeries, createSeriesMarkers, CrosshairMode, LineStyle } from 'lightweight-charts';
import patterns from 'desk/shared/chart-patterns';
import { sma, ema, boll, rsi, macd, vwap, yoy, copp, zToDate, yoyZ, heikin, against, launchFit, rocSet, riskMom } from './lib/maths.js';

export const C = { up: '#2fdb93', dn: '#ff6076', gold: '#ffc145', tx: '#a7aec2', line: '#1c2130', blue: '#5aa2ff', violet: '#b08cff', cyan: '#4fd3e8' };
export const STYLES = [['candle', 'Candles'], ['hollow', 'Hollow candles'], ['heikin', 'Heikin-Ashi'], ['bars', 'Bars'], ['line', 'Line'], ['area', 'Area']];
// Coppock (Copp) beside the year change, as on chart.html (Khalid, 2026-12-27: "add a permanent icon for copp next to yoy and %yoy")
// Z-score and YoY Z-score against their own history to date after Copp (Khalid, 2026-12-28)
export const VIEWS = [['px', 'Price'], ['yoy', 'Change from a year ago'], ['cop', 'Coppock curve (Copp)'], ['zs', 'Z-score vs own history'], ['yzs', 'YoY Z-score vs own history'], ['pct', '% change on screen']];
const TURN = (v) => v === 'yoy' || v === 'cop' || v === 'zs' || v === 'yzs';
const TURN_OF = { yoy, cop: copp, zs: zToDate, yzs: yoyZ };
export const INDS = [
  ['vol', 'Volume'], ['ma', 'Averages 20, 50, 200'], ['ema', 'Fast averages 9, 21'], ['bb', 'Bollinger bands'], ['vwap', 'VWAP'], ['pat', 'Chart patterns'],
  ['rsi', 'RSI'], ['macd', 'MACD'], ['rs', 'Strength vs S&P 500'],
  // 2027-01-02: the two best-ranked of the percent-change tools added beside Copp on chart.html
  ['rocs', 'ROC set (1, 3, 6, 12 months)'], ['ram', 'Risk-adjusted momentum'],
];
const hour = (t) => new Date(t * 1000).toLocaleTimeString('en-US', { timeZone: 'UTC', hour: 'numeric', ...(t % 3600 ? { minute: '2-digit' } : {}) });
const LOWER = ['rsi', 'macd', 'rs', 'rocs', 'ram'];
const off = { priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false };

export class Chart {
  constructor(el, ink, { onMove, onInk } = {}) {
    this.el = el; this.ink = ink; this.onMove = onMove || (() => {}); this.onInk = onInk || (() => {});
    this.c = createChart(el, {
      autoSize: true,
      layout: { background: { color: 'transparent' }, textColor: C.tx, fontFamily: 'Geist, sans-serif', fontSize: 12, attributionLogo: false, panes: { separatorColor: '#1c2130', separatorHoverColor: '#282e40' } },
      grid: { vertLines: { visible: false }, horzLines: { color: 'rgba(255,255,255,.045)' } },
      rightPriceScale: { borderVisible: false, scaleMargins: { top: 0.08, bottom: 0.06 } },
      timeScale: { borderVisible: false, rightOffset: 4, minBarSpacing: 0.4 },
      crosshair: { mode: CrosshairMode.Normal, vertLine: { color: '#565b65', width: 1, style: LineStyle.Dashed, labelBackgroundColor: '#282e40' }, horzLine: { color: '#565b65', width: 1, style: LineStyle.Dashed, labelBackgroundColor: '#282e40' } },
      kineticScroll: { touch: true, mouse: false }, handleScale: { axisPressedMouseMove: { time: true, price: true } },
      trackingMode: { exitMode: 0 },
    });
    this.series = []; this.bars = []; this.shapes = []; this.pat = null; this.sel = null; this.tool = null; this.color = C.gold;
    this.c.subscribeCrosshairMove((p) => { const i = p && p.time != null && p.point ? this.indexOf(p.time) : -1; 
      // A reading belongs to a finger that is down. The phone also sends a made-up mouse after every tap, and that one leaves no reading.
      if (i >= 0 && !this.down) { clearTimeout(this.wipe); this.wipe = setTimeout(() => this.c && !this.over && this.c.clearCrosshairPosition(), 0); return; }
      this.onMove(i >= 0 ? this.view[i] || null : null, i, i > 0 ? this.view[i - 1] : null); });
    el.addEventListener('pointerdown', () => { this.down = true; }, { passive: true, capture: true });
    for (const e of ['pointerup', 'pointercancel']) window.addEventListener(e, this.lift = this.lift || (() => { if (!this.down) return; this.down = false; setTimeout(() => { if (this.over || this.down) return; this.c.clearCrosshairPosition(); this.onMove(null, -1); }, 0); }), { passive: true, capture: true });
    // Our ink follows the library's chart: looked at while something moves and a little after, then the phone rests.
    this.loop = () => { this.paint(); this.raf = performance.now() < this.until ? requestAnimationFrame(this.loop) : 0; };
    this.stir = (ms) => { this.until = Math.max(this.until || 0, performance.now() + (typeof ms === 'number' ? ms : 2500)); if (!this.raf) this.raf = requestAnimationFrame(this.loop); };
    for (const e of ['pointerdown', 'pointermove', 'pointerup', 'wheel', 'touchmove', 'touchend']) el.addEventListener(e, this.stir, { passive: true, capture: true });
    this.ro = new ResizeObserver(() => this.stir(600)); this.ro.observe(el);
    this.c.timeScale().subscribeVisibleLogicalRangeChange(() => this.stir(500));
    this.hold();
  }
  gone() { this.over = true; for (const e of ['pointerup', 'pointercancel']) window.removeEventListener(e, this.lift, { capture: true }); cancelAnimationFrame(this.raf); this.until = 0; this.stir = () => {}; this.ro.disconnect(); this.c.remove(); }

  // times are sorted, so a drawing keeps its place when the bars behind it change
  indexOf(t) { const b = this.view || []; let lo = 0, hi = b.length - 1; while (lo <= hi) { const m = (lo + hi) >> 1; if (b[m].time === t) return m; b[m].time < t ? lo = m + 1 : hi = m - 1; } return -1; }
  logical(t) {
    const b = this.view; if (!b || !b.length) return 0;
    if (t <= b[0].time) return (t - b[0].time) / this.step();
    if (t >= b[b.length - 1].time) return b.length - 1 + (t - b[b.length - 1].time) / this.step();
    let lo = 0, hi = b.length - 1;
    while (hi - lo > 1) { const m = (lo + hi) >> 1; b[m].time <= t ? lo = m : hi = m; }
    return lo + (t - b[lo].time) / (b[hi].time - b[lo].time);
  }
  step() { const b = this.view, n = b.length; return n > 30 ? (b[n - 1].time - b[n - 31].time) / 30 : n > 1 ? (b[n - 1].time - b[0].time) / (n - 1) : 86400; }
  timeAt(l) { const b = this.view, n = b.length; if (l <= 0) return b[0].time + l * this.step(); if (l >= n - 1) return b[n - 1].time + (l - n + 1) * this.step(); const i = Math.floor(l); return b[i].time + (l - i) * (b[i + 1].time - b[i].time); }
  // the library places whole bars only (a place between two answers 0), so what lies between is measured here
  xAt(l) { const ts = this.c.timeScale(), i = Math.floor(l), a = ts.logicalToCoordinate(i); if (a == null || l === i) return a; const b = ts.logicalToCoordinate(i + 1); return b == null ? a : a + (b - a) * (l - i); }
  xy(p) { const x = this.xAt(this.logical(p.t)), y = this.main.priceToCoordinate(p.p); return x == null || y == null ? null : [x, y]; }
  at(x, y) { const l = this.c.timeScale().coordinateToLogical(x), p = this.main.coordinateToPrice(y); return l == null || p == null ? null : { t: this.timeAt(this.frac(x, l)), p }; }
  frac(x, l) { const ts = this.c.timeScale(), i = Math.round(l), a = ts.logicalToCoordinate(i), b = ts.logicalToCoordinate(i + 1); return a == null || b == null || a === b ? l : i + (x - a) / (b - a); }

  set({ bars, style = 'candle', view = 'px', log = false, inv = false, inds = [], bench = [], compare = [], daily = true, span, keep }) {
    const before = keep && this.view && this.view.length ? this.c.timeScale().getVisibleLogicalRange() : null, had = this.view ? this.view.length : 0;
    for (const s of this.series) this.c.removeSeries(s);
    this.series = []; this.pat = null; this.c.clearCrosshairPosition();
    while (this.c.panes().length > 1) this.c.removePane(this.c.panes().length - 1);
    this.bars = bars; this.kind = view; this.off = null;
    const add = (T, o, pane = 0) => { const s = this.c.addSeries(T, o, pane); this.series.push(s); return s; };
    const cl = bars.map((b) => b.close), big = Math.max(...cl.slice(-300).map(Math.abs), 0), prec = big >= 1 || !big ? 2 : big >= 0.01 ? 4 : 6;
    const fmt = { type: 'custom', minMove: 10 ** -prec, formatter: (v) => (Math.abs(v) >= 1000 ? Math.round(v).toLocaleString('en-US') : v.toFixed(prec)) };
    this.c.applyOptions({ timeScale: { timeVisible: !daily, secondsVisible: false, tickMarkFormatter: (t, k) => (k < 3 ? null : hour(t)) }, localization: { timeFormatter: (t) => new Date(t * 1000).toLocaleDateString('en-US', { timeZone: 'UTC', month: 'short', day: 'numeric', ...(daily ? { year: 'numeric' } : {}) }) + (daily ? '' : ', ' + hour(t)) } });
    this.c.priceScale('right').applyOptions({ mode: view === 'pct' || (compare.length && !TURN(view)) ? 2 : (log || (!span && !compare.length && cl.length && Math.min(...cl) > 0 && Math.max(...cl) / Math.min(...cl) > 12)) && view === 'px' ? 1 : 0, autoScale: true, invertScale: !!inv });   // 2026-12-28 Invert scale (Khalid: "Also add invert chart tool to my chart")
    this.view = TURN(view) ? TURN_OF[view](bars).map((x) => ({ ...x, open: x.value, high: x.value, low: x.value, close: x.value })) : style === 'heikin' ? heikin(bars) : bars;
    const v = this.view;
    if (TURN(view)) {
      this.main = add(BaselineSeries, { baseValue: { type: 'price', price: 0 }, topLineColor: C.up, bottomLineColor: C.dn, topFillColor1: 'rgba(47,219,147,.28)', topFillColor2: 'rgba(47,219,147,.02)', bottomFillColor1: 'rgba(255,96,118,.02)', bottomFillColor2: 'rgba(255,96,118,.28)', lineWidth: 2, priceFormat: { type: 'custom', formatter: (x) => (x > 0 ? '+' : '') + (view === 'zs' || view === 'yzs' ? x.toFixed(2) : x.toFixed(1)) + (view === 'yoy' ? '%' : ''), minMove: view === 'zs' || view === 'yzs' ? 0.01 : 0.1 } });
      this.main.setData(v.map((b) => ({ time: b.time, value: b.close })));
      // launch years that dwarf the rest stay off the scale, and the legend names them (launchFit in maths.js)
      const pts = v.map((b) => ({ time: b.time, value: b.close }));
      this.main.applyOptions({ autoscaleInfoProvider: (base) => { const r = base(); let vr = null; try { vr = this.c.timeScale().getVisibleRange(); } catch (e) { /* not drawn yet */ }
        const f = launchFit(pts, vr ? vr.from : -Infinity, vr ? vr.to : Infinity); return f && r ? { priceRange: { minValue: f.lo, maxValue: f.hi }, margins: r.margins } : r; } });
      this.off = launchFit(pts, span || -Infinity);
      if (view === 'zs' || view === 'yzs') for (const lv of [-2, 2]) this.main.createPriceLine({ price: lv, color: 'rgba(255,193,69,.6)', lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: '' });
    } else if (style === 'line' || style === 'area' || compare.length) {
      this.main = style === 'area' && !compare.length ? add(AreaSeries, { lineColor: C.gold, topColor: 'rgba(255,193,69,.32)', bottomColor: 'rgba(255,193,69,0)', lineWidth: 2, priceFormat: fmt }) : add(LineSeries, { color: C.gold, lineWidth: 2, priceFormat: fmt });
      this.main.setData(v.map((b) => ({ time: b.time, value: b.close })));
    } else if (style === 'bars') { this.main = add(BarSeries, { upColor: C.up, downColor: C.dn, thinBars: false, priceFormat: fmt }); this.main.setData(v); }
    else { this.main = add(CandlestickSeries, { upColor: style === 'hollow' ? 'rgba(0,0,0,0)' : C.up, downColor: C.dn, borderUpColor: C.up, borderDownColor: C.dn, wickUpColor: C.up, wickDownColor: C.dn, priceFormat: fmt }); this.main.setData(v); }

    this.legend = [];
    const has = (k) => inds.includes(k), line = (vals, color, w = 1, pane = 0, o = {}) => { const s = add(LineSeries, { color, lineWidth: w, ...off, ...o }, pane); s.setData(vals); return s; };
    const from = (arr) => arr.map((x, i) => (x == null ? null : { time: bars[i].time, value: x })).filter(Boolean);
    if (!TURN(view)) {
      if (has('vol') && bars.some((b) => b.value)) {
        const s = add(HistogramSeries, { priceScaleId: 'vol', priceFormat: { type: 'volume' }, ...off });
        this.c.priceScale('vol').applyOptions({ scaleMargins: { top: 0.84, bottom: 0 } });
        s.setData(bars.map((b) => ({ time: b.time, value: b.value || 0, color: b.close >= b.open ? 'rgba(47,219,147,.32)' : 'rgba(255,96,118,.32)' })));
      }
      // inside the day the long averages lie far away: they may not squeeze the price
      const calm = daily ? {} : { autoscaleInfoProvider: () => null };
      if (has('ma')) for (const [n, col] of daily ? [[20, C.cyan], [50, C.gold], [200, C.violet]] : [[20, C.cyan], [50, C.gold]]) { const m = sma(cl, n); if (m[m.length - 1] != null) { line(from(m), col, 1, 0, calm); this.legend.push([`Average ${n}`, col, m[m.length - 1]]); } }
      if (has('ema')) for (const [n, col] of [[9, '#7fd1ae'], [21, '#f29b8b']]) { const m = ema(cl, n); line(from(m), col, 1, 0, calm); this.legend.push([`Fast ${n}`, col, m[m.length - 1]]); }
      if (has('bb')) { const b = boll(cl); for (const k of [0, 2]) line(from(b.map((x) => x && x[k])), 'rgba(90,162,255,.75)', 1); line(from(b.map((x) => x && x[1])), 'rgba(90,162,255,.4)', 1, 0, { lineStyle: 2 }); }
      if (has('vwap') && !daily) line(from(vwap(bars)), '#fff', 1, 0, { lineStyle: 2 });
      compare.forEach((k, i) => { const col = [C.cyan, C.violet, '#f29b8b'][i % 3]; line(k.bars.map((b) => ({ time: b.time, value: b.close })), col, 2); this.legend.push([k.name, col, null]); });
      if (has('pat') && daily) { try { const d = bars.slice(-900), t0 = d[Math.max(0, d.length - 130)].time; let r = patterns.detect(d); this.pat = r = { ...r, zones: r.zones.filter((z) => z.t1 >= t0).slice(-2), shapes: r.shapes.filter((s) => s.pts[s.pts.length - 1].t >= t0).slice(-3), lines: r.lines.filter((l) => l.t1 >= t0).slice(-5) }; createSeriesMarkers(this.main, r.markers.filter((m) => m.text).slice(-4).map((m, i, l) => ({ ...m, text: i === l.length - 1 ? m.text : '', size: 0.8 }))); } catch (e) { this.pat = null; } }
    }
    let pane = 1;
    for (const k of LOWER.filter(has)) {
      const sc = { priceFormat: { type: 'price', precision: 1, minMove: 0.1 } };
      if (k === 'rsi' && bars.length > 15) { const s = line(from(rsi(cl)), C.violet, 1.5, pane, { ...sc, lastValueVisible: true }); for (const p of [30, 70]) s.createPriceLine({ price: p, color: '#3a4159', lineWidth: 1, lineStyle: 2, axisLabelVisible: false, title: p === 70 ? 'RSI' : '' }); }
      else if (k === 'macd' && bars.length > 35) { const m = macd(cl), pf = { priceFormat: fmt }; const h = add(HistogramSeries, { ...off, ...pf }, pane); h.setData(m.map((x, i) => (x ? { time: bars[i].time, value: x[2], color: x[2] >= 0 ? 'rgba(47,219,147,.55)' : 'rgba(255,96,118,.55)' } : null)).filter(Boolean)); line(from(m.map((x) => x && x[0])), C.blue, 1, pane, pf); line(from(m.map((x) => x && x[1])), C.gold, 1, pane, pf); }
      else if (k === 'rs' && bench.length) { const s = line(against(bars, bench, span), C.gold, 1.5, pane, { ...sc, lastValueVisible: true }); s.createPriceLine({ price: 100, color: '#3a4159', lineWidth: 1, lineStyle: 2, axisLabelVisible: false, title: 'vs S&P 500' }); }
      else if ((k === 'rocs' || k === 'ram') && bars.length > 140) {
        // the line, and at the foot of its window a strip that is green while the state is up and red while it is down (never on the price)
        const r = (k === 'rocs' ? rocSet : riskMom)(bars), s = line(r.map((x, i) => (x.v == null ? null : { time: bars[i].time, value: x.v })).filter(Boolean), k === 'rocs' ? C.gold : C.violet, 1.5, pane, { priceFormat: { type: 'price', precision: 2, minMove: 0.01 }, lastValueVisible: true });
        for (const p of k === 'rocs' ? [0] : [0.5, -0.5]) s.createPriceLine({ price: p, color: '#3a4159', lineWidth: 1, lineStyle: 2, axisLabelVisible: false, title: '' });
        const h = add(HistogramSeries, { ...off, priceScaleId: 'strip' + k }, pane); this.c.priceScale('strip' + k, pane).applyOptions({ scaleMargins: { top: 0.9, bottom: 0 }, visible: false });
        h.setData(r.map((x, i) => ({ time: bars[i].time, value: x.st ? 1 : 0, color: x.st > 0 ? 'rgba(47,219,147,.45)' : x.st < 0 ? 'rgba(255,96,118,.45)' : 'rgba(0,0,0,0)' })));
      }
      else continue;
      pane++;
    }
    const P = this.c.panes(); P.forEach((p, i) => p.setStretchFactor(i ? 1 : P.length > 2 ? 3 : 3.6));
    const ts = this.c.timeScale();
    if (before) { const d = this.view.length - had; ts.setVisibleLogicalRange({ from: before.from + d, to: before.to + d }); }
    else if (span && v.length) { const i = v.findIndex((b) => b.time >= span), a = i < 0 ? 0 : i; ts.setVisibleLogicalRange({ from: Math.min(a, v.length - 12) - 0.5, to: v.length + 2 }); }
    else ts.fitContent();
    this.dirty = true; this.stir();
  }
  // The newest price moves the last bar without a redraw of everything.
  tick(px, at) {
    const b = this.bars, n = b.length; if (!n || !(px > 0) || this.kind !== 'px') return;
    const last = b[n - 1]; if (last.close === px) return;
    Object.assign(last, { close: px, high: Math.max(last.high, px), low: Math.min(last.low, px) });
    if (this.view === b) { try { const t = this.main.seriesType(); this.main.update(t === 'Candlestick' || t === 'Bar' ? last : { time: last.time, value: px }); } catch (e) { /* the bar is redrawn on the next load */ } }
    this.stir(400);
  }

  /* ---------- ink ---------- */
  setShapes(list) { this.shapes = list || []; this.dirty = true; this.stir(); }
  setTool(t) { this.tool = t; this.sel = null; this.dirty = true; this.stir(); }
  hold() {
    const el = this.ink; let cur = null, moved = null;
    for (const e of ['pointerdown', 'pointermove', 'pointerup']) el.addEventListener(e, () => this.stir());
    const pos = (e) => { const r = el.getBoundingClientRect(); return [e.clientX - r.left, e.clientY - r.top]; };
    el.addEventListener('pointerdown', (e) => {
      if (!this.tool || !this.main) return;
      e.preventDefault(); el.setPointerCapture(e.pointerId);
      const [x, y] = pos(e);
      if (this.tool === 'pick') { this.sel = this.near(x, y); moved = this.sel != null ? { x, y } : null; this.dirty = true; this.onInk('pick', this.sel); return; }
      const p = this.at(x, y); if (!p) return;
      cur = { k: this.tool, c: this.color, p: this.tool === 'free' ? [p] : this.tool === 'level' || this.tool === 'text' ? [p] : [p, p] };
      this.now = cur; this.dirty = true;
    });
    el.addEventListener('pointermove', (e) => {
      if (!this.tool) return;
      const [x, y] = pos(e);
      if (moved && this.sel != null) {
        const s = this.shapes[this.sel], a = this.at(moved.x, moved.y), b = this.at(x, y); if (!s || !a || !b) return;
        s.p = s.p.map((q) => ({ t: q.t + b.t - a.t, p: q.p + b.p - a.p })); moved = { x, y, did: true }; this.dirty = true; return;
      }
      if (!cur) return;
      const p = this.at(x, y); if (!p) return;
      if (cur.k === 'free') { const l = cur.p[cur.p.length - 1], q = this.xy(l); if (!q || Math.hypot(q[0] - x, q[1] - y) > 3) cur.p.push(p); } else if (cur.k === 'level' || cur.k === 'text') cur.p = [p]; else cur.p = [cur.p[0], p];
      this.dirty = true;
    });
    const end = () => {
      if (moved) { if (moved.did) this.onInk('moved', this.shapes); moved = null; return; }
      if (!cur) return;
      const s = cur; cur = null; this.now = null; this.dirty = true;
      if (s.p.length > 1 && s.k !== 'free') { const a = this.xy(s.p[0]), b = this.xy(s.p[1]); if (!a || !b || Math.hypot(a[0] - b[0], a[1] - b[1]) < 8) return; }
      this.onInk('add', s);
    };
    el.addEventListener('pointerup', end); el.addEventListener('pointercancel', () => { cur = moved = null; this.now = null; this.dirty = true; });
  }
  near(x, y) {
    let best = null, d0 = 22;
    this.shapes.forEach((s, i) => { const q = s.p.map((p) => this.xy(p)).filter(Boolean); if (!q.length) return; let d = 1e9;
      if (s.k === 'level') d = Math.abs(q[0][1] - y); else if (q.length === 1) d = Math.hypot(q[0][0] - x, q[0][1] - y);
      else if (s.k === 'zone' || s.k === 'fib') { const [[a, b], [c, e]] = q; d = x >= Math.min(a, c) && x <= Math.max(a, c) && y >= Math.min(b, e) && y <= Math.max(b, e) ? 4 : 1e9; }
      else for (let j = 1; j < q.length; j++) { const [a, b] = q[j - 1], [c, e] = q[j], L = (c - a) ** 2 + (e - b) ** 2 || 1, u = Math.max(0, Math.min(1, ((x - a) * (c - a) + (y - b) * (e - b)) / L)); d = Math.min(d, Math.hypot(a + u * (c - a) - x, b + u * (e - b) - y)); }
      if (d < d0) { d0 = d; best = i; } });
    return best;
  }
  paint(force) {
    if (!this.main || !this.view || !this.view.length) return;
    const w = this.el.clientWidth, h = this.el.clientHeight, d = window.devicePixelRatio || 1, ts = this.c.timeScale(), v = this.view, lc = v[v.length - 1].close;
    const key = [w, h, ts.logicalToCoordinate(0), ts.logicalToCoordinate(v.length - 1), this.main.priceToCoordinate(lc), this.main.priceToCoordinate(v[0].close)].join();
    if (!force && key === this.key && !this.dirty) return;
    this.key = key; this.dirty = false;
    const c = this.ink; if (c.width !== Math.round(w * d) || c.height !== Math.round(h * d)) { c.width = Math.round(w * d); c.height = Math.round(h * d); }
    const x = c.getContext('2d'); x.setTransform(d, 0, 0, d, 0, 0); x.clearRect(0, 0, w, h);
    const right = w - this.c.priceScale('right').width(), H = this.c.panes()[0].getHeight();
    x.save(); x.beginPath(); x.rect(0, 0, right, H); x.clip();
    if (!TURN(this.kind)) { if (this.pat) this.patInk(x); [...this.shapes, this.now].filter(Boolean).forEach((s, i) => this.shape(x, s, right, i === this.sel && this.tool === 'pick')); }
    x.restore();
  }
  patInk(x) {
    const P = (t, p) => this.xy({ t, p }), rgba = (s) => String(s).replace(/#089981/gi, C.up).replace(/#f23645/gi, C.dn);
    for (const z of this.pat.zones.slice(-3)) { const a = P(z.t0, z.hi), b = P(z.t1, z.lo); if (!a || !b) continue; x.fillStyle = z.color; x.fillRect(a[0], a[1], b[0] - a[0], b[1] - a[1]); x.strokeStyle = rgba(z.stroke); x.globalAlpha = 0.5; x.strokeRect(a[0], a[1], b[0] - a[0], b[1] - a[1]); x.globalAlpha = 1; }
    for (const s of this.pat.shapes) { const q = s.pts.map((p) => P(p.t, p.p)); if (q.some((k) => !k)) continue; x.strokeStyle = rgba(s.color); x.lineWidth = s.w || 1.5; x.setLineDash(s.dash ? [4, 3] : []); x.beginPath(); q.forEach((k, i) => (i ? x.lineTo(...k) : x.moveTo(...k))); x.stroke(); }
    for (const l of [...this.pat.lines].reverse()) { const a = P(l.t0, l.px), b = P(l.t1, l.px); if (!a || !b || b[0] < 0) continue; x.strokeStyle = rgba(l.color); x.lineWidth = l.w || 1; x.setLineDash(l.dash ? [5, 4] : []); x.beginPath(); x.moveTo(...a); x.lineTo(b[0], a[1]); x.stroke(); }
    x.setLineDash([]);
  }
  shape(x, s, right, on) {
    const q = s.p.map((p) => this.xy(p)); if (!q[0] || q.some((k) => !k)) return;
    const a = q[0], b = q[1] || a, tag = (t, X, Y, al = 'left') => { x.font = '600 11px Geist'; const w = x.measureText(t).width + 10; const L = Math.max(4, Math.min(al === 'right' ? X - w : X, right - w - 4)); x.fillStyle = s.c; x.beginPath(); x.roundRect(L, Y - 9, w, 18, 5); x.fill(); x.fillStyle = '#0b0b0c'; x.fillText(t, L + 5, Y + 4); };
    const f = (p) => (Math.abs(p) >= 1 ? p.toFixed(2) : p.toPrecision(3));
    x.strokeStyle = s.c; x.fillStyle = s.c; x.lineWidth = on ? 3 : 2; x.lineCap = x.lineJoin = 'round'; x.setLineDash([]);
    if (s.k === 'level') { x.setLineDash([7, 4]); x.beginPath(); x.moveTo(0, a[1]); x.lineTo(right, a[1]); x.stroke(); x.setLineDash([]); tag(f(s.p[0].p), right - 4, a[1], 'right'); }
    else if (s.k === 'line') { x.beginPath(); x.moveTo(...a); x.lineTo(...b); x.stroke(); }
    else if (s.k === 'arrow') { const t = Math.atan2(b[1] - a[1], b[0] - a[0]); x.lineWidth = 3; x.beginPath(); x.moveTo(...a); x.lineTo(...b); x.stroke(); x.beginPath(); for (const g of [2.55, -2.55]) { x.moveTo(...b); x.lineTo(b[0] + 13 * Math.cos(t + g), b[1] + 13 * Math.sin(t + g)); } x.stroke(); const m = (s.p[1].p / s.p[0].p - 1) * 100; if (isFinite(m)) tag((m > 0 ? '+' : '') + m.toFixed(1) + '%', b[0] + 8, b[1] + (b[1] < a[1] ? -12 : 14)); }
    else if (s.k === 'zone') { x.globalAlpha = 0.16; x.fillRect(a[0], a[1], b[0] - a[0], b[1] - a[1]); x.globalAlpha = 0.8; x.lineWidth = 1.3; x.strokeRect(a[0], a[1], b[0] - a[0], b[1] - a[1]); x.globalAlpha = 1; }
    else if (s.k === 'fib') { x.font = '500 10px Geist'; const L = Math.min(a[0], b[0]), R = Math.max(a[0], b[0]); for (const k of [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1]) { const p = s.p[1].p + (s.p[0].p - s.p[1].p) * k, Y = this.main.priceToCoordinate(p); if (Y == null) continue; x.globalAlpha = k === 0.618 || k === 0.5 ? 1 : 0.55; x.lineWidth = 1.2; x.beginPath(); x.moveTo(L, Y); x.lineTo(R, Y); x.stroke(); x.fillText((k * 100).toFixed(1).replace('.0', '') + '%  ' + f(p), L + 3, Y - 3); } x.globalAlpha = 1; }
    else if (s.k === 'free') { x.lineWidth = on ? 4 : 2.6; x.beginPath(); x.moveTo(...a); for (let i = 1; i < q.length - 1; i++) x.quadraticCurveTo(q[i][0], q[i][1], (q[i][0] + q[i + 1][0]) / 2, (q[i][1] + q[i + 1][1]) / 2); x.lineTo(...q[q.length - 1]); x.stroke(); }
    else if (s.k === 'text' && s.t) { x.font = '620 14px Geist'; const w = x.measureText(s.t).width + 18, X = Math.max(4, Math.min(a[0] - w / 2, right - w - 4)); x.beginPath(); x.roundRect(X, a[1] - 14, w, 28, 9); x.fill(); x.fillStyle = '#0b0b0c'; x.fillText(s.t, X + 9, a[1] + 5); }
    if (on) { x.fillStyle = '#fff'; for (const k of s.k === 'free' ? [a, q[q.length - 1]] : q) { x.beginPath(); x.arc(k[0], k[1], 4.5, 0, 7); x.fill(); } }
  }
  picture() {
    const sel = this.sel; this.sel = null; this.c.clearCrosshairPosition(); this.paint(true);
    const s = this.c.takeScreenshot(), o = document.createElement('canvas'); o.width = s.width; o.height = s.height;
    const x = o.getContext('2d'); x.fillStyle = '#0a0c13'; x.fillRect(0, 0, o.width, o.height); x.drawImage(s, 0, 0); x.drawImage(this.ink, 0, 0, o.width, o.height);
    this.sel = sel; this.dirty = true; this.stir();
    return o;
  }
}
