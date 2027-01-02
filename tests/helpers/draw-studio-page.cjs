'use strict';
// A small page for jh-chart-drawpro.js: a fake document, a chart with straight scales and the engine's drawing store,
// so placing, dragging, editing and painting run in node exactly as on the chart.
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const R = path.resolve(__dirname, '..', '..');

function el(tag) {
  const on = {};
  const n = {
    tagName: String(tag).toUpperCase(), id: '', className: '', style: {}, attrs: {}, children: [], parentNode: null, _html: '', textContent: '', value: '', title: '', scrollTop: 0, scrollWidth: 60, scrollHeight: 22, offsetWidth: 340, offsetHeight: 40, clientWidth: 1000, clientHeight: 500, listeners: on,
    classList: { s: new Set(), add(c) { this.s.add(c); }, remove(c) { this.s.delete(c); }, contains(c) { return this.s.has(c); }, toggle(c, f) { const v = f === undefined ? !this.s.has(c) : !!f; if (v) this.s.add(c); else this.s.delete(c); return v; } },
    set innerHTML(v) { this._html = v; }, get innerHTML() { return this._html; }, get firstChild() { return el('div'); },
    setAttribute(k, v) { this.attrs[k] = String(v); }, getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }, hasAttribute(k) { return k in this.attrs; },
    appendChild(c) { c.parentNode = this; this.children.push(c); return c; }, insertBefore(c) { return this.appendChild(c); },
    removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parentNode = null; }, remove() { if (this.parentNode) this.parentNode.removeChild(this); },
    querySelector() { return null; }, querySelectorAll() { return []; }, contains() { return false; }, closest() { return null; }, focus() {}, select() {},
    addEventListener(t, f) { (on[t] = on[t] || []).push(f); }, removeEventListener() {},
    getBoundingClientRect() { return { left: 0, top: 0, right: 1000, bottom: 500, width: 1000, height: 500 }; },
  };
  return n;
}
function page(opt) {
  opt = opt || {};
  const byId = {}, chartEl = el('div'); chartEl.id = 'chart'; byId.chart = chartEl;
  const store = Object.assign({}, opt.store || {}), body = el('body'), win = {};
  const DAY = 86400, bars = [];
  if (opt.bars) opt.bars.forEach((b) => bars.push(b));
  else for (let i = 0; i < 100; i++) bars.push({ time: 1700006400 + i * DAY, open: 100 + i * 0.2, high: 102 + i * 0.2, low: 99 + i * 0.2, close: 101 + i * 0.2, volume: 1000 });
  const SP = 10;   // 10 px a bar, one price unit = 4 px, 150 at the top
  const ts = {
    options: () => ({ barSpacing: SP }), width: () => 940,
    timeToCoordinate: (t) => { const i = bars.findIndex((b) => b.time === t); return i < 0 ? null : i * SP; },
    coordinateToTime: (x) => { const i = Math.round(x / SP); return bars[i] ? bars[i].time : null; },
  };
  const S = { drawings: opt.drawings || [], tool: 'cursor', sel: null, undo: 0, saves: 0, toasts: [], stay: false, dark: true, lock: false, hide: false };
  const flat = [['cursor', '+', 'Cursor'], ['cross', '+', 'Crosshair'], ['dot', '.', 'Dot'], ['eraser', 'x', 'Eraser'], ['zoom', 'z', 'Zoom']];
  let seq = 0;
  const core = {
    chart: () => ({ timeScale: () => ts }), series: () => ({ priceToCoordinate: (p) => (150 - p) * 4, coordinateToPrice: (y) => 150 - y / 4 }), bars: () => bars,
    drawings: () => S.drawings, tool: () => S.tool, setTool: (t) => { S.tool = t; return true; }, finish: () => { if (!S.stay) S.tool = 'cursor'; },
    sel(id) { if (arguments.length) S.sel = id || null; return S.sel; },
    add: (d) => { S.drawings.push(d); S.undo++; S.saves++; store['jh-chart-drawings'] = opt.full ? '{}' : JSON.stringify({ SPY: S.drawings }); return d; }, remove: (id) => { S.drawings.splice(S.drawings.findIndex((x) => x.id === id), 1); if (S.sel === id) S.sel = null; },
    save: () => { S.saves++; }, redraw: () => {}, opts: () => ({ dark: S.dark, lock: S.lock, hide: S.hide, stay: S.stay, magnetMode: 2, symbol: 'SPY' }),
    name: (k) => k, fmt: (p) => (+p).toFixed(2), uid: () => 'u' + (++seq), toast: (s) => S.toasts.push(s), alert: () => {}, groups: () => S.groups, rail: () => {}, undo() {}, redo() {}, history: () => ({ undo: S.undo, redo: 0 }),
  };
  S.groups = [{ id: 'all', n: 'All', g: '+', tools: flat }];
  const wl = {};
  Object.assign(win, {
    Math, Date, Object, Array, String, Number, JSON, RegExp, Error, isFinite, parseInt, parseFloat, Set, console,
    setTimeout: (f) => { win.__t = (win.__t || []); win.__t.push(f); return 1; }, setInterval: (f) => { win.__tick = win.__tick || f; return 1; }, clearTimeout() {},
    requestAnimationFrame: (f) => { f(); return 1; }, innerWidth: opt.width || 1200, innerHeight: 800,
    matchMedia: () => ({ matches: !!opt.coarse }), localStorage: { getItem: (k) => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = String(v); } },
    addEventListener: (t, f) => { (wl[t] = wl[t] || []).push(f); }, removeEventListener() {}, dispatchEvent() {},
    document: { getElementById: (id) => byId[id] || null, createElement: el, head: el('head'), body, documentElement: el('html'), addEventListener: (t, f) => { (wl['doc:' + t] = wl['doc:' + t] || []).push(f); }, activeElement: null },
    jhDrawCore: core,
  });
  win.window = win; win.globalThis = win;
  vm.runInNewContext(fs.readFileSync(path.join(R, 'jh-chart-arcs.js'), 'utf8'), win);
  vm.runInNewContext(opt.code || fs.readFileSync(path.join(R, 'jh-chart-drawpro.js'), 'utf8'), win);
  const ev = (type, x, y, extra) => Object.assign({ type, clientX: x, clientY: y, button: 0, buttons: 1, pointerType: 'mouse', pointerId: 1, cancelable: true, target: chartEl, stopPropagation() {}, preventDefault() {} }, extra || {});
  const fire = (list, e) => (list || []).forEach((f) => f(e));
  const down = (x, y, m) => fire(chartEl.listeners.pointerdown, ev('pointerdown', x, y, m));
  const move = (x, y, m) => fire(chartEl.listeners.pointermove, ev('pointermove', x, y, m));
  const up = (x, y, m) => fire(wl.pointerup, ev('pointerup', x, y, m));
  const D = win.JHDrawPro;
  return {
    win, S, store, core, D, bars, chartEl, down, move, up,
    key: (k, m) => fire(wl['doc:keydown'], Object.assign({ key: k, code: '', stopPropagation() {}, preventDefault() {}, target: body }, m || {})),
    drag(x0, y0, x1, y1, m) { down(x0, y0, m); for (let i = 1; i <= 6; i++) move(x0 + (x1 - x0) * i / 6, y0 + (y1 - y0) * i / 6, m); up(x1, y1, m); },
    click(x, y, m) { move(x, y, Object.assign({ buttons: 0 }, m)); down(x, y, m); up(x, y, m); },
    paint(d, sel) { return win.jhDrawPaint(d, { w: 1000, h: 500, sel: !!sel }); },
    paintAll() { S.drawings.forEach((d) => win.jhDrawPaint(d, { w: 1000, h: 500, sel: S.sel === d.id })); return win.jhDrawOverlay(1000, 500); },
    at: (d, i) => { const q = D.debug.P(d.points[i]); return [Math.round(q.x), Math.round(q.y)]; },
    at0: (d, i) => [bars.findIndex((b) => b.time === d.points[i].time) * SP, (150 - d.points[i].price) * 4],
    tick() { win.__tick(); },
  };
}
module.exports = { page };
