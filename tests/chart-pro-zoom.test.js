'use strict';
// Khalid, 2026-12-15 21:30 UTC: "Remove this from chart -pro . Keep its chsrt for now add the + - to zoom in and out in chart and improve it
// exponentially ... Keep the chart as is for now until we determine its quality"
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const ZOOM = fs.readFileSync(path.join(R, 'jh-chart-pro-zoom.js'), 'utf8');
const DOCK = fs.readFileSync(path.join(R, 'jh-chart-pro-dock.js'), 'utf8');
const BAKE = fs.readFileSync(path.join(R, 'scripts', 'bake_right_rail.py'), 'utf8');

function world(n, range) {
  const listeners = {};
  const ts = {
    r: { ...range }, fitted: 0, realtime: 0,
    getVisibleLogicalRange() { return { ...this.r }; },
    setVisibleLogicalRange(v) { this.r = { ...v }; },
    scrollPosition() { return this.r.to - (n - 1); },
    fitContent() { this.fitted++; this.r = { from: 0, to: n - 1 }; },
    scrollToRealTime() { this.realtime++; },
  };
  const chart = { timeScale: () => ts };
  const series = { data: () => new Array(n).fill(0) };
  const ctx = {
    Math, Object, getComputedStyle: () => ({ position: 'relative' }),
    MutationObserver: function () { this.observe = () => {}; },
    State: { activeChartPane: 0, _charts: { 0: { chart, series } } },
    ChartSync: { charts: new Map() },
    document: {
      head: { appendChild() {} }, body: {}, documentElement: {},
      createElement: () => ({ style: {}, setAttribute() {}, addEventListener() {}, classList: { add() {} } }),
      querySelectorAll: () => [], getElementById: () => null,
      addEventListener: (k, f, cap) => { (listeners[k] = listeners[k] || []).push({ f, cap }); },
    },
  };
  ctx.document.body = {};
  ctx.window = ctx;
  vm.runInNewContext(ZOOM, ctx);
  return { ctx, ts, listeners, Z: ctx.jhProZoom };
}

test('the dock loads the zoom helper on chart-pro', () => {
  assert.match(DOCK, /"jh-chart-pro-zoom"/);
  assert.match(ZOOM, /jh-reskin-skip/);
});

test('the Related research panel is not baked into chart-pro and is hidden there', () => {
  assert.match(BAKE, /"chart-pro\.html"\}/);
  assert.match(ZOOM, /\.jhr-wrap[^{]*\{display:none!important\}/);
});

test('+ zooms in on the latest bars, keeping the right edge', () => {
  const { ts, Z } = world(1000, { from: 800, to: 1002 });
  assert.equal(Z.zoom(0.8), true);
  assert.equal(ts.r.to, 1002);
  assert.ok(Math.abs((ts.r.to - ts.r.from) - 161.6) < 1e-6);
});

test('zoom around the middle when the latest bar is out of view', () => {
  const { ts, Z } = world(1000, { from: 100, to: 300 });
  Z.zoom(0.8);
  assert.equal((ts.r.from + ts.r.to) / 2, 200);
  assert.equal(ts.r.to - ts.r.from, 160);
});

test('zoom in stops at a few bars, zoom out stops at all the data', () => {
  const a = world(1000, { from: 990, to: 999 });
  for (let i = 0; i < 20; i++) a.Z.zoom(0.8);
  assert.ok(a.ts.r.to - a.ts.r.from >= 8);
  const b = world(1000, { from: 500, to: 999 });
  for (let i = 0; i < 10; i++) b.Z.zoom(1.25);
  assert.ok(b.ts.fitted >= 1);
  assert.deepEqual(b.ts.r, { from: 0, to: 999 });
});

test('the + and - keys zoom and skip text boxes; End goes to the latest bar', () => {
  const { ts, listeners, ctx } = world(1000, { from: 800, to: 1002 });
  const key = listeners.keydown.find((l) => l.cap).f;
  let stopped = 0;
  const ev = (k, target) => ({ key: k, target, preventDefault() {}, stopImmediatePropagation() { stopped++; } });
  key(ev('+', ctx.document.body));
  assert.ok(ts.r.to - ts.r.from < 202);
  const before = { ...ts.r };
  key(ev('-', { tagName: 'INPUT' }));
  assert.deepEqual(ts.r, before);
  key(ev('End', ctx.document.body));
  assert.equal(ts.realtime, 1);
  key(ev('ArrowLeft', { tagName: 'DIV', closest: () => null }));
  assert.deepEqual(ts.r, before);
  assert.equal(stopped, 2);
});

test('the toolbar + and - buttons zoom instead of changing the interval', () => {
  const { ts, listeners } = world(1000, { from: 800, to: 1002 });
  const click = listeners.click.find((l) => l.cap).f;
  let stopped = false;
  click({ target: { closest: () => ({ id: 'tf-zoom-out' }) }, preventDefault() {}, stopImmediatePropagation() { stopped = true; } });
  assert.ok(stopped);
  assert.ok(ts.r.to - ts.r.from > 202);
});
