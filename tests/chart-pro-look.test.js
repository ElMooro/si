'use strict';
// Khalid, 2026-12-15, on chart-pro (his second chart): "On the chart pro remove this side bar. Also it should comr in super dark black
// and numbers super dark white and candles super florescent green and red and wicks . Also the watch lit only pulls up once i hover
// on the top.just like my left side bar".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const LOOK = fs.readFileSync(path.join(R, 'jh-chart-pro-look.js'), 'utf8');
const DOCK = fs.readFileSync(path.join(R, 'jh-chart-pro-dock.js'), 'utf8');
const PAI = fs.readFileSync(path.join(R, 'jh-page-ai.js'), 'utf8');

test('the dock script loads the look and no longer draws the floating Plumbing / Internals box', () => {
  new vm.Script(LOOK); new vm.Script(DOCK);
  assert.ok(DOCK.includes('"jh-chart-pro-look"'));
  assert.ok(!DOCK.includes('box.id = "jh-chart-dock"'));
  assert.ok(!DOCK.includes('appendChild(box)'));
  assert.ok(LOOK.includes('#jh-chart-dock{display:none!important}'), 'an older cached dock is hidden too');
  assert.ok(PAI.includes('"jh-chart-pro-dock"'), 'chart-pro loads the dock script through jh-page-ai.js');
});

test('near-black, bright white numbers, fluorescent candles and wicks', () => {
  assert.ok(LOOK.includes('var BLACK = "#000000", WHITE = "#ffffff", UP = "#39ff14", DN = "#ff1744";'));
  for (const k of ['upColor: UP', 'downColor: DN', 'borderUpColor: UP', 'borderDownColor: DN', 'wickUpColor: UP', 'wickDownColor: DN'])
    assert.ok(LOOK.includes(k), k);
  assert.ok(LOOK.includes('textColor: WHITE'));
  assert.ok(LOOK.includes('--fg-0:#ffffff;--fg-1:#ffffff'));
});

test('the watchlist rail hides at the right edge and slides in on hover, like the app left bar', () => {
  assert.ok(LOOK.includes('body.tv-shell.jhpro-auto .main-area{right:0!important}'));
  assert.ok(LOOK.includes('body.tv-shell.jhpro-auto:not(.jhpro-peek) .tv-rail{transform:translateX(calc(100% + 44px))}'));
  assert.ok(LOOK.includes('edge.addEventListener("mouseenter", function () { peek(true); });'));
});

test('runs only on chart-pro, and patches chart-pro palette, theme switch and chart maker', () => {
  const doc = { readyState: 'complete', body: { dataset: {}, classList: { add() {}, remove() {}, contains() { return false; } }, appendChild() {} },
    head: { appendChild() {} }, getElementById() { return null; }, createElement() { return { style: {}, addEventListener() {} }; }, addEventListener() {} };
  const store = {};
  const made = [];
  class TVShell { static palette() { return { bg: '#ffffff' }; } static setTheme(t) { doc.body.dataset.chartTheme = t; } }
  class NativeChart { static createChart(el, o) { made.push(o); return { addCandlestickSeries: (x) => x }; } }
  const ctx = { window: null, document: doc, setTimeout() {}, clearTimeout() {}, setInterval() { return 1; }, clearInterval() {}, Event: function () {},
    localStorage: { getItem: (k) => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = String(v); } } };
  ctx.window = { document: doc, location: { pathname: '/chart-pro.html' }, localStorage: ctx.localStorage, dispatchEvent() {} };
  vm.createContext(ctx);
  vm.runInContext('class TVShell { static palette() { return { bg: "#ffffff" }; } static setTheme(t) { document.body.dataset.chartTheme = t; } }\n' +
    'class NativeChart { static createChart(el, o) { globalThis.__made = o; return { addCandlestickSeries: (x) => x }; } }\n' +
    LOOK.replace('(typeof window !== "undefined" ? window : this)', '(window)') + '\n;globalThis.__T = TVShell; globalThis.__N = NativeChart;', ctx);
  assert.equal(doc.body.dataset.chartTheme, 'dark', 'dark by default');
  assert.equal(store.jh_chart_theme, 'dark');
  assert.equal(ctx.__T.palette().bg, '#000000');
  const ch = ctx.__N.createChart({}, { layout: { background: { color: '#0a0e14' }, textColor: '#6f7b91' } });
  assert.equal(ctx.__made.layout.background.color, '#000000');
  assert.equal(ctx.__made.layout.textColor, '#ffffff');
  assert.equal(ch.addCandlestickSeries({ upColor: '#26ffaf' }).wickUpColor, '#39ff14');
  ctx.__T.setTheme('light', true);
  assert.equal(store.jh_chart_theme_by, 'him', 'his own pick of light is kept from then on');
  assert.equal(ctx.__T.palette().bg, '#ffffff');
});

test('chart.html, the main chart, does not load it', () => {
  assert.ok(!fs.readFileSync(path.join(R, 'chart.html'), 'utf8').includes('jh-chart-pro-look'));
});

test('the deploy-time reskin leaves the fluorescent candles alone', () => {
  const src = require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'jh-chart-pro-look.js'), 'utf8');
  require('node:assert/strict').ok(src.includes('jh-reskin-skip'));
  require('node:assert/strict').ok(require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'scripts', 'reskin_site.py'), 'utf8').includes('"jh-reskin-skip" in s'));
});
