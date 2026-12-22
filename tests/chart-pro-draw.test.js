// The second chart draws with the main chart's tools (Khalid, 2026-12-22: "Make my drawing tools on the chart just like them").
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8');
const PD = require('../jh-chart-pro-draw.js');
const DP = require('../jh-chart-drawpro.js');

function kit() {
  const c = { console, setTimeout: () => 0, setInterval: () => 0, location: { pathname: '/chart.html' }, localStorage: { getItem: () => null, setItem() {}, removeItem() {} } };
  c.window = c;
  const el = () => ({ style: {}, appendChild() {}, setAttribute() {} });
  c.document = { createElement: el, createElementNS: el, querySelector: () => null, getElementById: () => null, head: { appendChild() {} }, documentElement: {}, addEventListener() {} };
  vm.runInNewContext(read('jh-draw-kit.js'), c);
  return c.JHDrawKit;
}

test('every tool the second chart had is one of the main chart\'s', () => {
  const K = kit();
  for (const k of Object.keys(K.TOOLS)) {
    const to = PD.KIND[k];
    assert.ok(to, k);
    assert.ok(DP.OWN[to] || ['cross', 'dot', 'cursor', 'eraser', 'zoom'].includes(to), k + ' -> ' + to);
  }
});

test('a drawing kept before opens at the same dates and prices, with its colour, words and stop', () => {
  const d = PD.convert({ id: 'a1', k: 'longp', pts: [{ t: 1700000000.4, p: 100 }, { t: 1700864000, p: 120 }], stop: 90, color: '#39ff14' });
  assert.deepEqual(d, { id: 'a1', kind: 'longpos', points: [{ time: 1700000000, price: 100 }, { time: 1700864000, price: 120 }], color: '#39ff14', cpick: true, stop: 90 });
  assert.equal(d.v, undefined, 'it keeps the look drawings had before version 2');
  const n = PD.convert({ id: 'a2', k: 'note', pts: [{ t: 1700000000, p: 5 }], text: 'Buy here' });
  assert.equal(n.label, 'Buy here');
  assert.equal(PD.convert({ id: 'x', k: 'nothing', pts: [{ t: 1, p: 1 }] }), null);
  assert.equal(PD.convert({ id: 'x', k: 'trend', pts: [{ t: null, p: undefined }] }), null);
  const already = { id: 'n', kind: 'trend', v: 2, points: [] };
  assert.equal(PD.convert(already), already);
});

test('the old copy of the drawings is never written to', () => {
  const src = read('jh-chart-pro-draw.js');
  assert.doesNotMatch(src, /N\.ls\("jh-dk-v1:"[^)]*\),/);
  assert.match(src, /"jh-dk-v2:"/);
});

test('the second chart loads the tools, and the kit places a point between two bars', () => {
  const dock = read('jh-chart-pro-dock.js');
  for (const f of ['jh-draw-kit', 'jh-chart-quickbar', 'jh-chart-drawpro', 'jh-chart-pro-draw']) assert.ok(dock.includes('"' + f + '"'), f);
  const src = read('jh-draw-kit.js');
  assert.match(src, /a \+ \(b - a\) \* \(L - f\) \+ left/);
});
