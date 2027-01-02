// TradingView-style symbol card: cardRead (main side) and symbolCardHtml (renderer, run with no DOM).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const S = require('../src/main/stockread');

const day = (i) => Date.UTC(2025, 0, 1) + i * 86400000;
function bars(n) {
  return Array.from({ length: n }, (_, i) => ({ t: day(i), o: 100 + i * 0.1, h: 101 + i * 0.1, l: 99 + i * 0.1, c: 100 + i * 0.1, v: i === n - 1 ? 3000 : 1000 }));
}

test('cardRead: change vs the previous close, volume vs its 30-day average, day and 52-week ranges', () => {
  const b = bars(300);
  const c = S.cardRead(b);
  assert.strictEqual(c.chg, 0.1);
  assert.ok(Math.abs(c.chgPct - 0.1 / 129.8 * 100) < 0.01);
  assert.strictEqual(c.avg30, 1000);
  assert.strictEqual(c.volRatio, 3);
  assert.strictEqual(c.day.h, 130.9);
  assert.ok(c.wk52.lo > 99 && c.wk52.hi === 130.9 && c.wk52.offHigh < 0);
  assert.strictEqual(S.cardRead(b.slice(0, 1)), null);
  assert.strictEqual(S.cardRead(null), null);
});

const src = fs.readFileSync(path.join(__dirname, '../src/renderer/shell.js'), 'utf8').replace(/\r\n/g, '\n');
function grab(name) {
  const i = src.indexOf(name); assert.ok(i >= 0, name);
  let j = src.indexOf('\n}\n', i);
  if (src.slice(i, i + 6) === 'const ') j = src.indexOf(';\n', i);
  return src.slice(i, j + 2);
}
test('symbolCardHtml: big price, coloured change and three bars with markers', () => {
  const ctx = {};
  vm.runInNewContext(['function esc(s) { return String(s == null ? \'\' : s).replace(/&/g, \'&amp;\').replace(/</g, \'&lt;\'); }',
    grab('const volTxt ='), grab('function cardBar('), grab('function symbolCardHtml('), 'this.f = symbolCardHtml;'].join('\n'), ctx);
  const h = ctx.f('XLK', S.cardRead(bars(300)));
  for (const w of ['XLK', '129.90', 'class="up"', 'Volume 3.0K', 'heavy', 'Avg 30D 1.0K', "Day's range", '52 wk range']) assert.ok(h.includes(w), w);
  assert.strictEqual(ctx.f('XLK', null), '');
});
