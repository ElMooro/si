'use strict';
const test = require('node:test');
const assert = require('node:assert');
const X = require('../src/main/sectors');

// Shape copied from data/sector-rotation.json (sectors[].comparisons by trading-day span, subsector.comparison).
const cmp = (v, status = 'available') => ({ status, excess_percentage_points: v, unit: 'percent price return; excess in percentage points' });
const DOC = {
  reference_date: '2026-12-10', generated_at: '2026-12-11T19:01:48+00:00',
  sectors: [
    { ticker: 'XLK', name: 'Technology', price: { close: 154.2 }, comparisons: { 1: cmp(-1.2141), 5: cmp(-2.89), 21: cmp(-2.52), 63: cmp(-9.88), 126: cmp(-11.19) },
      subsector: { symbol: 'SMH', comparison: cmp(-5.794) } },
    { ticker: 'XLV', name: 'Health Care', price: { close: 150.1 }, comparisons: { 1: cmp(0.66), 5: cmp(3.25), 21: cmp(1.3), 63: cmp(16.59), 126: cmp(21.23) } },
    { ticker: 'XLE', name: 'Energy', comparisons: { 1: cmp(null, 'missing'), 21: cmp(0.4) } },
    { ticker: '', name: 'bad row' },
  ],
};

test('each sector keeps only the spans the engine measured', () => {
  const b = X.buildSectors(DOC);
  assert.strictEqual(b.asOf, '2026-12-10');
  assert.deepStrictEqual(b.spans.map(s => s.label), ['1D', '1W', '1M', '3M', '6M']);
  assert.deepStrictEqual(b.rows.map(r => r.t), ['XLK', 'XLV', 'XLE']);
  assert.deepStrictEqual(b.rows[0].ex, { 1: -1.21, 5: -2.89, 21: -2.52, 63: -9.88, 126: -11.19 });
  assert.deepStrictEqual(b.rows[0].inner, { t: 'SMH', ex: -5.79 });
  assert.deepStrictEqual(b.rows[2].ex, { 21: 0.4 });
  assert.strictEqual(b.rows[2].inner, null);
  assert.strictEqual(b.href, '/sectors.html');
});

test('ranking puts the best first and sectors without a number last', () => {
  const b = X.buildSectors(DOC);
  assert.deepStrictEqual(X.rankSectors(b.rows, '21').map(r => r.t), ['XLV', 'XLE', 'XLK']);
  assert.deepStrictEqual(X.rankSectors(b.rows, '1').map(r => r.t), ['XLV', 'XLK', 'XLE']);
  assert.strictEqual(X.buildSectors({}), null);
  assert.strictEqual(X.buildSectors({ sectors: [] }), null);
});
