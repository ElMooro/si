'use strict';
// Momentum in Watch (Khalid, 2026-12-14): S&P 500 first, sectors ranked, most and least momentum with leaders first.
const test = require('node:test');
const assert = require('node:assert');
const { momFrom, spxRead } = require('../src/main/momwatch');

const doc = {
  generated_at: '2026-12-14T11:00:19Z', summary: { n_with_data: 491 },
  rankings: {
    composite_top_50: [{ ticker: 'SN', name: 'SharkNinja', composite_score: 98.9, ret_3m: 42.2 }, { ticker: 'AAPL', name: 'Apple', composite_score: 90, ret_3m: 10 }],
    bottom_50_composite: [{ ticker: 'RF', name: 'Regions', composite_score: 5, ret_3m: -18.8 }],
  },
  by_sector: { Healthcare: { n: 58, avg_composite: 63.3, top_5: [{ ticker: 'MRNA' }], bottom_5: [{ ticker: 'CVS' }] }, Tech: { n: 70, avg_composite: 40, top_5: [], bottom_5: [] } },
};
const order = { leaders: ['AAPL'], benchmark: { as_of: '2026-12-11', h: { m: -7.18, q: -7.31, h: -4.92, y: 2.58 } } };

test('S&P 500 momentum read from its own returns', () => {
  assert.strictEqual(spxRead({ q: -7.31, y: 2.58 }).word, 'fading');
  assert.strictEqual(spxRead({ q: 3, y: 10 }).word, 'strong');
  assert.strictEqual(spxRead({ q: -3, y: -10 }).word, 'weak');
  assert.strictEqual(spxRead({}), null);
});

test('sectors ranked, leaders first in the stock lists', () => {
  const m = momFrom(doc, order);
  assert.strictEqual(m.spx.word, 'fading');
  assert.deepStrictEqual(m.sectors.map(s => s.name), ['Healthcare', 'Tech']);
  const most = m.lists.find(l => l.id === 'most');
  assert.deepStrictEqual(most.rows.map(r => r.t), ['AAPL', 'SN']);
  assert.ok(most.rows[0].leader);
  assert.strictEqual(m.lists.find(l => l.id === 'least').rows[0].t, 'RF');
  assert.strictEqual(momFrom({}, order), null);
});
