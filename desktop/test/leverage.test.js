'use strict';
const test = require('node:test');
const assert = require('node:assert');
const LV = require('../src/main/leverage');

const doc = {
  as_of: '2026-12-11', generated_at: '2026-12-13T23:20:00Z', headline: 'Margin debt $1361 billion, +12.1% on the year (growing slower). 3x money: piling into bull funds.',
  margin: { month: '2026-11', debt_b: 1360.7, yoy_pct: 12.1, yoy_b: 146.8, mom_pct: -6.0, pace: 'growing slower', yoy_rank: 71.2, level: 0, since: '1997-01',
    record: { month: '2026-09', debt_b: 1480.1 }, why: ['Margin debt $1361 billion (2026-11).'], series: [['2026-09', 1480.1, 30], ['2026-10', 1448.4, 25], ['2026-11', 1360.7, 12.1]] },
  three_x: { lean: 'piling into bull funds', why: ['Over the last month $4.1 billion went into 3x bull funds.'],
    flows: { bull: { n: 33, aum_b: 67.4, d1_m: 1055.5, w1_m: 1026.8, m1_m: 4070.8, m3_m: null }, bear: { n: 18, aum_b: 3.1, d1_m: 24.4, w1_m: 29.8, m1_m: -676.6, m3_m: null }, bull_minus_bear: { m1_m: 4747.4 } },
    perf: { bull: { d1: -1.2, w1: 2.1, m1: 8.4, m3: 12, ytd: 40.1, y1: 55 }, bear: { d1: 1.1, w1: -2, m1: -7.9, ytd: -38, y1: -45 } },
    top_bull: [{ t: 'TQQQ', name: 'ProShares UltraPro QQQ', aum: 28.2e9, m1: 2.38e9, perf: { m1: 9.1 } }], top_bear: [{ t: 'SQQQ', name: 'ProShares UltraPro Short QQQ', aum: 1.5e9, m1: -4.26e8, perf: { m1: -8.8 } }] },
};

test('leverage: margin debt, both sides of the 3x funds, money and returns in words', () => {
  const lv = LV.leverageFrom(doc);
  assert.strictEqual(lv.margin.debtB, 1360.7);
  assert.strictEqual(lv.margin.spark.length, 3);
  assert.strictEqual(lv.bull.flows.find(f => f.k === 'm1').text, '+$4.1B');
  assert.strictEqual(lv.bear.flows.find(f => f.k === 'm1').text, '−$677M');
  assert.strictEqual(lv.bull.flows.find(f => f.k === 'm3').text, '–');
  assert.strictEqual(lv.bear.perf.find(p => p.k === 'm1').text, '−7.9%');
  assert.strictEqual(lv.bull.top[0].t, 'TQQQ');
  assert.strictEqual(lv.bull.top[0].m1Text, '+$2.4B');
  assert.strictEqual(lv.bear.top[0].retText, '−8.8%');
  assert.strictEqual(lv.netText, '+$4.7B');
});

test('leverage: nothing to show without the doc', () => {
  assert.strictEqual(LV.leverageFrom(null), null);
  assert.strictEqual(LV.leverageFrom({}), null);
  assert.strictEqual(LV.moneyText(12345), '+$12B');
});
