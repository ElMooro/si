const test = require('node:test');
const assert = require('node:assert');
const path = require('path');
const fs = require('fs');
const SO = require('../src/main/stockodds');

// Recorded real data: the category odds document and calendar built from the 2026-12-12 monthly fixture (S&P 500
// and FRED), and the stock compare engine's AAPL document as served on 2026-12-13. The S&P 500's own monthly closes
// stand in for a stock's monthly bars.
const FX = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'category-odds.json'), 'utf8'));
const CMP = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'compare-AAPL.json'), 'utf8'));
const barsOf = (m) => Object.keys(m).sort().map(k => ({ t: Date.parse(k + '-15T00:00:00Z'), c: m[k] }));

test('monthly closes and month arithmetic', () => {
  assert.strictEqual(SO.monthAdd('2024-11', 3), '2025-02');
  assert.strictEqual(SO.monthAdd('2024-01', -1), '2023-12');
  const m = SO.monthlyOf([{ t: Date.parse('2024-01-02'), c: 1 }, { t: Date.parse('2024-01-31'), c: 2 }, { t: Date.parse('2024-02-05'), c: 3 }]);
  assert.deepStrictEqual(m, { '2024-01': 2, '2024-02': 3 });
});

test('kind of stock: a profitable mega cap industry leader with a long record reads as a blue chip', () => {
  const monthly = SO.monthlyOf(barsOf(FX.spx));
  const ty = SO.typesFor(CMP, { divYield: 0.4 }, monthly);
  const ids = ty.labels.map(x => x.id);
  assert.ok(ids.includes('blue_chip'), ids.join(','));
  assert.ok(ids.includes('leader'));
  assert.strictEqual(ty.category, 'blue_chip');
  assert.strictEqual(ty.sectorCategory, 'sector_xlk');
});

test('kind of stock: a small money-losing company reads as speculative', () => {
  const cmp = { t: 'ZZZ', size: 'small cap', sector: 'Healthcare', mcap: 9e8, metrics: { loss: true, eps_ttm: -1, rev_ttm_yoy: 40 }, rank: {}, ret: { y1: -30 }, trend: { label: 'down' } };
  const ty = SO.typesFor(cmp, null, {});
  assert.strictEqual(ty.category, 'speculative');
  assert.ok(ty.labels.some(x => x.id === 'speculative'));
});

test('record, runs and own odds from real monthly closes', () => {
  const monthly = SO.monthlyOf(barsOf(FX.spx));
  const h = SO.historyOf(monthly);
  assert.strictEqual(h.since, '1985-01');
  assert.ok(h.y10 > 0 && h.maxDrawdown.pct < -40, JSON.stringify(h));
  const r = SO.runsOf(monthly, 0.2);
  assert.ok(r.typical.n >= 2 && r.now.gain != null, JSON.stringify(r));
  const o = SO.ownOdds(monthly, FX.calendar);
  assert.ok(o.similar['12m'].n > 20 && o.all['12m'].n > 300, JSON.stringify(o.similar['12m']));
  // the S&P 500 read as a stock must match the engine's own S&P 500 figures for the same months
  const eng = FX.odds.categories.find(c => c.id === 'market');
  assert.strictEqual(o.similar['12m'].n, eng.similar['12m'].n);
  assert.ok(Math.abs(o.similar['12m'].median - eng.similar['12m'].median) < 0.15);
});

test('profile puts it together with a plain line', () => {
  const p = SO.profileFrom({ t: 'AAPL', cmp: CMP, issuance: { divYield: 0.4 }, bars: barsOf(FX.spx), odds: FX.odds, calendar: FX.calendar });
  assert.strictEqual(p.symbol, 'AAPL');
  assert.ok(p.categoryOdds && p.categoryOdds.id === 'market' || p.categoryOdds === null || p.categoryOdds.id === 'blue_chip');
  assert.ok(p.marketOdds && p.marketOdds.similar['12m'].n > 0);
  assert.ok(/AAPL/.test(p.line));
  assert.ok(['FAVORS', 'AGAINST', 'MIXED', 'TOO_FEW'].includes(p.overall));
  assert.strictEqual(p.conditions.readings.length, 7);
  assert.strictEqual(SO.profileFrom({ t: 'X', cmp: null, bars: [] }), null);
});
