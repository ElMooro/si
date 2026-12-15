'use strict';
// jh-pro-screens4.js renders the central bank monitor page.
// Fixtures come from tests/fixtures/pro-screens4/make_fixtures.py: the engine run against made-up BIS files.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
global.JHProScreens3 = require('../jh-pro-screens3.js');
const P = require('../jh-pro-screens4.js');
const F = n => JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/pro-screens4', n + '.json'), 'utf8'));
const D = F('central-banks'), H = F('central-banks-history');
const clean = h => assert.ok(!/NaN|undefined|Infinity|null%/.test(h), 'no broken values');
const bodyOf = h => h.slice(h.indexOf('<tbody>'));
const picks = h => [...bodyOf(h).matchAll(/data-cb-pick="([A-Z]+)"/g)].map(m => m[1]);

test('the board puts the Fed first, then banks by economy size, and marks market rates', () => {
  const h = P.cbBoard(D);
  clean(h);
  const a = picks(h);
  assert.equal(a[0], 'US');
  assert.equal(a.length, D.rows.length);
  assert.ok(a.indexOf('CN') < a.indexOf('XM') && a.indexOf('XM') < a.indexOf('JP'), 'larger economies first');
  assert.ok(h.includes('moves with the market'), 'the market-rate bank is marked');
  assert.ok(h.includes('in a row') && h.includes('ps3-range'));
  assert.ok(!a.includes('AR') && !a.includes('DE'), 'stale and pre-euro banks stay off the board');
});

test('sorting keeps the Fed on top', () => {
  for (const k of ['rate', 'chg_12m', 'real', 'last']) {
    const a = picks(P.cbBoard(D, { sort: k }));
    assert.equal(a[0], 'US', k);
    assert.equal(a.length, D.rows.length, k);
  }
  const byRate = picks(P.cbBoard(D, { sort: 'rate' })).slice(1).map(x => D.rows.find(r => r.area === x).rate);
  assert.deepEqual(byRate, byRate.slice().sort((x, y) => y - x));
});

test('tiles, charts, moves and the grid draw without gaps', () => {
  const t = P.cbTiles(D); clean(t);
  assert.ok(t.includes('Federal Reserve') && t.includes('Median real rate'));
  for (const r of [P.cycleChart(D, { width: 900 }), P.cycleChart(D, { width: 900, net: true }), P.worldRate(D, { width: 900 }),
                   P.bankChart(D, H, 'US', { width: 900, real: true, vs: 'XM' }), P.bankYearChange(D, H, 'US', { width: 900 })]) {
    clean(r.svg); assert.ok(r.svg.startsWith('<svg') && r.model);
  }
  const b = P.monthBars(D, { width: 900 }); clean(b); assert.ok(b.includes('<rect'));
  const m = P.movesList(D, H, 'US'); clean(m); assert.ok(m.includes('ps4-chip'));
  assert.ok(P.movesList(D, H, 'BR').includes('market rate'));
  const q = P.quilt(D, H, { months: 36 }); clean(q);
  assert.equal(picks(q)[0], 'US');
  assert.equal((q.slice(0, q.indexOf('</thead>')).match(/<th[ >]/g) || []).length, 36 + 2);
});

test('the map paints the euro countries with the ECB rate', () => {
  const M = P.mapModel(D);
  assert.equal(M.layers.length, 3);
  const xm = D.rows.find(r => r.area === 'XM');
  assert.equal(M.layers[0].value('DEU').v, xm.rate);
  assert.equal(M.layers[0].value('USA').v, D.rows[0].rate);
  assert.equal(M.layers[0].value('XXX'), null);
  assert.ok(M.countries().includes('ITA'));
});

test('rates keep their quarter points', () => {
  assert.equal(P.rate(4.375), '4.375%');
  assert.equal(P.rate(4.5), '4.50%');
  assert.equal(P.rate(0), '0.00%');
  assert.equal(P.rate(-0.1), '−0.10%');
});
