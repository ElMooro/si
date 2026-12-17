'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const root = path.join(__dirname, '..');
function load() {
  const ctx = { window: {}, console };
  vm.createContext(ctx);
  vm.runInContext(fs.readFileSync(path.join(root, 'jh-us-cycle-charts.js'), 'utf8'), ctx);
  return ctx.window.JHUsCycleCharts;
}

test('points are sorted oldest first and kept to one a month', () => {
  const M = load();
  const p = M.pts({ points: [['2020-03-01', 3], ['2020-01-05', 1], ['2020-01-20', 2], ['2020-02-01', null]] });
  assert.deepStrictEqual(JSON.parse(JSON.stringify(p)), [['2020-01-05', 1], ['2020-01-20', 2], ['2020-03-01', 3]]);
  assert.deepStrictEqual(JSON.parse(JSON.stringify(M.monthly(p))), [['2020-01-20', 2], ['2020-03-01', 3]]);
});

test('change on a year is percent for levels and points for rates', () => {
  const M = load();
  const p = [['2019-06-30', 200], ['2020-06-30', 250], ['2021-06-30', 200]];
  const pc = JSON.parse(JSON.stringify(M.yoy(p, true)));
  assert.deepStrictEqual(pc.map(x => x[0]), ['2020-06-30', '2021-06-30']);
  assert.ok(Math.abs(pc[0][1] - 25) < 1e-9 && Math.abs(pc[1][1] + 20) < 1e-9);
  const pt = JSON.parse(JSON.stringify(M.yoy(p, false)));
  assert.deepStrictEqual(pt.map(x => x[1]), [50, -50]);
  assert.ok(M.PCT.claims && M.PCT.copper_gold && !M.PCT.sahm && !M.PCT.real_10y);
});

test('charts put warning pillars first, then the cycle order', () => {
  const M = load();
  const pts3 = { points: [['2001-01-01', 1], ['2001-02-01', 2], ['2001-03-01', 3]] };
  const D = { charts: { buffett: pts3, sahm: pts3, claims: pts3, copper_gold: pts3, empty: { points: [] } },
    pillars: { buffett: { signal: 'WATCH' }, sahm: { signal: 'NORMAL' }, claims: { signal: 'NORMAL' }, copper_gold: { signal: 'WATCH' } } };
  assert.strictEqual(M.order(D).join(','), 'copper_gold,buffett,sahm,claims');
});

test('data health flags pillars whose latest point is too old', () => {
  const M = load();
  const D = { pillars: { sloos: { as_of: '1996-10-01' }, sahm: { as_of: '2026-11-01' }, quits: { as_of: '2026-10-01', stale: true }, real_10y: { as_of: '2026-12-16' } } };
  const h = M.health(D, '2026-12-17');
  assert.strictEqual(h.n, 4);
  assert.strictEqual(h.stale.map(r => r.k).join(','), 'sloos,quits');
  assert.strictEqual(h.rows[0].k, 'sloos');
});

test('the page loads the module and shades NBER recessions since 1969', () => {
  const html = fs.readFileSync(path.join(root, 'us-cycle.html'), 'utf8');
  assert.ok(html.includes('<script src="/jh-us-cycle-charts.js" defer></script>'));
  const M = load();
  assert.ok(M.RECESSIONS.some(r => r[0] === '2007-12' && r[1] === '2009-06'));
  assert.ok(M.RECESSIONS.some(r => r[0] === '2020-02'));
});

test('small ratios keep their digits when the engine gives no unit', () => {
  const U = load();
  assert.equal(U.fmt(0.00142), '0.00142');
  assert.equal(U.fmt(-0.03), '-0.03');
  assert.equal(U.fmt(2.1), '2.10');
});
