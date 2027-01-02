'use strict';
// jh-portfolio-builder.js: the browser copy of the engine's optimizer must give the engine's weights; holdings, drift
// bands and the hedge size have known answers. Fixture qp-cases.json was written by pb_math.target_vol (Python).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const P = require('../jh-portfolio-builder.js');
const F = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/portfolio-builder/qp-cases.json'), 'utf8'));

test('inverse of a 3x3 matrix', () => {
  const a = [[4, 1, 0], [1, 3, 1], [0, 1, 2]], b = P.inv(a);
  for (let i = 0; i < 3; i++) for (let j = 0; j < 3; j++) {
    const v = a[i].reduce((s, x, k) => s + x * b[k][j], 0);
    assert.ok(Math.abs(v - (i === j ? 1 : 0)) < 1e-12);
  }
});

test('qp: two assets, budget, cap, known answer', () => {
  // minimise 1/2 x'Ix - [1, 0.2]'x with x1 + x2 = 1, 0 <= x <= 0.7 -> x1 = 0.7, x2 = 0.3
  const r = P.qp([[1, 0], [0, 1]], [-1, -0.2], [[1, 1], [1, 0], [0, 1]], [1, 0, 0], [1, 0.7, 0.7]);
  assert.ok(r.ok);
  assert.ok(Math.abs(r.x[0] - 0.7) < 1e-4 && Math.abs(r.x[1] - 0.3) < 1e-4);
});

for (const c of F.cases) {
  test('target volatility matches the engine: ' + c.name, () => {
    const n = F.syms.length;
    const cons = P.constraintRows(n, { caps: c.caps, groups: c.groups, beta: F.betas, betaCap: c.beta_cap, cashMax: c.cash_max });
    const r = P.targetVol(F.mu, F.sigma, cons, c.caps, c.vol);
    assert.ok(r && r.w);
    r.w.forEach((w, i) => assert.ok(Math.abs(w - c.w[i]) < 2e-3, F.syms[i] + ' ' + w + ' vs ' + c.w[i]));
    assert.ok(Math.abs(P.vol(r.w, F.sigma) - c.got_vol) < 1e-3);
    // inside every limit
    r.w.forEach((w, i) => assert.ok(w >= 0 && w <= c.caps[i] + 1e-6));
    const tot = r.w.reduce((a, b) => a + b, 0);
    assert.ok(tot <= 1 + 1e-6 && tot >= 1 - c.cash_max - 1e-4);
    assert.ok(r.w.reduce((a, w, i) => a + w * F.betas[i], 0) <= c.beta_cap + 1e-4);
    c.groups.forEach(g => assert.ok(g.ix.reduce((a, i) => a + r.w[i], 0) <= g.hi + 1e-4));
  });
}

test('risk contributions add to one', () => {
  const w = [0.3, 0.2, 0.1].concat(new Array(F.syms.length - 3).fill(0));
  const rc = P.riskContrib(w, F.sigma);
  assert.ok(Math.abs(rc.reduce((a, b) => a + b, 0) - 1) < 1e-9);
});

test('hedge share: beta 0.8 to 0.3 with a -1 beta fund', () => {
  const h = P.hedgeShare(0.8, 0.3);
  assert.ok(Math.abs(h - 0.5 / 1.8) < 1e-12);
  assert.ok(Math.abs((1 - h) * 0.8 - h - 0.3) < 1e-12);   // the new beta is the target
  assert.equal(P.hedgeShare(0.2, 0.3), 0);
});

test('holdings: dollars, k, percents, aliases, outside, bad lines', () => {
  const H = P.parseHoldings('SPY 40000\nVOO $10k\nGLD 10%\nIBIT 3000\nAAPL 5000\nnonsense\nSGOV 12000', 100000);
  assert.equal(H.dollars.SPY, 40000);
  assert.equal(H.dollars.VOO, 10000);
  assert.equal(H.dollars.GLD, 10000);
  assert.deepEqual(H.bad, ['nonsense']);
  const M = P.mapHoldings(H.dollars, F.syms.concat(['CASH', 'SH']));
  assert.equal(M.inside.SPY, 50000);
  assert.equal(M.inside.BTCUSD, 3000);
  assert.equal(M.inside.CASH, 12000);
  assert.equal(M.outside.AAPL, 5000);
  assert.equal(M.counted.VOO, 'SPY');
});

test('drift bands: 5 points or a quarter of the target', () => {
  const d = P.driftTrades({ SPY: 60, IEF: 30, GLD: 10 }, { SPY: 0.55, IEF: 0.35, GLD: 0.10 }, 0.05, 0.25);
  const by = Object.fromEntries(d.rows.map(r => [r.s, r]));
  assert.equal(d.total, 100);
  assert.equal(by.SPY.hit, false);      // 5 points exactly is inside
  assert.equal(by.GLD.hit, false);
  assert.ok(Math.abs(by.IEF.trade - 5) < 1e-9);
  const e = P.driftTrades({ SPY: 70, IEF: 30 }, { SPY: 0.5, IEF: 0.4, GLD: 0.1 }, 0.05, 0.25);
  assert.equal(e.any, true);
  assert.ok(Math.abs(e.rows.find(r => r.s === 'GLD').trade - 10) < 1e-9);
});

test('charts draw', () => {
  const months = ['2000-01', '2000-02', '2000-03'];
  assert.match(P.lineSvg([{ id: 'a', color: '#fff', pts: [[0, 10000], [1, 11000], [2, 12000]] }], months, { log: true }), /<path d="M/);
  assert.match(P.areaSvg([{ id: 'stocks', color: '#fff', v: [0.5, 0.6, 0.7] }], months), /<path d="M/);
});
