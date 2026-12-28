'use strict';
// jh-my-shares.js: what he typed on the old My Portfolio page shows on the Portfolio page and is never lost (Khalid 2026-12-28: "Fold the 9").
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('fs'), path = require('path');
const M = require('../jh-my-shares.js'), P = require('../jh-portfolio-engine.js');
const read = f => fs.readFileSync(path.join(__dirname, '..', f), 'utf8');
const old = M.rowsOf([{ tk: 'aapl', sh: '10', pr: 150.5 }, { tk: 'NVDA', sh: null, pr: null }, { tk: 'AAPL', sh: 3 }, { tk: '<b>' }, null]);

test('the old page kept its list where this one reads it', () => {
  assert.ok(read('my-portfolio.html').includes('const LS="' + M.OLD + '"') && /HOLD\.push\(\{tk,sh,pr\}\)/.test(read('my-portfolio.html')));
  assert.deepEqual(old, [{ tk: 'AAPL', sh: 10, pr: 150.5 }, { tk: 'NVDA', sh: null, pr: null }]);
  assert.match(read('portfolio-engine.html'), /<section id="s-shares"[\s\S]*jh-my-shares\.js[\s\S]*JHMyShares\.mount/);
  assert.match(read('jh-nav-drawer.js'), new RegExp('shares: "' + M.STORE + '"'));
});

test('two devices with old lists end with every line, and a line he took out stays out', () => {
  const a = M.join(null, old, false, 300), b = M.join(null, M.rowsOf([{ tk: 'MSTR', sh: 2 }]), false, 700);
  assert.ok(a.save && !a.done && a.store.ts === 300 && a.store.rows.length === 2);
  const c = M.join(b.store, old, a.done, 5); // the copy of the other device arrives here
  assert.deepEqual(c.store.rows.map(r => r.tk), ['MSTR', 'AAPL', 'NVDA']); assert.ok(c.store.ts === null && c.done && c.save);
  const kept = { v: 1, ts: 5000, rows: c.store.rows.slice(0, 2) };
  assert.deepEqual(M.join(kept, old, true, 5).store.rows.map(r => r.tk), ['MSTR', 'AAPL']);
  assert.equal(M.join(null, [], false, 5).store, null);
  assert.equal(M.join(a.store, old, false, 5).save, false);
});

test('worth, gain and weights', () => {
  const w = M.worth(M.rowsOf([{ tk: 'AAPL', sh: 10, pr: 150 }, { tk: 'BTC', sh: 0.01 }, { tk: 'ZZZZ', sh: 5 }, { tk: 'SOL', sh: 1 }]), { AAPL: { price: 300, changePct: 1 }, BTC: { price: 50000 }, SOL: { price: 500 } });
  assert.equal(w.total, 4000); assert.equal(w.won, 1500); assert.equal(w.rows[0].gain, 1); assert.equal(w.rows[3].tk, 'ZZZZ'); assert.equal(w.rows[3].part, null);
  assert.deepEqual(M.weights(w), [['AAPL', 75], ['BTC', 12.5], ['SOLUSD', 12.5]]);
  assert.deepEqual(P.clean(M.weights(w)), M.weights(w));
  assert.deepEqual(M.weights(M.worth(old, {})), [['AAPL', 50], ['NVDA', 50]]);
  assert.equal(M.line(w), '4 holdings, worth $4,000, +$1,500 (+100.0%) since you bought.');
  assert.deepEqual(M.put(old, 'nvda', '4', '$1,000')[1], { tk: 'NVDA', sh: 4, pr: 1000 }); assert.equal(M.put(old, '  ', 1, 1), null);
});

test('the table leads with the S&P 500 and speaks plainly', () => {
  const V = M.views({ opp: { all: [{ ticker: 'AAPL', verdict: 'EXPENSIVE', compounder_score: 81, growth_intel: { expected_company_growth_pct: 7.4 } }] }, flow: { distributing: [{ ticker: 'AAPL' }] } });
  const h = M.table(M.worth(old, { AAPL: { price: 300, changePct: -1.2 } }), { price: 734, changePct: 0.8 }, V);
  assert.ok(h.indexOf('S&amp;P 500') < h.indexOf('data-ms="AAPL"')); for (const s of ['Looks expensive', 'Grows steadily, 81 of 100', 'Growth expected +7%', 'Large holders are selling', 'no price']) assert.ok(h.includes(s), s);
  assert.ok(!/NaN|undefined|null/.test(h)); assert.ok(!/<script|onclick/.test(M.table(M.worth([{ tk: 'A"><SCRIPT', sh: 1 }], {}), null, null)));
});
