// Strategy ranking (Bloomberg BTST style) on chart.html - Khalid, Dec 28 2026 14:18 UTC: "Keep adding popular charting features
// and charting tools from other high end platforms such as bloomberg to my platform (whatever it doesnt have)".
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const J = require('../jh-chart-btst.js');

function bars(n, f) {
  const out = []; let t = 820454400;
  for (let i = 0; i < n; i++) { const c = f(i); out.push({ time: t, open: c, high: c * 1.01, low: c * 0.99, close: c }); t += 86400; }
  return out;
}

test('buy and hold earns exactly the move, less one entry fee', () => {
  const d = bars(800, (i) => 100 * Math.pow(1.001, i));
  const R = J.rank(d, 0, ['bh']);
  const s = R.rows[0].s;
  const from = 260, to = 799;
  const expect = (d[to].close / d[from].close) * (1 - 0.0005) - 1;
  assert.ok(Math.abs(s.total - expect) < 1e-5, s.total + ' vs ' + expect);
  assert.strictEqual(s.dd, 0);
  assert.strictEqual(s.exposure, 1);
});

test('a rule that is out of the market during a fall avoids it', () => {
  // up for 600 days, then a 40% fall: the 200-day rule steps out, buy and hold takes the whole fall
  const d = bars(900, (i) => i < 600 ? 100 * Math.pow(1.002, i) : 100 * Math.pow(1.002, 600) * Math.pow(0.998, i - 600));
  const R = J.rank(d, 0);
  const bh = R.rows.find((r) => r.id === 'bh'), a200 = R.rows.find((r) => r.id === 'a200');
  assert.ok(a200.s.dd > bh.s.dd + 0.1, a200.s.dd + ' vs ' + bh.s.dd);
  assert.strictEqual(a200.now, 0);
});

test('every rule runs, ranks by gain per worst fall, and too few bars give a plain error', () => {
  const d = bars(1500, (i) => 100 + 10 * Math.sin(i / 40) + i * 0.05);
  const R = J.rank(d, 0);
  assert.strictEqual(R.rows.length, J.RULES.length);
  for (let i = 1; i < R.rows.length; i++) assert.ok((R.rows[i - 1].s.mar || -9) >= (R.rows[i].s.mar || -9));
  assert.ok(/at least 300/.test(J.rank(bars(100, () => 1)).error));
  const r5 = J.rank(d, 2);
  assert.ok(r5.to - r5.from < 2.1 * 365.25 * 86400);
});

test('the chart offers it in the Analysis menu and GO RANK', () => {
  const pv = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-proviews.js'), 'utf8');
  assert.ok(pv.includes('["rank", "Strategy ranking (BTST)"]'));
  assert.ok(pv.includes('/jh-chart-btst.js?v='));
  const go = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-bbgo.js'), 'utf8');
  assert.ok(go.includes('{ id: "RANK"') && go.includes('pv: "rank"'));
});
