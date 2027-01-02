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
  assert.strictEqual(R.rows.length, J.RULES.filter((r) => !r.needs).length);   // breadth rules wait for the breadth history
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

// next batch, same ask: two breadth rules in the ranking, and the scoring model (Bloomberg STDY / TSIG / BT)
function fakeX(L, sigAt) {
  const X = { mco: [], p200: [], sigMco: new Array(L).fill(false), sigP200: new Array(L).fill(false), from: 0 };
  for (let i = 0; i < L; i++) { X.mco.push(i % 100 < 50 ? 50 : -50); X.p200.push(60); }
  sigAt.forEach((i) => { X.sigMco[i] = true; });
  return X;
}

test('a breadth rule holds 63 days after its signal and is judged only once the history exists', () => {
  const d = bars(1500, (i) => 100 + i * 0.05);
  const X = fakeX(1500, [400, 1000]); X.from = 300;
  const R = J.rank(d, 0, ['bh', 'bmco'], X);
  const r = R.rows.find((x) => x.id === 'bmco');
  assert.ok(r, 'breadth rule ranked');
  assert.strictEqual(r.since, d[300].time);
  // 2 x 63 days in, of 1199 judged days
  assert.ok(Math.abs(r.s.exposure - 126 / 1199) < 0.01, String(r.s.exposure));
  assert.strictEqual(J.rank(d, 0, ['bmco']).rows.length, 0);
});

test('the scoring model averages its studies, follows the level, and grades luck', () => {
  const d = bars(1500, (i) => 100 + 10 * Math.sin(i / 40) + i * 0.05);
  const M = J.model(d, ['t200', 'mom'], 100, 0, null, 7);
  assert.ok(!M.error, M.error);
  const i = 900;
  assert.strictEqual(M.pos[i], M.score[i] >= 100 ? 1 : 0);
  assert.ok(M.score.every((x) => x >= -100 && x <= 100));
  assert.ok(M.luck >= 0 && M.luck <= 1);
  assert.strictEqual(M.studies.join(), 't200,mom');
  // a breadth study without the breadth history is left out, so nothing picked gives a plain error
  assert.ok(/pick at least one/.test(J.model(d, ['bmco'], 0, 0, null).error));
  const B = J.model(d, ['bmco'], 0, 0, fakeX(1500, []), 7);
  assert.strictEqual(B.pos[1000], 1); assert.strictEqual(B.pos[1060], 0);
  // the same picks give the same luck number every time (repeatable)
  assert.strictEqual(J.model(d, ['t200', 'mom'], 100, 0, null, 7).luck, M.luck);
});

test('a model that holds always equals buying and holding, and luck cannot tell them apart', () => {
  const d = bars(1500, (i) => 100 * Math.pow(1.0004, i) * (1 + 0.02 * Math.sin(i / 7)));
  const M = J.model(d, ['t200'], -100, 0, null, 7);
  assert.strictEqual(M.s.exposure, 1);
  assert.ok(Math.abs(M.s.cagr - M.bh.cagr) < 1e-3);
  assert.strictEqual(M.luck, 1);
});

test('the chart offers the scoring model in the Analysis menu and GO STDY', () => {
  const pv = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-proviews.js'), 'utf8');
  assert.ok(pv.includes('["model", "Scoring model (STDY)"]'));
  assert.ok(pv.includes('/jh-chart-breadth.js?v='));
  const go = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-bbgo.js'), 'utf8');
  assert.ok(go.includes('{ id: "STDY"') && go.includes('pv: "model"'));
});
