'use strict';
// jh-beta.js: one beta method for the chart's Overview, Industry ETF tab and the side bar card (2026-12-14).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const read = f => fs.readFileSync(path.join(__dirname, '..', f), 'utf8');
const JB = (new Function('window', read('jh-beta.js') + ';return window.JHBeta;'))({});

function series(n, k, seed) {
  // weekday bars at 16:00 New York (21:00 UTC), returns of the stock = k x the index's plus a small own wiggle
  const a = [], b = []; let pa = 100, pb = 100, t = Date.UTC(2019, 0, 2, 21) / 1000, s = seed;
  while (a.length < n) {
    const wd = new Date(t * 1000).getUTCDay();
    if (wd !== 0 && wd !== 6) {
      s = (s * 9301 + 49297) % 233280; const r = (s / 233280 - 0.5) * 0.04;
      s = (s * 9301 + 49297) % 233280; const e = (s / 233280 - 0.5) * 0.002;
      pb *= 1 + r; pa *= 1 + k * r + e;
      a.push({ time: t, close: pa }); b.push({ time: t, close: pb });
    }
    t += 86400;
  }
  return [a, b];
}

test('1Y daily and 5Y monthly both find the true beta, labelled vs S&P 500 (SPY)', () => {
  const [a, b] = series(1700, 1.5, 7);
  const B = JB.compute(a, b, { nowDay: '2099-01-01' });
  assert.ok(Math.abs(B.d1.beta - 1.5) < 0.05, 'daily ' + B.d1.beta);
  assert.equal(B.d1.n, 252);
  assert.ok(Math.abs(B.m5.beta - 1.5) < 0.1, 'monthly ' + B.m5.beta);
  assert.equal(B.m5.n, 60);
  assert.match(JB.note(B.m5), /^60 months \d{4}-\d{2} to \d{4}-\d{2} vs S&P 500 \(SPY\)/);
  assert.equal(JB.LABEL.d1, 'Beta 1Y daily');
  assert.equal(JB.LABEL.m5, 'Beta 5Y monthly');
});

test('a stray month bar at New York midnight and weekend bars do not enter the returns', () => {
  const [a, b] = series(400, 1.2, 3);
  const clean = JB.compute(a, b).d1.beta;
  const a2 = a.slice(), i = 300, t = a2[i].time - 21 * 3600; // same day, 00:00 New York, wild price
  a2.splice(i, 0, { time: t, close: a2[i].close * 1.3 });
  a2.push({ time: a2[a2.length - 1].time + 86400 * (6 - new Date(a2[a2.length - 1].time * 1000).getUTCDay()), close: 1 });
  assert.ok(Math.abs(JB.compute(a2, b).d1.beta - clean) < 0.02);
});

test('the month still running is left out of the monthly figure', () => {
  const [a] = series(300, 1, 5);
  const last = new Date(a[a.length - 1].time * 1000).toISOString().slice(0, 10);
  const m = JB.monthlyRets(a, last);
  assert.ok(!Object.keys(m).includes(last.slice(0, 7)));
});

test('Overview, Industry ETF tab and side bar card all use jh-beta.js', () => {
  const dp = read('jh-chart-dock-plus.js'), dr = read('jh-chart-dock-research.js'), td = read('jh-tv-details.js');
  assert.ok(dp.includes('/jh-beta.js?v=1') && dp.includes('root.JHBeta.compute(d, spy)') && dp.includes('"Beta 5Y monthly"'));
  assert.ok(dr.includes('JB.monthlyRets(bb)') && dr.includes('5Y monthly'));
  assert.ok(td.includes('/jh-beta.js?v=1') && td.includes('JB.compute(a[1], a[2])') && !td.includes('["Beta (1Y)"'));
});
