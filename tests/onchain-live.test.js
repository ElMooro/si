// jh-onchain-live.js: Coin Metrics on-chain read on onchain.html (math on a made-up bank)
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const A = require('../jh-onchain-live.js');

function bank(days) {
  const m = { PriceUSD: [], CapMVRVCur: [], SplyCur: [], AdrActCnt: [], TxCnt: [], SplyExNtv: [], FlowInExNtv: [], FlowOutExNtv: [] };
  const t0 = Date.UTC(2012, 0, 1);
  for (let i = 0; i < days; i++) {
    const d = new Date(t0 + i * 86400000).toISOString().slice(0, 10);
    const price = 100 * Math.pow(1.001, i);
    const mvrv = 0.7 + (i % 1000) / 400; // cycles 0.7 .. 3.2
    m.PriceUSD.push([d, price]);
    m.CapMVRVCur.push([d, mvrv]);
    m.SplyCur.push([d, 1000000]);
    m.AdrActCnt.push([d, 1000 + i]);
    m.TxCnt.push([d, 500]);
    m.SplyExNtv.push([d, 100000 - i]);
    m.FlowInExNtv.push([d, 10]);
    m.FlowOutExNtv.push([d, 12]);
  }
  return { m };
}

test('aligns, derives realized price and today read', () => {
  const dv = A.derive(A.align(bank(2000)));
  const s = A.summary(dv);
  const i = dv.dates.length - 1;
  assert.strictEqual(s.date, dv.dates[i]);
  assert.ok(Math.abs(s.real - dv.price[i] / dv.mvrv[i]) < 1e-9);
  assert.ok(Math.abs(s.pvr - (s.mvrv - 1) * 100) < 1e-6);
  assert.strictEqual(Math.round(s.flow), -60); // 30 days x (10 - 12)
  assert.ok(Math.abs(s.flow_pct - (-60 / 1000000 * 100)) < 1e-9);
  assert.ok(s.adr_yoy > 0, 'active addresses grow');
  assert.ok(s.exsh_1y < 0, 'exchange share falls');
  assert.ok(s.mvrv_rank >= 0 && s.mvrv_rank <= 100);
});

test('zones cover every band and only count days with a full year ahead', () => {
  const dv = A.derive(A.align(bank(2000)));
  const z = A.zoneStudy(dv);
  assert.deepStrictEqual(z.map(r => r.id), A.ZONES.map(r => r.id));
  const total = z.reduce((a, r) => a + r.days, 0);
  assert.ok(total <= 2000 - 365 && total >= 2000 - 370, 'one-year forward window');
  z.forEach(r => { if (r.days) { assert.ok(r.med365 > 0, 'rising made-up price'); assert.strictEqual(r.up365, 100); } });
  assert.strictEqual(A.zoneOf(0.5).id, 'deep');
  assert.strictEqual(A.zoneOf(1).id, 'fair');
  assert.strictEqual(A.zoneOf(4).id, 'hot');
});

test('years and change on a year', () => {
  const dv = A.derive(A.align(bank(1100)));
  const y = A.years(dv);
  assert.strictEqual(y[0].year, '2012');
  assert.ok(Number.isFinite(y[1].price) && y[1].price > 0);
  const mo = A.monthly(dv.dates, dv.price);
  assert.ok(mo.length >= 36 && mo.length <= 37);
  const yo = A.yoySeries(mo, true);
  assert.ok(yo.length > 20 && yo.every(p => p[1] > 40 && p[1] < 46), 'about 1.001^365 - 1');
});

test('page mounts the section and credits Coin Metrics', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'onchain.html'), 'utf8');
  assert.match(html, /<div id="ocl" data-jh-own-order><\/div>/);
  assert.match(html, /jh-onchain-live\.js\?v=\d+/);
  const js = fs.readFileSync(path.join(__dirname, '..', 'jh-onchain-live.js'), 'utf8');
  assert.match(js, /CC BY-NC 4\.0/);
  assert.match(js, /data\/warm\/coinmetrics\/a\//);
});
