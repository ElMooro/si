'use strict';
// jh-risk-reward.js: the risk versus reward meter. The page must give the same answers as the engine
// (justhodl-risk-reward): tests/fixtures/risk-reward/parity.json holds the engine's results for a fixed input.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const R = require('../jh-risk-reward.js');

const P = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'risk-reward', 'parity.json'), 'utf8'));
const lr = P.lr.v.map(x => x / P.lr.scale);
const near = (a, b, tol) => assert.ok(Math.abs(a - b) <= (tol || 1e-9), a + ' vs ' + b);

test('random numbers and seeds match the engine', () => {
  near(R.mulberry32(42)(), P.mulberry32_42[0], 0);
  assert.equal(R.fnv1a(P.seed_text), P.seed);
});

test('Monte Carlo matches the engine path for path', () => {
  const m = R.mc(lr, P.block, P.months, P.N, P.seed, P.scale, P.plans);
  P.months.forEach(k => {
    const a = m.h[String(k)], b = P.mc.h[String(k)];
    a.p.forEach((v, i) => near(v, b.p[i], 1e-9));
    near(a.mean, b.mean, 1e-9);
    ['p_loss', 'p_loss10', 'p_loss20', 'p_gain10'].forEach(f => near(a[f], b[f], 1e-12));
    near(a.dd[0], b.dd[0]); near(a.dd[1], b.dd[1]);
    a.plans.forEach((o, i) => { near(o.target, b.plans[i].target, 1e-12); near(o.stop, b.plans[i].stop, 1e-12); near(o.ev, b.plans[i].ev, 1e-9); });
  });
  m.fan.forEach((f, i) => f[1].forEach((v, j) => near(v, P.mc.fan[i][1][j], 1e-9)));
});

test('stop-and-target test since 1996 matches the engine', () => {
  const closes = [1];
  for (let k = 1; k < lr.length; k++) closes.push(closes[k - 1] * Math.exp(lr[k]));
  const t = R.planTest(closes, P.plan_test.H, P.plan_test.a, P.plan_test.b, P.plan_test.step), e = P.plan_test.out;
  assert.equal(t.n, e.n);
  ['win', 'hit_target', 'hit_stop', 'timed_out', 'ev', 'ev_r'].forEach(f => near(t[f], e[f], 1e-9));
  t.mae_r.forEach((v, i) => near(v, e.mae_r[i], 1e-9));
});

test('reward to risk for buys and sells, and levels that make no sense', () => {
  const a = R.levelPlan(100, 130, 90);
  assert.equal(a.side, 'long'); near(a.rr, 3); near(a.up, 0.3); near(a.down, -0.1);
  const s = R.levelPlan(100, 80, 105);
  assert.equal(s.side, 'short'); near(s.rr, 4);
  assert.equal(R.levelPlan(100, 95, 90).ok, false);
  assert.match(R.levelPlan(100, 95, 90).why, /above the target/);
  assert.equal(R.levelPlan(100, 130, 101).ok, false);   // stop above the price with the target above too
  assert.equal(R.levelPlan(100, null, 90).ok, false);
});

test('your own levels: odds come from the Monte Carlo, a sell is read the right way round', () => {
  const d = { s: 'TEST', as_of: '2026-12-16', px: 100, block: 21, sigma: { scale: 1 }, lr: P.lr };
  const up = R.custom(d, 115, 93, 63), dn = R.custom(d, 85, 107, 63);
  assert.equal(up.lv.side, 'long'); assert.equal(dn.lv.side, 'short');
  [up, dn].forEach(c => { assert.ok(c.odds.target > 0 && c.odds.stop > 0 && c.odds.target + c.odds.stop <= 1); assert.ok(c.test.n > 100); });
  assert.equal(up.m, 3);
  const same = R.custom(d, 115, 93, 63);
  near(same.odds.target, up.odds.target, 0);                       // same levels, same answer every time
  assert.equal(R.custom(d, 95, 90, 63).odds, undefined);            // nonsense levels are not run
});

test('meter text: verdict, ratio, both sides of the bar, no unsafe text', () => {
  const d = { s: 'X<y', n: 'Test & co', as_of: '2026-12-16', px: 100, block: 21, sigma: { scale: 1 }, lr: P.lr, win: {}, mc: null };
  const h = R.meterHtml(d, { target: 120, stop: 95, horizon: 63 });
  assert.match(h, /4\.0 : 1/);
  assert.match(h, /rr-up/); assert.match(h, /rr-dn/);
  assert.ok(h.indexOf('X<y') < 0 && h.indexOf('X&lt;y') > 0);
  const c = R.compactHtml(d, { target: 120, stop: 95 });
  assert.match(c, /4\.0:1/);
  assert.match(R.compactHtml(d, { target: 90, stop: 80 }), /no levels|above the target/);
});

test('page: S&P 500 first, picks and leaders, the meter is on the chart helpers list', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'risk-reward.html'), 'utf8');
  ['rr-status', 'rr-tiles', 'rr-board', 'rr-picks', 'rr-scatter', 'rr-one', 'rr-deep', 'rr-opt', 'rr-cal', 'rr-sources', 'rr-sym', 'rr-tg', 'rr-st', 'rr-h', 'rr-go'].forEach(id =>
    assert.ok(html.indexOf('id="' + id + '"') > 0, id));
  assert.match(html, /jh-risk-reward\.js/);
  assert.match(html, /JHRiskReward\.mount\(window\)/);
  assert.match(html, /background:\s*#000/);
  const js = fs.readFileSync(path.join(__dirname, '..', 'jh-risk-reward.js'), 'utf8');
  assert.match(js, /if \(spx\) h \+= rowHtml\(spx, true\)/);   // S&P 500 pinned on top of the board
});

test('picks list: S&P 500 first, best reward to risk next, sells and ranges marked, other sources left out', () => {
  const pk = { as_of: '2026-12-16', symbols: [
    { s: 'AAA', n: 'Aaa', px: 10, picks: [{ src: 'opportunity-finder', target: 12, stop: 9, h: 63, lv: R.levelPlan(10, 12, 9), odds: { target: 0.4, stop: 0.3, ev: 0.01 }, test: { n: 300, win: 0.5, ev_r: 0.1 } }] },
    { s: 'BBB', n: 'Bbb', px: 10, picks: [{ src: 'opportunity-finder', target: 14, stop: 9, h: 63, lv: R.levelPlan(10, 14, 9), odds: { target: 0.3, stop: 0.5, ev: -0.01 } }] },
    { s: 'CCC', n: 'Ccc', px: 10, picks: [{ src: 'asset-picker', target: 7, stop: 11, lv: R.levelPlan(10, 7, 11), from_range: true }] },
    { s: 'SPY', n: 'S&P 500', px: 600, picks: [{ src: 'opportunity-finder', lv: R.levelPlan(600, null, null) }] }] };
  const all = R.picksTable(pk, null, 50);
  const order = [...all.matchAll(/<tr data-s="([^"]+)"/g)].map(m => m[1]);
  assert.deepEqual(order, ['SPY', 'BBB', 'CCC', 'AAA']);
  assert.match(all, /sell<\/span>/); assert.match(all, /range<\/span>/);
  const of = R.picksTable(pk, 'opportunity-finder', 50);
  assert.ok(of.indexOf('CCC') < 0 && of.indexOf('BBB') > 0);
  assert.match(of, /#t=BBB&tg=14\.0000&st=9\.00000&h=63/);
  assert.match(R.picksTable(pk, 'portfolio-builder'), /No picks from Portfolio builder/);
});

test('holdings: S&P 500 first, each holding once, a name off the list still gets a line', () => {
  const b = { as_of: '2026-12-16', by: { SPY: { s: 'SPY', n: 'S&P 500', pdn: -0.08, pup: 0.16, mtg: 0.35, mst: 0.4, mev: 0.004, pw: 0.55, m3: [-0.12, 0.02, 0.13], sh1: 0.6, sh1p: 1.1 },
    NVDA: { s: 'NVDA', n: 'Nvidia', pdn: -0.2, pup: 0.4, mtg: 0.33, mst: 0.42, mev: 0.01 } } };
  const h = R.holdingsTable(b, ['nvda', 'NVDA', 'ZZZZ']);
  const order = [...h.matchAll(/<tr data-s="([^"]+)"/g)].map(m => m[1]);
  assert.deepEqual(order, ['SPY', 'NVDA', 'ZZZZ']);
  assert.match(h, /-0\.50/);                  // Sharpe change on a year
  assert.match(h, /not on the daily list/);
  const fakeDoc = { querySelector: () => ({ value: 'AAPL 25000\nNASDAQ:MSFT $25k\nbrk.b 10%\n???\nBTC 0.05m' }) };
  assert.deepEqual(R.holdingSyms(fakeDoc, '#re-input'), ['AAPL', 'MSFT', 'brk.b', 'BTC']);
});

test('options payoff map: groups, default pick, chart and escaping', () => {
  const curve = r => [[0.6, r(0.6)], [1, r(1)], [1.4, r(1.4)]];
  const st = (key, name, view, ev, extra) => Object.assign({ key, name, view, legs: [{ k: 'C', q: 1, K: 100, p: 3 }], capital: 3, net: 3, max_loss: -100, max_gain: null, rr: null, be: [103], spread_cost: 1.2, model: false,
    hist: { pop: 0.4, ev, p10: -100, p50: -20, p90: 150, avg_win: 80, avg_loss: 90, big_loss: 0.4 }, mkt: { pop: 0.35, ev: -3 }, curve: curve(x => (x - 1) * 100) }, extra || {});
  const m = { s: 'SPY', n: 'S&P <500>', spot: 100, expiry: 1800000000, cal_days: 45, trading_days: 31, iv: 0.2, grid: [0.6, 1.4, 4],
    hist_hist: [0.1, 0.4, 0.4, 0.1], mkt_hist: [0.05, 0.45, 0.45, 0.05],
    strategies: [st('stock', 'Buy the stock', 'up', 1.0, { legs: [{ k: 'S', q: 1, K: null, p: 0 }], capital: 100 }), st('call', 'Buy a call', 'up', 4.0), st('put', 'Buy a put', 'down', -8.0), st('covered', 'Covered call', 'flat', 2.0)] };
  const h = R.optHtml(m, null);
  assert.ok(h.indexOf('S&amp;P &lt;500&gt;') >= 0, 'name escaped');
  const order = ['For a rise', 'For a flat or slow market', 'For a fall or a hedge'].map(x => h.indexOf(x));
  assert.ok(order[0] < order[1] && order[1] < order[2], 'groups in order');
  assert.ok(/data-opt="call" aria-selected="true"/.test(h), 'best average result picked first');
  assert.ok(h.indexOf('<svg') >= 0 && h.indexOf('no cap') >= 0);
  assert.ok(/data-opt="put" aria-selected="true"/.test(R.optHtml(m, 'put')), 'chosen row drawn');
});
