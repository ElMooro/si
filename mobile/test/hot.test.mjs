import test from 'node:test';
import assert from 'node:assert/strict';
import * as H from '../ui/src/lib/hot.js';

const row = (t, o) => ({ t, name: t + ' Inc', ...o }), d = { as_of: '2026-12-31', bench: { w: -1.2, m: 0.5, flow_w: -2.5e9, d: -0.9, flow_d: 1e8 },
  hot: { of: { themes: 90 }, themes: [{ id: 'chips', name: 'Chips', heat: 96.2, w: 3.1, m: 12, y: 80, flow_w: 4e8, momentum: 99, attention: 50, inflows: 88, fund: 'SMH', rank: 1, new: true }, { id: 'gold', name: 'Gold miners', heat: 90, w: -1, m: 2, fund: 'GDX' }, { id: 'x', name: 'X', heat: 80, w: null }], etfs: [row('SMH', { heat: 95, w: 3 }), row('GDX', { heat: 91, w: -1 })], stocks: [row('MU', { heat: 99, w: 8, themes: ['chips'] }), row('NEM', { heat: 97, w: 1, themes: ['gold'] })] },
  flows: { as_of: '2026-12-30', stocks_as_of: '2026-12-31', etfs: { w: { in: [row('VOO', { flow: 5.2e9, share: 0.8, chg: -1 })], out: [row('TLT', { flow: -9.99e8, share: -2.1, chg: 0.4 })] }, d: { in: [], out: [] } }, stocks: { w: { in: [row('NVDA', { press: 1.1e10, share: 3, chg: 2 })], out: [row('TSLA', { press: -4e6, chg: -3 })] } } },
  mentions: { from: '2026-12-25', to: '2026-12-31', sp: { k: 'SPY', name: 'S&P 500', n: 900, usual: 800, x: 1.13 }, themes: { top: [{ k: 'chips', name: 'Chips', n: 320, usual: 100, x: 3.2, wk: [1, 2, 320], ex: [{ t: 'A headline', u: 'https://a.b/c', site: 'a.b' }, { t: 'bad', u: 'javascript:1' }] }], jump: [] }, etfs: { top: [{ k: 'SMH', name: 'S', n: 9, new: true, usual: 1 }], jump: [] }, stocks: { top: [{ k: 'NVDA', name: 'NVIDIA', n: 4000, usual: 3900, x: 1.03, wk: [3, 4] }], jump: [{ k: 'ZZ', name: 'Zed', n: 50, x: 12.2, usual: 4 }] } },
  test: { hot: 0.091, sp: 0.136, from: '2011-01-31' } };
test('the lists as the system ranks them, with the S&P 500 beside', () => {
  assert.ok(H.fine(d)); assert.equal(H.fine({ hot: {} }), false); assert.equal(H.fine(null), false);
  assert.deepEqual(H.views(d, 'themes').map((x) => x[0]), ['hot', 'said']); assert.deepEqual(H.views(d, 'stocks').map((x) => x[0]), ['hot', 'in', 'out', 'said', 'jump']);
  assert.deepEqual(H.list(d, 'etfs', 'in').map((r) => r.id), ['VOO']); assert.deepEqual(H.list(d, 'etfs', 'in', 'm'), []); assert.equal(H.list(d, 'themes', 'said')[0].id, 'chips');
  assert.deepEqual(H.few(d, 'hot').map((r) => r.id), ['chips', 'gold', 'SMH', 'GDX', 'MU', 'NEM']); assert.deepEqual(H.few(d, 'in').map((r) => r.id), ['VOO', 'NVDA']);
  assert.equal(H.say('in', H.spx(d, 'in')), '−$2.50B'); assert.equal(H.say('hot', H.spx(d, 'hot')), '−1.2%'); assert.equal(H.spx(d, 'jump'), null); assert.equal(H.say('said', H.spx(d, 'said')), '900');
});
test('figures and words', () => {
  assert.deepEqual(['Netskope, Inc. Class A Common Stock', 'NVIDIA Corporation', 'Anthropic PBC', 'SentinelOne, Inc.', 'Costco'].map(H.plain), ['Netskope', 'NVIDIA', 'Anthropic', 'SentinelOne', 'Costco']);
  assert.deepEqual([5.2e9, -9.99e8, 1.1e10, -4e6, 2e4].map(H.cash), ['+$5.20B', '−$999M', '+$11.0B', '−$4M', '+$20K']);
  assert.equal(H.sub('hot', H.list(d, 'themes', 'hot')[0]), '+3.1% this week, +12.0% in a month, new on the list'); assert.equal(H.sub('out', H.list(d, 'etfs', 'out')[0]), 'TLT, price +0.4%, 2.1% of the fund');
  assert.equal(H.sub('said', H.list(d, 'etfs', 'said')[0]), 'SMH, new this week'); assert.equal(H.sub('jump', H.list(d, 'stocks', 'jump')[0]), 'ZZ, 12× usual');
  assert.match(H.said(d, 'in', undefined), /ETFs.*Dec 30.*Stocks: an estimate/); assert.match(H.proof(d), /9\.1% a year since 2011, the S&P 500 13\.6%/); assert.equal(H.proof({}), '');
});
test('one theme: its heat, what was written, its stocks and its weeks', () => {
  const x = H.one(d, H.list(d, 'themes', 'said')[0]); assert.equal(Math.round(x.heat), 96); assert.equal(x.fund, 'SMH'); assert.deepEqual(x.stocks.map((s) => s.id), ['MU']); assert.equal(x.ex.length, 1); assert.deepEqual(x.weeks.map((w) => w[0]), ['2026-12-17', '2026-12-24', '2026-12-31']);
  assert.ok(x.facts.some((f) => f[0] === 'Money in or out this week' && f[1] === '+$400M')); assert.equal(H.one(d, H.list(d, 'stocks', 'said')[0]).heat, null); assert.equal(H.find(d, 'NVDA').n, 4000); assert.equal(H.find(d, 'GDX').kind, 'etfs'); assert.equal(H.find(d, 'KO'), null);
});
