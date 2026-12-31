'use strict';
// The crypto desk's pages (Khalid, 2026-12-31: "The next big gap i think my system need coverage on is crypto tool"; "Also you need to add bitcoin dominance,
// stable coins dominance. Bitcoin miners eelling and capitulation,  huge transfers into exchanges, altseason metrics").
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const K = require('../jh-crypto-kit.js');
const NAMES = ['crypto-desk', 'crypto-strategies', 'crypto-dominance', 'crypto-miners', 'crypto-screener', 'crypto-fees', 'crypto-seasons', 'crypto-together', 'crypto-options', 'crypto-funds', 'crypto-funding', 'crypto-mood', 'crypto-yields', 'crypto-cycle', 'crypto-holders', 'crypto-network', 'ether-desk'];

for (const n of NAMES) {
  test(n + '.html holds every element its script fills, loads its file and names no private store', () => {
    const page = read(n + '.html'), js = read('jh-' + n + '.js');
    const made = new Set([...js.matchAll(/id='(x-[a-z0-9-]+)'/g)].map((m) => m[1]));
    for (const m of js.matchAll(/(?:\$|fresh)\("(x-[a-z0-9-]+)"\)/g)) assert.ok(page.includes('id="' + m[1] + '"') || made.has(m[1]), m[1]);
    assert.ok(page.includes('jh-crypto-kit.js') && page.includes('jh-' + n + '.js'));
    assert.match(page, /<meta name="jh-primary-engine" content="justhodl-(crypto-(desk|strategies|markets)|bitcoin-onchain)"/);
    assert.match(js, /jh-reskin-skip/);
    assert.doesNotMatch(page + js, /crypto-lab-bank/); assert.doesNotMatch(page.replace(/<title>.*<\/title>/, '') + js, /—/);
    assert.doesNotThrow(() => require('../jh-' + n + '.js'));
  });
}

test('the row of crypto pages leads only to pages that exist', () => {
  assert.equal(K.PAGES[0][0], '/crypto-desk.html');
  for (const [href] of K.PAGES) assert.ok(fs.existsSync(path.join(R, href.slice(1))), href);
  for (const n of NAMES) assert.ok(K.PAGES.some((p) => p[0] === '/' + n + '.html'), n);
});

test('figures read as plain words and an empty one is never a zero', () => {
  assert.equal(K.pct(-0.0712, 1, true), '−7.1%'); assert.equal(K.pct(null), '–'); assert.equal(K.big(2.42e12), '$2.42T'); assert.equal(K.price(49854.2), '$49,854'); assert.equal(K.price(0.0001234), '$0.000123');
});

test('the desk says what the rules say today, and says none when none is in', () => {
  const D = require('../jh-crypto-desk.js');
  const j = { vote: { trend_in: 0, trend_n: 10, word: 'out' }, sum: { up1y: 16, top: 100 }, big: [{ p: 49854, m1: -.1, y1: -.45 }], dom: { stable: { v: 15.8, rank: 96 } }, season: 'neither', stress: true };
  const t = D.read(j); assert.match(t, /^<b>None of the 10 trend rules are in Bitcoin today, so the tested rules say stay out\.<\/b>/); assert.match(t, /16 of the 100 largest/); assert.match(t, /96 of 100 days/); assert.doesNotMatch(t, /undefined|NaN/);
  assert.match(D.toolsHtml({ tools: [{ g: 'Value', href: '/a.html', n: 'A', what: 'w', now: null }] }), /No reading today/);
});

test('the screener keeps its filters honest and explains every warning', () => {
  const S = require('../jh-crypto-screener.js');
  assert.ok(S.pass({ mc: 2e9, fl: [], s: 'ABC', n: 'Abc' }, { min: 1e9, clean: 1, q: 'ab' })); assert.ok(!S.pass({ mc: 2e9, fl: ['new'], s: 'ABC', n: 'Abc' }, { min: 0, clean: 1, q: '' }));
  assert.deepEqual(Object.keys(S.FL).sort(), ['crowded', 'dilution', 'down90', 'new', 'thin']);
  assert.ok(S.V.find((v) => v.id === 'fees').w.includes('lost to Bitcoin in both halves'));
});

test('the second round of pages says what it reads in plain words, and never claims an edge the tests did not find', () => {
  assert.match(K.tested([{ name: 'A', verdict: 'none' }, { name: 'B', verdict: 'hint' }]), /None of the 2 readings had an edge in both periods\..*B is a weak hint/);
  assert.match(K.tested([{ name: 'A', verdict: 'edge' }]), /A had an edge in both periods/);
  const Y = require('../jh-crypto-yields.js'); assert.match(Y.read({ avg: 3.8, bill: 4.1, hacks: { year: 9.1e9, year_back: 6.4e9, count: 107 } }), /earn 3\.8% a year; Treasury bills pay 4\.1%, with far less risk/);
  const F = require('../jh-crypto-funds.js'); const f = F.read({ coins: { BTC: { m: -1500, y: -7300, w: 80 } }, companies: { rows: [], under: 92, with_cost: 102 } });
  assert.match(f, /lost \$1\.50?B in a month and \$7\.30?B in a year/); assert.match(f, /92 of the 102/);
  const G = require('../jh-crypto-funding.js'); const g = (v) => G.read({ now: { BTC: { v, rank: 40, avg: 12 } }, total: 2.8, count: { neg: 42, n: 174, hot: 3 }, oi: 4.8e10 });
  assert.match(g(5.2), /costs 5\.2% a year/); assert.match(g(-3), /pays 3\.0% a year/);
  const O = require('../jh-crypto-options.js'); const o = { spot: 50000, month: { move: .13, e: '2027-01-29', skew: -.05 }, insure: [{ dn20: .14, up20: .12 }], now: { dvol: 61, rank: 93, gap: 4 } };
  assert.match(O.read({ coins: { BTC: o } }), /\$43,500 to \$56,500/); assert.match(O.read({ coins: { BTC: o } }), /fear a fall/);
  assert.equal(require('../jh-crypto-mood.js').word(19), 'extreme fear');
});

test('dump risk says the chance, the usual one and what it rests on', () => {
  const D = require('../jh-crypto-dump.js');
  const t = D.read({ score: 23, usual: 36, age: 984, on: 3, n: 12, now: { '90_30': { like: .11 }, '30_20': { like: .08 } }, options: { dn20: .14, e: '2027-01-29' } });
  assert.match(t, /about 23 in 100, below the usual 36/); assert.match(t, /only four halvings/); assert.match(t, /3 of 12 are on/);
});

test('holders, cycle signals and the network say what they read, and which way', () => {
  const H = require('../jh-crypto-holders.js'); const now = { price: 48000, sth: 60000, lth: 40000, sth_mvrv: .8, lth_mvrv: 1.2, profit: 44, profit_rank: 5, lth_m: -52000, lth_share: 75, sopr: .97 };
  const h = H.read({ now }); assert.match(h, /56% of all Bitcoin is worth less than was paid/); assert.match(h, /20% under water/); assert.match(h, /20% ahead\. They sold 52,000 coins/); assert.match(h, /take losses.*3\.0% less than it cost/);
  assert.match(H.read({ now: { ...now, sth_mvrv: 1.3, sth: 37000, sopr: 1.02 } }), /30% ahead.*still gain/s);
  const C = require('../jh-crypto-cycle.js'); const d = { bottom: 10, n_bottom: 24, top: 1, n_top: 19, n_tests: 43, edge: 0, tests: [{ h: { 365: { early: { mid: .9, rest_mid: 2 }, late: { mid: .93, rest_mid: .26 } } } }] };
  assert.match(C.read(d), /10 of 24 bottom signals are on, and 1 of 19 top signals/); assert.match(C.read(d), /none of the 43 signals/); assert.match(C.read(d), /before 2018 it did worse/); assert.equal(C.val({ how: 'x' }, 1.234), '1.23');
  const N = require('../jh-crypto-network.js'); assert.match(N.read({ now: { hashrate_y: -.12, hashrate_high: -.2, price_y: -.36, next: 8, next_at: 1799469664404, prev: -5.9, top2: 45, fees: .9, halving: 470 } }), /12% lower than a year ago and 20% under its record.*36% less.*\+8\.0% around Jan 9, 2027.*45% of blocks together\./s);
});
