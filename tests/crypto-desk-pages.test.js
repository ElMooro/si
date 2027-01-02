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
const NAMES = ['crypto-desk', 'crypto-strategies', 'crypto-dominance', 'crypto-miners', 'crypto-screener', 'crypto-fees', 'crypto-seasons', 'crypto-together', 'crypto-options', 'crypto-funds', 'crypto-funding', 'crypto-mood', 'crypto-yields', 'crypto-cycle', 'crypto-holders', 'crypto-network', 'crypto-traders', 'crypto-exchanges', 'crypto-chains', 'crypto-stocks', 'crypto-tools', 'crypto-buzz', 'ether-desk'];

for (const n of NAMES) {
  test(n + '.html holds every element its script fills, loads its file and names no private store', () => {
    const page = read(n + '.html'), js = read('jh-' + n + '.js');
    const made = new Set([...js.matchAll(/id='(x-[a-z0-9-]+)'/g)].map((m) => m[1]));
    for (const m of js.matchAll(/(?:\$|fresh)\("(x-[a-z0-9-]+)"\)/g)) assert.ok(page.includes('id="' + m[1] + '"') || made.has(m[1]), m[1]);
    assert.ok(page.includes('jh-crypto-kit.js') && page.includes('jh-' + n + '.js'));
    assert.match(page, /<meta name="jh-primary-engine" content="justhodl-(crypto-(desk|strategies|markets|radar)|bitcoin-onchain)"/);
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
  const h = H.read({ now }); assert.match(h, /56% of all Bitcoin is worth less than was paid/); assert.match(h, /20% under water/); assert.match(h, /20% ahead\. 52,000 coins left their hands or changed wallets in a month\. They hold 75%/); assert.match(h, /take losses.*3\.0% less than it cost/);
  assert.match(H.read({ now: { ...now, jump: { d: '2026-12-06', n: 365688 } } }), /365,688 of them on Dec 6, 2026 alone.*mostly an exchange moving its own coins/); assert.match(H.read({ now: { ...now, lth_m: 9000 } }), /They added 9,000 coins/);
  assert.match(H.read({ now: { ...now, sth_mvrv: 1.3, sth: 37000, sopr: 1.02 } }), /30% ahead.*still gain/s);
  const C = require('../jh-crypto-cycle.js'); const d = { bottom: 10, n_bottom: 24, top: 1, n_top: 19, n_tests: 43, edge: 0, tests: [{ h: { 365: { early: { mid: .9, rest_mid: 2 }, late: { mid: .93, rest_mid: .26 } } } }] };
  assert.match(C.read(d), /10 of 24 bottom signals are on, and 1 of 19 top signals/); assert.match(C.read(d), /none of the 43 signals/); assert.match(C.read(d), /before 2018 it did worse/); assert.equal(C.val({ how: 'x' }, 1.234), '1.23');
  const N = require('../jh-crypto-network.js'); assert.match(N.read({ now: { hashrate_y: -.12, hashrate_high: -.2, price_y: -.36, next: 8, next_at: 1799469664404, prev: -5.9, top2: 45, fees: .9, halving: 470 } }), /12% lower than a year ago and 20% under its record.*36% less.*\+8\.0% around Jan 9, 2027.*45% of blocks together\./s);
});

test('big traders, exchanges, chains, stocks, buzz and the buying tools say what they read, and which way', () => {
  const T = require('../jh-crypto-traders.js'); const t = (best, up) => T.read({ now: { best, BTC: { best: 17, share: 40 }, ahead: 43, accounts: 49171 }, liq: { BTC: { dn20: 1.6e8, up20: up } } });
  assert.match(t(25, 2.6e8), /leaning on a fall: 25%.*More forced buying above/s); assert.match(t(75, 5e7), /leaning on a rise.*More forced selling below/s); assert.match(t(50, 1.6e8), /split.*About even/s);
  const E = require('../jh-crypto-exchanges.js'); const now = { n: 16, btc: 1430565, btc_m: 24324, btc_y: 182443, btc_yp: .146, st: 6.1e10, st_m: -1.1e9, st_yp: -.21 };
  const net = (v) => ({ coins: { BTC: { series: { net30: { d: ['2026-12-30'], v: [v] } } } } });
  assert.match(E.second(now, net(-100910)), /says the opposite:<\/b> wallets watched on the blockchain lost 100,910 Bitcoin/); assert.match(E.second(now, net(5000)), /agrees:<\/b>.*took in 5,000/); assert.equal(E.second(now, null), '');
  assert.match(E.read({ now, rows: [{ id: 'A', btc: 90000, btc_m: -10000 }, { id: 'B', btc: 90000, btc_m: -1000 }] }), /24,324 more than a month ago.*Less money waits.*A lost 10% of its Bitcoin in a month\./s); assert.match(E.read({ now, rows: [] }), /none\. No large exchange/);
  const C = require('../jh-crypto-chains.js'); assert.match(C.read({ now: { tvl: 5.98e10, y: -.455, high: -.66, high_at: '2021-11-09', eth: 56, dex: 2e11, dex_y: -.36, fee: 1.9e9, fee_y: .038, oi: 1.4e10, oi_y: .42 }, chains: [{ id: 'X', m: .1 }, { id: 'Y', m: -.1 }] }), /down 46% in a year and 66% under the high.*1 of the 20 largest chains grew in a month: X\..*up 42%/s);
  const S = require('../jh-crypto-stocks.js'); assert.match(S.read({ beat: 7, with_y: 25, ref: [{ y: .06 }, { y: -.43 }], rows: [{ n: 'Riot', y: .29 }, { n: 'Low', y: -.8 }, { n: 'New', y: null }], record: [{ id: 'All 26', early: -.2, late: 1.07, worst: -.91 }, { id: 'Bitcoin', early: .1, late: .32, worst: -.77 }, { id: 'S&P 500', worst: -.25 }] }), /7 of 25 crypto stocks beat Bitcoin over a year, which fell 43%.*Low −80%.*they fell 91% at worst/s);
  const B = require('../jh-crypto-buzz.js'); assert.match(B.read({ rows: [{ n: 'Bitcoin', m: 60 }, { n: 'Ether', m: 40 }], rise: [], dev: [{ n: 'P', chg: .5 }, { n: 'Q', chg: -.7 }] }), /quiet about crypto: 100 mentions in a day, 60% of them Bitcoin.*Building faster than usual:<\/b> P.*Building much less:<\/b> Q/s);
  const D = require('../jh-crypto-tools.js'); const r = D.sum(['2026-01-01', '2026-01-08', '2026-01-15', '2026-01-22'], [null, 10, 5, 10], '2026-01-01', 10);
  assert.deepEqual([r.from, r.put, r.week, r.once, +r.cost.toFixed(2), +r.low.toFixed(2)], ['2026-01-08', 30, 40, 30, 7.5, -.25]); assert.equal(D.sum(['2026-01-01'], [1], '2027-01-01', 5), null);
  const g = (a, b) => ({ drip: { rows: [{ id: 'BTC', won: 72, low_d: -.09, low_l: -.15 }, { id: 'SPX', won: 84 }] }, gaps: { rate: { 7: { gap: 78, other: 70 }, 30: { gap: a, other: b }, 90: { gap: a, other: b } } } });
  assert.match(D.read(g(86, 85)), /72 of 100 starts in Bitcoin and 84 in the S&P 500.*no more than any nearby level/s); assert.match(D.read(g(95, 60)), /did pull the price/);
});

test('the option trades of the day: bought calls and sold puts lean on a rise', () => {
  const O = require('../jh-crypto-options.js'); const h = O.tape({ usd: 1e8, cb: 4e7, cs: 1e7, pb: 2e7, ps: 3e7, block: 45 }, 'Bitcoin');
  assert.match(h, /in a day: 70% on trades that gain from a rise.*bought, \$10\.?0?M sold.*45% was agreed in private/s);
});
