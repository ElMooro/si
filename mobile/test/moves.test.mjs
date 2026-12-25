import test from 'node:test';
import assert from 'node:assert/strict';
import * as M from '../ui/src/lib/moves.js';
const b = { day: '2026-12-22', n: 9000, from: '1990', one_in: 1043, last: '2020-03-16', spark: [], after: { n: 4 } };
const say = (m) => [M.nameIn(m), M.size(m), M.what(m), M.rare(m)].join(' | ');
test('each kind of move in plain words', () => {
  assert.equal(say({ ...b, grp: 'Markets', name: 'Gold', sym: 'GC=F', span: 'week', x: -8.24, up: false, unit: '%' }), 'Gold | −8.2% | in a week | Biggest fall since Mar 2020');
  assert.equal(say({ ...b, grp: 'Rates', name: '10-year Treasury yield', span: 'day', x: 23, up: true, unit: 'bp', last: null }), '10-year Treasury yield | +0.23 points | in a day | Biggest rise on record, since 1990');
  assert.equal(say({ ...b, grp: 'Rates', name: '30-year Treasury yield', span: 'record', x: 543, up: true, unit: 'bp', last: '2004-07-01', one_in: 5600 }), '30-year Treasury yield | 5.43% | highest since Jul 2004 | First time in many years');
  assert.equal(say({ ...b, grp: 'Flows', name: 'x', sym: 'IVV', span: 'week', x: 6.02, up: true, unit: '% of the fund', note: 52170, last: null }), 'S&P 500 fund, IVV | +$52 billion | into the fund in a week, 6% of it | Largest inflow in its six-month record');
  assert.equal(say({ ...b, grp: 'Releases', name: 'CB Consumer Confidence', x: -9.4, up: false, est: [92.2, 101.6], last: '2023-08-29', span: 'release' }), 'Consumer confidence | 92.2 | expected 101.6 | Furthest below forecasts since Aug 2023');
  assert.equal(say({ ...b, grp: 'Auctions', name: '10-Year note auction', x: -0.5, up: false, tone: -1, unit: 'x', note: { got: 2.05, usual: 2.55 }, span: 'auction' }), '10-Year note auction | 2.05 | bids per dollar sold, usually 2.55 | Weakest demand since Mar 2020');
  assert.equal(say({ ...b, grp: 'Volume', name: 'PFG', sym: 'PFG', x: 4.75, up: true, note: 5, span: 'volume' }), 'PFG | 4.8 times | the usual number of shares traded, price +5% | Busiest day since Mar 2020');
  assert.equal(M.size({ ...b, grp: 'Fed', unit: '$bn', x: -85.2, span: 'week' }), '−$85 billion');
});
test('what followed is never called a signal without the test', () => {
  assert.match(M.after(b).text, /Only 4 earlier cases/);
  assert.match(M.after({ after: { n: 19, med: 1.1, up: 63, any_med: 1.4, any_up: 66, holds: false, since: '2002' } }).text, /Not clearly different/);
  assert.match(M.after({ after: { n: 30, med: 4, up: 80, any_med: 1.4, any_up: 66, holds: true, since: '2002' } }).text, /not a promise/);
});
test('days, odds and the markets now', () => {
  assert.deepEqual(M.byDay([{ day: '2026-12-21' }, { day: '2026-12-23' }, { day: '2026-12-21' }]).map(([d, l]) => d + l.length), ['2026-12-231', '2026-12-212']);
  assert.equal(M.dayName('2026-12-23', '2026-12-24'), 'Yesterday');
  assert.equal(M.odds({ one_in: 1343 }), '1,300');
  const l = M.against({ items: [{ sym: '^HSI', label: 'Oil', z: -2.4, chg: -3 }, { sym: '^GSPC', z: 0.5, chg: 0.7 }, { sym: null, z: 9, chg: 1 }] });
  assert.deepEqual(l.map((x) => x.sym), ['^GSPC', '^HSI']);
  assert.equal(M.mood(l), 'Oil moved at least twice its usual day, the other market did not');
});

import { auctionWord, billions, lastWeek, repoWord } from '../ui/src/lib/cash.js';
import { general, merge, movers, whenMs } from '../ui/src/lib/heads.js';
import { posts } from '../ui/src/lib/posts.js';
const weeks = (n, f, step = 7) => Array.from({ length: n }, (_, i) => [new Date(Date.parse('2026-12-23') - (n - 1 - i) * step * 864e5).toISOString().slice(0, 10), f(i)]);
test('money: sizes and sentences', () => {
  assert.equal(billions(6750), '$6.75 trillion'); assert.equal(billions(13), '$13 billion'); assert.equal(billions(0.9), '$900 million'); assert.equal(billions(102.25), '$102 billion');
  assert.match(auctionWord({ rank: 93 }), /^Very strong/); assert.match(auctionWord({ rank: 4 }), /among the worst/); assert.match(auctionWord({ rank: 14 }), /weaker than 86%/);
  assert.match(repoWord({ sofr: [['a', 4.27]], low: [['a', 4]], high: [['a', 4.25]] }).text, /4\.27%, above/); assert.match(repoWord({ sofr: [['a', 4.1]], low: [['a', 4]], high: [['a', 4.25]] }).text, /inside/);
  assert.match(lastWeek({ weeks: weeks(8, (i) => (i > 3 ? 6 : 3)) }), /\$6 billion of Treasuries.*\$24 billion, faster/);
});
test('news: one headline once, beside every market it is about; opinion and notices left out', () => {
  const now = Date.parse('2026-12-24T20:00:00Z'), n = (title, site, date = '2026-12-24 12:00:00') => ({ title, site, date, url: 'https://x.test/' + title.length });
  const l = merge([{ sym: 'A', name: 'A', news: [n('Oil prices drop as supply fears recede', 'Reuters'), n('3 stocks to buy now', 'CNBC'), n('Why I like oil', 'The Motley Fool'), n('Kaplan Fox alerts investors: class action', 'Reuters')] }, { sym: 'B', name: 'B', news: [n('Oil prices drop as supply fears recede', 'Reuters'), n('Old story', 'WSJ', '2026-12-10 09:00:00')] }], now);
  assert.equal(l.length, 1); assert.deepEqual(l[0].beside.map((b) => b.sym), ['A', 'B']);
  assert.equal(new Date(whenMs('2026-12-24 12:00:00')).toISOString(), '2026-12-24T17:00:00.000Z'); assert.equal(new Date(whenMs('2026-07-01 12:00:00')).toISOString(), '2026-07-01T16:00:00.000Z');
  assert.deepEqual(general({ news: [{ title: 'Treasury yields climb', ticker: '', source: 's' }, { title: 'A new cafe opens', ticker: '' }, { title: 'Gold up', ticker: 'GLD' }] }).map((x) => x.sym), ['^TNX']);
  assert.deepEqual(movers({ items: [{ grp: 'movers', sym: 'TPR', label: 'TPR', chg: 5 }, { grp: 'movers', sym: 'GNRC', label: 'GNRC', chg: -6 }, { grp: 'world', sym: 'X', label: 'X', chg: 9 }] }).map((x) => x[0]), ['GNRC', 'TPR']);
});
test('charts to post: words fit X, each with its source', () => {
  const s = (f, n = 300) => weeks(n, f), d = { auctions: { recent: [{ d: '2026-12-22', t: '20-Year', size: 13, btc: 2.8, btc0: 2.66, rank: 93, y: 5.44 }], terms: { '20-Year': { d: s(() => 1, 40).map((x) => x[0]), btc: s((i) => 2 + i / 50, 40).map((x) => x[1]), y: s(() => 5, 40).map((x) => x[1]) } } }, repo: { sofr: s(() => 4.17), low: s(() => 4), high: s(() => 4.25), rrp: s((i) => 300 - i), fails: s(() => 100) }, fed: { weeks: s(() => 5, 26), assets: s((i) => 6 + i / 1000), reserves: s(() => 3), cash: s(() => 850) }, buybacks: Array.from({ length: 8 }, (_, i) => ({ d: `2026-12-${20 - i}`, bn: 2 + i, offered: 40 })) };
  const l = posts(d); assert.equal(l.length, 10);
  for (const p of l) { assert.ok(p.words.length < 281 && p.words.length > 30, p.id + ' ' + p.words); assert.ok(p.source && p.big && p.sub && p.v.length > 7, p.id); assert.doesNotMatch(p.words + p.sub + p.title, /undefined|NaN|null| {2}|—/, p.id + ' ' + p.words + ' ' + p.sub); }
});

import * as G from '../ui/src/lib/guess.js';
import { minute } from '../ui/src/lib/minute.js';
test('his guess: steps that fit the figure, settled once, scored against the forecast', () => {
  assert.equal(G.step({ e: 2.9, p: 3 }), 0.1); assert.equal(G.step({ e: 215, p: 211 }), 5); assert.equal(G.step({ e: 51, p: 50.2 }), 0.5); assert.equal(G.step({ e: 0, p: 0.2 }), 0.1);
  assert.equal(G.move(2.9, 1, 0.1), 3); assert.equal(G.move(215, -1, 5), 210); assert.equal(G.move(0.1, -2, 0.1), -0.1);
  const all = { a: { g: 3, e: 2.9 }, b: { g: 1, e: 2 }, c: { g: 5, e: 5 } }, done = G.settle(all, [{ id: 'a', a: 3.1, e: 2.9 }, { id: 'b', a: 2.2, e: 2 }]);
  assert.equal(G.verdict(done.a), 'won'); assert.equal(G.verdict(done.b), 'lost'); assert.equal(G.verdict(done.c), null); assert.equal(G.settle(done, [{ id: 'a', a: 9 }]), done);
  assert.deepEqual(G.score(done), { n: 2, won: 1, tie: 0, open: 1 }); assert.match(G.said(G.score(done)), /1 of 2 times/);
});
test('the day in a minute: one thing a card, nothing blank', () => {
  const band = { items: [{ sym: '^GSPC', label: 'S&P 500', chg: 0.4, z: 0.5 }, { sym: 'EWZ', label: 'Brazil', chg: -3.1, z: -2.6 }] }, m = { id: 'x', grp: 'Flows', name: 'F', sym: 'SPY', day: '2026-12-22', span: 'week', x: 3.4, up: true, unit: '%', note: 26658, one_in: 126, n: 126, last: null, from: '2026', spark: [1, 2, 3], tone: 0 };
  const now = Date.parse('2026-12-24T23:00:00Z'), r = { c: 'US', out: true, key: true, i: 3, at: Date.parse('2026-12-24T13:30:00Z'), title: 'Weekly jobless claims', rows: [{ a: 181, e: 205, p: 210, unit: 'K', how: 'bad' }] }, nx = { c: 'US', out: false, key: true, at: Date.parse('2026-12-30T19:00:00Z'), title: 'Fed minutes', rows: [{ e: null, p: null }] };
  const money = { auctions: { recent: [{ d: '2026-12-24', t: '8-Week', size: 102, btc: 3.07, btc0: 2.69, rank: 87 }] }, repo: { sofr: [['2026-12-23', 4.19]], low: [['a', 4]], high: [['a', 4.25]] } };
  const s = minute({ band, moves: { moves: [m] }, money, list: [r, nx], now, today: '2026-12-24', open: false });
  assert.deepEqual(s.cards.map((c) => c.id), ['spx', 'far', 'm:x', 'rel', 'auc', 'repo', 'next']); assert.equal(s.title, 'The day in a minute');
  for (const c of s.cards) assert.doesNotMatch([c.k, c.big, c.t, c.sub].join(' '), /undefined|NaN|null|—|\.\./, c.id);
  assert.match(s.cards[3].big, /181K/); assert.match(s.cards[3].t, /Better than expected/); assert.match(s.cards[1].big, /Brazil −3\.1%/);
});
import { watching, against as near, mood as feel } from '../ui/src/lib/moves.js';
test('markets beside their own usual day: live where there is a price, the last session where not', () => {
  const doc = { usual: [{ sym: 'GC=F', name: 'Gold', sd: 1, chg: -2.5 }, { sym: '^GSPC', name: 'S&P 500', sd: 0.8, chg: 0.1 }, { sym: '^TNX', name: '10-year yield', sd: 0.05, chg: 0.01 }] }, b = watching(doc, new Map([['^TNX', { chg: 0.2, pct: 4 }]]));
  assert.deepEqual(near(b).map((x) => x.sym), ['^GSPC', '^TNX', 'GC=F']); assert.equal(near(b)[1].z, 4); assert.match(feel(near(b)), /^2 of 3 markets/);
});
