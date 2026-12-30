'use strict';
// Most explosive (jh-explosive.js on explosive.html), from justhodl-explosive. Khalid, 2026-12-30: "tracks the stocks the most explosive
// stocks and etfs the ones that once they pump or dump. They pump or dump big".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const X = require(path.join(R, 'jh-explosive.js'));
const PAGE = fs.readFileSync(path.join(R, 'explosive.html'), 'utf8');
const ENGINE = fs.readFileSync(path.join(R, 'aws/lambdas/justhodl-explosive/source/xp_build.py'), 'utf8');
const F = JSON.parse('[' + /\nFIELDS = \[([\s\S]*?)\]/.exec(ENGINE)[1] + ']');
const base = { kind: 'stock', name: 'SOME COMPANY INC', sector: 'Tech', cap: 5000, dollars: 50, leader: 0, score: 80, pump: 0.3, dump: -0.25, pumps: 9, dumps: 6, top_pump: 1.2, top_pump_day: '2026-03-02', top_dump: -0.6, top_dump_day: '2026-04-08', year: 0.4, year_ago: 0.2, year_n: 6, year_ago_n: 4, swing: 0.9, sessions: 756, now: 0, now_size: null, now_best: null, now_start: null, now_days: null, last: 1, last_size: 0.2, last_day: '2026-12-01' };
const row = (t, o) => { const x = { ...base, t, ...o }; return F.map((f) => x[f]); };
const doc = { fields: F, rows: [row('WILD', { score: 95, pump: 0.5, now: 1, now_size: 0.4, now_best: 0.6, now_start: '2026-12-15', now_days: 9 }), row('BIG', { cap: 90000, score: 70, now: -1, now_size: -0.3, now_best: -0.35, now_start: '2026-12-10', now_days: 12 }), row('TINY', { cap: 20, score: 99 }), row('THIN', { dollars: 3, score: 90 }), row('CALM', { pumps: 1, dumps: 0, score: 5 }), row('NEWCO', { score: null, sessions: 100, pumps: 2, dumps: 2 }), row('SPY', { kind: 'etf', score: 20, pump: 0.1, dump: -0.1 }), row('MINER', { kind: 'etf', cap: null, score: 92 })] };
const rows = X.objects(doc), names = (k, s) => X.order(X.pick(rows, k, s), 'score').map((r) => r.t);

test('the lists: easy to trade, big, tiny ones on request, new ones apart, the S&P 500 never ranked against itself', () => {
  assert.deepEqual(names('stock', 'trade'), ['WILD', 'BIG']);
  assert.deepEqual(names('stock', 'big'), ['BIG']);
  assert.deepEqual(names('stock', 'all'), ['TINY', 'WILD', 'THIN', 'BIG']);
  assert.deepEqual(names('stock', 'new'), ['NEWCO']);
  assert.deepEqual(names('etf', 'all'), ['MINER']);
  assert.equal(rows[0].change, 1);                                             // 40% this year from 20% the year before
  assert.ok(Math.abs(rows[0].often - 5) < 1e-9);
});

test('today’s price moves a pump that is under way, a quote of the engine’s own day does not', () => {
  const at = Date.UTC(2026, 11, 30, 18), q = { dayClose: 110, prevClose: 100, updatedTs: at };
  assert.ok(Math.abs(X.today(q, '2026-12-29') - 0.1) < 1e-9);
  assert.equal(X.today(q, '2026-12-30'), null);
  assert.equal(X.today({ dayClose: 0, prevClose: 100, updatedTs: at }, '2026-12-29'), null);
  const m = X.moving(X.pick(rows, 'stock', 'trade'), 1, { WILD: 0.25 })[0];
  assert.ok(Math.abs(m.v - 0.75) < 1e-9 && m.best === m.v && m.usual === 0.5);
  assert.deepEqual(X.moving(X.pick(rows, 'stock', 'trade'), -1, {}).map((x) => x.r.t), ['BIG']);
  const two = X.objects({ fields: F, rows: [row('OLD', { now: 1, now_size: 0.9, now_best: 0.9, now_days: 40 }), row('FRESH', { now: 1, now_size: 0.2, now_best: 0.2, now_days: 2 })] });
  assert.deepEqual([X.moving(two, 1)[0].r.t, X.moving(two, 1, null, 'new')[0].r.t], ['OLD', 'FRESH']);
  assert.ok(Math.abs(X.sizing(rows[0]) - 0.04) < 1e-9);
});

test('the pictures hold every name, move and month', () => {
  const h = X.hero([rows[6], rows[0]], 900);
  assert.match(h, /data-hero='2'/); assert.match(h, /S&amp;P 500|S&P 500/); assert.match(h, /\+50%/);
  const m = X.moves([[3000, 3010, 400], [3020, 3026, -300], [10580, 10590, 200, 1]], 800, 300, 2900, 10590);
  assert.match(m, /data-moves='3' data-first='2006-/); assert.equal((m.match(/data-i='/g) || []).length, 3);
  const months = []; for (let i = 0; i < 30; i++) months.push([(1998 + Math.floor(i / 12)) + '-' + String(i % 12 + 1).padStart(2, '0'), 20 + i, 10, 4000, 3, 2, 60]);
  assert.match(X.market(X.marketRows(months, 'stock', 'count'), 900, 300, false), /data-market='30' data-first='1998-01' data-last='2000-06'/);
  const y = X.marketRows(months, 'stock', 'yoy'); assert.equal(y.length, 18); assert.deepEqual(y[0], ['1999-01', 12, 0]);
});

test('the page finds a name’s file the way the engine files it', () => {
  assert.equal(X.crc('123456789'), 0xCBF43926);                                // the standard check value, same as Python's zlib.crc32
});

test('the words follow the numbers: no promise when the record says it did not pay', () => {
  const g = (o) => ({ biggest_pump: 0.6, biggest_dump: -0.41, stay: 0.73, both: 0.6, mean: 0.08, middle: -0.07, lost_half: 0.24, doubled: 0.09, spx: 0.146, ...o });
  const p = { top: { whole: g(), late: g() }, mid: { whole: g({ biggest_pump: 0.14, biggest_dump: -0.12 }) }, balance_again: { whole: 0.02 } };
  const w = X.testSay(p, 'stock');
  assert.match(w, /73 of 100 were still among the wildest fifth/); assert.match(w, /holding them didn’t pay/); assert.match(w, /\+8\.0% a year on average against \+14\.6%/); assert.match(w, /didn’t keep doing so/);
  const s = X.say(X.pick(rows, 'stock', 'trade'), 'stock', 'trade', {}, { persistence: { stock: p } });
  assert.match(s, /WILD is the most explosive stock that is easy to trade/); assert.match(s, /pumping now/); assert.match(s, /the middle one lost 7%/);
  assert.equal(X.nice('NEW ERA ENERGY & DIGITAL INC'), 'New Era Energy & Digital Inc'); assert.equal(X.nice('AXT INC'), 'AXT Inc');
});

test('the page has its places, keeps its own order and starts itself', () => {
  for (const id of ['xp-kind', 'xp-size', 'xp-hero', 'xp-table', 'xp-pumping', 'xp-dumping', 'xp-one', 'xp-market', 'xp-years', 'xp-groups', 'xp-follow', 'xp-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /jh-primary-engine" content="justhodl-explosive"/); assert.match(PAGE, /data-jh-own-order="1"/); assert.match(PAGE, /JHExplosive\.mount\(window\)/);
  assert.equal((PAGE.match(/data-jh-sec="/g) || []).length, 7);
});
