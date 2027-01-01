import test from 'node:test';
import assert from 'node:assert/strict';
import { at, sectors, squarify } from '../ui/src/lib/tree.js';
import * as M from '../ui/src/lib/maps.js';
import * as B from '../ui/src/lib/board.js';
import * as C from '../ui/src/lib/calls.js';
import { agenda } from '../ui/src/lib/econ.js';

test('a heat map fills its room, by size, without gaps or overlaps', () => {
  const l = [60, 25, 9, 4, 1, 1, 0].map((v, i) => ({ v, i })), r = squarify(l, 0, 0, 300, 400);
  assert.equal(r.length, 6);                                                    // nothing of no size
  assert.ok(Math.abs(r.reduce((s, x) => s + x.w * x.h, 0) - 120000) < 1e-6);
  for (const x of r) { assert.ok(Math.abs(x.w * x.h - x.i.v * 1200) < 1e-6); assert.ok(x.x >= -1e-9 && x.y >= -1e-9 && x.x + x.w <= 300 + 1e-6 && x.y + x.h <= 400 + 1e-6); }
  for (const a of r) for (const b of r) if (a !== b) assert.ok(a.x + a.w <= b.x + 1e-6 || b.x + b.w <= a.x + 1e-6 || a.y + a.h <= b.y + 1e-6 || b.y + b.h <= a.y + 1e-6);
  assert.equal(at(r, 1, 1).i.i, 0);                                             // the largest top left
  const s = sectors([{ g: 'A', v: 50 }, { g: 'B', v: 40 }, { g: 'A', v: 10 }, { g: 'C', v: 0.01 }], 300, 400);
  assert.equal(s[0].g, 'A'); assert.equal(s[0].t.length, 2); assert.equal(s.find((x) => x.g === 'C').named, false);
  assert.deepEqual(squarify([], 0, 0, 10, 10), []);
});
test('the maps: spans by name, the furthest first, the S&P 500 apart', () => {
  const m = { id: 'world', win: ['1D', '1Y'], first: ['^GSPC', 'United States', 'Developed', null, -0.8, 6], t: [['A', 'a', 'x', null, 1, null], ['B', 'b', 'y', null, -2, 5], ['C', 'c', 'x', null, 3, -9]] }, l = M.tiles(m);
  assert.deepEqual(M.best(l, '1D').up.map((t) => t.sym), ['C', 'A']); assert.deepEqual(M.best(l, '1D').down.map((t) => t.sym), ['B']);
  assert.deepEqual(M.how(l, '1Y'), { up: 1, down: 1, of: 2 }); assert.equal(M.first(m).ch['1Y'], 6); assert.deepEqual(M.groups(l).map(([g, a]) => [g, a.length]), [['x', 2], ['y', 1]]);
  assert.equal(M.full('crypto', '1D'), 6); assert.equal(M.close('2026-12-30'), 'Wednesday, Dec 30');
});
test('the numbers in their own units', () => {
  const r = (o) => ({ dec: 2, u: '%', side: 0, ...o });
  assert.equal(B.show(5.07, r()), '5.07%'); assert.equal(B.moved(0.05, r()), '+0.05'); assert.equal(B.moved(-0.004, r()), '−0.004'); assert.equal(B.moved(0, r()), 'no change');
  assert.equal(B.show(5.856, r({ u: '$T' })), '$5.86 T'); assert.equal(B.moved(-0.0339, r({ u: '$T' })), '−$34 B'); assert.equal(B.moved(50.7, r({ u: '$bn', dec: 0 })), '+$51 B');
  assert.equal(B.show(-6, r({ u: 'K', dec: 0 })), '−6K'); assert.equal(B.show(9, r({ u: ' of 22', dec: 0 })), '9'); assert.equal(B.moved(-9, r({ u: ' of 22', dec: 0 })), '−9'); assert.equal(B.show(22.99, r({ u: 'x', dec: 1 })), '23.0×');
  assert.equal(B.show(-0.001, r()), '0.00%');
  assert.equal(B.year(r({ yr: 2.5, yk: 'pct' })), '+2.5%'); assert.equal(B.year(r({ yr: null })), '');
  assert.equal(B.tone(1, r({ side: -1 })), 'dn'); assert.equal(B.tone(-1, r({ side: -1 })), 'up'); assert.equal(B.tone(1, r()), '');
});
test('when a change happened, also over a month that was never published', () => {
  assert.equal(B.span({ s: 'm', was: '2026-10-01', d: '2026-11-01' }), 'on the month'); assert.equal(B.span({ s: 'm', was: '2026-09-01', d: '2026-11-01' }), 'since Sep');
  assert.equal(B.span({ s: 'd', was: '2026-12-22', d: '2026-12-30' }), 'on the week'); assert.equal(B.when({ s: 'm', d: '2026-11-01' }), 'November 2026'); assert.equal(B.when({ s: 'd', d: '2026-12-29' }), 'December 29, 2026');
  assert.equal(B.place({ rank: 82, from: '1996' }), 'Higher than 82% of its readings since 1996'); assert.equal(B.place({ rank: 0, from: '1996' }), 'Among the lowest since 1996'); assert.equal(B.place({ rank: null }), '');
});
test('the long line, as it is and against a year before', () => {
  const s = ['1996-11', [1, 2, null, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 1, 5]];
  assert.deepEqual(B.long(s, false, { yk: 'diff' }).slice(0, 3), [['1996-11-28', 1], ['1996-12-28', 2], ['1997-02-28', 4]]);
  assert.deepEqual(B.long(s, true, { yk: 'diff' }), [['1997-11-28', 12], ['1997-12-28', -1]]);            // a month without a reading has no change
  assert.deepEqual(B.long(s, true, { yk: 'pct' })[0], ['1997-11-28', 1200]);
});
test('the calls in a few words', () => {
  const r = C.risk({ call: { state: 'off', on: 9, of: 22, since: '2026-11-20', more: 5 } });
  assert.equal(r.big, 'Risk off'); assert.equal(r.tone, -1); assert.equal(r.say, '9 of 22 metrics say on, since Nov 20'); assert.match(r.more, /5 more have to change sides before it turns on/);
  const d = { conclusion: { stance: 'No tested call on stocks', stance_text: 'keep your usual stock weight', favor: [{ short: 'Long bonds' }], avoid: [{ short: 'Gold' }, { short: 'Bitcoin' }], fall: { odds: 0.349, usual: 0.222, text: 'x' } }, topics: [{ name: 'US stocks (S&P 500)', grade: 'D', call: 'down' }] };
  assert.equal(C.decision(d).big, 'Keep your usual stock weight'); assert.equal(C.decision(d).say, 'Favor long bonds, less gold and Bitcoin'); assert.equal(C.decision(d).tone, 0);   // an untested lean colours nothing
  assert.equal(C.fall(d).big, '35%'); assert.equal(C.fall(d).tone, -1); assert.equal(C.fall({ conclusion: {} }), null);
  assert.equal(C.crisis({ score: 77, alarm_at: 85, band: 'ELEVATED' }).say, 'Elevated. The alarm is at 85'); assert.equal(C.trades({ market: { action: 'wait' }, picks: [{ t: 'SCHD' }] }).say, 'Next in line: SCHD');
  assert.deepEqual(C.rest(null), []); assert.equal(C.years(1540), '4.2 years'); assert.equal(C.trade('Other Precious Metals & Mining'), 'Precious metals and mining'); assert.equal(C.trade('REIT - Mortgage'), 'Mortgage REITs'); assert.equal(C.trade('Banks - Regional'), 'Banks, regional'); assert.equal(C.years(45), '45 days');
  assert.equal(C.name('CINEMARK HOLDINGS INC'), 'Cinemark Holdings'); assert.equal(C.name('iShares MSCI Japan ETF'), 'iShares MSCI Japan ETF');
  assert.deepEqual(C.hiders({ assets: [{ id: 'B', n: 'b', cr: [[1], [1], [1], [-1], [1]] }, { id: 'SP500', n: 's', cr: [[-1], [-1], [-1], [-1], [-1]] }, { id: 'N', n: 'new', cr: [[9], null] }] }).map((x) => [x.n, x.rose]), [['s', 0], ['b', 4]]);
});
test('the first screen lists today first, then the big days after it', () => {
  const now = Date.parse('2026-12-31T14:00:00Z'), r = (h, key, i, c = 'US') => ({ at: Date.parse(h), key, i, c, rows: [{}] });
  const l = [r('2026-12-31T13:30:00Z', true, 2), r('2026-12-31T14:45:00Z', false, 2), r('2026-12-31T15:00:00Z', false, 1), r('2026-12-31T16:00:00Z', false, 2, 'DE'), r('2027-01-05T15:00:00Z', true, 3), r('2027-01-06T15:00:00Z', false, 2), r('2027-01-08T13:30:00Z', true, 3)];
  assert.deepEqual(agenda(l, now, l[4]).map((x) => l.indexOf(x)), [0, 1, 6]);
  assert.deepEqual(agenda(l, now, null, 2).map((x) => l.indexOf(x)), [0, 1]);
});
test('a daily number that is behind the newest one says its day', () => {
  const l = [{ s: 'd', d: '2026-12-30' }, { s: 'd', d: '2026-12-31' }, { s: 'm', d: '2026-11-01' }];
  assert.deepEqual(l.map((r) => B.late(r, l)), ['Dec 30, ', '', '']);
});

test('risk on or off: each metric says where it stands in words that read right', () => {
  const of = (o) => C.stand({ line_words: 'its one-year average', ...o });
  assert.equal(C.stand({ unit: 'px', gap: -1.856, line_words: 'its 200-day average' }), '1.9% below its 200-day average');
  assert.equal(C.stand({ unit: 'of4', value: 2, gap: 0, line_words: 'half of them (Japan, Germany, UK, Hong Kong)' }), '2 of 4 (Japan, Germany, UK, Hong Kong)');
  assert.equal(C.stand({ unit: 'pct', value: 44.1352, gap: -5.865, line_words: 'half of them' }), '44% of them');
  assert.equal(C.stand({ unit: 'pct', value: -7.05416, gap: -2.054, line_words: 'minus 5%' }), '−7.1% from it, the line is minus 5%');
  assert.equal(of({ unit: 'pct', value: 3.56, gap: 0.578 }), '3.56%, 0.58 above its one-year average');
  assert.equal(of({ unit: 'pct', value: -2.938, gap: 0.003 }), '−2.94%, just above its one-year average');
  assert.equal(of({ unit: 'pts', value: 17.69, gap: -0.991 }), '17.7, 1.0 below its one-year average');
});
