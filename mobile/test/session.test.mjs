import test from 'node:test';
import assert from 'node:assert/strict';
import { session, holidays } from '../ui/src/lib/session.js';
const at = (s) => session(Date.parse(s)), day = (y) => [...holidays(y).h.keys()].map((t) => new Date(t).toISOString().slice(5, 10));
test('the exchange\'s own holiday list', () => {
  assert.deepEqual(day(2026), ['01-01', '01-19', '02-16', '04-03', '05-25', '06-19', '07-03', '09-07', '11-26', '12-25']);
  assert.deepEqual(day(2027), ['01-01', '01-18', '02-15', '03-26', '05-31', '06-18', '07-05', '09-06', '11-25', '12-24']);
  assert.ok(!day(2028).includes('01-01') && !day(2027).includes('12-31'));
});
test('Christmas week as he sees it in Chicago', () => {
  assert.equal(at('2026-12-24T17:00:00Z').text, 'Open until 12:00 PM');
  assert.equal(at('2026-12-25T01:30:00Z').text, 'Closed, opens Monday 8:30 AM');
  assert.equal(at('2026-12-25T15:00:00Z').text, 'Closed for Christmas, opens Monday 8:30 AM');
  assert.equal(at('2026-12-27T15:00:00Z').text, 'Closed, opens tomorrow 8:30 AM');
  assert.equal(at('2026-12-28T13:00:00Z').text, 'Closed, opens 8:30 AM');
  assert.equal(at('2026-12-28T14:30:00Z').text, 'Open until 3:00 PM');
  assert.equal(at('2027-07-14T14:30:00Z').open, true);
  assert.equal(at('2027-07-14T20:00:00Z').text, 'Closed, opens tomorrow 8:30 AM');
});

test('every hour and day on a screen names its zone, so a phone set to another one still shows Central time', async () => {
  const { readdirSync, readFileSync } = await import('node:fs'), dir = new URL('../ui/src/', import.meta.url), bad = [];
  for (const f of [...readdirSync(dir), ...readdirSync(new URL('lib/', dir)).map((x) => 'lib/' + x)].filter((x) => /\.jsx?$/.test(x))) for (const m of readFileSync(new URL(f, dir), 'utf8').matchAll(/toLocale(Date|Time)?String\([^;]{0,200}/g)) if ((m[1] || /month|hour|weekday/.test(m[0].slice(0, 90))) && !/timeZone/.test(m[0].slice(0, 90))) bad.push(f + ': ' + m[0].slice(0, 80));
  assert.deepEqual(bad, []);
});
test('a thin stock keeps the clock on its day line', async () => {
  const { slots } = await import('../ui/src/lib/session.js'), day = 1798675200, at = (m) => ({ t: day + m * 60, v: 1 });
  assert.deepEqual(slots({ inside: true, day, l: [at(570), at(575), at(600), at(955)] }), [0, 1, 6, 77]);
  assert.deepEqual(slots({ inside: true, day, l: [at(580), at(955)] }), [2, 77]);                       // its first trade came late
  assert.deepEqual(slots({ inside: true, day, l: [at(700), at(955)] }), [26, 77]);                       // hours after the open
  assert.deepEqual(slots({ inside: true, day, l: [at(0), at(5), at(15)] }), [0, 1, 3]);                 // a coin trades all day
  assert.deepEqual(slots({ l: [at(0), at(900)] }), [0, 1]);
});
