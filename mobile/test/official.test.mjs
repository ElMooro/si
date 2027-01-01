import test from 'node:test';
import assert from 'node:assert/strict';
import * as O from '../ui/src/lib/official.js';

const NOW = Date.parse('2027-01-01T04:40:00Z'), row = (d, n, a = null, c = 'US') => [d, c, n, 3, 181, 185, a, 'K'];
test('the period a row names is the day its series is dated by', () => {
  const t = (n, d) => O.periodDay(n, Date.parse(d + 'T13:30:00Z'));
  assert.deepEqual([t('Initial Jobless Claims (Dec/26)', '2026-12-31'), t('Initial Jobless Claims (Dec/26)', '2027-01-02'), t('CPI (Dec)', '2027-01-13'), t('CPI (Nov)', '2026-12-10'), t('GDP Growth Rate QoQ (Q3)', '2026-12-23'), t('GDP Growth Rate QoQ (Q4)', '2027-01-28'), t('FOMC Minutes', '2027-01-28'), t('ISM (Flash)', '2027-01-28')], ['2026-12-26', '2026-12-26', '2026-12-01', '2026-11-01', '2026-07-01', '2026-10-01', '', '']);
});
test('a level, a change, on the month and on the year', () => {
  const p = [['2025-12-01', 100], ...Array.from({ length: 11 }, (_, i) => [`2026-${String(i + 1).padStart(2, '0')}-01`, 101 + i]), ['2026-12-01', 114]];
  assert.equal(O.figure(['X', 'v', 1000], [['2026-12-26', 181000]], '2026-12-26'), 181); assert.equal(O.figure(['X', 'd'], p, '2026-12-01'), 3); assert.equal(O.figure(['X', 'm'], p, '2026-12-01'), 2.7); assert.equal(O.figure(['X', 'y'], p, '2026-12-01'), 14);
  const w = [['2026-12-05', 180000], ['2026-12-12', 190000], ['2026-12-19', 181000], ['2026-12-26', 179000]]; assert.equal(O.figure(['X', 'a', 1000], w, '2026-12-26'), 182.5); assert.equal(O.figure(['X', 'a', 1000], w.slice(1), '2026-12-26'), null); assert.equal(O.figure(['X', 'a', 1000], [['2026-11-28', 1], ...w.slice(1)], '2026-12-26'), null);
  assert.equal(O.figure(['X', 'v'], p, '2027-01-01'), null); assert.equal(O.figure(['X', 'y'], p.slice(1), '2026-12-01'), null); assert.equal(O.figure(['X', 'y'], p.filter((x) => x[0] !== '2026-05-01'), '2026-12-01'), null);
});
test('only what is out, missing and published elsewhere is asked for, and a source that fails leaves the row alone', async () => {
  const rows = [row('2026-12-31 13:30', 'Initial Jobless Claims (Dec/26)'), row('2026-12-31 13:30', 'Continuing Jobless Claims (Dec/19)'), row('2026-12-23 13:30', 'Initial Jobless Claims (Dec/19)', 181), row('2027-01-07 13:30', 'Initial Jobless Claims (Jan/02)'), row('2026-12-31 13:30', 'Chicago PMI (Dec)'), row('2026-12-31 13:30', 'Unemployment Rate (Dec)', null, 'DE')], asked = [];
  const got = await O.fill(rows, async (id) => { asked.push(id); if (id === 'fred:CCSA') throw new Error('down'); return [['2026-12-19', 181000], ['2026-12-26', 179000]]; }, NOW);
  assert.deepEqual(asked.sort(), ['fred:CCSA', 'fred:ICSA']); assert.equal(got[0][6], 179); assert.equal(got[1][6], null); assert.equal(got[3][6], null); assert.equal(got.length, 6);
  assert.equal(await O.fill([rows[2]], null, NOW), null); assert.equal(await O.fill([rows[0]], async () => [['2026-12-19', 181000]], NOW), null);
});
