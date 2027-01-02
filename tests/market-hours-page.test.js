'use strict';
// Market hours (jh-market-hours.js on market-hours.html), from data/market-hours.json (scripts/market_hours/build.py).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const M = require(path.join(R, 'jh-market-hours.js'));
const PAGE = fs.readFileSync(path.join(R, 'market-hours.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');
const WF = fs.readFileSync(path.join(R, '.github', 'workflows', 'market-hours.yml'), 'utf8');

const T = Date.UTC(2026, 11, 30, 15, 0);      // Dec 30 2026, 10:00 New York
const NY = { code: 'XNYS', name: 'New York Stock Exchange and Nasdaq', city: 'New York', tz: 'America/New_York', open: '09:30', close: '16:00', known_to: '2027-12-31',
  sessions: [['2026-12-30', Date.UTC(2026, 11, 30, 14, 30), Date.UTC(2026, 11, 30, 21, 0), null, null, 0], ['2026-12-31', Date.UTC(2026, 11, 31, 14, 30), Date.UTC(2026, 11, 31, 21, 0), null, null, 0],
    ['2027-01-04', Date.UTC(2027, 0, 4, 14, 30), Date.UTC(2027, 0, 4, 21, 0), null, null, 0]], holidays: [['2027-01-01', "New Year's Day"]], early: [], trading_days: { 2026: 251, 2027: 251 } };
const TK = { code: 'XTKS', name: 'Tokyo Stock Exchange', city: 'Tokyo', tz: 'Asia/Tokyo', open: '09:00', close: '15:30', break: ['11:30', '12:30'], known_to: '2027-12-31',
  sessions: [['2026-12-31', Date.UTC(2026, 11, 31, 0, 0), Date.UTC(2026, 11, 31, 6, 30), Date.UTC(2026, 11, 31, 2, 30), Date.UTC(2026, 11, 31, 3, 30), 0]], holidays: [['2027-01-01', "New Year's Day"], ['2027-01-04', 'Market holiday']], early: [], trading_days: { 2027: 245 } };
const SH = { code: 'XSHG', name: 'Shanghai Stock Exchange', city: 'Shanghai', tz: 'Asia/Shanghai', open: '09:30', close: '15:00', known_to: '2026-12-31', sessions: [], holidays: [], early: [], trading_days: { 2026: 242 } };
const DOC = { exchanges: [NY, TK, SH] };

test('status reads open, lunch and closed with the next change', () => {
  assert.deepEqual([M.status(NY, T).state, M.status(NY, T).next], ['open', 'closes']);
  assert.equal(M.status(NY, Date.UTC(2026, 11, 30, 22, 0)).next, 'opens');
  assert.equal(M.status(TK, Date.UTC(2026, 11, 31, 3, 0)).state, 'lunch');
  assert.equal(M.status(TK, Date.UTC(2026, 11, 31, 1, 0)).next, 'lunch');
  assert.ok(M.status(SH, T).unknown);
  assert.equal(M.dur(90 * 60000), '1h 30m');
});

test('the clock puts New York first and says when a calendar is not yet known', () => {
  const h = M.clockHtml(DOC, T);
  assert.ok(h.indexOf("data-mh-ex='XNYS'") < h.indexOf("data-mh-ex='XTKS'"));
  assert.match(h, /data-mh-state='open'/);
  assert.match(h, /its 2027 calendar isn&#39;t in the rules yet/);
  assert.match(h, /break 11:30 to 12:30/);
});

test('the 24-hour strip splits a session at its lunch break, and the read names New York first', () => {
  const s = M.stripSvg(DOC, Date.UTC(2026, 11, 30, 23, 0), 1000);
  assert.equal((s.match(/data-mh-bar='XTKS'/g) || []).length, 2);
  assert.match(M.readLine(DOC, T), /^New York is open, closing in 6h 0m\. 1 of 3 exchanges are trading now \(New York\)\./);
});

test('coming closures list every exchange by day', () => {
  const h = M.comingHtml(DOC, T, 30);
  assert.equal((h.match(/<tr><td class='l'>2027-01-0/g) || []).length, 3);
  assert.match(M.yearHtml(TK), /245 trading days/);
});

test('the page, the GO commands and the twice-a-month build are wired', () => {
  for (const id of ['s-clock', 's-strip', 's-coming', 's-year', 'mh-pick', 'mh-tip']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  for (const id of ['EXCH', 'CDR', 'TZ']) assert.ok(GO.includes('id: "' + id + '"'), id);
  assert.match(WF, /cron: '17 6 1,15 \* \*'/);
  assert.match(WF, /scripts\/market_hours\/build\.py --upload/);
});

test('over a holiday the strip looks as many days ahead as it takes until half of the exchanges trade', () => {
  const t = Date.UTC(2027, 0, 1, 12), day = 864e5, at = (d) => ['x', t + d * day, t + d * day + 6 * 36e5, null, null, 0], doc = (a) => ({ exchanges: a.map((d, i) => ({ code: 'X' + i, name: 'X', city: 'C' + i, tz: 'UTC', sessions: [at(d)] })) });
  assert.equal(M.ahead(doc([0.2, 0.5, 3]), t), 1); assert.equal(M.ahead(doc([0.5, 2.2, 2.9]), t), 3); assert.equal(M.ahead(doc([9, 9]), t), 5);
  const s = M.stripSvg(doc([2.2, 2.9]), t, 1000); assert.equal((s.match(/data-mh-bar/g) || []).length, 2); assert.match(s, />\+72h</);
});
