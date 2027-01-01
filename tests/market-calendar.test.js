// market-calendar.html + jh-market-calendar.js: a week at a time, clocks in his time zone, filters, and what each colour means. Made-up figures.
const test = require('node:test'), assert = require('node:assert'), fs = require('fs'), path = require('path');
const read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8'), C = require('../jh-market-calendar.js'), PAGE = read('market-calendar.html'), JS = read('jh-market-calendar.js');
test('weeks start on Monday, across months and years', () => {
  assert.strictEqual(C.monday('2027-01-04'), '2027-01-04'); assert.strictEqual(C.monday('2027-01-10'), '2027-01-04'); assert.strictEqual(C.monday('2027-01-01'), '2026-12-28'); assert.strictEqual(C.add('2026-12-28', 7), '2027-01-04');
});
test('a release keeps its own moment: early Tuesday in Tokyo is Monday evening in Chicago, and summer time is followed', () => {
  assert.deepStrictEqual(C.local('2027-01-05', '00:30', 'America/Chicago').slice(0, 2), ['2027-01-04', '6:30 PM']);
  assert.deepStrictEqual(C.local('2027-07-06', '12:30', 'America/Chicago').slice(0, 2), ['2027-07-06', '7:30 AM']);
  assert.deepStrictEqual(C.local('2027-01-05', null, 'UTC'), ['2027-01-05', '']);
});
test('country, importance and order: the US first at the same minute, then the most important', () => {
  const r = [['2027-01-05', '13:30', 'BR', 'Small', 1, '', 1, 2, null, '%'], ['2027-01-05', '13:30', 'CA', 'Big', 3, '', 1, 2, null, '%'], ['2027-01-05', '13:30', 'US', 'Mid', 2, '', 1, 2, 3, 'K'], ['2027-01-05', '09:00', 'PE', 'Lima', 3, '', 1, 2, 3, '%']];
  const n = (o) => C.econ(r, Object.assign({ zone: 'UTC' }, o)).map((x) => x.n);
  assert.deepStrictEqual(n({ cc: 'g20', min: 2 }), ['Mid', 'Big']); assert.deepStrictEqual(n({ cc: 'all', min: 0 }), ['Lima', 'Mid', 'Big', 'Small']); assert.deepStrictEqual(n({ cc: 'PE', min: 3 }), ['Lima']);
});
test('green and red only where more is plainly better; otherwise an arrow alone', () => {
  assert.strictEqual(C.beat('GDP Growth Rate', 3, 2), 'up'); assert.strictEqual(C.beat('Retail Sales', 1, 2), 'dn'); assert.strictEqual(C.beat('Unemployment Rate', 5, 4), 'over'); assert.strictEqual(C.beat('Core CPI YoY', 2, 3), 'under'); assert.strictEqual(C.beat('GDP', 2, 2), ''); assert.strictEqual(C.beat('GDP', null, 2), ''); assert.strictEqual(C.beat('BoE vote', '9 of 9', '5 of 9'), '');
});
test('figures as people write them', () => {
  assert.strictEqual(C.figure(-112.2, 'K'), '−112.2K'); assert.strictEqual(C.figure(2, '%'), '2%'); assert.strictEqual(C.figure(null, '%'), ''); assert.strictEqual(C.figure('9 of 9', ''), '9 of 9'); assert.strictEqual(C.figure(49.5, 'Points'), '49.5'); assert.strictEqual(C.money(2.15e10), '$21.5B'); assert.strictEqual(C.money(-0.49), '−$0.49');
});
test('company tabs follow S&P 500 and his watchlists', () => {
  const d = { earnings: [{ date: '2027-01-05', rows: [{ t: 'AAA', sp: true }, { t: 'BBB', sp: false }] }], ipos: [{ date: '2027-01-06', rows: [{ t: 'NEW' }] }] }, t = (k, o) => C.corp(d, k, o).map((x) => x.t);
  assert.deepStrictEqual(t('earnings', { who: 'all' }), ['AAA', 'BBB']); assert.deepStrictEqual(t('earnings', { who: 'sp' }), ['AAA']); assert.deepStrictEqual(t('earnings', { who: 'wl', list: { BBB: 1 } }), ['BBB']); assert.deepStrictEqual(t('listings', { who: 'all' }), ['NEW']); assert.deepStrictEqual(C.corp(null, 'splits', { who: 'all' }), []);
});
test('every part the script looks for stands on the page, and each tab has its address', () => {
  for (const m of JS.matchAll(/\$\('(mc-[a-z]+)'\)/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  for (const t of ['economy', 'earnings', 'dividends', 'listings', 'splits']) assert.ok(PAGE.includes('<i id="' + t + '">'), t);
  assert.ok(!/[\u2014\u2013] /.test(PAGE.replace(/<style>[\s\S]*<\/style>/, '')));
});
