'use strict';
// The names he gives his tickers and lists (his words, 2026-12-28: "make sure i can edit the name and once i do.it shoild change it even
// in my watchlist"), and the cards of his lists, drawn by GO's own card.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('fs'), path = require('path'), vm = require('vm');
const R = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8'), N = require('../jh-names.js'), GO = require('../jh-go-cards.js');

test('the site and the Windows app keep names by the same rules', () => assert.equal(R('jh-names.js'), R('desktop/src/shared/names.js')));

test('a name stands on the ticker under every exchange tag, and an empty one is the original again', () => {
  let d = N.put(N.tidy(null), 't', 'amex:ihi', '  Medical   devices ', 10);
  assert.equal(N.book(d).t('AMEX:IHI'), 'Medical devices'); assert.equal(N.book(d).t('IHI'), 'Medical devices'); assert.equal(N.book(d).t('IHF'), '');
  d = N.put(d, 'l', 'c:red', 'Danger', 11); assert.equal(N.book(d).l('c:red'), 'Danger');
  d = N.put(d, 't', 'NASDAQ:IHI', '', 20); assert.equal(N.book(d).t('AMEX:IHI'), '', 'the newer word on the same share counts');
  assert.equal(N.clean('<b>x</b>\n'), 'b x /b');
});

test('two devices never undo each other: item by item, the newer one stays', () => {
  const a = N.put(N.put(N.tidy(null), 't', 'SPX', 'A', 5), 'l', '1', 'Mine', 9), b = N.put(N.put(N.tidy(null), 't', 'SPX', 'B', 7), 't', 'GLD', 'Gold', 3);
  const m = N.merge(a, b), n = N.merge(b, a);
  assert.ok(N.same(m, n)); assert.deepEqual([N.book(m).t('SPX'), N.book(m).t('GLD'), N.book(m).l('1')], ['B', 'Gold', 'Mine']);
  assert.deepEqual(N.tidy({ m: { 'x:1': { n: 'no', at: 1 }, 't:Y': { n: 'no' }, 't:Z': 'no' } }).m, {});
});

test('his names are found by any words in them', () => {
  const b = N.book(N.put(N.put(N.tidy(null), 't', 'AMEX:IHI', 'Medical devices, early signal', 1), 'l', '7', 'Fed path', 2));
  assert.deepEqual(b.find('signal med').map((x) => x.id), ['AMEX:IHI']); assert.deepEqual(b.find('fed').map((x) => x.k), ['l']); assert.deepEqual(b.find(''), []);
});

test('the pages of his lists draw with the same card and filters as GO', () => {
  assert.match(R('bb-go.html'), /JHGoCards\.card\(/); assert.match(R('jh-barometers.js'), /GO\.card\(\{ code:/);
  for (const f of ['bb-go.html', 'barometers.html']) { assert.match(R(f), /src="\/jh-go-cards\.js\?v=/); assert.match(R(f), /src="\/jh-names\.js\?v=/); }
  const c = GO.card({ code: 'A<B', name: '"x"', tag: 'rgb(1,2,3)', on: true, attrs: 'data-k="1"' });
  assert.match(c, /class='fn on tagged'/); assert.match(c, /A&lt;B/); assert.match(c, /--tag:rgb\(1,2,3\)/); assert.match(c, /★/);
  assert.doesNotMatch(GO.chips([['red', '#f00', 3, 'Red']], null, 'red'), />All /); assert.match(GO.chips([['red', '#f00', 3, 'Red']], 5, ''), />All 5</);
});

test('no two parts of the list page share a name, so none silently takes the place of another', () => {
  const f = [...R('jh-barometers.js').matchAll(/^  function (\w+)\(/gm)].map((x) => x[1]);
  assert.deepEqual(f.filter((x, i) => f.indexOf(x) !== i), []);
});

test('a list is read by its original name, whatever he calls it', () => {
  const src = R('jh-watch-rail.js'), rail = require('../jh-watch-rail.js'), x = { id: '1', t: 'X', n: 'My words', n0: 'Gold - Predict Future', g: 'other' };
  // a color's list he renames stays that color's list: same color, same key for its name
  assert.equal(rail.color({ id: '9', n: 'My blue list', n0: 'Blue list' }), 'blue'); assert.equal(rail.lid({ id: '9', n: 'My blue list', n0: 'Blue list' }), 'c:blue');
  assert.ok(src.length && rail.predicts(x)); assert.ok(!rail.predicts({ ...x, n: 'Predict', n0: 'Gold' }));
});

test('the Windows app draws its bar again when a name changes, and hands names between its pages', () => {
  assert.match(R('desktop/src/renderer/shell.js'), /JHNames\.on\(\(\) => \{ if \(window\.jhWatchRail\) window\.jhWatchRail\.redraw\(true\)/);
  assert.match(R('desktop/src/main/main.js'), /page:setNames/); assert.match(R('desktop/src/preload/page.js'), /setNames:/);
});
