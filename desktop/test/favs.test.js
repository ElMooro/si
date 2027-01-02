'use strict';
const test = require('node:test');
const assert = require('node:assert');
const os = require('os'), fs = require('fs'), path = require('path');
const F = require('../src/shared/favs');
const { Store } = require('../src/main/store');

const ids = ['page:/a.html', 'desk:b', 'page:/c.html', 'engine:d', 'desk:e', 'page:/f.html'];
const cols = { 'desk:b': 'blue', 'page:/c.html': 'red', 'engine:d': 'orange', 'desk:e': 'red', 'page:/f.html': 'yellow' };

test('colours run red, orange, yellow, green, blue', () => {
  assert.deepStrictEqual(F.KEYS, ['red', 'orange', 'yellow', 'green', 'blue']);
});

test('red is on top, then orange, yellow, green, blue, then untagged; his order inside a colour', () => {
  assert.deepStrictEqual(F.sorted(ids, cols), ['page:/c.html', 'desk:e', 'engine:d', 'page:/f.html', 'desk:b', 'page:/a.html']);
});

test('a colour filter shows only that colour', () => {
  assert.deepStrictEqual(F.visible(ids, cols, 'red'), ['page:/c.html', 'desk:e']);
  assert.deepStrictEqual(F.visible(ids, cols, 'green'), []);
  assert.deepStrictEqual(F.visible(ids, cols, 'none'), ['page:/a.html']);
  const n = F.counts(ids, cols);
  assert.equal(n.all, 6); assert.equal(n.red, 2); assert.equal(n.none, 1); assert.equal(n.green, 0);
});

test('a newly tagged red page goes to the top of the list', () => {
  const r = F.setColor(ids, cols, 'page:/a.html', 'red');
  assert.equal(F.sorted(r.favorites, r.colors)[0], 'page:/a.html');
  const r2 = F.setColor(ids, cols, 'page:/new.html', 'red');
  assert.equal(F.sorted(r2.favorites, r2.colors)[0], 'page:/new.html');
  const r3 = F.setColor(ids, cols, 'desk:b', '');
  assert.equal(F.colorOf(r3.colors, 'desk:b'), '');
  assert.ok(r3.favorites.includes('desk:b'));
});

test('moving up and down stays inside one colour', () => {
  let f = F.step(ids, cols, 'desk:e', -1);
  assert.deepStrictEqual(F.visible(f, cols, 'red'), ['desk:e', 'page:/c.html']);
  assert.deepStrictEqual(F.step(f, cols, 'desk:e', -1), f, 'already first');
  f = F.step(f, cols, 'desk:e', 1);
  assert.deepStrictEqual(F.visible(f, cols, 'red'), ['page:/c.html', 'desk:e']);
  assert.deepStrictEqual(F.step(ids, cols, 'engine:d', 1), ids, 'only orange one');
});

test('drag and drop moves inside one colour only', () => {
  const f = F.place(ids, cols, 'desk:e', 'page:/c.html', false);
  assert.deepStrictEqual(F.visible(f, cols, 'red'), ['desk:e', 'page:/c.html']);
  assert.deepStrictEqual(F.place(ids, cols, 'desk:e', 'engine:d', false), ids, 'red onto orange does nothing');
});

test('old settings without colours load, and the order and colours are saved', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'jhfav-'));
  fs.writeFileSync(path.join(dir, 'settings.json'), JSON.stringify({ favorites: ['desk:x', 'desk:x', 'page:/y.html', 7] }));
  const s = new Store(dir);
  assert.deepStrictEqual(s.get('favorites'), ['desk:x', 'page:/y.html']);
  assert.deepStrictEqual(s.get('favColors'), {});
  s.setFavoriteColor('page:/y.html', 'red');
  s.setFavoriteColor('page:/z.html', 'red');
  s.moveFavorite('page:/y.html', -1);
  s.setFavoriteFilter('red');
  s.flush();
  const s2 = new Store(dir);
  assert.deepStrictEqual(F.sorted(s2.get('favorites'), s2.get('favColors')), ['page:/y.html', 'page:/z.html', 'desk:x']);
  assert.equal(s2.get('favFilter'), 'red');
  s2.toggleFavorite('page:/y.html');
  assert.ok(!('page:/y.html' in s2.get('favColors')));
  s2.setFavoriteFilter('purple');
  assert.equal(s2.get('favFilter'), '');
  clearTimeout(s2._t); clearTimeout(s._t);
});
