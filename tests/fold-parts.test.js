'use strict';
// jh-fold.js: the buttons on a page that open what its folded pages held.
const test = require('node:test'), assert = require('node:assert/strict'), F = require('../jh-fold.js'), E = require('../jh-engine-view.js'), J = require('../jh-engine-data.js');

test('a part is asked for in the address and other settings of the address stay', () => {
  assert.equal(F.wanted('?part=vix-curve', ''), 'vix-curve');
  assert.equal(F.wanted('?t=NVDA&part=dix', ''), 'dix');
  assert.equal(F.wanted('', '#part=dix'), 'dix');
  assert.equal(F.wanted('?apart=dix', ''), '');
  assert.equal(F.wanted('?part=<x>', ''), '');
  assert.equal(F.searchWith('?t=NVDA&part=a', 'b'), '?t=NVDA&part=b');
  assert.equal(F.searchWith('?part=a', ''), '');
  assert.equal(F.searchWith('', 'a'), '?part=a');
});

test('documents carry their engine and the kits it opens are there', () => {
  assert.deepEqual(F.docsOf({ docs: [['data/x.json', 'justhodl-x'], ['data/y.json']] }), [{ key: 'data/x.json', engine: 'justhodl-x', name: '' }, { key: 'data/y.json', engine: '', name: '' }]);
  assert.equal(typeof E.show, 'function'); assert.equal(typeof E.place, 'function'); assert.equal(typeof J.mount, 'function');
});
