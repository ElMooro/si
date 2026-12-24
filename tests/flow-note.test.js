'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const N = require('../jh-flow-note.js');
const read = (p) => fs.readFileSync(path.join(__dirname, '..', p), 'utf8');
const doc = JSON.parse(read('tests/fixtures/flow-dates/doc.json'));

test('one line with the reading, the action and the next expiry', () => {
  const h = N.html(doc, doc.as_of);
  assert.match(h, /Year-end, Dec 31/);
  assert.match(h, /Next options expiry: Jan 15/);
  assert.match(h, /href='\/flow-dates\.html'/);
  assert.doesNotMatch(h, /undefined|NaN|\u2014/);
});

test('after the date only the next expiry stays, and no document shows nothing', () => {
  assert.doesNotMatch(N.html(doc, '2027-01-04'), /Year-end/);
  assert.equal(N.html(null, '2027-01-04'), '');
});

test('the picks, checklist, risk, gamma and fund-flow pages carry it', () => {
  for (const p of ['best-trades', 'buy-check', 'risk-reward', 'dealer-gamma', 'systematic-flows']) assert.match(read(p + '.html'), /data-flow-note[^]*jh-flow-note\.js/, p);
});
