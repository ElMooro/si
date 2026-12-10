'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { search, scoreItem } = require('../src/shared/search');

const items = [
  { kind: 'desk', title: 'Fed Plumbing', subtitle: 'Reserves, RRP, TGA', keywords: 'plumbing desk chart' },
  { kind: 'page', title: 'Plumbing history', subtitle: '/plumbing-history.html' },
  { kind: 'engine', title: 'repo-monitor', keywords: 'justhodl repo monitor' },
  { kind: 'desk', title: 'Repo & Funding', keywords: 'repo desk' },
  { kind: 'page', title: 'Credit Before Equity', subtitle: '/cbe.html' },
  { kind: 'action', title: 'Refresh the menu', keywords: 'reload index' },
];

test('desks rank above pages for the same word', () => {
  const r = search(items, 'plumbing');
  assert.equal(r[0].title, 'Fed Plumbing');
  assert.equal(r[1].title, 'Plumbing history');
});

test('every word has to match', () => {
  assert.equal(search(items, 'repo funding').length, 1);
  assert.equal(scoreItem(items[0], 'plumbing zzz'), 0);
});

test('initials and keywords match', () => {
  assert.equal(search(items, 'cbe')[0].title, 'Credit Before Equity');
  assert.equal(search(items, 'reload')[0].title, 'Refresh the menu');
});

test('empty query returns everything, limit applies', () => {
  assert.equal(search(items, '').length, items.length);
  assert.equal(search(items, '', 2).length, 2);
});
