'use strict';
// economic-surprise.html over the first real document of justhodl-surprise-index (ops 7629, Dec 12 2026).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs'), path = require('path'), zlib = require('zlib');
const S = require('../jh-surprise.js');
const D = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/surprise/doc.json.gz'))).toString());
const page = fs.readFileSync(path.join(__dirname, '..', 'economic-surprise.html'), 'utf8');

test('the board puts the United States first and the world second, then the strongest', () => {
  const h = S.boardTable(D);
  const codes = [...h.matchAll(/data-si-country="([A-Z]+)"/g)].map(m => m[1]);
  assert.deepStrictEqual(codes.slice(0, 2), ['US', 'WORLD']);
  const g = D.board.slice(2).map(b => b.growth).filter(v => typeof v === 'number');
  assert.deepStrictEqual(g, g.slice().sort((a, b) => b - a));
  assert.ok(!/>(HU|GE|IL)</.test(h), 'every economy has a full name');
});

test('the main chart draws the line, the bands and the US yield pane, and other economies without it', () => {
  const us = S.lineSvg(D, { country: 'US', width: 1000 });
  assert.match(us, /beating expectations/);
  assert.match(us, /10-year Treasury yield/);
  assert.match(us, />2016</);
  const cn = S.lineSvg(D, { country: 'CN', width: 1000, from: '2024-12-01' });
  assert.doesNotMatch(cn, /10-year Treasury yield/);
  assert.ok(!/NaN|undefined/.test(us + cn));
});

test('tiles, movers, recent releases and the test read in plain words', () => {
  const t = S.tilesHtml(D);
  assert.match(t, /United States, growth surprise/);
  assert.match(t, /World, growth surprise/);
  const m = S.moversTable(D, 'us');
  assert.match(m, /Biggest beats/);
  const r = S.recentRows(D, { country: 'ALL', kind: 'all' });
  assert.ok(r.length > 50);
  for (let i = 1; i < r.length; i++) assert.ok(r[i - 1].d >= r[i].d, 'newest day first');
  const usOnly = S.recentRows(D, { country: 'US', kind: 'inflation' });
  assert.ok(usOnly.every(x => x.c === 'US' && x.kind === 'inflation'));
  const tb = S.testBlock(D);
  assert.match(tb, /Pull back to zero/);
  assert.ok(!/NaN|undefined|\[object Object\]/.test(t + m + tb + S.recentTable(D, {}) + S.familyBlock(D)));
});

test('numbers and words', () => {
  assert.strictEqual(S.idx(31.6), '+32');
  assert.strictEqual(S.idx(-4.2), '−4');
  assert.strictEqual(S.bandWord(25), 'beating');
  assert.strictEqual(S.num(1661, 'K'), '1,661 K');
  assert.strictEqual(S.num(4.3, '%'), '4.3%');
});

test('the page loads its script and carries no stray value', () => {
  assert.match(page, /<script src="\/jh-surprise\.js\?v=\d+[a-z]?"><\/script>/);
  assert.match(page, /<meta name="jh-primary-engine" content="justhodl-surprise-index">/);
  assert.ok(!/\[object Object\]|undefined%/.test(page));
});
