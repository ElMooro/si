'use strict';
// world-indices.html renders justhodl-world-indices's document: global breadth by group, its history, every market.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const W = require('../jh-world-indices.js');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/world-indices/doc.json'), 'utf8'));
const HD = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/world-indices/history.json'), 'utf8'));

test('breadth board shows every group and every market combined last', () => {
  const h = W.breadthBoard(D);
  for (const name of ['Developed', 'Emerging', 'Frontier', 'Hong Kong', 'South Korea', 'Japan', 'Every market combined']) assert.ok(h.includes(name), name);
  assert.ok(h.lastIndexOf('Every market combined') > h.lastIndexOf('Japan'));
  assert.ok(h.includes('wi-stack'));
  assert.ok(/not enough markets|no reading/.test(h) || D.groups.every(g => g.now));
});

test('stack bar widths add up to 100 and name each state', () => {
  const h = W.stackBar({ DUMPING: 2, FALLING: 1, MIXED: 0, RISING: 1, BOOMING: 0 }, 4);
  const widths = [...h.matchAll(/width:([\d.]+)%/g)].map(m => +m[1]);
  assert.equal(Math.round(widths.reduce((a, b) => a + b, 0)), 100);
  assert.ok(h.includes('2 dumping') && h.includes('1 rising'));
});

test('labels follow the bands', () => {
  assert.equal(W.labelOf(60), 'Broad boom');
  assert.equal(W.labelOf(20), 'Leaning up');
  assert.equal(W.labelOf(0), 'Mixed');
  assert.equal(W.labelOf(-20), 'Leaning down');
  assert.equal(W.labelOf(-40), 'Broad dump');
  assert.equal(W.labelOf(null), null);
});

test('history chart draws three panes with year change bars', () => {
  const s = W.histSvg(D, 'world', { width: 900 });
  assert.ok(s.startsWith('<svg'));
  assert.ok(s.includes('change from a year before'));
  assert.ok(s.includes('broad dump') && s.includes('broad boom'));
  assert.ok((s.match(/<rect /g) || []).length > 30);
  assert.ok(!/NaN|undefined/.test(s));
  const tip = W.tipAt(D, 'world', '0000', 1);
  assert.ok(tip.includes('net') && tip.includes('above 200-day'));
});

test('market table puts the United States first', () => {
  const t = W.marketsTable(D, 'all');
  const first = t.indexOf('data-wi-mkt=');
  assert.ok(t.slice(first, first + 80).includes('^GSPC'));
  assert.ok(!/NaN|undefined/.test(t));
  const em = W.marketsTable(D, 'EM');
  assert.ok(!em.includes('^GSPC'));
});

test('single-market chart and the rest render without gaps', () => {
  assert.ok(W.marketSvg(HD, '^HSI', { width: 800 }).startsWith('<svg'));
  assert.ok(W.marketSvg(HD, 'NOPE').includes('No weekly history'));
  for (const f of ['tilesHtml', 'singlesTable', 'moversHtml', 'stateLists', 'testBlock', 'sourcesHtml']) {
    const h = W[f](D);
    assert.ok(h.length > 40, f);
    assert.ok(!/NaN|undefined/.test(h), f);
  }
  assert.ok(W.singlesTable(D).includes('Hong Kong'));
  assert.ok(W.testBlock(D).includes('S&amp;P 500'));
});

test('page loads the module and has every section', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'world-indices.html'), 'utf8');
  assert.ok(html.includes('/jh-world-indices.js'));
  for (const id of ['wi-board', 'wi-tiles', 'wi-chart', 'wi-markets', 'wi-singles', 'wi-states', 'wi-movers', 'wi-test', 'wi-sources']) assert.ok(html.includes('id="' + id + '"'), id);
});
