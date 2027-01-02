'use strict';
// return-outlook.html renders justhodl-return-outlook's document: the S&P 500 over 1 month, 6 months and 1 year.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const R = require('../jh-return-outlook.js');
const D = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/return-outlook/doc.json'), 'utf8'));
const HD = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/return-outlook/history.json'), 'utf8'));

test('three outlook tiles, each with its verdict, chance of a gain and range', () => {
  const h = R.tilesHtml(D);
  for (const k of ['next 1 month', 'next 6 months', 'next 1 year']) assert.ok(h.includes(k), k);
  assert.equal((h.match(/class="ro-range"/g) || []).length, 3);
  assert.ok(/Better than usual|Worse than usual|About usual/.test(h));
  assert.ok(h.includes('Chance of a gain'));
  assert.ok(!/NaN|undefined/.test(h));
});

test('range bar marks the outlook, the usual result and zero inside the range', () => {
  const s = R.rangeBar({ expected: 5, usual: 8, range_low: -15, range_high: 25 });
  assert.equal((s.match(/<line/g) || []).length, 3);
  assert.ok(s.includes('−15%') && s.includes('+25%'));
  assert.equal(R.rangeBar({}), '');
});

test('the readings table lists all ten, the hardest push first', () => {
  const h = R.factorTable(D);
  assert.equal((h.match(/data-ro-factor=/g) || []).length, 10);
  const keys = [...h.matchAll(/data-ro-factor="([a-z0-9_]+)"/g)].map(m => m[1]);
  const push = k => Math.abs(D.factors.find(f => f.key === k).push_12m || 0);
  for (let i = 1; i < keys.length; i++) assert.ok(push(keys[i - 1]) >= push(keys[i]));
  assert.ok(!/NaN|undefined/.test(h));
});

test('a reading draws since its first month with the thirds marked', () => {
  const f = D.factors[0];
  const s = R.factorSvg(f);
  assert.ok(s.startsWith('<svg') && s.includes('stroke-dasharray'));
  assert.equal(R.factorSvg({ series: [] }).includes('No history'), true);
});

test('calls chart: S&P 500, calls against what happened, year change; horizons and spans', () => {
  for (const hz of ['12m', '6m', '1m']) {
    const s = R.callsSvg(HD, { horizon: hz, from: '2010-01' });
    assert.ok(s.startsWith('<svg'), hz);
    assert.ok(s.includes('change from a year before'));
    assert.ok(s.includes('ro-yr'));
    assert.ok(!/NaN/.test(s));
  }
  assert.ok(R.callsSvg(HD, { from: '2030-01' }).includes('Not enough'));
  const tip = R.tipFor(HD, '12m', HD.calls[0][0]);
  assert.ok(tip.includes('outlook') && tip.includes('what happened'));
});

test('the record table has every horizon and era, and the look-alike months average', () => {
  const t = R.recordTable(D);
  for (const k of ['1 month', '6 months', '1 year', 'every year', '1996 to 2009']) assert.ok(t.includes(k), k);
  const a = R.analogTable(D);
  assert.ok(a.includes('Average'));
  assert.ok((a.match(/<tr>/g) || []).length >= 10);
});

test('status and sources read plainly', () => {
  assert.ok(R.statusHtml(D).includes(D.head.headline));
  const s = R.sourcesHtml(D);
  assert.ok(s.includes('FRED') && s.includes('not advice'));
});

test('the page loads the module, mounts it and names its engine', () => {
  const page = fs.readFileSync(path.join(__dirname, '..', 'return-outlook.html'), 'utf8');
  assert.ok(page.includes('/jh-return-outlook.js?v='));
  assert.ok(page.includes('JHReturnOutlook.mount'));
  assert.ok(page.includes('content="justhodl-return-outlook"'));
  for (const id of ['ro-status', 'ro-tiles', 'ro-factors', 'ro-calls', 'ro-record', 'ro-analogs', 'ro-sources']) assert.ok(page.includes('id="' + id + '"'), id);
});
