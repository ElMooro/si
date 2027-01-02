'use strict';
// crisis-score.html renders justhodl-crisis-scorecard's documents: the score, the six areas (red flashing from WATCH
// up, Khalid 2026-12-13), the score since 2001, the record and every reading tested.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const C = require('../jh-crisis-score.js');
const fx = (n) => JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/crisis-score', n), 'utf8'));
const D = fx('score.json'), H = fx('history.json'), SC = fx('scorecard.json');

test('bands come from the document and every band from WATCH up flashes red, faster as it climbs', () => {
  const B = C.bandsOf(D);
  assert.equal(C.band(59.9, B), 'CALM');
  assert.equal(C.band(60, B), 'WATCH');
  assert.equal(C.band(75, B), 'ELEVATED');
  assert.equal(C.band(85, B), 'STRESSED');
  assert.equal(C.band(95, B), 'CRISIS');
  assert.equal(C.flashClass('CALM'), 'cr-calm');
  assert.equal(C.flashClass('WATCH'), 'cr-flash cr-f1');
  assert.equal(C.flashClass('ELEVATED'), 'cr-flash cr-f2');
  assert.equal(C.flashClass('STRESSED'), 'cr-flash cr-f3');
  assert.equal(C.flashClass('CRISIS'), 'cr-flash cr-f4');
});

test('the six areas: most stressed first, each at WATCH or above flashing red, calm ones not', () => {
  const A = C.areas(D);
  assert.equal(A.length, 6);
  for (let i = 1; i < A.length; i++) assert.ok(A[i - 1].pct >= A[i].pct);
  const h = C.areasHtml(D, H);
  assert.equal((h.match(/class="cr-area /g) || []).length, 6);
  const flashing = A.filter(a => a.pct >= 60).length;
  assert.equal((h.match(/class="cr-area cr-flash/g) || []).length, flashing);
  assert.equal((h.match(/class="cr-area cr-calm/g) || []).length, 6 - flashing);
  assert.ok(h.includes("In today's score"));
  assert.ok(!/NaN|undefined/.test(h));
});

test('the page reproduces the engine\'s ten-year percentile for every area', () => {
  for (const a of C.areas(D)) {
    const s = C.areaSeries(H, a.reading);
    assert.ok(Math.abs(s[s.length - 1][1] - a.pct) < 0.01, a.reading);
  }
  assert.deepEqual(C.rollingPct([1, 2, 3], 520, 2), [null, 100, 100]);
});

test('the header flashes when the score is at WATCH or above and counts the stressed areas', () => {
  const h = C.statusHtml(D);
  assert.ok(h.includes('cr-head cr-flash'));
  assert.ok(/\d of 6<\/b> areas at WATCH or above/.test(h));
  assert.ok(C.statusHtml({ ...D, score: 40 }).includes('cr-head cr-calm'));
  assert.ok(C.statusHtml(null).includes('not readable'));
});

test('the score since 2001: level with bands, alarm and episodes, and the change from a year before', () => {
  const s = C.scoreSeries(H);
  const lvl = C.chartSvg(s, D, { episodes: SC.episodes, alarm: D.alarm_at });
  assert.ok(lvl.startsWith('<svg') && lvl.includes('STRESSED 85') && lvl.includes('Lehman'));
  const yr = C.chartSvg(s, D, { mode: 'year', from: '2016-12-01' });
  assert.ok(yr.startsWith('<svg') && !/NaN/.test(yr));
  assert.ok(C.chartSvg(s, D, { from: '2031-01-01' }).includes('Not enough'));
  assert.ok(C.tipAt(s, D, '2008-10-03', 'level').includes('score'));
});

test('the record lists every scored episode with the held-out result, and every reading tested best first', () => {
  const r = C.recordTable(D, SC);
  assert.equal((r.match(/<tr><td class="l">/g) || []).length, SC.episodes.length);
  assert.ok(r.includes('(chosen)'));
  const rows = C.engineRows(SC);
  assert.equal(rows.length, SC.engines.length + SC.benchmarks.length);
  assert.equal(rows[0].e.verdict, 'leads');
  assert.ok(!/NaN|undefined/.test(C.engineTable(SC, D)));
});

test('the page loads the module, mounts it, names its engine and carries the red flash', () => {
  const page = fs.readFileSync(path.join(__dirname, '..', 'crisis-score.html'), 'utf8');
  assert.ok(page.includes('/jh-crisis-score.js?v='));
  assert.ok(page.includes('JHCrisisScore.mount'));
  assert.ok(page.includes('content="justhodl-crisis-scorecard"'));
  assert.ok(page.includes('@keyframes cr-pulse') && page.includes('.cr-f4'));
  for (const id of ['cr-status', 'cr-areas', 'cr-chart', 'cr-record', 'cr-engines', 'cr-sources']) assert.ok(page.includes('id="' + id + '"'), id);
});
