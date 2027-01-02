'use strict';
// The brain check page (brain-check.html + jh-brain-check.js) against justhodl-brain-check's own reading:
// tests/fixtures/brain-check/doc.json.gz is the engine's document built from real monthly data on 2026-12-12
// (34 free series, 36 rules from the brain notes; no note text). Khalid's rule: the S&P 500 first, leaders on top.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const B = require(path.join(R, 'jh-brain-check.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'brain-check', 'doc.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'brain-check.html'), 'utf8');

test('the page loads its module, mounts it, and has every section it fills', () => {
  const b = PAGE.indexOf('/jh-brain-check.js'), c = PAGE.indexOf('JHBrainCheck.mount(window)');
  assert.ok(b > 0 && c > b);
  for (const id of ['bc-status', 'bc-tiles', 'bc-firing', 'bc-themes', 'bc-board', 'bc-detail', 'bc-intake', 'bc-method', 'bc-sources']) {
    assert.ok(PAGE.includes('id="' + id + '"'), id);
  }
  assert.ok(PAGE.includes('<meta name="jh-primary-engine" content="justhodl-brain-check">'));
  assert.ok(PAGE.includes('data-jh-own-order'), 'its tables keep their own S&P-first order');
});

test('the board puts the S&P 500 row on top and ideas that held up first', () => {
  const html = B.board(DOC, 'all');
  const rows = html.split('<tr').slice(2);
  assert.match(rows[0], /S&amp;P 500/);
  assert.match(rows[1], /Held up/);
  assert.equal((html.match(/data-bc-open=/g) || []).length, DOC.rules.length);
  assert.ok(!/NaN|undefined/.test(html));
});

test('a chart starts in 1996 and draws the S&P 500 year change under the measure', () => {
  const r = DOC.rules.find(x => x.key === 'credit_first');
  const svg = B.chart(DOC, r, '1996-01');
  assert.match(svg, /<svg/);
  assert.match(svg, />2000</);
  assert.ok(r.chart[0][0] <= '1997-12');
  assert.match(svg, /S&amp;P 500, change from a year earlier/);
  assert.ok(!/NaN/.test(svg));
});

test('claims read as plain words', () => {
  const t = DOC.rules.map(B.claimText);
  assert.ok(t.includes('deeper falls in the S&P 500 within 12 months'));
  assert.ok(t.includes('a recession starting within 12 months, more often'));
  assert.ok(t.every(x => !/undefined/.test(x)));
});
