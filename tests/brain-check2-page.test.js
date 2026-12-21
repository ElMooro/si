'use strict';
// Round 2 of the brain check page (jh-brain-check2.js) against justhodl-brain-check 2.0.0's own reading:
// tests/fixtures/brain-check/doc2.json.gz was built from real monthly data on 2026-12-21 (139 free series; 36 round-1
// rules + 446 round-2 ideas from the whole brain and the TradingView notes, in our own words; no note text).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const B2 = require(path.join(R, 'jh-brain-check2.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'brain-check', 'doc2.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'brain-check.html'), 'utf8');

test('the page loads round 2 after round 1 and has its sections', () => {
  const a = PAGE.indexOf('/jh-brain-check.js'), b = PAGE.indexOf('/jh-brain-check2.js'), c = PAGE.indexOf('JHBrainCheck2.mount(window)');
  assert.ok(a > 0 && b > a && c > b);
  for (const id of ['bc2-coverage', 'bc2-filters', 'bc2-board', 'bc2-detail', 'bc2-topics-host', 'bc2-wisdom']) assert.ok(PAGE.includes('id="' + id + '"'), id);
});

test('coverage counts what was read, merged, tested and held', () => {
  const html = B2.coverage(DOC);
  assert.match(html, /12,379/);
  assert.match(html, /880/);
  assert.match(html, /446/);
  assert.ok(!/NaN|undefined/.test(html));
  const held = (DOC.counts2.held || 0) + (DOC.counts2.held_thin || 0);
  assert.ok(held >= 1 && held < 100, 'luck checks keep the held list short');
});

test('the board shows held-up ideas first, and every idea under All', () => {
  const good = B2.board(DOC, 'good');
  const rows = good.split('<tr').slice(2);
  assert.ok(rows.length >= 1);
  assert.ok(rows.every(r => /Held/.test(r)));
  const all = B2.board(DOC, 'all');
  assert.equal((all.match(/data-bc2-open=/g) || []).length, DOC.rules2.length);
  assert.ok(!/NaN|undefined/.test(all));
});

test('a held idea passed both luck checks; chance means it failed one', () => {
  for (const r of DOC.rules2) {
    if (r.verdict === 'held') { assert.ok(r.p_shift <= 0.10); assert.ok((r.robust || []).every(x => /held/.test(x.verdict))); }
    if (r.verdict === 'chance') assert.ok(r.p_shift > 0.10 || (r.robust || []).some(x => !/held/.test(x.verdict)) || r.raw_verdict === 'held_thin');
  }
});

test('topics list US stocks first and claims read as plain words', () => {
  const t = B2.topics(DOC);
  assert.ok(t.indexOf('US stocks') > 0);
  const claims = DOC.rules2.map(B2.claim);
  assert.ok(claims.every(x => x && !/undefined/.test(x)));
  assert.ok(claims.includes('deeper falls in S&P 500 within 12 months'));
});

test('no note text: every idea is short own wording and the wisdom lists carry no private placements', () => {
  for (const r of DOC.rules2) assert.ok(r.idea.length < 600);
  assert.ok(!('context' in DOC.wisdom) && !('watchlist_note' in DOC.wisdom) && !('set_aside' in DOC.wisdom));
  const w = B2.wisdom(DOC);
  assert.match(w, /Buy checklist and sell rules/);
  assert.ok(!/NaN|undefined/.test(w));
});
