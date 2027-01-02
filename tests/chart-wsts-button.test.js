'use strict';
// Khalid, 2026-12-11: "Go ahead and implement the wsts now that we received a reply and check if it works".
// The chart bar gains a World chips button right after Taiwan sales; it opens wsts-chip-sales.html (WSTS's public monthly
// worldwide chip sales, credited and linked to WSTS) in the chart's workspace. The byte ledger
// (tests/fixtures/chart-wsts/pairs.json) takes this layer off first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
// Read through the newer layer (2026-12-11 Korea chips): this file pins the chart as the World chips button left it.
const ENGINE = ledger.peelKorea(read('jh-chart-engine.js'), 'jh-chart-engine.js'), RAIL = ledger.peelKorea(read('jh-chart-tvrail.js'), 'jh-chart-tvrail.js'), HTML = ledger.peelKorea(read('chart.html'), 'chart.html');
const LAYER = require('./fixtures/chart-wsts/pairs.json');

test('the chart bar has a World chips button right after Taiwan sales, once, and it opens the WSTS page', () => {
  const ids = [...ENGINE.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);
  assert.equal(ids.filter((x) => x === 'btn-wsts').length, 1);
  assert.equal(ids.indexOf('btn-wsts'), ids.indexOf('btn-twn') + 1);
  assert.equal(ENGINE.split('window.jhOpenWorkspace("wstschips")').length, 2);
  assert.ok(/id=btn-wsts title='[^']*\(source: WSTS\)'/.test(ENGINE), 'the button names WSTS as the source');
  assert.equal(RAIL.split('      wstschips: ["World chip sales · worldwide semiconductor sales by region and the chip cycle (source: WSTS)", "/wsts-chip-sales.html"],\n').length, 2);
  assert.ok(fs.existsSync(path.join(R, 'wsts-chip-sales.html')));
});

test('a browser holding the old engine or rail fetches the new one, and &ldr stays last', () => {
  const tags = HTML.match(/<script src="\/jh-chart-(?:engine|tvrail)\.js\?[^"]+"><\/script>/g);
  assert.equal(tags.length, 2);
  for (const t of tags) assert.ok(t.includes('&wsts=20261211&') && t.endsWith('&ldr=20261105"></script>'), t.slice(0, 60));
});

test('the ledger takes this layer off first: what stood before is the chart as the smart money button left it, byte for byte', () => {
  for (const [f, raw] of [['jh-chart-engine.js', ENGINE], ['jh-chart-tvrail.js', RAIL], ['chart.html', HTML]]) {
    assert.equal(sha(raw), LAYER[f].after, f);
    const before = ledger.peelWsts(raw, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.ok(!before.includes('wsts'), f);
    assert.equal(ledger.peelWsts(before, f), before, f);
  }
  const SM = require('./fixtures/chart-smart-money/pairs.json');
  for (const f of ['jh-chart-engine.js', 'jh-chart-tvrail.js', 'chart.html']) assert.equal(LAYER[f].before, SM[f].after, f + ' sits on the smart money layer');
});
