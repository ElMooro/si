'use strict';
// Khalid, 2026-12-12: "I want you to create an unemployment engine that tracks unemployment worldwide and put them on a map and also track
// unemployment by state and display it ...". The chart bar gains an Unemployment button right after Industries; it opens unemployment.html
// in the chart's workspace, and the desktop menu lists it under Global macro. The byte ledger
// (tests/fixtures/chart-unemployment/pairs.json) takes this layer off first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
// Read through the newer layer (2026-12-12 Manufacturing button): this file pins the chart as the Unemployment button left it.
const M = (f) => ledger.peelManufacturing(read(f), f);
const ENGINE = M('jh-chart-engine.js'), RAIL = M('jh-chart-tvrail.js'), HTML = M('chart.html');
const LAYER = require('./fixtures/chart-unemployment/pairs.json');

test('the chart bar has an Unemployment button right after Industries, once, and it opens the unemployment page', () => {
  const ids = [...ENGINE.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);
  assert.equal(ids.filter((x) => x === 'btn-unemp').length, 1);
  assert.equal(ids.indexOf('btn-unemp'), ids.indexOf('btn-indc') + 1);
  assert.equal(ENGINE.split('window.jhOpenWorkspace("unemployment")').length, 2);
  assert.equal(RAIL.split('"/unemployment.html"],\n').length, 2);
  assert.ok(fs.existsSync(path.join(R, 'unemployment.html')));
  const reg = read('desktop/registry.json');
  assert.equal(reg.split('"desk:unemployment|Unemployment worldwide"').length, 2, 'the desktop menu opens it as a chart desk');
});

test('a browser holding the old engine or rail fetches the new one, and &ldr stays last', () => {
  const tags = HTML.match(/<script src="\/jh-chart-(?:engine|tvrail)\.js\?[^"]+"><\/script>/g);
  assert.equal(tags.length, 2);
  for (const t of tags) assert.ok(t.includes('&indc=20261212&unemp=20261212&') && t.endsWith('&ldr=20261105"></script>'), t.slice(0, 60));
});

test('the ledger takes this layer off first: what stood before is the chart as the Industries button left it, byte for byte', () => {
  const I = require('./fixtures/chart-industry-cycle/pairs.json');
  for (const [f, raw] of [['jh-chart-engine.js', ENGINE], ['jh-chart-tvrail.js', RAIL], ['chart.html', HTML]]) {
    assert.equal(sha(raw), LAYER[f].after, f);
    const before = ledger.peelUnemployment(raw, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.ok(!before.includes('btn-unemp') && !before.includes('"unemployment"') && !before.includes('&unemp='), f);
    assert.equal(ledger.peelUnemployment(before, f), before, f);
    assert.equal(LAYER[f].before, I[f].after, f + ' sits on the layer below');
  }
});
