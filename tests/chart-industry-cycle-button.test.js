'use strict';
// Khalid, 2026-12-12: "build an engine for Strong ve weak industries based on pending orders, manufacturing employment in that sector,
// trade statistic for that industry, firing, and what capacity is each industry runnjng at". The chart bar gains an Industries button
// right after Korea chips; it opens industry-cycle.html in the chart's workspace, and the desktop menu lists it as a chart desk. The byte
// ledger (tests/fixtures/chart-industry-cycle/pairs.json) takes this layer off first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
// Read through the newer layer (2026-12-12 Unemployment button): this file pins the chart as the Industries button left it.
const U = (f) => ledger.peelUnemployment(read(f), f);
const ENGINE = U('jh-chart-engine.js'), RAIL = U('jh-chart-tvrail.js'), HTML = U('chart.html');
const LAYER = require('./fixtures/chart-industry-cycle/pairs.json');

test('the chart bar has an Industries button right after Korea chips, once, and it opens the industries page', () => {
  const ids = [...ENGINE.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);
  assert.equal(ids.filter((x) => x === 'btn-indc').length, 1);
  assert.equal(ids.indexOf('btn-indc'), ids.indexOf('btn-kor') + 1);
  assert.equal(ENGINE.split('window.jhOpenWorkspace("industrycycle")').length, 2);
  assert.equal(RAIL.split('"/industry-cycle.html"],\n').length, 2);
  assert.ok(fs.existsSync(path.join(R, 'industry-cycle.html')));
  const reg = read('desktop/registry.json');
  assert.equal(reg.split('"desk:industrycycle"').length, 2, 'the desktop menu opens it as a chart desk');
});

test('a browser holding the old engine or rail fetches the new one, and &ldr stays last', () => {
  const tags = HTML.match(/<script src="\/jh-chart-(?:engine|tvrail)\.js\?[^"]+"><\/script>/g);
  assert.equal(tags.length, 2);
  for (const t of tags) assert.ok(t.includes('&kor=20261211&indc=20261212&') && t.endsWith('&ldr=20261105"></script>'), t.slice(0, 60));
});

test('the ledger takes this layer off first: what stood before is the chart as the compare change left it, byte for byte', () => {
  const K = require('./fixtures/chart-korea/pairs.json'), C = require('./fixtures/chart-compare-change/pairs.json');
  for (const [f, raw] of [['jh-chart-engine.js', ENGINE], ['jh-chart-tvrail.js', RAIL], ['chart.html', HTML]]) {
    assert.equal(sha(raw), LAYER[f].after, f);
    const before = ledger.peelIndustryCycle(raw, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.ok(!before.includes('btn-indc') && !before.includes('industrycycle') && !before.includes('&indc='), f);
    assert.equal(ledger.peelIndustryCycle(before, f), before, f);
    assert.equal(LAYER[f].before, (C[f] || K[f]).after, f + ' sits on the layer below');
  }
});
