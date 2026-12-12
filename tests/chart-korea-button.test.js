'use strict';
// Khalid, 2026-12-11: "Global business cycle and taiwan chip sales and korea chip sales should have charts too just like world chip sales".
// The chart bar gains a Korea chips button right after World chips; it opens korea-trade.html (the trade ministry's monthly exports,
// credited under every chart) in the chart's workspace. The byte ledger (tests/fixtures/chart-korea/pairs.json) takes this layer off first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
// Read through the newer layers (2026-12-11 compare symbols in the change views, 2026-12-12 Industries button): this file pins the chart as the Korea button left it.
const ENGINE = ledger.peelCompareChange(read('jh-chart-engine.js'), 'jh-chart-engine.js'), RAIL = ledger.peelCompareChange(read('jh-chart-tvrail.js'), 'jh-chart-tvrail.js'), HTML = ledger.peelCompareChange(read('chart.html'), 'chart.html');
const LAYER = require('./fixtures/chart-korea/pairs.json');

test('the chart bar has a Korea chips button right after World chips, once, and it opens the Korea page', () => {
  const ids = [...ENGINE.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);
  assert.equal(ids.filter((x) => x === 'btn-kor').length, 1);
  assert.equal(ids.indexOf('btn-kor'), ids.indexOf('btn-wsts') + 1);
  assert.equal(ENGINE.split('window.jhOpenWorkspace("koreatrade")').length, 2);
  assert.equal(RAIL.split('"/korea-trade.html"],\n').length, 2);
  assert.ok(fs.existsSync(path.join(R, 'korea-trade.html')));
  const reg = read('desktop/registry.json');
  assert.equal(reg.split('"desk:koreatrade"').length, 2, 'the desktop menu opens it as a chart desk');
  assert.ok(!reg.includes('page:/korea-trade.html'), 'and lists it once');
});

test('a browser holding the old engine or rail fetches the new one, and &ldr stays last', () => {
  const tags = HTML.match(/<script src="\/jh-chart-(?:engine|tvrail)\.js\?[^"]+"><\/script>/g);
  assert.equal(tags.length, 2);
  for (const t of tags) assert.ok(t.includes('&wsts=20261211&kor=20261211&') && t.endsWith('&ldr=20261105"></script>'), t.slice(0, 60));
});

test('the ledger takes this layer off first: what stood before is the chart as the World chips button left it, byte for byte', () => {
  const W = require('./fixtures/chart-wsts/pairs.json');
  for (const [f, raw] of [['jh-chart-engine.js', ENGINE], ['jh-chart-tvrail.js', RAIL], ['chart.html', HTML]]) {
    assert.equal(sha(raw), LAYER[f].after, f);
    const before = ledger.peelKorea(raw, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.ok(!before.includes('btn-kor') && !before.includes('koreatrade') && !before.includes('&kor='), f);
    assert.equal(ledger.peelKorea(before, f), before, f);
    assert.equal(LAYER[f].before, W[f].after, f + ' sits on the WSTS layer');
  }
});
