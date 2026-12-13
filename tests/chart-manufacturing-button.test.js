'use strict';
// Khalid, 2026-12-12: "I was thinking manufacturing and capacity utilization and industrial output should have their own engine ...".
// The chart bar gains a Manufacturing button right after Unemployment; it opens manufacturing.html in the chart's workspace, and the
// desktop menu lists it under Global macro (Treasury buyers sits under Rates, credit & plumbing). The byte ledger
// (tests/fixtures/chart-manufacturing/pairs.json) takes this layer off first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const ENGINE = read('jh-chart-engine.js'), RAIL = read('jh-chart-tvrail.js'), HTML = read('chart.html');
const LAYER = require('./fixtures/chart-manufacturing/pairs.json');

test('the chart bar has a Manufacturing button right after Unemployment, once, and it opens the manufacturing page', () => {
  const ids = [...ENGINE.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);
  assert.equal(ids.filter((x) => x === 'btn-mfg').length, 1);
  assert.equal(ids.indexOf('btn-mfg'), ids.indexOf('btn-unemp') + 1);
  assert.equal(ENGINE.split('window.jhOpenWorkspace("manufacturing")').length, 2);
  assert.equal(RAIL.split('"/manufacturing.html"],\n').length, 2);
  assert.ok(fs.existsSync(path.join(R, 'manufacturing.html')));
  const reg = read('desktop/registry.json');
  assert.equal(reg.split('"desk:manufacturing|Manufacturing"').length, 2, 'the desktop menu opens it as a chart desk');
  assert.equal(reg.split('"page:/treasury-buyers.html|Treasury buyers"').length, 2, 'the desktop menu opens Treasury buyers as a page');
  assert.ok(fs.existsSync(path.join(R, 'treasury-buyers.html')));
});

test('a browser holding the old engine or rail fetches the new one, and &ldr stays last', () => {
  const tags = HTML.match(/<script src="\/jh-chart-(?:engine|tvrail)\.js\?[^"]+"><\/script>/g);
  assert.equal(tags.length, 2);
  for (const t of tags) assert.ok(t.includes('&unemp=20261212&mfg=20261212&') && t.endsWith('&ldr=20261105"></script>'), t.slice(0, 60));
});

test('the ledger takes this layer off first: what stood before is the chart as the Unemployment button left it, byte for byte', () => {
  const U = require('./fixtures/chart-unemployment/pairs.json');
  for (const [f, now] of [['jh-chart-engine.js', ENGINE], ['jh-chart-tvrail.js', RAIL], ['chart.html', HTML]]) {
    const raw = ledger.peelReversalTools(now, f); // the trend reversal layer (2026-12-13) sits on top of this one
    assert.equal(sha(raw), LAYER[f].after, f);
    const before = ledger.peelManufacturing(raw, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.ok(!before.includes('btn-mfg') && !before.includes('"manufacturing"') && !before.includes('&mfg='), f);
    assert.equal(ledger.peelManufacturing(before, f), before, f);
    assert.equal(LAYER[f].before, U[f].after, f + ' sits on the layer below');
  }
});
