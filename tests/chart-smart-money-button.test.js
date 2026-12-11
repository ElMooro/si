'use strict';
// Khalid, 2026-12-11: "Audit my system and add anything thats necessary to track smart money. Buying and selling and accumulation."
// The chart bar gains a Smart money button right after Institutional money; it opens smart-money-footprints.html in the chart's
// workspace. The byte ledger (tests/fixtures/chart-smart-money/pairs.json) takes this layer off first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
// Read through the newer layer (2026-12-11 WSTS world chips): this file pins the chart as the smart money button left it.
const ENGINE = ledger.peelWsts(read('jh-chart-engine.js'), 'jh-chart-engine.js'), RAIL = ledger.peelWsts(read('jh-chart-tvrail.js'), 'jh-chart-tvrail.js'), HTML = ledger.peelWsts(read('chart.html'), 'chart.html');
const LAYER = require('./fixtures/chart-smart-money/pairs.json');

test('the chart bar has a Smart money button right after Institutional money, once', () => {
  const ids = [...ENGINE.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);
  assert.equal(ids.filter((x) => x === 'btn-smfp').length, 1);
  assert.equal(ids.indexOf('btn-smfp'), ids.indexOf('btn-instm') + 1);
  assert.equal(ENGINE.split('window.jhOpenWorkspace("smfp")').length, 2);
  assert.equal(RAIL.split('      smfp: ["Smart money footprints · who is buying, selling and accumulating each stock", "/smart-money-footprints.html"],\n').length, 2);
  assert.ok(fs.existsSync(path.join(R, 'smart-money-footprints.html')));
});

test('a browser holding the old engine or rail fetches the new one, and &ldr stays last', () => {
  const tags = HTML.match(/<script src="\/jh-chart-(?:engine|tvrail)\.js\?[^"]+"><\/script>/g);
  assert.equal(tags.length, 2);
  for (const t of tags) assert.ok(t.includes('&smfp=20261211&') && t.endsWith('&ldr=20261105"></script>'), t.slice(0, 60));
});

test('the ledger takes this layer off first: what stood before is the chart as desktop round 2 left it, byte for byte', () => {
  for (const [f, raw] of [['jh-chart-engine.js', ENGINE], ['jh-chart-tvrail.js', RAIL], ['chart.html', HTML]]) {
    assert.equal(sha(raw), LAYER[f].after, f);
    const before = ledger.peelSmartMoney(raw, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.ok(!before.includes('smfp'), f);
    assert.equal(ledger.peelSmartMoney(before, f), before, f);
  }
  assert.equal(sha(ledger.peelDeskEngine(ENGINE, 'jh-chart-engine.js')), 'e1dbfb39b52e95c9fce37ff9121093a305920a26d6632bbe204daab5b4a7c2e9');
  assert.equal(sha(ledger.peelBankTabsRail(RAIL, 'jh-chart-tvrail.js')), 'b592ba9a92d47efa8b7fe980e73d04c098b3217fa98444898e1175878a52f811');
});

test('the page reads only the footprints engine\'s files and computes no score of its own', () => {
  const page = read('smart-money-footprints.html'), js = read('jh-smart-money-footprints.js');
  assert.ok(page.includes('/jh-smart-money-footprints.js?v='));
  for (const k of ['data/smart-money-footprints.json', 'data/smart-money-footprints/stocks.json', 'data/smart-money-footprints/history.json', 'data/smart-money-footprints/t/'])
    assert.ok(js.includes(k), k);
  assert.ok(!/anthropic|openai|bedrock/i.test(js));
  assert.ok(!/Math\.random/.test(js), 'no made-up numbers');
});
