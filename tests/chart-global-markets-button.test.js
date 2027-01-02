'use strict';
// Khalid, 2026-11-28: "build an engine that track different global stock market performances and their bonds also ... display a
// global map visual ... call it global markets". He wants every desk reachable from the chart: one button, right after COT (the
// other whole-world reads stand there: Heat, Risk Map, COT), opening the desk in the chart's workspace. Nothing renamed, moved or removed.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
// The ten world-map desks came after Global markets the same evening (2026-11-29): that layer is taken off first, and this file reads
// the chart as Global markets left it. tests/chart-world-desk-buttons.test.js holds the layer above.
const ENGINE = ledger.peelWorldDesksEngine(read('jh-chart-engine.js'), 'jh-chart-engine.js'), RAIL = ledger.peelWorldDesksRail(read('jh-chart-tvrail.js'), 'jh-chart-tvrail.js'),
  HTML = ledger.peelWorldDesksHtml(read('chart.html'), 'chart.html');
const idsOf = (src) => [...src.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);

test('the chart bar has a Global markets button right after COT, once, and every other button is where it was', () => {
  const ids = idsOf(ENGINE);
  assert.equal(new Set(ids).size, ids.length);
  assert.equal(ids.length, 48);
  const at = ids.indexOf('btn-cot');
  assert.deepEqual(ids.slice(at - 1, at + 3), ['btn-rmap', 'btn-cot', 'btn-gm', 'btn-auc']);
  const m = /<button class='wsico wsdesk' id=btn-gm title='([^']+)'><span class=g>([^<]+)<\/span><span class=l>([^<]+)<\/span><\/button>/.exec(ENGINE);
  assert.ok(m);
  assert.equal(m[3], 'Global markets');                                 // "call it global markets"
  assert.ok(m[1].startsWith('Global markets · '), 'the name first, what it shows beside it');
  assert.equal(ENGINE.split('id=btn-gm ').length, 2);
  const before = idsOf(ledger.peelGlobalMarketsEngine(ENGINE, 'jh-chart-engine.js'));
  assert.equal(before.length, 47);
  assert.deepEqual(ids.filter((x) => x !== 'btn-gm'), before);
  assert.equal(ids.indexOf('btn-ldr'), ids.indexOf('btn-13f') + 1);     // 13F and Leaders are still neighbours (2026-11-04)
});

test('the button opens the desk in the chart\'s workspace, and the page it names exists', () => {
  const click = 'var bgm=document.getElementById("btn-gm"); if(bgm) bgm.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("globalmkts"); };';
  assert.equal(ENGINE.split(click).length, 2);
  const entry = '      globalmkts: ["Global markets · stocks, bonds, sovereign CDS and CISS by country", "/global-markets.html"],\n';
  assert.equal(RAIL.split(entry).length, 2);
  assert.equal(RAIL.split('      cot: ["COT extremes", "/cot-extremes.html"],\n' + entry).length, 2, 'beside the COT entry, which is as it was');
  assert.equal(RAIL.split('globalmkts:').length, 2);
  assert.ok(fs.existsSync(path.join(R, 'global-markets.html')) && read('global-markets.html').includes('id="gm-host"'));
  for (const file of ['jh-chart-tvrail.js', 'jh-chart-engine.js']) {
    const tag = new RegExp('<script src="/' + file.replace(/[.]/g, '\\.') + '\\?[^"]*&cot=20261128b&gm=20261129&[^"]*&ldr=20261105"></script>');
    assert.match(HTML, tag, file + ' is re-fetched, and &ldr stays last');
  }
});

test('the ledger takes this layer off first: what stood before it is the chart as the COT button\'s name left it, byte for byte', () => {
  const e0 = ledger.peelGlobalMarketsEngine(ENGINE, 'jh-chart-engine.js'), r0 = ledger.peelGlobalMarketsRail(RAIL, 'jh-chart-tvrail.js'), h0 = ledger.peelGlobalMarketsHtml(HTML, 'chart.html');
  assert.equal(sha(e0), '8244790a9f1d08634e6ff2793899fa0d22b9cf0bf20910dfde8e6dcec7ae07a2');
  assert.equal(sha(r0), '7fed577d9a5c552a3f80b21296a820d43dbdac3aad0e5b09de3768e980de3959');
  assert.equal(sha(h0), '0ac4431f41e4c989cf5a1781f1fd00d80ed9221e700007a4ec0a09536f951bba');
  assert.ok(!e0.includes('btn-gm') && !r0.includes('globalmkts') && !h0.includes('&gm='));
  assert.equal(ledger.peelGlobalMarketsEngine(e0, 'jh-chart-engine.js'), e0);
  assert.equal(ledger.peelGlobalMarketsHtml(HTML, 'jh-chart-engine.js'), HTML);
  const diff = (a, b) => a.split('\n').length - b.split('\n').length;
  assert.equal(diff(ENGINE, e0), 2);       // the button and its click
  assert.equal(diff(RAIL, r0), 1);
  assert.equal(diff(HTML, h0), 0);
  const helper = read('tests/helpers/chart-macro-line-preservation.cjs');
  assert.ok(helper.includes('function peelCotNameEngine(raw,file){\n raw=peelGlobalMarketsEngine(raw,file);'));
  assert.ok(helper.includes('function peelCotNameHtml(raw,file){\n raw=peelGlobalMarketsHtml(raw,file);'));
  assert.ok(helper.includes('function peelEvaButtonsRail(raw,file){\n raw=peelGlobalMarketsRail(raw,file);'));
  // and from there every older layer still peels: EVA's own before-state
  assert.equal(sha(ledger.peelEvaButtonsEngine(ENGINE, 'jh-chart-engine.js')), 'cf9f5e3f7729da15bf61f29a7a9a0cb42f4c64470cfbde46cc900251362367d1');
  assert.equal(sha(ledger.peelEvaButtonsRail(RAIL, 'jh-chart-tvrail.js')), 'b53f905a672e1d53690d010220cfa44440b1deb773598e34c7aa37acaaa73dab');
  assert.equal(sha(ledger.peelEvaButtonsHtml(HTML, 'chart.html')), '5c35692e4e7233716156922f51356dc62f90642a356af7f3f4ba508fe9686397');
});
