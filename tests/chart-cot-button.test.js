'use strict';
// Khalid, 2026-11-28, of the chart reaching the COT desk only through its workspace list, no button on the bar:
// "do you best judgement". One button, right after Risk Map (the other all-asset read); nothing renamed, moved or
// removed - 13F and Leaders stay neighbours as he asked on 2026-11-04, and the workspace entry `cot` is as it was.
// The same evening: "do you have an icon in chart.html for cot? if not add it and name it COT". It was there, labelled
// "COT extremes"; its name on the bar is now COT - same button, same place, same click.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ENGINE = read('jh-chart-engine.js'), RAIL = read('jh-chart-tvrail.js'), HTML = read('chart.html');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const allIds = (src) => [...src.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);
const WORLD_DESKS = ['btn-gcyc', 'btn-grec', 'btn-tic', 'btn-port', 'btn-ptrd', 'btn-data', 'btn-geo', 'btn-bis', 'btn-euro', 'btn-gmac'];      // the ten world-map desks came after Global markets (2026-11-29, evening)
const idsOf = (src) => allIds(src).filter((x) => x !== 'btn-gm' && x !== 'btn-instm' && x !== 'btn-ftd' && x !== 'btn-brw' && x !== 'btn-twn' && x !== 'btn-smfp' && x !== 'btn-wsts' && x !== 'btn-kor' && x !== 'btn-indc' && x !== 'btn-unemp' && x !== 'btn-mfg' && !WORLD_DESKS.includes(x));      // Borrow cost and Taiwan sales came 2026-12-07; Fails to deliver came 2026-12-03, before Institutional money (2026-11-30, before 13F);      // Global markets came after COT (2026-11-29); what was there keeps its order

test('the chart bar has a COT button right after Risk Map, once, and every other button is where it was', () => {
  const ids = idsOf(ENGINE);
  assert.equal(new Set(ids).size, ids.length);
  assert.equal(ids.length, 47);
  const at = ids.indexOf('btn-rmap');
  assert.deepEqual(ids.slice(at, at + 3), ['btn-rmap', 'btn-cot', 'btn-auc']);
  const m = /<button class='wsico wsdesk' id=btn-cot title='([^']+)'><span class=g>([^<]+)<\/span><span class=l>([^<]+)<\/span><\/button>/.exec(ENGINE);
  assert.ok(m);
  assert.equal(m[2], 'COT');
  assert.equal(m[3], 'COT');                                            // "name it COT"
  assert.ok(m[1].startsWith('COT · Commitments of Traders: '), 'the name first, what it stands for and shows beside it');
  assert.ok(!/COT extremes/.test(m[0]), 'the bar no longer calls it by the longer name');
  assert.equal(ENGINE.split('id=btn-cot ').length, 2);
  const before = idsOf(ledger.peelCotButtonEngine(ENGINE, 'jh-chart-engine.js'));
  assert.equal(before.length, 46);
  assert.deepEqual(ids.filter((x) => x !== 'btn-cot'), before);
  // 13F and Leaders are still neighbours (2026-11-04: "put an icon for it next to 13f")
  assert.equal(ids.indexOf('btn-ldr'), ids.indexOf('btn-13f') + 1);
});

test('the button opens the COT desk in the chart\'s workspace through the entry that was already there', () => {
  const click = 'var bcot=document.getElementById("btn-cot"); if(bcot) bcot.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("cot"); };';
  assert.equal(ENGINE.split(click).length, 2);
  assert.equal(RAIL.split('      cot: ["COT extremes", "/cot-extremes.html"],\n').length, 2, 'the workspace entry, untouched');
  assert.ok(fs.existsSync(path.join(R, 'cot-extremes.html')) && read('cot-extremes.html').includes('id="cot-desk"'));
  for (const file of ['jh-chart-tvrail.js', 'jh-chart-engine.js']) {
    const tag = new RegExp('<script src="/' + file.replace(/[.]/g, '\\.') + '\\?[^"]*&eva=20261128&cot=20261128b&[^"]*&ldr=20261105"></script>');
    assert.match(HTML, tag, file + ' is re-fetched, and &ldr stays last');
  }
});

test('the name is its own layer, taken off first: under it the button as it first went live, byte for byte', () => {
  const E0 = ledger.peelGlobalMarketsEngine(ENGINE, 'jh-chart-engine.js'), H0 = ledger.peelGlobalMarketsHtml(HTML, 'chart.html');       // the layer above this one, taken off
  const e1 = ledger.peelCotNameEngine(ENGINE, 'jh-chart-engine.js'), h1 = ledger.peelCotNameHtml(HTML, 'chart.html');
  assert.equal(sha(e1), '924e652a8c1e7c112b58b823f7c6a9a24b4f1ad110f27bf1f99f04611310fdb0');
  assert.equal(sha(h1), 'fcec528ec50b475cb8038e1c1758255db8b2e1f04122d581b8495f8e1bf428e8');
  assert.ok(e1.includes('<span class=g>COT</span><span class=l>COT extremes</span>') && h1.split('&cot=20261128&').length === 3 && !h1.includes('&cot=20261128b'));
  // nothing but the name and the cache-bust differ: same number of lines, and only one line of the bar and two script tags changed
  const diff = (a, b) => { const x = a.split('\n'), y = b.split('\n'); assert.equal(x.length, y.length); return x.filter((l, i) => l !== y[i]).length; };
  assert.equal(diff(E0, e1), 1);
  assert.equal(diff(H0, h1), 2);
  assert.equal(ledger.peelCotNameEngine(e1, 'jh-chart-engine.js'), e1);
  assert.equal(ledger.peelCotNameHtml(HTML, 'jh-chart-engine.js'), HTML);
  const helper = read('tests/helpers/chart-macro-line-preservation.cjs');
  for (const kind of ['Engine', 'Html']) assert.ok(helper.includes(`function peelCotButton${kind}(raw,file){\n raw=peelCotName${kind}(raw,file);`), kind);
});

test('the ledger takes this layer off first: what stood before it is the EVA layer, byte for byte', () => {
  const e0 = ledger.peelCotButtonEngine(ENGINE, 'jh-chart-engine.js'), h0 = ledger.peelCotButtonHtml(HTML, 'chart.html');
  assert.equal(sha(e0), 'd4637315294a8eee36401cd06b07b0927f824847e1a58c927bb49246accb08b5');
  assert.equal(sha(h0), '777715e187b253e9df556f4296d9513827f817626a844cc374a94cba6c8a454c');
  assert.ok(!e0.includes('btn-cot') && !h0.includes('&cot='));
  assert.equal(ledger.peelCotButtonEngine(e0, 'jh-chart-engine.js'), e0);
  assert.equal(ledger.peelCotButtonHtml(HTML, 'jh-chart-engine.js'), HTML);
  const helper = read('tests/helpers/chart-macro-line-preservation.cjs');
  for (const kind of ['Engine', 'Html']) assert.ok(helper.includes(`function peelEvaButtons${kind}(raw,file){\n raw=peelCotButton${kind}(raw,file);`), kind);
  // and from there every older layer still peels: EVA's own before-state
  assert.equal(sha(ledger.peelEvaButtonsEngine(ENGINE, 'jh-chart-engine.js')), 'cf9f5e3f7729da15bf61f29a7a9a0cb42f4c64470cfbde46cc900251362367d1');
  assert.equal(sha(ledger.peelEvaButtonsHtml(HTML, 'chart.html')), '5c35692e4e7233716156922f51356dc62f90642a356af7f3f4ba508fe9686397');
});
