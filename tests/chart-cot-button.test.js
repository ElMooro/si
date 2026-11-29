'use strict';
// Khalid, 2026-11-28, of the chart reaching the COT desk only through its workspace list, no button on the bar:
// "do you best judgement". One button, right after Risk Map (the other all-asset read); nothing renamed, moved or
// removed - 13F and Leaders stay neighbours as he asked on 2026-11-04, and the workspace entry `cot` is as it was.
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
const idsOf = (src) => [...src.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);

test('the chart bar has a COT extremes button right after Risk Map, once, and every other button is where it was', () => {
  const ids = idsOf(ENGINE);
  assert.equal(new Set(ids).size, ids.length);
  assert.equal(ids.length, 47);
  const at = ids.indexOf('btn-rmap');
  assert.deepEqual(ids.slice(at, at + 3), ['btn-rmap', 'btn-cot', 'btn-auc']);
  const m = /<button class='wsico wsdesk' id=btn-cot title='([^']+)'><span class=g>([^<]+)<\/span><span class=l>([^<]+)<\/span><\/button>/.exec(ENGINE);
  assert.ok(m);
  assert.equal(m[2], 'COT');
  assert.equal(m[3], 'COT extremes');                                   // his name for the desk
  assert.ok(m[1].startsWith('COT extremes · '), 'the name first, what it shows beside it');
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
    const tag = new RegExp('<script src="/' + file.replace(/[.]/g, '\\.') + '\\?[^"]*&eva=20261128&cot=20261128&[^"]*&ldr=20261105"></script>');
    assert.match(HTML, tag, file + ' is re-fetched, and &ldr stays last');
  }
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
