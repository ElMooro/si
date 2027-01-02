'use strict';
// Khalid, 2026-12-03: "the fails to deliver should have its own engine and its own tab easily accessible on chart.html".
// The desk is fails-to-deliver.html; on the chart it has one button, right before Institutional money (the positioning desks stand
// together: ICE BofA | Fails to deliver | Institutional money | 13F | Leaders, and 13F and Leaders stay neighbours), opening the desk in
// the chart's workspace on the chart's own symbol. Nothing renamed, moved or removed.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
// Two buttons came four days later (2026-12-07: Borrow cost right after this one, Taiwan sales after Global macro): that layer is taken
// off first, and this file reads the chart as Fails to deliver left it. tests/chart-bank-tabs-button.test.js holds the layer above.
const ENGINE = ledger.peelBankTabsEngine(read('jh-chart-engine.js'), 'jh-chart-engine.js'), RAIL = ledger.peelBankTabsRail(read('jh-chart-tvrail.js'), 'jh-chart-tvrail.js'),
  HTML = ledger.peelBankTabsHtml(read('chart.html'), 'chart.html');
const idsOf = (src) => [...src.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);

test('the chart bar has a Fails to deliver button right before Institutional money, once, and every other button is where it was', () => {
  const ids = idsOf(ENGINE);
  assert.equal(new Set(ids).size, ids.length);
  assert.equal(ids.length, 60);
  const at = ids.indexOf('btn-ftd');
  assert.deepEqual(ids.slice(at - 1, at + 4), ['btn-bofa', 'btn-ftd', 'btn-instm', 'btn-13f', 'btn-ldr']);
  const m = /<button class='wsico wsdesk' id=btn-ftd title='([^']+)'><span class=g>([^<]+)<\/span><span class=l>([^<]+)<\/span><\/button>/.exec(ENGINE);
  assert.ok(m);
  assert.equal(m[2], 'FTD');
  assert.equal(m[3], 'Fails to deliver');
  assert.ok(m[1].startsWith('Fails to deliver · '), 'the name first, what it shows beside it');
  assert.equal(ENGINE.split('id=btn-ftd ').length, 2);
  const before = idsOf(ledger.peelFtdEngine(ENGINE, 'jh-chart-engine.js'));
  assert.equal(before.length, 59);
  assert.deepEqual(ids.filter((x) => x !== 'btn-ftd'), before);
  assert.equal(ids.indexOf('btn-ldr'), ids.indexOf('btn-13f') + 1);      // 13F and Leaders are still neighbours (2026-11-04)
  const glyphs = [...ENGINE.matchAll(/<button class='wsico wsdesk' id=btn-[a-z0-9]+ title='[^']*'><span class=g>([^<]+)<\/span>/g)].map((x) => x[1]);
  assert.equal(glyphs.filter((g) => g === 'FTD').length, 1, 'no other button wears its mark');
});

test('the button opens the desk in the chart\'s workspace, and the page it names exists', () => {
  const click = 'var bftd=document.getElementById("btn-ftd"); if(bftd) bftd.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("ftd"); };';
  assert.equal(ENGINE.split(click).length, 2);
  const entry = '      ftd: ["Fails to deliver · the SEC balance of failed deliveries, every security and settlement date", "/fails-to-deliver.html"],\n';
  assert.equal(RAIL.split(entry).length, 2);
  assert.equal(RAIL.split(entry + '      instmoney: [').length, 2, 'beside the Institutional money entry, which is as it was');
  assert.equal(RAIL.split('\n      ftd:').length, 2);
  assert.ok(fs.existsSync(path.join(R, 'fails-to-deliver.html')) && read('fails-to-deliver.html').includes('id="ftd-host"'));
  for (const file of ['jh-chart-tvrail.js', 'jh-chart-engine.js']) {
    const tag = new RegExp('<script src="/' + file.replace(/[.]/g, '\\.') + '\\?[^"]*&wd=20261129&im=20261130&ftd=20261203&[^"]*&ldr=20261105"></script>');
    assert.match(HTML, tag, file + ' is re-fetched, and &ldr stays last');
  }
});

test('the ledger takes this layer off first: what stood before it is the chart as Institutional money left it, byte for byte', () => {
  const e0 = ledger.peelFtdEngine(ENGINE, 'jh-chart-engine.js'), r0 = ledger.peelFtdRail(RAIL, 'jh-chart-tvrail.js'), h0 = ledger.peelFtdHtml(HTML, 'chart.html');
  assert.equal(sha(e0), '55a4c2d07a88570f056ec0d9e28de33909a3da01ca017ff95e19d866b650f7f1');
  assert.equal(sha(r0), '01629644db6f450c71bd32ba8a0f84dd4e7389d1362778cb31af3fa38bff8490');
  assert.equal(sha(h0), 'c4e766e69396c943e49f04807f61ddc935dbda5644adfdfcc77fe4f1e9ab665c');
  assert.ok(!e0.includes('btn-ftd') && !r0.includes('fails-to-deliver') && !h0.includes('&ftd='));
  assert.equal(ledger.peelFtdEngine(e0, 'jh-chart-engine.js'), e0);
  assert.equal(ledger.peelFtdHtml(HTML, 'jh-chart-engine.js'), HTML);
  const lines = (a, b) => a.split('\n').length - b.split('\n').length;
  assert.equal(lines(ENGINE, e0), 2, 'one button line and one click line');
  assert.equal(lines(RAIL, r0), 1, 'one workspace entry');
  assert.equal(lines(HTML, h0), 0, 'two addresses re-stamped, no line added');
  assert.equal(HTML.length - h0.length, 2 * '&ftd=20261203'.length);
  // the layers below come off as before: the Institutional money peel takes this one off first
  assert.equal(sha(ledger.peelInstMoneyEngine(ENGINE, 'jh-chart-engine.js')), '810bf9a535add1a4009c0ff5d1014bc9462420fef88aceab852be57befecf3f7');
  assert.equal(sha(ledger.peelInstMoneyRail(RAIL, 'jh-chart-tvrail.js')), '58925a8ea188dac7b16a7796fd3650caf29b14a65f56194540fef2f01bc23496');
  assert.equal(sha(ledger.peelInstMoneyHtml(HTML, 'chart.html')), '6465eb86ac9a878ca1d73a8be79d70fc961c1c452d24f1f8bb0c392f17bb438f');
});
