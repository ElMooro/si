'use strict';
// The owner, 2026-12-07, about the two new banks' pages (borrow-cost.html, taiwan-revenue.html): "also add a tab for each on chart.html".
// Two buttons on the chart's bar: Borrow cost right after Fails to deliver (the short side stands together: ICE BofA | Fails to deliver |
// Borrow cost | Institutional money | 13F | Leaders) and Taiwan sales right after Global macro, the last of the world desks, before Auction.
// Each opens its page in the chart's workspace. Nothing renamed, moved or removed.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
// Read through the newer layers (2026-12-11 desktop round 2): this file pins the chart as the bank tabs left it.
const ENGINE = ledger.peelDeskEngine(read('jh-chart-engine.js'), 'jh-chart-engine.js'), RAIL = ledger.peelSmartMoney(read('jh-chart-tvrail.js'), 'jh-chart-tvrail.js'), HTML = ledger.peelDeskHtml(read('chart.html'), 'chart.html');
const idsOf = (src) => [...src.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);
const NEW = ['btn-brw', 'btn-twn'];

test('the chart bar has a Borrow cost and a Taiwan sales button, once each, and every other button is where it was', () => {
  const ids = idsOf(ENGINE);
  assert.equal(new Set(ids).size, ids.length);
  assert.equal(ids.length, 62);
  const b = ids.indexOf('btn-brw'), t = ids.indexOf('btn-twn');
  assert.deepEqual(ids.slice(b - 2, b + 4), ['btn-bofa', 'btn-ftd', 'btn-brw', 'btn-instm', 'btn-13f', 'btn-ldr']);
  assert.deepEqual(ids.slice(t - 1, t + 2), ['btn-gmac', 'btn-twn', 'btn-auc']);
  const face = (id) => new RegExp("<button class='wsico wsdesk' id=" + id + " title='([^']+)'><span class=g>([^<]+)</span><span class=l>([^<]+)</span></button>").exec(ENGINE);
  const brw = face('btn-brw'), twn = face('btn-twn');
  assert.ok(brw && twn);
  assert.deepEqual([brw[2], brw[3]], ['Brw', 'Borrow cost']);
  assert.deepEqual([twn[2], twn[3]], ['TW', 'Taiwan sales']);
  assert.ok(brw[1].startsWith('Borrow cost · ') && twn[1].startsWith('Taiwan monthly sales · '), 'the name first, what it shows beside it');
  assert.ok(/indicative/.test(brw[1]), 'one broker\'s indicative fee is called that');
  for (const id of NEW) assert.equal(ENGINE.split('id=' + id + ' ').length, 2);
  const before = idsOf(ledger.peelBankTabsEngine(ENGINE, 'jh-chart-engine.js'));
  assert.equal(before.length, 60);
  assert.deepEqual(ids.filter((x) => !NEW.includes(x)), before);
  assert.equal(ids.indexOf('btn-ldr'), ids.indexOf('btn-13f') + 1);      // 13F and Leaders are still neighbours (2026-11-04)
  const glyphs = [...ENGINE.matchAll(/<button class='wsico wsdesk' id=btn-[a-z0-9]+ title='[^']*'><span class=g>([^<]+)<\/span>/g)].map((x) => x[1]);
  for (const g of ['Brw', 'TW']) assert.equal(glyphs.filter((x) => x === g).length, 1, 'no other button wears the mark ' + g);
});

test('each button opens its page in the chart\'s workspace, and the pages they name exist', () => {
  const clicks = ['var bbrw=document.getElementById("btn-brw"); if(bbrw) bbrw.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("borrow"); };',
    'var btwn=document.getElementById("btn-twn"); if(btwn) btwn.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("taiwansales"); };'];
  for (const c of clicks) assert.equal(ENGINE.split(c).length, 2);
  const borrow = '      borrow: ["Borrow cost · an indicative borrow fee and the shares on offer, the dearest names and the fees on the move", "/borrow-cost.html"],\n';
  const taiwan = '      taiwansales: ["Taiwan monthly sales · the chip and server hardware chain, month by month", "/taiwan-revenue.html"],\n';
  assert.equal(RAIL.split(borrow).length, 2);
  assert.equal(RAIL.split(taiwan).length, 2);
  assert.equal(RAIL.split(borrow + '      instmoney: [').length, 2, 'between the Fails to deliver entry and the Institutional money entry, which are as they were');
  assert.equal(RAIL.split('"/fails-to-deliver.html"],\n' + borrow).length, 2);
  assert.equal(RAIL.split('"/global-macro.html"],\n' + taiwan).length, 2, 'right after the Global macro entry');
  assert.equal(RAIL.split('\n      borrow:').length, 2);
  assert.equal(RAIL.split('\n      taiwansales:').length, 2);
  assert.ok(fs.existsSync(path.join(R, 'borrow-cost.html')) && read('borrow-cost.html').includes('id="bc-host"'));
  assert.ok(fs.existsSync(path.join(R, 'taiwan-revenue.html')) && read('taiwan-revenue.html').includes('id="tw-host"'));
  for (const file of ['jh-chart-tvrail.js', 'jh-chart-engine.js']) {
    const tag = new RegExp('<script src="/' + file.replace(/[.]/g, '\\.') + '\\?[^"]*&im=20261130&ftd=20261203&bnk=20261207&[^"]*&ldr=20261105"></script>');
    assert.match(HTML, tag, file + ' is re-fetched, and &ldr stays last');
  }
});

test('the pages open inside the chart: a ticker on the borrow boards goes to the chart that holds the page', () => {
  const js = read('jh-borrow-cost.js');
  assert.ok(js.includes('jhOpenSymbol'), 'a click on a ticker hands the symbol to the chart when the page sits in its workspace');
  assert.ok(js.includes('/chart.html?s='), 'and is a plain link when the page stands alone');
});

test('the ledger takes this layer off first: what stood before it is the chart as Fails to deliver left it, byte for byte', () => {
  const e0 = ledger.peelBankTabsEngine(ENGINE, 'jh-chart-engine.js'), r0 = ledger.peelBankTabsRail(RAIL, 'jh-chart-tvrail.js'), h0 = ledger.peelBankTabsHtml(HTML, 'chart.html');
  assert.equal(sha(ENGINE), 'e1dbfb39b52e95c9fce37ff9121093a305920a26d6632bbe204daab5b4a7c2e9');
  assert.equal(sha(RAIL), '9ea9944ceedf8e48419eeed003758fdbc40feed459149c4cbcd9e74bf9018d8b');
  assert.equal(sha(HTML), '1470494ff6410a4fe93c82b0c3cb5609c082ead0006d7731be71c166368ebb8d');
  assert.equal(sha(e0), '261ed998e2e9589e0a01d22f97a2974161bd0f7d4f27d8cbd348614ea4cfd09c');
  assert.equal(sha(r0), 'b592ba9a92d47efa8b7fe980e73d04c098b3217fa98444898e1175878a52f811');
  assert.equal(sha(h0), 'aa80b878840313229187ab6c99c7ba17f3b443a90e63eabd9b204e8af0e1c2b2');
  assert.ok(!e0.includes('btn-brw') && !e0.includes('btn-twn') && !r0.includes('borrow-cost') && !r0.includes('taiwan-revenue') && !h0.includes('&bnk='));
  assert.equal(ledger.peelBankTabsEngine(e0, 'jh-chart-engine.js'), e0);
  assert.equal(ledger.peelBankTabsHtml(HTML, 'jh-chart-engine.js'), HTML);
  const lines = (a, b) => a.split('\n').length - b.split('\n').length;
  assert.equal(lines(ENGINE, e0), 4, 'two button lines and two click lines');
  assert.equal(lines(RAIL, r0), 2, 'two workspace entries');
  assert.equal(lines(HTML, h0), 0, 'two addresses re-stamped, no line added');
  assert.equal(HTML.length - h0.length, 2 * '&bnk=20261207'.length);
  // the layers below come off as before: the Fails to deliver peel takes this one off first
  assert.equal(sha(ledger.peelFtdEngine(ENGINE, 'jh-chart-engine.js')), '55a4c2d07a88570f056ec0d9e28de33909a3da01ca017ff95e19d866b650f7f1');
  assert.equal(sha(ledger.peelFtdRail(RAIL, 'jh-chart-tvrail.js')), '01629644db6f450c71bd32ba8a0f84dd4e7389d1362778cb31af3fa38bff8490');
  assert.equal(sha(ledger.peelFtdHtml(HTML, 'chart.html')), 'c4e766e69396c943e49f04807f61ddc935dbda5644adfdfcc77fe4f1e9ab665c');
  assert.equal(sha(ledger.peelInstMoneyEngine(ENGINE, 'jh-chart-engine.js')), '810bf9a535add1a4009c0ff5d1014bc9462420fef88aceab852be57befecf3f7');
});
