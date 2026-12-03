'use strict';
// Khalid, 2026-11-29 22:04 ET: "add these to my system from as many sources as possible: etf flows and holding and institutional
// money and actions buying and selling is extremely important to me and i want to implement it to the fullest". The desk is
// institutional-money.html; on the chart it has one button, right before 13F (his 18 managers' book: the two stand together, and 13F
// and Leaders stay neighbours), opening the desk in the chart's workspace. Nothing renamed, moved or removed.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
// The Fails to deliver button came three days later (2026-12-03), right before this one: that layer is taken off first, and this file
// reads the chart as Institutional money left it. tests/chart-ftd-button.test.js holds the layer above.
const ENGINE = ledger.peelFtdEngine(read('jh-chart-engine.js'), 'jh-chart-engine.js'), RAIL = ledger.peelFtdRail(read('jh-chart-tvrail.js'), 'jh-chart-tvrail.js'),
  HTML = ledger.peelFtdHtml(read('chart.html'), 'chart.html');
const M = require(path.join(R, 'jh-institutional-money.js'));
const idsOf = (src) => [...src.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);

test('the chart bar has an Institutional money button right before 13F, once, and every other button is where it was', () => {
  const ids = idsOf(ENGINE);
  assert.equal(new Set(ids).size, ids.length);
  assert.equal(ids.length, 59);
  const at = ids.indexOf('btn-instm');
  assert.deepEqual(ids.slice(at - 1, at + 3), ['btn-bofa', 'btn-instm', 'btn-13f', 'btn-ldr']);
  const m = /<button class='wsico wsdesk' id=btn-instm title='([^']+)'><span class=g>([^<]+)<\/span><span class=l>([^<]+)<\/span><\/button>/.exec(ENGINE);
  assert.ok(m);
  assert.equal(m[2], 'I$');
  assert.equal(m[3], 'Institutional money');
  assert.ok(m[1].startsWith('Institutional money · '), 'the name first, what it shows beside it');
  assert.equal(ENGINE.split('id=btn-instm ').length, 2);
  const before = idsOf(ledger.peelInstMoneyEngine(ENGINE, 'jh-chart-engine.js'));
  assert.equal(before.length, 58);
  assert.deepEqual(ids.filter((x) => x !== 'btn-instm'), before);
  assert.equal(ids.indexOf('btn-ldr'), ids.indexOf('btn-13f') + 1);      // 13F and Leaders are still neighbours (2026-11-04)
  const glyphs = [...ENGINE.matchAll(/<button class='wsico wsdesk' id=btn-[a-z0-9]+ title='[^']*'><span class=g>([^<]+)<\/span>/g)].map((x) => x[1]);
  assert.equal(glyphs.filter((g) => g === 'I$').length, 1, 'no other button wears its mark');
});

test('the button opens the desk in the chart\'s workspace, and the page it names exists', () => {
  const click = 'var binstm=document.getElementById("btn-instm"); if(binstm) binstm.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("instmoney"); };';
  assert.equal(ENGINE.split(click).length, 2);
  const entry = '      instmoney: ["Institutional money · every 13F manager, ETF flows and holdings", "/institutional-money.html"],\n';
  assert.equal(RAIL.split(entry).length, 2);
  assert.equal(RAIL.split(entry + '      "13f": ["13F · Institutional book", "/13f.html"],\n').length, 2, 'beside the 13F entry, which is as it was');
  assert.equal(RAIL.split('instmoney:').length, 2);
  assert.ok(fs.existsSync(path.join(R, 'institutional-money.html')) && read('institutional-money.html').includes('id="im-view"'));
  for (const file of ['jh-chart-tvrail.js', 'jh-chart-engine.js']) {
    const tag = new RegExp('<script src="/' + file.replace(/[.]/g, '\\.') + '\\?[^"]*&gm=20261129&wd=20261129&im=20261130&[^"]*&ldr=20261105"></script>');
    assert.match(HTML, tag, file + ' is re-fetched, and &ldr stays last');
  }
});

test('opened from the chart, the desk offers the chart\'s own symbol when it is a plain ticker', () => {
  const page = read('institutional-money.html');
  assert.ok(page.includes('<button type="button" id="im-from-chart" hidden></button>'), 'the offer is hidden until there is a symbol to offer');
  assert.equal(M.chartSymbol({ top: { jhActive: 'aapl' } }), 'AAPL');
  assert.equal(M.chartSymbol({ top: { jhActive: 'BRK-B' } }), 'BRK-B');
  assert.equal(M.chartSymbol({ top: { jhActive: 'FRED:DGS10' } }), null, 'a macro series is not a ticker');
  assert.equal(M.chartSymbol({ top: { jhActive: 'X:BTCUSD' } }), null);
  assert.equal(M.chartSymbol({}), null);
  const alone = {};
  alone.top = alone;
  alone.jhActive = 'SPY';
  assert.equal(M.chartSymbol(alone), null, 'on its own page the desk has no chart to ask');
  const walled = {};
  Object.defineProperty(walled, 'top', { get() { throw new Error('cross-origin'); } });
  assert.equal(M.chartSymbol(walled), null, 'a frame it may not read is no reason to fail');
});

test('the ledger takes this layer off first: what stood before it is the chart as the world desks left it, byte for byte', () => {
  const e0 = ledger.peelInstMoneyEngine(ENGINE, 'jh-chart-engine.js'), r0 = ledger.peelInstMoneyRail(RAIL, 'jh-chart-tvrail.js'), h0 = ledger.peelInstMoneyHtml(HTML, 'chart.html');
  assert.equal(sha(e0), '810bf9a535add1a4009c0ff5d1014bc9462420fef88aceab852be57befecf3f7');
  assert.equal(sha(r0), '58925a8ea188dac7b16a7796fd3650caf29b14a65f56194540fef2f01bc23496');
  assert.equal(sha(h0), '6465eb86ac9a878ca1d73a8be79d70fc961c1c452d24f1f8bb0c392f17bb438f');
  assert.ok(!e0.includes('btn-instm') && !r0.includes('instmoney') && !h0.includes('&im='));
  assert.equal(ledger.peelInstMoneyEngine(e0, 'jh-chart-engine.js'), e0);
  assert.equal(ledger.peelInstMoneyHtml(HTML, 'jh-chart-engine.js'), HTML);
  const lines = (a, b) => a.split('\n').length - b.split('\n').length;
  assert.equal(lines(ENGINE, e0), 2, 'one button line and one click line');
  assert.equal(lines(RAIL, r0), 1, 'one workspace entry');
  assert.equal(lines(HTML, h0), 0, 'two addresses re-stamped, no line added');
  assert.equal(HTML.length - h0.length, 2 * '&im=20261130'.length);
  // the layers below come off as before: the world desks' peel takes this one off first
  assert.equal(sha(ledger.peelWorldDesksEngine(ENGINE, 'jh-chart-engine.js')), '50aa8bda39cd06d185e86f7c15505ff9526f189ac417ece504374fc636119db7');
  assert.equal(sha(ledger.peelWorldDesksRail(RAIL, 'jh-chart-tvrail.js')), 'f0ee7dc9c6a3d63576e51ebf1cbb389a5058969492529dab0dba3f2a997bbba8');
  assert.equal(sha(ledger.peelWorldDesksHtml(HTML, 'chart.html')), '6a77456073fd3855a768b2228d434bd4484106d1217c5cd5401ed9fe1635f722');
});
