'use strict';
// Khalid, 2026-11-29 18:45 ET, after the world map went on these desks: "now add an icon for every single of these engines on
// chart.html". Ten of the twelve had no button: Global cycle, Global recession, Capital inflows, Port cargo, Physical trade, Data,
// Geo risk, BIS cross-border, Eurodollar, Global macro. They stand right after Global markets (the other whole-world reads stand
// there), in the order of his list, each opening its own page in the chart's workspace. Money flow (Flow) and the Dollar map (Dollar)
// had their buttons and are as they were. Nothing renamed, moved or removed.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
// The Institutional money button came the next day (2026-11-30): that layer is taken off first, and this file reads the chart as the
// world desks left it. tests/chart-institutional-money-button.test.js holds the layer above.
const ENGINE = ledger.peelInstMoneyEngine(read('jh-chart-engine.js'), 'jh-chart-engine.js'), RAIL = ledger.peelInstMoneyRail(read('jh-chart-tvrail.js'), 'jh-chart-tvrail.js'),
  HTML = ledger.peelInstMoneyHtml(read('chart.html'), 'chart.html');
const idsOf = (src) => [...src.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);

// id, glyph, name on the bar, the name his list gave it (the tooltip starts with it), workspace key, page, the map's place on that page
const DESKS = [
  ['btn-gcyc', 'Cyc', 'Global cycle', 'Global business cycle', 'gcycle', 'global-cycle.html', 'cycle'],
  ['btn-grec', 'Rec', 'Global recession', 'Global recession', 'grecession', 'global-recession.html', 'recession'],
  ['btn-tic', 'TIC', 'Capital inflows', 'Capital inflows', 'capinflows', 'capital-inflows.html', 'capital'],
  ['btn-port', '⚓', 'Port cargo', 'Port cargo', 'portcargo', 'port-cargo.html', 'trade'],
  ['btn-ptrd', '🚢', 'Physical trade', 'Physical trade', 'physicaltrade', 'physical-trade.html', 'physical'],
  ['btn-data', 'WB', 'Data', 'Data', 'worlddata', 'data.html', 'worlddata'],
  ['btn-geo', 'Geo', 'Geo risk', 'Geopolitical risk', 'georisk', 'geo-risk.html', 'georisk'],
  ['btn-bis', 'BIS', 'Cross-border', 'BIS cross-border', 'bisxb', 'bis-crossborder.html', 'bis'],
  ['btn-euro', '€$', 'Eurodollar', 'Eurodollar', 'eurodollar', 'eurodollar.html', 'eurodollar'],
  ['btn-gmac', 'Mac', 'Global macro', 'Global macro', 'globalmacro', 'global-macro.html', 'macro'],
];

test('the chart bar has the ten world-desk buttons right after Global markets, in the order of his list, and every other button is where it was', () => {
  const ids = idsOf(ENGINE);
  assert.equal(new Set(ids).size, ids.length);
  assert.equal(ids.length, 58);
  const at = ids.indexOf('btn-gm');
  assert.deepEqual(ids.slice(at - 2, at + 12), ['btn-rmap', 'btn-cot', 'btn-gm', ...DESKS.map((d) => d[0]), 'btn-auc']);
  const labels = new Set(), glyphs = new Set();
  for (const [id, glyph, label, name] of DESKS) {
    const m = new RegExp("<button class='wsico wsdesk' id=" + id + " title='([^']+)'><span class=g>([^<]+)</span><span class=l>([^<]+)</span></button>").exec(ENGINE);
    assert.ok(m, id);
    assert.equal(m[2], glyph, id);
    assert.equal(m[3], label, id);
    assert.ok(m[1].startsWith(name + ' · '), id + ': the name first, what it shows beside it');
    assert.equal(ENGINE.split('id=' + id + ' ').length, 2, id + ' once');
    labels.add(label); glyphs.add(glyph);
  }
  assert.equal(labels.size, 10);
  assert.equal(glyphs.size, 10);
  // no other button on the bar wears one of these names or glyphs
  const others = [...ENGINE.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) title='[^']*'><span class=g>([^<]*)<\/span><span class=l>([^<]*)<\/span><\/button>/g)]
    .filter((m) => !DESKS.some((d) => d[0] === m[1]));
  assert.equal(others.length, 48);
  for (const m of others) { assert.ok(!labels.has(m[3]), m[1] + ' shares a name'); assert.ok(!glyphs.has(m[2]), m[1] + ' shares a glyph'); }
  const before = idsOf(ledger.peelWorldDesksEngine(ENGINE, 'jh-chart-engine.js'));
  assert.equal(before.length, 48);
  assert.deepEqual(ids.filter((x) => !DESKS.some((d) => d[0] === x)), before);
  assert.equal(ids.indexOf('btn-ldr'), ids.indexOf('btn-13f') + 1);     // 13F and Leaders are still neighbours (2026-11-04)
  assert.equal(ids.indexOf('btn-eva'), ids.indexOf('btn-val') + 1);
});

test('each button opens its own page in the chart\'s workspace, and that page carries the world map', () => {
  let block = '';
  for (const [id, , , name, key, page, desk] of DESKS) {
    const v = 'b' + id.slice(4);
    const click = 'var ' + v + '=document.getElementById("' + id + '"); if(' + v + ') ' + v + '.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("' + key + '"); };';
    assert.equal(ENGINE.split(click).length, 2, id + ' click');
    const m = new RegExp('      ' + key + ': \\["([^"]+)", "/' + page.replace(/[.]/g, '\\.') + '"\\],\\n').exec(RAIL);
    assert.ok(m, key + ' entry');
    assert.ok(m[1].startsWith(name + ' · '), key + ': the window is titled with the same name');
    assert.equal(RAIL.split('      ' + key + ': [').length, 2, key + ' once');
    block += m[0];
    const html = read(page);
    assert.equal(html.split('data-jwm-desk="' + desk + '"').length, 2, page + ' carries its map once');
    assert.ok(/\/jh-world-map\.js\?v=/.test(html) && /\/jh-world-map-desks\.js\?v=/.test(html), page + ' loads the kit');
  }
  const gm = '      globalmkts: ["Global markets · stocks, bonds, sovereign CDS and CISS by country", "/global-markets.html"],\n';
  assert.equal(RAIL.split(gm + block).length, 2, 'the ten entries stand together, right after Global markets\' entry, in the same order');
  for (const file of ['jh-chart-tvrail.js', 'jh-chart-engine.js']) {
    const tag = new RegExp('<script src="/' + file.replace(/[.]/g, '\\.') + '\\?[^"]*&cot=20261128b&gm=20261129&wd=20261129&[^"]*&ldr=20261105"></script>');
    assert.match(HTML, tag, file + ' is re-fetched, and &ldr stays last');
  }
});

test('the two desks that already had a button keep it, and the older side-list entry for the cycle page is as it was', () => {
  assert.equal(ENGINE.split("<button class='wsico wsdesk' id=btn-mflow ").length, 2);
  assert.ok(/getElementById\("btn-mflow"\)[^\n]*jhOpenWorkspace\("mflow"\)/.test(ENGINE));
  assert.equal(RAIL.split('      mflow: ["Money flow · where money is flowing in and out", "/global-flow-desk.html"],\n').length, 2);
  assert.equal(read('global-flow-desk.html').split('data-jwm-desk="flows"').length, 2);
  assert.equal(ENGINE.split("<button class='wsico wsdesk' id=btn-usd title='Dollar indexes · the DXY and every FRED dollar index'><span class=g>$</span><span class=l>Dollar</span></button>").length, 2);
  assert.ok(/getElementById\("btn-usd"\)[^\n]*jhOpenWorkspace\("dollar"\)/.test(ENGINE));
  assert.ok(/\n\s+dollar: \["[^"]+", "\/dollar-indexes\.html"\],\n/.test(RAIL));
  assert.ok(read('dollar-indexes.html').includes('/jh-dollar-map.js?v='));
  assert.equal(RAIL.split('      wei: ["World equity indices", "/global-cycle.html"],\n').length, 2, 'not renamed, not removed');
});

test('the ledger takes this layer off first: what stood before it is the chart as the Global markets button left it, byte for byte', () => {
  const e0 = ledger.peelWorldDesksEngine(ENGINE, 'jh-chart-engine.js'), r0 = ledger.peelWorldDesksRail(RAIL, 'jh-chart-tvrail.js'), h0 = ledger.peelWorldDesksHtml(HTML, 'chart.html');
  assert.equal(sha(e0), '50aa8bda39cd06d185e86f7c15505ff9526f189ac417ece504374fc636119db7');
  assert.equal(sha(r0), 'f0ee7dc9c6a3d63576e51ebf1cbb389a5058969492529dab0dba3f2a997bbba8');
  assert.equal(sha(h0), '6a77456073fd3855a768b2228d434bd4484106d1217c5cd5401ed9fe1635f722');
  for (const [id, , , , key] of DESKS) assert.ok(!e0.includes(id + ' ') && !e0.includes('"' + id + '"') && !r0.includes('      ' + key + ': ['), id);
  assert.ok(!h0.includes('&wd='));
  assert.equal(ledger.peelWorldDesksEngine(e0, 'jh-chart-engine.js'), e0);
  assert.equal(ledger.peelWorldDesksHtml(HTML, 'jh-chart-engine.js'), HTML);
  const diff = (a, b) => a.split('\n').length - b.split('\n').length;
  assert.equal(diff(ENGINE, e0), 20);      // ten buttons and their ten clicks
  assert.equal(diff(RAIL, r0), 10);
  assert.equal(diff(HTML, h0), 0);
  const helper = read('tests/helpers/chart-macro-line-preservation.cjs');
  assert.ok(helper.includes('function peelGlobalMarketsEngine(raw,file){\n raw=peelWorldDesksEngine(raw,file);'));
  assert.ok(helper.includes('function peelGlobalMarketsRail(raw,file){\n raw=peelWorldDesksRail(raw,file);'));
  assert.ok(helper.includes('function peelGlobalMarketsHtml(raw,file){\n raw=peelWorldDesksHtml(raw,file);'));
  // and from there every older layer still peels: Global markets' own before-state
  assert.equal(sha(ledger.peelGlobalMarketsEngine(ENGINE, 'jh-chart-engine.js')), '8244790a9f1d08634e6ff2793899fa0d22b9cf0bf20910dfde8e6dcec7ae07a2');
  assert.equal(sha(ledger.peelGlobalMarketsRail(RAIL, 'jh-chart-tvrail.js')), '7fed577d9a5c552a3f80b21296a820d43dbdac3aad0e5b09de3768e980de3959');
  assert.equal(sha(ledger.peelGlobalMarketsHtml(HTML, 'chart.html')), '0ac4431f41e4c989cf5a1781f1fd00d80ed9221e700007a4ec0a09536f951bba');
});
