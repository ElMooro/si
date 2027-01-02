'use strict';
// "Sector money" board: money in or out, 13F holders and mutual fund holders per sector fund, from a real snapshot
// of data/smart-money-footprints/etfs.json, data/institutions/stocks.json and data/fund-owners/stocks.json (Dec 13).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const X = require('../src/main/sectors');
const D = require('./fixtures-sectormoney.json');

test('SPY first, then the sector funds; dates and periods carried', () => {
  const m = X.buildSectorMoney(D, null);
  assert.strictEqual(m.rows[0].t, 'SPY');
  assert.strictEqual(m.rows[0].bench, true);
  assert.strictEqual(m.rows.length, 12);
  assert.ok(!m.rows.some(r => r.t === 'QQQ'), 'only SPY and the sector funds');
  assert.strictEqual(m.flowsAsOf, '2026-12-11');
  assert.strictEqual(m.instPeriod, '2026-09-30');
  assert.strictEqual(m.instPrior, '2026-06-30');
  assert.strictEqual(m.nportReport, '2026-07-31');
});
test('XLK: money in, managers added, holders accumulating', () => {
  const r = X.buildSectorMoney(D, null).rows.find(x => x.t === 'XLK');
  assert.ok(r.flow.w20 > 3e9 && r.flow.w5 > 0);
  assert.deepStrictEqual([r.inst.h, r.inst.hb, r.inst.dh], [2735, 2684, 51]);
  assert.strictEqual(r.inst.netPct, 0.8);
  assert.deepStrictEqual([r.funds.n, r.funds.dn], [55, 7]);
  assert.strictEqual(r.stance.label, 'accumulating');
});
test('SPY: holders dumping (fewer managers, net sold, funds net sold)', () => {
  const r = X.buildSectorMoney(D, null).rows[0];
  assert.strictEqual(r.stance.label, 'dumping');
  assert.ok(r.inst.net < 0);
});
test('rank keeps SPY on top and sorts the rest by the span picked', () => {
  const m = X.buildSectorMoney(D, null);
  for (const span of ['w5', 'w20', 'w60', 'inst']) {
    const r = X.rankMoney(m.rows, span);
    assert.strictEqual(r[0].t, 'SPY');
    const v = r.slice(1).map(x => (span === 'inst' ? x.inst.net : x.flow[span]));
    for (let i = 1; i < v.length; i++) assert.ok(v[i - 1] >= v[i], span);
  }
});
test('stance needs two holder signs to agree; nothing to read gives no label', () => {
  assert.strictEqual(X.holderStance({ netPct: 3, dh: 20, hb: 1000 }, null).label, 'accumulating');
  assert.strictEqual(X.holderStance({ netPct: 3, dh: -20, hb: 1000 }, null).label, 'mixed');
  assert.strictEqual(X.holderStance({ netPct: 0.5, dh: 2, hb: 1000 }, { netPct: -2 }).label, 'mixed');
  assert.strictEqual(X.holderStance(null, null).label, '');
});
test('missing documents: no board, no throw', () => {
  assert.strictEqual(X.buildSectorMoney({}, null), null);
  assert.strictEqual(X.buildSectorMoney(null, null), null);
  const only = X.buildSectorMoney({ etfs: D.etfs }, ['XLK']);
  assert.deepStrictEqual(only.rows.map(r => r.t), ['SPY', 'XLK']);
  assert.strictEqual(only.rows[1].inst, null);
});
test('the board renders with no NaN or undefined', () => {
  const src = fs.readFileSync(path.join(__dirname, '../src/renderer/shell.js'), 'utf8').replace(/\r\n/g, '\n');
  const grab = (name) => { const i = src.indexOf(name); assert.ok(i >= 0, name); const j = name.startsWith('const ') ? src.indexOf(';\n', i) : src.indexOf('\n}\n', i); return src.slice(i, j + 2); };
  const code = ['function esc(s) { return String(s == null ? \'\' : s).replace(/&/g, \'&amp;\').replace(/</g, \'&lt;\').replace(/>/g, \'&gt;\').replace(/"/g, \'&quot;\'); }',
    'function sectionHtml(id, title, icon, items, o) { return `<sec ${id} ${title} n=${o.count}>` + o.top + \'</sec>\'; }',
    grab('function usd('), grab('const pct1 ='), grab('const signedUsd ='), grab('const STANCE_TONE ='), grab('function quarterName('), grab('function sectorMoneySectionHtml('),
    'this.render = sectorMoneySectionHtml;'].join('\n');
  for (const span of ['w20', 'inst']) {
    const ctx = { S: { sectors: { money: X.buildSectorMoney(D, null) }, prefs: { sectorMoneySpan: span } } };
    vm.runInNewContext(code, ctx);
    const h = ctx.render();
    assert.ok(!/NaN|undefined/.test(h), span);
    assert.ok(h.indexOf('data-chart="SPY"') < h.indexOf('data-chart="XLK"'), 'SPY first');
    assert.match(h, /2,735 13F holders \(\+51\)/);
    assert.match(h, /accumulating/);
    assert.match(h, /Q3 2026/);
  }
});
