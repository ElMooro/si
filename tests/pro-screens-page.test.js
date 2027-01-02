'use strict';
// jh-pro-screens.js renders the cross-asset returns, currency matrix, index movers and corporate events pages.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const P = require('../jh-pro-screens.js');
const F = n => JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/pro-screens', n + '.json'), 'utf8'));
const AR = F('asset-returns'), AH = F('asset-history'), FX = F('fx-matrix'), FH = F('fx-history'), IM = F('index-movers'), IH = F('index-movers-history'), CC = F('corp-calendar');
const clean = h => assert.ok(!/NaN|undefined|Infinity/.test(h), 'no broken values');

test('returns board keeps the S&P 500 first whatever the sort', () => {
  for (const s of ['default', '1y', '1d', 'vol', 'from_high']) {
    const t = P.returnsTable(AR, s, 'all');
    clean(t);
    const first = t.indexOf('data-ar-asset=');
    assert.ok(t.slice(first, first + 30).includes('"SPY"'), s);
  }
  const bonds = P.returnsTable(AR, 'default', 'Bonds');
  assert.ok(bonds.includes('TLT') && !bonds.includes('"QQQ"'));
  const o = P.assetOrder(AR, '1y', 'all');
  const rest = o.slice(1).map(a => a.ret['1y']).filter(v => typeof v === 'number');
  assert.deepEqual(rest, rest.slice().sort((a, b) => b - a));
});

test('calendar-year table ranks every year and marks the S&P 500', () => {
  const q = P.quiltHtml(AR, 'rank');
  clean(q);
  assert.ok(q.includes('1996') && q.includes('2026') && q.includes('outline'));
  const a = P.quiltHtml(AR, 'asset');
  clean(a);
  assert.ok(a.includes('Yearly since') && a.includes('ps-pin'));
});

test('long history chart draws line and year change bars', () => {
  const s = AH.series.SPY;
  const svg = P.longSvg(s.m, s.yc, { width: 900 });
  clean(svg);
  assert.ok(svg.startsWith('<svg') && svg.includes('change from a year before'));
  assert.ok((svg.match(/<rect /g) || []).length > 100);
  assert.ok(P.longSvg(s.m, s.yc, { from: '2021-12' }).includes('<svg'));
  assert.ok(P.longSvg([], [], {}).includes('No monthly history'));
  clean(P.leadersHtml(AR, '1m'));
  clean(P.arStatus(AR));
});

test('currency strength, matrix and table put the dollar first', () => {
  const b = P.strengthBars(FX, '1m');
  clean(b);
  assert.ok(b.includes('ps-me'));
  for (const m of ['rates', '1d', '1y']) {
    const g = P.matrixHtml(FX, m);
    clean(g);
    const first = g.indexOf('<tbody><tr');
    assert.ok(g.slice(first, first + 60).includes('USD'), m);
  }
  const t = P.currencyTable(FX);
  clean(t);
  assert.ok(t.indexOf('data-fx-ccy="USD"') < t.indexOf('data-fx-ccy="EUR"'));
  clean(P.longSvg(FH.dollar_equal_weight.m, FH.dollar_equal_weight.yc, {}));
});

test('index movers show points, sectors, members and the record', () => {
  const ix = IM.indexes[0];
  for (const p of ['1d', '1w', '1m', '3m', '6m']) {
    const h = P.moverTiles(ix, p) + P.moverBars(ix, p, 10) + P.sectorBars(ix, p) + P.moverTable(ix, p, '');
    clean(h);
    assert.ok(h.includes('pts') && h.includes('ps-bars'), p);
  }
  const f = P.moverTable(ix, '1d', 'NVDA');
  assert.ok(f.includes('NVDA') && f.includes('1 members'));
  assert.ok(P.moverTiles(IM.indexes[1], '1d').includes('could not be built'));
  const r = P.moverHistory(IH, 'spx');
  clean(r);
  assert.ok(r.includes('AVGO'));
});

test('calendar lists each day, S&P 500 filter and search', () => {
  const all = P.calDays(CC, 'dividends', false, '', CC.today);
  assert.equal(all.n, 2);
  clean(all.html);
  assert.ok(all.html.indexOf('AAPL') < all.html.indexOf('ZZZ'));
  assert.equal(P.calDays(CC, 'dividends', true, '', CC.today).n, 1);
  assert.equal(P.calDays(CC, 'dividends', false, 'small', CC.today).n, 1);
  for (const k of ['earnings', 'splits', 'ipos']) clean(P.calDays(CC, k, false, '', CC.today).html);
  const h = P.calHighlights(CC);
  clean(h);
  assert.ok(h.includes('Reverse splits') && h.includes('1-for-10'));
  assert.ok(h.includes('Likely special dividends') && all.html.includes('special') && all.html.includes('5.00% of price'));
});

test('heat cells keep light text when the colour is faint', () => {
  assert.ok(P.heat(0.1, 10).includes('color:var(--txt)'));
  assert.ok(!P.heat(20, 10).includes('color:'));
});

test('pages load the shared renderer and keep their own order', () => {
  for (const [page, which] of [['asset-returns', 'asset-returns'], ['fx-matrix', 'fx-matrix'], ['index-movers', 'index-movers'], ['corp-calendar', 'corp-calendar']]) {
    const html = fs.readFileSync(path.join(__dirname, '..', page + '.html'), 'utf8');
    assert.ok(html.includes('/jh-pro-screens.js') && html.includes("mount(window, '" + which + "')"), page);
    assert.ok(html.includes('data-jh-own-order="1"') && html.includes('/sidebar.js'), page);
  }
});
