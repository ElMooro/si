'use strict';
// jh-pro-screens2.js renders the market scatter and drawdowns pages (synthetic fixtures, fake symbols).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const P = require('../jh-pro-screens2.js');
const F = n => JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/pro-screens2', n + '.json'), 'utf8'));
const MS = F('market-scatter'), AR = F('asset-risk'), AH = F('asset-risk-history');
const clean = h => assert.ok(!/NaN|undefined|Infinity/.test(h), 'no broken values');
const field = id => MS.fields.find(f => f.id === id);

test('scatter points follow the universe, sector filter and log axes', () => {
  const sp = P.scatterPoints(MS, 'pe', 'roe', { universe: 'sp' });
  const all = P.scatterPoints(MS, 'pe', 'roe', { universe: 'all' });
  assert.ok(sp.length > 20 && all.length > sp.length);
  assert.ok(sp.every(p => p.sp === 1));
  const lead = P.scatterPoints(MS, 'pe', 'roe', { universe: 'lead' });
  assert.ok(lead.length >= 1 && lead.every(p => p.lead === 1));
  const noTech = P.scatterPoints(MS, 'pe', 'roe', { universe: 'all', sectors: { Technology: true } });
  assert.ok(noTech.length < all.length && noTech.every(p => p.sector !== 'Technology'));
  const lg = P.scatterPoints(MS, 'pe', 'ret_3m', { universe: 'all', xlog: true });
  assert.ok(lg.every(p => p.x > 0));
  assert.deepEqual(P.scatterPoints(MS, 'nope', 'roe', {}), []);
});

test('scatter chart draws every point, the S&P 500 diamond and the sector medians', () => {
  const pts = P.scatterPoints(MS, 'pe', 'roe', { universe: 'all' });
  const r = P.scatterSvg(MS, pts, field('pe'), field('roe'), { width: 900, xlog: true, spx: MS.spx.values, sectorMed: MS.sector_medians, hl: 'T005' });
  clean(r.svg);
  assert.ok(r.svg.startsWith('<svg') && r.svg.includes('S&amp;P 500') && r.svg.includes('log scale'));
  assert.equal(r.coords.length, pts.length);
  assert.equal((r.svg.match(/<circle /g) || []).length, pts.length);
  assert.ok((r.svg.match(/<rect /g) || []).length >= 3, 'sector medians');
  assert.ok(r.quad && r.quad.tr + r.quad.tl + r.quad.br + r.quad.bl === pts.length);
  const c = r.coords[0];
  assert.equal(P.nearest(r.coords, c[0], c[1]), c[3]);
  assert.equal(P.nearest(r.coords, -500, -500), null);
  const phone = P.scatterSvg(MS, pts, field('ret_3m'), field('pt_upside'), { width: 360, spx: MS.spx.values, size: false });
  clean(phone.svg);
  assert.ok(P.scatterSvg(MS, [], field('pe'), field('roe'), {}).svg.includes('No company'));
});

test('tables put the S&P 500 first, then the leaders in their order', () => {
  const pts = P.scatterPoints(MS, 'pe', 'roe', { universe: 'all' });
  const t = P.scatterTable(MS, pts, field('pe'), field('roe'), '', 50);
  clean(t.html);
  const body = t.html.slice(t.html.indexOf('<tbody>'));
  assert.ok(body.indexOf('S&amp;P 500') < body.indexOf('chart.html'));
  const first = body.match(/symbol=(T\d+)/g).slice(0, 3).map(s => s.slice(7));
  const leaders = MS.rows.filter(r => r[5]).map(r => r[0]).filter(t2 => pts.some(p => p.t === t2));
  assert.deepEqual(first.slice(0, leaders.length), leaders.slice(0, 3));
  assert.ok(t.shown <= 50 && t.n === pts.length);
  const f = P.scatterTable(MS, pts, field('pe'), field('roe'), 't00', 50);
  assert.ok(f.n >= 1 && f.n < pts.length);
  const s = P.sectorMedianTable(MS, field('pe'), field('roe'));
  clean(s);
  assert.ok(s.indexOf('S&amp;P 500') < s.indexOf('ps-dot'));
  clean(P.fieldOptions(MS, 'pe'));
  clean(P.sectorLegend(MS, pts, { Energy: true }));
});

test('field formatting keeps the units', () => {
  assert.equal(P.fmtField(field('pe'), 21.456), '21.5×');
  assert.equal(P.fmtField(field('ret_3m'), -4.2), '−4.2%');
  assert.equal(P.fmtField(field('roe'), 31.24), '31.2%');
  assert.equal(P.fmtField(field('mcap'), 3520), '$3.52T');
  assert.equal(P.fmtField(field('mcap'), 12.3), '$12.3B');
  assert.equal(P.fmtField(field('pe'), null), '–');
  assert.equal(P.axisLab(field('roe'), 100), '100%');
  assert.equal(P.axisLab(field('ret_3m'), 20), '+20%');
  assert.equal(P.axisLab(field('pe'), 31.62), '32×');
  const lt = P.logTicks(Math.log10(4), Math.log10(300));
  assert.deepEqual(lt.map(v => Math.round(Math.pow(10, v))), [5, 10, 20, 50, 100, 200]);
  const ticks = P.niceTicks(0, 97, 5);
  assert.ok(ticks.length >= 4 && ticks[0] === 0);
});

test('drawdown screens put the S&P 500 first and draw its declines', () => {
  assert.equal(AR.assets[0].sym, 'SPY');
  const tiles = P.ddTiles(AR);
  clean(tiles);
  assert.ok(tiles.includes('Worst since 1996') && tiles.includes('Declines of 10% or more'));
  for (const s of ['date', 'depth']) { const d = P.declineTable(AR, s); clean(d); assert.ok(d.includes('ps-ddbar')); }
  const deep = P.declineTable(AR, 'depth');
  const depths = [...deep.matchAll(/<\/span> (−?-?[\d.]+)%/g)].map(m => +m[1]);
  assert.deepEqual(depths, depths.slice().sort((a, b) => a - b));
  for (const g of ['all', 'Bonds', 'Crypto']) {
    const b = P.ddBoard(AR, g);
    clean(b);
    const i = b.indexOf('data-dd-asset=');
    assert.ok(b.slice(i, i + 25).includes('"SPY"'), g);
  }
  const uw = P.underwaterSvg(AH, 'SPY', { width: 900, declines: AR.spx.declines });
  clean(uw);
  assert.ok(uw.startsWith('<svg') && uw.includes('<path') && uw.includes('high'));
  clean(P.underwaterSvg(AH, 'BTCUSD', { width: 360, from: '2021-12' }));
  assert.ok(P.underwaterSvg(AH, 'XXX', {}).includes('No drawdown history'));
  assert.ok(P.yearChangeSvg([['2024-01', 5], ['2024-02', -3], ['2024-03', 8]], {}).includes('change from a year before'));
});

test('risk against return and the daily-move charts', () => {
  for (const w of ['1y', '3y', '5y', '10y']) {
    const s = P.riskSvg(AR, w, { width: 900 });
    clean(s);
    assert.ok(s.includes('S&amp;P 500') || s.includes('No asset'), w);
    const t = P.riskTable(AR, w);
    clean(t);
    assert.ok(t.indexOf('"ps-pin"') < t.indexOf('</tr><tr class=""'), w);
  }
  const mv = AR.spx.moves;
  const h = P.movesSvg(mv, { width: 900 });
  clean(h);
  assert.equal((h.match(/<rect /g) || []).length, mv.bins.length);
  assert.ok(h.includes('last day'));
  const y = P.bigDaysSvg(mv, { width: 380 });
  clean(y);
  assert.equal((y.match(/<rect /g) || []).length, mv.years.length * 4);
});

test('pages load the module, mount the right screen and keep the shared look', () => {
  for (const [page, which] of [['market-scatter', 'market-scatter'], ['drawdowns', 'drawdowns']]) {
    const html = fs.readFileSync(path.join(__dirname, '..', page + '.html'), 'utf8');
    assert.ok(html.includes('/jh-pro-screens2.js') && html.includes("mount(window, '" + which + "')"), page);
    assert.ok(html.includes('/jh-pro-screens.css') && html.includes('id="ps-status"') && html.includes('id="ps-sources"'), page);
    assert.ok(html.includes('data-jh-own-order="1"'), page);
  }
});
