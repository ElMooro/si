// Dealer gamma (dealer-gamma.html + jh-dealer-gamma.js) and the volatility desk (vol-desk.html + jh-vol-desk.js).
// Khalid, 2026-12-17, "build all of them": item 4 (dealer gamma, vanna, charm, flip, call and put walls for the S&P 500,
// SPY, QQQ and big stocks) and item 7 (vol surface, skew, term structure, implied vs realised, premium, VIX curve).
// Fixtures are documents written by justhodl-gamma-vol (tests/fixtures/gamma-vol).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');

const R = path.join(__dirname, '..');
const FX = (n) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/gamma-vol', n + '.json.gz'))).toString());
const G = require(path.join(R, 'jh-dealer-gamma.js'));
const V = require(path.join(R, 'jh-vol-desk.js'));
const GD = FX('dealer-gamma'), GH = FX('dealer-gamma_history'), VD = FX('vol-desk'), VH = FX('vol-desk_history');
const gp = fs.readFileSync(path.join(R, 'dealer-gamma.html'), 'utf8');
const vp = fs.readFileSync(path.join(R, 'vol-desk.html'), 'utf8');

function clean(h, what) { assert.ok(!/undefined|NaN/.test(h), what + ' has undefined or NaN'); return h; }

test('both pages are on black, keep their own order and load their modules', () => {
  for (const [p, js, ids] of [[gp, '/jh-dealer-gamma.js?v=', ['dg-status', 's-lead', 'dg-lead', 's-board', 'dg-board', 's-detail', 'dg-tiles', 'dg-profile', 'dg-strikes', 'dg-expiries', 's-hist', 'dg-hist', 'dg-rules']],
    [vp, '/jh-vol-desk.js?v=', ['vd-status', 's-now', 'vd-tiles', 's-curve', 'vd-curve', 's-indexes', 'vd-indexes', 's-surface', 'vd-surface', 'vd-deltas', 'vd-smile', 'vd-term', 's-skew', 'vd-skew', 's-history', 'vd-ch-vix', 'vd-ch-vrp', 'vd-ch-yoy', 's-years', 'vd-years', 's-tests', 'vd-tests', 'vd-rules']]]) {
    for (const id of ids) assert.ok(p.includes('id="' + id + '"'), id);
    assert.ok(/--bg:\s*#000\b/.test(p) && /html,body\{background:#000\}/.test(p), 'black');
    assert.ok(p.includes('data-jh-own-order') && p.includes(js));
    assert.ok(p.includes('meta name="jh-primary-engine" content="justhodl-gamma-vol"'));
  }
});

test('dealer gamma: S&P 500 first in every view, estimates said plainly', () => {
  assert.equal(GD.underlyings[0].key, 'SP500');
  const lead = clean(G.leadHtml(GD), 'lead');
  assert.ok(lead.includes('S&amp;P 500') && lead.includes('Zero-gamma flip') && lead.includes('Call wall') && lead.includes('Put wall'));
  for (const k of ['default', 'net', 'flipaway', 'name', 'atm30']) {
    for (const d of [true, false]) {
      const b = clean(G.boardHtml(GD, k, d, 'SP500'), 'board ' + k);
      assert.ok(/<tbody><tr data-k='SP500'/.test(b), 'S&P 500 first when sorted by ' + k);
    }
  }
  assert.ok(/^<button class='dg-tile sel' data-k='SP500'/.test(G.tilesHtml(GD, 'SP500')));
  const rules = clean(G.rulesHtml(GD), 'rules');
  assert.ok(rules.includes('estimate') && rules.includes('Paid data not used'));
  assert.ok(gp.includes('estimate'));
});

test('dealer gamma: every market draws its profile, strikes, expiries and history', () => {
  for (const u of GD.underlyings) {
    clean(G.profileSvg(u), 'profile ' + u.key);
    clean(G.strikesSvg(u, 'gex'), 'strikes ' + u.key);
    clean(G.strikesSvg(u, 'oi'), 'oi ' + u.key);
    clean(G.expiriesHtml(u), 'expiries ' + u.key);
    clean(G.historyHtml(GH, u.key), 'history ' + u.key);
  }
  const sp = GD.underlyings[0];
  assert.ok(G.profileSvg(sp).includes('flip ') && G.profileSvg(sp).includes('spot '));
  assert.equal(G.money(2.5e9), '$2.50bn');
  assert.equal(G.money(-4.2e6), '−$4.2M');
});

test('vol desk: VIX first, surfaces for every market, history since 1990 with the year change', () => {
  assert.equal(VD.indexes[0].sym, 'VIX');
  const idx = clean(V.indexesHtml(VD), 'indexes');
  assert.ok(/<tbody><tr class='pin'><td class='l'><b>VIX<\/b>/.test(idx));
  clean(V.tilesHtml(VD), 'tiles');
  clean(V.curveSvg(VD), 'curve');
  assert.equal(VD.surfaces[0].key, 'SP500');
  for (const s of VD.surfaces) { clean(V.surfaceHtml(s), 'surface ' + s.key); clean(V.deltasHtml(s), 'deltas'); clean(V.termSvg(s), 'term'); clean(V.smileSvg(s), 'smile'); }
  for (const k of ['default', 'vrp', 'rr25', 'name', 'vi']) assert.ok(/<tbody><tr data-surf='SP500'/.test(clean(V.skewHtml(VD, k, true), 'skew ' + k)), 'S&P 500 first by ' + k);
  assert.ok(VH.weekly[0][0] < '1991-01-01', 'weekly record from 1990');
  assert.ok(VH.fields.includes('vix_yoy'));
  for (const sp of ['1y', '5y', '10y', '20y', 'max']) for (const [k, h] of Object.entries(V.histCharts(VH, sp))) clean(h, k + ' ' + sp);
  assert.ok(V.spanRows(VH, '1y').length < V.spanRows(VH, 'max').length);
  const y = clean(V.yearsHtml(VD.years, 'vrp'), 'years');
  assert.ok(y.includes('vs year before') && VD.years.length >= 30);
  clean(V.yearsHtml(VD.years_vix, 'vix'), 'years vix');
  const t = clean(V.testsHtml(VD), 'tests');
  assert.ok(t.includes('Backwardation') && t.includes('S&amp;P 500 next month'));
  clean(V.rulesHtml(VD), 'rules');
});

test('GO commands and the desktop menu reach both pages', () => {
  const go = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');
  for (const [id, href] of [['GEX', '/dealer-gamma.html'], ['VOLS', '/vol-desk.html'], ['VIXT', '/vol-desk.html#s-curve'], ['VSRF', '/vol-desk.html#s-surface'], ['VRP', '/vol-desk.html#s-years']])
    assert.ok(go.includes('id: "' + id + '"') && go.includes('href: "' + href + '"'), id);
  const reg = fs.readFileSync(path.join(R, 'desktop/registry.json'), 'utf8');
  assert.ok(reg.includes('page:/dealer-gamma.html|') && reg.includes('page:/vol-desk.html|'));
});
