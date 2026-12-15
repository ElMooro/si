'use strict';
// jh-pro-screens3.js renders the commodity monitor and economic forecasts pages.
// Fixtures come from tests/fixtures/pro-screens3/make_fixtures.py: both engines run against made-up sources (sine waves).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const P = require('../jh-pro-screens3.js');
const F = n => JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/pro-screens3', n + '.json'), 'utf8'));
const CM = F('commodity-monitor'), CH = F('commodity-monitor-history'), EF = F('econ-forecasts'), EH = F('econ-forecasts-history');
const clean = h => assert.ok(!/NaN|undefined|Infinity|null%/.test(h), 'no broken values');
const bodyOf = h => h.slice(h.indexOf('<tbody>'));

test('the commodity board puts the S&P 500 future first, then the dollar, then each group', () => {
  const h = P.cmBoard(CM);
  clean(h);
  const b = bodyOf(h), names = [...b.matchAll(/data-cm-pick="([A-Z]+)"/g)].map(m => m[1]);
  assert.equal(names[0], 'ESUSD');
  assert.equal(names[1], 'DXUSD');
  assert.equal(names.length, CM.rows.length);
  const groups = [...b.matchAll(/class="ps-grp"><td colspan="\d+">([^<]+)</g)].map(m => m[1]);
  assert.deepEqual(groups, ['Stocks and the dollar', 'Energy', 'Metals', 'Grains', 'Softs', 'Livestock']);
  assert.ok(b.includes('ps-pin') && b.includes('ps3-range') && b.includes('rgba('));
});

test('commodity tiles, lists, years, seasons and positioning draw without gaps', () => {
  const t = P.cmTiles(CM);
  clean(t);
  assert.ok(t.includes('S&amp;P 500 future this year') && t.includes('Gold'));
  const l = P.cmLists(CM); clean(l);
  assert.equal((l.match(/class="ps-list"/g) || []).length, 3);
  const y = P.cmYears(CM); clean(y);
  const head = y.slice(0, y.indexOf('</thead>')), yrs = [...head.matchAll(/<th>(\d{4})/g)].map(m => +m[1]);
  assert.ok(yrs[0] > yrs[1] && Math.min(...yrs) === 1996, 'newest year first, back to 1996');
  assert.ok(bodyOf(y).indexOf('ESUSD') < bodyOf(y).indexOf('GCUSD'));
  const s = P.cmSeason(CM); clean(s);
  assert.equal((s.slice(0, s.indexOf('</thead>')).match(/ps3-now/g) || []).length, 1, 'this month outlined once in the header');
  const p = P.cmPositioning(CM); clean(p);
  assert.ok(p.includes('ps3-pos-track') && p.includes('3-year'));
  assert.ok(P.cmPositioning({ rows: [] }).includes('No positioning'));
});

test('the line chart handles spans, log scale, bands, forecasts and the hover readout', () => {
  const wk = CH.weekly.GCUSD.map(p => [P.dec(p[0]), p[1]]);
  const r = P.lineChart([{ pts: wk, col: '#fff', label: 'Gold' }], { width: 900, from: 2016, log: true });
  clean(r.svg);
  assert.ok(r.svg.startsWith('<svg') && r.model.x0 >= 2016);
  const txt = P.readout(r.model, 0.5);
  assert.ok(/Gold/.test(txt) && /<b>/.test(txt));
  assert.equal(P.readout(null, 0.5), '');
  assert.ok(P.lineChart([], {}).svg.includes('No figures'));
  const yb = P.yearBars(CH.year_change.CLUSD, { width: 360, from: '1996' });
  clean(yb);
  assert.ok(yb.includes('<rect') && yb.includes('change from a year before'));
  assert.equal(P.dec('2020-Q3'), 2020.5);
  assert.equal(P.dec('2020-07'), 2020.5);
  assert.equal(P.ordinal(93), '93rd');
  assert.equal(P.ordinal(11), '11th');
});

test('forecasts: tiles, the IMF table with the United States first, and its search', () => {
  const t = P.efTiles(EF); clean(t);
  assert.ok(t.includes('World growth') && t.includes('US growth') && t.includes('Fed funds') && t.includes('Recession odds') && t.includes('10-year inflation'));
  const tb = P.efTable(EF, 'NGDP_RPCH', {});
  clean(tb.html);
  const ids = [...bodyOf(tb.html).matchAll(/data-ef-area="([A-Z]+)"/g)].map(m => m[1]);
  assert.equal(ids[0], 'USA');
  assert.equal(ids[1], 'WEOWORLD');
  assert.ok(ids.indexOf('CHN') < ids.indexOf('IND') && ids.indexOf('IND') < ids.indexOf('BRA'), 'largest economies first');
  assert.ok(!tb.html.includes('revised'), 'no revision columns before a second outlook');
  const c = P.efTable(EF, 'LUR', { kind: 'countries' });
  assert.ok([...bodyOf(c.html).matchAll(/data-ef-area="([A-Z]+)"/g)].every(m => !/WEO|ADVEC|OEMDC|EURO/.test(m[1])));
  const g = P.efTable(EF, 'LUR', { kind: 'groups' });
  assert.ok(bodyOf(g.html).includes('USA') && bodyOf(g.html).includes('WEOWORLD') && !bodyOf(g.html).includes('"CHN"'));
  const q = P.efTable(EF, 'PCPIPCH', { q: 'ger' });
  assert.equal(q.n, 1);
  const lim = P.efTable(EF, 'NGDP_RPCH', { limit: 3 });
  assert.ok(lim.shown === 3 && lim.n > 3);
});

test('forecasts: revisions appear once a second outlook is held', () => {
  const E2 = JSON.parse(JSON.stringify(EF));
  E2.imf.prior_vintage_first_seen = '2026-10-14';
  E2.imf.rows[0].v.NGDP_RPCH.rev_now = 0.3;
  const tb = P.efTable(E2, 'NGDP_RPCH', {});
  clean(tb.html);
  assert.ok(tb.html.includes('revised') && tb.html.includes('+0.3'));
});

test('forecasts: history, Fed paths, longer run, forecasters and the map model', () => {
  const h = P.efHistory(EH, EF, 'CHN', 'NGDP_RPCH', { width: 900 });
  clean(h.svg);
  assert.ok(h.svg.includes('forecast') && h.model.x0 <= 1980.01 && h.model.x1 >= EF.year + 5);
  assert.ok(h.model.series.some(s => s.label === 'World') && h.model.series.some(s => s.label === 'United States'));
  const f = P.fedPaths(EF, 'ff', { width: 900, keep: 12 });
  clean(f.svg);
  assert.ok(f.svg.includes('<path') && f.model.series.filter(s => s.pts.length > 1).length === 12);
  assert.ok(/Median/.test(P.readout(f.model, 0.3)));
  const ft = P.fedTable(EF, 'ff'); clean(ft);
  assert.equal((bodyOf(ft).match(/<tr/g) || []).length, 10);
  const lr = P.fedLongRun(EF, { width: 600 }); clean(lr.svg);
  const s = P.spfChart(EF.spf.unemployment, { width: 600, from: 1996 }); clean(s.svg);
  assert.ok(s.model.x0 >= 1996);
  const m = P.missLine(EF.spf.unemployment, 1996);
  assert.ok(/missed by <b>\d+\.\d\d points<\/b>/.test(m));
  const mm = P.efMapModel(EF);
  assert.ok(mm.layers.length >= 5 && mm.countries().includes('USA') && !mm.countries().includes('WEOWORLD'));
  const v = mm.layers[0].value('USA');
  assert.ok(v && typeof v.v === 'number');
  assert.equal(mm.layers[0].value('ZZZ'), null);
});
