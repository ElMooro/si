// Systematic flows desk (systematic-flows.html + jh-systematic-flows.js), Khalid's 2026-12-17 "build all of them":
// CTA trend positioning with trigger levels, vol-control and risk-parity exposure with forced selling if volatility jumps,
// and a flow calendar (buyback blackouts, pension rebalancing, index changes, options expiry) with dollar sizes.
// The fixture is a document written by justhodl-systematic-flows' build() (tests/fixtures/systematic-flows).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');

const R = path.join(__dirname, '..');
const M = require(path.join(R, 'jh-systematic-flows.js'));
const rd = (f) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/systematic-flows', f))).toString());
const DOC = rd('doc.json.gz');
const HIST = rd('history.json.gz');
const page = fs.readFileSync(path.join(R, 'systematic-flows.html'), 'utf8');

function clean(h, what) { assert.ok(!/undefined|NaN|\[object/.test(h), what + ' has undefined or NaN'); return h; }

test('the page lays out every section, on black, and keeps its own order', () => {
  const ids = ['sf-status', 's-lead', 'sf-lead', 's-cta', 'sf-classes', 'sf-cls', 'sf-board', 's-ladder', 'sf-ladder', 's-heat',
    'sf-hm-cls', 'sf-hm-mode', 'sf-hm', 'sf-grid-pick', 'sf-grid-mode', 'sf-grid', 's-history', 'sf-span', 'sf-chmode',
    'sf-ch-cta', 'sf-ch-ctb', 'sf-ch-model', 'sf-model-years', 'sf-cta-check', 's-vc', 'sf-vc-tiles', 'sf-ch-vc', 'sf-vc',
    's-rp', 'sf-rp', 'sf-ch-rp', 'sf-ch-rpc', 'sf-ch-rpw', 'sf-rp-check', 's-cal', 'sf-cal-pick', 'sf-cal', 's-buyback',
    'sf-ch-bb', 'sf-bb-top', 's-pension', 'sf-pen-tiles', 'sf-ch-pen', 'sf-pen-years', 's-options', 'sf-idx', 'sf-opt', 's-method', 'sf-method'];
  for (const id of ids) assert.ok(page.includes('id="' + id + '"'), id);
  assert.ok(page.indexOf('id="s-lead"') < page.indexOf('id="s-cta"') && page.indexOf('id="s-cta"') < page.indexOf('id="s-cal"'));
  assert.ok(/--bg:\s*#000\b/.test(page), 'black background');
  assert.ok(page.includes('data-jh-own-order'), 'S&P 500 first by the page itself');
  assert.ok(/Model estimates/.test(page), 'the page says these are estimates');
  assert.ok(page.includes('/jh-systematic-flows.js?v=') && page.includes('/event-desk.html#s-index'));
});

test('the CTA board covers 30 markets, S&P 500 first, with trigger levels and flows marked as estimates', () => {
  assert.equal(DOC.cta.markets[0].id, 'SPX');
  assert.ok(DOC.cta.markets.length >= 25);
  const b = clean(M.boardHtml(DOC, 'all'), 'board');
  const first = b.match(/<tr[^>]*data-mk='([^']+)'/) || b.match(/<tr[^>]*data-mk="([^"]+)"/);
  assert.equal(first[1], 'SPX');
  for (const c of ['eq', 'bd', 'fx', 'cm']) clean(M.boardHtml(DOC, c), 'board ' + c);
  clean(M.classesHtml(DOC), 'classes');
  const l = clean(M.ladderHtml(DOC), 'ladder');
  assert.ok(/estimate/.test(l));
  clean(M.leadHtml(DOC), 'lead');
});

test('the heat map strips, the year grids (level and change on a year) go back to the 1990s', () => {
  const s = clean(M.nowStripHtml(DOC, HIST, 'all', 'level'), 'strip');
  assert.ok(s.indexOf('S&amp;P 500') > 0);
  clean(M.nowStripHtml(DOC, HIST, 'all', 'yoy'), 'strip yoy');
  const g = clean(M.yearsGridHtml(DOC, HIST, 'SPX', 'level'), 'years');
  assert.ok(/199[6-9]/.test(g), 'history to the 1990s');
  clean(M.yearsGridHtml(DOC, HIST, 'SPX', 'yoy'), 'years yoy');
  clean(M.yearsGridHtml(DOC, HIST, 'cls:eq', 'level'), 'class years');
  assert.ok(HIST.cta.dates[0] <= '1997-01-01', 'CTA history starts by 1996');
});

test('vol control and risk parity say how much they would sell if volatility jumps', () => {
  const v = clean(M.vcHtml(DOC), 'vol control');
  assert.ok(/estimate/.test(v));
  assert.ok(DOC.vol_control.shocks.some(x => x.move < 0 && x.change_bn < 0), 'a fall makes vol control sell');
  const r = clean(M.rpHtml(DOC), 'risk parity');
  assert.ok(/estimate/.test(r));
  assert.ok(DOC.risk_parity.scenarios.length >= 3);
});

test('the flow calendar lists dated events with dollar sizes, and every kind filter draws', () => {
  const ev = DOC.calendar.events;
  assert.ok(ev.length >= 5);
  const kinds = new Set(ev.map(e => e.kind));
  for (const k of ['opex', 'pension', 'buyback']) assert.ok(kinds.has(k), k);
  for (let i = 1; i < ev.length; i++) assert.ok(ev[i - 1].date <= ev[i].date, 'events in date order');
  for (const k of ['all', 'opex', 'index', 'pension', 'buyback']) clean(M.eventsHtml(DOC, k), 'events ' + k);
  clean(M.buybackTopHtml(DOC), 'buybacks');
  const o = clean(M.optionsHtml(DOC), 'options');
  assert.ok(/S&amp;P 500 index \(SPX\)|S&P 500 index \(SPX\)/.test(o), 'the index chain (key SPX) shows');
  assert.ok(/Yahoo option chain/.test(o), 'the chain source is named');
  assert.ok(/tracking \$/.test(M.eventsHtml(DOC, 'index')), 'index changes show tracking money, not a flow size');
  clean(M.indexFundsHtml(DOC), 'index funds');
  clean(M.pensionTiles(DOC), 'pension');
  clean(M.methodHtml(DOC), 'method');
});

test('the line chart draws a path, hover data and both views', () => {
  const d = HIST.vol_control.dates, x = HIST.vol_control.exposure;
  const svg = clean(M.lineSvg(d, [{ name: 'Exposure', vals: x, color: '#39ff14' }], { h: 220 }), 'svg');
  assert.ok(/<path/.test(svg) || /<polyline/.test(svg));
  const y = M.yoyOf(d, x);
  assert.equal(y.length, x.length);
});
