'use strict';
// world-curves.html + jh-world-curves.js in a small fake page with made-up documents shaped like the engine's.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'world-curves.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-world-curves.js'), 'utf8');
const WS = ['1D', '1W', '1M', '3M', '6M', '1Y', '5Y'];
const line = (id, g, kind, s, more) => Object.assign({ id, g, kind, n: s + ' in full', s, unit: 'pts', v: 1.06, date: '2026-12-22', freq: 'D', moves: Object.fromEntries(WS.map((w) => [w, 0.4])), from: '1989-01-15', daily_from: '1991-03-01', low: [-0.5, '2003-01-01'], high: [9.1, '1989-12-15'], rank: 37, neg: false, state: 'widening', src: ['OECD'], stale: false }, more);
const LINES = [line('US2S10S', 'us', 'slope', 'US 10Y − 2Y', { cc: 'US' }), line('US3M10Y', 'us', 'slope3m', 'US 10Y − 3M', { cc: 'US', v: -0.2, neg: true, state: 'upside down' }), line('BTPBUND', 'bund', 'gap10', 'BTP − Bund 10Y', { a: 'IT', b: 'DE' }),
  line('CUSJP10', 'carry', 'gap10', 'United States − Japan 10Y', { a: 'US', b: 'JP', fx: { pair: 'USD/JPY', v: 161, date: '2026-12-22', m3: 1, y1: 3, follow: 0.55, follow5: 0.6 } }), line('DE3M10Y', 'home', 'slope3m', 'Germany 10Y − 3M', { cc: 'DE', date: '2026-11-15', freq: 'M' }),
  line('WINV', 'world', 'share', 'World: curves upside down', { unit: '%', v: 3.2, state: '1 of 31 countries', src: null })];
const months = (from, f) => { const o = []; for (let y = from; y <= 2026; y++) for (let m = 1; m <= 12; m++) if (y < 2026 || m < 12) o.push([y + '-' + String(m).padStart(2, '0'), f(o.length)]); return o; };
const wave = (i) => +(Math.sin(i / 20)).toFixed(3);
const SPARK = { s: Object.fromEntries(LINES.map((l) => [l.id, months(1989, l.id === 'WINV' ? (i) => 50 + 40 * Math.sin(i / 20) : wave)])) };
const H = (id) => ({ id, n: id, p: SPARK.s[id].map((x) => [x[0] + '-15', x[1]]), spans: [['1989-01-15', '1991-02-15', 'M'], ['1991-03-01', '2026-12-22', 'D']], joins: id === 'BTPBUND' ? [{ y: 'IT10Y', src: 'bde:D_1NBBO309', from: '1989-01-15', to: '1991-02-15' }, { y: 'IT10Y', src: 'te:italy', from: '1991-03-01', to: '2026-10-01' }, { y: 'DE10Y', src: 'riks:DEGVB10Y', from: '1987-02-09', to: '2026-12-22' }] : [],
  ...(id === 'CUSJP10' ? { fx: { pair: 'USD/JPY', p: SPARK.s[id].map((x, i) => [x[0] + '-15', 100 + i / 10]) } } : {}) });
const YIELDS = [{ cc: 'TW', n: 'Taiwan', rows: [{ t: 2, id: 'TW02Y', v: 1.46, date: '2026-12-25', from: '2005-01-07', old: 33, kind: 'auction', daily_from: '2026-12-17', low: ['2020-11-13', 0.097], high: ['2008-01-10', 2.4], ago: ['2026-01-22', 1.206] }, { t: 10, id: 'TW10Y', v: 1.92, date: '2026-12-25', from: '1994-12-15', old: 372, kind: 'avg', daily_from: '2026-12-17', low: ['2020-12-15', 0.3], high: ['1994-12-15', 7.24], ago: null }] }];
const DOC = { yields: YIELDS, version: '1.0.1', as_of: '2026-12-22', groups: [['us', 'United States'], ['bund', 'Europe against Germany'], ['cross', 'Between European countries'], ['carry', 'Carry trade'], ['home', 'Every country’s own curve'], ['world', 'The world as one']], lead: ['US2S10S', 'BTPBUND'], lines: LINES,
  names: { FR: 'France', US: 'United States', DE: 'Germany', IT: 'Italy', JP: 'Japan' }, curves: [{ cc: 'US', n: 'United States', now: [[0.25, 4.4], [2, 4.7], [10, 4.9], [30, 5.3]], ago: [[0.25, 3.6], [2, 3.5], [10, 4.1], [30, 4.8]], src: ['US Treasury'] }], count: { lines: 6, since96: 6, countries: 4 }, bands: [['2001-04', '2001-11'], ['2008-01', '2009-06']], late: [['DE3M10Y', 'x', '1999-02-15']],
  tests: { US3M10Y: [{ start: '2000-07', low: -0.6, end: '2001-03', recession: '2001-04', lead: 9, spx12: -15, open: false }, { start: '2022-11', low: -1.7, end: '2024-12', recession: null, lead: null, spx12: 12, open: false }], US2S10S: [], USNTFS: [] }, notes: {}, build_notes: ['FR10Y: riks:FRGVB10Y of 2003-12-22 reads 0.7, a misprint, left out'], read: ['The US curve is <normal>.'],
  carry: [{ a: 'US', b: 'JP', n: 'US dollar against Japanese yen', pair: 'USD/JPY', m3: 1, y1: 3, gaps: { on: ['CUSJP10', 2.6, -0.7, '2026-11-15'], y10: ['CUSJP10', 2.2, 0.1, '2026-12-22'] }, paid: { now: 6, mean: 4, won: 62, worst: [-30.5, '2008-12'], best: [40, '2013-05'], from: '1986-07', n: 480 } }],
  spx: { v: 7000, date: '2026-12-22', moves: Object.fromEntries(WS.map((w) => [w, 5])) }, sources: [['US Treasury', 'https://home.treasury.gov/']] };

function el(id) { let html = ''; const a = {}; return { id, className: '', textContent: '', value: '', hidden: false, style: {}, onclick: null, clientWidth: 1200, clientHeight: 380, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); }, getAttribute(k) { return a[k] || null; }, setAttribute(k, v) { a[k] = String(v); }, scrollIntoView() {} }; }
async function render(search) {
  const els = {}, asked = [];
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const files = { '/data/world-curves.json': DOC, '/data/world-curves/spark.json': SPARK };
  LINES.forEach((l) => { files['/data/world-curves/h/' + l.id + '.json'] = H(l.id); });
  const window = { addEventListener() {}, innerWidth: 1200, innerHeight: 900 };
  const ctx = { window, document, location: { hash: '', search: search || '' }, Date, Math, JSON, console, isFinite, setTimeout, clearTimeout, fetch: (u) => { asked.push(u); return Promise.resolve({ ok: !!files[u], status: files[u] ? 200 : 404, json: () => Promise.resolve(JSON.parse(JSON.stringify(files[u]))) }); } };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  const settle = async () => { for (let i = 0; i < 30; i++) await new Promise((r) => setImmediate(r)); };
  await settle();
  return { els, api: window.JHWorldCurves, document, asked, settle };
}

test('the page holds every element the script fills, stays black and keeps its own order', () => {
  for (const m of JS.matchAll(/(?:\$|chips)\('([a-z0-9-]+)'/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /html,body\{background:#000!important\}/);
  assert.match(PAGE, /data-jh-own-order/);
  assert.match(PAGE, /<body[^>]*data-jh-no-view/);
});

test('everything draws, and every line has a chart', async () => {
  const { els, document, asked } = await render('');
  assert.equal(document.documentElement.getAttribute('data-wc-ready'), '1', els['wc-status'].textContent);
  assert.match(els['wc-read'].innerHTML, /&lt;normal&gt;/);
  assert.equal((els['wc-tiles'].innerHTML.match(/data-mini=/g) || []).length, 2);
  assert.equal((els['wc-all'].innerHTML.match(/data-mini=/g) || []).length, 2);
  assert.match(els['wc-chart'].innerHTML, /data-line="US2S10S"/);
  assert.equal((els['wc-chart'].innerHTML.match(/class="rec"/g) || []).length, 2);
  assert.match(els['wc-years'].innerHTML, /United States[\s\S]*Germany/);
  assert.match(els['wc-shapes'].innerHTML, /data-shape="US"/);
  assert.match(els['wc-tests-note'].textContent, /after 1 of 2 turns, 9 to 9 months later/);
  assert.match(els['wc-method'].innerHTML, /2003-12-22 reads 0\.7 \(France 10-year\)/);
  assert.match(els['wc-method'].innerHTML, /Germany 10Y − 3M \(Feb 1999\)/);
  assert.deepEqual(asked.filter((u) => u.includes('/h/')), ['/data/world-curves/h/US2S10S.json']);      // only the line on the big chart is read
});

test('all lines, each with a chart, in level and in change on a year', async () => {
  const { els, api } = await render('');
  api.setGroup('all');
  assert.equal((els['wc-all'].innerHTML.match(/data-mini=/g) || []).length, LINES.length);
  api.setMode('yoy');
  assert.equal((els['wc-all'].innerHTML.match(/data-mini=/g) || []).length, LINES.length);
  assert.match(els['wc-hist-sub'].textContent, /change from a year before/);
  assert.match(els['wc-chart'].innerHTML, /data-line="US2S10S"/);
});

test('Taiwan shows every maturity, what its history is made of, and opens on the full chart', async () => {
  const { els } = await render('');
  const h = els['wc-yields'].innerHTML;
  assert.match(h, /chart\.html\?s=lib%3Aworldcurves%2FTW02Y">2-year<\/a><\/th><td>1\.46%<\/td><td>Dec 25, 2026<\/td><td>1\.21% \(Jan 2026\)<\/td><td class="wc-up">\+0\.25/);
  assert.match(h, /33 Treasury auctions, then daily/);
  assert.match(h, /10-year[\s\S]*monthly averages, then daily/);
  assert.match(els['wc-method'].innerHTML, /Taipei Exchange/);
});

test('the table puts the S&P 500 first', async () => {
  const { els, api } = await render('');
  api.setGroup('all'); api.setForm('table');
  const h = els['wc-all'].innerHTML;
  assert.ok(h.indexOf('S&amp;P 500') > 0 && h.indexOf('S&amp;P 500') < h.indexOf('data-l='));
  assert.equal((h.match(/<tr data-l=/g) || []).length, LINES.length);
});

test('an address opens its line, says where publishers hand over, and a carry line shows its currency on its own panel', async () => {
  let q = await render('?l=BTPBUND');
  assert.match(q.els['wc-chart'].innerHTML, /data-line="BTPBUND"/);
  assert.match(q.els['wc-chart-note'].innerHTML, /Italy 10-year: the Bank of Spain, from Mar 1991 Trading Economics/);
  assert.equal(q.els['wc-fx'].hidden, true);
  q = await render('?g=carry');
  assert.match(q.els['wc-fx'].innerHTML, /USD\/JPY/);
  assert.equal(q.els['wc-fx'].hidden, false);
  assert.match(q.els['wc-chart-note'].innerHTML, /USD\/JPY usually moved the same way/);
  assert.match(q.els['wc-carry'].innerHTML, /<th class="n">US dollar<\/th>[\s\S]*62%[\s\S]*−30\.5%/);
});

test('four lines at most, and percent never shares a scale with points', async () => {
  const { api, els, settle } = await render('');
  for (const k of ['BTPBUND', 'CUSJP10', 'DE3M10Y', 'US3M10Y']) await api.add(k);
  assert.equal(api.state().on.length, 4);
  assert.equal(new Set(api.state().on.map((x) => x.c)).size, 4);
  await settle();
  assert.equal((els['wc-chart'].innerHTML.match(/data-line=/g) || []).length, 4);
  await api.show('US2S10S'); await api.add('WINV');
  assert.equal(api.state().on.map((x) => x.id).join(), 'WINV');
});

test('a hole stays open and a change on a year needs the year before', async () => {
  const { api } = await render('');
  const X = (t) => (t - Date.parse('2002-01-01')) / 864e5, Y = (v) => v;
  assert.equal((api.path([['2002-01-02', 1], ['2002-02-15', 1], ['2006-02-09', 2], ['2006-02-10', 2]], X, Y, 100).match(/M/g) || []).length, 2);
  assert.equal(JSON.stringify(api.yearBack([['2025-01', 1], ['2025-03', 5], ['2026-01', 3], ['2026-02', 9]])), JSON.stringify([['2026-01', 2]]));
  const many = []; for (let i = 0; i < 9000; i++) many.push([new Date(Date.parse('1990-01-01') + i * 864e5).toISOString().slice(0, 10), i === 4321 ? 99 : 1]);
  const d = api.path(many, (t) => (t - Date.parse('1990-01-01')) / 864e5 / 20, Y, 100);
  assert.ok(d.length < 30000 && d.includes(' 99.0'));                                               // thinning never loses a spike
});

test('finding a country or a line', async () => {
  const { api, els } = await render('');
  api.find('btp-bund');
  assert.match(els['wc-all'].innerHTML, /data-l="BTPBUND"/);
  api.find('germany');
  assert.match(els['wc-all'].innerHTML, /data-l="DE3M10Y"/);
  api.find('atlantis');
  assert.match(els['wc-all'].innerHTML, /No line has that name/);
});
