'use strict';
// em-baskets.html + jh-em-baskets.js in a small fake page with made-up documents shaped like the engine's.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'em-baskets.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-em-baskets.js'), 'utf8');
const WS = ['1D', '1W', '1M', '3M', '6M', 'YTD', '1Y'];
const mv = (v) => Object.fromEntries(WS.map((w) => [w, v]));
const side = { up: 6, down: 12, flat: 2, n: 20, best: [['Peru', 5]], worst: [['Turkey', -20]] };
const line = (id, short, pct, more) => Object.assign({ id, name: short, short, unit: pct ? 'index' : '%', pct, bad_up: !pct, date: '2026-12-22', v: pct ? 26.4 : 4.71, from: '1994-12-31', daily_from: '2008-02-01', moves: mv(pct ? -5 : 0.4), year_rank: 30, corr_spx: 0.6 }, more);
const LINES = { EMFX: line('EMFX', 'EM currencies', true, { sides: { '1W': side, '1M': side, '3M': side, '1Y': side }, dd: { now: -70 }, n: 20, missing: 0 }), EMUSD: line('EMUSD', 'EM dollar bonds', true, {}), EMXUSD: line('EMXUSD', 'EM dollar bonds without frontier', true, { sides: { '1M': side, '1Y': side } }),
  FMFX: line('FMFX', 'Frontier currencies', true, {}), FMUSD: line('FMUSD', 'Frontier dollar bonds', true, { from: '2012-01-31' }), EMSPR: line('EMSPR', 'EM spread', false, {}), FMSPR: line('FMSPR', 'Frontier spread', false, {}), FMLYLD: line('FMLYLD', 'Frontier local yield', false, { date: '2026-05-31' }) };
const pts = (from, f) => { const o = []; for (let y = from; y <= 2026; y++) for (let m = 1; m <= 12; m++) o.push([y + '-' + String(m).padStart(2, '0') + '-28', f(o.length)]); return o; };
const HIST = { s: { EMFX: { n: 'a', u: 'index', pct: true, p: pts(1995, (i) => 100 - i / 10) }, EMUSD: { n: 'b', u: 'index', pct: true, p: pts(1995, (i) => 100 + i) }, FMFX: { n: 'c', u: 'index', pct: true, p: pts(1995, (i) => 100 - i / 9) },
  FMUSD: { n: 'd', u: 'index', pct: true, p: pts(2012, (i) => 100 + 2 * i) }, SPX: { n: 'S&P 500', u: 'index', pct: true, p: pts(1993, (i) => 400 + 10 * i) }, EMBI: { n: 'g', u: '%', pct: false, p: pts(2008, () => 2) }, EMSPR: { n: 'e', u: '%', pct: false, p: pts(2008, () => 3) }, FMSPR: { n: 'f', u: '%', pct: false, p: pts(2012, () => 6) } } };
const rows = (more) => [['PER', 'Peru', 5], ['BRA', 'Brazil', 9], ['TUR', 'Turkey', -20]].map(([iso, name, v]) => Object.assign({ iso, name, moves: mv(v), in: true }, more));
const T = (v) => ({ now: true, verdict: v, early: { fall_on: 40, fall_off: 20 }, late: { fall_on: 10, fall_off: 12, next_on: 2, next_off: 3 } });
const DOC = { version: '1.0.0', as_of: '2026-12-22', bonds_as_of: '2026-12-21', read: ['Emerging currencies are down <5%.'], head: ['EMFX', 'EMUSD', 'FMFX', 'FMUSD'], order: Object.keys(LINES), lines: LINES,
  spx: { date: '2026-12-22', v: 7000, moves: mv(12) }, tests: { EMFX: { drop: T('edge'), trend: T('one period only'), year: T('no edge') } }, notes: {}, sources: [['BIS', 'https://data.bis.org/']], frontier_bond_held: ['Kenya', 'Ghana'],
  checks: [{ line: 'EMFX', against: 'CEW', months: 200, corr: 0.9, a_year: -2, b_year: -1 }, { line: 'EMSPR', against: 'EMBI', months: 200, corr: 0.9, a_now: 2.3, b_now: 2.25 }],
  members: { fx_em: rows({ ccy: 'XXX', px: 3.7, peg: null }).concat([{ iso: 'SAU', name: 'Saudi Arabia', ccy: 'SAR', peg: 'dollar', px: 3.75, moves: mv(99), in: false }]), fx_fm: [{ iso: 'WAEMU', name: 'West African monetary union', ccy: 'XOF', peg: 'euro', px: 560, moves: mv(1), in: false }],
    usd_em: rows({ y: 6, s: 2, px: 95, n: 9, low: 0, ds: mv(0.2) }), usd_fm: [{ iso: 'LBN', name: 'Lebanon', y: null, s: null, px: 25, n: 8, low: 8, moves: mv(30), ds: {}, in: true }], local_em: [], local_fm: [{ iso: 'KEN', name: 'Kenya', kind: 'bill', y: 8, ago: 10, date: '2026-05' }] } };

function el(id) { let html = ''; const a = {}; return { id, className: '', textContent: '', onclick: null, clientWidth: 1200, clientHeight: 380, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); }, getAttribute(k) { return a[k] || null; }, setAttribute(k, v) { a[k] = String(v); }, scrollIntoView() {} }; }
async function render(hash) {
  const els = {}, mounted = [];
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const files = { '/data/em-baskets.json': DOC, '/data/em-baskets/history.json': HIST };
  const window = { addEventListener() {}, JHWorldMap: { mount: (h, m) => { mounted.push(m); return {}; } } };
  const ctx = { window, document, location: { hash: hash || '' }, Date, Math, JSON, console, isFinite, setTimeout, clearTimeout, fetch: (u) => Promise.resolve({ ok: !!files[u], status: 200, json: () => Promise.resolve(JSON.parse(JSON.stringify(files[u]))) }) };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
  return { els, api: window.JHEmBaskets, document, mounted };
}

test('the page holds every element the script fills, stays black and keeps its own order', () => {
  for (const m of JS.matchAll(/(?:\$|chips)\('([a-z-]+)'/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /html,body\{background:#000!important\}/);
  assert.match(PAGE, /data-jh-own-order/);
  assert.ok(PAGE.indexOf('jh-world-map.js') < PAGE.indexOf('jh-em-baskets.js'));
});

test('everything draws, the four baskets first and the S&P 500 on top of the table', async () => {
  const { els, document, mounted } = await render('');
  assert.equal(document.documentElement.getAttribute('data-em-ready'), '1');
  assert.deepEqual([...els['em-tiles'].innerHTML.matchAll(/data-s="([A-Z]+)"/g)].slice(0, 4).map((m) => m[1]), ['EMFX', 'EMUSD', 'FMFX', 'FMUSD']);
  assert.match(els['em-read'].innerHTML, /&lt;5%/);
  assert.equal([...els['em-board'].innerHTML.matchAll(/<tr data-s="([A-Z]+)"/g)][0][1], 'SPX');
  assert.equal((els['em-chart'].innerHTML.match(/data-line=/g) || []).length, 5);
  assert.match(els['em-tests'].innerHTML, /Worked in both periods[\s\S]*Worked in one period only[\s\S]*No edge/);
  assert.match(els['em-method'].innerHTML, /data\.bis\.org/);
  assert.equal(mounted.length, 1);
});

test('levels start at 100 together and a late bond line begins on the emerging bonds line', async () => {
  const { api } = await render('');
  const q = api.drawn(), by = Object.fromEntries(q.lines.map((l) => [l.k, l.p]));
  assert.equal(q.base, '1995-01-28');
  for (const k of ['EMFX', 'EMUSD', 'FMFX', 'SPX']) assert.equal(by[k][0][1], 100, k);
  assert.deepEqual([...q.late], ['FMUSD']);
  const host = by.EMUSD.find((x) => x[0] === by.FMUSD[0][0]);
  assert.ok(Math.abs(by.FMUSD[0][1] - host[1]) < 1e-9);
});

test('change on a year compares with the same day a year before', async () => {
  const { api, els } = await render('');
  const y = api.yearBack([['2025-01-01', 10], ['2025-06-01', 20], ['2026-01-01', 15], ['2026-06-01', 10]], true);
  assert.equal(JSON.stringify(y), JSON.stringify([['2026-01-01', 50], ['2026-06-01', -50]]));
  api.setMode('yoy');
  assert.match(els['em-hist-sub'].textContent, /change from a year before/);
  api.setGroup('spreads');
  assert.equal((els['em-chart'].innerHTML.match(/data-line=/g) || []).length, 3);
});

test('members: best first, pegged last whatever they did, distress said in words', async () => {
  const { api, els } = await render('');
  const iso = () => [...els['em-members'].innerHTML.matchAll(/<tr data-iso="([A-Z]+)"/g)].map((m) => m[1]);
  assert.deepEqual(iso(), ['BRA', 'PER', 'TUR', 'SAU']);
  assert.match(els['em-members'].innerHTML, /pegged to the dollar/);
  assert.match(els['em-mem-sub'].textContent, /3 in the basket, 1 pegged/);
  api.setMembers('usd_fm');
  assert.match(els['em-members'].innerHTML, /in distress/);
  api.setMembers('local_fm');
  assert.match(els['em-mem-note'].textContent, /No free price index exists/);
});

test('a link to one basket opens it beside the S&P 500, with its countries', async () => {
  const { api } = await render('#s=FMUSD');
  assert.deepEqual(Object.keys(api.state().on).filter((k) => api.state().on[k]).sort(), ['FMUSD', 'SPX']);
  assert.equal(api.state().set, 'usd_fm');
});

test('the map reads the page document, the franc zone country by country', async () => {
  const { mounted } = await render('');
  const m = mounted[0], v = m.layers[0].value('BRA', { win: '1Y' });
  assert.equal(v.v, 9);
  assert.ok(m.countries().includes('SEN') && !m.countries().includes('WAEMU'));
  assert.equal(m.layers[2].value('LBN', {}), null);
});

test('plain words: no dashes stand in for sentences', () => {
  assert.doesNotMatch(PAGE.replace(/<title>[^<]*<\/title>/, '').replace(/<style>[\s\S]*?<\/style>/, ''), /—/);
});
