'use strict';
// fed-buying.html + jh-fed-buying.js in a small fake page with made-up documents shaped like the engine's.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'fed-buying.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-fed-buying.js'), 'utf8');
const SPANS = ['0-1', '1-3', '3-7', '7-10', '10-20', '20-30'];
const row = (d, max, st, done, sector) => ({ d, time: '09:00 to 09:20 AM', settle: d, type: 'Bill Purchases', sector: sector || 'Bill 1 to 4 months', lo: '2027-01-21', hi: '2027-04-15', max, st, done, id: null });
const op = (d, bn) => ({ id: d, k: 'bill', side: 1, bn, offered: bn * 10, settle: d, closed: '09:20', cover: 10, lo: '2027-01-21', hi: '2027-04-15', test: false, items: [{ c: 'A', n: 'Bill due <Mar 18, 2027>', due: '2027-03-18', bn: bn - 1, years: 0.2, own: 5.5 }, { c: 'B', n: 'Bill due Apr 6, 2027', due: '2027-04-06', bn: 1, years: 0.3, own: null }] });
const DOC = {
  version: '1.0.0', today: '2026-12-24', last_day: { d: '2026-12-21', bought: 4.199, sold: 0, ops: [op('2026-12-21', 4.199)] },
  plan: { from: '2026-12-14', to: '2027-01-14', text: 't', amounts: { reinvest: 12.4, reserve: 10 }, total: 22.4, rows: [row('2026-12-15', 4.2, 'done', 4.2), row('2026-12-21', 4.199, 'done', 4.199), row('2027-01-05', 2.8, 'next', null, 'Bill 4 to 12 months'), row('2027-01-12', 4.199, 'ahead', null)], done: 8.399, left: 6.999, last: '2027-01-12', over: false, release: { d: '2027-01-14', said: null } },
  totals: [['period', 'This monthly plan so far', '2026-12-14', 8.4], ['month', 'This month', '2026-12-01', 20], ['ytd', 'This year', '2026-01-01', 372.34], ['y1', 'Last 12 months', '2025-12-25', 372.34], ['rmp2', 'Since reserve purchases began again', '2025-12-12', 410.4], ['all', 'Every operation on record', '2005-08-25', 6737]].map((t) => ({ id: t[0], n: t[1], from: t[2], to: '2026-12-24', bought: t[3], sold: t[0] === 'all' ? 779.8 : 0, net: 0, ops: 9, ...(t[0] === 'ytd' ? { year_ago: 38.7 } : {}) })),
  purposes: { from: '2025-12-12', to: '2026-12-11', periods: 12, reserve: 215, reinvest: 184.1, bought: 399.2 },
  periods: [{ from: '2019-08-14', to: '2019-09-13', bought: 20, sold: 0, n: 11, reinvest: 20 }, { from: '2025-12-12', to: '2026-01-14', bought: 54, sold: 0, n: 9, reinvest: 14, reserve: 40 }, { from: '2026-12-14', to: '2027-01-14', bought: 8.4, sold: 0, n: 2, reinvest: 12.4, reserve: 10, open: true }],
  owns: { d: '2026-12-16', kinds: [['total', 'All Treasuries', 4606.6], ['bills', 'Bills (a year or less)', 598.9]].map((k) => ({ id: k[0], n: k[1], bn: k[2], w1: 4.35, w4: 19, w13: -52, w52: 402.5, yoy: 9.6 })), peak: [5771.4, '2022-06-08'], share: { pct: 13.8, d: '2026-07-01', debt: 32000 } },
  years: [{ y: '2025', from: '2024-12-31', to: '2025-12-31', end: 4227, chg: -60, bought: 60, sold: 0, rolled: 700, infl: 3, due: 823, part: false }, { y: '2026', from: '2025-12-31', to: '2026-12-16', end: 4606, chg: 379, bought: 364, sold: 0, rolled: 900, infl: 3, due: 888, part: true }],
  due: { as_of: '2026-12-16', next: [], weeks: [['2026-12-28', 44, 20], ['2027-01-04', 40, 0]], d30: 215.1, d90: 529.3, d365: 1009.7, left: [] },
  issues: { limit: 70, count: 434, near: 20, bands: [0, 10, 20, 30, 40, 50, 60].map((b) => [b, 10, 100]), top: [{ c: 'X', n: 'Treasury 6.625% due Feb 15, 2027', own: 70, bn: 6.7 }], kinds: [['Bills', 9.1, 600], ['TIPS', 20.2, 280]], changed: [] },
  programmes: [{ id: 'qe1', n: 'First big purchases (QE1)', from: '2009-03-25', to: '2009-10-29', t: 'x', bought: 300, sold: 0, days: 60, big: ['2009-03-25', 7.5], own0: 474, own1: 776, spx: 30.1, spx_low: -3, spx_after: 12, y10: 0.7 }, { id: 'rmp2', n: 'Refilling bank reserves, since December 2025', from: '2025-12-12', to: null, t: 'y', bought: 410.4, sold: 0, days: 80, big: ['2026-01-05', 8], own0: 4189, own1: 4606, spx: 5, spx_low: -4, spx_after: null, y10: 0.3 }],
  tests: [{ n: 'S&P 500 over the next three months', unit: '%', halves: [{ n: '1996 to 2010', up: 2.47, n_up: 154, dn: -3.68, n_dn: 26, t: 1.7 }, { n: '2011 to now', up: 2.85, n_up: 105, dn: 3.21, n_dn: 83, t: -0.3 }], holds: false }],
  runoffs: [['2017-10-01', '2019-07-31'], ['2022-06-01', '2025-11-30']], count: { ops: 1847, first: '2005-08-25' }, notes: {}, sources: [['New York Fed', 'https://www.newyorkfed.org/']] };
const weeks = []; for (let t = Date.parse('1990-01-03'); t <= Date.parse('2026-12-16'); t += 7 * 864e5) weeks.push(new Date(t).toISOString().slice(0, 10));
const mons = []; for (let y = 2005; y <= 2026; y++) for (let m = 1; m <= 12; m++) if (y > 2005 || m > 7) mons.push(y + '-' + String(m).padStart(2, '0'));
const HIST = { d: weeks, own: weeks.map((_w, i) => 200 + i * 2), bills: weeks.map((_w, i) => (i > 700 ? i / 3 : null)), spx: weeks.map((_w, i) => 350 + i * 3), y10: weeks.map(() => 4), res: weeks.map((_w, i) => 10 + i), share: weeks.map(() => 13), left: { '0-1': weeks.map((_w, i) => (i > 700 ? 50 : null)), '1-5': weeks.map((_w, i) => (i > 700 ? 60 : null)), '5-10': weeks.map((_w, i) => (i > 700 ? 70 : null)), '10+': weeks.map((_w, i) => (i > 700 ? 80 : null)) },
  months: { m: mons, buy: Object.fromEntries(SPANS.map((k, j) => [k, mons.map((_m, i) => (i % 7 === 0 ? 0 : j + 1 + i / 100))])), sell: mons.map((_m, i) => (i === 40 ? 12 : 0)) }, days: [['2005-08-25', 1, 0], ['2008-03-07', 0, 10], ['2020-03-19', 75, 0], ['2026-12-15', 4.2, 0], ['2026-12-21', 4.199, 0]] };

function el(id) { let html = ''; const a = {}; return { id, className: '', textContent: '', value: '', hidden: false, style: {}, onclick: null, clientWidth: 1200, clientHeight: 300, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); }, getAttribute(k) { return a[k] || null; }, setAttribute(k, v) { a[k] = String(v); }, scrollIntoView() {} }; }
async function render(at, change) {
  const els = {}, doc = JSON.parse(JSON.stringify(DOC));
  if (change) change(doc);
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const files = { '/data/fed-buying.json': doc, '/data/fed-buying/history.json': HIST }, window = { addEventListener() {}, innerWidth: 1200, innerHeight: 900 };
  class Clock extends Date { constructor(...x) { if (x.length) super(...x); else super(at || '2026-12-24T17:00:00Z'); } }
  const ctx = { window, document, location: { hash: '', search: '' }, Date: Clock, Intl, Math, JSON, console, isFinite, setTimeout, clearTimeout, fetch: (u) => Promise.resolve({ ok: !!files[u], status: files[u] ? 200 : 404, json: () => Promise.resolve(JSON.parse(JSON.stringify(files[u]))) }) };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 30; i++) await new Promise((r) => setImmediate(r));
  assert.equal(document.documentElement.getAttribute('data-fb-ready'), '1', els['fb-status'] && els['fb-status'].textContent);
  return { els, api: window.JHFedBuying };
}
const count = (s, re) => (s.match(re) || []).length;

test('the page holds every element the script fills, stays black and keeps its own order', () => {
  for (const m of JS.matchAll(/(?:\$|chips|legend|bars)\('([a-z0-9-]+)'/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /html,body\{background:#000!important\}/);
  assert.match(PAGE, /data-jh-own-order/);
  assert.match(PAGE, /<body[^>]*data-jh-no-view/);
});

test('a day with no purchase says so, shows the last one, and keeps bought, owned and planned apart', async () => {
  const { els } = await render();
  const r = els['fb-read'].innerHTML, h = els['fb-hero'].innerHTML;
  assert.match(r, /The Fed bought no Treasuries today\. The last operation was Monday, Dec 21: the Fed bought \$4\.20 billion of bills, in two issues\./);
  assert.match(r, /bought \$372\.3 billion this year, against \$38\.70 billion by this date last year\. It owned \$4\.61 trillion on Dec 16, \$402\.5 billion more than a year before/);
  assert.match(r, /two more purchases through Jan 12, up to \$7\.00 billion in all\. The next is Tuesday, Jan 5, 2027, up to \$2\.80 billion of bills with 4 to 12 months left\./);
  assert.match(h, /None was scheduled for Thursday, Dec 24/);
  assert.match(h, /Bought so far[\s\S]*Owned now[\s\S]*Planned/);
  assert.match(els['fb-day'].innerHTML, /&lt;Mar 18, 2027&gt;/);
  assert.match(els['fb-method'].innerHTML, /not the Treasury’s buybacks/);
});

test('today is the visit’s own day in New York, not the day the file was written', async () => {
  let q = await render('2027-01-05T13:00:00Z');                                         // a scheduled day, before the result
  assert.match(q.els['fb-read'].innerHTML, /A purchase of up to \$2\.80 billion is scheduled today/);
  assert.match(q.els['fb-hero'].innerHTML, /Up to \$2\.80 billion<\/div><div class="t">being bought today/);
  assert.match(q.els['fb-plan-t'].innerHTML, /Today/);
  q = await render('2027-01-06T03:00:00Z');                                             // still January 5 in New York
  assert.equal(q.api.state().now.d, '2027-01-05');
  q = await render('2027-01-08T17:00:00Z');                                             // the file is late: no result is claimed
  assert.match(q.els['fb-plan-t'].innerHTML, /No result yet/);
  assert.match(q.els['fb-read'].innerHTML, /one more purchase through Jan 12/);
  q = await render('2026-12-26T17:00:00Z');
  assert.match(q.els['fb-hero'].innerHTML, /It’s the weekend/);
  q = await render('2027-01-20T17:00:00Z');                                             // past the last published line: nothing is guessed
  assert.match(q.els['fb-read'].innerHTML, /nothing more is planned until the next one comes out/);
  assert.match(q.els['fb-hero'].innerHTML, /No schedule for Jan 20 has been read yet/);
});

test('a purchase on the day itself is the headline, and a sale is called a sale', async () => {
  let q = await render('2026-12-21T17:00:00Z');
  assert.match(q.els['fb-hero'].innerHTML, /<div class="big">\$4\.20 billion<\/div><div class="t">bought today/);
  assert.match(q.els['fb-read'].innerHTML, /^<p>Today the Fed bought \$4\.20 billion of bills/);
  q = await render('2026-12-21T17:00:00Z', (d) => { d.last_day.bought = 0; d.last_day.sold = 4.199; d.last_day.ops[0].side = -1; });
  assert.match(q.els['fb-read'].innerHTML, /Today the Fed sold \$4\.20 billion/);
});

test('every chart draws, with the S&P 500 beside the holdings and a change-on-a-year view', async () => {
  const { els, api } = await render();
  assert.equal(count(els['fb-plan'].innerHTML, /data-b=/g), 4);
  assert.equal(count(els['fb-plan'].innerHTML, /stroke-dasharray/g), 2);                 // what is only planned looks planned
  assert.match(els['fb-hist'].innerHTML, /data-line="All Treasuries"/);
  assert.match(els['fb-spx'].innerHTML, /data-line="spx"/);
  assert.ok(count(els['fb-mon'].innerHTML, /data-b=/g) > 1000);
  assert.equal(count(els['fb-flow'].innerHTML, /class="m"/g), 2);
  assert.equal(count(els['fb-band'].innerHTML, /data-b=/g), 7);
  assert.equal(count(els['fb-days'].innerHTML, /data-b=/g), 2);
  assert.equal(count(els['fb-heat'].innerHTML, /<tr data-y/g), 22);
  assert.ok(els['fb-prog'].innerHTML.indexOf('S&amp;P 500') > 0 && els['fb-prog'].innerHTML.indexOf('S&amp;P 500') < els['fb-prog'].innerHTML.indexOf('10-year'));
  api.set('mode', 'yoy');
  assert.match(els['fb-spx'].innerHTML, /change on a year/);
  api.set('mode', 'level'); api.set('line', 'left');
  assert.equal(count(els['fb-hist'].innerHTML, /data-line=/g), 4);
  api.set('month', 'yoy');
  assert.ok(count(els['fb-mon'].innerHTML, /data-b=/g) > 150);
  api.set('year', '2008');
  assert.match(els['fb-days-note'].textContent, /^2008: bought \$0 and sold \$10\.00 billion on one day\./);
  api.set('per', 'all');
  assert.ok(count(els['fb-per'].innerHTML, /data-b=/g) >= 5);
});

test('a change on a year needs the reading of the year before, and money reads in words', async () => {
  const { api } = await render();
  assert.equal(JSON.stringify(api.yoy(['2025-01-01', '2025-12-31', '2026-01-07'], [10, 11, 15])), '[null,null,5]');
  assert.equal(api.usd(4606.6), '$4.61 trillion'); assert.equal(api.usd(0.152), '$152 million'); assert.equal(api.usd(-12.4), '−$12.40 billion'); assert.equal(api.usd(0), '$0');
});
