'use strict';
// The repo, reverse repo and swaps parts of fed-buying.html (jh-fed-money.js) in a small fake page with made-up documents shaped like the engine's.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const PAGE = read('fed-buying.html'), KIT = read('jh-fed-buying.js'), JS = read('jh-fed-money.js');
const add = (d, n) => new Date(Date.parse(d) + n * 864e5).toISOString().slice(0, 10);
const lev = (bn, o) => ({ d: '2026-12-16', bn, w1: 1, w4: 0, w13: -2, w52: 5, ago: bn - 5, peak: [586.12, '2008-12-04'], first: '1996-06-26', ...o });
const DOC = {
  version: '1.1.0', today: '2026-12-24', as_of: { weekly: '2026-12-16', repo: '2026-12-24', rrp: '2026-12-24', swaps: '2026-12-16' },
  repo: { day: { d: '2026-12-24', bn: 0, rate: 4.25, n: 2, before: null, year_ago: { d: '2025-12-24', bn: 0.503 }, real: { d: '2026-12-18', bn: 1.0 } }, total: lev(0.002, { peak: [495.7, '2020-03-17'] }), foreign: lev(0.001, { peak: [60, '2023-03-22'] }) },
  rrp: { day: { d: '2026-12-24', bn: 0.85, rate: 4, n: 1, before: null, year_ago: { d: '2025-12-24', bn: 4.8 } }, total: lev(339.458, { peak: [2676.7, '2023-04-12'] }), others: lev(9.87, { peak: [2553.716, '2022-12-30'] }), foreign: lev(329.588, { peak: [420, '2024-09-11'] }) },
  swaps: { open: 0.3465, now: [['European Central Bank', 0.3465, '2026-12-17', '2027-01-07', 4.39]], total: lev(0.114, { ago: 0.089 }), banks: [{ n: 'European Central Bank', now: 0.3465, peak: [313.8, '2008-12-10'], lent: 8840, times: 1097, last: ['2026-12-16', 0.3465] }, { n: 'Bank <of> Japan', now: 0, peak: [225.8, '2020-05-27'], lent: 1040, times: 466, last: ['2026-12-15', 0.002] }], sept2001: [['2001-09-12', 5.4], ['2001-09-13', 19.547], ['2001-09-14', 9.315]], bonds: [['2020', 0.1, 2, '2020-12-01'], ['2021', 0.1, 51.75, '2021-12-01']], foreign: { n: 48, biggest: 0.000051, last: '2026-11-18' } },
  episodes: [{ id: 'gfc', n: 'Financial crisis', from: '2007-08-09', to: '2009-12-31', t: 'Banks abroad ran short of dollars.', spx: -25.5, spx_low: -56.8, repo: [190, '2008-09-18'], rrp: [107.8, '2008-10-15'], rrp_o: [26, '2008-09-26'], swaps: [586.12, '2008-12-04'], repo_f: null }, { id: 'y2k', n: 'Year 2000 changeover', from: '1999-10-01', to: '2000-02-29', t: 'x', spx: 6.5, spx_low: -9.2, repo: [140.64, '1999-12-31'], rrp: [33.7, '1999-12-29'], rrp_o: null, swaps: null, repo_f: null }],
  years: [{ y: '1996', repo: [5.1, 4.2, 14.1, '1996-03-31'], rrp: [9, 9, 12, '1996-07-03'], rrp_o: null, swaps: null }, { y: '2014', repo: [0, 0, 0, '2014-01-01'], rrp: [509.8, 240.5, 509.8, '2014-12-31'], rrp_o: [396.7, 137.8, 396.7, '2014-12-31'], swaps: [1.53, 0.3, 1.53, '2014-12-31'] }, { y: '2026', repo: [0, 0.38, 41.67, '2026-11-30'], rrp: [339.46, 333.7, 373.7, '2026-08-19'], rrp_o: [9.87, 2.29, 26.9, '2026-06-30'], swaps: [0.11, 0.12, 0.48, '2026-01-02'] }],
  checks: { repo: { weeks: 1376, same: 1370, off: [] }, rrp: { weeks: 1253, same: 1253, off: [] }, swaps: { weeks: 1253, same: 1253, off: [] } }, notes: {} };
const d = ['1995-12-31', '1996-03-31']; for (let t = '1996-06-26'; t <= '2026-12-16'; t = add(t, 7)) d.push(t);
const wk = (f) => d.map((x, i) => (i < 2 ? null : f(i, x)));
const sw = wk((i, x) => (x < '2002-12-18' ? null : x > '2008-10-01' && x < '2009-06-01' ? 500 : 0.1));
const days = { d: [], repo: [], rrp: [], sw: [], lent: [], taken: [], rate: [], rrate: [], n: [] };
for (let t = '2000-07-07'; t <= '2026-12-24'; t = add(t, 1)) { if (new Date(t).getUTCDay() % 6 === 0) continue; days.d.push(t); days.repo.push(t === '2020-03-17' ? 495.7 : t.startsWith('2015') ? 0 : 0.5); days.rrp.push(2); days.sw.push(t < '2007-12-17' ? 0 : 0.3); days.lent.push(0.5); days.taken.push(2); days.rate.push(4.25); days.rrate.push(4); days.n.push(3); }
const HIST = { d, spx: d.map((_x, i) => 600 + i * 4), repo: d.map((_x, i) => 10 + (i % 5)), repo_f: wk((_i, x) => (x < '2002-12-18' ? null : 0)), rrp: wk((i) => 20 + i), rrp_o: wk((i) => 5 + i), rrp_f: wk(() => 15), sw, net: wk((i) => 10 - i), by: { ECB: sw, BOJ: wk(() => 0), BOE: wk(() => 0), SNB: wk(() => 0), OTH: wk(() => 0) }, days };

function el(id) { let html = ''; const a = {}; return { id, className: '', textContent: '', value: '', hidden: false, style: {}, clientWidth: 1200, clientHeight: 300, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); }, getAttribute(k) { return a[k] || null; }, setAttribute(k, v) { a[k] = String(v); }, scrollIntoView() { a.seen = '1'; } }; }
async function render(o = {}) {
  const els = {}, doc = JSON.parse(JSON.stringify(DOC)); if (o.change) o.change(doc);
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const files = { '/data/fed-buying/money.json': o.gone ? null : doc, '/data/fed-buying/money-history.json': HIST, '/data/repo-lab.json': o.lab || null };
  class Clock extends Date { constructor(...x) { if (x.length) super(...x); else super(o.at || '2026-12-24T17:00:00Z'); } }
  const window = { addEventListener() {}, innerWidth: 1200, innerHeight: 900 };
  const ctx = { window, document, location: { hash: o.hash || '', search: '' }, Date: Clock, Intl, Math, JSON, console, isFinite, setTimeout, clearTimeout, fetch: (u) => Promise.resolve({ ok: !!files[u], status: files[u] ? 200 : 404, json: () => Promise.resolve(JSON.parse(JSON.stringify(files[u]))) }) };
  vm.createContext(ctx); vm.runInContext(KIT, ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 40; i++) await new Promise((r) => setImmediate(r));
  if (!o.gone) assert.equal(document.documentElement.getAttribute('data-fm-ready'), '1', els['fb-money-read'].textContent);
  return { els, api: window.JHFedMoney };
}

test('the page holds every element the parts fill, and loads the kit before them', () => {
  const ids = [...JS.matchAll(/(?:\$|chips|legend|bars)\('([a-z0-9-]+)'/g)].map((m) => m[1]).filter((x) => !x.endsWith('-'));
  for (const k of ['net', 'repo', 'rrp', 'swaps']) for (const s of ['', '-line', '-mode', '-range', '-key', '-spx', '-note']) ids.push('fm-' + k + s);
  for (const k of ['repo', 'rrp', 'swaps']) for (const s of ['-year', '-days', '-days-note']) ids.push('fm-' + k + s);
  for (const i of ids) assert.ok(PAGE.includes('id="' + i + '"'), i);
  assert.ok(PAGE.indexOf('/jh-fed-buying.js') < PAGE.indexOf('/jh-fed-money.js') && PAGE.includes('/jh-fed-money.js'));
  for (const h of ['s-repo', 's-rrp', 's-swaps']) assert.ok(PAGE.includes('<section id="' + h + '"'), h);
  assert.match(PAGE, /href="\/repo\.html">Repo market/);
});

test('the three cards say what was lent, what was parked and what is out', async () => {
  const { els } = await render(), h = els['fb-money'].innerHTML;
  assert.match(h, /Repo: cash the Fed lends<\/div><div class="big">\$0<\/div><div class="t">lent today<\/div><div class="s">No bank or dealer asked for cash at the Fed’s 4\.25%/);
  assert.match(h, /Last over \$1 billion, Dec 18<\/span><b>\$1\.00 billion/);
  assert.match(h, /\$850 million<\/div><div class="t">taken in today<\/div><div class="s">From one lender, paid 4\.00%\. Foreign central banks keep another \$329\.6 billion there \(Dec 16\)/);
  assert.match(h, /\$347 million<\/div><div class="t">out now<\/div><div class="s">European Central Bank, \$347 million until Jan 7, 2027 at 4\.39%/);
  assert.match(els['fb-money-read'].textContent, /Neither of the Fed’s two lending tools is in real use.*Money funds have almost emptied theirs/);
  const q = await render({ change: (x) => { x.repo.day.bn = 74.6; x.swaps.now = []; x.swaps.open = 0; x.rrp.others.bn = 400; } });
  assert.match(q.els['fb-money'].innerHTML, /Banks and dealers borrowed it against bonds at 4\.25%[\s\S]*No foreign central bank has dollars out/);
  assert.match(q.els['fb-money-read'].textContent, /tools are in use: \$74\.60 billion in repo and \$0 in swaps.*still keep \$400\.0 billion there/);
});

test('an operation held after the morning run comes from the repo page’s evening list, with nothing made up beside it', async () => {
  const lab = { ops: [['2026-12-24', 0, 0, 0, 0.85, 1, 9, 4.25], ['2026-12-28', 2, 0, 1.5, 6.2, 4, 9, 4.25]] };
  const { els, api } = await render({ lab, at: '2026-12-29T14:00:00Z' }), h = els['fb-money'].innerHTML;
  assert.match(h, /\$3\.50 billion<\/div><div class="t">lent Monday, Dec 28/);
  assert.match(h, /\$6\.20 billion<\/div><div class="t">taken in Monday, Dec 28<\/div><div class="s">From four lenders/);
  assert.equal(api.state().doc.repo.day.year_ago, null);
  assert.equal(api.fresher({ ops: [['2026-12-01', 9, 0, 0, 9, 9, 0, 9]] }), false);
  assert.equal(api.fresher(null), false);
});

test('every chart has its level and its change on a year, with the S&P 500 under it', async () => {
  const { els, api } = await render();
  for (const k of ['net', 'repo', 'rrp', 'swaps']) {
    assert.match(els['fm-' + k].innerHTML, /data-line/, k); assert.match(els['fm-' + k + '-spx'].innerHTML, /data-line="spx"/, k); assert.doesNotMatch(els['fm-' + k].innerHTML, /NaN|undefined|Infinity/, k);
    assert.match(els['fm-' + k + '-mode'].innerHTML, /Level[\s\S]*Change on a year/, k); assert.match(els['fm-' + k + '-note'].textContent, /Shaded/, k);
    for (const range of ['all', '1996', '20', '10', '5', '2']) for (const mode of ['yoy', 'level']) { api.set(k, { mode, range }); assert.match(els['fm-' + k].innerHTML, /data-line/, k + mode + range); assert.doesNotMatch(els['fm-' + k].innerHTML + els['fm-' + k + '-spx'].innerHTML, /NaN|undefined|Infinity/, k + mode + range); }
  }
  api.set('rrp', { mode: 'yoy', line: 'both' }); assert.match(els['fm-rrp-key'].innerHTML, /Money funds, banks and dealers[\s\S]*Foreign central banks/); assert.match(els['fm-rrp-spx'].innerHTML, /S&amp;P 500, change on a year/);
  api.set('repo', { line: 'repo_f' }); assert.match(els['fm-repo-note'].textContent, /since April 2020/);
  api.set('repo', { line: 'repo' }); assert.match(els['fm-repo-note'].textContent, /end of 1945.*highest single day was \$495\.7 billion on Mar 17, 2020/);
  assert.match(els['fm-swaps-note'].textContent, /\$19\.55 billion at the most on September 13/);
});

test('a year ago is the week 52 weeks before, and a missing one stays missing', async () => {
  const { api } = await render();
  const q = api.yoy(['2025-12-17', '2025-12-24', '2026-12-16', '2026-12-23'], [5, 7, 6, null]);
  assert.deepEqual([...q], [null, null, 1, null]);
  assert.deepEqual([...api.yoy(['2025-12-17', '2026-12-16'], [4, 6], true)], [null, 50]);
});

test('the day by day part keeps to the chosen year', async () => {
  const { els, api } = await render();
  assert.match(els['fm-repo-year'].innerHTML, /<option selected>2026<\/option>[\s\S]*<option>2000<\/option>$/);
  assert.match(els['fm-swaps-year'].innerHTML, /<option>2007<\/option>$/);
  api.set('repo', { year: '2020' }); assert.match(els['fm-repo-days-note'].textContent, /2020: Still lent on \d+ of \d+ working days.*highest was \$495\.7 billion on Mar 17/);
  api.set('repo', { year: '2015' }); assert.match(els['fm-repo-days-note'].textContent, /2015: nothing all year/);
  api.set('repo', { year: '2000' }); assert.match(els['fm-repo-days-note'].textContent, /starts on July 7, 2000/);
});

test('the tables: levels, central banks, scares and every number, by year, month and week', async () => {
  const { els, api } = await render();
  assert.match(els['fb-levels'].innerHTML, /Reverse repo<\/th><td><b>\$339\.5 billion/); assert.match(els['fb-levels-note'].textContent, /1,253 of 1,253 weeks for reverse repo.*1,370 of 1,376 for repo/);
  assert.match(els['fm-banks'].innerHTML, /Bank &lt;of&gt; Japan/); assert.match(els['fm-banks-note'].textContent, /48 times, never above \$51,000.*\$51\.75 billion of delivery dates moved in 2021/);
  assert.match(els['fm-times'].innerHTML, /Financial crisis[\s\S]*\$586\.1 billion/); assert.match(els['fm-times'].innerHTML, /no figure/);
  let h = els['fm-num'].innerHTML;
  assert.match(h, /S&amp;P 500[\s\S]*colspan="4">Repo<[\s\S]*colspan="4">Reverse repo<[\s\S]*colspan="4">Swaps</);
  assert.match(h, /2014<\/th>(?:<td[^>]*>[^<]*<\/td>){2}<td class="v a">0<\/td><td>0<\/td><td>0<\/td><td>–<\/td>/);      // a year of nothing has no highest day
  assert.match(h, /41\.7<\/td><td>Nov 30<\/td>/);
  assert.match(api.csv(api.table()), /^Year,S&P 500,Change,"Repo, end","Repo, average","Repo, highest","Repo, on"/);
  api.grain('month', true); h = els['fm-num'].innerHTML;
  assert.match(h, /Dec 16, 2026<\/th>/); assert.match(h, /Dec 31, 1995<\/th>/); assert.match(els['fm-num-note'].textContent, /back to 1945/); assert.equal(els['fm-more'].hidden, true);
  api.grain('week'); assert.equal(els['fm-more'].hidden, false); assert.equal(els['fm-more'].textContent, 'Show all ' + d.length.toLocaleString('en-US'));
  for (const g of ['year', 'month', 'week']) { api.grain(g, true); assert.doesNotMatch(els['fm-num'].innerHTML, /NaN|undefined/, g); const t = api.table(); assert.ok(t.rows.every((r) => r.length === t.head.length), g); }
});

test('a link to one part lands on it, and a lost file is said plainly', async () => {
  const { els } = await render({ hash: '#s-swaps' });
  assert.equal(els['s-swaps'].getAttribute('seen'), '1');
  const q = await render({ gone: true });
  assert.match(q.els['fb-money-read'].textContent, /could not be read .*404.*Reload/);
});
