'use strict';
// money-markets.html + jh-money-markets.js in a small fake page, on a whole build from made-up figures (aws/lambdas/justhodl-money-markets/tests/run_tests.py fixture <path>).
// Khalid, 2027-01-01: "build an engine and page that track money markets. And have that in my desktop app and phone app".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'money-markets.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-money-markets.js'), 'utf8');
const FIX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/money-markets/page.json.gz'))));
const D = FIX['data/money-markets.json'];

function el(id, w) { const a = {}; return { id, innerHTML: '', textContent: '', value: '', hidden: false, style: {}, clientWidth: w, clientHeight: 300, seen: 0, addEventListener() {}, scrollIntoView() { this.seen++; }, getAttribute: (k) => (k in a ? a[k] : null), setAttribute(k, v) { a[k] = v; } }; }
async function render(change, hash, w) {
  const f = JSON.parse(JSON.stringify(FIX)), els = {}, root = el('html', w || 900); if (change) change(f);
  const document = { readyState: 'complete', documentElement: root, getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id, w || 900); return els[id] || null; }, addEventListener() {} };
  const location = { hash: hash || '' }, window = { addEventListener() {}, innerWidth: w || 1440, innerHeight: 900 };
  const ctx = { window, document, location, Math, JSON, Date, Object, String, Array, Promise, console, isFinite, setTimeout, clearTimeout, fetch: (u) => { const d = f[u.split('?')[0].slice(1)]; return Promise.resolve({ ok: !!d, status: d ? 200 : 404, json: () => Promise.resolve(d) }); } };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  const wait = async () => { for (let i = 0; i < 60; i++) await new Promise((r) => setImmediate(r)); };
  await wait();
  const press = async (id, k) => { els[id].onclick({ target: { closest: (s) => (s === '[data-k]' || s === '[data-id]' ? { getAttribute: () => String(k) } : null) } }); await wait(); };
  return { els, press, wait, J: window.JHMoneyMarkets, ready: root.getAttribute('data-mk-ready') };
}
const count = (s, re) => (s.match(re) || []).length;
const clean = (els) => { for (const id of Object.keys(els)) assert.doesNotMatch(els[id].innerHTML + els[id].textContent, /undefined|NaN|null|\[object|Infinity/, id); };

test('the page holds every element the script fills and names no private store', () => {
  for (const m of JS.matchAll(/(?:\$|chips|keys|plot|bars)\('(mk-[a-z0-9-]+)'/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /html,body\{background:#000!important\}/); assert.match(PAGE, /data-jh-own-order/); assert.match(PAGE, /jh-reskin-skip/); assert.match(JS, /jh-reskin-skip/);
  assert.doesNotMatch(PAGE + JS, /money-markets-bank|justhodl-ai-8/);
  assert.deepEqual([...PAGE.matchAll(/data-jh-sec="(\d+)"/g)].map((x) => +x[1]), [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
});

test('it draws whole, with the S&P 500 first in every list', async () => {
  for (const w of [900, 370]) {
    const { els, ready } = await render(null, '', w); assert.equal(ready, '1'); clean(els);
    for (const id of ['mk-board', 'mk-flows', 'mk-land']) assert.match(els[id].innerHTML.split('<tbody>')[1].split('</th>')[0], /S&amp;P 500/, id);
    assert.ok(els['mk-grid'].innerHTML.indexOf('S&amp;P 500') < els['mk-grid'].innerHTML.indexOf('All signs together'));
    assert.equal(count(els['mk-lamps'].innerHTML, /<button/g), 14); assert.equal(count(els['mk-tiles'].innerHTML, /<button/g), 12); assert.equal(count(els['mk-say'].innerHTML, /<dt>/g), D.read.say.length);
    for (const [id, n] of [['mk-svg', 1], ['mk-cor', 4], ['mk-curve', 5], ['mk-cp', 3], ['mk-gap', 2], ['mk-cd', 5], ['mk-res', 3], ['mk-aid', 3]]) assert.equal(count(els[id].innerHTML, /<path /g), n, id);
    assert.equal(count(els['mk-crises'].innerHTML, /<tr/g), 16); assert.equal(count(els['mk-land'].innerHTML, /<tr/g), D.abroad.length + 2);
  }
});

test('every line opens, as a figure and as a change on a year, from every start; no name is written over a chart', async () => {
  const { els, J, press, wait } = await render();
  for (const l of D.lines) for (const v of ['level', 'year']) { J.state.view = v; J.pick(l[0]); await wait(); assert.match(els['mk-name'].innerHTML, /<b>[^<]+<\/b>/, l[0]); assert.ok(count(els['mk-svg'].innerHTML, /<path d="M/g) >= 1, l[0] + ' ' + v); clean(els); }
  const c = await render((f) => { const q = f['data/money-markets/h/b6.json'] = JSON.parse(JSON.stringify(f['data/money-markets/h/b13.json'])); q.t = q.t.slice(0, 90); q.v = q.v.slice(0, 90); });
  c.J.state.view = 'year'; c.J.pick('b6'); await c.wait(); assert.match(c.els['mk-hist-note'].textContent, /not a year old/); assert.ok(count(c.els['mk-svg'].innerHTML, /<path d="M/g) === 1);
  J.pick('repo'); await wait();
  for (const s of ['1950-01-01', '1996-01-01', '2007-01-01', '2019-01-01']) { await press('mk-span', s); assert.ok(count(els['mk-svg'].innerHTML, /<path d="M/g) >= 1, s); }
  for (const id of ['mk-svg', 'mk-cor', 'mk-cp', 'mk-res', 'mk-curve']) for (const m of els[id].innerHTML.matchAll(/<text[^>]*>([^<]*)</g)) assert.match(m[1], /^[−$\d.,]|^(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/, id + ' ' + m[1]);
});

test('the chips, a link to one line, and a day without figures', async () => {
  const { els, press } = await render();
  for (const k of ['*', '!', 'Overnight', 'Treasury bills']) { await press('mk-groups', k); clean(els); }
  for (const k of ['0', '4', '*']) { await press('mk-curve-pick', k); clean(els); }
  for (const s of D.signs) { await press('mk-spike-pick', s.k); clean(els); }
  const t = await render((f) => { f['data/money-markets.json'].generated_at = '2027-01-01T21:29:32Z'; }); assert.match(t.els['mk-status'].textContent, /Jan 1, 2027, 3:29.PM Chicago time/);
  const a = await render(null, '#m=b13'); assert.equal(a.J.state.id, 'b13'); assert.equal(a.els['s-hist'].seen, 1);
  const b = await render((f) => { delete f['data/money-markets.json']; }); assert.equal(b.ready, 'error'); assert.match(b.els['mk-status'].textContent, /could not be read/);
});
