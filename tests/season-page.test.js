'use strict';
// season.html + jh-season.js in a small fake page, on documents the engine made from invented companies and prices.
// Khalid, 2026-12-30: "another engine and page called season which tracks stocks and etfs seasonality and how much they pump or dump during that season".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'season.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-season.js'), 'utf8');
const FIX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/season/page.json.gz'))));

function el(id) { let html = ''; const a = {}; return { id, value: '', hidden: false, style: {}, clientWidth: 700, clientHeight: 270, seen: 0, textContent: '', blur() {}, scrollIntoView() { this.seen++; }, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); }, setAttribute(k, v) { a[k] = String(v); }, getAttribute(k) { return a[k] == null ? null : a[k]; }, getBoundingClientRect() { return { left: 0, top: 0, right: 700, bottom: 270 }; } }; }
async function render(change, hash) {
  const f = JSON.parse(JSON.stringify(FIX)), els = {}; if (change) change(f);
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const window = { addEventListener() {}, innerWidth: 1440, innerHeight: 900 };
  const ctx = { window, document, location: { hash: hash || '' }, Math, JSON, Date, Object, String, console, isFinite, encodeURIComponent, decodeURIComponent, setTimeout, clearTimeout, fetch: (u) => { const d = f[u.split('?')[0].slice(1)]; return Promise.resolve({ ok: !!d, status: d ? 200 : 404, json: () => Promise.resolve(d) }); } };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  const wait = async () => { for (let i = 0; i < 40; i++) await new Promise((r) => setImmediate(r)); };
  await wait();
  const press = async (id, k) => { els[id].onclick({ target: { closest: (s) => (s === '[data-k]' ? { getAttribute: () => String(k) } : null) } }); await wait(); };
  return { els, f, press, wait, J: window.JHSeason, ready: document.documentElement.getAttribute('data-sn-ready') };
}
const count = (s, re) => (s.match(re) || []).length;
const clean = (els) => { for (const id of Object.keys(els)) assert.doesNotMatch(els[id].innerHTML + els[id].textContent, /undefined|NaN|null|\[object|Infinity/, id); };

test('the page holds every element the script fills, stays black, keeps its own order and names no private store', () => {
  for (const m of JS.matchAll(/(?:\$|chips|draw|height|W|hover)\('([a-z0-9-]+)'/g)) if (!/-$/.test(m[1])) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/); assert.match(PAGE, /html,body\{background:#000!important\}/);
  assert.match(PAGE, /data-jh-own-order/); assert.match(PAGE, /<body[^>]*data-jh-no-view/); assert.match(PAGE, /content="justhodl-season"/);
  assert.doesNotMatch(PAGE + JS, /sharadar-bank|season-bank/);
});

test('the S&P 500 is first in both lists and in the year at a glance, and the month ahead opens', async () => {
  const { els, f, J, ready } = await render(); assert.equal(ready, '1');
  assert.equal(J.state.m, f['data/season.json'].focus);
  for (const id of ['sn-up', 'sn-dn', 'sn-cal']) assert.match(els[id].innerHTML.split('<tbody>')[1].split('</th>')[0], /S&amp;P 500/, id);
  assert.equal(count(els['sn-month'].innerHTML, /<button/g), 12); assert.equal(count(els['sn-tiles'].innerHTML, /class="sn-tile"/g), 4);
  assert.equal(count(els['sn-bars'].innerHTML, /<path /g), 12);
  assert.match(els['sn-read'].innerHTML, /The S&amp;P 500 rose in \d+ of \d+/); clean(els);
});

test('pump lists hold only rises, dump lists only falls, biggest first, and "held up" is what it says', async () => {
  const { els, press, J } = await render();
  const usual = (id) => els[id].innerHTML.split('<tbody>')[1].split('</tr>').slice(1, -1).map((r) => +/<td><span class="\w+">([^<]*)%/.exec(r)[1].replace('−', '-'));
  for (const k of ['stock', 'etf']) for (let m = 1; m <= 12; m++) for (const only of ['held', 'all']) {
    await press('sn-kind', k); await press('sn-size', 'all'); await press('sn-month', m); await press('sn-only', only);
    const u = usual('sn-up'), d = usual('sn-dn');
    assert.ok(u.every((x, i) => x >= 0 && (!i || x <= u[i - 1])), k + m + 'up ' + u); assert.ok(d.every((x, i) => x <= 0 && (!i || x >= d[i - 1])), k + m + 'dn ' + d);
    if (only === 'held') assert.equal(count(els['sn-up'].innerHTML.split('</tr>').slice(2).join(''), />Held up</g), u.length);
  }
  assert.ok(J.state.m === 12); clean(els);
});

test('every view of one name works: a stock, a fund, a young one, each month, the change on the year before', async () => {
  const { els, press, J, f } = await render(), idx = f['data/season.json'].index;
  const young = idx.find((x) => x[4] < 10);
  for (const t of ['AAA3', 'XLE', young && young[0], 'S&P 500'].filter(Boolean)) {
    await J.choose(t); for (const m of [0, 5, 11]) { await press('sn-yr-m', m); for (const v of ['change', 'move']) await press('sn-yr-v', v); }
    clean(els);
  }
  assert.match(els['sn-one-head'].innerHTML, /S&amp;P 500/); assert.match(els['sn-grid-more'].innerHTML, /Show every year since 19/);
});

test('a link opens a name or a month, and a name outside the list says why', async () => {
  const a = await render(null, '#t=XLE'); assert.equal(a.J.state.t, 'XLE'); assert.ok(a.els['s-one'].seen);
  const b = await render(null, '#m=9'); assert.equal(b.J.state.m, 9); assert.match(b.els['sn-title'].textContent, /September/);
  const q = b.els['sn-q']; q.value = 'ZZZZ'; q.oninput(); assert.match(b.els['sn-hits'].innerHTML, /Not measured/);
  q.value = 'xle'; q.oninput(); assert.match(b.els['sn-hits'].innerHTML, /data-t="XLE" class="on"/);
});

test('the test and its luck count are told, and a page without them still opens', async () => {
  const { els } = await render();
  assert.match(els['sn-test-read'].innerHTML, /history had promised/); assert.match(els['sn-luck'].innerHTML, /at random/); assert.equal(count(els['sn-test'].innerHTML, /<tr/g) >= 12, true);
  const b = await render((f) => { delete f['data/season/record.json']; }); assert.equal(b.ready, '1'); clean(b.els);
  const c = await render((f) => { delete f['data/season.json']; }); assert.equal(c.ready, null); assert.match(c.els['sn-status'].textContent, /didn’t load/);
});
