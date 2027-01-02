'use strict';
// ai-progress.html + jh-ai-progress.js in a small fake page, on a diary made from invented results.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const R = path.join(__dirname, '..'), PAGE = fs.readFileSync(path.join(R, 'ai-progress.html'), 'utf8'), JS = fs.readFileSync(path.join(R, 'jh-ai-progress.js'), 'utf8');
const FIX = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/ai-progress/progress.json'), 'utf8'));
function el(id) { const a = {}; return { id, innerHTML: '', textContent: '', hidden: false, style: {}, clientWidth: 1100, clientHeight: 250, scrollIntoView() {}, setAttribute(k, v) { a[k] = String(v); }, getAttribute(k) { return a[k] === undefined ? null : a[k]; } }; }
async function render(change, hash) {
  const els = {}, f = JSON.parse(JSON.stringify(FIX)); if (change) change(f);
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const window = { addEventListener() {} }, ctx = { window, document, location: { hash: hash || '' }, Math, JSON, Date, Intl, console, isFinite, setTimeout, clearTimeout, innerWidth: 1200, innerHeight: 900, fetch: (u) => Promise.resolve({ ok: true, json: () => Promise.resolve(u === '/data/market-ai.json' ? { notes: { held: [{ words: 'The VIX above 40: the S&P 500 higher', verdict: 'held_thin', events: 6 }] } } : f) }) };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
  assert.equal(document.documentElement.getAttribute('data-ap-ready'), '1', els['ap-status'] && els['ap-status'].textContent);
  return { els, api: window.JHAiProgress, f };
}
const count = (s, re) => (s.match(re) || []).length;
const words = (els) => Object.values(els).map((e) => e.innerHTML + ' ' + e.textContent).join(' ');

test('every element the script fills is on the page; black, own order, no engine view', () => {
  for (const m of JS.matchAll(/\$\('([a-z-]+)'\)/g)) assert.ok(m[1] === 'ap-' || PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /html,body\{background:#000!important\}/); assert.match(PAGE, /data-jh-own-order/); assert.match(PAGE, /<body[^>]*data-jh-no-view/);
});
test('every day since the first is there, and each says honestly what it was', async () => {
  const { els, api, f } = await render();
  assert.equal(count(els['ap-days'].innerHTML, /data-day=/g), 6);
  const want = { '2026-12-24': /^Its first lessons/, '2026-12-25': /^It learned nothing on Dec 25/, '2026-12-26': /^It learned nothing useful on Dec 26/, '2026-12-27': /^No lesson on Dec 27/, '2026-12-28': /^It learned something useful on Dec 28/, '2026-12-29': /^It learned nothing useful on Dec 29/ };
  for (const e of f.days) { api.open(e.day); assert.match(els['ap-say'].textContent, want[e.day]); assert.doesNotMatch(words(els), /undefined|NaN|\[object|null/, e.day); }
  api.open('2026-12-25'); assert.match(els['ap-why'].innerHTML, /4 times.*without reading your notes/); assert.match(els['ap-new'].innerHTML, /Nothing that day/);
  api.open('2026-12-26'); assert.match(els['ap-new'].innerHTML, /none new/); assert.match(els['ap-kept'].innerHTML, /yesterday’s versions stay/);
});
test('a useful day names what got better, what passed and what was refused, with the reason', async () => {
  const { els, api } = await render(); api.open('2026-12-28');
  assert.match(els['ap-why'].innerHTML, /S&amp;P 500 swings.*did better on its exam.*passed, but on few cases/);
  assert.match(els['ap-new'].innerHTML, /Videos written out in your notes<small>1 in all, 4,200 new words/);
  assert.match(els['ap-kept'].innerHTML, /2\.7%/); assert.match(els['ap-kept'].innerHTML, /as good as the ones before/);
  assert.match(els['ap-out'].innerHTML, /its exam was worse: 15\.1 against 15\.0/); assert.match(els['ap-out'].innerHTML, /didn’t work in history/);
});
test('the running total and the comparison with the first day never claim more than was measured', async () => {
  const { els } = await render();
  assert.equal(count(els['ap-tiles'].innerHTML, /class="ap-t"/g), 8); assert.match(els['ap-tiles'].innerHTML, /4 of 6/); assert.match(els['ap-tiles'].innerHTML, /1 missed/);
  assert.match(els['ap-b-say'].textContent, /^Not measurably, so far/); assert.match(els['ap-line'].innerHTML, /<path d="M/); assert.equal(count(els['ap-models'].innerHTML, /<tr>/g), 8);
  assert.match(els['ap-held'].innerHTML, /On trial now: 1 idea .*VIX above 40.*passed, but on few cases/);
  const g = await render((f) => { f.live = { spx_up_28: { days: 600, miss: .1 } }; f.live_first = { spx_up_28: { first: .15, days: 600 } }; });
  assert.match(g.els['ap-b-say'].textContent, /^Yes/);
});
test('a diary that stopped says so', async () => { const { els } = await render((f) => { f.updated = '2026-01-01T00:00:00+00:00'; }); assert.match(els['ap-status'].textContent, /a lesson is missing/); });
