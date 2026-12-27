'use strict';
// ai-progress.html + jh-ai-code.js in a small fake page, on a practice record made from invented results.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const R = path.join(__dirname, '..'), PAGE = fs.readFileSync(path.join(R, 'ai-progress.html'), 'utf8'), JS = fs.readFileSync(path.join(R, 'jh-ai-code.js'), 'utf8');
const FIX = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/ai-code/code-ai.json'), 'utf8'));
function el(id) { const a = {}; return { id, innerHTML: '', textContent: '', hidden: false, style: {}, clientWidth: 1100, clientHeight: 220, scrollIntoView() {}, setAttribute(k, v) { a[k] = String(v); }, getAttribute(k) { return a[k] === undefined ? null : a[k]; } }; }
async function render(change, hash) {
  const els = {}, f = JSON.parse(JSON.stringify(FIX)); if (change) change(f);
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const window = { addEventListener() {} }, ctx = { window, document, location: { hash: hash || '' }, Math, JSON, Date, Intl, console, isFinite, setTimeout, clearTimeout, fetch: () => Promise.resolve({ ok: true, json: () => Promise.resolve(f) }) };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
  assert.equal(document.documentElement.getAttribute('data-cd-ready'), '1', els['cd-status'] && els['cd-status'].textContent);
  return { els, api: window.JHAiCode, f };
}
const count = (s, re) => (s.match(re) || []).length;
const words = (els) => Object.values(els).map((e) => e.innerHTML + ' ' + e.textContent).join(' ');

test('every element the script fills is on the page, and the coding side opens from its own address', async () => {
  for (const m of JS.matchAll(/\$\('([a-z-]+)'\)/g)) assert.ok(PAGE.includes('id="' + m[1] + '"') || m[1] === 'cd-d-', m[1]);
  const a = await render(null, '#code'); assert.equal(a.els['ap-cd'].hidden, false); assert.equal(a.els['ap-mk'].hidden, true); assert.equal(a.els['tab-cd'].getAttribute('aria-selected'), 'true');
  a.api.show(false); assert.equal(a.els['ap-cd'].hidden, true);
});
test('each day says what it was, a missed one too', async () => {
  const { els, api, f } = await render();
  assert.equal(count(els['cd-days'].innerHTML, /data-day=/g), 4);
  const want = { '2026-12-27': /^It practiced 88 problems on Dec 27/, '2026-12-28': /^Something it learned proved useful on Dec 28/, '2026-12-29': /^No practice on Dec 29/, '2026-12-30': /^It practiced/ };
  for (const e of f.days) { api.open(e.day); assert.match(els['cd-say'].textContent, want[e.day]); assert.doesNotMatch(words(els), /undefined|NaN|\[object|null/, e.day); }
  api.open('2026-12-28'); assert.match(els['cd-d-use'].innerHTML, /Go<\/b>: its own solved examples<small>4 more solved, 0 lost in 4 trials<\/small><\/span><b>in use/); assert.match(els['cd-d-use'].innerHTML, /PHP<\/b>.*thrown out/); assert.match(els['cd-d-use'].innerHTML, /Java<\/b>: its helper/); assert.match(els['cd-d-did'].innerHTML, /shown to its helper.*3 of 4/);
});
test('the score is what was measured, kind by kind', async () => {
  const { els, f } = await render();
  assert.match(els['cd-s-why'].innerHTML, new RegExp('^' + f.exam.now + ' of ' + f.exam.n)); assert.equal(count(els['cd-bars'].innerHTML, /class="cd-b"/g), 13);
  assert.match(els['cd-b-say'].textContent, f.verdict === 'better' ? /^Yes/ : /^Not measurably/);
  assert.match(els['cd-b-why'].innerHTML, /In 1 kinds? its helper answers/); assert.match(els['cd-how'].innerHTML, /your September model/);
  const w = await render((d) => { d.verdict = 'worse'; }); assert.match(w.els['cd-b-say'].textContent, /^No, it does worse/);
});
test('text written by the AI is shown as text, never as page code', async () => {
  const { els } = await render(); assert.doesNotMatch(words(els), /<run>|starts <br>|a<b/); assert.match(els['cd-rules'].innerHTML, /starts &lt;br&gt;/);
});
test('a record that stopped says so', async () => { const { els } = await render((f) => { f.updated = '2026-01-01T00:00:00+00:00'; }); assert.match(els['cd-status'].textContent, /a night is missing/); });
