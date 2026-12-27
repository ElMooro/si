'use strict';
// assistant.html + jh-assistant.js in a small fake page, with invented answers.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const R = path.join(__dirname, '..'), PAGE = fs.readFileSync(path.join(R, 'assistant.html'), 'utf8'), JS = fs.readFileSync(path.join(R, 'jh-assistant.js'), 'utf8');
function el(id) { const a = {}, L = {}; return { id, innerHTML: '', textContent: '', className: '', value: '', hidden: false, disabled: false, style: {}, scrollHeight: 10, scrollTop: 0, clientHeight: 10, classList: { toggle() {}, add() {}, remove() {} }, focus() {}, setAttribute(k, v) { a[k] = String(v); }, getAttribute(k) { return a[k] === undefined ? null : a[k]; }, addEventListener(k, f) { L[k] = f; }, L }; }
const STATE = { model: { name: 'Test 4B', gb: 2.7, here: true, cannot: null, stage: 'ready' }, busy: false, practice: true, learning: null, wishes: ['short answers'], chats: [{ id: 'aaaaaaaaaaaa', title: 'Gold <b>', at: 1.8e12, n: 1 }], projects: [{ id: 'bbbbbbbbbbbb', title: 'Gold report', goal: 'g', state: 'working', at: 1.8e12, step: 1, of: 3 }], test: null, days: {}, lessons: [], fixes: 0, outlets: [] };
const ANS = { kind: 'research', parts: [{ t: 'Gold fell 3% <script>x</script>.', f: [1], v: 'confirmed' }, { t: 'Dealers blame the dollar.', f: [2], v: 'unchecked' }], dropped: 1, sources: [{ t: 'Gold: $3,637', n: 'JustHodl chart', p: '/chart.html?s=GC1!', d: '2026-12-24' }, { t: 'x', n: 'Paper', p: 'javascript:alert(1)', d: '2026-12-25', web: true, v: 'unchecked' }], claims: [{ t: 'Gold rose 9%.', by: 'Bad Paper', url: 'https://bad.test/1', d: '2026-12-25', v: 'contradicted', why: 'other', own: 'Gold went from $3,700 to $3,637.', chart: 'GC1!' }], tally: { confirmed: 1, contradicted: 1, unchecked: 0 }, ms: 9000 };
async function page(state, extra = {}) {
  const els = {}, calls = [], ears = [], say = (k, v) => async (...x) => { calls.push([k, ...x]); return v; }, L = {};
  const A = state ? { state: say('state', state), on: (f) => ears.push(f), ask: say('ask', { chat: 'aaaaaaaaaaaa', n: 0, a: ANS }), chat: say('chat', { id: 'aaaaaaaaaaaa', title: 'Gold', turns: [{ q: 'Why did gold fall?', a: ANS }] }), project: say('project', extra.project), thumb: say('thumb', true), bring: say('bring', true), stop: say('stop'), projectDo: say('projectDo', true) } : undefined;
  const document = { readyState: 'complete', documentElement: el('html'), getElementById: (i) => { if (!els[i] && PAGE.includes('id="' + i + '"')) els[i] = el(i); return els[i] || null; }, querySelectorAll: () => [], querySelector: () => (state ? null : el('x')), addEventListener: (k, f) => { (L[k] = L[k] || []).push(f); } };
  const opened = [], ctx = { window: { ...(state !== undefined ? { jhDesktop: { assistant: A, openPage: (p) => opened.push(p), openChart: (s) => opened.push('chart ' + s) } } : {}) }, document, location: { hash: extra.hash || '' }, navigator: {}, Math, JSON, Date, Intl, Object, setTimeout, URL, encodeURIComponent, decodeURIComponent, console };
  vm.createContext(ctx); vm.runInContext(JS, ctx); const tick = async () => { for (let i = 0; i < 10; i++) await new Promise((r) => setImmediate(r)); }; await tick();
  const press = async (at) => { const b = { id: at.id || '', getAttribute: (k) => (at[k.replace('data-', '')] === undefined ? null : String(at[k.replace('data-', '')])), disabled: false }; for (const f of L.click) f({ target: { closest: () => b } }); await tick(); };
  return { els, calls, tell: ears[0], press, tick, opened };
}
test('every element the script fills is on the page, and it says plainly what it can’t do', async () => {
  for (const m of JS.matchAll(/\$\('([a-z-]+)'\)/g)) assert.ok(PAGE.includes('id="' + m[1] + '"') || m[1] === 'as-live' || m[1] === 'src-', m[1]);
  const { els } = await page(STATE); assert.match(els['as-col'].innerHTML, /can’t trade, spend money or send anything/); assert.match(els['as-list'].innerHTML, /Gold &lt;b&gt;/); assert.equal(els['as-status'].textContent, 'Working on a project');
});
test('little free memory is said before he asks', async () => {
  assert.match((await page({ ...STATE, model: { ...STATE.model, low: 1.1 } })).els['as-col'].innerHTML, /has 1\.1 GB of memory free just now/); assert.doesNotMatch((await page(STATE)).els['as-col'].innerHTML, /memory free/);
});
test('without its file it asks for one download, with the size, and asks nothing before that', async () => {
  const p = await page({ ...STATE, model: { ...STATE.model, here: false, stage: 'idle' } }); assert.match(p.els['as-col'].innerHTML, /Download 2\.7 GB/); await p.press({ ex: 0 }); assert.ok(!p.calls.some((c) => c[0] === 'ask')); await p.press({ do: 'bring' }); assert.ok(p.calls.some((c) => c[0] === 'bring'));
  p.tell({ type: 'state', state: { ...STATE, model: { ...STATE.model, here: false, stage: 'fetching', got: 1e9, size: 2.7e9 } } }); assert.match(p.els['as-col'].innerHTML, /1\.0 of 2\.7 GB/);
  const no = await page({ ...STATE, model: { ...STATE.model, here: false, cannot: { why: 'memory', have: 4, need: 7 } } }); assert.match(no.els['as-col'].innerHTML, /has 4 GB of memory/);
});
test('an answer shows its sources, how each web claim was tested and what was left out; page text stays text', async () => {
  const p = await page(STATE); await p.press({ ex: 4 }); assert.equal(p.calls.find((c) => c[0] === 'ask')[1].mode, 'research'); const h = p.els['as-col'].innerHTML;
  assert.match(h, /confirmed by JustHodl/); assert.match(h, /1 contradicted/); assert.match(h, /JustHodl: <b>Gold went from/); assert.match(h, /left out 1 sentence/); assert.match(h, /href="https:\/\/bad\.test\/1" target="_blank" rel="noopener noreferrer"/); assert.doesNotMatch(h, /<script>|javascript:|undefined|NaN|\[object/);
  await p.press({ open: '/chart.html?s=GC1!' }); await p.press({ open: '/crisis-score.html' }); assert.deepEqual(p.opened, ['chart GC1!', '/crisis-score.html']); await p.press({ thumb: '1', n: 0 }); assert.equal(p.calls.find((c) => c[0] === 'thumb')[1].good, true);
});
test('a project shows its steps as they come, and its report', async () => {
  const P = { id: 'bbbbbbbbbbbb', title: 'Gold report', goal: 'Report on gold', state: 'done', steps: [{ q: 'Where is gold?', a: ANS }], sum: { parts: [{ t: 'Gold is down.', f: [1] }], sources: [ANS.sources[0]] }, tally: { confirmed: 1, contradicted: 1, unchecked: 0 } };
  const p = await page(STATE, { project: P, hash: '#project=bbbbbbbbbbbb' }); assert.match(p.els['as-col'].innerHTML, /In short/); assert.match(p.els['as-col'].innerHTML, /1\. Where is gold\?/);
  const web = { t: 'Gold may rebound.', n: 'News', d: '2026-12-01', web: true, k: 'https://news.test/a', p: 'https://news.test/a', v: 'unchecked' }, q = await page(STATE, { project: { ...P, sum: { parts: [{ t: 'Gold may rebound, News says.', f: [1] }], sources: [web] } }, hash: '#project=bbbbbbbbbbbb' }); assert.match(q.els['as-col'].innerHTML, /Gold may rebound, News says\.[\s\S]{0,400}?not checked/, 'the summary says what of the web was not checked'); assert.doesNotMatch(p.els['as-col'].innerHTML, /undefined|NaN/);
});
test('what it learned, before and after its first test; outside the app it says where it lives', async () => {
  let p = await page(STATE, { hash: '#learned' }); assert.match(p.els['as-col'].innerHTML, /not yet/); assert.match(p.els['as-col'].innerHTML, /short answers/);
  p = await page({ ...STATE, test: { last: { at: 1.8e12, ok: 50, of: 62, by: { tools: [12, 16] }, miss: [{ q: 'q', why: 'no 5' }] }, first: { at: 1.7e12, ok: 47, of: 62 }, all: [] }, lessons: [{ at: 1.8e12, t: 'Learned <i>' }], outlets: [{ n: 'Paper', ok: 3, no: 1 }] }, { hash: '#learned' }); const h = p.els['as-col'].innerHTML; assert.match(h, /50 of 62/); assert.match(h, /47 of 62/); assert.match(h, /3 right, 1 wrong/); assert.match(h, /Learned &lt;i&gt;/);
  assert.match((await page(undefined)).els['as-col'].innerHTML, /lives in the Windows app/); assert.match((await page(null)).els['as-col'].innerHTML, /needs an update/);
});
