'use strict';
// ai-progress.html + jh-ai-code.js in a small fake page, on a practice record made from invented results.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const R = path.join(__dirname, '..'), PAGE = fs.readFileSync(path.join(R, 'ai-progress.html'), 'utf8'), JS = fs.readFileSync(path.join(R, 'jh-ai-code.js'), 'utf8');
const FIX = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/ai-code/code-ai.json'), 'utf8'));
function el(id) { const a = {}; return { id, innerHTML: '', textContent: '', hidden: false, style: {}, clientWidth: 1100, clientHeight: 220, scrollIntoView() {}, setAttribute(k, v) { a[k] = String(v); }, getAttribute(k) { return a[k] === undefined ? null : a[k]; } }; }
const MADE = ['cd-h-on', 'cd-h-gentle'];   // the two switches are drawn by the script
async function render(change, hash, desktop) {
  const els = {}, f = JSON.parse(JSON.stringify(FIX)); if (change) change(f);
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && (PAGE.includes('id="' + id + '"') || MADE.includes(id))) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const window = { addEventListener() {}, ...(desktop ? { jhDesktop: desktop } : {}) }, ctx = { window, document, location: { hash: hash || '' }, Math, JSON, Date, Intl, console, isFinite, setTimeout, clearTimeout, fetch: () => Promise.resolve({ ok: true, json: () => Promise.resolve(f) }) };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
  assert.equal(document.documentElement.getAttribute('data-cd-ready'), '1', els['cd-status'] && els['cd-status'].textContent);
  return { els, api: window.JHAiCode, f };
}
const count = (s, re) => (s.match(re) || []).length;
const words = (els) => Object.values(els).map((e) => e.innerHTML + ' ' + e.textContent).join(' ');

test('every element the script fills is on the page, and the coding side opens from its own address', async () => {
  for (const m of JS.matchAll(/\$\('([a-z-]+)'\)/g)) assert.ok(PAGE.includes('id="' + m[1] + '"') || m[1] === 'cd-d-' || MADE.includes(m[1]) && JS.includes("sw('" + m[1]), m[1]);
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
// Khalid, 2026-12-27: "Yes, use my computer", "No just have it run hard i have a few laptops", "it should keep searching the web"
const HOME = { on: true, gentle: false, stage: 'working', kind: 'go', what: 'try', name: 'Office <1>', today: 812, total: 4100, speed: 21, card: null, here: true, modelGb: 4.7, peers: [{ name: 'Kitchen', today: 55, total: 90, on: true, stage: 'working', seen: Date.now() }, { name: 'Old', today: 0, total: 9, on: true, stage: 'working', seen: Date.now() - 3 * 86400000 }] };
async function app(state, change) {
  const set = [], ears = [], r = await render((f) => { f.home = 1; if (change) change(f); }, '#code', { coding: { state: async () => state, set: async (x) => { set.push(x); return { ...state, ...x }; }, on: (f) => ears.push(f) } });
  return { ...r, set, tell: ears[0] };
}
test('in the Windows app: what this computer does now, its own switch, and the others by name', async () => {
  const { els, set, tell } = await app(HOME); assert.equal(els['c-home'].hidden, false); assert.match(els['cd-h-say'].textContent, /^It is practicing now: Go\./); assert.match(els['cd-h-me'].innerHTML, /Office &lt;1&gt;/); assert.match(els['cd-h-me'].innerHTML, /812 answers today, 4,100 in all/); assert.match(els['cd-h-me'].innerHTML, /id="cd-h-on" aria-checked="true"/);
  assert.match(els['cd-h-all'].innerHTML, /Kitchen<small>practicing, 90 answers/); assert.match(els['cd-h-all'].innerHTML, /Old<small>last seen 3 days ago/);
  els['cd-h-on'].onclick(); await new Promise((r) => setImmediate(r)); assert.deepEqual(JSON.parse(JSON.stringify(set)), [{ on: false }]); assert.match(els['cd-h-say'].textContent, /^Practice is off/);
  tell({ ...HOME, stage: 'paused', why: 'memory', free: .5, ram: 15, needs: .8, again: 0, top: [{ name: 'Chrome', gb: 4.1 }, { name: 'the model', gb: 3 }, { name: '<i>x', gb: 1 }] });
  assert.match(els['cd-h-why'].textContent, /0\.5 of 15 GB is free and it needs 0\.8 GB to start\. The largest programs: Chrome 4\.1 GB, <i>x 1 GB\./);
  tell({ ...HOME, stage: 'paused', why: 'memory', free: 2, ram: 15, needs: .8, again: Date.now() + 290000, top: [] }); assert.match(els['cd-h-why'].textContent, /tries again in 5 minutes/);
  tell({ ...HOME, stage: 'fetching', got: 1.2e9, size: 4.7e9 }); assert.match(els['cd-h-why'].textContent, /1\.2 of 4\.7 GB/); assert.match(els['cd-h-me'].innerHTML, /role="progressbar"/);
  for (const s of [{ stage: 'paused', why: 'battery' }, { stage: 'paused', why: 'hot' }, { stage: 'paused', why: 'memory' }, { stage: 'paused', why: 'busy' }, { stage: 'paused', why: 'asleep' }, { stage: 'paused', why: 'fault' }, { stage: 'waiting' }, { stage: 'starting' }, { stage: 'checking' }, { stage: 'cannot', why: 'memory', have: 8, need: 16 }, { stage: 'cannot', why: 'disk', have: 3, need: 15 }, { on: false, stage: 'off', here: false }]) { tell({ ...HOME, ...s }); assert.ok(els['cd-h-say'].textContent.length > 10); assert.doesNotMatch(words(els), /undefined|NaN|\[object/, JSON.stringify(s)); }
});
test('elsewhere: a count, and no switch; nothing at all before the first computer helps', async () => {
  const a = await render(null, '#code'); assert.equal(a.els['c-home'].hidden, true);
  const b = await render((f) => { f.desk = { day: 940, open: 300, on: 2, computers: 3, speed: 30 }; }, '#code'); assert.match(b.els['cd-h-say'].textContent, /^2 computers of yours are practicing/); assert.match(b.els['cd-h-why'].innerHTML, /^940 answers/); assert.ok(!b.els['cd-h-me'], 'no switch'); assert.match(b.els['cd-status'].textContent, /nonstop/);
});
test('what it read: rules with their source and licence, only safe links, and what is new', async () => {
  const { els } = await render((f) => { f.web = [{ kind: 'go', text: 'Copy a slice <b> first.', source: 'Go’s own documentation', url: 'https://go.test/x', licence: 'CC BY 4.0', day: '2026-12-30', used: true }, { kind: 'php', text: 'Second rule.', source: 'PHP', url: 'javascript:alert(1)', licence: 'PHP licence', day: '2026-12-30', used: false }]; f.news = [{ day: '2026-12-30', text: 'Go 1.29: its release notes are there', url: 'https://go.test' }]; f.reading = []; });
  assert.equal(els['c-read'].hidden, false); assert.match(els['cd-v'].innerHTML, /Copy a slice &lt;b&gt; first/); assert.match(els['cd-v'].innerHTML, /in use/); assert.match(els['cd-v'].innerHTML, /waits for trials/); assert.doesNotMatch(els['cd-v'].innerHTML, /javascript:/); assert.match(els['cd-v-news'].innerHTML, /Go 1\.29/);
  const none = await render(); assert.equal(none.els['c-read'].hidden, true);
});

// Khalid, 2026-12-28: "teach mine how to self evolve and self improve on its own non stop"
test('how it trains itself: what it waits for, the rounds and what the teacher cost', async () => {
  const { els, api } = await render(null, '#code'); const L = { updated: '2026-12-29T01:00:00+00:00', phase: 'collect', round: 0, lessons: 12001, by: { teacher: 11000, self: 900, helper: 101 }, made: 240, need: 0, key: false, current: null, rounds: [], spent: 1.9, limit: 10 };
  api.loop(L); assert.equal(els['c-loop'].hidden, false); assert.match(els['cd-l-say'].textContent, /waits for your Kaggle key/); assert.match(els['cd-l-t'].innerHTML, /\$1\.90/); assert.match(els['cd-l-t'].innerHTML, /September/);
  api.loop({ ...L, key: true, round: 2, need: 300, current: { name: 'round 1', since: '2026-12-30T01:00:00+00:00' }, rounds: [{ round: 1, at: '2026-12-30T01:00:00+00:00', lessons: 12001, against: 'September', n: 440, old: 250, new: 290, win: 60, loss: 20, better: true }, { round: 2, at: '2026-12-31T01:00:00+00:00', lessons: 12900, against: 'round 1', n: 440, old: 280, new: 284, win: 30, loss: 26, better: false }, { round: 3, at: '2027-01-01T01:00:00+00:00', lessons: 13900, failed: true }] });
  assert.match(els['cd-l-say'].textContent, /300 more/); assert.match(els['cd-l-r'].innerHTML, /Round 2.*284 of 440 right against 280 for round 1.*thrown out.*Round 1.*now in use/); assert.doesNotMatch(words(els), /undefined|NaN|\[object|null/);
  for (const p of ['train', 'gate']) { api.loop({ ...L, phase: p, round: 1, learning: 12001 }); assert.match(els['cd-l-say'].textContent, /ound 1/); }
});
