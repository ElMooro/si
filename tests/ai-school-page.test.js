'use strict';
// ai-progress.html + jh-ai-school.js in a small fake page, on invented results: short predictions, grades, misses, reward, ways, claims, repairs.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const R = path.join(__dirname, '..'), PAGE = fs.readFileSync(path.join(R, 'ai-progress.html'), 'utf8'), JS = fs.readFileSync(path.join(R, 'jh-ai-school.js'), 'utf8');
const load = (f) => JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/ai-progress', f), 'utf8')), FIX = load('school.json'), HIS = load('school-history.json');
function el(id) { const a = {}; return { id, innerHTML: '', textContent: '', style: {}, clientWidth: 900, clientHeight: 220, scrollIntoView() { this.seen = 1; }, setAttribute(k, v) { a[k] = String(v); }, getAttribute(k) { return k in a ? a[k] : null; }, getBoundingClientRect: () => ({ left: 0, top: 0, width: 900, height: 220 }), classList: { add() {}, remove() {} } }; }
async function render(change, hash) {
  const els = {}, f = JSON.parse(JSON.stringify(FIX)), errors = []; if (change) change(f);
  const made = (id) => PAGE.includes('id="' + id + '"') || Object.values(els).some((e) => e.innerHTML.includes('id="' + id + '"'));
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && made(id)) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const window = { addEventListener() {}, console: 1 }, ctx = { window, document, location: { hash: hash || '' }, Math, JSON, Date, console: { error: (...a) => errors.push(a.join(' ')) }, isFinite, setTimeout, clearTimeout, innerWidth: 1200, innerHeight: 800, fetch: async (u) => ({ ok: true, json: async () => (String(u).includes('history') ? HIS : f) }) };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  const settle = async () => { for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r)); };
  await settle(); assert.deepEqual(errors, []); assert.equal(document.documentElement.getAttribute('data-sc-ready'), '1');
  return { els, api: window.JHAiSchool, settle };
}
const words = (els) => Object.values(els).map((e) => e.innerHTML + ' ' + e.textContent).join(' '), clean = (els) => assert.doesNotMatch(words(els), /undefined|NaN|\[object|Infinity/);

test('every element the script fills is on the page', () => {
  for (const m of JS.matchAll(/\$\('([a-z-]+)'\)/g)) assert.ok(PAGE.includes('id="' + m[1] + '"') || JS.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /jh-ai-school\.js\?v=/);
});
test('predictions: the S&P 500 first, no edge said plainly, a tap shows why and the past', async () => {
  const { els, api, settle } = await render(); clean(els);
  assert.match(els['sc-n-say'].textContent, /proven edge in 5 of 14 short predictions: risk and financial plumbing/);
  assert.match(els['sc-n-why'].innerHTML, /which way a market goes next, it knows nothing the usual odds don’t/);
  assert.ok(els['sc-n'].innerHTML.indexOf('S&amp;P 500') < els['sc-n'].innerHTML.indexOf('Bitcoin')); assert.match(els['sc-n'].innerHTML, /sc-c dim[^>]*up_SPY_day/);
  api.pick('vix_day'); await settle(); clean(els);
  assert.match(els['sc-d'].innerHTML, /Pushed the odds up: VIX, its move in a week/); assert.match(els['sc-line'].innerHTML, /<path/); assert.match(els['sc-d'].innerHTML, /a year ago it said 51%/);
  assert.equal(new Date(12000 * 864e5).toISOString().slice(0, 4), '2002'); assert.match(els['sc-line'].innerHTML, />2003</);
});
test('grades and misses: too early is said, a miss names what misled it and what it tested', async () => {
  const { els } = await render();
  assert.match(els['sc-g-why'].innerHTML, /after 40 graded days.*it has 6/); assert.match(els['sc-g'].innerHTML, /3 of 5 right/);
  assert.match(els['sc-m-say'].textContent, /1 miss taken apart: 1 unlucky/); assert.match(els['sc-m'].innerHTML, /Misled it: VIX, its move in a week/); assert.match(els['sc-m'].innerHTML, /doesn’t show it was the cause/); assert.match(els['sc-m'].innerHTML, /leave out volatility.*didn’t help/);
  const none = await render((f) => { f.short.graded = 0; f.short.misses = []; f.short.miss_count = {}; f.short.changes.trials = []; }); clean(none.els);
  assert.match(none.els['sc-g-say'].textContent, /first grades come on Dec 28/); assert.match(none.els['sc-m-say'].textContent, /No misses to explain yet/);
});
test('what happened to the checked ones: the newest day first, a call is right or wrong, the usual odds are no call', async () => {
  const { els } = await render(), h = els['sc-g-l'].innerHTML;
  assert.match(h, /checked on Dec 29/); assert.match(h, /The S&amp;P 500 higher<small>It fell 0\.2%.*It said 56%, the usual odds are 55%/); assert.match(h, /No call<\/span>/); assert.match(h, /VIX higher.*Wrong/); assert.doesNotMatch(h, /falls 1%/);
  const one = await render((f) => { f.short.graded = 11; f.short.misses = []; f.short.miss_count = { unlucky: 0 }; f.short.report = [{ subject: 'risk', h: 'day', n: 1, leans: 1, right: 1, usual: .87 }, { subject: 'market', h: 'day', n: 10, leans: 0, right: 0 }]; f.short.checked = f.short.checked.slice(2); }); clean(one.els);
  assert.match(one.els['sc-m-say'].textContent, /No misses yet: its one real call was right/); assert.match(one.els['sc-m-why'].innerHTML, /The other 10 stayed at the usual odds/); assert.match(one.els['sc-g-l'].innerHTML, /Right<\/span>/);
});
test('risk to reward: the S&P 500 on top, and the order is not oversold', async () => {
  const { els } = await render(); const h = els['sc-r'].innerHTML;
  assert.ok(h.indexOf('S&amp;P 500') < h.indexOf('Inflation-protected')); assert.ok(h.indexOf('Inflation-protected') < h.indexOf('Bitcoin'));
  assert.match(els['sc-r-why'].innerHTML, /Take the order lightly.*0\.65.*0\.82.*0\.74/);
});
test('ways and claims: verdicts, what can’t be tested, private sources without names, only safe links', async () => {
  const { els } = await render();
  assert.match(els['sc-w-say'].textContent, /Of 5 ways tested, 1 beat luck and 1 cut the falls/); assert.match(els['sc-w-no'].innerHTML, /New listings/); assert.match(els['sc-w'].innerHTML, /not from option prices/);
  assert.match(els['sc-c-say'].textContent, /Of 664 claims it read, 324 held up/); assert.match(els['sc-c-why'].innerHTML, /1 video waits until/); assert.match(els['sc-c'].innerHTML, /your notes and <a href="https:\/\/www\.federalreserve\.gov/);
  const evil = await render((f) => { f.claims.lists.held[0].web[0].url = 'javascript:alert(1)'; f.claims.lists.held[0].words = '<img src=x onerror=1>'; }); assert.doesNotMatch(words(evil.els), /javascript:|<img/);
});
test('repairs: what it fixed, what is late, what it couldn’t fix', async () => {
  const { els } = await render(); assert.match(els['sc-h'].innerHTML, /last good copy stands in/); assert.match(els['sc-h-l'].innerHTML, /European stress \(40 of its 60 readings\)/); assert.match(els['sc-h-say'].textContent, /40 readings stopped updating at the source/);
  const b = await render((f) => { f.health.broken = [{ what: 'claims', error: 'KeyError' }]; }); assert.match(b.els['sc-h-say'].textContent, /broken that it couldn’t repair/); assert.match(b.els['sc-h'].innerHTML, /Claims/);
});
test('his brain: how much was read, what moves what, his ideas with their verdict, and no promise about the extra weight', async () => {
  const { els } = await render(); clean(els); const b = FIX.claims.brain;
  assert.match(els['sb-say'].textContent, /read your whole brain: 89\d notes/); assert.match(els['sb-why'].innerHTML, /held up on JustHodl’s data/);
  assert.match(els['sb-map'].innerHTML, /<th scope="col">The S&amp;P 500<\/th>/); assert.ok(els['sb-map'].innerHTML.indexOf('scope="col">The S&amp;P 500') < els['sb-map'].innerHTML.indexOf('scope="col">Gold')); assert.match(els['sb-map'].innerHTML, /<td class="h"/);
  assert.match(els['sb-list'].innerHTML, /In \d+ notes\./); assert.match(els['sb-way'].innerHTML, /Guessing gets about half/); assert.match(els['sb-w'].innerHTML, /1 clearly enough to be on trial now.*14 of 53.*none clearly enough to rule out luck.*40 graded days/s);
  assert.match(els['sb-lack'].innerHTML, /Options and dealer hedging/);
  assert.match(els['sb-why'].innerHTML, /236 of the 240 videos/); assert.match(els['sb-list'].innerHTML, /In \d+ notes? and 3 videos/); assert.match(els['sb-list'].innerHTML, /In 12 videos, not in your own notes/);
  assert.match(els['sb-now'].innerHTML, /The S&amp;P 500[\s\S]*Says lower[\s\S]*A recession[\s\S]*Says more likely/); assert.doesNotMatch(els['sb-now'].innerHTML, /Gold/); assert.match(els['sb-now-note'].textContent, /worked in the past for a recession; for the others it did no better than luck/);
  els['sb-now'].onclick({ target: { closest: () => ({ getAttribute: () => 'sp500' }) } }); assert.match(els['sb-now'].innerHTML, /in 7 notes and 2 videos[\s\S]*Not more than luck gives/); clean(els);
  const part = await render((f) => { f.claims.brain.left = 5000; f.claims.brain.today = null; f.claims.brain.weight = []; }); clean(part.els); assert.match(part.els['sb-say'].textContent, /so far/); assert.match(part.els['sb-w'].innerHTML, /first tests run/);
  const none = await render((f) => { delete f.claims.brain; }); clean(none.els); assert.equal(none.els['s-brain'].hidden, true);
});
test('half a document still draws', async () => { const { els } = await render((f) => { f.reward = null; f.ways = null; f.claims = null; f.short = null; }); clean(els); });
