'use strict';
// The crisis alarm's strip (jh-crisis-alarm.js, every page that suggests buys) and its page (crisis-alarm.html), on made-up figures.
// Khalid, 2027-01-02: "never suggest buying a stock or etf whdn Dxy rising in Coppock ... flash red crisis and to suggest to go all inncash immediately".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const A = require('../jh-crisis-alarm.js');
const PAGE = read('crisis-alarm.html'), JS = read('jh-crisis-alarm-page.js'), STRIP = read('jh-crisis-alarm.js');
const NOW = Date.parse('2027-01-02T15:00:00Z');
const WORDS = ['Calm.', 'No stock or ETF buys.', 'The plumbing is starting to break. No stock or ETF buys.', 'Go all in cash now.'];
const row = (id, name, state, bad, x) => ({ id, name, state, bad, ok: state !== 'missing', since: bad ? '2026-03-27' : null, value: 4.2, unit: id === 'dollar' ? '' : '%', date: '2026-12-31', copp: 7, copp4: 4, words: "The Fed's <words>.", ...x });
const doc = (level, x) => ({ generated_at: '2027-01-02T13:25:00Z', as_of: '2027-01-02', level, since: '2026-03-30', say: WORDS[level] || '', buys_open: level === 0, ends: 'It ends by a plain rule.', notices: [], cash: 'Cash means Treasury bills.',
  readings: [row('dollar', 'Dollar index (DXY)', level > 0 ? 'rising' : 'falling', level > 0), row('ccc', 'CCC bonds: yield to worst', level > 1 ? 'rising' : 'falling', level > 1, { beside: { state: 'rising', since: '2026-08-14', value: 13 } }), row('repo', 'Overnight repo (SOFR)', level > 2 ? 'spike' : 'calm', level > 2, { jump: 4, over: -5, top: 4.25, low: 4, normal: 3, needs: 15, iorb: 4.15 })],
  others: [{ name: 'Crisis score', href: '/crisis-score.html', say: '80 of 100', worry: true, date: '2027-01-01' }], ...x });
const GATE = { market: { spx: { s: 'f', since: '2026-10-16' } } };

test('the strip says the level, the day it began and all three readings, also when calm', () => {
  for (const [l, word] of [[0, 'Crisis alarm: calm'], [1, 'Warning'], [2, 'Major warning'], [3, 'RED CRISIS']]) {
    const x = A.html(doc(l), GATE, NOW); assert.equal(x.level, l); assert.ok(x.html.includes('<strong>' + word)); assert.match(x.html, /since Mar 30, 2026/);
    for (const k of ['Dollar', 'CCC bonds', 'Repo (SOFR)', 'S&amp;P 500']) assert.ok(x.html.includes('<b>' + k + '</b>'), k);
    assert.equal(/Go all in cash now/.test(x.html), l === 3); assert.equal(/Cash means/.test(x.html), l === 3); assert.doesNotMatch(x.html, /undefined|NaN|null|<words>/);
  }
  assert.match(A.html(doc(0), GATE, NOW).html, /Stock buys are still closed by the S&amp;P 500's own Copp/);
});

test('a missing or old reading is grey, keeps buys closed and is never red', () => {
  for (const d of [null, {}, doc(null), doc(3, { generated_at: '2026-12-30T13:25:00Z' })]) { const x = A.html(d, null, NOW); assert.equal(x.level, null); assert.match(x.html, /buys stay closed until it is back/); assert.doesNotMatch(x.html, /RED CRISIS/); }
  const el = { style: { setProperty(k, v) { this[k] = v; } }, a: {}, setAttribute(k, v) { this.a[k] = v; }, getAttribute(k) { return this.a[k]; } };
  A.paint(el, doc(3, { generated_at: '2026-12-30T13:25:00Z' }), null, NOW); assert.equal(el.className, 'jh-ca'); assert.equal(el.a['data-level'], 'none');
  A.paint(el, doc(2), null, NOW); assert.equal(el.className, 'jh-ca'); A.paint(el, doc(3), null, NOW); assert.equal(el.className, 'jh-ca red');
});

test('only red flashes, it stands still for those who ask for less motion, and it lies over nothing', () => {
  assert.equal(A.css.match(/animation:jhCaRed/g).length, 1); assert.match(A.css, /\.jh-ca\.red\{[^}]*animation:jhCaRed/); assert.match(A.css, /prefers-reduced-motion:reduce\)\{\.jh-ca\.red\{animation:none/);
  assert.doesNotMatch(A.css, /position:(fixed|absolute|sticky)|z-index/);
});

test('a past day is marked as a replay and never goes stale', () => {
  const x = A.html(doc(3, { replay: true, as_of: '2008-09-15', generated_at: '2008-09-15T12:00:00Z' }), GATE, NOW);
  assert.equal(x.level, 3); assert.match(x.html, /Replay of Sep 15, 2008\. This is not today\./); assert.doesNotMatch(x.html, /S&amp;P 500/);
});

test('every page on its list exists, the chart is not one, and every page loads it', () => {
  const list = A.pages.source.match(/\(index\|(.*)\)\?\(/)[1].split('|'); assert.ok(list.length > 80); assert.equal(new Set(list).size, list.length);
  for (const p of list) assert.ok(fs.existsSync(path.join(R, p + '.html')), p);
  const moved = JSON.parse(read('config/folded-pages.json')).pages; for (const p of list) assert.ok(!moved[p + '.html'], p + ' moved into ' + moved[p + '.html'] + ': name that page');
  for (const p of ['/', '/index.html', '/best-trades.html', '/best-trades', '/khalid.html']) assert.ok(A.pages.test(p), p);
  for (const p of ['/chart.html', '/repo.html', '/crisis-alarm.html']) assert.ok(!A.pages.test(p), p);
  assert.match(read('jh-nav-drawer.js'), /jh-crisis-alarm\.js\?v=/);
  // a page that keeps its own look gets no side menu from the site build, so it loads the strip itself
  for (const p of list) { const t = read(p + '.html'); if (/jh-reskin-skip|screener/.test(t + p) && !/jh-nav-drawer\.js/.test(t)) assert.match(t, /jh-crisis-alarm\.js\?v=/, p); }
});

async function draw(today, hash) {
  const fri = (n) => Array.from({ length: n }, (_, k) => new Date(Date.parse('1998-01-02T00:00:00Z') + k * 7 * 864e5).toISOString().slice(0, 10)), n = 1510, d = fri(n), wave = (a, b) => ['1998-01-02', d.map((_, k) => a + b * Math.sin(k / 30))];
  const spell = (v) => ({ away: 10, ret: 10, worst: -40, hold: 10.2, hold_worst: -55, v }), rec = (l) => ({ level: l, starts: [{ from: '2008-09-15', to: '2009-04-06', low6: -43, low12: -43, over: true, fell: true }], n6: 1, right6: 1, n12: 1, right12: 1, all: spell(), early: spell(), late: spell(), saver: [1, 249494, 254252], luck: 0, luck_ret: 4 });
  const hist = { as_of: '2026-12-31', spells: [['1998-01-02', '2008-09-15', 0], ['2008-09-15', '2009-04-06', 3], ['2009-04-06', null, 1]], dollar: wave(0, 9), ccc: [d, wave(50, 90)[1]], dollar_px: wave(95, 9), ccc_y: [d, wave(12, 3)[1]], spx: wave(2000, 900), oas: wave(0, 9),
    repo: { d, v: d.map(() => 4), jump: d.map((_, k) => (k % 90 ? 2 : 40)), over: d.map(() => -5), cal: d.map((_, k) => (k % 4 ? 0 : 1)) }, spikes: [], ccc_from: '1999-05-21', repo_from: '1998-02-20', sofr_from: '2018-04-03', replays: ['2008-09-15'],
    test: { from: '1998-01-02', to: '2026-12-31', levels: [1, 2, 3].map(rec), usual: { m6: 25, m12: 35 }, red_then_his_rule: { ...spell(), early: 9, late: 12 }, state: [], crises: ['1998', '2008', '2020'].map((id) => ({ id, name: 'A fall', his: true, high: '2007-10-09', low: '2009-03-09', fall: -57, at_high: 0, ten: null, at_ten: null, at_low: id === '2008' ? 3 : 0, most: id === '2008' ? 3 : 0, spells: id === '2008' ? [['2008-09-15', '2009-04-06', 3]] : [], repo: [{ d: '2008-09-12', most: 19.5 }], hold: -55, obey1: -40, obey3: -22 })) },
    rule: { levels: ['a', 'b', 'c', 'd'], copp: 'Copp.', spike: 'Spike.', calendar: 'Calendar.', ends: ['x', 'y', 'z'] } };
  const files = { '/data/crisis-alarm.json': today, '/data/crisis-alarm/history.json': hist, '/data/copp-gate.json': GATE, '/data/crisis-alarm/day/2008-09-15.json': doc(3, { replay: true, as_of: '2008-09-15' }) }, els = {};
  const el = (id) => ({ id, innerHTML: '', textContent: '', className: '', hidden: false, clientWidth: 900, style: { setProperty() {} }, a: {}, setAttribute(k, v) { this.a[k] = String(v); }, getAttribute(k) { return k in this.a ? this.a[k] : null; }, addEventListener() {}, appendChild() {}, querySelectorAll: () => [] }), root = el('html');
  const document = { readyState: 'complete', documentElement: root, head: el('head'), createElement: () => el(''), querySelectorAll: () => [], getElementById: (id) => (PAGE.includes('id="' + id + '"') ? (els[id] = els[id] || el(id)) : null), addEventListener() {} };
  const fetch = (u) => { const f = files[u.split('?')[0]]; return Promise.resolve({ ok: !!f, status: f ? 200 : 404, json: () => Promise.resolve(JSON.parse(JSON.stringify(f))) }); };
  const location = { pathname: '/crisis-alarm.html', search: hash || '', hash: '' };
  class Clock extends Date { constructor(...a) { super(...(a.length ? a : [NOW])); } static now() { return NOW; } }
  const window = { document, location, fetch, addEventListener() {}, setInterval() {}, setTimeout() {}, innerWidth: 1440, innerHeight: 900, Date: Clock }; const ctx = { window, document, location, fetch, Date: Clock, Math, JSON, Object, String, Array, Promise, isFinite, console, setTimeout, clearTimeout };
  vm.createContext(ctx); vm.runInContext(STRIP, ctx); vm.runInContext(JS, ctx); for (let i = 0; i < 60; i++) await new Promise((r) => setImmediate(r));
  return { els, root };
}
test('the page draws whole: readings, four charts, the test with the S&P 500 first, the crises, and the red replay', async () => {
  for (const [t, q] of [[doc(2), ''], [doc(0), ''], [doc(2), '?alarm=2008-09-15']]) {
    const { els, root } = await draw(t, q); assert.equal(root.a['data-ca-ready'], '1'); assert.equal(root.a['data-ca-day'], q ? '2008-09-15' : 'today');
    assert.equal(els['ca-main'].className, q ? 'jh-ca red' : 'jh-ca'); assert.equal((els['ca-charts'].innerHTML.match(/<svg/g) || []).length, 4); assert.match(els['ca-levels'].innerHTML, /<tbody><tr class="bench"><th>S&amp;P 500/);
    assert.match(els['ca-cr-say'].innerHTML, /missed 1998 and 2020/); assert.match(els['ca-others'].innerHTML, /Crisis score/);
    for (const id of Object.keys(els)) assert.doesNotMatch(els[id].innerHTML, /undefined|NaN|null|\[object|Infinity|<words>/, id);
  }
});
test('the page names no private store and keeps its own colours', () => { assert.doesNotMatch(PAGE + JS + STRIP, /crisis-alarm-bank|justhodl-ai-8/); for (const s of [PAGE, JS, STRIP]) assert.match(s, /jh-reskin-skip/); assert.deepEqual([...PAGE.matchAll(/data-jh-sec="(\d+)"/g)].map((x) => +x[1]), [1, 2, 3, 4, 5, 6, 7]); });
