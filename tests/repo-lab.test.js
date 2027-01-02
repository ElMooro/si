'use strict';
// repo.html + jh-repo-lab.js (Khalid, 2026-12-24, on the repo engine: "enhance it and add as many visuals as needed") drawn in a
// small fake page from the document that the engine's own code built out of the official figures read on 2026-12-24.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'repo.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-repo-lab.js'), 'utf8');
const FX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/repo-lab.json.gz'))).toString('utf8'));

function el(id, W) {
  let html = ''; const a = {}, on = {};
  return { id, textContent: '', hidden: false, style: {}, onclick: null, clientWidth: W, viewBox: { baseVal: { width: W } }, parentNode: { clientWidth: W }, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); },
    getAttribute: (k) => (k in a ? a[k] : null), setAttribute(k, v) { a[k] = String(v); }, appendChild() {}, scrollIntoView() { on.scrolled = true; }, addEventListener() {}, on };
}
async function render(opt) {
  const o = Object.assign({ width: 1360, hash: '', hist: true, doc: (d) => d }, opt), els = {}, doc = o.doc(JSON.parse(JSON.stringify(FX.doc))), errors = [];
  const document = { readyState: 'complete', documentElement: el('html', o.width), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id, o.width); return els[id] || null; }, addEventListener() {}, createElementNS: () => el('line', 0) };
  const window = { addEventListener() {}, innerWidth: o.width, innerHeight: 900, console: { error: (...x) => errors.push(x.map(String).join(' ')) } };
  const files = { '/data/repo-lab.json': doc, '/data/repo-lab/history.json': o.hist ? FX.hist : null };
  const ctx = { window, document, location: { hash: o.hash }, history: { replaceState() {} }, console: window.console, isFinite, setTimeout, clearTimeout, fetch: (u) => { const f = files[u.split('?')[0]]; return Promise.resolve({ ok: !!f, status: f ? 200 : 404, json: () => Promise.resolve(JSON.parse(JSON.stringify(f))) }); } };
  vm.runInNewContext(JS, ctx);
  for (let i = 0; i < 40 && document.documentElement.getAttribute('data-rl-ready') === null; i++) await new Promise((r) => setTimeout(r, 25));
  return { els, errors, ready: document.documentElement.getAttribute('data-rl-ready'), lab: window.JHRepoLab, n: (id, q) => (els[id].innerHTML.match(q) || []).length };
}

test('every picture draws on a wide screen and on a phone, with nothing broken in the marks', async () => {
  for (const width of [1360, 350]) {
    const p = await render({ width });
    assert.deepEqual([p.ready, p.errors], ['1', []]);
    assert.ok(p.n('rl-ladder', /<circle/g) >= 9 && p.n('rl-tiles', /rl-tile"/g) === 6);
    assert.equal(p.n('rl-matrix', /data-bar/g), FX.doc.events.length + 1, 'a bar for every date and one for now');
    assert.ok(p.n('rl-matrix', /data-cell/g) >= 220 && p.n('rl-path', /data-line/g) >= 20 && p.n('rl-hist', /data-line/g) === 2);
    assert.ok(p.n('rl-tests', /data-dot/g) >= 20 && p.n('rl-ops', /data-op/g) >= 200 && p.n('rl-who', /<path/g) === 12 && p.n('rl-coll', /<path/g) === 8);
    assert.equal(p.n('rl-turns', /data-turn/g), FX.doc.turns.length);
    for (const [id, e] of Object.entries(p.els)) assert.doesNotMatch(e.innerHTML + e.textContent, /NaN|undefined|Infinity|\[object/, id + ' at ' + width);
  }
});

test('the S&P 500 is the first row, and a row of the table opens its record', async () => {
  const p = await render();
  assert.match(p.els['rl-table'].innerHTML, /<tbody><tr class="bench"><th class="l">S&amp;P 500</);
  p.els['rl-table'].onclick({ target: { closest: () => ({ getAttribute: () => 'ft' }) } });
  assert.match(p.els['rl-hist-t'].innerHTML, /^Treasuries not delivered on time/);
  assert.ok(p.els['s-hist'].on.scrolled);
  const q = await render({ hash: '#m=uk' });
  assert.match(q.els['rl-hist-t'].innerHTML, /^Britain/);
  assert.match(q.els['rl-hist-note'].textContent, /It ended on Jun 29, 2018/);
  assert.match(q.els['rl-hist-note'].textContent, /The record starts Jan 4, 1996/);
});

test('the change on a year is the value against the last reading a year before, and nothing where there is none', async () => {
  const { lab } = await render(), D = 864e5, t0 = Date.UTC(2020, 0, 1), r = { t: [0, 100, 365, 465, 1000].map((d) => t0 + d * D), v: [2, 4, 3, 5, 9] };
  assert.deepEqual(Array.from(lab.yearly(r, false)), [null, null, 1, 1, null]);
  assert.deepEqual(Array.from(lab.yearly(r, true)), [null, null, 50, 25, null]);
  const s = lab.unpack({ series: { x: { d0: 10, gap: [1, 3], v: [1, 2, 3] } } });
  assert.deepEqual(Array.from(s.x.t), [10 * D, 11 * D, 14 * D]);
});

test('thinning a long line keeps its highest and its lowest day', async () => {
  const { lab } = await render(), p = Array.from({ length: 9000 }, (_x, i) => [i, i === 4321 ? 99 : i === 7777 ? -50 : Math.sin(i)]), q = lab.thin(p, 600);
  assert.ok(q.length < 2500 && q.some((x) => x[1] === 99) && q.some((x) => x[1] === -50));
  assert.ok(q.every((x, i) => !i || x[0] >= q[i - 1][0]));
});

test('without the history file the rest still draws and the page says what is missing', async () => {
  const p = await render({ hist: false });
  assert.equal(p.ready, '1');
  assert.match(p.els['rl-hist-note'].textContent, /did not load/);
  assert.ok(p.n('rl-matrix', /data-cell/g) >= 220);
});

test('words from the document are never run as markup', async () => {
  const p = await render({ doc: (d) => { d.events[3].name = '<img src=x>'; d.say[0] = 'a <b onclick=1>'; return d; } });
  for (const e of Object.values(p.els)) assert.doesNotMatch(e.innerHTML, /<img|<b onclick/);
});

test('the page: sections in order, the old board whole inside its own section, addresses of both kinds', () => {
  assert.deepEqual([...PAGE.matchAll(/<section id="(s-[a-z]+)" data-jh-sec="(\d+)"/g)].map((m) => m[1] + m[2]), ['s-now1', 's-day2', 's-like3', 's-path4', 's-hist5', 's-tests6', 's-fed7', 's-who8', 's-coll9', 's-turns10', 's-table11', 's-board12', 's-method13']);
  const board = PAGE.slice(PAGE.indexOf('<section id="s-board"'), PAGE.indexOf('<section id="s-method"'));
  for (const id of ['asof', 'baro', 'tabs', 'q', 'starbtn', 'main']) assert.ok(board.includes('id="' + id + '"'), id);
  const at = (h) => vm.runInNewContext('(' + /let TAB=(\(\(\)=>\{.*?\}\)\(\));/.exec(PAGE)[1] + ')', { location: { hash: h }, decodeURIComponent });
  assert.deepEqual(['', '#crisis', '#overview', '#s-like', '#m=gap', '#GCF'].map(at), ['desk', 'crisis', 'overview', 'desk', 'desk', 'GCF']);
  assert.match(PAGE, /<body data-jh-no-view="1">/);
  assert.doesNotMatch(JS, /eval\(|document\.cookie|localStorage/);
  assert.doesNotMatch(PAGE.slice(0, PAGE.indexOf('<section id="s-board"')) + JS.replace(/^\/\*[\s\S]*?\*\//, ''), /\u2014/);
});
