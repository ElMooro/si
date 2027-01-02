'use strict';
// qe-qt.html + jh-qe-qt.js in a small fake page, on a whole build from made-up figures (aws/lambdas/justhodl-qe-qt/tests/run_tests.py fixture <path>).
// Khalid, 2027-01-02: "I want you to build an engine and page that tracks only QE and QT".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const PAGE = read('qe-qt.html'), JS = read('jh-qe-qt.js');
const FIX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/qe-qt/page.json.gz'))));
const D = FIX['data/qe-qt.json'];

function el(id, w) { const a = {}; return { id, innerHTML: '', textContent: '', hidden: false, style: {}, clientWidth: w, clientHeight: 300, seen: 0, addEventListener() {}, scrollIntoView() { this.seen++; }, getAttribute: (k) => (k in a ? a[k] : null), setAttribute(k, v) { a[k] = v; } }; }
async function render(change, hash, w) {
  const f = JSON.parse(JSON.stringify(FIX)), els = {}, root = el('html', w || 900); if (change) change(f);
  const document = { readyState: 'complete', documentElement: root, getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id, w || 900); return els[id] || null; }, addEventListener() {} };
  const window = { addEventListener() {}, innerWidth: w || 1440, innerHeight: 900 };
  const ctx = { window, document, location: { hash: hash || '' }, Math, JSON, Date, Object, String, Array, Promise, console, isFinite, setTimeout, clearTimeout, fetch: (u) => { const d = f[u.split('?')[0].slice(1)]; return Promise.resolve({ ok: !!d, status: d ? 200 : 404, json: () => Promise.resolve(d) }); } };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 40; i++) await new Promise((r) => setImmediate(r));
  const press = (id, k) => els[id].onclick({ target: { closest: (s) => (s === '[data-k]' ? { getAttribute: () => String(k) } : null) } });
  return { els, press, ready: root.getAttribute('data-qq-ready'), state: window.JHQeQt.state };
}
const count = (s, re) => (s.match(re) || []).length;
const rows = (s) => count(s.split('<tbody>')[1] || '', /<tr/g);
const clean = (els) => { for (const id of Object.keys(els)) assert.doesNotMatch(els[id].innerHTML + els[id].textContent, /undefined|NaN|null|\[object|Infinity|[\u2013\u2014]/, id); };

test('the page holds every element the script fills, and only QE and QT', () => {
  for (const m of JS.matchAll(/(?:\$|chips|keys|line|table)\('(qq-[a-z0-9-]+)'/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /html,body\{background:#000!important\}/); assert.match(PAGE, /data-jh-own-order/); assert.match(PAGE, /jh-reskin-skip/); assert.match(JS, /jh-reskin-skip/);
  assert.doesNotMatch(PAGE + JS, /qe-qt-bank|[\u2013\u2014]/);
  assert.deepEqual([...PAGE.matchAll(/data-jh-sec="(\d+)"/g)].map((x) => +x[1]), [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);
  assert.match(PAGE, /own buybacks are not QE/); assert.match(PAGE, /data-jhpx-home/, 'the post button stands under the title, never over a chart’s newest days');
});

test('it draws whole at desktop and phone width', async () => {
  for (const w of [1300, 370]) {
    const { els, ready } = await render(null, '', w); assert.equal(ready, '1'); clean(els);
    assert.match(els['qq-head'].innerHTML, /Reserve purchases since Dec 14, 2026.*not QE/);
    assert.equal(count(els['qq-tiles'].innerHTML, /<a /g), 5); assert.equal(count(els['qq-cards'].innerHTML, /<a /g), 3);
    assert.equal(rows(els['qq-prog'].innerHTML), D.programs.length); assert.equal(rows(els['qq-signs'].innerHTML), 24); assert.equal(rows(els['qq-world'].innerHTML), 12); assert.equal(rows(els['qq-dumps'].innerHTML), D.his.n);
    assert.equal(rows(els['qq-kinds'].innerHTML), 6); assert.match(els['qq-kinds'].innerHTML, /S&amp;P 500/); assert.equal(rows(els['qq-levels'].innerHTML), 3); assert.equal(rows(els['qq-qt'].innerHTML), 7);
    for (const id of ['qq-own', 'qq-y', 'qq-w']) assert.equal(count(els[id].innerHTML, /<path /g), 1, id);
    assert.ok(count(els['qq-step'].innerHTML, /<rect /g) > 40); assert.match(els['qq-signs'].innerHTML.split('<tbody>')[1].split('</th>')[0], /30-year yield dumping hard/);
  }
});

test('names stand over the plot, never on a line: only figures, years and the programs’ own strip carry text', async () => {
  const { els } = await render(null, '', 1300);
  for (const id of ['qq-own', 'qq-step', 'qq-w', 'qq-y']) for (const m of els[id].innerHTML.matchAll(/<text( class="[rb]")? x="[-\d.]+" y="([-\d.]+)"[^>]*>([^<]*)</g)) {
    if (m[1] && m[1].includes('"b"')) assert.ok(+m[2] < 30, id + ' ' + m[3]);
    else if (m[1]) assert.ok(+m[2] > 320, id + ' ' + m[3]);
    else assert.match(m[3], /^(−?\$?[\d.]+[TB%]?|(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)( '\d\d)?)$/, id);
  }
});

test('every chip, every start, the change on a year', async () => {
  const { els, press } = await render();
  for (const v of ['level', 'year']) for (const k of ['total', 'all', 'treas', 'mbs', 'bills']) for (const s of ['1996-01-01', '2007-06-01', '2022-01-01', 'y']) {
    press('qq-view', v); press('qq-kind', k); press('qq-span', s); clean(els); assert.match(els['qq-own'].innerHTML, /<path d="M/, v + k + s); assert.match(els['qq-step-note'].textContent, /^Change every .*newest/);
  }
  for (const s of ['1962-01-01', '1996-01-01', '2017-01-01', 'y']) { press('qq-span2', s); clean(els); assert.match(els['qq-y'].innerHTML, /<path d="M/); }
  for (const g of ['!', 'room', 'market', 'economy', 'fed', 'cash', '*']) { press('qq-groups', g); clean(els); }
  assert.equal(rows(els['qq-signs'].innerHTML), 24); press('qq-w-view', 'year'); clean(els);
});

test('QE itself, a lit sign, a missing world file and no file at all', async () => {
  const q = await render((f) => { const d = f['data/qe-qt.json']; d.now.state = 'QE'; d.now.line = 'QE since Jan 6, 2027: new money for long bonds.'; d.next.level = 2; d.next.name = 'QE likely'; d.next.flag = [true, true, true]; d.now.plan.live = false; d.now.cap = { from: '2026-01-01', treas: 20, mbs: 10 }; d.world = null; f['data/qe-qt/history.json'].world = null; });
  assert.equal(q.ready, '1'); clean(q.els); assert.match(q.els['qq-head'].innerHTML, /#3987e5.*QE since/); assert.match(q.els['qq-steps'].innerHTML, /on s2"><b>QE likely, now/); assert.equal(q.els['s-world'].hidden, true); assert.match(q.els['qq-plan'].textContent, /may roll off/);
  const a = await render(null, '#s-next'); assert.equal(a.els['s-next'].seen, 1);
  const b = await render((f) => { delete f['data/qe-qt.json']; }); assert.equal(b.ready, 'error'); assert.match(b.els['qq-status'].textContent, /could not be read/);
});

test('the line on the liquidity pages', () => {
  const N = require(path.join(R, 'jh-qe-note.js')), h = N.html(D);
  assert.match(h, /href="\/qe-qt.html"/); assert.match(h, /not QE\.<\/b> Is QE next\? /); assert.equal(N.html(null), ''); assert.equal(N.html({}), '');
  for (const f of ['liquidity.html', 'fed-buying.html']) { assert.equal(read(f).split('data-qe-note').length, 2, f); assert.match(read(f), /src="\/jh-qe-note\.js\?v=\w+" defer/); }
});
