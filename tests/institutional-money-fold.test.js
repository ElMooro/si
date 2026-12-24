'use strict';
// institutional-money.html, what the older institutional pages held (jh-institutional-money-fold.js): Big names,
// Insiders, Positioning, leveraged bets and activists. Khalid 2026-12-24: "Fold the weak pages in".
// The fixture is the engines' own documents, trimmed; the followed managers are made up through justhodl-institutions' own code.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.join(__dirname, '..');
const M = require(path.join(ROOT, 'jh-institutional-money.js'));
require(path.join(ROOT, 'jh-institutional-money-more.js'));
const F = require(path.join(ROOT, 'jh-institutional-money-fold.js'));
const DOCS = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'institutional-money-fold', 'docs.json'), 'utf8'));
const SRC = fs.readFileSync(path.join(ROOT, 'jh-institutional-money-fold.js'), 'utf8');
const PAGE = fs.readFileSync(path.join(ROOT, 'institutional-money.html'), 'utf8');
const text = (h) => h.replace(/<title>[\s\S]*?<\/title>/g, ' ').replace(/<[^>]+>/g, ' ').replace(/&amp;/g, '&').replace(/&#39;/g, "'").replace(/\s+/g, ' ').trim();
const lists = (fn, docs) => { const out = {}; const html = fn(docs || DOCS, (g) => { out[g.id] = g; return M.gridHtml(g); }); return { html, out }; };
const PARTS = [F.namesHtml, F.insidersHtml, F.positionHtml, F.leverageHtml, F.activistsHtml];

test('every part draws from its documents and never prints a blank as a word', () => {
  for (const fn of PARTS) {
    const h = fn(DOCS);
    assert.ok(h.length > 4000, fn.name);
    assert.ok(!/undefined|NaN|\[object|Infinity/.test(h), fn.name + ' prints a blank as a word');
  }
});

test('documents that are late or missing leave a plain line, not a broken page', () => {
  for (const fn of [F.namesHtml, F.insidersHtml, F.positionHtml]) {
    assert.match(text(fn({})), /^Reading/);
    const gone = Object.fromEntries(Object.keys(DOCS).map((k) => [k, null]));
    assert.match(text(fn(gone)), /not on file yet/);
  }
  assert.equal(F.leverageHtml({ 'data/smart-money-footprints/assets.json': null }), '');
  assert.equal(F.activistsHtml({}), '');
  for (const k of Object.keys(DOCS)) for (const fn of PARTS) assert.doesNotThrow(() => fn({ ...DOCS, [k]: null }), k + ' missing');
});

test('the S&P 500 is the first row of every stock and market list, whatever the sort', () => {
  const a = lists(F.namesHtml), b = lists(F.insidersHtml), c = lists(F.positionHtml), d = lists(F.leverageHtml);
  for (const id of ['w-b', 'w-s', 'w-big', 'w-held', 'w-new', 'w-left', 'w-mb', 'w-ms', 'w-bet']) assert.equal(a.out[id].pin[0][0], 'S&P 500', id);
  for (const id of ['s-b', 's-s']) { assert.equal(b.out[id].pin[0][0], 'S&P 500', id); assert.ok(b.out[id].rows.every((r) => r[0] !== 'S&P 500')); }
  assert.equal(c.out['p-mk'].pin[0][0], 'S&P 500'); assert.equal(c.out['p-fut'].pin[0][0], 'S&P 500'); assert.equal(d.out['f-levm'].pin[0][0], 'S&P 500');
  const g = a.out['w-s'], first = (dir) => text(M.gridHtml({ ...g, sort: { j: 2, dir } }).split('<tbody>')[1].split('</tr>')[0]);
  assert.match(first('asc'), /^S&P 500/); assert.match(first('desc'), /^S&P 500/);
  assert.ok(!/data-im-open="t:S&amp;P 500"/.test(M.gridHtml(g)), 'the S&P 500 row is not a ticker to open');
});

test('banks and index houses are listed apart from the managers picking for themselves', () => {
  const { out } = lists(F.namesHtml), D = DOCS['data/institutions/followed.json'];
  const conv = D.managers.filter((m) => m.conviction).map((m) => m.name), client = D.managers.filter((m) => !m.conviction).map((m) => m.name);
  assert.deepEqual(out['w-own'].rows.map((r) => r[0]), conv);
  assert.deepEqual(out['w-client'].rows.map((r) => r[0]), client);
  assert.ok(client.includes('Morgan Stanley') && client.includes('BlackRock'));
  const own = out['w-own'].rows[0], m = D.managers.find((x) => x.name === own[0]);
  assert.deepEqual([own[1], own[2], own[17]], [m.value, m.net, m.cik], 'the figure is the document\'s, and the name opens the manager');
});

test('who holds what: a cell a manager, with what it did', () => {
  const h = F.heldGrid(DOCS['data/institutions/followed.json']);
  assert.match(h, /data-im-open="t:AAA"/); assert.match(h, /data-im-open="m:\d+"/);
  assert.match(h, /▲ /); assert.match(h, /▼ /);
  assert.equal(F.heldGrid({}), '');
  assert.match(F.alikeGrid(DOCS['data/institutions/followed.json']), /of their books in common/);
});

test('an insider cluster tells executives, directors and large holders apart', () => {
  const p = F.people({ insiders: [{ role: 'Director, 10% Owner, Chief Executive Officer', total_value: 5 }, { role: 'Director', total_value: 1 }, { role: '10% Owner', total_value: 90 }, { role: 'director, 10 percent owner: ', total_value: 10 }, { role: 'EVP and COO', total_value: 2 }] });
  assert.deepEqual([p.exec, p.dir, p.big, p.execUsd, p.bigUsd], [2, 1, 2, 7, 100]);
  assert.doesNotMatch(text(F.insidersHtml(DOCS)), /expected (return|downside)|win rate/i, 'no return is promised');
});

test('a line has its history, the change on a year and a reading under the pointer', () => {
  assert.deepEqual(F.onYear([['a', 1], ['b', 2], ['c', 4]], 1, String).map((x) => [x.x, x.v]), [['b', 1], ['c', 2]]);
  const h = F.lines('t1', [{ name: 'One', color: '#fff', points: [['Jan', 1], ['Feb', null], ['Mar', 3]] }], { fmt: (v) => v + '%' });
  assert.match(h, /data-im-lines="t1"/); assert.match(h, /data-im-read="t1"/);
  assert.match(text(F.readout('t1', 1)), /Feb One –/); assert.match(text(F.readout('t1', 2)), /Mar One 3%/);
  assert.equal(F.lines('t2', [{ name: 'One', color: '#fff', points: [['Jan', 1]] }]), '', 'one point is no line');
  for (const [fn, n] of [[F.insidersHtml, 2], [F.positionHtml, 2], [F.namesHtml, 1]]) assert.ok((fn(DOCS).match(/[Cc]hange on a year/g) || []).length >= n - 1, fn.name);
  assert.deepEqual([1, 2, 3, 11, 12, 21, 58, 100].map(F.ordinal), ['1st', '2nd', '3rd', '11th', '12th', '21st', '58th', '100th']);
});

test('the page loads the file after the desk, and links the pages that stay', () => {
  const at = (s) => PAGE.indexOf(s);
  assert.ok(at('/jh-institutional-money.js') < at('/jh-institutional-money-more.js') && at('/jh-institutional-money-more.js') < at('/jh-institutional-money-fold.js') && at('/jh-institutional-money-fold.js') < at('JHInstitutionalMoney.mount'));
  assert.ok(SRC.slice(0, 400).includes('jh-reskin-skip'));
  for (const m of SRC.matchAll(/href=\\?"\/([a-z0-9\-/]+\.html)/g)) assert.ok(fs.existsSync(path.join(ROOT, m[1])), m[1]);
  for (const id of ['whales', 'insiders', 'positioning']) assert.ok(SRC.includes('M.addTab({ id: "' + id + '"'), id);
});
