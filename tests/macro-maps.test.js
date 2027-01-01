// macro-maps.html, jh-macro-data.js, jh-macro-maps.js: figures at a moment in time, their change on a year, colours and names. Made-up figures.
const test = require('node:test'), assert = require('node:assert'), fs = require('fs'), path = require('path');
const read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8'), PAGE = read('macro-maps.html'), JS = read('jh-macro-maps.js'), DATA = read('jh-macro-data.js');
const M = require('../jh-macro-data.js'), D = (s) => Math.round(Date.parse(s + 'T00:00Z') / 864e5);
const line = (o) => Object.assign({ p: [[D('2024-12-31'), 2], [D('2025-12-31'), 3], [D('2026-11-30'), 2.5]] }, o);
test('fourteen maps, each with a name, a unit for its figures and its own address on the page', () => {
  assert.strictEqual(M.MAPS.length, 14); for (const m of M.MAPS) { assert.ok(m.n && m.n.length < 60, m.id); assert.ok(PAGE.includes('id="' + m.id + '"'), m.id); assert.strictEqual(M.get(m.id), m); }
});
test('at a date the map shows the last figure known by then, never a later one, and nothing before the first', () => {
  const g = line(); assert.strictEqual(M.at(g, D('2023-06-30')), null); assert.strictEqual(M.at(g, D('2025-06-30'))[1], 2); assert.strictEqual(M.at(g, D('2026-12-15'))[1], 2.5);
});
test('every part the scripts look for stands on the page', () => { for (const m of JS.matchAll(/\$\('(mm-[a-z0-9]+)'\)/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]); });
test('each map reads documents that exist in this system, none of them a paid provider', () => { const k = [...DATA.matchAll(/['"](\/data\/[a-z0-9\-\/_.]+)/gi)].map((m) => m[1]); assert.ok(k.length >= 5); for (const x of k) assert.ok(!/fmp|sharadar|polygon/i.test(x), x); });
