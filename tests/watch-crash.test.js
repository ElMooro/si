'use strict';
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('fs'), path = require('path');
const W = require('../jh-watch-crash.js'), E = require('../jh-watch-edge.js'), html = fs.readFileSync(path.join(__dirname, '../barometers.html'), 'utf8');
const line = (v) => Array.from({ length: 55 }, () => v);
const doc = (o) => Object.assign({ how: 'share', n: 60, now: 28, usual: 26, since: 12, top: '2026-10-09', at: { 2008: 50, Covid: 38, 2000: 30, 2018: 20 }, then: { 2008: 55, Covid: 81 }, lines: { 2008: line(40), Covid: line(50), 2000: line(20) }, today: line(28), later: [44, 10, .153, 1985], luck: [22, 135, 12.3] }, o);
const row = (s, c, o) => Object.assign({ s, n: s, w: 1, z: 1, c }, o);
test('both crashes, the usual week and the times nothing followed are always said together', () => {
  const d = doc(); assert.equal(W.head(d), 'It warned before both crashes');
  const t = W.say(d) + W.falseA(d) + W.luck(d); for (const x of ['28%', '55%', '81%', '26%', '44 separate times', '<b>10</b> of them', '<b>34</b>', '22 of 135', 'about 12', 'more in it than luck']) assert.ok(t.includes(x), x);
  assert.equal(W.head(doc({ at: { 2008: 27, Covid: 27 } })), 'It gave no early warning before either crash'); assert.equal(W.head(doc({ at: { Covid: 60 } })), 'It warned before Covid, and was too young for 2008');
  assert.ok(W.luck(doc({ luck: [30, 332, 30.4] })).includes('no more than luck'));
});
test('the picture draws the two crashes, the other falls and today', () => { const g = W.over(doc(), 700, 300); assert.equal((g.match(/<path /g) || []).length, 4); assert.ok(!/NaN|undefined/.test(g)); });
test('the earliest in both come first and a quiet ticker says why', () => {
  const a = row('A', ['E', -1, 20, -10, 60, -5, 0, 30, '10000001', 'f', 'f', 'f']), b = row('B', ['E', 1, 50, 10, 40, 5, 1, 30, '00000000', 'f', 'f', 'f']), c = row('C', ['C', -1, 0, -40, 0, -30, 0, 20, '00000000', 'f', 'f', 'f']);
  assert.deepEqual(W.order([a, b, c], 'both').map((r) => r.s), ['B', 'A']); assert.deepEqual(W.order([a, b, c], 'now').map((r) => r.s), ['B']);
  assert.equal(W.role(c), 'D'); assert.equal(W.quiet(Object.assign({}, c, { tw: 'FRED:X' })), 'counted once, with X'); assert.equal(W.quiet(row('D', ['S', 0], { w: 0, no: 'free' })), 'no vote: no steady role found'); assert.equal(W.quiet(Object.assign({}, a, { z: .1 })), 'near its usual today');
  for (const k of 'EeWSMYF') assert.ok(W.ROLE[k]); assert.ok(W.bits('0000000000fff', '#fff').includes('<rect x="40"'));
});
test("an engine's page shows both crashes beside today only where they belong", () => {
  const t = { crash: doc() }, h = E.crash(t); for (const x of ['12 weeks after the 2007 top', '55%', 'Today, 12 weeks after the last', 'A usual week', '44 times since 1985']) assert.ok(h.includes(x), x);
  assert.equal(E.crash({}), ''); assert.equal(E.crash({ crash: doc({ at: {}, then: {} }) }), '');
});
test('the page loads it before the page script and keeps the fairer test in sight', () => { assert.ok(html.indexOf('/jh-watch-crash.js?v=') > 0 && html.indexOf('/jh-watch-crash.js?v=') < html.indexOf('/jh-barometers.js?v=')); assert.ok(fs.readFileSync(path.join(__dirname, '../jh-watch-crash.js'), 'utf8').includes('The other falls are the fairer test')); });
