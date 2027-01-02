'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { crisisFrom } = require('../src/main/crisisalarm');
const { Watcher } = require('../src/main/watch');
const NOW = Date.parse('2027-01-02T15:00:00Z');
const doc = (level, x = {}) => ({ generated_at: '2027-01-02T13:25:00Z', level, since: '2026-03-30', say: 'Words.', cash: 'Cash means Treasury bills.', readings: [{ name: 'Dollar index', words: 'Rising.' }], ...x });
test('each level has its word and its day, and only the red one flashes', () => {
  assert.deepStrictEqual([0, 1, 2, 3].map(l => crisisFrom(doc(l), NOW)).map(c => [c.level, c.word, c.flash]), [[0, 'Calm', false], [1, 'Warning', false], [2, 'Major warning', false], [3, 'RED CRISIS: CASH', true]]);
  const c = crisisFrom(doc(2), NOW);
  assert.strictEqual(c.since, 'Mar 30, 2026'); assert.match(c.tip, /^Level 2 of 3 since Mar 30, 2026\. Words\.\nDollar index: Rising\.$/);
  assert.match(crisisFrom(doc(3), NOW).tip, /Cash means Treasury bills/);
});
test('a missing, old or broken reading is never red', () => {
  for (const d of [null, {}, doc(3, { generated_at: '2026-12-30T13:25:00Z' }), doc(3, { generated_at: 'x' }), doc(7), doc(null), doc(3, { readings: null })]) { const c = crisisFrom(d, NOW); assert.strictEqual(c.level, null); assert.strictEqual(c.flash, false); assert.match(c.tip, /buys stay closed/); }
});
test('the app reads it with its other readings, even when none of those came, and sends no notification', async () => {
  const told = [], kept = {};
  const w = new Watcher({ fetchDoc: async (p) => (p === 'data/crisis-alarm.json' ? doc(3) : null), store: { get: (k) => kept[k], set: (k, v) => { kept[k] = v; } }, notify: (n) => told.push(n), now: () => NOW });
  await w.refreshWatch();
  assert.strictEqual(w.state().crisis.level, 3); assert.strictEqual(told.length, 0);
});
