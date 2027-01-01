// "The group first": find the strong group, buy its leader, never the laggard, the rule the videos in Khalid's brain repeat most about which stock
// to pick. The rule itself is scripts/khalid_ind/groups.py (run_tests.py test_groups holds the two lines this file draws by against it).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const T = require('../jh-chart-khalid-group.js');
const read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8');

test('a stock leads only when its group is strong, it beats the line, and the S&P 500 is in an uptrend', () => {
  const bars = []; for (let i = 0; i < 300; i++) bars.push({ time: (10000 + i) * 86400, close: i < 150 ? 100 : 100 + (i - 149) });
  const f = { d: [10100, 150, 7, 7, 7, 60], s: [90, 90, 79, 90, 10, 90], hi: [20, 50, 50, 500, 50, 50], lo: [0, 0, 0, 0, 300, 0] };
  const h = T.history(f, bars, () => 1);
  assert.deepStrictEqual(h.map((x) => x.kind), [null, 1, 0, 0, -1, null]);          // too short, leads, group not strong, not ahead, trails, no price for weeks
  assert.ok(Math.abs(h[1].own - 101) < 1e-9);
  assert.deepStrictEqual(T.history(f, bars, () => 0).map((x) => x.kind), [null, 0, 0, 0, 0, null]);
  assert.deepStrictEqual(T.history(f, bars, () => null).map((x) => x.kind), [null, null, null, null, null, null]);
});

test('members are found however the symbol is written', () => {
  const m = T.member('NVDA:3 BRK.B:12'); assert.strictEqual(m.NVDA, 3); assert.strictEqual(m.BRKB, 12); assert.strictEqual(m.GLD, undefined);
});

test('it is in the Khalid menu, puts the S&P 500 first, and says it does not beat holding the index', () => {
  assert.match(read('jh-chart-khalid.js'), /"jh-chart-khalid-group\.js", 1/);
  assert.match(read('jh-chart-khalid-tools.js'), /data-ktool=group/);
  const s = read('jh-chart-khalid-group.js');
  ['S&P 500, simply held', 'for comparison', 'some of it may still be luck', 'holding the S&P 500 since 2011'].forEach((w) => assert.ok(s.includes(w), w));
  assert.ok(!/setMarkers|addLineSeries/.test(s));                                   // nothing is drawn over the chart
});
