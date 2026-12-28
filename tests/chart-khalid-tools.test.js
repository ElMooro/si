// Chart tools built from what Khalid's brain notes come back to (Khalid, Dec 28 2026 18:41 UTC: "keep scanning my brain to read the
// notes to determine if there are any new indicators or chart tools you can build. Test them first and give them a score").
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const T = require('../jh-chart-khalid-tools.js');
const read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8');
const DAY = 86400, T0 = Date.UTC(1996, 0, 2) / 1000;

function rng(s) { return () => { s = (s * 1664525 + 1013904223) % 4294967296; return s / 4294967296; }; }
function smooth(r, n, w) { const a = Array.from({ length: n + w }, () => r() - 0.5); let t = 0; const o = []; a.forEach((x, i) => { t += x - (i >= w ? a[i - w] : 0); if (i >= w) o.push(t); }); const m = Math.max(...o.map(Math.abs)); return o.map((x) => x / m); }
function market(n, seed) {                       // a market that falls in slow waves that never repeat, and a gauge that sees them or not
  const r = rng(seed), bars = [], wave = smooth(r, n + 40, 120);
  let p = 100;
  for (let i = 0; i < n; i++) { const w = wave[i]; p *= Math.exp(0.0004 - 0.005 * w + (r() - 0.5) * 0.018); bars.push({ time: T0 + Math.round(i * 1.45) * DAY, close: p }); }
  return { bars, wave, r };
}

test('what came next is only counted once it is complete', () => {
  assert.deepStrictEqual(T.outcome([100, 99, 98, 94, 97, 100, 101], { what: 'fall5', n: 3 }), [1, 1, 0, 0, null, null, null]);
  assert.deepStrictEqual(T.outcome([100, 110, 121], { what: 'up', n: 1 }).map((v) => v && Math.round(v)), [10, 10, null]);
  assert.deepStrictEqual(T.ranks([3, 1, 3, 2]), [3.5, 1, 3.5, 2]);
});

test('a gauge that foresees falls holds up, a blind one and a reversed one do not', () => {
  const m = market(7600, 7), claim = { what: 'fall5', n: 63, dir: 1 };
  const sees = T.ranks(m.bars.map((_, i) => 50 + 49 * m.wave[i + 30])).map((v) => v / 76), against = sees.map((v) => 100 - v), blind = smooth(m.r, 7600, 120).map((v) => 50 + 49 * v);
  const a = T.score(m.bars, sees, claim), b = T.score(m.bars, against, claim), c = T.score(m.bars, blind, claim);
  assert.strictEqual(a.verdict, 'held'); assert.ok(a.late.order > 60 && a.late.high > a.late.usual && a.late.p <= 0.05);
  assert.strictEqual(b.verdict, 'none'); assert.notStrictEqual(c.verdict, 'held');
  assert.strictEqual(T.score(m.bars.slice(-900), sees.slice(-900), claim).verdict, 'short');
});

test('today is laid on its own high and matched at the same distance from the top', () => {
  const px = Array.from({ length: 700 }, (_, i) => (i < 640 ? 100 + i * 0.1 : 164 - (i - 640) * 0.5));
  const same = Array.from({ length: 505 }, (_, i) => { const j = 640 - 252 + i; return j < 700 ? px[j] / px[640] * 100 : 80; });
  const other = Array.from({ length: 505 }, (_, i) => 100 - Math.abs(i - 252) * 0.1 * (i > 252 ? 0.1 : -1));
  const c = T.compare(px, [{ id: 'other', v: other }, { id: 'same', v: same }]);
  assert.strictEqual(c.since, 59); assert.strictEqual(c.rows[0].id, 'same'); assert.ok(c.rows[0].r > 0.999);
  assert.strictEqual(c.now.length, 253); assert.ok(Math.max(...c.now) === 100);
  assert.strictEqual(T.compare(px.slice(0, 200), []), null);
});

test('the menu loads them, and their data is made by the same nightly test', () => {
  const menu = read('jh-chart-khalid.js'), src = read('jh-chart-khalid-tools.js'), build = read('scripts/khalid_ind/build.py');
  assert.ok(menu.includes('"jh-chart-khalid-tools.js"') && menu.includes('JHKhalidTools.menuHtml()'));
  ['tops', 'levels'].forEach((f) => assert.ok(src.includes('/data/khalid-indicators/' + f + '.json') && build.includes('files["' + f + '"]')));
  const py = read('scripts/khalid_ind/tools.py');
  [...py.matchAll(/, "([A-Z0-9=]+)"\)[,\]]/g)].forEach((m) => assert.ok(src.includes(m[1]), m[1]));
});
