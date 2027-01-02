// jh-ind-calc.js against plain second workings of each formula, and its rules: no look ahead, crosses, what came after. Made-up bars.
const test = require('node:test'), assert = require('node:assert'), K = require('../jh-ind-calc.js');
function make(n, seed) { let s = seed || 7, p = 50; const r = () => (s = (s * 16807) % 2147483647) / 2147483647, b = { at: 0, n, o: new Float64Array(n), h: new Float64Array(n), l: new Float64Array(n), c: new Float64Array(n), v: new Float64Array(n) }; for (let i = 0; i < n; i++) { const o = p * (1 + (r() - 0.5) * 0.01), c = o * (1 + (r() - 0.48) * 0.04); b.o[i] = o; b.c[i] = c; b.h[i] = Math.max(o, c) * (1 + r() * 0.01); b.l[i] = Math.min(o, c) * (1 - r() * 0.01); b.v[i] = Math.round(1e6 * (0.5 + r())); p = c; } return b; }
const B = make(500), M = make(500, 99).c, near = (a, b, m) => assert.ok(Math.abs(a - b) < 1e-7 * Math.max(1, Math.abs(b)), (m || '') + ' ' + a + ' ' + b), one = (k, p, o) => K.read({ k, p, o }, B, M, {});
const mean = (a) => a.reduce((x, y) => x + y, 0) / a.length, last = (x, i, n) => Array.from(x.slice(i - n + 1, i + 1));
test('Wilder\'s RSI gives the figures of his published example', () => {
  const c = [44.3389, 44.0902, 44.1497, 43.6124, 44.3278, 44.8264, 45.0955, 45.4245, 45.8433, 46.0826, 45.8931, 46.0328, 45.6140, 46.2820, 46.2820, 46.0028, 46.0328, 46.4116, 46.2222, 45.6439], x = K.rsi(c, 14);
  assert.ok(Number.isNaN(x[13])); [[14, 70.53], [15, 66.32], [16, 66.55], [17, 69.41], [18, 66.36], [19, 57.97]].forEach(([i, v]) => assert.ok(Math.abs(x[i] - v) < 0.06, i + ' ' + x[i]));
});
test('averages', () => {
  const i = 321; near(one('ma', [50, 'sma'])[i], mean(last(B.c, i, 50))); let e = mean(Array.from(B.c.slice(0, 20))); for (let j = 20; j <= i; j++) e = (B.c[j] * 2 + e * 19) / 21; near(one('ma', [20, 'ema'])[i], e);
  near(one('ma', [5, 'wma'])[i], (5 * B.c[i] + 4 * B.c[i - 1] + 3 * B.c[i - 2] + 2 * B.c[i - 3] + B.c[i - 4]) / 15); near(one('dist', [50, 'sma'])[i], 100 * (B.c[i] / mean(last(B.c, i, 50)) - 1)); assert.ok(Number.isNaN(one('ma', [50, 'sma'])[48]));
});
test('bands, channel and squeeze', () => {
  const i = 300, w = last(B.c, i, 20), m = mean(w), d = Math.sqrt(mean(w.map((x) => (x - m) ** 2))); near(one('bb', [20, 2], 'u')[i], m + 2 * d); near(one('bb', [20, 2], 'b')[i], 100 * (B.c[i] - m + 2 * d) / (4 * d)); near(one('bb', [20, 2], 'w')[i], 400 * d / m);
  near(one('hilo', [50], 'h')[i], Math.max(...B.h.slice(i - 50, i))); near(one('hilo', [50], 'l')[i], Math.min(...B.l.slice(i - 50, i)));
  const tr = (j) => Math.max(B.h[j] - B.l[j], Math.abs(B.h[j] - B.c[j - 1]), Math.abs(B.l[j] - B.c[j - 1])), a = mean(Array.from({ length: 20 }, (_, q) => tr(i - q))); assert.strictEqual(one('sq', [20, 2, 1.5])[i], 2 * d < 1.5 * a ? 1 : 0);
});
test('oscillators', () => {
  const i = 222, hh = (n, j = i) => Math.max(...B.h.slice(j - n + 1, j + 1)), ll = (n, j = i) => Math.min(...B.l.slice(j - n + 1, j + 1)), k = (j) => 100 * (B.c[j] - ll(14, j)) / (hh(14, j) - ll(14, j));
  near(one('stoch', [14, 3, 3], 'k')[i], (k(i) + k(i - 1) + k(i - 2)) / 3); near(one('wr', [14])[i], k(i) - 100);
  const t = (j) => (B.h[j] + B.l[j] + B.c[j]) / 3, T = Array.from({ length: 20 }, (_, q) => t(i - q)), m = mean(T); near(one('cci', [20])[i], (t(i) - m) / (0.015 * mean(T.map((x) => Math.abs(x - m)))));
  let u = 0, d = 0; for (let j = i - 13; j <= i; j++) (t(j) > t(j - 1)) ? u += t(j) * B.v[j] : d += t(j) * B.v[j]; near(one('mfi', [14])[i], 100 - 100 / (1 + u / d));
  let f = 0, v = 0; for (let j = i - 19; j <= i; j++) { f += ((B.c[j] - B.l[j]) - (B.h[j] - B.c[j])) / (B.h[j] - B.l[j]) * B.v[j]; v += B.v[j]; } near(one('cmf', [20])[i], f / v);
  near(one('rv', [20])[i], B.v[i] / mean(last(B.v, i - 1, 20))); near(one('chg', [5])[i], 100 * (B.c[i] / B.c[i - 5] - 1)); near(one('rs', [63])[i], 100 * (B.c[i] / B.c[i - 63] - M[i] / M[i - 63]));
  const up = last(B.h, i, 26), at = up.lastIndexOf(Math.max(...up)); near(one('aroon', [25], 'u')[i], 100 * at / 25);
  const E = (n) => K.ema(B.c, n), x = E(12)[i] - E(26)[i]; near(one('macd', [12, 26, 9], 'x')[i], x); near(one('macd', [12, 26, 9], 'h')[i], x - one('macd', [12, 26, 9], 's')[i]);
});
test('ADX, Supertrend and SAR on a market that only rises, then only falls', () => {
  const n = 200, b = { at: 0, n, o: new Float64Array(n), h: new Float64Array(n), l: new Float64Array(n), c: new Float64Array(n), v: new Float64Array(n).fill(1) }; for (let i = 0; i < n; i++) { const c = i < 120 ? 100 + i : 219 - 2 * (i - 119); b.c[i] = c; b.o[i] = c; b.h[i] = c + 1; b.l[i] = c - 1; }
  const a = K.adx(b, 14), s = K.supertrend(b, 10, 3), p = K.sar(b, 0.02, 0.2); near(a[0][110], 100); assert.ok(a[1][110] > a[2][110] && a[1][190] < a[2][190]); assert.deepStrictEqual([s[1][110], s[1][190]], [1, -1]); assert.ok(s[0][110] < b.l[110] && s[0][190] > b.h[190]); assert.ok(p[110] < b.l[110] && p[190] > b.h[190]);
});
test('no indicator looks ahead: cutting the later bars off changes nothing before them', () => {
  const n = 420, S = { at: 0, n, o: B.o.slice(0, n), h: B.h.slice(0, n), l: B.l.slice(0, n), c: B.c.slice(0, n), v: B.v.slice(0, n) };
  for (const d of K.LIST) for (const o of d.o) { const r = { k: d.id, o: o[0] }, a = K.read(r, B, M, {}), b = K.read(r, S, M.slice(0, n), {}); for (let i = 0; i < n; i++) assert.ok(a[i] === b[i] || (Number.isNaN(a[i]) && Number.isNaN(b[i])), d.id + ' ' + o[0] + ' ' + i); assert.ok(a[n - 1] === a[n - 1], d.id + ' ' + o[0] + ' has a figure'); }
});
test('settings are kept in range, wrong ones fall back', () => { assert.deepStrictEqual(K.settings({ k: 'ma', p: [9999, 'nope'] }), [300, 'sma']); assert.deepStrictEqual(K.settings({ k: 'bb', p: ['x'] }), [20, 2]); assert.deepStrictEqual(K.settings({ k: 'rsi', p: [7.6] }), [8]); });
test('a cross counts from its day, for as many bars as asked; rising and falling look that many bars back', () => {
  const n = 10, c = Float64Array.from([5, 4, 3, 2, 3, 4, 5, 6, 7, 6]), b = { at: 0, n, o: c, h: c, l: c, c, v: c }, h = (op, v, k) => Array.from(K.holds({ a: { k: 'px', o: 'c' }, op, b: { v }, n: k }, b, c, {}).t).join('');
  assert.strictEqual(h('xa', 3.5, 1), '0000010000'); assert.strictEqual(h('xa', 3.5, 3), '0000011100'); assert.strictEqual(h('xb', 3.5, 2), '0011000000'); assert.strictEqual(h('gt', 5, 1), '0000000111'); assert.strictEqual(h('up', 0, 2), '0000011110'); assert.strictEqual(h('dn', 0, 1), '0111000001');
  const s = (any) => Array.from(K.scan([{ a: { k: 'px', o: 'c' }, op: 'gt', b: { v: 4 } }, { a: { k: 'px', o: 'c' }, op: 'up', n: 1 }], any, b, c).t).join(''); assert.strictEqual(s(false), '0000001110'); assert.strictEqual(s(true), '1000111111');
});
test('what came after: only the first bar of a spell, only where the days after it are known', () => {
  const n = 30, c = Float64Array.from({ length: n }, (_, i) => 100 + i), b = { at: 0, n, c }, t = new Uint8Array(n); [5, 6, 7, 20, 27].forEach((i) => { t[i] = 1; }); const r = K.after(t, b, c, 5, 5); assert.deepStrictEqual(r.map((x) => x[0]), [5, 20]); near(r[0][1], 100 * (110 / 105 - 1)); near(r[0][1], r[0][2]);
});
test('a packed name opens to its bars', () => {
  const b = K.open([2, 2, [10000, 50, -25], [-10, 5, 0], [20, 0, 3], [0, 10, 1], [12, 0, 5]], 5); assert.strictEqual(b.n, 3); assert.deepStrictEqual(Array.from(b.c), [100, 100.5, 100.25]); assert.deepStrictEqual(Array.from(b.o), [99.9, 100.05, 100.5]); assert.deepStrictEqual(Array.from(b.h), [100.2, 100.5, 100.53]); assert.deepStrictEqual(Array.from(b.l), [99.9, 99.95, 100.24]); assert.deepStrictEqual(Array.from(b.v), [12000, 0, 5000]);
});
