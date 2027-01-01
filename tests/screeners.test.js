// fund-screener.html and indicator-screener.html: which names pass, in which order, what is said. Made-up figures.
const test = require('node:test'), assert = require('node:assert'), fs = require('fs'), path = require('path');
const read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8'), F = require('../jh-fund-screener.js'), I = require('../jh-ind-screener.js'), K = require('../jh-ind-calc.js');
const base = { lev: 0, inv: 0, active: 0, aum: 5e9, fee: 0.05, cls: 'Equity', r1: 8, r5: 9, dd5: -15, yld: 5, pays: 4, w1f: 1e6, hi: -1, s200: 5, vol: 15, rsi: 50 }, mk = (t, o) => Object.assign({}, base, { t, name: t + ' Fund' }, o), DOC = (l) => { const c = [...new Set(l.flatMap(Object.keys))]; return { columns: c, rows: l.map((r) => c.map((k) => (r[k] === undefined ? null : r[k]))) }; };
const ALL = F.rows(DOC([mk('SPY'), mk('A'), mk('B', { r5: 20, aum: 1e9 }), mk('C', { lev: 1, r5: 99 }), mk('D', { aum: 1e7, r5: 50 }), mk('E', { cls: 'Fixed Income', r5: null, w1f: -2e6 })])), S = (o) => F.screen(ALL, Object.assign({ ready: 'all', pick: {}, num: [], sort: 'aum', dir: -1 }, o), '2026-12-31').map((r) => r.t).join('');
test('funds: screens, filters, order; the S&P 500 stands apart and blanks go last', () => {
  assert.strictEqual(S({}), 'ACEBD'); assert.strictEqual(S({ ready: 'best-five', sort: 'r5' }), 'BA'); assert.strictEqual(S({ sort: 'r5' }), 'CDBAE'); assert.strictEqual(S({ sort: 'r5', dir: 1 }), 'ABDCE'); assert.strictEqual(S({ pick: { cls: 'Fixed Income' } }), 'E'); assert.strictEqual(S({ ready: 'money-out', sort: 'w1f', dir: 1 }), 'E');
  assert.strictEqual(S({ num: [{ k: 'aum', lo: 500, hi: 2000 }] }), 'B'); assert.strictEqual(S({ num: [{ k: 'r5', lo: 10, hi: '' }] }), 'CBD'); assert.strictEqual(S({ q: 'b' }), 'B'); assert.strictEqual(S({ q: 'fund' }).length, 5);
});
test('funds: figures as people write them, every column named, every ready-made screen has its address', () => {
  assert.deepStrictEqual([F.say('aum', 1.07e12)[0], F.say('w1f', -8.52e8)[0], F.say('y1', 6.08)[0], F.say('y1', -0.01)[0], F.say('beta', 1.246)[0], F.say('yld', null)[0]], ['$1.07T', '−$852M', '+6.1%', '−0.01%', '1.25×', '–']);
  for (const s of F.SETS) for (const k of s[2].split(' ')) assert.ok(F.COL[k], k); const P = read('fund-screener.html'); for (const r of F.READY) assert.ok(P.includes('<i id="' + r.id + '">'), r.id);
  for (const m of read('jh-fund-screener.js').matchAll(/\$\('(fs-[a-z]+)'\)/g)) assert.ok(P.includes('id="' + m[1] + '"'), m[1]);
});
test('indicators: every ready-made screen is valid, in plain words, and has its address', () => {
  const P = read('indicator-screener.html'); for (const r of I.READY) { assert.ok(P.includes('<i id="' + r.id + '">'), r.id); for (const c of r.c()) { const w = I.words(c); assert.ok(w && !/undefined|NaN|\[object/.test(w), w); for (const x of [c.a, c.b]) if (x && x.k) { assert.ok(K.BY[x.k]); assert.ok(K.BY[x.k].o.some((o) => o[0] === x.o), x.k + x.o); assert.deepStrictEqual(K.settings(x), x.p); } } }
  assert.strictEqual(I.words(I.READY.find((r) => r.id === 'golden').c()[0]), '50-bar average crossed above 200-bar average in the last 10 bars'); assert.strictEqual(I.words(I.READY.find((r) => r.id === 'super').c()[0]), 'Supertrend 10, 3 turned up in the last 3 bars');
  for (const m of read('jh-ind-screener.js').matchAll(/\$\('(is-[a-z]+)'\)/g)) assert.ok(P.includes('id="' + m[1] + '"'), m[1]);
});
test('indicators: who passes on the last bar, over packed bars of different lengths, and what came after', () => {
  const n = 120, pack = (f) => { const c = Array.from({ length: n }, (_, i) => Math.round(100 * f(i))); return [0, 2, c.map((x, i) => (i ? x - c[i - 1] : x)), c.map(() => 0), c.map(() => 5), c.map(() => 5), c.map(() => 9)]; }, tail = (p, k) => { const c = []; p[2].reduce((a, x) => { c.push(a + x); return a + x; }, 0); const q = c.slice(k); return [k, 2, q.map((x, i) => (i ? x - q[i - 1] : x))].concat([3, 4, 5, 6].map((j) => p[j].slice(k))); };
  const up = pack((i) => 50 + i), dn = pack((i) => 200 - i), P = [{ set: 'x', days: Array.from({ length: n }, (_, i) => 'd' + String(i).padStart(3, '0')), names: { SPY: ['S', null, null], UP: ['Up', 'T', 2], DN: ['Dn', 'T', 1], YOUNG: ['Y', 'T', 3] }, bars: { SPY: pack(() => 100), UP: up, DN: dn, YOUNG: tail(up, 80) } }];
  const c = [{ a: { k: 'px', p: [], o: 'c' }, op: 'gt', b: { k: 'ma', p: [20, 'sma'], o: 'x' } }], r = I.run(P, c, false, null, 20, 20); assert.deepStrictEqual(r.hit.map((x) => x.t).sort(), ['UP', 'YOUNG']); assert.strictEqual(r.n, 3); assert.strictEqual(r.past.n, 2); assert.strictEqual(r.past.win, 100); assert.ok(r.past.over > 0); assert.deepStrictEqual(I.run(P, c, false, (t) => t === 'DN', 20, 20).hit, []);
});

test('the screens he saves follow his account', () => {
  const fs = require('node:fs'), path = require('node:path'), read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8'), nav = read('jh-nav-drawer.js');
  for (const [k, key, file] of [['fundscreens', 'jh-fund-screens', 'jh-fund-screener.js'], ['indscreens', 'jh-indicator-screens', 'jh-ind-screener.js']]) {
    assert.ok(nav.includes(`${k}: "${key}"`)); const src = read(file); assert.ok(src.includes(`KEY = '${key}'`)); assert.match(src, /ts: Date\.now\(\), list:/); assert.match(src, /__jhUserSync\.push/);
  }
});

test('a fund whose yield is one large one-time payout stays out of the income list', () => {
  const fs = require('node:fs'), src = fs.readFileSync(require('node:path').join(__dirname, '..', 'jh-fund-screener.js'), 'utf8'), f = new Function('big', 'return ' + /id: 'income'.*?f: (function \(r\) \{.*?\}) \}/.exec(src)[1])(() => true), r = { lev: 0, pays: 4, yld: 9, r1: 5 };
  assert.equal(f({ ...r, one: 30 }), true); assert.equal(f({ ...r, one: 88 }), false); assert.equal(f({ ...r, pays: 12, one: 9 }), true); assert.equal(f({ ...r, pays: 13, one: 40 }), false); assert.equal(f(r), true);
});
