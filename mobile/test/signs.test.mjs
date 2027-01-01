import test from 'node:test';
import assert from 'node:assert/strict';
import * as G from '../ui/src/lib/signs.js';
import { spxGauges } from '../scripts/build.mjs';

const cat = spxGauges(), d = { best: ['spsemi'], gauges: { spcta: { t: 20818, v: -9, a: 47, f: 9500, h: 19 }, spsemi: { t: 20818, v: 1, a: 1, f: 9500, h: 90 }, nope: { t: 1, v: 1, h: 1, f: 1 } }, score: { spcta: { q: { '6m': [50, 50, 1, 1, -0.5, 6.17, 9, 'none'] } } } };
test('the chart\'s own box gives every gauge its name and meaning', () => {
  assert.ok(Object.keys(cat).length > 45); assert.equal(cat.spcta.n, 'Trend funds\' S&P 500 position'); for (const [id, f] of Object.entries(cat)) assert.ok(f.n && f.g && f.what && f.src && f.every, id);
});
test('readings, hope and turns', () => {
  const l = G.signs(d, { week: 2973, rows: { spcta: { k: 'likely', d: -1, w: 2972 }, spsemi: { k: 'turned', d: 1, w: 2900 } } }, cat);
  assert.deepEqual(l.map((x) => x.id), ['spcta', 'spsemi']); assert.equal(l[0].year, -56); assert.equal(G.show(l[0].f, l[0].v), '−9%'); assert.equal(G.show(l[0].f, 56, true), '+56 points'); assert.equal(G.turnWord(l[0].turn), 'Turn down likely'); assert.equal(l[0].turn.bad, true); assert.equal(l[1].turn, null); assert.equal(l[1].best, true);
  assert.deepEqual([5, 30, 50, 70, 95].map(G.WORD), ['Gloomy', 'Leans gloomy', 'In the middle', 'Leans hopeful', 'Hopeful']); assert.deepEqual(G.count(l), { up: 1, dn: 1, of: 2 });
  assert.match(G.worth(d, 'spcta'), /stood −0\.5% on average, after any day \+6\.2%\. It did not call/); assert.equal(G.worth(d, 'x'), '');
});
test('its history: one a week, from 1996, and the change on a year', () => {
  const n = 800, x = { d: 9000, g: Array(n - 1).fill(7), v: Array.from({ length: n }, (_, i) => i) }, l = G.line(x), y = G.line(x, true);
  assert.ok(l[0][0] >= '1996-01-01' && l.at(-1)[1] === 799); assert.ok(y.every((p) => p[1] === 53 || p[1] === 52)); assert.deepEqual(G.line(null), []);
});
test('a company\'s own headlines stand alone when there are enough', async () => {
  const { about } = await import('../ui/src/lib/heads.js'), l = ['Nvidia rises', 'NVDA calls', 'Chips from Nvidia', 'Ford recalls'].map((title) => ({ title }));
  assert.equal(about(l, 'NVDA', 'NVIDIA Corporation').length, 3); assert.equal(about(l, 'F', 'Ford Motor').length, 4);
});
