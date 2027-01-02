import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, existsSync } from 'node:fs';
import { createRequire } from 'node:module';
import * as P from '../ui/src/lib/pics.js';

const ROOT = new URL('../../', import.meta.url), kit = createRequire(import.meta.url)('../../jh-engine-view.js'), src = readFileSync(new URL('jh-engine-view.js', ROOT), 'utf8');
globalThis.window = { JHEngineView: kit };
const all = P.SHELF.flatMap((s) => s[2]);
test('every picture chosen here exists in the site\'s own kit, with the file that draws it', () => {
  for (const [page] of all) { const f = P.bundle(src, kit.PAGES[page + '.html']); assert.ok(f && existsSync(new URL(f, ROOT)), page); if (!kit.VIEWS[page + '.html']) new Function('window', readFileSync(new URL(f, ROOT), 'utf8'))(globalThis.window); assert.ok(kit.VIEWS[page + '.html'], page + ' has no view'); }
  assert.equal(new Set(all.map((x) => x[0])).size, all.length);
});
test('series come as pairs, an old picture says its age', () => {
  assert.deepEqual(P.obs({ obs: [['2026-01-01', '1.5'], { date: '2026-02-01', value: 2 }, ['2026-03-01', 'x']] }), [['2026-01-01', 1.5], ['2026-02-01', 2]]);
  const now = Date.parse('2026-12-31T12:00:00Z'); assert.deepEqual(P.age(kit, { asOf: '2026-12-30' }, now), { say: 'Dec 30, 2026', old: 0 }); assert.equal(P.age(kit, { asOf: '2026-12-01' }, now).old, 30); assert.equal(P.age(kit, {}, now), null);
});
test('words for a finger', () => { assert.equal(P.touch('Hover for the latest month alone. Hover any dot for it, shown on hover.'), 'Press one for the latest month alone. Press any dot for it, shown when pressed.'); });
