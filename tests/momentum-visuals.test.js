'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const root = path.join(__dirname, '..');
function load() {
  const ctx = { window: {}, console };
  vm.createContext(ctx);
  vm.runInContext(fs.readFileSync(path.join(root, 'jh-momentum-visuals.js'), 'utf8'), ctx);
  return ctx.window.JHMomentumVisuals;
}

test('quadrants follow 3-month and 1-month return against the S&P 500', () => {
  const M = load();
  assert.strictEqual(M.quadrant(5, 2), 'lead');
  assert.strictEqual(M.quadrant(5, -2), 'weak');
  assert.strictEqual(M.quadrant(-5, -2), 'lag');
  assert.strictEqual(M.quadrant(-5, 2), 'imp');
  assert.strictEqual(M.quadrant(null, 2), null);
});

test('sector board puts the S&P 500 first, then sectors strongest first', () => {
  const M = load();
  const D = { tiles: [
    { t: 'A', k: 's', sp: true, g1: 'Tech', rs: 90, x21: 4, x63: 10, x126: 20, sz: 100, ma: 3 },
    { t: 'B', k: 's', sp: true, g1: 'Tech', rs: 70, x21: 2, x63: 6, x126: 8, sz: 50, ma: 2 },
    { t: 'C', k: 's', sp: true, g1: 'Energy', rs: 20, x21: -3, x63: -9, x126: -5, sz: 80, ma: 0 },
    { t: 'D', k: 's', sp: false, g1: 'Energy', rs: 99, x21: 9, x63: 9, sz: 5 },
    { t: 'E', k: 'e', sp: true, g1: 'Tech', rs: 1, x21: 0, x63: 0, sz: 5 }
  ] };
  const rows = M.sectorBoard(D);
  assert.strictEqual(rows[0].name, 'S&P 500');
  assert.strictEqual(rows[0].bench, true);
  assert.strictEqual(rows[0].n, 3);
  assert.strictEqual(rows.slice(1).map(r => r.name).join(','), 'Tech,Energy');
  assert.strictEqual(rows[1].rank, 80);
  assert.strictEqual(rows[1].above, 50);
  const q = M.quadCounts(M.members(D));
  assert.deepStrictEqual(JSON.parse(JSON.stringify(q)), { lead: 2, weak: 0, lag: 1, imp: 0 });
});

test('monthly closes give 12-month change and 12-1 momentum, with turns', () => {
  const M = load();
  const bars = [];
  for (let i = 0; i < 30; i++) {
    const y = 2000 + Math.floor(i / 12), m = String(i % 12 + 1).padStart(2, '0');
    bars.push({ d: y + '-' + m + '-10', c: 50 });
    bars.push({ d: y + '-' + m + '-28', c: i < 18 ? 100 + i : 117 - (i - 17) * 4 });
  }
  const mon = M.monthly(bars);
  assert.strictEqual(mon.length, 30);
  assert.strictEqual(mon[0].c, 100);
  const s = M.momSeries(mon);
  assert.strictEqual(s.length, 18);
  assert.ok(Math.abs(s[0].yoy - 12) < 1e-9);
  assert.ok(Math.abs(s[0].mom - 11) < 1e-9);
  const t = M.turns(s);
  assert.ok(t.some(x => x.dir === 'off'));
});

test('momentum.html mounts the visuals ahead of the old sector list', () => {
  const html = fs.readFileSync(path.join(root, 'momentum.html'), 'utf8');
  const a = html.indexOf('<section id="mv" data-jh-own-order>');
  assert.ok(a > 0);
  assert.ok(html.indexOf('/jh-momentum-visuals.js') > a);
  assert.ok(html.indexOf('Sector momentum breakdown') > a);
});
