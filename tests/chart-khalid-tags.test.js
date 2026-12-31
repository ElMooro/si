// Marker color tags on the indicators in the Khalid menu (Khalid, Dec 28 2026 18:23 UTC: "Add market yellow, green, orange, red color
// tags all in marker super bright to khalid indicators so i can color tag them. The ones i color tag move to the top").
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const T = require('../jh-chart-khalid-tags.js');

test('four colors in the order he named them, all bright enough for black letters', () => {
  assert.deepEqual(T.COLORS.map((c) => c[0]), ['yellow', 'green', 'orange', 'red']);
  const lin = (v) => { v /= 255; return v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; };
  T.COLORS.forEach(([n, h]) => { const [r, g, b] = [1, 3, 5].map((i) => lin(parseInt(h.slice(i, i + 2), 16))); assert.ok((0.2126 * r + 0.7152 * g + 0.0722 * b + 0.05) / 0.05 > 4.5, n); });
});

test('tagged ones stand by color, the newest first inside a color; a removed tag is gone', () => {
  let d = T.tidy(null);
  d = T.put(d, 'kh-a', 'red', 10); d = T.put(d, 'kh-b', 'yellow', 20); d = T.put(d, 'rsi', 'yellow', 30); d = T.put(d, 'kh-c', 'green', 40);
  assert.deepEqual(T.order(d).map((x) => x.id), ['rsi', 'kh-b', 'kh-c', 'kh-a']);
  assert.deepEqual(T.order(d, 'red').map((x) => x.id), ['kh-a', 'rsi', 'kh-b', 'kh-c']);          // the S&P 500 drop box: red ahead of the rest
  d = T.put(d, 'rsi', '', 50);
  assert.deepEqual(T.order(d).map((x) => x.id), ['kh-b', 'kh-c', 'kh-a']);
  assert.equal(T.put(d, 'rsi', 'red', 1).m['l:rsi'].at, 51);                        // a slow clock never loses to an older tag
});

test('two devices never undo each other, and what is not a tag is dropped', () => {
  const a = T.put(T.put(null, 'kh-a', 'red', 10), 'kh-b', 'green', 10), b = T.put(T.put(null, 'kh-a', '', 20), 'kh-c', 'orange', 5);
  const x = T.merge(a, b), y = T.merge(b, a);
  assert.ok(T.same(x, y));
  assert.deepEqual(T.order(x).map((t) => t.id + ':' + t.color), ['kh-b:green', 'kh-c:orange']);
  assert.deepEqual(T.tidy({ m: { 'l:a"><b': { n: 'red', at: 1 }, 'l:ok': { n: 'pink', at: 1 }, 'x:1': { n: 'red', at: 1 }, 'l:no': { n: 'red' } } }).m, { 'l:ok': { n: '', at: 1 } });
});

test('the menu draws the tagged group first, and a tag moves a row there and back', () => {
  const store = {}, nodes = {};
  const el = () => ({ style: {}, setAttribute() {}, appendChild() {}, addEventListener(k, f) { this['on_' + k] = f; }, classList: { s: new Set(), add(x) { this.s.add(x); }, remove(x) { this.s.delete(x); }, contains(x) { return this.s.has(x); }, toggle(x, v) { v ? this.s.add(x) : this.s.delete(x); } }, querySelector() { return null; }, querySelectorAll() { return []; }, getBoundingClientRect() { return { left: 0, bottom: 0 }; }, contains() { return true; } });
  const doc = { readyState: 'loading', hidden: false, head: el(), body: el(), documentElement: el(), addEventListener() {}, getElementById: (i) => nodes[i] || null, createElement: el, querySelector: () => null };
  doc.body.appendChild = (n) => { nodes[n.id] = n; };
  const win = { document: doc, innerWidth: 400, addEventListener() {}, localStorage: { getItem: (k) => store[k] ?? null, setItem: (k, v) => { store[k] = String(v); } }, jhIndFavList: () => ['rsi'], jhIndicatorOn: () => false };
  const run = (f) => vm.runInNewContext(read(f), { window: win, setInterval() {}, setTimeout() {}, clearTimeout() {}, Date, JSON, console });
  run('jh-chart-khalid-tags.js'); run('jh-chart-khalid-ind.js'); run('jh-chart-khalid.js');
  const it = (id, v) => ({ id, name: 'Gauge ' + id, kind: 'danger', idea: '', born: 1, parts: [], n_parts: 0, verdict: v, today: { v: 50 }, records: [{ ask: 'the S&P 500 falls 5% or more within 3 months' }] });
  win.JHKhalidInd._set({ as_of: 'x', tried: {}, items: [it('a', 'held'), it('b', 'none')] }, {});
  win.jhKhalid.open();
  const m = nodes['jhk-menu'], rows = () => [...m.innerHTML.matchAll(/data-row='([^']+)'/g)].map((x) => x[1]);
  assert.deepEqual(rows(), ['kh-a', 'kh-b', 'rsi']);
  assert.ok(!m.innerHTML.includes('Your color tags'));
  win.JHKhalidTags.set('rsi', 'red'); win.JHKhalidTags.set('kh-b', 'yellow'); win.jhKhalid.paint();
  assert.deepEqual(rows(), ['kh-b', 'rsi', 'kh-a']);
  assert.ok(m.innerHTML.indexOf('Your color tags') < m.innerHTML.indexOf('From your brain notes'));
  assert.ok(m.innerHTML.includes('#fff200') && m.innerHTML.includes('No edge found'), 'a tagged one still says what its record is');
  win.JHKhalidTags.set('kh-b', ''); win.JHKhalidTags.set('rsi', ''); win.jhKhalid.paint();
  assert.deepEqual(rows(), ['kh-a', 'kh-b', 'rsi']);
});

test('the menu loads it, and the door keeps the tags in a slot of their own', () => {
  assert.match(read('jh-chart-khalid.js'), /\["jh-chart-khalid-tags\.js", \d+\]/);
  assert.match(read('cloudflare/workers/justhodl-door/src/index.js'), /case '\/_door\/tags':[\s\S]{0,700}slot: url\.pathname\.slice\(7\)/);
});
