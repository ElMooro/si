// The S&P 500 drop box on chart.html (Khalid, Dec 30 2026 15:23 UTC: "add more sp 500 indicator to my chart under a drop box sp500 also
// add ccc semi worst indicator there and financial conditions indicator and us treasuries total fails to deliver and fails to receive").
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const S = require('../jh-chart-spx.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const eng = read('jh-chart-engine.js');
const L = require('./fixtures/chart-spx-box/pairs.json')['jh-chart-engine.js'];
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const DAY = 86400, day = (s) => Date.parse(s + 'T00:00:00Z') / 1000, iso = (t) => new Date(t * 1000).toISOString().slice(0, 10);

function chart() {
  const made = [], add = (kind) => (o) => { const s = { kind, o, setData(d) { s.d = d; } }; made.push(s); return s; };
  return { made, addLineSeries: add('line'), addHistogramSeries: add('bars') };
}
function window_(id, bars) {
  const c = chart(), v = { textContent: '', parentNode: { insertBefore() {} } }, out = [];
  const pts = S.draw({ c, d: bars, o: { id }, head: { querySelector: (q) => (q === '.osc-v' ? v : null) }, out, sym: 'SPY', tf: '1d' });
  return { made: c.made, text: v.textContent, pts, out };
}
const weeks = [], deliver = [], receive = [];
for (let i = 0; i < 260; i++) { weeks.push(iso(day('2020-01-01') + i * 7 * DAY)); deliver.push(50000 + i * 100); receive.push(60000 + i * 100); }
const months = []; for (let y = 2018; y < 2025; y++) for (let m = 1; m <= 12; m++) months.push(y + '-' + String(m).padStart(2, '0'));

test('every window of the box exists in the engine, once, and is drawn by this file', () => {
  const inBox = S.groups.flatMap((g) => g[1]);
  assert.strictEqual(new Set(inBox).size, inBox.length);
  for (const id of S.ids) {
    assert.ok(inBox.includes(id), id);
    assert.strictEqual(eng.split('{id:"' + id + '"').length, 2, id);
    assert.ok(new RegExp('\\{id:"' + id + '",n:"[^"]+",on:0,cat:"S&P 500",k:"spxb"').test(eng), id);
    const f = S.def(id);
    assert.ok(f.what && f.src && f.every && f.need.length && Math.abs(f.bad) === 1, id);
    assert.ok(S.record[id] && ['none', 'short'].includes(S.record[id].v), id);
  }
  for (const id of inBox.filter((x) => !S.ids.includes(x))) assert.ok(eng.includes('{id:"' + id + '"'), id + ' was already on the chart');
  for (const id of ['xeps', 'spccc', 'spfci', 'spfail']) assert.ok(inBox.includes(id));     // the ones he named
});

test('Treasury fails: two lines in billions, both sides, judged together', () => {
  S._set({ df: { weeks, cols: { 'treasury.deliver': deliver, 'treasury.receive': receive } } });
  const o = S.data('spfail');
  assert.strictEqual(o.now, 75.9); assert.strictEqual(o.now2, 85.9);
  assert.strictEqual(o.ago, 70.6);
  assert.ok(o.place > 99);
  const w = window_('spfail', weeks.map((x) => ({ time: day(x) + 8 * DAY, close: 1 })));
  assert.strictEqual(w.made.length, 2);
  assert.strictEqual(w.out.length, 2);
  assert.match(w.text, /to deliver \$76bn, to receive \$86bn/);
  assert.match(w.text, /no warning edge/);
});

test('a bar never shows a reading of a later day, and a month counts from its last day', () => {
  assert.deepStrictEqual(S.mapBars([{ time: 0 }, { time: DAY }, { time: 2 * DAY }], [0, DAY, 2 * DAY]), [0, 1, 2]);
  assert.deepStrictEqual(S.mapBars([{ time: DAY + 3600 }, { time: DAY + 7200 }], [0, DAY]), [0, 0]);
  const net = months.map((m, i) => i);
  S._set({ eg: { months, fields: { rev_net: net, margin: net, beat: net, ey: net.map(() => 4), erp: net }, sectors: {} } });
  const o = S.data('sprev');
  assert.strictEqual(iso(o.t[0]), '2018-01-31'); assert.strictEqual(iso(o.t[1]), '2018-02-28');
  const w = window_('sprev', [{ time: day('2018-02-20'), close: 1 }, { time: day('2018-02-28'), close: 1 }, { time: day('2018-03-01'), close: 1 }]);
  assert.deepStrictEqual(w.pts.map((p) => p.value), [0, 1, 1]);
  assert.strictEqual(S.data('sppe').now, 25);
});

test('a place in history uses only what was known by then, and the stressed fifth turns red', () => {
  const t = [], v = []; for (let i = 0; i < 1500; i++) { t.push(i * DAY); v.push(i % 100); }
  const p = S.places({ t, v }, 1), cut = S.places({ t: t.slice(0, 1200), v: v.slice(0, 1200) }, 1);
  assert.deepStrictEqual(p.slice(1100, 1200), cut.slice(1100, 1200));
  assert.ok(Number.isNaN(p[1000]) && p[1199] > 98 && p[1200] < 2);
  assert.ok(S.places({ t, v }, -1)[1200] > 98);
  S._set({ VIXCLS: t.map((x, i) => [day('2015-01-01') + x, v[i]]) });
  const w = window_('spvix', t.map((x) => ({ time: day('2015-01-01') + x, close: 1 }))), L2 = w.made[w.made.length - 1];
  assert.notStrictEqual(L2.d[1199].color, L2.d[1200].color);
});

test('the list and the cards print plain words only', () => {
  const list = S.menuHtml();
  for (const g of S.groups) assert.ok(list.includes(g[0].replace('&', '&amp;')), g[0]);
  for (const id of S.ids.concat('xeps')) {
    const c = S.cardHtml(id) + S.tip(id);
    assert.ok(!/undefined|NaN|null/.test(c), id);
    assert.ok(c.includes('Source: '), id);
  }
  assert.ok(S.cardHtml('spres').includes('too short to judge'));
  assert.ok(!/—/.test(read('jh-chart-spx.js')));
});

test('a history that cannot be read says so instead of drawing something else', () => {
  assert.strictEqual(window_('spfsi', [{ time: 0, close: 1 }]).pts, null);
  assert.strictEqual(window_('spfsi', [{ time: 0, close: 1 }]).text, 'loading…');
});

test('the chart loads the box, the Indicators list opens it, and the edit is the newest engine ledger layer', () => {
  assert.match(read('jh-chart-ai-desk.js'), /s\.src = "\/jh-chart-spx\.js\?v=\d+"/);
  assert.ok(eng.includes('data-spx-box'));
  assert.strictEqual(sha(eng), L.after);
  assert.strictEqual(sha(ledger.peelSpxBox(eng, 'jh-chart-engine.js')), L.before);
});
