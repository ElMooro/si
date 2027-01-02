// Indicators from Khalid's own brain notes, in the Khalid menu on chart.html (Khalid, Dec 28 2026 15:38 UTC: "ai should try to
// develop new indicators based solely on my brain notes and put them under khalid on chart"). scripts/khalid_ind makes the data.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const K = require('../jh-chart-khalid-ind.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');

const part = { x: 'baa', op: 'level', want: 1, words: 'the Baa company bond spread, high', now: 1.6, place: 88, unit: 'pts' };
const item = (o) => Object.assign({ id: 'three', name: 'Three <alarms>', kind: 'danger', idea: 'It counts when all come together.', born: 20805, parts: [part], n_parts: 1, verdict: 'held', today: { d: 20005, v: 83.4, year: 19 },
  records: [{ ask: 'the S&P 500 falls 5% or more within 3 months', verdict: 'held', early: { order: 62, p: 0.005, high: 55.6, usual: 40.9, times: 12 }, late: { order: 60, p: 0.018, high: 49.3, usual: 29.4, times: 10 } }] }, o);
const doc = { as_of: '2026-12-24', tried: { ai: 21, ai_kept: 2 }, items: [item(), item({ id: 'spring', name: 'Coiled spring', verdict: 'none', turned: true, today: { v: 30, year: null } })] };
const file = { d0: 20000, gap: [0, 1, 1, 1, 1], v: [null, 40, 65, 85, 90], spells: [[20003, 1], [20004, null]], as_of: '2026-12-24' };

function chart() {
  const made = [];
  return { made, addLineSeries(o) { const s = { o, setData(d) { s.d = d; }, setMarkers(m) { s.m = m; } }; made.push(s); return s; } };
}

test('a window shows the gauge from 0 to 100, its guide lines and what came after each high spell', () => {
  K._set(doc, { three: file });
  const c = chart(), v = { textContent: '', parentNode: { insertBefore() {} } };
  const head = { querySelector: (q) => (q === '.osc-v' ? v : null) };
  const d = [0, 1, 2, 3, 4].map((i) => ({ time: (20000 + i) * 86400, close: 1 }));
  const pts = K.draw({ c, d, o: { id: 'kh-three' }, head });
  assert.deepStrictEqual(pts.map((p) => p.value), [40, 65, 85, 90]);
  assert.strictEqual(c.made.length, 3);
  assert.deepStrictEqual(c.made[2].m.map((m) => m.time), [20003 * 86400, 20004 * 86400]);
  assert.notStrictEqual(c.made[2].m[0].color, c.made[2].m[1].color);
  assert.match(v.textContent, /90 of 100, high/);
  assert.match(v.textContent, /held up in both periods/);
  assert.match(v.textContent, /after high readings a fall of 5% or more came within 3 months 49.3% of the time, usual 29.4%/);
});

test('a day is seen only once it is over', () => {
  const f = K.unpack(file);
  const intra = [14, 15].map((h) => ({ time: 20003 * 86400 + h * 3600 }));
  assert.deepStrictEqual(K.mapBars(intra, f.t), [2, 2]);
  assert.deepStrictEqual(K.mapBars([{ time: 20002 * 86400 }, { time: 20003 * 86400 }], f.t), [2, 3]);
});

test('the card says plainly what held and what did not, and escapes what it prints', () => {
  const a = K.cardHtml(doc.items[0]), b = K.cardHtml(doc.items[1]);
  assert.ok(a.includes('Three &lt;alarms&gt;') && !a.includes('<alarms>'));
  assert.ok(a.includes('Held up in both periods') && a.includes('49.3%') && a.includes('29.4%') && a.includes('60 of 100'));
  assert.ok(b.includes('No edge found') && b.includes('the opposite was true'));
  assert.ok(!/undefined|NaN|null/.test(a + b));
});

test('a tweaked indicator shows both scores and can be put back as it was first written', () => {
  const rec = (e, l) => [{ ask: 'the S&P 500 falls 5% or more within 3 months', verdict: 'none', early: { order: e, p: 0.2, high: 31, usual: 42, times: 4 }, late: { order: l, p: 0.04, high: 41.7, usual: 29.5, times: 11 } }];
  const t = item({ id: 'cracks', name: 'Small cracks first', verdict: 'none', records: rec(59.5, 61.8), tweak: { what: 'averaged over a month', why: 'Short scares wash out.', tried: 7, on: 20815, late: { p: 0.0623 } }, first: { verdict: 'none', records: rec(55.5, 59.9), parts: [part], today: { v: 66, year: 52 }, live: null } });
  K._set({ as_of: '2026-12-24', tried: {}, items: [item(), t] }, { cracks: file, 'cracks-first': Object.assign({}, file, { v: [1, 2, 3, 4, 5] }) });
  const a = K.cardHtml(K.item('cracks'));
  ['Averaged over a month', '59.9', '61.8', '55.5', 'Show the first version', 'Picked from 7 tweaks on the years before 2011 only', '6 times in 100'].forEach((w) => assert.ok(a.includes(w), w));
  assert.ok(!/undefined|NaN|null/.test(a) && !K.cardHtml(K.item('three')).includes('Tweaked'));
  assert.strictEqual(K.item('cracks').today.v, t.today.v);
  K.choose('cracks', true);
  assert.strictEqual(K.item('cracks').today.v, 66); assert.strictEqual(K.items().length, 2);
  assert.ok(K.cardHtml(K.item('cracks')).includes('Show the tweaked version') && K.cardHtml(K.item('cracks')).includes('61.8'));
  return K.file('cracks').then((f) => { assert.deepStrictEqual(f.v, [1, 2, 3, 4, 5]); K.choose('cracks', false); return K.file('cracks'); }).then((f) => assert.strictEqual(f.v[4], 90));
});

test('only verdict words that the test gives, and no claim of proof below an edge', () => {
  const py = read('scripts/khalid_ind/trial.py');
  Object.keys(K.SAY).forEach((v) => assert.ok(py.includes('"' + v + '"'), v));
  ['held', 'hint', 'none'].forEach((v) => assert.ok(!/proven edge|tested edge/i.test(K.SAY[v][0])));
});

test('the Khalid menu loads it and leaves his own stars alone; the engine draws it; the ledger peels back', () => {
  const menu = read('jh-chart-khalid.js');
  assert.match(menu, /\["jh-chart-khalid-ind\.js", \d+\]/);
  assert.ok(menu.includes('+ own + html') && menu.includes('data-jhk-t'));
  const eng = read('jh-chart-engine.js'), L = require('./fixtures/chart-khalid-ind/pairs.json')['jh-chart-engine.js'];
  const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
  assert.strictEqual(sha(ledger.peelYtdAll(eng, 'jh-chart-engine.js')), L.after);   // newer layers peel first
  assert.strictEqual(sha(ledger.peelKhalidInd(eng, 'jh-chart-engine.js')), L.before);
  assert.ok(eng.includes('o.k==="khal"'));
});
