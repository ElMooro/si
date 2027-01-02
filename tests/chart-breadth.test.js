// S&P 500 market breadth panes on chart.html (Khalid, Dec 28 2026 14:18 UTC: "keep working on adding proven trend reversal
// detection tools and top tools and bottom tools to my system that it doesnt have"). Counts over the members of each day since
// 1998 come from data/sp500-breadth.json (justhodl-sharadar-bank 2.2.0 + aws/shared/sharadar_breadth.py).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const B = require('../jh-chart-breadth.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');

function doc(days, f) {
  const rows = [];
  for (let i = 0; i < days; i++) {
    const d = new Date(Date.UTC(2020, 0, 1) + i * 86400000).toISOString().slice(0, 10);
    const x = f(i);
    rows.push([d, 500, x.adv, 500 - x.adv, x.adv * 10, (500 - x.adv) * 10, x.a50 || 250, 500, x.a200 || 250, 500, x.nh || 5, x.nl || 5]);
  }
  return { cols: ['day', 'n', 'adv', 'dec', 'upv', 'dnv', 'a50', 'n50', 'a200', 'n200', 'nh', 'nl'], rows };
}

test('McClellan oscillator and the two tested bottom signals', () => {
  // 40 quiet days, 30 days of heavy selling, then buying: the oscillator sinks under -80 and crosses back up once
  const C = B.calc(doc(160, (i) => ({ adv: i < 40 ? 250 : i < 70 ? 120 : 380, a200: i < 60 ? 50 : (i < 70 ? 60 : 300) })));
  assert.ok(Math.min(...C.xbmco.v.filter(Number.isFinite)) < -80);
  assert.strictEqual(C.sig.xbmco.length, 1);
  assert.ok(C.sig.xbmco[0] >= 70);
  assert.strictEqual(C.sig.xbp200.length, 1);                  // 10% of members above the 200-day, then 60%
  assert.ok(Math.abs(C.xbp200.v[0] - 10) < 1e-9);
});

test('a day of breadth is seen only once the day is over (no look-ahead on intraday bars)', () => {
  const C = B.calc(doc(30, () => ({ adv: 250 })));
  const day = (t) => new Date(t * 1000).toISOString().slice(0, 10);
  const L = C.t.length - 1;
  const daily = [C.t[L - 1], C.t[L]].map((t) => ({ time: t }));
  assert.deepStrictEqual(B.mapBars(daily, C).map((j) => day(C.t[j])), [day(C.t[L - 1]), day(C.t[L])]);
  const intra = [0, 1, 2].map((h) => ({ time: C.t[L] + (14 + h) * 3600 }));
  assert.deepStrictEqual(B.mapBars(intra, C).map((j) => day(C.t[j])), [day(C.t[L - 1]), day(C.t[L - 1]), day(C.t[L - 1])]);
});

test('every pane carries its tested record, and only the two passing tools are called an edge', () => {
  assert.deepStrictEqual(B.ids, ['xbmco', 'xbp200', 'xbp50', 'xbnhl', 'xbadl', 'xbtrin', 'xbzbt']);
  assert.deepStrictEqual(B.ids.filter((id) => B.record[id].verdict === 'edge'), ['xbmco', 'xbp200']);
  B.ids.forEach((id) => assert.ok(B.tipText(id).length > 80, id));
});

test('the engine lists the seven panes and lazy-loads the module; the ledger peels back to before', () => {
  const eng = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-engine.js'), 'utf8');
  B.ids.forEach((id) => assert.ok(eng.includes('{id:"' + id + '"') && eng.includes('row("' + id + '"'), id));
  assert.ok(eng.includes('/jh-chart-breadth.js?v=20261228'));
  const L = require('./fixtures/chart-breadth/pairs.json')['jh-chart-engine.js'];
  const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
  assert.strictEqual(sha(ledger.peelKhalidInd(eng, 'jh-chart-engine.js')), L.after);
  assert.strictEqual(sha(ledger.peelBreadth(eng, 'jh-chart-engine.js')), L.before);
});
