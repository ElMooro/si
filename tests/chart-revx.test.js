// Khalid, Dec 27 2026 23:32 UTC: "add any more trend reversal tools and also add any popular chart tools you see necessary".
// jh-chart-revx.js draws seven reversal panes on chart.html from the chart's own bars, each with its test since 1996 on hover:
// Connors RSI (tested edge), WaveTrend, Schaff Trend Cycle, Special K, Elder Impulse, QQE and Laguerre RSI (reference, no edge).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const crypto = require('crypto');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const root = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(root, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const RX = require('../jh-chart-revx.js');

const pack = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(root, 'aws/ops/reports/8011-pattern-bars.json.gz'))));
const bars = (sym) => { const b = pack.bars[sym]; return b.t.map((t, i) => ({ time: t * 86400, open: b.o[i], high: b.h[i], low: b.l[i], close: b.c[i] }))
  .filter((x) => isFinite(x.close) && x.close > 0 && isFinite(x.high) && isFinite(x.low)); };
const day = (t) => new Date(t * 1000).toISOString().slice(0, 10);
function fakeChart() {
  const made = [];
  const mk = (kind) => (opts) => { const s = { kind, opts, data: null, markers: null, setData(x) { this.data = x; }, setMarkers(m) { this.markers = m; } }; made.push(s); return s; };
  return { made, c: { addLineSeries: mk('line'), addHistogramSeries: mk('hist') } };
}
function head() { const v = { textContent: '', title: '', style: {} }; return { v, h: { title: '', querySelector: (q) => (q === '.osc-v' ? v : null) } }; }

test('version and the seven tools', () => {
  assert.equal(RX.version, '1.0.0');
  assert.deepEqual(RX.ids, ['xcrsi', 'xwt', 'xstc', 'xspk', 'xelder', 'xqqe', 'xlag']);
  assert.equal(RX.tools.xcrsi.verdict, 'edge');
  RX.ids.slice(1).forEach((id) => assert.equal(RX.tools[id].verdict, 'none', id));
});

test('the ledger takes this layer off first', () => {
  const L = require('./fixtures/chart-revx/pairs.json')['jh-chart-engine.js'];
  const eng = read('jh-chart-engine.js');
  assert.equal(sha(ledger.peelZLines(ledger.peelInvert(eng, 'jh-chart-engine.js'), 'jh-chart-engine.js')), L.after);   // Dec 28: the Z lines and invert layers sit on top
  assert.equal(sha(ledger.peelRevx(eng, 'jh-chart-engine.js')), L.before);
  assert.equal(L.before, require('./fixtures/chart-keeps/pairs.json')['jh-chart-engine.js'].after);
});

test('the engine lists the panes, draws them through JHRevX and loads the file on first use', () => {
  const eng = read('jh-chart-engine.js');
  RX.ids.forEach((id) => {
    assert.ok(eng.includes('{id:"' + id + '",') && eng.includes('cat:"Reversal",k:"revx"'), id);
    assert.ok(eng.includes('row("' + id + '",'), id + ' in the Indicators menu');
  });
  assert.ok(eng.includes('else if(o.k==="revx"){'));
  assert.ok(eng.includes('"/jh-chart-revx.js?v=20261228"'));
  assert.ok(eng.includes('<div class=lab>TREND REVERSAL (TESTED SINCE 1996)</div>'));
  assert.ok(eng.indexOf('{id:"stdev"') < 20000, 'stdev stays in the first 20,000 characters');
});

test('the maths equal the study on the S&P 500 (Python, same bars)', () => {
  const b = bars('^GSPC'), c = b.map((x) => x.close), h = b.map((x) => x.high), l = b.map((x) => x.low), M = RX.math;
  const want = { days: ['2026-12-15', '2026-03-03', '2019-01-02', '1989-10-13'],
    crsi: [12.230926694859093, 23.294133096501138, 69.33888834077105, 2.397033996312061],
    wt1: [-55.75686451365249, -24.894587327157893, -46.580976563520515, 25.075378676007436],
    wt2: [-47.8240194020982, -12.062755747218034, -54.269017683524, 41.23128429182361],
    stc: [13.122384646911323, 30.097656385752064, 48.20883167570941, 81.94643766282849],
    sk: [263.26262140550455, 383.1855702553477, 106.67746055530253, 328.41280553050495] };
  const idx = want.days.map((d) => b.findIndex((x) => day(x.time) === d));
  assert.ok(idx.every((i) => i > 0));
  const w = M.wavetrend(h, l, c), got = { crsi: M.connors(c), wt1: w.wt1, wt2: w.wt2, stc: M.schaff(c), sk: M.specialK(c) };
  Object.keys(got).forEach((k) => idx.forEach((i, j) => assert.ok(Math.abs(got[k][i] - want[k][j]) < 1e-6 * Math.max(1, Math.abs(want[k][j])), k + ' ' + want.days[j] + ' ' + got[k][i])));
});

test('signal counts match the record (S&P 500, 1996-2010 and 2011-2026)', () => {
  const b = bars('^GSPC');
  const cnt = (arr, a, z) => arr.filter((i) => { const d = day(b[i].time); return d >= a && d <= z; }).length;
  RX.ids.forEach((id) => {
    const r = RX.calc(id, b), R = RX.record[RX.tools[id].key];
    // within one: a sign flip from rounding in the last decimal can move a single Elder Impulse signal
    assert.ok(Math.abs(cnt(r.buy, '1996-01-01', '2010-12-31') - R.buy.spx.train[0]) <= 1, id + ' buys 1996-2010');
    assert.ok(Math.abs(cnt(r.sell, '1996-01-01', '2010-12-31') - R.sell.spx.train[0]) <= 1, id + ' sells 1996-2010');
    // 2011-2026: the newest signals have no month after them yet, so the record can hold one or two fewer
    const late = cnt(r.buy, '2011-01-01', '2026-12-31');
    assert.ok(late >= R.buy.spx.test[0] - 1 && late <= R.buy.spx.test[0] + 2, id + ' buys 2011-2026 ' + late);
  });
});

test('Connors RSI under 10 beat any day in both periods; the record says so plainly', () => {
  const R = RX.record.crsi.buy.spx;
  assert.ok(R.train[1] > R.train[3] + 1 && R.test[1] > R.test[3] + 1);
  const tip = RX.tipText('xcrsi');
  assert.ok(/Tested since 1996 on daily bars/.test(tip));
  assert.ok(/Luck check: random days did as well 0\.7 and 2\.3 times in 100/.test(tip), tip);
  assert.ok(/Verdict: tested edge/.test(tip));
  ['xwt', 'xstc', 'xspk', 'xelder', 'xqqe', 'xlag'].forEach((id) => assert.ok(/Verdict: (no|too few)/.test(RX.tipText(id)), id));
});

test('each pane draws with arrows, guides and a readout that names its verdict', () => {
  const b = bars('^GSPC');
  RX.ids.forEach((id) => {
    const f = fakeChart(), hd = head();
    const pts = RX.draw({ c: f.c, d: b, o: { id, c: '#26a69a' }, head: hd.h, out: [] });
    assert.ok(pts && pts.length > 1000, id + ' points');
    const main = f.made.find((s) => s.markers && s.markers.length);
    assert.ok(main, id + ' arrows');
    assert.ok(main.markers.some((m) => m.shape === 'arrowUp') && main.markers.some((m) => m.shape === 'arrowDown'), id);
    assert.ok(new RegExp('^' + RX.tools[id].name).test(hd.v.textContent), hd.v.textContent);
    assert.ok(/(tested edge|no edge, reference)$/.test(hd.v.textContent), hd.v.textContent);
    assert.ok(/Tested since 1996/.test(hd.v.title), id + ' record on hover');
  });
});

test('short histories say what they need instead of drawing nonsense', () => {
  const b = bars('^GSPC').slice(-300), f = fakeChart(), hd = head();
  assert.equal(RX.draw({ c: f.c, d: b, o: { id: 'xspk' }, head: hd.h, out: [] }), null);
  assert.ok(/needs 730 bars/.test(hd.v.textContent));
  const f2 = fakeChart(), hd2 = head();
  assert.ok(RX.draw({ c: f2.c, d: b, o: { id: 'xcrsi' }, head: hd2.h, out: [] }).length > 100);
});
