// Khalid, Dec 18 2026 21:46 UTC: "I like the change over year % change bcs it shows me trend Reversal. Is there any
// similar mathematical that you can add to my system that would enhance it and help it predict future moves?"
// jh-chart-yoyturn.js draws "YoY turn forecast" on chart.html from the chart's own bars (CORE SIX block): YoY by phase,
// the YoY forecast 3 and 6 months ahead (known drop-out months + the series' own long-run growth) and turn calls.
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
const YT = require('../jh-chart-yoyturn.js');

const pack = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(root, 'aws/ops/reports/8011-pattern-bars.json.gz'))));
const bars = (sym) => { const b = pack.bars[sym]; return b.t.map((t, i) => ({ time: t * 86400, open: b.o[i], high: b.h[i], low: b.l[i], close: b.c[i] })); };
const day = (t) => new Date(t * 1000).toISOString().slice(0, 10);
function fakeChart() {
  const made = [];
  const mk = (kind) => (opts) => { const s = { kind, opts, data: null, markers: null, lines: [], setData(x) { this.data = x; }, setMarkers(m) { this.markers = m; }, createPriceLine(p) { this.lines.push(p); return p; } }; made.push(s); return s; };
  return { made, c: { addLineSeries: mk('line'), addHistogramSeries: mk('hist') } };
}
const near = (a, b, tol = 0.01) => Math.abs(a - b) <= tol;

test('id and version', () => {
  assert.equal(YT.version, '1.0.0');
  assert.equal(YT.id, 'xyoy');
});

test('month-end core reproduces the study on the S&P 500 (bars to 2026-12-15)', () => {
  const r = YT.calc(bars('^GSPC'));
  // python study (scripts in the task notes): 2026-11 Y 7.24 past -11.74 P3 8.89 P6 0.77; 2026-12 Y 0.70 past -13.70 P3 7.65 P6 -4.46
  const C = r.core, n = r.monthly.keys.length;
  assert.ok(near(C.Y[n - 2], 7.24) && near(C.past[n - 2], -11.74) && near(C.P3[n - 2], 8.89) && near(C.P6[n - 2], 0.77), JSON.stringify([C.Y[n - 2], C.past[n - 2], C.P3[n - 2], C.P6[n - 2]]));
  assert.ok(near(r.live.y, 0.70) && near(r.live.f3, 7.65) && near(r.live.f6, -4.46));
  assert.equal(r.live.call, 1, 'YoY fell 13.7 pts in 3 months and the forecast rises: turn up ahead');
  assert.equal(r.live.phase, 'slowing');
});

test('no look-ahead: the forecast at a month uses only bars up to that month', () => {
  const full = bars('^GSPC'), cut = full.filter((b) => day(b.time) <= '2020-02-28');
  const a = YT.calc(full), b = YT.calc(cut);
  const k = b.monthly.keys.length - 1, j = a.monthly.keys.indexOf(b.monthly.keys[k]);
  assert.ok(j > 0);
  for (const f of ['Y', 'past', 'P3', 'P6']) assert.ok(near(a.core[f][j], b.core[f][k], 1e-9), f);
});

test('per-bar YoY compares each bar with the same date a year earlier; phases follow YoY and its 3-month change', () => {
  const d = bars('SPY'), r = YT.calc(d), i = d.length - 1;
  const yAgo = new Date(d[i].time * 1000); yAgo.setUTCFullYear(yAgo.getUTCFullYear() - 1);
  let j = 0; while (j + 1 < d.length && d[j + 1].time <= yAgo.getTime() / 1000) j++;
  assert.ok(near(r.yoy[i], (d[i].close / d[j].close - 1) * 100, 1e-9));
  for (let k = 300; k < d.length; k += 97) if (Number.isFinite(r.past[k])) assert.equal(r.phase[k], YT.phaseOf(r.yoy[k], r.past[k]));
  assert.equal(YT.phaseOf(5, 1), 'boom'); assert.equal(YT.phaseOf(5, -1), 'slowing');
  assert.equal(YT.phaseOf(-5, -1), 'contracting'); assert.equal(YT.phaseOf(-5, 1), 'recovering');
});

test('calls change only at month ends and only when the call changes', () => {
  const d = bars('^GSPC'), r = YT.calc(d);
  assert.ok(r.calls.length > 50);
  for (let k = 0; k < r.calls.length; k++) {
    const c = r.calls[k], nx = d[c.i + 1];
    assert.ok(!nx || day(nx.time).slice(0, 7) !== day(d[c.i].time).slice(0, 7), 'last bar of its month');
    if (k) assert.ok(!(r.calls[k - 1].dir === c.dir && r.calls[k - 1].key === c.key - 1), 'no repeat of last month\'s call');
  }
});

test('monthly FRED-style bars work the same and read the economy record', () => {
  const d = bars('^GSPC'), m = [];
  for (let i = 0; i < d.length; i++) if (i === d.length - 1 || day(d[i + 1].time).slice(0, 7) !== day(d[i].time).slice(0, 7)) m.push({ time: Math.floor(Date.parse(day(d[i].time).slice(0, 7) + '-01T00:00:00Z') / 1000), value: d[i].close });
  const r = YT.calc(m);
  assert.ok(near(r.live.f3, 7.65) && near(r.live.y, 0.70));
  assert.equal(YT.kindOf('FRED:CPIAUCSL'), 'economy');
  assert.equal(YT.kindOf('^GSPC'), 'spx');
  assert.equal(YT.kindOf('NVDA'), 'markets');
});

test('draws zero guide, phase-coloured YoY with forecast lines and arrows; readout and hover carry the record', () => {
  const d = bars('^GSPC');
  const f = fakeChart(), ve = { textContent: '', title: '', style: {} }, head = { title: '', querySelector: () => ve }, out = [];
  const pts = YT.draw({ c: f.c, d, o: { id: 'xyoy' }, head, out, sym: '^GSPC' });
  assert.ok(Array.isArray(pts) && pts.length > 10000);
  assert.equal(out.length, 2);
  const line = f.made.find((s) => s.opts.title === 'YoY %');
  assert.ok(line && line.data.length === pts.length);
  assert.deepEqual(line.lines.map((l) => l.title), ['3M ahead', '6M ahead']);
  assert.ok(line.markers.length > 20 && line.markers.every((m) => /arrow(Up|Down)/.test(m.shape)));
  const cols = new Set(line.data.map((p) => p.color));
  for (const c of ['#26a69a', '#ffb300', '#ef5350', '#42a5f5']) assert.ok(cols.has(c), c);
  assert.ok(/^YoY [+−]\d/.test(ve.textContent) && /ahead \+7\.6% in 3M, −4\.5% in 6M/.test(ve.textContent) && /TURN UP AHEAD/.test(ve.textContent) && /phase slowing/.test(ve.textContent), ve.textContent);
  assert.ok(!/NaN|undefined/.test(ve.textContent + head.title));
  assert.ok(/Rule set on 1996-2010: called the YoY's direction 3 months ahead 69%/.test(head.title), head.title);
  assert.ok(/Checked on 2011-2026: called the YoY's direction 3 months ahead 74%/.test(head.title));
  assert.ok(/forecast the YoY line, not the price/.test(head.title));
  for (const s of f.made) for (let k = 1; k < s.data.length; k++) assert.ok(s.data[k].time > s.data[k - 1].time);
});

test('economic series get the economy record and no price-risk text', () => {
  const t = YT.tipText('economy', { years: 40 });
  assert.ok(/36 monthly US economic series/.test(t) && /3 months ahead 68%/.test(t) && /3 months ahead 71%/.test(t));
  assert.ok(!/dip of more than 10%/.test(t));
});

test('short or intraday history gets a plain note', () => {
  const ve = { textContent: '', style: {} }, head = { querySelector: () => ve };
  const d = bars('SPY').slice(-60), intr = [];
  for (const b of d) for (let h = 0; h < 7; h++) intr.push({ time: b.time + (14.5 + h) * 3600, close: b.close });
  assert.equal(YT.draw({ c: fakeChart().c, d: intr, o: { id: 'xyoy' }, head, out: [] }), null);
  assert.ok(/needs more than a year of bars/.test(ve.textContent), ve.textContent);
  const young = bars('COIN').slice(0, 800);
  const f = fakeChart(); YT.draw({ c: f.c, d: young, o: { id: 'xyoy' }, head: { title: '', querySelector: () => ve }, out: [], sym: 'COIN' });
  assert.ok(/forecast needs 5 yrs/.test(ve.textContent), ve.textContent);
});

test('engine lists xyoy in CORE SIX after Beta vs leaders with its own pane; chart.html loads the module before the engine', () => {
  const eng = read('jh-chart-engine.js'), html = read('chart.html');
  assert.ok(eng.includes('{id:"xyoy",n:"YoY turn forecast",on:0,cat:"Core six",k:"yoyf",c:"#26a69a"},'));
  assert.ok(eng.includes('else if(o.k==="yoyf"){'));
  assert.ok(eng.includes('(typeof window!=="undefined")&&window.JHYoYTurn'));
  const menu = eng.indexOf('row("xyoy",'), beta = eng.indexOf('row("xbeta",'), all = eng.indexOf('<button type=button data-six-all');
  assert.ok(beta > 0 && beta < menu && menu < all);
  const tag = html.indexOf('<script src="/jh-chart-yoyturn.js?v=20261218">'), engTag = html.indexOf('<script src="/jh-chart-engine.js?');
  assert.ok(tag > 0 && tag < engTag);
  assert.match(html, /&blead=20261218&yoyf=20261218&(qnt=20261219&)?repo=20261121&/);
  assert.ok(!read('jh-chart-six.js').includes('xyoy'), '"Show all six" leaves it alone');
});

test('the ledger takes this layer off first', () => {
  const L = require('./fixtures/chart-yoy-turn/pairs.json');
  for (const f of ['chart.html', 'jh-chart-engine.js']) {
    assert.equal(sha(ledger.peelQuant(read(f), f)), L[f].after, f);   // Dec 19 quant tools layer sits on top (tests/chart-quant.test.js)
    assert.equal(sha(ledger.peelYoYTurn(read(f), f)), L[f].before, f);
  }
});
