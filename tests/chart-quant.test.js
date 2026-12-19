'use strict';
// Khalid, 2026-12-19 02:23 UTC: "Test and add all 8" (12-1 momentum, vol targeting, GARCH, market regimes, Hurst, carry,
// Kalman trend, CVaR). jh-chart-quant.js draws the panes on chart.html from the chart's own bars (regime and carry from
// the justhodl-quant-tools engine files); the engine's QUANT block lists them; jh-fred-ui.js puts a Quant icon line under
// the Turns icons. Records come from the engine's qt_records.py and must be the same dict.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const zlib = require('zlib');
const { execFileSync } = require('child_process');

const ROOT = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(ROOT, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const QT = require('../jh-chart-quant.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');

function bars(sym) {
  const B = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(ROOT, 'aws/ops/reports/8011-pattern-bars.json.gz')))).bars[sym];
  return B.t.map((t, i) => ({ time: t * 86400, open: B.o[i], high: B.h[i], low: B.l[i], close: B.c[i], volume: B.v[i] }));
}
function fakeChart() {
  const made = [];
  const series = (kind, opts) => { const s = { kind, opts, data: null, lines: [], markers: null, setData(d) { this.data = d; }, createPriceLine(o) { this.lines.push(o); }, setMarkers(m) { this.markers = m; } }; made.push(s); return s; };
  return { made, c: { addLineSeries: (o) => series('line', o), addHistogramSeries: (o) => series('hist', o) } };
}
function head() { const ve = { textContent: '', title: '', style: {} }; return { ve, h: { title: '', querySelector: () => ve } }; }

test('the pane module carries the engine record word for word', () => {
  const py = execFileSync('python3', ['-c', 'import sys,json; sys.path.insert(0,"aws/lambdas/justhodl-quant-tools/source"); import qt_records as R; print(json.dumps(R.RECORD))'], { cwd: ROOT }).toString();
  assert.deepStrictEqual(QT.record, JSON.parse(py));
  assert.equal(QT.record.hurst.verdict, 'none');
});

test('JavaScript math gives the engine\'s numbers on the same bars', () => {
  const F = JSON.parse(read('tests/fixtures/chart-quant/math.json'));
  const M = QT.math, r = M.logReturns(F.c);
  const g = M.garchFilter(r, F.fit.omega, F.fit.alpha, F.fit.beta);
  assert.ok(Math.abs(g.ll - F.ll) < 1e-6 * Math.abs(F.ll), g.ll + ' vs ' + F.ll);
  assert.ok(Math.abs(g.h[g.h.length - 1] / F.h_last - 1) < 1e-9);
  const fit = M.garchFit(r);
  assert.ok(Math.abs(fit.alpha - F.fit.alpha) < 0.01 && Math.abs(fit.beta - F.fit.beta) < 0.01, JSON.stringify(fit));
  assert.ok(Math.abs(M.horizonVar(F.h_last, F.fit.omega, F.fit.alpha, F.fit.beta, 21) / F.hz - 1) < 1e-9);
  assert.ok(Math.abs(M.hurstVR(r.slice(-252)) - F.hurst) < 1e-9);
  const sd = (() => { const x = r.filter(Number.isFinite), m = x.reduce((a, b) => a + b, 0) / x.length; return Math.sqrt(x.reduce((a, b) => a + (b - m) ** 2, 0) / (x.length - 1)); })();
  const K = M.kalman(F.c.map(Math.log), sd * sd * 1e-4, 0.003 * 0.003 * sd * sd, sd * sd);
  assert.ok(Math.abs(K.lev[K.lev.length - 1] - F.klev_last) < 1e-9 && Math.abs(K.slo[K.slo.length - 1] - F.kslo_last) < 1e-12);
  const q = M.varCvar(r.slice(-500), 0.05);
  assert.ok(Math.abs(q[0] - F.var) < 1e-12 && Math.abs(q[1] - F.cvar) < 1e-12);
});

test('every per-symbol pane draws on S&P 500 bars with a readout and its tested record on hover', () => {
  const d = bars('SPY');
  const want = { xmom: /^12-1 momentum [+\u2212]\d/, xvt: /^Size \d\.\d\dx of normal/, xgarch: /^GARCH: next 21 days \d+% a year/, xhurst: /^Hurst 0\.\d\d/, xcvar: /^CVaR: worst 5% of bars average \u2212\d/ };
  for (const id of Object.keys(want)) {
    const f = fakeChart(), H = head();
    const pts = QT.draw({ c: f.c, d, o: { id }, head: H.h, out: [], sym: 'SPY' });
    assert.ok(pts && pts.length > 1000, id + ' points');
    assert.match(H.ve.textContent, want[id], id + ': ' + H.ve.textContent);
    assert.ok(/1996-2010|2011-2026/.test(H.ve.title) && /Verdict:/.test(H.ve.title), id + ' hover');
    assert.ok(!/NaN|undefined/.test(H.ve.textContent + H.ve.title), id);
    assert.ok(f.made.every((s) => !s.data || s.data.every((p) => Number.isFinite(p.value))), id + ' finite');
  }
});

test('size is the normal volatility over the forecast, capped at 2x, and CVaR sits beyond VaR', () => {
  const c = QT.calc(bars('SPY'));
  const n = c.size.length - 1;
  assert.ok(c.size[n] > 0 && c.size[n] <= 2);
  assert.ok(Math.abs(c.size[n] - Math.min(2, c.med / c.vol[n])) < 1e-12);
  assert.ok(c.cvar[n] > c.var[n] && c.var[n] > 0);
  assert.ok(c.fit.alpha > 0 && c.fit.beta > 0 && c.fit.alpha + c.fit.beta < 1);
});

test('the Kalman line follows the price and turns colour with its slope', () => {
  const d = bars('SPY'), line = QT.kalmanLine(d);
  assert.ok(line.length > d.length - 30);
  const last = line[line.length - 1], px = d[d.length - 1].close;
  assert.ok(Math.abs(last.value / px - 1) < 0.08, last.value + ' vs ' + px);
  assert.ok(new Set(line.map((p) => p.color)).size === 2);
});

test('intraday bars get a plain note, not a wrong number', () => {
  const d = bars('SPY').slice(-40), intr = [];
  for (const b of d) for (let h = 0; h < 7; h++) intr.push({ time: b.time + (14.5 + h) * 3600, close: b.close });
  const H = head();
  assert.equal(QT.draw({ c: fakeChart().c, d: intr, o: { id: 'xgarch' }, head: H.h, out: [] }), null);
  assert.match(H.ve.textContent, /needs daily, weekly or monthly bars/);
});

test('regime and carry panes map the engine files onto the bars', () => {
  const d = bars('SPY').slice(-600);
  const days = d.map((b) => new Date(b.time * 1000).toISOString().slice(0, 10));
  QT._set('reg', { as_of: days[days.length - 1], states: ['calm', 'stressed', 'crisis'], d: days, p: days.map((x, i) => (i % 3 === 0 ? [80, 15, 5] : [10, 30, 60])), now: { state: 'crisis', p: [0.1, 0.3, 0.6], exposure: 0.45, days: 4 } });
  let f = fakeChart(), H = head();
  const rp = QT.draw({ c: f.c, d, o: { id: 'xreg' }, head: H.h, out: [] });
  assert.equal(rp.length, d.length);
  assert.match(H.ve.textContent, /^Market regime CRISIS \(4 days\)/);
  const hist = f.made.find((s) => s.kind === 'hist');
  assert.ok(hist.data.some((p) => p.color === '#ef5350') && hist.data.some((p) => p.color === '#26a69a'));
  const months = [...new Set(days.map((x) => x.slice(0, 7)))];
  QT._set('carry', { gap: { JPY: months.map((m) => [m, -3.5]) }, term: months.map((m) => [m, 0.7]), basket: months.map((m) => [m, 0.004]),
    now: [{ cur: 'BRL', side: 'long' }, { cur: 'JPY', side: 'short' }] });
  for (const [sym, re] of [['USDJPY', /JPY short rate 3\.50 pts below the dollar's \u00b7 holding this pair earns \+3\.50 pts/], ['TLT', /^Curve carry: 10-year minus 3-month bill \+0\.70/], ['AAPL', /^Currency carry basket \+\d+% since 1996 \u00b7 long BRL \u00b7 short JPY/]]) {
    f = fakeChart(); H = head();
    const cp = QT.draw({ c: f.c, d, o: { id: 'xcarry' }, head: H.h, out: [], sym });
    assert.ok(cp && cp.length === d.length, sym);
    assert.match(H.ve.textContent, re, sym + ': ' + H.ve.textContent);
  }
});

test('engine lists the QUANT block after CORE SIX with one pane branch and the Kalman overlay; chart.html loads the module first', () => {
  const eng = read('jh-chart-engine.js'), html = read('chart.html');
  for (const id of ['xmom', 'xvt', 'xgarch', 'xreg', 'xhurst', 'xcarry', 'xcvar']) assert.ok(eng.includes('{id:"' + id + '",n:"') && eng.includes(',cat:"Quant",k:"quant",'), id);
  assert.ok(eng.includes('{id:"kalm",n:"Kalman trend line",c:"#00e5ff",on:0,k:"kalm",cat:"Quant",w:2},'));
  assert.ok(eng.includes('else if(o.k==="quant"){') && eng.includes('if(ind.k==="kalm"){'));
  const six = eng.indexOf("<button type=button data-six-all"), lab = eng.indexOf('"<div class=lab>QUANT (HEDGE FUND TOOLS)</div>"'), ind = eng.indexOf('"<div class=lab>INDICATORS</div>"', six);
  assert.ok(six > 0 && six < lab && lab < ind);
  const tag = html.indexOf('<script src="/jh-chart-quant.js?v=20261219">'), engTag = html.indexOf('<script src="/jh-chart-engine.js?');
  assert.ok(tag > 0 && tag < engTag);
  assert.match(html, /&yoyf=20261218&qnt=20261219&repo=20261121&/);
});

test('the ledger takes this layer off first', () => {
  const L = require('./fixtures/chart-quant/pairs.json');
  for (const f of ['chart.html', 'jh-chart-engine.js']) {
    assert.equal(sha(read(f)), L[f].after, f);
    assert.equal(sha(ledger.peelQuant(read(f), f)), L[f].before, f);
  }
});
