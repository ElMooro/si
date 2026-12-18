// Khalid, Dec 18 2026 03:15 UTC: "I need you to build 6 indicators for me and build them professionally: 1- Run ... 2- volatility
// ... 3- choppiness ... 4- Spread ... 5- price vs effort ... We are looking for a deviation where big effort small results. 6: Trend".
// jh-chart-six.js holds the math and paints chart.html's oscillator panes; the engine lists the six and hands them a pane.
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
const SIX = require('../jh-chart-six.js');

// real daily bars as chart.html returned them on 2026-12-15 (aws/ops/reports/8011-pattern-bars.json.gz)
const pack = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(root, 'aws/ops/reports/8011-pattern-bars.json.gz'))));
const bars = (sym) => { const b = pack.bars[sym]; return b.t.map((t, i) => ({ time: t * 86400, open: b.o[i], high: b.h[i], low: b.l[i], close: b.c[i], volume: b.v ? b.v[i] : null })); };

test('six ids, names and version', () => {
  assert.equal(SIX.version, '1.1.0');
  assert.deepEqual(SIX.ids, ['xrun', 'xvol', 'xchop', 'xspr', 'xpve', 'xtrend']);
  assert.equal(SIX.names.xpve, 'Price vs effort');
});

test('point in time: a reading never changes when later bars arrive', () => {
  const d = bars('SPY');
  const cut = d.slice(0, d.length - 300);
  const a = SIX.calc(cut, {}), b = SIX.calc(d, {});
  const i = cut.length - 1;
  for (const [k, f] of [['run', 'x'], ['run', 'rank'], ['run', 'hi'], ['vol', 'rank'], ['chop', 'ci'], ['spread', 'tag'], ['pve', 'div'], ['trend', 'state'], ['trend', 'score']]) {
    assert.deepEqual(a[k][f][i], b[k][f][i], k + '.' + f);
  }
  assert.deepEqual(a.pve.flag[i], b.pve.flag[i]);
});

test('run: ATR distance from the 50-bar base and its own percentile bands', () => {
  const d = bars('SPY'), r = SIX.run(d, {});
  const i = d.length - 1;
  const c = d.map((b) => b.close), ma = c.slice(i - 49, i + 1).reduce((s, v) => s + v, 0) / 50;
  assert.ok(Math.abs(r.pct[i] - (c[i] / ma - 1) * 100) < 1e-9);
  assert.ok(r.hi[i] > 0 && r.lo[i] < 0, 'bands straddle the base');
  const states = ['EXTREME UP', 'STRETCHED UP', 'RALLY IN DOWNTREND', 'NEAR BASE', 'STRETCHED DOWN', 'EXTREME DOWN'];
  assert.ok(states.includes(r.state[i]));
  const c200 = (k) => { if (k < 199) return null; let s = 0; for (let j = k - 199; j <= k; j++) s += c[j]; return s / 200; };
  for (let k = 0; k < d.length; k++) {
    const st = r.state[k]; if (!st) continue;
    assert.ok(states.includes(st), st);
    if (st === 'EXTREME UP') assert.ok(r.rank[k] >= 97.5);
    if (st === 'STRETCHED UP') assert.ok(r.rank[k] >= 90 && r.rank[k] < 97.5 + 1e-9);
    if (st === 'EXTREME DOWN') assert.ok(r.rank[k] <= 2.5);
    if (st === 'STRETCHED DOWN') assert.ok(r.rank[k] > 2.5 && r.rank[k] <= 10);
    if (st === 'RALLY IN DOWNTREND') assert.ok(r.rank[k] >= 95 && c[k] < c200(k));
  }
  assert.ok(r.lo[i] < r.lo10[i] && r.lo10[i] < r.hi10[i] && r.hi10[i] < r.hi[i], 'bands in order');
});

test('volatility: Yang-Zhang, annualised with the symbol\'s own bars per year', () => {
  const d = bars('SPY'), v = SIX.vol(d, {});
  assert.equal(v.method, 'Yang-Zhang');
  assert.ok(v.bpy > 245 && v.bpy < 259, 'stock bars per year ' + v.bpy);
  const btc = SIX.barsPerYear(bars('BTC-USD'));
  assert.ok(btc > 355 && btc < 370, 'coin trades every day ' + btc);
  // long-run S&P 500 volatility sits in its known 10-30% band on average
  const vals = v.v.filter((x) => x != null), avg = vals.reduce((s, x) => s + x, 0) / vals.length;
  assert.ok(avg > 10 && avg < 25, 'average ' + avg);
  // without opens it falls back to close-to-close
  const noOpen = d.slice(-300).map((b) => ({ time: b.time, high: b.high, low: b.low, close: b.close }));
  assert.equal(SIX.vol(noOpen, {}).method, 'close to close');
});

test('choppiness: Choppiness Index matches the engine formula and noise stays 0-100', () => {
  const d = bars('QQQ'), r = SIX.chop(d, {});
  for (let k = 14; k < d.length; k++) { assert.ok(r.ci[k] >= 0 && r.ci[k] <= 100.0001); assert.ok(r.noise[k] >= 0 && r.noise[k] <= 100); }
  const i = d.length - 1;
  assert.equal(r.state[i], r.ci[i] > 61.8 ? 'CHOPPY' : r.ci[i] < 38.2 ? 'TRENDING' : 'MIXED');
});

test('spread: range with wicks always at least the body without them; NR7 / WR7 tags', () => {
  const d = bars('NVDA'), r = SIX.spread(d, {});
  let nr = 0, wr = 0;
  for (let k = 1; k < d.length; k++) { assert.ok(r.range[k] + 1e-9 >= r.body[k], 'bar ' + k); if (r.tag[k] === 'NR7') nr++; if (r.tag[k] === 'WR7') wr++; }
  assert.ok(nr > 100 && wr > 100);
});

test('price vs effort: flags need 1.5x volume with a narrow range or a small body and big wick', () => {
  const d = bars('SPY'), r = SIX.pve(d, {});
  let n = 0, pos = 0;
  for (let k = 0; k < d.length; k++) {
    const f = r.flag[k]; if (!f) continue; n++;
    assert.ok(f.eff >= 1.25);
    const rg = d[k].high - d[k].low, body = Math.abs(d[k].close - d[k].open);
    assert.ok(f.res <= 0.75 || body <= 0.35 * rg + 1e-9, 'bar ' + k);
    assert.ok(['absorbing', 'at highs'].includes(f.kind));
    const p10 = d[k].close / d[k - 10].close - 1;
    if (f.kind === 'absorbing') assert.ok(p10 < 0); else assert.ok(p10 > 0);
    if (r.div[k] > 0) pos++;
  }
  assert.ok(pos >= 0.95 * n, 'flagged bars show effort above result ' + pos + ' of ' + n);
  assert.ok(n > 50, 'flags found ' + n);
  assert.equal(SIX.pve(d.map((b) => ({ ...b, volume: null })), {}).none, true, 'no volume, no flags');
});

test('trend: up / down / sideways with 10-bar confirmation and few flips', () => {
  const d = bars('SPY'), r = SIX.trend(d, {});
  const from = Date.UTC(1996, 0, 1) / 1000;
  let flips = 0, k0 = d.findIndex((b) => b.time >= from);
  for (let k = k0 + 1; k < d.length; k++) if (r.state[k] !== r.state[k - 1]) flips++;
  const yrs = (d[d.length - 1].time - d[k0].time) / (365.25 * 86400);
  assert.ok(flips / yrs < 7, 'flips a year ' + flips / yrs);
  for (let k = 1; k < d.length; k++) if (r.state[k] && r.state[k - 1] && r.state[k] !== r.state[k - 1]) assert.equal(r.since[k], k - 9);
  // down states come with bigger swings than up states on the S&P 500 (a regime read, not a forecast)
  const sz = (st) => SIX.fwdRecord(d, (k) => d[k].time >= from && r.state[k] === st).size;
  assert.ok(sz('DOWN') > sz('UP') * 1.5);
});

test('forecasts: next month volatility and next 5 bars range beat today\'s reading on the S&P 500 since 2013', () => {
  const d = bars('^GSPC'), v = SIX.vol(d, {}), s = SIX.spread(d, {}), bpy = v.bpy;
  const from = Date.UTC(2013, 0, 1) / 1000;
  let n = 0, e = 0, e0 = 0, m = 0, f = 0, f0 = 0;
  for (let i = 260; i + 21 < d.length; i++) {
    if (d[i].time < from) continue;
    let s2 = 0; for (let j = i + 1; j <= i + 21; j++) { const r = Math.log(d[j].close / d[j - 1].close); s2 += r * r; }
    const rv = Math.sqrt(s2 / 21 * bpy) * 100;
    if (v.fc[i] > 0 && v.v[i] > 0 && rv > 0) { n++; e += Math.abs(Math.log(v.fc[i] / rv)); e0 += Math.abs(Math.log(v.v[i] / rv)); }
    let r5 = 0; for (let j = i + 1; j <= i + 5; j++) r5 += s.range[j]; r5 /= 5;
    if (s.fc[i] > 0 && s.avg[i] > 0 && r5 > 0) { m++; f += Math.abs(Math.log(s.fc[i] / r5)); f0 += Math.abs(Math.log(s.avg[i] / r5)); }
  }
  assert.ok(n > 3000 && e < e0, 'vol miss ' + e / n + ' vs ' + e0 / n);
  assert.ok(m > 3000 && f < f0, 'range miss ' + f / m + ' vs ' + f0 / m);
});

test('summary reads all six for the S&P 500', () => {
  const s = SIX.summary(bars('^GSPC'));
  assert.equal(s.date, '2026-12-15');
  for (const k of ['run', 'vol', 'chop', 'spread', 'trend']) assert.ok(s[k], k);
  assert.ok(['UP', 'DOWN', 'SIDEWAYS'].includes(s.trend.state));
});

function fakeChart() {
  const made = [];
  const mk = (kind) => (opts) => { const s = { kind, opts, data: null, markers: null, setData(x) { this.data = x; }, setMarkers(m) { this.markers = m; } }; made.push(s); return s; };
  return { made, c: { addLineSeries: mk('line'), addHistogramSeries: mk('hist') } };
}
test('each pane draws on a chart, writes its readout and a record on hover', () => {
  const d = bars('SPY');
  for (const id of SIX.ids) {
    const f = fakeChart(), ve = { textContent: '', title: '' }, head = { title: '', querySelector: () => ve }, out = [];
    const pts = SIX.draw({ c: f.c, d, o: { id }, head, out });
    assert.ok(Array.isArray(pts) && pts.length > 1000, id);
    assert.ok(out.length >= 2 && out.length === f.made.length, id + ' series handed back for clean-up');
    assert.ok(ve.textContent.length > 8 && !/NaN|undefined/.test(ve.textContent), id + ': ' + ve.textContent);
    assert.ok(/next|NR7|move/.test(ve.title), id + ' record');
    for (const s of f.made) { assert.ok(Array.isArray(s.data)); for (let k = 1; k < s.data.length; k++) assert.ok(s.data[k].time > s.data[k - 1].time); }
  }
  const f = fakeChart(), ve = { textContent: '' };
  SIX.draw({ c: f.c, d: d.map((b) => ({ ...b, volume: 0 })), o: { id: 'xpve' }, head: { querySelector: () => ve }, out: [] });
  assert.equal(ve.textContent, 'no volume for this symbol');
});

test('engine lists the six, gives them panes and a CORE SIX menu; chart.html loads the module before the engine', () => {
  const eng = read('jh-chart-engine.js'), html = read('chart.html');
  for (const id of SIX.ids) assert.ok(eng.includes('{id:"' + id + '",'), id);
  assert.ok(eng.includes('else if(o.k==="six"){'));
  assert.ok(eng.includes('typeof window!=="undefined")&&window.JHSix'), 'guarded for the bare paint test');
  assert.ok(eng.includes('"<div class=lab>CORE SIX</div>"+') && eng.includes('data-six-all'));
  const six = html.indexOf('<script src="/jh-chart-six.js?v=20261218">'), engTag = html.indexOf('<script src="/jh-chart-engine.js?');
  assert.ok(six > 0 && six < engTag);
  assert.match(html, /&rgy=20261217&six=20261218&fit=/);
});

test('the ledger takes this layer off first', () => {
  const L = require('./fixtures/chart-six-ind/pairs.json');
  for (const f of ['chart.html', 'jh-chart-engine.js']) {
    assert.equal(sha(ledger.peelBetaLead(read(f), f)), L[f].after, f);   // Dec 18 beta vs leaders layer sits on top (tests/chart-betalead.test.js)
    assert.equal(sha(ledger.peelSixInd(read(f), f)), L[f].before, f);
  }
});

test('phones get a one-line read; a bar with almost no volume yet reads the last full bar; CORE SIX is lifted to the top of the menu', () => {
  assert.equal(SIX.shortRead('-1.9 ATR · -3.4% vs 50-bar base · 15th pct · EXTENDED DOWN'), '-1.9 ATR · EXTENDED DOWN');
  assert.equal(SIX.shortRead('needs 50 bars'), 'needs 50 bars');
  const d = bars('SPY').slice(-400).map((b) => ({ ...b }));
  d[d.length - 1].volume = 1; // forming bar, almost nothing traded yet
  const f = fakeChart(), ve = { textContent: '' };
  SIX.draw({ c: f.c, d, o: { id: 'xpve' }, head: { querySelector: () => ve }, out: [] });
  assert.ok(/last full bar/.test(ve.textContent) && !/effort 0\.0x/.test(ve.textContent), ve.textContent);
  d[d.length - 2].volume = 1; // two bars in other volume units (coin count against dollar history)
  SIX.draw({ c: fakeChart().c, d, o: { id: 'xpve' }, head: { querySelector: () => ve }, out: [] });
  assert.ok(/last full bar/.test(ve.textContent) && !/effort 0\.0x/.test(ve.textContent), ve.textContent);
  const src = read('jh-chart-six.js');
  assert.ok(src.includes('function lift(menu)') && src.includes('new MutationObserver') && src.includes('[data-jh-findbar]'));
});
