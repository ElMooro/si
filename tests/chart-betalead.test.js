// Khalid, Dec 18 2026 04:37 UTC: "Build me another indicator that measure betas running while leaders going sideways.
// Test it against history for accuracy." jh-chart-betalead.js draws the daily engine justhodl-beta-leaders
// (data/beta-leaders/series.json) as a pane on chart.html, listed under CORE SIX.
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
const BL = require('../jh-chart-betalead.js');

const pack = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(root, 'aws/ops/reports/8011-pattern-bars.json.gz'))));
const bars = (sym) => { const b = pack.bars[sym]; return b.t.map((t, i) => ({ time: t * 86400, open: b.o[i], high: b.h[i], low: b.l[i], close: b.c[i] })); };
const day = (t) => new Date(t * 1000).toISOString().slice(0, 10);

// a series shaped like the engine's: one row per S&P session, percentile rising through the last 30 sessions
function seriesFor(d) {
  const days = d.map((b) => day(b.time));
  const n = days.length;
  const pct = days.map((_, i) => (i < 30 ? null : i > n - 30 ? 60 + (i - (n - 30)) * 1.3 : 40 + (i % 50)));
  const side = days.map((_, i) => (i > n - 20 ? 1 : 0));
  return {
    engine: 'justhodl-beta-leaders', as_of: days[n - 1], d: days, pct,
    run: days.map((_, i) => (pct[i] == null ? null : (pct[i] - 50) / 10)), spx21: days.map(() => 1.2), side,
    signals: [[days[n - 200], 0], [days[n - 5], 1]],
    reading: { last_signal: days[n - 5] },
    record: {
      train: { n: 33, sig63: 3.73, up63: 69.7, base63: 1.59, baseup63: 62.2, dip: -4.03, basedip: -6.0 },
      test: { n: 11, sig63: 5.55, up63: 90.0, base63: 3.04, baseup63: 74.9, dip: -2.52, basedip: -4.45 },
    },
    verdict: 'Held up after 2010: better 3-month odds and shallower dips than an ordinary day.',
  };
}
function fakeChart() {
  const made = [];
  const mk = (kind) => (opts) => { const s = { kind, opts, data: null, markers: null, setData(x) { this.data = x; }, setMarkers(m) { this.markers = m; } }; made.push(s); return s; };
  return { made, c: { addLineSeries: mk('line'), addHistogramSeries: mk('hist') } };
}

test('id, version and data address', () => {
  assert.equal(BL.version, '1.0.0');
  assert.equal(BL.id, 'xbeta');
  assert.equal(BL.url, '/data/beta-leaders/series.json');
});

test('daily bars read their own session; never a later one', () => {
  const d = bars('SPY').slice(-300), doc = seriesFor(d);
  const m = BL.mapBars(d, doc);
  for (let i = 0; i < d.length; i++) {
    assert.ok(m[i] >= 0);
    assert.ok(doc.d[m[i]] <= day(d[i].time), 'no look-ahead at ' + i);
    assert.equal(doc.d[m[i]], day(d[i].time));
  }
});

test('weekly bars read the last session of their week', () => {
  const d = bars('SPY').slice(-300), doc = seriesFor(d);
  const wk = d.filter((b, i) => i % 5 === 0);
  const m = BL.mapBars(wk, doc);
  for (let i = 0; i < wk.length - 1; i++) {
    const next = day(wk[i + 1].time);
    assert.ok(doc.d[m[i]] < next);
    assert.equal(doc.d[m[i] + 1], next, 'last session before the next week starts');
  }
});

test('intraday bars read the prior session (the day\'s reading is only known after its close)', () => {
  const d = bars('SPY').slice(-60), doc = seriesFor(d);
  const intr = [];
  for (const b of d.slice(-3)) for (let h = 0; h < 7; h++) intr.push({ time: b.time + (14.5 + h) * 3600, close: b.close });
  const m = BL.mapBars(intr, doc);
  for (let i = 0; i < intr.length; i++) {
    const sess = BL.nyDay(intr[i].time, true);
    assert.ok(doc.d[m[i]] < sess, doc.d[m[i]] + ' vs ' + sess);
  }
});

test('draws shade, guides, the line with signal dots and a readout with both records', () => {
  const d = bars('SPY').slice(-300), doc = seriesFor(d);
  BL._set(doc);
  const f = fakeChart(), ve = { textContent: '', title: '', style: {} }, head = { title: '', querySelector: () => ve }, out = [];
  const pts = BL.draw({ c: f.c, d, o: { id: 'xbeta' }, head, out });
  assert.ok(Array.isArray(pts) && pts.length > 200);
  assert.equal(out.length, 5); // shade + 3 guides + line
  assert.equal(out.length, f.made.length);
  const line = f.made.find((s) => s.opts.title === 'Beta run pct');
  assert.ok(line && line.data.length === pts.length);
  assert.equal(line.markers.length, 2);
  assert.equal(line.markers[1].size, 2, 'strong signal is the big dot');
  assert.equal(line.markers[1].time, d[d.length - 5].time);
  const last = line.data[line.data.length - 1];
  assert.ok(last.value >= 80 && last.color === '#00e676', 'top run while sideways is green');
  assert.ok(/^Beta run \d+(st|nd|rd|th) pct · /.test(ve.textContent) && /SIGNAL/.test(ve.textContent), ve.textContent);
  assert.ok(!/NaN|undefined/.test(ve.textContent));
  assert.ok(/Rule set on 1996-2010: 33 signals/.test(head.title) && /Checked on 2011 to today: 11 signals/.test(head.title), head.title);
  assert.ok(/\+5\.5% on average, up 90%/.test(head.title));
  for (const s of f.made) for (let k = 1; k < s.data.length; k++) assert.ok(s.data[k].time > s.data[k - 1].time);
});

test('bars before the series starts get a plain note, not an empty pane', () => {
  const d = bars('SPY').slice(-300), doc = seriesFor(d.slice(-10));
  doc.pct = doc.d.map(() => null);
  BL._set(doc);
  const ve = { textContent: '', style: {} };
  assert.equal(BL.draw({ c: fakeChart().c, d: d.slice(0, 100), o: { id: 'xbeta' }, head: { querySelector: () => ve }, out: [] }), null);
  assert.ok(/no beta reading for these dates/.test(ve.textContent), ve.textContent);
});

test('engine lists xbeta under CORE SIX with its own pane; chart.html loads the module before the engine', () => {
  const eng = read('jh-chart-engine.js'), html = read('chart.html');
  assert.ok(eng.includes('{id:"xbeta",n:"Beta vs leaders",on:0,cat:"Core six",k:"blead",c:"#4fc3f7"},'));
  assert.ok(eng.includes('else if(o.k==="blead"){'));
  assert.ok(eng.includes('(typeof window!=="undefined")&&window.JHBetaLead'), 'guarded for the bare paint test');
  const menu = eng.indexOf('row("xbeta",'), trend = eng.indexOf('row("xtrend",'), all = eng.indexOf('<button type=button data-six-all');
  assert.ok(trend > 0 && trend < menu && menu < all, 'row sits inside the CORE SIX block so it is lifted with it');
  const tag = html.indexOf('<script src="/jh-chart-betalead.js?v=20261218">'), engTag = html.indexOf('<script src="/jh-chart-engine.js?');
  assert.ok(tag > 0 && tag < engTag);
  assert.match(html, /&wick=20261112&blead=20261218&(?:yoyf=20261218&)?(?:qnt=20261219&)?repo=20261121&/);   // &ldr stays last for older gates; Dec 18 &yoyf may follow
});

test('the ledger takes this layer off first', () => {
  const L = require('./fixtures/chart-beta-lead/pairs.json');
  for (const f of ['chart.html', 'jh-chart-engine.js']) {
    assert.equal(sha(ledger.peelYoYTurn(read(f), f)), L[f].after, f);   // Dec 18 YoY turn forecast layer sits on top (tests/chart-yoyturn.test.js)
    assert.equal(sha(ledger.peelBetaLead(read(f), f)), L[f].before, f);
  }
});
