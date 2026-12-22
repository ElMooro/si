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

// a group series shaped like the engine's g/<group>.json: one row per session, leaders flat, betas rising at the end
function groupFor(d, id) {
  const days = d.map((b) => day(b.time));
  const n = days.length;
  const pct = days.map((_, i) => (i < 30 ? null : i > n - 30 ? 60 + (i - (n - 30)) * 1.3 : 40 + (i % 50)));
  const side = days.map((_, i) => (i > n - 20 ? 1 : 0));
  let l = 100, b = 100;
  const L = [], B = [];
  days.forEach((_, i) => { l *= 1 + (i % 7 === 0 ? 0.002 : -0.0003); b *= 1 + (i > n - 25 ? 0.01 : (i % 5 === 0 ? 0.003 : -0.0005)); L.push(+l.toFixed(3)); B.push(+b.toFixed(3)); });
  return {
    id, name: id === 'crypto' ? 'Crypto' : id === 'semis' ? 'Chips' : 'US market',
    leaders_label: id === 'crypto' ? 'Bitcoin + Ether' : 'Largest chip companies', betas_label: 'High-beta names',
    as_of: days[n - 1], d: days, L, B, pct, side, run: days.map(() => 1),
    rule: { window: id === 'crypto' ? 30 : 21, pct: 80, strong: 90, k_side: 0.5, side_fixed: null },
    signals: [[days[n - 200], 0], [days[n - 5], 1]],
    reading: { last_signal: days[n - 5] },
    members_now: { as_of: days[n - 1], leaders: [['NVDA', 0.4], ['AVGO', 0.3], ['AMD', 0.3]], betas: [['MU', 2.1, false], ['AMAT', 1.9, false], ['LRCX', 1.8, false], ['ON', 1.7, true]] },
    record: {
      train: { from: '1996-01-01', to: '2010-12-31', n: 33, sig63: 3.73, up63: 69.7, base63: 1.59, baseup63: 62.2, dip: -4.03, basedip: -6.0 },
      test: { from: '2011-01-01', to: '2026-12-21', n: 11, sig63: 5.55, up63: 90.0, base63: 3.04, baseup63: 74.9, dip: -2.52, basedip: -4.45 },
    },
    edge: 'tested', edge_text: 'Tested edge: signals beat an ordinary day at three months both in the early years and the later years.',
    note: 'Leaders and the beta pool: S&P 500 members of the group as of each date.',
  };
}
const INDEX = { groups: [{ id: 'us' }, { id: 'semis' }, { id: 'crypto' }], map: { NVDA: 'semis', SPY: 'us', 'BRK-B': 'financials', GLD: 'gold' }, coins: ['SOL', 'ADA', 'DOGE'] };
function fakeChart() {
  const made = [];
  const mk = (kind) => (opts) => { const s = { kind, opts, data: null, markers: null, setData(x) { this.data = x; }, setMarkers(m) { this.markers = m; } }; made.push(s); return s; };
  let scale = null;
  return { made, scale: () => scale, c: { addLineSeries: mk('line'), addHistogramSeries: mk('hist'), priceScale: () => ({ applyOptions(o) { scale = o; } }) } };
}
const store = {};
global.localStorage = { getItem: (k) => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = String(v); } };
function paneHead() { const ve = { textContent: '', title: '', style: {} }; return { ve, head: { title: '', querySelector: (q) => (q === '.osc-v' ? ve : null) } }; }

test('id, version and data address', () => {
  assert.equal(BL.version, '2.0.0');
  assert.equal(BL.id, 'xbeta');
  assert.equal(BL.url, '/data/beta-leaders/groups.json');
});

test('each symbol reads its own market: coins vs altcoins, chip stocks vs chip leaders, unknown falls back to the US market', () => {
  assert.deepEqual(BL.groupOf('BTCUSD', INDEX), { id: 'crypto', fallback: false });
  assert.deepEqual(BL.groupOf('X:ETHUSD', INDEX), { id: 'crypto', fallback: false });
  assert.deepEqual(BL.groupOf('SOL-USD', INDEX), { id: 'crypto', fallback: false });
  assert.deepEqual(BL.groupOf('DOGEUSDT', INDEX), { id: 'crypto', fallback: false });
  assert.deepEqual(BL.groupOf('NVDA', INDEX), { id: 'semis', fallback: false });
  assert.deepEqual(BL.groupOf('NASDAQ:NVDA', INDEX), { id: 'semis', fallback: false });
  assert.deepEqual(BL.groupOf('BRK.B', INDEX), { id: 'financials', fallback: false });
  assert.deepEqual(BL.groupOf('GLD', INDEX), { id: 'gold', fallback: false });
  assert.deepEqual(BL.groupOf('ZZZZ', INDEX), { id: 'us', fallback: true });
  assert.deepEqual(BL.groupOf('EURUSD', INDEX), { id: 'us', fallback: true }, 'a currency is not a coin');
});

test('daily bars read their own session; never a later one', () => {
  const d = bars('SPY').slice(-300), doc = groupFor(d, 'us');
  const m = BL.mapBars(d, doc);
  for (let i = 0; i < d.length; i++) {
    assert.ok(m[i] >= 0);
    assert.ok(doc.d[m[i]] <= day(d[i].time), 'no look-ahead at ' + i);
    assert.equal(doc.d[m[i]], day(d[i].time));
  }
});

test('weekly bars read the last session of their week', () => {
  const d = bars('SPY').slice(-300), doc = groupFor(d, 'us');
  const wk = d.filter((b, i) => i % 5 === 0);
  const m = BL.mapBars(wk, doc);
  for (let i = 0; i < wk.length - 1; i++) {
    const next = day(wk[i + 1].time);
    assert.ok(doc.d[m[i]] < next);
    assert.equal(doc.d[m[i] + 1], next, 'last session before the next week starts');
  }
});

test('intraday bars read the prior session (the day\'s reading is only known after its close)', () => {
  const d = bars('SPY').slice(-60), doc = groupFor(d, 'us');
  const intr = [];
  for (const b of d.slice(-3)) for (let h = 0; h < 7; h++) intr.push({ time: b.time + (14.5 + h) * 3600, close: b.close });
  const m = BL.mapBars(intr, doc);
  for (let i = 0; i < intr.length; i++) {
    const sess = BL.nyDay(intr[i].time, true);
    assert.ok(doc.d[m[i]] < sess, doc.d[m[i]] + ' vs ' + sess);
  }
});

test('Move view: leaders and betas as two lines with the gap as bars, signal dots, readout names the pair', () => {
  const d = bars('NVDA').slice(-300), g = groupFor(d, 'semis');
  BL._set(INDEX, { semis: g });
  store['jh-beta-mode'] = 'move';
  const f = fakeChart(), h = paneHead(), out = [];
  const pts = BL.draw({ c: f.c, d, o: { id: 'xbeta' }, head: h.head, out, sym: 'NVDA' });
  assert.ok(Array.isArray(pts) && pts.length > 200);
  const lead = f.made.find((s) => s.opts.title === 'Leaders'), beta = f.made.find((s) => s.opts.title === 'Betas'), gap = f.made.find((s) => s.opts.title === 'Gap');
  assert.ok(lead && beta && gap, f.made.map((s) => s.opts.title).join());
  assert.equal(out.length, 3);
  const k = gap.data.length - 1;
  assert.ok(Math.abs(gap.data[k].value - (beta.data[k].value - lead.data[k].value)) < 1e-9, 'gap = betas minus leaders');
  assert.ok(lead.data[lead.data.length - 1].color === '#ffb300', 'leaders line amber while sideways');
  assert.equal(beta.markers.length, 2);
  assert.equal(beta.markers[1].size, 2, 'strong signal is the big dot');
  assert.ok(/^Chips · NVDA, AVGO, AMD vs MU, AMAT, LRCX \+1 · betas [+-]\d/.test(h.ve.textContent), h.ve.textContent);
  assert.ok(/gap \d+(st|nd|rd|th) pct/.test(h.ve.textContent) && /SIGNAL/.test(h.ve.textContent) && /tested edge/.test(h.ve.textContent));
  assert.ok(!/NaN|undefined/.test(h.ve.textContent));
  assert.ok(/Early years \(rule set on the US market\) \(1996-2010\): 33 signals/.test(h.head.title), h.head.title);
  assert.ok(/Later years \(2011-2026\): 11 signals; leaders 3 months later \+5\.5% on average, up 90%/.test(h.head.title), h.head.title);
  assert.ok(/Betas now: MU \(beta 2\.1\)/.test(h.head.title) && /Tested edge/.test(h.head.title));
  assert.deepEqual(f.scale(), { mode: 0 });
  for (const s of f.made) for (let q = 1; q < s.data.length; q++) assert.ok(s.data[q].time > s.data[q - 1].time);
});

test('YoY, Lines and Rank views', () => {
  const d = bars('SPY').slice(-600), g = groupFor(d, 'semis');
  BL._set(INDEX, { semis: g });
  store['jh-beta-mode'] = 'yoy';
  let f = fakeChart(), h = paneHead();
  BL.draw({ c: f.c, d, o: {}, head: h.head, out: [], sym: 'NVDA' });
  const ly = f.made.find((s) => s.opts.title === 'Leaders');
  assert.equal(ly.data.length, d.length - 252, 'a year of history before the first YoY point');
  store['jh-beta-mode'] = 'lines';
  f = fakeChart(); h = paneHead();
  BL.draw({ c: f.c, d, o: {}, head: h.head, out: [], sym: 'NVDA' });
  const ll = f.made.find((s) => s.opts.title === 'Leaders'), bl = f.made.find((s) => s.opts.title === 'Betas');
  assert.equal(ll.data[0].value, 100); assert.equal(bl.data[0].value, 100);
  assert.ok(!f.made.find((s) => s.opts.title === 'Gap'));
  assert.deepEqual(f.scale(), { mode: 1 }, 'log scale for the two lines');
  store['jh-beta-mode'] = 'rank';
  f = fakeChart(); h = paneHead();
  BL.draw({ c: f.c, d, o: {}, head: h.head, out: [], sym: 'NVDA' });
  const pl = f.made.find((s) => s.opts.title === 'Gap pct');
  assert.ok(pl && pl.data[pl.data.length - 1].color === '#00e676', 'top gap while sideways is green');
  assert.ok(['90', '80', '50'].every((t) => f.made.find((s) => s.opts.title === t)));
  store['jh-beta-mode'] = 'move';
});

test('a symbol with no group says it reads the US market', () => {
  const d = bars('SPY').slice(-300), g = groupFor(d, 'us');
  BL._set(INDEX, { us: g });
  const f = fakeChart(), h = paneHead();
  BL.draw({ c: f.c, d, o: {}, head: h.head, out: [], sym: 'ZZZZ' });
  assert.ok(/\(no own group\)/.test(h.ve.textContent), h.ve.textContent);
  assert.ok(/ZZZZ has no group of its own/.test(h.head.title));
});

test('bars before the series starts get a plain note, not an empty pane', () => {
  const d = bars('SPY').slice(-300), g = groupFor(d.slice(-10), 'us');
  g.pct = g.d.map(() => null);
  BL._set(INDEX, { us: g });
  const h = paneHead();
  assert.equal(BL.draw({ c: fakeChart().c, d: d.slice(0, 100), o: { id: 'xbeta' }, head: h.head, out: [], sym: 'SPY' }), null);
  assert.ok(/no us market reading for these dates/.test(h.ve.textContent), h.ve.textContent);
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
