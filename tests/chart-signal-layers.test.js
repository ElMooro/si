'use strict';
// 2026-12-15, Khalid: "You should analyze and audit chart-pro bcs you will find a lot of things that would improve my system exponentially".
// chart-pro's per-stock engine signals, carried onto the main chart: the Signals tab (jh-chart-signals.js) and two engine hooks.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const vm = require('vm');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const ENGINE = read('jh-chart-engine.js'), HTML = read('chart.html'), SRC = read('jh-chart-signals.js'), DESK = read('jh-chart-ai-desk.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const LAYER = require('./fixtures/chart-signal-layers/pairs.json');
const RSR = require('./fixtures/chart-rs-rollover/pairs.json');
const plainOf = (v) => JSON.parse(JSON.stringify(v));
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');

test('chart.html asks for the new engine and the ledger takes this layer off onto the RS rollover layer', () => {
  assert.ok(HTML.includes('&rsr=20261214b&sig=20261215&'));
  for (const [f, raw] of [['jh-chart-engine.js', ENGINE], ['chart.html', HTML]]) {
    assert.equal(sha(ledger.peelChartPatterns(raw, f)), LAYER[f].after, f + ' under the chart patterns layer');
    assert.equal(sha(ledger.peelSignalLayers(raw, f)), LAYER[f].before, f);
    assert.equal(LAYER[f].before, RSR[f].after, f + ' sits on the RS rollover layer');
  }
});

test('the engine asks for signal marks on candles and signal lines in the price view, each in a try', () => {
  const m = ENGINE.indexOf('var sigMk=window.jhSignalMarks(display, active, tf, kind);');
  assert.ok(m > ENGINE.indexOf('var distMk=window.jhDistributionMarks(') && m < ENGINE.indexOf('if(mk.length){ mk=dedupeTape(mk); c.setMarkers(mk); }'));
  const l = ENGINE.indexOf('(window.jhSignalLines(active, tf, kind)||[]).forEach(');
  assert.ok(l > ENGINE.indexOf('if(lastSrPack&&lastSrPack.rails){') && l < ENGINE.indexOf('volTapeEvents=[];', l), 'right after the S/R rails, in the price view');
  assert.ok(ENGINE.includes('addPriceLine(sl.px, sl.color, sl.title, "sig"+six, sl.dash==null?2:sl.dash);'));
});

function load(fetched) {
  const el = () => ({ style: {}, setAttribute() {}, appendChild() {}, addEventListener() {}, classList: { add() {}, remove() {}, toggle() {}, contains: () => false } });
  const doc = { createElement: el, head: el(), body: el(), documentElement: el(), getElementById: () => null, querySelector: () => null, addEventListener() {} };
  const store = {};
  const win = { document: doc, localStorage: { getItem: (k) => store[k] || null, setItem: (k, v) => { store[k] = v; } },
    fetch: (u) => Promise.resolve(fetched[u] ? { ok: true, json: () => Promise.resolve(fetched[u]) } : { ok: false }) };
  const ctx = vm.createContext({ window: win, setTimeout: () => 0, Math, Date, JSON, Object, Array, String, Number, isFinite, Promise, encodeURIComponent });
  vm.runInContext(SRC, ctx);
  return win;
}
const CARD = { t: 'AAA', as_of: '2026-12-15T15:10:00+00:00', sp500: true, leader: false, cap_musd: 5000, count: { bull: 2, bear: 1, info: 0 },
  signals: [{ key: 'valuation', label: 'Valuation', tone: 1, line: 'Opportunity', detail: { price_then: 50, fv_low: 60, fv_mid: 70, fv_high: 80, methods: { DCF: 60 } }, src_as_of: '2026-12-15T14:04:00+00:00' },
    { key: 'analysts', label: 'Analysts', tone: 1, line: 'Target $65', detail: { target_median: 65, price_then: 50 } },
    { key: 'congress', label: 'Congress', tone: -1, line: 'Congress: 0 buys, 2 sells', detail: { buyers: [{ member: 'A <b>', party: 'D', state: 'CA', amount: '$1K', date: '2026-01-07' }] } }],
  lines: [{ px: 60, kind: 'fv_low' }, { px: 70, kind: 'fv_mid' }, { px: 80, kind: 'fv_high' }, { px: 65, kind: 'analyst' }, { px: 49, kind: 'entry' }, { px: 44, kind: 'stop' }, { px: 72, kind: 'target' }],
  marks: [{ date: '2026-01-07', kind: 'congress_buy' }, { date: '2026-01-10', kind: 'insider_buy' }, { date: '2025-06-01', kind: 'congress_buy' }],
  upcoming: [{ date: '2026-12-18', type: 'EARNINGS', title: 'Earnings after the close', eps_est: 1.23 }] };
function dailyBars(from, n) { const out = []; let t = Date.UTC(...from) / 1000; while (out.length < n) { const d = new Date(t * 1000).getUTCDay(); if (d && d < 6) out.push({ time: t, close: 52 }); t += 86400; } return out; }

test('loaded once by jh-chart-ai-desk.js, keeps the chart colours, real data only', () => {
  assert.ok(SRC.startsWith('/* jh-chart-signals.js -- jh-reskin-skip'));
  assert.match(DESK, /s\.src = "\/jh-chart-signals\.js\?v=\d+";/);
  assert.match(DESK, /__jhSignalsBoot/);
  assert.ok(!/Math\.random/.test(SRC));
  assert.ok(!/\$\{/.test(SRC), 'no template strings inside colours');
});

test('lines follow the layer switches and stay off when the prices do not fit the chart', () => {
  const S = load({}).JHSignals;
  const kinds = (ls) => ls.map((l) => l.title).join(',');
  assert.equal(kinds(S.linesFor(CARD, S.DEF, 52)), 'Fair value,Analyst target', 'default: fair value and analysts');
  assert.equal(S.linesFor(CARD, { fv: 1, band: 1, analyst: 0, setup: 1 }, 52).length, 6);
  assert.deepEqual(plainOf(S.linesFor(CARD, S.DEF, 260)), [], 'five times the engine price: a split or another class, no lines');
  assert.deepEqual(plainOf(S.linesFor(CARD, S.DEF, null)), []);
  assert.deepEqual(plainOf(S.linesFor(null, S.DEF, 52)), []);
});

test('marks land on the bar of that day (a weekend on the Friday) and only on daily or slower bars', () => {
  const S = load({}).JHSignals;
  const d = dailyBars([2026, 0, 2], 30); // 2026-01-02 is a Friday
  const mk = S.marksFor(CARD, { congress: 1, insider: 1 }, d);
  const iso = (t) => new Date(t * 1000).toISOString().slice(0, 10);
  assert.deepEqual(plainOf(mk.map((m) => iso(m.time) + ' ' + m.text)), ['2026-01-07 Congress', '2026-01-09 Insiders'], 'Saturday the 10th sits on Friday the 9th; a date before the bars is left out');
  assert.equal(S.marksFor(CARD, { congress: 1, insider: 0 }, d).length, 1);
  const intraday = d.map((b, i) => ({ time: d[0].time + i * 300, close: 52 }));
  assert.deepEqual(plainOf(S.marksFor(CARD, { congress: 1, insider: 1 }, intraday)), []);
});

test('the tab lists every engine reading, upside from the price now, the layer switches and the dark feeds; text is escaped', () => {
  const S = load({}).JHSignals;
  const ix = { n_stocks: 2156, lists: { many_agree: { label: '3 or more engines lean bullish', n: 2, tickers: ['AAA', 'BBB'] } }, tickers: { AAA: [2, 1, 3, 1], BBB: [4, 0, 4, 0] },
    sources: { opportunities: { status: 'ok' }, theme_cascade: { status: 'empty' } } };
  const h = S.tabHtml('AAA', CARD, ix, 52);
  for (const s of ['Engines bullish', 'Valuation', 'Analysts', 'Congress', '+35%', 'Coming up', 'EPS est 1.23', 'data-sig-layer=\'fv\'', 'data-dr-sym=\'BBB\'', 'theme cascade (empty)', 'S&amp;P 500'])
    assert.ok(h.includes(s), s);
  assert.ok(h.includes('A &lt;b&gt;') && !h.includes('A <b>'), 'names escaped');
  const none = S.tabHtml('ZZZ', null, ix, 10);
  assert.ok(none.includes('No JustHodl engine has a reading on ZZZ today') && none.includes('2,156'));
});

test('the chart hooks read the stock card once and return nothing until it arrives', async () => {
  const W = load({ '/data/stock-signals/t/BRK.B.json': null, '/data/stock-signals/t/BRK-B.json': CARD });
  W.lastBars = dailyBars([2026, 0, 2], 30); W.jhActive = 'BRK.B';
  let painted = 0; W.paint = () => { painted++; };
  assert.deepEqual(plainOf(W.jhSignalLines('BRK.B', '1d', 'candles')), []);
  await new Promise((r) => setImmediate(r)); await new Promise((r) => setImmediate(r));
  assert.equal(painted, 1, 'drawn again once the card is in');
  assert.equal(W.jhSignalLines('BRK.B', '1d', 'candles').length, 2, 'the dash variant was tried after the dot');
  assert.equal(W.jhSignalMarks(W.lastBars, 'BRK.B', '1d', 'candles').length, 1);
  assert.deepEqual(plainOf(W.jhSignalLines('EURUSD=X', '1d', 'candles')), [], 'not a stock ticker');
});
