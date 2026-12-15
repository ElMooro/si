'use strict';
// Khalid, 2026-12-15: "Chart-pro needs a lot of the back end hooked up to it. Like for ex most its tickers either dont pull up or dont
// have the entire history etc so fuse all whats necessary from my regular chart to chart-pro."
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const DATA = fs.readFileSync(path.join(R, 'jh-chart-pro-data.js'), 'utf8');
const DOCK = fs.readFileSync(path.join(R, 'jh-chart-pro-dock.js'), 'utf8');

function bars(n, flat) {
  const out = [], t0 = Date.parse('2000-01-03T00:00:00Z') / 1000;
  for (let i = 0; i < n; i++) { const c = 10 + i * 0.01; out.push({ time: t0 + i * 86400, open: c, high: flat ? c : c + 1, low: flat ? c : c - 1, close: c, volume: 100 }); }
  return out;
}

function world(mainBars, search = '') {
  const calls = { orig: [], equity: [], series: [], range: null, asked: [] };
  const ctx = {
    console, setTimeout: (f, ms) => { if (!ms || ms < 1000) f(); return 0; }, clearTimeout() {}, Promise, Date, Object, Math, Map, JSON, String, Number, isFinite,
    location: { pathname: '/chart-pro.html', search },
    localStorage: { getItem: () => null },
    document: { getElementById: () => null, createElement: () => ({ style: {}, setAttribute() {} }), body: { appendChild() {} } },
    jhSeriesProvider: (id) => (/^(fred|ecb):/.test(String(id)) ? String(id).split(':')[0] : null),
    JH_INDEX_MAP: { SPX: '^GSPC' },
    ExpressionEngine: { parse: () => null },
  };
  ctx.window = ctx;
  ctx.window.parent = { jhKlines: (sym, tf) => { calls.asked.push([sym, tf]); return Promise.resolve(typeof mainBars === 'function' ? mainBars(sym) : mainBars); } };
  ctx.State = { activeTicker: 'AAA', activeChartPane: 0, tf: { mult: 1, span: 'day', days: 250 }, changeMode: 'price', nativeChart: null };
  ctx.SymDir = { _seriesCache: new Map(), series: (id) => Promise.resolve({ obs: [] }) };
  ctx.NativeChart = {
    _renderEpoch: {},
    render(t) { calls.orig.push(t); return Promise.resolve(); },
    disposePane() {}, _shell() {},
    guessType: (t) => (/USD$/.test(t) ? 'crypto' : ''),
    renderEquity(t) {
      calls.equity.push({ t, days: ctx.State.tf.days });
      return ctx.SymDir._seriesCache.get(t).then((pk) => { calls.packet = pk; ctx.State.nativeChart = { timeScale: () => ({ setVisibleRange: (r) => { calls.range = r; } }) }; });
    },
    renderSeries(t) { calls.series.push(t); return Promise.resolve(); },
  };
  ctx.jhWarehouseDailyTail = (rows) => rows;
  vm.createContext(ctx);
  vm.runInContext(DATA, ctx);
  return { ctx, calls };
}
const settle = () => new Promise((r) => setImmediate(r));

test('the dock loads the data hookup right after the look, and chart.html never loads it', () => {
  new vm.Script(DATA);
  assert.ok(DOCK.includes('"jh-chart-pro-look", "jh-chart-pro-data"'));
  assert.ok(!fs.readFileSync(path.join(R, 'chart.html'), 'utf8').includes('jh-chart-pro-data'));
  assert.ok(DATA.includes('jhKlines'));
});

test('a stock is drawn from the main chart\'s bars, with its whole history, opening on the chosen window', async () => {
  const { ctx, calls } = world(bars(6000));
  ctx.State.activeTicker = 'NVDA';
  await ctx.NativeChart.render('NVDA'); await settle();
  assert.deepEqual(calls.orig.filter((t) => t === 'NVDA'), []);
  const eq = calls.equity.find((e) => e.t === 'NVDA');
  assert.ok(eq, 'drawn by the candle renderer');
  assert.equal(eq.days, 99999, 'no 250-bar cut');
  assert.equal(ctx.State.tf.days, 250, 'the chosen window is kept');
  assert.equal(calls.packet.ohlc.length, 6000);
  assert.equal(calls.packet.first, '2000-01-03');
  assert.equal(calls.packet.source, 'main chart data');
  assert.ok(calls.range && calls.range.from > '2015-01-01', 'opens on the last 250 days');
  assert.deepEqual(calls.asked.find((a) => a[0] === 'NVDA'), ['NVDA', '1d']);
});

test('TradingView-style ids, crypto, FX and indexes go through the main chart too', async () => {
  const { ctx, calls } = world(bars(400));
  for (const s of ['NASDAQ:NVDA', 'TVC:DXY', 'BTCUSD', 'EURUSD', 'SPX', 'FX_IDC:AUDXDR']) {
    ctx.State.activeTicker = s;
    await ctx.NativeChart.render(s); await settle();
    assert.ok(calls.equity.some((e) => e.t === s), s);
  }
  for (const s of ['NASDAQ:NVDA', 'TVC:DXY', 'BTCUSD', 'EURUSD', 'SPX', 'FX_IDC:AUDXDR']) assert.ok(!calls.orig.includes(s), s);
});

test('a line-only answer (an economic series) is drawn as a line, and data series keep chart-pro\'s own route', async () => {
  const { ctx, calls } = world(bars(300, true));
  ctx.State.activeTicker = 'ECONOMICS:USGDP';
  await ctx.NativeChart.render('ECONOMICS:USGDP'); await settle();
  assert.deepEqual(calls.series, ['ECONOMICS:USGDP']);
  ctx.State.activeTicker = 'FRED:DGS10';
  await ctx.NativeChart.render('FRED:DGS10');
  assert.ok(calls.orig.includes('FRED:DGS10'));
  ctx.State.activeTicker = 'fred:WALCL';
  await ctx.NativeChart.render('fred:WALCL');
  assert.ok(calls.orig.includes('fred:WALCL'));
  // a data series the warehouse has nothing for asks the main chart
  const d = await ctx.SymDir.series('fred:NOPE');
  assert.equal(d.obs.length, 300);
});

test('when the main chart has nothing, chart-pro\'s own route runs as before; intraday, ratio and the off switch are untouched', async () => {
  const { ctx, calls } = world([]);
  ctx.State.activeTicker = 'ZZZZ';
  await ctx.NativeChart.render('ZZZZ'); await settle();
  assert.ok(calls.orig.includes('ZZZZ'));
  ctx.State.tf = { mult: 5, span: 'minute', days: 5 };
  ctx.State.activeTicker = 'NVDA';
  await ctx.NativeChart.render('NVDA');
  assert.ok(calls.orig.includes('NVDA'));
  ctx.State.tf = { mult: 1, span: 'day', days: 250 }; ctx.State.ratioSymbol = 'SPY';
  await ctx.NativeChart.render('QQQ');
  assert.ok(calls.orig.includes('QQQ'));
  const off = world(bars(100), '?jhprodata=0');
  off.ctx.State.activeTicker = 'NVDA';
  await off.ctx.NativeChart.render('NVDA');
  assert.ok(off.calls.orig.includes('NVDA'));
  assert.equal(off.calls.equity.length, 0);
});

test('crypto keeps the main chart\'s own last bar (no US-stock Polygon tail on top)', () => {
  const { ctx } = world(bars(10));
  ctx.State.activeTicker = 'BTCUSD';
  assert.equal(ctx.jhWarehouseDailyTail([{ time: '2026-12-15' }]).length, 0);
  ctx.State.activeTicker = 'NVDA';
  assert.equal(ctx.jhWarehouseDailyTail([{ time: '2026-12-15' }]).length, 1);
});

// ops 7993: TradingView watchlist names the main chart answers to under another name
function freshBars(n, endIso) {
  const out = [], end = Date.parse(endIso + 'T00:00:00Z') / 1000;
  for (let i = n - 1; i >= 0; i--) { const c = 50 + i * 0.01; out.push({ time: end - i * 86400, open: c, high: c + 1, low: c - 1, close: c, volume: 1 }); }
  return out;
}
test('TradingView names are tried under the names the main chart knows, and the chart keeps his id', async () => {
  const today = new Date().toISOString().slice(0, 10);
  const known = { NVDA: 1, 'BTC-USD': 1, 'SOL-USD': 1, 'CL=F': 1, 'EURUSD=X': 1, 'GC=F': 1 };
  const { ctx, calls } = world((s) => (known[s] ? freshBars(500, today) : []));
  const names = ctx.jhProData.names;
  assert.deepEqual(Array.from(names('NASDAQ:NVDA')), ['NASDAQ:NVDA', 'NVDA']);
  assert.ok(Array.from(names('BINANCE:BTCUSDT')).includes('BTC-USD'));
  assert.ok(Array.from(names('COINBASE:SOLUSD')).includes('SOL-USD'));
  assert.deepEqual(Array.from(names('NYMEX:CL1!')), ['NYMEX:CL1!', 'CL=F']);
  assert.deepEqual(Array.from(names('CL1!')), ['CL1!', 'CL=F']);
  assert.deepEqual(Array.from(names('OANDA:XAUUSD')), ['OANDA:XAUUSD', 'GC=F']);
  const fx = Array.from(names('FX:EURUSD'));
  assert.equal(fx[1], 'EURUSD=X'); assert.ok(fx.includes('FRED:DEXUSEU'));
  assert.deepEqual(Array.from(names('BTCUSD')), ['BTCUSD'], 'a coin pair is not read as currencies');
  assert.deepEqual(Array.from(names('AAPL')), ['AAPL']);
  for (const s of ['NASDAQ:NVDA', 'BINANCE:BTCUSDT', 'COINBASE:SOLUSD', 'CL1!', 'FX:EURUSD']) {
    ctx.State.activeTicker = s;
    await ctx.NativeChart.render(s); await settle();
    assert.ok(calls.equity.some((e) => e.t === s), s + ' drawn under his own id');
    assert.ok(!calls.orig.includes(s), s);
  }
  assert.equal(ctx.jhProData.stats.last.as, 'EURUSD=X');
});

test('a stale answer gives way to a current one under another name', async () => {
  const today = new Date().toISOString().slice(0, 10);
  const { ctx } = world((s) => (s === 'EURUSD' ? freshBars(900, '2026-10-02') : s === 'C:EURUSD' ? freshBars(300, today) : []));
  const pk = await ctx.jhProData.ask('EURUSD');
  assert.equal(pk.last, today);
  assert.equal(pk.via_name, 'C:EURUSD');
});

test('older history from chart-pro\'s own route is joined in front only when the two agree where they overlap', () => {
  const { ctx } = world(bars(10));
  const pk = { first: '1970-01-02', last: '2026-12-15', candles: true, ohlc: [], obs: [] };
  for (let i = 0; i < 30; i++) { const d = new Date(Date.UTC(1970, 0, 2 + i)).toISOString().slice(0, 10); pk.ohlc.push([d, 90, 91, 89, 90, 0]); pk.obs.push([d, 90]); }
  const older = [];
  for (let i = 0; i < 60; i++) { const d = new Date(Date.UTC(1969, 11, 3 + i)).toISOString().slice(0, 10); older.push([d, 90.5, 90.5, 90.5, 90.5, 0]); }
  const joined = ctx.jhProData.joinOlder(pk, older);
  assert.ok(joined.first < '1970-01-01');
  assert.equal(joined.ohlc.length, pk.ohlc.length + joined.older_rows);
  const otherScale = older.map((r) => [r[0], 900, 900, 900, 900, 0]);
  assert.equal(ctx.jhProData.joinOlder(pk, otherScale), pk, 'another scale is never joined');
});
