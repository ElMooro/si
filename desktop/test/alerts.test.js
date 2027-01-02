'use strict';
const test = require('node:test');
const assert = require('node:assert');
const os = require('os'), fs = require('fs'), path = require('path');
const A = require('../src/main/alerts');
const { Store } = require('../src/main/store');

function tmpStore() { return new Store(fs.mkdtempSync(path.join(os.tmpdir(), 'jh-alerts-'))); }
const PROXY = 'https://proxy.test';

test('each symbol is read from the right price source', () => {
  assert.deepStrictEqual(A.priceSource('NVDA'), { kind: 'quote', id: 'NVDA' });
  assert.deepStrictEqual(A.priceSource('brk-b'), { kind: 'quote', id: 'BRK.B' });
  assert.deepStrictEqual(A.priceSource('NASDAQ:AAPL'), { kind: 'quote', id: 'AAPL' });
  assert.deepStrictEqual(A.priceSource('SPX'), { kind: 'yahoo', id: '^GSPC' });
  assert.deepStrictEqual(A.priceSource('US10Y'), { kind: 'yahoo', id: '^TNX' });
  assert.deepStrictEqual(A.priceSource('GOLD'), { kind: 'yahoo', id: 'GC=F' });
  assert.deepStrictEqual(A.priceSource('BTCUSDT'), { kind: 'yahoo', id: 'BTC-USD' });
  assert.deepStrictEqual(A.priceSource('^VIX'), { kind: 'yahoo', id: '^VIX' });
  assert.deepStrictEqual(A.priceSource('ES=F'), { kind: 'yahoo', id: 'ES=F' });
  assert.strictEqual(A.priceSource('FRED:DGS10'), null);
  assert.strictEqual(A.priceSource(''), null);
  assert.strictEqual(A.priceSource('<script>'), null);
});

test('an alert without a direction takes it from the first price, then fires once the level is reached', () => {
  const a = A.makeAlert({ sym: 'nvda', price: '150' }, 1000);
  assert.strictEqual(a.sym, 'NVDA');
  assert.strictEqual(a.dir, null);
  let r = A.evaluate(a, 140, 2000);
  assert.strictEqual(r.hit, false);
  assert.strictEqual(r.alert.dir, 'above');
  r = A.evaluate(r.alert, 149.99, 3000);
  assert.strictEqual(r.hit, false);
  r = A.evaluate(r.alert, 151.2, 4000);
  assert.strictEqual(r.hit, true);
  assert.strictEqual(r.alert.fired, true);
  assert.strictEqual(r.alert.firedPx, 151.2);
  assert.strictEqual(A.describe(r.alert), 'NVDA rose above 150.00');
  assert.strictEqual(A.evaluate(r.alert, 160, 5000).hit, false, 'a hit alert never fires again');
});

test('a "falls below" alert fires even when the price jumps past the level between checks', () => {
  const a = A.makeAlert({ sym: 'SPY', price: 500, dir: 'below' }, 1);
  assert.strictEqual(A.describe(a), 'SPY falls below 500.00');
  assert.strictEqual(A.evaluate(a, 510, 2).hit, false);
  assert.strictEqual(A.evaluate(a, 480, 3).hit, true);
  assert.strictEqual(A.makeAlert({ sym: 'SPY', price: -1 }, 1), null);
  assert.strictEqual(A.makeAlert({ sym: '', price: 10 }, 1), null);
});

test('the chart\'s saved alerts come in, follow deletes on the chart, and keep a hit the chart showed', () => {
  const chart = [
    { id: 'x1', sym: 'AAPL', price: 200, created: 5, fired: false },
    { id: 'x2', sym: 'TSLA', price: 300, created: 6, fired: true },   // already hit on the chart: not brought in
    { id: 'bad', sym: '', price: 1 },
  ];
  let list = A.mergeChart([{ id: 'a1', sym: 'NVDA', price: 150, from: 'app', fired: false }], chart);
  assert.deepStrictEqual(list.map(a => a.id), ['a1', 'c-x1']);
  assert.strictEqual(list[1].from, 'chart');
  assert.strictEqual(A.mergeChart(list, null), list, 'no chart page open: nothing changes');
  list = A.mergeChart(list, [{ id: 'x1', sym: 'AAPL', price: 200, fired: true }]);
  assert.strictEqual(list[1].fired, true);
  assert.strictEqual(list[1].firedBy, 'chart');
  const unfired = A.mergeChart([{ id: 'c-x1', chartId: 'x1', sym: 'AAPL', price: 200, from: 'chart', fired: false }], []);
  assert.deepStrictEqual(unfired, [], 'deleted on the chart: gone here too');
});

test('one check asks the proxy once for the stocks and once per other symbol', () => {
  const p = A.plan([
    { sym: 'NVDA' }, { sym: 'AAPL' }, { sym: 'NVDA' }, { sym: 'SPX' }, { sym: 'BTCUSDT' }, { sym: 'FRED:DGS10' }, { sym: 'MSFT', fired: true },
  ]);
  assert.deepStrictEqual(p.quotes, ['NVDA', 'AAPL']);
  assert.deepStrictEqual(p.yahoo, ['^GSPC', 'BTC-USD']);
  assert.deepStrictEqual(p.unsupported, ['FRED:DGS10']);
  assert.deepStrictEqual(A.pricesFromQuotes({ tickers: { NVDA: { price: 142.5 }, AAPL: { price: 0 } } }), { NVDA: 142.5 });
  assert.strictEqual(A.priceFromBars({ bars: [{ close: 1 }, { close: 5900.25 }] }), 5900.25);
  assert.strictEqual(A.priceFromBars({ bars: [] }), null);
});

test('the checker reads prices, toasts a hit once, and marks it hit on the chart too', async () => {
  const store = tmpStore();
  const asked = [];
  const quotes = { NVDA: 140 };
  const fetchJson = async (url) => {
    asked.push(url);
    if (url.startsWith(PROXY + '/quotes')) return { tickers: Object.fromEntries(Object.entries(quotes).map(([k, v]) => [k, { price: v }])) };
    if (url.includes('symbol=%5EGSPC')) return { bars: [{ time: 1, close: 5800 }] };
    return null;
  };
  let chartSaved = [{ id: 'k9', sym: 'SPX', price: 6000, fired: false }];
  const toasts = [];
  let t = 1000;
  const pa = new A.PriceAlerts({
    store, fetchJson, proxy: PROXY, now: () => t,
    readChart: async () => chartSaved.map(x => ({ ...x })),
    writeChart: async (fn) => { chartSaved = fn(chartSaved); },
    notify: (n) => toasts.push(n),
  });
  pa.add({ sym: 'NVDA', price: 150 });
  await pa.check();
  let st = pa.state();
  assert.strictEqual(st.alerts.length, 2);
  const nv = st.alerts.find(a => a.sym === 'NVDA'), sp = st.alerts.find(a => a.sym === 'SPX');
  assert.strictEqual(nv.dir, 'above');
  assert.strictEqual(nv.px, 140);
  assert.ok(Math.abs(nv.away - 7.142857) < 0.001);
  assert.strictEqual(sp.from, 'chart');
  assert.strictEqual(sp.dir, 'above');
  assert.ok(asked.some(u => u === PROXY + '/quotes?tickers=NVDA'));
  assert.strictEqual(toasts.length, 0);

  quotes.NVDA = 152.4; t = 2000;
  await pa.check();
  assert.strictEqual(toasts.length, 1);
  assert.strictEqual(toasts[0].title, 'NVDA rose above 150.00');
  assert.match(toasts[0].body, /Now 152\.40/);
  assert.strictEqual(toasts[0].href, '/chart.html#s=NVDA');

  await pa.check();
  assert.strictEqual(toasts.length, 1, 'a hit toasts once');

  // the chart's alert is hit too, and written back to the chart as hit
  const gspc = fetchJson;
  pa.fetchJson = async (url) => (url.includes('symbol=%5EGSPC') ? { bars: [{ close: 6010 }] } : gspc(url));
  await pa.check();
  assert.strictEqual(toasts.length, 2);
  assert.strictEqual(toasts[1].title, 'SPX rose above 6,000.00');
  assert.strictEqual(chartSaved[0].fired, true);

  await pa.clearHit();
  assert.strictEqual(pa.list().length, 0);
  assert.deepStrictEqual(chartSaved, [], 'clearing hit alerts clears them on the chart too');
});

test('deleting a chart alert in the app deletes it on the chart', async () => {
  const store = tmpStore();
  let chartSaved = [{ id: 'q1', sym: 'AMD', price: 100, fired: false }, { id: 'q2', sym: 'INTC', price: 20, fired: false }];
  const pa = new A.PriceAlerts({ store, fetchJson: async () => null, proxy: PROXY, readChart: async () => chartSaved, writeChart: async (fn) => { chartSaved = fn(chartSaved); } });
  await pa.check();
  assert.strictEqual(pa.list().length, 2);
  await pa.remove('c-q1');
  assert.deepStrictEqual(chartSaved.map(c => c.id), ['q2']);
  assert.deepStrictEqual(pa.list().map(a => a.id), ['c-q2']);
});

test('a chart alert for the symbol an open chart is showing is left to that chart page', async () => {
  const store = tmpStore();
  let px = 90;
  const chartSaved = [{ id: 'm1', sym: 'META', price: 100, fired: false }];
  const toasts = [];
  const pa = new A.PriceAlerts({ store, proxy: PROXY, fetchJson: async () => ({ tickers: { META: { price: px } } }), readChart: async () => chartSaved, liveSymbols: () => ['META'], notify: (n) => toasts.push(n) });
  await pa.check();
  px = 105;
  await pa.check();
  assert.strictEqual(toasts.length, 0, 'the chart page toasts this one itself');
  assert.strictEqual(pa.state().alerts[0].px, 105);
  pa.liveSymbols = () => [];
  await pa.check();
  assert.strictEqual(toasts.length, 1, 'with no chart on META the app toasts it');
});

test('an alert added while a check is reading prices is kept', async () => {
  const store = tmpStore();
  let release;
  const gate = new Promise(r => { release = r; });
  const pa = new A.PriceAlerts({ store, proxy: PROXY, fetchJson: async () => { await gate; return { tickers: { AMD: { price: 120 } } }; } });
  store.set('priceAlerts', [A.makeAlert({ sym: 'AMD', price: 130 }, 1)]);
  const running = pa.check();
  store.set('priceAlerts', [...pa.list(), A.makeAlert({ sym: 'QCOM', price: 200 }, 2)]);
  release();
  await running;
  assert.deepStrictEqual(pa.list().map(a => a.sym), ['AMD', 'QCOM']);
  assert.strictEqual(pa.list()[0].dir, 'above');
});

test('when the live quote source answers with no prices, the free daily closes stand in and the alert still fires', async () => {
  const store = tmpStore();
  const asked = [], toasts = [];
  const fetchJson = async (url) => {
    asked.push(url);
    if (url.startsWith(PROXY + '/quotes')) return { tickers: {}, ts: 1 };   // Jan 1 2027: the provider's limit was spent
    if (url.includes('symbol=MSFT')) return { bars: [{ time: 1, close: 463 }, { time: 2, close: 466 }] };
    if (url.includes('symbol=BRK-B')) return { bars: [{ time: 1, close: 500 }] };
    return null;
  };
  const pa = new A.PriceAlerts({ store, fetchJson, proxy: PROXY, readChart: async () => [], writeChart: async () => {}, notify: (n) => toasts.push(n) });
  pa.add({ sym: 'MSFT', price: 1, dir: 'above' });
  pa.add({ sym: 'BRK.B', price: 9999, dir: 'above' });
  await pa.check();
  assert.ok(toasts.some(x => /^MSFT rose above 1\.00/.test(x.title)), JSON.stringify(toasts));
  assert.strictEqual(pa.state().alerts.find(a => a.sym === 'BRK.B').px, 500);
  assert.ok(asked.some(u => u.includes('symbol=BRK-B')));
});
