// Khalid 2026-12-16 15:12-15:18 UTC: chart-pro (second chart only) volume "as bloomberg have it", "accurate as bloomberg volume",
// "if you can add institutional volume that would be great". jh-chart-pro-vol.js: own volume panel, columns coloured by close vs the
// close before, SMAVG (15), Bloomberg number format, FINRA weekly dark-pool shares as institutional volume.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), vm = require('node:vm');
const src = fs.readFileSync('jh-chart-pro-vol.js', 'utf8');
function load() { const w = { location: { pathname: '/somewhere.html' } }; const c = { window: w, localStorage: { getItem() { return null; }, setItem() {} } }; vm.createContext(c); vm.runInContext(src, c); return w.jhProVol; }
const V0 = load();
const J = (x) => JSON.parse(JSON.stringify(x));   // vm arrays come from another realm
const V = new Proxy(V0, { get: (t, k) => typeof t[k] === 'function' ? (...a) => J(t[k](...a)) : t[k] });
const day = (i) => new Date(Date.UTC(2026, 10, 2) + i * 86400000).toISOString().slice(0, 10);   // Mon 2026-11-02 on

test('volume reads the Bloomberg way: three decimals in k, M and B', () => {
  assert.equal(V.fmtVol(52181234), '52.181M');
  assert.equal(V.fmtVol(1234567890), '1.235B');
  assert.equal(V.fmtVol(812500), '812.500k');
  assert.equal(V.fmtVol(950), '950');
  assert.equal(V.fmtVol(null), '—');
});
test('columns are coloured by the close against the close before, not by the bar\'s own open', () => {
  const bars = [{ time: day(0), open: 10, close: 11, volume: 5 }, { time: day(1), open: 9, close: 12, volume: 6 }, { time: day(2), open: 13, close: 11.5, volume: 7 }, { time: day(3), open: 11, close: 11.5, volume: 0 }];
  const c = V.columns(bars);
  assert.deepEqual(c.map(x => x.value), [5, 6, 7, 0]);
  assert.match(c[1].color, /57,255,20/);           // up from 11
  assert.match(c[2].color, /255,23,68/);           // down from 12
  assert.match(c[3].color, /160,166,178/);         // unchanged close: grey even though open 11 < close
  assert.match(c[0].color, /160,166,178/);         // first bar has no prior close
});
test('SMAVG (15) is the plain average of the last 15 volumes, starting at the 15th bar', () => {
  const bars = Array.from({ length: 20 }, (_, i) => ({ time: day(i), close: 1, volume: i + 1 }));
  const s = V.smavg(bars, 15);
  assert.equal(s.length, 6);
  assert.equal(s[0].time, day(14)); assert.equal(s[0].value, 8);        // 1..15
  assert.equal(s[5].value, 13);                                          // 6..20
  assert.equal(V.smavg([{ time: day(0), value: 4 }, { time: day(1), value: 6 }], 2)[0].value, 5, 'reads value when volume is absent');
});
test('dark-pool weeks sit on their Monday; weekly bars get FINRA\'s own shares, daily bars the week\'s percentage of their volume', () => {
  assert.equal(V.monday('2026-11-06'), '2026-11-02');
  assert.equal(V.monday('2026-11-08'), '2026-11-02');
  assert.equal(V.monday('2026-11-09'), '2026-11-09');
  const series = [['2026-11-02', 4000, 400000, 20, 1000, 1, 1, 9e6, 10.5, 30], ['2026-11-09', 9e9, 1, 1, 1, 1, 1, 1, 12, 40]];
  const weeks = [{ time: '2026-11-02', close: 1, volume: 50000 }, { time: '2026-11-09', close: 1, volume: 60000 }, { time: '2026-11-16', close: 1, volume: 70000 }];
  const w = V.darkParts(weeks, series, 'week');
  assert.equal(w.last, '2026-11-09');
  assert.deepEqual(w.points.map(p => [p.time, p.value]), [['2026-11-02', 4000], ['2026-11-09', 60000]], 'never taller than the column itself; a week FINRA has not published gets none');
  const days = [{ time: '2026-11-04', close: 1, volume: 1000 }, { time: '2026-11-06', close: 1, volume: 2000 }, { time: '2026-11-11', close: 1, volume: 500 }];
  const d = V.darkParts(days, series, 'day');
  assert.deepEqual(d.points.map(p => [p.time, Math.round(p.value * 100) / 100]), [['2026-11-04', 105], ['2026-11-06', 210], ['2026-11-11', 60]]);
  assert.equal(V.darkParts(days, series, 'month').points.length, 0, 'months are not estimated');
  assert.equal(V.darkParts(days, series, 'day').points[0].pct, 10.5);
});
test('only plain stock and fund tickers ask for a FINRA file', () => {
  assert.equal(V.darkSym('NASDAQ:NVDA'), 'NVDA');
  assert.equal(V.darkSym('BRK.B'), 'BRK.B');
  assert.equal(V.darkSym('spy'), 'SPY');
  assert.equal(V.darkSym('FRED:DGS10'), 'DGS10'.match(/^[A-Z]/) ? 'DGS10' : '');
  assert.equal(V.darkSym('ES1!'), '');
  assert.equal(V.darkSym('A B'), '');
});
test('chart-pro loads the panel, exposes its in-chart volume to it, and the main chart never loads it', () => {
  assert.ok(fs.readFileSync('jh-chart-pro-dock.js', 'utf8').includes('"jh-chart-pro-vol"'));
  const pro = fs.readFileSync('chart-pro.html', 'utf8');
  assert.ok(pro.includes('chart.__jhVolSeries = volSeries;'));
  assert.ok(!fs.readFileSync('chart.html', 'utf8').includes('jh-chart-pro-vol'));
  assert.ok(!fs.readFileSync('jh-chart-engine.js', 'utf8').includes('jh-chart-pro-vol'));
  assert.ok(src.includes('chart-pro\\.html$'), 'runs only on chart-pro');
  assert.ok(src.includes('jh-reskin-skip'));
});
test('consolidated volume is asked of Yahoo under its own spelling, for stocks, funds and coins only', () => {
  assert.equal(V.ySym('SPY'), 'SPY');
  assert.equal(V.ySym('NASDAQ:NVDA'), 'NVDA');
  assert.equal(V.ySym('BRK.B'), 'BRK-B');
  assert.equal(V.ySym('BTCUSD'), 'BTC-USD');
  assert.equal(V.ySym('BINANCE:BTCUSDT'), 'BTC-USD');
  assert.equal(V.ySym('COINBASE:SOLUSD'), 'SOL-USD');
  assert.equal(V.ySym('ETH-USD'), 'ETH-USD');
  assert.equal(V.ySym('FX:EURUSD'), '');
  assert.equal(V.ySym('CL1!'), '');
  assert.equal(V.ySym('FRED:DGS10'), '');
  assert.equal(V.ySym('TVC:DXY'), '');
});
test('the panel takes the consolidated figure for every bar it has, keeps its own elsewhere, and never mixes coin and dollar units', () => {
  // ops 8110: SPY 2026-10-08 drawn 38,993,555, consolidated 40,431,100; Bitcoin 2026-12-15 drawn 20,907 (coins) against $35.8B
  const ny = (d) => Date.parse(d + 'T13:30:00Z') / 1000;
  const stock = [{ time: '2026-10-07', close: 1, volume: 30103782 }, { time: '2026-10-08', close: 1, volume: 38993555 }, { time: '2026-10-09', close: 1, volume: 5 }];
  const c = V.consolidate(stock, [{ time: ny('2026-10-07'), value: 30989200 }, { time: ny('2026-10-08'), value: 40431100 }], 'day', false);
  assert.deepEqual(c.bars.map(b => b.volume), [30989200, 40431100, 5]);
  assert.equal(c.fixed, 2); assert.equal(c.own, 1);
  assert.equal(stock[1].volume, 38993555, 'the chart\'s own bars are not changed');
  const btc = Array.from({ length: 8 }, (_, i) => ({ time: day(i), close: 42000, volume: 3e10 }));
  btc.push({ time: day(8), close: 42000, volume: 20907 }, { time: day(9), close: 42000, volume: 11320 });
  const yrows = btc.slice(0, 9).map((b, i) => ({ time: Date.parse(b.time + 'T00:00:00Z') / 1000, value: i === 8 ? 35786480502 : 3e10 }));
  const k = V.consolidate(btc, yrows, 'day', true);
  assert.equal(k.bars[8].volume, 35786480502, 'a day Yahoo has gets its dollar figure');
  assert.equal(k.bars[9].volume, 0, 'a day it lacks, plainly in coins, is left without volume');
  assert.equal(k.dropped, 1);
  const wk = V.consolidate([{ time: '2026-11-16', close: 1, volume: 1384365207 }], [{ time: ny('2026-11-16'), value: 2046957100 }], 'week', false);
  assert.equal(wk.bars[0].volume, 2046957100, 'weeks match on their Monday');
});
