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
// Khalid 2026-12-16 17:05 UTC: "Give me ideas of different volume we can use for my 2nd chart ... so i can view the wyckoff tape".
test('relative volume divides each bar by the median of the bars before it', () => {
  const bars = Array.from({ length: 14 }, (_, i) => ({ time: day(i), close: 1, volume: i < 12 ? 100 : i === 12 ? 300 : 40 }));
  const r = V.relVol(bars, 50);
  assert.equal(r[0].time, day(10), 'starts once 10 bars are behind it');
  assert.equal(r.find((x) => x.time === day(12)).value, 3, 'a climax bar reads 3x');
  assert.equal(r.find((x) => x.time === day(13)).value, 0.4, 'a dry-up bar reads 0.4x');
});
test('estimated buy share follows the normal curve of the move against its own spread, and says it is an estimate', () => {
  assert.ok(Math.abs(V.phi(0) - 0.5) < 1e-6 && Math.abs(V.phi(1.96) - 0.975) < 1e-3 && Math.abs(V.phi(-1) - 0.1587) < 1e-3);
  let px = 100;
  const bars = Array.from({ length: 40 }, (_, i) => { px *= i % 2 ? 1.01 : 0.99; return { time: day(i), close: px, volume: 1000 }; });
  bars.push({ time: day(40), close: px * 1.05, volume: 1000 }, { time: day(41), close: px, volume: 1000 });
  const e = V.bvc(bars, 50);
  const up = e.find((x) => x.time === day(40)), dn = e.find((x) => x.time === day(41));
  assert.ok(up.buy > 990 && up.est, 'a big up close is almost all buying');
  assert.ok(dn.buy < 10, 'a big down close is almost all selling');
  for (const x of e) assert.ok(x.buy >= 0 && x.buy <= x.vol);
});
test('coins take the exchange-marked buy dollars, summed into weeks; delta and its running total add up', () => {
  const rows = [['2026-11-02', 1, 100, 60], ['2026-11-03', 1, 200, 80], ['2026-11-09', 1, 50, 30]];
  const days = V.exactBS([{ time: '2026-11-02', close: 1 }, { time: '2026-11-03', close: 1 }, { time: '2026-11-04', close: 1 }], rows, 'day');
  assert.deepEqual(days.map((x) => [x.time, x.vol, x.buy, x.est]), [['2026-11-02', 100, 60, false], ['2026-11-03', 200, 80, false]]);
  const weeks = V.exactBS([{ time: '2026-11-02', close: 1 }, { time: '2026-11-09', close: 1 }], rows, 'week');
  assert.deepEqual(weeks.map((x) => [x.vol, x.buy]), [[300, 140], [50, 30]]);
  const d = V.deltas(weeks);
  assert.deepEqual(d.map((x) => [x.delta, x.cvd]), [[-20, -20], [10, -10]]);
});
test('the four modes are offered and the main chart still never loads the panel', () => {
  assert.deepEqual(J(V.modes), ['vol', 'rvol', 'bs', 'delta']);
  assert.ok(src.includes('jh-pro-vmode'));
  assert.ok(src.includes('est. from price moves') && src.includes('Binance taker, exact'));
  assert.ok(src.includes('/data/crypto-pressure/c/'));
});

test('switching volume modes keeps the main chart on the same dates', () => {
  assert.match(src, /function keepRange\(S\)/);
  assert.match(src, /var restore = S\.pc && S\.chart \? keepRange\(S\) : null;/);
  assert.match(src, /if \(restore\) restore\(\);\n    if \(S\.repaint\) S\.repaint\(\);\n  \}/);
  assert.match(src, /Date\.now\(\) < \(S\.holdUntil \|\| 0\)\) return;/);
});

test('the panel keeps every bar date in each mode, so a later-starting buy/sell split cannot shift bars onto other dates', () => {
  assert.match(src, /S\.as\.setData\(S\.bars\.map\(function \(b\) \{ return \{ time: b\.time \}; \}\)\);/);
  assert.match(src, /S\.as\.setData\(S\.bars\.map\(function \(b\) \{ return \{ time: b\.time, value: 1 \}; \}\)\);/);
  assert.match(src, /dates: dts\(S\.chart\), panelDates: dts\(S\.pc\)/);
});

test('the panel chart has its own box so the site Value / % chg switch stays hidden on volume', () => {
  assert.match(src, /var pc = LC\.createChart\(cv, \{/);
  assert.match(src, /\.jhv-pane \.jhcm\{display:none!important\}/);
});

// Khalid 2026-12-16 20:33 UTC: "Transform the volume on chart 2 or chart pro how professional do their volume" -- volume at price
// (POC, value area), anchored VWAP, climax / dry-up emphasis and the up/down volume ratio
test('volume at price: each bar spread over its high-low range, POC is the fullest row, value area holds 70%', () => {
  const bars = [
    { time: day(0), open: 10, high: 12, low: 10, close: 12, volume: 100 },   // up bar, rows 10-12
    { time: day(1), open: 12, high: 12, low: 11, close: 11, volume: 300 },   // down bar, rows 11-12
    { time: day(2), open: 11, high: 14, low: 11, close: 13, volume: 30 },    // up bar, rows 11-14
  ];
  const P = V.profile(bars, 4);   // rows of 1.00 from 10 to 14
  assert.equal(P.rows.length, 4);
  const tot = P.rows.reduce((a, r) => a + r.v, 0);
  assert.ok(Math.abs(tot - 430) < 1e-9, 'every share lands in a row');
  assert.equal(P.poc, 1, 'row 11-12 takes 50 + 300 + 10');
  assert.ok(Math.abs(P.rows[1].dn - 300) < 1e-9 && Math.abs(P.rows[1].up - 60) < 1e-9, 'up and down bars kept apart');
  assert.equal(P.pocPrice, 11.5);
  assert.ok(P.share >= 0.7, 'value area holds at least 70%');
  assert.equal(P.val, 11); assert.equal(P.vah, 12);   // the POC row alone holds 360 of 430 (84%)
  assert.equal(V.profile([{ time: day(0), close: 5, volume: 0 }], 10), null, 'no volume, no profile');
});
test('anchored VWAP: typical price weighted by volume from the anchor bar on, with its volume-weighted spread', () => {
  const bars = [
    { time: day(0), high: 99, low: 99, close: 99, volume: 1000 },   // before the anchor: left out
    { time: day(1), high: 11, low: 9, close: 10, volume: 100 },      // typical 10
    { time: day(2), high: 22, low: 18, close: 20, volume: 300 },     // typical 20
  ];
  const a = V.avwap(bars, 1);
  assert.equal(a.length, 2);
  assert.equal(a[0].value, 10); assert.equal(a[0].sd, 0);
  assert.equal(a[1].value, 17.5);                                    // (10*100 + 20*300) / 400
  assert.ok(Math.abs(a[1].sd - Math.sqrt(18.75)) < 1e-9);           // E[x^2]=325 - 17.5^2
  assert.equal(a[1].i, 2);
});
test('up/down volume ratio over n bars: volume on up closes over volume on down closes', () => {
  const cl = [10, 11, 10, 12, 12, 13], vol = [5, 40, 20, 10, 99, 30];
  const bars = cl.map((c, i) => ({ time: day(i), close: c, volume: vol[i] }));
  const u = V.udRatio(bars, 4);
  // window of bars 2..5: down 20, up 10, flat 99, up 30 -> 40 / 20
  assert.equal(u[u.length - 1].value, 2);
  assert.equal(u[0].time, day(3));   // bars 0..3: up 40 + 10 over down 20
  assert.equal(u[0].value, 2.5);
});
test('Vol mode tape: climax bars full strength, dry-ups faint, the rest in between, colours kept', () => {
  const cols = [{ time: day(0), value: 9, color: 'rgba(57,255,20,0.78)' }, { time: day(1), value: 1, color: 'rgba(255,23,68,0.78)' }, { time: day(2), value: 5, color: 'rgba(57,255,20,0.78)' }];
  const e = V.emphasis(cols, [{ time: day(0), value: 2.4 }, { time: day(1), value: 0.3 }, { time: day(2), value: 1.1 }]);
  assert.deepEqual(e.map(x => x.tier), ['c', 'd', 'n']);
  assert.equal(e[0].color, 'rgba(57,255,20,1)'); assert.equal(e[1].color, 'rgba(255,23,68,0.3)'); assert.equal(e[2].color, 'rgba(57,255,20,0.62)');
});
test('volume profile and VWAP are painted over the price pane, never added to the price chart (its dates and scale stay put)', () => {
  assert.doesNotMatch(src, /S\.chart\.add|H\.chart\.add/);
  assert.match(src, /className = "jhv-ov"/);
  assert.match(src, /pointer-events:none/);
  assert.match(src, /store\("jh-pro-vp"/); assert.match(src, /store\("jh-pro-vwap"/);
  assert.match(src, /subscribeClick/);
  assert.match(src, /api\.setOverlay/);
});
