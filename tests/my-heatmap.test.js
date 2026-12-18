'use strict';
// Khalid, 2026-12-17: his own heat map — picks he chooses, price + 1W/1M/1Q/6M/1Y change, strongest first, S&P 500 pinned first, GO-sized tiles.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const H = require('../jh-my-heatmap.js');
const root = path.join(__dirname, '..');

function series(start, n, f) { // daily bars every calendar day from start
  const out = []; const t0 = Date.parse(start + 'T00:00:00Z');
  for (let i = 0; i < n; i++) out.push({ d: new Date(t0 + i * 864e5).toISOString().slice(0, 10), c: f(i) });
  return out;
}

test('period changes are measured against the close on or before the same day back', () => {
  const b = series('2025-12-01', 382, (i) => 100 + i); // last day 2026-12-17
  assert.equal(b[b.length - 1].d, '2026-12-17');
  const r = H.calc(b, null);
  assert.equal(r.price, 481);
  const at = (d) => b.find((x) => x.d === d).c;
  assert.ok(Math.abs(r.ch['1w'] - (481 / at('2026-12-10') - 1) * 100) < 1e-9);
  assert.ok(Math.abs(r.ch['1m'] - (481 / at('2026-11-17') - 1) * 100) < 1e-9);
  assert.ok(Math.abs(r.ch['1q'] - (481 / at('2026-09-17') - 1) * 100) < 1e-9);
  assert.ok(Math.abs(r.ch['6m'] - (481 / at('2026-06-17') - 1) * 100) < 1e-9);
  assert.ok(Math.abs(r.ch['1y'] - (481 / at('2025-12-17') - 1) * 100) < 1e-9);
  // month end: Mar 31 minus one month is Feb 28
  assert.equal(H.shift('2026-03-31', 1, 'm'), '2026-02-28');
  assert.equal(H.shift('2026-12-17', 7, 'd'), '2026-12-10');
});

test('a record too short for a period gives a blank, not a made-up number; live price counts only when current', () => {
  const b = series('2026-10-01', 78, () => 50);
  const r = H.calc(b, null);
  assert.equal(r.ch['6m'], null); assert.equal(r.ch['1y'], null);
  assert.equal(r.ch['1m'], 0);
  const lv = H.calc(b, { p: 55, d: b[b.length - 1].d });
  assert.equal(lv.price, 55); assert.ok(Math.abs(lv.ch['1w'] - 10) < 1e-9);
  const stale = H.calc(b, { p: 99, d: '2026-01-01' });
  assert.equal(stale.price, 50);
});

test('the S&P 500 is always first, then strongest by the chosen period, blanks last', () => {
  const items = [{ s: 'AAA' }, { s: 'BBB' }, { s: 'CCC' }, { s: 'DDD' }];
  const data = { AAA: { ch: { '1m': 2, '1y': 50 } }, BBB: { ch: { '1m': 9, '1y': -5 } }, CCC: { ch: { '1m': null } }, DDD: { ch: { '1m': -3, '1y': 10 } } };
  assert.deepEqual(H.order(items, data, '1m').map((x) => x.s), ['^GSPC', 'BBB', 'AAA', 'DDD', 'CCC']);
  assert.deepEqual(H.order(items, data, '1y').map((x) => x.s), ['^GSPC', 'AAA', 'DDD', 'BBB', 'CCC']);
  assert.deepEqual(H.order([{ s: 'ZZZ' }, H.PIN], {}, '1w')[0].s, '^GSPC');
});

test('lists: cleaning, no duplicates, the S&P 500 cannot be added twice, starter is real symbols', () => {
  assert.deepEqual(H.parseList('nvda, GLD  btc-usd; BTCUSD x:ethusd SPX ^GSPC NVDA').map((x) => x.s), ['NVDA', 'GLD', 'BTCUSD', 'ETHUSD']);
  const st = H.normState({ list: ['spy', 'SPY', { s: 'brk.b', n: 'Berkshire' }, '^GSPC'], sort: 'bogus' });
  assert.deepEqual(st.list.map((x) => x.s), ['SPY', 'BRK.B']);
  assert.equal(st.sort, '1m');
  const s0 = H.starter();
  assert.ok(s0.list.length >= 20);
  assert.ok(s0.list.some((x) => H.isCrypto(x)) && s0.list.some((x) => x.s === 'GLD'));
  H.PACKS.forEach((p) => assert.ok(p[1].length >= 8, p[0]));
});

test('each kind of asset reads from the right price source', () => {
  const u = (it) => H.sources(it).map((x) => decodeURIComponent(x.replace(/^.*(symbol|ticker)=/, '').split('&')[0]));
  assert.deepEqual(u({ s: '^GSPC' }), ['^GSPC']);
  assert.deepEqual(u({ s: 'BTCUSD' }), ['BTCUSD', 'BTC-USD']);
  assert.deepEqual(u({ s: 'NVDA' }), ['NVDA', 'NVDA']);
  assert.deepEqual(u({ s: 'BRK.B' }), ['BRK-B', 'BRK.B']);
  assert.deepEqual(u({ s: 'EURUSD', m: 'forex' }), ['EURUSD=X']);
  assert.deepEqual(u({ s: 'GC=F' }), ['GC=F']);
  assert.ok(H.liveable({ s: 'NVDA' }) && !H.liveable({ s: 'BTCUSD' }) && !H.liveable({ s: '^GSPC' }));
  H.sources({ s: 'NVDA' }).forEach((x) => assert.match(x, /^https:\/\/justhodl-data-proxy\.raafouis\.workers\.dev\//));
});

test('bars from any of the proxy formats; the newest record wins', () => {
  const a = H.toBars({ bars: [{ time: 1765929600, close: 10 }, { time: 1766016000, close: 11 }] });
  assert.deepEqual(a.map((x) => x.d), ['2025-12-17', '2025-12-18']);
  const y = H.toBars({ chart: { result: [{ timestamp: [1766016000, 1766102400], indicators: { quote: [{ close: [11, 12] }] } }] } });
  assert.equal(y.length, 2);
  assert.equal(H.better(a, y), y);
});

test('the page wires the module, GO and the app menu reach it, and the drawer syncs the list', () => {
  const html = fs.readFileSync(path.join(root, 'my-heatmap.html'), 'utf8');
  assert.match(html, /<script src="\/jh-my-heatmap\.js\?v=\w+"><\/script>/);
  assert.match(html, /id="mh"/);
  assert.match(html, /minmax\(150px,1fr\)/);
  assert.match(html, /data-jh-own-order/);
  const reg = JSON.parse(fs.readFileSync(path.join(root, 'desktop/registry.json'), 'utf8'));
  assert.equal(reg.sections.find((x) => x.id === 'heatmaps').items[0], 'page:/my-heatmap.html|My heat map: your picks, strongest first');
  assert.match(fs.readFileSync(path.join(root, 'jh-chart-bbgo.js'), 'utf8'), /id: "MYHM"[^\n]*href: "\/my-heatmap\.html"/);
  const dr = fs.readFileSync(path.join(root, 'jh-nav-drawer.js'), 'utf8');
  assert.match(dr, /myheat: "jh_myheat"/);
  assert.match(dr, /ext: getExtras\(\)/);
  assert.match(dr, /window\.__jhUserSync/);
});

/* 1.1.0: bigger starter, swap, net institutional flow (his Dec 17 ask) */
test('the old 24-pick starter upgrades to the 54-pick one; an edited list stays as it is', () => {
  assert.equal(H.STARTER.length, 54);
  assert.equal(new Set(H.STARTER).size, 54);
  const up = H.normState({ list: H.OLD_STARTER.slice().reverse(), sort: '1y' });
  assert.equal(up.list.length, 54); assert.equal(up.sort, '1y');
  const mine = H.normState({ list: H.OLD_STARTER.slice(0, 23).concat(['ZS']) });
  assert.equal(mine.list.length, 24); assert.equal(mine.list[23].s, 'ZS');
});
test('swap puts the new pick in the old one\'s place and never duplicates', () => {
  const l = [{ s: 'AAPL' }, { s: 'MSFT' }, { s: 'GLD' }];
  assert.deepEqual(H.swap(l, 'MSFT', 'NVDA').map(x => x.s), ['AAPL', 'NVDA', 'GLD']);
  assert.deepEqual(H.swap(l, 'MSFT', 'GLD').map(x => x.s), ['AAPL', 'GLD']);
  assert.deepEqual(H.swap(l, 'MSFT', '^GSPC').map(x => x.s), ['AAPL', 'MSFT', 'GLD']);
  assert.deepEqual(H.swap(l, 'MSFT', { s: 'btc/usd', n: 'Bitcoin' }).map(x => x.s), ['AAPL', 'BTCUSD', 'GLD']);
});
test('flow plan: index -> its funds, coins -> spot funds, BRK.B -> BRK-B documents', () => {
  assert.deepEqual(H.flowPlan({ s: '^GSPC' }).funds, ['SPY', 'IVV', 'VOO', 'SPYM']);
  assert.equal(H.flowPlan({ s: 'BTCUSD' }).funds[0], 'IBIT');
  assert.equal(H.flowPlan({ s: 'ADAUSD' }).funds.length, 0);
  assert.equal(H.flowPlan({ s: 'NVDA' }).kind, 'fund-or-stock');
  assert.equal(H.flowPlan({ s: 'EURUSD=X' }).kind, 'none');
  assert.equal(H.docName('brk.b'), 'BRK-B');
});
test('fund windows: engine fields first, else the daily series when long enough', () => {
  const ser = []; for (let i = 0; i < 130; i++) ser.push(['d' + i, i < 125 ? 0 : 100, 1, 1, 'issuer']);
  const w = H.fundWins({ aum: 1e6, w5: -500, w20: null, w60: null, series: ser });
  assert.equal(w['1w'].v, -500); assert.equal(w['1m'].v, 500); assert.equal(w['1q'].v, 500); assert.equal(w['6m'].v, 500); assert.equal(w['1y'], null);
  const w2 = H.fundWins({ aum: 1e6, w5: 1, w20: 2, w60: 3, w126: 4, w252: 5, series: [] });
  assert.deepEqual(['1w', '1m', '1q', '6m', '1y'].map(k => w2[k].v), [1, 2, 3, 4, 5]);
});
test('several funds as one: a period counts only when 60% of assets have it', () => {
  const s = H.sumWins([{ aum: 80, w5: 10, w20: 20, w60: 30, w126: null, w252: null, series: [] }, { aum: 20, w5: 5, w20: null, series: [] }, { aum: 50, current: false, w5: 999 }]);
  assert.equal(s['1w'].v, 15); assert.equal(s['1w'].base, 100); assert.equal(s['1m'].v, 20); assert.equal(s['6m'], null); assert.equal(s.n, 2);
});
test('stock windows: ETF pass-through for 1W, 1M, 6M, 1Y; 13F like-for-like managers for 1Q', () => {
  const sdoc = { etf_value_usd: 1e9, flows_usd: [1, 2e6, -3e6, 4e6, 5e6, -6e6] };
  const idoc = { period: '2026-09-30', summary: { net_sh: -8480918, shares_before: 9685815330, price: 333.02, split: null } };
  const w = H.stockWins(sdoc, idoc, 272);
  assert.equal(w['1w'].v, 2e6); assert.equal(w['1m'].v, -3e6); assert.equal(w['6m'].v, 5e6); assert.equal(w['1y'].v, -6e6);
  assert.equal(Math.round(w['1q'].v / 1e6), -2307); assert.equal(w['1q'].src, '13f'); assert.equal(w['1q'].q, '2026-09-30');
  assert.equal(H.stockWins(sdoc, { summary: { net_sh: 5, shares_before: 9, split: '10:1' } }, 10)['1q'].src, 'etf');
  const old = H.stockWins({ etf_value_usd: 1e9, columns: ['fund', 'name', 'issuer', 'shares', 'weight_pct', 'value_usd', 'fund_flow_5d_usd', 'fund_aum_usd'], funds: [['VOO', '', '', 0, 7.7, 0, 1e9, 0], ['IVV', '', '', 0, 8, 0, -5e8, 0]] }, null, 10);
  assert.equal(Math.round(old['1w'].v), 37000000); assert.equal(old['1m'], null); assert.equal(old['1q'], null);
});
test('adding / dumping / steady and money format', () => {
  assert.equal(H.flowState({ v: 1e6, base: 1e9 }), 'adding');
  assert.equal(H.flowState({ v: -1e6, base: 1e8 }), 'dumping');
  assert.equal(H.flowState({ v: 1e5, base: 1e9 }), 'steady');
  assert.equal(H.flowState({ v: -5e5, base: 1e9, src: '13f' }), 'steady');
  assert.equal(H.flowState(null), null);
  assert.equal(H.usd(-2.8e9), '−$2.8B'); assert.equal(H.usd(13.3e9), '+$13B'); assert.equal(H.usd(4.2e6), '+$4.2M'); assert.equal(H.usd(null), '—');
});
test('page: no title line, pen and swap box, flows legend, script address', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'my-heatmap.html'), 'utf8');
  assert.ok(!/<h1>/.test(html));
  for (const id of ['mh-swap', 'mh-sq', 'mh-ssug', 'mh-swap-rm', 'mh-status']) assert.ok(html.includes('id="' + id + '"'), id);
  assert.ok(/Institutions: <b class="adding">/.test(html));
  const js = fs.readFileSync(path.join(__dirname, '..', 'jh-my-heatmap.js'), 'utf8');
  assert.ok(js.includes('data-pen=') && js.includes('data/institutions/t/') && js.includes('data/etf-universe/f/') && js.includes('data/etf-universe/s/'));
});

// ---- 1.2.0 (his Dec 17 21:55 UTC ask): drag to move and keep the order, sort by performance or money flow, Treasury yields ----
test('sort modes: performance, money flow (net dollars in the period), and his own order with the S&P 500 where he put it', () => {
  const items = [{ s: 'AAA' }, { s: 'BBB' }, { s: 'CCC' }, { s: 'US10Y' }];
  const data = { AAA: { ch: { '1m': 2 } }, BBB: { ch: { '1m': 9 } }, CCC: { ch: { '1m': -1 } }, US10Y: { y: 1, ch: { '1m': 40 }, pc: { '1m': 10 } } };
  const flows = { AAA: { w: { '1m': { v: 5e9 } } }, BBB: { w: { '1m': { v: -2e9 } } }, US10Y: { w: { '1m': null } } };
  // a yield sorts by its own % change (10%), not its basis points (40)
  assert.deepEqual(H.order(items, data, '1m').map((x) => x.s), ['^GSPC', 'US10Y', 'BBB', 'AAA', 'CCC']);
  assert.deepEqual(H.order(items, data, '1m', { by: 'perf' }).map((x) => x.s), ['^GSPC', 'US10Y', 'BBB', 'AAA', 'CCC']);
  assert.deepEqual(H.order(items, data, '1m', { by: 'flow', flows }).map((x) => x.s), ['^GSPC', 'AAA', 'BBB', 'CCC', 'US10Y']);
  assert.deepEqual(H.order(items, data, '1m', { by: 'mine', pinAt: 2 }).map((x) => x.s), ['AAA', 'BBB', '^GSPC', 'CCC', 'US10Y']);
  assert.deepEqual(H.order(items, data, '1m', { by: 'mine' })[0].s, '^GSPC');
  assert.deepEqual(H.order(items, data, '1m', { by: 'mine', pinAt: 99 }).map((x) => x.s).pop(), '^GSPC');
});

test('a drag saves the order shown and the S&P 500 spot; picks not shown keep their place at the end', () => {
  const list = [{ s: 'AAA', n: 'A' }, { s: 'BBB' }, { s: 'CCC' }, { s: 'DDD' }];
  const r = H.applyOrder(list, ['CCC', '^GSPC', 'AAA', 'BBB']);
  assert.deepEqual(r.list.map((x) => x.s), ['CCC', 'AAA', 'BBB', 'DDD']);
  assert.equal(r.pinAt, 1);
  assert.equal(r.list[1].n, 'A');
  assert.equal(H.applyOrder(list, ['^GSPC', 'DDD']).pinAt, 0);
  const st = H.normState({ list: ['AAA', 'BBB', 'CCC'], by: 'mine', pinAt: 2, sort: '1y' });
  assert.equal(st.by, 'mine'); assert.equal(st.pinAt, 2);
  const old = H.normState({ list: ['AAA'], sort: '1m' });
  assert.equal(old.by, 'perf'); assert.equal(old.pinAt, 0);
  assert.equal(H.normState({ list: ['AAA'], by: 'bogus', pinAt: 50 }).pinAt, 1);
  assert.equal(H.normState({ list: ['AAA'], by: 'bogus' }).by, 'perf');
});

test('Treasury yields: names, FRED + CBOE sources, chart link, maturity-matched funds for money flow', () => {
  assert.equal(H.cleanSym('^TNX'), 'US10Y'); assert.equal(H.cleanSym('dgs2'), 'US2Y'); assert.equal(H.cleanSym('US02Y'), 'US2Y'); assert.equal(H.cleanSym('30y'), 'US30Y');
  assert.deepEqual(H.parseList('US10Y, ^TNX, DGS10, us3m').map((x) => x.s), ['US10Y', 'US3M']);
  const src = H.sources({ s: 'US10Y' });
  assert.ok(src[0].includes('/fred?series=DGS10&obs=') && src[1].includes('symbol=%5ETNX'));
  assert.equal(H.sources({ s: 'US3M' }).length, 1); assert.ok(H.sources({ s: 'US3M' })[0].includes('series=DGS3MO'));
  assert.equal(H.liveable({ s: 'US10Y' }), false); assert.equal(H.isCrypto({ s: 'US10Y' }), false);
  assert.equal(H.chartHref({ s: 'US10Y' }), '/chart.html#s=US10Y&tf=1d');
  assert.equal(H.chartHref({ s: 'US2Y' }), '/chart.html#s=US02Y&tf=1d');
  assert.equal(H.chartHref({ s: 'US3M' }), '/chart.html#s=DGS3MO&tf=1d');
  assert.deepEqual(H.flowPlan({ s: 'US10Y' }), { kind: 'tsy', funds: ['IEF', 'UTEN'] });
  assert.equal(H.flowPlan({ s: 'US30Y' }).funds[0], 'TLT');
  assert.equal(H.flowPlan({ s: 'US1M' }).funds[0], 'SGOV');
  const pack = H.PACKS.find((p) => p[0] === 'Treasury yields');
  assert.ok(pack && pack[1].includes('US10Y') && pack[1].includes('US2Y') && pack[1].length === 11);
  assert.deepEqual(H.tsySuggest('10 year').map((x) => x.s).slice(0, 3), ['US10Y', 'US7Y', 'US20Y']);
  assert.equal(H.tsySuggest('treasury').length, 11);
  assert.equal(H.tsySuggest('TNX')[0].s, 'US10Y');
  assert.deepEqual(H.tsySuggest('NVDA'), []);
});

test('a yield: level in %, changes in basis points, % change of the yield for sorting; CBOE x10 quotes scaled', () => {
  const b = series('2025-12-01', 382, (i) => 4 + i / 1000); // last 2026-12-17 = 4.381
  const r = H.calcYield(b);
  assert.ok(Math.abs(r.price - 4.381) < 1e-9);
  assert.ok(Math.abs(r.ch['1w'] - 0.7) < 1e-6); // 7 days x 0.001 = 0.007 pts = 0.7bp
  assert.ok(Math.abs(r.day - 0.1) < 1e-6);
  assert.ok(Math.abs(r.pc['1w'] - (4.381 / 4.374 - 1) * 100) < 1e-9);
  assert.equal(r.y, 1);
  assert.equal(H.calcYield(series('2026-11-01', 47, () => 4)).ch['1y'], null);
  assert.deepEqual(H.fixYield([{ d: '2026-12-17', c: 41.5 }]), [{ d: '2026-12-17', c: 4.15 }]);
  assert.deepEqual(H.fixYield([{ d: '2026-12-17', c: 4.15 }]), [{ d: '2026-12-17', c: 4.15 }]);
});

test('page: sort-by chips, drag code, Treasury note, script address 20261218c', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'my-heatmap.html'), 'utf8');
  assert.ok(html.includes('id="mh-by"') && html.includes('id="mh-sort"'));
  assert.ok(/\/jh-my-heatmap\.js\?v=20261218c/.test(html));
  assert.ok(/Drag a tile to move it/.test(html) && /basis points/.test(html));
  const js = fs.readFileSync(path.join(__dirname, '..', 'jh-my-heatmap.js'), 'utf8');
  assert.ok(js.includes("addEventListener('touchmove'") && js.includes('passive: false') && js.includes('applyOrder(S.shared || S.list'));
  assert.equal(H.version, '1.3.2');
  assert.deepEqual(H.BY.map((b) => b[0]), ['mine', 'perf', 'flow']);
});

test('page: a pick added from search or a group gets its money flow without a reload', () => {
  const src = fs.readFileSync(path.join(__dirname, '..', 'jh-my-heatmap.js'), 'utf8');
  const add = src.slice(src.indexOf('function add(list)'), src.indexOf('function remove('));
  assert.ok(/loadFlow\(it\)/.test(add));
});

// Khalid, 2026-12-17 23:54 UTC: "dxy , ice boa semiworst and other metrics dont pull up i should be able to add there every single metric in my system data"
test('1.3.0: standard names and series ids keep their meaning', () => {
  assert.strictEqual(H.version, '1.3.2');
  assert.strictEqual(H.cleanSym('dxy'), 'DX-Y.NYB');
  assert.strictEqual(H.cleanSym('TVC:DXY'), 'DX-Y.NYB');
  assert.strictEqual(H.cleanSym('fred:bamlh0a0hym2sytw'), 'fred:BAMLH0A0HYM2SYTW');
  assert.strictEqual(H.cleanSym('FRED:DGS10'), 'US10Y');
  assert.strictEqual(H.cleanSym('lib:dol/ar539.AK.iur'), 'lib:dol/ar539.AK.iur');
  assert.strictEqual(H.cleanSym('ES1!'), 'ES=F');
  assert.strictEqual(H.cleanSym('eur/usd'), 'EURUSD=X');
  assert.strictEqual(H.cleanSym('GOLD'), 'GOLD'); // Barrick's ticker, not an alias
  assert.strictEqual(H.cleanSym('nasdaq:aapl'), 'AAPL');
  assert.strictEqual(H.seriesId('notaprefix:X'), null);
  assert.deepStrictEqual(H.parseList('DXY, fred:BAMLH0A0HYM2SYTW lib:risk/C_VIX').map(x => x.s), ['DX-Y.NYB', 'fred:BAMLH0A0HYM2SYTW', 'lib:risk/C_VIX']);
  assert.ok(H.isLevel('000001.SS') && H.isLevel('^VIX') && H.isLevel('CL=F') && H.isLevel('fred:UNRATE') && !H.isLevel('AAPL'));
  assert.strictEqual(H.labelOf('fred:BAMLH0A0HYM2SYTW'), 'HY YTW');
  assert.strictEqual(H.labelOf('DX-Y.NYB'), 'DXY');
});
test('1.3.0: series read /series (and /fred for FRED ids); toBars reads obs rows and keeps zero and negatives for levels', () => {
  const s = H.sources({ s: 'fred:BAMLH0A0HYM2SYTW' });
  assert.ok(/\/fred\?series=BAMLH0A0HYM2SYTW/.test(s[0]) && /\/series\?id=fred%3ABAMLH0A0HYM2SYTW/.test(s[1]));
  assert.deepStrictEqual(H.sources({ s: 'lib:dtcc/cds.X' }), ['https://justhodl-data-proxy.raafouis.workers.dev/series?id=lib%3Adtcc%2Fcds.X']);
  const j = { obs: [['2026-12-14', -5], ['2026-12-15', 0], ['2026-12-16', 3.5], ['2026-12-17', null]] };
  assert.strictEqual(H.toBars(j, true).length, 3);
  assert.strictEqual(H.toBars(j).length, 1); // a price can't be zero or below
});
test('1.3.0: level units: a spread in bp, unemployment in points, a basis-point series as is, a zero-crossing series as a difference', () => {
  const bars = series('2025-11-01', 410, i => 3 + i * 0.001);
  assert.strictEqual(H.levelUnit(bars, { u: '%', n: 'ICE BofA US High Yield Index Option-Adjusted Spread' }), 'bp');
  assert.strictEqual(H.levelUnit(bars, { u: '%', n: 'Unemployment Rate' }), 'pts');
  assert.strictEqual(H.levelUnit(bars, { u: 'Basis points', n: 'Ford 5-year CDS spread' }), 'bpraw');
  assert.strictEqual(H.levelUnit(series('2025-11-01', 50, i => i - 10), { n: 'netflow' }), 'abs');
  assert.strictEqual(H.levelUnit(bars, null), 'pct');
  const r = H.calcLevel(bars, { u: '%', n: 'High Yield Option-Adjusted Spread' });
  assert.strictEqual(r.u, 'bp'); assert.strictEqual(r.y, 1);
  assert.ok(Math.abs(r.ch['1w'] - 0.7) < 1e-6); // 7 days x 0.001% = 0.7bp
  assert.ok(r.sp['1w'] > 0 && r.pc['1w'] != null);
});
test('1.3.0: a monthly series leaves 1W blank; DXY reads in % with its own colour span', () => {
  const m = []; for (let k = 0; k < 15; k++) m.push({ d: H.shift('2026-11-01', 14 - k, 'm'), c: 4 + k * 0.01 });
  const r = H.calcLevel(m, { u: '%', n: 'Unemployment Rate' });
  assert.strictEqual(r.ch['1w'], null); assert.ok(r.ch['1m'] != null && r.ch['1y'] != null);
  const dx = series('2025-11-01', 410, i => 100 * Math.exp(0.004 * Math.sin(i)));
  const d = H.calcLevel(dx, null);
  assert.strictEqual(d.u, 'pct'); assert.ok(d.sp['1w'] < 8); // tighter than a stock's 8% span
});
test('1.3.0: DXY, ICE BofA credit and futures take money flow from the funds that track them', () => {
  assert.deepStrictEqual(H.flowPlan({ s: 'DXY' }), { kind: 'proxy', funds: ['UUP', 'USDU'] });
  assert.strictEqual(H.flowPlan({ s: 'fred:BAMLH0A0HYM2SYTW' }).kind, 'proxy');
  assert.strictEqual(H.flowPlan({ s: 'fred:UNRATE' }).kind, 'none');
  assert.strictEqual(H.flowPlan({ s: 'AAPL' }).kind, 'fund-or-stock');
});
test('1.3.0: the add box offers standard names and every library series (datasets left out)', () => {
  assert.strictEqual(H.aliasRows('dxy')[0].s, 'DX-Y.NYB');
  assert.ok(H.aliasRows('hy').some(r => r.s === 'fred:BAMLH0A0HYM2SYTW'));
  assert.strictEqual(H.libRow({ id: 'fred:BAMLH0A0HYM2SYTW', name: 'ICE BofA US High Yield Index Semi-Annual Yield to Worst', cat: 'b', src: 'FRED' }).m, 'series');
  assert.strictEqual(H.libRow({ id: 'BTC-USD', cat: 'c' }).s, 'BTCUSD');
  assert.strictEqual(H.libRow({ id: 'x', cat: 'd' }), null);
  const html = fs.readFileSync(path.join(root, 'my-heatmap.html'), 'utf8');
  assert.ok(html.indexOf('/jh-search-lib.js') > 0 && html.indexOf('/jh-search-lib.js') < html.indexOf('/jh-my-heatmap.js'));
  const src = fs.readFileSync(path.join(root, 'jh-my-heatmap.js'), 'utf8');
  assert.ok(/JHSearchLib/.test(src) && /function allSuggest/.test(src));
  assert.ok(H.PACKS.some(p => /ICE BofA/.test(p[0]) && p[1].indexOf('fred:BAMLH0A0HYM2SYTW') >= 0));
  assert.ok(H.PACKS.some(p => p[1].indexOf('DX-Y.NYB') >= 0));
});

test('1.3.1: Treasury rows only for Treasury searches; every group symbol has a name', () => {
  const H = require('../jh-my-heatmap.js');
  assert.equal(H.tsySuggest('unemployment rate').length, 0);
  assert.equal(H.tsySuggest('high yield yield to worst').length, 0);
  assert.ok(H.tsySuggest('treasury').length >= 8);
  assert.ok(H.tsySuggest('yields').length >= 8);
  assert.equal(H.tsySuggest('10 year')[0].s, 'US10Y');
  const src = require('fs').readFileSync(require('path').join(__dirname, '..', 'jh-my-heatmap.js'), 'utf8');
  ['EURUSD=X', 'CNY=X', '^VIX9D', '^SKEW', 'ZC=F', '^BVSP', '000001.SS'].forEach(s => assert.ok(src.includes("['" + s + "', '"), s));
  assert.ok(/fk === 'none'\) fl = '<s class="fl na"><\/s>/.test(src));
});

test('1.3.2: standard names (jh-std-names) feed the add box with ids this map can price', () => {
  const H = require('../jh-my-heatmap.js');
  global.window = global; require('../jh-std-names-data.js'); require('../jh-std-names.js');
  const N = global.JHStdNames;
  const pick = q => H.stdPick(N.find(q, 1)[0]);
  assert.equal(pick('dxy'), 'DX-Y.NYB');
  assert.equal(pick('ice boa semiworst'), 'fred:BAMLH0A0HYM2SYTW');
  assert.equal(pick('hy ytw'), 'fred:BAMLH0A0HYM2SYTW');
  assert.equal(pick('us10y'), 'US10Y');
  assert.equal(pick('es1!'), 'ES=F');
  assert.equal(pick('vix'), '^VIX');
  assert.equal(pick('unemployment rate'), 'fred:UNRATE');
  const html = require('fs').readFileSync(require('path').join(__dirname, '..', 'my-heatmap.html'), 'utf8');
  assert.ok(html.indexOf('/jh-std-names.js') > 0 && html.indexOf('/jh-std-names.js') < html.indexOf('/jh-my-heatmap.js'));
});
