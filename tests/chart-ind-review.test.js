'use strict';
// Khalid, 2027-01-01 17:00 UTC: "review all the indicators and see if you can improve any . If any need added also add".
// The formulas of jh-chart-engine.js that were wrong, held against hand-made examples; the five new windows; the track records.
const test = require('node:test'), assert = require('node:assert'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const R = path.join(__dirname, '..'), read = f => fs.readFileSync(path.join(R, f), 'utf8'), sha = t => crypto.createHash('sha256').update(t).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs'), E = require('../scripts/indicator_record/engine_math.js')(path.join(R, 'jh-chart-engine.js'));
const MORE = require('../jh-chart-more.js'), REC = require('../jh-chart-ind-record.js');
const near = (a, b, e = 1e-9) => assert.ok(Math.abs(a - b) <= e * Math.max(1, Math.abs(b)), a + ' is not ' + b);
const last = a => a[a.length - 1].value;
// 300 working days that swing and trend, always the same
const D = []; { let c = 100, s = 7; const rnd = () => (s = (s * 16807) % 2147483647) / 2147483647; for (let i = 0, t = Date.UTC(2024, 0, 2) / 1000; D.length < 300; i++, t += 86400) { const w = new Date(t * 1000).getUTCDay(); if (w === 0 || w === 6) continue; const o = c * (1 + (rnd() - 0.5) * 0.01); c = o * (1 + (rnd() - 0.48) * 0.03); D.push({ time: t, open: o, high: Math.max(o, c) * (1 + rnd() * 0.01), low: Math.min(o, c) * (1 - rnd() * 0.01), close: c, volume: 1e6 * (1 + rnd()) }); } }
const TR = D.map((b, i) => i ? Math.max(b.high - b.low, Math.abs(b.high - D[i - 1].close), Math.abs(b.low - D[i - 1].close)) : b.high - b.low);

test('ATR is Wilder\'s: a mean of 14 true ranges, then one fourteenth of each new one', () => {
  let a = TR.slice(1, 15).reduce((x, y) => x + y) / 14; for (let i = 15; i < D.length; i++) a += (TR[i] - a) / 14;
  near(last(E.atr(D, 14)), a);
});
test('Ultimate Oscillator has a reading on every bar after 28, not only the last few', () => {
  const u = E.uo(D), bp = D.map((b, i) => i ? b.close - Math.min(b.low, D[i - 1].close) : 0), f = (i, n) => { let x = 0, y = 0; for (let j = i - n + 1; j <= i; j++) { x += bp[j]; y += TR[j]; } return x / y; };
  assert.ok(u.length >= 270 && u.every(p => p.value > 0 && p.value < 100));
  for (const i of [40, 150, 299]) near(u.find(p => p.time === D[i].time).value, 100 * (4 * f(i, 7) + 2 * f(i, 14) + f(i, 28)) / 7);
});
test('Aroon counts 25 bars back and the newest high of a tie', () => {
  const a = E.aroonFull(D, 25), i = 299; let h = i - 25, l = i - 25; for (let j = i - 25; j <= i; j++) { if (D[j].high >= D[h].high) h = j; if (D[j].low <= D[l].low) l = j; }
  near(last(a.up), 100 * (25 - (i - h)) / 25); near(last(a.dn), 100 * (25 - (i - l)) / 25);
});
test('ADX stays between 0 and 100 everywhere it is shown', () => { const m = E.dmi(D, 14); assert.ok(m.length > 200 && m.every(p => p.adx >= 0 && p.adx <= 100)); E.adx(D, 14).forEach(p => assert.ok((p.adx != null ? p.adx : p.value) <= 100)); });
test('the week\'s RSI and averages know nothing of the days to come', () => {
  for (const cut of [200, 233, 251]) { const part = D.slice(0, cut + 1), t = D[cut].time, at = a => (a.find(p => p.time === t) || {}).value; near(at(E.htfRsi(D, 14)), at(E.htfRsi(part, 14))); const x = E.htfSma(D), y = E.htfSma(part); near(at(x.s10), at(y.s10)); }
});
test('the cloud stands 25 bars ahead with real dates', () => {
  const k = E.ichimoku(D), end = k.spanA[k.spanA.length - 1].time; assert.ok(end > D[299].time); assert.ok(k.spanA.every(p => ![0, 6].includes(new Date(p.time * 1000).getUTCDay())));
  const i = 200, mid = (j, n) => { const w = D.slice(j - n + 1, j + 1); return (Math.max(...w.map(b => b.high)) + Math.min(...w.map(b => b.low))) / 2; };
  near(k.spanA.find(p => p.time === D[i + 25].time).value, (mid(i, 9) + mid(i, 26)) / 2);
});
test('volatility counts the bars this chart has in a year', () => {
  const r = D.slice(-20).map((b, i) => Math.log(b.close / D[279 + i].close)), m = r.reduce((a, b) => a + b) / 20, v = Math.sqrt(r.reduce((a, b) => a + (b - m) ** 2, 0) / 19);
  const got = last(E.histVol(D, 20)); assert.ok(Math.abs(got / (100 * v * Math.sqrt(252)) - 1) < 0.03, got);
  const wk = D.filter((b, i) => i % 5 === 0); assert.ok(last(E.histVol(wk, 20)) < 1.2 * 100 * v * Math.sqrt(52) * 2.3);
});
test('the five new windows: known values and no look ahead', () => {
  const M = MORE.math, c = D.map(b => b.close); near(M.stretch(D, 200)[299], 100 * (c[299] / (c.slice(100).reduce((a, b) => a + b) / 200) - 1));
  for (const k of ['stretch', 'smi', 'dorsey', 'yz', 'cta']) { const f = M[k], all = f(D), cut = f(D.slice(0, 281)); if (all[280] === all[280]) near(all[280], cut[280], 1e-8); }
  assert.ok(M.smi(D).slice(40).every(v => v >= -100 && v <= 100) && M.dorsey(D).slice(60).every(v => v >= 0 && v <= 100) && M.yz(D)[299] > 5);
  const flat = D.map(b => ({ ...b, open: 10, high: 10, low: 10, close: 10 })); near(M.yz(flat)[299], 0);
  MORE.ids.forEach(id => { assert.match(MORE.tipText(id), /1996-2010.*since 2011/s); assert.match(read('jh-chart-engine.js'), new RegExp('\\{id:"' + id + '",[^}]+k:"more"')); });
  assert.ok(!/setMarkers/.test(read('jh-chart-more.js').replace(/\/\*[\s\S]*?\*\//g, '')), 'nothing is drawn over a line');
});
test('stopped on-chain windows take the same measure from free data', () => {
  const days = [...Array(400)].map((_, i) => new Date(Date.UTC(2025, 0, 1) + i * 864e5).toISOString().slice(0, 10)), s = f => days.map((d, i) => [d, f(i)]);
  const bank = { m: { FlowInExNtv: s(i => 10 + i), FlowOutExNtv: s(i => 5), CapMVRVCur: s(() => 2), PriceUSD: s(i => 100 + i), IssTotUSD: s(() => 7), SplyExNtv: s(() => 3), SplyCur: s(() => 12) } };
  const v = k => { const r = MORE.onchainFrom(k, bank); return r && r.pts[r.pts.length - 1].value; };
  near(v('btc_exchange_netflow'), 404); near(v('btc_nupl'), 0.5); near(v('btc_realized_price'), 249.5); near(v('btc_puell'), 1); near(v('eth_exchange_supply_ratio'), 0.25);
  assert.equal(MORE.onchainFrom('btc_miner_reserve', bank), null); assert.equal(MORE.onchainFrom('eth_hashrate', bank), null); assert.equal(MORE.onchainFrom('btc_tx_count', bank), null);
});
test('every classic study carries its record and none claims an edge it does not have', () => {
  const ids = Object.keys(REC.record); assert.ok(ids.length >= 80); const eng = read('jh-chart-engine.js');
  ids.forEach(id => { assert.match(eng, new RegExp('\\{id:"' + id + '",'), id); assert.match(REC.text(id), /Any day: \+1\.6% and \+3\.0%/); assert.ok(['none', 'falls', 'edge'].includes(REC.verdict(id))); });
  assert.deepEqual(ids.filter(id => REC.verdict(id) === 'edge'), []); assert.equal(REC.verdict('stoch'), 'falls'); assert.equal(REC.verdict('rsi'), 'none');
  assert.equal(REC.text('xrgm'), ''); assert.ok(!/[–—]/.test(ids.map(REC.text).join('') + JSON.stringify(REC.help)), 'plain words, no dashes');
  assert.match(read('jh-fred-ui.js'), /jh-chart-ind-record\.js/);
});
test('a stopped on-chain window goes on from the free twin that equals it, and says from whom', () => {
  const day = i => new Date(Date.UTC(2026, 0, 1 + i)).toISOString().slice(0, 10), line = f => Array.from({ length: 60 }, (x, i) => [day(i), f(i)]);
  const r = MORE.onchainFrom('btc_sopr_ratio', { m: { 'bitview/lth_sopr_24h': line(i => 2 + i), 'bitview/sth_sopr_24h': line(() => 2) } });
  assert.equal(r.pts.length, 60); near(last(r.pts), 30.5); assert.equal(r.from, 'Bitview'); assert.equal(MORE.onchainFrom('btc_nvt', { m: { 'bitview/nvt': line(i => i) } }).from, 'Bitview');
  for (const k of ['btc_sopr', 'btc_nvt', 'btc_difficulty', 'btc_velocity', 'btc_blockreward', 'btc_tokens_transferred', 'btc_ssr', 'stablecoin_supply_total']) assert.ok(MORE.libKeys.includes(k), k);
});

test('a window of big numbers keeps a narrow axis, and a daily measure stands on the bars of the chart', () => {
  const src = read('jh-chart-engine.js'), cut = n => { const a = src.indexOf('  function ' + n + '('), b = src.indexOf('\n  }', a); return src.slice(a, src.slice(a, a + 400).split('\n')[0].trim().endsWith('}') ? src.indexOf('\n', a) : b + 4); };
  const short = new Function(cut('shortNumber') + '; return shortNumber;')(), on = new Function(cut('onBars') + '; return onBars;')();
  assert.deepEqual([1698954390000, -5600000000, 41949000, 1234, 12.345, 0, 128].map(short), ['1.70T', '-5.60B', '41.95M', '1.23K', '12.35', '0', '128']);
  const d0 = Date.UTC(2026, 0, 5) / 1000, bars = [0, 1, 2, 3, 4, 7, 8].map(i => ({ time: d0 + i * 86400 + 52200 })), pts = Array.from({ length: 400 }, (x, i) => ({ time: d0 + (i - 390) * 86400, value: i }));
  assert.deepEqual(on(pts, bars).map(p => p.value), [390, 391, 392, 393, 394, 397, 398], 'the reading of the same day, never a later one'); assert.ok(on(pts, bars).every(p => bars.some(b => b.time === p.time)));
  assert.equal(on(pts.slice(0, 380), bars).length, 0, 'an old reading is not carried on for weeks');
});

test('the ledger takes the review off first', () => {
  const L = require('./fixtures/chart-ind-review/pairs.json')['jh-chart-engine.js'], eng = read('jh-chart-engine.js');
  assert.equal(sha(ledger.peelClipScale(eng, 'jh-chart-engine.js')), L.after);   // newer layers peel first
  assert.equal(sha(ledger.peelIndReview(eng, 'jh-chart-engine.js')), L.before);
});

test('the chart and the indicator screener, written apart from each other, give the same numbers', () => {
  const E = require('../scripts/indicator_record/engine_math.js')(path.join(__dirname, '..', 'jh-chart-engine.js')), C = require('../jh-ind-calc.js');
  let s = 7, p = 100; const rnd = () => (s = (s * 16807) % 2147483647) / 2147483647, d = [];
  for (let i = 0; i < 700; i++) { const o = p * (1 + (rnd() - .5) * .01), c = o * (1 + (rnd() - .49) * .04); d.push({ time: 1e9 + i * 86400, open: o, high: Math.max(o, c) * (1 + rnd() * .01), low: Math.min(o, c) * (1 - rnd() * .01), close: c, volume: 1e6 + Math.round(rnd() * 1e6) }); p = c; }
  const B = { n: d.length, o: d.map(x => x.open), h: d.map(x => x.high), l: d.map(x => x.low), c: d.map(x => x.close), v: d.map(x => x.volume) };
  const same = (name, mine, theirs) => { const m = new Map(mine.map(q => [q.time, q.value])); let n = 0; for (let i = 300; i < d.length; i++) { const a = m.get(d[i].time), b = theirs[i]; assert.ok(Math.abs(a - b) <= 1e-9 * (1 + Math.abs(b)), `${name} bar ${i}: ${a} against ${b}`); n++; } assert.equal(n, 400); };
  const R = (id, q) => C.BY[id].f(B, q, B.c)[0];
  same('RSI', E.rsi(d, 14), R('rsi', [14])); same('CCI', E.cci(d, 20), R('cci', [20])); same('Williams %R', E.willr(d, 14), R('wr', [14])); same('MFI', E.mfi(d, 14), R('mfi', [14])); same('CMF', E.cmf(d, 20), R('cmf', [20]));
  same('ATR', E.atr(d, 14).map((q, i, a) => ({ time: q.time, value: 100 * q.value / d.find(x => x.time === q.time).close })), R('atr', [14])); same('Supertrend', E.supertrend(d, 10, 3), R('super', [10, 3]));
});
