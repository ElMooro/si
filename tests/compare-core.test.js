// The arithmetic of compare-graphs.html, on made-up figures small enough to check by hand (Khalid, 2027-01-01: "Comparing two or 3 graphs is
// extremely important to me").
const test = require('node:test'), assert = require('node:assert'), C = require('../jh-compare-core.js');
const D = C.dayOf, near = (a, b, e) => assert.ok(Math.abs(a - b) < (e || 1e-9), a + ' is not ' + b);
const days = (from, n, step, f) => Array.from({ length: n }, (_, i) => [D(from) + i * step, f(i)]);
const months = (from, n, f) => Array.from({ length: n }, (_, i) => [C.addMonths(D(from), i), f(i)]);
const L = (p, unit) => ({ p, unit, freq: C.freqOf(p) });

test('days: dates, years, months and seconds all land on the right day, and a month is added without spilling over', () => {
  assert.strictEqual(D('1970-01-02'), 1); assert.strictEqual(D(86400 * 3), 3); assert.strictEqual(D(86400000 * 20000), 20000); assert.strictEqual(C.iso(D('2024-02')), '2024-02-01'); assert.strictEqual(C.iso(D('2024')), '2024-12-31'); assert.strictEqual(D('no date'), null);
  assert.strictEqual(C.iso(C.addMonths(D('2024-01-31'), 1)), '2024-02-29'); assert.strictEqual(C.iso(C.addMonths(D('2024-02-29'), -12)), '2023-02-28');
});
test('closes: a day without a figure is left out, the newest of two for a day stands, and a weekend bar abroad is its Friday', () => {
  const p = C.parseBars({ bars: [{ time: D('2026-01-05') * 86400, close: 10 }, { time: D('2026-01-06') * 86400, close: null }, { time: D('2026-01-05') * 86400, close: 11 }] });
  assert.deepStrictEqual(p, [[D('2026-01-05'), 11]]);
  assert.deepStrictEqual(C.parseBars({ bars: [{ date: '2026-01-10', close: 7 }, { date: '2026-01-12', close: 8 }] }, true).map((x) => C.iso(x[0])), ['2026-01-09', '2026-01-12']);
  assert.deepStrictEqual(C.parseObs({ obs: [['2026-01-01', '1.5'], ['2026-02-01', null], ['2026-03-01', 0]] }).map((x) => x[1]), [1.5, 0]);
  assert.deepStrictEqual(C.parseGap({ d0: 10, gap: [0, 2, 5], v: [1, null, 3] }), [[10, 1], [17, 3]]);
});
test('how often a line reports is read from its dates', () => {
  assert.strictEqual(C.freqOf(days('2026-01-01', 50, 1, () => 1)), 'D'); assert.strictEqual(C.freqOf(days('2026-01-01', 50, 7, () => 1)), 'W'); assert.strictEqual(C.freqOf(months('2020-01-01', 50, () => 1)), 'M');
});
const Q = ['2024-03-31', '2024-06-30', '2024-09-30', '2024-12-31', '2025-03-31'], filed = ['2024-05-01', '2024-08-01', '2024-11-01', '2025-02-10', '2025-05-01'];
const co = { quarters: Q.map((end) => ({ end })), years: [{ end: '2024-12-31' }], items: {
  revenue: { q: [10, 20, 30, 40, 50].map((v, i) => [v, filed[i]]), y: [[100, '2025-02-10']] }, net_income: { q: [1, 2, 3, 4, -20].map((v, i) => [v, filed[i]]), y: [[10, '2025-02-10']] },
  operating_cash_flow: { q: [5, 5, 5, 5, 5].map((v, i) => [v, filed[i]]) }, capex: { q: [[1, filed[0]], null, [2, filed[2]], [3, filed[3]], [4, filed[4]]] },
  eps_diluted: { q: [1, 1, 1, 1, 1].map((v, i) => [v, filed[i]]), qa: [0.5, 0.5, 0.5, 0.5, -3] }, shares_diluted: { q: [7, 7, 7, 7, 8].map((v, i) => [v, filed[i]]) } } };
test('a company: quarters, twelve months, years, margins and free cash flow are what its filings add up to', () => {
  assert.deepStrictEqual(C.company(co, 'revenue', 'q').map((x) => x[1]), [10, 20, 30, 40, 50]);
  assert.deepStrictEqual(C.company(co, 'revenue', 't').map((x) => [C.iso(x[0]), x[1]]), [['2024-12-31', 100], ['2025-03-31', 140]]);
  assert.deepStrictEqual(C.company(co, 'revenue', 'y').map((x) => x[1]), [100]);
  near(C.company(co, 'net_margin', 't')[0][1], 10); near(C.company(co, 'net_margin', 'q')[4][1], -40);
  assert.deepStrictEqual(C.company(co, 'fcf', 'q').map((x) => x[1]), [4, 3, 2, 1], 'no figure for a quarter with no capital spending on file');
  assert.deepStrictEqual(C.company(co, 'nothing', 'q'), []);
});
test('price to earnings uses the last twelve months only from the day they were filed, on today\'s shares, and a loss has none', () => {
  const price = [['2025-02-09', 20], ['2025-02-10', 20], ['2025-04-30', 30], ['2025-05-01', 30]].map((x) => [D(x[0]), x[1]]);
  assert.deepStrictEqual(C.company(co, 'pe', 't', price).map((x) => [C.iso(x[0]), x[1]]), [['2025-02-10', 10], ['2025-04-30', 15]]);
  assert.deepStrictEqual(C.company(co, 'ps', 't', price).map((x) => +x[1].toFixed(4)), [1.4, 2.1, +(30 * 8 / 140).toFixed(4)]);
  assert.deepStrictEqual(C.company(co, 'mcap', 't', price).map((x) => x[1]), [140, 140, 210, 240]); assert.deepStrictEqual(C.company(co, 'pe', 't', null), []);
});
test('change on a year: percent for an amount, points for a percentage or a line that goes under zero', () => {
  const m = months('2020-01-01', 25, (i) => 100 * Math.pow(1.1, i / 12)), y = C.yearChange(m, '%', 'M');
  assert.strictEqual(y.length, 13); y.forEach((x) => near(x[1], 10, 1e-6)); assert.strictEqual(C.iso(y[0][0]), '2021-01-01');
  assert.strictEqual(C.yearKind(m, '$'), '%'); assert.strictEqual(C.yearKind(m, 'Percent'), 'pts'); assert.strictEqual(C.yearKind([[1, -1]], '$'), 'pts');
  assert.strictEqual(C.show(L(months('2020-01-01', 20, (i) => i / 10), '%'), 'yy').unit, 'yypts'); near(C.show(L(months('2020-01-01', 20, (i) => i / 10), '%'), 'yy').p[0][1], 1.2);
  const gap = m.filter((x, i) => i !== 2); assert.ok(!C.yearChange(gap, '%', 'M').some((x) => x[0] === m[14][0]), 'no year-ago figure, no change');
});
test('percent from the start, falls, averages, RSI and how unusual', () => {
  const p = [[1, 50], [2, 100], [3, 75]]; assert.deepStrictEqual(C.show(L(p, '$'), 'pc', 1, 3).p.map((x) => x[1]), [0, 100, 50]); assert.strictEqual(C.show(L([[1, -1], [2, 3]], '$'), 'pc', 1, 2).as, 'v', 'a line under zero keeps its value');
  assert.strictEqual(C.show(L([[1, 0.1], [2, 3]], '%'), 'pc', 1, 2).as, 'v', 'a yield is a percentage already');
  assert.deepStrictEqual(C.fall(p).map((x) => x[1]), [0, 0, -25]); assert.deepStrictEqual(C.average(p, 2), [[2, 75], [3, 87.5]]);
  assert.strictEqual(C.rsi(days('2026-01-01', 30, 1, (i) => 10 + i)).pop()[1], 100); near(C.rsi(days('2026-01-01', 201, 1, (i) => 10 + i % 2)).pop()[1], 50, 4);
  const u = C.unusual(months('2010-01-01', 61, (i) => (i === 60 ? 4 : i % 2 ? 1 : -1))); assert.ok(u[u.length - 1][1] > 3.2 && u[u.length - 1][1] < 4, 'four times the usual swing'); assert.ok(u[0][0] - D('2010-01-01') >= 730);
});
test('two lines: moving alike is 1, the opposite is -1, and the one that leads by three months is found', () => {
  let s = 7; const rnd = () => { s = (s * 16807) % 2147483647; return s / 2147483647 - 0.5; }, e = Array.from({ length: 203 }, rnd);
  let a = 100, b = 100, c = 100, f = 100; const A = [], B = [], X = [], F = [];
  for (let i = 3; i < 203; i++) { const d = C.addMonths(D('2005-01-31'), i); a *= Math.exp(e[i] / 10); b *= Math.exp(e[i] / 5); c *= Math.exp(-e[i] / 10); f *= Math.exp(e[i - 3] / 10); A.push([d, a]); B.push([d, b]); X.push([d, c]); F.push([d, f]); }
  near(C.together(L(A), L(B)).r, 1, 1e-6); near(C.together(L(A), L(X)).r, -1, 1e-6); assert.strictEqual(C.together(L(A), L(B)).by, 'M');
  const ll = C.leadLag(L(A), L(F)); assert.strictEqual(ll.best[0], 3); assert.ok(ll.clear); near(ll.best[1], 1, 1e-6);
  const no = Array.from({ length: 200 }, (_, i) => [A[i][0], 100 + 10 * rnd()]); assert.ok(!C.leadLag(L(A), L(no)).clear || Math.abs(C.leadLag(L(A), L(no)).best[1]) > C.leadLag(L(A), L(no)).bar);
  near(C.rolling(L(A), L(B)).p.pop()[1], 1, 1e-6); assert.strictEqual(C.rolling(L(A), L(B)).n, 36); assert.strictEqual(C.together(L(A.slice(0, 5)), L(B)).r, null, 'too few to say');
});
test('one over the other is read on the days of the slower one, as the faster one stood that day', () => {
  const day = L(days('2026-01-01', 90, 1, (i) => 100 + i)), mon = L([['2026-01-15', 2], ['2026-02-15', 4], ['2026-03-15', 5]].map((x) => [D(x[0]), x[1]]));
  assert.deepStrictEqual(C.against(day, { ...mon, freq: 'M' }, '/').map((x) => x[1]), [57, 36.25, 34.6]); assert.deepStrictEqual(C.against({ ...mon, freq: 'M' }, day, '-').map((x) => x[1]), [-112, -141, -168]);
  assert.strictEqual(C.at([[10, 1]], 30, 12), null, 'a figure too old does not stand'); assert.deepStrictEqual(C.at([[10, 1]], 20, 12), [10, 1]);
});
test('the figures of a stretch', () => {
  const f = C.figures(L(days('2021-01-01', 1462, 1, (i) => 100 * Math.pow(1.2, i / 365.25)), '$'), D('2021-01-01'), D('2025-01-01'));
  near(f.change, 107.36, 0.05); near(f.yearly, 20, 0.01); near(f.year, 20, 0.1); assert.strictEqual(f.rank, 100); assert.strictEqual(C.figures(L([], '$'), 0, 1), null);
});
test('numbers read like numbers, scales have round steps, dates do not crowd', () => {
  assert.strictEqual(C.fmt(4.79e11, '$'), '$479B'); assert.strictEqual(C.fmt(-3.2e9, '$'), '−$3.2B'); assert.strictEqual(C.fmt(6650000, 'Millions of U.S. Dollars'), '$6.65T'); assert.strictEqual(C.fmt(4.125, 'Percent'), '4.13%');
  assert.strictEqual(C.fmt(37.6, 'x'), '37.6×'); assert.strictEqual(C.fmt(12.34, 'pc'), '+12.3%'); assert.strictEqual(C.fmt(null, '$'), '–'); assert.strictEqual(C.fmt(7266.1, ''), '7,266');
  assert.deepStrictEqual(C.ticks(-20, 110, 6), [0, 25, 50, 75, 100]); assert.deepStrictEqual(C.ticks(10, 1000, 6, true), [10, 30, 100, 300, 1000]);
  const t = C.dateTicks(D('2016-12-31'), D('2026-12-31'), 9); assert.ok(t.length >= 4 && t.length <= 10); assert.ok(t.every((x) => /^\d{4}$/.test(x[1])));
});
test('a comparison is kept whole in its address', () => {
  const st = { mode: 'time', layout: 'stack', scale: 'own', range: '20y', from: '', to: '', log: true, lined: false, rec: false, g: [{ id: 'px:^GSPC', sh: 6, inv: true }, { id: 'sr:FRED:WALCL', as: 'yy', c: 3 }, { id: 'co:AAPL:revenue:q', off: true }], k: [] };
  const back = C.decode(C.encode(st)); for (const k of Object.keys(st)) assert.deepStrictEqual(back[k], st[k], k);
  const up = C.decode('#up=1&g=px:%5EGSPC~s:2022-10-12&g=px:%5EGSPC~s:2009-03-09'); assert.ok(up.lined); assert.deepStrictEqual(up.g, [{ id: 'px:^GSPC', s: '2022-10-12' }, { id: 'px:^GSPC', s: '2009-03-09' }]);
  const k = C.decode('m=curve&k=US&k=US~2007-07-02&k=<b>'); assert.strictEqual(k.mode, 'curve'); assert.deepStrictEqual(k.k, [{ cc: 'US', d: '' }, { cc: 'US', d: '2007-07-02' }]);
  assert.strictEqual(C.decode('a=soon&l=sideways&m=x').from, ''); assert.strictEqual(C.decode('l=sideways').layout, 'one');
});
