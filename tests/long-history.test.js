// jh-long-history.js: the long view since 1996 with the change from a year earlier, checked on real month values that
// the site's own routes served on 2026-12-12 (ops 7620).
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path');
const L = require('../jh-long-history.js');
const fx = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/long-history/routes-20261212.json'), 'utf8'));
const S = fx.series;

test('every measure the kit charts answered on the live routes, and every page names known themes', () => {
  const ids = new Set(Object.values(L.SERIES).map(s => s.id));
  for (const id of ids) assert.ok(fx.answered[id], id + ' did not answer on the routes');
  for (const [page, themes] of Object.entries(L.PAGES)) {
    assert.ok(fs.existsSync(path.join(__dirname, '..', page)), page + ' is not a page in the site');
    for (const t of themes) assert.ok(L.THEMES[t], page + ' names unknown theme ' + t);
  }
  for (const [t, keys] of Object.entries(L.THEMES)) for (const k of keys) assert.ok(L.SERIES[k], t + ' names unknown series ' + k);
});

test('the S&P 500 leads the long view on every engine page, and no page gets more than 14 cards', () => {
  for (const page of Object.keys(L.PAGES)) {
    const specs = L.specsFor(page);
    assert.ok(specs.length >= 2 && specs.length <= 14, page);
    assert.equal(specs[0].id, 'YF:^GSPC', page);
    assert.equal(new Set(specs.map(s => s.id)).size, specs.length, page + ' repeats a measure');
  }
  assert.deepEqual(L.specsFor('chart.html'), []);
});

test('every favourite page gets the long view, apart from index and tool pages', () => {
  const fav = JSON.parse(fs.readFileSync(path.join(__dirname, '../aws/ops/reports/latest/ops_7542_favorites_engine_audit.json'), 'utf8'));
  const skip = new Set(['directory.html', 'engines.html', 'chart-pro.html', 'tradingview.html', 'llm-cost.html', 'grid-queue.html']);
  const missing = Object.keys(fav.pages).map(p => p.replace(/^\//, '')).filter(p => !skip.has(p) && !L.PAGES[p]);
  assert.deepEqual(missing, []);
});

test('daily figures average into months; month-end closes keep the last figure', () => {
  const daily = [['2026-01-02', 1], ['2026-01-30', 3], ['2026-02-02', 10], ['2026-02-27', 'x'], ['bad', 5]];
  assert.deepEqual(L.monthly(daily, false), [['2026-01', 2], ['2026-02', 10]]);
  assert.deepEqual(L.monthly(daily, true), [['2026-01', 3], ['2026-02', 10]]);
});

test('quarterly GDP is carried across months, so a year change lines up month by month', () => {
  const rows = L.fillGaps(S['FRED:GDPC1']);
  for (let i = 1; i < rows.length; i++) assert.ok(rows[i][0] > rows[i - 1][0]);
  const yc = L.yearChange(rows, 'pct');
  const q2009 = yc.find(r => r[0] === '2009-06')[1];
  assert.ok(q2009 < -3 && q2009 > -5, 'GDP fell about 4% from mid 2008 to mid 2009, got ' + q2009);
});

test('industrial production: the year change is negative through 2009 and 2020, and turns are marked', () => {
  const p = L.prepare(L.SERIES.indpro, S['FRED:INDPRO']);
  const at = m => p.yc.find(r => r[0] === m)[1];
  assert.ok(at('2009-06') < -10);
  assert.ok(at('2020-04') < -15);
  assert.ok(at('2021-04') > 10);
  const downs = p.marks.filter(m => m.dir === 'down').map(m => m.m.slice(0, 4));
  assert.ok(downs.includes('2008') || downs.includes('2007'), 'a downturn mark before the 2008-09 recession');
  assert.ok(p.marks.every((m, i) => i === 0 || m.dir !== p.marks[i - 1].dir), 'turn marks alternate up and down');
});

test('unemployment counts in points and reads a rise as bad news', () => {
  const p = L.prepare(L.SERIES.unrate, S['FRED:UNRATE']);
  const apr = p.yc.find(r => r[0] === '2020-04')[1];
  assert.ok(apr > 10 && apr < 12, 'April 2020 was about 11 points above April 2019, got ' + apr);
  assert.match(L.changeText(L.SERIES.unrate, apr), /^\+\d+\.\d\d pts$/);
});

test('a one-month blip across zero is not a turn', () => {
  const yc = [['a', 1], ['b', 1], ['c', -1], ['d', 1], ['e', 1], ['f', -1], ['g', -2], ['h', -3]];
  assert.deepEqual(L.turns(yc).map(m => m.m + m.dir), ['fdown']);
});

test('the reading says where the year change stands, which way it has moved and when it last crossed zero', () => {
  const p = L.prepare(L.SERIES.spx, S['YF:^GSPC']);
  const s = L.sentence(p);
  assert.match(s, /^Year change [+−]\d/);
  assert.match(s, /(rising|falling)/);
  assert.match(s, /last crossed (above|below) zero in [A-Z][a-z]{2} \d{4}/);
  assert.ok(p.read.level > 1000);
});

test('levels read in plain units', () => {
  assert.equal(L.levelText(L.SERIES.payems, 159000), '159.0M');
  assert.equal(L.levelText(L.SERIES.retail, 730000), '$730.0B');
  assert.equal(L.levelText(L.SERIES.gdp, 24000), '$24.0T');
  assert.equal(L.levelText(L.SERIES.dgs10, 4.123), '4.12%');
  assert.equal(L.levelText(L.SERIES.t10y2y, -0.5), '−0.50 pts');
  assert.ok(!/pts/.test(L.levelText(L.SERIES.spx, 7066.17)), 'an index level reads as a number, not in points of a rate');
  assert.equal(L.levelText(L.SERIES.sahm, 0.43), '0.43 pts');
  assert.equal(L.changeText(L.SERIES.indpro, -4.04), '−4.0%');
});

test('the chart draws from 1996 with recession bands, a log scale for the S&P 500 and a filled band for the curve', () => {
  const rec = L.monthly(S['FRED:USREC']);
  for (const [key, id] of [['spx', 'YF:^GSPC'], ['t10y2y', 'FRED:T10Y2Y'], ['hy', 'FRED:BAMLH0A0HYM2'], ['btc', 'YF:BTC-USD']]) {
    const p = L.prepare(L.SERIES[key], S[id]);
    for (const view of ['both', 'yc', 'lvl']) {
      const svg = L.svg(p, { width: 640, view, from: '1996-01', rec: L.recBands(rec, p.rows) });
      assert.doesNotMatch(svg, /NaN|undefined|Infinity/, key + ' ' + view);
      assert.match(svg, /^<svg /);
    }
    const both = L.svg(p, { width: 640, view: 'both', from: '1996-01', rec: L.recBands(rec, p.rows) });
    if (key === 'spx') { assert.match(both, /log scale/); assert.match(both, />1996</); assert.ok((both.match(/fill="rgba\(138,131,111/g) || []).length >= 3, 'three recessions since 1996'); }
    if (key === 't10y2y') assert.ok((both.match(/<polygon points="[\d.]+,[\d.]+ [\d.]/g) || []).length >= 2, 'band above and below zero');
    if (key === 'btc') assert.ok(p.first >= '2014-09');
  }
});

test('the trend turns engine reads exactly the series the long view draws (aws/lambdas/justhodl-trend-turns/source/series.json)', () => {
  const cat = JSON.parse(fs.readFileSync(path.join(__dirname, '../aws/lambdas/justhodl-trend-turns/source/series.json'), 'utf8')).series;
  const byKey = Object.fromEntries(cat.map(s => [s.key, s]));
  assert.deepEqual(Object.keys(byKey).sort(), Object.keys(L.SERIES).sort());
  for (const [k, s] of Object.entries(L.SERIES)) {
    for (const f of ['id', 'name', 'how', 'unit', 'bad']) assert.equal(byKey[k][f], s[f], k + '.' + f + ' differs; rerun the copy from jh-long-history.js');
    const themes = Object.entries(L.THEMES).filter(([, ks]) => ks.includes(k)).map(([t]) => t);
    assert.deepEqual(byKey[k].themes, themes, k + ' themes differ');
  }
});
