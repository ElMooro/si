// Carry trade page (carry-trade.html + jh-carry-trade.js), Khalid's 2026-12-16 ask: an engine, a page and a heat map that
// track carry trade worldwide, whether it is feeding liquidity into markets or draining it, and the factors behind unwinds.
// The fixture is a data/carry-trade.json written by justhodl-carry-trade.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');

const R = path.join(__dirname, '..');
const M = require(path.join(R, 'jh-carry-trade.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/carry-trade/doc.json.gz'))).toString());
const page = fs.readFileSync(path.join(R, 'carry-trade.html'), 'utf8');
const js = fs.readFileSync(path.join(R, 'jh-carry-trade.js'), 'utf8');

function clean(h, what) { assert.ok(!/undefined|NaN/.test(h), what + ' has undefined or NaN'); return h; }

test('the unwind warning comes first, the heat map and world map right after, on black', () => {
  const ids = ['ct-status', 's-unwind', 'ct-alarm', 's-glance', 'ct-tiles', 's-heat', 'ct-heat-pick', 'ct-heat', 'ct-heat-legend',
    's-map', 'ct-map', 's-triggers', 'ct-strip', 's-history', 'ct-span', 'ct-ch-yen', 'ct-ch-gauge', 'ct-ch-liq', 'ct-ch-yoy',
    's-years', 'ct-years-pick', 'ct-years', 's-regions', 'ct-regions', 's-pairs', 'ct-pairs-pick', 'ct-pairs', 's-episodes',
    'ct-episodes', 's-record', 'ct-record', 'ct-lifts', 's-markets', 'ct-markets', 's-rules', 'ct-rules'];
  for (const id of ids) assert.ok(page.includes('id="' + id + '"'), id);
  assert.ok(page.indexOf('id="s-unwind"') < page.indexOf('id="s-heat"'));
  assert.ok(page.indexOf('id="s-heat"') < page.indexOf('id="s-map"'));
  assert.ok(/--bg:\s*#000\b/.test(page), 'black background');
  assert.ok(page.includes('/jh-world-map.js?v=') && page.includes('/jh-carry-trade.js?v='));
  assert.ok(page.includes('data-jh-own-order'), 'the page keeps its own order (dollar and leaders first)');
});

test('the alarm says the gauge, the liquidity read and the out-of-sample record', () => {
  const h = clean(M.alarmHtml(DOC), 'alarm');
  assert.ok(h.includes('Unwind risk gauge') && h.includes('Carry liquidity'));
  assert.ok(h.includes('years the rules never saw'));
  for (const t of DOC.triggers) assert.ok(h.includes(t.name.replace(/&/g, '&amp;')), t.id);
});

test('the heat map covers every pair, the dollar row first, in every colouring', () => {
  for (const v of ['carry_pct', 'carry_vol', 'r1m_pct', 'r3m_pct', 'r1y_pct', 'dd_pct', 'state']) {
    const h = clean(M.heatHtml(DOC, v), v);
    const rows = h.split('<tr').slice(2);
    assert.ok(/<b>USD<\/b>/.test(rows[0]), 'US dollar first in ' + v);
  }
  const t = M.pairsHtml(DOC, 'JPY');
  for (const p of DOC.pairs.filter(p => p.funder === 'JPY')) assert.ok(t.includes('<b>' + p.pair + '</b>'), p.pair);
  assert.ok(t.indexOf('USD/JPY') < t.indexOf('AUD/JPY'), 'the dollar first');
});

test('S&P 500 first in the market test; history, years, episodes and map draw', () => {
  assert.equal(DOC.market_test[0].market, 'S&P 500');
  const m = clean(M.marketsHtml(DOC), 'markets');
  assert.ok(m.indexOf('S&amp;P 500') >= 0 && m.indexOf('S&amp;P 500') < (m.indexOf('Nikkei') < 0 ? Infinity : m.indexOf('Nikkei')));
  clean(M.episodesHtml(DOC), 'episodes');
  clean(M.stripHtml(DOC), 'strip');
  const y = clean(M.yearsHtml(DOC, 'yen'), 'years');
  assert.ok(y.includes('vs year before'));
  for (const f of DOC.funders) clean(M.regionsHtml(DOC, f), 'regions ' + f);
  const mm = M.mapModel(DOC);
  assert.deepEqual(mm.layers.map(l => l.key), ['cj', 'cu', 'rj', 'ry', 'st']);
  assert.ok(mm.countries().includes('JPN') && mm.countries().includes('USA') && mm.countries().includes('DEU'));
  const jp = mm.layers[0].value('JPN');
  assert.equal(jp.text, 'funder');
  const svg = M.lineSvg(['2020-01-01', '2021-01-01', '2022-01-01'], [1, 2, 3], { lo: 0, hi: 4 });
  assert.ok(svg.startsWith('<svg') && svg.includes('<path'));
});

test('the page reads only its own documents, no paid or AI service', () => {
  assert.ok(js.includes('data/carry-trade.json') && js.includes('data/carry-trade/history.json'));
  assert.ok(!/anthropic|openai|api\.|apikey|wsts/i.test(js));
});
