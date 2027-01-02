const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const M = require('../jh-movers.js');
const ROOT = path.join(__dirname, '..');
const DOC = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/movers/doc.json'), 'utf8'));
const HTML = fs.readFileSync(path.join(ROOT, 'movers.html'), 'utf8');

test('large companies only by default, sorted the way each list means', () => {
  const act = M.pick(DOC, 'most_active', true);
  assert.ok(act.length > 0);
  assert.ok(act.every((r) => r.market_cap >= M.BIG));
  for (let i = 1; i < act.length; i++) assert.ok(act[i - 1].volume >= act[i].volume);
  const losers = M.pick(DOC, 'top_losers', false);
  for (let i = 1; i < losers.length; i++) assert.ok(losers[i - 1].change_pct <= losers[i].change_pct);
  const gain = M.pick(DOC, 'top_gainers', false);
  for (let i = 1; i < gain.length; i++) assert.ok(gain[i - 1].change_pct >= gain[i].change_pct);
  assert.ok(M.pick(DOC, 'top_gainers', false).length >= M.pick(DOC, 'top_gainers', true).length);
});

test('relative volume reads the average in thousands of shares', () => {
  assert.equal(M.relVol({ volume: 2000000, avg_volume: 1000 }), 2);
  assert.equal(M.relVol({ volume: 5, avg_volume: 0 }), null);
});

test('every list draws a bar chart and a table, with charts linked to the chart page', () => {
  for (const [key] of M.LISTS) {
    const h = M.listHtml(DOC, key, false);
    assert.ok(h.includes('<svg class="mv-chart"'), key);
    assert.ok(h.includes('/chart.html?s='), key);
    assert.ok(!/NaN|undefined|\[object Object\]/.test(h), key);
  }
});

test('an empty large-company list says so instead of a blank chart', () => {
  const h = M.barsSvg([], 15);
  assert.match(h, /worth \$2 billion or more/);
});

test('breadth tiles, history and sectors draw from the real document', () => {
  const t = M.tilesHtml(DOC);
  assert.match(t, /S&amp;P 500 above its 200-day average<\/div><div class="ws-tv mv-(good|bad)">48\.6%/);
  assert.ok(t.indexOf('S&amp;P 500') < t.indexOf('Stocks rising today'), 'the S&P 500 comes first');
  assert.match(t, /S&amp;P 500 above its 200-day average/);
  assert.ok(!/NaN|undefined/.test(t));
  const h = M.historySvg(DOC.breadth.history);
  assert.ok((h.match(/<path /g) || []).length >= 4);
  assert.ok((h.match(/<rect /g) || []).length > 100);
  const s = M.sectorsSvg(DOC.breadth.sectors);
  assert.ok((s.match(/<rect /g) || []).length === Object.keys(DOC.breadth.sectors).length);
});

test('status says how old the lists are', () => {
  assert.match(M.statusHtml(DOC), /Last refreshed/);
  assert.match(M.statusHtml(null), /could not be read/);
});

test('page wires every list button, both company filters and the module', () => {
  for (const [key] of M.LISTS) assert.ok(HTML.includes('data-mv-key="' + key + '"'), key);
  assert.ok(HTML.includes('data-mv-big="1"') && HTML.includes('data-mv-big="0"'));
  assert.ok(HTML.includes('/jh-movers.js?v='));
  for (const id of ['mv-status', 'mv-tiles', 'mv-list', 'mv-hist', 'mv-sectors']) assert.ok(HTML.includes('id="' + id + '"'), id);
});

test('mount paints from a fetched document and switches lists on click', async () => {
  const handlers = [];
  const nodes = {};
  const mk = (id) => (nodes[id] = { id, innerHTML: '', attrs: {}, setAttribute(k, v) { this.attrs[k] = v; } });
  ['#mv-status', '#mv-tiles', '#mv-list', '#mv-hist', '#mv-sectors'].forEach(mk);
  const el = { querySelector: (s) => nodes[s], querySelectorAll: () => [], addEventListener: (t, f) => handlers.push(f) };
  await M.mount(el, { fetch: () => Promise.resolve(DOC) });
  assert.match(nodes['#mv-list'].innerHTML, /Most active/);
  const btn = { hasAttribute: (k) => k === 'data-mv-key', getAttribute: () => 'top_losers' };
  handlers[0]({ target: { closest: () => btn } });
  assert.match(nodes['#mv-list'].innerHTML, /Biggest losers/);
});
