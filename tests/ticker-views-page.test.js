const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const W = require('../jh-ticker-views.js');
const PAGE = fs.readFileSync(path.join(__dirname, '..', 'symbol.html'), 'utf8');
const SOD = fs.readFileSync(path.join(__dirname, '..', 'start-of-day.html'), 'utf8');
const SP = fs.readFileSync(path.join(__dirname, '..', 'jh-symbol-page.js'), 'utf8');
const IDX = { order: ['pick', 'sell', 'boom', 'hide'], tools: { pick: { title: 'Picking models', href: '/pick-models.html', verdict: 'edge' }, sell: { title: 'Sell rules', verdict: 'risk' }, boom: { title: 'Booms', verdict: 'none' }, hide: { title: 'Hide' } } };
const V = { pick: { rank: 3, of: 501, traps: [], lean: 1 }, sell: { v: 'Hold', why: 'no rule fired', lean: 1 }, boom: { industry: 'Semis', place: 1, of: 141, lean: 1 }, hide: { score: 180 }, _sum: { views: 4, leaning: 3, up_all: 3, down_all: 0, proven: 2, up: 2, down: 0 } };

test('views table, tested engines first', () => {
  const h = W.viewsHtml(IDX, 'NVDA', V);
  assert.equal((h.match(/data-tv-k=/g) || []).length, 4);
  assert.ok(h.indexOf("data-tv-k='pick'") < h.indexOf("data-tv-k='boom'"));
  assert.match(h, /3 lean up/); assert.match(h, /Only 2 of those/);
  assert.match(W.viewsHtml(IDX, 'ZZZZ', null), /No JustHodl engine/);
});

test('book rows, largest first', () => {
  const b = W.bookOf(JSON.stringify({ name: 'Main', books: { Main: [['spy', 30], ['NVDA', 50]] } }));
  assert.deepEqual(b.rows.map((r) => r[0]), ['NVDA', 'SPY']);
  const h = W.bookHtml(IDX, b, { NVDA: V });
  assert.equal((h.match(/data-tv-b=/g) || []).length, 2);
  assert.match(W.bookHtml(IDX, null, {}), /No saved portfolio/);
  assert.equal(W.shard('brk.b'), 'B');
});

test('peer table', () => {
  const c = { industry: 'Semis', n: 5, cap_b: 4000, m: [['P/E', 50, 45, 62], ['ROE %', 20, 20, 50]], peers: [['AVGO', 1500, 40, 28, 20]] };
  const h = W.compsHtml('NVDA', c);
  assert.equal((h.match(/data-tv-m=/g) || []).length, 2);
  assert.match(h, /62 of 100/);
  assert.match(h, /data-tv-peer='AVGO'/);
  assert.match(W.compsHtml('X', null), /No peer table/);
});

test('the symbol page has both tabs and Start of day the book section, each loads the script', () => {
  assert.ok(PAGE.includes('/jh-ticker-views.js') && SOD.includes('/jh-ticker-views.js'));
  assert.ok(SOD.includes('id="s-book-views"') && SOD.includes('id="tv-book"'));
  assert.ok(SP.includes('["views", "Every engine"') && SP.includes('["peers", "Peers"') && SP.includes('JHTickerViews.into'));
  assert.equal(typeof W.into, 'function');
});
