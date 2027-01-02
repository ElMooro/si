// jh-leaders-first.js 1.0.0, 2026-12-12. Khalid: "Always i wabt the leaders at the top of tables and sp500 at top in every
// data sorted out." The rule: an S&P 500 row first in any table; in a table of stocks the industry leaders largest first,
// then every other stock by market value, then rows the index does not know, in the page's own order.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path');
const src = fs.readFileSync(path.join(__dirname, '..', 'jh-leaders-first.js'), 'utf8');

const DOC = { as_of: '2026-12-11', benchmark: { ticker: 'SPY', name: 'S&P 500', px: 703.5, h: { d: -2.93, w: -4.83, m: -6.19, q: -7.95, y: 3.0 } },
  leaders: ['NVDA', 'AAPL', 'MSFT', 'BRK.B', 'RBLX'], caps_musd: { NVDA: 4400000, AAPL: 4961729, MSFT: 3600000, 'BRK.B': 1000000, RBLX: 46765, PLTR: 300000, SOFI: 30000, TINY: 50 } };

function load(store) {
  const w = { location: { pathname: '/some-desk.html' }, localStorage: null, addEventListener() {}, dispatchEvent() {}, CustomEvent: function () {} };
  const ls = { m: Object.assign({}, store), getItem(k) { return k in this.m ? this.m[k] : null; }, setItem(k, v) { this.m[k] = String(v); } };
  const d = { readyState: 'complete', body: null, querySelectorAll: () => [], createElement: () => ({}) };
  const fn = new Function('window', 'document', 'localStorage', 'CustomEvent', src);
  fn(w, d, ls, function () {});
  return { api: w.__jhLeadersFirst, ls };
}
const row = (...cells) => ({ cells: cells.map((t) => ({ innerText: t })) });
const names = (rows) => rows.map((r) => r.cells[0].innerText);
const cached = () => ({ 'jh-stock-order-index-v1': JSON.stringify({ t: Date.now(), doc: DOC }) });

test('pure ASCII, a version, and the S&P 500 is recognised however it is written', () => {
  assert.ok(/^[\x00-\x7f]*$/.test(src));
  const { api } = load(cached());
  assert.equal(api.version, '1.0.0');
  for (const s of ['S&P 500', 'S&P500 Index', 'SPX', '^GSPC', 'SPY', 'SP500', 'US500']) assert.ok(api.isSpx(s), s);
  for (const s of ['SPOT', 'SPXL', 'S&P MidCap 400', 'Spain', 'SPYG']) assert.ok(!api.isSpx(s), s);
});

test('tickers read from the cell the way desks print them', () => {
  const { api } = load(cached());
  assert.equal(api.ticker('NVDA'), 'NVDA');
  assert.equal(api.ticker('$AAPL'), 'AAPL');
  assert.equal(api.ticker('BRK-B Berkshire'), 'BRK.B');
  assert.equal(api.ticker('NVDA NVIDIA Corp'), 'NVDA');
  assert.equal(api.ticker('NVIDIA Corp (NVDA)'), 'NVDA');
  assert.equal(api.ticker('Semiconductors'), null);
});

test('leaders first, largest first; then other stocks by value; unknown rows keep the page order; S&P 500 on top', () => {
  const { api } = load(cached());
  assert.ok(api.index() && api.index().n === 5);
  const rows = [row('SOFI', 'x'), row('ZZZQ', 'unknown 1'), row('RBLX', 'x'), row('PLTR', 'x'), row('S&P 500', 'bench'), row('MSFT', 'x'), row('YYYQ', 'unknown 2'), row('NVDA', 'x'), row('AAPL', 'x'), row('TINY', 'x')];
  const out = api.order(rows, 0, 'priority');
  assert.deepEqual(names(out), ['S&P 500', 'AAPL', 'NVDA', 'MSFT', 'RBLX', 'PLTR', 'SOFI', 'TINY', 'ZZZQ', 'YYYQ']);
  assert.equal(out.length, rows.length);
});

test("the page's own order keeps every row where the page put it, except the S&P 500 on top", () => {
  const { api } = load(cached());
  const rows = [row('SOFI', 'x'), row('NVDA', 'x'), row('SPY', 'bench'), row('AAPL', 'x')];
  rows.forEach((r, i) => { r.__jhlfI = i; });
  assert.deepEqual(names(api.order(rows, 0, 'engine')), ['SPY', 'SOFI', 'NVDA', 'AAPL']);
});

test('a table of countries or indices: only the S&P 500 row moves', () => {
  const { api } = load(cached());
  const rows = [row('Japan', 'Nikkei'), row('Germany', 'DAX'), row('United States', 'S&P 500'), row('UK', 'FTSE')];
  assert.deepEqual(names(api.order(rows, -1, 'priority')), ['United States', 'Japan', 'Germany', 'UK']);
});

test('the switch is the same localStorage key the tearsheet kit reads', () => {
  const { api, ls } = load(Object.assign(cached(), { 'jh-stock-order': 'engine' }));
  assert.equal(api.mode(), 'engine');
  ls.setItem('jh-stock-order', 'priority');
  assert.equal(api.mode(), 'priority');
  assert.match(fs.readFileSync(path.join(__dirname, '..', 'jh-tearsheet.js'), 'utf8'), /PRIO_KEY = 'jh-stock-order'/);
});
