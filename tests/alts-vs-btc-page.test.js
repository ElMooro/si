'use strict';
// alts-vs-btc.html + jh-alts-vs-btc.js in a small fake page with made-up documents shaped like the two engines'.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'alts-vs-btc.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-alts-vs-btc.js'), 'utf8');
const IDS = [...JS.matchAll(/\$\('([a-z-]+)'\)|chips\('([a-z-]+)'/g)].map((m) => m[1] || m[2]).filter((v, i, a) => a.indexOf(v) === i && !/^av-coin(chart|note)$/.test(v));
const WS = ['1d', '7d', '30d', '90d', '180d', 'ytd', '1y'];
const all = (v) => Object.fromEntries(WS.map((w) => [w, v]));
const coin = (id, s, k, r, v, t) => ({ id, s, n: s + ' coin', k, r, p: 10, mc: 1e12 / (r * r), v: 1e9, dex: 1e6, u: all(v + 5), b: all(k === 'btc' ? 0 : v), sup: 5e6, max: 1e7, fdv: 1e8, ath: 20, athd: '2025-01-01', atl: 1, atld: '2020-01-01', add: '2015-01-01', t });
const ROWS = [coin('1', 'BTC', 'btc', 1, 0), coin('1027', 'ETH', 'alt', 9, -5)].concat(Array.from({ length: 30 }, (_, i) => coin(String(100 + i), 'C' + i, 'alt', i + 2, i % 2 ? 12 : -12, i % 3 ? 'Memes' : 'DeFi')), [coin('825', 'USDT', 'stable', 3, 0), coin('900', 'WBTC', 'copy', 12, 0)]);
const sum = (id, name, g, unit, pct) => ({ id, name, g, unit, pct, date: '2026-12-22', v: 47, d30: 3, d90: -2, y: 12, rank: 60, from: '2018-01-01' });
const SUM = { 'breadth.1y.100': sum('', 'Altcoins beating bitcoin over 1 year, top 100', 'breadth', '%', false), 'breadth.30d.100': sum('', 'Altcoins beating bitcoin over 30 days, top 100', 'breadth', '%', false),
  'btc.d': sum('', 'Bitcoin dominance', 'dominance', '%', false), total: sum('', 'Total crypto market value', 'totals', '$', true), risk: sum('', 'Altcoin risk gauge', 'gauges', 'pts', false) };
const DAYS = Array.from({ length: 900 }, (_, i) => 40 + 10 * Math.sin(i / 50));
const FILES = {
  '/data/alts-vs-btc.json': { generated_at: '2026-12-22T16:00:00+00:00', version: '1.0.0', read: '47 of the 100 largest altcoins beat bitcoin', listed_from: '2025-12-23', summary: SUM, hash_buys: [], credits: ['CoinMarketCap daily listings'], method: 'm', asm_parts: { Breadth: [1, 2, 3, 44] },
    coverage: { coins: 1000, basket_by_year: { 2019: 60, 2026: 97 } }, breadth: WS.map((w) => ({ w, label: w, sizes: { 20: [60, 1.5, 20], 50: [40, -3, 49], 100: [47, -1.6, 97], 250: [null, null, 0] } })) },
  '/data/alts-vs-btc/board.json': { as_of: '2026-12-22', listing_day: '2026-12-21', rows: ROWS },
  '/data/alts-vs-btc/history.json': { s: Object.fromEntries(Object.keys(SUM).map((k) => [k, { n: k, u: SUM[k].unit, g: SUM[k].g, pct: SUM[k].pct, w: [['2023-12-24', 30], ['2023-12-31', 31]], d0: '2024-01-01', d: DAYS }])) },
  '/data/alts-vs-btc/ratios.json': { dates: ['2026-12-06', '2026-12-13', '2026-12-20'], r: { 100: [0, [0.1, 0.2, 0.3]] } },
  '/data/crypto-venues.json': { version: '1.0.0', as_of: '2026-12-22', liq_day: '2026-12-21', totals: { spot: 5e10, perp: 2e11, oi: 6e10, fund: 4.2 }, notes: ['Volumes are what each exchange reports.'],
    venues: [{ v: 'Kraken', spot: 1e9, perp: 1e8, oi: 1e8, spot_markets: 600, perp_markets: 200 }, { v: 'Binance', spot: 1e10, perp: 5e10, oi: 1e10, spot_markets: 400, perp_markets: 80 }],
    coins: [{ id: '1', s: 'BTC', r: 1, spot: 1e10, perp: 5e10, oi: 2e10, fund: 3, x: 5, liq: [3e6, 1e6], liq7: [9e6, 9e6], ls: 1.8, top: 0.8, m: [['Binance', 'spot', 'USDT', 45000, 9e9, null, null], ['OKX', 'perp', 'USDT', 45010, 5e9, 2e9, 10.9]] }] },
  '/data/crypto-venues/history.json': { liq: [['2026-12-01', 1e6, 2e6, 1e9], ['2026-12-02', 3e6, 1e6, 1e9]], tot: [] },
  '/data/dex-by-chain.json': { total30: 3e10, chains: [{ chain: 'Solana', d1: 1e9, d7: 7e9, d30: 2e10, p30: 1e10, y30: 4e10, w: [['2026-12-06', 1e9], ['2026-12-13', 2e9], ['2026-12-20', 3e9]] }, { chain: 'Base', d1: 1, d7: 7, d30: 1e10, p30: null, y30: null, w: [] }] },
};
function el(id) { let html = ''; const a = {}; return { id, style: {}, className: '', value: '', textContent: '', onclick: null, clientWidth: 1200, clientHeight: 340, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); }, getAttribute(k) { return a[k] || null; }, setAttribute(k, v) { a[k] = String(v); }, scrollIntoView() {} }; }
async function render(hash) {
  const els = {}, asked = [];
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && (PAGE.includes('id="' + id + '"') || /id="av-coin/.test(els['av-coin'] ? els['av-coin'].innerHTML : ''))) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const fetch = (u) => { asked.push(u); return Promise.resolve({ ok: !!FILES[u], status: 200, json: () => Promise.resolve(JSON.parse(JSON.stringify(FILES[u]))) }); };
  const window = { addEventListener() {} };
  const ctx = { window, document, fetch, location: { hash: hash || '' }, Date, Math, JSON, console, encodeURIComponent, isFinite, setTimeout, clearTimeout };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 30; i++) await new Promise((r) => setImmediate(r));
  return { els, api: window.JHAltsVsBtc, asked, document };
}
const order = (html) => [...html.matchAll(/<tr data-c="([^"]+)"/g)].map((m) => m[1]);

test('the page holds every element the script fills, stays black and keeps its own order', () => {
  for (const id of IDS) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /html,body\{background:#000!important\}/);
  assert.match(PAGE, /data-jh-own-order/);
  assert.match(PAGE, /jh-alts-vs-btc\.js\?v=/);
});

test('everything draws, and bitcoin and ether come first', async () => {
  const { els, api, asked, document } = await render('');
  assert.equal(document.documentElement.getAttribute('data-av-ready'), '1');
  assert.equal(asked.length, 6);                                       // the coin histories wait until a coin is opened
  assert.match(els['av-status'].textContent, /bitcoin and ether first/);
  assert.match(els['av-board'].innerHTML, /<svg/);
  api.setView('list');
  assert.deepEqual(order(els['av-board'].innerHTML).slice(0, 2), ['1', '1027']);
  assert.doesNotMatch(els['av-board'].innerHTML, /USDT|WBTC/);         // stablecoins and wrapped copies are not altcoins
  assert.match(els['av-board-sub'].textContent, /15 of 31 altcoins beat bitcoin over 30 days/);
  assert.match(els['av-chart'].innerHTML, /<path d="M/);
  assert.match(els['av-chart-note'].textContent, /2019 60, 2026 97/);
  assert.match(els['av-venues'].innerHTML, /Binance[\s\S]*Kraken/);
  assert.deepEqual(order(els['av-liq'].innerHTML), ['1']);
  assert.match(els['av-liqchart'].innerHTML, /<rect/);
  assert.match(els['av-dex'].innerHTML, /Solana/);
  assert.match(els['av-dexchart'].innerHTML, /<path/);
  assert.match(els['av-method'].innerHTML, /CoinMarketCap/);
});

test('sorting keeps the two leaders on top', async () => {
  const { els, api } = await render('#view=list');
  api.state().sort = ['w30d', -1]; api.setWindow('30d');
  const o = order(els['av-board'].innerHTML);
  assert.deepEqual(o.slice(0, 2), ['1', '1027']);
  assert.equal(Number(o[2]) % 2, 1);                                   // then the winners
});

test('every view draws every coin, and bubbles never overlap', async () => {
  const { els, api } = await render('');
  for (const v of ['bubbles', 'grid', 'bullseye']) { api.setView(v); assert.equal((els['av-board'].innerHTML.match(/data-c="/g) || []).length, v === 'bullseye' ? 31 : 32, v); }
  const rad = [80, 40, 40, 30, 30, 30, 20, 20, 12, 12, 12, 12], p = api.pack(rad, 900, 2, 0.6);
  for (let i = 0; i < p.length; i++) for (let j = 0; j < i; j++) assert.ok(Math.hypot(p[i][0] - p[j][0], p[i][1] - p[j][1]) >= rad[i] + rad[j], i + ' ' + j);
});

test('opening a coin shows its exchanges, and its history only then', async () => {
  const { els, api, asked } = await render('#c=btc');
  assert.equal(els['av-coin'].className, 'open');
  assert.match(els['av-coin'].innerHTML, /OKX/);
  assert.match(els['av-coin'].innerHTML, /Longs wiped out/);
  assert.ok(asked.includes('/data/alts-vs-btc/ratios.json'));
  await api.openCoin('100');
  assert.match(els['av-coin'].innerHTML, /\$1,000 a year ago/);
  assert.match(els['av-coin'].innerHTML, /None of the eleven exchanges/);
});

test('history: weekly then daily points, and the change on a year', async () => {
  const { els, api } = await render('#s=btc.d');
  assert.equal(api.state().group, 'dominance');
  const s = api.unpack(FILES['/data/alts-vs-btc/history.json'].s['btc.d']);
  assert.equal(s.d.length, 902);
  assert.equal(s.d[2], '2024-01-01');
  const y = api.yearBack({ d: ['2025-01-01', '2025-06-01', '2026-01-01', '2026-06-01'], v: [10, 20, 15, 10] }, true);
  assert.equal(JSON.stringify(y), JSON.stringify({ d: ['2026-01-01', '2026-06-01'], v: [50, -50] }));
  api.setMode('yoy');
  assert.match(els['av-chart-note'].textContent, /change on a year/);
});

test('plain words: no dashes stand in for sentences in the notes', () => {
  assert.doesNotMatch(PAGE.replace(/<title>[^<]*<\/title>/, '').replace(/<style>[\s\S]*?<\/style>/, ''), /—/);
});

test('history picker: breadth is three short choices, a long group is one menu', async () => {
  const { els, api } = await render('');
  const h = els['av-series'].innerHTML;
  assert.match(h, /How many beat bitcoin/);
  assert.match(h, /data-k="breadth\.30d\.100"/);
  assert.ok((h.match(/data-k=/g) || []).length <= 12, 'no wall of buttons');
  els['av-series'].onclick({ target: { closest: () => ({ getAttribute: () => 'breadth.30d.100' }) } });
  assert.equal(api.state().series, 'breadth.30d.100');
  assert.doesNotMatch(els['av-method'].innerHTML, /justhodl-|No network/);
});
