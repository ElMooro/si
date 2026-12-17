'use strict';
// crypto-positioning.html + jh-crypto-positioning.js in a small fake page with a made-up document shaped like the engine's.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'crypto-positioning.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-crypto-positioning.js'), 'utf8');
const IDS = ['cx-status', 'cx-read', 'cx-tiles', 'cx-now', 'cx-coin', 'cx-metric', 'cx-range', 'cx-view', 'cx-chart', 'cx-chart-note', 'cx-test', 'cx-method', 's-hist'];

function days(n) { const out = []; const t0 = Date.parse('2022-01-01T00:00:00Z'); for (let i = 0; i < n; i++) out.push(new Date(t0 + i * 864e5).toISOString().slice(0, 10)); return out; }
const D = days(900);
// Same shape as the engine writes: {coin, history: {dates, ...}, korea_premium: {dates, pct}}
const hist = (k) => { const f = histFlat(k); const kp = f.korea_premium; delete f.korea_premium; delete f.coin; return { coin: k, credit: 'Coin Metrics', history: f, korea_premium: kp }; };
const histFlat = (k) => ({ coin: k, dates: D, px: D.map((_, i) => 100 + i), oi_usd: D.map((_, i) => 1e9 + i * 1e6), oi_to_mcap_pct: D.map(() => 2), top_ls_pos: D.map(() => 1.1),
  ls_acct: D.map(() => 1.5), taker_ratio: D.map(() => 1), perp_premium_pct: D.map(() => 0.01), funding_ann_pct: D.map(() => 8), crowding: D.map((_, i) => (i < 180 ? null : i % 100)),
  korea_premium: k === 'BTC' ? { dates: D, pct: D.map(() => 1.2) } : undefined });
const coin = (k) => ({ coin: k, first_date: D[0], latest: { date: D[899], crowding: 80, crowding_label: 'CROWDED LONG', oi_usd: 2e9, oi_to_mcap_pct: 2, oi_to_mcap_pctile: 90, top_ls_pos: 1.1,
  top_ls_pctile: 50, funding_7d_ann_pct: 8, funding_pctile: 60, quadrant_7d: 'new longs (price up, open interest up)', oi_yoy_pct: 30 },
  forward_30d_by_crowding: { 'CROWDED LONG': { days: 40, fwd30d_mean_pct: -3.2, fwd30d_hit_pct: 40 }, BALANCED: { days: 300, fwd30d_mean_pct: 2, fwd30d_hit_pct: 55 } },
  korea_premium: k === 'BTC' ? { date: D[899], pct: 1.2 } : undefined, history_file: 'data/crypto-positioning/' + k + '.json' });
const DOC = { generated_at: '2026-12-17T21:00:00Z', version: '1.0.0', coins: ['BTC', 'ETH', 'SOL'].map(coin).concat([{ coin: 'DOGE', _err: 'no futures metrics' }]),
  interpretation: 'BTC leverage CROWDED LONG', method: 'Crowding = average of percentiles', credit: 'Coin Metrics, CC BY-NC 4.0' };

function el(id) {
  let html = ''; const attrs = {};
  return { id, style: {}, textContent: '', onclick: null, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); },
    getAttribute(k) { return attrs[k] || null; }, setAttribute(k, v) { attrs[k] = String(v); }, scrollIntoView() {} };
}
async function render(hash) {
  const els = {}, asked = [];
  const document = { readyState: 'complete', getElementById(id) { if (!els[id] && IDS.includes(id)) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const fetch = (url) => { asked.push(url); const m = /crypto-positioning\/([A-Z]+)\.json/.exec(url); const body = m ? hist(m[1]) : DOC;
    return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve(body) }); };
  const window = { history: { replaceState() {} } };
  const ctx = { window, document, fetch, location: { hash: hash || '', protocol: 'https:' }, Date, Math, JSON, console, encodeURIComponent, isFinite, String, Number };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
  return { els, api: window.JHCryptoPositioning, asked };
}

test('page carries every section, loads its script and stays black', () => {
  for (const id of IDS) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /jh-crypto-positioning\.js\?v=/);
  assert.match(PAGE, /html,body\{background:#000!important\}/);
});

test('Bitcoin comes first, every section draws, the chart has a line', async () => {
  const { els, asked } = await render('');
  assert.match(els['cx-status'].textContent, /Bitcoin first/);
  assert.ok(els['cx-tiles'].innerHTML.indexOf('BTC') < els['cx-tiles'].innerHTML.indexOf('ETH'));
  const rows = [...els['cx-now'].innerHTML.matchAll(/data-s="([^"]+)"/g)].map((m) => m[1]);
  assert.deepEqual(rows, ['BTC', 'ETH', 'SOL']);
  assert.match(els['cx-test'].innerHTML, /-3\.2%/);
  assert.match(els['cx-chart'].innerHTML, /<path d="M/);
  assert.match(els['cx-chart-note'].textContent, /BTC · Crowding score/);
  assert.match(els['cx-metric'].innerHTML, /Korea premium/);
  assert.match(els['cx-method'].innerHTML, /CC BY-NC/);
  assert.ok(asked.some((u) => /crypto-positioning\/BTC\.json/.test(u)));
});

test('year-over-year view and #c= open a coin', async () => {
  const { els, api } = await render('#c=ETH');
  assert.equal(api.state().coin, 'ETH');
  assert.doesNotMatch(els['cx-metric'].innerHTML, /Korea premium/);
  const y = api.yoy({ d: D, v: D.map((_, i) => 100 + i) }, 'pct');
  assert.equal(y.v[0], null);
  assert.ok(Math.abs(y.v[400] - ((500 / 135) - 1) * 100) < 1e-9);
  api.state().view = 'yoy'; api.state().metric = 'oi_usd';
  await api.pick('ETH');
  assert.match(els['cx-chart-note'].textContent, /% change on a year/);
});
