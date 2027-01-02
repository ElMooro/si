'use strict';
// jh-risk-engine.js: the portfolio risk engine page. Synthetic returns with known answers.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const E = require('../jh-risk-engine.js');

function rng(seed) { let s = seed >>> 0; return () => { s = (s * 1664525 + 1013904223) >>> 0; return s / 4294967296; }; }
function gauss(r) { const u = Math.max(1e-12, r()), v = r(); return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v); }
function series(n, sd, seed, mean) { const r = rng(seed); return Array.from({ length: n }, () => (mean || 0) + sd * gauss(r)); }
const close = (a, b, tol) => Math.abs(a - b) <= tol;

test('holdings: dollars, k/m, percents, bare tickers, prefixes, coins, duplicates', () => {
  const H = E.parseHoldings('AAPL 25000\nNASDAQ:MSFT $25k\nbrk.b 10%\nBTC 0.05m\nNVDA\nAAPL 999\n???', 1000000);
  const by = Object.fromEntries(H.rows.map(r => [r.s, r.d]));
  assert.equal(by.AAPL, 25000);
  assert.equal(by.MSFT, 25000);
  assert.equal(by['BRK-B'], 100000);
  assert.equal(by.BTCUSD, 50000);
  assert.equal(by.NVDA, 1000000 - 200000);    // a bare ticker takes what is left of the value
  assert.equal(H.rows.length, 5);
  assert.ok(close(H.rows.reduce((a, r) => a + r.w, 0), 1, 1e-12));
  assert.deepEqual(H.bad, ['???']);
  const eq = E.parseHoldings('SPY, QQQ, TLT, GLD', 400);
  eq.rows.forEach(r => assert.ok(close(r.w, 0.25, 1e-12)));
});

test('historical VaR / ES on a known list', () => {
  const xs = Array.from({ length: 100 }, (_, i) => (i - 50) / 1000);  // -5.0% .. +4.9%
  assert.ok(close(E.histVaR(xs, 0.99), 0.04901, 1e-4));
  assert.ok(close(E.histES(xs, 0.99), 0.05, 1e-12));          // worst one
  assert.ok(close(E.histES(xs, 0.95), (0.05 + 0.049 + 0.048 + 0.047 + 0.046) / 5, 1e-12));
});

test('normal quantiles and normal VaR / ES', () => {
  assert.ok(close(E.zq(0.01), -2.326348, 1e-5));
  assert.ok(close(E.zq(0.975), 1.959964, 1e-5));
  assert.ok(close(E.normVaR(0, 0.01, 0.99), 0.02326, 1e-4));
  assert.ok(close(E.normES(0, 0.01, 0.975), 0.02338, 1e-4));     // 2.338 sigma
  const xs = series(200000, 0.01, 7);
  assert.ok(close(E.histVaR(xs, 0.99), 0.02326, 6e-4));             // sample agrees with the bell curve
  assert.ok(close(E.cornishFisherVaR(xs, 0.99), 0.02326, 6e-4));    // no skew or fat tails: same answer
  assert.ok(close(E.ewmaSd(xs), 0.01, 3e-3));
});

test('ten-day VaR grows about with the square root of time on independent days', () => {
  const xs = series(30000, 0.01, 11);
  const v1 = E.histVaR(xs, 0.99), v10 = E.histVaR(E.horizon(xs, 10), 0.99);
  assert.ok(v10 / v1 > 2.7 && v10 / v1 < 3.6, String(v10 / v1));
});

test('portfolio: constant weights, starts when every holding has prices, gaps count as no move', () => {
  const a = [null, null, 0.01, 0.02, -0.01], b = [null, 0.03, 0.01, null, 0.01];
  const P = E.portfolio([a, b], [0.5, 0.5], 5);
  assert.equal(P.start, 2);
  assert.deepEqual(P.r.slice(0, 2), [null, null]);
  assert.ok(close(P.r[2], 0.01, 1e-12));
  assert.ok(close(P.r[3], 0.01, 1e-12));
  assert.equal(P.gaps, 1);
});

test('unpack honours the stand-in switch', () => {
  const f = { i0: 3, scale: 100000, r: [null, 500, -200, 1000, 0] };
  assert.deepEqual(E.unpack(f, true), [null, 0.005, -0.002, 0.01, 0]);
  assert.deepEqual(E.unpack(f, false), [null, null, null, 0.01, 0]);
});

test('alignBars: closes to calendar returns, a long gap ends the run', () => {
  const cal = ['2020-01-01', '2020-01-02', '2020-01-03', '2020-01-06', '2020-02-03', '2020-02-04'];
  const r = E.alignBars([{ d: '2020-01-02', c: 100 }, { d: '2020-01-03', c: 110 }, { d: '2020-01-06', c: 99 }, { d: '2020-02-04', c: 50 }], cal);
  assert.equal(r[0], null); assert.equal(r[1], null);
  assert.ok(close(r[2], 0.1, 1e-12)); assert.ok(close(r[3], -0.1, 1e-12));
  assert.equal(r[4], null); assert.equal(r[5], null);
});

test('Euler parts add up to the whole normal VaR; a hedge has a negative part', () => {
  const n = 3000, m = series(n, 0.01, 3), x = series(n, 0.005, 4);
  const A = m.map((v, i) => v + x[i]), B = m.map((v, i) => -0.8 * v + 0.2 * x[i]), C = series(n, 0.02, 5);
  const cv = E.cov([A, B, C], 0, n), w = [0.6, 0.2, 0.2];
  const k = E.components(cv, w, 0.99);
  const tot = k.comp.reduce((a, v) => a + v, 0);
  assert.ok(close(tot, k.sigma * 2.326348, 1e-9));
  assert.ok(k.comp[1] < 0);
  const cr = E.corrOf(cv);
  assert.ok(cr[0][1] < -0.5 && close(cr[2][2], 1, 1e-12));
});

test('crisis replay: buy and hold path, parts add to the result, missing prices noted', () => {
  const a = [0, 0.1, -0.5, 0.2], b = [0, 0, null, 0.1], spy = [0, -0.1, -0.1, 0];
  const R = E.replay([a, b], [0.5, 0.5], 0, 3, spy);
  const ga = 1.1 * 0.5 * 1.2, gb = 1.1;
  assert.ok(close(R.ret, 0.5 * (ga - 1) + 0.5 * (gb - 1), 1e-12));
  assert.ok(close(R.part[0] + R.part[1], R.ret, 1e-12));
  assert.ok(close(R.bench, 0.81 - 1, 1e-12));
  assert.ok(R.maxdd < 0);
  assert.equal(R.missing, 0.5);
  assert.equal(R.path.length, 4);
});

test('back test zones and Kupiec', () => {
  const xs = series(1200, 0.01, 21);
  const bt = E.backtest(xs, 0, 250, 500, 0.99);
  assert.equal(bt.days, 250);
  assert.ok(bt.hits <= 9, String(bt.hits));
  const bad = xs.slice(); for (let k = 1000, j = 0; k < 1200; k += 16, j++) bad[k] = -0.04 - 0.005 * j;  // 13 losses, each past the last
  const b2 = E.backtest(bad, 0, 250, 500, 0.99);
  assert.equal(b2.zone, 'red');
  assert.ok(b2.p < 0.01);
});

test('scenario, concentration, drawdowns', () => {
  const s = E.scenario([0.5, 0.5], [{ spx: 1.2 }, { spx: 0.4 }], 'spx', -0.1);
  assert.ok(close(s.ret, -0.08, 1e-12));
  const s2 = E.scenario([0.5, 0.5], [{ spx: 1 }, {}], 'spx', -0.1);
  assert.equal(s2.missing, 0.5);
  const c = E.concentration([0.5, 0.25, 0.25]);
  assert.ok(close(c.effN, 1 / 0.375, 1e-12));
  const d = E.drawdowns([0.1, -0.5, 0.2], 0);
  assert.ok(close(d.worst, -0.5, 1e-12));
});

test('analyse: a whole portfolio on a synthetic calendar since 1996', () => {
  const n = 7800, cal = [];
  let t = Date.parse('1995-12-29T00:00:00Z');
  while (cal.length < n) { const d = new Date(t).getUTCDay(); if (d && d < 6) cal.push(new Date(t).toISOString().slice(0, 10)); t += 864e5; }
  const spy = series(n, 0.012, 1, 0.0003); spy[0] = null;
  const bond = series(n, 0.005, 2, 0.0001); bond[0] = null;
  const crises = [{ id: 'gfc08', name: '2008', core: true, i: 3000, j: 3350 }, { id: 'covid20', name: '2020', core: true, i: 6100, j: 6123 }];
  const A = E.analyse({ cal, R: [spy, bond], w: [0.6, 0.4], spy, crises, scenarios: [{ id: 'x', f: 'spx', shock: -0.1 }], factors: [{ id: 'spx' }],
    betas: [{ spx: 1 }, { spx: 0 }], stress: [3000, 3250] });
  assert.equal(A.start, 1);
  assert.equal(A.methods.length, 7);
  A.methods.forEach(m => { assert.ok(m.v99 > m.v95 && m.v95 > 0, m.name); if (m.e975 != null) assert.ok(m.e975 > m.v95, m.name); });
  assert.ok(A.vol1 > 0.05 && A.vol1 < 0.12, String(A.vol1));
  assert.equal(A.crises.length, 2);
  assert.ok(close(A.scenarios[0].x.ret, -0.06, 1e-12));
  assert.ok(A.years[0].y === '1996' && A.years.length >= 30);
  assert.ok(A.rolling.length > 300);
  assert.ok(close(A.comp.comp.reduce((a, v) => a + v, 0), A.comp.sigma * 2.326348, 1e-9));
  const short = E.analyse({ cal, R: [spy.map((v, k) => k < n - 100 ? null : v)], w: [1], spy, crises: [], scenarios: [], factors: [], betas: [{}] });
  assert.ok(short.error);
});

test('page: shelf paths, in-browser note, sections, S&P 500 first in reference and tables', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'risk-engine.html'), 'utf8');
  const js = fs.readFileSync(path.join(__dirname, '..', 'jh-risk-engine.js'), 'utf8');
  assert.match(html, /\/jh-risk-engine\.js\?v=/);
  assert.match(html, /\/jh-nav-drawer\.js/);
  assert.match(html, /data-jh-own-order="1"/);
  ['re-tiles', 're-methods', 're-bt', 're-core', 're-crises', 're-cheat', 're-scen', 're-contrib', 're-corr', 're-conc', 're-time', 're-years', 're-refs'].forEach(id => assert.ok(html.includes('id="' + id + '"'), id));
  assert.match(html, /not sent anywhere/);
  assert.match(js, /data\/risk-engine\.json/);
  assert.match(js, /data\/risk-engine\/calendar\.json/);
  assert.match(js, /data\/risk-engine\/s\//);
  assert.match(js, /jh-riskengine/);
  assert.ok(!/fetch\([^)]*text/.test(js), 'holdings text never sent');
  assert.ok(js.indexOf("'<tr class=\"ps-pin\"><td class=\"l\">S&amp;P 500</td>") > 0);
});

// The whole page in a stub document: proves every section draws from a shelf shaped like the engine's output, with no
// NaN / undefined, an unknown symbol left out with a note, the S&P 500 first in the tables and nothing sent with the holdings.
function stubPage(shelf, cal, files, store) {
  const els = {}, seen = [];
  function el(id) {
    if (!els[id]) {
      const attrs = {};
      els[id] = { id, innerHTML: '', textContent: '', value: '', checked: true, disabled: false,
        setAttribute: (k, v) => { attrs[k] = String(v); }, getAttribute: (k) => (k in attrs ? attrs[k] : null), attrs,
        addEventListener() {}, querySelector: () => null, querySelectorAll: () => [] };
    }
    return els[id];
  }
  const doc = { getElementById: el, querySelectorAll: () => [] };
  const ls = { data: Object.assign({}, store), get length() { return Object.keys(this.data).length; },
    key(i) { return Object.keys(this.data)[i]; }, getItem(k) { return k in this.data ? this.data[k] : null; }, setItem(k, v) { this.data[k] = String(v); } };
  const reply = (body) => Promise.resolve({ ok: !!body, status: body ? 200 : 404, json: () => Promise.resolve(body) });
  const win = { document: doc, localStorage: ls, location: { hostname: 'localhost' },
    fetch(url) {
      seen.push(url);
      const p = url.replace(/^https?:\/\/[^/]+\//, '').replace(/\?.*$/, '');
      if (p === 'data/risk-engine.json') return reply(shelf);
      if (p === 'data/risk-engine/calendar.json') return reply({ dates: cal });
      if (p === 'data/factor-model/exposures.json') return reply(shelf._expo || null);
      const m = p.match(/^data\/risk-engine\/s\/(.+)\.json$/);
      if (m) return reply(files[decodeURIComponent(m[1])] || null);
      if (/yf-ohlc/.test(url)) return reply({ bars: [] });
      return reply(null);
    } };
  return { win, el, els, seen, ls };
}
const EXPO = { as_of: '2026-12-16', factors: ['market', 'sec:IT', 'sec:Fin', 'value', 'momentum'], factor_names: ['Market', 'IT', 'Fin', 'Value', 'Momentum'],
  sectors: ['Information Technology', 'Financials'], styles: ['value', 'momentum'],
  cov_annual: [[0.03, 0.005, 0, 0, 0], [0.005, 0.01, 0, 0, 0], [0, 0, 0.01, 0, 0], [0, 0, 0, 0.002, -0.001], [0, 0, 0, -0.001, 0.004]],
  stocks: { AAPL: [0, 3800, 0.2, -0.5, 0.8], NVDA: [0, 4400, 0.35, -1.2, 1.5], 'BRK.B': [1, 1000, 0.15, 0.9, -0.2] } };

function synthShelf() {
  const n = 7800, cal = [];
  let t = Date.parse('1995-12-29T00:00:00Z');
  while (cal.length < n) { const d = new Date(t).getUTCDay(); if (d && d < 6) cal.push(new Date(t).toISOString().slice(0, 10)); t += 864e5; }
  const mk = (s, sd, seed, i0, p0, mean) => {
    const x = series(n, sd, seed, mean || 0.0002).map((v, k) => k === 0 || k < (p0 == null ? i0 : p0) ? null : Math.round(v * 1e5));
    return { s, i0, p0, proxy: p0 == null ? null : { from: p0 }, scale: 1e5, r: x };
  };
  const files = { SPY: mk('SPY', 0.012, 1, 1, null), IEF: mk('IEF', 0.004, 2, 1500, 1), QQQ: mk('QQQ', 0.016, 3, 800, 1), TLT: mk('TLT', 0.009, 4, 1700, 1),
    GLD: mk('GLD', 0.01, 5, 2300, 1), DBC: mk('DBC', 0.013, 6, 2600, 1), AAPL: mk('AAPL', 0.02, 7, 1, null), NVDA: mk('NVDA', 0.03, 8, 900, 1),
    BTCUSD: mk('BTCUSD', 0.04, 9, 5000, null) };
  const meta = (s, k, sp, mc, sec) => ({ s, n: s + ' name', k, sp, mc, sec, i0: files[s].i0, p0: files[s].p0, last: cal[n - 1], px: 100, adv: 5e8, vol: 0.2, beta: 1, fb: { spx: 1, ndx: 0.8, rates: -0.02, credit: -0.03, dollar: -0.2, oil: 0.05, gold: 0.1, vix: -0.004 } });
  const shelf = { engine: 'justhodl-risk-engine', version: '1.0.0', generated_at: '2026-12-17T23:00:00Z', as_of: cal[n - 1], first: cal[0], days: n, scale: 1e5, bench: 'SPY',
    universe: [meta('SPY', 'fund', false, 6e11), meta('AAPL', 'stock', true, 4e12, 'Information Technology'), meta('NVDA', 'stock', true, 4.5e12, 'Information Technology'),
      meta('IEF', 'fund', false, 3e10), meta('QQQ', 'fund', false, 3e11), meta('TLT', 'fund', false, 5e10), meta('GLD', 'fund', false, 1e11), meta('DBC', 'fund', false, 2e9), meta('BTCUSD', 'coin', false, 2e12)],
    crises: [{ id: 'asia97', name: 'Asian crisis', i: 450, j: 465 }, { id: 'gfc08', name: '2008 financial crisis', core: true, i: 3000, j: 3350 },
      { id: 'covid20', name: '2020 Covid crash', core: true, i: 6100, j: 6123 }, { id: 'rates22', name: '2022 inflation and rate shock', core: true, i: 6580, j: 6780 }],
    stress: { from: cal[3200], to: cal[3450], name: 'September 2008 to August 2009' },
    factors: ['spx', 'ndx', 'rates', 'credit', 'dollar', 'oil', 'gold', 'vix'].map(id => ({ id, name: id, kind: 'ret' })),
    scenarios: [{ id: 'spx10', f: 'spx', shock: -0.1, name: 'S&P 500 falls 10%' }, { id: 'ratesup', f: 'rates', shock: 1, name: '10-year yield up 1 point' }],
    factor_weeks: { from: cal[n - 780], to: cal[n - 1], weeks: 156 },
    reference: [{ id: 'spx', name: 'S&P 500', h: [['SPY', 1]] }, { id: 'sixty40', name: '60 / 40', h: [['SPY', 0.6], ['IEF', 0.4]] }],
    spx_sectors: { 'Information Technology': 0.33, Financials: 0.13 }, _expo: EXPO, coverage: {}, source: { url: 'https://site.financialmodelingprep.com/' }, method: ['Test method line.'] };
  return { shelf, cal, files };
}
async function settle(P, runs) {
  for (let i = 0; i < 400; i++) { if (+(P.el('ps-host').getAttribute('data-re-ready') || 0) >= runs) return true; await new Promise(r => setTimeout(r, 10)); }
  return false;
}

test('page draws every section from a shelf shaped like the engine output', async () => {
  const { shelf, cal, files } = synthShelf();
  const P = stubPage(shelf, cal, files, {});
  E.mount(P.win);
  assert.ok(await settle(P, 1), 'first run finished: ' + P.el('re-status').innerHTML);
  // with no saved holdings and no watchlist it starts on the labelled example of the largest S&P 500 companies
  assert.match(P.el('re-input').value, /^NVDA [\d.]+%\nAAPL [\d.]+%$/);
  assert.match(P.el('re-status').innerHTML, /an example/);
  const ids = ['re-factor', 're-tiles', 're-methods', 're-dist', 're-bt', 're-core', 're-crises', 're-cheat', 're-scen', 're-contrib', 're-corr', 're-conc', 're-time', 're-years', 're-refs', 're-sources'];
  ids.forEach(id => {
    const h = P.el(id).innerHTML;
    assert.ok(h.length > 80, id + ' draws');
    assert.ok(!/NaN|undefined|\[object/.test(h), id + ' has no NaN/undefined: ' + (h.match(/.{60}(NaN|undefined|\[object).{30}/) || [''])[0]);
  });
  assert.equal((P.el('re-core').innerHTML.match(/class="ps-chartwrap"/g) || []).length, 3);
  assert.equal((P.el('re-methods').innerHTML.match(/<tr>/g) || []).length, 8);  // header + seven methods
  assert.match(P.el('re-crises').innerHTML, /Asian crisis[\s\S]*2008 financial crisis/);
  assert.match(P.el('re-refs').innerHTML, /<tbody><tr><td class="l">S&amp;P 500<\/td>/);
  assert.match(P.el('re-years').innerHTML, /<th class="l">Year<\/th><th>S&amp;P 500<\/th>/);
  assert.match(P.el('re-cheat').innerHTML, /<tbody><tr class="ps-pin"><td class="l">S&amp;P 500/);
  assert.equal(JSON.parse(P.ls.getItem('jh-riskengine')).text, P.el('re-input').value);
  // own holdings: dollars, a coin, and a symbol nobody has
  P.el('re-input').value = 'AAPL 50000\nTLT $30k\nBTC 20000\nZZZQ 5000';
  P.el('re-run').onclick();
  assert.ok(await settle(P, 2), 'second run: ' + P.el('re-status').innerHTML);
  assert.match(P.el('re-status').innerHTML, /\$100,000|\$100K/);
  assert.match(P.el('re-status').innerHTML, /no prices for ZZZQ/);
  assert.match(P.el('re-contrib').innerHTML, /BTCUSD/);
  ids.forEach(id => assert.ok(!/NaN|undefined/.test(P.el(id).innerHTML), id + ' second run clean'));
  // the change-on-a-year view of risk over time redraws
  const before = P.el('re-time').innerHTML;
  P.el('re-yoy').onclick();
  assert.notEqual(P.el('re-time').innerHTML, before);
  assert.match(P.el('re-time').innerHTML, /pts/);
  // nothing the reader typed went into any address
  assert.ok(P.seen.every(u => !/AAPL%2050000|50000|TLT%20/.test(u)), P.seen.join(' '));
});

test('page starts on the watchlist when it holds three or more shelf symbols', async () => {
  const { shelf, cal, files } = synthShelf();
  const wl = JSON.stringify({ v: 1, active: 'a', lists: { a: { name: 'Core', items: ['###Stocks', 'NASDAQ:AAPL', 'NVDA', 'AMEX:SPY', 'NOTONSHELF'] } } });
  const P = stubPage(shelf, cal, files, { 'jh-tvwl-v1': wl });
  E.mount(P.win);
  assert.ok(await settle(P, 1));
  assert.equal(P.el('re-input').value, 'AAPL\nNVDA\nSPY');
  assert.match(P.el('re-status').innerHTML, /your watchlist/);
});

test('factor split: exposures add up by weight, parts add to the variance, uncovered holdings sit outside', () => {
  const F = E.factorRisk(EXPO, [{ s: 'AAPL', w: 0.5 }, { s: 'BRK-B', w: 0.25 }, { s: 'TLT', w: 0.25 }]);
  assert.equal(F.inside, 0.75);
  assert.deepEqual(F.used, ['AAPL', 'BRK-B']);
  assert.ok(close(F.x[0], 0.75, 1e-12) && close(F.x[1], 0.5, 1e-12) && close(F.x[2], 0.25, 1e-12));
  assert.ok(close(F.x[3], 0.5 * -0.5 + 0.25 * 0.9, 1e-12));
  assert.ok(close(F.specVar, 0.25 * 0.04 + 0.0625 * 0.0225, 1e-12));
  const parts = F.group.market + F.group.sectors + F.group.styles + F.group.specific;
  assert.ok(close(parts, F.total, 1e-12) && close(F.vol, Math.sqrt(F.total), 1e-12));
  assert.equal(E.factorRisk(EXPO, [{ s: 'TLT', w: 1 }]).inside, 0);
  assert.equal(E.factorRisk(null, []), null);
});
