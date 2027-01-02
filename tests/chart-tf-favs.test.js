'use strict';
// Khalid, 2026-12-16: "i should favorite time frame which should stay visible at the bar and the ones i don't favoritw shouldnt".
// The Interval menu (the ▾ beside the bar's intervals) puts a star beside every interval; starred ones sit on the bar, the rest
// stay in the menu, and the choice is kept in this browser (localStorage jh-chart-tf-favs).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const crypto = require('node:crypto');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const LAYER = require('./fixtures/chart-tf-favs/pairs.json');
const BELOW = require('./fixtures/chart-pro-tools/pairs.json');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ENGINE = read('jh-chart-engine.js');

function kit(stored) {
  const src = ENGINE.slice(ENGINE.indexOf('  var TF_FAV_KEY='), ENGINE.indexOf('  window.jhTfFavs=tfFavs;'));
  const tfs = ENGINE.match(/var TFS = (\[\[.*?\]\]);/)[1];
  const store = new Map(stored === undefined ? [] : [['jh-chart-tf-favs', stored]]);
  const menu = { className: 'menu on', innerHTML: '' };
  const ctx = { localStorage: { getItem: (k) => (store.has(k) ? store.get(k) : null), setItem: (k, v) => store.set(k, String(v)) },
    document: { getElementById: (id) => (id === 'menu' ? menu : null), querySelectorAll: () => [] }, rendered: 0 };
  vm.runInNewContext('var TFS=' + tfs + ', tf="4h"; function renderTf(){ rendered++; } function closeMenu(){} function load(){}\n' + src +
    '\nthis.api={tfFavs:tfFavs, tfMenuHtml:tfMenuHtml};', ctx);
  return { api: ctx.api, store, menu, ctx };
}

test('the bar shows the default favourites until a choice is kept, and only real intervals', () => {
  assert.deepEqual(Array.from(kit().api.tfFavs()), ['1m', '5m', '15m', '1h', '1d', '1w', '1M', '3M']);
  assert.deepEqual(Array.from(kit(JSON.stringify(['4h', 'nope', '1d'])).api.tfFavs()), ['4h', '1d']);
  assert.deepEqual(Array.from(kit('[]').api.tfFavs()), [], 'every star taken off leaves only the current interval on the bar');
  assert.deepEqual(Array.from(kit('not json').api.tfFavs()), ['1m', '5m', '15m', '1h', '1d', '1w', '1M', '3M']);
});

test('the Interval menu lists every interval with a star, filled for the ones on the bar', () => {
  const html = kit(JSON.stringify(['4h', '1d'])).api.tfMenuHtml();
  const tfs = JSON.parse(ENGINE.match(/var TFS = (\[\[.*?\]\]);/)[1]);
  assert.equal((html.match(/data-tfm=/g) || []).length, tfs.length);
  assert.equal((html.match(/data-tfstar=/g) || []).length, tfs.length);
  assert.equal((html.match(/>★</g) || []).length, 2);
  assert.match(html, /data-tfstar='4h'[^>]*>★</);
  assert.match(html, /data-tfstar='1h'[^>]*>☆</);
  assert.match(html, /class='irow on'><button class='nm on' data-tfm='4h'>/, 'the interval on screen is marked');
});

test('the bar reads the kept favourites and the menu is wired through one place', () => {
  assert.ok(ENGINE.includes('    var TF_FAVS=tfFavs();\n'));
  assert.ok(!ENGINE.includes('var TF_FAVS=["1m","5m","15m","1h","1d","1w","1M","3M"];'));
  assert.ok(ENGINE.includes('openMenu(self, tfMenuHtml());\n      wireTfMenu();'));
  assert.ok(ENGINE.includes('localStorage.setItem(TF_FAV_KEY, JSON.stringify(fv))'));
  assert.ok(read('chart.html').includes('&ptl=20261216c&tff=20261216&'), 'chart.html fetches the new engine');
});

test('the layer is ledgered on top of the pro chart tools and comes off cleanly', () => {
  for (const f of ['jh-chart-engine.js', 'chart.html']) {
    const raw = ledger.peelProTools2(read(f), f); /* the pro tools second pass (2026-12-16) sits on this one */
    assert.equal(sha(raw), LAYER[f].after, f);
    assert.equal(sha(ledger.peelTfFavs(raw, f)), LAYER[f].before, f);
    assert.equal(LAYER[f].before, BELOW[f].after, f + ' sits on the pro chart tools');
  }
});

test('a currency pair resolves to Yahoo\'s =X name and skips the TradingView bank route', () => {
  const src = read('jh-chart-engine.js');
  const a = src.indexOf('  function resolveSym(raw, classificationOnly){'), b = src.indexOf('  function nyOffset(){');
  assert.ok(a > 0 && b > a);
  const sandbox = {window: {}, yahooSym: s => String(s).toUpperCase(), bare: s => s};
  vm.runInNewContext(src.slice(a, b) + ';this.resolveSym=resolveSym;', sandbox);
  for (const s of ['EURUSD', 'FX:EURUSD', 'OANDA:GBPJPY', 'fx_idc:usdjpy']) {
    const r = sandbox.resolveSym(s);
    assert.equal(r.fx, true, s); assert.equal(r.venue, ''); assert.equal(r.yahoo, r.ticker + '=X'); assert.match(r.ticker, /^[A-Z]{6}$/);
  }
  for (const s of ['BTCUSD', 'AAPL', 'USDUSD', 'NASDAQ:EURUSD', 'ETHUSD']) assert.notEqual(sandbox.resolveSym(s).fx, true, s);
  assert.ok(src.includes('String(sym).indexOf(":")>=0 && !rs.fx &&'), 'FX:EURUSD leaves the daily-only bank route');
});
