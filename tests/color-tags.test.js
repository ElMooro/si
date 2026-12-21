// Colour tags (Khalid 2026-12-21): "In Economic calendar i should be able to color tag anyone i want also i should be able
// to see all the tickers and data based on color tag. For ex: i should have a watchlist that have everything i tagged red".
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8');
const T = require('../jh-color-tags.js');
const desk = require('../desktop/src/main/colortags.js');

test('a release keeps one key across months and both calendars', () => {
  assert.strictEqual(T.eventKey('US', 'CPI (YoY) (Nov)'), 'e:US|cpi (yoy)');
  assert.strictEqual(T.eventKey('us', 'CPI (YoY)  (Dec)'), T.eventKey('US', 'CPI (YoY) (Nov)'));
  assert.strictEqual(T.eventKey('EU', 'GDP Growth Rate QoQ (Q3)'), 'e:EU|gdp growth rate qoq');
  for (const [c, t] of [['US', 'Nonfarm Payrolls (Dec)'], ['JP', 'BoJ Interest Rate Decision'], ['GB', 'CPI (MoM) (Nov/2026)'], ['CN', 'Industrial Production YoY (Q4 2026)']]) {
    assert.strictEqual(desk.eventKey(c, t), T.eventKey(c, t), t);   // the Windows app tags the same release the site does
  }
});

test('tagging a release tags it and puts its chart series in that colour list', () => {
  let D = T.tagDoc(null, { k: 'e', country: 'US', title: 'CPI (YoY) (Nov)', sym: 'FRED:CPIAUCSL', what: 'US CPI' }, 'red', 1000);
  assert.strictEqual(T.eventColor(D, 'US', 'CPI (YoY) (Dec)'), 'red');
  assert.strictEqual(D.flags['FRED:CPIAUCSL'], 'red');
  const L = T.byColor(D, 'red');
  assert.deepStrictEqual(L.tickers, ['FRED:CPIAUCSL']);
  assert.strictEqual(L.events.length, 1);
  assert.strictEqual(T.counts(D).red.total, 2);
  // removing the release tag clears the series only while it still has that colour
  D = T.tagDoc(D, { k: 'e', country: 'US', title: 'CPI (YoY)', sym: 'FRED:CPIAUCSL' }, '', 2000);
  assert.strictEqual(T.eventColor(D, 'US', 'CPI (YoY)'), '');
  assert.ok(!D.flags['FRED:CPIAUCSL']);
  D = T.tagDoc(D, { k: 'e', country: 'US', title: 'CPI (YoY)', sym: 'FRED:CPIAUCSL' }, 'red', 3000);
  D = T.tagDoc(D, { k: 't', sym: 'FRED:CPIAUCSL' }, 'blue', 4000);
  D = T.tagDoc(D, { k: 'e', country: 'US', title: 'CPI (YoY)', sym: 'FRED:CPIAUCSL' }, '', 5000);
  assert.strictEqual(D.flags['FRED:CPIAUCSL'], 'blue');
  // an unknown colour never lands
  D = T.tagDoc(D, { k: 't', sym: 'AAPL' }, 'mauve', 6000);
  assert.ok(!D.flags.AAPL);
});

test('two devices merge tag by tag, newest wins, a removed tag stays removed', () => {
  const lists = { a: { id: 'a', name: 'Mine', items: ['SPY'] } };
  const phone = { v: 1, lists, order: ['a'], flags: { NVDA: 'red' }, ctags: { 't:NVDA': { c: 'red', at: 10, k: 't', s: 'NVDA' }, 'e:US|cpi': { c: 'red', at: 10, k: 'e', l: 'CPI' } }, updated: 10 };
  const pc = { v: 1, lists: { b: { id: 'b', name: 'Newer lists', items: ['QQQ'] } }, order: ['b'], flags: { AAPL: 'green' },
    ctags: { 't:AAPL': { c: 'green', at: 20, k: 't', s: 'AAPL' }, 'e:US|cpi': { c: '', at: 30, k: 'e' } }, updated: 30 };
  const m = T.mergeDocs(phone, pc);
  assert.deepStrictEqual(Object.keys(m.lists), ['b']);            // the newer copy's lists stay
  assert.strictEqual(m.flags.NVDA, 'red');                         // the phone's tag joins
  assert.strictEqual(m.flags.AAPL, 'green');
  assert.strictEqual(T.eventColor(m, 'US', 'CPI'), '');            // removed on the PC after the phone tagged it
  const again = T.mergeDocs(m, phone);
  assert.strictEqual(T.eventColor(again, 'US', 'CPI'), '');
  assert.strictEqual(T.mergeDocs(phone, pc, { base: 'a' }).lists.a.name, 'Mine');
});

test('a colour watchlist puts the S&P 500 first, then the leaders', () => {
  const chg = { AAPL: 1.2, NVDA: 3.4, SPY: -0.5, TSLA: null, XOM: -2 };
  assert.deepStrictEqual(T.leadersFirst(['XOM', 'TSLA', 'AAPL', 'SPY', 'NVDA'], (s) => chg[s]), ['SPY', 'NVDA', 'AAPL', 'XOM', 'TSLA']);
});

test('the chart watchlist logs, merges and accepts the tags', () => {
  const s = read('jh-tv-watchlist.js');
  assert.ok(s.includes('/jh-color-tags.js?v='), 'loads the tag module');
  assert.match(s, /function logFlags\(\)/);
  assert.match(s, /function joinTags\(base, other\)/);
  assert.match(s, /addEventListener\("storage"/);
  assert.match(s, /colorTag: function \(mut\)/);
  assert.match(s, /wl=flag:/);
  assert.match(s, /applyDoc\(joinTags\(cloud, cached \|\| device\)\)/);
});

test('the economic calendar page tags every release and shows each colour as a watchlist', () => {
  const h = read('econ-calendar.html');
  assert.ok(h.includes('<script src="/jh-color-tags.js?v='));
  assert.ok(h.indexOf('/jh-color-tags.js') < h.indexOf('const S3='), 'module loads before the page script');
  for (const k of ['function tagDot(', 'function tagBar(', 'function colorList(', 'leadersFirst(', '/quote?ids=', 'data-openwl', 'Tagged only', 'cwl-m', 'cwl-e', 'data-jh-own-order'])
    assert.ok(h.includes(k), k);
  assert.ok((h.match(/tagDot\(e\)/g) || []).length >= 3, 'upcoming, recent and the colour list');
});

test('the Windows app only passes clean tags to the chart page', () => {
  assert.deepStrictEqual(desk.cleanItem({ k: 'e', country: 'US', title: 'CPI', sym: 'FRED:CPIAUCSL', what: 'US CPI' }), { k: 'e', country: 'US', title: 'CPI', sym: 'FRED:CPIAUCSL', what: 'US CPI' });
  assert.deepStrictEqual(desk.cleanItem({ k: 't', sym: 'NVDA' }), { k: 't', sym: 'NVDA' });
  assert.strictEqual(desk.cleanItem({ k: 't', sym: 'x");alert(1)//' }), null);
  assert.strictEqual(desk.cleanItem({ k: 'e', title: '' }), null);
  assert.strictEqual(desk.cleanColor('red'), 'red');
  assert.strictEqual(desk.cleanColor(''), '');
  assert.strictEqual(desk.cleanColor('mauve'), null);
  assert.deepStrictEqual(desk.COLORS, T.COLORS.map((c) => c[0]));
  assert.ok(desk.jsSet({ k: 't', sym: 'NVDA' }, 'red').includes('JHColorTags.set({"k":"t","sym":"NVDA"},"red")'));
});
