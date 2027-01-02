'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { classify, decide, toSiteUrl, samePage, parseDeepLink, cleanUserAgent, chartState, cleanSymbol, looksLikeTicker, chartUrl } = require('../src/main/links');

test('site pages stay in the app, other sites go to the browser', () => {
  assert.equal(classify('https://justhodl.ai/chart.html'), 'app');
  assert.equal(classify('https://www.justhodl.ai/x.html'), 'app');
  assert.equal(classify('https://justhodl-data-proxy.raafouis.workers.dev/data/x.json'), 'app');
  assert.equal(classify('https://abc.supabase.co/auth/v1/authorize'), 'auth');
  assert.equal(classify('https://accounts.google.com/o/oauth2'), 'auth');
  assert.equal(classify('https://www.sec.gov/'), 'external');
  assert.equal(classify('https://justhodl.ai.evil.com/'), 'external');
  assert.equal(classify('https://evil-justhodl.ai/'), 'external');
  assert.equal(classify('mailto:a@b.c'), 'external');
  assert.equal(classify('javascript:alert(1)'), 'blocked');
  assert.equal(classify('not a url'), 'blocked');
});

test('X stays in the app, in a tab that lets nothing else in', () => {
  for (const u of ['https://x.com/federalreserve', 'https://x.com/intent/tweet?text=a', 'https://twitter.com/ecb', 'https://mobile.x.com/']) assert.equal(classify(u), 'x', u);
  for (const u of ['http://x.com/', 'https://x.com:8443/', 'https://x.com.evil.com/', 'https://evilx.com/', 'https://x.com@evil.com/', 'https://me@x.com/']) assert.notEqual(classify(u), 'x', u);
  // from our own pages
  assert.equal(decide(false, 'https://x.com/search?q=%24NVDA', 'window'), 'tab');
  assert.equal(decide(false, 'https://x.com/ecb', 'here'), 'tab');
  assert.equal(decide(false, 'https://justhodl.ai/chart.html', 'window'), 'tab');
  assert.equal(decide(false, 'https://justhodl.ai/chart.html', 'here'), 'stay');
  for (const how of ['here', 'window']) for (const u of ['https://accounts.google.com/o/oauth2', 'https://abc.supabase.co/auth/v1/authorize?provider=google', 'https://www.facebook.com/login']) assert.equal(decide(false, u, how), 'link', 'no sign-in page opens in the app');
  assert.equal(decide(false, 'https://www.sec.gov/', 'window'), 'browser');
  assert.equal(decide(false, 'javascript:alert(1)', 'here'), 'deny');
  // from X's tab
  assert.equal(decide(true, 'https://x.com/i/lists/1', 'here'), 'stay');
  assert.equal(decide(true, 'https://x.com/i/lists/1', 'window'), 'tab');
  assert.equal(decide(true, 'https://t.co/abc', 'window'), 'browser');
  assert.equal(decide(true, 'https://justhodl.ai/chart.html', 'here'), 'browser');
  assert.equal(decide(true, 'https://justhodl.ai/chart.html', 'window'), 'browser');
  assert.equal(decide(true, 'https://abc.supabase.co/auth/v1/authorize', 'here'), 'browser');
  assert.equal(decide(true, 'https://accounts.google.com/gsi/select', 'window'), 'popup');
  assert.equal(decide(true, 'about:blank', 'window'), 'popup');
  for (const u of ['about:blank', 'file:///C:/x.html', 'data:text/html,x', 'blob:https://x.com/1', 'javascript:alert(1)', 'http://accounts.google.com/']) assert.notEqual(decide(true, u, 'here'), 'stay', u);
  for (const u of ['file:///C:/x.html', 'data:text/html,x', 'justhodl://open/x.html', 'ms-settings:x']) assert.equal(decide(true, u, 'window'), 'deny', u);
});

test('paths become site URLs', () => {
  assert.equal(toSiteUrl('/plumbing.html'), 'https://justhodl.ai/plumbing.html');
  assert.equal(toSiteUrl('plumbing.html'), 'https://justhodl.ai/plumbing.html');
  assert.equal(toSiteUrl('https://justhodl.ai/a?b=1'), 'https://justhodl.ai/a?b=1');
});

test('same page ignores the query', () => {
  assert.ok(samePage('https://justhodl.ai/x.html?t=1', 'https://justhodl.ai/x.html'));
  assert.ok(!samePage('https://justhodl.ai/x.html', 'https://justhodl.ai/y.html'));
});

test('justhodl:// links', () => {
  assert.deepEqual(parseDeepLink('justhodl://desk/plumbing'), { type: 'desk', key: 'plumbing' });
  assert.deepEqual(parseDeepLink('justhodl://open/bonds.html'), { type: 'page', url: 'https://justhodl.ai/bonds.html' });
  assert.ok(parseDeepLink('justhodl://open/../../etc').url.startsWith('https://justhodl.ai/'));
  assert.equal(parseDeepLink('https://justhodl.ai/'), null);
  assert.equal(parseDeepLink('justhodl://desk/<script>'), null);
});

test('user agent loses Electron and the app name', () => {
  const ua = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) JustHodl AI/2.0.1 Chrome/140.0.0.0 Electron/45.7.0 Safari/537.36';
  const out = cleanUserAgent(ua);
  assert.ok(!/Electron/.test(out) && !/JustHodl/.test(out), out);
  assert.ok(/Chrome\/140/.test(out) && /Safari\/537\.36$/.test(out), out);
});

test('chart tabs: a chart URL carries its ticker and interval, and back', () => {
  assert.deepEqual(chartState('https://justhodl.ai/chart.html#s=NVDA&tf=1h'), { symbol: 'NVDA', tf: '1h' });
  assert.deepEqual(chartState('https://justhodl.ai/chart.html?s=brk.b'), { symbol: 'BRK.B', tf: '' });
  assert.deepEqual(chartState('https://justhodl.ai/chart.html'), { symbol: '', tf: '' });
  assert.equal(chartState('https://justhodl.ai/bonds.html#s=NVDA'), null);
  assert.equal(chartUrl('nvda', '1D'), 'https://justhodl.ai/chart.html#s=NVDA&tf=1D');
  assert.equal(chartUrl('', ''), 'https://justhodl.ai/chart.html');
  assert.deepEqual(chartState(chartUrl('BTC-USD', '4h')), { symbol: 'BTC-USD', tf: '4h' });
});

test('only ticker-shaped text becomes a chart', () => {
  for (const t of ['NVDA', 'brk.b', 'BTC-USD', 'ES=F', '^VIX', 'NASDAQ:AAPL', 'FRED:DGS10']) assert.ok(looksLikeTicker(t), t);
  for (const t of ['bond desk', 'liquidity plumbing', '', 'a b']) assert.ok(!looksLikeTicker(t), t);
  assert.equal(cleanSymbol(' nvda '), 'NVDA');
  assert.equal(cleanSymbol('<script>'), '');
  assert.equal(cleanSymbol('javascript:alert(1)'), '');
});

test('justhodl://chart/NVDA opens a chart tab', () => {
  assert.deepEqual(parseDeepLink('justhodl://chart/NVDA'), { type: 'chart', symbol: 'NVDA' });
});
