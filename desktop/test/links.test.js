'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { classify, toSiteUrl, samePage, parseDeepLink, cleanUserAgent } = require('../src/main/links');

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
