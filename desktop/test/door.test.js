'use strict';
// The app's own reads and the site's sign-in (Khalid, 2026-12-23: "Yes, add a sign-in").
const test = require('node:test');
const assert = require('node:assert');
const { Door, COOKIE } = require('../src/main/door');
const SITE = 'https://justhodl.ai', PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev', BUCKET = 'https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com';

function make(first) {
  let changed, jar = first ? [{ name: COOKIE, value: first }] : [], signed = 0;
  const ses = { cookies: { on: (_n, f) => { changed = f; }, get: async () => jar } };
  const d = new Door({ ses, site: SITE, proxy: PROXY, bucket: BUCKET, onSignIn: () => signed++ });
  return { d, set: (v) => { jar = v ? [{ name: COOKIE, value: v }] : []; changed(null, { name: COOKIE, value: v || 'x' }, 'explicit', !v); }, signed: () => signed };
}
test('without a sign-in a read goes where it always went', async () => {
  const { d } = make(); await d.start();
  const o = { cache: 'no-store' };
  assert.deepEqual(d.pass(BUCKET + '/data/a.json?t=1', o), [BUCKET + '/data/a.json?t=1', o]);
});
test('signed in: the bucket, the proxy and the site are read through the door with the cookie', async () => {
  const { d, set, signed } = make(); await d.start(); set('abc.def');
  assert.equal(signed(), 1);
  assert.equal(d.pass(BUCKET + '/data/a.json?t=1')[0], SITE + '/_door/b/data/a.json?t=1');
  assert.equal(d.pass(PROXY + '/quotes?tickers=SPY')[0], SITE + '/_door/p/quotes?tickers=SPY');
  assert.equal(d.pass(SITE + '/build-manifest.json')[0], SITE + '/build-manifest.json');
  assert.equal(d.pass(SITE + '/build-manifest.json', { headers: { A: '1' } })[1].headers.Cookie, COOKIE + '=abc.def');
});
test('the cookie goes to nobody else, and the update feed stays open', async () => {
  const { d } = make('abc.def'); await d.start();
  for (const u of ['https://example.com/x', 'https://justhodl.ai.evil.example/x', BUCKET + '.evil.example/x', BUCKET + '/data/desktop/latest.yml', BUCKET + '/data/desktop/JustHodl-Setup-2.0.1.exe']) {
    assert.deepEqual(d.pass(u, undefined), [u, undefined], u);
  }
});
test('signing out goes back to asking without a cookie', async () => {
  const { d, set } = make('abc.def'); await d.start(); set('');
  assert.equal(d.pass(BUCKET + '/data/a.json')[0], BUCKET + '/data/a.json');
});
