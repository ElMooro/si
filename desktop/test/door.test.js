'use strict';
// The app's own reads and the site's sign-in (Khalid, 2026-12-23: "Yes, add a sign-in").
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Door, deviceKey, COOKIE, APP_COOKIE, KIND_COOKIE } = require('../src/main/door');
const APP = 'k'.repeat(43);
const SITE = 'https://justhodl.ai', PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev', BUCKET = 'https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com';

function make(first) {
  let changed, jar = first ? [{ name: COOKIE, value: first }] : [], signed = 0;
  const put = [];
  const ses = { cookies: { set: async (c) => { put.push(c); }, on: (_n, f) => { changed = f; }, get: async () => jar } };
  const d = new Door({ ses, site: SITE, proxy: PROXY, bucket: BUCKET, app: APP, onSignIn: () => signed++ });
  return { d, put, gone: (cause) => changed(null, { name: APP_COOKIE, value: APP }, cause, true), set: (v) => { jar = v ? [{ name: COOKIE, value: v }] : []; changed(null, { name: COOKIE, value: v || 'x' }, 'explicit', !v); }, signed: () => signed };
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
  assert.equal(d.pass(BUCKET.replace('.s3.us-east-1.', '.s3.') + '/data/search-lib/v2/manifest.json')[0], SITE + '/_door/b/data/search-lib/v2/manifest.json', 'the series search writes the bucket without its region');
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
test('the app says which app it is with every request to the site, with or without a sign-in, and never listens in on requests', async () => {
  const { d, put: all, gone, signed } = make(); await d.start();
  assert.equal(all.find((c) => c.name === KIND_COOKIE).value, 'windows', 'the site shows this app no sign-in page');
  const mine = () => all.filter((c) => c.name === APP_COOKIE), { expirationDate, ...c } = mine()[0];
  assert.deepEqual(c, { url: SITE, name: APP_COOKIE, value: APP, path: '/', secure: true, httpOnly: true, sameSite: 'lax' });
  assert.ok(expirationDate > Date.now() / 1000 + 300 * 86400);
  assert.deepEqual(d.pass(SITE + '/build-manifest.json')[1].headers, { 'X-JH-App': APP });
  gone('overwrite'); await new Promise((r) => setTimeout(r, 260)); assert.equal(mine().length, 1);
  gone('explicit'); await new Promise((r) => setTimeout(r, 260)); assert.equal(mine().length, 2);   // cleared: put back
  assert.equal(signed(), 0);
});
test('the app key is made once, kept on this computer, and locked when Windows can', () => {
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'jh-key-')), 'app-key');
  const safe = { isEncryptionAvailable: () => true, encryptString: (t) => Buffer.from('L' + Buffer.from(t).toString('hex')), decryptString: (b) => Buffer.from(b.toString().slice(1), 'hex').toString() };
  const a = deviceKey(file, safe);
  assert.match(a, /^[A-Za-z0-9_-]{43}$/);
  assert.ok(!fs.readFileSync(file, 'utf8').includes(a));
  assert.equal(deviceKey(file, safe), a);
  fs.writeFileSync(file, 'damaged');
  const b = deviceKey(file, { isEncryptionAvailable: () => false, decryptString: () => { throw new Error('no'); } });
  assert.notEqual(b, a); assert.equal(deviceKey(file, null), b);
});
test('a question to the door: the pages\' session keeps the cookie; if it did not, it is put by hand', async () => {
  const { d, put } = make(); await d.start();
  const yes = (set) => async (u, o) => { yes.last = [u, o]; return new Response(JSON.stringify({ linked: true }), { status: 200, headers: set ? { 'Set-Cookie': COOKIE + '=new.sig; Path=/; HttpOnly' } : {} }); };
  const r = await d.post('/_door/link/open', { name: 'PC' }, { fetch: yes(false), node: yes(true) });
  assert.equal(r.body.linked, true); assert.equal(put.at(-1).name, COOKIE); assert.equal(put.at(-1).value, 'new.sig'); assert.equal(yes.last[1].headers['X-JH-App'], APP); assert.equal(yes.last[0], SITE + '/_door/link/open');
  let twice = 0; await d.post('/_door/code/check', {}, { fetch: async () => { twice++; return new Response('{}'); }, node: async () => { twice++; return new Response('{}'); } }); assert.equal(twice, 1, 'a code works once');
});
