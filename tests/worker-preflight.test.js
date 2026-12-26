'use strict';
// A browser's preflight (OPTIONS) comes past the sign-in door unasked, because it can't carry who asks. So no route may answer one with
// content or fetch anything for it (Khalid, 2026-12-25: "No outer system should.be able to scrap it or retrieve any kind of sata from it").
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), { pathToFileURL } = require('node:url');
const FILE = path.join(__dirname, '../cloudflare/workers/justhodl-data-proxy/src/index.js'), BASE = 'https://justhodl-data-proxy.raafouis.workers.dev';
const env = { ADMIN_TOKEN: 'test-admin-secret-0123456789', USER_DATA: { async get(k) { return k === 'door:mode' ? 'on' : null; }, async put() {} } }, ctx = { waitUntil() {} };

test('with the lock on a stranger\'s preflight gets no content on any route, and every other question is refused', async (t) => {
  const real = globalThis.fetch, calls = [];
  globalThis.fetch = async (u) => { calls.push(String(u.url || u)); return new Response('{"rows":[1,2,3]}', { headers: { 'Content-Type': 'application/json' } }); };
  globalThis.caches = { default: { async match() {}, async put() {}, async delete() { return false; } } }; globalThis.__jhDoor = undefined;
  t.after(() => { globalThis.fetch = real; });
  const worker = (await import(pathToFileURL(FILE).href)).default, src = fs.readFileSync(FILE, 'utf8');
  const routes = new Set([...src.matchAll(/pathname(?: ===|\.startsWith\()\s*["'](\/[\w\/.-]*)["']/g)].map((m) => m[1]));
  for (const p of ['/', '/data/ai.json', '/quote', '/series', '/api/v1/fusion', '/api/v1/signals/SPY', '/index.html']) routes.add(p);
  assert.ok(routes.size > 25, 'the routes are read from the Worker itself: ' + routes.size);
  const ask = (p, method, headers) => worker.fetch(new Request(BASE + p + '?u=' + encodeURIComponent('https://www.customs.go.kr/x') + '&ids=SPY&id=SPY&symbol=SPY', { method, headers }), env, ctx);
  for (const p of routes) {
    const r = await ask(p, 'OPTIONS', { Origin: 'https://elsewhere.example' }), body = await r.text();
    assert.equal(body, '', p + ' answered a preflight with content'); assert.equal(r.status, 204, p + ': the watch on strangers counts any other answer');
  }
  assert.deepEqual(calls, [], 'nothing is fetched for a preflight');
  for (const m of ['GET', 'HEAD', 'POST', 'PUT', 'DELETE', 'PATCH']) for (const p of routes) if (!['/stripe-webhook', '/robots.txt'].includes(p)) assert.equal((await ask(p, m)).status, 401, m + ' ' + p);
  assert.deepEqual(calls, []);
  const ours = await ask('/' + 'gov', 'GET', { 'X-JH-Service-Token': env.ADMIN_TOKEN });
  assert.notEqual(ours.status, 401, 'our own engines still get their answer');
});
