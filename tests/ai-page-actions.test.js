// Khalid, 2026-12-24 04:22 UTC: "Repair it" (the AI page's sign-in). Its buttons can start paid work, so a press is sent once.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const ROOT = path.join(__dirname, '..'), page = fs.readFileSync(path.join(ROOT, 'ai.html'), 'utf8');
const src = page.slice(page.indexOf('  function nonce()'), page.indexOf('  async function act('));
function api(answers) {
  const seen = [];
  const box = { crypto: globalThis.crypto, Uint8Array, Date, JSON, Object, String, Array, PROXY: 'https://one.test', PROXY_FALLBACK: 'https://two.test', authHdr: async () => ({ Authorization: 'Bearer t' }),
    fetch: async (u, o) => { seen.push([u, o]); const a = answers[seen.length - 1]; if (a instanceof Error) throw a; return { status: a[0], text: async () => JSON.stringify(a[1]) }; } };
  vm.runInNewContext(src + '\nthis.api = api;', box);
  return { api: box.api, seen };
}
test('an action carries a one-time number and the time, only to the address that asks for them', async () => {
  const x = api([[503, { error: 'busy' }], [200, { ok: true }]]), r = await x.api('/deploy', { a: 1 });
  assert.equal(r.status, 200);
  assert.match(x.seen[0][1].headers['X-Request-Nonce'], /^[0-9a-f]{32}$/); assert.match(x.seen[0][1].headers['X-Request-Timestamp'], /^\d{13}$/);
  assert.equal(x.seen[1][1].headers['X-Request-Nonce'], undefined);
});
test('an action with a lost answer is never sent twice; a reading may be', async () => {
  for (const bad of [[502, { error: 'x' }], new Error('dropped')]) {
    const x = api([bad, [200, { ok: true }]]), r = await x.api('/train/classifier', {});
    assert.equal(x.seen.length, 1); assert.match(r.json.error, /before you press again/);
    const y = api([bad, [200, { ok: true }]]);
    assert.equal((await y.api('/inventory', null, 'GET')).status, 200); assert.equal(y.seen[0][1].headers['X-Request-Nonce'], undefined);
  }
});
test('every action on the page is a route the sign-in service knows', () => {
  const worker = fs.readFileSync(path.join(ROOT, 'cloudflare/workers/justhodl-ai-proxy/src/index.js'), 'utf8');
  const acts = [...page.matchAll(/act\((?:"[^"]*"|[^,]*), "(\/[a-z\/-]+)"/g)].map(m => m[1]);
  assert.ok(acts.length >= 14, String(acts.length));
  for (const a of acts) assert.ok(worker.includes("['POST " + a + "',"), a);
});
