'use strict';
// OwnerLine asks past the pages first, and the page only when that fails (a chart tab that stops answering must not stop saves)
const test = require('node:test');
const assert = require('node:assert');
const { OwnerLine } = require('../src/main/ownerline');

const token = () => ({ access_token: 'tok', expires_at: Date.now() / 1000 + 3600 });

test('asks by itself first and does not touch the page when that works', async () => {
  let pageAsked = 0; const seen = [];
  const line = new OwnerLine({ path: '/owner-api/ai-practice', session: async () => token(), exec: async () => { pageAsked++; return { ok: true, status: 200 }; },
    direct: async (m, b, t, p) => { seen.push([m, b, t, p]); return { ok: true, status: 200, doc: { got: 1 } }; } });
  const r = await line.ask('PUT', { a: 1 });
  assert.deepStrictEqual(r.doc, { got: 1 });
  assert.strictEqual(pageAsked, 0);
  assert.deepStrictEqual(seen[0], ['PUT', { a: 1 }, 'tok', '/owner-api/ai-practice']);
});

test('falls back to the page when the direct ask fails or the service errs', async () => {
  let pageAsked = 0;
  const line = new OwnerLine({ path: '/brain?videos=1', session: async () => token(), exec: async () => { pageAsked++; return { ok: true, status: 200, doc: 'page' }; },
    direct: async () => { throw new Error('network'); } });
  assert.strictEqual((await line.ask('GET')).doc, 'page');
  const line2 = new OwnerLine({ path: '/brain?videos=1', session: async () => token(), exec: async () => { pageAsked++; return { ok: true, status: 200, doc: 'page' }; },
    direct: async () => ({ ok: false, status: 503 }) });
  assert.strictEqual((await line2.ask('GET')).doc, 'page');
  assert.strictEqual(pageAsked, 2);
});

test('a refused answer that is not about the sign-in is returned as it is', async () => {
  let pageAsked = 0;
  const line = new OwnerLine({ path: '/x', session: async () => token(), exec: async () => { pageAsked++; return null; }, direct: async () => ({ ok: false, status: 409, doc: { why: 'dup' } }) });
  assert.strictEqual((await line.ask('PUT', {})).status, 409);
  assert.strictEqual(pageAsked, 0);
});

test('without a sign-in from the door the page is asked, as before', async () => {
  let directAsked = 0;
  const line = new OwnerLine({ path: '/x', session: async () => null, exec: async () => ({ ok: true, status: 200, doc: 'page' }), direct: async () => { directAsked++; return { ok: true, status: 200 }; } });
  assert.strictEqual((await line.ask('GET')).doc, 'page');
  assert.strictEqual(directAsked, 0);
});

test('without direct it behaves as before', async () => {
  const line = new OwnerLine({ path: '/x', exec: async () => ({ ok: true, status: 200, doc: 'page' }) });
  assert.strictEqual((await line.ask('GET')).doc, 'page');
});
