import test from 'node:test';
import assert from 'node:assert/strict';
import { KEY, signed } from '../ui/src/lib/bundle.js';

test('screens count only with a signature that fits', async () => {
  const s = globalThis.crypto.subtle, pair = await s.generateKey({ name: 'RSASSA-PKCS1-v1_5', modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: 'SHA-256' }, true, ['sign', 'verify']);
  const key = Buffer.from(await s.exportKey('spki', pair.publicKey)).toString('base64'), bytes = new TextEncoder().encode('{"app.js":"eA=="}');
  const sig = Buffer.from(await s.sign('RSASSA-PKCS1-v1_5', pair.privateKey, bytes)).toString('base64');
  assert.equal(await signed(bytes, sig, key), true);
  assert.equal(await signed(new TextEncoder().encode('{"app.js":"eQ=="}'), sig, key), false);
  assert.equal(await signed(bytes, sig), false);
});
test('the key is the one the published screens are signed with', async (t) => {
  const at = 'https://justhodl-dashboard-live.s3.amazonaws.com/', r = await fetch(at + 'data/desktop/phone/latest.json').catch(() => null);
  if (!r || r.status !== 200) return t.skip('the published note is not open to this machine');
  const { ui } = await r.json(), b = await (await fetch(at + ui.url)).arrayBuffer();
  assert.equal(await signed(b, ui.sig, KEY), true);
});
