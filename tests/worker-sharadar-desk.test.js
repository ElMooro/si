// Khalid, 2026-12-24 01:57 UTC: "Make sure you put an icon for sharadar under go so i can review its data". The figures are licensed to
// him for personal use: the route behind the page answers his own signed-in account and nobody else, lock on or off.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');
const ROOT = path.join(__dirname, '..'), SRC = path.join(ROOT, 'cloudflare/workers/justhodl-data-proxy/src/sharadar-desk.js');
const load = async () => import('data:text/javascript;base64,' + Buffer.from(fs.readFileSync(SRC, 'utf8')).toString('base64'));
const cors = () => ({ 'Access-Control-Allow-Origin': '*' });
async function ask(role, p, method = 'GET', env = { ADMIN_TOKEN: 'svc' }) {
  const m = await load(), seen = [];
  const r = await m.sharadarDesk({ method }, env, new URL('https://x.test' + p), {
    resolveIdentity: async () => ({ role }), corsHeaders: cors,
    fetcher: async (u, o) => { seen.push([u, o]); return new Response('{"ok":true}', { status: 200, headers: { 'Cache-Control': 'public, max-age=60' } }); } });
  return { status: r.status, headers: r.headers, body: await r.text(), seen };
}
test('nobody but the owner and our own service gets a row, and the engine is not even asked', async () => {
  for (const [role, code] of [['anon', 401], ['user', 403], ['', 403]]) {
    const r = await ask(role, '/owner-api/sharadar/board');
    assert.equal(r.status, code); assert.equal(r.seen.length, 0); assert.match(r.headers.get('Cache-Control'), /private, no-store/);
  }
  assert.equal((await ask('owner', '/owner-api/sharadar/board', 'POST')).status, 405);
  assert.equal((await ask('owner', '/owner-api/sharadar/board', 'GET', {})).status, 503);
});
test('the owner is answered, never cached, and only the desk\'s own words go through', async () => {
  const r = await ask('owner', '/owner-api/sharadar/ticker?t=BRK.B&part=prices&x=1');
  assert.equal(r.status, 200); assert.equal(r.headers.get('Cache-Control'), 'private, no-store'); assert.equal(r.headers.get('Vary'), 'Authorization');
  assert.match(r.seen[0][0], /^https:\/\/[a-z0-9]+\.lambda-url\.us-east-1\.on\.aws\/ticker\?t=BRK\.B&part=prices$/);
  assert.equal(r.seen[0][1].headers['X-JH-Service-Token'], 'svc');
  assert.equal((await ask('owner', '/owner-api/sharadar/ticker?t=A%2F..&part=prices')).status, 400);
  assert.equal((await ask('owner', '/owner-api/sharadar/other')).status, 404);
  assert.equal((await ask('owner', '/owner-api/sharadar/constructor')).status, 404);
});
test('the question goes out in a way Cloudflare accepts, and a redirect is never followed with the token', async () => {
  const m = await load(), go = (answer) => m.sharadarDesk({ method: 'GET' }, { ADMIN_TOKEN: 'svc' }, new URL('https://x.test/owner-api/sharadar/board'), {
    resolveIdentity: async () => ({ role: 'owner' }), corsHeaders: cors,
    fetcher: async (u, o) => { if (!['follow', 'manual'].includes(o.redirect)) throw new TypeError('Invalid redirect value'); return answer; } });
  assert.equal((await go(new Response('{}', { status: 200 }))).status, 200);
  assert.equal((await go(new Response(null, { status: 302, headers: { Location: 'https://elsewhere.test' } }))).status, 503);
});
test('the Worker change is three ledgered hunks and both preservation chains know it', () => {
  const hash = (s) => crypto.createHash('sha256').update(s).digest('hex'), H = require('./helpers/worker-userstore-preservation.cjs');
  const t = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/worker-sharadar-desk/transition.json'), 'utf8'));
  const raw = H.peelOwnerSession(fs.readFileSync(path.join(ROOT, t.path), 'utf8'), t.path);   // the newer layer first
  assert.equal(hash(raw), t.after_sha256); assert.equal(t.replacements.length, 3);
  assert.equal(hash(H.peelSharadarDesk(raw, t.path)), t.before_sha256);
  assert.match(fs.readFileSync(path.join(__dirname, 'deployment/worker_userstore_preservation.py'), 'utf8'), /peel_sharadar_desk\(raw, file\)/);
  const at = raw.indexOf("startsWith('/owner-api/sharadar/')"), older = raw.indexOf("startsWith('/owner-api/'))");
  assert.ok(at > 0 && at < older, 'asked before the older owner route');
  assert.doesNotMatch(raw, /redirect: 'error'/, 'Cloudflare throws on it, so the route would answer 503 to its owner');
});
