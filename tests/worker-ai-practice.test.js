// Khalid, 2026-12-27: "keep training my model ... 24 hours a day non stop", "just have it run hard i have a few laptops". The desk lends
// each problem to one computer, keeps every delivery of answers, and answers his own account and our service only.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');
const ROOT = path.join(__dirname, '..'), SRC = path.join(ROOT, 'cloudflare/workers/justhodl-data-proxy/src/ai-practice.js');
const load = async () => import('data:text/javascript;base64,' + Buffer.from(fs.readFileSync(SRC, 'utf8')).toString('base64'));
const kv = () => { const m = new Map(); return { m, get: async (k) => (m.has(k) ? m.get(k) : null), put: async (k, v) => { m.set(k, v); }, delete: async (k) => { m.delete(k); }, list: async ({ prefix }) => ({ keys: [...m.keys()].filter((k) => k.startsWith(prefix)).sort().map((name) => ({ name })), list_complete: true }) }; };
async function ask(env, method, body, { role = 'owner', q = '', now = () => 1000000 } = {}) {
  const m = await load(), r = await m.aiPractice({ method, body: JSON.stringify(body) }, env, new URL('https://x.test/owner-api/ai-practice' + q), { resolveIdentity: async () => ({ role }), corsHeaders: () => ({}), bodyOf: async (x, n) => (x.body.length > n ? null : x.body), now });
  return { status: r.status, doc: JSON.parse(await r.text()), cache: r.headers.get('Cache-Control') };
}
const A = 'aaaaaaaaaaaa', B = 'bbbbbbbbbbbb', units = Array.from({ length: 10 }, (_, i) => ({ u: 'p-' + i, prompt: 'write ' + i, most: 50 })), me = (pc, x = {}, name = pc) => ({ pc, answers: [], want: 0, drop: [], computer: { name, on: true, speed: 9.5, today: 3 }, ...x });
const desk = async (auto = false) => { const env = { USER_DATA: kv() }; await ask(env, 'PUT', { packet: { id: 'k1', auto, units } }, { role: 'service' }); return env; };

test('only his account and our service; his computers can\'t read the answers or change the problems', async () => {
  const env = await desk();
  for (const [role, code] of [['anon', 401], ['user', 403]]) for (const m of ['GET', 'PUT']) { const r = await ask(env, m, me(A), { role }); assert.equal(r.status, code); assert.match(r.cache, /no-store/); }
  assert.equal((await ask(env, 'GET', null, { q: '?answers=1' })).status, 403); assert.equal((await ask(env, 'PUT', { packet: { id: 'x', units: [] } })).status, 403); assert.equal((await ask(env, 'PUT', { taken: [] })).status, 403);
  assert.equal((await ask(env, 'PUT', me('../x'))).status, 400);
});
test('two computers never get the same problem; what one hands back goes to the other; a day later a forgotten one is lent again', async () => {
  const env = await desk(), a = await ask(env, 'PUT', me(A, { want: 6 })), b = await ask(env, 'PUT', me(B, { want: 6 }));
  assert.equal(a.doc.units.length, 6); assert.equal(b.doc.units.length, 4); assert.equal(new Set([...a.doc.units, ...b.doc.units].map((u) => u.u)).size, 10);
  await ask(env, 'PUT', me(B, { drop: ['p-0'] })); assert.equal((await ask(env, 'PUT', me(B, { want: 5 }))).doc.units.length, 0, 'only the one that has it can hand it back');
  await ask(env, 'PUT', me(A, { drop: ['p-0', 'p-1'] })); assert.deepEqual((await ask(env, 'PUT', me(B, { want: 5 }))).doc.units.map((u) => u.u), ['p-0', 'p-1']);
  assert.equal((await ask(env, 'PUT', me(B, { want: 20 }), { now: () => 1000000 + 25 * 3600000 })).doc.units.length, 10);
});
test('answers are kept apart until our service took them, and an answered problem is not lent again', async () => {
  const env = await desk(); await ask(env, 'PUT', me(A, { want: 2 })); await ask(env, 'PUT', me(B, { want: 2 }));
  await ask(env, 'PUT', me(A, { answers: [{ u: 'p-0', text: 'one', tokens: 5, ms: 900 }, { u: '<x>', text: 'no' }] })); await ask(env, 'PUT', me(B, { answers: [{ u: 'p-2', text: 'two' }] }));
  const got = (await ask(env, 'GET', null, { role: 'service', q: '?answers=1' })).doc; assert.deepEqual(got.answers.map((x) => [x.pc, x.answers.map((y) => y.text)]).sort(), [[A, ['one']], [B, ['two']]]);
  const later = await ask(env, 'PUT', me(A, { want: 50 }), { now: () => 1000000 + 48 * 3600000 }); assert.ok(!later.doc.units.some((u) => ['p-0', 'p-2'].includes(u.u)));
  await ask(env, 'PUT', { taken: [got.answers[0].key, 'aipr:packet'] }, { role: 'service' }); assert.ok(env.USER_DATA.m.has('aipr:packet')); assert.equal((await ask(env, 'GET', null, { role: 'service', q: '?answers=1' })).doc.answers.length, 1);
});
test('his word starts one computer; the next ones wait for their own switch, and all are listed by name', async () => {
  const env = await desk(true); assert.equal((await ask(env, 'PUT', me(A, {}, 'Office'))).doc.auto, true); const b = await ask(env, 'PUT', me(B, {}, 'Kitchen <b>')); assert.equal(b.doc.auto, false); assert.equal((await ask(env, 'PUT', me(A, {}, 'Office'))).doc.auto, true);
  assert.deepEqual(b.doc.computers.map((c) => c.name).sort(), ['Kitchen  b', 'Office']); assert.equal(b.doc.computers[0].speed, 9.5);
  const off = await desk(false); assert.equal((await ask(off, 'PUT', me(A))).doc.auto, false);
});
test('our service can play a computer to test the way; it is in no list, never the first, and gives its problems back soon', async () => {
  const env = await desk(true), T = 'ffffffff0001', r = await ask(env, 'PUT', me(T, { want: 3 }), { role: 'service' }); assert.equal(r.doc.units.length, 3); assert.equal(r.doc.auto, false); assert.deepEqual(r.doc.computers, []); assert.ok(!env.USER_DATA.m.has('aipr:first'));
  assert.equal((await ask(env, 'PUT', me(T))).status, 400, 'not for a computer of his'); assert.equal((await ask(env, 'PUT', me(A), { role: 'service' })).status, 400, 'and our service plays no other');
  assert.equal((await ask(env, 'PUT', me(A, { want: 20 }), { now: () => 1000000 + 41 * 60000 })).doc.units.length, 10);
});
test('a version of itself that won goes to his computers; anything that is not from his own store does not', async () => {
  const v = { name: 'round 2', sha256: 'ab'.repeat(32), size: 81000000, url: 'https://justhodl-ai-1.s3.amazonaws.com/code-ai/versions/2/version.gguf?X=1' }, env = await desk(), lay = (version) => ask(env, 'PUT', { packet: { id: 'k2', units, version } }, { role: 'service' });
  assert.equal((await ask(env, 'PUT', me(A))).doc.version, null); await lay(v); assert.deepEqual((await ask(env, 'PUT', me(A))).doc.version, v); assert.equal((await ask(env, 'GET', null, { role: 'service' })).doc.packet.version, 'round 2');
  for (const bad of [{ ...v, url: 'https://evil.test/code-ai/versions/2' }, { ...v, name: '<b>' }, { ...v, sha256: '' }, 'x', null]) { await lay(bad); assert.equal((await ask(env, 'PUT', me(A))).doc.version, null); }
});
test('the Worker change is ledgered in both preservation chains', () => {
  const hash = (s) => crypto.createHash('sha256').update(s).digest('hex'), H = require('./helpers/worker-userstore-preservation.cjs'), t = require('./fixtures/worker-ai-practice/transition.json'), raw = fs.readFileSync(path.join(ROOT, t.path), 'utf8');
  assert.equal(hash(H.peelShortRange(raw, t.path)), t.after_sha256); assert.equal(hash(H.peelAiPractice(raw, t.path)), t.before_sha256);
  assert.match(fs.readFileSync(path.join(__dirname, 'deployment/worker_userstore_preservation.py'), 'utf8'), /raw = peel_ai_practice\(raw, file\)/);
});
