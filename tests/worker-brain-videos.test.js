// Khalid, 2026-12-27: "in brain when i type in a youtube url: it should extract the audio in writing from that video and allow me to
// copy it and it should be added automatically to my brain notes and help train my ai". The words are kept as private as his notes,
// once per video, marked as somebody else's, in the size the notes' reader takes in.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');
const ROOT = path.join(__dirname, '..'), SRC = path.join(ROOT, 'cloudflare/workers/justhodl-data-proxy/src/brain-videos.js');
const load = async () => import('data:text/javascript;base64,' + Buffer.from(fs.readFileSync(SRC, 'utf8')).toString('base64'));
const kv = () => { const m = new Map(); return { m, get: async (k) => (m.has(k) ? m.get(k) : null), put: async (k, v) => { m.set(k, v); }, delete: async (k) => { m.delete(k); } }; };
async function ask(env, method, body, { role = 'owner', q = '', now = () => 1000000, google } = {}) {
  const m = await load(), r = await m.brainVideos({ method, body }, env, new URL('https://x.test/owner-api/brain-videos' + q), { resolveIdentity: async () => ({ role }), storeFor: () => 'me', corsHeaders: () => ({}), bodyOf: async (x, n) => (x.body.length > n ? null : x.body), now, ask: google });
  return { status: r.status, doc: JSON.parse(await r.text()), cache: r.headers.get('Cache-Control') };
}
const put = (env, b, o) => ask(env, 'PUT', JSON.stringify(b), o);
const V = { id: 'abcdefghi_1', title: 'When the curve turns', channel: 'A channel', published: '2026-12-01', seconds: 600, lang: 'en', auto: true, how: 'captions' };
const spoken = 'when the yield curve steepens after being inverted the recession is close and stocks fall so you want to look at credit spreads because they widen first'.split(' ');
const segs = (n) => Array.from({ length: n }, (_, i) => [i * 3000, 3000, Array.from({ length: 8 }, (_, j) => spoken[(i * 8 + j) % spoken.length]).join(' ')]);

test('nobody but the owner and our own service reads or writes, and nothing is cached', async () => {
  for (const [role, code] of [['anon', 401], ['user', 403]]) for (const m of ['GET', 'PUT']) { const env = { USER_DATA: kv() }, r = await ask(env, m, '{"want":"abcdefghi_1"}', { role }); assert.equal(r.status, code); assert.match(r.cache, /private, no-store/); assert.equal(env.USER_DATA.m.size, 0); }
});
test('a video is saved once, as notes marked as the video\'s own, and read back whole', async () => {
  const env = { USER_DATA: kv() }, m = await load();
  const a = await put(env, { save: { ...V, segs: segs(40) } });
  assert.equal(a.status, 200); assert.equal(a.doc.video.words, 320); assert.equal(a.doc.already, undefined);
  const before = new Map(env.USER_DATA.m), b = await put(env, { save: { ...V, segs: segs(80) } }, { now: () => 2000000 });
  assert.equal(b.doc.already, true); assert.equal(b.doc.video.words, 320); assert.deepEqual(env.USER_DATA.m, before);
  const notes = await m.videoNotes(env, 'me');
  assert.equal(notes.length, 1); assert.equal(notes[0].kind, 'video'); assert.equal(notes[0].video, 'abcdefghi_1'); assert.equal(notes[0].id, 'yt-abcdefghi_1-1'); assert.equal(notes[0].created, 1000000);
  assert.match(notes[0].text, /^When the curve turns\nVideo by A channel, 2026-12-01\. What the video says, not Khalid’s own words\.\n\n/);
  assert.equal((await ask(env, 'GET', '', { q: '?id=abcdefghi_1' })).doc.lines.map((l) => l[1]).join(' '), segs(40).map((s) => s[2]).join(' '), 'not a word lost');
  assert.equal((await ask(env, 'GET')).doc.videos.length, 1);
});
test('automatic captions without full stops become lines a reader of ideas can take in; sentences stay whole', async () => {
  const m = await load(), l = m.lines(segs(60));
  assert.ok(l.length > 5); for (const [t, s] of l) { assert.ok(Number.isInteger(t)); assert.ok(s.length <= 300, s.length); }
  const p = m.lines([[0, 0, 'Gold is up. When the'], [2000, 0, 'dollar falls, gold rises.'], [4000, 0, '&gt;&gt; Is that so?'], [5000, 0, '[Music]'], [6000, 0, 'It&#39;s so.']]);
  assert.deepEqual(p.map((x) => x[1]), ['Gold is up. When the dollar falls, gold rises.', "Is that so? It's so."]);
});
test('a long video becomes several notes, each within what the reader takes', async () => {
  const env = { USER_DATA: kv() }, m = await load(), long = Array.from({ length: 3600 }, (_, i) => [i * 3000, 3000, 'The market fell again today. Credit was calm.']);
  const a = await put(env, { save: { ...V, segs: long } }), notes = await m.videoNotes(env, 'me');
  assert.ok(notes.length > 5); assert.equal(a.doc.video.parts, notes.length);
  for (const n of notes) { assert.ok(n.text.split(/(?<=[.!?;])\s+|[\n\r]+/).length <= 400); assert.ok(n.text.length < 70000); }
  assert.equal(notes.reduce((s, n) => s + (n.text.match(/Credit was calm/g) || []).length, 0), 3600);
});
test('the phone leaves a link for the computer; a failure is told and a save clears it', async () => {
  const env = { USER_DATA: kv() };
  await put(env, { want: V.id }); await put(env, { want: V.id });
  assert.equal((await ask(env, 'GET')).doc.queue.length, 1);
  await put(env, { failed: V.id, why: 'This video is private.', kind: 'private' });
  assert.equal((await ask(env, 'GET')).doc.queue[0].why, 'This video is private.');
  await put(env, { save: { ...V, segs: segs(9) } });
  assert.deepEqual((await ask(env, 'GET')).doc.queue, []); assert.equal((await put(env, { want: V.id })).doc.already, true);
  assert.equal((await put(env, { want: '../../etc' })).status, 400); assert.equal((await put(env, { save: { ...V, id: 'bbbbbbbbbbb', segs: [] } })).status, 422); assert.equal((await put(env, null)).status, 400);
});
test('a pin or a delete of a video\'s note on /brain changes the video, never his own notes', async () => {
  const env = { USER_DATA: kv() }, m = await load();
  await put(env, { save: { ...V, segs: segs(20) } });
  const b = { notes_upsert: [{ id: 'yt-abcdefghi_1-1', pinned: true, text: '' }, { id: 'n1', text: 'mine' }] };
  assert.equal(await m.takeVideoWrites(env, 'me', b), true); assert.deepEqual(b.notes_upsert.map((n) => n.id), ['n1']);
  const [n] = await m.videoNotes(env, 'me'); assert.equal(n.pinned, true); assert.match(n.text, /yield curve/);
  assert.equal(await m.takeVideoWrites(env, 'me', { delete: 'n1' }), false);
  await m.takeVideoWrites(env, 'me', { delete: 'yt-abcdefghi_1-1' });
  assert.deepEqual(await m.videoNotes(env, 'me'), []); assert.equal((await ask(env, 'GET', '', { q: '?id=abcdefghi_1' })).status, 404);
  assert.deepEqual(await m.videoNotes({ USER_DATA: { get: async () => { throw new Error('down'); } } }, 'me'), []);
});
test('the Worker change is ledgered in both preservation chains, and the monthly summary of his views leaves videos out', () => {
  const hash = (s) => crypto.createHash('sha256').update(s).digest('hex'), H = require('./helpers/worker-userstore-preservation.cjs'), t = require('./fixtures/worker-brain-videos/transition.json');
  const raw = fs.readFileSync(path.join(ROOT, t.path), 'utf8');
  assert.equal(hash(H.peelAiPractice(raw, t.path)), t.after_sha256); assert.equal(hash(H.peelBrainVideos(raw, t.path)), t.before_sha256);
  assert.match(fs.readFileSync(path.join(__dirname, 'deployment/worker_userstore_preservation.py'), 'utf8'), /raw = peel_brain_videos\(raw, file\)/);
  assert.match(fs.readFileSync(path.join(ROOT, 'aws/lambdas/justhodl-brain-sync/source/lambda_function.py'), 'utf8'), /n\.get\("kind"\) == "video"/);
});

test('a check marks places beside the text: only what stands there, never a changed word, and the note gets a new time', async () => {
  const env = { USER_DATA: kv() }, m = await load(), said = 'The Fed bought 40 billion of bills this month. SPY would not fall, he says, and credit is calm today.';
  await put(env, { save: { ...V, segs: [[0, 5000, said]] } }); const [n0] = await m.videoNotes(env, 'me'); assert.equal(n0.doubt, undefined, 'not checked yet'); assert.equal(n0.words_from, "YouTube's automatic captions");
  assert.equal((await put(env, { check: { id: 'zzzzzzzzzzz' } })).status, 404);
  const d = (o) => ({ line: 0, from: 15, to: 25, at: 1200.4, said: '40 billion', maybe: '14 billion', kind: 'number', why: 'heard differently', sure: 2, passage: 'The Fed bought 40 billion of bills this month.', ...o });
  const r = await put(env, { check: { id: V.id, second: 'Parakeet and Whisper base', agree: 0.98765, doubts: [d(), d(), d({ said: '41 billion' }), d({ from: 47, to: 50, said: 'SPY', passage: 'not in the text' }), d({ line: 4 }), d({ kind: 'x' }), d({ from: 47, to: 50, said: 'SPY', maybe: '', passage: 'SPY' }), null], cover: { share: 1, gaps: [{ from: 1.2, to: 60000, heard: 30, x: 'y' }], twice: [] } } }, { now: () => 3000000 });
  assert.equal(r.status, 200); assert.equal(r.doc.doubts.length, 1); assert.deepEqual(r.doc.check.gaps, [{ from: 1, to: 60000, heard: 30 }]); assert.equal(r.doc.check.level, 2); assert.equal(r.doc.check.agree, 0.988);
  const [n] = await m.videoNotes(env, 'me'); assert.equal(n.text, n0.text); assert.deepEqual(n.doubt, ['The Fed bought 40 billion of bills this month.']); assert.ok(n.text.includes(n.doubt[0])); assert.deepEqual(n.doubts, [{ at: 1200, said: '40 billion', maybe: '14 billion', kind: 'number', why: 'heard differently', sure: 2 }]); assert.equal(n.created, 3000000); assert.equal(n.compared, true);
  const g = (await ask(env, 'GET', '', { q: '?id=' + V.id })).doc; assert.equal(g.lines.map((l) => l[1]).join(' '), said); assert.equal(g.doubts[0].maybe, '14 billion'); assert.equal((await ask(env, 'GET')).doc.videos[0].check.doubts, 1);
  await put(env, { check: { id: V.id, doubts: [] } }, { now: () => 4000000 }); assert.equal((await m.videoNotes(env, 'me'))[0].doubt.length, 1, 'a small check does not undo a full one');
  await put(env, { check: { id: V.id, second: 'x', agree: 0.99, doubts: [] } }, { now: () => 5000000 }); const [e] = await m.videoNotes(env, 'me'); assert.deepEqual(e.doubt, []); assert.equal(e.created, 5000000);
  await put(env, { check: { id: V.id, second: 'x', agree: 0.1, doubts: [] } }); const [o] = await m.videoNotes(env, 'me'); assert.equal(o.doubt.join(' '), said, 'captions that are something else altogether are left out whole');
});
test('a small check counts its tries; his yes to the larger model is kept with the list', async () => {
  const env = { USER_DATA: kv() }; await put(env, { save: { ...V, segs: segs(20) } });
  const a = await put(env, { check: { id: V.id, doubts: [], tried: true, why: 'The video did not play.' } }); assert.equal(a.doc.check.level, 1); assert.equal(a.doc.check.tries, 1); assert.match(a.doc.check.why, /did not play/);
  assert.equal((await ask(env, 'GET')).doc.better, false); await put(env, { better: true }); assert.equal((await ask(env, 'GET')).doc.better, true); await put(env, { want: 'bbbbbbbbbbb' }); assert.equal((await ask(env, 'GET')).doc.better, true); await put(env, { better: false }); assert.equal((await ask(env, 'GET')).doc.better, false);
});

test('where the check stands is kept apart from the list, for the owner alone, and goes when the check is in', async () => {
  const env = { USER_DATA: kv() }; await put(env, { save: { ...V, segs: segs(20) } }); const ix = env.USER_DATA.m.get('bvidx:me');
  await put(env, { at: { id: V.id, stage: 'listening', heard: 61.2, length: 600, why: '<b>', pc: 'ab12', x: 1 } }, { now: () => 7000 });
  assert.deepEqual((await ask(env, 'GET')).doc.work, { id: V.id, stage: 'listening', why: '', heard: 61, length: 600, got: 0, size: 0, pc: 'ab12', at: 7000 }); assert.equal(env.USER_DATA.m.get('bvidx:me'), ix, 'the list is not written');
  assert.equal((await put(env, { at: { id: V.id, stage: 'x' } })).status, 400); assert.equal((await ask(env, 'PUT', '{"at":{"id":"abcdefghi_1","stage":"waiting"}}', { role: 'user' })).status, 403);
  await put(env, { check: { id: V.id, second: 'x', agree: 0.99, doubts: [] } }); assert.equal((await ask(env, 'GET')).doc.work, null);
});

// ---------- playlists (Khalid, 2026-12-28) ----------
const PL = 'PLabcdefghijkl1wxyz', PRIV = 'PLprivateprivatwxyz', KEY = 'ya29.a-key-of-one-hour-0123456789';
const google = (seen, { refuse } = {}) => async (url, o) => {
  const u = new URL(url), p = u.pathname.split('/').pop(), g = (k) => u.searchParams.get(k); seen.push([p, u.hostname, o.headers.Authorization]);
  const J = (d, status = 200) => new Response(JSON.stringify(d), { status });
  if (refuse) return J({ error: { errors: [{ reason: refuse }] } }, refuse === 'authError' ? 401 : 403);
  if (p === 'channels') return J({ items: [{ contentDetails: { relatedPlaylists: { likes: 'LL' } } }] });
  if (p === 'playlists') return J(g('pageToken') ? { items: [{ id: PRIV, snippet: { title: 'Macro' }, contentDetails: { itemCount: 2 }, status: { privacyStatus: 'private' } }] } : { items: [{ id: PL, snippet: { title: 'Repo' }, contentDetails: { itemCount: 3 }, status: { privacyStatus: 'public' } }], nextPageToken: 'x' });
  if (p === 'videos') return J({ items: g('id').split(',').map((id) => ({ id, contentDetails: { duration: 'PT1H2M3S' } })) });
  if (g('playlistId') === 'LL') return J({ pageInfo: { totalResults: 7 } });
  const it = (id, day, title = 'Video ' + id) => ({ snippet: { title, videoOwnerChannelTitle: 'Chan' }, contentDetails: { videoId: id, ...(day ? { videoPublishedAt: day + 'T10:00:00Z' } : {}) } });
  return J({ items: g('playlistId') === PL ? [it('aaaaaaaaaa1', '2026-11-01'), it('aaaaaaaaaa2', '2026-12-02'), it('aaaaaaaaaa3', '', 'Private video')] : [it('aaaaaaaaaa2', '2026-12-02'), it('bbbbbbbbbb1', '2026-12-10')] });
};
test('his playlists come from Google with a key that is kept nowhere; a ticked one gives its videos to his computer, newest first, once each', async () => {
  const env = { USER_DATA: kv() }, seen = [], o = { google: google(seen) };
  const a = await put(env, { google: { token: KEY } }, o); assert.deepEqual(a.doc.lists.map((l) => [l.title, l.n, l.privacy, l.on]), [['Repo', 3, 'public', false], ['Macro', 2, 'private', false], ['Liked videos', 7, 'private', false]]);
  for (const id of [PL, PRIV]) assert.equal((await put(env, { google: { token: KEY, list: id } }, o)).status, 200);
  assert.ok(seen.every((x) => x[1] === 'www.googleapis.com' && x[2] === 'Bearer ' + KEY)); assert.ok(![...env.USER_DATA.m.values()].join('').includes('ya29'), 'the key is written nowhere');
  assert.equal((await ask(env, 'GET')).doc.next, null, 'nothing is ticked, nothing is read');
  await put(env, { pick: { id: PL, on: true } }); let p = await put(env, { pick: { id: PRIV, on: true } }); assert.deepEqual(p.doc.lists.slice(0, 2).map((l) => [l.on, l.done, l.left, l.failed]), [[true, 0, 2, 1], [true, 0, 2, 0]]);
  let n = (await ask(env, 'GET')).doc.next; assert.deepEqual(n.items.map((x) => x.id), ['bbbbbbbbbb1', 'aaaaaaaaaa2', 'aaaaaaaaaa1']); assert.equal(n.n, 3); assert.deepEqual(n.read, []);
  await put(env, { save: { ...V, id: 'aaaaaaaaaa2', from: 'playlist', segs: segs(10) } }); await put(env, { failed: 'bbbbbbbbbb1', kind: 'silent', why: 'Nobody has written captions for this video.' }); await put(env, { failed: 'aaaaaaaaaa1', kind: 'members', why: 'For members.' });
  const d = (await ask(env, 'GET')).doc; assert.deepEqual(d.next.items, [{ id: 'bbbbbbbbbb1', title: 'Video bbbbbbbbbb1', listen: true }]); assert.equal(d.videos[0].from, 'playlist'); assert.deepEqual(d.queue, []);
  assert.deepEqual((await ask(env, 'GET', '', { q: '?list=' + PL })).doc.items.map((x) => [x.state, x.seconds]), [['failed', 3723], ['done', 3723], ['gone', 0]]);
  await put(env, { google: { token: KEY } }, o); assert.equal((await ask(env, 'GET', '', { q: '?lists=1' })).doc.lists[0].on, true, 'an update keeps his ticks');
  await put(env, { remove: 'aaaaaaaaaa2' }); assert.ok(!(await ask(env, 'GET')).doc.next.items.some((x) => x.id === 'aaaaaaaaaa2'), 'a video he took out does not come back');
  await put(env, { pick: { id: PL, on: false } }); p = await put(env, { pick: { id: PRIV, on: false } }); assert.equal((await ask(env, 'GET')).doc.next, null);
});
test('a playlist from a link is read by his computer; a break is kept; what Google refuses is said in plain words', async () => {
  const env = { USER_DATA: kv() }; assert.equal((await put(env, { addlist: 'WL' })).status, 400); assert.equal((await put(env, { addlist: PL })).doc.lists[0].on, true);
  assert.deepEqual((await ask(env, 'GET')).doc.next, { n: 0, items: [], pause: 0, every: 60000, read: [PL] });
  await put(env, { page: { id: PL, title: 'My list', items: [['ccccccccccc', 'One', 'Chan', 61], ['bad', 'x'], ['ccccccccccc', 'again']] } }); const g = (await ask(env, 'GET')).doc.next; assert.deepEqual([g.n, g.read], [1, []]);
  assert.deepEqual((await ask(env, 'GET', '', { now: () => 1000000 + 21 * 3600e3 })).doc.next.read, [PL], 'looked at again the next day');
  await put(env, { hold: { why: 'robot', ms: 3600e3 } }); assert.equal((await ask(env, 'GET')).doc.next.pause, 1000000 + 3600e3); assert.equal((await ask(env, 'GET', '', { now: () => 1000000 + 3601e3 })).doc.next.pause, 0);
  await put(env, { droplist: PL }); assert.equal((await ask(env, 'GET', '', { q: '?lists=1' })).doc.lists.length, 0);
  for (const [r, kind] of [['accessNotConfigured', 'off'], ['insufficientPermissions', 'scope'], ['quotaExceeded', 'quota'], ['channelNotFound', 'channel'], ['authError', 'again']]) { const x = await put(env, { google: { token: KEY } }, { google: google([], { refuse: r }) }); assert.equal(x.status, 409); assert.equal(x.doc.kind, kind); assert.ok(!JSON.stringify(x.doc).includes('ya29')); }
  assert.equal((await put(env, { google: { token: 'short' } })).status, 400); assert.equal((await ask(env, 'PUT', JSON.stringify({ google: { token: KEY } }), { role: 'user' })).status, 403);
});

// ---------- whole channels, names, and thousands of videos (Khalid, 2026-12-28: "just type it the youtube channel name and my system keep extracting every video in that channel") ----------
const vid = (p, n) => p + String(n).padStart(11 - p.length, '0'), UC = 'UC' + 'a'.repeat(22), UU = 'UU' + 'a'.repeat(22), H = 3600e3;
const rows = (p, from, n) => Array.from({ length: n }, (_, i) => [vid(p, from + i), 'Title ' + (from + i), '', 600]);
const kvList = () => { const k = kv(); k.list = async ({ prefix }) => ({ keys: [...k.m.keys()].filter((x) => x.startsWith(prefix)).map((name) => ({ name })), list_complete: true }); return k; };
const PC = '?app=laptop01&kind=laptop&v=9', PC2 = '?app=laptop02&kind=laptop&v=9', PHONE = '?app=phone001&kind=phone&v=30';
test('a channel by its address: every video it put up, newest first, each once, and one press stops it', async () => {
  const env = { USER_DATA: kvList() }, at = (t) => ({ now: () => t });
  const a = await put(env, { addlist: '@FedGuy' }, at(1e9)); assert.equal(a.doc.lists[0].channel, true); assert.equal(a.doc.lists[0].on, true); assert.equal((await put(env, { addlist: '@fedguy' }, at(1e9))).doc.lists.length, 1, 'the same name once');
  const n0 = (await ask(env, 'GET', '', { q: PC, ...at(1e9) })).doc.next; assert.deepEqual(n0.look, [{ id: '@FedGuy', channel: true, fresh: true, known: [] }]); assert.deepEqual(n0.read, [], 'an app from before does not know names');
  assert.equal((await put(env, { page: { id: '@FedGuy', items: [] } }, at(1e9))).status, 400);
  await put(env, { page: { id: '@FedGuy', as: UU, title: 'Fed Guy', items: rows('f', 1, 3000) } }, at(1e9));
  let l = (await ask(env, 'GET', '', { q: '?lists=1', ...at(1e9) })).doc.lists[0]; assert.deepEqual([l.id, l.title, l.n, l.left, l.done], [UU, 'Fed Guy', 3000, 3000, 0]);
  const n = (await ask(env, 'GET', '', { q: PC, ...at(1e9) })).doc.next; assert.equal(n.n, 3000); assert.deepEqual(n.items.slice(0, 2).map((x) => x.id), [vid('f', 1), vid('f', 2)]); assert.equal(n.look.length, 0);
  await put(env, { save: { ...V, id: vid('f', 1), segs: segs(5), from: 'playlist' } }, at(1e9)); assert.equal((await ask(env, 'GET', '', { q: PC, ...at(1e9) })).doc.next.items[0].id, vid('f', 2));
  // a day later only what is new is read, down to what he has
  const d = (await ask(env, 'GET', '', { q: PC, ...at(1e9 + 21 * H) })).doc.next.look[0]; assert.equal(d.id, UU); assert.equal(d.known.length, 30); assert.equal(d.known[0], vid('f', 1));
  await put(env, { page: { id: UU, part: true, items: [[vid('n', 1), 'New one', '', 5], ...rows('f', 1, 6)] } }, at(1e9 + 21 * H));
  l = (await ask(env, 'GET', '', { q: '?lists=1', ...at(1e9 + 21 * H) })).doc.lists[0]; assert.deepEqual([l.n, l.title], [3001, 'Fed Guy']);
  const more = (await ask(env, 'GET', '', { q: '?list=' + UU + '&from=3000' })).doc; assert.equal(more.n, 3001); assert.equal(more.items.length, 1);
  await put(env, { pick: { id: UU, on: false } }); assert.equal((await ask(env, 'GET', '', { q: PC })).doc.next, null);
  // the same channel by its link is the same row, ticked again
  assert.deepEqual((await put(env, { addlist: UC })).doc.lists.map((x) => [x.id, x.on]), [[UU, true]]);
});
test('a playlist goes before a channel, channels take turns, a phone gets no video that has to be heard, and two devices never take the same', async () => {
  const env = { USER_DATA: kvList() }, B = 'UU' + 'b'.repeat(22);
  for (const [id, p, n] of [[UU, 'a', 30], [B, 'b', 30], ['PLabcdefghij123wxyz', 'p', 2]]) { await put(env, { addlist: id, title: 'x' }); await put(env, { page: { id, title: 'x', items: rows(p, 1, n) } }); }
  const ids = async (q) => (await ask(env, 'GET', '', { q })).doc.next.items.map((x) => x.id); assert.deepEqual((await ids(PC)).slice(0, 5), [vid('p', 1), vid('p', 2), vid('a', 1), vid('b', 1), vid('a', 2)]);
  const one = await ids(PC2), two = await ids(PC); assert.equal(two.filter((x) => one.includes(x)).length, 0);
  await put(env, { failed: vid('p', 1), kind: 'silent', why: 'no captions' }); const all = (await ask(env, 'GET', '', { q: PHONE })).doc.next; assert.equal(all.n, 61); assert.equal((await ask(env, 'GET', '', { q: PC })).doc.next.n, 62);
  const s = (await ask(env, 'GET', '', { q: '?lists=1' })).doc.seen; assert.equal(s.laptop.v, '9'); assert.equal(s.phone.v, '30');
});
test('a name he types: asked of a device, found with enough to tell them apart, kept for him to pick', async () => {
  const env = { USER_DATA: kvList() }; assert.equal((await put(env, { find: 'x' })).status, 400);
  await put(env, { find: 'fed guy' }); assert.deepEqual((await ask(env, 'GET', '', { q: PC })).doc.next.find, ['fed guy']); assert.equal((await ask(env, 'GET', '', { q: '?find=1' })).doc.at, 0);
  await put(env, { found: { q: 'another', matches: [{ id: UC, title: 'no' }] } }); assert.equal((await ask(env, 'GET', '', { q: '?find=1' })).doc.at, 0, 'an answer to an older name is not this one\'s');
  await put(env, { found: { q: 'fed guy', matches: [{ id: UC, title: 'Fed Guy', by: '@fedguy', about: '100K subscribers' }, { id: 'PLabcdefghij123wxyz', title: 'Best of', by: 'Fed Guy', about: '12 videos' }, { id: 'javascript:1', title: 'x' }] } });
  const f = (await ask(env, 'GET', '', { q: '?find=1' })).doc; assert.deepEqual(f.matches.map((x) => [x.id, x.kind, x.by, x.about]), [[UC, 'channel', '@fedguy', '100K subscribers'], ['PLabcdefghij123wxyz', 'playlist', 'Fed Guy', '12 videos']]); assert.equal((await ask(env, 'GET', '', { q: PC })).doc.next, null);
  assert.equal((await put(env, { addlist: UC, title: 'Fed Guy' })).doc.lists[0].title, 'Fed Guy');
});
test('thousands of long videos: his notes open with the newest only, and the AI still reads every one, with its marks and his own edits', async () => {
  const env = { USER_DATA: kvList() }, m = await load(), N = 400; let t = 1e9; const now = () => ++t;
  for (let i = 0; i < N; i++) await put(env, { save: { ...V, id: vid('v', i), segs: segs(300), from: 'playlist' } }, { now });
  const shelf = await m.videoNotes(env, 'me'), size = JSON.stringify(shelf).length; assert.ok(size < 4e6, 'the page gets ' + size); assert.equal(shelf[0].video, vid('v', N - 1)); assert.ok(shelf.length < N);
  const first = (await ask(env, 'GET', '', { q: PC, now })).doc; assert.equal(first.total, N); assert.equal(first.videos.length, 300); assert.equal((await ask(env, 'GET', '', { q: '?videos=300', now })).doc.videos.length, 100);
  await m.takeVideoWrites(env, 'me', { note: { id: 'yt-' + vid('v', 0) + '-1', pinned: true, text: 'my words', edited: 5 } });
  await put(env, { check: { id: vid('v', 1), doubts: [], agree: 0.99, second: 'Parakeet', cover: { share: 1 } } }, { now });
  const walk = async (since) => { const got = []; let at = '0', pages = 0; while (at !== null && pages < 99) { const d = (await ask(env, 'GET', '', { q: '?notes=' + at + '&since=' + since, now })).doc; got.push(...d.notes); at = d.next; pages++; } return { got, pages }; };
  const { got, pages } = await walk(0); assert.equal(new Set(got.map((n) => n.video)).size, N); assert.ok(pages > 3); const old = got.find((n) => n.video === vid('v', 0)); assert.equal(old.text, 'my words'); assert.equal(old.pinned, true); assert.equal(got.find((n) => n.video === vid('v', 1)).compared, true);
  assert.equal((await walk(t - 5)).got.length <= 4, true, 'only what changed since');
});
test('a line lost when two devices wrote at once comes back by itself; a video he took out stays out', async () => {
  const env = { USER_DATA: kvList() }; await put(env, { addlist: 'PLabcdefghij123wxyz' }); for (const n of [1, 2]) await put(env, { save: { ...V, id: vid('v', n), segs: segs(5) } });
  await put(env, { remove: vid('v', 2) }); env.USER_DATA.m.set('bvidx:me', JSON.stringify({ videos: [], queue: [] }));
  assert.deepEqual((await ask(env, 'GET', '', { q: PC, now: () => 1e12 })).doc.videos.map((v) => v.id), [vid('v', 1)]);
});
test('every note starts with the title, each part of a long video too; one saved before gets the same start, its words and marks untouched', async () => {
  const env = { USER_DATA: kvList() }, m = await load(); await put(env, { save: { ...V, segs: segs(4000) } }); const now = await m.videoNotes(env, 'me'); assert.ok(now.length > 1);
  for (const n of now) assert.ok(n.text.startsWith('When the curve turns\nVideo by A channel, 2026-12-01, part ' + n.about.part + ' of ' + now.length + '. What'));
  const old = now.map((n) => ({ ...n, doubt: ['when the yield curve'], doubts: [{ said: 'yield' }], text: 'Video: “When the curve turns” by A channel, 2026-12-01 (part ' + n.about.part + ' of ' + now.length + '). What the video says, not Khalid’s own words.' + n.text.slice(n.text.indexOf('\n\n')) }));
  env.USER_DATA.m.set('bvnotes:me', JSON.stringify(old)); assert.deepEqual((await m.videoNotes(env, 'me')).map((n) => [n.text, n.created, n.doubt.length]), now.map((n) => [n.text, n.created, 1]));
  assert.equal(m.titled({ about: { title: 'T' }, text: 'his own words' }).text, 'his own words');
});
test('a link that did not work says when it is tried again: adverts after an hour, a private one never', async () => {
  const env = { USER_DATA: kv() }, t = { now: () => 1e12 }, q = async () => (await ask(env, 'GET', '', t)).doc.queue[0]; await put(env, { want: vid('q', 1) }, t); assert.equal((await q()).next, 1);
  for (const h of [1, 2, 4, 8, 12]) { await put(env, { failed: vid('q', 1), kind: 'advert', why: 'Adverts.' }, t); assert.equal((await q()).next, 1e12 + h * H); } await put(env, { failed: vid('q', 1), kind: 'advert', why: 'Adverts.' }, t); assert.equal((await q()).next, 0);
  const m = await load(); assert.equal(m.again({ tried: 5, kind: 'private' }), 0); assert.equal(m.again({ tried: 5, kind: 'silent', tries: 1 }), 1); assert.equal(m.again({ tried: 5, kind: 'net', tries: 1 }), 5 + 6 * H);
});
test('a phone put away in the middle: the first rows of a list are kept at once, the list is read again to its end, and the store knows where the visit ended', async () => {
  const env = { USER_DATA: kvList() }, at = (t) => ({ now: () => t }); await put(env, { addlist: '@FedGuy' }, at(1e9));
  await put(env, { page: { id: '@FedGuy', as: UU, title: 'Fed Guy', items: rows('f', 1, 100), more: true } }, at(1e9));
  let n = (await ask(env, 'GET', '', { q: PHONE + '&did=list%20stopped%2020s%20%3Cb%3E', ...at(1e9) })).doc; assert.equal(n.next.n, 100); assert.deepEqual(n.next.look, [{ id: UU, channel: true, fresh: true, known: [] }], 'it is read again, from the top');
  assert.equal(n.seen.phone.did, 'list stopped 20s b');
  await put(env, { page: { id: UU, items: rows('f', 1, 300) } }, at(1e9 + 1)); n = (await ask(env, 'GET', '', { q: PHONE + '&did=', ...at(1e9 + 2) })).doc; assert.equal(n.next.n, 300); assert.equal(n.next.look.length, 0); assert.equal(n.seen.phone.did, undefined);
  const l = (await ask(env, 'GET', '', { q: '?lists=1', ...at(1e9) })).doc.lists[0]; assert.deepEqual([l.title, l.n], ['Fed Guy', 300]);
});
// ---------- "All notes should be in english" (Khalid, 2026-12-28), and no spoken times between the words ----------
const SAID = ['This is a made-up talk for the test, and it is about a bakery. The baker says that you have', 'far fewer loaves than you think. Look at what they do with the oven, the flour and the yeast,', 'and you see that they have not been weighing it, so', 'the bread was flat last week. Wait 20 seconds and look at the dough again. From all of this', 'we learn that a good baker is not in a hurry.'];
const AT = [0, 7, 16, 24, 91], LABEL = ['0 seconds', '7 seconds', '16 seconds', '24 seconds', '1 minute, 31 seconds'], AR = 'هذا نص مكتوب للاختبار فقط عن خباز في القرية يخبز الخبز كل صباح ثم يبيعه للناس في السوق';
const panel = AT.map((t, i) => [t * 1000, 0, LABEL[i] + ' ' + SAID[i]]);
test('an older app sends the transcript with each row\'s time in words: only what was said is kept, and a time somebody really says stays', async () => {
  const m = await load(), env = { USER_DATA: kv() }; await put(env, { save: { ...V, how: 'transcript list', segs: panel } });
  const text = JSON.parse(env.USER_DATA.m.get('bvid:me:' + V.id)).lines.map((l) => l[1]).join(' '); assert.equal(text, SAID.join(' '));
  assert.equal(m.unsaid(7000, '7 seconds far fewer'), 'far fewer'); assert.equal(m.unsaid(9000, '7 seconds later it rose'), '7 seconds later it rose'); assert.equal(m.unsaid(3661000, '1 hour, 1 minute, 1 second and up'), 'and up'); assert.equal(m.unsaid(120000, '2 minutes it is'), 'it is'); assert.equal(m.unsaid(5000, 'five'), 'five');
});
test('a note saved with the times in it is mended where it stands, with a new time for the AI; a clean one is left alone', async () => {
  const m = await load(), env = { USER_DATA: kv() }, bad = m.lines(panel); assert.match(bad.map((l) => l[1]).join(' '), /you have 7 seconds far fewer/);
  await put(env, { save: { ...V, how: 'transcript list', segs: segs(5) } }, { now: () => 100 }); const doc = JSON.parse(env.USER_DATA.m.get('bvid:me:' + V.id)); env.USER_DATA.m.set('bvid:me:' + V.id, JSON.stringify({ ...doc, lines: bad, mine: { 1: { pinned: true } } }));
  const r = (await put(env, { redo: V.id }, { now: () => 900 })).doc; assert.deepEqual([r.state, r.labels], ['mended', 5]);
  const [n] = await m.videoNotes(env, 'me'); assert.ok(n.text.endsWith(SAID.join(' ')) || n.text.replace(/\n/g, ' ').endsWith(SAID.join(' ')), n.text); assert.equal(n.created, 900); assert.equal(n.pinned, true); assert.equal(n.doubt, undefined, 'it is checked again');
  assert.equal((await put(env, { redo: V.id })).doc.state, 'clean');
});
test('words in another language are never kept: the video waits for an app that takes the English ones, and one saved before goes back on the list', async () => {
  const m = await load(), env = { USER_DATA: kvList() }, id = 'arab0000001', ar = [[0, 5, AR], [5000, 5, AR]]; assert.equal(m.english(AR), false); assert.equal(m.english(SAID.join(' ')), true); assert.equal(m.english('El panadero del pueblo abre su tienda cada mañana y la gente compra porque el olor del pan llega hasta la plaza, pero la verdad es que los niños siempre esperan en la puerta para probar los dulces que todavía están calientes '.repeat(2)), false);
  await put(env, { addlist: 'PLabcdefghij123wxyz' }); await put(env, { page: { id: 'PLabcdefghij123wxyz', title: 'x', items: [[id, 'A made-up title', '', 60], ...rows('f', 1, 2)] } });
  assert.equal((await put(env, { save: { ...V, id, from: 'playlist', lang: 'ar', auto: true, segs: ar } })).doc.held, 'foreign'); assert.deepEqual(await m.videoNotes(env, 'me'), []);
  const ids = async (q) => (await ask(env, 'GET', '', { q })).doc.next.items.map((x) => x.id); assert.ok(!(await ids(PC)).includes(id), 'the older app leaves it'); assert.equal((await ids(PC + '&en=1'))[0], id);
  await put(env, { save: { ...V, id, from: 'playlist', lang: 'en', segs: ar } }); assert.ok(!(await ids(PC + '&en=1')).includes(id), 'not again and again when no English comes');
  await put(env, { save: { ...V, id, from: 'playlist', segs: segs(5) } }); assert.equal((await m.videoNotes(env, 'me')).length, 1);
  // one of his own links, saved in Arabic before
  await put(env, { save: { ...V, segs: segs(5) } }); const doc = JSON.parse(env.USER_DATA.m.get('bvid:me:' + V.id)); env.USER_DATA.m.set('bvid:me:' + V.id, JSON.stringify({ ...doc, lines: [[0, AR]] }));
  assert.equal((await put(env, { redo: V.id })).doc.state, 'again'); const q = async (x) => (await ask(env, 'GET', '', { q: x })).doc; assert.equal((await q(PC)).queue[0].next, 0); assert.equal((await q(PC + '&en=1')).queue[0].next, 1); assert.equal((await q(PC)).videos.some((v) => v.id === V.id), false); assert.ok(!(await m.videoNotes(env, 'me')).some((n) => n.video === V.id));
});
test('a translated video says so in its note, and is not held against its sound', async () => {
  const m = await load(), env = { USER_DATA: kvList() }; await put(env, { save: { ...V, translated: 'es', by: 'youtube', lang: 'en', segs: segs(5) } }); const [n] = await m.videoNotes(env, 'me');
  assert.match(n.text, /, translated into English from Spanish\. What the video says/); assert.equal(n.words_from, "YouTube's English translation of a video in Spanish"); assert.equal(n.about.translated, 'es'); assert.equal(n.doubt, undefined);
  await put(env, { save: { ...V, id: 'ears0000001', translated: 'es', how: 'listened', lang: 'en', segs: segs(5) } }); const e = (await m.videoNotes(env, 'me')).find((x) => x.video === 'ears0000001'); assert.match(e.words_from, /^translated from its sound on his computer, a video in Spanish/); assert.ok(e.doubt.length && e.doubt.every((d) => e.text.includes(d)), 'a rough translation by ear is there to read, and not to learn from'); assert.deepEqual((await ask(env, 'GET', '', { q: PC })).doc.todo.ear, []);
});
// ---------- a whole list from the first video to the last (Khalid, 2026-12-30: "check to see the youtube extractor is working for playlists") ----------
test('a list of 60 and one of 3, with the app closed again and again and two devices at once: each video once, none skipped, title first, in English', async () => {
  const { VideoQueue } = require('../desktop/src/main/videos.js'), env = { USER_DATA: kvList() }, saves = [], order = []; let clock = 1e12, looks = 0;
  const L = ['PLlonglonglong1wxyz', 'PLshortshort123wxyz'], all = [...rows('f', 1, 60), ...rows('g', 1, 3)], kind = { [vid('f', 7)]: 'private', [vid('f', 9)]: 'silent', [vid('f', 11)]: 'load' };
  for (const [i, id] of L.entries()) { await put(env, { addlist: id }); await put(env, { page: { id, title: 'List ' + i, items: i ? all.slice(60) : all.slice(0, 60), all: i ? 3 : 62 } }); }
  const device = (pc) => {                                                                     // a fresh start of the app: nothing of the last run is known to it
    const q = new VideoQueue({ log: () => {}, exec: () => null, restMs: 0, version: '2.0.999', videos: { claim() {}, room: () => '', state: () => [], better: false, list: async (id) => ({ stage: 'done', title: 'x', all: id === L[0] ? 62 : 3, items: id === L[0] ? all.slice(0, 60) : all.slice(60) }),
      read: async (id, o) => { looks++; clock += 6e4; if (looks % 7 === 0) return { stage: 'refused', kind: 'stopped', why: 'Stopped.' };   // closed in the middle
        const k = kind[id]; if (k === 'load' && !order.includes(id)) { order.push(id); return { stage: 'refused', kind: k, why: 'It did not open.' }; } if (k === 'private' || (k === 'silent' && !o.listen)) return { stage: 'refused', kind: k, why: k };
        return { stage: 'done', meta: { id, title: 'Title of ' + id, channel: 'Chan', published: '', seconds: 60 }, lang: 'en', auto: true, how: o.listen ? 'listened' : 'captions', segs: segs(5) }; } } });
    q.pc = pc; q.call = async (me, b, query) => { if (b && b.save) saves.push(b.save.id); const r = await ask(env, me, b ? JSON.stringify(b) : '', { q: query || '', now: () => clock }); return { ok: r.status === 200, status: r.status, doc: r.doc }; }; return q;
  };
  for (let i = 0; i < 40; i++) { if (i % 3 === 0) await Promise.all([device('aaaaaaa1').look(), device('bbbbbbb2').look()]); else await device('aaaaaaa1').look(); clock += i === 20 ? 13 * 3600e3 : 6e4; }
  const lists = (await ask(env, 'GET', '', { q: '?lists=1', now: () => clock })).doc.lists;
  assert.deepEqual(lists.map((l) => [l.kept, l.done, l.left, l.failed]), [[60, 59, 0, 1], [3, 3, 0, 0]]); assert.equal(new Set(saves).size, 62); assert.ok(saves.indexOf(vid('f', 9)) > 55, 'the one without captions comes last');
  assert.equal(lists[0].said, 62); assert.deepEqual(lists[0].whys, [['private', 1]]); assert.match(lists[0].last.title, /^Title of /); assert.ok(lists[0].day > 0);
  const m = await load(), notes = []; let at = '0'; for (let i = 0; i < 9; i++) { const r = (await ask(env, 'GET', '', { q: '?notes=' + at })).doc; notes.push(...r.notes); if (r.next === null || r.next === undefined) break; at = String(r.next); }
  assert.equal(notes.length, 62, 'one entry a video, also when both devices sent it'); assert.equal(new Set(notes.map((n) => n.video)).size, 62); assert.ok(notes.every((n) => n.text.split('\n')[0] === 'Title of ' + n.video && m.english(n.text)));
});
test('fewer rows than YouTube counts: what was found before stays and the whole list is read again, twice at most; Try again and the laptop\'s switch', async () => {
  const env = { USER_DATA: kvList() }, H = 3600e3, id = 'PLabcdefghij123wxyz', at = (t) => ({ now: () => t }), next = async (t) => (await ask(env, 'GET', '', { q: PC, ...at(t) })).doc.next;
  await put(env, { addlist: id }, at(1e9)); await put(env, { page: { id, title: 'x', items: rows('f', 1, 100), all: 250 } }, at(1e9)); assert.equal((await next(1e9 + 2 * H)).look.length, 0); const l1 = (await next(1e9 + 4 * H)).look; assert.deepEqual([l1.length, l1[0].known], [1, []], 'from the start, not only its newest');
  await put(env, { page: { id, title: 'x', items: rows('f', 90, 111), all: 250 } }, at(1e9 + 4 * H)); assert.equal((await next(1e9 + 4 * H)).n, 200, 'nothing found before is lost'); assert.equal((await next(1e9 + 8 * H)).look.length, 1);
  await put(env, { page: { id, title: 'x', items: rows('f', 1, 200), all: 250 } }, at(1e9 + 8 * H)); assert.equal((await next(1e9 + 12 * H)).look.length, 0, 'the rest is private or deleted'); assert.deepEqual((await next(1e9 + 30 * H)).look[0].known, [], 'a playlist is always read whole: he puts new ones at its end');
  for (const [n, k] of [[1, 'private'], [2, 'load']]) await put(env, { failed: vid('f', n), kind: k, why: k }, at(1e9)); let d = (await ask(env, 'GET', '', { q: '?lists=1', ...at(1e9) })).doc; assert.deepEqual([d.lists[0].failed, d.lists[0].later, d.awake], [1, 1, false]); assert.equal(d.lists[0].whys.length, 2);
  assert.deepEqual(await put(env, { awake: true }).then((r) => r.doc.awake), true); d = (await put(env, { retry: id }, at(1e9))).doc; assert.deepEqual([d.lists[0].failed, d.lists[0].later, d.lists[0].left, d.awake], [0, 0, 200, true]); assert.equal((await put(env, { retry: 'PLnotthere1234wxyz' })).status, 400);
});
// Khalid, 2026-12-30: "Also what about extracting from more than 5 at the time"
test('several at once: faster while all is well, two a minute at most, twice as slow at the first question, and never one twice or lost', async () => {
  const m = await load(), { VideoQueue } = require('../desktop/src/main/videos.js'), env = { USER_DATA: kvList() }, id = 'PLlonglonglong1wxyz'; let clock = 1e12, p = null;
  for (let i = 0; i < 10; i++) p = m.faster(p, clock); assert.equal(m.speedOf(p, clock).every, 48000); for (let i = 0; i < 200; i++) p = m.faster(p, clock); assert.equal(m.speedOf(p, clock).every, 30000);
  p = m.slower(p, clock, true); assert.deepEqual([p.every, p.least], [60000, 45000]); for (let i = 0; i < 200; i++) p = m.faster(p, clock); assert.equal(p.every, 45000, 'not back to the speed that brought the question'); assert.equal(m.speedOf(p, clock + 15 * 86400e3).least, 30000); for (let i = 0; i < 9; i++) p = m.slower(p, clock, false); assert.equal(p.every, 300000);
  await put(env, { addlist: id }, { now: () => clock }); await put(env, { page: { id, title: 'x', items: rows('f', 1, 100) } }, { now: () => clock });
  const saves = [], many = { now: 0, most: 0 }; let bot = 0;
  const q = new VideoQueue({ log: () => {}, exec: () => null, restMs: 0, freeGb: () => 4, away: () => true, version: '2.0.999', videos: { claim() {}, room: () => '', state: () => [{ low: true, over: false }], better: false, list: async () => ({ stage: 'done', title: 'x', items: rows('f', 1, 100) }),
    read: async (v, o) => { assert.equal(o.beside, true); many.most = Math.max(many.most, ++many.now); await new Promise((r) => setTimeout(r, 25 + (v.charCodeAt(10) % 5) * 5)); many.now--; clock += 1000; if (saves.length > 50 && !bot) { bot = saves.length; return { stage: 'refused', kind: 'bot', why: 'YouTube asked.' }; }
      return { stage: 'done', meta: { id: v, title: 'Title of ' + v, channel: 'C', published: '', seconds: 60 }, lang: 'en', auto: true, how: 'captions', segs: segs(5) }; } } });
  let open = 0; q.call = async (me, b, query) => { if (b) assert.equal(++open, 1, 'one write after the other'); if (b && b.save) saves.push(b.save.id); await new Promise((r) => setTimeout(r, 1)); const r = await ask(env, me, b ? JSON.stringify(b) : '', { q: query || '', now: () => clock }); if (b) open--; return { ok: r.status === 200, status: r.status, doc: r.doc }; };
  for (let i = 0; i < 12; i++) await q.look(); assert.equal(many.most, 3); assert.ok(saves.length >= bot && saves.length <= bot + 3, 'the ones already open are kept, no new one is begun'); assert.ok(q.every < 60000);
  let d = (await ask(env, 'GET', '', { q: '?lists=1', now: () => clock })).doc; assert.ok(d.pause > clock); assert.ok(d.every >= 59000); const held = saves.length; await q.look(); assert.equal(saves.length, held);
  clock += 7 * 3600e3; for (let i = 0; i < 12; i++) await q.look(); d = (await ask(env, 'GET', '', { q: '?lists=1', now: () => clock })).doc; assert.deepEqual([d.lists[0].done, d.lists[0].left], [100, 0]); assert.equal(new Set(saves).size, 100); assert.equal(saves.length, 100);
});

// Khalid, 2027-01-01: "I have pasted a richard wyckoff playlist there about 5 hours ago and it hasnt extracted nor stored anything into my brain yet"
test('a list that could not be read: why, when it is tried again, soon first and not for ever, at once when he adds it again or presses the button', async () => {
  const env = { USER_DATA: kvList() }, id = 'PLabcdefghij1', H = 3600e3, at = (t) => ({ now: () => t }), look = async (t) => (await ask(env, 'GET', '', { q: PC, ...at(t) })).doc.next.look, row = async (t) => (await ask(env, 'GET', '', { q: '?lists=1', ...at(t) })).doc.lists[0]; let t = 1e9;
  assert.equal((await put(env, { addlist: id }, at(t))).status, 200, 'a playlist made lately has thirteen signs'); assert.equal((await put(env, { addlist: id.slice(0, 12) }, at(t))).status, 400); assert.equal((await look(t))[0].fresh, true);
  const no = (kind) => put(env, { page: { id, why: 'Because.', kind } }, at(t)); await no('stuck'); assert.equal((await look(t + 9 * 60e3)).length, 0); assert.equal((await look(t + 11 * 60e3)).length, 1); assert.deepEqual([(await row(t)).why, (await row(t)).next], ['Because.', t + H / 6]);
  await put(env, { addlist: id }, at(t)); assert.equal((await look(t))[0].fresh, true); for (let i = 0; i < 4; i++) { await no('shut'); t += 25 * H; } assert.equal((await row(t)).next, 0); assert.equal((await look(t)).length, 0, 'it is private: not asked for ever');
  await put(env, { retry: id }, at(t)); assert.equal((await look(t)).length, 1); await put(env, { page: { id, title: 'Made up', items: rows('f', 1, 3) } }, at(t)); assert.deepEqual([(await row(t)).kept, (await row(t)).next], [3, undefined]);
  // what a device has open right now, and the playlist's name on the note
  const n = vid('f', 1); await ask(env, 'GET', '', { q: PC, ...at(t) }); const pc = PC.match(/app=([a-z0-9]+)/)[1]; assert.equal((await put(env, { reading: [n], pc }, at(t))).status, 200); assert.equal((await row(t)).reading.length, 1); const states = async (x) => (await ask(env, 'GET', '', { q: '?list=' + id, ...at(x) })).doc.items.map((v) => v.state); assert.deepEqual(await states(t), ['reading', 'waiting', 'waiting']); assert.deepEqual(await states(t + 11 * 60e3), ['waiting', 'waiting', 'waiting']);
  const s = await put(env, { save: { ...V, id: n, segs: segs(5), from: 'playlist' } }, at(t)); assert.deepEqual(s.doc.video.lists, ['Made up']); assert.equal((await states(t))[0], 'done'); assert.deepEqual((await ask(env, 'GET', '', { q: '?notes=0', ...at(t) })).doc.notes[0].about.lists, ['Made up']);
  await put(env, { addlist: 'PLsecondone12' }, at(t)); await put(env, { page: { id: 'PLsecondone12', title: 'Second', items: rows('f', 1, 1) } }, at(t)); await put(env, { redo: n }, at(t)); assert.deepEqual((await ask(env, 'GET', '', { q: '?id=' + n, ...at(t) })).doc.video.lists, ['Made up', 'Second']);
});

// Khalid, 2027-01-01: "you should scan my playlists daily and add anything new that isnt on my brain yet bcs i add stuff all the time"
test('once a day every list is read again: only what is new is saved, a new public playlist joins, one that turned private says so', async () => {
  const env = { USER_DATA: kvList() }, H = 3600e3, a = 'PLabcdefghij1', b = 'PLabcdefghij2', c = 'PLabcdefghij3', x = 'PLabcdefghij4', home = 'channel/UC' + 'h'.repeat(22), at = (t) => ({ now: () => t }); let t = 1e9;
  const next = async () => (await ask(env, 'GET', '', { q: PC, ...at(t) })).doc.next, lists = async () => (await ask(env, 'GET', '', { q: '?lists=1', ...at(t) })).doc, page = (id, items) => put(env, { page: { id, title: 'List ' + id.slice(-1), items } }, at(t));
  for (const id of [a, b, c]) { await put(env, { addlist: id }, at(t)); await page(id, rows(id.slice(-1), 1, 3)); }
  for (const id of ['1', '2', '3']) for (const r of rows(id, 1, 3)) await put(env, { save: { ...V, id: r[0], segs: segs(5), from: 'playlist' } }, at(t));
  assert.deepEqual([(await lists()).daily.news, (await next()).look, (await next()).n], [[], [], 0], 'a list he just added is not news, and nothing is read twice the same day');
  assert.equal((await put(env, { home: 'https://x' }, at(t))).status, 400); await put(env, { home }, at(t)); assert.deepEqual((await next()).find, [home + '/playlists']);
  const found = (ids) => put(env, { found: { q: home + '/playlists', matches: ids.map((id) => ({ id, title: 'List ' + id.slice(-1) })) } }, at(t));
  await found(['PLsomethingelse']); assert.equal((await lists()).lists.length, 3, 'a page that does not hold his lists is not his page'); assert.deepEqual((await next()).find, [], 'not again at once'); t += 4 * H; assert.equal((await next()).find.length, 1); await found([a, b, c]); assert.deepEqual((await next()).find, []);
  // the next day, the laptop was off for two: all are due, and read whole
  t += 48 * H; const n = await next(); assert.deepEqual(n.look.map((l) => [l.id, l.known]), [[a, []], [b, []], [c, []]]); assert.equal((await lists()).daily.waiting, 3); assert.equal(n.find.length, 1);
  await page(a, [...rows('1', 1, 3), ...rows('1', 4, 1)]); await page(b, rows('2', 1, 3)); await put(env, { page: { id: c, why: 'This playlist is private.', kind: 'shut' } }, at(t)); await found([a, b, x]);
  let d = await lists(); assert.deepEqual(d.daily.news.map((v) => [v.id, v.list, v.done]), [[vid('1', 4), 'List 1', false]]); assert.deepEqual([d.daily.n, d.daily.shut, d.lists[2].why, d.lists[2].kept, d.lists[3].id, d.lists[3].on], [4, 1, 'This playlist is private.', 3, x, true]); assert.equal(d.daily.at, t);
  const m = await next(); assert.deepEqual(m.items.map((v) => v.id), [vid('1', 4)], 'only the missing one'); assert.deepEqual(m.look.map((l) => [l.id, l.fresh]), [[x, true]]);
  await page(x, rows('4', 1, 1)); await put(env, { save: { ...V, id: vid('1', 4), segs: segs(5), from: 'playlist' } }, at(t)); d = await lists(); assert.deepEqual(d.daily.news.map((v) => [v.list, v.done]), [['List 4', false], ['List 1', true]]);
  // the private one is tried every day for as long as it stands there, and is fine again when he opens it
  for (let i = 0; i < 6; i++) { t += 25 * H; assert.ok((await next()).look.some((l) => l.id === c), 'day ' + i); await put(env, { page: { id: c, why: 'This playlist is private.', kind: 'shut' } }, at(t)); } t += 25 * H; await page(c, rows('3', 1, 3)); assert.equal((await lists()).daily.shut, 0);
  // Check now: all of them, his channel too, though they were read today
  for (const l of (await next()).look) await page(l.id, l.id === a ? [...rows('1', 1, 3), ...rows('1', 4, 1)] : l.id === b ? rows('2', 1, 3) : rows('4', 1, 1)); if ((await next()).find.length) await found([a, b, c, x]); assert.deepEqual([(await next()).look, (await next()).find], [[], []]); t += 6e4;
  assert.equal((await put(env, { scan: true }, at(t))).doc.daily.waiting, 4); assert.deepEqual([(await next()).look.length, (await next()).find.length], [4, 1]); await page(a, rows('1', 1, 4)); assert.equal((await next()).look.length, 3);
  // what he took off the list does not come back by itself; added by hand it does
  await put(env, { droplist: x }, at(t)); await found([a, b, x]); assert.equal((await lists()).lists.length, 3); await put(env, { addlist: x }, at(t)); assert.equal((await lists()).lists.length, 4);
});

test('the second listening is asked only of a Windows app that leaves the computer alone while he uses it', async () => {
  const env = { USER_DATA: kvList() }, of = async (v, kind = 'laptop') => (await ask(env, 'GET', '', { q: '?app=' + v.replace(/\D/g, '') + 'abcd&kind=' + kind + '&en=1&v=' + v })).doc.better; await put(env, { better: true });
  assert.deepEqual([await of('2.0.484'), await of('2.0.485'), await of('2.0.512'), (await ask(env, 'GET')).doc.better], [false, true, true, true]);
});

test('a second listening that ended in an advert is tried up to nine times, any other three', async () => {
  const H = 3600e3, ad = 'The video stopped playing on this computer. It stood at 0 of 900 seconds, in an advert (playing, ready 4).';
  for (const [why, most] of [[ad, 9], ['The video stopped playing on this computer.', 3]]) {
    const env = { USER_DATA: kvList() }; let t = 1e12, n = 0; const at = () => ({ now: () => t }); await put(env, { save: { ...V, id: vid('e', 1), segs: segs(5) } }, at());
    while (n < 20 && (await ask(env, 'GET', '', { q: '?app=abcd1234&kind=laptop&en=1&v=2.0.999', ...at() })).doc.todo.ear.length) { n++; await put(env, { check: { id: vid('e', 1), tried: true, why, doubts: [] } }, at()); t += 7 * H; } assert.equal(n, most);
  }
});
