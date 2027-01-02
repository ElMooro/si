'use strict';
// His YouTube playlists in the Windows app (Khalid, 2026-12-28): Google's page in his own browser, a code good once, a key that is used and forgotten.
const test = require('node:test'), assert = require('node:assert/strict'), crypto = require('node:crypto');
const { YouTube } = require('../src/main/youtube'), { parseDeepLink } = require('../src/main/links'), { VideoQueue } = require('../src/main/videos');
const make = (o = {}) => {
  const seen = { opened: [], asked: [], put: [] };
  const y = new YouTube({ log: () => {}, open: async (u) => seen.opened.push(u), fetch: async (u, q) => { seen.asked.push([u, q]); return { ok: o.code !== false, json: async () => ({ access_token: 'session', ...(o.key === false ? {} : { provider_token: 'key' }) }) }; },
    call: async (m, b) => { seen.put.push(b); return b.google.list ? { ok: true, doc: { ok: true } } : o.off ? { ok: false, status: 409, doc: { kind: 'off', error: 'not on' } } : { ok: true, doc: { lists: [{ id: 'PL1', title: 'A', src: 'google' }, { id: 'PL2', title: 'B', src: 'link' }] } }; } });
  return { y, seen };
};
test('it asks to look only, changes the code for a key with the secret kept here, and reads the lists one by one', async () => {
  const { y, seen } = make(), steps = [], p = y.connect((s) => steps.push(s)), u = new URL(seen.opened[0]);
  assert.equal(u.searchParams.get('scopes'), 'https://www.googleapis.com/auth/youtube.readonly'); assert.equal(u.searchParams.get('redirect_to'), 'https://justhodl.ai/app-return.html?for=youtube-pc');
  await y.came(parseDeepLink('justhodl://youtube?code=abcd-1234-efgh')); assert.deepEqual(await p, { ok: true, lists: 1 });
  const b = JSON.parse(seen.asked[0][1].body); assert.equal(b.auth_code, 'abcd-1234-efgh'); assert.equal(crypto.createHash('sha256').update(b.code_verifier).digest('base64url'), u.searchParams.get('code_challenge')); assert.ok(!seen.opened[0].includes(b.code_verifier));
  assert.match(seen.asked[1][0], /logout\?scope=local/); assert.deepEqual(seen.put, [{ google: { token: 'key' } }, { google: { token: 'key', list: 'PL1' } }]); assert.match(steps.at(-1), /“A” \(1 of 1\)/); assert.ok(!JSON.stringify(y).includes('key'));
});
test('a no, a code nobody asked for, a used code and a service that is off are each said once', async () => {
  const a = make(); await a.y.came({ code: 'abcd-1234-efgh' }); assert.equal(a.seen.asked.length, 0, 'nobody pressed Connect');
  let p = a.y.connect(); await a.y.came(parseDeepLink('justhodl://youtube?error=access_denied')); assert.equal((await p).kind, 'no');
  const b = make({ code: false }); p = b.y.connect(); await b.y.came({ code: 'abcd-1234-efgh' }); assert.equal((await p).kind, 'code'); const c = make({ off: true }); p = c.y.connect(); await c.y.came({ code: 'abcd-1234-efgh' }); assert.deepEqual(await p, { ok: false, kind: 'off', why: 'not on' });
  const d = make(), first = d.y.connect(); d.y.connect(); assert.equal((await first).kind, 'again');
  assert.equal(parseDeepLink('justhodl://youtube?code=<x>').code, '');
});
// ---------- the ticked playlists and channels, a few videos at a look ----------
const id = (n) => 'v' + String(n).padStart(10, '0');
const queue = (o = {}) => {
  const put = [], read = [], gone = new Set(), V = { better: false, claim() {}, room: () => o.room || '', state: () => [], find: async () => o.find, list: async (x, known) => { read.push(['list', x, known]); return o.list || { stage: 'done', title: 'T', items: [[id(1), 'a', 'b', 5]] }; }, read: async (x, q) => { read.push([x, q.listen]); const k = (o.kinds || {})[x]; return k ? { stage: 'refused', kind: k, why: k } : { stage: 'done', meta: { id: x, title: 't' }, segs: [[0, 1, 'x']], lang: 'en' }; } };
  const q = new VideoQueue({ videos: V, log: () => {}, exec: () => null, restMs: 0, freeGb: () => .5, version: '9' }); let asked = 0;
  q.call = async (m, b, query) => { if (m === 'PUT') { if (b.reading) return { ok: true, status: 200 }; put.push(b); if (b.save) gone.add(b.save.id); if (b.failed) gone.add(b.failed); return { ok: true, status: 200 }; } assert.match(query, /^\?app=[a-z0-9]{8}&kind=laptop&en=1&v=9(&did=(list|video|read|save)%20\w+(%20of%20\d)?)?$/); asked++; if (o.off && read.length >= o.off) return { ok: true, doc: { queue: [], videos: [], next: null } }; const items = Array.from({ length: 9 }, (_, i) => ({ id: id(i), listen: o.listen === i })).filter((x) => !gone.has(x.id)); return { ok: true, doc: { queue: [], videos: [], next: { n: items.length, items, read: o.read || [], ...(o.look && asked === 1 ? { look: o.look } : {}), ...(o.find && asked === 1 ? { find: ['fed guy'] } : {}), pause: o.pause || 0 } } }; };
  return { q, put, read };
};
test('five at a look, saved as a playlist\'s; a break is a break; a robot question or two that do not open stop it for hours', async () => {
  const a = queue(); await a.q.look(); assert.equal(a.read.length, 5); assert.ok(a.read.every((x) => x[1] === false)); assert.equal(a.put.filter((b) => b.save && b.save.from === 'playlist').length, 5);
  const b = queue({ pause: 9 }); await b.q.look(); assert.equal(b.read.length, 0);
  const c = queue({ kinds: { [id(1)]: 'bot' } }); await c.q.look(); assert.equal(c.read.length, 2); assert.equal(c.put.at(-1).hold.ms, 6 * 3600e3); assert.ok(!c.put.some((x) => x.failed), 'the video is not to blame');
  const d = queue({ kinds: { [id(0)]: 'load', [id(1)]: 'captions' } }); await d.q.look(); assert.equal(d.read.length, 2); assert.equal(d.put.at(-1).hold.ms, 3 * 3600e3);
  const e = queue({ kinds: { [id(0)]: 'silent' }, listen: 1 }); await e.q.look(); assert.deepEqual(e.read.slice(0, 2), [[id(0), false], [id(1), true]]); assert.equal(e.read.length, 2, 'a video that is listened to takes its whole length'); assert.equal(e.put[0].kind, 'silent');
});
test('his lists come before the check against the sound, which has its turn after fifteen of them and when they are done', async () => {
  const a = queue(), order = []; a.q.checks = async (d, soon, listen = true) => { order.push(listen ? 'listens' : 'looks'); }; const read = a.q.videos.read; a.q.videos.read = (...x) => { order.push('video'); return read(...x); };
  await a.q.look(); assert.deepEqual(order, ['video', 'video', 'video', 'video', 'video', 'looks']); await a.q.look(); assert.deepEqual(order.slice(6), ['video', 'video', 'video', 'video', 'looks']);
  await a.q.look(); assert.deepEqual(order.slice(11), ['listens'], 'nothing left of the lists'); a.q.sinceEar = 14; const b = queue(); b.q.checks = a.q.checks; b.q.sinceEar = 14; order.length = 0; await b.q.look(); assert.deepEqual(order, ['listens']);
});
test('five in a row after a pause, then one about every minute and a half, and no faster by opening the app again', () => {
  const { pace } = require('../src/shared/list-work.js'); let had = null, now = 1e12; const waits = [];
  for (let i = 0; i < 8; i++) { const p = pace(had, now); had = JSON.parse(JSON.stringify(p.keep)); waits.push(p.wait); now += Math.max(p.wait, 0) + 20e3; }
  assert.ok(waits.slice(0, 5).every((w) => w === 3000), waits.join()); assert.ok(waits.slice(7).every((w) => w > 60e3 && w <= 90e3), waits.join());
  let n = 0; had = null; now = 1e12; const end = now + 3600e3; while (now < end) { const p = pace(had, now); had = p.keep; now += p.wait + 1000; n++; } assert.ok(n >= 40 && n <= 48, 'an hour: ' + n);
  assert.equal(pace({ n: 0, at: 1e12 + 9e9 }, 1e12).wait, 3000, 'a clock that was wrong once stops nothing'); assert.equal(pace({ n: 0, at: 1e12 }, 1e12 + 3600e3).keep.n, 4);
});
test('a page that never answers does not stop the lists for good, and the laptop stays awake only when he said so', async () => {
  const { VideoQueue } = require('../src/main/videos'), said = []; const a = queue(); a.q.awake = (x) => said.push(x); const call = a.q.call; a.q.call = async (...x) => { const r = await call(...x); if (r.doc) r.doc.awake = true; return r; }; await a.q.look(); assert.deepEqual(said, [true]);
  const b = queue(); b.q.awake = (x) => said.push(x); await b.q.look(); assert.equal(said.at(-1), false); assert.equal(typeof VideoQueue, 'function');
  const c = queue({ kinds: { [id(0)]: 'net' } }); await c.q.look(); assert.equal(c.q.did, 'video net'); assert.equal(c.read.length, 1);
});
test('a list he stops in the middle stops before the next video', async () => { const a = queue({ off: 2 }); await a.q.look(); assert.equal(a.read.length, 2); });
test('a list\'s own page is read first, down to what he has; a shut one says why', async () => {
  const a = queue({ read: ['PLabcdefghij123wxyz'] }); await a.q.look(); assert.deepEqual(a.put[0], { page: { id: 'PLabcdefghij123wxyz', title: 'T', items: [[id(1), 'a', 'b', 5]] } });
  const b = queue({ look: [{ id: 'PLabcdefghij123wxyz', known: [] }], list: { stage: 'refused', kind: 'shut', why: 'shut' } }); await b.q.look(); assert.deepEqual(b.put[0], { page: { id: 'PLabcdefghij123wxyz', why: 'shut', kind: 'shut' } });
  const c = queue({ look: [{ id: '@fedguy', channel: true, known: [] }], list: { stage: 'done', as: 'UU' + 'x'.repeat(22), title: 'Fed Guy', items: [[id(3), 'a', 'z', 5]] } }); await c.q.look(); assert.deepEqual(c.put[0], { page: { id: '@fedguy', as: 'UU' + 'x'.repeat(22), title: 'Fed Guy', items: [[id(3), 'a', '', 5]] } });
  const d = queue({ look: [{ id: 'UU' + 'x'.repeat(22), channel: true, known: [id(1)] }], list: { stage: 'done', title: 'Uploads from Fed Guy', part: true, items: [[id(1), 'a', 'z', 5]] } }); await d.q.look(); assert.deepEqual(d.read[0], ['list', 'UU' + 'x'.repeat(22), [id(1)]]); assert.deepEqual(d.put[0].page, { id: 'UU' + 'x'.repeat(22), items: [[id(1), 'a', '', 5]], part: true });
});
test('a name he typed on the phone is looked up here, before anything else', async () => {
  const m = [{ id: 'UC' + 'x'.repeat(22), title: 'Fed Guy' }], a = queue({ find: { stage: 'found', matches: m } }); await a.q.look(); assert.deepEqual(a.put[0], { found: { q: 'fed guy', matches: m, why: '' } });
});
// ---------- the laptop is shut while a video plays (his first video, 2026-12-28) ----------
test('a video that stands still after the computer slept is taken again later; one that stands still without a sleep is the video\'s own fault', async (t) => {
  const { Videos } = require('../src/main/videos'), real = Date.now;
  for (const [jumps, kind] of [[[0, 7200e3, 80e3, 80e3, 80e3, 80e3, 80e3], 'net'], [[0, 80e3, 80e3, 80e3, 80e3, 80e3], 'stuck']]) {
    let off = 0, looks = 0; Date.now = () => real() + off; t.after(() => { Date.now = real; });
    class Win { constructor() { this.webContents = { setAudioMuted() {}, setWindowOpenHandler() {}, on() {}, executeJavaScript: async (s) => { if (/look\(\)/.test(s)) { off += jumps[looks++] || 0; return JSON.stringify({ stage: 'advert', heard: 0, meta: { id: 'aaaaaaaaaaa' } }); } return true; } }; } on() {} loadURL() { return Promise.resolve(); } isDestroyed() { return false; } destroy() {} }
    const v = new Videos({ BrowserWindow: Win, session: { fromPartition: () => ({ setPermissionRequestHandler() {}, on() {}, protocol: { handle() {} } }) }, log: () => {}, standIn: '/nowhere' });
    const r = await v.read('aaaaaaaaaaa', { listen: 'only' }); Date.now = real; assert.equal(r.kind, kind, JSON.stringify(r));
  }
});
test('an advert that plays on is waited out, up to half an hour; one that stands still is not', async (t) => {
  const { Videos } = require('../src/main/videos'), real = Date.now;
  for (const [moves, least, most] of [[true, 1800, 2400], [false, 300, 500]]) {
    let off = 0, looks = 0; Date.now = () => real() + off; t.after(() => { Date.now = real; });
    class Win { constructor() { this.webContents = { setAudioMuted() {}, setWindowOpenHandler() {}, on() {}, executeJavaScript: async (s) => { if (/look\(\)/.test(s)) { off += looks++ ? 80e3 : 0; return JSON.stringify({ stage: 'advert', heard: 0, length: 900, ad: moves ? looks * 80 : 7, meta: { id: 'aaaaaaaaaaa' } }); } return true; } }; } on() {} loadURL() { return Promise.resolve(); } isDestroyed() { return false; } destroy() {} }
    const v = new Videos({ BrowserWindow: Win, session: { fromPartition: () => ({ setPermissionRequestHandler() {}, on() {}, protocol: { handle() {} } }) }, log: () => {}, standIn: '/nowhere' });
    const r = await v.read('aaaaaaaaaaa', { listen: 'only' }); Date.now = real; assert.equal(r.kind, 'stuck', JSON.stringify(r)); assert.match(r.why, /in an advert/); assert.ok(off / 1000 >= least && off / 1000 <= most, String(off));
  }
});
test('how many stand open at once goes by the memory that is free, and by whether he sits at the computer', () => {
  const at = (g, a) => new VideoQueue({ videos: {}, log: () => {}, exec: () => null, freeGb: () => g, away: () => a }).lanes();
  assert.deepEqual([at(.3, true), at(.4, true), at(1.5, true), at(.4, false), at(1, false), at(4, false)], [1, 2, 3, 1, 1, 1], 'one at a time while he works (Khalid, 2027-01-01: "My system is very slow and isnt loading")');
});
test('his coding practice goes on beside a list: on his laptop 52 videos came in in 26 minutes with it at work (2026-12-30)', async () => {
  const a = queue(), says = []; a.q.videos.claim = (on) => says.push(on); for (let i = 0; i < 4; i++) await a.q.look(); assert.deepEqual(says, []); assert.ok(a.q.last && a.q.last.many === 1);
});

// Khalid, 2027-01-01: "it hasnt extracted nor stored anything into my brain yet": a new list waited behind a video of an hour that was only being checked
test('what he adds goes before a check that is under way, from here at once and from the phone within two minutes; what hangs is begun again', async () => {
  const a = queue(); let rushed = 0, end; a.q.videos.rush = () => { rushed++; end(); }; a.q.checks = () => new Promise((ok) => { end = ok; }); a.q.call = async () => ({ ok: true, doc: { queue: [], videos: [], next: null } });
  const going = a.q.look(); await new Promise((r) => setTimeout(r, 5)); await a.q.look(); assert.equal(rushed, 0, 'an ordinary look waits'); await a.q.look(true); assert.equal(rushed, 1); a.q.checks = async () => {}; await going; clearTimeout(a.q.on);
  const b = queue(); let doc = { queue: [], next: { n: 0, look: [] } }, done; b.q.askMs = 5; b.q.mine = async () => ({ ok: true, doc }); b.q.videos.rush = () => done(); b.q.ear = () => new Promise((ok) => { done = ok; }); let over = false; const p = b.q.hear({ id: id(1) }, doc).then(() => { over = true; });
  await new Promise((r) => setTimeout(r, 30)); assert.equal(over, false); doc = { queue: [], next: { n: 0, look: [{ id: 'PLabcdefghij1' }] } }; await p; assert.equal(over, true); assert.equal(b.q.again, true);
  const c = queue(); let fresh = 0; c.q.videos.afresh = () => { fresh++; }; c.q.call = () => new Promise(() => {}); c.q.look(); const now = Date.now(); assert.equal(c.q.still(now + 6e5), false); assert.equal(c.q.still(now + 13 * 6e4), false, 'asked twice'); c.q.call = async () => ({ ok: true, doc: { queue: [], videos: [], next: null } }); assert.equal(c.q.still(now + 14 * 6e4), true); assert.equal(fresh, 1); await new Promise((r) => setTimeout(r, 20)); assert.equal(c.q.busy, false); assert.equal(c.q.did, 'restarted');
});
test('a list he adds on the phone goes before the rest of the one being read', async () => {
  const a = queue(), call = a.q.call; let n = 0; a.q.call = async (...x) => { const r = await call(...x); if (r.doc && r.doc.next && ++n === 3) r.doc.next.look = [{ id: 'PLabcdefghij1', known: [], fresh: true }]; return r; };
  await a.q.look(); assert.ok(a.read.length < 5, String(a.read.length)); for (let i = 0; i < 40 && a.read.length < 5; i++) await new Promise((r) => setTimeout(r, 50)); assert.ok(a.read.length >= 5, 'it goes on by itself');
});

test('the lists are asked for past the pages first, by the chart tab when that fails, and what does not arrive is told', async () => {
  const { VideoQueue } = require('../src/main/videos'), tok = async () => ({ access_token: 'tok', expires_at: Date.now() / 1000 + 3600 }), sent = [], pages = [];
  const made = (direct, page, session = tok) => new VideoQueue({ videos: {}, log: () => {}, exec: () => { pages.push(1); return page; }, session, direct });
  assert.deepEqual((await made(async (...x) => { sent.push(x); return { ok: true, status: 200, doc: { a: 1 } }; }, null).call('PUT', { b: 1 })).doc, { a: 1 }); assert.deepEqual(sent, [['PUT', { b: 1 }, 'tok', '']]); assert.equal(pages.length, 0, 'no page is needed');
  const page = { ok: true, status: 200, doc: { p: 1 } };
  for (const bad of [async () => { throw new Error('no'); }, async () => ({ ok: false, status: 503 }), async () => ({ ok: false, status: 401 })]) assert.deepEqual(await made(bad, page).call('GET'), page);
  assert.deepEqual(await made(async () => assert.fail('no sign-in'), page, async () => null).call('GET'), page); assert.equal((await made(async () => ({ ok: false, status: 409 }), page).call('GET')).status, 409);
  assert.equal(await made(async () => { throw new Error('no'); }, null).call('GET'), null);
  const a = queue({ look: [{ id: 'PLabcdefghij1', known: [] }] }), call = a.q.call; a.q.call = (m, b, u) => (m === 'PUT' && b.page ? Promise.resolve(null) : call(m, b, u)); await a.q.look(); assert.equal(a.q.lost.id, 'PLabcdefghij1');
  const b = queue(), cb = b.q.call; b.q.call = (m, x, u) => (m === 'PUT' && x.save ? Promise.resolve({ ok: false, status: 503 }) : cb(m, x, u)); await b.q.look(); assert.equal(b.q.did, 'save 503'); assert.equal(b.q.took.size, 0, 'it comes again');
});
