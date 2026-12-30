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
  q.call = async (m, b, query) => { if (m === 'PUT') { put.push(b); if (b.save) gone.add(b.save.id); if (b.failed) gone.add(b.failed); return { ok: true, status: 200 }; } assert.match(query, /^\?app=[a-z0-9]{8}&kind=laptop&en=1&v=9(&did=(list|video|read)%20\w+(%20of%20\d)?)?$/); asked++; if (o.off && read.length >= o.off) return { ok: true, doc: { queue: [], videos: [], next: null } }; const items = Array.from({ length: 9 }, (_, i) => ({ id: id(i), listen: o.listen === i })).filter((x) => !gone.has(x.id)); return { ok: true, doc: { queue: [], videos: [], next: { n: items.length, items, read: o.read || [], ...(o.look && asked === 1 ? { look: o.look } : {}), ...(o.find && asked === 1 ? { find: ['fed guy'] } : {}), pause: o.pause || 0 } } }; };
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
  const a = queue({ read: ['PLabcdefghij123'] }); await a.q.look(); assert.deepEqual(a.put[0], { page: { id: 'PLabcdefghij123', title: 'T', items: [[id(1), 'a', 'b', 5]] } });
  const b = queue({ look: [{ id: 'PLabcdefghij123', known: [] }], list: { stage: 'refused', kind: 'shut', why: 'shut' } }); await b.q.look(); assert.deepEqual(b.put[0], { page: { id: 'PLabcdefghij123', why: 'shut' } });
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
test('how many stand open at once goes by the memory that is free, and by whether he sits at the computer', () => {
  const at = (g, a) => new VideoQueue({ videos: {}, log: () => {}, exec: () => null, freeGb: () => g, away: () => a }).lanes();
  assert.deepEqual([at(.3, true), at(.4, true), at(1.5, true), at(.4, false), at(1, false), at(4, false)], [1, 2, 3, 1, 2, 3]);
});
test('the coding practice makes room while a list is at work, and has the computer back when nothing is left', async () => {
  const a = queue(), says = []; a.q.videos.claim = (on) => says.push(on); await a.q.look(); assert.deepEqual(says, [true], 'not given back between two looks');
  for (let i = 0; i < 3; i++) await a.q.look(); assert.deepEqual(says, [true, false]); assert.match(a.q.last ? 'ok' : '', /ok/);
});
