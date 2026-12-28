// The Brain page with a YouTube link pasted into it, in the app's own window: the page and scripts are this repository's, the
// notes' address is answered by the Worker's own file (brain-videos.js) over an empty store, and a page of ours stands in for the
// video page. No test opens YouTube or his notes. Run: electron e2e/brain-video.e2e.cjs  (pictures in e2e/out/)
const { app, BrowserWindow, session, net, ipcMain, clipboard } = require('electron');
const fs = require('node:fs'), os = require('node:os'), path = require('node:path');
const { Videos, VideoQueue } = require('../src/main/videos');
const ROOT = path.join(__dirname, '..', '..'), out = path.join(__dirname, 'out'), dir = fs.mkdtempSync(path.join(os.tmpdir(), 'jh-brainv-'));
fs.mkdirSync(out, { recursive: true });
app.setPath('userData', path.join(dir, 'data'));
for (const f of ['watch.html', 'timedtext.json', 'playlist.html']) fs.copyFileSync(path.join(__dirname, '..', 'test', 'fixtures', 'video', f), path.join(dir, f));
{ const n = 16000 * 8, b = Buffer.alloc(44 + n * 2); b.write('RIFF', 0); b.writeUInt32LE(36 + n * 2, 4); b.write('WAVEfmt ', 8); b.writeUInt32LE(16, 16); b.writeUInt16LE(1, 20); b.writeUInt16LE(1, 22); b.writeUInt32LE(16000, 24); b.writeUInt32LE(32000, 28); b.writeUInt16LE(2, 32); b.writeUInt16LE(16, 34); b.write('data', 36); b.writeUInt32LE(n * 2, 40); for (let i = 0; i < n; i++) b.writeInt16LE(Math.round(8000 * Math.sin(i / 16000 * 440 * 6.283)), 44 + i * 2); fs.writeFileSync(path.join(dir, 'speech.wav'), b); }
let bad = 0;
const check = (name, ok, x) => { if (!ok) bad++; console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}  ${x === undefined ? '' : JSON.stringify(x).slice(0, 500)}`); };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (f, ms = 15000) => { for (const end = Date.now() + ms; Date.now() < end;) { const x = await f().catch(() => null); if (x) return x; await sleep(150); } return null; };
app.on('window-all-closed', () => {});
setTimeout(() => { console.log('FAIL  finished in time'); app.exit(1); }, 200000);
const AUTH = 'window.JustHodlAuth={init:async()=>{},getUser:()=>({id:"owner"}),getAccessToken:async()=>"t",onChange(){},openSignIn(){}};';
process.on('unhandledRejection', (e) => { console.log('FAIL  ' + (e && e.stack || e)); app.exit(1); });
app.whenReady().then(async () => {
  const W = await import('data:text/javascript;base64,' + fs.readFileSync(path.join(ROOT, 'cloudflare/workers/justhodl-data-proxy/src/brain-videos.js')).toString('base64'));
  const m = new Map(), kv = { get: async (k) => (m.has(k) ? m.get(k) : null), put: async (k, v) => { m.set(k, v); }, delete: async (k) => { m.delete(k); } };
  const deps = { resolveIdentity: async (rq) => ({ role: rq.headers.get('authorization') === 'Bearer t' ? 'owner' : 'anon' }), storeFor: () => 'me', corsHeaders: () => ({ 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': '*', 'Access-Control-Allow-Methods': '*' }), bodyOf: async (r, n) => { const t = await r.text(); return t.length > n ? null : t; } };
  const calls = [];
  // Google's service, as far as the playlists ask it
  const google = async (a, o) => { const u = new URL(a), g = (k) => u.searchParams.get(k), J = (d) => new Response(JSON.stringify(d)); if (o.headers.Authorization !== 'Bearer key-of-one-hour-in-a-test') return new Response('{}', { status: 401 }); if (/playlists$/.test(u.pathname)) return J({ items: [{ id: 'PLprivateprivat', snippet: { title: 'Macro, private' }, contentDetails: { itemCount: 2 }, status: { privacyStatus: 'private' } }] }); if (/playlistItems$/.test(u.pathname)) return J({ items: [['capt0000005', '2026-12-05'], ['auto0000005', '2026-12-09']].map(([v, d]) => ({ snippet: { title: 'Test ' + v, videoOwnerChannelTitle: 'Chan' }, contentDetails: { videoId: v, videoPublishedAt: d + 'T00:00:00Z' } })) }); return J({ items: [] }); };
  const { YouTube } = require('../src/main/youtube');
  const serve = async (rq) => {
    const u = new URL(rq.url), cors = deps.corsHeaders();
    if (rq.method === 'OPTIONS') return new Response(null, { status: 204, headers: cors });
    if (u.pathname === '/owner-api/brain-videos') { calls.push(rq.method); return W.brainVideos(rq, { USER_DATA: kv }, u, { ...deps, ask: google }); }
    if (u.pathname === '/brain') return new Response(JSON.stringify({ notes: [{ id: 'n1', cat: 'rule', text: 'A test rule of the test', created: 1000 }, ...await W.videoNotes({ USER_DATA: kv }, 'me')], ok: true }), { headers: { ...cors, 'content-type': 'application/json' } });
    if (u.hostname === 'justhodl.ai') {
      if (u.pathname === '/auth.js') return new Response(AUTH, { headers: { 'content-type': 'text/javascript' } });
      if (/^\/(brain\.html|jh-brain-video\.js|jh-brain-lists\.js)$/.test(u.pathname)) return new Response(fs.readFileSync(path.join(ROOT, u.pathname)), { headers: { 'content-type': u.pathname.endsWith('.js') ? 'text/javascript' : 'text/html; charset=utf-8' } });
    }
    return new Response('', { status: 404, headers: cors });
  };
  const videos = new Videos({ BrowserWindow, session, net, log: () => {}, libDir: path.join(__dirname, '..', 'build', 'listen'), standIn: dir });
  ipcMain.handle('page:video', (e, id, o) => videos.read(id, o, (at) => { if (!e.sender.isDestroyed()) e.sender.send('page:video:at', at); }));
  ipcMain.on('page:video:stop', (e, id) => videos.stop(id));
  ipcMain.handle('page:videos', () => videos.state());
  // the browser's part of the way: Google said yes, and its code comes back at once
  let page = null; const yt = new YouTube({ log: () => {}, open: () => { if (yt.dead) { yt.dead = false; return; } setTimeout(() => yt.came({ code: 'a-code-of-a-test' }), 300); }, call: (m, b) => page.call(m, b), fetch: async (u) => ({ ok: true, json: async () => ({ access_token: 'x', provider_token: 'key-of-one-hour-in-a-test' }) }) });
  ipcMain.handle('page:youtube', (e) => yt.connect((t) => e.sender.send('page:youtube:at', t)));
  const open = async (inApp, width = 1200, height = 900) => {
    const ses = session.fromPartition('page-' + Math.random()); ses.protocol.handle('https', serve);
    const w = new BrowserWindow({ show: true, width, height, useContentSize: true, webPreferences: { session: ses, sandbox: true, contextIsolation: true, ...(inApp ? { preload: path.join(__dirname, '..', 'src', 'preload', 'page.js') } : {}) } });
    w.webContents.on('console-message', (e) => { if (e.level === 'error' && !/404|Failed to load/.test(e.message)) console.log('page: ' + e.message.slice(0, 300)); });
    await w.loadURL('https://justhodl.ai/brain.html');
    const js = (s) => w.webContents.executeJavaScript(s, true), y = (k) => `document.querySelector('[data-y="${k}"]')`;
    await until(() => js('!!document.querySelector("[data-video-ready]")&&!!document.querySelector(".note")'));
    return { w, js, y, shot: async (n) => fs.writeFileSync(path.join(out, n + '.png'), (await w.webContents.capturePage()).toPNG()), go: (t) => js(`${y('in')}.value=${JSON.stringify(t)};${y('go')}.click()`), text: (k) => js(`(${y(k)}.hidden?'':${y(k)}.innerText)`) };
  };
  const p = await open(true);
  await p.go('hello'); check('something that is no link is said to be none', /not a link to a YouTube video/.test(await p.text('say')));
  await p.go('https://youtu.be/auto0000001?si=xyz');
  const done = await until(() => p.text('doc').then((t) => /Saved to your brain/.test(t) && t));
  check('a pasted link is written out, shown with its title, channel and day, and saved by itself', /A test video/.test(done) && /A test channel · Dec 1, 2026/.test(done) && /Bank reserves fell again/.test(done) && m.has('bvid:me:auto0000001'), done);
  await p.shot('brain-video');
  await p.js(`${p.y('copy')}.click()`); await sleep(300);
  const clip = String(await clipboard.readText()).replace(/\r\n/g, '\n'); check('one press copies the text', /^A test video\nA test channel, Dec 1, 2026\nhttps:\/\/www\.youtube\.com\/watch\?v=auto0000001\n\nBank reserves fell again/.test(clip), clip);
  const note = await until(() => p.js('(document.querySelector(".note.isvideo")||{}).innerText')); check('the note is in the brain, marked as the video\'s words', /Video/.test(note) && /not Khalid’s own words/.test(note), note);
  const before = m.get('bvnotes:me');
  await p.go('https://www.youtube.com/watch?v=auto0000001&t=30s');
  check('the same video is not saved twice', !!await until(() => p.text('doc').then((t) => /not saved twice/.test(t))) && m.get('bvnotes:me') === before);
  await p.go('https://www.youtube.com/shorts/priv0000001');
  check('a private video is told plainly', !!await until(() => p.text('say').then((t) => /This video is private/.test(t))), await p.text('say'));
  await p.js(`document.getElementById('note-input').value='https://m.youtube.com/watch?v=capt0000001';document.getElementById('add-btn').click()`);
  check('a link typed into the note box is taken as a video too', !!await until(async () => m.has('bvid:me:capt0000001')));
  p.w.destroy();

  // a phone: no reader in the page. The link waits; the app's own look at the list writes it out; the page shows it
  const f = await open(false, 390, 844);
  await f.go('youtube.com/live/list0000001');
  check('without the app the link waits on his list', !!await until(() => f.text('say').then((t) => /Your computer writes it out/.test(t))), await f.text('say'));
  check('nothing is wider than a phone', await f.js('document.documentElement.scrollWidth<=innerWidth'), await f.js('[...document.querySelectorAll("body *")].filter(e=>e.getBoundingClientRect().right>innerWidth+1).slice(0,6).map(e=>e.tagName+"#"+e.id+"."+e.className+Math.round(e.getBoundingClientRect().right))'));
  await f.shot('brain-video-phone');
  let token = '';
  const q = new VideoQueue({ videos, log: (x) => console.log('log ' + x), exec: (s) => f.js(s) });
  const n = await q.look(); check('the app takes the waiting list by itself', n === 1 && m.has('bvid:me:list0000001'), { n, queue: JSON.parse(m.get('bvidx:me')).queue });
  await f.js('JustHodlAuth.getAccessToken=async()=>"";0');
  q.session = async () => { token = 'asked'; return { access_token: 't', expires_at: Date.now() / 1000 + 3600 }; };
  const r = await q.call('GET'); check('a page with no sign-in: the app uses the one this computer is allowed', token === 'asked' && r.ok && r.doc.videos.length === 3, r.status);
  check('only videos of the list in the store, no transcript lost', JSON.parse(m.get('bvnotes:me')).length === 3);
  // ---- his playlists (Khalid, 2026-12-28: "i can check in which playlist i want videos of extracted")
  {
    const g = await open(true), L = (k) => g.js(`(document.querySelector('[data-y="lists"]').innerText||'')`), lq = new VideoQueue({ videos, log: (x) => console.log('log ' + x), exec: (s) => g.js(s), restMs: 0 }); page = lq; lq.pc = '0';
    await until(() => L().then((t) => /Connect YouTube/.test(t)));
    yt.dead = true; await g.js(`document.querySelector('[data-l="connect"]').click()`); check('when Google blocks him, the box says why and where to put it right, and the button stays open', !!await until(() => L().then((t) => /Did Google say access is blocked/.test(t) && /Open the list of test users/.test(t))) && await g.js(`!document.querySelector('[data-l="connect"]').disabled`), await L());
    await g.js(`document.querySelector('[data-l="connect"]').click()`);
    const t1 = await until(() => L().then((t) => /Macro, private/.test(t) && /Tick the playlists/.test(t) && !/blocked/.test(t) && t)); check('one press connects YouTube and shows his playlists, the private one too, with nothing ticked', !!t1 && await g.js('document.querySelectorAll("[data-pick]:checked").length') === 0, t1);
    await g.js(`document.querySelector('[data-list]').click()`); const t2 = await until(() => L().then((t) => /Test auto0000005/.test(t) && t)); check('a press on a playlist shows its videos', /Test capt0000005/.test(t2) && /Waiting/.test(t2), t2);
    const none = await lq.call('GET'); check('nothing is taken before he ticks', none.doc.next === null);
    await g.js(`document.querySelector('[data-pick]').click()`); await until(() => L().then((t) => /2 videos to go/.test(t)));
    await g.go('https://www.youtube.com/playlist?list=PLmacromacro123&si=x'); await until(() => L().then((t) => /Playlist added/.test(t))); check('a playlist\'s link is taken too', (await lq.call('GET')).doc.next.read[0] === 'PLmacromacro123');
    const a = await lq.look(), b = await lq.look(), d = await lq.call('GET', undefined, '?lists=1'), [P, Q] = d.doc.lists; check('the ticked playlists are written out into his brain, one by one', a === 2 && b === 2 && P.done === 2 && P.left === 0 && Q.title === 'My macro list' && Q.n === 3 && Q.done === 2 && Q.failed === 1, { a, b, P, Q });
    await g.js(`location.reload();0`); await sleep(500); await until(() => L().then((t) => /My macro list/.test(t))); await g.js(`document.querySelectorAll('[data-list]')[1].click()`); const t3 = await until(() => L().then((t) => /This video is private/.test(t) && t)); check('each says where it stands, and a shut one says why', /all done/.test(t3) && /In your brain/.test(t3), t3); await g.shot('brain-playlists');
    await g.js(`document.querySelector('[data-video]').click()`); check('a press on a written one opens its text', !!await until(() => g.text('doc').then((t) => /Bank reserves fell again/.test(t))));
    const s1 = await videos.list('PLshutshutshut1'); check('a private playlist\'s link says what to do', s1.kind === 'shut' && /Connect YouTube/.test(s1.why), s1);
    g.w.setContentSize(390, 844); await sleep(400); check('the playlists fit a phone\'s width', await g.js('document.documentElement.scrollWidth<=innerWidth')); await g.shot('brain-playlists-phone'); g.w.destroy();
    const before = JSON.parse(m.get('bvnotes:me')); m.delete('bvlists:me'); m.delete('bvfails:me'); const ix = JSON.parse(m.get('bvidx:me')); ix.videos = ix.videos.filter((v) => !v.from); m.set('bvidx:me', JSON.stringify(ix)); m.set('bvnotes:me', JSON.stringify(before.filter((n) => !/0000005|0000009/.test(n.video))));   // the checks below count the single ones
  }

  // is it written down right? The look above checked what needs no listening; his press lets the second listener in
  await f.js('JustHodlAuth.getAccessToken=async()=>"t";0');
  const one = () => JSON.parse(m.get('bvid:me:auto0000001')), text = JSON.stringify(one().lines);
  check('every video was checked for holes without being asked', one().video.check && one().video.check.level === 1 && one().video.check.gaps.length === 0, one().video.check);
  const c = await open(true); await until(() => c.js(`!${c.y('big')}.hidden`));
  check('the large download waits for his press, with its size', /650 MB/.test(await c.text('big')) && !videos.better, await c.text('big'));
  await c.js(`${c.y('better')}.click()`); check('one press turns it on for his computers', !!await until(async () => JSON.parse(m.get('bvidx:me')).better === true) && await c.js(`${c.y('big')}.hidden`));
  videos.says = 'Bank reserves rose again and repo rates jumped by 14 billion';
  const v2 = new VideoQueue({ videos, log: (x) => console.log('log ' + x), exec: (s) => c.js(s) });
  for (let i = 0; i < 4 && !(one().video.check.level === 2); i++) await v2.look();
  const d = one(); check('the second listener heard something else: marked with its time, the text left as it was', d.video.check.level === 2 && d.doubts.some((x) => x.said.includes('fell') && x.maybe.includes('rose') && x.kind === 'words') && JSON.stringify(d.lines) === text, d.doubts);
  const nt = JSON.parse(m.get('bvnotes:me')).find((x) => x.video === 'auto0000001'); check('the note tells the AI which sentences to leave out', nt.doubt.length > 0 && nt.doubt.every((p) => nt.text.includes(p)) && nt.compared === true && nt.words_from === "YouTube's automatic captions", nt.doubt);
  await c.go('https://youtu.be/auto0000001'); const seen = await until(() => c.text('doc').then((t) => /or “/.test(t) && t));
  check('the page shows the mark beside the words, with the time to hear it', /A second listener heard [\d.]+% of the words the same and something else in \d/.test(seen) && await c.js(`[...document.querySelectorAll('#yt-box .y-or')].pop().href.includes('auto0000001&t=')`), seen);
  await c.shot('brain-video-check');
  c.w.setContentSize(390, 844); await sleep(400); check('and nothing is wider than a phone', await c.js('document.documentElement.scrollWidth<=innerWidth')); await c.shot('brain-video-check-phone');
  app.exit(bad ? 1 : 0);
});
