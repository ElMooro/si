// His phone writes videos out too, while the app is on the screen (Khalid, 2026-12-28: "Yes add it to my phone"). The page of YouTube stands
// behind the app's screens (Tube.java) on this phone's own connection, and the scripts are the ones of the Windows app. Captions only: a video
// nobody captioned, and the check against the sound, stay with his computer. While his computer is at it, the phone leaves the lists to it.
import VIDEO from 'text:desktop/src/shared/video-reader.js';
import LISTS from 'text:desktop/src/shared/playlist-reader.js';
import inPage from 'desk/shared/in-page';
import { LIST, NAMED, SHELF, due, lists, names, pace, saveOf, words, work } from 'desk/shared/list-work';
import { get, set, signal } from './store.js';
import { native } from './native.js';
import { token } from './auth.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms)), MIN = 60000;
const q = (o) => native('tube', o), no = (kind, why) => ({ stage: 'refused', kind, why });
export const at = signal(null);                                                                 // what the phone is reading now: { title } or null
let chain = Promise.resolve(), can = null, turn = 0;

// does this phone's app have the page behind the screens? (an app from before says that it needs a newer version)
export const able = () => (can = can || q({ do: 'net' }).then((r) => !!r && 'metered' in r, () => false));
// What is under way is written down, so that a visit that ends in the middle is known at the next one: it then goes last, and the rest gets its turn
// (his phone, 2026-12-28: a video with five minutes of adverts stood before his channel, and the app was closed before that).
const under = (what, id) => set('tubeBegan', { what, id, at: Date.now() });
const over = (r) => { const b = get('tubeBegan'); if (!b) return; const cut = r.kind === 'stopped' || r.kind === 'net'; set('tubeDid', cut ? `${b.what} ${r.kind} ${Math.round((Date.now() - b.at) / 1000)}s` : ''); set('tubeBegan', undefined); set('tubeCut', cut ? { what: b.what, id: b.id } : undefined); };
const inTurn = (f) => { const p = chain.then(() => { if (document.hidden) throw new Error('closed'); q({ do: 'awake', on: true }).catch(() => {}); return f(); }).catch((e) => (/^closed/.test(e.message) ? no('stopped', 'Stopped.') : /^net/.test(e.message) ? no('net', 'This phone could not reach YouTube.') : no('fault', 'The phone could not read this page: ' + String(e.message).slice(0, 160)))).then((r) => { at.set(null); over(r); q({ do: 'awake', on: settings().on && settings().awake }).catch(() => {}); return q({ do: 'close' }).then(() => r, () => r); }); chain = p; return p; };
const js = async (code) => { if (document.hidden) throw new Error('closed'); return q({ do: 'js', code }); };

async function page(path, known = [], early = null) {
  await q({ do: 'open', url: 'https://www.youtube.com/' + path }); let seen = Date.now(), n = -1, grew = seen, fault = '';
  while (Date.now() - grew < 90000) {
    await sleep(1200);
    const raw = await js(inPage({ when: `document.body&&document.readyState!=='loading'`, name: '__jhList', script: LISTS, each: `window.__jhListKnown=${JSON.stringify(known)};` })), r = raw ? JSON.parse(raw) : null, there = r && r.stage !== 'fault';
    if (there && r.stage !== 'reading') return r;
    if (r && !there) fault = r.why; if (there) seen = Date.now();
    if (Date.now() - seen > 45000) return fault ? no('fault', fault) : no('net', 'YouTube did not open on this phone.');
    if (r && r.n > n) { n = r.n; grew = Date.now(); }
    if (r && r.n && early) { const e = early; early = null; await e(JSON.parse(await js('__jhList.sofar()'))); }
  }
  return no('stuck', 'Reading the list took too long.');
}
const videos = {
  room: () => 'phone', state: () => [], busy: () => !!at.value,
  find: (name) => inTurn(async () => {
    if (SHELF.test(name)) return page(name.split('/').map(encodeURIComponent).join('/').replace(/^%40/, '@') + '?hl=en');
    const ask = (sp) => page('results?search_query=' + encodeURIComponent(name.slice(0, 100)) + '&sp=' + sp + '&hl=en'), a = await ask('EgIQAg%3D%3D'); if (a.stage !== 'found') return a;
    const b = await ask('EgIQAw%3D%3D'); return { stage: 'found', matches: [...a.matches.filter((m) => /^UC/.test(m.id)).slice(0, 6), ...(b.matches || []).filter((m) => /^PL/.test(m.id)).slice(0, 6)] };
  }),
  list: (id, known, early) => (!LIST.test(id) && !NAMED.test(id) ? Promise.resolve(no('address', 'That is not a playlist.')) : inTurn(async () => {
    at.set({ title: 'a list of videos' }); under('list', id);
    if (LIST.test(id)) return page('playlist?list=' + id + '&hl=en', known, early);
    const c = await page(id.split('/').map(encodeURIComponent).join('/').replace(/^%40/, '@') + '?hl=en'); if (c.stage !== 'channel') return c;
    const l = await page('playlist?list=UU' + c.id.slice(2) + '&hl=en', known, early && ((x) => early({ ...x, as: 'UU' + c.id.slice(2), title: c.title }))); return l.stage === 'done' ? { ...l, as: 'UU' + c.id.slice(2), title: c.title } : l;
  })),
  read: (id) => inTurn(async () => {
    at.set({ title: 'a video' }); under('video', id); await q({ do: 'open', url: 'https://www.youtube.com/watch?v=' + id + '&hl=en' }); const start = Date.now(); let last = null, seen = start, fault = '';
    for (;;) {
      await sleep(800);
      const raw = await js(inPage({ when: `location.pathname==='/watch'&&document.body`, name: '__jhVideo', script: VIDEO, first: `window.__jhVideo.start(${JSON.stringify(id)},{listen:false});` })), r = raw ? JSON.parse(raw) : null;
      if (!r || r.stage === 'fault') { fault = r ? r.why : fault; if (Date.now() - seen > 60000) return fault ? no('fault', fault) : no('net', 'YouTube did not answer within a minute.'); continue; }
      last = r; seen = Date.now(); if (last.meta && last.meta.title && (at.value || {}).title !== last.meta.title) at.set({ title: last.meta.title });
      if (last.stage === 'refused') return { ...no(last.kind, last.why), meta: last.meta };
      if (last.stage === 'silent') return { ...no('silent', 'Nobody has written captions for this video.'), meta: last.meta };
      if (last.stage === 'done') return { stage: 'done', meta: last.meta, ...words(last) };
      if (Date.now() - start > 8 * MIN) return no('stuck', 'The video took too long on this phone.');
    }
  }),
};
export const find = videos.find; window.__tube = videos;                                        // the test on the pretend phone asks it the same way
// his own store of videos (justhodl-data-proxy src/brain-videos.js) -> {status, doc}
export async function ask(method, query, body) {
  const t = await token(); if (!t) throw new Error('Sign in first.');
  const r = await native('post', { url: 'https://justhodl-data-proxy.raafouis.workers.dev/userstore/brain-videos' + (query || ''), method, headers: { Authorization: 'Bearer ' + t, 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : '' });
  let doc = null; try { doc = JSON.parse(r.body || 'null'); } catch (e) { doc = null; }
  return { status: r.status, doc };
}
export const shared = signal('');                                                              // a link shared from the YouTube app, until he presses Add
export const fresh = signal(0);                                                                 // goes up when this phone wrote something out

const me = () => { let id = get('tubeId', ''); if (!id) { id = 'p' + Array.from(crypto.getRandomValues(new Uint8Array(5)), (b) => b.toString(16).padStart(2, '0')).join(''); set('tubeId', id); } return id; };
export const HERE = { on: true, data: false, awake: false, behind: true };
const settings = () => ({ ...HERE, ...get('tube', {}) });
// While the app is closed (Khalid, 2026-12-30: "My phone is always on so isnt justhodl app always working on the background"): Android opens the same
// page out of sight for a few minutes at a time while the phone charges on Wi-Fi (Behind.java). An app from before does not know it.
export const plan = () => native('behind', { on: settings().on && settings().behind, data: settings().data }).then(() => true, () => false);
const STAY = 7.5 * MIN;
export async function start() {
  const away = !!window.__behind, till = Date.now() + STAY; if (!away) plan();
  if (!(await able())) return; const b = get('tubeBegan'); if (b && !at.value) { set('tubeDid', b.what + ' closed'); set('tubeCut', { what: b.what, id: b.id }); set('tubeBegan', undefined); }
  const mine = ++turn, info = await native('info').catch(() => ({}));
  const job = { videos, pc: me(), early: true, took: new Set(), log: () => {}, call: async (m, body, query) => { const r = await ask(m, query, body); return { ok: r.status === 200, status: r.status, doc: r.doc }; },
    mine: () => (away && Date.now() > till ? null : job.call('GET', undefined, `?app=${me()}&kind=phone&en=1&v=${encodeURIComponent(info.version || '')}&did=${encodeURIComponent(get('tubeDid', '') || (away ? 'behind' : ''))}`)),
    // how fast is kept over a closed app: up to five in a row after a pause, and no faster by opening it again and again
    rest: async () => { const p = pace(get('tubePace'), Date.now(), job.every), till = Date.now() + p.wait; while (mine === turn && !document.hidden && Date.now() < till) await sleep(Math.min(2000, Math.max(50, till - Date.now()))); if (mine === turn && !document.hidden) set('tubePace', p.keep); } };
  const missed = new Set();
  while (mine === turn) {
    let soon = false, again = 10 * MIN; wanted = job.again = false;
    try {
      if (!document.hidden && settings().on) {
        q({ do: 'awake', on: settings().awake }).catch(() => {});
        const r = await job.mine(), doc = r && r.ok ? r.doc : null; let did = 0; if (away && doc) again = doc.next && doc.next.pause ? doc.next.pause - Date.now() + MIN : doc.next && doc.next.n ? 10 * MIN : 180 * MIN;
        const cut = get('tubeCut'), next = work(doc), links = doc ? due(doc.queue).filter((x) => x.kind !== 'silent' && !missed.has(x.id)) : [];
        // a link without captions is left for his computer, which can listen
        const each = async (some) => { for (const w of some) {
          const v = await videos.read(w.id); if (v.kind === 'net' || v.kind === 'stopped') break;
          if (v.stage === 'done') { const s = await job.call('PUT', { save: saveOf(v) }); if (s.ok) did++; else missed.add(w.id); } else { if (v.kind === 'bot') { await job.call('PUT', { hold: { why: v.why, ms: 6 * 3600e3 } }); if (next) next.pause = 1; missed.add(w.id); break; } await job.call('PUT', { failed: w.id, why: v.kind === 'silent' ? 'Nobody captioned it, so your computer listens to it when JustHodl is open there.' : v.why, kind: v.kind }); }
        } };
        const looks = () => (next ? names(job, next) : null);
        const some = async () => {
          const lap = doc && doc.seen && doc.seen.laptop, net = await q({ do: 'net' });
          const may = settings().data || !net.metered; if (next && next.n && !may) set('tubeDid', 'wifi'); else if (get('tubeDid') === 'wifi') set('tubeDid', '');
          if (next && !next.pause && (!lap || Date.now() - lap.at > 6 * MIN) && may) { if (!document.hidden) { const n = await lists(job, next); did += n; soon = n > 0; } }
        };
        // a link he just pasted comes at once; then the lists he added and their videos; a link that failed before comes after those, and so does what the last visit did not get to finish
        const first = (w) => !w.tried && !(cut && cut.id === w.id);
        await each(links.filter(first)); if (cut && cut.what === 'list') { await some(); await looks(); } else { await looks(); await some(); } await each(links.filter((w) => !first(w)));
        if (did || (next && next.fresh)) fresh.set((n) => n + 1);
      }
    } catch (e) { console.warn('videos: ' + (e && e.message)); }
    // out of sight: the next few minutes at once while there is work, else later
    if (away && (!soon || Date.now() > till) && !get('tubeStay')) { await native('behind', { again: soon ? 20000 : again }).catch(() => {}); return; }
    if (wanted || job.again) soon = true;                                                       // added while it was at work
    // the next look: right on while there is work, else every few minutes, and as soon as he comes back or adds something
    await new Promise((ok) => { const t = setTimeout(end, soon ? 5000 : 3 * MIN); function end() { clearTimeout(t); document.removeEventListener('visibilitychange', back); poke = null; ok(); } function back() { if (!document.hidden) setTimeout(end, 1500); } document.addEventListener('visibilitychange', back); poke = end; });
  }
}
let poke = null, wanted = false;
export const look = () => { if (poke) poke(); else wanted = true; };
