// His phone writes videos out too, while the app is on the screen (Khalid, 2026-12-28: "Yes add it to my phone"). The page of YouTube stands
// behind the app's screens (Tube.java) on this phone's own connection, and the scripts are the ones of the Windows app. Captions only: a video
// nobody captioned, and the check against the sound, stay with his computer. While his computer is at it, the phone leaves the lists to it.
import VIDEO from 'text:desktop/src/shared/video-reader.js';
import LISTS from 'text:desktop/src/shared/playlist-reader.js';
import { LIST, NAMED, due, lists, names, saveOf, work } from 'desk/shared/list-work';
import { get, set, signal } from './store.js';
import { native } from './native.js';
import { token } from './auth.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms)), MIN = 60000, REST = 100000;
const q = (o) => native('tube', o), no = (kind, why) => ({ stage: 'refused', kind, why });
export const at = signal(null);                                                                 // what the phone is reading now: { title } or null
let chain = Promise.resolve(), can = null, turn = 0;

// does this phone's app have the page behind the screens? (an app from before says that it needs a newer version)
export const able = () => (can = can || q({ do: 'net' }).then((r) => !!r && 'metered' in r, () => false));
const inTurn = (f) => { const p = chain.then(f).catch((e) => (/^closed/.test(e.message) ? no('stopped', 'Stopped.') : /^net/.test(e.message) ? no('net', 'This phone could not reach YouTube.') : no('fault', 'The phone could not read this page: ' + String(e.message).slice(0, 160)))).then((r) => { at.set(null); return q({ do: 'close' }).then(() => r, () => r); }); chain = p; return p; };
const js = async (code) => { if (document.hidden) throw new Error('closed'); return q({ do: 'js', code }); };

async function page(path, known = []) {
  await q({ do: 'open', url: 'https://www.youtube.com/' + path }); let start = Date.now(), n = -1, grew = start;
  while (Date.now() - grew < 90000) {
    await sleep(1200);
    const raw = await js(`document.body&&document.readyState!=='loading'?(window.__jhListKnown=${JSON.stringify(known)},window.__jhList||(0,eval)(${JSON.stringify(LISTS)}),__jhList.look()):''`), r = raw ? JSON.parse(raw) : null;
    if (r && r.stage !== 'reading') return r;
    if (!r && Date.now() - start > 45000) return no('net', 'YouTube did not open on this phone.');
    if (r && r.n > n) { n = r.n; grew = Date.now(); }
  }
  return no('stuck', 'Reading the list took too long.');
}
const videos = {
  room: () => 'phone', state: () => [], busy: () => !!at.value,
  find: (name) => inTurn(async () => {
    const ask = (sp) => page('results?search_query=' + encodeURIComponent(name.slice(0, 100)) + '&sp=' + sp + '&hl=en'), a = await ask('EgIQAg%3D%3D'); if (a.stage !== 'found') return a;
    const b = await ask('EgIQAw%3D%3D'); return { stage: 'found', matches: [...a.matches.filter((m) => /^UC/.test(m.id)).slice(0, 6), ...(b.matches || []).filter((m) => /^PL/.test(m.id)).slice(0, 6)] };
  }),
  list: (id, known) => (!LIST.test(id) && !NAMED.test(id) ? Promise.resolve(no('address', 'That is not a playlist.')) : inTurn(async () => {
    at.set({ title: 'a list of videos' });
    if (LIST.test(id)) return page('playlist?list=' + id + '&hl=en', known);
    const c = await page(id.split('/').map(encodeURIComponent).join('/').replace(/^%40/, '@') + '?hl=en'); if (c.stage !== 'channel') return c;
    const l = await page('playlist?list=UU' + c.id.slice(2) + '&hl=en', known); return l.stage === 'done' ? { ...l, as: 'UU' + c.id.slice(2), title: c.title } : l;
  })),
  read: (id) => inTurn(async () => {
    at.set({ title: 'a video' }); await q({ do: 'open', url: 'https://www.youtube.com/watch?v=' + id + '&hl=en' }); const start = Date.now(); let last = null;
    for (;;) {
      await sleep(800);
      const raw = await js(`location.pathname==='/watch'&&document.body?(window.__jhVideo||((0,eval)(${JSON.stringify(VIDEO)}),__jhVideo.start(${JSON.stringify(id)},{listen:false})),__jhVideo.look()):''`);
      if (!raw) { if (Date.now() - start > 60000) return no('net', 'YouTube did not answer within a minute.'); continue; }
      last = JSON.parse(raw); if (last.meta && last.meta.title && (at.value || {}).title !== last.meta.title) at.set({ title: last.meta.title });
      if (last.stage === 'refused') return { ...no(last.kind, last.why), meta: last.meta };
      if (last.stage === 'silent') return { ...no('silent', 'Nobody has written captions for this video.'), meta: last.meta };
      if (last.stage === 'done') return { stage: 'done', meta: last.meta, lang: last.track ? last.track.lang : '', auto: !!(last.track && last.track.auto), how: last.how, segs: last.segs };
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
export const HERE = { on: true, data: false, awake: false };
const settings = () => ({ ...HERE, ...get('tube', {}) });
export async function start() {
  if (!(await able())) return; const mine = ++turn, info = await native('info').catch(() => ({}));
  const job = { videos, took: new Set(), log: () => {}, restMs: REST, call: async (m, body, query) => { const r = await ask(m, query, body); return { ok: r.status === 200, status: r.status, doc: r.doc }; },
    mine: () => job.call('GET', undefined, `?app=${me()}&kind=phone&v=${encodeURIComponent(info.version || '')}`),
    // the rest between two videos is kept over a closed app, so opening it again and again does not make it faster
    rest: async () => { set('tubeRest', Date.now() + REST + Math.random() * REST / 2); await rested(); } };
  const rested = async () => { while (mine === turn && !document.hidden && Date.now() < Math.min(get('tubeRest', 0), Date.now() + 3 * MIN)) await sleep(2000); };
  const missed = new Set();
  while (mine === turn) {
    let soon = false;
    try {
      if (!document.hidden && settings().on) {
        q({ do: 'awake', on: settings().awake }).catch(() => {});
        const r = await job.mine(), doc = r.ok ? r.doc : null; let did = 0;
        // a link he pasted himself comes at once; one without captions is left for his computer, which can listen
        for (const w of doc ? due(doc.queue).filter((x) => x.kind !== 'silent' && !missed.has(x.id)) : []) {
          const v = await videos.read(w.id); if (v.kind === 'net' || v.kind === 'stopped') break;
          if (v.stage === 'done') { const s = await job.call('PUT', { save: saveOf(v) }); if (s.ok) did++; else missed.add(w.id); } else { if (v.kind === 'bot') { await job.call('PUT', { hold: { why: v.why, ms: 6 * 3600e3 } }); missed.add(w.id); break; } await job.call('PUT', { failed: w.id, why: v.kind === 'silent' ? 'Nobody captioned it, so your computer listens to it when JustHodl is open there.' : v.why, kind: v.kind }); }
        }
        const next = work(doc); if (next) await names(job, next);
        const lap = doc && doc.seen && doc.seen.laptop, net = await q({ do: 'net' });
        if (next && !next.pause && (!lap || Date.now() - lap.at > 15 * MIN) && (settings().data || !net.metered)) { await rested(); if (!document.hidden) { const n = await lists(job, next); did += n; soon = n > 0; } }
        if (did || (next && next.fresh)) fresh.set((n) => n + 1);
      }
    } catch (e) { console.warn('videos: ' + (e && e.message)); }
    // the next look: right on while there is work, else every few minutes, and as soon as he comes back or adds something
    await new Promise((ok) => { const t = setTimeout(end, soon ? 5000 : 3 * MIN); function end() { clearTimeout(t); document.removeEventListener('visibilitychange', back); poke = null; ok(); } function back() { if (!document.hidden) setTimeout(end, 1500); } document.addEventListener('visibilitychange', back); poke = end; });
  }
}
let poke = null;
export const look = () => { if (poke) poke(); };
