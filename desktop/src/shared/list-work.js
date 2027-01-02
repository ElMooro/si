'use strict';
// What a device of his does with the videos that wait for it: the same on his computer (main/videos.js) and on his phone (mobile/ui/src/lib/reader.js).
// (Khalid, 2026-12-28: "my system keep extracting every video in that channel or playlist one by one until it does all of them")
// q is the one at work: {videos: {find, list, read, state, room}, call(method, body, query), mine(), restMs, took: Set, log, rest?()}
const ID = /^[A-Za-z0-9_-]{11}$/, LIST = /^(?:PL|UU|FL|OL)[A-Za-z0-9_-]{10,60}$/, NAMED = /^(?:@|c\/|user\/)[^\s/?#&<>"]{1,100}$/, SHELF = /^(?:@[^\s/?#&<>"]{2,60}|channel\/UC[A-Za-z0-9_-]{22}|(?:c|user)\/[^\s/?#&<>"]{1,60})\/playlists$/, PER_LOOK = 5, HOUR = 3600e3, EVERY = 90e3, BURST = 5;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
// Which videos of the waiting list are taken now: not the ones that can never be read, and the others at most three times, hours apart.
const NEVER = new Set(['private', 'members', 'age', 'words', 'address', 'refused', 'stopped']);
// next: when the store says so itself (0: not again); a store from before leaves it to the app
const due = (queue, now = Date.now()) => (Array.isArray(queue) ? queue : []).filter((q) => q && ID.test(q.id) && ('next' in q ? q.next && now >= q.next : !NEVER.has(q.kind) && (q.tries || 0) < 3 && (!q.tried || now - q.tried > 6 * HOUR))).sort((a, b) => (a.asked || 0) - (b.asked || 0));
// what the page's script read, as it is kept: always English; translated = the language that was spoken when it was another one
const words = (l) => { const t = l.track || {}, e = l.english || {}; return { lang: e.from ? 'en' : t.lang || '', auto: !!t.auto, how: l.how, ...(e.from ? { translated: e.from, by: e.by } : {}), segs: l.segs }; };
const saveOf = (v) => ({ id: v.meta.id, title: v.meta.title, channel: v.meta.channel, published: v.meta.published, seconds: v.meta.seconds, lang: v.lang, auto: v.auto, how: v.how, ...(v.translated ? { translated: v.translated, by: v.by } : {}), segs: v.segs });
const work = (doc) => { const n = doc && doc.next; return n && !n.pause && (n.n || n.read.length || (n.look || []).length || (n.find || []).length) ? n : null; };

// How fast: one video about every minute and a half in the long run, and up to five in a row after a pause. A short visit on the phone then brings five
// and not one (his phone, 2026-12-30: opened twice, one video), and opening the app again and again makes it no faster. had: {n, at} as it was kept
function pace(had, now = Date.now(), every = 0) {
  every = every || EVERY;
  const n = Math.min(BURST, had && had.at <= now + every * BURST ? had.n + Math.max(0, now - had.at) / every : BURST), wait = n >= 1 ? 0 : Math.max(0, had && had.at > now ? had.at - now : 0) + (1 - n) * every;
  return { wait: Math.round(Math.max(3000, wait)), keep: { n: Math.max(0, n - 1), at: Math.round(now + wait) } };
}

// the names he typed and the lists he just added: he is waiting for these
async function names(q, next) {
  // what did not arrive in the store is told at the next look, and read again then
  const sent = async (p) => { const r = await p; if (!r || !r.ok) { q.did = 'save ' + (r ? r.status : 'none'); return false; } return true; };
  const bot = async (r) => { if (r.kind !== 'bot') return false; await q.call('PUT', { hold: { why: r.why, ms: 6 * HOUR } }); next.pause = 1; return true; };
  for (const w of (next.find || []).slice(0, 1)) { const f = await q.videos.find(w); if (f.kind === 'net' || f.kind === 'stopped') return; await q.call('PUT', { found: { q: w, matches: f.matches || [], why: f.why || '' } }); if (await bot(f)) return; }
  for (const l of (next.look || next.read.map((id) => ({ id, known: [] }))).slice(0, 3)) {
    const put = (p, more) => q.call('PUT', { page: p.as || l.channel ? { id: l.id, ...(p.as ? { as: p.as, title: p.title } : {}), items: p.items.map((x) => [x[0], x[1], '', x[3]]), ...more } : { id: l.id, title: p.title, items: p.items, ...more } });
    // a phone is often put away before a long list is through: its first rows are kept at once, so that the next visit has something to do
    const p = await q.videos.list(l.id, l.known, q.early && !(l.known || []).length ? async (x) => { await put(x, { more: true }); if (x.as) l.id = x.as; next.fresh = true; } : null); q.did = p.stage === 'done' ? '' : 'list ' + p.kind; if (p.kind === 'net' || p.kind === 'stopped') { q.lost = { id: l.id, at: Date.now() }; return; }
    // a channel's list is called "Uploads from …"; its own name is known already
    if (p.stage === 'done') { if (!await sent(put(p, { ...(p.part ? { part: true } : {}), ...(p.all > 0 ? { all: p.all } : {}) }))) { q.lost = { id: l.id, at: Date.now() }; return; } } else if (!await sent(q.call('PUT', { page: { id: l.id, why: p.why, kind: p.kind } }))) return;
    if (await bot(p)) return;
    if (p.stage === 'done') next.fresh = true;
  }
}
// His lists, several at once where the device can (q.lanes; Khalid, 2026-12-30: "what about extracting from more than 5 at the time"), each begun no
// sooner than the store's own speed allows (next.every: it goes up while all is well and down at the first sign that YouTube has had enough). Before
// each one the list is asked for again: a playlist he unticked stops there, and what another device wrote out is left out. When YouTube asks for a proof
// that nobody is a robot, or two in a row do not open, the lists rest for hours; nothing is tried to get round it.
async function lists(q, next) {
  let n = 0, bad = 0, end = false, busy = 0, at = next.fresh ? null : next, line = Promise.resolve(), out = Promise.resolve(); const many = Math.max(1, (q.lanes && q.lanes()) || 1); let left = PER_LOOK * many;
  const over = (r) => { end = true; return r; }, put = (b) => { const p = out.then(() => q.call('PUT', b)); out = p.catch(() => {}); return p; };   // one answer after the other: two at once would write over each other
  // the page shows which ones are being read
  const open = new Set(), told = () => { if (q.pc) put({ reading: [...open], pc: q.pc }).catch(() => {}); };
  const hold = (why, ms) => (end ? null : over(put({ hold: { why, ms } })));
  const take = () => { const p = line.then(async () => {
    if (end || left-- <= 0) return null;
    if (at && at.every) q.every = at.every; if (q.rest) await q.rest();
    if (end) return null; await out;
    if (!at) { const r = await q.mine(); at = r && r.ok ? r.doc.next : null; } if (!at || next.pause || at.pause) return over(null);
    // he added a list or typed a name meanwhile, here or on another device: that comes first, and this one goes on after it
    if (at !== next && ((at.look || []).some((l) => l.fresh && !(q.lost && q.lost.id === l.id && Date.now() - q.lost.at < 10 * 60e3)) || (at.find || []).length)) { q.again = true; return over(null); }
    const x = at.items.find((y) => !q.took.has(y.id)); if (at.every) q.every = at.every; at = null; if (!x) return over(null);
    if (q.videos.state().some((j) => !j.over && !j.checking && !j.low)) return over(null);     // he is writing out one himself
    if (x.listen && (busy || q.videos.room(true))) return over(null);                          // that one takes its whole length: alone, at the next look
    // a list read a moment ago can still name it; later it may come again (he pressed Try again)
    q.took.add(x.id); const t = setTimeout(() => q.took.delete(x.id), 10 * 60e3); if (t && t.unref) t.unref();
    busy++; if (x.listen) end = true; open.add(x.id); told(); return x;
  }); line = p.catch(() => {}); return p; };
  const one = async (x) => {
    const t = Date.now(), v = await q.videos.read(x.id, { listen: x.listen === true, low: true, beside: many > 1 && !x.listen }); if (!x.listen && v.stage === 'done') q.last = { ms: Date.now() - t, many };
    if (v.kind === 'net' || v.kind === 'stopped') { q.took.delete(x.id); q.did = 'video ' + v.kind; return over(); } q.did = '';
    if (v.kind === 'bot') { q.took.delete(x.id); return hold(v.why, 6 * HOUR); }
    if (v.stage === 'done') {
      const s = await put({ save: { ...saveOf(v), from: 'playlist' } }); bad = 0;
      if (s && s.ok) n++; else { q.did = 'save ' + (s ? s.status : 'none'); q.log(`playlist video not saved: ${s && s.status}`); if (!s || s.status !== 422) { q.took.delete(x.id); return over(); } await put({ failed: x.id, why: 'There are no words in this video.', kind: 'words' }); }
    } else {
      await put({ failed: x.id, why: v.why, kind: v.kind });
      if (['load', 'captions', 'stuck', 'step', 'advert'].includes(v.kind) && ++bad >= 2) return hold('Two videos in a row did not open.', 3 * HOUR);
    }
  };
  await Promise.all(Array.from({ length: many }, async () => { for (;;) { const x = await take(); if (!x) return; try { await one(x); } finally { busy--; open.delete(x.id); if (!open.size) told(); } } })); await out;
  return n;
}
module.exports = { ID, LIST, NAMED, SHELF, PER_LOOK, due, saveOf, words, pace, sleep, work, names, lists };
