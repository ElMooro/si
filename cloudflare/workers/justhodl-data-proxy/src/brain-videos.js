// 2026-12-27 (Khalid: "in brain when i type in a youtube url: it should extract the audio in writing from that video and allow me
// to copy it and it should be added automatically to my brain notes and help train my ai"): the written-out videos of his brain.
// His apps read the video on his own connection and send the words here; this file keeps them, as private as his notes, for his
// own signed-in account (and our own service) alone, and hands them to every reader of /brain as notes marked kind "video", so a
// video's claim can always be told from his own words.
//   GET  /owner-api/brain-videos            -> {videos:[…], queue:[…]}
//   GET  /owner-api/brain-videos?id=<id>    -> {video, lines:[[ms, text]], text}
//   PUT  {save:{id,title,channel,published,seconds,lang,auto,how,segs:[[ms,ms,text]]}}   once per video; the same one is not saved twice
//   PUT  {check:{id, doubts, agree, compared, second, cover}}   what a second reading on his computer found; the words stay as they are
//   PUT  {at:{id, stage, why, heard, length, got, size, pc}}   what his computer is doing about a check right now, shown on the page and the phone
//   PUT  {better:true|false}   his yes to the larger free speech model on his computers (one download of about 650 MB on each)
//   PUT  {want:<id>, title} | {failed:<id>, why, kind} | {forget:<id>} | {remove:<id>}   the list a phone leaves for the computer
// 2026-12-28 (Khalid: "Add playlist to my YouTube extractor whete Basically you can view the videos on my playlist on youtube ... and i can
// check in which playlist i want videos of extracted and you will extract them and add them to my brain"):
//   GET  ?lists=1                 -> {lists:[{id,title,n,privacy,on,src,at,done,failed,left}], at, pause}
//   GET  ?list=<id>               -> {list, items:[{id,title,channel,published,seconds,state,why}]}
//   GET  (the plain list)         -> also next: {n, items:[{id, title, listen}], pause, read:[<id>]}, what his computer takes after the single links
//   PUT  {google:{token}}         his playlists, read from Google with a key that lives one hour; the key is used for this one answer and kept nowhere
//   PUT  {google:{token, list}}   the videos of one of them
//   PUT  {addlist:<id>} | {pick:{id,on}} | {droplist:<id>} | {page:{id,title,items}} | {hold:{why, ms}}
const ID = /^[A-Za-z0-9_-]{11}$/, LIST = /^(?:PL|UU|FL|OL|LL)[A-Za-z0-9_-]{0,60}$/;
export const MOST_BYTES = 4000000, SHELF_BYTES = 16000000, PART_LINES = 360, PART_CHARS = 60000;
const keys = (who) => ({ index: "bvidx:" + who, shelf: "bvnotes:" + who, work: "bvwork:" + who, lists: "bvlists:" + who, fails: "bvfails:" + who, list: (id) => "bvlist:" + who + ":" + id, one: (id) => "bvid:" + who + ":" + id });
const str = (x, n) => String(x == null ? "" : x).replace(/[\u0000-\u0008\u000b-\u001f\u2028\u2029]/g, " ").replace(/\s+/g, " ").trim().slice(0, n);
const CODES = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'", nbsp: " " };
function plain(s) {
  return String(s || "").replace(/&(#\d+|#x[0-9a-f]+|[a-z]+);/gi, (m, c) => {
    if (c[0] === "#") { const n = c[1].toLowerCase() === "x" ? parseInt(c.slice(2), 16) : +c.slice(1); return n > 0 && n < 0x110000 ? String.fromCodePoint(n) : " "; }
    return CODES[c.toLowerCase()] ?? m;
  }).replace(/\[(?:music|applause|laughter|cheering|silence|foreign|noise|__)[^\]]*\]|[♪♫]/gi, " ").replace(/<[^>]{1,40}>/g, " ").replace(/\u200b/g, "").replace(/\s+/g, " ").trim();
}

// caption pieces -> readable lines [[ms, text]]. Captions with full stops become sentences, a few to a line; automatic ones often have
// none, so they are cut where a new thought tends to start, never in the middle of a piece.
export function lines(segs) {
  const s = (Array.isArray(segs) ? segs : []).filter((x) => Array.isArray(x)).map((x) => [Math.max(0, Math.round(+x[0] || 0)), plain(x[2])]).filter((x) => x[1]);
  const all = s.map((x) => x[1]).join(" "), wordsN = all.split(" ").length, stops = (all.match(/[.!?](?=\s|$)/g) || []).length;
  const out = []; let at = null, cur = "";
  const put = () => { if (cur) out.push([at, cur]); cur = ""; at = null; };
  const punctuated = stops * 45 >= wordsN;
  const FRESH = /^(?:so|now|but|okay|ok|well|and so|and then|because|when|if|the reason|what|again|remember|first|second|finally|also|however|today|let's|here)\b/i;
  for (const [t, raw] of s) {
    const turn = /^(?:>>|- )/.test(raw), w = raw.replace(/^(?:>+|-)\s*/, "").replace(/\s*>>\s*/g, " ");
    if (!w) continue;
    if (turn || (!punctuated && ((cur.length >= 110 && FRESH.test(w)) || cur.length + w.length > 300))) put();
    if (at === null) at = t;
    cur += (cur ? " " : "") + w;
    if (punctuated && cur.length >= 320) {
      const m = cur.match(/^[\s\S]*[.!?]["”’)]?(?=\s|$)/);                                    // up to the last full stop in hand
      if (m && m[0].length >= 160) { const rest = cur.slice(m[0].length).trim(); out.push([at, m[0].trim()]); cur = rest; at = rest ? t : null; } else if (cur.length > 900) put();
    }
  }
  put();
  return out;
}

// ---- is it written down right? (Khalid, 2026-12-27: "Same for youtube transcript make sure its accurate . Accuracy is very very
// important there. Bcs my financial ai can learn a lot from my brain notes") The app on his computer listens to the sound as a second
// reading and says where the two differ on a number, a name, a ticker or a word that turns a sentence round. Each place is kept beside
// the text, never put into it. A mark says that the writing may be wrong, never that the speaker is.
export const KINDS = ["number", "name", "ticker", "words"], SOURCES = { captions: "captions the channel wrote", auto: "YouTube's automatic captions", listened: "listened to on his computer" };
export function doubtsOf(ls, list) {
  const out = [], seen = new Set();
  for (const d of Array.isArray(list) ? list : []) {
    const l = d && Number.isInteger(d.line) ? ls[d.line] : null;
    if (!l || !Number.isInteger(d.from) || !Number.isInteger(d.to) || d.from < 0 || d.to <= d.from || d.to - d.from > 300 || d.to > l[1].length || !KINDS.includes(d.kind)) continue;
    const said = l[1].slice(d.from, d.to), passage = String(d.passage || ""), maybe = str(d.maybe, 160);
    if (said !== d.said || !maybe || maybe === said || passage.length > 300 || !passage.includes(said) || !l[1].includes(passage) || seen.has(d.line + ":" + d.from)) continue;
    seen.add(d.line + ":" + d.from);
    out.push({ line: d.line, from: d.from, to: d.to, at: Math.max(0, Math.round(+d.at || l[0])), said, maybe, kind: d.kind, why: str(d.why, 40), sure: d.sure === 2 ? 2 : 1, passage });
    if (out.length >= 1500) break;
  }
  return out.sort((a, b) => a.line - b.line || a.from - b.from);
}
const share = (x) => (Number.isFinite(x) && x >= 0 && x <= 1 ? Math.round(x * 1000) / 1000 : null);
function checkOf(c, doubts, now, had) {
  const w = (x, k) => (Array.isArray(x) ? x : []).slice(0, 60).map((g) => Object.fromEntries(k.filter((f) => Number.isFinite(g && g[f])).map((f) => [f, Math.max(0, Math.round(g[f]))]))), v = c.cover && typeof c.cover === "object" ? c.cover : {};
  const full = !!c.second;
  return { at: now, level: full ? 2 : 1, tries: Math.min(9, ((had && had.tries) || 0) + (c.tried ? 1 : 0)), why: full ? "" : str(c.why, 200), second: str(c.second, 60), agree: full ? share(c.agree) : null, doubts: doubts.length,
    share: share(v.share), gaps: w(v.gaps, ["from", "to", "heard"]), twice: w(v.twice, ["at", "words"]) };
}
// what each note carries for the AI's reader: `doubt`, the sentences to leave out (letter by letter as they stand in the text), and
// `doubts`, the same places with their time, what was written and what the second reading heard. No `doubt` at all: not checked yet.
export function marked(note, doubts, check) {
  if (!check) return note;
  const mine = doubts.filter((d) => note.text.includes(d.passage)), other = check.level === 2 && check.agree < 0.5;   // other: the second listener heard different words altogether, so no line of it is to be learned from
  const lines = other ? note.text.split("\n").slice(2).flatMap((l) => l.match(/[\s\S]{1,300}(?=\s|$)/g) || []).map((l) => l.trim()).filter(Boolean) : [];
  return { ...note, doubt: [...new Set([...lines, ...mine.map((d) => d.passage)])], doubts: mine.map((d) => ({ at: d.at, said: d.said, maybe: d.maybe, kind: d.kind, why: d.why, sure: d.sure })), checked: check.at, compared: check.level === 2, agree: check.agree };
}
const sourceOf = (v) => (v.how === "listened" ? "listened" : v.auto ? "auto" : "captions");

export function notesOf(v, ls, created) {
  const parts = []; let n = 0, size = 0, cur = [];
  for (const [, t] of ls) {
    const k = (t.match(/[.!?;]\s/g) || []).length + 1;                                          // the notes' reader takes a note's first 400 sentences
    if (cur.length && (n + k > PART_LINES || size + t.length > PART_CHARS)) { parts.push(cur); cur = []; n = 0; size = 0; }
    cur.push(t); n += k; size += t.length + 1;
  }
  if (cur.length) parts.push(cur);
  return parts.map((p, i) => ({
    id: "yt-" + v.id + "-" + (i + 1), kind: "video", cat: "video", pinned: !!v.pinned, created: created + i,
    source: "YouTube: " + (v.channel || "unknown channel"), video: v.id, words_from: SOURCES[sourceOf(v)], about: { title: v.title, channel: v.channel, published: v.published, part: i + 1, parts: parts.length },
    text: "Video: “" + (v.title || v.id) + "” by " + (v.channel || "an unknown channel") + (v.published ? ", " + v.published : "") + (parts.length > 1 ? " (part " + (i + 1) + " of " + parts.length + ")" : "") + ". What the video says, not Khalid’s own words.\n\n" + p.join("\n"),
  }));
}

const read = async (env, key, empty) => { const raw = await env.USER_DATA.get(key); return raw ? JSON.parse(raw) : empty; };
async function index(env, k) { const d = await read(env, k.index, {}); return { videos: Array.isArray(d.videos) ? d.videos : [], queue: Array.isArray(d.queue) ? d.queue : [], better: d.better === true }; }
async function shelve(env, k, change) {
  let notes = change(await read(env, k.shelf, []));
  notes.sort((a, b) => b.created - a.created);
  let size = 0; notes = notes.filter((n) => (size += n.text.length + 400) <= SHELF_BYTES);       // the newest stay in the notes when it is full; every video stays on its own page
  await env.USER_DATA.put(k.shelf, JSON.stringify(notes));
}

// ---------- his playlists ----------
const NEVER = new Set(["private", "members", "age", "words", "refused", "removed", "gone"]), MONTH = 30 * 86400, MOST_LISTS = 200, MOST_ITEMS = 2000;
const listsOf = async (env, k) => { const d = await read(env, k.lists, {}); return { at: +d.at || 0, lists: Array.isArray(d.lists) ? d.lists : [] }; };
const failsOf = async (env, k) => { const d = await read(env, k.fails, {}); return { by: d.by || {}, pause: +d.pause || 0, why: d.why || "" }; };
// where one video of a playlist stands: done | gone | failed (never again) | later (tried, once more in a while) | listen (no captions: its sound is written out after the rest) | waiting
function stateOf(id, title, has, fails, now) {
  if (has.has(id)) return "done";
  const f = fails.by[id];
  if (!title) return "gone";
  if (!f) return "waiting";
  if (NEVER.has(f.kind)) return "failed";
  if (f.kind === "silent") return "listen";
  return (f.tries || 0) >= 3 ? "failed" : now - f.at < 12 * 3600e3 ? "later" : "waiting";
}
async function countLists(env, k, ix, now) {
  const L = await listsOf(env, k), fails = await failsOf(env, k), has = new Set(ix.videos.map((v) => v.id));
  const docs = await Promise.all(L.lists.map((l) => (l.kept ? read(env, k.list(l.id), null) : null)));
  return { L, fails, has, docs, rows: L.lists.map((l, i) => {
    const c = { done: 0, failed: 0, left: 0 };
    for (const [id, title] of (docs[i] && docs[i].items) || []) { const s = stateOf(id, title, has, fails, now); if (s === "done") c.done++; else if (s === "gone" || s === "failed") c.failed++; else c.left++; }
    return { ...l, ...c };
  }) };
}
// what his computer takes next: every ticked playlist's videos that are not in his brain yet, the newest first, the ones without captions last
async function nextOf(env, k, ix, now) {
  const L = await listsOf(env, k), on = L.lists.filter((l) => l.on); if (!on.length) return null;
  const fails = await failsOf(env, k), has = new Set(ix.videos.map((v) => v.id)), all = new Map(), wait = new Set(ix.queue.map((q) => q.id));
  for (const d of await Promise.all(on.map((l) => (l.kept ? read(env, k.list(l.id), null) : null)))) for (const [id, title, , published] of (d && d.items) || []) {
    const s = stateOf(id, title, has, fails, now); if ((s === "waiting" || s === "listen") && !wait.has(id) && !all.has(id)) all.set(id, { id, title, published, listen: s === "listen" });
  }
  const items = [...all.values()].sort((a, b) => a.listen - b.listen || (b.published > a.published ? 1 : b.published < a.published ? -1 : 0));
  return { n: items.length, items: items.slice(0, 12).map(({ id, title, listen }) => ({ id, title, listen })), pause: fails.pause > now ? fails.pause : 0, read: on.filter((l) => l.src === "link" && (!l.at || now - l.at > 20 * 3600e3) && (!l.tried || now - l.tried > 3 * 3600e3)).map((l) => l.id) };
}
// Google's own service, with the key his sign-in just gave. A key of an hour, never written down, and never in an answer or a log.
class Said extends Error { constructor(kind, words) { super(words); this.kind = kind; } }
async function google(ask, token, path, query) {
  const r = await ask("https://www.googleapis.com/youtube/v3/" + path + "?" + new URLSearchParams(query), { headers: { Authorization: "Bearer " + token, Accept: "application/json" } });
  if (r.ok) return r.json();
  const e = ((await r.json().catch(() => null)) || {}).error || {}, why = [...(e.errors || []).map((x) => x.reason), ...(e.details || []).map((x) => x.reason), e.status].join(" ");
  if (/accessNotConfigured|SERVICE_DISABLED/i.test(why)) throw new Said("off", "Google’s playlist service is not switched on yet for JustHodl.");
  if (/insufficientPermissions|SCOPE_INSUFFICIENT/i.test(why)) throw new Said("scope", "Google did not get your yes to show YouTube. Connect again and leave its box ticked.");
  if (/quotaExceeded|rateLimit/i.test(why)) throw new Said("quota", "Google has answered enough for today. Try again tomorrow.");
  if (/channelNotFound|youtubeSignupRequired|channelClosed/i.test(why)) throw new Said("channel", "This Google account has no YouTube channel, so it has no playlists. Connect with the account you use on YouTube.");
  if (/playlistNotFound|playlistItemsNotAccessible/i.test(why) || r.status === 404) throw new Said("gone", "This playlist is not there any more.");
  throw new Said(r.status === 401 ? "again" : "google", r.status === 401 ? "The connection to YouTube has run out. Connect again." : "Google did not answer. Try again in a moment.");
}
const secondsOf = (d) => { const m = /^P(?:(\d+)D)?T?(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$/.exec(d || ""); return m ? (+m[1] || 0) * 86400 + (+m[2] || 0) * 3600 + (+m[3] || 0) * 60 + (+m[4] || 0) : 0; };
async function googleLists(ask, token) {
  const out = []; let page = "";
  const mine = await google(ask, token, "channels", { part: "contentDetails", mine: "true" });
  do {
    const d = await google(ask, token, "playlists", { part: "snippet,contentDetails,status", mine: "true", maxResults: "50", ...(page ? { pageToken: page } : {}) });
    for (const p of d.items || []) out.push({ id: p.id, title: str(p.snippet && p.snippet.title, 200) || p.id, n: +(p.contentDetails && p.contentDetails.itemCount) || 0, privacy: str(p.status && p.status.privacyStatus, 12) });
    page = d.nextPageToken || "";
  } while (page && out.length < MOST_LISTS);
  const likes = (((mine.items || [])[0] || {}).contentDetails || {}).relatedPlaylists;
  if (likes && LIST.test(likes.likes || "")) { const d = await google(ask, token, "playlistItems", { part: "id", playlistId: likes.likes, maxResults: "1" }).catch(() => null); if (d && d.pageInfo && d.pageInfo.totalResults) out.push({ id: likes.likes, title: "Liked videos", n: d.pageInfo.totalResults, privacy: "private" }); }
  return out;
}
async function googleItems(ask, token, list) {
  const out = []; let page = "";
  do {
    const d = await google(ask, token, "playlistItems", { part: "snippet,contentDetails,status", playlistId: list, maxResults: "50", ...(page ? { pageToken: page } : {}) });
    const got = (d.items || []).map((x) => { const c = x.contentDetails || {}, n = x.snippet || {}, shut = !c.videoPublishedAt; return [c.videoId, shut ? "" : str(n.title, 300), str(n.videoOwnerChannelTitle, 200), String(c.videoPublishedAt || "").slice(0, 10), 0]; }).filter((x) => ID.test(x[0] || ""));
    const open = got.filter((x) => x[1]).map((x) => x[0]);
    if (open.length) { const v = await google(ask, token, "videos", { part: "contentDetails", id: open.join(","), maxResults: "50" }).catch(() => ({})), by = new Map((v.items || []).map((x) => [x.id, secondsOf(x.contentDetails && x.contentDetails.duration)])); for (const x of got) x[4] = by.get(x[0]) || 0; }
    out.push(...got); page = d.nextPageToken || "";
  } while (page && out.length < MOST_ITEMS);
  return [...new Map(out.map((x) => [x[0], x])).values()];
}
async function keepItems(env, k, L, id, items, now, more = {}) {
  const l = L.lists.find((x) => x.id === id);
  // Google lets its answers be kept for thirty days; a playlist updated since starts again
  await env.USER_DATA.put(k.list(id), JSON.stringify({ id, items }), l.src === "google" ? { expirationTtl: MONTH } : undefined);
  Object.assign(l, { kept: items.length, at: now, n: items.length, tried: 0, why: "" }, more);
  await env.USER_DATA.put(k.lists, JSON.stringify(L));
}
async function failed(env, k, id, f, now) {
  const F = await failsOf(env, k), had = F.by[id] || {}; F.by[id] = { kind: str(f.kind, 20), why: str(f.why, 300), tries: (had.kind === f.kind ? had.tries || 0 : 0) + 1, at: now };
  await env.USER_DATA.put(k.fails, JSON.stringify(F));
}
// -> an answer when the request is about playlists, else null
async function playlists(b, env, k, ix, say, now, ask) {
  const L = await listsOf(env, k), save = () => env.USER_DATA.put(k.lists, JSON.stringify(L)), all = async () => { const c = await countLists(env, k, ix, now); return { at: c.L.at, lists: c.rows, pause: c.fails.pause > now ? c.fails.pause : 0 }; };
  const find = (id) => L.lists.find((l) => l.id === id), bad = () => say(400, { error: "that is not a playlist" });
  if (b.google) {
    const token = String(b.google.token || ""), id = b.google.list;
    if (!/^[\w.~+/=-]{20,4000}$/.test(token)) return say(400, { error: "connect YouTube first" });
    try {
      if (id !== undefined) {
        if (!LIST.test(String(id)) || !find(id)) return bad();
        await keepItems(env, k, L, id, await googleItems(ask, token, id), now); return say(200, { ok: true, kept: find(id).kept });
      }
      const got = await googleLists(ask, token), had = new Map(L.lists.map((l) => [l.id, l]));
      L.lists = [...got.map((g) => { const h = had.get(g.id) || {}; had.delete(g.id); return { ...h, ...g, on: !!h.on, src: "google" }; }), ...[...had.values()].filter((l) => l.src === "link")];
      L.at = now; await save(); return say(200, await all());
    } catch (e) { return e instanceof Said ? say(409, { error: e.message, kind: e.kind }) : say(502, { error: "Google did not answer. Try again in a moment.", kind: "google" }); }
  }
  if ("addlist" in b) {
    const id = String(b.addlist); if (!LIST.test(id) || id.length < 13) return bad();
    if (!find(id)) { if (L.lists.length >= MOST_LISTS) return say(409, { error: "Your list of playlists is full." }); L.lists.push({ id, title: "", n: 0, privacy: "", on: true, src: "link" }); } else find(id).on = true;
    await save(); return say(200, await all());
  }
  if (b.pick) { const l = find(String(b.pick.id)); if (!l) return bad(); l.on = b.pick.on === true; await save(); return say(200, await all()); }
  if ("droplist" in b) { const id = String(b.droplist); if (!LIST.test(id)) return bad(); L.lists = L.lists.filter((l) => l.id !== id); await env.USER_DATA.delete(k.list(id)); await save(); return say(200, await all()); }
  if (b.page) {                                                                                 // a playlist anyone with its link may see, read by the app from its own page
    const l = find(String(b.page.id)); if (!l) return bad();
    if (!Array.isArray(b.page.items)) { l.tried = now; l.why = str(b.page.why, 300); await save(); return say(200, { ok: true }); }
    const items = [...new Map(b.page.items.filter((x) => Array.isArray(x) && ID.test(x[0])).slice(0, MOST_ITEMS).map((x) => [x[0], [x[0], str(x[1], 300), str(x[2], 200), "", Math.max(0, Math.round(+x[3] || 0))]])).values()];
    await keepItems(env, k, L, l.id, items, now, l.src === "link" ? { title: str(b.page.title, 200) || l.title || l.id } : {}); return say(200, { ok: true, kept: items.length });
  }
  if (b.hold) { const F = await failsOf(env, k); F.pause = now + Math.max(0, Math.min(24 * 3600e3, +b.hold.ms || 0)); F.why = str(b.hold.why, 200); await env.USER_DATA.put(k.fails, JSON.stringify(F)); return say(200, { ok: true }); }
  return null;
}

// for GET /brain: his notes, and the videos after them. A fault here never costs him his own notes.
export async function videoNotes(env, who) { try { const n = await read(env, keys(who).shelf, []); return Array.isArray(n) ? n : []; } catch (_) { return []; } }
export const isVideoNote = (id) => /^yt-[A-Za-z0-9_-]{11}-\d+$/.test(String(id || ""));
async function drop(env, k, id) {
  const ix = await index(env, k);
  ix.videos = ix.videos.filter((v) => v.id !== id); ix.queue = ix.queue.filter((v) => v.id !== id);
  await env.USER_DATA.put(k.index, JSON.stringify(ix));
  await shelve(env, k, (n) => n.filter((x) => x.video !== id));
  await env.USER_DATA.delete(k.one(id));
  if ((await listsOf(env, k)).lists.length) await failed(env, k, id, { kind: "removed", why: "You took it out of your brain." }, Date.now());   // a ticked playlist must not bring it back
}
// a save, a pin or a delete of a video's note coming in on /brain. -> true when something was a video's
export async function takeVideoWrites(env, who, body) {
  if (!body || typeof body !== "object") return false;
  const k = keys(who); let mine = false;
  if (isVideoNote(body.delete)) { await drop(env, k, String(body.delete).slice(3, 14)); delete body.delete; mine = true; }
  const got = [];
  if (body.note && isVideoNote(body.note.id)) { got.push(body.note); delete body.note; }
  for (const f of ["notes_upsert", "notes"]) if (Array.isArray(body[f])) { got.push(...body[f].filter((n) => n && isVideoNote(n.id))); body[f] = body[f].filter((n) => !(n && isVideoNote(n.id))); }
  if (got.length) {
    const by = new Map(got.map((n) => [n.id, n]));
    await shelve(env, k, (all) => all.map((n) => { const g = by.get(n.id); return g ? { ...n, pinned: !!g.pinned, text: String(g.text || n.text).slice(0, PART_CHARS * 2), ...(g.edited ? { edited: +g.edited } : {}) } : n; }));
    mine = true;
  }
  return mine;
}

export async function brainVideos(request, env, url, { resolveIdentity, storeFor, corsHeaders, bodyOf, now = Date.now, ask = (u, o) => fetch(u, o) }) {
  const say = (status, doc) => new Response(JSON.stringify(doc), { status, headers: { ...corsHeaders(), "Content-Type": "application/json", "Cache-Control": "private, no-store", Vary: "Authorization" } });
  const who = await resolveIdentity(request, env);
  if (who.role === "anon") return say(401, { error: "sign in to see this" });
  if (who.role !== "owner" && who.role !== "service") return say(403, { error: "this belongs to one account" });
  if (!env.USER_DATA) return say(503, { error: "the notes are not reachable" });
  const k = keys(storeFor(who, url, env));
  if (request.method === "GET") {
    const id = url.searchParams.get("id");
    const list = url.searchParams.get("list");
    if (url.searchParams.get("lists") !== null) { const c = await countLists(env, k, await index(env, k), now()); return say(200, { at: c.L.at, lists: c.rows, pause: c.fails.pause > now() ? c.fails.pause : 0 }); }
    if (list !== null) {
      if (!LIST.test(list)) return say(400, { error: "that is not a playlist" });
      const [d, ix, F] = await Promise.all([read(env, k.list(list), null), index(env, k), failsOf(env, k)]), has = new Set(ix.videos.map((v) => v.id));
      return d ? say(200, { list, items: d.items.map(([i, title, channel, published, seconds]) => ({ id: i, title, channel, published, seconds, state: stateOf(i, title, has, F, now()), why: (F.by[i] || {}).why || "" })) }) : say(404, { error: "not read yet" });
    }
    if (id === null) { const ix = await index(env, k); return say(200, { ...ix, work: await read(env, k.work, null), next: await nextOf(env, k, ix, now()).catch(() => null) }); }
    if (!ID.test(id)) return say(400, { error: "that is not a video" });
    const doc = await read(env, k.one(id), null);
    return doc ? say(200, doc) : say(404, { error: "not written out yet" });
  }
  if (request.method !== "PUT") return say(405, { error: "GET or PUT" });
  const raw = await bodyOf(request, MOST_BYTES);
  if (raw === null) return say(413, { error: "too long" });
  let b; try { b = JSON.parse(raw); } catch (_) { return say(400, { error: "invalid json" }); }
  if (!b || typeof b !== "object") return say(400, { error: "send one thing to do" });
  const ix = await index(env, k), keep = () => env.USER_DATA.put(k.index, JSON.stringify(ix));
  for (const f of ["want", "failed", "forget", "remove"]) {
    if (!(f in b)) continue;
    const id = String(b[f]);
    if (!ID.test(id)) return say(400, { error: "that is not a video" });
    if (f === "remove") { await drop(env, k, id); return say(200, { ok: true }); }
    const had = ix.queue.find((q) => q.id === id);
    if (f === "want") {
      if (ix.videos.some((v) => v.id === id)) return say(200, { ok: true, already: true });
      ix.queue = [{ id, title: str(b.title, 200) || (had && had.title) || "", asked: now() }, ...ix.queue.filter((q) => q.id !== id)].slice(0, 200);
    } else if (f === "failed") { if (!had) { if (!ix.videos.some((v) => v.id === id)) await failed(env, k, id, { kind: b.kind, why: b.why }, now()); return say(200, { ok: true }); } Object.assign(had, { why: str(b.why, 300), kind: str(b.kind, 20), tried: now(), tries: (had.tries || 0) + 1 }); } else ix.queue = ix.queue.filter((q) => q.id !== id);
    await keep();
    return say(200, { ok: true, queue: ix.queue });
  }
  if (b.at) {                                                                                  // a key of its own: it is written while other pages write the list
    const a = b.at, num = (x) => (Number.isFinite(x) && x >= 0 ? Math.round(x) : 0);
    if (!ID.test(String(a.id)) || !["fetching", "listening", "waiting"].includes(a.stage)) return say(400, { error: "that is no state" });
    const w = { id: a.id, stage: a.stage, why: ["memory", "assistant", "battery", "disk", "download", "net", "turn"].includes(a.why) ? a.why : "", heard: num(a.heard), length: num(a.length), got: num(a.got), size: num(a.size), pc: str(a.pc, 12), at: now() };
    await env.USER_DATA.put(k.work, JSON.stringify(w));
    return say(200, { ok: true });
  }
  if (typeof b.better === "boolean") { ix.better = b.better; await keep(); return say(200, { ok: true, better: ix.better }); }
  if (b.check) {
    const c = b.check, id = String(c.id), doc = ID.test(id) ? await read(env, k.one(id), null) : null, was = ix.videos.find((v) => v.id === id);
    if (!doc || !was) return say(404, { error: "not written out yet" });
    if (doc.video.check && doc.video.check.level === 2 && !c.second) return say(200, { ok: true, check: doc.video.check });   // a full check is not undone by a small one
    const doubts = doubtsOf(doc.lines, c.doubts), check = checkOf(c, doubts, now(), doc.video.check);
    doc.video.check = check; doc.doubts = doubts; was.check = { at: check.at, level: check.level, tries: check.tries, doubts: check.doubts, agree: check.agree, share: check.share };
    await env.USER_DATA.put(k.one(id), JSON.stringify(doc));
    await shelve(env, k, (all) => all.map((x) => {
      if (x.video !== id) return x;
      const y = marked({ ...x, words_from: SOURCES[sourceOf(doc.video)] }, doubts, check);
      // the notes' reader looks at a note again only when it is newer, so one whose marks changed gets a new time
      return JSON.stringify(y.doubt) === JSON.stringify(x.doubt || []) ? y : { ...y, created: check.at + ((x.about && x.about.part) || 1) - 1 };
    }));
    await keep(); await env.USER_DATA.delete(k.work);
    return say(200, { ok: true, check, doubts });
  }
  const pl = await playlists(b, env, k, ix, say, now(), ask); if (pl) return pl;
  const s = b.save;
  if (!s || typeof s !== "object" || !ID.test(String(s.id))) return say(400, { error: "send one thing to do" });
  const had = await read(env, k.one(s.id), null);
  if (had && ix.videos.some((v) => v.id === s.id)) return say(200, { ...had, already: true });    // the same link again: the note that is there
  const ls = lines(s.segs);
  const words = ls.reduce((n, l) => n + l[1].split(" ").length, 0);
  if (words < 5) return say(422, { error: "there are no words in this video" });
  const v = { id: s.id, title: str(s.title, 300) || s.id, channel: str(s.channel, 200), published: /^\d{4}-\d{2}-\d{2}$/.test(s.published) ? s.published : "", seconds: Math.max(0, Math.round(+s.seconds || 0)),
    lang: str(s.lang, 12), auto: !!s.auto, how: ["captions", "transcript list", "listened"].includes(s.how) ? s.how : "captions", saved: now(), words, ...(ix.queue.some((q) => q.id === s.id) ? {} : s.from === "playlist" ? { from: "playlist" } : {}) };
  const notes = notesOf(v, ls, v.saved);
  v.parts = notes.length;
  const doc = { video: v, lines: ls };
  await env.USER_DATA.put(k.one(v.id), JSON.stringify(doc));
  await shelve(env, k, (n) => [...notes, ...n.filter((x) => x.video !== v.id)]);
  ix.videos = [v, ...ix.videos.filter((x) => x.id !== v.id)]; ix.queue = ix.queue.filter((q) => q.id !== v.id);
  await keep();
  return say(200, doc);
}
