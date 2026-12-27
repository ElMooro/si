// 2026-12-27 (Khalid: "in brain when i type in a youtube url: it should extract the audio in writing from that video and allow me
// to copy it and it should be added automatically to my brain notes and help train my ai"): the written-out videos of his brain.
// His apps read the video on his own connection and send the words here; this file keeps them, as private as his notes, for his
// own signed-in account (and our own service) alone, and hands them to every reader of /brain as notes marked kind "video", so a
// video's claim can always be told from his own words.
//   GET  /owner-api/brain-videos            -> {videos:[…], queue:[…]}
//   GET  /owner-api/brain-videos?id=<id>    -> {video, lines:[[ms, text]], text}
//   PUT  {save:{id,title,channel,published,seconds,lang,auto,how,segs:[[ms,ms,text]]}}   once per video; the same one is not saved twice
//   PUT  {want:<id>, title} | {failed:<id>, why, kind} | {forget:<id>} | {remove:<id>}   the list a phone leaves for the computer
const ID = /^[A-Za-z0-9_-]{11}$/;
export const MOST_BYTES = 4000000, SHELF_BYTES = 16000000, PART_LINES = 360, PART_CHARS = 60000;
const keys = (who) => ({ index: "bvidx:" + who, shelf: "bvnotes:" + who, one: (id) => "bvid:" + who + ":" + id });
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
    source: "YouTube: " + (v.channel || "unknown channel"), video: { id: v.id, title: v.title, channel: v.channel, published: v.published, part: i + 1, parts: parts.length },
    text: "Video: “" + (v.title || v.id) + "” by " + (v.channel || "an unknown channel") + (v.published ? ", " + v.published : "") + (parts.length > 1 ? " (part " + (i + 1) + " of " + parts.length + ")" : "") + ". What the video says, not Khalid’s own words.\n\n" + p.join("\n"),
  }));
}

const read = async (env, key, empty) => { const raw = await env.USER_DATA.get(key); return raw ? JSON.parse(raw) : empty; };
async function index(env, k) { const d = await read(env, k.index, {}); return { videos: Array.isArray(d.videos) ? d.videos : [], queue: Array.isArray(d.queue) ? d.queue : [] }; }
async function shelve(env, k, change) {
  let notes = change(await read(env, k.shelf, []));
  notes.sort((a, b) => b.created - a.created);
  let size = 0; notes = notes.filter((n) => (size += n.text.length + 400) <= SHELF_BYTES);       // the newest stay in the notes when it is full; every video stays on its own page
  await env.USER_DATA.put(k.shelf, JSON.stringify(notes));
}

// for GET /brain: his notes, and the videos after them. A fault here never costs him his own notes.
export async function videoNotes(env, who) { try { const n = await read(env, keys(who).shelf, []); return Array.isArray(n) ? n : []; } catch (_) { return []; } }
export const isVideoNote = (id) => /^yt-[A-Za-z0-9_-]{11}-\d+$/.test(String(id || ""));
async function drop(env, k, id) {
  const ix = await index(env, k);
  ix.videos = ix.videos.filter((v) => v.id !== id); ix.queue = ix.queue.filter((v) => v.id !== id);
  await env.USER_DATA.put(k.index, JSON.stringify(ix));
  await shelve(env, k, (n) => n.filter((x) => !x.video || x.video.id !== id));
  await env.USER_DATA.delete(k.one(id));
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

export async function brainVideos(request, env, url, { resolveIdentity, storeFor, corsHeaders, bodyOf, now = Date.now }) {
  const say = (status, doc) => new Response(JSON.stringify(doc), { status, headers: { ...corsHeaders(), "Content-Type": "application/json", "Cache-Control": "private, no-store", Vary: "Authorization" } });
  const who = await resolveIdentity(request, env);
  if (who.role === "anon") return say(401, { error: "sign in to see this" });
  if (who.role !== "owner" && who.role !== "service") return say(403, { error: "this belongs to one account" });
  if (!env.USER_DATA) return say(503, { error: "the notes are not reachable" });
  const k = keys(storeFor(who, url, env));
  if (request.method === "GET") {
    const id = url.searchParams.get("id");
    if (id === null) return say(200, await index(env, k));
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
    } else if (f === "failed") { if (had) Object.assign(had, { why: str(b.why, 300), kind: str(b.kind, 20), tried: now(), tries: (had.tries || 0) + 1 }); } else ix.queue = ix.queue.filter((q) => q.id !== id);
    await keep();
    return say(200, { ok: true, queue: ix.queue });
  }
  const s = b.save;
  if (!s || typeof s !== "object" || !ID.test(String(s.id))) return say(400, { error: "send one thing to do" });
  const had = await read(env, k.one(s.id), null);
  if (had && ix.videos.some((v) => v.id === s.id)) return say(200, { ...had, already: true });    // the same link again: the note that is there
  const ls = lines(s.segs);
  const words = ls.reduce((n, l) => n + l[1].split(" ").length, 0);
  if (words < 5) return say(422, { error: "there are no words in this video" });
  const v = { id: s.id, title: str(s.title, 300) || s.id, channel: str(s.channel, 200), published: /^\d{4}-\d{2}-\d{2}$/.test(s.published) ? s.published : "", seconds: Math.max(0, Math.round(+s.seconds || 0)),
    lang: str(s.lang, 12), auto: !!s.auto, how: ["captions", "transcript list", "listened"].includes(s.how) ? s.how : "captions", saved: now(), words };
  const notes = notesOf(v, ls, v.saved);
  v.parts = notes.length;
  const doc = { video: v, lines: ls };
  await env.USER_DATA.put(k.one(v.id), JSON.stringify(doc));
  await shelve(env, k, (n) => [...notes, ...n.filter((x) => !x.video || x.video.id !== v.id)]);
  ix.videos = [v, ...ix.videos.filter((x) => x.id !== v.id)]; ix.queue = ix.queue.filter((q) => q.id !== v.id);
  await keep();
  return say(200, doc);
}
