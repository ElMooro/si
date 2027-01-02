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
// 2026-12-28, later (Khalid: "make it where i just type it the youtube channel name and my system keep extracting every video in that channel or
// playlist one by one until it does all of them"): a channel is the playlist of everything it put up (UC… -> UU…). One given by its name in an
// address (@name) stands under that name until one of his devices has opened it and says which it is.
//   PUT  {addlist:<id>, title, channel:true}   PUT {page:{id:"@name", as:"UU…", title, items, part}}   part: only the newest, put before what is there
//   PUT  {retry:<list>}   its videos that did not open are waiting again      PUT {awake:true|false}   his laptop may stay awake for the lists while it is plugged in
//   PUT  {find:<words>} | {found:{q, matches, why}}   GET ?find=1   the name he typed, looked up by one of his devices, and what it found to pick from
// 2027-01-01 (Khalid: "you should scan my playlists daily and add anything new that isnt on my brain yet bcs i add stuff all the time"): every ticked
// list is read again from top to bottom once a day, and the page with all public playlists of his own channel is looked through for new ones. What was new
// stands in `news`; a list that can't be read any more says so and is tried every day.
//   PUT  {scan:true}              look through all of them now
//   PUT  {home:"channel/UC…"}     his own channel                          GET ?lists=1 -> also daily: {n, at, next, waiting, home, news:[{id, title, list, at, done}]}
//   GET  ?app=<device>&kind=laptop|phone&v=<version>   the plain list as a device asks for it: also todo, next.look, next.find
//   GET  ?videos=<from>           -> older rows of the list, 300 at a time     GET ?notes=<cursor>&since=<ms>  -> every video's notes, a page at a time
const ID = /^[A-Za-z0-9_-]{11}$/, LIST = /^(?:PL|UU|FL|OL|LL)[A-Za-z0-9_-]{0,60}$/, NAMED = /^(?:@|c\/|user\/)[^\s/?#&<>"]{1,100}$/;
export const MOST_BYTES = 4000000, SHELF_BYTES = 3000000, ROWS = 300, PART_LINES = 360, PART_CHARS = 60000;
const keys = (who) => ({ index: "bvidx:" + who, shelf: "bvnotes:" + who, work: "bvwork:" + who, lists: "bvlists:" + who, fails: "bvfails:" + who, find: "bvfind:" + who, seen: "bvseen:" + who, all: "bvid:" + who + ":", list: (id) => "bvlist:" + who + ":" + id, one: (id) => "bvid:" + who + ":" + id });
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

// ---- in English, and only what was said (Khalid, 2026-12-28: "All notes should be in english", with a photo of a note in another language and of
// one with the row times between its words). YouTube gives a video it dubbed itself automatic captions in every language, and its written transcript says
// each row's time in words for a screen reader. The apps leave both out themselves now; this is for an older app, and for the notes from before.
const SAYS_TIME = String.raw`(?:(\d+) hours?(?:, ?| |$))?(?:(\d+) minutes?(?:, ?| |$))?(?:(\d+) seconds?(?: |$))?`;
const timeOf = (m) => (m && (m[1] || m[2] || m[3]) ? ((+m[1] || 0) * 3600 + (+m[2] || 0) * 60 + (+m[3] || 0)) : -1);
const ENGLISH = new Set("the and to of that it you for with are this was be not have they your if but or what we do from it's don't you're that's".split(" "));
export function english(text) {
  const t = String(text || "").toLowerCase().replace(/’/g, "'"), all = (t.match(/\p{L}/gu) || []).length, latin = (t.match(/[a-z]/g) || []).length;
  if (!all || latin < all * 0.9) return false;
  const w = t.match(/[a-z']+/g) || []; return w.length < 40 || w.filter((x) => ENGLISH.has(x)).length >= w.length * 0.12;
}
// one row of the transcript: "7 seconds far fewer" at 0:07 -> "far fewer"; the same words at another time are the speaker's
export function unsaid(ms, text) { const m = new RegExp("^" + SAYS_TIME).exec(String(text || "").trim()), at = timeOf(m); return at >= 0 && at === Math.floor(ms / 1000) ? String(text).trim().slice(m[0].length) : text; }
// the same in lines put together before: each label's time lies between its line's and the next one's, and they only go up. -> null when there are none
export function mended(ls, seconds) {
  let last = -1, n = 0; const re = new RegExp("(?<![\\w$.,:-])" + SAYS_TIME, "g");
  const out = ls.map(([at, text], i) => {
    const from = Math.floor(at / 1000), to = i + 1 < ls.length ? Math.floor(ls[i + 1][0] / 1000) : Math.max(from, seconds || 1e9);
    return [at, text.replace(re, (m, h, mi, s) => { const v = timeOf([m, h, mi, s]); if (v < from || v > to || v <= last) return m; last = v; n++; return ""; }).replace(/\s+/g, " ").trim()];
  });
  return n >= 3 && n * 60 >= (ls[ls.length - 1][0] - ls[0][0]) / 1000 ? { lines: out.filter((l) => l[1]), n } : null;
}
const tongue = (code) => { try { return new Intl.DisplayNames(["en"], { type: "language" }).of(code) || code; } catch (_) { return code; } };
const TRANSLATED = { channel: "English captions the channel wrote for a video in ", youtube: "YouTube's English translation of a video in ", dub: "YouTube's English dub of a video in ", listened: "translated from its sound on his computer, a video in " };
const sourceSays = (v) => (v.translated ? TRANSLATED[v.how === "listened" ? "listened" : v.by || "youtube"] + tongue(v.translated) : SOURCES[sourceOf(v)]);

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
  // a small free model that translates by ear gets the gist and loses words (seen in desktop-video.yml), so nothing is learned from it either
  const rough = String(note.words_from || "").startsWith(TRANSLATED.listened); if (!check && !rough) return note;
  const mine = doubts.filter((d) => note.text.includes(d.passage)), other = rough || (check.level === 2 && check.agree < 0.5);   // other: the second listener heard different words altogether, so no line of it is to be learned from
  const lines = other ? note.text.slice(note.text.indexOf("\n\n") + 2).split("\n").flatMap((l) => l.match(/[\s\S]{1,300}(?=\s|$)/g) || []).map((l) => l.trim()).filter(Boolean) : [];
  return { ...note, doubt: [...new Set([...lines, ...mine.map((d) => d.passage)])], doubts: mine.map((d) => ({ at: d.at, said: d.said, maybe: d.maybe, kind: d.kind, why: d.why, sure: d.sure })), ...(check ? { checked: check.at, compared: check.level === 2, agree: check.agree } : {}) };
}
const sourceOf = (v) => (v.how === "listened" ? "listened" : v.auto ? "auto" : "captions");

// 2026-12-28 (Khalid: "make.sure they are saved one by ine with the title of the video first"): a note starts with the video's title, alone on its
// line; whose words they are comes under it. A long video is several notes, each with the title. Notes from before get the same start when they are read.
const headOf = (a) => a.title + "\nVideo by " + (a.channel || "an unknown channel") + (a.published ? ", " + a.published : "") + (a.parts > 1 ? ", part " + a.part + " of " + a.parts : "") + (a.translated ? ", translated into English from " + tongue(a.translated) : "") + ". What the video says, not Khalid’s own words.";
export function titled(n) {
  const t = String(n.text || ""), end = t.indexOf("\n\n"), first = end < 0 ? t : t.slice(0, end);
  return n.about && n.about.title && /^Video: “[^\n]* What the video says, not Khalid’s own words\.$/.test(first) ? { ...n, text: headOf(n.about) + t.slice(first.length) } : n;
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
    source: "YouTube: " + (v.channel || "unknown channel"), video: v.id, words_from: sourceSays(v), about: { title: v.title, channel: v.channel, published: v.published, part: i + 1, parts: parts.length, ...(v.translated ? { translated: v.translated } : {}), ...(v.lists && v.lists.length ? { lists: v.lists } : {}) },
    text: headOf({ title: v.title || v.id, channel: v.channel, published: v.published, part: i + 1, parts: parts.length, translated: v.translated }) + "\n\n" + p.join("\n"),
  }));
}

// the notes of one video as they stand now: its words, the marks of its check and what he changed himself. The AI's reader takes them page by page (?notes=).
export function notesFrom(doc) {
  const v = doc.video, base = v.noted || v.saved, mine = doc.mine || {};
  return notesOf(v, doc.lines, base).map((n, i) => { const m = mine[i + 1]; return { ...marked(n, doc.doubts || [], v.check), ...(m ? { pinned: !!m.pinned, ...(m.text ? { text: m.text } : {}), ...(m.edited ? { edited: m.edited } : {}) } : {}) }; }).map(titled);
}
const read = async (env, key, empty) => { const raw = await env.USER_DATA.get(key); return raw ? JSON.parse(raw) : empty; };
async function index(env, k) { const d = await read(env, k.index, {}); return { videos: Array.isArray(d.videos) ? d.videos : [], queue: Array.isArray(d.queue) ? d.queue : [], better: d.better === true, awake: d.awake === true, ...(d.pace ? { pace: d.pace } : {}) }; }
async function shelve(env, k, change) {
  let notes = change((await read(env, k.shelf, [])).map(titled));
  notes.sort((a, b) => b.created - a.created);
  let size = 0; notes = notes.filter((n) => (size += n.text.length + 400) <= SHELF_BYTES);       // the newest go with his notes, so that they open fast; every video stays on its own page and in ?notes=
  await env.USER_DATA.put(k.shelf, JSON.stringify(notes));
}

// ---------- when a single link is tried again ----------
// 0: not again. What is over in a while (adverts, a page that did not open) after one hour, then two, four …, six times in all; the rest as before, three times, six hours apart.
const SHUT = new Set(["private", "members", "age", "words", "address", "refused", "stopped"]), SOON = new Set(["advert", "load", "captions", "stuck", "step", "fault", "bot"]);
export function again(q, en = false) {
  if (q.kind === "foreign") return !en || q.tries > 2 ? 0 : q.tries > 1 ? q.tried + 6 * 3600e3 : 1;   // an app that takes the English words itself has it at once; not again and again when none come
  if (!q.tried || q.kind === "silent") return 1; if (SHUT.has(q.kind)) return 0; const n = q.tries || 1;
  return SOON.has(q.kind) ? (n >= 6 ? 0 : q.tried + (q.kind === "bot" ? 6 : Math.min(12, 2 ** (n - 1))) * 3600e3) : n >= 3 ? 0 : q.tried + 6 * 3600e3;
}
const queued = (ix, en) => ix.queue.map((q) => ({ ...q, next: again(q, en) }));
// ---------- his playlists ----------
const NEVER = new Set(["private", "members", "age", "words", "refused", "removed", "gone"]), MONTH = 30 * 86400, MOST_LISTS = 200, MOST_ITEMS = 20000, AWAKE = 15 * 60e3;
// when a list that could not be read is tried again: soon at first, then later and later; 0: not again by itself, it needs him
// A list that was read before is never given up: he may open it again on YouTube any day.
const again_ = (l) => { if (!l.tried) return 1; const n = l.tries || 1, no = l.kind === "gone" || l.kind === "shut", at = no ? [1, 6, 24] : [1 / 6, 1, 3, 6, 12]; return n > at.length && !l.at ? 0 : l.tried + at[Math.min(n, at.length) - 1] * 3600e3; };
const listsOf = async (env, k) => { const d = await read(env, k.lists, {}); return { ...d, at: +d.at || 0, lists: Array.isArray(d.lists) ? d.lists : [] }; };
const DAILY = 20 * 3600e3, shelfAt = (L) => (L.home ? L.home + "/playlists" : ""), stale = (at, L, now) => !at || now - at > DAILY || at < (L.check || 0);
// the daily look through his lists, for the page
function dailyOf(L, has, now) {
  const on = L.lists.filter((l) => l.on && l.src === "link"), read = on.filter((l) => l.at), names = new Map(L.lists.map((l) => [l.id, l.title]));
  return !on.length ? null : { n: on.length, at: Math.max(0, ...read.map((l) => l.at)), next: read.length ? Math.min(...read.map((l) => l.at)) + DAILY : 0, waiting: on.filter((l) => stale(l.at, L, now) && !(l.why && !stale(l.tried, L, now))).length, shut: on.filter((l) => l.at && l.why && l.tried > l.at).length,
    ...(L.home ? { home: L.homeAt || 0 } : {}), news: (L.news || []).filter((x) => now - x.at < 7 * 86400e3).slice(0, 60).map((x) => ({ ...x, list: names.get(x.list) || "", done: has.has(x.id) })) };
}
const failsOf = async (env, k) => { const d = await read(env, k.fails, {}); return { by: d.by || {}, pause: +d.pause || 0, why: d.why || "" }; };
// where one video of a playlist stands: done | gone | failed (never again) | later (tried, once more in a while) | listen (no captions: its sound is written out after the rest) | waiting
function stateOf(id, title, has, fails, now) {
  if (has.has(id)) return "done";
  const f = fails.by[id];
  if (!title) return "gone";
  if (!f) return "waiting";
  if (NEVER.has(f.kind)) return "failed";
  if (f.kind === "silent") return "listen"; if (f.kind === "foreign") return "later";
  return (f.tries || 0) >= 3 ? "failed" : now - f.at < 12 * 3600e3 ? "later" : "waiting";
}
async function countLists(env, k, ix, now, by = {}) {
  const on = readingNow(by, now), L = await listsOf(env, k), fails = await failsOf(env, k), has = new Set(ix.videos.map((v) => v.id));
  const docs = await Promise.all(L.lists.map((l) => (l.kept ? read(env, k.list(l.id), null) : null)));
  return { L, fails, has, docs, rows: L.lists.map((l, i) => {
    const c = { done: 0, failed: 0, left: 0, later: 0, listen: 0 }, whys = {}, mine = new Set(), at = [];
    for (const [id, title] of (docs[i] && docs[i].items) || []) { const s = stateOf(id, title, has, fails, now); if (s === "done") { c.done++; mine.add(id); } else if (s === "gone" || s === "failed") c.failed++; else { c.left++; if (s === "later" || s === "listen") c[s]++; if (on.has(id)) at.push(title); }
      if (s === "gone" || s === "failed" || s === "later") { const w = s === "gone" ? "Private or deleted on YouTube." : (fails.by[id] || {}).why || "It did not open."; whys[w] = (whys[w] || 0) + 1; } }
    // what went wrong, most often first, and the newest one that is in: he sees that it moves, and why something does not
    const last = ix.videos.filter((v) => mine.has(v.id)).reduce((a, v) => (!a || v.saved > a.saved ? v : a), null), day = ix.videos.reduce((n, v) => n + (mine.has(v.id) && now - v.saved < 86400e3 ? 1 : 0), 0);
    return { ...l, ...c, ...(l.why && !l.kept ? { next: again_(l) } : {}), ...(at.length ? { reading: at.slice(0, 3) } : {}), ...(day ? { day } : {}), ...(last ? { last: { title: last.title, at: last.saved } } : {}), ...(Object.keys(whys).length ? { whys: Object.entries(whys).sort((a, b) => b[1] - a[1]).slice(0, 5) } : {}) };
  }) };
}
// What his devices take next: every ticked list's videos that are not in his brain yet. Playlists first, the newest video first; then the channels, a
// video of each in turn, each from its newest; the ones without captions last. Two devices at work at once get different ones. me: {pc, kind} or null.
async function nextOf(env, k, ix, now, me = null, seen = {}) {
  const L = await listsOf(env, k), on = L.lists.filter((l) => l.on), find = await read(env, k.find, null), asks = find && !find.at && now - find.asked < 86400e3 ? [find.q] : [];
  // once a day: did he make a new playlist?
  if (me && L.home && !asks.length && stale(L.homeAt, L, now) && now - (L.homeTried || 0) > 3 * 3600e3) asks.push(shelfAt(L));
  if (!on.length && !asks.length) return null;
  const fails = await failsOf(env, k), has = new Set(ix.videos.map((v) => v.id)), all = new Set(), wait = new Set(ix.queue.map((q) => q.id)), own = [], turns = [], known = {};
  const docs = await Promise.all(on.map((l) => (l.kept ? read(env, k.list(l.id), null) : null)));
  docs.forEach((d, i) => {
    const mine = []; if (d && d.items) known[on[i].id] = d.items.slice(0, 30).map((x) => x[0]);
    for (const [id, title, , published] of (d && d.items) || []) { let s = stateOf(id, title, has, fails, now); if (s === "later" && me && me.en && fails.by[id].kind === "foreign" && (fails.by[id].tries < 2 || (fails.by[id].tries < 3 && now - fails.by[id].at > 6 * 3600e3))) s = "waiting"; if ((s === "waiting" || s === "listen") && !wait.has(id) && !all.has(id)) { all.add(id); mine.push({ id, title, published, listen: s === "listen" }); } }
    if (on[i].channel) turns.push(mine); else own.push(...mine);
  });
  own.sort((a, b) => (b.published > a.published ? 1 : b.published < a.published ? -1 : 0));
  for (let i = 0; turns.some((t) => i < t.length); i++) for (const t of turns) if (i < t.length) own.push(t[i]);
  const items = [...own.filter((x) => !x.listen), ...(me && me.kind === "phone" ? [] : own.filter((x) => x.listen))];
  const awake = me ? Object.keys(seen).filter((p) => p !== me.pc && now - seen[p].at < AWAKE).concat(me.pc).sort() : [], from = me ? awake.indexOf(me.pc) * 12 : 0;
  const due = on.filter((l) => l.src === "link" && stale(l.at, L, now) && again_(l) && now >= again_(l));
  return { n: items.length, items: items.slice(from < items.length ? from : 0).slice(0, 12).map(({ id, title, listen }) => ({ id, title, listen })), pause: fails.pause > now ? fails.pause : 0, every: speedOf(ix.pace, now).every * Math.max(1, awake.length),
    // a channel's newest video stands first, so it is read down to what is known; into a playlist he may put one anywhere, often at the end: always the whole of it
    read: due.filter((l) => LIST.test(l.id)).map((l) => l.id), ...(me ? { look: due.map((l) => ({ id: l.id, channel: !!l.channel, ...(l.at || l.tried ? {} : { fresh: true }), known: (l.channel && l.at && !(l.said > l.kept && l.shorts < 3) && known[l.id]) || [] })), find: asks } : {}) };
}
// ---------- how fast ----------
// Khalid, 2026-12-30: "what about extracting from more than 5 at the time". One video a minute to begin with. Every ten that open well make it a fifth
// faster, up to two a minute. The first time YouTube asks for a proof, or videos stop opening, it takes twice as long from then on (and for two weeks it
// does not come near the speed that brought the question again). It is one speed for all his devices, because they share one line to YouTube.
const FIRST = 60e3, FAST = 30e3, SLOW = 300e3;
export const speedOf = (p, now) => { const least = p && p.till > now ? p.least : FAST; return { every: Math.max(least, Math.min(SLOW, (p && +p.every) || FIRST)), least }; };
export function faster(p, now) { const s = speedOf(p, now), ok = ((p && p.ok) || 0) + 1; return { ...(p || {}), every: ok >= 10 ? Math.max(s.least, Math.round(s.every * .8)) : s.every, ok: ok >= 10 ? 0 : ok }; }
export function slower(p, now, asked) { const s = speedOf(p, now); return { every: Math.min(SLOW, s.every * 2), ok: 0, least: asked ? Math.min(SLOW, Math.round(s.every * 1.5)) : s.least, till: asked ? now + 14 * 86400e3 : (p && p.till) || 0 }; }
// ---------- his devices ----------
// Which of them is awake, for the page ("your laptop was last on at …") and so that two never take the same video. A list written by two devices in
// the same minute can lose a line; every video has a key of its own, so what is missing is put back a few times a day.
async function device(env, k, url, ix, now, keep) {
  const pc = url.searchParams.get("app"); if (!/^[a-z0-9]{4,16}$/.test(pc || "")) return null;
  const me = { pc, kind: url.searchParams.get("kind") === "phone" ? "phone" : "laptop", en: url.searchParams.get("en") === "1" }, d = await read(env, k.seen, {}), by = d.by || {}, had = by[pc];
  const did = str(url.searchParams.get("did"), 40).replace(/[^a-z0-9 -]/g, "");                 // what the last visit did not finish ("list stopped 20s"): no title, no address
  let write = !had || now - had.at > 4 * 60e3 || (had.did || "") !== did;
  if (env.USER_DATA.list && now - (d.swept || 0) > 6 * 3600e3) {
    const has = new Set(ix.videos.map((v) => v.id)), fails = await failsOf(env, k), lost = []; let cursor;
    do { const p = await env.USER_DATA.list({ prefix: k.all, cursor }); for (const x of p.keys) { const id = x.name.slice(k.all.length); if (!has.has(id) && (fails.by[id] || {}).kind !== "removed") lost.push(id); } cursor = p.list_complete ? null : p.cursor; } while (cursor);
    const back = (await Promise.all(lost.slice(0, 200).map((id) => read(env, k.one(id), null)))).filter((x) => x && x.video);
    if (back.length) { ix.videos = [...ix.videos, ...back.map((x) => rowOf(x.video))].sort((a, b) => b.saved - a.saved); await keep(); }
    d.swept = now; write = true;
  }
  if (write) { for (const p of Object.keys(by)) if (now - by[p].at > 30 * 86400e3) delete by[p]; by[pc] = { at: now, kind: me.kind, v: str(url.searchParams.get("v"), 20), ...(did ? { did } : {}), ...(had && had.on && now - had.onAt < READS ? { on: had.on, onAt: had.onAt } : {}) }; await env.USER_DATA.put(k.seen, JSON.stringify({ ...d, by })); }
  return { me, by };
}
// the Windows app listens a second time only while nobody uses the computer since 2.0.485: an earlier one slowed his laptop with it, so it isn't asked to
const older = (v, n) => { const m = /^2\.0\.(\d+)$/.exec(v || ""); return !!m && +m[1] < n; };
const rowOf = (v) => { const c = v.check; return c ? { ...v, check: { at: c.at, level: c.level, tries: c.tries, doubts: c.doubts, agree: c.agree, share: c.share, ...(c.ad || /in an advert/.test(c.why || "") ? { ad: true } : {}) } } : v; };
// the videos his devices have open right now, as each of them says when it begins one
const READS = 10 * 60e3, readingNow = (by, now) => new Set(Object.values(by || {}).flatMap((x) => (x.on && now - x.onAt < READS ? x.on : [])));
const lastSeen = (by) => { const o = {}; for (const x of Object.values(by || {})) if (!o[x.kind] || x.at > o[x.kind].at) o[x.kind] = { at: x.at, v: x.v, ...(x.did ? { did: x.did } : {}) }; return o; };
// which videos still want a check: the ones never looked at, and the next to be listened to (pasted ones first; three tries, hours apart; nine when an advert stood in the way)
const todoOf = (ix, now) => ({ check: ix.videos.filter((v) => !v.check).slice(0, 40).map((v) => v.id), ear: ix.videos.filter((v) => !v.translated && !(v.check && v.check.level === 2) && (!v.check || !v.check.tries || (v.check.tries < (v.check.ad ? 9 : 3) && now - v.check.at > 6 * 3600e3)) && /^en|^$/.test(String(v.lang || "").toLowerCase())).sort((a, b) => !!a.from - !!b.from).slice(0, 3).map(({ id, from, lang, check }) => ({ id, from, lang, check })) });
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
// the names of his playlists that a video stands in: they stay with its note
async function namesOf(env, k, id) { const L = (await listsOf(env, k)).lists.filter((l) => l.kept && !l.channel && l.title), d = await Promise.all(L.map((l) => read(env, k.list(l.id), null))); return L.filter((l, i) => d[i] && d[i].items.some((x) => x[0] === id)).map((l) => str(l.title, 100)).slice(0, 10); }
async function keepItems(env, k, L, id, items, now, more = {}) {
  const l = L.lists.find((x) => x.id === id);
  // Google lets its answers be kept for thirty days; a playlist updated since starts again
  await env.USER_DATA.put(k.list(id), JSON.stringify({ id, items }), l.src === "google" ? { expirationTtl: MONTH } : undefined);
  Object.assign(l, { kept: items.length, at: now, n: items.length, tried: 0, tries: 0, kind: "", why: "" }, more);
  await env.USER_DATA.put(k.lists, JSON.stringify(L));
}
async function failed(env, k, id, f, now) {
  const F = await failsOf(env, k), had = F.by[id] || {}; F.by[id] = { kind: str(f.kind, 20), why: str(f.why, 300), tries: (had.kind === f.kind ? had.tries || 0 : 0) + 1, at: now };
  await env.USER_DATA.put(k.fails, JSON.stringify(F));
}
// -> an answer when the request is about playlists, else null
async function playlists(b, env, k, ix, say, now, ask) {
  const L = await listsOf(env, k), save = () => env.USER_DATA.put(k.lists, JSON.stringify(L)), all = async () => { const by = (await read(env, k.seen, {})).by, c = await countLists(env, k, ix, now, by); return { at: c.L.at, lists: c.rows, daily: dailyOf(c.L, c.has, now), awake: ix.awake === true, every: speedOf(ix.pace, now).every, pause: c.fails.pause > now ? c.fails.pause : 0, seen: lastSeen(by) }; };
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
    let id = String(b.addlist), channel = b.channel === true; if (/^UC[A-Za-z0-9_-]{22}$/.test(id)) { id = "UU" + id.slice(2); channel = true; } if (NAMED.test(id) || /^UU/.test(id)) channel = true;
    if (!NAMED.test(id) && (!LIST.test(id) || id.length < 13)) return bad();                  // a playlist made lately has 13 signs, one from before 34 or 18
    L.no = (L.no || []).filter((x) => x !== id);
    const name = id.toLowerCase(), l = L.lists.find((x) => x.id === id || (x.name && x.name === name));
    if (!l) { if (L.lists.length >= MOST_LISTS) return say(409, { error: "Your list of playlists is full." }); L.lists.push({ id, title: str(b.title, 200) || (NAMED.test(id) ? id.replace(/^(c|user)\//, "") : ""), n: 0, privacy: "", on: true, src: "link", added: now, ...(channel ? { channel: true } : {}), ...(NAMED.test(id) ? { name } : {}) }); } else { l.on = true; if (!l.kept) Object.assign(l, { added: now, tried: 0, tries: 0, kind: "", why: "" }); }
    await save(); return say(200, await all());
  }
  if ("find" in b) {
    const q = str(b.find, 100); if (q.length < 2) return say(400, { error: "Type a channel’s name." });
    const f = { q, asked: now, at: 0, matches: [], why: "" }; await env.USER_DATA.put(k.find, JSON.stringify(f)); return say(200, f);
  }
  if (b.scan === true) { L.check = now; if (L.homeAt) L.homeTried = 0; for (const l of L.lists) if (l.at && l.why) Object.assign(l, { tried: Math.min(l.tried || 0, l.at + 1), tries: 0 }); await save(); return say(200, await all()); }   // he presses Check now
  if ("home" in b) { const h = String(b.home || ""); if (h && !/^channel\/UC[A-Za-z0-9_-]{22}$/.test(h)) return say(400, { error: "that is no channel" }); Object.assign(L, { home: h, homeAt: 0, homeTried: 0 }); await save(); return say(200, await all()); }
  if (b.found && L.home && str(b.found.q, 100) === shelfAt(L)) {                               // the public playlists of his own channel: a new one goes on the list by itself
    const m = (Array.isArray(b.found.matches) ? b.found.matches : []).filter((x) => x && /^PL/.test(x.id) && LIST.test(x.id) && x.id.length > 12).slice(0, 200), had = new Map(L.lists.map((l) => [l.id, l])), no = new Set(L.no || []);
    L.homeTried = now;
    // is it really that page? Two of the lists he has must stand on it
    const mine = L.lists.filter((l) => /^PL/.test(l.id) && l.src === "link" && !l.why), there = mine.filter((l) => m.some((x) => x.id === l.id)).length;
    if (m.length && there >= Math.min(2, mine.length)) {
      L.homeAt = now; for (const x of m) if (!had.has(x.id) && !no.has(x.id) && L.lists.length < MOST_LISTS) L.lists.push({ id: x.id, title: str(x.title, 200), n: 0, privacy: "", on: true, src: "link", added: now, auto: now });
    }
    await save(); return say(200, { ok: true });
  }
  if (b.found) {
    const f = await read(env, k.find, null); if (!f || f.q !== str(b.found.q, 100)) return say(200, { ok: true });
    const m = (Array.isArray(b.found.matches) ? b.found.matches : []).filter((x) => x && (/^UC[A-Za-z0-9_-]{22}$/.test(x.id) || (LIST.test(x.id) && x.id.length > 12))).slice(0, 200);
    Object.assign(f, { at: now, why: str(b.found.why, 300), matches: m.map((x) => ({ id: x.id, kind: /^UC/.test(x.id) ? "channel" : "playlist", title: str(x.title, 200), by: str(x.by, 100), about: str(x.about, 120) })) });
    await env.USER_DATA.put(k.find, JSON.stringify(f)); return say(200, f);
  }
  if (b.pick) { const l = find(String(b.pick.id)); if (!l) return bad(); l.on = b.pick.on === true; await save(); return say(200, await all()); }
  if ("droplist" in b) { const id = String(b.droplist); if (!LIST.test(id) && !NAMED.test(id)) return bad(); L.lists = L.lists.filter((l) => l.id !== id); L.no = [id, ...(L.no || []).filter((x) => x !== id)].slice(0, 500); await env.USER_DATA.delete(k.list(id)); await save(); return say(200, await all()); }
  if ("retry" in b) {                                                                         // what did not open is waiting again; what he took out himself stays out
    const l = find(String(b.retry)); if (!l) return bad();
    const F = await failsOf(env, k), d = await read(env, k.list(l.id), null); for (const [id] of (d && d.items) || []) if (F.by[id] && !["removed", "silent", "foreign"].includes(F.by[id].kind)) delete F.by[id]; else if (F.by[id] && F.by[id].kind === "foreign") F.by[id].tries = 1;
    await env.USER_DATA.put(k.fails, JSON.stringify(F)); if (!l.kept) { Object.assign(l, { tried: 0, tries: 0, kind: "", why: "" }); await save(); } return say(200, await all());
  }
  if (Array.isArray(b.reading)) {
    const pc = String(b.pc); if (!/^[a-z0-9]{4,16}$/.test(pc)) return say(400, { error: "which device is it?" });
    const d = await read(env, k.seen, {}), by = d.by || {}; if (by[pc]) { Object.assign(by[pc], { on: b.reading.filter((x) => ID.test(x)).slice(0, 5), onAt: now, at: now }); await env.USER_DATA.put(k.seen, JSON.stringify({ ...d, by })); } return say(200, { ok: true });
  }
  if (b.page) {                                                                                 // a playlist or channel anyone may see, read by one of his devices from its own page
    let l = find(String(b.page.id)); if (!l) return bad();
    if (!Array.isArray(b.page.items)) { Object.assign(l, { tried: now, tries: (l.tries || 0) + 1, kind: str(b.page.kind, 20), why: str(b.page.why, 300) }); await save(); return say(200, { ok: true }); }
    const as = String(b.page.as || "");
    if (NAMED.test(l.id)) {                                                                     // now it is known which channel the name stands for
      if (!/^UU[A-Za-z0-9_-]{22}$/.test(as)) return say(400, { error: "which channel is it?" });
      const other = find(as); if (other) { other.on = other.on || l.on; other.name = l.name; L.lists = L.lists.filter((x) => x !== l); l = other; } else l.id = as;
    }
    const got = b.page.items.filter((x) => Array.isArray(x) && ID.test(x[0])).map((x) => [x[0], str(x[1], 200), l.channel ? "" : str(x[2], 200), "", Math.max(0, Math.round(+x[3] || 0))]);
    // the page says how many there are; when fewer came, what was found before stays, and the whole list is read again some hours later, twice at most
    const more = b.page.more === true, said = b.page.part || more ? 0 : Math.max(0, Math.round(+b.page.all || 0)), few = said > new Set(got.map((x) => x[0])).size, before = ((await read(env, k.list(l.id), null)) || {}).items || [], old = b.page.part || more || few ? before : [];
    const items = [...new Map([...got, ...old, ...got].map((x) => [x[0], x])).values()].slice(0, MOST_ITEMS), again = few && items.length < said && (l.shorts || 0) < 2, title = str(b.page.title, 200).replace(/^Uploads from (?=.)/, "");
    // what came since the last look and is not in his brain: the page names it
    if (!more && (l.at || l.auto)) { const knew = new Set(l.at ? before.map((x) => x[0]) : []), has = new Set(ix.videos.map((v) => v.id)), fresh = items.filter((x) => x[1] && !knew.has(x[0]) && !has.has(x[0])).map((x) => ({ id: x[0], title: x[1], list: l.id, at: now })); if (fresh.length) L.news = [...fresh, ...(L.news || []).filter((x) => !fresh.some((y) => y.id === x.id))].slice(0, 200); }
    await keepItems(env, k, L, l.id, items, now, { ...(l.src === "link" ? { title: (l.channel && title) || (l.channel ? l.title : title) || l.title || l.id } : {}), ...(more ? { at: l.at || 0 } : {}), ...(said ? { said, shorts: items.length < said ? (l.shorts || 0) + 1 : 0 } : {}), ...(again ? { at: now - 17 * 3600e3 } : {}) });   // more: the first rows only, kept in case the app is left before the end; the list is read again
    return say(200, { ok: true, kept: items.length });
  }
  if (b.hold) { const F = await failsOf(env, k); F.pause = now + Math.max(0, Math.min(24 * 3600e3, +b.hold.ms || 0)); F.why = str(b.hold.why, 200); ix.pace = slower(ix.pace, now, +b.hold.ms >= 6 * 3600e3); await env.USER_DATA.put(k.index, JSON.stringify(ix)); await env.USER_DATA.put(k.fails, JSON.stringify(F)); return say(200, { ok: true }); }
  return null;
}

// for GET /brain: his notes, and the videos after them. A fault here never costs him his own notes.
export async function videoNotes(env, who) { try { const n = await read(env, keys(who).shelf, []); return Array.isArray(n) ? n.map(titled) : []; } catch (_) { return []; } }
export const isVideoNote = (id) => /^yt-[A-Za-z0-9_-]{11}-\d+$/.test(String(id || ""));
// words that came in another language are not kept: the video waits for an app that takes the English ones
async function foreign(env, k, ix, v, now) {
  const why = "It came in another language. The newest JustHodl app writes it out in English.", q = ix.queue.find((x) => x.id === v.id);
  if (q || v.from !== "playlist") { ix.queue = [{ ...(q || { id: v.id, asked: now }), title: str(v.title, 200), why, kind: "foreign", tried: now, tries: (q && q.kind === "foreign" ? q.tries || 0 : 0) + 1 }, ...ix.queue.filter((x) => x.id !== v.id)].slice(0, 200); await env.USER_DATA.put(k.index, JSON.stringify(ix)); } else await failed(env, k, v.id, { kind: "foreign", why }, now);
}
async function drop(env, k, id, his = true) {
  const ix = await index(env, k);
  ix.videos = ix.videos.filter((v) => v.id !== id); ix.queue = ix.queue.filter((v) => v.id !== id);
  await env.USER_DATA.put(k.index, JSON.stringify(ix));
  await shelve(env, k, (n) => n.filter((x) => x.video !== id));
  await env.USER_DATA.delete(k.one(id));
  if (his && (await listsOf(env, k)).lists.length) await failed(env, k, id, { kind: "removed", why: "You took it out of your brain." }, Date.now());   // a ticked playlist must not bring it back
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
    for (const n of got) { const [, id, part] = /^yt-(.{11})-(\d+)$/.exec(n.id), doc = await read(env, k.one(id), null); if (doc) { doc.mine = { ...doc.mine, [part]: { pinned: !!n.pinned, ...(n.text ? { text: String(n.text).slice(0, PART_CHARS * 2) } : {}), ...(n.edited ? { edited: +n.edited } : {}) } }; await env.USER_DATA.put(k.one(id), JSON.stringify(doc)); } }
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
    if (url.searchParams.get("lists") !== null) { const ix = await index(env, k), by = (await read(env, k.seen, {})).by, c = await countLists(env, k, ix, now(), by); return say(200, { at: c.L.at, daily: dailyOf(c.L, c.has, now()), awake: ix.awake === true, every: speedOf(ix.pace, now()).every, lists: c.rows, pause: c.fails.pause > now() ? c.fails.pause : 0, seen: lastSeen(by) }); }
    if (list !== null) {
      if (!LIST.test(list) && !NAMED.test(list)) return say(400, { error: "that is not a playlist" });
      const [d, ix, F, S] = await Promise.all([read(env, k.list(list), null), index(env, k), failsOf(env, k), read(env, k.seen, {})]), on = readingNow(S.by, now()), has = new Set(ix.videos.map((v) => v.id));
      const from = Math.max(0, parseInt(url.searchParams.get("from"), 10) || 0);
      return d ? say(200, { list, n: d.items.length, items: d.items.slice(from, from + 1000).map(([i, title, channel, published, seconds]) => ({ id: i, title, channel, published, seconds, state: on.has(i) && !has.has(i) ? "reading" : stateOf(i, title, has, F, now()), why: (F.by[i] || {}).why || "" })) }) : say(404, { error: "not read yet" });
    }
    if (url.searchParams.get("find") !== null) return say(200, (await read(env, k.find, null)) || { q: "", matches: [] });
    if (url.searchParams.get("notes") !== null) {                                                // oldest change first, so a page keeps its place while new videos come in
      const since = +url.searchParams.get("since") || 0, from = Math.max(0, parseInt(url.searchParams.get("notes"), 10) || 0), all = (await index(env, k)).videos.map((v) => [v.noted || v.saved, v.id]).filter((x) => x[0] > since).sort((a, b) => a[0] - b[0] || (a[1] < b[1] ? -1 : 1));
      const notes = []; let at = from, size = 0;
      while (at < all.length && at - from < 60 && size < 3000000) { const docs = await Promise.all(all.slice(at, at + 10).map((x) => read(env, k.one(x[1]), null))); for (const doc of docs) if (doc) for (const n of notesFrom(doc)) { notes.push(n); size += n.text.length; } at += docs.length; }
      return say(200, { notes, videos: all.length, next: at < all.length ? String(at) : null });
    }
    if (id === null) {
      const ix = await index(env, k), t = now(), dev = await device(env, k, url, ix, t, () => env.USER_DATA.put(k.index, JSON.stringify(ix))), by = dev ? dev.by : (await read(env, k.seen, {})).by || {}, from = Math.max(0, parseInt(url.searchParams.get("videos"), 10) || 0);
      return say(200, { ...ix, better: ix.better && !(dev && dev.me.kind === "laptop" && older(url.searchParams.get("v"), 485)), queue: queued(ix, !!(dev && dev.me.en)), videos: ix.videos.slice(from, from + ROWS), total: ix.videos.length, seen: lastSeen(by), work: await read(env, k.work, null), ...(dev ? { todo: todoOf(ix, t) } : {}), next: await nextOf(env, k, ix, t, dev && dev.me, by).catch(() => null) });
    }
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
    return say(200, { ok: true, queue: queued(ix) });
  }
  if (b.at) {                                                                                  // a key of its own: it is written while other pages write the list
    const a = b.at, num = (x) => (Number.isFinite(x) && x >= 0 ? Math.round(x) : 0);
    if (!ID.test(String(a.id)) || !["fetching", "listening", "waiting"].includes(a.stage)) return say(400, { error: "that is no state" });
    const w = { id: a.id, stage: a.stage, why: ["memory", "assistant", "battery", "here", "disk", "download", "net", "turn"].includes(a.why) ? a.why : "", heard: num(a.heard), length: num(a.length), got: num(a.got), size: num(a.size), pc: str(a.pc, 12), at: now() };
    await env.USER_DATA.put(k.work, JSON.stringify(w));
    return say(200, { ok: true });
  }
  if (typeof b.awake === "boolean") { ix.awake = b.awake; await keep(); return say(200, { ok: true, awake: ix.awake }); }
  if (typeof b.better === "boolean") { ix.better = b.better; await keep(); return say(200, { ok: true, better: ix.better }); }
  if (b.check) {
    const c = b.check, id = String(c.id), doc = ID.test(id) ? await read(env, k.one(id), null) : null, was = ix.videos.find((v) => v.id === id);
    if (!doc || !was) return say(404, { error: "not written out yet" });
    if (doc.video.check && doc.video.check.level === 2 && !c.second) return say(200, { ok: true, check: doc.video.check });   // a full check is not undone by a small one
    const doubts = doubtsOf(doc.lines, c.doubts), check = checkOf(c, doubts, now(), doc.video.check);
    const lines0 = JSON.stringify(notesFrom(doc).map((n) => n.doubt || []));
    doc.video.check = check; doc.doubts = doubts; if (JSON.stringify(notesFrom(doc).map((n) => n.doubt || [])) !== lines0) was.noted = doc.video.noted = check.at;
    was.check = { at: check.at, level: check.level, tries: check.tries, doubts: check.doubts, agree: check.agree, share: check.share, ...(/in an advert/.test(check.why) ? { ad: true } : {}) };
    await env.USER_DATA.put(k.one(id), JSON.stringify(doc));
    await shelve(env, k, (all) => all.map((x) => {
      if (x.video !== id) return x;
      const y = marked({ ...x, words_from: sourceSays(doc.video) }, doubts, check);
      // the notes' reader looks at a note again only when it is newer, so one whose marks changed gets a new time
      return JSON.stringify(y.doubt) === JSON.stringify(x.doubt || []) ? y : { ...y, created: check.at + ((x.about && x.about.part) || 1) - 1 };
    }));
    await keep(); await env.USER_DATA.delete(k.work);
    return say(200, { ok: true, check, doubts });
  }
  if ("redo" in b) {                                                                          // is a saved video in English and free of the spoken times? what is wrong is mended here, or written out again by one of his devices
    const id = String(b.redo), doc = ID.test(id) ? await read(env, k.one(id), null) : null; if (!doc) return say(404, { error: "not written out yet" });
    if (!english(doc.lines.map((l) => l[1]).join(" "))) { await drop(env, k, id, false); await foreign(env, k, await index(env, k), doc.video, now()); return say(200, { ok: true, state: "again" }); }
    const said = await namesOf(env, k, id); if (said.join() !== (doc.video.lists || []).join()) { doc.video.lists = said; await env.USER_DATA.put(k.one(id), JSON.stringify(doc)); await shelve(env, k, (all) => all.map((n) => (n.video === id ? { ...n, about: { ...n.about, lists: said } } : n))); }
    const m = doc.video.how === "listened" ? null : mended(doc.lines, doc.video.seconds); if (!m) return say(200, { ok: true, state: "clean" });
    const t = now(), { check, ...v } = doc.video, had = new Map((await read(env, k.shelf, [])).filter((n) => n.video === id).map((n) => [n.id, n]));
    Object.assign(v, { words: m.lines.reduce((n, l) => n + l[1].split(" ").length, 0), noted: t }); v.parts = notesOf(v, m.lines, t).length;
    const mine = Object.fromEntries(Object.entries(doc.mine || {}).map(([p, x]) => [p, { pinned: x.pinned }])), next = { video: v, lines: m.lines, ...(doc.mine ? { mine } : {}) };
    await env.USER_DATA.put(k.one(id), JSON.stringify(next)); await shelve(env, k, (all) => [...notesFrom(next).map((n) => ({ ...n, pinned: n.pinned || !!(had.get(n.id) || {}).pinned })), ...all.filter((x) => x.video !== id)]);
    ix.videos = ix.videos.map((x) => (x.id === id ? v : x)); await keep(); return say(200, { ok: true, state: "mended", labels: m.n });
  }
  const pl = await playlists(b, env, k, ix, say, now(), ask); if (pl) return pl;
  const s = b.save;
  if (!s || typeof s !== "object" || !ID.test(String(s.id))) return say(400, { error: "send one thing to do" });
  const had = await read(env, k.one(s.id), null);
  if (had) {                                                                                    // the same link again: the note that is there, back on the list if a line of it was lost
    if (!ix.videos.some((v) => v.id === s.id)) ix.videos = [rowOf(had.video), ...ix.videos]; else if (!ix.queue.some((q) => q.id === s.id)) return say(200, { ...had, already: true });
    ix.queue = ix.queue.filter((q) => q.id !== s.id); await keep(); return say(200, { ...had, already: true });
  }
  const ls = lines(s.how === "listened" || !Array.isArray(s.segs) ? s.segs : s.segs.map((x) => (Array.isArray(x) ? [x[0], x[1], unsaid(+x[0] || 0, x[2])] : x)));
  const words = ls.reduce((n, l) => n + l[1].split(" ").length, 0);
  if (words < 5) return say(422, { error: "there are no words in this video" });
  if (!english(ls.map((l) => l[1]).join(" "))) { await foreign(env, k, ix, s, now()); return say(200, { ok: true, held: "foreign" }); }
  const v = { id: s.id, title: str(s.title, 300) || s.id, channel: str(s.channel, 200), published: /^\d{4}-\d{2}-\d{2}$/.test(s.published) ? s.published : "", seconds: Math.max(0, Math.round(+s.seconds || 0)),
    lang: str(s.lang, 12), auto: !!s.auto, how: ["captions", "transcript list", "listened"].includes(s.how) ? s.how : "captions", saved: now(), words, ...(/^[a-z]{2,3}(-[A-Za-z0-9]{2,8})*$/.test(s.translated || "") && !/^en/.test(s.translated) ? { translated: s.translated, by: ["channel", "youtube", "dub"].includes(s.by) ? s.by : "youtube" } : {}), ...(ix.queue.some((q) => q.id === s.id) ? {} : s.from === "playlist" ? { from: "playlist" } : {}) };
  const said = await namesOf(env, k, v.id).catch(() => []); if (said.length) v.lists = said;
  const notes = notesOf(v, ls, v.saved).map((n) => marked(n, [], null));
  v.parts = notes.length;
  const doc = { video: v, lines: ls };
  await env.USER_DATA.put(k.one(v.id), JSON.stringify(doc));
  await shelve(env, k, (n) => [...notes, ...n.filter((x) => x.video !== v.id)]);
  ix.videos = [v, ...ix.videos.filter((x) => x.id !== v.id)]; ix.queue = ix.queue.filter((q) => q.id !== v.id);
  if (s.from === "playlist") ix.pace = faster(ix.pace, now());
  await keep();
  return say(200, doc);
}
