// A YouTube link's video, and the list his computer writes out from (justhodl-data-proxy src/brain-videos.js). Khalid, 2026-12-27.
export const ID = /^[A-Za-z0-9_-]{11}$/;
export function idOf(text) {
  const m = String(text || '').match(/(?:https?:\/\/)?(?:[a-z]+\.)?(?:youtube(?:-nocookie)?\.com|youtu\.be)\/\S*/i); if (!m) return '';
  let u; try { u = new URL(/^https?:/i.test(m[0]) ? m[0] : 'https://' + m[0]); } catch (e) { return ''; }
  const p = u.pathname.split('/').filter(Boolean), id = u.hostname.toLowerCase() === 'youtu.be' ? p[0] : /^(?:shorts|live|embed|v)$/.test(p[0]) ? p[1] : p[0] === 'watch' ? u.searchParams.get('v') : '';
  return ID.test(id || '') ? id : '';
}
export const link = (id) => 'https://www.youtube.com/watch?v=' + id;
export const clock = (s) => { s = Math.max(0, Math.round(s || 0)); const h = Math.floor(s / 3600), m = Math.floor(s % 3600 / 60), t = (n) => String(n).padStart(2, '0'); return h ? `${h}:${t(m)}:${t(s % 60)}` : `${m}:${t(s % 60)}`; };
export const day = (d) => (/^\d{4}-\d{2}-\d{2}$/.test(d || '') ? new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', month: 'short', day: 'numeric', year: 'numeric' }) : '');
export const about = (v) => [v.channel, day(v.published), v.seconds ? clock(v.seconds) : ''].filter(Boolean).join(', ');
export const whole = (doc) => [doc.video.title, [doc.video.channel, day(doc.video.published)].filter(Boolean).join(', '), link(doc.video.id), '', doc.lines.map((l) => l[1]).join('\n')].join('\n');
// Is it written down right? The same words as on the Brain page (jh-brain-video.js): what a second listener on his computer found.
export function checked(v) {
  const c = v.check; if (!c) return 'Not checked yet. JustHodl on your computer checks it by itself.';
  const all = c.share == null ? '' : c.share >= 0.97 ? 'The text covers the whole video. ' : `The text covers ${Math.round(c.share * 100)}% of the video. `;
  if (c.level === 2 && c.agree < 0.5) return `Careful: a second listener heard only ${Math.round(c.agree * 100)}% of the words the same, so these captions may not be what is said.`;
  if (c.level === 2) return `${all}A second listener heard ${Math.round(c.agree * 1000) / 10}% of the words the same${c.doubts ? ` and something else in ${c.doubts} ${c.doubts === 1 ? 'place' : 'places'}, marked below. Your AI leaves those sentences out.` : ', and every number, name and ticker.'}`;
  return all + (c.doubts ? `${c.doubts} ${c.doubts === 1 ? 'term looks' : 'terms look'} misspelled, marked below. ` : '') + 'The numbers are not compared with the sound yet.';
}
// a line cut into plain and doubtful pieces: [{t, d}]
export function pieces(line, ds) {
  const out = []; let at = 0;
  for (const d of [...(ds || [])].sort((a, b) => a.from - b.from)) { if (d.from < at || line.slice(d.from, d.to) !== d.said) continue; if (d.from > at) out.push({ t: line.slice(at, d.from) }); out.push({ t: d.said, d }); at = d.to; }
  if (at < line.length) out.push({ t: line.slice(at) });
  return out;
}
// what his computer is doing about the checks right now, from the state it last sent, or '' when that is old
export function doing(w, videos, now) {
  if (!w || now - w.at > 25 * 60000) return '';
  const v = (videos || []).find((x) => x.id === w.id), t = v ? '“' + v.title + '”' : 'your video';
  if (w.stage === 'fetching') return `Your computer is downloading the better speech model: ${Math.round(w.got / 1e6)} of ${Math.round(w.size / 1e6)} MB. Then it checks ${t}.`;
  if (w.stage === 'listening') return `Your computer is comparing ${t} with its sound${w.length ? ': ' + clock(w.heard) + ' of ' + clock(w.length) : ''}.`;
  return `${t} waits to be compared with its sound: ` + ({ memory: 'your computer has too little free memory right now. Closing a few programs helps.', assistant: 'your assistant is answering first.', battery: 'the battery is low.', disk: 'the disk is nearly full. It needs 3 GB of room.', download: 'the download stopped. It tries again by itself.', net: 'the video did not load. It tries again by itself.', turn: 'another video goes first.' }[w.why] || 'it goes on by itself.');
}
// ---------- playlists (Khalid, 2026-12-28), the same words as on the Brain page (jh-brain-lists.js) ----------
export const LIST = /^(?:PL|UU|FL|OL)[A-Za-z0-9_-]{10,60}$/;
// a playlist's own address; a video opened out of a playlist is that video
export function listIdOf(text) {
  const m = String(text || '').match(/(?:https?:\/\/)?(?:[a-z]+\.)?youtube\.com\/playlist\?\S*/i); if (!m) return '';
  try { const id = new URL(/^https?:/i.test(m[0]) ? m[0] : 'https://' + m[0]).searchParams.get('list') || ''; return LIST.test(id) ? id : ''; } catch (e) { return ''; }
}
export function listLine(l) {
  const n = l.kept || l.n || 0, a = [n || l.kept === 0 ? n.toLocaleString('en-US') + (n === 1 ? ' video' : ' videos') : 'Not read yet'];
  if (l.privacy && l.privacy !== 'public') a.push(l.privacy);
  if (l.done) a.push(l.done.toLocaleString('en-US') + ' in your brain');
  if (l.on && l.left) a.push(l.left.toLocaleString('en-US') + ' to go');
  if (l.on && l.kept && !l.left) a.push('all done');
  if (l.failed) a.push(l.failed.toLocaleString('en-US') + ' can’t be read');
  return a.join(' · ') + (l.why && !l.kept ? '. ' + l.why : '');
}
// how long the ticked ones take: the app writes out about 25 videos an hour, with a rest between them
export function toGo(d, now) {
  const seen = d.lists.filter((l) => l.on).reduce((n, l) => n + (l.left || 0), 0); if (!seen) return '';
  if (d.pause > now) return `YouTube asked for a break. Your computer goes on by itself in ${Math.max(1, Math.round((d.pause - now) / 3600000))} h.`;
  const h = Math.ceil(seen / 25); return `${seen.toLocaleString('en-US')} ${seen === 1 ? 'video' : 'videos'} to go, about ${h === 1 ? 'an hour' : h + ' hours'} while JustHodl is open on your computer.`;
}
export const SAYS = { done: 'In your brain', waiting: 'Waiting', later: 'Tried, again later', listen: 'No captions: listened to at the end', failed: 'Can’t be read', gone: 'Private or deleted on YouTube' };
// Google's own page is a dead end when his address is not on the list of testers: nothing comes back to the app, so it says this after a press
export const BLOCKED = 'Did Google say access is blocked? Your own Google project only lets in the Gmail addresses on its list of test users. Add yours there once, then press Connect YouTube again.';
export const TESTERS = 'https://console.cloud.google.com/auth/audience?project=grok-458714';
