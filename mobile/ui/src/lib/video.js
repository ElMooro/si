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
const tongue = (c) => { try { return new Intl.DisplayNames(['en'], { type: 'language' }).of(c) || c; } catch (_) { return c; } };
export const about = (v) => [v.channel, day(v.published), v.seconds ? clock(v.seconds) : '', v.translated ? 'translated from ' + tongue(v.translated) : ''].filter(Boolean).join(', ');
export const whole = (doc) => [doc.video.title, [doc.video.channel, day(doc.video.published)].filter(Boolean).join(', '), link(doc.video.id), '', doc.lines.map((l) => l[1]).join('\n')].join('\n');
// Is it written down right? The same words as on the Brain page (jh-brain-video.js): what a second listener on his computer found.
export function checked(v) {
  if (v.translated && v.how === 'listened') return 'Translated by ear by a small free model: good for the gist, not for exact words. Your AI leaves this video out.';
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
  return `${t} waits to be compared with its sound: ` + ({ memory: 'your computer has too little free memory right now. Closing a few programs helps.', assistant: 'your assistant is answering first.', battery: 'the battery is low.', here: 'the computer is in use. It goes on once nobody has touched it for ten minutes.', disk: 'the disk is nearly full. It needs 3 GB of room.', download: 'the download stopped. It tries again by itself.', net: 'the video did not load. It tries again by itself.', turn: 'another video goes first.' }[w.why] || 'it goes on by itself.');
}
// ---------- playlists (Khalid, 2026-12-28), the same words as on the Brain page (jh-brain-lists.js) ----------
export const LIST = /^(?:PL|UU|FL|OL)[A-Za-z0-9_-]{10,60}$/;
// a playlist's own address, or a channel's (its page, or @name typed alone); a video opened out of a playlist is that video
export function listIdOf(text) {
  const t = String(text || '').trim(); if (/^@[^\s/?#&<>"]{2,60}$/.test(t)) return t;
  const m = t.match(/(?:https?:\/\/)?(?:[a-z]+\.)?youtube\.com\/(?:playlist\?|channel\/|c\/|user\/|@)\S*/i); if (!m) return '';
  try {
    const u = new URL(/^https?:/i.test(m[0]) ? m[0] : 'https://' + m[0]), p = u.pathname.split('/').filter(Boolean).map(decodeURIComponent), l = u.searchParams.get('list') || '';
    if (p[0] === 'playlist') return LIST.test(l) ? l : '';
    if (p[0] === 'channel') return /^UC[A-Za-z0-9_-]{22}$/.test(p[1] || '') ? p[1] : '';
    const id = p[0][0] === '@' ? p[0] : p[1] ? p[0].toLowerCase() + '/' + p[1] : ''; return /^(?:@|c\/|user\/)[^\s/?#&<>"]{1,100}$/.test(id) ? id : '';
  } catch (e) { return ''; }
}
// a video opened out of a playlist: the video is taken, and the playlist it stands in is offered
export function aroundOf(text) { const m = /[?&]list=((?:PL|FL|OL)[A-Za-z0-9_-]{11,60})(?=&|#|\s|$)/.exec(String(text || '')); return m && !listIdOf(text) ? m[1] : ''; }
// the page with all playlists of a channel: each of them can be taken, or all at once
export const shelfOf = (text) => { const m = /youtube\.com\/(@[^\s/?#&<>"]{2,60}|channel\/UC[A-Za-z0-9_-]{22}|(?:c|user)\/[^\s/?#&<>"]{1,60})\/playlists\b/i.exec(String(text || '')); if (!m) return ''; try { return decodeURIComponent(m[1]) + '/playlists'; } catch (e) { return ''; } };
// words that are no address: the name of a channel or a playlist, to be looked up
export const nameOf = (text) => { const t = String(text || '').replace(/\s+/g, ' ').trim(); return t.length < 2 || t.length > 100 || /:\/\/|youtu\.?be|^www\.|\.[a-z]{2,}\//i.test(t) && !/\s/.test(t) ? '' : t; };
export function listLine(l) {
  const n = l.kept || l.n || 0, a = [n || l.kept === 0 ? n.toLocaleString('en-US') + (n === 1 ? ' video' : ' videos') : 'Not read yet'];
  if (l.channel) a.unshift('Channel');
  if (l.privacy && l.privacy !== 'public') a.push(l.privacy);
  if (l.done) a.push(l.done.toLocaleString('en-US') + ' in your brain');
  if (l.on && l.left) a.push(l.left.toLocaleString('en-US') + ' to go');
  if (!l.on && l.left && l.done) a.push('stopped with ' + l.left.toLocaleString('en-US') + ' left');
  if (l.on && l.kept && !l.left) a.push('all done');
  if (l.failed) a.push(l.failed.toLocaleString('en-US') + ' can’t be read');
  return a.join(' · ');
}
// a single link that waits: why, and when it is tried again (0: not again)
export function waits(q, now, next) {
  if (!q.why) return next; if (q.next === undefined || q.kind === 'silent') return q.why; if (!q.next) return q.why + ' It is not tried again by itself.';
  return q.why + (q.next <= now ? ' It is tried again now, as soon as JustHodl is open.' : ` Next try after ${new Date(q.next).toLocaleString('en-US', { timeZone: 'America/Chicago', ...(q.next - now > 16 * 3600000 ? { weekday: 'short' } : {}), hour: 'numeric', minute: '2-digit' })} Central.`);
}
// how long the ticked ones take: as fast as his devices go now (the store says so: every), with a little for what goes wrong; and which of his devices is at it
export function toGo(d, now) {
    const left = d.lists.filter((l) => l.on).reduce((n, l) => n + (l.left || 0), 0), by = d.seen || {};
    if (!left) return '';
    if (d.pause > now) return `YouTube asked for a break. JustHodl goes on by itself in ${Math.max(1, Math.round((d.pause - now) / 3600000))} h.`;
    const h = Math.ceil(left / (d.every > 0 ? 3.3e6 / d.every : 35));
    return `${left.toLocaleString('en-US')} ${left === 1 ? 'video' : 'videos'} to go, about ${h === 1 ? 'an hour' : h < 48 ? h + ' hours' : Math.ceil(h / 24) + ' days'} with JustHodl open on your ${by.phone ? 'computer or phone' : 'computer'}. Untick one to stop it.`;
}
// a link to a list that can never be read, and what to do about it; '' for every other text
export function odd(text) {
    const m = /youtu\.?be\S*?[?&]list=([A-Za-z0-9_-]+)/i.exec(String(text || '')), l = m ? m[1] : '', alone = /\/playlist\?/i.test(String(text || ''));
    if (/youtube\.com\/feed\/(?:playlists|library|you)/i.test(String(text || ''))) return 'This page is private: YouTube shows it only to you. Set the playlists you want to Public or Unlisted, then paste each one’s link, or the Playlists page of your own channel (youtube.com/@yourname/playlists) to take them all at once.'; if (!l) return '';
    if (/^(?:PL|UU|FL|OL)/.test(l) && l.length < 13) return 'This link is cut short. On YouTube press Share, then Copy link, and paste it again.';
    if (!alone) return ''; if (/^(?:WL|LL)$/.test(l)) return 'YouTube shows this list only to you. Put its videos in a playlist of your own, set it to Unlisted, and paste that link.';
    return /^RD/.test(l) ? 'This is a mix YouTube makes up as you watch, not a playlist. Paste the link of a playlist or a channel.' : '';
}
// where one of his lists stands right now, in a sentence, and whether it waits for him -> [words, needs him]
export function stand(l, d, now) {
    const by = d.seen || {}, when = (t) => new Date(t).toLocaleString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) + ' Central', last = [['laptop', by.laptop], ['phone', by.phone]].filter((x) => x[1]).sort((a, b) => b[1].at - a[1].at)[0], up = last && now - last[1].at < 10 * 60000, did = (last && last[1].did) || '';
    if (!l.on) return ['', false];
    const shut = !last ? 'Waits for you: open JustHodl on your computer or phone.' : last[0] === 'phone' && /^\w+ net/.test(did) ? `Waits for you: your phone could not reach YouTube, ${when(last[1].at)}. Open JustHodl there again or on your computer.` : `Waits for you: JustHodl is closed or your ${last[0]} sleeps, last open ${when(last[1].at)}. It goes on by itself as soon as you open it.`;
    if (!l.kept) {
      if (l.why) return l.next ? [`${l.why} It is tried again by itself ${l.next <= now ? 'now' : 'at ' + when(l.next)}.`, false] : [`${l.why} It is not tried again by itself.`, true];
      return l.kept === 0 ? ['', false] : up ? [`Your ${last[0]} reads the list now. Its name and number of videos show here in a moment.`, false] : [shut, true];
    }
    if (l.why && l.tried > l.at) return [`Not checked since ${when(l.at)}: ${l.why} What is saved stays in your brain.`, /^(?:shut|gone)$/.test(l.kind || '')];
    if (!l.left || d.pause > now) return ['', false]; if (!up) return [shut, true]; if (last[0] === 'phone' && /^wifi/.test(did)) return ['Waits for you: your phone saves lists on Wi-Fi only.', true];
    if ((l.reading || []).length) return [`Reading now: ${l.reading.map((t) => '“' + t + '”').join(', ')}.`, false];
    const m = Math.round((now - Math.max((l.last && l.last.at) || 0, l.at || 0)) / 60000); return m > 25 ? [`Nothing was saved for ${m < 120 ? m + ' minutes' : Math.round(m / 60) + ' hours'}. JustHodl looks again every few minutes by itself.`, false] : ['The next video opens in a moment.', false];
}
// the daily look through his lists: when it was, what was new, and what is still to come -> [sentence, needs him]
export function daily(d, now) {
  const y = d && d.daily; if (!y) return ['', false];
  const when = (t) => new Date(t).toLocaleString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) + ' Central', lists = (n) => n + (n === 1 ? ' playlist or channel' : ' playlists and channels'), fresh = (y.news || []).filter((x) => now - x.at < 86400000).length;
  const a = [`JustHodl looks through your ${lists(y.n)} for new videos once a day by itself.`];
  if (y.at) a.push(`Last check: ${when(y.at)}, ${fresh ? fresh + (fresh === 1 ? ' new video' : ' new videos') : 'nothing new'} in 24 hours.`);
  if (y.waiting) a.push(`${y.waiting} still to check today, while JustHodl is open.`); else if (y.next) a.push(`Next check after ${when(y.next)}.`);
  if (y.home !== undefined) a.push('New public playlists of your own channel join by themselves.');
  if (y.shut) a.push(`${y.shut} can’t be checked any more, see below.`);
  return [a.join(' '), y.shut > 0];
}
// what did not work, in a few words: "7 tried, again later: It came in another language."
export function trouble(l) {
    const n = (l.whys || []).map((w) => w[1].toLocaleString('en-US') + '× ' + w[0].replace(/\.$/, '')), out = [];
    if (l.said > l.kept) out.push(`YouTube counts ${l.said.toLocaleString('en-US')} videos and shows ${l.kept.toLocaleString('en-US')}; the others are usually private or deleted`);
    if (n.length) out.push('Did not work: ' + n.join('; ')); if (l.listen) out.push(l.listen.toLocaleString('en-US') + ' without captions, listened to on your computer at the end');
    return out.length ? out.join('. ') + '.' : '';
}
// the newest one that is in, so that he sees it move
export function newest(l, now) { const m = l.last ? Math.round((now - l.last.at) / 60000) : 0; return !l.last ? '' : `Last saved ${m < 2 ? 'just now' : m < 60 ? m + ' minutes ago' : m < 120 ? 'an hour ago' : m < 2880 ? Math.round(m / 60) + ' hours ago' : Math.round(m / 1440) + ' days ago'}: “${l.last.title}”${l.day ? `. ${l.day} in the last 24 hours` : ''}`; }
export const SAYS = { reading: 'Reading now', done: 'In your brain', waiting: 'Waiting', later: 'Tried, again later', listen: 'No captions: listened to at the end', failed: 'Can’t be read', gone: 'Private or deleted on YouTube' };
// Google's own page is a dead end when his address is not on the list of testers: nothing comes back to the app, so it says this after a press
export const BLOCKED = 'Did Google say access is blocked? Your own Google project only lets in the Gmail addresses on its list of test users. Add yours there once, then press Connect YouTube again.';
export const TESTERS = 'https://console.cloud.google.com/auth/audience?project=grok-458714';
