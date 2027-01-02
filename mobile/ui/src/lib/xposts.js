// What he sent to X from this phone (Khalid, 2027-01-01: "post charts directly on x and chat about them"): the words, the day and the
// chart, so he can come back to a post and answer its replies. Kept on this phone. X gives no address back, so a post is found
// again by X's own search for its first words under his name. Pure parts tested in test/lib.test.mjs.
import { get, set } from './store.js';
export const MENTIONS = 'https://x.com/notifications/mentions';
export const nameOf = (s) => { const m = /^(?:@|(?:https?:\/\/)?(?:www\.|mobile\.)?(?:x|twitter)\.com\/)?([A-Za-z0-9_]{1,15})\/?$/i.exec(String(s || '').trim()); return m ? m[1] : ''; };
export function firstWords(t) {
  const l = String(t || '').split('\n').map((x) => x.trim()).filter(Boolean)[0] || ''; let out = '';
  for (const w of l.replace(/["\u201c\u201d]/g, ' ').split(/\s+/).filter((x) => x && !/^https?:/.test(x))) { if ((out + ' ' + w).length > 60) break; out += (out ? ' ' : '') + w; }
  return out;
}
export const findUrl = (q, who) => { const f = firstWords(q.x); return 'https://x.com/search?q=' + encodeURIComponent(((who ? `from:${who} ` : '') + (f ? `"${f}"` : '')).trim()) + '&f=live'; };
export function keepPost({ x, t, sym }) {
  if (!String(x || '').trim()) return;
  const l = get('xposts', []), now = Date.now();
  if (l[0] && l[0].x === x && now - l[0].at < 600000) set('xposts', [{ ...l[0], at: now }, ...l.slice(1)]);
  else set('xposts', [{ id: String(now), at: now, x: String(x).slice(0, 1000), t: String(t || '').slice(0, 120), sym: sym || '' }, ...l].slice(0, 60));
}
