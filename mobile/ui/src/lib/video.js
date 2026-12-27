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
