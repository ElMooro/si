// The names he gives his tickers and lists (Khalid, 2026-12-28: "make sure i can edit the name and once i do.it shoild change it
// even in my watchlist"), kept once for all his devices: the pages, the Windows app and the phone app ask here, each with the
// owner's own cookie (jh-names.js writes the document). Every name has its own date; two devices never undo each other.
//   GET  /_door/names            -> {v:1, m:{"t:NASDAQ:IHI":{n, at}, "l:c:red":{n, at}}}
//   POST /_door/names  {m:{…}}   -> the same, joined with what was there; n "" is the original name again
const MOST = 5000, AHEAD = 86400000;
export function tidyNames(d, now = Date.now()) {
  const m = {}, s = d && d.m && typeof d.m === 'object' && !Array.isArray(d.m) ? d.m : {};
  for (const k of Object.keys(s).slice(0, MOST)) {
    const x = s[k], at = Math.round(+(x && x.at) || 0);
    if (!/^[tl]:[^\u0000-\u001f<>]{1,200}$/.test(k) || !(at > 0) || at > now + AHEAD) continue;
    m[k] = { n: String(x.n == null ? '' : x.n).replace(/[\u0000-\u001f\u007f<>]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 90), at };
  }
  return { v: 1, m };
}
export function joinNames(a, b) {
  const out = tidyNames(a), more = tidyNames(b);
  for (const k of Object.keys(more.m)) if (!out.m[k] || more.m[k].at > out.m[k].at) out.m[k] = more.m[k];
  return out;
}
// The color tags on his chart indicators (/_door/tags, jh-chart-khalid-tags.js, 2026-12-28) are kept the same way in a slot of their own.
export async function names(request, env, { who, uid, json, slot = 'names' }) {
  if (!who || who.how !== 'cookie' || !uid) return json({ error: 'not signed in' }, 401);
  const key = slot + ':' + uid, kept = async () => { try { return JSON.parse(await env.USER_DATA.get(key) || 'null'); } catch (_) { return null; } };
  if (request.method === 'GET') return json(tidyNames(await kept()));
  const text = await request.text();
  if (text.length > 900000) return json({ error: 'too much' }, 413);
  let got = null; try { got = JSON.parse(text); } catch (_) { /* below */ }
  if (!got || typeof got !== 'object' || !got.m) return json({ error: 'no names given' }, 400);
  const was = tidyNames(await kept()), now = joinNames(was, got);
  if (JSON.stringify(now) !== JSON.stringify(was)) await env.USER_DATA.put(key, JSON.stringify(now), who.uid === 'proof' ? { expirationTtl: 3600 } : undefined);
  return json(now);
}
