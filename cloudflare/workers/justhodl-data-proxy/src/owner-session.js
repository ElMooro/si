// A sign-in for the owner's own computer (Khalid, 2026-12-25: "The desktop app shouldnt have no sign in"). Asked for by the
// justhodl-door Worker alone, after it has checked that this computer was allowed by the owner (justhodl-door/src/link.js). The
// sign-in service makes a one-time link for the owner's account and it is used here at once: nothing is mailed, and the pages
// get the same kind of session a sign-in by hand gives them. Any account but the owner's is refused.
export async function ownerSession(request, env, { same, key, ownerBinding, fetcher = fetch }) {
  const say = (status, doc) => new Response(JSON.stringify(doc), { status, headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' } });
  if (!key || !same(request.headers.get('X-JH-Door') || '', key)) return say(404, { error: 'not found' });
  if (request.method !== 'POST') return say(405, { error: 'post only' });
  if (!env.SUPABASE_URL || !env.SUPABASE_SERVICE_KEY) return say(503, { error: 'not ready' });
  let uid = '';
  try { uid = String((await request.json()).uid || ''); } catch (_) { return say(400, { error: 'who' }); }
  const b = await ownerBinding(env);
  if (uid === 'code') uid = b.uids[0] || '';                                // came in by the code sent to the owner's own mail
  const headers = { apikey: env.SUPABASE_SERVICE_KEY, Authorization: 'Bearer ' + env.SUPABASE_SERVICE_KEY, 'Content-Type': 'application/json' };
  const ask = (path, body) => fetcher(env.SUPABASE_URL + '/auth/v1/' + path, { method: body ? 'POST' : 'GET', headers, body: body ? JSON.stringify(body) : undefined, signal: AbortSignal.timeout(10000) });
  try {
    let email = b.emails[0] || '';
    if (uid) {
      if (!/^[0-9a-f-]{36}$/.test(uid)) return say(403, { error: 'not the owner' });
      const r = await ask('admin/users/' + uid);
      if (!r.ok) return say(r.status === 404 ? 403 : 503, { error: 'not found' });
      email = String((await r.json()).email || '').toLowerCase();
      if (!b.uids.includes(uid) && !b.emails.includes(email)) return say(403, { error: 'not the owner' });
    }
    if (!email) return say(503, { error: 'not ready' });
    const made = await ask('admin/generate_link', { type: 'magiclink', email }), l = made.ok ? await made.json() : null;
    const hash = l && (l.hashed_token || (l.properties && l.properties.hashed_token));
    if (!hash) return say(503, { error: 'the sign-in service did not answer' });
    const used = await ask('verify', { type: 'magiclink', token_hash: hash }), s = used.ok ? await used.json() : null;
    if (!s || !s.access_token || !s.refresh_token || !s.user || (uid && s.user.id !== uid)) return say(503, { error: 'the sign-in service did not answer' });
    return say(200, { access_token: s.access_token, refresh_token: s.refresh_token, token_type: s.token_type || 'bearer', expires_in: s.expires_in, expires_at: s.expires_at || Math.floor(Date.now() / 1000) + (s.expires_in || 3600), user: s.user });
  } catch (_) { return say(503, { error: 'the sign-in service did not answer' }); }
}
