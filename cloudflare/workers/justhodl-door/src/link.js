// His computer, known without a sign-in (Khalid, 2026-12-25: "Removevthe signin on sharadar from within my app. The desktop
// app shouldnt have no sign in bcs you are just complicating stuff").
//
// Every installed app keeps a random key of its own. The installer is a public download, so a key alone proves nothing: a
// key counts once somebody who is already in as the owner (his phone app) has allowed that one computer. One tap, once:
//   the app      POST /_door/link/open     its key and the computer's name. Allowed: the owner's cookie comes back, and with
//                                          {session:true} a sign-in for the pages. Not allowed: a number to show.
//   the phone    POST /_door/link/waiting  the computers that ask, near this phone
//                POST /_door/link/answer   {id} (same network) or {number} (typed): allow; {id, no:true}: refuse
//                POST /_door/link/connected {id}: has that computer collected it yet
// Only a mark (SHA-256) of a key is ever stored. Raising door:epoch ("sign out everywhere") forgets every allowed computer.
import { appOf, appMark, doorKeys, mint, sign } from './door-pass.js';

const ASK_S = 3600, REFUSED_S = 86400, MOST_AN_HOUR = 20;
// A computer is never allowed for longer than the one who allowed it is in: the build's test is in for 25 minutes, and so is its computer.
const short = (who) => (who.exp && who.exp * 1000 - Date.now() < 86400000 ? { until: who.exp } : {});
const keep = (dev) => (dev.until ? { expirationTtl: Math.max(60, dev.until - Math.floor(Date.now() / 1000)) } : undefined);
const text = (v, n) => String(v == null ? '' : v).replace(/[^\p{L}\p{N} ._'()-]/gu, '').trim().slice(0, n);

// The network a request comes from (one home, one address; in IPv6 its first half) and the rough place, both as a keyed mark.
export async function placeOf(request, env) {
  const ip = request.headers.get('CF-Connecting-IP') || '', cf = request.cf || {}, key = (await doorKeys(env)).key;
  const net = ip.includes(':') ? ip.toLowerCase().split('::')[0].split(':').slice(0, 4).join(':') : ip;
  return {
    net: ip ? (await sign('net:' + net, key)).slice(0, 22) : '',
    near: (await sign('near:' + [cf.country, cf.region, cf.asn].join('|'), key)).slice(0, 22),
  };
}
const parsed = (t) => { try { const j = JSON.parse(t || 'null'); return j && typeof j === 'object' ? j : null; } catch (_) { return null; } };
const read = async (env, k) => parsed(await env.USER_DATA.get(k));
// KV may keep an old "not allowed" near him for a minute after his tap (2026-12-25: he tapped Allow and his computer still showed
// nothing). The answer is therefore also left in this data centre's own cache, where his phone and his computer both arrive.
const near = (id) => new Request('https://door.invalid/device/' + id);
const quick = {
  async get(id) { try { const r = await globalThis.caches.default.match(near(id)); return r ? parsed(await r.text()) : null; } catch (_) { return null; } },
  async put(id, dev) { try { await globalThis.caches.default.put(near(id), new Response(JSON.stringify(dev), { headers: { 'Cache-Control': 'max-age=180' } })); } catch (_) { /* KV has it */ } },
};
async function allow(env, mark, dev) { await Promise.all([env.USER_DATA.put('door:device:' + mark, JSON.stringify(dev), keep(dev)), quick.put(mark.slice(0, 16), { ...dev, mark })]); }

export async function link(request, env, url, { state, who, body, json, setCookie, days }) {
  const epoch = state.epoch || 0, now = Date.now(), kv = env.USER_DATA;
  const what = url.pathname.slice('/_door/link/'.length);

  if (what === 'open') {
    const mark = await appMark(appOf(request)), here = 'door:device:' + mark, name = text(body.name, 40) || 'Windows computer';
    let dev = await read(env, here);
    if (!dev) { const q = await quick.get(mark.slice(0, 16)); if (q && q.mark === mark) { const { mark: _m, ...d } = q; dev = d; } }
    if (dev && ((dev.ep || 0) < epoch || (dev.until && dev.until * 1000 <= now))) dev = null;
    // Already in as the owner on this computer (a code by e-mail, an older sign-in): that counts as allowed.
    if (!dev && who && who.how === 'cookie' && who.uid !== 'proof') { dev = { uid: who.uid, name, at: now, ep: epoch, by: 'cookie', ...short(who) }; await allow(env, mark, dev); }
    if (dev) {
      const out = { linked: true };
      if (body.session === true) {
        const r = await env.DATA_PROXY.fetch(new Request('https://justhodl-data-proxy.raafouis.workers.dev/owner-session', { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-JH-Door': (await doorKeys(env)).key }, body: JSON.stringify({ uid: dev.uid }) })).catch(() => null);
        out.session = r && r.ok ? await r.json().catch(() => null) : null;
        if (out.session && dev.until) out.session.refresh_token = '';        // allowed for minutes: nothing to renew it with
      }
      if (!dev.got) await allow(env, mark, { ...dev, got: now });              // the computer has heard: the phone can say so
      const secs = dev.until ? dev.until - Math.floor(now / 1000) : days * 86400;
      return json(out, 200, { 'Set-Cookie': setCookie(await mint(env, { uid: dev.uid, app: appOf(request), days: secs / 86400, epoch }), secs) });
    }
    if (await kv.get('door:refused:' + mark)) return json({ linked: false, refused: true });
    const where = await placeOf(request, env), asked = await read(env, 'door:asked:' + mark);
    if (asked && now - asked.at < ASK_S * 500 && asked.near === where.near) return json({ linked: false, number: asked.number });
    const hour = 'door:asks:' + where.net + ':' + new Date(now).toISOString().slice(0, 13), n = parseInt(await kv.get(hour) || '0', 10) || 0;
    if (n >= MOST_AN_HOUR) return json({ linked: false, error: 'too many computers asked' }, 429);
    await kv.put(hour, String(n + 1), { expirationTtl: 7200 });
    const number = (asked && asked.number) || String(100000 + crypto.getRandomValues(new Uint32Array(1))[0] % 900000);
    const ask = { id: mark.slice(0, 16), mark, number, name, at: now, ...where }, ttl = { expirationTtl: ASK_S };
    await Promise.all([kv.put('door:asked:' + mark, JSON.stringify(ask), ttl), kv.put('door:ask:' + where.near + ':' + ask.id, JSON.stringify(ask), ttl), kv.put('door:asknum:' + number, JSON.stringify(ask), ttl)]);
    return json({ linked: false, number });
  }

  if (!who || who.how !== 'cookie' || who.uid === 'proof') return json({ error: 'not signed in' }, 401);
  const where = await placeOf(request, env);
  if (what === 'waiting') {
    const l = await kv.list({ prefix: 'door:ask:' + where.near + ':', limit: 40 }), asks = await Promise.all(l.keys.map((k) => read(env, k.name)));
    // A computer on another network is only named: its number has to be typed, so a tap can never allow a stranger's.
    return json({ asks: asks.filter(Boolean).sort((a, b) => (b.net === where.net) - (a.net === where.net) || b.at - a.at).slice(0, 3).map((a) => (a.net && a.net === where.net ? { id: a.id, name: a.name, at: a.at, number: a.number } : { id: a.id, name: a.name, at: a.at })) });
  }
  if (what === 'answer') {
    const number = String(body.number || '').replace(/\D/g, ''), id = String(body.id || '');
    let ask = null;
    if (/^\d{6}$/.test(number)) ask = await read(env, 'door:asknum:' + number);
    else if (/^[A-Za-z0-9_-]{16}$/.test(id)) { ask = await read(env, 'door:ask:' + where.near + ':' + id); if (ask && !body.no && !(ask.net && ask.net === where.net)) return json({ error: 'type the number' }, 409); }
    if (!ask || now - ask.at > ASK_S * 1000) return json({ error: 'no such computer' }, 404);
    if (body.no) await kv.put('door:refused:' + ask.mark, '1', { expirationTtl: REFUSED_S });
    else { const dev = { uid: who.uid, name: ask.name, at: now, ep: epoch, by: 'phone', ...short(who) }; await allow(env, ask.mark, dev); }
    await Promise.all(['door:asked:' + ask.mark, 'door:ask:' + ask.near + ':' + ask.id, 'door:asknum:' + ask.number].map((k) => kv.delete(k)));
    return json({ ok: true, name: ask.name, id: ask.id });
  }
  // Has the computer he just allowed heard about it? Asked by the phone for a minute or two after the tap.
  if (what === 'connected') {
    const id = String(body.id || '');
    if (!/^[A-Za-z0-9_-]{16}$/.test(id)) return json({ error: 'no such computer' }, 404);
    let dev = await quick.get(id);
    if (!dev || !dev.got) { const l = await kv.list({ prefix: 'door:device:' + id, limit: 1 }); if (l.keys[0]) dev = await read(env, l.keys[0].name); }
    return json({ connected: !!(dev && dev.got) });
  }
  return json({ error: 'not found' }, 404);
}

// What the Windows app shows in place of the sign-in page while the lock is on and this computer is not allowed yet.
export const LINK_PAGE = `<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex,nofollow"><meta name="jh-closed" content="1"><title>JustHodl</title>
<style>html,body{margin:0;height:100%;background:#000;color:#f4f5f8;font:16px/1.5 system-ui,sans-serif}main{min-height:100%;display:grid;place-content:center;text-align:center;gap:14px}b{font-size:26px;color:#ffc145}p{margin:0;color:#c9ccd6}</style></head>
<body><main><b>JustHodl</b><p>Allow this computer once in the JustHodl app on your phone.</p><p>It opens here by itself after that.</p></main></body></html>
`;
