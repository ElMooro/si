// The chart feed's way to its engine (justhodl-community). Every ask is signed; the engine decides who may read or write.
import { native } from './native.js';
import { token, me, owns, setRole } from './auth.js';
import { carry } from './trace.js';
import { signal, set, get } from './store.js';
import { docOrNull } from './net.js';

export const member = signal(null);        // { id, name, owner, muted } once the feed knows this phone
export const feedVersion = signal(0);      // raised when a post changed somewhere else in the app
let url = __COMMUNITY__ || get('floorUrl', ''), sess = null;

async function where() {
  if (window.__floor) return window.__floor;
  if (!url) { const l = await docOrNull('data/desktop/phone/latest.json', { ttl: 600000 }); url = (l && l.community) || ''; if (url) set('floorUrl', url); }
  if (!url) { const e = new Error('The feed is not reachable yet.'); e.code = 'off'; throw e; }
  return url;
}
async function raw(op, args, s) {
  const r = await native('post', { url: await where(), method: 'POST', headers: { 'Content-Type': 'application/json', ...(s ? { Authorization: 'Bearer ' + s } : {}) }, body: JSON.stringify({ op, ...args }) });
  let j = null; try { j = JSON.parse(r.body); } catch (e) { /* no answer worth reading */ }
  if (r.status === 200 && j) return j;
  const e = new Error((j && j.say) || (r.status === 0 ? 'No connection.' : 'The feed did not answer. Try again.'));
  e.status = r.status; e.code = j && j.error; throw e;
}
export const RULES = '2026-12';
export async function join({ invite, agree } = {}) {
  const t = await token();
  if (!t) { const e = new Error('Sign in to use the feed.'); e.code = 'signin'; throw e; }
  let h;
  try { h = await raw('hello', { token: t, ...(invite ? { invite } : {}), ...(agree ? { agree } : {}) }); } catch (e) { if (['closed', 'code', 'rules', 'confirm', 'out'].includes(e.code)) setRole('guest'); throw e; }
  setRole(h.me.owner ? 'owner' : 'guest');
  sess = h.session; await native('keySet', { name: 'floor', value: sess });
  member.set(h.me);
  return h.me;
}
let joining = null;
async function session() {
  if (sess) return sess;
  sess = await native('keyGet', { name: 'floor' });
  if (sess) return sess;
  joining = joining || join().finally(() => { joining = null; });
  await joining;
  return sess;
}
export async function api(op, args = {}) {
  try { return await raw(op, args, await session()); } catch (e) {
    if (e.status !== 401) throw e;
    sess = null; await native('keySet', { name: 'floor', value: '' });          // the session ran out: sign in again quietly, once
    return raw(op, args, await session());
  }
}
export async function whoami() { if (!me.value) { member.set(null); return null; } const r = await api('me'); member.set(r.me); return r.me; }
carry(async (rows) => { if (!me.value || !owns()) return; await api('trace', { app: `screens ${__UI_VERSION__}, ${innerWidth}x${innerHeight}`, rows }); });
export function forget() { sess = null; member.set(null); }
export const changed = () => feedVersion.set((n) => n + 1);

// Everything of this person on the feed is deleted, then the sign-in on this phone. The sign-in itself goes the same night.
export async function erase() { const t = await token(); let r; do r = await api('erase', { token: t }); while (r.more); forget(); }

// Pictures are asked for once and kept while the app is open.
const pics = new Map();
export function picture(id) { if (!pics.has(id)) { pics.set(id, api('pic', { id }).then((r) => 'data:' + r.type + ';base64,' + r.data).catch((e) => { pics.delete(id); throw e; })); if (pics.size > 40) pics.delete(pics.keys().next().value); } return pics.get(id); }
