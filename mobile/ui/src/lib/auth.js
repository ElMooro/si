// Signing in. The same account as justhodl.ai (Supabase): Google through the phone's own browser tab, a password, or a link by
// e-mail. The phone keeps the renewal key in its locked key store. After a sign-in the owner's phone also gets the site's own
// sign-in cookie (justhodl-door), so his pages open when the site is locked; everybody gets a feed session (justhodl-community).
import { native, on } from './native.js';
import { get, set, signal } from './store.js';
import { mender } from './mend.js';

const SUPA = 'https://bdmjenqcyvzouusfcgow.supabase.co', KEY = 'sb_publishable_W6V6OaQ9aXvpVVV9k4Lrpg_pCPuBLvB';   // public by design (auth-config.js)
const BACK = 'https://justhodl.ai/app-return.html';
// He keeps JustHodl for himself for now (Khalid, 2026-12-24: "I will just keep it for personal use for now"): the app offers no
// new accounts and shows no switch for joining. The day he opens the feed this becomes true; the tests of the other people's
// side switch it on for themselves.
export const JOIN = !!window.__join;
export const me = signal(get('me', null));               // { email, role }: 'owner' has the whole system, 'guest' only the feed
export const owns = () => !!me.value && me.value.role === 'owner';
export function setRole(role) { const m = me.value; if (m && m.role !== role) { const n = { ...m, role }; set('me', n); me.set(n); } }
let access = null;                                        // { token, until }

const b64 = (u) => btoa(String.fromCharCode(...u)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
async function post(url, body, headers = {}) {
  const r = await native('post', { url, method: 'POST', headers: { 'Content-Type': 'application/json', ...headers }, body: JSON.stringify(body) });
  let j = null; try { j = JSON.parse(r.body || 'null'); } catch (e) { /* not JSON */ }
  return { status: r.status, body: j };
}
const auth = (path, body, bearer) => post(SUPA + '/auth/v1/' + path, body, { apikey: KEY, ...(bearer ? { Authorization: 'Bearer ' + bearer } : {}) });

async function took(t) {
  if (!t || !t.access_token) throw new Error('The sign-in did not come back. Try again.');
  access = { token: t.access_token, until: Date.now() + (t.expires_in || 3600) * 1000 - 60000 };
  await native('keySet', { name: 'renew', value: t.refresh_token });
  const role = await post('https://justhodl.ai/_door/session', { access_token: t.access_token }).then((r) => (r.status === 200 ? 'owner' : r.status === 403 ? 'guest' : '?'), () => '?');
  const m = { email: (t.user && t.user.email) || '', role };
  set('me', m); me.set(m);
  return m;
}
export async function token() {
  if (access && access.until > Date.now()) return access.token;
  const r = await native('keyGet', { name: 'renew' });
  if (!r) return '';
  const a = await auth('token?grant_type=refresh_token', { refresh_token: r });
  if (a.status === 400 || a.status === 401 || a.status === 403) { if (!window.__behind) await out(); return ''; }     // the page nobody sees signs nobody out: the app may just have renewed the key itself
  if (a.status !== 200) throw new Error('The sign-in service did not answer.');
  access = { token: a.body.access_token, until: Date.now() + (a.body.expires_in || 3600) * 1000 - 60000 };
  await native('keySet', { name: 'renew', value: a.body.refresh_token });
  return access.token;
}
// Used by the reads (net.js) when the site answers that it does not know this phone.
export const mend = mender({ owns, token, session: (t) => post('https://justhodl.ai/_door/session', { access_token: t }) });
export async function withPassword(email, password) {
  const a = await auth('token?grant_type=password', { email, password });
  if (a.status === 200) return took(a.body);
  throw new Error(a.status === 400 ? 'That e-mail and password do not match.' : 'The sign-in service did not answer. Try again in a moment.');
}
async function secret() {
  const v = b64(crypto.getRandomValues(new Uint8Array(48)));
  await native('keySet', { name: 'verifier', value: v });
  return b64(new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(v))));
}
export async function withGoogle() {
  const c = await secret();
  await native('tab', { url: `${SUPA}/auth/v1/authorize?provider=google&redirect_to=${encodeURIComponent(BACK)}&code_challenge=${c}&code_challenge_method=s256` });
}
// His YouTube playlists (Khalid, 2026-12-28): the same way through Google, with a yes to look at YouTube for one hour and change nothing.
// What comes back is only that key (lib/playlists.js uses it once); his sign-in in this app stays as it is.
export const tube = signal(null);         // { busy } | { err } | { key }
export async function withYouTube() {
  const v = b64(crypto.getRandomValues(new Uint8Array(48)));
  await native('keySet', { name: 'ytverifier', value: v });
  const c = b64(new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(v))));
  await native('tab', { url: `${SUPA}/auth/v1/authorize?provider=google&scopes=${encodeURIComponent('https://www.googleapis.com/auth/youtube.readonly')}&redirect_to=${encodeURIComponent(BACK + '?for=youtube')}&code_challenge=${c}&code_challenge_method=s256` });
}
async function tubeCame(code) {
  if (!code) { tube.set({ err: 'Google was not allowed to show YouTube, so nothing was connected.' }); return; }
  tube.set({ busy: true });
  try {
    const v = await native('keyGet', { name: 'ytverifier' });
    const a = await auth('token?grant_type=pkce', { auth_code: code, code_verifier: v });
    await native('keySet', { name: 'ytverifier', value: '' });
    if (a.status !== 200 || !a.body || !a.body.provider_token) throw new Error('That did not come through. Press Connect YouTube again.');
    auth('logout?scope=local', {}, a.body.access_token).catch(() => {});
    tube.set({ key: a.body.provider_token });
  } catch (e) { tube.set({ err: e.message }); }
}
export async function withLink(email) {
  const c = await secret();
  const a = await auth('otp?redirect_to=' + encodeURIComponent(BACK), { email, create_user: false, code_challenge: c, code_challenge_method: 's256' });
  if (a.status === 429) throw new Error('Too many links were asked for. Wait a minute.');
  if (a.status !== 200) throw new Error('No link was sent. Check the address.');
}
// A new account: e-mail and password, confirmed by the link in the mail (which opens the app again).
export async function signUp(email, password) {
  const c = await secret();
  const a = await auth('signup?redirect_to=' + encodeURIComponent(BACK), { email, password, code_challenge: c, code_challenge_method: 's256' });
  if (a.status === 200 && a.body && a.body.access_token) { await took(a.body); return true; }
  if (a.status === 200) return false;
  const w = String((a.body && (a.body.msg || a.body.message || a.body.error_code)) || '');
  throw new Error(a.status === 429 ? 'Too many mails were sent just now. Try again in an hour, or use Google.' : /password/i.test(w) ? 'Use a longer password, with letters and numbers.' : /already|exists/i.test(w) ? 'There is an account with this e-mail. Sign in instead.' : /disabled|not allowed/i.test(w) ? 'New accounts are closed right now.' : 'The account was not made. Check the address and try again.');
}
// The owner's second way in, when the sign-in service itself is down: a code to his own mail, sent by the site.
let codeId = '';
export async function askCode() { const r = await post('https://justhodl.ai/_door/code/send', {}); if (r.status !== 200) throw new Error(r.status === 429 ? 'Too many codes were asked for. Wait an hour.' : 'No code was sent. Try again in a moment.'); codeId = r.body.id; }
export async function giveCode(code) { const r = await post('https://justhodl.ai/_door/code/check', { id: codeId, code: code.toUpperCase().replace(/[^A-Z0-9]/g, '') }); if (r.status !== 200) throw new Error('That code is wrong or too old.'); const m = { email: '', role: 'owner' }; set('me', m); me.set(m); }
export const arrived = signal(null);      // what the browser tab brought back: { busy } | { err } | { ok }
on('link', async (url) => {
  let u; try { u = new URL(url); } catch (e) { return; }
  const code = u.searchParams.get('code'), bad = u.searchParams.get('error_description') || u.searchParams.get('error');
  if (!code && !bad) return;
  if (u.searchParams.get('for') === 'youtube') { tubeCame(bad ? '' : code); return; }
  if (bad) { arrived.set({ err: 'The sign-in was not finished.' }); return; }
  arrived.set({ busy: true });
  try {
    const v = await native('keyGet', { name: 'verifier' });
    const a = await auth('token?grant_type=pkce', { auth_code: code, code_verifier: v });
    await native('keySet', { name: 'verifier', value: '' });
    if (a.status !== 200) throw new Error('This sign-in link is used or too old. Ask for a new one.');
    await took(a.body);
    arrived.set({ ok: true });
  } catch (e) { arrived.set({ err: e.message }); }
});
export async function out() {
  const t = access && access.token;
  access = null;
  if (t) auth('logout?scope=local', {}, t).catch(() => {});
  for (const n of ['renew', 'verifier', 'floor']) await native('keySet', { name: n, value: '' });
  await post('https://justhodl.ai/_door/out', {}).catch(() => {});
  set('me', undefined); me.set(null);
}
