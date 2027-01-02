'use strict';
// The system opens in this app only, for its owner (Khalid, 2026-12-23: "Yes, add a sign-in"; "nothing should show up on the
// website. You can only see the syetem in the desktop app"). Each installed app makes a random key of its own on its
// first start and says it with every request to justhodl.ai; without it the site answers with an empty page. The pages say it
// by a cookie the app puts in its own browser session. (A webRequest listener did it first: with many tabs open every request
// then passed through this process and the app ran a third slower in the Windows test.) The app's own reads send X-JH-App.
// Once his phone has allowed this computer (link.js) the app's browser session holds the door's cookie, bound to that key. The app's own reads (Watch, menu index, search, prices, alerts) then go
// through justhodl.ai/_door/ with that cookie, as the pages' own calls do. Without a cookie a read goes where it always
// went, which answers while the door is off. The update feed and the installer stay open: an app must be able to update
// before anybody has signed in.
const fs = require('node:fs');
const crypto = require('node:crypto');
const COOKIE = '__Secure-jh_door', APP_COOKIE = '__Secure-jh_app', KIND_COOKIE = '__Secure-jh_kind';
const OPEN = /\/data\/desktop\/(?:latest\.yml|JustHodl-Setup[^/]*\.exe(?:\.blockmap)?)(?:[?#]|$)/;

// The key stays on this computer, locked with Windows' own encryption for this user when that is available. A lost or
// unreadable key only means allowing this computer on the phone again.
function deviceKey(file, safe, log = () => {}) {
  const good = (k) => /^[A-Za-z0-9_-]{43}$/.test(k || '');
  const locked = () => { try { return !!(safe && safe.isEncryptionAvailable()); } catch (e) { return false; } };
  try {
    const raw = fs.readFileSync(file), text = raw.toString('utf8');
    const key = good(text) ? text : safe.decryptString(raw);
    if (good(key)) return key;
  } catch (e) { if (e.code !== 'ENOENT') log(`app key not readable, a new one is made: ${e && e.message}`); }
  const key = crypto.randomBytes(32).toString('base64url');
  try { fs.writeFileSync(file, locked() ? safe.encryptString(key) : key, { mode: 0o600 }); } catch (e) { log(`app key not kept: ${e && e.message}`); }
  return key;
}

class Door {
  constructor({ ses, site, proxy, bucket, app, name = COOKIE, onSignIn = () => {}, log = () => {} }) {
    Object.assign(this, { ses, site, app, name, onSignIn, log, value: '' });
    // The bucket answers under two spellings, with and without its region; the series search uses the short one (the full Windows
    // test of 2026-12-25 with the lock on: every search "could not be read").
    const other = /\.s3\.us-east-1\./.test(bucket || '') ? bucket.replace('.s3.us-east-1.', '.s3.') : null;
    this.rules = [[proxy, '/_door/p'], [bucket, '/_door/b'], ...(other ? [[other, '/_door/b']] : [])];
  }
  async start() {
    await this.say();
    await this.read();
    this.ses.cookies.on('changed', (_e, cookie, cause, removed) => {
      if (cookie.name === APP_COOKIE && removed && cause !== 'overwrite') { setTimeout(() => this.say(), 200); return; }
      if (cookie.name !== this.name) return;
      const had = !!this.value;
      this.value = removed ? '' : cookie.value;
      if (this.value && !had) { this.log('signed in: the app reads through the door'); this.onSignIn(); }
      // A renewed cookie is announced as removed, then set.
      if (removed) setTimeout(() => this.read().catch(() => {}), 200);
    });
  }
  // Lax, so that coming back from Google's sign-in page still says it. Put again on every start, for the longest Chromium keeps one.
  // The second cookie says which app this is: the Windows app is never shown a sign-in page (link.js), the phone has its own.
  say() {
    const kind = this.ses.cookies.set({ url: this.site, name: KIND_COOKIE, value: 'windows', path: '/', secure: true, httpOnly: true, sameSite: 'lax', expirationDate: Date.now() / 1000 + 399 * 86400 });
    if (kind && kind.catch) kind.catch(() => {});
    return this.ses.cookies.set({ url: this.site, name: APP_COOKIE, value: this.app, path: '/', secure: true, httpOnly: true, sameSite: 'lax', expirationDate: Date.now() / 1000 + 399 * 86400 }).catch((e) => this.log(`app key not put: ${e && e.message}`));
  }
  async read() {
    const got = await this.ses.cookies.get({ url: this.site, name: this.name }).catch(() => []);
    this.value = got.length ? got[0].value : '';
    return this.value;
  }
  get signedIn() { return !!this.value; }
  // A question of this app to the door itself (link.js). The answer's cookie belongs in the pages' session; when Chromium's client
  // did not put it there, Node's own client asks again and it is put by hand.
  async post(path, body, { fetch = (u, o) => this.ses.fetch(u, o), node = globalThis.fetch, ms = 20000 } = {}) {
    const go = async (f) => {
      const r = await f(this.site + path, { method: 'POST', credentials: 'include', cache: 'no-store', redirect: 'manual', signal: AbortSignal.timeout(ms), body: JSON.stringify(body || {}),
        headers: { 'Content-Type': 'application/json', 'X-JH-App': this.app, ...(this.value && f === node ? { Cookie: `${this.name}=${this.value}` } : {}) } });
      return { status: r.status, body: await r.json().catch(() => ({})), set: r.headers.getSetCookie ? r.headers.getSetCookie() : [] };
    };
    let a = null;
    try { a = await go(fetch); } catch (e) { this.log(`door ${path} ${e && e.message}`); }
    const gives = !!a && a.status === 200 && (a.body.linked === true || path === '/_door/code/check');
    if (a && (!gives || await this.read())) return a;
    if (!node) return a || { status: 0, body: {} };
    // A code by e-mail works once: its answer is not asked for twice, the next look gives the cookie.
    if (a && path === '/_door/code/check') return a;
    const b = await go(node), mine = b.set.map((s) => s.split(';')[0]).find((s) => s.startsWith(this.name + '='));
    if (mine && b.status === 200) await this.ses.cookies.set({ url: this.site, name: this.name, value: mine.slice(this.name.length + 1), path: '/', secure: true, httpOnly: true, sameSite: 'lax', expirationDate: Date.now() / 1000 + 180 * 86400 });
    return b;
  }
  // -> [address, options] for a read the app makes on its own
  pass(url, opts) {
    const u = String(url);
    if (OPEN.test(u)) return [url, opts];
    let to = u.startsWith(this.site + '/') ? u : null;
    if (!to && !this.value) return [url, opts];
    for (const [from, path] of this.rules) if (!to && u.startsWith(from + '/')) to = this.site + path + u.slice(from.length);
    if (!to) return [url, opts];
    return [to, { ...(opts || {}), headers: { ...((opts && opts.headers) || {}), 'X-JH-App': this.app, ...(this.value ? { Cookie: `${this.name}=${this.value}` } : {}) }, redirect: 'manual' }];
  }
}
module.exports = { Door, deviceKey, COOKIE, APP_COOKIE, KIND_COOKIE, OPEN };
