'use strict';
// The site has a sign-in (Khalid, 2026-12-23: "Yes, add a sign-in"). Signing in on any page inside the app gives the
// app's browser session the door's cookie. The app's own reads (Watch, menu index, search, prices, alerts) then go
// through justhodl.ai/_door/ with that cookie, as the pages' own calls do. Without a cookie a read goes where it always
// went, which answers while the door is off. The update feed and the installer stay open: an app must be able to update
// before anybody has signed in.
const COOKIE = '__Secure-jh_door';
const OPEN = /\/data\/desktop\/(?:latest\.yml|JustHodl-Setup[^/]*\.exe(?:\.blockmap)?)(?:[?#]|$)/;

class Door {
  constructor({ ses, site, proxy, bucket, name = COOKIE, onSignIn = () => {}, log = () => {} }) {
    Object.assign(this, { ses, site, name, onSignIn, log, value: '' });
    this.rules = [[proxy, '/_door/p'], [bucket, '/_door/b']];
  }
  async start() {
    await this.read();
    this.ses.cookies.on('changed', (_e, cookie, _cause, removed) => {
      if (cookie.name !== this.name) return;
      const had = !!this.value;
      this.value = removed ? '' : cookie.value;
      if (this.value && !had) { this.log('signed in: the app reads through the door'); this.onSignIn(); }
      // A renewed cookie is announced as removed, then set.
      if (removed) setTimeout(() => this.read().catch(() => {}), 200);
    });
  }
  async read() {
    const got = await this.ses.cookies.get({ url: this.site, name: this.name }).catch(() => []);
    this.value = got.length ? got[0].value : '';
    return this.value;
  }
  get signedIn() { return !!this.value; }
  // -> [address, options] for a read the app makes on its own
  pass(url, opts) {
    const u = String(url);
    if (!this.value || OPEN.test(u)) return [url, opts];
    let to = u.startsWith(this.site + '/') ? u : null;
    for (const [from, path] of this.rules) if (!to && u.startsWith(from + '/')) to = this.site + path + u.slice(from.length);
    if (!to) return [url, opts];
    return [to, { ...(opts || {}), headers: { ...((opts && opts.headers) || {}), Cookie: `${this.name}=${this.value}` }, redirect: 'manual' }];
  }
}
module.exports = { Door, COOKIE, OPEN };
