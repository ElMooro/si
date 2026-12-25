'use strict';
// This computer, known without a sign-in (Khalid, 2026-12-25: "The desktop app shouldnt have no sign in bcs you are just
// complicating stuff"). The app asks the site's door whether its own key (door.js) is allowed. Allowed: the door gives the
// owner's cookie, and a sign-in for the pages, so every page opens as his. Not allowed yet: a small window shows a number and the
// phone app shows the same one with an Allow button; one tap there and this window closes for good. The installer is a public
// download, so a new copy of the app never gets in by itself.
const WAIT_MS = 4000, QUIET_MS = 5 * 60000, AGAIN_MS = 60000, RENEW_MS = 12 * 3600000;

class Link {
  constructor({ post, name, show = () => {}, state = () => {}, linked = () => {}, session = () => {}, log = () => {}, later = setTimeout, cancel = clearTimeout }) {
    Object.assign(this, { post, name, show, tell: state, onLinked: linked, onSession: session, log, later, cancel });
    this.is = { linked: null }; this.tries = 0; this.open = false; this.want = false; this.wanted = 0; this.timer = null; this.busy = null; this.shown = false;
  }
  start() { return this.look(); }
  stop() { this.cancel(this.timer); this.timer = null; this.open = false; }
  look() { if (!this.busy) this.busy = this._look().catch((e) => this.log(`link ${e && e.message}`)).then(() => { this.busy = null; }); return this.busy; }
  async _look() {
    this.cancel(this.timer);
    const want = this.want;
    let r = null;
    try { r = await this.post('/_door/link/open', { name: this.name, session: want }); } catch (e) { this.log(`link ${e && e.message}`); }
    const b = (r && r.body) || {};
    let next = AGAIN_MS;
    if (r && r.status === 200 && b.linked === true) {
      const first = this.is.linked === false;
      this.is = { linked: true }; next = RENEW_MS;
      if (want && b.session && b.session.access_token) { this.want = false; this.tries = 0; await this.onSession(b.session); } else if (want) { this.tries++; next = this.tries < 6 ? WAIT_MS * this.tries : AGAIN_MS; }   // no sign-in came: soon again, by itself
      if (first) { this.log('this computer is allowed'); this.onLinked(); }
      this.open = false;
    } else if (r && r.status === 200 && b.linked === false) {
      this.is = { linked: false, number: b.number || '', refused: !!b.refused };
      if (!this.shown) { this.shown = true; this.open = true; this.show(); }
      next = this.open ? WAIT_MS : QUIET_MS;
    } else if (this.open) next = WAIT_MS * 2;                               // no answer: this window keeps what it shows
    this.tell(this.is);
    this.timer = this.later(() => this.look(), next);
    if (this.timer && this.timer.unref) this.timer.unref();
  }
  // Somebody pressed something that needs the owner: show the number again.
  // Allowed already: then a page has lost its sign-in, and a new one is fetched.
  ask() { if (this.is.linked === true) { this.want = true; return this.busy ? this.busy.then(() => this.look()) : this.look(); } this.open = true; this.shown = true; this.show(); return this.look(); }
  closed() { this.open = false; }
  // A page came up with no sign-in in it. One is fetched when this computer is allowed; not more than once a minute.
  pageWithout() {
    if (this.is.linked === false) { this.want = true; return null; }           // it comes with the answer that allows it
    if (Date.now() - this.wanted < AGAIN_MS) return null;
    this.wanted = Date.now(); this.want = true;
    return this.busy ? this.busy.then(() => (this.want ? this.look() : null)) : this.look();
  }
}

// What the app runs in its pages to put the sign-in where the site keeps one. `reload`: the page is drawn again with it.
function putSession(key, session) {
  const v = JSON.stringify(JSON.stringify(session)), k = JSON.stringify(key);
  return `(function(){try{var had=JSON.parse(localStorage.getItem(${k})||'null');if(had&&had.access_token&&(!had.expires_at||had.expires_at>Date.now()/1000+60))return false}catch(e){}try{localStorage.setItem(${k},${v});return true}catch(e){return false}})()`;
}
module.exports = { Link, putSession, WAIT_MS, QUIET_MS, AGAIN_MS, RENEW_MS };
